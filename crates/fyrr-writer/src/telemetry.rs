//! Bounded operator diagnostics; storage payloads never enter log output.
use fyrr_core::config::{Config, PermissionsMode, SourceConfig};
use fyrr_core::connector::SyncKind;
use fyrr_reader::metrics::Metric;
use object_store::Error;

pub(crate) static COMMIT_ROUNDS: Metric = Metric::counter(
    "fyrr_writer_commit_rounds_total",
    "Commit rounds by outcome: published, idle, busy or failed.",
);
pub(crate) static COMMIT_DURATION: Metric = Metric::histogram(
    "fyrr_writer_commit_duration_seconds",
    "Duration of the commit rounds that published at least one group.",
);
pub(crate) static PENDING_ENVELOPES: Metric = Metric::gauge(
    "fyrr_writer_pending_envelopes",
    "Envelopes waiting to be committed, summed over the namespaces this writer committed, each as of its last read.",
);
pub(crate) static PUBLICATIONS: Metric = Metric::counter(
    "fyrr_writer_publications_total",
    "Content publications: each new manifest version, from a commit group or maintenance.",
);
pub(crate) static MAINTENANCE_STEPS: Metric = Metric::counter(
    "fyrr_writer_maintenance_steps_total",
    "Maintenance steps done, by step: compaction or index_merge.",
);
pub(crate) static REJECTED_ENVELOPES: Metric = Metric::counter(
    "fyrr_writer_rejected_envelopes_total",
    "Envelopes the committer rejected.",
);
pub(crate) static FILE_READ_BACKS: Metric = Metric::counter(
    "fyrr_writer_file_read_backs_total",
    "Files a publication read back to take their digest: written by an earlier process, or copied by Lance on the server.",
);

static HEAD_WRITE_FAILURES: Metric = Metric::counter(
    "fyrr_writer_head_write_failures_total",
    "Failed publish, renew and release writes of the head, by stage and storage category; not a count of lost leases.",
);
static UNREADABLE_ENVELOPE_READS: Metric = Metric::counter(
    "fyrr_writer_unreadable_envelope_reads_total",
    "Envelope reads that did not parse; one envelope counts again at each read.",
);
static BLOCKED_CHAIN_OBSERVATIONS: Metric = Metric::counter(
    "fyrr_writer_blocked_chain_observations_total",
    "Chain walks that found a chain blocked, by kind; one chain counts again at each walk.",
);

pub(crate) static SIDECARS: Metric = Metric::counter(
    "fyrr_writer_sidecars_total",
    "Sidecar jobs ended, by outcome: written, namespace_gone (deleted or being deleted), file_gone, file_digest_mismatch, sidecar_too_large, retry_exhausted or stopped.",
);
pub(crate) static SIDECAR_QUEUE_AGE: Metric = Metric::histogram(
    "fyrr_writer_sidecar_queue_age_seconds",
    "Time from a file's sidecar job being queued to its sidecar written: how long a published file above 1 MiB had none.",
);

pub(crate) static FAILED_SOURCES: Metric = Metric::gauge(
    "fyrr_writer_failed_sources",
    "Sources whose latest scheduled worker failed to start or finish successfully.",
);
static OLDEST_SOURCE_READ: Metric = Metric::gauge(
    "fyrr_writer_oldest_source_read_timestamp_seconds",
    "Oldest known successful upstream read by kind, in Unix seconds, or zero if none known. Does not indicate publication.",
);
static MISSING_SOURCE_READS: Metric = Metric::gauge(
    "fyrr_writer_missing_source_reads",
    "Active sources without a known successful upstream read by kind.",
);

/// The scheduled reads that both status and the service report.
pub(crate) fn read_kinds(source: &SourceConfig) -> impl Iterator<Item = SyncKind> {
    [
        (SyncKind::Permissions, source.intervals.permissions),
        (SyncKind::Members, source.intervals.members),
    ]
    .into_iter()
    .filter_map(move |(kind, interval)| {
        (source.permissions == PermissionsMode::Sync && interval.is_some()).then_some(kind)
    })
}

/// Owned by the supervisor. A zero is unknown until a worker confirms a
/// completed cursor. Source indexes refer only to this service's configuration.
pub(crate) struct SourceReads(std::collections::BTreeMap<(usize, SyncKind), i64>);

impl SourceReads {
    pub(crate) fn new(config: &Config) -> Self {
        fyrr_reader::metrics::set(&FAILED_SOURCES, &[], 0);
        let reads = Self(
            config
                .sources
                .iter()
                .enumerate()
                .flat_map(|(i, source)| read_kinds(source).map(move |kind| ((i, kind), 0)))
                .collect(),
        );
        reads.export();
        reads
    }

    pub(crate) fn observe(
        &mut self,
        index: usize,
        report: &crate::sync::PreparedReport,
        now: chrono::DateTime<chrono::Utc>,
    ) {
        let mut changed = false;
        for outcome in report.kinds.iter().flatten() {
            if outcome.error == Some(crate::WriterError::SourceRetired) {
                for kind in [SyncKind::Permissions, SyncKind::Members] {
                    changed |= self.0.remove(&(index, kind)).is_some();
                }
                break;
            }
            if outcome.error.is_none()
                && let Some(at) = outcome.last_read_at
                && at <= now
                && let Some(previous) = self.0.get_mut(&(index, outcome.kind))
            {
                changed |= *previous != at.timestamp();
                *previous = at.timestamp().max(0);
            }
        }
        if changed {
            self.export();
        }
    }

    fn export(&self) {
        for kind in [SyncKind::Permissions, SyncKind::Members] {
            let mut oldest = None;
            let mut missing = 0;
            for (&(_, name), &stamp) in &self.0 {
                if name == kind {
                    if stamp == 0 {
                        missing += 1;
                    } else {
                        oldest = Some(stamp.min(oldest.unwrap_or(stamp)));
                    }
                }
            }
            let labels = &[("kind", kind.as_str())];
            fyrr_reader::metrics::set(&OLDEST_SOURCE_READ, labels, oldest.unwrap_or(0));
            fyrr_reader::metrics::set(&MISSING_SOURCE_READS, labels, missing);
        }
    }
}

/// The last pending count of each namespace, which [`PENDING_ENVELOPES`] sums.
static PENDING: std::sync::Mutex<std::collections::BTreeMap<String, i64>> =
    std::sync::Mutex::new(std::collections::BTreeMap::new());

fn export_pending(counts: &std::collections::BTreeMap<String, i64>) {
    let total = counts
        .values()
        .fold(0, |sum: i64, n| sum.saturating_add(*n));
    fyrr_reader::metrics::set(&PENDING_ENVELOPES, &[], total);
}

/// Records the pending count a read of `namespace` found and exports the sum
/// over namespaces; the namespace itself is never a label.
pub(crate) fn pending_envelopes(namespace: &str, count: usize) {
    let mut counts = PENDING
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if count == 0 {
        counts.remove(namespace);
    } else {
        counts.insert(
            namespace.to_owned(),
            i64::try_from(count).unwrap_or(i64::MAX),
        );
    }
    export_pending(&counts);
}

/// Removes `namespace` from [`PENDING`] and updates [`PENDING_ENVELOPES`], so a
/// deleted or abandoned namespace does not stay in the map with a stale count.
pub(crate) fn clear_pending_envelopes(namespace: &str) {
    let mut counts = PENDING
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if counts.remove(namespace).is_some() {
        export_pending(&counts);
    }
}

/// What `namespace` adds to [`PENDING_ENVELOPES`]: tests of one namespace
/// cannot read the sum while others run.
#[cfg(test)]
pub(crate) fn pending_of(namespace: &str) -> Option<i64> {
    PENDING
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .get(namespace)
        .copied()
}

pub(crate) enum HeadWriteStage {
    Publish,
    Renew,
    Release,
}

#[allow(clippy::print_stderr)]
pub(crate) fn head_write_failed(stage: HeadWriteStage, error: &Error) {
    let stage = match stage {
        HeadWriteStage::Publish => "publish",
        HeadWriteStage::Renew => "renew",
        HeadWriteStage::Release => "release",
    };
    let category = crate::StorageCause::of(error).as_str();
    fyrr_reader::metrics::add(
        &HEAD_WRITE_FAILURES,
        &[("stage", stage), ("category", category)],
        1,
    );
    eprintln!("telemetry head_write=failed stage={stage} category={category}");
}

/// A recovery gate's SCIM directory, confirmed by the operator as the one
/// object and digest the identity held.
#[allow(clippy::print_stderr)]
pub(crate) fn recovery_confirmed(object: &str, digest: &str) {
    eprintln!("telemetry recovery=confirmed entry=directory object={object} digest={digest}");
}

/// The rights a recovery gate carried, accepted by the operator.
#[allow(clippy::print_stderr)]
pub(crate) fn recovery_accepted(rights_as_of: chrono::DateTime<chrono::Utc>) {
    eprintln!(
        "telemetry recovery=accepted rights_as_of={}",
        rights_as_of.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
    );
}

/// An envelope in the log that does not parse. Its source, which no field of
/// it can tell, is blocked by the chain that names it.
#[allow(clippy::print_stderr)]
pub(crate) fn envelope_unreadable(path: &object_store::path::Path) {
    fyrr_reader::metrics::add(&UNREADABLE_ENVELOPE_READS, &[], 1);
    eprintln!(
        "telemetry envelope=unreadable id={}",
        crate::commit::envelope_id_of(path).unwrap_or("")
    );
}

/// A chain of content or permissions that does not reach what the manifest
/// applied: its source is blocked, and nothing is skipped. `writer status`
/// lists it too.
#[allow(clippy::print_stderr)]
pub(crate) fn chain_blocked(source: &str, kind: fyrr_core::connector::SyncKind) {
    let kind = kind.as_str();
    fyrr_reader::metrics::add(&BLOCKED_CHAIN_OBSERVATIONS, &[("kind", kind)], 1);
    eprintln!("telemetry chain=blocked source={source} kind={kind}");
}

/// An index step that finished, at the rate it rewrote rows: `train`, `encode` or `copy` of a
/// vector index, `merge` of another (whose rows are the table's).
#[allow(clippy::print_stderr)]
pub(crate) fn index_merge_done(kind: &str, rows: u64, took: std::time::Duration) {
    fyrr_reader::metrics::add(&MAINTENANCE_STEPS, &[("step", "index_merge")], 1);
    let seconds = took.as_secs_f64();
    let rate = rows as f64 / seconds.max(0.001);
    eprintln!(
        "telemetry index_merge=done kind={kind} rows={rows} seconds={seconds:.1} rows_per_second={rate:.0}"
    );
}

/// A compaction step that finished, with the rows it rewrote.
#[allow(clippy::print_stderr)]
pub(crate) fn compaction_done(rows: u64, took: std::time::Duration) {
    fyrr_reader::metrics::add(&MAINTENANCE_STEPS, &[("step", "compaction")], 1);
    eprintln!(
        "telemetry compaction=done rows={rows} seconds={:.1}",
        took.as_secs_f64()
    );
}

/// A vector index got a new model, trained for the rows it has now.
#[allow(clippy::print_stderr)]
pub(crate) fn index_model_trained(index: &str, partitions: usize, took: std::time::Duration) {
    eprintln!(
        "telemetry index_model=trained index={index} partitions={partitions} seconds={:.1}",
        took.as_secs_f64()
    );
}

/// An index merge step ran out of time: the index waits for a new publication.
#[allow(clippy::print_stderr)]
pub(crate) fn index_merge_skipped(index: &str) {
    eprintln!("telemetry index_merge=skipped index={index}");
}

#[cfg(test)]
mod tests {
    use super::{clear_pending_envelopes, pending_envelopes, pending_of};

    #[test]
    fn clear_pending_envelopes_removes_abandoned_namespaces() {
        let a = "telemetry-abandoned-a";
        let b = "telemetry-abandoned-b";
        pending_envelopes(a, 5);
        pending_envelopes(b, 3);
        assert_eq!(pending_of(a), Some(5));
        assert_eq!(pending_of(b), Some(3));
        clear_pending_envelopes(a);
        assert_eq!(pending_of(a), None);
        assert_eq!(pending_of(b), Some(3));
        clear_pending_envelopes(b);
        assert_eq!(pending_of(b), None);
    }
}
