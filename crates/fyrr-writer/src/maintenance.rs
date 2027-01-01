//! Bounded native work under the namespace lease; manifests remain the only visibility point.
use crate::{Result, WriterError};
mod budget;
mod cleanup;
mod compaction;
mod due;
mod index;
pub(crate) mod local_staging;
mod purge;
mod restore;
mod text;
mod vector;
mod verify;
pub(crate) use crate::envelopes::purge_warnings;
#[cfg(test)]
use budget::REWRITE_BYTES_PER_SECOND;
use budget::{
    Extent, MODEL_GROWTH, Work, compaction_fits, copy_rows, largest_model, max_dimensions,
    rows_within, scalar_group_budget, step_budget, step_cost,
};
pub(crate) use budget::{StepDeadline, age};
use cleanup::{
    DeleteOutcome, cleanup_versions, delete_inputs, manifest_id, retained_kept, superseded_history,
    superseded_inputs, verify_history,
};
pub(crate) use cleanup::{generation_of, retained};
#[cfg(test)]
use compaction::runs;
use compaction::{compact_step, deletions, newest_fragment};
pub(crate) use due::{Due, crowded_pair_rows, due, vector_column};
#[cfg(test)]
use due::{MAX_MERGE_SKIPPED, SkipCache};
use due::{crowded, lacks_index, merge_skipped, skip_merge};
use index::{build_indexes, fragment_rows, index_segments, merge_once, merge_tier};
#[cfg(test)]
use purge::purged;
pub(crate) use purge::waits;
use purge::{PURGE_ROOTS, purge_denied};
pub(crate) use restore::{restore, restore_missing_head};
use text::text_step;
use vector::vector_step;
pub(crate) use vector::{append_indexes, partition_count};
pub(crate) use verify::verify;

#[cfg(test)]
use crate::apply;
#[cfg(test)]
use crate::prepare;
use crate::{
    commit,
    lease::{LeaseGuard, within_step},
};
use chrono::Utc;
use fyrr_core::config::Config;
use fyrr_core::knobs::Knob;
use fyrr_core::limits::VERSION_GRACE;
use fyrr_core::publication::{CommitLineage, ContentManifest, GenerationPointer, ServingHead};
use fyrr_storage::{namespace_store, pinned};
use lance::Dataset;
use lance::index::DatasetIndexExt;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

// Bound catalog-wide index opens.
pub(crate) const INDEX_SEGMENT_LIMIT: usize = 64;
pub(crate) fn lineage(lease: &LeaseGuard, head: &ServingHead) -> CommitLineage {
    CommitLineage {
        holder: lease.holder().holder.clone(),
        epoch: lease.holder().epoch,
        base_version: head.content.as_ref().map_or(0, |p| p.lance_version),
        recovery_version: None,
        transactions: Vec::new(),
    }
}

/// Every native step starts from the head after fresh authorization discovery.
/// Orphan recovery runs once at command start and again after a failed native step.
async fn boundary(
    config: &Config,
    lease: &LeaseGuard,
    log_read: &mut commit::Read,
) -> Result<ServingHead> {
    commit::drain_authorization(config, lease, log_read).await?;
    lease.head().await
}

// A failed maintenance step must yield to fresh authorization discovery before
// reading new publication history or recovering its unpublished native suffix.
async fn command_recover(
    config: &Config,
    lease: &LeaseGuard,
    run: &Run,
    log_read: &mut commit::Read,
) -> Result<ServingHead> {
    commit::drain_authorization(config, lease, log_read).await?;
    let outcome = &mut Default::default();
    commit::commit_as(
        config,
        if run.swept {
            commit::CommitMode::Preserve
        } else {
            commit::CommitMode::Configure
        },
        false,
        lease,
        Vec::new(),
        outcome,
        Default::default(),
    )
    .await?;
    lease.head().await
}

/// A run of maintenance, as far as its turns have come. Only in the memory of its process:
/// storage alone says what is left to do, and a run that starts over does some of it twice.
#[derive(Default)]
pub(crate) struct Run {
    incarnation: String,
    /// Of a namespace that nobody writes to.
    idle: Option<Idle>,
    /// It was found by a look at the deployment: it keeps the identity and the policy that the
    /// namespace has, also once this process writes to it.
    swept: bool,
    /// A step is due at once.
    step: bool,
    /// A crowded index was merged: the next steps join neighbors, which its merge made possible,
    /// of the fragments there are then.
    join: bool,
    joins: Option<u64>,
    /// The publication that the caller verified while it excludes every other process from this
    /// namespace until the run ends.
    exclusive: Option<String>,
    /// Whether a full maintenance run (not just a crowded-index / missing-index
    /// step) has been started for this incarnation. Sticky across turns so
    /// clearing `_deletions/` mid-run does not downgrade the run to step-only.
    full: bool,
    /// Since when the run is due.
    since: Option<chrono::DateTime<Utc>>,
    phase: Phase,
    /// The newest fragment that it compacts. A later one waits for the next run, so that this one
    /// ends however much is written.
    newest: Option<u64>,
    /// A wide compaction step ran out of time.
    narrow: bool,
    compacted: bool,
    /// The indexes it has merged, and those that no step of it could merge.
    merged: BTreeSet<String>,
    skipped: BTreeSet<String>,
    vector_steps: usize,
    compaction_steps: u64,
    index_merge_steps: u64,
    deleted_files: usize,
    protected: usize,
    unverified_protected: usize,
    deleted_envelopes: usize,
    /// How often a purge step ran out of time: each halves the roots of the next.
    purge_narrowed: u32,
    /// What it read of the publication chain.
    chain: Chain,
}

/// The run of a namespace that nobody writes to.
struct Idle {
    /// When the maintenance before it was complete.
    completed: Option<chrono::DateTime<Utc>>,
    /// Since when it is passed over, with no turn since.
    waits: Option<tokio::time::Instant>,
}

/// How far a full run has come. Each turn compacts and merges indexes before its cleanup part;
/// the compaction is no phase, since on an empty namespace the cleanup goes on without it.
#[derive(Debug, PartialEq)]
enum Phase {
    /// It reads the history to its end, on from the manifest a turn before came to.
    Verify(Option<String>),
    /// The cleanup of the log's inputs and of the envelopes.
    Inputs,
    /// That of the version files.
    Versions,
    /// That of the publication history, by the oldest version that its files remain of.
    History(Option<u64>),
    Done,
}

impl Default for Phase {
    fn default() -> Self {
        Self::Verify(None)
    }
}

/// Of a publication manifest, what maintenance reads.
#[derive(Debug)]
pub(crate) struct Kept {
    publication_id: String,
    previous_publication_id: Option<String>,
    sequence: u64,
    lance_version: u64,
    committed_at: chrono::DateTime<Utc>,
    epoch: u64,
    policy: GenerationPointer,
    identity: GenerationPointer,
}

impl From<ContentManifest> for Kept {
    fn from(manifest: ContentManifest) -> Self {
        Self {
            publication_id: manifest.publication_id,
            previous_publication_id: manifest.previous_publication_id,
            sequence: manifest.sequence,
            lance_version: manifest.lance_version,
            committed_at: manifest.committed_at,
            epoch: manifest.lineage.epoch,
            policy: manifest.policy,
            identity: manifest.identity,
        }
    }
}

/// The manifests a run read, by publication ID, and the incarnation and lease epoch it
/// read them under. A manifest is immutable and deleted only under the lease, so the
/// next turn takes them as they are only when its lease follows that one with no other
/// holder between.
#[derive(Default)]
struct Chain {
    under: Option<(String, u64)>,
    read: BTreeMap<String, Arc<Kept>>,
    /// Of each file above `SIDECAR_MIN_BYTES` that a publication of `read`
    /// lists, by its path and digest, the newest such publication (sequence,
    /// ID): what the orphan step asks ([`cleanup::orphan_sidecars`]) without
    /// reading a manifest again. Only such files have sidecars. One entry per
    /// file the kept history names, not per publication.
    sidecars: std::collections::HashMap<(String, String), (u64, String)>,
}

impl Chain {
    /// At the start of a turn under the lease `epoch` of the namespace `incarnation`.
    fn follow(&mut self, incarnation: &str, epoch: u64) {
        let follows = (self.under.as_ref()).is_some_and(|(under, last)| {
            under == incarnation && last.checked_add(1) == Some(epoch)
        });
        if !follows {
            self.read.clear();
            self.sidecars.clear();
        }
        self.under = Some((incarnation.to_owned(), epoch));
    }

    /// `manifest`, read at `path`: held when it is the publication its path names.
    fn insert(&mut self, path: &str, manifest: ContentManifest) -> Arc<Kept> {
        let held = manifest_id(path) == Some(manifest.publication_id.as_str());
        if held {
            let (sequence, id) = (manifest.sequence, &manifest.publication_id);
            let large = (manifest.files.iter())
                .filter(|file| file.size_bytes > fyrr_core::pages::SIDECAR_MIN_BYTES);
            for file in large {
                let of = (file.path.clone(), file.digest.clone());
                let newest = self.sidecars.entry(of).or_insert((sequence, id.clone()));
                if newest.0 < sequence {
                    *newest = (sequence, id.clone());
                }
            }
        }
        let kept = Arc::new(Kept::from(manifest));
        if held {
            (self.read).insert(kept.publication_id.clone(), kept.clone());
        }
        kept
    }
}

impl Run {
    pub(crate) fn note(&mut self, due: &Due) {
        if self.incarnation != due.incarnation {
            *self = Self {
                incarnation: due.incarnation.clone(),
                ..Self::default()
            };
        }
        // What is written here is maintained like any other.
        self.idle = None;
        self.step = due.step;
        self.full |= due.run.is_some();
        self.since = match (self.since, due.run) {
            (Some(since), Some(run)) => Some(since.min(run)),
            (_, run) => run,
        };
    }

    /// The run of a namespace that nobody writes to, which is `due` since the maintenance that
    /// was complete at `completed`.
    pub(crate) fn idle(due: &Due, completed: Option<chrono::DateTime<Utc>>) -> Self {
        let mut run = Self::default();
        run.note(due);
        run.idle = Some(Idle {
            completed,
            waits: None,
        });
        run.swept = true;
        run
    }

    /// It had no turn where one could come: a write, a schema change or a pause went first.
    /// `took` is what the turns of other runs took meanwhile, which does not count.
    pub(crate) fn passed_over(&mut self, took: std::time::Duration) {
        if let Some(Idle { waits, .. }) = &mut self.idle {
            let now = tokio::time::Instant::now;
            *waits = Some(waits.map_or_else(now, |since| since + took));
        }
    }

    /// It waited `waited` for the turns of other runs, which do not count: a wait since it was
    /// passed over moves on by as much, and none begins.
    pub(crate) fn other_turns(&mut self, waited: std::time::Duration) {
        if let Some(since) = self.idle.as_mut().and_then(|idle| idle.waits.as_mut()) {
            *since += waited;
        }
    }

    /// Whether the run of a namespace that nobody writes to has been passed over for a turn
    /// ([`commit::TURN`]), the turns of other runs not counted: it then gives its place up to the
    /// next namespace, and is looked at again the next time.
    pub(crate) fn waited_out(&self) -> bool {
        let waits = self.idle.as_ref().and_then(|idle| idle.waits);
        waits.is_some_and(|since| since.elapsed() >= commit::TURN)
    }

    pub(crate) fn is_idle(&self) -> bool {
        self.idle.is_some()
    }

    /// Whether it has a step for a turn that follows a publication.
    pub(crate) fn next_step(&self) -> bool {
        self.step || self.join
    }

    /// Whether only a bounded step (crowded index merge or missing attribute
    /// index, and its follow-up joins) is due, not a full maintenance run.
    pub(crate) fn step_only(&self) -> bool {
        !self.full
    }

    /// Whether it is a maintenance interval late: it then goes before the writes.
    pub(crate) fn overdue(&self) -> bool {
        self.since
            .is_some_and(|since| age(since).is_some_and(|late| late >= VERSION_GRACE))
    }
}

/// How long an overdue turn ignores waiting writes before yielding at the next
/// step boundary: long enough to make multi-step progress against continuous
/// writes, and short enough that at the default 300 s `step_max_duration` a
/// turn stays well below the write API's 600 s answer deadline.
const OVERDUE_TURN: std::time::Duration = std::time::Duration::from_secs(30);

fn overdue_first(step_max: std::time::Duration) -> std::time::Duration {
    (step_max / 2).min(OVERDUE_TURN)
}

/// When a turn gives the lease up: at the first boundary after a step of it where a write waits.
struct Boundaries<'a> {
    began: tokio::time::Instant,
    /// How long it looks at no write.
    first: std::time::Duration,
    one_step: bool,
    steps: usize,
    waits: &'a mut (dyn FnMut() -> bool + Send),
}
impl Boundaries<'_> {
    /// Whether the turn ends here, after one more step.
    fn step(&mut self) -> bool {
        self.steps += 1;
        self.ends()
    }

    fn ends(&mut self) -> bool {
        self.steps > 0 && (self.one_step || self.waited_for())
    }

    /// What waits in another process cannot be seen: `TURN` stands in for it.
    fn waited_for(&mut self) -> bool {
        let held = self.began.elapsed();
        held >= self.first && (held >= commit::TURN || (self.waits)())
    }
}

/// How a turn left its run.
#[derive(Debug, PartialEq)]
pub(crate) enum Outcome {
    GoesOn,
    /// At its end without completing this run: the incarnation changed, another
    /// process completed maintenance, a step-only turn finished its joins, or a
    /// version cleanup left something and got no further.
    Ended,
    Completed,
}

/// `fyrr writer maintain`: the turns of one run, with a gap between them for a process that
/// waits for the lease.
pub(crate) async fn maintain(config: &Config) -> Result<serde_json::Value> {
    maintain_as(config, None).await
}

/// [`maintain`] of a namespace that no other process can read or write until it returns, if it
/// still serves `publication_id`. It also removes at once what Lance otherwise keeps for a week
/// as maybe still being written.
pub(crate) async fn maintain_exclusive(
    config: &Config,
    publication_id: String,
) -> Result<serde_json::Value> {
    maintain_as(config, Some(publication_id)).await
}

async fn maintain_as(config: &Config, exclusive: Option<String>) -> Result<serde_json::Value> {
    let mut run = Run {
        full: true,
        exclusive,
        ..Run::default()
    };
    loop {
        match turn(config, &mut run, false, &mut || false).await {
            Ok(Outcome::GoesOn) => {}
            Ok(Outcome::Ended | Outcome::Completed) => break,
            Err(WriterError::CommitterBusy) if !run.incarnation.is_empty() => {}
            // Deleted meanwhile, and maybe not created again yet.
            Err(error)
                if error.is_storage_unavailable()
                    && !run.incarnation.is_empty()
                    && matches!(fyrr_storage::optional_head(config).await, Ok(None)) =>
            {
                crate::telemetry::clear_pending_envelopes(&config.namespace.name);
                break;
            }
            Err(error) => return Err(error),
        }
        tokio::time::sleep(commit::GAP).await;
    }
    Ok(
        serde_json::json!({"compaction_steps":run.compaction_steps,"index_merge_steps":run.index_merge_steps,"deleted_files":run.deleted_files,"protected_fragment_files":run.protected,"unverified_protected_fragment_files":run.unverified_protected,"deleted_envelopes":run.deleted_envelopes}),
    )
}

/// The next turn of `run`, under one lease: steps until the run is over, or until a write waits,
/// also one of another process. With `one_step`, for a turn between two publications, only the
/// next one of those that keep the namespace bounded.
pub(crate) async fn turn(
    config: &Config,
    run: &mut Run,
    one_step: bool,
    waits: &mut (dyn FnMut() -> bool + Send),
) -> Result<Outcome> {
    let outcome = crate::lease::LeaseGuard::with(config, |lease| {
        let run = &mut *run;
        async move {
            let began = tokio::time::Instant::now();
            let head = lease.head().await?;
            let (store, root) = namespace_store(config)?;
            // Under the lease and before the run writes: nothing replaced what was verified.
            if run.incarnation.is_empty()
                && let Some(verified) = &run.exclusive
                && head.content.as_ref().map(|p| &p.publication_id) != Some(verified)
            {
                return Err(WriterError::PublicationUnavailable);
            }
            // A run is of one namespace: one created again meanwhile is another, which its own
            // publications or a look at the deployment find due.
            if !run.incarnation.is_empty() && run.incarnation != head.incarnation {
                return Ok(Outcome::Ended);
            }
            if let Some(idle) = &run.idle {
                // Maintained by another process meanwhile: no longer due.
                let manifest = commit::previous_manifest(store.as_ref(), &root, &head).await?;
                let due =
                    |manifest: ContentManifest| manifest.maintenance_completed_at == idle.completed;
                if !manifest.is_some_and(due) {
                    return Ok(Outcome::Ended);
                }
            }
            run.incarnation.clone_from(&head.incarnation);
            run.chain.follow(&head.incarnation, lease.holder().epoch);
            let mut turn = Boundaries {
                began,
                first: match run.overdue() {
                    true => {
                        overdue_first(config.writer.maintenance.step_max_duration.as_duration())
                    }
                    false => std::time::Duration::ZERO,
                },
                one_step,
                steps: 0,
                waits,
            };
            run.step = false;
            // The settings may have changed since the turn before.
            let policy = commit::rewritable_policy(config, store.as_ref(), &root, &head).await?;
            let config = &config
                .with_settings(&policy.settings)
                .ok_or(WriterError::ConfigurationInvalid)?;
            // The envelopes the authorization drain of this turn has read.
            let mut log_read = commit::Read::default();
            let mut result =
                Box::pin(turn_held(config, &lease, run, &mut turn, &mut log_read)).await;
            // Every expired native step yields to authorization, including storage
            // reads during purge/compaction/index planning before cleanup begins.
            if result
                .as_ref()
                .is_err_and(|error| *error == WriterError::MaintenanceStepDeadline)
                && let Err(error) = command_recover(config, &lease, run, &mut log_read).await
            {
                result = Err(error);
            }
            if result.is_ok() {
                // The turn's own publications moved the head on: the skips follow it.
                let head = lease.head().await?;
                for index in &run.skipped {
                    skip_merge(
                        &config.namespace.name,
                        &head.incarnation,
                        index,
                        version(&head),
                    );
                }
            }
            result
        }
    })
    .await;
    if let Some(idle) = &mut run.idle {
        idle.waits = None;
    }
    outcome
}

fn version(head: &ServingHead) -> u64 {
    head.content.as_ref().map_or(0, |p| p.lance_version)
}

async fn turn_held(
    config: &Config,
    lease: &LeaseGuard,
    run: &mut Run,
    turn: &mut Boundaries<'_>,
    log_read: &mut commit::Read,
) -> Result<Outcome> {
    let began = lease.head().await?;
    if !turn.one_step
        && let Phase::Verify(from) = &mut run.phase
    {
        // Before anything is recovered or deleted.
        let verified = verify_history(config, &began, from, &mut run.chain, turn).await?;
        if verified {
            run.phase = Phase::Inputs;
        }
        if !verified || turn.waited_for() {
            return Ok(Outcome::GoesOn);
        }
    }
    // Recover the previous command's private suffix and reconcile configuration
    // once. Quiet native boundaries need only fresh authorization discovery.
    let head = command_recover(config, lease, run, log_read).await?;
    let mut manifest = commit::served_manifest(config, &head).await?;
    if let Some(manifest) = manifest.as_ref().filter(|m| lacks_index(config, m)) {
        build_indexes(config, lease, head, manifest).await?;
        if turn.step() {
            return Ok(Outcome::GoesOn);
        }
    }
    // The crowded scalar indexes merge together, as far as one step may.
    while let Some((name, others)) = manifest.as_ref().and_then(|m| {
        let crowded = crowded(config, run, m);
        crowded
            .split_first()
            .map(|(name, others)| (name.clone(), others.to_vec()))
    }) {
        match Box::pin(merge_once(
            config, lease, run, log_read, &name, &others, None,
        ))
        .await?
        {
            Some(("skip", _)) => {}
            Some(_) => run.join = true,
            None => drop(run.skipped.insert(name)),
        }
        if turn.step() {
            return Ok(Outcome::GoesOn);
        }
        let head = lease.head().await?;
        manifest = commit::served_manifest(config, &head).await?;
    }
    if turn.one_step {
        if run.join {
            let head = boundary(config, lease, log_read).await?;
            let dataset = pinned(config, &head).await?;
            let newest = *run.joins.get_or_insert(newest_fragment(&dataset));
            let old = |id| id <= newest;
            let step = compact_step(
                config,
                lease,
                dataset,
                head,
                &old,
                false,
                INDEX_SEGMENT_LIMIT,
            );
            run.join = match within_step(config, Box::pin(step)).await {
                Ok(joined) => joined,
                Err(WriterError::MaintenanceStepDeadline) => {
                    command_recover(config, lease, run, log_read).await?;
                    false
                }
                Err(error) => return Err(error),
            };
            if !run.join {
                run.joins = None;
                // An index that ran out of time is tried again when one is crowded the next time.
                run.skipped.clear();
            }
        }
        return Ok(if run.step_only() && !run.join {
            Outcome::Ended
        } else {
            Outcome::GoesOn
        });
    }
    // What this turn writes is compacted, too: nothing else is written meanwhile.
    let mut written = None;
    // Once `purge_denied` finds no denied rows, the compaction this turn writes under
    // its exclusive lease adds none: it purges again only after authorization drains
    // or a recovery.
    let mut purged = false;
    while !run.compacted {
        if commit::drain_authorization(config, lease, log_read).await? > 0 {
            purged = false;
        }
        let head = lease.head().await?;
        if head.content.is_none() {
            break;
        }
        let mut dataset = pinned(config, &head).await?;
        if !purged {
            let most = (PURGE_ROOTS >> run.purge_narrowed).max(1);
            let purge = purge_denied(config, lease, &head, &mut dataset, most);
            match within_step(config, purge).await {
                Ok(true) => {
                    if turn.step() {
                        return Ok(Outcome::GoesOn);
                    }
                    continue;
                }
                Ok(false) => purged = true,
                // Fewer roots fit; one that does not fails the run, as it did alone. The attempt
                // was a step: a write that waits goes first at the same boundaries as before.
                Err(WriterError::MaintenanceStepDeadline) if most > 1 => {
                    command_recover(config, lease, run, log_read).await?;
                    run.purge_narrowed += 1;
                    if turn.step() {
                        return Ok(Outcome::GoesOn);
                    }
                    continue;
                }
                Err(error) => return Err(error),
            }
        }
        let newest = newest_fragment(&dataset);
        let written = *written.get_or_insert(newest);
        let newest = *run.newest.get_or_insert(newest);
        let old = |id| id <= newest || id > written;
        let deletions = deletions(&dataset, &old).next().is_some();
        // A run starts at little more than this many publications, so that one step joins them.
        let most = if run.narrow { 1 } else { INDEX_SEGMENT_LIMIT };
        let step = Box::pin(compact_step(config, lease, dataset, head, &old, true, most));
        match within_step(config, step).await {
            Ok(true) => run.compaction_steps += 1,
            Ok(false) => {
                run.compacted = true;
                (run.join, run.joins) = (false, None);
                break;
            }
            // A wide step that ran out of time: the run goes on with the smallest ones, so that it
            // gets past the compaction wherever those fit.
            Err(WriterError::MaintenanceStepDeadline) if !run.narrow => {
                command_recover(config, lease, run, log_read).await?;
                purged = false;
                run.narrow = true;
            }
            // A join is optional: the merges and the cleanup do not wait for it. Deleted rows must
            // leave storage, so a run that cannot rewrite their fragment does not complete.
            Err(WriterError::MaintenanceStepDeadline) if !deletions => {
                command_recover(config, lease, run, log_read).await?;
                purged = false;
                run.compacted = true;
                (run.join, run.joins) = (false, None);
            }
            Err(error) => return Err(error),
        }
        if turn.step() {
            return Ok(Outcome::GoesOn);
        }
    }
    // Interruptible steps: `vector_step` for a vector index, `text_step` for a full-text one, and
    // for the others a merge of all their segments, of as many together as one step may merge.
    let head = boundary(config, lease, log_read).await?;
    if head.content.is_some() {
        let dataset = pinned(config, &head).await?;
        let mut names = BTreeMap::<String, usize>::new();
        for index in dataset.load_indices().await?.iter() {
            *names.entry(index.name.clone()).or_default() += 1;
        }
        let names = Vec::from_iter(names);
        let listed = (head.incarnation.as_str(), version(&head));
        for (at, (name, segments)) in names.iter().enumerate() {
            // An index that ran out of time on this version waits for a new publication.
            let due = |run: &Run, name: &String| {
                !run.merged.contains(name)
                    && !run.skipped.contains(name)
                    && !merge_skipped(
                        &config.namespace.name,
                        &head.incarnation,
                        name,
                        version(&head),
                    )
            };
            if !due(run, name) {
                continue;
            }
            let others: Vec<_> = (names[at + 1..].iter())
                .filter(|(other, segments)| *segments > 1 && due(run, other))
                .map(|(other, _)| other.clone())
                .collect();
            // Each step merges the newest segments only, so the next one finds
            // the step's output among them.
            let mut listed = Some((listed, *segments));
            while let Some((kind, merged)) = Box::pin(merge_once(
                config,
                lease,
                run,
                log_read,
                name,
                &others,
                listed.take(),
            ))
            .await?
            {
                if turn.step() {
                    // What is written until the next turn adds a segment, which waits for the
                    // next run.
                    if matches!(kind, "merge" | "copy") {
                        run.merged.extend(merged);
                    }
                    return Ok(Outcome::GoesOn);
                }
                if kind == "skip"
                    || Knob::VectorSteps
                        .value::<usize>()
                        .is_some_and(|most| run.vector_steps >= most)
                {
                    break;
                }
                // The others of a group are merged whole.
                run.merged.extend(merged.into_iter().skip(1));
            }
            run.merged.insert(name.clone());
        }
    }
    if turn.ends() {
        return Ok(Outcome::GoesOn);
    }
    // One retained set for both cleanups: a manifest goes only with the
    // version files that this set protects. Each part is done once in a run.
    let mut head = boundary(config, lease, log_read).await?;
    // Once the history is cut, or while files of a version stay protected, no part
    // left reads the retained set.
    let mut kept = Vec::new();
    let oldest = match run.phase {
        Phase::History(oldest) if run.protected == 0 => Some(oldest),
        Phase::Inputs | Phase::Versions => Some(None),
        _ => None,
    };
    if let Some(oldest) = oldest {
        let walk = retained_kept(config, &head, oldest, &mut run.chain);
        kept = within_step(config, walk).await?;
    }
    if run.phase == Phase::Inputs {
        // Before the cleanup lists the log: what a members cursor confirmed under an
        // epoch that it has left is then in it.
        let inputs = within_step(
            config,
            superseded_inputs(config, lease, &[&began, &head], &kept),
        )
        .await?;
        let (deleted, waiting, envelopes_complete) =
            Box::pin(crate::envelopes::cleanup_held(config, lease)).await?;
        run.deleted_envelopes += deleted;
        if !envelopes_complete {
            return Ok(Outcome::GoesOn);
        }
        if let Some(waiting) = waiting {
            let inputs = inputs.into_iter().filter(|key| !waiting.contains(key));
            let (removed, inputs_outcome) =
                delete_inputs(config, lease, log_read, &head, inputs.collect()).await?;
            run.deleted_files += removed;
            if inputs_outcome != DeleteOutcome::Complete {
                return Ok(
                    match removed > 0 || inputs_outcome == DeleteOutcome::HeadMoved {
                        true => Outcome::GoesOn,
                        false => Outcome::Ended,
                    },
                );
            }
        }
        run.phase = Phase::Versions;
        if turn.step() {
            return Ok(Outcome::GoesOn);
        }
        let now = lease.head().await?;
        if now.content != head.content {
            kept = within_step(config, retained_kept(config, &now, None, &mut run.chain)).await?;
            head = now;
        }
    }
    if run.phase == Phase::Versions {
        let (removed, protected, unverified_protected, cleaned) = Box::pin(cleanup_versions(
            config,
            lease,
            log_read,
            &head,
            &kept,
            &mut run.chain,
            run.exclusive.is_some(),
        ))
        .await?;
        run.deleted_files += removed;
        (run.protected, run.unverified_protected) = (protected, unverified_protected);
        if cleaned != DeleteOutcome::Complete {
            return Ok(match removed > 0 || cleaned == DeleteOutcome::HeadMoved {
                true => Outcome::GoesOn,
                false => Outcome::Ended,
            });
        }
        let (staging, staging_truncated) = local_staging::plan_checked(config).await?;
        let (staging_removed, staging_complete) =
            local_staging::remove_checked(config, lease, staging).await?;
        run.deleted_files += staging_removed;
        if staging_truncated || !staging_complete {
            return Ok(
                match removed > 0 || staging_removed > 0 || staging_truncated {
                    true => Outcome::GoesOn,
                    false => Outcome::Ended,
                },
            );
        }
        let oldest = kept.iter().map(|manifest| manifest.lance_version).min();
        run.phase = Phase::History(oldest);
        if turn.step() {
            return Ok(Outcome::GoesOn);
        }
        let now = lease.head().await?;
        if now.content != head.content {
            kept = within_step(config, retained_kept(config, &now, oldest, &mut run.chain)).await?;
            head = now;
        }
    }
    // A manifest is the proof that its version's files were removed: it goes
    // only once the version cleanup of this run has left none behind.
    if matches!(run.phase, Phase::History(_)) && run.protected == 0 {
        let (removed, history_outcome) =
            Box::pin(superseded_history(config, lease, log_read, &head, &kept)).await?;
        run.deleted_files += removed;
        if history_outcome != DeleteOutcome::Complete {
            return Ok(
                match removed > 0 || history_outcome == DeleteOutcome::HeadMoved {
                    true => Outcome::GoesOn,
                    false => Outcome::Ended,
                },
            );
        }
        run.phase = Phase::Done;
        if turn.step() {
            return Ok(Outcome::GoesOn);
        }
    }
    let head = boundary(config, lease, log_read).await?;
    if head.content.is_some() {
        let dataset = pinned(config, &head).await?;
        let work = lineage(lease, &head);
        publish(config, lease, &dataset, head, work, false, true, None).await?;
    }
    Ok(Outcome::Completed)
}

/// `commit::publish` of a maintenance step. The manifest the head serves is taken from
/// what this process holds of it, and the one it writes is held: the next step does not
/// read back what this one wrote. Each manifest is immutable.
#[allow(clippy::too_many_arguments)]
async fn publish(
    config: &Config,
    lease: &LeaseGuard,
    dataset: &Dataset,
    head: ServingHead,
    work: CommitLineage,
    acl_changed: bool,
    maintenance_completed: bool,
    carry: Option<&fyrr_core::attributes::AttributeIndexes>,
) -> Result<()> {
    let served = commit::served_manifest(config, &head).await?;
    if let Some(manifest) = &served {
        crate::lease::rewritten::<ContentManifest>(manifest.schema_version)?;
    }
    let checked = head.content.clone().zip(served);
    let incarnation = head.incarnation.clone();
    let (pointer, manifest) = commit::publish(
        config,
        lease,
        dataset,
        head,
        work,
        commit::PublishOptions {
            acl_changed,
            maintenance_completed,
            carry,
            checked: checked
                .as_ref()
                .map(|(pointer, manifest)| (pointer, &**manifest)),
            ..commit::PublishOptions::default()
        },
    )
    .await?;
    commit::hold_published(config, incarnation, &pointer, manifest)
}

#[cfg(test)]
mod generation_key_tests {
    use super::generation_of;

    #[test]
    fn only_the_writers_own_key_has_a_generation() {
        let hex = "0123456789abcdef".repeat(4);
        assert_eq!(
            generation_of(&format!("policy/9-{hex}.json"), "policy"),
            Some((None, 9))
        );
        for (name, scope) in [("a-1-9", "a-1"), ("7-9", "7"), ("-9", "")] {
            assert_eq!(
                generation_of(&format!("members/{name}-{hex}.json"), "members"),
                Some((Some(scope), 9))
            );
        }
        for key in [
            "policy/1-backup.json".to_owned(),
            format!("policy/09-{hex}.json"),
            format!("policy/{hex}.json"),
            format!("policy/+9-{hex}.json"),
            format!("policy/9-{}.json", hex.to_uppercase()),
            format!("policy/9-{hex}.bak"),
            format!("policy/inputs/9-{hex}.json"),
            format!("identity/9-{hex}.json"),
        ] {
            assert_eq!(generation_of(&key, "policy"), None, "{key}");
        }
    }
}

#[cfg(test)]
mod purge_tests {
    use super::*;
    use arrow_array::{ArrayRef, RecordBatch, RecordBatchIterator, StringArray};
    use std::sync::Arc;

    /// A purge keeps the readable rows of every step that it reads of a document, and
    /// its marker when no row of any is readable.
    #[tokio::test]
    async fn a_purge_reads_every_step_of_a_document() {
        let directory = crate::repo()
            .join("target")
            .canonicalize()
            .unwrap()
            .join(format!("purge-steps-{}", std::process::id()));
        let config = fyrr_core::config::parse(&format!(
            "[namespace]\nname='purge'\n[storage]\nuri='file://{}'\n\
             [embedding]\nendpoint='http://127.0.0.1:9/v1'\n\
             [[sources]]\nid='one'\ntype='test'\npermissions='sync'\n\
             [sources.intervals]\npermissions='5m'\n",
            directory.display()
        ))
        .unwrap()
        .config;
        let count = 2 * apply::STEP_ROWS + 1;
        // Of three steps all rows but the first are readable, the last alone, or none.
        for (readable, kept) in [(1..count, count - 1), (count - 1..count, 1), (0..0, 1)] {
            std::fs::remove_dir_all(&directory).ok();
            let rows: Vec<_> = (0..count)
                .map(|n| {
                    let (dimensions, element) = (
                        config.embedding.dimensions,
                        config.namespace.settings.dense_element,
                    );
                    let state = apply::DocumentState::default();
                    let row = apply::marker_row(dimensions, element, "one", "root", &state);
                    let row = row.unwrap();
                    let readers: Vec<String> = match readable.contains(&n) {
                        true => vec!["tok:a".into()],
                        false => Vec::new(),
                    };
                    let readers = prepare::string_lists(std::iter::once(&readers[..]));
                    let set: [(&str, ArrayRef); 2] = [
                        ("source_id", Arc::new(StringArray::from(vec!["one"]))),
                        ("readers", Arc::new(readers)),
                    ];
                    let mut columns = row.columns().to_vec();
                    for (name, column) in set {
                        columns[row.schema().index_of(name).unwrap()] = column;
                    }
                    RecordBatch::try_new(row.schema(), columns).unwrap()
                })
                .collect();
            let schema = rows[0].schema();
            let rows = arrow_select::concat::concat_batches(&schema, &rows).unwrap();
            let rows = RecordBatchIterator::new([Ok(rows)], schema);
            let dataset = Dataset::write(rows, directory.join("read").to_str().unwrap(), None)
                .await
                .unwrap();
            let mut steps = apply::Steps::default();
            purged(
                &config,
                &dataset,
                &config.sources[0],
                &["root".into()],
                &mut steps,
            )
            .await
            .unwrap();
            let left = steps.finish(&config).await.unwrap();
            let rows: usize = (left.iter()).map(|f| f.physical_rows.unwrap()).sum();
            assert_eq!(rows, kept, "{readable:?}");
        }

        // Batched multi-root purge: handles non-ASCII and single-quote root IDs,
        // keeps admitted rows for partially-readable roots, emits markers for
        // wholly-unreadable sync and fixed roots, and fails when a root is absent.
        // Kept rows come in scan order and the markers after them, in `roots` order.
        std::fs::remove_dir_all(&directory).ok();
        let multi_config = fyrr_core::config::parse(&format!(
            "[namespace]\nname='purge'\n[storage]\nuri='file://{}'\n\
             [embedding]\nendpoint='http://127.0.0.1:9/v1'\n\
             [[sources]]\nid='one'\ntype='test'\npermissions='sync'\n\
             [sources.intervals]\npermissions='5m'\n\
             [[sources]]\nid='fixed-denied'\ntype='test'\npermissions='fixed'\nreaders=[]\n",
            directory.display()
        ))
        .unwrap()
        .config;
        let make_row = |source: &str, root: &str, readers: &[&str], rev: &str| {
            let state = apply::DocumentState {
                revision: Some(rev.into()),
                ..apply::DocumentState::default()
            };
            let row = apply::marker_row(
                multi_config.embedding.dimensions,
                multi_config.namespace.settings.dense_element,
                source,
                root,
                &state,
            )
            .unwrap();
            let r: Vec<String> = readers.iter().map(|s| (*s).to_owned()).collect();
            let readers_col = prepare::string_lists(std::iter::once(&r[..]));
            let set: [(&str, ArrayRef); 2] = [
                ("source_id", Arc::new(StringArray::from(vec![source]))),
                ("readers", Arc::new(readers_col)),
            ];
            let mut columns = row.columns().to_vec();
            for (name, column) in set {
                columns[row.schema().index_of(name).unwrap()] = column;
            }
            RecordBatch::try_new(row.schema(), columns).unwrap()
        };
        // The root, revision and `content_purged` of each row held, in order.
        let written = |steps: &apply::Steps| -> Vec<(String, Option<String>, bool)> {
            let mut out = Vec::new();
            for batch in steps.held() {
                let roots = apply::strings(batch, "root_id").unwrap();
                for row in 0..batch.num_rows() {
                    let state = apply::state(batch, row).unwrap();
                    out.push((
                        roots.value(row).to_owned(),
                        state.revision,
                        state.content_purged,
                    ));
                }
            }
            out
        };
        let r_partial = "root'é-partial".to_owned();
        let r_partial_2 = "root'é-partial-2".to_owned();
        let r_denied = "root'é-denied".to_owned();
        let r_fixed = "root'é-fixed".to_owned();
        let batch_rows = vec![
            make_row("one", &r_partial, &[], "rev-p"),
            make_row("one", &r_partial, &["tok:a"], "rev-p"),
            make_row("one", &r_denied, &[], "rev-d"),
            make_row("one", &r_partial_2, &["tok:a"], "rev-q"),
            make_row("one", &r_partial_2, &[], "rev-q"),
            make_row("one", &r_denied, &[], "rev-d"),
            make_row("fixed-denied", &r_fixed, &["tok:a"], "rev-f"),
        ];
        let schema = batch_rows[0].schema();
        let combined = arrow_select::concat::concat_batches(&schema, &batch_rows).unwrap();
        let dataset = Dataset::write(
            RecordBatchIterator::new([Ok(combined)], schema),
            directory.join("batched").to_str().unwrap(),
            None,
        )
        .await
        .unwrap();

        let mut steps = apply::Steps::default();
        purged(
            &multi_config,
            &dataset,
            &multi_config.sources[0],
            &[r_denied.clone(), r_partial_2.clone(), r_partial.clone()],
            &mut steps,
        )
        .await
        .unwrap();
        let revision = |r: &str| Some(r.to_owned());
        assert_eq!(
            written(&steps),
            [
                (r_partial.clone(), revision("rev-p"), false),
                (r_partial_2.clone(), revision("rev-q"), false),
                (r_denied.clone(), revision("rev-d"), true),
            ]
        );

        // Fixed source projects only root_id/metadata_json and emits a marker even
        // when stored rows had readers.
        let mut fixed_steps = apply::Steps::default();
        purged(
            &multi_config,
            &dataset,
            &multi_config.sources[1],
            std::slice::from_ref(&r_fixed),
            &mut fixed_steps,
        )
        .await
        .unwrap();
        assert_eq!(
            written(&fixed_steps),
            [(r_fixed.clone(), revision("rev-f"), true)]
        );

        // Missing root fails cleanly with ChangedRowsInvalid.
        let mut missing_steps = apply::Steps::default();
        assert_eq!(
            purged(
                &multi_config,
                &dataset,
                &multi_config.sources[0],
                &[r_denied, "missing-root".into()],
                &mut missing_steps,
            )
            .await
            .unwrap_err(),
            WriterError::ChangedRowsInvalid
        );
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// Within one `turn_held` compaction loop, `purge_denied` runs once across
    /// consecutive compaction iterations when no authorization envelope drains,
    /// and re-runs immediately on the next iteration when a permission
    /// revocation envelope arrives and drains mid-loop.
    #[tokio::test]
    async fn compaction_loop_skips_redundant_purge_until_authorization_drains() {
        use object_store::ObjectStoreExt;
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        use std::time::Duration;

        let (_, root) = crate::lease::tests::local_config("compaction-purge-skip");
        let mut config = fyrr_core::config::parse(&format!(
            "[namespace]\nname='compaction-purge-skip'\n\
             [storage]\nuri='file://{}'\n\
             [embedding]\nendpoint='http://127.0.0.1:9/v1'\ndimensions=8\n\
             [[sources]]\nid='one'\ntype='test'\npermissions='sync'\n\
             [sources.intervals]\npermissions='5m'\n",
            root.display()
        ))
        .unwrap()
        .config;
        config.identity.hashing_key = Some(fyrr_core::config::SecretRef { env: "PATH".into() });
        crate::commit::create(&config).await.unwrap();

        let (store, ns) = namespace_store(&config).unwrap();
        // Seed two published fragments, each with a deletion so `run.narrow = true`
        // performs two compaction iterations in one `turn_held` pass.
        let make_row = |root_id: &str, readers: &[&str]| {
            let state = apply::DocumentState {
                revision: Some("r1".into()),
                publication_sequence: 1,
                permission: Some(apply::PermissionState {
                    revision: Some("p1".into()),
                    readers: readers.iter().map(|s| (*s).to_owned()).collect(),
                    containers: Vec::new(),
                }),
                ..apply::DocumentState::default()
            };
            let row = apply::marker_row(
                config.embedding.dimensions,
                config.namespace.settings.dense_element,
                "one",
                root_id,
                &state,
            )
            .unwrap();
            let r: Vec<String> = readers.iter().map(|s| (*s).to_owned()).collect();
            let readers_col = prepare::string_lists(std::iter::once(&r[..]));
            let set: [(&str, ArrayRef); 3] = [
                ("source_id", Arc::new(StringArray::from(vec!["one"]))),
                (
                    "searchable_text",
                    Arc::new(StringArray::from(vec!["hello"])),
                ),
                ("readers", Arc::new(readers_col)),
            ];
            let mut fields: Vec<_> = row.schema().fields().iter().cloned().collect();
            let mut columns = row.columns().to_vec();
            for (name, column) in set {
                columns[row.schema().index_of(name).unwrap()] = column;
            }
            for (name, kind) in &config.namespace.settings.attributes {
                let dt = kind.arrow_type();
                columns.push(arrow_array::new_null_array(&dt, 1));
                fields.push(Arc::new(arrow_schema::Field::new(name, dt, true)));
            }
            RecordBatch::try_new(Arc::new(arrow_schema::Schema::new(fields)), columns).unwrap()
        };
        let lease = LeaseGuard::acquire(&config).await.unwrap();
        let head = lease.head().await.unwrap();
        let mut work = lineage(&lease, &head);
        let uri = fyrr_storage::dataset_uri(&config);
        let frag0 = arrow_select::concat::concat_batches(
            &make_row("keep-0", &["tok:a"]).schema(),
            &[
                make_row("keep-0", &["tok:a"]),
                make_row("del-0", &["tok:a"]),
            ],
        )
        .unwrap();
        let frag1 = arrow_select::concat::concat_batches(
            &frag0.schema(),
            &[
                make_row("keep-1", &["tok:a"]),
                make_row("del-1", &["tok:a"]),
            ],
        )
        .unwrap();
        let schema = frag0.schema();
        let mut dataset = Dataset::write(
            RecordBatchIterator::new([Ok(frag0)], schema.clone()),
            uri.as_str(),
            None,
        )
        .await
        .unwrap();
        commit::record_transaction(&dataset, &mut work, 0)
            .await
            .unwrap();
        let before = dataset.version().version;
        dataset
            .append(RecordBatchIterator::new([Ok(frag1)], schema), None)
            .await
            .unwrap();
        commit::record_transaction(&dataset, &mut work, before)
            .await
            .unwrap();
        let vec_params = commit::vector_index_params(4, 1, 16, Default::default());
        let scalar_params = lance_index::scalar::ScalarIndexParams::default();
        let fts_params = lance_index::scalar::InvertedIndexParams::default().num_workers(1);
        for (col, name, kind) in [
            ("vector", "vector_idx", lance_index::IndexType::Vector),
            ("readers", "readers_idx", lance_index::IndexType::LabelList),
            ("record_id", "record_id_idx", lance_index::IndexType::BTree),
            ("root_id", "root_id_idx", lance_index::IndexType::BTree),
            ("source_id", "source_id_idx", lance_index::IndexType::Bitmap),
            (
                "source_uri",
                "source_uri_idx",
                lance_index::IndexType::BTree,
            ),
            (
                "source_type",
                "source_type_idx",
                lance_index::IndexType::Bitmap,
            ),
            ("project", "project_idx", lance_index::IndexType::Bitmap),
            ("author", "author_idx", lance_index::IndexType::Bitmap),
            (
                "updated_at",
                "updated_at_idx",
                lance_index::IndexType::BTree,
            ),
            (
                "attributes",
                "attributes_idx",
                lance_index::IndexType::LabelList,
            ),
            (
                "searchable_text",
                "fts_idx",
                lance_index::IndexType::Inverted,
            ),
        ] {
            let params: &dyn lance_index::IndexParams = match name {
                "vector_idx" => &vec_params,
                "fts_idx" => &fts_params,
                _ => &scalar_params,
            };
            let before = dataset.version().version;
            dataset
                .create_index(&[col], kind, Some(name.into()), params, true)
                .await
                .unwrap();
            commit::record_transaction(&dataset, &mut work, before)
                .await
                .unwrap();
        }
        commit::build_attribute_indexes(
            &config,
            &lease,
            &mut dataset,
            &mut work,
            &Default::default(),
        )
        .await
        .unwrap();
        let before = dataset.version().version;
        dataset
            .delete("root_id IN ('del-0', 'del-1')")
            .await
            .unwrap();
        commit::record_transaction(&dataset, &mut work, before)
            .await
            .unwrap();
        publish(&config, &lease, &dataset, head, work, false, false, None)
            .await
            .unwrap();

        // Case 1: two compaction iterations in one turn with no authorization drain ->
        // `purge_denied` runs only once (iteration 1), not on iteration 2 or 3.
        let calls = Arc::new(AtomicUsize::new(0));
        let mut run = Run {
            incarnation: lease.head().await.unwrap().incarnation,
            full: true,
            narrow: true,
            phase: Phase::Done,
            ..Run::default()
        };
        let mut log_read = commit::Read::default();
        let mut no_waits = || false;
        let mut turn = Boundaries {
            began: tokio::time::Instant::now(),
            first: Duration::ZERO,
            one_step: false,
            steps: 0,
            waits: &mut no_waits,
        };
        let outcome = purge::PURGE_DENIED_CALLS
            .scope(calls.clone(), async {
                Box::pin(turn_held(
                    &config,
                    &lease,
                    &mut run,
                    &mut turn,
                    &mut log_read,
                ))
                .await
            })
            .await
            .unwrap();
        assert_eq!(outcome, Outcome::Completed);
        assert_eq!(run.compaction_steps, 2);
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "compaction loop must not re-run purge_denied when no authorization drained"
        );
        lease.release().await.unwrap();

        // Case 2: seed two more fragments with deletions and inject a permissions
        // revocation envelope for `keep-3` right when iteration 1's `compact_step`
        // publishes. Iteration 2 must drain it and immediately re-run `purge_denied`.
        let mut lease = LeaseGuard::acquire(&config).await.unwrap();
        let head = lease.head().await.unwrap();
        let mut work = lineage(&lease, &head);
        let mut dataset = pinned(&config, &head).await.unwrap();
        let extra0_row = make_row("keep-2", &["tok:a"]);
        let schema = extra0_row.schema();
        let extra0 = arrow_select::concat::concat_batches(
            &schema,
            &[extra0_row, make_row("del-2", &["tok:a"])],
        )
        .unwrap();
        let extra1 = arrow_select::concat::concat_batches(
            &schema,
            &[
                make_row("keep-3", &["tok:a"]),
                make_row("del-3", &["tok:a"]),
            ],
        )
        .unwrap();
        let before = dataset.version().version;
        dataset
            .append(RecordBatchIterator::new([Ok(extra0)], schema.clone()), None)
            .await
            .unwrap();
        commit::record_transaction(&dataset, &mut work, before)
            .await
            .unwrap();
        let before = dataset.version().version;
        dataset
            .append(RecordBatchIterator::new([Ok(extra1)], schema), None)
            .await
            .unwrap();
        commit::record_transaction(&dataset, &mut work, before)
            .await
            .unwrap();
        let before = dataset.version().version;
        dataset
            .delete("root_id IN ('del-2', 'del-3')")
            .await
            .unwrap();
        commit::record_transaction(&dataset, &mut work, before)
            .await
            .unwrap();
        append_indexes(&config, &lease, &mut dataset, &mut work)
            .await
            .unwrap();
        publish(&config, &lease, &dataset, head, work, false, false, None)
            .await
            .unwrap();

        let mut revoke: fyrr_core::envelope::PreparedEnvelope = serde_json::from_str(include_str!(
            "../../../fixtures/contracts/prepared-envelope/permissions.json"
        ))
        .unwrap();
        revoke.namespace.clone_from(&config.namespace.name);
        revoke.source_id = "one".into();
        revoke.sequence = 1;
        revoke.lease_generation = 1;
        revoke.created_at = fyrr_core::clock::now();
        revoke.previous = None;
        revoke.cursor.start = None;
        revoke.cursor.end = "c1".into();
        revoke.envelope_id = revoke.derived_id();
        if let fyrr_core::envelope::EnvelopePayload::Permissions(payload) = &mut revoke.payload {
            payload.complete_read = true;
            payload.container_grants.clear();
            payload.documents.truncate(1);
            payload.documents[0].root_id = "keep-3".into();
            payload.documents[0].permission_revision = "p2".into();
            payload.documents[0].readers.clear();
            payload.documents[0].containers.clear();
        }
        let revoke_path = ns
            .clone()
            .join("envelopes")
            .join(format!("{}.json", revoke.envelope_id));
        let revoke_bytes = fyrr_core::write_contract(&revoke);
        let mut revoke_cursor: fyrr_core::connector::CursorState = serde_json::from_str(
            include_str!("../../../fixtures/contracts/connector-cursor/cursor.json"),
        )
        .unwrap();
        revoke_cursor.namespace.clone_from(&config.namespace.name);
        revoke_cursor.source_id = "one".into();
        revoke_cursor.kind = fyrr_core::connector::SyncKind::Permissions;
        revoke_cursor.cursor = Some("c1".into());
        revoke_cursor.sequence = revoke.sequence;
        revoke_cursor.rejection_generation = revoke.rejection_generation;
        revoke_cursor.lease = None;
        revoke_cursor.last = Some(fyrr_core::connector::LastEnvelope {
            sequence: revoke.sequence,
            id: revoke.envelope_id.clone(),
        });
        let cursor_path = ns.clone().join("cursors").join("one-permissions.json");
        let cursor_bytes = fyrr_core::write_contract(&revoke_cursor);
        let injected = Arc::new(AtomicBool::new(false));
        let head_puts = Arc::new(AtomicUsize::new(0));
        LeaseGuard::swap_store(&mut lease, |inner| {
            let injected = injected.clone();
            let head_puts = head_puts.clone();
            let store = store.clone();
            let revoke_path = revoke_path.clone();
            let revoke_bytes = revoke_bytes.clone();
            let cursor_path = cursor_path.clone();
            let cursor_bytes = cursor_bytes.clone();
            Arc::new(fyrr_storage::hooked::Hooked::new(inner).on_put(
                move |inner, path, payload, options| {
                    let injected = injected.clone();
                    let head_puts = head_puts.clone();
                    let store = store.clone();
                    let revoke_path = revoke_path.clone();
                    let revoke_bytes = revoke_bytes.clone();
                    let cursor_path = cursor_path.clone();
                    let cursor_bytes = cursor_bytes.clone();
                    async move {
                        let res = inner.put_opts(&path, payload, options).await;
                        if res.is_ok()
                            && path.as_ref().ends_with("/head.json")
                            && head_puts.fetch_add(1, Ordering::SeqCst) == 0
                            && !injected.swap(true, Ordering::SeqCst)
                        {
                            store.put(&revoke_path, revoke_bytes.into()).await.unwrap();
                            store.put(&cursor_path, cursor_bytes.into()).await.unwrap();
                        }
                        res
                    }
                },
            ))
        });

        let calls = Arc::new(AtomicUsize::new(0));
        let mut run = Run {
            incarnation: lease.head().await.unwrap().incarnation,
            full: true,
            narrow: true,
            phase: Phase::Done,
            ..Run::default()
        };
        let mut log_read = commit::Read::default();
        let mut no_waits = || false;
        let mut turn = Boundaries {
            began: tokio::time::Instant::now(),
            first: Duration::ZERO,
            one_step: false,
            steps: 0,
            waits: &mut no_waits,
        };
        let outcome = purge::PURGE_DENIED_CALLS
            .scope(calls.clone(), async {
                Box::pin(turn_held(
                    &config,
                    &lease,
                    &mut run,
                    &mut turn,
                    &mut log_read,
                ))
                .await
            })
            .await
            .unwrap();
        assert_eq!(outcome, Outcome::Completed);
        assert!(injected.load(Ordering::SeqCst));
        assert!(
            calls.load(Ordering::SeqCst) >= 2,
            "drained authorization mid-compaction must re-run purge_denied immediately"
        );
        // Verify `keep-3` was purged to its state marker in that same turn.
        let final_head = lease.head().await.unwrap();
        let final_ds = pinned(&config, &final_head).await.unwrap();
        let mut scan = final_ds.scan();
        scan.filter(&apply::keys_filter("one", &["keep-3".into()]))
            .unwrap();
        let batch = scan.try_into_batch().await.unwrap();
        assert_eq!(batch.num_rows(), 1);
        assert_eq!(
            apply::strings(&batch, "source_id").unwrap().value(0),
            apply::state_source("one")
        );
        assert!(apply::state(&batch, 0).unwrap().content_purged);

        lease.release().await.unwrap();
    }
}

#[cfg(test)]
mod chain_tests {
    use super::{Arc, Chain, GenerationPointer, Kept};

    fn kept(id: &str) -> Arc<Kept> {
        let pointer = GenerationPointer {
            object: String::new(),
            generation: 1,
            digest: String::new(),
        };
        Arc::new(Kept {
            publication_id: id.to_owned(),
            previous_publication_id: None,
            sequence: 1,
            lance_version: 1,
            committed_at: chrono::DateTime::UNIX_EPOCH,
            epoch: 1,
            policy: pointer.clone(),
            identity: pointer,
        })
    }

    /// What a run read is taken as it is only in the turn whose lease follows that of
    /// the turn before, of the same namespace incarnation, with no other holder between.
    #[test]
    fn what_a_run_read_is_kept_only_under_the_next_lease() {
        let mut chain = Chain::default();
        chain.follow("one", 4);
        chain.read.insert("a".to_owned(), kept("a"));
        chain.follow("one", 5);
        assert!(chain.read.contains_key("a"), "the next lease of the run");
        // Another holder took the lease between two turns.
        chain.follow("one", 7);
        assert!(chain.read.is_empty());
        chain.read.insert("a".to_owned(), kept("a"));
        chain.follow("two", 8);
        assert!(chain.read.is_empty(), "the namespace was created again");
        chain.read.insert("a".to_owned(), kept("a"));
        chain.follow("two", 8);
        assert!(
            chain.read.is_empty(),
            "the same epoch is not the next lease"
        );
    }
}

#[cfg(test)]
mod merge_run_tests {
    use super::{
        Extent, INDEX_SEGMENT_LIMIT, MAX_MERGE_SKIPPED, REWRITE_BYTES_PER_SECOND, SkipCache,
        compaction_fits, copy_rows, crowded_pair_rows, due, merge_skipped, runs, skip_merge,
    };

    #[test]
    fn a_compaction_prices_every_vector_index_it_encodes_again() {
        let config = |vectors: &str| {
            fyrr_core::config::parse(&format!(
                "[namespace]\nname='compaction'\n[namespace.write_api]\n{vectors}[storage]\n\
                 uri='s3://compaction'\n[embedding]\nendpoint='https://cache.invalid'\n\
                 dimensions=128\n"
            ))
            .unwrap()
            .config
        };
        let compaction_fits = |config, (rows, bytes)| {
            let fragments = 1;
            compaction_fits(
                config,
                Extent {
                    fragments,
                    rows,
                    bytes,
                },
            )
        };
        // One column of 128 dimensions: 107,288 rows fit half a 5-minute step against a model of
        // 4,096 partitions.
        let one = config("");
        assert!(compaction_fits(&one, (107_288, 0)));
        assert!(!compaction_fits(&one, (107_289, 0)));
        // Eight such columns: Lance encodes the rows into each, so an eighth of them fits.
        let eight = config(
            &(0..7)
                .map(|i| format!("[namespace.vectors.v{i}]\ndimensions=128\n"))
                .collect::<String>(),
        );
        assert!(compaction_fits(&eight, (13_411, 0)));
        assert!(!compaction_fits(&eight, (13_412, 0)));
        // A multi-vector attribute holds as many vectors as the files have room for, 256 bytes
        // each (`f16`), and at least one a row.
        let multi = config("[namespace.vectors.parts]\ndimensions=128\nmulti=true\n");
        assert!(compaction_fits(&multi, (53_644, 0)));
        assert!(!compaction_fits(&multi, (53_645, 0)));
        assert!(compaction_fits(&multi, (1_000, 100_000 * 256)));
        assert!(!compaction_fits(&multi, (1_000, 107_000 * 256)));
        // The other indexes: all of the work fits half a 5-minute step.
        let files = |seconds: f64| (seconds * REWRITE_BYTES_PER_SECOND) as u64;
        assert!(compaction_fits(&one, (0, files(150.0))));
        assert!(!compaction_fits(&one, (1_000, files(150.0))));
        assert!(compaction_fits(&one, (107_288, files(75.0))));
        assert!(!compaction_fits(&one, (107_288, files(76.0))));
    }

    #[test]
    fn the_runs_of_a_step_are_the_neighbors_that_fit_it_together() {
        let run = |rows: &[u64]| {
            let size = |&rows| Extent {
                fragments: 1,
                rows,
                bytes: 0,
            };
            let sizes: Vec<_> = rows.iter().map(size).collect();
            let runs = runs(&sizes, &mut Extent::default(), |all| all.rows <= 10);
            let ends = runs.iter().map(|run| (run.start, run.end));
            ends.collect::<Vec<_>>()
        };
        assert!(run(&[]).is_empty());
        assert!(run(&[1]).is_empty());
        assert_eq!(run(&[1, 1, 1]), [(0, 3)]);
        assert_eq!(run(&[4, 4, 4]), [(0, 2)]);
        // A fragment too large for its neighbor, or for a step, stays, and the rest goes on.
        assert_eq!(run(&[9, 4, 4, 4]), [(1, 3)]);
        assert_eq!(run(&[11, 11, 5, 5]), [(2, 4)]);
        assert_eq!(run(&[4, 4, 11, 1, 1]), [(0, 2), (3, 5)]);
        assert!(run(&[9, 9, 9]).is_empty());
        assert!(run(&[9, 2, 9]).is_empty());
        assert_eq!(run(&[1; 30]), [(0, 10)]);
    }

    #[test]
    fn the_smallest_pair_is_of_neighbors_in_fragment_order_and_of_a_crowded_index_only() {
        let crowded = |extra: Vec<(u32, u64)>| {
            // Past the limit, in fragment order from 1000 on, each of a full step of 100 rows.
            let full = (0..INDEX_SEGMENT_LIMIT as u32).map(|i| (1000 + i, 100));
            full.chain(extra).collect::<Vec<_>>()
        };
        assert_eq!(crowded_pair_rows(vec![(0, 40), (1, 40)]), None);
        assert_eq!(crowded_pair_rows(crowded(vec![])), None);
        // Every pair is above a step of 100 rows: no merge is due.
        assert_eq!(crowded_pair_rows(crowded(vec![(2000, 100)])), Some(200));
        // The manifest order is not the fragment order: the 40s are not neighbors.
        assert_eq!(
            crowded_pair_rows(crowded(vec![(500, 40), (550, 100), (600, 40)])),
            Some(140)
        );
        assert_eq!(
            crowded_pair_rows(crowded(vec![(2000, 40), (2001, 60)])),
            Some(100)
        );
    }

    #[test]
    fn a_skip_recorded_before_the_run_publishes_keeps_due_false_for_that_version() {
        let config = fyrr_core::config::parse(
            "[namespace]\nname='due-skip'\n[storage]\nuri='s3://due-skip'\n[embedding]\n\
                endpoint='https://cache.invalid'\n",
        )
        .unwrap()
        .config;
        let mut manifest: fyrr_core::publication::ContentManifest = serde_json::from_str(
            include_str!("../../../fixtures/contracts/content-manifest/manifest.json"),
        )
        .unwrap();
        // Just maintained, and holding every index the settings ask for, so that only a crowded
        // vector index with a pair that fits one step is due.
        manifest.maintenance_completed_at = Some(fyrr_core::clock::now());
        manifest.indexes = fyrr_reader::search::attribute_indexes(
            &config.namespace.settings.attributes,
            &config.namespace.settings.attribute_indexes,
        )
        .map(|(_, name, _)| fyrr_core::publication::IndexIdentity {
            name,
            uuid: "00000000-0000-0000-0000-000000000000".into(),
            partitions: None,
        })
        .collect();
        manifest.settings.namespace.attribute_indexes.clear();
        assert!(!due(&config, &manifest).any());
        manifest.merge_pair_rows.insert("vector_idx".into(), 1);
        assert!(due(&config, &manifest).any());
        // The merge ran out of time at the version the run began with, and the run then failed
        // before it published: the manifest is still that version.
        skip_merge(
            "due-skip",
            &manifest.incarnation,
            "vector_idx",
            manifest.lance_version,
        );
        assert!(!due(&config, &manifest).any());
        // The namespace deleted and created again under its name: its new dataset reached the
        // same version, with the same crowded index. The skip was of the deleted one.
        let deleted = std::mem::replace(&mut manifest.incarnation, "inc-recreated".into());
        assert!(due(&config, &manifest).any());
        // The incarnation that skipped it, at its next version, may merge again.
        manifest.incarnation = deleted;
        skip_merge(
            "due-skip",
            &manifest.incarnation,
            "vector_idx",
            manifest.lance_version,
        );
        manifest.lance_version += 1;
        assert!(due(&config, &manifest).any());

        // Each vector index is compared against `copy_rows` for its own dimensions,
        // not the namespace's widest vector column.
        let multi = fyrr_core::config::parse(
            "[namespace]\nname='due-dims'\n[namespace.write_api]\n\
             [namespace.vectors.wide]\ndimensions=3072\n\
             [storage]\nuri='s3://due-dims'\n[embedding]\n\
             endpoint='https://cache.invalid'\ndimensions=128\n",
        )
        .unwrap()
        .config;
        let wide_index = fyrr_core::attributes::vector_index_name("wide");
        let wide_limit = copy_rows(&multi, 3072);
        let narrow_limit = copy_rows(&multi, 128);
        assert!(wide_limit < narrow_limit);
        let between = wide_limit + 1;

        manifest.merge_pair_rows.clear();
        manifest
            .merge_pair_rows
            .insert("vector_idx".into(), between);
        assert!(
            due(&multi, &manifest).step,
            "narrow 128-dim index within its own copy_rows must be due despite 3072-dim sibling"
        );
        manifest.merge_pair_rows.clear();
        manifest.merge_pair_rows.insert(wide_index.clone(), between);
        assert!(
            !due(&multi, &manifest).step,
            "wide 3072-dim index above its own copy_rows must not be due"
        );
        manifest.merge_pair_rows.insert(wide_index, wide_limit);
        assert!(due(&multi, &manifest).step);
    }

    #[test]
    fn a_skipped_index_waits_for_a_new_version_of_its_incarnation() {
        assert!(!merge_skipped("skip-ns", "a", "vector_idx", 7));
        skip_merge("skip-ns", "a", "vector_idx", 7);
        assert!(merge_skipped("skip-ns", "a", "vector_idx", 7));
        // A head read before the skip, at an earlier version, leaves it in place.
        assert!(!merge_skipped("skip-ns", "a", "vector_idx", 6));
        assert!(merge_skipped("skip-ns", "a", "vector_idx", 7));
        assert!(!merge_skipped("skip-ns", "a", "readers_idx", 7));
        assert!(!merge_skipped("other-ns", "a", "vector_idx", 7));
        // Another incarnation of the name at the same version: never the skipped dataset.
        assert!(!merge_skipped("skip-ns", "b", "vector_idx", 7));
        skip_merge("skip-ns", "a", "vector_idx", 7);
        assert!(!merge_skipped("skip-ns", "a", "vector_idx", 8));
        assert!(
            !merge_skipped("skip-ns", "a", "vector_idx", 7),
            "a later version ends it"
        );
    }

    /// The registry holds what can still suppress a merge, bounded at
    /// `MAX_MERGE_SKIPPED` with LRU eviction: a lookup of its incarnation at a
    /// later version retires an entry, a lookup of another incarnation leaves it,
    /// and exceeding the cap evicts the least-recently-used inactive entries
    /// while keeping recently checked active namespaces.
    #[test]
    fn skips_of_namespaces_that_moved_on_are_retired() {
        let mut cache = SkipCache::new(MAX_MERGE_SKIPPED);
        for n in 0..MAX_MERGE_SKIPPED {
            cache.record(&format!("churn-{n}"), "a", "vector_idx", 7);
        }
        assert_eq!(cache.len(), MAX_MERGE_SKIPPED);
        for n in 0..MAX_MERGE_SKIPPED {
            assert!(!cache.is_skipped(&format!("churn-{n}"), "b", "vector_idx", 7));
        }
        assert_eq!(
            cache.len(),
            MAX_MERGE_SKIPPED,
            "another incarnation ends none"
        );
        for n in 0..MAX_MERGE_SKIPPED {
            assert!(!cache.is_skipped(&format!("churn-{n}"), "a", "vector_idx", 8));
        }
        assert_eq!(cache.len(), 0);

        // Bounded LRU eviction: inserting past cap evicts the least-recently-used
        // entry while keeping an entry refreshed by a live skip hit.
        let mut bounded = SkipCache::new(3);
        bounded.record("hot", "a", "vector_idx", 7);
        bounded.record("cold-1", "a", "vector_idx", 7);
        bounded.record("cold-2", "a", "vector_idx", 7);
        assert!(bounded.is_skipped("hot", "a", "vector_idx", 7));
        bounded.record("new-3", "a", "vector_idx", 7);
        assert_eq!(bounded.len(), 3);
        assert!(
            bounded.is_skipped("hot", "a", "vector_idx", 7),
            "recently checked active namespace must survive LRU eviction"
        );
        assert!(
            !bounded.is_skipped("cold-1", "a", "vector_idx", 7),
            "least-recently-used namespace must be evicted past cap"
        );
        assert!(bounded.is_skipped("cold-2", "a", "vector_idx", 7));
        assert!(bounded.is_skipped("new-3", "a", "vector_idx", 7));
    }

    /// A namespace deleted and created again skips a merge at v121; a concurrent pass then reads
    /// a late manifest of the deleted incarnation at v120. That lookup neither uses the new skip
    /// nor ends it: the next lookup of the new incarnation at v121 is still skipped.
    #[test]
    fn delayed_manifest_of_deleted_incarnation_preserves_current_skip() {
        skip_merge("late-ns", "old", "vector_idx", 120);
        skip_merge("late-ns", "new", "vector_idx", 121);
        assert!(!merge_skipped("late-ns", "old", "vector_idx", 120));
        assert!(!merge_skipped("late-ns", "old", "vector_idx", 121));
        assert!(merge_skipped("late-ns", "new", "vector_idx", 121));
        // A due() of the old incarnation's manifest, the same: it does not suppress the merge
        // of the old dataset, and leaves the new skip.
        let config = fyrr_core::config::parse(
            "[namespace]\nname='late-ns'\n[storage]\nuri='s3://late-ns'\n[embedding]\n\
                endpoint='https://cache.invalid'\n",
        )
        .unwrap()
        .config;
        let mut manifest: fyrr_core::publication::ContentManifest = serde_json::from_str(
            include_str!("../../../fixtures/contracts/content-manifest/manifest.json"),
        )
        .unwrap();
        manifest.maintenance_completed_at = Some(fyrr_core::clock::now());
        manifest.indexes = fyrr_reader::search::attribute_indexes(
            &config.namespace.settings.attributes,
            &config.namespace.settings.attribute_indexes,
        )
        .map(|(_, name, _)| fyrr_core::publication::IndexIdentity {
            name,
            uuid: "00000000-0000-0000-0000-000000000000".into(),
            partitions: None,
        })
        .collect();
        manifest.settings.namespace.attribute_indexes.clear();
        manifest.merge_pair_rows.insert("vector_idx".into(), 1);
        manifest.incarnation = "old".into();
        manifest.lance_version = 120;
        assert!(due(&config, &manifest).any());
        manifest.incarnation = "new".into();
        manifest.lance_version = 121;
        assert!(
            !due(&config, &manifest).any(),
            "the new incarnation's skip holds"
        );
    }

    /// Overdue maintenance bounds how long a turn ignores waiting writes well below the write
    /// API's 600 s answer deadline and never starts another full step when budget is nearly
    /// exhausted, while still allowing multiple fast steps per turn.
    #[tokio::test(start_paused = true)]
    async fn overdue_boundaries_bound_turn_well_below_answer_deadline() {
        use super::{Boundaries, overdue_first};
        use std::time::Duration;

        let step_max = Duration::from_secs(300);
        let first = overdue_first(step_max);
        assert!(
            first + step_max < Duration::from_secs(400),
            "worst-case hold {}s is too close to the 600s answer deadline",
            (first + step_max).as_secs()
        );

        let mut waits = || true;
        let mut fast = Boundaries {
            began: tokio::time::Instant::now(),
            first,
            one_step: false,
            steps: 0,
            waits: &mut waits,
        };
        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(
            !fast.step(),
            "fast overdue steps should continue past one step"
        );
        tokio::time::advance(first).await;
        assert!(fast.step(), "overdue turn must yield once its budget ends");

        // A single slow step taking 299 s must not start a second 300 s step.
        let mut no_local_waits = || false;
        let mut slow = Boundaries {
            began: tokio::time::Instant::now(),
            first,
            one_step: false,
            steps: 0,
            waits: &mut no_local_waits,
        };
        tokio::time::advance(Duration::from_secs(299)).await;
        assert!(
            slow.step(),
            "slow overdue step at 299s must yield instead of starting another 300s step"
        );

        // Smaller configured step_max_duration is bounded proportionally too.
        let small_step = Duration::from_secs(2);
        let small_first = overdue_first(small_step);
        let mut writes_wait = || true;
        let mut small = Boundaries {
            began: tokio::time::Instant::now(),
            first: small_first,
            one_step: false,
            steps: 0,
            waits: &mut writes_wait,
        };
        tokio::time::advance(Duration::from_millis(500)).await;
        assert!(!small.step());
        tokio::time::advance(Duration::from_millis(1400)).await;
        assert!(small.step());
    }

    /// Once a full maintenance run starts (`due.run = Some`), a subsequent
    /// publication whose manifest has `due.run = None` (e.g. after compaction
    /// cleared `_deletions/`) must not downgrade the in-flight run to `step_only`
    /// or end it prematurely before cleanup and `maintenance_completed_at`.
    #[tokio::test]
    async fn full_run_stays_full_when_due_run_clears_mid_flight() {
        use super::{Due, Run};
        let (config, _root) = crate::lease::tests::created("sticky-full").await;
        let head = fyrr_storage::optional_head(&config).await.unwrap().unwrap();
        let mut run = Run::default();
        run.note(&Due {
            step: false,
            run: Some(fyrr_core::clock::now()),
            incarnation: head.incarnation.clone(),
        });
        assert!(!run.step_only());
        run.note(&Due {
            step: true,
            run: None,
            incarnation: head.incarnation.clone(),
        });
        assert!(
            !run.step_only(),
            "clearing due.run mid-flight must not downgrade a full run to step_only"
        );
        let outcome = super::turn(&config, &mut run, true, &mut || false)
            .await
            .unwrap();
        assert_eq!(outcome, super::Outcome::GoesOn);

        // A new incarnation with only `step = true` resets `full` and stays step-only.
        run.note(&Due {
            step: true,
            run: None,
            incarnation: "other-incarnation".into(),
        });
        assert!(run.step_only());
    }

    /// At the `turn_held` level, an incomplete cleanup phase (`Deadline` or
    /// `HeadMoved`) must leave the phase un-advanced and must not stamp
    /// `maintenance_completed_at` on the served manifest.
    #[tokio::test]
    async fn turn_held_does_not_advance_cleanup_or_stamp_completed_on_incomplete_cleanup() {
        use super::{
            Boundaries, LeaseGuard, Outcome, Phase, Run, WriterError, commit, namespace_store,
            turn_held,
        };
        use object_store::ObjectStoreExt;
        use std::sync::atomic::AtomicBool;
        use std::time::{Duration, SystemTime};

        let (_, root) = crate::lease::tests::local_config("turn-held-incomplete-cleanup");
        let mut config = fyrr_core::config::parse(&format!(
            "[namespace]\nname='turn-held-incomplete-cleanup'\n\
             [namespace.write_api]\nopen=true\n\
             [storage]\nuri='file://{}'\n\
             [embedding]\nendpoint='http://127.0.0.1:9/v1'\ndimensions=8\n",
            root.display()
        ))
        .unwrap()
        .config;
        config.identity.hashing_key = Some(fyrr_core::config::SecretRef { env: "PATH".into() });
        crate::commit::create(&config).await.unwrap();

        let initial = fyrr_storage::optional_head(&config).await.unwrap().unwrap();
        let (writes, mut queue) = crate::commit::Queue::new();
        let (write, reply) = crate::commit::direct::tests::write(&config, &initial.incarnation);
        assert!(writes.send(write).is_ok());
        crate::commit::direct(&config, &mut queue, false, &AtomicBool::new(false), &|| {
            false
        })
        .await
        .unwrap();
        assert!(matches!(reply.await, Ok(Ok(_))));

        // Seed both an old orphan sidecar and an old local staging file.
        let (store, ns) = namespace_store(&config).unwrap();
        let ns_dir = root.join("namespaces").join(&config.namespace.name);
        let digest = fyrr_core::pages::digest(b"orphan");
        let orphan_key = fyrr_core::pages::sidecar_key("data/gone.lance", &digest).unwrap();
        store
            .put(
                &object_store::path::Path::from(format!("{ns}/{orphan_key}")),
                "orphan".into(),
            )
            .await
            .unwrap();
        let orphan = ns_dir.join(&orphan_key);
        let old = SystemTime::from(fyrr_core::clock::now())
            - fyrr_core::limits::VERSION_GRACE
            - Duration::from_secs(60);
        std::fs::OpenOptions::new()
            .write(true)
            .open(&orphan)
            .unwrap()
            .set_times(std::fs::FileTimes::new().set_modified(old))
            .unwrap();
        let staging_file = ns_dir.join("dataset.lance").join("abandoned-0#1");
        std::fs::write(&staging_file, b"abandoned").unwrap();
        std::fs::OpenOptions::new()
            .write(true)
            .open(&staging_file)
            .unwrap()
            .set_times(std::fs::FileTimes::new().set_modified(old))
            .unwrap();

        let lease = LeaseGuard::acquire(&config).await.unwrap();
        let head = lease.head().await.unwrap();
        let mut run = Run {
            incarnation: head.incarnation.clone(),
            full: true,
            compacted: true,
            phase: Phase::Versions,
            ..Run::default()
        };
        let mut log_read = commit::Read::default();
        let mut no_waits = || false;
        let mut turn = Boundaries {
            began: tokio::time::Instant::now(),
            first: Duration::ZERO,
            one_step: false,
            steps: 0,
            waits: &mut no_waits,
        };

        // Case 1: `head.content` moves in storage under the same lease holder/epoch
        // before `orphan_sidecars` deletes -> `cleanup_versions` propagates `HeadMoved`,
        // `turn_held` skips `local_staging`, returns `Outcome::GoesOn`, leaves
        // `Phase::Versions`, and does not stamp `maintenance_completed_at`.
        let mut moved = head.clone();
        moved.content.as_mut().unwrap().publication_id = format!("pub-{}", "f".repeat(32));
        store
            .put(
                &ns.clone().join("head.json"),
                fyrr_core::write_contract(&moved).into(),
            )
            .await
            .unwrap();
        let outcome = Box::pin(turn_held(
            &config,
            &lease,
            &mut run,
            &mut turn,
            &mut log_read,
        ))
        .await
        .unwrap();
        assert_eq!(outcome, Outcome::GoesOn);
        assert_eq!(
            run.phase,
            Phase::Versions,
            "HeadMoved during cleanup_versions must leave the phase un-advanced"
        );
        assert!(
            orphan.exists(),
            "orphan sidecar must not be deleted once head moved"
        );
        assert!(
            staging_file.exists(),
            "local_staging must be skipped once cleanup_versions returns HeadMoved"
        );
        let manifest = commit::previous_manifest(store.as_ref(), &ns, &head)
            .await
            .unwrap()
            .unwrap();
        assert!(
            manifest.maintenance_completed_at.is_none(),
            "HeadMoved during cleanup must not stamp maintenance_completed_at"
        );

        // Case 2: restore `head.json` and trigger the step deadline *inside phase 1
        // deletion* (`orphan_sidecars` -> `delete_each` -> `held_in_storage()`, after
        // `retained_kept` has succeeded) -> returns `MaintenanceStepDeadline`, leaves
        // `Phase::Versions`, leaves `orphan` and `staging_file` on disk, and does
        // not stamp `maintenance_completed_at`.
        let mut clean_head = head.clone();
        clean_head.lease = None;
        store
            .put(
                &ns.clone().join("head.json"),
                fyrr_core::write_contract(&clean_head).into(),
            )
            .await
            .unwrap();
        let mut deadline_config = config.clone();
        deadline_config.writer.maintenance.step_max_duration =
            fyrr_core::units::ConfigDuration::from_secs(1);
        let mut deadline_lease = LeaseGuard::acquire(&deadline_config).await.unwrap();
        let fired = std::sync::Arc::new(AtomicBool::new(false));
        LeaseGuard::swap_store(&mut deadline_lease, |inner| {
            let fired = fired.clone();
            std::sync::Arc::new(fyrr_storage::hooked::Hooked::new(inner).on_get(
                move |inner, path, options| {
                    let fired = fired.clone();
                    async move {
                        let res = inner.get_opts(&path, options).await;
                        if path.as_ref().ends_with("/head.json")
                            && !fired.swap(true, std::sync::atomic::Ordering::SeqCst)
                        {
                            tokio::time::advance(Duration::from_secs(2)).await;
                        }
                        res
                    }
                },
            ))
        });
        tokio::time::pause();
        run.phase = Phase::Versions;
        let err = Box::pin(turn_held(
            &deadline_config,
            &deadline_lease,
            &mut run,
            &mut turn,
            &mut log_read,
        ))
        .await
        .unwrap_err();
        tokio::time::resume();
        assert!(
            fired.load(std::sync::atomic::Ordering::SeqCst),
            "deadline must fire during phase 1 cleanup's held_in_storage check, not in retained_kept"
        );
        assert_eq!(err, WriterError::MaintenanceStepDeadline);
        assert_eq!(
            run.phase,
            Phase::Versions,
            "deadline during the versions cleanup must leave the phase un-advanced"
        );
        assert!(
            orphan.exists(),
            "orphan sidecar must not be deleted after deadline fires in held_in_storage"
        );
        assert!(
            staging_file.exists(),
            "local_staging must not run after phase 1 cleanup hits deadline"
        );
        let after_deadline = fyrr_storage::optional_head(&config).await.unwrap().unwrap();
        let manifest = commit::previous_manifest(store.as_ref(), &ns, &after_deadline)
            .await
            .unwrap()
            .unwrap();
        assert!(
            manifest.maintenance_completed_at.is_none(),
            "deadline during cleanup must not stamp maintenance_completed_at"
        );
        let _ = deadline_lease.release().await;

        // Case 3: once unobstructed under a fresh lease, `turn_held` completes cleanup
        // from phase 1 and stamps `maintenance_completed_at`.
        let mut clean_head = head;
        clean_head.lease = None;
        store
            .put(
                &ns.clone().join("head.json"),
                fyrr_core::write_contract(&clean_head).into(),
            )
            .await
            .unwrap();
        let fresh_lease = LeaseGuard::acquire(&config).await.unwrap();
        run.phase = Phase::Versions;
        let outcome = Box::pin(turn_held(
            &config,
            &fresh_lease,
            &mut run,
            &mut turn,
            &mut log_read,
        ))
        .await
        .unwrap();
        assert_eq!(outcome, Outcome::Completed);
        assert_eq!(run.phase, Phase::Done);
        assert!(!orphan.exists());
        assert!(!staging_file.exists());
        let finished = fresh_lease.head().await.unwrap();
        let finished_manifest = commit::previous_manifest(store.as_ref(), &ns, &finished)
            .await
            .unwrap()
            .unwrap();
        assert!(finished_manifest.maintenance_completed_at.is_some());

        let _ = fresh_lease.release().await;
    }
}
