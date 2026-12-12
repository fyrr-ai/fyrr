//! Single-writer publication. The serving-head CAS is the sole visibility point.

use crate::lease::LeaseGuard;
use crate::maintenance::Due;
use crate::prepare::{chunk_identity, put_immutable, store_params};
use crate::{Result, WriterError};
use futures::{StreamExt, TryStreamExt};
use fyrr_core::config::{Config, ProcessEnvironment};
use fyrr_core::connector::SyncKind;
use fyrr_core::envelope::*;
use fyrr_core::identity::*;
use fyrr_core::publication::*;
use fyrr_core::write_contract;
use fyrr_reader::embedding::{digest, identity};
use fyrr_reader::storage::{dataset_uri, hash_principal, namespace_location, namespace_store};
use lance::Dataset;
use lance::dataset::transaction::Operation;
use lance::index::DatasetIndexExt;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;

mod chain;
mod copy;
pub(crate) mod direct;
mod group;
mod indexes;
mod lance_steps;
mod log;
mod namespace;
mod publication;
mod select;
mod taken;

#[cfg(test)]
use chain::walk;
pub(crate) use chain::{
    Chain, Facts, Link, State, chains, chains_of, classify, confirmed, delivered_since_read,
    every_chain, named_by, publishes, stored_link,
};
pub(crate) use copy::copy;
pub(crate) use direct::{GAP, Queue, TURN, Write, direct};
#[cfg(test)]
use fyrr_core::connector::LastEnvelope;
#[cfg(test)]
use fyrr_core::limits::{MAX_ENVELOPE_BYTES, MAX_PENDING_CONTENT_ENVELOPES};
pub(crate) use group::{
    Outcome, change_schema, check_schema_change, commit_as, commit_one, drop_attribute_indexes,
    part_before, switched_off,
};
pub(crate) use indexes::{
    VECTOR_SAMPLE_RATE, add_attribute_columns, build_attribute_indexes, vector_index_params,
};
use lance_steps::INDEXES;
pub(crate) use lance_steps::{apply_staged, is_not_found, native_step, record_transaction};
use log::pending_of;
pub(crate) use log::{
    ChainLog, Read, chain_log, envelope_id_of, read_envelopes, read_envelopes_with, read_run,
    run_of,
};
#[cfg(test)]
use log::{Kept, READ_BYTES_MAX};
pub use log::{envelope_objects, pending};
pub(crate) use namespace::namespace_settings;
pub(crate) use namespace::sources_allowed;
#[cfg(test)]
pub(crate) use namespace::tests as namespace_tests;
pub(crate) use namespace::{configured_identity, takes_row_key};
pub(crate) use namespace::{create, set_read_only};
pub(crate) use namespace::{create_with, in_use, remove};
pub use namespace::{delete, set_read_only_held};
pub(crate) use namespace::{deleting, fence_of};
pub(crate) use namespace::{ensure_writable, publish_policy, rewritable_policy};
pub(crate) use publication::{
    PublishOptions, previous_manifest, publish, published_index, rewritable_manifest,
};
pub(crate) use select::commit_group;
use select::envelope_work;
#[cfg(test)]
use taken::{TAKEN_BYTES_KEPT, TAKEN_BYTES_MAX, hold_taken};
pub use taken::{Taken, taken};
pub(crate) use taken::{
    advance, authorization_pending, hold_published, open_rejections, served_files, served_manifest,
};
use taken::{blocked_sources, served};

/// A receipt is a projection of a published manifest, never a stored artifact.
#[derive(Debug, serde::Serialize)]
pub struct CommitReceipt {
    pub lance_version: u64,
    pub publication_id: Option<String>,
    pub envelope_ids: Vec<String>,
}

/// Recover a lost receipt even after a subsequent publication moved the head.
pub async fn receipt(config: &Config, envelope_id: &str) -> Result<CommitReceipt> {
    if chain_position(envelope_id).is_none() {
        return Err(WriterError::EnvelopeIdInvalid);
    }
    let (store, root) = namespace_store(config)?;
    let head: ServingHead =
        fyrr_reader::storage::read_contract(store.as_ref(), &root.clone().join("head.json"))
            .await?;
    if head.namespace != config.namespace.name {
        return Err(WriterError::PublicationNamespaceInvalid);
    }
    // The kept publications name the one that applied it.
    let mut oldest = None;
    let mut open = false;
    let mut chain = fyrr_reader::storage::manifest_chain(
        store,
        root,
        head.content.as_ref().map(|p| p.manifest.clone()),
    );
    while let Some(manifest) = chain.try_next().await? {
        if manifest.namespace != config.namespace.name {
            return Err(WriterError::PublicationNamespaceInvalid);
        }
        if manifest.envelope_ids.iter().any(|id| id == envelope_id) {
            return Ok(CommitReceipt {
                lance_version: manifest.lance_version,
                publication_id: Some(manifest.publication_id),
                envelope_ids: manifest.envelope_ids,
            });
        }
        open |= manifest.open_rejections.iter().any(|id| id == envelope_id);
        oldest = Some(manifest);
    }
    // What the oldest kept one had taken, a publication before it may have applied.
    let gone = oldest.is_some_and(|manifest| {
        manifest.previous_publication_id.is_some() && Taken::of(&manifest).contains(envelope_id)
    });
    Err(if gone && !open {
        WriterError::ReceiptExpired
    } else {
        WriterError::ReceiptUnpublished
    })
}

/// What one committer tick did.
#[derive(Debug)]
pub(crate) struct Tick {
    /// It took the lease and published, rather than finding nothing to commit.
    pub published: bool,
    /// What maintenance the served version shows due.
    pub(crate) maintenance: Due,
}

/// What identifies a pinned dataset: the storage, the namespace, its
/// incarnation and the Lance version its head serves.
type PinKey = (String, String, String, u64);
/// The key of the kept dataset, and the dataset, under its storage and
/// namespace. A service ticks only its configured namespace, so it holds at
/// most one entry.
type PinMap = std::collections::HashMap<(String, String), (PinKey, std::sync::Arc<Dataset>)>;

/// The pinned dataset of each namespace's served version, kept by a writer
/// service between ticks: an idle tick under the same head opens none. A
/// namespace deleted and created again has another incarnation, so it never
/// takes the handle of the one before; an entry is dropped when a tick of its
/// namespace fails.
#[derive(Debug, Default)]
pub(crate) struct Pins(tokio::sync::Mutex<PinMap>);

impl Pins {
    fn namespace(config: &Config) -> (String, String) {
        (config.storage.uri.clone(), config.namespace.name.clone())
    }

    /// The pinned dataset of `head`'s served version, opened only when it is
    /// not the one kept.
    pub(crate) async fn pinned(
        &self,
        config: &Config,
        head: &ServingHead,
    ) -> Result<std::sync::Arc<Dataset>> {
        let content = head
            .content
            .as_ref()
            .ok_or(WriterError::PublicationUnavailable)?;
        let namespace = Self::namespace(config);
        let key = (
            namespace.0.clone(),
            namespace.1.clone(),
            head.incarnation.clone(),
            content.lance_version,
        );
        let mut kept = self.0.lock().await;
        if let Some((held, dataset)) = kept.get(&namespace)
            && *held == key
        {
            return Ok(dataset.clone());
        }
        kept.remove(&namespace);
        let dataset = std::sync::Arc::new(fyrr_reader::storage::pinned(config, head).await?);
        kept.insert(namespace, (key, dataset.clone()));
        Ok(dataset)
    }

    async fn forget(&self, config: &Config) {
        self.0.lock().await.remove(&Self::namespace(config));
    }
}

/// A service stops only between fully published groups, then releases its lease.
/// The lease costs two writes of the head, so a namespace with nothing to
/// commit is looked at by reads alone: the answer says whether the lease was
/// taken.
pub(crate) async fn commit_until_stopped(
    config: &Config,
    stage_timings: bool,
    stop: Option<&std::sync::atomic::AtomicBool>,
    pins: Option<&Pins>,
) -> Result<(CommitReceipt, Tick)> {
    let result = tick(config, stage_timings, stop, pins).await;
    if result.is_err()
        && let Some(pins) = pins
    {
        pins.forget(config).await;
    }
    result
}

async fn tick(
    config: &Config,
    stage_timings: bool,
    stop: Option<&std::sync::atomic::AtomicBool>,
    pins: Option<&Pins>,
) -> Result<(CommitReceipt, Tick)> {
    // The head, the settings and every waiting envelope read before the lease.
    let idle_start = std::time::Instant::now();
    let head = crate::lease::LeaseGuard::peek(config).await?;
    // Every tick takes the namespace's current settings: a long-running service
    // must not judge batches by the settings of a namespace it served before.
    let (store, root) = namespace_store(config)?;
    // An idle tick takes the policy this process holds; a commit reads it again.
    let mut policy: PolicyArtifact = (*fyrr_reader::storage::artifact::<PolicyArtifact>(
        config,
        store.as_ref(),
        &root,
        &head.incarnation,
        &head.policy,
    )
    .await?)
        .clone();
    policy.schema_version = crate::lease::rewritten::<PolicyArtifact>(policy.schema_version)?;
    // What the idle check reads of the log, the drain need not read again.
    let mut read = Read::default();
    let effective = &config
        .with_settings(&policy.settings)
        .ok_or(WriterError::ConfigurationInvalid)?;
    if effective.namespace.settings.write_api.is_some() && !effective.sources.is_empty() {
        return Err(WriterError::ApiNamespaceHasSources);
    }
    let idle = group::idle(effective, &head, &policy, &mut read, pins).await?;
    stage(stage_timings, "idle_check", idle_start);
    if idle {
        let receipt_start = std::time::Instant::now();
        let receipt = served_receipt(effective, &head).await;
        stage(stage_timings, "receipt", receipt_start);
        let (receipt, maintenance) = receipt?;
        let tick = Tick {
            published: false,
            maintenance,
        };
        return Ok((receipt, tick));
    }
    // `writer commit` still surfaces an uncertain lease release so operators and
    // privacy-boundary checks see the failed conditional write.
    let held = crate::lease::Held::acquire(config).await?;
    let drained = drain(config, stage_timings, held.lease(), stop, &mut read).await;
    let released = held.release().await;
    let (receipt, maintenance) = match drained {
        Ok(value) => {
            released?;
            value
        }
        Err(error) => return Err(error),
    };
    let tick = Tick {
        published: true,
        maintenance,
    };
    Ok((receipt, tick))
}

/// The receipt of the served publication, and what maintenance that manifest, which
/// the receipt reads anyway, shows due. It fails as a commit does
/// when the configuration no longer matches the namespace that publication
/// built.
async fn served_receipt(config: &Config, head: &ServingHead) -> Result<(CommitReceipt, Due)> {
    let manifest = match &head.content {
        Some(pointer) => match served(config, head, pointer).await?.0 {
            Some(manifest) => Some(manifest),
            // Too large to be kept: read again.
            None => {
                let (store, root) = namespace_store(config)?;
                Some(Arc::new(
                    fyrr_reader::storage::read_manifest(store.as_ref(), &root, &pointer.manifest)
                        .await?,
                ))
            }
        },
        None => None,
    };
    let Some(manifest) = manifest else {
        let receipt = CommitReceipt {
            lance_version: 0,
            publication_id: None,
            envelope_ids: Vec::new(),
        };
        return Ok((receipt, Due::default()));
    };
    if manifest.chunk_profile != chunk_identity() {
        return Err(WriterError::ChunkProfileMismatch);
    }
    crate::lease::rewritten::<ContentManifest>(manifest.schema_version)?;
    let due = crate::maintenance::due(config, &manifest);
    let receipt = CommitReceipt {
        lance_version: manifest.lance_version,
        publication_id: Some(manifest.publication_id.clone()),
        envelope_ids: manifest.envelope_ids.clone(),
    };
    Ok((receipt, due))
}

/// Maintenance services authorization at every boundary without draining
/// content backlog, until no authorization is pending.
pub(crate) async fn drain_authorization(
    config: &Config,
    lease: &LeaseGuard,
    read: &mut Read,
) -> Result<usize> {
    let mut groups = 0;
    loop {
        // As before: the links a walk read by ID may be of any kind.
        let remaining: Vec<_> = pending_of(config, &lease.head().await?, None, read, true)
            .await?
            .into_iter()
            .filter(|e| e.kind.is_authorization())
            .collect();
        if remaining.is_empty() {
            return Ok(groups);
        }
        let head = lease.head().await?;
        if head.content.is_none() {
            return Ok(groups);
        }
        // Read policy directly without running unbounded `discard_purged`:
        // `remaining` keeps `main`'s drain order (`commit_one` refuses any
        // purged-source authorization envelopes as `source_retired`, matching
        // `purge-recover-deletes`), while deleting the purged envelopes stays
        // in deadline-bounded maintenance cleanup (`discard_purged_within`
        // under `StepDeadline` + `held_in_storage()`).
        let (store, root) = namespace_store(config)?;
        let policy = rewritable_policy(config, store.as_ref(), &root, &head).await?;
        let group = commit_group(config, remaining, &head, &policy).await?;
        if group.is_empty() {
            return Ok(groups);
        }
        Box::pin(commit_one(
            config,
            false,
            lease,
            group,
            &mut Default::default(),
        ))
        .await?;
        groups += 1;
    }
}

async fn drain(
    config: &Config,
    stage_timings: bool,
    lease: &LeaseGuard,
    stop: Option<&std::sync::atomic::AtomicBool>,
    read: &mut Read,
) -> Result<(CommitReceipt, Due)> {
    let mut next = None;
    // The reads around each group: what it commits, and whether another follows.
    let mut reads_start = std::time::Instant::now();
    loop {
        let current = crate::envelopes::discard_purged(config, lease).await?;
        let effective = &config
            .with_settings(&current.settings)
            .ok_or(WriterError::ConfigurationInvalid)?;
        if effective.namespace.settings.write_api.is_some() && !effective.sources.is_empty() {
            return Err(WriterError::ApiNamespaceHasSources);
        }
        let head = lease.head().await?;
        let stopped = stop.is_some_and(|s| s.load(std::sync::atomic::Ordering::Acquire));
        let group = if stopped {
            Vec::new()
        } else {
            let envelopes = match next.take() {
                Some(envelopes) => envelopes,
                None => pending_of(effective, &head, Some(&current), read, false).await?,
            };
            commit_group(effective, envelopes, &head, &current).await?
        };
        let empty = group.is_empty();
        stage(stage_timings, "pending", reads_start);
        if !stopped {
            commit_one(
                effective,
                stage_timings,
                lease,
                group,
                &mut Default::default(),
            )
            .await?;
        }
        reads_start = std::time::Instant::now();
        if stopped
            || stop.is_some_and(|s| s.load(std::sync::atomic::Ordering::Acquire))
            || empty
            || lease.head().await?.content.is_none()
            || {
                let now = lease.head().await?;
                let known = (now.policy == head.policy).then_some(&current);
                next = Some(pending_of(effective, &now, known, read, false).await?);
                next.as_ref().is_some_and(Vec::is_empty)
            }
        {
            let receipt = served_receipt(effective, &lease.head().await?).await;
            stage(stage_timings, "receipt", reads_start);
            return receipt;
        }
    }
}

/// Transactions of a commit's lineage that `verify_lineage` reads at once.
const LINEAGE_READS: usize = 8;

async fn verify_lineage(dataset: &Dataset, lineage: &CommitLineage) -> Result<()> {
    if dataset.latest_version_id().await? != dataset.version().version {
        return Err(WriterError::ForeignLineage);
    }
    let mut previous = lineage
        .recovery_version
        .map_or(lineage.base_version, |v| v - 1);
    // Read several at a time and judged in their order, so the first that
    // fails, by a read or by its contents, decides as when read one by one.
    let recorded: Vec<(u64, String)> = lineage
        .transactions
        .iter()
        .map(|t| (t.version, t.transaction_id.clone()))
        .collect();
    let mut reads = futures::stream::iter(recorded)
        .map(|(version, id)| async move {
            (version, id, dataset.read_version_transaction(version).await)
        })
        .buffered(LINEAGE_READS)
        .enumerate();
    while let Some((position, (version, transaction_id, read))) = reads.next().await {
        let tx = read?.transaction.ok_or(WriterError::ForeignLineage)?;
        if tx.uuid != transaction_id || tx.read_version != previous {
            return Err(WriterError::ForeignLineage);
        }
        if position == 0
            && lineage.recovery_version.is_some()
            && !matches!(tx.operation, Operation::Restore { version } if version == lineage.base_version)
        {
            return Err(WriterError::ForeignLineage);
        }
        previous = version;
    }
    Ok(())
}

fn fixed_grants(config: &Config) -> Result<std::collections::BTreeMap<String, Vec<String>>> {
    config
        .sources
        .iter()
        .filter(|s| s.permissions == fyrr_core::config::PermissionsMode::Fixed)
        .map(|s| {
            Ok((
                s.id.clone(),
                s.readers
                    .iter()
                    .map(|r| hash_principal(config, "tok", r))
                    .collect::<Result<Vec<_>, _>>()?,
            ))
        })
        .collect()
}

#[allow(clippy::print_stderr)]
fn stage(enabled: bool, name: &str, start: std::time::Instant) {
    if enabled {
        eprintln!(
            "writer_stage stage={name} elapsed_us={} end_us={}",
            start.elapsed().as_micros(),
            fyrr_core::clock::now().timestamp_micros()
        );
    }
}

#[cfg(test)]
mod classify_tests {
    use super::*;
    use State::{Blocked, Dead, Pending, Unconfirmed};

    /// Every state of every kind: what `classify` makes of an envelope of
    /// `source`, ID `on`, lease generation 1, beside the cursor's generation 2.
    #[test]
    fn every_state_of_every_kind() {
        let path = crate::repo().join("fixtures/contracts/prepared-envelope/permissions.json");
        let base: PreparedEnvelope =
            fyrr_core::parse_contract(&std::fs::read(path).unwrap()).unwrap();
        let set = |ids: &[&str]| ids.iter().map(|id| id.to_string()).collect::<BTreeSet<_>>();
        let whole = |ids: &[&str], generation| Chain::Whole {
            ids: set(ids),
            generation,
        };
        let retired = BTreeMap::from([(
            "retired".to_owned(),
            RetiredSource {
                retired_at: chrono::DateTime::UNIX_EPOCH,
                purged_at: None,
            },
        )]);
        let chains = |source: &str, chain: Option<(SyncKind, Chain)>| {
            chain
                .map(|(kind, chain)| BTreeMap::from([((source.to_owned(), kind), chain)]))
                .unwrap_or_default()
        };
        use SyncKind::{Content, Members, Permissions, Reconcile};
        let broken = |kind| Some((kind, Chain::Broken));
        let on = |kind, ids: &[&str], generation| Some((kind, whole(ids, generation)));
        // kind, source, the chain walked, state
        type Case = (SyncKind, &'static str, Option<(SyncKind, Chain)>, State);
        let cases: Vec<Case> = vec![
            (Content, "source", on(Content, &["on"], 2), Pending),
            (Content, "retired", None, Pending),
            (Reconcile, "source", on(Reconcile, &["on"], 2), Pending),
            (Reconcile, "retired", None, Pending),
            (Members, "source", on(Members, &["on"], 2), Pending),
            (Members, "retired", None, Pending),
            (Permissions, "source", on(Permissions, &["on"], 2), Pending),
            (Permissions, "retired", None, Pending),
            // A link of a broken chain waits.
            (Reconcile, "source", broken(Reconcile), Blocked),
            (Content, "source", broken(Content), Blocked),
            (Members, "source", broken(Members), Blocked),
            (Permissions, "source", broken(Permissions), Blocked),
            // An envelope off its chain never publishes.
            (Content, "source", None, Unconfirmed),
            (Content, "source", broken(Permissions), Unconfirmed),
            (Content, "source", on(Content, &["other"], 1), Unconfirmed),
            (Content, "source", on(Content, &["other"], 2), Dead),
            (Reconcile, "source", None, Unconfirmed),
            (Reconcile, "source", broken(Permissions), Unconfirmed),
            (
                Reconcile,
                "source",
                on(Reconcile, &["other"], 1),
                Unconfirmed,
            ),
            (Reconcile, "source", on(Reconcile, &["other"], 2), Dead),
            (Members, "source", None, Unconfirmed),
            (Members, "source", on(Members, &["other"], 1), Unconfirmed),
            (Members, "source", on(Members, &["other"], 2), Dead),
            (Permissions, "source", None, Unconfirmed),
            (
                Permissions,
                "source",
                on(Permissions, &["other"], 1),
                Unconfirmed,
            ),
            (Permissions, "source", on(Permissions, &["other"], 2), Dead),
        ];
        for (kind, source, chain, state) in cases {
            let mut envelope = base.clone();
            envelope.kind = kind;
            envelope.source_id = source.into();
            envelope.envelope_id = "on".into();
            envelope.lease_generation = 1;
            let chains = chains(source, chain);
            let facts = Facts {
                retired: &retired,
                chains: &chains,
            };
            assert_eq!(classify(&envelope, &facts), state, "{kind:?} of {source}");
        }
        // What an envelope on its chain does beside a broken authorization chain
        // of its source.
        for (kind, beside, state) in [
            (Content, Permissions, Blocked),
            (Content, Members, Blocked),
            (Reconcile, Permissions, Blocked),
            (Reconcile, Members, Blocked),
            (Permissions, Members, Blocked),
            (Members, Permissions, Pending),
        ] {
            let mut envelope = base.clone();
            envelope.kind = kind;
            envelope.source_id = "source".into();
            envelope.envelope_id = "on".into();
            envelope.lease_generation = 1;
            let chains = BTreeMap::from([
                (("source".to_owned(), kind), whole(&["on"], 1)),
                (("source".to_owned(), beside), Chain::Broken),
            ]);
            let facts = Facts {
                retired: &retired,
                chains: &chains,
            };
            assert_eq!(classify(&envelope, &facts), state, "{kind:?}, {beside:?}");
        }
    }
}

#[cfg(test)]
mod group_tests {
    use super::*;

    /// A group takes the envelopes of the pending bound, of all sources together, and
    /// what is left is the next one. One that publishes nothing yet is not counted.
    #[tokio::test]
    async fn a_group_takes_no_more_envelopes_than_the_pending_bound() {
        let read = |path: &str| std::fs::read(crate::repo().join("fixtures").join(path)).unwrap();
        let mut head: ServingHead =
            serde_json::from_slice(&read("contracts/serving-head/head.json")).unwrap();
        head.content = None;
        head.rejected_envelope_ids.clear();
        let mut policy: PolicyArtifact =
            serde_json::from_slice(&read("contracts/policy-artifact/valid.json")).unwrap();
        policy.retired_sources.clear();
        let config = fyrr_core::config::parse(
            "[namespace]\nname='group'\n[storage]\nuri='file:///x'\n\
             [embedding]\nendpoint='http://127.0.0.1:9/v1'\n",
        )
        .unwrap()
        .config;
        let base: PreparedEnvelope =
            fyrr_core::parse_contract(&read("contracts/prepared-envelope/content.json")).unwrap();
        let envelope = |source: &str, sequence: u64, publishes: bool| {
            let mut envelope = base.clone();
            envelope.source_id = source.into();
            envelope.sequence = sequence;
            envelope.envelope_id = format!("{source}-{sequence}");
            if let EnvelopePayload::Content(payload) = &mut envelope.payload {
                payload.fragments.clear();
                payload.documents.truncate(usize::from(publishes));
                for document in &mut payload.documents {
                    document.intent = DocumentIntent::Delete;
                }
            }
            envelope
        };
        let bound = MAX_PENDING_CONTENT_ENVELOPES;
        let mut pending = vec![envelope("a", 0, false)];
        pending.extend((1..=bound - 2).map(|sequence| envelope("a", sequence, true)));
        pending.extend((1..=3).map(|sequence| envelope("b", sequence, true)));
        let group = commit_group(&config, pending.clone(), &head, &policy)
            .await
            .unwrap();
        assert_eq!(group.len() as u64, bound + 1);
        pending.retain(|e| group.iter().all(|taken| taken.envelope_id != e.envelope_id));
        assert_eq!(pending.len(), 1);
        let group = commit_group(&config, pending, &head, &policy)
            .await
            .unwrap();
        assert_eq!(group.len(), 1);
    }
}

#[cfg(test)]
mod read_tests {
    use super::*;

    /// An envelope is held for the e-tag of the GET that read it: a listing that shows
    /// another e-tag, or a read that gave none, reads it again; another size or time of
    /// the same e-tag does not. Past the bytes bound, and of one the drain does not need,
    /// only what tells that is kept: a taken one is never read again, one of another kind
    /// not by the authorization drain, any other one is.
    #[test]
    fn a_read_envelope_is_held_for_the_e_tag_of_its_read_only() {
        let path = crate::repo().join("fixtures/contracts/prepared-envelope/content.json");
        let envelope: PreparedEnvelope =
            fyrr_core::parse_contract(&std::fs::read(path).unwrap()).unwrap();
        let read_as = |e_tag: Option<&str>| fyrr_reader::storage::Held {
            value: envelope.clone(),
            e_tag: e_tag.map(Into::into),
        };
        let tagged = read_as(Some("tag"));
        let entry = |name: &str, size| object_store::ObjectMeta {
            location: Path::from(format!("envelopes/{name}.json")),
            last_modified: chrono::DateTime::UNIX_EPOCH,
            size,
            e_tag: Some("tag".into()),
            version: None,
        };
        let body = |read: &Read, object| matches!(read.get(object), Some(Kept::Body(_)));
        let mut read = Read::default();
        let held = entry("a", 10);
        read.hold(&held, &tagged, false, false);
        assert!(body(&read, &held) && read.has(&held, false));
        let mut other = held.clone();
        other.size = 11;
        other.last_modified = chrono::DateTime::UNIX_EPOCH + chrono::TimeDelta::seconds(1);
        other.version = Some("v2".into());
        assert!(
            body(&read, &other),
            "another size, time or version, the same e-tag"
        );
        let mut other = held.clone();
        other.e_tag = Some("other".into());
        assert!(read.get(&other).is_none(), "another e-tag");
        other.e_tag = None;
        assert!(read.get(&other).is_none(), "listed without an e-tag");
        assert!(read.get(&entry("b", 10)).is_none(), "another object");
        // A read that gave no e-tag is never known to be the listed object.
        let untagged = entry("u", 1);
        read.hold(&untagged, &read_as(None), true, true);
        assert!(read.get(&untagged).is_none() && !read.has(&untagged, false));
        // Read again under a new e-tag, it replaces the one before.
        let replaced = entry("a", READ_BYTES_MAX - 10);
        let mut replaced_as = replaced.clone();
        replaced_as.e_tag = Some("new".into());
        read.hold(&replaced_as, &read_as(Some("new")), false, false);
        assert!(body(&read, &replaced_as) && read.get(&held).is_none());
        // Past the bound: content is read again by a commit, not by the authorization drain.
        let past = entry("c", 11);
        read.hold(&past, &tagged, false, false);
        assert!(!body(&read, &past));
        assert!(!read.has(&past, false) && read.has(&past, true));
        let fits = entry("d", 10);
        read.hold(&fits, &tagged, false, false);
        assert!(body(&read, &fits));
        // A taken one is never read again, and holds no body.
        let taken = entry("e", 1);
        read.hold(&taken, &tagged, true, true);
        assert!(!body(&read, &taken) && read.has(&taken, false));
    }
}

#[cfg(test)]
mod read_run_tests {
    use super::*;

    /// A run is at most `CONCURRENCY` envelopes of at most `MAX_ENVELOPE_BYTES` listed
    /// bytes together, and one at least, however large it is.
    #[test]
    fn a_run_is_bounded_by_count_and_listed_bytes() {
        let listed = |sizes: &[u64]| -> Vec<object_store::ObjectMeta> {
            (sizes.iter().enumerate())
                .map(|(at, size)| object_store::ObjectMeta {
                    location: Path::from(format!("envelopes/{at}.json")),
                    last_modified: chrono::DateTime::UNIX_EPOCH,
                    size: *size,
                    e_tag: None,
                    version: None,
                })
                .collect()
        };
        let max = MAX_ENVELOPE_BYTES;
        for (sizes, run) in [
            (vec![1; 20], crate::io::CONCURRENCY),
            (vec![1; 3], 3),
            (vec![max / 2, max / 2, 1], 2),
            (vec![max, 1], 1),
            (vec![max + 1, 1], 1),
            (vec![1, max], 1),
        ] {
            assert_eq!(read_run(&listed(&sizes)), run, "{sizes:?}");
        }
    }
}

#[cfg(test)]
mod taken_tests {
    use super::*;

    fn at(source: &str, kind: SyncKind, sequence: u64, generation: u32) -> String {
        fyrr_core::envelope::leased_envelope_id("acme", source, kind, sequence, generation, None, 0)
    }

    /// A complete read of the rejected source and kind, of a newer rejection
    /// generation, replaces a rejection; nothing else does.
    #[test]
    fn only_a_complete_newer_read_of_its_key_replaces_a_rejection() {
        let path = crate::repo().join("fixtures/contracts/prepared-envelope/permissions.json");
        let mut read: PreparedEnvelope =
            fyrr_core::parse_contract(&std::fs::read(path).unwrap()).unwrap();
        let mut complete = |complete, source: &str, kind, generation| {
            if let EnvelopePayload::Permissions(payload) = &mut read.payload {
                payload.complete_read = complete;
            }
            read.source_id = source.into();
            read.kind = kind;
            read.rejection_generation = generation;
            read.clone()
        };
        let open = [at("source", SyncKind::Permissions, 99, 3)];
        for (whole, source, kind, generation, replaced) in [
            (true, "other", SyncKind::Permissions, 4, false),
            (true, "source", SyncKind::Members, 4, false),
            (true, "source", SyncKind::Permissions, 2, false),
            (true, "source", SyncKind::Permissions, 3, false),
            (false, "source", SyncKind::Permissions, 4, false),
            (true, "source", SyncKind::Permissions, 4, true),
            (true, "source", SyncKind::Permissions, u32::MAX, true),
        ] {
            let read = complete(whole, source, kind, generation);
            assert_eq!(
                open_rejections(&open, &[&read]).is_empty(),
                replaced,
                "{whole} {source} {kind:?} generation={generation}"
            );
        }
        let exhausted = [at("source", SyncKind::Permissions, 99, u32::MAX)];
        let read = complete(true, "source", SyncKind::Permissions, u32::MAX);
        assert_eq!(open_rejections(&exhausted, &[&read]), exhausted);
    }

    /// Of a chain the oldest and the newest rejection of the newest generation
    /// stay open, in whatever order they come and however often they are taken
    /// over; each chain has its own.
    #[test]
    fn two_rejections_of_a_chain_stay_open_at_most() {
        use SyncKind::{Content, Permissions};
        let mut open = Vec::new();
        for (sequence, generation) in [(1, 0), (4, 0), (2, 0), (3, 0)] {
            open.push(at("a", Content, sequence, generation));
            open = open_rejections(&open, &[]);
        }
        assert_eq!(open, [at("a", Content, 1, 0), at("a", Content, 4, 0)]);
        open.push(at("a", Permissions, 9, 2));
        open.push(at("b", Content, 1, 0));
        open.push(at("a", Content, 7, 1));
        open.push(format!("env-{}", "0".repeat(32)));
        assert_eq!(
            open_rejections(&open, &[]),
            [
                at("a", Content, 7, 1),
                at("a", Permissions, 9, 2),
                at("b", Content, 1, 0)
            ]
        );
    }

    /// What a manifest holds is counted in bytes, not files: a few files of
    /// long paths are read again, and what is held stays within its bound.
    #[test]
    fn held_manifests_are_bounded_by_their_bytes() {
        let path = crate::repo().join("fixtures/contracts/content-manifest/manifest.json");
        let fixture: ContentManifest =
            fyrr_core::parse_contract(&std::fs::read(path).unwrap()).unwrap();
        let sized = |paths: usize, bytes: usize| {
            let mut manifest = fixture.clone();
            manifest.files = (0..paths)
                .map(|at| FileRef {
                    path: format!("{at}{}", "p".repeat(bytes / paths)),
                    size_bytes: 1,
                    digest: fyrr_core::pages::digest(b""),
                })
                .collect();
            let taken = Arc::new(Taken::of(&manifest));
            (Arc::new(manifest), taken)
        };
        let mut cache = Vec::new();
        // Two files, past the bound of one manifest: what it took is held alone.
        let (manifest, taken) = sized(2, TAKEN_BYTES_KEPT + 1);
        hold_taken(
            &mut cache,
            ("s".into(), "long".into()),
            "m",
            &manifest,
            &taken,
        );
        assert_eq!(cache.len(), 1);
        assert!(cache[0].served.is_none());
        // Ten files each just within it: the newest stay within the bound of all.
        for at in 0..10 {
            let (manifest, taken) = sized(10, TAKEN_BYTES_KEPT - 4096);
            hold_taken(
                &mut cache,
                ("s".into(), format!("{at}")),
                "m",
                &manifest,
                &taken,
            );
            assert!(cache.last().unwrap().served.is_some());
        }
        let held: usize = cache.iter().map(|held| held.bytes).sum();
        assert!(held <= TAKEN_BYTES_MAX, "{held}");
        assert!(cache.len() < 10, "{}", cache.len());
    }

    /// A watermark only rises, and only for its own source and kind.
    #[test]
    fn a_watermark_tells_what_is_taken_of_its_chain_alone() {
        use SyncKind::{Content, Permissions};
        let ids = [
            at("a", Content, 5, 1),
            at("a", Content, 4, 0),
            at("a-content", Content, 2, 0),
            format!("env-{}", "0".repeat(32)),
        ];
        let mut taken = Taken::default();
        advance(&mut taken.chains, &ids);
        let watermark = taken.watermark("a", Content).unwrap();
        assert_eq!((watermark.sequence, &watermark.id), (5, &ids[0]));
        for (source, kind, sequence, expected) in [
            ("a", Content, 1, true),
            ("a", Content, 5, true),
            ("a", Content, 6, false),
            ("a", Permissions, 1, false),
            ("b", Content, 1, false),
            ("a-content", Content, 2, true),
            ("a-content", Content, 3, false),
            ("a-content", Permissions, 1, false),
        ] {
            for generation in [0, 9] {
                let id = at(source, kind, sequence, generation);
                assert_eq!(taken.contains(&id), expected, "{id}");
            }
        }
        assert!(!taken.contains(&ids[3]));
        // An older generation than an open rejection of its chain is behind it.
        taken.open_rejections = vec![at("b", Content, 1, 2)];
        for (kind, generation, expected) in [
            (Content, 1, true),
            (Content, 2, false),
            (Permissions, 1, false),
        ] {
            assert_eq!(taken.contains(&at("b", kind, 9, generation)), expected);
        }
    }
}

#[cfg(test)]
mod chain_tests {
    use super::*;

    /// An envelope of `source` and `kind` in a chain: sequence, and the one before it.
    fn link(
        config: &Config,
        kind: SyncKind,
        sequence: u64,
        previous: Option<&PreparedEnvelope>,
    ) -> PreparedEnvelope {
        let path = crate::repo().join(format!(
            "fixtures/contracts/prepared-envelope/{}.json",
            kind.as_str()
        ));
        let mut envelope: PreparedEnvelope =
            fyrr_core::parse_contract(&std::fs::read(path).unwrap()).unwrap();
        envelope.namespace.clone_from(&config.namespace.name);
        envelope.source_id = "source".into();
        envelope.rejection_generation = 0;
        envelope.cursor.start = None;
        envelope.sequence = sequence;
        envelope.lease_generation = 1;
        envelope.previous = previous.map(|p| p.envelope_id.clone());
        envelope.envelope_id = fyrr_core::envelope::leased_envelope_id(
            &envelope.namespace,
            "source",
            envelope.kind,
            sequence,
            0,
            None,
            1,
        );
        envelope
    }

    /// Three links the cursor of `source` confirms, written to storage.
    async fn confirmed_chain(config: &Config) -> Vec<PreparedEnvelope> {
        crate::lease::tests::put_head(config).await;
        confirmed_chain_of(config, SyncKind::Permissions).await
    }

    /// [`confirmed_chain`], of `kind`, in a namespace that exists.
    async fn confirmed_chain_of(config: &Config, kind: SyncKind) -> Vec<PreparedEnvelope> {
        let (store, root) = namespace_store(config).unwrap();
        let mut links: Vec<PreparedEnvelope> = Vec::new();
        for sequence in 1..=3 {
            let envelope = link(config, kind, sequence, links.last());
            put_immutable(
                store.as_ref(),
                &root
                    .clone()
                    .join("envelopes")
                    .join(format!("{}.json", envelope.envelope_id)),
                &envelope,
            )
            .await
            .unwrap();
            links.push(envelope);
        }
        // The cursor of the worker that chained them.
        let mut state = crate::prepare::initial_cursor(config, "source", kind);
        state.sequence = 3;
        state.last = Some(fyrr_core::connector::LastEnvelope {
            sequence: 3,
            id: links[2].envelope_id.clone(),
        });
        store
            .put(
                &crate::sync_lease::cursor_path(&root, "source", kind),
                write_contract(&state).into(),
            )
            .await
            .unwrap();
        links
    }

    /// Two first reads of a source at once: the one that found no cursor finds
    /// the other's chain in the log once that read confirmed it. The cursor is
    /// there then, so the read is busy, not lost; without it, it is lost.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_chain_a_concurrent_first_read_confirmed_is_busy_not_lost_on_local_storage() {
        let (config, root) = crate::lease::tests::local_config("cursor-race");
        confirmed_chain(&config).await;
        let (store, ns) = namespace_store(&config).unwrap();
        // No publication yet, as on a first read.
        let head_path = ns.clone().join("head.json");
        let mut head: ServingHead = fyrr_reader::storage::read_contract(store.as_ref(), &head_path)
            .await
            .unwrap();
        head.content = None;
        head.rejected_envelope_ids.clear();
        store
            .put(&head_path, write_contract(&head).into())
            .await
            .unwrap();
        let path = ns.join("cursors").join("source-permissions.json");
        let new = || {
            crate::sync_lease::CursorLease::new_permissions_cursor(
                &config,
                store.as_ref(),
                &path,
                "source",
            )
        };
        assert_eq!(new().await.err(), Some(WriterError::SyncBusy));
        store.delete(&path).await.unwrap();
        assert_eq!(new().await.err(), Some(WriterError::PermissionCursorLost));
        std::fs::remove_dir_all(root).unwrap();
    }

    fn end(id: &PreparedEnvelope) -> LastEnvelope {
        LastEnvelope {
            sequence: id.sequence,
            id: id.envelope_id.clone(),
        }
    }

    /// The sequences of the links the walk read by ID, not being listed.
    async fn walk(
        config: &Config,
        applied: Option<&PreparedEnvelope>,
        listed: &[&PreparedEnvelope],
    ) -> Option<Vec<u64>> {
        let (store, root) = namespace_store(config).unwrap();
        let listed = listed
            .iter()
            .map(|e| (e.envelope_id.clone(), (*e).clone()))
            .collect();
        let source = "source".to_owned();
        let last = crate::sync_lease::CursorLease::peek(config, &source, SyncKind::Permissions)
            .await
            .unwrap()
            .and_then(|state| state.last)
            .map(|last| last.id);
        super::walk(
            config,
            store.as_ref(),
            &root,
            (&source, SyncKind::Permissions),
            last,
            applied.map(end).as_ref(),
            &listed,
        )
        .await
        .unwrap()
        .0
        .map(|walk| walk.links.into_iter().map(|e| e.sequence).collect())
    }

    /// The chain is read by ID from the cursor: an envelope that a listing shows
    /// late, or not yet, is still applied before the ones that follow it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_chain_is_read_by_id_whatever_a_listing_shows_on_local_storage() {
        let (config, root) = crate::lease::tests::local_config("chain-by-id");
        let links = confirmed_chain(&config).await;
        // The listing shows the newest envelope and not the two before it, which the
        // walk reads by ID.
        assert_eq!(walk(&config, None, &[&links[2]]).await, Some(vec![1, 2]));
        // The manifest took the first: the walk stops at it.
        assert_eq!(
            walk(&config, Some(&links[0]), &[&links[2]]).await,
            Some(vec![2])
        );
        // Everything taken: nothing to do, and nothing read.
        assert_eq!(walk(&config, Some(&links[2]), &[]).await, Some(vec![]));
        std::fs::remove_dir_all(root).unwrap();
    }

    /// A chain that does not reach what the manifest applied blocks its source:
    /// nothing is skipped.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_chain_that_does_not_reach_the_applied_envelope_blocks_its_source_on_local_storage() {
        let (config, root) = crate::lease::tests::local_config("chain-blocked");
        let links = confirmed_chain(&config).await;
        let mut elsewhere = links[0].clone();
        elsewhere.envelope_id.push('0');
        assert_eq!(walk(&config, Some(&elsewhere), &[&links[2]]).await, None);
        // A link that was deleted blocks it too.
        let (store, ns) = namespace_store(&config).unwrap();
        store
            .delete(
                &ns.join("envelopes")
                    .join(format!("{}.json", links[1].envelope_id)),
            )
            .await
            .unwrap();
        assert_eq!(walk(&config, None, &[&links[2]]).await, None);
        std::fs::remove_dir_all(root).unwrap();
    }

    /// A cursor that holds no envelope is whole only when the manifest applied
    /// none: otherwise the chain it held is lost, and the source is blocked.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_cursor_without_a_confirmed_envelope_blocks_a_source_with_a_chain_on_local_storage() {
        let (config, root) = crate::lease::tests::local_config("chain-lost");
        let links = confirmed_chain(&config).await;
        let (store, ns) = namespace_store(&config).unwrap();
        let source = "source".to_owned();
        let mut found = Vec::new();
        for applied in [None, Some(&links[0])] {
            found.push(
                super::walk(
                    &config,
                    store.as_ref(),
                    &ns,
                    (&source, SyncKind::Permissions),
                    None,
                    applied.map(end).as_ref(),
                    &BTreeMap::<String, PreparedEnvelope>::new(),
                )
                .await
                .unwrap()
                .0
                .is_some(),
            );
        }
        assert_eq!(found, [true, false], "nothing applied: nothing lost");
        std::fs::remove_dir_all(root).unwrap();
    }

    /// Only a complete read of what waits sets what a namespace adds to the pending gauge. The
    /// authorization drain of maintenance reads no content: it keeps the count of the content
    /// that waits. A complete read that finds none clears it, and another namespace's stays.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_authorization_drain_keeps_the_pending_count_of_waiting_content_on_local_storage() {
        let (config, root) = crate::lease::tests::local_config("pending-drain");
        let (other, other_root) = crate::lease::tests::local_config("pending-drain-other");
        let observed = |config: &Config| crate::telemetry::pending_of(&config.namespace.name);
        let mut links = Vec::new();
        for config in [&other, &config] {
            // A namespace with a policy and no content yet.
            let (store, ns) = namespace_store(config).unwrap();
            let policy = PolicyArtifact {
                fixed_grants: Default::default(),
                row_acl_sequence: None,
                retired_sources: Default::default(),
                read_only: false,
                schema_version: <PolicyArtifact as fyrr_core::Contract>::VERSION,
                namespace: config.namespace.name.clone(),
                generation: 1,
                settings: namespace_settings(config),
            };
            let mut head = crate::lease::tests::put_head(config).await;
            head.policy = crate::prepare::put_generation(store.as_ref(), &ns, "policy", 1, &policy)
                .await
                .unwrap();
            let path = ns.join("head.json");
            store
                .put(&path, write_contract(&head).into())
                .await
                .unwrap();
            // The chain of `config`, the last one here, is the one taken away below.
            links = confirmed_chain_of(config, SyncKind::Content).await;
            assert_eq!(pending(config, &head).await.unwrap().len(), 3);
            assert_eq!(observed(config), Some(3));
        }
        let lease = LeaseGuard::acquire(&config).await.unwrap();
        let groups = drain_authorization(&config, &lease, &mut Read::default()).await;
        assert_eq!(groups, Ok(0));
        assert_eq!(
            observed(&config),
            Some(3),
            "a partial read replaced the count"
        );
        // The content no longer waits: a complete read clears the count.
        let (store, ns) = namespace_store(&config).unwrap();
        for link in &links {
            let path = ns.clone().join("envelopes");
            let path = path.join(format!("{}.json", link.envelope_id));
            store.delete(&path).await.unwrap();
        }
        assert!(
            pending(&config, &lease.head().await.unwrap())
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(observed(&config), None);
        assert_eq!(observed(&other), Some(3));
        lease.release().await.unwrap();
        std::fs::remove_dir_all(root).unwrap();
        std::fs::remove_dir_all(other_root).unwrap();
    }

    /// `drain` refreshes `config` from the policy read under the lease, so a
    /// schema change published between `peek` and `acquire` does not fail with
    /// `NamespaceSettingsFixed`.
    #[tokio::test]
    async fn drain_refreshes_config_from_policy_under_lease() {
        let (config, root) = crate::lease::tests::created("drain-refresh").await;
        let (store, ns) = namespace_store(&config).unwrap();
        let lease = LeaseGuard::acquire(&config).await.unwrap();
        let head = lease.head().await.unwrap();
        let mut policy = rewritable_policy(&config, store.as_ref(), &ns, &head)
            .await
            .unwrap();
        policy
            .settings
            .namespace
            .attributes
            .insert("owner".into(), fyrr_core::attributes::AttributeType::String);
        publish_policy(&config, &lease, head, policy).await.unwrap();
        // `config` still carries the pre-schema-change settings without `owner`.
        let drained = drain(&config, false, &lease, None, &mut Read::default()).await;
        assert!(drained.is_ok(), "{drained:?}");

        // `drain_authorization` must leave purged-source envelope deletion to
        // deadline-bounded `cleanup_held` while keeping `main`'s drain order.
        let now = fyrr_core::clock::now();
        let mut head = lease.head().await.unwrap();
        let mut policy = rewritable_policy(&config, store.as_ref(), &ns, &head)
            .await
            .unwrap();
        policy.retired_sources.insert(
            "purged-auth".into(),
            fyrr_core::publication::RetiredSource {
                retired_at: now,
                purged_at: Some(now),
            },
        );
        publish_policy(&config, &lease, head, policy).await.unwrap();
        head = lease.head().await.unwrap();
        let mut manifest: ContentManifest = serde_json::from_str(include_str!(
            "../../../fixtures/contracts/content-manifest/manifest.json"
        ))
        .unwrap();
        manifest.namespace = config.namespace.name.clone();
        manifest.incarnation = head.incarnation.clone();
        manifest.chunk_profile = crate::prepare::chunk_identity();
        manifest.settings.embedding = fyrr_reader::embedding::identity(&config.embedding);
        let manifest_rel = format!("publications/{}.json", manifest.publication_id);
        store
            .put(
                &Path::from(format!("{ns}/{manifest_rel}")),
                write_contract(&manifest).into(),
            )
            .await
            .unwrap();
        head.content = Some(fyrr_core::publication::ContentPointer {
            publication_id: manifest.publication_id,
            sequence: manifest.sequence,
            lance_version: manifest.lance_version,
            manifest: manifest_rel,
            committed_at: now,
        });
        lease.publish(head).await.unwrap();
        let mut perm: PreparedEnvelope = serde_json::from_str(include_str!(
            "../../../fixtures/contracts/prepared-envelope/permissions.json"
        ))
        .unwrap();
        perm.namespace = config.namespace.name.clone();
        perm.source_id = "purged-auth".into();
        perm.sequence = 1;
        perm.envelope_id = fyrr_core::envelope::leased_envelope_id(
            &perm.namespace,
            &perm.source_id,
            perm.kind,
            perm.sequence,
            perm.rejection_generation,
            perm.cursor.start.as_deref(),
            perm.lease_generation,
        );
        let perm_path = ns
            .clone()
            .join("envelopes")
            .join(format!("{}.json", perm.envelope_id));
        store
            .put(&perm_path, write_contract(&perm).into())
            .await
            .unwrap();
        // `drain_authorization` reads policy directly without running unbounded
        // `discard_purged` (leaving purged envelope deletion to deadline-bounded
        // `cleanup_held`) while keeping `main`'s drain order into `commit_one`
        // (verified by `purge-recover-deletes`). With pre-schema-change `config`,
        // `commit_one` fails with `NamespaceSettingsFixed`, proving `perm` entered
        // `commit_group` -> `commit_one` without `discard_purged` deleting it.
        let res = drain_authorization(&config, &lease, &mut Read::default()).await;
        assert_eq!(res.err(), Some(WriterError::NamespaceSettingsFixed));
        assert!(
            store.head(&perm_path).await.is_ok(),
            "drain_authorization must leave purged envelope deletion to cleanup_held"
        );

        lease.release().await.unwrap();
        std::fs::remove_dir_all(root).unwrap();
    }
}

#[cfg(test)]
mod lineage_tests {
    use super::*;
    use arrow_array::{RecordBatch, RecordBatchIterator, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use std::sync::Arc;

    /// The transactions of a lineage are read together and judged in their
    /// order: a recorded transaction that is not the dataset's fails the
    /// lineage as foreign even when a later one cannot be read at all.
    #[tokio::test]
    async fn verify_lineage_judges_its_transactions_in_order() {
        let root = std::env::temp_dir().join(format!(
            "fyrr-lineage-order-{}-{}",
            std::process::id(),
            fyrr_core::clock::now().timestamp_nanos_opt().unwrap()
        ));
        let uri = root.join("dataset.lance");
        let uri = uri.to_str().unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Utf8, false)]));
        let batch = |id: &str| {
            RecordBatch::try_new(schema.clone(), vec![Arc::new(StringArray::from(vec![id]))])
                .unwrap()
        };
        let mut dataset = Dataset::write(
            RecordBatchIterator::new([Ok(batch("a"))], schema.clone()),
            uri,
            None,
        )
        .await
        .unwrap();
        for id in ["b", "c"] {
            dataset
                .append(
                    RecordBatchIterator::new([Ok(batch(id))], schema.clone()),
                    None,
                )
                .await
                .unwrap();
        }
        let dataset = &dataset;
        let recorded = |version: u64| async move {
            LineageTransaction {
                version,
                transaction_id: dataset
                    .read_version_transaction(version)
                    .await
                    .unwrap()
                    .transaction
                    .unwrap()
                    .uuid,
            }
        };
        let mut lineage = CommitLineage {
            holder: "holder".into(),
            epoch: 1,
            base_version: 1,
            recovery_version: None,
            transactions: vec![recorded(2).await, recorded(3).await],
        };
        assert_eq!(verify_lineage(dataset, &lineage).await, Ok(()));
        lineage.transactions[0].transaction_id = "another".into();
        lineage.transactions[1].version = 9;
        assert_eq!(
            verify_lineage(dataset, &lineage).await,
            Err(WriterError::ForeignLineage)
        );
        lineage.transactions[0] = recorded(2).await;
        assert!(matches!(
            verify_lineage(dataset, &lineage).await,
            Err(WriterError::Storage(_))
        ));
        std::fs::remove_dir_all(root).unwrap();
    }
}
