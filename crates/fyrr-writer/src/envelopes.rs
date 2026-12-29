//! Envelope diagnostics and bounded cleanup. The cursors confirm what the log
//! holds.
use crate::apply;
use crate::commit::State;
use crate::maintenance::age;
use crate::{Result, WriterError};
use chrono::Utc;
use futures::{StreamExt, TryStreamExt};
use fyrr_core::config::{Config, StorageBackend};
use fyrr_core::connector::SyncKind;
use fyrr_core::envelope::{EnvelopePayload, PreparedEnvelope, chain_position};
use fyrr_core::layout::NamespaceLayout;
use fyrr_core::limits::{MAX_ENVELOPE_AGE, VERSION_GRACE};
use fyrr_core::publication::{ContentManifest, ServingHead};
use fyrr_storage::{namespace_store, optional_head, pinned};
use object_store::{ObjectStore, ObjectStoreExt, path::Path};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

const STATUS_PAGE_PATHS: usize = 128;
#[cfg(not(test))]
type StatusEnvelope = PreparedEnvelope;
#[cfg(test)]
type StatusEnvelope = tests::TrackedEnvelope;

/// When each synced source's permissions and members were last read, from the
/// cursor states that a completed read stamps (null when none did). A read that
/// changed nothing writes no envelope. The reader never uses this.
async fn source_reads(
    config: &Config,
    policy: &fyrr_core::publication::PolicyArtifact,
) -> Result<Vec<serde_json::Value>> {
    let now = fyrr_core::clock::now();
    let mut targets = config
        .sources
        .iter()
        .filter(|s| !policy.retired_sources.contains_key(&s.id))
        .flat_map(|source| crate::telemetry::read_kinds(source).map(move |kind| (source, kind)));
    let mut in_flight = futures::stream::FuturesOrdered::new();
    let mut reads = Vec::new();
    loop {
        while in_flight.len() < crate::io::CONCURRENCY {
            let Some((source, kind)) = targets.next() else {
                break;
            };
            in_flight.push_back(async move {
                let source_id = source.id.as_str();
                // A missing, damaged or never-completed cursor is a null read: a
                // connector broken from the start must show up too.
                let state =
                    match crate::sync_lease::CursorLease::peek(config, source_id, kind).await {
                        Ok(state) => state,
                        Err(WriterError::CursorInvalid) => None,
                        Err(error) => return Err(error),
                    }
                    .filter(|state| state.updated_at > chrono::DateTime::UNIX_EPOCH);
                let mut read = serde_json::json!({
                    "source_id": source_id,
                    "kind": kind,
                    "last_read_at": state.as_ref().map(|s| s.updated_at),
                    "age_ms": state.as_ref().map(|s| (now - s.updated_at).num_milliseconds().max(0)),
                });
                if let Some(cursor) = &state && !cursor.unread_parts.is_empty() {
                    read["unread_parts"] = serde_json::json!(cursor.unread_parts);
                }
                if let Some(skipped) = crate::batch::SkippedProjects::read(
                    &source.provider, kind, state.as_ref().and_then(|s| s.cursor.as_deref()),
                ) {
                    read["skipped_projects"] = serde_json::json!(skipped);
                }
                if source.provider == "github" && kind == SyncKind::Permissions
                    && let Some(interval) = source.intervals.permissions
                {
                    read["overdue"] = serde_json::json!(read["age_ms"].as_u64()
                        .is_none_or(|age| age > interval.as_millis()));
                    // Only expose the bounded count, never the provider cursor.
                    if let Some(cursor) = state.and_then(|s| s.cursor)
                        && let Ok(value) = serde_json::from_str::<serde_json::Value>(&cursor)
                        && let Some(count @ 0..=100_000) = value["skipped"].as_u64()
                    {
                        read["skipped_repositories"] = serde_json::json!(count);
                    }
                }
                Ok(read)
            });
        }
        let Some(entry) = in_flight.next().await else {
            break;
        };
        reads.push(entry?);
    }
    Ok(reads)
}

/// What a count of the unresolved envelopes holds of each: what [`classify`]
/// and the walk of a chain read, and no body.
///
/// [`classify`]: crate::commit::classify
#[derive(Clone)]
pub(crate) struct StatusLink {
    id: String,
    source_id: String,
    kind: SyncKind,
    previous: Option<String>,
    lease_generation: u64,
}

impl From<&PreparedEnvelope> for StatusLink {
    fn from(envelope: &PreparedEnvelope) -> Self {
        Self {
            id: envelope.envelope_id.clone(),
            source_id: envelope.source_id.clone(),
            kind: envelope.kind,
            previous: envelope.previous.clone(),
            lease_generation: envelope.lease_generation,
        }
    }
}

impl crate::commit::Link for StatusLink {
    fn read(_: &Config, envelope: Arc<PreparedEnvelope>) -> Self {
        Self::from(envelope.as_ref())
    }
    fn id(&self) -> &str {
        &self.id
    }
    fn source_id(&self) -> &str {
        &self.source_id
    }
    fn kind(&self) -> SyncKind {
        self.kind
    }
    fn previous(&self) -> Option<&String> {
        self.previous.as_ref()
    }
    fn lease_generation(&self) -> u64 {
        self.lease_generation
    }
}

/// Compact per-envelope summary extracted immediately after decoding so the
/// full [`PreparedEnvelope`] payload is dropped before the future resolves.
enum ReadStatus {
    Ok {
        unresolved: Option<StatusLink>,
        content: Option<(String, Option<String>)>,
        quarantined: BTreeMap<String, u64>,
    },
    Unreadable(Option<String>),
}

async fn read_status_envelope(
    store: &dyn ObjectStore,
    path: &Path,
    namespace: &str,
    taken: &crate::commit::Taken,
) -> Result<ReadStatus> {
    let envelope: StatusEnvelope = match fyrr_storage::read_contract(store, path).await {
        Ok(envelope) => envelope,
        // Attributed by the chain that names it, as the committer does.
        Err(fyrr_storage::StorageError::PublicationInvalid) => {
            let id = crate::commit::envelope_id_of(path)
                .filter(|id| !taken.contains(id))
                .map(str::to_owned);
            return Ok(ReadStatus::Unreadable(id));
        }
        Err(error) => return Err(error.into()),
    };
    // By the decoded ID: one stored under an alias counts as it.
    let unresolved = (!taken.contains(&envelope.envelope_id) && envelope.namespace == namespace)
        .then(|| {
            let body: &PreparedEnvelope = &envelope;
            StatusLink::from(body)
        });
    let mut quarantined = BTreeMap::new();
    if let EnvelopePayload::Content(payload) = &envelope.payload {
        for entry in &payload.quarantined {
            *quarantined.entry(entry.reason.clone()).or_default() += 1;
        }
    }
    Ok(ReadStatus::Ok {
        content: (envelope.kind == SyncKind::Content && envelope.namespace == namespace)
            .then(|| (envelope.envelope_id.clone(), envelope.previous.clone())),
        unresolved,
        quarantined,
    })
}

/// Reads one listing page of envelopes in byte-bounded batches of at most
/// `CONCURRENCY` using `FuturesOrdered`, returning results in exact input
/// order and cancelling remaining in-flight reads in the batch on the earliest
/// error.
async fn read_status_page(
    store: &dyn ObjectStore,
    objects: &[object_store::ObjectMeta],
    namespace: &str,
    taken: &crate::commit::Taken,
) -> Result<Vec<ReadStatus>> {
    let mut ordered = Vec::with_capacity(objects.len());
    let mut next = 0usize;
    while next < objects.len() {
        let mut batch = futures::stream::FuturesOrdered::new();
        let mut batch_bytes = 0u64;
        while next < objects.len()
            && batch.len() < crate::io::CONCURRENCY
            && (batch.is_empty()
                || batch_bytes.saturating_add(objects[next].size)
                    <= fyrr_core::limits::MAX_ENVELOPE_BYTES)
        {
            let path = &objects[next].location;
            batch_bytes = batch_bytes.saturating_add(objects[next].size);
            next += 1;
            batch.push_back(read_status_envelope(store, path, namespace, taken));
        }
        while let Some(outcome) = batch.next().await {
            ordered.push(outcome?);
        }
    }
    Ok(ordered)
}

/// Counts are relative to the content_sequence pinned here, not an atomic
/// backlog snapshot. Listing may see later arrivals; counts are exact when the
/// namespace is quiescent, and concurrent commits can overcount pending work.
pub(crate) async fn status(config: &Config, sources: bool) -> Result<serde_json::Value> {
    let head = optional_head(config)
        .await?
        .ok_or(WriterError::NamespaceUnavailable)?;
    let (store, root) = namespace_store(config)?;
    let served = crate::commit::served_manifest(config, &head).await?;
    let served = served.as_deref();
    let taken = served.map_or_else(
        || crate::commit::Taken::of_head(&head),
        crate::commit::Taken::of,
    );
    let prefix = root.clone().join("envelopes");
    let mut pages = store.list(Some(&prefix)).try_chunks(STATUS_PAGE_PATHS);
    let mut envelopes = 0;
    // What no publication resolved, without its body: the committer holds all of
    // it. One of another namespace, which the committer refuses, is not pending.
    let mut unresolved = BTreeMap::<String, StatusLink>::new();
    let mut unreadable = BTreeSet::new();
    let mut history = History::new();
    let mut quarantine = BTreeMap::<String, u64>::new();
    while let Some(objects) = pages.try_next().await.map_err(|failed| failed.1)? {
        #[cfg(test)]
        tests::page(objects.len());
        envelopes += objects.len();
        // Bounded concurrent reads over each 128-path page, dropping each
        // decoded envelope body before yielding its summary and replaying
        // results in deterministic listing order.
        for item in
            read_status_page(store.as_ref(), &objects, &config.namespace.name, &taken).await?
        {
            match item {
                ReadStatus::Unreadable(id) => unreadable.extend(id),
                ReadStatus::Ok {
                    unresolved: link,
                    content,
                    quarantined,
                } => {
                    if let Some(link) = link {
                        unresolved.insert(link.id.clone(), link);
                    }
                    for (reason, count) in &quarantined {
                        *quarantine.entry(reason.clone()).or_default() += count;
                    }
                    if sources && let Some((id, previous)) = content {
                        history.insert(id, (previous, quarantined));
                    }
                }
            }
        }
    }
    let policy = crate::io::policy_in(config, store.as_ref(), &root, &head).await?;
    // The chains the committer walks: the pending count follows them.
    let walked: BTreeSet<_> = unresolved
        .values()
        .flat_map(|e| crate::commit::chains_of(e.kind, &e.source_id, &head))
        .chain(
            (!unreadable.is_empty())
                .then(|| crate::commit::every_chain(config))
                .into_iter()
                .flatten(),
        )
        .collect();
    // And every chain a publication took an envelope of, of whatever source,
    // listed in this configuration or not: it breaks when its cursor goes,
    // whatever is pending, and `blocked_sources` names it. A broken members or
    // listing chain holds nothing until an envelope of it waits, which walks it.
    let taken_chains = taken
        .chains
        .iter()
        .flat_map(|(source, kinds)| kinds.keys().map(move |kind| (source.clone(), *kind)))
        .filter(|(_, kind)| !matches!(kind, SyncKind::Members | SyncKind::Reconcile));
    let keys: BTreeSet<_> = walked.iter().cloned().chain(taken_chains).collect();
    // An unreadable one that no chain can hold fails `writer status`, as it
    // fails the commit.
    // Reuse the group cursors already read while confirming the chains.
    let mut cursors = BTreeMap::new();
    let (mut chains, links) = crate::commit::chains(
        config,
        &taken.chains,
        &policy,
        &keys,
        &unreadable,
        &unresolved,
        |state| {
            if sources
                && matches!(state.kind, SyncKind::Content | SyncKind::Reconcile)
                && config
                    .sources
                    .iter()
                    .any(|s| s.id == state.source_id && crate::batch::group_listing(s))
            {
                // Group reports need only the timestamp, chain and counts.
                let mut summary = state.clone();
                summary.cursor = None;
                cursors.insert((state.source_id.clone(), state.kind), summary);
            }
        },
    )
    .await?;
    // A source whose chain does not reach what a publication took publishes
    // nothing of its permissions, content or listings until it is whole again.
    let mut blocked_sources = BTreeSet::new();
    let mut broken_content = BTreeSet::new();
    for ((source, kind), chain) in &chains {
        if matches!(chain, crate::commit::Chain::Broken) {
            blocked_sources.insert(source.clone());
            if *kind == SyncKind::Content {
                broken_content.insert(source.clone());
            }
        }
    }
    chains.retain(|key, _| walked.contains(key));
    let facts = crate::commit::Facts {
        retired: &policy.retired_sources,
        chains: &chains,
    };
    // A link the walk read by ID, which no listing showed, is pending too.
    let pending = unresolved
        .values()
        .chain(&links)
        .filter(|link| crate::commit::classify(*link, &facts) == State::Pending)
        .count();
    let mut warnings = crate::maintenance::purge_warnings(config, &head, served).await?;
    // A retired source that the configuration still names: its syncs are
    // refused and its envelopes rejected until it is removed from the file.
    let retired_configured: Vec<&str> = config
        .sources
        .iter()
        .filter(|source| policy.retired_sources.contains_key(&source.id))
        .map(|source| source.id.as_str())
        .collect();
    if !retired_configured.is_empty() {
        warnings.push("retired_source_configured");
    }
    let identity = crate::io::identity_in(config, store.as_ref(), &root, &head).await?;
    // A source whose stored members or permissions give no right: the
    // configuration makes it `fixed`, or no longer names it, and it is not
    // retired. Its rows that carry its synchronized readers are read by no one.
    let unsynced: BTreeSet<&str> = identity
        .inputs
        .iter()
        .flatten()
        .filter(|input| crate::membership::unsynced(input, config))
        .map(|input| input.id.strip_prefix("permissions:").unwrap_or(&input.id))
        .filter(|source| !policy.retired_sources.contains_key(*source))
        .collect();
    if !unsynced.is_empty() {
        warnings.push("unsynced_source_inputs");
    }
    // A source served by the readers published while it was `fixed`, which its rows are not
    // asked for: the configuration synchronizes it, or no longer names it.
    let kept: Vec<&String> = policy
        .fixed_grants
        .keys()
        .filter(|source| !policy.retired_sources.contains_key(*source))
        .filter(|source| {
            !config.sources.iter().any(|s| {
                s.id == **source && s.permissions == fyrr_core::config::PermissionsMode::Fixed
            })
        })
        .collect();
    if !kept.is_empty() {
        warnings.push("fixed_readers_kept");
    }
    let directory = serde_json::json!({"provider":config.identity.directory.provider,"identity_generation":head.identity.generation,"principals":identity.principals.len(),"tokens":identity.tokens.len(),"sync_interval_ms":config.identity.directory.sync_interval.as_millis(),"encrypted_inputs":config.identity.encryption_key.is_some()});
    // The shape of the served version: the data files of its rows and the
    // segments of each index, which the cost of a read and of a commit follows.
    let fragments = served.map_or(0, |manifest| {
        let files = manifest.files.iter();
        files.filter(|file| file.path.starts_with("data/")).count()
    });
    let mut index_segments = BTreeMap::<&str, u64>::new();
    for index in served.iter().flat_map(|manifest| &manifest.indexes) {
        *index_segments.entry(&index.name).or_default() += 1;
    }
    // The Lance dataset and the version the head serves, for an operator's
    // direct read of it (docs/duckdb.md). DuckDB does not decode a file URI, so a
    // local path with percent-encoded characters is given as the path itself.
    let local = match config.storage.backend() {
        Some(StorageBackend::Local { root }) if config.storage.uri.contains('%') => {
            root.to_str().map(str::to_owned)
        }
        _ => None,
    };
    let storage = local.as_deref().unwrap_or(&config.storage.uri);
    let lance_dataset = NamespaceLayout::new(storage, &config.namespace.name).dataset_uri();
    let lance_version = head.content.as_ref().map(|p| p.lance_version);
    let details = if sources {
        Some(
            source_status(
                config,
                &head,
                &identity,
                &taken,
                &broken_content,
                history,
                cursors,
            )
            .await?,
        )
    } else {
        None
    };
    let mut report = serde_json::json!({"directory":directory,"warnings":warnings,"retired_sources_configured":retired_configured,"content_sequence":head.content.map(|p|p.sequence),"lance_dataset":lance_dataset,"lance_version":lance_version,"envelopes":envelopes,"pending_envelopes":pending,"blocked_sources":blocked_sources,"quarantine":quarantine,"fragments":fragments,"index_segments":index_segments,"source_reads":source_reads(config,&policy).await?});
    if let Some(details) = details {
        let directory = identity
            .inputs
            .iter()
            .flatten()
            .find(|i| i.kind == fyrr_core::identity::IdentityInputKind::Directory);
        report["directory"]["last_read_at"] = serde_json::json!(directory.map(|i| i.read_at));
        if directory.is_some()
            && let Some(at) = crate::failures::last_pull(config)
        {
            report["directory"]["last_pull_at"] = serde_json::json!(at);
        }
        report["sources"] = details;
        report["quarantine_period"] = serde_json::json!(
            "Skipped entries in retained content envelopes confirmed by the cursor, including pending changes. A document can count more than once. Incomplete counts are lower bounds."
        );
    }
    if !unsynced.is_empty() {
        report["unsynced_sources"] = serde_json::json!(unsynced);
    }
    if !kept.is_empty() {
        report["kept_reader_sources"] = serde_json::json!(kept);
    }
    if let Some(manifest) = served {
        let mut indexes = manifest.string_indexes(&policy.settings);
        indexes.retain(|_, status| status.pending || status.requested != Default::default());
        if !indexes.is_empty() {
            report["string_indexes"] = serde_json::json!(indexes);
        }
    }
    if let Some(recovery) = &identity.recovery {
        report["recovery"] = recovery_status(config, recovery, &policy).await?;
    }
    Ok(report)
}

/// A content chain as far back as the log still reaches, without any body.
type History = BTreeMap<String, (Option<String>, BTreeMap<String, u64>)>;

async fn source_status(
    config: &Config,
    head: &ServingHead,
    identity: &fyrr_core::identity::IdentityArtifact,
    taken: &crate::commit::Taken,
    broken_content: &BTreeSet<String>,
    mut history: History,
    mut cursors: BTreeMap<(String, SyncKind), fyrr_core::connector::CursorState>,
) -> Result<serde_json::Value> {
    use serde_json::json;
    let mut documents = BTreeMap::<String, u64>::new();
    if head.content.is_some() && !config.sources.is_empty() {
        let dataset = pinned(config, head).await?;
        let mut rows = dataset
            .scan()
            .project(&["source_id"])?
            .filter(apply::FIRST_RECORD)?
            .try_into_stream()
            .await?;
        while let Some(batch) = rows.try_next().await? {
            for id in apply::strings(&batch, "source_id")?.iter().flatten() {
                *documents.entry(id.to_owned()).or_default() += 1;
            }
        }
    }
    let unlinked = crate::membership::grants::unlinked_counts(config, identity, |_, _| {}).await?;
    let now = fyrr_core::clock::now();
    let mut sources = json!({});
    for source in &config.sources {
        let id = &source.id;
        let documents = documents.get(id).copied().unwrap_or_default();
        let kind = SyncKind::Content;
        let mut peek = async |kind| {
            if let Some(state) = cursors.remove(&(id.clone(), kind)) {
                return Ok(Some(state));
            }
            crate::sync_lease::CursorLease::peek(config, id, kind).await
        };
        // A valid but stale cursor can predate a published skip. Its timestamp
        // and the chain it confirms cannot describe the last completed read.
        let (cursor, damaged) = if broken_content.contains(id) {
            (None, true)
        } else {
            match peek(kind).await {
                Ok(state) => (state, false),
                Err(WriterError::CursorInvalid) => (None, true),
                Err(error) => return Err(error),
            }
        };
        let at = cursor
            .as_ref()
            .map(|c| c.updated_at)
            .filter(|at| *at > chrono::DateTime::UNIX_EPOCH);
        let mut last = cursor
            .as_ref()
            .and_then(|c| c.last.as_ref())
            .map(|e| e.id.clone());
        let lost =
            damaged || (last.is_none() && (documents > 0 || taken.watermark(id, kind).is_some()));
        let mut incomplete = lost;
        let mut counts = BTreeMap::<String, u64>::new();
        // Follow only cursor-confirmed entries. An orphan left by a worker
        // that lost its lease does not count, even if its sequence matches.
        while let Some(key) = last {
            let Some((previous, reasons)) = history.remove(&key) else {
                incomplete = true;
                break;
            };
            for (reason, n) in reasons {
                *counts.entry(reason).or_default() += n;
            }
            last = previous;
        }
        let mut row = json!({
            "content_read": if at.is_some() {"completed"} else if lost {"unknown"} else {"never"},
            "last_read_at": at,
            "last_failure": crate::failures::status(config, source),
            "age_ms": at.map(|stamp|(now-stamp).num_milliseconds().max(0)),
            "documents":documents,
            "quarantine_history": if incomplete {"incomplete"} else {"complete"},
            "quarantine_entries": (!incomplete || !counts.is_empty()).then_some(counts),
        });
        // A listing advances independently of the content and authorization reads.
        if crate::batch::group_listing(source) {
            match peek(SyncKind::Reconcile).await {
                Ok(Some(state)) if !state.unread_parts.is_empty() => {
                    row["reconcile_unread_parts"] = json!(state.unread_parts);
                }
                Ok(_) | Err(WriterError::CursorInvalid) => {}
                Err(error) => return Err(error),
            }
        }
        if let Some(cursor) = &cursor {
            if !cursor.unread_parts.is_empty() {
                row["unread_parts"] = json!(cursor.unread_parts);
            }
            for (reason, count) in [
                ("without_text", cursor.without_text),
                ("too_large", cursor.too_large),
                ("unsupported_type", cursor.unsupported_type),
            ] {
                if let Some(count) = count {
                    row[reason] = json!(count);
                }
            }
        }
        if let Some(skipped) = crate::batch::SkippedProjects::read(
            &source.provider,
            kind,
            cursor.as_ref().and_then(|s| s.cursor.as_deref()),
        ) {
            row["skipped_projects"] = json!(skipped);
        }
        // Slack prefixes its large-workspace cursor with U<count>:. Never
        // display the cursor itself, even when the provider returns junk.
        if source.provider == "slack"
            && let Some(value) = cursor.as_ref().and_then(|c| c.cursor.as_deref())
            && let Some((count, _)) = value.strip_prefix('U').and_then(|v| v.split_once(':'))
            && let Ok(unread @ 0..=300) = count.parse::<u16>()
        {
            row["unread_channels"] = json!(unread);
        }
        if source.permissions == fyrr_core::config::PermissionsMode::Sync {
            row["unlinked_accounts"] = json!(unlinked.get(id));
        }
        sources[id] = row;
    }
    Ok(sources)
}

/// The recovery gate of a copied namespace as `writer status` shows it: when
/// its rights were read, whether they were accepted, and each read it still
/// waits for with why it has not followed the copy.
async fn recovery_status(
    config: &Config,
    recovery: &fyrr_core::identity::Recovery,
    policy: &fyrr_core::publication::PolicyArtifact,
) -> Result<serde_json::Value> {
    let mut gate = recovery.clone();
    let pending: Vec<String> = if recovery.accepted_at.is_some() {
        Vec::new()
    } else {
        gate.required.extend(crate::membership::running(config));
        crate::membership::pending(&gate, policy)
            .into_iter()
            .map(str::to_owned)
            .collect()
    };
    // The providers of the configured sources a pending read waits for: one
    // without that kind of read never clears it.
    let mut synced = config.clone();
    synced.sources.retain(|source| {
        source.permissions == fyrr_core::config::PermissionsMode::Sync
            && pending
                .iter()
                .any(|entry| entry.split_once(':').is_some_and(|(s, _)| s == source.id))
    });
    let discovery = if synced.sources.is_empty() {
        None
    } else {
        tokio::task::spawn_blocking(move || {
            crate::sync::discover_configured(&synced, crate::sync::DISCOVERY_JOBS).ok()
        })
        .await
        .map_err(|_| WriterError::RuntimeUnavailable)?
    };
    // A snapshot file built before the copy clears nothing, however often it
    // is pulled: its `built_at`, and what it must be later than. One that
    // cannot be looked at without reading what a pull reads is unverified.
    let snapshot = match crate::membership::directory_bound(config, recovery) {
        Some(bound)
            if config.identity.directory.provider
                == fyrr_core::config::DirectoryProvider::Snapshot
                && pending
                    .iter()
                    .any(|entry| entry == fyrr_core::identity::RECOVERY_DIRECTORY) =>
        {
            match crate::directory_pull::snapshot_built_at(config).await {
                Ok(built_at) if built_at <= bound => Some(serde_json::json!({
                    "reason": "stale_snapshot", "built_at": built_at, "built_after": bound,
                })),
                Ok(_) => None,
                Err(cause) => Some(serde_json::json!({
                    "reason": "snapshot_unverified", "cause": cause, "built_after": bound,
                })),
            }
        }
        _ => None,
    };
    let reason = |entry: &str| -> String {
        let Some((source, kind)) = entry.split_once(':') else {
            return match config.identity.directory.provider {
                fyrr_core::config::DirectoryProvider::None => "not_configured".into(),
                fyrr_core::config::DirectoryProvider::Scim => "awaiting_confirmation".into(),
                _ => "awaiting_read".into(),
            };
        };
        let Some(configured) = config.sources.iter().find(|s| s.id == source) else {
            return "not_configured".into();
        };
        if configured.permissions != fyrr_core::config::PermissionsMode::Sync {
            return "not_sync".into();
        }
        if kind == "members" && configured.intervals.members.is_none() {
            return "kind_not_configured".into();
        }
        let info = discovery.as_ref().and_then(|discovery| {
            discovery
                .find(&configured.provider)
                .filter(|provider| provider.is_compatible())
                .and_then(|provider| provider.info.as_ref())
        });
        let Some(info) = info else {
            return "provider_unavailable".into();
        };
        let wanted = match kind {
            "permissions" => SyncKind::Permissions,
            "members" => SyncKind::Members,
            _ => SyncKind::Reconcile,
        };
        if info.sync_kinds.contains(&wanted) {
            "awaiting_read".into()
        } else {
            format!("provider_lacks:{kind}")
        }
    };
    let pending: Vec<_> = pending
        .iter()
        .map(|entry| match &snapshot {
            Some(snapshot) if entry == fyrr_core::identity::RECOVERY_DIRECTORY => {
                let mut pending = snapshot.clone();
                pending["entry"] = serde_json::json!(entry);
                pending
            }
            _ => serde_json::json!({"entry": entry, "reason": reason(entry)}),
        })
        .collect();
    Ok(serde_json::json!({
        "rights_as_of": recovery.rights_as_of,
        "copied_at": recovery.copied_at,
        "accepted_at": recovery.accepted_at,
        "required": gate.required,
        "cleared": recovery.cleared,
        "pending": pending,
    }))
}

/// Probes up to `paths.len()` old unreferenced dataset files for existence
/// with bounded concurrency while preserving sequential result/error order.
/// Probes `paths[0]` first so the common warning case (uncleaned old manifest)
/// issues only a single `HEAD`, then probes the remainder concurrently.
/// Returns `(probes_checked, warning_triggered)`.
async fn probe_old_files(
    store: &dyn ObjectStore,
    paths: &[Path],
    overflow: bool,
) -> Result<(usize, bool)> {
    let mut probed = 0;
    if let Some((first, rest)) = paths.split_first() {
        probed += 1;
        match store.head(first).await {
            Ok(_) => return Ok((probed, true)),
            Err(object_store::Error::NotFound { .. }) => {}
            Err(_) => return Err(WriterError::StorageUnavailable),
        }
        let mut rest = rest.iter();
        let mut in_flight = futures::stream::FuturesOrdered::new();
        loop {
            while in_flight.len() < crate::io::CONCURRENCY {
                let Some(path) = rest.next() else {
                    break;
                };
                in_flight.push_back(async move {
                    match store.head(path).await {
                        Ok(_) => Ok(true),
                        Err(object_store::Error::NotFound { .. }) => Ok(false),
                        Err(_) => Err(WriterError::StorageUnavailable),
                    }
                });
            }
            let Some(exists) = in_flight.next().await else {
                break;
            };
            probed += 1;
            if exists? {
                return Ok((probed, true));
            }
        }
    }
    Ok((probed, overflow))
}

/// A conservative warning, bounded in time, with no source/document identifiers or counts.
pub(crate) async fn purge_warnings(
    config: &Config,
    head: &ServingHead,
    served: Option<&ContentManifest>,
) -> Result<Vec<&'static str>> {
    let check = async {
        let Some(current) = served else {
            return Ok(false);
        };
        let (store, root) = namespace_store(config)?;
        let threshold = config
            .writer
            .purge_window
            .as_duration()
            .saturating_sub(VERSION_GRACE);
        let old = |at: chrono::DateTime<Utc>| age(at).is_some_and(|age| age >= threshold);
        if old(current
            .maintenance_completed_at
            .unwrap_or(current.committed_at))
        {
            return Ok(true);
        }
        let dataset = pinned(config, head).await?;
        // `empty`, not `array_length`: Lance reads the lengths of a list by a path
        // of its own, which opens every data file once more.
        let mut stream = dataset
            .scan()
            .project(&["source_id", "metadata_json"])?
            // `starts_with`, not `LIKE`, whose `_` would match any character.
            .filter(&format!(
                "empty(readers) AND NOT starts_with(source_id, '{}')",
                fyrr_core::connector::STATE_SOURCE_PREFIX
            ))?
            .try_into_stream()
            .await?;
        let (mut denied, mut revoked_at) = (0, BTreeSet::new());
        while let Some(rows) = stream.try_next().await? {
            let sources = apply::strings(&rows, "source_id")?;
            for row in 0..rows.num_rows() {
                let state = apply::state(&rows, row)?;
                let source = config.sources.iter().find(|s| s.id == sources.value(row));
                if source.is_none_or(|source| !crate::maintenance::waits(source, &state)) {
                    denied += 1;
                    revoked_at.insert(state.publication_sequence);
                }
            }
            if denied >= 64 {
                return Ok(true);
            }
        }
        let mut probes = 0;
        let files: BTreeSet<_> = current.files.iter().map(|f| f.path.clone()).collect();
        let cut = fyrr_storage::history_cut(store.as_ref(), &root).await?;
        let mut previous = if cut.as_ref() == Some(&current.publication_id) {
            None
        } else {
            current.previous_publication_id.clone()
        };
        for _ in 0..64 {
            let Some(id) = previous else {
                return Ok(false);
            };
            // A maintenance that cut the history meanwhile ends the walk.
            let older = fyrr_storage::read_older_manifest(
                store.as_ref(),
                &root,
                &format!("publications/{id}.json"),
                cut.as_ref(),
            )
            .await;
            let manifest = match older {
                Ok(Some(manifest)) => manifest,
                Ok(None) => return Ok(false),
                // What a lost manifest kept is not known.
                Err(fyrr_storage::StorageError::PublicationInvalid) => return Ok(true),
                Err(error) => return Err(error.into()),
            };
            if old(manifest.committed_at) {
                if revoked_at.contains(&manifest.sequence) {
                    return Ok(true);
                }
                // Old payloads retained for restore also need to be removed before
                // the deadline. Check existence, never count their rows or files.
                let budget = 64 - probes;
                let mut to_probe = Vec::new();
                let mut overflow = false;
                for file in manifest.files.iter().filter(|f| !files.contains(&f.path)) {
                    if to_probe.len() == budget {
                        overflow = true;
                        break;
                    }
                    to_probe.push(fyrr_storage::object_path(
                        &root,
                        &format!("dataset.lance/{}", file.path),
                    ));
                }
                let (checked, at_risk) =
                    probe_old_files(store.as_ref(), &to_probe, overflow).await?;
                probes += checked;
                if at_risk {
                    return Ok(true);
                }
            }
            // Maintenance deleted the history before the cut.
            previous = if cut.as_ref() == Some(&manifest.publication_id) {
                None
            } else {
                manifest.previous_publication_id
            };
        }
        // More history than the bounded probe can certify is conservatively warned.
        Ok::<_, WriterError>(previous.is_some())
    };
    let risk = match tokio::time::timeout(
        config.writer.maintenance.step_max_duration.as_duration(),
        check,
    )
    .await
    {
        Ok(result) => result?,
        Err(_) => true,
    };
    Ok(if risk {
        vec!["physical_purge_deadline_at_risk"]
    } else {
        Vec::new()
    })
}

/// The envelopes of purged sources, found by reads alone.
pub(crate) async fn purged_envelopes(
    config: &Config,
    policy: &fyrr_core::publication::PolicyArtifact,
) -> Result<Vec<(Path, PreparedEnvelope)>> {
    let purged = |source: &str| {
        let retired = policy.retired_sources.get(source);
        retired.is_some_and(|source| source.purged_at.is_some())
    };
    if !policy.retired_sources.keys().any(|source| purged(source)) {
        return Ok(Vec::new());
    }
    let mut objects = crate::commit::envelope_objects(config).await?;
    // An ID states its source: an envelope of one that is not purged is not read.
    objects.retain(|object| {
        let at = crate::commit::envelope_id_of(&object.location).and_then(chain_position);
        at.is_none_or(|at| purged(at.source_id))
    });
    let (mut read, _) = crate::commit::read_envelopes(config, &objects).await?;
    read.retain(|(_, envelope)| purged(&envelope.source_id));
    Ok(read)
}

/// Purged sources cannot leave unpublished worker payloads in the log.
/// Returns the policy of the head.
pub(crate) async fn discard_purged(
    config: &Config,
    lease: &crate::lease::LeaseGuard,
) -> Result<fyrr_core::publication::PolicyArtifact> {
    let head = lease.head().await?;
    let (store, root) = namespace_store(config)?;
    let policy = crate::commit::rewritable_policy(config, store.as_ref(), &root, &head).await?;
    discard(config, lease, purged_envelopes(config, &policy).await?).await?;
    Ok(policy)
}

/// Deletes `paths` in bounded chunks after confirming both `deadline` and
/// `lease.held_in_storage()` before every non-empty chunk, re-checking
/// `deadline` after the storage check so a slow read never starts a late batch.
async fn delete_checked_chunks(
    lease: &crate::lease::LeaseGuard,
    store: &dyn object_store::ObjectStore,
    paths: &[Path],
    deadline: crate::maintenance::StepDeadline,
) -> Result<(usize, bool)> {
    let mut deleted = 0;
    for chunk in paths.chunks(crate::io::DELETE_CHUNK) {
        if deadline.exceeded() {
            return Ok((deleted, false));
        }
        lease.held_in_storage().await?;
        if deadline.exceeded() {
            return Ok((deleted, false));
        }
        deleted += crate::io::delete_all(store, chunk.iter().cloned()).await?;
    }
    Ok((deleted, true))
}

/// Maintenance variant of [`discard_purged`]: bounds discovery reads and
/// destructive deletes by `deadline` and checks `lease.held_in_storage()` before
/// every non-empty delete chunk. Returns `(policy, made_progress, complete)`.
async fn discard_purged_within(
    config: &Config,
    lease: &crate::lease::LeaseGuard,
    deadline: crate::maintenance::StepDeadline,
) -> Result<(fyrr_core::publication::PolicyArtifact, bool, bool)> {
    let head = lease.head().await?;
    let (store, root) = namespace_store(config)?;
    let policy = deadline
        .within(crate::commit::rewritable_policy(
            config,
            store.as_ref(),
            &root,
            &head,
        ))
        .await?;
    let purged = deadline.within(purged_envelopes(config, &policy)).await?;
    if purged.is_empty() {
        return Ok((policy, false, true));
    }
    let kept = deadline
        .within(crate::maintenance::retained(config, &head, None))
        .await?;
    let named: BTreeSet<_> = (kept.iter().flat_map(|manifest| &manifest.files))
        .map(|file| &file.path)
        .collect();
    let (store, root, durability) = fyrr_storage::cleanup_namespace_store(config)?;
    let outcome: Result<(bool, bool)> = async {
        let mut batch_envelopes = Vec::new();
        let mut with_files = Vec::new();
        for (path, envelope) in purged {
            match envelope.payload {
                EnvelopePayload::Content(payload) => {
                    // A refused envelope stays in the log with any name: a name the
                    // committer does not take never stops the purge and is left in place.
                    let files: Vec<_> = payload
                        .fragments
                        .iter()
                        .flat_map(|fragment| &fragment.files)
                        .filter(|file| {
                            crate::apply::staged_name(&file.path).is_some()
                                && !named.contains(&file.path)
                        })
                        .map(|file| {
                            fyrr_storage::object_path(
                                &root,
                                &format!("dataset.lance/{}", file.path),
                            )
                        })
                        .collect();
                    if files.is_empty() {
                        batch_envelopes.push(path);
                    } else {
                        with_files.push((path, files));
                    }
                }
                _ => batch_envelopes.push(path),
            }
        }
        let mut progress = false;
        let (gone, done) =
            delete_checked_chunks(lease, store.as_ref(), &batch_envelopes, deadline).await?;
        progress |= gone > 0;
        if !done {
            return Ok((progress, false));
        }
        for (path, files) in with_files {
            let (gone, done) =
                delete_checked_chunks(lease, store.as_ref(), &files, deadline).await?;
            progress |= gone > 0;
            // The envelope is the retry index for these retired fragments.
            // Persist their disappearance before removing that index entry,
            // and delete each completed index entry immediately so partial
            // passes shrink the backlog monotonically instead of repeating.
            durability.finish().await?;
            if !done {
                return Ok((progress, false));
            }
            let (gone, done) =
                delete_checked_chunks(lease, store.as_ref(), std::slice::from_ref(&path), deadline)
                    .await?;
            progress |= gone > 0;
            if !done {
                return Ok((progress, false));
            }
        }
        Ok((progress, true))
    }
    .await;
    match outcome {
        Ok((progress, complete)) => {
            durability.finish().await?;
            Ok((policy, progress, complete))
        }
        Err(error) => {
            let _ = durability.finish().await;
            Err(error)
        }
    }
}

/// Deletes envelopes of a source that is purged, each after its data files, but for
/// the files that a kept version names: those age out with it.
pub(crate) async fn discard(
    config: &Config,
    lease: &crate::lease::LeaseGuard,
    purged: Vec<(Path, PreparedEnvelope)>,
) -> Result<()> {
    if purged.is_empty() {
        return Ok(());
    }
    let (store, root, durability) = fyrr_storage::cleanup_namespace_store(config)?;
    let kept = crate::maintenance::retained(config, &lease.head().await?, None).await?;
    let named: BTreeSet<_> = (kept.iter().flat_map(|manifest| &manifest.files))
        .map(|file| &file.path)
        .collect();
    let mut retired = Vec::new();
    for (path, envelope) in purged {
        if let EnvelopePayload::Content(payload) = &envelope.payload {
            // A refused envelope stays in the log with any name: a name the
            // committer does not take never stops the purge and is left in place.
            let files = payload
                .fragments
                .iter()
                .flat_map(|fragment| &fragment.files)
                .filter(|file| {
                    crate::apply::staged_name(&file.path).is_some() && !named.contains(&file.path)
                })
                .map(|file| {
                    fyrr_storage::object_path(&root, &format!("dataset.lance/{}", file.path))
                })
                .collect();
            crate::io::delete_held(lease, store.as_ref(), files).await?;
            // The envelope is the retry index for these retired fragments.
            // Persist their disappearance before removing that index entry.
            durability.finish().await?;
        }
        retired.push(path);
    }
    crate::io::delete_held(lease, store.as_ref(), retired).await?;
    durability.finish().await?;
    Ok(())
}

/// What [`cleanup_held`] reads of an envelope, kept as it is read: the rest of its
/// body is dropped.
struct Held {
    path: Path,
    link: StatusLink,
    of_namespace: bool,
    created_at: chrono::DateTime<chrono::Utc>,
    /// A listing part that is not its read's last.
    open_part: bool,
    /// [`crate::commit::part_before`].
    part_before: Option<String>,
    /// The snapshot object of a members part.
    members: Option<String>,
}

impl Held {
    fn of(config: &Config, path: &Path, envelope: PreparedEnvelope) -> Self {
        let part_before = crate::commit::part_before(&envelope).cloned();
        let (open_part, members) = match envelope.payload {
            EnvelopePayload::Reconcile(ref listing) => (!listing.last, None),
            EnvelopePayload::Members(ref part) => (false, Some(part.snapshot_object.clone())),
            _ => (false, None),
        };
        Self {
            path: path.clone(),
            of_namespace: envelope.namespace == config.namespace.name,
            created_at: envelope.created_at,
            open_part,
            part_before,
            members,
            link: StatusLink::from(&envelope),
        }
    }
}

/// Deletes the envelopes that are old and over. Returns how many, the members
/// objects that the rest of the log names (none when an envelope does not
/// parse), and whether all eligible old envelopes were deleted before the step
/// deadline and per-pass cap.
pub(crate) async fn cleanup_held(
    config: &Config,
    lease: &crate::lease::LeaseGuard,
) -> Result<(usize, Option<BTreeSet<String>>, bool)> {
    cleanup_held_with_limit(config, lease, fyrr_storage::group_max_rows()).await
}

async fn cleanup_held_with_limit(
    config: &Config,
    lease: &crate::lease::LeaseGuard,
    max_rows: u64,
) -> Result<(usize, Option<BTreeSet<String>>, bool)> {
    let deadline = crate::maintenance::StepDeadline::start(config);
    let (policy, purged_progress, purged_complete) =
        discard_purged_within(config, lease, deadline).await?;
    if !purged_complete {
        if !purged_progress {
            return Err(WriterError::MaintenanceStepDeadline);
        }
        return Ok((0, None, false));
    }
    let head = lease.head().await?;
    let (store, _, durability) = fyrr_storage::cleanup_namespace_store(config)?;
    let (retired, members, unreadable, truncated) = deadline
        .within(async {
            let objects = crate::commit::envelope_objects(config).await?;
            let taken = crate::commit::taken(config, &head).await?;
            let (envelopes, unreadable) =
                crate::commit::read_envelopes_with(config, &objects, |path, e| {
                    Held::of(config, path, e)
                })
                .await?;
            let mut members = BTreeSet::new();
            // The chains are walked as the committer walks them: what is on
            // a chain stays, and so does what the committer waits on. An envelope that
            // is dead goes after `MAX_ENVELOPE_AGE`.
            let listed: BTreeMap<_, _> = envelopes
                .iter()
                .filter(|held| held.of_namespace && !taken.contains(&held.link.id))
                .map(|held| (held.link.id.clone(), held.link.clone()))
                .collect();
            let keys = (listed.values())
                .map(|link| (link.source_id.clone(), link.kind))
                .collect();
            let (chains, _) = crate::commit::chains(
                config,
                &taken.chains,
                &policy,
                &keys,
                &BTreeSet::new(),
                &listed,
                |_| {},
            )
            .await?;
            let facts = crate::commit::Facts {
                retired: &policy.retired_sources,
                chains: &chains,
            };
            let envelopes: Vec<_> = envelopes
                .into_iter()
                .map(|held| {
                    let waits = !taken.contains(&held.link.id);
                    let state = waits.then(|| crate::commit::classify(&held.link, &facts));
                    (held, state)
                })
                .collect();
            // What waits needs the parts before it of its read, and so does the end of an open
            // listing: its last part is not taken, and none of it is refused.
            let by_id: BTreeMap<_, _> = (envelopes.iter())
                .map(|(held, _)| (held.link.id.clone(), held))
                .collect();
            let mut parts = BTreeSet::new();
            for (held, state) in &envelopes {
                let link = &held.link;
                let open = held.open_part
                    && taken
                        .watermark(&link.source_id, link.kind)
                        .is_some_and(|end| end.id == link.id)
                    && !taken.open_rejections.contains(&link.id)
                    && !policy.retired_sources.contains_key(&link.source_id);
                let mut part = (state.is_some() || open).then_some(held);
                while let Some(before) = part.and_then(|held| held.part_before.as_ref()) {
                    part = by_id
                        .get(before)
                        .copied()
                        .filter(|_| parts.insert(before.clone()));
                }
            }
            let mut retired = Vec::new();
            let mut truncated = false;
            for (held, state) in envelopes {
                let id = &held.link.id;
                let end = taken.watermark(&held.link.source_id, held.link.kind);
                let kept = match state {
                    Some(state) => state != State::Dead,
                    // Of what is taken, the watermark holds the lease generation that a new
                    // cursor follows.
                    None => end.is_some_and(|end| end.id == *id) || parts.contains(id),
                };
                if kept
                    || crate::maintenance::age(held.created_at)
                        .is_none_or(|age| age < MAX_ENVELOPE_AGE)
                {
                    members.extend(held.members);
                    continue;
                }
                if retired.len() as u64 >= max_rows {
                    truncated = true;
                    members.extend(held.members);
                    continue;
                }
                retired.push(held.path);
            }
            Ok((retired, members, unreadable, truncated))
        })
        .await?;
    // Old envelopes go a `DeleteObjects` request at a time after confirming
    // the lease still holds in storage: an active `delete_all` is never
    // cancelled mid-flight, and partial timeouts are propagated to the caller.
    let outcome = delete_checked_chunks(lease, store.as_ref(), &retired, deadline).await;
    let (deleted, deleted_all) = match outcome {
        Ok(result) => {
            durability.finish().await?;
            result
        }
        Err(error) => {
            let _ = durability.finish().await;
            return Err(error);
        }
    };
    if !deleted_all && deleted == 0 && !purged_progress {
        return Err(WriterError::MaintenanceStepDeadline);
    }
    Ok((
        deleted,
        unreadable.is_empty().then_some(members),
        deleted_all && !truncated,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use fyrr_core::{
        Contract, SchemaVersion,
        envelope::{QuarantineEntry, leased_envelope_id},
        publication::ContentPointer,
        write_contract,
    };
    use serde::{Deserialize, Deserializer, Serialize};
    use std::{cell::RefCell, ops::Deref, sync::Arc, sync::Mutex};

    #[derive(Debug, Default, Clone, Copy)]
    struct Trace {
        live: usize,
        peak: usize,
        decoded: usize,
        pages: usize,
        max_paths: usize,
    }
    thread_local! { static TRACE: RefCell<Arc<Mutex<Trace>>> = RefCell::new(Arc::default()); }
    pub(super) fn page(paths: usize) {
        TRACE.with(|trace| {
            let trace = trace.borrow();
            let mut trace = trace.lock().unwrap();
            trace.pages += 1;
            trace.max_paths = trace.max_paths.max(paths);
        });
    }
    // Track the actual deserialized owner's lifetime, including buffered owners
    // if the status path ever regresses to collecting decoded envelopes.
    #[derive(Serialize)]
    #[serde(transparent)]
    pub(super) struct TrackedEnvelope {
        envelope: PreparedEnvelope,
        #[serde(skip)]
        trace: Arc<Mutex<Trace>>,
    }
    impl<'de> Deserialize<'de> for TrackedEnvelope {
        fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
            let envelope = PreparedEnvelope::deserialize(deserializer)?;
            let trace = TRACE.with(|trace| trace.borrow().clone());
            {
                let mut stats = trace.lock().unwrap();
                stats.live += 1;
                stats.decoded += 1;
                stats.peak = stats.peak.max(stats.live);
            }
            Ok(Self { envelope, trace })
        }
    }
    impl Deref for TrackedEnvelope {
        type Target = PreparedEnvelope;
        fn deref(&self) -> &Self::Target {
            &self.envelope
        }
    }
    impl Drop for TrackedEnvelope {
        fn drop(&mut self) {
            self.trace.lock().unwrap().live -= 1;
        }
    }
    impl Contract for TrackedEnvelope {
        const NAME: &'static str = PreparedEnvelope::NAME;
        const VERSION: SchemaVersion = PreparedEnvelope::VERSION;
        fn schema_version(&self) -> SchemaVersion {
            self.envelope.schema_version
        }
        fn validate(&self) -> Result<(), String> {
            self.envelope.validate()
        }
    }

    #[tokio::test]
    #[ignore = "real publication supplied by the dense_path status fixture"]
    // Exact count assertions below use a quiescent namespace.
    async fn status_bounded_backlog_on_storage() {
        let config = fyrr_core::config::load(std::path::Path::new(
            &std::env::var("FYRR_TEST_STATUS_CONFIG").unwrap(),
        ))
        .unwrap()
        .config;
        let baseline = status(&config, false).await.unwrap();
        let mut head = optional_head(&config).await.unwrap().unwrap();
        let (store, root) = namespace_store(&config).unwrap();
        let prefix = root.clone().join("envelopes");
        let mut listing = store.list(Some(&prefix));
        let mut seed = None;
        while let Some(object) = listing.try_next().await.unwrap() {
            let candidate: PreparedEnvelope =
                fyrr_storage::read_contract(store.as_ref(), &object.location)
                    .await
                    .unwrap();
            if matches!(candidate.payload, EnvelopePayload::Content(_)) {
                seed = Some(candidate);
                break;
            }
        }
        drop(listing);
        let seed = seed.unwrap();
        let EnvelopePayload::Content(content) = &seed.payload else {
            unreachable!()
        };
        assert!(content.quarantined.is_empty());
        assert!(
            !content.documents.is_empty(),
            "use real payload-bearing worker envelopes"
        );
        let marker = std::env::var("FYRR_TEST_STATUS_PRIVATE_CURSOR").unwrap();
        // The backlog is a chain that the content cursor confirmed.
        let mut cursor = crate::sync_lease::CursorLease::peek(&config, &seed.source_id, seed.kind)
            .await
            .unwrap()
            .unwrap();
        let mut ids = Vec::new();
        for offset in 0..260 {
            let mut envelope = seed.clone();
            envelope.sequence += 1000 + offset;
            envelope.cursor.start = Some(marker.clone());
            envelope.lease_generation = cursor.lease.as_ref().unwrap().epoch;
            envelope.previous = cursor.last.as_ref().map(|last| last.id.clone());
            envelope.envelope_id = leased_envelope_id(
                &envelope.namespace,
                &envelope.source_id,
                envelope.kind,
                envelope.sequence,
                envelope.rejection_generation,
                envelope.cursor.start.as_deref(),
                envelope.lease_generation,
            );
            cursor.sequence = envelope.sequence;
            cursor.last = Some(fyrr_core::connector::LastEnvelope {
                sequence: envelope.sequence,
                id: envelope.envelope_id.clone(),
            });
            let EnvelopePayload::Content(content) = &mut envelope.payload else {
                unreachable!()
            };
            content.quarantined = [WriterError::DocumentInvalid.as_str(), "document_oversized"]
                .into_iter()
                .map(|reason| QuarantineEntry {
                    root_digest: format!("sha256:{}", "0".repeat(64)),
                    revision_digest: format!("sha256:{}", "1".repeat(64)),
                    reason: reason.into(),
                })
                .collect();
            envelope.validate().unwrap();
            store
                .put(
                    &prefix
                        .clone()
                        .join(format!("{}.json", envelope.envelope_id)),
                    write_contract(&envelope).into(),
                )
                .await
                .unwrap();
            ids.push(envelope.envelope_id);
        }
        store
            .put(
                &root.clone().join("cursors").join(format!(
                    "{}-{}.json",
                    seed.source_id,
                    seed.kind.as_str()
                )),
                write_contract(&cursor).into(),
            )
            .await
            .unwrap();
        // Put a valid alias in a different page from its canonical ID, proving
        // membership follows the decoded ID, not an assumption about filenames.
        let alias = if ids.iter().filter(|id| *id < &seed.envelope_id).count() >= STATUS_PAGE_PATHS
        {
            "00-alias.json"
        } else {
            "zz-alias.json"
        };
        store
            .put(&prefix.clone().join(alias), write_contract(&seed).into())
            .await
            .unwrap();
        let mut manifest: fyrr_core::publication::ContentManifest = fyrr_storage::read_contract(
            store.as_ref(),
            &Path::from(format!(
                "{root}/{}",
                head.content.as_ref().unwrap().manifest
            )),
        )
        .await
        .unwrap();
        for (applied, rejected) in [(0..50, 50..80), (80..130, 130..170)] {
            manifest.previous_publication_id = Some(manifest.publication_id.clone());
            manifest.sequence += 1;
            manifest.publication_id = format!("status-proof-{}", manifest.sequence);
            manifest.committed_at = fyrr_core::clock::now();
            manifest.envelope_ids = ids[applied.clone()].to_vec();
            manifest
                .chains
                .entry(seed.source_id.clone())
                .or_default()
                .insert(
                    seed.kind,
                    fyrr_core::connector::LastEnvelope {
                        sequence: seed.sequence + 1000 + rejected.end as u64 - 1,
                        id: ids[rejected.end - 1].clone(),
                    },
                );
            let path = format!("publications/{}.json", manifest.publication_id);
            store
                .put(
                    &Path::from(format!("{root}/{path}")),
                    write_contract(&manifest).into(),
                )
                .await
                .unwrap();
            head.content = Some(ContentPointer {
                publication_id: manifest.publication_id.clone(),
                sequence: manifest.sequence,
                lance_version: manifest.lance_version,
                manifest: path,
                committed_at: manifest.committed_at,
            });
        }
        store
            .put(
                &root.clone().join("head.json"),
                write_contract(&head).into(),
            )
            .await
            .unwrap();
        let trace = Arc::new(Mutex::new(Trace::default()));
        TRACE.with(|slot| *slot.borrow_mut() = trace.clone());
        let result = status(&config, false).await.unwrap();
        assert_eq!(
            result["envelopes"].as_u64().unwrap(),
            baseline["envelopes"].as_u64().unwrap() + 261
        );
        assert_eq!(
            result["pending_envelopes"].as_u64().unwrap(),
            baseline["pending_envelopes"].as_u64().unwrap() + 90
        );
        for reason in [WriterError::DocumentInvalid.as_str(), "document_oversized"] {
            assert_eq!(
                result["quarantine"][reason].as_u64().unwrap(),
                baseline["quarantine"][reason].as_u64().unwrap_or(0) + 260
            );
        }
        assert_eq!(result["content_sequence"], manifest.sequence);
        let stats = *trace.lock().unwrap();
        assert_eq!(stats.live, 0);
        assert_eq!(stats.peak, 1);
        assert_eq!(stats.decoded as u64, result["envelopes"].as_u64().unwrap());
        assert_eq!(stats.max_paths, STATUS_PAGE_PATHS);
        assert!(stats.pages >= 3);
        std::fs::write(
            std::env::var("FYRR_TEST_STATUS_RESULT").unwrap(),
            serde_json::to_vec(&result).unwrap(),
        )
        .unwrap();
    }

    /// Forward clock skew on a worker must not cause `cleanup_held` to delete an
    /// envelope whose `created_at` is in the future, while still deleting one
    /// older than `MAX_ENVELOPE_AGE`.
    #[tokio::test]
    async fn cleanup_held_keeps_future_skewed_envelopes() {
        let (config, root) = crate::lease::tests::created("clock-skew-envelopes").await;
        let lease = crate::lease::LeaseGuard::acquire(&config).await.unwrap();
        let (store, ns) = namespace_store(&config).unwrap();
        let base: PreparedEnvelope = serde_json::from_str(include_str!(
            "../../../fixtures/contracts/prepared-envelope/permissions.json"
        ))
        .unwrap();
        let make = |seq: u64, created_at: chrono::DateTime<Utc>| {
            let mut env = base.clone();
            env.namespace = config.namespace.name.clone();
            env.sequence = seq;
            env.created_at = created_at;
            env.envelope_id = leased_envelope_id(
                &env.namespace,
                &env.source_id,
                env.kind,
                env.sequence,
                env.rejection_generation,
                env.cursor.start.as_deref(),
                env.lease_generation,
            );
            env
        };
        let now = fyrr_core::clock::now();
        let future_env = make(1, now + chrono::Duration::minutes(10));
        let old_env = make(
            2,
            now - chrono::Duration::from_std(MAX_ENVELOPE_AGE).unwrap()
                - chrono::Duration::minutes(1),
        );
        let watermark_env = make(3, now);
        let future_path = ns
            .clone()
            .join("envelopes")
            .join(format!("{}.json", future_env.envelope_id));
        let old_path = ns
            .clone()
            .join("envelopes")
            .join(format!("{}.json", old_env.envelope_id));
        let watermark_path = ns
            .clone()
            .join("envelopes")
            .join(format!("{}.json", watermark_env.envelope_id));
        store
            .put(&future_path, write_contract(&future_env).into())
            .await
            .unwrap();
        let old_bytes = write_contract(&old_env);
        store
            .put(&old_path, old_bytes.clone().into())
            .await
            .unwrap();
        store
            .put(&watermark_path, write_contract(&watermark_env).into())
            .await
            .unwrap();
        let mut head = lease.head().await.unwrap();
        head.rejected_envelope_ids = vec![
            future_env.envelope_id,
            old_env.envelope_id,
            watermark_env.envelope_id,
        ];
        lease.publish(head).await.unwrap();

        let (deleted, _, complete) = cleanup_held(&config, &lease).await.unwrap();
        assert!(complete);
        assert_eq!(deleted, 1);
        assert!(
            store.head(&future_path).await.is_ok(),
            "future-skewed envelope must not be deleted"
        );
        assert!(
            store.head(&old_path).await.is_err(),
            "expired envelope must be deleted"
        );

        // `limit + 1` eligible expired envelopes must report `complete = false` so
        // maintenance does not leave its inputs cleanup while eligible envelopes remain.
        // Both expired envelopes (seq 2 and seq 4) sit strictly below the watermark (seq 5).
        let old2 = make(
            4,
            now - chrono::Duration::from_std(MAX_ENVELOPE_AGE).unwrap()
                - chrono::Duration::minutes(2),
        );
        let watermark2 = make(5, now);
        let old2_path = ns
            .clone()
            .join("envelopes")
            .join(format!("{}.json", old2.envelope_id));
        let watermark2_path = ns
            .clone()
            .join("envelopes")
            .join(format!("{}.json", watermark2.envelope_id));
        store
            .put(&old_path, old_bytes.clone().into())
            .await
            .unwrap();
        store
            .put(&old2_path, write_contract(&old2).into())
            .await
            .unwrap();
        store
            .put(&watermark2_path, write_contract(&watermark2).into())
            .await
            .unwrap();
        let mut head = lease.head().await.unwrap();
        head.rejected_envelope_ids.push(old2.envelope_id);
        head.rejected_envelope_ids.push(watermark2.envelope_id);
        lease.publish(head).await.unwrap();
        let (first_deleted, _, first_complete) =
            cleanup_held_with_limit(&config, &lease, 1).await.unwrap();
        assert_eq!(first_deleted, 1);
        assert!(
            !first_complete,
            "limit + 1 eligible expired envelopes must return complete = false"
        );
        let (second_deleted, _, second_complete) =
            cleanup_held_with_limit(&config, &lease, 1).await.unwrap();
        assert_eq!(second_deleted, 1);
        assert!(second_complete);

        // 1. Purged-source content envelopes: takeover stops before deleting
        //    the staged file (`data/...` key built identically to production) or
        //    envelope; once a valid lease runs, multiple partial deadline passes
        //    strictly drain the backlog by deleting each completed retry index.
        let make_purged_content = |seq: u64, staged_rel: &str| {
            let mut env: PreparedEnvelope = serde_json::from_str(include_str!(
                "../../../fixtures/contracts/prepared-envelope/content.json"
            ))
            .unwrap();
            env.namespace = config.namespace.name.clone();
            env.source_id = "purged-src".into();
            env.sequence = seq;
            env.envelope_id = leased_envelope_id(
                &env.namespace,
                &env.source_id,
                env.kind,
                env.sequence,
                env.rejection_generation,
                env.cursor.start.as_deref(),
                env.lease_generation,
            );
            if let EnvelopePayload::Content(ref mut payload) = env.payload
                && let Some(fragment) = payload.fragments.first_mut()
                && let Some(file) = fragment.files.first_mut()
            {
                file.path = staged_rel.into();
            }
            let env_path = ns
                .clone()
                .join("envelopes")
                .join(format!("{}.json", env.envelope_id));
            let staged_path = Path::from(format!("{ns}/dataset.lance/{staged_rel}"));
            (env, env_path, staged_path)
        };
        let (content1, purged_env1, staged_path1) =
            make_purged_content(1, "data/staged-purged-1.lance");
        let (content2, purged_env2, staged_path2) =
            make_purged_content(2, "data/staged-purged-2.lance");
        store.put(&staged_path1, "bytes1".into()).await.unwrap();
        store.put(&staged_path2, "bytes2".into()).await.unwrap();
        store
            .put(&purged_env1, write_contract(&content1).into())
            .await
            .unwrap();
        store
            .put(&purged_env2, write_contract(&content2).into())
            .await
            .unwrap();
        let head_now = lease.head().await.unwrap();
        let mut policy = crate::commit::rewritable_policy(&config, store.as_ref(), &ns, &head_now)
            .await
            .unwrap();
        policy.retired_sources.insert(
            "purged-src".into(),
            fyrr_core::publication::RetiredSource {
                retired_at: now,
                purged_at: Some(now),
            },
        );
        crate::commit::publish_policy(&config, &lease, head_now, policy)
            .await
            .unwrap();

        let valid_head = lease.head().await.unwrap();
        let mut stolen = valid_head.clone();
        stolen.lease = Some(fyrr_core::publication::Lease {
            holder: format!("holder-{}", "b".repeat(32)),
            epoch: lease.holder().epoch + 1,
            expires_at: fyrr_core::clock::now() + chrono::Duration::minutes(15),
        });
        store
            .put(
                &ns.clone().join("head.json"),
                write_contract(&stolen).into(),
            )
            .await
            .unwrap();
        assert_eq!(
            cleanup_held(&config, &lease).await.unwrap_err(),
            WriterError::LeaseLost
        );
        assert!(
            store.head(&staged_path1).await.is_ok() && store.head(&purged_env1).await.is_ok(),
            "purged source's staged file and envelope must survive after storage takeover"
        );

        // Restore valid lease under a hooked store: advance paused time past the
        // step deadline on the 3rd `GET head.json` (right after envelope 1's staged
        // file + retry index are deleted, before envelope 2 begins). Pass 1 must
        // remove envelope 1 + staged_path1 and return `complete = false`; pass 2
        // must drain envelope 2 + staged_path2 and return `complete = true`.
        let mut clean_head = valid_head;
        clean_head.lease = None;
        store
            .put(
                &ns.clone().join("head.json"),
                write_contract(&clean_head).into(),
            )
            .await
            .unwrap();
        let mut paced_config = config.clone();
        paced_config.writer.maintenance.step_max_duration =
            fyrr_core::units::ConfigDuration::from_secs(1);
        let mut paced_lease = crate::lease::LeaseGuard::acquire(&paced_config)
            .await
            .unwrap();
        let head_reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        crate::lease::LeaseGuard::swap_store(&mut paced_lease, |inner| {
            let head_reads = head_reads.clone();
            Arc::new(fyrr_storage::hooked::Hooked::new(inner).on_get(
                move |inner, path, options| {
                    let head_reads = head_reads.clone();
                    async move {
                        let res = inner.get_opts(&path, options).await;
                        if path.as_ref().ends_with("/head.json")
                            && head_reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 2
                        {
                            tokio::time::advance(std::time::Duration::from_secs(2)).await;
                        }
                        res
                    }
                },
            ))
        });
        tokio::time::pause();
        let (_, _, pass1_complete) = cleanup_held(&paced_config, &paced_lease).await.unwrap();
        assert!(
            !pass1_complete,
            "first partial purge pass must stop on deadline before the second envelope"
        );
        assert!(
            store.head(&staged_path1).await.is_err() && store.head(&purged_env1).await.is_err(),
            "first purged envelope and its staged file must be removed immediately"
        );
        assert!(
            store.head(&staged_path2).await.is_ok() && store.head(&purged_env2).await.is_ok(),
            "second purged envelope must remain for the next pass"
        );
        let (_, _, pass2_complete) = cleanup_held(&paced_config, &paced_lease).await.unwrap();
        assert!(
            pass2_complete,
            "second pass must drain the remaining purged backlog"
        );
        assert!(
            store.head(&staged_path2).await.is_err() && store.head(&purged_env2).await.is_err(),
            "second purged envelope and its staged file must be removed on pass 2"
        );
        tokio::time::resume();

        // 2. With no purged envelopes remaining, verify storage takeover also stops
        //    regular expired-envelope deletion (`cleanup_held` delete loop).
        store.put(&old_path, old_bytes.into()).await.unwrap();
        let mut stolen2 = paced_lease.head().await.unwrap();
        stolen2.lease = Some(fyrr_core::publication::Lease {
            holder: format!("holder-{}", "c".repeat(32)),
            epoch: paced_lease.holder().epoch + 1,
            expires_at: fyrr_core::clock::now() + chrono::Duration::minutes(15),
        });
        store
            .put(&ns.join("head.json"), write_contract(&stolen2).into())
            .await
            .unwrap();
        assert_eq!(
            cleanup_held(&config, &paced_lease).await.unwrap_err(),
            WriterError::LeaseLost
        );
        assert!(
            store.head(&old_path).await.is_ok(),
            "expired envelope must not be deleted after storage lease takeover"
        );
        let _ = lease.release().await;
        let _ = paced_lease.release().await;
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn read_status_page_bounds_concurrency_and_preserves_order() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let inner: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let base: PreparedEnvelope = serde_json::from_str(include_str!(
            "../../../fixtures/contracts/prepared-envelope/permissions.json"
        ))
        .unwrap();
        let mut objects = Vec::new();
        let mut expected_ids = Vec::new();
        for seq in 1..=20u64 {
            let mut env = base.clone();
            env.namespace = "ns".into();
            env.sequence = seq;
            env.envelope_id = leased_envelope_id(
                &env.namespace,
                &env.source_id,
                env.kind,
                env.sequence,
                env.rejection_generation,
                env.cursor.start.as_deref(),
                env.lease_generation,
            );
            let path = Path::from(format!("envelopes/{seq:02}-{}.json", env.envelope_id));
            let bytes = write_contract(&env);
            let size = bytes.len() as u64;
            inner.put(&path, bytes.into()).await.unwrap();
            expected_ids.push(env.envelope_id);
            objects.push(object_store::ObjectMeta {
                location: path,
                last_modified: fyrr_core::clock::now(),
                size,
                e_tag: None,
                version: None,
            });
        }
        // Append one unreadable envelope to prove PublicationInvalid stays ordered.
        let bad_path = Path::from("envelopes/99-bad.json");
        inner.put(&bad_path, "not-json".into()).await.unwrap();
        objects.push(object_store::ObjectMeta {
            location: bad_path,
            last_modified: fyrr_core::clock::now(),
            size: 8,
            e_tag: None,
            version: None,
        });

        let active = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let hooked = fyrr_storage::hooked::Hooked::new(inner.clone()).on_get({
            let active = active.clone();
            let peak = peak.clone();
            move |store, path, options| {
                let active = active.clone();
                let peak = peak.clone();
                async move {
                    let now = active.fetch_add(1, Ordering::SeqCst) + 1;
                    peak.fetch_max(now, Ordering::SeqCst);
                    // Invert completion timing so later items finish before earlier ones.
                    let delay = path
                        .filename()
                        .and_then(|name| name.split('-').next())
                        .and_then(|n| n.parse::<u64>().ok())
                        .map_or(0, |n| 25u64.saturating_sub(n));
                    tokio::time::sleep(std::time::Duration::from_millis(delay)).await;
                    let res = store.get_opts(&path, options).await;
                    active.fetch_sub(1, Ordering::SeqCst);
                    res
                }
            }
        });

        let trace = Arc::new(Mutex::new(Trace::default()));
        TRACE.with(|slot| *slot.borrow_mut() = trace.clone());
        let taken = crate::commit::Taken::default();
        let read = read_status_page(&hooked, &objects, "ns", &taken)
            .await
            .unwrap();
        assert_eq!(read.len(), objects.len());
        let got_ids: Vec<String> = read
            .iter()
            .take(expected_ids.len())
            .map(|item| match item {
                ReadStatus::Ok {
                    unresolved: Some(link),
                    ..
                } => link.id.clone(),
                _ => panic!("expected unresolved envelope"),
            })
            .collect();
        assert_eq!(got_ids, expected_ids);
        assert!(matches!(
            read.last(),
            Some(ReadStatus::Unreadable(Some(id))) if id == "99-bad"
        ));
        let peak_in_flight = peak.load(Ordering::SeqCst);
        assert!(
            peak_in_flight > 1 && peak_in_flight <= crate::io::CONCURRENCY,
            "expected bounded concurrency in 2..={}, got {peak_in_flight}",
            crate::io::CONCURRENCY
        );
        let stats = *trace.lock().unwrap();
        assert_eq!(stats.live, 0);
        assert_eq!(stats.peak, 1);

        // Byte budget: oversized listed objects run one at a time.
        let mut oversized = objects[..4].to_vec();
        for obj in &mut oversized {
            obj.size = fyrr_core::limits::MAX_ENVELOPE_BYTES;
        }
        peak.store(0, Ordering::SeqCst);
        let read_big = read_status_page(&hooked, &oversized, "ns", &taken)
            .await
            .unwrap();
        assert_eq!(read_big.len(), 4);
        assert_eq!(peak.load(Ordering::SeqCst), 1);

        // Storage error on index 0 (even when slow and later reads finish immediately)
        // never opens a second batch (> CONCURRENCY GETs) and cancels stalled later
        // futures in the same batch immediately on failure.
        let calls = Arc::new(AtomicUsize::new(0));
        let failing = fyrr_storage::hooked::Hooked::new(inner).on_get({
            let calls = calls.clone();
            move |store, path, options| {
                let calls = calls.clone();
                async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    if path.filename().is_some_and(|name| name.starts_with("01-")) {
                        tokio::time::sleep(std::time::Duration::from_millis(30)).await;
                        return Err(object_store::Error::Generic {
                            store: "test",
                            source: "boom".into(),
                        });
                    }
                    if path.filename().is_some_and(|name| name.starts_with("02-")) {
                        tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                    }
                    store.get_opts(&path, options).await
                }
            }
        });
        let started = std::time::Instant::now();
        assert_eq!(
            read_status_page(&failing, &objects, "ns", &taken)
                .await
                .err(),
            Some(WriterError::StorageUnavailable)
        );
        assert!(
            started.elapsed() < std::time::Duration::from_secs(1),
            "earliest-index error must cancel stalled later GETs instead of draining them"
        );
        assert!(
            calls.load(Ordering::SeqCst) <= crate::io::CONCURRENCY,
            "slow error on index 0 must not admit objects beyond the first batch (got {} calls)",
            calls.load(Ordering::SeqCst)
        );
    }

    #[tokio::test]
    async fn probe_old_files_bounds_concurrency_and_preserves_order() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let inner: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let paths: Vec<Path> = (0..20)
            .map(|i| Path::from(format!("dataset.lance/data/{i:02}.lance")))
            .collect();

        // 1. All missing: probes run concurrently up to CONCURRENCY, overflow triggers warning.
        let active = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let count = Arc::new(AtomicUsize::new(0));
        let hooked = fyrr_storage::hooked::Hooked::new(inner.clone()).on_get({
            let active = active.clone();
            let peak = peak.clone();
            let count = count.clone();
            move |store, path, options| {
                let active = active.clone();
                let peak = peak.clone();
                let count = count.clone();
                async move {
                    count.fetch_add(1, Ordering::SeqCst);
                    let now = active.fetch_add(1, Ordering::SeqCst) + 1;
                    peak.fetch_max(now, Ordering::SeqCst);
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                    let res = store.get_opts(&path, options).await;
                    active.fetch_sub(1, Ordering::SeqCst);
                    res
                }
            }
        });
        assert_eq!(
            probe_old_files(&hooked, &paths, false).await.unwrap(),
            (20, false)
        );
        assert_eq!(count.load(Ordering::SeqCst), 20);
        let peak_in_flight = peak.load(Ordering::SeqCst);
        assert!(
            peak_in_flight > 1 && peak_in_flight <= crate::io::CONCURRENCY,
            "expected bounded concurrency in 2..={}, got {peak_in_flight}",
            crate::io::CONCURRENCY
        );
        assert_eq!(
            probe_old_files(&hooked, &paths, true).await.unwrap(),
            (20, true)
        );

        // 2. First file exists: issues only 1 HEAD (no extra requests over main).
        inner.put(&paths[0], "present".into()).await.unwrap();
        count.store(0, Ordering::SeqCst);
        assert_eq!(
            probe_old_files(&hooked, &paths, false).await.unwrap(),
            (1, true)
        );
        assert_eq!(count.load(Ordering::SeqCst), 1);
        inner.delete(&paths[0]).await.unwrap();

        // 3. Deterministic order: earlier StorageUnavailable beats later Ok(true)
        //    even when the later probe finishes first.
        inner.put(&paths[4], "present".into()).await.unwrap();
        let err_before_hit = fyrr_storage::hooked::Hooked::new(inner.clone()).on_get(
            |store, path, options| async move {
                if path.as_ref().ends_with("03.lance") {
                    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                    return Err(object_store::Error::Generic {
                        store: "test",
                        source: "transient".into(),
                    });
                }
                store.get_opts(&path, options).await
            },
        );
        assert_eq!(
            probe_old_files(&err_before_hit, &paths[..8], false)
                .await
                .unwrap_err(),
            WriterError::StorageUnavailable
        );

        // 4. Deterministic order: earlier Ok(true) beats later StorageUnavailable
        //    even when the later error finishes first.
        let hit_before_err =
            fyrr_storage::hooked::Hooked::new(inner).on_get(|store, path, options| async move {
                if path.as_ref().ends_with("04.lance") {
                    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                }
                if path.as_ref().ends_with("05.lance") {
                    return Err(object_store::Error::Generic {
                        store: "test",
                        source: "transient".into(),
                    });
                }
                store.get_opts(&path, options).await
            });
        assert_eq!(
            probe_old_files(&hit_before_err, &paths[..8], false)
                .await
                .unwrap(),
            (5, true)
        );
    }
}
