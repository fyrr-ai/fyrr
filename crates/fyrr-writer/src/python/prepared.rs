//! Source preparation under the cursor lease.
use super::driver::{ErrMap, Request, RowPolicy, drive_provider};
use super::host::Host;
use super::*;
use crate::batch::KindStats;
use crate::embedding::WriterEmbedding;
use arrow_array::RecordBatch;
use callbacks::RevisionCallbacks;
use futures::StreamExt;
use fyrr_core::connector::{BatchBody, ConnectorBatch, CursorState, DocumentChange};
use fyrr_core::envelope::{
    BaseHead, DocumentIntent, EnvelopeDocument, EnvelopePayload, PreparedEnvelope,
};
use fyrr_core::publication::ServingHead;
use object_store::{ObjectStore, path::Path};
use revisions::{
    PendingRevisions, RevisionStream, RevisionView, lookup_revisions, revision_views, source_counts,
};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

mod callbacks;
mod content;
mod revisions;
mod state;
pub(super) use state::CommandCache;
pub(crate) use state::served_identity;

struct Preparation<'a> {
    config: &'a fyrr_core::config::Config,
    source: &'a fyrr_core::config::SourceConfig,
    kind: SyncKind,
    rt: &'a std::sync::Arc<tokio::runtime::Runtime>,
    lease: &'a std::sync::Arc<crate::sync_lease::CursorLease>,
    credentials: &'a Credentials,
}

/// What a kind's prologue decides before any lease: that it is not due, with
/// its report, or the namespace's configuration and the source to prepare it
/// under.
pub(super) enum Gate {
    NotDue(serde_json::Value, chrono::DateTime<chrono::Utc>),
    Go(Box<(fyrr_core::config::Config, fyrr_core::config::SourceConfig)>),
}

/// The prologue of `kind`: the head, the namespace's settings, the errors that
/// refuse the kind, and, when `due`, whether its schedule makes it not due.
pub(super) fn gate(
    loaded: &fyrr_core::config::LoadedConfig,
    source_id: &str,
    kind: fyrr_core::connector::SyncKind,
    due: bool,
    cache: &mut CommandCache,
    rt: &Arc<tokio::runtime::Runtime>,
) -> Result<Gate> {
    // One head and its policy give the namespace's own settings, not this
    // file's, which define what is prepared, a retirement and the read-only
    // switch.
    let head = rt.block_on(fyrr_reader::storage::optional_head(&loaded.config))?;
    let policy = match &head {
        Some(head) => {
            let (store, root) = fyrr_reader::storage::namespace_store(&loaded.config)?;
            Some(rt.block_on(fyrr_reader::storage::artifact::<
                fyrr_core::publication::PolicyArtifact,
            >(
                &loaded.config,
                store.as_ref(),
                &root,
                &head.incarnation,
                &head.policy,
            ))?)
        }
        None => None,
    };
    let config = match &policy {
        Some(policy) => loaded
            .config
            .with_settings(&policy.settings)
            .ok_or(WriterError::ConfigurationInvalid)?,
        None => loaded.config.clone(),
    };
    if config.namespace.settings.write_api.is_some() {
        return Err(WriterError::ApiNamespaceHasSources);
    }
    let source = config
        .sources
        .iter()
        .find(|s| s.id == source_id)
        .ok_or(WriterError::SourceInvalid)?
        .clone();
    // A retired source takes no cursor lease and prepares nothing;
    // the committer rejects what a worker that raced the retirement wrote.
    if policy
        .as_ref()
        .is_some_and(|policy| policy.retired_sources.contains_key(&source.id))
    {
        return Err(WriterError::SourceRetired);
    }
    // A frozen namespace takes no content or listing: nothing is fetched or
    // embedded for it. Permissions and members pass. Each envelope is checked
    // again under the cursor lease, as it is written.
    if !kind.is_authorization() {
        match &policy {
            None => return Err(WriterError::NamespaceUnavailable),
            Some(policy) if policy.read_only => return Err(WriterError::NamespaceReadOnly),
            Some(_) => {}
        }
    }
    // A kind that is not due takes no lease and lists no envelopes: the head
    // and its cursor, which are read, show it. The lease decides the rest.
    if due && let Some(next) = state::idle_until(&config, &source, kind, rt, cache)? {
        return Ok(Gate::NotDue(
            scheduled(default_report(ReportDefaults::NotDue(kind)), Some(next)),
            next,
        ));
    }
    Ok(Gate::Go(Box::new((config, source))))
}

/// The reports of the kinds this worker would run, when none of them can be
/// due before the worker's time is up: each is not due until at least
/// `timeout` from its gate, or fails as it would fail at its own turn. None
/// when one may be due by then, when the kinds the provider offers are not
/// known (`offered` empty), or without a `timeout`: the kinds then run as they
/// would without this pass, each gated again at its own turn.
///
/// The kinds are those of `prepared_sync` after the provider's discovery: what
/// `offered` lists and the configuration allows, in the provider's order,
/// narrowed to `requested`. Without this pass each kind's gate runs after the
/// host started and the kinds before it were gated, and all of it before the
/// supervisor kills the worker, which it does `timeout` after it started it:
/// no gate of such a run reads the clock later than this pass plus `timeout`.
#[allow(clippy::too_many_arguments)]
pub(super) fn idle(
    loaded: &fyrr_core::config::LoadedConfig,
    source: &fyrr_core::config::SourceConfig,
    requested: &[SyncKind],
    offered: &[SyncKind],
    timeout: Option<std::time::Duration>,
    cache: &mut CommandCache,
    rt: &Arc<tokio::runtime::Runtime>,
) -> Option<Vec<serde_json::Value>> {
    let margin = chrono::TimeDelta::from_std(timeout?).ok()?;
    let kinds = offered
        .iter()
        .copied()
        .filter(|kind| crate::providers::configured(source, *kind))
        .collect();
    let kinds = crate::providers::select_kinds(kinds, requested).0;
    if kinds.is_empty() {
        return None;
    }
    let mut reports = Vec::new();
    for kind in kinds {
        match gate(loaded, &source.id, kind, true, cache, rt) {
            Ok(Gate::NotDue(report, next)) if next >= fyrr_core::clock::now() + margin => {
                reports.push(report);
            }
            Ok(_) => return None,
            // As `prepared_sync` reports a kind that fails at its turn.
            Err(error) => reports.push(serde_json::json!({"kind":kind,"error":error})),
        }
    }
    Some(reports)
}

#[allow(clippy::print_stdout, clippy::too_many_arguments)]
pub(super) fn prepared_kind(
    loaded: &fyrr_core::config::LoadedConfig,
    source_id: &str,
    kind: fyrr_core::connector::SyncKind,
    full: bool,
    due: bool,
    permission_stream: bool,
    cache: &mut CommandCache,
    credentials: &Credentials,
    rt: &Arc<tokio::runtime::Runtime>,
) -> Result<serde_json::Value> {
    let (config, source) = match gate(loaded, source_id, kind, due, cache, rt)? {
        Gate::NotDue(report, _) => return Ok(report),
        Gate::Go(go) => *go,
    };
    let mut embedding = None;
    let mut next_due = None;
    let result = crate::sync_lease::CursorLease::with(rt, &config, &source.id, kind, |lease| {
        let preparation = Preparation {
            config: &config,
            source: &source,
            kind,
            rt,
            lease,
            credentials,
        };
        let head = rt
            .block_on(fyrr_reader::storage::optional_head(&config))?
            .ok_or(WriterError::NamespaceUnavailable)?;
        let mut pending = preparation.scan(cache, &head)?;
        let dataset = if head.content.is_some() {
            Some(Arc::new(
                // A session of its own: what it caches lives only as long as this kind.
                rt.block_on(fyrr_reader::storage::pinned_with(&config, &head, None))?,
            ))
        } else {
            None
        };
        if kind == SyncKind::Content
            && let Some(content) = &head.content
        {
            let (store, root) = fyrr_reader::storage::namespace_store(&config)?;
            let manifest = rt.block_on(fyrr_reader::storage::read_manifest(
                store.as_ref(),
                &root,
                &content.manifest,
            ))?;
            if manifest.chunk_profile != crate::prepare::chunk_identity() {
                return Err(WriterError::ChunkProfileMismatch);
            }
        }
        let base = head.content.as_ref().map(|p| BaseHead {
            content_publication_id: p.publication_id.clone(),
            content_sequence: p.sequence,
            lance_version: p.lance_version,
        });
        let (mut state, skip_not_due, replaces_rejection) =
            preparation.cursor_state(&pending, due)?;
        if skip_not_due {
            next_due = state::next_due(&source, kind, &state);
            return Ok(default_report(ReportDefaults::NotDue(kind)));
        }
        preparation.backpressure(&pending, full)?;
        if full {
            state.cursor = None;
        }
        // Jira's visibility freshness barrier compares with the served content,
        // never a replacement that is merely staged. Content and reconcile keep
        // the effective pending view; other providers retain their existing view.
        let published_jira_acl =
            source.provider == "jira" && matches!(kind, SyncKind::Permissions | SyncKind::Members);
        let revision_paths = Arc::new(if published_jira_acl {
            Vec::new()
        } else {
            std::mem::take(&mut pending.content_paths)
        });
        let revisions = Arc::new(PendingRevisions::new(
            revision_paths,
            source.id.clone(),
            pending.store.clone(),
            pending.bodies.clone(),
            pending.listed.clone(),
            config.clone(),
        ));
        let revision_batches = preparation.revision_stream(&dataset, &revisions)?;
        let callback_failure = Arc::new(Mutex::new(None));
        let stats = preparation.read(
            &mut state,
            &base,
            &pending,
            RevisionView {
                dataset: &dataset,
                pending: revisions,
                revisions: revision_batches,
                failure: &callback_failure,
            },
            &mut embedding,
            permission_stream,
            replaces_rejection,
        )?;
        // A completed read, even one that found nothing, moves the schedule and
        // is the record of the source's last read.
        state.updated_at = fyrr_core::clock::now();
        rt.block_on(lease.write(state.clone()))?;
        next_due = state::next_due(&source, kind, &state);
        let Some(cache) = &embedding else {
            return Ok(default_report(ReportDefaults::Kind { kind, stats }));
        };
        Ok(serde_json::json!({
            "kind": kind,
            "stats": stats,
            "cache_hits": cache.hits,
            "cache_misses": cache.misses,
            "paid_calls": cache.stats.embedding_calls,
            "provider_calls": cache.stats.calls,
            "reserved_microusd": cache.stats.reserved_microusd
        }))
    });
    let result = match result {
        Ok(value) => Ok(scheduled(value, next_due)),
        Err(crate::sync_lease::ScopeError::Operation(code)) => Err(code),
        Err(crate::sync_lease::ScopeError::Lease(code)) => return Err(code),
    };
    match (result, embedding) {
        (Err(code), Some(cache)) => Ok(serde_json::json!({"kind":kind,"error":code,
            "paid_calls":cache.stats.embedding_calls,"provider_calls":cache.stats.calls,
            "reserved_microusd":cache.stats.reserved_microusd})),
        (result, _) => result,
    }
}

/// The worker's report with when the schedule makes the kind due again.
fn scheduled(
    mut report: serde_json::Value,
    next_due: Option<chrono::DateTime<chrono::Utc>>,
) -> serde_json::Value {
    if let Some(next_due) = next_due {
        report["next_due"] = serde_json::json!(next_due);
    }
    report
}

impl Preparation<'_> {
    #[allow(clippy::too_many_arguments)]
    fn read(
        &self,
        state: &mut CursorState,
        base: &Option<BaseHead>,
        pending: &state::Pending,
        view: RevisionView<'_>,
        embedding: &mut Option<WriterEmbedding>,
        permission_stream: bool,
        replaces_rejection: bool,
    ) -> Result<KindStats> {
        let dataset = view.dataset;
        let mut content = if self.kind == SyncKind::Content {
            let cache = embedding.insert(
                self.rt
                    .block_on(WriterEmbedding::open(self.config, &self.source.id))?,
            );
            self.rt.block_on(cache.start())?;
            Some((cache, self.row_budget(dataset, &view.pending)?))
        } else {
            None
        };
        let (policy, errors) = if content.is_some() {
            (RowPolicy::Required, ErrMap::CONTENT)
        } else {
            (RowPolicy::Forbidden, ErrMap::NON_CONTENT)
        };
        let revisions = view.pending.clone();
        let callback_failure = view.failure;
        let outcome = (|| -> Result<KindStats> {
            let mut host =
                Host::start(self.credentials).map_err(|_| WriterError::ProviderFailure)?;
            let mut callbacks = RevisionCallbacks::new(self.rt, view);
            let limits = crate::batch::Limits::for_source(self.config, self.source);
            let source_json = crate::sync::source_json(self.source, limits);
            // shortcut: a members snapshot is held whole until the provider read
            // ends, as the commit holds it whole too.
            let mut held: Vec<ConnectorBatch> = Vec::new();
            // A permission read is held the same way: its roots are put as
            // parts, and the envelope that ends the read confirms them all.
            let mut permissions = crate::prepare::HeldPermissions::new(limits);
            // A read that repeats the published rights writes nothing: only when
            // nothing of the source waits to be published, so the published
            // rows are what the committer applies the read to, and not when the
            // read replaces a rejection, which it must end.
            let mut repeats = match dataset {
                Some(dataset)
                    if self.kind == SyncKind::Permissions
                        && !replaces_rejection
                        && !pending.source_pending =>
                {
                    Some(self.rt.block_on(crate::prepare::PermissionRepeats::new(
                        self.config,
                        &self.source.id,
                        dataset.clone(),
                    ))?)
                }
                _ => None,
            };
            let mut checker =
                BatchChecker::new(&self.source.id, self.kind, limits, state.cursor.clone());
            let cursor = state.cursor.clone();
            let request = Request {
                source_json: &source_json,
                kind: self.kind,
                cursor: cursor.as_deref(),
            };
            drive_provider(
                &mut host,
                &request,
                Some(&mut callbacks),
                &mut checker,
                policy,
                errors,
                |mut batch, stats| {
                    if let Some((cache, budget)) = &mut content {
                        // The checker made the changes of the rows; the batch goes on
                        // without them, as its header was.
                        let BatchBody::DocumentChanges { changes } = &mut batch.body else {
                            return Err(WriterError::BatchInvalid);
                        };
                        let changes = std::mem::take(changes);
                        self.prepare_batch(
                            &batch,
                            changes,
                            stats,
                            state,
                            base,
                            dataset,
                            &revisions,
                            cache,
                            permission_stream,
                            budget,
                        )
                    } else if self.kind == SyncKind::Members {
                        // The whole snapshot is held until the read completes: an
                        // unchanged one writes nothing.
                        held.push(batch);
                        Ok(())
                    } else if self.kind == SyncKind::Permissions {
                        let mut batch = batch;
                        if let Some(repeats) = &mut repeats {
                            self.rt.block_on(repeats.retain_changes(
                                self.config,
                                &self.source.id,
                                &mut batch,
                            ))?;
                        }
                        permissions.push(self.config, &self.source.id, batch, state, base)?;
                        self.rt.block_on(crate::prepare::permission_parts(
                            self.config,
                            &self.source.id,
                            &mut permissions,
                            state,
                            self.lease,
                            base,
                        ))
                    } else {
                        self.rt.block_on(crate::prepare::non_content(
                            self.config,
                            &self.source.id,
                            &batch,
                            state,
                            self.lease,
                            base.clone(),
                            false,
                        ))
                    }
                },
            )?;
            // A caught callback failure still forbids a complete read.
            if let Some(code) = *callback_failure
                .lock()
                .map_err(|_| WriterError::RevisionViewInvalid)?
            {
                return Err(code);
            }
            // A read that replaces one that may hold a removal is a whole snapshot too.
            if self.kind == SyncKind::Members
                && (checker.stats.batches > 0 || replaces_rejection)
                && !checker.stats.members_complete
            {
                return Err(WriterError::MembershipSnapshotIncomplete);
            }
            if self.kind == SyncKind::Permissions {
                self.rt.block_on(crate::prepare::permission_end(
                    self.config,
                    &self.source.id,
                    &mut permissions,
                    state,
                    self.lease,
                    base.clone(),
                    replaces_rejection,
                ))?;
            }
            // A members read ends with a complete-read envelope only when it
            // replaces a rejected generation: it alone consumes the rejection
            // markers. Any other members read writes nothing beyond its parts.
            if !held.is_empty() {
                // Only a whole snapshot, parts 0 to last, can be compared.
                let parts: Vec<_> = held
                    .iter()
                    .filter_map(|batch| match &batch.body {
                        fyrr_core::connector::BatchBody::PrincipalSnapshot(part) => Some(part),
                        _ => None,
                    })
                    .collect();
                let whole = parts.len() == held.len()
                    && parts.iter().enumerate().all(|(i, part)| {
                        usize::try_from(part.part).is_ok_and(|n| n == i)
                            && part.snapshot_id == parts[0].snapshot_id
                            && part.last == (i + 1 == parts.len())
                    });
                let unchanged = !replaces_rejection
                    && whole
                    && !pending.confirmed_waits
                    && self
                        .rt
                        .block_on(crate::membership::published_members_equal(
                            self.config,
                            &self.source.id,
                            &held,
                        ))?;
                if unchanged {
                    if let Some(last) = held.last() {
                        state.cursor = Some(last.cursor.end.clone());
                    }
                } else {
                    for batch in &held {
                        self.rt.block_on(crate::prepare::non_content(
                            self.config,
                            &self.source.id,
                            batch,
                            state,
                            self.lease,
                            base.clone(),
                            false,
                        ))?;
                    }
                }
            }
            if replaces_rejection && self.kind == SyncKind::Members {
                let batch = ConnectorBatch {
                    schema_version: fyrr_core::connector::CONNECTOR_CONTRACT_VERSION,
                    source_id: self.source.id.clone(),
                    kind: self.kind,
                    cursor: fyrr_core::connector::CursorStep {
                        start: state.cursor.clone(),
                        end: state.cursor.clone().unwrap_or_else(|| "complete".into()),
                    },
                    body: fyrr_core::connector::BatchBody::PrincipalSnapshot(
                        fyrr_core::connector::PrincipalSnapshotPart {
                            snapshot_id: format!("complete-{}", state.sequence),
                            part: 0,
                            last: false,
                            users: Vec::new(),
                            groups: Vec::new(),
                        },
                    ),
                };
                self.rt.block_on(crate::prepare::non_content(
                    self.config,
                    &self.source.id,
                    &batch,
                    state,
                    self.lease,
                    base.clone(),
                    true,
                ))?;
            }
            Ok(checker.stats)
        })();
        if let Some(code) = *callback_failure
            .lock()
            .map_err(|_| WriterError::RevisionViewInvalid)?
        {
            return Err(code);
        }
        outcome
    }
}
