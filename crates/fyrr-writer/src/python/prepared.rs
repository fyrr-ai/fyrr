//! Source preparation under the cursor lease.
use super::driver::{ErrMap, Request, RowPolicy, drive_provider};
use super::host::{Host, provider_failure};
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
    PendingRevisions, RevisionStream, RevisionView, lookup_revisions, revision_views_and_counts,
    source_counts,
};
use std::collections::BTreeMap;
use std::sync::Arc;

mod callbacks;
mod content;
mod pre_index;
mod revisions;
mod state;
pub(super) use state::CommandCache;
pub(crate) use state::served_identity;

struct Preparation<'a> {
    config: &'a fyrr_core::config::Config,
    source: &'a fyrr_core::config::SourceConfig,
    kind: SyncKind,
    lease: &'a std::sync::Arc<crate::sync_lease::CursorLease>,
    credentials: &'a Credentials,
    /// Whether the provider may state a revision order (`ProviderInfo::revision_orders`).
    revision_orders: bool,
}

/// One kind of a source's read: whether it starts over, whether it runs only
/// when due, whether permissions travel with content, and whether the
/// provider may state a revision order.
#[derive(Clone, Copy)]
pub(super) struct KindRun {
    pub(super) started: tokio::time::Instant,
    pub(super) kind: SyncKind,
    pub(super) full: bool,
    pub(super) due: bool,
    pub(super) permission_stream: bool,
    /// Whether the provider may state a revision order (`ProviderInfo::revision_orders`).
    pub(super) revision_orders: bool,
}

#[allow(clippy::print_stdout)]
pub(super) async fn prepared_kind(
    loaded: &fyrr_core::config::LoadedConfig,
    source_id: &str,
    run: KindRun,
    cache: &mut CommandCache,
    spare: &mut Option<Host>,
    credentials: &Credentials,
) -> Result<KindOutcome> {
    let KindRun { kind, due, .. } = run;
    let (config, source) = kind_config(loaded, source_id, kind).await?;
    // A kind that is not due takes no lease and lists no envelopes: the head
    // and its cursor, which are read, show it. The lease decides the rest.
    if due && let Some(skipped) = state::idle_until(&config, &source, kind, cache).await? {
        return Ok(skipped);
    }
    let mut embedding = None;
    let result = crate::sync_lease::CursorLease::with(&config, &source.id, kind, |lease| {
        let (config, source, cache, embedding, spare) =
            (&config, &source, &mut *cache, &mut embedding, &mut *spare);
        async move {
            let preparation = Preparation {
                config,
                source,
                kind,
                lease: &lease,
                credentials,
                revision_orders: run.revision_orders,
            };
            preparation.prepare(cache, run, embedding, spare).await
        }
    })
    .await;
    let result = match result {
        Ok(outcome) => Ok(outcome),
        Err(crate::sync_lease::ScopeError::Operation(code)) => Err(code),
        Err(crate::sync_lease::ScopeError::Lease(code)) => return Err(code),
    };
    match (result, embedding) {
        (Err(code), Some(cache)) => Ok(KindOutcome {
            paid_calls: cache.stats.embedding_calls,
            provider_calls: cache.stats.calls,
            reserved_microusd: cache.stats.reserved_microusd,
            ..KindOutcome::failed(kind, code)
        }),
        (result, _) => result,
    }
}

/// The namespace's own settings and the source, from one head and its policy,
/// once the source is not retired and the namespace takes the kind.
async fn kind_config(
    loaded: &fyrr_core::config::LoadedConfig,
    source_id: &str,
    kind: SyncKind,
) -> Result<(fyrr_core::config::Config, fyrr_core::config::SourceConfig)> {
    // One head and its policy give the namespace's own settings, not this
    // file's, which define what is prepared, a retirement and the read-only
    // switch.
    let head = fyrr_storage::optional_head(&loaded.config).await?;
    let policy = match &head {
        Some(head) => Some(crate::io::policy(&loaded.config, head).await?),
        None => None,
    };
    let config = match &policy {
        Some(policy) => loaded
            .config
            .with_settings(&policy.settings)
            .ok_or(WriterError::ConfigurationInvalid)?,
        None => loaded.config.clone(),
    };
    if !config.namespace.settings.has_connector_columns() {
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
    Ok((config, source))
}

impl Preparation<'_> {
    /// The read of the kind under its cursor lease: what waits is scanned, the
    /// provider read and its envelopes written, and the cursor moved. Sets
    /// `embedding` once a content read opened its cache.
    async fn prepare(
        &self,
        cache: &mut CommandCache,
        run: KindRun,
        embedding: &mut Option<WriterEmbedding>,
        spare: &mut Option<Host>,
    ) -> Result<KindOutcome> {
        let KindRun {
            kind,
            full,
            due,
            permission_stream,
            ..
        } = run;
        let (preparation, config, source, lease) = (self, self.config, self.source, self.lease);
        let head = fyrr_storage::optional_head(config)
            .await?
            .ok_or(WriterError::NamespaceUnavailable)?;
        // Never stage grants hashed with a key that the committer would refuse.
        if source.permissions == fyrr_core::config::PermissionsMode::Sync {
            crate::io::check_hashing_key(config, head.hashing_key_mac.as_deref())?;
        }
        let mut pending = preparation.scan(cache, &head).await?;
        let dataset = if head.content.is_some() {
            Some(Arc::new(
                // A session of its own: what it caches lives only as long as this kind.
                fyrr_storage::pinned_with(config, &head, None).await?,
            ))
        } else {
            None
        };
        if kind == SyncKind::Content
            && let Some(content) = &head.content
        {
            let (store, root) = fyrr_storage::namespace_store(config)?;
            let manifest =
                fyrr_storage::read_manifest(store.as_ref(), &root, &content.manifest).await?;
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
            preparation.cursor_state(&pending, due).await?;
        if skip_not_due {
            return Ok(not_due(kind, &state, state::next_due(source, kind, &state)));
        }
        preparation.backpressure(&pending, full)?;
        let fingerprint = source.pre_index.as_ref().map(|step| step.fingerprint());
        let transition = kind == SyncKind::Content
            && state
                .pre_index_in_progress
                .as_ref()
                .or(state.pre_index.as_ref())
                != fingerprint.as_ref();
        let refresh =
            kind == SyncKind::Content && fingerprint.is_some() && state.pre_index != fingerprint;
        // A retry still needs the refresh revision view, but replaying the
        // beginning of an incremental log could replace newer revisions.
        let full =
            full || (refresh && (transition || state.cursor.is_none() || file_access(source)));
        // A killed worker may have announced a binding without confirming it.
        // Our new lease fences it, so restore its last confirmed position.
        if source.provider == "linear"
            && let Some((old, _)) = state
                .cursor
                .as_deref()
                .and_then(|c| c.split_once("|linear:"))
        {
            state.cursor = (!old.is_empty()).then(|| old.to_owned());
            lease.write(state.clone()).await?;
        }
        // A full file walk starts at the beginning even with a cursor. Carry
        // earlier retries until the walk reaches their files.
        if full && !(kind == SyncKind::Content && file_access(source)) {
            state.cursor = None;
        }
        if transition {
            // Persist the reset and its policy together before the first page.
            // Removing the step must invalidate the old completion too, while
            // keeping the source position for ordinary incremental reads.
            state.schema_version = fyrr_core::connector::CURSOR_CONTRACT_VERSION;
            state.pre_index = None;
            state.pre_index_in_progress = fingerprint.clone();
            lease.write(state.clone()).await?;
        }
        // The first permissions read of a source that was `fixed` ends the reader list
        // published for it: like one that replaces a rejection, it leaves nothing out, reads
        // from the start and ends with an envelope.
        let group_permissions = kind == SyncKind::Permissions && gitlab_group(source);
        let mut literals = BTreeMap::new();
        let listed = if kind == SyncKind::Permissions {
            let policy = crate::io::policy(config, &head).await?;
            let listed = crate::commit::listed(config, &policy, &source.id);
            if group_permissions && (pending.confirmed_waits || replaces_rejection) {
                literals = fixed_tokens(
                    config,
                    &source.id,
                    policy.fixed_grants.get(&source.id).map(Vec::as_slice),
                )?;
            }
            listed
        } else {
            false
        };
        if listed {
            state.cursor = None;
        }
        // On a namespace behind a recovery gate, a permissions read learns
        // from the identity, read once, whether the gate waits for it: then
        // it reads from the start, compares its grants with none and ends
        // with an envelope, whatever it repeats. Otherwise it compares them
        // with the identity's.
        let recovering = if kind == SyncKind::Permissions && head.recovering {
            let (store, root) = fyrr_storage::namespace_store(config)?;
            let identity = crate::io::identity_in(config, store.as_ref(), &root, &head).await?;
            let awaited =
                crate::membership::awaited(&identity, &format!("{}:permissions", source.id));
            let grants = if awaited {
                Default::default()
            } else {
                crate::membership::container_grants_of(store.as_ref(), &root, &identity, &source.id)
                    .await?
            };
            if awaited {
                state.cursor = None;
            }
            Some(Recovering { awaited, grants })
        } else {
            None
        };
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
        let staged = group_permissions && pending.confirmed_waits && !replaces_rejection;
        let verified = (group_permissions
            && (staged || !listed)
            && !recovering.as_ref().is_some_and(|r| r.awaited))
        .then(|| crate::scratch::index::Index::command(config).map(Arc::new))
        .transpose()?;
        let revision_batches = preparation
            .revision_stream(
                &dataset,
                &revisions,
                verified.clone(),
                staged && (listed || pending.replacing(&source.id)),
            )
            .await?;
        let context = ReadContext {
            head: &head,
            fixed: listed.then_some(&literals),
            literals: &literals,
            staged,
            verified: verified.as_deref(),
            started: run.started,
            refresh,
            full,
            base: &base,
            pending: &pending,
            permission_stream,
            replaces_rejection: replaces_rejection
                || listed
                || (group_permissions && pending.replacing(&source.id)),
            recovering: recovering.as_ref(),
            recovering_listing: head.recovering
                && kind == SyncKind::Reconcile
                && gitlab_group(source)
                && source.permissions == fyrr_core::config::PermissionsMode::Sync,
        };
        if group_permissions
            && context.whole_permissions()
            && pending.confirmed_waits
            && !replaces_rejection
        {
            preparation
                .begin_whole_read(&head, &mut state, context, dataset.as_deref())
                .await?;
        }
        let stats = preparation
            .read(
                &mut state,
                context,
                RevisionView {
                    dataset: &dataset,
                    pending: revisions,
                    revisions: revision_batches,
                },
                embedding,
                spare,
            )
            .await?;
        // A completed read, even one that found nothing, moves the schedule and
        // is the record of the source's last read.
        state.updated_at = fyrr_core::clock::now();
        state.unread_parts.clone_from(&stats.unread_parts);
        if kind == SyncKind::Content {
            state.without_text = stats.without_text;
            state.too_large = stats.too_large;
            state.unsupported_type = stats.unsupported_type;
            state.pre_index = fingerprint;
            state.pre_index_in_progress = None;
            if state.pre_index.is_none() {
                state.schema_version = fyrr_core::SchemaVersion::new(2, 0);
            }
        }
        if kind == SyncKind::Reconcile && stats.listing_complete {
            state.last_complete_listing = Some(state.updated_at);
        }
        lease.write(state.clone()).await?;
        let next_due = state::next_due(source, kind, &state);
        let Some(cache) = &*embedding else {
            return Ok(KindOutcome {
                last_read_at: (kind != SyncKind::Reconcile || stats.listing_complete)
                    .then_some(state.updated_at),
                next_due,
                ..KindOutcome::read(kind, stats)
            });
        };
        Ok(KindOutcome {
            last_read_at: Some(state.updated_at),
            cache_hits: Some(cache.hits),
            cache_misses: Some(cache.misses),
            paid_calls: cache.stats.embedding_calls,
            provider_calls: cache.stats.calls,
            reserved_microusd: cache.stats.reserved_microusd,
            next_due,
            ..KindOutcome::read(kind, stats)
        })
    }
}

// Partial listings also advance the schedule.
fn last_read_at(state: &CursorState) -> Option<chrono::DateTime<chrono::Utc>> {
    if state.kind == SyncKind::Reconcile {
        state.last_complete_listing
    } else {
        Some(state.updated_at)
    }
}

/// A kind that is not due, and when the schedule makes it due again.
fn not_due(
    kind: SyncKind,
    state: &CursorState,
    next_due: Option<chrono::DateTime<chrono::Utc>>,
) -> KindOutcome {
    KindOutcome {
        skipped: Some(crate::sync::Skipped::IntervalNotDue),
        last_read_at: last_read_at(state),
        next_due,
        ..KindOutcome::read(kind, KindStats::default())
    }
}

/// What a read of one kind writes against: the head it is based on, what of
/// the source waits to be published, whether permissions travel with content,
/// whether the read replaces a rejected generation (or the reader list published
/// while the source was `fixed`), and what a permissions read learned of a
/// recovery gate.
#[derive(Clone, Copy)]
struct ReadContext<'a> {
    head: &'a ServingHead,
    fixed: Option<&'a BTreeMap<String, String>>,
    literals: &'a BTreeMap<String, String>,
    staged: bool,
    verified: Option<&'a crate::scratch::index::Index>,
    started: tokio::time::Instant,
    refresh: bool,
    full: bool,
    base: &'a Option<BaseHead>,
    pending: &'a state::Pending,
    permission_stream: bool,
    replaces_rejection: bool,
    recovering: Option<&'a Recovering>,
    recovering_listing: bool,
}

impl ReadContext<'_> {
    fn whole_permissions(self) -> bool {
        self.replaces_rejection || self.recovering.is_some_and(|r| r.awaited)
    }
}

/// A permissions read of a namespace behind a recovery gate: whether the gate
/// waits for it, and the published container grants it compares with.
struct Recovering {
    awaited: bool,
    grants: std::collections::BTreeMap<String, fyrr_core::connector::ContainerGrant>,
}

/// Match literal operator grants in the two token domains without
/// extending a fixed list to linked source accounts.
fn fixed_tokens(
    config: &fyrr_core::config::Config,
    source: &str,
    fixed: Option<&[String]>,
) -> Result<BTreeMap<String, String>> {
    let hasher = fyrr_storage::Hasher::new(config);
    let scoped = crate::apply::SourceTokens::new(config, &hasher, source);
    let mut tokens = BTreeMap::new();
    for token in config
        .identity
        .stdio_readers
        .iter()
        .chain(config.identity.api_keys.iter().flat_map(|k| &k.readers))
    {
        let literal = hasher.principal("tok", token)?;
        if fixed.is_none_or(|readers| readers.contains(&literal)) {
            tokens.insert(scoped.token(token)?, literal.clone());
            tokens.insert(literal.clone(), literal);
        }
    }
    Ok(tokens)
}

fn gitlab_group(source: &fyrr_core::config::SourceConfig) -> bool {
    source.provider == "gitlab" && crate::batch::group_listing(source)
}

fn linear_bindings(cursor: &str) -> impl Iterator<Item = (&str, &str)> {
    cursor
        .strip_prefix("linear:")
        .into_iter()
        .flat_map(|list| list.split(','))
        .filter_map(|entry| entry.split_once(':'))
}

/// Delegated file scans can leave retries under a published stamp.
fn file_access(source: &fyrr_core::config::SourceConfig) -> bool {
    source.permissions == fyrr_core::config::PermissionsMode::Sync
        && matches!(
            source.provider.as_str(),
            "nextcloud"
                | "s3"
                | "gcs"
                | "azure-blob"
                | "smb"
                | "dropbox"
                | "onedrive"
                | "sharepoint"
        )
        && (source.provider != "sharepoint" || source.scope.get("library").is_some())
        && source
            .settings
            .get("profiles")
            .and_then(|v| v.as_array())
            .is_some_and(|p| !p.is_empty())
}

impl Preparation<'_> {
    fn file_access(&self) -> bool {
        self.kind.is_authorization() && file_access(self.source)
    }

    /// Only a new Linear key needs the other kinds' bindings. A team may
    /// have no issues, so even the entire revision view cannot supply them.
    async fn linear_cursors(&self, cursor: Option<&str>, full: bool) -> Result<Vec<String>> {
        let mut saved = Vec::new();
        // Without reader profiles there is nothing to resolve. A revocation
        // still needs to retain this kind's binding, even on a cursor reset.
        if self.kind.is_authorization()
            && self
                .source
                .settings
                .get("profiles")
                .and_then(|v| v.as_array())
                .is_none_or(Vec::is_empty)
        {
            saved.extend(self.lease.state().await?.cursor);
            return Ok(saved);
        }
        let Some(teams) = self.source.scope.get("team_ids").and_then(|v| v.as_array()) else {
            return Ok(saved);
        };
        // Validated scope entries are dashed UUIDs or uppercase keys.
        let missing = teams.iter().filter_map(|v| v.as_str()).any(|team| {
            !team.contains('-')
                && !cursor
                    .is_some_and(|c| c.contains(&fyrr_core::limits::digest(team.as_bytes())[7..]))
        });
        if !full && missing {
            (saved, _) = self.linear_peers().await?;
        }
        Ok(saved)
    }

    /// The confirmed cursors and proposals are separate. A proposal alone
    /// must never become evidence of team identity for a provider read.
    async fn linear_peers(&self) -> Result<(Vec<String>, Vec<String>)> {
        let mut saved = Vec::new();
        let mut proposals = Vec::new();
        for kind in SyncKind::ALL {
            if kind != self.kind
                && let Some(other) =
                    crate::sync_lease::CursorLease::peek(self.config, &self.source.id, kind).await?
                && let Some(mut cursor) = other.cursor
            {
                if let Some(at) = cursor.find("|linear:") {
                    proposals.push(cursor.split_off(at + 1));
                    cursor.truncate(at);
                }
                if !cursor.is_empty() {
                    saved.push(cursor);
                }
            }
        }
        Ok((saved, proposals))
    }

    /// Announce a new binding under this kind's cursor lease before checking
    /// the other kinds. Of two competing first reads, the later announcement
    /// must see the earlier one or its confirmation. No envelope is prepared
    /// until this succeeds. The two sets of up to 64 bindings fit in 16 KiB.
    async fn confirm_linear(&self, end: &str) -> Result<()> {
        let mut prior = self.lease.state().await?;
        if prior.cursor.as_deref() == Some(end) {
            return Ok(());
        }
        let mut proposal = prior.clone();
        let old = prior.cursor.as_deref().unwrap_or_default();
        proposal.cursor = Some(format!("{old}|{end}"));
        self.lease.write(proposal).await?;
        let check = self.linear_peers().await.and_then(|(saved, proposals)| {
            let confirmed: Vec<_> = saved
                .iter()
                .map(String::as_str)
                .chain([old])
                .flat_map(linear_bindings)
                .collect();
            let pending: Vec<_> = proposals.iter().flat_map(|c| linear_bindings(c)).collect();
            for (key, id) in linear_bindings(end) {
                let conflicts = |&(k, team): &(&str, &str)| k == key && team != id;
                // A proposal left by a dead worker cannot overrule an
                // established binding or hold up its authorization reads.
                if confirmed.iter().any(conflicts)
                    || (!confirmed.contains(&(key, id)) && pending.iter().any(conflicts))
                {
                    return Err(WriterError::ProviderFailureCause(
                        Some("linear_team_ids_invalid"),
                        crate::ProviderReason::Other,
                    ));
                }
            }
            Ok(())
        });
        // Restore the old cursor on failure. Confirmation changes neither the
        // envelope chain nor the timestamp of the last complete read.
        if check.is_ok() {
            prior.cursor = Some(end.to_owned());
        }
        self.lease.write(prior).await?;
        check
    }

    async fn read(
        &self,
        state: &mut CursorState,
        context: ReadContext<'_>,
        view: RevisionView<'_>,
        embedding: &mut Option<WriterEmbedding>,
        spare: &mut Option<Host>,
    ) -> Result<KindStats> {
        let ReadContext {
            base,
            pending,
            replaces_rejection,
            recovering,
            ..
        } = context;
        let dataset = view.dataset;
        let revisions = view.pending.clone();
        let mut content = if self.kind == SyncKind::Content {
            let cache =
                embedding.insert(WriterEmbedding::open(self.config, &self.source.id).await?);
            cache.start().await?;
            let budget = self.row_budget(dataset, &view.pending).await?;
            Some(content::ContentStage {
                step: self
                    .source
                    .pre_index
                    .as_ref()
                    .map(|config| pre_index::Step::new(config, context.started))
                    .transpose()?,
                dataset,
                revisions: &revisions,
                cache,
                budget,
                staged: (!self.revision_orders || self.source.retention_days.is_some())
                    .then(content::Staged::default),
            })
        } else {
            None
        };
        let (policy, errors) = if content.is_some() {
            (RowPolicy::Required, ErrMap::CONTENT)
        } else {
            (RowPolicy::Forbidden, ErrMap::NON_CONTENT)
        };
        let mut callbacks = RevisionCallbacks::new(view, context.refresh);
        let mut host = kind_host(spare, self.credentials).await.map_err(|error| {
            WriterError::ProviderFailureCause(Some(error.code()), crate::ProviderReason::Other)
        })?;
        let limits = crate::batch::Limits::for_source(self.config, self.source);
        let mut source = crate::sync::source_json(self.config, self.source, limits, context.full);
        if self.source.provider == "linear" {
            source["related_cursors"] = self
                .linear_cursors(state.cursor.as_deref(), context.full)
                .await?
                .into();
        } else if self.file_access()
            && let Some(cursor) = &pending.content_cursor
        {
            source["related_cursors"] = serde_json::json!([cursor]);
        }
        let source_json = source.to_string();
        // Hold the members snapshot or the final part of a recovery
        // listing until the provider reports which parts it read.
        let mut held: Vec<ConnectorBatch> = Vec::new();
        // A permission read is held the same way: its roots are put as
        // parts, and the envelope that ends the read confirms them all.
        let mut permissions = crate::prepare::HeldPermissions::new(limits);
        let whole = context.whole_permissions();
        let check_removals = whole && context.verified.is_some();
        if self.kind == SyncKind::Permissions && gitlab_group(self.source) {
            permissions.cache = Some(pending.bodies.clone());
        }
        let pending_read = state
            .last
            .as_ref()
            .filter(|_| {
                self.kind == SyncKind::Permissions
                    && pending.confirmed_waits
                    && !whole
                    && gitlab_group(self.source)
            })
            .map(|last| last.id.clone());
        let mut named = std::collections::BTreeSet::new();
        // A read that repeats the published rights writes nothing: only when
        // nothing of the source waits to be published, so the published
        // rows are what the committer applies the read to, and not when the
        // read replaces a rejection, which it must end.
        let mut repeats = match dataset {
            Some(dataset)
                if self.kind == SyncKind::Permissions
                    && !replaces_rejection
                    && !(gitlab_group(self.source) && whole)
                    && pending_read.is_none()
                    && !pending.source_pending =>
            {
                Some(
                    crate::prepare::PermissionRepeats::new(
                        self.config,
                        &self.source.id,
                        dataset.clone(),
                        // These snapshots emit only document permissions. No container
                        // grants are needed to compare their rows with the publication.
                        recovering.map(|r| r.grants.clone()).or_else(|| {
                            (self.file_access() || gitlab_group(self.source)).then(Default::default)
                        }),
                    )
                    .await?,
                )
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
        let driven = drive_provider(
            &mut host,
            &request,
            Some(&mut callbacks),
            &mut checker,
            policy,
            errors,
            async |mut batch, stats| {
                if self.config.writer.serve.metrics_listen.is_some() {
                    crate::worker::Progress::Batch.send(self.kind);
                }
                if self.source.provider == "linear" && batch.cursor.end.starts_with("linear:") {
                    self.confirm_linear(&batch.cursor.end).await?;
                }
                if let Some(stage) = &mut content {
                    // The checker made the changes of the rows; the batch goes on
                    // without them, as its header was.
                    let BatchBody::DocumentChanges { changes } = &mut batch.body else {
                        return Err(WriterError::BatchInvalid);
                    };
                    let changes = std::mem::take(changes);
                    self.prepare_batch(&batch, changes, stats, state, context, stage)
                        .await
                } else if self.kind == SyncKind::Members {
                    // The whole snapshot is held until the read completes: an
                    // unchanged one writes nothing.
                    held.push(batch);
                    Ok(())
                } else if self.kind == SyncKind::Permissions {
                    if pending_read.is_some()
                        && let BatchBody::PermissionChanges { documents, .. } = &batch.body
                    {
                        named.extend(documents.iter().map(|d| d.root_id.clone()));
                    }
                    if let Some(repeats) = &mut repeats {
                        repeats
                            .retain_changes(
                                self.config,
                                &self.source.id,
                                &mut batch,
                                context.verified,
                            )
                            .await?;
                    }
                    permissions.push(self.config, &self.source.id, batch, state, base)?;
                    crate::prepare::permission_parts(
                        self.config,
                        &self.source.id,
                        &mut permissions,
                        state,
                        self.lease,
                        base,
                    )
                    .await
                } else if context.recovering_listing
                    && matches!(&batch.body, BatchBody::Listing(p) if p.last && p.complete)
                {
                    // Only the provider's final report confirms that every
                    // part of this listing was readable.
                    held.push(batch);
                    Ok(())
                } else {
                    crate::prepare::non_content(
                        self.config,
                        &self.source.id,
                        &batch,
                        state,
                        self.lease,
                        base.clone(),
                        false,
                    )
                    .await
                }
            },
        )
        .await;
        // A caught callback failure still forbids a complete read, and takes
        // priority over the generic provider error it caused.
        if let Some(code) = callbacks.failure() {
            return Err(code);
        }
        if let Err(error) = driven {
            if let Some(last) = pending_read {
                self.failed_pending(context, dataset.as_deref(), last, None)
                    .await?;
            }
            return Err(error);
        }
        if context.recovering_listing {
            for batch in &mut held {
                if !checker.covers_all_parts()
                    && let BatchBody::Listing(part) = &mut batch.body
                {
                    part.complete = false;
                    checker.stats.listing_complete = false;
                }
                crate::prepare::non_content(
                    self.config,
                    &self.source.id,
                    batch,
                    state,
                    self.lease,
                    base.clone(),
                    false,
                )
                .await?;
            }
        }
        // A read that replaces one that may hold a removal is a whole snapshot too.
        if self.kind == SyncKind::Members
            && (checker.stats.batches > 0 || replaces_rejection)
            && !checker.stats.members_complete
        {
            return Err(WriterError::MembershipSnapshotIncomplete);
        }
        if self.kind == SyncKind::Permissions {
            if !checker.covers_all_parts() {
                if whole {
                    if check_removals {
                        self.keep_removals(context, dataset.as_deref(), state, &mut permissions)
                            .await?;
                    }
                    let failure = provider_failure(
                        Some("transient_failure".into()),
                        crate::ProviderReason::Other,
                    );
                    return Err(ErrMap::NON_CONTENT.of(failure));
                }
                if let Some(last) = pending_read {
                    self.failed_pending(
                        context,
                        dataset.as_deref(),
                        last,
                        Some((named, &mut permissions, state)),
                    )
                    .await?;
                    return Ok(checker.finish(&self.source.provider));
                }
            } else if !checker.stats.unread_parts.is_empty()
                && let Some(last) = pending_read
                && self
                    .repeats_pending(context, &last, Some((&named, &permissions)))
                    .await?
            {
                // A repeated refusal already has its removal on the chain.
                *state = self.lease.state().await?;
                return Ok(checker.finish(&self.source.provider));
            }
            crate::prepare::permission_end(
                self.config,
                &self.source.id,
                &mut permissions,
                state,
                self.lease,
                base.clone(),
                whole,
            )
            .await?;
        }
        // A members read ends with a complete-read envelope only when it
        // replaces a rejected generation: it alone consumes the rejection
        // markers. Any other members read writes nothing beyond its parts.
        if self.kind == SyncKind::Members {
            self.members_end(&held, state, context).await?;
        }
        Ok(checker.finish(&self.source.provider))
    }

    /// The end of a members read: the whole snapshot it held is written only
    /// when it changes the published members, and a read that replaces a
    /// rejected generation ends with a complete-read envelope.
    async fn members_end(
        &self,
        held: &[ConnectorBatch],
        state: &mut CursorState,
        context: ReadContext<'_>,
    ) -> Result<()> {
        let ReadContext {
            base,
            pending,
            replaces_rejection,
            ..
        } = context;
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
                && crate::membership::published_members_equal(self.config, &self.source.id, held)
                    .await?;
            if unchanged {
                if let Some(last) = held.last() {
                    state.cursor = Some(last.cursor.end.clone());
                }
            } else {
                for batch in held {
                    crate::prepare::non_content(
                        self.config,
                        &self.source.id,
                        batch,
                        state,
                        self.lease,
                        base.clone(),
                        false,
                    )
                    .await?;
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
            crate::prepare::non_content(
                self.config,
                &self.source.id,
                &batch,
                state,
                self.lease,
                base.clone(),
                true,
            )
            .await?;
        }
        Ok(())
    }
}
