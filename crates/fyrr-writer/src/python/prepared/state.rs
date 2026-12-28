//! Pending envelope discovery and preparation gates.
use super::*;
use crate::prepare::{HeldPermissions, PermissionCheck};
use crate::sync::interval;
use futures::TryStreamExt;
use fyrr_core::connector::DocumentPermission;
use fyrr_core::envelope::{RejectionMarker, chain_position};
use fyrr_core::limits::{MAX_PENDING_CONTENT_BYTES, MAX_PENDING_CONTENT_ENVELOPES};
use std::collections::BTreeSet;

#[derive(Default)]
pub(crate) struct CommandCache {
    snapshot: Option<Snapshot>,
}

struct Snapshot {
    identity: ServingHead,
    published: Arc<crate::commit::Taken>,
    /// The envelopes this command read, by path and listing stamp: created by the
    /// first pass that lists them, never by one that only finds the kind not due.
    index: Option<Arc<crate::scratch::index::Index>>,
}

/// The head without what does not change what is served: the lease and
/// its renewal timestamps.
pub(crate) fn served_identity(head: &ServingHead) -> ServingHead {
    let mut identity = head.clone();
    identity.lease = None;
    identity.updated_at = chrono::DateTime::UNIX_EPOCH;
    identity
}

impl CommandCache {
    async fn refresh(
        &mut self,
        config: &fyrr_core::config::Config,
        head: &ServingHead,
    ) -> Result<()> {
        let identity = served_identity(head);
        if self
            .snapshot
            .as_ref()
            .is_some_and(|old| old.identity == identity)
        {
            return Ok(());
        }
        self.snapshot = None;
        let published = crate::commit::taken(config, head).await?;
        self.snapshot = Some(Snapshot {
            identity,
            published,
            index: None,
        });
        Ok(())
    }

    /// The index of the envelopes read under the head of the last `refresh`: a new
    /// one once that head changes or the index failed.
    fn index(
        &mut self,
        config: &fyrr_core::config::Config,
    ) -> Result<Arc<crate::scratch::index::Index>> {
        let snapshot = self
            .snapshot
            .as_mut()
            .ok_or(WriterError::PublicationInvalid)?;
        if let Some(index) = snapshot.index.as_ref().filter(|index| index.is_valid()) {
            return Ok(index.clone());
        }
        let index = Arc::new(crate::scratch::index::Index::command(config)?);
        snapshot.index = Some(index.clone());
        Ok(index)
    }

    /// What the head's publication took.
    async fn published(
        &mut self,
        config: &fyrr_core::config::Config,
        head: &ServingHead,
    ) -> Result<&crate::commit::Taken> {
        self.refresh(config, head).await?;
        let snapshot = self.snapshot.as_ref();
        Ok(&snapshot.ok_or(WriterError::PublicationInvalid)?.published)
    }
}

/// Where the read that replaces what was rejected of `source` and `kind` starts: the
/// ID of the rejected envelope and its rejection generation. None once a read of a
/// newer generation goes on.
fn rewind(
    published: &crate::commit::Taken,
    source: &str,
    kind: SyncKind,
    state: &CursorState,
) -> Option<(String, u32)> {
    let id = published.rewind(source, kind)?;
    let generation = chain_position(id)?.rejection_generation;
    (generation >= state.rejection_generation).then(|| (id.clone(), generation))
}

/// Whether the last completed read is younger than the kind's interval.
fn within_interval(state: &CursorState, interval: Option<std::time::Duration>) -> bool {
    interval.is_some_and(|i| {
        (fyrr_core::clock::now() - state.updated_at)
            .to_std()
            .is_ok_and(|elapsed| elapsed < i)
    })
}

/// Whether a permission or members read that replaces a rejected generation is
/// unfinished, also after an earlier attempt failed: no complete read has ended
/// it, and the schedule never delays it.
fn recovering(kind: SyncKind, state: &CursorState) -> bool {
    kind.is_authorization() && state.rejection_generation > state.completed_generation
}

/// When the schedule makes `kind` due, from its stored cursor.
pub(super) fn next_due(
    source: &fyrr_core::config::SourceConfig,
    kind: SyncKind,
    state: &CursorState,
) -> Option<chrono::DateTime<chrono::Utc>> {
    state
        .updated_at
        .checked_add_signed(chrono::TimeDelta::from_std(interval(source, kind)?).ok()?)
}

/// When `kind` of `source` is next due, if the head and the cursor alone show
/// that it is not due now. Reads only: no lease, no listing of envelopes.
/// `None` when it may be due; the cursor lease then decides.
pub(super) async fn idle_until(
    config: &fyrr_core::config::Config,
    source: &fyrr_core::config::SourceConfig,
    kind: SyncKind,
    cache: &mut CommandCache,
) -> Result<Option<KindOutcome>> {
    let Some(state) = crate::sync_lease::CursorLease::peek(config, &source.id, kind).await? else {
        return Ok(None);
    };
    // The head after the cursor: a rejection published since the cursor was
    // read, which needs it rewound, is seen.
    let Some(head) = fyrr_storage::optional_head(config).await? else {
        return Ok(None);
    };
    let head = &head;
    if recovering(kind, &state)
        || rewind(
            cache.published(config, head).await?,
            &source.id,
            kind,
            &state,
        )
        .is_some()
        || !within_interval(&state, interval(source, kind))
    {
        // Another writer may have completed a read since our last check.
        // Report it before the next attempt can stall.
        if config.writer.serve.metrics_listen.is_some()
            && let Some(at) = last_read_at(&state)
        {
            Progress::Complete(at.timestamp_millis()).send(kind);
        }
        return Ok(None);
    }
    Ok(next_due(source, kind, &state).map(|next| not_due(kind, &state, Some(next))))
}

fn content_bytes_of(payload: &fyrr_core::envelope::ContentPayload) -> u64 {
    payload
        .fragments
        .iter()
        .flat_map(|f| &f.files)
        .map(|f| f.size_bytes)
        .sum()
}

/// What identifies a stored object as listed: a body kept under this stamp is
/// the object's as long as storage shows the same stamp.
pub(super) fn stamp(object: &object_store::ObjectMeta) -> Result<String> {
    serde_json::to_string(&(
        object.e_tag.as_ref(),
        object.version.as_ref(),
        object.size,
        object.last_modified,
    ))
    .map_err(|_| WriterError::PublicationInvalid)
}

/// A content envelope of this source: its path, ID, the ID before it, its
/// bytes and the size of its object (`MAX_ENVELOPE_BYTES` when no listing
/// showed it).
type OwnContent = (Path, String, Option<String>, u64, u64);

/// An envelope body kept in the command's index: the stamp of the listing that
/// showed it, and the body with the e-tag of the GET that read it.
pub(super) type Kept = (String, fyrr_storage::Held<PreparedEnvelope>);

/// A listed envelope's body: kept in the command's index, read now, or the
/// failure to look it up.
enum Body {
    Kept(Kept),
    /// The listed ID alone rules out comparing permissions with published rows.
    Pending,
    /// The command's index could not be asked for it.
    Failed(WriterError),
    Read(std::result::Result<fyrr_storage::Held<PreparedEnvelope>, fyrr_storage::StorageError>),
}

pub(super) struct Pending {
    published: Arc<crate::commit::Taken>,
    /// The same content cursor that confirmed the pending revision chain.
    pub(super) content_cursor: Option<String>,
    /// Whether an envelope of the source, of any kind but members, which change
    /// no row, is in the log and no publication applied or rejected it. A
    /// members read or a listing reads no log to tell.
    pub(super) source_pending: bool,
    /// The pending content envelopes, each with the size of its object.
    pub(super) content_paths: Vec<(Path, u64)>,
    /// Whether no publication took the newest envelope the cursor confirmed.
    pub(super) confirmed_waits: bool,
    pub(super) store: Arc<dyn ObjectStore>,
    /// The command's index of envelope bodies, by path and listing stamp.
    pub(super) bodies: Arc<crate::scratch::index::Index>,
    /// The content envelopes this scan listed and read, or found in the index
    /// with the stamp of this listing: only their bodies are taken from it.
    pub(super) listed: Arc<std::collections::BTreeSet<String>>,
    content_count: u64,
    content_bytes: u64,
    rewind: Option<(String, u32)>,
}

impl Pending {
    pub(super) fn replacing(&self, source: &str) -> bool {
        self.confirmed_waits
            && self
                .published
                .rewind(source, SyncKind::Permissions)
                .is_some()
    }

    async fn permission(
        &self,
        config: &fyrr_core::config::Config,
        id: &str,
    ) -> Result<PreparedEnvelope> {
        let (_, root) = fyrr_storage::namespace_store(config)?;
        let path = root.clone().join("envelopes").join(format!("{id}.json"));
        match self
            .bodies
            .get::<Kept>(crate::scratch::index::Evidence::Preparation, path.as_ref())?
        {
            Some((_, held)) => Ok(held.value),
            None if let Some(part) = self
                .bodies
                .get(crate::scratch::index::Evidence::UnconfirmedPermission, id)? =>
            {
                Ok(part)
            }
            None if let Some(stamp) = self.bodies.get::<String>(
                crate::scratch::index::Evidence::PermissionStamp,
                path.as_ref(),
            )? =>
            {
                let held = fyrr_storage::Held::<PreparedEnvelope>::read(self.store.as_ref(), &path)
                    .await?;
                if held.value.namespace != config.namespace.name || held.value.envelope_id != id {
                    return Err(WriterError::PublicationInvalid);
                }
                let envelope = held.value.clone();
                self.bodies.put(
                    crate::scratch::index::Evidence::Preparation,
                    path.as_ref(),
                    &(stamp, held),
                )?;
                Ok(envelope)
            }
            None => crate::io::stored_link(self.store.as_ref(), &root, id)
                .await?
                .ok_or(WriterError::PublicationInvalid),
        }
    }
}

type PartialRead<'a> = (
    BTreeSet<String>,
    &'a mut HeldPermissions,
    &'a mut CursorState,
);

#[derive(Default)]
struct Decisions {
    next: Option<String>,
    stop: Option<String>,
    documents: Vec<DocumentPermission>,
    named: BTreeSet<String>,
}

impl Decisions {
    async fn next_document(
        &mut self,
        prep: &Preparation<'_>,
        pending: &Pending,
        sequence: &mut u64,
    ) -> Result<Option<DocumentPermission>> {
        loop {
            if let Some(document) = self.documents.pop() {
                return Ok(Some(document));
            }
            let Some(id) = self
                .next
                .take()
                .filter(|id| Some(id) != self.stop.as_ref() && !pending.published.contains(id))
            else {
                return Ok(None);
            };
            let envelope = pending.permission(prep.config, &id).await?;
            let EnvelopePayload::Permissions(payload) = envelope.payload else {
                return Err(WriterError::PublicationInvalid);
            };
            if envelope.source_id != prep.source.id
                || envelope.envelope_id != id
                || envelope.sequence > *sequence
            {
                return Err(WriterError::PublicationInvalid);
            }
            *sequence = envelope
                .sequence
                .checked_sub(1)
                .ok_or(WriterError::PublicationInvalid)?;
            self.next = envelope.previous;
            self.documents = payload.documents;
        }
    }
}

impl Preparation<'_> {
    /// Before contacting the group, replace a waiting whole read in one cursor
    /// write. A closed copy still needs a fresh read. Otherwise keep the
    /// removals at the original position relative to content.
    pub(super) async fn begin_whole_read(
        &self,
        head: &ServingHead,
        state: &mut CursorState,
        context: ReadContext<'_>,
        dataset: Option<&lance::Dataset>,
    ) -> Result<()> {
        let pending = context.pending;
        let retry = state.updated_at == chrono::DateTime::UNIX_EPOCH && context.verified.is_some();
        let last = state.last.take().ok_or(WriterError::PublicationInvalid)?;
        state.last = pending
            .published
            .watermark(&self.source.id, self.kind)
            .cloned();
        state.updated_at = chrono::DateTime::UNIX_EPOCH;
        let copy = context.recovering.is_some_and(|r| r.awaited);
        let mut held = crate::prepare::HeldPermissions::new(crate::batch::Limits::for_source(
            self.config,
            self.source,
        ));
        let mut base = None;
        if !copy {
            let end = pending.permission(self.config, &last.id).await?;
            if end.kind != SyncKind::Permissions
                || end.source_id != self.source.id
                || end.envelope_id != last.id
            {
                return Err(WriterError::PublicationInvalid);
            }
            if retry {
                // A skipped retry reuses these sequence numbers for the provider.
                held.cache = Some(Arc::new(crate::scratch::index::Index::command(
                    self.config,
                )?));
            }
            base = end.base_head;
            state.cursor = end.cursor.start;
            self.retain_pending(
                ReadContext {
                    base: &base,
                    ..context
                },
                dataset,
                Decisions {
                    next: Some(last.id),
                    ..Default::default()
                },
                PermissionCheck::Restate {
                    fixed: context.fixed,
                    verified: context.verified,
                },
                &mut held,
                state,
            )
            .await?;
            // A previous correction already confirmed the same decisions.
            // Keep its chain and the verified set for any further removals.
            if retry && !held.restricted {
                *state = self.lease.state().await?;
                return Ok(());
            }
            held.put_parts(self.config, &self.source.id, state, self.lease, &base, true)
                .await?;
        }
        // The cursor lease excludes other reads. Serialize just the switch
        // with commit and retry if it has already published a different view.
        crate::lease::LeaseGuard::with_unscanned(self.config, |guard| async move {
            if served_identity(&guard.head().await?) != served_identity(head) {
                return Err(WriterError::SyncBusy);
            }
            if copy {
                self.lease.write(state.clone()).await
            } else {
                crate::prepare::permission_end(
                    self.config,
                    &self.source.id,
                    &mut held,
                    state,
                    self.lease,
                    base,
                    true,
                )
                .await
            }
        })
        .await
    }

    /// Match each fresh decision against the newest pending one, or the
    /// published revision if no change to that document is pending.
    pub(super) async fn repeats_pending(
        &self,
        context: ReadContext<'_>,
        last: &str,
        partial: Option<(&BTreeSet<String>, &HeldPermissions)>,
    ) -> Result<bool> {
        let Some(index) = context.verified else {
            return Ok(false);
        };
        let mut prior = Decisions {
            next: Some(last.to_owned()),
            ..Default::default()
        };
        let mut sequence = self.lease.state().await?.sequence;
        while let Some(mut doc) = prior
            .next_document(self, context.pending, &mut sequence)
            .await?
        {
            if !prior.named.insert(doc.root_id.clone()) {
                return Ok(false);
            }
            if let Some((named, held)) = partial
                && named.contains(&doc.root_id)
            {
                if held.decision(&doc.root_id)?.as_ref() != Some(&doc) {
                    return Ok(false);
                }
            } else if !crate::prepare::already_verified(index, &mut doc, context.literals)? {
                return Ok(false);
            }
        }
        if let Some((named, held)) = partial {
            for root in named.difference(&prior.named) {
                if context.pending.content_count > 0 {
                    return Ok(false);
                }
                let revision = index
                    .get::<crate::apply::DocumentState>(
                        crate::scratch::index::Evidence::PublishedState,
                        root,
                    )?
                    .and_then(|state| state.permission?.revision);
                if revision.is_none()
                    || revision != held.decision(root)?.map(|doc| doc.permission_revision)
                {
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }

    /// Serialize only after an ordinary read reports a failure. A commit
    /// that already took the pending grant establishes the new baseline.
    pub(super) async fn failed_pending(
        &self,
        context: ReadContext<'_>,
        dataset: Option<&lance::Dataset>,
        last: String,
        partial: Option<PartialRead<'_>>,
    ) -> Result<()> {
        if self
            .repeats_pending(
                context,
                &last,
                partial.as_ref().map(|(named, held, _)| (named, &**held)),
            )
            .await?
        {
            if let Some((_, _, state)) = partial {
                *state = self.lease.state().await?;
            }
            return Ok(());
        }
        let mut cursor = self.lease.state().await?;
        let mut held =
            HeldPermissions::new(crate::batch::Limits::for_source(self.config, self.source));
        let failed = partial.is_none();
        let (named, permissions, state) =
            partial.unwrap_or((BTreeSet::new(), &mut held, &mut cursor));
        let tip = state.last.as_ref().map(|link| link.id.clone());
        let tail = permissions.take_documents();
        let deadline = tokio::time::Instant::now() + fyrr_storage::lease_ttl();
        let mut head = context.head.clone();
        loop {
            let fresh;
            let pinned;
            let unchanged = served_identity(&head) == served_identity(context.head);
            let (pending, dataset) = if unchanged {
                (context.pending, dataset)
            } else {
                fresh = self.scan(&mut CommandCache::default(), &head).await?;
                if failed && !fresh.confirmed_waits {
                    return Ok(());
                }
                pinned = if fresh.confirmed_waits && head.content.is_some() {
                    Some(fyrr_storage::pinned_with(self.config, &head, None).await?)
                } else {
                    None
                };
                (&fresh, pinned.as_ref())
            };
            // Write the bounded parts off the confirmed chain. One read
            // covers both the new provider decisions and older pending roots.
            // After a concurrent publication, reuse the input but keep
            // advancing the sequence past the parts already written.
            state.last = pending
                .published
                .watermark(&self.source.id, self.kind)
                .cloned();
            if failed {
                state.updated_at = chrono::DateTime::UNIX_EPOCH;
            }
            self.retain_pending(
                context,
                dataset,
                Decisions {
                    next: tip.clone(),
                    stop: state.last.as_ref().map(|l| l.id.clone()),
                    documents: tail.clone(),
                    ..Default::default()
                },
                PermissionCheck::Refresh(context.verified.filter(|_| unchanged), &named),
                permissions,
                state,
            )
            .await?;
            permissions
                .put_parts(
                    self.config,
                    &self.source.id,
                    state,
                    self.lease,
                    context.base,
                    true,
                )
                .await?;
            let expected = served_identity(&head);
            let next = crate::lease::Held::wait_unscanned(self.config, deadline)
                .await?
                .with(|guard| {
                    let state = &mut *state;
                    let permissions = &mut *permissions;
                    async move {
                        let current = guard.head().await?;
                        if served_identity(&current) != expected {
                            return Ok::<_, WriterError>(Some(current));
                        }
                        crate::prepare::permission_end(
                            self.config,
                            &self.source.id,
                            permissions,
                            state,
                            self.lease,
                            context.base.clone(),
                            true,
                        )
                        .await?;
                        Ok(None)
                    }
                })
                .await?;
            let Some(changed) = next else { return Ok(()) };
            head = changed;
        }
    }

    /// The provider's unconfirmed parts stay off the confirmed chain.
    /// Only removals may follow the previous cursor, with no end marker
    /// that could count as a successful replacement.
    pub(super) async fn keep_removals(
        &self,
        context: ReadContext<'_>,
        dataset: Option<&lance::Dataset>,
        state: &mut CursorState,
        permissions: &mut HeldPermissions,
    ) -> Result<()> {
        let mut confirmed = self.lease.state().await?;
        // A previous incomplete attempt can already have removed readers
        // without ending the rejected generation. Keep its newest decision.
        let index = context.verified.ok_or(WriterError::PublicationInvalid)?;
        if !context.staged && context.pending.confirmed_waits {
            let mut previous = Decisions {
                next: confirmed.last.as_ref().map(|l| l.id.clone()),
                ..Default::default()
            };
            let mut sequence = confirmed.sequence;
            while let Some(mut doc) = previous
                .next_document(self, context.pending, &mut sequence)
                .await?
            {
                doc.readers.sort();
                index.put(
                    crate::scratch::index::Evidence::VerifiedPermission,
                    &doc.root_id,
                    &doc,
                )?;
            }
        }
        let decisions = Decisions {
            next: state.last.as_ref().map(|l| l.id.clone()),
            stop: confirmed.last.as_ref().map(|l| l.id.clone()),
            documents: permissions.take_documents(),
            ..Default::default()
        };
        // Skip the sequence numbers already used for unconfirmed parts.
        confirmed.sequence = state.sequence;
        let mut removals =
            HeldPermissions::new(crate::batch::Limits::for_source(self.config, self.source));
        self.retain_pending(
            context,
            dataset,
            decisions,
            PermissionCheck::Remove {
                complete: context.staged,
                verified: index,
                fixed: context.fixed,
            },
            &mut removals,
            &mut confirmed,
        )
        .await?;
        removals
            .put_parts(
                self.config,
                &self.source.id,
                &mut confirmed,
                self.lease,
                context.base,
                true,
            )
            .await?;
        if confirmed.sequence > state.sequence {
            self.lease.write(confirmed).await?;
        }
        Ok(())
    }

    /// Follow links newest first. Collect a bounded page across envelope
    /// boundaries so each dataset scan covers more than one small part.
    async fn retain_pending(
        &self,
        context: ReadContext<'_>,
        dataset: Option<&lance::Dataset>,
        mut decisions: Decisions,
        check: PermissionCheck<'_>,
        permissions: &mut HeldPermissions,
        state: &mut CursorState,
    ) -> Result<()> {
        let pending = context.pending;
        let mut sequence = state.sequence;
        let mut page = Vec::new();
        let mut bytes = 0;
        // This is a read page. put_parts still enforces the configured
        // commit size on each output envelope, even for very small groups.
        let limit = fyrr_core::limits::MAX_ENVELOPE_BYTES;
        loop {
            let document = decisions
                .next_document(self, pending, &mut sequence)
                .await?;
            let size = document.as_ref().map_or(0, crate::prepare::item_bytes);
            if !page.is_empty()
                && (document.is_none()
                    || page.len() >= crate::apply::PAGE_ROOTS
                    || bytes + size > limit)
            {
                permissions
                    .retain_verified(
                        &self.source.id,
                        dataset,
                        std::mem::take(&mut page),
                        permissions.largest_header(
                            self.config,
                            &self.source.id,
                            state,
                            context.base,
                        )?,
                        check,
                        context.literals,
                    )
                    .await?;
                crate::prepare::permission_parts(
                    self.config,
                    &self.source.id,
                    permissions,
                    state,
                    self.lease,
                    context.base,
                )
                .await?;
                bytes = 0;
            }
            let Some(doc) = document else { break };
            if decisions.named.insert(doc.root_id.clone()) {
                bytes += size;
                page.push(doc);
            }
        }
        Ok(())
    }

    pub(super) async fn scan(
        &self,
        cache: &mut CommandCache,
        head: &ServingHead,
    ) -> Result<Pending> {
        let mut content_paths = Vec::new();
        cache.refresh(self.config, head).await?;
        let index = &cache.index(self.config)?;
        let Snapshot { published, .. } = cache
            .snapshot
            .as_ref()
            .ok_or(WriterError::PublicationInvalid)?;
        let cursor = self.lease.state().await?;
        // What a cursor below the watermark writes would be taken for published.
        if let Some(end) = published.watermark(&self.source.id, self.kind)
            && !(cursor.last.as_ref())
                .is_some_and(|last| last == end || last.sequence > end.sequence)
        {
            return Err(WriterError::CursorBehind);
        }
        let (store, root) = fyrr_storage::namespace_store(self.config)?;
        // Always discover new envelopes; only immutable, fingerprinted bodies are
        // reused. A members read or a listing needs none of them: its cursor holds
        // what it needs of its own, and the chain of the content its provider sees
        // is read by ID.
        let unlisted = matches!(self.kind, SyncKind::Members | SyncKind::Reconcile);
        let objects: Vec<_> = if unlisted {
            Vec::new()
        } else {
            store
                .list(Some(&root.clone().join("envelopes")))
                .try_collect()
                .await?
        };
        let mut content_count = 0;
        let mut content_bytes = 0;
        let (mut own_content, listed, mut source_pending) = self
            .listed_envelopes(objects, store.as_ref(), index, published)
            .await?;
        // Content of this source counts only on the chain from its cursor: an
        // envelope that no cursor write confirmed never publishes.
        let read_chain = unlisted || !own_content.is_empty();
        let mut fallback = None;
        let content = if self.kind != SyncKind::Content
            && (read_chain || (head.content.is_some() && self.file_access()))
        {
            match crate::sync_lease::CursorLease::peek(
                self.config,
                &self.source.id,
                SyncKind::Content,
            )
            .await
            {
                // A broken content chain holds its content, not another read.
                Err(WriterError::CursorInvalid) if self.file_access() => {
                    fallback = Some("verify-all-files".to_owned());
                    None
                }
                Err(WriterError::CursorInvalid) if unlisted => None,
                state => state?,
            }
        } else {
            None
        };
        if read_chain {
            let state = if self.kind == SyncKind::Content {
                Some(&cursor)
            } else {
                content.as_ref()
            };
            let on_chain = self
                .chain_content(
                    state,
                    unlisted,
                    (store.as_ref(), &root),
                    index,
                    published,
                    &mut own_content,
                )
                .await?;
            for (path, id, _, bytes, size) in own_content {
                if !on_chain.contains(&id) {
                    continue;
                }
                source_pending = true;
                content_count += 1;
                content_bytes += bytes;
                content_paths.push((path, size));
            }
        }
        Ok(Pending {
            published: published.clone(),
            content_cursor: content.and_then(|state| state.cursor).or(fallback),
            source_pending,
            content_paths,
            confirmed_waits: (cursor.last.as_ref())
                .is_some_and(|last| !published.contains(&last.id)),
            store,
            bodies: index.clone(),
            listed: Arc::new(listed),
            content_count,
            content_bytes,
            rewind: rewind(published, &self.source.id, self.kind, &cursor),
        })
    }

    /// The envelopes of this source among the listed `objects` that no
    /// publication took: its content as (path, ID, previous, bytes), the paths
    /// of the content read, and whether another kind of it, but members, waits.
    async fn listed_envelopes(
        &self,
        objects: Vec<object_store::ObjectMeta>,
        store: &dyn ObjectStore,
        index: &crate::scratch::index::Index,
        published: &crate::commit::Taken,
    ) -> Result<(Vec<OwnContent>, std::collections::BTreeSet<String>, bool)> {
        let mut source_pending = false;
        // The content of this source, decided once the chain its cursor
        // confirmed is known: (path, ID, previous, bytes).
        let mut own_content = Vec::new();
        let mut listed = std::collections::BTreeSet::new();
        // What is taken is none of what waits, and an ID states its source.
        let objects = objects
            .into_iter()
            .filter(|object| {
                !crate::commit::envelope_id_of(&object.location).is_some_and(|id| {
                    published.contains(id)
                        || chain_position(id).is_some_and(|at| at.source_id != self.source.id)
                })
            })
            .collect::<Vec<_>>();
        // A run of them is read at once, as the committer reads envelopes,
        // those this command kept from its index; each is then taken in
        // listing order.
        let group = self.kind == SyncKind::Permissions && gitlab_group(self.source);
        let file_permissions = self.kind == SyncKind::Permissions && self.file_access();
        let pending_by_id = |path: &Path| {
            (file_permissions || group)
                && crate::commit::envelope_id_of(path)
                    .and_then(chain_position)
                    .is_some_and(|at| {
                        matches!(at.kind, SyncKind::Permissions | SyncKind::Reconcile)
                    })
        };
        let mut rest = objects.as_slice();
        while !rest.is_empty() {
            let (run, after) = rest.split_at(crate::commit::read_run(rest));
            rest = after;
            // A failure to look one up is returned where it stands in the
            // listing, after the envelopes before it.
            let kept = run.iter().map(|object| {
                index.get::<Kept>(
                    crate::scratch::index::Evidence::Preparation,
                    object.location.as_ref(),
                )
            });
            let bodies =
                futures::future::join_all(run.iter().zip(kept).map(|(object, kept)| async move {
                    match kept {
                        Ok(Some(kept)) => Body::Kept(kept),
                        // Group permissions follow confirmed links on demand.
                        // Superseded parts need no GET. Keep checking the
                        // stamps of bodies this command already read.
                        Ok(None) if pending_by_id(&object.location) => Body::Pending,
                        Ok(None) => {
                            Body::Read(fyrr_storage::Held::read(store, &object.location).await)
                        }
                        Err(error) => Body::Failed(error),
                    }
                }))
                .await;
            let mut to_put = Vec::new();
            let step: Result<()> = (|| {
                for (object, body) in run.iter().zip(bodies) {
                    let stamp = stamp(object)?;
                    let path = object.location.clone();
                    let (held, put_stamp) = match body {
                        Body::Pending => {
                            if group && (object.e_tag.is_some() || object.version.is_some()) {
                                index.replace(
                                    crate::scratch::index::Evidence::PermissionStamp,
                                    path.as_ref(),
                                    &stamp,
                                )?;
                            }
                            source_pending = true;
                            continue;
                        }
                        Body::Failed(error) => return Err(error),
                        Body::Kept((old, held)) => {
                            if old != stamp {
                                return Err(WriterError::RestoreHistoryIdentityChanged);
                            }
                            (held, None)
                        }
                        // One that does not parse is attributed by the chain that
                        // names it: the worker of that source fails when it walks it.
                        Body::Read(Err(fyrr_storage::StorageError::PublicationInvalid)) => {
                            continue;
                        }
                        Body::Read(Err(error)) => return Err(error.into()),
                        Body::Read(Ok(held)) => {
                            let put_stamp = (object.e_tag.is_some() || object.version.is_some())
                                .then_some(stamp);
                            (held, put_stamp)
                        }
                    };
                    if held.value.namespace != self.config.namespace.name {
                        return Err(WriterError::EnvelopeNamespaceInvalid);
                    }
                    if held.value.source_id == self.source.id {
                        if let EnvelopePayload::Content(payload) = &held.value.payload {
                            let bytes = content_bytes_of(payload);
                            listed.insert(path.as_ref().to_owned());
                            own_content.push((
                                path.clone(),
                                held.value.envelope_id.clone(),
                                held.value.previous.clone(),
                                bytes,
                                object.size,
                            ));
                        } else if held.value.kind != SyncKind::Members {
                            source_pending = true;
                        }
                    }
                    if let Some(stamp) = put_stamp {
                        to_put.push((path, stamp, held));
                    }
                }
                Ok(())
            })();
            // Persist identity evidence for every valid envelope already
            // processed in listing order even if a later envelope in the run
            // failed, so subsequent kinds in the same command still detect
            // overwrites of earlier envelopes.
            let flush = if to_put.is_empty() {
                Ok(())
            } else {
                index.batch(|batch| {
                    for (path, stamp, held) in &to_put {
                        batch.put(
                            crate::scratch::index::Evidence::Preparation,
                            path.as_ref(),
                            &(stamp, held),
                        )?;
                    }
                    Ok(())
                })
            };
            step?;
            flush?;
        }
        Ok((own_content, listed, source_pending))
    }

    /// The IDs of the content on the chain the content cursor confirmed, from
    /// its last envelope back to one a publication took. A link that no
    /// listing showed is read by ID and added to `own_content`.
    async fn chain_content(
        &self,
        state: Option<&CursorState>,
        unlisted: bool,
        (store, root): (&dyn ObjectStore, &Path),
        index: &crate::scratch::index::Index,
        published: &crate::commit::Taken,
        own_content: &mut Vec<OwnContent>,
    ) -> Result<std::collections::BTreeSet<String>> {
        let links: BTreeMap<_, _> = own_content
            .iter()
            .map(|(_, id, previous, ..)| (id.clone(), previous.clone()))
            .collect();
        let mut on_chain = std::collections::BTreeSet::new();
        let mut next = state
            .and_then(|state| state.last.as_ref())
            .map(|last| last.id.clone());
        while let Some(id) = next.take() {
            // Nothing before one that a publication took is pending.
            if published.contains(&id) || !on_chain.insert(id.clone()) {
                break;
            }
            if let Some(previous) = links.get(&id) {
                next.clone_from(previous);
                continue;
            }
            // A link that no listing showed is read by ID, as the committer
            // reads it, unless this command read it before.
            let path = root.clone().join("envelopes").join(format!("{id}.json"));
            let cached: Option<Kept> =
                index.get(crate::scratch::index::Evidence::Preparation, path.as_ref())?;
            let envelope = match cached {
                Some((_, held)) => held.value,
                None => match crate::io::stored_link(store, root, &id).await {
                    Ok(Some(envelope)) => envelope,
                    Ok(None) => break,
                    Err(WriterError::PublicationInvalid) if unlisted => break,
                    Err(error) => return Err(error),
                },
            };
            let EnvelopePayload::Content(payload) = &envelope.payload else {
                break;
            };
            own_content.push((
                path,
                id.clone(),
                envelope.previous.clone(),
                content_bytes_of(payload),
                fyrr_core::limits::MAX_ENVELOPE_BYTES,
            ));
            next = envelope.previous;
        }
        Ok(on_chain)
    }

    /// The cursor state, whether the kind is not due, and whether this read
    /// replaces a rejected generation that no complete read has ended.
    pub(super) async fn cursor_state(
        &self,
        durable: &Pending,
        due: bool,
    ) -> Result<(CursorState, bool, bool)> {
        let mut state = self.lease.state().await?;
        let interval = interval(self.source, self.kind);
        if let Some((id, generation)) = &durable.rewind {
            let (store, root) = fyrr_storage::namespace_store(self.config)?;
            let path = root.join("rejections").join(format!("{id}.json"));
            let marker: RejectionMarker =
                fyrr_storage::read_contract(store.as_ref(), &path).await?;
            if &marker.envelope_id != id {
                return Err(WriterError::PublicationInvalid);
            }
            // A listing is read whole: what replaces one starts at its part 0.
            state.cursor = marker
                .start_cursor
                .filter(|_| self.kind != SyncKind::Reconcile);
            // A rejected batch can predate the policy and start beyond its confirmed pages.
            if self.kind == SyncKind::Content {
                state.pre_index_in_progress = None;
            }
            state.rejection_generation = generation
                .checked_add(1)
                .ok_or(WriterError::RejectionGenerationOverflow)?;
            self.lease.write(state.clone()).await?;
        }
        let replaces = recovering(self.kind, &state);
        if due && durable.rewind.is_none() && !replaces && within_interval(&state, interval) {
            return Ok((state, true, false));
        }
        Ok((state, false, replaces))
    }

    pub(super) fn backpressure(&self, pending: &Pending, full: bool) -> Result<()> {
        if self.kind == SyncKind::Content
            && !full
            && (pending.content_count >= MAX_PENDING_CONTENT_ENVELOPES
                || pending.content_bytes >= MAX_PENDING_CONTENT_BYTES)
        {
            return Err(WriterError::ContentBackpressure);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::scratch::index::Evidence;

    #[test]
    fn only_gitlab_groups_need_every_project_for_recovery() {
        for (provider, key, required) in [
            ("gitlab", "group_id", true),
            ("gitlab", "project_id", false),
            ("outlook", "group_id", false),
            ("gmail", "group", false),
        ] {
            let source = serde_json::from_value(serde_json::json!({
                "id": "docs", "type": provider, "permissions": "sync", "scope": {(key): 1}
            }))
            .unwrap();
            assert_eq!(gitlab_group(&source), required, "{provider}");
            assert_eq!(crate::batch::group_listing(&source), key != "project_id");
        }
    }

    #[tokio::test]
    async fn whole_permission_rereads_confirm_only_the_required_access() {
        let (mut config, root) = crate::lease::tests::created("group-reread").await;
        config.sources.push(
            serde_json::from_value(serde_json::json!({
                "id": "own", "type": "gitlab", "permissions": "sync", "scope": {"group_id": 9}
            }))
            .unwrap(),
        );
        let kind = SyncKind::Permissions;
        let head = fyrr_storage::optional_head(&config).await.unwrap().unwrap();
        let credentials = crate::secrets::Credentials::default();
        for copy in [false, true] {
            let lease = crate::sync_lease::CursorLease::acquire(&config, "own", kind)
                .await
                .unwrap();
            let prep = Preparation {
                config: &config,
                source: &config.sources[0],
                kind,
                lease: &lease,
                credentials: &credentials,
                revision_orders: false,
            };
            let mut cursor = lease.state().await.unwrap();
            let mut held = crate::prepare::HeldPermissions::new(crate::batch::Limits::for_source(
                &config,
                prep.source,
            ));
            crate::prepare::permission_end(
                &config,
                "own",
                &mut held,
                &mut cursor,
                &lease,
                None,
                true,
            )
            .await
            .unwrap();
            let pending = prep
                .scan(&mut CommandCache::default(), &head)
                .await
                .unwrap();
            let recovery = Recovering {
                awaited: copy,
                grants: Default::default(),
            };
            let context = ReadContext {
                head: &head,
                staged: !copy,
                fixed: None,
                literals: &BTreeMap::new(),
                verified: None,
                started: tokio::time::Instant::now(),
                refresh: false,
                full: false,
                base: &None,
                pending: &pending,
                permission_stream: true,
                replaces_rejection: !copy,
                recovering: Some(&recovery),
                recovering_listing: false,
            };
            let prior = cursor.last.clone();
            let mut stale = head.clone();
            stale.recovering = !head.recovering;
            assert_eq!(
                prep.begin_whole_read(&stale, &mut cursor.clone(), context, None)
                    .await,
                Err(WriterError::SyncBusy)
            );
            assert_eq!(lease.state().await.unwrap().last, prior);
            prep.begin_whole_read(&head, &mut cursor, context, None)
                .await
                .unwrap();
            if !copy {
                let index = crate::scratch::index::Index::command(&config).unwrap();
                let doc = |root: &str, readers| DocumentPermission {
                    root_id: root.into(),
                    readers,
                    containers: vec![],
                    permission_revision: "fyrr:proof:v1:r:p".into(),
                };
                index
                    .put(
                        Evidence::VerifiedPermission,
                        "one",
                        &doc("one", vec!["old".into()]),
                    )
                    .unwrap();
                let batch = ConnectorBatch {
                    schema_version: fyrr_core::connector::CONNECTOR_CONTRACT_VERSION,
                    source_id: "own".into(),
                    kind,
                    cursor: fyrr_core::connector::CursorStep {
                        start: None,
                        end: "next".into(),
                    },
                    body: BatchBody::PermissionChanges {
                        documents: vec![doc("one", vec![]), doc("two", vec!["usr:new".into()])],
                        container_grants: vec![],
                    },
                };
                held.push(&config, "own", batch, &cursor, &None).unwrap();
                let end = cursor.last.clone();
                held.put_parts(&config, "own", &mut cursor, &lease, &None, true)
                    .await
                    .unwrap();
                assert_eq!(lease.state().await.unwrap().last, end);
                prep.keep_removals(
                    ReadContext {
                        verified: Some(&index),
                        ..context
                    },
                    None,
                    &mut cursor,
                    &mut held,
                )
                .await
                .unwrap();
                let last = lease.state().await.unwrap().last.unwrap();
                let part = pending.permission(&config, &last.id).await.unwrap();
                assert_eq!(part.previous, end.map(|link| link.id));
                assert!(!crate::apply::complete_read(&part));
                let EnvelopePayload::Permissions(payload) = part.payload else {
                    unreachable!()
                };
                assert_eq!(payload.documents, vec![doc("one", vec![])]);
            }
            lease.release().await.unwrap();
            let stored = crate::sync_lease::CursorLease::peek(&config, "own", kind)
                .await
                .unwrap()
                .unwrap();
            assert_ne!(stored.last, prior);
            assert_eq!(stored.last.is_none(), copy);
            if let Some(last) = stored.last {
                let part = pending.permission(&config, &last.id).await.unwrap();
                let end = pending
                    .permission(&config, &part.previous.unwrap())
                    .await
                    .unwrap();
                assert!(crate::apply::complete_read(&end));
                assert!(end.previous.is_none());
            }
        }
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn file_access_uses_providers_with_download_retries() {
        let mut source: fyrr_core::config::SourceConfig =
            serde_json::from_value(serde_json::json!({
                "id": "docs", "type": "sharepoint", "permissions": "sync",
                "settings": {"profiles": [{}]}
            }))
            .unwrap();
        assert!(!file_access(&source));
        source.scope.insert("library".into(), serde_json::json!({}));
        for provider in [
            "nextcloud",
            "s3",
            "gcs",
            "azure-blob",
            "smb",
            "dropbox",
            "onedrive",
            "sharepoint",
            "box",
        ] {
            source.provider = provider.to_owned();
            assert_eq!(file_access(&source), provider != "box", "{provider}");
        }
        source.provider = "gcs".into();
        source.settings.clear();
        assert!(!file_access(&source));
    }

    #[tokio::test]
    async fn command_cache_discards_bodies_when_head_identity_changes() {
        let (config, root) = crate::lease::tests::local_config("preparation-evidence");
        let mut head: ServingHead = serde_json::from_str(include_str!(
            "../../../../../fixtures/contracts/serving-head/head.json"
        ))
        .unwrap();
        head.content = None;
        head.rejected_envelope_ids.clear();
        let mut cache = CommandCache::default();
        // A pass that only asks what was published, as one that finds the kind
        // not due, creates no index.
        cache.refresh(&config, &head).await.unwrap();
        cache.published(&config, &head).await.unwrap();
        assert!(cache.snapshot.as_ref().unwrap().index.is_none());
        let index = cache.index(&config).unwrap();
        index.put(Evidence::Preparation, "body", &1).unwrap();
        // The lease and its renewal are not what is served: the same index.
        head.updated_at += chrono::TimeDelta::seconds(1);
        cache.refresh(&config, &head).await.unwrap();
        let index = cache.index(&config).unwrap();
        assert_eq!(
            index.get::<u64>(Evidence::Preparation, "body").unwrap(),
            Some(1)
        );
        // An index that failed is replaced by an empty one.
        index.invalidate();
        let index = cache.index(&config).unwrap();
        assert!(index.is_valid());
        assert_eq!(
            index.get::<u64>(Evidence::Preparation, "body").unwrap(),
            None
        );
        index.put(Evidence::Preparation, "body", &1).unwrap();
        // Another head: another index.
        head.incarnation.push('x');
        cache.refresh(&config, &head).await.unwrap();
        assert!(cache.snapshot.as_ref().unwrap().index.is_none());
        let index = cache.index(&config).unwrap();
        assert_eq!(
            index.get::<u64>(Evidence::Preparation, "body").unwrap(),
            None
        );
        drop(index);
        drop(cache);
        let _ = std::fs::remove_dir_all(root);
    }

    /// An envelope body is taken from the index only while its object is
    /// the one the index read: one written again since is refused.
    #[tokio::test]
    async fn an_envelope_written_again_since_it_was_read_is_refused() {
        use object_store::ObjectStoreExt;
        let (_, root) = crate::lease::tests::local_config("rewritten-envelope");
        let config = fyrr_core::config::parse(&format!(
            "[namespace]\nname='rewritten'\n[storage]\nuri='file://{}'\n\
             [embedding]\nendpoint='http://127.0.0.1:9/v1'\n\
             [identity]\nhashing_key={{env='PATH'}}\n\
             [[sources]]\nid='own'\ntype='test'\npermissions='sync'\n\
             [sources.intervals]\npermissions='5m'\n",
            root.display()
        ))
        .unwrap()
        .config;
        crate::commit::create(&config).await.unwrap();
        let lease = crate::sync_lease::CursorLease::acquire(&config, "own", SyncKind::Content)
            .await
            .unwrap();
        let credentials = crate::secrets::Credentials::default();
        let preparation = Preparation {
            config: &config,
            source: &config.sources[0],
            kind: SyncKind::Content,
            lease: &lease,
            credentials: &credentials,
            revision_orders: true,
        };
        // An envelope of another source, under a name that is no envelope ID.
        let mut envelope: PreparedEnvelope = fyrr_core::parse_contract(include_bytes!(
            "../../../../../fixtures/contracts/prepared-envelope/content.json"
        ))
        .unwrap();
        envelope.namespace = config.namespace.name.clone();
        envelope.envelope_id = fyrr_core::envelope::leased_envelope_id(
            &envelope.namespace,
            &envelope.source_id,
            envelope.kind,
            envelope.sequence,
            envelope.rejection_generation,
            envelope.cursor.start.as_deref(),
            envelope.lease_generation,
        );
        let (store, namespace) = fyrr_storage::namespace_store(&config).unwrap();
        let path = namespace.clone().join("envelopes").join("written.json");
        let second = namespace.clone().join("envelopes").join("written-2.json");
        let put = async |target: &Path| {
            store
                .put(target, fyrr_core::write_contract(&envelope).into())
                .await
                .unwrap()
        };
        put(&path).await;
        put(&second).await;
        let head = fyrr_storage::optional_head(&config).await.unwrap().unwrap();
        let mut cache = CommandCache::default();
        assert!(preparation.scan(&mut cache, &head).await.is_ok());
        // Both envelopes in the fetched run are cached in one batched transaction.
        assert_eq!(cache.index(&config).unwrap().page_count_queries(), 1);
        put(&path).await;
        assert_eq!(
            preparation.scan(&mut cache, &head).await.err(),
            Some(WriterError::RestoreHistoryIdentityChanged)
        );
        assert!(cache.index(&config).unwrap().is_valid());
        drop(cache);

        // When a later envelope in the same run fails, earlier envelopes'
        // identity evidence is still persisted so a later scan catches
        // overwrites of those earlier envelopes.
        let bad = namespace.join("envelopes").join("z-bad.json");
        let mut wrong_ns = envelope.clone();
        wrong_ns.namespace = "other".into();
        wrong_ns.envelope_id = fyrr_core::envelope::leased_envelope_id(
            &wrong_ns.namespace,
            &wrong_ns.source_id,
            wrong_ns.kind,
            wrong_ns.sequence,
            wrong_ns.rejection_generation,
            wrong_ns.cursor.start.as_deref(),
            wrong_ns.lease_generation,
        );
        store
            .put(&bad, fyrr_core::write_contract(&wrong_ns).into())
            .await
            .unwrap();
        let mut partial_cache = CommandCache::default();
        assert_eq!(
            preparation.scan(&mut partial_cache, &head).await.err(),
            Some(WriterError::EnvelopeNamespaceInvalid)
        );
        put(&path).await;
        assert_eq!(
            preparation.scan(&mut partial_cache, &head).await.err(),
            Some(WriterError::RestoreHistoryIdentityChanged)
        );
        drop(partial_cache);
        lease.release().await.unwrap();
        std::fs::remove_dir_all(root).unwrap();
    }
}
