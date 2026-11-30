//! Pending envelope discovery and preparation gates.
use super::*;
use futures::TryStreamExt;
use fyrr_core::envelope::{RejectionMarker, chain_position};

#[derive(Default)]
pub(crate) struct CommandEvidence {
    snapshot: Option<Snapshot>,
}

struct Snapshot {
    identity: ServingHead,
    published: crate::commit::Resolved,
    index: crate::scratch::index::Index,
}

/// The head without what does not change publication evidence: the lease and
/// its renewal timestamps.
pub(crate) fn served_identity(head: &ServingHead) -> ServingHead {
    let mut identity = head.clone();
    identity.lease = None;
    identity.updated_at = chrono::DateTime::UNIX_EPOCH;
    identity
}

impl CommandEvidence {
    fn refresh(
        &mut self,
        config: &fyrr_core::config::Config,
        rt: &tokio::runtime::Runtime,
        head: &ServingHead,
    ) -> Result<()> {
        let identity = served_identity(head);
        if self
            .snapshot
            .as_ref()
            .is_some_and(|old| old.identity == identity && old.index.is_valid())
        {
            return Ok(());
        }
        self.snapshot = None;
        let published = rt.block_on(crate::commit::resolved(config, head))?;
        let index = crate::scratch::index::Index::command(config)?;
        self.snapshot = Some(Snapshot {
            identity,
            published,
            index,
        });
        Ok(())
    }

    /// What the head's publication took.
    fn published(
        &mut self,
        config: &fyrr_core::config::Config,
        rt: &tokio::runtime::Runtime,
        head: &ServingHead,
    ) -> Result<&crate::commit::Resolved> {
        self.refresh(config, rt, head)?;
        let snapshot = self.snapshot.as_ref();
        Ok(&snapshot.ok_or(WriterError::PublicationInvalid)?.published)
    }
}

fn interval(
    source: &fyrr_core::config::SourceConfig,
    kind: SyncKind,
) -> Option<std::time::Duration> {
    match kind {
        SyncKind::Content => Some(source.intervals.content),
        SyncKind::Permissions => source.intervals.permissions,
        SyncKind::Members => source.intervals.members,
        SyncKind::Reconcile => Some(source.intervals.reconcile),
    }
    .map(|i| i.as_duration())
}

/// Where the read that replaces what was rejected of `source` and `kind` starts: the
/// ID of the rejected envelope and its rejection generation. None once a read of a
/// newer generation goes on.
fn rewind(
    published: &crate::commit::Resolved,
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
pub(super) fn idle_until(
    config: &fyrr_core::config::Config,
    source: &fyrr_core::config::SourceConfig,
    kind: SyncKind,
    rt: &tokio::runtime::Runtime,
    evidence: &mut CommandEvidence,
) -> Result<Option<chrono::DateTime<chrono::Utc>>> {
    let Some(head) = rt.block_on(fyrr_reader::storage::optional_head(config))? else {
        return Ok(None);
    };
    let Some(state) = rt.block_on(crate::sync_lease::CursorLease::peek(
        config, &source.id, kind,
    ))?
    else {
        return Ok(None);
    };
    if recovering(kind, &state)
        || rewind(
            evidence.published(config, rt, &head)?,
            &source.id,
            kind,
            &state,
        )
        .is_some()
        || !within_interval(&state, interval(source, kind))
    {
        return Ok(None);
    }
    Ok(next_due(source, kind, &state))
}

fn content_bytes_of(payload: &fyrr_core::envelope::ContentPayload) -> u64 {
    payload
        .fragments
        .iter()
        .flat_map(|f| &f.files)
        .map(|f| f.size_bytes)
        .sum()
}

pub(super) struct Pending {
    pub(super) paths: Vec<Path>,
    /// Whether an envelope of the source, of any kind but members, which change
    /// no row, is in the log and no publication applied or rejected it. A
    /// members read or a listing reads no log to tell.
    pub(super) source_pending: bool,
    pub(super) content_paths: Vec<Path>,
    /// Whether no publication took the newest envelope the cursor confirmed.
    pub(super) confirmed_waits: bool,
    pub(super) store: Arc<dyn ObjectStore>,
    content_count: u64,
    content_bytes: u64,
    rewind: Option<(String, u32)>,
}

impl Preparation<'_> {
    pub(super) fn scan(
        &self,
        evidence: &mut CommandEvidence,
        head: &ServingHead,
    ) -> Result<Pending> {
        let mut paths = Vec::new();
        let mut content_paths = Vec::new();
        let mut source_pending = false;
        evidence.refresh(self.config, self.rt, head)?;
        let Snapshot {
            published, index, ..
        } = evidence
            .snapshot
            .as_ref()
            .ok_or(WriterError::PublicationInvalid)?;
        let cursor = self.rt.block_on(self.lease.state())?;
        // What a cursor below the watermark writes would be taken for published.
        if let Some(end) = published.watermark(&self.source.id, self.kind)
            && !(cursor.last.as_ref())
                .is_some_and(|last| last == end || last.sequence > end.sequence)
        {
            return Err(WriterError::CursorBehind);
        }
        let (store, root) = fyrr_reader::storage::namespace_store(self.config)?;
        // Always discover new envelopes; only immutable, fingerprinted bodies are
        // reused. A members read or a listing needs none of them: its cursor holds
        // what it needs of its own, and the chain of the content its provider sees
        // is read by ID.
        let unlisted = matches!(self.kind, SyncKind::Members | SyncKind::Reconcile);
        let objects: Vec<_> = if unlisted {
            Vec::new()
        } else {
            self.rt.block_on(
                store
                    .list(Some(&root.clone().join("envelopes")))
                    .try_collect(),
            )?
        };
        let mut content_count = 0;
        let mut content_bytes = 0;
        // The content of this source, decided once the chain its cursor
        // confirmed is known: (path, ID, previous, bytes, resolved).
        let mut own_content = Vec::new();
        for object in objects {
            let path = object.location;
            let stamp = serde_json::to_string(&(
                object.e_tag.as_ref(),
                object.version.as_ref(),
                object.size,
                object.last_modified,
            ))
            .map_err(|_| WriterError::PublicationInvalid)?;
            let cached: Option<(String, PreparedEnvelope)> =
                index.get(crate::scratch::index::Evidence::Preparation, path.as_ref())?;
            let envelope = if let Some((old, envelope)) = cached {
                if old != stamp {
                    return Err(WriterError::RestoreHistoryIdentityChanged);
                }
                envelope
            } else {
                // One that does not parse is attributed by the chain that names
                // it: the worker of that source fails when it walks it.
                let envelope: PreparedEnvelope = match self
                    .rt
                    .block_on(fyrr_reader::storage::read_contract(store.as_ref(), &path))
                {
                    Ok(envelope) => envelope,
                    Err(fyrr_reader::storage::StorageError::PublicationInvalid) => continue,
                    Err(error) => return Err(error.into()),
                };
                if object.e_tag.is_some() || object.version.is_some() {
                    index.put(
                        crate::scratch::index::Evidence::Preparation,
                        path.as_ref(),
                        &(stamp, &envelope),
                    )?;
                }
                envelope
            };
            let resolved = published.contains(&envelope.envelope_id);
            if envelope.namespace != self.config.namespace.name {
                return Err(WriterError::EnvelopeNamespaceInvalid);
            }
            let bytes = match &envelope.payload {
                EnvelopePayload::Content(payload) => content_bytes_of(payload),
                _ => 0,
            };
            if envelope.source_id == self.source.id && envelope.kind == SyncKind::Content {
                own_content.push((
                    path,
                    envelope.envelope_id,
                    envelope.previous,
                    bytes,
                    resolved,
                ));
                continue;
            }
            if !resolved && envelope.kind == SyncKind::Content {
                content_count += 1;
                content_bytes += bytes;
            }
            if envelope.source_id == self.source.id
                && envelope.kind != SyncKind::Members
                && !resolved
            {
                source_pending = true;
            }
        }
        // Content of this source counts only on the chain from its cursor: an
        // envelope that no cursor write confirmed never publishes.
        if unlisted || own_content.iter().any(|(.., resolved)| !resolved) {
            let state = if self.kind == SyncKind::Content {
                Some(cursor.clone())
            } else {
                match self.rt.block_on(crate::sync_lease::CursorLease::peek(
                    self.config,
                    &self.source.id,
                    SyncKind::Content,
                )) {
                    // A broken content chain holds its content, not another read.
                    Err(WriterError::CursorInvalid) if unlisted => None,
                    state => state?,
                }
            };
            let links: BTreeMap<_, _> = own_content
                .iter()
                .map(|(_, id, previous, ..)| (id.clone(), previous.clone()))
                .collect();
            let mut on_chain = std::collections::BTreeSet::new();
            let mut next = state.and_then(|state| state.last).map(|last| last.id);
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
                let cached: Option<(String, PreparedEnvelope)> =
                    index.get(crate::scratch::index::Evidence::Preparation, path.as_ref())?;
                let envelope = match cached {
                    Some((_, envelope)) => envelope,
                    None => match self.rt.block_on(crate::commit::stored_link(
                        store.as_ref(),
                        &root,
                        &id,
                    )) {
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
                    false,
                ));
                next = envelope.previous;
            }
            for (path, id, _, bytes, resolved) in own_content {
                if resolved || !on_chain.contains(&id) {
                    continue;
                }
                source_pending = true;
                content_count += 1;
                content_bytes += bytes;
                content_paths.push(path.clone());
                if self.kind == SyncKind::Content {
                    paths.push(path);
                }
            }
        }
        Ok(Pending {
            paths,
            source_pending,
            content_paths,
            confirmed_waits: (cursor.last.as_ref())
                .is_some_and(|last| !published.contains(&last.id)),
            store,
            content_count,
            content_bytes,
            rewind: rewind(published, &self.source.id, self.kind, &cursor),
        })
    }

    /// The cursor state, whether the kind is not due, and whether this read
    /// replaces a rejected generation that no complete read has ended.
    pub(super) fn cursor_state(
        &self,
        durable: &Pending,
        due: bool,
    ) -> Result<(CursorState, bool, bool)> {
        let mut state = self.rt.block_on(self.lease.state())?;
        let interval = interval(self.source, self.kind);
        if let Some((id, generation)) = &durable.rewind {
            let (store, root) = fyrr_reader::storage::namespace_store(self.config)?;
            let path = root.join("rejections").join(format!("{id}.json"));
            let marker: RejectionMarker = self
                .rt
                .block_on(fyrr_reader::storage::read_contract(store.as_ref(), &path))?;
            state.cursor = marker.start_cursor;
            state.rejection_generation = generation
                .checked_add(1)
                .ok_or(WriterError::RejectionGenerationOverflow)?;
            self.rt.block_on(self.lease.write(state.clone()))?;
        }
        let replaces = recovering(self.kind, &state);
        if due && durable.rewind.is_none() && !replaces && within_interval(&state, interval) {
            return Ok((state, true, false));
        }
        Ok((state, false, replaces))
    }

    pub(super) fn backpressure(&self, pending: &Pending, full: bool) -> Result<()> {
        if self.kind == SyncKind::Content && !full {
            let count = pending.content_count;
            let bytes = pending.content_bytes;
            if count
                >= self
                    .config
                    .writer
                    .backpressure
                    .max_pending_content_envelopes
                || bytes
                    >= self
                        .config
                        .writer
                        .backpressure
                        .max_pending_content_bytes
                        .as_u64()
            {
                return Err(WriterError::ContentBackpressure);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::scratch::index::Evidence;

    #[test]
    fn command_evidence_discards_bodies_when_head_identity_changes() {
        let (config, root) = crate::lease::tests::local_config("preparation-evidence");
        let rt = tokio::runtime::Runtime::new().unwrap();
        let mut head: ServingHead = serde_json::from_str(include_str!(
            "../../../../../fixtures/contracts/serving-head/head.json"
        ))
        .unwrap();
        head.content = None;
        head.rejected_envelope_ids.clear();
        let mut evidence = CommandEvidence::default();
        evidence.refresh(&config, &rt, &head).unwrap();
        evidence
            .snapshot
            .as_ref()
            .unwrap()
            .index
            .put(Evidence::Preparation, "body", &1)
            .unwrap();
        head.updated_at += chrono::TimeDelta::seconds(1);
        evidence.refresh(&config, &rt, &head).unwrap();
        assert_eq!(
            evidence
                .snapshot
                .as_ref()
                .unwrap()
                .index
                .get::<u64>(Evidence::Preparation, "body")
                .unwrap(),
            Some(1)
        );
        evidence.snapshot.as_ref().unwrap().index.invalidate();
        evidence.refresh(&config, &rt, &head).unwrap();
        assert!(evidence.snapshot.as_ref().unwrap().index.is_valid());
        assert_eq!(
            evidence
                .snapshot
                .as_ref()
                .unwrap()
                .index
                .get::<u64>(Evidence::Preparation, "body")
                .unwrap(),
            None
        );
        head.incarnation.push('x');
        evidence.refresh(&config, &rt, &head).unwrap();
        assert_eq!(
            evidence
                .snapshot
                .as_ref()
                .unwrap()
                .index
                .get::<u64>(Evidence::Preparation, "body")
                .unwrap(),
            None
        );
        drop(evidence);
        let _ = std::fs::remove_dir_all(root);
    }
}
