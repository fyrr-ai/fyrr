//! Content preparation, pending row overlays and per-batch staging.
use super::*;

/// What the earlier batches of this read staged, by root: the revision a staged write
/// leaves, none after a delete or a write without one. The pending summary is read
/// before the provider starts and does not hold them.
///
/// Only a provider without revision orders uses `left` to make its last change win.
/// For ordered changes only the commit knows which ones apply. With retention,
/// `unknown` still tracks new roots that a later batch may need to delete.
///
/// A root of which no revision is known follows what is pending or published for the
/// rest of the read once it writes it: the commit keeps a purged document that nobody
/// may read purged, which leaves it none, and only the commit sees that.
#[derive(Default)]
pub(super) struct Staged {
    left: BTreeMap<String, Option<String>>,
    unknown: std::collections::BTreeSet<String>,
}

pub(super) struct RowBudget {
    limited: bool,
    source_rows: u64,
    known_counts: BTreeMap<String, u64>,
}

impl Preparation<'_> {
    pub(super) async fn row_budget(
        &self,
        dataset: &Option<Arc<lance::Dataset>>,
        pending: &PendingRevisions,
    ) -> Result<RowBudget> {
        let limited = self.source.row_error.is_some();
        let mut source_rows = if limited {
            if let Some(ds) = dataset.as_deref() {
                ds.count_rows(Some(format!(
                    "source_id={}",
                    fyrr_storage::sql(&self.source.id)
                )))
                .await? as u64
            } else {
                0
            }
        } else {
            0
        };
        let mut known_counts = std::collections::BTreeMap::new();
        if limited {
            // In root order: a count that underflows midway fails as it did.
            let overlay = pending.pending_rows().await?;
            let roots: Vec<_> = overlay.iter().map(|(root, _)| root.clone()).collect();
            known_counts = source_counts(dataset.as_deref(), &self.source.id, &roots).await?;
            for (root, rows) in overlay {
                let previous = known_counts.insert(root, rows).unwrap_or(0);
                source_rows = source_rows
                    .checked_sub(previous)
                    .and_then(|n| n.checked_add(rows))
                    .ok_or(WriterError::SourceRowLimit)?;
            }
        }
        Ok(RowBudget {
            limited,
            source_rows,
            known_counts,
        })
    }
}

/// What a content read stages its batches with: the pinned dataset and the
/// pending revisions the changes are compared with, the embedding cache, the
/// row budget of the source, and what its earlier batches staged.
pub(super) struct ContentStage<'a> {
    pub(super) dataset: &'a Option<Arc<lance::Dataset>>,
    pub(super) revisions: &'a PendingRevisions,
    pub(super) cache: &'a mut WriterEmbedding,
    pub(super) budget: RowBudget,
    pub(super) staged: Option<Staged>,
}

impl Preparation<'_> {
    pub(super) async fn prepare_batch(
        &self,
        batch: &ConnectorBatch,
        mut changes: Vec<DocumentChange>,
        stats: &mut KindStats,
        state: &mut CursorState,
        context: ReadContext<'_>,
        stage: &mut ContentStage<'_>,
    ) -> Result<()> {
        let (base, permission_stream) = (context.base, context.permission_stream);
        let (dataset, revisions) = (stage.dataset, stage.revisions);
        let (cache, budget, staged) = (&mut *stage.cache, &mut stage.budget, &mut stage.staged);
        let config = self.config;
        let source = self.source;
        let lease = self.lease;
        // This is a namespace mismatch, not a document to quarantine and acknowledge.
        if config.embedding.omitted
            && changes
                .iter()
                .flat_map(|change| &change.sections)
                .any(|s| s.vector.is_some())
        {
            return Err(WriterError::NamespaceHasNoVectors);
        }
        let roots = changes
            .iter()
            .map(|c| c.root_id.clone())
            .collect::<Vec<_>>();
        // A provider that declares no revision order and states one breaks its
        // declaration: the batch fails before it is written.
        if !self.revision_orders && changes.iter().any(|c| c.revision_order.is_some()) {
            return Err(WriterError::BatchInvalid);
        }
        let (published, known, counts) =
            revision_views_and_counts(dataset.as_deref(), revisions, &roots).await?;
        // What a change follows: what an earlier batch of this read staged, else what is
        // pending or published.
        let effective = |root: &str| match staged.as_ref().and_then(|s| s.left.get(root)) {
            Some(revision) => revision.as_ref(),
            None => known.get(root).map(|(revision, _)| revision),
        };
        let mut check_markers = Vec::new();
        let mut prepared_changes = Vec::new();
        changes.retain_mut(|change| {
            if change.op == fyrr_core::connector::ChangeOp::Upsert
                && source.retention_days.is_some_and(|days| {
                    change
                        .metadata
                        .as_ref()
                        .and_then(|m| m.updated_at)
                        .is_some_and(|updated| {
                            fyrr_core::clock::now() - updated
                                > chrono::Duration::days(i64::from(days))
                        })
                })
            {
                // Snapshot providers offer expired roots again after deletion.
                // Keep the first publication and any delete that could advance
                // the revision order or supersede an earlier write.
                let root = &change.root_id;
                if base.is_some()
                    && change.revision_order.is_none()
                    && !context.pending.source_pending
                    && !counts.contains_key(root)
                    && effective(root).is_none()
                    && !staged.as_ref().is_some_and(|s| s.unknown.contains(root))
                {
                    if source.permissions == fyrr_core::config::PermissionsMode::Fixed {
                        return false;
                    }
                    check_markers.push(root.clone());
                }
                change.op = fyrr_core::connector::ChangeOp::Delete;
                change.sections.clear();
                change.metadata = None;
                change.readers.clear();
                change.containers.clear();
                change.attributes.clear();
            }
            let unchanged = change.op == fyrr_core::connector::ChangeOp::Upsert
                && change.source_revision.as_ref().is_some_and(|revision| {
                    published
                        .get(&change.root_id)
                        .is_some_and(|(old, _)| old == revision)
                        // A pending or staged replacement or delete can change
                        // the published revision before this intent applies.
                        // Restoring it requires rows, not just presence.
                        && effective(&change.root_id) == Some(revision)
                });
            if unchanged {
                prepared_changes.push(crate::prepare::ContentChange::Present(EnvelopeDocument {
                    root_id: change.root_id.clone(),
                    intent: DocumentIntent::Replace,
                    source_revision: change.source_revision.clone(),
                    revision_order: change.revision_order,
                    expected_prior_revision: change.source_revision.clone(),
                    permission_revision: change.permission_revision.clone(),
                    records: 0,
                    patch: None,
                    condition: None,
                }));
            }
            !unchanged
        });
        // A permission grant can precede content or follow a delete. Only
        // inspect markers for expired roots with no content to delete.
        if !check_markers.is_empty()
            && let Some(dataset) = dataset
        {
            let (markers, _) = crate::apply::content_state(
                dataset,
                &source.id,
                &check_markers,
                &Default::default(),
            )
            .await?;
            let missing = check_markers
                .into_iter()
                .collect::<std::collections::BTreeSet<_>>();
            // The first delete records an explicit empty permission statement.
            // Only a tombstone that still holds it makes the delete redundant.
            let cleared = Some(crate::apply::PermissionState::default());
            changes.retain(|change| {
                !missing.contains(&change.root_id)
                    || markers
                        .get(&change.root_id)
                        .is_none_or(|state| !state.deleted || state.permission != cleared)
            });
        }
        if changes.is_empty()
            && prepared_changes.is_empty()
            && base.is_some()
            && source.retention_days.is_some()
            && !context.replaces_rejection
        {
            // The completed read saves its cursor even without a content envelope.
            state.cursor = Some(batch.cursor.end.clone());
            return Ok(());
        }
        // Whether the commit takes each change as it follows: one whose provider states
        // another prior revision is refused there, and stages nothing.
        let mut refused = std::collections::BTreeSet::new();
        let mut judged = Vec::with_capacity(changes.len());
        for (at, mut change) in changes.into_iter().enumerate() {
            let follows = effective(&change.root_id).cloned();
            match &change.expected_prior_revision {
                None => change.expected_prior_revision = follows,
                Some(stated) if Some(stated) != follows.as_ref() => {
                    refused.insert(at);
                }
                Some(_) => {}
            }
            // Judged as it is written, with the prior revision it follows.
            let crate::prepare::Judged { change, verdict } =
                crate::prepare::Judged::new(config, source, change);
            if budget.limited && verdict.is_none() {
                let rows = change
                    .sections
                    .iter()
                    .map(|s| crate::chunk::chunks(&s.text).len() as u64)
                    .sum::<u64>();
                // Of a root that neither waits nor was written by this read, its rows in
                // the same pinned version: what `source_counts` would count.
                let previous = budget
                    .known_counts
                    .get(&change.root_id)
                    .or_else(|| counts.get(&change.root_id))
                    .copied()
                    .unwrap_or(0);
                let projected = budget
                    .source_rows
                    .checked_sub(previous)
                    .and_then(|n| n.checked_add(rows))
                    .ok_or(WriterError::SourceRowLimit)?;
                if source.row_error.is_some_and(|max| projected > max) {
                    return Err(WriterError::SourceRowLimit);
                }
                budget.known_counts.insert(change.root_id.clone(), rows);
                budget.source_rows = projected;
            }
            judged.push(crate::prepare::Judged { change, verdict });
        }
        // What this batch stages: not a quarantined change, which writes nothing, nor one
        // the commit refuses.
        for (at, crate::prepare::Judged { change, verdict }) in judged.iter().enumerate() {
            let Some(staged) = staged.as_mut() else {
                break;
            };
            let root = &change.root_id;
            if refused.contains(&at) || staged.unknown.contains(root) || verdict.is_some() {
                continue;
            }
            match change.op {
                fyrr_core::connector::ChangeOp::Upsert
                    if !staged.left.contains_key(root) && !known.contains_key(root) =>
                {
                    staged.unknown.insert(root.clone());
                }
                _ if self.revision_orders => continue,
                fyrr_core::connector::ChangeOp::Upsert => {
                    staged
                        .left
                        .insert(root.clone(), change.source_revision.clone());
                }
                _ => {
                    staged.left.insert(root.clone(), None);
                }
            }
        }
        prepared_changes.extend(
            judged
                .into_iter()
                .map(|change| crate::prepare::ContentChange::Write(change, None)),
        );
        stats.quarantined += crate::prepare::content(
            config,
            source,
            batch,
            prepared_changes,
            state,
            lease,
            base.clone(),
            cache,
            permission_stream,
        )
        .await?;
        Ok(())
    }
}
