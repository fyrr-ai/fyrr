//! Content preparation, pending row overlays and per-batch staging.
use super::*;

/// What the earlier batches of this read staged, by root: the revision a staged write
/// leaves, none after a delete or a write without one. The pending summary is read
/// before the provider starts and does not hold them (#915).
#[derive(Default)]
pub(super) struct Staged(BTreeMap<String, Option<String>>);

pub(super) struct RowBudget {
    limited: bool,
    source_rows: u64,
    known_counts: BTreeMap<String, u64>,
}

impl Preparation<'_> {
    pub(super) fn row_budget(
        &self,
        dataset: &Option<Arc<lance::Dataset>>,
        pending: &PendingRevisions,
    ) -> Result<RowBudget> {
        let limited = self.source.row_error.is_some();
        let mut source_rows = if limited {
            if let Some(ds) = dataset.as_deref() {
                self.rt.block_on(ds.count_rows(Some(format!(
                    "source_id={}",
                    fyrr_reader::storage::sql(&self.source.id)
                ))))? as u64
            } else {
                0
            }
        } else {
            0
        };
        let mut known_counts = std::collections::BTreeMap::new();
        if limited {
            // In root order: a count that underflows midway fails as it did.
            let overlay = self.rt.block_on(pending.pending_rows())?;
            let roots: Vec<_> = overlay.iter().map(|(root, _)| root.clone()).collect();
            known_counts =
                self.rt
                    .block_on(source_counts(dataset.as_deref(), &self.source.id, &roots))?;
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

impl Preparation<'_> {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn prepare_batch(
        &self,
        batch: &ConnectorBatch,
        mut changes: Vec<DocumentChange>,
        stats: &mut KindStats,
        state: &mut CursorState,
        base: &Option<BaseHead>,
        dataset: &Option<Arc<lance::Dataset>>,
        revisions: &PendingRevisions,
        cache: &mut WriterEmbedding,
        permission_stream: bool,
        budget: &mut RowBudget,
        staged: &mut Staged,
    ) -> Result<()> {
        let config = self.config;
        let source = self.source;
        let rt = self.rt;
        let lease = self.lease;
        let roots = changes
            .iter()
            .map(|c| c.root_id.clone())
            .collect::<Vec<_>>();
        let (published, known) =
            rt.block_on(revision_views(dataset.as_deref(), revisions, &roots))?;
        for change in &mut changes {
            if change.op == fyrr_core::connector::ChangeOp::Upsert
                && source.retention_days.is_some_and(|days| {
                    change
                        .metadata
                        .as_ref()
                        .and_then(|m| m.updated_at)
                        .is_some_and(|updated| {
                            updated < fyrr_core::clock::now() - chrono::Duration::days(days as i64)
                        })
                })
            {
                change.op = fyrr_core::connector::ChangeOp::Delete;
                change.sections.clear();
                change.metadata = None;
                change.readers.clear();
                change.containers.clear();
                change.attributes.clear();
            }
        }
        // What an upsert follows: what an earlier batch of this read staged, else what
        // is pending or published. A delete expects what it did on main.
        let effective = |root: &str| match staged.0.get(root) {
            Some(revision) => revision.as_ref(),
            None => known.get(root).map(|(revision, _)| revision),
        };
        let mut prepared_changes = Vec::new();
        changes.retain(|change| {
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
        if budget.limited {
            let unknown: Vec<_> = roots
                .iter()
                .filter(|root| !budget.known_counts.contains_key(*root))
                .cloned()
                .collect();
            let counts = rt.block_on(source_counts(dataset.as_deref(), &source.id, &unknown))?;
            for root in unknown {
                budget
                    .known_counts
                    .insert(root.clone(), counts.get(&root).copied().unwrap_or(0));
            }
        }
        for change in &mut changes {
            if change.expected_prior_revision.is_none() {
                change.expected_prior_revision = match change.op {
                    fyrr_core::connector::ChangeOp::Upsert => effective(&change.root_id).cloned(),
                    _ => known.get(&change.root_id).map(|(r, _)| r.clone()),
                };
            }
            if budget.limited && crate::prepare::quarantine_reason(config, source, change).is_none()
            {
                let rows = change
                    .sections
                    .iter()
                    .map(|s| crate::chunk::chunks(&s.text).len() as u64)
                    .sum::<u64>();
                let previous = budget
                    .known_counts
                    .get(&change.root_id)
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
        }
        // What this batch stages, a quarantined change aside, which writes nothing.
        for change in &changes {
            if crate::prepare::quarantine_reason(config, source, change).is_none() {
                let left = match change.op {
                    fyrr_core::connector::ChangeOp::Upsert => change.source_revision.clone(),
                    _ => None,
                };
                staged.0.insert(change.root_id.clone(), left);
            }
        }
        prepared_changes.extend(
            changes
                .into_iter()
                .map(|change| crate::prepare::ContentChange::Write(Box::new(change), None)),
        );
        stats.quarantined += rt.block_on(crate::prepare::content(
            config,
            source,
            batch,
            prepared_changes,
            state,
            lease,
            base.clone(),
            cache,
            permission_stream,
        ))?;
        Ok(())
    }
}
