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
    pub(super) step: Option<pre_index::Step<'a>>,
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
        let processed = match &stage.step {
            Some(step) => {
                revisions
                    .processed(dataset.as_deref(), &roots, &step.fingerprint)
                    .await?
            }
            None => BTreeMap::new(),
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
            if context.refresh
                && change.expected_prior_revision.as_deref() == Some(callbacks::REFRESH)
            {
                change.expected_prior_revision = effective(&change.root_id).cloned();
            }
            if let Some(step) = &stage.step
                && change.op == fyrr_core::connector::ChangeOp::Upsert
            {
                let prior = step
                    .seen
                    .get(&change.root_id)
                    .map_or_else(|| processed.get(&change.root_id), |r| r.as_ref());
                if prior.is_none() || prior != change.source_revision.as_ref() {
                    return true;
                }
                // A skipped or pending document has no published rows to confirm.
                if effective(&change.root_id) != prior
                    || published.get(&change.root_id).map(|(r, _)| r) != prior
                {
                    return false;
                }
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
                    pre_index: stage.step.as_ref().map(|step| step.fingerprint.clone()),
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
        // Each root occurs once per batch. Check the limit before paying for
        // vectors, then account only for the rows that make it onto each page.
        let project = |budget: &RowBudget, total: u64, root: &str, rows: u64| {
            let previous = budget
                .known_counts
                .get(root)
                .or_else(|| counts.get(root))
                .copied()
                .unwrap_or(0);
            total
                .checked_sub(previous)
                .and_then(|n| n.checked_add(rows))
                .filter(|&n| source.row_error.is_none_or(|max| n <= max))
                .ok_or(WriterError::SourceRowLimit)
        };
        let mut complete = true;
        for mut change in changes {
            let follows = effective(&change.root_id).cloned();
            match &change.expected_prior_revision {
                None => change.expected_prior_revision = follows,
                Some(stated) if Some(stated) != follows.as_ref() => {
                    refused.insert(change.root_id.clone());
                }
                Some(_) => {}
            }
            // Judged as it is written, with the prior revision it follows.
            let verdict = match &stage.step {
                Some(step) => {
                    let can_flush = stats.batches > 1 || !prepared_changes.is_empty();
                    match step.apply(&mut change, can_flush).await {
                        pre_index::Decision::Index => None,
                        pre_index::Decision::Quarantine(reason) => Some(reason),
                        pre_index::Decision::Defer => {
                            // Roots are distinct. Keep any later deletes.
                            complete = false;
                            continue;
                        }
                    }
                }
                None => None,
            };
            let mut judged = crate::prepare::Judged::new(config, source, change);
            if verdict.is_some() {
                judged.verdict = verdict;
            }
            prepared_changes.push(crate::prepare::ContentChange::Write(judged, None));
        }
        if !complete && prepared_changes.is_empty() {
            return Err(WriterError::PreIndexTimeout);
        }
        let check_limit = |changes: &[crate::prepare::ContentChange]| {
            let mut projected = budget.source_rows;
            for change in changes {
                if let crate::prepare::ContentChange::Write(judged, _) = change
                    && judged.verdict.is_none()
                {
                    let rows = judged
                        .change
                        .sections
                        .iter()
                        .map(|s| crate::chunk::chunks(&s.text).len() as u64)
                        .sum();
                    projected = project(budget, projected, &judged.change.root_id, rows)?;
                }
            }
            Ok::<_, WriterError>(())
        };
        if budget.limited && check_limit(&prepared_changes).is_err() {
            // A previous scan may already have quarantined one of these texts.
            // Only consult the local cache early when the batch would not fit.
            for change in &mut prepared_changes {
                let texts = crate::prepare::section_texts(config, std::slice::from_ref(change));
                if cache.has_cached_refusal(&texts).await?
                    && let crate::prepare::ContentChange::Write(judged, _) = change
                {
                    judged.verdict = Some(WriterError::EmbeddingTextRefused.as_str());
                }
            }
            check_limit(&prepared_changes)?;
        }
        stats.quarantined += crate::prepare::content(
            config,
            source,
            batch,
            prepared_changes,
            state,
            lease,
            base.clone(),
            dataset.as_deref(),
            cache,
            permission_stream,
            complete,
            |page| {
                for entry in &page.quarantined {
                    *stats
                        .quarantine_entries
                        .entry(entry.reason.clone())
                        .or_default() += 1;
                    if entry.reason == WriterError::EmbeddingTextRefused.as_str() {
                        *stats.embedding_text_refused.get_or_insert(0) += 1;
                    }
                }
                // Follow only staged intents, including a refusal's tombstone.
                for doc in &page.documents {
                    if revisions::presence_only(doc) {
                        continue;
                    }
                    let root = &doc.root_id;
                    if let Some(step) = &mut stage.step {
                        step.seen.insert(
                            root.clone(),
                            doc.pre_index
                                .as_ref()
                                .and(doc.source_revision.as_ref())
                                .cloned(),
                        );
                    }
                    if budget.limited {
                        let rows = u64::from(doc.records);
                        budget.source_rows = project(budget, budget.source_rows, root, rows)?;
                        budget.known_counts.insert(root.clone(), rows);
                    }
                    let Some(staged) = staged.as_mut() else {
                        continue;
                    };
                    if refused.contains(root) || staged.unknown.contains(root) {
                        continue;
                    }
                    match doc.intent {
                        DocumentIntent::Replace
                            if !staged.left.contains_key(root) && !known.contains_key(root) =>
                        {
                            staged.unknown.insert(root.clone());
                        }
                        _ if self.revision_orders => continue,
                        DocumentIntent::Replace => {
                            staged
                                .left
                                .insert(root.clone(), doc.source_revision.clone());
                        }
                        _ => {
                            staged.left.insert(root.clone(), None);
                        }
                    }
                }
                Ok(())
            },
        )
        .await?;
        if !complete {
            // The staged prefix follows normal publication rules. The next
            // read starts at the same cursor and reuses these decisions.
            return Err(WriterError::PreIndexTimeout);
        }
        // The last page has confirmed this batch's cursor under the lease.
        if stats.cursor_advanced && config.writer.serve.metrics_listen.is_some() {
            crate::worker::Progress::Saved.send(self.kind);
        }
        Ok(())
    }
}
