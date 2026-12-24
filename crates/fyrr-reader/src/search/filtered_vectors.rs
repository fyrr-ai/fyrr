//! Reuse a complete selection of stored vectors for exact distances.
use super::*;
use futures::stream;
use lance::dataset::scanner::Scanner;
use lance::deps::datafusion::{
    arrow::compute::concat_batches,
    common::tree_node::{Transformed, TreeNode},
    physical_plan::{
        ExecutionPlan, ExecutionPlanProperties, SendableRecordBatchStream,
        execution_plan::{ChildrenPropertiesMode, ReplaceChildrenOptions},
        stream::RecordBatchStreamAdapter,
    },
};
use lance::io::exec::{ANNIvfBatchExec, ANNIvfSubIndexExec, KNNVectorDistanceExec};
use lance_datafusion::exec::{LanceExecutionOptions, OneShotExec, execute_plan};
use std::sync::Weak;
use tokio::sync::{OwnedRwLockReadGuard, OwnedRwLockWriteGuard, RwLock, watch};

pub(super) type FilteredVectors = Arc<RwLock<Option<Vectors>>>;

pub(super) struct Vectors {
    publication: Weak<ContentManifest>,
    grant: Weak<RowAddrMask>,
    rows: Arc<RowAddrMask>,
    pub(super) batches: Vec<RecordBatch>,
    // The slot owns the claim until the last read guard releases it.
    claim: tokio::sync::OwnedSemaphorePermit,
}

struct Capture {
    vectors: Vectors,
    remaining: usize,
    slot: OwnedRwLockWriteGuard<Option<Vectors>>,
    // Drop after the slot, on publication, cancellation, error or overflow.
    _done: Option<watch::Sender<()>>,
}

#[derive(Debug)]
pub(super) struct GrantFill {
    publication: Weak<ContentManifest>,
    grant: Weak<RowAddrMask>,
    done: watch::Receiver<()>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum FillAction<T> {
    CheckCache,
    Join(T),
    Scan,
}

fn fill_action<K: Eq, T>(request: K, active: Option<(K, T)>, waited: bool) -> FillAction<T> {
    match active {
        None => FillAction::CheckCache,
        Some((owner, done)) if !waited && owner == request => FillAction::Join(done),
        Some(_) => FillAction::Scan,
    }
}

pub(super) type Replay = OwnedRwLockReadGuard<Option<Vectors>, Vectors>;

// A scan must cover the selected rows exactly once, including when a
// concurrent query holds the cache slot or a batch outgrows its claim.
struct Selection {
    rows: Arc<RowAddrMask>,
    seen: RowAddrTreeMap,
    capture: Option<Capture>,
}

impl Selection {
    fn push(&mut self, batch: &RecordBatch) -> Result<()> {
        let ids = ids(batch)?;
        if ids.null_count() != 0 {
            return Err(SearchResultInvalid);
        }
        for &id in ids.values() {
            if !self.rows.selected(id) {
                return Err(AuthorizationUnavailable);
            }
            if !self.seen.insert(id) {
                return Err(SearchResultInvalid);
            }
        }
        if let Some(capture) = &mut self.capture {
            let bytes = batch.get_array_memory_size().saturating_add(256);
            if bytes > capture.remaining {
                self.capture = None;
            } else {
                capture.remaining -= bytes;
                capture.vectors.batches.push(batch.clone());
            }
        }
        Ok(())
    }

    fn finish(self) -> Result<()> {
        if self.rows.allow_list() != Some(&self.seen) {
            return Err(SearchResultInvalid);
        }
        if let Some(mut complete) = self.capture {
            drop(complete.vectors.claim.split(complete.remaining));
            *complete.slot = Some(complete.vectors);
        }
        Ok(())
    }
}

impl Capture {
    fn record(self, input: SendableRecordBatchStream) -> SendableRecordBatchStream {
        let schema = input.schema();
        let selection = Selection {
            rows: self.vectors.rows.clone(),
            seen: RowAddrTreeMap::new(),
            capture: Some(self),
        };
        let batches = stream::try_unfold(
            (input, Some(selection)),
            |(mut input, mut selection)| async move {
                if let Some(batch) = input.try_next().await? {
                    if let Some(current) = &mut selection
                        && (current.push(&batch).is_err() || current.capture.is_none())
                    {
                        selection = None;
                    }
                    return Ok(Some((batch, (input, selection))));
                }
                // Cache validation is advisory for Lance's own filtered KNN.
                if let Some(complete) = selection {
                    let _ = complete.finish();
                }
                Ok(None)
            },
        );
        Box::pin(RecordBatchStreamAdapter::new(schema, batches))
    }
}

enum Input {
    Replay(Replay),
    Fill(Capture),
}

impl PreparedReader {
    fn matches_vectors(&self, saved: &Vectors) -> bool {
        let rows = self.selected_rows();
        saved.publication.as_ptr() == Arc::as_ptr(&self.manifest)
            && saved.grant.as_ptr() == Arc::as_ptr(self.rows.eligible())
            && (Arc::ptr_eq(&saved.rows, rows) || saved.rows == *rows)
    }

    fn replay_vectors(&self) -> Option<Replay> {
        let read = self
            .namespace
            .vector_slot
            .upgrade()?
            .try_read_owned()
            .ok()?;
        // Compare outside the admissions lock. The old selection may be
        // expensive to compare or drop, and a busy slot never blocks a query.
        OwnedRwLockReadGuard::try_map(read, |v| v.as_ref().filter(|v| self.matches_vectors(v))).ok()
    }

    // Routing depends on the configured capacity, never the permits free
    // right now. Allow for a short batch at each fragment boundary and
    // for Arrow array headers, padding and the batch charge in Selection.
    pub(super) fn grant_scan_fits(&self, eligible: usize) -> Result<bool> {
        let batch = self.flat_scan(None)?.0;
        let batches = eligible
            .div_ceil(batch)
            .saturating_add(self.dataset.manifest().fragments.len())
            .min(eligible);
        let estimate = self
            .vector_bytes(eligible)
            .saturating_add(self.vector_mask_bytes())
            .saturating_add(batches.saturating_mul(1024));
        Ok(estimate <= self.namespace.vector_capacity)
    }

    fn vector_bytes(&self, eligible: usize) -> usize {
        let width = u64::from(self.published().embedding().dimensions)
            * self.published().settings().dense_element.bytes();
        usize::try_from((eligible as u64).saturating_mul(width + 8)).unwrap_or(usize::MAX)
    }

    fn vector_mask_bytes(&self) -> usize {
        row_masks::memory_bound(self.selected_rows()).saturating_mul(2)
    }

    fn vector_input(&self, eligible: usize) -> Option<Input> {
        if let Some(saved) = self.replay_vectors() {
            return Some(Input::Replay(saved));
        }
        let rows = self.selected_rows();
        let masks = self.vector_mask_bytes();
        let limit = self.namespace.vector_capacity;
        if self.vector_bytes(eligible).saturating_add(masks) > limit {
            return None;
        }
        // A single slot can be pinned, for at most half the budget. Rotate
        // the idle selection into it before comparing the second mask.
        let mut slot = self
            .namespace
            .vector_slot
            .upgrade()?
            .try_write_owned()
            .ok()?;
        let was_empty = slot.is_none();
        {
            let mut cache = self.namespace.admission_cache.try_lock().ok()?;
            std::mem::swap(&mut *slot, &mut cache.spare_vectors);
        }
        let mut slot = match OwnedRwLockWriteGuard::try_downgrade_map(slot, |v| {
            v.as_ref().filter(|v| self.matches_vectors(v))
        }) {
            Ok(saved) => return Some(Input::Replay(saved)),
            Err(slot) => slot,
        };
        if !was_empty {
            *slot = None;
        }
        // Reserve only spare subject bytes, under the same lock as admission
        // eviction so its check of reclaimable space remains valid.
        let mut cache = self.namespace.admission_cache.try_lock().ok()?;
        if was_empty {
            // A cancelled fill left the active slot vacant. Keep the spare
            // that we just inspected unless the new claim needs its bytes.
            cache.spare_vectors = slot.take();
        }
        let retired = cache.reclaim_spare(limit);
        let claim = cache
            .budget
            .clone()
            .try_acquire_many_owned(u32::try_from(limit).ok()?);
        drop(cache);
        drop(retired);
        Some(Input::Fill(Capture {
            vectors: Vectors {
                publication: Arc::downgrade(&self.manifest),
                grant: Arc::downgrade(self.rows.eligible()),
                rows: rows.clone(),
                batches: Vec::new(),
                claim: claim.ok()?,
            },
            slot,
            remaining: limit - masks,
            _done: None,
        }))
    }

    // Only unfiltered grants use this rendezvous. Their selected mask is
    // the grant itself. The channel carries no rows, scores or permissions.
    async fn grant_input(&self, eligible: usize) -> Option<Input> {
        debug_assert!(self.current.filter.is_none());
        let mut waited = false;
        loop {
            if let Some(read) = self.replay_vectors() {
                return Some(Input::Replay(read));
            }
            let mut done = {
                let mut active = crate::sync::lock(&self.namespace.vector_fill);
                let key = (
                    Arc::as_ptr(&self.manifest),
                    Arc::as_ptr(self.selected_rows()),
                );
                let pending = active
                    .as_ref()
                    .filter(|f| f.done.has_changed().is_ok())
                    .map(|f| ((f.publication.as_ptr(), f.grant.as_ptr()), &f.done));
                match fill_action(key, pending, waited) {
                    FillAction::Scan => return None,
                    FillAction::Join(done) => done.clone(),
                    FillAction::CheckCache => {
                        // Reserve this turn before checking the slots again.
                        // Never compare masks or release batches under this lock.
                        let (sender, done) = watch::channel(());
                        *active = Some(GrantFill {
                            publication: Arc::downgrade(&self.manifest),
                            grant: Arc::downgrade(self.rows.eligible()),
                            done,
                        });
                        drop(active);
                        let mut input = self.vector_input(eligible)?;
                        if let Input::Fill(capture) = &mut input {
                            capture._done = Some(sender);
                        }
                        return Some(input);
                    }
                }
            };
            // Only the owner holds the sender. Closing it wakes all waiters
            // even on cancellation. Recheck the slot, never wait on a successor.
            let _ = done.changed().await;
            waited = true;
        }
    }

    pub(super) fn can_replay_vectors(&self) -> bool {
        !self.dataset.manifest().uses_stable_row_ids()
            && !self
                .dataset
                .iter_fragments()
                .any(|f| f.deletion_file.is_some())
    }

    /// The cache only saves local reads. A busy slot must not turn an
    /// exact search back into an approximate one.
    pub(super) async fn grant_vectors(
        &self,
        eligible: usize,
    ) -> Result<(
        stream::BoxStream<'static, Result<RecordBatch>>,
        Option<Arc<Replay>>,
    )> {
        let capture = match self.grant_input(eligible).await {
            Some(Input::Replay(read)) => {
                let pin = Arc::new(read);
                let read = pin.clone();
                let n = read.batches.len();
                let batches = stream::iter((0..n).map(move |i| Ok(read.batches[i].clone())));
                return Ok((Box::pin(batches), Some(pin)));
            }
            Some(Input::Fill(capture)) => Some(capture),
            None => None,
        };
        let mut scan = self.dataset.scan();
        scan.project(&["vector"]).map_err(|_| PublicationInvalid)?;
        let batches = scan
            .with_row_id()
            .with_row_id_prefilter(self.selected_rows().as_ref().clone())
            .batch_size(self.flat_scan(None)?.0)
            .batch_readahead(dense::FLAT_READAHEAD)
            .try_into_stream()
            .await
            .map_err(|_| StorageUnavailable)?;
        let selection = Selection {
            rows: self.selected_rows().clone(),
            seen: RowAddrTreeMap::new(),
            capture,
        };
        let input = stream::try_unfold(
            (batches, selection),
            |(mut input, mut selection)| async move {
                if let Some(batch) = input.try_next().await.map_err(|_| StorageUnavailable)? {
                    selection.push(&batch)?;
                    return Ok(Some((batch, (input, selection))));
                }
                selection.finish()?;
                Ok(None)
            },
        );
        Ok((Box::pin(input), None))
    }

    pub(super) async fn filtered_vectors(
        &self,
        scan: &Scanner,
        batch_rows: usize,
        eligible: usize,
    ) -> lance_core::Result<RecordBatch> {
        let options = || LanceExecutionOptions {
            batch_size: Some(batch_rows),
            ..Default::default()
        };
        let plan = scan.create_plan().await?;
        if !self.can_replay_vectors() {
            return collect_plan(plan, options()).await;
        }
        let mut residual = None;
        let mut plan = plan
            .transform_up(|node| {
                let Some(knn) = node.downcast_ref::<KNNVectorDistanceExec>() else {
                    return Ok(Transformed::no(node));
                };
                let schema = knn.input.schema();
                if knn.is_batch
                    || knn.column != "vector"
                    || knn.input.output_partitioning().partition_count() != 1
                    || schema.index_of("_rowid").is_err()
                    || schema.index_of("vector").is_err()
                {
                    return Ok(Transformed::no(node));
                }
                if schema.fields().len() != 2 {
                    if schema.fields().len() == 3 && schema.index_of("root_id").is_ok() {
                        residual = Some(knn.input.clone());
                    }
                    return Ok(Transformed::no(node));
                }
                // Single-vector, unindexed KNN has one distance operator.
                // Keep its exact input, never a partial or approximate branch.
                let batches: SendableRecordBatchStream = match self.vector_input(eligible) {
                    Some(Input::Replay(read)) => {
                        if read.batches.first().is_some_and(|b| b.schema() != schema) {
                            return Ok(Transformed::no(node));
                        }
                        let n = read.batches.len();
                        let stream = stream::iter((0..n).map(move |i| Ok(read.batches[i].clone())));
                        Box::pin(RecordBatchStreamAdapter::new(schema, stream))
                    }
                    Some(Input::Fill(capture)) => {
                        capture.record(execute_plan(knn.input.clone(), options())?)
                    }
                    None => return Ok(Transformed::no(node)),
                };
                Ok(Transformed::yes(node.replace_children(
                    vec![Arc::new(OneShotExec::new(batches))],
                    ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
                )?))
            })?
            .data;
        // Flat KNN masks rows after reading the vectors. A plain scan uses
        // the mask as its row source and still checks the full predicate.
        // Charge its private mask copy without touching either cache slot.
        if let Some(original) = residual
            && clustered(self.selected_rows(), batch_rows)
            && let Some(predicate) = scan.get_expr_filter()?
        {
            if self.current.early {
                // Others are refused for that memory. The request takes it
                // when it runs after its version check.
                return Err(lance_core::Error::not_supported("an early search"));
            }
            let Some(_mask) = self
                .namespace
                .budget
                .try_claim(row_masks::memory_bound(self.selected_rows()) as u64)
            else {
                return collect_plan(plan, options()).await;
            };
            let mut selected = self.dataset.scan();
            selected
                .project(&["root_id", "vector"])?
                .with_row_id()
                .with_row_id_prefilter(self.selected_rows().as_ref().clone())
                .filter_expr(predicate)
                .batch_size(batch_rows)
                .batch_readahead(dense::FLAT_READAHEAD);
            let input = selected.create_plan().await?;
            if input.schema() == original.schema()
                && input.output_partitioning().partition_count() == 1
            {
                plan = plan
                    .transform_up(|node| {
                        if Arc::ptr_eq(&node, &original) {
                            Ok(Transformed::yes(input.clone()))
                        } else {
                            Ok(Transformed::no(node))
                        }
                    })?
                    .data;
                return collect_plan(plan, options()).await;
            }
        }
        collect_plan(plan, options()).await
    }
}

/// Allow one run per full flat batch on average, or a single run in each
/// touched fragment. Reads cannot span fragment boundaries. Lance cannot
/// enumerate runs of a whole-fragment marker, so require a known length.
pub(super) fn clustered(rows: &RowAddrMask, batch_rows: usize) -> bool {
    let count = rows.max_len().and_then(|n| usize::try_from(n).ok());
    let (Some(count), Some(allowed)) = (count, rows.allow_list()) else {
        return false;
    };
    let limit = (count / batch_rows).max(allowed.iter().count());
    count > 0 && allowed.iter_runs().nth(limit).is_none()
}

/// Lance may choose flat KNN even with use_index(true). Inspect the physical
/// plan we execute, with the same batch size as Scanner::try_into_batch.
pub(super) async fn observed_scan(
    scan: &Scanner,
    batch_rows: usize,
    lane: &mut DenseExecution,
) -> lance_core::Result<RecordBatch> {
    let plan = scan.create_plan().await?;
    let indexed = plan.exists(|node| {
        // Lance 15 uses WARP for supported multi-vector indexes. Its plan
        // node lives in a private module, so only its name is public.
        Ok(node.is::<ANNIvfSubIndexExec>()
            || node.is::<ANNIvfBatchExec>()
            || node.name() == "WarpExec")
    })?;
    lane.route = if indexed {
        VectorRoute::Indexed
    } else {
        VectorRoute::ExactFallback
    };
    collect_plan(
        plan,
        LanceExecutionOptions {
            batch_size: Some(batch_rows),
            ..Default::default()
        },
    )
    .await
}

async fn collect_plan(
    plan: Arc<dyn ExecutionPlan>,
    options: LanceExecutionOptions,
) -> lance_core::Result<RecordBatch> {
    let stream = execute_plan(plan, options)?;
    let schema = stream.schema();
    let batches = stream.try_collect::<Vec<_>>().await?;
    Ok(concat_batches(&schema, &batches)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn uncached_batches_must_cover_the_grant_once() {
        let scan = |tail: Vec<Option<u64>>| {
            let mut selection = Selection {
                rows: Arc::new(RowAddrMask::from_allowed((1..=2).collect())),
                seen: RowAddrTreeMap::new(),
                capture: None,
            };
            for ids in [vec![Some(1)], tail] {
                let column: arrow_array::ArrayRef = Arc::new(UInt64Array::from(ids));
                selection.push(&RecordBatch::try_from_iter([("_rowid", column)]).unwrap())?;
            }
            selection.finish()
        };
        assert_eq!(scan(vec![Some(2)]), Ok(()));
        assert_eq!(scan(vec![]), Err(SearchResultInvalid));
        assert_eq!(scan(vec![None]), Err(SearchResultInvalid));
        assert_eq!(scan(vec![Some(1), Some(2)]), Err(SearchResultInvalid));
        assert_eq!(scan(vec![Some(3)]), Err(AuthorizationUnavailable));
    }

    #[test]
    fn a_request_can_only_join_the_original_matching_fill() {
        // The two identities vary independently. At wakeup the slot can
        // be idle (commit or abort), or refilled even by the same grant.
        let keys = [(0, 0), (0, 1), (1, 0), (1, 1)];
        let owners = || std::iter::once(None).chain(keys.map(Some));
        for request in keys {
            for first in owners() {
                for next in owners() {
                    let mut joined = 0;
                    for (turn, owner) in [first, next].into_iter().enumerate() {
                        let action = fill_action(request, owner.map(|key| (key, turn)), joined > 0);
                        match action {
                            FillAction::Join(ticket) => {
                                assert_eq!(ticket, 0);
                                joined += 1;
                            }
                            FillAction::CheckCache => {
                                assert!(owner.is_none());
                                break;
                            }
                            FillAction::Scan => {
                                assert!(owner.is_some());
                                break;
                            }
                        }
                    }
                    assert_eq!(joined, usize::from(first == Some(request)));
                }
            }
        }
    }
}
