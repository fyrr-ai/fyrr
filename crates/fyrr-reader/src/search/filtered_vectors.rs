//! Limit vector reads for filtered flat searches. Lance still computes
//! distances, breaks ties and loads the winning keys for each query.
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
use tokio::sync::{OwnedRwLockReadGuard, OwnedRwLockWriteGuard, RwLock};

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
    seen: RowAddrTreeMap,
    slot: OwnedRwLockWriteGuard<Option<Vectors>>,
}

impl Capture {
    fn push(&mut self, batch: &RecordBatch) -> bool {
        let bytes = batch.get_array_memory_size().saturating_add(256);
        if bytes > self.remaining
            || !ids(batch).is_ok_and(|ids| {
                ids.null_count() == 0
                    && ids
                        .values()
                        .iter()
                        .all(|&id| self.vectors.rows.selected(id) && self.seen.insert(id))
            })
        {
            return false;
        }
        self.remaining -= bytes;
        self.vectors.batches.push(batch.clone());
        true
    }

    fn record(self, input: SendableRecordBatchStream) -> SendableRecordBatchStream {
        let schema = input.schema();
        let batches =
            stream::try_unfold((input, Some(self)), |(mut input, mut capture)| async move {
                if let Some(batch) = input.try_next().await? {
                    if let Some(current) = &mut capture
                        && !current.push(&batch)
                    {
                        capture = None;
                    }
                    return Ok(Some((batch, (input, capture))));
                }
                // A failed or interrupted scan cannot publish a partial selection.
                if let Some(mut complete) = capture
                    && complete.vectors.rows.allow_list() == Some(&complete.seen)
                {
                    drop(complete.vectors.claim.split(complete.remaining));
                    *complete.slot = Some(complete.vectors);
                }
                Ok(None)
            });
        Box::pin(RecordBatchStreamAdapter::new(schema, batches))
    }
}

enum Input {
    Replay(OwnedRwLockReadGuard<Option<Vectors>, Vectors>),
    Fill(Capture),
}

impl PreparedReader {
    fn vector_input(&self, eligible: usize) -> Option<Input> {
        let rows = self.selected_rows();
        let publication = Arc::downgrade(&self.manifest);
        let grant = Arc::downgrade(self.rows.eligible());
        let (slot, limit) = {
            let cache = self.namespace.admission_cache.try_lock().ok()?;
            (cache.vectors.clone(), cache.max_bytes / 2)
        };
        // Compare outside the admissions lock. The old selection may be
        // expensive to compare or drop, and a busy slot never blocks a query.
        let matches = |saved: &Vectors| {
            saved.publication.ptr_eq(&publication)
                && saved.grant.ptr_eq(&grant)
                && saved.rows == *rows
        };
        if let Ok(saved) = OwnedRwLockReadGuard::try_map(slot.clone().try_read_owned().ok()?, |v| {
            v.as_ref().filter(|v| matches(v))
        }) {
            return Some(Input::Replay(saved));
        }
        let width = self.published().embedding().dimensions as usize
            * usize::try_from(self.published().settings().dense_element.bytes()).ok()?;
        let masks = row_masks::memory_bound(rows).saturating_mul(2);
        let bytes = eligible.saturating_mul(width + 8).saturating_add(masks);
        if bytes > limit {
            return None;
        }
        // A single slot can be pinned, for at most half the budget. Rotate
        // the idle selection into it before comparing the second mask.
        let mut slot = slot.try_write_owned().ok()?;
        {
            let mut cache = self.namespace.admission_cache.try_lock().ok()?;
            std::mem::swap(&mut *slot, &mut cache.spare_vectors);
        }
        let mut slot = match OwnedRwLockWriteGuard::try_downgrade_map(slot, |v| {
            v.as_ref().filter(|v| matches(v))
        }) {
            Ok(saved) => return Some(Input::Replay(saved)),
            Err(slot) => slot,
        };
        *slot = None;
        // Reserve only spare subject bytes, under the same lock as admission
        // eviction so its check of reclaimable space remains valid.
        let mut cache = self.namespace.admission_cache.try_lock().ok()?;
        let retired = cache.reclaim_spare(limit);
        let claim = cache
            .budget
            .clone()
            .try_acquire_many_owned(u32::try_from(limit).ok()?);
        drop(cache);
        drop(retired);
        Some(Input::Fill(Capture {
            vectors: Vectors {
                publication,
                grant,
                rows: rows.clone(),
                batches: Vec::new(),
                claim: claim.ok()?,
            },
            slot,
            remaining: limit - masks,
            seen: RowAddrTreeMap::new(),
        }))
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
        if self.dataset.manifest().uses_stable_row_ids()
            || self
                .dataset
                .iter_fragments()
                .any(|f| f.deletion_file.is_some())
        {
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
            && let Some(_mask) = self
                .namespace
                .budget
                .try_claim(row_masks::memory_bound(self.selected_rows()) as u64)
        {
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
