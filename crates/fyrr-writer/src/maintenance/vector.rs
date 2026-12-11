//! The vector index step: models, copies and encoding.

use crate::{Result, WriterError};

use super::{
    MODEL_GROWTH, Work, copy_rows, fragment_rows, index_segments, largest_model, rows_within,
    step_budget, step_cost, vector_column,
};
use crate::{commit, lease::LeaseGuard};
use arrow_array::Array;
use futures::{StreamExt, TryStreamExt};
use fyrr_core::config::Config;
use fyrr_core::publication::CommitLineage;
use lance::Dataset;
use lance::index::DatasetIndexExt;
use lance::index::DatasetIndexInternalExt;
use lance::index::optimize::{
    IndexSegmentResult, OptimizeIndexMerge, OptimizeIndexTask, commit_optimize_indices,
    plan_optimize_indices,
};
use lance::index::vector::{StageParams, ivf::build_ivf_model};
use lance::table::format::IndexMetadata;
use lance_index::IndexType;
use lance_index::metrics::NoOpMetricsCollector;
use lance_index::optimize::OptimizeOptions;
use lance_index::progress::NoopIndexBuildProgress;
use lance_index::vector::ivf::builder::recommended_num_partitions;
use std::collections::{BTreeMap, BTreeSet};

/// The newest segment that answers for a fragment, its column and its model: the one Lance
/// encodes the next write against. None for an index without one.
// shortcut: Lance drops a segment once every row it answers for is gone, in the commit that
// deletes them. A model lives only in its segments, so if the rows of the one segment a model
// was trained into are all deleted before another step encodes against it (a run that stopped
// right after training), the model is lost and a later step trains it again (#385).
pub(super) async fn newest_model(
    dataset: &Dataset,
    segments: &[(lance::table::format::IndexMetadata, Vec<u32>)],
) -> lance::Result<
    Option<(
        lance::table::format::IndexMetadata,
        String,
        std::sync::Arc<dyn lance_index::vector::VectorIndex>,
    )>,
> {
    let Some((segment, _)) = segments
        .iter()
        .rev()
        .find(|(_, covered)| !covered.is_empty())
    else {
        return Ok(None);
    };
    let column = dataset
        .schema()
        .field_by_id(segment.fields[0])
        .map(|field| field.name.clone())
        .unwrap_or_default();
    let model = dataset
        .open_vector_index(&column, &segment.uuid, &NoOpMetricsCollector)
        .await?;
    Ok(Some((segment.clone(), column, model)))
}

/// One step of a vector index: its kind and the rows it rewrote (of an encode step, the vectors),
/// 0 if the index is as it should be. A row of a multi-vector attribute counts as the vectors its
/// fragment's data files have room for (`vectors_held`).
///
/// Every segment is encoded against an IVF model, and a write encodes against the model of the
/// newest segment. The model of the first write has the partitions of that write's rows, so an
/// index that grew is searched in partitions far above `dense_partition_rows`, and recall falls.
/// The steps:
///
/// 1. `train`: the vectors the segments index ask for `MODEL_GROWTH` times the partitions of the
///    newest model, or for the largest model whose training fits a step (`largest_model`). The
///    step trains a model of that many partitions on a sample of the whole table and encodes the
///    smallest segment with it, at most half an encode step. The new segment is the newest, so
///    the writes follow the new model.
/// 2. `encode`: a segment has another model than the newest. The step encodes the oldest such
///    segments again against the newest model, at most an encode step, as one new segment.
/// 3. `copy`: every segment has the newest model. The step copies neighbors into one segment of
///    at most `copy_rows`. Of an index larger than an encode step, the largest segment joins only
///    once the others together hold half its rows; until then they are copied into segments of at
///    most twice their rows.
///
/// A step that reaches only part of a segment encodes its first fragments, at least one, and
/// commits the segment again answering for the others. Each step is one Lance version, so a run
/// that stops continues from the table alone. Segments of two models are searched each with its
/// own, so every state in between serves.
pub(super) async fn vector_step(
    config: &Config,
    dataset: &mut Dataset,
    name: &str,
    options: OptimizeOptions,
) -> lance::Result<(&'static str, u64)> {
    let fragments = fragment_rows(dataset);
    let segments = index_segments(&dataset.load_indices().await?, name, &fragments);
    let Some((newest, column, model)) = newest_model(dataset, &segments).await? else {
        return Ok(("copy", 0));
    };
    let dimensions = model.ivf_model().dimension();
    // A row of a multi-vector attribute holds a list, and a step encodes or copies each of its
    // vectors: the budgets below count the vectors of each fragment.
    let settings = &config.namespace.settings;
    let vectors: BTreeMap<u32, u64> = (dataset.manifest().fragments.iter())
        .map(|fragment| {
            let id = crate::narrow_u32(fragment.id);
            let bytes = fyrr_reader::storage::data_bytes(fragment);
            (id, settings.vectors_held(&column, fragments[&id], bytes))
        })
        .collect();
    let encode_rows = |partitions: usize, share: f64| {
        rows_within(
            step_budget(config) * share,
            step_cost(Work::Encode {
                rows: 1,
                models: &[(partitions, dimensions)],
            }),
        )
    };
    // shortcut: a model grows to at most `largest_model` partitions, 4,096 above about 2,250,000
    // vectors of 128 dimensions and about 1,720 of 1,024 dimensions by default; a partition then
    // holds more than twice `dense_partition_rows` above 4,500,000 and 1,900,000 vectors. Train
    // a larger model over several steps when searches of such an index prove slow.
    let largest = largest_model(config, dimensions);
    let current = model.total_partitions();
    let partitions = |vectors: u64| {
        let wanted = recommended_num_partitions(
            crate::narrow_usize(vectors),
            config.namespace.settings.dense_partition_rows as usize,
        )
        .min(largest);
        // A model near the largest grows only by a quarter or more: a step encodes every row again.
        (4 * wanted >= 5 * current && wanted >= (MODEL_GROWTH * current).min(largest))
            .then_some(wanted)
    };
    // The vectors the fragments have room for bound those of the index (a row of a multi-vector
    // attribute holds several), so only their count opens every segment. The vectors are those
    // its segments index, not rows that leave the column null (a segment may still hold some of
    // rows since deleted).
    let mut wanted = partitions(vectors.values().sum());
    if wanted.is_some() {
        let mut indexed = 0;
        for (segment, covered) in &segments {
            if !covered.is_empty() {
                indexed += dataset
                    .open_vector_index(&column, &segment.uuid, &NoOpMetricsCollector)
                    .await?
                    .num_rows();
            }
        }
        wanted = partitions(indexed);
    }
    // shortcut: training runs in the step's process and cannot stop at the deadline. It holds
    // the sample, 4,096 × 64 vectors (1.07 GB of 1,024 dimensions); `step_cost` keeps it within
    // half a step on the measured host.
    let (kind, trained, mut stale, budget) = if let Some(wanted) = wanted {
        let start = std::time::Instant::now();
        let settings = &config.namespace.settings;
        let mut params = commit::vector_index_params(
            0,
            settings.dense_rq_bits,
            settings.dense_partition_rows,
            settings.dense_metric,
        );
        let StageParams::Ivf(ivf) = &mut params.stages[0] else {
            unreachable!("an IVF_RQ index has an IVF stage first");
        };
        ivf.num_partitions = Some(wanted);
        let model = build_ivf_model(
            dataset,
            &column,
            dimensions,
            params.metric_type,
            ivf,
            None,
            std::sync::Arc::new(NoopIndexBuildProgress),
        )
        .await?;
        ivf.centroids = model.centroids.map(std::sync::Arc::new);
        crate::telemetry::index_model_trained(name, wanted, start.elapsed());
        // Training spent up to half the step's main work: the step encodes half as many rows.
        let budget = encode_rows(wanted, 0.5);
        (
            "train",
            Some(params),
            segments.iter().collect::<Vec<_>>(),
            budget,
        )
    } else {
        let mut stale = Vec::new();
        for segment in &segments {
            if segment.0.uuid == newest.uuid || segment.1.is_empty() {
                continue;
            }
            let other = dataset
                .open_vector_index(&column, &segment.0.uuid, &NoOpMetricsCollector)
                .await?;
            if other.ivf_model().centroids_array().map(|c| c.to_data())
                != model.ivf_model().centroids_array().map(|c| c.to_data())
            {
                stale.push(segment);
            }
        }
        let budget = encode_rows(current, 1.0);
        ("encode", None, stale, budget)
    };
    stale.retain(|(_, covered)| !covered.is_empty());
    let rows_of = |covered: &[u32]| covered.iter().map(|id| vectors[id]).sum::<u64>();
    if stale.is_empty() {
        // Neighbors in fragment order, packed by their vectors as Lance packs segments by their
        // rows, and merged directly, as they share the model: the first run of two or more.
        let mut order: Vec<_> = segments.iter().filter(|(_, c)| !c.is_empty()).collect();
        order.sort_by_key(|(_, covered)| covered[0]);
        let sizes: Vec<u64> = order.iter().map(|(_, covered)| rows_of(covered)).collect();
        let largest = sizes.iter().copied().max().unwrap_or(0);
        let others = sizes.iter().sum::<u64>() - largest;
        let run = if 2 * others >= largest || largest + others <= budget {
            largest + others
        } else {
            2 * others
        };
        let limit = copy_rows(config, dimensions).min(run).max(1);
        let mut runs: Vec<(Vec<usize>, u64)> = Vec::new();
        for (at, &size) in sizes.iter().enumerate() {
            match runs.last_mut() {
                Some((members, sum)) if *sum + size <= limit => {
                    members.push(at);
                    *sum += size;
                }
                _ => runs.push((vec![at], size)),
            }
        }
        let Some((members, _)) = runs.into_iter().find(|(members, _)| members.len() > 1) else {
            return Ok(("copy", 0));
        };
        let merge = OptimizeIndexMerge {
            plan_id: newest.uuid,
            read_version: dataset.version().version,
            group: 0,
            old_segments: members.iter().map(|&at| order[at].0.clone()).collect(),
            replaces: Vec::new(),
        };
        let Some(result) = merge.execute(dataset, &[]).await? else {
            return Ok(("copy", 0));
        };
        let rows = (members.iter().flat_map(|&at| &order[at].1))
            .map(|id| fragments[id])
            .sum();
        commit_optimize_indices(dataset, vec![result], &options).await?;
        return Ok(("copy", rows));
    }
    // The step that trained takes the smallest segment, the newest of them, which a later step
    // can copy into the run before it.
    if kind == "train" {
        stale = stale
            .into_iter()
            .rev()
            .min_by_key(|(_, covered)| rows_of(covered))
            .into_iter()
            .collect();
    }
    // Whole segments, oldest first, while they fit the step; of a larger first one, its first
    // fragments.
    // shortcut: a fragment is encoded whole. A compacted one holds at most what `compaction_fits`,
    // half of what a step encodes against the largest model, and a write's one at most
    // 50,000 rows (`write::MAX_ROWS`, within an encode step up to 1,024 dimensions); a wider
    // vector column, or a write of long lists of a multi-vector one, can make one step encode
    // more than its budget (#385).
    let (mut encode, mut replaces, mut rows) = (Vec::new(), Vec::new(), 0u64);
    let mut rest = None;
    for (segment, covered) in stale {
        let more = rows_of(covered);
        if rows + more <= budget {
            encode.extend(covered.iter().copied());
            replaces.push(segment.uuid);
            rows += more;
            continue;
        }
        if replaces.is_empty() {
            let mut taken = 0;
            for id in covered {
                if taken > 0 && rows + vectors[id] > budget {
                    break;
                }
                encode.push(*id);
                rows += vectors[id];
                taken += 1;
            }
            if taken == covered.len() {
                replaces.push(segment.uuid);
            } else {
                let mut left = segment.clone();
                left.fragment_bitmap = Some(covered[taken..].iter().copied().collect());
                rest = Some(left);
            }
        }
        break;
    }
    // A segment none of whose fragments is left answers for nothing: it goes with the step.
    replaces.extend(
        segments
            .iter()
            .filter(|(_, covered)| covered.is_empty())
            .map(|(segment, _)| segment.uuid),
    );
    encode.sort_unstable();
    let read_version = dataset.version().version;
    let mut result = if let Some(params) = trained {
        let segment = dataset
            .create_index_builder(&[column.as_str()], IndexType::Vector, &params)
            .name(name.to_owned())
            .replace(true)
            .fragments(encode)
            .execute_uncommitted()
            .await?;
        IndexSegmentResult {
            plan_id: segment.uuid,
            read_version,
            group: 0,
            segment,
            replaces: Vec::new(),
        }
    } else {
        let task = OptimizeIndexTask {
            plan_id: newest.uuid,
            read_version,
            group: 0,
            fragments: encode,
            reference: newest,
            old_segments: Vec::new(),
            num_indices_to_merge: Some(0),
            enable_partition_rebalancing: false,
            retrain: false,
        };
        let Some(result) = task.execute(dataset).await? else {
            return Ok((kind, 0));
        };
        result
    };
    result.replaces = replaces;
    // The segment with the rest of its fragments comes first, so that the encoded one stays the
    // newest: the one the next write is encoded against.
    let mut results = Vec::new();
    if let Some(left) = rest {
        results.push(IndexSegmentResult {
            plan_id: result.plan_id,
            read_version: result.read_version,
            group: result.group,
            replaces: vec![left.uuid],
            segment: left,
        });
    }
    results.push(result);
    commit_optimize_indices(dataset, results, &options).await?;
    Ok((kind, rows))
}

/// Brings every index up to the rows of `dataset` after a write, a compaction or a purge changed
/// them, in one version: encodes the fragments of an index that no segment answers for
/// (`encode_uncovered`), then appends to each index a segment over its unindexed fragments.
///
/// This is Lance's append (`optimize_indices` with `OptimizeOptions::append()`) planned and
/// committed the same way, with two differences. Its task for a vector index opens every segment
/// of the index, to compare their type and metric, though it encodes against the newest live one
/// only; here the task opens that one alone, and the segments that answer for no fragment go with
/// the new segment, as they do in Lance's append. The type and the metric of a namespace's vector
/// indexes are bound for its life, so its segments cannot differ in them. The planned tasks also
/// run with bounded concurrency (`append_concurrency`) instead of one after another, scaling down
/// to 1 on large writes so overlapping builds do not raise peak memory above a sequential append.
pub(crate) async fn append_indexes(
    config: &Config,
    lease: &LeaseGuard,
    dataset: &mut Dataset,
    work: &mut CommitLineage,
) -> Result<()> {
    encode_uncovered(config, lease, dataset, work).await?;
    let before = dataset.version().version;
    // Boxed, as are the builds in it: Lance's own append is a boxed trait method, and these
    // futures overflow a worker's stack in place.
    let append = Box::pin(append(dataset, |name| {
        vector_column(config, name).is_some()
    }));
    commit::native_step(lease, append, WriterError::IndexBuildFailed).await?;
    commit::record_transaction(dataset, work, before).await
}

/// Maximum number of index-append tasks built at once.
const APPEND_CONCURRENCY: usize = 4;

/// Total unindexed rows across concurrent index-append tasks before concurrency scales down.
/// Small and medium writes run up to `APPEND_CONCURRENCY` index builds in parallel; large writes
/// (including 50,000-row batches and multi-thousand-row commit groups) scale down to 1 so
/// overlapping builds do not raise peak memory above a sequential append.
const APPEND_CONCURRENT_ROW_BUDGET: u64 = 8_192;

/// Concurrency bound for appending `rows` unindexed rows per index: at most `APPEND_CONCURRENCY`,
/// scaled down to 1 once `rows` exceeds `APPEND_CONCURRENT_ROW_BUDGET`.
fn append_concurrency(rows: u64) -> usize {
    if rows == 0 {
        return APPEND_CONCURRENCY;
    }
    crate::narrow_usize((APPEND_CONCURRENT_ROW_BUDGET / rows).clamp(1, APPEND_CONCURRENCY as u64))
}

/// Runs `tasks` with at most `limit` in flight at once, returning their outputs in input order
/// and stopping on the first error.
async fn run_bounded<T, R, E, F, Fut>(
    tasks: impl IntoIterator<Item = T>,
    limit: usize,
    f: F,
) -> std::result::Result<Vec<R>, E>
where
    F: Fn(T) -> Fut,
    Fut: std::future::Future<Output = std::result::Result<R, E>>,
{
    let limit = limit.max(1);
    let mut indexed: Vec<(usize, R)> = futures::stream::iter(tasks.into_iter().enumerate())
        .map(|(at, task)| {
            let fut = f(task);
            async move { Ok((at, fut.await?)) }
        })
        .buffer_unordered(limit)
        .try_collect()
        .await?;
    indexed.sort_unstable_by_key(|(at, _)| *at);
    Ok(indexed.into_iter().map(|(_, value)| value).collect())
}

/// The append of `append_indexes`; `vector` tells a vector index by its name.
async fn append(dataset: &mut Dataset, vector: impl Fn(&str) -> bool) -> lance::Result<()> {
    let options = OptimizeOptions::append();
    let plan = plan_optimize_indices(dataset, &options).await?;
    let fragments = fragment_rows(dataset);
    let read: &Dataset = dataset;
    let max_task_rows = plan
        .tasks
        .iter()
        .map(|task| {
            task.fragments
                .iter()
                .filter_map(|id| fragments.get(id).copied())
                .sum::<u64>()
        })
        .max()
        .unwrap_or(0);
    let concurrency = append_concurrency(max_task_rows);
    let tasks: Vec<_> = plan
        .tasks
        .into_iter()
        .map(|task| encoded_alone(vector(&task.reference.name), task, &fragments))
        .collect();
    let built: Vec<_> = run_bounded(tasks, concurrency, |(task, dormant)| async move {
        let mut result = Box::pin(task.execute(read)).await?;
        if let Some(result) = result.as_mut() {
            result
                .replaces
                .extend(dormant.iter().map(|segment| segment.uuid));
        }
        Ok::<_, lance::Error>(result)
    })
    .await?
    .into_iter()
    .flatten()
    .collect();
    let mut merged = Vec::with_capacity(plan.merges.len());
    for merge in &plan.merges {
        merged.extend(Box::pin(merge.execute(read, &built)).await?);
    }
    commit_optimize_indices(dataset, merged, &options).await
}

/// A vector index's task with no segment to open but its reference, the newest segment that
/// answers for a fragment, and the segments that answer for none, which the new segment replaces.
/// Any other task is left as planned: a scalar index's, and a vector index's that Lance trains
/// rather than appends to (a segment of only its definition, or no segment that answers for a
/// fragment).
fn encoded_alone(
    vector: bool,
    mut task: OptimizeIndexTask,
    fragments: &BTreeMap<u32, u64>,
) -> (OptimizeIndexTask, Vec<IndexMetadata>) {
    if !vector || task.old_segments.iter().any(definition_only) {
        return (task, Vec::new());
    }
    // As Lance's `partition_dormant_vector_segments` on a table with no fragment reuse history.
    let (live, dormant): (Vec<_>, Vec<_>) = task.old_segments.iter().partition(|segment| {
        segment.fragment_bitmap.as_ref().is_none_or(|bitmap| {
            bitmap.is_empty() || bitmap.iter().any(|id| fragments.contains_key(&id))
        })
    });
    let Some(reference) = live.last() else {
        return (task, Vec::new());
    };
    task.reference = (*reference).clone();
    let dormant = dormant.into_iter().cloned().collect();
    task.old_segments = Vec::new();
    (task, dormant)
}

/// As Lance's `is_definition_only_segment`: no files, and a bitmap of no fragment.
fn definition_only(segment: &IndexMetadata) -> bool {
    segment.files.as_ref().is_none_or(Vec::is_empty)
        && segment
            .fragment_bitmap
            .as_ref()
            .is_some_and(|bitmap| bitmap.is_empty())
}

/// Encodes every fragment of a vector index whose segments answer for none against the model of
/// the newest of them, one version each. A compaction that rewrites, or a write that removes,
/// every fragment an index answers for leaves it so (Lance's Update keeps one such segment).
/// Lance's append would train a new model instead, sized by the rows of the table: for a column
/// that few rows hold, more partitions than it has vectors, which fails every later attempt.
async fn encode_uncovered(
    config: &Config,
    lease: &LeaseGuard,
    dataset: &mut Dataset,
    work: &mut CommitLineage,
) -> Result<()> {
    let fragments = fragment_rows(dataset);
    let indices = dataset
        .load_indices()
        .await
        .map_err(|_| WriterError::IndexBuildFailed)?;
    let names: BTreeSet<_> = indices
        .iter()
        .map(|segment| segment.name.as_str())
        .filter(|name| vector_column(config, name).is_some())
        .collect();
    for name in names {
        let segments = index_segments(&indices, name, &fragments);
        let Some((reference, _)) = segments.last() else {
            continue;
        };
        if fragments.is_empty() || segments.iter().any(|(_, covered)| !covered.is_empty()) {
            continue;
        }
        let task = OptimizeIndexTask {
            plan_id: reference.uuid,
            read_version: dataset.version().version,
            group: 0,
            fragments: fragments.keys().copied().collect(),
            reference: reference.clone(),
            old_segments: Vec::new(),
            num_indices_to_merge: Some(0),
            enable_partition_rebalancing: false,
            retrain: false,
        };
        let replaces = segments.iter().map(|(segment, _)| segment.uuid).collect();
        let before = dataset.version().version;
        let encode = async {
            let Some(mut result) = task.execute(dataset).await? else {
                return Ok(());
            };
            result.replaces = replaces;
            commit_optimize_indices(dataset, vec![result], &OptimizeOptions::append()).await
        };
        commit::native_step(lease, encode, WriterError::IndexBuildFailed).await?;
        commit::record_transaction(dataset, work, before).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A segment of `vector_idx` built at `version`, answering for `fragments`.
    fn segment(version: u64, fragments: &[u32]) -> IndexMetadata {
        IndexMetadata {
            uuid: Default::default(),
            fields: vec![0],
            covering_fields: Vec::new(),
            name: "vector_idx".to_owned(),
            dataset_version: version,
            fragment_bitmap: Some(fragments.iter().copied().collect()),
            index_details: None,
            index_version: 0,
            created_at: None,
            base_id: None,
            files: Some(Vec::new()),
            clustering_id: None,
            metadata: Default::default(),
        }
    }

    /// The task Lance plans for an index of `segments`: every one of them to open, and the newest
    /// as its reference.
    fn planned(segments: Vec<IndexMetadata>) -> OptimizeIndexTask {
        OptimizeIndexTask {
            plan_id: Default::default(),
            read_version: 9,
            group: 0,
            fragments: vec![4],
            reference: segments.last().unwrap().clone(),
            old_segments: segments,
            num_indices_to_merge: Some(0),
            enable_partition_rebalancing: false,
            retrain: false,
        }
    }

    /// A compaction that rewrites the one fragment of the newest vector segment, as a
    /// maintenance step does (no remap), leaves that segment answering for none. The append
    /// encodes the rewritten fragment against the older segment and replaces the dead one, in
    /// one version, as Lance's own append does.
    #[tokio::test]
    async fn an_append_after_a_rewrite_replaces_the_segment_that_answers_for_none() {
        use arrow_array::RecordBatchIterator;
        use arrow_array::{FixedSizeListArray, Float32Array, Int32Array, RecordBatch};
        use arrow_schema::{DataType, Field, Schema};
        use lance::dataset::optimize::{CompactionOptions, plan_compaction};
        use lance::dataset::transaction::{Operation, RewriteGroup};
        use std::sync::Arc;
        let root = std::env::temp_dir().join(format!(
            "fyrr-append-{}-{}",
            std::process::id(),
            fyrr_core::clock::now().timestamp_micros()
        ));
        let uri = root.to_str().unwrap().to_owned();
        let item = Arc::new(Field::new("item", DataType::Float32, true));
        let schema = Arc::new(Schema::new(vec![
            Field::new("n", DataType::Int32, false),
            Field::new("vector", DataType::FixedSizeList(item.clone(), 8), false),
        ]));
        // A fragment of 64 rows, numbered from `first`.
        let rows = |first: i32| {
            let numbers = Int32Array::from_iter_values(first..first + 64);
            let values = (0..64 * 8).map(|i| ((first * 8 + i) as f32).sin());
            let vectors = FixedSizeListArray::try_new(
                item.clone(),
                8,
                Arc::new(Float32Array::from_iter_values(values)),
                None,
            )
            .unwrap();
            let batch =
                RecordBatch::try_new(schema.clone(), vec![Arc::new(numbers), Arc::new(vectors)]);
            RecordBatchIterator::new([batch], schema.clone())
        };
        let mut dataset = Dataset::write(rows(0), uri.as_str(), None).await.unwrap();
        let params = commit::vector_index_params(64, 1, 32, Default::default());
        let name = Some("vector_idx".to_owned());
        dataset
            .create_index(&["vector"], IndexType::Vector, name, &params, true)
            .await
            .unwrap();
        dataset
            .create_index(
                &["n"],
                IndexType::BTree,
                Some("n_idx".to_owned()),
                &lance_index::scalar::ScalarIndexParams::default(),
                true,
            )
            .await
            .unwrap();
        dataset.append(rows(64), None).await.unwrap();
        append(&mut dataset, |name| name == "vector_idx")
            .await
            .unwrap();
        let segments = |dataset: Dataset| async move {
            let indices = dataset.load_indices().await.unwrap();
            let fragments = fragment_rows(&dataset);
            index_segments(&indices, "vector_idx", &fragments)
        };
        let before = segments(dataset.clone()).await;
        assert_eq!(before.len(), 2);
        // One row gone from the second fragment, so that the compaction rewrites it alone.
        dataset.delete("n = 64").await.unwrap();
        let options = CompactionOptions {
            materialize_deletions: true,
            materialize_deletions_threshold: 0.0,
            defer_index_remap: true,
            excluded_fragment_ids: vec![0],
            ..Default::default()
        };
        let mut groups = Vec::new();
        for task in plan_compaction(&dataset, &options)
            .await
            .unwrap()
            .compaction_tasks()
        {
            let rewritten = task.execute(&dataset).await.unwrap();
            groups.push(RewriteGroup {
                old_fragments: rewritten.original_fragments,
                new_fragments: rewritten.new_fragments,
            });
        }
        assert_eq!(groups.len(), 1);
        let operation = Operation::Rewrite {
            groups,
            rewritten_indices: Vec::new(),
            frag_reuse_index: None,
        };
        let read = Some(dataset.version().version);
        let session = dataset.session();
        dataset = Dataset::commit(uri.as_str(), operation, read, None, None, session, false)
            .await
            .unwrap();
        let rewritten = segments(dataset.clone()).await;
        assert!(rewritten[1].1.is_empty(), "{rewritten:?}");
        let version = dataset.version().version;
        append(&mut dataset, |name| name == "vector_idx")
            .await
            .unwrap();
        assert_eq!(dataset.version().version, version + 1);
        let after = segments(dataset.clone()).await;
        let uuids: Vec<_> = after.iter().map(|(segment, _)| segment.uuid).collect();
        assert_eq!(uuids.len(), 2, "{after:?}");
        assert_eq!(uuids[0], before[0].0.uuid);
        assert!(!uuids.contains(&before[1].0.uuid));
        assert!(
            after.iter().all(|(_, covered)| !covered.is_empty()),
            "{after:?}"
        );
        // Every row left answers through the index alone, the deleted one not.
        let query = Float32Array::from_iter_values((0..8).map(|i| (i as f32).cos()));
        let mut scan = dataset.scan();
        scan.nearest("vector", &query, 256)
            .unwrap()
            .minimum_nprobes(16)
            .fast_search();
        scan.project(&["n"]).unwrap();
        let found = scan.try_into_batch().await.unwrap();
        let numbers = found.column_by_name("n").unwrap();
        let numbers = numbers.as_any().downcast_ref::<Int32Array>().unwrap();
        let mut numbers = numbers.values().to_vec();
        numbers.sort_unstable();
        assert_eq!(numbers, (0..128).filter(|&n| n != 64).collect::<Vec<_>>());
        // An append with nothing left to add commits no version and keeps the segments.
        append(&mut dataset, |name| name == "vector_idx")
            .await
            .unwrap();
        assert_eq!(dataset.version().version, version + 1);
        let again = segments(dataset.clone()).await;
        let kept: Vec<_> = again.iter().map(|(segment, _)| segment.uuid).collect();
        assert_eq!(kept, uuids);
        std::fs::remove_dir_all(root).unwrap();
    }

    fn versions(segments: &[IndexMetadata]) -> Vec<u64> {
        segments
            .iter()
            .map(|segment| segment.dataset_version)
            .collect()
    }

    /// The newest segment answers for no fragment that is left: the task encodes against the
    /// newest one that does, opens no other, and its result replaces the ones that answer for
    /// none, as Lance's append does. A segment with files and a bitmap of no fragment is live, as
    /// in Lance's `partition_dormant_vector_segments`.
    #[test]
    fn a_vector_task_encodes_against_the_newest_live_segment_and_replaces_the_dead_ones() {
        let fragments = BTreeMap::from([(0, 1), (1, 1), (4, 1)]);
        let empty = IndexMetadata {
            files: Some(vec![lance::table::format::IndexFile {
                path: "auxiliary.idx".to_owned(),
                size_bytes: 1,
                file_metadata_size_bytes: None,
            }]),
            ..segment(5, &[])
        };
        let segments = vec![
            segment(1, &[0]),
            segment(2, &[2]),
            segment(3, &[1]),
            empty,
            segment(6, &[3]),
        ];
        let (task, dormant) = encoded_alone(true, planned(segments), &fragments);
        assert_eq!(task.reference.dataset_version, 5);
        assert!(task.old_segments.is_empty());
        assert_eq!(versions(&dormant), [2, 6]);
    }

    /// A scalar index's task, one with a segment of only its definition (Lance trains it), and
    /// one whose segments all answer for none (Lance rebuilds it) are left as planned.
    #[test]
    fn other_tasks_are_left_as_planned() {
        let fragments = BTreeMap::from([(0, 1), (4, 1)]);
        let live = || vec![segment(1, &[0]), segment(2, &[3])];
        let mut defined = live();
        defined.push(IndexMetadata {
            files: None,
            ..segment(3, &[])
        });
        let dead = vec![segment(1, &[2]), segment(2, &[3])];
        for (vector, segments) in [(false, live()), (true, defined), (true, dead)] {
            let task = planned(segments);
            let (alone, dormant) = encoded_alone(vector, task.clone(), &fragments);
            assert_eq!(alone, task);
            assert!(dormant.is_empty());
        }
    }

    /// `run_bounded` overlaps up to `limit` tasks without head-of-line blocking, returns outputs
    /// in input order regardless of completion order, and stops promptly on the first error.
    #[tokio::test]
    async fn run_bounded_caps_concurrency_preserves_order_and_propagates_errors() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::sync::{mpsc, oneshot};

        const LIMIT: usize = 3;
        const TASKS: usize = 6;
        let (started_tx, mut started_rx) = mpsc::unbounded_channel();
        let mut gates = Vec::with_capacity(TASKS);
        let mut items = Vec::with_capacity(TASKS);
        for id in 0..TASKS {
            let (tx, rx) = oneshot::channel::<()>();
            gates.push(Some(tx));
            items.push((id, rx));
        }
        let active = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let run = run_bounded(items, LIMIT, {
            let started_tx = started_tx.clone();
            let active = active.clone();
            let peak = peak.clone();
            move |(id, rx)| {
                let started_tx = started_tx.clone();
                let active = active.clone();
                let peak = peak.clone();
                async move {
                    let now = active.fetch_add(1, Ordering::SeqCst) + 1;
                    peak.fetch_max(now, Ordering::SeqCst);
                    started_tx.send(id).unwrap();
                    let _ = rx.await;
                    active.fetch_sub(1, Ordering::SeqCst);
                    Ok::<usize, &'static str>(id * 10)
                }
            }
        });
        let drive = async move {
            let mut started = Vec::new();
            for _ in 0..LIMIT {
                started.push(started_rx.recv().await.unwrap());
            }
            tokio::task::yield_now().await;
            assert!(
                started_rx.try_recv().is_err(),
                "must not start more than {LIMIT} tasks at once"
            );
            assert_eq!(peak.load(Ordering::SeqCst), LIMIT);
            // Release a later task first: a new task starts even while task 0 is still blocked.
            for release in [2, 1, 3] {
                gates[release].take().unwrap().send(()).unwrap();
                started.push(started_rx.recv().await.unwrap());
            }
            assert_eq!(started.len(), TASKS);
            for release in [5, 4, 0] {
                gates[release].take().unwrap().send(()).unwrap();
            }
            peak.load(Ordering::SeqCst)
        };
        let (outputs, observed_peak) =
            tokio::time::timeout(std::time::Duration::from_secs(5), async {
                tokio::join!(run, drive)
            })
            .await
            .expect("tasks must make concurrent progress without head-of-line blocking");
        assert_eq!(outputs.unwrap(), vec![0, 10, 20, 30, 40, 50]);
        assert_eq!(observed_peak, LIMIT);

        // An error in a later task fails promptly even while an earlier task stays pending.
        let started_err = Arc::new(AtomicUsize::new(0));
        let err = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            run_bounded(0usize..5, 2, {
                let started_err = started_err.clone();
                move |id| {
                    let started_err = started_err.clone();
                    async move {
                        started_err.fetch_add(1, Ordering::SeqCst);
                        if id == 1 {
                            return Err("boom");
                        }
                        std::future::pending::<()>().await;
                        Ok(id)
                    }
                }
            }),
        )
        .await
        .expect("error must propagate without waiting for earlier pending tasks");
        assert_eq!(err, Err("boom"));
        assert_eq!(started_err.load(Ordering::SeqCst), 2);

        // Row-bounded concurrency: full concurrency on small/medium writes, 1 on large writes.
        for (rows, expected) in [
            (0, APPEND_CONCURRENCY),
            (1, APPEND_CONCURRENCY),
            (1_000, APPEND_CONCURRENCY),
            (2_048, APPEND_CONCURRENCY),
            (2_500, 3),
            (4_096, 2),
            (8_192, 1),
            (50_000, 1),
        ] {
            assert_eq!(append_concurrency(rows), expected, "rows={rows}");
        }
    }
}
