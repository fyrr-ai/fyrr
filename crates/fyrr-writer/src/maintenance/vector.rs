//! The vector index step: models, copies and encoding.

mod reads;
pub(crate) use reads::partition_count;

use crate::{Result, WriterError};

use super::{
    MODEL_GROWTH, Work, copy_rows, fragment_rows, index_segments, largest_model, rows_within,
    step_budget, step_cost, vector_column,
};
use crate::{commit, lease::LeaseGuard};
use arrow_array::Array;
use futures::{StreamExt, stream::FuturesUnordered};
use fyrr_core::config::Config;
use fyrr_core::publication::CommitLineage;
use lance::Dataset;
use lance::index::DatasetIndexExt;
use lance::index::DatasetIndexInternalExt;
use lance::index::optimize::{
    IndexSegmentResult, OptimizeIndexMerge, OptimizeIndexTask, plan_optimize_indices,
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
// right after training), the model is lost and a later step trains it again.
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
        .map_or_default(|field| field.name.clone());
    let model = dataset
        .open_vector_index(&column, &segment.uuid, &NoOpMetricsCollector)
        .await?;
    Ok(Some((segment.clone(), column, model)))
}

/// Opens each live segment other than `newest` at most once (with bounded
/// concurrency) to collect its indexed row count and whether its IVF centroids
/// differ from `newest`, preserving manifest order.
async fn inspect_other_segments<'a>(
    dataset: &Dataset,
    column: &str,
    segments: &'a [(IndexMetadata, Vec<u32>)],
    newest: &IndexMetadata,
    model: &dyn lance_index::vector::VectorIndex,
) -> lance::Result<Vec<(&'a (IndexMetadata, Vec<u32>), u64, bool)>> {
    let newest_centroids = model.ivf_model().centroids_array().map(|c| c.to_data());
    let mut pending: Vec<(usize, &'a (IndexMetadata, Vec<u32>))> = segments
        .iter()
        .enumerate()
        .filter(|(_, (segment, covered))| !covered.is_empty() && segment.uuid != newest.uuid)
        .collect();
    pending.reverse();
    let mut in_flight = FuturesUnordered::new();
    let mut results = Vec::with_capacity(pending.len());
    loop {
        while in_flight.len() < SEGMENT_OPEN_CONCURRENCY {
            let Some((pos, segment)) = pending.pop() else {
                break;
            };
            let ref_centroids = &newest_centroids;
            in_flight.push(async move {
                let other = dataset
                    .open_vector_index(column, &segment.0.uuid, &NoOpMetricsCollector)
                    .await?;
                let num_rows = other.num_rows();
                let stale =
                    other.ivf_model().centroids_array().map(|c| c.to_data()) != *ref_centroids;
                Ok::<_, lance::Error>((pos, segment, num_rows, stale))
            });
        }
        let Some(res) = in_flight.next().await else {
            break;
        };
        results.push(res?);
    }
    results.sort_unstable_by_key(|(pos, _, _, _)| *pos);
    Ok(results
        .into_iter()
        .map(|(_, segment, num_rows, stale)| (segment, num_rows, stale))
        .collect())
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
            let bytes = fyrr_storage::data_bytes(fragment);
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
    // Inspect every live segment other than `newest` at most once (with bounded
    // concurrency): the single pass yields both the indexed vector count (for
    // rows that do not leave the column null) and which segments still use an
    // older IVF model, avoiding a second open pass when `partitions(sum)` is
    // `Some` and `partitions(indexed)` is `None`.
    let inspected =
        inspect_other_segments(dataset, &column, &segments, &newest, model.as_ref()).await?;
    let mut wanted = partitions(vectors.values().sum());
    if wanted.is_some() {
        let indexed = model.num_rows() + inspected.iter().map(|(_, rows, _)| *rows).sum::<u64>();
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
        let stale: Vec<_> = inspected
            .into_iter()
            .filter_map(|(segment, _, stale)| stale.then_some(segment))
            .collect();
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
        reads::commit(dataset, vec![result], &options).await?;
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
    // more than its budget.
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
    reads::commit(dataset, results, &options).await?;
    Ok((kind, rows))
}

/// Brings every index up to the rows of `dataset` after a write, a compaction or a purge changed
/// them, in one version: encodes the fragments of an index that no segment answers for
/// (`encode_uncovered`), then appends to each index a segment over its unindexed fragments.
///
/// This is Lance's append (`optimize_indices` with `OptimizeOptions::append()`) planned and
/// committed the same way, with two differences. Its task for an index opens every segment of
/// the index, one after another, to compare their types (and a vector index's metrics), though
/// it builds against the newest one only (the newest live one for a vector index); here the task
/// opens that one alone (`encoded_alone`), and the vector segments that answer for no fragment go
/// with the new segment, as they do in Lance's append. The kind of an index and the metric of a
/// namespace's vector indexes are bound for the life of the index, so its segments cannot differ
/// in them. The planned tasks also run with bounded concurrency (`append_concurrency`) instead of
/// one after another, scaling down to 1 on large writes so overlapping builds do not raise peak
/// memory above a sequential append.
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
    let append = Box::pin(append(
        dataset,
        |name| vector_column(config, name),
        Some(&config.namespace.settings),
    ));
    commit::native_step(lease, append, WriterError::IndexBuildFailed).await?;
    commit::record_transaction(dataset, work, before).await
}

/// Maximum number of index-append tasks built at once.
const APPEND_CONCURRENCY: usize = 4;
/// Maximum number of vector segments opened concurrently during `vector_step`
/// inspection, bounding in-flight centroid memory and worker load.
const SEGMENT_OPEN_CONCURRENCY: usize = APPEND_CONCURRENCY;

/// Total unindexed rows across concurrent index-append tasks before concurrency scales down.
/// Small and medium writes run up to `APPEND_CONCURRENCY` index builds in parallel; large writes
/// (including 50,000-row batches and multi-thousand-row commit groups) scale down to 1 so
/// overlapping builds do not raise peak memory above a sequential append.
const APPEND_CONCURRENT_ROW_BUDGET: u64 = 8_192;

/// Concurrency bound for appending `rows` unindexed work units per index: at most
/// `APPEND_CONCURRENCY`, scaling down to `1` once `rows` exceeds
/// `APPEND_CONCURRENT_ROW_BUDGET / 2` (4,096).
fn append_concurrency(rows: u64) -> usize {
    if rows == 0 {
        return APPEND_CONCURRENCY;
    }
    crate::narrow_usize((APPEND_CONCURRENT_ROW_BUDGET / rows).clamp(1, APPEND_CONCURRENCY as u64))
}

/// Manifest fragment statistics used to bound concurrent index appends without
/// performing storage reads.
#[derive(Debug, Clone, Copy)]
struct FragmentBudget {
    /// Live row count (`None` when the manifest omits row-count metadata).
    rows: Option<u64>,
    /// Data-file byte size used by `PersistedSettings::vectors_held` for
    /// multi-vector attributes.
    data_bytes: u64,
}

/// Scheduling constraints for one index-append task.
#[derive(Debug, Clone, PartialEq, Eq)]
struct TaskConstraint {
    /// Column field IDs read by the task. Tasks that overlap in any field are
    /// serialized so concurrent cold-cache scans never duplicate column-metadata
    /// `GET`s (Lance `load_indexed_column_infos` is not single-flight).
    fields: Vec<i32>,
    /// Whether the task builds an inverted/full-text index. At most one FTS
    /// build runs at a time so Lance's spawned tokenization workers
    /// (`LANCE_FTS_NUM_SHARDS = threads / 2`) cannot occupy every Tokio worker
    /// thread and delay lease renewals.
    fts: bool,
}

/// Whether `segment` is an inverted/full-text index (or an unrecognized scalar
/// segment without `index_details`, treated conservatively as inverted).
fn is_inverted(segment: &IndexMetadata, is_vector: bool) -> bool {
    !is_vector
        && segment
            .index_details
            .as_ref()
            .is_none_or(|details| details.type_url.ends_with("InvertedIndexDetails"))
}

/// Whether `segment` is a full-text segment of the legacy format, which Lance's append rebuilds
/// from the whole column (`requires_old_data`), replacing every segment: one without the
/// `metadata.lance` that Lance's loader takes the current format by, or with no list of files to
/// tell. Its `index_version` does not tell: current segments of some formats have 0 too.
fn legacy_inverted(segment: &IndexMetadata, is_vector: bool) -> bool {
    is_inverted(segment, is_vector)
        && segment.files.as_ref().is_none_or(|files| {
            !files
                .iter()
                .any(|file| file.path == lance_index::scalar::inverted::METADATA_FILE)
        })
}

fn task_constraint(task: &OptimizeIndexTask, is_vector: bool) -> TaskConstraint {
    TaskConstraint {
        fields: task.reference.fields.clone(),
        fts: is_inverted(&task.reference, is_vector),
    }
}

fn fragment_budgets(dataset: &Dataset) -> BTreeMap<u32, FragmentBudget> {
    dataset
        .manifest()
        .fragments
        .iter()
        .map(|fragment| {
            (
                crate::narrow_u32(fragment.id),
                FragmentBudget {
                    rows: fragment.num_rows().map(|n| n as u64),
                    data_bytes: fyrr_storage::data_bytes(fragment),
                },
            )
        })
        .collect()
}

/// Computes the concurrency cap for `tasks` from manifest fragment statistics.
///
/// An empty plan returns `1`. Any unknown fragment row count (`None` or missing
/// fragment ID) falls back to `1` conservatively. Tasks that scan the whole
/// table (`retrain`, initial definition-only training, or a legacy inverted
/// index whose `requires_old_data` triggers a full rebuild) are charged every
/// manifest fragment; vector tasks charge
/// `vectors_held` when namespace settings are supplied so multi-vector list
/// columns stay within the same memory budget.
fn plan_concurrency<'a>(
    tasks: &[OptimizeIndexTask],
    fragments: &BTreeMap<u32, FragmentBudget>,
    vector_col: impl Fn(&str) -> Option<&'a str>,
    settings: Option<&fyrr_core::config::PersistedSettings>,
) -> usize {
    if tasks.is_empty() {
        return 1;
    }
    let total_rows: Option<u64> = fragments
        .values()
        .try_fold(0u64, |acc, frag| frag.rows.map(|n| acc.saturating_add(n)));
    let mut max_work = 0u64;
    for task in tasks {
        let vcol = vector_col(&task.reference.name);
        let full_table = task.retrain
            || task.old_segments.iter().any(definition_only)
            || legacy_inverted(&task.reference, vcol.is_some());
        let work = if full_table {
            if let (Some(col), Some(settings)) = (vcol, settings) {
                fragments.values().try_fold(0u64, |acc, frag| {
                    frag.rows.map(|rows| {
                        acc.saturating_add(settings.vectors_held(col, rows, frag.data_bytes))
                    })
                })
            } else {
                total_rows
            }
        } else {
            task.fragments.iter().try_fold(0u64, |acc, id| {
                let frag = fragments.get(id)?;
                let rows = frag.rows?;
                let units = match (vcol, settings) {
                    (Some(col), Some(settings)) => {
                        settings.vectors_held(col, rows, frag.data_bytes)
                    }
                    _ => rows,
                };
                Some(acc.saturating_add(units))
            })
        };
        let Some(work) = work else {
            return 1;
        };
        max_work = max_work.max(work);
    }
    append_concurrency(max_work)
}

/// Runs `tasks` with at most `limit` in flight at once while respecting each
/// task's `TaskConstraint` (at most one FTS build and disjoint column fields
/// in flight), without head-of-line blocking non-conflicting tasks. Returns
/// outputs in input order and stops on the first error.
async fn run_scheduled<T, R, E, C, F, Fut>(
    tasks: impl IntoIterator<Item = T>,
    limit: usize,
    constraint: C,
    f: F,
) -> std::result::Result<Vec<R>, E>
where
    C: Fn(&T) -> TaskConstraint,
    F: Fn(T) -> Fut,
    Fut: std::future::Future<Output = std::result::Result<R, E>>,
{
    let limit = limit.max(1);
    let mut pending: Vec<(usize, TaskConstraint, T)> = tasks
        .into_iter()
        .enumerate()
        .map(|(at, task)| (at, constraint(&task), task))
        .collect();
    let mut outputs: Vec<(usize, R)> = Vec::with_capacity(pending.len());
    let mut in_flight: FuturesUnordered<_> = FuturesUnordered::new();
    let mut active_fields: BTreeSet<i32> = BTreeSet::new();
    let mut active_fts = false;

    loop {
        while in_flight.len() < limit {
            let next = pending.iter().position(|(_, c, _)| {
                let fts_ok = !c.fts || !active_fts;
                let fields_ok = if c.fields.is_empty() {
                    in_flight.is_empty()
                } else {
                    c.fields.iter().all(|id| !active_fields.contains(id))
                };
                fts_ok && fields_ok
            });
            let Some(pos) = next else {
                break;
            };
            let (at, c, task) = pending.remove(pos);
            if c.fts {
                active_fts = true;
            }
            for &id in &c.fields {
                active_fields.insert(id);
            }
            let fut = f(task);
            in_flight.push(async move {
                let res = fut.await;
                (at, c, res)
            });
        }

        let Some((at, c, res)) = in_flight.next().await else {
            debug_assert!(pending.is_empty());
            break;
        };
        if c.fts {
            active_fts = false;
        }
        for &id in &c.fields {
            active_fields.remove(&id);
        }
        outputs.push((at, res?));
    }

    outputs.sort_unstable_by_key(|(at, _)| *at);
    Ok(outputs.into_iter().map(|(_, value)| value).collect())
}

/// The append of `append_indexes`; `vector_col` resolves a vector index name
/// to its column.
async fn append<'a>(
    dataset: &mut Dataset,
    vector_col: impl Fn(&str) -> Option<&'a str>,
    settings: Option<&fyrr_core::config::PersistedSettings>,
) -> lance::Result<()> {
    let options = OptimizeOptions::append();
    let plan = plan_optimize_indices(dataset, &options).await?;
    let budgets = fragment_budgets(dataset);
    let fragments = fragment_rows(dataset);
    let stable_row_ids = dataset.manifest().uses_stable_row_ids();
    let concurrency = plan_concurrency(&plan.tasks, &budgets, &vector_col, settings);
    let read: &Dataset = dataset;
    let tasks: Vec<_> = plan
        .tasks
        .into_iter()
        .map(|task| {
            let is_vector = vector_col(&task.reference.name).is_some();
            let constraint = task_constraint(&task, is_vector);
            let (task, dormant) = encoded_alone(is_vector, stable_row_ids, task, &fragments);
            (constraint, task, dormant)
        })
        .collect();
    let built: Vec<_> = run_scheduled(
        tasks,
        concurrency,
        |(constraint, _, _)| constraint.clone(),
        |(_, task, dormant)| async move {
            let mut result = Box::pin(task.execute(read)).await?;
            if let Some(result) = result.as_mut() {
                result
                    .replaces
                    .extend(dormant.iter().map(|segment| segment.uuid));
            }
            Ok::<_, lance::Error>(result)
        },
    )
    .await?
    .into_iter()
    .flatten()
    .collect();
    let mut merged = Vec::with_capacity(plan.merges.len());
    for merge in &plan.merges {
        merged.extend(Box::pin(merge.execute(read, &built)).await?);
    }
    reads::commit(dataset, merged, &options).await
}

/// A task with no segment to open but its reference, and the segments the new segment replaces
/// without opening them.
///
/// A scalar or full-text index's append selects no old segment (`num_indices_to_merge` of 0) and
/// builds against its newest segment, the planned reference, alone: the task Lance's split plan
/// (`max_rows_per_task`) gives it, which replaces nothing. Left as planned: under stable row ids,
/// where Lance folds the segments that still store row ids into the build, and an index with a
/// legacy full-text segment (`legacy_inverted`), which Lance rebuilds whole, replacing every
/// segment.
///
/// A vector index's task gets the newest segment that answers for a fragment as its reference,
/// and the segments that answer for none are replaced. Left as planned: a vector index's task
/// that Lance trains rather than appends to (a segment of only its definition, or no segment that
/// answers for a fragment).
fn encoded_alone(
    vector: bool,
    stable_row_ids: bool,
    mut task: OptimizeIndexTask,
    fragments: &BTreeMap<u32, u64>,
) -> (OptimizeIndexTask, Vec<IndexMetadata>) {
    if !vector {
        if task.num_indices_to_merge == Some(0)
            && !stable_row_ids
            && !task
                .old_segments
                .iter()
                .any(|segment| legacy_inverted(segment, false))
        {
            task.old_segments = Vec::new();
        }
        return (task, Vec::new());
    }
    if task.old_segments.iter().any(definition_only) {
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
            reads::commit(dataset, vec![result], &OptimizeOptions::append()).await
        };
        commit::native_step(lease, encode, WriterError::IndexBuildFailed).await?;
        commit::record_transaction(dataset, work, before).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Counts the reads of each index segment's files, by `<uuid>/<file>` under `_indices/`.
    #[derive(Debug)]
    struct CountOpens(std::sync::Arc<std::sync::Mutex<BTreeMap<String, usize>>>);

    impl lance::io::WrappingObjectStore for CountOpens {
        fn wrap(
            &self,
            _storage_prefix: &str,
            original: std::sync::Arc<dyn object_store::ObjectStore>,
        ) -> std::sync::Arc<dyn object_store::ObjectStore> {
            let counts = self.0.clone();
            std::sync::Arc::new(fyrr_storage::hooked::Hooked::new(original).on_get(
                move |inner, path, options| {
                    let counts = counts.clone();
                    async move {
                        if let Some((_, file)) = path.as_ref().split_once("_indices/") {
                            *counts.lock().unwrap().entry(file.to_owned()).or_default() += 1;
                        }
                        inner.get_opts(&path, options).await
                    }
                },
            ))
        }

        fn wrap_paginated(
            &self,
            _storage_prefix: &str,
            _original: std::sync::Arc<dyn object_store::list::PaginatedListStore>,
        ) -> Option<std::sync::Arc<dyn object_store::list::PaginatedListStore>> {
            None
        }
    }

    /// The reads of each segment's `index.idx`, by segment.
    fn index_file_reads(
        counts: &std::sync::Mutex<BTreeMap<String, usize>>,
    ) -> BTreeMap<String, usize> {
        counts
            .lock()
            .unwrap()
            .iter()
            .filter_map(|(file, n)| Some((file.strip_suffix("/index.idx")?.to_owned(), *n)))
            .collect()
    }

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
        let vector_col = |name: &str| (name == "vector_idx").then_some("vector");
        append(&mut dataset, vector_col, None).await.unwrap();
        let segments_for = |dataset: Dataset, index: &'static str| async move {
            let indices = dataset.load_indices().await.unwrap();
            let fragments = fragment_rows(&dataset);
            index_segments(&indices, index, &fragments)
        };
        let covered_fragments = |segs: &[(IndexMetadata, Vec<u32>)]| -> BTreeSet<u32> {
            segs.iter()
                .flat_map(|(_, covered)| covered.iter().copied())
                .collect()
        };
        let live_ids =
            |dataset: &Dataset| -> BTreeSet<u32> { fragment_rows(dataset).into_keys().collect() };
        let before = segments_for(dataset.clone(), "vector_idx").await;
        assert_eq!(before.len(), 2);
        let n_before = segments_for(dataset.clone(), "n_idx").await;
        assert_eq!(covered_fragments(&n_before), live_ids(&dataset));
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
        let rewritten = segments_for(dataset.clone(), "vector_idx").await;
        assert!(rewritten[1].1.is_empty(), "{rewritten:?}");
        let version = dataset.version().version;
        append(&mut dataset, vector_col, None).await.unwrap();
        assert_eq!(dataset.version().version, version + 1);
        let after = segments_for(dataset.clone(), "vector_idx").await;
        let uuids: Vec<_> = after.iter().map(|(segment, _)| segment.uuid).collect();
        assert_eq!(uuids.len(), 2, "{after:?}");
        assert_eq!(uuids[0], before[0].0.uuid);
        assert!(!uuids.contains(&before[1].0.uuid));
        assert!(
            after.iter().all(|(_, covered)| !covered.is_empty()),
            "{after:?}"
        );
        let n_after = segments_for(dataset.clone(), "n_idx").await;
        assert_eq!(covered_fragments(&n_after), live_ids(&dataset));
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
        append(&mut dataset, vector_col, None).await.unwrap();
        assert_eq!(dataset.version().version, version + 1);
        let again = segments_for(dataset.clone(), "vector_idx").await;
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
        let (task, dormant) = encoded_alone(true, false, planned(segments), &fragments);
        assert_eq!(task.reference.dataset_version, 5);
        assert!(task.old_segments.is_empty());
        assert_eq!(versions(&dormant), [2, 6]);
    }

    /// A scalar or full-text index's task builds against its reference alone and replaces
    /// nothing, as in Lance's split plan. Left as planned: such a task under stable row ids or
    /// with a legacy full-text segment (no `metadata.lance`, as `segment` makes), a vector index's
    /// with a segment of only its definition (Lance trains it), and one whose segments all answer
    /// for none (Lance rebuilds it).
    #[test]
    fn a_scalar_task_opens_its_reference_alone_and_other_tasks_are_left_as_planned() {
        let fragments = BTreeMap::from([(0, 1), (4, 1)]);
        let current = |version| IndexMetadata {
            files: Some(vec![lance::table::format::IndexFile {
                path: "metadata.lance".to_owned(),
                size_bytes: 1,
                file_metadata_size_bytes: None,
            }]),
            ..segment(version, &[0])
        };
        let scalar = planned(vec![current(1), current(2), current(3)]);
        let (alone, dormant) = encoded_alone(false, false, scalar.clone(), &fragments);
        assert!(alone.old_segments.is_empty());
        assert!(dormant.is_empty());
        assert_eq!(
            OptimizeIndexTask {
                old_segments: scalar.old_segments.clone(),
                ..alone
            },
            scalar
        );
        let live = || vec![segment(1, &[0]), segment(2, &[3])];
        let mut defined = live();
        defined.push(IndexMetadata {
            files: None,
            ..segment(3, &[])
        });
        let dead = vec![segment(1, &[2]), segment(2, &[3])];
        let legacy = vec![segment(1, &[0]), current(2)];
        for (vector, stable, segments) in [
            (false, true, scalar.old_segments.clone()),
            (false, false, legacy),
            (true, false, defined),
            (true, false, dead),
        ] {
            let task = planned(segments);
            let (alone, dormant) = encoded_alone(vector, stable, task.clone(), &fragments);
            assert_eq!(alone, task);
            assert!(dormant.is_empty());
        }
    }

    /// `run_scheduled` overlaps up to `limit` non-conflicting tasks without
    /// head-of-line blocking, serializes FTS tasks and tasks sharing a column
    /// field, restores input order, stops promptly on the first error, and
    /// `plan_concurrency` bounds large, unknown, full-rebuild, and multi-vector
    /// plans conservatively.
    #[tokio::test]
    async fn run_scheduled_caps_concurrency_serializes_conflicts_and_bounds_plan() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::sync::{mpsc, oneshot};

        let tc = |fields: &[i32], fts| TaskConstraint {
            fields: fields.to_vec(),
            fts,
        };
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
        let run = run_scheduled(items, LIMIT, |(id, _)| tc(&[*id as i32], false), {
            let (started_tx, active, peak) = (started_tx.clone(), active.clone(), peak.clone());
            move |(id, rx)| {
                let (started_tx, active, peak) = (started_tx.clone(), active.clone(), peak.clone());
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
                "must not start more than {LIMIT} tasks"
            );
            assert_eq!(peak.load(Ordering::SeqCst), LIMIT);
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

        // Conflict serialization: 0 = FTS(col 1), 1 = FTS(col 2), 2 = BTree(col 1), 3 = Vec(col 3).
        let constraints = [
            tc(&[1], true),
            tc(&[2], true),
            tc(&[1], false),
            tc(&[3], false),
        ];
        let (c_tx, mut c_rx) = mpsc::unbounded_channel();
        let (mut c_gates, mut c_items) = (Vec::new(), Vec::new());
        for (id, constraint) in constraints.into_iter().enumerate() {
            let (tx, rx) = oneshot::channel::<()>();
            c_gates.push(Some(tx));
            c_items.push((id, constraint, rx));
        }
        let (fts_active, col1_active) =
            (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        let run_conflicts = run_scheduled(c_items, 4, |(_, c, _)| c.clone(), {
            let (c_tx, fts_active, col1_active) =
                (c_tx.clone(), fts_active.clone(), col1_active.clone());
            move |(id, c, rx)| {
                let (c_tx, fts_active, col1_active) =
                    (c_tx.clone(), fts_active.clone(), col1_active.clone());
                async move {
                    if c.fts {
                        assert_eq!(fts_active.fetch_add(1, Ordering::SeqCst), 0, "FTS overlap");
                    }
                    if c.fields.contains(&1) {
                        assert_eq!(
                            col1_active.fetch_add(1, Ordering::SeqCst),
                            0,
                            "same-column overlap"
                        );
                    }
                    c_tx.send(id).unwrap();
                    let _ = rx.await;
                    if c.fts {
                        fts_active.fetch_sub(1, Ordering::SeqCst);
                    }
                    if c.fields.contains(&1) {
                        col1_active.fetch_sub(1, Ordering::SeqCst);
                    }
                    Ok::<usize, &'static str>(id)
                }
            }
        });
        let drive_conflicts = async move {
            let mut w1 = vec![c_rx.recv().await.unwrap(), c_rx.recv().await.unwrap()];
            w1.sort_unstable();
            assert_eq!(w1, vec![0, 3]);
            tokio::task::yield_now().await;
            assert!(c_rx.try_recv().is_err(), "conflicting task started early");
            c_gates[0].take().unwrap().send(()).unwrap();
            let mut w2 = vec![c_rx.recv().await.unwrap(), c_rx.recv().await.unwrap()];
            w2.sort_unstable();
            assert_eq!(w2, vec![1, 2]);
            for id in [1, 2, 3] {
                c_gates[id].take().unwrap().send(()).unwrap();
            }
        };
        let (conflict_out, ()) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            tokio::join!(run_conflicts, drive_conflicts)
        })
        .await
        .expect("non-conflicting tasks must bypass blocked ones");
        assert_eq!(conflict_out.unwrap(), vec![0, 1, 2, 3]);

        // Fail-fast error propagation without waiting for earlier pending tasks.
        let started_err = Arc::new(AtomicUsize::new(0));
        let err = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            run_scheduled(0usize..5, 2, |id| tc(&[*id as i32], false), {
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
        assert!(started_err.load(Ordering::SeqCst) <= 2);

        for (rows, expected) in [
            (0, APPEND_CONCURRENCY),
            (1, APPEND_CONCURRENCY),
            (1_000, APPEND_CONCURRENCY),
            (2_048, APPEND_CONCURRENCY),
            (2_049, 3),
            (4_096, 2),
            (4_097, 1),
            (8_192, 1),
            (50_000, 1),
            (u64::MAX, 1),
        ] {
            assert_eq!(append_concurrency(rows), expected, "rows={rows}");
        }

        // `plan_concurrency`: empty, mixed sizes (max not min), unknown/missing rows,
        // full-table `retrain` and legacy FTS, and multi-vector `vectors_held`.
        let fb = |rows, data_bytes| FragmentBudget { rows, data_bytes };
        let vector_col = |name: &str| (name == "vector_idx").then_some("vector");
        let task_for = |frag| {
            let mut t = planned(vec![segment(1, &[0])]);
            t.fragments = vec![frag];
            t
        };
        let budgets = BTreeMap::from([
            (0, fb(Some(50_000), 50_000 * 16)),
            (1, fb(Some(100), 100 * 16)),
            (2, fb(Some(50_000), 50_000 * 16)),
        ]);
        assert_eq!(plan_concurrency(&[], &budgets, vector_col, None), 1);
        assert_eq!(
            plan_concurrency(&[task_for(1)], &budgets, vector_col, None),
            APPEND_CONCURRENCY
        );
        assert_eq!(
            plan_concurrency(&[task_for(1), task_for(2)], &budgets, vector_col, None),
            1
        );
        let unknown = BTreeMap::from([(1, fb(None, 0))]);
        assert_eq!(
            plan_concurrency(&[task_for(1)], &unknown, vector_col, None),
            1
        );
        assert_eq!(
            plan_concurrency(&[task_for(99)], &budgets, vector_col, None),
            1
        );
        let mut retrain = task_for(1);
        retrain.retrain = true;
        assert_eq!(plan_concurrency(&[retrain], &budgets, vector_col, None), 1);
        let mut legacy_fts = task_for(1);
        legacy_fts.reference.name = "fts_idx".to_owned();
        assert_eq!(
            plan_concurrency(&[legacy_fts.clone()], &budgets, vector_col, None),
            1
        );
        // A current full-text segment, `index_version` 0 too, is charged its new rows only.
        let mut current_fts = legacy_fts;
        current_fts.reference.files = Some(vec![lance::table::format::IndexFile {
            path: "metadata.lance".to_owned(),
            size_bytes: 1,
            file_metadata_size_bytes: None,
        }]);
        assert_eq!(
            plan_concurrency(&[current_fts], &budgets, vector_col, None),
            APPEND_CONCURRENCY
        );

        let parsed = fyrr_core::config::parse(
            "[namespace]\nname='x'\n[namespace.vectors.patches]\ndimensions=4\nmulti=true\n\
             [storage]\nuri='s3://x'\n[embedding]\nendpoint='http://127.0.0.1:9/v1'\n",
        )
        .unwrap()
        .config;
        let mut mv = task_for(1);
        mv.reference.name = fyrr_core::attributes::vector_index_name("patches");
        let mv_budgets = BTreeMap::from([(1, fb(Some(100), 10_000 * 4 * 4))]);
        assert_eq!(
            plan_concurrency(
                &[mv],
                &mv_budgets,
                |name| vector_column(&parsed, name),
                Some(&parsed.namespace.settings),
            ),
            1
        );
    }

    /// Appending two FTS indexes (`fts_idx`, `title_fts_idx`), a same-column
    /// B-tree (`title_btree_idx`), and `vector_idx` on a 2-thread Tokio runtime
    /// classifies FTS and shared-column constraints accurately, keeps renewal
    /// ticks responsive, and covers every live fragment in every index. Of
    /// indexes of three segments, it builds against the newest segment alone,
    /// reads no older segment of a scalar or full-text index, and a full-text
    /// query and a filter find every row, the new ones too.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn two_fts_and_same_column_indexes_preserve_renewal_and_cover_all_fragments() {
        use arrow_array::{
            FixedSizeListArray, Float32Array, RecordBatch, RecordBatchIterator, StringArray,
        };
        use arrow_schema::{DataType, Field, Schema};
        use lance_index::scalar::{InvertedIndexParams, ScalarIndexParams};
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, Ordering};

        let root = std::env::temp_dir().join(format!(
            "fyrr-append-fts2-{}-{}",
            std::process::id(),
            fyrr_core::clock::now().timestamp_micros()
        ));
        let uri = root.to_str().unwrap().to_owned();
        let item = Arc::new(Field::new("item", DataType::Float32, true));
        let schema = Arc::new(Schema::new(vec![
            Field::new("title", DataType::Utf8, false),
            Field::new("searchable_text", DataType::Utf8, false),
            Field::new("vector", DataType::FixedSizeList(item.clone(), 8), false),
        ]));
        let make_rows = |offset: usize, count: usize| {
            let titles: Vec<String> = (offset..offset + count)
                .map(|i| format!("document title alpha beta gamma {i}"))
                .collect();
            let texts: Vec<String> = (offset..offset + count)
                .map(|i| {
                    format!(
                        "doc {i} {}",
                        "searchable body token overlap benchmark phrase ".repeat(16)
                    )
                })
                .collect();
            let values = (0..count * 8).map(|i| (((offset * 8 + i) as f32) * 0.1).sin());
            let vectors = FixedSizeListArray::try_new(
                item.clone(),
                8,
                Arc::new(Float32Array::from_iter_values(values)),
                None,
            )
            .unwrap();
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(StringArray::from(titles)),
                    Arc::new(StringArray::from(texts)),
                    Arc::new(vectors),
                ],
            );
            RecordBatchIterator::new([batch], schema.clone())
        };

        let mut dataset = Dataset::write(make_rows(0, 64), uri.as_str(), None)
            .await
            .unwrap();
        let vec_params = commit::vector_index_params(64, 1, 32, Default::default());
        let fts_params = InvertedIndexParams::default().num_workers(1);
        let btree_params = ScalarIndexParams::default();
        let specs: [(&str, &str, IndexType, &dyn lance_index::IndexParams); 4] = [
            ("vector", "vector_idx", IndexType::Vector, &vec_params),
            (
                "searchable_text",
                "fts_idx",
                IndexType::Inverted,
                &fts_params,
            ),
            ("title", "title_fts_idx", IndexType::Inverted, &fts_params),
            ("title", "title_btree_idx", IndexType::BTree, &btree_params),
        ];
        for (col, name, kind, params) in specs {
            dataset
                .create_index(&[col], kind, Some(name.to_owned()), params, true)
                .await
                .unwrap();
        }
        let vector_col = |name: &str| (name == "vector_idx").then_some("vector");
        for offset in [64, 96] {
            dataset.append(make_rows(offset, 32), None).await.unwrap();
            append(&mut dataset, vector_col, None).await.unwrap();
        }
        let (mut older, mut newest) = (BTreeSet::new(), BTreeSet::new());
        let indices = dataset.load_indices().await.unwrap();
        let vector = |segment: &IndexMetadata| segment.name == "vector_idx";
        assert!(!indices.iter().any(|s| legacy_inverted(s, vector(s))));
        for (_, name, _, _) in specs {
            let segments = index_segments(&indices, name, &fragment_rows(&dataset));
            assert_eq!(segments.len(), 3, "{name}: {segments:?}");
            // Lance's commit of a vector segment reads the older ones to check them.
            for (at, (segment, _)) in segments.iter().enumerate() {
                let set = if at == 2 { &mut newest } else { &mut older };
                if at == 2 || name != "vector_idx" {
                    set.insert(segment.uuid.to_string());
                }
            }
        }
        dataset.append(make_rows(128, 128), None).await.unwrap();

        let plan = plan_optimize_indices(&dataset, &OptimizeOptions::append())
            .await
            .unwrap();
        let by_name: BTreeMap<String, TaskConstraint> = plan
            .tasks
            .iter()
            .map(|t| {
                (
                    t.reference.name.clone(),
                    task_constraint(t, t.reference.name == "vector_idx"),
                )
            })
            .collect();
        assert!(by_name["fts_idx"].fts && by_name["title_fts_idx"].fts);
        assert!(!by_name["title_btree_idx"].fts && !by_name["vector_idx"].fts);
        assert_eq!(
            by_name["title_fts_idx"].fields, by_name["title_btree_idx"].fields,
            "same-column FTS and B-tree must share a field ID"
        );
        assert_ne!(by_name["fts_idx"].fields, by_name["vector_idx"].fields);

        let done = Arc::new(AtomicBool::new(false));
        let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
        let probe = tokio::spawn({
            let done = done.clone();
            async move {
                let mut interval = tokio::time::interval(std::time::Duration::from_millis(5));
                interval.tick().await;
                let _ = ready_tx.send(());
                let mut last = std::time::Instant::now();
                let mut max_gap = std::time::Duration::ZERO;
                while !done.load(Ordering::Acquire) {
                    interval.tick().await;
                    max_gap = max_gap.max(last.elapsed());
                    last = std::time::Instant::now();
                }
                max_gap
            }
        });
        ready_rx.await.unwrap();
        // No index cache, so that every segment the append opens is read.
        let reads = Arc::new(std::sync::Mutex::new(BTreeMap::new()));
        let mut dataset = lance::dataset::builder::DatasetBuilder::from_uri(uri.as_str())
            .with_session(Arc::new(lance::session::Session::new(0, 0, Arc::default())))
            .load()
            .await
            .unwrap()
            .with_object_store_wrappers([
                Arc::new(CountOpens(reads.clone())) as Arc<dyn lance::io::WrappingObjectStore>
            ]);
        append(&mut dataset, vector_col, None).await.unwrap();
        done.store(true, Ordering::Release);
        let max_gap = probe.await.unwrap();
        assert!(
            max_gap < std::time::Duration::from_secs(2),
            "2-thread runtime renewal probe stalled for {max_gap:?}"
        );

        let indices = dataset.load_indices().await.unwrap();
        let fragments = fragment_rows(&dataset);
        let live: BTreeSet<u32> = fragments.keys().copied().collect();
        for (_, name, _, _) in specs {
            let covered: BTreeSet<u32> = index_segments(&indices, name, &fragments)
                .into_iter()
                .flat_map(|(_, frags)| frags)
                .collect();
            assert_eq!(covered, live, "{name} did not cover every live fragment");
        }
        let read: BTreeSet<String> = reads
            .lock()
            .unwrap()
            .keys()
            .filter_map(|file| Some(file.split_once('/')?.0.to_owned()))
            .collect();
        assert!(newest.is_subset(&read), "{newest:?} {read:?}");
        assert!(read.is_disjoint(&older), "older segments read: {read:?}");
        let rows = dataset.count_rows(None).await.unwrap();
        assert_eq!(rows, 256);
        for (column, word) in [("title", "alpha"), ("searchable_text", "overlap")] {
            let query = lance_index::scalar::FullTextSearchQuery::new(word.to_owned())
                .with_column(column.to_owned())
                .unwrap();
            let mut scan = dataset.scan();
            scan.full_text_search(query)
                .unwrap()
                .limit(Some(1_000), None)
                .unwrap();
            let found = scan.try_into_batch().await.unwrap();
            assert_eq!(found.num_rows(), rows, "{column}");
        }
        for i in [0, 100, 255] {
            let filter = format!("title = 'document title alpha beta gamma {i}'");
            assert_eq!(dataset.count_rows(Some(filter)).await.unwrap(), 1, "{i}");
        }
        std::fs::remove_dir_all(root).unwrap();
    }

    /// When `partitions(vectors.values().sum())` is `Some` (due to null vector
    /// rows) and `partitions(indexed)` is `None`, `vector_step` opens each live
    /// segment once rather than twice and still detects stale models in
    /// manifest order.
    #[tokio::test]
    async fn vector_step_opens_each_segment_once_when_indexed_vectors_fall_below_growth() {
        use arrow_array::{
            FixedSizeListArray, Float32Array, Int32Array, RecordBatch, RecordBatchIterator,
        };
        use arrow_buffer::NullBuffer;
        use arrow_schema::{DataType, Field, Schema};
        use std::sync::{Arc, Mutex};

        let root = std::env::temp_dir().join(format!(
            "fyrr-vector-step-once-{}-{}",
            std::process::id(),
            fyrr_core::clock::now().timestamp_micros()
        ));
        let uri = root.to_str().unwrap().to_owned();
        let item = Arc::new(Field::new("item", DataType::Float32, true));
        let schema = Arc::new(Schema::new(vec![
            Field::new("n", DataType::Int32, false),
            Field::new("vector", DataType::FixedSizeList(item.clone(), 8), true),
        ]));
        // Each fragment has 301 rows: 16 non-null vectors + 285 null rows.
        // With `dense_partition_rows = 128` and `step_max_duration = 1ms`
        // (`largest_model = 17`, `copy_rows = 600`):
        // - sum of fragment rows = 903 -> `partitions(sum) = Some(7)`
        // - sum of indexed vectors = 48 -> `partitions(indexed) = None`
        // - each neighbor pair is 602 > `copy_rows` (600) -> returns `("copy", 0)`.
        let make_fragment = |offset: i32| {
            let total = 301usize;
            let live = 16usize;
            let numbers = Int32Array::from_iter_values(offset..offset + total as i32);
            let values = (0..total * 8).map(|i| (((offset as usize * 8 + i) as f32) * 0.1).sin());
            let validity: Vec<bool> = (0..total).map(|i| i < live).collect();
            let vectors = FixedSizeListArray::try_new(
                item.clone(),
                8,
                Arc::new(Float32Array::from_iter_values(values)),
                Some(NullBuffer::from(validity)),
            )
            .unwrap();
            let batch =
                RecordBatch::try_new(schema.clone(), vec![Arc::new(numbers), Arc::new(vectors)]);
            RecordBatchIterator::new([batch], schema.clone())
        };

        let mut dataset = Dataset::write(make_fragment(0), uri.as_str(), None)
            .await
            .unwrap();
        let params = commit::vector_index_params(16, 1, 128, Default::default());
        dataset
            .create_index(
                &["vector"],
                IndexType::Vector,
                Some("vector_idx".to_owned()),
                &params,
                true,
            )
            .await
            .unwrap();
        let vector_col = |name: &str| (name == "vector_idx").then_some("vector");
        for offset in [301, 602] {
            dataset.append(make_fragment(offset), None).await.unwrap();
            append(&mut dataset, vector_col, None).await.unwrap();
        }
        let segments = index_segments(
            &dataset.load_indices().await.unwrap(),
            "vector_idx",
            &fragment_rows(&dataset),
        );
        assert_eq!(segments.len(), 3);

        // Reopen with a zero-size index cache and counting wrapper so every
        // `open_vector_index` hits storage.
        let opens = Arc::new(Mutex::new(BTreeMap::<String, usize>::new()));
        let mut tracked = lance::dataset::builder::DatasetBuilder::from_uri(uri.as_str())
            .with_session(Arc::new(lance::session::Session::new(0, 0, Arc::default())))
            .load()
            .await
            .unwrap()
            .with_object_store_wrappers([
                Arc::new(CountOpens(opens.clone())) as Arc<dyn lance::io::WrappingObjectStore>
            ]);
        let mut config = fyrr_core::config::parse(&format!(
            "[namespace]\nname='vec-once'\n[storage]\nuri='file://{}'\n\
             [embedding]\nendpoint='http://127.0.0.1:9/v1'\ndimensions=8\n",
            root.display()
        ))
        .unwrap()
        .config;
        config.namespace.settings.dense_partition_rows = 128;
        config.writer.maintenance.step_max_duration =
            fyrr_core::units::ConfigDuration::from_millis(1);

        let result = vector_step(
            &config,
            &mut tracked,
            "vector_idx",
            OptimizeOptions::merge(usize::MAX),
        )
        .await
        .unwrap();
        assert_eq!(result, ("copy", 0));

        // Every live segment's index file is opened at most once (never twice).
        let baseline = index_file_reads(&opens);
        assert_eq!(
            baseline.len(),
            3,
            "expected all 3 segments opened: {baseline:?}"
        );
        let probe = Arc::new(Mutex::new(BTreeMap::<String, usize>::new()));
        let single = lance::dataset::builder::DatasetBuilder::from_uri(uri.as_str())
            .with_session(Arc::new(lance::session::Session::new(0, 0, Arc::default())))
            .load()
            .await
            .unwrap()
            .with_object_store_wrappers([
                Arc::new(CountOpens(probe.clone())) as Arc<dyn lance::io::WrappingObjectStore>
            ]);
        let reference = single
            .open_vector_index("vector", &segments[0].0.uuid, &NoOpMetricsCollector)
            .await
            .unwrap();
        let per_open = index_file_reads(&probe)[&segments[0].0.uuid.to_string()];
        for (segment, _) in &segments {
            let uuid = segment.uuid.to_string();
            assert_eq!(
                baseline[&uuid], per_open,
                "segment {uuid} opened more than once: {baseline:?} (per_open={per_open})"
            );
        }

        // For publication, share a small segment's bytes only within
        // the open that counts its partitions. Reopen on the next call.
        probe.lock().unwrap().clear();
        for reads in 1..=2 {
            let index = &segments[0].0;
            let count = partition_count(&single, "vector", index).await.unwrap();
            assert_eq!(count, reference.total_partitions());
            assert_eq!(index_file_reads(&probe)[&index.uuid.to_string()], reads);
        }

        // Verify stale-model detection preserves manifest order when an older
        // segment has a different IVF model than the newest segment.
        let mut stale_params = commit::vector_index_params(16, 1, 128, Default::default());
        let StageParams::Ivf(ivf) = &mut stale_params.stages[0] else {
            unreachable!();
        };
        ivf.num_partitions = Some(2);
        let newest_seg = dataset
            .create_index_builder(&["vector"], IndexType::Vector, &stale_params)
            .name("vector_idx".to_owned())
            .replace(true)
            .fragments(vec![2])
            .execute_uncommitted()
            .await
            .unwrap();
        let newest_uuid = newest_seg.uuid;
        let read_version = dataset.version().version;
        let replaces = vec![segments[2].0.uuid];
        lance::index::optimize::commit_optimize_indices(
            &mut dataset,
            vec![IndexSegmentResult {
                plan_id: newest_uuid,
                read_version,
                group: 0,
                segment: newest_seg,
                replaces,
            }],
            &OptimizeOptions::merge(usize::MAX),
        )
        .await
        .unwrap();
        let segments = index_segments(
            &dataset.load_indices().await.unwrap(),
            "vector_idx",
            &fragment_rows(&dataset),
        );
        let (newest, column, model) = newest_model(&dataset, &segments).await.unwrap().unwrap();
        let inspected =
            inspect_other_segments(&dataset, &column, &segments, &newest, model.as_ref())
                .await
                .unwrap();
        let stale_uuids: Vec<_> = inspected
            .iter()
            .filter_map(|(seg, _, stale)| stale.then_some(seg.0.uuid))
            .collect();
        assert_eq!(stale_uuids, vec![segments[0].0.uuid, segments[1].0.uuid]);

        std::fs::remove_dir_all(root).unwrap();
    }
}
