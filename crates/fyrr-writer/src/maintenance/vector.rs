//! The vector index step: models, copies and encoding.

use crate::{Result, WriterError};

use super::{
    MODEL_GROWTH, Work, copy_rows, fragment_rows, index_segments, largest_model, rows_within,
    step_budget, step_cost, vector_column,
};
use crate::{commit, lease::LeaseGuard};
use arrow_array::Array;
use fyrr_core::config::Config;
use fyrr_core::publication::CommitLineage;
use lance::Dataset;
use lance::index::DatasetIndexExt;
use lance::index::DatasetIndexInternalExt;
use lance::index::optimize::{
    IndexSegmentResult, OptimizeIndexMerge, OptimizeIndexTask, commit_optimize_indices,
};
use lance::index::vector::{StageParams, ivf::build_ivf_model};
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

/// Encodes every fragment of a vector index whose segments answer for none against the model of
/// the newest of them, one version each. A compaction that rewrites, or a write that removes,
/// every fragment an index answers for leaves it so (Lance's Update keeps one such segment).
/// Lance's append would train a new model instead, sized by the rows of the table: for a column
/// that few rows hold, more partitions than it has vectors, which fails every later attempt.
pub(crate) async fn encode_uncovered(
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
