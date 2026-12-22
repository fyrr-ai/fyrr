//! The full-text index step.

use super::{
    INDEX_SEGMENT_LIMIT, Work, fragment_rows, index_segments, merge_tier, rows_within, step_budget,
    step_cost,
};
use fyrr_core::config::Config;
use lance::Dataset;
use lance::index::DatasetIndexExt;
use lance::index::optimize::{
    IndexSegmentResult, OptimizeIndexMerge, OptimizeIndexTask, OptimizeIndicesPlan,
    commit_optimize_indices, plan_optimize_indices,
};
use lance::index::scalar::load_scalar_segment_params;
use lance::table::format::IndexMetadata;
use lance_index::IndexType;
use lance_index::optimize::OptimizeOptions;
use lance_index::scalar::inverted::METADATA_FILE;
use std::collections::BTreeMap;

/// One step of a full-text index: its kind and the rows it rewrote, 0 if the index is as it
/// should be.
///
/// While the whole index fits a step (300 MB of files by default), that is one merge of it. A
/// larger one is merged in tiers, each step one segment of at most the rows that a step merges:
///
/// 1. The runs of neighbors that fit together, but for the last one, which grows with the writes.
/// 2. The segments in no run that hold documents of fragments that are gone, if they fit the
///    whole time of a step: BM25 counts a document until its segment is rewritten. A run whose
///    files are more than a step, because few of their rows are left, waits for these.
/// 3. The last run, which is second for a crowded index.
///
/// `tier` is a step with another one after it. `merge` is the last one, which takes in what is
/// written meanwhile. The statistics are then those of one merge of the whole index.
// shortcut: the bytes of a row are the mean of the index. Segments of single writes hold up to
// 2.4 times the bytes of a merged one for a row, so a run of them reads that much more
// than the budget; pack by the bytes of each segment when a step comes near its limit.
pub(super) async fn text_step(
    config: &Config,
    dataset: &mut Dataset,
    name: &str,
    mut options: OptimizeOptions,
) -> lance::Result<(&'static str, u64)> {
    let fragments = fragment_rows(dataset);
    let rows_of = |covered: &[u32]| covered.iter().map(|id| fragments[id]).sum::<u64>();
    let segments = index_segments(&dataset.load_indices().await?, name, &fragments);
    // What merging segments costs: their files, which a merge reads whole, and their rows.
    let live: BTreeMap<_, _> = segments
        .iter()
        .map(|(segment, covered)| (segment.uuid, rows_of(covered)))
        .collect();
    let cost = |segments: &mut dyn Iterator<Item = &IndexMetadata>| {
        let (mut bytes, mut rows) = (0, 0);
        for segment in segments {
            let files = segment.files.iter().flatten();
            bytes += files.map(|file| file.size_bytes).sum::<u64>();
            rows += live.get(&segment.uuid).copied().unwrap_or(0);
        }
        step_cost(Work::Text { rows, bytes })
    };
    let budget = step_budget(config);
    let rows: u64 = live.values().sum();
    let whole = cost(&mut segments.iter().map(|(segment, _)| segment));
    if whole <= budget {
        dataset.optimize_indices(&options).await?;
        return Ok(("merge", rows));
    }
    options.max_rows_per_segment = Some(rows_within(budget, whole / rows.max(1) as f64));
    // Planning opens every segment of the index, so its cost grows with their number.
    let mut plan = plan_optimize_indices(dataset, &options).await?;
    // Lance packs runs by the rows that are left, and a merge reads the files whole.
    let heavy = |merge: &OptimizeIndexMerge| cost(&mut merge.old_segments.iter()) > budget;
    let taken = |segment: &IndexMetadata, runs: &mut dyn Iterator<Item = &OptimizeIndexMerge>| {
        let tasks = plan.tasks.iter().flat_map(|task| &task.old_segments);
        let mut merged = runs.flat_map(|merge| &merge.old_segments).chain(tasks);
        merged.any(|other| other.uuid == segment.uuid)
    };
    // A rewrite reads one segment that may have been filled to the budget with longer rows than
    // the mean: it may take the step's whole time.
    let stale: Vec<_> = segments
        .iter()
        .filter(|(segment, covered)| {
            let held = segment
                .fragment_bitmap
                .as_ref()
                .map_or(0, |held| held.len());
            !covered.is_empty()
                && held > covered.len() as u64
                && cost(&mut std::iter::once(segment)) <= 2.0 * budget
                && !taken(
                    segment,
                    &mut plan.merges.iter().filter(|merge| !heavy(merge)),
                )
        })
        .collect();
    // A run that reads more than a step waits until its stale segments are rewritten.
    let waits = |merge: &OptimizeIndexMerge| {
        heavy(merge)
            && stale
                .iter()
                .any(|(segment, _)| taken(segment, &mut std::iter::once(merge)))
    };
    let runs: Vec<_> = plan
        .merges
        .iter()
        .filter(|merge| !waits(merge))
        .cloned()
        .collect();
    plan.merges = runs;
    let steps = plan.merges.len() + stale.len();
    let last = usize::from(segments.len() <= INDEX_SEGMENT_LIMIT);
    let merged = match stale.first().filter(|_| plan.merges.len() <= last) {
        Some((segment, covered)) => rewritten(dataset, &plan, segment, covered, &fragments)
            .await?
            .map(|result| (result, rows_of(covered))),
        None => merge_tier(dataset, &plan).await?,
    };
    let Some((mut result, rows)) = merged else {
        return Ok(("merge", 0));
    };
    // The merge kept no document of a fragment that is gone.
    if let Some(held) = &mut result.segment.fragment_bitmap {
        *held = held
            .iter()
            .filter(|id| fragments.contains_key(id))
            .collect();
    }
    if without_partitions(dataset, &result.segment) {
        result.segment = indexed_again(dataset, &result.segment).await?;
    }
    commit_optimize_indices(dataset, vec![result], &options).await?;
    Ok((if steps > 1 { "tier" } else { "merge" }, rows))
}

/// A full-text segment without the documents of fragments that are gone. Lance merges no segment
/// with nothing, so the text of its smallest fragment is indexed again and merged with the rest.
pub(super) async fn rewritten(
    dataset: &Dataset,
    plan: &OptimizeIndicesPlan,
    segment: &IndexMetadata,
    covered: &[u32],
    fragments: &BTreeMap<u32, u64>,
) -> lance::Result<Option<IndexSegmentResult>> {
    let Some(&again) = covered.iter().min_by_key(|id| fragments[id]) else {
        return Ok(None);
    };
    let mut rest = segment.clone();
    let kept = covered.iter().copied().filter(|&id| id != again);
    rest.fragment_bitmap = Some(kept.collect());
    let task = OptimizeIndexTask {
        plan_id: plan.plan_id,
        read_version: plan.read_version,
        group: 0,
        fragments: vec![again],
        reference: segment.clone(),
        old_segments: vec![rest],
        num_indices_to_merge: Some(1),
        enable_partition_rebalancing: false,
        retrain: false,
    };
    task.execute(dataset).await
}

/// Whether the text `segment` is of a list, and Lance would take it for one of rows.
///
/// Lance 15.0.0 reads from the first partition of a segment that its documents are the elements of
/// a list. It writes an empty partition to say so where a list has no text, but drops it when it
/// adds rows without text to a segment without documents. No other segment of the index can be
/// merged with the one left without a partition, and no later write can be indexed. This and
/// `indexed_again` can go once Lance keeps the partition.
fn without_partitions(dataset: &Dataset, segment: &IndexMetadata) -> bool {
    let field = dataset.schema().field_by_id(segment.fields[0]);
    let files = segment.files.as_ref();
    field.is_some_and(|field| field.logical_type.is_list())
        && files.is_some_and(|files| files.iter().all(|file| file.path == METADATA_FILE))
}

/// The text of the fragments of `segment`, which is `without_partitions`, indexed again with the
/// parameters of its index. It held no document, so there is none or little to index.
async fn indexed_again(
    dataset: &mut Dataset,
    segment: &IndexMetadata,
) -> lance::Result<IndexMetadata> {
    let params = load_scalar_segment_params(dataset, segment).await?;
    let column = dataset.schema().field_path(segment.fields[0])?;
    let fragments = segment
        .effective_fragment_bitmap(dataset.fragment_bitmap())
        .unwrap_or_default();
    let staged = dataset
        .create_index_builder(&[column.as_str()], IndexType::Scalar, &params)
        .name(segment.name.clone())
        .replace(true)
        .fragments(fragments.iter().collect())
        .execute_uncommitted()
        .await?;
    dataset.merge_existing_index_segments(vec![staged]).await
}
