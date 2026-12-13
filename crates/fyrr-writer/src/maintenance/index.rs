//! Index steps: builds, merges of index segments, and their publication.

use crate::{Result, WriterError};

use super::{
    INDEX_SEGMENT_LIMIT, Run, Work, boundary, command_recover, lineage, publish,
    scalar_group_budget, skip_merge, step_cost, text_step, vector_column, vector_step, version,
    within_step,
};
use crate::{commit, lease::LeaseGuard};
use fyrr_core::config::Config;
use fyrr_core::publication::{ContentManifest, ServingHead};
use fyrr_reader::storage::pinned;
use lance::Dataset;
use lance::index::DatasetIndexExt;
use lance::index::optimize::{IndexSegmentResult, OptimizeIndicesPlan};
use lance_index::optimize::OptimizeOptions;
use std::collections::BTreeMap;

/// The attribute indexes that were switched on appear with this publication,
/// and so do the full-text ones built again for another analyzer: the old
/// index serves until then.
pub(super) async fn build_indexes(
    config: &Config,
    lease: &LeaseGuard,
    head: ServingHead,
    manifest: &ContentManifest,
) -> Result<()> {
    let mut dataset = pinned(config, &head).await?;
    let mut work = lineage(lease, &head);
    let mut built = manifest.settings.namespace.attribute_indexes.clone();
    let rebuilt = Box::pin(commit::build_attribute_indexes(
        config,
        lease,
        &mut dataset,
        &mut work,
        &built,
    ))
    .await?;
    // What was built again carries the analyzer of the settings.
    built.retain(|name, _| !rebuilt.contains(name));
    publish(
        config,
        lease,
        &dataset,
        head,
        work,
        false,
        false,
        Some(&built),
    )
    .await?;
    Ok(())
}

/// One merge step of the index `name`, and its kind, `skip` if it ran out of time, with the
/// indexes it merged; none if the index has one segment, or no step for it. A scalar index merges
/// together with those of `others` that are scalar and have more than one segment, as many as
/// `scalar_group_budget` lets one step merge. `listed` is the incarnation and Lance version at
/// which the caller counted the index's segments, and their number: at that version the dataset
/// is not opened again to count them.
pub(super) async fn merge_once(
    config: &Config,
    lease: &LeaseGuard,
    run: &mut Run,
    log_read: &mut commit::Read,
    name: &str,
    others: &[String],
    listed: Option<((&str, u64), usize)>,
) -> Result<Option<(&'static str, Vec<String>)>> {
    let head = boundary(config, lease, log_read).await?;
    if listed.is_some_and(|(at, segments)| {
        at == (head.incarnation.as_str(), version(&head)) && segments <= 1
    }) {
        return Ok(None);
    }
    let dataset = pinned(config, &head).await?;
    let indices = dataset.load_indices().await?;
    let segments = |name: &str| indices.iter().filter(|i| i.name == name).count();
    // A merged bitmap may still name retired fragment IDs. It is a coverage
    // hint, not evidence that the segment needs another rewrite.
    if segments(name) <= 1 {
        return Ok(None);
    }
    let scalar = |name: &str| vector_column(config, name).is_none() && !is_text(&indices, name);
    let mut names = vec![name.to_owned()];
    if scalar(name) {
        let rows = fragment_rows(&dataset).values().sum::<u64>();
        let budget = scalar_group_budget(config);
        for other in others.iter().filter(|o| segments(o) > 1 && scalar(o)) {
            let names_then = names.len() as u64 + 1;
            if step_cost(Work::Scalar {
                rows,
                names: names_then,
            }) > budget
            {
                break;
            }
            names.push(other.clone());
        }
    }
    let crowded: Vec<_> = (names.iter())
        .filter(|name| segments(name) > INDEX_SEGMENT_LIMIT)
        .cloned()
        .collect();
    let text = is_text(&indices, name);
    drop(indices);
    let start = std::time::Instant::now();
    let at = version(&head);
    let incarnation = head.incarnation.clone();
    match within_step(
        config,
        merge_step(config, lease, dataset, head, names.clone(), text),
    )
    .await
    {
        Ok(Some((kind, rows))) => {
            run.index_merge_steps += 1;
            run.vector_steps += usize::from(vector_column(config, name).is_some());
            crate::telemetry::index_merge_done(kind, rows, start.elapsed());
            Ok(Some((kind, names)))
        }
        // A crowded index that no step can merge waits for a new publication, so that
        // `due` does not run maintenance for it again on every tick.
        Ok(None) => {
            for name in crowded {
                skip_merge(&config.namespace.name, &incarnation, &name, at);
                run.skipped.insert(name);
            }
            Ok(None)
        }
        // The other indexes and the steps after the merges still run.
        Err(WriterError::MaintenanceStepDeadline) => {
            // Recorded now: a later step of this run may fail before the run ends.
            for name in &names {
                skip_merge(&config.namespace.name, &incarnation, name, at);
                run.skipped.insert(name.clone());
                crate::telemetry::index_merge_skipped(name);
            }
            command_recover(config, lease, run, log_read).await?;
            Ok(Some(("skip", names)))
        }
        Err(error) => Err(error),
    }
}

/// Merge the first group of `plan`, which packs the segments of an index into runs of at most
/// `max_rows_per_segment` rows: the result to commit and the rows it rewrote; none if there is no
/// run. A run is one step: it rewrites no more than that, and a segment that is that large already
/// stays.
pub(super) async fn merge_tier(
    dataset: &Dataset,
    plan: &OptimizeIndicesPlan,
) -> lance::Result<Option<(IndexSegmentResult, u64)>> {
    for merge in &plan.merges {
        let mut built = Vec::new();
        for task in plan.tasks.iter().filter(|task| task.group == merge.group) {
            built.extend(task.execute(dataset).await?);
        }
        if let Some(result) = merge.execute(dataset, &built).await? {
            let rows = result
                .segment
                .fragment_bitmap
                .iter()
                .flat_map(|bitmap| bitmap.iter())
                .filter_map(|id| dataset.get_fragment(id as usize))
                .map(|fragment| fragment.metadata().num_rows().unwrap_or(0) as u64)
                .sum::<u64>();
            return Ok(Some((result, rows)));
        }
    }
    Ok(None)
}

/// Whether `name` is a full-text index.
fn is_text(indices: &[lance::table::format::IndexMetadata], name: &str) -> bool {
    indices.iter().any(|segment| {
        let details = segment.index_details.as_ref();
        segment.name == name
            && details.is_some_and(|details| details.type_url.ends_with("InvertedIndexDetails"))
    })
}

/// The rows of each fragment of the dataset.
pub(super) fn fragment_rows(dataset: &Dataset) -> BTreeMap<u32, u64> {
    dataset
        .manifest()
        .fragments
        .iter()
        .map(|f| (crate::narrow_u32(f.id), f.num_rows().unwrap_or(0) as u64))
        .collect()
}

/// The segments of the index `name` in the order of the manifest, the order they were
/// committed in, each with the fragments it still answers for.
pub(super) fn index_segments(
    indices: &[lance::table::format::IndexMetadata],
    name: &str,
    fragments: &BTreeMap<u32, u64>,
) -> Vec<(lance::table::format::IndexMetadata, Vec<u32>)> {
    indices
        .iter()
        .filter(|segment| segment.name == name)
        .map(|segment| {
            let covered = segment
                .fragment_bitmap
                .iter()
                .flat_map(|bitmap| bitmap.iter())
                .filter(|id| fragments.contains_key(id))
                .collect();
            (segment.clone(), covered)
        })
        .collect()
}

/// One step that merges the segments of `names`: a vector or a full-text (`text`) index alone, any
/// number of other indexes in one transaction, each into one segment.
pub(super) async fn merge_step(
    config: &Config,
    lease: &LeaseGuard,
    mut dataset: Dataset,
    head: ServingHead,
    names: Vec<String>,
    text: bool,
) -> Result<Option<(&'static str, u64)>> {
    let before = dataset.version().version;
    let mut work = lineage(lease, &head);
    let mut options = OptimizeOptions::merge(usize::MAX);
    options.index_names = Some(names.clone());
    options.retrain = false;
    let rows = match names.as_slice() {
        [name] if vector_column(config, name).is_some() => {
            commit::native_step(
                lease,
                Box::pin(vector_step(config, &mut dataset, name, options)),
                WriterError::IndexMergeFailed,
            )
            .await?
        }
        [name] if text => {
            commit::native_step(
                lease,
                Box::pin(text_step(config, &mut dataset, name, options)),
                WriterError::IndexMergeFailed,
            )
            .await?
        }
        // shortcut: an index of any other kind merges all its segments in one step, which took at
        // most 28 s at 3,000,000 rows (#377); `merge_tier` bounds it, too, when one needs that.
        _ => {
            commit::native_step(
                lease,
                dataset.optimize_indices(&options),
                WriterError::IndexMergeFailed,
            )
            .await?;
            ("merge", dataset.count_rows(None).await? as u64)
        }
    };
    commit::record_transaction(&dataset, &mut work, before).await?;
    if dataset.version().version == before {
        return Ok(None);
    }
    publish(config, lease, &dataset, head, work, false, false, None).await?;
    Ok(Some(rows))
}
