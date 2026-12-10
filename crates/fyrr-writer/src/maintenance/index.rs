//! Index steps: builds, merges of index segments, and their publication.

use crate::{Result, WriterError};

use super::{
    Boundaries, INDEX_SEGMENT_LIMIT, Run, Work, boundary, command_recover, lineage, publish,
    publish_with, scalar_index, skip_merge, step_budget, step_cost, text_step, vector_column,
    vector_step, version, within_step,
};
use crate::{commit, lease::LeaseGuard};
use fyrr_core::config::Config;
use fyrr_core::envelope::FileRef;
use fyrr_core::publication::{ContentManifest, ServingHead};
use fyrr_reader::storage::pinned;
use lance::Dataset;
use lance::index::DatasetIndexExt;
use lance::index::optimize::{
    IndexSegmentResult, OptimizeIndexMerge, OptimizeIndicesPlan, commit_optimize_indices,
    plan_optimize_indices,
};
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

/// One merge step of an index, and its kind, `skip` if it ran out of time; none if the index has
/// one segment, or no step for it. `listed` is the incarnation and Lance version at which the
/// caller counted the index's segments, and their number: at that version the dataset is not
/// opened again to count them.
pub(super) async fn merge_once(
    config: &Config,
    lease: &LeaseGuard,
    run: &mut Run,
    log_read: &mut commit::Read,
    name: &str,
    listed: Option<((&str, u64), usize)>,
) -> Result<Option<&'static str>> {
    let head = boundary(config, lease, log_read).await?;
    if listed.is_some_and(|(at, segments)| {
        at == (head.incarnation.as_str(), version(&head)) && segments <= 1
    }) {
        return Ok(None);
    }
    let dataset = pinned(config, &head).await?;
    let segments = dataset
        .load_indices()
        .await?
        .iter()
        .filter(|i| i.name == name)
        .count();
    // A merged bitmap may still name retired fragment IDs. It is a coverage
    // hint, not evidence that the segment needs another rewrite.
    if segments <= 1 {
        return Ok(None);
    }
    let start = std::time::Instant::now();
    let at = version(&head);
    let incarnation = head.incarnation.clone();
    match within_step(
        config,
        merge_step(config, lease, dataset, head, name.to_owned()),
    )
    .await
    {
        Ok(Some((kind, rows))) => {
            run.index_merge_steps += 1;
            run.vector_steps += usize::from(vector_column(config, name).is_some());
            crate::telemetry::index_merge_done(kind, rows, start.elapsed());
            Ok(Some(kind))
        }
        // A crowded index that no step can merge waits for a new publication, so that
        // `due` does not run maintenance for it again on every tick.
        Ok(None) => {
            if segments > INDEX_SEGMENT_LIMIT {
                skip_merge(&config.namespace.name, &incarnation, name, at);
                run.skipped.insert(name.to_owned());
            }
            Ok(None)
        }
        // The other indexes and the steps after the merges still run.
        Err(WriterError::MaintenanceStepDeadline) => {
            // Recorded now: a later step of this run may fail before the run ends.
            skip_merge(&config.namespace.name, &incarnation, name, at);
            run.skipped.insert(name.to_owned());
            crate::telemetry::index_merge_skipped(name);
            command_recover(config, lease, run, log_read).await?;
            Ok(Some("skip"))
        }
        Err(error) => Err(error),
    }
}

/// What a step that merges several indexes together did.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Together {
    /// It published the merge of these indexes, in one publication.
    Merged(Vec<String>),
    /// It ran out of time. The run recovered, and from now on each index merges alone.
    TimedOut,
    /// It did not run, and published nothing.
    NotTried,
}

/// The indexes among `names` that are neither vector nor full-text and have more than one
/// segment, each merged as its own step would merge it, and published together. `names` is in the
/// order in which steps of one index each would merge them; the first is the one such a step would
/// merge next, and unless it is among them nothing is tried. Between two indexes, where a turn of
/// one index per step would end, the indexes merged so far are published and the rest wait. It is
/// tried only where `rows` times the indexes fit one step, and not once such a step ran out of
/// time in this run.
pub(super) async fn merge_together(
    config: &Config,
    lease: &LeaseGuard,
    run: &mut Run,
    turn: &mut Boundaries<'_>,
    log_read: &mut commit::Read,
    names: &[String],
    rows: u64,
) -> Result<Together> {
    let together: Vec<&String> = names
        .iter()
        .filter(|name| scalar_index(config, name))
        .collect();
    if run.apart
        || together.first().copied() != names.first()
        || together.len() < 2
        || step_cost(Work::Merge {
            rows,
            indexes: together.len(),
        }) > step_budget(config)
    {
        return Ok(Together::NotTried);
    }
    let head = boundary(config, lease, log_read).await?;
    let dataset = pinned(config, &head).await?;
    let indices = dataset.load_indices().await?;
    let together: Vec<String> = together
        .into_iter()
        .filter(|name| {
            let mut segments = indices.iter().filter(|segment| segment.name == **name);
            segments.clone().nth(1).is_some() && !segments.any(inverted)
        })
        .cloned()
        .collect();
    if together.len() < 2 || together.first() != names.first() {
        return Ok(Together::NotTried);
    }
    let start = std::time::Instant::now();
    let staged = Box::pin(stage_together(
        config, lease, turn, log_read, dataset, head, &together,
    ));
    match within_step(config, staged).await {
        Ok(Some((merged, rows))) => {
            run.index_merge_steps += 1;
            crate::telemetry::index_merge_done("merge", rows, start.elapsed());
            Ok(Together::Merged(merged))
        }
        Ok(None) => Ok(Together::NotTried),
        Err(WriterError::MaintenanceStepDeadline) => {
            run.apart = true;
            command_recover(config, lease, run, log_read).await?;
            Ok(Together::TimedOut)
        }
        Err(error) => Err(error),
    }
}

/// The merges of `names`, each planned, staged and made durable alone at the version of
/// `dataset`, and the indexes staged so far committed in one transaction and published once a
/// turn would end or a change of rights waits, or at the end: the indexes it merged and the rows
/// of the table. None if it committed nothing.
async fn stage_together(
    config: &Config,
    lease: &LeaseGuard,
    turn: &mut Boundaries<'_>,
    log_read: &mut commit::Read,
    mut dataset: Dataset,
    head: ServingHead,
    names: &[String],
) -> Result<Option<(Vec<String>, u64)>> {
    let before = dataset.version().version;
    let mut work = lineage(lease, &head);
    let failed = || WriterError::IndexMergeFailed;
    let (mut staged, mut merged, mut synced) = (Vec::new(), Vec::new(), Vec::new());
    for name in names {
        let options = merge_options(vec![name.clone()]);
        let plan = plan_optimize_indices(&dataset, &options);
        let plan = commit::native_step(lease, plan, failed()).await?;
        let segments = merge_all(&dataset, &plan);
        let segments = commit::native_step(lease, segments, failed()).await?;
        // Its publication waits for no file of an index staged before it.
        let files: Vec<_> = segments.iter().flat_map(index_files).collect();
        synced.extend(files.iter().map(|file| file.path.clone()));
        fyrr_reader::storage::persist_native_files(config, files).await?;
        staged.extend(segments);
        merged.push(name.clone());
        // What waits is read right before the next index: the log from storage, then the queue,
        // so that a request queued while the log was read is seen.
        if merged.len() < names.len()
            && (commit::authorization_waits(config, lease, log_read).await? || turn.would_end())
        {
            break;
        }
    }
    let options = merge_options(merged.clone());
    let commit = commit_optimize_indices(&mut dataset, staged, &options);
    commit::native_step(lease, commit, failed()).await?;
    commit::record_transaction(&dataset, &mut work, before).await?;
    if dataset.version().version == before {
        return Ok(None);
    }
    let rows = dataset.count_rows(None).await? as u64;
    let options = commit::PublishOptions {
        synced: &synced,
        ..commit::PublishOptions::default()
    };
    publish_with(config, lease, &dataset, head, work, options).await?;
    Ok(Some((merged, rows)))
}

/// The files of the segment of `result`, by path in the dataset; none if Lance did not list them.
fn index_files(result: &IndexSegmentResult) -> Vec<FileRef> {
    let uuid = result.segment.uuid;
    let files = result.segment.files.iter().flatten();
    files
        .map(|file| FileRef {
            path: format!("_indices/{uuid}/{}", file.path),
            size_bytes: file.size_bytes,
            digest: String::new(),
        })
        .collect()
}

/// A merge of all the segments of `names`, without training again.
fn merge_options(names: Vec<String>) -> OptimizeOptions {
    let mut options = OptimizeOptions::merge(usize::MAX);
    options.index_names = Some(names);
    options.retrain = false;
    options
}

/// Every merge of `plan`, written but not committed.
async fn merge_all(
    dataset: &Dataset,
    plan: &OptimizeIndicesPlan,
) -> lance::Result<Vec<IndexSegmentResult>> {
    let mut results = Vec::new();
    for merge in &plan.merges {
        results.extend(execute(dataset, plan, merge).await?);
    }
    Ok(results)
}

/// The tasks of `merge`'s group, then `merge` itself: its segment, written but not committed.
async fn execute(
    dataset: &Dataset,
    plan: &OptimizeIndicesPlan,
    merge: &OptimizeIndexMerge,
) -> lance::Result<Option<IndexSegmentResult>> {
    let mut built = Vec::new();
    for task in plan.tasks.iter().filter(|task| task.group == merge.group) {
        built.extend(task.execute(dataset).await?);
    }
    merge.execute(dataset, &built).await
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
        if let Some(result) = execute(dataset, plan, merge).await? {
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
pub(super) async fn is_text(dataset: &Dataset, name: &str) -> lance::Result<bool> {
    Ok(dataset
        .load_indices()
        .await?
        .iter()
        .any(|segment| segment.name == name && inverted(segment)))
}

/// Whether `segment` is one of a full-text index.
fn inverted(segment: &lance::table::format::IndexMetadata) -> bool {
    let details = segment.index_details.as_ref();
    details.is_some_and(|details| details.type_url.ends_with("InvertedIndexDetails"))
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

pub(super) async fn merge_step(
    config: &Config,
    lease: &LeaseGuard,
    mut dataset: Dataset,
    head: ServingHead,
    name: String,
) -> Result<Option<(&'static str, u64)>> {
    let before = dataset.version().version;
    let mut work = lineage(lease, &head);
    let options = merge_options(vec![name.clone()]);
    let rows = if vector_column(config, &name).is_some() {
        commit::native_step(
            lease,
            Box::pin(vector_step(config, &mut dataset, &name, options)),
            WriterError::IndexMergeFailed,
        )
        .await?
    } else if is_text(&dataset, &name)
        .await
        .map_err(|_| WriterError::IndexMergeFailed)?
    {
        commit::native_step(
            lease,
            Box::pin(text_step(config, &mut dataset, &name, options)),
            WriterError::IndexMergeFailed,
        )
        .await?
    } else {
        // shortcut: an index of any other kind merges all its segments in one step, which took at
        // most 28 s at 3,000,000 rows (#377); `merge_tier` bounds it, too, when one needs that.
        commit::native_step(
            lease,
            dataset.optimize_indices(&options),
            WriterError::IndexMergeFailed,
        )
        .await?;
        ("merge", dataset.count_rows(None).await? as u64)
    };
    commit::record_transaction(&dataset, &mut work, before).await?;
    if dataset.version().version == before {
        return Ok(None);
    }
    publish(config, lease, &dataset, head, work, false, false, None).await?;
    Ok(Some(rows))
}
