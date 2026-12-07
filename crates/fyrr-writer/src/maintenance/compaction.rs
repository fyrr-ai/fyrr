//! Compaction: which fragments are rewritten together, and the step that rewrites them.

use crate::{Result, WriterError};

use super::{Extent, compaction_fits, encode_uncovered, lineage, publish};
use crate::{commit, lease::LeaseGuard, prepare};
use fyrr_core::config::Config;
use fyrr_core::publication::ServingHead;
use fyrr_reader::storage::dataset_uri;
use lance::Dataset;
use lance::dataset::optimize::{CompactionOptions, CompactionTask, plan_compaction};
use lance::dataset::transaction::{Operation, RewriteGroup};
use lance::index::DatasetIndexExt;
use lance_index::optimize::OptimizeOptions;
use std::collections::BTreeSet;

pub(super) fn newest_fragment(dataset: &Dataset) -> u64 {
    dataset.manifest().max_fragment_id().unwrap_or(0)
}

/// The `old` fragments with deletions.
pub(super) fn deletions<'a>(
    dataset: &'a Dataset,
    old: &'a (dyn Fn(u64) -> bool + Sync),
) -> impl Iterator<Item = &'a lance::table::format::Fragment> {
    let fragments = dataset.manifest().fragments.iter();
    fragments.filter(move |f| f.deletion_file.is_some() && old(f.id))
}

/// The runs of two or more neighbors that fit a step together with `all`, each as long as it fits,
/// and with them in `all`.
pub(super) fn runs(
    sizes: &[Extent],
    all: &mut Extent,
    fits: impl Fn(Extent) -> bool,
) -> Vec<std::ops::Range<usize>> {
    let (mut runs, mut start, mut run) = (Vec::new(), 0, Extent::default());
    for (end, &size) in sizes.iter().enumerate() {
        if fits(all.and(run).and(size)) {
            run = run.and(size);
            continue;
        }
        if end - start > 1 {
            *all = all.and(run);
            runs.push(start..end);
        }
        (start, run) = (end, size);
    }
    if sizes.len() - start > 1 {
        *all = all.and(run);
        runs.push(start..sizes.len());
    }
    runs
}

/// What the next compaction step rewrites of the `old` fragments, none if there is nothing left.
/// With `rewrites`, those with deletions come first: as many as fit one step, at most
/// `most`. Without them, runs of small neighbors that fit one step, at most `most` pairs;
/// each becomes one fragment.
///
/// Lance joins neighbors only if the same segments of every index answer for them. Each
/// publication and each step adds its own segment to every index, so publications of one
/// fragment join once a run has merged the indexes, in the next one.
pub(super) async fn compaction_tasks(
    config: &Config,
    dataset: &Dataset,
    old: &(dyn Fn(u64) -> bool + Sync),
    rewrites: bool,
    most: usize,
) -> Result<Vec<CompactionTask>> {
    use lance::table::format::Fragment;
    let fragments = &dataset.manifest().fragments;
    let size = |fragment: &Fragment| Extent {
        fragments: 1,
        rows: fragment.physical_rows.unwrap_or(0) as u64,
        bytes: fyrr_reader::storage::data_bytes(fragment),
    };
    // shortcut: a fragment with deletions is rewritten whole, since its deleted rows must leave
    // storage. It holds at most 50,000 rows (`write::MAX_ROWS`) or, once compacted,
    // `compaction_fits`.
    let mut selected = BTreeSet::new();
    let mut all = Extent::default();
    for fragment in deletions(dataset, old).filter(|_| rewrites) {
        let more = all.and(size(fragment));
        if selected.is_empty() || more.fragments <= most && compaction_fits(config, more) {
            selected.insert(fragment.id);
            all = more;
        }
    }
    let joins = selected.is_empty();
    if joins {
        let small =
            |f: &&Fragment| old(f.id) && size(f).rows < fyrr_reader::storage::group_max_rows();
        selected.extend(fragments.iter().filter(small).map(|f| f.id));
    }
    let options = CompactionOptions {
        materialize_deletions: true,
        defer_index_remap: true,
        materialize_deletions_threshold: 0.0,
        excluded_fragment_ids: fragments
            .iter()
            .filter(|f| !selected.contains(&f.id))
            .map(|f| crate::narrow_u32(f.id))
            .collect(),
        ..Default::default()
    };
    let plan = plan_compaction(dataset, &options)
        .await
        .map_err(|_| WriterError::CompactionPlanFailed)?;
    if !joins {
        return Ok(plan.compaction_tasks().collect());
    }
    // A planned task is all the neighbors that may join: the step takes the runs that fit.
    let fits = |size: Extent| size.fragments <= 2 * most && compaction_fits(config, size);
    let mut tasks = Vec::new();
    for task in plan.compaction_tasks() {
        let sizes: Vec<_> = task.task.fragments.iter().map(size).collect();
        for run in runs(&sizes, &mut all, fits) {
            let mut task = task.clone();
            task.task.fragments = task.task.fragments[run].to_vec();
            tasks.push(task);
        }
    }
    Ok(tasks)
}

/// One compaction step, of at most `most` fragments with deletions or pairs.
pub(super) async fn compact_step(
    config: &Config,
    lease: &LeaseGuard,
    mut dataset: Dataset,
    head: ServingHead,
    old: &(dyn Fn(u64) -> bool + Sync),
    rewrites: bool,
    most: usize,
) -> Result<bool> {
    let tasks = compaction_tasks(config, &dataset, old, rewrites, most).await?;
    if tasks.is_empty() {
        return Ok(false);
    }
    let rewritten = tasks
        .iter()
        .flat_map(|task| &task.task.fragments)
        .map(|fragment| fragment.physical_rows.unwrap_or(0) as u64)
        .sum();
    let start = std::time::Instant::now();
    let mut work = lineage(lease, &head);
    let mut groups = Vec::new();
    for task in &tasks {
        let rewritten = task
            .execute(&dataset)
            .await
            .map_err(|_| WriterError::CompactionFailed)?;
        groups.push(RewriteGroup {
            old_fragments: rewritten.original_fragments,
            new_fragments: rewritten.new_fragments,
        });
    }
    let before = dataset.version().version;
    // A rewrite leaves changed fragments unindexed. Append deltas below,
    // without the remapper's extra reservation commit or stale rebase.
    dataset = commit::native_step(
        lease,
        Dataset::commit(
            dataset_uri(config).as_str(),
            Operation::Rewrite {
                groups,
                rewritten_indices: Vec::new(),
                frag_reuse_index: None,
            },
            Some(before),
            Some(prepare::store_params(config)?),
            None,
            dataset.session(),
            false,
        ),
        WriterError::CompactionCommitFailed,
    )
    .await?;
    commit::record_transaction(&dataset, &mut work, before).await?;
    encode_uncovered(config, lease, &mut dataset, &mut work).await?;
    let before = dataset.version().version;
    crate::commit::native_step(
        lease,
        dataset.optimize_indices(&OptimizeOptions::append()),
        WriterError::IndexBuildFailed,
    )
    .await?;
    commit::record_transaction(&dataset, &mut work, before).await?;
    publish(config, lease, &dataset, head, work, false, false, None).await?;
    crate::telemetry::compaction_done(rewritten, start.elapsed());
    Ok(true)
}
