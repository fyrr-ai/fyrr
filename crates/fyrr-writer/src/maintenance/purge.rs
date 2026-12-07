//! Purging the rows of sources whose rights are gone.

use crate::{Result, WriterError};

use super::{encode_uncovered, lineage, publish};
use crate::{apply, commit, lease::LeaseGuard};
use futures::TryStreamExt;
use fyrr_core::config::Config;
use fyrr_core::publication::ServingHead;
use lance::Dataset;
use lance::index::DatasetIndexExt;
use lance_index::optimize::OptimizeOptions;
use std::collections::BTreeSet;

/// Document roots that one purge step rewrites at most; a step that runs out of time
/// halves them for the rest of the run.
pub(super) const PURGE_ROOTS: usize = 256;

/// Remove unreadable chunks; wholly unreadable content becomes a row-local state marker.
/// A later grant requires content refetch; a stale content envelope keeps the marker.
/// The denied documents of the first source that has any, at most `most` of them in
/// scan order, are purged in one write and one publication of `dataset`, the version
/// `head` serves.
pub(super) async fn purge_denied(
    config: &Config,
    lease: &LeaseGuard,
    head: &ServingHead,
    dataset: &mut Dataset,
    most: usize,
) -> Result<bool> {
    for source in &config.sources {
        let filter = if source.permissions == fyrr_core::config::PermissionsMode::Fixed {
            if !source.readers.is_empty() {
                continue;
            }
            format!("source_id = {}", fyrr_reader::storage::sql(&source.id))
        } else {
            format!(
                "source_id = {} AND empty(readers)",
                fyrr_reader::storage::sql(&source.id)
            )
        };
        let roots = denied_roots(dataset, &filter, most).await?;
        if roots.is_empty() {
            continue;
        }
        let mut steps = apply::Steps::default();
        for root in &roots {
            purged(config, dataset, source, root, &mut steps).await?;
        }
        let output = steps.finish(config).await?;
        let filter = apply::keys_filter(&source.id, &roots);
        let mut work = lineage(lease, head);
        commit::apply_staged(config, dataset, lease, &mut work, vec![filter], output).await?;
        // Purged roots may hold every row that a vector index answers for, as a write's
        // deletes may: that is encoded first, as a write does, or the append trains anew.
        encode_uncovered(config, lease, dataset, &mut work).await?;
        let before = dataset.version().version;
        crate::commit::native_step(
            lease,
            dataset.optimize_indices(&OptimizeOptions::append()),
            WriterError::IndexBuildFailed,
        )
        .await?;
        commit::record_transaction(dataset, &mut work, before).await?;
        publish(
            config,
            lease,
            dataset,
            head.clone(),
            work,
            true,
            false,
            None,
        )
        .await?;
        return Ok(true);
    }
    Ok(false)
}

/// The first `most` distinct roots of the rows that `filter` selects, in scan order.
pub(super) async fn denied_roots(
    dataset: &Dataset,
    filter: &str,
    most: usize,
) -> Result<Vec<String>> {
    let mut scan = dataset.scan();
    scan.project(&["root_id"])
        .map_err(|_| WriterError::ChangedRowsInvalid)?
        .filter(filter)
        .map_err(|_| WriterError::ChangedRowsInvalid)?;
    let mut stream = scan
        .try_into_stream()
        .await
        .map_err(|_| WriterError::ChangedRowScanFailed)?;
    let (mut roots, mut seen) = (Vec::new(), BTreeSet::new());
    while roots.len() < most
        && let Some(rows) = stream
            .try_next()
            .await
            .map_err(|_| WriterError::ChangedRowScanFailed)?
    {
        for root in apply::strings(&rows, "root_id")?.iter().flatten() {
            if roots.len() < most && seen.insert(root.to_owned()) {
                roots.push(root.to_owned());
            }
        }
    }
    Ok(roots)
}

/// What is left of the document `root`, added to `steps`: its readable rows, or its
/// state marker.
pub(super) async fn purged(
    config: &Config,
    dataset: &Dataset,
    source: &fyrr_core::config::SourceConfig,
    root: &String,
    steps: &mut apply::Steps,
) -> Result<()> {
    let mut scan = dataset.scan();
    scan.filter(&apply::keys_filter(&source.id, std::slice::from_ref(root)))
        .map_err(|_| WriterError::ChangedRowsInvalid)?;
    let mut stream = apply::in_steps(&mut scan)
        .try_into_stream()
        .await
        .map_err(|_| WriterError::ChangedRowScanFailed)?;
    let (mut state, mut readable) = (None, false);
    while let Some(rows) = stream
        .try_next()
        .await
        .map_err(|_| WriterError::ChangedRowScanFailed)?
    {
        // The first row of a run of readable rows.
        let mut run = None;
        for row in 0..rows.num_rows() {
            if state.is_none() {
                state = Some(apply::state(&rows, row)?);
            }
            // A partial section revoke retains admitted chunks and their canonical state.
            let admitted = source.permissions != fyrr_core::config::PermissionsMode::Fixed
                && apply::has_readers(&rows, row)?;
            readable |= admitted;
            match (admitted, run) {
                (true, None) => run = Some(row),
                (false, Some(start)) => {
                    steps.push(config, rows.slice(start, row - start)).await?;
                    run = None;
                }
                _ => {}
            }
        }
        if let Some(start) = run {
            steps
                .push(config, rows.slice(start, rows.num_rows() - start))
                .await?;
        }
    }
    if !readable {
        let mut state = state.ok_or(WriterError::ChangedRowsInvalid)?;
        state.content_purged = true;
        let marker = apply::marker_row(
            config.embedding.dimensions,
            config.namespace.settings.dense_element,
            &source.id,
            root,
            &state,
        )?;
        steps.push(config, marker).await?;
    }
    Ok(())
}
