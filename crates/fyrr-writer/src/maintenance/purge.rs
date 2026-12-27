//! Purging the rows of sources whose rights are gone.

use crate::{Result, WriterError};

use super::{append_indexes, lineage, publish};
use crate::{apply, commit, lease::LeaseGuard};
use futures::TryStreamExt;
use fyrr_core::config::Config;
use fyrr_core::publication::ServingHead;
use lance::Dataset;
use std::collections::{BTreeSet, HashMap};

/// Document roots that one purge step rewrites at most; a step that runs out of time
/// halves them for the rest of the run.
pub(super) const PURGE_ROOTS: usize = 256;

#[cfg(test)]
tokio::task_local! {
    pub(super) static PURGE_DENIED_CALLS: std::sync::Arc<std::sync::atomic::AtomicUsize>;
}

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
    #[cfg(test)]
    let _ = PURGE_DENIED_CALLS.try_with(|calls| {
        calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    });
    if config.namespace.settings.write_api.is_some()
        && config.writer.delete_version_retention.is_some()
    {
        let source = apply::state_source(fyrr_core::connector::API_SOURCE_ID);
        let expired = expired_deletes(dataset, &source, most).await?;
        if !expired.is_empty() {
            // Only marker rows. No live document or permission changes.
            let mut work = lineage(lease, head);
            let filter = apply::rows_filter(&source, &expired);
            commit::apply_staged(config, dataset, lease, &mut work, vec![filter], Vec::new())
                .await?;
            publish(
                config,
                lease,
                dataset,
                head.clone(),
                work,
                false,
                false,
                None,
            )
            .await?;
            return Ok(true);
        }
    }
    for source in &config.sources {
        if source.permissions == fyrr_core::config::PermissionsMode::Fixed
            && !source.readers.is_empty()
        {
            continue;
        }
        let roots = denied_roots(dataset, source, most).await?;
        if roots.is_empty() {
            continue;
        }
        let mut steps = apply::Steps::default();
        purged(config, dataset, source, &roots, &mut steps).await?;
        let output = steps.finish(config).await?;
        let filter = apply::keys_filter(&source.id, &roots);
        let mut work = lineage(lease, head);
        commit::apply_staged(config, dataset, lease, &mut work, vec![filter], output).await?;
        // Purged roots may hold every row that a vector index answers for, as a write's
        // deletes may: that is encoded first, as a write does, or the append trains anew.
        append_indexes(config, lease, dataset, &mut work).await?;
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

/// Expiry takes effect at write time even before this physical cleanup.
async fn expired_deletes(dataset: &Dataset, source: &str, most: usize) -> Result<Vec<String>> {
    let now = fyrr_core::clock::now().timestamp_millis();
    let mut scan = dataset.scan();
    scan.project(&["root_id", "metadata_json"])
        .map_err(|_| WriterError::ChangedRowsInvalid)?
        .filter(&format!("source_id = {}", fyrr_storage::sql(source)))?;
    let mut stream = scan.try_into_stream().await?;
    let mut roots = Vec::new();
    while let Some(rows) = stream.try_next().await? {
        let ids = apply::strings(&rows, "root_id")?;
        for row in 0..rows.num_rows() {
            let state = apply::state(&rows, row)?;
            if state.deleted && state.delete_version.is_some_and(|v| v.expires_ms <= now) {
                roots.push(ids.value(row).to_owned());
                if roots.len() == most {
                    return Ok(roots);
                }
            }
        }
    }
    Ok(roots)
}

/// Whether maintenance keeps a document of `source` that nobody may read, as one that
/// still waits for a permissions read: a connector that reads only what changed would
/// not send its text again after the grant.
pub(crate) fn waits(
    source: &fyrr_core::config::SourceConfig,
    state: &apply::DocumentState,
) -> bool {
    source.permissions == fyrr_core::config::PermissionsMode::Sync && state.awaits_permissions()
}

/// The first `most` distinct roots of `source` with a row that nobody may read, in scan
/// order, without those of a document that [`waits`]. In a `fixed` source, called with no
/// readers, that is every root.
pub(super) async fn denied_roots(
    dataset: &Dataset,
    source: &fyrr_core::config::SourceConfig,
    most: usize,
) -> Result<Vec<String>> {
    let mut filter = format!("source_id = {}", fyrr_storage::sql(&source.id));
    if source.permissions == fyrr_core::config::PermissionsMode::Sync {
        filter.push_str(" AND empty(readers)");
    }
    let mut scan = dataset.scan();
    scan.project(&["root_id", "metadata_json"])
        .map_err(|_| WriterError::ChangedRowsInvalid)?
        .filter(&filter)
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
        for (row, root) in apply::strings(&rows, "root_id")?.iter().enumerate() {
            if roots.len() < most
                && let Some(root) = root
                && !waits(source, &apply::state(&rows, row)?)
                && seen.insert(root.to_owned())
            {
                roots.push(root.to_owned());
            }
        }
    }
    Ok(roots)
}

/// What is left of the documents in `roots`, scanned in one batched pass and
/// added to `steps`: each root's readable rows, or its `content_purged` state
/// marker when no row of it remains readable. The readable rows come in scan
/// order, then the markers in the order of `roots`.
pub(super) async fn purged(
    config: &Config,
    dataset: &Dataset,
    source: &fyrr_core::config::SourceConfig,
    roots: &[String],
    steps: &mut apply::Steps,
) -> Result<()> {
    // The state of each root's first row, and whether any row of it is readable.
    #[derive(Default)]
    struct RootProgress {
        state: Option<apply::DocumentState>,
        readable: bool,
    }
    if roots.is_empty() {
        return Ok(());
    }
    let fixed = source.permissions == fyrr_core::config::PermissionsMode::Fixed;
    let mut scan = dataset.scan();
    if fixed {
        scan.project(&["root_id", "metadata_json"])
            .map_err(|_| WriterError::ChangedRowsInvalid)?;
    }
    scan.filter(&apply::keys_filter(&source.id, roots))
        .map_err(|_| WriterError::ChangedRowsInvalid)?;
    let mut stream = apply::in_steps(&mut scan)
        .try_into_stream()
        .await
        .map_err(|_| WriterError::ChangedRowScanFailed)?;
    let by_root: HashMap<&str, usize> = roots
        .iter()
        .enumerate()
        .map(|(at, root)| (root.as_str(), at))
        .collect();
    let mut progress: Vec<RootProgress> = roots.iter().map(|_| Default::default()).collect();
    while let Some(rows) = stream
        .try_next()
        .await
        .map_err(|_| WriterError::ChangedRowScanFailed)?
    {
        let root_ids = apply::strings(&rows, "root_id")?;
        // The first row of a run of readable rows.
        let mut run = None;
        for row in 0..rows.num_rows() {
            let Some(&at) = by_root.get(root_ids.value(row)) else {
                return Err(WriterError::ChangedRowsInvalid);
            };
            let entry = &mut progress[at];
            if entry.state.is_none() {
                entry.state = Some(apply::state(&rows, row)?);
            }
            // A partial section revoke retains admitted chunks and their canonical state.
            let admitted = !fixed && apply::has_readers(&rows, row)?;
            entry.readable |= admitted;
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
    for (root, entry) in roots.iter().zip(progress) {
        if !entry.readable {
            let mut state = entry.state.ok_or(WriterError::ChangedRowsInvalid)?;
            state.content_purged = true;
            let marker = apply::marker_row(
                config.embedding.vector_dimensions(),
                config.namespace.settings.dense_element,
                &source.id,
                root,
                &state,
            )?;
            steps.push(config, marker).await?;
        }
    }
    Ok(())
}
