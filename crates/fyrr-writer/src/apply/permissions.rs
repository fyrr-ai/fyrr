//! Per-row permissions, reapplied from their own revision.
#[cfg(doc)]
use super::steps::STEP_ROWS;
use super::steps::{Steps, in_steps};
use super::{
    PermissionState, SourceTokens, content_state, deleted, effective_readers, keys_filter,
    marker_row, own_readers, state_source, strings, with_state,
};
use crate::{Result, WriterError};
use futures::TryStreamExt;
use fyrr_core::config::Config;
use fyrr_core::envelope::{EnvelopePayload, PreparedEnvelope};
use lance::Dataset;
use std::collections::{BTreeMap, BTreeSet};

/// Per-row permissions are reapplied from their separate revision before content,
/// in the publication `sequence`.
/// The rows of a page of changed roots are read with one scan, [`STEP_ROWS`] at a
/// time, and written in steps of at most a group's rows and bytes, a row alone
/// being a step, so that an envelope is never refused for what it rewrites: the
/// steps are staged as one change of the dataset.
pub(crate) async fn permissions(
    config: &Config,
    dataset: &Dataset,
    envelope: &PreparedEnvelope,
    sequence: u64,
) -> Result<(Vec<String>, Vec<lance::table::format::Fragment>)> {
    let EnvelopePayload::Permissions(payload) = &envelope.payload else {
        return Err(WriterError::EnvelopeInvalid);
    };
    let roots = payload
        .documents
        .iter()
        .map(|d| d.root_id.clone())
        .collect::<Vec<_>>();
    let previous = content_state(dataset, &envelope.source_id, &roots, &BTreeSet::new())
        .await?
        .0;
    let mut steps = Steps::default();
    let hasher = fyrr_reader::storage::Hasher::new(config);
    let tokens = SourceTokens::new(config, &hasher, &envelope.source_id);
    // Each changed document, with its state and permission.
    let mut writes = Vec::new();
    for document in &payload.documents {
        let mut state = previous.get(&document.root_id).cloned().unwrap_or_default();
        // Only a first publication applies content before permissions. There, as
        // in every other, a delete ends the rights that are published with it.
        if state.deleted && state.publication_sequence == sequence {
            continue;
        }
        if state
            .permission
            .as_ref()
            .is_some_and(|p| p.revision.as_ref() == Some(&document.permission_revision))
        {
            continue;
        }
        let permission = PermissionState {
            revision: Some(document.permission_revision.clone()),
            readers: {
                let mut readers = document.readers.clone();
                for id in &document.containers {
                    readers.push(tokens.container(id)?);
                }
                readers.sort();
                readers.dedup();
                readers
            },
            containers: document.containers.clone(),
        };
        state.permission = Some(permission);
        writes.push((document.root_id.clone(), state));
    }
    // The rows of the changed roots, a page of roots at a time.
    for page in writes.chunks(256) {
        let mut of_root: BTreeMap<&str, Vec<usize>> = BTreeMap::new();
        for (at, (root, ..)) in page.iter().enumerate() {
            of_root.entry(root.as_str()).or_default().push(at);
        }
        let roots: Vec<String> = of_root.keys().map(|root| (*root).to_owned()).collect();
        let mut scan = dataset.scan();
        scan.filter(&keys_filter(&envelope.source_id, &roots))
            .map_err(|_| WriterError::ChangedRowsInvalid)?;
        let mut stream = in_steps(&mut scan)
            .try_into_stream()
            .await
            .map_err(|_| WriterError::ChangedRowScanFailed)?;
        let mut found = vec![false; page.len()];
        while let Some(rows) = stream
            .try_next()
            .await
            .map_err(|_| WriterError::ChangedRowScanFailed)?
        {
            for row in 0..rows.num_rows() {
                let root = strings(&rows, "root_id")?.value(row);
                for &at in of_root.get(root).ok_or(WriterError::ChangedRowsInvalid)? {
                    let (_, state) = &page[at];
                    let permission = state
                        .permission
                        .as_ref()
                        .ok_or(WriterError::ChangedRowsInvalid)?;
                    found[at] = true;
                    let tokens = if strings(&rows, "source_id")?.value(row)
                        == state_source(&envelope.source_id)
                    {
                        Vec::new()
                    } else {
                        effective_readers(own_readers(&rows, row)?.as_deref(), &permission.readers)
                    };
                    steps
                        .push(config, with_state(&rows.slice(row, 1), state, &tokens)?)
                        .await?;
                }
            }
        }
        for ((root, state), found) in page.iter().zip(found) {
            if !found {
                let marker = marker_row(
                    config.embedding.dimensions,
                    config.namespace.settings.dense_element,
                    &envelope.source_id,
                    root,
                    state,
                )?;
                steps.push(config, marker).await?;
            }
        }
    }
    let changed = writes
        .iter()
        .map(|(root, _)| root.clone())
        .collect::<Vec<_>>();
    Ok((
        deleted(&envelope.source_id, &changed),
        steps.finish(config).await?,
    ))
}
