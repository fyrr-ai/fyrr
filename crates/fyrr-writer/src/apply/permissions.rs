//! Per-row permissions, reapplied from their own revision.
#[cfg(doc)]
use super::steps::STEP_ROWS;
use super::steps::{Steps, in_steps};
use super::{
    DocumentState, PermissionState, SourceTokens, content_state, deleted, effective_readers,
    keys_filter, marker_row, own_readers, sql, state, state_source, strings, with_state,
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
    let mut seen = BTreeSet::new();
    if payload
        .documents
        .iter()
        .any(|d| !seen.insert(d.root_id.as_str()))
    {
        return Err(WriterError::EnvelopeInvalid);
    }
    let roots = payload
        .documents
        .iter()
        .map(|d| d.root_id.clone())
        .collect::<Vec<_>>();
    let previous = content_state(dataset, &envelope.source_id, &roots, &BTreeSet::new())
        .await?
        .0;
    let hasher = fyrr_storage::Hasher::new(config);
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
    write_permissions(config, dataset, &envelope.source_id, &writes).await
}

/// The documents of `source` that are not `named` and hold readers, each with its state
/// without them: that of a synchronized document which no permissions read has named yet.
pub(crate) async fn unnamed(
    dataset: &Dataset,
    source: &str,
    named: &BTreeSet<String>,
) -> Result<Vec<(String, DocumentState)>> {
    let mut scan = dataset.scan();
    scan.project(&["root_id", "metadata_json"])
        .map_err(|_| WriterError::ChangedRowsInvalid)?
        .filter(&format!(
            "source_id IN ({},{})",
            sql(source),
            sql(&state_source(source))
        ))
        .map_err(|_| WriterError::ChangedRowsInvalid)?;
    let mut stream = in_steps(&mut scan)
        .try_into_stream()
        .await
        .map_err(|_| WriterError::ChangedRowScanFailed)?;
    let mut closed = BTreeMap::new();
    while let Some(rows) = stream
        .try_next()
        .await
        .map_err(|_| WriterError::ChangedRowScanFailed)?
    {
        let roots = strings(&rows, "root_id")?;
        for row in 0..rows.num_rows() {
            let root = roots.value(row);
            if named.contains(root) || closed.contains_key(root) {
                continue;
            }
            let mut state = state(&rows, row)?;
            let permission = state.permission.replace(PermissionState::default());
            if permission.is_some_and(|permission| !permission.readers.is_empty()) {
                closed.insert(root.to_owned(), state);
            }
        }
    }
    Ok(closed.into_iter().collect())
}

/// The rows of the documents `writes` of `source` with the state and the readers given:
/// the filters of the rows they replace, and their fragments.
pub(crate) async fn write_permissions(
    config: &Config,
    dataset: &Dataset,
    source: &str,
    writes: &[(String, DocumentState)],
) -> Result<(Vec<String>, Vec<lance::table::format::Fragment>)> {
    let mut steps = Steps::default();
    // The rows of the changed roots, a page of roots at a time. Only a root with
    // rows is deleted: the delete reads the version this scan read.
    let mut changed = Vec::new();
    let marker_source = state_source(source);
    for page in writes.chunks(256) {
        let of_root: BTreeMap<&str, usize> = page
            .iter()
            .enumerate()
            .map(|(at, (root, ..))| (root.as_str(), at))
            .collect();
        let roots: Vec<String> = of_root.keys().map(|root| (*root).to_owned()).collect();
        let mut scan = dataset.scan();
        scan.filter(&keys_filter(source, &roots))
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
            let (roots, sources) = (strings(&rows, "root_id")?, strings(&rows, "source_id")?);
            for row in 0..rows.num_rows() {
                let root = roots.value(row);
                let &at = of_root.get(root).ok_or(WriterError::ChangedRowsInvalid)?;
                let (_, state) = &page[at];
                let permission = state
                    .permission
                    .as_ref()
                    .ok_or(WriterError::ChangedRowsInvalid)?;
                found[at] = true;
                let tokens = if sources.value(row) == marker_source {
                    Vec::new()
                } else {
                    effective_readers(
                        own_readers(&rows, row)?.as_deref(),
                        permission.readers_for(state.revision.as_deref()),
                    )
                };
                steps
                    .push(config, with_state(&rows.slice(row, 1), state, &tokens)?)
                    .await?;
            }
        }
        for ((root, state), found) in page.iter().zip(found) {
            if found {
                changed.push(root.clone());
            } else {
                let marker = marker_row(
                    config.embedding.vector_dimensions(),
                    config.namespace.settings.dense_element,
                    source,
                    root,
                    state,
                )?;
                steps.push(config, marker).await?;
            }
        }
    }
    Ok((deleted(source, &changed), steps.finish(config).await?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::RecordBatchIterator;

    /// A permissions envelope naming the same `root_id` twice is refused cleanly
    /// as `envelope_invalid` instead of staging duplicate rows.
    #[tokio::test]
    async fn duplicate_root_id_in_permissions_payload_is_refused() {
        let (config, root) = crate::lease::tests::created("perm-dup").await;
        let state = super::super::DocumentState::default();
        let row = marker_row(
            config.embedding.dimensions,
            config.namespace.settings.dense_element,
            "one",
            "doc-1",
            &state,
        )
        .unwrap();
        let uri = fyrr_storage::dataset_uri(&config);
        let dataset = Dataset::write(
            RecordBatchIterator::new([Ok(row.clone())], row.schema()),
            &uri,
            None,
        )
        .await
        .unwrap();
        let path = crate::repo().join("fixtures/contracts/prepared-envelope/permissions.json");
        let mut envelope: PreparedEnvelope =
            fyrr_core::parse_contract(&std::fs::read(path).unwrap()).unwrap();
        envelope.source_id = "one".into();
        if let EnvelopePayload::Permissions(payload) = &mut envelope.payload {
            payload.documents.truncate(1);
            payload.documents[0].root_id = "doc-1".into();
            payload.documents[0].permission_revision = "p1".into();
            payload.documents[0].containers.clear();
        } else {
            unreachable!()
        }
        // Valid single-root envelope applies cleanly.
        assert_eq!(
            permissions(&config, &dataset, &envelope, 2).await.err(),
            None
        );
        // A root without rows gets its marker but no delete: only `doc-1` has rows.
        let mut absent = envelope.clone();
        if let EnvelopePayload::Permissions(payload) = &mut absent.payload {
            let mut missing = payload.documents[0].clone();
            missing.root_id = "doc-missing".into();
            payload.documents.push(missing);
        }
        let (keys, fragments) = permissions(&config, &dataset, &absent, 2).await.unwrap();
        assert_eq!(keys, vec![keys_filter("one", &["doc-1".into()])]);
        let rows: usize = fragments.iter().filter_map(|f| f.physical_rows).sum();
        assert_eq!(rows, 2);
        if let EnvelopePayload::Permissions(payload) = &mut absent.payload {
            payload.documents.remove(0);
        }
        let (keys, fragments) = permissions(&config, &dataset, &absent, 2).await.unwrap();
        assert!(keys.is_empty());
        assert_eq!(fragments.len(), 1);
        // Duplicate `root_id` is refused before scanning or staging duplicate rows.
        if let EnvelopePayload::Permissions(payload) = &mut envelope.payload {
            let mut second = payload.documents[0].clone();
            second.permission_revision = "p2".into();
            payload.documents.push(second);
        }
        assert_eq!(
            permissions(&config, &dataset, &envelope, 2).await.err(),
            Some(WriterError::EnvelopeInvalid)
        );
        std::fs::remove_dir_all(&root).ok();
    }
}
