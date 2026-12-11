//! Verifying a namespace's served history.

use crate::{Result, WriterError};

use crate::apply;
use arrow_array::{Array, FixedSizeListArray, ListArray, RecordBatch};
use futures::TryStreamExt;
use fyrr_core::config::Config;
use fyrr_core::publication::{ContentManifest, PolicyArtifact};
use fyrr_reader::storage::{namespace_store, pinned, read_contract};
use object_store::path::Path;
use std::collections::{BTreeMap, BTreeSet};

/// Explicit full-content scan; ordinary commits still verify only changed rows.
pub(crate) async fn verify(config: &Config) -> Result<serde_json::Value> {
    let head = fyrr_reader::storage::optional_head(config)
        .await?
        .ok_or(WriterError::NamespaceUnavailable)?;
    let (store, root) = namespace_store(config)?;
    let manifest: ContentManifest = read_contract(
        store.as_ref(),
        &Path::from(format!(
            "{root}/{}",
            head.content
                .as_ref()
                .ok_or(WriterError::PublicationUnavailable)?
                .manifest
        )),
    )
    .await?;
    // The same check as the reader's: the publication matches the namespace's settings.
    let policy: std::sync::Arc<PolicyArtifact> = fyrr_reader::storage::artifact(
        config,
        store.as_ref(),
        &root,
        &head.incarnation,
        &head.policy,
    )
    .await?;
    if !manifest.built_with(&policy.settings) {
        return Err(WriterError::IncompatibleIndex);
    }
    let config = &config
        .with_settings(&policy.settings)
        .ok_or(WriterError::ConfigurationInvalid)?;
    let dataset = pinned(config, &head).await?;
    let mut stream = dataset
        .scan()
        .try_into_stream()
        .await
        .map_err(|_| WriterError::VerificationFailed)?;
    let mut keys = BTreeSet::new();
    let mut states = BTreeMap::new();
    let mut rows = 0u64;
    while let Some(batch) = stream
        .try_next()
        .await
        .map_err(|_| WriterError::VerificationFailed)?
    {
        for row in 0..batch.num_rows() {
            let source = apply::strings(&batch, "source_id")?.value(row);
            let root = apply::strings(&batch, "root_id")?.value(row);
            let record = apply::strings(&batch, "record_id")?.value(row);
            if !keys.insert((source.to_owned(), root.to_owned(), record.to_owned())) {
                return Err(WriterError::DuplicateChangedRows);
            }
            if !apply::valid_vector(&batch, row, config.embedding.dimensions)?
                || !valid_named_vectors(config, &batch, row)?
            {
                return Err(WriterError::ChangedRowsInvalid);
            }
            let state = apply::state(&batch, row)?;
            let key = (source.to_owned(), root.to_owned());
            if states.get(&key).is_some_and(|old| old != &state) {
                return Err(WriterError::DocumentStateInvalid);
            }
            states.insert(key, state.clone());
            if source.starts_with("__fyrr_state_") {
                if apply::has_readers(&batch, row)?
                    || !apply::strings(&batch, "searchable_text")?
                        .value(row)
                        .is_empty()
                {
                    return Err(WriterError::TombstoneInvalid);
                }
            } else if state.deleted
                || state.content_purged
                || state.revision.as_deref()
                    != Some(apply::strings(&batch, "source_revision")?.value(row))
                || apply::strings(&batch, "searchable_text")?
                    .value(row)
                    .is_empty()
            {
                return Err(WriterError::ChangedRowsInvalid);
            }
            rows += 1;
        }
    }
    // Use the production reader's native index-kind and coverage verification.
    fyrr_reader::search::verify_indices(&dataset, &manifest, config)
        .await
        .map_err(WriterError::from)?;
    Ok(serde_json::json!({"verified":true,"lance_version":dataset.version().version,"rows":rows}))
}

fn valid_stored_vector(values: &dyn Array, dimensions: u32) -> bool {
    fyrr_reader::embedding::stored_values(values).is_some_and(|values| {
        values.len() == dimensions as usize
            && values.iter().all(|v| v.is_finite())
            && values.iter().any(|v| *v != 0.0)
    })
}

/// Validates every named vector column configured in `config.namespace.settings.vectors`
/// for `row`: nullable single-vector (`FixedSizeList`) and multi-vector (`List<FixedSizeList>`)
/// columns must hold finite, nonzero vectors of their declared dimension when present.
fn valid_named_vectors(config: &Config, batch: &RecordBatch, row: usize) -> Result<bool> {
    for (name, spec) in &config.namespace.settings.vectors {
        let column = batch
            .column_by_name(name)
            .ok_or(WriterError::ChangedRowsInvalid)?;
        if column.is_null(row) {
            continue;
        }
        if spec.multi {
            let list = column
                .as_any()
                .downcast_ref::<ListArray>()
                .ok_or(WriterError::ChangedRowsInvalid)?;
            let items = list.value(row);
            let vectors = items
                .as_any()
                .downcast_ref::<FixedSizeListArray>()
                .ok_or(WriterError::ChangedRowsInvalid)?;
            for i in 0..vectors.len() {
                if vectors.is_null(i)
                    || !valid_stored_vector(vectors.value(i).as_ref(), spec.dimensions)
                {
                    return Ok(false);
                }
            }
        } else {
            let vectors = column
                .as_any()
                .downcast_ref::<FixedSizeListArray>()
                .ok_or(WriterError::ChangedRowsInvalid)?;
            if !valid_stored_vector(vectors.value(row).as_ref(), spec.dimensions) {
                return Ok(false);
            }
        }
    }
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::ArrayRef;
    use arrow_array::builder::{FixedSizeListBuilder, Float32Builder, ListBuilder};
    use std::sync::Arc;

    #[test]
    fn valid_named_vectors_checks_single_and_multi_vector_columns() {
        let config = fyrr_core::config::parse(
            "[namespace]\nname='named-vec-verify'\n[storage]\nuri='file:///tmp/x'\n\
             [embedding]\nendpoint='http://127.0.0.1:9/v1'\ndimensions=4\n\
             [namespace.vectors.single]\ndimensions=4\n\
             [namespace.vectors.multi]\ndimensions=4\nmulti=true\n",
        )
        .unwrap()
        .config;

        let make_batch = |single_vals: Option<[f32; 4]>, multi_vals: Option<Vec<[f32; 4]>>| {
            let mut single = FixedSizeListBuilder::new(Float32Builder::new(), 4);
            match single_vals {
                Some(v) => {
                    single.values().append_slice(&v);
                    single.append(true);
                }
                None => {
                    single.values().append_slice(&[0.0; 4]);
                    single.append(false);
                }
            }
            let mut multi = ListBuilder::new(FixedSizeListBuilder::new(Float32Builder::new(), 4));
            match multi_vals {
                Some(vs) => {
                    for v in vs {
                        multi.values().values().append_slice(&v);
                        multi.values().append(true);
                    }
                    multi.append(true);
                }
                None => multi.append(false),
            }
            RecordBatch::try_from_iter([
                ("single", Arc::new(single.finish()) as ArrayRef),
                ("multi", Arc::new(multi.finish()) as ArrayRef),
            ])
            .unwrap()
        };

        // Valid single + valid multi, and null values, pass.
        let ok = make_batch(Some([1.0, 0.0, 0.0, 0.0]), Some(vec![[0.0, 1.0, 0.0, 0.0]]));
        assert!(valid_named_vectors(&config, &ok, 0).unwrap());
        let nulls = make_batch(None, None);
        assert!(valid_named_vectors(&config, &nulls, 0).unwrap());

        // Zero or NaN single vector is rejected.
        let zero_single = make_batch(Some([0.0; 4]), None);
        assert!(!valid_named_vectors(&config, &zero_single, 0).unwrap());
        let nan_single = make_batch(Some([f32::NAN, 1.0, 0.0, 0.0]), None);
        assert!(!valid_named_vectors(&config, &nan_single, 0).unwrap());

        // Zero or NaN element inside a multi-vector list is rejected.
        let zero_multi = make_batch(None, Some(vec![[1.0, 0.0, 0.0, 0.0], [0.0; 4]]));
        assert!(!valid_named_vectors(&config, &zero_multi, 0).unwrap());
        let nan_multi = make_batch(None, Some(vec![[f32::INFINITY, 0.0, 0.0, 0.0]]));
        assert!(!valid_named_vectors(&config, &nan_multi, 0).unwrap());
    }
}
