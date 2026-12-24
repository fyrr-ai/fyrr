//! Verifying a namespace's served history.

use crate::{Result, WriterError};

use crate::apply;
use arrow_array::{Array, FixedSizeListArray, ListArray, RecordBatch};
use futures::TryStreamExt;
use fyrr_core::config::Config;
use fyrr_core::identity::IdentityArtifact;
use fyrr_core::publication::{ContentManifest, PolicyArtifact};
use fyrr_storage::{StorageError, namespace_store, parse_stored, pinned, read_contract};
use object_store::path::Path;
use std::collections::{BTreeMap, BTreeSet};

/// Explicit check of the policy and identity the head names, and full-content
/// scan; ordinary commits still verify only changed rows.
pub(crate) async fn verify(config: &Config) -> Result<serde_json::Value> {
    let head = fyrr_storage::optional_head(config)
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
    // Without the policy or the identity no reader serves it, and no copy takes it.
    let unusable = StorageError::AuthorizationUnavailable;
    let (policy, identity) = tokio::try_join!(
        crate::io::named_bytes(store.as_ref(), &root, &head.policy),
        crate::io::named_bytes(store.as_ref(), &root, &head.identity),
    )?;
    let policy: PolicyArtifact = parse_stored(policy.as_ref(), unusable)?;
    let identity: IdentityArtifact = parse_stored(identity.as_ref(), unusable)?;
    let name = &config.namespace.name;
    if (&policy.namespace, &identity.namespace) != (name, name)
        || policy.generation != head.policy.generation
        || identity.generation != head.identity.generation
    {
        return Err(unusable.into());
    }
    if !manifest.built_with(&policy.settings) {
        return Err(WriterError::IncompatibleIndex);
    }
    let config = &verify_config(config, &policy.settings)?;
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
    fyrr_reader::search::verify_indices(&dataset, &manifest, &config.namespace.settings)
        .await
        .map_err(WriterError::from)?;
    Ok(serde_json::json!({"verified":true,"lance_version":dataset.version().version,"rows":rows}))
}

/// Overlays `settings` onto `config` for read-only verification. `verify` never
/// calls a reranker, and `manifest.built_with(&policy.settings)` already verified
/// the reranker configuration, so a CLI config lacking `[namespace.rerank]` can
/// still verify a reranker-enabled namespace.
fn verify_config(
    config: &Config,
    settings: &fyrr_core::publication::NamespaceSettings,
) -> Result<Config> {
    if let Some(config) = config.with_settings(settings) {
        return Ok(config);
    }
    let mut read_only = settings.clone();
    read_only.rerank = None;
    config
        .with_settings(&read_only)
        .ok_or(WriterError::ConfigurationInvalid)
}

fn valid_stored_vector(
    values: &dyn Array,
    dimensions: u32,
    element: fyrr_core::config::DenseElement,
) -> bool {
    fyrr_reader::embedding::stored_values(values).is_some_and(|values| {
        fyrr_reader::embedding::validate(&values, dimensions, element).is_ok()
    })
}

/// Validates every named vector column configured in `config.namespace.settings.vectors`
/// for `row`: nullable single-vector (`FixedSizeList`) and multi-vector (`List<FixedSizeList>`)
/// columns must satisfy `fyrr_reader::embedding::validate` when present.
fn valid_named_vectors(config: &Config, batch: &RecordBatch, row: usize) -> Result<bool> {
    let element = config.namespace.settings.dense_element;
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
                    || !valid_stored_vector(vectors.value(i).as_ref(), spec.dimensions, element)
                {
                    return Ok(false);
                }
            }
        } else {
            let vectors = column
                .as_any()
                .downcast_ref::<FixedSizeListArray>()
                .ok_or(WriterError::ChangedRowsInvalid)?;
            if !valid_stored_vector(vectors.value(row).as_ref(), spec.dimensions, element) {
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
    use arrow_array::builder::{
        FixedSizeListBuilder, Float16Builder, Float32Builder, ListBuilder, StringBuilder,
    };
    use half::f16;
    use std::sync::Arc;

    #[test]
    fn valid_named_vectors_checks_single_and_multi_vector_columns() {
        let config = fyrr_core::config::parse(
            "[namespace]\nname='named-vec-verify'\n\
             [namespace.write_api]\nopen=true\n\
             [storage]\nuri='file:///tmp/x'\n\
             [embedding]\nendpoint='http://127.0.0.1:9/v1'\ndimensions=8\n\
             [namespace.vectors.single]\ndimensions=8\n\
             [namespace.vectors.multi]\ndimensions=8\nmulti=true\n",
        )
        .unwrap()
        .config;

        let make_batch = |single_vals: Option<[f32; 8]>,
                          multi_vals: Option<Vec<Option<[f32; 8]>>>| {
            let mut single = FixedSizeListBuilder::new(Float32Builder::new(), 8);
            match single_vals {
                Some(v) => {
                    single.values().append_slice(&v);
                    single.append(true);
                }
                None => {
                    single.values().append_slice(&[0.0; 8]);
                    single.append(false);
                }
            }
            let mut multi = ListBuilder::new(FixedSizeListBuilder::new(Float32Builder::new(), 8));
            match multi_vals {
                Some(vs) => {
                    for v in vs {
                        match v {
                            Some(v) => {
                                multi.values().values().append_slice(&v);
                                multi.values().append(true);
                            }
                            None => {
                                multi.values().values().append_slice(&[0.0; 8]);
                                multi.values().append(false);
                            }
                        }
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

        let unit = [1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0];
        let unit2 = [0.0, 1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0];
        let ok = make_batch(Some(unit), Some(vec![Some(unit2)]));
        assert!(valid_named_vectors(&config, &ok, 0).unwrap());
        let nulls = make_batch(None, None);
        assert!(valid_named_vectors(&config, &nulls, 0).unwrap());

        // Zero, NaN, norm underflow (`1e-30`), and magnitude overflow (`> 1e6`) are rejected.
        for bad in [
            [0.0; 8],
            [f32::NAN, 1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0],
            [1e-30_f32, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0],
            [2e6_f32, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0],
        ] {
            let bad_single = make_batch(Some(bad), None);
            assert!(!valid_named_vectors(&config, &bad_single, 0).unwrap());
            let bad_multi = make_batch(None, Some(vec![Some(unit), Some(bad)]));
            assert!(!valid_named_vectors(&config, &bad_multi, 0).unwrap());
        }

        // Null item inside a multi-vector list is rejected.
        let null_item = make_batch(None, Some(vec![Some(unit), None]));
        assert!(!valid_named_vectors(&config, &null_item, 0).unwrap());

        // Missing column and wrong Arrow column type return `ChangedRowsInvalid`.
        let mut wrong = StringBuilder::new();
        wrong.append_value("not-a-vector");
        let missing_col =
            RecordBatch::try_from_iter([("single", Arc::new(wrong.finish()) as ArrayRef)]).unwrap();
        assert_eq!(
            valid_named_vectors(&config, &missing_col, 0),
            Err(WriterError::ChangedRowsInvalid)
        );
        let mut s1 = StringBuilder::new();
        s1.append_value("bad");
        let mut s2 = StringBuilder::new();
        s2.append_value("bad");
        let wrong_type = RecordBatch::try_from_iter([
            ("single", Arc::new(s1.finish()) as ArrayRef),
            ("multi", Arc::new(s2.finish()) as ArrayRef),
        ])
        .unwrap();
        assert_eq!(
            valid_named_vectors(&config, &wrong_type, 0),
            Err(WriterError::ChangedRowsInvalid)
        );

        // Float16 element type validates stored f16 vectors cleanly.
        let f16_config = fyrr_core::config::parse(
            "[namespace]\nname='named-vec-f16'\n\
             dense_element='f16'\n\
             [namespace.write_api]\nopen=true\n\
             [storage]\nuri='file:///tmp/x'\n\
             [embedding]\nendpoint='http://127.0.0.1:9/v1'\ndimensions=8\n\
             [namespace.vectors.single]\ndimensions=8\n",
        )
        .unwrap()
        .config;
        let mut f16_ok = FixedSizeListBuilder::new(Float16Builder::new(), 8);
        f16_ok.values().append_slice(&unit.map(f16::from_f32));
        f16_ok.append(true);
        let batch_f16 =
            RecordBatch::try_from_iter([("single", Arc::new(f16_ok.finish()) as ArrayRef)])
                .unwrap();
        assert!(valid_named_vectors(&f16_config, &batch_f16, 0).unwrap());

        // Read-only `verify_config` succeeds for a reranker namespace even when the
        // CLI config has no `[namespace.rerank]` section.
        let rerank_config = fyrr_core::config::parse(
            "[namespace]\nname='rerank-verify'\n\
             [namespace.rerank]\nendpoint='http://127.0.0.1:9/rerank'\nmodel='bge'\n\
             candidates=50\nweight=0.5\ndeadline='1s'\n\
             spend_limit_microusd=100\nmax_call_cost_microusd=10\n\
             [storage]\nuri='file:///tmp/x'\n\
             [embedding]\nendpoint='http://127.0.0.1:9/v1'\ndimensions=8\n",
        )
        .unwrap()
        .config;
        let rerank_settings = rerank_config.namespace_settings();
        let cli_without_rerank = fyrr_core::config::parse(
            "[namespace]\nname='rerank-verify'\n\
             [storage]\nuri='file:///tmp/x'\n\
             [embedding]\nendpoint='http://127.0.0.1:9/v1'\n",
        )
        .unwrap()
        .config;
        assert!(cli_without_rerank.with_settings(&rerank_settings).is_none());
        let overlaid = verify_config(&cli_without_rerank, &rerank_settings).unwrap();
        assert_eq!(overlaid.embedding.dimensions, 8);
    }
}
