//! Lance steps of a commit: staged fragments, transactions, native steps and indexes.

use crate::lease::LeaseGuard;
use crate::prepare::store_params;
use crate::{Result, WriterError};
use fyrr_core::config::Config;
use fyrr_core::publication::*;
use lance::Dataset;
use lance::dataset::transaction::Operation;
use lance_index::IndexType;
use object_store::ObjectStoreExt;
use std::sync::Arc;

pub(crate) async fn apply_staged(
    config: &Config,
    dataset: &mut Dataset,
    lease: &LeaseGuard,
    lineage: &mut CommitLineage,
    keys: Vec<String>,
    new_fragments: Vec<lance::table::format::Fragment>,
) -> Result<()> {
    if keys.is_empty() && new_fragments.is_empty() {
        return Ok(());
    }
    lease.head().await?;
    let (updated_fragments, removed_fragment_ids) = if keys.is_empty() {
        (Vec::new(), Vec::new())
    } else {
        let staged =
            lance::dataset::DeleteBuilder::new(Arc::new(dataset.clone()), keys.join(" OR "))
                .execute_uncommitted()
                .await
                .map_err(|error| {
                    if is_not_found(&error) {
                        WriterError::Storage(crate::StorageCause::NotFound)
                    } else {
                        WriterError::DeleteStageFailed
                    }
                })?;
        let Operation::Delete {
            updated_fragments,
            deleted_fragment_ids,
            ..
        } = staged.transaction.operation
        else {
            unreachable!("a staged delete is a Delete operation");
        };
        (updated_fragments, deleted_fragment_ids)
    };
    // Vertical Update: existing physical fields are unchanged; only delete vectors move.
    // New row values live in new_fragments, whose indexes are built as deltas.
    let fields_modified = Vec::new();
    let operation = Operation::Update {
        removed_fragment_ids,
        updated_fragments,
        new_fragments,
        fields_modified,
        compacted_sstables: Vec::new(),
        mem_wal_dir_id: None,
        fields_for_preserving_frag_bitmap: Vec::new(),
        update_mode: None,
        inserted_rows_filter: None,
        updated_fragment_offsets: None,
    };
    commit_operation(
        config,
        dataset,
        lease,
        lineage,
        operation,
        WriterError::NativeUpdateFailed,
    )
    .await
}

pub(super) async fn commit_operation(
    config: &Config,
    dataset: &mut Dataset,
    lease: &LeaseGuard,
    lineage: &mut CommitLineage,
    operation: Operation,
    error: WriterError,
) -> Result<()> {
    let before = dataset.version().version;
    let read = Arc::new(dataset.clone());
    let e_tag = read.manifest_location().e_tag.clone();
    let params = e_tag.is_none().then(|| store_params(config)).transpose()?;
    *dataset = native_step(
        lease,
        async {
            // Main's commit from the URI opened the latest version first, which
            // failed a commit whose read version is gone (the namespace deleted,
            // or written again with fewer versions) as not found before it
            // wrote anything. Onto the handle in hand, with its store and
            // commit handler, Lance still lists the versions after `before`
            // and resolves conflicts with them, but builds on the handle's
            // manifest: one HEAD of that manifest keeps the failure, and a
            // different ETag there (the namespace re-created over the same
            // path) fails it too rather than publish the old fragments. A
            // handle without an ETag commits as on main.
            let Some(e_tag) = e_tag else {
                return Dataset::commit(
                    fyrr_storage::dataset_uri(config).as_str(),
                    operation,
                    Some(before),
                    params,
                    None,
                    read.session(),
                    false,
                )
                .await;
            };
            let path = &read.manifest_location().path;
            let meta = read
                .object_store(None)
                .await?
                .inner
                .head(path)
                .await
                .map_err(lance::Error::from)?;
            if meta.e_tag.as_deref() != Some(e_tag.as_str()) {
                return Err(lance::Error::from(object_store::Error::NotFound {
                    path: path.to_string(),
                    source: "the read version's manifest was replaced".into(),
                }));
            }
            Dataset::commit(
                read.clone(),
                operation,
                Some(before),
                None,
                None,
                read.session(),
                false,
            )
            .await
        },
        error,
    )
    .await?;
    record_transaction(dataset, lineage, before).await
}

pub(crate) async fn record_transaction(
    dataset: &Dataset,
    lineage: &mut CommitLineage,
    before: u64,
) -> Result<()> {
    let version = dataset.version().version;
    if version == before {
        return Ok(());
    }
    if version.checked_sub(1) != Some(before) {
        return Err(WriterError::ForeignLineage);
    }
    // The transaction this commit wrote, read through the manifest in hand:
    // its UUID is what `verify_lineage` finds again at publication. Without
    // it, a version replaced after this commit by one with the same read
    // version (a namespace deleted and written again) would pass there, so
    // both reads stay.
    let tx = dataset
        .read_version_transaction(version)
        .await?
        .transaction
        .ok_or(WriterError::ForeignLineage)?;
    if tx.read_version != before {
        return Err(WriterError::ForeignLineage);
    }
    lineage.transactions.push(LineageTransaction {
        version,
        transaction_id: tx.uuid,
    });
    Ok(())
}

fn is_not_found_cause(error: &(dyn std::error::Error + 'static)) -> bool {
    let mut current: Option<&(dyn std::error::Error + 'static)> = Some(error);
    while let Some(err) = current {
        if let Some(lance_err) = err.downcast_ref::<lance::Error>() {
            return is_not_found(lance_err);
        }
        if let Some(store_err) = err.downcast_ref::<object_store::Error>()
            && matches!(store_err, object_store::Error::NotFound { .. })
        {
            return true;
        }
        if let Some(io_err) = err.downcast_ref::<std::io::Error>()
            && io_err.kind() == std::io::ErrorKind::NotFound
        {
            return true;
        }
        current = err.source();
    }
    false
}

/// Whether `error` (or a carried source error) reports a missing dataset or
/// storage object/file, excluding ambiguous commit-status errors and logical
/// Lance lookup misses (`IndexNotFound`, `VersionNotFound`, `RefNotFound`).
pub(crate) fn is_not_found(error: &lance::Error) -> bool {
    if error.is_commit_status_unknown() {
        return false;
    }
    match error {
        lance::Error::DatasetNotFound { .. } | lance::Error::NotFound { .. } => true,
        lance::Error::IO { source, .. } => is_not_found_cause(source.as_ref()),
        lance::Error::Wrapped { error, .. } | lance::Error::External { source: error } => {
            is_not_found_cause(error.as_ref())
        }
        lance::Error::Shared { source } => is_not_found(source),
        _ => std::error::Error::source(error).is_some_and(is_not_found_cause),
    }
}

pub(crate) async fn native_step<T>(
    lease: &LeaseGuard,
    work: impl std::future::Future<Output = lance::Result<T>>,
    error: WriterError,
) -> Result<T> {
    lease.head().await?;
    let result = work.await;
    lease.head().await?;
    result.map_err(|cause| {
        if is_not_found(&cause) {
            WriterError::Storage(crate::StorageCause::NotFound)
        } else {
            error
        }
    })
}

pub(super) const INDEXES: &[(&str, &str, IndexType)] = &[
    ("vector", "vector_idx", IndexType::Vector),
    ("readers", "readers_idx", IndexType::LabelList),
    ("record_id", "record_id_idx", IndexType::BTree),
    ("root_id", "root_id_idx", IndexType::BTree),
    ("source_id", "source_id_idx", IndexType::Bitmap),
    ("source_uri", "source_uri_idx", IndexType::BTree),
    ("source_type", "source_type_idx", IndexType::Bitmap),
    ("project", "project_idx", IndexType::Bitmap),
    ("author", "author_idx", IndexType::Bitmap),
    ("updated_at", "updated_at_idx", IndexType::BTree),
    ("attributes", "attributes_idx", IndexType::LabelList),
    ("searchable_text", "fts_idx", IndexType::Inverted),
];

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{RecordBatch, RecordBatchIterator, StringArray};
    use arrow_schema::{DataType, Field, Schema};

    /// `native_step` and `apply_staged` preserve `StorageCause::NotFound` so
    /// callers fail fast when a namespace is deleted mid-commit, while keeping
    /// stage-specific error codes for other storage failures.
    #[tokio::test]
    async fn native_step_and_apply_staged_preserve_not_found_cause() {
        let (config, root) = crate::lease::tests::created("lance-not-found").await;
        let lease = LeaseGuard::acquire(&config).await.unwrap();
        let not_found = lance::Error::External {
            source: Box::new(object_store::Error::NotFound {
                path: "missing".into(),
                source: "gone".into(),
            }),
        };
        assert_eq!(
            native_step(
                &lease,
                async { Err::<(), _>(not_found) },
                WriterError::NativeUpdateFailed
            )
            .await
            .err(),
            Some(WriterError::Storage(crate::StorageCause::NotFound))
        );
        let generic = lance::Error::External {
            source: Box::new(object_store::Error::Generic {
                store: "test",
                source: "transient".into(),
            }),
        };
        assert_eq!(
            native_step(
                &lease,
                async { Err::<(), _>(generic) },
                WriterError::NativeUpdateFailed
            )
            .await
            .err(),
            Some(WriterError::NativeUpdateFailed)
        );
        // Logical Lance lookup misses (`IndexNotFound`) and ambiguous
        // `CommitStatusUnknown` wrapping a `NotFound` must keep the stage error.
        let index_missing = lance::Error::index_not_found("fts_idx");
        assert_eq!(
            native_step(
                &lease,
                async { Err::<(), _>(index_missing) },
                WriterError::IndexBuildFailed
            )
            .await
            .err(),
            Some(WriterError::IndexBuildFailed)
        );
        let commit_unknown = lance::Error::commit_status_unknown_source(
            2,
            Box::new(object_store::Error::NotFound {
                path: "2.manifest".into(),
                source: "gone".into(),
            }),
        );
        assert_eq!(
            native_step(
                &lease,
                async { Err::<(), _>(commit_unknown) },
                WriterError::NativeUpdateFailed
            )
            .await
            .err(),
            Some(WriterError::NativeUpdateFailed)
        );
        // Real dataset deleted on disk before `apply_staged` stages a delete.
        let schema = Arc::new(Schema::new(vec![Field::new(
            "root_id",
            DataType::Utf8,
            false,
        )]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(StringArray::from(vec!["d1"]))],
        )
        .unwrap();
        let uri = fyrr_storage::dataset_uri(&config);
        let mut dataset = Dataset::write(
            RecordBatchIterator::new([Ok(batch.clone())], schema.clone()),
            &uri,
            None,
        )
        .await
        .unwrap();
        // New rows staged while the dataset existed, then the dataset deleted:
        // the commit of only new fragments stages nothing that reads it.
        let staged = lance::dataset::InsertBuilder::new(Arc::new(dataset.clone()))
            .with_params(&lance::dataset::WriteParams {
                mode: lance::dataset::WriteMode::Append,
                ..Default::default()
            })
            .execute_uncommitted(vec![batch.clone()])
            .await
            .unwrap();
        let Operation::Append { fragments } = staged.operation else {
            unreachable!("a staged insert is an Append");
        };
        std::fs::remove_dir_all(root.join("namespaces/lance-not-found/dataset.lance")).unwrap();
        let mut lineage = crate::maintenance::lineage(&lease, &lease.head().await.unwrap());
        let err = apply_staged(
            &config,
            &mut dataset,
            &lease,
            &mut lineage,
            vec!["root_id = 'd1'".into()],
            Vec::new(),
        )
        .await
        .unwrap_err();
        assert_eq!(err, WriterError::Storage(crate::StorageCause::NotFound));
        let err = apply_staged(
            &config,
            &mut dataset,
            &lease,
            &mut lineage,
            Vec::new(),
            fragments.clone(),
        )
        .await
        .unwrap_err();
        assert_eq!(err, WriterError::Storage(crate::StorageCause::NotFound));
        assert!(
            !root
                .join("namespaces/lance-not-found/dataset.lance/_versions")
                .exists(),
            "a commit onto a deleted dataset writes no version"
        );
        // The dataset written again over the same manifest path: the handle's
        // manifest is not the one there now, so the commit fails before it
        // writes instead of publishing the old handle's fragments.
        Dataset::write(RecordBatchIterator::new([Ok(batch)], schema), &uri, None)
            .await
            .unwrap();
        let err = apply_staged(
            &config,
            &mut dataset,
            &lease,
            &mut lineage,
            Vec::new(),
            fragments,
        )
        .await
        .unwrap_err();
        assert_eq!(err, WriterError::Storage(crate::StorageCause::NotFound));
        assert_eq!(
            Dataset::open(&uri)
                .await
                .unwrap()
                .latest_version_id()
                .await
                .unwrap(),
            1,
            "a commit onto a re-created dataset writes no version"
        );
        lease.release().await.unwrap();
        std::fs::remove_dir_all(root).unwrap();
    }
}
