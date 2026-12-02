use super::*;

/// Every file Lance leaves in a local dataset after a write, an index build,
/// an append and a delete was recorded from the bytes on their way to storage,
/// with the digest of the bytes on disk: none needs reading back.
#[tokio::test]
async fn every_file_lance_writes_through_the_recorder_has_its_digest() {
    use arrow_array::{Int64Array, RecordBatch, RecordBatchIterator, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use lance::dataset::{WriteMode, WriteParams};
    use lance::index::DatasetIndexExt;
    use lance_index::IndexType;
    use lance_index::scalar::ScalarIndexParams;

    let recorder = Recorder::default();
    let root = crate::repo().join("target/lance-pin").join(format!(
        "written-{}-{}",
        std::process::id(),
        fyrr_core::clock::now().timestamp_nanos_opt().unwrap()
    ));
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("text", DataType::Utf8, false),
    ]));
    let batch = |first: i64| {
        RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(first..first + 5000)),
                Arc::new(StringArray::from_iter_values(
                    (first..first + 5000).map(|i| format!("row {i} ").repeat(20)),
                )),
            ],
        )
        .unwrap()
    };
    let params = |mode| WriteParams {
        mode,
        store_params: Some(lance_io::object_store::ObjectStoreParams {
            object_store_wrapper: Some(Arc::new(recorder.clone())),
            ..Default::default()
        }),
        ..Default::default()
    };
    let uri = root.to_str().unwrap();
    let mut dataset = lance::Dataset::write(
        RecordBatchIterator::new(vec![Ok(batch(0))], schema.clone()),
        uri,
        Some(params(WriteMode::Create)),
    )
    .await
    .unwrap();
    dataset
        .create_index(
            &["id"],
            IndexType::BTree,
            None,
            &ScalarIndexParams::default(),
            false,
        )
        .await
        .unwrap();
    let mut dataset = lance::Dataset::write(
        RecordBatchIterator::new(vec![Ok(batch(5000))], schema.clone()),
        uri,
        Some(params(WriteMode::Append)),
    )
    .await
    .unwrap();
    dataset.delete("id < 10").await.unwrap();

    let mut files = Vec::new();
    let mut pending = vec![root.clone()];
    while let Some(directory) = pending.pop() {
        for entry in std::fs::read_dir(directory).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                pending.push(path);
            } else {
                files.push(path);
            }
        }
    }
    let classes: std::collections::BTreeSet<_> = files
        .iter()
        .filter_map(|file| file.strip_prefix(&root).ok()?.iter().next())
        .map(|class| class.to_string_lossy().into_owned())
        .collect();
    for class in [
        "data",
        "_indices",
        "_deletions",
        "_versions",
        "_transactions",
    ] {
        assert!(classes.contains(class), "no {class} file in {classes:?}");
    }
    for file in files {
        let bytes = std::fs::read(&file).unwrap();
        let key = file.to_str().unwrap().trim_start_matches('/');
        assert_eq!(
            recorder.take(key),
            Some((
                bytes.len() as u64,
                format!("sha256:{}", hex::encode(Sha256::digest(&bytes)))
            )),
            "{key}"
        );
    }
    std::fs::remove_dir_all(root).unwrap();
}

/// An object this process did not write, renamed or copied over one it did,
/// leaves no digest behind for the new bytes: a publication reads them back.
#[tokio::test]
async fn a_rename_or_copy_of_unrecorded_bytes_clears_the_destination() {
    use lance_io::object_store::WrappingObjectStore;
    use object_store::ObjectStoreExt;
    let recorder = Recorder::default();
    let inner: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let store = recorder.wrap("memory", inner.clone());
    let (from, to) = (Path::from("staged"), Path::from("published"));
    for rename in [true, false] {
        store.put(&to, "written".into()).await.unwrap();
        inner.put(&from, "foreign".into()).await.unwrap();
        if rename {
            store.rename(&from, &to).await.unwrap();
        } else {
            store.copy(&from, &to).await.unwrap();
        }
        assert_eq!(recorder.take("published"), None, "rename {rename}");
    }
    // Recorded bytes move with their object.
    store.put(&from, "written".into()).await.unwrap();
    store.rename(&from, &to).await.unwrap();
    assert_eq!(
        recorder.take("published"),
        Some((
            7,
            format!("sha256:{}", hex::encode(Sha256::digest(b"written")))
        ))
    );
    assert_eq!(recorder.take("staged"), None);
}
