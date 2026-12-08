use super::*;
use fyrr_core::pages::digest;
use lance_io::object_store::WrappingObjectStore;
use object_store::ObjectStoreExt;

/// Every file Lance leaves in a local dataset after a write, an index build,
/// an append, a delete and a compaction was recorded from the bytes on their way to storage,
/// with the digest of the bytes on disk: none needs reading back.
#[tokio::test]
#[allow(clippy::print_stderr)] // the recorder's size, which #105's PR reports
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
    // As the writer opens a dataset: every write goes through the object store.
    let uri = format!("file-object-store://{}", root.display());
    lance::Dataset::write(
        RecordBatchIterator::new(vec![Ok(batch(0))], schema.clone()),
        &uri,
        Some(params(WriteMode::Create)),
    )
    .await
    .unwrap()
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
        &uri,
        Some(params(WriteMode::Append)),
    )
    .await
    .unwrap();
    dataset.delete("id < 10").await.unwrap();
    lance::dataset::optimize::compact_files(&mut dataset, Default::default(), None)
        .await
        .unwrap();
    // What the recorder holds when nothing is published: every entry, as in a
    // compaction before its publication takes them.
    let held: usize = crate::sync::lock(&recorder.0)
        .iter()
        .map(|(path, (_, digest))| path.len() + digest.len() + size_of::<(String, Written)>())
        .sum();
    eprintln!(
        "recorder: {} entries, {held} B",
        crate::sync::lock(&recorder.0).len()
    );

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
    // Recorded under the prefix `forget` computes from the dataset's URI.
    let prefix = dataset_prefix(&uri).unwrap();
    for file in &files {
        assert!(file.to_str().unwrap()[1..].starts_with(&prefix), "{file:?}");
    }
    for file in files {
        let bytes = std::fs::read(&file).unwrap();
        let key = file.to_str().unwrap().trim_start_matches('/');
        assert_eq!(
            recorder.take(key),
            Some((bytes.len() as u64, digest(&bytes))),
            "{key}"
        );
    }
    std::fs::remove_dir_all(root).unwrap();
}

/// A multipart upload is digested across its parts, cut anywhere, as one put
/// of the same bytes; an aborted one records nothing.
#[tokio::test]
async fn a_multipart_upload_has_the_digest_of_its_bytes() {
    let recorder = Recorder::default();
    let store = recorder.wrap("memory", Arc::new(memory::InMemory::new()));
    let bytes: Vec<u8> = (0..3 * 4096 + 17).map(|i| (i % 251) as u8).collect();
    for cut in [0, 1, 4095, 4096, 4097, bytes.len()] {
        let path = Path::from(format!("parts-{cut}"));
        let mut upload = store.put_multipart(&path).await.unwrap();
        upload.put_part(bytes[..cut].to_vec().into()).await.unwrap();
        upload.put_part(bytes[cut..].to_vec().into()).await.unwrap();
        upload.complete().await.unwrap();
        assert_eq!(
            recorder.take(path.as_ref()),
            Some((bytes.len() as u64, digest(&bytes))),
            "cut at {cut}"
        );
    }
    let path = Path::from("aborted");
    let mut upload = store.put_multipart(&path).await.unwrap();
    upload.put_part(bytes.clone().into()).await.unwrap();
    upload.abort().await.unwrap();
    assert_eq!(recorder.take("aborted"), None);
}

/// An object this process did not write, renamed or copied over one it did,
/// leaves no digest behind for the new bytes: a publication reads them back.
#[tokio::test]
async fn a_rename_or_copy_of_unrecorded_bytes_clears_the_destination() {
    let recorder = Recorder::default();
    let inner: Arc<dyn ObjectStore> = Arc::new(memory::InMemory::new());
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
    assert_eq!(recorder.take("published"), Some((7, digest(b"written"))));
    assert_eq!(recorder.take("staged"), None);
}

/// Forgetting a dataset forgets every object under its URI and none of another
/// dataset's, also one whose name it begins.
#[test]
fn forget_drops_only_the_objects_of_its_dataset() {
    let recorder = Recorder::default();
    for path in [
        "root/namespaces/a/dataset.lance/_versions/1.manifest",
        "root/namespaces/a/dataset.lance/data/x.lance",
        "root/namespaces/a/dataset.lance2/data/x.lance",
        "root/namespaces/b/dataset.lance/_versions/1.manifest",
    ] {
        recorder.insert(path, (1, digest(b"x")));
    }
    recorder.forget("s3://bucket/root/namespaces/a/dataset.lance");
    let mut left: Vec<_> = crate::sync::lock(&recorder.0).keys().cloned().collect();
    left.sort();
    assert_eq!(
        left,
        [
            "root/namespaces/a/dataset.lance2/data/x.lance",
            "root/namespaces/b/dataset.lance/_versions/1.manifest",
        ]
    );
    recorder.forget("file-object-store:///root/namespaces/b/dataset.lance");
    assert_eq!(crate::sync::lock(&recorder.0).len(), 1);
}
