use super::*;
use fyrr_core::pages::digest;
use lance_io::object_store::WrappingObjectStore;
use object_store::ObjectStoreExt;

/// The size and digest of what was recorded.
fn plain(written: Written) -> (u64, String) {
    (written.size, written.digest)
}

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
    let held: usize = crate::sync::lock(&recorder.map)
        .iter()
        .map(|(path, entry)| path.len() + entry.written.digest.len() + size_of::<(String, Entry)>())
        .sum();
    eprintln!(
        "recorder: {} entries, {held} B",
        crate::sync::lock(&recorder.map).len()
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
            recorder.take(key).map(plain),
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
            recorder.take(path.as_ref()).map(plain),
            Some((bytes.len() as u64, digest(&bytes))),
            "cut at {cut}"
        );
    }
    let path = Path::from("aborted");
    let mut upload = store.put_multipart(&path).await.unwrap();
    upload.put_part(bytes.clone().into()).await.unwrap();
    upload.abort().await.unwrap();
    assert!(recorder.take("aborted").is_none());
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
        assert!(recorder.take("published").is_none(), "rename {rename}");
    }
    // Recorded bytes move with their object.
    store.put(&from, "written".into()).await.unwrap();
    store.rename(&from, &to).await.unwrap();
    assert_eq!(
        recorder.take("published").map(plain),
        Some((7, digest(b"written")))
    );
    assert!(recorder.take("staged").is_none());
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
        recorder.insert(
            path,
            Written {
                size: 1,
                digest: digest(b"x"),
                sidecar: None,
            },
        );
    }
    recorder.forget("s3://bucket/root/namespaces/a/dataset.lance");
    let mut left: Vec<_> = crate::sync::lock(&recorder.map).keys().cloned().collect();
    left.sort();
    assert_eq!(
        left,
        [
            "root/namespaces/a/dataset.lance2/data/x.lance",
            "root/namespaces/b/dataset.lance/_versions/1.manifest",
        ]
    );
    recorder.forget("file-object-store:///root/namespaces/b/dataset.lance");
    assert_eq!(crate::sync::lock(&recorder.map).len(), 1);
}

fn sample(len: usize) -> Vec<u8> {
    (0..len).map(|i| u8::try_from(i % 251).unwrap()).collect()
}

/// An object above the threshold is recorded with its sidecar while the budget
/// has room for it, and gives the room back when the sidecar is dropped; one
/// without room, or at most the threshold, keeps its digest alone.
#[tokio::test]
async fn an_object_above_the_threshold_keeps_its_sidecar_while_there_is_room() {
    let bytes = sample((2 << 20) + 1);
    let need = usize::try_from(fyrr_core::pages::sidecar_len(bytes.len() as u64)).unwrap();
    let budget = Arc::new(Semaphore::new(need));
    let recorder = Recorder::with_budget(budget.clone());
    let store = recorder.wrap("memory", Arc::new(memory::InMemory::new()));
    for path in ["first", "second", "small"] {
        let bytes = if path == "small" {
            sample(1 << 20)
        } else {
            bytes.clone()
        };
        store.put(&Path::from(path), bytes.into()).await.unwrap();
    }
    assert_eq!(budget.available_permits(), 0);
    let first = recorder.take("first").unwrap();
    let parts = first.sidecar.as_ref().unwrap().parts.concat();
    assert!(fyrr_core::pages::sidecar_holds(
        &parts,
        first.size,
        &first.digest
    ));
    assert_eq!(plain(first), (bytes.len() as u64, digest(&bytes)));
    assert_eq!(budget.available_permits(), need);
    let second = recorder.take("second").unwrap();
    assert!(second.sidecar.is_none());
    assert_eq!(plain(second), (bytes.len() as u64, digest(&bytes)));
    assert!(recorder.take("small").unwrap().sidecar.is_none());
}

/// A sidecar kept for an object that no publication takes, as of a commit
/// that failed before its publication, gives its room back once it is
/// `release`d at its age: the digest stays, without the sidecar. A younger one
/// keeps it.
#[tokio::test]
async fn an_object_no_publication_takes_gives_its_room_back() {
    let bytes = sample((2 << 20) + 1);
    let need = usize::try_from(fyrr_core::pages::sidecar_len(bytes.len() as u64)).unwrap();
    let budget = Arc::new(Semaphore::new(need));
    let recorder = Recorder::with_budget(budget.clone());
    let store = recorder.wrap("memory", Arc::new(memory::InMemory::new()));
    store
        .put(&Path::from("left"), bytes.clone().into())
        .await
        .unwrap();
    assert_eq!(budget.available_permits(), 0);
    recorder.release(std::time::Duration::from_secs(600));
    assert_eq!(budget.available_permits(), 0, "younger than the age");
    recorder.release(std::time::Duration::ZERO);
    assert_eq!(budget.available_permits(), need);
    let left = recorder.take("left").unwrap();
    assert!(left.sidecar.is_none());
    assert_eq!(plain(left), (bytes.len() as u64, digest(&bytes)));
}

/// A multipart upload takes its sidecar's room part by part, and while a part
/// grows the levels, room for the levels it may move too: with room for that,
/// the sidecar is the one a single put keeps; once a part finds none, it keeps
/// the digest alone and gives back what it held.
#[tokio::test]
async fn a_multipart_upload_keeps_its_sidecar_only_with_room_for_every_part() {
    use fyrr_core::pages::{ENTRY_BYTES, levels, sidecar_len};
    let bytes = sample((3 << 20) + 17);
    let (mut need, mut moving, mut len) = (0, 0, 0);
    for part in bytes.chunks(1 << 20) {
        len += part.len() as u64;
        need = need.max(sidecar_len(len) + moving);
        moving = levels(len).iter().sum::<u64>() * ENTRY_BYTES as u64;
    }
    let need = usize::try_from(need).unwrap();
    for (room, kept) in [(need, true), (need - 1, false)] {
        let budget = Arc::new(Semaphore::new(room));
        let recorder = Recorder::with_budget(budget.clone());
        let store = recorder.wrap("memory", Arc::new(memory::InMemory::new()));
        let mut upload = store.put_multipart(&Path::from("parts")).await.unwrap();
        for part in bytes.chunks(1 << 20) {
            upload.put_part(part.to_vec().into()).await.unwrap();
        }
        upload.complete().await.unwrap();
        let written = recorder.take("parts").unwrap();
        assert_eq!(written.sidecar.is_some(), kept, "room {room}");
        if let Some(sidecar) = &written.sidecar {
            let mut table = Table::keeping();
            table.update(&bytes);
            assert_eq!(
                sidecar.parts.concat(),
                table.finish_sidecar().1.unwrap().concat()
            );
        }
        assert_eq!(plain(written), (bytes.len() as u64, digest(&bytes)));
        assert_eq!(budget.available_permits(), room);
    }
}
