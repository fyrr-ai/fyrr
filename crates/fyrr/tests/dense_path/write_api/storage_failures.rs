//! Storage that fails under a write: a damaged head, rows it did not take
//! or read, refusals before they are applied and the index files it lists.
use super::*;

/// A serving head or a policy that is damaged is the fault of what is stored, not of
/// the request: every write route answers it as storage that cannot be read.
#[tokio::test]
#[ignore = "real writer on local storage; scripts/ci"]
async fn identity_write_api_answers_a_damaged_head_as_a_server_error_on_storage() {
    let (config, _root, writer) = started("open = true").await;
    let rows = json!({"upserts": [{"id": "a", "text": "a", "vector": vector(0, 1024)}]});
    let name = "dense-fixture";
    assert_eq!(writer.post(WRITE_KEY, name, &rows).await.0, 200);
    // A head put back holds no lease.
    held_lease(&config).await.release().await.unwrap();
    let head = storage(&config).join("head.json");
    let served: Value = serde_json::from_slice(&std::fs::read(&head).unwrap()).unwrap();
    let policy = storage(&config).join(served["policy"]["object"].as_str().unwrap());
    let unavailable = (503, json!({"error": "unavailable"}));
    let schema = json!({"settings": {"attributes": {"owner": "string"}}});
    for damaged in [&head, &policy] {
        let stored = std::fs::read(damaged).unwrap();
        std::fs::write(damaged, "{}").unwrap();
        let mut answers = vec![
            writer.post(WRITE_KEY, name, &rows).await,
            writer.post(WRITE_KEY, name, &schema).await,
            writer.frozen(ADMIN_KEY, name, true).await,
        ];
        if damaged == &head {
            // A deletion does not need the policy.
            answers.push(writer.deleted(ADMIN_KEY, name).await);
        }
        for answer in answers {
            assert_eq!(answer, unavailable, "{}", damaged.display());
        }
        std::fs::write(damaged, stored).unwrap();
    }
    // What a newer release wrote is not this writer's to write.
    let newer = json!({"error": "newer_release_required"});
    let pointer = |name: &str| storage(&config).join(served[name]["object"].as_str().unwrap());
    let identity = pointer("identity");
    let manifest = storage(&config).join(served["content"]["manifest"].as_str().unwrap());
    for document in [&head, &policy, &identity, &manifest] {
        let stored = std::fs::read(document).unwrap();
        let mut written: Value = serde_json::from_slice(&stored).unwrap();
        let version = written["schema_version"].as_str().unwrap();
        written["schema_version"] = version.replace('.', ".9").into();
        let bytes = serde_json::to_vec_pretty(&written).unwrap();
        std::fs::write(document, &bytes).unwrap();
        let mut answers = Vec::new();
        let mut pointed = served.clone();
        for (field, named) in [("policy", &policy), ("identity", &identity)] {
            if document == named {
                pointed[field]["digest"] = fyrr_core::limits::digest(&bytes).into();
            }
        }
        if document == &head {
            answers.push(writer.deleted(ADMIN_KEY, name).await);
        } else {
            std::fs::write(&head, serde_json::to_vec_pretty(&pointed).unwrap()).unwrap();
        }
        // Not kept waiting until it gives up.
        let posted = writer.post(WRITE_KEY, name, &rows);
        let posted = tokio::time::timeout(std::time::Duration::from_secs(30), posted).await;
        answers.push(posted.expect("the write is answered"));
        if document == &head || document == &policy {
            answers.push(writer.post(WRITE_KEY, name, &schema).await);
            answers.push(writer.frozen(ADMIN_KEY, name, true).await);
        }
        for answer in answers {
            assert_eq!(answer, (503, newer.clone()), "{}", document.display());
        }
        assert_eq!(std::fs::read(document).unwrap(), bytes);
        std::fs::write(document, stored).unwrap();
    }
    std::fs::write(&head, serde_json::to_vec_pretty(&served).unwrap()).unwrap();
    // What the request holds stays its fault.
    let unknown = json!({"settings": {"attributs": {}}});
    assert_eq!(
        writer.post(WRITE_KEY, name, &unknown).await,
        (400, json!({"error": "settings_invalid"}))
    );
    assert_eq!(writer.post(WRITE_KEY, name, &rows).await.0, 200);
}

/// A request that storage fails while its rows are written leaves no data file,
/// whether or not storage has one by then.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real writer on local storage; scripts/ci"]
async fn identity_write_api_removes_the_rows_that_storage_failed_to_take_on_storage() {
    let _spill = crate::common::park("api-memory");
    use super::boundary::{BoundaryHook, proxied, proxy_at_boundary};
    use std::sync::{Arc, Mutex, atomic::AtomicBool};
    let (config, root) = setup_sized(Backend::Local, 0);
    let address = free_address();
    configure(&config, &address, "open = true");
    let fault = Arc::new(Mutex::new(None::<(&str, bool)>));
    let armed = fault.clone();
    let hook: BoundaryHook = Arc::new(move |request: &str, _: &[u8], after: bool| {
        request.contains("/dataset.lance/data/")
            && armed
                .lock()
                .unwrap()
                .take_if(|(method, at)| request.starts_with(*method) && *at == after)
                .is_some()
    });
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    let (proxy, _guard) = proxy_at_boundary(endpoint, Arc::new(AtomicBool::new(false)), hook);
    let writer = Writer::start(&proxied(&config, &proxy), &root, address).await;
    let row = |id: &str| json!({"upserts": [{"id": id, "text": id, "vector": vector(0, 1024)}]});
    let first = row("first");
    assert_eq!(writer.post(WRITE_KEY, "dense-fixture", &first).await.0, 200);
    let before = objects(&config, "dataset.lance/data");
    // The file is refused, written without an answer, and not read back.
    for boundary in [("PUT ", false), ("PUT ", true), ("GET ", false)] {
        *fault.lock().unwrap() = Some(boundary);
        let answer = writer.post(WRITE_KEY, "dense-fixture", &row("lost")).await;
        assert_eq!(answer, (503, json!({"error": "unavailable"})));
        assert_eq!(*fault.lock().unwrap(), None);
        removed(&config, &before).await;
    }
    assert_eq!(stored(&config, "root_id = 'lost'").await.num_rows(), 0);
    let repeat = writer.post(WRITE_KEY, "dense-fixture", &row("lost")).await;
    assert_eq!(repeat.0, 200);
    drop(writer);
    std::fs::remove_dir_all(root).unwrap();
}

/// A refused request is answered, and the writer stops, while storage does not
/// answer the removal of the request's data file.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real writer on local storage; scripts/ci"]
async fn identity_write_api_answers_before_the_rows_of_a_refused_write_are_removed_on_storage() {
    let _spill = crate::common::park("api-memory");
    use super::boundary::{RequestGate, proxied, proxy_at_boundary};
    use std::sync::{Arc, atomic::AtomicBool};
    for answered in [true, false] {
        let (config, root) = setup_sized(Backend::Local, 0);
        let address = free_address();
        configure(&config, &address, "open = true");
        let (gate, hook) = RequestGate::new(|request, _, after| {
            !after && request.starts_with("DELETE ") && request.contains("/dataset.lance/data/")
        });
        let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
        let (proxy, _guard) = proxy_at_boundary(endpoint, Arc::new(AtomicBool::new(false)), hook);
        let gate = gate; // Released before the proxy is joined.
        let mut writer = Writer::start(&proxied(&config, &proxy), &root, address).await;
        let row =
            |id: &str| json!({"upserts": [{"id": id, "text": id, "vector": vector(0, 1024)}]});
        let first = row("first");
        assert_eq!(writer.post(WRITE_KEY, "dense-fixture", &first).await.0, 200);
        let lease = held_lease(&config).await;
        let before = objects(&config, "dataset.lance/data").len();
        let body = row("frozen");
        let answer = async {
            let answer = writer.post(WRITE_KEY, "dense-fixture", &body);
            tokio::time::timeout(Duration::from_secs(60), answer).await
        };
        let (answer, ()) = tokio::join!(answer, async {
            staged(&config, before, 1).await;
            let loaded = fyrr_core::config::load(&config).unwrap();
            fyrr_writer::commit::set_read_only_held(&loaded.config, &lease, true)
                .await
                .unwrap();
            lease.release().await.unwrap();
        });
        assert_eq!(
            answer,
            Ok((409, json!({"error": "namespace_read_only"}))),
            "the answer waits"
        );
        gate.entered_async().await;
        let stopping = Instant::now();
        Command::new("kill")
            .args(["-TERM", &writer.child.id().to_string()])
            .status()
            .unwrap();
        let mut held = true;
        wait_until_async(
            "the writer exits",
            Duration::from_secs(20),
            Duration::from_millis(50),
            async || {
                if let Some(exit) = writer.child.try_wait().unwrap() {
                    return Ok(exit);
                }
                if answered && held && stopping.elapsed() > Duration::from_secs(1) {
                    gate.release();
                    held = false;
                }
                Err("running")
            },
        )
        .await;
        // A writer that stops waits for the removal, but not for long.
        assert_eq!(held, !answered);
        gate.release();
        if answered {
            assert_eq!(objects(&config, "dataset.lance/data").len(), before);
        }
        drop(writer);
        std::fs::remove_dir_all(root).unwrap();
    }
}

/// The rows of a write cannot be read in a try at each read of its publication after the
/// first one, on a first publication and on a later one: it is tried again, not refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real HTTP, CLI and local storage; scripts/ci"]
async fn identity_write_api_rows_that_are_not_read_for_a_moment_are_read_again_on_storage() {
    unread_for_a_moment(Backend::Local).await;
}

/// On S3 the scan of the rows fails as well: Lance reads a local file past the proxy.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real HTTP, CLI and S3; scripts/ci"]
async fn rows_that_are_not_read_for_a_moment_are_read_again_on_real_s3() {
    unread_for_a_moment(Backend::S3).await;
}

async fn unread_for_a_moment(backend: Backend) {
    let _spill = crate::common::park("api-memory");
    use super::boundary::{BoundaryHook, proxied, proxy_at_boundary};
    use std::sync::{Arc, Mutex, atomic::AtomicBool};
    let (config, root) = setup_sized(backend, 0);
    let address = free_address();
    configure(&config, &address, "open = true");
    let text = std::fs::read_to_string(&config).unwrap();
    std::fs::write(&config, text + "[writer.serve]\nmaintenance=false\n").unwrap();
    // The reads to pass before they fail until the try ends, which gives its lease
    // back: Lance repeats a read. How many tries failed: each passes one read more.
    let fault = Arc::new(Mutex::new((0usize, 0usize, false)));
    let armed = fault.clone();
    let hook: BoundaryHook = Arc::new(move |request: &str, _: &[u8], after: bool| {
        let (pass, tries, failing) = &mut *armed.lock().unwrap();
        if !after && *failing && request.starts_with("PUT ") && request.contains("/head.json") {
            *failing = false;
            *pass = 1 + *tries;
        }
        if after || !request.starts_with("GET ") || !request.contains("/dataset.lance/data/") {
            return false;
        }
        if !*failing && *pass > 0 {
            *pass -= 1;
            return false;
        }
        *tries += usize::from(!*failing);
        *failing = true;
        true
    });
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    let (proxy, _guard) = proxy_at_boundary(endpoint, Arc::new(AtomicBool::new(false)), hook);
    let writer = Writer::start(&proxied(&config, &proxy), &root, address).await;
    for id in ["first", "later"] {
        // The request reads its rows before it is queued, and each try before it begins.
        *fault.lock().unwrap() = (2, 0, false);
        let body = json!({"upserts": [{"id": id, "text": id, "vector": vector(0, 1024)}]});
        let answer = writer.post(WRITE_KEY, "dense-fixture", &body).await;
        assert_eq!(answer, (200, json!({"upserted": 1, "deleted": 0})), "{id}");
        let tries = fault.lock().unwrap().1;
        assert!(tries > 2, "{id}: {tries} tries failed");
        let rows = stored(&config, &format!("root_id = '{id}'")).await;
        assert_eq!(rows.num_rows(), 1, "{id}");
    }
    drop(writer);
    assert_eq!(success(&config, &["writer", "verify"])["verified"], true);
    std::fs::remove_dir_all(root).unwrap();
}

/// Two writes of the same documents wait, and the rows of the first cannot be read once:
/// it ends unpublished and leaves nothing, and the second is published. Also when the
/// head's answer is lost, and another process publishes before it is found. Where the
/// head was not written, both are judged again, in their order.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real HTTP, CLI and local storage; scripts/ci"]
async fn identity_write_api_rows_that_are_not_read_end_their_write_alone_on_storage() {
    let _spill = crate::common::park("api-memory");
    use super::boundary::{BoundaryHook, RequestGate, proxied, proxy_at_boundary};
    use std::sync::{Arc, Mutex, atomic::AtomicBool};
    // The head whose answer is lost, written or not, and whether another process
    // publishes before the next try.
    for (lost, takeover) in [
        (None, false),
        (Some(true), false),
        (Some(true), true),
        (Some(false), true),
    ] {
        let case = format!("lost: {lost:?}, takeover: {takeover}");
        let (config, root) = setup_sized(Backend::Local, 0);
        let address = free_address();
        configure(&config, &address, "open = true");
        let text = std::fs::read_to_string(&config).unwrap();
        std::fs::write(&config, text + "[writer.serve]\nmaintenance=false\n").unwrap();
        let (gate, head) = RequestGate::rejecting(move |request, body, after| {
            lost == Some(after)
                && request.starts_with("PUT ")
                && request.contains("/head.json")
                && serde_json::from_slice::<Value>(body)
                    .is_ok_and(|head| head["content"]["sequence"] == 2)
        });
        let unread = Arc::new(Mutex::new(None::<String>));
        let armed = unread.clone();
        let hook: BoundaryHook = Arc::new(move |request: &str, body: &[u8], after: bool| {
            let read = !after && request.starts_with("GET ");
            let file = armed
                .lock()
                .unwrap()
                .take_if(|file| read && request.contains(file.as_str()));
            file.is_some() || head(request, body, after)
        });
        let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
        let (proxy, _guard) = proxy_at_boundary(endpoint, Arc::new(AtomicBool::new(false)), hook);
        let gate = gate; // Released before the proxy is joined.
        let writer = Writer::start(&proxied(&config, &proxy), &root, address).await;
        let row = |id: &str, text: &str| json!({"id": id, "text": text, "vector": vector(0, 1024)});
        let first = json!({"upserts": [row("x", "old"), row("y", "old")]});
        let answer = writer.post(WRITE_KEY, "dense-fixture", &first).await;
        assert_eq!(answer.0, 200, "{case}");
        let before = objects(&config, "dataset.lance/data");
        let lease = held_lease(&config).await;
        let (a, b) = (
            json!({"upserts": [row("x", "a"), row("y", "a"), row("z", "a")]}),
            json!({"upserts": [row("y", "b")], "deletes": ["x"]}),
        );
        let second = async {
            enqueued(&writer, &config, before.len(), 1).await;
            let mut rows = objects(&config, "dataset.lance/data");
            rows.retain(|file| !before.contains(file));
            *unread.lock().unwrap() = rows.first().cloned();
            let release = async {
                enqueued(&writer, &config, before.len(), 2).await;
                lease.release().await.unwrap();
                if lost.is_some() {
                    gate.entered_async().await;
                }
                if takeover {
                    fyrr_core::clock::advance(Duration::from_secs(120)).unwrap();
                    let other = another(&config, &root, address, "other").await;
                    let body = json!({"upserts": [row("other", "other")]});
                    let answer = other.post(WRITE_KEY, "dense-fixture", &body).await;
                    assert_eq!(answer.0, 200, "{case}");
                }
                gate.release();
            };
            let b = writer.post(WRITE_KEY, "dense-fixture", &b);
            (tokio::join!(b, release).0, rows)
        };
        let (a, (b, rows)) = tokio::join!(writer.post(WRITE_KEY, "dense-fixture", &a), second);
        let expected = match lost {
            Some(false) => (200, json!({"upserted": 3, "deleted": 0})),
            _ => (503, json!({"error": "unavailable"})),
        };
        assert_eq!(a, expected, "{case}");
        assert_eq!(b, (200, json!({"upserted": 1, "deleted": 1})), "{case}");
        assert_eq!(*unread.lock().unwrap(), None, "{case}");
        // Nor is it published by a later try.
        let later = json!({"upserts": [row("later", "later")]});
        let answer = writer.post(WRITE_KEY, "dense-fixture", &later).await;
        assert_eq!(answer.0, 200, "{case}");
        for (filter, count) in [
            ("root_id = 'x'", 0),
            ("root_id = 'y'", 1),
            ("root_id = 'y' AND searchable_text = 'b'", 1),
            // Of the first alone: there only where it is published before the second.
            ("root_id = 'z'", usize::from(lost == Some(false))),
        ] {
            let found = stored(&config, filter).await.num_rows();
            assert_eq!(found, count, "{case}: {filter}");
        }
        let sequence = super::hosts::publication(&config).await.1.sequence;
        assert_eq!(sequence, 3 + u64::from(takeover), "{case}");
        if lost != Some(false) {
            wait_until_async(
                &format!("{case}: the rows are removed"),
                Duration::from_secs(30),
                Duration::from_millis(20),
                async || {
                    let left: Vec<_> = objects(&config, "dataset.lance/data")
                        .intersection(&rows)
                        .cloned()
                        .collect();
                    if left.is_empty() { Ok(()) } else { Err(left) }
                },
            )
            .await;
        }
        drop(writer);
        let log = std::fs::read_to_string(root.join("service.stderr")).unwrap();
        let failed = log.contains("event=commit_failed");
        assert_eq!(failed, lost.is_some(), "{case}: {log}");
        assert_eq!(success(&config, &["writer", "verify"])["verified"], true);
        std::fs::remove_dir_all(root).unwrap();
    }
}

/// A write that is refused before it is applied, as its rows are gone, is answered
/// 409 and leaves nothing, before the first content and after: no publication, no
/// marker and no ID in the head.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real HTTP, CLI and local storage; scripts/ci"]
async fn identity_write_api_a_refusal_before_it_is_applied_leaves_nothing_on_storage() {
    let _spill = crate::common::park("api-memory");
    let (config, root) = setup_sized(Backend::Local, 0);
    let address = free_address();
    configure(&config, &address, "open = true");
    let text = std::fs::read_to_string(&config).unwrap();
    std::fs::write(&config, text + "[writer.serve]\nmaintenance=false\n").unwrap();
    success(&config, &["writer", "namespace", "create"]);
    let writer = Writer::start(&config, &root, address).await;
    let loaded = fyrr_core::config::load(&config).unwrap().config;
    let write = |id: &str| json!({"upserts": [{"id": id, "text": id, "vector": vector(0, 1024)}]});
    for published in [None, Some(1)] {
        let before = objects(&config, "dataset.lance/data");
        let lease = held_lease(&config).await;
        let body = write("refused");
        let (answer, ()) = tokio::join!(writer.post(WRITE_KEY, "dense-fixture", &body), async {
            enqueued(&writer, &config, before.len(), 1).await;
            for gone in objects(&config, "dataset.lance/data").difference(&before) {
                let rows = storage(&config).join("dataset.lance/data");
                std::fs::remove_file(rows.join(gone)).unwrap();
            }
            lease.release().await.unwrap();
        });
        assert_eq!(answer, (409, json!({"error": "rejected"})));
        let head = fyrr_storage::optional_head(&loaded).await;
        let head = head.unwrap().unwrap();
        assert_eq!(head.content.map(|content| content.sequence), published);
        assert_eq!(head.rejected_envelope_ids, [""; 0]);
        assert!(objects(&config, "rejections").is_empty());
        let answer = writer
            .post(WRITE_KEY, "dense-fixture", &write("taken"))
            .await;
        assert_eq!(answer.0, 200);
    }
    drop(writer);
    std::fs::remove_dir_all(root).unwrap();
}

/// The inventory of a publication derives the path of a deletion file, so Lance
/// keeps each deletion vector in one, and the manifest asks for no other feature.
fn only_deletion_files_are_flagged(manifest: &lance::table::format::Manifest) {
    // FLAG_DELETION_FILES, the only flag a fyrr table needs of a reader or writer.
    assert_eq!(manifest.reader_feature_flags & !1, 0);
    assert_eq!(manifest.writer_feature_flags & !1, 0);
    let mut deletions = manifest.fragments.iter().flat_map(|f| &f.deletion_file);
    assert!(deletions.all(|file| file.path.is_none() && file.inline.is_none()));
}

/// Asserts that each publication of the chain records the files of each of its
/// index segments as storage lists them, and that Lance's index metadata does
/// too, and no more of an index than its name, UUID and partitions. Returns the
/// types of the indexes and the number of their segments.
async fn index_files_as_listed(config: &Path) -> (std::collections::BTreeSet<String>, usize) {
    use futures::TryStreamExt;
    use lance::index::DatasetIndexExt;
    use object_store::ObjectStore;
    use std::collections::{BTreeMap, BTreeSet};
    let loaded = fyrr_core::config::load(config).unwrap();
    let (store, root) = fyrr_storage::namespace_store(&loaded.config).unwrap();
    let (head, mut manifest) = super::hosts::publication(config).await;
    let dataset = fyrr_storage::pinned_with(&loaded.config, &head, None)
        .await
        .unwrap();
    let (mut kinds, mut segments) = (BTreeSet::new(), BTreeSet::new());
    loop {
        let version = dataset
            .checkout_version(manifest.lance_version)
            .await
            .unwrap();
        only_deletion_files_are_flagged(version.manifest());
        let native = version.load_indices().await.unwrap();
        // Every version, including maintenance and restore, carries the proof.
        let proof = manifest.stats.empty_metadata.as_ref().unwrap();
        for column in ["author", "project", "updated_at", "attributes"] {
            assert!(proof.proves_empty(column));
            assert!(!native.iter().any(|i| i.name == format!("{column}_idx")));
        }
        let described = super::hosts::described_indexes(&version).await;
        for index in &manifest.indexes {
            let prefix = format!("_indices/{}/", index.uuid);
            let listed: BTreeMap<String, u64> = store
                .list(Some(&object_store::path::Path::from(format!(
                    "{root}/dataset.lance/{prefix}"
                ))))
                .map_ok(|object| {
                    let path = object.location.as_ref().split_once(&prefix).unwrap().1;
                    (path.to_owned(), object.size)
                })
                .try_collect()
                .await
                .unwrap();
            let recorded: BTreeMap<String, u64> = manifest
                .files
                .iter()
                .filter_map(|file| {
                    let path = file.path.strip_prefix(&prefix)?;
                    Some((path.to_owned(), file.size_bytes))
                })
                .collect();
            let segment = native
                .iter()
                .find(|segment| segment.uuid.to_string() == index.uuid)
                .unwrap();
            let named = segment.file_size_map().into_iter().collect();
            assert!(!listed.is_empty(), "{index:?}");
            assert_eq!(recorded, listed, "manifest, {index:?}");
            assert_eq!(listed, named, "Lance, {index:?}");
            let entry = serde_json::to_value(index).unwrap();
            let mut keys: Vec<_> = entry.as_object().unwrap().keys().cloned().collect();
            keys.retain(|key| key != "partitions");
            assert_eq!(keys, ["name", "uuid"], "{index:?}");
            let kind = described[&index.name].1.clone();
            assert_eq!(index.partitions.is_some(), kind == "IVF_RQ", "{index:?}");
            kinds.insert(kind);
            segments.insert(index.uuid.clone());
        }
        let Some(previous) = &manifest.previous_publication_id else {
            return (kinds, segments.len());
        };
        manifest = fyrr_storage::read_contract(
            store.as_ref(),
            &object_store::path::Path::from(format!("{root}/publications/{previous}.json")),
        )
        .await
        .unwrap();
    }
}

/// A publication takes the files of a new index segment from Lance's index
/// metadata. They are the files that storage lists, with their sizes, for an index
/// of each kind: created, appended (rows with and without values), merged, carried
/// over, appended after a compaction, built by maintenance and restored.
#[tokio::test]
#[ignore = "real writer executable on local storage; scripts/ci"]
async fn identity_write_api_records_the_index_files_that_storage_lists_on_storage() {
    let (config, root) = setup_sized(Backend::Local, 0);
    let address = free_address();
    configure(&config, &address, "open = true");
    // Maintenance runs when the test asks for it.
    let text = std::fs::read_to_string(&config).unwrap();
    std::fs::write(&config, text + "[writer.serve]\nmaintenance=false\n").unwrap();
    let settings = json!({
        "fts_positions": true,
        "attributes": {
            "name": "string", "word": "string", "tags": {"array": "string"}, "sold": "bool",
            "price": "float", "stock": "int", "seen": "datetime", "amount": "uint",
            "key": "uuid", "sizes": {"array": "int"},
        },
        "attribute_indexes": {
            "name": {"full_text": true, "ngram": true},
            "word": {"full_text": true, "analyzer": {"tokenizer": "unicode"}},
            "tags": {"full_text": true},
        },
        "vectors": {
            "image": {"dimensions": 16},
            "parts": {"dimensions": 16, "multi": true},
        },
    });
    let row = |n: usize| {
        json!({
            "id": format!("r{n}"), "text": format!("row {n}"), "vector": vector(n, 1024),
            "name": format!("name {n}"), "word": "na\u{ef}ve", "tags": ["red", "blue"],
            "sold": n == 0, "price": 1.5, "stock": n, "seen": "2026-01-02T03:04:05Z",
            "amount": n, "key": format!("00000000-0000-4000-8000-{n:012}"), "sizes": [n, 2],
            "image": vector(n + 20, 16), "parts": [vector(n + 40, 16), vector(n + 60, 16)],
        })
    };
    let bare = |n: usize| json!({"id": format!("r{n}"), "text": "bare", "vector": vector(n, 1024)});
    let writer = Writer::start(&config, &root, address).await;
    let post = async |body: Value| {
        let (status, answer) = writer.post(WRITE_KEY, "dense-fixture", &body).await;
        assert_eq!(status, 200, "{answer}");
    };
    post(json!({"settings": settings, "upserts": [row(0), row(1), row(2)]})).await;
    post(json!({"upserts": [row(3)]})).await;
    post(json!({"upserts": [bare(4)]})).await;
    let before = super::hosts::publication(&config).await.1;
    post(json!({"upserts": [row(5)], "deletes": ["r1"]})).await;
    // An index that a maintenance builds, on a column that holds no value.
    post(json!({"settings": {"attributes": {"late": "string"},
        "attribute_indexes": {"late": {"full_text": true, "ngram": true}}}}))
    .await;
    let steps = run_when_free(&config, &["writer", "maintain"]).await;
    assert!(
        ["compaction_steps", "index_merge_steps"]
            .iter()
            .all(|step| steps[step].as_u64().unwrap() > 0),
        "{steps}"
    );
    post(json!({"upserts": [row(6)]})).await;
    run_when_free(&config, &["writer", "restore", &before.publication_id]).await;
    post(json!({"upserts": [row(7), bare(8)]})).await;
    drop(writer);
    let (kinds, segments) = index_files_as_listed(&config).await;
    let expected = [
        "BTree",
        "Bitmap",
        "IVF_RQ",
        "Inverted",
        "LabelList",
        "NGram",
    ];
    assert!(kinds.iter().eq(expected), "{kinds:?}");
    assert!(segments > 100, "{segments} segments");

    // The namespace and a copy of it are verified, searched and reported.
    embed(&root, &["bare"]);
    let copy = super::namespaces::elsewhere(&config, "copy", None);
    super::namespaces::copied(&config, &copy);
    publish_keys(&copy);
    assert_eq!(
        super::hosts::publication(&copy)
            .await
            .1
            .stats
            .empty_metadata,
        before.stats.empty_metadata
    );
    for config in [&config, &copy] {
        assert_eq!(success(config, &["writer", "verify"])["verified"], true);
        let found = hits(config, "bare");
        assert!(found.contains(&"r8".to_owned()), "{found:?}");
        let reader = super::http_reader::Reader::start_http(config, &root).await;
        let url = format!("{}/v1/namespaces/dense-fixture", reader.base);
        let answer = reader.client.get(url).bearer_auth(secret(ADMIN_KEY)).send();
        let answer: Value = answer.await.unwrap().json().await.unwrap();
        assert_eq!(answer["rows"], 7, "{answer}");
        assert_eq!(answer["unindexed"]["rows"], 0, "{answer}");
    }
    std::fs::remove_dir_all(root).unwrap();
}
