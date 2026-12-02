//! The reader mirror across a namespace recreated at the same storage URI.
use super::*;
use futures::TryStreamExt;

const FIRST: &str = "first incarnation ledger entry";
const SECOND: &str = "second incarnation ledger entry";

/// Publishes one document as a fresh namespace at the configured URI.
fn publish(config: &Path, root: &FixtureRoot, text: &str) {
    let sources = root.join("sources");
    std::fs::remove_dir_all(&sources).unwrap();
    std::fs::create_dir_all(&sources).unwrap();
    std::fs::write(sources.join("ledger.txt"), text).unwrap();
    let vector: Vec<f32> = (0..1024).map(|d| ((d + 7) as f32).sin()).collect();
    root.embedding.insert_both(text, vector);
    success(config, &["writer", "namespace", "create"]);
    let sync = run(config, &["writer", "sync"]);
    assert!(sync.status.success(), "{}", report(&sync));
    success(config, &["writer", "commit"]);
}

fn mirror_holds(mirror: &Path, text: &str) -> bool {
    std::fs::read_dir(mirror)
        .unwrap()
        .flat_map(|directory| std::fs::read_dir(directory.unwrap().path()).unwrap())
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|e| e == "blob"))
        .any(|path| {
            std::fs::read(path)
                .unwrap()
                .windows(text.len())
                .any(|window| window == text.as_bytes())
        })
}

/// The largest data file of the namespace that `config` names on local storage.
fn largest_data_file(config: &Path) -> PathBuf {
    let loaded = fyrr_core::config::load(config).unwrap();
    let Some(fyrr_core::config::StorageBackend::Local { root: storage }) =
        loaded.config.storage.backend()
    else {
        panic!("local fixture");
    };
    std::fs::read_dir(storage.join("namespaces/dense-fixture/dataset.lance/data"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .max_by_key(|path| path.metadata().unwrap().len())
        .expect("a published data file")
}

/// A stored file replaced by bytes of the same size that the writer did not
/// write (tampered, or torn and padded) is kept in no form by the mirror:
/// warming fails with `storage_unavailable` and reports no warm-ready state.
/// The writer's bytes put back warm as before.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn a_reader_refuses_a_stored_file_the_writer_did_not_write_on_local_storage() {
    let (config, root) = setup_on(Backend::Local);
    let vector: Vec<f32> = (0..1024).map(|d| ((d + 7) as f32).sin()).collect();
    root.embedding.insert_both("ledger", vector);
    publish(&config, &root, FIRST);
    let file = largest_data_file(&config);
    let written = std::fs::read(&file).unwrap();
    let mut tampered = written.clone();
    let middle = tampered.len() / 2;
    tampered[middle] ^= 0xff;
    std::fs::write(&file, &tampered).unwrap();

    let prewarm = run(&config, &["reader", "prewarm"]);
    assert!(!prewarm.status.success(), "{}", report(&prewarm));
    assert!(
        report(&prewarm).contains("storage_unavailable"),
        "{}",
        report(&prewarm)
    );
    let kept = std::fs::read_dir(root.join("mirror"))
        .unwrap()
        .flat_map(|directory| std::fs::read_dir(directory.unwrap().path()).unwrap())
        .map(|entry| entry.unwrap().path())
        .filter(|path| {
            path.metadata()
                .is_ok_and(|meta| meta.len() == tampered.len() as u64)
        })
        .any(|path| std::fs::read(path).unwrap() == tampered);
    assert!(!kept, "the tampered bytes are kept in no form");

    std::fs::write(&file, &written).unwrap();
    let warmed = success(&config, &["reader", "prewarm"]);
    assert_eq!(warmed["warm_ready"], true, "{warmed}");
}

#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn recreated_namespace_at_same_uri_never_serves_old_mirror_entries_on_local_storage() {
    recreated_namespace_at_same_uri_never_serves_old_mirror_entries(Backend::Local).await;
}

async fn recreated_namespace_at_same_uri_never_serves_old_mirror_entries(backend: Backend) {
    let (config, root) = setup_on(backend);
    let vector: Vec<f32> = (0..1024).map(|d| ((d + 7) as f32).sin()).collect();
    root.embedding.insert_both("ledger", vector);
    let mirror = root.join("mirror");

    publish(&config, &root, FIRST);
    let first = super::coordination::publication(&config).await.1;
    success(&config, &["reader", "prewarm"]);
    let search = success(&config, &["reader", "search", "ledger"]);
    assert!(search.to_string().contains(FIRST), "{search}");
    assert!(
        mirror_holds(&mirror, FIRST),
        "the first namespace's rows are physically in the mirror"
    );

    // A new namespace at the same URI: the bucket contents are replaced, the
    // reader's mirror directory is kept.
    let loaded = fyrr_core::config::load(&config).unwrap();
    let (store, namespace) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let objects: Vec<_> = store.list(Some(&namespace)).try_collect().await.unwrap();
    assert!(!objects.is_empty());
    for object in objects {
        store.delete(&object.location).await.unwrap();
    }
    publish(&config, &root, SECOND);
    let second = super::coordination::publication(&config).await.1;
    assert_ne!(first.publication_id, second.publication_id);
    let versions = |files: &[fyrr_core::envelope::FileRef]| -> std::collections::BTreeSet<String> {
        files
            .iter()
            .filter(|file| file.path.starts_with("_versions/"))
            .map(|file| file.path.clone())
            .collect()
    };
    assert_eq!(
        versions(&first.files),
        versions(&second.files),
        "both namespaces pin the same native version manifest name"
    );

    let check = run(&config, &["reader", "check"]);
    assert!(
        check.status.success(),
        "the reader must refresh a mirror entry of another namespace: {}",
        String::from_utf8_lossy(&check.stderr)
    );
    let search = success(&config, &["reader", "search", "ledger"]);
    let text = search.to_string();
    assert!(text.contains(SECOND), "{search}");
    assert!(
        !text.contains(FIRST),
        "rows of the replaced namespace: {search}"
    );
    assert!(
        !mirror_holds(&mirror, FIRST),
        "mirror entries of the replaced namespace are discarded"
    );
    std::fs::remove_dir_all(root).unwrap();
}

pub(super) const KEPT: &str = "kept ledger entry of both incarnations";
const DOOMED: &str = "doomed ledger entry of the first incarnation only";
pub(super) const EXTRA: &str = "extra ledger entry that advances the first sequence";

/// Replaces the source files and syncs them; `commit` publishes them.
pub(super) fn sync_texts(config: &Path, root: &FixtureRoot, texts: &[(&str, &str)]) {
    let sources = root.join("sources");
    std::fs::remove_dir_all(&sources).unwrap();
    std::fs::create_dir_all(&sources).unwrap();
    for (name, text) in texts {
        std::fs::write(sources.join(name), text).unwrap();
        let vector: Vec<f32> = (0..1024).map(|d| ((d + 7) as f32).sin()).collect();
        root.embedding.insert_both(text, vector);
    }
    let sync = run(config, &["writer", "sync"]);
    assert!(sync.status.success(), "{}", report(&sync));
}

/// `namespace delete --export` after writing the verified export it demands.
async fn export_and_delete(config: &Path, root: &FixtureRoot) {
    let loaded = fyrr_core::config::load(config).unwrap();
    let (store, namespace) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let export = root.join(format!(
        "export-{}",
        fyrr_core::clock::now().timestamp_micros()
    ));
    let objects: Vec<_> = store.list(Some(&namespace)).try_collect().await.unwrap();
    for object in objects {
        let file = export.join(fyrr_reader::storage::relative_path(
            &object.location,
            &namespace,
        ));
        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
        let bytes = store
            .get(&object.location)
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        std::fs::write(file, bytes).unwrap();
    }
    let deleted = success(
        &super::namespace_delete::quick_lease(config),
        &[
            "writer",
            "namespace",
            "delete",
            "--export",
            export.to_str().unwrap(),
        ],
    );
    assert_eq!(deleted["deleted"], true, "{deleted}");
}

/// One search on the running reader: its publication and hits, or the
/// refusal code.
pub(super) fn served(client: &mut super::tools::Mcp) -> Result<(String, String), String> {
    let result = client.call("search", json!({"query":"ledger"}));
    if result["isError"] == true {
        return Err(result["structuredContent"]["code"]
            .as_str()
            .unwrap_or_default()
            .to_owned());
    }
    let content = &result["structuredContent"];
    Ok((
        content["metadata"]["publication_id"]
            .as_str()
            .unwrap()
            .to_owned(),
        content["hits"].to_string(),
    ))
}

/// Polls the running reader until it serves `publication`. Every answer on
/// the way is a refusal; none comes from another publication.
fn await_publication(
    client: &mut super::tools::Mcp,
    publication: &str,
    forbidden: &[&str],
) -> String {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    loop {
        match served(client) {
            Ok((id, hits)) => {
                for text in forbidden {
                    assert!(
                        !hits.contains(text),
                        "the running reader served {text:?} from publication {id} \
                         while the head names {publication}: {hits}"
                    );
                }
                assert_eq!(
                    id, publication,
                    "the running reader served another publication"
                );
                return hits;
            }
            Err(code) => assert!(
                std::time::Instant::now() < deadline,
                "the running reader never switched to {publication}: {code}"
            ),
        }
        std::thread::sleep(std::time::Duration::from_millis(250));
    }
}

#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn running_reader_never_serves_a_replaced_namespace_incarnation_on_local_storage() {
    running_reader_never_serves_a_replaced_namespace_incarnation(Backend::Local).await;
}

async fn running_reader_never_serves_a_replaced_namespace_incarnation(backend: Backend) {
    let (config, root) = setup_on(backend);
    std::fs::write(
        &config,
        std::fs::read_to_string(&config)
            .unwrap()
            .replace("[reader]", "[reader]\nversion_check_interval = '1s'"),
    )
    .unwrap();
    let vector: Vec<f32> = (0..1024).map(|d| ((d + 7) as f32).sin()).collect();
    root.embedding.insert_both("ledger", vector);

    // The first incarnation reaches sequence 2 and holds the doomed document.
    success(&config, &["writer", "namespace", "create"]);
    sync_texts(
        &config,
        &root,
        &[("kept.txt", KEPT), ("doomed.txt", DOOMED)],
    );
    success(&config, &["writer", "commit"]);
    sync_texts(
        &config,
        &root,
        &[
            ("kept.txt", KEPT),
            ("doomed.txt", DOOMED),
            ("extra.txt", EXTRA),
        ],
    );
    success(&config, &["writer", "commit"]);
    let first = super::coordination::publication(&config).await.1;
    assert_eq!(first.sequence, 2);

    let mut client = super::tools::Mcp::open(&config);
    let (id, hits) = served(&mut client).unwrap();
    assert_eq!(id, first.publication_id);
    assert!(hits.contains(DOOMED) && hits.contains(EXTRA), "{hits}");

    // A higher sequence that the running reader switches to, without the
    // rows it removed.
    sync_texts(
        &config,
        &root,
        &[("kept.txt", KEPT), ("doomed.txt", DOOMED)],
    );
    success(&config, &["writer", "commit"]);
    let restored = super::coordination::publication(&config).await.1;
    assert_eq!(restored.sequence, 3);
    let hits = await_publication(&mut client, &restored.publication_id, &[EXTRA]);
    assert!(hits.contains(DOOMED), "{hits}");

    // An unpublished namespace serves nothing.
    export_and_delete(&config, &root).await;
    assert_eq!(served(&mut client), Err("storage_unavailable".to_owned()));

    // The namespace is created again at the same URI. Before its first
    // commit it has no content; afterwards it restarts at sequence 1, below
    // the pinned publication's sequence 3.
    success(&config, &["writer", "namespace", "create"]);
    let created = served(&mut client);
    assert_eq!(
        created,
        Err("authorization_unavailable".to_owned()),
        "a namespace without content served the replaced incarnation"
    );
    sync_texts(&config, &root, &[("kept.txt", KEPT)]);
    success(&config, &["writer", "commit"]);
    let second = super::coordination::publication(&config).await.1;
    assert_eq!(second.sequence, 1);
    assert_ne!(second.publication_id, restored.publication_id);
    let hits = await_publication(&mut client, &second.publication_id, &[DOOMED, EXTRA]);
    assert!(hits.contains(KEPT), "{hits}");
    drop(client);
    std::fs::remove_dir_all(root).unwrap();
}

/// A namespace created again reaches the Lance version of the one it
/// replaced with more rows; the running reader serves all of them, with a
/// native cache as large as a restart's in a budget that holds one
/// warm generation of the fixture but not two.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn running_reader_serves_a_replaced_namespace_at_the_same_lance_version_on_local_storage() {
    let (config, root) = setup_on(Backend::Local);
    std::fs::write(
        &config,
        std::fs::read_to_string(&config).unwrap().replace(
            "[reader]",
            "[reader]\nversion_check_interval = '1s'\nmemory_max_bytes = '640MiB'",
        ),
    )
    .unwrap();
    let vector: Vec<f32> = (0..1024).map(|d| ((d + 7) as f32).sin()).collect();
    root.embedding.insert_both("ledger", vector);

    success(&config, &["writer", "namespace", "create"]);
    sync_texts(
        &config,
        &root,
        &[("kept.txt", KEPT), ("doomed.txt", DOOMED)],
    );
    success(&config, &["writer", "commit"]);
    let first = super::coordination::publication(&config).await.1;
    let log = root.join("reader.stderr");
    let mut client = super::tools::Mcp::open_logged(&config, &log);
    let (id, hits) = served(&mut client).unwrap();
    assert_eq!(id, first.publication_id);
    assert!(hits.contains(DOOMED), "{hits}");
    // The first incarnation's warm generation holds most of the budget.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(120);
    while !std::fs::read_to_string(&log)
        .unwrap()
        .contains("telemetry namespace=warmed")
    {
        assert!(std::time::Instant::now() < deadline, "never warmed");
        std::thread::sleep(std::time::Duration::from_millis(200));
    }

    export_and_delete(&config, &root).await;
    success(&config, &["writer", "namespace", "create"]);
    sync_texts(
        &config,
        &root,
        &[
            ("kept.txt", KEPT),
            ("extra.txt", EXTRA),
            ("second.txt", SECOND),
        ],
    );
    success(&config, &["writer", "commit"]);
    let second = super::coordination::publication(&config).await.1;
    assert_ne!(second.publication_id, first.publication_id);
    assert_eq!(second.lance_version, first.lance_version);
    let hits = await_publication(&mut client, &second.publication_id, &[DOOMED]);
    assert!(
        hits.contains(KEPT) && hits.contains(EXTRA) && hits.contains(SECOND),
        "{hits}"
    );
    drop(client);
    let log = std::fs::read_to_string(&log).unwrap();
    assert!(!log.contains("native_cache=degraded"), "{log}");
    std::fs::remove_dir_all(root).unwrap();
}

/// A fetch cursor pages one incarnation, in any reader process. A namespace
/// created again at the same Lance version refuses it over stdio MCP, HTTP MCP
/// and the JSON route.
#[tokio::test]
#[ignore = "real HTTP MCP executable and local storage; scripts/ci"]
async fn fetch_cursor_of_a_replaced_namespace_is_stale_at_the_same_lance_version_on_local_storage()
{
    use super::api_keys::{Key, key_http, writer};
    use super::http_mcp::Reader;
    let (config, root) = setup_sized(Backend::Local, 0);
    let key = Key::new("cursor-key", "FYRR_TEST_CURSOR_KEY", 1, "grp:allow");
    let text = std::fs::read_to_string(&config)
        .unwrap()
        .replace("[reader]", "[reader]\nversion_check_interval = '1s'");
    std::fs::write(&config, format!("{text}{}", key.table())).unwrap();
    let vector: Vec<f32> = (0..1024).map(|d| ((d + 7) as f32).sin()).collect();
    root.embedding.insert_both("ledger", vector.clone());
    // More than one fetch page (64 KiB).
    let publish = |text: &str| {
        let text = text.repeat(4000);
        for chunk in fyrr_writer::chunk::chunks(&text) {
            root.embedding.insert_both(chunk, vector.clone());
        }
        let write = |args: &[&str]| {
            let output = writer(&config, &[&key])
                .arg("writer")
                .args(args)
                .output()
                .unwrap();
            assert!(output.status.success(), "{args:?}: {}", report(&output));
        };
        write(&["namespace", "create"]);
        sync_texts(&config, &root, &[("ledger.txt", &text)]);
        write(&["commit"]);
        write(&["keys"]);
    };
    publish("first ledger entry of 25 ");
    let first = super::coordination::publication(&config).await.1;

    let fetch = json!({"source_id":"allowed","root_id":"ledger.txt"});
    let mut reader = Reader::start_appended(&config, &root, key_http).await;
    let mut client = super::tools::Mcp::open(&config);
    let next_page = |answer: Value| {
        assert_eq!(answer["isError"], false, "{answer}");
        let content = &answer["structuredContent"];
        assert_eq!(content["metadata"]["publication_id"], first.publication_id);
        json!({"cursor": content["next_cursor"].as_str().expect("a second page")})
    };
    let http_cursor = next_page(reader.call(&key.secret, 1, "fetch", fetch.clone()).await);
    let stdio_cursor = next_page(client.call("fetch", fetch.clone()));
    let json_fetch = async |reader: &Reader, body: &Value| {
        reader.post(&key.secret, "dense-fixture/fetch", body).await
    };
    // The same incarnation serves them, in these processes and in others.
    let mut other = Reader::start_appended(&config, &root, key_http).await;
    for reader in [&reader, &other] {
        let (status, page) = json_fetch(reader, &http_cursor).await;
        assert_eq!(status, 200, "{page}");
        assert_eq!(page["documents"][0]["root_id"], "ledger.txt");
    }
    other.stop().await;
    assert_eq!(
        super::tools::Mcp::open(&config).call("fetch", stdio_cursor.clone())["isError"],
        false
    );

    let quick = super::namespace_delete::quick_lease(&config);
    success(
        &quick,
        &[
            "writer",
            "namespace",
            "delete",
            "--delete-data",
            "dense-fixture",
        ],
    );
    publish("other ledger entry of 25 ");
    let second = super::coordination::publication(&config).await.1;
    assert_eq!(second.lance_version, first.lance_version);
    assert_ne!(second.incarnation, first.incarnation);
    await_publication(&mut client, &second.publication_id, &["first"]);
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    loop {
        let (status, page) = json_fetch(&reader, &fetch).await;
        if status == 200 {
            assert_eq!(page["metadata"]["publication_id"], second.publication_id);
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "never switched: {page}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }

    let answers = json!([
        json_fetch(&reader, &http_cursor).await.0,
        json_fetch(&reader, &http_cursor).await.1["error"],
        reader.call(&key.secret, 2, "fetch", http_cursor).await["structuredContent"]["code"],
        client.call("fetch", stdio_cursor)["structuredContent"]["code"],
    ]);
    assert_eq!(
        answers,
        json!([409, "stale_cursor", "stale_cursor", "stale_cursor"])
    );
    reader.stop().await;
    drop(client);
    std::fs::remove_dir_all(root).unwrap();
}

/// A namespace replaced between a version check's head read and the open of
/// the version it found: the running reader serves the replacement only from
/// its own indexes, as a reader started afterwards does.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn running_reader_opens_the_head_its_version_check_read_on_local_storage() {
    use super::corrections::proxy_at_boundary;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    let (config, root) = setup_sized(Backend::Local, 0);
    let vector: Vec<f32> = (0..1024).map(|d| ((d + 7) as f32).sin()).collect();
    root.embedding.insert_both("ledger", vector);
    success(&config, &["writer", "namespace", "create"]);
    sync_texts(&config, &root, &[("kept.txt", KEPT), ("common.txt", FIRST)]);
    success(&config, &["writer", "commit"]);
    let first = super::coordination::publication(&config).await.1;
    let (gate, hook) = held_head(2);
    let stop = Arc::new(AtomicBool::new(false));
    let (endpoint, proxy) = proxy_at_boundary("local-storage".into(), stop.clone(), hook);
    let observed = root.join("observed.toml");
    let text = std::fs::read_to_string(&config)
        .unwrap()
        .replace("local-storage", &endpoint)
        .replace("# fyrr-test-head-check = every", "");
    std::fs::write(&observed, text).unwrap();
    let mut reader = super::tools::Mcp::open(&observed);
    let (id, hits) = served(&mut reader).unwrap();
    assert_eq!(id, first.publication_id);
    assert!(hits.contains(KEPT) && hits.contains(FIRST), "{hits}");

    let interim = [
        ("kept.txt", KEPT),
        ("common.txt", FIRST),
        ("interim.txt", EXTRA),
    ];
    sync_texts(&config, &root, &interim);
    success(&config, &["writer", "commit"]);
    reader.signal("HUP");
    gate.entered();
    let quick = super::namespace_delete::quick_lease(&config);
    success(
        &quick,
        &[
            "writer",
            "namespace",
            "delete",
            "--delete-data",
            "dense-fixture",
        ],
    );
    success(&config, &["writer", "namespace", "create"]);
    let replacement = [
        ("kept.txt", KEPT),
        ("common.txt", FIRST),
        ("new.txt", SECOND),
    ];
    sync_texts(&config, &root, &replacement);
    success(&config, &["writer", "commit"]);
    let new = super::coordination::publication(&config).await.1;
    assert_eq!(first.lance_version, new.lance_version);
    assert_ne!(first.incarnation, new.incarnation);
    gate.release();

    let root_ids = |hits: String| {
        let rows: Vec<Value> = serde_json::from_str(&hits).unwrap();
        let mut ids: Vec<String> = rows
            .into_iter()
            .map(|row| row["root_id"].as_str().unwrap().to_owned())
            .collect();
        ids.sort();
        ids
    };
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    let mut live = Vec::new();
    while live.len() < 2 {
        if let Ok((id, hits)) = served(&mut reader)
            && id == new.publication_id
        {
            live.push(root_ids(hits));
        }
        assert!(
            std::time::Instant::now() < deadline,
            "new publication not served twice"
        );
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    let fresh = {
        let mut reader = super::tools::Mcp::open(&config);
        let (id, hits) = served(&mut reader).unwrap();
        assert_eq!(id, new.publication_id);
        root_ids(hits)
    };
    assert_eq!(fresh, ["common.txt", "kept.txt", "new.txt"]);
    stop.store(true, Ordering::SeqCst);
    drop(reader);
    drop(gate);
    drop(proxy);
    std::fs::remove_dir_all(root).unwrap();
    assert_eq!(live, vec![fresh.clone(), fresh]);
}

/// Holds the first read of the head at `sequence`, after storage answered.
pub(super) fn held_head(
    sequence: u64,
) -> (
    super::corrections::RequestGate,
    super::corrections::BoundaryHook,
) {
    super::corrections::RequestGate::new(move |request, body, after| {
        if !after || !request.starts_with("GET ") || !request.contains("/head.json ") {
            return false;
        }
        let Some(split) = body.windows(4).position(|w| w == b"\r\n\r\n") else {
            return false;
        };
        serde_json::from_slice::<Value>(&body[split + 4..])
            .is_ok_and(|head| head["content"]["sequence"] == sequence)
    })
}

/// Holds the first request for the dataset of `namespace`: a reader that opens
/// it has read its head, manifest, policy and identity by then, and no row.
pub(super) fn held_open(
    namespace: &str,
) -> (
    super::corrections::RequestGate,
    super::corrections::BoundaryHook,
) {
    let dataset = format!("/namespaces/{namespace}/dataset.lance/");
    super::corrections::RequestGate::new(move |request, _, after| {
        !after && request.contains(&dataset)
    })
}

/// A namespace replaced while a reader opens it for the first time, between
/// the read of its policy and the open of its dataset at the Lance version
/// both namespaces reach: the new rows are not served under the old policy.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn a_first_open_refuses_a_namespace_replaced_meanwhile_on_local_storage() {
    let (config, root) = setup_sized(Backend::Local, 0);
    let text = std::fs::read_to_string(&config).unwrap();
    let vector: Vec<f32> = (0..1024).map(|d| ((d + 7) as f32).sin()).collect();
    root.embedding.insert_both("ledger", vector);
    // The first namespace lets the reader's subject read the source `denied`,
    // the one that replaces it does not.
    let both = root.join("both.toml");
    std::fs::write(
        &both,
        text.replace(
            "stdio_readers = [\"grp:allow\"]",
            "stdio_readers = [\"grp:allow\",\"grp:deny\"]",
        ),
    )
    .unwrap();
    success(&both, &["writer", "namespace", "create"]);
    sync_texts(&both, &root, &[("kept.txt", FIRST)]);
    success(&both, &["writer", "commit"]);
    let first = super::coordination::publication(&config).await.1;

    let (gate, hook) = held_open("dense-fixture");
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (endpoint, proxy) =
        super::corrections::proxy_at_boundary("local-storage".into(), stop, hook);
    let observed = root.join("observed.toml");
    std::fs::write(
        &observed,
        text.replace("local-storage", &endpoint)
            .replace("# fyrr-test-head-check = every", ""),
    )
    .unwrap();
    let reader = super::coordination::host_command(&observed)
        .args(["reader", "search", "ledger"])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    gate.entered();
    success(
        &super::namespace_delete::quick_lease(&config),
        &[
            "writer",
            "namespace",
            "delete",
            "--delete-data",
            "dense-fixture",
        ],
    );
    success(&config, &["writer", "namespace", "create"]);
    sync_texts(&config, &root, &[("kept.txt", SECOND)]);
    success(&config, &["writer", "commit"]);
    let second = super::coordination::publication(&config).await.1;
    assert_eq!(second.lance_version, first.lance_version);
    assert_ne!(second.incarnation, first.incarnation);
    gate.release();

    let output = reader.wait_with_output().unwrap();
    assert!(!output.status.success(), "{}", report(&output));
    let refusal = String::from_utf8_lossy(&output.stderr);
    assert!(
        refusal.contains("error: preparation_superseded"),
        "{refusal}"
    );
    drop(gate);
    drop(proxy);
    std::fs::remove_dir_all(root).unwrap();
}

/// The shipped behaviour: requests check the serving head the reader's last
/// version check read. A running reader may answer from the publication it
/// holds until its next check, then follows the head: to a new publication,
/// and to a refusal once the namespace is gone.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn running_reader_with_a_shared_head_check_follows_the_head_within_its_interval() {
    let (config, root) = setup_on(Backend::Local);
    std::fs::write(
        &config,
        std::fs::read_to_string(&config)
            .unwrap()
            .replace("# fyrr-test-head-check = every", "")
            .replace("[reader]", "[reader]\nversion_check_interval = '1s'"),
    )
    .unwrap();
    let vector: Vec<f32> = (0..1024).map(|d| ((d + 7) as f32).sin()).collect();
    root.embedding.insert_both("ledger", vector);
    success(&config, &["writer", "namespace", "create"]);
    sync_texts(&config, &root, &[("kept.txt", KEPT)]);
    success(&config, &["writer", "commit"]);
    let first = super::coordination::publication(&config).await.1;
    let mut client = super::tools::Mcp::open(&config);
    assert_eq!(served(&mut client).unwrap().0, first.publication_id);

    sync_texts(&config, &root, &[("kept.txt", KEPT), ("extra.txt", EXTRA)]);
    success(&config, &["writer", "commit"]);
    let second = super::coordination::publication(&config).await.1;
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    loop {
        // Until the reader has switched, an answer is a refusal or comes
        // whole from the publication it holds.
        match served(&mut client) {
            Ok((id, hits)) if id == second.publication_id => {
                assert!(hits.contains(EXTRA), "{hits}");
                break;
            }
            Ok((id, hits)) => {
                assert_eq!(id, first.publication_id);
                assert!(!hits.contains(EXTRA), "{hits}");
            }
            Err(_) => {}
        }
        assert!(std::time::Instant::now() < deadline, "never switched");
        std::thread::sleep(std::time::Duration::from_millis(250));
    }

    export_and_delete(&config, &root).await;
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    while served(&mut client) != Err("storage_unavailable".to_owned()) {
        assert!(
            std::time::Instant::now() < deadline,
            "the reader kept serving a deleted namespace"
        );
        std::thread::sleep(std::time::Duration::from_millis(250));
    }
    drop(client);
    std::fs::remove_dir_all(root).unwrap();
}

/// A reader that did not run while its version check came due, as in an
/// environment frozen between requests, checks before it answers: the first
/// request after the pause is served from the publication made during it.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn reader_paused_past_its_version_check_answers_from_the_new_publication() {
    let (config, root) = setup_on(Backend::Local);
    std::fs::write(
        &config,
        std::fs::read_to_string(&config)
            .unwrap()
            .replace("# fyrr-test-head-check = every", "")
            .replace("[reader]", "[reader]\nversion_check_interval = '1s'"),
    )
    .unwrap();
    let vector: Vec<f32> = (0..1024).map(|d| ((d + 7) as f32).sin()).collect();
    root.embedding.insert_both("ledger", vector);
    success(&config, &["writer", "namespace", "create"]);
    sync_texts(&config, &root, &[("kept.txt", KEPT)]);
    success(&config, &["writer", "commit"]);
    let first = super::coordination::publication(&config).await.1;
    let mut client = super::tools::Mcp::open(&config);
    assert_eq!(served(&mut client).unwrap().0, first.publication_id);

    client.signal("STOP");
    sync_texts(&config, &root, &[("kept.txt", KEPT), ("extra.txt", EXTRA)]);
    success(&config, &["writer", "commit"]);
    let second = super::coordination::publication(&config).await.1;
    // Longer than the check interval and the gap the reader takes for a pause.
    std::thread::sleep(std::time::Duration::from_secs(3));
    client.signal("CONT");
    let (publication, hits) = served(&mut client).unwrap();
    assert_eq!(publication, second.publication_id);
    assert!(hits.contains(EXTRA), "{hits}");
    drop(client);
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
#[ignore = "real HTTP MCP executable and local storage; scripts/ci"]
async fn running_http_reader_never_serves_a_revoked_grant_of_a_replaced_namespace_on_local_storage()
{
    running_http_replacement(Backend::Local).await;
}

async fn running_http_replacement(backend: Backend) {
    use super::coordination::worker_sync;
    use super::http_mcp::{Issuer, Reader, fixture_for_issuer};
    use super::incremental::{doc, input, publish};
    let (_, issuer_root) = setup_on(backend);
    let issuer = Issuer::new(&issuer_root).await;
    let (worker, commit, root, _) = fixture_for_issuer(&issuer.url, backend).await;
    std::fs::write(
        &worker,
        std::fs::read_to_string(&worker)
            .unwrap()
            .replace("[reader]", "[reader]\nversion_check_interval = '1s'"),
    )
    .unwrap();
    let namespace = fyrr_core::config::load(&worker)
        .unwrap()
        .config
        .namespace
        .name;
    let root_id = format!("{namespace}-http-0");
    let first = super::coordination::publication(&commit).await.1;
    let mut reader =
        Reader::start_configured(&worker, &root, &issuer, 1000, 1000, false, true).await;
    let holder = issuer.token("subject-0", json!({}), json!({}));
    let grantee = issuer.token("subject-1", json!({}), json!({}));
    let fetch = json!({"source_id":"incremental","root_id":root_id});
    let documents = |answer: &Value| {
        answer["structuredContent"]["documents"]
            .as_array()
            .unwrap()
            .len()
    };
    let granted = reader.call(&holder, 1, "fetch", fetch.clone()).await;
    assert_eq!(granted["isError"], false, "{granted}");
    assert_eq!(
        granted["structuredContent"]["metadata"]["publication_id"],
        first.publication_id
    );
    assert_eq!(documents(&granted), 1, "{granted}");

    // The namespace is deleted with its prefix, and created again with the
    // document granted to another subject instead.
    export_and_delete(&commit, &root).await;
    let loaded = fyrr_core::config::load(&commit).unwrap();
    let (store, prefix) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let objects: Vec<_> = store.list(Some(&prefix)).try_collect().await.unwrap();
    assert!(objects.is_empty(), "{objects:?}");
    success(&commit, &["writer", "namespace", "create"]);
    worker_sync(&worker, &["allowed", "denied", "--full"]);
    let mut moved = doc(&root_id, "r2", "fixture document 0");
    moved["readers"] = json!(["usr:u1"]);
    let users: Vec<_> = (0..4)
        .map(|i| json!({"id":format!("u{i}"),"email":format!("http-{i}@example.test"),"email_verification":"verified_corporate","active":true}))
        .collect();
    input(
        &root,
        json!({"epoch":2,"content":[[moved]],"permissions":[[{"id":root_id,"revision":"p2","readers":["usr:u1"]}]],"members":[{"users":users,"groups":[]}]}),
    );
    worker_sync(
        &worker,
        &[
            "incremental",
            "--kind",
            "content",
            "--kind",
            "permissions",
            "--kind",
            "members",
        ],
    );
    publish(&commit);
    let pull = super::coordination::host_command(&commit)
        .args(["writer", "sync", "--directory"])
        .output()
        .unwrap();
    assert!(pull.status.success(), "{}", report(&pull));
    let second = super::coordination::publication(&commit).await.1;
    assert_ne!(second.publication_id, first.publication_id);

    // Until the reader serves the new namespace it refuses; afterwards the
    // revoked holder reads nothing and the new grantee reads the document.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    let mut id = 10;
    loop {
        id += 1;
        let answer = reader.call(&holder, id, "fetch", fetch.clone()).await;
        if answer["isError"] == false {
            assert_eq!(
                documents(&answer),
                0,
                "a revoked grant of the replaced namespace was served: {answer}"
            );
            assert_eq!(
                answer["structuredContent"]["metadata"]["publication_id"],
                second.publication_id
            );
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the running reader never switched to the new namespace: {answer}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }
    let moved = reader.call(&grantee, id + 1, "fetch", fetch).await;
    assert_eq!(moved["isError"], false, "{moved}");
    assert_eq!(documents(&moved), 1, "{moved}");
    reader.stop().await;
}
