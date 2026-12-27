//! `writer namespace copy` on local storage: the copy is one version of a
//! namespace that is being written, it finds the same documents with the same
//! access, it is independent and writable, an interrupted copy leaves no
//! namespace and the next run completes it, and a key that is not the source's
//! is refused. A destination that overlaps the source's storage is refused, also
//! on S3.
use super::namespaces::{copied, copy, elsewhere, storage_of, walk};
use super::*;
use futures::TryStreamExt;
use fyrr_core::config::StorageBackend;
use fyrr_core::connector::CursorState;
use std::collections::BTreeSet;

/// `writer sync` prints a line for each source.
fn sync(config: &Path) {
    let output = run(config, &["writer", "sync"]);
    assert!(output.status.success(), "{}", report(&output));
}

fn refused(output: &Output, code: &str) {
    assert!(!output.status.success(), "{code}: {}", report(output));
    assert!(report(output).contains(code), "{code}: {}", report(output));
}

/// Every object of a namespace with its size and time of change.
fn objects(storage: &Path) -> Vec<(String, u64, std::time::SystemTime)> {
    let root = storage.join("namespaces/dense-fixture");
    let mut files = Vec::new();
    walk(&root, &mut files);
    let mut listed: Vec<_> = files
        .into_iter()
        .map(|file| {
            let meta = std::fs::metadata(&file).unwrap();
            (
                file.strip_prefix(&root).unwrap().display().to_string(),
                meta.len(),
                meta.modified().unwrap(),
            )
        })
        .collect();
    listed.sort();
    listed
}

/// What the stdio reader of `config` sees: only the documents its tokens allow.
fn visible(config: &Path) {
    let search = success(
        config,
        &["reader", "search", "fixture query", "--limit", "20"],
    );
    let hits = search["hits"].as_array().unwrap();
    assert!(!hits.is_empty(), "the copy finds documents: {search}");
    assert!(
        hits.iter().all(|hit| hit["source_id"] != "denied"),
        "the access of the copy is the source's: {search}"
    );
    let mut client = super::mcp::Mcp::open(config);
    let denied = client.call("fetch", json!({"source_id": "denied", "root_id": "0.txt"}));
    assert_eq!(
        denied["structuredContent"]["documents"],
        json!([]),
        "{denied}"
    );
    // A document with a connector map, which the copied rows hold.
    let map = client.call(
        "fetch",
        json!({"source_id": "metadata", "root_id": "doc-0"}),
    );
    assert_eq!(map["isError"], false, "{map}");
    assert_eq!(
        map["structuredContent"]["documents"]
            .as_array()
            .unwrap()
            .len(),
        1,
        "{map}"
    );
    assert!(map.to_string().contains("note-0"), "{map}");
}

fn fetched(config: &Path, root_id: &str) -> String {
    let mut client = super::mcp::Mcp::open(config);
    let found = client.call("fetch", json!({"source_id": "allowed", "root_id": root_id}));
    found["structuredContent"]["documents"].to_string()
}

#[allow(clippy::print_stderr)]
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn local_copy_is_one_version_independent_and_completes_after_interruption() {
    let (config, root) = setup_on(Backend::Local);
    let storage = storage_of(&config);
    // A source whose documents carry a connector map.
    let mapped = root.join("documents.json");
    let documents: Vec<_> = (0..2)
        .map(|n| json!({"id": format!("doc-{n}"), "title": "document", "author": "Ada", "readers": ["grp:allow"], "note": format!("note-{n}"), "text": format!("fixture document {n}")}))
        .collect();
    std::fs::write(
        &mapped,
        serde_json::to_vec(&json!({"documents": documents, "cursor": "one"})).unwrap(),
    )
    .unwrap();
    let text = std::fs::read_to_string(&config).unwrap();
    std::fs::write(
        &config,
        format!(
            "{text}\n[[sources]]\nid='metadata'\ntype='sentinel-docs'\npermissions='fixed'\nreaders=['grp:allow']\n[sources.scope]\nfixture='{}'\n",
            mapped.display()
        ),
    )
    .unwrap();
    success(&config, &["writer", "namespace", "create"]);
    sync(&config);
    success(&config, &["writer", "commit"]);

    // The same storage would need another name, and another name other hashes.
    refused(&copy(&config, &config), "copy_same_storage");
    // The destination file is validated like `config check`: a key on a local
    // storage is refused before anything is written.
    let keyed = elsewhere(&config, "keyed", None);
    let text = std::fs::read_to_string(&keyed).unwrap();
    std::fs::write(
        &keyed,
        text.replace_exactly("[storage]\n", "[storage]\nkms_key_id = \"alias/x\"\n", 1),
    )
    .unwrap();
    refused(&copy(&config, &keyed), "storage.kms_key_id");
    assert!(
        !storage_of(&keyed).exists(),
        "nothing is written to a refused destination"
    );

    // The source is quiet: a copy reads it and changes none of its objects.
    let before = objects(&storage);
    let (source_head, source_manifest) = super::hosts::publication(&config).await;
    let backup = elsewhere(&config, "b", None);
    let done = copied(&config, &backup);
    assert_eq!(done["copied"], true, "{done}");
    assert_eq!(
        objects(&storage),
        before,
        "the copy never modifies the source"
    );
    // Measured on the native binary.
    let megabytes = done["bytes"].as_f64().unwrap() / 1e6;
    let seconds = done["seconds"].as_f64().unwrap();
    eprintln!(
        "namespace copy: {megabytes:.1} MB in {seconds:.2} s = {:.1} MB/s",
        megabytes / seconds
    );

    // One version, found with the same access, and as whole as the source.
    let (head, manifest) = super::hosts::publication(&backup).await;
    assert_eq!(manifest.sequence, source_manifest.sequence);
    assert_ne!(head.incarnation, source_head.incarnation);
    // The same index segments, with the partition counts of the source's, and the
    // same data, deletion and index files with their sizes and digests, which are
    // those of the bytes the copy holds.
    assert_eq!(manifest.indexes, source_manifest.indexes);
    let whole = |manifest: &fyrr_core::publication::ContentManifest| {
        let files = manifest.files.iter();
        let whole =
            |path: &str| !path.starts_with("_versions/") && !path.starts_with("_transactions/");
        files
            .filter(|file| whole(&file.path))
            .map(|file| (file.path.clone(), file.size_bytes, file.digest.clone()))
            .collect::<BTreeSet<_>>()
    };
    assert_eq!(whole(&manifest), whole(&source_manifest));
    let sidecars = super::write_service::digests_hold(&backup).await;
    eprintln!("namespace copy: {sidecars} sidecars hold");
    success(&backup, &["reader", "check"]);
    assert_eq!(success(&backup, &["writer", "verify"])["verified"], true);
    assert_eq!(
        super::hosts::pinned_count(&backup).await,
        super::hosts::pinned_count(&config).await
    );
    visible(&backup);

    // The readers of stdio and of `fixed` sources are those of the destination's
    // file: one that lost a source since, or got one, reads what that file says.
    let rights = |suffix: &str, edits: &[(&str, &str)]| {
        let to = elsewhere(&config, suffix, None);
        edited(&to, edits);
        copied(&config, &to);
        let reads = ["allowed", "denied"].map(|source| {
            let mut client = super::mcp::Mcp::open(&to);
            let found = client.call("fetch", json!({"source_id": source, "root_id": "0.txt"}));
            let documents = found["structuredContent"]["documents"].as_array().unwrap();
            !documents.is_empty()
        });
        let rights = || {
            served(&to)
                .0
                .get("policy")
                .cloned()
                .zip(Some(served(&to).1))
        };
        let before = rights();
        success(&to, &["writer", "commit"]);
        assert_eq!(rights(), before, "a commit changes no right of {suffix}");
        std::fs::remove_dir_all(storage_of(&to)).unwrap();
        reads
    };
    let denied = "readers = [\"grp:deny\"]";
    assert_eq!(
        rights("grant", &[(denied, "readers = [\"grp:allow\"]")]),
        [true, true]
    );
    assert_eq!(
        rights(
            "stdio",
            &[(
                "stdio_readers = [\"grp:allow\"]",
                "stdio_readers = [\"grp:deny\"]"
            )]
        ),
        [false, true]
    );

    // A copy of the copy. Lance writes the version manifest of each copy at the
    // same path with other bytes: the third's records its own.
    let third = elsewhere(&config, "c", None);
    copied(&backup, &third);
    let (_, copy_of_copy) = super::hosts::publication(&third).await;
    assert_eq!(whole(&copy_of_copy), whole(&manifest));
    let version = |manifest: &fyrr_core::publication::ContentManifest| {
        let mut files = manifest.files.iter();
        files
            .find(|file| file.path.starts_with("_versions/"))
            .cloned()
            .unwrap()
    };
    let (backup_version, third_version) = (version(&manifest), version(&copy_of_copy));
    assert_eq!(backup_version.path, third_version.path);
    assert_ne!(backup_version.digest, third_version.digest);
    super::write_service::digests_hold(&third).await;

    // The sequences of the cursors go along, so that the next write of a
    // source is newer than every row the copy holds; their positions do not.
    let state: CursorState = serde_json::from_slice(
        &std::fs::read(
            storage_of(&backup).join("namespaces/dense-fixture/cursors/allowed-content.json"),
        )
        .unwrap(),
    )
    .unwrap();
    let origin: CursorState = serde_json::from_slice(
        &std::fs::read(storage.join("namespaces/dense-fixture/cursors/allowed-content.json"))
            .unwrap(),
    )
    .unwrap();
    assert_eq!(state.sequence, origin.sequence);
    assert!(state.sequence > 0 && state.cursor.is_none() && state.lease.is_none());

    // Repeating a copy that finished is refused: the destination exists.
    refused(&copy(&config, &backup), "namespace_exists");

    // The copy is writable and independent: a revised and a new document are
    // published and found, and the source does not change.
    root.embedding.insert_both(
        "fixture document 0 revised",
        root.embedding.vector("fixture document 0"),
    );
    std::fs::write(root.join("sources/0.txt"), "fixture document 0 revised").unwrap();
    sync(&backup);
    success(&backup, &["writer", "commit"]);
    assert!(
        fetched(&backup, "0.txt").contains("revised"),
        "a revision of a copied document is not refused"
    );
    assert_eq!(
        objects(&storage),
        before,
        "a write to the copy leaves the source alone"
    );
    std::fs::write(root.join("sources/0.txt"), "fixture document 0").unwrap();

    // A copy of a namespace that is written is one of its versions.
    for revision in 1..6 {
        let text = format!("fixture document {revision} revised");
        root.embedding.insert_both(
            &text,
            root.embedding
                .vector(&format!("fixture document {revision}")),
        );
    }
    let writer = {
        let (config, sources) = (config.clone(), root.join("sources"));
        std::thread::spawn(move || {
            for revision in 1..6 {
                let text = format!("fixture document {revision} revised");
                std::fs::write(sources.join(format!("{revision}.txt")), &text).unwrap();
                let sync = run(&config, &["writer", "sync"]);
                assert!(sync.status.success(), "{}", report(&sync));
                let commit = run(&config, &["writer", "commit"]);
                assert!(commit.status.success(), "{}", report(&commit));
            }
        })
    };
    let live = elsewhere(&config, "live", None);
    copied(&config, &live);
    writer.join().unwrap();
    success(&live, &["reader", "check"]);
    assert_eq!(success(&live, &["writer", "verify"])["verified"], true);
    visible(&live);

    // A copy that stopped before its head leaves no readable namespace, and
    // running the command again completes it.
    let stopped = storage_of(&live).join("namespaces/dense-fixture");
    std::fs::remove_file(stopped.join("head.json")).unwrap();
    let data = std::fs::read_dir(stopped.join("dataset.lance/data"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    std::fs::remove_file(data).unwrap();
    let unreadable = run(&live, &["reader", "check"]);
    assert!(!unreadable.status.success(), "{}", report(&unreadable));
    // What is not a copy's own debris is not removed.
    let loaded = fyrr_core::config::load(&live).unwrap();
    let (store, namespace) = fyrr_storage::namespace_store(&loaded.config).unwrap();
    // A key under `pages/` outside the sidecars' grammar is not either.
    for kept in ["fence/kept.json", "pages/kept.json"] {
        let kept = object_store::path::Path::from(format!("{namespace}/{kept}"));
        store.put(&kept, "{}".into()).await.unwrap();
        refused(&copy(&config, &live), "namespace_deleting");
        assert!(store.head(&kept).await.is_ok());
        store.delete(&kept).await.unwrap();
    }
    copied(&config, &live);
    success(&live, &["reader", "check"]);
    assert_eq!(success(&live, &["writer", "verify"])["verified"], true);
    visible(&live);

    // The identity and the policy its head names are part of a whole copy:
    // without one, or with a damaged one, neither verify nor a copy of it passes.
    let head = served(&live).0;
    let onward = elsewhere(&config, "onward", None);
    for named in ["identity", "policy"] {
        let object = stopped.join(head[named]["object"].as_str().unwrap());
        let whole = std::fs::read(&object).unwrap();
        // Written in place, so that the file stays private.
        std::fs::write(&object, [&whole[..], b"\n"].concat()).unwrap();
        refused(
            &run(&live, &["writer", "verify"]),
            "authorization_unavailable",
        );
        std::fs::write(&object, whole).unwrap();
        let aside = object.with_extension("aside");
        std::fs::rename(&object, &aside).unwrap();
        refused(
            &run(&live, &["writer", "verify"]),
            "authorization_unavailable",
        );
        let missing = copy(&live, &onward);
        assert!(!missing.status.success(), "{}", report(&missing));
        std::fs::rename(&aside, &object).unwrap();
    }
    assert_eq!(success(&live, &["writer", "verify"])["verified"], true);

    // A destination with another hashing key could not read the rows: refused,
    // and nothing is written there.
    let other = elsewhere(&config, "other", Some("FYRR_TEST_OTHER_KEY"));
    refused(&copy(&config, &other), "hashing_key_mismatch");
    assert!(!storage_of(&other).join("namespaces").exists());

    for suffix in ["b", "c", "live", "other"] {
        let _ = std::fs::remove_dir_all(format!("{}-{suffix}", storage.display()));
    }
    std::fs::remove_dir_all(storage).unwrap();
    std::fs::remove_dir_all(root).unwrap();
}

/// Copies a namespace to destinations that share its storage, and to ones that
/// only share the start of its name.
async fn overlapping_destinations_are_refused(backend: Backend) {
    let (config, root) = setup_sized(backend, 8);
    let text = std::fs::read_to_string(&config).unwrap();
    let base = fyrr_core::config::load(&config).unwrap().config.storage.uri;
    let at = |path: &str, uri: &str| {
        let path = root.join(path);
        std::fs::write(
            &path,
            text.replace_exactly(&format!("\"{base}\""), &format!("\"{uri}\""), 1),
        )
        .unwrap();
        path
    };
    let uri = format!("{base}/source");
    let config = at("source.toml", &uri);
    success(&config, &["writer", "namespace", "create"]);
    sync(&config);
    success(&config, &["writer", "commit"]);

    // Every object of the fixture's storage, the source's and any other.
    let loaded = fyrr_core::config::load(&at("base.toml", &base)).unwrap();
    let stored = async || match loaded.config.storage.backend().unwrap() {
        StorageBackend::Local { root } => {
            let mut files = Vec::new();
            walk(&root, &mut files);
            BTreeSet::from_iter(files.iter().map(|file| file.display().to_string()))
        }
        StorageBackend::S3 { prefix, .. } => {
            let (store, _) = fyrr_storage::namespace_store(&loaded.config).unwrap();
            store
                .list(Some(&prefix.into()))
                .map_ok(|object| object.location.to_string())
                .try_collect::<BTreeSet<_>>()
                .await
                .unwrap()
        }
    };
    let before = stored().await;

    let mut refusals = vec![
        uri.clone(),
        format!("{uri}/"),
        format!("{uri}/nested"),
        format!("{uri}/namespaces/dense-fixture/nested"),
        base.clone(),
        format!("{base}/"),
    ];
    if let Some(path) = uri.strip_prefix("file://") {
        // A relative target, so that resolving it takes a `..` as well.
        let target = Path::new("..").join(
            path.strip_prefix(&format!("{}/", root.parent().unwrap().display()))
                .unwrap(),
        );
        std::os::unix::fs::symlink(target, root.join("link")).unwrap();
        let link = format!("file://{}", root.join("link").display());
        refusals.extend([format!("{link}/nested"), link]);
    }
    let accepted: Vec<_> = refusals
        .iter()
        .map(|to| (to, report(&copy(&config, &at("to.toml", to)))))
        .filter(|(_, report)| !report.contains("copy_same_storage"))
        .collect();
    assert!(accepted.is_empty(), "{accepted:#?}");
    let dots = at("to.toml", &format!("{base}/other/../source/nested"));
    refused(&copy(&config, &dots), "storage.uri");
    assert_eq!(stored().await, before, "a refused copy writes nothing");
    if let Some(path) = uri.strip_prefix("file://") {
        assert!(!Path::new(path).join("nested").exists(), "no directory");
    }

    // The same prefix of another bucket, which does not exist.
    if uri.starts_with("s3://") {
        let to = at("to.toml", &uri.replace_exactly("s3://", "s3://other-", 1));
        refused(&copy(&config, &to), "storage_unavailable");
    }
    // Other storages, although the one name starts with the other.
    for to in [format!("{base}/source2"), format!("{base}/sourc")] {
        assert_eq!(copied(&config, &at("to.toml", &to))["copied"], true);
    }
    if backend == Backend::Local {
        std::fs::remove_dir_all(storage_of(&root.join("base.toml"))).unwrap();
    }
}

#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn overlapping_destinations_are_refused_on_local_storage() {
    overlapping_destinations_are_refused(Backend::Local).await;
}

#[tokio::test]
#[ignore = "real executable and RustFS fixture; scripts/ci"]
async fn overlapping_destinations_are_refused_on_real_s3() {
    overlapping_destinations_are_refused(Backend::S3).await;
}

/// A store that carries a PUT out whatever its condition, or that does not know a
/// condition, gets no namespace: neither a created nor a copied one. A copy leaves
/// nothing. Creating again says the same, and the store that honors the conditions
/// then takes the creation.
#[tokio::test]
#[ignore = "real executable and RustFS fixture; scripts/ci"]
async fn a_store_without_conditional_put_gets_no_namespace_on_real_s3() {
    use super::boundary::{ResponseTransform, proxied, proxy_transform};
    use std::sync::{Arc, atomic::AtomicBool};
    let (source, _source_root) = setup_sized(Backend::Local, 2);
    success(&source, &["writer", "namespace", "create"]);
    sync(&source);
    success(&source, &["writer", "commit"]);
    let ignored = "200 OK\r\nETag: \"fixture\"";
    let unknown = "501 Not Implemented";
    // `refusals`: only the answers that refuse a condition change. Otherwise every
    // answer to a PUT does; the proxy lets the PUT itself through, so a copy would
    // leave a claim that it was told it never got.
    for (refusals, answer) in [(true, ignored), (true, unknown), (false, unknown)] {
        let (config, _root) = setup_sized(Backend::S3, 0);
        let transform: ResponseTransform = Arc::new(move |request, response| {
            if request.starts_with("PUT ") && (!refusals || response.starts_with(b"HTTP/1.1 412")) {
                *response =
                    format!("HTTP/1.1 {answer}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                        .into_bytes();
            }
        });
        let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
        let (proxy, _guard) =
            proxy_transform(endpoint, Arc::new(AtomicBool::new(false)), transform, None);
        let unsuitable = proxied(&config, &proxy);
        let loaded = fyrr_core::config::load(&config).unwrap().config;
        let (store, root) = fyrr_storage::namespace_store(&loaded).unwrap();
        let left = async || -> Vec<_> {
            let listed = store.list(Some(&root)).map_ok(|object| object.location);
            listed.try_collect().await.unwrap()
        };
        if refusals {
            refused(&copy(&source, &unsuitable), "conditional_put_unsupported");
            assert_eq!(left().await, [], "a refused copy leaves nothing");
        }
        let create = ["writer", "namespace", "create"];
        for _ in 0..2 {
            refused(&run(&unsuitable, &create), "conditional_put_unsupported");
            assert!(!left().await.contains(&root.clone().join("head.json")));
        }
        success(&config, &create);
        // It exists now, and creating it again checks nothing.
        success(&unsuitable, &create);
    }
}

/// Pause both copies immediately before their final conditional renewal.
/// The first has checked its local deadline but its PUT is still in flight.
#[tokio::test]
#[ignore = "real CLI copy takeover on local storage; scripts/ci"]
async fn an_expired_copy_cannot_publish_after_takeover_on_local_storage() {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };
    let (config, _root) = setup_sized(Backend::Local, 1);
    success(&config, &["writer", "namespace", "create"]);
    sync(&config);
    success(&config, &["writer", "commit"]);
    let to = elsewhere(&config, "takeover", None);
    let prefix = storage_of(&to).join("namespaces/dense-fixture");
    let claim = ".namespace-copy.json";
    let pause = || {
        let checked = AtomicBool::new(false);
        let (gate, hook) = boundary::RequestGate::new(move |request, _, after| {
            if after && request.starts_with("GET ") && request.contains("/.namespace-delete.json") {
                checked.store(true, Ordering::SeqCst);
            }
            !after
                && request.starts_with("PUT ")
                && request.contains(claim)
                && checked.load(Ordering::SeqCst)
        });
        let stop = Arc::new(AtomicBool::new(false));
        let (endpoint, proxy) =
            boundary::proxy_at_boundary("local-storage".into(), stop.clone(), hook);
        let gate = gate;
        let mut command = hosts::worker_command(&boundary::proxied(&config, &endpoint));
        command
            .args(["writer", "namespace", "copy", "--to-config"])
            .arg(&to);
        let process = hosts::CommitProcess::from_command(command, stop);
        let renewal: Value = serde_json::from_slice(&gate.entered()).unwrap();
        let held = stored(&to, claim);
        assert_eq!(renewal["holder"], held["holder"]);
        // On assertion failure, release the gate before joining its proxy.
        (proxy, gate, process, held)
    };
    let (_old_proxy, old_gate, first, old) = pause();
    refused(&copy(&config, &to), "namespace_deleting");
    let mut trace = vec![
        json!({"state":{"owner":1,"published":prefix.join("head.json").try_exists().unwrap()}}),
    ];
    fyrr_core::clock::advance(std::time::Duration::from_secs(120)).unwrap();
    let expires: chrono::DateTime<chrono::Utc> =
        serde_json::from_value(old["expires_at"].clone()).unwrap();
    trace.push(json!({"action":"Expire","state":{"live":expires > fyrr_core::clock::now()}}));
    let (_new_proxy, new_gate, second, new) = pause();
    assert_ne!(old["holder"], new["holder"]);
    let owner = || match std::fs::read(prefix.join(claim)) {
        Ok(bytes) => {
            let current: Value = serde_json::from_slice(&bytes).unwrap();
            if current == old {
                1
            } else {
                assert_eq!(current, new);
                2
            }
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => 0,
        Err(e) => panic!("{e}"),
    };
    trace.push(json!({"action":"Takeover","state":{"owner":owner()}}));
    old_gate.release();
    let stale = first.finish_bounded();
    refused(&stale, "lease_lost");
    let held = owner();
    let published = prefix.join("head.json").try_exists().unwrap();
    assert_eq!(held, 2);
    assert!(!published);
    trace.push(
        json!({"action":"Renew","state":{"owner":held,"checked":1,"stopped":!stale.status.success(),
        "published":published}}),
    );
    new_gate.release();
    let done = second.finish_bounded();
    assert!(done.status.success(), "{}", report(&done));
    let copied = serde_json::from_slice::<Value>(&done.stdout).unwrap()["copied"] == true;
    let released = owner();
    assert!(copied);
    assert_eq!(released, 0);
    assert_eq!(success(&to, &["writer", "verify"])["verified"], true);
    trace.push(
        json!({"action":"Release","state":{"owner":released,"author":if copied {2} else {0},
        "published":prefix.join("head.json").try_exists().unwrap()}}),
    );
    record_trace("NamespaceCopy", json!(trace));
}

/// Reads `path` of the copy's namespace in the local storage of `config`.
fn stored(config: &Path, path: &str) -> Value {
    let path = storage_of(config)
        .join("namespaces/dense-fixture")
        .join(path);
    serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap()
}

/// The head and the identity it names.
fn served(config: &Path) -> (Value, Value) {
    let head = stored(config, "head.json");
    let identity = stored(config, head["identity"]["object"].as_str().unwrap());
    (head, identity)
}

/// The documents of `root_id` in `source` that the stdio subject of `config`
/// fetches.
fn fetch(config: &Path, source: &str, root_id: &str) -> Value {
    let mut client = super::mcp::Mcp::open(config);
    let found = client.call("fetch", json!({"source_id": source, "root_id": root_id}));
    assert_eq!(found["isError"], false, "{found}");
    found["structuredContent"]["documents"].clone()
}

/// Replaces in the file `config` each `old` of `edits`, once, by its `new`.
fn edited(config: &Path, edits: &[(&str, &str)]) {
    let mut text = std::fs::read_to_string(config).unwrap();
    for (old, new) in edits {
        text = text.replace_exactly(old, new, 1);
    }
    std::fs::write(config, text).unwrap();
}

/// A copy of a namespace whose permissions are synchronized carries its
/// member and grant snapshots, sealed again for the copy, and opens behind a
/// recovery gate: the reads it requires have not followed it, so no source
/// principal is served. A commit and a maintenance run in
/// a new process keep it closed and keep what it carried.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn a_copy_of_synchronized_rights_opens_closed_on_local_storage() {
    let (worker, commit, root) = incremental_source::fixture_host_at(
        8,
        false,
        "dense-fixture",
        setup_sized(Backend::Local, 8),
    );
    incremental_source::publish_initial(&worker, &commit, &root);
    // The source serves `a` to the stdio subject, a member of `group`.
    assert_eq!(
        fetch(&commit, "incremental", "a").as_array().unwrap().len(),
        1
    );

    let to = elsewhere(&commit, "restored", None);
    // Debris of an earlier run under the copy's new prefixes is cleared.
    let loaded = fyrr_core::config::load(&to).unwrap();
    let (store, namespace) = fyrr_storage::namespace_store(&loaded.config).unwrap();
    let debris = namespace.join("members").join("stopped.json");
    store.put(&debris, "{}".into()).await.unwrap();
    let done = copied(&commit, &to);
    let recovery = &done["recovery"];
    for entry in [
        "incremental:members",
        "incremental:permissions",
        "incremental:reconcile",
    ] {
        assert!(
            recovery["required"]
                .as_array()
                .unwrap()
                .contains(&json!(entry)),
            "{done}"
        );
    }
    assert_eq!(recovery["carried"], 1, "the members snapshot: {done}");
    assert!(done["origin_scan_seconds"].as_f64().unwrap() >= 0.0);
    assert!(store.head(&debris).await.is_err());

    let (head, identity) = served(&to);
    assert_eq!(head["recovering"], true, "{head}");
    assert_eq!(identity["inputs"], json!([]), "{identity}");
    let gate = &identity["recovery"];
    assert!(
        gate["drop"]
            .as_array()
            .unwrap()
            .contains(&json!("incremental"))
    );
    // The carried objects are in the copy, sealed for it.
    for input in gate["carried"].as_array().unwrap() {
        let object = input["object"].as_str().unwrap();
        assert!(
            storage_of(&to)
                .join("namespaces/dense-fixture")
                .join(object)
                .exists(),
            "{object}"
        );
    }
    let closed = |to: &Path| {
        assert_eq!(fetch(to, "incremental", "a"), json!([]), "closed");
        // A fixed source is served by its grant.
        assert_eq!(fetch(to, "allowed", "0.txt").as_array().unwrap().len(), 1);
    };
    closed(&to);
    let mut server = super::mcp::Mcp::spawn(
        super::hosts::worker_command(&to).args(["writer", "mcp"]),
        None,
    );
    let report = super::mcp::body(server.call("writer_status", json!({})));
    assert_eq!(report["recovery"], status(&to)["recovery"]);
    assert!(report["next"].as_str().unwrap().contains("pending"));
    server.finish(false);
    // A commit and maintenance in new processes keep the gate and what it
    // carried.
    success(&to, &["writer", "commit"]);
    success(&to, &["writer", "maintain"]);
    let (head, identity) = served(&to);
    assert_eq!(head["recovering"], true, "{head}");
    assert_eq!(identity["recovery"]["carried"], gate["carried"]);
    for input in gate["carried"].as_array().unwrap() {
        let object = input["object"].as_str().unwrap();
        assert!(
            storage_of(&to)
                .join("namespaces/dense-fixture")
                .join(object)
                .exists(),
            "{object}"
        );
    }
    closed(&to);
    success(&to, &["reader", "check"]);
    std::fs::remove_dir_all(storage_of(&to)).ok();
    std::fs::remove_dir_all(storage_of(&commit)).unwrap();
    std::fs::remove_dir_all(root).unwrap();
}

/// A `fixed` source that the copy's configuration leaves out keeps the reader list
/// published for it, not the readers its rows were indexed with, as in a commit without
/// its block. So does a copy of that copy, and neither waits behind a gate for it.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn a_fixed_source_left_out_of_the_copy_keeps_its_published_readers_on_local_storage() {
    let (config, root) = setup_on(Backend::Local);
    success(&config, &["writer", "namespace", "create"]);
    sync(&config);
    success(&config, &["writer", "commit"]);
    // Indexed for `grp:deny`, published for `grp:kept`.
    edited(
        &config,
        &[("readers = [\"grp:deny\"]", "readers = [\"grp:kept\"]")],
    );
    success(&config, &["writer", "commit"]);
    success(
        &config,
        &[
            "writer",
            "document",
            "hide",
            "--source",
            "allowed",
            "--root-id",
            "1.txt",
        ],
    );
    for (reader, documents) in [("grp:deny", 0), ("grp:kept", 1)] {
        let to = elsewhere(&config, &format!("left-out-{documents}"), None);
        let text = std::fs::read_to_string(&to).unwrap();
        let denied = text.find("[[sources]]\nid = \"denied\"").unwrap();
        std::fs::write(&to, &text[..denied]).unwrap();
        edited(
            &to,
            &[(
                "stdio_readers = [\"grp:allow\"]",
                &format!("stdio_readers = [\"grp:allow\", \"{reader}\"]"),
            )],
        );
        let again = elsewhere(&to, &format!("again-{documents}"), None);
        for (from, to) in [(&config, &to), (&to, &again)] {
            let done = copied(from, to);
            assert_eq!(done["recovery"], Value::Null, "{done}");
            assert_eq!(super::hosts::hidden_rows(to).await.len(), 1);
            assert_eq!(fetch(to, "allowed", "1.txt"), json!([]));
            // Also after a commit.
            for _ in 0..2 {
                let denied = fetch(to, "denied", "0.txt");
                assert_eq!(denied.as_array().unwrap().len(), documents, "{reader}");
                assert_eq!(fetch(to, "allowed", "0.txt").as_array().unwrap().len(), 1);
                success(to, &["writer", "commit"]);
            }
        }
        for path in [&to, &again] {
            std::fs::remove_dir_all(storage_of(path)).unwrap();
        }
    }
    std::fs::remove_dir_all(storage_of(&config)).unwrap();
    std::fs::remove_dir_all(root).unwrap();
}

/// A copy is refused, with nothing written, when its configuration
/// synchronizes a source's permissions through a provider that has no
/// permissions read or no listing, when it makes fixed a source whose
/// synchronized rights it carries, when it has no key to seal what it
/// carries, and when an input it would carry has a field this build does not
/// know. A data file of the published version that is not the size it was
/// published at is not the file that version names.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn a_copy_is_refused_when_it_could_not_read_the_rights_again_or_a_file_changed_on_local_storage()
 {
    let (worker, commit, root) = incremental_source::fixture_host_at(
        8,
        false,
        "dense-fixture",
        setup_sized(Backend::Local, 8),
    );
    incremental_source::publish_initial(&worker, &commit, &root);
    let refused_to = |suffix: &str, edits: &[(&str, &str)], code: &str| {
        let to = elsewhere(&commit, suffix, None);
        edited(&to, edits);
        refused(&copy(&commit, &to), code);
        assert!(
            !storage_of(&to).exists(),
            "{suffix}: nothing is written to a refused destination"
        );
    };
    refused_to(
        "content-only",
        &[("type='incremental-test'", "type='incremental-content-only'")],
        "copy_source_unsupported",
    );
    refused_to(
        "fixed",
        &[(
            "permissions='sync'\n[sources.intervals]\npermissions='5m'\nmembers='5m'\n",
            "permissions='fixed'\nreaders=['grp:allow']\n",
        )],
        "copy_source_unsupported",
    );
    let text = std::fs::read_to_string(&commit).unwrap();
    let source = text.find("\n[[sources]]\nid='incremental'").unwrap();
    let unkeyed = elsewhere(&commit, "unkeyed", None);
    std::fs::write(
        &unkeyed,
        text[..source]
            .replace_exactly(
                &storage_of(&commit).display().to_string(),
                &storage_of(&unkeyed).display().to_string(),
                1,
            )
            .replace_exactly(
                "encryption_key = { env = \"FYRR_TEST_ENCRYPTION_KEY\" }\n",
                "",
                1,
            ),
    )
    .unwrap();
    refused(&copy(&commit, &unkeyed), "encryption_key_missing");
    assert!(!storage_of(&unkeyed).exists());
    // An input of the source's identity with a field this build does not
    // know is never carried without it: the copy is refused, as one of a
    // newer release, and nothing is written.
    let namespace = storage_of(&commit).join("namespaces/dense-fixture");
    let head_path = namespace.join("head.json");
    let head_text = std::fs::read(&head_path).unwrap();
    let mut head: Value = serde_json::from_slice(&head_text).unwrap();
    let identity_path = namespace.join(head["identity"]["object"].as_str().unwrap());
    let identity_text = std::fs::read(&identity_path).unwrap();
    let mut identity: Value = serde_json::from_slice(&identity_text).unwrap();
    assert!(
        !identity["inputs"].as_array().unwrap().is_empty(),
        "{identity}"
    );
    identity["inputs"][0]["condition"] = json!("future");
    let changed = serde_json::to_vec(&identity).unwrap();
    std::fs::write(&identity_path, &changed).unwrap();
    head["identity"]["digest"] = json!(fyrr_core::limits::digest(&changed));
    std::fs::write(&head_path, serde_json::to_vec(&head).unwrap()).unwrap();
    let unknown = elsewhere(&commit, "unknown-input", None);
    refused(&copy(&commit, &unknown), "newer_release_required");
    assert!(!storage_of(&unknown).exists());
    std::fs::write(&identity_path, identity_text).unwrap();
    std::fs::write(&head_path, head_text).unwrap();
    std::fs::remove_dir_all(storage_of(&commit)).unwrap();
    std::fs::remove_dir_all(&root).unwrap();

    let (_, commit, root) = incremental_source::fixture_host_at(
        8,
        true,
        "dense-fixture",
        setup_sized(Backend::Local, 8),
    );
    let mut files = Vec::new();
    walk(
        &storage_of(&commit).join("namespaces/dense-fixture"),
        &mut files,
    );
    let data = files
        .iter()
        .find(|file| file.to_string_lossy().contains("/data/"))
        .expect("a data file");
    let size = std::fs::metadata(data).unwrap().len();
    std::fs::OpenOptions::new()
        .write(true)
        .open(data)
        .unwrap()
        .set_len(size - 1)
        .unwrap();
    let to = elsewhere(&commit, "refused", None);
    refused(&copy(&commit, &to), "copy_incomplete");
    std::fs::remove_dir_all(storage_of(&to)).ok();
    std::fs::remove_dir_all(storage_of(&commit)).unwrap();
    std::fs::remove_dir_all(root).unwrap();
}

/// `writer status` of `config` run as a worker, which discovers the
/// providers.
fn status(config: &Path) -> Value {
    let output = super::hosts::worker_command(config)
        .args(["writer", "status"])
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", report(&output));
    serde_json::from_slice(&output.stdout).unwrap()
}

/// The recovery gate `writer status` reports, or null when there is none.
fn recovery(config: &Path) -> Value {
    status(config)["recovery"].clone()
}

/// The objects a copy carried, as its identity names them.
fn carried(config: &Path) -> Vec<String> {
    served(config).1["recovery"]["carried"]
        .as_array()
        .unwrap()
        .iter()
        .map(|input| input["object"].as_str().unwrap().to_owned())
        .collect()
}

fn stored_object(config: &Path, object: &str) -> bool {
    storage_of(config)
        .join("namespaces/dense-fixture")
        .join(object)
        .exists()
}

/// The gate of a copy opens once every read it requires has followed the copy
/// (#312, design r2 §G3, r4 R3-2, r5 R4-7): `writer status` names each pending
/// read and why it waits; a read the configuration stopped running keeps the
/// gate closed; a permissions read that repeats the rows clears its entry. The
/// opened identity serves what the fresh reads grant, and maintenance past the
/// grace removes what the copy carried (r3 S1).
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn a_copy_opens_once_its_reads_follow_and_drops_what_it_carried_on_local_storage() {
    let (worker, commit, root) = incremental_source::fixture_host_at(
        8,
        false,
        "dense-fixture",
        setup_sized(Backend::Local, 8),
    );
    // Members read twelve times before the first commit: the snapshot the
    // copy carries is named under a members cursor epoch of two digits, which
    // the copy reads as maintenance does.
    incremental_source::initial(&root);
    for _ in 0..12 {
        super::hosts::worker_sync(&worker, &["incremental", "--kind", "members"]);
    }
    incremental_source::publish_initial(&worker, &commit, &root);
    // Members reads that repeat the published snapshot write no part, but
    // take the cursor's lease above every epoch a part was written under.
    for _ in 0..3 {
        super::hosts::worker_sync(&worker, &["incremental", "--kind", "members"]);
    }
    let to = elsewhere(&commit, "opened", None);
    copied(&commit, &to);
    let lease = |config: &Path| {
        stored(config, "cursors/incremental-members.json")["lease"]["epoch"]
            .as_u64()
            .unwrap()
    };
    // The copy's cursor writes above its source's.
    assert!(
        lease(&to) >= lease(&commit),
        "{} < {}",
        lease(&to),
        lease(&commit)
    );
    let carried = carried(&to);
    let member_epoch = |object: &str| {
        let name = object.strip_prefix("members/incremental-")?;
        name.split_once('-')?.0.parse::<u64>().ok()
    };
    assert!(
        carried
            .iter()
            .filter_map(|o| member_epoch(o))
            .any(|epoch| epoch >= 10),
        "{carried:?}"
    );
    assert!(
        carried
            .iter()
            .filter_map(|o| member_epoch(o))
            .all(|epoch| epoch < lease(&commit)),
        "{carried:?}"
    );
    // The members interval leaves the copy's configuration: the read stays
    // required, and says why it will not come.
    edited(&to, &[("members='5m'\n", "")]);
    let gate = recovery(&to);
    assert_eq!(gate["accepted_at"], Value::Null, "{gate}");
    assert_eq!(gate["cleared"], json!([]), "{gate}");
    assert_eq!(
        gate["pending"],
        json!([
            {"entry":"incremental:members","reason":"kind_not_configured"},
            {"entry":"incremental:permissions","reason":"awaiting_read"},
            {"entry":"incremental:reconcile","reason":"awaiting_read"}
        ]),
        "{gate}"
    );

    // The permissions, the same revisions as the rows, and a complete listing.
    incremental_source::input(
        &root,
        json!({"epoch":2,
            "permissions":[[{"id":"a","revision":"p1","readers":["grp:group"]},
                {"id":"b","revision":"p1","readers":["grp:group"]}]],
            "listing":[{"last":true,"complete":true,"roots":["a","b"]}]}),
    );
    super::hosts::worker_sync(
        &to,
        &[
            "incremental",
            "--kind",
            "permissions",
            "--kind",
            "reconcile",
        ],
    );
    success(&to, &["writer", "commit"]);
    assert_eq!(served(&to).0["recovering"], true);
    let gate = recovery(&to);
    assert_eq!(
        gate["cleared"],
        json!(["incremental:permissions", "incremental:reconcile"]),
        "{gate}"
    );
    assert_eq!(
        gate["pending"],
        json!([{"entry":"incremental:members","reason":"kind_not_configured"}]),
        "{gate}"
    );
    assert_eq!(fetch(&to, "incremental", "a"), json!([]), "closed");

    // The members interval is back, and its read opens the gate.
    edited(
        &to,
        &[("permissions='5m'\n", "permissions='5m'\nmembers='5m'\n")],
    );
    incremental_source::initial(&root);
    super::hosts::worker_sync(&to, &["incremental", "--kind", "members"]);
    success(&to, &["writer", "commit"]);
    let (head, identity) = served(&to);
    // An open gate is not written: the head says nothing of it.
    assert_eq!(head.get("recovering"), None, "{head}");
    assert_eq!(identity.get("recovery"), None, "{identity}");
    assert_eq!(recovery(&to), Value::Null);
    assert_eq!(fetch(&to, "incremental", "a").as_array().unwrap().len(), 1);

    // What the copy carried is named by no identity now; maintenance past the
    // grace removes it.
    for object in &carried {
        assert!(stored_object(&to, object), "{object}");
    }
    fyrr_core::clock::advance(std::time::Duration::from_secs(2 * 3600)).unwrap();
    success(&to, &["writer", "maintain"]);
    success(&to, &["writer", "maintain"]);
    for object in &carried {
        assert!(!stored_object(&to, object), "{object}");
    }
    assert_eq!(fetch(&to, "incremental", "a").as_array().unwrap().len(), 1);
    std::fs::remove_dir_all(storage_of(&to)).unwrap();
    std::fs::remove_dir_all(storage_of(&commit)).unwrap();
    std::fs::remove_dir_all(root).unwrap();
}

/// `fyrr` on `config` with the secrets of `keys`, as a worker, which succeeds.
fn keyed(config: &Path, keys: &[&super::api_key::Key], args: &[&str]) -> Output {
    let mut command = super::hosts::worker_command(config);
    for key in keys {
        command.env(key.variable, &key.secret);
    }
    let output = command.args(args).output().unwrap();
    assert!(output.status.success(), "{args:?}: {}", report(&output));
    output
}

/// How many documents of `root_id` in `source` the key fetches over HTTP.
async fn fetched_by(
    reader: &super::http_reader::Reader,
    key: &super::api_key::Key,
    source: &str,
    root_id: &str,
) -> usize {
    let found = reader
        .call(
            &key.secret,
            1,
            "fetch",
            json!({"source_id": source, "root_id": root_id}),
        )
        .await;
    assert_eq!(found["isError"], false, "{found}");
    found["structuredContent"]["documents"]
        .as_array()
        .unwrap()
        .len()
}

/// The `source/root` of each hit the key's search finds over HTTP.
async fn found_by(
    reader: &super::http_reader::Reader,
    key: &super::api_key::Key,
) -> BTreeSet<String> {
    let found = reader
        .call(
            &key.secret,
            2,
            "search",
            json!({"query":"fixture query","sources":["u","t"],"limit":20}),
        )
        .await;
    assert_eq!(found["isError"], false, "{found}");
    found["structuredContent"]["hits"]
        .as_array()
        .unwrap()
        .iter()
        .map(|hit| {
            format!(
                "{}/{}",
                hit["source_id"].as_str().unwrap(),
                hit["root_id"].as_str().unwrap()
            )
        })
        .collect()
}

/// Over HTTP with API keys (#312, design r8 S/T and r2 §G3). The rows of a
/// source `t` were written while it was fixed, so their readers are the
/// literals `usr:alice` and `grp:staff`; the copy synchronizes `t` and a
/// source `u`. While the gate is closed, no key reads either source, nor `t`
/// between its permissions and its listing. Once `t` has read both, the permissions at the same
/// revision, its rows admit the keys that name `grp:staff` and `usr:alice`, and no key
/// reads anything of `u`, still pending, with no error. Once `u` has read both, the
/// keys read as on main, and `u`'s rows as its fresh permissions grant them:
/// a reader removed upstream after the rights were copied reads nothing of
/// that document, by search or by fetch, and the reader it was granted to
/// reads it.
#[tokio::test]
#[ignore = "real HTTP executable and local storage; scripts/ci"]
async fn a_withheld_source_s_rows_wait_for_its_reads_over_http_on_local_storage() {
    use super::api_key::{Key, key_http};
    use super::http_reader::Reader;
    let (config, root) = setup_sized(Backend::Local, 8);
    let alice = Key::new("rc-alice-q7x", "FYRR_TEST_RECOVERY_ALICE", 41, "usr:alice");
    let bob = Key::new("rc-bob-q7x", "FYRR_TEST_RECOVERY_BOB", 42, "usr:bob");
    let carol = Key::new("rc-carol-q7x", "FYRR_TEST_RECOVERY_CAROL", 43, "grp:staff");
    let keys = [&alice, &bob, &carol];
    let t_input = root.join("t.json");
    let source = |id: &str, permissions: &str, fixture: &Path| {
        format!(
            "\n[[sources]]\nid='{id}'\ntype='incremental-test'\n{permissions}\n[sources.scope]\nfixture='{}'\n",
            fixture.display()
        )
    };
    let fixed = "permissions='fixed'\nreaders=['usr:alice', 'grp:staff']";
    let sync = "permissions='sync'\n[sources.intervals]\npermissions='5m'";
    let text = std::fs::read_to_string(&config).unwrap();
    std::fs::write(
        &config,
        format!(
            "{text}{}{}{}{}{}",
            source("u", sync, &root.join("input.json")),
            source("t", fixed, &t_input),
            alice.table(),
            bob.table(),
            carol.table()
        ),
    )
    .unwrap();
    incremental_source::input(
        &root,
        json!({"epoch":1,
            "content":[[incremental_source::doc("a","r1","fixture document 0"),
                incremental_source::doc("b","r1","fixture document 1")]],
            "permissions":[[{"id":"a","revision":"p1","readers":["usr:alice"]},
                {"id":"b","revision":"p1","readers":["usr:alice"]}]]}),
    );
    let readers = json!(["usr:alice", "grp:staff"]);
    std::fs::write(
        &t_input,
        json!({"epoch":1,"content":[[{"id":"x","revision":"r1","permission_revision":"p1",
            "readers":readers,"texts":["fixture document 2"]}]]})
        .to_string(),
    )
    .unwrap();
    keyed(&config, &keys, &["writer", "namespace", "create"]);
    keyed(
        &config,
        &keys,
        &["writer", "sync", "t", "--kind", "content"],
    );
    keyed(
        &config,
        &keys,
        &[
            "writer",
            "sync",
            "u",
            "--kind",
            "content",
            "--kind",
            "permissions",
        ],
    );
    keyed(&config, &keys, &["writer", "commit"]);
    keyed(&config, &keys, &["writer", "keys"]);
    // Before the copy each key reads what its reader names.
    let mut reader = Reader::start_appended(&config, &root, key_http).await;
    assert_eq!(fetched_by(&reader, &alice, "t", "x").await, 1);
    assert_eq!(fetched_by(&reader, &alice, "u", "b").await, 1);
    assert_eq!(fetched_by(&reader, &carol, "t", "x").await, 1);
    assert_eq!(fetched_by(&reader, &bob, "u", "b").await, 0);
    assert!(found_by(&reader, &alice).await.contains("u/a"));
    reader.stop().await;

    // The copy synchronizes `t`.
    let to = elsewhere(&config, "withheld-http", None);
    edited(&to, &[(fixed, sync)]);
    let output = keyed(
        &config,
        &keys,
        &[
            "writer",
            "namespace",
            "copy",
            "--to-config",
            to.to_str().unwrap(),
        ],
    );
    let done: Value = serde_json::from_slice(&output.stdout).unwrap();
    let required = done["recovery"]["required"].as_array().unwrap();
    for entry in [
        "u:permissions",
        "u:reconcile",
        "t:permissions",
        "t:reconcile",
    ] {
        assert!(required.contains(&json!(entry)), "{done}");
    }
    keyed(&to, &keys, &["writer", "keys"]);
    keyed(&to, &keys, &["writer", "commit"]);
    // Upstream, after the rights were copied: alice no longer reads `b`, bob
    // does; `t` states the readers its rows have, at their revision.
    incremental_source::input(
        &root,
        json!({"epoch":2,
            "permissions":[[{"id":"a","revision":"p1","readers":["usr:alice"]},
                {"id":"b","revision":"p2","readers":["usr:bob"]}]],
            "listing":[{"last":true,"complete":true,"roots":["a","b"]}]}),
    );
    std::fs::write(
        &t_input,
        json!({"epoch":2,
            "permissions":[[{"id":"x","revision":"p1","readers":readers}]],
            "listing":[{"last":true,"complete":true,"roots":["x"]}]})
        .to_string(),
    )
    .unwrap();
    // What each key reads of `t/x`, `u/a` and `u/b` by fetch, and finds
    // by search.
    let reads = async |to: &Path, key: &Key| {
        let mut reader = Reader::start_appended(to, &root, key_http).await;
        let fetched = [
            fetched_by(&reader, key, "t", "x").await,
            fetched_by(&reader, key, "u", "a").await,
            fetched_by(&reader, key, "u", "b").await,
        ];
        let found = found_by(&reader, key).await;
        reader.stop().await;
        (fetched, found)
    };
    let none = ([0, 0, 0], BTreeSet::new());
    let staff = ([1, 0, 0], BTreeSet::from(["t/x".to_owned()]));
    let withheld = async |to: &Path| {
        assert_eq!(reads(to, &carol).await, staff);
        assert_eq!(reads(to, &alice).await, staff);
        assert_eq!(reads(to, &bob).await, none);
    };
    for key in keys {
        assert_eq!(reads(&to, key).await, none, "{}", key.name);
    }
    let pending = |to: &Path| -> Value {
        let output = keyed(to, &keys, &["writer", "status"]);
        serde_json::from_slice::<Value>(&output.stdout).unwrap()["recovery"]["pending"].clone()
    };
    // `t` reads both: its rows admit `grp:staff` and `usr:alice`; nothing of
    // `u`, which the gate still waits for.
    keyed(
        &to,
        &keys,
        &["writer", "sync", "t", "--kind", "permissions"],
    );
    keyed(&to, &keys, &["writer", "commit"]);
    for key in keys {
        assert_eq!(reads(&to, key).await, none, "{}", key.name);
    }
    keyed(&to, &keys, &["writer", "sync", "t", "--kind", "reconcile"]);
    keyed(&to, &keys, &["writer", "commit"]);
    assert_eq!(served(&to).0["recovering"], true);
    assert_eq!(
        pending(&to),
        json!([{"entry":"u:permissions","reason":"awaiting_read"},
            {"entry":"u:reconcile","reason":"awaiting_read"}])
    );
    withheld(&to).await;
    // One of `u`'s reads clears; the other still withholds it.
    keyed(
        &to,
        &keys,
        &["writer", "sync", "u", "--kind", "permissions"],
    );
    keyed(&to, &keys, &["writer", "commit"]);
    assert_eq!(served(&to).0["recovering"], true);
    withheld(&to).await;
    keyed(&to, &keys, &["writer", "sync", "u", "--kind", "reconcile"]);
    keyed(&to, &keys, &["writer", "commit"]);
    assert_eq!(served(&to).0.get("recovering"), None);

    assert_eq!(
        reads(&to, &alice).await,
        (
            [1, 1, 0],
            BTreeSet::from(["t/x".to_owned(), "u/a".to_owned()])
        )
    );
    assert_eq!(
        reads(&to, &bob).await,
        ([0, 0, 1], BTreeSet::from(["u/b".to_owned()]))
    );
    assert_eq!(reads(&to, &carol).await, staff);

    // A separate copy of the same backup, whose operator accepts the rights
    // it carried (r8): the keys read `u` as the backup granted, and `t`, which
    // carried none, still waits for its read. The first copy keeps what its
    // fresh reads granted.
    let forced = elsewhere(&config, "forced-http", None);
    edited(&forced, &[(fixed, sync)]);
    keyed(
        &config,
        &keys,
        &[
            "writer",
            "namespace",
            "copy",
            "--to-config",
            forced.to_str().unwrap(),
        ],
    );
    keyed(&forced, &keys, &["writer", "keys"]);
    keyed(&forced, &keys, &["writer", "commit"]);
    assert_eq!(reads(&forced, &alice).await, none);
    keyed(
        &forced,
        &keys,
        &["writer", "namespace", "recovery", "accept-backup-rights"],
    );
    assert_eq!(served(&forced).0.get("recovering"), None);
    assert_eq!(
        reads(&forced, &alice).await,
        (
            [0, 1, 1],
            BTreeSet::from(["u/a".to_owned(), "u/b".to_owned()])
        )
    );
    for key in [&bob, &carol] {
        assert_eq!(reads(&forced, key).await, none, "{}", key.name);
    }
    assert_eq!(reads(&to, &alice).await.0, [1, 1, 0]);
    std::fs::remove_dir_all(storage_of(&forced)).unwrap();
    std::fs::remove_dir_all(storage_of(&to)).unwrap();
    std::fs::remove_dir_all(storage_of(&config)).unwrap();
    std::fs::remove_dir_all(root).unwrap();
}

/// The roots of `incremental` that the stdio subject of `config` finds.
fn found(config: &Path) -> BTreeSet<String> {
    let search = success(
        config,
        &["reader", "search", "fixture query", "--limit", "20"],
    );
    search["hits"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|hit| hit["source_id"] == "incremental")
        .map(|hit| hit["root_id"].as_str().unwrap().to_owned())
        .collect()
}

/// The recovery #312 asks for, end to end. A namespace whose permissions and
/// members are synchronized holds a document `a` its staff group reads and a
/// record `b` only its secret group reads; alice is in staff, bob in both. A
/// destination without an encryption key is refused before anything is
/// written. The backup is a copy; one that stopped before its head is no
/// namespace, and the command run again completes it. Then the original
/// storage is gone, upstream bob leaves the secret group, and the backup is
/// copied into storage of its own, behind the same gate. Until its reads
/// follow it, alice, whom its configuration names, reads neither, and bob,
/// whom only the carried members knew, is no subject of it. Once they have,
/// each reads by search and by fetch what the current authority grants, not
/// what the backup held: bob no longer reads `b`, and `writer status` has no
/// `recovery` key. The copy's writer then builds the next identity generation
/// from its own reads, and a grant made upstream after the recovery reaches
/// alice.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn a_backup_of_synchronized_rights_recovers_into_independent_storage_on_local_storage() {
    let (worker, commit, root) = incremental_source::fixture_host_at(
        8,
        false,
        "dense-fixture",
        setup_sized(Backend::Local, 8),
    );
    // Members by email: alice is the stdio subject of the fixture, bob that
    // of a second configuration of the same storage.
    let members = |secret: &[&str]| {
        json!([{"users":[
                {"id":"alice","email":"fixture@example.test","email_verification":"verified_corporate","active":true},
                {"id":"bob","email":"bob@example.test","email_verification":"verified_corporate","active":true}],
            "groups":[{"id":"staff","members":["usr:alice","usr:bob"]},{"id":"secret","members":secret}]}])
    };
    let permissions = json!([[{"id":"a","revision":"p1","readers":["grp:staff"]},
        {"id":"b","revision":"p1","readers":["grp:secret"]}]]);
    incremental_source::input(
        &root,
        json!({"epoch":1,
            "content":[[incremental_source::doc("a","r1","fixture document 0"),
                incremental_source::doc("b","r1","fixture document 1")]],
            "permissions":permissions,
            "members":members(&["usr:bob"])}),
    );
    super::hosts::worker_sync(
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
    success(&commit, &["writer", "commit"]);
    let bob_of = |config: &Path| {
        let bob = config.with_file_name(format!(
            "{}-bob.toml",
            config.file_stem().unwrap().to_str().unwrap()
        ));
        let text = std::fs::read_to_string(config).unwrap().replace_exactly(
            "stdio_user = \"fixture@example.test\"",
            "stdio_user = \"bob@example.test\"",
            1,
        );
        std::fs::write(&bob, text).unwrap();
        bob
    };
    // What alice and bob fetch of `a` and `b`.
    let reads = |alice: &Path, bob: &Path| {
        let count = |config: &Path, root_id: &str| {
            fetch(config, "incremental", root_id)
                .as_array()
                .unwrap()
                .len()
        };
        [
            [count(alice, "a"), count(alice, "b")],
            [count(bob, "a"), count(bob, "b")],
        ]
    };
    assert_eq!(reads(&commit, &bob_of(&commit)), [[1, 0], [1, 1]]);

    // A destination without the key that seals the carried snapshots.
    let text = std::fs::read_to_string(&commit).unwrap();
    let unkeyed = elsewhere(&commit, "unkeyed", None);
    let source = text.find("\n[[sources]]\nid='incremental'").unwrap();
    std::fs::write(
        &unkeyed,
        text[..source]
            .replace_exactly(
                &storage_of(&commit).display().to_string(),
                &storage_of(&unkeyed).display().to_string(),
                1,
            )
            .replace_exactly(
                "encryption_key = { env = \"FYRR_TEST_ENCRYPTION_KEY\" }\n",
                "",
                1,
            ),
    )
    .unwrap();
    refused(&copy(&commit, &unkeyed), "encryption_key_missing");
    assert!(!storage_of(&unkeyed).exists());

    // The gate a copy requires and carries.
    let gated = |done: &Value| {
        assert_eq!(
            done["recovery"]["carried"], 1,
            "the members snapshot: {done}"
        );
        let required = done["recovery"]["required"].as_array().unwrap();
        for entry in [
            "incremental:members",
            "incremental:permissions",
            "incremental:reconcile",
        ] {
            assert!(required.contains(&json!(entry)), "{done}");
        }
    };
    // The backup. A copy that stopped before its head is no namespace: no
    // reader opens it. Run again, the command completes it.
    let backup = elsewhere(&commit, "backup", None);
    copied(&commit, &backup);
    std::fs::remove_file(storage_of(&backup).join("namespaces/dense-fixture/head.json")).unwrap();
    for args in [
        &["reader", "check"][..],
        &["reader", "search", "fixture query"],
    ] {
        refused(&run(&backup, args), "namespace_unavailable");
    }
    let backed_up = copied(&commit, &backup);
    gated(&backed_up);

    // The original storage is gone; upstream, bob leaves the secret group
    // after the backup.
    std::fs::remove_dir_all(storage_of(&commit)).unwrap();
    incremental_source::input(
        &root,
        json!({"epoch":2,
            "permissions":permissions,
            "listing":[{"last":true,"complete":true,"roots":["a","b"]}],
            "members":members(&[])}),
    );
    // The recovery: a copy of the backup, which was itself behind a gate,
    // into storage of its own. It keeps the backup's `rights_as_of`.
    let to = elsewhere(&backup, "recovered", None);
    let done = copied(&backup, &to);
    gated(&done);
    assert_eq!(
        done["recovery"]["rights_as_of"], backed_up["recovery"]["rights_as_of"],
        "{done}"
    );
    let to_bob = bob_of(&to);
    success(&to, &["writer", "commit"]);
    assert_eq!(served(&to).0["recovering"], true);
    // Closed: alice, whom the copy's configuration names, reads neither, and
    // bob, a subject only the carried members knew, is no subject of it.
    assert_eq!(fetch(&to, "incremental", "a"), json!([]), "closed");
    assert_eq!(fetch(&to, "incremental", "b"), json!([]), "closed");
    // The reader says that the gate is closed, not that it cannot authorize bob.
    refused(&run(&to_bob, &["reader", "check"]), "recovery_gate_closed");

    // The reads follow the copy, from the copy's own configuration.
    super::hosts::worker_sync(
        &to,
        &[
            "incremental",
            "--kind",
            "permissions",
            "--kind",
            "reconcile",
            "--kind",
            "members",
        ],
    );
    success(&to, &["writer", "commit"]);
    let (head, identity) = served(&to);
    assert_eq!(head.get("recovering"), None, "{head}");
    assert_eq!(identity.get("recovery"), None, "{identity}");
    // An open gate is no key of `writer status`, not a null one.
    let open = status(&to);
    assert_eq!(open.get("recovery"), None, "{open}");
    // The current authority: bob reads `a`, which staff still grants, and no
    // longer `b`, by fetch or by search.
    assert_eq!(reads(&to, &to_bob), [[1, 0], [1, 0]]);
    assert_eq!(found(&to), BTreeSet::from(["a".to_owned()]));
    assert_eq!(found(&to_bob), BTreeSet::from(["a".to_owned()]));
    success(&to, &["reader", "check"]);

    // The copy's writer builds the next identity generation from its own
    // reads: a grant made upstream since reaches alice.
    let generation = identity["generation"].as_u64().unwrap();
    incremental_source::input(&root, json!({"epoch":3, "members":members(&["usr:alice"])}));
    super::hosts::worker_sync(&to, &["incremental", "--kind", "members"]);
    success(&to, &["writer", "commit"]);
    let (_, next) = served(&to);
    assert!(next["generation"].as_u64().unwrap() > generation, "{next}");
    assert!(!next["inputs"].as_array().unwrap().is_empty(), "{next}");
    assert_eq!(next.get("recovery"), None, "{next}");
    assert_eq!(reads(&to, &to_bob), [[1, 1], [1, 0]]);
    assert_eq!(found(&to), BTreeSet::from(["a".to_owned(), "b".to_owned()]));
    std::fs::remove_dir_all(storage_of(&to)).unwrap();
    std::fs::remove_dir_all(storage_of(&backup)).unwrap();
    std::fs::remove_dir_all(root).unwrap();
}

/// A copy clears its directory only by a directory read after the copy
/// (#312): a snapshot file counts from the `built_at` it states, not from when
/// it is pulled, and only once that is later than the copy by more than
/// `max_clock_skew`, since another machine's clock built it. The file a backup
/// holds, pulled after the restore, is published but opens nothing, and
/// `writer status` says why.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn a_snapshot_file_built_before_the_copy_clears_no_directory_on_local_storage() {
    use super::directory::{artifact, pulled, snapshot, user};
    let (worker, commit, root) = incremental_source::fixture_host_at(
        8,
        false,
        "dense-fixture",
        setup_sized(Backend::Local, 8),
    );
    incremental_source::publish_initial(&worker, &commit, &root);
    let loaded = fyrr_core::config::load(&commit).unwrap();
    let mut file = snapshot(&loaded.config, "snapshot");
    file.hashing = artifact(&commit).await.1.hashing;
    file.users
        .push(user(&loaded.config, "fixture@example.test"));
    let backed_up = file.built_at;
    pulled(&commit, &file);
    let source = commit.with_file_name("directory-snapshot.toml");
    fyrr_core::clock::advance(std::time::Duration::from_secs(3600)).unwrap();
    let to = elsewhere(&source, "directory-copy", None);
    let done = copied(&source, &to);
    assert!(
        done["recovery"]["required"]
            .as_array()
            .unwrap()
            .contains(&json!("directory")),
        "{done}"
    );
    let copied_at: chrono::DateTime<chrono::Utc> =
        serde_json::from_value(done["recovery"]["copied_at"].clone()).unwrap();
    let bound = copied_at + chrono::TimeDelta::minutes(10);
    let directory = |to: &Path| {
        let gate = recovery(to);
        let cleared = gate["cleared"]
            .as_array()
            .unwrap()
            .contains(&json!("directory"));
        let pending = gate["pending"]
            .as_array()
            .unwrap()
            .iter()
            .find(|pending| pending["entry"] == "directory")
            .cloned();
        (cleared, pending)
    };
    let stale = |built_at: chrono::DateTime<chrono::Utc>| {
        (
            false,
            Some(json!({"entry": "directory", "reason": "stale_snapshot",
                "built_at": built_at, "built_after": bound})),
        )
    };
    let pulled = |file: &fyrr_core::directory::DirectorySnapshot| {
        std::fs::write(
            commit.with_file_name("directory-snapshot.json"),
            write_contract(file),
        )
        .unwrap();
        success(&to, &["writer", "sync", "--directory"]);
    };
    assert_eq!(directory(&to), stale(backed_up));

    // The file the backup holds, unchanged.
    pulled(&file);
    assert_eq!(directory(&to), stale(backed_up));
    // Built after the copy, but by less than the clock skew allowed.
    file.built_at = fyrr_core::clock::now();
    pulled(&file);
    assert_eq!(directory(&to), stale(file.built_at));
    // Past the skew, the backup's file still clears nothing, however late
    // it is pulled.
    fyrr_core::clock::advance(std::time::Duration::from_secs(11 * 60)).unwrap();
    file.built_at = backed_up;
    pulled(&file);
    assert_eq!(directory(&to), stale(backed_up));
    assert_eq!(served(&to).0["recovering"], true);
    // A file that status cannot look at without taking what a pull reads,
    // or none, is unverified, and says why.
    let path = commit.with_file_name("directory-snapshot.json");
    let unverified = |cause| {
        (
            false,
            Some(
                json!({"entry": "directory", "reason": "snapshot_unverified",
                "cause": cause, "built_after": bound}),
            ),
        )
    };
    std::fs::remove_file(&path).unwrap();
    assert_eq!(directory(&to), unverified("missing"));
    let fifo = std::process::Command::new("mkfifo")
        .arg(&path)
        .status()
        .unwrap();
    assert!(fifo.success());
    assert_eq!(directory(&to), unverified("not_a_file"));
    std::fs::remove_file(&path).unwrap();
    // A file built after it clears it.
    file.built_at = fyrr_core::clock::now();
    pulled(&file);
    assert_eq!(directory(&to), (true, None));
    std::fs::remove_dir_all(storage_of(&to)).ok();
    std::fs::remove_dir_all(storage_of(&commit)).unwrap();
    std::fs::remove_dir_all(root).unwrap();
}

/// The identities of the inputs the serving identity of `config` holds.
fn input_ids(config: &Path) -> BTreeSet<String> {
    served(config).1["inputs"]
        .as_array()
        .unwrap()
        .iter()
        .map(|input| input["id"].as_str().unwrap().to_owned())
        .collect()
}

const ACCEPT: [&str; 4] = ["writer", "namespace", "recovery", "accept-backup-rights"];
const CONFIRM: [&str; 5] = ["writer", "namespace", "recovery", "confirm", "--directory"];

/// The operator accepts the rights a copy carried (#312, design r4 R3-5, r5
/// R4-4, r2 §G4). What a read that followed the copy confirmed stays: a
/// permissions read that granted a folder to no one leaves it granted to no
/// one, and the members read again are the fresh ones. A separate copy of the
/// same source, accepted at once, serves the folder as the backup granted it.
/// An accepted gate leaves nothing pending, so a members read that repeats
/// the published snapshot writes no envelope and a content commit publishes
/// no identity; a copy of it keeps when the rights it carried were read.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn accepted_backup_rights_keep_what_reads_confirmed_and_their_date_on_local_storage() {
    use fyrr_core::connector::SyncKind;
    let (worker, commit, root) = incremental_source::fixture_host_at(
        8,
        false,
        "dense-fixture",
        setup_sized(Backend::Local, 8),
    );
    incremental_source::publish_initial(&worker, &commit, &root);
    // `a` is read through a folder's grant alone.
    let folder = json!({"id":"a","revision":"p2","readers":[],"containers":["folder"]});
    incremental_source::input(
        &root,
        json!({"epoch":2,"permissions":[[folder]],
            "container_grants":[[{"container_id":"folder","container_kind":"folder",
                "permission_revision":"c1","readers":["grp:group"]}]]}),
    );
    super::hosts::worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    incremental_source::publish(&commit);
    assert_eq!(
        fetch(&commit, "incremental", "a").as_array().unwrap().len(),
        1
    );

    let to = elsewhere(&commit, "accepted", None);
    let kept = elsewhere(&commit, "kept", None);
    let done = copied(&commit, &to);
    copied(&commit, &kept);
    assert_eq!(done["recovery"]["carried"], 2, "{done}");
    let rights_as_of = done["recovery"]["rights_as_of"].clone();
    // Only a SCIM directory is confirmed.
    refused(&run(&to, &CONFIRM), "recovery_not_pending");

    // After the copy, the members are read again, and a complete permissions
    // read grants the folder to no one; the listing never comes.
    fyrr_core::clock::advance(std::time::Duration::from_secs(60)).unwrap();
    let members = json!([{"users":[{"id":"u","email":"fixture@example.test",
            "email_verification":"verified_corporate","active":true}],
        "groups":[{"id":"child","members":["usr:u"]},{"id":"group","members":["grp:child"]}]}]);
    incremental_source::input(
        &root,
        json!({"epoch":3,"permissions":[[folder]],"members":members}),
    );
    // Each read that waits for a commit counts first.
    for kind in ["members", "permissions"] {
        super::hosts::worker_sync(&to, &["incremental", "--kind", kind]);
        let (head, before) = served(&to);
        let waiting = run(&to, &ACCEPT);
        let hint = String::from_utf8_lossy(&waiting.stderr).contains("fyrr writer commit");
        refused(&waiting, "recovery_commit_required");
        assert!(hint, "{kind}: {waiting:?}");
        let (after, identity) = served(&to);
        assert_eq!((&after["policy"], &identity), (&head["policy"], &before));
        success(&to, &["writer", "commit"]);
    }
    let gate = recovery(&to);
    assert_eq!(
        gate["cleared"],
        json!(["incremental:members", "incremental:permissions"]),
        "{gate}"
    );
    assert_eq!(
        gate["pending"],
        json!([{"entry":"incremental:reconcile","reason":"awaiting_read"}]),
        "{gate}"
    );
    assert_eq!(fetch(&to, "incremental", "b"), json!([]), "closed");

    let accepted = success(&to, &ACCEPT);
    assert_eq!(accepted["rights_as_of"], rights_as_of, "{accepted}");
    let (head, identity) = served(&to);
    assert_eq!(head.get("recovering"), None, "{head}");
    let fields: BTreeSet<&str> = identity["recovery"]
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    assert_eq!(
        fields,
        BTreeSet::from(["accepted_at", "copied_at", "rights_as_of"]),
        "{identity}"
    );
    // The fresh members, and no grant: the read confirmed none.
    assert_eq!(input_ids(&to), BTreeSet::from(["incremental".to_owned()]));
    assert_eq!(fetch(&to, "incremental", "a"), json!([]));
    assert_eq!(fetch(&to, "incremental", "b").as_array().unwrap().len(), 1);
    let gate = recovery(&to);
    assert_eq!(gate["pending"], json!([]), "{gate}");
    assert_eq!(gate["rights_as_of"], rights_as_of, "{gate}");
    assert!(gate["accepted_at"].is_string(), "{gate}");
    refused(&run(&to, &ACCEPT), "recovery_not_pending");

    // Nothing is pending: a members read that repeats what is published
    // writes no envelope, and a content commit no identity.
    let members_envelopes = async |config: &Path| {
        incremental_source::envelopes(config)
            .await
            .into_iter()
            .filter(|(_, envelope)| envelope.kind == SyncKind::Members)
            .count()
    };
    let staged = members_envelopes(&to).await;
    incremental_source::input(
        &root,
        json!({"epoch":4,"content":[[incremental_source::doc("c","r1","fixture document 2")]],
            "members":members}),
    );
    super::hosts::worker_sync(
        &to,
        &["incremental", "--kind", "content", "--kind", "members"],
    );
    assert_eq!(members_envelopes(&to).await, staged, "no members envelope");
    let before = served(&to).0;
    success(&to, &["writer", "commit"]);
    let after = served(&to).0;
    assert_ne!(after["content"], before["content"], "{after}");
    assert_eq!(after["identity"], before["identity"], "{after}");

    // The copy accepted at once serves what the backup granted.
    success(&kept, &ACCEPT);
    assert_eq!(
        input_ids(&kept),
        BTreeSet::from([
            "incremental".to_owned(),
            "permissions:incremental".to_owned()
        ])
    );
    assert_eq!(
        fetch(&kept, "incremental", "a").as_array().unwrap().len(),
        1
    );

    // A copy of the accepted copy keeps when its rights were read.
    let again = elsewhere(&to, "again", None);
    let done = copied(&to, &again);
    assert_eq!(done["recovery"]["rights_as_of"], rights_as_of, "{done}");
    assert_eq!(recovery(&again)["rights_as_of"], rights_as_of);
    for config in [&to, &kept, &again] {
        std::fs::remove_dir_all(storage_of(config)).unwrap();
    }
    std::fs::remove_dir_all(storage_of(&commit)).unwrap();
    std::fs::remove_dir_all(root).unwrap();
}

/// Confirming the SCIM directory clears only `directory` (#312): a source
/// whose reads have not followed the copy keeps the gate closed, `writer
/// status` still names its reads, and a key its rows admit reads nothing of it
/// until they do. The identity holds what a confirm that stopped after its
/// first write leaves, an empty directory naming SCIM published since the
/// copy: confirming again finishes it.
#[tokio::test]
#[ignore = "real HTTP executable and local storage; scripts/ci"]
async fn confirming_the_directory_leaves_a_source_s_reads_pending_on_local_storage() {
    use super::api_key::{Key, key_http};
    use super::http_reader::Reader;
    use super::scim::{OP_TOKEN, SCIM_TOKEN};
    let (config, root) = setup_sized(Backend::Local, 8);
    let alice = Key::new("rc-alice-m1x", "FYRR_TEST_CONFIRM_ALICE", 45, "usr:alice");
    let scim = "\n[identity.directory]\nprovider='scim'\nissuer='https://issuer.one'\nverified_domains=['example.test']\ncredentials={env='SCIM_TOKEN'}\nsync_interval='5m'\n";
    let text = std::fs::read_to_string(&config).unwrap();
    std::fs::write(
        &config,
        format!(
            "{text}\n[[sources]]\nid='u'\ntype='incremental-test'\npermissions='sync'\n\
             [sources.intervals]\npermissions='5m'\n[sources.scope]\nfixture='{}'\n{}{scim}\
             [writer.serve.admin]\nlisten='{}'\noperator_token={{env='OP_TOKEN'}}\n",
            root.join("input.json").display(),
            alice.table(),
            free_address(),
        ),
    )
    .unwrap();
    let succeeds = |config: &Path, args: &[&str]| -> Value {
        let output = super::hosts::worker_command(config)
            .args(args)
            .env(alice.variable, &alice.secret)
            .env("SCIM_TOKEN", SCIM_TOKEN)
            .env("OP_TOKEN", OP_TOKEN)
            .output()
            .unwrap();
        assert!(output.status.success(), "{args:?}: {}", report(&output));
        serde_json::Deserializer::from_slice(&output.stdout)
            .into_iter::<Value>()
            .last()
            .unwrap()
            .unwrap()
    };
    incremental_source::input(
        &root,
        json!({"epoch":1,
            "content":[[incremental_source::doc("a","r1","fixture document 0")]],
            "permissions":[[{"id":"a","revision":"p1","readers":["usr:alice"]}]]}),
    );
    succeeds(&config, &["writer", "namespace", "create"]);
    succeeds(
        &config,
        &[
            "writer",
            "sync",
            "u",
            "--kind",
            "content",
            "--kind",
            "permissions",
        ],
    );
    succeeds(&config, &["writer", "commit"]);
    let to = elsewhere(&config, "confirmed-pending", None);
    let done = succeeds(
        &config,
        &[
            "writer",
            "namespace",
            "copy",
            "--to-config",
            to.to_str().unwrap(),
        ],
    );
    assert_eq!(
        done["recovery"]["required"],
        json!(["directory", "u:permissions", "u:reconcile"]),
        "{done}"
    );
    succeeds(&to, &["writer", "keys"]);
    let reads = async || {
        let mut reader = Reader::start_appended(&to, &root, key_http).await;
        let fetched = fetched_by(&reader, &alice, "u", "a").await;
        reader.stop().await;
        fetched
    };

    // A confirm stopped after its first write: an empty directory naming
    // SCIM, published since the copy, and `directory` still pending.
    let loaded = fyrr_core::config::load(&to).unwrap();
    let mut file = super::directory::snapshot(&loaded.config, "scim");
    file.hashing = super::directory::artifact(&to).await.1.hashing;
    file.built_at = fyrr_core::clock::now() - chrono::TimeDelta::hours(1);
    let snapshot_file = to.with_file_name("confirmed-pending-directory.json");
    std::fs::write(&snapshot_file, write_contract(&file)).unwrap();
    let pulling = to.with_file_name("confirmed-pending-pull.toml");
    std::fs::write(
        &pulling,
        std::fs::read_to_string(&to).unwrap().replace_exactly(
            scim,
            &format!(
                "\n[identity.directory]\nprovider='snapshot'\nsnapshot_file='{}'\n",
                snapshot_file.display()
            ),
            1,
        ),
    )
    .unwrap();
    succeeds(&pulling, &["writer", "sync", "--directory"]);
    let gate = succeeds(&to, &["writer", "status"])["recovery"].clone();
    assert_eq!(gate["cleared"], json!([]), "{gate}");
    let mut server = super::mcp::Mcp::spawn(
        super::hosts::worker_command(&to)
            .args(["writer", "mcp"])
            .env(alice.variable, &alice.secret)
            .env("SCIM_TOKEN", SCIM_TOKEN)
            .env("OP_TOKEN", OP_TOKEN),
        None,
    );
    let status = super::mcp::body(server.call("writer_status", json!({})));
    let confirm = "fyrr writer namespace recovery confirm --directory";
    let next = status["next"].as_str().unwrap();
    assert!(
        next.split_once(confirm)
            .is_some_and(|(before, _)| before.contains("SCIM")),
        "{next}"
    );

    let confirmed = succeeds(&to, &CONFIRM);
    assert_eq!(confirmed["recovering"], true, "{confirmed}");
    let status = super::mcp::body(server.call("writer_status", json!({})));
    assert!(!status["next"].as_str().unwrap().contains(confirm));
    server.finish(false);
    assert_eq!(served(&to).0["recovering"], true);
    let gate = succeeds(&to, &["writer", "status"])["recovery"].clone();
    assert_eq!(gate["cleared"], json!(["directory"]), "{gate}");
    assert_eq!(
        gate["pending"],
        json!([{"entry":"u:permissions","reason":"awaiting_read"},
            {"entry":"u:reconcile","reason":"awaiting_read"}]),
        "{gate}"
    );
    assert_eq!(reads().await, 0);

    // Once the source has read both, the gate opens and the key reads it.
    incremental_source::input(
        &root,
        json!({"epoch":2,
            "permissions":[[{"id":"a","revision":"p1","readers":["usr:alice"]}]],
            "listing":[{"last":true,"complete":true,"roots":["a"]}]}),
    );
    succeeds(
        &to,
        &[
            "writer",
            "sync",
            "u",
            "--kind",
            "permissions",
            "--kind",
            "reconcile",
        ],
    );
    succeeds(&to, &["writer", "commit"]);
    assert_eq!(served(&to).0.get("recovering"), None);
    assert_eq!(reads().await, 1);
    std::fs::remove_dir_all(storage_of(&to)).unwrap();
    std::fs::remove_dir_all(storage_of(&config)).unwrap();
    std::fs::remove_dir_all(root).unwrap();
}

/// A copy whose directory is SCIM (#312, design r2 §G4): the copy starts from
/// an empty directory, so the SCIM API lists no user of the backup, and no SCIM
/// change clears the gate's `directory` entry, since none tells that the
/// identity provider provisioned everything again. The operator confirms the
/// directory once it has: a user removed after the backup stays absent. With
/// no change at all, confirming publishes an empty directory, so that the
/// readers configured with it serve the operator's keys. Only a directory
/// that SCIM wrote since the copy is confirmed.
#[tokio::test]
#[ignore = "writer HTTP and local storage; scripts/ci"]
async fn a_scim_directory_is_confirmed_after_its_provider_provisions_it_again_on_local_storage() {
    use super::api_key::{Key, key_http};
    use super::http_reader::Reader;
    use super::scim::{OP_TOKEN, SCIM_TOKEN, Service, user};
    use reqwest::Method;
    let (config, root) = setup_sized(Backend::Local, 8);
    let carol = Key::new("rc-carol-s4x", "FYRR_TEST_SCIM_CAROL", 44, "grp:allow");
    let address = free_address().to_string();
    let scim = "\n[identity.directory]\nprovider='scim'\nissuer='https://issuer.one'\nverified_domains=['example.test']\ncredentials={env='SCIM_TOKEN'}\nsync_interval='5m'\n";
    let text = std::fs::read_to_string(&config).unwrap();
    std::fs::write(
        &config,
        format!(
            "{text}{}{scim}[writer.serve.admin]\nlisten='{address}'\noperator_token={{env='OP_TOKEN'}}\n",
            carol.table()
        ),
    )
    .unwrap();
    let writer = |config: &Path, args: &[&str]| -> Output {
        super::hosts::worker_command(config)
            .args(args)
            .env(carol.variable, &carol.secret)
            .env("SCIM_TOKEN", SCIM_TOKEN)
            .env("OP_TOKEN", OP_TOKEN)
            .output()
            .unwrap()
    };
    let succeeds = |config: &Path, args: &[&str]| -> Value {
        let output = writer(config, args);
        assert!(output.status.success(), "{args:?}: {}", report(&output));
        // `writer sync` prints a line for each source: the last is kept.
        serde_json::Deserializer::from_slice(&output.stdout)
            .into_iter::<Value>()
            .last()
            .unwrap()
            .unwrap()
    };
    succeeds(&config, &["writer", "namespace", "create"]);
    succeeds(&config, &["writer", "sync", "allowed", "denied", "--full"]);
    succeeds(&config, &["writer", "commit"]);
    succeeds(&config, &["writer", "keys"]);
    let users = async |service: &Service| {
        service
            .request(Method::GET, "/scim/v2/Users", Value::Null, None, 200)
            .await["totalResults"]
            .clone()
    };
    let links = root.join("links.json");
    let refused_account = json!([
        {"source":"incremental","account":"u","person":"kept@example.test"},
        {"source":"incremental","account":"u","person":"gone@example.test"}
    ])
    .to_string();
    let with_links = |path: &Path| {
        edited(
            path,
            &[(scim, &format!("{scim}links_file='{}'\n", links.display()))],
        )
    };
    let first = async |config: &Path, service: &Service| {
        service
            .request(
                Method::POST,
                "/scim/v2/Users",
                user("kept@example.test"),
                None,
                503,
            )
            .await;
        assert_eq!(users(service).await, 0);
        std::fs::write(&links, &refused_account).unwrap();
        service
            .request(
                Method::POST,
                "/scim/v2/Users",
                user("kept@example.test"),
                None,
                201,
            )
            .await;
        assert_eq!(super::directory::published(config).await.links.len(), 2);
    };
    with_links(&config);
    // Let the timer publish links before the first provisioning change.
    // That change must read the file again, even with a snapshot in place.
    use std::time::Duration;
    std::fs::write(
        &links,
        r#"[{"source":"incremental","account":"other","person":"kept@example.test"}]"#,
    )
    .unwrap();
    let service = Service::spawn(&config, &root, &address).await;
    wait_until(
        "the first SCIM links refresh",
        Duration::from_secs(10),
        Duration::from_millis(50),
        || {
            (served(&config).1["directory"] == true)
                .then_some(())
                .ok_or(())
        },
    );
    let snapshot = super::directory::published(&config).await;
    assert!(snapshot.state.is_none());
    assert_eq!(snapshot.links.len(), 1);
    std::fs::remove_file(&links).unwrap();
    first(&config, &service).await;
    // Later changes keep the provisioned links until the next refresh.
    std::fs::remove_file(&links).unwrap();
    service
        .request(
            Method::POST,
            "/scim/v2/Users",
            user("gone@example.test"),
            None,
            201,
        )
        .await;
    assert_eq!(users(&service).await, 2);
    assert_eq!(super::directory::published(&config).await.links.len(), 2);
    drop(service);

    let to = elsewhere(&config, "scim-confirmed", None);
    let empty = elsewhere(&config, "scim-empty", None);
    let stale = elsewhere(&config, "scim-stale", None);
    for destination in [&to, &empty, &stale] {
        let done = succeeds(
            &config,
            &[
                "writer",
                "namespace",
                "copy",
                "--to-config",
                destination.to_str().unwrap(),
            ],
        );
        assert_eq!(done["recovery"]["required"], json!(["directory"]), "{done}");
        succeeds(destination, &["writer", "keys"]);
    }

    // The copy's SCIM API starts empty; the provider provisions again the
    // user it still has, which keeps the gate closed.
    let service = Service::spawn(&to, &root, &address).await;
    first(&to, &service).await;
    assert_eq!(users(&service).await, 1);
    // A group push while the file refresh reads the old snapshot must
    // survive, and the same refresh must finish with the new links.
    use super::boundary::{RequestGate, proxied, proxy_at_boundary};
    let (gate, hook) = RequestGate::new(|request, _, after| {
        after && request.starts_with("GET ") && request.contains("/directory/")
    });
    let (proxy, _guard) = proxy_at_boundary(
        std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap(),
        Default::default(),
        hook,
    );
    let gate = gate;
    std::fs::write(&links, "[]").unwrap();
    let refresh = super::hosts::host_command(&proxied(&to, &proxy))
        .env(carol.variable, &carol.secret)
        .env("SCIM_TOKEN", SCIM_TOKEN)
        .env("OP_TOKEN", OP_TOKEN)
        .args(["writer", "sync", "--directory"])
        .stderr(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    gate.entered();
    service
        .request(
            Method::POST,
            "/scim/v2/Groups",
            json!({"schemas":["urn:ietf:params:scim:schemas:core:2.0:Group"],"displayName":"Team"}),
            None,
            201,
        )
        .await;
    gate.release();
    let result = refresh.wait_with_output().unwrap();
    assert!(result.status.success(), "{}", report(&result));
    let refreshed = super::directory::published(&to).await;
    assert!(refreshed.links.is_empty());
    assert_eq!(refreshed.groups.len(), 1);
    drop(service);
    assert_eq!(served(&to).0["recovering"], true);
    std::fs::remove_file(&links).unwrap();
    refused(&writer(&to, &CONFIRM), "directory_links_invalid");
    std::fs::write(&links, &refused_account).unwrap();
    let confirmed = succeeds(&to, &CONFIRM);
    assert_eq!(super::directory::published(&to).await.links.len(), 2);
    let (head, identity) = served(&to);
    let directory = identity["inputs"]
        .as_array()
        .unwrap()
        .iter()
        .find(|input| input["kind"] == "directory")
        .unwrap()
        .clone();
    assert_eq!(
        confirmed,
        json!({"confirmed":"directory","object":directory["object"],
            "digest":directory["digest"],"recovering":false})
    );
    assert_eq!(head.get("recovering"), None, "{head}");
    assert_eq!(identity.get("recovery"), None, "{identity}");
    assert_eq!(super::directory::published(&to).await.users.len(), 1);
    refused(&writer(&to, &CONFIRM), "recovery_not_pending");

    // No change since the copy: an empty directory is published, and the
    // readers serve the operator's key.
    let before = served(&empty).0["identity"].clone();
    assert_eq!(
        succeeds(&empty, &["writer", "sync", "--directory"])["changed"],
        false
    );
    assert_eq!(served(&empty).0["identity"], before);
    std::fs::remove_file(&links).unwrap();
    refused(&writer(&empty, &CONFIRM), "directory_links_invalid");
    assert_eq!(served(&empty).0["identity"], before);
    std::fs::write(&links, &refused_account).unwrap();
    let confirmed = succeeds(&empty, &CONFIRM);
    assert_eq!(confirmed["recovering"], false, "{confirmed}");
    let (head, identity) = served(&empty);
    assert_eq!(head.get("recovering"), None, "{head}");
    assert_eq!(identity["directory"], true, "{identity}");
    assert!(super::directory::published(&empty).await.users.is_empty());
    assert_eq!(super::directory::published(&empty).await.links.len(), 2);
    refused(&writer(&empty, &ACCEPT), "recovery_not_pending");
    let mut reader = Reader::start_appended(&empty, &root, key_http).await;
    assert_eq!(fetched_by(&reader, &carol, "allowed", "0.txt").await, 1);
    reader.stop().await;

    // A directory pulled from a file made before the copy, under another
    // provider, keeps the entry pending; confirming it as SCIM is refused,
    // and no user of that file is a principal: whether the file names SCIM
    // or the provider it was pulled under.
    let loaded = fyrr_core::config::load(&stale).unwrap();
    let gone = super::directory::user(&loaded.config, "gone@example.test");
    let mut file = super::directory::snapshot(&loaded.config, "scim");
    file.hashing = super::directory::artifact(&stale).await.1.hashing;
    file.built_at = fyrr_core::clock::now() - chrono::TimeDelta::hours(1);
    file.users.push(gone.clone());
    let pulling = stale.with_file_name("scim-stale-pull.toml");
    let snapshot_file = stale.with_file_name("scim-stale-directory.json");
    std::fs::write(
        &pulling,
        std::fs::read_to_string(&stale).unwrap().replace_exactly(
            scim,
            &format!(
                "\n[identity.directory]\nprovider='snapshot'\nsnapshot_file='{}'\n",
                snapshot_file.display()
            ),
            1,
        ),
    )
    .unwrap();
    for provider in ["scim", "snapshot"] {
        file.provider = provider.to_owned();
        std::fs::write(&snapshot_file, write_contract(&file)).unwrap();
        succeeds(&pulling, &["writer", "sync", "--directory"]);
        let identity = served(&stale).1;
        let pulled = identity["inputs"]
            .as_array()
            .unwrap()
            .iter()
            .find(|input| input["kind"] == "directory")
            .unwrap()
            .clone();
        assert_eq!(pulled["id"], provider, "{identity}");
        assert_eq!(served(&stale).0["recovering"], true);
        refused(&writer(&stale, &CONFIRM), "recovery_not_pending");
        let (head, identity) = served(&stale);
        assert_eq!(head["recovering"], true, "{head}");
        assert!(
            identity["principals"]
                .as_array()
                .unwrap()
                .iter()
                .all(|principal| principal["key"] != gone.key.as_str()),
            "{identity}"
        );
    }
    for path in [&to, &empty, &stale] {
        std::fs::remove_dir_all(storage_of(path)).unwrap();
    }
    std::fs::remove_dir_all(storage_of(&config)).unwrap();
    std::fs::remove_dir_all(root).unwrap();
}
