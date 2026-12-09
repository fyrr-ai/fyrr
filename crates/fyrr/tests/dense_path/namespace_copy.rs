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
    // Measured on the native binary; docs/operations.md records the figure.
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
    let (store, namespace) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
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
            let (store, _) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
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
/// principal is served, and an operator's reader scoped to the source, which
/// hashes to a row reader of it, is left out. A commit and a maintenance run in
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
    // An operator who names the source's group literally: its hash is the
    // token of the rows of `a`.
    edited(
        &to,
        &[(
            "stdio_readers = [\"grp:allow\"]",
            "stdio_readers = [\"grp:allow\", \"incremental:grp:group\"]",
        )],
    );
    // Debris of an earlier run under the copy's new prefixes is cleared.
    let loaded = fyrr_core::config::load(&to).unwrap();
    let (store, namespace) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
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

/// A source the copy's configuration leaves out is required, and the readers
/// of its rows admit no one while the gate is closed, though they are the
/// literal tokens of a source that was fixed: once the copy's configuration
/// takes away its grant, a reader that holds the token reads none of them. A
/// copy of that copy still requires the source.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn a_source_left_out_of_the_copy_is_withheld_on_local_storage() {
    let (config, root) = setup_on(Backend::Local);
    success(&config, &["writer", "namespace", "create"]);
    sync(&config);
    success(&config, &["writer", "commit"]);
    let to = elsewhere(&config, "withheld", None);
    let text = std::fs::read_to_string(&to).unwrap();
    let denied = text.find("[[sources]]\nid = \"denied\"").unwrap();
    std::fs::write(
        &to,
        text[..denied].replace_exactly(
            "stdio_readers = [\"grp:allow\"]",
            "stdio_readers = [\"grp:allow\", \"grp:deny\"]",
            1,
        ),
    )
    .unwrap();
    let done = copied(&config, &to);
    let required = done["recovery"]["required"].as_array().unwrap().clone();
    for entry in ["denied:permissions", "denied:reconcile"] {
        assert!(required.contains(&json!(entry)), "{done}");
    }
    assert!(
        !required
            .iter()
            .any(|e| e.as_str().unwrap().starts_with("allowed:")),
        "a fixed source requires nothing: {done}"
    );
    // The copy holds the source's policy: the stdio subject reads the
    // left-out source by its grant, so it holds the token `grp:deny`.
    assert_eq!(fetch(&to, "denied", "0.txt").as_array().unwrap().len(), 1);
    // The copy's first commit takes that grant away; the rows' reader
    // `grp:deny` then admits no one.
    success(&to, &["writer", "commit"]);
    assert_eq!(fetch(&to, "denied", "0.txt"), json!([]));
    assert_eq!(fetch(&to, "allowed", "0.txt").as_array().unwrap().len(), 1);

    // A copy of the copy keeps waiting for the source.
    let again = elsewhere(&to, "again", None);
    let done = copied(&to, &again);
    let required = done["recovery"]["required"].as_array().unwrap();
    assert!(required.contains(&json!("denied:permissions")), "{done}");
    let (_, identity) = served(&again);
    assert!(
        identity["recovery"]["drop"]
            .as_array()
            .unwrap()
            .contains(&json!("denied"))
    );
    success(&again, &["writer", "commit"]);
    assert_eq!(fetch(&again, "denied", "0.txt"), json!([]));
    for path in [&to, &again] {
        std::fs::remove_dir_all(storage_of(path)).ok();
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
/// providers: the recovery gate it reports, or null when there is none.
fn recovery(config: &Path) -> Value {
    let output = super::hosts::worker_command(config)
        .args(["writer", "status"])
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", report(&output));
    serde_json::from_slice::<Value>(&output.stdout).unwrap()["recovery"].clone()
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
            json!({"query":"fixture query","sources":["usr","t"],"limit":20}),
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
/// literals `usr:usr:alice` and `grp:staff`; the copy synchronizes `t` and a
/// source `usr`. While the gate is closed, no key reads either source. Once
/// `t` has read its permissions, at the same revision, and its listing, its
/// rows admit the key that names `grp:staff`, but not the key that names
/// `usr:usr:alice`, which is scoped to `usr`, still pending: that key is left
/// no token and reads nothing, with no error. Once `usr` has read both, the
/// keys read as on main, and `usr`'s rows as its fresh permissions grant them:
/// a reader removed upstream after the rights were copied reads nothing of
/// that document, by search or by fetch, and the reader it was granted to
/// reads it.
#[tokio::test]
#[ignore = "real HTTP executable and local storage; scripts/ci"]
async fn a_withheld_source_and_its_scoped_readers_wait_for_its_reads_over_http_on_local_storage() {
    use super::api_key::{Key, key_http};
    use super::http_reader::Reader;
    let (config, root) = setup_sized(Backend::Local, 8);
    let alice = Key::new(
        "rc-alice-q7x",
        "FYRR_TEST_RECOVERY_ALICE",
        41,
        "usr:usr:alice",
    );
    let bob = Key::new("rc-bob-q7x", "FYRR_TEST_RECOVERY_BOB", 42, "usr:usr:bob");
    let carol = Key::new("rc-carol-q7x", "FYRR_TEST_RECOVERY_CAROL", 43, "grp:staff");
    let keys = [&alice, &bob, &carol];
    let t_input = root.join("t.json");
    let source = |id: &str, permissions: &str, fixture: &Path| {
        format!(
            "\n[[sources]]\nid='{id}'\ntype='incremental-test'\n{permissions}\n[sources.scope]\nfixture='{}'\n",
            fixture.display()
        )
    };
    let fixed = "permissions='fixed'\nreaders=['usr:usr:alice', 'grp:staff']";
    let sync = "permissions='sync'\n[sources.intervals]\npermissions='5m'";
    let text = std::fs::read_to_string(&config).unwrap();
    std::fs::write(
        &config,
        format!(
            "{text}{}{}{}{}{}",
            source("usr", sync, &root.join("input.json")),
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
    let readers = json!(["usr:usr:alice", "grp:staff"]);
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
            "usr",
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
    assert_eq!(fetched_by(&reader, &alice, "usr", "b").await, 1);
    assert_eq!(fetched_by(&reader, &carol, "t", "x").await, 1);
    assert_eq!(fetched_by(&reader, &bob, "usr", "b").await, 0);
    assert!(found_by(&reader, &alice).await.contains("usr/a"));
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
        "usr:permissions",
        "usr:reconcile",
        "t:permissions",
        "t:reconcile",
    ] {
        assert!(required.contains(&json!(entry)), "{done}");
    }
    keyed(&to, &keys, &["writer", "keys"]);
    // The copy's first commit takes the grant of `t` as a fixed source away.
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
    // What each key reads of `t/x`, `usr/a` and `usr/b` by fetch, and finds
    // by search.
    let reads = async |to: &Path, key: &Key| {
        let mut reader = Reader::start_appended(to, &root, key_http).await;
        let fetched = [
            fetched_by(&reader, key, "t", "x").await,
            fetched_by(&reader, key, "usr", "a").await,
            fetched_by(&reader, key, "usr", "b").await,
        ];
        let found = found_by(&reader, key).await;
        reader.stop().await;
        (fetched, found)
    };
    let none = ([0, 0, 0], BTreeSet::new());
    for key in keys {
        assert_eq!(reads(&to, key).await, none, "{}", key.name);
    }
    let pending = |to: &Path| -> Value {
        let output = keyed(to, &keys, &["writer", "status"]);
        serde_json::from_slice::<Value>(&output.stdout).unwrap()["recovery"]["pending"].clone()
    };
    // `t` reads both: its rows admit `grp:staff`, and `usr:usr:alice` stays
    // scoped to `usr`, which the gate still waits for.
    keyed(
        &to,
        &keys,
        &[
            "writer",
            "sync",
            "t",
            "--kind",
            "permissions",
            "--kind",
            "reconcile",
        ],
    );
    keyed(&to, &keys, &["writer", "commit"]);
    assert_eq!(served(&to).0["recovering"], true);
    assert_eq!(
        pending(&to),
        json!([{"entry":"usr:permissions","reason":"awaiting_read"},
            {"entry":"usr:reconcile","reason":"awaiting_read"}])
    );
    let staff = ([1, 0, 0], BTreeSet::from(["t/x".to_owned()]));
    let withheld = async |to: &Path| {
        assert_eq!(reads(to, &carol).await, staff);
        assert_eq!(reads(to, &alice).await, none);
        assert_eq!(reads(to, &bob).await, none);
    };
    withheld(&to).await;
    // One of `usr`'s reads clears; the other still withholds it.
    keyed(
        &to,
        &keys,
        &["writer", "sync", "usr", "--kind", "permissions"],
    );
    keyed(&to, &keys, &["writer", "commit"]);
    assert_eq!(served(&to).0["recovering"], true);
    withheld(&to).await;
    keyed(
        &to,
        &keys,
        &["writer", "sync", "usr", "--kind", "reconcile"],
    );
    keyed(&to, &keys, &["writer", "commit"]);
    assert_eq!(served(&to).0.get("recovering"), None);

    assert_eq!(
        reads(&to, &alice).await,
        (
            [1, 1, 0],
            BTreeSet::from(["t/x".to_owned(), "usr/a".to_owned()])
        )
    );
    assert_eq!(
        reads(&to, &bob).await,
        ([0, 0, 1], BTreeSet::from(["usr/b".to_owned()]))
    );
    assert_eq!(reads(&to, &carol).await, staff);
    std::fs::remove_dir_all(storage_of(&to)).unwrap();
    std::fs::remove_dir_all(storage_of(&config)).unwrap();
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
