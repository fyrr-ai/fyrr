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
    super::write_service::digests_hold(&backup).await;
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
    let kept = namespace.join("fence/kept.json");
    store.put(&kept, "{}".into()).await.unwrap();
    refused(&copy(&config, &live), "namespace_deleting");
    assert!(store.head(&kept).await.is_ok());
    store.delete(&kept).await.unwrap();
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
