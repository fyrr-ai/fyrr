//! The single-host flow on a `file://` storage root, with no S3 and no Docker:
//! namespace creation, sync, commit, reader check, CLI and MCP retrieval with
//! permission filtering, maintenance and verification.
use super::*;
use fyrr_core::config::StorageBackend;
use std::io::Read;
use std::os::unix::fs::PermissionsExt;

fn mode(path: &Path) -> u32 {
    std::fs::symlink_metadata(path)
        .unwrap()
        .permissions()
        .mode()
        & 0o777
}

/// What fyrr writes to a terminal of 24 rows and 80 columns, on which each of
/// the `keys` is typed once the text before it has appeared.
fn on_terminal(config: &Path, args: &[&str], keys: &[(&str, &str)]) -> String {
    let fyrr = crate::common::binary();
    let mut terminal = Command::new("timeout")
        .args([
            "60",
            "script",
            "-qec",
            "exec \"$FYRR\" --config \"$FYRR_CONFIG\" $ARGS",
            "/dev/null",
        ])
        .env("FYRR", fyrr)
        .env("FYRR_CONFIG", config)
        .env("ARGS", args.join(" "))
        .env("RUST_LOG", "debug")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = terminal.stdin.take().unwrap();
    let mut stdout = terminal.stdout.take().unwrap();
    let (mut written, mut seen, mut chunk) = (Vec::new(), 0, [0; 4096]);
    let mut keys = keys.iter();
    let mut next = keys.next();
    while let Ok(read @ 1..) = stdout.read(&mut chunk) {
        written.extend_from_slice(&chunk[..read]);
        if let Some((after, typed)) = next
            && String::from_utf8_lossy(&written[seen..]).contains(after)
        {
            seen = written.len();
            stdin.write_all(typed.as_bytes()).unwrap();
            next = keys.next();
        }
    }
    let status = terminal.wait().unwrap();
    let written = String::from_utf8(written).unwrap();
    assert!(status.success(), "{status} {written:?}");
    assert!(!written.contains("authorization_cache"), "{written:?}");
    assert!(!written.contains("telemetry "), "{written:?}");
    written
}

#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn local_storage_publishes_and_serves_with_permission_filtering() {
    let (config, root) = setup_on(Backend::Local);
    // Extraction keeps a valid text document searchable despite embedded controls.
    std::fs::write(
        root.join("sources/0.txt"),
        "fixture document 0\0normalized\u{1}tail",
    )
    .unwrap();
    let vector = root.embedding.vector("fixture document 0");
    root.embedding
        .insert_both("fixture document 0 normalized tail", vector);
    // Exercise URI decoding all the way through control storage, Lance and
    // mirror cache keys, also of characters that an object path would encode:
    // a space, `%`, `#`, `~`, and an accent composed and decomposed.
    let text = std::fs::read_to_string(&config).unwrap();
    let text = text
        .lines()
        .map(|line| {
            if let Some(uri) = line.strip_prefix("uri = \"file://") {
                let uri = uri.trim_end_matches('"');
                format!("uri = \"file://{uri}%20%25%23~%C3%A9e%CC%81storage\"")
            } else {
                line.to_owned()
            }
        })
        .collect::<Vec<_>>()
        .join("\n");
    std::fs::write(&config, text).unwrap();
    let loaded = fyrr_core::config::load(&config).unwrap();
    let Some(StorageBackend::Local { root: storage }) = loaded.config.storage.backend() else {
        panic!("the fixture names local storage");
    };
    assert!(!storage.exists());
    let check = run(&config, &["config", "check"]);
    assert!(check.status.success(), "{}", report(&check));

    success(&config, &["writer", "namespace", "create"]);
    assert_eq!(mode(&storage), 0o700, "fyrr creates the root private");
    let sync = run(&config, &["writer", "sync"]);
    assert!(sync.status.success(), "{}", report(&sync));
    assert_eq!(String::from_utf8_lossy(&sync.stdout).lines().count(), 2);
    success(&config, &["writer", "commit"]);

    // The control objects and the Lance dataset share the root.
    let (head, manifest) = super::hosts::publication(&config).await;
    head.validate().unwrap();
    manifest.validate().unwrap();
    let namespace = storage.join("namespaces/dense-fixture");
    assert!(namespace.join("head.json").is_file());
    let versions = namespace.join("dataset.lance/_versions");
    assert!(
        std::fs::read_dir(&versions).unwrap().count() >= 1,
        "Lance committed its versions locally"
    );
    assert_eq!(
        super::hosts::pinned_count(&config).await,
        1536,
        "both sources' rows are published"
    );
    assert!(!storage.join(".fyrr-storage.lock").exists());

    success(&config, &["reader", "check"]);
    let arguments = ["reader", "search", "fixture query", "--limit", "20"];
    let result = run_with(&config, &arguments, &[("RUST_LOG", "")]);
    assert!(result.status.success(), "{}", report(&result));
    assert!(!String::from_utf8_lossy(&result.stderr).contains("authorization_cache"));
    let search: Value = serde_json::from_slice(&result.stdout).unwrap();
    let hits = search["hits"].as_array().unwrap();
    assert!(!hits.is_empty());
    assert!(
        hits.iter().all(|hit| hit["source_id"] == "allowed"),
        "grp:allow never sees the denied source: {search}"
    );
    assert!(
        search["metadata"]["degraded"]
            .as_array()
            .unwrap()
            .is_empty()
    );

    // Typed on a terminal, the query finds the same documents as they change.
    let (open, found) = ("Type to search", "found in ");
    let keys = [(open, "fixture quality"), (found, "\x17query\r")];
    let typed = on_terminal(&config, &["search"], &keys);
    assert!(typed.contains(" fixture query\x1b7"), "{typed:?}");
    let (screen, printed) = typed.rsplit_once("\x1b[?1049l").unwrap();
    assert!(screen.contains("found in "), "{screen:?}");
    let ids = hits.iter().map(|hit| hit["root_id"].as_str().unwrap());
    for (index, id) in ids.take(10).enumerate() {
        assert!(
            printed.contains(&format!("{}. {id} (allowed)\r\n", index + 1)),
            "{printed:?}"
        );
    }
    assert!(!typed.contains("denied"), "{typed:?}");
    let left = on_terminal(&config, &["s"], &[(open, "\x1b")]);
    assert!(left.ends_with("\x1b[?1049l"), "{left:?}");

    // The same subject when the file also serves HTTP, and none without one.
    let http = root.join("http.toml");
    let text = std::fs::read_to_string(&config).unwrap()
        + "\n[reader.http]\nlisten='127.0.0.1:0'\npublic_url='http://127.0.0.1:1/mcp'\n";
    std::fs::write(&http, &text).unwrap();
    let debug = run_with(&http, &arguments, &[("RUST_LOG", "debug")]);
    assert!(debug.status.success(), "{}", report(&debug));
    assert!(String::from_utf8_lossy(&debug.stderr).contains("authorization_cache subjects="));
    let found: Value = serde_json::from_slice(&debug.stdout).unwrap();
    assert_eq!(found["hits"], search["hits"]);
    let nobody = text
        .lines()
        .filter(|line| !line.starts_with("stdio_"))
        .collect::<Vec<_>>()
        .join("\n");
    assert_ne!(nobody, text);
    std::fs::write(&http, nobody).unwrap();
    let refused = run(&http, &arguments);
    assert!(report(&refused).contains("authorization_unavailable"));
    assert!(!refused.status.success());

    let max = 4096;
    assert!(serde_json::to_vec(&search).unwrap().len() > max);
    std::fs::write(
        &http,
        text.replace(
            "[reader]\n",
            &format!("[reader]\nmax_response_bytes={max}\n"),
        ),
    )
    .unwrap();
    let limited = run(&http, &arguments);
    assert!(limited.status.success(), "{}", report(&limited));
    assert!(limited.stdout.strip_suffix(b"\n").unwrap().len() <= max);
    let limited: Value = serde_json::from_slice(&limited.stdout).unwrap();
    assert!(!limited["hits"].as_array().unwrap().is_empty());
    assert!(limited["truncated"].is_object());

    let mut client = super::mcp::Mcp::open(&config);
    let found = client.call("search", json!({"query": "fixture query", "limit": 20}));
    assert_eq!(found["isError"], false, "{found}");
    assert_eq!(found["structuredContent"]["hits"], search["hits"]);
    let allowed = client.call("fetch", json!({"source_id": "allowed", "root_id": "0.txt"}));
    let documents = allowed["structuredContent"]["documents"]
        .as_array()
        .unwrap_or_else(|| panic!("fetch returned no documents: {allowed}"));
    assert_eq!(documents.len(), 1, "{allowed}");
    assert!(
        allowed
            .to_string()
            .contains("fixture document 0 normalized tail")
    );
    let denied = client.call("fetch", json!({"source_id": "denied", "root_id": "0.txt"}));
    assert_eq!(denied["isError"], false, "{denied}");
    assert_eq!(
        denied["structuredContent"]["documents"],
        json!([]),
        "a denied document looks like an unknown one"
    );
    drop(client);

    // A commit with nothing pending, maintenance and verification converge.
    success(&config, &["writer", "commit"]);
    let maintain = run(&config, &["writer", "maintain"]);
    assert!(maintain.status.success(), "{}", report(&maintain));
    assert_eq!(success(&config, &["writer", "verify"])["verified"], true);
    success(&config, &["reader", "check"]);

    // A file URI takes no S3 key; `config check` names the key, not its value.
    let s3_key = root.join("s3-key.toml");
    std::fs::write(
        &s3_key,
        std::fs::read_to_string(&config).unwrap().replace_exactly(
            "[embedding]",
            "region = \"eu-central-1\"\n[embedding]",
            1,
        ),
    )
    .unwrap();
    let refused = run(&s3_key, &["config", "check"]);
    assert_eq!(refused.status.code(), Some(78));
    let report = format!(
        "{}{}",
        String::from_utf8_lossy(&refused.stdout),
        String::from_utf8_lossy(&refused.stderr)
    );
    assert!(report.contains("storage.region"), "{report}");
    assert!(!report.contains("eu-central-1"), "{report}");
}

#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn local_storage_reaps_abandoned_uploads_but_protects_live_staging() {
    use std::time::Duration;
    let (config, root) = setup_on(Backend::Local);
    let text = std::fs::read_to_string(&config).unwrap();
    // Keep this lifecycle proof small while writing real Lance document data.
    std::fs::write(
        &config,
        text.replace_exactly(
            "[sources.scope]",
            "[sources.scope]\ninclude = [\"0.txt\"]",
            2,
        ),
    )
    .unwrap();
    success(&config, &["writer", "namespace", "create"]);
    {
        let output = run(&config, &["writer", "sync"]);
        assert!(output.status.success(), "{}", report(&output));
    }
    success(&config, &["writer", "commit"]);
    let loaded = fyrr_core::config::load(&config).unwrap();
    let Some(StorageBackend::Local { root: storage }) = loaded.config.storage.backend() else {
        panic!("local fixture");
    };
    let data = storage.join("namespaces/dense-fixture/dataset.lance/data");
    let original = std::fs::read_dir(&data)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| {
            path.extension()
                .is_some_and(|extension| extension == "lance")
        })
        .unwrap();
    let abandoned = data.join("killed-upload.lance#123");
    let young = data.join("live-upload.lance#456");
    let ordinary = data.join("keep#not-digits");
    // Older than the seven days after which Lance's cleanup names it, too.
    let ancient = data.join("ancient-upload.lance#789");
    for path in [&abandoned, &young, &ordinary, &ancient] {
        std::fs::copy(&original, path).unwrap();
    }
    let aged = |path: &Path, seconds: u64| {
        let modified =
            std::time::SystemTime::from(fyrr_core::clock::now()) - Duration::from_secs(seconds);
        std::fs::File::options()
            .write(true)
            .open(path)
            .unwrap()
            .set_times(std::fs::FileTimes::new().set_modified(modified))
            .unwrap();
    };
    let age = |path: &Path| aged(path, 1200);
    const DAY: u64 = 24 * 3600;
    age(&abandoned);
    age(&ordinary);
    aged(&ancient, 8 * DAY);
    // This is precisely the hidden namespace: the native object listing omits it.
    use futures::TryStreamExt;
    let (store, namespace) = fyrr_storage::namespace_store(&loaded.config).unwrap();
    let listed: Vec<_> = store
        .list(Some(&namespace.join("dataset.lance/data")))
        .try_collect()
        .await
        .unwrap();
    assert!(
        !listed
            .iter()
            .any(|meta| meta.location.to_string().contains("killed-upload"))
    );

    // A long-running worker's cursor lease protects even an old staging file.
    let worker = fyrr_writer::sync_lease::CursorLease::acquire(
        &loaded.config,
        "allowed",
        fyrr_core::connector::SyncKind::Content,
    )
    .await
    .unwrap();
    success(&config, &["writer", "maintain"]);
    let held = success(&config, &["writer", "maintain"]);
    assert_eq!(held["deleted_files"], 0, "{held}");
    assert!(abandoned.exists(), "a live upload must not be reaped");
    assert!(ancient.exists(), "nor one of more than seven days");
    worker.release().await.unwrap();
    let cleaned = success(&config, &["writer", "maintain"]);
    assert!(
        !abandoned.exists() && !ancient.exists(),
        "maintenance removes unlisted document data"
    );
    assert!(cleaned["deleted_files"].as_u64().unwrap() >= 1);
    assert!(young.exists(), "recent uploads remain protected");
    assert!(ordinary.exists(), "only multipart staging names are reaped");

    // A data file that no version holds goes when it is older than seven days,
    // but never the one that a prepared envelope waits with, however old it is.
    let lances = || -> std::collections::BTreeSet<PathBuf> {
        std::fs::read_dir(&data)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| path.extension().is_some_and(|e| e == "lance"))
            .collect()
    };
    let before = lances();
    std::fs::write(root.join("sources/0.txt"), "fixture document 1").unwrap();
    success(&config, &["writer", "sync", "allowed"]);
    let prepared: Vec<_> = lances().difference(&before).cloned().collect();
    assert_eq!(prepared.len(), 1, "{prepared:?}");
    let orphan = |name: &str, days: u64| {
        let path = data.join(format!("{name}.lance"));
        std::fs::copy(&original, &path).unwrap();
        aged(&path, days * DAY);
        path
    };
    let (gone, kept) = (orphan("orphan-eight", 8), orphan("orphan-six", 6));
    aged(&prepared[0], 8 * DAY);
    success(&config, &["writer", "maintain"]);
    assert!(!gone.exists() && kept.exists());
    assert!(prepared[0].exists(), "a prepared envelope's fragment");
    success(&config, &["writer", "commit"]);
    let found = success(&config, &["reader", "search", "fixture query"]);
    assert!(
        found.to_string().contains("fixture document 1"),
        "the prepared change is published: {found}"
    );
    assert_eq!(success(&config, &["writer", "verify"])["verified"], true);

    std::fs::copy(&original, &abandoned).unwrap();
    age(&abandoned);
    let plan = success(&config, &["writer", "source", "purge", "allowed"]);
    assert_eq!(plan["namespace_staging_files"], 1);
    assert!(abandoned.exists(), "the purge plan is read-only");
    let purged = success(
        &config,
        &["writer", "source", "purge", "allowed", "--confirm"],
    );
    assert_eq!(purged["deleted_staging_files"], 1);
    assert!(
        !abandoned.exists(),
        "purge removes the abandoned upload's text"
    );
    assert!(young.exists(), "purge also protects recent uploads");
    age(&young);
    success(&config, &["writer", "maintain"]);
    assert!(
        !young.exists(),
        "later maintenance converges after the safety window"
    );
}

#[tokio::test]
#[ignore = "real executable and long local publication history; scripts/ci"]
async fn lifetime_history_keeps_maintenance_and_receipts_available() {
    use super::hosts::{command, publication, worker_sync};
    use super::incremental_source::{envelopes, input, publish, publish_initial, roots, rows};
    use fyrr_core::connector::SyncKind;
    use object_store::ObjectStoreExt;

    let fixture_dir = std::env::var_os("FYRR_TEST_HISTORY_TMPDIR")
        .map(PathBuf::from)
        .unwrap_or_else(crate::common::target_tmp);
    let setup = setup_at_on(
        fixture_dir.join(format!(
            "fyrr-history-{}-{}",
            std::process::id(),
            fyrr_core::clock::now().timestamp_micros()
        )),
        Backend::Local,
        1,
    );
    let (worker, commit, root) =
        super::incremental_source::fixture_host_at(1, true, "dense-fixture", setup);
    publish_initial(&worker, &commit, &root);
    let (mut head, template) = publication(&commit).await;
    let oldest = template.envelope_ids.first().unwrap().clone();
    let loaded = fyrr_core::config::load(&commit).unwrap();
    let (store, namespace) = fyrr_storage::namespace_store(&loaded.config).unwrap();
    let Some(StorageBackend::Local { root: storage }) = loaded.config.storage.backend() else {
        panic!("local history fixture");
    };
    let member = envelopes(&worker)
        .await
        .into_iter()
        .find(|(_, e)| {
            e.source_id == "incremental"
                && e.kind == SyncKind::Members
                && matches!(&e.payload, fyrr_core::envelope::EnvelopePayload::Members(p) if p.last)
        })
        .unwrap()
        .1;
    let mut cleaned_replay = None;
    let mut latest_applied = None;
    let mut previous = template.publication_id.clone();
    // Valid immutable history, without thousands of unnecessary native writes.
    // Keep 33,000 real envelope objects, to cross the 32,768 active-object boundary.
    const PUBLICATIONS: u64 = 4;
    const RECEIPTS_PER_PUBLICATION: u64 = 8_250;
    let mut seed = Vec::with_capacity(33_000 + PUBLICATIONS as usize);
    for offset in 1..=PUBLICATIONS {
        let mut manifest = template.clone();
        manifest.sequence += offset;
        manifest.publication_id = format!("pub-{:032x}", 1_000_000 + offset);
        manifest.previous_publication_id = Some(previous);
        manifest.envelope_ids.clear();
        for id in 0..RECEIPTS_PER_PUBLICATION {
            let mut envelope = member.clone();
            envelope.sequence = 1_000_000 + offset * RECEIPTS_PER_PUBLICATION + id;
            envelope.envelope_id = fyrr_core::envelope::leased_envelope_id(
                &envelope.namespace,
                &envelope.source_id,
                envelope.kind,
                envelope.sequence,
                envelope.rejection_generation,
                envelope.cursor.start.as_deref(),
                envelope.lease_generation,
            );
            envelope.created_at = fyrr_core::clock::now() - chrono::Duration::days(4);
            envelope.validate().unwrap();
            let path = namespace
                .clone()
                .join("envelopes")
                .join(format!("{}.json", envelope.envelope_id));
            seed.push((path.clone(), write_contract(&envelope)));
            if cleaned_replay.is_none() {
                cleaned_replay = Some((
                    path.clone(),
                    envelope.clone(),
                    manifest.publication_id.clone(),
                ));
            }
            latest_applied = Some(path);
            manifest
                .chains
                .entry(envelope.source_id)
                .or_default()
                .insert(
                    envelope.kind,
                    fyrr_core::connector::LastEnvelope {
                        sequence: envelope.sequence,
                        id: envelope.envelope_id.clone(),
                    },
                );
            manifest.envelope_ids.push(envelope.envelope_id);
        }
        manifest.validate().unwrap();
        seed.push((
            object_store::path::Path::from(format!(
                "{namespace}/publications/{}.json",
                manifest.publication_id
            )),
            write_contract(&manifest),
        ));
        previous = manifest.publication_id;
        let pointer = head.content.as_mut().unwrap();
        pointer.publication_id = previous.clone();
        pointer.manifest = format!("publications/{previous}.json");
        pointer.sequence = manifest.sequence;
    }
    assert_eq!(seed.len(), 33_000 + PUBLICATIONS as usize);
    fyrr_storage::test_store::seed_local_fixture(&loaded.config, seed).unwrap();
    store
        .put(&namespace.join("head.json"), write_contract(&head).into())
        .await
        .unwrap();
    input(
        &root,
        json!({"epoch":2,"permissions":[[{"id":"a","revision":"p2","readers":[]}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions", "--full"]);
    for attempt in 0..2 {
        let result = command(&commit, &["writer", "maintain"]);
        if attempt == 0 {
            assert!(result["deleted_envelopes"].as_u64().unwrap() >= 32_999);
        }
    }
    store.head(&latest_applied.unwrap()).await.unwrap();
    let (replay_path, replay, replay_publication) = cleaned_replay.unwrap();
    assert!(matches!(
        store.head(&replay_path).await,
        Err(object_store::Error::NotFound { .. })
    ));
    assert_eq!(
        roots(&rows(&worker).await),
        ["b"],
        "startup cleanup preserves the queued revoke and maintenance applies it"
    );
    let receipt = command(&commit, &["writer", "commit", "--receipt", &oldest]);
    assert_eq!(receipt["publication_id"], template.publication_id);
    let before_replay = publication(&commit).await.0.content.unwrap().sequence;
    store
        .put(&replay_path, write_contract(&replay).into())
        .await
        .unwrap();
    publish(&commit);
    assert_eq!(
        publication(&commit).await.0.content.unwrap().sequence,
        before_replay,
        "a cleaned envelope reappearing in the log is still already published"
    );
    assert_eq!(
        command(
            &commit,
            &["writer", "commit", "--receipt", &replay.envelope_id]
        )["publication_id"],
        replay_publication
    );

    std::fs::remove_dir_all(storage).unwrap();
    std::fs::remove_dir_all(root).unwrap();
}

/// A 0.2 identity has no key check. Even an otherwise idle commit adds it.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn a_commit_binds_the_hashing_key_of_a_legacy_identity() {
    let (worker, commit, root) = incremental_source::fixture_host_at(
        4,
        false,
        "dense-fixture",
        setup_sized(Backend::Local, 4),
    );
    incremental_source::publish_initial(&worker, &commit, &root);
    let config = fyrr_core::config::load(&commit).unwrap().config;
    let (store, namespace) = fyrr_storage::namespace_store(&config).unwrap();
    let (mut head, mut legacy) = directory::artifact(&commit).await;
    legacy.schema_version = fyrr_core::SchemaVersion::new(3, 0);
    legacy.hashing_key_mac = None;
    head.hashing_key_mac = None;
    head.writes = None;
    head.schema_version = fyrr_core::SchemaVersion::new(4, 2);
    let bytes = write_contract(&legacy);
    head.identity.object = "identity/legacy.json".into();
    head.identity.digest = digest(&bytes);
    store
        .put(
            &fyrr_storage::object_path(&namespace, &head.identity.object),
            bytes.into(),
        )
        .await
        .unwrap();
    write_head(store.as_ref(), &namespace, &head).await;

    let visible = |updated: bool| {
        let mut reader = mcp::Mcp::open(&worker);
        for (source, id) in [("incremental", "a"), ("allowed", "0.txt")] {
            let result = reader.call("fetch", json!({"source_id":source, "root_id":id}));
            let expected = if updated && source == "incremental" {
                "fixture document 2"
            } else {
                "fixture document 0"
            };
            assert_eq!(
                result["structuredContent"]["documents"][0]["records"][0]["text"], expected,
                "{result}"
            );
        }
    };
    visible(false);
    success(&commit, &["writer", "commit"]);
    let (published, upgraded) = directory::artifact(&commit).await;
    assert_eq!(upgraded.schema_version, fyrr_core::SchemaVersion::new(3, 1));
    let mac = principal_hash(&config, "identity-hashing-key", "v1");
    assert_eq!(
        upgraded.hashing_key_mac.as_deref(),
        Some(mac.replacen("identity-hashing-key:", "mac:", 1).as_str())
    );
    let mut sentinels = crate::common::Sentinels::new();
    sentinels.plant(&std::env::var("FYRR_TEST_SECRET").unwrap(), "original-key");
    let other = sentinels.mark("changed-key");
    assert!(
        sentinels
            .found_in(&String::from_utf8(write_contract(&upgraded)).unwrap())
            .is_empty()
    );
    assert_eq!(published.content, head.content);
    incremental_source::input(
        &root,
        json!({"epoch":2,
            "content":[[{"id":"a","revision":"r2","texts":["fixture document 2"],"readers":["grp:group"]}]],
            "permissions":[[{"id":"a","revision":"p2","readers":["grp:group"]}]]
        }),
    );
    let args = ["incremental", "--kind", "content", "--kind", "permissions"];
    let before = incremental_source::envelopes(&worker).await.len();
    // Keep the embedding provider credential intact when only the hashing key changes.
    let wrong = root.join("wrong.toml");
    let text = std::fs::read_to_string(&worker).unwrap().replace_exactly(
        "hashing_key = { env = \"FYRR_TEST_SECRET\" }",
        "hashing_key = { env = \"FYRR_TEST_OTHER_KEY\" }",
        1,
    );
    std::fs::write(&wrong, text).unwrap();
    let refused = hosts::worker_command(&wrong)
        .args(["writer", "sync"])
        .args(args)
        .env("FYRR_TEST_OTHER_KEY", &other)
        .output()
        .unwrap();
    assert!(
        !refused.status.success() && report(&refused).contains("hashing_key_mismatch"),
        "{}",
        report(&refused)
    );
    assert_eq!(incremental_source::envelopes(&worker).await.len(), before);
    for action in ["commit", "serve"] {
        let mut command = hosts::worker_command(&commit);
        command
            .args(["writer", action])
            .env("FYRR_TEST_SECRET", &other);
        let output =
            hosts::CommitProcess::from_command(command, Default::default()).finish_bounded();
        let message = report(&output);
        assert!(!output.status.success(), "{message}");
        assert!(message.contains("hashing_key_mismatch"), "{message}");
        assert!(message.contains("identity.hashing_key"), "{message}");
        assert!(sentinels.found_in(&message).is_empty());
        assert_eq!(hosts::publication(&commit).await.0, published);
    }
    visible(false);
    success(&commit, &["writer", "commit"]);
    visible(false);
    hosts::worker_sync(&worker, &args);
    success(&commit, &["writer", "commit"]);
    visible(true);
    std::fs::remove_dir_all(namespaces::storage_of(&commit)).unwrap();
    std::fs::remove_dir_all(root).unwrap();
}
