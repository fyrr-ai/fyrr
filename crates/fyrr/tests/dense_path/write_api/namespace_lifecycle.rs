//! The namespaces the write API creates, serves, freezes and deletes.
use super::*;

/// A frozen namespace refuses writes and stays readable. A request that was
/// accepted before the switch and not published is refused as one that comes
/// after it, and nothing of it is written.
#[tokio::test]
#[ignore = "real writer and reader executables on local storage; scripts/ci"]
async fn identity_write_api_freezes_a_namespace_and_refuses_what_it_had_not_published_on_storage() {
    let _spill = crate::common::park("api-memory");
    let (config, root, writer) = started("open = true").await;
    embed(&root, &["blue shirt", "red hat", "green coat"]);
    let namespace = "dense-fixture";
    assert_eq!(
        writer
            .post(
                WRITE_KEY,
                namespace,
                &json!({"upserts": [{"id": "d1", "text": "blue shirt"}]})
            )
            .await,
        (200, json!({"upserted": 1, "deleted": 0}))
    );
    // Only a key with the `admin` role switches it, and only for a namespace it names.
    let forbidden = (403, json!({"error": "forbidden"}));
    let not_found = (404, json!({"error": "not_found"}));
    assert_eq!(writer.freeze(WRITE_KEY, namespace, true).await, forbidden);
    assert_eq!(writer.freeze(READ_KEY, namespace, true).await, forbidden);
    assert_eq!(
        writer.freeze(ADMIN_KEY, "Not_a_name", true).await,
        not_found
    );
    assert_eq!(
        writer.freeze(ADMIN_KEY, "no-such-one", true).await,
        not_found
    );

    // The committer finds the lease taken and publishes nothing until it is
    // released: the request below is accepted, and the switch is published under
    // the lease before the request is.
    let loaded = fyrr_core::config::load(&config).unwrap();
    let lease = held_lease(&config).await;
    let before = objects(&config, "dataset.lance/data");
    let switch = async {
        staged(&config, before.len(), 1).await;
        assert!(
            fyrr_writer::commit::set_read_only_held(&loaded.config, &lease, true)
                .await
                .unwrap()
        );
        lease.release().await.unwrap();
    };
    let refused = (409, json!({"error": "namespace_read_only"}));
    let request = json!({"upserts": [{"id": "d2", "text": "red hat"}]});
    let (accepted, ()) = tokio::join!(writer.post(WRITE_KEY, namespace, &request), switch);
    assert_eq!(accepted, refused);
    assert_eq!(stored(&config, "root_id = 'd2'").await.num_rows(), 0);
    removed(&config, &before).await;

    // From now on the namespace is frozen: a write, with or without settings,
    // is refused with one error, and nothing is written for it.
    for request in [
        json!({"upserts": [{"id": "d3", "text": "green coat"}]}),
        json!({"deletes": ["d1"]}),
        json!({"patches": [{"id": "d1", "price": 1}]}),
        json!({"settings": {}}),
        json!({"settings": {"attributes": {"price": "float"}}}),
    ] {
        assert_eq!(writer.post(WRITE_KEY, namespace, &request).await, refused);
    }
    assert_eq!(stored(&config, "root_id = 'd3'").await.num_rows(), 0);
    assert_eq!(stored(&config, "root_id = 'd1'").await.num_rows(), 1);
    // It stays readable.
    assert_eq!(hits(&config, "blue shirt")[0], "d1");
    let policy = {
        let (store, namespace_root) = fyrr_storage::namespace_store(&loaded.config).unwrap();
        let head = fyrr_storage::optional_head(&loaded.config)
            .await
            .unwrap()
            .unwrap();
        fyrr_reader::artifact::<fyrr_core::publication::PolicyArtifact>(
            &loaded.config,
            store.as_ref(),
            &namespace_root,
            &head.incarnation,
            &head.policy,
        )
        .await
        .unwrap()
    };
    assert!(policy.read_only);
    assert_eq!(policy.schema_version.to_string(), "5.0");

    // The switch is repeatable and reversible, by the key with `admin`.
    assert_eq!(
        writer.freeze(ADMIN_KEY, namespace, true).await,
        (
            200,
            json!({"namespace": namespace, "read_only": true, "changed": false})
        )
    );
    assert_eq!(
        writer.freeze(ADMIN_KEY, namespace, false).await,
        (
            200,
            json!({"namespace": namespace, "read_only": false, "changed": true})
        )
    );
    assert_eq!(
        writer
            .post(
                WRITE_KEY,
                namespace,
                &json!({"upserts": [{"id": "d3", "text": "green coat"}]})
            )
            .await,
        (200, json!({"upserted": 1, "deleted": 0}))
    );
    assert_eq!(stored(&config, "root_id = 'd3'").await.num_rows(), 1);
}

/// A namespace written through the API is deleted by the name of its path,
/// and only that one: the others, the configured one included, keep their data.
#[tokio::test]
#[ignore = "real writer and reader executables on local storage; scripts/ci"]
async fn identity_write_api_deletes_the_namespace_of_the_path_only_on_storage() {
    let (config, root, writer) = started("open = true").await;
    embed(&root, &["blue shirt", "red hat"]);
    let (kept, doomed) = ("dense-fixture", "shop-doomed");
    for (name, text) in [(kept, "blue shirt"), (doomed, "red hat")] {
        assert_eq!(
            writer
                .post(
                    WRITE_KEY,
                    name,
                    &json!({"upserts": [{"id": "d1", "text": text}]})
                )
                .await,
            (200, json!({"upserted": 1, "deleted": 0}))
        );
    }
    let own = root.join(format!("{doomed}.toml"));
    std::fs::write(
        &own,
        std::fs::read_to_string(&config).unwrap().replace_exactly(
            "name = \"dense-fixture\"",
            &format!("name = \"{doomed}\""),
            1,
        ),
    )
    .unwrap();
    let published = async |config: &Path| {
        let loaded = fyrr_core::config::load(config).unwrap();
        fyrr_storage::optional_head(&loaded.config)
            .await
            .unwrap()
            .is_some()
    };
    assert!(published(&own).await && published(&config).await);

    let forbidden = (403, json!({"error": "forbidden"}));
    let not_found = (404, json!({"error": "not_found"}));
    assert_eq!(writer.delete(WRITE_KEY, doomed).await, forbidden);
    assert_eq!(writer.delete(ADMIN_KEY, "Not_a_name").await, not_found);
    assert!(published(&own).await && published(&config).await);

    assert_eq!(
        writer.delete(ADMIN_KEY, doomed).await,
        (200, json!({"deleted": true}))
    );
    assert!(!published(&own).await, "the named namespace is gone");
    assert!(published(&config).await, "the other one is not touched");
    assert_eq!(stored(&config, "root_id = 'd1'").await.num_rows(), 1);

    // The name is free again: a write creates a new namespace, with no trace of the old.
    assert_eq!(
        writer
            .post(
                WRITE_KEY,
                doomed,
                &json!({"upserts": [{"id": "d2", "text": "blue shirt"}]})
            )
            .await,
        (200, json!({"upserted": 1, "deleted": 0}))
    );
    assert!(published(&own).await);
    assert_eq!(stored(&own, "root_id = 'd2'").await.num_rows(), 1);
    assert_eq!(stored(&own, "root_id = 'd1'").await.num_rows(), 0);
}

/// A writer service writes a namespace that was deleted and created again at
/// the same URI, with other rows at the same Lance versions, as if it had never
/// seen the old one: its Lance session belongs to one incarnation. First the
/// service replaces the namespace itself, then another service does, so that no
/// commit of its own refreshed what the session holds of those versions. The
/// session also survives a commit that failed before its publication and the
/// versions that another process published meanwhile.
#[tokio::test]
#[ignore = "real writer executable on local storage; scripts/ci"]
async fn identity_write_api_serves_a_namespace_created_again_at_the_same_lance_versions_on_storage()
{
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    const WRITES: usize = 4;
    let (config, root) = setup_sized(Backend::Local, 0);
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    let address = free_address();
    configure(&config, &address, "open = true");
    // Maintenance in its own time would shift the versions.
    let text = std::fs::read_to_string(&config)
        .unwrap()
        .replace_exactly(
            "[writer.serve.admin]",
            "[writer.serve]\nmaintenance=false\n[writer.serve.admin]",
            1,
        )
        // A namespace that was deleted is created again once the deleter's lease is over.
        .replace_exactly(
            "coalescing_timer",
            "# fyrr-test-lease-ttl = 15s\ncoalescing_timer",
            1,
        );
    let texts: Vec<String> = (0..6).map(|n| format!("entry {n}")).collect();
    embed(&root, &texts.iter().map(String::as_str).collect::<Vec<_>>());
    let (refuse, stop) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicBool::new(false)),
    );
    let hook = {
        let refuse = refuse.clone();
        Arc::new(move |request: &str, _: &[u8], after: bool| {
            !after
                && request.starts_with("PUT ")
                && request.contains("/shop-again/publications/")
                && refuse.swap(false, Ordering::SeqCst)
        })
    };
    let (observed, _observer) =
        super::boundary::proxy_at_boundary(endpoint.clone(), stop.clone(), hook);
    let service = root.join("service.toml");
    std::fs::write(
        &service,
        text.replace_exactly(&endpoint, &observed, 1)
            .replace_exactly("coalescing_timer='10m'", "coalescing_timer='1s'", 1),
    )
    .unwrap();
    let writer = Writer::start(&service, &root, address).await;
    let (other, elsewhere) = (root.join("other.toml"), free_address());
    std::fs::write(
        &other,
        text.replace_exactly(&address.to_string(), &elsewhere.to_string(), 1),
    )
    .unwrap();
    let logs = root.join("other");
    std::fs::create_dir(&logs).unwrap();
    let replacing = Writer::start(&other, &logs, elsewhere).await;
    let name = "shop-again";
    let own = root.join("again.toml");
    std::fs::write(
        &own,
        text.replace_exactly("name = \"dense-fixture\"", &format!("name = \"{name}\""), 1),
    )
    .unwrap();
    let write = async |writer: &Writer, ids: &[String]| {
        let upserts: Vec<_> = ids
            .iter()
            .zip(&texts)
            .map(|(id, text)| json!({"id": id, "text": text}))
            .collect();
        assert_eq!(
            writer
                .post(WRITE_KEY, name, &json!({"upserts": upserts}))
                .await,
            (200, json!({"upserted": ids.len(), "deleted": 0})),
            "{ids:?}"
        );
        for id in ids {
            let rows = stored(&own, &format!("root_id = '{id}'")).await;
            assert_eq!(rows.num_rows(), 1, "{id}");
        }
    };
    let mut versions = Vec::new();
    for (incarnation, writer) in [&writer, &writer, &replacing].into_iter().enumerate() {
        if incarnation > 0 {
            assert_eq!(
                writer.delete(ADMIN_KEY, name).await,
                (200, json!({"deleted": true}))
            );
        }
        for n in 0..WRITES {
            // A later incarnation's documents have other ids and come more at a
            // time; each write replaces those of the one before, which it finds
            // through the indexes.
            let ids: Vec<_> = (n.saturating_sub(1)..=n)
                .flat_map(|n| (0..=incarnation).map(move |row| format!("i{incarnation}-{n}-{row}")))
                .collect();
            write(writer, &ids).await;
        }
        versions.push(super::hosts::publication(&own).await.1.lance_version);
        success(&own, &["writer", "verify"]);
    }
    write(&writer, &["i2-3-0".into()]).await;
    success(&own, &["writer", "verify"]);
    let log = std::fs::read_to_string(root.join("service.stderr")).unwrap();
    assert!(!log.contains("duplicate_changed_rows"), "{log}");
    assert_eq!(versions, [versions[0]; 3], "the versions are used again");

    refuse.store(true, Ordering::SeqCst);
    write(&writer, &["after-a-failed-commit".into()]).await;
    assert!(!refuse.load(Ordering::SeqCst), "no publication was refused");
    let before = super::hosts::publication(&own).await.1;
    for args in [
        &["writer", "maintain"][..],
        &["writer", "restore", &before.publication_id],
    ] {
        success(&own, args);
        write(&writer, &[format!("after-{}", args[1])]).await;
        success(&own, &["writer", "verify"]);
    }
    stop.store(true, Ordering::SeqCst);
    drop((writer, replacing));
    std::fs::remove_dir_all(root).unwrap();
}

/// One process writes to many namespaces at once: each is created by its
/// first write, holds only its own documents, and is written only by a key that
/// may write it.
/// Requests of several namespaces are written by one service, each to its own, while the file
/// of the service loads. One that does not refuses them at once, and creates nothing; the
/// service goes on when it loads again, and ends when it names other rights.
#[tokio::test]
#[ignore = "real writer and reader executables on local storage; scripts/ci"]
async fn identity_write_api_writes_to_many_namespaces_from_one_process_on_storage() {
    let (config, root) = setup_sized(Backend::Local, 0);
    let address = free_address();
    configure(&config, &address, "open = true");
    let names = ["dense-fixture", "shop-a", "shop-b", "shop-c", "shop-d"];
    let texts = [
        "blue shirt",
        "red hat",
        "green coat",
        "black scarf",
        "white sock",
    ];
    embed(&root, &texts);
    let mut writer = Writer::start(&config, &root, address).await;

    // Requests for different namespaces wait for their publications together.
    let api = &writer;
    let replies = futures::future::join_all(names.iter().zip(texts).map(|(name, text)| {
        let id = format!("doc-{name}");
        let body = json!({"upserts": [{"id": id, "text": text}]});
        async move { api.post(WRITE_KEY, name, &body).await }
    }))
    .await;
    for reply in replies {
        assert_eq!(reply, (200, json!({"upserted": 1, "deleted": 0})));
    }
    // The first publication makes each namespace due for maintenance: a turn of each follows the
    // round of writes, and holds that namespace's lease until it completes.
    let log = root.join("service.stderr");
    wait_until_async(
        "a completed maintenance run of each namespace",
        Duration::from_secs(120),
        Duration::from_millis(50),
        async || {
            let log = std::fs::read_to_string(&log).unwrap_or_default();
            let maintained = log
                .lines()
                .filter(|line| *line == "writer_service event=maintained")
                .count();
            if maintained >= names.len() {
                Ok(())
            } else {
                Err(maintained)
            }
        },
    )
    .await;

    // Every namespace serves its own document, and only that.
    let text = std::fs::read_to_string(&config).unwrap();
    for (name, text_of) in names.iter().zip(texts) {
        let own = root.join(format!("{name}.toml"));
        std::fs::write(
            &own,
            text.replace_exactly("name = \"dense-fixture\"", &format!("name = \"{name}\""), 1),
        )
        .unwrap();
        assert_eq!(hits(&own, text_of), [format!("doc-{name}")], "{name}");
        let head = fyrr_storage::optional_head(&fyrr_core::config::load(&own).unwrap().config)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(head.namespace, *name);
        assert!(
            head.lease
                .is_none_or(|lease| lease.expires_at <= fyrr_core::clock::now()),
            "{name} holds no lease at rest"
        );
    }

    // A key limited to a prefix writes the namespaces under it, and a name
    // that is no namespace name is not one.
    let row = json!({"upserts": [{"id": "x", "text": "red hat"}]});
    assert_eq!(writer.post(SCOPED_KEY, "shop-e", &row).await.0, 200);
    assert_eq!(writer.post(SCOPED_KEY, "dense-fixture", &row).await.0, 403);
    assert_eq!(writer.post(WRITE_KEY, "Not_a_name", &row).await.0, 404);

    // A file that does not load refuses a write at once, and a namespace it would create.
    let created = storage(&config).with_file_name("shop-f").join("head.json");
    let write = async |name: &str| {
        tokio::time::timeout(Duration::from_secs(20), writer.post(WRITE_KEY, name, &row))
            .await
            .expect("the write is answered")
    };
    let unavailable = (503, json!({"error": "unavailable"}));
    std::fs::write(&config, "[namespace").unwrap();
    for name in ["dense-fixture", "shop-f"] {
        assert_eq!(write(name).await, unavailable, "{name}");
    }
    assert!(!created.exists());
    std::fs::write(&config, &text).unwrap();
    for name in ["dense-fixture", "shop-f"] {
        assert_eq!(write(name).await.0, 200, "{name}");
    }
    assert!(created.exists());
    // One that names other rights refuses it too, and ends the service.
    let readers = "name='reader'\nkey={env='FYRR_TEST_READ_KEY'}\nreaders=['usr:";
    let text = text.replace_exactly(readers, &format!("{readers}other','usr:"), 1);
    std::fs::write(&config, text).unwrap();
    assert_eq!(write("dense-fixture").await, unavailable);
    wait_until_async(
        "the service ends",
        Duration::from_secs(30),
        Duration::from_millis(50),
        async || writer.child.try_wait().unwrap().ok_or(()),
    )
    .await;
}

#[tokio::test]
#[ignore = "real writer and reader executables on local storage; scripts/ci"]
async fn identity_write_api_takes_current_settings_and_refuses_unknown_ones_on_storage() {
    let (config, _root, writer) = started("").await;
    let namespace = "dense-fixture";
    let upsert = json!([{"id": "a", "text": "alpha beta", "vector": vector(0, 1024)}]);
    // The shape of an earlier build and a misspelled key are refused, never
    // dropped: nothing is created.
    for settings in [
        json!({"fts": {"with_position": true}}),
        json!({"fts_position": true}),
        // Inside a setting too, at every depth.
        json!({"write_api": {"text_atribute": "body"}}),
        json!({"retrieval": {"dense_weigth": 0.3}}),
        json!({"analyzer": {"max_token_lenght": 20}}),
        json!({"embedding": {"settings": {"roles": {"query": {"prefx": "q: "}}}}}),
        // An array is not a struct, though serde would read one as it.
        json!({"embedding": {"settings": {"roles": [{}, {"prefx": "q: "}]}}}),
        // A key that no setting has, whatever its value.
        json!({"typo": {}}),
        json!({"typo": null}),
        // An array is no object, nor a stand-in for a `null` member.
        json!({"write_api": []}),
        // A reranker, which the process has no `[namespace.rerank]` to reach.
        json!({"rerank": {"model": "m", "candidates": 5, "weight": 0.5}}),
    ] {
        assert_eq!(
            writer
                .post(
                    WRITE_KEY,
                    namespace,
                    &json!({"settings": settings, "upserts": upsert})
                )
                .await,
            (400, json!({"error": "settings_invalid"})),
            "{settings}"
        );
    }
    assert_eq!(
        writer
            .post(
                WRITE_KEY,
                namespace,
                &json!({"settings": {"fts_positions": true, "vectors": {"image": {"dimensions": 16, "multi": false}}}, "upserts": upsert})
            )
            .await,
        (200, json!({"upserted": 1, "deleted": 0}))
    );
    let (_, manifest) = super::hosts::publication(&config).await;
    assert!(manifest.settings.namespace.fts_positions);
    // An existing namespace refuses an unknown key as it refuses a changed setting.
    assert_eq!(
        writer
            .post(
                WRITE_KEY,
                namespace,
                &json!({"settings": {"fts": {"with_position": false}}, "upserts": upsert})
            )
            .await,
        (400, json!({"error": "settings_invalid"}))
    );
}

/// A namespace whose rows could not carry their text, or an attribute, is not created
/// by a file that asks for it, which is no fault of the file for what it serves.
#[tokio::test]
#[ignore = "real writer on local storage; scripts/ci"]
async fn identity_write_api_creates_no_namespace_that_takes_the_row_key_on_storage() {
    let (config, root) = setup_sized(Backend::Local, 0);
    let text = std::fs::read_to_string(&config).unwrap();
    let base = &text[..text.find("[[sources]]").unwrap()];
    for (settings, created) in [
        ("text_attribute = 'id'", false),
        ("[namespace.attributes]\nid = 'int'", false),
        (
            "text_attribute = 'body'\n[namespace.attributes]\nkey = 'int'",
            true,
        ),
    ] {
        let file = format!("{base}\n[namespace.write_api]\n{settings}\n");
        std::fs::write(&config, file).unwrap();
        let run = |args: &[&str]| host_command(&config).args(args).output().unwrap();
        let check = run(&["config", "check"]);
        assert!(check.status.success(), "{}", report(&check));
        let create = run(&["writer", "namespace", "create"]);
        assert_eq!(create.status.success(), created, "{}", report(&create));
        assert_eq!(report(&create).contains("settings_invalid"), !created);
        assert_eq!(storage(&config).join("head.json").exists(), created);
    }
    std::fs::remove_dir_all(root).unwrap();
}

/// One that has an attribute `id` is written, read and maintained with a file that
/// declares it: the key of a row is not the attribute, which stays null.
#[tokio::test]
#[ignore = "real writer and reader executables on local storage; scripts/ci"]
async fn identity_write_api_serves_a_namespace_with_an_attribute_of_the_row_key_on_storage() {
    let (config, root) = setup_sized(Backend::Local, 0);
    let address = free_address();
    configure(&config, &address, "open = true");
    embed(&root, &["blue shirt"]);
    publish_keys(&config);
    success(&config, &["writer", "namespace", "create"]);
    // It was created before the rule: its first policy declares the attribute.
    let read = |path: PathBuf| serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    let mut head: Value = read(storage(&config).join("head.json"));
    let policy = storage(&config).join(head["policy"]["object"].as_str().unwrap());
    let mut declared: Value = read(policy.clone());
    declared["settings"]["attributes"]["id"] = "int".into();
    let declared = serde_json::to_vec(&declared).unwrap();
    head["policy"]["digest"] = fyrr_reader::embedding::digest(&declared).into();
    std::fs::write(&policy, declared).unwrap();
    std::fs::write(storage(&config).join("head.json"), head.to_string()).unwrap();
    let text = std::fs::read_to_string(&config).unwrap();
    let file = text.replace_exactly(
        "open = true\n",
        "open = true\n[namespace.attributes]\nid = 'int'\n",
        1,
    );
    std::fs::write(&config, file).unwrap();

    let writer = Writer::start(&config, &root, address).await;
    let row = json!({"upserts": [{"id": "a", "text": "blue shirt"}]});
    let written = writer.post(WRITE_KEY, "dense-fixture", &row).await;
    assert_eq!(written, (200, json!({"upserted": 1, "deleted": 0})));
    assert_eq!(stored(&config, "id IS NULL").await.num_rows(), 1);
    let more = json!({"settings": {"attributes": {"owner": "string"}}});
    assert_eq!(writer.post(WRITE_KEY, "dense-fixture", &more).await.0, 200);
    assert_eq!(hits(&config, "blue shirt"), ["a"]);
    run_when_free(&config, &["writer", "maintain"]).await;
    drop(writer);
    std::fs::remove_dir_all(root).unwrap();
}

/// Two requests that create one namespace with the same settings at once both
/// succeed: the second finds the namespace the first created. It does not tell
/// whether they were prepared one after the other.
#[tokio::test]
#[ignore = "real writer on local storage; scripts/ci"]
async fn identity_write_api_two_requests_creating_one_namespace_at_once_both_succeed_on_storage() {
    let (_config, root, writer) = started("open = true").await;
    let create = |id: &str| {
        json!({"settings": {"attributes": {"price": "float"}},
            "upserts": [{"id": id, "text": id, "price": 1.5, "vector": vector(0, 1024)}]})
    };
    let one = (200, json!({"upserted": 1, "deleted": 0}));
    let (a, b) = (create("a"), create("b"));
    let (a, b) = tokio::join!(
        writer.post(WRITE_KEY, "dense-created", &a),
        writer.post(WRITE_KEY, "dense-created", &b),
    );
    assert_eq!((a, b), (one.clone(), one));
    std::fs::remove_dir_all(root).unwrap();
}

/// What a deleted namespace left refuses its creation at once; while the deletion
/// runs, the write is to be repeated.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real HTTP and local storage; scripts/ci"]
async fn identity_write_api_creates_no_namespace_over_what_a_deleted_one_left_on_storage() {
    let (config, root) = setup_sized(Backend::Local, 0);
    let address = free_address();
    configure(&config, &address, "open = true");
    let text = std::fs::read_to_string(&config).unwrap();
    let serve = "[writer.serve]\nmaintenance=false\n# fyrr-test-lease-ttl = 3s\n";
    std::fs::write(&config, text + serve).unwrap();
    let writer = Writer::start(&config, &root, address).await;
    let body = json!({"upserts": [{"id": "a", "text": "a", "vector": vector(0, 1024)}]});
    let one = (200, json!({"upserted": 1, "deleted": 0}));
    let write = || writer.post(WRITE_KEY, "dense-fixture", &body);
    assert_eq!(write().await, one);
    let deleted = (200, json!({"deleted": true}));
    let while_deleting = async {
        while storage(&config).join("head.json").exists() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(storage(&config).join(".namespace-delete.json").exists());
        write().await
    };
    let (answer, refused) = tokio::join!(writer.delete(ADMIN_KEY, "dense-fixture"), while_deleting);
    assert_eq!(answer, deleted);
    assert_eq!(refused, (503, json!({"error": "unavailable"})));

    let data = storage(&config).join("dataset.lance/data");
    std::fs::create_dir_all(&data).unwrap();
    std::fs::write(data.join("late.lance"), "late").unwrap();
    let left = (409, json!({"error": "namespace_not_empty"}));
    assert_eq!(write().await, left);
    assert_eq!(writer.delete(ADMIN_KEY, "dense-fixture").await, deleted);
    assert_eq!(write().await, one);
    drop(writer);
    std::fs::remove_dir_all(root).unwrap();
}

/// A write that the fence of a deletion refused, and that looks for the fence when the
/// deletion has ended, creates the namespace: nothing is left under its prefix.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real HTTP, CLI and local storage; scripts/ci"]
async fn identity_write_api_creates_a_namespace_as_its_deletion_ends_on_storage() {
    use super::boundary::{RequestGate, proxied, proxy_at_boundary};
    use std::sync::{Arc, atomic::AtomicBool};
    let (config, root) = setup_sized(Backend::Local, 0);
    let address = free_address();
    configure(&config, &address, "open = true");
    let text = std::fs::read_to_string(&config).unwrap();
    let serve = "[writer.serve]\nmaintenance=false\n# fyrr-test-lease-ttl = 3s\n";
    std::fs::write(&config, text + serve).unwrap();
    // The write has listed what is there, and asks whether a deletion runs.
    let (gate, hook) = RequestGate::new(|request, _, after| {
        !after && request.starts_with("GET ") && request.contains("/.namespace-delete.json")
    });
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    let (proxy, guard) = proxy_at_boundary(endpoint, Arc::new(AtomicBool::new(false)), hook);
    let writer = Writer::start(&proxied(&config, &proxy), &root, address).await;
    success(&config, &["writer", "namespace", "create"]);
    let mut deletion = host_command(&config)
        .args([
            "writer",
            "namespace",
            "delete",
            "--delete-data",
            "dense-fixture",
        ])
        .spawn()
        .unwrap();
    while storage(&config).join("head.json").exists() {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let body = json!({"upserts": [{"id": "a", "text": "a", "vector": vector(0, 1024)}]});
    let ended = async {
        let ended = tokio::task::spawn_blocking(move || {
            gate.entered();
            let status = deletion.wait().unwrap();
            gate.release();
            (status.success(), gate)
        });
        ended.await.unwrap()
    };
    let (answer, (deleted, gate)) =
        tokio::join!(writer.post(WRITE_KEY, "dense-fixture", &body), ended);
    assert!(deleted);
    assert_eq!(answer, (200, json!({"upserted": 1, "deleted": 0})));
    drop(writer);
    drop(gate);
    drop(guard);
    std::fs::remove_dir_all(root).unwrap();
}

/// Where the store does not honor `If-Match` on DELETE, a deletion over HTTP can
/// never succeed, and its answer says so.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real HTTP and owned RustFS; scripts/ci"]
async fn http_delete_needs_a_store_with_conditional_delete_on_real_s3() {
    use super::boundary::{ResponseTransform, proxied, proxy_transform};
    use std::sync::{Arc, atomic::AtomicBool};
    let (config, root) = setup_sized(Backend::S3, 0);
    let address = free_address();
    configure(&config, &address, "open = true");
    let ignoring: ResponseTransform = Arc::new(|request, response| {
        if request.starts_with("DELETE ") && request.contains("/.conditional-delete-probe-") {
            *response = b"HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n".to_vec();
        }
    });
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    let (proxy, _guard) =
        proxy_transform(endpoint, Arc::new(AtomicBool::new(false)), ignoring, None);
    let writer = Writer::start(&proxied(&config, &proxy), &root, address).await;
    let body = json!({"upserts": [{"id": "a", "text": "a", "vector": vector(0, 1024)}]});
    let one = (200, json!({"upserted": 1, "deleted": 0}));
    let answer = writer.post(WRITE_KEY, "dense-fixture", &body).await;
    assert_eq!(answer, one);
    let busy = (503, json!({"error": "busy"}));
    let refused = loop {
        let answer = writer.deleted(ADMIN_KEY, "dense-fixture").await;
        if answer != busy {
            break answer;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    let unsupported = json!({"error": "conditional_delete_unsupported"});
    assert_eq!(refused, (409, unsupported));
    let loaded = fyrr_core::config::load(&config).unwrap();
    let head = fyrr_storage::optional_head(&loaded.config).await;
    assert!(head.unwrap().is_some(), "nothing is deleted");
    drop(writer);
    std::fs::remove_dir_all(root).unwrap();
}

/// A namespace that is deleted and created again while a request for it is
/// queued, or while the request writes its rows, takes nothing of the request:
/// `409 namespace_changed`, and no row of it stays in storage.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real writer on local storage; scripts/ci"]
async fn identity_write_api_writes_nothing_into_a_namespace_created_again_meanwhile_on_storage() {
    let _spill = crate::common::park("api-memory");
    use super::boundary::{RequestGate, proxied, proxy_at_boundary};
    use std::sync::{Arc, atomic::AtomicBool};
    for queued in [true, false] {
        let (config, root) = setup_sized(Backend::Local, 0);
        let address = free_address();
        configure(&config, &address, "open = true");
        // A deletion waits for the lease to run out, twice.
        let text = std::fs::read_to_string(&config).unwrap();
        std::fs::write(
            &config,
            text.replace_exactly(
                "coalescing_timer",
                "# fyrr-test-lease-ttl = 5s\ncoalescing_timer",
                1,
            ),
        )
        .unwrap();
        let namespace = "dense-fixture";
        let row =
            |id: &str| json!({"upserts": [{"id": id, "text": id, "vector": vector(0, 1024)}]});
        let mut writer = Writer::start(&config, &root, address).await;
        assert_eq!(writer.post(WRITE_KEY, namespace, &row("old")).await.0, 200);
        let replace = || {
            let delete = ["writer", "namespace", "delete", "--delete-data", namespace];
            success(&config, &delete);
            success(&config, &["writer", "namespace", "create"]);
        };
        let post = |writer: &Writer| {
            tokio::spawn(
                writer
                    .documents(namespace)
                    .bearer_auth(secret(WRITE_KEY))
                    .json(&row("new"))
                    .send(),
            )
        };
        let answer = if queued {
            let lease = held_lease(&config).await;
            let data = objects(&config, "dataset.lance/data").len();
            let answer = post(&writer);
            enqueued(&writer, &config, data, 1).await;
            let signal = |name: &str| {
                let pid = writer.child.id().to_string();
                assert!(
                    Command::new("kill")
                        .args([name, &pid])
                        .status()
                        .unwrap()
                        .success()
                );
            };
            // The writer takes no lease while the namespace is replaced.
            signal("-STOP");
            lease.release().await.unwrap();
            replace();
            signal("-CONT");
            answer.await
        } else {
            drop(writer);
            let (gate, hook) = RequestGate::new(|request, _, after| {
                !after && request.starts_with("PUT ") && request.contains("/dataset.lance/data/")
            });
            let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
            let (proxy, _guard) =
                proxy_at_boundary(endpoint, Arc::new(AtomicBool::new(false)), hook);
            let gate = gate; // Released before the proxy is joined.
            writer = Writer::start(&proxied(&config, &proxy), &root, address).await;
            let answer = post(&writer);
            gate.entered();
            replace();
            gate.release();
            let answer = answer.await;
            removed(&config, &Default::default()).await;
            drop(writer);
            answer
        };
        let answer = answer.unwrap().unwrap();
        assert_eq!(answer.status(), 409, "queued: {queued}");
        assert_eq!(
            answer.json::<Value>().await.unwrap(),
            json!({"error": "namespace_changed"})
        );
        let loaded = fyrr_core::config::load(&config).unwrap();
        let head = fyrr_storage::optional_head(&loaded.config)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(head.content, None);
        removed(&config, &Default::default()).await;
        std::fs::remove_dir_all(root).unwrap();
    }
}
