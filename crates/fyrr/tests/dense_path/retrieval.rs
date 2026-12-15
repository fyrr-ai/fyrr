//! Hybrid retrieval through the executable, native indexes and real RustFS.
use super::*;

#[tokio::test]
#[ignore = "real executable and RustFS fixture; scripts/ci"]
async fn retrieval_publication_rabitq_authorized_routing_on_storage() {
    let (config, root) = setup();
    // 2000 + 2000 + 400 = 4400 rows, with distinct dense distances and
    // no lexical query matches. One probe needs four eligible partitions.
    for row in 768..2000 {
        let text = format!("fixture document {row}");
        std::fs::write(root.join("sources").join(format!("{row}.txt")), &text).unwrap();
        let vector: Vec<f32> = (0..1024)
            .map(|d| (((row + 1) * (d + 7)) as f32).sin())
            .collect();
        root.embedding.insert_both(&text, vector);
    }
    let correlated = root.join("correlated");
    std::fs::create_dir(&correlated).unwrap();
    for row in 0..=400 {
        let text = format!("correlated document {row}");
        let vector: Vec<f32> = (0..1024)
            .map(|d| {
                ((d + 7) as f32).sin()
                    + (row + 1) as f32 * 0.0003 * (((row + 17) * (d + 11)) as f32).sin()
            })
            .collect();
        root.embedding.insert_both(&text, vector);
        if row < 400 {
            std::fs::write(correlated.join(format!("{row}.txt")), text).unwrap();
        }
    }
    root.embedding
        .insert_both("routing-only query", root.embedding.vector("fixture query"));
    let text = std::fs::read_to_string(&config).unwrap();
    let text = format!(
        "{text}\n[[sources]]\nid='correlated'\ntype='local-files'\npermissions='fixed'\nreaders=['grp:correlated']\n[sources.scope]\npaths=['{}']\n",
        correlated.display()
    );
    std::fs::write(&config, &text).unwrap();
    success(&config, &["writer", "namespace", "create"]);
    use fyrr_core::directory::{DirectoryGroup, DirectoryUser};
    let loaded = fyrr_core::config::load(&config).unwrap();
    let mut directory = super::directory::snapshot(&loaded.config, "scim");
    for cohort in ["broad", "selective", "correlated"] {
        let name = format!("fixture-{cohort}@example.test");
        directory.users.push(DirectoryUser {
            key: principal_hash(&loaded.config, "key", &name),
            token: principal_hash(&loaded.config, "tok", &format!("usr:{name}")),
            active: true,
            aliases: Vec::new(),
            subjects: Vec::new(),
        });
    }
    for (token, members) in [
        ("grp:allow", vec!["broad", "selective"]),
        ("grp:deny", vec!["broad"]),
        ("grp:correlated", vec!["broad", "correlated"]),
    ] {
        directory.groups.push(DirectoryGroup {
            token: principal_hash(&loaded.config, "tok", token),
            members: members
                .iter()
                .map(|cohort| {
                    principal_hash(
                        &loaded.config,
                        "key",
                        &format!("fixture-{cohort}@example.test"),
                    )
                })
                .collect(),
        });
    }
    super::directory::pulled(&config, &directory);
    {
        let output = run(&config, &["writer", "sync"]);
        assert!(output.status.success(), "{}", report(&output));
    }
    success(&config, &["writer", "commit"]);
    let mut live: Option<(super::mcp::Mcp, PathBuf)> = None;
    for (cohort, permitted) in [
        ("broad", vec!["allowed", "denied", "correlated"]),
        ("selective", vec!["allowed"]),
        ("correlated", vec!["correlated"]),
    ] {
        let cohort_text = text.replace_exactly(
            "stdio_user = \"fixture-subject\"",
            &format!("stdio_user = \"fixture-{cohort}@example.test\""),
            1,
        );
        for publication in 0..2 {
            if publication == 1 && cohort == "broad" {
                std::fs::write(correlated.join("new.txt"), "correlated document 400").unwrap();
                let sync = run(&config, &["writer", "sync", "correlated"]);
                assert!(
                    sync.status.success(),
                    "writer sync correlated: status={} stdout={} stderr={}",
                    sync.status,
                    String::from_utf8_lossy(&sync.stdout),
                    String::from_utf8_lossy(&sync.stderr)
                );
                success(&config, &["writer", "commit"]);
                let (head, _) = super::hosts::publication(&config).await;
                let publication = head.content.unwrap().publication_id;
                if let Some((client, _)) = &mut live {
                    assert!(
                        Command::new("kill")
                            .args(["-HUP", &client.pid().to_string()])
                            .status()
                            .unwrap()
                            .success()
                    );
                    wait_until(
                        "the live generation switches",
                        std::time::Duration::from_secs(60),
                        std::time::Duration::from_millis(25),
                        || {
                            let result = client
                                .call("search", json!({"query":"routing-only query", "limit":10}));
                            assert_eq!(result["isError"], false, "{result}");
                            let serving =
                                &result["structuredContent"]["metadata"]["publication_id"];
                            (*serving == publication)
                                .then_some(())
                                .ok_or(serving.clone())
                        },
                    );
                }
            }
            let cohort_config = root.join(format!("{cohort}.toml"));
            std::fs::write(&cohort_config, &cohort_text).unwrap();
            let result = run(
                &cohort_config,
                &["reader", "search", "routing-only query", "--limit", "10"],
            );
            assert!(result.status.success(), "{}", report(&result));
            let value: Value = serde_json::from_slice(&result.stdout).unwrap();
            let hits = &value["hits"];
            assert!(!hits.as_array().unwrap().is_empty());
            assert!(
                hits.as_array()
                    .unwrap()
                    .iter()
                    .all(|h| permitted.contains(&h["source_id"].as_str().unwrap()))
            );
            if cohort == "broad" && publication == 0 {
                let log = root.join("live.log");
                let mut client = super::mcp::Mcp::open_logged(&cohort_config, &log);
                let result =
                    client.call("search", json!({"query":"routing-only query", "limit":10}));
                assert_eq!(result["isError"], false, "{result}");
                assert_eq!(&result["structuredContent"]["hits"], hits);
                live = Some((client, log));
            }
        }
    }
    let (client, log) = live.unwrap();
    let telemetry = std::fs::read_to_string(log).unwrap();
    assert!(!telemetry.contains("routing-only query") && !telemetry.contains("fixture-broad"));
    drop(client);
    let test_binary = std::env::var_os("FYRR_ROUTING_TEST_BINARY")
        .expect("reader test binary built by real-S3 setup");
    // The request filter's index route, per grant cohort of the same
    // publication; the fixture's partitions are too few for it by default.
    for cohort in ["broad", "selective", "correlated"] {
        let filtered = Command::new(&test_binary)
            .args([
                "search::filtered_ann_tests::filtered_ann_on_storage",
                "--exact",
                "--ignored",
                "--nocapture",
            ])
            .env(
                "FYRR_TEST_ROUTING_CONFIG",
                root.join(format!("{cohort}.toml")),
            )
            .output()
            .unwrap();
        std::fs::write(
            root.join(format!("filtered-ann-{cohort}.log")),
            format!(
                "{}{}",
                String::from_utf8_lossy(&filtered.stdout),
                String::from_utf8_lossy(&filtered.stderr)
            ),
        )
        .unwrap();
        assert!(
            filtered.status.success(),
            "{cohort}: {}{}",
            String::from_utf8_lossy(&filtered.stdout),
            String::from_utf8_lossy(&filtered.stderr)
        );
        assert!(String::from_utf8_lossy(&filtered.stdout).contains("1 passed; 0 failed"));
    }
}

#[tokio::test]
#[ignore = "real executable, reader libtest and local storage; scripts/ci"]
async fn retrieval_publication_probe_widening_on_storage() {
    use fyrr_core::directory::{DirectoryGroup, DirectoryUser};
    let (config, root) = setup();
    // About 52 partitions of 32 rows: `allowed` and `denied` hold the same 768
    // documents, `tenth` every fifth of them again.
    let tenth = root.join("tenth");
    std::fs::create_dir(&tenth).unwrap();
    for row in (0..768).step_by(5) {
        let text = format!("fixture document {row}");
        std::fs::write(tenth.join(format!("{row}.txt")), text).unwrap();
    }
    let text = std::fs::read_to_string(&config).unwrap().replace_exactly(
        "[namespace]\n",
        "[namespace]\ndense_partition_rows = 32\n",
        1,
    );
    let text = format!(
        "{text}\n[[sources]]\nid='tenth'\ntype='local-files'\npermissions='fixed'\nreaders=['grp:tenth']\n[sources.scope]\npaths=['{}']\n",
        tenth.display()
    );
    std::fs::write(&config, &text).unwrap();
    success(&config, &["writer", "namespace", "create"]);
    let loaded = fyrr_core::config::load(&config).unwrap().config;
    let mut directory = super::directory::snapshot(&loaded, "scim");
    let cohorts: [(&str, &[&str]); 3] = [
        ("tenth", &["grp:tenth"]),
        ("half", &["grp:allow", "grp:tenth"]),
        ("full", &["grp:allow", "grp:deny", "grp:tenth"]),
    ];
    let key =
        |cohort: &str| principal_hash(&loaded, "key", &format!("fixture-{cohort}@example.test"));
    for (cohort, _) in cohorts {
        directory.users.push(DirectoryUser {
            key: key(cohort),
            token: principal_hash(
                &loaded,
                "tok",
                &format!("usr:fixture-{cohort}@example.test"),
            ),
            active: true,
            aliases: Vec::new(),
            subjects: Vec::new(),
        });
    }
    for token in ["grp:allow", "grp:deny", "grp:tenth"] {
        directory.groups.push(DirectoryGroup {
            token: principal_hash(&loaded, "tok", token),
            members: cohorts
                .iter()
                .filter(|(_, groups)| groups.contains(&token))
                .map(|(cohort, _)| key(cohort))
                .collect(),
        });
    }
    super::directory::pulled(&config, &directory);
    let output = run(&config, &["writer", "sync"]);
    assert!(output.status.success(), "{}", report(&output));
    success(&config, &["writer", "commit"]);
    let test_binary = std::env::var_os("FYRR_ROUTING_TEST_BINARY")
        .expect("reader libtest built by real-S3 setup");
    for (cohort, _) in cohorts {
        let cohort_config = root.join(format!("{cohort}.toml"));
        let cohort_text = text.replace_exactly(
            "stdio_user = \"fixture-subject\"",
            &format!("stdio_user = \"fixture-{cohort}@example.test\""),
            1,
        );
        std::fs::write(&cohort_config, cohort_text).unwrap();
        let output = Command::new(&test_binary)
            .args([
                "search::filtered_ann_tests::probe_widening_on_storage",
                "--exact",
                "--ignored",
                "--nocapture",
            ])
            .env("FYRR_TEST_ROUTING_CONFIG", &cohort_config)
            .output()
            .unwrap();
        let log = format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        std::fs::write(root.join(format!("probe-widening-{cohort}.log")), &log).unwrap();
        assert!(output.status.success(), "{cohort}: {log}");
        assert!(log.contains("1 passed; 0 failed"), "{cohort}: {log}");
    }
}

#[tokio::test]
#[ignore = "real executable, reader libtest and local storage; scripts/ci"]
async fn retrieval_publication_authorization_cache_budget_on_storage() {
    use fyrr_core::directory::{DirectoryGroup, DirectoryUser};
    let (config, root) = setup();
    let text = std::fs::read_to_string(&config).unwrap();
    std::fs::write(
        &config,
        text.replace_exactly("[reader]", "[reader]\nconcurrency=2", 1),
    )
    .unwrap();
    success(&config, &["writer", "namespace", "create"]);
    let loaded = fyrr_core::config::load(&config).unwrap().config;
    let mut directory = super::directory::snapshot(&loaded, "scim");
    for i in 0..3 {
        let name = format!("cache-user-{i}");
        directory.users.push(DirectoryUser {
            key: principal_hash(&loaded, "key", &name),
            token: principal_hash(&loaded, "tok", &format!("usr:{name}")),
            active: true,
            aliases: Vec::new(),
            subjects: vec![principal_hash(
                &loaded,
                "key",
                &format!("cache-subject-{i}"),
            )],
        });
    }
    // Keep the configured stdio identity valid during generation preparation.
    directory.users.push(DirectoryUser {
        key: principal_hash(&loaded, "key", "fixture-subject"),
        token: principal_hash(&loaded, "tok", "usr:fixture-subject"),
        active: true,
        aliases: Vec::new(),
        subjects: Vec::new(),
    });
    directory.groups = vec![
        DirectoryGroup {
            token: principal_hash(&loaded, "tok", "grp:allow"),
            members: [0, 2, 3].map(|i| directory.users[i].key.clone()).to_vec(),
        },
        DirectoryGroup {
            token: principal_hash(&loaded, "tok", "grp:deny"),
            members: vec![directory.users[1].key.clone()],
        },
    ];
    directory.validate().unwrap();
    super::directory::pulled(&config, &directory);
    {
        let output = run(&config, &["writer", "sync"]);
        assert!(output.status.success(), "{}", report(&output));
    }
    success(&config, &["writer", "commit"]);
    directory.users[0].active = false;
    directory.groups[0].members.remove(0);
    // The reader test pulls it.
    super::directory::snapshot_config(&config, &directory);
    let binary = std::env::var_os("FYRR_ROUTING_TEST_BINARY")
        .expect("reader libtest built by real-S3 setup");
    let output = Command::new(binary)
        .args([
            "search::authorization_cache_tests::authorization_cache_budget_on_storage",
            "--exact",
            "--ignored",
            "--nocapture",
        ])
        .env("FYRR_TEST_CACHE_CONFIG", &config)
        .env("FYRR_TEST_CACHE_WRITER", crate::common::binary())
        .env(
            "VIRTUAL_ENV",
            crate::common::repo().join("connectors/.venv"),
        )
        .env("PYTHONPATH", crate::common::test_providers())
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    std::fs::write(
        root.join("authorization-cache.log"),
        format!("{stdout}\n{stderr}"),
    )
    .unwrap();
    assert!(output.status.success(), "{stdout}\n{stderr}");
    assert!(stdout.contains("1 passed; 0 failed"));
    for marker in [
        "fixture query",
        "fixture document",
        "cache-user-",
        "cache-subject-",
    ] {
        assert!(
            !stderr.contains(marker),
            "cache diagnostic leaked a private marker"
        );
    }
}

/// The reader test runs the writer itself: it deletes and creates the namespace.
#[test]
#[ignore = "real executable, reader libtest and local storage; scripts/ci"]
fn retrieval_publication_mask_of_a_replaced_namespace_on_storage() {
    let (config, _root) = setup_sized(Backend::Local, 4);
    let key = super::api_key::Key::new("mask-key", "FYRR_TEST_MASK_KEY", 1, "grp:allow");
    let text = std::fs::read_to_string(&config).unwrap();
    std::fs::write(&config, format!("{text}{}", key.table())).unwrap();
    super::namespaces::quick_lease(&config);
    let output = Command::new(std::env::var_os("FYRR_ROUTING_TEST_BINARY").unwrap())
        .args([
            "search::authorization_cache_tests::a_mask_of_a_replaced_namespace_admits_no_row_on_storage",
            "--exact",
            "--ignored",
            "--nocapture",
        ])
        .env("FYRR_TEST_CACHE_CONFIG", &config)
        .env("FYRR_TEST_CACHE_WRITER", crate::common::binary())
        .env("FYRR_TEST_MASK_KEY", &key.secret)
        .env(
            "VIRTUAL_ENV",
            crate::common::repo().join("connectors/.venv"),
        )
        .env("PYTHONPATH", crate::common::test_providers())
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(output.status.success(), "{}", report(&output));
    assert!(stdout.contains("1 passed; 0 failed"), "{stdout}");
}
