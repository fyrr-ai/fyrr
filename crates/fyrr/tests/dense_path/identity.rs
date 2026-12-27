//! Canonical identity snapshots through real writer commands, MCP and RustFS.
use super::directory::{artifact, publish_held, published, pull, pulled, snapshot, user};
use super::hosts::{host_command, worker_sync};
use super::incremental_source::{fixture, initial, input, publish, publish_initial};
use super::mcp::Mcp;
use super::*;
use fyrr_core::directory::{AccountLink, DirectoryGroup, DirectorySnapshot, DirectoryStatePointer};
use fyrr_core::identity::IdentityInputKind;
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};

fn measured_publication(config: &Path, root: &Path, snapshot: &DirectorySnapshot) -> Value {
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    let requests = Arc::new(AtomicUsize::new(0));
    let count = requests.clone();
    let stop = Arc::new(AtomicBool::new(false));
    let hook: super::boundary::BoundaryHook = Arc::new(move |_, _, after| {
        if !after {
            count.fetch_add(1, Ordering::Relaxed);
        }
        false
    });
    let (proxy, thread) = super::boundary::proxy_at_boundary(endpoint.clone(), stop.clone(), hook);
    let proxied = root.join("directory-measurement.toml");
    std::fs::write(
        &proxied,
        std::fs::read_to_string(config)
            .unwrap()
            .replace_exactly(&endpoint, &proxy, 1),
    )
    .unwrap();
    let output = pull(&proxied, snapshot);
    stop.store(true, Ordering::Relaxed);
    drop(thread);
    assert!(output.status.success(), "{}", report(&output));
    let mut receipt: Value = serde_json::from_slice(&output.stdout).unwrap();
    receipt["s3_requests"] = json!(requests.load(Ordering::Relaxed));
    receipt
}

#[tokio::test]
#[ignore = "real writer/MCP and local storage; scripts/ci"]
async fn identity_explain_agrees_with_fetch_on_storage() {
    let (worker, commit, root) = fixture();
    let loaded = fyrr_core::config::load(&commit).unwrap();
    let config = &loaded.config;
    let person = "fixture@example.test";
    let mut directory = snapshot(config, "scim");
    directory.users.push(user(config, person));
    pulled(&commit, &directory);
    let writes = Arc::new(AtomicUsize::new(0));
    let count = writes.clone();
    let (proxy, _guard) = super::boundary::proxy_at_boundary(
        std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap(),
        Arc::default(),
        Arc::new(move |request, _, after| {
            if !after && super::boundary::writes_storage(request) {
                count.fetch_add(1, Ordering::Relaxed);
            }
            false
        }),
    );
    let observed = behind(&commit, &proxy, "explain.toml");
    let writer = std::fs::read_to_string(&observed).unwrap().replace_exactly(
        person,
        "someone-else@example.test",
        1,
    );
    std::fs::write(&observed, format!("{writer}\n[identity.directory]\nprovider='scim'\nissuer='https://issuer.one'\nverified_domains=['example.test']\n")).unwrap();
    let check = async |id: &str, reason: &str| {
        let (head, _) = artifact(&commit).await;
        let mut args = vec!["writer", "explain", "--person", person];
        let selector = if id.starts_with("test://") {
            args.extend(["--url", id]);
            json!({"uri":id})
        } else {
            args.extend(["--source", "incremental", "--root-id", id]);
            json!({"source_id":"incremental","root_id":id})
        };
        let report = super::hosts::command(&observed, &args);
        let mut server = Mcp::spawn(
            host_command(&observed).args(["writer", "mcp", "--allow-explain"]),
            None,
        );
        server.send(json!({"jsonrpc":"2.0","id":9,"method":"tools/list"}));
        let golden: Value = serde_json::from_slice(
            &std::fs::read(common::repo().join("fixtures/mcp/tools-list-writer.json")).unwrap(),
        )
        .unwrap();
        assert_eq!(server.read()["result"], golden);
        let args = if id.starts_with("test://") {
            json!({"person":person,"url":id})
        } else {
            json!({"person":person,"source":"incremental","root_id":id})
        };
        assert_eq!(
            super::mcp::body(server.call("writer_explain", args)),
            report
        );
        let fetched = super::mcp::body(Mcp::open(&worker).call("fetch", selector));
        assert_eq!(
            report["publication_id"],
            head.content.unwrap().publication_id
        );
        assert_eq!(
            report["publication_id"],
            fetched["metadata"]["publication_id"]
        );
        assert_eq!(report["identity_generation"], head.identity.generation);
        assert_eq!(report["policy_generation"], head.policy.generation);
        assert_eq!(report["reason"], reason, "{report}");
        if id == "missing" {
            assert!(report["next"].as_str().unwrap().contains("root ID"));
            let unknown = super::mcp::body(server.call(
                "writer_explain",
                json!({"person":person,"source":"no-such-source","root_id":id}),
            ));
            assert_eq!(unknown["reason"], "unknown");
            assert!(
                unknown["next"].as_str().unwrap().contains("writer_status"),
                "{unknown}"
            );
        }
        if reason == "account_not_linked" {
            let status = super::mcp::body(server.call("writer_status", json!({})));
            assert_eq!(status["directory"]["provider"], "scim");
            assert!(
                status["directory"]["next"].is_null()
                    && report["next"].as_str().unwrap().contains("SCIM"),
                "{report} {}",
                status["directory"]
            );
            assert!(!report.to_string().contains("sync --directory"));
        }
        assert!(report["next"].as_str().is_some_and(|s| !s.is_empty()));
        assert_eq!(
            fetched["documents"].as_array().unwrap().len(),
            usize::from(reason == "visible")
        );
        assert_eq!(writes.load(Ordering::Relaxed), 0);
    };
    check("a", "not_read_yet").await;
    super::hosts::command(
        &commit,
        &[
            "writer",
            "document",
            "hide",
            "--source",
            "incremental",
            "--root-id",
            "a",
        ],
    );
    let text = std::fs::read_to_string(&worker).unwrap().replace_exactly(
        "[reader]",
        "[writer]\ndocument_max_bytes='64KiB'\n[reader]",
        1,
    );
    std::fs::write(&worker, text).unwrap();
    initial(&root);
    let mut data: Value =
        serde_json::from_slice(&std::fs::read(root.join("input.json")).unwrap()).unwrap();
    data["content"][0]
        .as_array_mut()
        .unwrap()
        .push(super::incremental_source::doc(
            "článek",
            "r1",
            &"x".repeat(70 * 1024),
        ));
    data["members"][0]["users"][0]["email"] = json!("other@example.test");
    input(&root, data);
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
    check("a", "not_published").await;
    publish(&commit);
    check("článek", "quarantined").await;
    check("missing", "unknown").await;
    check("test://článek", "unknown").await;
    fyrr_core::clock::advance(std::time::Duration::from_secs(20 * 60)).unwrap();
    check("a", "unknown").await;
    assert_eq!(
        super::hosts::command(&commit, &["writer", "document", "list"]),
        json!([{"source_id":"incremental","root_id":"a"}])
    );
    super::hosts::command(
        &commit,
        &["writer", "document", "show", "--url", "test://a"],
    );
    check("a", "account_not_linked").await;
    directory.links.push(AccountLink {
        source: "incremental".into(),
        user: principal_hash(config, "key", "u"),
        principal: directory.users[0].key.clone(),
    });
    pulled(&commit, &directory);
    check("test://a", "visible").await;
    super::hosts::command(
        &commit,
        &["writer", "document", "hide", "--url", "test://a"],
    );
    check("test://a", "unknown").await;
    super::hosts::command(
        &commit,
        &["writer", "document", "show", "--url", "test://a"],
    );
    input(
        &root,
        json!({"epoch":2,"permissions":[[{"id":"a","revision":"p2","readers":[]}]],
        "members":[{"users":[{"id":"u","active":true}],"groups":[{"id":"group","members":[]}]}]}),
    );
    worker_sync(
        &worker,
        &["incremental", "--kind", "permissions", "--kind", "members"],
    );
    publish(&commit);
    check("a", "no_source_readers").await;
    check("b", "not_in_group").await;
    let (without_source, _) = writer.split_once("[[sources]]\nid='incremental'").unwrap();
    std::fs::write(&observed, without_source).unwrap();
    check("a", "unknown").await;

    // A closed write API has no permissions sync to fill in omitted readers.
    let (api, root, writer) = super::write_service::started("").await;
    super::write_service::embed(&root, &["private note"]);
    let write = json!({"upserts":[{"id":"note","text":"private note"}]});
    let (status, body) = writer
        .post(super::write_service::WRITE_KEY, "dense-fixture", &write)
        .await;
    assert_eq!(status, 200, "{body}");
    drop(writer);
    let config = fyrr_core::config::load(&api).unwrap().config;
    let person = config.identity.stdio_user.as_deref().unwrap();
    let mut directory = snapshot(&config, "scim");
    directory.users.push(user(&config, person));
    pulled(&api, &directory);
    let report = super::hosts::command(
        &api,
        &[
            "writer",
            "explain",
            "--person",
            person,
            "--source",
            "_api",
            "--root-id",
            "note",
        ],
    );
    let fetched = super::mcp::body(
        Mcp::open(&api).call("fetch", json!({"source_id":"_api","root_id":"note"})),
    );
    assert_eq!(
        report["publication_id"],
        fetched["metadata"]["publication_id"]
    );
    assert_eq!(fetched["documents"], json!([]));
    assert_eq!(report["reason"], "no_readers", "{report}");
    assert!(report["next"].as_str().unwrap().contains("readers"));
}

/// The same source account over each directory. It has no unique verified
/// match here, so only a link can grant it access.
async fn file_links(commit: &Path, directory: &DirectorySnapshot, client: &mut Mcp) {
    use std::fs::{read_to_string, write};
    let file = commit.with_file_name("účty lidí.json");
    let path = commit.with_file_name("links.toml");
    let link = json!({"source":"incremental","account":"u","person":"fixture@example.test"});
    let other = json!({"person":"jiný@example.test","source":"incremental","account":"u"});
    let enabled = Arc::new(AtomicBool::new(true));
    let active = enabled.clone();
    let api = axum::Router::new().fallback(move |uri: axum::http::Uri| {
        let enabled = active.load(Ordering::SeqCst);
        async move {
            axum::Json(match uri.path().strip_prefix("/admin/realms/test/").unwrap() {
                "users/count" | "groups/count" => json!(1),
                "users" => json!([{"id":"id","email":"fixture@example.test","emailVerified":true,"enabled":enabled}]),
                "groups" => json!([{"id":"g"}]),
                "groups/g/children" => json!([]),
                "users/id/groups" if enabled => json!([{"id":"g"}]),
                "users/id/groups" => json!([]),
                "users/id/groups/count" => json!(usize::from(enabled)),
                other => panic!("{other}"),
            })
        }
    });
    let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = socket.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(socket, api).await.unwrap() });
    let pull_links = |path: &Path, ok: bool| {
        let out = host_command(path)
            .env("TEST_TOKEN", "fixture-token")
            .args(["writer", "sync", "--directory"])
            .output()
            .unwrap();
        assert_eq!(out.status.success(), ok, "{}", report(&out));
        if !ok {
            assert!(
                report(&out).contains("directory_links_invalid"),
                "{}",
                report(&out)
            );
        }
    };
    let run = |ok| pull_links(&path, ok);
    let hits = |client: &mut Mcp| {
        fixture_hits(client)["structuredContent"]["hits"]
            .as_array()
            .unwrap()
            .len()
    };
    for kind in ["scim", "snapshot", "keycloak"] {
        let mut text = if kind == "snapshot" {
            read_to_string(super::directory::snapshot_config(commit, directory)).unwrap()
        } else {
            let provider = if kind == "scim" {
                "issuer='https://issuer.one'".into()
            } else {
                format!("endpoint='http://{addr}'\nrealm='test'")
            };
            format!(
                "{}\n[identity.directory]\nprovider='{kind}'\n{provider}\ncredentials={{env='TEST_TOKEN'}}\nverified_domains=['example.test']\n",
                read_to_string(commit).unwrap()
            )
        };
        text.push_str(&format!("links_file='{}'\n", file.display()));
        if kind != "scim" {
            // A first pull, also after a copy, must not assume an empty file.
            use super::namespaces::{copied, elsewhere, storage_of};
            let (worker, fresh, root) = super::incremental_source::fixture_host_at(
                8,
                false,
                "dense-fixture",
                setup_sized(Backend::Local, 8),
            );
            publish_initial(&worker, &fresh, &root);
            let settings = text.split_once("[identity.directory]").unwrap().1;
            write(
                &fresh,
                format!(
                    "{}\n[identity.directory]{settings}",
                    read_to_string(&fresh).unwrap()
                ),
            )
            .unwrap();
            let restored = elsewhere(&fresh, "restored", None);
            for target in [&fresh, &restored] {
                if target == &restored {
                    copied(&fresh, &restored);
                    assert!(artifact(target).await.1.closed().is_some());
                }
                let _ = std::fs::remove_file(&file);
                let before = artifact(target).await.0.identity;
                pull_links(target, false);
                assert_eq!(artifact(target).await.0.identity, before, "{kind}");
                write(&file, json!([link, other]).to_string()).unwrap();
                pull_links(target, true);
                assert_eq!(published(target).await.links.len(), 2);
                if target == &fresh {
                    assert_eq!(hits(&mut Mcp::open(&worker)), 0);
                }
            }
            std::fs::remove_dir_all(storage_of(&restored)).unwrap();
        }
        write(&path, text).unwrap();
        for (rows, expected) in [
            (json!([link]), 2),
            (json!([]), 0),
            (json!([link, other]), 0),
            (json!([link]), 2),
        ] {
            write(&file, rows.to_string()).unwrap();
            run(true);
            assert_eq!(hits(client), expected, "{kind}");
        }
        let before = published(commit).await;
        assert_eq!(before.links.len(), 1);
        assert!(!before.groups[0].members.is_empty());
        std::fs::remove_file(&file).unwrap();
        run(false);
        assert_eq!(published(commit).await, before);
        write(&file, "[").unwrap();
        if kind != "scim" {
            enabled.store(false, Ordering::SeqCst);
            let mut revoked = directory.clone();
            revoked.users[0].active = false;
            revoked.groups[0].members.clear();
            super::directory::snapshot_config(commit, &revoked);
        }
        run(false);
        let after = published(commit).await;
        assert_eq!(after.links, before.links);
        if kind != "scim" {
            assert!(!after.users[0].active && after.groups[0].members.is_empty());
            assert!(artifact(commit).await.1.principals.is_empty());
            enabled.store(true, Ordering::SeqCst);
            super::directory::snapshot_config(commit, directory);
        }
        if kind != "scim" {
            // No re-enable or membership addition under the previous links.
            run(false);
            assert!(artifact(commit).await.1.principals.is_empty());
            let generation = artifact(commit).await.0.identity.generation;
            let unrelated =
                json!({"source":"incremental","account":"other","person":"fixture@example.test"});
            write(&file, json!(vec![unrelated; 20_000]).to_string()).unwrap();
            if kind == "snapshot" {
                // Interrupt just after the first head publication. It must
                // already carry both the re-enable and the link removal.
                use super::boundary::{RequestGate, proxied, proxy_at_boundary};
                let sealed = AtomicBool::new(false);
                let (gate, hook) = RequestGate::new(move |request, _, after| {
                    if after && request.starts_with("PUT ") && request.contains("/directory/") {
                        sealed.store(true, Ordering::SeqCst);
                    }
                    after
                        && request.starts_with("PUT ")
                        && request.contains("/head.json")
                        && sealed.load(Ordering::SeqCst)
                });
                let (proxy, _guard) = proxy_at_boundary(
                    std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap(),
                    Arc::default(),
                    hook,
                );
                let gate = gate;
                let mut child = host_command(&proxied(&path, &proxy))
                    .args(["writer", "sync", "--directory"])
                    .spawn()
                    .unwrap();
                gate.entered();
                child.kill().unwrap();
                gate.release();
                child.wait().unwrap();
                fyrr_core::clock::advance(
                    fyrr_core::limits::LEASE_TTL + std::time::Duration::from_secs(1),
                )
                .unwrap();
            } else {
                run(true);
            }
            assert_eq!(artifact(commit).await.0.identity.generation, generation + 1);
            assert_eq!(published(commit).await.links.len(), 20_000);
            assert_eq!(hits(client), 0);
        }
        write(&file, "[]").unwrap();
        run(true);
        assert!(published(commit).await.links.is_empty());
        assert_eq!(hits(client), 0);
    }
    server.abort();
    let output = Command::new("script")
        .args([
            "-qec",
            "exec \"$FYRR\" --config \"$CONFIG\" writer unlinked-accounts",
            "/dev/null",
        ])
        .env("FYRR", crate::common::binary())
        .env("CONFIG", &path)
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", report(&output));
    assert_eq!(
        String::from_utf8_lossy(&output.stdout)
            .lines()
            .find_map(|line| serde_json::from_str::<Value>(line).ok()),
        Some(json!([{"source":"incremental","account":"u"}])),
        "{}",
        report(&output)
    );
    // Removing an explicit override restores the unique verified match.
    let mut unique = directory.clone();
    unique.users.pop();
    let config = super::directory::snapshot_config(commit, &unique);
    write(
        &path,
        format!(
            "{}links_file='{}'\n",
            read_to_string(config).unwrap(),
            file.display()
        ),
    )
    .unwrap();
    write(&file, json!([other]).to_string()).unwrap();
    run(true);
    assert_eq!(hits(client), 0);
    write(&file, "[]").unwrap();
    run(true);
    assert_eq!(hits(client), 2);

    // With no pushes, the SCIM service must still pick up edits.
    use super::scim::Service;
    use std::time::Duration;
    let root = commit.parent().unwrap();
    std::fs::copy(commit, &path).unwrap();
    drop(Service::start(&path, root).await);
    write(
        &path,
        read_to_string(&path).unwrap().replace_exactly(
            "sync_interval='5m'",
            &format!("sync_interval='250ms'\nlinks_file='{}'", file.display()),
            1,
        ),
    )
    .unwrap();
    let service = Service::start(&path, root).await;
    for (rows, count) in [(json!([other]), 0), (json!([]), 2)] {
        write(&file, rows.to_string()).unwrap();
        wait_until_async(
            "SCIM link refresh",
            Duration::from_secs(10),
            Duration::from_millis(100),
            async || {
                let n = hits(client);
                (n == count).then_some(()).ok_or(n)
            },
        )
        .await;
    }
    drop(service);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real writer/MCP and local storage; scripts/ci"]
async fn identity_alias_collision_link_revoke_and_idempotence_on_storage() {
    let (worker, commit, root) = fixture();
    initial(&root);
    let mut data: Value =
        serde_json::from_slice(&std::fs::read(root.join("input.json")).unwrap()).unwrap();
    data["members"][0]["users"][0]["email"] = json!("ALIAS@example.test");
    input(&root, data);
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
    let loaded = fyrr_core::config::load(&commit).unwrap();
    let config = &loaded.config;
    let mut directory = snapshot(config, "scim");
    let mut canonical = user(config, "fixture@example.test");
    canonical
        .aliases
        .push(principal_hash(config, "key", "alias@example.test"));
    canonical.subjects.push(
        fyrr_writer::directory::subject_key(config, "https://issuer.example", "subject-canary")
            .unwrap(),
    );
    directory.users.push(canonical.clone());
    let child = principal_hash(config, "tok", "grp:operator-child");
    let parent = principal_hash(config, "tok", "grp:operator-parent");
    directory.groups = vec![
        DirectoryGroup {
            token: child.clone(),
            members: vec![canonical.key.clone(), parent.clone()],
        },
        DirectoryGroup {
            token: parent.clone(),
            members: vec![child],
        },
    ];
    let (before, _) = artifact(&commit).await;
    let mut wrong_namespace = directory.clone();
    wrong_namespace.namespace = "another-namespace".into();
    assert!(!pull(&commit, &wrong_namespace).status.success());
    assert_eq!(artifact(&commit).await.0.identity, before.identity);
    let mut client = Mcp::open(&worker);
    assert_eq!(
        fixture_hits(&mut client)["structuredContent"]["hits"]
            .as_array()
            .unwrap()
            .len(),
        0
    );
    // A file names no SCIM state: the pull drops it.
    directory.state = Some(DirectoryStatePointer {
        object: "directory/state-1-missing.json".into(),
        digest: format!("sha256:{}", "0".repeat(64)),
    });
    let receipt = pulled(&commit, &directory);
    assert_eq!(receipt["changed"], true);
    directory.state = None;
    assert_eq!(published(&commit).await.state, None);
    let (after, identity) = artifact(&commit).await;
    assert_eq!(
        after.content, before.content,
        "identity-only publication must not rewrite content"
    );
    assert_eq!(after.policy, before.policy);
    assert!(
        identity
            .inputs
            .iter()
            .flatten()
            .any(|input| input.kind == IdentityInputKind::Directory)
    );
    assert_eq!(identity.subjects.len(), 1);
    assert_eq!(
        identity.principals[0].groups.len(),
        4,
        "two directory and two source groups"
    );
    assert_eq!(
        fixture_hits(&mut client)["structuredContent"]["hits"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    assert_eq!(pulled(&commit, &directory)["changed"], false);
    let (retry, _) = artifact(&commit).await;
    assert_eq!(retry.identity, after.identity);
    publish(&commit);
    let (rebuilt, rebuilt_identity) = artifact(&commit).await;
    assert_eq!(rebuilt.identity, after.identity);
    assert_eq!(identity, rebuilt_identity);
    let original = directory.clone();
    let mut conflicting = directory.clone();
    conflicting.users[0].active = false;
    conflicting.built_at = published(&commit).await.built_at;
    assert_eq!(
        publish_held(&commit, &conflicting).await,
        Err(fyrr_writer::WriterError::DirectorySnapshotStale),
        "a conflicting replay cannot replace a published input"
    );
    // An inactive alias owner still makes the match ambiguous.
    let mut collision = user(config, "inactive@example.test");
    collision.active = false;
    collision.aliases = canonical.aliases.clone();
    directory.users.push(collision);
    pulled(&commit, &directory);
    assert_eq!(
        fixture_hits(&mut client)["structuredContent"]["hits"]
            .as_array()
            .unwrap()
            .len(),
        0
    );
    file_links(&commit, &directory, &mut client).await;
    directory.links.push(AccountLink {
        source: "incremental".into(),
        user: principal_hash(config, "key", "u"),
        principal: canonical.key.clone(),
    });
    pulled(&commit, &directory);
    assert_eq!(
        fixture_hits(&mut client)["structuredContent"]["hits"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    directory.links.push(AccountLink {
        source: "incremental".into(),
        user: principal_hash(config, "key", "u"),
        principal: directory.users[1].key.clone(),
    });
    pulled(&commit, &directory);
    assert_eq!(
        fixture_hits(&mut client)["structuredContent"]["hits"]
            .as_array()
            .unwrap()
            .len(),
        0
    );
    assert_eq!(
        publish_held(&commit, &original).await,
        Err(fyrr_writer::WriterError::DirectorySnapshotStale),
        "stale directory cannot restore grants"
    );
    directory.users[0].active = false;
    pulled(&commit, &directory);
    assert_eq!(
        fixture_hits(&mut client)["structuredContent"]["code"],
        "authorization_unavailable"
    );
    let (_, revoked) = artifact(&commit).await;
    assert!(revoked.subjects.is_empty() && revoked.principals.is_empty());
    let bytes = write_contract(&revoked);
    assert!(!String::from_utf8(bytes).unwrap().contains("example.test"));

    // A file of a newer minor is stored as what this build knows of it, and the
    // next pull is not refused because of it.
    directory.schema_version.minor += 1;
    directory.users[0].active = true;
    pulled(&commit, &directory);
    directory.users[0].active = false;
    pulled(&commit, &directory);
    let version = <DirectorySnapshot as fyrr_core::Contract>::VERSION;
    assert_eq!(published(&commit).await.schema_version, version);
    // A snapshot that a newer release stored is not replaced.
    let (mut head, mut identity) = artifact(&commit).await;
    let (store, root) = fyrr_storage::namespace_store(config).unwrap();
    let mut newer = serde_json::to_value(published(&commit).await).unwrap();
    newer["schema_version"] = format!("{}.{}", version.major, version.minor + 1).into();
    newer["of_a_newer_release"] = json!({"kept": true});
    for input in identity.inputs.iter_mut().flatten() {
        if input.kind == IdentityInputKind::Directory {
            input.object = "directory/newer.json".into();
            input.digest = digest(&serde_json::to_vec_pretty(&newer).unwrap());
        }
    }
    let path = object_store::path::Path::from(format!("{root}/directory/newer.json"));
    fyrr_writer::secrets::put(
        config,
        store.as_ref(),
        &path,
        &newer,
        fyrr_writer::secrets::SEAL_MAX,
    )
    .await
    .unwrap();
    head.identity.object = "identity/newer.json".into();
    head.identity.digest = digest(&write_contract(&identity));
    let path = object_store::path::Path::from(format!("{root}/{}", head.identity.object));
    fyrr_writer::prepare::put_immutable(store.as_ref(), &path, &identity)
        .await
        .unwrap();
    write_head(store.as_ref(), &root, &head).await;
    directory.users[0].active = true;
    let refused = pull(&commit, &directory);
    assert!(!refused.status.success());
    assert!(report(&refused).contains("newer_release_required"));
    let idle = host_command(&commit)
        .args(["writer", "commit"])
        .output()
        .unwrap();
    assert!(report(&idle).contains("newer_release_required"));
    assert_eq!(artifact(&commit).await.0.identity, head.identity);
}

#[tokio::test]
#[ignore = "real writer/MCP and local storage; scripts/ci"]
async fn identity_large_grants_are_complete_and_over_limit_is_subject_local_on_storage() {
    let (worker, commit, root) = fixture();
    for path in [&worker, &commit] {
        let text = std::fs::read_to_string(path).unwrap().replace_exactly(
            "stdio_readers = [\"grp:allow\"]",
            "stdio_readers = []",
            1,
        );
        std::fs::write(path, text).unwrap();
    }
    let loaded = fyrr_core::config::load(&commit).unwrap();
    let config = &loaded.config;
    let mut directory = snapshot(config, "scim");
    let large = user(config, "fixture@example.test");
    let other = user(config, "other@example.test");
    directory.users = vec![large.clone(), other.clone()];
    for size in [
        1,
        1000,
        5000,
        config.identity.max_tokens_per_user as usize + 1,
    ] {
        directory.groups = (0..size - 1)
            .map(|i| DirectoryGroup {
                token: principal_hash(config, "tok", &format!("grp:large-{i}")),
                members: vec![large.key.clone()],
            })
            .collect();
        directory.groups.push(DirectoryGroup {
            token: principal_hash(config, "tok", "grp:allow"),
            members: vec![other.key.clone()],
        });
        let receipt = measured_publication(&commit, &root, &directory);
        let (_, identity) = artifact(&commit).await;
        let principal = identity
            .principals
            .iter()
            .find(|p| p.key == large.key)
            .unwrap();
        assert_eq!(
            principal.tokens.len(),
            size,
            "never truncate an oversized grant set"
        );
        assert_eq!(principal.groups.len(), size - 1);
        let check = host_command(&worker)
            .args(["reader", "check"])
            .output()
            .unwrap();
        assert_eq!(
            check.status.success(),
            size <= config.identity.max_tokens_per_user as usize
        );
        if size > config.identity.max_tokens_per_user as usize {
            assert_eq!(receipt["over_limit_subjects"], 1);
            assert!(String::from_utf8_lossy(&check.stderr).contains("authorization_unavailable"));
        }
    }
    let other_config = root.join("other-reader.toml");
    std::fs::write(
        &other_config,
        std::fs::read_to_string(&worker).unwrap().replace_exactly(
            "fixture@example.test",
            "other@example.test",
            1,
        ),
    )
    .unwrap();
    let mut client = Mcp::open(&other_config);
    let result = client.call("search", json!({"query":"fixture query","limit":5}));
    assert_eq!(result["isError"], false);
    assert!(
        !result["structuredContent"]["hits"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    let (head, identity) = artifact(&commit).await;
    assert!(identity.directory);
    assert!(
        identity
            .inputs
            .iter()
            .flatten()
            .any(|i| i.kind == IdentityInputKind::Directory)
    );
    let lease = fyrr_writer::lease::LeaseGuard::acquire(config)
        .await
        .unwrap();
    let busy = pull(&commit, &directory);
    assert_eq!(busy.status.code(), Some(75));
    lease.release().await.unwrap();
    let (unchanged, _) = artifact(&commit).await;
    assert_eq!(head.identity, unchanged.identity);
}

#[tokio::test]
#[ignore = "real writer/MCP and local storage; scripts/ci"]
async fn identity_email_evidence_and_cross_issuer_bindings_on_storage() {
    let (worker, commit, root) = fixture();
    initial(&root);
    let mut data: Value =
        serde_json::from_slice(&std::fs::read(root.join("input.json")).unwrap()).unwrap();
    data["members"][0]["users"][0]
        .as_object_mut()
        .unwrap()
        .remove("email_verification");
    input(&root, data.clone());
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
    let loaded = fyrr_core::config::load(&commit).unwrap();
    let config = &loaded.config;
    let mut directory = snapshot(config, "scim");
    let mut first = user(config, "fixture@example.test");
    let mut second = user(config, "second@example.test");
    let issuer_a =
        fyrr_writer::directory::subject_key(config, "https://issuer-a.example", "same-subject")
            .unwrap();
    let issuer_b =
        fyrr_writer::directory::subject_key(config, "https://issuer-b.example", "same-subject")
            .unwrap();
    assert_ne!(issuer_a, issuer_b);
    first.subjects.push(issuer_a.clone());
    second.subjects.push(issuer_b.clone());
    directory.users = vec![first.clone(), second.clone()];
    pulled(&commit, &directory);
    let (_, identity) = artifact(&commit).await;
    assert!(
        identity
            .subjects
            .iter()
            .any(|s| s.subject == issuer_a && s.principal == first.key)
    );
    assert!(
        identity
            .subjects
            .iter()
            .any(|s| s.subject == issuer_b && s.principal == second.key)
    );
    let mut client = Mcp::open(&worker);
    let count = |client: &mut Mcp| {
        fixture_hits(client)["structuredContent"]["hits"]
            .as_array()
            .unwrap()
            .len()
    };
    assert_eq!(
        count(&mut client),
        0,
        "missing verification evidence must deny matching email"
    );
    for (epoch, evidence, expected) in [
        (2, "verified_corporate", 2),
        (3, "unverified", 0),
        (4, "verified_personal", 0),
    ] {
        data["epoch"] = json!(epoch);
        data["members"][0]["users"][0]["email_verification"] = json!(evidence);
        input(&root, data.clone());
        worker_sync(&worker, &["incremental", "--kind", "members"]);
        publish(&commit);
        assert_eq!(count(&mut client), expected, "email evidence: {evidence}");
    }
    directory.links.push(AccountLink {
        source: "incremental".into(),
        user: principal_hash(config, "key", "u"),
        principal: first.key.clone(),
    });
    // A collision within one issuer denies that binding; the other issuer remains independent.
    directory.users[1].subjects.push(issuer_a.clone());
    pulled(&commit, &directory);
    let (_, identity) = artifact(&commit).await;
    assert!(!identity.subjects.iter().any(|s| s.subject == issuer_a));
    assert!(
        identity
            .subjects
            .iter()
            .any(|s| s.subject == issuer_b && s.principal == second.key)
    );
    assert_eq!(
        count(&mut client),
        2,
        "explicit link permits personal email"
    );
    data["epoch"] = json!(5);
    data["members"][0]["users"][0]["email_verification"] = json!("unverified");
    input(&root, data);
    worker_sync(&worker, &["incremental", "--kind", "members"]);
    publish(&commit);
    assert_eq!(
        count(&mut client),
        2,
        "explicit link permits unverified email"
    );
}

#[tokio::test]
#[ignore = "slow real storage and RustFS; scripts/ci"]
async fn identity_directory_keeps_lease_alive_during_slow_storage_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    let loaded = fyrr_core::config::load(&commit).unwrap();
    let mut directory = snapshot(&loaded.config, "scim");
    directory
        .users
        .push(user(&loaded.config, "fixture@example.test"));
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    let delayed = Arc::new(AtomicBool::new(false));
    let delay = delayed.clone();
    let renewals = Arc::new(AtomicUsize::new(0));
    let writes = renewals.clone();
    let stop = Arc::new(AtomicBool::new(false));
    let hook: super::boundary::BoundaryHook = Arc::new(move |request, _, after| {
        if !after
            && request.starts_with("GET ")
            && request.contains("/identity/")
            && !delay.swap(true, Ordering::Relaxed)
        {
            std::thread::sleep(std::time::Duration::from_secs(5));
        }
        if !after && request.starts_with("PUT ") && request.contains("head.json") {
            writes.fetch_add(1, Ordering::Relaxed);
        }
        false
    });
    let (proxy, thread) = super::boundary::proxy_at_boundary(endpoint.clone(), stop.clone(), hook);
    let proxied = root.join("slow-directory.toml");
    std::fs::write(
        &proxied,
        std::fs::read_to_string(&commit)
            .unwrap()
            .replace_exactly(&endpoint, &proxy, 1)
            .replace_exactly("[reader]", "# fyrr-test-lease-ttl = 3s\n[reader]", 1),
    )
    .unwrap();
    let (before, _) = artifact(&commit).await;
    let result = pull(&proxied, &directory);
    stop.store(true, Ordering::Relaxed);
    drop(thread);
    assert!(
        delayed.load(Ordering::Relaxed),
        "slow storage boundary exercised"
    );
    assert!(result.status.success(), "{}", report(&result));
    assert!(
        renewals.load(Ordering::Relaxed) >= 5,
        "acquire, renewal, publish and release writes"
    );
    let (after, _) = artifact(&commit).await;
    assert!(after.identity.generation > before.identity.generation);
    assert_eq!(after.content, before.content);
    assert_eq!(after.policy, before.policy);
    assert_eq!(pulled(&commit, &directory)["changed"], false);
}

/// Storing a credential again with the value it holds reads its object once:
/// one GET and no HEAD, and nothing is written. Another value replaces it.
#[tokio::test]
#[ignore = "real writer executable on local storage; scripts/ci"]
#[allow(clippy::print_stderr)]
async fn a_repeated_credential_is_read_once_on_storage() {
    let (config, root) = setup_sized(Backend::Local, 0);
    success(&config, &["writer", "namespace", "create"]);
    let value = format!(
        "credential-{}-{}",
        std::process::id(),
        fyrr_core::clock::now()
    );
    let store = |log: &Path, value: &str| -> Value {
        let output = host_command(&config)
            .args(["writer", "credential", "--name", "audit", "--from-env"])
            .arg("FYRR_TEST_CREDENTIAL")
            .env("FYRR_TEST_CREDENTIAL", value)
            .env("FYRR_OBJECT_STORE_DIAGNOSTICS", log)
            .output()
            .unwrap();
        assert!(output.status.success(), "{}", report(&output));
        serde_json::from_slice(&output.stdout).unwrap()
    };
    assert_eq!(store(&root.join("first.jsonl"), &value)["changed"], true);
    let log = root.join("second.jsonl");
    assert_eq!(store(&log, &value)["changed"], false);
    let other = format!("{value}-replaced");
    assert_eq!(store(&root.join("third.jsonl"), &other)["changed"], true);
    assert_eq!(store(&root.join("fourth.jsonl"), &other)["changed"], false);
    let loaded = fyrr_core::config::load(&config).unwrap().config;
    let (_, namespace) = fyrr_storage::namespace_store(&loaded).unwrap();
    let name = fyrr_core::limits::digest(b"audit");
    let path = format!("{namespace}/credentials/{}.json", &name[7..]);
    let key = fyrr_core::limits::digest(path.as_bytes());
    let mut requests = std::collections::BTreeMap::<String, usize>::new();
    let mut methods = std::collections::BTreeMap::<String, usize>::new();
    for line in std::fs::read_to_string(&log).unwrap().lines() {
        let record: Value = serde_json::from_str(line).unwrap();
        let method = record["method"].as_str().unwrap().to_owned();
        if record["key_sha256"] == key[7..] {
            *requests.entry(method.clone()).or_default() += 1;
        }
        *methods.entry(method).or_default() += 1;
    }
    eprintln!("repeated credential: {requests:?} of its object; operations {methods:?}");
    assert_eq!(
        requests,
        [("GET".to_owned(), 1)].into(),
        "operations {methods:?}"
    );
}

/// `writer credential --name audit` of `value`.
fn credential(config: &Path, value: &str) -> Command {
    let mut command = host_command(config);
    command
        .args(["writer", "credential", "--name", "audit", "--from-env"])
        .arg("FYRR_TEST_CREDENTIAL")
        .env("FYRR_TEST_CREDENTIAL", value);
    command
}

/// The stored record of the credential `audit`.
async fn stored_credential(config: &Path) -> Vec<u8> {
    let loaded = fyrr_core::config::load(config).unwrap().config;
    let (store, namespace) = fyrr_storage::namespace_store(&loaded).unwrap();
    let name = fyrr_core::limits::digest(b"audit");
    let path = format!("{namespace}/credentials/{}.json", &name[7..]);
    let object = store.get(&path.as_str().into()).await.unwrap();
    object.bytes().await.unwrap().to_vec()
}

/// `config` with its storage behind `proxy`, written beside it as `name`.
fn behind(config: &Path, proxy: &str, name: &str) -> PathBuf {
    let path = config.parent().unwrap().join(name);
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    let text = std::fs::read_to_string(config).unwrap();
    std::fs::write(&path, text.replace_exactly(&endpoint, proxy, 1)).unwrap();
    path
}

/// A writer that read a credential, then lost its lease before it wrote the
/// new value, writes nothing over the value the next holder stored: its write
/// is refused with `lease_lost`, and the later value stays.
async fn a_stale_credential_write_keeps_the_later_value(backend: Backend) {
    use super::boundary::{RequestGate, proxied, proxy_at_boundary};
    use std::time::Duration;
    let (config, _root) = setup_sized(backend, 0);
    success(&config, &["writer", "namespace", "create"]);
    let first = credential(&config, "first").output().unwrap();
    assert!(first.status.success(), "{}", report(&first));
    // Writer A is held at its write of the credential, after its lease check.
    let (gate, hook) = RequestGate::new(|request, _, after| {
        !after && request.starts_with("PUT ") && request.contains("/credentials/")
    });
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    let (proxy, _guard) = proxy_at_boundary(endpoint, Arc::new(AtomicBool::new(false)), hook);
    let gate = gate; // Released before the proxy is joined.
    let stale = credential(&proxied(&config, &proxy), "stale")
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    gate.entered();
    let signal = |name: &str| {
        let pid = stale.id().to_string();
        assert!(
            Command::new("kill")
                .args([name, &pid])
                .status()
                .unwrap()
                .success()
        );
    };
    // No renewal while its lease runs out and writer B stores another value.
    signal("-STOP");
    fyrr_core::clock::advance(fyrr_core::limits::LEASE_TTL + Duration::from_secs(1)).unwrap();
    let later = credential(&config, "later").output().unwrap();
    assert!(later.status.success(), "{}", report(&later));
    let held = stored_credential(&config).await;
    signal("-CONT");
    gate.release();
    let stale = stale.wait_with_output().unwrap();
    assert!(!stale.status.success(), "{}", report(&stale));
    assert!(
        String::from_utf8_lossy(&stale.stderr).contains("lease_lost"),
        "{}",
        report(&stale)
    );
    assert_eq!(
        stored_credential(&config).await,
        held,
        "the stale write replaced the later value"
    );
    drop(gate);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real writer executables on local storage; scripts/ci"]
async fn a_stale_credential_write_keeps_the_later_value_on_local_storage() {
    a_stale_credential_write_keeps_the_later_value(Backend::Local).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real writer executables on the S3 fixture; scripts/ci"]
async fn a_stale_credential_write_keeps_the_later_value_on_real_s3() {
    a_stale_credential_write_keeps_the_later_value(Backend::S3).await;
}

/// A credential store whose write landed but whose reply was lost (a 502 the
/// client retries with the same condition, refused then) succeeds: the value
/// it read back is its own. For a new credential and for a changed one. Local
/// storage answers every write itself and retries none.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real writer executables on the S3 fixture; scripts/ci"]
async fn a_credential_whose_reply_was_lost_is_stored_on_real_s3() {
    use super::boundary::{proxied, proxy_transform};
    let (config, _root) = setup_sized(Backend::S3, 0);
    success(&config, &["writer", "namespace", "create"]);
    let lost = Arc::new(AtomicUsize::new(0));
    let transform = {
        let lost = lost.clone();
        Arc::new(move |request: &str, response: &mut Vec<u8>| {
            if request.starts_with("PUT ")
                && request.contains("/credentials/")
                && lost.fetch_add(1, Ordering::SeqCst) == 0
            {
                *response =
                    b"HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                        .to_vec();
            }
        })
    };
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    let (proxy, _guard) =
        proxy_transform(endpoint, Arc::new(AtomicBool::new(false)), transform, None);
    let replying = proxied(&config, &proxy);
    for value in ["first", "second"] {
        lost.store(0, Ordering::SeqCst);
        let stored = credential(&replying, value).output().unwrap();
        assert!(stored.status.success(), "{value}: {}", report(&stored));
        assert!(
            lost.load(Ordering::SeqCst) >= 2,
            "{value}: no reply was lost"
        );
        let stored: Value = serde_json::from_slice(&stored.stdout).unwrap();
        assert_eq!(stored["changed"], true, "{value}");
        let again = credential(&config, value).output().unwrap();
        assert!(again.status.success(), "{}", report(&again));
        let again: Value = serde_json::from_slice(&again.stdout).unwrap();
        assert_eq!(again["changed"], false, "{value} is stored");
    }
}

/// Writer A reads a credential and loses its lease before it writes; writer B
/// takes the lease and reads the same version. A's write lands first, then B's
/// is refused: B, which holds the lease, reads A's value and writes over it.
async fn the_holder_writes_over_a_stale_write_that_landed_first(backend: Backend) {
    use super::boundary::{RequestGate, proxy_at_boundary};
    use std::time::Duration;
    let (config, _root) = setup_sized(backend, 0);
    success(&config, &["writer", "namespace", "create"]);
    let first = credential(&config, "first").output().unwrap();
    assert!(first.status.success(), "{}", report(&first));
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    let held = |name: &str| {
        let (gate, hook) = RequestGate::new(|request, _, after| {
            !after && request.starts_with("PUT ") && request.contains("/credentials/")
        });
        let (proxy, guard) =
            proxy_at_boundary(endpoint.clone(), Arc::new(AtomicBool::new(false)), hook);
        (gate, behind(&config, &proxy, name), guard)
    };
    let (stale_gate, stale_config, _stale_guard) = held("stale.toml");
    let (later_gate, later_config, _later_guard) = held("later.toml");
    let spawn = |config: &Path, value: &str| {
        credential(config, value)
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .unwrap()
    };
    let before = stored_credential(&config).await;
    let stale = spawn(&stale_config, "stale");
    stale_gate.entered();
    let signal = |name: &str| {
        let pid = stale.id().to_string();
        assert!(
            Command::new("kill")
                .args([name, &pid])
                .status()
                .unwrap()
                .success()
        );
    };
    signal("-STOP");
    fyrr_core::clock::advance(fyrr_core::limits::LEASE_TTL + Duration::from_secs(1)).unwrap();
    let later = spawn(&later_config, "later");
    later_gate.entered();
    signal("-CONT");
    stale_gate.release();
    let _ = stale.wait_with_output().unwrap();
    assert_ne!(
        stored_credential(&config).await,
        before,
        "the stale write did not land"
    );
    later_gate.release();
    let later = later.wait_with_output().unwrap();
    assert!(later.status.success(), "{}", report(&later));
    let again = credential(&config, "later").output().unwrap();
    assert!(again.status.success(), "{}", report(&again));
    let again: Value = serde_json::from_slice(&again.stdout).unwrap();
    assert_eq!(again["changed"], false, "the stale value stayed");
    drop((stale_gate, later_gate));
}

/// Writer A holds the lease by its own clock, but writer B's clock is ahead:
/// B takes the lease and stores another value while A waits at its write. A's
/// write is refused, and although its lease looks live to A, the stored head
/// names B: A writes nothing more, and B's value stays.
async fn a_writer_whose_clock_lags_writes_nothing_over_the_holder(backend: Backend) {
    use super::boundary::{RequestGate, proxy_at_boundary};
    use std::os::unix::fs::PermissionsExt;
    let (config, root) = setup_sized(backend, 0);
    success(&config, &["writer", "namespace", "create"]);
    let first = credential(&config, "first").output().unwrap();
    assert!(first.status.success(), "{}", report(&first));
    let (gate, hook) = RequestGate::new(|request, _, after| {
        !after && request.starts_with("PUT ") && request.contains("/credentials/")
    });
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    let (proxy, _guard) = proxy_at_boundary(endpoint, Arc::new(AtomicBool::new(false)), hook);
    let gate = gate; // Released before the proxy is joined.
    let stale = credential(&behind(&config, &proxy, "lagging.toml"), "stale")
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    gate.entered();
    // B's clock is past A's lease; A's own clock and its renewals stay where they are.
    let shared = std::env::var_os("FYRR_TEST_CLOCK_FILE").unwrap();
    let offset: i64 = std::fs::read_to_string(shared)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    let ahead = root.join("clock-ahead");
    let skew = i64::try_from(fyrr_core::limits::LEASE_TTL.as_millis()).unwrap() + 1000;
    std::fs::write(&ahead, (offset + skew).to_string()).unwrap();
    std::fs::set_permissions(&ahead, std::fs::Permissions::from_mode(0o600)).unwrap();
    let later = credential(&config, "later")
        .env("FYRR_TEST_CLOCK_FILE", &ahead)
        .output()
        .unwrap();
    assert!(later.status.success(), "{}", report(&later));
    let held = stored_credential(&config).await;
    gate.release();
    let stale = stale.wait_with_output().unwrap();
    assert!(!stale.status.success(), "{}", report(&stale));
    assert!(
        String::from_utf8_lossy(&stale.stderr).contains("lease_lost"),
        "{}",
        report(&stale)
    );
    assert_eq!(
        stored_credential(&config).await,
        held,
        "the lagging writer replaced the holder's value"
    );
    drop(gate);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real writer executables on local storage; scripts/ci"]
async fn a_writer_whose_clock_lags_writes_nothing_over_the_holder_on_local_storage() {
    a_writer_whose_clock_lags_writes_nothing_over_the_holder(Backend::Local).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real writer executables on the S3 fixture; scripts/ci"]
async fn a_writer_whose_clock_lags_writes_nothing_over_the_holder_on_real_s3() {
    a_writer_whose_clock_lags_writes_nothing_over_the_holder(Backend::S3).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real writer executables on local storage; scripts/ci"]
async fn the_holder_writes_over_a_stale_write_that_landed_first_on_local_storage() {
    the_holder_writes_over_a_stale_write_that_landed_first(Backend::Local).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real writer executables on the S3 fixture; scripts/ci"]
async fn the_holder_writes_over_a_stale_write_that_landed_first_on_real_s3() {
    the_holder_writes_over_a_stale_write_that_landed_first(Backend::S3).await;
}
