//! All tools through independent stdio requests over the writer's real S3 publication
//! (the `local: tools` row; `scripts/ci-rows-for-paths` selects it for this file).
use super::http_reader::Reader;
use super::mcp::{Mcp, body, error, fixture, sync_fixture};
use super::write_service::{READ_KEY, WRITE_KEY, Writer, configure, embed, secret, vector};
use super::*;
use std::collections::BTreeSet;
use std::sync::atomic::Ordering;

fn writer_terminal(config: &Path, args: &[&str]) -> Vec<String> {
    let output = Command::new("python3")
        .args([
            "-c",
            "import os, pty, sys; sys.exit(os.waitstatus_to_exitcode(pty.spawn(sys.argv[1:])))",
        ])
        .env("FYRR_TEST_CONFLUENCE", "synthetic")
        .arg(common::binary())
        .arg("--config")
        .arg(config)
        .arg("writer")
        .args(args)
        .env("VIRTUAL_ENV", common::repo().join("connectors/.venv"))
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", report(&output));
    // The pseudo-terminal also captures the fixed-permissions warnings.
    String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .filter(|line| !line.starts_with("warning: "))
        .map(str::to_owned)
        .collect::<Vec<_>>()
}

#[test]
#[ignore = "real writer executable on local storage; scripts/ci"]
fn login_failures_in_writer_status_on_storage() {
    let chat = synthetic::Server::start("test_google_chat.py");
    let box_api = synthetic::Server::start("test_box.py");
    let dropbox = synthetic::Server::start("test_dropbox.py");
    let azure = synthetic::Server::start("test_azure_blob.py");
    let devops = synthetic::Server::start("test_azure_devops.py");
    let miro = synthetic::Server::start("test_miro.py");
    let salesforce = synthetic::Server::start("test_salesforce.py");
    let servicenow = synthetic::Server::start("test_servicenow.py");
    let zoom = synthetic::Server::start("test_zoom.py");
    let (config, root) = setup_sized(Backend::selected(), 0);
    embed(
        &root,
        &[
            "Přístup\n\ndéjà & 東京\n🦊",
            "Name: 東京 🦊",
            "Sticky note\n\nTým & 東京 🦊",
            "Výpadek\n\nDéjà & 東京",
            "Úvod #1?.MD\n\nPříručka 🦊",
            "Standup\n\nEva: Příliš\nžlutý\nYuki: 東京",
        ],
    );
    let source = format!(
        "[[sources]]\nid='chat'\ntype='google-chat'\n{}\nscope.space_id='AAAA'\n\
         settings.api_endpoint='{}'\nsettings.access_token={{env='FYRR_TEST_ACCESS'}}\n\
         [[sources]]\nid='box'\ntype='box'\n{}\nscope.folder_id='42'\n\
         settings.api_endpoint='{}'\nsettings.access_token={{env='FYRR_TEST_ACCESS'}}\n\
         [[sources]]\nid='dropbox'\ntype='dropbox'\n{}\nscope.folder_path='/Docs'\n\
         settings.api_endpoint='{}'\nsettings.access_token={{env='FYRR_TEST_ACCESS'}}\n\
         [[sources]]\nid='azure'\ntype='azure-blob'\n{}\nscope.container='team-docs'\nscope.prefix='tým/docs/'\n\
         settings.api_endpoint='{}'\nsettings.access_token={{env='FYRR_TEST_ACCESS'}}\n\
         [[sources]]\nid='devops'\ntype='azure-devops'\n{}\nscope.organization='fyrr'\nscope.project='Ops team'\nscope.work_item_ids=[42]\n\
         settings.api_endpoint='{}'\nsettings.personal_access_token={{env='FYRR_TEST_ACCESS'}}\n\
         [[sources]]\nid='miro'\ntype='miro'\n{}\nscope.board_id='abc='\n\
         settings.api_endpoint='{}'\nsettings.access_token={{env='FYRR_TEST_ACCESS'}}\n\
         [[sources]]\nid='sales'\ntype='salesforce'\n{}\nscope.object_name='Account'\nscope.record_ids=['001000000000000AAA']\nscope.fields=['Name']\n\
         settings.api_endpoint='{}'\nsettings.access_token={{env='FYRR_TEST_ACCESS'}}\n\
         [[sources]]\nid='support'\ntype='servicenow'\n{}\nscope.knowledge_base_id='aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa'\n\
         settings.api_endpoint='{}'\nsettings.access_token={{env='FYRR_TEST_ACCESS'}}\n\
         [[sources]]\nid='zoom'\ntype='zoom'\n{}\nscope.host_id='host1'\n\
         scope.from_date='2026-03-01'\nscope.to_date='2026-03-10'\n\
         settings.api_endpoint='{}'\nsettings.access_token={{env='FYRR_TEST_ACCESS'}}",
        synthetic::FIXED,
        chat.endpoint,
        synthetic::FIXED,
        box_api.endpoint,
        synthetic::FIXED,
        dropbox.endpoint,
        synthetic::FIXED,
        azure.endpoint,
        synthetic::FIXED,
        devops.endpoint,
        synthetic::FIXED,
        miro.endpoint,
        synthetic::FIXED,
        salesforce.endpoint,
        synthetic::FIXED,
        servicenow.endpoint,
        synthetic::FIXED,
        zoom.endpoint
    );
    let base = std::fs::read_to_string(&config).unwrap();
    std::fs::write(&config, format!("{base}\n{source}\n")).unwrap();
    hosts::command(&config, &["writer", "namespace", "create"]);
    for (id, token, cause, hint) in [
        (
            "box",
            "expired-marker",
            "box_token_refused",
            "refused authentication",
        ),
        (
            "dropbox",
            "expired-marker",
            "dropbox_token_refused",
            "refresh token",
        ),
        ("dropbox", "denied-marker", "http_failure", "denied access"),
        (
            "dropbox",
            "limited-marker",
            "rate_header_invalid",
            "rate limit",
        ),
        ("azure", "denied-marker", "http_failure", "denied access"),
        (
            "azure",
            "limited-marker",
            "rate_header_invalid",
            "rate limit",
        ),
        (
            "azure",
            "expired-marker",
            "azure_blob_token_refused",
            "Storage Blob Data Reader",
        ),
        (
            "devops",
            "bad token",
            "azure_devops_token_invalid",
            "settings.personal_access_token",
        ),
        ("devops", "denied-marker", "http_failure", "denied access"),
        (
            "devops",
            "limited-marker",
            "rate_header_invalid",
            "rate limit",
        ),
        (
            "devops",
            "expired-marker",
            "azure_devops_token_refused",
            "service principal",
        ),
        (
            "miro",
            "bad token",
            "miro_token_invalid",
            "settings.access_token",
        ),
        ("miro", "denied-marker", "http_failure", "denied access"),
        (
            "miro",
            "expired-marker",
            "miro_token_refused",
            "writer credential",
        ),
        ("sales", "denied-marker", "http_failure", "denied access"),
        (
            "sales",
            "limited-marker",
            "rate_header_invalid",
            "rate limit",
        ),
        (
            "sales",
            "expired-marker",
            "salesforce_token_refused",
            "Run As",
        ),
        ("support", "denied-marker", "http_failure", "denied access"),
        (
            "support",
            "limited-marker",
            "rate_header_invalid",
            "rate limit",
        ),
        (
            "support",
            "expired-marker",
            "servicenow_token_refused",
            "OAuth Application User",
        ),
        ("zoom", "denied-marker", "http_failure", "denied access"),
        (
            "zoom",
            "limited-marker",
            "rate_header_invalid",
            "rate limit",
        ),
        (
            "zoom",
            "expired-marker",
            "zoom_token_refused",
            "account ID, client ID, secret and required app scopes",
        ),
        ("box", "denied-marker", "http_failure", "denied access"),
        ("box", "limited-marker", "rate_header_invalid", "rate limit"),
        (
            "chat",
            "expired",
            "google_token_refused",
            "refused authentication",
        ),
        (
            "chat",
            "bad token",
            "google_chat_token_invalid",
            "settings.access_token",
        ),
    ] {
        let output = synthetic::sync(
            &config,
            id,
            ("FYRR_TEST_ACCESS", token),
            &["--kind", "content"],
        );
        assert_eq!(output.status.code(), Some(1), "{}", report(&output));
        let status = hosts::command(&config, &["writer", "status", "--sources", "--json"]);
        let failure = &status["sources"][id]["last_failure"];
        assert_eq!(failure["cause"], cause, "{failure}");
        assert!(
            failure["next"].as_str().unwrap().contains(hint),
            "{failure}"
        );
        if id != "chat" {
            let table = writer_terminal(&config, &["status", "--sources"]).join("\n");
            assert!(table.contains(cause) && table.contains(hint), "{table}");
            for text in [table, status.to_string(), report(&output)] {
                assert!(!text.contains(token) && !text.contains("response-marker"));
            }
        }
    }
    for id in ["zoom", "azure", "devops", "miro", "sales", "support"] {
        synthetic::synced(&synthetic::sync(
            &config,
            id,
            ("FYRR_TEST_ACCESS", "synthetic"),
            &["--kind", "content"],
        ));
        let status = hosts::command(&config, &["writer", "status", "--sources", "--json"]);
        assert!(status["sources"][id]["last_failure"].is_null());
    }
}

#[test]
#[ignore = "real writer executable on local storage; scripts/ci"]
fn s3_stored_credentials_on_storage() {
    let s3 = synthetic::Server::start("test_s3.py");
    let (config, root) = setup_sized(Backend::selected(), 0);
    embed(&root, &["Úvod #?%.MD\n\nŽluťoučký 🦊"]);
    let base = std::fs::read_to_string(&config).unwrap();
    let source = format!(
        r#"
[writer.credentials]
FYRR_S3_ACCESS_KEY_ID = "s3-key"
FYRR_S3_SECRET_ACCESS_KEY = "s3-secret"
FYRR_S3_SESSION_TOKEN = "s3-session"
[[sources]]
id = "bucket"
type = "s3"
{}
scope.bucket = "example"
scope.prefix = "Team +/"
settings.api_endpoint = "{}"
settings.access_key_id = {{ env = "FYRR_S3_ACCESS_KEY_ID" }}
settings.secret_access_key = {{ env = "FYRR_S3_SECRET_ACCESS_KEY" }}
settings.session_token = {{ env = "FYRR_S3_SESSION_TOKEN" }}
"#,
        synthetic::FIXED,
        s3.endpoint
    );
    std::fs::write(&config, format!("{base}\n{source}")).unwrap();
    hosts::command(&config, &["writer", "namespace", "create"]);
    for version in ["expired-marker", "fresh-marker"] {
        for (name, variable) in [
            ("s3-key", "FYRR_S3_ACCESS_KEY_ID"),
            ("s3-secret", "FYRR_S3_SECRET_ACCESS_KEY"),
            ("s3-session", "FYRR_S3_SESSION_TOKEN"),
        ] {
            let output = hosts::host_command(&config)
                .args([
                    "writer",
                    "credential",
                    "--name",
                    name,
                    "--from-env",
                    variable,
                ])
                .env(variable, format!("{version}-{name}"))
                .output()
                .unwrap();
            assert!(output.status.success(), "{}", report(&output));
        }
        let output = hosts::worker_command(&config)
            .args(["writer", "sync", "bucket", "--kind", "content"])
            .output()
            .unwrap();
        let status = hosts::command(&config, &["writer", "status", "--sources", "--json"]);
        let failure = &status["sources"]["bucket"]["last_failure"];
        if version == "expired-marker" {
            assert_eq!(output.status.code(), Some(1), "{}", report(&output));
            assert_eq!(failure["cause"], "s3_credentials_refused");
            assert!(failure["next"].as_str().unwrap().contains("AssumeRole"));
            let table = writer_terminal(&config, &["status", "--sources"]).join("\n");
            assert!(table.contains("s3_credentials_refused") && table.contains("AssumeRole"));
            for text in [table, status.to_string(), report(&output)] {
                assert!(!text.contains(version) && !text.contains("response-marker"));
            }
        } else {
            synthetic::synced(&output);
            assert!(failure.is_null());
        }
    }
}

#[tokio::test]
#[ignore = "real writer executable on local storage; scripts/ci"]
async fn miro_stored_tokens_and_published_access_on_storage() {
    use super::incremental_source::{publish, row_readers, source_rows};
    let miro = synthetic::Server::start("test_miro.py");
    let (config, root) = setup_sized(Backend::selected(), 0);
    embed(&root, &["Sticky note\n\nTým & 東京 🦊"]);
    let base = std::fs::read_to_string(&config).unwrap();
    let source = format!(
        r#"
[writer.credentials]
FYRR_MIRO_TOKEN = "miro-content"
FYRR_MIRO_ALICE_TOKEN = "miro-alice"
[[sources]]
id = "miro-planning"
type = "miro"
{}
scope.board_id = "abc="
settings.api_endpoint = "{}"
settings.access_token = {{ env = "FYRR_MIRO_TOKEN" }}
[[sources.settings.profiles]]
user_id = "alice"
access_token = {{ env = "FYRR_MIRO_ALICE_TOKEN" }}
[[sources.settings.profiles]]
user_id = "bob"
access_token = {{ env = "FYRR_TEST_BOB" }}
"#,
        synthetic::SYNC,
        miro.endpoint
    );
    std::fs::write(&config, format!("{base}\n{source}")).unwrap();
    hosts::command(&config, &["writer", "namespace", "create"]);
    let store = |name: &str, variable: &str, token: &str| {
        let output = hosts::host_command(&config)
            .args([
                "writer",
                "credential",
                "--name",
                name,
                "--from-env",
                variable,
            ])
            .env(variable, token)
            .output()
            .unwrap();
        assert!(output.status.success(), "{}", report(&output));
    };
    let id = "miro-planning";
    let sync =
        |kind: &str| synthetic::sync(&config, id, ("FYRR_TEST_BOB", "bob"), &["--kind", kind]);
    let failure = || {
        let status = hosts::command(&config, &["writer", "status", "--sources", "--json"]);
        status["sources"][id]["last_failure"].clone()
    };
    let loaded = fyrr_core::config::load(&config).unwrap();
    let hasher = fyrr_storage::Hasher::new(&loaded.config);
    let tokens = fyrr_writer::apply::SourceTokens::new(&loaded.config, &hasher, id);
    let readers = async || {
        publish(&config);
        row_readers(&source_rows(&config, id).await, "miro:abc=:123")
            .into_iter()
            .collect::<BTreeSet<_>>()
    };
    let alice = tokens.token("usr:profile:miro-planning:alice").unwrap();
    let bob = tokens.token("usr:profile:miro-planning:bob").unwrap();
    let both = BTreeSet::from([alice, bob.clone()]);
    store("miro-content", "FYRR_MIRO_TOKEN", "synthetic");
    store("miro-alice", "FYRR_MIRO_ALICE_TOKEN", "alice");
    synthetic::synced(&sync("content"));
    publish(&config);
    synthetic::synced(&sync("permissions"));
    assert_eq!(readers().await, both);

    store("miro-alice", "FYRR_MIRO_ALICE_TOKEN", "expires");
    synthetic::synced(&sync("permissions"));
    assert!(failure().is_null());
    let only_bob = BTreeSet::from([bob]);
    assert_eq!(readers().await, only_bob);

    // Replacing Alice's token cannot grant access on an incomplete primary scan.
    store("miro-alice", "FYRR_MIRO_ALICE_TOKEN", "alice");
    // The first page now contains a new note instead of the published one.
    store("miro-content", "FYRR_MIRO_TOKEN", "expires-primary");
    for kind in ["content", "permissions", "reconcile"] {
        let output = sync(kind);
        assert_eq!(output.status.code(), Some(1), "{}", report(&output));
        assert_eq!(failure()["cause"], "miro_token_refused");
        assert_eq!(readers().await, only_bob);
        assert!(row_readers(&source_rows(&config, id).await, "miro:abc=:456").is_empty());
    }
    store("miro-content", "FYRR_MIRO_TOKEN", "synthetic");
    synthetic::synced(&sync("reconcile"));
    assert!(failure().is_null());
    synthetic::synced(&sync("permissions"));
    assert_eq!(readers().await, both);
}

#[test]
#[ignore = "real writer executable on local storage; scripts/ci"]
fn tools_writer_diagnostics_on_storage() {
    let (config, _root, _) = fixture();
    let mut server = Mcp::spawn(
        super::hosts::worker_command(&config).args(["writer", "mcp"]),
        None,
    );
    server.send(json!({"jsonrpc":"2.0","id":9,"method":"tools/list"}));
    let list = server.read();
    assert_eq!(list["result"]["tools"].as_array().unwrap().len(), 3);
    for (name, args) in [
        (
            "writer_explain",
            json!({"person":"test","source":"allowed","root_id":"r0"}),
        ),
        ("writer_status", json!({"sync":true})),
        ("writer_sync", json!({})),
    ] {
        assert_eq!(server.call(name, args)["isError"], true);
    }
    let status = body(server.call("writer_status", json!({})));
    assert_eq!(status["sources"]["allowed"]["documents"], 11);
    assert!(status["sources"]["allowed"]["last_failure"].is_null());
    for marker in [
        "HIDDEN_LENGTH_AND_TEXT",
        "exactneedle",
        "hidden-label",
        "hidden-author",
        "lance_dataset",
    ] {
        assert!(!status.to_string().contains(marker));
    }
    server.finish(false);

    let loaded = fyrr_core::config::load(&config).unwrap();
    let directory = super::directory::snapshot(&loaded.config, "file");
    let snapshot = super::directory::snapshot_config(&config, &directory);
    let pull = || super::hosts::command(&snapshot, &["writer", "sync", "--directory"]);
    assert_eq!(pull()["changed"], true);
    let mut server = Mcp::spawn(
        super::hosts::worker_command(&snapshot).args(["writer", "mcp"]),
        None,
    );
    fyrr_core::clock::advance(std::time::Duration::from_secs(20 * 60)).unwrap();
    let old = body(server.call("writer_status", json!({})));
    assert!(
        old["directory"]["next"]
            .as_str()
            .unwrap()
            .contains("sync --directory")
    );
    assert_eq!(pull()["changed"], false);
    let fresh = body(server.call("writer_status", json!({})));
    assert_eq!(
        fresh["directory"]["last_read_at"],
        old["directory"]["last_read_at"]
    );
    assert_ne!(
        fresh["directory"]["last_pull_at"],
        old["directory"]["last_pull_at"]
    );
    assert!(fresh["directory"]["next"].is_null(), "{fresh}");
    for source in ["", "unknown"] {
        let result = server.call("writer_check", json!({"source":source}));
        assert_eq!(result["isError"], true);
        assert!(
            result["structuredContent"]["next"]
                .as_str()
                .unwrap()
                .contains("writer_status")
        );
    }
}

/// What the reader signs a cursor of the published namespace with.
async fn cursor_signature(config: &Path, payload: &str) -> String {
    let incarnation = super::hosts::publication(config).await.1.incarnation;
    let loaded = fyrr_core::config::load(config).unwrap();
    fyrr_storage::hash_principal(
        &loaded.config,
        "cursor",
        &format!("fyrr-fetch-2:{incarnation}:{payload}"),
    )
    .unwrap()[7..]
        .to_owned()
}

fn change_document(config: &Path, action: &str, source: &str, root: &str) -> Value {
    let args = [
        "writer",
        "document",
        action,
        "--source",
        source,
        "--root-id",
        root,
    ];
    super::hosts::command(config, &args)
}

#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
#[allow(clippy::print_stderr)]
async fn tools_fetch_filters_windows_and_cursors_on_storage() {
    let (config, root, text) = fixture();
    let mut client = Mcp::open(&config);
    let counts = body(client.call("list_filters", json!({})));
    assert!(counts.get("sources").is_none());
    assert!(
        counts["metadata"]["telemetry"]["stage_s3_requests"]
            .get("source_reads")
            .is_none()
    );
    let sources = || json!({"include_sources":true});
    let fresh = body(client.call("list_filters", sources()));
    let reported = || {
        let status = super::hosts::command(&config, &["writer", "status", "--sources"]);
        let at = &status["sources"]["allowed"]["last_read_at"];
        fyrr_core::mcp::McpTime(serde_json::from_value(at.clone()).unwrap()).to_string()
    };
    let first = reported();
    assert_eq!(fresh["sources"]["last_read_at"], json!({"allowed":first}));
    assert_eq!(
        fresh["metadata"]["telemetry"]["stage_s3_requests"]["source_reads"],
        1
    );
    assert_eq!(
        fresh["metadata"]["committed_at"],
        counts["metadata"]["committed_at"]
    );
    // Another completed read advances the cursor without a publication.
    fyrr_core::clock::advance(std::time::Duration::from_secs(5)).unwrap();
    super::hosts::worker_sync(&config, &["allowed", "--kind", "content"]);
    let next = body(client.call("list_filters", sources()));
    let second = reported();
    assert_ne!(first, second);
    assert_eq!(next["sources"]["last_read_at"], json!({"allowed":second}));
    assert_eq!(
        next["metadata"]["publication_id"],
        fresh["metadata"]["publication_id"]
    );
    // A missing or malformed cursor cannot supply a read time.
    let cursor = super::write_service::storage(&config).join("cursors/allowed-content.json");
    let saved = std::fs::read(&cursor).unwrap();
    let moved = cursor.with_extension("saved");
    std::fs::rename(&cursor, &moved).unwrap();
    let missing = body(client.call("list_filters", sources()));
    assert_eq!(missing["sources"]["last_read_at"], json!({"allowed":null}));
    std::fs::rename(&moved, &cursor).unwrap();
    std::fs::write(&cursor, b"{}").unwrap();
    let damaged = body(client.call("list_filters", sources()));
    assert_eq!(damaged["sources"]["last_read_at"], json!({"allowed":null}));
    std::fs::write(&cursor, saved).unwrap();
    assert_eq!(
        counts["projects"]["values"],
        json!([{"value":"public-project","count":8}])
    );
    assert_eq!(
        counts["source_types"]["values"],
        json!([{"value":"test.doc","count":10}])
    );
    let labels = counts["attributes"]["test.label"]["values"]
        .as_array()
        .unwrap();
    assert_eq!(labels.len(), 10);
    assert_eq!(labels.last().unwrap(), &json!({"value":"split","count":1}));
    assert!(!counts.to_string().contains("hidden-"));
    assert!(
        counts["metadata"]["telemetry"]["filter_rows_scanned"]
            .as_u64()
            .unwrap()
            > 10
    );
    assert!(counts["metadata"]["telemetry"]["stage_us"]["filter_counts"].is_number());
    eprintln!(
        "list_filters debug real-path cost: {}",
        counts["metadata"]["telemetry"]
    );
    for url in ["test://shared", "test://missing"] {
        let refused = super::hosts::host_command(&config)
            .args(["writer", "document", "hide", "--url", url])
            .output()
            .unwrap();
        assert!(!refused.status.success());
        assert!(
            String::from_utf8_lossy(&refused.stderr).contains("document_url_not_unique"),
            "{}",
            report(&refused)
        );
    }
    let change = |action| change_document(&config, action, "allowed", "r7");
    assert_eq!(change("hide")["changed"], true);
    assert_eq!(change("hide")["changed"], false);
    let filters = body(client.call("list_filters", json!({})));
    assert_eq!(filters["projects"]["values"][0]["count"], 7);
    let first = body(client.call(
        "search",
        json!({"order":"updated_at","limit":1,"output":"metadata"}),
    ));
    assert_eq!(first["hits"][0]["root_id"], "r6");
    assert_eq!(change("show")["changed"], true);
    assert_eq!(change("show")["changed"], false);
    let listing = body(client.call(
        "search",
        json!({"order":"updated_at","limit":75,"output":"metadata"}),
    ));
    let keys: Vec<_> = listing["hits"]
        .as_array()
        .unwrap()
        .iter()
        .map(|h| h["root_id"].as_str().unwrap())
        .collect();
    assert_eq!(
        keys,
        vec![
            "r7",
            "r6",
            "r5",
            "r4",
            "r3",
            "r2",
            "r1",
            "r0",
            "restricted",
            "split"
        ]
    );
    assert_eq!(
        listing["hits"][0]["updated_at"],
        "2026-09-27T12:00:00.512000Z"
    );
    for (output, text_hits) in [("metadata", None), ("content", None), ("content", Some(2))] {
        let mut args = json!({"vector": root.embedding.vector("fixture query"),
            "order":"updated_at","limit":8,"sources":["allowed"],"output":output});
        if let Some(count) = text_hits {
            args["text_hits"] = json!(count);
        }
        let answer = body(client.call("search", args));
        let dates: Vec<_> = answer["hits"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|hit| hit["updated_at"].as_str())
            .collect();
        assert!(
            dates.len() >= 4 && dates.windows(2).all(|pair| pair[0] >= pair[1]),
            "{dates:?}"
        );
    }
    let filtered=body(client.call("search",json!({"query":"fixture query","authors":["Ada"],"updated_after":"2026-09-23T12:00:00Z","updated_before":"2026-09-27T00:00:00Z","attributes":[{"key":"test.label","values":["label4","label6"]}],"limit":75})));
    assert_eq!(filtered["hits"].as_array().unwrap().len(), 2);
    assert_eq!(
        filtered["hits"]
            .as_array()
            .unwrap()
            .iter()
            .map(|h| h["root_id"].as_str().unwrap())
            .collect::<BTreeSet<_>>(),
        BTreeSet::from(["r4", "r6"])
    );
    // The same request as a filter tree, in three shapes, selects the same documents.
    let range = json!([
        {"field":"updated_at","op":"gt","value":"2026-09-23T12:00:00Z"},
        {"field":"updated_at","op":"lt","value":"2026-09-27T00:00:00Z"}
    ]);
    let ada = json!({"field":"author","op":"eq","value":"Ada"});
    let label = |value: &str| json!({"field":"attributes","op":"in","value":[format!("test.label={value}")]});
    for filter in [
        json!({"and":[ada,range[0],range[1],{"field":"attributes","op":"in","value":["test.label=label4","test.label=label6"]}]}),
        json!({"and":[ada,range[0],range[1],{"or":[label("label4"),label("label6")]}]}),
        json!({"and":[{"not":{"field":"author","op":"ne","value":"Ada"}},range[0],range[1],{"not":{"not":{"or":[label("label4"),label("label6")]}}}]}),
    ] {
        let tree = body(client.call(
            "search",
            json!({"query":"fixture query","filter":filter,"limit":75}),
        ));
        assert_eq!(
            tree["hits"]
                .as_array()
                .unwrap()
                .iter()
                .map(|h| h["root_id"].as_str().unwrap())
                .collect::<BTreeSet<_>>(),
            BTreeSet::from(["r4", "r6"]),
            "{filter}"
        );
    }
    for filter in [
        json!({"field":"nope","op":"eq","value":1}),
        json!({"field":"author","op":"eq","value":5}),
        json!({"and":[]}),
        json!({"field":"author","op":"eq","value":"Ada","extra":1}),
    ] {
        error(
            client.call("search", json!({"query":"x","filter":filter})),
            "invalid_argument",
        );
    }
    for filters in [
        json!({"order":"updated_at","projects":["hidden-project"]}),
        json!({"order":"updated_at","authors":["unknown"]}),
        json!({"order":"updated_at","source_types":["unknown"]}),
        json!({"order":"updated_at","sources":["unknown"]}),
    ] {
        assert!(
            body(client.call("search", filters))["hits"]
                .as_array()
                .unwrap()
                .is_empty()
        );
    }
    let author = counts["authors"]["values"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["value"] == "é".repeat(512))
        .unwrap();
    let result = body(client.call(
        "search",
        json!({"order":"updated_at","authors":[author["value"]]}),
    ));
    assert_eq!(result["hits"].as_array().unwrap().len(), 1);
    assert_eq!(result["hits"][0]["root_id"], "r1");
    error(
        client.call("search", json!({"query":"x","authors":["é".repeat(513)]})),
        "invalid_argument",
    );
    // A member the schema makes an object is one: the positional array form
    // of its fields is refused (#1080).
    error(
        client.call(
            "search",
            json!({"query":"x","attributes":[["test.label",["label4"]]]}),
        ),
        "invalid_argument",
    );
    // With its optional window spelled out, as serde's positional form needs.
    error(
        client.call("fetch", json!({"documents":[["allowed","public",null]]})),
        "invalid_argument",
    );
    error(
        client.call("fetch", json!({"source_id":"allowed"})),
        "invalid_argument",
    );
    error(client.call("unknown", json!({})), "invalid_argument");
    assert!(
        body(client.call("fetch", json!({"source_id":"allowed","root_id":"denied"})))["documents"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    let hit=&body(client.call("search",json!({"query":"exactneedle","sources":["allowed"],"projects":["public-project"],"exclude":[{"source_id":"allowed","root_id":"split"}]})))["hits"][0];
    let window = json!({"record_id":hit["record_id"],"revision":hit["revision"],"start":hit["excerpt"]["start"],"end":hit["excerpt"]["end"]});
    let fetched = body(client.call(
        "fetch",
        json!({"source_id":hit["source_id"],"root_id":hit["root_id"],"window":window}),
    ));
    assert_eq!(
        fetched["documents"][0]["records"][0]["text"],
        hit["excerpt"]["text"]
    );
    assert_eq!(fetched["documents"][0]["updated_at"], hit["updated_at"]);
    let restricted = body(client.call(
        "fetch",
        json!({"source_id":"allowed","root_id":"restricted"}),
    ));
    assert_eq!(
        restricted["documents"][0]["records"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        restricted["documents"][0]["records"][0]["record_id"],
        format!(
            "{}:0",
            digest(
                serde_json::json!(["restricted", {"kind":"heading","label":"visible-section"}])
                    .to_string()
                    .as_bytes()
            )
        )
    );
    let hidden=body(client.call("fetch",json!({"source_id":"allowed","root_id":"restricted","window":{"record_id":"restricted:0","revision":"unknown","start":400000,"end":400001}})));
    assert!(hidden["documents"].as_array().unwrap().is_empty());
    assert_eq!(hidden["document_changed"], false);
    assert!(hidden["window"].is_null());
    let page = body(client.call("fetch", json!({"uri":"  test://shared  "})));
    assert_eq!(page["documents"].as_array().unwrap().len(), 5);
    let cursor = page["next_cursor"].as_str().unwrap().to_owned();
    let mut tampered = cursor.clone();
    tampered.replace_range(0..1, if &cursor[0..1] == "0" { "1" } else { "0" });
    error(
        client.call("fetch", json!({"cursor":tampered})),
        "stale_cursor",
    );
    // Identity-only update retains the content pin and accepts the next authorized page.
    let renewed = root.join("renewed.toml");
    std::fs::write(
        &renewed,
        text.replace_exactly(
            "stdio_readers = [\"grp:allow\"]",
            "stdio_readers = [\"grp:allow\",\"grp:extra\"]",
            1,
        ),
    )
    .unwrap();
    success(&renewed, &["writer", "commit"]);
    let second = body(client.call("fetch", json!({"cursor":cursor})));
    assert_eq!(second["documents"].as_array().unwrap().len(), 3);
    let revoked_page = root.join("revoked-page.toml");
    std::fs::write(
        &revoked_page,
        text.replace_exactly(
            "stdio_readers = [\"grp:allow\"]",
            "stdio_readers = [\"grp:deny\"]",
            1,
        ),
    )
    .unwrap();
    success(&revoked_page, &["writer", "commit"]);
    assert!(
        body(client.call("fetch", json!({"cursor":cursor})))["documents"]
            .as_array()
            .unwrap()
            .is_empty(),
        "each cursor page uses the new grants"
    );
    success(&renewed, &["writer", "commit"]);
    let split = body(client.call("fetch", json!({"source_id":"allowed","root_id":"split"})));
    let bytes: usize = split["documents"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|d| d["records"].as_array().unwrap())
        .map(|r| r["text"].as_str().unwrap().len())
        .sum();
    assert!(bytes <= 65536);
    assert!(split["next_cursor"].is_string());
    assert!(split["metadata"]["omitted_bytes"].as_u64().unwrap() > 0);
    let next = body(client.call("fetch", json!({"cursor":split["next_cursor"]})));
    assert!(next["documents"][0]["records"].as_array().unwrap().len() <= 32);
    let mut joined = String::new();
    for page in [&split, &next] {
        for doc in page["documents"].as_array().unwrap() {
            for record in doc["records"].as_array().unwrap() {
                joined.push_str(record["text"].as_str().unwrap());
            }
        }
    }
    let mut next_cursor = next["next_cursor"].clone();
    let mut pages = 2;
    while next_cursor.is_string() {
        let page = body(client.call("fetch", json!({"cursor":next_cursor})));
        pages += 1;
        assert!(pages <= 16);
        for doc in page["documents"].as_array().unwrap() {
            for record in doc["records"].as_array().unwrap() {
                joined.push_str(record["text"].as_str().unwrap());
            }
        }
        next_cursor = page["next_cursor"].clone();
    }
    assert_eq!(joined, "αβγδ exactneedle ".repeat(20000));
    let bound = root.join("bounded.toml");
    std::fs::write(
        &bound,
        text.replace_exactly("nprobes = 1", "nprobes = 1\nfilter_count_max_rows = 1", 1),
    )
    .unwrap();
    error(
        Mcp::open(&bound).call("list_filters", json!({})),
        "scan_limit_exceeded",
    );
    let changed=body(client.call("fetch",json!({"source_id":hit["source_id"],"root_id":hit["root_id"],"window":{"record_id":hit["record_id"],"revision":"different","start":400000,"end":400001}})));
    assert_eq!(changed["document_changed"], true);
    assert!(changed["documents"].as_array().unwrap().is_empty());
    // Expiry is fixed across pages, and authentication rejects a forged payload.
    let (payload, issued) = cursor.rsplit_once('.').unwrap();
    assert_eq!(issued, cursor_signature(&config, payload).await);
    let mut expired: Value = serde_json::from_str(payload).unwrap();
    expired["expires"] = json!(0);
    let payload = expired.to_string();
    let signature = cursor_signature(&config, &payload).await;
    error(
        client.call("fetch", json!({"cursor":format!("{payload}.{signature}")})),
        "stale_cursor",
    );
    // Republish changed text, restart, then compare the old record revision and cursor.
    let mut documents: Value =
        serde_json::from_slice(&std::fs::read(root.join("documents.json")).unwrap()).unwrap();
    let changed_root = hit["root_id"].as_str().unwrap();
    let changed_text = "Changed Résumé exactneedle passage.";
    let document = documents["documents"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|d| d["id"] == changed_root)
        .unwrap();
    document["text"] = json!(changed_text);
    document["revision"] = json!("r2");
    std::fs::write(
        root.join("documents.json"),
        serde_json::to_vec(&documents).unwrap(),
    )
    .unwrap();
    root.embedding
        .insert_both(changed_text, root.embedding.vector("fixture query"));
    let hidden_text = "HIDDEN_LENGTH_AND_TEXT ".repeat(1800);
    let restricted_doc = documents["documents"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|d| d["id"] == "restricted")
        .unwrap();
    restricted_doc["first_text"] = json!(hidden_text);
    restricted_doc["revision"] = json!("hidden-r2");
    std::fs::write(
        root.join("documents.json"),
        serde_json::to_vec(&documents).unwrap(),
    )
    .unwrap();
    let vector = root.embedding.vector("fixture query");
    for chunk in fyrr_writer::chunk::chunks(&hidden_text) {
        root.embedding.insert_both(chunk, vector.clone());
    }
    change_document(&config, "hide", "allowed", changed_root);
    sync_fixture(&config);
    success(&config, &["writer", "commit"]);
    assert!(!super::hosts::hidden_rows(&config).await.is_empty());
    success(&config, &["writer", "maintain"]);
    assert!(!super::hosts::hidden_rows(&config).await.is_empty());
    let mut fresh = Mcp::open(&config);
    let withdrawn = body(fresh.call(
        "fetch",
        json!({"source_id":"allowed","root_id":changed_root,"window":window}),
    ));
    assert_eq!(withdrawn["documents"], json!([]));
    assert_eq!(withdrawn["document_changed"], false);
    change_document(&config, "show", "allowed", changed_root);
    error(
        fresh.call("fetch", json!({"cursor":cursor})),
        "stale_cursor",
    );
    let changed = body(fresh.call(
        "fetch",
        json!({"source_id":hit["source_id"],"root_id":hit["root_id"],"window":window}),
    ));
    assert_eq!(changed["document_changed"], true);
    assert!(changed["documents"].as_array().unwrap().is_empty());
    let visible_record = &restricted["documents"][0]["records"][0];
    let visible_window=body(fresh.call("fetch",json!({"source_id":"allowed","root_id":"restricted","window":{"record_id":visible_record["record_id"],"revision":visible_record["revision"],"start":0,"end":visible_record["text"].as_str().unwrap().chars().count()}})));
    assert_eq!(visible_window["document_changed"], false);
    assert_eq!(
        visible_window["documents"][0]["records"][0], *visible_record,
        "hidden section length/change leaves the visible identity, revision and window unchanged"
    );
    // Compact MCP mode omits outputSchema and structuredContent across tools and errors.
    let compact_cfg = root.join("compact.toml");
    let compact_text = text.replace_exactly("[reader]", "[reader]\nmcp_format = \"compact\"", 1);
    std::fs::write(&compact_cfg, compact_text).unwrap();
    let mut compact = Mcp::open(&compact_cfg);
    compact.send(json!({"jsonrpc":"2.0","id":"list-compact","method":"tools/list","params":{}}));
    let listed = compact.read();
    let compact_tools = listed["result"]["tools"].as_array().unwrap();
    assert_eq!(compact_tools.len(), 4);
    for tool in compact_tools {
        assert_eq!(tool["annotations"]["readOnlyHint"], true);
        assert!(tool.get("outputSchema").is_none(), "{tool}");
    }
    let compact_text_of = |result: Value, expect_err: bool| -> String {
        assert_eq!(result["isError"], expect_err, "{result}");
        assert!(result.get("structuredContent").is_none(), "{result}");
        result["content"][0]["text"].as_str().unwrap().to_owned()
    };
    for (query, cap, head_only) in [
        ("exactneedle", 30, false),
        ("jehla", 30, true),
        ("jehla", 1200, false),
        ("exactnedle", 30, true),
        ("?!", 30, true),
    ] {
        root.embedding.insert_both(query, vector.clone());
        let args =
            json!({"query":query,"projects":["public-project"],"limit":1,"excerpt_chars":cap});
        let answer = body(fresh.call("search", args.clone()));
        let excerpt = &answer["hits"][0]["excerpt"];
        assert_eq!(excerpt["start"], 0, "{query}: {answer}");
        assert_eq!(
            excerpt.get("head_only"),
            head_only.then_some(&Value::Bool(true)),
            "{query}: {excerpt}"
        );
        let rendered = compact_text_of(compact.call("search", args), false);
        assert_eq!(
            rendered.contains("start of text, no matching words"),
            head_only,
            "{query}: {rendered}"
        );
        assert!(
            rendered.contains(excerpt["text"].as_str().unwrap()),
            "{rendered}"
        );
    }
    let search_txt = compact_text_of(
        compact.call(
            "search",
            json!({"order":"updated_at","limit":2,"output":"metadata"}),
        ),
        false,
    );
    assert!(search_txt.contains("[1] r7"), "{search_txt}");
    assert!(search_txt.contains("test://shared"), "{search_txt}");
    assert!(!search_txt.contains("sha256:"), "{search_txt}");
    let fetch_txt = compact_text_of(
        compact.call("fetch", json!({"source_id":"allowed","root_id":"r0"})),
        false,
    );
    assert!(fetch_txt.contains("test://shared"), "{fetch_txt}");
    assert!(fetch_txt.starts_with("# r0"), "{fetch_txt}");
    let filters_txt = compact_text_of(compact.call("list_filters", sources()), false);
    assert!(filters_txt.contains("not connected or not allowed"));
    assert!(filters_txt.contains("allowed: "));
    assert!(filters_txt.contains("committed_at: "));
    assert!(
        filters_txt.contains("projects: public-project (8)"),
        "{filters_txt}"
    );
    let agg_txt = compact_text_of(
        compact.call("aggregate", json!({"aggregations":[{"op":"count"}]})),
        false,
    );
    assert_eq!(agg_txt, "total: 10");
    let err_txt = compact_text_of(compact.call("search", json!({"query":"x","limit":0})), true);
    assert!(
        err_txt.starts_with("error invalid_argument (retryable=false, member=limit): "),
        "{err_txt}"
    );
    drop(compact);
    // The ChatGPT profile on stdio: an id from search fetches the document's
    // matching passage. Denied, unknown and malformed
    // ids are refused alike.
    use fyrr_core::mcp::chatgpt::{document_id, tools_list};
    let chatgpt_cfg = root.join("chatgpt.toml");
    let chatgpt_text = text.replace_exactly("[reader]", "[reader]\nmcp_format = \"chatgpt\"", 1);
    std::fs::write(&chatgpt_cfg, chatgpt_text).unwrap();
    let mut chatgpt = Mcp::open(&chatgpt_cfg);
    chatgpt.send(json!({"jsonrpc":"2.0","id":"list-chatgpt","method":"tools/list","params":{}}));
    assert_eq!(chatgpt.read()["result"], tools_list());
    root.embedding
        .insert_both("αβγδ exactneedle", root.embedding.vector("fixture query"));
    let found = body(chatgpt.call("search", json!({"query":"αβγδ exactneedle"})));
    let split = found["results"]
        .as_array()
        .unwrap()
        .iter()
        .find(|hit| hit["title"] == "split")
        .unwrap()["id"]
        .as_str()
        .unwrap();
    assert_ne!(split, document_id("allowed", "split"));
    assert!(
        found["results"]
            .as_array()
            .unwrap()
            .contains(&json!({"id": split, "title": "split"})),
        "{found}"
    );
    let document = body(chatgpt.call("fetch", json!({"id": split})));
    let fetched = document["text"].as_str().unwrap();
    assert!(!fetched.is_empty() && fetched.len() <= 64 * 1024);
    assert!("αβγδ exactneedle ".repeat(10000).contains(fetched));
    assert_eq!(document["metadata"]["truncated"], true);
    assert!(document.get("url").is_none(), "{document}");
    let visible = body(chatgpt.call("fetch", json!({"id": document_id("allowed", "restricted")})));
    assert!(
        !visible.to_string().contains("HIDDEN_LENGTH_AND_TEXT"),
        "{visible}"
    );
    let refused = chatgpt.call("fetch", json!({"id": "x"}));
    error(refused.clone(), "invalid_argument");
    assert_eq!(refused["structuredContent"]["member"], "id");
    for id in [
        document_id("allowed", "denied"),
        document_id("allowed", "missing"),
    ] {
        assert_eq!(chatgpt.call("fetch", json!({"id": id})), refused, "{id}");
    }
    drop(chatgpt);
    // Another admitted subject cannot reuse the authenticated cursor.
    let fresh_split = body(fresh.call("fetch", json!({"source_id":"allowed","root_id":"split"})));
    let other = root.join("other.toml");
    std::fs::write(
        &other,
        text.replace_exactly("fixture-subject", "other-subject", 1),
    )
    .unwrap();
    let identity_only = success(&other, &["writer", "commit"]);
    assert_eq!(
        identity_only["publication_id"],
        fresh_split["metadata"]["publication_id"]
    );
    // The publication alone names the version, not also the Lance version of it.
    assert!(fresh_split["metadata"].get("content_version").is_none());
    error(
        Mcp::open(&other).call("fetch", json!({"cursor":fresh_split["next_cursor"]})),
        "stale_cursor",
    );
    drop(fresh);
    drop(client);
}

#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn tools_every_admitted_result_and_error_rechecks_identity_on_storage() {
    use std::sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    };
    let (config, root, text) = fixture();
    let revoked = root.join("revoked.toml");
    std::fs::write(
        &revoked,
        text.replace_exactly(
            "stdio_readers = [\"grp:allow\"]",
            "stdio_readers = [\"grp:deny\"]",
            1,
        ),
    )
    .unwrap();
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    for (index, (name, args)) in [
        ("fetch", json!({"source_id":"allowed","root_id":"r0"})),
        ("fetch", json!({"cursor":"invalid"})),
        ("list_filters", json!({})),
        ("aggregate", json!({"aggregations":[{"op":"count"}]})),
        ("search", json!({"order":"updated_at"})),
    ]
    .into_iter()
    .enumerate()
    {
        // The admission read is held while a whole `writer commit` runs; on a
        // loaded host that outlasts the default deadline of a call, which then
        // ends without the output recheck this test waits for (#399, N104).
        let mut args = args;
        args["deadline_ms"] = json!(fyrr_core::limits::mcp::MAX_DEADLINE_MS);
        success(&config, &["writer", "commit"]);
        let hold_background = Arc::new(AtomicBool::new(false));
        let (gate, background_gate) = super::boundary::RequestGate::new(|_, _, _| true);
        let background_thread = Arc::new(Mutex::new(None));
        let stop = Arc::new(AtomicBool::new(false));
        let armed = Arc::new(AtomicBool::new(false));
        let heads = Arc::new(AtomicUsize::new(0));
        let events = Arc::new(Mutex::new(Vec::new()));
        let last_identity = Arc::new(Mutex::new(None));
        let hook: super::boundary::BoundaryHook = Arc::new({
            let (hold_background, background_thread) =
                (hold_background.clone(), background_thread.clone());
            let (armed, heads, events, last_identity, revoked) = (
                armed.clone(),
                heads.clone(),
                events.clone(),
                last_identity.clone(),
                revoked.clone(),
            );
            move |request, bytes, after| {
                if !request.starts_with("GET ") || !request.contains("/head.json ") {
                    return false;
                }
                let identity = if after && bytes.starts_with(b"HTTP/1.1 200 ") {
                    let split = bytes.windows(4).position(|v| v == b"\r\n\r\n").unwrap();
                    let head: Value = serde_json::from_slice(&bytes[split + 4..]).unwrap();
                    let identity = head["identity"].clone();
                    *last_identity.lock().unwrap() = Some(identity.clone());
                    Some(identity)
                } else if after && bytes.starts_with(b"HTTP/1.1 304 ") {
                    last_identity.lock().unwrap().clone()
                } else {
                    None
                };
                let thread = std::thread::current().id();
                if !after && hold_background.swap(false, Ordering::SeqCst) {
                    *background_thread.lock().unwrap() = Some(thread);
                }
                if *background_thread.lock().unwrap() == Some(thread) {
                    if after {
                        background_gate(request, bytes, after);
                    }
                } else if armed.load(Ordering::SeqCst) {
                    if !after {
                        let phase = if heads.fetch_add(1, Ordering::SeqCst) == 0 {
                            "admission_start"
                        } else {
                            "output_start"
                        };
                        events.lock().unwrap().push((phase, None));
                    } else {
                        let identity = identity.unwrap();
                        let admission = heads.load(Ordering::SeqCst) == 1;
                        let phase = if admission {
                            "admission_read"
                        } else {
                            "output_read"
                        };
                        events.lock().unwrap().push((phase, Some(identity)));
                        if admission {
                            // Preserve the old admission response, but publish the
                            // real identity change before any output recheck starts.
                            success(&revoked, &["writer", "commit"]);
                            events.lock().unwrap().push(("revocation_committed", None));
                        }
                    }
                }
                false
            }
        });
        let (proxy, guard) = super::boundary::proxy_at_boundary(endpoint.clone(), stop, hook);
        let gate = gate;
        let proxied = root.join("proxy.toml");
        std::fs::write(
            &proxied,
            text.replace_exactly(&endpoint, &proxy, 1)
                .replace_exactly("mirror_max_bytes = 16777216", "mirror_max_bytes = 0", 1)
                .replace_exactly("[reader]", "[reader]\nversion_check_interval = '1s'", 1),
        )
        .unwrap();
        let mut client = Mcp::open(&proxied);
        // A global head-read countdown also counts warming/interval work.
        // Hold that checker separately so it cannot steal the request's fence.
        hold_background.store(true, Ordering::SeqCst);
        gate.entered();
        armed.store(true, Ordering::SeqCst);
        let response = client.call(name, args);
        let observed = events.lock().unwrap().clone();
        let position = |phase| {
            observed
                .iter()
                .position(|(event, _)| *event == phase)
                .unwrap()
        };
        assert_eq!(
            heads.load(Ordering::SeqCst),
            2,
            "admission and output must each recheck"
        );
        for pair in [
            ("admission_start", "admission_read"),
            ("admission_read", "revocation_committed"),
            ("revocation_committed", "output_start"),
            ("output_start", "output_read"),
        ] {
            assert!(
                position(pair.0) < position(pair.1),
                "identity phase order for {name}"
            );
        }
        let old = &observed[position("admission_read")].1;
        let new = &observed[position("output_read")].1;
        let reply = match response["structuredContent"]["code"].as_str() {
            Some("authorization_unavailable") if response["isError"] == true => "refused",
            Some("scan_limit_exceeded") => "scanLimit",
            None if response["isError"] == false => "row",
            _ => "unexpected",
        };
        record_trace(
            &format!("Revocation.{index}"),
            json!([
                {"state":{"kind":"identity"}},
                {"action":"SelectRow","state":{"admitted":1}},
                {"action":"Publish","state":{"head":3}},
                {"action":"Observe","state":{"seen":if old == new {1} else {3}}},
                {"action":"Deliver","state":{"reply":reply}}
            ]),
        );
        assert!(old.as_ref().is_some_and(Value::is_object));
        assert_ne!(
            old, new,
            "output must observe the published identity change"
        );
        #[allow(clippy::print_stderr)]
        {
            eprintln!(
                "identity_response_order tool={name} phases={:?} changed=true error={}",
                observed.iter().map(|(phase, _)| *phase).collect::<Vec<_>>(),
                response["isError"]
            );
        }
        error(response, "authorization_unavailable");
        drop(client);
        drop(gate);
        drop(guard);
    }
}

#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn tools_agent_multiquery_text_and_fetch_list_on_storage() {
    let (config, root, text) = fixture();
    let mut client = Mcp::open(&config);
    let queries = ["fixture", "document 7", "authorized passage"];
    let individual: Vec<_> = queries
        .iter()
        .map(|query| {
            body(client.call(
                "search",
                json!({"query":query,"limit":4,"text_hits":1,"excerpt_chars":20}),
            ))
        })
        .collect();
    let mut expected = Vec::new();
    let mut seen = BTreeSet::new();
    for rank in 0..4 {
        for (query_index, result) in individual.iter().enumerate() {
            if let Some(hit) = result["hits"].get(rank) {
                let key = (hit["source_id"].clone(), hit["root_id"].clone());
                // JSON values are not ordered, use their canonical serialized keys.
                if seen.insert(key.0.to_string() + &key.1.to_string()) {
                    let mut hit = hit.clone();
                    hit["query_index"] = json!(query_index);
                    expected.push(hit);
                }
            }
        }
    }
    let batch = body(client.call(
        "search",
        json!({"queries":queries,"limit":4,"text_hits":1,"excerpt_chars":20}),
    ));
    assert_eq!(batch["hits"], json!(expected));
    assert_eq!(batch["metadata"]["degraded"], json!(["dense"]));
    let recent = body(client.call(
        "search",
        json!({"query":"fixture","order":"updated_at","limit":4,"text_hits":1}),
    ));
    for (rank, hit) in recent["hits"].as_array().unwrap().iter().enumerate() {
        assert_eq!(hit["excerpt"].is_object(), rank == 0);
    }
    let hit = &individual[0]["hits"][0];
    let excerpt = &hit["excerpt"];
    assert!(excerpt["text"].as_str().unwrap().chars().count() <= 20);
    let list = body(client.call("fetch",json!({"documents":[
        {"source_id":"allowed","root_id":"r7"},
        {"source_id":hit["source_id"],"root_id":hit["root_id"],"window":{
            "record_id":hit["record_id"],"revision":hit["revision"],"start":excerpt["start"],"end":excerpt["end"]}},
        {"source_id":"allowed","root_id":"r6"}
    ]})));
    assert_eq!(list["documents"][0]["root_id"], "r7");
    assert_eq!(list["documents"][1]["records"][0]["text"], excerpt["text"]);
    assert_eq!(list["documents"][1]["window"]["start"], excerpt["start"]);
    assert_eq!(list["documents"][2]["root_id"], "r6");
    assert_eq!(list["documents"][0]["document_changed"], false);
    assert_eq!(list["document_changed"], false);
    let changed = body(client.call("fetch",json!({"documents":[
        {"source_id":"allowed","root_id":"r0","window":{"record_id":"r0:0","revision":"different","start":400000,"end":400001}},
        {"source_id":"allowed","root_id":"denied"},
        {"source_id":"allowed","root_id":"missing"},
        {"source_id":"allowed","root_id":"r1"}
    ]})));
    assert_eq!(changed["documents"].as_array().unwrap().len(), 2);
    assert_eq!(changed["documents"][0]["document_changed"], true);
    assert_eq!(changed["documents"][1]["document_changed"], false);
    assert_eq!(changed["document_changed"], true);
    assert_eq!(changed["documents"][0]["records"], json!([]));
    assert_eq!(changed["documents"][1]["root_id"], "r1");
    assert!(!changed.to_string().contains("HIDDEN_LENGTH_AND_TEXT"));
    let mut denied = body(client.call(
        "fetch",
        json!({"documents":[
            {"source_id":"allowed","root_id":"denied"}
        ]}),
    ));
    let mut unknown = body(client.call(
        "fetch",
        json!({"documents":[
            {"source_id":"allowed","root_id":"missing"}
        ]}),
    ));
    denied["metadata"]
        .as_object_mut()
        .unwrap()
        .remove("telemetry");
    unknown["metadata"]
        .as_object_mut()
        .unwrap()
        .remove("telemetry");
    assert_eq!(
        denied, unknown,
        "same fields and absence for denied and unknown documents"
    );
    // A reader whose file asks for another retrieval policy serves the
    // namespace with the policy it was created with.
    let other = root.join("other-retrieval.toml");
    std::fs::write(
        &other,
        text.replace_exactly(
            "name = \"dense-fixture\"",
            "name = \"dense-fixture\"\nretrieval = { dense_weight = 0.25, source_cap = 0 }",
            1,
        ),
    )
    .unwrap();
    let mut other_reader = Mcp::open(&other);
    let same = body(other_reader.call(
        "search",
        json!({"queries":queries,"limit":4,"text_hits":1,"excerpt_chars":20}),
    ));
    assert_eq!(same["hits"], batch["hits"]);
    drop(other_reader);
    for args in [
        json!({"query":"x","queries":["a","b"]}),
        json!({"queries":["a","b"],"limit":21}),
        json!({"query":"x","output":"metadata","text_hits":1}),
    ] {
        error(client.call("search", args), "invalid_argument");
    }
    error(client.call("fetch",json!({"documents":[{"source_id":"allowed","root_id":"r1"},{"source_id":"allowed","root_id":"r1"}]})),"invalid_argument");
    let page = body(client.call(
        "fetch",
        json!({"documents":[
            {"source_id":"allowed","root_id":"split"},{"source_id":"allowed","root_id":"r1"}
        ]}),
    ));
    let cursor = page["next_cursor"].as_str().unwrap().to_owned();
    let initial: Value = serde_json::from_str(cursor.rsplit_once('.').unwrap().0).unwrap();
    let mut pages = vec![page];
    let mut next = json!(cursor);
    while next.is_string() {
        let page = body(client.call("fetch", json!({"cursor":next})));
        assert!(page["documents"].as_array().unwrap().len() <= 5);
        assert!(
            page["documents"]
                .as_array()
                .unwrap()
                .iter()
                .map(|d| d["records"].as_array().unwrap().len())
                .sum::<usize>()
                <= 32
        );
        assert!(
            page["documents"]
                .as_array()
                .unwrap()
                .iter()
                .flat_map(|d| d["records"].as_array().unwrap())
                .map(|r| r["text"].as_str().unwrap().len())
                .sum::<usize>()
                <= 65536
        );
        next = page["next_cursor"].clone();
        if let Some(cursor) = next.as_str() {
            let decoded: Value = serde_json::from_str(cursor.rsplit_once('.').unwrap().0).unwrap();
            for key in ["namespace", "subject", "content_version", "expires"] {
                assert_eq!(decoded[key], initial[key]);
            }
        }
        pages.push(page);
    }
    let whole = body(client.call("fetch", json!({"source_id":"allowed","root_id":"r1"})));
    assert_eq!(
        pages.last().unwrap()["documents"]
            .as_array()
            .unwrap()
            .last()
            .unwrap()["records"],
        whole["documents"][0]["records"]
    );
    let restored_split = pages
        .iter()
        .flat_map(|p| p["documents"].as_array().unwrap())
        .filter(|d| d["root_id"] == "split")
        .flat_map(|d| d["records"].as_array().unwrap())
        .map(|r| r["text"].as_str().unwrap())
        .collect::<String>();
    // Sentinel publishes a heading and a body section, both readable here.
    let expected_split = "αβγδ exactneedle ".repeat(20000);
    assert_eq!(restored_split.len(), expected_split.len());
    assert_eq!(
        digest(restored_split.as_bytes()),
        digest(expected_split.as_bytes())
    );
    let window_list = body(client.call(
        "fetch",
        json!({"documents":[
            {"source_id":"allowed","root_id":"split"},
            {"source_id":hit["source_id"],"root_id":hit["root_id"],"window":{
                "record_id":hit["record_id"],"revision":hit["revision"],
                "start":excerpt["start"],"end":excerpt["end"]}}
        ]}),
    ));
    assert!(window_list["next_cursor"].is_string());
    let mut next = window_list["next_cursor"].clone();
    let mut found_window = false;
    while next.is_string() {
        let continued = body(client.call("fetch", json!({"cursor":next})));
        for document in continued["documents"].as_array().unwrap() {
            if document["root_id"] == hit["root_id"] {
                assert_eq!(document["records"][0]["text"], excerpt["text"]);
                assert_eq!(document["window"]["start"], excerpt["start"]);
                assert_eq!(document["window"]["end"], excerpt["end"]);
                found_window = true;
            }
        }
        next = continued["next_cursor"].clone();
    }
    assert!(found_window, "continuation retains the per-document window");
    let other = root.join("other-list-subject.toml");
    std::fs::write(
        &other,
        text.replace_exactly("fixture-subject", "other-subject", 1),
    )
    .unwrap();
    let identity_only = success(&other, &["writer", "commit"]);
    assert_eq!(
        identity_only["publication_id"],
        pages[0]["metadata"]["publication_id"]
    );
    error(
        Mcp::open(&other).call("fetch", json!({"cursor":cursor})),
        "stale_cursor",
    );
    success(&config, &["writer", "commit"]);
    // Identity-only publications leave the content version and cursor valid,
    // but every remaining document is tested against the new grants.
    let revoked = root.join("list-revoked.toml");
    std::fs::write(
        &revoked,
        text.replace_exactly(
            "stdio_readers = [\"grp:allow\"]",
            "stdio_readers = [\"grp:deny\"]",
            1,
        ),
    )
    .unwrap();
    success(&revoked, &["writer", "commit"]);
    assert_eq!(
        body(client.call("fetch", json!({"cursor":cursor})))["documents"],
        json!([])
    );
    success(&config, &["writer", "commit"]);
    let mut expired = initial;
    expired["expires"] = json!(0);
    let payload = expired.to_string();
    let signature = cursor_signature(&config, &payload).await;
    error(
        client.call("fetch", json!({"cursor":format!("{payload}.{signature}")})),
        "stale_cursor",
    );
    let mut tampered = cursor;
    tampered.replace_range(0..1, "!");
    error(
        client.call("fetch", json!({"cursor":tampered})),
        "stale_cursor",
    );
    drop(client);
}

#[tokio::test]
#[ignore = "local storage locator index failure through MCP; scripts/ci"]
async fn tools_fetch_refuses_unreadable_locator_index_on_storage() {
    use lance::index::DatasetIndexExt;
    use std::sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    };
    let (config, root, text) = fixture();
    let control =
        body(Mcp::open(&config).call("fetch", json!({"source_id":"allowed","root_id":"r0"})));
    assert_eq!(control["documents"].as_array().unwrap().len(), 1);
    assert!(control.to_string().contains("fixture document 0"));
    let loaded = fyrr_core::config::load(&config).unwrap();
    let head = super::hosts::publication(&config).await.0;
    let dataset = fyrr_storage::pinned(&loaded.config, &head).await.unwrap();
    let indexes = dataset.load_indices().await.unwrap();
    let (_, ns) = fyrr_storage::namespace_store(&loaded.config).unwrap();
    let bucket = std::env::var("FYRR_TEST_S3_BUCKET").unwrap_or_else(|_| "local".into());
    let encoded_ns = if Backend::selected() == Backend::S3 {
        ns.as_ref().replace('(', "%28").replace(')', "%29")
    } else {
        ns.to_string()
    };
    let prefixes: Vec<_> = indexes
        .iter()
        .filter(|index| index.name == "root_id_idx")
        .map(|index| {
            format!(
                "GET /{bucket}/{encoded_ns}/dataset.lance/_indices/{}/",
                index.uuid
            )
        })
        .collect();
    assert!(
        !prefixes.is_empty(),
        "fixture must have the root locator index"
    );
    let armed = Arc::new(AtomicBool::new(false));
    let enabled = armed.clone();
    let hits = Arc::new(AtomicUsize::new(0));
    let observed = hits.clone();
    let hook = Arc::new(move |request: &str, _: &[u8], after: bool| {
        if !after
            && enabled.load(Ordering::SeqCst)
            && prefixes.iter().any(|prefix| request.starts_with(prefix))
        {
            observed.fetch_add(1, Ordering::SeqCst);
            return true;
        }
        false
    });
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    let (proxy, _guard) = super::boundary::proxy_at_boundary(
        endpoint.clone(),
        Arc::new(AtomicBool::new(false)),
        hook,
    );
    let proxied = root.join("unreadable-locator.toml");
    std::fs::write(
        &proxied,
        text.replace_exactly(&endpoint, &proxy, 1).replace_exactly(
            &root.join("mirror").display().to_string(),
            &root.join("locator-mirror").display().to_string(),
            1,
        ),
    )
    .unwrap();
    // Armed before the reader opens: it copies the index in the background, which
    // may end before the fetch.
    armed.store(true, Ordering::SeqCst);
    let log = root.join("unreadable-locator.stderr");
    let mut client = Mcp::open_logged(&proxied, &log);
    let result = client.call("fetch", json!({"source_id":"allowed","root_id":"r0"}));
    // Assert the public outcome first. A skipped lookup must fail here, not at
    // the baseline-only qualification that the intended index was actually read.
    error(result.clone(), "storage_unavailable");
    assert!(!result.to_string().contains("fixture document 0"));
    // A plain storage failure is the code the client sees: nothing is renamed.
    let logs = std::fs::read_to_string(&log).unwrap();
    assert!(!logs.contains("error=renamed"), "{logs}");
    assert!(result["structuredContent"].get("documents").is_none());
    assert!(
        hits.load(Ordering::SeqCst) > 0,
        "baseline qualification: fetch reached the root locator index"
    );
}

/// A write-API namespace with token positions when `positions`. `a` holds
/// `alpha beta` adjacent, `b` reversed, `c` and `e` apart, and `d` adjacent
/// where the read key may not read it.
async fn phrase_rows(positions: bool, vectors: bool) -> (PathBuf, FixtureRoot, Writer) {
    let (config, root) = setup_on(Backend::Local);
    let address = free_address();
    configure(&config, &address, "");
    if positions {
        let text = std::fs::read_to_string(&config).unwrap().replace_exactly(
            "[namespace]\n",
            "[namespace]\nfts_positions = true\n",
            1,
        );
        std::fs::write(&config, text.replace_exactly("grp:allow", "usr:x", 1)).unwrap();
    }
    if vectors {
        embed(&root, &["alpha"]);
    } else {
        let text = std::fs::read_to_string(&config).unwrap();
        std::fs::write(&config, crate::common::without_embedding(&text)).unwrap();
    }
    let writer = Writer::start(&config, &root, address).await;
    let rows = [
        ("a", "alpha beta gamma", "usr:x"),
        ("b", "beta alpha gamma", "usr:x"),
        ("c", "alpha gamma beta", "usr:x"),
        ("d", "alpha beta", "usr:other"),
        ("e", "alpha delta epsilon beta", "usr:x"),
    ];
    let upserts: Vec<Value> = rows
        .iter()
        .enumerate()
        .map(|(n, (id, text, reader))| {
            let mut row = json!({"id": id, "text": text, "readers": [reader]});
            if vectors {
                row["vector"] = json!(vector(n, 1024));
            }
            row
        })
        .collect();
    writer
        .upsert("dense-fixture", &json!({"upserts": upserts}), 5)
        .await;
    (config, root, writer)
}

#[tokio::test]
#[ignore = "real HTTP and stdio readers on local storage; scripts/ci"]
async fn tools_mcp_revisions_on_storage() {
    const MODERN: &str = "2026-07-28";
    const VERSIONS: [&str; 4] = [MODERN, "2025-11-25", "2025-06-18", "2025-03-26"];
    let (config, root, _writer) = phrase_rows(true, true).await;
    let reader = Reader::start_http(&config, &root).await;
    let golden: Value =
        serde_json::from_str(include_str!("../../../../fixtures/mcp/tools-list.json")).unwrap();
    let meta = json!({
        "io.modelcontextprotocol/protocolVersion":MODERN,
        "io.modelcontextprotocol/clientCapabilities":{},
        "io.modelcontextprotocol/clientInfo":{"name":"fyrr-tests","version":"1"}
    });
    let server = json!({"name":"fyrr","version":env!("CARGO_PKG_VERSION")});
    let http = async |version: &str, message: &Value, key| {
        let mut request = reader
            .client
            .post(format!("{}/mcp", reader.base))
            .bearer_auth(secret(key))
            .header("Accept", "application/json, text/event-stream")
            .header("MCP-Protocol-Version", version);
        if version == MODERN {
            request = request.header("Mcp-Method", message["method"].as_str().unwrap());
            if let Some(name) = message["params"]["name"].as_str() {
                request = request.header("Mcp-Name", name);
            }
        }
        let response = request.json(message).send().await.unwrap();
        assert!(response.headers().get("Mcp-Session-Id").is_none());
        let status = response.status().as_u16();
        let cache = response.headers().get("cache-control").cloned();
        let reply = response.json::<Value>().await.unwrap();
        if status == 200 && version == MODERN {
            assert_eq!(cache.unwrap(), "no-store");
        }
        (status, reply)
    };
    for version in VERSIONS {
        let modern = version == MODERN;
        let mut params = json!({});
        let mut expected = golden.clone();
        if modern {
            params["_meta"] = meta.clone();
            expected["resultType"] = json!("complete");
            expected["ttlMs"] = json!(0);
            expected["cacheScope"] = json!("private");
            expected["_meta"] = json!({"io.modelcontextprotocol/serverInfo":server});
        }
        // The first HTTP request can list tools without a probe or handshake.
        let list = json!({"jsonrpc":"2.0","id":1,"method":"tools/list","params":params});
        let (status, reply) = http(version, &list, READ_KEY).await;
        assert_eq!(status, 200, "{reply}");
        assert_eq!(reply["result"], expected);
        let mut stdio = Mcp::connect(
            Command::new(crate::common::binary())
                .arg("--config")
                .arg(&config)
                .args(["reader", "serve"]),
            None,
        );
        if modern {
            let discover =
                json!({"jsonrpc":"2.0","id":2,"method":"server/discover","params":params});
            stdio.send(discover.clone());
            let info = stdio.read();
            assert_eq!(
                http(version, &discover, READ_KEY).await,
                (200, info.clone())
            );
            assert_eq!(info["result"]["supportedVersions"], json!(VERSIONS));
            assert_eq!(info["result"]["capabilities"]["tools"], json!({}));
            for field in ["resultType", "ttlMs", "cacheScope", "_meta"] {
                assert_eq!(info["result"][field], expected[field]);
            }
        } else {
            stdio.initialize(version);
        }
        stdio.send(list.clone());
        assert_eq!(stdio.read()["result"], expected);
        params["name"] = json!("search");
        params["arguments"] = json!({"query":"alpha","output":"metadata"});
        let call = json!({"jsonrpc":"2.0","id":3,"method":"tools/call","params":params});
        stdio.send(call.clone());
        let (status, response) = http(version, &call, READ_KEY).await;
        assert_eq!(status, 200, "{response}");
        for reply in [stdio.read(), response] {
            let result = &reply["result"];
            assert_eq!(
                result.get("resultType"),
                expected.get("resultType"),
                "{reply}"
            );
            assert_eq!(result.get("_meta"), expected.get("_meta"));
            assert!(!body(result.clone())["hits"].as_array().unwrap().is_empty());
        }
        // Direct writes have no connector read time.
        params["name"] = json!("list_filters");
        params["arguments"] = json!({"include_sources":true});
        let sources = json!({"jsonrpc":"2.0","id":5,"method":"tools/call","params":params});
        stdio.send(sources.clone());
        let (status, response) = http(version, &sources, READ_KEY).await;
        assert_eq!(status, 200);
        for reply in [stdio.read(), response] {
            let output = body(reply["result"].clone());
            let times = output["sources"]["last_read_at"].as_object().unwrap();
            assert_eq!(times, json!({"_api":null}).as_object().unwrap());
            assert!(output["metadata"]["committed_at"].is_string());
        }
        if modern {
            let bare = json!({"jsonrpc":"2.0","id":4,"method":"tools/list","params":{}});
            stdio.send(bare.clone());
            assert_eq!(stdio.read()["error"]["code"], -32602);
            assert_eq!(http(version, &bare, READ_KEY).await.0, 400);
            let (status, bad) = http("2025-11-25", &list, READ_KEY).await;
            assert_eq!(status, 400);
            assert_eq!(bad["error"]["code"], -32020);
            let (status, denied) = http(version, &list, WRITE_KEY).await;
            assert_eq!(status, 403);
            assert!(denied.get("result").is_none());
        }
        stdio.finish(false);
    }
}

async fn phrase_fixture(positions: bool) -> (FixtureRoot, Writer, Reader) {
    let (config, root, writer) = phrase_rows(positions, true).await;
    let reader = Reader::start_http(&config, &root).await;
    (root, writer, reader)
}

async fn change_policy(
    config: &Path,
    edit: impl FnOnce(&mut fyrr_core::publication::PolicyArtifact),
) {
    use object_store::ObjectStoreExt;
    let loaded = fyrr_core::config::load(config).unwrap().config;
    let (store, root) = fyrr_storage::namespace_store(&loaded).unwrap();
    let (mut head, _) = super::hosts::publication(config).await;
    let object = |key: &str| object_store::path::Path::from(format!("{root}/{key}"));
    let mut policy = fyrr_storage::read_contract(store.as_ref(), &object(&head.policy.object))
        .await
        .unwrap();
    edit(&mut policy);
    policy.generation += 1;
    let bytes = write_contract(&policy);
    head.policy.generation = policy.generation;
    head.policy.object = format!("policy/refresh-{}.json", policy.generation);
    head.policy.digest = fyrr_core::limits::digest(&bytes);
    store
        .put(&object(&head.policy.object), bytes.into())
        .await
        .unwrap();
    store
        .put(&root.join("head.json"), write_contract(&head).into())
        .await
        .unwrap();
}

#[tokio::test]
#[ignore = "real writer and reader executables on local storage; scripts/ci"]
async fn tools_vectorless_publication_on_storage() {
    let (config, root, writer) = phrase_rows(true, false).await;
    let original = super::hosts::publication(&config).await.1.publication_id;
    change_document(&config, "hide", "_api", "e");
    let supplied = json!({"upserts":[{"id":"a","text":"alpha","vector":vector(0,1024)}]});
    // A client supplying every vector can still create a separate vector namespace.
    assert_eq!(
        writer.post(WRITE_KEY, "with-vectors", &supplied).await.0,
        200
    );
    assert_eq!(
        writer.post(WRITE_KEY, "dense-fixture", &supplied).await,
        (400, json!({"error":"namespace_has_no_vectors"}))
    );
    assert_eq!(
        writer
            .post(WRITE_KEY, "dense-fixture", &json!({"deletes":["e"]}))
            .await
            .0,
        200
    );
    assert!(super::hosts::hidden_rows(&config).await.is_empty());
    drop(writer);
    super::hosts::command(&config, &["writer", "restore", &original]);
    assert_eq!(super::hosts::hidden_rows(&config).await.len(), 1);
    let restored = super::hosts::command(&config, &["reader", "search", "alpha"]);
    assert_eq!(restored["hits"].as_array().unwrap().len(), 3);
    let maintained = super::hosts::host_command(&config)
        .args(["writer", "maintain"])
        .env("FYRR_TEST_READ_KEY", secret(READ_KEY))
        .output()
        .unwrap();
    assert!(maintained.status.success(), "{}", report(&maintained));
    assert_eq!(
        super::hosts::command(&config, &["writer", "verify"])["verified"],
        true
    );
    assert_eq!(super::hosts::hidden_rows(&config).await.len(), 1);
    let loaded = fyrr_core::config::load(&config).unwrap().config;
    let dataset = lance::Dataset::open(&fyrr_storage::dataset_uri(&loaded))
        .await
        .unwrap();
    assert!(dataset.schema().field("vector").is_none());
    let (_, manifest) = super::hosts::publication(&config).await;
    assert!(manifest.indexes.iter().all(|i| i.name != "vector_idx"));
    assert_eq!(manifest.schema_version, fyrr_core::SchemaVersion::new(7, 0));

    let cli = super::hosts::command(&config, &["reader", "search", "alpha"]);
    assert_eq!(cli["metadata"]["degraded"], json!([]));
    assert_eq!(cli["hits"].as_array().unwrap().len(), 3);
    let mut client = Mcp::open(&config);
    client.send(json!({"jsonrpc":"2.0","id":9,"method":"tools/list"}));
    let tools = client.read();
    let search = tools["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["name"] == "search")
        .unwrap();
    assert!(
        search["description"]
            .as_str()
            .unwrap()
            .contains("other words")
    );
    let empty = body(client.call(
        "search",
        json!({"query":"žluťoučký","filter":{"field":"root_id","op":"eq","value":"d"}}),
    ));
    assert_eq!(empty["hits"], json!([]));
    assert_eq!(empty["metadata"]["degraded"], json!([]));
    let refused = client.call("search", json!({"vector":[1.0]}));
    assert!(
        refused["structuredContent"]["message"]
            .as_str()
            .unwrap()
            .contains("no vectors")
    );
    let reader = Reader::start_http(&config, &root).await;
    let url = format!("{}/v1/namespaces/dense-fixture", reader.base);
    let report = reader
        .client
        .get(url)
        .bearer_auth(secret(super::write_service::ADMIN_KEY));
    let report: Value = report.send().await.unwrap().json().await.unwrap();
    assert_eq!(report.pointer("/settings/embedding"), Some(&Value::Null));
    let key = secret(READ_KEY);
    let args = json!({"query":"alpha","phrase":{"text":"alpha beta"},"filter":{"field":"root_id","op":"in","value":["a","d"]}});
    assert_eq!(phrase_search(&reader, args).await.unwrap(), ["a"]);
    for (tool, args, field) in [
        (
            "aggregate",
            json!({"aggregations":[{"op":"count"}]}),
            "groups",
        ),
        (
            "fetch",
            json!({"source_id":"_api","root_id":"a"}),
            "documents",
        ),
    ] {
        let result = body(client.call(tool, args.clone()));
        let (status, json) = reader
            .post(&key, &format!("dense-fixture/{tool}"), &args)
            .await;
        assert_eq!(status, 200, "{json}");
        assert_eq!(result[field], json[field]);
        if tool == "aggregate" {
            assert_eq!(result[field][0]["values"][0], 3);
        } else {
            assert_eq!(result[field][0]["root_id"], "a");
        }
    }
    for args in [
        json!({"query":"alpha","retrieval":"vector"}),
        json!({"query":"alpha","exact":true}),
        json!({"sub_queries":[{"vector":[1.0],"limit":1}]}),
        json!({"query":"alpha","fields":{"include":["vector"]}}),
    ] {
        assert_eq!(
            reader.post(&key, "dense-fixture/query", &args).await,
            (400, json!({"error":"namespace_has_no_vectors"})),
            "{args}"
        );
    }
    let change = |action| change_document(&config, action, "_api", "a");
    assert_eq!(change("hide")["schema_version"], "7.0");
    let (status, result) = reader
        .post(
            &key,
            "dense-fixture/query",
            &json!({"query":"alpha","consistency":"strong"}),
        )
        .await;
    assert_eq!(status, 200, "{result}");
    assert_eq!(result["hits"].as_array().unwrap().len(), 2);
    assert!(
        result["hits"]
            .as_array()
            .unwrap()
            .iter()
            .all(|hit| hit["root_id"] != "a")
    );
    let counted = body(client.call("aggregate", json!({"aggregations":[{"op":"count"}]})));
    assert_eq!(counted["groups"][0]["values"][0], 2);
    assert_eq!(change("show")["schema_version"], "7.0");
    assert_eq!(
        change_document(&config, "show", "_api", "e")["schema_version"],
        "6.0"
    );
    // A pin without matching addresses still checks all keys, including quotes.
    change_policy(&config, |policy| {
        policy.schema_version = fyrr_core::SchemaVersion::new(7, 0);
        policy.hidden_documents = (0..fyrr_core::publication::PolicyArtifact::MAX_HIDDEN_DOCUMENTS)
            .map(|n| fyrr_core::mcp::DocumentKey {
                source_id: "_api".into(),
                root_id: if n == 0 {
                    "e".into()
                } else {
                    format!("článek '{n}'")
                },
            })
            .collect();
    })
    .await;
    let refused = super::hosts::host_command(&config)
        .args(["writer", "document", "hide", "--source=_api", "--root-id=a"])
        .output()
        .unwrap();
    assert!(String::from_utf8_lossy(&refused.stderr).contains("hidden_documents_full"));
    let without_e = || {
        let result = super::hosts::command(&config, &["reader", "search", "alpha"]);
        assert_eq!(result["hits"], cli["hits"]);
    };
    without_e();
    change_policy(&config, |policy| {
        policy.hidden_rows = Some(fyrr_core::publication::HiddenRows {
            dataset_version: manifest.lance_version + 1,
            ranges: Vec::new(),
        });
    })
    .await;
    without_e();
    // A policy-only withdrawal takes effect on the next strong read.
    change_policy(&config, |policy| {
        policy.hidden_documents.clear();
        policy.hidden_rows = None;
        policy.schema_version = fyrr_core::SchemaVersion::new(6, 0);
        policy.retired_sources.insert(
            "_api".into(),
            fyrr_core::publication::RetiredSource {
                retired_at: fyrr_core::clock::now(),
                purged_at: None,
            },
        );
    })
    .await;
    let (status, result) = reader
        .post(
            &key,
            "dense-fixture/query",
            &json!({"query":"alpha","consistency":"strong"}),
        )
        .await;
    assert_eq!(status, 200, "{result}");
    assert_eq!(result["hits"], json!([]));

    // A later policy cannot add vectors to this live publication.
    change_policy(&config, |policy| {
        policy.schema_version = fyrr_core::SchemaVersion::new(5, 0);
        policy.settings.embedding = Some(fyrr_core::config::EmbeddingConfig::default().identity());
    })
    .await;
    let denied = (503, json!({"error":"authorization_unavailable"}));
    for (tool, args) in [
        ("query", json!({"query":"alpha","consistency":"strong"})),
        ("fetch", json!({"source_id":"_api","root_id":"a"})),
    ] {
        assert_eq!(
            reader
                .post(&key, &format!("dense-fixture/{tool}"), &args)
                .await,
            denied
        );
    }
    let report = reader
        .client
        .get(format!("{}/v1/namespaces/dense-fixture", reader.base))
        .bearer_auth(secret(super::write_service::ADMIN_KEY))
        .send()
        .await
        .unwrap();
    assert_eq!(report.status(), denied.0);
    assert_eq!(report.json::<Value>().await.unwrap(), denied.1);

    // Conversely, public reads cannot lose their pinned embedding profile.
    let (config, root, writer) = super::write_service::started("open = true").await;
    let row = |id: &str| json!({"id":id,"text":"alpha","vector":vector(0, 1024)});
    let rows = json!({"upserts":[row("a"), row("b")]});
    assert_eq!(writer.post(WRITE_KEY, "dense-fixture", &rows).await.0, 200);
    drop(writer);
    // It names nobody and has no hashing key.
    let text = std::fs::read_to_string(&config).unwrap();
    let text = text.split_once("[[identity.api_keys]]").unwrap().0;
    let nobody = text
        .replace_exactly(
            "stdio_user = \"fixture-subject\"\nstdio_readers = [\"grp:allow\"]\n",
            "",
            1,
        )
        .replace_exactly(
            "hashing_key = { env = \"FYRR_TEST_SECRET\" }",
            "hashing_key = { env = \"FYRR_TEST_ABSENT\" }",
            1,
        );
    let variant = root.join("public.toml");
    std::fs::write(&variant, nobody).unwrap();
    let public = Reader::start_appended(&variant, &root, |address, base| {
        format!("\n[reader.http]\nlisten='{address}'\npublic_url='{base}/mcp'\npublic_read=true\n")
    })
    .await;
    let ask = |body: Value| {
        public
            .client
            .post(format!("{}/v1/namespaces/dense-fixture/query", public.base))
            .json(&body)
            .send()
    };
    // Nobody is signed in, and a name still has its second page.
    for consistency in ["cached", "strong"] {
        let mut body = json!({"query":"alpha","query_match":"identifier","retrieval":"lexical",
                              "limit":1,"consistency":consistency});
        for (root, last) in [("a", false), ("b", true)] {
            let answer: Value = ask(body.clone()).await.unwrap().json().await.unwrap();
            assert_eq!(answer["hits"][0]["root_id"], root, "{answer}");
            assert_eq!(answer["identifier"]["complete"], last);
            body["cursor"] = answer["identifier"]["next_cursor"].clone();
        }
        body["cursor"] = json!(format!("1.0.{}", "0".repeat(64)));
        assert_eq!(ask(body).await.unwrap().status(), 409);
    }
    let query = || {
        ask(json!({"query":"alpha","consistency":"strong",
                   "filter":{"field":"root_id","op":"eq","value":"a"}}))
    };
    let hits = async || query().await.unwrap().json::<Value>().await.unwrap()["hits"].clone();
    assert_eq!(hits().await[0]["root_id"], "a");
    let change = |action| change_document(&config, action, "_api", "a");
    assert_eq!(change("hide")["schema_version"], "7.0");
    assert_eq!(hits().await, json!([]));
    assert_eq!(change("show")["schema_version"], "5.0");
    assert_eq!(hits().await[0]["root_id"], "a");
    change_policy(&config, |policy| {
        policy.schema_version = fyrr_core::SchemaVersion::new(6, 0);
        policy.settings.embedding = None;
    })
    .await;
    let answer = query().await.unwrap();
    assert_eq!(answer.status(), denied.0);
    assert_eq!(answer.json::<Value>().await.unwrap(), denied.1);
}

/// The `root_id`s of a `search` through `/mcp` as the read key, or its error
/// code, after asserting that the JSON `query` route answers the same.
async fn phrase_search(reader: &Reader, mut arguments: Value) -> Result<Vec<String>, String> {
    arguments["output"] = json!("metadata");
    let roots = |answer: &Value| -> Vec<String> {
        let hits = answer["hits"].as_array().unwrap();
        hits.iter()
            .map(|hit| hit["root_id"].as_str().unwrap().to_owned())
            .collect()
    };
    let key = secret(READ_KEY);
    let result = reader.call(&key, 1, "search", arguments.clone()).await;
    let mcp = match result["isError"].as_bool().unwrap() {
        false => Ok(roots(&result["structuredContent"])),
        true => Err(result["structuredContent"]["code"]
            .as_str()
            .unwrap()
            .to_owned()),
    };
    let (status, answer) = reader.post(key, "dense-fixture/query", &arguments).await;
    let query = match status {
        200 => Ok(roots(&answer)),
        _ => Err(answer["error"].as_str().unwrap().to_owned()),
    };
    assert_eq!(mcp, query, "{arguments}");
    mcp.map(|mut roots| {
        roots.sort();
        roots
    })
}

/// `search` takes the `phrase` of the JSON `query` route and answers as it
/// does, for a text and a vector ranking, on what the caller may read; a slop
/// above 0, a listing and a namespace without token positions are refused.
#[tokio::test]
#[ignore = "real writer and reader executables on local storage; scripts/ci"]
async fn tools_search_requires_a_phrase_as_the_json_query_does_on_storage() {
    let (_root, _writer, reader) = phrase_fixture(true).await;
    let refused = Err("invalid_argument".to_owned());
    for ranking in [
        json!({"query": "alpha"}),
        json!({"vector": vector(7, 1024)}),
    ] {
        let with = |text: &str, slop: u32| {
            let mut arguments = ranking.clone();
            arguments["phrase"] = json!({"text": text, "slop": slop});
            arguments
        };
        let search = |arguments| phrase_search(&reader, arguments);
        assert_eq!(search(ranking.clone()).await.unwrap(), ["a", "b", "c", "e"]);
        assert_eq!(search(with("alpha beta", 0)).await.unwrap(), ["a"]);
        assert_eq!(search(with("beta alpha", 0)).await.unwrap(), ["b"]);
        assert!(
            search(with("beta gamma alpha", 0))
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(search(with("alpha beta", 1)).await, refused);
    }
    let listing = json!({"order_by": [{"field": "root_id", "direction": "asc"}],
                         "phrase": {"text": "alpha beta"}});
    assert_eq!(phrase_search(&reader, listing).await, refused);

    let (_root, _writer, reader) = phrase_fixture(false).await;
    for ranking in [
        json!({"query": "alpha"}),
        json!({"vector": vector(0, 1024)}),
    ] {
        assert_eq!(
            phrase_search(&reader, ranking.clone()).await.unwrap().len(),
            4
        );
        let mut arguments = ranking;
        arguments["phrase"] = json!({"text": "alpha beta"});
        assert_eq!(phrase_search(&reader, arguments).await, refused);
    }
}

/// The `aggregate` tool counts as the JSON `aggregate` route does, for the
/// same key over the same publication: a root of two records counts once, a
/// document one of two keys may not read changes only the other key's counts,
/// an empty selection counts 0, and a selection past the row bound is `busy`.
#[tokio::test]
#[ignore = "real writer and reader executables on local storage; scripts/ci"]
async fn tools_aggregate_counts_as_the_json_route_does_on_storage() {
    const ALLOW_KEY: usize = 46;
    const BOTH_KEY: usize = 47;
    let (config, root) = setup();
    let prefix = std::fs::read_to_string(&config)
        .unwrap()
        .split("[[sources]]")
        .next()
        .unwrap()
        .to_owned();
    let text = format!(
        "{prefix}\n[[sources]]\nid='allowed'\ntype='sentinel-docs'\npermissions='sync'\nintervals={{ permissions='30m' }}\n[sources.scope]\nfixture='{}'\n\
         [[identity.api_keys]]\nname='allow'\nkey={{env='FYRR_TEST_ALLOW_KEY'}}\nreaders=['grp:allow']\n\
         [[identity.api_keys]]\nname='both'\nkey={{env='FYRR_TEST_BOTH_KEY'}}\nreaders=['grp:allow','grp:deny']\n",
        root.join("documents.json").display()
    );
    std::fs::write(&config, &text).unwrap();
    let vector: Vec<f32> = (0..1024).map(|d| ((d + 7) as f32).sin()).collect();
    let documents: Vec<Value> = [
        ("o1", "web", "open", "grp:allow"),
        ("o2", "web", "open", "grp:allow"),
        ("c1", "web", "closed", "grp:allow"),
        ("o3", "api", "open", "grp:allow"),
        ("hidden", "web", "open", "grp:deny"),
    ]
    .into_iter()
    .map(|(id, project, status, reader)| {
        let (first, text) = (format!("heading of {id}"), format!("body of {id}"));
        for chunk in [&first, &text] {
            root.embedding.insert_both(chunk, vector.clone());
        }
        json!({"id": id, "first_text": first, "text": text, "readers": [reader],
               "title": id, "author": "Ada", "project": project, "status": status})
    })
    .collect();
    std::fs::write(
        root.join("documents.json"),
        serde_json::to_vec(&json!({"documents": documents, "cursor": "one"})).unwrap(),
    )
    .unwrap();
    success(&config, &["writer", "namespace", "create"]);
    sync_fixture(&config);
    // The writer binds each key to its readers with the key's secret.
    for command in ["keys", "commit"] {
        let output = super::hosts::host_command(&config)
            .args(["writer", command])
            .env("FYRR_TEST_ALLOW_KEY", secret(ALLOW_KEY))
            .env("FYRR_TEST_BOTH_KEY", secret(BOTH_KEY))
            .output()
            .unwrap();
        assert!(output.status.success(), "{}", report(&output));
    }
    let reader = Reader::start_http(&config, &root).await;
    // The groups `/mcp` answers `key`, after asserting that the JSON route answers the same.
    let groups = async |key: usize, arguments: Value| -> Value {
        let token = secret(key);
        let mcp = body(reader.call(&token, 1, "aggregate", arguments.clone()).await);
        let (status, json) = reader
            .post(&token, "dense-fixture/aggregate", &arguments)
            .await;
        assert_eq!(status, 200, "{arguments}");
        assert_eq!(mcp["groups"], json["groups"], "{arguments}");
        mcp["groups"].clone()
    };
    for arguments in [
        json!([[{"op":"count"}], null, null, null]),
        json!({"aggregations":[["count", null]]}),
    ] {
        let (status, response) = reader
            .post(&secret(ALLOW_KEY), "dense-fixture/aggregate", &arguments)
            .await;
        assert_eq!(status, 400, "{arguments}");
        assert_eq!(response["error"], "invalid_argument");
    }
    let count = json!([{"op": "count"}]);
    let web = json!({"field": "project", "op": "eq", "value": "web"});
    let open_web = json!({"and": [web, {"field": "status", "op": "eq", "value": "open"}]});
    for (key, open) in [(ALLOW_KEY, 2), (BOTH_KEY, 3)] {
        assert_eq!(
            groups(key, json!({"filter": open_web, "aggregations": count})).await,
            json!([{"key": [], "values": [open]}])
        );
        assert_eq!(
            groups(
                key,
                json!({"filter": web, "group_by": ["status"], "aggregations": count})
            )
            .await,
            json!([{"key": ["closed"], "values": [1]}, {"key": ["open"], "values": [open]}])
        );
        let none = json!({"field": "project", "op": "eq", "value": "none"});
        assert_eq!(
            groups(key, json!({"filter": none, "aggregations": count})).await,
            json!([{"key": [], "values": [0]}])
        );
    }
    let fetched = body(
        reader
            .call(
                &secret(ALLOW_KEY),
                2,
                "fetch",
                json!({"source_id": "allowed", "root_id": "o1"}),
            )
            .await,
    );
    assert_eq!(
        fetched["documents"][0]["records"].as_array().unwrap().len(),
        2
    );
    assert_eq!(
        groups(
            ALLOW_KEY,
            json!({"group_by": ["root_id"], "aggregations": count})
        )
        .await,
        json!([
            {"key": ["c1"], "values": [1]},
            {"key": ["o1"], "values": [1]},
            {"key": ["o2"], "values": [1]},
            {"key": ["o3"], "values": [1]},
        ])
    );
    error(
        reader
            .call(
                &secret(ALLOW_KEY),
                3,
                "aggregate",
                json!({"aggregations": []}),
            )
            .await,
        "invalid_argument",
    );

    let bound = root.join("bounded.toml");
    std::fs::write(
        &bound,
        text.replace_exactly("nprobes = 1", "nprobes = 1\nfilter_count_max_rows = 1", 1),
    )
    .unwrap();
    error(
        Mcp::open(&bound).call("aggregate", json!({"aggregations": count})),
        "scan_limit_exceeded",
    );
}

/// Whether a document, by number, is selected.
type Selects = fn(usize) -> bool;

/// `aggregate`, `list_filters` and a listing read under the permission
/// predicate alone: subjects that read 1, 10 and all of 100 documents, and one
/// that reads none, beside a document of a source with fixed readers, each count
/// and list exactly their own under wide and narrow filters, alone and side by
/// side; a text search between them still selects its rows, a subject whose
/// rights change reads under the new ones, and a right revoked while a count or
/// a listing reads refuses its answer.
#[tokio::test]
#[ignore = "real writer and reader executables on local storage; scripts/ci"]
async fn tools_counts_and_listings_hold_the_permission_predicate_of_each_subject_on_storage() {
    use super::boundary::{BoundaryHook, proxy_at_boundary};
    use std::sync::{Arc, atomic::AtomicBool};
    // A key per share of the documents, and the documents it reads. Document
    // 100 is of the source with fixed readers: no project, status or label.
    let reads: [(&str, Selects); 4] = [
        ("one", |n| n == 50),
        ("ten", |n| n % 10 == 0),
        ("all", |n| n < 100),
        ("none", |_| false),
    ];
    let variable = |name: &str| format!("FYRR_TEST_COUNT_{}", name.to_uppercase());
    let (config, root) = setup();
    let text = std::fs::read_to_string(&config).unwrap();
    let prefix = text.split("[[sources]]").next().unwrap().replace_exactly(
        "stdio_readers = [\"grp:allow\"]",
        "stdio_readers = [\"grp:ten\"]",
        1,
    );
    let mut text = format!(
        "{prefix}\n[[sources]]\nid='allowed'\ntype='sentinel-docs'\npermissions='sync'\nintervals={{ permissions='30m' }}\n[sources.scope]\nfixture='{}'\n\
         [[sources]]\nid='fixed'\ntype='local-files'\npermissions='fixed'\nreaders=['grp:ten']\n[sources.scope]\npaths=['{}']\n",
        root.join("documents.json").display(),
        root.join("fixed").display()
    );
    std::fs::create_dir(root.join("fixed")).unwrap();
    std::fs::write(root.join("fixed/one.txt"), "fixture document 0").unwrap();
    for (name, _) in reads {
        text += &format!(
            "[[identity.api_keys]]\nname='{name}'\nkey={{env='{}'}}\nreaders=['grp:{name}']\n",
            variable(name)
        );
    }
    std::fs::write(&config, &text).unwrap();
    let vector: Vec<f32> = (0..1024).map(|d| ((d + 7) as f32).sin()).collect();
    let documents: Vec<Value> = (0..100)
        .map(|n| {
            let body = format!("body of {n}");
            root.embedding.insert_both(&body, vector.clone());
            let readers: Vec<String> = reads
                .iter()
                .filter(|(_, holds)| holds(n))
                .map(|(name, _)| format!("grp:{name}"))
                .collect();
            // One, five or twelve records, one a section, so pages end inside
            // the rows of a document of each size.
            let sections: Vec<Value> = (0..[1, 5, 12][n % 3])
                .map(|section| json!({"text": body, "readers": null,
                                     "location": {"kind": "heading", "label": format!("t{section}")}}))
                .collect();
            let mut attributes = vec![format!("test.label=t{n}"), "assignee=Řehoř".into(), "assignee=Řehoř".into()];
            if n == 1 {
                attributes.push(format!("long={}", "é".repeat(193)));
                attributes.push(format!("long={}", "é".repeat(192)));
                attributes.extend((0..16).map(|i| format!("z{i:02}=extra")));
            }
            json!({"id": format!("d{n:02}"), "text": body, "readers": readers, "title": "t", "attributes":attributes,
                   "sections": sections,
                   "author": "Ada", "updated_at": format!("2026-09-{:02}T12:00:00+00:00", 10 + n % 3),
                   "project": (n % 5 != 0).then_some("web"),
                   "status": if n % 4 == 0 {"open"} else {"closed"},
                   "labels": if n % 2 == 0 {vec!["even"]} else {vec![]}})
        })
        .collect();
    std::fs::write(
        root.join("documents.json"),
        serde_json::to_vec(&json!({"documents": documents, "cursor": "one"})).unwrap(),
    )
    .unwrap();
    success(&config, &["writer", "namespace", "create"]);
    sync_fixture(&config);
    let key = |name: &str| secret(60 + reads.iter().position(|(key, _)| *key == name).unwrap());
    let writer = {
        let keys = reads.map(|(name, _)| (variable(name), key(name)));
        move |config: &Path, command: &str| {
            let output = super::hosts::host_command(config)
                .args(["writer", command])
                .envs(keys.clone())
                .output()
                .unwrap();
            assert!(output.status.success(), "{}", report(&output));
        }
    };
    writer(&config, "keys");
    writer(&config, "commit");

    // The key `all` keeps no right in `revoked`, which the writer publishes
    // when the armed observer sees a count or a listing read the rows.
    let revoked = root.join("revoked.toml");
    std::fs::write(
        &revoked,
        text.replace_exactly("readers=['grp:all']", "readers=['grp:none']", 1),
    )
    .unwrap();
    let armed = Arc::new(AtomicBool::new(false));
    let hook: BoundaryHook = {
        let (armed, revoked, writer) = (armed.clone(), revoked.clone(), writer.clone());
        Arc::new(move |request, _, after| {
            if !after
                && request.starts_with("GET ")
                && request.contains("/dataset.lance/data/")
                && armed.swap(false, Ordering::SeqCst)
            {
                writer(&revoked, "commit");
                // Two version check intervals, after which every head read is newer.
                std::thread::sleep(std::time::Duration::from_secs(3));
            }
            false
        })
    };
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    let (proxy, observer) = proxy_at_boundary(endpoint.clone(), Arc::default(), hook);
    let proxied = root.join("proxied.toml");
    std::fs::write(
        &proxied,
        text.replace_exactly(&endpoint, &proxy, 1)
            .replace_exactly("mirror_max_bytes = 16777216", "mirror_max_bytes = 0", 1)
            .replace_exactly("[reader]", "[reader]\nversion_check_interval = '1s'", 1),
    )
    .unwrap();
    let reader = Reader::start_appended(&proxied, &root, |address, base| {
        format!("\n[reader.http]\nlisten='{address}'\npublic_url='{base}/mcp'\nuser_requests_per_minute=100000\n")
    })
    .await;
    for source in ["allowed", "unknown"] {
        let request = json!({"me":"author","order":"updated_at","sources":[source]});
        assert_eq!(
            reader
                .post(key("all"), "dense-fixture/query", &request)
                .await,
            (400, json!({"error":"me_requires_linked_account"}))
        );
    }
    let count = json!([{"op": "count"}]);
    let by =
        |field: &str, op: &str, value: Value| json!({"field": field, "op": op, "value": value});
    // Every filter and the documents it selects; a null matches no comparison.
    let filters: [(Value, Selects); 9] = [
        (Value::Null, |_| true),
        (by("status", "eq", json!("open")), |n| n % 4 == 0 && n < 100),
        (by("status", "ne", json!("open")), |n| n % 4 != 0),
        (by("project", "eq", Value::Null), |n| n % 5 == 0),
        (by("project", "ne", json!("api")), |n| n % 5 != 0),
        (json!({"not": by("project", "eq", json!("web"))}), |_| false),
        (by("labels", "contains", json!("even")), |n| {
            n % 2 == 0 && n < 100
        }),
        (by("labels", "contains_none", json!(["even"])), |n| {
            n % 2 != 0 || n == 100
        }),
        (by("root_id", "eq", json!("d50")), |n| n == 50),
    ];
    let counted = async |name: &str, filter: &Value| -> Value {
        let mut arguments = json!({"aggregations": count});
        if !filter.is_null() {
            arguments["filter"] = filter.clone();
        }
        body(reader.call(&key(name), 1, "aggregate", arguments).await)["groups"][0]["values"][0]
            .clone()
    };
    for (filter, selects) in &filters {
        for (name, holds) in reads {
            let expected = (0..=100).filter(|n| holds(*n) && selects(*n)).count();
            assert_eq!(counted(name, filter).await, expected, "{name} {filter}");
        }
    }
    for (name, holds) in reads {
        let listed = body(
            reader
                .call(
                    &key(name),
                    2,
                    "list_filters",
                    json!({"include_sources":true}),
                )
                .await,
        );
        let times = listed["sources"]["last_read_at"].as_object().unwrap();
        let expected = match name {
            "ten" => vec!["allowed", "fixed"],
            "none" => vec![],
            _ => vec!["allowed"],
        };
        assert_eq!(times.keys().collect::<Vec<_>>(), expected);
        assert!(times.values().all(Value::is_string));
        assert!(
            listed["sources"]["note"]
                .as_str()
                .unwrap()
                .contains("not connected or not allowed")
        );
        let web = (0..=100).filter(|n| holds(*n) && n % 5 != 0).count();
        let expected = if web == 0 {
            json!([])
        } else {
            json!([{"value": "web", "count": web}])
        };
        assert_eq!(listed["projects"]["values"], expected, "{name}");
        let labels = &listed["attributes"]["test.label"];
        match name {
            "all" => {
                assert_eq!(labels, &json!({"status":"too_many","values":[]}));
                assert_eq!(listed["attributes_truncated"], true);
                assert_eq!(listed["attributes"].as_object().unwrap().len(), 16);
                assert!(listed["attributes"]["z13"].is_null());
                assert_eq!(
                    listed["attributes"]["long"]["values"],
                    json!([{"value":"é".repeat(192),"count":1}])
                );
                assert_eq!(
                    listed["attributes"]["assignee"]["values"],
                    json!([{"value":"Řehoř","count":100}])
                );
            }
            "none" => assert_eq!(listed["attributes"], json!({})),
            _ => assert_eq!(
                labels["values"].as_array().unwrap().len(),
                (0..100).filter(|n| holds(*n)).count()
            ),
        }
        // The rows of a `search` are still those of its caller.
        let searched = body(
            reader
                .call(
                    &key(name),
                    3,
                    "search",
                    json!({"order": "updated_at", "limit": 75, "output": "metadata"}),
                )
                .await,
        );
        let expected = (0..=100).filter(|n| holds(*n)).count().min(75);
        assert_eq!(
            searched["hits"].as_array().unwrap().len(),
            expected,
            "{name}"
        );
    }
    for _ in 0..8 {
        let (all, ten, one, none) = tokio::join!(
            counted("all", &Value::Null),
            counted("ten", &Value::Null),
            counted("one", &Value::Null),
            counted("none", &Value::Null),
        );
        assert_eq!([all, ten, one, none], [100, 11, 1, 0].map(Value::from));
    }

    // A listing names only its caller's documents, in order and page by page,
    // ties on the document key; a document has several rows. Document 100 has no
    // time and is last.
    let listed = async |name: &str, arguments: Value| -> Value {
        let mut arguments = arguments;
        arguments["output"] = json!("metadata");
        body(reader.call(&key(name), 5, "search", arguments).await)
    };
    let roots = |answer: &Value| -> Vec<String> {
        let hits = answer["hits"].as_array().unwrap().iter();
        hits.map(|hit| hit["root_id"].as_str().unwrap().to_owned())
            .collect()
    };
    let asc = |field: &str| json!({"field": field, "direction": "asc"});
    let by_key = json!([asc("source_id"), asc("root_id")]);
    let document = |n: usize| match n {
        100 => "one.txt".to_owned(),
        n => format!("d{n:02}"),
    };
    // The record a hit names: the least `record_id` of its document's
    // readable rows, whatever the order. A record id is a digest, so the rows
    // of a document do not arrive in its order.
    let mut least = std::collections::HashMap::<String, String>::new();
    for (filter, selects) in &filters {
        for (name, holds) in reads {
            let mut expected: Vec<_> = (0..=100).filter(|n| holds(*n) && selects(*n)).collect();
            for (order, rank) in [
                (
                    json!({"order": "updated_at"}),
                    (|n| match n {
                        100 => (4, 100),
                        n => (3 - n % 3, n),
                    }) as fn(usize) -> (usize, usize),
                ),
                (json!({"order_by": [asc("root_id")]}), |n| (0, n)),
                (json!({"order_by": by_key}), |n| (0, n)),
            ] {
                expected.sort_by_key(|n| rank(*n));
                let expected: Vec<_> = expected.iter().map(|n| document(*n)).collect();
                let (mut paged, mut offset) = (Vec::new(), 0);
                loop {
                    let mut arguments = order.clone();
                    if !filter.is_null() {
                        arguments["filter"] = filter.clone();
                    }
                    arguments["limit"] = json!(40);
                    arguments["offset"] = json!(offset);
                    let answer = listed(name, arguments).await;
                    let page = roots(&answer);
                    for hit in answer["hits"].as_array().unwrap() {
                        let root = hit["root_id"].as_str().unwrap();
                        if !least.contains_key(root) {
                            let arguments = json!({"source_id": hit["source_id"], "root_id": root});
                            let fetched =
                                body(reader.call(&key(name), 6, "fetch", arguments).await);
                            let records = fetched["documents"][0]["records"].as_array().unwrap();
                            let ids = records.iter().map(|r| r["record_id"].as_str().unwrap());
                            least.insert(root.to_owned(), ids.min().unwrap().to_owned());
                        }
                        assert_eq!(hit["record_id"], least[root], "{name} {order} {root}");
                    }
                    // A page is full until the documents run out.
                    assert_eq!(
                        page.len(),
                        40.min(expected.len() - offset),
                        "{name} {filter} {order} {offset}"
                    );
                    if page.is_empty() {
                        // An empty page reports no work, whoever asks.
                        assert_eq!(
                            answer["metadata"]["telemetry"],
                            json!(fyrr_core::mcp::Telemetry::default()),
                            "{answer}"
                        );
                        break;
                    }
                    offset += page.len();
                    paged.extend(page);
                }
                assert_eq!(paged, expected, "{name} {filter} {order}");
                // An offset past the last document is an empty page.
                let mut past = order.clone();
                if !filter.is_null() {
                    past["filter"] = filter.clone();
                }
                past["offset"] = json!(expected.len() + 1);
                assert!(
                    roots(&listed(name, past).await).is_empty(),
                    "{name} {order}"
                );
            }
        }
    }
    let exported = async |name: &str| -> Vec<String> {
        let (mut seen, mut last) = (Vec::new(), Value::Null);
        loop {
            let mut arguments = json!({"order_by": by_key, "limit": 30});
            if !last.is_null() {
                let (source, root) = (&last["source_id"], &last["root_id"]);
                arguments["filter"] = json!({"or": [
                    by("source_id", "gt", source.clone()),
                    {"and": [by("source_id", "eq", source.clone()), by("root_id", "gt", root.clone())]},
                ]});
            }
            let answer = listed(name, arguments).await;
            let Some(end) = answer["hits"].as_array().unwrap().last() else {
                return seen;
            };
            last = end.clone();
            seen.extend(roots(&answer));
        }
    };
    for _ in 0..4 {
        let (all, ten, one, none) = tokio::join!(
            exported("all"),
            exported("ten"),
            exported("one"),
            exported("none")
        );
        for (seen, (name, holds)) in [one, ten, all, none].into_iter().zip(reads) {
            let expected: Vec<_> = (0..=100).filter(|n| holds(*n)).map(document).collect();
            assert_eq!(seen, expected, "{name}");
        }
    }

    // Over stdio a reader keeps the mask of its subject between requests; a
    // count or a listing under new rights leaves the next search to build the
    // new one.
    let mut client = Mcp::open(&config);
    let mut ask = |name: &str| -> Option<usize> {
        let response = match name {
            "list_filters" => client.call(name, json!({"include_sources":true})),
            "aggregate" => client.call(name, json!({"aggregations": count})),
            "listing" => client.call(
                "search",
                json!({"order": "updated_at", "output": "metadata"}),
            ),
            _ => client.call(
                name,
                json!({"query": "body document", "limit": 50, "output": "metadata"}),
            ),
        };
        if response["isError"] == true {
            error(response, "authorization_unavailable");
            return None;
        }
        let answer = body(response);
        Some(match name {
            "list_filters" => answer["sources"]["last_read_at"].as_object().unwrap().len(),
            "aggregate" => {
                usize::try_from(answer["groups"][0]["values"][0].as_u64().unwrap()).unwrap()
            }
            _ => answer["hits"].as_array().unwrap().len(),
        })
    };
    assert_eq!(ask("list_filters"), Some(2));
    // Withdrawing the only document removes the whole source from the reply.
    change_document(&config, "hide", "fixed", "one.txt");
    assert_eq!(ask("list_filters"), Some(1));
    change_document(&config, "show", "fixed", "one.txt");
    assert_eq!(ask("list_filters"), Some(2));
    assert_eq!(ask("aggregate"), Some(11));
    assert_eq!(ask("listing"), Some(11));
    assert_eq!(ask("search"), Some(11));
    let fewer = root.join("fewer.toml");
    std::fs::write(
        &fewer,
        text.replace_exactly(
            "stdio_readers = [\"grp:ten\"]",
            "stdio_readers = [\"grp:one\"]",
            1,
        ),
    )
    .unwrap();
    writer(&fewer, "commit");
    wait_until(
        "the rights change",
        std::time::Duration::from_secs(60),
        std::time::Duration::ZERO,
        || match ask("aggregate") {
            Some(1) => Ok(()),
            count => Err(count),
        },
    );
    assert_eq!(ask("listing"), Some(1));
    assert_eq!(ask("search"), Some(1));
    assert_eq!(ask("listing"), Some(1));
    assert_eq!(ask("aggregate"), Some(1));
    assert_eq!(ask("list_filters"), Some(1));
    drop(client);

    let second = json!({"order_by": by_key, "offset": 40, "limit": 40, "deadline_ms": 120_000});
    assert_eq!(roots(&listed("all", second.clone()).await).len(), 40);
    armed.store(true, Ordering::SeqCst);
    error(
        reader.call(&key("all"), 6, "search", second.clone()).await,
        "authorization_unavailable",
    );
    assert!(!armed.load(Ordering::SeqCst), "the listing read no row");
    let after = body(
        reader
            .call(
                &key("all"),
                7,
                "list_filters",
                json!({"include_sources":true}),
            )
            .await,
    );
    assert_eq!(after["sources"]["last_read_at"], json!({}));
    // The next page is read under the new rights, as is a page read again.
    for offset in [0, 40, 80] {
        let mut page = second.clone();
        page["offset"] = json!(offset);
        assert!(roots(&listed("all", page).await).is_empty(), "{offset}");
    }
    writer(&config, "commit");
    wait_until_async(
        "the rights return",
        std::time::Duration::from_secs(60),
        std::time::Duration::from_millis(100),
        async || {
            let count = counted("all", &Value::Null).await;
            (count == 100).then_some(()).ok_or(count)
        },
    )
    .await;

    armed.store(true, Ordering::SeqCst);
    let refused = reqwest::Client::new()
        .post(format!(
            "{}/v1/namespaces/dense-fixture/aggregate",
            reader.base
        ))
        .bearer_auth(key("all"))
        .json(&json!({"aggregations": count, "deadline_ms": 120_000}))
        .send()
        .await
        .unwrap();
    assert!(!armed.load(Ordering::SeqCst), "the count read no row");
    let status = refused.status();
    let refused: Value = refused.json().await.unwrap();
    assert_eq!(
        refused,
        json!({"error": "authorization_unavailable"}),
        "{status}"
    );
    drop(reader);
    drop(observer);
}

/// Near words follow the caller's grant through `rebuild_admission`: the
/// reader's own test runs on two fixed sources, `docs` with `zezra` and
/// `abfyrr-state-x` with sixty earlier words one edit from `zebra`, as a key
/// granted both and as one granted `docs` alone.
#[tokio::test]
#[ignore = "real executable, reader libtest and local storage; scripts/ci"]
async fn tools_fuzzy_checks_follow_the_grant_on_storage() {
    const FULL_KEY: usize = 48;
    const PARTIAL_KEY: usize = 49;
    let (config, root) = setup();
    let prefix = std::fs::read_to_string(&config)
        .unwrap()
        .split("[[sources]]")
        .next()
        .unwrap()
        .to_owned();
    let source = |id: &str, readers: &str, fixture: &Path| {
        format!(
            "[[sources]]\nid='{id}'\ntype='sentinel-docs'\npermissions='fixed'\nreaders=[{readers}]\n[sources.scope]\nfixture='{}'\n",
            fixture.display()
        )
    };
    let (docs, other) = (root.join("docs.json"), root.join("other.json"));
    std::fs::write(
        &config,
        format!(
            "{prefix}\n{}{}[[identity.api_keys]]\nname='full'\nkey={{env='FYRR_TEST_FULL_KEY'}}\nreaders=['grp:docs','grp:other']\n\
             [[identity.api_keys]]\nname='partial'\nkey={{env='FYRR_TEST_PARTIAL_KEY'}}\nreaders=['grp:docs']\n",
            source("docs", "'grp:docs'", &docs),
            source("abfyrr-state-x", "'grp:other'", &other),
        ),
    )
    .unwrap();
    // Sixty words one edit from `zebra`, its first letter kept, that sort before `zezra`.
    let mut words = Vec::new();
    for position in 1..5 {
        for letter in 'a'..='y' {
            let mut word: Vec<char> = "zebra".chars().collect();
            word[position] = letter;
            let word: String = word.into_iter().collect();
            if word != "zebra" && word.as_str() < "zezra" && !words.contains(&word) {
                words.push(word);
            }
        }
    }
    words.truncate(60);
    let vector: Vec<f32> = (0..1024).map(|d| ((d + 7) as f32).sin()).collect();
    root.embedding.insert_both("zebra", vector.clone());
    for (path, grant, texts) in [
        (&docs, "grp:docs", vec!["zezra".to_owned()]),
        (&other, "grp:other", words),
    ] {
        let documents: Vec<Value> = texts
            .iter()
            .map(|text| {
                root.embedding.insert_both(text, vector.clone());
                json!({"id": text, "text": text, "title": text, "author": "Ada", "readers": [grant]})
            })
            .collect();
        std::fs::write(
            path,
            serde_json::to_vec(&json!({"documents": documents, "cursor": "one"})).unwrap(),
        )
        .unwrap();
    }
    success(&config, &["writer", "namespace", "create"]);
    sync_fixture(&config);
    for command in ["keys", "commit"] {
        let output = super::hosts::host_command(&config)
            .args(["writer", command])
            .env("FYRR_TEST_FULL_KEY", secret(FULL_KEY))
            .env("FYRR_TEST_PARTIAL_KEY", secret(PARTIAL_KEY))
            .output()
            .unwrap();
        assert!(output.status.success(), "{}", report(&output));
    }
    let output = Command::new(std::env::var_os("FYRR_ROUTING_TEST_BINARY").unwrap())
        .args([
            "search::fts_partition_tests::fuzzy_checks_follow_the_grant_on_storage",
            "--exact",
            "--ignored",
            "--nocapture",
        ])
        .env("FYRR_TEST_FUZZY_CONFIG", &config)
        .env("FYRR_TEST_FUZZY_FULL", secret(FULL_KEY))
        .env("FYRR_TEST_FUZZY_PARTIAL", secret(PARTIAL_KEY))
        .output()
        .unwrap();
    let (stdout, stderr) = (
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
    assert!(output.status.success(), "{stdout}\n{stderr}");
    assert!(stdout.contains("1 passed; 0 failed"), "{stdout}");
}

#[test]
#[ignore = "real executable and local storage; scripts/ci"]
fn tools_sync_summarizes_each_source_only_on_a_terminal() {
    let (config, root) = setup_sized(Backend::Local, 0);
    let sources = root.join("sources");
    std::fs::write(sources.join("tajná poznámka.md"), "private text").unwrap();
    let scanned = sources.join("scan.pdf");
    let readable = sources.join("manual.pdf");
    let output = Command::new(common::repo().join("connectors/.venv/bin/python"))
        .current_dir(common::repo().join("connectors/tests"))
        .args([
            "-c",
            r#"
from documents import pdf
from pathlib import Path
import sys
Path(sys.argv[1]).write_bytes(pdf(scan=True))
Path(sys.argv[2]).write_bytes(pdf())
"#,
        ])
        .arg(&scanned)
        .arg(&readable)
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", report(&output));
    let text = common::without_embedding(&std::fs::read_to_string(&config).unwrap()).replace(
        "[sources.scope]",
        "[sources.scope]\ninclude_documents = true",
    );
    std::fs::write(&config, &text).unwrap();
    success(&config, &["writer", "namespace", "create"]);

    let terminal = |args: &[&str]| writer_terminal(&config, args);
    let mut lines = terminal(&["sync"]);
    lines.sort();
    assert_eq!(
        lines,
        [
            "allowed: 3 found, 2 new or updated, 1 without text, 0 quarantined.",
            "denied: 3 found, 2 new or updated, 1 without text, 0 quarantined.",
        ]
    );
    success(&config, &["writer", "commit"]);
    let status = || success(&config, &["writer", "status", "--sources"]);
    assert_eq!(status()["sources"]["allowed"]["documents"], 2);
    let unchanged = success(&config, &["writer", "sync", "allowed", "--kind", "content"]);
    assert_eq!(unchanged["stats"]["batches"], 0);
    assert_eq!(unchanged["stats"]["without_text"], 1);
    assert!(unchanged["stats"].get("quarantine_entries").is_none());
    std::fs::copy(scanned, readable).unwrap();
    std::fs::write(sources.join("invalid.txt"), [0xff]).unwrap();
    assert_eq!(
        terminal(&["sync", "allowed", "--kind", "content"]),
        [
            "allowed: 1 new or updated, 1 marked for deletion, 2 without text, 1 quarantined (document_invalid=1)."
        ]
    );
    success(&config, &["writer", "commit"]);
    let published = status();
    let row = &published["sources"]["allowed"];
    assert_eq!(row["documents"], 1);
    assert_eq!(row["without_text"], 2);
    assert_eq!(row["quarantine_entries"], json!({"document_invalid": 1}));
    let table = terminal(&["status", "--sources"]).join("\n");
    assert!(table.contains("document_invalid=1"), "{table}");
    assert!(table.contains("allowed content: 2 without text"), "{table}");
    let piped = success(
        &config,
        &["writer", "sync", "allowed", "--kind", "content", "--full"],
    );
    let forced = terminal(&["sync", "allowed", "--kind", "content", "--full", "--json"]);
    assert_eq!(forced.len(), 1);
    assert_eq!(serde_json::from_str::<Value>(&forced[0]).unwrap(), piped);
    assert_eq!(piped["stats"]["without_text"], 2);
    assert_eq!(
        piped["stats"]["quarantine_entries"],
        row["quarantine_entries"]
    );
    for marker in [
        "tajná",
        "private text",
        "scan.pdf",
        "manual.pdf",
        "Document number",
        "invalid.txt",
        "/sources/",
        "tajn%C3%A1",
        sources.to_str().unwrap(),
    ] {
        assert!(!forced[0].contains(marker));
        assert!(!published.to_string().contains(marker));
        assert!(!table.contains(marker));
    }
    let wiki = synthetic::Server::start("test_confluence.py");
    let source = format!(
        "{text}\n[[sources]]\nid='wiki'\ntype='confluence'\n{}\n\
         settings.api_endpoint='{}'\nsettings.site_url='https://example.atlassian.net'\n\
         settings.cloud_id='11111111-1111-4111-8111-111111111111'\n\
         settings.api_token={{env='FYRR_TEST_CONFLUENCE'}}\n\
         scope.spaces=[42]\nscope.include_attachments=true",
        synthetic::FIXED,
        wiki.endpoint
    );
    std::fs::write(&config, source).unwrap();
    assert_eq!(
        terminal(&["sync", "wiki", "--kind", "content"]),
        ["wiki: 1 new or updated, 1 without text, 1 too large, 1 unsupported type, 0 quarantined."]
    );
    let [line] = &terminal(&["sync", "wiki", "--kind", "content", "--json"])[..] else {
        panic!("one JSON report expected")
    };
    let report: Value = serde_json::from_str(line).unwrap();
    let published = status();
    let table = terminal(&["status", "--sources"]).join("\n");
    for key in ["without_text", "too_large", "unsupported_type"] {
        assert_eq!(report["stats"][key], 1);
        assert_eq!(published["sources"]["wiki"][key], 1);
        assert!(
            table.contains(&format!("wiki content: 1 {}", key.replace('_', " "))),
            "{table}"
        );
    }
}

#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn tools_mcp_follows_a_private_folder_on_storage() {
    use std::fs;
    use std::os::unix::fs::{PermissionsExt, symlink};
    use std::time::Duration;

    let sandbox = common::Sandbox::new("folder");
    let home = sandbox.output().join("home");
    let notes = home.join("mé poznámky");
    fs::create_dir(&notes).unwrap();
    for dir in [".git", "node_modules", ".venv", "target"] {
        fs::create_dir(notes.join(dir)).unwrap();
        fs::write(notes.join(dir).join("hidden.md"), "excluded").unwrap();
    }
    let keys = [
        ".env",
        ".env.local",
        ".ENV",
        "A.PEM",
        "id_ed25519",
        "private.pem",
        "secret.key",
    ];
    for file in keys {
        fs::write(notes.join(file), "excluded").unwrap();
    }
    let outside = sandbox.input("outside.md", "excluded");
    symlink(outside, notes.join("link.md")).unwrap();
    let command = |root: &Path| {
        let mut cmd = common::fyrr();
        cmd.arg("mcp")
            .arg(root)
            .env("HOME", &home)
            .env_remove("XDG_STATE_HOME");
        cmd
    };
    let open = |log: Option<&Path>| Mcp::spawn(&mut command(&notes), log);
    let chmod = |path: &std::path::Path, mode| {
        fs::set_permissions(path, fs::Permissions::from_mode(mode)).unwrap();
    };
    let blocked = notes.join("blocked");
    let alpha = notes.join("alpha.md");
    fs::create_dir(&blocked).unwrap();
    fs::write(blocked.join("private.md"), "private").unwrap();
    fs::write(&alpha, "private").unwrap();
    chmod(&blocked, 0);
    chmod(&alpha, 0);
    let denied = fs::File::open(&alpha).is_err();
    let mut first = open(None);
    first.send(json!({"jsonrpc":"2.0","id":"list","method":"tools/list"}));
    let list = first.read();
    let tools = list["result"]["tools"].as_array().unwrap();
    assert!(tools.iter().any(|t| t["name"] == "search"));
    let pending = first.call("search", json!({"query":"hello"}));
    let notice = &pending["structuredContent"];
    assert_eq!(notice["retryable"], true);
    assert!(notice["message"].as_str().unwrap().contains("indexing"));
    let mut second = open(None);
    let wait_failed = |client: &mut Mcp| {
        wait_until(
            "folder scan failure",
            Duration::from_secs(30),
            Duration::from_millis(250),
            || {
                let error = client.call("search", json!({"query":"outside"}));
                let notice = &error["structuredContent"];
                assert!(
                    notice["hits"].as_array().is_none_or(Vec::is_empty),
                    "{error}"
                );
                if notice["retryable"] == true
                    && notice["message"]
                        .as_str()
                        .is_some_and(|s| s.contains("scan failed"))
                {
                    Ok(())
                } else {
                    Err(error)
                }
            },
        );
    };
    if denied {
        chmod(&notes, 0);
        wait_failed(&mut second);
        chmod(&notes, 0o700);
    }
    let note = notes.join("čaj.md");
    let wait = |client: &mut Mcp, word: &str, count| {
        wait_until(
            "folder publication",
            Duration::from_secs(90),
            Duration::from_millis(250),
            || {
                let result = client.call("search", json!({"query": word}));
                if result["structuredContent"]["hits"]
                    .as_array()
                    .is_some_and(|hits| hits.len() == count)
                {
                    Ok(())
                } else {
                    Err(result)
                }
            },
        );
    };
    let sha = "0123456789abcdef0123456789abcdef01234567";
    let gap = "další text ".repeat(20);
    fs::write(
        &note,
        format!("{sha} hello světe {gap}reklamační řád {gap}mlčenlivosti {gap}byt"),
    )
    .unwrap();
    for client in [&mut first, &mut second] {
        wait(client, "hello", 1);
        let fetch = client.call("fetch", json!({"source_id":"folder","root_id":"čaj.md"}));
        assert!(body(fetch).to_string().contains("světe"));
        let excluded = client.call("search", json!({"query":"excluded"}));
        assert_eq!(body(excluded)["hits"], json!([]));
    }
    for (query, expected) in [
        ("reklamační řád", "reklamační řád"),
        ("reklamacni rad", "reklamační řád"),
        ("mlcenlivosti", "mlčenlivosti"),
        ("být", "byt"),
        (sha, sha),
    ] {
        let page = body(first.call("search", json!({"query":query,"excerpt_chars":40})));
        let excerpt = &page["hits"][0]["excerpt"];
        assert!(
            excerpt["text"]
                .as_str()
                .is_some_and(|s| s.contains(expected)),
            "{query}: {page}"
        );
    }
    if denied {
        wait(&mut first, "private", 0);
    }
    let mut dirs = fs::read_dir(home.join(".local/state/fyrr/mcp")).unwrap();
    let state = dirs.next().unwrap().unwrap().path();
    assert!(dirs.next().is_none());
    assert_eq!(
        fs::metadata(&state).unwrap().permissions().mode() & 0o777,
        0o700
    );
    let key = fs::metadata(state.join("key")).unwrap();
    assert_eq!(key.permissions().mode() & 0o777, 0o600);
    first.finish(false);
    fs::write(&note, "updated").unwrap();
    wait(&mut second, "updated", 1);
    chmod(&alpha, 0o600);
    chmod(&blocked, 0o700);
    let later = notes.join("later.md");
    fs::write(&later, "private").unwrap();
    wait(&mut second, "private", 3);
    if denied {
        chmod(&alpha, 0);
        chmod(&blocked, 0);
        fs::remove_file(&later).unwrap();
        wait(&mut second, "private", 0);
        let fetch = second.call(
            "fetch",
            json!({"documents":[
                {"source_id":"folder","root_id":"alpha.md"},
                {"source_id":"folder","root_id":"blocked/private.md"},
                {"source_id":"folder","root_id":"later.md"}
            ]}),
        );
        assert_eq!(body(fetch)["documents"], json!([]));
        chmod(&blocked, 0o700);
    }
    // Leave the directory itself in place, with no excluded entries either.
    for entry in fs::read_dir(&notes).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            fs::remove_dir_all(path).unwrap();
        } else if path != note {
            fs::remove_file(path).unwrap();
        }
    }
    let marker = state.join("folder.failed");
    let fetch_note =
        |client: &mut Mcp| client.call("fetch", json!({"source_id":"folder","root_id":"čaj.md"}));
    let config = fyrr_core::config::load(&state.join("folder.toml")).unwrap();
    let log = home.join("busy.log");
    let wait_busy = || {
        wait_until(
            "content lease contention",
            Duration::from_secs(30),
            Duration::from_millis(100),
            || {
                let text = fs::read_to_string(&log).unwrap();
                text.contains("code=sync_busy").then_some(()).ok_or(text)
            },
        );
    };
    let wait_recovered = |client: &mut Mcp| {
        // The first successful fetch after recovery must already see the deletion.
        wait_until(
            "recovered folder publication",
            Duration::from_secs(30), // Less than the lease that a killed writer leaves.
            Duration::from_millis(25),
            || {
                let fetched = fetch_note(client);
                if fetched["isError"] == true {
                    return Err(fetched);
                }
                assert_eq!(body(fetched)["documents"], json!([]));
                Ok(())
            },
        );
    };
    // A connected standby must check the writer even between election ticks.
    let mut standby = open(None);
    wait(&mut standby, "updated", 1);
    drop(second); // SIGKILL and reap the elected writer.
    fs::remove_file(&note).unwrap();
    wait_recovered(&mut standby);
    fs::write(&note, "updated").unwrap();
    wait(&mut standby, "updated", 1);
    second = standby;

    let python = home.join("stalled/bin/python");
    fs::create_dir_all(python.parent().unwrap()).unwrap();
    fs::write(
        &python,
        format!(
            "#!/bin/sh\n: > \"$0.started\"\nuntil [ -e \"$0.go\" ]; do sleep 0.1; done\nexec '{}' \"$@\"\n",
            common::repo().join("connectors/.venv/bin/python").display()
        ),
    )
    .unwrap();
    chmod(&python, 0o755);
    let (started, go) = (
        python.with_extension("started"),
        python.with_extension("go"),
    );
    let open_stalled = || {
        let _ = (fs::remove_file(&started), fs::remove_file(&go));
        let client = Mcp::spawn(
            command(&notes).env("VIRTUAL_ENV", home.join("stalled")),
            Some(&log),
        );
        wait_until(
            "stalled folder worker",
            Duration::from_secs(20),
            Duration::from_millis(50),
            || started.exists().then_some(()).ok_or("not started"),
        );
        client
    };
    let cursor = || {
        fyrr_writer::sync_lease::CursorLease::acquire(
            &config.config,
            "folder",
            fyrr_core::connector::SyncKind::Content,
        )
    };
    for kill in [true, false] {
        second.finish(true);
        // A healthy peer holding the cursor must not block a cached answer.
        let lease = cursor().await.unwrap();
        second = open(Some(&log));
        wait_busy();
        assert!(!marker.exists());
        wait(&mut second, "updated", 1);
        assert!(
            body(fetch_note(&mut second))
                .to_string()
                .contains("updated")
        );
        second.finish(false);

        // A session that is killed leaves its leases, here `lease` and `head`. The
        // next one ends them, and hides the cached note until its own scan.
        let stalled = open_stalled();
        let head = fyrr_writer::lease::LeaseGuard::acquire(&config.config)
            .await
            .unwrap();
        if kill {
            // Dropping the client sends SIGKILL and waits for the process.
            drop(stalled);
        } else {
            stalled.finish(false);
        }
        fs::remove_file(&note).unwrap();
        second = open_stalled();
        // The worker of a killed session can still take the free cursor before its
        // signal arrives. It is no healthy peer.
        let late = cursor().await.unwrap();
        assert!(lease.release().await.is_err());
        fs::write(&go, "").unwrap();
        wait_busy();
        let refused = fetch_note(&mut second);
        assert_eq!(refused["isError"], true, "{refused}");
        late.release().await.unwrap();
        wait_recovered(&mut second);
        assert!(head.release().await.is_err());
        fs::write(&note, "updated").unwrap();
        wait(&mut second, "updated", 1);
    }

    if denied {
        second.finish(false);
        chmod(&note, 0);
        chmod(&notes, 0);
        second = open(None);
        let refused = fetch_note(&mut second);
        assert!(
            refused["structuredContent"]["message"]
                .as_str()
                .unwrap()
                .contains("scan failed"),
            "{refused}"
        );
        chmod(&notes, 0o700);
        wait_recovered(&mut second);
        chmod(&note, 0o600);
        wait(&mut second, "updated", 1);
    }
    let original = home.join("original");
    let other = home.join("other");
    fs::create_dir(&other).unwrap();
    fs::write(other.join("new.md"), "outside").unwrap();
    fs::rename(&notes, &original).unwrap();
    symlink(&other, &notes).unwrap();
    wait_failed(&mut second);
    fs::remove_file(&notes).unwrap();
    fs::rename(&original, &notes).unwrap();
    wait(&mut second, "updated", 1);
    wait(&mut second, "outside", 0);

    fs::remove_file(&note).unwrap();
    wait(&mut second, "updated", 0);
    second.finish(true);
    let mut restarted = open(None);
    wait(&mut restarted, "updated", 0);
    let fetch = restarted.call("fetch", json!({"source_id":"folder","root_id":"čaj.md"}));
    assert_eq!(body(fetch)["documents"], json!([]));
    assert_eq!(
        fs::metadata(state.join("key")).unwrap().modified().unwrap(),
        key.modified().unwrap()
    );
    fs::write(&note, "restored").unwrap();
    wait(&mut restarted, "restored", 1);
    restarted.finish(false);

    // A missing interpreter must surface both before the first publication
    // and after an offline deletion in a previously indexed folder.
    fs::remove_file(&note).unwrap();
    let fresh = home.join("fresh");
    fs::create_dir(&fresh).unwrap();
    for root in [&fresh, &notes] {
        let mut client = Mcp::spawn(command(root).env("VIRTUAL_ENV", home.join("missing")), None);
        if root == &notes {
            let first = client.call("search", json!({"query":"restored"}));
            assert!(
                first["structuredContent"]["message"]
                    .as_str()
                    .is_some_and(|s| s.contains("scan failed")),
                "{first}"
            );
        } else {
            wait_failed(&mut client);
        }
        let refused = fetch_note(&mut client);
        assert!(
            refused["structuredContent"]["message"]
                .as_str()
                .unwrap()
                .contains("scan failed")
        );
        client.finish(false);
    }
}
