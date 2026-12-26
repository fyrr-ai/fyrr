//! Slack through the actual worker/reader and owned RustFS, using the one HTTP fake.
use super::incremental_source::{publish, source_roots, source_rows};
use super::synthetic::{FIXED, SYNC, Server as Fake, connector_fixture, kind_stats};
use super::*;

fn fixture(fake: &Fake, permissions: &str) -> (PathBuf, PathBuf, FixtureRoot) {
    let scope = if permissions == FIXED {
        "\nchannel_types=['public_channel']"
    } else {
        ""
    };
    connector_fixture(
        &format!(
            "[[sources]]\nid='slack'\ntype='slack'\n{permissions}\n[sources.settings]\n\
             workspace_id='T001'\ntoken={{ env='FYRR_TEST_SLACK_TOKEN' }}\n\
             api_endpoint='{}'\n[sources.scope]\ninclude=['*']{scope}",
            fake.endpoint
        ),
        2,
    )
}
fn sync(worker: &Path, args: &[&str]) -> Output {
    let credential = ("FYRR_TEST_SLACK_TOKEN", "xoxp-synthetic-only");
    super::synthetic::sync(worker, "slack", credential, args)
}
#[track_caller]
fn synced(worker: &Path, args: &[&str]) -> Value {
    super::synthetic::synced(&sync(worker, args))
}

/// Both reads of the fixture's users and grants take two parts each.
#[track_caller]
fn assert_split(report: &Value, documents: usize) {
    let members = kind_stats(report, "members");
    assert_eq!(
        (&members["batches"], &members["users"], &members["groups"]),
        (&json!(2), &json!(2), &json!(1))
    );
    assert_eq!(members["members_complete"], true);
    let permissions = kind_stats(report, "permissions");
    assert_eq!(
        (
            &permissions["batches"],
            &permissions["permission_documents"],
            &permissions["container_grants"]
        ),
        (&json!(2), &json!(documents), &json!(1))
    );
}

#[tokio::test]
#[ignore = "actual worker/reader and local storage; coordinator Cargo slot"]
async fn slack_fixed_windows_threads_quarantine_and_reconcile_on_storage() {
    let fake = Fake::start("slack/fake_slack.py");
    let (worker, commit, root) = fixture(&fake, FIXED);
    let first = fake.call("post", json!({"text":"fixture document 0","seconds":400}));
    let sibling = fake.call("post", json!({"text":"fixture document 5"}));
    fake.call("post", json!({"text":"fixture document 1","seconds":400}));
    fake.call("post", json!({"text":"fixture document 2","seconds":400}));
    let report = synced(&worker, &["--kind", "content"]);
    assert_eq!(
        report["paid_calls"], 3,
        "four novel texts occupy three bounded envelopes"
    );
    publish(&commit);
    {
        let key = super::api_key::Key::new("slack", "FYRR_TEST_READ_KEY", 42, "grp:allow");
        let config = root.join("http.toml");
        std::fs::write(
            &config,
            std::fs::read_to_string(&worker).unwrap() + &key.table(),
        )
        .unwrap();
        for command in ["commit", "keys"] {
            let output = super::api_key::writer(&config, &[&key])
                .args(["writer", command])
                .output()
                .unwrap();
            assert!(output.status.success(), "{}", super::report(&output));
        }
        let http = super::http_reader::Reader::start_http(&config, &root).await;
        let (status, page) = http.post(&key.secret, "dense-fixture/query", &json!({
            "sources":["slack"],"vector":root.embedding.vector("fixture document 5"),"limit":1
        })).await;
        assert_eq!(status, 200, "{page}");
        let hit = &page["hits"][0];
        assert_eq!(hit["record_uri"], permalink(&sibling));
        let (status, fetched) = http
            .post(
                &key.secret,
                "dense-fixture/fetch",
                &json!({"uri":hit["source_uri"]}),
            )
            .await;
        assert_eq!(status, 200, "{fetched}");
        assert_eq!(
            fetched["documents"][0]["records"][1]["record_uri"],
            hit["record_uri"]
        );
    }
    let windows = source_roots(&worker, "slack").await;
    assert_eq!(windows.len(), 3);
    fake.call("advance", json!({"seconds":172800}));
    let reply = fake.call("post", json!({"text":"First reply","thread":first["ts"]}));
    root.embedding.insert_both(
        "fyrr model verification",
        root.embedding.vector("fixture query"),
    );
    let mode = &root.embedding.state.mode;
    mode.store(7, std::sync::atomic::Ordering::SeqCst);
    let content = &["--kind", "content"];
    assert_eq!(
        synced(&worker, content)["stats"]["embedding_text_refused"],
        1
    );
    publish(&commit);
    let mut split = windows.clone();
    split.insert(
        1,
        format!(
            "slack:T001:C001:window:{}",
            sibling["ts"].as_str().unwrap().replace('.', "")
        ),
    );
    assert_eq!(source_roots(&worker, "slack").await, split);
    assert_eq!(source_rows(&worker, "slack").await.num_rows(), 4);
    // Keep the parent on a repeat refusal, but apply the sibling's deletion.
    fake.call("remove", json!({"channel":"C001","ts":sibling["ts"]}));
    fake.call("advance", json!({"seconds":172800}));
    let repeat = synced(&worker, content);
    assert_eq!(repeat["stats"]["embedding_text_refused"], 1);
    assert_eq!(repeat["paid_calls"], 0);
    publish(&commit);
    assert_eq!(source_roots(&worker, "slack").await, windows);
    assert_eq!(source_rows(&worker, "slack").await.num_rows(), 3);
    // Only the next read sees the replacement's acknowledged revision.
    mode.store(0, std::sync::atomic::Ordering::SeqCst);
    fake.call(
        "edit",
        json!({"channel":"C001","ts":reply["ts"],"text":"fixture document 3"}),
    );
    fake.call("advance", json!({"seconds":172800}));
    synced(&worker, content);
    publish(&commit);
    assert_eq!(source_roots(&worker, "slack").await.len(), 4);
    fake.call("advance", json!({"seconds":172800}));
    synced(&worker, content);
    publish(&commit);
    let roots = source_roots(&worker, "slack").await;
    assert_eq!(roots.len(), 3);
    assert!(roots.contains(&windows[0].replace(":window:", ":thread:")));
    // A later refusal leaves the acknowledged thread intact.
    mode.store(7, std::sync::atomic::Ordering::SeqCst);
    fake.call(
        "edit",
        json!({"channel":"C001","ts":first["ts"],"text":"Edited parent"}),
    );
    assert_eq!(
        synced(&worker, content)["stats"]["embedding_text_refused"],
        1
    );
    publish(&commit);
    assert_eq!(source_roots(&worker, "slack").await, roots);
    mode.store(0, std::sync::atomic::Ordering::SeqCst);
    fake.call(
        "edit",
        json!({"channel":"C001","ts":first["ts"],"text":"fixture document 4"}),
    );
    fake.call(
        "post",
        json!({"text":"oversized synthetic text ".repeat(8),"seconds":400}),
    );
    let report = synced(&worker, &["--kind", "content"]);
    assert_eq!(report["stats"]["quarantined"], 1);
    publish(&commit);
    assert_eq!(source_roots(&worker, "slack").await.len(), 3);
    synced(&worker, &["--kind", "content", "--full"]);
    publish(&commit);
    assert_eq!(source_roots(&worker, "slack").await.len(), 3);
    fake.call("remove", json!({"channel":"C001","ts":first["ts"]}));
    fake.call(
        "fail",
        json!({"method":"conversations.history","code":"internal_error"}),
    );
    assert!(!sync(&worker, &["--kind", "reconcile"]).status.success());
    publish(&commit);
    assert_eq!(source_roots(&worker, "slack").await.len(), 3);
    synced(&worker, &["--kind", "reconcile"]);
    publish(&commit);
    assert_eq!(source_roots(&worker, "slack").await.len(), 2);
    // Authoritative channel loss is scope exit; no permission API is needed.
    fake.call("delete_channel", json!({"channel":"C001"}));
    synced(&worker, &["--kind", "reconcile"]);
    publish(&commit);
    assert!(source_roots(&worker, "slack").await.is_empty());

    // A public workspace spans list pages and full-sized envelopes.
    for path in [&worker, &commit] {
        let config = std::fs::read_to_string(path).unwrap();
        std::fs::write(
            path,
            config.replace_exactly("# fyrr-test-group-rows = 2", "", 1),
        )
        .unwrap();
    }
    fake.call("workspace_channels", json!({}));
    fake.call("channel", json!({"identity":"C002","name":"support"}));
    let parent = fake.call(
        "post",
        json!({"channel":"C002","text":"fixture document 0"}),
    );
    fake.call(
        "post",
        json!({"channel":"C002","thread":parent["ts"],"text":"fixture document 3"}),
    );
    synced(&worker, &["--kind", "content"]);
    publish(&commit);
    let roots = source_roots(&worker, "slack").await;
    assert_eq!(roots.len(), 300);
    let status = super::hosts::command(&worker, &["writer", "status", "--sources"]);
    assert_eq!(status["sources"]["slack"]["unread_channels"], 0);
    assert_eq!(synced(&worker, &["--kind", "content"])["paid_calls"], 0);
}

fn permalink(item: &Value) -> String {
    format!(
        "https://synthetic.slack.com/archives/C001/p{}",
        item["ts"].as_str().unwrap().replace('.', "")
    )
}

fn check_citation(
    reader: &mut super::mcp::Mcp,
    compact: &mut super::mcp::Mcp,
    first: &Value,
    second: &Value,
    text: &str,
) -> Value {
    use super::mcp::body;
    let (parent, exact) = (permalink(first), permalink(second));
    let search = json!({"sources":["slack"],"query":text,"limit":1});
    let hit = &body(reader.call("search", search.clone()))["hits"][0];
    assert_eq!(hit["source_uri"], parent, "{hit}");
    assert_eq!(hit["record_uri"], exact);
    let window = json!({"source_id":"slack","root_id":hit["root_id"],"window":{
        "record_id":hit["record_id"],"revision":hit["revision"],"start":0,"end":text.chars().count()}});
    let single = body(reader.call("fetch", window.clone()));
    let record = &single["documents"][0]["records"][0];
    assert_eq!(record["text"], text);
    assert_eq!(record["revision"], hit["revision"]);
    assert_eq!(record["record_uri"], exact);
    let uri = json!({"uri":parent});
    let page = body(reader.call("fetch", uri.clone()));
    let records = &page["documents"][0]["records"];
    assert_eq!(records[0]["record_uri"], parent);
    assert_eq!(records[1], *record);
    for (tool, args, both) in [
        ("search", search, false),
        ("fetch", window.clone(), false),
        ("fetch", uri, true),
    ] {
        let result = compact.call(tool, args);
        assert!(result.get("structuredContent").is_none());
        assert!(serde_json::to_vec(&result).unwrap().len() <= 4096);
        let plain = result["content"][0]["text"].as_str().unwrap();
        assert!(plain.contains(&format!("{exact}\n{text}")), "{plain}");
        assert_eq!(plain.contains(&parent), both, "{plain}");
        assert!(!plain.contains(hit["revision"].as_str().unwrap()));
    }
    window
}

fn assert_unavailable(
    reader: &mut super::mcp::Mcp,
    compact: &mut super::mcp::Mcp,
    window: &Value,
    changed: bool,
) {
    let result = super::mcp::body(reader.call("fetch", window.clone()));
    assert_eq!(result["documents"], json!([]));
    assert_eq!(result["document_changed"], changed);
    let plain = compact.call("fetch", window.clone());
    assert_eq!(plain["isError"], false);
    assert!(!plain.to_string().contains("/archives/"));
}

#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn slack_sync_silent_content_and_revoke_on_storage() {
    let fake = Fake::start("slack/fake_slack.py");
    let (worker, commit, root) = fixture(&fake, SYNC);
    fake.call(
        "channel",
        json!({"identity":"C001","name":"private-room","private":true}),
    );
    let message = fake.call("post", json!({"text":"fixture document 0"}));
    let second = "Žlutý 🐎 okno";
    let answer = "Příliš 🐈 odpověď";
    for (body, vector) in [
        (second, "fixture document 2"),
        (answer, "fixture document 5"),
    ] {
        root.embedding
            .insert_both(body, root.embedding.vector(vector));
    }
    let parent = fake.call("post", json!({"text":second}));
    let root_id = format!(
        "slack:T001:C001:window:{}",
        message["ts"].as_str().unwrap().replace('.', "")
    );
    super::directory::link_account(&worker, "slack", "slack.com:T001:U001").await;
    // In the default order: the permission read covers what content handed over.
    let every_kind = [
        "--kind",
        "content",
        "--kind",
        "permissions",
        "--kind",
        "members",
    ];
    // The fixture negotiates 2 entries per batch: two users and the workspace
    // group, or two windows and their channel grant, need two batches.
    fake.call("user", json!({"identity":"U002"}));
    let removed = fake.call("post", json!({"text":"fixture document 1","seconds":400}));
    let other = fake.call("post", json!({"text":"fixture document 3"}));
    let report = synced(&worker, &every_kind);
    assert_split(&report, 2);
    publish(&commit);
    let compact_cfg = root.join("compact.toml");
    let config = std::fs::read_to_string(&worker).unwrap();
    std::fs::write(
        &compact_cfg,
        config.replace_exactly(
            "[reader]",
            "[reader]\nmcp_format='compact'\nmax_response_bytes=4096",
            1,
        ),
    )
    .unwrap();
    // Pin each pair to the same content publication. Keep the same pair
    // running across the permission change below.
    let readers = || {
        (
            super::mcp::Mcp::open(&worker),
            super::mcp::Mcp::open(&compact_cfg),
        )
    };
    let (mut reader, mut compact) = readers();
    let saved = check_citation(&mut reader, &mut compact, &message, &parent, second);
    // If the replacement is refused, the old mixed window must still go.
    fake.call("remove", json!({"channel":"C001","ts":removed["ts"]}));
    fake.call(
        "edit",
        json!({"channel":"C001","ts":other["ts"],"text":"Refused"}),
    );
    let reply = fake.call("post", json!({"text":"Reply","thread":other["ts"]}));
    root.embedding.insert_both(
        "fyrr model verification",
        root.embedding.vector("fixture query"),
    );
    root.embedding
        .state
        .mode
        .store(7, std::sync::atomic::Ordering::SeqCst);
    let report = synced(&worker, &["--kind", "content"]);
    assert_eq!(report["stats"]["embedding_text_refused"], 2);
    publish(&commit);
    assert!(!source_roots(&worker, "slack").await.contains(&format!(
        "slack:T001:C001:window:{}",
        removed["ts"].as_str().unwrap().replace('.', "")
    )));
    root.embedding
        .state
        .mode
        .store(0, std::sync::atomic::Ordering::SeqCst);
    fake.call("remove", json!({"channel":"C001","ts":reply["ts"]}));
    fake.call("remove", json!({"channel":"C001","ts":other["ts"]}));
    // A changed window splits in place. Its first message stays readable
    // in the same commit, before any subsequent permissions read.
    fake.call(
        "edit",
        json!({"channel":"C001","ts":parent["ts"],"text":"fixture document 4"}),
    );
    let response = fake.call("post", json!({"text":answer,"thread":parent["ts"]}));
    synced(&worker, &every_kind);
    publish(&commit);
    (reader, compact) = readers();
    assert_unavailable(&mut reader, &mut compact, &saved, false);
    let reply_window = check_citation(&mut reader, &mut compact, &parent, &response, answer);
    for request in [
        json!({"sources":["slack"],"query":"fixture query","limit":10}),
        json!({"sources":["slack"],"query":"fixture document 0","limit":10}),
    ] {
        let result = reader.call("search", request);
        assert!(!result["isError"].as_bool().unwrap_or(false), "{result}");
        assert!(
            !result["structuredContent"]["hits"]
                .as_array()
                .unwrap()
                .is_empty()
        );
    }
    let fetched =
        super::mcp::body(reader.call("fetch", json!({"source_id":"slack","root_id":&root_id})));
    let visible = &fetched["documents"][0]["records"][0];
    assert_eq!(visible["record_uri"], permalink(&message));
    fake.call("set_members", json!({"channel":"C001","members":[]}));
    // The revoke arrives in a read of several parts.
    let report = synced(&worker, &["--kind", "permissions", "--kind", "members"]);
    assert_split(&report, 3);
    publish(&commit);
    assert_unavailable(&mut reader, &mut compact, &reply_window, false);
    // A running session reads the head at every request here and answers
    // under the published identity: the revoke reaches it without a new session.
    for (tool, request) in [
        (
            "search",
            json!({"sources":["slack"],"query":"fixture query","limit":10}),
        ),
        (
            "search",
            json!({"sources":["slack"],"query":"fixture document 0","limit":10}),
        ),
        ("fetch", json!({"source_id":"slack","root_id":&root_id})),
    ] {
        let plain = compact.call(tool, request.clone());
        assert_eq!(plain["isError"], false);
        assert!(!plain.to_string().contains("/archives/"));
        let result = reader.call(tool, request);
        assert!(!result["isError"].as_bool().unwrap_or(false), "{result}");
        let field = if tool == "search" {
            "hits"
        } else {
            "documents"
        };
        assert!(
            result["structuredContent"][field]
                .as_array()
                .unwrap()
                .is_empty()
        );
    }

    // Restore access and change the reply under the same record ID.
    fake.call("set_members", json!({"channel":"C001","members":["U001"]}));
    fake.call(
        "edit",
        json!({"channel":"C001","ts":response["ts"],"text":"fixture document 5"}),
    );
    synced(&worker, &every_kind);
    publish(&commit);
    (reader, compact) = readers();
    assert_unavailable(&mut reader, &mut compact, &reply_window, true);
    let edited = check_citation(
        &mut reader,
        &mut compact,
        &parent,
        &response,
        "fixture document 5",
    );
    fake.call("remove", json!({"channel":"C001","ts":response["ts"]}));
    synced(&worker, &["--kind", "content"]);
    publish(&commit);
    (reader, compact) = readers();
    assert_unavailable(&mut reader, &mut compact, &edited, false);

    // After the last window expires, a quiet channel only advances its cursor.
    for path in [&worker, &commit] {
        let config = std::fs::read_to_string(path).unwrap();
        std::fs::write(
            path,
            config.replace_exactly("id='slack'", "id='slack'\nretention_days=1", 1),
        )
        .unwrap();
    }
    fake.call("advance", json!({"seconds":172800}));
    fyrr_core::clock::advance(std::time::Duration::from_secs(172800)).unwrap();
    synced(&worker, &["--kind", "reconcile"]);
    let expired = publish(&commit);
    assert!(source_roots(&worker, "slack").await.is_empty());
    for _ in 0..2 {
        fake.call("advance", json!({"seconds":900}));
        synced(&worker, &["--kind", "content"]);
        assert_eq!(publish(&commit), expired);
    }
}

#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn slack_window_and_thread_replacements_after_removals_on_storage() {
    let fake = Fake::start("slack/fake_slack.py");
    let (worker, commit, root) = fixture(&fake, SYNC);
    fake.call(
        "channel",
        json!({"identity":"C001","name":"private-room","private":true}),
    );
    super::directory::link_account(&worker, "slack", "slack.com:T001:U001").await;
    let first = fake.call("post", json!({"text":"fixture document 0"}));
    let second = fake.call("post", json!({"text":"fixture document 1"}));
    let parent = fake.call("post", json!({"text":"fixture document 2","seconds":400}));
    let reply = fake.call(
        "post",
        json!({"text":"fixture document 3","thread":parent["ts"]}),
    );
    synced(
        &worker,
        &[
            "--kind",
            "content",
            "--kind",
            "permissions",
            "--kind",
            "members",
        ],
    );
    publish(&commit);

    let content = &["--kind", "content"];
    let readable = |kind: &str, message: &Value| {
        let stamp = message["ts"].as_str().unwrap().replace('.', "");
        let id = format!("slack:T001:C001:{kind}:{stamp}");
        let mut reader = super::mcp::Mcp::open(&worker);
        let result = reader.call("fetch", json!({"source_id":"slack","root_id":id}));
        !super::mcp::body(result)["documents"]
            .as_array()
            .unwrap()
            .is_empty()
    };
    fake.call("remove", json!({"channel":"C001","ts":second["ts"]}));
    fake.call("remove", json!({"channel":"C001","ts":reply["ts"]}));
    synced(&worker, content);
    publish(&commit);
    assert_eq!(source_rows(&worker, "slack").await.num_rows(), 2);
    assert!(readable("window", &first) && readable("thread", &parent));

    let next = fake.call(
        "post",
        json!({"text":"fixture document 1","ts":second["ts"]}),
    );
    let reply = fake.call(
        "post",
        json!({"text":"fixture document 3","thread":parent["ts"]}),
    );
    synced(&worker, content);
    publish(&commit);
    assert_eq!(source_rows(&worker, "slack").await.num_rows(), 4);
    fake.call("remove", json!({"channel":"C001","ts":next["ts"]}));
    fake.call("remove", json!({"channel":"C001","ts":reply["ts"]}));
    fake.call(
        "edit",
        json!({"channel":"C001","ts":first["ts"],"text":"Updated window"}),
    );
    fake.call(
        "edit",
        json!({"channel":"C001","ts":parent["ts"],"text":"Updated thread"}),
    );
    root.embedding.insert_both(
        "fyrr model verification",
        root.embedding.vector("fixture query"),
    );
    root.embedding
        .state
        .mode
        .store(7, std::sync::atomic::Ordering::SeqCst);
    assert_eq!(
        synced(&worker, content)["stats"]["embedding_text_refused"],
        2
    );
    publish(&commit);
    assert!(source_roots(&worker, "slack").await.is_empty());
    assert!(!readable("window", &first) && !readable("thread", &parent));
}
