//! GitHub through the real worker and owned RustFS, using the one synthetic HTTP fake.
use super::incremental_source::{publish, source_roots};
use super::mcp::{Mcp, body};
use super::synthetic::{FIXED, SYNC, connector_fixture};
use super::*;

struct Fake {
    server: super::synthetic::Server,
    key: String,
}
impl Fake {
    fn start() -> Self {
        let server = super::synthetic::Server::start("github/fake_github.py");
        let key = server.connection["private_key"].as_str().unwrap().into();
        Self { server, key }
    }
    /// An issue whose indexed text is its title above `text`; the embedding
    /// service knows that text by the vector it has for `text` itself.
    fn topic(&self, root: &FixtureRoot, number: usize, text: &str) {
        self.server
            .call("topic", json!({"repo_id":1,"number":number,"body":text}));
        let indexed = format!("Synthetic issue {number}\n\n{text}");
        root.embedding
            .insert_both(&indexed, root.embedding.vector(text));
    }
}
fn fixture(fake: &Fake, permissions: &str) -> (PathBuf, PathBuf, FixtureRoot) {
    connector_fixture(
        &format!(
            "[[sources]]\nid='github'\ntype='github'\n{permissions}\n[sources.settings]\n\
             app_id=10\ninstallation_id=20\naccount_id=30\n\
             private_key={{ env='FYRR_TEST_GITHUB_KEY' }}\napi_endpoint='{}'\n\
             [[sources.scope.repositories]]\nid=1\nbranch='main'",
            fake.server.endpoint
        ),
        1,
    )
}
fn sync(worker: &Path, fake: &Fake, kinds: &[&str]) -> Output {
    let credential = ("FYRR_TEST_GITHUB_KEY", fake.key.as_str());
    super::synthetic::sync(worker, "github", credential, kinds)
}
#[track_caller]
fn synced(worker: &Path, fake: &Fake, kinds: &[&str]) -> Value {
    super::synthetic::synced(&sync(worker, fake, kinds))
}

#[tokio::test]
#[ignore = "real worker and local storage; coordinator Cargo slot"]
async fn github_fixed_replay_quarantine_scope_and_reconcile_on_storage() {
    let fake = Fake::start();
    let (worker, commit, root) = fixture(&fake, FIXED);
    for number in 1..=3 {
        fake.topic(&root, number, &format!("fixture document {}", number - 1));
    }
    fake.server.call("fail", json!({"path":"/repos/synthetic/repo-1/issues/3/comments","status":503,"times":6,"headers":{"Retry-After":"0"}}));
    assert!(
        !sync(&worker, &fake, &["--kind", "content"])
            .status
            .success()
    );
    publish(&commit);
    assert_eq!(
        source_roots(&worker, "github").await,
        vec!["github:repo:1:issue:101:1", "github:repo:1:issue:102:2"],
        "what the failed read had is kept"
    );
    let report = synced(&worker, &fake, &["--kind", "content"]);
    assert_eq!(
        report["paid_calls"], 1,
        "only the one novel document input is embedded"
    );
    publish(&commit);
    assert_eq!(source_roots(&worker, "github").await.len(), 3);
    fake.topic(&root, 1, "fixture document 4");
    fake.server.call(
        "topic",
        json!({"repo_id":1,"number":4,"body":"fixture document 6 ".repeat(8)}),
    );
    let report = synced(&worker, &fake, &["--kind", "content"]);
    assert_eq!(report["stats"]["quarantined"], 1);
    publish(&commit);
    assert_eq!(source_roots(&worker, "github").await.len(), 3);
    synced(&worker, &fake, &["--kind", "content", "--full"]);
    publish(&commit);
    assert_eq!(source_roots(&worker, "github").await.len(), 3);
    fake.server.call(
        "remove_topic",
        json!({"repo_id":1,"kind":"issue","number":2}),
    );
    fake.server.call("fail", json!({"path":"/repos/synthetic/repo-1/issues","status":503,"times":6,"headers":{"Retry-After":"0"}}));
    assert!(
        !sync(&worker, &fake, &["--kind", "reconcile"])
            .status
            .success()
    );
    publish(&commit);
    assert_eq!(source_roots(&worker, "github").await.len(), 3);
    synced(&worker, &fake, &["--kind", "reconcile"]);
    publish(&commit);
    assert_eq!(source_roots(&worker, "github").await.len(), 2);
    let paths = fake.server.call("requests", json!({}));
    assert!(
        paths
            .as_array()
            .unwrap()
            .iter()
            .all(|path| !path.as_str().unwrap().contains("collaborators"))
    );
}

fn conversation_limits(worker: &Path, commit: &Path) {
    for path in [worker, commit] {
        let config = std::fs::read_to_string(path).unwrap().replace_exactly(
            "document_max_bytes='64B'\n# fyrr-test-group-rows = 1",
            "document_max_bytes='1KiB'\n# fyrr-test-group-rows = 8",
            1,
        );
        std::fs::write(path, config).unwrap();
    }
}

fn comment_window(reader: &mut Mcp, query: &str, parent: &str, anchor: &str) -> Value {
    let result = body(reader.call(
        "search",
        json!({"sources":["github"],"query":query,"limit":1}),
    ));
    let hit = &result["hits"][0];
    assert_eq!(hit["source_uri"], parent, "{result}");
    assert_eq!(hit["record_uri"], format!("{parent}#{anchor}"));
    let window = json!({"source_id":"github","root_id":hit["root_id"],"window":{
        "record_id":hit["record_id"],"revision":hit["revision"],"start":0,"context":100}});
    let fetched = body(reader.call("fetch", window.clone()));
    let doc = &fetched["documents"][0];
    assert_eq!(doc["source_uri"], parent);
    let record = &doc["records"][0];
    assert_eq!(record["record_uri"], hit["record_uri"]);
    assert!(record["text"].as_str().unwrap().contains(query));
    let full = body(reader.call("fetch", json!({"uri":parent})));
    let doc = &full["documents"][0];
    assert_eq!(doc["source_uri"], parent);
    let records = doc["records"].as_array().unwrap();
    assert!(records[0].get("record_uri").is_none());
    assert!(records.contains(record));
    window
}

fn unavailable(reader: &mut Mcp, window: &Value, changed: bool) {
    let result = body(reader.call("fetch", window.clone()));
    assert_eq!(result["documents"], json!([]));
    assert_eq!(result["document_changed"], changed);
    assert!(!result.to_string().contains("issuecomment-"));
}

/// A word only in a pull request's title finds the pull request by full-text
/// search alone: the query has no vector, so the dense lane is degraded.
#[tokio::test]
#[ignore = "real worker and local storage; coordinator Cargo slot"]
async fn github_title_only_word_is_found_by_lexical_search_on_storage() {
    let fake = Fake::start();
    let (worker, commit, root) = fixture(&fake, FIXED);
    fake.server.call(
        "topic",
        json!({"repo_id":1,"kind":"pr","number":5,"body":"fixture document 9",
               "title":"Rename the quokka marshaller"}),
    );
    root.embedding.insert_both(
        "Rename the quokka marshaller\n\nfixture document 9",
        root.embedding.vector("fixture document 9"),
    );
    synced(&worker, &fake, &["--kind", "content"]);
    publish(&commit);
    let result = Mcp::open(&worker).call(
        "search",
        json!({"sources":["github"],"query":"quokka","limit":10,"output":"metadata"}),
    );
    assert_eq!(result["isError"], false, "{result}");
    let body = &result["structuredContent"];
    assert_eq!(body["metadata"]["degraded"], json!(["dense"]));
    let roots: Vec<_> = body["hits"]
        .as_array()
        .unwrap()
        .iter()
        .map(|hit| hit["root_id"].as_str().unwrap())
        .collect();
    assert_eq!(roots, ["github:repo:1:pr:1005:5"]);
    assert!(body["hits"][0].get("record_uri").is_none());

    conversation_limits(&worker, &commit);
    for (marker, id, mut entry) in [
        ("conversationnote", 27, json!({})),
        ("submittednote", 93, json!({"state":"APPROVED"})),
        (
            "inlinenote",
            12,
            json!({"review_id":93,"path":"src/čaj 2.rs"}),
        ),
    ] {
        entry["kind"] = json!("pr");
        entry["number"] = json!(5);
        entry["id"] = json!(id);
        entry["body"] = json!(marker);
        fake.server.call("comment", entry);
        root.embedding.insert_both(
            &format!("synthetic-commenter (member):\n{marker}"),
            root.embedding.vector("fixture document 1"),
        );
    }
    synced(&worker, &fake, &["--kind", "content"]);
    publish(&commit);
    let mut reader = Mcp::open(&worker);
    let pr = "https://github.com/synthetic/repo-1/pull/5";
    comment_window(&mut reader, "conversationnote", pr, "issuecomment-27");
    comment_window(&mut reader, "submittednote", pr, "pullrequestreview-93");
    comment_window(&mut reader, "inlinenote", pr, "discussion_r12");
}

#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn github_sync_silent_content_and_revoke_on_storage() {
    let fake = Fake::start();
    let (worker, commit, root) = fixture(&fake, SYNC);
    conversation_limits(&worker, &commit);
    fake.topic(&root, 1, "fixture document 0");
    let comment = |id: u32, marker: &str| {
        fake.server.call("comment", json!({"id":id,"body":marker}));
        root.embedding.insert_both(
            &format!("synthetic-commenter (member):\n{marker}"),
            root.embedding.vector("fixture document 1"),
        );
    };
    comment(61, "issuenote");
    fake.server
        .call("collaborator", json!({"repo_id":1,"user_id":7}));
    super::directory::link_account(&worker, "github", "github.com:7").await;
    synced(
        &worker,
        &fake,
        &[
            "--kind",
            "permissions",
            "--kind",
            "members",
            "--kind",
            "content",
        ],
    );
    publish(&commit);
    let mut reader = Mcp::open(&worker);
    for request in [
        json!({"sources":["github"],"query":"fixture query","limit":10}),
        json!({"sources":["github"],"query":"fixture document 0","limit":10}),
    ] {
        let result = reader.call("search", request);
        assert!(
            !result["isError"].as_bool().unwrap_or(false),
            "reader error code: {}",
            result["structuredContent"]["code"]
        );
        assert!(
            !result["structuredContent"]["hits"]
                .as_array()
                .unwrap()
                .is_empty()
        );
    }
    let issue = "https://github.com/synthetic/repo-1/issues/1";
    let original = comment_window(&mut reader, "issuenote", issue, "issuecomment-61");
    // Read each content publication immediately, then keep the session for revocation.
    let published = || {
        synced(&worker, &fake, &["--kind", "content"]);
        publish(&commit);
        Mcp::open(&worker)
    };
    let clear = || {
        fake.server.call(
            "clear_comments",
            json!({"repo_id":1,"kind":"issue","number":1}),
        )
    };
    clear();
    comment(61, "editednote");
    reader = published();
    unavailable(&mut reader, &original, true);
    let edited = comment_window(&mut reader, "editednote", issue, "issuecomment-61");
    comment(32, "editednote");
    reader = published();
    let full = body(reader.call("fetch", json!({"uri":issue})));
    let records = &full["documents"][0]["records"];
    assert_eq!(records[1]["text"], records[2]["text"]);
    assert_eq!(records[1]["record_uri"], format!("{issue}#issuecomment-61"));
    assert_eq!(records[2]["record_uri"], format!("{issue}#issuecomment-32"));
    // The identical second comment takes the removed comment's position.
    clear();
    comment(32, "editednote");
    reader = published();
    unavailable(&mut reader, &edited, false);
    let saved = comment_window(&mut reader, "editednote", issue, "issuecomment-32");

    let path = root.join("compact.toml");
    std::fs::write(
        &path,
        std::fs::read_to_string(&worker).unwrap().replace_exactly(
            "[reader]",
            "[reader]\nmcp_format='compact'",
            1,
        ),
    )
    .unwrap();
    let mut compact = Mcp::open(&path);
    let mine = json!({"me":"author","sources":["github"],"order":"updated_at"});
    let result = compact.call("search", mine.clone());
    assert!(
        result["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("github:repo:1:issue:101:1"),
        "{result}"
    );
    fake.server.call("clear_readers", json!({"repo_id":1}));
    synced(
        &worker,
        &fake,
        &["--kind", "permissions", "--kind", "members"],
    );
    publish(&commit);
    unavailable(&mut reader, &saved, false);
    let denied = body(reader.call("search", json!({"sources":["github"],"query":"editednote"})));
    assert_eq!(denied["hits"], json!([]));
    assert!(!denied.to_string().contains("issuecomment-"));
    let revoked = compact.call("search", mine);
    assert_eq!(revoked["isError"], true, "{revoked}");
    assert!(
        revoked["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("linked account")
    );
    // A running session reads the head at every request here and answers
    // under the published identity: the revoke reaches it without a new session.
    for (tool, request) in [
        (
            "search",
            json!({"sources":["github"],"query":"fixture query","limit":10}),
        ),
        (
            "search",
            json!({"sources":["github"],"query":"fixture document 0","limit":10}),
        ),
        (
            "fetch",
            json!({"source_id":"github","root_id":"github:repo:1:issue:101:1"}),
        ),
    ] {
        let result = reader.call(tool, request);
        assert!(
            !result["isError"].as_bool().unwrap_or(false),
            "reader error code: {}",
            result["structuredContent"]["code"]
        );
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

    // Discover the same repository alongside a named one and a second page of matches.
    for path in [&worker, &commit] {
        let config = std::fs::read_to_string(path).unwrap();
        std::fs::write(path, config.replace_exactly("id=1\nbranch='main'",
            "name='synthetic/named'\n[[sources.scope.repositories]]\npattern='synthetic/repo-*'\nexclude=['synthetic/repo-2']\nprose=false", 1)
            .replace_exactly("# fyrr-test-group-rows = 8", "", 1)).unwrap();
    }
    fake.server
        .call("repo", json!({"repo_id":2,"visibility":"public"}));
    fake.server
        .call("repo", json!({"repo_id":3,"name":"synthetic/named"}));
    fake.server.call("branch", json!({"repo_id":3,"files":{}}));
    for repo_id in 4..=68 {
        fake.server.call("repo", json!({"repo_id":repo_id}));
    }
    fake.server
        .call("collaborator", json!({"repo_id":1,"user_id":7}));
    synced(
        &worker,
        &fake,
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
    let fetch = || {
        Mcp::open(&worker).call(
            "fetch",
            json!({"source_id":"github","root_id":"github:repo:1:issue:101:1"}),
        )["structuredContent"]["documents"]
            .as_array()
            .unwrap()
            .len()
    };
    assert_eq!(fetch(), 1);
    fake.server
        .call("repo", json!({"repo_id":1,"name":"synthetic/repo-new"}));
    assert_eq!(
        synced(&worker, &fake, &["--kind", "content"])["stats"]["upserts"],
        0
    );
    fake.server
        .call("repo", json!({"repo_id":1,"visibility":"public"}));
    synced(&worker, &fake, &["--kind", "permissions"]);
    publish(&commit);
    assert_eq!(fetch(), 0);
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, ns) = fyrr_storage::namespace_store(&loaded.config).unwrap();
    let state: fyrr_core::connector::CursorState = fyrr_storage::read_contract(
        store.as_ref(),
        &ns.join("cursors").join("github-permissions.json"),
    )
    .await
    .unwrap();
    let cursor: Value = serde_json::from_str(&state.cursor.unwrap()).unwrap();
    assert!(cursor["z"].is_string());
    let status = super::hosts::command(&worker, &["writer", "status"]);
    let read = status["source_reads"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["source_id"] == "github" && row["kind"] == "permissions")
        .unwrap();
    assert_eq!(read["skipped_repositories"], 1);
    assert_eq!(read["overdue"], false);
    fake.server
        .call("repo", json!({"repo_id":1,"name":"synthetic/outside"}));
    fake.server
        .call("repo", json!({"repo_id":3,"installed":false}));
    fake.server.call(
        "fail",
        json!({"path":"/installation/repositories","status":403}),
    );
    assert!(
        !sync(&worker, &fake, &["--kind", "reconcile"])
            .status
            .success()
    );
    publish(&commit);
    assert_eq!(source_roots(&worker, "github").await.len(), 1);
    synced(&worker, &fake, &["--kind", "reconcile"]);
    publish(&commit);
    assert!(source_roots(&worker, "github").await.is_empty());
}
