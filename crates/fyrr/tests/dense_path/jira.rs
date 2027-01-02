//! Jira through the actual worker/reader and owned RustFS, using the one HTTP fake.
//! Synced proofs cover published content, section audiences and revocation.
use super::incremental_source::{publish, roots, source_roots, source_rows};
use super::mcp::{Mcp, body};
use super::synthetic::{FIXED, SYNC, Server as Fake, connector_fixture};
use super::*;
use arrow_array::{Array, StringArray};

fn fixture(fake: &Fake, permissions: &str) -> (PathBuf, PathBuf, FixtureRoot) {
    let (worker, commit, root) = connector_fixture(
        &format!(
            "[[sources]]\nid='jira'\ntype='jira'\n{permissions}\n[sources.settings]\n\
             site_url='https://synthetic.atlassian.net'\n\
             cloud_id='11111111-1111-4111-8111-111111111111'\n\
             api_token={{ env='FYRR_TEST_JIRA_TOKEN' }}\napi_endpoint='{}'\n\
             [sources.scope]\nprojects=[1]",
            fake.endpoint
        ),
        2,
    );
    // The summary section opens with the issue key (`P1-<id>`); the fake
    // embedder knows only registered texts.
    for row in 0..5 {
        let text = format!("fixture document {row}");
        for id in 101..=105 {
            root.embedding
                .insert_both(&format!("P1-{id} {text}"), root.embedding.vector(&text));
        }
    }
    // A comment's text opens with its author's line.
    for row in [1, 3, 5] {
        let text = format!("fixture document {row}");
        root.embedding.insert_both(
            &format!("Fixture author:\n{text}"),
            root.embedding.vector(&text),
        );
    }
    (worker, commit, root)
}
fn sync(worker: &Path, args: &[&str]) -> Output {
    let credential = ("FYRR_TEST_JIRA_TOKEN", "jira-synthetic-only");
    super::synthetic::sync(worker, "jira", credential, args)
}
#[track_caller]
fn synced(worker: &Path, args: &[&str]) -> Value {
    super::synthetic::synced(&sync(worker, args))
}

async fn link_readers(worker: &Path) -> (fyrr_core::directory::DirectorySnapshot, PathBuf) {
    let config = fyrr_core::config::load(worker).unwrap().config;
    let mut directory = super::directory::snapshot(&config, "jira-test-directory");
    for (subject, id) in [("fixture-subject", "U001"), ("other-subject", "U002")] {
        let user = super::directory::user(&config, subject);
        directory.links.push(fyrr_core::directory::AccountLink {
            source: "jira".into(),
            user: principal_hash(
                &config,
                "key",
                &format!("atlassian.net:11111111-1111-4111-8111-111111111111:{id}"),
            ),
            principal: user.key.clone(),
        });
        directory.users.push(user);
    }
    super::directory::publish_held(worker, &directory)
        .await
        .unwrap();
    let other = worker.with_file_name("other.toml");
    std::fs::write(
        &other,
        std::fs::read_to_string(worker).unwrap().replace_exactly(
            "fixture-subject",
            "other-subject",
            1,
        ),
    )
    .unwrap();
    (directory, other)
}

/// The published texts of the issue `id`.
async fn texts(worker: &Path, id: u32) -> Vec<String> {
    let batch = source_rows(worker, "jira").await;
    let texts = batch
        .column_by_name("searchable_text")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    let root = format!("jira:11111111-1111-4111-8111-111111111111:issue:{id}");
    roots(&batch)
        .iter()
        .enumerate()
        .filter(|(_, found)| **found == root)
        .map(|(row, _)| texts.value(row).to_owned())
        .collect()
}

const ISSUE: &str = "https://synthetic.atlassian.net/browse/P1-101";
const PUBLIC: &str = "https://synthetic.atlassian.net/browse/P1-101?focusedCommentId=201";
const RESTRICTED: &str = "https://synthetic.atlassian.net/browse/P1-101?focusedCommentId=987654321";

fn comment_window(reader: &mut Mcp, query: &str, uri: &str) -> Value {
    let result = body(reader.call(
        "search",
        json!({"sources":["jira"],"query":query,"limit":1}),
    ));
    let hit = &result["hits"][0];
    assert_eq!(hit["source_uri"], ISSUE, "{result}");
    assert_eq!(hit["record_uri"], uri);
    let window = json!({"source_id":"jira","root_id":hit["root_id"],"window":{
        "record_id":hit["record_id"],"revision":hit["revision"],"start":0,"context":100}});
    let fetched = body(reader.call("fetch", window.clone()));
    let doc = &fetched["documents"][0];
    assert_eq!(doc["source_uri"], ISSUE);
    let record = &doc["records"][0];
    assert_eq!(record["record_uri"], uri);
    assert!(record["text"].as_str().unwrap().contains(query));
    window
}

fn unavailable(reader: &mut Mcp, window: &Value, changed: bool) {
    let result = body(reader.call("fetch", window.clone()));
    assert_eq!(result["documents"], json!([]));
    assert_eq!(result["document_changed"], changed);
    assert!(!result.to_string().contains("focusedCommentId"));
    assert!(!result.to_string().contains("987654321"));
}

fn issue_records(reader: &mut Mcp, restricted: bool) {
    let result = body(reader.call("fetch", json!({"uri":ISSUE})));
    let doc = &result["documents"][0];
    assert_eq!(doc["source_uri"], ISSUE);
    let records = doc["records"].as_array().unwrap();
    let public = records
        .iter()
        .position(|row| row["record_uri"] == PUBLIC)
        .unwrap();
    let (fields, comments) = records.split_at(public);
    assert_eq!(comments.len(), if restricted { 3 } else { 1 });
    assert_eq!(fields[0]["text"], "P1-101 fixture document 0");
    assert!(fields.iter().all(|field| field.get("record_uri").is_none()));
    assert_eq!(comments[0]["text"], "Fixture author:\nfixture document 3");
    if restricted {
        assert_eq!(comments[1]["text"].as_str().unwrap().len(), 16384);
        assert_eq!(comments[2]["text"], "violetdecision");
        assert_eq!(comments[1]["record_uri"], RESTRICTED);
        assert_eq!(comments[2]["record_uri"], RESTRICTED);
    } else {
        assert!(!result.to_string().contains("987654321"));
    }
}

#[tokio::test]
#[ignore = "actual worker/reader and local storage; coordinator Cargo slot"]
async fn jira_fixed_issues_comments_quarantine_and_reconcile_on_storage() {
    let fake = Fake::start("jira/fake_jira.py");
    let (worker, commit, _root) = fixture(&fake, FIXED);
    for id in 101..104 {
        fake.call("issue", json!({"identity":id,"summary":format!("fixture document {}", id-101),"description":null,"status":null,"issuetype":{"id":"1"},"reporter":null}));
    }
    let report = synced(&worker, &["--kind", "content"]);
    assert_eq!(
        report["paid_calls"], 2,
        "three novel texts occupy two bounded envelopes"
    );
    assert_eq!(report["stats"]["upserts"], 3);
    assert_eq!(report["stats"]["quarantined"], 0);
    publish(&commit);
    assert_eq!(source_roots(&worker, "jira").await.len(), 3);
    fake.call(
        "comment",
        json!({"issue":101,"identity":201,"body":"fixture document 3"}),
    );
    fake.call("comment", json!({"issue":101,"identity":987654321,"body":"hidden","visibility":{"type":"group","identifier":"g1"}}));
    synced(&worker, &["--kind", "content"]);
    publish(&commit);
    assert_eq!(source_roots(&worker, "jira").await.len(), 3);
    let mut reader = Mcp::open(&worker);
    let original = comment_window(&mut reader, "fixture document 3", PUBLIC);
    issue_records(&mut reader, false);
    fake.call(
        "edit_comment",
        json!({"issue":101,"identity":201,"body":"fixture document 5"}),
    );
    synced(&worker, &["--kind", "content"]);
    publish(&commit);
    reader = Mcp::open(&worker);
    unavailable(&mut reader, &original, true);
    let edited = comment_window(&mut reader, "fixture document 5", PUBLIC);
    fake.call("delete_comment", json!({"issue":101,"identity":201}));
    fake.call("advance", json!({"seconds":43201}));
    synced(&worker, &["--kind", "content"]);
    publish(&commit);
    reader = Mcp::open(&worker);
    unavailable(&mut reader, &edited, false);
    fake.call(
        "comment",
        json!({"issue":101,"identity":203,"body":"fixture document 5"}),
    );
    synced(&worker, &["--kind", "content"]);
    publish(&commit);
    reader = Mcp::open(&worker);
    unavailable(&mut reader, &edited, false);
    comment_window(
        &mut reader,
        "fixture document 5",
        &format!("{ISSUE}?focusedCommentId=203"),
    );
    drop(reader);
    fake.call(
        "edit",
        json!({"identity":101,"description":"oversized synthetic text ".repeat(8)}),
    );
    fake.call("issue",json!({"identity":104,"summary":"fixture document 4","description":null,"status":null,"issuetype":{"id":"1"},"reporter":null}));
    let report = synced(&worker, &["--kind", "content"]);
    assert_eq!(report["stats"]["quarantined"], 1);
    publish(&commit);
    assert_eq!(source_roots(&worker, "jira").await.len(), 4);
    // A malformed rich-text mark quarantines only its issue: the healthy issue
    // of the same sync publishes and the cursor moves on.
    let marked = json!({"type":"text","text":"fixture document 2","marks":"link"});
    fake.call(
        "edit",
        json!({"identity":103,"description":{"type":"doc","version":1,
            "content":[{"type":"paragraph","content":[marked]}]}}),
    );
    fake.call("issue",json!({"identity":105,"summary":"fixture document 0","description":null,"status":null,"issuetype":{"id":"1"},"reporter":null}));
    // (The quarantine count also holds issue 101, oversized above, when its
    // rotation reads it again.)
    let report = synced(&worker, &["--kind", "content"]);
    assert!(report["stats"]["quarantined"].as_u64() >= Some(1));
    assert_eq!(report["stats"]["cursor_advanced"], true);
    publish(&commit);
    assert_eq!(source_roots(&worker, "jira").await.len(), 5);
    assert_eq!(texts(&worker, 105).await, ["P1-105 fixture document 0"]);
    assert_eq!(texts(&worker, 103).await, ["P1-103 fixture document 2"]);
    // A valid edit brings the issue's text back.
    fake.call(
        "edit",
        json!({"identity":103,"description":null,"summary":"fixture document 3"}),
    );
    synced(&worker, &["--kind", "content"]);
    publish(&commit);
    assert_eq!(texts(&worker, 103).await, ["P1-103 fixture document 3"]);
    synced(&worker, &["--kind", "content", "--full"]);
    publish(&commit);
    assert_eq!(source_roots(&worker, "jira").await.len(), 5);
    fake.call("delete", json!({"identity":102}));
    fake.call("fail", json!({"path":"/search/jql","times":6}));
    assert!(!sync(&worker, &["--kind", "reconcile"]).status.success());
    publish(&commit);
    assert_eq!(source_roots(&worker, "jira").await.len(), 5);
    synced(&worker, &["--kind", "reconcile"]);
    publish(&commit);
    assert_eq!(source_roots(&worker, "jira").await.len(), 4);
    fake.call("project", json!({"identity":1,"archived":true}));
    synced(&worker, &["--kind", "reconcile"]);
    publish(&commit);
    assert!(source_roots(&worker, "jira").await.is_empty());
}

#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn jira_sync_silent_content_restricted_sections_and_revoke_on_storage() {
    let fake = Fake::start("jira/fake_jira.py");
    let (worker, commit, fixture) = fixture(&fake, SYNC);
    fixture
        .embedding
        .insert_both("Jo", fixture.embedding.vector("fixture document 2"));
    for path in [&worker, &commit] {
        let config = std::fs::read_to_string(path).unwrap().replace_exactly(
            "document_max_bytes='64B'\n# fyrr-test-group-rows = 2",
            "document_max_bytes='64KiB'\n# fyrr-test-group-rows = 8",
            1,
        );
        std::fs::write(path, config).unwrap();
    }
    fake.call("user", json!({"identity":"U002"}));
    fake.call("group", json!({"identity":"g1","members":["U001","U002"]}));
    // Both people can read both issues and have the same display name.
    let person = |id| json!({"accountId":id,"displayName":"Jo"});
    for (id, author, assignee) in [(101, "U001", "U002"), (102, "U002", "U001")] {
        fake.call("issue",json!({"identity":id,"summary":"fixture document 0","description":null,"status":null,"issuetype":{"id":"1"},"reporter":person(author),"assignee":person(assignee)}));
    }
    fake.call("group", json!({"identity":"g2","members":["U001","U002"]}));
    fake.call(
        "comment",
        json!({"issue":101,"identity":201,"body":"fixture document 3"}),
    );
    // The byline and the first part fill exactly one 16 KiB record.
    let first = "ž ".repeat(5456);
    fixture.embedding.insert_both(
        &format!("Fixture author:\n{first}"),
        fixture.embedding.vector("fixture document 4"),
    );
    fixture.embedding.insert_both(
        "violetdecision",
        fixture.embedding.vector("fixture document 1"),
    );
    fake.call("comment",json!({"issue":101,"identity":987654321,"body":format!("{first}violetdecision"),"visibility":{"type":"group","identifier":"g2"}}));
    let (mut directory, other) = link_readers(&worker).await;
    synced(
        &worker,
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
    let root = "jira:11111111-1111-4111-8111-111111111111:issue:101";
    let mut reader = super::mcp::Mcp::open(&worker);
    let mut second = super::mcp::Mcp::open(&other);
    for (client, authored, assigned) in [(&mut reader, 101, 102), (&mut second, 102, 101)] {
        let visible = super::mcp::body(
            client.call("search", json!({"authors":["Jo"], "order":"updated_at"})),
        );
        assert_eq!(visible["hits"].as_array().unwrap().len(), 2, "{visible}");
        for (request, expected) in [
            (json!({"me":"author","order":"updated_at"}), authored),
            (
                json!({"me":"assignee","query":"fixture query","sources":["jira"]}),
                assigned,
            ),
        ] {
            let result = super::mcp::body(client.call("search", request));
            assert_eq!(
                result["hits"].as_array().unwrap().len(),
                1,
                "{authored} {expected} {result}"
            );
            assert_eq!(
                result["hits"][0]["root_id"],
                format!("jira:11111111-1111-4111-8111-111111111111:issue:{expected}")
            );
        }
    }
    let saved = comment_window(&mut reader, "violetdecision", RESTRICTED);
    issue_records(&mut reader, true);
    issue_records(&mut second, true);
    // Losing the comment group leaves both users in the project group.
    fake.call("group", json!({"identity":"g2","members":["U002"]}));
    synced(&worker, &["--kind", "permissions", "--kind", "members"]);
    publish(&commit);
    unavailable(&mut reader, &saved, false);
    let search = body(reader.call(
        "search",
        json!({"query":"violetdecision","sources":["jira"]}),
    ));
    assert!(!search.to_string().contains("987654321"));
    comment_window(&mut reader, "fixture document 3", PUBLIC);
    issue_records(&mut reader, false);
    assert_eq!(
        comment_window(&mut second, "violetdecision", RESTRICTED),
        saved
    );
    issue_records(&mut second, true);
    let filters = super::mcp::body(reader.call("list_filters", json!({})));
    assert!(!filters.to_string().contains("tok:"));
    let unavailable = reader.call(
        "search",
        json!({"me":"author","order":"updated_at","sources":["unknown"]}),
    );
    assert_eq!(
        unavailable["structuredContent"]["message"],
        "me requires a signed-in person with a linked account"
    );
    directory.links.pop();
    directory.built_at = fyrr_core::clock::now();
    super::directory::publish_held(&worker, &directory)
        .await
        .unwrap();
    let unlinked = second.call(
        "search",
        json!({"me":"author","order":"updated_at","sources":["jira"]}),
    );
    assert_eq!(
        unlinked["structuredContent"],
        unavailable["structuredContent"]
    );
    for query in ["fixture query", "fixture document 3"] {
        let result = reader.call(
            "search",
            json!({"sources":["jira"],"query":query,"limit":10}),
        );
        assert!(
            !result["structuredContent"]["hits"]
                .as_array()
                .unwrap()
                .is_empty()
        );
    }
    let result = reader.call("fetch", json!({"source_id":"jira","root_id":root}));
    assert!(
        !result["structuredContent"]["documents"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    fake.call("group", json!({"identity":"g1","members":[]}));
    synced(&worker, &["--kind", "permissions", "--kind", "members"]);
    publish(&commit);
    // A running session reads the head at every request here and answers
    // under the published identity: the revoke reaches it without a new session.
    for (tool, request, key) in [
        (
            "search",
            json!({"sources":["jira"],"query":"fixture query","limit":10}),
            "hits",
        ),
        (
            "search",
            json!({"sources":["jira"],"query":"fixture document 3","limit":10}),
            "hits",
        ),
        (
            "fetch",
            json!({"source_id":"jira","root_id":root}),
            "documents",
        ),
    ] {
        let result = reader.call(tool, request);
        assert!(!result["isError"].as_bool().unwrap_or(false));
        assert!(
            result["structuredContent"][key]
                .as_array()
                .unwrap()
                .is_empty()
        );
    }
}

#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn jira_sync_archived_issue_is_deleted_and_returns_hidden_until_its_rights_on_storage() {
    let fake = Fake::start("jira/fake_jira.py");
    let (worker, commit, fixture) = fixture(&fake, SYNC);
    for id in [101, 102, 103] {
        fake.call("issue", json!({"identity":id,"summary":format!("fixture document {}", id-101),"description":null,"status":null,"issuetype":{"id":"1"},"reporter":null}));
    }
    super::directory::link_account(
        &worker,
        "jira",
        "atlassian.net:11111111-1111-4111-8111-111111111111:U001",
    )
    .await;
    synced(
        &worker,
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
    let root = |id: u32| format!("jira:11111111-1111-4111-8111-111111111111:issue:{id}");
    let readable = |id: u32| {
        let mut reader = super::mcp::Mcp::open(&worker);
        let result = reader.call("fetch", json!({"source_id":"jira","root_id":root(id)}));
        !super::mcp::body(result)["documents"]
            .as_array()
            .unwrap()
            .is_empty()
    };
    for id in [101, 102, 103] {
        assert!(readable(id), "{id}");
    }
    fake.call("archive", json!({"identity":101}));
    fake.call("delete", json!({"identity":102}));
    synced(&worker, &["--kind", "reconcile"]);
    publish(&commit);
    assert_eq!(source_roots(&worker, "jira").await.len(), 1);
    assert!(!readable(101) && !readable(102) && readable(103));
    synced(&worker, &["--kind", "permissions"]);
    publish(&commit);
    fake.call("unarchive", json!({"identity":101}));
    fake.call("advance", json!({"seconds":43201}));
    synced(&worker, &["--kind", "content"]);
    publish(&commit);
    assert_eq!(source_roots(&worker, "jira").await.len(), 2);
    assert!(!readable(101), "no permissions read named it since");
    synced(&worker, &["--kind", "permissions"]);
    publish(&commit);
    assert!(readable(101));
    // A changed comment audience takes effect with content alone.
    fake.call("comment",json!({"issue":101,"identity":201,"body":"fixture document 1","visibility":{"type":"group","identifier":"g1"}}));
    let content = &["--kind", "content"];
    synced(&worker, content);
    publish(&commit);
    assert!(readable(101));
    assert_eq!(texts(&worker, 101).await.len(), 2);
    assert_eq!(synced(&worker, content)["stats"]["upserts"], 0);

    fake.call(
        "edit_comment",
        json!({"issue":101,"identity":201,"visibility":null,"body":"Updated comment"}),
    );
    fixture.embedding.insert_both(
        "fyrr model verification",
        fixture.embedding.vector("fixture query"),
    );
    fixture
        .embedding
        .state
        .mode
        .store(7, std::sync::atomic::Ordering::SeqCst);
    assert_eq!(
        synced(&worker, content)["stats"]["embedding_text_refused"],
        1
    );
    publish(&commit);
    assert!(!readable(101) && readable(103));
    assert!(texts(&worker, 101).await.is_empty());
    synced(&worker, &["--kind", "permissions", "--kind", "members"]);
    publish(&commit);
}

#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn jira_sync_mixed_projects_restricts_issues_and_revokes_access_on_storage() {
    let fake = Fake::start("jira/fake_jira.py");
    let (worker, commit, fixture) = fixture(&fake, SYNC);
    for path in [&worker, &commit] {
        let config = std::fs::read_to_string(path).unwrap();
        std::fs::write(
            path,
            config.replace_exactly("projects=[1]", "projects=[1,2,3,4,5,6]", 1),
        )
        .unwrap();
    }
    fake.call("user", json!({"identity":"U002"}));
    let (_, other) = link_readers(&worker).await;
    // Company-managed P1 shares the source with open, limited and private team projects.
    fake.call("project", json!({"identity":2,"simplified":true}));
    fake.call(
        "project",
        json!({"identity":3,"style":"next-gen","projectTypeKey":"business"}),
    );
    fake.call("project", json!({"identity":4,"simplified":true}));
    fake.call(
        "project",
        json!({"identity":5,"projectTypeKey":"service_desk"}),
    );
    fake.call("project", json!({"identity":6}));
    fake.call("browse", json!({"project":6,"holder":{"type":"anyone"}}));
    let summary = "fixture document 0";
    for (project, id) in [
        (1, 101),
        (2, 102),
        (2, 202),
        (3, 103),
        (4, 104),
        (5, 105),
        (6, 106),
    ] {
        fake.call("issue", json!({"identity":id,"project":project,"summary":summary,"description":null,"status":null,"issuetype":{"id":"1"},"reporter":null}));
        fixture.embedding.insert_both(
            &format!("P{project}-{id} {summary}"),
            fixture.embedding.vector(summary),
        );
    }
    // Both can browse P2, but only U001 can open its restricted issue 202.
    fake.call(
        "set_access",
        json!({"account":"U001","projects":[2,3,4],"issues":[102,103,104,202]}),
    );
    // An issue grant for 104 without its private project must not grant access.
    fake.call(
        "set_access",
        json!({"account":"U002","projects":[2,3],"issues":[102,103,104]}),
    );
    let report = synced(
        &worker,
        &[
            "--kind",
            "content",
            "--kind",
            "permissions",
            "--kind",
            "members",
            "--kind",
            "reconcile",
        ],
    );
    let skipped =
        json!({"team_managed":0,"service":1,"public_browse":1,"configuration_error":false});
    for kind in ["content", "permissions", "members", "reconcile"] {
        assert_eq!(
            super::synthetic::kind_stats(&report, kind)["skipped_projects"],
            skipped,
            "{kind}"
        );
    }
    publish(&commit);
    let root = |id| format!("jira:11111111-1111-4111-8111-111111111111:issue:{id}");
    let published = [101, 102, 103, 104, 202].map(root);
    assert_eq!(source_roots(&worker, "jira").await, published);
    // Read the new publication after each commit. A session pinned before a
    // row permission change can refuse all requests until its version check.
    let visible = |config: &Path| {
        let mut reader = Mcp::open(config);
        published
            .iter()
            .filter(|id| {
                let result = body(reader.call("fetch", json!({"source_id":"jira","root_id":id})));
                !result["documents"].as_array().unwrap().is_empty()
            })
            .cloned()
            .collect::<Vec<_>>()
    };
    assert_eq!(visible(&worker), published);
    assert_eq!(visible(&other), [102, 103].map(root));
    let permissions = &["--kind", "permissions"];
    fake.call(
        "fail",
        json!({"path":"/project/6/permissionscheme","status":429,"headers":{"Retry-After":"301"}}),
    );
    assert!(!sync(&worker, permissions).status.success());
    publish(&commit);
    assert_eq!(visible(&worker), published);

    // A private team's anonymous 404 must not block a company group revocation.
    fake.call("group", json!({"identity":"g1","members":["U002"]}));
    fake.call(
        "fail",
        json!({"path":"/mypermissions","status":404,"times":6}),
    );
    let rights = &["--kind", "permissions", "--kind", "members"];
    synced(&worker, rights);
    publish(&commit);
    let team = [102, 103, 104, 202].map(root);
    assert_eq!(visible(&worker), team);

    // Remove U001 from P4 and issue 202. A failed check must publish neither change.
    fake.call(
        "set_access",
        json!({"account":"U001","projects":[2,3],"issues":[102,103]}),
    );
    fake.call("fail", json!({"path":"/permissions/check","status":403}));
    assert!(!sync(&worker, permissions).status.success());
    publish(&commit);
    assert_eq!(visible(&worker), team);
    assert_eq!(visible(&other), [101, 102, 103].map(root));

    fake.call("group", json!({"identity":"g1","members":[]}));
    fake.call(
        "fail",
        json!({"path":"/permissions/check","status":429,"headers":{"Retry-After":"1"}}),
    );
    synced(&worker, rights);
    publish(&commit);
    assert_eq!(visible(&worker), [102, 103].map(root));
    assert_eq!(visible(&other), [102, 103].map(root));

    for project in 1..=4 {
        fake.call(
            "project",
            json!({"identity":project,"projectTypeKey":"service_desk"}),
        );
    }
    let output = sync(&worker, permissions);
    let report = super::synthetic::synced(&output);
    let skipped =
        json!({"team_managed":0,"service":5,"public_browse":1,"configuration_error":true});
    assert_eq!(
        super::synthetic::kind_stats(&report, "permissions")["skipped_projects"],
        skipped
    );
    assert!(String::from_utf8_lossy(&output.stderr).contains("no supported Jira project"));
    publish(&commit);
    assert!(visible(&worker).is_empty());
    assert!(visible(&other).is_empty());
    assert_eq!(source_roots(&worker, "jira").await, published);
    let status = super::hosts::command(&worker, &["writer", "status", "--sources"]);
    let read = status["source_reads"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["source_id"] == "jira" && row["kind"] == "permissions")
        .unwrap();
    assert_eq!(read["skipped_projects"], skipped);
}

#[tokio::test]
#[ignore = "actual worker/reader and local storage; coordinator Cargo slot"]
async fn jira_issue_key_attribute_finds_one_issue_for_a_permitted_subject_on_storage() {
    let fake = Fake::start("jira/fake_jira.py");
    let (worker, commit, _root) = fixture(&fake, FIXED);
    for (id, summary) in [(101, "fixture document 0"), (102, "fixture document 1")] {
        fake.call("issue", json!({"identity":id,"summary":summary,"description":null,"status":null,"issuetype":{"id":"1"},"reporter":null}));
    }
    synced(&worker, &["--kind", "content"]);
    publish(&commit);
    let by_key = |key: &str| json!({"sources":["jira"],"attributes":[{"key":"jira.key","values":[key]}],"order":"updated_at","limit":10});
    let mut reader = super::mcp::Mcp::open(&worker);
    let result = super::mcp::body(reader.call("search", by_key("P1-101")));
    let hits = result["hits"].as_array().unwrap();
    assert_eq!(hits.len(), 1, "one issue carries the key: {result}");
    assert_eq!(
        hits[0]["root_id"],
        "jira:11111111-1111-4111-8111-111111111111:issue:101"
    );
    assert_eq!(
        hits[0]["source_uri"],
        "https://synthetic.atlassian.net/browse/P1-101"
    );
    let result = super::mcp::body(reader.call("search", by_key("P1-999")));
    assert!(result["hits"].as_array().unwrap().is_empty());
    drop(reader);

    let denied = worker.with_file_name("jira-key-no-grants.toml");
    std::fs::write(
        &denied,
        std::fs::read_to_string(&worker)
            .unwrap()
            .replace_exactly("fixture-subject", "no-grants-subject", 1)
            .replace_exactly(
                "stdio_readers = [\"grp:allow\"]",
                "stdio_readers = [\"grp:nobody\"]",
                1,
            ),
    )
    .unwrap();
    publish(&denied);
    let mut reader = super::mcp::Mcp::open(&denied);
    let result = super::mcp::body(reader.call("search", by_key("P1-101")));
    assert!(
        result["hits"].as_array().unwrap().is_empty(),
        "a subject without the grant finds nothing: {result}"
    );
}
