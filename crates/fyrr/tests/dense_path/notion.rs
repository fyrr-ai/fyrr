//! The bundled Notion provider through `fyrr writer sync` on the local storage,
//! against the synthetic Notion of `connectors/tests/notion/fake_notion.py`
//! served over HTTP.
//!
//! Page texts are `fixture document N`. A standalone page is indexed as its
//! title above that text, which the fixture's embedding service knows by the
//! vector of the text itself. The writer's `document_max_bytes` is 64 bytes.
use super::hosts::{earlier_release, worker_command};
use super::incremental_source::{publish, source_roots};
use super::synthetic::{FIXED, connector_fixture};
use super::*;

/// The fake Notion as a process; it ends when this is dropped.
struct Fake {
    server: super::synthetic::Server,
    token: String,
}

impl Fake {
    fn start() -> Self {
        let server = super::synthetic::Server::start("notion/fake_notion.py");
        let token = server.connection["token"].as_str().unwrap().into();
        Self { server, token }
    }

    /// A page with one paragraph, indexed as its name above `text`; its ID.
    fn page(&self, root: &FixtureRoot, name: &str, parent: &str, text: &str) -> String {
        root.embedding
            .insert_both(&format!("{name}\n\n{text}"), root.embedding.vector(text));
        self.unindexed_page(name, parent, text)
    }

    /// A page the worker never embeds: its text is over the source's limit.
    fn unindexed_page(&self, name: &str, parent: &str, text: &str) -> String {
        let blocks = json!([{"kind": "paragraph", "text": text}]);
        self.server
            .call(
                "page",
                json!({"name": name, "parent": parent, "blocks": blocks}),
            )
            .as_str()
            .unwrap()
            .to_owned()
    }

    /// How often the page's own block list was asked for.
    fn reads(&self, page: &str) -> usize {
        let path = format!("/blocks/{page}/children$");
        self.server
            .call("requests", json!({"match": {"path": path}}))
            .as_array()
            .unwrap()
            .len()
    }
}

/// The dense fixture plus a Notion source rooted at the fake's `root` page,
/// one document per envelope; the worker's config and the committer's.
fn fixture(fake: &Fake) -> (PathBuf, PathBuf, FixtureRoot) {
    let root_page = fake
        .server
        .call("page", json!({"name": "root", "title": "Handbook"}));
    let (worker, commit, root) = connector_fixture(
        &format!(
            "[[sources]]\nid='notion'\ntype='notion'\n{FIXED}\n[sources.settings]\n\
             token={{ env='FYRR_TEST_NOTION_TOKEN' }}\napi_endpoint='{}'\n[sources.scope]\n\
             root_pages=['{}']",
            fake.server.endpoint,
            root_page.as_str().unwrap()
        ),
        1,
    );
    root.embedding.insert_both(
        "Name: fixture document 5",
        root.embedding.vector("fixture document 5"),
    );
    (worker, commit, root)
}

fn sync(worker: &Path, fake: &Fake, args: &[&str]) -> Output {
    let credential = ("FYRR_TEST_NOTION_TOKEN", fake.token.as_str());
    super::synthetic::sync(worker, "notion", credential, args)
}
#[track_caller]
fn synced(worker: &Path, fake: &Fake, args: &[&str]) -> Value {
    super::synthetic::synced(&sync(worker, fake, args))
}

fn sorted(mut ids: Vec<String>) -> Vec<String> {
    ids.sort();
    ids
}

/// A word only in a standalone page's title finds the page by full-text
/// search alone (the query has no vector, so the dense lane is degraded), also
/// when the page was published before titles were indexed: a full sync
/// republishes it with its title although the page did not change.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn notion_full_sync_indexes_the_title_of_a_page_published_without_it_on_storage() {
    let fake = Fake::start();
    let (worker, commit, root) = fixture(&fake);
    let blocks = json!([{"kind": "paragraph", "text": "fixture document 9"}]);
    let page = fake.server.call(
        "page",
        json!({"name": "quokka", "parent": "root", "title": "Rename the quokka marshaller",
               "blocks": blocks}),
    );
    let vector = root.embedding.vector("fixture document 9");
    root.embedding
        .insert_both("fixture document 9", vector.clone());
    root.embedding
        .insert_both("Rename the quokka marshaller\n\nfixture document 9", vector);
    let search = || {
        let result = super::mcp::Mcp::open(&worker).call(
            "search",
            json!({"sources": ["notion"], "query": "quokka", "limit": 10, "output": "metadata"}),
        );
        assert_eq!(result["isError"], false, "{result}");
        let body = &result["structuredContent"];
        assert_eq!(body["metadata"]["degraded"], json!(["dense"]));
        body["hits"]
            .as_array()
            .unwrap()
            .iter()
            .map(|hit| hit["root_id"].as_str().unwrap().to_owned())
            .collect::<Vec<_>>()
    };

    // The release before: its render format, and no title in the text.
    let before_titles = earlier_release(
        &worker,
        r#"from fyrr_connectors.notion import connector
connector.RENDER_FORMAT = "2"
text = connector.Text
connector.Text = lambda limit, title=None: text(limit)
"#,
    );
    let mut before = worker_command(&worker);
    before
        .env("FYRR_TEST_NOTION_TOKEN", &fake.token)
        .env("PYTHONPATH", before_titles)
        .args(["writer", "sync", "notion", "--kind", "content"]);
    assert!(before.output().unwrap().status.success());
    publish(&commit);
    assert!(search().is_empty(), "the title was not indexed yet");

    synced(&worker, &fake, &["--kind", "content", "--full"]);
    publish(&commit);
    assert_eq!(fake.reads(page.as_str().unwrap()), 2);
    assert_eq!(search(), [page.as_str().unwrap()]);
}

#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn notion_content_changes_quarantine_and_reconcile_on_storage() {
    let fake = Fake::start();
    let (worker, commit, root) = fixture(&fake);
    let early = fake.page(&root, "early", "root", "fixture document 0");
    let plan = fake.page(&root, "plan", "root", "fixture document 1");
    let notes = fake.page(&root, "notes", "plan", "fixture document 2");
    let late = fake.page(&root, "late", "root", "fixture document 3");

    // The last page fails. The writer still receives the pending notes
    // and only the last page needs embedding on retry.
    fake.server.call(
        "fail",
        json!({"match": {"path": format!("/blocks/{late}/children$")},
               "status": 503, "times": 6, "retry_after": "0"}),
    );
    assert!(
        !sync(&worker, &fake, &["--kind", "content"])
            .status
            .success()
    );
    publish(&commit);
    assert_eq!(
        source_roots(&worker, "notion").await,
        sorted(vec![early.clone(), plan.clone(), notes.clone()])
    );
    assert_eq!(fake.reads(&early), 1);
    let report = synced(&worker, &fake, &["--kind", "content"]);
    assert_eq!(report["paid_calls"], 1);
    publish(&commit);
    assert_eq!(
        source_roots(&worker, "notion").await,
        sorted(vec![
            early.clone(),
            plan.clone(),
            notes.clone(),
            late.clone()
        ])
    );
    assert_eq!(
        fake.reads(&early),
        1,
        "a page before the position is not read again"
    );

    // Edit, a database row, trash; an oversized page is quarantined and the sync goes on.
    fake.page(&root, "plan", "root", "fixture document 4");
    fake.server
        .call("database", json!({"name": "tasks", "parent": "root"}));
    let task = fake
        .server
        .call(
            "row",
            json!({"name": "task", "database": "tasks", "title": "fixture document 5"}),
        )
        .as_str()
        .unwrap()
        .to_owned();
    fake.unindexed_page("huge", "root", &"fixture document 6 ".repeat(8));
    fake.server.call("trash", json!({"name": "early"}));
    let report = synced(&worker, &fake, &["--kind", "content"]);
    assert_eq!(report["stats"]["quarantined"], 1);
    assert_eq!(
        report["paid_calls"], 2,
        "only the two novel document inputs are embedded"
    );
    publish(&commit);
    let current = sorted(vec![
        plan.clone(),
        notes.clone(),
        late.clone(),
        task.clone(),
    ]);
    assert_eq!(source_roots(&worker, "notion").await, current);

    // A reset cursor walks everything again and publishes nothing twice.
    let reads = fake.reads(&late);
    synced(&worker, &fake, &["--kind", "content", "--full"]);
    assert_eq!(fake.reads(&late), reads + 1);
    publish(&commit);
    assert_eq!(source_roots(&worker, "notion").await, current);

    // A page that left the roots has no change entry. A failed listing
    // deletes nothing; the next complete one removes it.
    fake.server
        .call("move", json!({"name": "notes", "parent": null}));
    synced(&worker, &fake, &["--kind", "content"]);
    fake.server.call(
        "fail",
        json!({"match": {"path": format!("/blocks/{late}/children$")},
               "status": 503, "times": 6, "retry_after": "0"}),
    );
    assert!(
        !sync(&worker, &fake, &["--kind", "reconcile"])
            .status
            .success()
    );
    publish(&commit);
    assert_eq!(source_roots(&worker, "notion").await, current);
    synced(&worker, &fake, &["--kind", "reconcile"]);
    publish(&commit);
    assert_eq!(
        source_roots(&worker, "notion").await,
        sorted(vec![plan, late, task])
    );
}

#[test]
#[ignore = "real CLI on local storage; scripts/ci"]
fn notion_check_reads_only_root_metadata_before_namespace_creation() {
    let fake = Fake::start();
    let (worker, root) = setup_sized(Backend::Local, 0);
    let pages: Vec<_> = (0..9)
        .map(|i| {
            fake.server.call(
                "page",
                json!({"name": format!("root{i}"), "title": "Soukromý název 🔒"}),
            )
        })
        .collect();
    let config = root.join("check.toml");
    let base = std::fs::read_to_string(&worker).unwrap();
    let source = |roots: serde_json::Value| {
        format!(
            "{base}\n[[sources]]\nid='notion'\ntype='notion'\n{FIXED}\n[sources.settings]\n\
             token={{env='FYRR_TEST_NOTION_TOKEN'}}\napi_endpoint='{}'\n[sources.scope]\nroot_pages={roots}\n",
            fake.server.endpoint
        )
    };
    let check = |settings: &str, token: Option<&str>, success: bool, expected: &str| {
        std::fs::write(&config, settings).unwrap();
        let mut command = worker_command(&config);
        command.env_remove("FYRR_TEST_NOTION_TOKEN");
        if let Some(token) = token {
            command.env("FYRR_TEST_NOTION_TOKEN", token);
        }
        let output = command
            .env("RUST_LOG", "debug")
            .args(["writer", "check", "notion"])
            .output()
            .unwrap();
        let text = report(&output);
        assert!(!super::namespaces::storage_of(&config).exists());
        assert_eq!(root.embedding.calls(), 0);
        assert_eq!(output.status.success(), success, "{text}");
        assert!(text.contains(expected), "{text}");
        assert_eq!(text.contains("(unknown)"), expected == "unknown", "{text}");
        assert!(
            !text.contains("Soukromý")
                && !text.contains("private-marker")
                && !text.contains(token.unwrap_or(&fake.token))
                && !text.contains(pages[0].as_str().unwrap())
        );
    };
    let token = Some(fake.token.as_str());
    let single = source(json!(&pages[..1]));
    check(
        &format!("{single}[writer.credentials]\nFYRR_TEST_NOTION_TOKEN='missing'"),
        token,
        false,
        "stored credential",
    );
    check(&single, None, false, "environment variable");
    check(
        &source(json!(["private-marker"])),
        token,
        false,
        "notion_id_invalid",
    );
    let profile = single.replace(
        "[sources.settings]",
        "[sources.settings]\n\
        profiles=[{user_id='11111111-1111-4111-8111-111111111111',token={env='UNUSED_TOKEN'}}]",
    );
    check(
        &format!("{profile}[writer.credentials]\nUNUSED_TOKEN='missing'"),
        token,
        true,
        "1 root page.",
    );
    check(
        &single,
        Some("refused-credential"),
        false,
        "credential_refused",
    );
    for (status, cause) in [(401, "credential_refused"), (403, "permission_missing")] {
        fake.server.call(
            "fail",
            json!({"match":{"path":"/pages/"},"status":status,"code":""}),
        );
        let mut server = mcp::Mcp::spawn(
            worker_command(&config)
                .env("FYRR_TEST_NOTION_TOKEN", &fake.token)
                .args(["writer", "mcp"]),
            None,
        );
        let response = server.call("writer_check", json!({"source":"notion"}));
        assert_eq!(response["isError"], true);
        let message = response["structuredContent"]["message"].as_str().unwrap();
        assert!(
            message.contains(cause) && message.contains("check"),
            "{message}"
        );
        assert!(!message.contains("Soukromý") && !message.contains(&fake.token));
        assert!(!super::namespaces::storage_of(&config).exists());
    }
    for (status, code, cause) in [
        (403, "", "permission_missing"),
        (404, "", "unknown"),
        (
            503,
            "service_unavailable",
            "notion_api_503_service_unavailable",
        ),
    ] {
        fake.server.call(
            "fail",
            json!({"match":{"path":"/pages/"},"status":status,"code":code}),
        );
        check(&single, token, false, cause);
    }
    let requests = || {
        fake.server
            .call("requests", json!({}))
            .as_array()
            .unwrap()
            .len()
    };
    let before = requests();
    check(&source(json!(pages)), token, true, "at least 8 root pages");
    assert_eq!(requests() - before, 8);
    assert_eq!(fake.reads(pages[0].as_str().unwrap()), 0);
}
