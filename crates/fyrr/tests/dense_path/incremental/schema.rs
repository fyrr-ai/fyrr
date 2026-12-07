//! What a connector namespace stores and serves: its fields as typed columns,
//! its title with a full-text index, and a policy the reader checks by version.
use super::*;

/// The documents of the connector fields cases: one with every field, one with
/// a team only.
fn field_documents(root: &Path) {
    input(
        root,
        json!({"epoch":1,
            "content":[[
                {"id":"a","revision":"r1","texts":["fixture document 0"],"title":"Alpha",
                    "team":"core","status":"open","labels":["bug","ui"],
                    "created_at":"2026-01-02T03:04:05.123456+00:00"},
                {"id":"b","revision":"r1","texts":["fixture document 1"],"team":"infra"},
            ]],
            "permissions":[[
                {"id":"a","revision":"p1","readers":["grp:group"]},
                {"id":"b","revision":"p1","readers":["grp:group"]},
            ]],
            "members":[{"users":[{"id":"u","email":"fixture@example.test",
                    "email_verification":"verified_corporate","active":true}],
                "groups":[{"id":"child","members":["usr:u"]},{"id":"group","members":["grp:child"]}]}]}),
    );
}

/// The tools return a document's fields, filtering by `filter`.
fn read_fields(worker: &Path, filter: Value) {
    let mut client = super::mcp::Mcp::open(worker);
    let found = client.call(
        "search",
        json!({"order":"updated_at","output":"metadata","filter":filter}),
    );
    let hits = found["structuredContent"]["hits"].as_array().unwrap();
    assert_eq!(hits.len(), 1, "{found}");
    let hit = &hits[0];
    assert_eq!(hit["root_id"], "a");
    assert_eq!(hit["title"], "Alpha");
    assert_eq!(hit["team"], "core");
    assert_eq!(hit["status"], "open");
    assert_eq!(hit["labels"], json!(["bug", "ui"]));
    assert_eq!(hit["created_at"], "2026-01-02T03:04:05.123456Z");
    let fetched = client.call("fetch", json!({"source_id":"incremental","root_id":"a"}));
    let document = &fetched["structuredContent"]["documents"][0];
    for field in ["title", "team", "status", "labels", "created_at"] {
        assert_eq!(document[field], hit[field], "{field}");
    }
    let other = client.call("fetch", json!({"source_id":"incremental","root_id":"b"}));
    let other = &other["structuredContent"]["documents"][0];
    assert!(
        other["title"].is_null() && other["created_at"].is_null(),
        "{other}"
    );
    assert_eq!(other["labels"], json!([]));
}

fn sync_fields(worker: &Path) {
    worker_sync(
        worker,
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
}

/// A connector document's title, team, status, labels and creation time are
/// typed columns of its namespace, not part of its stored metadata. The tools
/// filter by them and return them as before.
#[tokio::test]
#[ignore = "real worker and local storage; scripts/ci"]
async fn incremental_connector_fields_are_typed_columns_on_storage() {
    use arrow_array::{ListArray, TimestampMicrosecondArray};
    let setup = setup_sized(Backend::selected(), 8);
    let (worker, commit, root) = fixture_host_at(8, true, "typed-fixture", setup);
    field_documents(&root);
    sync_fields(&worker);
    publish(&commit);

    // The stored rows hold the fields in their own columns and no longer in
    // their metadata.
    let batch = rows(&worker).await;
    let row_of = |root: &str| roots(&batch).iter().position(|r| r == root).unwrap();
    let text = |column: &str, root: &str| {
        let array = fyrr_writer::apply::strings(&batch, column).unwrap();
        let row = row_of(root);
        (!array.is_null(row)).then(|| array.value(row).to_owned())
    };
    assert_eq!(text("title", "a").as_deref(), Some("Alpha"));
    assert_eq!(text("team", "a").as_deref(), Some("core"));
    assert_eq!(text("status", "a").as_deref(), Some("open"));
    assert_eq!(text("title", "b"), None);
    assert_eq!(text("team", "b").as_deref(), Some("infra"));
    let labels = batch
        .column_by_name("labels")
        .unwrap()
        .as_any()
        .downcast_ref::<ListArray>()
        .unwrap();
    let labels_of = |root: &str| {
        let items = labels.value(row_of(root));
        let items = items.as_any().downcast_ref::<StringArray>().unwrap();
        items
            .iter()
            .map(|v| v.unwrap().to_owned())
            .collect::<Vec<_>>()
    };
    assert_eq!(labels_of("a"), ["bug", "ui"]);
    assert!(labels_of("b").is_empty());
    let created = batch
        .column_by_name("created_at")
        .unwrap()
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .unwrap();
    assert_eq!(created.value(row_of("a")), 1_767_323_045_123_456);
    assert!(created.is_null(row_of("b")));
    let metadata = fyrr_writer::apply::strings(&batch, "metadata_json").unwrap();
    assert!(
        !metadata.value(row_of("a")).contains("Alpha"),
        "the title is stored once, in its column"
    );
    let (_, manifest) = publication(&worker).await;
    assert_eq!(manifest.schema_version.to_string(), "6.0");

    read_fields(
        &worker,
        json!({"and":[
            {"field":"team","op":"eq","value":"core"},
            {"field":"labels","op":"contains","value":"bug"},
            {"field":"created_at","op":"gte","value":"2026-01-01T00:00:00Z"}]}),
    );
    std::fs::remove_dir_all(root).unwrap();
}

/// The title of a connector document has a full-text index, so a query ranks
/// by it with `query_attributes`: the document whose title matches comes up on
/// the text lane, and the ones with another or no title do not.
#[tokio::test]
#[ignore = "real worker, HTTP reader and local storage; scripts/ci"]
async fn incremental_connector_title_has_a_full_text_index_on_storage() {
    let setup = setup_sized(Backend::selected(), 8);
    let table = "\n[[identity.api_keys]]\nname='title'\nkey={env='FYRR_TEST_TITLE_KEY'}\nreaders=['grp:group']\n";
    let text = std::fs::read_to_string(&setup.0).unwrap();
    std::fs::write(&setup.0, format!("{text}{table}")).unwrap();
    let (worker, commit, root) = fixture_host_at(8, false, "title-fixture", setup);
    let key = format!("fyrr_key_{:064}", 77);
    let key = key.as_str();
    field_documents(&root);
    sync_fields(&worker);
    // The keys are in the configuration of the commit that binds them.
    let committed = host_command(&commit)
        .args(["writer", "commit"])
        .env("FYRR_TEST_TITLE_KEY", key)
        .output()
        .unwrap();
    assert!(committed.status.success(), "{committed:?}");

    let (_, manifest) = publication(&worker).await;
    assert!(
        manifest
            .indexes
            .iter()
            .any(|index| index.name == "attrfts_title_idx"),
        "the title has a full-text index"
    );

    super::write_service::embed(&root, &["alpha"]);
    let keys = host_command(&commit)
        .args(["writer", "keys"])
        .env("FYRR_TEST_TITLE_KEY", key)
        .output()
        .unwrap();
    assert!(keys.status.success(), "{keys:?}");
    let mut reader = super::http_reader::Reader::start_http(&worker, &root).await;
    let response = reader
        .client
        .post(format!("{}/v1/namespaces/title-fixture/query", reader.base))
        .bearer_auth(key)
        .json(
            &json!({"query": "alpha", "output": "metadata", "consistency": "strong",
            "fields": {"scores": true},
            "query_attributes": [{"attribute": "title"}]}),
        )
        .send()
        .await
        .unwrap();
    let status = response.status();
    let answer: Value = response.json().await.unwrap_or(Value::Null);
    assert_eq!(status, 200, "{answer} {}", reader.stderr_text());
    let scored: Vec<(&str, f64)> = answer["hits"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|hit| {
            Some((
                hit["root_id"].as_str()?,
                hit.get("lexical_score")?.as_f64()?,
            ))
        })
        .collect();
    assert_eq!(scored.len(), 1, "{answer}");
    assert_eq!(scored[0].0, "a", "{answer}");
    reader.stop().await;
    std::fs::remove_dir_all(root).unwrap();
}

/// A reader refuses a published namespace whose policy or manifest an earlier
/// fyrr wrote, by name: the policy 2.2 of v0.1.1, a current policy stamped 3.1
/// and a current manifest stamped 4.1.
#[tokio::test]
#[ignore = "real worker and local storage; scripts/ci"]
async fn incremental_reader_refuses_a_policy_of_an_earlier_fyrr_by_name_on_storage() {
    let setup = setup_sized(Backend::selected(), 8);
    let (worker, _commit, root) = fixture_host_at(8, true, "earlier-fixture", setup);
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let Some(fyrr_core::config::StorageBackend::Local { root: storage }) =
        loaded.config.storage.backend()
    else {
        panic!("local storage")
    };
    let namespace = storage.join("namespaces/earlier-fixture");
    let head_path = namespace.join("head.json");
    let mut head: Value = serde_json::from_slice(&std::fs::read(&head_path).unwrap()).unwrap();
    let policy_path = namespace.join(head["policy"]["object"].as_str().unwrap());
    let current = std::fs::read(&policy_path).unwrap();
    let mut plain: Value = serde_json::from_slice(&current).unwrap();
    plain["schema_version"] = "3.1".into();
    let v011 = std::fs::read(
        crate::common::repo().join("fixtures/contracts/compat/v0.1.1-policy-artifact.json"),
    )
    .unwrap();
    // Overwritten in place: the store keeps the version tag the files carry.
    for bytes in [v011, serde_json::to_vec_pretty(&plain).unwrap()] {
        std::fs::write(&policy_path, &bytes).unwrap();
        head["policy"]["digest"] = fyrr_core::limits::digest(&bytes).into();
        std::fs::write(&head_path, serde_json::to_vec_pretty(&head).unwrap()).unwrap();
        let output = host_command(&worker)
            .args(["reader", "check"])
            .output()
            .unwrap();
        assert!(!output.status.success());
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains("error: namespace_layout_old"), "{stderr}");
    }
    // The current policy again, over a manifest stamped with the plain major.
    std::fs::write(&policy_path, &current).unwrap();
    head["policy"]["digest"] = fyrr_core::limits::digest(&current).into();
    std::fs::write(&head_path, serde_json::to_vec_pretty(&head).unwrap()).unwrap();
    let manifest_path = namespace.join(head["content"]["manifest"].as_str().unwrap());
    let mut manifest: Value =
        serde_json::from_slice(&std::fs::read(&manifest_path).unwrap()).unwrap();
    manifest["schema_version"] = "4.1".into();
    std::fs::write(
        &manifest_path,
        serde_json::to_vec_pretty(&manifest).unwrap(),
    )
    .unwrap();
    let output = host_command(&worker)
        .args(["reader", "check"])
        .output()
        .unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("error: namespace_layout_old"), "{stderr}");
    std::fs::remove_dir_all(root).unwrap();
}
