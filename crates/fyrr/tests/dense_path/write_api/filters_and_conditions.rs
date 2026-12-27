//! Writes that a filter selects or a condition guards.
use super::*;

/// A request deletes and patches every document that matches a filter, in the
/// namespace it writes only and whatever the readers of the documents. The
/// deletes come first, so one request replaces the documents of a team, and the
/// documents the request names are written as it says.
#[tokio::test]
#[ignore = "real writer and reader executables on local storage; scripts/ci"]
async fn identity_write_api_deletes_and_patches_the_documents_that_match_a_filter_on_storage() {
    let (config, root, writer) = started("").await;
    embed(
        &root,
        &[
            "blue shirt",
            "red hat",
            "green coat",
            "black scarf",
            "white sock",
            "grey vest",
        ],
    );
    let post = async |body: Value| writer.post(ADMIN_KEY, "dense-fixture", &body).await;
    let team = |name: &str| json!({"field": "team", "op": "eq", "value": name});
    assert_eq!(
        post(json!({
            "settings": {"attributes": {"team": "string", "price": "float"}},
            "upserts": [
                {"id": "a1", "text": "blue shirt", "team": "t1", "price": 1.0, "readers": ["grp:allow"]},
                {"id": "a2", "text": "red hat", "team": "t1", "price": 2.0, "readers": ["usr:nobody"]},
                {"id": "a3", "text": "green coat", "team": "t1", "price": 3.0, "readers": ["grp:allow"]},
                {"id": "b1", "text": "black scarf", "team": "t2", "price": 4.0, "readers": ["grp:allow"]},
            ],
        }))
        .await,
        (200, json!({"upserted": 4, "deleted": 0}))
    );
    // Another namespace holds a document of the same team.
    let other = "shop-other";
    assert_eq!(
        writer
            .post(
                WRITE_KEY,
                other,
                &json!({"settings": {"attributes": {"team": "string"}},
                    "upserts": [{"id": "a2", "text": "red hat", "team": "t1", "readers": ["grp:allow"]}]})
            )
            .await
            .0,
        200
    );

    // The team is replaced: its documents go, whoever may read them, and the
    // rows of the request are written after the deletes, a1 as it says.
    assert_eq!(
        post(json!({
            "delete_where": team("t1"),
            "upserts": [
                {"id": "a1", "text": "white sock", "team": "t1", "price": 1.5, "readers": ["grp:allow"]},
                {"id": "a4", "text": "grey vest", "team": "t1", "price": 6.0, "readers": ["grp:allow"]},
            ],
        }))
        .await,
        (200, json!({"upserted": 2, "deleted": 0, "delete_where_matched": 3}))
    );
    assert_eq!(
        stored(&config, "root_id IN ('a2','a3')").await.num_rows(),
        0
    );
    assert_eq!(
        stored(
            &config,
            "root_id = 'a1' AND searchable_text = 'white sock' AND price = 1.5"
        )
        .await
        .num_rows(),
        1
    );
    assert_eq!(
        stored(&config, "root_id IN ('a4','b1')").await.num_rows(),
        2
    );
    let own = root.join(format!("{other}.toml"));
    std::fs::write(
        &own,
        std::fs::read_to_string(&config).unwrap().replace_exactly(
            "name = \"dense-fixture\"",
            &format!("name = \"{other}\""),
            1,
        ),
    )
    .unwrap();
    assert_eq!(
        stored(&own, "root_id = 'a2'").await.num_rows(),
        1,
        "another namespace is not matched"
    );

    // A patch by filter writes the attributes and keeps the rest as stored,
    // the vector included, and embeds nothing.
    let vector_before = stored(&config, "root_id = 'b1'").await["vector"].to_data();
    let calls = root.embedding.calls();
    assert_eq!(
        post(json!({"patch_where": {"filter": team("t2"), "set": {"price": 9.5, "vector": null, "readers": ["usr:nobody"]}}}))
            .await,
        (200, json!({"upserted": 0, "deleted": 0, "patch_where_matched": 1}))
    );
    assert_eq!(root.embedding.calls(), calls);
    let b1 = stored(
        &config,
        "root_id = 'b1' AND price = 9.5 AND searchable_text = 'black scarf'",
    )
    .await;
    assert_eq!(b1.num_rows(), 1);
    assert_eq!(b1["vector"].to_data(), vector_before);
    assert!(
        !hits(&config, "black scarf").contains(&"b1".to_owned()),
        "its readers changed"
    );
    assert_eq!(
        stored(&config, "root_id = 'a1' AND price = 1.5")
            .await
            .num_rows(),
        1,
        "a document outside the filter stayed"
    );

    // Deletes by filter come first: a patch by id of a document they delete
    // finds it deleted. A patch by id over a patch by filter wins.
    assert_eq!(
        post(json!({
            "delete_where": team("t1"),
            "patch_where": {"filter": {"field": "price", "op": "gt", "value": 0}, "set": {"price": 7.0}},
            "patches": [{"id": "a1", "price": 5.0}, {"id": "b1", "price": 8.0}],
        }))
        .await,
        (
            200,
            json!({"upserted": 0, "deleted": 0, "patched": 1, "skipped": 1,
                "delete_where_matched": 2, "patch_where_matched": 1})
        )
    );
    assert_eq!(
        stored(&config, "root_id IN ('a1','a4')").await.num_rows(),
        0
    );
    assert_eq!(
        stored(&config, "root_id = 'b1' AND price = 8.0")
            .await
            .num_rows(),
        1
    );

    // A change of the request whose condition is not met writes nothing and
    // does not hold the filters back: the filter patch writes its readers, and
    // the filter delete deletes a document that a conditional upsert would replace.
    let never = json!({"field": "price", "op": "gt", "value": 100});
    assert_eq!(
        post(
            json!({"upserts": [{"id": "c1", "text": "grey vest", "team": "t3", "price": 1.0,
            "readers": ["grp:allow"]}]})
        )
        .await
        .0,
        200
    );
    assert!(!hits(&config, "black scarf").contains(&"b1".to_owned()));
    assert_eq!(
        post(json!({
            "patch_where": {"filter": team("t2"), "set": {"readers": ["grp:allow"]}},
            "patches": [{"id": "b1", "price": 3.0}],
            "delete_where": team("t3"),
            "upserts": [{"id": "c1", "text": "grey vest", "team": "t3", "price": 2.0,
                "readers": ["grp:allow"]}],
            "conditions": {"b1": never, "c1": never},
        }))
        .await,
        (
            200,
            json!({"upserted": 0, "deleted": 0, "patched": 0, "skipped": 2,
                "delete_where_matched": 1, "patch_where_matched": 1})
        ),
        "filter matches are independent of skipped changes"
    );
    assert!(
        hits(&config, "black scarf").contains(&"b1".to_owned()),
        "its readers changed"
    );
    assert_eq!(
        stored(&config, "root_id = 'b1' AND price = 8.0")
            .await
            .num_rows(),
        1,
        "the patch of its price was skipped"
    );
    assert_eq!(stored(&config, "root_id = 'c1'").await.num_rows(), 0);

    // A key without the `admin` role learns nothing from a filter: it is refused
    // whatever the filter matches, or holds, and nothing changes.
    for body in [
        json!({"delete_where": team("t2")}),
        json!({"patch_where": {"filter": team("t2"), "set": {"price": 1.0}}}),
        json!({"delete_where": {"and": []}}),
        json!({"patch_where": {"filter": team("t2"), "set": []}}),
    ] {
        assert_eq!(
            writer.post(WRITE_KEY, "dense-fixture", &body).await,
            (403, json!({"error": "forbidden"}))
        );
    }
    assert_eq!(
        stored(&config, "root_id = 'b1' AND price = 8.0")
            .await
            .num_rows(),
        1
    );

    // A filter that matches nothing changes nothing.
    assert_eq!(
        post(json!({"delete_where": team("none"), "patch_where": null})).await,
        (
            200,
            json!({"upserted": 0, "deleted": 0, "delete_where_matched": 0})
        )
    );
    assert_eq!(stored(&config, "root_id = 'b1'").await.num_rows(), 1);

    // A filter that is not valid for the namespace, a patch of a text, or of
    // an attribute it does not declare, is refused whole.
    for (body, code) in [
        (
            json!({"delete_where": {"field": "colour", "op": "eq", "value": "red"}}),
            "filter_invalid",
        ),
        (
            json!({"delete_where": {"field": "team", "op": "eq", "value": 5}}),
            "filter_invalid",
        ),
        (
            json!({"patch_where": {"filter": team("t2"), "set": {"text": "red hat"}}}),
            "text_not_patchable",
        ),
        (
            json!({"patch_where": {"filter": team("t2"), "set": {"colour": "red"}}}),
            "attribute_undeclared",
        ),
    ] {
        assert_eq!(post(body).await, (400, json!({"error": code})));
    }
    assert_eq!(post(json!({"delete_where": {"and": []}})).await.0, 400);
    // `set` is a patch row, and held to the size of one.
    assert_eq!(
        post(json!({"patch_where": {"filter": team("t2"), "set": {"team": "t".repeat(1 << 20)}}}))
            .await,
        (413, json!({"error": "row_too_large"}))
    );
    // `set` is read as a row on its own: nested 126 levels deep, which the
    // whole body could not hold, it is refused as a value of its attribute.
    let nested = (1..126).fold(json!(1.0), |inner, _| json!([inner]));
    assert_eq!(
        post(json!({"patch_where": {"filter": team("t2"), "set": {"price": nested}}})).await,
        (400, json!({"error": "attribute_type_mismatch"}))
    );
    assert_eq!(stored(&config, "root_id = 'b1'").await.num_rows(), 1);

    // A namespace that holds nothing answers at once.
    let empty = tokio::time::timeout(
        Duration::from_secs(60),
        writer.post(
            ADMIN_KEY,
            "shop-empty",
            &json!({"settings": {"attributes": {"team": "string"}}, "delete_where": team("t1"),
                "patch_where": {"filter": team("t2"), "set": {"team": "moved"}}}),
        ),
    )
    .await
    .expect("answered without waiting for a publication");
    assert_eq!(
        empty,
        (
            200,
            json!({"upserted": 0, "deleted": 0,
                "delete_where_matched": 0, "patch_where_matched": 0})
        )
    );
}

/// A filter that matches more documents than `MAX_FILTER_WRITE_DOCUMENTS`
/// fails its request and changes nothing; one that matches exactly that many
/// is applied.
#[tokio::test]
#[ignore = "real writer and reader executables on local storage; scripts/ci"]
async fn identity_write_api_refuses_a_filter_that_matches_too_many_documents_on_storage() {
    use fyrr_core::limits::write::MAX_FILTER_WRITE_DOCUMENTS as MAX;
    let (config, _root, writer) = started("open = true").await;
    let namespace = "dense-fixture";
    // Vectors of 16 numbers keep the thousands of rows small. The namespace is
    // created by a small request; the many documents come after its indexes.
    let row = |n: usize, team: &str| {
        json!({"id": format!("d{n}"), "text": format!("text {n}"), "team": team,
            "vector": vector(0, 16)})
    };
    assert_eq!(
        writer
            .post(
                WRITE_KEY,
                namespace,
                &json!({"settings": {"embedding": {"dimensions": 16}, "attributes": {"team": "string"}},
                    "upserts": [row(0, "keep")]})
            )
            .await,
        (200, json!({"upserted": 1, "deleted": 0}))
    );
    let mut rows: Vec<_> = (1..=MAX).map(|n| row(n, "big")).collect();
    rows.push(row(MAX + 1, "extra"));
    assert_eq!(
        writer
            .post(WRITE_KEY, namespace, &json!({"upserts": rows}))
            .await,
        (200, json!({"upserted": MAX + 1, "deleted": 0}))
    );
    let big = json!({"field": "team", "op": "eq", "value": "big"});
    let both = json!({"field": "team", "op": "in", "value": ["big", "extra"]});
    assert_eq!(
        writer
            .post(ADMIN_KEY, namespace, &json!({"delete_where": both}))
            .await,
        (409, json!({"error": "rejected"}))
    );
    assert_eq!(
        writer
            .post(
                ADMIN_KEY,
                namespace,
                &json!({"delete_where": big, "patch_where": {"filter": both, "set": {"team": "moved"}}})
            )
            .await,
        (409, json!({"error": "rejected"}))
    );
    assert_eq!(
        stored(&config, "team IN ('big', 'extra')").await.num_rows(),
        MAX + 1,
        "nothing changed"
    );
    assert_eq!(
        writer
            .post(ADMIN_KEY, namespace, &json!({"delete_where": big}))
            .await,
        (
            200,
            json!({"upserted": 0, "deleted": 0, "delete_where_matched": MAX})
        )
    );
    assert_eq!(
        stored(&config, "team IN ('keep', 'extra')")
            .await
            .num_rows(),
        2
    );
    assert_eq!(stored(&config, "team = 'big'").await.num_rows(), 0);
    // Every admitted subject counts every row of an open namespace.
    let counted =
        body(Mcp::open(&config).call("aggregate", json!({"aggregations": [{"op": "count"}]})));
    assert_eq!(counted["groups"], json!([{"key": [], "values": [2]}]));
}

/// A change with a condition applies only to a stored document that meets it,
/// and is skipped and counted otherwise; the other changes of its request
/// apply. A document that is not there meets the condition of an upsert only.
#[tokio::test]
#[ignore = "real writer and reader executables on local storage; scripts/ci"]
async fn identity_write_api_applies_a_change_only_when_its_condition_holds_on_storage() {
    use super::namespaces::{copied, elsewhere};
    let (config, root) = setup_sized(Backend::Local, 0);
    let address = free_address();
    configure(&config, &address, "");
    let text = std::fs::read_to_string(&config).unwrap();
    std::fs::write(
        &config,
        text.replace("[writer]", "[writer]\ndelete_version_retention='7d'")
            + "[writer.serve]\nmaintenance=false\n",
    )
    .unwrap();
    let writer = Writer::start(&config, &root, address).await;
    embed(&root, &["blue shirt", "red hat", "green coat"]);
    let post = async |body: Value| writer.post(ADMIN_KEY, "dense-fixture", &body).await;
    let newer = json!({"field": "modified", "op": "lt", "value": {"row": "modified"}});
    assert_eq!(
        post(json!({
            "settings": {"attributes": {"version": "int", "owner": "string", "modified": "datetime"}},
            "upserts": [
                {"id": "a1", "text": "blue shirt", "version": 1, "modified": "2026-01-01T00:00:00Z"},
                {"id": "a2", "text": "red hat", "version": 5},
            ],
        }))
        .await,
        (200, json!({"upserted": 2, "deleted": 0}))
    );

    // An upsert that writes only if the stored `modified` is older than its own.
    let upsert = |version: u32, modified: &str| {
        json!({
            "upserts": [{"id": "a1", "text": "blue shirt", "version": version, "modified": modified}],
            "conditions": {"a1": newer},
        })
    };
    assert_eq!(
        post(upsert(2, "2026-02-01T00:00:00Z")).await,
        (200, json!({"upserted": 1, "deleted": 0, "skipped": 0}))
    );
    assert_eq!(
        post(upsert(3, "2026-01-15T00:00:00Z")).await,
        (200, json!({"upserted": 0, "deleted": 0, "skipped": 1})),
        "an older write is skipped and counted"
    );
    assert_eq!(
        stored(&config, "root_id = 'a1' AND version = 2")
            .await
            .num_rows(),
        1
    );

    // No stored document: an upsert applies, a patch or a delete is skipped.
    // The second upsert must keep its own columns when the first is skipped.
    assert_eq!(
        post(json!({
            "upserts": [
                {"id": "a1", "text": "blue shirt", "version": 0},
                {"id": "a3", "text": "green coat", "version": 1},
            ],
            "patches": [{"id": "zz", "version": 9}],
            "deletes": ["yy"],
            "conditions": {
                "a1": {"field": "version", "op": "lt", "value": {"row": "version"}},
                "a3": {"field": "version", "op": "lt", "value": {"row": "version"}},
                "zz": {"field": "version", "op": "eq", "value": 1},
                "yy": {"field": "version", "op": "eq", "value": 1},
            },
        }))
        .await,
        (
            200,
            json!({"upserted": 1, "deleted": 0, "patched": 0, "skipped": 3})
        )
    );
    assert_eq!(
        stored(&config, "root_id = 'a3' AND version = 1")
            .await
            .num_rows(),
        1
    );
    assert_eq!(
        stored(&config, "root_id IN ('zz', 'yy')").await.num_rows(),
        0
    );

    // A patch that sets an owner only while there is none; the request's other
    // changes apply whatever happens to it.
    let claim = |owner: &str| {
        json!({
            "patches": [{"id": "a2", "owner": owner}],
            "upserts": [{"id": "a1", "text": "blue shirt", "version": 4, "modified": "2026-01-01T00:00:00Z"}],
            "conditions": {
                "a2": {"field": "owner", "op": "eq", "value": null},
                "a1": newer,
            },
        })
    };
    assert_eq!(
        post(claim("ann")).await,
        (
            200,
            json!({"upserted": 0, "deleted": 0, "patched": 1, "skipped": 1})
        )
    );
    assert_eq!(
        post(claim("bob")).await,
        (
            200,
            json!({"upserted": 0, "deleted": 0, "patched": 0, "skipped": 2})
        )
    );
    assert_eq!(
        stored(&config, "root_id = 'a2' AND owner = 'ann' AND version = 5")
            .await
            .num_rows(),
        1
    );

    // A delete that waits for the version it saw.
    let delete = |version: u32| {
        json!({
            "deletes": ["a2"],
            "conditions": {"a2": {"field": "version", "op": "eq", "value": version}},
        })
    };
    assert_eq!(
        post(delete(4)).await,
        (200, json!({"upserted": 0, "deleted": 0, "skipped": 1}))
    );
    assert_eq!(stored(&config, "root_id = 'a2'").await.num_rows(), 1);
    assert_eq!(
        post(delete(5)).await,
        (200, json!({"upserted": 0, "deleted": 1, "skipped": 0}))
    );
    assert_eq!(stored(&config, "root_id = 'a2'").await.num_rows(), 0);
    assert_eq!(
        post(delete(5)).await,
        (200, json!({"upserted": 0, "deleted": 0, "skipped": 1})),
        "a deleted document is no document"
    );

    // Compare dates as instants, including for a repeat with another UTC offset.
    let by_date = |date: &str| {
        json!({"deletes": ["a1"],
        "conditions": {"a1": {"field": "modified", "op": "lt", "value": date}}})
    };
    for date in ["2026-03-01T00:00:00Z", "2026-03-01T01:00:00+01:00"] {
        assert_eq!(post(by_date(date)).await.1["deleted"], 1);
    }
    assert_eq!(
        post(upsert(3, "2026-02-28T23:59:59Z")).await.1["skipped"],
        1
    );

    // A strict version delete orders a replay even while no content is left.
    let delete_at = |version| {
        json!({"deletes":["a3"],
        "conditions":{"a3":{"field":"version","op":"lt","value":version}}})
    };
    let replay = |version| {
        json!({"upserts":[{"id":"a3","text":"green coat","version":version}],
        "conditions":{"a3":{"field":"version","op":"lt","value":{"row":"version"}}}})
    };
    let deleted = (200, json!({"upserted":0,"deleted":1,"skipped":0}));
    let applied = (200, json!({"upserted":1,"deleted":0,"skipped":0}));
    assert_eq!(post(delete_at(5)).await, deleted);
    let publication = super::hosts::publication(&config).await.1.publication_id;
    assert_eq!(post(delete_at(5)).await, deleted);
    for version in [3, 6] {
        assert_eq!(
            post(json!({"patches":[{"id":"a3","version":version}],
            "conditions":{"a3":{"field":"version","op":"lt","value":{"row":"version"}}}}))
            .await,
            (
                200,
                json!({"upserted":0,"deleted":0,"patched":0,"skipped":1})
            )
        );
    }
    for version in [3, 5] {
        assert_eq!(
            post(replay(version)).await,
            (200, json!({"upserted":0,"deleted":0,"skipped":1}))
        );
    }
    assert_eq!(post(replay(6)).await, applied);
    run_when_free(&config, &["writer", "restore", &publication]).await;
    assert_eq!(post(replay(3)).await.1["skipped"], 1);
    let copy = elsewhere(&config, "versioned", None);
    copied(&config, &copy);
    let markers = async |path: &Path| {
        let config = fyrr_core::config::load(path).unwrap().config;
        let head = fyrr_storage::optional_head(&config).await.unwrap().unwrap();
        let dataset = fyrr_storage::pinned_with(&config, &head, None)
            .await
            .unwrap();
        dataset
            .count_rows(Some("root_id = 'a3' AND source_id != '_api'".into()))
            .await
            .unwrap()
    };
    assert_eq!(markers(&copy).await, 1);
    assert_eq!(post(delete_at(4)).await.1["skipped"], 1);
    let mut mixed = delete_at(7);
    mixed["delete_where"] = json!({"field":"version","op":"eq","value":-1});
    assert_eq!(
        post(mixed).await,
        (
            200,
            json!({"upserted":0,"deleted":1,"skipped":0,"delete_where_matched":0})
        )
    );
    assert_eq!(post(replay(6)).await.1["skipped"], 1);
    fyrr_core::clock::advance(Duration::from_secs(8 * 86400)).unwrap();
    assert_eq!(post(replay(3)).await, applied);
    success(&copy, &["writer", "maintain"]);
    assert_eq!(markers(&copy).await, 0);

    // A condition is checked as a filter is, and names a change of its request.
    for (body, code) in [
        (
            json!({"patches": [{"id": "a1", "version": 1}], "conditions": {"b9": newer}}),
            "condition_invalid",
        ),
        (
            json!({"patches": [{"id": "a1", "version": 1}], "conditions": {"a1": {"field": "colour", "op": "eq", "value": "red"}}}),
            "condition_invalid",
        ),
        (
            json!({"patches": [{"id": "a1", "version": 1}], "conditions": {"a1": {"field": "version", "op": "eq", "value": "one"}}}),
            "condition_invalid",
        ),
        (
            json!({"patches": [{"id": "a1", "version": 1}], "conditions": {"a1": {"field": "version", "op": "eq", "value": {"row": "colour"}}}}),
            "condition_invalid",
        ),
        (
            json!({"deletes": ["a1"], "conditions": {"a1": {"field": "version", "op": "eq", "value": {"row": "version"}}}}),
            "condition_invalid",
        ),
        (
            json!({"patches": [{"id": "a1", "version": 1}], "conditions": {"a1": {"all": []}}}),
            "condition_invalid",
        ),
        // A condition is read on its own, so one nested deeper than the
        // whole body could hold is refused as a condition.
        (
            json!({"deletes": ["a1"], "conditions": {"a1": (0..126).fold(json!(1), |inner, _| json!([inner]))}}),
            "condition_invalid",
        ),
    ] {
        assert_eq!(post(body).await, (400, json!({"error": code})));
    }

    // A condition tells whether a document holds a value, so a key that only
    // writes is refused: it may not read it.
    assert_eq!(
        writer
            .post(
                WRITE_KEY,
                "dense-fixture",
                &json!({"deletes": ["a1"], "conditions": {"a1": {"field": "version", "op": "eq", "value": 1}}})
            )
            .await,
        (403, json!({"error": "forbidden"}))
    );

    // An equality check still skips a delete on an empty namespace.
    let empty = tokio::time::timeout(
        Duration::from_secs(60),
        writer.post(
            ADMIN_KEY,
            "shop-empty",
            &json!({
                "settings": {"attributes": {"version": "int"}},
                "deletes": ["x"],
                "conditions": {"x": {"field": "version", "op": "eq", "value": 1}},
            }),
        ),
    )
    .await
    .expect("answered without waiting for a publication");
    assert_eq!(
        empty,
        (200, json!({"upserted": 0, "deleted": 0, "skipped": 1}))
    );
    // A delete may be the first event delivered by an out-of-order stream.
    assert_eq!(
        writer.post(ADMIN_KEY, "shop-empty", &delete_at(5)).await,
        deleted
    );
    assert_eq!(
        writer.post(ADMIN_KEY, "shop-empty", &replay(3)).await.1["skipped"],
        1
    );
}

/// Requests that wait unpublished, all prepared against the same stored
/// document, cannot all apply a change that only one of them may: the committer
/// tests each condition against what the requests before it left. They share a
/// publication.
#[tokio::test]
#[ignore = "real writer and reader executables on local storage; scripts/ci"]
async fn identity_write_api_lets_one_of_many_unpublished_requests_win_its_condition_on_storage() {
    let _spill = crate::common::park("api-memory");
    let (config, root, writer) = started("").await;
    embed(&root, &["blue shirt"]);
    assert_eq!(
        writer
            .post(
                WRITE_KEY,
                "dense-fixture",
                &json!({
                    "settings": {"attributes": {"owner": "string"}},
                    "upserts": [{"id": "d1", "text": "blue shirt"}],
                })
            )
            .await,
        (200, json!({"upserted": 1, "deleted": 0}))
    );
    // The committer finds the lease taken and publishes nothing until it is
    // released, so the requests below are all prepared against the same document.
    let lease = held_lease(&config).await;
    let before = objects(&config, "dataset.lance/data").len();
    let sequence = super::hosts::publication(&config).await.1.sequence;
    let owners = ["ann", "bob", "cy"];
    let release = async {
        enqueued(&writer, &config, before, owners.len()).await;
        // All three wait and none is published.
        lease.release().await.unwrap();
    };
    let (replies, ()) = tokio::join!(
        futures::future::join_all(owners.iter().map(|owner| {
            let request = json!({
                "upserts": [{"id": owner, "text": "blue shirt"}],
                "patches": [{"id": "d1", "owner": owner}],
                "conditions": {"d1": {"field": "owner", "op": "eq", "value": null}},
            });
            let writer = &writer;
            async move { writer.post(ADMIN_KEY, "dense-fixture", &request).await }
        })),
        release,
    );
    assert_eq!(
        super::hosts::publication(&config).await.1.sequence,
        sequence + 1
    );
    let applied: Vec<_> = owners
        .iter()
        .zip(&replies)
        .filter(|(_, reply)| {
            assert_eq!(reply.0, 200, "{replies:?}");
            reply.1["patched"] == 1
        })
        .map(|(owner, _)| *owner)
        .collect();
    assert_eq!(applied.len(), 1, "exactly one applies: {replies:?}");
    for reply in &replies {
        let patched = reply.1["patched"].as_u64().unwrap();
        assert_eq!(
            reply.1,
            json!({"upserted": 1, "deleted": 0, "patched": patched, "skipped": 1 - patched})
        );
    }
    assert_eq!(
        stored(
            &config,
            &format!("root_id = 'd1' AND owner = '{}'", applied[0])
        )
        .await
        .num_rows(),
        1
    );
}
