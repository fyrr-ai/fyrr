//! The document write API of the real writer executable: documents written
//! over HTTP are published whole, searched, fetched and deleted.
use super::hosts::host_command;
use super::mcp::{Mcp, body};
use super::write_service::{
    ADMIN_KEY, READ_KEY, SCOPED_KEY, WRITE_KEY, Writer, configure, embed, enqueued, held_lease,
    hits, objects, publish_keys, run_when_free, secret, staged, started, storage, stored, vector,
};
use super::*;
use std::time::{Duration, Instant};

/// Waits until no other data files than `before` are left: those of a refused
/// request are removed beside its answer.
async fn removed(config: &Path, before: &std::collections::BTreeSet<String>) {
    wait_until_async(
        "the rows are removed",
        Duration::from_secs(30),
        Duration::from_millis(20),
        async || {
            let left: Vec<_> = objects(config, "dataset.lance/data")
                .difference(before)
                .cloned()
                .collect();
            if left.is_empty() { Ok(()) } else { Err(left) }
        },
    )
    .await
}

/// Another process on the storage of the one that listens on `address`.
async fn another(config: &Path, root: &Path, address: std::net::SocketAddr, name: &str) -> Writer {
    let own = free_address();
    let text = std::fs::read_to_string(config).unwrap();
    let path = config.with_file_name(format!("{name}.toml"));
    std::fs::write(
        &path,
        text.replace_exactly(&address.to_string(), &own.to_string(), 1),
    )
    .unwrap();
    let logs = root.join(name);
    std::fs::create_dir_all(&logs).unwrap();
    Writer::start(&path, &logs, own).await
}

#[tokio::test]
#[ignore = "real writer and reader executables on local storage; scripts/ci"]
async fn identity_write_api_upserts_searches_fetches_deletes_and_refuses_on_storage() {
    let (config, root, writer) = started("").await;
    embed(&root, &["blue shirt", "red hat", "green coat"]);
    let namespace = "dense-fixture";
    let create = json!({
        "settings": {"attributes": {"price": "float", "stock": "int"}},
        "upserts": [
            {"id": "a1", "text": "blue shirt", "price": 12.5, "stock": 3, "readers": ["grp:allow"]},
            {"id": "a2", "text": "red hat", "price": 4.0, "readers": ["usr:nobody"]},
            {"id": "a3", "text": "green coat"},
        ],
    });

    // Authentication and the shape of a request come before anything is written.
    let unkeyed = writer
        .documents(namespace)
        .json(&create)
        .send()
        .await
        .unwrap();
    assert_eq!(unkeyed.status(), 401);
    assert_eq!(writer.post(READ_KEY, namespace, &create).await.0, 403);
    assert_eq!(
        writer.post(WRITE_KEY, "Not_a_name", &create).await.0,
        404,
        "a name that is no namespace name"
    );
    let gzip = writer
        .documents(namespace)
        .bearer_auth(secret(WRITE_KEY))
        .header("Content-Encoding", "gzip")
        .json(&create)
        .send()
        .await
        .unwrap();
    assert_eq!(gzip.status(), 415);
    let duplicate = json!({"upserts": [{"id": "d", "text": "red hat"}], "deletes": ["d"]});
    assert_eq!(
        writer.post(WRITE_KEY, namespace, &duplicate).await,
        (400, json!({"error": "duplicate_id"}))
    );
    // A document that is refused after the settings are read (a NUL in its
    // text) must not leave the namespace created, with the mode it asked for.
    let invalid = json!({
        "settings": {"write_api": {"open": true}},
        "upserts": [{"id": "d", "text": "red\0hat"}],
    });
    assert_eq!(
        writer.post(WRITE_KEY, namespace, &invalid).await,
        (400, json!({"error": "document_invalid"}))
    );
    let loaded = fyrr_core::config::load(&config).unwrap();
    assert!(
        fyrr_reader::storage::optional_head(&loaded.config)
            .await
            .unwrap()
            .is_none(),
        "a refused request creates nothing"
    );

    // The first request creates the namespace with its settings and answers
    // when the head serves the rows.
    assert_eq!(
        writer.post(WRITE_KEY, namespace, &create).await,
        (200, json!({"upserted": 3, "deleted": 0}))
    );
    let head = fyrr_reader::storage::optional_head(&loaded.config)
        .await
        .unwrap()
        .unwrap();
    let (store, path) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let manifest: ContentManifest = fyrr_reader::storage::read_manifest(
        store.as_ref(),
        &path,
        &head.content.as_ref().unwrap().manifest,
    )
    .await
    .unwrap();
    assert_eq!(manifest.settings.namespace.attributes.len(), 2);
    assert!(
        manifest
            .envelope_ids
            .iter()
            .all(|id| !head.rejected_envelope_ids.contains(id))
    );
    let dataset = fyrr_reader::storage::pinned(&loaded.config, &head)
        .await
        .unwrap();
    assert_eq!(
        dataset
            .count_rows(Some("price = 12.5 AND stock = 3".into()))
            .await
            .unwrap(),
        1,
        "values are in their typed columns"
    );

    // A row names its readers; a row that names none is read by nobody.
    assert_eq!(hits(&config, "blue shirt"), ["a1"]);
    assert!(!hits(&config, "red hat").contains(&"a2".to_owned()));
    assert!(!hits(&config, "green coat").contains(&"a3".to_owned()));
    let fetched =
        body(Mcp::open(&config).call("fetch", json!({"source_id":"_api","root_id":"a1"})));
    assert!(fetched.to_string().contains("blue shirt"));

    // The namespace's settings are fixed; a row that names an attribute that
    // is not declared and has no value to infer a type from (`null`) is refused.
    assert_eq!(
        writer
            .post(
                WRITE_KEY,
                namespace,
                &json!({"settings": {"dense_rq_bits": 3}})
            )
            .await,
        (409, json!({"error": "namespace_settings_fixed"}))
    );
    for (row, code) in [
        (
            json!({"id": "x", "text": "red hat", "colour": null}),
            "attribute_undeclared",
        ),
        (
            json!({"id": "x", "text": "red hat", "price": "cheap"}),
            "attribute_type_mismatch",
        ),
        (json!({"id": "x"}), "text_missing"),
        (json!({"text": "red hat"}), "id_missing"),
    ] {
        assert_eq!(
            writer
                .post(WRITE_KEY, namespace, &json!({"upserts": [row]}))
                .await,
            (400, json!({"error": code}))
        );
    }
    let oversized = json!({"upserts": [{"id": "x", "text": "a".repeat(16385)}]});
    assert_eq!(writer.post(WRITE_KEY, namespace, &oversized).await.0, 413);
    let rows: Vec<_> = (0..50_001).map(|n| format!("d{n}")).collect();
    assert_eq!(
        writer
            .post(WRITE_KEY, namespace, &json!({"deletes": rows}))
            .await,
        (413, json!({"error": "too_many_rows"}))
    );
    // Refused by its length alone: no byte of the body is sent.
    {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt};
        let host = writer.base.strip_prefix("http://").unwrap();
        let mut stream = tokio::net::TcpStream::connect(host).await.unwrap();
        stream
            .write_all(
                format!(
                    "POST /v1/namespaces/{namespace}/documents HTTP/1.1\r\nHost: {host}\r\n\
                     Authorization: Bearer {}\r\nContent-Type: application/json\r\n\
                     Content-Length: {}\r\nConnection: close\r\n\r\n",
                    secret(WRITE_KEY),
                    (256 << 20) + 1
                )
                .as_bytes(),
            )
            .await
            .unwrap();
        let mut status = String::new();
        tokio::time::timeout(
            Duration::from_secs(15),
            tokio::io::BufReader::new(stream).read_line(&mut status),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(status.starts_with("HTTP/1.1 413 "), "{status}");
    }

    // An upsert replaces readers and text; a delete removes the document.
    assert_eq!(
        writer
            .post(
                WRITE_KEY,
                namespace,
                &json!({"upserts": [{"id": "a2", "text": "red hat", "readers": ["grp:allow"]}], "deletes": ["a1"]})
            )
            .await,
        (200, json!({"upserted": 1, "deleted": 1}))
    );
    assert_eq!(hits(&config, "red hat"), ["a2"]);
    assert!(!hits(&config, "blue shirt").contains(&"a1".to_owned()));
    // A deleted document written again is readable as its request says, at once.
    assert_eq!(
        writer
            .post(
                WRITE_KEY,
                namespace,
                &json!({"upserts": [{"id": "a1", "text": "blue shirt", "readers": ["grp:allow"]}]})
            )
            .await,
        (200, json!({"upserted": 1, "deleted": 0}))
    );
    assert!(hits(&config, "blue shirt").contains(&"a1".to_owned()));
    let events = std::fs::read_to_string(root.join("service.stderr")).unwrap();
    assert!(!events.contains("blue shirt"), "no text in the log");
}

/// A patch writes the attributes it names and leaves the document as stored:
/// the text, the vector (nothing is embedded) and the readers. It shares its
/// request with upserts and deletes, and never creates a document.
#[tokio::test]
#[ignore = "real writer and reader executables on local storage; scripts/ci"]
async fn identity_write_api_patches_a_document_and_keeps_what_it_does_not_name_on_storage() {
    use arrow_array::Array;
    let (config, root, writer) = started("").await;
    embed(&root, &["blue shirt", "red hat", "green coat"]);
    let post = async |body: Value| writer.post(WRITE_KEY, "dense-fixture", &body).await;
    assert_eq!(
        post(json!({
            "settings": {"attributes": {"price": "float", "stock": "int", "count": "uint",
                "uid": "uuid", "blob": "bytes", "tags": {"array": "string"}}},
            "upserts": [
                {"id": "a1", "text": "blue shirt", "price": 12.5, "stock": 3, "readers": ["grp:allow"]},
                {"id": "a2", "text": "red hat", "price": 4.0, "readers": ["usr:nobody"]},
            ],
        }))
        .await,
        (200, json!({"upserted": 2, "deleted": 0}))
    );
    let vector_before = stored(&config, "root_id = 'a1'").await["vector"].to_data();
    let calls = root.embedding.calls();

    // A named attribute changes; the other attribute, the text, the vector (a
    // null one is as if not named) and the readers stay. A patch of a document that is not there is skipped.
    assert_eq!(
        post(json!({"patches": [{"id": "a1", "price": 9.0, "vector": null}, {"id": "zz", "price": 1.0}]}))
            .await,
        (
            200,
            json!({"upserted": 0, "deleted": 0, "patched": 1, "skipped": 1})
        )
    );
    assert_eq!(root.embedding.calls(), calls, "a patch embeds nothing");
    let one = stored(&config, "root_id = 'a1'").await;
    assert_eq!(one.num_rows(), 1);
    assert_eq!(one["vector"].to_data(), vector_before);
    assert_eq!(
        stored(
            &config,
            "root_id = 'a1' AND price = 9.0 AND stock = 3 AND searchable_text = 'blue shirt'"
        )
        .await
        .num_rows(),
        1
    );
    assert_eq!(stored(&config, "root_id = 'zz'").await.num_rows(), 0);
    assert_eq!(hits(&config, "blue shirt"), ["a1"], "the readers stayed");

    // The attributes of every type are written, with the value of its column's type.
    assert_eq!(
        post(
            json!({"patches": [{"id": "a1", "count": 7, "blob": "aGk=", "tags": ["x", "y"],
            "uid": "123e4567-e89b-12d3-a456-426614174000"}]})
        )
        .await
        .0,
        200
    );
    assert_eq!(
        stored(
            &config,
            "root_id = 'a1' AND count = 7 AND price = 9.0 AND blob IS NOT NULL \
             AND uid IS NOT NULL AND array_length(tags) = 2"
        )
        .await
        .num_rows(),
        1
    );

    // `null` clears an attribute; readers named by a patch replace the stored ones.
    assert_eq!(
        post(json!({"patches": [{"id": "a1", "stock": null, "readers": ["usr:nobody"]}]})).await,
        (
            200,
            json!({"upserted": 0, "deleted": 0, "patched": 1, "skipped": 0})
        )
    );
    assert_eq!(
        stored(&config, "root_id = 'a1' AND price = 9.0 AND stock IS NULL")
            .await
            .num_rows(),
        1
    );
    assert!(!hits(&config, "blue shirt").contains(&"a1".to_owned()));

    // One request holds upserts, patches and deletes, all or none.
    assert_eq!(
        post(json!({
            "upserts": [{"id": "a3", "text": "green coat", "readers": ["grp:allow"]}],
            "patches": [{"id": "a1", "price": 1.0}, {"id": "a2", "price": 5.5}],
            "deletes": ["a2"],
        }))
        .await,
        (400, json!({"error": "duplicate_id"}))
    );
    assert_eq!(
        post(json!({
            "upserts": [{"id": "a3", "text": "green coat", "readers": ["grp:allow"]}],
            "patches": [{"id": "a1", "price": 1.0}],
            "deletes": ["a2"],
        }))
        .await,
        (
            200,
            json!({"upserted": 1, "deleted": 1, "patched": 1, "skipped": 0})
        )
    );
    assert_eq!(
        stored(&config, "root_id = 'a1' AND price = 1.0")
            .await
            .num_rows(),
        1
    );
    assert_eq!(stored(&config, "root_id = 'a3'").await.num_rows(), 1);
    assert_eq!(stored(&config, "root_id = 'a2'").await.num_rows(), 0);
    assert_eq!(
        post(json!({"upserts": [{"id": "x"}], "patches": [{"id": "a1", "price": 7.0}]})).await,
        (400, json!({"error": "text_missing"})),
        "a refused request patches nothing"
    );
    assert_eq!(
        stored(&config, "root_id = 'a1' AND price = 1.0")
            .await
            .num_rows(),
        1
    );

    // A deleted document is not created again by a patch.
    assert_eq!(
        post(json!({"patches": [{"id": "a2", "price": 2.0}]})).await,
        (
            200,
            json!({"upserted": 0, "deleted": 0, "patched": 0, "skipped": 1})
        )
    );
    assert_eq!(stored(&config, "root_id = 'a2'").await.num_rows(), 0);

    // Patches of a namespace that holds no document are answered at once, all
    // skipped, and leave nothing waiting for the committer.
    let empty = tokio::time::timeout(
        Duration::from_secs(60),
        writer.post(
            WRITE_KEY,
            "shop-empty",
            &json!({"settings": {"attributes": {"price": "float"}}, "patches": [{"id": "x", "price": 1.0}]}),
        ),
    )
    .await
    .expect("answered without waiting for a publication");
    assert_eq!(
        empty,
        (
            200,
            json!({"upserted": 0, "deleted": 0, "patched": 0, "skipped": 1})
        )
    );

    // The vector is never patched, nor the text that a provider embeds.
    for (patch, code) in [
        (
            json!({"id": "a1", "vector": vector(5, 1024)}),
            "vector_not_patchable",
        ),
        (json!({"id": "a1", "text": "red hat"}), "text_not_patchable"),
        (json!({"id": "a1", "colour": null}), "attribute_undeclared"),
        (
            json!({"id": "a1", "price": "cheap"}),
            "attribute_type_mismatch",
        ),
        (json!({"id": "a1", "readers": "grp:x"}), "readers_invalid"),
        (json!({"id": "a1", "readers": ["bob"]}), "document_invalid"),
        (
            json!({"id": "a1", "text": "red\0hat", "vector": vector(5, 1024)}),
            "document_invalid",
        ),
        (json!({"price": 1.0}), "id_missing"),
    ] {
        assert_eq!(
            post(json!({"patches": [patch]})).await,
            (400, json!({"error": code}))
        );
    }
}

/// An open namespace enforces no `readers`, so a write that names them is refused
/// whole, also one that would create the namespace, and writes nothing. Its
/// `open` never changes.
#[tokio::test]
#[ignore = "real writer and reader executables on local storage; scripts/ci"]
async fn identity_write_api_refuses_readers_in_an_open_namespace_on_storage() {
    // The namespace says that it is open, not the process.
    let (config, root, writer) = started("").await;
    embed(&root, &["blue shirt"]);
    let post = async |body: Value| writer.post(ADMIN_KEY, "dense-fixture", &body).await;
    let refused = |code: &str| (400, json!({ "error": code }));
    let settings = json!({"write_api": {"open": true}, "attributes": {"team": "string"}});
    let plain = json!({"id": "a1", "text": "blue shirt", "vector": vector(1, 1024), "team": "t1"});
    let mut named = plain.clone();
    named["id"] = json!("a2");
    named["readers"] = json!(["usr:ann"]);
    assert_eq!(
        post(json!({"settings": settings, "upserts": [plain, named]})).await,
        refused("readers_not_enforced")
    );
    let loaded = fyrr_core::config::load(&config).unwrap().config;
    let head = async || fyrr_reader::storage::optional_head(&loaded).await.unwrap();
    assert!(head().await.is_none(), "nothing is created");
    assert_eq!(
        post(json!({"settings": settings, "upserts": [plain]})).await,
        (200, json!({"upserted": 1, "deleted": 0}))
    );

    // The schema is in the policy. The first maintenance publishes once more,
    // with the same policy and table version.
    let held = async || {
        let head = head().await.unwrap();
        let table = head.content.unwrap().lance_version;
        (head.policy, table, objects(&config, "dataset.lance/data"))
    };
    let before = held().await;
    for (readers, code) in [
        (json!(["usr:ann"]), "readers_not_enforced"),
        // A token is not looked at: none is enforced.
        (json!(["ann"]), "readers_not_enforced"),
        // No reader at all is a permission, too.
        (json!([]), "readers_not_enforced"),
        // What is no list is the fault that it is in a closed namespace.
        (json!(null), "readers_invalid"),
        (json!("usr:ann"), "readers_invalid"),
    ] {
        let mut row = named.clone();
        row["readers"] = readers.clone();
        // It adds an attribute, which must not stay behind.
        row["colour"] = json!("blue");
        for body in [
            json!({"upserts": [{"id": "a3", "text": "blue shirt", "vector": vector(1, 1024)}, row]}),
            json!({"patches": [{"id": "a1", "colour": "blue", "readers": readers}]}),
            json!({"patch_where": {"filter": {"field": "team", "op": "eq", "value": "t1"},
                "set": {"team": "t2", "readers": readers}}}),
        ] {
            assert_eq!(post(body.clone()).await, refused(code), "{body}");
        }
    }
    assert_eq!(held().await, before, "nothing is written");
    assert_eq!(hits(&config, "blue shirt"), ["a1"]);
    assert_eq!(
        post(json!({"settings": {"write_api": {"open": false}}})).await,
        (409, json!({"error": "namespace_settings_fixed"}))
    );
    // The same process still takes `readers` in a namespace that is not open.
    named.as_object_mut().unwrap().remove("team");
    for (readers, answer) in [
        (json!(null), refused("readers_invalid")),
        (json!([]), (200, json!({"upserted": 1, "deleted": 0}))),
        (
            json!(["usr:ann"]),
            (200, json!({"upserted": 1, "deleted": 0})),
        ),
    ] {
        named["readers"] = readers;
        assert_eq!(
            writer
                .post(ADMIN_KEY, "shop-closed", &json!({"upserts": [named]}))
                .await,
            answer
        );
    }
}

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
        (200, json!({"upserted": 2, "deleted": 0}))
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
        (200, json!({"upserted": 0, "deleted": 0}))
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
            "patch_where": {"filter": team("t2"), "set": {"price": 7.0}},
            "patches": [{"id": "a1", "price": 5.0}, {"id": "b1", "price": 8.0}],
        }))
        .await,
        (
            200,
            json!({"upserted": 0, "deleted": 0, "patched": 1, "skipped": 1})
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
            json!({"upserted": 0, "deleted": 0, "patched": 0, "skipped": 2})
        ),
        "what a filter wrote is not counted"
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
    // whatever the filter matches, and nothing changes.
    for body in [
        json!({"delete_where": team("t2")}),
        json!({"patch_where": {"filter": team("t2"), "set": {"price": 1.0}}}),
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
    assert_eq!(post(json!({"delete_where": team("none")})).await.0, 200);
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
    assert_eq!(stored(&config, "root_id = 'b1'").await.num_rows(), 1);

    // A namespace that holds nothing answers at once.
    let empty = tokio::time::timeout(
        Duration::from_secs(60),
        writer.post(
            ADMIN_KEY,
            "shop-empty",
            &json!({"settings": {"attributes": {"team": "string"}}, "delete_where": team("t1")}),
        ),
    )
    .await
    .expect("answered without waiting for a publication");
    assert_eq!(empty, (200, json!({"upserted": 0, "deleted": 0})));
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
                &json!({"patch_where": {"filter": both, "set": {"team": "moved"}}})
            )
            .await,
        (409, json!({"error": "rejected"}))
    );
    assert_eq!(
        stored(&config, "team IN ('big', 'extra')").await.num_rows(),
        MAX + 1,
        "nothing changed"
    );
    let big = json!({"field": "team", "op": "eq", "value": "big"});
    assert_eq!(
        writer
            .post(ADMIN_KEY, namespace, &json!({"delete_where": big}))
            .await,
        (200, json!({"upserted": 0, "deleted": 0}))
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
    let (config, root, writer) = started("").await;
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
    assert_eq!(
        post(json!({
            "upserts": [{"id": "a3", "text": "green coat", "version": 1}],
            "patches": [{"id": "zz", "version": 9}],
            "deletes": ["yy"],
            "conditions": {
                "a3": {"field": "version", "op": "lt", "value": {"row": "version"}},
                "zz": {"field": "version", "op": "eq", "value": 1},
                "yy": {"field": "version", "op": "eq", "value": 1},
            },
        }))
        .await,
        (
            200,
            json!({"upserted": 1, "deleted": 0, "patched": 0, "skipped": 2})
        )
    );
    assert_eq!(stored(&config, "root_id = 'a3'").await.num_rows(), 1);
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

    // Conditional deletes alone on a namespace that holds nothing are answered
    // at once, skipped.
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
}

/// Requests that wait unpublished, all prepared against the same stored
/// document, cannot all apply a change that only one of them may: the committer
/// tests each condition against what the requests before it left. They share a
/// publication.
#[tokio::test]
#[ignore = "real writer and reader executables on local storage; scripts/ci"]
async fn identity_write_api_lets_one_of_many_unpublished_requests_win_its_condition_on_storage() {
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

/// A frozen namespace refuses writes and stays readable. A request that was
/// accepted before the switch and not published is refused as one that comes
/// after it, and nothing of it is written.
#[tokio::test]
#[ignore = "real writer and reader executables on local storage; scripts/ci"]
async fn identity_write_api_freezes_a_namespace_and_refuses_what_it_had_not_published_on_storage() {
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
        let (store, namespace_root) =
            fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
        let head = fyrr_reader::storage::optional_head(&loaded.config)
            .await
            .unwrap()
            .unwrap();
        fyrr_reader::storage::artifact::<fyrr_core::publication::PolicyArtifact>(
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
        fyrr_reader::storage::optional_head(&loaded.config)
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

/// A serving head or a policy that is damaged is the fault of what is stored, not of
/// the request: every write route answers it as storage that cannot be read.
#[tokio::test]
#[ignore = "real writer on local storage; scripts/ci"]
async fn identity_write_api_answers_a_damaged_head_as_a_server_error_on_storage() {
    let (config, _root, writer) = started("open = true").await;
    let rows = json!({"upserts": [{"id": "a", "text": "a", "vector": vector(0, 1024)}]});
    let name = "dense-fixture";
    assert_eq!(writer.post(WRITE_KEY, name, &rows).await.0, 200);
    // A head put back holds no lease.
    held_lease(&config).await.release().await.unwrap();
    let head = storage(&config).join("head.json");
    let served: Value = serde_json::from_slice(&std::fs::read(&head).unwrap()).unwrap();
    let policy = storage(&config).join(served["policy"]["object"].as_str().unwrap());
    let unavailable = (503, json!({"error": "unavailable"}));
    let schema = json!({"settings": {"attributes": {"owner": "string"}}});
    for damaged in [&head, &policy] {
        let stored = std::fs::read(damaged).unwrap();
        std::fs::write(damaged, "{}").unwrap();
        let mut answers = vec![
            writer.post(WRITE_KEY, name, &rows).await,
            writer.post(WRITE_KEY, name, &schema).await,
            writer.frozen(ADMIN_KEY, name, true).await,
        ];
        if damaged == &head {
            // A deletion does not need the policy.
            answers.push(writer.deleted(ADMIN_KEY, name).await);
        }
        for answer in answers {
            assert_eq!(answer, unavailable, "{}", damaged.display());
        }
        std::fs::write(damaged, stored).unwrap();
    }
    // What a newer release wrote is not this writer's to write.
    let newer = json!({"error": "newer_release_required"});
    let pointer = |name: &str| storage(&config).join(served[name]["object"].as_str().unwrap());
    let identity = pointer("identity");
    let manifest = storage(&config).join(served["content"]["manifest"].as_str().unwrap());
    for document in [&head, &policy, &identity, &manifest] {
        let stored = std::fs::read(document).unwrap();
        let mut written: Value = serde_json::from_slice(&stored).unwrap();
        let version = written["schema_version"].as_str().unwrap();
        written["schema_version"] = version.replace('.', ".9").into();
        let bytes = serde_json::to_vec_pretty(&written).unwrap();
        std::fs::write(document, &bytes).unwrap();
        let mut answers = Vec::new();
        let mut pointed = served.clone();
        for (field, named) in [("policy", &policy), ("identity", &identity)] {
            if document == named {
                pointed[field]["digest"] = fyrr_core::limits::digest(&bytes).into();
            }
        }
        if document == &head {
            answers.push(writer.deleted(ADMIN_KEY, name).await);
        } else {
            std::fs::write(&head, serde_json::to_vec_pretty(&pointed).unwrap()).unwrap();
        }
        // Not kept waiting until it gives up.
        let posted = writer.post(WRITE_KEY, name, &rows);
        let posted = tokio::time::timeout(std::time::Duration::from_secs(30), posted).await;
        answers.push(posted.expect("the write is answered"));
        if document == &head || document == &policy {
            answers.push(writer.post(WRITE_KEY, name, &schema).await);
            answers.push(writer.frozen(ADMIN_KEY, name, true).await);
        }
        for answer in answers {
            assert_eq!(answer, (503, newer.clone()), "{}", document.display());
        }
        assert_eq!(std::fs::read(document).unwrap(), bytes);
        std::fs::write(document, stored).unwrap();
    }
    std::fs::write(&head, serde_json::to_vec_pretty(&served).unwrap()).unwrap();
    // What the request holds stays its fault.
    let unknown = json!({"settings": {"attributs": {}}});
    assert_eq!(
        writer.post(WRITE_KEY, name, &unknown).await,
        (400, json!({"error": "settings_invalid"}))
    );
    assert_eq!(writer.post(WRITE_KEY, name, &rows).await.0, 200);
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

/// A patch that changes the text brings the vector of the new text, and a
/// process without an embedding provider cannot embed it for the patch.
#[tokio::test]
#[ignore = "real writer and reader executables on local storage; scripts/ci"]
async fn identity_write_api_patches_the_text_with_its_vector_on_storage() {
    use arrow_array::Array;
    let (config, root) = setup_sized(Backend::Local, 0);
    let text = std::fs::read_to_string(&config).unwrap();
    let (from, to) = (
        text.find("[embedding]").unwrap(),
        text.find("[identity]").unwrap(),
    );
    std::fs::write(&config, format!("{}{}", &text[..from], &text[to..])).unwrap();
    let address = free_address();
    configure(&config, &address, "open = true");
    let writer = Writer::start(&config, &root, address).await;
    let fingerprint = fyrr_core::envelope::EmbeddingSettings {
        api_style: fyrr_core::envelope::EmbeddingApiStyle::OpenaiCompatible,
        roles: Default::default(),
        send_dimensions: false,
    }
    .fingerprint("BAAI/bge-m3", 16);
    assert_eq!(
        writer
            .post(
                WRITE_KEY,
                "dense-fixture",
                &json!({
                    "settings": {"embedding": {"dimensions": 16, "fingerprint": fingerprint}},
                    "upserts": [{"id": "a", "text": "alpha", "vector": vector(0, 16)}],
                })
            )
            .await,
        (200, json!({"upserted": 1, "deleted": 0}))
    );
    let vector_before = stored(&config, "root_id = 'a'").await["vector"].to_data();
    // A text without its vector would keep the embedding of the old text.
    assert_eq!(
        writer
            .post(
                WRITE_KEY,
                "dense-fixture",
                &json!({"patches": [{"id": "a", "text": "alpha two"}]})
            )
            .await,
        (400, json!({"error": "embedding_not_configured"}))
    );
    assert_eq!(
        stored(&config, "root_id = 'a' AND searchable_text = 'alpha'")
            .await
            .num_rows(),
        1
    );
    assert_eq!(
        writer
            .post(
                WRITE_KEY,
                "dense-fixture",
                &json!({"patches": [{"id": "a", "text": "alpha two", "vector": vector(1, 16)}]})
            )
            .await,
        (
            200,
            json!({"upserted": 0, "deleted": 0, "patched": 1, "skipped": 0})
        )
    );
    let one = stored(&config, "root_id = 'a' AND searchable_text = 'alpha two'").await;
    assert_eq!(one.num_rows(), 1);
    assert_ne!(
        one["vector"].to_data(),
        vector_before,
        "the vector went with the text"
    );
}

/// One process writes to many namespaces at once: each is created by its
/// first write, holds only its own documents, and is written only by a key that
/// may write it.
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
    let writer = Writer::start(&config, &root, address).await;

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
        let head =
            fyrr_reader::storage::optional_head(&fyrr_core::config::load(&own).unwrap().config)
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
}

#[tokio::test]
#[ignore = "real writer and reader executables on local storage; scripts/ci"]
async fn identity_write_api_stores_the_vectors_a_caller_supplies_on_storage() {
    let (config, root, writer) = started("open = true").await;
    let namespace = "dense-fixture";
    let rows = json!({"upserts": [
        {"id": "a", "text": "alpha", "vector": vector(0, 1024)},
        {"id": "b", "text": "bravo", "vector": vector(1, 1024)},
        {"id": "c", "text": "charlie", "vector": vector(2, 1024)},
    ]});
    // A row that carries its vector makes no embedding call, though a provider is configured.
    assert_eq!(
        writer.post(WRITE_KEY, namespace, &rows).await,
        (200, json!({"upserted": 3, "deleted": 0}))
    );
    assert_eq!(root.embedding.calls(), 0);

    // The stored vector is the caller's: a query that embeds to it finds its row first.
    root.embedding.insert_both("vector query", vector(1, 1024));
    assert_eq!(hits(&config, "vector query")[0], "b");

    // A vector of another dimension, a number that is not a finite float32, a
    // zero vector and a value that is no list are refused with a named error.
    let mut short = vector(3, 1024);
    short.pop();
    for bad in [
        json!(short),
        json!(vec![0.0; 1024]),
        json!(["x"]),
        json!("x"),
        json!(
            std::iter::once(1e39)
                .chain(std::iter::repeat_n(1.0, 1023))
                .collect::<Vec<_>>()
        ),
    ] {
        assert_eq!(
            writer
                .post(
                    WRITE_KEY,
                    namespace,
                    &json!({"upserts": [{"id": "x", "text": "alpha", "vector": bad}]})
                )
                .await,
            (400, json!({"error": "vector_invalid"}))
        );
    }
}

#[tokio::test]
#[ignore = "real writer and reader executables on local storage; scripts/ci"]
async fn identity_write_api_without_embedding_settings_takes_only_vectors_on_storage() {
    let (config, root) = setup_sized(Backend::Local, 0);
    let text = std::fs::read_to_string(&config).unwrap();
    let (from, to) = (
        text.find("[embedding]").unwrap(),
        text.find("[identity]").unwrap(),
    );
    std::fs::write(&config, format!("{}{}", &text[..from], &text[to..])).unwrap();
    let address = free_address();
    configure(&config, &address, "open = true");
    let writer = Writer::start(&config, &root, address).await;
    let namespace = "dense-fixture";

    // The creating request declares the dimension of the namespace's vectors. A
    // fingerprint it sends must be that of what it declares.
    let row = json!({"id": "a", "text": "alpha", "vector": vector(0, 16)});
    let wrong = format!("sha256:{}", "0".repeat(64));
    assert_eq!(
        writer
            .post(
                WRITE_KEY,
                namespace,
                &json!({"settings": {"embedding": {"dimensions": 16, "fingerprint": wrong}}, "upserts": [row]})
            )
            .await,
        (400, json!({"error": "settings_invalid"}))
    );
    // A dimension the dense index cannot be built over is refused before the
    // namespace exists; the 16-dimension creation below is accepted.
    assert_eq!(
        writer
            .post(
                WRITE_KEY,
                namespace,
                &json!({"settings": {"embedding": {"dimensions": 4}}, "upserts": [{"id": "a", "text": "alpha", "vector": vector(0, 4)}]})
            )
            .await,
        (400, json!({"error": "settings_invalid"}))
    );
    let fingerprint = fyrr_core::envelope::EmbeddingSettings {
        api_style: fyrr_core::envelope::EmbeddingApiStyle::OpenaiCompatible,
        roles: Default::default(),
        send_dimensions: false,
    }
    .fingerprint("BAAI/bge-m3", 16);
    let create = json!({
        "settings": {"embedding": {"dimensions": 16, "fingerprint": fingerprint}},
        "upserts": [
            {"id": "a", "text": "alpha", "vector": vector(0, 16)},
            {"id": "b", "text": "bravo", "vector": vector(1, 16)},
        ],
    });
    assert_eq!(
        writer.post(WRITE_KEY, namespace, &create).await,
        (200, json!({"upserted": 2, "deleted": 0}))
    );
    let fetched = body(Mcp::open(&config).call("fetch", json!({"source_id":"_api","root_id":"b"})));
    assert!(fetched.to_string().contains("bravo"));
    // The settings are fixed, a fingerprint that differs from the namespace's included.
    assert_eq!(
        writer
            .post(
                WRITE_KEY,
                namespace,
                &json!({"settings": {"embedding": {"fingerprint": wrong}}, "upserts": [row]})
            )
            .await,
        (409, json!({"error": "namespace_settings_fixed"}))
    );

    // Nothing embeds the text of a row without a vector, and the dimension is the namespace's.
    for (row, code) in [
        (
            json!({"id": "x", "text": "alpha"}),
            "embedding_not_configured",
        ),
        (
            json!({"id": "x", "text": "alpha", "vector": null}),
            "embedding_not_configured",
        ),
        (
            json!({"id": "x", "text": "alpha", "vector": vector(2, 1024)}),
            "vector_invalid",
        ),
    ] {
        assert_eq!(
            writer
                .post(WRITE_KEY, namespace, &json!({"upserts": [row]}))
                .await,
            (400, json!({"error": code}))
        );
    }
}

/// A first publication of more rows than one index partition holds, all with the
/// same vector, publishes: index training does not fail on identical vectors.
#[tokio::test]
#[ignore = "real writer executable on local storage; scripts/ci"]
async fn identity_write_api_ends_a_first_publication_of_identical_vectors_on_storage() {
    let (_config, root, writer) = started("open = true").await;
    let rows: Vec<Value> = (0..600)
        .map(
            |n| json!({"id": format!("r{n}"), "text": format!("row {n}"), "vector": vec![0.5; 16]}),
        )
        .collect();
    let answer = tokio::time::timeout(
        Duration::from_secs(180),
        writer.post(
            WRITE_KEY,
            "dense-fixture",
            &json!({"settings": {"embedding": {"dimensions": 16}}, "upserts": rows}),
        ),
    )
    .await;
    let stderr = std::fs::read_to_string(root.join("service.stderr")).unwrap();
    assert!(
        answer.is_ok(),
        "the publication did not end in 180s; writer stderr: {stderr}"
    );
    assert_eq!(
        answer.unwrap(),
        (200, json!({"upserted": 600, "deleted": 0}))
    );
}

#[tokio::test]
#[ignore = "real writer executable on local storage; scripts/ci"]
async fn identity_write_api_refuses_whole_and_keeps_connector_namespaces_apart_on_storage() {
    let (config, root) = setup_sized(Backend::Local, 0);
    // A namespace fed by connectors takes no API write, whichever process asks.
    success(&config, &["writer", "namespace", "create"]);
    let combined = std::fs::read_to_string(&config).unwrap()
        + "\n[namespace.write_api]\n[[identity.api_keys]]\nname='k'\nkey={env='FYRR_TEST_WRITE_KEY'}\nroles=['write']\n";
    let both = root.join("both.toml");
    std::fs::write(&both, combined).unwrap();
    let check = run(&both, &["config", "check", "--no-env"]);
    assert!(!check.status.success(), "{}", report(&check));
    assert!(report(&check).contains("namespace.write_api"));

    let address = free_address();
    configure(&config, &address, "");
    let writer = Writer::start(&config, &root, address).await;
    embed(&root, &["blue shirt"]);
    assert_eq!(
        writer
            .post(
                WRITE_KEY,
                "dense-fixture",
                &json!({"upserts": [{"id": "a", "text": "blue shirt"}]})
            )
            .await,
        (409, json!({"error": "namespace_not_writable"}))
    );
}

#[tokio::test]
#[ignore = "real writer and reader executables on local storage; scripts/ci"]
async fn identity_write_api_open_namespace_is_read_by_every_subject_on_storage() {
    let (config, root, writer) = started("open = true").await;
    embed(&root, &["blue shirt", "red hat"]);
    assert_eq!(
        writer
            .post(
                WRITE_KEY,
                "dense-fixture",
                &json!({"upserts": [{"id": "a", "text": "blue shirt"}, {"id": "b", "text": "red hat"}]})
            )
            .await,
        (200, json!({"upserted": 2, "deleted": 0}))
    );
    let mut found = hits(&config, "blue shirt");
    found.sort();
    assert_eq!(found, ["a", "b"]);
}

/// The peak resident memory of a process, in bytes.
fn peak_memory(pid: u32) -> u64 {
    std::fs::read_to_string(format!("/proc/{pid}/status"))
        .unwrap()
        .lines()
        .find_map(|line| line.strip_prefix("VmHWM:"))
        .and_then(|rest| rest.trim().strip_suffix("kB"))
        .map(|kb| kb.trim().parse::<u64>().unwrap() * 1024)
        .expect("VmHWM")
}

#[tokio::test]
#[ignore = "real writer executable on local storage, 240 MiB body; scripts/ci"]
#[allow(clippy::print_stderr)]
async fn identity_write_api_largest_body_stays_under_the_worker_memory_limit_on_storage() {
    let (config, root, writer) = started("").await;
    embed(&root, &["same text", "small text"]);
    let loaded = fyrr_core::config::load(&config).unwrap();
    let limit = loaded.config.writer.worker_memory_max_bytes.as_u64();

    // The most rows a request may carry, each short with 100 attributes: a body
    // of 240 MiB, under the limit of a body.
    let rows = fyrr_core::limits::write::MAX_ROWS;
    let attributes: serde_json::Map<String, Value> = (0..100)
        .map(|n| (format!("a{n:03}"), json!("string")))
        .collect();
    let value = "x".repeat(40);
    // The namespace exists, with its schema and its indexes, before the large
    // body: the indexes of a first publication are built apart from the body.
    assert_eq!(
        writer
            .post(
                WRITE_KEY,
                "dense-fixture",
                &json!({"settings": {"attributes": attributes}, "upserts": [{"id": "first", "text": "small text"}]})
            )
            .await
            .0,
        200
    );
    let mut body = String::from("{\"upserts\":[");
    for n in 0..rows {
        if n > 0 {
            body.push(',');
        }
        body.push_str(&format!("{{\"id\":\"r{n}\",\"text\":\"same text\""));
        for a in 0..100 {
            body.push_str(&format!(",\"a{a:03}\":\"{value}\""));
        }
        body.push('}');
    }
    body.push_str("]}");
    assert!(body.len() as u64 <= loaded.config.writer.envelope_max_bytes().as_u64());
    eprintln!("body {} MiB", body.len() >> 20);

    // The peak from the first byte of the body to its rows being in storage:
    // the part of a request that the body's size decides. The publication that
    // follows (indexes of the rows) is the committer's, as for any connector.
    let fixture = config.clone();
    let count = move || objects(&fixture, "dataset.lance/data").len();
    let before = count();
    let pid = writer.child.id();
    let prepared = tokio::spawn(async move {
        while count() <= before {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        peak_memory(pid)
    });
    let client = writer.client.clone();
    let url = format!("{}/v1/namespaces/dense-fixture/documents", writer.base);
    let large = tokio::spawn({
        let (client, url) = (client.clone(), url.clone());
        async move {
            client
                .post(url)
                .bearer_auth(secret(WRITE_KEY))
                .header("Content-Type", "application/json")
                .body(body)
                .send()
                .await
                .unwrap()
        }
    });
    // A request that arrives meanwhile prepares beside it, within the bytes of
    // the largest body, and may share its commit.
    tokio::time::sleep(Duration::from_secs(2)).await;
    let small = writer
        .client
        .post(&url)
        .bearer_auth(secret(WRITE_KEY))
        .json(&json!({"upserts": [{"id": "s1", "text": "small text"}]}))
        .send()
        .await
        .unwrap();
    let large = large.await.unwrap();
    assert_eq!(large.status(), 200, "{}", large.text().await.unwrap());
    assert_eq!(small.status(), 200);
    let received = prepared.await.unwrap();
    let published = peak_memory(writer.child.id());
    eprintln!(
        "peak {} MiB until the rows are stored, {} MiB with its publication, of {} MiB",
        received >> 20,
        published >> 20,
        limit >> 20
    );
    // Kept with the fixture (`FYRR_CI_KEEP_FIXTURES=1`) for the record.
    std::fs::write(
        root.join("peak.txt"),
        format!("{received} bytes until the rows, {published} with their publication\n"),
    )
    .unwrap();
    assert!(received < limit, "peak {received} bytes");
}

/// A vector attribute that most rows leave null keeps the model of its first
/// build: Lance sizes a new model by all the rows of the table, and two writes
/// of 1,100 rows ask for 4 partitions, which 6 vectors cannot train. The
/// built-in vector, which every row has, gets its model of 4 partitions, and
/// `writer maintain` succeeds.
#[tokio::test]
#[ignore = "real writer and reader executables on local storage; scripts/ci"]
async fn identity_write_api_maintains_a_sparse_vector_attribute_on_storage() {
    const ROWS: usize = 1_100;
    let (config, root, writer) = started("").await;
    for first in [0, ROWS] {
        let mut upserts = Vec::new();
        for n in first..first + ROWS {
            let mut row = json!({
                "id": format!("r{n}"),
                "text": format!("row{n}"),
                "vector": vector(n, 1024),
                "readers": ["grp:allow"],
            });
            if n < first + 3 {
                row["small"] = json!(vector(30 + n, 16));
            }
            upserts.push(row);
        }
        let mut body = json!({"upserts": upserts});
        if first == 0 {
            body["settings"] = json!({"vectors": {"small": {"dimensions": 16}}});
        }
        assert_eq!(writer.post(WRITE_KEY, "dense-fixture", &body).await.0, 200);
    }
    let maintained = run_when_free(&config, &["writer", "maintain"]).await;
    let (_, manifest) = super::hosts::publication(&config).await;
    let partitions = |name: &str| -> Vec<_> {
        manifest
            .indexes
            .iter()
            .filter(|index| index.name == name)
            .map(|index| index.partitions)
            .collect()
    };
    assert_eq!(partitions("vector_idx"), [Some(4)], "{maintained}");
    let small = partitions(&fyrr_core::attributes::vector_index_name("small"));
    assert!(
        !small.is_empty() && small.iter().all(|p| *p == Some(1)),
        "{small:?}"
    );
    drop(writer);
    std::fs::remove_dir_all(root).unwrap();
}

/// A vector attribute that no row has a vector for has no index, and a search
/// of it finds nothing; the commit that brings the first vector builds the
/// index, and the rows after it are indexed with the others.
#[tokio::test]
#[ignore = "real writer and reader executables on local storage; scripts/ci"]
async fn identity_write_api_builds_a_vector_index_when_the_first_vector_arrives_on_storage() {
    let (config, _root, writer) = started("open = true").await;
    let settings = json!({"vectors": {"image": {"dimensions": 16}}});
    assert_eq!(
        writer
            .post(
                WRITE_KEY,
                "dense-fixture",
                &json!({"settings": settings, "upserts": [
                    {"id": "a", "text": "alpha", "vector": vector(0, 1024)},
                ]})
            )
            .await,
        (200, json!({"upserted": 1, "deleted": 0}))
    );
    let index_names = async || -> Vec<String> {
        let (_, manifest) = super::hosts::publication(&config).await;
        assert_eq!(manifest.schema_version.major, 6);
        manifest.indexes.iter().map(|i| i.name.clone()).collect()
    };
    assert!(!index_names().await.contains(&"vec_image_idx".to_owned()));
    // A new reader for each question: it serves the publication that is the latest.
    let query = |n: usize| {
        body(Mcp::open(&config).call(
            "search",
            json!({"vector": vector(n, 16), "vector_attribute": "image", "output": "metadata"}),
        ))["hits"]
            .as_array()
            .unwrap()
            .iter()
            .map(|hit| hit["root_id"].as_str().unwrap().to_owned())
            .collect::<Vec<_>>()
    };
    assert!(query(40).is_empty());
    let rows: Vec<Value> = (0..3)
        .map(|n| json!({"id": format!("r{n}"), "text": format!("row{n}"), "vector": vector(n + 1, 1024), "image": vector(40 + n, 16)}))
        .collect();
    assert_eq!(
        writer
            .post(WRITE_KEY, "dense-fixture", &json!({"upserts": rows}))
            .await,
        (200, json!({"upserted": 3, "deleted": 0}))
    );
    assert!(index_names().await.contains(&"vec_image_idx".to_owned()));
    assert_eq!(query(41)[0], "r1");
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

/// Refused writes of the API are answered 409 each time, also after a restore; the
/// writes between them publish, and none leaves an envelope ID, a marker, a chain or
/// a data file.
#[tokio::test]
#[ignore = "real writer on local storage; scripts/ci"]
async fn identity_write_api_refused_writes_block_no_later_write_on_storage() {
    use super::hosts::publication;
    use fyrr_core::limits::write::MAX_FILTER_WRITE_DOCUMENTS as MAX;
    let (config, root, writer) = started("open = true").await;
    let namespace = "dense-fixture";
    let row = |n: usize, team: &str| {
        json!({"id": format!("d{n}"), "text": format!("text {n}"), "team": team,
            "vector": vector(0, 16)})
    };
    let post = async |body: &Value| writer.post(ADMIN_KEY, namespace, body).await;
    let one = (200, json!({"upserted": 1, "deleted": 0}));
    let rejected = (409, json!({"error": "rejected"}));
    let settings = json!({"embedding": {"dimensions": 16}, "attributes": {"team": "string"}});
    let first = json!({"settings": settings, "upserts": [row(0, "keep")]});
    assert_eq!(post(&first).await, one);
    let rows: Vec<_> = (1..=MAX + 1).map(|n| row(n, "big")).collect();
    assert_eq!(post(&json!({"upserts": rows})).await.0, 200);
    let big = json!({"field": "team", "op": "eq", "value": "big"});
    let refused = json!({"delete_where": big});
    let patch = json!({"patch_where": {"filter": big, "set": {"team": "moved"}}});
    let upsert = json!({"delete_where": big, "upserts": [row(0, "lost")]});
    let data = objects(&config, "dataset.lance/data");
    for body in [&refused, &refused, &patch, &upsert] {
        assert_eq!(post(body).await, rejected);
    }
    removed(&config, &data).await;
    let before = publication(&config).await.1;
    assert_eq!(post(&json!({"upserts": [row(0, "kept")]})).await, one);
    assert_eq!(post(&refused).await, rejected);
    let restored = run_when_free(&config, &["writer", "restore", &before.publication_id]).await;
    assert_eq!(restored["from_publication"], before.publication_id);
    assert_eq!(post(&refused).await, rejected);
    for n in 1..=3 {
        assert_eq!(
            post(&json!({"upserts": [row(MAX + 1 + n, "late")]})).await,
            one
        );
    }
    assert_eq!(stored(&config, "team = 'late'").await.num_rows(), 3);
    let manifest = publication(&config).await.1;
    assert!(manifest.chains.is_empty() && manifest.open_rejections.is_empty());
    assert_eq!(manifest.envelope_ids, [""; 0]);
    for prefix in ["envelopes", "rejections", "cursors"] {
        assert!(objects(&config, prefix).is_empty(), "{prefix}");
    }
    drop(writer);
    let status = success(&config, &["writer", "status"]);
    assert_eq!(status["blocked_sources"], json!([]), "{status}");
    assert_eq!(success(&config, &["writer", "verify"])["verified"], true);
    std::fs::remove_dir_all(root).unwrap();
}

/// Writers that come at once share publications, in the order they came, and no
/// write leaves an envelope or a cursor in storage.
#[tokio::test]
#[ignore = "real writer on local storage; scripts/ci"]
async fn identity_write_api_publishes_concurrent_writers_together_on_storage() {
    use super::hosts::publication;
    const WRITERS: usize = 8;
    const REQUESTS: usize = 4;
    let (config, root, writer) = started("open = true").await;
    let one = (200, json!({"upserted": 2, "deleted": 0}));
    // Every request also writes `shared`.
    let request = |id: &str| {
        let row = |id: &str, text: &str| json!({"id": id, "text": text, "owner": text, "vector": vector(0, 1024)});
        json!({"upserts": [row(id, id), row("shared", id)]})
    };
    let first = json!({"settings": {"attributes": {"owner": "string"}},
        "upserts": request("first")["upserts"]});
    assert_eq!(writer.post(WRITE_KEY, "dense-fixture", &first).await, one);

    // All eight wait for the lease: one publication takes them.
    let lease = held_lease(&config).await;
    let before = objects(&config, "dataset.lance/data").len();
    let sequence = publication(&config).await.1.sequence;
    let posts = (0..WRITERS).map(|n| {
        let body = request(&format!("held-{n}"));
        let (config, writer) = (&config, &writer);
        async move {
            // After the request before it.
            staged(config, before, n).await;
            writer.post(WRITE_KEY, "dense-fixture", &body).await
        }
    });
    let (replies, ()) = tokio::join!(futures::future::join_all(posts), async {
        staged(&config, before, WRITERS).await;
        lease.release().await.unwrap();
    });
    assert_eq!(replies, vec![one.clone(); WRITERS]);
    assert_eq!(publication(&config).await.1.sequence, sequence + 1);
    assert_eq!(
        stored(&config, "root_id LIKE 'held-%'").await.num_rows(),
        WRITERS
    );
    let last = format!("root_id = 'shared' AND owner = 'held-{}'", WRITERS - 1);
    assert_eq!(stored(&config, &last).await.num_rows(), 1);

    // Eight clients, each with its next request as soon as the last is answered.
    futures::future::join_all((0..WRITERS).map(|n| {
        let (writer, one, request) = (&writer, &one, &request);
        async move {
            for m in 0..REQUESTS {
                let body = request(&format!("loop-{n}-{m}"));
                assert_eq!(&writer.post(WRITE_KEY, "dense-fixture", &body).await, one);
            }
        }
    }))
    .await;
    let published = publication(&config).await.1.sequence - sequence - 1;
    assert!(
        published < (WRITERS * REQUESTS) as u64,
        "{published} publications for {} requests",
        WRITERS * REQUESTS
    );
    assert_eq!(
        stored(&config, "root_id LIKE 'loop-%'").await.num_rows(),
        WRITERS * REQUESTS
    );
    drop(writer);
    for prefix in ["envelopes", "cursors"] {
        assert!(objects(&config, prefix).is_empty(), "{prefix}");
    }
    assert_eq!(success(&config, &["writer", "verify"])["verified"], true);
    std::fs::remove_dir_all(root).unwrap();
}

/// Writes to distinct ids that one publication takes, with nothing that reads
/// what is stored (no condition, patch or filter write), are one Lance commit:
/// eight of them add as many Lance versions as one write does.
#[tokio::test]
#[ignore = "real writer on local storage; scripts/ci"]
async fn identity_write_api_commits_disjoint_writes_of_a_publication_together_on_storage() {
    use super::hosts::publication;
    const WRITERS: usize = 8;
    // A maintenance step between the writes would be a publication of its own.
    let (config, root, writer) = started("open = true\n[writer.serve]\nmaintenance = false").await;
    let one = (200, json!({"upserted": 1, "deleted": 0}));
    let request =
        |id: &str| json!({"upserts": [{"id": id, "text": id, "vector": vector(0, 1024)}]});
    assert_eq!(
        writer
            .post(WRITE_KEY, "dense-fixture", &request("first"))
            .await,
        one
    );
    let (_, manifest) = publication(&config).await;
    assert_eq!(
        writer
            .post(WRITE_KEY, "dense-fixture", &request("second"))
            .await,
        one
    );
    let (_, after) = publication(&config).await;
    assert_eq!(after.sequence, manifest.sequence + 1);
    let one_write = after.lance_version - manifest.lance_version;

    // All eight wait for the lease: one publication takes them.
    let lease = held_lease(&config).await;
    let before = objects(&config, "dataset.lance/data").len();
    let posts = (0..WRITERS).map(|n| {
        let body = request(&format!("held-{n}"));
        let (config, writer) = (&config, &writer);
        async move {
            staged(config, before, n).await;
            writer.post(WRITE_KEY, "dense-fixture", &body).await
        }
    });
    let (replies, ()) = tokio::join!(futures::future::join_all(posts), async {
        staged(&config, before, WRITERS).await;
        lease.release().await.unwrap();
    });
    assert_eq!(replies, vec![one.clone(); WRITERS]);
    let (_, eight) = publication(&config).await;
    assert_eq!(eight.sequence, after.sequence + 1);
    assert_eq!(eight.lance_version - after.lance_version, one_write);
    assert_eq!(
        stored(&config, "root_id LIKE 'held-%'").await.num_rows(),
        WRITERS
    );
    drop(writer);
    for prefix in ["envelopes", "cursors"] {
        assert!(objects(&config, prefix).is_empty(), "{prefix}");
    }
    assert_eq!(success(&config, &["writer", "verify"])["verified"], true);
    std::fs::remove_dir_all(root).unwrap();
}

/// Waits up to `timeout` until the writer process, sent `TERM`, has exited.
async fn exits(writer: &mut Writer, timeout: Duration) {
    wait_until_async(
        "the writer exits",
        timeout,
        Duration::from_millis(50),
        async || writer.child.try_wait().unwrap().ok_or("running"),
    )
    .await;
}

/// Waits until the provider holds `count` embedding calls.
/// Waits until the provider, which holds its calls, was asked for `text`:
/// another call, such as a check of the model, does not count.
async fn held(root: &FixtureRoot, text: &str) {
    let asked = || {
        root.embedding
            .state
            .requests
            .lock()
            .unwrap()
            .iter()
            .any(|request| {
                request["input"]
                    .as_array()
                    .is_some_and(|inputs| inputs.iter().any(|input| input == text))
            })
    };
    wait_until_async(
        &format!("an embedding of {text} is held"),
        Duration::from_secs(30),
        Duration::from_millis(20),
        async || {
            let held = root.embedding.held();
            (held > 0 && asked()).then_some(()).ok_or(held)
        },
    )
    .await
}

/// A write that brings its vectors is prepared and published while a larger
/// one waits for the provider to embed its texts.
#[tokio::test]
#[ignore = "real writer on local storage; scripts/ci"]
async fn identity_write_api_stages_a_small_write_while_a_large_one_waits_on_its_provider_on_storage()
 {
    let (_config, root, writer) = started("open = true").await;
    embed(&root, &["embedded text"]);
    let one = (200, json!({"upserted": 1, "deleted": 0}));
    let row = |id: &str| json!({"upserts": [{"id": id, "text": id, "vector": vector(0, 1024)}]});
    assert_eq!(
        writer.post(WRITE_KEY, "dense-fixture", &row("first")).await,
        one
    );
    root.embedding.hold();
    let embedded = json!({"upserts": [{"id": "embedded", "text": "embedded text"}]});
    let (large, small) = tokio::join!(writer.post(WRITE_KEY, "dense-fixture", &embedded), async {
        held(&root, "embedded text").await;
        // Well within the provider's timeout of 30 s, which would fail the
        // large write.
        let small = tokio::time::timeout(
            Duration::from_secs(15),
            writer.post(WRITE_KEY, "dense-fixture", &row("small")),
        )
        .await;
        root.embedding.release();
        small.expect("the small write waited for the large one")
    });
    assert_eq!(small, one);
    assert_eq!(large, one);
    std::fs::remove_dir_all(root).unwrap();
}

/// Two requests that add attributes meanwhile both succeed: the second is
/// checked against the schema the first published, as if they came one after
/// the other. While another process holds the lease, the first waits to add
/// its attribute after its rows were checked.
#[tokio::test]
#[ignore = "real writer on local storage; scripts/ci"]
async fn identity_write_api_concurrent_requests_inferring_attributes_both_succeed_on_storage() {
    let (config, root, writer) = started("open = true").await;
    let one = (200, json!({"upserted": 1, "deleted": 0}));
    let row = |id: &str, extra: (&str, Value)| {
        let mut row = json!({"id": id, "text": id, "vector": vector(0, 1024)});
        row[extra.0] = extra.1;
        json!({"upserts": [row]})
    };
    let first = json!({"upserts": [{"id": "first", "text": "first", "vector": vector(0, 1024)}]});
    assert_eq!(writer.post(WRITE_KEY, "dense-fixture", &first).await, one);
    let (x, y) = (row("x", ("x", json!(1))), row("y", ("y", json!("v"))));
    // Both are checked while the lease is held, unless the second waits for
    // the first; the lease is released well within the 5 s they wait for it.
    let lease = held_lease(&config).await;
    let (x, y, ()) = tokio::join!(
        writer.post(WRITE_KEY, "dense-fixture", &x),
        async {
            tokio::time::sleep(Duration::from_millis(500)).await;
            writer.post(WRITE_KEY, "dense-fixture", &y).await
        },
        async {
            tokio::time::sleep(Duration::from_millis(2500)).await;
            lease.release().await.unwrap();
        },
    );
    assert_eq!((x, y), (one.clone(), one));
    assert_eq!(
        stored(&config, "root_id = 'x' AND x = 1").await.num_rows(),
        1
    );
    assert_eq!(
        stored(&config, "root_id = 'y' AND y = 'v'")
            .await
            .num_rows(),
        1
    );
    std::fs::remove_dir_all(root).unwrap();
}

/// A request that arrives while an earlier one on the same documents waits for
/// its embeddings is published after it: its upsert wins and its delete holds,
/// as when they were prepared one after the other.
#[tokio::test]
#[ignore = "real writer on local storage; scripts/ci"]
async fn identity_write_api_a_later_request_on_the_same_documents_is_published_after_an_earlier_one_on_storage()
 {
    let (config, root, writer) = started("open = true").await;
    embed(&root, &["embedded text"]);
    let row =
        |id: &str, tag: &str| json!({"id": id, "text": id, "vector": vector(0, 1024), "tag": tag});
    // A namespace infers attributes once it has a publication.
    let first = json!({"upserts": [{"id": "first", "text": "first", "vector": vector(0, 1024)}]});
    assert_eq!(writer.post(WRITE_KEY, "dense-fixture", &first).await.0, 200);
    let seed = json!({"upserts": [row("same", "seed"), row("gone", "seed")]});
    assert_eq!(writer.post(WRITE_KEY, "dense-fixture", &seed).await.0, 200);
    root.embedding.hold();
    let earlier = json!({"upserts": [
        {"id": "same", "text": "embedded text", "tag": "earlier"},
        {"id": "gone", "text": "embedded text", "tag": "earlier"},
    ]});
    let later = json!({"upserts": [row("same", "later")], "deletes": ["gone"]});
    let (earlier, later) = tokio::join!(writer.post(WRITE_KEY, "dense-fixture", &earlier), async {
        held(&root, "embedded text").await;
        let post = writer.post(WRITE_KEY, "dense-fixture", &later);
        tokio::pin!(post);
        // Long enough for the later one to be published first if it could be.
        let early = tokio::time::timeout(Duration::from_secs(3), post.as_mut()).await;
        root.embedding.release();
        match early {
            Ok(answer) => answer,
            Err(_) => post.await,
        }
    });
    assert_eq!(earlier, (200, json!({"upserted": 2, "deleted": 0})));
    assert_eq!(later, (200, json!({"upserted": 1, "deleted": 1})));
    assert_eq!(stored(&config, "root_id = 'gone'").await.num_rows(), 0);
    assert_eq!(
        stored(&config, "root_id = 'same' AND tag = 'later'")
            .await
            .num_rows(),
        1
    );
    std::fs::remove_dir_all(root).unwrap();
}

/// A request sent while an earlier one that changes the schema is still
/// sending its body reads the namespace after that one: it is checked against
/// the attribute the earlier one adds, as under the one slot.
#[tokio::test]
#[ignore = "real writer on local storage; scripts/ci"]
async fn identity_write_api_a_later_request_is_checked_against_the_schema_an_earlier_one_adds_on_storage()
 {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let (_config, root, writer) = started("open = true").await;
    let first = json!({"upserts": [{"id": "first", "text": "first", "vector": vector(0, 1024)}]});
    assert_eq!(writer.post(WRITE_KEY, "dense-fixture", &first).await.0, 200);
    // The earlier request adds `r` and sends its body slowly.
    let earlier = json!({"settings": {"attributes": {"r": "int"}}}).to_string();
    let host = writer.base.strip_prefix("http://").unwrap().to_owned();
    let mut stream = tokio::net::TcpStream::connect(&host).await.unwrap();
    let head = format!(
        "POST /v1/namespaces/dense-fixture/documents HTTP/1.1\r\nHost: {host}\r\n\
         Authorization: Bearer {}\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n",
        secret(WRITE_KEY),
        earlier.len()
    );
    let (start, rest) = earlier.split_at(10);
    stream.write_all(head.as_bytes()).await.unwrap();
    stream.write_all(start.as_bytes()).await.unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;
    // The later one names `r` in its settings and in its row.
    let later = json!({"settings": {"attributes": {"r": "int"}},
        "upserts": [{"id": "x", "text": "x", "vector": vector(0, 1024), "r": 1}]});
    let (later, ()) = tokio::join!(writer.post(WRITE_KEY, "dense-fixture", &later), async {
        tokio::time::sleep(Duration::from_millis(1500)).await;
        stream.write_all(rest.as_bytes()).await.unwrap();
    });
    let mut answer = String::new();
    stream.read_to_string(&mut answer).await.unwrap();
    assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
    assert_eq!(later, (200, json!({"upserted": 1, "deleted": 0})));
    std::fs::remove_dir_all(root).unwrap();
}

/// A filter write is published after an earlier request that may write what
/// it matches, as it would be after the one slot: the document an earlier,
/// slower upsert writes is deleted by a later `delete_where`.
#[tokio::test]
#[ignore = "real writer on local storage; scripts/ci"]
async fn identity_write_api_a_later_filter_write_is_published_after_an_earlier_upsert_on_storage() {
    let (config, root, writer) = started("open = true").await;
    embed(&root, &["embedded text"]);
    let create = json!({"settings": {"attributes": {"team": "string"}},
        "upserts": [{"id": "d1", "text": "d1", "vector": vector(0, 1024), "team": "t1"}]});
    assert_eq!(
        writer.post(ADMIN_KEY, "dense-fixture", &create).await.0,
        200
    );
    root.embedding.hold();
    let earlier = json!({"upserts": [{"id": "d2", "text": "embedded text", "team": "t1"}]});
    let later = json!({"delete_where": {"field": "team", "op": "eq", "value": "t1"}});
    let (earlier, later) = tokio::join!(writer.post(ADMIN_KEY, "dense-fixture", &earlier), async {
        held(&root, "embedded text").await;
        let post = writer.post(ADMIN_KEY, "dense-fixture", &later);
        tokio::pin!(post);
        // Long enough for the later one to be published first if it could be.
        let early = tokio::time::timeout(Duration::from_secs(3), post.as_mut()).await;
        root.embedding.release();
        match early {
            Ok(answer) => answer,
            Err(_) => post.await,
        }
    });
    assert_eq!(earlier, (200, json!({"upserted": 1, "deleted": 0})));
    assert_eq!(later.0, 200, "{later:?}");
    assert_eq!(stored(&config, "team = 't1'").await.num_rows(), 0);
    std::fs::remove_dir_all(root).unwrap();
}

/// The bodies in preparation together stay within the largest body: one that
/// does not fit beside a body whose rows are still being embedded waits for
/// it, and one that fits does not.
#[tokio::test]
#[ignore = "real writer on local storage; scripts/ci"]
async fn identity_write_api_bodies_in_preparation_stay_within_the_largest_body_on_storage() {
    let (config, root) = setup_sized(Backend::Local, 0);
    let address = free_address();
    configure(&config, &address, "open = true");
    // A body of at most 256 KiB.
    let text = std::fs::read_to_string(&config).unwrap();
    let text = text
        .replace_exactly("threads=2", "threads=2\ndocument_max_bytes='64KiB'", 1)
        .replace_exactly(
            "coalescing_timer='10m'",
            "coalescing_timer='10m'\ngroup_max_bytes='256KiB'",
            1,
        );
    std::fs::write(&config, text).unwrap();
    let writer = Writer::start(&config, &root, address).await;
    embed(&root, &["embedded text"]);
    let row = |id: &str| json!({"id": id, "text": id, "vector": vector(0, 1024)});
    let first = json!({"upserts": [row("first")]});
    assert_eq!(writer.post(WRITE_KEY, "dense-fixture", &first).await.0, 200);
    // Bodies whose length is mostly blanks: their rows are small. A row with
    // its vector takes about 20 KiB.
    let padded = |body: Value, kib: usize| {
        let body = body.to_string();
        format!("{}{}}}", &body[..body.len() - 1], " ".repeat(kib << 10))
    };
    let send = |body: String| {
        writer
            .documents("dense-fixture")
            .bearer_auth(secret(WRITE_KEY))
            .header("Content-Type", "application/json")
            .body(body)
            .send()
    };
    root.embedding.hold();
    let large = padded(
        json!({"upserts": [{"id": "large", "text": "embedded text"}]}),
        200,
    );
    // 201 + 40 units fit in 256, 201 + 120 do not.
    let fits = padded(json!({"upserts": [row("fits")]}), 20);
    let waits = padded(json!({"upserts": [row("waits")]}), 100);
    let (large, (fits, waits)) = tokio::join!(send(large), async {
        held(&root, "embedded text").await;
        let fits = tokio::time::timeout(Duration::from_secs(10), send(fits))
            .await
            .expect("a body that fits was held back")
            .unwrap();
        let post = send(waits);
        tokio::pin!(post);
        let early = tokio::time::timeout(Duration::from_secs(3), post.as_mut()).await;
        if let Ok(answer) = early {
            let answer = answer.unwrap();
            panic!(
                "a body over the bound was not held back: {} {}",
                answer.status(),
                answer.text().await.unwrap()
            );
        }
        root.embedding.release();
        (fits, post.await.unwrap())
    });
    for answer in [large.unwrap(), fits, waits] {
        assert_eq!(answer.status(), 200);
    }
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

/// While another process holds the lease of a namespace, its writes wait with
/// nothing written but the rows that no version names, and the other namespaces
/// are served. A caller that goes away does not withdraw its write. A writer
/// that stops withdraws what it has not begun, and says so.
#[tokio::test]
#[ignore = "real writer on local storage; scripts/ci"]
async fn identity_write_api_waits_for_a_lease_that_another_process_holds_on_storage() {
    let (config, root, mut writer) = started("open = true").await;
    let one = (200, json!({"upserted": 1, "deleted": 0}));
    let row = |id: &str| json!({"upserts": [{"id": id, "text": id, "vector": vector(0, 1024)}]});
    let first = row("first");
    assert_eq!(writer.post(WRITE_KEY, "dense-fixture", &first).await, one);
    let count = async |id: &str| {
        stored(&config, &format!("root_id = '{id}'"))
            .await
            .num_rows()
    };
    let send = |id: &str| {
        writer
            .documents("dense-fixture")
            .bearer_auth(secret(WRITE_KEY))
            .json(&row(id))
            .send()
    };

    let lease = held_lease(&config).await;
    let written = || {
        let of = |prefix| objects(&config, prefix);
        (of("envelopes"), of("cursors"), of("publications"))
    };
    let before = (written(), objects(&config, "dataset.lance/_versions"));
    let data = objects(&config, "dataset.lance/data").len();
    let waiting = tokio::spawn(send("held"));
    staged(&config, data, 1).await;
    let gone = tokio::spawn(send("gone"));
    staged(&config, data, 2).await;
    gone.abort();
    assert_eq!(writer.post(WRITE_KEY, "shop-a", &row("a")).await, one);
    // Longer than a schema change waits for the lease.
    tokio::time::sleep(Duration::from_secs(6)).await;
    assert!(!waiting.is_finished());
    assert_eq!(
        before,
        (written(), objects(&config, "dataset.lance/_versions"))
    );
    lease.release().await.unwrap();
    let answer = waiting.await.unwrap().unwrap();
    assert_eq!(answer.status(), 200);
    assert_eq!((count("held").await, count("gone").await), (1, 1));

    let lease = held_lease(&config).await;
    let data = objects(&config, "dataset.lance/data").len();
    let waiting = tokio::spawn(send("stopped"));
    staged(&config, data, 1).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    Command::new("kill")
        .args(["-TERM", &writer.child.id().to_string()])
        .status()
        .unwrap();
    let answer = waiting.await.unwrap().unwrap();
    assert_eq!(answer.status(), 503);
    assert_eq!(
        answer.json::<Value>().await.unwrap(),
        json!({"error": "unavailable"})
    );
    exits(&mut writer, Duration::from_secs(30)).await;
    lease.release().await.unwrap();
    drop(writer);
    assert_eq!(objects(&config, "dataset.lance/data").len(), data);
    assert_eq!(count("stopped").await, 0);
    assert_eq!(success(&config, &["writer", "verify"])["verified"], true);
    std::fs::remove_dir_all(root).unwrap();
}

/// A Keycloak admin API that holds every request until it is opened, then
/// answers 500: a directory pull that holds the namespace lease while it reads.
struct HeldKeycloak {
    endpoint: String,
    state: std::sync::Arc<(std::sync::Mutex<(usize, bool)>, std::sync::Condvar)>,
}
impl HeldKeycloak {
    fn start() -> Self {
        use std::io::{Read, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let state =
            std::sync::Arc::new((std::sync::Mutex::new((0, false)), std::sync::Condvar::new()));
        let shared = state.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { return };
                let shared = shared.clone();
                std::thread::spawn(move || {
                    let mut request = Vec::new();
                    let mut buffer = [0; 1024];
                    while !request.windows(4).any(|w| w == b"\r\n\r\n") {
                        match stream.read(&mut buffer) {
                            Ok(0) | Err(_) => return,
                            Ok(n) => request.extend_from_slice(&buffer[..n]),
                        }
                    }
                    let (lock, changed) = &*shared;
                    let mut state = lock.lock().unwrap();
                    state.0 += 1;
                    changed.notify_all();
                    while !state.1 {
                        state = changed.wait(state).unwrap();
                    }
                    drop(state);
                    let _ = stream.write_all(
                        b"HTTP/1.1 500 Internal Server Error\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    );
                });
            }
        });
        Self { endpoint, state }
    }

    /// Waits until `n` requests arrived in all.
    fn arrived(&self, n: usize) {
        let (lock, changed) = &*self.state;
        let state = lock.lock().unwrap();
        let (state, wait) = changed
            .wait_timeout_while(state, Duration::from_secs(120), |state| state.0 < n)
            .unwrap();
        assert!(!wait.timed_out(), "{} Keycloak requests", state.0);
    }

    fn open(&self, open: bool) {
        let (lock, changed) = &*self.state;
        lock.lock().unwrap().1 = open;
        changed.notify_all();
    }
}

/// A stop of `writer serve` while its directory pull waits for Keycloak ends the
/// pull's read and gives the namespace lease back: the service exits before the
/// read's own HTTP timeout, 15 s after Keycloak got the request it holds. A pull
/// that the stop did not end would keep the service until then.
#[tokio::test]
#[ignore = "real writer on local storage; scripts/ci"]
async fn identity_write_api_a_stop_ends_a_directory_pull_and_frees_the_lease_on_storage() {
    let (config, root) = setup_sized(Backend::Local, 0);
    let address = free_address();
    configure(&config, &address, "open = true");
    let keycloak = HeldKeycloak::start();
    let text = std::fs::read_to_string(&config).unwrap()
        + &format!(
            "\n[identity.directory]\nprovider = 'keycloak'\nendpoint = '{}'\nrealm = 'held'\n\
             verified_domains = ['example.test']\ncredentials = {{ env = 'KEYCLOAK_TOKEN' }}\n\
             sync_interval = '15m'\n",
            keycloak.endpoint
        );
    std::fs::write(&config, text).unwrap();
    success(&config, &["writer", "namespace", "create"]);
    let token = [("KEYCLOAK_TOKEN", "held-fixture-token")];
    // The first tick of the directory timer starts a pull, which waits for Keycloak.
    let mut writer = Writer::start_with(&config, &root, address, &token).await;
    keycloak.arrived(1);
    Command::new("kill")
        .args(["-TERM", &writer.child.id().to_string()])
        .status()
        .unwrap();
    // It stops at the read's own timeout.
    exits(&mut writer, Duration::from_secs(14)).await;
    let loaded = fyrr_core::config::load(&config).unwrap();
    let lease = fyrr_writer::lease::LeaseGuard::acquire(&loaded.config)
        .await
        .expect("the stopped pull released the lease");
    lease.release().await.unwrap();
    keycloak.open(true);
    drop(writer);
    std::fs::remove_dir_all(root).unwrap();
}

/// A stop of `writer serve` while its directory pull writes the snapshot does
/// not end the publication: storage refusing that write is logged as a failed
/// pull with its code, as without a stop, and the lease is given back.
#[tokio::test]
#[ignore = "real writer on local storage; scripts/ci"]
async fn identity_write_api_a_publication_refused_after_a_stop_is_logged_on_storage() {
    use super::boundary::{RequestGate, proxy_at_boundary};
    let (config, root) = setup_sized(Backend::Local, 0);
    let address = free_address();
    configure(&config, &address, "open = true");
    success(&config, &["writer", "namespace", "create"]);
    let loaded = fyrr_core::config::load(&config).unwrap();
    let mut directory = super::directory::snapshot(&loaded.config, "snapshot");
    directory.users.push(super::directory::user(
        &loaded.config,
        "fixture@example.test",
    ));
    let file = root.join("directory-snapshot.json");
    std::fs::write(&file, fyrr_core::write_contract(&directory)).unwrap();
    // Storage holds the write of the sealed snapshot, then refuses it.
    let (gate, hook) = RequestGate::rejecting(|request, _, after| {
        !after && request.starts_with("PUT ") && request.contains("/directory/")
    });
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    let (proxy, observer) = proxy_at_boundary(
        endpoint.clone(),
        std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
        hook,
    );
    let text = std::fs::read_to_string(&config)
        .unwrap()
        .replace_exactly(&endpoint, &proxy, 1)
        + &format!(
            "\n[identity.directory]\nprovider = 'snapshot'\nsnapshot_file = '{}'\n\
             sync_interval = '15m'\n",
            file.display()
        );
    std::fs::write(&config, text).unwrap();
    // The first tick of the directory timer pulls the snapshot and writes it.
    let mut writer = Writer::start(&config, &root, address).await;
    gate.entered();
    Command::new("kill")
        .args(["-TERM", &writer.child.id().to_string()])
        .status()
        .unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;
    gate.release();
    exits(&mut writer, Duration::from_secs(60)).await;
    let log = std::fs::read_to_string(root.join("service.stderr")).unwrap();
    assert!(
        log.contains("writer_service event=directory_pull_failed code=storage_unavailable"),
        "{log}"
    );
    let lease = fyrr_writer::lease::LeaseGuard::acquire(&loaded.config)
        .await
        .expect("the pull released the lease");
    lease.release().await.unwrap();
    drop(gate);
    drop(observer);
    drop(writer);
    std::fs::remove_dir_all(root).unwrap();
}

/// A process whose clients never pause leaves the lease to another process that
/// waits for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "real writer on local storage; scripts/ci"]
async fn identity_write_api_two_processes_take_turns_on_storage() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    const CLIENTS: usize = 4;
    const LIMIT: Duration = Duration::from_secs(40);
    let (config, root) = setup_sized(Backend::Local, 0);
    let address = free_address();
    configure(&config, &address, "open = true");
    let text = std::fs::read_to_string(&config).unwrap();
    std::fs::write(&config, text + "[writer.serve]\nmaintenance=false\n").unwrap();
    let writer = Writer::start(&config, &root, address).await;
    let second = another(&config, &root, address, "second").await;
    let row = |id: &str| json!({"upserts": [{"id": id, "text": id, "vector": vector(0, 1024)}]});
    let one = (200, json!({"upserted": 1, "deleted": 0}));
    let first = row("first");
    assert_eq!(writer.post(WRITE_KEY, "dense-fixture", &first).await, one);

    // Each client sends its next request as soon as the last is answered, until
    // the other process has had two turns.
    let (begun, turns, sent) = (Instant::now(), AtomicUsize::new(0), AtomicUsize::new(0));
    let busy = || turns.load(Ordering::Relaxed) < 2 && begun.elapsed() < LIMIT;
    let clients = futures::future::join_all((0..CLIENTS).map(|n| {
        let (writer, sent, busy, one, row) = (&writer, &sent, &busy, &one, &row);
        async move {
            for m in 0.. {
                if !busy() {
                    break;
                }
                let body = row(&format!("c{n}-{m}"));
                assert_eq!(&writer.post(WRITE_KEY, "dense-fixture", &body).await, one);
                sent.fetch_add(1, Ordering::Relaxed);
            }
        }
    }));
    let waiting = async {
        let mut bound = 1;
        for n in 0..2 {
            tokio::time::sleep(Duration::from_millis(300)).await;
            let asked = Instant::now();
            let body = row(&format!("second-{n}"));
            assert_eq!(second.post(WRITE_KEY, "dense-fixture", &body).await, one);
            turns.fetch_add(1, Ordering::Relaxed);
            // Each 500 ms, and each 50 ms once another got the lease before: after a
            // turn and two gaps. A busy host may stretch the other's turn beyond them.
            let passed_over = asked
                .elapsed()
                .saturating_sub(Duration::from_millis(11_100));
            bound += asked.elapsed().as_millis() / 250 + passed_over.as_millis() / 50;
        }
        (begun.elapsed(), bound)
    };
    let ((), (waited, bound)) = tokio::join!(async { drop(clients.await) }, waiting);
    assert!(waited < LIMIT, "the other process waited {waited:?}");
    drop((writer, second));
    let log = std::fs::read_to_string(root.join("second/service.stderr")).unwrap();
    let tries = log.matches("writer_busy holder=").count() as u128;
    assert!(tries > 2, "{tries} tries");
    assert!(tries <= bound, "{tries} tries in {waited:?}");
    let rows = async |filter| stored(&config, filter).await.num_rows();
    assert_eq!(
        rows("root_id LIKE 'c%'").await,
        sent.load(Ordering::Relaxed)
    );
    assert_eq!(rows("root_id LIKE 'second-%'").await, 2);
    assert_eq!(success(&config, &["writer", "verify"])["verified"], true);
    std::fs::remove_dir_all(root).unwrap();
}

/// Each process writes a namespace of its own without a pause, and one that has a
/// request for the namespace of the process before it waits for that one's lease
/// no longer than when it has nothing else to write. A write to another namespace
/// of the same process waits for no turn.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "real writer on local storage; scripts/ci"]
async fn identity_write_api_processes_take_turns_beside_their_other_namespaces_on_storage() {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };
    const CLIENTS: usize = 2;
    // The turn of 10 s, the gap, and the publications in progress, on a busy host.
    const LIMIT: Duration = Duration::from_secs(25);
    let names = ["dense-fixture", "shop-b", "shop-c"];
    let (config, root) = setup_sized(Backend::Local, 0);
    let address = free_address();
    configure(&config, &address, "open = true");
    let text = std::fs::read_to_string(&config).unwrap();
    std::fs::write(&config, text + "[writer.serve]\nmaintenance=false\n").unwrap();
    let row = |id: &str| json!({"upserts": [{"id": id, "text": id, "vector": vector(0, 1024)}]});
    let one = (200, json!({"upserted": 1, "deleted": 0}));
    let mut writers = vec![Arc::new(Writer::start(&config, &root, address).await)];
    for name in names {
        assert_eq!(writers[0].post(WRITE_KEY, name, &row("first")).await, one);
    }
    let (begun, done) = (Instant::now(), AtomicBool::new(false));
    tokio::join!(
        async {
            futures::future::join_all((0..2 * CLIENTS).map(async |n| {
                // Not in step: one always waits as the others are answered.
                tokio::time::sleep(Duration::from_millis(50 * n as u64)).await;
                while !done.load(Ordering::Relaxed) {
                    let body = row(&format!("alone-{n}"));
                    assert_eq!(writers[0].post(WRITE_KEY, names[0], &body).await, one);
                }
            }))
            .await;
        },
        async {
            tokio::time::sleep(Duration::from_millis(300)).await;
            let other = writers[0].post(WRITE_KEY, names[1], &row("other")).await;
            assert_eq!(other, one);
            let waited = begun.elapsed();
            assert!(waited < Duration::from_secs(9), "{waited:?}");
            done.store(true, Ordering::Relaxed);
        }
    );
    for name in ["second", "third"] {
        writers.push(Arc::new(another(&config, &root, address, name).await));
        let stop = Arc::new(AtomicBool::new(false));
        let mut clients = Vec::new();
        for (at, writer) in writers.iter().enumerate() {
            for n in 0..CLIENTS {
                let (writer, stop, one) = (writer.clone(), stop.clone(), one.clone());
                clients.push(tokio::spawn(async move {
                    for m in 0.. {
                        if stop.load(Ordering::Relaxed) {
                            break;
                        }
                        let body = row(&format!("c{n}-{m}"));
                        assert_eq!(writer.post(WRITE_KEY, names[at], &body).await, one);
                    }
                }));
            }
            // The processes are not in step.
            tokio::time::sleep(Duration::from_secs(3)).await;
        }
        futures::future::join_all((1..writers.len()).map(|at| {
            let (writer, one, body) = (&writers[at], &one, row(&format!("waits-{name}-{at}")));
            async move {
                let answer = writer.post(WRITE_KEY, names[at - 1], &body);
                let answer = tokio::time::timeout(LIMIT, answer).await;
                assert_eq!(answer.as_ref(), Ok(one), "process {at} of {name}");
            }
        }))
        .await;
        stop.store(true, Ordering::Relaxed);
        for client in clients {
            client.await.unwrap();
        }
    }
    drop(writers);
    let waited = stored(&config, "root_id LIKE 'waits-%'").await.num_rows();
    assert_eq!(waited, 2);
    assert_eq!(success(&config, &["writer", "verify"])["verified"], true);
    std::fs::remove_dir_all(root).unwrap();
}

/// A request that storage fails while its rows are written leaves no data file,
/// whether or not storage has one by then.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real writer on local storage; scripts/ci"]
async fn identity_write_api_removes_the_rows_that_storage_failed_to_take_on_storage() {
    use super::boundary::{BoundaryHook, proxied, proxy_at_boundary};
    use std::sync::{Arc, Mutex, atomic::AtomicBool};
    let (config, root) = setup_sized(Backend::Local, 0);
    let address = free_address();
    configure(&config, &address, "open = true");
    let fault = Arc::new(Mutex::new(None::<(&str, bool)>));
    let armed = fault.clone();
    let hook: BoundaryHook = Arc::new(move |request: &str, _: &[u8], after: bool| {
        request.contains("/dataset.lance/data/")
            && armed
                .lock()
                .unwrap()
                .take_if(|(method, at)| request.starts_with(*method) && *at == after)
                .is_some()
    });
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    let (proxy, _guard) = proxy_at_boundary(endpoint, Arc::new(AtomicBool::new(false)), hook);
    let writer = Writer::start(&proxied(&config, &proxy), &root, address).await;
    let row = |id: &str| json!({"upserts": [{"id": id, "text": id, "vector": vector(0, 1024)}]});
    let first = row("first");
    assert_eq!(writer.post(WRITE_KEY, "dense-fixture", &first).await.0, 200);
    let before = objects(&config, "dataset.lance/data");
    // The file is refused, written without an answer, and not read back.
    for boundary in [("PUT ", false), ("PUT ", true), ("GET ", false)] {
        *fault.lock().unwrap() = Some(boundary);
        let answer = writer.post(WRITE_KEY, "dense-fixture", &row("lost")).await;
        assert_eq!(answer, (503, json!({"error": "unavailable"})));
        assert_eq!(*fault.lock().unwrap(), None);
        removed(&config, &before).await;
    }
    assert_eq!(stored(&config, "root_id = 'lost'").await.num_rows(), 0);
    let repeat = writer.post(WRITE_KEY, "dense-fixture", &row("lost")).await;
    assert_eq!(repeat.0, 200);
    drop(writer);
    std::fs::remove_dir_all(root).unwrap();
}

/// A refused request is answered, and the writer stops, while storage does not
/// answer the removal of the request's data file.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real writer on local storage; scripts/ci"]
async fn identity_write_api_answers_before_the_rows_of_a_refused_write_are_removed_on_storage() {
    use super::boundary::{RequestGate, proxied, proxy_at_boundary};
    use std::sync::{Arc, atomic::AtomicBool};
    for answered in [true, false] {
        let (config, root) = setup_sized(Backend::Local, 0);
        let address = free_address();
        configure(&config, &address, "open = true");
        let (gate, hook) = RequestGate::new(|request, _, after| {
            !after && request.starts_with("DELETE ") && request.contains("/dataset.lance/data/")
        });
        let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
        let (proxy, _guard) = proxy_at_boundary(endpoint, Arc::new(AtomicBool::new(false)), hook);
        let gate = gate; // Released before the proxy is joined.
        let mut writer = Writer::start(&proxied(&config, &proxy), &root, address).await;
        let row =
            |id: &str| json!({"upserts": [{"id": id, "text": id, "vector": vector(0, 1024)}]});
        let first = row("first");
        assert_eq!(writer.post(WRITE_KEY, "dense-fixture", &first).await.0, 200);
        let lease = held_lease(&config).await;
        let before = objects(&config, "dataset.lance/data").len();
        let body = row("frozen");
        let answer = async {
            let answer = writer.post(WRITE_KEY, "dense-fixture", &body);
            tokio::time::timeout(Duration::from_secs(60), answer).await
        };
        let (answer, ()) = tokio::join!(answer, async {
            staged(&config, before, 1).await;
            let loaded = fyrr_core::config::load(&config).unwrap();
            fyrr_writer::commit::set_read_only_held(&loaded.config, &lease, true)
                .await
                .unwrap();
            lease.release().await.unwrap();
        });
        assert_eq!(
            answer,
            Ok((409, json!({"error": "namespace_read_only"}))),
            "the answer waits"
        );
        tokio::task::block_in_place(|| gate.entered());
        let stopping = Instant::now();
        Command::new("kill")
            .args(["-TERM", &writer.child.id().to_string()])
            .status()
            .unwrap();
        let mut held = true;
        wait_until_async(
            "the writer exits",
            Duration::from_secs(20),
            Duration::from_millis(50),
            async || {
                if let Some(exit) = writer.child.try_wait().unwrap() {
                    return Ok(exit);
                }
                if answered && held && stopping.elapsed() > Duration::from_secs(1) {
                    gate.release();
                    held = false;
                }
                Err("running")
            },
        )
        .await;
        // A writer that stops waits for the removal, but not for long.
        assert_eq!(held, !answered);
        gate.release();
        if answered {
            assert_eq!(objects(&config, "dataset.lance/data").len(), before);
        }
        drop(writer);
        std::fs::remove_dir_all(root).unwrap();
    }
}

/// A publication whose head was written and whose answer was lost is not made
/// again: the request is answered from it, with what it changed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real writer on local storage; scripts/ci"]
async fn identity_write_api_answers_from_a_publication_whose_answer_was_lost_on_storage() {
    use super::boundary::{RequestGate, proxied, proxy_at_boundary};
    use std::sync::{Arc, atomic::AtomicBool};
    let (config, root) = setup_sized(Backend::Local, 0);
    let address = free_address();
    configure(&config, &address, "open = true");
    // Maintenance would publish too.
    let text = std::fs::read_to_string(&config).unwrap();
    std::fs::write(&config, text + "[writer.serve]\nmaintenance=false\n").unwrap();
    let (gate, hook) = RequestGate::rejecting(|request, body, after| {
        after
            && request.starts_with("PUT ")
            && request.contains("/head.json")
            && serde_json::from_slice::<Value>(body)
                .is_ok_and(|head| head["content"]["sequence"] == 2)
    });
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    let (proxy, _guard) = proxy_at_boundary(endpoint, Arc::new(AtomicBool::new(false)), hook);
    let gate = gate; // Released before the proxy is joined.
    let writer = Writer::start(&proxied(&config, &proxy), &root, address).await;
    let first = json!({"settings": {"attributes": {"owner": "string"}},
        "upserts": [{"id": "d", "text": "d", "vector": vector(0, 1024)}]});
    assert_eq!(writer.post(WRITE_KEY, "dense-fixture", &first).await.0, 200);
    let patch = json!({"patches": [{"id": "d", "owner": "ann"}],
        "conditions": {"d": {"field": "owner", "op": "eq", "value": null}}});
    let (answer, ()) = tokio::join!(writer.post(ADMIN_KEY, "dense-fixture", &patch), async {
        tokio::task::block_in_place(|| gate.entered());
        gate.release();
    });
    assert_eq!(
        answer,
        (
            200,
            json!({"upserted": 0, "deleted": 0, "patched": 1, "skipped": 0})
        )
    );
    assert_eq!(super::hosts::publication(&config).await.1.sequence, 2);
    drop(writer);
    let log = std::fs::read_to_string(root.join("service.stderr")).unwrap();
    assert!(log.contains("code=head_cas_failed"), "{log}");
    assert_eq!(success(&config, &["writer", "verify"])["verified"], true);
    std::fs::remove_dir_all(root).unwrap();
}

/// A conditional write is counted as its publication applied it, also when another
/// process overwrites its document before the request is answered, and when the
/// answer of the head is lost meanwhile.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real writer on local storage; scripts/ci"]
async fn identity_write_api_counts_what_its_own_publication_applied_on_storage() {
    use super::boundary::{RequestGate, proxied, proxy_at_boundary};
    use std::sync::{Arc, atomic::AtomicBool};
    for lost in [false, true] {
        let (config, root) = setup_sized(Backend::Local, 0);
        let address = free_address();
        configure(&config, &address, "open = true");
        // Maintenance would publish too.
        let text = std::fs::read_to_string(&config).unwrap();
        std::fs::write(&config, text + "[writer.serve]\nmaintenance=false\n").unwrap();
        let held = |request: &str, body: &[u8], after: bool| {
            after
                && request.starts_with("PUT ")
                && request.contains("/head.json")
                && serde_json::from_slice::<Value>(body)
                    .is_ok_and(|head| head["content"]["sequence"] == 2)
        };
        let (gate, hook) = match lost {
            true => RequestGate::rejecting(held),
            false => RequestGate::new(held),
        };
        let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
        let (proxy, _guard) = proxy_at_boundary(endpoint, Arc::new(AtomicBool::new(false)), hook);
        let gate = gate; // Released before the proxy is joined.
        let writer = Writer::start(&proxied(&config, &proxy), &root, address).await;
        let row = |id: &str, owner: Value| json!({"id": id, "text": id, "vector": vector(0, 1024), "owner": owner});
        let first = json!({"settings": {"attributes": {"owner": "string"}},
            "upserts": [row("a", Value::Null), row("b", Value::Null), row("c", json!("cy"))]});
        assert_eq!(writer.post(WRITE_KEY, "dense-fixture", &first).await.0, 200);
        let free = json!({"field": "owner", "op": "eq", "value": null});
        let claim = json!({
            "patches": [{"id": "a", "owner": "ann"}],
            "upserts": [row("b", json!("ann")), row("c", json!("ann"))],
            "deletes": ["gone"],
            "conditions": {"a": free, "b": free, "c": free, "gone": free}});
        let (answer, ()) = tokio::join!(writer.post(ADMIN_KEY, "dense-fixture", &claim), async {
            tokio::task::block_in_place(|| gate.entered());
            // The lease of the writer runs out.
            fyrr_core::clock::advance(Duration::from_secs(120)).unwrap();
            let other = another(&config, &root, address, "other").await;
            let over = json!({"upserts": [row("a", json!("bob"))], "deletes": ["b"]});
            assert_eq!(other.post(WRITE_KEY, "dense-fixture", &over).await.0, 200);
            drop(other);
            gate.release();
        });
        assert_eq!(
            answer,
            (
                200,
                json!({"upserted": 1, "deleted": 0, "patched": 1, "skipped": 2})
            ),
            "lost: {lost}"
        );
        let (_, manifest) = super::hosts::publication(&config).await;
        assert_eq!(manifest.sequence, 3, "lost: {lost}");
        drop(writer);
        std::fs::remove_dir_all(root).unwrap();
    }
}

/// What happens between the head whose answer is lost and the next try.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Meanwhile {
    Nothing,
    /// Another process publishes.
    Publication,
    /// Another process publishes, and maintenance cuts the history before that.
    Cut,
}

/// Two writes share a publication that refuses the second, whose rows are gone
/// meanwhile, and its head's answer is lost, the head written or not.
async fn lost_head(written: bool, meanwhile: Meanwhile) {
    use super::boundary::{RequestGate, proxied, proxy_at_boundary};
    use std::sync::{Arc, atomic::AtomicBool};
    let (config, root) = setup_sized(Backend::Local, 0);
    let address = free_address();
    configure(&config, &address, "open = true");
    let text = std::fs::read_to_string(&config).unwrap();
    std::fs::write(&config, text + "[writer.serve]\nmaintenance=false\n").unwrap();
    let (gate, hook) = RequestGate::rejecting(move |request, body, after| {
        after == written
            && request.starts_with("PUT ")
            && request.contains("/head.json")
            && serde_json::from_slice::<Value>(body)
                .is_ok_and(|head| head["content"]["sequence"] == 2)
    });
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    let (proxy, _guard) = proxy_at_boundary(endpoint, Arc::new(AtomicBool::new(false)), hook);
    let gate = gate; // Released before the proxy is joined.
    let writer = Writer::start(&proxied(&config, &proxy), &root, address).await;
    let row = |id: &str| json!({"upserts": [{"id": id, "text": id, "vector": vector(0, 1024)}]});
    let first = writer.post(WRITE_KEY, "dense-fixture", &row("first")).await;
    assert_eq!(first.0, 200);
    let before = objects(&config, "dataset.lance/data");
    let lease = held_lease(&config).await;
    let (taken, refused) = (row("taken"), row("refused"));
    let between = async {
        staged(&config, before.len(), 1).await;
        let rows = objects(&config, "dataset.lance/data");
        enqueued(&writer, &config, before.len(), 2).await;
        let both = objects(&config, "dataset.lance/data");
        let gone = both.difference(&rows).next().unwrap();
        let file = storage(&config).join("dataset.lance/data").join(gone);
        std::fs::rename(&file, file.with_extension("gone")).unwrap();
        lease.release().await.unwrap();
        tokio::task::block_in_place(|| gate.entered());
        if meanwhile != Meanwhile::Nothing {
            fyrr_core::clock::advance(Duration::from_secs(120)).unwrap();
            let other = another(&config, &root, address, "other").await;
            let answer = other.post(WRITE_KEY, "dense-fixture", &row("other")).await;
            assert_eq!(answer.0, 200, "{answer:?}");
            drop(other);
        }
        if meanwhile == Meanwhile::Cut {
            fyrr_core::clock::advance(Duration::from_secs(25 * 3600)).unwrap();
            for _ in 0..2 {
                run_when_free(&config, &["writer", "maintain"]).await;
            }
        }
        std::fs::rename(file.with_extension("gone"), &file).unwrap();
        gate.release();
    };
    let second = async {
        staged(&config, before.len(), 1).await;
        writer.post(WRITE_KEY, "dense-fixture", &refused).await
    };
    let (one, two, ()) = tokio::join!(
        writer.post(WRITE_KEY, "dense-fixture", &taken),
        second,
        between
    );
    let case = format!("written: {written}, {meanwhile:?}");
    let ok = (200, json!({"upserted": 1, "deleted": 0}));
    let unknown = (503, json!({"error": "outcome_unknown"}));
    let expected = match (written, meanwhile) {
        (true, Meanwhile::Cut) => (unknown.clone(), unknown),
        (true, _) => (ok, (409, json!({"error": "rejected"}))),
        // Neither was published: both are judged again, with the rows back.
        (false, _) => (ok.clone(), ok),
    };
    assert_eq!((one, two), expected, "{case}");
    let count = async |id: &str| {
        stored(&config, &format!("root_id = '{id}'"))
            .await
            .num_rows()
    };
    assert_eq!(count("taken").await, 1, "{case}");
    assert_eq!(count("refused").await, usize::from(!written), "{case}");
    let other = usize::from(meanwhile != Meanwhile::Nothing);
    assert_eq!(count("other").await, other, "{case}");
    drop(writer);
    let manifest = super::hosts::publication(&config).await.1;
    if meanwhile != Meanwhile::Cut {
        assert_eq!(manifest.sequence, 2 + other as u64, "{case}");
    }
    assert_eq!(manifest.envelope_ids, [""; 0]);
    assert!(objects(&config, "rejections").is_empty());
    let log = std::fs::read_to_string(root.join("service.stderr")).unwrap();
    assert!(log.contains("code=head_cas_failed"), "{log}");
    assert_eq!(success(&config, &["writer", "verify"])["verified"], true);
    std::fs::remove_dir_all(root).unwrap();
}

/// A publication whose head is served although its answer was lost is found by the
/// next try, and each write of it gets the answer it had there, once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real HTTP, CLI and local storage; scripts/ci"]
async fn identity_write_api_a_lost_answer_is_what_the_publication_holds_on_storage() {
    lost_head(true, Meanwhile::Nothing).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real HTTP, CLI and local storage; scripts/ci"]
async fn identity_write_api_a_lost_answer_is_found_behind_another_publication_on_storage() {
    lost_head(true, Meanwhile::Publication).await;
}

/// Out of the kept history it is not known.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real HTTP, CLI and local storage; scripts/ci"]
async fn identity_write_api_a_lost_answer_out_of_the_history_is_unknown_on_storage() {
    lost_head(true, Meanwhile::Cut).await;
}

/// One whose head was never written is published by the next try, also after another
/// publication took its sequence.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real HTTP, CLI and local storage; scripts/ci"]
async fn identity_write_api_a_head_that_was_not_written_is_published_again_on_storage() {
    lost_head(false, Meanwhile::Nothing).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real HTTP, CLI and local storage; scripts/ci"]
async fn identity_write_api_a_head_whose_sequence_another_took_is_published_again_on_storage() {
    lost_head(false, Meanwhile::Publication).await;
}

/// Storage fails one write of a request, before it or after it, whichever: the one
/// answer is what storage holds, and the rows are there once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real HTTP, CLI and local storage; scripts/ci"]
async fn identity_write_api_a_write_that_fails_anywhere_is_answered_once_on_storage() {
    use super::boundary::{BoundaryHook, proxied, proxy_at_boundary};
    use std::sync::{Arc, Mutex, atomic::AtomicBool};
    let (config, root) = setup_sized(Backend::Local, 0);
    let address = free_address();
    configure(&config, &address, "open = true");
    let text = std::fs::read_to_string(&config).unwrap();
    std::fs::write(&config, text + "[writer.serve]\nmaintenance=false\n").unwrap();
    // The writes to pass, and whether the next one fails before it or after it.
    let fault = Arc::new(Mutex::new(None::<(usize, bool)>));
    let armed = fault.clone();
    let lost = Mutex::new(None::<String>);
    let hook: BoundaryHook = Arc::new(move |request: &str, _: &[u8], after: bool| {
        if !request.starts_with("PUT ") {
            return false;
        }
        let mut lost = lost.lock().unwrap();
        if after {
            return lost.take_if(|at| at == request).is_some();
        }
        let mut armed = armed.lock().unwrap();
        match *armed {
            Some((0, false)) => {
                *armed = None;
                true
            }
            Some((0, true)) => {
                *armed = None;
                *lost = Some(request.to_owned());
                false
            }
            Some((n, after)) => {
                *armed = Some((n - 1, after));
                false
            }
            None => false,
        }
    });
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    let (proxy, _guard) = proxy_at_boundary(endpoint, Arc::new(AtomicBool::new(false)), hook);
    let writer = Writer::start(&proxied(&config, &proxy), &root, address).await;
    let row = |id: &str| json!({"upserts": [{"id": id, "text": id, "vector": vector(0, 1024)}]});
    let first = writer.post(WRITE_KEY, "dense-fixture", &row("first")).await;
    assert_eq!(first.0, 200);
    let mut published = 0;
    for after in [false, true] {
        for writes in 0.. {
            let id = format!("{after}-{writes}");
            *fault.lock().unwrap() = Some((writes, after));
            let answer = writer.post(WRITE_KEY, "dense-fixture", &row(&id)).await;
            let failed = fault.lock().unwrap().take().is_none();
            let rows = stored(&config, &format!("root_id = '{id}'"))
                .await
                .num_rows();
            match answer.0 {
                200 => assert_eq!(rows, 1, "{id}"),
                503 => assert!(failed && rows <= 1, "{id}: {answer:?}, {rows} rows"),
                _ => panic!("{id}: {answer:?}"),
            }
            published += usize::from(answer.0 == 200);
            if !failed {
                assert!(writes > 4, "{writes} writes");
                break;
            }
        }
    }
    assert!(published > 4, "{published} of them published");
    drop(writer);
    assert_eq!(success(&config, &["writer", "verify"])["verified"], true);
    std::fs::remove_dir_all(root).unwrap();
}

/// The rows of a write cannot be read in a try at each read of its publication after the
/// first one, on a first publication and on a later one: it is tried again, not refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real HTTP, CLI and local storage; scripts/ci"]
async fn identity_write_api_rows_that_are_not_read_for_a_moment_are_read_again_on_storage() {
    unread_for_a_moment(Backend::Local).await;
}

/// On S3 the scan of the rows fails as well: Lance reads a local file past the proxy.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real HTTP, CLI and S3; scripts/ci"]
async fn rows_that_are_not_read_for_a_moment_are_read_again_on_real_s3() {
    unread_for_a_moment(Backend::S3).await;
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
    let head = fyrr_reader::storage::optional_head(&loaded.config).await;
    assert!(head.unwrap().is_some(), "nothing is deleted");
    drop(writer);
    std::fs::remove_dir_all(root).unwrap();
}

async fn unread_for_a_moment(backend: Backend) {
    use super::boundary::{BoundaryHook, proxied, proxy_at_boundary};
    use std::sync::{Arc, Mutex, atomic::AtomicBool};
    let (config, root) = setup_sized(backend, 0);
    let address = free_address();
    configure(&config, &address, "open = true");
    let text = std::fs::read_to_string(&config).unwrap();
    std::fs::write(&config, text + "[writer.serve]\nmaintenance=false\n").unwrap();
    // The reads to pass before they fail until the try ends, which gives its lease
    // back: Lance repeats a read. How many tries failed: each passes one read more.
    let fault = Arc::new(Mutex::new((0usize, 0usize, false)));
    let armed = fault.clone();
    let hook: BoundaryHook = Arc::new(move |request: &str, _: &[u8], after: bool| {
        let (pass, tries, failing) = &mut *armed.lock().unwrap();
        if !after && *failing && request.starts_with("PUT ") && request.contains("/head.json") {
            *failing = false;
            *pass = 1 + *tries;
        }
        if after || !request.starts_with("GET ") || !request.contains("/dataset.lance/data/") {
            return false;
        }
        if !*failing && *pass > 0 {
            *pass -= 1;
            return false;
        }
        *tries += usize::from(!*failing);
        *failing = true;
        true
    });
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    let (proxy, _guard) = proxy_at_boundary(endpoint, Arc::new(AtomicBool::new(false)), hook);
    let writer = Writer::start(&proxied(&config, &proxy), &root, address).await;
    for id in ["first", "later"] {
        // The request reads its rows before it is queued, and each try before it begins.
        *fault.lock().unwrap() = (2, 0, false);
        let body = json!({"upserts": [{"id": id, "text": id, "vector": vector(0, 1024)}]});
        let answer = writer.post(WRITE_KEY, "dense-fixture", &body).await;
        assert_eq!(answer, (200, json!({"upserted": 1, "deleted": 0})), "{id}");
        let tries = fault.lock().unwrap().1;
        assert!(tries > 2, "{id}: {tries} tries failed");
        let rows = stored(&config, &format!("root_id = '{id}'")).await;
        assert_eq!(rows.num_rows(), 1, "{id}");
    }
    drop(writer);
    assert_eq!(success(&config, &["writer", "verify"])["verified"], true);
    std::fs::remove_dir_all(root).unwrap();
}

/// Two writes of the same documents wait, and the rows of the first cannot be read once:
/// it ends unpublished and leaves nothing, and the second is published. Also when the
/// head's answer is lost, and another process publishes before it is found. Where the
/// head was not written, both are judged again, in their order.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real HTTP, CLI and local storage; scripts/ci"]
async fn identity_write_api_rows_that_are_not_read_end_their_write_alone_on_storage() {
    use super::boundary::{BoundaryHook, RequestGate, proxied, proxy_at_boundary};
    use std::sync::{Arc, Mutex, atomic::AtomicBool};
    // The head whose answer is lost, written or not, and whether another process
    // publishes before the next try.
    for (lost, takeover) in [
        (None, false),
        (Some(true), false),
        (Some(true), true),
        (Some(false), true),
    ] {
        let case = format!("lost: {lost:?}, takeover: {takeover}");
        let (config, root) = setup_sized(Backend::Local, 0);
        let address = free_address();
        configure(&config, &address, "open = true");
        let text = std::fs::read_to_string(&config).unwrap();
        std::fs::write(&config, text + "[writer.serve]\nmaintenance=false\n").unwrap();
        let (gate, head) = RequestGate::rejecting(move |request, body, after| {
            lost == Some(after)
                && request.starts_with("PUT ")
                && request.contains("/head.json")
                && serde_json::from_slice::<Value>(body)
                    .is_ok_and(|head| head["content"]["sequence"] == 2)
        });
        let unread = Arc::new(Mutex::new(None::<String>));
        let armed = unread.clone();
        let hook: BoundaryHook = Arc::new(move |request: &str, body: &[u8], after: bool| {
            let read = !after && request.starts_with("GET ");
            let file = armed
                .lock()
                .unwrap()
                .take_if(|file| read && request.contains(file.as_str()));
            file.is_some() || head(request, body, after)
        });
        let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
        let (proxy, _guard) = proxy_at_boundary(endpoint, Arc::new(AtomicBool::new(false)), hook);
        let gate = gate; // Released before the proxy is joined.
        let writer = Writer::start(&proxied(&config, &proxy), &root, address).await;
        let row = |id: &str, text: &str| json!({"id": id, "text": text, "vector": vector(0, 1024)});
        let first = json!({"upserts": [row("x", "old"), row("y", "old")]});
        let answer = writer.post(WRITE_KEY, "dense-fixture", &first).await;
        assert_eq!(answer.0, 200, "{case}");
        let before = objects(&config, "dataset.lance/data");
        let lease = held_lease(&config).await;
        let (a, b) = (
            json!({"upserts": [row("x", "a"), row("y", "a"), row("z", "a")]}),
            json!({"upserts": [row("y", "b")], "deletes": ["x"]}),
        );
        let second = async {
            enqueued(&writer, &config, before.len(), 1).await;
            let mut rows = objects(&config, "dataset.lance/data");
            rows.retain(|file| !before.contains(file));
            *unread.lock().unwrap() = rows.first().cloned();
            let release = async {
                enqueued(&writer, &config, before.len(), 2).await;
                lease.release().await.unwrap();
                if lost.is_some() {
                    tokio::task::block_in_place(|| gate.entered());
                }
                if takeover {
                    fyrr_core::clock::advance(Duration::from_secs(120)).unwrap();
                    let other = another(&config, &root, address, "other").await;
                    let body = json!({"upserts": [row("other", "other")]});
                    let answer = other.post(WRITE_KEY, "dense-fixture", &body).await;
                    assert_eq!(answer.0, 200, "{case}");
                }
                gate.release();
            };
            let b = writer.post(WRITE_KEY, "dense-fixture", &b);
            (tokio::join!(b, release).0, rows)
        };
        let (a, (b, rows)) = tokio::join!(writer.post(WRITE_KEY, "dense-fixture", &a), second);
        let expected = match lost {
            Some(false) => (200, json!({"upserted": 3, "deleted": 0})),
            _ => (503, json!({"error": "unavailable"})),
        };
        assert_eq!(a, expected, "{case}");
        assert_eq!(b, (200, json!({"upserted": 1, "deleted": 1})), "{case}");
        assert_eq!(*unread.lock().unwrap(), None, "{case}");
        // Nor is it published by a later try.
        let later = json!({"upserts": [row("later", "later")]});
        let answer = writer.post(WRITE_KEY, "dense-fixture", &later).await;
        assert_eq!(answer.0, 200, "{case}");
        for (filter, count) in [
            ("root_id = 'x'", 0),
            ("root_id = 'y'", 1),
            ("root_id = 'y' AND searchable_text = 'b'", 1),
            // Of the first alone: there only where it is published before the second.
            ("root_id = 'z'", usize::from(lost == Some(false))),
        ] {
            let found = stored(&config, filter).await.num_rows();
            assert_eq!(found, count, "{case}: {filter}");
        }
        let sequence = super::hosts::publication(&config).await.1.sequence;
        assert_eq!(sequence, 3 + u64::from(takeover), "{case}");
        if lost != Some(false) {
            wait_until_async(
                &format!("{case}: the rows are removed"),
                Duration::from_secs(30),
                Duration::from_millis(20),
                async || {
                    let left: Vec<_> = objects(&config, "dataset.lance/data")
                        .intersection(&rows)
                        .cloned()
                        .collect();
                    if left.is_empty() { Ok(()) } else { Err(left) }
                },
            )
            .await;
        }
        drop(writer);
        let log = std::fs::read_to_string(root.join("service.stderr")).unwrap();
        let failed = log.contains("event=commit_failed");
        assert_eq!(failed, lost.is_some(), "{case}: {log}");
        assert_eq!(success(&config, &["writer", "verify"])["verified"], true);
        std::fs::remove_dir_all(root).unwrap();
    }
}

/// A write that is refused before it is applied, as its rows are gone, is answered
/// 409 and leaves nothing, before the first content and after: no publication, no
/// marker and no ID in the head.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real HTTP, CLI and local storage; scripts/ci"]
async fn identity_write_api_a_refusal_before_it_is_applied_leaves_nothing_on_storage() {
    let (config, root) = setup_sized(Backend::Local, 0);
    let address = free_address();
    configure(&config, &address, "open = true");
    let text = std::fs::read_to_string(&config).unwrap();
    std::fs::write(&config, text + "[writer.serve]\nmaintenance=false\n").unwrap();
    success(&config, &["writer", "namespace", "create"]);
    let writer = Writer::start(&config, &root, address).await;
    let loaded = fyrr_core::config::load(&config).unwrap().config;
    let write = |id: &str| json!({"upserts": [{"id": id, "text": id, "vector": vector(0, 1024)}]});
    for published in [None, Some(1)] {
        let before = objects(&config, "dataset.lance/data");
        let lease = held_lease(&config).await;
        let body = write("refused");
        let (answer, ()) = tokio::join!(writer.post(WRITE_KEY, "dense-fixture", &body), async {
            enqueued(&writer, &config, before.len(), 1).await;
            for gone in objects(&config, "dataset.lance/data").difference(&before) {
                let rows = storage(&config).join("dataset.lance/data");
                std::fs::remove_file(rows.join(gone)).unwrap();
            }
            lease.release().await.unwrap();
        });
        assert_eq!(answer, (409, json!({"error": "rejected"})));
        let head = fyrr_reader::storage::optional_head(&loaded).await;
        let head = head.unwrap().unwrap();
        assert_eq!(head.content.map(|content| content.sequence), published);
        assert_eq!(head.rejected_envelope_ids, [""; 0]);
        assert!(objects(&config, "rejections").is_empty());
        let answer = writer
            .post(WRITE_KEY, "dense-fixture", &write("taken"))
            .await;
        assert_eq!(answer.0, 200);
    }
    drop(writer);
    std::fs::remove_dir_all(root).unwrap();
}

/// A namespace that is deleted and created again while a request for it is
/// queued, or while the request writes its rows, takes nothing of the request:
/// `409 namespace_changed`, and no row of it stays in storage.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real writer on local storage; scripts/ci"]
async fn identity_write_api_writes_nothing_into_a_namespace_created_again_meanwhile_on_storage() {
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
        let head = fyrr_reader::storage::optional_head(&loaded.config)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(head.content, None);
        removed(&config, &Default::default()).await;
        std::fs::remove_dir_all(root).unwrap();
    }
}

/// A writer killed while it publishes a request, at the boundaries of
/// `coordination_crash_boundaries_on_storage`, sends no answer, and the
/// namespace serves the old head, or the whole request once the head was
/// written. The repeat is answered 200 and leaves the documents of the request,
/// once each.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real writer on local storage; scripts/ci"]
async fn identity_write_api_killed_while_it_publishes_converges_when_repeated_on_storage() {
    use super::boundary::{RequestGate, proxied, proxy_at_boundary};
    use std::sync::{Arc, atomic::AtomicBool, atomic::Ordering};
    let cases = [
        ("lance-not-sent", "/_versions/", false, false),
        ("lance-applied-without-response", "/_versions/", true, false),
        ("manifest-not-sent", "/publications/", false, false),
        ("head-not-sent", "/head.json", false, false),
        // The head of the attribute that the request adds, before its rows.
        ("policy-head-not-sent", "/head.json", false, false),
        ("head-response-lost", "/head.json", true, true),
    ];
    for (name, boundary, after, published) in cases {
        let (config, root) = setup_sized(Backend::Local, 0);
        let address = free_address();
        configure(&config, &address, "open = true");
        // Maintenance would publish too.
        let text = std::fs::read_to_string(&config).unwrap();
        std::fs::write(&config, text + "[writer.serve]\nmaintenance=false\n").unwrap();
        embed(&root, &["blue shirt", "red hat", "green coat"]);
        let namespace = "dense-fixture";
        let attributes = match name {
            "policy-head-not-sent" => json!({}),
            _ => json!({"price": "float"}),
        };
        let writer = Writer::start(&config, &root, address).await;
        let first = json!({"settings": {"attributes": attributes}, "upserts": [
            {"id": "kept", "text": "blue shirt"}, {"id": "gone", "text": "red hat"}]});
        assert_eq!(
            writer.post(WRITE_KEY, namespace, &first).await,
            (200, json!({"upserted": 2, "deleted": 0}))
        );
        drop(writer);
        // The served documents: all, those before the request, those after it.
        let served = async || {
            let rows = async |filter| stored(&config, filter).await.num_rows();
            (
                rows("true").await,
                rows("searchable_text IN ('blue shirt', 'red hat')").await,
                rows("root_id IN ('kept', 'new') AND searchable_text = 'green coat'").await,
            )
        };
        let (before, whole) = ((2, 2, 0), (2, 0, 2));
        assert_eq!(served().await, before, "{name}");

        let stop = Arc::new(AtomicBool::new(false));
        let (gate, hook) = RequestGate::rejecting(move |request, body, response| {
            request.starts_with("PUT ")
                && request.contains(boundary)
                && response == after
                && (boundary != "/head.json"
                    || serde_json::from_slice::<Value>(body)
                        .is_ok_and(|head| head["content"]["sequence"] == 2))
        });
        let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
        let (proxy, proxy_guard) = proxy_at_boundary(endpoint, stop.clone(), hook);
        let gate = gate; // Release a blocked request before joining the proxy on unwind.
        let mut writer = Writer::start(&proxied(&config, &proxy), &root, address).await;
        let request = json!({"deletes": ["gone"], "upserts": [
            {"id": "kept", "text": "green coat", "price": 1.5}, {"id": "new", "text": "green coat"}]});
        let unanswered = tokio::spawn(
            writer
                .documents(namespace)
                .bearer_auth(secret(WRITE_KEY))
                .json(&request)
                .send(),
        );
        gate.entered();
        stop.store(true, Ordering::SeqCst);
        writer.child.kill().unwrap();
        let answer = unanswered.await.unwrap();
        assert!(answer.is_err(), "{name}: {answer:?}");
        drop(writer);
        gate.release();
        drop(proxy_guard);
        assert_eq!(
            served().await,
            if published { whole } else { before },
            "{name}"
        );

        // The killed writer cannot release its lease: advance past its deadline.
        let (held, _) = super::hosts::publication(&config).await;
        let remaining = held.lease.unwrap().expires_at - fyrr_core::clock::now();
        fyrr_core::clock::advance(
            remaining.to_std().unwrap_or_default() + Duration::from_millis(50),
        )
        .unwrap();
        let writer = Writer::start(&config, &root, address).await;
        assert_eq!(
            writer.post(WRITE_KEY, namespace, &request).await,
            (200, json!({"upserted": 2, "deleted": 1})),
            "{name}"
        );
        drop(writer);
        assert_eq!(served().await, whole, "{name}");
        assert_eq!(
            success(&config, &["writer", "verify"])["verified"],
            true,
            "{name}"
        );
        std::fs::remove_dir_all(root).unwrap();
    }
}

/// The inventory of a publication derives the path of a deletion file, so Lance
/// keeps each deletion vector in one, and the manifest asks for no other feature.
fn only_deletion_files_are_flagged(manifest: &lance::table::format::Manifest) {
    // FLAG_DELETION_FILES, the only flag a fyrr table needs of a reader or writer.
    assert_eq!(manifest.reader_feature_flags & !1, 0);
    assert_eq!(manifest.writer_feature_flags & !1, 0);
    let mut deletions = manifest.fragments.iter().flat_map(|f| &f.deletion_file);
    assert!(deletions.all(|file| file.path.is_none() && file.inline.is_none()));
}

/// Asserts that each publication of the chain records the files of each of its
/// index segments as storage lists them, and that Lance's index metadata does
/// too, and no more of an index than its name, UUID and partitions. Returns the
/// types of the indexes and the number of their segments.
async fn index_files_as_listed(config: &Path) -> (std::collections::BTreeSet<String>, usize) {
    use futures::TryStreamExt;
    use lance::index::DatasetIndexExt;
    use object_store::ObjectStore;
    use std::collections::{BTreeMap, BTreeSet};
    let loaded = fyrr_core::config::load(config).unwrap();
    let (store, root) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let (head, mut manifest) = super::hosts::publication(config).await;
    let dataset = fyrr_reader::storage::pinned_with(&loaded.config, &head, None)
        .await
        .unwrap();
    let (mut kinds, mut segments) = (BTreeSet::new(), BTreeSet::new());
    loop {
        let version = dataset
            .checkout_version(manifest.lance_version)
            .await
            .unwrap();
        only_deletion_files_are_flagged(version.manifest());
        let native = version.load_indices().await.unwrap();
        let described = super::hosts::described_indexes(&version).await;
        for index in &manifest.indexes {
            let prefix = format!("_indices/{}/", index.uuid);
            let listed: BTreeMap<String, u64> = store
                .list(Some(&object_store::path::Path::from(format!(
                    "{root}/dataset.lance/{prefix}"
                ))))
                .map_ok(|object| {
                    let path = object.location.as_ref().split_once(&prefix).unwrap().1;
                    (path.to_owned(), object.size)
                })
                .try_collect()
                .await
                .unwrap();
            let recorded: BTreeMap<String, u64> = manifest
                .files
                .iter()
                .filter_map(|file| {
                    let path = file.path.strip_prefix(&prefix)?;
                    Some((path.to_owned(), file.size_bytes))
                })
                .collect();
            let segment = native
                .iter()
                .find(|segment| segment.uuid.to_string() == index.uuid)
                .unwrap();
            let named = segment.file_size_map().into_iter().collect();
            assert!(!listed.is_empty(), "{index:?}");
            assert_eq!(recorded, listed, "manifest, {index:?}");
            assert_eq!(listed, named, "Lance, {index:?}");
            let entry = serde_json::to_value(index).unwrap();
            let mut keys: Vec<_> = entry.as_object().unwrap().keys().cloned().collect();
            keys.retain(|key| key != "partitions");
            assert_eq!(keys, ["name", "uuid"], "{index:?}");
            let kind = described[&index.name].1.clone();
            assert_eq!(index.partitions.is_some(), kind == "IVF_RQ", "{index:?}");
            kinds.insert(kind);
            segments.insert(index.uuid.clone());
        }
        let Some(previous) = &manifest.previous_publication_id else {
            return (kinds, segments.len());
        };
        manifest = fyrr_reader::storage::read_contract(
            store.as_ref(),
            &object_store::path::Path::from(format!("{root}/publications/{previous}.json")),
        )
        .await
        .unwrap();
    }
}

/// A publication takes the files of a new index segment from Lance's index
/// metadata. They are the files that storage lists, with their sizes, for an index
/// of each kind: created, appended (rows with and without values), merged, carried
/// over, appended after a compaction, built by maintenance and restored.
#[tokio::test]
#[ignore = "real writer executable on local storage; scripts/ci"]
async fn identity_write_api_records_the_index_files_that_storage_lists_on_storage() {
    let (config, root) = setup_sized(Backend::Local, 0);
    let address = free_address();
    configure(&config, &address, "open = true");
    // Maintenance runs when the test asks for it.
    let text = std::fs::read_to_string(&config).unwrap();
    std::fs::write(&config, text + "[writer.serve]\nmaintenance=false\n").unwrap();
    let settings = json!({
        "fts_positions": true,
        "attributes": {
            "name": "string", "word": "string", "tags": {"array": "string"}, "sold": "bool",
            "price": "float", "stock": "int", "seen": "datetime", "amount": "uint",
            "key": "uuid", "sizes": {"array": "int"},
        },
        "attribute_indexes": {
            "name": {"full_text": true, "ngram": true},
            "word": {"full_text": true, "analyzer": {"tokenizer": "unicode"}},
            "tags": {"full_text": true},
        },
        "vectors": {
            "image": {"dimensions": 16},
            "parts": {"dimensions": 16, "multi": true},
        },
    });
    let row = |n: usize| {
        json!({
            "id": format!("r{n}"), "text": format!("row {n}"), "vector": vector(n, 1024),
            "name": format!("name {n}"), "word": "na\u{ef}ve", "tags": ["red", "blue"],
            "sold": n == 0, "price": 1.5, "stock": n, "seen": "2026-01-02T03:04:05Z",
            "amount": n, "key": format!("00000000-0000-4000-8000-{n:012}"), "sizes": [n, 2],
            "image": vector(n + 20, 16), "parts": [vector(n + 40, 16), vector(n + 60, 16)],
        })
    };
    let bare = |n: usize| json!({"id": format!("r{n}"), "text": "bare", "vector": vector(n, 1024)});
    let writer = Writer::start(&config, &root, address).await;
    let post = async |body: Value| {
        let (status, answer) = writer.post(WRITE_KEY, "dense-fixture", &body).await;
        assert_eq!(status, 200, "{answer}");
    };
    post(json!({"settings": settings, "upserts": [row(0), row(1), row(2)]})).await;
    post(json!({"upserts": [row(3)]})).await;
    post(json!({"upserts": [bare(4)]})).await;
    let before = super::hosts::publication(&config).await.1;
    post(json!({"upserts": [row(5)], "deletes": ["r1"]})).await;
    // An index that a maintenance builds, on a column that holds no value.
    post(json!({"settings": {"attributes": {"late": "string"},
        "attribute_indexes": {"late": {"full_text": true, "ngram": true}}}}))
    .await;
    let steps = run_when_free(&config, &["writer", "maintain"]).await;
    assert!(
        ["compaction_steps", "index_merge_steps"]
            .iter()
            .all(|step| steps[step].as_u64().unwrap() > 0),
        "{steps}"
    );
    post(json!({"upserts": [row(6)]})).await;
    run_when_free(&config, &["writer", "restore", &before.publication_id]).await;
    post(json!({"upserts": [row(7), bare(8)]})).await;
    drop(writer);
    let (kinds, segments) = index_files_as_listed(&config).await;
    let expected = [
        "BTree",
        "Bitmap",
        "IVF_RQ",
        "Inverted",
        "LabelList",
        "NGram",
    ];
    assert!(kinds.iter().eq(expected), "{kinds:?}");
    assert!(segments > 100, "{segments} segments");

    // The namespace and a copy of it are verified, searched and reported.
    embed(&root, &["bare"]);
    let copy = super::namespaces::elsewhere(&config, "copy", None);
    super::namespaces::copied(&config, &copy);
    publish_keys(&copy);
    for config in [&config, &copy] {
        assert_eq!(success(config, &["writer", "verify"])["verified"], true);
        let found = hits(config, "bare");
        assert!(found.contains(&"r8".to_owned()), "{found:?}");
        let reader = super::http_reader::Reader::start_http(config, &root).await;
        let url = format!("{}/v1/namespaces/dense-fixture", reader.base);
        let answer = reader.client.get(url).bearer_auth(secret(ADMIN_KEY)).send();
        let answer: Value = answer.await.unwrap().json().await.unwrap();
        assert_eq!(answer["rows"], 7, "{answer}");
        assert_eq!(answer["unindexed"]["rows"], 0, "{answer}");
    }
    std::fs::remove_dir_all(root).unwrap();
}

/// A patch of many documents reads their stored rows a page of documents at a
/// time, not with a scan of its own for each: fewer storage reads than
/// documents, and each document has its own values and readers afterwards.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real writer on local storage; scripts/ci"]
async fn identity_write_api_patches_many_documents_in_pages_on_storage() {
    use arrow_array::{Array, cast::AsArray};
    let n = 300;
    let (config, root) = setup_sized(Backend::Local, 0);
    let address = free_address();
    configure(&config, &address, "");
    let log = root.join("objects.jsonl");
    let diagnostics = [("FYRR_OBJECT_STORE_DIAGNOSTICS", log.to_str().unwrap())];
    let writer = Writer::start_with(&config, &root, address, &diagnostics).await;
    let rows: Vec<Value> = (0..n)
        .map(|i| {
            json!({"id": format!("d{i}"), "text": format!("document {i}"), "team": "t1",
            "price": 1.0, "vector": vector(i, 1024), "readers": ["grp:allow"]})
        })
        .collect();
    let body =
        json!({"settings": {"attributes": {"team": "string", "price": "float"}}, "upserts": rows});
    assert_eq!(writer.post(ADMIN_KEY, "dense-fixture", &body).await.0, 200);
    let reads = || {
        let text = std::fs::read_to_string(&log).unwrap();
        text.lines()
            .filter(|line| line.contains("\"method\":\"GET\""))
            .count()
    };
    let before = reads();
    assert!(before > 0, "the diagnostics log holds no read");
    // Each document its own price; two of them their own readers.
    let patches: Vec<Value> = (0..n)
        .map(|i| match i {
            7 => json!({"id": "d7", "price": 7.5, "readers": ["usr:seven"]}),
            8 => json!({"id": "d8", "price": 8.5, "readers": ["usr:eight"]}),
            _ => json!({"id": format!("d{i}"), "price": i as f64 + 0.5}),
        })
        .collect();
    let (status, answer) = writer
        .post(ADMIN_KEY, "dense-fixture", &json!({"patches": patches}))
        .await;
    assert_eq!(status, 200, "{answer}");
    let gets = reads() - before;
    assert!(
        0 < gets && gets < n,
        "the patch of {n} documents made {gets} GETs"
    );
    let stored = stored(&config, "price >= 0").await;
    assert_eq!(stored.num_rows(), n);
    let ids = stored.column_by_name("root_id").unwrap().as_string::<i32>();
    let prices = stored
        .column_by_name("price")
        .unwrap()
        .as_primitive::<arrow_array::types::Float64Type>();
    let readers = stored.column_by_name("readers").unwrap().as_list::<i32>();
    let mut of = std::collections::BTreeMap::new();
    for row in 0..stored.num_rows() {
        let id = ids.value(row).to_owned();
        let at: usize = id[1..].parse().unwrap();
        assert_eq!(prices.value(row), at as f64 + 0.5, "{id}");
        let tokens = readers.value(row);
        let tokens = tokens.as_string::<i32>();
        let tokens: Vec<String> = (0..tokens.len())
            .map(|t| tokens.value(t).to_owned())
            .collect();
        of.insert(at, tokens);
    }
    assert_eq!(of[&0], of[&9], "the readers of documents not patched");
    assert!(
        of[&7] != of[&0] && of[&8] != of[&0] && of[&7] != of[&8],
        "{of:?}"
    );
}

/// A delete is never quarantined for its size: under a commit group just above the
/// request's own estimate, the delete is answered and the document is gone.
#[tokio::test]
#[ignore = "real writer executable on local storage; scripts/ci"]
async fn identity_write_api_a_delete_is_never_quarantined_for_its_size_on_storage() {
    // Large vectors make each record weigh much, so the smallest group that
    // holds a delete is above the least a group may be configured to hold.
    let vectors: String = (0..12)
        .map(|n| format!("[namespace.vectors.v{n}]\ndimensions = 8192\n"))
        .collect();
    let (config, root, writer) = started(&format!("open = false\n{vectors}")).await;
    let text = std::fs::read_to_string(&config).unwrap();
    std::fs::write(
        &config,
        text.replace_exactly(
            "[writer]\nthreads=2\n",
            "[writer]\nthreads=2\ndocument_max_bytes='64KiB'\n",
            1,
        ),
    )
    .unwrap();
    embed(&root, &["first"]);
    let readers = json!({"upserts": [{"id": "first", "text": "first", "readers": ["usr:x"]}]});
    assert_eq!(
        writer.post(WRITE_KEY, "dense-fixture", &readers).await,
        (200, json!({"upserted": 1, "deleted": 0}))
    );
    drop(writer);

    // The delete as the request checks it, and as it is written.
    let delete = |revision: Option<&str>| fyrr_core::connector::DocumentChange {
        op: fyrr_core::connector::ChangeOp::Delete,
        root_id: "first".into(),
        source_revision: revision.map(Into::into),
        revision_order: Some(i64::MAX),
        expected_prior_revision: None,
        permission_revision: None,
        readers: Vec::new(),
        containers: Vec::new(),
        metadata: None,
        attributes: Vec::new(),
        sections: Vec::new(),
    };
    let source: fyrr_core::config::SourceConfig =
        serde_json::from_value(json!({"id": "_api", "type": "api", "permissions": "sync"}))
            .unwrap();
    let mut loaded = fyrr_core::config::load(&config).unwrap().config;
    let admitted = |config: &fyrr_core::config::Config, revision| {
        let change = fyrr_writer::prepare::ContentChange::Write(Box::new(delete(revision)), None);
        fyrr_writer::prepare::check_atomic(config, &source, &[change], &[]).is_ok()
    };
    // The least group that holds the request as it is checked.
    let (mut low, mut high) = (0u64, 1 << 30);
    while low < high {
        let mid = (low + high) / 2;
        loaded.writer.commit.group_max_bytes = fyrr_core::units::ByteSize::bytes(mid);
        if admitted(&loaded, None) {
            high = mid;
        } else {
            low = mid + 1;
        }
    }
    loaded.writer.commit.group_max_bytes = fyrr_core::units::ByteSize::bytes(low);
    // The group is at the bound of the delete.
    let revision = format!("rev-{}", "0".repeat(16));
    assert!(!admitted(&loaded, Some(&revision)));

    let text = std::fs::read_to_string(&config).unwrap();
    std::fs::write(
        &config,
        text.replace_exactly(
            "[writer.commit]\n",
            &format!("[writer.commit]\ngroup_max_bytes='{low}B'\n"),
            1,
        ),
    )
    .unwrap();
    let address = free_address();
    let text = std::fs::read_to_string(&config).unwrap();
    let listen = text
        .lines()
        .find(|line| line.starts_with("listen='"))
        .unwrap()
        .to_owned();
    std::fs::write(
        &config,
        text.replace_exactly(&listen, &format!("listen='{address}'"), 1),
    )
    .unwrap();
    let writer = Writer::start(&config, &root, address).await;
    assert_eq!(
        writer
            .post(WRITE_KEY, "dense-fixture", &json!({"deletes": ["first"]}))
            .await,
        (200, json!({"upserted": 0, "deleted": 1}))
    );
    assert_eq!(
        stored(&config, "root_id = 'first'").await.num_rows(),
        0,
        "the delete is published"
    );
}

/// An upsert as the write API checks it: the request's revision is
/// `rev-` and 16 hex digits of its envelope ID, 20 bytes.
fn api_upsert(id: &str, text: &str, revision: &str) -> fyrr_writer::prepare::ContentChange {
    let change = fyrr_core::connector::DocumentChange {
        op: fyrr_core::connector::ChangeOp::Upsert,
        root_id: id.into(),
        source_revision: Some(revision.into()),
        revision_order: Some(i64::MAX),
        expected_prior_revision: None,
        permission_revision: None,
        readers: vec!["usr:x".into()],
        containers: Vec::new(),
        metadata: Some(fyrr_core::connector::DocumentMetadata {
            source_uri: id.into(),
            source_type: "api".into(),
            title: None,
            author: None,
            team: None,
            project: None,
            status: None,
            labels: Vec::new(),
            created_at: None,
            updated_at: None,
            connector_map: None,
        }),
        attributes: Vec::new(),
        sections: vec![fyrr_core::connector::Section {
            text: text.into(),
            location: None,
            readers: None,
            vector: None,
        }],
    };
    fyrr_writer::prepare::ContentChange::Write(Box::new(change), None)
}

/// A request is weighed with the revision its documents are written with, not
/// a longer one: at the least commit group that holds a document, or a request
/// whose documents each fit alone, with that revision, the write is answered
/// and stored; a byte less refuses it whole, `413 document_too_large` or
/// `413 request_too_large`.
#[tokio::test]
#[ignore = "real writer executable on local storage; scripts/ci"]
async fn identity_write_api_weighs_a_request_with_the_revision_it_writes_on_storage() {
    // Large vectors make each record weigh much, so the least group that
    // holds a document is above the least a group may be configured to hold.
    let vectors: String = (0..12)
        .map(|n| format!("[namespace.vectors.v{n}]\ndimensions = 8192\n"))
        .collect();
    let (config, root, writer) = started(&format!("open = false\n{vectors}")).await;
    drop(writer);
    let text = std::fs::read_to_string(&config).unwrap().replace_exactly(
        "[writer]\nthreads=2\n",
        "[writer]\nthreads=2\ndocument_max_bytes='64KiB'\n",
        1,
    );
    std::fs::write(&config, &text).unwrap();
    embed(&root, &["single", "batch one", "batch two"]);
    let single = [("u1", "single")];
    let batch = [("b1", "batch one"), ("b2", "batch two")];

    let source: fyrr_core::config::SourceConfig =
        serde_json::from_value(json!({"id": "_api", "type": "api", "permissions": "sync"}))
            .unwrap();
    let mut loaded = fyrr_core::config::load(&config).unwrap().config;
    let written = format!("rev-{}", "0".repeat(16));
    let placeholder = format!("rev-{}", u64::MAX);
    assert_eq!((written.len(), placeholder.len()), (20, 24));
    let mut admitted = |limit: u64, rows: &[(&str, &str)], revision: &str| {
        loaded.writer.commit.group_max_bytes = fyrr_core::units::ByteSize::bytes(limit);
        let changes: Vec<_> = rows
            .iter()
            .map(|(id, text)| api_upsert(id, text, revision))
            .collect();
        fyrr_writer::prepare::check_atomic(&loaded, &source, &changes, &[]).is_ok()
    };
    // The least group that holds `rows` as the request writes them.
    let mut least = |rows: &[(&str, &str)]| {
        let (mut low, mut high) = (0u64, 1 << 30);
        while low < high {
            let mid = (low + high) / 2;
            if admitted(mid, rows, &written) {
                high = mid;
            } else {
                low = mid + 1;
            }
        }
        // The placeholder revision would not fit it.
        assert!(!admitted(low, rows, &placeholder));
        low
    };
    let (one, two) = (least(&single), least(&batch));
    // Each document of the batch fits alone a byte below the batch's bound.
    for row in &batch {
        assert!(admitted(two - 1, &[*row], &written));
    }

    let upserts = |rows: &[(&str, &str)]| {
        json!({"upserts": rows
            .iter()
            .map(|(id, text)| json!({"id": id, "text": text, "readers": ["usr:x"]}))
            .collect::<Vec<_>>()})
    };
    for (limit, rows, answer) in [
        (
            one - 1,
            &single[..],
            (413, json!({"error": "document_too_large"})),
        ),
        (
            one,
            &single[..],
            (200, json!({"upserted": 1, "deleted": 0})),
        ),
        (
            two - 1,
            &batch[..],
            (413, json!({"error": "request_too_large"})),
        ),
        (two, &batch[..], (200, json!({"upserted": 2, "deleted": 0}))),
    ] {
        let address = free_address();
        let listen = text
            .lines()
            .find(|line| line.starts_with("listen='"))
            .unwrap()
            .to_owned();
        let limited = text
            .replace_exactly(
                "[writer.commit]\n",
                &format!("[writer.commit]\ngroup_max_bytes='{limit}B'\n"),
                1,
            )
            .replace_exactly(&listen, &format!("listen='{address}'"), 1);
        std::fs::write(&config, limited).unwrap();
        let writer = Writer::start(&config, &root, address).await;
        assert_eq!(
            writer
                .post(WRITE_KEY, "dense-fixture", &upserts(rows))
                .await,
            answer,
            "{limit}B"
        );
        drop(writer);
        // The first refusal is of the request that would create the namespace.
        if fyrr_reader::storage::optional_head(&loaded)
            .await
            .unwrap()
            .is_some()
        {
            let ids: Vec<_> = rows.iter().map(|(id, _)| format!("'{id}'")).collect();
            let held = stored(&config, &format!("root_id IN ({})", ids.join(",")))
                .await
                .num_rows();
            let expected = if answer.0 == 200 { rows.len() } else { 0 };
            assert_eq!(held, expected, "{limit}B");
        } else {
            assert_ne!(answer.0, 200, "{limit}B");
        }
    }
}

/// Every document a request writes, deletes included and those its filters
/// match, carries the request's revision: `rev-` and 16 hex digits of its
/// envelope ID, the same for all of them, and another than an earlier
/// request's.
#[tokio::test]
#[ignore = "real writer and reader executables on local storage; scripts/ci"]
async fn identity_write_api_stores_the_request_revision_on_every_document_on_storage() {
    let (config, root, writer) = started("").await;
    embed(
        &root,
        &[
            "blue shirt",
            "red hat",
            "green coat",
            "black scarf",
            "white sock",
        ],
    );
    let post = async |body: Value| writer.post(ADMIN_KEY, "dense-fixture", &body).await;
    let team = |name: &str| json!({"field": "team", "op": "eq", "value": name});
    let readers = json!(["grp:allow"]);
    assert_eq!(
        post(json!({
            "settings": {"attributes": {"team": "string", "price": "float"}},
            "upserts": [
                {"id": "a1", "text": "blue shirt", "team": "t0", "price": 1.0, "readers": readers},
                {"id": "a2", "text": "red hat", "team": "t0", "price": 2.0, "readers": readers},
                {"id": "a3", "text": "green coat", "team": "t1", "price": 3.0, "readers": readers},
                {"id": "a4", "text": "black scarf", "team": "t2", "price": 4.0, "readers": readers},
            ],
        }))
        .await,
        (200, json!({"upserted": 4, "deleted": 0}))
    );
    // The revisions of the rows of `roots`, of documents and of the markers
    // of deleted ones.
    let revisions = async |roots: &[&str]| {
        let loaded = fyrr_core::config::load(&config).unwrap();
        let head = fyrr_reader::storage::optional_head(&loaded.config)
            .await
            .unwrap()
            .unwrap();
        let dataset = fyrr_reader::storage::pinned_with(&loaded.config, &head, None)
            .await
            .unwrap();
        let roots: Vec<_> = roots.iter().map(|id| format!("'{id}'")).collect();
        let batch = dataset
            .scan()
            .filter(&format!("root_id IN ({})", roots.join(",")))
            .unwrap()
            .try_into_batch()
            .await
            .unwrap();
        let column = |name: &str| {
            batch
                .column_by_name(name)
                .unwrap()
                .as_any()
                .downcast_ref::<arrow_array::StringArray>()
                .unwrap()
                .clone()
        };
        let (ids, revisions) = (column("root_id"), column("source_revision"));
        (0..batch.num_rows())
            .map(|row| (ids.value(row).to_owned(), revisions.value(row).to_owned()))
            .collect::<Vec<_>>()
    };
    let earlier = revisions(&["a1"]).await[0].1.clone();

    assert_eq!(
        post(json!({
            "upserts": [{"id": "n1", "text": "white sock", "team": "t3", "readers": readers}],
            "patches": [{"id": "a1", "price": 9.0}],
            "deletes": ["a2"],
            "patch_where": {"filter": team("t1"), "set": {"price": 5.0}},
            "delete_where": team("t2"),
        }))
        .await
        .0,
        200
    );
    let written = revisions(&["n1", "a1", "a2", "a3", "a4"]).await;
    let roots: std::collections::BTreeSet<_> = written.iter().map(|(id, _)| id.as_str()).collect();
    assert_eq!(
        roots,
        ["a1", "a2", "a3", "a4", "n1"].into(),
        "every document, and the marker of each deleted one: {written:?}"
    );
    let revision = &written[0].1;
    assert!(
        written.iter().all(|(_, stated)| stated == revision),
        "one revision: {written:?}"
    );
    let digits = revision.strip_prefix("rev-").unwrap();
    assert!(
        digits.len() == 16 && digits.bytes().all(|b| b.is_ascii_hexdigit()),
        "rev- and 16 hex digits of the envelope ID: {revision}"
    );
    assert_ne!(revision, &earlier, "the request's own revision");
}

/// The embedding spend limit of the write API is the `writer serve` process's
/// (#922), as the reader's is: once the calls of its requests reserved
/// `limit_microusd`, a write whose texts need embedding is refused,
/// `503 embedding_spend_limit_exceeded` without `Retry-After`, until the process
/// starts again. A write that brings its vectors embeds nothing and is accepted.
#[tokio::test]
#[ignore = "real writer and reader executables on local storage; scripts/ci"]
async fn identity_write_api_shares_one_spend_limit_in_a_process_on_storage() {
    let (config, root) = setup_sized(Backend::Local, 0);
    let address = free_address();
    configure(&config, &address, "open = true");
    let text = std::fs::read_to_string(&config).unwrap();
    let limited = text.replace(
        "spend = { limit_microusd = 1000000, max_call_microusd = 10 }",
        "spend = { limit_microusd = 40, max_call_microusd = 10 }",
    );
    assert_ne!(limited, text);
    std::fs::write(&config, limited).unwrap();
    let texts: Vec<String> = (0..8).map(|n| format!("text to embed {n}")).collect();
    embed(&root, &texts.iter().map(String::as_str).collect::<Vec<_>>());
    let write = |n: usize| json!({"upserts": [{"id": format!("d{n}"), "text": texts[n]}]});
    let writer = Writer::start(&config, &root, address).await;
    // Each write would fit a limit of its own: the process's runs out.
    let mut accepted = 0;
    let refused = loop {
        assert!(accepted < 6, "the writes of a process have no common limit");
        let response = writer
            .documents("dense-fixture")
            .bearer_auth(secret(WRITE_KEY))
            .json(&write(accepted))
            .send()
            .await
            .unwrap();
        if response.status() != 200 {
            break response;
        }
        accepted += 1;
    };
    assert!(accepted >= 1, "a single write needs more than the limit");
    assert_eq!(refused.status(), 503);
    assert!(refused.headers().get("retry-after").is_none());
    let body: Value = refused.json().await.unwrap();
    assert_eq!(body, json!({"error": "embedding_spend_limit_exceeded"}));
    assert_eq!(
        writer
            .post(WRITE_KEY, "dense-fixture", &write(accepted + 1))
            .await,
        (503, json!({"error": "embedding_spend_limit_exceeded"})),
        "the limit stays used up"
    );
    // A refused write that adds an attribute publishes nothing (review of #977).
    let loaded = fyrr_core::config::load(&config).unwrap();
    let before = fyrr_reader::storage::optional_head(&loaded.config)
        .await
        .unwrap();
    let adds = json!({"upserts": [{"id": "r", "text": texts[7], "review_field": 7}]});
    assert_eq!(
        writer.post(WRITE_KEY, "dense-fixture", &adds).await,
        (503, json!({"error": "embedding_spend_limit_exceeded"}))
    );
    let after = fyrr_reader::storage::optional_head(&loaded.config)
        .await
        .unwrap();
    // The schema is the policy's; a publication of the committer may come meanwhile.
    assert_eq!(
        after.as_ref().map(|head| &head.policy),
        before.as_ref().map(|head| &head.policy),
        "the refused write published its attribute"
    );
    let supplied = json!({"upserts": [
        {"id": "v", "text": "brings its vector", "vector": vector(0, 1024), "review_field": "seven"},
    ]});
    assert_eq!(
        writer.post(WRITE_KEY, "dense-fixture", &supplied).await.0,
        200
    );
    drop(writer);
    // A process that starts again has the whole limit.
    let writer = Writer::start(&config, &root, address).await;
    assert_eq!(
        writer
            .post(WRITE_KEY, "dense-fixture", &write(accepted))
            .await
            .0,
        200
    );
}

/// A write that adds an attribute embeds its texts before it publishes it, and
/// its rows take those vectors: no provider call follows the publication, also
/// when the writer's cache (256 MiB) cannot hold them all (review of #977). It
/// makes main's calls, and a limit one call short publishes nothing.
#[tokio::test]
#[ignore = "real writer executable on local storage; scripts/ci"]
async fn identity_write_api_embeds_a_schema_change_once_whatever_its_cache_holds_on_storage() {
    // One vector more than the cache holds at 1024 dimensions.
    const TEXTS: usize = 21_846;
    let (config, root) = setup_sized(Backend::Local, 0);
    let address = free_address();
    configure(&config, &address, "open = true");
    let base = std::fs::read_to_string(&config).unwrap();
    let limited = |limit: usize| {
        let text = base.replace(
            "spend = { limit_microusd = 1000000, max_call_microusd = 10 }",
            &format!("spend = {{ limit_microusd = {limit}, max_call_microusd = 10 }}"),
        );
        assert_ne!(text, base);
        std::fs::write(&config, text).unwrap();
    };
    let texts: Vec<String> = (0..TEXTS).map(|n| format!("evicted text {n}")).collect();
    for (n, text) in texts.iter().enumerate() {
        root.embedding.insert_both(text, vector(n, 1024));
    }
    let rows: Vec<Value> = (texts.iter().enumerate())
        .map(|(n, text)| json!({"id": format!("e{n}"), "text": text, "review_field": 7}))
        .collect();
    let write = json!({ "upserts": rows });
    // Main's calls: the model check, and one per 32 texts.
    let calls = 1 + TEXTS.div_ceil(32);
    let inputs = || -> usize {
        let requests = root.embedding.state.requests.lock().unwrap();
        requests
            .iter()
            .map(|r| r["input"].as_array().unwrap().len())
            .sum()
    };
    let loaded = fyrr_core::config::load(&config).unwrap();
    // The schema is the policy's; a publication of the committer may come meanwhile.
    let policy = async || {
        let head = fyrr_reader::storage::optional_head(&loaded.config)
            .await
            .unwrap();
        head.map(|head| head.policy)
    };

    limited((calls - 1) * 10);
    let writer = Writer::start(&config, &root, address).await;
    let seed = json!({"upserts": [{"id": "seed", "text": "seed", "vector": vector(0, 1024)}]});
    assert_eq!(writer.post(WRITE_KEY, "dense-fixture", &seed).await.0, 200);
    let (before, made) = (policy().await, root.embedding.calls());
    assert_eq!(
        writer.post(WRITE_KEY, "dense-fixture", &write).await,
        (503, json!({"error": "embedding_spend_limit_exceeded"}))
    );
    assert_eq!(root.embedding.calls() - made, calls - 1, "one call short");
    assert_eq!(
        policy().await,
        before,
        "the refused write published its attribute"
    );
    drop(writer);

    // Without what the refused write left in the cache, with main's limit.
    let cache = loaded.config.embedding.local_cache.clone().unwrap();
    std::fs::remove_dir_all(&cache).unwrap();
    limited(calls * 10);
    let writer = Writer::start(&config, &root, address).await;
    let (made, embedded) = (root.embedding.calls(), inputs());
    assert_eq!(writer.post(WRITE_KEY, "dense-fixture", &write).await.0, 200);
    assert_eq!(root.embedding.calls() - made, calls, "main's calls");
    assert_eq!(inputs() - embedded, TEXTS, "every text embedded once");
}

/// A write whose texts are both sections and the source of a vector attribute,
/// beyond what the cache holds, embeds them before it publishes an attribute
/// as main would after: the sections, then the attribute, each looking at the
/// cache as it is then (review of #977). So it makes main's calls, leaves main's
/// cache, and a later write of the text main embedded again makes no call.
#[tokio::test]
#[ignore = "real writer executable on local storage; scripts/ci"]
async fn identity_write_api_embeds_ahead_step_by_step_as_main_does_on_storage() {
    // One vector more than the cache holds at 1024 dimensions.
    const TEXTS: usize = 21_846;
    let (config, root) = setup_sized(Backend::Local, 0);
    let address = free_address();
    configure(&config, &address, "open = true");
    let texts: Vec<String> = (0..TEXTS).map(|n| format!("t{n}")).collect();
    for (n, text) in texts.iter().enumerate() {
        root.embedding.insert_both(text, vector(n, 1024));
    }
    let writer = Writer::start(&config, &root, address).await;
    let settings = json!({
        "attributes": {"caption": "string"},
        "vectors": {"caption_vec": {"dimensions": 1024, "from": "caption"}},
    });
    let seed = json!({"settings": settings, "upserts": [
        {"id": "seed", "text": "seed", "vector": vector(0, 1024), "caption": "seed", "caption_vec": vector(0, 1024)},
    ]});
    assert_eq!(writer.post(WRITE_KEY, "dense-fixture", &seed).await.0, 200);
    let rows: Vec<Value> = (texts.iter().enumerate())
        .map(|(n, text)| json!({"id": format!("e{n}"), "text": text, "caption": text, "review_field": 7}))
        .collect();
    let posts = || root.embedding.state.requests.lock().unwrap().len();
    let (calls, posted) = (root.embedding.calls(), posts());
    let write = json!({ "upserts": rows });
    assert_eq!(writer.post(WRITE_KEY, "dense-fixture", &write).await.0, 200);
    // Main's calls: the model check, one per 32 sections, and one for the
    // caption the cache no longer holds when the attribute is embedded.
    let evicted = TEXTS - 21_845;
    assert_eq!(
        root.embedding.calls() - calls,
        1 + TEXTS.div_ceil(32) + evicted
    );
    assert_eq!(posts() - posted, TEXTS.div_ceil(32) + evicted);
    let again: Vec<String> = {
        let requests = root.embedding.state.requests.lock().unwrap();
        let last = requests.last().unwrap()["input"]
            .as_array()
            .unwrap()
            .clone();
        last.iter()
            .map(|text| text.as_str().unwrap().to_owned())
            .collect()
    };
    assert_eq!(again.len(), evicted, "{again:?}");
    // That caption is in the cache again, as main left it: a later write of it
    // makes no call.
    let calls = root.embedding.calls();
    let later = json!({"upserts": [{"id": "later", "text": again[0], "caption": again[0]}]});
    assert_eq!(writer.post(WRITE_KEY, "dense-fixture", &later).await.0, 200);
    assert_eq!(root.embedding.calls() - calls, 0);
}
