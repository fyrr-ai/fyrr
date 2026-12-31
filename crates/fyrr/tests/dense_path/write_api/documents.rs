//! Documents written over HTTP: upserts, patches, deletes and fetches, the
//! readers a write names, and the revision a request writes.
use super::*;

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
        fyrr_storage::optional_head(&loaded.config)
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
    let head = fyrr_storage::optional_head(&loaded.config)
        .await
        .unwrap()
        .unwrap();
    let (store, path) = fyrr_storage::namespace_store(&loaded.config).unwrap();
    let manifest: ContentManifest = fyrr_storage::read_manifest(
        store.as_ref(),
        &path,
        &head.content.as_ref().unwrap().manifest,
    )
    .await
    .unwrap();
    assert_eq!(manifest.settings.namespace.attributes.len(), 2);
    let layout = manifest.stats.documents.as_ref().unwrap();
    assert!(layout.one_record_per_document && layout.uri_is_root);
    assert_eq!(layout.single_source.as_deref(), Some("_api"));
    assert!(
        manifest
            .envelope_ids
            .iter()
            .all(|id| !head.rejected_envelope_ids.contains(id))
    );
    let dataset = fyrr_storage::pinned(&loaded.config, &head).await.unwrap();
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
    let mut reader = Mcp::open(&config);
    let fetched = body(reader.call("fetch", json!({"source_id":"_api","root_id":"a1"})));
    assert!(fetched.to_string().contains("blue shirt"));
    let by_uri = body(reader.call("fetch", json!({"uri":" a1 "})));
    assert_eq!(by_uri["documents"], fetched["documents"]);
    for lookup in [
        json!({"uri":"a2"}),
        json!({"source_id":"_api", "root_id":"a1",
            "window":{"record_id":"a2:0","revision":"other","start":0,"end":2}}),
    ] {
        assert_eq!(body(reader.call("fetch", lookup))["documents"], json!([]));
    }
    drop(reader);
    let indexes = manifest
        .indexes
        .iter()
        .map(|i| i.name.as_str())
        .collect::<Vec<_>>();
    assert!(indexes.contains(&"root_id_idx"));
    for column in ["author", "project", "updated_at", "attributes"] {
        assert!(
            manifest
                .stats
                .empty_metadata
                .as_ref()
                .unwrap()
                .proves_empty(column)
        );
        assert!(!indexes.contains(&format!("{column}_idx").as_str()));
    }
    assert!(!indexes.contains(&"source_uri_idx"));
    assert!(!indexes.contains(&"record_id_idx"));

    // A later upsert can replace the default URI and fill previously empty columns.
    let uri = "https://example.test/čaj";
    let replace = json!({"upserts":[{"id":"a1","readers":["grp:allow"],"stock":7,
        "sections":[{"text":"blue shirt"},{"text":"green coat","location":{"kind":"page","index":2}}],
        "source_uri":uri,"source_type":"page","author":"Žofie","project":"Shop",
        "updated_at":"2026-09-23T14:00:00+02:00"}]});
    assert_eq!(
        writer.post(WRITE_KEY, namespace, &replace).await,
        (200, json!({"upserted":1,"deleted":0}))
    );
    let changed = super::super::hosts::publication(&config).await.1;
    assert_eq!(
        changed.settings.namespace.attributes,
        manifest.settings.namespace.attributes
    );
    assert_metadata_indexes(&changed, false);
    assert!(changed.indexes.iter().any(|i| i.name == "record_id_idx"));
    assert_eq!(stored(&config, "stock = 7").await.num_rows(), 2);
    assert_eq!(success(&config, &["writer", "verify"])["verified"], true);
    let mut reader = Mcp::open(&config);
    let fetch = body(reader.call("fetch", json!({"uri":uri})));
    let by_id = body(reader.call("fetch", json!({"source_id":"_api","root_id":"a1"})));
    assert_eq!(fetch["documents"], by_id["documents"]);
    assert_eq!(
        body(reader.call("fetch", json!({"uri":"a1"})))["documents"],
        json!([])
    );
    let document = &fetch["documents"][0];
    assert_eq!(document["source_uri"], uri);
    assert_eq!(document["source_type"], "page");
    assert_eq!(document["updated_at"], "2026-09-23T12:00:00Z");
    for (field, op, value, other) in [
        ("author", "eq", "Žofie", "B"),
        ("project", "eq", "Shop", "Ops"),
        (
            "updated_at",
            "gte",
            "2026-09-23T12:00:00Z",
            "2026-09-23T12:00:01Z",
        ),
    ] {
        let filter = json!({"field":field,"op":op,"value":value});
        let found = body(reader.call("search", json!({"query":"blue shirt","filter":filter})));
        let hit = &found["hits"][0];
        assert_eq!(hit["root_id"], "a1", "{found}");
        assert_eq!(hit[field], value);
        assert_eq!(document[field], value);
        let filter = json!({"field":field,"op":op,"value":other});
        let excluded = body(reader.call("search", json!({"query":"blue shirt","filter":filter})));
        assert_eq!(excluded["hits"], json!([]));
    }
    drop(reader);

    for (field, value, code) in [
        ("source_uri", json!(1), "body_invalid"),
        ("source_uri", json!(""), "document_invalid"),
        ("source_uri", json!("  "), "document_invalid"),
        ("source_uri", json!("č".repeat(2049)), "document_invalid"),
        ("source_uri", json!("a\nb"), "document_invalid"),
        ("source_type", json!(" "), "document_invalid"),
        ("source_type", json!("a".repeat(513)), "document_invalid"),
        ("author", json!("a".repeat(1025)), "document_invalid"),
        ("project", json!(false), "body_invalid"),
        ("updated_at", json!("2026-09-23"), "body_invalid"),
    ] {
        let mut invalid = replace.clone();
        invalid["upserts"][0][field] = value;
        assert_eq!(
            writer.post(WRITE_KEY, namespace, &invalid).await,
            (400, json!({"error":code})),
            "{field}"
        );
    }
    for (request, code) in [
        (
            json!({"patches":[{"id":"a1","author":null}]}),
            "attribute_name_reserved",
        ),
        (
            json!({"patch_where":{"filter":{"field":"author","op":"eq","value":"Žofie"},
            "set":{"source_uri":"other"}}}),
            "attribute_undeclared",
        ),
    ] {
        assert_eq!(
            writer.post(ADMIN_KEY, namespace, &request).await,
            (400, json!({"error":code}))
        );
    }
    for sections in [
        json!([]),
        json!([{}]),
        json!([{"text":1}]),
        json!([["x"]]),
        json!([{"text":"x","unknown":1}]),
        json!([{"text":"x","location":["page"]}]),
        json!([{"text":"x","location":{"kind":"page","index":-1}}]),
        json!([{"text":"x","location":{"kind":"page","label":"č".repeat(513)}}]),
        json!([{"text":"x","readers":"usr:x"}]),
        json!([{"text":"x","readers":null}]),
        json!([{"text":"x","vector":[1]}]),
        json!([{"text":"x","vector":vec![0.0;1024]}]),
        json!([{"text":"x","vector":vector(0,1024)},{"text":"y","location":{"kind":"page"}}]),
    ] {
        let request = json!({"upserts":[{"id":"a1","sections":sections}]});
        assert_eq!(
            writer.post(WRITE_KEY, namespace, &request).await.0,
            400,
            "{request}"
        );
    }
    let text_patch = json!({"patches":[{"id":"a1","text":"red hat","vector":vector(0,1024)}]});
    assert_eq!(
        writer.post(WRITE_KEY, namespace, &text_patch).await,
        (409, json!({"error":"rejected"}))
    );
    assert_eq!(stored(&config, "stock = 7").await.num_rows(), 2);
    let sections = json!([{"text":"blue shirt"}]);
    for request in [
        json!({"upserts":[{"id":"a1","text":"blue shirt","sections":sections}]}),
        json!({"upserts":[{"id":"a1","vector":vector(0,1024),"sections":sections}]}),
        json!({"upserts":[{"id":"a1","sections":null}]}),
        json!({"upserts":[{"id":"a1","sections":sections},{"id":"b","text":"red hat","vector":vector(0,1024)}]}),
        json!({"patches":[{"id":"a1","sections":null}]}),
        json!({"patch_where":{"filter":{"field":"stock","op":"eq","value":7},"set":{"sections":sections}}}),
        json!({"settings":{"attributes":{"sections":"string"}}}),
    ] {
        assert_eq!(
            writer.post(ADMIN_KEY, namespace, &request).await.0,
            400,
            "{request}"
        );
    }
    let clear = json!({"upserts":[{"id":"a1","text":"blue shirt","sections":null,"readers":["grp:allow"],
        "source_uri":null,"source_type":null,"author":null,"project":null,"updated_at":null}]});
    assert_eq!(writer.post(WRITE_KEY, namespace, &clear).await.0, 200);
    let mut reader = Mcp::open(&config);
    assert_eq!(
        body(reader.call("fetch", json!({"uri":uri})))["documents"],
        json!([])
    );
    let reset = body(reader.call("fetch", json!({"uri":"a1"})));
    let document = &reset["documents"][0];
    assert_eq!(document["source_type"], "api");
    for field in ["author", "project", "updated_at"] {
        assert!(document[field].is_null());
    }
    drop(reader);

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
    // A row that names a member twice is refused, not written with the last,
    // also after a row that cannot be read, where the walk for repeats stops.
    // Settings that cannot be read keep their own code.
    let deep = format!("{}1{}", "[".repeat(130), "]".repeat(130));
    for (text, code) in [
        (
            r#"{"upserts":[{"id":"x","text":"green coat","text":"red hat"}]}"#.to_owned(),
            "body_invalid",
        ),
        (
            r#"{"upserts":[{"id":"x","text":"t","price":1e400},{"id":"y","text":"green coat","text":"red hat"}]}"#.to_owned(),
            "body_invalid",
        ),
        (
            r#"{"settings":{"attributes":{"price":1e400}}}"#.to_owned(),
            "settings_invalid",
        ),
        (
            format!(r#"{{"settings":{{"attributes":{deep}}}}}"#),
            "settings_invalid",
        ),
    ] {
        let response = writer
            .documents(namespace)
            .bearer_auth(secret(WRITE_KEY))
            .header("Content-Type", "application/json")
            .body(text.clone())
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 400, "{text}");
        assert_eq!(
            response.json::<Value>().await.unwrap(),
            json!({ "error": code }),
            "{text}"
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
    // The same published key expires on both listeners, without a new publication.
    let end = fyrr_core::clock::now() + chrono::Duration::minutes(5);
    let text = std::fs::read_to_string(&config).unwrap().replace_exactly(
        "roles=['read','admin']",
        &format!("roles=['read','admin','write']\nexpires_at='{end:?}'"),
        1,
    );
    // Only the publisher knows the new limits. Both services keep their files.
    let publisher = root.join("key limits.toml");
    std::fs::write(&publisher, text).unwrap();
    publish_keys(&publisher);
    let keys: fyrr_core::identity::ApiKeysArtifact = fyrr_storage::read_contract(
        store.as_ref(),
        &fyrr_storage::deployment_root(&path).join(fyrr_storage::API_KEYS_FILE),
    )
    .await
    .unwrap();
    let hash = fyrr_storage::api_key_deployment_hash(&loaded.config, &secret(RECALL_KEY)).unwrap();
    {
        let clock = fyrr_core::clock::VirtualClock::start(end - chrono::Duration::nanoseconds(1));
        assert!(keys.grant(&hash).is_some());
        clock.set(end);
        assert!(keys.grant(&hash).is_none());
    }
    let mut http = super::super::http_reader::Reader::start_http(&config, &root).await;
    let read = async || {
        http.post(
            secret(RECALL_KEY),
            "dense-fixture/aggregate",
            &json!({"aggregations":[{"op":"count"}]}),
        )
        .await
    };
    assert_eq!(read().await.0, 200);
    assert_eq!(writer.post(RECALL_KEY, namespace, &duplicate).await.0, 400);
    fyrr_core::clock::advance(Duration::from_secs(301)).unwrap();
    let refused = (401, json!({"error":"unauthorized"}));
    assert_eq!(read().await, refused);
    assert_eq!(
        writer.post(RECALL_KEY, namespace, &duplicate).await,
        refused
    );
    assert_eq!(writer.frozen(RECALL_KEY, namespace, true).await, refused);
    assert_eq!(writer.post(WRITE_KEY, namespace, &duplicate).await.0, 400);
    http.stop().await;
    let events = std::fs::read_to_string(root.join("service.stderr")).unwrap();
    assert!(!events.contains("blue shirt"), "no text in the log");
}

fn assert_metadata_indexes(manifest: &ContentManifest, single: bool) {
    let layout = manifest.stats.documents.as_ref().unwrap();
    assert_eq!(layout.one_record_per_document, single);
    assert!(!layout.uri_is_root);
    let empty = manifest.stats.empty_metadata.as_ref().unwrap();
    for column in ["author", "project", "updated_at"] {
        assert!(!empty.proves_empty(column), "{column}");
    }
    for name in [
        "source_uri_idx",
        "author_idx",
        "project_idx",
        "updated_at_idx",
    ] {
        assert!(manifest.indexes.iter().any(|i| i.name == name), "{name}");
    }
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
    let uri = "https://example.test/shared";
    let post = async |body: Value| writer.post(WRITE_KEY, "dense-fixture", &body).await;
    assert_eq!(
        post(json!({
            "settings": {"attributes": {"price": "float", "stock": "int", "count": "uint",
                "uid": "uuid", "blob": "bytes", "tags": {"array": "string"}}},
            "upserts": [
                {"id": "a1", "text": "blue shirt", "price": 12.5, "stock": 3, "readers": ["grp:allow"],
                    "source_uri": uri, "author":"A", "project":"P", "updated_at":"2026-01-01T00:00:00Z"},
                {"id": "a2", "text": "red hat", "price": 4.0, "source_uri":uri, "readers": ["usr:nobody"]},
            ],
        }))
        .await,
        (200, json!({"upserted": 2, "deleted": 0}))
    );
    assert_metadata_indexes(&super::super::hosts::publication(&config).await.1, true);
    let shared = || body(Mcp::open(&config).call("fetch", json!({"uri":uri})))["documents"].clone();
    let visible = shared();
    assert_eq!(visible.as_array().unwrap().len(), 1);
    assert_eq!(visible[0]["root_id"], "a1");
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
    let patched = shared();
    assert_eq!(patched[0]["author"], "A");
    assert_eq!(patched[0]["source_type"], "api");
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

    // The URI belongs to both documents. Each grant changes only its own document.
    assert_eq!(
        post(json!({"patches":[{"id":"a2","readers":["grp:allow"]}]}))
            .await
            .0,
        200
    );
    assert_eq!(shared().as_array().unwrap().len(), 2);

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
    let remaining = shared();
    assert_eq!(remaining.as_array().unwrap().len(), 1);
    assert_eq!(remaining[0]["root_id"], "a2");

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
    assert_eq!(
        post(json!({"settings":settings,"upserts":[{"id":"a",
        "sections":[{"text":"blue shirt","readers":[]}]}]}))
        .await,
        refused("readers_not_enforced")
    );
    let mut named = plain.clone();
    named["id"] = json!("a2");
    named["readers"] = json!(["usr:ann"]);
    assert_eq!(
        post(json!({"settings": settings, "upserts": [plain, named]})).await,
        refused("readers_not_enforced")
    );
    let loaded = fyrr_core::config::load(&config).unwrap().config;
    let head = async || fyrr_storage::optional_head(&loaded).await.unwrap();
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
    assert!(check.status.success(), "{}", report(&check));

    // Adding a source to the file cannot change an existing API table.
    let legacy = root.join("legacy.toml");
    let plain = std::fs::read_to_string(&config).unwrap();
    let (base, sources) = plain.split_once("[[sources]]").unwrap();
    let api = format!(
        "{}\n[namespace.write_api]\n",
        base.replace("dense-fixture", "legacy")
    );
    std::fs::write(&legacy, &api).unwrap();
    success(&legacy, &["writer", "namespace", "create"]);
    std::fs::write(&legacy, format!("{api}[[sources]]{sources}")).unwrap();
    for args in [vec!["writer", "sync", "allowed"], vec!["writer", "commit"]] {
        let refused = run(&legacy, &args);
        assert!(
            !refused.status.success() && report(&refused).contains("api_namespace_has_sources"),
            "{}",
            report(&refused)
        );
    }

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
        0 < gets && gets < 100,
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
        let judged = fyrr_writer::prepare::Judged::new(config, &source, delete(revision));
        let change = fyrr_writer::prepare::ContentChange::Write(judged, None);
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
fn api_upsert(
    config: &fyrr_core::config::Config,
    source: &fyrr_core::config::SourceConfig,
    id: &str,
    text: &str,
    revision: &str,
) -> fyrr_writer::prepare::ContentChange {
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
    let judged = fyrr_writer::prepare::Judged::new(config, source, change);
    fyrr_writer::prepare::ContentChange::Write(judged, None)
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
            .map(|(id, text)| api_upsert(&loaded, &source, id, text, revision))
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
        if fyrr_storage::optional_head(&loaded)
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
        let head = fyrr_storage::optional_head(&loaded.config)
            .await
            .unwrap()
            .unwrap();
        let dataset = fyrr_storage::pinned_with(&loaded.config, &head, None)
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

#[tokio::test]
#[ignore = "real writer and reader executables on local storage; scripts/ci"]
async fn private_notes_on_the_writer() {
    let (config, root) = setup_sized(Backend::Local, 0);
    let address = free_address();
    configure(&config, &address, "");
    let disabled = Writer::start(&config, &root, address).await;
    let url = format!("{}/mcp", disabled.base);
    let status = async |w: &Writer| w.client.post(&url).send().await.unwrap().status();
    assert_eq!(status(&disabled).await, 404);
    drop(disabled);
    let text = std::fs::read_to_string(&config)
        .unwrap()
        .replacen(
            "roles=['write']",
            "roles=['write','read']\nreaders=['usr:x']",
            1,
        )
        .replace(
            "roles=['write','admin']",
            "roles=['write','read']\nreaders=['usr:y']",
        );
    std::fs::write(
        &config,
        format!("{text}\n[writer.serve.notes]\nmax_bytes=12\nmax_notes=1\n"),
    )
    .unwrap();
    let writer = Writer::start(&config, &root, address).await;
    assert_eq!(status(&writer).await, 401);
    let rpc = async |key, method: &str, params: Value| {
        let request = json!({"jsonrpc":"2.0","id":1,"method":method,"params":params});
        let reply = writer
            .client
            .post(&url)
            .bearer_auth(secret(key))
            .json(&request)
            .send()
            .await
            .unwrap();
        if !reply.status().is_success() {
            return json!({"status":reply.status().as_u16()});
        }
        let answer = reply.json::<Value>().await.unwrap();
        assert_eq!(answer["id"], 1);
        answer["result"].clone()
    };
    for (method, field) in [("initialize", "serverInfo"), ("tools/list", "tools")] {
        let result = rpc(WRITE_KEY, method, json!({})).await;
        assert!(!result[field].is_null(), "{result}");
    }
    let call = async |key, name: &str, args: Value| {
        let result = rpc(key, "tools/call", json!({"name":name,"arguments":args})).await;
        if let Some(code) = result.get("status") {
            return code.to_string();
        }
        let text = result["content"][0]["text"].as_str().unwrap();
        assert_eq!(result["isError"], !matches!(text, "saved" | "removed"));
        text.to_owned()
    };
    let note = json!({"slot":1,"client":"editor","text":"žluťoučký"});
    for key in [READ_KEY, SCOPED_KEY] {
        assert_eq!(call(key, "put_note", note.clone()).await, "403");
    }
    let put = async |args| call(WRITE_KEY, "put_note", args).await;
    for field in ["readers", "groups", "source", "namespace", "added_by", "id"] {
        let mut bad = note.clone();
        bad[field] = json!("other");
        assert_eq!(put(bad).await, "invalid_arguments");
    }
    for (client, text) in [("a\nb", "x"), ("a", "")] {
        assert_eq!(
            put(json!({"slot":1,"text":text,"client":client})).await,
            "invalid_arguments"
        );
    }
    assert_eq!(put(note.clone()).await, "text_too_large");
    let file = root.join("můj soubor.txt");
    let upload = |text: &str| {
        std::fs::write(&file, text).unwrap();
        host_command(&config)
            .args(["writer", "note", "--url", &url, "1"])
            .arg(&file)
            .env("FYRR_NOTE_KEY", secret(WRITE_KEY))
            .output()
            .unwrap()
    };
    assert!(!upload("0123456789abc").status.success());
    let loaded = fyrr_core::config::load(&config).unwrap();
    assert!(
        fyrr_storage::optional_head(&loaded.config)
            .await
            .unwrap()
            .is_none()
    );
    embed(&root, &["čaj", "coffee", "other"]);
    let mut note = note;
    note["text"] = json!("čaj");
    for _ in 0..2 {
        assert_eq!(put(note.clone()).await, "saved");
    }
    note["slot"] = json!(2);
    assert_eq!(put(note).await, "note_limit");
    assert_eq!(stored(&config, "client = 'editor'").await.num_rows(), 1);
    let added_by = fyrr_storage::hash_principal(&loaded.config, "note", "usr:x").unwrap();
    let id = format!("{added_by}:1");
    let direct = writer
        .post(ADMIN_KEY, "dense-fixture", &json!({"deletes":[id]}))
        .await;
    assert_eq!(direct.0, 403);
    let other = json!({"slot":1,"client":"editor","text":"other"});
    assert_eq!(call(ADMIN_KEY, "put_note", other).await, "saved");
    let remove = async |key| call(key, "remove_note", json!({"slot":1})).await;
    assert_eq!(remove(ADMIN_KEY).await, "removed");
    assert_eq!(
        stored(&config, "searchable_text = 'čaj'").await.num_rows(),
        1
    );
    let output = upload("coffee");
    assert!(output.status.success(), "{}", report(&output));
    let filter =
        format!("added_by = '{added_by}' AND client = 'fyrr-cli' AND searchable_text = 'coffee'");
    assert_eq!(stored(&config, &filter).await.num_rows(), 1);
    let reader = super::super::http_reader::Reader::start_http(&config, &root).await;
    let catalog = reader
        .rpc(&secret(WRITE_KEY), 1, "tools/list", json!({}))
        .await
        .json::<Value>()
        .await
        .unwrap();
    let names = catalog["result"]["tools"].as_array().unwrap();
    assert!(
        names
            .iter()
            .all(|t| t["name"] != "put_note" && t["name"] != "remove_note")
    );
    for (name, args, field) in [
        (
            "fetch",
            json!({"source_id":"_api","root_id":id}),
            "documents",
        ),
        ("search", json!({"query":"coffee"}), "hits"),
    ] {
        for (key, n) in [(WRITE_KEY, 1), (ADMIN_KEY, 0)] {
            let result = body(reader.call(&secret(key), 1, name, args.clone()).await);
            assert_eq!(result[field].as_array().unwrap().len(), n, "{result}");
        }
    }
    assert_eq!(remove(WRITE_KEY).await, "removed");
    assert_eq!(stored(&config, "true").await.num_rows(), 0);
    assert!(upload("čaj").status.success());
}

#[tokio::test]
#[ignore = "real mixed writer and standalone reader on local storage; scripts/ci"]
async fn identity_write_api_mixed_inputs_on_storage() {
    use super::super::{
        hosts,
        http_reader::Reader,
        incremental_source::{input, source_roots},
        namespaces,
    };
    let refused = |file: &Path, args: &[&str], code: &str| {
        let output = run(file, args);
        assert!(
            !output.status.success() && report(&output).contains(code),
            "{}",
            report(&output)
        );
    };
    let text = "Příliš žluťoučký needle";
    for open in [true, false] {
        let (config, root) = setup_sized(Backend::Local, 0);
        let address = free_address();
        configure(&config, &address, &format!("open={open}"));
        let mut api = std::fs::read_to_string(&config)
            .unwrap()
            .replace(
                "roles=['read','admin']\nreaders=['usr:x']",
                "roles=['read','admin']\nreaders=['grp:other']",
            )
            .replace("grp:allow", "usr:x");
        api.replace_range(
            api.find("[embedding]").unwrap()..api.find("[identity]").unwrap(),
            "",
        );
        let source = format!(
            "\n[[sources]]\nid='docs'\ntype='sentinel-docs'\npermissions='sync'\nintervals={{permissions='30m',members='30m'}}\n[sources.scope]\nfixture='{}'\n",
            root.join("input.json").display()
        );
        let bare = root.join("bare.toml");
        let service = root.join("service.toml");
        let base = api.split_once("[[identity.api_keys]]").unwrap().0;
        std::fs::write(&config, format!("{base}{source}")).unwrap();
        std::fs::write(&bare, base).unwrap();

        let section = |text: &str, readers: Value| {
            json!({"text":text,"readers":readers,
            "location":{"kind":"heading","label":text}})
        };
        let mut document = json!({"id":"a","text":text,"title":"Shared","author":"A","uri":"a",
            "readers":["usr:x"],"sections":[section(text,json!(["usr:x","grp:other"])),
                section("secret",json!(["grp:other"]))]});
        let mut documents = vec![document.clone()];
        for i in 0..4 {
            documents.push(
                json!({"id":format!("page{i}"),"text":"page","uri":"a","title":"Other",
                "author":"A","readers":["usr:x"]}),
            );
        }
        let sync = |cursor: &str, docs: &[Value], kinds: &[&str]| {
            input(
                &root,
                json!({"cursor":cursor,"documents":docs,
                "users":[{"id":"x","email":"fixture@example.test"}]}),
            );
            hosts::worker_sync(&config, kinds);
            success(&config, &["writer", "commit"]);
        };
        success(&config, &["writer", "namespace", "create"]);
        if !open {
            // Recover an API-only version before the first connector sync.
            // Compare publication IDs across refusals and retries without an
            // index merge publishing a generation of its own.
            std::fs::write(
                &service,
                format!("{api}\n[writer.serve]\nmaintenance=false\n"),
            )
            .unwrap();
            let writer = Writer::start(&service, &root, address).await;
            // Without a configured provider, the first section selects
            // the default dimension, just like a single row's vector.
            let pages = json!({"upserts":[{"id":"guide","readers":["usr:x"],"sections":[
                {"text":"čaj","vector":vector(0,1024)},
                {"text":"tea","location":{"kind":"page","index":2},"vector":vector(1,1024)}
            ]}]});
            assert_eq!(
                writer.post(ADMIN_KEY, "pages", &pages).await,
                (200, json!({"upserted":1,"deleted":0}))
            );

            // One document larger than a row, with the last passage visible
            // only to a reader of both that passage and the document.
            let prose = "Čaj a káva.\n".repeat(1150);
            let pages = |count| {
                (0..count)
                    .map(|index| json!({"text":prose,"location":{"kind":"page","index":index}}))
                    .collect::<Vec<_>>()
            };
            let mut sections = pages(66);
            sections.push(section("afterword", json!(["usr:x", "grp:other"])));
            let mut book = json!({"id":"a","edition":1,"readers":["usr:x"],"sections":sections});
            assert_eq!(
                writer
                    .post(ADMIN_KEY, "books", &json!({"upserts":[book]}))
                    .await,
                (413, json!({"error":"row_too_large"}))
            );
            let seed = json!({"settings":{"attributes":{"edition":"int"}},
                "upserts":[{"id":"a","text":"first","readers":["usr:x"]}]});
            assert_eq!(writer.post(ADMIN_KEY, "books", &seed).await.0, 200);
            let key = async || super::lost_answers::write_key_for(&writer, "books").await;
            assert_eq!(
                writer
                    .post(
                        ADMIN_KEY,
                        "books",
                        &json!({"idempotency_key":key().await,"upserts":[book]})
                    )
                    .await,
                (200, json!({"upserted":1,"deleted":0}))
            );
            let books = root.join("books.toml");
            std::fs::write(
                &books,
                api.replace_exactly("name = \"dense-fixture\"", "name = \"books\"", 1),
            )
            .unwrap();
            let post = async |request: Value| {
                let (status, answer) = writer.post(ADMIN_KEY, "books", &request).await;
                assert_eq!(status, 200, "{answer}");
                answer
            };
            let revision = async |edition| {
                let rows = stored(&books, &format!("edition = {edition}")).await;
                assert_eq!(rows.num_rows(), sections.len());
                let revisions = rows
                    .column_by_name("source_revision")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<arrow_array::StringArray>()
                    .unwrap();
                let first = revisions.value(0);
                assert!(revisions.iter().all(|value| value == Some(first)));
                first.to_owned()
            };
            let first = revision(1).await;
            let reader = Reader::start_http(&books, &root).await;
            let read = async |key, path: &str, mut request: Value| {
                request["consistency"] = json!("strong");
                let (status, answer) = reader
                    .post(secret(key), &format!("books/{path}"), &request)
                    .await;
                assert_eq!(status, 200, "{answer}");
                answer
            };
            let by_id = json!({"source_id":"_api","root_id":"a"});
            let query = json!({"query":"afterword"});
            let found = read(READ_KEY, "query", query.clone()).await;
            assert_eq!(found["hits"][0]["root_id"], "a");
            assert_eq!(read(RECALL_KEY, "query", query).await["hits"], json!([]));
            assert_eq!(
                read(RECALL_KEY, "fetch", by_id.clone()).await["documents"],
                json!([])
            );

            let before = hosts::publication(&books).await.1.publication_id;
            let mut invalid = book.clone();
            invalid["id"] = json!("b");
            invalid["sections"][0]["text"] = json!("x".repeat(16385));
            for (bad, code) in [
                (invalid, "text_too_large"),
                (
                    json!({"id":"b","sections":[{"text":"x","vector":vec![0;524288]}]}),
                    "row_too_large",
                ),
                (json!({"id":"b","text":"x".repeat(1<<20)}), "row_too_large"),
                (
                    json!({"id":"b","sections":[{"text":"x","location":{"kind":"page","label":"z".repeat(1<<20)}}]}),
                    "row_too_large",
                ),
                (
                    json!({"id":"b","sections":pages(522)}),
                    "document_too_large",
                ),
            ] {
                let request = json!({"idempotency_key":key().await,"upserts":[{"id":"a","text":"replacement"},bad]});
                assert_eq!(
                    writer.post(ADMIN_KEY, "books", &request).await,
                    (413, json!({"error":code}))
                );
                assert_eq!(hosts::publication(&books).await.1.publication_id, before);
            }
            book["edition"] = json!(2);
            let retry = json!({"upserts":[book],"idempotency_key":key().await});
            assert_eq!(post(retry.clone()).await["upserted"], 1);
            let updated = hosts::publication(&books).await.1.publication_id;
            assert_ne!(first, revision(2).await);
            assert_eq!(post(retry).await["upserted"], 1);
            assert_eq!(hosts::publication(&books).await.1.publication_id, updated);
            assert_eq!(post(json!({"deletes":["a"]})).await["deleted"], 1);
            assert_eq!(read(READ_KEY, "fetch", by_id).await["documents"], json!([]));
            drop(reader);

            for text in ["first", "next"] {
                let request = json!({"upserts":[{"id":"seed","text":text,"readers":["usr:x"]}]});
                assert_eq!(
                    writer.post(ADMIN_KEY, "dense-fixture", &request).await.0,
                    200
                );
            }
            drop(writer);
            let head = hosts::publication(&config).await.0;
            std::fs::remove_file(storage(&config).join(head.content.unwrap().manifest)).unwrap();
            success(&config, &["writer", "restore", "--missing-head"]);
        }
        std::fs::write(&service, format!("{api}{source}")).unwrap();
        sync(
            "1",
            &documents,
            &["docs", "--kind", "content", "--kind", "members"],
        );
        let first = hosts::publication(&config).await.1;
        refused(
            &bare,
            &["writer", "restore", &first.publication_id],
            "restore_unsupported",
        );
        let who = ["writer", "explain", "--person", "fixture-subject"];
        let explain = success(
            &bare,
            &[&who[..], &["--source", "docs", "--root-id", "a"]].concat(),
        );
        assert_eq!(explain["reason"], "visible", "{explain}");

        // Check the first publication before a permissions sync can rewrite it.
        publish_keys(&service);
        let committed = run_with(
            &service,
            &["writer", "commit"],
            &[
                ("FYRR_TEST_READ_KEY", &secret(READ_KEY)),
                ("FYRR_TEST_RECALL_KEY", &secret(RECALL_KEY)),
            ],
        );
        assert!(committed.status.success(), "{}", report(&committed));
        let reader = Reader::start_http(&service, &root).await;
        let read = async |key, path: &str, mut request: Value| {
            request["consistency"] = json!("strong");
            let (status, answer) = reader
                .post(secret(key), &format!("dense-fixture/{path}"), &request)
                .await;
            assert_eq!(status, 200, "{answer}");
            answer
        };
        let by_id = |source: &str| json!({"source_id":source,"root_id":"a"});
        let fetch =
            async |source: &str| read(READ_KEY, "fetch", by_id(source)).await["documents"].clone();
        let connector = fetch("docs").await;
        assert_eq!(connector[0]["records"].as_array().unwrap().len(), 1);
        assert_eq!(
            read(RECALL_KEY, "fetch", by_id("docs")).await["documents"],
            json!([])
        );
        let writer = Writer::start(&service, &root, address).await;
        let post = async |request: Value| {
            let (status, answer) = writer.post(ADMIN_KEY, "dense-fixture", &request).await;
            assert_eq!(status, 200, "{answer}");
            answer
        };
        let mut row = json!({"id":"a","text":text,"title":"Shared"});
        if !open {
            row["readers"] = json!(["usr:x"]);
            row.as_object_mut().unwrap().remove("text");
            row["sections"] = document["sections"].clone();
        }
        let upsert = json!({"upserts":[row]});
        let keyed = json!({"upserts":[row],"idempotency_key":super::lost_answers::write_key(&writer).await});
        assert_eq!(post(keyed.clone()).await["upserted"], 1);
        let published = hosts::publication(&config).await.1;
        assert_eq!(post(keyed).await["upserted"], 1);
        assert_eq!(
            hosts::publication(&config).await.1.publication_id,
            published.publication_id
        );
        let title = json!({"field":"title","op":"eq","value":"Shared"});
        let count = json!({"filter":title,"aggregations":[{"op":"count"}]});
        let query = json!({"query":"needle","filter":title,"fields":{"scores":true}});
        let found = read(READ_KEY, "query", query).await;
        let hits = found["hits"].as_array().unwrap();
        assert_eq!(hits.len(), 2, "{found}");
        assert_ne!(hits[0]["source_id"], hits[1]["source_id"]);
        assert!(hits[0]["score"].as_f64().unwrap() >= hits[1]["score"].as_f64().unwrap());
        assert!(hits[0]["lexical_score"].is_number());
        assert_eq!(hits[0]["lexical_score"], hits[1]["lexical_score"]);
        for hit in hits {
            assert_eq!(hit["root_id"], "a");
            let window = json!({"record_id":hit["record_id"],"revision":hit["revision"],
                "start":hit["excerpt"]["start"],"end":hit["excerpt"]["end"]});
            let args = json!({"source_id":hit["source_id"],"root_id":"a","window":window});
            let fetched = body(reader.call(&secret(READ_KEY), 1, "fetch", args).await);
            assert_eq!(
                fetched["documents"][0]["records"][0]["text"], text,
                "{fetched}"
            );
        }
        let page = read(READ_KEY, "fetch", json!({"uri":"a"})).await;
        let next = read(READ_KEY, "fetch", json!({"cursor":page["next_cursor"]})).await;
        assert_eq!(page["documents"].as_array().unwrap().len(), 5);
        assert_eq!(next["documents"].as_array().unwrap().len(), 1);
        for (key, expected) in [(READ_KEY, 2), (RECALL_KEY, u64::from(open))] {
            let result = read(key, "aggregate", count.clone()).await;
            assert_eq!(result["groups"][0]["values"][0], expected);
        }
        let other = read(RECALL_KEY, "query", json!({"query":"needle secret"})).await;
        let visible = other["hits"].as_array().unwrap();
        assert_eq!(visible.len(), usize::from(open), "{other}");
        assert!(visible.iter().all(|hit| hit["source_id"] == "_api"));

        let before = fetch("_api").await;
        if !open {
            let records = &before[0]["records"];
            assert_eq!(records.as_array().unwrap().len(), 1);
            assert_eq!(
                records[0]["record_id"],
                connector[0]["records"][0]["record_id"]
            );
            // Both writes change all records, but a document grant cannot
            // override a section's list. The filter counts documents.
            let both = json!(["usr:x", "grp:other"]);
            let patch = json!({"patches":[{"id":"a","title":"Both","readers":both}]});
            assert_eq!(post(patch).await["patched"], 1);
            assert_eq!(stored(&config, "title = 'Both'").await.num_rows(), 2);
            assert_eq!(
                fetch("_api").await[0]["records"].as_array().unwrap().len(),
                1
            );
            let other = read(RECALL_KEY, "fetch", by_id("_api")).await;
            assert_eq!(
                other["documents"][0]["records"].as_array().unwrap().len(),
                2
            );
            let patch = json!({"patch_where":{"filter":{"field":"title","op":"eq","value":"Both"},
                "set":{"readers":["usr:x"],"title":"Shared"}}});
            assert_eq!(post(patch).await["patch_where_matched"], 1);
            assert_eq!(stored(&config, "title = 'Shared'").await.num_rows(), 2);
            assert_eq!(
                read(RECALL_KEY, "fetch", by_id("_api")).await["documents"],
                json!([])
            );
            assert_eq!(fetch("_api").await[0]["records"], *records);
        }
        row.as_object_mut().unwrap().remove("sections");
        row["text"] = json!("updated needle");
        row["amount"] = json!(42);
        post(json!({"upserts":[row]})).await;
        let patch = json!({"patches":[{"id":"a","title":"Updated"}]});
        assert_eq!(post(patch).await["patched"], 1);
        let conditional = json!({"deletes":["a"],"conditions":{"a":title}});
        assert_eq!(post(conditional).await["skipped"], 1);
        let filtered = json!({"patch_where":{"filter":title,"set":{"title":"Bad"}}});
        assert_eq!(post(filtered).await["patch_where_matched"], 0);
        let delete = post(json!({"delete_where":title})).await;
        assert_eq!(delete["delete_where_matched"], 0);
        assert_ne!(
            fetch("_api").await[0]["records"][0]["revision"],
            before[0]["records"][0]["revision"]
        );
        if !open {
            post(json!({"patches":[{"id":"a","readers":["grp:other"]}]})).await;
            assert_eq!(fetch("_api").await, json!([]));
            assert_eq!(
                read(RECALL_KEY, "fetch", by_id("docs")).await["documents"],
                json!([])
            );
        }
        assert_eq!(post(json!({"deletes":["a"]})).await["deleted"], 1);
        assert_eq!(fetch("docs").await, connector);
        post(upsert.clone()).await;
        let kept = fetch("_api").await;
        drop(writer);
        drop(reader);

        let documents = |path: &Path, source: &str| {
            body(Mcp::open(path).call("fetch", by_id(source)))["documents"].clone()
        };
        let recovered = |name| {
            let copy = namespaces::elsewhere(&config, name, None);
            namespaces::copied(&config, &copy);
            assert_eq!(documents(&copy, "docs"), json!([]));
            assert_eq!(documents(&copy, "_api"), kept);
            assert_eq!(success(&copy, &["writer", "verify"])["verified"], true);
            success(
                &copy,
                &["writer", "namespace", "recovery", "accept-backup-rights"],
            );
            assert_eq!(documents(&copy, "docs"), connector);
            assert_eq!(documents(&copy, "_api"), kept);
            copy
        };
        let purged = recovered("purge-api");
        let stored = source_roots(&purged, "_api").await;
        for changed in [true, false] {
            let result = success(&purged, &["writer", "source", "retire", "_api"]);
            assert_eq!(
                result,
                json!({"source_id":"_api","retired":true,"changed":changed})
            );
            assert_eq!(documents(&purged, "_api"), json!([]));
            assert_eq!(source_roots(&purged, "_api").await, stored);
            assert_eq!(documents(&purged, "docs"), connector);
        }
        success(&purged, &["writer", "source", "purge", "_api", "--confirm"]);
        assert!(source_roots(&purged, "_api").await.is_empty());
        assert_eq!(documents(&purged, "docs"), connector);
        assert_eq!(success(&purged, &["writer", "verify"])["verified"], true);

        let copy = recovered("copy");
        input(&root, json!({"cursor":"2","documents":[]}));
        hosts::worker_sync(&copy, &["docs", "--kind", "reconcile"]);
        success(&copy, &["writer", "commit"]);
        assert!(source_roots(&copy, "docs").await.is_empty());
        assert_eq!(documents(&copy, "_api"), kept);
        document["revision"] = json!("r2");
        document["title"] = json!("Revised");
        document["sections"][1] = section("second", json!(["usr:x"]));
        sync(
            "2",
            std::slice::from_ref(&document),
            &["docs", "--kind", "content"],
        );
        let revised = documents(&bare, "docs");
        assert_eq!(revised[0]["title"], "Revised", "{revised}");
        assert_eq!(
            revised[0]["records"].as_array().unwrap().len(),
            2,
            "{revised}"
        );
        document["readers"] = json!([]);
        document["permission_revision"] = json!("p2");
        sync("3", &[document], &["docs", "--kind", "permissions"]);
        assert_eq!(documents(&bare, "docs"), json!([]));
        assert_eq!(documents(&bare, "_api"), kept);
        success(&config, &["writer", "source", "retire", "docs"]);
        refused(
            &config,
            &["writer", "sync", "docs", "--kind", "content"],
            "source_retired",
        );
        assert_eq!(documents(&bare, "_api"), kept);
        success(&config, &["writer", "source", "purge", "docs", "--confirm"]);
        assert!(source_roots(&config, "docs").await.is_empty());
        assert_eq!(success(&config, &["writer", "verify"])["verified"], true);
        assert_eq!(documents(&bare, "_api"), kept);
        let writer = Writer::start(&service, &root, address).await;
        assert_eq!(
            writer.post(ADMIN_KEY, "dense-fixture", &upsert).await.0,
            200
        );
        assert_eq!(
            body(Mcp::open(&bare).call("search", json!({"query":"needle"})))["hits"][0]["source_id"],
            "_api"
        );
    }
}
