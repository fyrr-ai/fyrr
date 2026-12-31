//! Repository artifact generation used only by the drift tests.

use schemars::generate::{Contract as SchemaContract, SchemaGenerator, SchemaSettings};
use schemars::{JsonSchema, Schema};
use serde_json::{Value, json};

use fyrr_core::connector::document_changes_arrow_schema;
use fyrr_core::directory::DirectorySnapshot;
use fyrr_core::envelope::{EmbeddingIdentity, RejectionMarker};
use fyrr_core::http_api::{
    AggregateRequest, DeleteNamespaceRequest, DeleteNamespaceResponse, ErrorBody, FetchRequest,
    NamespaceList, NamespaceReport, PatchNamespaceRequest, PatchNamespaceResponse, QueryRequest,
    RecallRequest, WriteRequest, WriteResponse,
};
use fyrr_core::limits::mcp::MAX_HIGHLIGHTS;
use fyrr_core::mcp::{
    AggregateOutput, FetchOutput, MCP_CONTRACT_VERSION, RecallOutput, SearchDiagnostics,
    SearchOutput, ToolError, error_codes, tools_list,
};
use fyrr_core::provider::SDK_SERIES;
use fyrr_core::publication::{ContentManifest, HistoryCut, PolicyArtifact};
use fyrr_core::schemas::{config_schema, filter_scalar, filter_value};
use fyrr_core::version::Contract;

/// One generated file and its path relative to the repository root.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct GeneratedFile {
    pub path: String,
    pub contents: String,
}

fn pretty(value: &Value) -> String {
    let mut text = serde_json::to_string_pretty(value)
        .unwrap_or_else(|error| unreachable!("JSON values serialize: {error}"));
    text.push('\n');
    text
}

fn schema<T: JsonSchema>() -> Value {
    SchemaSettings::draft2020_12()
        .into_generator()
        .into_root_schema_for::<T>()
        .to_value()
}

/// A contract schema carries its version as `x-fyrr-schema-version`.
fn contract_schema<T: Contract + JsonSchema>() -> Value {
    let mut value = schema::<T>();
    if let Some(object) = value.as_object_mut() {
        object.insert("x-fyrr-contract".into(), T::NAME.into());
        object.insert(
            "x-fyrr-schema-version".into(),
            T::VERSION.to_string().into(),
        );
    }
    value
}

fn api_generator(contract: SchemaContract) -> SchemaGenerator {
    let mut settings = SchemaSettings::draft2020_12();
    settings.meta_schema = None;
    settings.definitions_path = "/components/schemas".into();
    settings.contract = contract;
    settings.into_generator()
}

fn json_body(schema: impl serde::Serialize, description: &str) -> Value {
    json!({"description": description, "content": {"application/json": {"schema": schema}}})
}

/// One operation of the HTTP API: a request body schema (if it has one) and
/// the schema of its `200` answer. Every other answer is the error response
/// `error`, a name in `components.responses`.
fn operation(
    tag: &str,
    summary: &str,
    role: &str,
    error: &str,
    request: Option<Schema>,
    answer: Schema,
) -> Value {
    let mut operation = json!({
        "tags": [tag],
        "summary": summary,
        "description": format!("Needs {role}."),
        "parameters": [{"$ref": "#/components/parameters/namespace"}],
        "responses": {
            "200": json_body(answer, "The answer."),
            "default": {"$ref": format!("#/components/responses/{error}")},
        },
    });
    if let Some(schema) = request {
        let mut body = json_body(schema, "The request body.");
        body["required"] = true.into();
        operation["requestBody"] = body;
    }
    operation
}

/// The wire grammar of comparison values is narrower than serde_json::Value.
/// Reuse the derived field name, operators and recursive groups for writes,
/// where a comparison may also name a value of the incoming row.
fn filter_schemas(schemas: &mut serde_json::Map<String, Value>) {
    schemas.insert("FilterScalar".into(), filter_scalar());
    let scalar = json!({"$ref":"#/components/schemas/FilterScalar"});
    schemas.insert("FilterValue".into(), filter_value(&scalar));
    let comparison = schemas.get_mut("Comparison").unwrap();
    let value = json!({"$ref":"#/components/schemas/FilterValue"});
    comparison["properties"]["value"] = value.clone();
    let mut write = comparison.clone();
    let row = json!({
        "type":"object", "additionalProperties":false,
        "properties":{"row":comparison["properties"]["field"]}, "required":["row"]
    });
    schemas.insert("RowReference".into(), row);
    write["properties"]["value"] =
        json!({"anyOf":[value, {"$ref":"#/components/schemas/RowReference"}]});
    schemas.insert("WriteComparison".into(), write);

    let mut condition = schemas["Filter"].clone();
    let reference = json!({"$ref":"#/components/schemas/WriteCondition"});
    for variant in condition["anyOf"].as_array_mut().unwrap() {
        if variant["$ref"] == "#/components/schemas/Comparison" {
            *variant = json!({"$ref":"#/components/schemas/WriteComparison"});
        } else {
            for child in variant["properties"].as_object_mut().unwrap().values_mut() {
                if child["type"] == "array" {
                    child["items"] = reference.clone();
                } else {
                    *child = reference.clone();
                }
            }
        }
    }
    condition["description"] =
        "A filter whose comparisons may refer to an incoming row attribute.".into();
    schemas.insert("WriteCondition".into(), condition);
    schemas.get_mut("WriteRequest").unwrap()["properties"]["conditions"]["additionalProperties"] =
        reference;
}

/// The OpenAPI 3.1 description of the HTTP API of the reader and the writer:
/// the `/v1/` routes, with their bodies from the Rust request and response
/// types.
fn openapi() -> Value {
    let mut requests = api_generator(SchemaContract::Deserialize);
    let mut answers = api_generator(SchemaContract::Serialize);
    let mut list = operation(
        "reader",
        "List the namespaces the key may act in",
        "an API key with the `admin` or `list` role",
        "Error",
        None,
        answers.subschema_for::<NamespaceList>(),
    );
    list["parameters"] = json!([{
        "name": "prefix", "in": "query", "required": false,
        "description": "Keeps the names that start with it.",
        "schema": {"type": "string", "maxLength": 63, "pattern": "^[a-z0-9-]+$"},
    }, {
        "name": "page_size", "in": "query", "required": false,
        "description": "Return one bounded page in storage order. Omit for a sorted listing of up to 10,000 names.",
        "schema": {"type": "integer", "minimum": 1, "maximum": 1000},
    }, {
        "name": "cursor", "in": "query", "required": false,
        "description": "The previous next_cursor. Repeat page_size and prefix with the same API key.",
        "schema": {"type": "string", "minLength": 1, "maxLength": 4096},
    }]);
    let mut prewarm = operation(
        "reader",
        "Open and warm the namespace in the background, ahead of its first query",
        "an API key with the `read` role, or an OIDC user",
        "Error",
        None,
        Schema::default(),
    );
    prewarm["requestBody"] = json_body(
        json!({"type": "object", "additionalProperties": false}),
        "No arguments: an empty object, or no body.",
    );
    prewarm["responses"]["202"] = json!({"description": "Started, or already in progress."});
    prewarm["responses"]
        .as_object_mut()
        .expect("responses is an object")
        .remove("200");
    let paths = json!({
        "/metrics": {"get": {
            "tags": ["reader", "writer"],
            "summary": "Prometheus metrics of the reader or the writer",
            "description": "Served only on the extra listener of `reader.http.metrics_listen` or \
                `writer.serve.metrics_listen`, with no credential. No label or value carries a \
                namespace name, an identity, a query or document text.",
            "security": [],
            "responses": {"200": {
                "description": "The Prometheus text format, version 0.0.4.",
                "content": {"text/plain": {"schema": {"type": "string"}}},
            }},
        }},
        "/v1/namespaces": {"get": list},
        "/v1/namespaces/{namespace}": {
            "get": operation(
                "reader",
                "Report a namespace's schema, settings, size and index state",
                "an API key with the `admin` or `list` role",
                "Error",
                None,
                answers.subschema_for::<NamespaceReport>(),
            ),
            "patch": operation(
                "writer",
                "Freeze a namespace or thaw it",
                "an API key with the `admin` role",
                "Error",
                Some(requests.subschema_for::<PatchNamespaceRequest>()),
                answers.subschema_for::<PatchNamespaceResponse>(),
            ),
            "delete": operation(
                "writer",
                "Delete a namespace and its data",
                "an API key with the `admin` role",
                "Error",
                Some(requests.subschema_for::<DeleteNamespaceRequest>()),
                answers.subschema_for::<DeleteNamespaceResponse>(),
            ),
        },
        "/v1/namespaces/{namespace}/query": {"post": operation(
            "reader",
            "Search the namespace: the `search` tool as JSON",
            "an API key with the `read` role, or an OIDC user. Diagnostics require an API key with both `admin` and `read`",
            "Error",
            Some(requests.subschema_for::<QueryRequest>()),
            answers.subschema_for::<SearchOutput>(),
        )},
        "/v1/namespaces/{namespace}/fetch": {"post": operation(
            "reader",
            "Fetch documents of the namespace: the `fetch` tool as JSON",
            "an API key with the `read` role, or an OIDC user",
            "Error",
            Some(requests.subschema_for::<FetchRequest>()),
            answers.subschema_for::<FetchOutput>(),
        )},
        "/v1/namespaces/{namespace}/aggregate": {"post": operation(
            "reader",
            "Aggregate the documents the key may read: count, sum, average, minimum and maximum, optionally per group",
            "an API key with the `read` role, or an OIDC user",
            "Error",
            Some(requests.subschema_for::<AggregateRequest>()),
            answers.subschema_for::<AggregateOutput>(),
        )},
        "/v1/namespaces/{namespace}/recall": {"post": operation(
            "reader",
            "Measure how closely the vector index agrees with an exact search, over stored vectors the key may read",
            "an API key with the `admin` and the `read` role",
            "Error",
            Some(requests.subschema_for::<RecallRequest>()),
            answers.subschema_for::<RecallOutput>(),
        )},
        "/v1/namespaces/{namespace}/prewarm": {"post": prewarm},
        "/v1/namespaces/{namespace}/write-key": {"post": operation(
            "writer",
            "Issue a single-use key for a retryable document write",
            "an API key with the `write` role",
            "Error",
            None,
            answers.subschema_for::<fyrr_core::http_api::WriteKey>(),
        )},
        "/v1/namespaces/{namespace}/documents": {"post": operation(
            "writer",
            "Upsert, patch and delete documents, all or none; or change the schema",
            "an API key with the `write` role. `conditions`, `delete_where` and `patch_where` require an API key with both `admin` and `write`",
            "Error",
            Some(requests.subschema_for::<WriteRequest>()),
            answers.subschema_for::<WriteResponse>(),
        )},
    });
    let error = answers.subschema_for::<ErrorBody>();
    let mut schemas = requests.take_definitions(false);
    filter_schemas(&mut schemas);
    // The HTTP input is closed and bounded more tightly than a connector batch.
    use fyrr_core::limits::{
        MAX_ID_BYTES, MAX_METADATA_VALUE_BYTES, MAX_READER_REF_BYTES, MAX_READERS,
        write::MAX_TEXT_BYTES,
    };
    let section = schemas.get_mut("Section").unwrap();
    section["additionalProperties"] = false.into();
    section["properties"]["text"]["minLength"] = 1.into();
    section["properties"]["text"]["maxLength"] = MAX_TEXT_BYTES.into();
    let readers = &mut section["properties"]["readers"];
    readers["type"] = "array".into();
    readers["description"] = "Only readers also named on the document. Omit to inherit its readers. Refused in open namespaces.".into();
    readers["maxItems"] = MAX_READERS.into();
    readers["items"]["maxLength"] = MAX_READER_REF_BYTES.into();
    let location = schemas.get_mut("Location").unwrap();
    location["additionalProperties"] = false.into();
    for (field, max) in [("kind", MAX_ID_BYTES), ("label", MAX_METADATA_VALUE_BYTES)] {
        location["properties"][field]["minLength"] = 1.into();
        location["properties"][field]["maxLength"] = max.into();
    }
    // The reader counts every bounded string of a request in bytes
    // (`bounded_text`), as `tools/list` states it.
    schemas.values_mut().for_each(length_in_bytes);
    let snippet = answers.subschema_for::<fyrr_core::mcp::Snippet>();
    let diagnostics = answers.subschema_for::<SearchDiagnostics>();
    // A report covers both stored formats. Only a keyword-only namespace
    // returns null, and the field is required in both.
    let embedding = answers.subschema_for::<Option<EmbeddingIdentity>>();
    schemas.extend(answers.take_definitions(false));
    schemas.get_mut("NamespaceSettings").unwrap()["properties"]["embedding"] = json!(embedding);
    schemas.get_mut("Telemetry").unwrap()["properties"]["diagnostics"] = json!(diagnostics);
    // The query route also answers what `fields` asks for. The MCP schema of a
    // hit leaves these out (`schemars(skip)`) to keep `tools/list` small.
    let hit = schemas
        .get_mut("SearchHit")
        .and_then(|hit| hit.get_mut("properties"))
        .and_then(Value::as_object_mut)
        .expect("SearchHit has properties");
    for (name, schema) in [
        ("snippet", json!(snippet)),
        (
            "attributes",
            json!({"type": "object", "description": "Typed attributes and vector asked for in `fields`."}),
        ),
        (
            "lexical_score",
            json!({"type": "number", "description": "Raw lexical score, with `fields.scores`; absent when the lexical lane did not find the hit."}),
        ),
        (
            "distance",
            json!({"type": "number", "description": "Raw vector distance, with `fields.scores`; absent when the dense lane did not find the hit."}),
        ),
    ] {
        assert!(
            hit.insert(name.into(), schema).is_none(),
            "SearchHit already describes {name}: drop it from this list"
        );
    }
    let excerpt = schemas
        .get_mut("Excerpt")
        .and_then(|excerpt| excerpt.get_mut("properties"))
        .and_then(Value::as_object_mut)
        .expect("Excerpt has properties");
    assert!(
        excerpt
            .insert(
                "highlights".into(),
                json!({
                    "type": "array",
                    "maxItems": MAX_HIGHLIGHTS,
                    "items": {
                        "type": "array",
                        "items": {"type": "integer", "format": "uint32", "minimum": 0},
                        "minItems": 2,
                        "maxItems": 2,
                    },
                    "description": "With `fields.highlights`: the `[start, end)` ranges of the tokens that match the query, as the index analyzer cuts and reduces them, in the codepoints `start` and `end` count.",
                }),
            )
            .is_none(),
        "Excerpt already describes highlights: drop it from this list"
    );
    json!({
        "openapi": "3.1.0",
        "info": {
            "title": "fyrr HTTP API",
            "version": "4.3",
            "description": format!("The /v1/ routes of the reader (query, fetch, aggregate, recall, prewarm, report, list) and of \
                the writer (documents, write-key, freeze, delete), and `/metrics` of the optional metrics listener. The query and fetch bodies follow \
                MCP contract {MCP_CONTRACT_VERSION}."),
        },
        "tags": [{"name": "reader"}, {"name": "writer"}],
        "security": [{"bearer": []}],
        "paths": paths,
        "components": {
            "securitySchemes": {"bearer": {"type": "http", "scheme": "bearer"}},
            "parameters": {"namespace": {
                "name": "namespace", "in": "path", "required": true,
                "schema": {"type": "string", "maxLength": 63, "pattern": "^[a-z0-9][a-z0-9-]*$"},
            }},
            "responses": {
                "Error": json_body(
                    error,
                    "An error: an HTTP status and `{\"error\":\"<code>\"}`; docs/http-api.md lists the codes.",
                ),
            },
            "schemas": schemas,
        },
    })
}

/// States each `maxLength` of `schema` as `x-maxUtf8Bytes` too.
fn length_in_bytes(schema: &mut Value) {
    match schema {
        Value::Object(object) => {
            if let Some(max) = object.get("maxLength").cloned() {
                object.insert("x-maxUtf8Bytes".into(), max);
            }
            object.values_mut().for_each(length_in_bytes);
        }
        Value::Array(items) => items.iter_mut().for_each(length_in_bytes),
        _ => {}
    }
}

/// Sorts object keys recursively: Arrow metadata is a hash map, and the
/// committed copy must not depend on its iteration order.
fn sort_keys(value: &mut Value) {
    match value {
        Value::Object(object) => {
            object.sort_keys();
            object.values_mut().for_each(sort_keys);
        }
        Value::Array(items) => items.iter_mut().for_each(sort_keys),
        _ => {}
    }
}

/// The schema of a stored contract at `schemas/<name>.schema.json`.
///
/// The provider schema also names the SDK series this build loads. Multi-major
/// contracts (`content-manifest`, `policy-artifact`) express their vectorless
/// and hidden-document majors inline via JSON Schema `allOf`/`if`/`then` so one
/// file validates every accepted major version.
pub(super) fn schema_file<T: Contract + JsonSchema>() -> GeneratedFile {
    let mut value = contract_schema::<T>();
    match T::NAME {
        "connector-provider" => {
            if let Some(object) = value.as_object_mut() {
                object.insert("x-fyrr-sdk-series".into(), SDK_SERIES.to_string().into());
            }
        }
        "content-manifest" => {
            let vectorless = ContentManifest::VECTORLESS_VERSION;
            value["x-fyrr-schema-versions"] = json!([T::VERSION, vectorless]);
            value["properties"]["schema_version"]["pattern"] =
                json!(format!("^({}|{})[.]", T::VERSION.major, vectorless.major));
            let profile = value["$defs"]["NamespaceSettings"]["properties"]["embedding"].take();
            value["$defs"]["NamespaceSettings"]["properties"]["embedding"] =
                json!({"anyOf": [profile.clone(), {"type": "null"}]});
            value["allOf"] = json!([{
                "if": {"properties": {"schema_version": {"pattern": format!("^{}[.]", vectorless.major)}}},
                "then": {
                    "properties": {
                        "settings": {"properties": {
                            "embedding": {"type": "null"},
                            "vectors": {"type": "object", "maxProperties": 0},
                        }},
                        "indexes": {"items": {"properties": {
                            "partitions": {"type": "null"},
                            "name": {"not": {"const": fyrr_core::layout::NamespaceLayout::VECTOR_INDEX}},
                        }}},
                    },
                },
                "else": {
                    "properties": {"settings": {"properties": {"embedding": profile}}},
                },
            }]);
        }
        "policy-artifact" => {
            let vectorless = PolicyArtifact::VECTORLESS_VERSION;
            let hidden = PolicyArtifact::HIDDEN_VERSION;
            value["x-fyrr-schema-versions"] = json!([T::VERSION, vectorless, hidden]);
            value["properties"]["schema_version"]["pattern"] = json!(format!(
                "^({}|{}|{})[.]",
                T::VERSION.major,
                vectorless.major,
                hidden.major
            ));
            value["properties"]["hidden_documents"] = json!({
                "type": "array", "minItems": 1,
                "maxItems": PolicyArtifact::MAX_HIDDEN_DOCUMENTS,
                "uniqueItems": true, "items": schema::<fyrr_core::mcp::DocumentKey>(),
            });
            let mut rows = schema::<fyrr_core::publication::HiddenRows>();
            rows["properties"]["dataset_version"]["minimum"] = json!(1);
            rows["properties"]["ranges"]["maxItems"] =
                json!(fyrr_core::publication::HiddenRows::MAX_RANGES);
            rows["properties"]["ranges"]["uniqueItems"] = json!(true);
            value["properties"]["hidden_rows"] = rows;
            value["dependentRequired"] = json!({"hidden_rows": ["hidden_documents"]});
            let profile = value["$defs"]["NamespaceSettings"]["properties"]["embedding"].take();
            value["$defs"]["NamespaceSettings"]["properties"]["embedding"] =
                json!({"anyOf": [profile.clone(), {"type": "null"}]});
            value["allOf"] = json!([
                {
                    "if": {"properties": {"schema_version": {"pattern": format!("^{}[.]", T::VERSION.major)}}},
                    "then": {
                        "properties": {"settings": {"properties": {"embedding": profile}}},
                        "not": {"required": ["hidden_documents"]},
                    },
                },
                {
                    "if": {"properties": {"schema_version": {"pattern": format!("^{}[.]", vectorless.major)}}},
                    "then": {
                        "properties": {"settings": {"properties": {
                            "embedding": {"type": "null"},
                            "vectors": {"type": "object", "maxProperties": 0},
                        }}},
                        "not": {"required": ["hidden_documents"]},
                    },
                },
                {
                    "if": {"properties": {"schema_version": {"pattern": format!("^{}[.]", hidden.major)}}},
                    "then": {
                        "required": ["hidden_documents"],
                        "properties": {"settings": {
                            "if": {"properties": {"embedding": {"type": "null"}}},
                            "then": {"properties": {"vectors": {"maxProperties": 0}}},
                        }},
                    },
                },
            ]);
        }
        _ => {}
    }
    GeneratedFile {
        path: format!("schemas/{}.schema.json", T::NAME),
        contents: pretty(&value),
    }
}

/// All generated files, in a stable order.
pub(super) fn generated_files() -> Vec<GeneratedFile> {
    let mut arrow = serde_json::to_value(document_changes_arrow_schema())
        .unwrap_or_else(|error| unreachable!("Arrow schemas serialize: {error}"));
    sort_keys(&mut arrow);
    let mut files = published_files(&arrow);
    files.extend(crate::common::for_each_contract!(schema_file));
    files
}

fn published_files(arrow: &Value) -> Vec<GeneratedFile> {
    vec![
        GeneratedFile {
            path: "fixtures/contracts/encrypted-secret/envelope.json".into(),
            contents: String::from_utf8(fyrr_core::write_contract(
                &fyrr_core::secret::EncryptedSecret {
                    schema_version: <fyrr_core::secret::EncryptedSecret as Contract>::VERSION,
                    algorithm: "aes-256-gcm".into(),
                    key_id: "1".repeat(64),
                    nonce: "2".repeat(24),
                    ciphertext: "3".repeat(32),
                },
            ))
            .unwrap_or_else(|_| unreachable!("JSON serialization is UTF-8")),
        },
        GeneratedFile {
            path: "schemas/config.schema.json".into(),
            contents: pretty(&config_schema()),
        },
        GeneratedFile {
            path: "fixtures/contracts/policy-artifact/valid.json".into(),
            contents: String::from_utf8(fyrr_core::write_contract(&PolicyArtifact {
                schema_version: <PolicyArtifact as Contract>::VERSION,
                namespace: "acme".into(),
                generation: 1,
                settings: serde_json::from_value(serde_json::json!({
                    "embedding": {
                        "model": "BAAI/bge-m3",
                        "dimensions": 1024,
                        "fingerprint": "sha256:153ebedfabc06d487f789189fc0d33b7daa637931185368c4c1d331564ad2187",
                        "settings": {
                            "api_style": "openai-compatible",
                            "roles": {"document": {}, "query": {}},
                            "send_dimensions": false
                        }
                    },
                    "fts_positions": false,
                    "analyzer": {"language": "english", "ascii_folding": true},
                    "dense_rq_bits": 1,
                    "dense_partition_rows": 550,
                    "retrieval": {
                        "dense_weight": 0.5,
                        "source_cap": 2,
                        "max_documents": 75
                    },
                    "attributes": {"created": "datetime", "priority": "int"},
                    "write_api": {"text_attribute": "text", "open": false}
                }))
                .unwrap_or_else(|error| unreachable!("fixture settings parse: {error}")),
                fixed_grants: Default::default(),
                row_acl_sequence: None,
                retired_sources: Default::default(),
                hidden_documents: Default::default(),
                hidden_rows: None,
                read_only: false,
            }))
            .unwrap_or_else(|_| unreachable!("JSON serialization is UTF-8")),
        },
        GeneratedFile {
            path: "fixtures/contracts/history-cut/valid.json".into(),
            contents: String::from_utf8(fyrr_core::write_contract(&HistoryCut {
                schema_version: <HistoryCut as Contract>::VERSION,
                namespace: "acme".into(),
                publication_id: "pub-00000000000000000000000000000041".into(),
                sequence: 41,
            }))
            .unwrap_or_else(|_| unreachable!("JSON serialization is UTF-8")),
        },
        GeneratedFile {
            path: "schemas/connector-document-changes.arrow.json".into(),
            contents: pretty(arrow),
        },
        GeneratedFile {
            path: "fixtures/contracts/envelope-rejection/valid.json".into(),
            contents: String::from_utf8(fyrr_core::write_contract(&RejectionMarker {
                schema_version: <RejectionMarker as Contract>::VERSION,
                envelope_id: "env-jira-eng-permissions-0000000000000007-00000001-c0ffee00c0ffee00c0ffee00c0ffee00".into(),
                source_id: "jira-eng".into(),
                kind: fyrr_core::connector::SyncKind::Permissions,
                sequence: 7,
                rejection_generation: 1,
                start_cursor: Some("cursor-6".into()),
                reason: "permission_read_incomplete".into(),
            }))
            .unwrap_or_else(|_| unreachable!("JSON serialization is UTF-8")),
        },
        GeneratedFile {
            path: "fixtures/contracts/directory-snapshot/snapshot.json".into(),
            contents: String::from_utf8(fyrr_core::write_contract(&DirectorySnapshot {
                schema_version: <DirectorySnapshot as Contract>::VERSION,
                namespace: "acme".into(),
                provider: "scim".into(),
                built_at: chrono::DateTime::parse_from_rfc3339("2026-10-04T00:00:00Z")
                    .unwrap_or_else(|_| unreachable!("valid fixture timestamp"))
                    .to_utc(),
                hashing: fyrr_core::identity::HashingScheme {
                    algorithm: "hmac-sha256".into(),
                    key_id: "namespace-v1".into(),
                },
                users: vec![fyrr_core::directory::DirectoryUser {
                    key: format!("key:{}", "1".repeat(64)),
                    token: format!("tok:{}", "2".repeat(64)),
                    active: true,
                    aliases: vec![format!("key:{}", "3".repeat(64))],
                    subjects: vec![format!("key:{}", "4".repeat(64))],
                }],
                groups: vec![fyrr_core::directory::DirectoryGroup {
                    token: format!("tok:{}", "5".repeat(64)),
                    members: vec![format!("key:{}", "1".repeat(64))],
                }],
                links: Vec::new(),
                state: None,
            }))
            .unwrap_or_else(|_| unreachable!("JSON serialization is UTF-8")),
        },
        GeneratedFile {
            path: "schemas/mcp-tool-error.schema.json".into(),
            contents: pretty(&schema::<ToolError>()),
        },
        GeneratedFile {
            path: "schemas/openapi.json".into(),
            contents: pretty(&openapi()),
        },
        GeneratedFile {
            path: "fixtures/mcp/tools-list-writer.json".into(),
            contents: pretty(&fyrr_core::mcp::writer_tools(true)),
        },
        GeneratedFile {
            path: "fixtures/mcp/tools-list.json".into(),
            contents: pretty(&tools_list()),
        },
        GeneratedFile {
            path: "fixtures/mcp/tools-list-chatgpt.json".into(),
            contents: pretty(&fyrr_core::mcp::chatgpt::tools_list()),
        },
        GeneratedFile {
            path: "fixtures/mcp/error-codes.json".into(),
            contents: pretty(&error_codes()),
        },
    ]
}
