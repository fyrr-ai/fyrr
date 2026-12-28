//! Drift check: committed JSON Schemas and MCP golden files equal what the Rust
//! types generate. Regenerate with
//! `FYRR_UPDATE_GOLDEN=1 cargo test -p fyrr-core --test integration generated::` and review
//! the diff.

#[path = "support/generated.rs"]
mod artifacts;
use crate::common;

use std::collections::BTreeSet;

use artifacts::{GeneratedFile, generated_files};
use fyrr_core::connector::{ConnectorBatch, CursorState};
use fyrr_core::envelope::PreparedEnvelope;
use fyrr_core::publication::{ContentManifest, ServingHead};

fn contract_fixture<T: fyrr_core::Contract>(path: &'static str, bytes: &[u8]) -> GeneratedFile {
    let mut value: serde_json::Value =
        serde_json::from_slice(bytes).expect("contract fixture JSON");
    value["schema_version"] = T::VERSION.to_string().into();
    // These fixtures describe the default model with no text transformation.
    // Construct its complete persisted identity with the current contract.
    let embedding = if T::NAME == "content-manifest" {
        value["settings"].get_mut("embedding")
    } else {
        value["payload"].get_mut("embedding")
    };
    if let Some(embedding) = embedding {
        use fyrr_core::envelope::{EmbeddingApiStyle, EmbeddingRoles, EmbeddingSettings};
        let settings = EmbeddingSettings {
            api_style: EmbeddingApiStyle::OpenaiCompatible,
            roles: EmbeddingRoles::default(),
            send_dimensions: false,
        };
        embedding["fingerprint"] = settings.fingerprint("BAAI/bge-m3", 1024).into();
        embedding["settings"] = serde_json::to_value(settings).unwrap();
    }
    if T::NAME == "prepared-envelope" && value["payload"]["type"] == "permissions" {
        use sha2::Digest;
        for field in ["documents", "container_grants"] {
            for item in value["payload"][field].as_array_mut().unwrap() {
                for token in item["readers"].as_array_mut().unwrap() {
                    let raw = token.as_str().unwrap();
                    if !(raw.starts_with("tok:") && raw.len() == 68) {
                        // Synthetic fixture tokens; production uses the namespace HMAC.
                        *token = format!(
                            "tok:{}",
                            sha2::Sha256::digest(raw.as_bytes())
                                .iter()
                                .map(|b| format!("{b:02x}"))
                                .collect::<String>()
                        )
                        .into();
                    }
                }
            }
        }
    }
    let typed: T = fyrr_core::parse_contract(&serde_json::to_vec(&value).expect("fixture JSON"))
        .expect("contract fixture");
    GeneratedFile {
        path: path.into(),
        contents: String::from_utf8(fyrr_core::write_contract(&typed)).expect("fixture UTF-8"),
    }
}

fn contract_fixtures() -> Vec<GeneratedFile> {
    macro_rules! fixture {
        ($type:ty,$path:literal) => {
            contract_fixture::<$type>($path, include_bytes!(concat!("../../../", $path)))
        };
    }
    vec![
        fixture!(
            fyrr_core::identity::IdentityArtifact,
            "fixtures/contracts/identity-artifact/artifact.json"
        ),
        fixture!(
            fyrr_core::identity::ApiKeysArtifact,
            "fixtures/contracts/api-keys-artifact/artifact.json"
        ),
        fixture!(
            ConnectorBatch,
            "fixtures/contracts/connector-batch/document-changes.json"
        ),
        fixture!(
            ConnectorBatch,
            "fixtures/contracts/connector-batch/permission-changes.json"
        ),
        fixture!(
            ConnectorBatch,
            "fixtures/contracts/connector-batch/principal-snapshot.json"
        ),
        fixture!(
            ConnectorBatch,
            "fixtures/contracts/connector-batch/listing.json"
        ),
        fixture!(
            CursorState,
            "fixtures/contracts/connector-cursor/cursor.json"
        ),
        fixture!(
            PreparedEnvelope,
            "fixtures/contracts/prepared-envelope/content.json"
        ),
        fixture!(
            PreparedEnvelope,
            "fixtures/contracts/prepared-envelope/permissions.json"
        ),
        fixture!(
            PreparedEnvelope,
            "fixtures/contracts/prepared-envelope/members.json"
        ),
        fixture!(
            PreparedEnvelope,
            "fixtures/contracts/prepared-envelope/reconcile.json"
        ),
        fixture!(
            ContentManifest,
            "fixtures/contracts/content-manifest/manifest.json"
        ),
        fixture!(ServingHead, "fixtures/contracts/serving-head/head.json"),
    ]
}

fn mcp_examples() -> Vec<GeneratedFile> {
    use fyrr_core::mcp::{
        AggregateOutput, FetchOutput, ListFiltersOutput, MCP_CONTRACT_VERSION, SearchOutput,
    };
    macro_rules! example {
        ($type:ty, $path:literal) => {{
            let mut value: serde_json::Value =
                serde_json::from_slice(include_bytes!(concat!("../../../", $path)))
                    .expect("MCP example");
            value["metadata"]["schema_version"] = MCP_CONTRACT_VERSION.to_string().into();
            let typed: $type = serde_json::from_value(value).expect("MCP example contract");
            GeneratedFile {
                path: $path.into(),
                contents: format!(
                    "{}\n",
                    serde_json::to_string_pretty(&typed).expect("MCP example JSON")
                ),
            }
        }};
    }
    vec![
        example!(SearchOutput, "fixtures/mcp/examples/search-output.json"),
        example!(FetchOutput, "fixtures/mcp/examples/fetch-output.json"),
        example!(
            ListFiltersOutput,
            "fixtures/mcp/examples/list-filters-output.json"
        ),
        example!(
            AggregateOutput,
            "fixtures/mcp/examples/aggregate-output.json"
        ),
    ]
}

#[test]
fn generated_files_match_committed_copies() {
    let root = common::repo_root();
    let update = std::env::var_os("FYRR_UPDATE_GOLDEN").is_some();
    let mut drifted = Vec::new();
    for file in generated_files()
        .into_iter()
        .chain(contract_fixtures())
        .chain(mcp_examples())
    {
        let path = root.join(&file.path);
        if update {
            std::fs::create_dir_all(path.parent().expect("parent")).expect("create directory");
            std::fs::write(&path, &file.contents).expect("write generated file");
        } else if std::fs::read_to_string(&path).ok().as_deref() != Some(file.contents.as_str()) {
            drifted.push(file.path);
        }
    }
    assert!(
        drifted.is_empty(),
        "generated files differ from the committed copies: {drifted:?}\n\
         regenerate with FYRR_UPDATE_GOLDEN=1 cargo test -p fyrr-core --test integration generated:: and review the diff"
    );
}

#[test]
fn schemas_directory_holds_only_generated_files() {
    let generated: BTreeSet<String> = generated_files()
        .into_iter()
        .filter(|file| file.path.starts_with("schemas/"))
        .map(|file| file.path.to_owned())
        .collect();
    let committed: BTreeSet<String> = common::json_files("schemas").into_iter().collect();
    assert_eq!(committed, generated, "schemas/ has files no generator owns");
}

/// The body of a request is closed, as the server's parser is.
#[test]
fn every_request_body_of_the_http_api_names_all_of_its_members() {
    let file = generated_files()
        .into_iter()
        .find(|file| file.path == "schemas/openapi.json")
        .unwrap();
    let spec: serde_json::Value = serde_json::from_str(&file.contents).unwrap();
    let mut closed = BTreeSet::new();
    for (path, operations) in spec["paths"].as_object().unwrap() {
        for operation in operations.as_object().unwrap().values() {
            let body = &operation["requestBody"]["content"]["application/json"]["schema"];
            let Some(name) = body["$ref"].as_str() else {
                // Only one without any member is not a named type.
                assert!(
                    body.is_null()
                        || *body
                            == serde_json::json!({"type": "object", "additionalProperties": false}),
                    "{path}"
                );
                continue;
            };
            let name = name.rsplit('/').next().unwrap();
            let schema = &spec["components"]["schemas"][name];
            assert_eq!(schema["additionalProperties"], false, "{path}: {name}");
            closed.insert(name);
        }
    }
    assert_eq!(closed.len(), 7, "{closed:?}");
    // A row reference belongs only in a write condition, even inside a group.
    use fyrr_core::http_api::{QueryRequest, WriteRequest};
    use fyrr_core::limits::mcp::MAX_FILTER_VALUES;
    use serde_json::json;
    let validator = |name: &str| {
        jsonschema::validator_for(&json!({
            "$ref": format!("#/components/schemas/{name}"),
            "components": spec["components"],
        }))
        .unwrap()
    };
    let query = validator("QueryRequest");
    let write = validator("WriteRequest");
    for group in [json!({"and":[]}), json!({"or":[]})] {
        assert!(!query.is_valid(&json!({"filter":group})));
        assert!(!write.is_valid(&json!({"conditions":{"a":group}})));
    }
    for (value, reads, conditions) in [
        (json!({"row":"price"}), false, true),
        (json!({"row":1}), false, false),
        (json!({"row":""}), false, false),
        (json!({"row":"price","other":1}), false, false),
        (json!([{"row":"price"}]), false, false),
        (json!([]), false, false),
        (json!([null, true, 1, 0.25, "čaj"]), true, true),
        (json!(vec![1; MAX_FILTER_VALUES]), true, true),
        (json!(vec![1; MAX_FILTER_VALUES + 1]), false, false),
        (json!(null), true, true),
    ] {
        let filter = json!({"and":[{"not":{"field":"price","op":"eq","value":value}}]});
        let body = json!({"query":"x", "filter":filter});
        assert_eq!(query.is_valid(&body), reads, "{body}");
        assert_eq!(serde_json::from_value::<QueryRequest>(body).is_ok(), reads);
        for (body, valid) in [
            (json!({"conditions":{"a":filter}}), conditions),
            (json!({"delete_where":filter}), reads),
            (
                json!({"patch_where":{"filter":filter,"set":{"price":1}}}),
                reads,
            ),
        ] {
            assert_eq!(write.is_valid(&body), valid, "{body}");
            assert_eq!(serde_json::from_value::<WriteRequest>(body).is_ok(), valid);
        }
    }
    for (metadata, valid) in [
        (
            json!({"source_uri":null,"source_type":"page","author":"A","project":"P",
            "updated_at":"2026-09-23T12:00:00Z"}),
            true,
        ),
        (json!({"source_uri":1}), false),
        (json!({"updated_at":true}), false),
    ] {
        let mut row = metadata;
        row["id"] = json!("a");
        row["text"] = json!("page");
        let body = json!({"upserts":[row]});
        assert_eq!(write.is_valid(&body), valid, "{body}");
        assert_eq!(serde_json::from_value::<WriteRequest>(body).is_ok(), valid);
    }
    for (sections, valid) in [
        (
            json!([{"text":"čaj","location":{"kind":"page","index":1},"readers":[],"vector":[1.0]}]),
            true,
        ),
        (json!([]), false),
        (json!([{"text":"a","readers":null}]), false),
        (json!([{"text":"a","location":["page"]}]), false),
        (json!([{"text":"a","reader":[]}]), false),
        (json!([{"text":1}]), false),
        (json!([{"text":"a","location":{"index":2}}]), false),
        (json!([{"text":"a","readers":"usr:x"}]), false),
    ] {
        let body = json!({"upserts":[{"id":"a","sections":sections}]});
        assert_eq!(write.is_valid(&body), valid, "{body}");
        assert_eq!(serde_json::from_value::<WriteRequest>(body).is_ok(), valid);
    }
    let row = jsonschema::validator_for(&spec["components"]["schemas"]["WriteRow"]).unwrap();
    for (value, valid) in [
        (serde_json::json!({"id":"a"}), true),
        (
            serde_json::json!({"id":"a","readers":[],"vector":null}),
            true,
        ),
        (serde_json::json!({"id":"a","readers":null}), false),
    ] {
        assert_eq!(row.is_valid(&value), valid, "{value}");
        assert_eq!(
            serde_json::from_value::<fyrr_core::http_api::WriteRow>(value).is_ok(),
            valid
        );
    }
}
