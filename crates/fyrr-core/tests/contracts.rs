//! Versioned contracts: golden fixtures round-trip in canonical
//! form and match the generated JSON Schemas; an unknown major version is
//! refused before the body is read (fail closed); a minor-version addition is
//! accepted.

use crate::common;

use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema};
use fyrr_core::connector::{
    ARROW_VERSION_KEY, ConnectorBatch, check_document_changes_schema, document_changes_arrow_schema,
};
use fyrr_core::envelope::{PreparedEnvelope, RejectionMarker};
use fyrr_core::identity::{ApiKeysArtifact, IdentityArtifact};
use fyrr_core::provider::ProviderInfo;
use fyrr_core::publication::{ContentManifest, PolicyArtifact};
use fyrr_core::{Contract, ContractError, SchemaVersion, parse_contract, write_contract};
use serde_json::{Value, json};

const FIXTURES: &str = "fixtures/contracts";

#[test]
fn rejection_marker_matches_its_envelope_position() {
    let fixture = common::read_json("fixtures/contracts/envelope-rejection/valid.json");
    assert!(parse::<RejectionMarker>(&fixture).is_ok());
    for (field, changed) in [
        ("source_id", json!("another-source")),
        ("kind", json!("content")),
        ("sequence", json!(8)),
        ("rejection_generation", json!(2)),
        ("envelope_id", json!("not-an-envelope")),
    ] {
        let mut marker = fixture.clone();
        marker[field] = changed;
        assert!(parse::<RejectionMarker>(&marker).is_err(), "{field}");
    }
}

#[test]
fn publication_lineage_refuses_gaps_and_wrong_endpoints() {
    let mut value = common::read_json("fixtures/contracts/content-manifest/manifest.json");
    value["lineage"] = json!({"holder":"holder-test","epoch":7,"base_version":118,"recovery_version":120,
        "transactions":[{"version":120,"transaction_id":"tx-restore"},{"version":121,"transaction_id":"tx-index"}]});
    assert!(parse::<ContentManifest>(&value).is_ok());
    for (field, changed) in [
        ("epoch", json!(0)),
        ("recovery_version", json!(119)),
        ("base_version", json!(121)),
    ] {
        let mut invalid = value.clone();
        invalid["lineage"][field] = changed;
        assert!(
            parse::<ContentManifest>(&invalid).is_err(),
            "invalid lineage {field}"
        );
    }
    let mut gap = value.clone();
    gap["lineage"]["recovery_version"] = Value::Null;
    assert!(parse::<ContentManifest>(&gap).is_err());
    let mut endpoint = value;
    endpoint["lance_version"] = json!(122);
    assert!(parse::<ContentManifest>(&endpoint).is_err());
    // A watermark is the envelope at its own position, and a rejection has one.
    let pristine = common::read_json("fixtures/contracts/content-manifest/manifest.json");
    for (pointer, wrong) in [
        ("/chains/jira-eng/content/sequence", json!(8)),
        (
            "/chains/jira-eng/content/id",
            json!("env-00000000000000000000000000000000"),
        ),
        (
            "/chains/jira-eng/content/id",
            pristine["chains"]["jira-eng"]["permissions"]["id"].clone(),
        ),
        (
            "/open_rejections/0",
            json!("env-00000000000000000000000000000000"),
        ),
    ] {
        let mut invalid = pristine.clone();
        *invalid.pointer_mut(pointer).unwrap() = wrong;
        assert!(parse::<ContentManifest>(&invalid).is_err(), "{pointer}");
    }
    for field in ["chains", "open_rejections"] {
        let mut missing = pristine.clone();
        missing.as_object_mut().unwrap().remove(field);
        assert!(parse::<ContentManifest>(&missing).is_err(), "{field}");
    }
    let mut twice = pristine["open_rejections"].clone();
    let id = twice[0].clone();
    twice.as_array_mut().unwrap().push(id);
    let mut duplicated = pristine.clone();
    duplicated["open_rejections"] = twice;
    assert!(parse::<ContentManifest>(&duplicated).is_err());
    // A manifest of another major is refused before its body is read.
    let mut other = common::read_json("fixtures/contracts/content-manifest/manifest.json");
    other["schema_version"] = json!("1.0");
    assert!(matches!(
        parse::<ContentManifest>(&other),
        Err(ContractError::UnsupportedMajor { .. })
    ));
}

#[test]
fn a_manifest_and_a_policy_hold_only_valid_attribute_schemas() {
    let mut manifest = common::read_json("fixtures/contracts/content-manifest/manifest.json");
    manifest["settings"]["attributes"] =
        json!({"created": "datetime", "priority": "int", "done": "bool"});
    assert!(parse::<ContentManifest>(&manifest).is_ok());
    let mut policy = common::read_json("fixtures/contracts/policy-artifact/valid.json");
    for (name, kind) in [
        ("_hidden", "int"),
        ("source_id", "int"),
        ("Bad", "int"),
        ("a", "decimal"),
    ] {
        let mut invalid = manifest.clone();
        invalid["settings"]["attributes"] = json!({ name: kind });
        assert!(parse::<ContentManifest>(&invalid).is_err(), "{name} {kind}");
        policy["settings"]["attributes"] = json!({ name: kind });
        assert!(parse::<PolicyArtifact>(&policy).is_err(), "{name} {kind}");
    }
}

#[test]
fn vectorless_publications_require_explicit_null_and_their_own_major() {
    fn check<T: Contract>(file: &str, version: &str) {
        let mut document = common::read_json(file);
        let mut next = with_version(&document, version);
        assert!(parse::<T>(&next).is_err());
        document["settings"]["embedding"] = Value::Null;
        assert!(parse::<T>(&document).is_err());
        next["settings"]["embedding"] = Value::Null;
        if let Some(indexes) = next["indexes"].as_array_mut() {
            assert!(parse::<T>(&with_version(&document, version)).is_err());
            indexes.retain(|i| i["name"] != "vector_idx");
        }
        let schema_path = format!("schemas/{}.schema.json", T::NAME);
        let validator = jsonschema::validator_for(&common::read_json(&schema_path)).unwrap();
        assert!(
            !validator.is_valid(&document),
            "{file}: null embedding on vector major"
        );
        common::assert_valid(&schema_path, &next, file);
        let stored = parse::<T>(&next).unwrap();
        assert_eq!(
            serde_json::to_value(stored).unwrap()["settings"].get("embedding"),
            Some(&Value::Null)
        );
        next["settings"]["vectors"] = json!({"title_vector":{"dimensions":16}});
        assert!(
            !validator.is_valid(&next),
            "{file}: vectors on vectorless major"
        );
        assert!(parse::<T>(&next).is_err());
        next["settings"].as_object_mut().unwrap().remove("vectors");
        next["settings"]
            .as_object_mut()
            .unwrap()
            .remove("embedding");
        assert!(parse::<T>(&next).is_err());
    }
    check::<ContentManifest>("fixtures/contracts/content-manifest/manifest.json", "7.0");
    check::<PolicyArtifact>("fixtures/contracts/policy-artifact/valid.json", "6.0");
    let policy_validator =
        jsonschema::validator_for(&common::read_json("schemas/policy-artifact.schema.json"))
            .unwrap();
    let mut policy = common::read_json("fixtures/contracts/policy-artifact/valid.json");
    assert!(!policy_validator.is_valid(&with_version(&policy, "8.0")));
    let mut orphan = policy.clone();
    orphan["hidden_rows"] = json!({"dataset_version": 1, "ranges": [[0, 1]]});
    assert!(!policy_validator.is_valid(&orphan));
    assert!(parse::<PolicyArtifact>(&orphan).is_err());
    policy["hidden_documents"] = json!([{"source_id":"s","root_id":"článek '1'"}]);
    assert!(!policy_validator.is_valid(&policy));
    assert!(parse::<PolicyArtifact>(&policy).is_err());
    policy["schema_version"] = json!("7.0");
    assert!(parse::<PolicyArtifact>(&policy).is_ok());
    policy["hidden_rows"] =
        json!({"dataset_version": 3, "ranges": [[0, 65537], [4294967296u64, 4294967297u64]]});
    for embedding in [policy["settings"]["embedding"].clone(), Value::Null] {
        policy["settings"]["embedding"] = embedding;
        common::assert_valid("schemas/policy-artifact.schema.json", &policy, "hidden");
        assert!(parse::<PolicyArtifact>(&policy).is_ok());
    }
    let parsed = parse::<PolicyArtifact>(&policy).unwrap();
    assert_eq!(
        parsed.hidden_at(3),
        Some([[0, 65537], [4294967296, 4294967297]].as_slice())
    );
    assert_eq!(parsed.hidden_at(2), None);
    for malformed in [
        json!([[1]]),
        json!([[1, 1]]),
        json!([[2, 1]]),
        json!([[1, 3], [3, 5]]),
        json!([[1, 4], [3, 5]]),
        json!([[5, 6], [1, 2]]),
        json!([[0, u64::MAX]]),
        json!([[0, 32_000_000], [40_000_000, 72_000_001]]),
    ] {
        policy["hidden_rows"]["ranges"] = malformed;
        assert!(parse::<PolicyArtifact>(&policy).is_err());
    }
    policy.as_object_mut().unwrap().remove("hidden_rows");
    policy["hidden_documents"] = json!([]);
    assert!(parse::<PolicyArtifact>(&policy).is_err());
    policy["hidden_documents"] = json!([{"source_id":"s","root_id":""}]);
    assert!(parse::<PolicyArtifact>(&policy).is_err());
}

#[test]
fn manifest_comparison_ignores_only_the_built_indexes() {
    let mut manifest = parse::<ContentManifest>(&common::read_json(
        "fixtures/contracts/content-manifest/manifest.json",
    ))
    .unwrap();
    assert!(
        !manifest.built_with(&manifest.settings),
        "connector chains need columns"
    );
    manifest.chains.clear();
    let mut policy = manifest.settings.clone();
    policy
        .namespace
        .attribute_indexes
        .entry("priority".into())
        .or_default()
        .index = fyrr_core::attributes::FilterIndex::Enabled(false);
    assert!(manifest.built_with(&policy));
    policy.namespace.fts_positions = !policy.namespace.fts_positions;
    assert!(!manifest.built_with(&policy));
    policy.namespace.fts_positions = manifest.settings.namespace.fts_positions;
    policy.embedding.as_mut().unwrap().model.push('2');
    assert!(!manifest.built_with(&policy));
}

/// Index options are read at the one version of the manifest and of the policy.
#[test]
fn attribute_index_options_are_read_at_the_one_version() {
    let options = json!({"title": {"index": false, "full_text": true,
        "analyzer": {"tokenizer": "unicode", "language": "german", "ascii_folding": true}}});
    let mut manifest = common::read_json("fixtures/contracts/content-manifest/manifest.json");
    manifest["settings"]["attributes"] = json!({"title": "string", "count": "bytes"});
    assert!(parse::<ContentManifest>(&manifest).is_ok());
    manifest["settings"]["attribute_indexes"] = options.clone();
    assert!(parse::<ContentManifest>(&manifest).is_ok());
    let mut policy = common::read_json("fixtures/contracts/policy-artifact/valid.json");
    policy["settings"]["attributes"] = json!({"title": "string", "count": "bytes"});
    assert!(parse::<PolicyArtifact>(&policy).is_ok());
    policy["settings"]["attribute_indexes"] = options;
    assert!(parse::<PolicyArtifact>(&policy).is_ok());
    // An analyzer without its full-text index is kept.
    policy["settings"]["attribute_indexes"]["title"]["full_text"] = json!(false);
    assert!(parse::<PolicyArtifact>(&policy).is_ok());
    for choice in ["bitmap", "btree"] {
        let options = json!({"title": {"index": choice, "full_text": true, "ngram": true}});
        policy["settings"]["attribute_indexes"] = options.clone();
        manifest["settings"]["attribute_indexes"] = options.clone();
        let requested = parse::<PolicyArtifact>(&policy).unwrap();
        let built = parse::<ContentManifest>(&manifest).unwrap();
        for settings in [requested.settings, built.settings] {
            assert_eq!(
                serde_json::to_value(settings.namespace.attribute_indexes).unwrap(),
                options
            );
        }
    }
    // An option is of a declared attribute, differs from the default and is one
    // its type can have: a `bytes` has no index and a number no text index.
    for (name, option) in [
        ("undeclared", json!({"index": false})),
        ("title", json!({})),
        ("title", json!({"index": true, "full_text": false})),
        ("title", json!({"fulltext": true})),
        ("title", json!({"index": "auto"})),
        ("count", json!({"index": "bitmap"})),
        ("count", json!({"index": false})),
        ("count", json!({"ngram": true})),
        // The analyzer is of a type that can have a full-text index, known by
        // its names and bounds.
        ("count", json!({"analyzer": {"ascii_folding": true}})),
        (
            "title",
            json!({"full_text": true, "analyzer": {"tokenizer": "jieba"}}),
        ),
        (
            "title",
            json!({"full_text": true, "analyzer": {"language": "klingon"}}),
        ),
        (
            "title",
            json!({"full_text": true, "analyzer": {"ngram_max_length": 5}}),
        ),
        (
            "title",
            json!({"full_text": true, "analyzer": {"max_token_length": 0}}),
        ),
        (
            "title",
            json!({"full_text": true, "analyzer": {"stemming": true}}),
        ),
    ] {
        policy["settings"]["attribute_indexes"] = json!({ name: option });
        assert!(parse::<PolicyArtifact>(&policy).is_err(), "{name} {option}");
        manifest["settings"]["attribute_indexes"] = json!({ name: option });
        assert!(
            parse::<ContentManifest>(&manifest).is_err(),
            "{name} {option}"
        );
    }
}

/// Named vector attributes are read at the one version of the manifest and of
/// the policy. A namespace that declares none writes no entry.
#[test]
fn vector_attributes_are_read_at_the_one_version() {
    let manifest = common::read_json("fixtures/contracts/content-manifest/manifest.json");
    let policy = common::read_json("fixtures/contracts/policy-artifact/valid.json");
    let vectors =
        json!({"image": {"dimensions": 512}, "title_vec": {"dimensions": 1024, "from": "title"}});
    let mut manifest = manifest;
    manifest["settings"]["attributes"] = json!({"title": "string"});
    manifest["settings"]["vectors"] = vectors.clone();
    let kept = parse::<ContentManifest>(&manifest).unwrap();
    assert_eq!(
        serde_json::to_value(&kept).unwrap()["settings"]["vectors"],
        vectors
    );
    // A source that is no `string` attribute, a name an attribute has and a
    // dimension the model does not have are refused whatever else is set.
    for bad in [
        json!({"v": {"dimensions": 1024, "from": "missing"}}),
        json!({"title": {"dimensions": 8}}),
        json!({"v": {"dimensions": 512, "from": "title"}}),
        json!({"v": {"dimensions": 0}}),
    ] {
        let mut manifest = manifest.clone();
        manifest["settings"]["vectors"] = bad.clone();
        assert!(parse::<ContentManifest>(&manifest).is_err(), "{bad}");
    }
    // The schema allows the dimensions that are read, and no others.
    let schema =
        jsonschema::validator_for(&common::read_json("schemas/content-manifest.schema.json"))
            .unwrap();
    for dimensions in [0, 1, 4, 8, 12, 16, 8192, 8200] {
        let mut manifest = manifest.clone();
        manifest["settings"]["vectors"] = json!({"v": {"dimensions": dimensions}});
        assert_eq!(
            schema.is_valid(&manifest),
            parse::<ContentManifest>(&manifest).is_ok(),
            "{dimensions}"
        );
    }
    // A multi-vector attribute is kept, and only the cosine metric offers it.
    let mut multi = manifest.clone();
    multi["settings"]["vectors"] = json!({"tokens": {"dimensions": 16, "multi": true}});
    let kept = parse::<ContentManifest>(&multi).unwrap();
    assert_eq!(
        serde_json::to_value(&kept).unwrap()["settings"]["vectors"],
        multi["settings"]["vectors"]
    );
    multi["settings"]["dense_metric"] = json!("dot");
    assert!(parse::<ContentManifest>(&multi).is_err());
    let mut policy = policy;
    policy["settings"]["write_api"] = json!({});
    policy["settings"]["attributes"] = json!({"title": "string"});
    policy["settings"]["vectors"] = vectors;
    assert!(parse::<PolicyArtifact>(&policy).is_ok());
    // Without any, there is no entry.
    let plain = common::read_json("fixtures/contracts/content-manifest/manifest.json");
    let written = serde_json::to_value(parse::<ContentManifest>(&plain).unwrap()).unwrap();
    assert!(written["settings"].get("vectors").is_none());
}

/// Token positions in the full-text index are read at the one version of the
/// manifest and of the policy.
#[test]
fn token_positions_are_read_at_the_one_version() {
    let mut manifest = common::read_json("fixtures/contracts/content-manifest/manifest.json");
    manifest["settings"]["fts_positions"] = json!(true);
    assert!(parse::<ContentManifest>(&manifest).is_ok());
    let mut policy = common::read_json("fixtures/contracts/policy-artifact/valid.json");
    policy["settings"]["fts_positions"] = json!(true);
    assert!(parse::<PolicyArtifact>(&policy).is_ok());
}

/// A metric other than cosine or a 32-bit element type is read at the one
/// version of the manifest and of the policy.
#[test]
fn a_vector_metric_and_element_type_are_read_at_the_one_version() {
    let manifest = common::read_json("fixtures/contracts/content-manifest/manifest.json");
    let policy = common::read_json("fixtures/contracts/policy-artifact/valid.json");
    for (key, value) in [
        ("dense_metric", "squared_l2"),
        ("dense_metric", "dot"),
        ("dense_element", "f32"),
    ] {
        let mut manifest = manifest.clone();
        manifest["settings"][key] = json!(value);
        let kept = parse::<ContentManifest>(&manifest).unwrap();
        assert_eq!(
            serde_json::to_value(&kept).unwrap()["settings"][key],
            json!(value)
        );
        let mut policy = policy.clone();
        policy["settings"][key] = json!(value);
        assert!(parse::<PolicyArtifact>(&policy).is_ok(), "{key} {value}");
    }
    // Only the names the pinned index supports are spelled.
    for (key, value) in [("dense_metric", "hamming"), ("dense_element", "f64")] {
        let mut manifest = manifest.clone();
        manifest["settings"][key] = json!(value);
        assert!(
            parse::<ContentManifest>(&manifest).is_err(),
            "{key} {value}"
        );
    }
}

/// A stored document names every setting that a configuration file may leave
/// out: this build never fills one with its own default.
#[test]
fn a_stored_document_names_every_setting() {
    let manifest = common::read_json("fixtures/contracts/content-manifest/manifest.json");
    let policy = common::read_json("fixtures/contracts/policy-artifact/valid.json");
    for key in [
        "fts_positions",
        "analyzer",
        "dense_rq_bits",
        "dense_partition_rows",
        "dense_metric",
        "dense_element",
        "retrieval",
    ] {
        let mut manifest = manifest.clone();
        manifest["settings"].as_object_mut().unwrap().remove(key);
        assert!(parse::<ContentManifest>(&manifest).is_err(), "{key}");
        let mut policy = policy.clone();
        policy["settings"].as_object_mut().unwrap().remove(key);
        assert!(parse::<PolicyArtifact>(&policy).is_err(), "{key}");
    }
    // The schema holds a stored document to the same members as the parser.
    let validator =
        jsonschema::validator_for(&common::read_json("schemas/policy-artifact.schema.json"))
            .expect("policy schema");
    assert!(validator.is_valid(&policy));
    for group in ["retrieval", "analyzer"] {
        let mut policy = policy.clone();
        let mut manifest = manifest.clone();
        policy["settings"][group] = json!([]);
        manifest["settings"][group] = json!([]);
        assert!(!validator.is_valid(&policy), "schema: {group}");
        assert!(parse::<PolicyArtifact>(&policy).is_err(), "policy: {group}");
        assert!(
            parse::<ContentManifest>(&manifest).is_err(),
            "manifest: {group}"
        );
    }
    for (group, member) in [
        ("retrieval", "dense_weight"),
        ("analyzer", "max_token_length"),
    ] {
        let mut policy = policy.clone();
        policy["settings"][group]
            .as_object_mut()
            .unwrap()
            .remove(member);
        assert!(
            parse::<PolicyArtifact>(&policy).is_err(),
            "{group}.{member}"
        );
        assert!(!validator.is_valid(&policy), "schema: {group}.{member}");
    }
}

/// A connector namespace has its typed columns; one without them is refused.
#[test]
fn a_connector_namespace_needs_its_columns() {
    let mut policy = common::read_json("fixtures/contracts/policy-artifact/valid.json");
    // A pure API namespace declares what it likes.
    assert!(parse::<PolicyArtifact>(&policy).is_ok());
    policy["fixed_grants"] = json!({"docs":[]});
    assert!(
        parse::<PolicyArtifact>(&policy).is_err(),
        "connector grants"
    );
    policy["fixed_grants"] = json!({});
    policy["settings"]
        .as_object_mut()
        .unwrap()
        .remove("write_api");
    policy["settings"]["attributes"] = json!({"title": "string", "team": "string"});
    assert!(parse::<PolicyArtifact>(&policy).is_err(), "no columns");
    policy["settings"]["attributes"] = json!({"title": "string", "team": "string",
        "status": "string", "labels": {"array": "string"}, "created_at": "datetime"});
    assert!(parse::<PolicyArtifact>(&policy).is_ok());
}

/// A frozen policy is read and written at the one version of the policy.
#[test]
fn a_frozen_policy_is_read_at_the_one_version() {
    let mut policy = common::read_json("fixtures/contracts/policy-artifact/valid.json");
    policy["read_only"] = json!(true);
    let frozen = parse::<PolicyArtifact>(&policy).unwrap();
    assert!(frozen.read_only);
    assert_eq!(frozen.schema_version, <PolicyArtifact as Contract>::VERSION);
    assert!(parse::<PolicyArtifact>(&serde_json::to_value(&frozen).unwrap()).is_ok());
}

/// The majors that earlier builds wrote for plain documents are refused, as
/// every other major but the one of the contract.
#[test]
fn the_earlier_majors_of_the_manifest_the_policy_and_the_envelope_are_refused() {
    let manifest = common::read_json("fixtures/contracts/content-manifest/manifest.json");
    let error = parse::<ContentManifest>(&with_version(&manifest, "4.1")).unwrap_err();
    assert!(
        matches!(error, ContractError::UnsupportedMajor { .. }),
        "{error}"
    );
    let policy = common::read_json("fixtures/contracts/policy-artifact/valid.json");
    let error = parse::<PolicyArtifact>(&with_version(&policy, "3.1")).unwrap_err();
    assert!(
        matches!(error, ContractError::UnsupportedMajor { .. }),
        "{error}"
    );
    let envelope = common::read_json("fixtures/contracts/prepared-envelope/content.json");
    let error = parse::<PreparedEnvelope>(&with_version(&envelope, "5.0")).unwrap_err();
    assert!(
        matches!(error, ContractError::UnsupportedMajor { .. }),
        "{error}"
    );
}

#[test]
fn api_keys_artifact_holds_only_distinct_hashed_keys_with_roles() {
    let base = common::read_json("fixtures/contracts/api-keys-artifact/artifact.json");
    assert!(parse::<ApiKeysArtifact>(&base).is_ok());
    for (path, value) in [
        ("/keys/0/subject", json!("usr:ada")),
        ("/keys/0/roles", json!([])),
        ("/keys/0/roles", json!(["root"])),
        ("/keys/0/namespace_prefix", json!("Team_")),
    ] {
        let mut invalid = base.clone();
        *invalid.pointer_mut(path).expect("fixture path") = value;
        assert!(parse::<ApiKeysArtifact>(&invalid).is_err(), "{path}");
    }
    let mut twice = base.clone();
    twice["keys"][1]["subject"] = base["keys"][0]["subject"].clone();
    assert!(parse::<ApiKeysArtifact>(&twice).is_err());
}

fn fixture_files(name: &str) -> Vec<String> {
    let files = common::json_files(&format!("{FIXTURES}/{name}"));
    assert!(!files.is_empty(), "no golden fixtures for {name}");
    files
}

fn parse<T: Contract>(value: &Value) -> Result<T, ContractError> {
    parse_contract(&serde_json::to_vec(value).expect("serialize"))
}

fn round_trip<T: Contract + PartialEq + std::fmt::Debug>() -> usize {
    let name = T::NAME;
    let files = fixture_files(name);
    for file in &files {
        let text = common::read(file);
        let document: T = parse_contract(text.as_bytes())
            .unwrap_or_else(|error| panic!("{file}: golden fixture refused: {error}"));
        assert_eq!(
            serde_json::to_value(&document).unwrap()["schema_version"],
            serde_json::json!(T::VERSION),
            "{file}"
        );
        let written = write_contract(&document);
        let original: Value = serde_json::from_str(&text).expect("fixture JSON");
        let rewritten: Value = serde_json::from_slice(&written).expect("written JSON");
        assert_eq!(
            rewritten, original,
            "{file}: a field was dropped, renamed or defaulted"
        );
        assert_eq!(
            String::from_utf8(written).expect("UTF-8"),
            text,
            "{file}: not in canonical form"
        );
        common::assert_valid(&format!("schemas/{name}.schema.json"), &original, file);
    }
    files.len()
}

fn with_version(value: &Value, version: &str) -> Value {
    let mut value = value.clone();
    value["schema_version"] = json!(version);
    value
}

/// Adds an unknown field to every struct-shaped object, as a newer minor
/// version would; opaque maps (connector maps, fragments, provider config
/// schemas) keep their content. An analyzer too: a setting this build does not
/// know would change how a text is cut, so it is refused, not ignored.
fn add_future_fields(value: &mut Value) {
    if let Value::Object(object) = value {
        for (key, inner) in object.iter_mut() {
            // Maps keyed by data (sources, connector keys) take no new fields.
            if ![
                "connector_map",
                "lance_fragment",
                "config_schema",
                "fixed_grants",
                "attributes",
                "chains",
                // Nested settings that a configuration file shares: a minor
                // adds settings beside them, never inside them.
                "analyzer",
                "retrieval",
            ]
            .contains(&key.as_str())
            {
                add_future_fields(inner);
            }
        }
        object.insert("added_in_a_minor".into(), json!({ "nested": [1, 2, 3] }));
    } else if let Value::Array(items) = value {
        items.iter_mut().for_each(add_future_fields);
    }
}

/// A version whose major this build does not read.
fn unread_major<T: Contract>() -> String {
    format!(
        "{}.0",
        T::VERSIONS.iter().max().unwrap_or(&T::VERSION).major + 1
    )
}

fn unknown_major_rejected<T: Contract + std::fmt::Debug>() -> usize {
    let name = T::NAME;
    let files = fixture_files(name);
    for file in &files {
        let fixture = common::read_json(file);
        let next_major = unread_major::<T>();
        for version in [next_major.as_str(), "0.9", "65535.0"] {
            let error = parse::<T>(&with_version(&fixture, version)).expect_err(file);
            let found: SchemaVersion = version.parse().expect("version");
            assert_eq!(
                error,
                ContractError::UnsupportedMajor {
                    contract: T::NAME,
                    found,
                    supported: T::VERSION.major,
                },
                "{file} at {version}"
            );
        }
    }
    // The major is checked before the body: an unreadable body with an
    // unknown major still reports the version, never a body error.
    let error =
        parse::<T>(&json!({ "schema_version": unread_major::<T>(), "body": 17 })).expect_err(name);
    assert!(
        matches!(error, ContractError::UnsupportedMajor { .. }),
        "{name}: {error}"
    );
    let error = parse::<T>(&json!({ "body": 17 })).expect_err(name);
    assert_eq!(error, ContractError::MissingVersion { contract: T::NAME });
    for malformed in [json!("1"), json!("1.0.0"), json!(1.0), json!(null)] {
        let error = parse::<T>(&json!({ "schema_version": malformed })).expect_err(name);
        assert_eq!(error, ContractError::MalformedVersion { contract: T::NAME });
    }
    files.len()
}

fn minor_addition_accepted<T: Contract + PartialEq + std::fmt::Debug>() -> usize {
    let files = fixture_files(T::NAME);
    for file in &files {
        let fixture = common::read_json(file);
        let current: T = parse(&fixture).expect(file);
        let mut newer = with_version(&fixture, &format!("{}.7", T::VERSION.major));
        add_future_fields(&mut newer);
        let parsed: T =
            parse(&newer).unwrap_or_else(|error| panic!("{file}: minor addition refused: {error}"));
        assert_eq!(
            serde_json::to_value(&parsed).unwrap()["schema_version"],
            serde_json::json!(SchemaVersion::new(T::VERSION.major, 7))
        );
        let mut read = serde_json::to_value(&parsed).expect("serialize");
        read["schema_version"] = json!(T::VERSION.to_string());
        assert_eq!(
            read,
            serde_json::to_value(&current).expect("serialize"),
            "{file}: a newer minor changed the data this build reads"
        );
    }
    files.len()
}

fn hashed_as_written<T: Contract>() -> usize {
    use fyrr_core::limits::{Json, digest, digest_json, json_len};
    let files = fixture_files(T::NAME);
    for file in &files {
        let document: T = parse(&common::read_json(file)).expect(file);
        let stored = write_contract(&document);
        assert_eq!(
            digest_json(&document, Json::Contract),
            digest(&stored),
            "{file}"
        );
        assert_eq!(json_len(&document, Json::Contract), stored.len(), "{file}");
        let compact = serde_json::to_vec(&document).expect(file);
        assert_eq!(
            digest_json(&document, Json::Compact),
            digest(&compact),
            "{file}"
        );
        assert_eq!(json_len(&document, Json::Compact), compact.len(), "{file}");
    }
    files.len()
}

/// A digest or length taken as the JSON is written equals the one of the
/// written bytes, for every contract.
#[test]
fn contracts_are_hashed_and_counted_as_written() {
    assert!(
        common::for_each_contract!(hashed_as_written)
            .iter()
            .all(|&n| n > 0)
    );
}

#[test]
fn golden_fixtures_round_trip_and_match_schemas() {
    let checked: usize = common::for_each_contract!(round_trip).iter().sum();
    assert!(checked >= 12, "only {checked} golden fixtures");
}

#[test]
fn unknown_major_versions_are_refused_fail_closed() {
    assert!(
        common::for_each_contract!(unknown_major_rejected)
            .iter()
            .all(|&n| n > 0)
    );
}

#[test]
fn minor_version_additions_are_accepted() {
    assert!(
        common::for_each_contract!(minor_addition_accepted)
            .iter()
            .all(|&n| n > 0)
    );
}

#[test]
fn committed_compat_fixtures_behave() {
    let unknown = common::read("fixtures/contracts/compat/connector-batch-unknown-major.json");
    let error = parse_contract::<ConnectorBatch>(unknown.as_bytes()).expect_err("unknown major");
    assert!(
        matches!(error, ContractError::UnsupportedMajor { .. }),
        "{error}"
    );

    let minor = common::read("fixtures/contracts/compat/connector-batch-minor-addition.json");
    let parsed = parse_contract::<ConnectorBatch>(minor.as_bytes()).expect("minor addition");
    let base: ConnectorBatch = parse_contract(
        common::read("fixtures/contracts/connector-batch/document-changes.json").as_bytes(),
    )
    .expect("base fixture");
    assert_eq!(parsed.body, base.body);
    assert_eq!(parsed.schema_version, SchemaVersion::new(1, 1));
}

#[test]
fn arrow_document_changes_schema_is_checked_before_rows() {
    let schema = document_changes_arrow_schema();
    assert_eq!(
        check_document_changes_schema(&schema),
        Ok(fyrr_core::connector::CONNECTOR_CONTRACT_VERSION)
    );

    let with_metadata = |schema: &Schema, version: &str| {
        let mut metadata = schema.metadata().clone();
        metadata.insert(ARROW_VERSION_KEY.into(), version.into());
        Schema::new(schema.fields().clone()).with_metadata(metadata)
    };
    for version in ["2.0", "0.1"] {
        let error =
            check_document_changes_schema(&with_metadata(&schema, version)).expect_err(version);
        assert!(
            matches!(error, ContractError::UnsupportedMajor { .. }),
            "{error}"
        );
    }

    // A newer minor adds a field: accepted, the extra column is ignored.
    let mut fields: Vec<Arc<Field>> = schema.fields().iter().cloned().collect();
    fields.push(Arc::new(Field::new("attachment_of", DataType::Utf8, true)));
    let newer = with_metadata(
        &Schema::new(fields).with_metadata(schema.metadata().clone()),
        "1.3",
    );
    assert_eq!(
        check_document_changes_schema(&newer),
        Ok(SchemaVersion::new(1, 3))
    );

    // Removed, retyped or weakened fields are refused.
    let modify = |name: &str, change: &dyn Fn(&Field) -> Option<Field>| {
        let fields: Vec<Field> = schema
            .fields()
            .iter()
            .filter_map(|field| {
                if field.name() == name {
                    change(field)
                } else {
                    Some(field.as_ref().clone())
                }
            })
            .collect();
        Schema::new(fields).with_metadata(schema.metadata().clone())
    };
    let removed = modify("root_id", &|_| None);
    let retyped = modify("revision_order", &|field| {
        Some(field.clone().with_data_type(DataType::Utf8))
    });
    let nullable = modify("op", &|field| Some(field.clone().with_nullable(true)));
    for (case, broken) in [
        ("removed", removed),
        ("retyped", retyped),
        ("nullable", nullable),
    ] {
        let error = check_document_changes_schema(&broken).expect_err(case);
        assert!(
            matches!(error, ContractError::Invalid { .. }),
            "{case}: {error}"
        );
    }
    let unnamed = Schema::new(schema.fields().clone());
    assert!(check_document_changes_schema(&unnamed).is_err());

    // A field given twice, also a nullable one, is refused: which of its
    // columns a reader takes is not the contract's to say.
    for name in ["root_id", "title"] {
        let mut fields: Vec<Arc<Field>> = schema.fields().iter().cloned().collect();
        fields.push(schema.field_with_name(name).cloned().map(Arc::new).unwrap());
        let twice = Schema::new(fields).with_metadata(schema.metadata().clone());
        let error = check_document_changes_schema(&twice).expect_err(name);
        assert!(
            error
                .to_string()
                .contains(&format!("field {name} appears twice")),
            "{error}"
        );
    }
}

/// At any nesting: a newer minor may add nullable fields inside the
/// `sections` struct, like the JSON form accepts; non-nullable additions and
/// weakened list items are refused.
#[test]
fn arrow_nested_additions_follow_the_minor_rule() {
    let schema = document_changes_arrow_schema();
    let with_section_field = |extra: Field| {
        let fields: Vec<Field> = schema
            .fields()
            .iter()
            .map(|field| {
                if field.name() != "sections" {
                    return field.as_ref().clone();
                }
                let DataType::List(item) = field.data_type() else {
                    panic!("sections is a list")
                };
                let DataType::Struct(children) = item.data_type() else {
                    panic!("section is a struct")
                };
                let mut children: Vec<Field> = children
                    .iter()
                    .map(|child| child.as_ref().clone())
                    .collect();
                children.push(extra.clone());
                let item = item
                    .as_ref()
                    .clone()
                    .with_data_type(DataType::Struct(children.into()));
                field
                    .as_ref()
                    .clone()
                    .with_data_type(DataType::List(Arc::new(item)))
            })
            .collect();
        let mut metadata = schema.metadata().clone();
        metadata.insert(ARROW_VERSION_KEY.into(), "1.2".into());
        Schema::new(fields).with_metadata(metadata)
    };
    let nullable = with_section_field(Field::new("page_number", DataType::UInt32, true));
    assert_eq!(
        check_document_changes_schema(&nullable),
        Ok(SchemaVersion::new(1, 2))
    );
    let required = with_section_field(Field::new("page_number", DataType::UInt32, false));
    let error = check_document_changes_schema(&required).expect_err("non-nullable nested addition");
    assert!(error.to_string().contains("sections[][6]"), "{error}");
    let twice = with_section_field(Field::new("text", DataType::Utf8, false));
    let error = check_document_changes_schema(&twice).expect_err("a section field twice");
    assert!(
        error
            .to_string()
            .contains("field sections[].text appears twice"),
        "{error}"
    );

    let mut fields: Vec<Field> = schema
        .fields()
        .iter()
        .map(|field| field.as_ref().clone())
        .collect();
    fields.push(Field::new("required_later", DataType::Utf8, false));
    let top = Schema::new(fields).with_metadata(schema.metadata().clone());
    assert!(
        check_document_changes_schema(&top).is_err(),
        "non-nullable top-level addition"
    );

    let weakened: Vec<Field> = schema
        .fields()
        .iter()
        .map(|field| {
            if field.name() == "readers" {
                field
                    .as_ref()
                    .clone()
                    .with_data_type(DataType::List(Arc::new(Field::new(
                        "element",
                        DataType::Utf8,
                        true,
                    ))))
            } else {
                field.as_ref().clone()
            }
        })
        .collect();
    let weakened = Schema::new(weakened).with_metadata(schema.metadata().clone());
    let error = check_document_changes_schema(&weakened).expect_err("nullable list items");
    assert!(error.to_string().contains("readers[]"), "{error}");

    // List item names do not matter (pyarrow may call them "item" or "element").
    let renamed: Vec<Field> = schema
        .fields()
        .iter()
        .map(|field| {
            if field.name() == "labels" {
                field
                    .as_ref()
                    .clone()
                    .with_data_type(DataType::List(Arc::new(Field::new(
                        "element",
                        DataType::Utf8,
                        false,
                    ))))
            } else {
                field.as_ref().clone()
            }
        })
        .collect();
    let renamed = Schema::new(renamed).with_metadata(schema.metadata().clone());
    assert!(check_document_changes_schema(&renamed).is_ok());
}

/// A change applied to a fixture document.
type Mutation = Box<dyn Fn(&mut Value)>;

/// Semantic validation refuses bad documents without echoing their values.
#[test]
fn semantic_violations_are_refused_without_echoing_values() {
    let base = common::read_json("fixtures/contracts/connector-batch/document-changes.json");
    let sentinel = "SENTINEL-c0ffee";
    let cases: Vec<(&str, Mutation)> = vec![
        (
            "upsert without revision",
            Box::new(|v| {
                v["body"]["changes"][0]
                    .as_object_mut()
                    .expect("object")
                    .remove("source_revision");
            }),
        ),
        (
            "reader without prefix",
            Box::new(move |v| {
                v["body"]["changes"][0]["readers"] = json!([sentinel]);
            }),
        ),
        (
            "attribute without equals sign",
            Box::new(move |v| {
                v["body"]["changes"][0]["attributes"] = json!([sentinel]);
            }),
        ),
        (
            "duplicate document",
            Box::new(|v| {
                let first = v["body"]["changes"][0].clone();
                v["body"]["changes"]
                    .as_array_mut()
                    .expect("array")
                    .push(first);
            }),
        ),
        (
            "kind does not match body",
            Box::new(|v| v["kind"] = json!("members")),
        ),
        (
            "too many labels",
            Box::new(|v| {
                v["body"]["changes"][0]["metadata"]["labels"] = json!(vec!["x"; 33]);
            }),
        ),
        (
            "oversized connector map",
            Box::new(move |v| {
                v["body"]["changes"][0]["metadata"]["connector_map"] =
                    json!({ "blob": sentinel.repeat(2000) });
            }),
        ),
        (
            "delete with sections",
            Box::new(|v| {
                v["body"]["changes"][1]["sections"] = json!([{ "text": "x" }]);
            }),
        ),
        (
            // 1e47 is beyond `f32` and reads as an infinity.
            "non-finite section vector",
            Box::new(|v| v["body"]["changes"][0]["sections"][0]["vector"][1] = json!(1e47)),
        ),
    ];
    for (case, mutate) in cases {
        let mut document = base.clone();
        mutate(&mut document);
        let error = parse::<ConnectorBatch>(&document).expect_err(case);
        assert!(
            matches!(error, ContractError::Invalid { .. }),
            "{case}: {error}"
        );
        assert!(
            !error.to_string().contains(sentinel),
            "{case}: error echoes a value: {error}"
        );
    }

    for (field, value) in [
        ("last", json!(false)),
        ("listing_id", json!("")),
        ("root_ids", json!([format!(" {sentinel}")])),
        ("root_ids", json!(vec!["x"; 16_385])),
    ] {
        let mut batch = common::read_json("fixtures/contracts/connector-batch/listing.json");
        let mut stored = common::read_json("fixtures/contracts/prepared-envelope/reconcile.json");
        batch["body"][field] = value.clone();
        stored["payload"][field] = value;
        for error in [
            parse::<ConnectorBatch>(&batch).expect_err(field),
            parse::<PreparedEnvelope>(&stored).expect_err(field),
        ] {
            assert!(matches!(error, ContractError::Invalid { .. }));
            assert!(!error.to_string().contains(sentinel));
        }
    }

    // A current publication/envelope always records settings, including the
    // default BGE-M3 model, and checks its fingerprint against those settings.
    for (file, pointer) in [
        (
            "fixtures/contracts/content-manifest/manifest.json",
            "/settings/embedding",
        ),
        (
            "fixtures/contracts/prepared-envelope/content.json",
            "/payload/embedding",
        ),
    ] {
        let fixture = common::read_json(file);
        for mutation in ["missing", "prefix", "fingerprint"] {
            let mut invalid = fixture.clone();
            let embedding = invalid.pointer_mut(pointer).unwrap();
            match mutation {
                "missing" => {
                    embedding.as_object_mut().unwrap().remove("settings");
                }
                "prefix" => {
                    embedding["settings"]["roles"]["document"]["prefix"] = json!(sentinel);
                }
                _ => embedding["fingerprint"] = json!(format!("sha256:{}", "0".repeat(64))),
            }
            let error = if pointer == "/settings/embedding" {
                parse::<ContentManifest>(&invalid).unwrap_err()
            } else {
                parse::<PreparedEnvelope>(&invalid).unwrap_err()
            };
            assert!(!error.to_string().contains(sentinel), "{error}");
        }
        let mut old = fixture;
        old["schema_version"] = json!(if pointer == "/settings/embedding" {
            "2.2"
        } else {
            "4.0"
        });
        let error = if pointer == "/settings/embedding" {
            parse::<ContentManifest>(&old).unwrap_err()
        } else {
            parse::<PreparedEnvelope>(&old).unwrap_err()
        };
        assert!(matches!(error, ContractError::UnsupportedMajor { .. }));
    }

    let mut envelope = common::read_json("fixtures/contracts/prepared-envelope/content.json");
    envelope["sequence"] = json!(43);
    assert!(
        parse::<PreparedEnvelope>(&envelope).is_err(),
        "envelope ID must follow its derivation"
    );

    // A condition and a write by filter are read at the one version.
    let mut conditional = common::read_json("fixtures/contracts/prepared-envelope/content.json");
    conditional["payload"]["documents"][0]["condition"] =
        json!({"field": "price", "op": "lt", "value": 1});
    assert!(parse::<PreparedEnvelope>(&conditional).is_ok());

    let mut by_filter = common::read_json("fixtures/contracts/prepared-envelope/content.json");
    by_filter["payload"]["filter_writes"] = json!({
        "source_revision": "rev-1",
        "revision_order": 1,
        "delete": {"field": "price", "op": "lt", "value": 1},
    });
    assert!(parse::<PreparedEnvelope>(&by_filter).is_ok());

    // A patch vector is finite, like a section's, and its readers are hashed.
    let mut patched = common::read_json("fixtures/contracts/prepared-envelope/content.json");
    let hashed_token = format!("tok:{}", "a".repeat(64));
    patched["payload"]["documents"][0]["intent"] = json!("patch");
    patched["payload"]["documents"][0]["records"] = json!(0);
    patched["payload"]["documents"][0]["patch"] = json!({
        "readers": [hashed_token],
        "text": "x",
        "vector": [0.5, 1.0],
        "attributes": {},
    });
    parse::<PreparedEnvelope>(&patched).expect("a finite patch vector and hashed reader");
    patched["payload"]["documents"][0]["patch"]["vector"][1] = json!(1e47);
    let error = parse::<PreparedEnvelope>(&patched).unwrap_err();
    assert!(error.to_string().contains("non-finite"), "{error}");

    patched["payload"]["documents"][0]["patch"]["vector"][1] = json!(1.0);
    patched["payload"]["documents"][0]["patch"]["readers"] = json!(["usr:alice"]);
    let error = parse::<PreparedEnvelope>(&patched).unwrap_err();
    assert!(error.to_string().contains("hashed"), "{error}");
    assert!(!error.to_string().contains("alice"), "{error}");

    let mut filter_patch = common::read_json("fixtures/contracts/prepared-envelope/content.json");
    filter_patch["payload"]["filter_writes"] = json!({
        "source_revision": "rev-1",
        "revision_order": 1,
        "patch": {
            "filter": {"field": "price", "op": "lt", "value": 1},
            "values": {"readers": ["grp:secret-team"], "attributes": {}},
        },
    });
    let error = parse::<PreparedEnvelope>(&filter_patch).unwrap_err();
    assert!(error.to_string().contains("hashed"), "{error}");
    assert!(!error.to_string().contains("secret-team"), "{error}");

    let base_artifact = common::read_json("fixtures/contracts/identity-artifact/artifact.json");
    let mut artifact = base_artifact.clone();
    artifact["principals"][0]["tokens"] = json!([0, 99]);
    assert!(
        parse::<IdentityArtifact>(&artifact).is_err(),
        "token index out of range"
    );
    artifact = base_artifact.clone();
    artifact["hashing_key_mac"] = json!("raw-key-sentinel");
    let error = parse::<IdentityArtifact>(&artifact).unwrap_err();
    assert!(!error.to_string().contains("raw-key-sentinel"));

    // Only hashed keys and tokens: raw identities are refused without echo.
    for (field, raw) in [
        ("/tokens/0", "usr:ada.novak"),
        ("/tokens/1", "grp:security"),
        ("/tokens/2", "tok:0123abcd"),
        ("/principals/0/key", "ada.novak@acme.example"),
        ("/principals/1/key", "usr:bo"),
    ] {
        let mut artifact = base_artifact.clone();
        *artifact.pointer_mut(field).expect("fixture field") = json!(raw);
        let error = parse::<IdentityArtifact>(&artifact).expect_err(raw);
        assert!(
            matches!(error, ContractError::Invalid { .. }),
            "{field}: {error}"
        );
        assert!(
            !error.to_string().contains(raw),
            "{field}: error echoes the raw value: {error}"
        );
    }

    let mut manifest = common::read_json("fixtures/contracts/content-manifest/manifest.json");
    manifest["indexes"]
        .as_array_mut()
        .expect("array")
        .retain(|index| index["name"] != "readers_idx");
    assert!(
        parse::<ContentManifest>(&manifest).is_err(),
        "publication without a readers index"
    );

    // Type errors report a position and category only.
    let mut typed = base.clone();
    typed["body"]["changes"][0]["root_id"] = json!({ "nested": sentinel });
    let error = parse::<ConnectorBatch>(&typed).expect_err("type error");
    assert!(matches!(error, ContractError::Malformed { .. }), "{error}");
    assert!(!error.to_string().contains(sentinel), "{error}");
}

/// A stored head, manifest and prepared envelope bound the references they
/// carry: no empty or oversized one, no object key outside its root, no
/// position of zero. Their golden fixtures stay valid.
#[test]
fn stored_references_are_bounded() {
    use fyrr_core::connector::SyncKind;
    use fyrr_core::envelope::leased_envelope_id;
    use fyrr_core::publication::ServingHead;

    let (head, manifest) = ("serving-head/head", "content-manifest/manifest");
    let (permissions, members, content) = (
        "prepared-envelope/permissions",
        "prepared-envelope/members",
        "prepared-envelope/content",
    );
    let long = "x".repeat(513);
    let id = leased_envelope_id("ns", "docs", SyncKind::Content, 1, 0, None, 0);
    let cursor = "connector-cursor/cursor";
    let link = |source, kind, seq| leased_envelope_id("acme", source, kind, seq, 0, None, 2);
    let last = link("gdrive-main", SyncKind::Content, 40);
    let mut state = common::read_json(&format!("{FIXTURES}/{cursor}.json"));
    // Recovery may leave the watermark behind the sequence and no holder.
    state["last"] = json!({"sequence": 40, "id": last});
    state["lease"] = json!({"holder": "", "epoch": 2, "expires_at": "1970-01-01T00:00:00Z"});
    let mut envelope = common::read_json(&format!("{FIXTURES}/{content}.json"));
    envelope["previous"] = json!(link("jira-eng", SyncKind::Content, 40));
    parse::<PreparedEnvelope>(&envelope).unwrap();
    let cases = [
        (cursor, "/last/id", json!("a/../b")),
        (cursor, "/last/id", json!(long)),
        (cursor, "/last/id", json!(id)),
        (cursor, "/last/sequence", json!(39)),
        (cursor, "/sequence", json!(39)),
        (cursor, "/lease/epoch", json!(0)),
        (cursor, "/lease/holder", json!(long)),
        (cursor, "/lease/expires_at", json!("2030-01-01T00:00:00Z")),
        (content, "/previous", json!("a/../b")),
        (content, "/previous", json!(long)),
        (content, "/previous", json!(last)),
        (
            content,
            "/previous",
            json!(link("jira-eng", SyncKind::Permissions, 40)),
        ),
        (
            content,
            "/previous",
            json!(link("jira-eng", SyncKind::Content, 42)),
        ),
        (head, "/writes", Value::Null),
        (head, "/writes/generation", json!(1)),
        (head, "/content/publication_id", json!("")),
        (head, "/content/manifest", json!("/publications/p.json")),
        (head, "/content/manifest", json!("publications/../p.json")),
        (head, "/content/sequence", json!(0)),
        (head, "/policy/object", json!("")),
        (head, "/policy/object", json!("/policy/g.json")),
        (head, "/identity/object", json!("identity/../g.json")),
        (head, "/identity/object", json!("a/".repeat(513))),
        (head, "/lease/holder", json!("")),
        (head, "/lease/epoch", json!(0)),
        (head, "/rejected_envelope_ids", json!(["not-an-envelope"])),
        (head, "/rejected_envelope_ids", json!([id, id])),
        (manifest, "/sequence", json!(0)),
        (manifest, "/identity/digest", json!("sha256:é")),
        (manifest, "/policy/digest", json!("")),
        (manifest, "/policy/object", json!("")),
        (manifest, "/policy/object", json!("policy//g.json")),
        (manifest, "/identity/object", json!("/identity/g.json")),
        (manifest, "/identity/object", json!("x".repeat(1025))),
        (manifest, "/files/0/path", json!("x".repeat(1025))),
        (manifest, "/files/0/path", json!("")),
        (manifest, "/files/0/path", json!("data//x.lance")),
        (manifest, "/files/0/path", json!("data/../x.lance")),
        (manifest, "/files/0/path", json!("data/\u{0}.lance")),
        (permissions, "/payload/documents/0/root_id", json!("")),
        (
            permissions,
            "/payload/documents/0/permission_revision",
            json!(long),
        ),
        (permissions, "/payload/documents/0/containers", json!([""])),
        (
            permissions,
            "/payload/container_grants/0/container_id",
            json!(""),
        ),
        (
            permissions,
            "/payload/container_grants/0/container_kind",
            json!(long),
        ),
        (
            permissions,
            "/payload/container_grants/0/permission_revision",
            json!(""),
        ),
        (members, "/payload/snapshot_id", json!("")),
        (
            members,
            "/payload/snapshot_object",
            json!("/members/a.json"),
        ),
        (
            members,
            "/payload/snapshot_object",
            json!("members/./a.json"),
        ),
        (content, "/payload/fragments/0/files/0/path", json!("")),
        (
            content,
            "/payload/fragments/0/files/0/path",
            json!("data/../x.lance"),
        ),
        (
            content,
            "/payload/fragments/0/files/0/path",
            json!("x".repeat(1025)),
        ),
    ];
    let refused = |file: &str, value: &Value| match file {
        f if f == cursor => parse::<fyrr_core::connector::CursorState>(value).is_err(),
        f if f == head => parse::<ServingHead>(value).is_err(),
        f if f == manifest => parse::<ContentManifest>(value).is_err(),
        _ => parse::<PreparedEnvelope>(value).is_err(),
    };
    for (file, pointer, bad) in cases {
        let mut value = if file == cursor {
            state.clone()
        } else {
            common::read_json(&format!("{FIXTURES}/{file}.json"))
        };
        assert!(!refused(file, &value), "{file}");
        match value.pointer_mut(pointer) {
            Some(field) => *field = bad,
            None => value[pointer.trim_start_matches('/')] = bad,
        }
        assert!(refused(file, &value), "{file}{pointer}");
    }
    // Non-ASCII names and multi-segment paths longer than MAX_ID_BYTES are valid keys.
    let mut value = common::read_json(&format!("{FIXTURES}/{manifest}.json"));
    value["files"][0]["path"] = json!("data/é😀.lance");
    assert!(!refused(manifest, &value));
    let seg = "a".repeat(170);
    let long_path = format!("data/{seg}/{seg}/{seg}");
    assert!(long_path.len() > 512);
    value["files"][0]["path"] = json!(long_path);
    assert!(!refused(manifest, &value));
    // The key limit is MAX_OBJECT_KEY_BYTES, itself accepted.
    value["files"][0]["path"] = json!("x".repeat(fyrr_core::limits::MAX_OBJECT_KEY_BYTES));
    value["identity"]["object"] = value["files"][0]["path"].clone();
    assert!(!refused(manifest, &value));
}

/// A contract is read from its stored bytes, so a key written twice is
/// refused rather than resolved to one of its values.
#[test]
fn a_repeated_key_is_refused() {
    use fyrr_core::publication::ServingHead;
    let text = common::read("fixtures/contracts/serving-head/head.json");
    parse_contract::<ServingHead>(text.as_bytes()).expect("fixture");
    let repeated = text.replacen(
        "\"namespace\": \"acme\",",
        "\"namespace\": \"acme\",\n  \"namespace\": \"other\",",
        1,
    );
    let error = parse_contract::<ServingHead>(repeated.as_bytes()).expect_err("repeated key");
    assert!(
        matches!(error, ContractError::Malformed { line: 4, .. }),
        "{error}"
    );
}

/// Settings that cannot be read are refused with the reason, not as missing.
#[test]
fn unreadable_settings_report_why() {
    let text = common::read("fixtures/contracts/policy-artifact/valid.json");
    let unreadable = text.replacen("\"dimensions\": 1024", "\"dimensions\": 1e999", 1);
    assert_ne!(unreadable, text);
    let error = parse_contract::<PolicyArtifact>(unreadable.as_bytes()).expect_err("1e999");
    assert_eq!(
        error,
        ContractError::Invalid {
            contract: PolicyArtifact::NAME,
            message: "settings cannot be read: number out of range".into(),
        }
    );
    // A JSON object using serde_json's internal RawValue marker inside settings
    // is refused without echoing the marker's value.
    let sentinel = "987654321012345";
    let marker = text.replacen(
        "\"dimensions\": 1024",
        &format!("\"dimensions\": {{\"$serde_json::private::RawValue\": {sentinel}}}"),
        1,
    );
    let error = parse_contract::<PolicyArtifact>(marker.as_bytes()).expect_err("RawValue marker");
    assert!(!error.to_string().contains(sentinel), "{error}");
    // Even if settings itself is a RawValue marker with an invalid numeric
    // value, check_complete refuses it without echoing the number.
    let top_marker = format!(
        "{{\"schema_version\":\"{}\",\"namespace\":\"acme\",\"generation\":1,\"settings\":{{\"$serde_json::private::RawValue\":{sentinel}}},\"fixed_grants\":{{}}}}",
        PolicyArtifact::VERSION
    );
    let error =
        parse_contract::<PolicyArtifact>(top_marker.as_bytes()).expect_err("top RawValue marker");
    assert!(!error.to_string().contains(sentinel), "{error}");
}

/// A field of the wrong type is reported at its line and column in the
/// stored document.
#[test]
fn a_data_error_reports_its_position() {
    use fyrr_core::publication::ServingHead;
    let text = common::read("fixtures/contracts/serving-head/head.json");
    let wrong = text.replacen("\"sequence\": 42,", "\"sequence\": \"42\",", 1);
    let error = parse_contract::<ServingHead>(wrong.as_bytes()).expect_err("type error");
    assert_eq!(
        error,
        ContractError::Malformed {
            contract: ServingHead::NAME,
            line: 6,
            column: 20,
            category: "unexpected field type or value",
        }
    );
    // A type error inside stored settings also reports its absolute position in
    // the document rather than a position relative to the settings object.
    let policy = common::read("fixtures/contracts/policy-artifact/valid.json");
    let wrong_dimensions = policy.replacen("\"dimensions\": 1024,", "\"dimensions\": \"1024\",", 1);
    let error =
        parse_contract::<PolicyArtifact>(wrong_dimensions.as_bytes()).expect_err("dimensions type");
    assert_eq!(
        error,
        ContractError::Malformed {
            contract: PolicyArtifact::NAME,
            line: 8,
            column: 26,
            category: "unexpected field type or value",
        }
    );
}

#[test]
fn unknown_arrow_field_names_are_not_diagnostics() {
    use arrow_schema::{DataType, Field, Schema};
    use fyrr_core::connector::{check_document_changes_schema, document_changes_arrow_schema};
    let original = document_changes_arrow_schema();
    let mut fields: Vec<_> = original.fields().iter().cloned().collect();
    fields.push(std::sync::Arc::new(Field::new(
        "PRIVATE-extra-field",
        DataType::Utf8,
        false,
    )));
    let schema = Schema::new_with_metadata(fields, original.metadata().clone());
    let error = check_document_changes_schema(&schema)
        .unwrap_err()
        .to_string();
    assert!(
        error.contains(&format!("[{}]", original.fields().len())),
        "{error}"
    );
    assert!(error.contains("must be nullable"), "{error}");
    assert!(!error.contains("PRIVATE-extra-field"), "{error}");
}

/// What readers need of an identity does not depend on the record of the writer:
/// it may be absent, or of a form that this build does not know.
#[test]
fn an_identity_is_read_whatever_its_inputs_are() {
    let file = "fixtures/contracts/identity-artifact/artifact.json";
    let current: IdentityArtifact = parse(&common::read_json(file)).unwrap();
    assert!(current.inputs.is_some());
    let mut kind = common::read_json(file);
    kind["inputs"][0]["kind"] = json!("of a newer release");
    let mut absent = common::read_json(file);
    absent.as_object_mut().unwrap().remove("inputs");
    let mut pointer = common::read_json(file);
    pointer["inputs"] = json!({"object": "inputs/27.json"});
    let mut shape = common::read_json(file);
    shape["inputs"][1]["object"] = json!(7);
    for document in [kind, absent, pointer, shape] {
        let read: IdentityArtifact = parse(&document).unwrap();
        let expected = IdentityArtifact {
            inputs: None,
            ..current.clone()
        };
        assert_eq!(read, expected, "{document}");
    }
    // No other required field may be absent.
    for field in ["namespace", "generation", "hashing", "tokens", "principals"] {
        let mut document = common::read_json(file);
        document.as_object_mut().unwrap().remove(field);
        assert!(parse::<IdentityArtifact>(&document).is_err(), "{field}");
    }
    // Without its marker the identity holds no directory read.
    let mut unmarked = common::read_json(file);
    unmarked.as_object_mut().unwrap().remove("directory");
    assert!(!parse::<IdentityArtifact>(&unmarked).unwrap().directory);
}

#[test]
fn identity_groups_and_subject_bindings_fail_closed() {
    let mut value = common::read_json("fixtures/contracts/identity-artifact/artifact.json");
    let artifact = parse::<IdentityArtifact>(&value).unwrap();
    value["principals"][0]["groups"] = json!([0]);
    value["subjects"] = json!([{"subject":format!("key:{}", "a".repeat(64)),
        "principal":artifact.principals[0].key}]);
    assert!(parse::<IdentityArtifact>(&value).is_ok());
    for groups in [json!([999]), json!([0, 0])] {
        let mut invalid = value.clone();
        invalid["principals"][0]["groups"] = groups;
        assert!(parse::<IdentityArtifact>(&invalid).is_err());
    }
    let mut invalid = value.clone();
    invalid["subjects"][0]["principal"] = json!(format!("key:{}", "f".repeat(64)));
    assert!(parse::<IdentityArtifact>(&invalid).is_err());
    let duplicate = value["subjects"][0].clone();
    value["subjects"].as_array_mut().unwrap().push(duplicate);
    assert!(parse::<IdentityArtifact>(&value).is_err());
}

/// A repeated token, principal key or subject is refused with the error of
/// the first entry that fails, as its list is read in order.
#[test]
fn identity_duplicates_are_refused_at_the_first_entry_that_fails() {
    let base = common::read_json("fixtures/contracts/identity-artifact/artifact.json");
    let artifact = parse::<IdentityArtifact>(&base).unwrap();
    let refusal = |value: &Value| {
        let parsed = parse::<IdentityArtifact>(value);
        let indexed = parse::<fyrr_core::identity::IndexedIdentity>(value);
        match (parsed, indexed) {
            (
                Err(ContractError::Invalid { message, .. }),
                Err(ContractError::Invalid { message: same, .. }),
            ) => {
                assert_eq!(message, same);
                message
            }
            (parsed, indexed) => panic!("not refused as invalid: {parsed:?} {indexed:?}"),
        }
    };
    let token = &artifact.tokens[0];
    let other_token = &artifact.tokens[1];
    assert!(other_token < token);
    for (tokens, expected) in [
        (json!([token, token, "tok:bad"]), "tokens has duplicates"),
        (
            json!([token, other_token, token, "tok:bad"]),
            "tokens has duplicates",
        ),
        (
            json!([token, "tok:bad", token]),
            "tokens[1] is not a hashed token (tok:<64 hex>)",
        ),
        (
            json!([token, other_token, "tok:bad", other_token]),
            "tokens[2] is not a hashed token (tok:<64 hex>)",
        ),
    ] {
        let mut value = base.clone();
        value["tokens"] = tokens;
        value["principals"][0]["tokens"] = json!([0]);
        value["principals"][1]["tokens"] = json!([0]);
        assert_eq!(refusal(&value), expected);
    }
    let mut value = base.clone();
    value["principals"][1]["key"] = base["principals"][0]["key"].clone();
    assert_eq!(refusal(&value), "principals[1]: duplicate key");
    value["principals"][0]["tokens"] = json!([99]);
    assert_eq!(refusal(&value), "principals[0]: token index out of range");
    // Two repeated keys where the earlier-sorting key repeats later in stored
    // order: the first stored duplicate wins, even if an earlier principal has
    // invalid group membership.
    let mut value = base.clone();
    let k_hi = format!("key:{}", "d".repeat(64));
    let k_lo = format!("key:{}", "1".repeat(64));
    let k_mid = format!("key:{}", "7".repeat(64));
    value["principals"] = json!([
        {"key": k_lo, "tokens": [0], "groups": [1]},
        {"key": k_hi, "tokens": [0]},
        {"key": k_mid, "tokens": [0]},
        {"key": k_hi, "tokens": [0]},
        {"key": k_lo, "tokens": [0]},
    ]);
    assert_eq!(refusal(&value), "principals[3]: duplicate key");
    let mut value = base.clone();
    let binding = json!({"subject":format!("key:{}", "a".repeat(64)),
        "principal":artifact.principals[1].key});
    let earlier_binding = json!({"subject":format!("key:{}", "2".repeat(64)),
        "principal":artifact.principals[0].key});
    value["subjects"] = json!([binding, binding]);
    assert_eq!(refusal(&value), "subject binding invalid");
    value["subjects"] = json!([binding, earlier_binding, binding]);
    assert_eq!(refusal(&value), "subject binding invalid");
    value["subjects"] = json!([{"subject":format!("key:{}", "a".repeat(64)),
        "principal":format!("key:{}", "f".repeat(64))}]);
    assert_eq!(refusal(&value), "subject binding invalid");
    value["subjects"] = json!([earlier_binding, binding]);
    assert!(parse::<IdentityArtifact>(&value).is_ok());
    assert!(parse::<fyrr_core::identity::IndexedIdentity>(&value).is_ok());
    value["subjects"] = json!([binding, earlier_binding]);
    assert!(parse::<IdentityArtifact>(&value).is_ok());
    assert!(parse::<fyrr_core::identity::IndexedIdentity>(&value).is_ok());
    // Multiple subjects mapping to the same principal and colliding 8-byte
    // principal prefixes both validate via the merge-join and binary-search paths.
    let shared_a = format!("key:01234567{}", "a".repeat(56));
    let shared_b = format!("key:01234567{}", "b".repeat(56));
    let mut multi = base.clone();
    multi["principals"] = json!([
        {"key": shared_b, "tokens": [0]},
        {"key": shared_a, "tokens": [0]},
        {"key": artifact.principals[0].key, "tokens": [0]},
    ]);
    multi["subjects"] = json!([
        {"subject": format!("key:{}", "c".repeat(64)), "principal": shared_b},
        {"subject": format!("key:{}", "b".repeat(64)), "principal": shared_b},
        {"subject": format!("key:{}", "a".repeat(64)), "principal": shared_a},
    ]);
    assert!(parse::<IdentityArtifact>(&multi).is_ok());
    assert!(parse::<fyrr_core::identity::IndexedIdentity>(&multi).is_ok());
    // Small subjects list relative to principals exercises the binary-search branch.
    let mut sparse = base.clone();
    let extra_principals: Vec<Value> = (0..20)
        .map(|i| json!({"key": format!("key:{i:064x}"), "tokens": [0]}))
        .collect();
    sparse["principals"] = Value::Array(extra_principals);
    sparse["subjects"] = json!([
        {"subject": format!("key:{}", "e".repeat(64)), "principal": format!("key:{:064x}", 17)},
    ]);
    assert!(parse::<IdentityArtifact>(&sparse).is_ok());
    assert!(parse::<fyrr_core::identity::IndexedIdentity>(&sparse).is_ok());
    sparse["subjects"] = json!([
        {"subject": format!("key:{}", "e".repeat(64)), "principal": format!("key:{:064x}", 99)},
    ]);
    assert_eq!(refusal(&sparse), "subject binding invalid");
}

#[test]
fn source_email_without_evidence_is_unverified_and_written_without_it() {
    use fyrr_core::connector::{EmailVerification, SourceUser};
    let unverified = json!({"id":"source-user", "email":"user@example.test", "active":true});
    let user: SourceUser = serde_json::from_value(unverified.clone()).unwrap();
    assert_eq!(user.email_verification, EmailVerification::Unverified);
    assert_eq!(serde_json::to_value(user).unwrap(), unverified);
    for evidence in ["verified_corporate", "verified_personal"] {
        let mut value = unverified.clone();
        value["email_verification"] = json!(evidence);
        let parsed: SourceUser = serde_json::from_value(value.clone()).unwrap();
        assert_eq!(serde_json::to_value(parsed).unwrap(), value);
    }
    let mut invalid = unverified;
    invalid["email_verification"] = json!("assumed");
    assert!(serde_json::from_value::<SourceUser>(invalid).is_err());
}

#[test]
fn provider_version_cases() {
    use fyrr_core::provider::{SDK_SERIES, SdkIncompatibility, SdkSeries, SdkVersion, check_sdk};
    let version = |text: &str| text.parse::<SdkVersion>().unwrap();
    for (text, installed, expected) in [
        ("1.20.3", false, Some("1.20.3")),
        ("1.0", false, None),
        ("1.0.0.0", false, None),
        ("01.0.0", false, None),
        ("1.a.0", false, None),
        ("", false, None),
        ("1..0", false, None),
        ("v1.0.0", false, None),
        ("1.2", true, Some("1.2.0")),
        ("0.1+build.9", true, Some("0.1.0")),
        ("1.2rc1.9", true, Some("1.2.0")),
        ("1.2.dev3", true, Some("1.2.0")),
        ("1.2.3+build.9", true, Some("1.2.3")),
        ("1.2.3", true, Some("1.2.3")),
        ("1.2.3rc1", true, Some("1.2.3")),
        ("1.2.3.post1", true, Some("1.2.3")),
        ("2.0.0.dev3", true, Some("2.0.0")),
        ("dev", true, None),
        ("1", true, None),
    ] {
        let actual = if installed {
            SdkVersion::parse_installed(text)
        } else {
            text.parse()
        };
        assert_eq!(
            actual.ok().map(|v| v.to_string()).as_deref(),
            expected,
            "{text}, installed={installed}"
        );
    }
    for (text, series) in [
        ("0.1.0", SdkSeries::Initial { minor: 1 }),
        ("0.1.7", SdkSeries::Initial { minor: 1 }),
        ("0.2.0", SdkSeries::Initial { minor: 2 }),
        ("0.0.3", SdkSeries::Initial { minor: 0 }),
        ("1.0.0", SdkSeries::Stable { major: 1 }),
        ("1.4.2", SdkSeries::Stable { major: 1 }),
        ("2.0.0", SdkSeries::Stable { major: 2 }),
    ] {
        assert_eq!(version(text).series(), series, "{text}");
    }
    assert_eq!(SdkSeries::Initial { minor: 1 }.to_string(), "0.1");
    assert_eq!(SdkSeries::Stable { major: 3 }.to_string(), "3");
    assert_eq!(SDK_SERIES, SdkSeries::Initial { minor: 1 });
    let other = |minimum: &str| {
        Err(SdkIncompatibility::OtherSeries {
            required: version(minimum).series(),
            minimum: version(minimum),
        })
    };
    for (minimum, installed, expected) in [
        ("0.1.0", "0.1.0", Ok(())),
        ("0.1.0", "0.1.3", Ok(())),
        ("0.1.2", "0.1.3", Ok(())),
        ("0.2.0", "0.1.3", other("0.2.0")),
        ("0.0.9", "0.1.3", other("0.0.9")),
        ("1.0.0", "0.1.3", other("1.0.0")),
        (
            "0.1.4",
            "0.1.3",
            Err(SdkIncompatibility::TooOld {
                minimum: version("0.1.4"),
                installed: version("0.1.3"),
            }),
        ),
    ] {
        assert_eq!(
            check_sdk(version(minimum), version(installed)),
            expected,
            "{minimum}, {installed}"
        );
    }
    // Provider metadata of another major is refused.
    let mut other = common::read_json("fixtures/contracts/connector-provider/provider.json");
    other["schema_version"] = json!("1.0");
    assert!(matches!(
        parse::<ProviderInfo>(&other),
        Err(ContractError::UnsupportedMajor { .. })
    ));
}

/// A directory snapshot refuses a repeated user key or token, a repeated group
/// token, a token that names a user and a group, and an unhashed member; each
/// kind keeps its message.
#[test]
fn directory_snapshot_refuses_repeated_tokens_with_the_message_of_their_kind() {
    use fyrr_core::directory::{DirectoryGroup, DirectorySnapshot, DirectoryUser};
    use fyrr_core::identity::HashingScheme;

    let hashed = |prefix: &str, n: u32| format!("{prefix}{n:064x}");
    let user = |key: u32, token: u32| DirectoryUser {
        key: hashed("key:", key),
        token: hashed("tok:", token),
        active: true,
        aliases: vec![],
        subjects: vec![],
    };
    let group = |token: u32, members: Vec<String>| DirectoryGroup {
        token: hashed("tok:", token),
        members,
    };
    let snapshot = |users: Vec<DirectoryUser>, groups: Vec<DirectoryGroup>| DirectorySnapshot {
        schema_version: DirectorySnapshot::VERSION,
        namespace: "ns".into(),
        provider: "scim".into(),
        built_at: chrono::DateTime::from_timestamp(0, 0).unwrap(),
        hashing: HashingScheme {
            algorithm: "hmac-sha256".into(),
            key_id: "k1".into(),
        },
        users,
        groups,
        links: vec![],
        state: None,
    };
    let member = hashed("key:", 1);
    let valid = snapshot(
        vec![user(1, 1), user(2, 2)],
        vec![
            group(3, vec![member.clone(), hashed("tok:", 4)]),
            group(4, vec![]),
        ],
    );
    assert_eq!(valid.validate(), Ok(()));
    for (users, groups, message) in [
        (
            vec![user(1, 1), user(1, 2)],
            vec![],
            "directory user invalid",
        ),
        (
            vec![user(1, 1), user(2, 1)],
            vec![],
            "directory user invalid",
        ),
        (
            vec![],
            vec![group(3, vec![]), group(3, vec![])],
            "directory group invalid",
        ),
        (
            vec![user(1, 1)],
            vec![group(1, vec![])],
            "directory group invalid",
        ),
        (
            vec![],
            vec![group(3, vec!["usr:alice".into()])],
            "directory group invalid",
        ),
    ] {
        assert_eq!(snapshot(users, groups).validate(), Err(message.into()));
    }
    // The state is a name of its own under `directory/state-`, not a path.
    let state = |object: &str| {
        let mut with = valid.clone();
        with.state = Some(fyrr_core::directory::DirectoryStatePointer {
            object: object.into(),
            digest: format!("sha256:{}", "0".repeat(64)),
        });
        with.validate()
    };
    assert_eq!(state("directory/state-1-é.json"), Ok(()));
    for object in [
        "directory/state-",
        "directory/state-/x.json",
        "directory/state-1/../x",
        "directory/state-1..json",
        "directory/state-1\u{0}.json",
        "other/state-1.json",
        &format!("directory/state-{}", "x".repeat(512)),
    ] {
        assert!(state(object).is_err(), "{object:?}");
    }
}
