//! Configuration: typed TOML with unknown fields
//! rejected, cross-field validation, secrets only as environment references
//! (never echoed), the generated JSON Schema, and value origins.

use crate::common::{self, Step, collect_constraints, render};

use std::collections::HashMap;
use std::sync::Arc;

use fyrr_core::config::{Config, Environment, LoadedConfig, Namespace, Severity, parse};
use fyrr_core::publication::PolicyArtifact;

const EXAMPLE: &str = "config/fyrr.example.toml";
const SENTINEL: &str = "SENTINEL-5ecr3t-9f1c";

/// What a namespace records of its configuration: everything but the process
/// configuration of the reranker.
fn identity(namespace: &fyrr_core::config::NamespaceConfig) -> String {
    serde_json::json!([
        namespace.settings,
        namespace.rerank.as_ref().map(|r| &r.settings)
    ])
    .to_string()
}

const RERANK: &str = "\n[namespace.rerank]\nendpoint='http://127.0.0.1:1234/rerank'\nmodel='fixture-rerank'\ncandidates=50\nweight=0.5\ndeadline='1s'\nspend_limit_microusd=100\nmax_call_cost_microusd=10\n";

#[test]
fn rerank_is_optional_capped_validated_and_bound_into_policy() {
    let base = parse(MINIMAL).unwrap();
    assert!(base.config.namespace.rerank.is_none());
    let legacy = identity(&base.config.namespace);
    let configured = parse(&format!("{MINIMAL}{RERANK}")).unwrap();
    assert!(errors(&configured).is_empty());
    let digest = identity(&configured.config.namespace);
    assert_ne!(legacy, digest);
    for (from, to, field) in [
        ("127.0.0.1", "localhost", "endpoint"),
        ("fixture-rerank", "", "model"),
        ("candidates=50", "candidates=76", "candidates"),
        ("weight=0.5", "weight=nan", "weight"),
        ("weight=0.5", "weight=-0.1", "weight"),
        ("deadline='1s'", "deadline='0ms'", "deadline"),
        ("deadline='1s'", "deadline='301s'", "deadline"),
        (
            "max_call_cost_microusd=10",
            "max_call_cost_microusd=0",
            "max_call_cost_microusd",
        ),
        (
            "max_call_cost_microusd=10\n",
            "max_call_cost_microusd=10\ntext_chars=199\n",
            "text_chars",
        ),
        (
            "max_call_cost_microusd=10\n",
            "max_call_cost_microusd=10\ntext_chars=32769\n",
            "text_chars",
        ),
    ] {
        assert_error(
            &RERANK.replace(from, to),
            &format!("namespace.rerank.{field}"),
        );
    }
    assert!(
        parse(&format!(
            "{MINIMAL}{}",
            RERANK.replace("spend_limit_microusd=100\n", "")
        ))
        .is_err()
    );
    let digest_of = |from: &str, to: &str| {
        identity(
            &parse(&format!("{MINIMAL}{}", RERANK.replace(from, to)))
                .unwrap()
                .config
                .namespace,
        )
    };
    // What decides results is bound into the policy.
    for (from, to) in [
        ("fixture-rerank", "another-model"),
        ("candidates=50", "candidates=30"),
        ("weight=0.5", "weight=1"),
        (
            "max_call_cost_microusd=10\n",
            "max_call_cost_microusd=10\ntext_chars=2000\n",
        ),
    ] {
        assert_ne!(digest, digest_of(from, to), "{from}");
    }
    // The endpoint, deadline, spend and credential are process configuration.
    for (from, to) in [
        ("1234", "1235"),
        ("deadline='1s'", "deadline='2s'"),
        ("spend_limit_microusd=100", "spend_limit_microusd=99"),
        ("max_call_cost_microusd=10", "max_call_cost_microusd=11"),
    ] {
        assert_eq!(digest, digest_of(from, to), "{from}");
    }
    let with_secret = format!("{MINIMAL}{RERANK}api_key={{env='RERANK_TEST_KEY'}}\n");
    let secret = parse(&with_secret).unwrap();
    assert_eq!(digest, identity(&secret.config.namespace));
    assert!(
        secret
            .missing_secrets(&|_: &str| None)
            .iter()
            .any(|issue| issue.path == "namespace.rerank.api_key")
    );
    let issue = parse(&with_secret.replace("{env='RERANK_TEST_KEY'}", &format!("'{SENTINEL}'")))
        .unwrap_err();
    assert!(!issue.to_string().contains(SENTINEL));
}

/// A namespace has its policy's profile and settings and the process's way to
/// the providers, as `with_settings` lays them.
#[test]
fn a_namespace_is_its_policy_over_the_process() {
    let policy: PolicyArtifact = serde_json::from_value(common::read_json(
        "fixtures/contracts/policy-artifact/valid.json",
    ))
    .unwrap();
    let mut settings = policy.settings;
    let bare = Arc::new(parse(MINIMAL).unwrap().config);
    let reranking = Arc::new(parse(&format!("{MINIMAL}{RERANK}")).unwrap().config);
    let new = |process: &Arc<Config>, settings| {
        Namespace::new(process.clone(), "other", Arc::new(settings))
    };

    // The policy records no reranker: the file's is not used.
    let stored = new(&reranking, settings.clone()).unwrap();
    assert_eq!(Some(stored.embedding().identity()), settings.embedding);
    assert_eq!(stored.rerank(), None);

    let embedding = settings.embedding.as_mut().unwrap();
    embedding.model = "policy-model".into();
    embedding.dimensions = 512;
    embedding.settings.send_dimensions = true;
    embedding.settings.roles.document.input_type = Some("passage".into());
    embedding.settings.roles.query.prefix = Some("query: ".into());
    let mut rerank = reranking.namespace.rerank.clone().unwrap();
    rerank.settings.model = "policy-rerank".into();
    settings.rerank = Some(rerank.settings.clone());

    let namespace = new(&reranking, settings.clone()).unwrap();
    let old = reranking.with_settings(&settings).unwrap();
    assert_eq!(namespace.name(), "other");
    assert!(std::ptr::eq(namespace.process(), &*reranking));
    assert_eq!(namespace.settings(), &settings.namespace);
    assert_eq!(&old.namespace.settings, &settings.namespace);
    assert_eq!(namespace.embedding(), &old.embedding);
    let profile = namespace.embedding().identity();
    let embedding = settings.embedding.as_ref().unwrap();
    assert_eq!(profile.model, embedding.model);
    assert_eq!(profile.dimensions, embedding.dimensions);
    assert_eq!(profile.settings, embedding.settings);
    assert_eq!(namespace.embedding().endpoint, reranking.embedding.endpoint);
    assert_eq!(namespace.rerank(), Some(&rerank));
    assert_eq!(old.namespace.rerank, Some(rerank));

    // A reranker the file cannot reach.
    assert!(new(&bare, settings.clone()).is_none());
    assert!(bare.with_settings(&settings).is_none());

    let configured = Namespace::configured(reranking.clone());
    assert_eq!(configured.name(), "acme");
    assert_eq!(configured.settings(), &reranking.namespace.settings);
    assert_eq!(configured.embedding(), &reranking.embedding);
    assert_eq!(configured.rerank(), reranking.namespace.rerank.as_ref());
}

/// The smallest valid file; every other section takes its defaults.
const MINIMAL: &str = r#"
[namespace]
name = "acme"
[storage]
uri = "s3://fyrr-data/acme"
[identity]
hashing_key = { env = "FYRR_IDENTITY_KEY" }
[embedding]
endpoint = "https://embeddings.example/v1"
"#;

/// MINIMAL with `keys` added to its `[identity]` table.
fn with_identity(keys: &str) -> String {
    MINIMAL.replace("[identity]\n", &format!("[identity]\n{keys}\n"))
}

/// MINIMAL with an encryption key, as every `permissions = "sync"` source needs.
fn encrypted() -> String {
    with_identity("encryption_key = { env = \"FYRR_ENCRYPTION_KEY\" }")
}

fn env(pairs: &[(&str, &str)]) -> impl Environment {
    let map: HashMap<String, String> = pairs
        .iter()
        .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
        .collect();
    move |name: &str| map.get(name).cloned()
}

#[test]
fn live_embeddings_require_explicit_bounded_spending_and_private_cache() {
    let defaults = parse(MINIMAL).unwrap();
    assert!(!defaults.config.embedding.reader_live);
    assert!(defaults.config.embedding.spend.is_none());
    let loaded = parse(&format!("{MINIMAL}\nreader_live=true\n")).unwrap();
    assert!(
        loaded
            .validate()
            .iter()
            .any(|issue| issue.path == "embedding.spend"
                && issue.message == "embedding_spend_limit_required")
    );
    let valid = format!(
        "{MINIMAL}\nmodel='test/embed'\ndimensions=512\nreader_live=true\nsend_dimensions=true\nspend={{limit_microusd=100,max_call_microusd=2}}\n[embedding.roles.query]\nprefix='query: '\ninput_type='query'\n"
    );
    assert!(errors(&parse(&valid).unwrap()).is_empty());
    for invalid in [
        valid.replace("max_call_microusd=2", "max_call_microusd=0"),
        valid.replace("max_call_microusd=2", "max_call_microusd=101"),
        valid.replace("input_type='query'", "input_type=''"),
    ] {
        assert!(!errors(&parse(&invalid).unwrap()).is_empty());
    }
}

fn errors(loaded: &LoadedConfig) -> Vec<String> {
    loaded
        .validate()
        .into_iter()
        .filter(|issue| issue.severity == Severity::Error)
        .map(|issue| issue.to_string())
        .collect()
}

/// Appends TOML to the minimal file and returns the validation errors.
fn errors_with(extra: &str) -> Vec<String> {
    let loaded =
        parse(&format!("{MINIMAL}\n{extra}")).unwrap_or_else(|issue| panic!("parse: {issue}"));
    errors(&loaded)
}

fn assert_error(extra: &str, path: &str) {
    let errors = errors_with(extra);
    assert!(
        errors.iter().any(|error| error.contains(path)),
        "expected an error at {path} for:\n{extra}\ngot {errors:#?}"
    );
}

#[test]
fn service_http_urls_require_loopback_ip_literals() {
    let base = format!(
        "{MINIMAL}\n[identity.oidc]\nissuer='https://issuer.example'\naudience='fyrr'\njwks_url='https://keys.example/jwks'\nauthorization_server='https://login.example'\n[identity.directory]\nendpoint='https://directory.example'\n[reader.http]\nlisten='127.0.0.1:8080'\npublic_url='https://reader.example/mcp'\noperator_credential={{env='FYRR_OPERATOR'}}\n"
    );
    assert!(errors(&parse(&base).unwrap()).is_empty());
    for (original, suffix, field) in [
        ("https://issuer.example", "", "identity.oidc"),
        ("https://login.example", "", "identity.oidc"),
        ("https://keys.example/jwks", "/jwks", "identity.oidc"),
        (
            "https://directory.example",
            "",
            "identity.directory.endpoint",
        ),
        (
            "https://reader.example/mcp",
            "/mcp",
            "reader.http.public_url",
        ),
    ] {
        for (host, accepted) in [("localhost", false), ("127.0.0.1", true), ("[::1]", true)] {
            let text = base.replace(original, &format!("http://{host}:8080{suffix}"));
            let issues = errors(&parse(&text).unwrap());
            if accepted {
                assert!(issues.is_empty(), "{field} at {host}: {issues:?}");
            } else {
                assert!(
                    issues.iter().any(|e| e.contains(field)),
                    "{field} at {host}: {issues:?}"
                );
            }
        }
    }
}

#[test]
fn example_and_minimal_files_are_valid() {
    let example = parse(&common::read(EXAMPLE)).expect("example parses");
    assert_eq!(errors(&example), Vec::<String>::new());
    let warnings = example.validate();
    assert!(
        warnings
            .iter()
            .any(|issue| issue.path == "sources[0].permissions"),
        "fixed connections are marked: {warnings:?}"
    );
    let minimal = parse(MINIMAL).expect("minimal parses");
    assert_eq!(errors(&minimal), Vec::<String>::new());
    assert_eq!(minimal.config.writer.purge_window.to_string(), "1d");
    assert_eq!(minimal.config.reader.concurrency, None);
    assert_eq!(minimal.config.reader.reserved_slots(), 8);
    let max_concurrency =
        parse(&format!("{MINIMAL}\n[reader]\nconcurrency = 64\n")).expect("concurrency 64 parses");
    assert_eq!(errors(&max_concurrency), Vec::<String>::new());
    assert_eq!(max_concurrency.config.reader.reserved_slots(), 64);
    let over_concurrency =
        parse(&format!("{MINIMAL}\n[reader]\nconcurrency = 65\n")).expect("concurrency 65 parses");
    assert!(
        errors(&over_concurrency)
            .iter()
            .any(|msg| msg.contains("reader.concurrency")),
        "concurrency above 64 must be refused: {:?}",
        errors(&over_concurrency)
    );
    assert_eq!(minimal.config.writer.threads, None);
    let bounded = parse(&format!("{MINIMAL}\n[writer]\nthreads = 2\n")).expect("threads parse");
    assert_eq!(errors(&bounded), Vec::<String>::new());
    assert_eq!(bounded.config.writer.threads, Some(2));
    assert_eq!(minimal.config.reader.instructions, None);
    assert_eq!(
        minimal.config.reader.served_instructions(),
        Some(fyrr_core::mcp::SERVER_INSTRUCTIONS)
    );
    for (setting, served) in [("\"Search first.\"", Some("Search first.")), ("\"\"", None)] {
        let parsed = parse(&format!("{MINIMAL}\n[reader]\ninstructions = {setting}\n"))
            .expect("instructions parse");
        assert_eq!(errors(&parsed), Vec::<String>::new());
        assert_eq!(parsed.config.reader.served_instructions(), served);
    }
    let longest = format!(
        "{MINIMAL}\n[reader]\ninstructions = \"{}\"\n",
        "é".repeat(4096)
    );
    assert_eq!(
        errors(&parse(&longest).expect("parses")),
        Vec::<String>::new()
    );
    assert_eq!(
        minimal.config.reader.mcp_format,
        fyrr_core::config::McpFormat::Structured
    );
    let compact = parse(&format!("{MINIMAL}\n[reader]\nmcp_format = \"compact\"\n"))
        .expect("mcp_format parses");
    assert_eq!(errors(&compact), Vec::<String>::new());
    assert_eq!(
        compact.config.reader.mcp_format,
        fyrr_core::config::McpFormat::Compact
    );
    assert!(parse(&format!("{MINIMAL}\n[reader]\nmcp_format = \"plain\"\n")).is_err());
    assert_eq!(
        minimal.config.reader.version_check_interval.to_string(),
        "30s"
    );
}

#[test]
fn example_matches_the_generated_json_schema() {
    for text in [common::read(EXAMPLE), MINIMAL.to_owned()] {
        let value: serde_json::Value = toml::from_str(&text).expect("TOML");
        common::assert_valid("schemas/config.schema.json", &value, "config");
    }
}

#[test]
fn unknown_fields_are_rejected() {
    for removed in [
        "profile = 'openai-compatible'",
        "roles.query.unknown = 'value'",
    ] {
        let text = MINIMAL.replace("[embedding]", &format!("[embedding]\n{removed}"));
        let issue = parse(&text).expect_err("unknown embedding setting");
        assert!(issue.message.contains("unknown field"), "{issue}");
    }

    for (extra, line) in [
        ("[bogus]\nx = 1", 11),
        ("[reader]\nversion_check_intervall = \"30s\"", 12),
        ("[writer.commit]\ntimer = \"60s\"", 12),
        (
            "[[sources]]\nid = \"a\"\ntype = \"jira\"\ncolor = \"blue\"",
            14,
        ),
        (
            "[[sources]]\nid = \"a\"\ntype = \"jira\"\n[sources.intervals]\nhourly = \"1h\"",
            15,
        ),
    ] {
        let issue = parse(&format!("{MINIMAL}\n{extra}")).expect_err(extra);
        assert!(issue.message.contains("unknown field"), "{extra}: {issue}");
        assert!(
            issue.path.starts_with(&format!("{line}:")),
            "{extra}: position {}",
            issue.path
        );
    }
    let issue = parse("[namespace]\nname = \"acme\"\nbucket = \"x\"").expect_err("nested unknown");
    assert!(issue.message.contains("unknown field `bucket`"), "{issue}");
}

/// The keys of `[namespace.write_api]` are fixed for the life of a namespace:
/// a mistyped one is refused, not dropped for its default. The declared ones pass.
#[test]
fn unknown_write_api_keys_are_rejected() {
    let schema = jsonschema::validator_for(&fyrr_core::schemas::config_schema()).unwrap();
    let file = |keys: &str, valid: bool| {
        let text = format!("{MINIMAL}\n[namespace.write_api]\n{keys}");
        assert_eq!(
            schema.is_valid(&toml::from_str(&text).unwrap()),
            valid,
            "{keys}"
        );
        parse(&text).unwrap()
    };
    for (keys, key) in [
        ("text_atribute = \"body\"", "text_atribute"),
        ("opn = true", "opn"),
        ("open = true\nextra = { nested = 1 }", "extra"),
    ] {
        let issues = errors(&file(keys, false));
        assert!(
            issues.iter().any(
                |issue| issue.contains(&format!("namespace.write_api.{key}"))
                    && issue.contains(&format!("unknown field `{key}`"))
            ),
            "{keys}: {issues:?}"
        );
    }
    let declared = file("text_attribute = \"body\"\nopen = true", true);
    assert_eq!(errors(&declared), Vec::<String>::new());
    let settings = declared.config.namespace.settings.write_api.unwrap();
    assert_eq!(
        (settings.text_attribute.as_str(), settings.open),
        ("body", true)
    );
}

/// An embedding endpoint every call would refuse is refused at load.
#[test]
fn embedding_endpoints_that_calls_refuse_are_rejected() {
    for endpoint in [
        "https://embed.example/v1?api-version=1",
        "https://embed.example/v1#models",
        "https://user@embed.example/v1",
        "https://user:pass@embed.example/v1",
        "ftp://embed.example/v1",
        "https://",
    ] {
        let text = MINIMAL.replace("https://embeddings.example/v1", endpoint);
        let issues = errors(&parse(&text).unwrap());
        assert!(
            issues
                .iter()
                .any(|issue| issue.contains("embedding.endpoint")),
            "{endpoint}: {issues:?}"
        );
    }
    // Plain HTTP to another host stays allowed, as the calls allow it.
    for endpoint in ["http://embed.internal:8080/v1", "https://embed.example/v1/"] {
        let text = MINIMAL.replace("https://embeddings.example/v1", endpoint);
        assert_eq!(
            errors(&parse(&text).unwrap()),
            Vec::<String>::new(),
            "{endpoint}"
        );
    }
}

/// A call's URL is built on the endpoint as parsed: a path never becomes its
/// host, and an endpoint the load accepts gives the URL the string join gave.
#[test]
fn embedding_urls_join_the_path_to_the_parsed_endpoint() {
    use fyrr_core::config::embedding_url;
    // Joined as a string, `https://` + `/embeddings/models` parsed as the host
    // `embeddings`.
    for endpoint in ["https://", "http://"] {
        assert_eq!(
            embedding_url(endpoint, "embeddings/models"),
            None,
            "{endpoint}"
        );
    }
    for (endpoint, path, url) in [
        (
            "https://embed.example",
            "embeddings",
            "https://embed.example/embeddings",
        ),
        (
            "https://embed.example/",
            "models",
            "https://embed.example/models",
        ),
        (
            "https://embed.example/v1",
            "embeddings/models",
            "https://embed.example/v1/embeddings/models",
        ),
        (
            "https://embed.example/v1//",
            "embeddings",
            "https://embed.example/v1/embeddings",
        ),
        (
            "http://embed.internal:8080/v1/",
            "embeddings",
            "http://embed.internal:8080/v1/embeddings",
        ),
        (
            "https://embed.example/a%2Fb/v1",
            "models",
            "https://embed.example/a%2Fb/v1/models",
        ),
        (
            "https://embed.example/a/../v1",
            "models",
            "https://embed.example/v1/models",
        ),
        (
            "https://[::1]:9/v1",
            "embeddings",
            "https://[::1]:9/v1/embeddings",
        ),
    ] {
        let joined = embedding_url(endpoint, path).map(String::from);
        assert_eq!(joined.as_deref(), Some(url), "{endpoint} {path}");
        // As the string join built it before.
        let before = url::Url::parse(&format!("{}/{path}", endpoint.trim_end_matches('/')));
        assert_eq!(
            before.map(String::from).ok().as_deref(),
            Some(url),
            "{endpoint}"
        );
    }
}

#[test]
fn secrets_in_the_file_are_refused_without_echo() {
    for literal in [
        format!("\"{SENTINEL}\""),
        "12345".to_owned(),
        format!("[\"{SENTINEL}\"]"),
        format!("{{ env = \"{SENTINEL}\" }}"),
        format!("{{ env = \"FYRR_OK\", value = \"{SENTINEL}\" }}"),
        format!("{{ value = \"{SENTINEL}\" }}"),
    ] {
        let text = MINIMAL.replace(
            "uri = \"s3://fyrr-data/acme\"",
            &format!("uri = \"s3://fyrr-data/acme\"\nsecret_access_key = {literal}\naccess_key_id = {{ env = \"K\" }}"),
        );
        let issue = parse(&text).expect_err(&literal);
        let shown = issue.to_string();
        assert!(!shown.contains(SENTINEL), "secret echoed: {shown}");
        assert!(!shown.contains("12345"), "secret echoed: {shown}");
    }

    // Opaque provider tables: secret-like keys must be references too.
    for settings in [
        format!("api_token = \"{SENTINEL}\""),
        format!("[sources.settings.auth]\npassword = \"{SENTINEL}\""),
        format!("client_secrets = [\"{SENTINEL}\"]"),
    ] {
        let extra = format!(
            "[[sources]]\nid = \"j\"\ntype = \"jira\"\n[sources.intervals]\npermissions = \"30m\"\n[sources.settings]\n{settings}"
        );
        let errors = errors_with(&extra);
        assert!(!errors.is_empty(), "inline secret accepted: {settings}");
        assert!(
            errors.iter().all(|error| !error.contains(SENTINEL)),
            "{errors:?}"
        );
    }
    let referenced = "[[sources]]\nid = \"j\"\ntype = \"jira\"\n[sources.intervals]\npermissions = \"30m\"\n[sources.settings]\napi_token = { env = \"FYRR_JIRA_TOKEN\" }";
    assert_eq!(
        errors(&parse(&format!("{}\n{referenced}", encrypted())).unwrap()),
        Vec::<String>::new()
    );
}

/// A stored credential reaches the provider host's environment, which refuses
/// some names; `config check` must say so instead of the host failing to start.
#[test]
fn credential_names_the_provider_host_refuses_are_configuration_errors() {
    assert_error(
        "[writer.credentials]\nlower = 'stored'",
        "writer.credentials",
    );
    let invalid = parse(&format!(
        "{MINIMAL}\n[[sources]]\nid='s'\ntype='custom'\n[sources.settings]\nsite={{env='lower'}}"
    ))
    .unwrap();
    let mut references = Vec::new();
    fyrr_core::config::env_references("", &invalid.config.sources[0].settings, &mut references);
    assert!(references.is_empty());
    let long = "L".repeat(257);
    for name in [
        "PATH",
        "VIRTUAL_ENV",
        "PYTHONPATH",
        "PYTHON_X",
        "LD_PRELOAD",
        &long,
    ] {
        let extra = format!(
            "[writer.credentials]\n{name} = \"stored\"\n[[sources]]\nid = \"j\"\ntype = \"jira\"\n[sources.intervals]\npermissions = \"30m\"\n[sources.settings]\ntoken = {{ env = \"{name}\" }}\n[sources.scope]\nlists = [{{ env = \"{name}\" }}]"
        );
        let errors = errors_with(&extra);
        for path in ["sources[0].settings.token", "sources[0].scope.lists[0]"] {
            assert!(
                errors
                    .iter()
                    .any(|error| error.contains(&format!("{path}:"))),
                "{name}: expected an error at {path}, got {errors:#?}"
            );
        }
        assert!(
            errors.iter().all(|error| !error.contains("stored")),
            "{errors:?}"
        );
    }
    // Not delivered, so not refused: a reference the writer does not store
    // is read from the process environment, and similar names are ordinary.
    let ordinary = "[writer.credentials]\nPYTHON = \"s\"\nLDAP_TOKEN = \"s\"\nPATHS = \"s\"\n[[sources]]\nid = \"j\"\ntype = \"jira\"\n[sources.intervals]\npermissions = \"30m\"\n[sources.settings]\na = { env = \"LDAP_TOKEN\" }\nb = { env = \"PATHS\" }\nc = { env = \"PATH\" }";
    // `PYTHON` itself starts with PYTHON and is refused once it is referenced.
    let checked = |extra: &str| errors(&parse(&format!("{}\n{extra}", encrypted())).unwrap());
    assert_eq!(checked(ordinary), Vec::<String>::new());
    let refused = checked(&ordinary.replace("c = { env = \"PATH\" }", "c = { env = \"PYTHON\" }"));
    assert!(
        refused
            .iter()
            .any(|error| error.contains("sources[0].settings.c:")),
        "{refused:#?}"
    );
}

#[test]
fn cross_field_rules_are_enforced() {
    assert_error("[writer]\nthreads = 0", "writer.threads");
    assert_error(
        &format!("[reader]\ninstructions = \"{}\"", "x".repeat(4097)),
        "reader.instructions",
    );
    // The 128 MiB headroom is part of the budget.
    assert_error(
        "[reader]\nmemory_max_bytes = \"128MiB\"",
        "reader.memory_max_bytes",
    );
    assert!(errors_with("[reader]\nmemory_max_bytes = \"129MiB\"").is_empty());
    for (size, valid) in [
        ("4095B", false),
        ("4KiB", true),
        ("256MiB", true),
        ("1GiB", false),
        ("2GiB", false),
    ] {
        let extra = format!("[reader]\nmemory_max_bytes = '1GiB'\ndedup_max_bytes = '{size}'");
        if valid {
            assert!(errors_with(&extra).is_empty(), "{size}");
        } else {
            assert_error(&extra, "reader.dedup_max_bytes");
        }
    }
    assert_error("[writer]\npurge_window = \"1h\"", "writer.purge_window");
    // The directory bounds are 1 MiB to 256 MiB.
    for key in ["max_state_bytes", "max_snapshot_bytes"] {
        for (value, valid) in [
            ("1MiB", true),
            ("256MiB", true),
            ("1023KiB", false),
            ("257MiB", false),
        ] {
            let errors = errors(&parse(&with_identity(&format!("{key} = \"{value}\""))).unwrap());
            assert_eq!(
                errors
                    .iter()
                    .any(|e| e.contains(&format!("identity.{key}"))),
                !valid,
                "{key} = {value}: {errors:#?}"
            );
        }
    }
    assert_error(
        "[writer]\ndocument_max_bytes = \"256MiB\"",
        "writer.document_max_bytes",
    );
    // A group that cannot hold the envelope that ends a permission read with the
    // largest cursors.
    let small = errors_with(
        "[writer]\ndocument_max_bytes = \"64KiB\"\n[writer.commit]\ngroup_max_bytes = \"128KiB\"",
    );
    assert!(
        small
            .iter()
            .any(|e| e.contains("writer.commit.group_max_bytes") && e.contains("largest cursors")),
        "{small:#?}"
    );
    assert_error(
        "[writer.commit]\ngroup_max_bytes = \"1MiB\"",
        "writer.document_max_bytes",
    );
    assert_error(
        "[[sources]]\nid = \"a\"\ntype = \"local-files\"\npermissions = \"fixed\"",
        "sources[0].readers",
    );
    assert_error(
        "[[sources]]\nid = \"a\"\ntype = \"local-files\"\npermissions = \"fixed\"\nreaders = [\"engineering\"]",
        "sources[0].readers",
    );
    assert_error(
        "[[sources]]\nid = \"a\"\ntype = \"notion\"\npermissions = \"fixed\"\nreaders = [\"grp:x\"]\n[sources.intervals]\nmembers = \"1h\"",
        "sources[0].intervals",
    );
    for provider in ["local-files", "notion"] {
        let config = parse(&format!(
            "{}\n[[sources]]\nid='a'\ntype='{provider}'\n[sources.intervals]\npermissions='1h'",
            encrypted()
        ))
        .unwrap();
        assert!(errors(&config).is_empty(), "{:?}", errors(&config));
    }
    assert_error(
        "[[sources]]\nid = \"a\"\ntype = \"jira\"",
        "sources[0].intervals.permissions",
    );
    assert_error(
        "[[sources]]\nid = \"a\"\ntype = \"jira\"\nreaders = [\"grp:x\"]\n[sources.intervals]\npermissions = \"1h\"",
        "sources[0].readers",
    );
    assert_error(
        "[[sources]]\nid = \"a\"\ntype = \"jira\"\n[sources.intervals]\npermissions = \"30m\"\n[[sources]]\nid = \"a\"\ntype = \"jira\"\n[sources.intervals]\npermissions = \"30m\"",
        "sources[1].id",
    );
    let schema = jsonschema::validator_for(&fyrr_core::schemas::config_schema()).unwrap();
    let file = |readers: &str, id: &str| {
        format!(
            "{}\n[[sources]]\nid = \"{id}\"\ntype = \"jira\"\n[sources.intervals]\npermissions = \"1h\"",
            with_identity(&format!(
                "encryption_key = {{ env = \"FYRR_ENCRYPTION_KEY\" }}\nstdio_readers = [{readers}]"
            ))
        )
    };
    let source = |id: &str| {
        let text = file("", id);
        (
            errors(&parse(&text).unwrap()),
            schema.is_valid(&toml::from_str(&text).unwrap()),
        )
    };
    assert_eq!(source("a"), (Vec::<String>::new(), true));
    // The first part of a reader or container token cannot be a source id.
    for id in ["container", "usr", "grp"] {
        assert_eq!(
            source(id),
            (
                vec![format!("error: sources[0].id: `{id}` is reserved")],
                false
            ),
            "{id}"
        );
    }
    for id in ["container-1", "containers", "usr_1", "grp2"] {
        assert_eq!(source(id), (Vec::<String>::new(), true), "{id}");
    }
    // The stdio subject's readers are references, as a key's are.
    let stdio = |reader: &str| errors(&parse(&file(&format!("{reader:?}"), "a")).unwrap());
    for reader in ["a:usr:alice", "container:a:f1", "staff"] {
        assert_eq!(
            stdio(reader),
            ["error: identity.stdio_readers: stdio_readers entries must be usr:<id> or grp:<id>"],
            "{reader}"
        );
    }
    for reader in ["usr:alice", "grp:staff"] {
        assert_eq!(stdio(reader), Vec::<String>::new(), "{reader}");
    }
}

#[test]
fn storage_rules_and_options() {
    let with_endpoint = |endpoint: &str| {
        parse(&MINIMAL.replace("[storage]", &format!("[storage]\nendpoint = '{endpoint}'")))
            .expect("parse")
    };
    assert_eq!(
        errors(&with_endpoint("http://127.0.0.1:9000")),
        ["error: storage.endpoint: a plain-HTTP endpoint needs storage.allow_http = true"]
    );
    let base = "https://s3.example.com/";
    let max = format!("{base}{}", "x".repeat(2048 - base.len()));
    assert!(errors(&with_endpoint("https://s3.example.com")).is_empty());
    assert!(errors(&with_endpoint(&max)).is_empty());
    for endpoint in [
        "https://user:pass@host",
        "https://host?q=1",
        "https://host#f",
        "https://",
        "ftp://host",
        &format!("{max}é"),
    ] {
        let issues = errors(&with_endpoint(endpoint));
        assert!(
            issues
                .iter()
                .any(|issue| issue.contains("storage.endpoint")),
            "{endpoint}"
        );
    }

    let text = MINIMAL.replace(
        "uri = \"s3://fyrr-data/acme\"",
        "uri = \"s3://fyrr-data/acme\"\nendpoint = \"http://127.0.0.1:9000\"\nallow_http = true\naccess_key_id = { env = \"FYRR_TEST_KEY\" }",
    );
    let loaded = parse(&text).expect("parse");
    assert!(
        errors(&loaded)
            .iter()
            .any(|error| error.contains("storage.access_key_id"))
    );

    let text = MINIMAL.replace(
        "uri = \"s3://fyrr-data/acme\"",
        "uri = \"s3://fyrr-data/acme\"\nendpoint = \"http://127.0.0.1:9000\"\nallow_http = true\naccess_key_id = { env = \"FYRR_TEST_KEY\" }\nsecret_access_key = { env = \"FYRR_TEST_SECRET\" }",
    );
    let loaded = parse(&text).expect("parse");
    assert_eq!(errors(&loaded), Vec::<String>::new());
    let missing = loaded
        .config
        .storage
        .object_store_options(&env(&[]))
        .expect_err("unset");
    assert!(missing.to_string().contains("FYRR_TEST_KEY"), "{missing}");
    let options = loaded
        .config
        .storage
        .object_store_options(&env(&[
            ("FYRR_TEST_KEY", "key-id"),
            ("FYRR_TEST_SECRET", SENTINEL),
        ]))
        .expect("resolved");
    assert!(
        !format!("{options:?}").contains(SENTINEL),
        "Debug redacts values"
    );
    let map = options.into_map();
    assert_eq!(map["aws_secret_access_key"], SENTINEL);
    assert_eq!(map["aws_endpoint"], "http://127.0.0.1:9000");
    assert_eq!(map["allow_http"], "true");
    assert!(
        !map.contains_key("aws_server_side_encryption") && !map.contains_key("aws_sse_kms_key_id")
    );
    // Only the reader's stores end a silent read, unless the operator says when.
    let secrets = [("FYRR_TEST_KEY", "key-id"), ("FYRR_TEST_SECRET", SENTINEL)];
    let storage = &loaded.config.storage;
    let mut reader = storage.reader_options(&env(&secrets)).unwrap().into_map();
    assert_eq!(reader.remove("aws_read_timeout").as_deref(), Some("5s"));
    assert_eq!(reader, map);
    let set = [secrets[0], secrets[1], ("AWS_READ_TIMEOUT", "20s")];
    assert_eq!(storage.reader_options(&env(&set)).unwrap().into_map(), map);
}

#[test]
fn a_kms_key_becomes_server_side_encryption_options() {
    let with = |key: &str| {
        MINIMAL.replace(
            "uri = \"s3://fyrr-data/acme\"",
            &format!("uri = \"s3://fyrr-data/acme\"\nkms_key_id = \"{key}\""),
        )
    };
    for key in [
        "1234abcd-12ab-34cd-56ef-1234567890ab",
        "arn:aws:kms:eu-west-1:111122223333:key/1234abcd-12ab-34cd-56ef-1234567890ab",
        "alias/fyrr-data",
    ] {
        let loaded = parse(&with(key)).expect("parse");
        assert_eq!(errors(&loaded), Vec::<String>::new(), "{key}");
        let map = loaded
            .config
            .storage
            .object_store_options(&env(&[]))
            .expect("resolved")
            .into_map();
        assert_eq!(map["aws_server_side_encryption"], "aws:kms");
        assert_eq!(map["aws_sse_kms_key_id"], key);
    }
    for key in ["", "bad key", "key\\r\\nx-injected: 1", &"k".repeat(2049)] {
        let errors = errors(&parse(&with(key)).expect("parse"));
        assert!(
            errors
                .iter()
                .any(|error| error.starts_with("error: storage.kms_key_id")),
            "{key:?}: {errors:?}"
        );
    }
}

#[test]
fn local_storage_takes_a_canonical_file_uri_and_no_s3_keys() {
    use fyrr_core::config::StorageBackend;
    let local = |uri: &str| MINIMAL.replace("s3://fyrr-data/acme", uri);
    for (uri, root) in [
        ("file:///var/lib/fyrr", "/var/lib/fyrr"),
        ("file:///var/lib/fyrr/", "/var/lib/fyrr"),
        ("file:///srv/my%20data", "/srv/my data"),
    ] {
        let loaded = parse(&local(uri)).expect("parse");
        assert_eq!(errors(&loaded), Vec::<String>::new(), "{uri}");
        assert_eq!(
            loaded.config.storage.backend(),
            Some(StorageBackend::Local { root: root.into() })
        );
        let options = loaded.config.storage.reader_options(&env(&[]));
        assert!(options.expect("no secrets").into_map().is_empty());
    }
    for uri in [
        "file:///",
        "file:/var/lib/fyrr",
        "file://host/var/lib/fyrr",
        "file://localhost/var/lib/fyrr",
        "file:///var/../lib",
        "file:///var/./lib",
        "file:///var//lib",
        "file:///srv/my data",
        "file:///srv/a%2Fb",
        "file:///srv/%GG",
        "file:///srv/%00",
        "file:///srv/%2E%2E/etc",
        "file:///srv/data?x=1",
        "file:///srv/data#x",
        "/var/lib/fyrr",
        "relative/path",
    ] {
        let loaded = parse(&local(uri)).expect("parse");
        let errors = errors(&loaded);
        assert!(
            errors
                .iter()
                .any(|error| error.starts_with("error: storage.uri")),
            "{uri}: {errors:?}"
        );
        assert!(loaded.config.storage.backend().is_none(), "{uri}");
    }
    assert_eq!(
        parse(MINIMAL).unwrap().config.storage.backend(),
        Some(StorageBackend::S3 {
            bucket: "fyrr-data",
            prefix: "acme"
        })
    );
    // Every S3 access key is refused for a file URI, named but not quoted,
    // also when it repeats a default.
    for (key, value) in [
        ("region", "\"eu-west-9\""),
        ("endpoint", "\"https://s3.example\""),
        ("allow_http", "false"),
        ("virtual_hosted_style", "true"),
        ("access_key_id", "{ env = \"FYRR_TEST_KEY\" }"),
        ("secret_access_key", "{ env = \"FYRR_TEST_SECRET\" }"),
        ("session_token", "{ env = \"FYRR_TEST_TOKEN\" }"),
        ("kms_key_id", "\"alias/fyrr-data\""),
    ] {
        let text = local("file:///var/lib/fyrr").replace(
            "uri = \"file:///var/lib/fyrr\"",
            &format!("uri = \"file:///var/lib/fyrr\"\n{key} = {value}"),
        );
        let errors = errors(&parse(&text).expect("parse"));
        assert!(
            errors
                .iter()
                .any(|error| error.starts_with(&format!("error: storage.{key}:"))),
            "{key}: {errors:?}"
        );
        assert!(errors.iter().all(|error| !error.contains("eu-west-9")));
    }
}

#[test]
fn s3_storage_takes_a_prefix_that_names_one_key() {
    use fyrr_core::config::StorageBackend;
    let at = |path: &str| {
        let uri = format!("s3://fyrr-data{path}");
        parse(&MINIMAL.replace("s3://fyrr-data/acme", &uri)).expect("parse")
    };
    for path in [
        "",
        "/",
        "//",
        "/acme",
        "/acme/",
        "/acme//",
        "/my data/ x",
        "/a/b!$&'()+,-.0:;=@Z_z",
        "/.../.a/..a/...a/a./a../a.b",
    ] {
        let loaded = at(path);
        assert_eq!(errors(&loaded), Vec::<String>::new(), "{path}");
        assert_eq!(
            loaded.config.storage.backend(),
            Some(StorageBackend::S3 {
                bucket: "fyrr-data",
                prefix: path.strip_prefix('/').unwrap_or(path)
            })
        );
    }
    // A dot segment, also percent-encoded, and an empty one; then what one of
    // `object_store::Path` and Lance's URL parser encodes, decodes or cuts off.
    for path in [
        "/other/../source/nested",
        "/./source",
        "/source/..",
        "/..",
        "/.",
        "/../",
        "/a/%2E%2e/b",
        "/.%2e/b",
        "/%2e",
        "/a//b",
        "//a",
        "/x%20y",
        "/50%off",
        "/ü",
        "/中文",
        "/a\u{a0}b",
        "/a?x=1",
        "/a#x",
        "/a\\tb",
        "/a\\nb",
        "/a\\u0001b",
        "/a\\u007fb",
        "/a\\\\b",
        "/a\\\"b",
        "/a{b",
        "/a}b",
        "/a^b",
        "/a`b",
        "/a[b",
        "/a]b",
        "/a<b",
        "/a>b",
        "/a~b",
        "/a|b",
        "/a*b",
    ] {
        let loaded = at(path);
        let errors = errors(&loaded);
        assert!(
            errors.len() == 1 && errors[0].starts_with("error: storage.uri"),
            "{path}: {errors:?}"
        );
        assert!(loaded.config.storage.backend().is_none(), "{path}");
    }
}

#[test]
fn missing_secrets_are_reported_by_variable_name() {
    let example = parse(&common::read(EXAMPLE)).expect("parse");
    let missing: Vec<String> = example
        .missing_secrets(&env(&[]))
        .iter()
        .map(ToString::to_string)
        .collect();
    for name in [
        "FYRR_S3_ACCESS_KEY_ID",
        "FYRR_S3_SECRET_ACCESS_KEY",
        "FYRR_EMBEDDING_API_KEY",
        "FYRR_JIRA_API_TOKEN",
    ] {
        assert!(
            missing.iter().any(|issue| issue.contains(name)),
            "{name} not reported: {missing:#?}"
        );
    }
    let all_set = env(&[
        ("FYRR_S3_ACCESS_KEY_ID", SENTINEL),
        ("FYRR_S3_SECRET_ACCESS_KEY", SENTINEL),
        ("FYRR_EMBEDDING_API_KEY", SENTINEL),
        ("FYRR_JIRA_API_TOKEN", SENTINEL),
        ("FYRR_IDENTITY_KEY", SENTINEL),
        ("FYRR_ENCRYPTION_KEY", SENTINEL),
    ]);
    assert!(example.missing_secrets(&all_set).is_empty());

    let text = with_identity("encryption_key = { env = 'FYRR_IDENTITY_KEY' }")
        .replace("[storage]", "[storage]\naccess_key_id = { env = 'FYRR_IDENTITY_KEY' }\nsecret_access_key = { env = 'FYRR_IDENTITY_KEY' }\nsession_token = { env = 'FYRR_IDENTITY_KEY' }")
        .replace("[embedding]", "[embedding]\napi_key = { env = 'FYRR_IDENTITY_KEY' }");
    let rerank = RERANK.replace(
        "[namespace.rerank]",
        "[namespace.rerank]\napi_key = { env = 'FYRR_IDENTITY_KEY' }",
    );
    let api_key = api_key("agents", "FYRR_IDENTITY_KEY", "['grp:engineering']");
    let loaded = parse(&format!(
        "{text}{rerank}{api_key}{}",
        r#"
[identity.directory]
credentials = { env = 'FYRR_IDENTITY_KEY' }
[reader.http]
listen = '127.0.0.1:9000'
public_url = 'http://127.0.0.1:9000'
operator_credential = { env = 'FYRR_IDENTITY_KEY' }
[writer.credentials]
FYRR_IDENTITY_KEY = 'stored-key'
[writer.serve.admin]
listen = '127.0.0.1:9001'
operator_token = { env = 'FYRR_IDENTITY_KEY' }
[[sources]]
id = 'j'
type = 'jira'
scope = { lists = [{ env = 'FYRR_IDENTITY_KEY' }] }
settings = { token = { env = 'FYRR_IDENTITY_KEY' } }
"#
    ))
    .unwrap();
    let mut paths: Vec<_> = loaded
        .missing_secrets(&env(&[]))
        .into_iter()
        .map(|issue| issue.path)
        .collect();
    paths.sort_unstable();
    assert_eq!(
        paths,
        [
            "embedding.api_key",
            "identity.api_keys[0].key",
            "identity.encryption_key",
            "identity.hashing_key",
            "namespace.rerank.api_key",
            "reader.http.operator_credential",
            "storage.access_key_id",
            "storage.secret_access_key",
            "storage.session_token",
        ]
    );
}

const KEY_A: &str = "fyrr_key_aB3_Zk9Qm7aB3_Zk9Qm7aB3_Zk9Qm7aB3_Zk9Qm7aB3";
const KEY_B: &str = "fyrr_key_xY8-Lp2Nv5xY8-Lp2Nv5xY8-Lp2Nv5xY8-Lp2Nv5xY8";

fn api_key(name: &str, variable: &str, readers: &str) -> String {
    format!("\n[[identity.api_keys]]\nname='{name}'\nkey={{env='{variable}'}}\nreaders={readers}\n")
}

#[test]
fn api_keys_need_a_name_readers_and_a_well_formed_unique_secret() {
    let one = api_key("agents", "KEY_ONE", "['grp:engineering']");
    assert!(errors_with(&one).is_empty());
    assert_error(
        &format!("{one}{}", api_key("agents", "KEY_TWO", "['usr:7']")),
        "identity.api_keys[1].name",
    );
    assert_error(
        &api_key("Not Valid", "KEY_ONE", "['usr:7']"),
        "api_keys[0].name",
    );
    assert_error(&api_key("agents", "KEY_ONE", "[]"), "api_keys[0].readers");
    assert_error(
        &api_key("agents", "KEY_ONE", "['engineering']"),
        "api_keys[0].readers",
    );
    assert!(
        parse(&format!(
            "{MINIMAL}\n[[identity.api_keys]]\nname='agents'\nkey={{env='KEY_ONE'}}\nuser='a@b.c'\n"
        ))
        .is_err(),
        "a key states readers, nothing else"
    );

    let longest = format!("{KEY_A}{}", "x".repeat(16 * 1024 - KEY_A.len()));
    for good in [KEY_A, KEY_B, &longest] {
        assert!(fyrr_core::config::is_api_key_secret(good), "{good}");
    }
    for bad in [
        "",
        "fyrr_key_",
        "aB3_Zk9Qm7aB3_Zk9Qm7aB3_Zk9Qm7aB3_Zk9Qm7aB3",
        &KEY_A[..KEY_A.len() - 1],
        &format!("{longest}x"),
        &format!("{KEY_A}!"),
        &format!("{KEY_A} "),
        &format!("{KEY_A}\n"),
        "fyrr_token_aB3_Zk9Qm7aB3_Zk9Qm7aB3_Zk9Qm7aB3_Zk9Qm7aB3",
    ] {
        assert!(!fyrr_core::config::is_api_key_secret(bad), "{bad:?}");
    }

    let two = format!("{one}{}", api_key("tests", "KEY_TWO", "['usr:7']"));
    let loaded = parse(&format!("{MINIMAL}\n{two}")).unwrap();
    let issues = |pairs: &[(&str, &str)]| -> Vec<String> {
        loaded
            .api_key_secret_issues(&env(pairs))
            .iter()
            .map(ToString::to_string)
            .collect()
    };
    assert!(issues(&[("KEY_ONE", KEY_A), ("KEY_TWO", KEY_B)]).is_empty());
    // An unset variable is `missing_secrets`' to report, a malformed secret this check's.
    assert!(issues(&[("KEY_ONE", KEY_A)]).is_empty());
    let malformed = issues(&[("KEY_ONE", KEY_A), ("KEY_TWO", SENTINEL)]);
    assert_eq!(malformed.len(), 1);
    assert!(malformed[0].contains("identity.api_keys[1].key"));
    let duplicate = issues(&[("KEY_ONE", KEY_A), ("KEY_TWO", KEY_A)]);
    assert_eq!(duplicate.len(), 1);
    assert!(duplicate[0].contains("identity.api_keys[1].key"));
    for text in malformed.iter().chain(&duplicate) {
        assert!(!text.contains(SENTINEL) && !text.contains(KEY_A), "{text}");
    }
}

#[test]
fn api_keys_carry_roles_and_a_namespace_prefix() {
    let key = |extra: &str| {
        format!("\n[[identity.api_keys]]\nname='agents'\nkey={{env='KEY_ONE'}}\n{extra}\n")
    };
    // A key without roles keeps reading.
    let plain = parse(&format!("{MINIMAL}{}", key("readers=['usr:7']"))).unwrap();
    assert_eq!(
        plain.config.identity.api_keys[0].roles,
        [fyrr_core::config::ApiKeyRole::Read]
    );
    assert_eq!(plain.config.identity.api_keys[0].namespace_prefix, None);
    let limits = |settings: &str| key(&format!("readers=['usr:7']\n{settings}"));
    assert!(
        errors_with(&limits(
            "expires_at='2000-01-01T10:00:00+02:00'\nsources=['_api','handbook']"
        ))
        .is_empty()
    );
    assert!(parse(&format!("{MINIMAL}{}", limits("expires_at='2027-01-01'"))).is_err());
    for bad in ["[]", "['']", "['a','A']", "['články']"] {
        assert_error(&limits(&format!("sources={bad}")), "api_keys[0].sources");
    }
    // Only a key that reads needs readers.
    assert!(errors_with(&key("roles=['write','admin','list']")).is_empty());
    assert_error(&key("roles=['read','write']"), "api_keys[0].readers");
    assert_error(&key("roles=[]\nreaders=['usr:7']"), "api_keys[0].roles");
    assert!(parse(&format!("{MINIMAL}{}", key("roles=['root']"))).is_err());
    assert!(errors_with(&key("roles=['write']\nnamespace_prefix='team-'")).is_empty());
    for bad in ["''", "'Team'", "'team_'", &format!("'{}'", "a".repeat(64))] {
        assert_error(
            &key(&format!("roles=['write']\nnamespace_prefix={bad}")),
            "api_keys[0].namespace_prefix",
        );
    }
    assert!(fyrr_core::config::prefix_allows(None, "main"));
    assert!(fyrr_core::config::prefix_allows(Some("team-"), "team-a"));
    assert!(!fyrr_core::config::prefix_allows(Some("team-"), "main"));
}

#[test]
fn http_without_a_login_method_stays_valid_for_the_writer_and_the_check_warns() {
    let http =
        "\n[reader.http]\nlisten='127.0.0.1:8080'\npublic_url='https://reader.example/mcp'\n";
    let loaded = parse(&format!("{MINIMAL}{http}")).unwrap();
    assert!(
        errors(&loaded).is_empty(),
        "the writer publishes without one"
    );
    assert!(loaded.config.http_authentication_missing());
    assert!(!loaded.config.reader.http.as_ref().unwrap().public_read);
    let effective = serde_json::to_value(&loaded.config.reader.http).unwrap();
    assert_eq!(effective["user_requests_per_minute"], 120);
    assert!(effective.get("group_requests_per_minute").is_none());
    assert_error(&format!("{http}group_requests_per_minute=0"), "reader.http");
    for limit in ["user_requests_per_minute", "group_requests_per_minute"] {
        let raised = parse(&format!("{MINIMAL}{http}{limit}=5000")).unwrap();
        assert_eq!(
            raised
                .config
                .reader
                .http
                .unwrap()
                .reader_requests_per_minute(),
            5000
        );
    }
    let public = parse(&format!("{MINIMAL}{http}public_read=true\n")).unwrap();
    assert!(errors(&public).is_empty());
    assert!(!public.config.http_authentication_missing());
    let keyed = parse(&format!(
        "{MINIMAL}{http}{}",
        api_key("agents", "KEY_ONE", "['grp:engineering']")
    ))
    .unwrap();
    assert!(errors(&keyed).is_empty());
    assert!(!keyed.config.http_authentication_missing());
    assert!(!parse(MINIMAL).unwrap().config.http_authentication_missing());
}

/// An ASCII string `offset` bytes longer than a length bound.
fn text(bound: &serde_json::Value, offset: i64) -> toml::Value {
    let length = bound.as_i64().expect("integer bound") + offset;
    toml::Value::String("a".repeat(usize::try_from(length).expect("nonnegative length")))
}

/// Sets `value` at `path` in a TOML document, creating tables as needed.
fn set(table: &mut toml::Table, path: &[Step], value: toml::Value) {
    let (first, rest) = path.split_first().expect("non-empty path");
    let Step::Key(key) = first else {
        panic!("paths start with a key")
    };
    if rest.is_empty() {
        table.insert(key.clone(), value);
        return;
    }
    let slot = table
        .entry(key.clone())
        .or_insert_with(|| toml::Value::Table(toml::Table::new()));
    let next = match (rest.first(), slot) {
        (Some(Step::Index(index)), toml::Value::Array(items)) if rest.len() == 1 => {
            // A list of plain values, such as `roles`.
            *items.get_mut(*index).expect("example has the item") = value;
            return;
        }
        (Some(Step::Index(index)), toml::Value::Array(items)) => {
            let item = items
                .get_mut(*index)
                .expect("example has the indexed table");
            let toml::Value::Table(inner) = item else {
                panic!("array of tables")
            };
            return set(inner, &rest[1..], value);
        }
        (_, toml::Value::Table(inner)) => inner,
        (_, other) => panic!("cannot descend into {other}"),
    };
    set(next, rest, value)
}

/// Parse and validate errors as text, or nothing.
fn check(table: &toml::Table) -> Vec<String> {
    match parse(&toml::to_string(table).expect("TOML")) {
        Err(issue) => vec![issue.to_string()],
        Ok(loaded) => errors(&loaded),
    }
}

#[test]
fn every_schema_constraint_is_enforced() {
    let schema = common::read_json("schemas/config.schema.json");
    let constraints = collect_constraints(
        &schema,
        &schema,
        &[
            "pattern",
            "minimum",
            "maximum",
            "minLength",
            "maxLength",
            "enum",
        ],
    );
    let rendered: Vec<String> = constraints
        .iter()
        .map(|(path, keyword, ..)| format!("{} {keyword}", render(path)))
        .collect();
    for expected in [
        "namespace.name pattern",
        "storage.uri pattern",
        "embedding.dimensions minimum",
        "embedding.dimensions maximum",
        "embedding.batch_size minimum",
        "sources[0].id pattern",
        "sources[0].type pattern",
        "sources[0].retention_days minimum",
        "storage.secret_access_key.env pattern",
        "writer.purge_window pattern",
        "identity.directory.provider enum",
        "embedding.model minLength",
        "embedding.model maxLength",
        "embedding.roles.document.prefix maxLength",
        "embedding.roles.query.input_type minLength",
        "reader.http.public_url maxLength",
        "identity.api_keys[0].name pattern",
        "identity.api_keys[0].key.env pattern",
    ] {
        assert!(
            rendered.iter().any(|found| found == expected),
            "schema walk missed {expected}: {rendered:#?}"
        );
    }

    let mut base: toml::Table = toml::from_str(&common::read(EXAMPLE)).expect("example TOML");
    // The example declares no API key, whose constraints the walk must reach too.
    let key: toml::Table = toml::from_str(
        "name = \"agents\"\nkey = { env = \"FYRR_API_KEY_AGENTS\" }\nreaders = [\"grp:engineering\"]\nroles = [\"read\"]\n",
    )
    .expect("key TOML");
    base["identity"]
        .as_table_mut()
        .expect("identity table")
        .insert("api_keys".into(), toml::Value::Array(vec![key.into()]));
    const BAD: &str = "!bad value!";
    for (path, keyword, bound, _) in &constraints {
        let at = render(path);
        let mut outside = base.clone();
        let violation = match *keyword {
            "pattern" | "enum" => toml::Value::String(BAD.to_owned()),
            "minimum" => toml::Value::Integer(bound.as_i64().expect("integer bound") - 1),
            "maximum" => toml::Value::Integer(bound.as_i64().expect("integer bound") + 1),
            "minLength" => text(bound, -1),
            "maxLength" => text(bound, 1),
            other => unreachable!("{other}"),
        };
        set(&mut outside, path, violation.clone());
        let errors = check(&outside);
        assert!(
            !errors.is_empty(),
            "{at} {keyword} {bound}: {violation} passed config check"
        );
        for error in &errors {
            assert!(
                !error.contains(BAD),
                "{at}: the error echoes the value: {error}"
            );
        }

        let inside = match *keyword {
            "minimum" | "maximum" => {
                Some(toml::Value::Integer(bound.as_i64().expect("integer bound")))
            }
            "minLength" | "maxLength" => Some(text(bound, 0)),
            _ => None,
        };
        if let Some(inside) = inside {
            let mut boundary = base.clone();
            set(&mut boundary, path, inside);
            let errors = check(&boundary);
            assert!(
                errors
                    .iter()
                    .all(|error| !error.contains(&format!(" {at}:"))),
                "{at} = {bound} is inside the schema but failed: {errors:?}"
            );
        }
    }
    assert!(
        constraints.len() >= 40,
        "only {} constraints found",
        constraints.len()
    );
}

#[test]
fn type_errors_never_echo_values() {
    for (field, replacement) in [
        (
            "[embedding]\n",
            format!("[embedding]\ndimensions = \"{SENTINEL}\"\n"),
        ),
        ("provider = \"none\"", format!("provider = \"{SENTINEL}\"")),
        (
            "permissions = \"fixed\"",
            format!("permissions = \"{SENTINEL}\""),
        ),
        (
            "[writer]\n",
            format!("[writer]\nserve = {{ committer = \"{SENTINEL}\" }}\n"),
        ),
        (
            "[writer]\n",
            format!("[writer]\nthreads = [\"{SENTINEL}\"]\n"),
        ),
        // Values that contain a quote, a backtick or the `, expected `
        // separator must not escape the redaction.
        (
            "[embedding]\n",
            format!("[embedding]\ndimensions = \"a\\\"{SENTINEL} tail\"\n"),
        ),
        (
            "[embedding]\n",
            format!("[embedding]\ndimensions = \"a`{SENTINEL}` tail\"\n"),
        ),
        (
            "[embedding]\n",
            format!("[embedding]\ndimensions = \"a, expected {SENTINEL}\"\n"),
        ),
        (
            "provider = \"none\"",
            format!("provider = \"x`, expected \\\"{SENTINEL}\""),
        ),
        (
            "provider = \"none\"",
            format!("provider = \"it's {SENTINEL}\""),
        ),
    ] {
        let text = common::read(EXAMPLE).replacen(field, &replacement, 1);
        let issue = parse(&text).expect_err(&replacement);
        assert!(
            !issue.to_string().contains(SENTINEL),
            "value echoed: {issue}"
        );
        assert!(
            issue.message.contains("expected"),
            "keeps the expectation: {issue}"
        );
    }
    for (field, invalid) in [("scope", "nan"), ("settings", "inf"), ("settings", "-inf")] {
        let text = format!(
            "{MINIMAL}\n[[sources]]\nid='j'\ntype='jira'\n{field}={{ list=[{{ value={invalid}, password='{SENTINEL}' }}] }}"
        );
        let issue = parse(&text).expect_err("non-finite provider table value");
        assert_eq!(
            issue.message,
            "opaque provider tables cannot hold null, NaN or infinite numbers"
        );
    }
}

#[test]
fn config_show_redacts_inline_secrets() {
    for settings in [
        format!("password = \"{SENTINEL}\""),
        format!("[sources.settings.oauth_token]\nvalue = \"{SENTINEL}\""),
        format!("client_secrets = [\"{SENTINEL}\"]"),
        // Arrays that mix tables and scalars, or nest tables in arrays, are
        // walked element by element.
        format!("list = [{{ api_token = \"{SENTINEL}\" }}, 1]"),
        format!("list = [[{{ api_token = \"{SENTINEL}\" }}], \"x\"]"),
        format!("list = [[[{{ nested = {{ password = \"{SENTINEL}\" }} }}]]]"),
    ] {
        let text = format!(
            "{MINIMAL}\n[[sources]]\nid = \"j\"\ntype = \"jira\"\nscope = {{ secret = '{SENTINEL}' }}\n[sources.intervals]\npermissions = \"30m\"\n[sources.settings]\n{settings}"
        );
        let loaded = parse(&text).expect("parse");
        assert!(!format!("{loaded:?}").contains(SENTINEL));
        let config = &loaded.config;
        assert!(!format!("{config:?}").contains(SENTINEL));
        assert!(
            !errors(&loaded).is_empty(),
            "inline secret accepted: {settings}"
        );
        let values = loaded.effective_values(&env(&[]));
        assert!(
            values.iter().all(|value| !value.value.contains(SENTINEL)),
            "{values:#?}"
        );
        assert!(
            values
                .iter()
                .any(|value| value.value == fyrr_core::config::REDACTED),
            "{values:#?}"
        );
    }
    let text = MINIMAL
        .replace(
            "[storage]",
            &format!("[storage]\nendpoint = 'https://:{SENTINEL}@s3.example.com'"),
        )
        .replace(
            "https://embeddings.example/v1",
            &format!("https://{SENTINEL}@embeddings.example/v1"),
        );
    let loaded = parse(&format!(
        "{text}\n[[sources]]\nid='j'\ntype='jira'\nsettings={{ urls=[['https://user:{SENTINEL}@jira.example']], bad_port='https://user:{SENTINEL}@host:port', empty_host='https://user:{SENTINEL}@', spaced_host='https://user:{SENTINEL}@my host', scheme_rel='//user:{SENTINEL}@jira.example/v1', scheme_rel_next='//jira.example/cb?token={SENTINEL}&next=https://docs.example', path_email='https://jira.example/users/alice@acme.com', signed='https://jira.example/doc?access_token={SENTINEL}', encoded_key='https://jira.example/doc?access%5Ftoken={SENTINEL}', bad_encoded='https://jira.example:bad/doc?%74oken={SENTINEL}', semi='https://jira.example/doc?a=1;authorization={SENTINEL}', frag_secret='https://jira.example/cb#access_token={SENTINEL}&token_type=bearer', frag_q='https://jira.example/help#faq?auth=overview', frag_anchor='https://jira.example/docs#api-tokens', search='https://jira.example/search?project=ENG' }}"
    ))
    .unwrap();
    assert!(!format!("{loaded:?}").contains(SENTINEL));
    assert!(!format!("{:?}", loaded.config).contains(SENTINEL));
    assert!(
        errors(&loaded)
            .iter()
            .any(|issue| issue.contains("storage.endpoint"))
    );
    let values = loaded.effective_values(&env(&[]));
    for path in [
        "embedding.endpoint",
        "storage.endpoint",
        "sources[0].settings.urls",
        "sources[0].settings.bad_port",
        "sources[0].settings.empty_host",
        "sources[0].settings.spaced_host",
        "sources[0].settings.scheme_rel",
        "sources[0].settings.scheme_rel_next",
        "sources[0].settings.signed",
        "sources[0].settings.encoded_key",
        "sources[0].settings.bad_encoded",
        "sources[0].settings.semi",
        "sources[0].settings.frag_secret",
    ] {
        assert!(
            values
                .iter()
                .any(|value| value.path == path && value.value == fyrr_core::config::REDACTED),
            "{path} was not redacted"
        );
    }
    assert!(
        values.iter().all(|value| !value.value.contains(SENTINEL)),
        "{values:#?}"
    );
    for (path, expected) in [
        (
            "sources[0].settings.path_email",
            "\"https://jira.example/users/alice@acme.com\"",
        ),
        (
            "sources[0].settings.frag_q",
            "\"https://jira.example/help#faq?auth=overview\"",
        ),
        (
            "sources[0].settings.frag_anchor",
            "\"https://jira.example/docs#api-tokens\"",
        ),
        (
            "sources[0].settings.search",
            "\"https://jira.example/search?project=ENG\"",
        ),
    ] {
        assert!(
            values
                .iter()
                .any(|value| value.path == path && value.value == expected),
            "{path} was unexpectedly redacted"
        );
    }
    // Operator endpoint URLs with query, fragment or userinfo secrets are
    // redacted in both `config show` and `Debug` output, even when schemeless
    // or malformed.
    let query_urls = format!(
        "{MINIMAL}{RERANK}\n[identity.directory]\nprovider = 'keycloak'\nendpoint = 'https://kc.example/?sig={SENTINEL}'\nissuer = 'https://kc.example/realms/a#{SENTINEL}'\n[identity.oidc]\njwks_url = 'https://kc.example/certs?token={SENTINEL}'\nissuer = 'https://user:{SENTINEL}@kc.example'\naudience = 'fyrr'\n[reader.http]\nlisten = '127.0.0.1:9000'\npublic_url = 'user:{SENTINEL}@fyrr.example/v1'"
    )
    .replace(
        "[storage]",
        &format!("[storage]\nendpoint = 'storage.example/?access_token={SENTINEL}'"),
    )
    .replace(
        "https://embeddings.example/v1",
        &format!("embeddings.example/v1#{SENTINEL}"),
    )
    .replace(
        "http://127.0.0.1:1234/rerank",
        &format!("//user:{SENTINEL}@127.0.0.1:1234/rerank"),
    );
    let loaded = parse(&query_urls).unwrap();
    assert!(!format!("{loaded:?}").contains(SENTINEL));
    assert!(!format!("{:?}", loaded.config).contains(SENTINEL));
    let values = loaded.effective_values(&env(&[]));
    for path in [
        "storage.endpoint",
        "embedding.endpoint",
        "namespace.rerank.endpoint",
        "identity.directory.endpoint",
        "identity.directory.issuer",
        "identity.oidc.jwks_url",
        "identity.oidc.issuer",
        "reader.http.public_url",
    ] {
        assert!(
            values
                .iter()
                .any(|value| value.path == path && value.value == fyrr_core::config::REDACTED),
            "{path} was not redacted"
        );
    }
    assert!(
        values.iter().all(|value| !value.value.contains(SENTINEL)),
        "{values:#?}"
    );
    // Non-secret settings and secret references stay visible.
    let text = format!(
        "{MINIMAL}\n[[sources]]\nid = \"j\"\ntype = \"jira\"\n[sources.intervals]\npermissions = \"30m\"\n[sources.settings]\nbase_url = \"https://jira.example\"\napi_token = {{ env = \"FYRR_JIRA\" }}"
    );
    let mut loaded = parse(&text).expect("parse");
    loaded.config.sources[0]
        .scope
        .insert("nested".into(), serde_json::json!([{"invalid": null}]));
    assert!(
        loaded
            .missing_secrets(&env(&[]))
            .iter()
            .any(|issue| issue.path == "sources[0].settings.api_token")
    );
    let values = loaded.effective_values(&env(&[]));
    let shown = |path: &str| {
        values
            .iter()
            .find(|value| value.path == path)
            .map(|value| value.value.clone())
    };
    assert_eq!(
        shown("sources[0].settings.base_url").as_deref(),
        Some("\"https://jira.example\"")
    );
    assert_eq!(
        shown("sources[0].settings.api_token").as_deref(),
        Some("env:FYRR_JIRA (unset)")
    );
}

#[test]
fn a_removed_key_is_refused() {
    for (table, setting) in [
        ("[namespace.composition]", "fusion=50"),
        ("[namespace.retrieval]", "dense_candidates=75"),
        ("[namespace.retrieval]", "lexical_candidates=200"),
        (
            "[namespace.retrieval]",
            "rescore_depth={mode='fixed',candidates=100}",
        ),
        ("[reader]", "fts_search_chunk=16"),
        ("[reader]", "sparse_read='masked_scan'"),
        ("[writer]", "fts_partition_memory_mb=2048"),
    ] {
        assert!(
            parse(&format!("{MINIMAL}\n{table}\n{setting}")).is_err(),
            "{setting}"
        );
    }
    for setting in ["prefix='p: '", "query_cache_max_bytes=0", "max_retries=0"] {
        assert!(
            parse(&MINIMAL.replace("[embedding]\n", &format!("[embedding]\n{setting}\n"))).is_err(),
            "{setting}"
        );
    }
}

#[test]
fn retrieval_config_bounds_and_digest() {
    let base = parse(MINIMAL).unwrap();
    assert!(errors(&base).is_empty());
    let retrieval = &base.config.namespace.settings.retrieval;
    assert_eq!(retrieval.dense_weight, 0.5);
    let explicit = parse(&format!(
        "{MINIMAL}\n[namespace.retrieval]\ndense_weight=0.5\nsource_cap=2\nmax_documents=75\n"
    ))
    .unwrap();
    assert!(errors(&explicit).is_empty());
    assert_eq!(
        base.config.namespace.settings.retrieval,
        explicit.config.namespace.settings.retrieval
    );
    assert_eq!(
        identity(&base.config.namespace),
        identity(&explicit.config.namespace)
    );
    for (field, good) in [
        ("dense_weight", "0.25"),
        ("source_cap", "0"),
        ("max_documents", "320"),
        ("fusion", "\"rrf\""),
        ("rrf_rank_constant", "20"),
    ] {
        let extra = format!("[namespace.retrieval]\n{field}={good}");
        let config = parse(&format!("{MINIMAL}\n{extra}")).unwrap();
        assert!(errors(&config).is_empty());
        assert_ne!(
            identity(&config.config.namespace),
            identity(&base.config.namespace)
        );
    }
    for bad in ["1.01", "-0.01", "nan"] {
        assert_error(
            &format!("[namespace.retrieval]\ndense_weight={bad}"),
            "namespace.retrieval.dense_weight",
        );
    }
    for (field, bad) in [
        ("source_cap", "76"),
        ("max_documents", "0"),
        ("max_documents", "321"),
        ("rrf_rank_constant", "0"),
    ] {
        assert_error(
            &format!("[namespace.retrieval]\n{field}={bad}"),
            &format!("namespace.retrieval.{field}"),
        );
    }
}
#[test]
fn the_text_analyzer_is_one_effective_setting_of_the_publication() {
    use fyrr_core::attributes::analyzer::{Analyzer, Tokenizer};
    let default = parse(MINIMAL).unwrap().config.namespace;
    // The default is an analyzer like any other: materialized, in the publication.
    assert_eq!(default.settings.analyzer, Analyzer::default());
    assert!(!default.settings.fts_positions);
    assert!(
        serde_json::to_string(&default.settings.analyzer)
            .unwrap()
            .contains("\"tokenizer\":\"simple\"")
    );
    let spelled = parse(&format!(
        "{MINIMAL}\n[namespace.analyzer]\ntokenizer = \"simple\"\n"
    ))
    .unwrap()
    .config
    .namespace;
    assert_eq!(identity(&default), identity(&spelled));
    // Token positions are a setting of their own.
    let positional = parse(&MINIMAL.replace("[namespace]", "[namespace]\nfts_positions=true"))
        .unwrap()
        .config
        .namespace;
    assert_ne!(identity(&default), identity(&positional));
    assert!(positional.settings.fts_positions);
    // The flat keys are gone: the analyzer is the one way to say it.
    for key in [
        "fts_stem",
        "fts_remove_stop_words",
        "fts_ascii_folding",
        "fts_max_token_length",
    ] {
        let value = if key == "fts_max_token_length" {
            "40"
        } else {
            "true"
        };
        assert!(
            parse(&MINIMAL.replace("[namespace]", &format!("[namespace]\n{key}={value}"))).is_err(),
            "{key}"
        );
    }
    let table = "[namespace.analyzer]\ntokenizer = \"unicode\"\nlanguage = \"german\"\n";
    let analyzed = parse(&format!("{MINIMAL}\n{table}")).unwrap();
    assert!(errors(&analyzed).is_empty(), "{:?}", errors(&analyzed));
    let namespace = analyzed.config.namespace;
    assert_ne!(identity(&default), identity(&namespace));
    // The publication says what the index does: the analyzer, not a tokenizer name apart.
    assert_eq!(namespace.settings.analyzer.tokenizer, Tokenizer::Unicode);
    assert_error(
        "[namespace.analyzer]\nlanguage = \"german\"\nmax_token_length = 0\n",
        "namespace.analyzer",
    );
    assert_error(
        "[namespace.analyzer]\nngram_min_length = 4\n",
        "namespace.analyzer",
    );
    // A language with no stop words: stemming alone.
    let stemming = parse(&format!(
        "{MINIMAL}\n[namespace.analyzer]\nlanguage = \"english\"\nstop_words = []\n"
    ))
    .unwrap();
    assert!(errors(&stemming).is_empty(), "{:?}", errors(&stemming));
    assert_eq!(
        stemming.config.namespace.settings.analyzer.stop_words,
        Some(Vec::new())
    );
    assert_error(
        "[namespace.analyzer]\ntokenizer = \"ngram\"\n",
        "namespace.analyzer",
    );
}
/// Each dense index setting is its default unless set, takes the values
/// within its bounds and refuses the ones just past them.
#[test]
fn dense_index_settings_have_a_default_and_are_bounded() {
    let auto = parse(MINIMAL).unwrap().config;
    let pinned = parse(&format!("{MINIMAL}\n[reader]\nnprobes=256"))
        .unwrap()
        .config;
    assert_eq!(auto.vector_nprobes(), 256);
    assert_eq!(pinned.vector_nprobes(), 256);
    assert!(auto.automatic_vector_probes());
    assert!(!pinned.automatic_vector_probes());
    let manual = parse(&format!(
        "{MINIMAL}\n[reader.vector_search.acme]\ncosine_routing=false"
    ))
    .unwrap()
    .config;
    assert!(!manual.automatic_vector_probes());
    assert!(manual.named("other").automatic_vector_probes());
    let configured = |name: &str, settings: &str| {
        parse(&format!(
            "{MINIMAL}\n[reader]\nnprobes=41\n[reader.vector_search.{name}]\n{settings}"
        ))
        .unwrap()
    };
    let tuned = configured(
        "acme",
        "nprobes=224\nrescore_candidates=96\ncosine_routing=true",
    );
    assert!(errors(&tuned).is_empty());
    assert_eq!(tuned.config.vector_nprobes(), 224);
    assert_eq!(tuned.config.vector_search().rescore_candidates, Some(96));
    assert!(tuned.config.vector_search().cosine_routing);
    let other = tuned.config.named("acme-other");
    assert_eq!(other.vector_nprobes(), 41);
    assert_eq!(other.vector_search(), Default::default());
    let inherited = configured("acme", "rescore_candidates=76");
    assert_eq!(inherited.config.vector_nprobes(), 41);
    assert_eq!(
        inherited.config.vector_search().rescore_candidates,
        Some(76)
    );
    assert!(!inherited.config.vector_search().cosine_routing);
    assert_eq!(
        identity(&tuned.config.namespace),
        identity(&parse(MINIMAL).unwrap().config.namespace)
    );
    assert_eq!(parse(MINIMAL).unwrap().config.reader.probe_widening, 0.35);
    let restored = parse(&format!("{MINIMAL}\n[reader]\nprobe_widening=1")).unwrap();
    assert!(errors(&restored).is_empty());
    assert_eq!(restored.config.reader.probe_widening, 1.0);
    for bad in ["1.01", "-0.01", "nan", "inf"] {
        assert_error(
            &format!("[reader]\nprobe_widening={bad}"),
            "reader.probe_widening",
        );
    }
    for (name, settings) in [
        ("ACME", "nprobes=1"),
        ("acme", "nprobes=0"),
        ("acme", "nprobes=65537"),
        ("acme", "rescore_candidates=75"),
        ("acme", "rescore_candidates=1201"),
    ] {
        assert!(
            errors(&configured(name, settings))
                .iter()
                .any(|e| e.contains("reader.vector_search"))
        );
    }

    /// A key, how its value reads, its default, values it takes and values it refuses.
    type Setting = (
        &'static str,
        fn(&fyrr_core::config::NamespaceConfig) -> String,
        &'static str,
        [&'static str; 3],
        [&'static str; 2],
    );
    let settings: [Setting; 2] = [
        (
            "dense_rq_bits",
            |namespace| namespace.settings.dense_rq_bits.to_string(),
            "1",
            ["1", "5", "9"],
            ["0", "10"],
        ),
        (
            "dense_partition_rows",
            |namespace| namespace.settings.dense_partition_rows.to_string(),
            "550",
            ["32", "1000", "4096"],
            ["31", "4097"],
        ),
    ];
    for (key, value, default, good, bad) in settings {
        let with = |set: &str| {
            parse(&MINIMAL.replace("[namespace]", &format!("[namespace]\n{key}={set}"))).unwrap()
        };
        assert_eq!(
            value(&parse(MINIMAL).unwrap().config.namespace),
            default,
            "{key}"
        );
        for good in good {
            let configured = with(good);
            assert!(errors(&configured).is_empty(), "{key}={good}");
            assert_eq!(value(&configured.config.namespace), good, "{key}");
        }
        for bad in bad {
            assert!(
                errors(&with(bad))
                    .iter()
                    .any(|error| error.contains(&format!("namespace.{key}"))),
                "{key}={bad}"
            );
        }
    }
}
#[test]
fn the_effective_configuration_shows_the_vector_defaults() {
    let values = parse(MINIMAL).unwrap().effective_values(&env(&[]));
    for (path, shown) in [
        ("namespace.dense_metric", "\"cosine\""),
        ("namespace.dense_element", "\"f16\""),
    ] {
        let value = values.iter().find(|value| value.path == path);
        assert_eq!(value.map(|value| value.value.as_str()), Some(shown));
    }
}

#[test]
fn dense_metric_and_element_default_to_cosine_and_f16_and_are_recorded_when_set() {
    use fyrr_core::config::{DenseElement, DenseMetric};
    let legacy = parse(MINIMAL).unwrap().config.namespace;
    assert_eq!(legacy.settings.dense_metric, DenseMetric::Cosine);
    assert_eq!(legacy.settings.dense_element, DenseElement::F16);
    // The defaults spelled out are the defaults.
    let spelled = parse(&MINIMAL.replace(
        "[namespace]",
        "[namespace]\ndense_metric='cosine'\ndense_element='f16'",
    ))
    .unwrap();
    assert!(errors(&spelled).is_empty());
    assert_eq!(identity(&spelled.config.namespace), identity(&legacy));
    let mut digests = vec![identity(&legacy)];
    for (metric, element) in [
        ("squared_l2", "f16"),
        ("dot", "f16"),
        ("cosine", "f32"),
        ("dot", "f32"),
    ] {
        let configured = parse(&MINIMAL.replace(
            "[namespace]",
            &format!("[namespace]\ndense_metric='{metric}'\ndense_element='{element}'"),
        ))
        .unwrap();
        assert!(errors(&configured).is_empty(), "{metric} {element}");
        digests.push(identity(&configured.config.namespace));
    }
    let distinct: std::collections::BTreeSet<_> = digests.iter().collect();
    assert_eq!(distinct.len(), digests.len(), "{digests:?}");
    for bad in ["euclidean", "hamming", "l2"] {
        assert!(
            parse(&MINIMAL.replace("[namespace]", &format!("[namespace]\ndense_metric='{bad}'")))
                .is_err(),
            "{bad}"
        );
    }
    for bad in ["f64", "i8", "bf16"] {
        assert!(
            parse(&MINIMAL.replace(
                "[namespace]",
                &format!("[namespace]\ndense_element='{bad}'")
            ))
            .is_err(),
            "{bad}"
        );
    }
}
#[test]
fn namespace_vectors_are_declared_with_dimensions_and_a_source_and_are_recorded() {
    let declared = format!(
        "{MINIMAL}\n[namespace.write_api]\n[namespace.attributes]\ntitle='string'\nbody='int'\n\
         [namespace.vectors.image]\ndimensions=512\n[namespace.vectors.title_vec]\ndimensions=1024\nfrom='title'"
    );
    let loaded = parse(&declared).unwrap();
    assert!(errors(&loaded).is_empty(), "{:?}", errors(&loaded));
    let vectors = &loaded.config.namespace.settings.vectors;
    assert_eq!(vectors["image"].dimensions, 512);
    assert_eq!(vectors["image"].from, None);
    assert_eq!(vectors["title_vec"].from.as_deref(), Some("title"));
    // They are part of what the namespace records.
    let without = parse(&format!(
        "{MINIMAL}\n[namespace.write_api]\n[namespace.attributes]\ntitle='string'\nbody='int'"
    ))
    .unwrap();
    assert_ne!(
        identity(&loaded.config.namespace),
        identity(&without.config.namespace)
    );
    // A name that is built in, an attribute's, malformed, a source that is not a
    // declared string attribute, a source of other dimensions than the model's,
    // more than the limit, and a namespace no API writes are refused.
    let head = format!(
        "{MINIMAL}\n[namespace.write_api]\n[namespace.attributes]\ntitle='string'\nbody='int'\n"
    );
    for bad in [
        "[namespace.vectors.vector]\ndimensions=8",
        "[namespace.vectors.title]\ndimensions=8",
        "[namespace.vectors.Bad-Name]\ndimensions=8",
        "[namespace.vectors.image]\ndimensions=0",
        "[namespace.vectors.image]\ndimensions=8193",
        "[namespace.vectors.image]\ndimensions=1024\nfrom='missing'",
        "[namespace.vectors.image]\ndimensions=1024\nfrom='body'",
        "[namespace.vectors.image]\ndimensions=512\nfrom='title'",
        "[namespace.vectors.image]\ndimensions=12",
        "[namespace.vectors.id]\ndimensions=8",
    ] {
        let loaded = parse(&format!("{head}{bad}")).unwrap();
        assert!(
            errors(&loaded)
                .iter()
                .any(|error| error.contains("namespace.vectors")),
            "{bad}: {:?}",
            errors(&loaded)
        );
    }
    let many: String = (0..=fyrr_core::limits::schema::MAX_VECTOR_ATTRIBUTES)
        .map(|n| format!("[namespace.vectors.v{n}]\ndimensions=8\n"))
        .collect();
    assert!(!errors(&parse(&format!("{head}{many}")).unwrap()).is_empty());
    let unwritten = parse(&format!(
        "{MINIMAL}\n[namespace.vectors.image]\ndimensions=8"
    ))
    .unwrap();
    assert!(
        errors(&unwritten)
            .iter()
            .any(|error| error.contains("namespace.vectors"))
    );
}
#[test]
fn a_multi_vector_attribute_needs_the_cosine_metric_and_no_source() {
    let declared = |metric: &str, vector: &str| {
        let head = MINIMAL.replace(
            "[namespace]",
            &format!("[namespace]\ndense_metric='{metric}'"),
        );
        parse(&format!(
            "{head}[namespace.write_api]\n[namespace.attributes]\ntitle='string'\n\
             [namespace.vectors.tokens]\ndimensions=1024\n{vector}"
        ))
        .unwrap()
    };
    let loaded = declared("cosine", "multi=true");
    assert!(errors(&loaded).is_empty(), "{:?}", errors(&loaded));
    assert!(loaded.config.namespace.settings.vectors["tokens"].multi);
    // `multi` is a setting of its own.
    assert_ne!(
        identity(&loaded.config.namespace),
        identity(&declared("cosine", "").config.namespace)
    );
    assert!(!declared("cosine", "").config.namespace.settings.vectors["tokens"].multi);
    // Lance scores a list of vectors by cosine only, and nothing embeds one
    // from a text. The metric is refused by name.
    for metric in ["dot", "squared_l2"] {
        let found = errors(&declared(metric, "multi=true"));
        assert!(
            found
                .iter()
                .any(|error| error.contains("vector_attribute_metric_invalid")),
            "{metric}: {found:?}"
        );
        assert!(errors(&declared(metric, "")).is_empty());
    }
    assert!(!errors(&declared("cosine", "multi=true\nfrom='title'")).is_empty());
}
#[test]
fn namespace_attributes_are_declared_by_name_and_type() {
    use fyrr_core::attributes::AttributeType;
    let declared = parse(&format!(
        "{MINIMAL}\n[namespace.attributes]\ncreated='datetime'\npriority='int'\ndone='bool'"
    ))
    .unwrap();
    assert!(errors(&declared).is_empty());
    let attributes = &declared.config.namespace.settings.attributes;
    assert_eq!(attributes["created"], AttributeType::Datetime);
    assert_eq!(attributes["priority"], AttributeType::Int);
    assert_eq!(attributes["done"], AttributeType::Bool);
    // A namespace fed by connectors always has their metadata columns; one
    // written through the API has none but its own.
    let connector = parse(MINIMAL).unwrap();
    assert_eq!(
        connector
            .config
            .namespace
            .settings
            .attributes
            .keys()
            .collect::<Vec<_>>(),
        ["created_at", "labels", "status", "team", "title"]
    );
    assert!(errors(&connector).is_empty());
    let indexed = |name: &str, choice: &str| {
        parse(&format!(
            "{MINIMAL}\n[namespace.attribute_indexes.{name}]\nindex={choice}"
        ))
    };
    for choice in ["'bitmap'", "'btree'", "false"] {
        let configured = indexed("status", choice).unwrap();
        assert!(errors(&configured).is_empty());
        assert_ne!(
            identity(&configured.config.namespace),
            identity(&connector.config.namespace)
        );
    }
    let auto = indexed("status", "true").unwrap();
    assert!(errors(&auto).is_empty());
    assert_eq!(
        identity(&auto.config.namespace),
        identity(&connector.config.namespace)
    );
    assert!(indexed("status", "'unknown'").is_err());
    for name in ["created_at", "labels", "missing"] {
        assert!(!errors(&indexed(name, "'btree'").unwrap()).is_empty());
    }
    assert!(
        parse(&format!("{MINIMAL}\n[namespace.write_api]"))
            .unwrap()
            .config
            .namespace
            .settings
            .attributes
            .is_empty()
    );
    let source = "[[sources]]\nid='docs'\ntype='test'\npermissions='fixed'\nreaders=['grp:allow']";
    let both = format!("[namespace.write_api]\n{source}");
    let mixed = parse(&format!("{MINIMAL}\n{both}")).unwrap();
    assert_eq!(errors(&mixed), Vec::<String>::new());
    assert!(mixed.config.named("other").sources.is_empty());
    let settings = &mixed.config.namespace.settings;
    assert_eq!(
        settings.attributes,
        connector.config.namespace.settings.attributes
    );
    assert!(settings.attribute_indexes["title"].full_text);
    for (name, _) in fyrr_core::attributes::CONNECTOR_COLUMNS {
        assert_error(
            &format!("{both}\n[namespace.attributes]\n{name}='int'"),
            "namespace.attributes",
        );
        assert_error(
            &format!("[namespace.write_api]\ntext_attribute='{name}'\n{source}"),
            "namespace.write_api.text_attribute",
        );
    }
    assert_error(&both.replace("docs", "_api"), "sources[0].id");
    assert_error(
        &format!(
            "{both}\n[writer.serve.admin]\nlisten='127.0.0.1:8080'\noperator_token={{env='TOKEN'}}\n[writer.serve.notes]"
        ),
        "writer.serve.notes",
    );
    let retyped = parse(&format!("{MINIMAL}\n[namespace.attributes]\ntitle='int'")).unwrap();
    assert!(
        errors(&retyped)
            .iter()
            .any(|error| error.contains("namespace.attributes")),
        "a connector column keeps its type"
    );
    for name in ["_hidden", "source_id", "Bad-Name"] {
        let rejected = parse(&format!(
            "{MINIMAL}\n[namespace.attributes]\n\"{name}\"='int'"
        ))
        .unwrap();
        assert!(
            errors(&rejected)
                .iter()
                .any(|error| error.contains("namespace.attributes")),
            "{name}"
        );
    }
    assert!(parse(&format!("{MINIMAL}\n[namespace.attributes]\na='decimal'")).is_err());
}

#[test]
fn config_unit_roundtrip_cases() {
    use fyrr_core::units::{ByteSize, ConfigDuration};
    for (text, expected, canonical) in [
        ("30s", ConfigDuration::from_secs(30), "30s"),
        ("250ms", ConfigDuration::from_millis(250), "250ms"),
        ("7d", ConfigDuration::from_days(7), "7d"),
        ("3600s", ConfigDuration::from_secs(3600), "1h"),
        ("90s", ConfigDuration::from_secs(90), "90s"),
        ("0ms", ConfigDuration::from_millis(0), "0ms"),
    ] {
        assert_eq!(text.parse(), Ok(expected), "{text}");
        assert_eq!(expected.to_string(), canonical, "{text}");
        assert_eq!(canonical.parse(), Ok(expected), "{canonical}");
    }
    for bad in [
        "",
        "30",
        "s",
        "1.5h",
        "-1s",
        "01s",
        "1 s",
        "1H",
        "99999999999999999999d",
    ] {
        assert!(bad.parse::<ConfigDuration>().is_err(), "{bad}");
    }
    for (text, expected, canonical) in [
        ("4096", ByteSize::bytes(4096), "4KiB"),
        ("64KiB", ByteSize::kib(64), "64KiB"),
        ("1536MiB", ByteSize::mib(1536), "1536MiB"),
        ("1000", ByteSize::bytes(1000), "1000B"),
    ] {
        assert_eq!(text.parse(), Ok(expected), "{text}");
        assert_eq!(expected.to_string(), canonical, "{text}");
        assert_eq!(canonical.parse(), Ok(expected), "{canonical}");
    }
    for bad in ["", "MiB", "1.5MiB", "1MB", "1 MiB", "-1"] {
        assert!(bad.parse::<ByteSize>().is_err(), "{bad}");
    }
    assert_eq!(
        serde_json::from_str::<ConfigDuration>(r#""30\u0073""#).unwrap(),
        ConfigDuration::from_secs(30)
    );
    assert_eq!(
        serde_json::from_str::<ByteSize>(r#""64\u004biB""#).unwrap(),
        ByteSize::kib(64)
    );
}

/// A snapshot file's builder's clock is taken to run ahead by at most a day.
#[test]
fn the_snapshot_clock_skew_is_bounded() {
    assert!(errors_with("[identity.directory]\nmax_clock_skew='24h'\n").is_empty());
    assert_error(
        "[identity.directory]\nmax_clock_skew='25h'\n",
        "identity.directory.max_clock_skew",
    );
}

#[test]
fn directory_defaults_to_none_and_rejects_unimplemented_providers() {
    let loaded = parse(MINIMAL).unwrap();
    assert_eq!(
        loaded.config.identity.directory.provider,
        fyrr_core::config::DirectoryProvider::None
    );
    assert!(
        loaded
            .missing_secrets(&env(&[("FYRR_IDENTITY_KEY", SENTINEL)]))
            .is_empty()
    );
    assert!(
        parse(&format!(
            "{MINIMAL}\n[identity.directory]\nprovider='google-workspace'\n"
        ))
        .is_err()
    );
    let invalid = errors_with(
        "[identity.directory]\nprovider='snapshot'\nsnapshot_file='users.json'\nlinks_file=''\n",
    );
    assert!(
        invalid
            .iter()
            .any(|issue| issue.contains("identity.directory.links_file"))
    );
    let example = parse(&common::read(EXAMPLE)).unwrap();
    assert!(example.config.identity.directory.credentials.is_none());
}

#[test]
fn unused_identity_selectors_are_rejected_and_absent_from_effective_config() {
    let issue = parse(&with_identity("user_key='email'")).unwrap_err();
    assert!(issue.to_string().contains("user_key"), "{issue}");
    for (extra, field) in [
        (
            "[identity.oidc]\nissuer='https://issuer.invalid'\naudience='fixture'\nsubject_claim='sub'\n",
            "subject_claim",
        ),
        (
            "[identity.oidc]\nissuer='https://issuer.invalid'\naudience='fixture'\nsubject_claim='email'\n",
            "subject_claim",
        ),
    ] {
        let issue = parse(&format!("{MINIMAL}\n{extra}")).unwrap_err();
        assert!(issue.to_string().contains(field), "{issue}");
    }
    let loaded = parse(&format!(
        "{MINIMAL}\n[identity.oidc]\nissuer='https://issuer.invalid'\naudience='fixture'\n"
    ))
    .unwrap();
    let values = loaded.effective_values(&env(&[]));
    assert!(!values.iter().any(|value| matches!(
        value.path.as_str(),
        "identity.user_key" | "identity.oidc.subject_claim"
    )));
}

#[test]
fn identity_keys_are_required_before_runtime() {
    let without = MINIMAL.replace("hashing_key = { env = \"FYRR_IDENTITY_KEY\" }\n", "");
    assert!(
        errors(&parse(&without).unwrap())
            .iter()
            .any(|error| error.contains("identity.hashing_key"))
    );
    let synced =
        "[[sources]]\nid = \"j\"\ntype = \"jira\"\n[sources.intervals]\npermissions = \"30m\"";
    assert!(
        errors_with(synced)
            .iter()
            .any(|error| error.contains("identity.encryption_key") && error.contains("sources[0]"))
    );
    assert_eq!(
        errors(&parse(&format!("{}\n{synced}", encrypted())).unwrap()),
        Vec::<String>::new()
    );
    let fixed = "[[sources]]\nid = \"f\"\ntype = \"local-files\"\npermissions = \"fixed\"\nreaders = [\"grp:a\"]";
    assert_eq!(errors_with(fixed), Vec::<String>::new());
}

const KEYCLOAK_DIRECTORY: &str = "[identity.directory]\nprovider = \"keycloak\"\nendpoint = \"https://sso.example\"\nrealm = \"acme\"\nclient_id = \"fyrr-directory\"\ncredentials = { env = \"FYRR_DIRECTORY_SECRET\" }\nverified_domains = [\"example.com\"]\n";

#[test]
fn keycloak_directory_derives_oidc_issuer_profile_and_keys() {
    let base = encrypted();
    let directory = |text: &str| errors(&parse(&format!("{base}\n{text}")).unwrap());
    for (bytes, valid) in [(0, false), (1, true), (256, true), (257, false)] {
        let config = KEYCLOAK_DIRECTORY.replace("acme", &"r".repeat(bytes));
        let issues = directory(&config);
        assert_eq!(issues.is_empty(), valid, "{bytes}: {issues:?}");
    }
    let insecure = directory(&format!(
        "{KEYCLOAK_DIRECTORY}issuer = 'http://login.example'"
    ));
    assert!(
        insecure
            .iter()
            .any(|e| e.contains("identity.directory.issuer"))
    );
    let derived = parse(&format!(
        "{base}\n{KEYCLOAK_DIRECTORY}[identity.oidc]\naudience = \"fyrr\"\n"
    ))
    .unwrap();
    assert_eq!(errors(&derived), Vec::<String>::new());
    let oidc = derived.config.identity.oidc.as_ref().unwrap();
    assert_eq!(oidc.issuer, "https://sso.example/realms/acme");
    assert!(oidc.keycloak);
    assert_eq!(
        oidc.jwks_url,
        "https://sso.example/realms/acme/protocol/openid-connect/certs"
    );
    // Explicit values win, including keycloak = false and a pinned key URL.
    let explicit = parse(&format!(
        "{base}\n{KEYCLOAK_DIRECTORY}[identity.oidc]\naudience = \"fyrr\"\nkeycloak = false\njwks_url = \"https://keys.example/jwks\"\n"
    ))
    .unwrap();
    let oidc = explicit.config.identity.oidc.as_ref().unwrap();
    assert_eq!(oidc.issuer, "https://sso.example/realms/acme");
    assert!(!oidc.keycloak);
    assert_eq!(oidc.jwks_url, "https://keys.example/jwks");
    // A configured directory issuer replaces the realm URL.
    let issued = parse(&format!(
        "{base}\n{KEYCLOAK_DIRECTORY}issuer = \"https://login.example/realms/acme\"\n[identity.oidc]\naudience = \"fyrr\"\n"
    ))
    .unwrap();
    assert_eq!(
        issued.config.identity.oidc.as_ref().unwrap().issuer,
        "https://login.example/realms/acme"
    );
    // keycloak = true without a directory derives the key URL from the issuer.
    let profile = parse(&format!(
        "{MINIMAL}\n[identity.oidc]\nissuer = \"https://sso.example/realms/acme/\"\naudience = \"fyrr\"\nkeycloak = true\n"
    ))
    .unwrap();
    assert_eq!(errors(&profile), Vec::<String>::new());
    assert_eq!(
        profile.config.identity.oidc.as_ref().unwrap().jwks_url,
        "https://sso.example/realms/acme/protocol/openid-connect/certs"
    );
    for setting in [
        "profile = 'entra'",
        "bind_external_id = true",
        "advertised_scope = 'two scopes'",
    ] {
        assert_error(
            &format!(
                "[identity.oidc]\nissuer='https://sso.example'\naudience='fyrr'\nkeycloak=true\n{setting}"
            ),
            "identity.oidc",
        );
    }
    // Without either, issuer and jwks_url stay required.
    let bare = errors(
        &parse(&format!(
            "{MINIMAL}\n[identity.oidc]\naudience = \"fyrr\"\n"
        ))
        .unwrap(),
    );
    for path in ["identity.oidc.issuer", "identity.oidc.jwks_url"] {
        assert!(
            bare.iter().any(|error| error.contains(path)),
            "{path}: {bare:?}"
        );
    }
}

#[test]
fn oidc_issuer_must_match_the_directory_issuer() {
    let base = encrypted();
    for directory in [
        KEYCLOAK_DIRECTORY,
        "[identity.directory]\nprovider = \"scim\"\nissuer = \"https://sso.example/realms/acme\"\nverified_domains = [\"example.com\"]\n",
    ] {
        let oidc = |issuer: &str| {
            errors(&parse(&format!(
                "{base}\n{directory}[identity.oidc]\nissuer = \"{issuer}\"\naudience = \"fyrr\"\njwks_url = \"https://sso.example/keys\"\n"
            ))
            .unwrap())
        };
        assert_eq!(
            oidc("https://sso.example/realms/acme"),
            Vec::<String>::new()
        );
        let other = oidc("https://sso.example/realms/other");
        assert!(
            other
                .iter()
                .any(|error| error.contains("identity.oidc.issuer")),
            "{other:?}"
        );
    }
}

#[test]
fn chat_sources_default_corporate_domains_to_verified_domains() {
    let text = format!(
        "{}\n{KEYCLOAK_DIRECTORY}[[sources]]\nid = \"s\"\ntype = \"slack\"\n[sources.intervals]\npermissions = \"30m\"\n[[sources]]\nid = \"j\"\ntype = \"jira\"\n[sources.intervals]\npermissions = \"30m\"\n[sources.settings]\ncorporate_domains = [\"corp.example\"]\n[[sources]]\nid = \"f\"\ntype = \"local-files\"\npermissions = \"fixed\"\nreaders = [\"grp:a\"]\n",
        encrypted()
    );
    let loaded = parse(&text).unwrap();
    let sources = &loaded.config.sources;
    assert_eq!(
        sources[0].settings["corporate_domains"],
        serde_json::json!(["example.com"])
    );
    assert_eq!(
        sources[1].settings["corporate_domains"],
        serde_json::json!(["corp.example"]),
        "an explicit value wins"
    );
    assert!(!sources[2].settings.contains_key("corporate_domains"));
    let unset = parse(&format!(
        "{}\n[[sources]]\nid = \"s\"\ntype = \"slack\"\n[sources.intervals]\npermissions = \"30m\"\n",
        encrypted()
    ))
    .unwrap();
    assert!(
        !unset.config.sources[0]
            .settings
            .contains_key("corporate_domains")
    );
}

/// The readers of a local-files source are in every row, a quarantine marker's
/// too: with a small group they must leave room for the rest of the marker
/// (5,120 bytes), or every sync of the source would send a batch over the
/// limit (#399, N79). Providers whose rows do not carry them are not bounded.
#[test]
fn local_files_readers_must_fit_a_marker_row_of_a_connector_batch() {
    let source = |provider: &str, group: &str, document: &str, readers: &[String]| {
        let list: Vec<String> = readers.iter().map(|r| format!("\"{r}\"")).collect();
        format!(
            "[writer]\ndocument_max_bytes = \"{document}\"\n[writer.commit]\ngroup_max_bytes = \"{group}\"\n\
             [[sources]]\nid = \"files\"\ntype = \"{provider}\"\npermissions = \"fixed\"\n\
             readers = [{}]\n[sources.scope]\npaths = [\"/srv/docs\"]",
            list.join(", ")
        )
    };
    let reader = |n: usize, len: usize| format!("grp:{n:04}{}", "x".repeat(len - 8));
    let many: Vec<String> = (0..2_000).map(|n| reader(n, 600)).collect();
    // N79: 2,000 readers of 600 bytes make a 1,208,481-byte marker row at 1 MiB.
    assert_error(
        &source("local-files", "1MiB", "512KiB", &many),
        "sources[0].readers",
    );
    // A provider whose rows do not carry the readers takes them at any size.
    let other = errors_with(&source("markdown-dir", "1MiB", "512KiB", &many));
    assert!(
        other.iter().all(|e| !e.contains("sources[0].readers")),
        "{other:#?}"
    );
    // 200 readers of 600 bytes publish at a group of 200 KiB.
    let some: Vec<String> = (0..200).map(|n| reader(n, 600)).collect();
    let small = errors_with(&source("local-files", "200KiB", "64KiB", &some));
    assert!(small.is_empty(), "{small:#?}");
    // 1 MiB less the marker leaves 1,043,456 bytes: each reader takes its
    // length and a 4-byte offset.
    let mut fits: Vec<String> = (0..1_727).map(|n| reader(n, 600)).collect();
    fits.push(reader(9_999, 344));
    let exact = errors_with(&source("local-files", "1MiB", "512KiB", &fits));
    assert!(exact.is_empty(), "{exact:#?}");
    *fits.last_mut().unwrap() = reader(9_999, 345);
    assert_error(
        &source("local-files", "1MiB", "512KiB", &fits),
        "sources[0].readers",
    );
}
