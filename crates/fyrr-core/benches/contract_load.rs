//! Run with cargo bench -p fyrr-core --bench contract_load.
//!
//! What the reader pays inside `fyrr-core` per stored contract and per
//! request: the load of an identity artifact by its stages, the parse and
//! validation of a `search` request, HTTP body decoding and duplicate checks,
//! and `Config::with_settings`. Each case prints the fastest and the median
//! of its repetitions in microseconds.
use std::collections::BTreeSet;
use std::hint::black_box;
use std::time::Instant;

use fyrr_core::http_api::QueryRequest;
use fyrr_core::identity::{
    HashingScheme, IDENTITY_CONTRACT_VERSION, IdentityArtifact, IndexedIdentity, Principal,
    SubjectBinding,
};
use fyrr_core::mcp::{SearchInput, decode, decode_bytes, repeats_a_member};
use fyrr_core::publication::PolicyArtifact;
use fyrr_core::{Contract, parse_contract, write_contract};
use serde_json::{Value, json};

/// Groups each user is in.
const GROUPS_EACH: usize = 8;

#[allow(clippy::print_stdout)] // Print one result per benchmark case.
fn main() {
    for users in [10_000, 100_000] {
        identity(users);
    }
    search();
    with_settings();
    vector_queries();
    write_body();
    content_manifest();
}

/// The fastest and the median of `repeat` runs of `run`, in microseconds.
fn time(repeat: usize, mut run: impl FnMut()) -> (f64, f64) {
    let mut runs: Vec<f64> = (0..repeat)
        .map(|_| {
            let started = Instant::now();
            run();
            started.elapsed().as_secs_f64() * 1e6
        })
        .collect();
    runs.sort_by(f64::total_cmp);
    (runs[0], runs[repeat / 2])
}

#[allow(clippy::print_stdout)]
fn report(case: &str, repeat: usize, run: impl FnMut()) {
    let (fastest, median) = time(repeat, run);
    println!("{case}: fastest {fastest:.1} µs, median {median:.1} µs ({repeat} runs)");
}

/// A hashed name of `kind` (`tok` or `key`), distinct per `n`.
fn hashed(kind: &str, n: usize) -> String {
    let digest = fyrr_core::limits::digest(format!("{kind}{n}").as_bytes());
    format!("{kind}:{}", &digest["sha256:".len()..])
}

/// An identity of `users` principals as the writer stores it: each user has
/// its own token and is in `GROUPS_EACH` of `users / 20` groups, and has one
/// subject binding.
fn artifact(users: usize) -> IdentityArtifact {
    let groups = users / 20;
    // The writer stores the tokens of a `BTreeSet` in ascending order and
    // indexes each principal's tokens and groups against that sorted list.
    let total_tokens = users + groups;
    let mut keyed: Vec<(String, usize)> =
        (0..total_tokens).map(|n| (hashed("tok", n), n)).collect();
    keyed.sort_unstable_by(|a, b| a.0.cmp(&b.0));
    let mut rank = vec![0u32; total_tokens];
    let mut tokens = Vec::with_capacity(total_tokens);
    for (sorted_index, (token, original)) in keyed.into_iter().enumerate() {
        rank[original] = u32::try_from(sorted_index).unwrap();
        tokens.push(token);
    }
    let principals = (0..users)
        .map(|user| {
            let user_groups: Vec<u32> = (0..GROUPS_EACH)
                .map(|k| rank[users + (user * 7 + k * 131) % groups])
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect();
            let mut user_tokens = Vec::with_capacity(1 + user_groups.len());
            user_tokens.push(rank[user]);
            user_tokens.extend(&user_groups);
            user_tokens.sort_unstable();
            Principal {
                accounts: Default::default(),
                key: hashed("key", user),
                tokens: user_tokens,
                groups: user_groups,
            }
        })
        .collect();
    IdentityArtifact {
        schema_version: IDENTITY_CONTRACT_VERSION,
        namespace: "bench".into(),
        generation: 1,
        hashing_key_mac: None,
        hashing: HashingScheme {
            algorithm: "hmac-sha256".into(),
            key_id: "bench-key".into(),
        },
        tokens,
        principals,
        directory: true,
        inputs: None,
        subjects: (0..users)
            .map(|user| SubjectBinding {
                subject: hashed("key", users * 10 + user),
                principal: hashed("key", user),
            })
            .collect(),
        recovery: None,
    }
}

#[allow(clippy::print_stdout)]
fn identity(users: usize) {
    let artifact = artifact(users);
    let bytes = write_contract(&artifact);
    println!(
        "identity of {users} principals: {} bytes ({:.1} MiB)",
        bytes.len(),
        bytes.len() as f64 / 1_048_576.0
    );
    let repeat = 7;
    // Each stage's time includes dropping what it builds, so the stages add up
    // to more than `parse_contract`, which drops its reads once.
    report(&format!("identity {users}: digest"), repeat, || {
        black_box(fyrr_core::limits::digest(&bytes));
    });
    // `parse_contract`'s check before its one read.
    report(&format!("identity {users}: utf-8 check"), repeat, || {
        black_box(std::str::from_utf8(&bytes).unwrap());
    });
    // The read before the typed one that `parse_contract` made of every
    // document before #1083: the members, for the version and
    // `CHECK_DOCUMENT`.
    report(&format!("identity {users}: first read"), repeat, || {
        let members: std::collections::BTreeMap<String, &serde_json::value::RawValue> =
            serde_json::from_slice(&bytes).unwrap();
        black_box(members);
    });
    // `parse_contract`'s one read: of the text the UTF-8 check returned.
    let text = std::str::from_utf8(&bytes).unwrap();
    report(&format!("identity {users}: typed read"), repeat, || {
        black_box(serde_json::from_str::<IdentityArtifact>(text).unwrap());
    });
    report(&format!("identity {users}: validate"), repeat, || {
        artifact.validate().unwrap();
    });
    let indexed = IndexedIdentity::from(artifact);
    report(
        &format!("identity {users}: validate indexed"),
        repeat,
        || {
            indexed.validate().unwrap();
        },
    );
    let parsed = || serde_json::from_slice::<IdentityArtifact>(&bytes).unwrap();
    report(&format!("identity {users}: index"), repeat, {
        let mut copies: Vec<_> = (0..repeat).map(|_| parsed()).collect();
        move || {
            black_box(IndexedIdentity::from(copies.pop().unwrap()));
        }
    });
    report(&format!("identity {users}: parse_contract"), repeat, || {
        black_box(parse_contract::<IndexedIdentity>(&bytes).unwrap());
    });
}

/// The `search` arguments of a typical request and of a filter-heavy one, with
/// every filter list at its bound (`limits::mcp`) and no query vectors, as the
/// MCP tool reads and validates them.
#[allow(clippy::print_stdout)]
fn search() {
    let typical = json!({
        "query": "quarterly revenue forecast for the northern region",
        "limit": 10,
        "output": "excerpt",
        "sources": ["jira-acme", "slack-acme"],
        "updated_after": "2026-01-01T00:00:00Z",
    });
    let values = |n: usize, bytes: usize| -> Vec<String> {
        (0..n)
            .map(|i| format!("{i:0>width$}", width = bytes))
            .collect()
    };
    let leaf = |i: usize| json!({"field":"project","op":"eq","value":format!("p{i}")});
    let filter_heavy = json!({
        "query": "q".repeat(4096),
        "limit": 75,
        "output": "content",
        "sources": values(64, 512),
        "source_types": values(64, 512),
        "projects": values(64, 512),
        "authors": values(64, 512),
        "attributes": (0..16)
            .map(|i| json!({"key": format!("attribute.{i}"), "values": values(64, 384)}))
            .collect::<Vec<_>>(),
        "exclude": (0..100)
            .map(|i| json!({"source_id": format!("{i:0>512}"), "root_id": format!("{i:0>512}")}))
            .collect::<Vec<_>>(),
        "filter": {"and": (0..63).map(leaf).collect::<Vec<_>>()},
        "deadline_ms": 30_000,
    });
    for (case, arguments) in [("typical", typical), ("filter-heavy", filter_heavy)] {
        let text = serde_json::to_vec(&arguments).unwrap();
        let input = QueryRequest::from(decode::<SearchInput>(arguments.clone()).unwrap());
        input.validate().unwrap();
        println!("search {case}: {} bytes of arguments", text.len());
        let repeat = if case == "typical" { 10_001 } else { 101 };
        report(
            &format!("search {case}: bytes to JSON value"),
            repeat,
            || {
                black_box(serde_json::from_slice::<Value>(&text).unwrap());
            },
        );
        // The reader's read of the arguments it was handed, each run its own
        // copy, made before the clock starts.
        report(&format!("search {case}: value to request"), repeat, {
            let mut copies: Vec<Value> = (0..repeat).map(|_| arguments.clone()).collect();
            move || {
                black_box(QueryRequest::from(
                    decode::<SearchInput>(copies.pop().unwrap()).unwrap(),
                ));
            }
        });
        report(&format!("search {case}: validate"), repeat, || {
            input.validate().unwrap();
        });
        report(&format!("search {case}: filter tree"), repeat, || {
            black_box(input.search.filter_tree());
        });
        query_body(case, &text, repeat);
    }
}

/// `Config::with_settings` of the policy fixture over a minimal configuration.
fn with_settings() {
    let config = fyrr_core::config::parse(
        r#"
[namespace]
name = "acme"
[storage]
uri = "s3://fyrr-data/acme"
[identity]
hashing_key = { env = "FYRR_IDENTITY_KEY" }
[embedding]
endpoint = "https://embeddings.example/v1"
"#,
    )
    .unwrap()
    .config;
    let policy: PolicyArtifact = parse_contract(include_bytes!(
        "../../../fixtures/contracts/policy-artifact/valid.json"
    ))
    .unwrap();
    assert!(config.with_settings(&policy.settings).is_some());
    report("with_settings", 10_001, || {
        black_box(config.with_settings(&policy.settings));
    });
}

#[allow(clippy::print_stdout)]
fn query_body(case: &str, bytes: &[u8], repeat: usize) {
    decode_bytes::<QueryRequest>(bytes)
        .unwrap()
        .validate()
        .unwrap();
    println!("query {case}: {} bytes", bytes.len());
    report(&format!("query {case}: decode_bytes"), repeat, || {
        black_box(decode_bytes::<QueryRequest>(black_box(bytes)).unwrap());
    });
}

fn vector_queries() {
    let vector: Vec<_> = (1..=1024).map(|i| f64::from(i) / 10_000.0).collect();
    let short = vec![vec![0.125; 1024]; 16];
    let text = json!({"query": "quarterly revenue forecast", "limit": 10});
    let single = json!({"vector": vector});
    let request = decode::<QueryRequest>(single.clone()).unwrap();
    query_body(
        "serialized 1024-dim vector",
        &serde_json::to_vec(&request).unwrap(),
        1_001,
    );
    let filtered =
        json!({"vector": vector, "filter": {"field": "project", "op": "eq", "value": "n"}});
    let scoped = json!({"vector": vector, "sources": ["jira-acme"]});
    let ungrouped = json!({"vector": vector, "group_documents": false});
    let multi16 = json!({"vectors": short, "vector_attribute": "embeddings"});
    let multi = json!({"vectors": vec![vector; 32], "vector_attribute": "embeddings"});
    for (case, body, repeat) in [
        ("small text", text, 10_001),
        ("1024-dim vector", single, 1_001),
        ("1024-dim vector with filter", filtered, 1_001),
        ("1024-dim vector with sources", scoped, 1_001),
        ("1024-dim vector without grouping", ungrouped, 1_001),
        ("16x1024 short vectors", multi16, 101),
        ("32x1024-dim vectors", multi, 101),
    ] {
        query_body(case, &serde_json::to_vec(&body).unwrap(), repeat);
    }
}

#[allow(clippy::print_stdout)]
fn write_body() {
    let upserts: Vec<_> = (0..10_000)
        .map(|id| json!({"id": id.to_string(), "text": "quarterly forecast", "project": "north"}))
        .collect();
    let bytes = serde_json::to_vec(&json!({"upserts": upserts})).unwrap();
    assert!(!repeats_a_member(&bytes));
    println!("write 10,000 rows: {} bytes", bytes.len());
    report("write 10,000 rows: repeats_a_member", 101, || {
        assert!(!black_box(repeats_a_member(black_box(&bytes))));
    });
}

/// `parse_contract::<ContentManifest>` of a manifest with 1,000 `FileRef`s.
#[allow(clippy::print_stdout)]
fn content_manifest() {
    use fyrr_core::envelope::FileRef;
    use fyrr_core::publication::ContentManifest;

    let mut manifest: ContentManifest = parse_contract(include_bytes!(
        "../../../fixtures/contracts/content-manifest/manifest.json"
    ))
    .unwrap();
    let files = 1_000;
    manifest.files = (0..files)
        .map(|n| FileRef {
            path: format!("data/file-{n:06}.lance"),
            size_bytes: 18_734 + n as u64,
            digest: fyrr_core::limits::digest(format!("file-{n}").as_bytes()),
        })
        .collect();
    let bytes = write_contract(&manifest);
    let text = std::str::from_utf8(&bytes).unwrap();
    assert_eq!(
        serde_json::from_str::<ContentManifest>(text).unwrap(),
        manifest
    );
    assert_eq!(parse_contract::<ContentManifest>(&bytes).unwrap(), manifest);
    println!(
        "content manifest of {files} files: {} bytes ({:.1} KiB)",
        bytes.len(),
        bytes.len() as f64 / 1024.0
    );
    report(&format!("manifest {files} files: first read"), 101, || {
        let members: std::collections::BTreeMap<String, &serde_json::value::RawValue> =
            serde_json::from_slice(&bytes).unwrap();
        black_box(members);
    });
    report(&format!("manifest {files} files: typed read"), 101, || {
        black_box(serde_json::from_str::<ContentManifest>(text).unwrap());
    });
    report(
        &format!("manifest {files} files: parse_contract"),
        101,
        || {
            black_box(parse_contract::<ContentManifest>(&bytes).unwrap());
        },
    );
}
