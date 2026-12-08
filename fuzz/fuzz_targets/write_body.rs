//! The body of a write API request, through the checks that read no storage
//! (`crates/fyrr-writer/src/write_api.rs`): it is accepted, or refused with a
//! client error. A server error would tell the caller to retry a request that
//! can never succeed.
#![no_main]

use fyrr_core::config::{Config, Severity, parse};
use libfuzzer_sys::fuzz_target;
use std::sync::LazyLock;

/// A namespace of the write API with an attribute of every type and a vector
/// and a multi-vector attribute; no embedding provider, so rows bring vectors.
const CONFIG: &str = r#"
[namespace]
name = "fuzz"

[namespace.write_api]

[namespace.attributes]
note = "string"
rank = "int"
ratio = "float"
flag = "bool"
seen = "datetime"
count = "uint"
ref = "uuid"
blob = "bytes"
tags = { array = "string" }
scores = { array = "float" }

[namespace.vectors.image]
dimensions = 8

[namespace.vectors.pages]
dimensions = 8
multi = true

[storage]
uri = "file:///fyrr-fuzz"

[embedding]
dimensions = 8

[identity]
hashing_key = { env = "FYRR_FUZZ_HASHING_KEY" }
"#;

static NAMESPACE: LazyLock<Config> = LazyLock::new(|| {
    let loaded = parse(CONFIG).expect("the fuzz configuration parses");
    let errors: Vec<_> = loaded
        .validate()
        .into_iter()
        .filter(|issue| issue.severity == Severity::Error)
        .collect();
    assert!(errors.is_empty(), "{errors:?}");
    loaded.config
});

fuzz_target!(
    init: {
        // Readers are stored as HMACs under the key; without it the writer
        // answers 503, as a misconfigured server should.
        // SAFETY: set once, before any thread of the target reads the environment.
        unsafe { std::env::set_var("FYRR_FUZZ_HASHING_KEY", "fuzz-hashing-key") };
    },
    |data: &[u8]| {
        if let Err((status, code)) = fyrr_writer::fuzzing::check_body(data, &NAMESPACE) {
            assert!(
                (400..500).contains(&status),
                "a body was refused with {status} {code}"
            );
        }
    }
);
