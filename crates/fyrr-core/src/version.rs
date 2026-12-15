//! Explicit `major.minor` schema versions and fail-closed contract parsing.
//!
//! Upgrade rules, shared by every versioned contract:
//! - An additive change (a new optional field, a new tagged variant that old
//!   readers never receive) bumps the minor version. Readers accept any minor
//!   of their major and ignore fields they do not know, so contract structs never
//!   use `deny_unknown_fields`. Fields added in a minor version need a default.
//!   A writer does not write over a newer minor: it would drop those fields.
//!   The settings a namespace shares with its configuration file (`analyzer`,
//!   `retrieval`) do deny them there; a minor adds a setting
//!   beside them, never inside.
//! - Any other change bumps the major version. Readers reject an unknown major
//!   before looking at the rest of the document, and data is republished
//!   instead of migrated.
//!
//! Parse errors never echo document content: they carry the contract name, a
//! position and an error category only, because contract documents hold
//! tokens, identities and source text.

use std::fmt;
use std::str::FromStr;

use schemars::JsonSchema;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

/// A contract's `major.minor` schema version, written as a string such as
/// `"1.0"`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SchemaVersion {
    pub major: u16,
    pub minor: u16,
}

impl SchemaVersion {
    pub const fn new(major: u16, minor: u16) -> Self {
        Self { major, minor }
    }
}

impl fmt::Display for SchemaVersion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}", self.major, self.minor)
    }
}

/// The text is not `<major>.<minor>` with canonical decimal numbers.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("schema version must be <major>.<minor>, e.g. \"1.0\"")]
pub struct MalformedVersion;

impl FromStr for SchemaVersion {
    type Err = MalformedVersion;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let (major, minor) = text.split_once('.').ok_or(MalformedVersion)?;
        Ok(Self::new(
            canonical_number(major)?,
            canonical_number(minor)?,
        ))
    }
}

fn canonical_number(text: &str) -> Result<u16, MalformedVersion> {
    crate::limits::canonical_number(text).ok_or(MalformedVersion)
}

impl Serialize for SchemaVersion {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for SchemaVersion {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        crate::deserialize_text(deserializer, str::parse)
    }
}

impl JsonSchema for SchemaVersion {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "SchemaVersion".into()
    }

    fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "description": "Contract schema version `<major>.<minor>`. Readers accept any minor of their major and reject other majors.",
            "type": "string",
            "pattern": "^(0|[1-9][0-9]*)\\.(0|[1-9][0-9]*)$"
        })
    }
}

/// The top-level members of a contract document, each as it is written.
pub(crate) type Members<'a> = std::collections::BTreeMap<String, &'a serde_json::value::RawValue>;

/// A check on the members of a contract document; the message must not
/// contain document values.
pub(crate) type DocumentCheck = fn(&Members<'_>) -> Result<(), String>;

/// A versioned contract document with a top-level `schema_version` field.
pub trait Contract: Serialize + DeserializeOwned {
    /// Stable contract name, used in errors and golden-fixture paths.
    const NAME: &'static str;
    /// The version this build writes. Its major is the only major it reads.
    const VERSION: SchemaVersion;

    /// Error-path check on the top-level members of a document that failed the
    /// single-pass read, preserving refusal diagnostics and check order when
    /// `Deserialize` enforces completeness on the fast path.
    const CHECK_DOCUMENT: Option<DocumentCheck> = None;

    /// Whether `Deserialize` enforces [`Self::CHECK_DOCUMENT`] while
    /// [`on_fast_path`] is true. Contracts that set `CHECK_DOCUMENT` stay on
    /// the members-first path unless they opt in explicitly here.
    const CHECK_DOCUMENT_IN_DESERIALIZE: bool = false;

    /// The `schema_version` of the document read.
    fn schema_version(&self) -> SchemaVersion;

    /// Semantic checks beyond the JSON shape. Messages must not contain
    /// document values (identities, tokens, text).
    fn validate(&self) -> Result<(), String> {
        Ok(())
    }
}

thread_local! {
    static ON_FAST_PATH: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Whether the current thread is inside [`parse_contract`]'s single-pass fast
/// path. Contract field deserializers use this to enforce completeness only on
/// the fast path, leaving the error fallback path and direct
/// `serde_json::from_*` calls unchanged.
pub(crate) fn on_fast_path() -> bool {
    ON_FAST_PATH.get()
}

struct FastPathGuard(bool);

impl FastPathGuard {
    fn enter() -> Self {
        Self(ON_FAST_PATH.replace(true))
    }
}

impl Drop for FastPathGuard {
    fn drop(&mut self) {
        ON_FAST_PATH.set(self.0);
    }
}

/// Why a contract document was refused. No variant carries document content.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ContractError {
    #[error("{contract}: document is not a JSON object")]
    NotAnObject { contract: &'static str },
    #[error("{contract}: schema_version is missing")]
    MissingVersion { contract: &'static str },
    #[error("{contract}: schema_version is malformed")]
    MalformedVersion { contract: &'static str },
    #[error(
        "{contract}: unsupported schema major version {found} (this build reads {supported}.x); refusing the document"
    )]
    UnsupportedMajor {
        contract: &'static str,
        found: SchemaVersion,
        supported: u16,
    },
    #[error("{contract}: invalid document at line {line}, column {column} ({category})")]
    Malformed {
        contract: &'static str,
        line: usize,
        column: usize,
        category: &'static str,
    },
    #[error("{contract}: {message}")]
    Invalid {
        contract: &'static str,
        message: String,
    },
}

/// Checks that `found` is readable by a build that writes `current`.
pub(crate) fn check_compatible(
    contract: &'static str,
    current: SchemaVersion,
    found: SchemaVersion,
) -> Result<(), ContractError> {
    if found.major == current.major {
        Ok(())
    } else {
        Err(ContractError::UnsupportedMajor {
            contract,
            found,
            supported: current.major,
        })
    }
}

/// Parses a contract document, refusing an unknown major version (fail
/// closed), then validates it.
///
/// An object that reads as `T` at once is judged by the version it holds, with
/// nothing more read: one pass over the bytes after a check that all of them
/// are UTF-8, which the typed read does not make of a member it skips. Any
/// other document is read as before, its members first, with no tree of the
/// body, for the version and [`Contract::CHECK_DOCUMENT`]; then as `T` from
/// its bytes, so a data error has its line and column. Both ways read every
/// document to the same value or the same refusal; an array, which `T` would
/// read by position, never takes the first.
pub fn parse_contract<T: Contract>(bytes: &[u8]) -> Result<T, ContractError> {
    if (T::CHECK_DOCUMENT.is_none() || T::CHECK_DOCUMENT_IN_DESERIALIZE)
        && bytes.iter().find(|byte| !byte.is_ascii_whitespace()) == Some(&b'{')
        && let Ok(text) = std::str::from_utf8(bytes)
        && let Ok(document) = {
            let _guard = FastPathGuard::enter();
            serde_json::from_str::<T>(text)
        }
    {
        check_compatible(T::NAME, T::VERSION, document.schema_version())?;
        return validated(document);
    }
    let members: Members<'_> = match serde_json::from_slice(bytes) {
        Ok(members) => members,
        // JSON of another kind is no object; anything that is no JSON is
        // malformed, where a read of all of it finds that.
        Err(error) if error.classify() == serde_json::error::Category::Data => {
            return Err(
                match serde_json::from_slice::<serde::de::IgnoredAny>(bytes) {
                    Ok(_) => ContractError::NotAnObject { contract: T::NAME },
                    Err(error) => malformed::<T>(&error),
                },
            );
        }
        Err(error) => return Err(malformed::<T>(&error)),
    };
    let version = match members.get("schema_version") {
        None => return Err(ContractError::MissingVersion { contract: T::NAME }),
        Some(raw) => serde_json::from_str::<String>(raw.get())
            .ok()
            .and_then(|text| text.parse::<SchemaVersion>().ok())
            .ok_or(ContractError::MalformedVersion { contract: T::NAME })?,
    };
    check_compatible(T::NAME, T::VERSION, version)?;
    if let Some(check) = T::CHECK_DOCUMENT {
        check(&members).map_err(|message| ContractError::Invalid {
            contract: T::NAME,
            message,
        })?;
    }
    let document: T = serde_json::from_slice(bytes).map_err(|error| malformed::<T>(&error))?;
    validated(document)
}

fn validated<T: Contract>(document: T) -> Result<T, ContractError> {
    document
        .validate()
        .map_err(|message| ContractError::Invalid {
            contract: T::NAME,
            message,
        })?;
    Ok(document)
}

/// Serializes a contract document as pretty JSON with a trailing newline, the
/// canonical form of the golden fixtures.
pub fn write_contract<T: Contract>(document: &T) -> Vec<u8> {
    let mut bytes = serde_json::to_vec_pretty(document)
        .unwrap_or_else(|error| unreachable!("contract types serialize to JSON: {error}"));
    bytes.push(b'\n');
    bytes
}

fn malformed<T: Contract>(error: &serde_json::Error) -> ContractError {
    use serde_json::error::Category;
    ContractError::Malformed {
        contract: T::NAME,
        line: error.line(),
        column: error.column(),
        category: match error.classify() {
            Category::Io => "io",
            Category::Syntax => "syntax",
            Category::Data => "unexpected field type or value",
            Category::Eof => "truncated",
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The documented grammar, written apart from the parser: two decimal
    /// numbers of ASCII digits joined by one dot, each `0` or without a leading
    /// zero, each at most `u16::MAX`.
    fn documented(text: &str) -> Option<SchemaVersion> {
        let number = |part: &str| -> Option<u16> {
            let canonical = !part.is_empty()
                && part.bytes().all(|b| b.is_ascii_digit())
                && (part == "0" || !part.starts_with('0'));
            if !canonical {
                return None;
            }
            part.bytes().try_fold(0u16, |value, b| {
                value.checked_mul(10)?.checked_add(u16::from(b - b'0'))
            })
        };
        let parts: Vec<&str> = text.split('.').collect();
        match parts[..] {
            [major, minor] => Some(SchemaVersion::new(number(major)?, number(minor)?)),
            _ => None,
        }
    }

    /// Generated text near the grammar parses exactly as the grammar says, and
    /// every version writes the one text that parses back to it.
    #[test]
    fn versions_parse_exactly_by_the_documented_grammar_and_round_trip() {
        let mut rng = fyrr_test_support::testgen::Rng::new(53);
        let alphabet = ['0', '1', '6', '9', '5', '.', '.', '+', '-', ' '];
        for case in 0..50_000 {
            let text = if rng.chance(0.3) {
                // Around the bound of each number.
                let number = |rng: &mut fyrr_test_support::testgen::Rng| {
                    *rng.pick(&[0, 1, 9, 10, 65_535, 65_536, 99_999, 4_294_967_296_u64])
                };
                format!("{}.{}", number(&mut rng), number(&mut rng))
            } else {
                let chars = rng.size(7);
                rng.text_from(&alphabet, chars)
            };
            let parsed = text.parse::<SchemaVersion>().ok();
            assert_eq!(parsed, documented(&text), "case {case}: {text:?}");
            if let Some(version) = parsed {
                assert_eq!(version.to_string(), text, "case {case}: not canonical");
            }
            let version = SchemaVersion::new(rng.next_u64() as u16, rng.next_u64() as u16);
            assert_eq!(version.to_string().parse(), Ok(version), "case {case}");
        }
        assert_eq!(
            serde_json::from_str::<SchemaVersion>(r#""1\u002e2""#).unwrap(),
            SchemaVersion::new(1, 2)
        );
    }

    /// Planted in document values; no refusal may repeat any part of it.
    const MARKER: &str = "QXZJWKVY";

    fn echoes_marker(message: &str) -> bool {
        MARKER.as_bytes().windows(4).any(|part| {
            message.contains(std::str::from_utf8(part).unwrap_or_else(|_| unreachable!()))
        })
    }

    /// Mutations of every golden document of `T`: a key or a string value
    /// replaced by one that carries the marker (with whitespace, controls,
    /// multibyte text, or past every bound), and then some bytes deleted,
    /// replaced, inserted or cut off. A document is refused or read, never
    /// panics; a refusal repeats no part of the marker; a document read writes
    /// a document that reads back as the same. Returns the documents tried.
    fn fuzz<T: Contract + PartialEq + fmt::Debug>(
        rng: &mut fyrr_test_support::testgen::Rng,
    ) -> usize {
        let root = std::path::PathBuf::from(
            std::env::var_os("CARGO_MANIFEST_DIR").unwrap_or_else(|| unreachable!("set by Cargo")),
        );
        let directory = root.join("../../fixtures/contracts").join(T::NAME);
        let mut tried = 0;
        for entry in std::fs::read_dir(&directory).unwrap_or_else(|e| panic!("{directory:?}: {e}"))
        {
            let path = entry.unwrap_or_else(|e| panic!("{e}")).path();
            let golden: serde_json::Value =
                serde_json::from_slice(&std::fs::read(&path).unwrap_or_else(|e| panic!("{e}")))
                    .unwrap_or_else(|e| panic!("{path:?}: {e}"));
            for case in 0..400 {
                let planted = rng.carrying(MARKER, 8_000);
                let mut document = golden.clone();
                rng.plant(&mut document, &planted);
                let mut bytes = serde_json::to_vec(&document).unwrap_or_else(|e| panic!("{e}"));
                rng.damage(&mut bytes);
                let shown = String::from_utf8_lossy(&bytes);
                match parse_contract::<T>(&bytes) {
                    Err(error) => assert!(
                        !echoes_marker(&error.to_string()),
                        "{path:?} case {case}: {error} for {shown}"
                    ),
                    Ok(read) => {
                        let written = write_contract(&read);
                        assert_eq!(
                            parse_contract::<T>(&written).as_ref(),
                            Ok(&read),
                            "{path:?} case {case}: {shown}"
                        );
                    }
                }
                tried += 1;
            }
        }
        assert!(tried > 0, "no golden documents of {}", T::NAME);
        tried
    }

    #[test]
    fn mutated_contract_documents_are_refused_without_their_values_or_read_back() {
        let mut rng = fyrr_test_support::testgen::Rng::new(171);
        let tried = [
            fuzz::<crate::connector::ConnectorBatch>(&mut rng),
            fuzz::<crate::connector::CursorState>(&mut rng),
            fuzz::<crate::envelope::PreparedEnvelope>(&mut rng),
            fuzz::<crate::envelope::RejectionMarker>(&mut rng),
            fuzz::<crate::publication::ContentManifest>(&mut rng),
            fuzz::<crate::publication::ServingHead>(&mut rng),
            fuzz::<crate::publication::PolicyArtifact>(&mut rng),
            fuzz::<crate::publication::HistoryCut>(&mut rng),
            fuzz::<crate::identity::IdentityArtifact>(&mut rng),
            fuzz::<crate::identity::ApiKeysArtifact>(&mut rng),
            fuzz::<crate::directory::DirectorySnapshot>(&mut rng),
            fuzz::<crate::secret::EncryptedSecret>(&mut rng),
            fuzz::<crate::provider::ProviderInfo>(&mut rng),
        ];
        // Every contract with golden documents is fuzzed (`compat` holds old
        // versions of these).
        let root = std::path::PathBuf::from(
            std::env::var_os("CARGO_MANIFEST_DIR").unwrap_or_else(|| unreachable!("set by Cargo")),
        );
        let contracts = std::fs::read_dir(root.join("../../fixtures/contracts"))
            .unwrap_or_else(|e| panic!("{e}"))
            .filter(|entry| entry.as_ref().is_ok_and(|e| e.file_name() != "compat"))
            .count();
        assert_eq!(tried.len(), contracts);
    }

    /// `parse_contract` as it read every document before it had a path of one
    /// read: the members first, for the version and `CHECK_DOCUMENT`, then the
    /// typed read. The outcome every document must keep.
    fn reference_parse<T: Contract>(bytes: &[u8]) -> Result<T, ContractError> {
        let members: Members<'_> = match serde_json::from_slice(bytes) {
            Ok(members) => members,
            Err(error) if error.classify() == serde_json::error::Category::Data => {
                return Err(
                    match serde_json::from_slice::<serde::de::IgnoredAny>(bytes) {
                        Ok(_) => ContractError::NotAnObject { contract: T::NAME },
                        Err(error) => malformed::<T>(&error),
                    },
                );
            }
            Err(error) => return Err(malformed::<T>(&error)),
        };
        let version = match members.get("schema_version") {
            None => return Err(ContractError::MissingVersion { contract: T::NAME }),
            Some(raw) => serde_json::from_str::<String>(raw.get())
                .ok()
                .and_then(|text| text.parse::<SchemaVersion>().ok())
                .ok_or(ContractError::MalformedVersion { contract: T::NAME })?,
        };
        check_compatible(T::NAME, T::VERSION, version)?;
        if let Some(check) = T::CHECK_DOCUMENT {
            check(&members).map_err(|message| ContractError::Invalid {
                contract: T::NAME,
                message,
            })?;
        }
        let document: T = serde_json::from_slice(bytes).map_err(|error| malformed::<T>(&error))?;
        validated(document)
    }

    /// Variants of every golden document of `T`, each read by `parse_contract`
    /// with the outcome and the error of `reference_parse`; the named ones
    /// with a refusal of their own also with that refusal. Returns the
    /// documents tried.
    fn same_outcome<T: Contract>(rng: &mut fyrr_test_support::testgen::Rng) -> usize {
        use serde_json::{Value, json};
        let outcome = |bytes: &[u8]| parse_contract::<T>(bytes).map(|read| write_contract(&read));
        let before = |bytes: &[u8]| reference_parse::<T>(bytes).map(|read| write_contract(&read));
        let root = std::path::PathBuf::from(
            std::env::var_os("CARGO_MANIFEST_DIR").unwrap_or_else(|| unreachable!("set by Cargo")),
        );
        let directory = root.join("../../fixtures/contracts").join(T::NAME);
        let newer = format!("{}.0", T::VERSION.major + 1);
        let unsupported = ContractError::UnsupportedMajor {
            contract: T::NAME,
            found: newer.parse().unwrap_or_else(|_| unreachable!()),
            supported: T::VERSION.major,
        };
        let mut tried = 0;
        for entry in std::fs::read_dir(&directory).unwrap_or_else(|e| panic!("{directory:?}: {e}"))
        {
            let path = entry.unwrap_or_else(|e| panic!("{e}")).path();
            let golden: Value =
                serde_json::from_slice(&std::fs::read(&path).unwrap_or_else(|e| panic!("{e}")))
                    .unwrap_or_else(|e| panic!("{path:?}: {e}"));
            let with = |change: &dyn Fn(&mut serde_json::Map<String, Value>)| {
                let mut document = golden.clone();
                change(document.as_object_mut().unwrap_or_else(|| unreachable!()));
                serde_json::to_vec(&document).unwrap_or_else(|e| panic!("{e}"))
            };
            let valid = serde_json::to_vec(&golden).unwrap_or_else(|e| panic!("{e}"));
            let other = golden
                .as_object()
                .and_then(|members| members.keys().find(|key| *key != "schema_version"))
                .cloned()
                .unwrap_or_else(|| unreachable!("a document has members"));
            let positional = Value::Array(
                golden
                    .as_object()
                    .unwrap_or_else(|| unreachable!())
                    .values()
                    .cloned()
                    .collect(),
            );
            let duplicated = {
                let text = String::from_utf8(valid.clone()).unwrap_or_else(|e| panic!("{e}"));
                format!("{{\"schema_version\":\"{newer}\",{}", &text[1..]).into_bytes()
            };
            let named = [
                ("valid", valid.clone(), Some(Ok(()))),
                (
                    "missing version",
                    with(&|m| drop(m.remove("schema_version"))),
                    Some(Err(ContractError::MissingVersion { contract: T::NAME })),
                ),
                (
                    "malformed version",
                    with(&|m| drop(m.insert("schema_version".into(), json!("3")))),
                    Some(Err(ContractError::MalformedVersion { contract: T::NAME })),
                ),
                (
                    "a number for the version",
                    with(&|m| drop(m.insert("schema_version".into(), json!(3.0)))),
                    Some(Err(ContractError::MalformedVersion { contract: T::NAME })),
                ),
                (
                    "unsupported major that reads as the type",
                    with(&|m| drop(m.insert("schema_version".into(), json!(newer)))),
                    Some(Err(unsupported.clone())),
                ),
                (
                    "unsupported major of another shape",
                    serde_json::to_vec(&json!({"schema_version": newer, "other": [1]}))
                        .unwrap_or_else(|e| panic!("{e}")),
                    Some(Err(unsupported.clone())),
                ),
                ("malformed body", valid[..valid.len() - 1].to_vec(), None),
                (
                    "a member of the wrong type",
                    with(&|m| drop(m.insert(other.clone(), json!({"wrong": true})))),
                    None,
                ),
                (
                    "the members in an array",
                    serde_json::to_vec(&positional).unwrap_or_else(|e| panic!("{e}")),
                    Some(Err(ContractError::NotAnObject { contract: T::NAME })),
                ),
                ("the version twice", duplicated, None),
            ];
            for (case, bytes, expected) in named {
                let read = outcome(&bytes);
                assert_eq!(read, before(&bytes), "{path:?}: {case}");
                if let Some(expected) = expected {
                    assert_eq!(read.map(drop), expected, "{path:?}: {case}");
                }
                tried += 1;
            }
            if T::CHECK_DOCUMENT.is_some() {
                // Defaulted settings and nested members are refused when
                // absent; missing settings, check precedence and unsupported
                // major versions keep the reference parser's outcome.
                let duplicated_retrieval = {
                    let text = String::from_utf8(valid.clone()).unwrap_or_else(|e| panic!("{e}"));
                    text.replacen(
                        "\"retrieval\":{",
                        "\"retrieval\":{\"dense_weight\":0.5},\"retrieval\":{",
                        1,
                    )
                    .into_bytes()
                };
                let duplicated_retrieval_incomplete_last = {
                    let text = String::from_utf8(valid.clone()).unwrap_or_else(|e| panic!("{e}"));
                    let marker = "\"retrieval\":{";
                    let at = text
                        .find(marker)
                        .unwrap_or_else(|| unreachable!("fixture has retrieval"));
                    let rest = &text[at + marker.len()..];
                    let end = rest
                        .find('}')
                        .unwrap_or_else(|| unreachable!("retrieval closes"));
                    let split = at + marker.len() + end + 1;
                    format!(
                        "{},\"retrieval\":{{\"dense_weight\":0.5}}{}",
                        &text[..split],
                        &text[split..]
                    )
                    .into_bytes()
                };
                let duplicated_settings = {
                    let text = String::from_utf8(valid.clone()).unwrap_or_else(|e| panic!("{e}"));
                    text.replacen("\"settings\":", "\"settings\":{},\"settings\":", 1)
                        .into_bytes()
                };
                let duplicated_settings_missing_default = {
                    let mut first = golden["settings"].clone();
                    first
                        .as_object_mut()
                        .unwrap_or_else(|| unreachable!("settings is an object"))
                        .remove("fts_positions");
                    let first_json =
                        serde_json::to_string(&first).unwrap_or_else(|e| panic!("{e}"));
                    let text = String::from_utf8(valid.clone()).unwrap_or_else(|e| panic!("{e}"));
                    text.replacen(
                        "\"settings\":",
                        &format!("\"settings\":{first_json},\"settings\":"),
                        1,
                    )
                    .into_bytes()
                };
                let unreadable_unknown_number = {
                    let text = String::from_utf8(valid.clone()).unwrap_or_else(|e| panic!("{e}"));
                    text.replacen(
                        "\"dimensions\":1024",
                        "\"dimensions\":1024,\"future\":1e999",
                        1,
                    )
                    .into_bytes()
                };
                let unreadable_unknown_depth = {
                    let deep = format!("{}1{}", "[".repeat(129), "]".repeat(129));
                    let text = String::from_utf8(valid.clone()).unwrap_or_else(|e| panic!("{e}"));
                    text.replacen(
                        "\"dimensions\":1024",
                        &format!("\"dimensions\":1024,\"future\":{deep}"),
                        1,
                    )
                    .into_bytes()
                };
                let unreadable_unknown_surrogate = {
                    let text = String::from_utf8(valid.clone()).unwrap_or_else(|e| panic!("{e}"));
                    text.replacen(
                        "\"dimensions\":1024",
                        "\"dimensions\":1024,\"future\":\"\\ud800\"",
                        1,
                    )
                    .into_bytes()
                };
                let unreadable_unknown_raw_marker = {
                    let text = String::from_utf8(valid.clone()).unwrap_or_else(|e| panic!("{e}"));
                    text.replacen(
                        "\"dimensions\":1024",
                        "\"dimensions\":1024,\"future\":{\"$serde_json::private::RawValue\":5}",
                        1,
                    )
                    .into_bytes()
                };
                let settings_cases = [
                    (
                        "missing settings",
                        with(&|m| drop(m.remove("settings"))),
                        Some(Err(ContractError::Invalid {
                            contract: T::NAME,
                            message: "settings are missing".into(),
                        })),
                    ),
                    (
                        "wrong field type before incomplete settings",
                        with(&|m| {
                            let target = if m.contains_key("generation") {
                                "generation"
                            } else {
                                "sequence"
                            };
                            m.insert(target.into(), json!("not-a-u64"));
                            if let Some(s) = m.get_mut("settings").and_then(Value::as_object_mut) {
                                s.remove("retrieval");
                            }
                        }),
                        Some(Err(ContractError::Invalid {
                            contract: T::NAME,
                            message: "settings.retrieval is missing".into(),
                        })),
                    ),
                    (
                        "no settings.retrieval",
                        with(&|m| {
                            if let Some(s) = m.get_mut("settings").and_then(Value::as_object_mut) {
                                s.remove("retrieval");
                            }
                        }),
                        Some(Err(ContractError::Invalid {
                            contract: T::NAME,
                            message: "settings.retrieval is missing".into(),
                        })),
                    ),
                    (
                        "no settings.retrieval.dense_weight",
                        with(&|m| {
                            if let Some(g) = m
                                .get_mut("settings")
                                .and_then(|s| s.get_mut("retrieval"))
                                .and_then(Value::as_object_mut)
                            {
                                g.remove("dense_weight");
                            }
                        }),
                        Some(Err(ContractError::Invalid {
                            contract: T::NAME,
                            message: "settings.retrieval.dense_weight is missing".into(),
                        })),
                    ),
                    (
                        "no settings.analyzer.max_token_length",
                        with(&|m| {
                            if let Some(g) = m
                                .get_mut("settings")
                                .and_then(|s| s.get_mut("analyzer"))
                                .and_then(Value::as_object_mut)
                            {
                                g.remove("max_token_length");
                            }
                        }),
                        Some(Err(ContractError::Invalid {
                            contract: T::NAME,
                            message: "settings.analyzer.max_token_length is missing".into(),
                        })),
                    ),
                    (
                        "unsupported major with incomplete settings",
                        with(&|m| {
                            m.insert("schema_version".into(), json!(newer));
                            if let Some(s) = m.get_mut("settings").and_then(Value::as_object_mut) {
                                s.remove("retrieval");
                            }
                        }),
                        Some(Err(unsupported.clone())),
                    ),
                    (
                        "unknown out-of-range number in settings.embedding",
                        unreadable_unknown_number,
                        Some(Err(ContractError::Invalid {
                            contract: T::NAME,
                            message: "settings cannot be read: number out of range".into(),
                        })),
                    ),
                    (
                        "unknown deep nesting in settings.embedding",
                        unreadable_unknown_depth,
                        Some(Err(ContractError::Invalid {
                            contract: T::NAME,
                            message: "settings cannot be read: recursion limit exceeded".into(),
                        })),
                    ),
                    (
                        "unknown lone surrogate in settings.embedding",
                        unreadable_unknown_surrogate,
                        Some(Err(ContractError::Invalid {
                            contract: T::NAME,
                            message: "settings cannot be read: syntax".into(),
                        })),
                    ),
                    (
                        "unknown RawValue marker in settings.embedding",
                        unreadable_unknown_raw_marker,
                        None,
                    ),
                    (
                        "duplicated retrieval (complete last)",
                        duplicated_retrieval,
                        None,
                    ),
                    (
                        "duplicated retrieval (incomplete last)",
                        duplicated_retrieval_incomplete_last,
                        None,
                    ),
                    ("duplicated settings", duplicated_settings, None),
                    (
                        "duplicated settings (missing default in first copy)",
                        duplicated_settings_missing_default,
                        None,
                    ),
                ];
                for (case, bytes, expected) in settings_cases {
                    let read = outcome(&bytes);
                    assert_eq!(read, before(&bytes), "{path:?}: {case}");
                    if let Some(expected) = expected {
                        assert_eq!(read.map(drop), expected, "{path:?}: {case}");
                    } else {
                        assert!(read.is_err(), "{path:?}: {case}");
                    }
                    tried += 1;
                }
            }
            // A byte that is no UTF-8 where it is skipped, where it is read and
            // in a name: each document is refused, as it was.
            let marker = "utf8-marker";
            let poisoned = |bytes: Vec<u8>| {
                let at = bytes
                    .windows(marker.len())
                    .position(|window| window == marker.as_bytes())
                    .unwrap_or_else(|| unreachable!("the marker is written"));
                [&bytes[..at], &b"a\xffb"[..], &bytes[at + marker.len()..]].concat()
            };
            let known = golden
                .as_object()
                .and_then(|members| {
                    members
                        .iter()
                        .find(|(key, value)| *key != "schema_version" && value.is_string())
                })
                .map_or("schema_version".to_owned(), |(key, _)| key.clone());
            let invalid = [
                (
                    "a byte that is no UTF-8 in an unknown member's value",
                    poisoned(with(&|m| drop(m.insert("unknown".into(), json!(marker))))),
                ),
                (
                    "a byte that is no UTF-8 in a known string",
                    poisoned(with(&|m| drop(m.insert(known.clone(), json!(marker))))),
                ),
                (
                    "a byte that is no UTF-8 in a name",
                    poisoned(with(&|m| drop(m.insert(marker.into(), json!(1))))),
                ),
            ];
            for (case, bytes) in invalid {
                let read = outcome(&bytes);
                assert_eq!(read, before(&bytes), "{path:?}: {case}");
                assert!(read.is_err(), "{path:?}: {case}");
                tried += 1;
            }
            let unknown = with(&|m| drop(m.insert("unknown".into(), json!("ünknown text"))));
            for case in 0..200 {
                let mut bytes = if rng.chance(0.5) {
                    valid.clone()
                } else {
                    unknown.clone()
                };
                for _ in 0..rng.between(1, 3) {
                    let at = rng.index(bytes.len());
                    match rng.below(5) {
                        0 => drop(bytes.remove(at)),
                        1 => bytes[at] = rng.next_u64().to_le_bytes()[0],
                        2 => bytes.insert(at, *rng.pick(b"\"{}[],:0e-.\\ \x00\xff")),
                        3 => bytes[at] = 0x80 | rng.next_u64().to_le_bytes()[0],
                        _ => bytes.truncate(at),
                    }
                    if bytes.is_empty() {
                        break;
                    }
                }
                assert_eq!(
                    outcome(&bytes),
                    before(&bytes),
                    "{path:?} mutation {case}: {}",
                    String::from_utf8_lossy(&bytes)
                );
                tried += 1;
            }
        }
        tried
    }

    /// Every contract reads every document as it did when the members were
    /// always read first: the same document, or the same refusal.
    #[test]
    fn every_contract_reads_each_document_as_with_the_members_read_first() {
        let mut rng = fyrr_test_support::testgen::Rng::new(1083);
        let tried = [
            same_outcome::<crate::connector::ConnectorBatch>(&mut rng),
            same_outcome::<crate::connector::CursorState>(&mut rng),
            same_outcome::<crate::envelope::PreparedEnvelope>(&mut rng),
            same_outcome::<crate::envelope::RejectionMarker>(&mut rng),
            same_outcome::<crate::publication::ContentManifest>(&mut rng),
            same_outcome::<crate::publication::ServingHead>(&mut rng),
            same_outcome::<crate::publication::PolicyArtifact>(&mut rng),
            same_outcome::<crate::publication::HistoryCut>(&mut rng),
            same_outcome::<crate::identity::IdentityArtifact>(&mut rng),
            same_outcome::<crate::identity::IndexedIdentity>(&mut rng),
            same_outcome::<crate::identity::ApiKeysArtifact>(&mut rng),
            same_outcome::<crate::directory::DirectorySnapshot>(&mut rng),
            same_outcome::<crate::secret::EncryptedSecret>(&mut rng),
            same_outcome::<crate::provider::ProviderInfo>(&mut rng),
        ];
        assert!(tried.iter().all(|tried| *tried > 0));
        // Every contract with golden documents, and `IndexedIdentity`, which
        // reads those of `IdentityArtifact`.
        let root = std::path::PathBuf::from(
            std::env::var_os("CARGO_MANIFEST_DIR").unwrap_or_else(|| unreachable!("set by Cargo")),
        );
        let contracts = std::fs::read_dir(root.join("../../fixtures/contracts"))
            .unwrap_or_else(|e| panic!("{e}"))
            .filter(|entry| entry.as_ref().is_ok_and(|e| e.file_name() != "compat"))
            .count();
        assert_eq!(tried.len(), contracts + 1);
        // A contract whose `CHECK_DOCUMENT` is not enforced during
        // `Deserialize` must bypass the fast path and still run its check.
        #[derive(Serialize, Deserialize)]
        struct MembersOnlyContract {
            schema_version: SchemaVersion,
            #[serde(default)]
            required_in_wire: bool,
        }
        impl Contract for MembersOnlyContract {
            const NAME: &'static str = "members-only-test";
            const VERSION: SchemaVersion = SchemaVersion::new(1, 0);
            const CHECK_DOCUMENT: Option<DocumentCheck> = Some(|members| {
                if members.contains_key("required_in_wire") {
                    Ok(())
                } else {
                    Err("required_in_wire is missing".into())
                }
            });
            fn schema_version(&self) -> SchemaVersion {
                self.schema_version
            }
        }
        let omitted = br#"{"schema_version":"1.0"}"#;
        assert_eq!(
            parse_contract::<MembersOnlyContract>(omitted).map(drop),
            Err(ContractError::Invalid {
                contract: MembersOnlyContract::NAME,
                message: "required_in_wire is missing".into(),
            })
        );
    }
}
