//! The patterns and bounds the configuration schema states and
//! [`super::LoadedConfig::validate`] enforces, from the same constants.

use crate::units::ByteSize;

/// Namespace IDs: lowercase letters, digits and `-`, at most 63 bytes.
pub(crate) const NAMESPACE_PATTERN: &str = r"^[a-z0-9][a-z0-9-]{0,62}$";
/// Storage is S3 (`s3://bucket[/prefix]`) or a local directory
/// (`file:///absolute/path`). An S3 prefix is one that `object_store::Path`
/// and Lance's URL parser read as the same key: no `.`, `..` or empty segment
/// and no character that either of them encodes, decodes or drops.
pub(crate) const STORAGE_URI_PATTERN: &str = concat!(
    r"^(s3://[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]",
    r"(/(\.{0,2}[ !$&'()+,0-9:;=@A-Z_a-z-]|\.{3})[ !$&'()+,.0-9:;=@A-Z_a-z-]*)*/*",
    r"|file:///[^?#]+)$",
);
/// A KMS key by ID, ARN or alias (`alias/name`): the characters those use, at
/// most 2048 bytes, so the value is a valid request header.
pub(crate) const KMS_KEY_ID_PATTERN: &str = r"^[A-Za-z0-9:/_.+=@-]{1,2048}$";
/// Source IDs: lowercase letters, digits, `_` and `-`, at most 63 bytes.
pub const SOURCE_ID_PATTERN: &str = r"^[a-z0-9][a-z0-9_-]{0,62}$";
/// Source IDs the pattern admits but a source may not have: the first part of
/// every reader and container token that no source scopes (`usr:…`, `grp:…`,
/// `container:…`). A source with one of these IDs would scope its tokens to
/// that same first part.
pub(crate) const RESERVED_SOURCE_IDS: [&str; 3] = ["container", "grp", "usr"];
/// The longest source ID [`SOURCE_ID_PATTERN`] allows; none of its characters
/// is escaped in JSON.
pub(crate) const SOURCE_ID_MAX_BYTES: usize = 63;
/// The longest bearer token any route takes: 16 KiB.
pub const MAX_BEARER_BYTES: usize = 16 * 1024;
/// Connector provider names.
pub const PROVIDER_PATTERN: &str = r"^[a-z0-9][a-z0-9-]{0,62}$";
/// Bit widths Lance accepts for an IVF_RQ index.
pub(crate) const DENSE_RQ_BITS_MAX: u64 = 9;
/// Smallest and largest target rows per IVF_RQ partition. The floor keeps
/// Lance's partition-join threshold (a quarter of the target) above a few
/// rows; the ceiling is Lance's own default target for IVF_RQ.
pub(crate) const DENSE_PARTITION_ROWS_MIN: u64 = 32;
pub(crate) const DENSE_PARTITION_ROWS_MAX: u64 = 4096;
pub const DIMENSIONS_MAX: u64 = 8192;
/// Lance builds an IVF_RQ index only over vectors whose dimension is a multiple
/// of this (`vector dimension must be divisible by 8 for IVF_RQ`).
pub const DIMENSIONS_MULTIPLE: u64 = 8;
pub const BATCH_SIZE_MAX: u64 = 2048;
/// The HTTP reader tracks the request counts of at most 32,768 users and
/// groups at once; one subject must fit well within that.
pub(crate) const MAX_TOKENS_PER_USER_MAX: u64 = 8192;
/// Reranked documents and documents per source: one MCP search page.
pub(super) const RESULT_SLOTS_MAX: u64 = crate::limits::mcp::MAX_SEARCH_LIMIT as u64;
pub(super) const MAX_DOCUMENTS_MAX: u64 = 320;
pub(super) const RERANK_TEXT_CHARS_MIN: u64 = 200;
pub(super) const RERANK_TEXT_CHARS_MAX: u64 = 32768;
pub(crate) const MODEL_MAX_BYTES: u64 = 512;
pub(crate) const PREFIX_MAX_BYTES: u64 = 4096;
pub(crate) const INPUT_TYPE_MAX_BYTES: u64 = 128;
pub(super) const URL_MAX_BYTES: u64 = 2048;
pub(super) const CONCURRENCY_MAX: u64 = 16;
pub(super) const FILTER_COUNT_MAX_ROWS: u64 = 10_000_000;
pub(super) const NPROBES_MAX: u64 = 65536;
/// Maximum number of indexed vectors rescored per dense candidate, including ties.
pub const MAX_RESCORE_FACTOR: usize = 16;
/// The initial pool needs a row beyond the output window to detect ties.
pub(super) const RESCORE_MIN: u64 = crate::limits::mcp::MAX_SEARCH_LIMIT as u64 + 1;
pub(super) const RESCORE_MAX: u64 =
    crate::limits::mcp::MAX_SEARCH_LIMIT as u64 * MAX_RESCORE_FACTOR as u64;
pub(super) const INSTRUCTIONS_MAX_CHARS: u64 = 4096;
pub(super) const RESPONSE_BYTES_MIN: u64 = 4096;
pub(super) const RESPONSE_BYTES_MAX: u64 = 16 * 1024 * 1024;

/// Whether an embedding role's `prefix` and `input_type` are within their
/// bounds. Configuration and the persisted settings state the same ones.
pub(crate) fn embedding_role_fits(prefix: Option<&str>, input_type: Option<&str>) -> bool {
    prefix.is_none_or(|prefix| prefix.len() as u64 <= PREFIX_MAX_BYTES)
        && input_type.is_none_or(|kind| {
            !kind.is_empty()
                && kind.len() as u64 <= INPUT_TYPE_MAX_BYTES
                && !kind.chars().any(char::is_control)
        })
}

/// Whether `text` is 1–63 ASCII bytes: a lowercase letter or digit, then
/// lowercase letters, digits, `-` and the `extra` byte if any.
fn is_lowercase_id(text: &str, extra: Option<u8>) -> bool {
    let bytes = text.as_bytes();
    (1..=SOURCE_ID_MAX_BYTES).contains(&bytes.len())
        && (bytes[0].is_ascii_lowercase() || bytes[0].is_ascii_digit())
        && bytes[1..]
            .iter()
            .all(|&b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || Some(b) == extra)
}

/// Whether `text` is a namespace name ([`NAMESPACE_PATTERN`]).
pub fn is_namespace_name(text: &str) -> bool {
    is_lowercase_id(text, None)
}

/// Whether `text` is a connector provider name ([`PROVIDER_PATTERN`]).
pub fn is_provider_name(text: &str) -> bool {
    is_lowercase_id(text, None)
}

/// Whether `text` is a source ID ([`SOURCE_ID_PATTERN`]).
pub(super) fn is_source_id(text: &str) -> bool {
    is_lowercase_id(text, Some(b'_'))
}

/// Whether `text` is a KMS key ID ([`KMS_KEY_ID_PATTERN`]).
pub(super) fn is_kms_key_id(text: &str) -> bool {
    (1..=2048).contains(&text.len())
        && text
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b":/_.+=@-".contains(&b))
}

/// Whether `uri` is the `s3://` branch of [`STORAGE_URI_PATTERN`]: a bucket
/// name, then no or slash-separated segments of the allowed characters, none
/// empty, `.` or `..`, and trailing slashes.
pub(super) fn is_s3_uri(uri: &str) -> bool {
    let Some(rest) = uri.strip_prefix("s3://") else {
        return false;
    };
    let (bucket, path) = rest.split_at(rest.find('/').unwrap_or(rest.len()));
    let bucket = bucket.as_bytes();
    let ends = [bucket.first(), bucket.last()];
    (3..=63).contains(&bucket.len())
        && ends
            .iter()
            .all(|b| b.is_some_and(|b| b.is_ascii_lowercase() || b.is_ascii_digit()))
        && bucket
            .iter()
            .all(|&b| b.is_ascii_lowercase() || b.is_ascii_digit() || b".-".contains(&b))
        && path
            .trim_end_matches('/')
            .split('/')
            .skip(1)
            .all(|segment| {
                !matches!(segment, "" | "." | "..")
                    && segment
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b" !$&'()+,.:;=@_-".contains(&b))
            })
}

/// Page size for reader memory reservations.
pub const READER_MEMORY_PAGE: ByteSize = ByteSize::kib(4);
/// The minimum part of `reader.memory_max_bytes` generation preparation leaves unused
/// for requests and allocator overhead.
pub const READER_MEMORY_HEADROOM: ByteSize = ByteSize::mib(128);
/// Providers whose sources expose no permissions to read, so their
/// connections always use fixed readers.
pub(crate) const FIXED_ONLY_PROVIDERS: [&str; 2] = ["local-files", "notion"];
