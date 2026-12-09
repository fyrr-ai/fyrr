//! The patterns and bounds the configuration schema states and
//! [`super::LoadedConfig::validate`] enforces, from the same constants.

use std::sync::LazyLock;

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
/// The longest source ID [`SOURCE_ID_PATTERN`] allows; none of its characters
/// is escaped in JSON.
pub(crate) const SOURCE_ID_MAX_BYTES: usize = 63;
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
pub(super) const MODEL_MAX_BYTES: u64 = 512;
pub(crate) const PREFIX_MAX_BYTES: u64 = 4096;
pub(crate) const INPUT_TYPE_MAX_BYTES: u64 = 128;
pub(super) const URL_MAX_BYTES: u64 = 2048;
pub(super) const CONCURRENCY_MAX: u64 = 16;
pub(super) const FILTER_COUNT_MAX_ROWS: u64 = 10_000_000;
pub(super) const NPROBES_MAX: u64 = 65536;
pub(super) const INSTRUCTIONS_MAX_CHARS: u64 = 4096;
pub(super) const RESPONSE_BYTES_MIN: u64 = 4096;
pub(super) const RESPONSE_BYTES_MAX: u64 = 16 * 1024 * 1024;

/// `pattern`, which is a constant known to compile.
pub fn compiled(pattern: &str) -> regex::Regex {
    regex::Regex::new(pattern).unwrap_or_else(|error| unreachable!("valid pattern: {error}"))
}

pub(super) static NAMESPACE: LazyLock<regex::Regex> = LazyLock::new(|| compiled(NAMESPACE_PATTERN));

/// Whether `text` is a namespace name.
pub fn is_namespace_name(text: &str) -> bool {
    NAMESPACE.is_match(text)
}
pub(super) static STORAGE_URI: LazyLock<regex::Regex> =
    LazyLock::new(|| compiled(STORAGE_URI_PATTERN));
pub(super) static KMS_KEY_ID: LazyLock<regex::Regex> =
    LazyLock::new(|| compiled(KMS_KEY_ID_PATTERN));
pub(super) static SOURCE_ID: LazyLock<regex::Regex> = LazyLock::new(|| compiled(SOURCE_ID_PATTERN));
pub static PROVIDER: LazyLock<regex::Regex> = LazyLock::new(|| compiled(PROVIDER_PATTERN));

/// The part of `reader.memory_max_bytes` generation preparation leaves unused
/// for requests and allocator overhead.
pub const READER_MEMORY_HEADROOM: ByteSize = ByteSize::mib(128);
/// Providers whose sources expose no permissions to read, so their
/// connections always use fixed readers.
pub(crate) const FIXED_ONLY_PROVIDERS: [&str; 2] = ["local-files", "notion"];
