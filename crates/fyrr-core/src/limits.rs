//! Bounds shared by the contracts and the MCP tool schemas. The public request
//! contract fixes the MCP request limits; the remaining bounds are initial defaults that keep every
//! contract field bounded (they can only grow in a minor version).

use std::io::{self, Write};
use std::time::Duration;

use sha2::{Digest, Sha256};

/// Source, root, record, container and listing identifiers.
pub const MAX_ID_BYTES: usize = 512;
/// Canonical source URIs.
pub(crate) const MAX_URI_BYTES: usize = 4096;
/// Small metadata strings: title, author, team, project, status, labels.
pub const MAX_METADATA_VALUE_BYTES: usize = 1024;
/// At most 32 labels per document.
pub(crate) const MAX_LABELS: usize = 32;
/// The connector-owned map is at most 16 KiB of JSON.
pub(crate) const MAX_CONNECTOR_MAP_BYTES: usize = 16 * 1024;
/// Bounded filterable `key=value` attributes per document.
pub(crate) const MAX_ATTRIBUTES: usize = 64;
pub const MAX_ATTRIBUTE_KEY_BYTES: usize = 128;
pub const MAX_ATTRIBUTE_BYTES: usize = 512;
/// Reader references per document, section, grant or group.
pub const MAX_READERS: usize = 16_384;
/// Opaque connector cursors (e.g. Drive page tokens).
pub(crate) const MAX_CURSOR_BYTES: usize = 16 * 1024;
/// Source revisions and permission revisions.
pub(crate) const MAX_REVISION_BYTES: usize = 256;
/// Reader and member references (`usr:<id>` / `grp:<id>`).
pub const MAX_READER_REF_BYTES: usize = 600;
/// A connector batch, a part of a permission read, and the body of one write request.
pub const MAX_ENVELOPE_BYTES: u64 = 256 * 1024 * 1024;
/// Rows a publication group collects, of at most [`MAX_PENDING_CONTENT_ENVELOPES`]
/// envelopes. What is published whole may be more: a permission read, a members
/// snapshot, the waiting parts of a listing, and all that waits for the first
/// publication.
pub const MAX_GROUP_ROWS: u64 = 1_000_000;
/// A content sync starts only while less content of its source than this waits for a
/// publication; permissions, members and a full read are not held.
pub const MAX_PENDING_CONTENT_ENVELOPES: u64 = 1_000;
pub const MAX_PENDING_CONTENT_BYTES: u64 = 16 * 1024 * 1024 * 1024;
/// A namespace or cursor lease lives this long after its last renewal. Processes
/// agree on it: a deletion waits it out, twice, for leases that others hold.
pub const LEASE_TTL: Duration = Duration::from_secs(60);
/// A version stays this long after it stopped serving: for a request on it and a
/// reader that prepares it.
pub const VERSION_GRACE: Duration = Duration::from_secs(60 * 60);
/// Preparing a new generation in a reader ends by then.
pub const MAX_PREPARATION: Duration = Duration::from_secs(15 * 60);

/// Maximum number of vectors rescored per dense candidate, including tie expansion.
pub const MAX_RESCORE_FACTOR: usize = 16;
/// Older pending envelopes are rejected. Lance keeps the unreferenced fragment
/// files that they name for 7 days.
pub const MAX_ENVELOPE_AGE: Duration = Duration::from_secs(3 * 24 * 60 * 60);
const _: () =
    assert!(VERSION_GRACE.as_millis() > mcp::MAX_DEADLINE_MS as u128 + MAX_PREPARATION.as_millis());

/// Public request contract.
pub mod mcp {
    // Identifiers, URIs and revisions are looked up as connectors write them;
    // field and attribute names as a namespace declares them.
    pub(crate) use super::schema::MAX_NAME_BYTES;
    pub(crate) use super::{
        MAX_ATTRIBUTE_KEY_BYTES, MAX_ID_BYTES, MAX_REVISION_BYTES, MAX_URI_BYTES,
    };
    pub(crate) const MAX_QUERY_BYTES: usize = 4096;
    pub(crate) const DEFAULT_SEARCH_LIMIT: u32 = 50;
    pub const MAX_SEARCH_LIMIT: u32 = 75;
    /// The most documents a listing reaches: `offset + limit`. The reader
    /// reads every matching row before the first batch of an ordered scan, so a
    /// page deeper than this is a scan by the document key instead.
    pub const MAX_LISTING_WINDOW: u32 = 1_000;
    /// The fewest texts of `queries`: one is a `query`.
    pub(crate) const MIN_QUERIES: usize = 2;
    pub(crate) const MAX_QUERIES: usize = 16;
    /// The most query vectors of a search of a multi-vector attribute: Lance
    /// searches the index once for each.
    pub(crate) const MAX_QUERY_VECTORS: usize = 32;
    /// The most `contains` conditions of one query.
    pub(crate) const MAX_CONTAINS: usize = 16;
    /// The most tokens a `phrase` condition may leave between two of its tokens.
    /// shortcut: Lance 15.0.0 loses matches for slop > 0; raise when `lance_pin.rs` finds them all.
    pub(crate) const MAX_PHRASE_SLOP: u32 = 0;
    /// The most attributes the text ranking of one query names.
    pub(crate) const MAX_QUERY_ATTRIBUTES: usize = 8;
    /// The most terms `query_fuzziness` allows edits in, a repeated one each time, over
    /// all attributes a query ranks by: each adds its near words to the query.
    pub const MAX_FUZZY_TERMS: usize = 32;
    /// The most characters of a term `query_fuzziness` allows edits in; a longer one
    /// matches exactly. The automaton of a long term takes tens of milliseconds and
    /// over 40 characters Lance refuses some.
    pub const MAX_FUZZY_TERM_CHARS: usize = 24;
    /// The most edits of a character `query_fuzziness` allows.
    pub(crate) const MAX_FUZZINESS: u32 = 2;
    /// The smallest weight of an attribute of the text ranking: it stays a
    /// positive, normal number as the `f32` boost of a match query.
    pub(crate) const MIN_QUERY_ATTRIBUTE_WEIGHT: f64 = 0.000001;
    /// The largest weight of an attribute of the text ranking. An integer, so
    /// that the schema states it as one.
    pub(crate) const MAX_QUERY_ATTRIBUTE_WEIGHT: u32 = 100;
    /// The most `boosts` of one query.
    pub(crate) const MAX_BOOSTS: usize = 8;
    /// The most attributes `caps` limits in one query.
    pub(crate) const MAX_CAPS: usize = 4;
    /// The largest weight of a boost: the sum of `MAX_BOOSTS` of them added to
    /// a score stays finite. An integer, so that the schema states it as one.
    pub(crate) const MAX_BOOST_WEIGHT: u32 = 1_000_000;
    /// The rank constant of a reciprocal rank fusion that names none.
    pub(crate) const DEFAULT_RANK_CONSTANT: u32 = 60;
    /// The largest weight of a fusion: with a rank constant of 1 the score of a
    /// document in 16 sub-queries stays finite.
    pub const MAX_FUSION_WEIGHT: f64 = 1e6;
    pub(crate) const MULTI_QUERY_LIMIT: u32 = 20;
    pub const EXCERPT_CODEPOINTS: u32 = 1200;
    /// The most match ranges one excerpt reports.
    pub const MAX_HIGHLIGHTS: usize = 100;
    pub(crate) const MAX_EXCLUSIONS: usize = 100;
    pub const MAX_FILTER_VALUES: usize = 64;
    /// Bytes of one value of `sources`, `source_types`, `projects` and `authors`.
    pub(crate) const MAX_FILTER_VALUE_BYTES: usize = 512;
    /// Bytes of one value of an `attributes` filter.
    pub(crate) const MAX_ATTRIBUTE_FILTER_VALUE_BYTES: usize = 384;
    /// Bytes of the regular expression of a `matches` filter.
    pub const MAX_REGEX_BYTES: usize = 512;
    /// Bytes the compiled program of a `matches` filter may take.
    pub const MAX_REGEX_PROGRAM_BYTES: usize = 256 * 1024;
    pub(crate) const MAX_ATTRIBUTE_FILTERS: usize = 16;
    /// Rows an `exact` search may scan: those that pass the filter and the
    /// caller's permissions. Each is read as a stored vector, so the scan costs
    /// the rows times twice the dimensions in bytes. Set from that estimate, not
    /// yet from a measurement.
    pub const MAX_EXACT_ROWS: u64 = 100_000;
    /// Sort keys of a listing's `order_by`.
    pub const MAX_ORDER_KEYS: usize = 4;
    /// Nodes of a `filter` tree: every `and`, `or`, `not` and comparison counts.
    pub const MAX_FILTER_NODES: usize = 64;
    /// Levels of a `filter` tree; each is a parenthesis of the SQL, and Lance's
    /// parser stops at 50.
    pub const MAX_FILTER_DEPTH: usize = 16;
    pub const DEFAULT_DEADLINE_MS: u32 = 10_000;
    pub const MAX_DEADLINE_MS: u32 = 300_000;
    pub const FETCH_MAX_DOCUMENTS: u32 = 5;
    pub const FETCH_MAX_RECORDS: u32 = 32;
    pub const FETCH_MAX_CONTENT_BYTES: u32 = 64 * 1024;
    pub const MAX_CURSOR_BYTES: usize = 16 * 1024;
    pub(crate) const MAX_WINDOW_CONTEXT_CODEPOINTS: u32 = 65_536;
    pub const LIST_FILTERS_MAX_VALUES: usize = 64;
    /// Aggregates one `aggregate` request computes.
    pub(crate) const MAX_AGGREGATIONS: usize = 16;
    /// Fields one `aggregate` request groups by.
    pub(crate) const MAX_GROUP_BY_FIELDS: usize = 4;
    /// Groups one `aggregate` answer holds: more, and the request fails.
    pub const MAX_AGGREGATE_GROUPS: usize = 1_000;
    /// Stages one map of the telemetry of an answer names.
    pub(crate) const MAX_TELEMETRY_STAGES: usize = 16;
    /// Hits each query keeps while the response budget still has tail hits to drop.
    pub const RESPONSE_MIN_HITS_PER_QUERY: usize = 4;
}

/// Bounds of the write API (not of connector documents).
pub mod write {
    /// The most documents one write filter may match, `delete_where` and
    /// `patch_where` each. A filter that matches more fails its request and
    /// changes nothing. The committer rewrites a matched document as a record
    /// of the envelope, so the bound keeps one envelope far below
    /// `writer.commit`'s limits.
    pub const MAX_FILTER_WRITE_DOCUMENTS: usize = 10_000;
    /// Upserts, patches and deletes of one request, together.
    pub const MAX_ROWS: u64 = 50_000;
}

/// Bounds of the recall report (not of connector documents).
pub(crate) mod recall {
    /// The most stored vectors one recall request samples. Each is searched
    /// twice, once by the index and once exactly over every row the caller may
    /// read, and the request deadline bounds the whole run.
    pub(crate) const MAX_SAMPLES: u32 = 100;
}

/// Bounds of the namespace listing (not of connector documents).
pub mod listing {
    /// Namespaces one listing returns: more names than this match, and it fails.
    pub const MAX_NAMESPACES: usize = 10_000;
}

/// Bounds of a namespace's typed attribute schema (not of connector documents).
pub mod schema {
    /// Typed attributes a namespace can declare, each its own column and index.
    pub const MAX_ATTRIBUTES: usize = 128;
    /// Bytes in the name of a typed attribute.
    pub(crate) const MAX_NAME_BYTES: usize = 128;
    /// Bytes in the value of a `string` attribute.
    pub const MAX_VALUE_BYTES: usize = 4096;
    /// Named vector attributes a namespace can declare, each its own column
    /// and vector index. A reader opens an index when it first searches it,
    /// and that costs 2 storage requests (measured by
    /// `a_vector_attribute_costs_a_reader_a_bounded_number_of_storage_requests`).
    /// 16 of them cost 32, within the 37 requests a reader makes to open a
    /// namespace without any and answer its first search; that test holds the
    /// two together.
    pub const MAX_VECTOR_ATTRIBUTES: usize = 16;
}

/// Checks a required identifier: non-empty, no surrounding whitespace, no
/// control characters, at most [`MAX_ID_BYTES`]. The message names the field,
/// never the value.
pub fn check_id(field: &str, value: &str) -> Result<(), String> {
    check_text(field, value, MAX_ID_BYTES)
}

/// An object key or file path relative to a namespace root: the S3 key limit,
/// which leaves room for multi-segment Lance inventory paths. Declared after
/// [`mcp`] because the Python connector SDK mirrors only the connector-batch
/// bounds above it.
pub const MAX_OBJECT_KEY_BYTES: usize = 1024;

/// An object key or file path relative to a root: non-empty, trimmed, without
/// control characters, and composed of non-empty segments, none of them `.` or
/// `..`, so it names nothing outside the root without capping valid
/// multi-segment paths at [`MAX_ID_BYTES`]; at most [`MAX_OBJECT_KEY_BYTES`].
pub(crate) fn check_object_key(field: &str, value: &str) -> Result<(), String> {
    check_text(field, value, MAX_OBJECT_KEY_BYTES)?;
    if value
        .split('/')
        .any(|segment| matches!(segment, "" | "." | ".."))
    {
        return Err(format!("{field} is not a relative path"));
    }
    Ok(())
}

/// Checks bounded single-line text: non-empty, trimmed, no control characters.
pub(crate) fn check_text(field: &str, value: &str, max_bytes: usize) -> Result<(), String> {
    if value.is_empty() {
        return Err(format!("{field} is empty"));
    }
    if value.len() > max_bytes {
        return Err(format!("{field} exceeds {max_bytes} bytes"));
    }
    if value.trim().len() != value.len() {
        return Err(format!("{field} has surrounding whitespace"));
    }
    let has_control = if value.is_ascii() {
        value.as_bytes().iter().any(u8::is_ascii_control)
    } else {
        value.chars().any(char::is_control)
    };
    if has_control {
        return Err(format!("{field} contains control characters"));
    }
    Ok(())
}

/// Checks a list bound.
pub(crate) fn check_count(field: &str, count: usize, max: usize) -> Result<(), String> {
    if count > max {
        return Err(format!("{field} has {count} entries, more than {max}"));
    }
    Ok(())
}

/// A `sha256:<64 lowercase hex>` digest.
pub fn digest(bytes: &[u8]) -> String {
    format_digest(&Sha256::digest(bytes).into())
}

pub(crate) fn format_digest(digest: &[u8; 32]) -> String {
    let mut text = [0; 71];
    text[..7].copy_from_slice(b"sha256:");
    hex::encode_to_slice(digest, &mut text[7..])
        .unwrap_or_else(|_| unreachable!("SHA-256 uses 64 hexadecimal digits"));
    str::from_utf8(&text)
        .unwrap_or_else(|_| unreachable!("the digest representation is ASCII"))
        .to_owned()
}

/// Exact record-text revision, independent of document revisions and siblings:
/// the digest of the compact JSON array `[source, root, record, text]`, written
/// straight into the hash, with no copy of the text.
pub fn record_revision(source: &str, root: &str, record: &str, text: &str) -> String {
    digest_json(&[source, root, record, text], Json::Compact)
}

/// How a value is written as JSON.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Json {
    /// `serde_json::to_vec`.
    Compact,
    /// The bytes of [`crate::write_contract`]: pretty JSON and a newline.
    Contract,
}

/// The [`digest`] of `value` written as `form`, hashed as it is written,
/// with no copy of the JSON.
///
/// Panics if `value` does not serialize, as [`crate::write_contract`] does:
/// for a value whose maps have string keys it always does.
pub fn digest_json<T: serde::Serialize + ?Sized>(value: &T, form: Json) -> String {
    let sink = written(value, form, HashSink(Sha256::new()));
    format_digest(&sink.0.finalize().into())
}

/// The length of `value` written as `form`, counted as it is written, with
/// no copy of the JSON. Panics as [`digest_json`] does.
pub fn json_len<T: serde::Serialize + ?Sized>(value: &T, form: Json) -> usize {
    written(value, form, LenSink(0)).0
}

/// The length of `value` as compact JSON, counted as it is written, with no
/// copy of the JSON; the error of a value that does not serialize.
pub fn try_json_len<T: serde::Serialize + ?Sized>(value: &T) -> serde_json::Result<usize> {
    let mut sink = LenSink(0);
    serde_json::to_writer(&mut sink, value)?;
    Ok(sink.0)
}

struct HashSink(Sha256);

impl Write for HashSink {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.update(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

struct LenSink(usize);

impl Write for LenSink {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0 += bytes.len();
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn written<T: serde::Serialize + ?Sized, W: Write>(value: &T, form: Json, mut sink: W) -> W {
    match form {
        Json::Compact => serde_json::to_writer(&mut sink, value),
        Json::Contract => serde_json::to_writer_pretty(&mut sink, value),
    }
    .unwrap_or_else(|error| unreachable!("the value serializes to JSON: {error}"));
    if form == Json::Contract {
        sink.write_all(b"\n")
            .unwrap_or_else(|_| unreachable!("the sink takes every byte"));
    }
    sink
}

/// Validates the canonical digest representation used by every contract.
pub fn check_digest(field: &str, value: &str) -> Result<(), String> {
    let valid = prefixed_hex(value, "sha256:", 64);
    if valid {
        Ok(())
    } else {
        Err(format!("{field} is not a sha256:<hex> digest"))
    }
}

/// ASCII hexadecimal text, including uppercase where existing inputs accept it.
pub fn ascii_hex(value: &str, digits: usize) -> bool {
    value.len() == digits && value.bytes().all(|byte| byte.is_ascii_hexdigit())
}

pub(crate) fn lowercase_hex(value: &str, digits: usize) -> bool {
    value.len() == digits
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}
pub fn prefixed_hex(value: &str, prefix: &str, digits: usize) -> bool {
    value
        .strip_prefix(prefix)
        .is_some_and(|value| lowercase_hex(value, digits))
}

pub(crate) fn canonical_number<T: std::str::FromStr>(text: &str) -> Option<T> {
    (!text.is_empty()
        && text.bytes().all(|b| b.is_ascii_digit())
        && (text == "0" || !text.starts_with('0')))
    .then(|| text.parse().ok())
    .flatten()
}

#[cfg(test)]
mod tests {
    #[test]
    fn hex_checks_preserve_case_and_length_rules() {
        for (value, digits, ascii, lowercase) in [
            ("0123abcd", 8, true, true),
            ("0123ABCD", 8, true, false),
            ("", 0, true, true),
            ("abcd", 8, false, false),
            ("éA", 3, false, false),
            ("ab-g", 4, false, false),
        ] {
            assert_eq!(super::ascii_hex(value, digits), ascii, "{value}");
            assert_eq!(super::lowercase_hex(value, digits), lowercase, "{value}");
        }
    }

    /// The documented rule, written apart from the check: some text, within
    /// the bound, that neither starts nor ends with Unicode whitespace and holds
    /// no C0 or C1 control character.
    fn documented(value: &str, max_bytes: usize) -> bool {
        let control = |c: char| u32::from(c) < 0x20 || (0x7f..=0x9f).contains(&u32::from(c));
        let edge = |c: Option<char>| c.is_some_and(char::is_whitespace);
        !value.is_empty()
            && value.len() <= max_bytes
            && !edge(value.chars().next())
            && !edge(value.chars().next_back())
            && !value.chars().any(control)
    }

    /// Generated text of every class of character, at and around each bound,
    /// is accepted exactly when the documented rule accepts it; an identifier
    /// is text bounded by `MAX_ID_BYTES`.
    #[test]
    fn text_and_identifiers_are_accepted_exactly_by_the_documented_rule() {
        let mut rng = crate::testgen::Rng::new(186);
        for case in 0..20_000 {
            let max_bytes = *rng.pick(&[1, 4, 64, super::MAX_ID_BYTES]);
            // Mostly letters, so that a long value can be valid and reach the bound.
            let chars = rng.size(max_bytes);
            let value = rng.text_from(
                &[
                    'a', 'é', '中', '😀', ' ', '\u{1}', '\u{7f}', '\u{85}', '\u{9f}', '\u{2003}',
                ],
                chars,
            );
            let accepted = super::check_text("field", &value, max_bytes).is_ok();
            assert_eq!(
                accepted,
                documented(&value, max_bytes),
                "case {case}: {value:?} at {max_bytes} bytes"
            );
            assert_eq!(
                super::check_id("field", &value).is_ok(),
                documented(&value, super::MAX_ID_BYTES),
                "case {case}: {value:?}"
            );
        }
    }
}

#[cfg(test)]
mod revision_tests {
    use super::*;

    /// The revision as it was computed when it was stored: an owned JSON tree.
    fn stored(source: &str, root: &str, record: &str, text: &str) -> String {
        digest(
            serde_json::json!([source, root, record, text])
                .to_string()
                .as_bytes(),
        )
    }

    /// Stored revisions stay valid: each case gives the digest the owned-tree
    /// implementation gave, empty strings, NUL, controls, escapes, line
    /// separators, multibyte and astral text and 256 KiB of them included.
    #[test]
    fn record_revisions_are_byte_identical_to_the_stored_ones() {
        let big: String = "a\"\\\n\u{1}é中😀".repeat(256 * 1024 / 16);
        let cases: [(&str, &str, &str, &str, &str); 7] = [
            (
                "",
                "",
                "",
                "",
                "695e6e3a76cac61b0f75de2833be51173e4a6aec9dff8d19d10612772bd16b32",
            ),
            (
                "src",
                "root",
                "rec#0",
                "plain text",
                "1ae450673680251a78fa238ea7a745316c90329f427c707a75afcef7b5fd453f",
            ),
            (
                "s",
                "r",
                "c",
                "\0nul and \u{1}\u{1f} controls\u{7f}",
                "cd4236c572c369ea3bf4e94d7bb8091840b77573d598c754fa2a82d34c75c6a3",
            ),
            (
                "s",
                "r",
                "c",
                "\"quotes\" \\backslash\\ /slash/ \n\r\t\u{8}\u{c}",
                "6c0e3a70e9784d4cd584d3e6783badb32dac8adc709c9407274a752ad0b25728",
            ),
            (
                "s",
                "r",
                "c",
                "line\u{2028}sep\u{2029}para é ü 中文 😀 \u{10ffff}",
                "fb441a79699bf153892ccf8b20792f637499a2cf4c6402f7125c0daf9e479d1e",
            ),
            (
                "zdroj ž",
                "kořen/ä",
                "zá#1",
                "",
                "9f455f95a9393733d5d624f97dd743fe53a62989cd74cb5dcc703500c8400239",
            ),
            (
                "s",
                "r",
                "c",
                big.as_str(),
                "62f9751be5b69131da5830fc49c85f39635138b42bfc54cf792708ca58d2e0b9",
            ),
        ];
        for (source, root, record, text, expected) in cases {
            assert_eq!(
                record_revision(source, root, record, text),
                format!("sha256:{expected}")
            );
        }
        // A generated corpus of every class of character, at every length up
        // to a few thousand: the same digest as the stored implementation.
        let alphabet = [
            "a",
            "Z",
            "0",
            " ",
            "\0",
            "\u{1}",
            "\u{1f}",
            "\u{7f}",
            "\"",
            "\\",
            "/",
            "\n",
            "\r",
            "\t",
            "\u{8}",
            "\u{c}",
            "é",
            "ß",
            "中",
            "😀",
            "\u{2028}",
            "\u{2029}",
            "\u{feff}",
            "\u{10ffff}",
            "\u{80}",
            "\u{9f}",
        ];
        let mut seed: u64 = 610;
        let mut next = move |bound: usize| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            (seed % bound as u64) as usize
        };
        for _ in 0..4_000 {
            let mut text = || -> String {
                let length = [0, 1, 2, 17, 255, 4_096][next(6)];
                (0..next(length + 1))
                    .map(|_| alphabet[next(alphabet.len())])
                    .collect()
            };
            let (source, root, record, body) = (text(), text(), text(), text());
            assert_eq!(
                record_revision(&source, &root, &record, &body),
                stored(&source, &root, &record, &body),
                "{source:?} {root:?} {record:?} {body:?}"
            );
        }
    }
}
