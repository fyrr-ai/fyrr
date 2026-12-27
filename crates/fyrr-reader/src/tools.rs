//! Authorized tool operations on the existing pinned reader.
use crate::error::*;
use crate::retrieval::Candidate;
use crate::search::{PreparedReader, column, ids, strings};
use crate::telemetry::micros;
use arrow_array::{Array, RecordBatch, UInt64Array};
use futures::TryStreamExt;
use fyrr_core::connector::DocumentMetadata;
use fyrr_core::http_api::QueryRequest;
use fyrr_core::limits::mcp::{
    FETCH_MAX_CONTENT_BYTES, FETCH_MAX_DOCUMENTS, FETCH_MAX_RECORDS, LIST_FILTERS_MAX_VALUES,
};
use fyrr_core::mcp::*;
use fyrr_storage::{hash_principal, sql};
use lance::dataset::scanner::{ColumnOrdering, RowAddrMask, RowAddrTreeMap};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::time::Instant;

/// Authenticated logical pagination, with a fixed expiry across pages.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct FetchCursor {
    namespace: String,
    subject: String,
    content_version: u64,
    expires: i64,
    selector: FetchSelector,
    position: CursorPosition,
}
/// What a cursor fetches: one document by URI or by source and root, or an
/// ordered list of documents from `index` on.
#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
enum FetchSelector {
    Uri(String),
    SourceRoot {
        source: String,
        root: String,
    },
    Documents {
        #[serde(with = "cursor_documents")]
        documents: Vec<FetchDocument>,
        index: usize,
    },
}
/// The record a page ended at, and the character its text was served to when
/// it did not fit; empty before the first page.
#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CursorPosition {
    after: (String, String, String),
    offset: usize,
}
// Length-prefixed UTF-8 avoids JSON escaping growth in the bounded cursor.
mod cursor_documents {
    use super::*;
    use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
    use serde::{Deserializer, Serializer};
    pub(super) fn serialize<S: Serializer>(
        documents: &[FetchDocument],
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&encode(documents))
    }
    fn encode(documents: &[FetchDocument]) -> String {
        let Ok(count) = u8::try_from(documents.len()) else {
            unreachable!("validated cursor document count fits u8");
        };
        let mut bytes = vec![count];
        for document in documents {
            for text in [&document.source_id, &document.root_id] {
                push_text(&mut bytes, text);
            }
            bytes.push(u8::from(document.window.is_some()));
            if let Some(window) = &document.window {
                for text in [&window.record_id, &window.revision] {
                    push_text(&mut bytes, text);
                }
                bytes.extend_from_slice(&window.start.to_le_bytes());
                bytes.push(u8::from(window.end.is_some()));
                bytes.extend_from_slice(&window.end.or(window.context).unwrap_or(0).to_le_bytes());
            }
        }
        URL_SAFE_NO_PAD.encode(bytes)
    }

    fn push_text(bytes: &mut Vec<u8>, text: &str) {
        let Ok(length) = u16::try_from(text.len()) else {
            unreachable!("validated cursor identifier length fits u16");
        };
        bytes.extend_from_slice(&length.to_le_bytes());
        bytes.extend_from_slice(text.as_bytes());
    }
    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Vec<FetchDocument>, D::Error> {
        decode(&String::deserialize(deserializer)?)
            .ok_or_else(|| serde::de::Error::custom("stale_cursor"))
    }
    fn decode(encoded: &str) -> Option<Vec<FetchDocument>> {
        let bytes = URL_SAFE_NO_PAD.decode(encoded).ok()?;
        let mut input = bytes.as_slice();
        let count = take(&mut input, 1)?[0];
        if !(1..=5).contains(&count) {
            return None;
        }
        let mut documents = Vec::new();
        for _ in 0..count {
            let source_id = text(&mut input, 512)?;
            let root_id = text(&mut input, 512)?;
            let window = match take(&mut input, 1)?[0] {
                0 => None,
                1 => {
                    let record_id = text(&mut input, 512)?;
                    let revision = text(&mut input, 256)?;
                    let start = number(&mut input)?;
                    let end = take(&mut input, 1)?[0];
                    let bound = number(&mut input)?;
                    Some(FetchWindow {
                        record_id,
                        revision,
                        start,
                        end: match end {
                            0 => None,
                            1 => Some(bound),
                            _ => return None,
                        },
                        context: (end == 0).then_some(bound),
                    })
                }
                _ => return None,
            };
            documents.push(FetchDocument {
                source_id,
                root_id,
                window,
            });
        }
        input.is_empty().then_some(documents)
    }
    fn take<'a>(input: &mut &'a [u8], count: usize) -> Option<&'a [u8]> {
        let (value, rest) = input.split_at_checked(count)?;
        *input = rest;
        Some(value)
    }
    fn text(input: &mut &[u8], max: usize) -> Option<String> {
        let length = u16::from_le_bytes(take(input, 2)?.try_into().ok()?) as usize;
        if length == 0 || length > max {
            return None;
        }
        String::from_utf8(take(input, length)?.to_vec()).ok()
    }
    fn number(input: &mut &[u8]) -> Option<u32> {
        Some(u32::from_le_bytes(take(input, 4)?.try_into().ok()?))
    }
}

#[derive(Clone, Copy)]
struct FetchPageLimits {
    records: usize,
    bytes: usize,
    list: bool,
}
fn ordering(name: &str, ascending: bool) -> ColumnOrdering {
    ColumnOrdering {
        column_name: name.into(),
        ascending,
        // Nulls sort first ascending and last descending.
        nulls_first: ascending,
    }
}
fn clip(text: &str, max: usize) -> &str {
    &text[..text.floor_char_boundary(text.len().min(max))]
}
mod aggregate;
mod fetch;
mod filters;
#[cfg(test)]
pub(crate) use filters::ContainsScan;
pub(crate) use filters::ContainsScans;
mod page;

/// The stored record digest already binds the source, root, record and text.
/// Include the document revision so an edit elsewhere invalidates the place.
pub(crate) fn match_revision(metadata: &str) -> Result<String> {
    #[derive(Deserialize)]
    struct State {
        revision: Option<String>,
    }
    #[derive(Deserialize)]
    struct Record {
        _fyrr: Option<State>,
        _fyrr_record_revision: String,
    }
    let record: Record = serde_json::from_str(metadata).map_err(|_| PublicationRowsInvalid)?;
    let document = record._fyrr.and_then(|state| state.revision);
    let digest = fyrr_core::limits::digest_json(
        &(document, record._fyrr_record_revision),
        fyrr_core::limits::Json::Compact,
    );
    Ok(digest[7..].to_owned())
}

#[cfg(test)]
mod cursor_tests;
