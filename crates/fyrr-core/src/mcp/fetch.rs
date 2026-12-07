//! The `fetch` arguments and their validation.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use super::{bounded_text, valid_deadline};
use crate::limits::mcp::*;

/// `fetch` arguments: exactly one lookup mode: URI, source/root, document list or cursor.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct FetchInput {
    /// Ordered documents with individual record windows; alternative to other lookups.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(length(min = 1, max = 5))]
    pub documents: Option<Vec<FetchDocument>>,
    /// Exact canonical source URI, matched byte for byte after trimming whitespace.
    #[schemars(length(min = 1, max = 4096))]
    pub uri: Option<String>,
    #[schemars(length(min = 1, max = 512))]
    pub source_id: Option<String>,
    #[schemars(length(min = 1, max = 512))]
    pub root_id: Option<String>,
    /// next_cursor of the previous page.
    #[schemars(length(min = 1, max = 16384))]
    pub cursor: Option<String>,
    /// A span of one record returned by search; needs source_id and root_id.
    pub window: Option<FetchWindow>,
    /// Deadline in milliseconds; default 10000.
    #[schemars(range(min = 1, max = 300_000))]
    pub deadline_ms: Option<u32>,
}

/// One ordered fetch lookup and its optional record window.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct FetchDocument {
    #[schemars(length(min = 1, max = 512))]
    pub source_id: String,
    #[schemars(length(min = 1, max = 512))]
    pub root_id: String,
    pub window: Option<FetchWindow>,
}

/// A codepoint span of a record: start..end, or start with context on both sides.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct FetchWindow {
    #[schemars(length(min = 1, max = 512))]
    pub record_id: String,
    /// The hit's revision token; a changed record returns document_changed.
    #[schemars(length(min = 1, max = 256))]
    pub revision: String,
    pub start: u32,
    pub end: Option<u32>,
    #[schemars(range(max = 65_536))]
    pub context: Option<u32>,
}

impl FetchInput {
    pub fn validate(&self) -> Result<(), &'static str> {
        let pair = self.source_id.is_some() && self.root_id.is_some();
        let valid = usize::from(self.uri.is_some())
            + usize::from(pair)
            + usize::from(self.cursor.is_some())
            + usize::from(self.documents.is_some())
            == 1
            && self.documents.as_ref().is_none_or(|documents| {
                self.window.is_none()
                    && (1..=FETCH_MAX_DOCUMENTS as usize).contains(&documents.len())
                    && documents.iter().all(|d| {
                        bounded_text(&d.source_id, 512)
                            && bounded_text(&d.root_id, 512)
                            && d.window.as_ref().is_none_or(FetchWindow::valid)
                    })
                    && documents
                        .iter()
                        .map(|d| (&d.source_id, &d.root_id))
                        .collect::<std::collections::BTreeSet<_>>()
                        .len()
                        == documents.len()
            })
            && self.source_id.is_some() == self.root_id.is_some()
            && valid_deadline(self.deadline_ms)
            && self
                .uri
                .as_ref()
                .is_none_or(|v| bounded_text(v.trim(), 4096) && v.len() <= 4096)
            && [&self.source_id, &self.root_id]
                .into_iter()
                .all(|v| v.as_ref().is_none_or(|s| bounded_text(s, 512)))
            && self
                .cursor
                .as_ref()
                .is_none_or(|v| bounded_text(v, MAX_CURSOR_BYTES))
            && self.window.as_ref().is_none_or(|w| pair && w.valid());
        if valid {
            Ok(())
        } else {
            Err("invalid_argument")
        }
    }
}

impl FetchWindow {
    pub(crate) fn valid(&self) -> bool {
        bounded_text(&self.record_id, 512)
            && bounded_text(&self.revision, 256)
            && self
                .context
                .is_none_or(|c| c <= MAX_WINDOW_CONTEXT_CODEPOINTS)
            && (self.end.is_some() != self.context.is_some())
            && self.end.is_none_or(|end| end >= self.start)
    }
}
