//! The `fetch` arguments and their validation.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use super::{Member, Refused, bounded_text, check, check_deadline};
use crate::limits::mcp::*;

/// `fetch` arguments: exactly one lookup mode: URI, source/root, document list or cursor.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct FetchInput {
    /// Ordered documents with individual record windows; alternative to other lookups.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(length(min = 1, max = FETCH_MAX_DOCUMENTS))]
    pub documents: Option<Vec<FetchDocument>>,
    /// Exact canonical source URI, matched byte for byte after trimming whitespace.
    #[schemars(length(min = 1, max = MAX_URI_BYTES))]
    pub uri: Option<String>,
    #[schemars(length(min = 1, max = MAX_ID_BYTES))]
    pub source_id: Option<String>,
    #[schemars(length(min = 1, max = MAX_ID_BYTES))]
    pub root_id: Option<String>,
    /// next_cursor of the previous page.
    #[schemars(length(min = 1, max = MAX_CURSOR_BYTES))]
    pub cursor: Option<String>,
    /// A span of one record returned by search; needs source_id and root_id.
    pub window: Option<FetchWindow>,
    /// Deadline in milliseconds; default 10000.
    #[schemars(range(min = 1, max = MAX_DEADLINE_MS))]
    pub deadline_ms: Option<u32>,
}

/// One ordered fetch lookup and its optional record window.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct FetchDocument {
    #[schemars(length(min = 1, max = MAX_ID_BYTES))]
    pub source_id: String,
    #[schemars(length(min = 1, max = MAX_ID_BYTES))]
    pub root_id: String,
    pub window: Option<FetchWindow>,
}

/// A codepoint span of a record: start..end, or start with context on both sides.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct FetchWindow {
    #[schemars(length(min = 1, max = MAX_ID_BYTES))]
    pub record_id: String,
    /// The hit's revision token; a changed record returns document_changed.
    #[schemars(length(min = 1, max = MAX_REVISION_BYTES))]
    pub revision: String,
    pub start: u32,
    pub end: Option<u32>,
    #[schemars(range(max = MAX_WINDOW_CONTEXT_CODEPOINTS))]
    pub context: Option<u32>,
}

impl FetchInput {
    pub fn validate(&self) -> Result<(), Refused> {
        let named = Member::named;
        check(self.source_id.is_some() == self.root_id.is_some(), || {
            named(if self.source_id.is_none() {
                "source_id"
            } else {
                "root_id"
            })
        })?;
        let pair = self.source_id.is_some() && self.root_id.is_some();
        let mut given = [
            ("uri", self.uri.is_some()),
            ("source_id", pair),
            ("cursor", self.cursor.is_some()),
            ("documents", self.documents.is_some()),
        ]
        .into_iter()
        .filter_map(|(name, given)| given.then_some(name));
        given.next().ok_or_else(Refused::default)?;
        if let Some(second) = given.next() {
            return Err(named(second).into());
        }
        if let Some(documents) = &self.documents {
            check(self.window.is_none(), || named("window"))?;
            check(
                (1..=FETCH_MAX_DOCUMENTS as usize).contains(&documents.len()),
                || named("documents"),
            )?;
            for (at, document) in documents.iter().enumerate() {
                let here = || named("documents").at(at);
                check(bounded_text(&document.source_id, MAX_ID_BYTES), || {
                    here().then("source_id")
                })?;
                check(bounded_text(&document.root_id, MAX_ID_BYTES), || {
                    here().then("root_id")
                })?;
                if let Some(window) = &document.window {
                    window
                        .check()
                        .map_err(|member| member.within(here().then("window")))?;
                }
                check(
                    !documents[..at].iter().any(|previous| {
                        previous.source_id == document.source_id
                            && previous.root_id == document.root_id
                    }),
                    here,
                )?;
            }
        }
        check_deadline(self.deadline_ms)?;
        if let Some(uri) = &self.uri {
            check(
                bounded_text(uri.trim(), MAX_URI_BYTES) && uri.len() <= MAX_URI_BYTES,
                || named("uri"),
            )?;
        }
        for (name, id) in [("source_id", &self.source_id), ("root_id", &self.root_id)] {
            check(
                id.as_ref().is_none_or(|id| bounded_text(id, MAX_ID_BYTES)),
                || named(name),
            )?;
        }
        check(
            self.cursor
                .as_ref()
                .is_none_or(|cursor| bounded_text(cursor, MAX_CURSOR_BYTES)),
            || named("cursor"),
        )?;
        if let Some(window) = &self.window {
            check(pair, || named("window"))?;
            window
                .check()
                .map_err(|member| member.within(named("window")))?;
        }
        Ok(())
    }
}

impl FetchWindow {
    /// The member of the window that is invalid, if one is.
    pub(crate) fn check(&self) -> Result<(), Member> {
        let named = Member::named;
        let fail = |valid: bool, name: &'static str| if valid { Ok(()) } else { Err(named(name)) };
        fail(bounded_text(&self.record_id, MAX_ID_BYTES), "record_id")?;
        fail(bounded_text(&self.revision, MAX_REVISION_BYTES), "revision")?;
        fail(
            self.context
                .is_none_or(|c| c <= MAX_WINDOW_CONTEXT_CODEPOINTS),
            "context",
        )?;
        fail(
            self.end.is_some() != self.context.is_some(),
            if self.end.is_some() { "context" } else { "end" },
        )?;
        fail(self.end.is_none_or(|end| end >= self.start), "end")
    }
}
