//! MCP results for `reader.mcp_format = "chatgpt"`: the answers of fyrr's
//! `search` and `fetch` in the shape of `fyrr_core::mcp::chatgpt`.

use fyrr_core::limits::{Json, json_len};
use fyrr_core::mcp::FetchOutput;
use fyrr_core::mcp::chatgpt::Document;
use rmcp::model::CallToolResult;
use serde_json::Value;
use std::ops::Range;

use crate::error::{ReaderError, Result};

/// Format the structured answer. An empty fetch is refused like a malformed ID.
/// An oversized fetch loses context before the matching record.
pub(super) fn tool_result(
    tool: &str,
    value: Value,
    id: Option<String>,
    max_bytes: Option<usize>,
) -> Result<CallToolResult> {
    match tool {
        "search" => Ok(CallToolResult::structured(value)),
        "fetch" => {
            let mut output = serde_json::from_value::<FetchOutput>(value)
                .map_err(|_| ReaderError::StorageUnavailable)?;
            // A matched span locates the record within the page. It does
            // not by itself mean that the page omits any document text.
            let mut hit = 0..0;
            if let Some(window) = output.window.take()
                && let Some(page) = output.documents.first()
            {
                let mut start = 0;
                for record in &page.records {
                    if record.record_id == window.record_id {
                        hit = start..start + record.text.len();
                        break;
                    }
                    start += record.text.len();
                }
            }
            let mut document = Document::of(output).ok_or(ReaderError::InvalidArgument)?;
            if let Some(id) = id {
                document.id = id;
            }
            fitted(document, hit, max_bytes)
        }
        _ => Err(ReaderError::StorageUnavailable),
    }
}

/// The result of `document`, its text cut until the result as sent takes at
/// most `max_bytes`: each pass keeps the share of the text that would fit if
/// every byte of it cost what the text costs on average, at least one byte less.
fn fitted(
    mut document: Document,
    mut hit: Range<usize>,
    max_bytes: Option<usize>,
) -> Result<CallToolResult> {
    let sent = |document: &Document| -> Result<(CallToolResult, usize)> {
        let mut result = CallToolResult::structured(
            serde_json::to_value(document).map_err(|_| ReaderError::StorageUnavailable)?,
        );
        result.result_type = None;
        let len = json_len(&result, Json::Compact);
        Ok((result, len))
    };
    let (mut result, mut len) = sent(&document)?;
    let Some(max) = max_bytes.filter(|max| len > *max) else {
        return Ok(result);
    };
    let text = std::mem::take(&mut document.text);
    document.metadata.truncated = true;
    let (_, fixed) = sent(&document)?;
    if fixed > max || text.is_empty() {
        return Err(ReaderError::Busy);
    }
    document.text = text;
    while len > max {
        let keep = document.text.len() * max.saturating_sub(fixed) / len.saturating_sub(fixed);
        let mut keep = keep.min(document.text.len() - 1);
        if !hit.is_empty() && hit.len() < document.text.len() {
            // Always try the complete record before clipping it. Split spare
            // bytes between its neighbors and use both shares at either end.
            keep = keep.max(hit.len());
            let start = hit
                .start
                .saturating_sub((keep - hit.len()) / 2)
                .min(document.text.len() - keep);
            let start = document.text.ceil_char_boundary(start);
            document.text.drain(..start);
            hit = hit.start - start..hit.end - start;
        } else {
            hit = 0..0;
        }
        // The estimate can round down to zero. Measure one complete
        // character in both wire copies before refusing the fetch.
        let first = document.text.ceil_char_boundary(1);
        document.clip(keep.max(first));
        (result, len) = sent(&document)?;
        if len > max && document.text.len() == first {
            return Err(ReaderError::Busy);
        }
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use fyrr_core::mcp::chatgpt::document_id;
    use serde_json::json;

    fn fetched(text: &str) -> Value {
        json!({
            "documents": [{
                "source_id": "notes", "root_id": "a.md", "source_uri": "https://example.test/a",
                "source_type": "local-files", "title": null, "author": null, "team": null,
                "project": null, "status": null, "labels": [], "created_at": null,
                "updated_at": null, "connector_map": null,
                "records": [{"record_id": "r0", "revision": "v", "text": text}]
            }],
            "next_cursor": null, "document_changed": false, "window": null,
            "metadata": {
                "schema_version": "4.1", "publication_id": "p", "committed_at": "2026-12-18T12:00:00Z",
                "degraded": [], "stale_version": false, "omitted_bytes": 0,
                "telemetry": {"cache": "hot", "queue_wait_ms": 0, "unindexed_rows_scanned": 0,
                              "s3_requests": 0, "s3_bytes": 0}
            }
        })
    }

    /// A result over `max_bytes` loses the end of its text at a character
    /// boundary, sizes counted as sent, and says so in `truncated`.
    #[test]
    fn fetch_text_is_cut_at_a_character_to_the_byte_budget() {
        let text = "Přílohy ž 😀 \"quoted\"\n".repeat(400);
        let whole = tool_result("fetch", fetched(&text), None, None).unwrap();
        let document = whole.structured_content.as_ref().unwrap();
        assert_eq!(document["text"], text);
        assert_eq!(document["metadata"]["truncated"], false);
        assert_eq!(document["id"], document_id("notes", "a.md"));
        assert_eq!(document["title"], "a.md");
        for max in [4096, 5000, 6001, 20_000] {
            let mut cut = tool_result("fetch", fetched(&text), None, Some(max)).unwrap();
            cut.result_type = None;
            let len = json_len(&cut, Json::Compact);
            assert!(len <= max && len + 200 > max, "{max}: {len}");
            let document = cut.structured_content.unwrap();
            let kept = document["text"].as_str().unwrap();
            assert!(!kept.is_empty() && text.starts_with(kept), "{max}");
            assert_eq!(document["metadata"]["truncated"], true);
        }
        let mut none = fetched("");
        none["documents"] = json!([]);
        assert_eq!(
            tool_result("fetch", none, None, None),
            Err(ReaderError::InvalidArgument)
        );
    }
}
