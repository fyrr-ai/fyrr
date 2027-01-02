//! Compact plain-text MCP responses for `reader.mcp_format = "compact"`.
//!
//! Omits `structuredContent`, empty/null metadata fields, internal hashes, and
//! zero telemetry counters so LLM agents spend fewer tokens per tool call while
//! keeping every field needed to answer, cite paths, paginate, or fetch.

use std::fmt::Write;

use fyrr_core::mcp::{
    AggregateOutput, FetchOutput, FetchedDocument, FilterStatus, FilterValues, IdentifierMatches,
    Lane, ListFiltersOutput, Member, ResponseMetadata, SearchHit, SearchOutput,
};
use rmcp::model::{CallToolResult, ContentBlock};
use serde_json::Value;

use crate::error::{ReaderError, Result};

/// Separator inserted between consecutive hits in compact `search` output.
pub(crate) const HIT_SEPARATOR: &str = "\n---\n";

/// Compact MCP error result (`isError: true`, plain text, no `structuredContent`).
/// Error messages never include document text, identities, or query text.
pub(crate) fn tool_error(code: ReaderError, member: Option<&Member>) -> CallToolResult {
    let err = code.mcp_code();
    let mut text = format!("error {} (retryable={}", err.as_str(), err.retryable());
    if let Some(member) = member {
        let _ = write!(text, ", member={}", member.as_str());
    }
    let _ = write!(text, "): {}", code.tool_message());
    CallToolResult::error(vec![ContentBlock::text(text)])
}

/// Compact MCP tool result for a completed tool call.
pub(crate) fn tool_result(answer: Result<String>) -> CallToolResult {
    match answer {
        Ok(text) => CallToolResult::success(vec![ContentBlock::text(text)]),
        Err(code) => tool_error(code, None),
    }
}

/// Format JSON-valued non-search/non-aggregate tool answers (`fetch`, `list_filters`).
pub(crate) fn format_other(tool: &str, value: Value) -> Result<String> {
    let formatted = match tool {
        "fetch" => serde_json::from_value::<FetchOutput>(value)
            .ok()
            .map(|output| format_fetch(&output)),
        "list_filters" => serde_json::from_value::<ListFiltersOutput>(value)
            .ok()
            .map(|output| format_list_filters(&output)),
        _ => None,
    };
    formatted.ok_or(ReaderError::StorageUnavailable)
}

/// Render one search hit at 1-based rank `rank`.
pub(crate) fn format_search_hit(rank: usize, hit: &SearchHit) -> String {
    let mut out = String::new();
    let _ = write!(out, "[{rank}] {}", hit.root_id);
    if let Some(title) = hit.title.as_deref().filter(|t| !t.is_empty()) {
        let _ = write!(out, " | {title}");
    }
    if let Some(updated) = hit.updated_at {
        let _ = write!(out, " | {}", updated.0.format("%Y-%m-%d"));
    }
    let _ = write!(out, " (source={}", hit.source_id);
    if let Some(author) = hit.author.as_deref().filter(|v| !v.is_empty()) {
        let _ = write!(out, ", author={author}");
    }
    if let Some(team) = hit.team.as_deref().filter(|v| !v.is_empty()) {
        let _ = write!(out, ", team={team}");
    }
    if let Some(project) = hit.project.as_deref().filter(|v| !v.is_empty()) {
        let _ = write!(out, ", project={project}");
    }
    if let Some(status) = hit.status.as_deref().filter(|v| !v.is_empty()) {
        let _ = write!(out, ", status={status}");
    }
    if !hit.labels.is_empty() {
        let _ = write!(out, ", labels={}", hit.labels.join(","));
    }
    if let Some(query_index) = hit.query_index {
        let _ = write!(out, ", q={query_index}");
    }
    if hit
        .excerpt
        .as_ref()
        .is_some_and(|excerpt| excerpt.head_only)
    {
        out.push_str(", start of text, no matching words");
    }
    out.push(')');
    let _ = write!(
        out,
        "\n{}",
        hit.record_uri.as_deref().unwrap_or(&hit.source_uri)
    );

    if let Some(lines) = &hit.lines {
        for line in lines {
            let _ = write!(out, "\n{}", line.text);
        }
        return out;
    }
    let body = hit
        .content
        .as_deref()
        .or_else(|| hit.excerpt.as_ref().map(|excerpt| excerpt.text.as_str()))
        .map(str::trim)
        .filter(|text| !text.is_empty());
    if let Some(body) = body {
        out.push('\n');
        out.push_str(body);
    }
    out
}

/// Trailing status notices appended to compact `search` output (empty, or leading `\n`).
pub(crate) fn format_search_notices(output: &SearchOutput) -> String {
    let mut notices = Vec::new();
    if let Some(truncated) = &output.truncated {
        notices.push(format!(
            "truncated: hits_dropped={}, text_dropped={}",
            truncated.hits_dropped, truncated.text_dropped
        ));
    }
    if let Some(IdentifierMatches {
        complete,
        next_cursor,
        note,
    }) = &output.identifier
    {
        notices.push(format!("complete: {complete}"));
        if let Some(cursor) = next_cursor {
            notices.push(format!("next_cursor: {cursor}"));
        }
        notices.push(note.clone());
    }
    append_metadata_notices(&output.metadata, &mut notices);
    if notices.is_empty() {
        String::new()
    } else {
        format!("\n{}", notices.join("; "))
    }
}

/// Render compact `search` output.
pub(crate) fn format_search(output: &SearchOutput) -> String {
    let mut out = if output.hits.is_empty() {
        "No matching documents.".to_owned()
    } else {
        let mut combined = String::new();
        for (index, hit) in output.hits.iter().enumerate() {
            if index > 0 {
                combined.push_str(HIT_SEPARATOR);
            }
            combined.push_str(&format_search_hit(index + 1, hit));
        }
        combined
    };
    out.push_str(&format_search_notices(output));
    out
}

/// Render compact `fetch` output.
pub(crate) fn format_fetch(output: &FetchOutput) -> String {
    let mut out = if output.documents.is_empty() {
        "No matching documents.".to_owned()
    } else {
        let mut combined = String::new();
        for (index, doc) in output.documents.iter().enumerate() {
            if index > 0 {
                combined.push_str("\n\n===\n\n");
            }
            format_fetched_document(&mut combined, doc);
        }
        combined
    };
    let mut notices = Vec::new();
    if let Some(cursor) = output.next_cursor.as_deref() {
        notices.push(format!("next_cursor: {cursor}"));
    }
    if output.document_changed {
        notices.push("document_changed: true".to_owned());
    }
    if let Some(window) = &output.window {
        notices.push(format!(
            "window: {} {}..{}",
            window.record_id, window.start, window.end
        ));
    }
    if output.metadata.omitted_bytes > 0 {
        notices.push(format!("omitted_bytes: {}", output.metadata.omitted_bytes));
    }
    append_metadata_notices(&output.metadata, &mut notices);
    if !notices.is_empty() {
        out.push('\n');
        out.push_str(&notices.join("\n"));
    }
    out
}

fn format_fetched_document(out: &mut String, doc: &FetchedDocument) {
    let _ = write!(out, "# {}", doc.root_id);
    if let Some(title) = doc.title.as_deref().filter(|t| !t.is_empty()) {
        let _ = write!(out, " | {title}");
    }
    let _ = write!(out, " (source={}", doc.source_id);
    if let Some(updated) = doc.updated_at {
        let _ = write!(out, ", updated={}", updated.0.format("%Y-%m-%d"));
    }
    if let Some(author) = doc.author.as_deref().filter(|v| !v.is_empty()) {
        let _ = write!(out, ", author={author}");
    }
    if let Some(team) = doc.team.as_deref().filter(|v| !v.is_empty()) {
        let _ = write!(out, ", team={team}");
    }
    if let Some(project) = doc.project.as_deref().filter(|v| !v.is_empty()) {
        let _ = write!(out, ", project={project}");
    }
    if let Some(status) = doc.status.as_deref().filter(|v| !v.is_empty()) {
        let _ = write!(out, ", status={status}");
    }
    if !doc.labels.is_empty() {
        let _ = write!(out, ", labels={}", doc.labels.join(","));
    }
    out.push(')');
    if doc.document_changed == Some(true) {
        out.push_str("\n[document_changed]");
    }
    if let Some(window) = &doc.window {
        let _ = write!(
            out,
            "\nwindow: {} {}..{}",
            window.record_id, window.start, window.end
        );
    }
    for record in &doc.records {
        let uri = record.record_uri.as_deref().unwrap_or(&doc.source_uri);
        let _ = write!(out, "\n\n{uri}\n{}", record.text);
    }
}

/// Render compact `list_filters` output.
pub(crate) fn format_list_filters(output: &ListFiltersOutput) -> String {
    let mut lines = vec![
        format_filter_line("projects", &output.projects),
        format_filter_line("source_types", &output.source_types),
        format_filter_line("authors", &output.authors),
    ];
    for (key, values) in &output.attributes {
        lines.push(format_filter_line(&format!("attributes.{key}"), values));
    }
    if output.attributes_truncated {
        lines.push("more attribute keys omitted".into());
    }
    if let Some(sources) = &output.sources {
        lines.push(format!("committed_at: {}", output.metadata.committed_at));
        lines.push("last_read_at:".into());
        for (id, at) in &sources.last_read_at {
            let time = at.map_or_else(|| "unknown".into(), |at| at.to_string());
            lines.push(format!("  {id}: {time}"));
        }
        lines.push(sources.note.clone());
    }
    append_metadata_notices(&output.metadata, &mut lines);
    lines.join("\n")
}

fn format_filter_line(name: &str, values: &FilterValues) -> String {
    match values.status {
        FilterStatus::TooMany => format!("{name}: too_many"),
        FilterStatus::Values if values.values.is_empty() => format!("{name}: none"),
        FilterStatus::Values => {
            let items: Vec<String> = values
                .values
                .iter()
                .map(|entry| format!("{} ({})", entry.value, entry.count))
                .collect();
            format!("{name}: {}", items.join(", "))
        }
    }
}

/// Render compact `aggregate` output directly into one buffer, JSON-encoding
/// each scalar so keys containing commas or `"null"` stay unambiguous.
pub(crate) fn format_aggregate(output: &AggregateOutput) -> String {
    let mut out = String::new();
    if output.groups.is_empty() {
        out.push_str("No matching documents.");
    } else {
        for (index, group) in output.groups.iter().enumerate() {
            if index > 0 {
                out.push('\n');
            }
            if group.key.is_empty() {
                out.push_str("total");
            } else {
                for (i, scalar) in group.key.iter().enumerate() {
                    if i > 0 {
                        out.push_str(", ");
                    }
                    let _ = write!(out, "{scalar}");
                }
            }
            out.push_str(": ");
            for (i, scalar) in group.values.iter().enumerate() {
                if i > 0 {
                    out.push_str(", ");
                }
                let _ = write!(out, "{scalar}");
            }
        }
    }
    if !output.metadata.degraded.is_empty() {
        out.push_str("\ndegraded: ");
        for (i, lane) in output.metadata.degraded.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            out.push_str(match lane {
                Lane::Dense => "dense",
                Lane::Lexical => "lexical",
                Lane::Rerank => "rerank",
            });
        }
    }
    if output.metadata.stale_version {
        out.push_str("\nstale_version: true");
    }
    out
}

fn append_metadata_notices(metadata: &ResponseMetadata, notices: &mut Vec<String>) {
    if !metadata.degraded.is_empty() {
        let lanes: Vec<&str> = metadata
            .degraded
            .iter()
            .map(|lane| match lane {
                Lane::Dense => "dense",
                Lane::Lexical => "lexical",
                Lane::Rerank => "rerank",
            })
            .collect();
        notices.push(format!("degraded: {}", lanes.join(",")));
    }
    if metadata.stale_version {
        notices.push("stale_version: true".to_owned());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;
    use fyrr_core::mcp::{
        AggregateGroup, Excerpt, FetchedRecord, FilterValue, MCP_CONTRACT_VERSION, McpTime,
        ServedWindow, Telemetry, Truncation,
    };

    fn metadata() -> ResponseMetadata {
        ResponseMetadata {
            schema_version: MCP_CONTRACT_VERSION,
            publication_id: "pub-1".into(),
            committed_at: McpTime(
                chrono::Utc
                    .with_ymd_and_hms(2026, 12, 18, 12, 0, 0)
                    .unwrap(),
            ),
            degraded: Vec::new(),
            stale_version: false,
            omitted_bytes: 0,
            telemetry: Telemetry::default(),
        }
    }

    fn hit(root: &str, title: Option<&str>, excerpt: Option<&str>) -> SearchHit {
        SearchHit {
            query_index: None,
            source_id: "notes".into(),
            root_id: root.into(),
            record_id: "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef:0"
                .into(),
            revision: "sha256:fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210"
                .into(),
            record_uri: None,
            source_uri: format!("file:///notes/{root}"),
            source_type: "local-files".into(),
            title: title.map(str::to_owned),
            author: None,
            team: None,
            project: None,
            status: None,
            labels: Vec::new(),
            created_at: None,
            updated_at: Some(McpTime(
                chrono::Utc.with_ymd_and_hms(2026, 12, 18, 9, 0, 0).unwrap(),
            )),
            score: 0.88619735,
            excerpt: excerpt.map(|text| Excerpt {
                text: text.into(),
                start: 0,
                end: u32::try_from(text.chars().count()).unwrap(),
                head_only: false,
                highlights: None,
            }),
            lines: None,
            content: None,
            attributes: None,
            snippet: None,
            lexical_score: None,
            distance: None,
        }
    }

    #[test]
    fn compact_search_omits_nulls_hashes_and_structured_content() {
        let mut second = hit(
            "čtení/průkaz.md",
            Some("Průvodce zálohou"),
            Some("Obnova dat."),
        );
        second.query_index = Some(1);
        second.author = Some("Eva".into());
        second.labels = vec!["ops".into(), "backup".into()];
        let output = SearchOutput {
            hits: vec![
                hit(
                    "docs/storage-costs.md",
                    Some("Storage request costs"),
                    Some("An object store bills every request."),
                ),
                second,
            ],
            truncated: Some(Truncation {
                hits_dropped: 2,
                text_dropped: 1,
            }),
            identifier: None,
            metadata: ResponseMetadata {
                degraded: vec![Lane::Dense],
                stale_version: true,
                ..metadata()
            },
        };
        let result = tool_result(Ok(format_search(&output)));
        assert_eq!(result.is_error, Some(false));
        assert!(result.structured_content.is_none());
        let text = result.content[0].as_text().unwrap().text.as_str();
        assert!(text.contains("[1] docs/storage-costs.md | Storage request costs | 2026-12-18 (source=notes)\nfile:///notes/docs/storage-costs.md\nAn object store bills every request."));
        assert!(text.contains("[2] čtení/průkaz.md | Průvodce zálohou | 2026-12-18 (source=notes, author=Eva, labels=ops,backup, q=1)\nfile:///notes/čtení/průkaz.md\nObnova dat."));
        assert!(text.contains(
            "truncated: hits_dropped=2, text_dropped=1; degraded: dense; stale_version: true"
        ));
        assert!(!text.contains("sha256:"));
        assert!(!text.contains("null"));
        assert!(!text.contains("stage_s3"));
    }

    #[test]
    fn compact_empty_search_fetch_filters_aggregate_and_errors() {
        let mut empty = SearchOutput {
            hits: Vec::new(),
            truncated: None,
            identifier: None,
            metadata: metadata(),
        };
        assert_eq!(format_search(&empty), "No matching documents.");
        // Every line of a name lookup, and where to go on.
        let mut named = hit("a.py", None, Some("x = čaj()"));
        named.lines = Some(
            ["x = čaj()", "    return čaj"]
                .map(|text| fyrr_core::mcp::IdentifierLine {
                    start: 0,
                    text: text.into(),
                })
                .into(),
        );
        empty.hits.push(named);
        empty.identifier = Some(IdentifierMatches::new(false, Some("cur-1".into())));
        let text = format_search(&empty);
        assert!(
            text.contains(
                "\nx = čaj()\n    return čaj\ncomplete: false; next_cursor: cur-1; Matches by name"
            ),
            "{text}"
        );

        let fetched = FetchOutput {
            documents: vec![FetchedDocument {
                document_changed: None,
                window: Some(ServedWindow {
                    record_id: "r0".into(),
                    start: 0,
                    end: 12,
                }),
                source_id: "notes".into(),
                root_id: "a.md".into(),
                source_uri: "file:///notes/a.md".into(),
                source_type: "local-files".into(),
                title: Some("Alpha".into()),
                author: None,
                team: None,
                project: None,
                status: None,
                labels: Vec::new(),
                created_at: None,
                updated_at: None,
                connector_map: None,
                records: vec![FetchedRecord {
                    record_id: "r0".into(),
                    revision: "rev1".into(),
                    record_uri: None,
                    text: "Hello world.".into(),
                }],
            }],
            next_cursor: Some("cur-123".into()),
            document_changed: false,
            window: None,
            metadata: metadata(),
        };
        let fetch_text = format_fetch(&fetched);
        assert!(fetch_text.contains("# a.md | Alpha (source=notes)"));
        assert!(fetch_text.contains("window: r0 0..12"));
        assert!(fetch_text.contains("Hello world."));
        assert!(fetch_text.contains("next_cursor: cur-123"));

        let filters = ListFiltersOutput {
            projects: FilterValues {
                status: FilterStatus::Values,
                values: vec![FilterValue {
                    value: "web".into(),
                    count: 5,
                }],
            },
            source_types: FilterValues {
                status: FilterStatus::TooMany,
                values: Vec::new(),
            },
            attributes: Default::default(),
            attributes_truncated: false,
            sources: None,
            authors: FilterValues {
                status: FilterStatus::Values,
                values: Vec::new(),
            },
            metadata: metadata(),
        };
        assert_eq!(
            format_list_filters(&filters),
            "projects: web (5)\nsource_types: too_many\nauthors: none"
        );

        let agg = AggregateOutput {
            groups: vec![
                AggregateGroup {
                    key: vec![Value::String("a, b".into()), Value::String("c".into())],
                    values: vec![Value::from(1)],
                },
                AggregateGroup {
                    key: vec![Value::String("a".into()), Value::String("b, c".into())],
                    values: vec![Value::from(2)],
                },
                AggregateGroup {
                    key: vec![Value::String("null".into()), Value::Null],
                    values: vec![Value::from(3)],
                },
            ],
            metadata: metadata(),
        };
        assert_eq!(
            format_aggregate(&agg),
            "\"a, b\", \"c\": 1\n\"a\", \"b, c\": 2\n\"null\", null: 3"
        );

        let refused = fyrr_core::mcp::decode::<fyrr_core::mcp::SearchInput>(serde_json::json!({
            "limit": "bad"
        }))
        .unwrap_err();
        let err = tool_error(ReaderError::InvalidArgument, refused.member.as_ref());
        assert_eq!(err.is_error, Some(true));
        assert!(err.structured_content.is_none());
        let err_text = err.content[0].as_text().unwrap().text.as_str();
        assert!(err_text.starts_with("error invalid_argument (retryable=false, member=limit): "));
    }
}
