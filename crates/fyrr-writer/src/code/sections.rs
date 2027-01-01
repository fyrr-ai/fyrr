//! Syntax evidence for a Git blob. Byte offsets always refer to the original UTF-8.
use super::syntax::{self, Reason};
use fyrr_core::connector::{Location, Section};
use fyrr_core::limits::{Json, json_len};
use serde_json::{Map, Value, json};
use std::path::Path;

#[cfg(test)]
mod tests;

const SECTION_BYTES: usize = 4096;
// DocumentMetadata's connector_map limit, less status and author fields.
const RECORD_BUDGET: usize = 16 * 1024 - 256;

fn section(text: &str, location: Location) -> Section {
    Section {
        text: text.into(),
        location: Some(location),
        readers: None,
        vector: None,
    }
}

/// The caller supplies an authorized repo-relative path, immutable commit and
/// original bytes from that tree, plus a fresh map with repository, ref and blob ID.
/// Empty blobs have no sections and must be skipped by the producer.
/// Also returns whether the parser ran out of time, so a repeat could differ.
pub(crate) fn extract(
    path: &str,
    revision: &str,
    data: &[u8],
    metadata: &mut Map<String, Value>,
) -> (Vec<Section>, bool) {
    let extension = Path::new(path)
        .extension()
        .and_then(|ext| ext.to_str())
        .unwrap_or_default()
        .to_ascii_lowercase();
    let (language, grammar) = match (super::language(&extension), extension.as_str()) {
        (Some((language, grammar)), _) => (language, Some(grammar)),
        (None, text @ ("css" | "json" | "toml")) => (text, None),
        _ => ("unknown", None),
    };
    metadata.insert("path".into(), path.into());
    metadata.insert("revision".into(), revision.into());
    metadata.insert("commit_sha".into(), revision.into());
    metadata.insert("language".into(), language.into());
    let version = match language {
        "python" => "ts-python-1",
        "typescript" | "tsx" => "ts-typescript-1",
        "javascript" | "jsx" => "ts-javascript-1",
        "go" => "ts-go-1",
        _ => "ts-rust-1",
    };
    metadata.insert("extractor_version".into(), version.into());

    let source = if data.len() as u64 > fyrr_core::limits::MAX_ENVELOPE_BYTES {
        Err(Reason::SizeLimit)
    } else if data.contains(&0) {
        Err(Reason::Binary)
    } else {
        str::from_utf8(data).map_err(|_| Reason::InvalidUtf8)
    };
    let source = match source {
        Ok(source) => source,
        Err(reason) => {
            let reason = json!(reason);
            metadata.insert("extraction_status".into(), "text_fallback".into());
            metadata.insert("reason".into(), reason.clone());
            let status = section(
                reason.as_str().unwrap_or_default(),
                Location {
                    kind: "code_status".into(),
                    index: None,
                    label: None,
                },
            );
            return (vec![status], false);
        }
    };
    let symbols = grammar
        .ok_or(Reason::UnsupportedGrammar)
        .and_then(|grammar| syntax::definitions(source, &grammar, language));
    let (symbols, mut reason) = match symbols {
        Ok(symbols) => (symbols, None),
        Err(reason) => (Vec::new(), Some(reason)),
    };

    // The `simple` tokenizer's word characters, plus `_` and combining accents,
    // so a cut does not split a name.
    let name = |c: char| c == '_' || c.is_alphanumeric() || ('\u{300}'..='\u{36f}').contains(&c);

    // Split at declaration starts. An enclosing definition can span many sections.
    // Only the metadata prefix is bounded, never the source text.
    let mut budget = RECORD_BUDGET.saturating_sub(json_len(metadata, Json::Compact));
    let mut records = Vec::new();
    let mut sections = Vec::new();
    let mut symbols = symbols.into_iter().peekable();
    let mut start = 0;
    let mut line = 1u32;
    while start < source.len() {
        let symbol = symbols.next_if(|(at, _)| *at == start);
        let boundary = symbols.peek().map_or(source.len(), |(at, _)| *at);
        let mut end = boundary;
        if boundary - start > SECTION_BYTES {
            let mid = source.ceil_char_boundary(start + SECTION_BYTES / 2);
            end = source.floor_char_boundary(start + SECTION_BYTES);
            let tail = &source[mid..end];
            if let Some(i) = tail.rfind('\n') {
                end = mid + i + 1;
            } else if source[end..].starts_with(name) {
                // Move a cut name to the next section, unless it fills the tail.
                let kept = tail.trim_end_matches(name).len();
                if kept > 0 {
                    end = mid + kept;
                }
            }
        }
        let text = &source[start..end];
        let next_line = text.bytes().fold(line, |n, b| n + u32::from(b == b'\n'));
        let mut record = json!({"source_span": {
            "start_byte": start, "end_byte": end,
            "start_line": line, "end_line": next_line - u32::from(text.ends_with('\n')),
        }});
        if let Some((_, definition)) = symbol {
            record["code_symbol"] = definition;
        }
        if let Some(left) = budget.checked_sub(json_len(&record, Json::Compact) + 1) {
            records.push(record);
            budget = left;
        } else {
            budget = 0;
            reason.get_or_insert(Reason::MetadataLimit);
        }
        sections.push(section(
            text,
            Location {
                kind: "code".into(),
                index: Some(line),
                label: Some(format!("bytes {start}-{end}")),
            },
        ));
        start = end;
        line = next_line;
    }
    let timeout = matches!(reason, Some(Reason::ParseTimeout));
    let status = match reason {
        None => "parsed",
        Some(Reason::IncompleteParse | Reason::SymbolLimit | Reason::MetadataLimit) => "partial",
        Some(_) => "text_fallback",
    };
    metadata.insert("sections".into(), Value::Array(records));
    metadata.insert("extraction_status".into(), status.into());
    if let Some(reason) = reason {
        metadata.insert("reason".into(), json!(reason));
    }
    (sections, timeout)
}
