//! Syntax evidence for a Git blob. Byte offsets always refer to the original UTF-8.
use super::syntax::{self, Reason};
use fyrr_core::connector::{Location, Section};
use fyrr_core::limits::{Json, json_len};
use serde_json::{Map, Value, json};
use std::ops::Range;
use std::path::Path;
use tree_sitter::Language;

#[cfg(test)]
mod tests;

const SECTION_BYTES: usize = 4096;
// DocumentMetadata's connector_map limit, less status and author fields.
const RECORD_BUDGET: usize = 16 * 1024 - 256;
// The GitHub connector gives these names another language before it reads a shebang.
const RESERVED: [&str; 5] = ["Makefile", "Dockerfile", "Gemfile", "Rakefile", ".bashrc"];

fn section(text: &str, location: Location) -> Section {
    Section {
        text: text.into(),
        location: Some(location),
        readers: None,
        vector: None,
    }
}

/// The source text from byte `start`, which is on `line`.
fn code(text: &str, start: usize, line: u32) -> Section {
    let location = Location {
        kind: "code".into(),
        index: Some(line),
        label: Some(format!("bytes {start}-{}", start + text.len())),
    };
    section(text, location)
}

/// The line after `text`, which starts on `line`.
fn line_after(text: &str, line: u32) -> u32 {
    text.bytes().fold(line, |n, b| n + u32::from(b == b'\n'))
}

/// The sections that [`extract`] made, from their lengths in bytes and without
/// parsing. None unless they cover the whole source.
pub(crate) fn cut(mut source: &str, lengths: &[usize]) -> Option<Vec<Section>> {
    let (mut start, mut line) = (0, 1);
    let mut sections = Vec::new();
    for &length in lengths {
        let (text, rest) = source.split_at_checked(length)?;
        sections.push(code(text, start, line));
        (start, line, source) = (start + length, line_after(text, line), rest);
    }
    source.is_empty().then_some(sections)
}

/// The program that `env` starts with these arguments. None if that is not plain,
/// so the caller must not guess a language.
fn env_program(args: &str) -> Option<&str> {
    let args = args.trim_ascii_start();
    let split = args.strip_prefix("--split-string=").or_else(|| {
        let (flags, rest) = args.strip_prefix('-')?.split_once('S')?;
        flags.bytes().all(|b| b == b'v').then_some(rest)
    });
    let mut words = split.unwrap_or(args).split_ascii_whitespace();
    // Quotes, escapes, comments and variables can move the end of a word.
    let mut next = || {
        words.next().filter(|word| {
            !word.starts_with('#')
                && !word.contains(['\'', '"', '\\'])
                && (!word.contains('$') || word.contains('='))
        })
    };
    let mut word = next()?;
    if split.is_none() {
        // Linux passes the rest of the line as one argument, others split it.
        return (!word.starts_with('-') && !word.contains('=')).then_some(word);
    }
    while let Some(option) = word.strip_prefix('-') {
        let short = option.trim_start_matches(['i', 'v']);
        match option.split_once('=').map_or(option, |(name, _)| name) {
            "" | "-" => {
                word = next()?;
                break;
            }
            "-ignore-environment"
            | "-debug"
            | "-default-signal"
            | "-ignore-signal"
            | "-block-signal"
            | "-list-signal-handling" => {}
            "-unset" | "-chdir" | "-argv0" if option.contains('=') => {}
            "-unset" | "-chdir" | "-argv0" => _ = next()?,
            _ if option.starts_with('-') => return None,
            _ if matches!(short, "u" | "C" | "a") => _ = next()?,
            _ if short.is_empty() || short.starts_with(['u', 'C', 'a']) => {}
            _ => return None,
        }
        word = next()?;
    }
    while word.contains('=') {
        word = next()?;
    }
    Some(word)
}

/// Whether only the first line can tell the language of a file with this name.
pub(super) fn may_be_script(path: &Path) -> bool {
    path.extension().is_none() && !RESERVED.iter().any(|name| path.ends_with(name))
}

/// The language that the first line starts, directly or through `env`. These are
/// the GitHub connector's programs, but one in a directory name, an argument of
/// another program or a comment does not count.
pub(super) fn script(data: &[u8]) -> Option<&'static str> {
    let line = data.split(|&b| b == b'\n').next()?;
    let line = str::from_utf8(line).ok()?.strip_prefix("#!")?.trim_ascii();
    let (mut program, args) = line
        .split_once(|c: char| c.is_ascii_whitespace())
        .unwrap_or((line, ""));
    if program.rsplit('/').next() == Some("env") {
        program = env_program(args)?;
    }
    match program.rsplit('/').next()? {
        "sh" | "bash" | "zsh" => Some("shell"),
        name => name
            .strip_prefix("python")?
            .bytes()
            .all(|b| b.is_ascii_digit() || b == b'.')
            .then_some("python"),
    }
}

/// Whether only whitespace without an empty line separates two offsets.
fn adjacent(source: &str, from: usize, to: usize) -> bool {
    source[..to].trim_end().len() <= from && source[from..to].matches('\n').count() < 2
}

/// The extension that decides the language, in lower case.
fn extension(path: &str, data: &[u8]) -> String {
    let file = Path::new(path);
    if may_be_script(file) && script(data) == Some("python") {
        return "py".into();
    }
    let extension = file.extension().and_then(|ext| ext.to_str());
    extension.unwrap_or_default().to_ascii_lowercase()
}

/// Whether no grammar can parse this file, so the index holds only its text.
pub(crate) fn text_only(path: &str, data: &[u8]) -> bool {
    grammar(path, data).is_none()
}

/// The language that the index reads this file as, and its grammar.
pub(super) fn grammar(path: &str, data: &[u8]) -> Option<(&'static str, Language)> {
    super::language(&extension(path, data))
}

/// The caller supplies an authorized repo-relative path, immutable commit and
/// original bytes from that tree, plus a fresh map with repository, ref and blob ID.
/// Empty blobs have no sections and must be skipped by the producer.
/// The flag reports a parser timeout. Set `slow` to reuse the text fallback
/// for a file that timed out when the index was built. Parsing it again could
/// finish in time and produce different sections for the same commit.
pub(crate) fn extract(
    path: &str,
    revision: &str,
    data: &[u8],
    metadata: &mut Map<String, Value>,
    slow: bool,
) -> (Vec<Section>, bool) {
    let extension = extension(path, data);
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
    // Go comments that start on a line of their own. Those without an empty line
    // between them count as one.
    let mut comments: Vec<Range<usize>> = Vec::new();
    let symbols = grammar
        .ok_or(Reason::UnsupportedGrammar)
        .and_then(|grammar| {
            if slow {
                return Err(Reason::ParseTimeout);
            }
            syntax::inspect(source, &grammar, language, |node| {
                if language != "go" || node.kind() != "comment" {
                    return;
                }
                let Range { start, end } = node.byte_range();
                let before = source[..start].trim_end_matches([' ', '\t']);
                match comments.last_mut() {
                    Some(above) if adjacent(source, above.end, start) => above.end = end,
                    _ if before.is_empty() || before.ends_with('\n') => comments.push(start..end),
                    _ => {}
                }
            })
        });
    let (symbols, mut reason) = match symbols {
        Ok(symbols) => (symbols, None),
        Err(reason) => (Vec::new(), Some(reason)),
    };

    // The `simple` tokenizer's word characters, plus `_` and combining accents,
    // so a cut does not split a name.
    let name = |c: char| c == '_' || c.is_alphanumeric() || ('\u{300}'..='\u{36f}').contains(&c);

    // Split at declaration starts. An enclosing definition can span many sections.
    // A Go comment directly above joins if one section holds it and the signature.
    // Only the metadata prefix is bounded, never the source text.
    let mut budget = RECORD_BUDGET.saturating_sub(json_len(metadata, Json::Compact));
    let mut records = Vec::new();
    let mut sections = Vec::new();
    let mut symbols = symbols
        .into_iter()
        .map(|(at, definition)| {
            let head = at + definition["signature"].as_str().map_or(0, str::len);
            let above = comments[..comments.partition_point(|c| c.start < at)].last();
            let from = above
                .filter(|c| head - c.start <= SECTION_BYTES && adjacent(source, c.end, at))
                .map_or(at, |c| c.start);
            (from, head, definition)
        })
        .peekable();
    let mut start = 0;
    let mut line = 1u32;
    while start < source.len() {
        let symbol = symbols.next_if(|(from, ..)| *from == start);
        let boundary = symbols.peek().map_or(source.len(), |(from, ..)| *from);
        let mut end = boundary;
        if boundary - start > SECTION_BYTES {
            // No cut before the end of the signature may split it off.
            let head = symbol.as_ref().map_or(start, |(_, head, _)| *head);
            let mid = head.max(source.ceil_char_boundary(start + SECTION_BYTES / 2));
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
        let next_line = line_after(text, line);
        let mut record = json!({"source_span": {
            "start_byte": start, "end_byte": end,
            "start_line": line, "end_line": next_line - u32::from(text.ends_with('\n')),
        }});
        if let Some((.., definition)) = symbol {
            record["code_symbol"] = definition;
        }
        if let Some(left) = budget.checked_sub(json_len(&record, Json::Compact) + 1) {
            records.push(record);
            budget = left;
        } else {
            budget = 0;
            reason.get_or_insert(Reason::MetadataLimit);
        }
        sections.push(code(text, start, line));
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
