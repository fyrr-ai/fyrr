//! Syntax for authorized Git blobs and one GitHub file delivered by the reader.
//! Neither the connector map nor an indexed commit attests to the current branch.
mod sections;
mod syntax;

pub(crate) use sections::{cut, extract, text_only};

use fyrr_core::connector::Location;
use fyrr_core::limits::{
    Json, check_id, digest, digest_json,
    mcp::{FETCH_MAX_CONTENT_BYTES, FETCH_MAX_RECORDS},
    record_revision,
};
use fyrr_core::mcp::{FetchOutput, FetchedDocument, MCP_CONTRACT_VERSION};
use fyrr_reader::cli::context::{Lookup, MAX_SOURCE};
use ring::digest::{Context, SHA1_FOR_LEGACY_USE_ONLY, SHA256};
use serde::Serialize;
use serde_json::{Value, json};
use std::path::Path;
use tree_sitter::Language;

/// The `status` of a lookup item. Never a writer error code.
#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
enum Status {
    Ok,
    Ambiguous,
    Incomplete,
    NotFoundInFile,
    StaleCursor,
    Unavailable,
}

/// The language of a file extension and the grammar that parses it.
fn language(extension: &str) -> Option<(&'static str, Language)> {
    let (language, grammar) = match extension {
        "rs" => ("rust", tree_sitter_rust::LANGUAGE),
        "py" | "pyi" | "pyw" => ("python", tree_sitter_python::LANGUAGE),
        "ts" => ("typescript", tree_sitter_typescript::LANGUAGE_TYPESCRIPT),
        "tsx" => ("tsx", tree_sitter_typescript::LANGUAGE_TSX),
        "js" | "mjs" | "cjs" => ("javascript", tree_sitter_javascript::LANGUAGE),
        "jsx" => ("jsx", tree_sitter_javascript::LANGUAGE),
        "go" => ("go", tree_sitter_go::LANGUAGE),
        _ => return None,
    };
    Some((language, grammar.into()))
}

/// Only a lookup through the reader parses shell. In [`language`] it would also
/// change the sections of the local index.
fn shell() -> (&'static str, Language) {
    ("shell", tree_sitter_bash::LANGUAGE.into())
}

/// Whether the GitHub connector calls a file with this name shell.
fn is_shell(path: &Path) -> bool {
    let extension = path.extension().and_then(|ext| ext.to_str());
    let extension = extension.unwrap_or_default().to_ascii_lowercase();
    matches!(extension.as_str(), "sh" | "bash" | "bats") || path.ends_with(".bashrc")
}

struct File {
    name: String,
    uri: String,
    project: String,
    commit: String,
    path: String,
    /// None if the name does not show the language. The first line must then do so.
    grammar: Option<(&'static str, Language)>,
    pages: u64,
}

// GitHub's renderer quotes the UTF-8 path, leaving slashes and unreserved bytes.
fn decode_path(encoded: &str) -> Option<String> {
    let literal = |b: u8| b.is_ascii_alphanumeric() || b"/-._~".contains(&b);
    let mut bytes = encoded.bytes();
    let mut path = Vec::new();
    while let Some(b) = bytes.next() {
        if literal(b) {
            path.push(b);
        } else if b == b'%' {
            let pair = [bytes.next()?, bytes.next()?];
            let mut decoded = [0];
            hex::decode_to_slice(pair, &mut decoded).ok()?;
            if literal(decoded[0]) || pair.iter().any(u8::is_ascii_lowercase) {
                return None;
            }
            path.push(decoded[0]);
        } else {
            return None;
        }
    }
    let path = String::from_utf8(path).ok()?;
    (!path.contains('\\')
        && !path.chars().any(char::is_control)
        && !path.split('/').any(|p| matches!(p, "" | "." | "..")))
    .then_some(path)
}

/// Whether this can be a simple or dot-qualified name.
pub(crate) fn is_name(name: &str) -> bool {
    check_id("definition", name).is_ok() && name.split('.').all(|part| !part.trim().is_empty())
}

/// The same exact lookup in a file of the local Git index. The caller has checked
/// its path and committed text at `revision`, or found no such file.
pub(crate) fn lookup(file: Option<(String, String)>, revision: &str, name: &str) -> Value {
    let item = file
        .ok_or(Status::Unavailable)
        .and_then(|(path, text)| {
            let (language, grammar) =
                sections::grammar(&path, text.as_bytes()).ok_or(Status::Incomplete)?;
            File::select(&text, name, revision, language, &grammar)
        })
        .unwrap_or_else(|status| json!({"status":status}));
    json!({"items":[item]})
}

/// Prepare an exact lookup before the usual strong URI request. The name stays local.
/// The file can be joined from at most `pages` responses. Only a caller that asked
/// for more than one pays for a shell file or a name that does not show the language.
pub fn definition(uri: &str, name: String, pages: u8) -> Option<Box<dyn Lookup>> {
    if !is_name(&name) {
        return None;
    }
    let mut parts = uri.strip_prefix("https://github.com/")?.splitn(5, '/');
    let (owner, repo) = (parts.next()?, parts.next()?);
    if [owner, repo].iter().any(|s| {
        matches!(*s, "" | "." | "..")
            || !s
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-._".contains(&b))
    }) || parts.next()? != "blob"
    {
        return None;
    }
    let commit = parts.next()?;
    if !matches!(commit.len(), 40 | 64)
        || !commit
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return None;
    }
    let path = decode_path(parts.next()?)?;
    let mut grammar = path
        .rsplit_once('.')
        .and_then(|(_, extension)| language(&extension.to_ascii_lowercase()));
    if grammar.is_none() {
        let file = Path::new(&path);
        grammar = is_shell(file).then(shell);
        if pages == 1 || (grammar.is_none() && !sections::may_be_script(file)) {
            return None;
        }
    }
    Some(Box::new(File {
        name,
        uri: uri.into(),
        project: format!("{owner}/{repo}"),
        commit: commit.into(),
        path,
        grammar,
        pages: pages.into(),
    }))
}

impl Lookup for File {
    fn possible(&self, start: &FetchedDocument) -> bool {
        self.grammar(start).is_some()
    }

    fn answer(&self, file: &FetchOutput) -> Value {
        let item = self
            .find(file)
            .unwrap_or_else(|status| json!({"status":status}));
        json!({"items":[item]})
    }
}

impl File {
    /// The language that the connector and the name or the first line agree on.
    fn grammar(&self, doc: &FetchedDocument) -> Option<(&'static str, Language)> {
        let found = self.grammar.clone().or_else(|| {
            let bytes = doc.records.iter().flat_map(|row| row.text.bytes());
            let line: Vec<_> = bytes.take_while(|&b| b != b'\n').collect();
            match sections::script(&line)? {
                "python" => language("py"),
                _ => Some(shell()),
            }
        })?;
        (doc.connector_map.as_ref()?.get("language")? == found.0).then_some(found)
    }

    fn find(&self, output: &FetchOutput) -> Result<Value, Status> {
        let meta = &output.metadata;
        if meta.stale_version || output.document_changed {
            return Err(Status::StaleCursor);
        }
        if meta.schema_version != MCP_CONTRACT_VERSION
            || meta.publication_id.is_empty()
            || !meta.degraded.is_empty()
            || meta.omitted_bytes != 0
            || output.next_cursor.is_some()
            || output.window.is_some()
        {
            return Err(Status::Incomplete);
        }
        let doc = match output.documents.as_slice() {
            [] => return Err(Status::Unavailable),
            [doc] => doc,
            _ => return Err(Status::Ambiguous),
        };
        let (language, grammar) = self.grammar(doc).ok_or(Status::Incomplete)?;
        let text = self.text(doc).ok_or(Status::Incomplete)?;
        Self::select(&text, &self.name, &self.commit, language, &grammar)
    }

    /// The only declaration in `text` with exactly this name, or all candidates.
    fn select(
        text: &str,
        name: &str,
        revision: &str,
        language: &str,
        grammar: &Language,
    ) -> Result<Value, Status> {
        let symbols =
            syntax::definitions(text, grammar, language).map_err(|_| Status::Incomplete)?;
        let mut matches: Vec<_> = symbols
            .into_iter()
            .map(|(_, symbol)| symbol)
            .filter(|s| {
                // A local name can contain dots itself, such as `1.5` or `[Symbol.iterator]`.
                let qualified = s["qualified_name"].as_str().unwrap_or_default();
                let local = match s["enclosing_symbol"].as_str() {
                    Some(scope) => qualified
                        .strip_prefix(scope)
                        .and_then(|rest| rest.strip_prefix('.')),
                    None => Some(qualified),
                };
                qualified == name || local == Some(name)
            })
            .collect();
        let mut item = match matches.len() {
            0 => return Err(Status::NotFoundInFile),
            1 => {
                let mut symbol = matches.remove(0);
                symbol["status"] = json!(Status::Ok);
                symbol
            }
            _ => {
                let candidates: Vec<_> = matches.iter().map(|s| json!({
                    "kind":s["kind"],"qualified_name":s["qualified_name"],"source_span":s["source_span"]
                })).collect();
                json!({"status":Status::Ambiguous,"candidates":candidates})
            }
        };
        item["evidence"] = "syntax".into();
        item["revision"] = revision.into();
        item["language"] = language.into();
        Ok(item)
    }

    fn text(&self, doc: &FetchedDocument) -> Option<String> {
        let map = doc.connector_map.as_ref()?;
        let repo = map.get("repository_id")?.as_u64()?;
        let branch = map.get("branch")?.as_str()?;
        let blob = map.get("blob_sha")?.as_str()?;
        let spans = map.get("sections")?.as_array()?;
        // A full map lists only the first records. All of them are still checked below.
        let prefix = map.get("extraction_status").is_some_and(|s| s == "partial")
            && map.get("reason").is_some_and(|r| r == "metadata_limit");
        check_id("source", &doc.source_id).ok()?;
        let root = format!(
            "github:repo:{repo}:file:{}:{}",
            &digest(branch.as_bytes())[7..39],
            &digest(self.path.as_bytes())[7..]
        );
        if doc.document_changed.is_some()
            || doc.window.is_some()
            || doc.source_type != "github-file"
            || doc.project.as_ref() != Some(&self.project)
            || doc.source_uri != self.uri
            || doc.root_id != root
            || branch.is_empty()
            || repo == 0
            || map.get("repo")? != repo
            || map.get("ref")? != branch
            || map.get("path")? != &self.path
            || map.get("commit_sha")? != &self.commit
            || map.get("revision")? != &self.commit
            || blob.len() != self.commit.len()
            || spans.is_empty()
            || spans.len() > doc.records.len()
            || (spans.len() < doc.records.len() && !prefix)
            || doc.records.len() as u64 > self.pages * u64::from(FETCH_MAX_RECORDS)
        {
            return None;
        }
        let max = MAX_SOURCE.min(self.pages * u64::from(FETCH_MAX_CONTENT_BYTES));
        let mut text = String::new();
        let mut line = 1u32;
        for (index, row) in doc.records.iter().enumerate() {
            let start = text.len();
            let end = start + row.text.len();
            if end as u64 > max
                || !(1..=4096).contains(&row.text.len())
                || row.record_uri.is_some()
                || row.text.contains('\0')
            {
                return None;
            }
            let location = Location {
                kind: "code".into(),
                label: Some(format!("bytes {start}-{end}")),
                index: Some(line),
            };
            let id = digest_json(&(&root, location), Json::Compact);
            let next = line + u32::try_from(row.text.matches('\n').count()).ok()?;
            if row.record_id != format!("{id}:0")
                || row.revision != record_revision(&doc.source_id, &root, &row.record_id, &row.text)
                || spans.get(index).is_some_and(|span| {
                    span.get("source_span")
                        != Some(&json!({"start_byte":start,"end_byte":end,"start_line":line,
                        "end_line":next-u32::from(row.text.ends_with('\n'))}))
                })
            {
                return None;
            }
            line = next;
            text.push_str(&row.text);
        }
        let mut hash = Context::new(if blob.len() == 40 {
            &SHA1_FOR_LEGACY_USE_ONLY
        } else {
            &SHA256
        });
        hash.update(format!("blob {}\0", text.len()).as_bytes());
        hash.update(text.as_bytes());
        (hex::encode(hash.finish().as_ref()) == blob).then_some(text)
    }
}
