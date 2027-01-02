//! Syntax in a single authorized GitHub file already delivered by the reader.
//! Nothing here attests to the current branch.
mod declaration;
mod syntax;

pub(crate) use declaration::{Lost, declaration, supported};

use fyrr_core::limits::{check_id, digest};
use fyrr_core::mcp::{FetchOutput, FetchedDocument, MCP_CONTRACT_VERSION};
use fyrr_reader::cli::context::Lookup;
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
    UnsupportedLanguage,
}

fn reply(item: &Value) -> Value {
    json!({"items":[item]})
}

/// The language of a file extension and the grammar that parses it.
fn language(path: &str) -> Option<(&'static str, Language)> {
    let (language, grammar) = match path.rsplit_once('.')?.1.to_ascii_lowercase().as_str() {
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

struct File {
    uri: String,
    project: String,
    commit: String,
    path: String,
    language: &'static str,
    grammar: Language,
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
fn is_name(name: &str) -> bool {
    check_id("definition", name).is_ok() && name.split('.').all(|part| !part.trim().is_empty())
}

/// Prepare an exact lookup before the usual strong URI request. The name stays local.
/// A file without a parser needs no request, and the error is its answer.
pub fn definition(uri: &str, name: String) -> Option<Result<Lookup, Value>> {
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
    let extension = Path::new(&path).extension().and_then(|e| e.to_str());
    let known = match extension.map(str::to_ascii_lowercase).as_deref() {
        // A file called just `.rs` has no extension.
        None => None,
        // `language` is also the list of the files whose declarations a finding can cite.
        Some("mts" | "cts") => language(".ts"),
        Some(_) => language(&path),
    };
    let Some((language, grammar)) = known else {
        return Some(Err(reply(&json!({"status":Status::UnsupportedLanguage}))));
    };
    let file = File {
        uri: uri.into(),
        project: format!("{owner}/{repo}"),
        commit: commit.into(),
        path,
        language,
        grammar,
    };
    Some(Ok(Box::new(move |output| {
        let item = file.find(output, &name);
        reply(&item.unwrap_or_else(|status| json!({"status":status})))
    })))
}

impl File {
    fn find(&self, output: &FetchOutput, name: &str) -> Result<Value, Status> {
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
        let text = self.text(doc).ok_or(Status::Incomplete)?;
        Self::select(&text, name, &self.commit, self.language, &self.grammar)
    }

    /// The only declaration in `text` with exactly this name, or all candidates.
    fn select(
        text: &str,
        name: &str,
        revision: &str,
        language: &str,
        grammar: &Language,
    ) -> Result<Value, Status> {
        let symbols = syntax::definitions(text, grammar, language, |_, _| {})
            .map_err(|_| Status::Incomplete)?;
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

    /// The file's own bytes, proven by the blob ID alone.
    fn text(&self, doc: &FetchedDocument) -> Option<String> {
        let map = doc.connector_map.as_ref()?;
        let repo = map.get("repository_id")?.as_u64()?;
        let branch = map.get("branch")?.as_str()?;
        let blob = map.get("blob_sha")?.as_str()?;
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
            || map.get("path")? != &self.path
            || map.get("commit_sha")? != &self.commit
            || blob.len() != self.commit.len()
        {
            return None;
        }
        let text: String = doc.records.iter().map(|r| r.text.as_str()).collect();
        // The connector can put the path above the file, and can drop the last line break.
        let titled = text
            .strip_prefix(&self.path)
            .and_then(|t| t.strip_prefix("\n\n"));
        [Some(text.as_str()), titled]
            .into_iter()
            .flatten()
            .flat_map(|t| [t.to_owned(), format!("{t}\n")])
            .find(|t| blob_id(t, blob.len()) == blob)
    }
}

/// The ID that Git gives a file, with as many digits as a commit ID of the repository.
fn blob_id(text: &str, digits: usize) -> String {
    let mut hash = Context::new(if digits == 40 {
        &SHA1_FOR_LEGACY_USE_ONLY
    } else {
        &SHA256
    });
    hash.update(format!("blob {}\0", text.len()).as_bytes());
    hash.update(text.as_bytes());
    hex::encode(hash.finish())
}
