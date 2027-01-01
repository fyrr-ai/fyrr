//! Complete committed Git snapshots for the private worktree index.
use super::Project;
use crate::folder::EXCLUDES;
use fyrr_core::limits::check_id;
use ring::digest::{Context, SHA1_FOR_LEGACY_USE_ONLY, SHA256};
use std::collections::BTreeSet;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::path::Path;
use std::process::{Child, ChildStdout, Command, Stdio};

const INVALID: io::ErrorKind = io::ErrorKind::InvalidData;
const MAX_TREE: usize = 16 << 20;
const MAX_ENTRIES: usize = 200_000;
const MAX_BYTES: usize = 1 << 30;

// Only built-in plumbing with fixed arguments. Do not inherit Git routing,
// tracing, helpers or credentials. An absent .git must not select a parent.
fn git(project: &Project) -> io::Result<Command> {
    let path = std::env::var_os("PATH").ok_or(io::ErrorKind::NotFound)?;
    let executable = std::env::split_paths(&path)
        .filter(|dir| dir.is_absolute())
        .filter_map(|dir| dir.canonicalize().ok())
        .filter(|dir| !dir.starts_with(&project.root))
        .filter_map(|dir| dir.join("git").canonicalize().ok())
        .find(|file| !file.starts_with(&project.root) && file.is_file())
        .ok_or(io::ErrorKind::NotFound)?;
    let mut command = Command::new(executable);
    command
        .current_dir(&project.root)
        .env_clear()
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        // Git before 2.45 rejects --no-lazy-fetch. Deny every transport
        // even on versions that ignore the environment variable.
        .env("GIT_NO_LAZY_FETCH", "1")
        .env("GIT_ALLOW_PROTOCOL", "")
        .env("GIT_TERMINAL_PROMPT", "0")
        .args([
            "--no-pager",
            "--no-replace-objects",
            "--no-optional-locks",
            "--git-dir=.git",
            "--work-tree=.",
            "-c",
            "core.fsmonitor=false",
            "-c",
            "core.hooksPath=/dev/null",
        ])
        .stdin(Stdio::null())
        .stderr(Stdio::null());
    Ok(command)
}

fn oid(value: &[u8]) -> io::Result<&str> {
    if !matches!(value.len(), 40 | 64)
        || !value
            .iter()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(b))
    {
        return Err(INVALID.into());
    }
    std::str::from_utf8(value).map_err(|_| INVALID.into())
}

fn hasher(id: &str, kind: &str, size: usize) -> Context {
    let mut hash = Context::new(if id.len() == 40 {
        &SHA1_FOR_LEGACY_USE_ONLY
    } else {
        &SHA256
    });
    hash.update(format!("{kind} {size}\0").as_bytes());
    hash
}

pub(super) fn matches_oid(id: &str, kind: &str, data: &[u8]) -> bool {
    let mut hash = hasher(id, kind, data.len());
    hash.update(data);
    hex::encode(hash.finish().as_ref()) == id
}

struct Batch {
    child: Child,
    out: BufReader<ChildStdout>,
}

impl Drop for Batch {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Batch {
    fn start(project: &Project) -> io::Result<Self> {
        let mut child = git(project)?
            .args(["cat-file", "--batch-command"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()?;
        let out = BufReader::new(child.stdout.take().ok_or(INVALID)?);
        Ok(Self { child, out })
    }

    fn header(&mut self, action: &str, id: &str, kind: &str) -> io::Result<usize> {
        writeln!(self.child.stdin.as_mut().ok_or(INVALID)?, "{action} {id}")?;
        let mut line = String::new();
        (&mut self.out).take(128).read_line(&mut line)?;
        let size = line
            .strip_suffix('\n')
            .and_then(|s| s.strip_prefix(id))
            .and_then(|s| s.strip_prefix(' '))
            .and_then(|s| s.strip_prefix(kind))
            .and_then(|s| s.strip_prefix(' '))
            .ok_or(INVALID)?;
        if !size.bytes().all(|b| b.is_ascii_digit()) {
            return Err(INVALID.into());
        }
        size.parse().map_err(|_| INVALID.into())
    }

    fn object(&mut self, id: &str, kind: &str, limit: usize) -> io::Result<Vec<u8>> {
        let size = self.header("contents", id, kind)?;
        if size > limit {
            return Err(INVALID.into());
        }
        let mut data = vec![0; size];
        self.out.read_exact(&mut data)?;
        let mut end = [0];
        self.out.read_exact(&mut end)?;
        // Git's header repeats the requested ID. Also verify the actual object.
        if end != *b"\n" || !matches_oid(id, kind, &data) {
            return Err(INVALID.into());
        }
        Ok(data)
    }

    /// Whether a blob is UTF-8 without NUL bytes. This reads and verifies the
    /// whole object like `object`, but holds only one chunk of it.
    fn is_text(&mut self, id: &str, size: usize) -> io::Result<bool> {
        if self.header("contents", id, "blob")? != size {
            return Err(INVALID.into());
        }
        let mut hash = hasher(id, "blob", size);
        let mut chunk = vec![0; 64 << 10];
        let (mut left, mut kept, mut text) = (size, 0, true);
        while left > 0 {
            let end = chunk.len().min(kept + left);
            self.out.read_exact(&mut chunk[kept..end])?;
            hash.update(&chunk[kept..end]);
            left -= end - kept;
            text &= !chunk[..end].contains(&0);
            // Keep the start of a character that the next chunk continues.
            let checked = match std::str::from_utf8(&chunk[..end]) {
                Err(error) if error.error_len().is_none() => error.valid_up_to(),
                result => {
                    text &= result.is_ok();
                    end
                }
            };
            chunk.copy_within(checked..end, 0);
            kept = end - checked;
        }
        let mut end = [0];
        self.out.read_exact(&mut end)?;
        if end != *b"\n" || hex::encode(hash.finish().as_ref()) != id {
            return Err(INVALID.into());
        }
        Ok(text && kept == 0)
    }

    fn finish(mut self) -> io::Result<()> {
        drop(self.child.stdin.take());
        if !self.out.fill_buf()?.is_empty() || !self.child.wait()?.success() {
            return Err(INVALID.into());
        }
        Ok(())
    }
}

fn excluded(name: &str) -> bool {
    // All folder patterns are ASCII with at most one leading or trailing star.
    // Uppercase first so long s and sharp s also match the personal policy.
    let folded = name.to_uppercase().to_lowercase();
    let name = folded.as_str();
    EXCLUDES.split_ascii_whitespace().any(|pattern| {
        if let Some(prefix) = pattern.strip_suffix('*') {
            name.starts_with(prefix)
        } else if let Some(suffix) = pattern.strip_prefix('*') {
            name.ends_with(suffix)
        } else {
            name == pattern
        }
    }) || matches!(
        name,
        ".fyrr"
            | ".aws"
            | ".netrc"
            | ".npmrc"
            | ".pypirc"
            | ".docker"
            | ".git-credentials"
            | "credentials.json"
            | "secrets.json"
            | ".kube"
    )
}

// Trees contain NUL-delimited names and binary IDs of the repository's hash width.
fn field<'a>(input: &mut &'a [u8], delimiter: u8) -> io::Result<&'a [u8]> {
    let pos = input.iter().position(|&b| b == delimiter).ok_or(INVALID)?;
    let (value, rest) = input.split_at(pos);
    *input = &rest[1..];
    Ok(value)
}

/// No callbacks can publish. Only the producer holds the collected changes.
pub(super) fn scan(
    project: &Project,
    revision: &str,
    max_document: u64,
    mut stage: impl FnMut(&str, &str, &[u8]) -> io::Result<()>,
) -> io::Result<()> {
    let commit = oid(revision.as_bytes())?;
    let width = commit.len() / 2;
    let mut batch = Batch::start(project)?;
    let raw = batch.object(commit, "commit", 1 << 20)?;
    let tree = oid(field(&mut raw.as_slice(), b'\n')?
        .strip_prefix(b"tree ")
        .ok_or(INVALID)?)?;
    if tree.len() != commit.len() {
        return Err(INVALID.into());
    }
    let mut pending = vec![(String::new(), tree.to_owned())];
    let mut entries = MAX_ENTRIES;
    let mut remaining = MAX_BYTES;
    while let Some((prefix, tree)) = pending.pop() {
        let data = batch.object(&tree, "tree", MAX_TREE.min(remaining))?;
        remaining -= data.len();
        let mut rest = data.as_slice();
        let mut names = BTreeSet::new();
        while !rest.is_empty() {
            entries = entries.checked_sub(1).ok_or(INVALID)?;
            let mode = field(&mut rest, b' ')?;
            let name = field(&mut rest, 0)?;
            let (raw_id, tail) = rest.split_at_checked(width).ok_or(INVALID)?;
            rest = tail;
            if !matches!(
                mode,
                b"40000" | b"100644" | b"100755" | b"120000" | b"160000"
            ) || name.is_empty()
                || name.contains(&b'/')
                || !names.insert(name)
            {
                return Err(INVALID.into());
            }
            let Ok(name) = std::str::from_utf8(name) else {
                continue;
            };
            let path = format!("{prefix}{name}");
            if matches!(mode, b"120000" | b"160000")
                || (prefix.is_empty()
                    && name.eq_ignore_ascii_case("mcp")
                    && project.root.ends_with("fyrr"))
                || matches!(name, "." | "..")
                || name.contains(['\\', ':'])
                || name.ends_with('.')
                || name.trim() != name
                || check_id("root_id", &path).is_err()
                || excluded(name)
                || Path::new(&path.to_lowercase()).ends_with("fyrr/mcp")
                || project.root.join(&path).starts_with(&project.state)
            {
                continue;
            }
            let id = hex::encode(raw_id);
            if mode == b"40000" {
                pending.push((format!("{path}/"), id));
                continue;
            }
            let size = batch.header("info", &id, "blob")?;
            let large = size as u64 > max_document;
            let error = if large {
                io::ErrorKind::FileTooLarge
            } else {
                INVALID
            };
            remaining = remaining.checked_sub(size).ok_or(error)?;
            // Only text counts as a document. Skip a large binary object, but
            // verify it like any other.
            if large {
                if batch.is_text(&id, size)? {
                    return Err(error.into());
                }
                continue;
            }
            let bytes = batch.object(&id, "blob", size)?;
            if bytes.len() != size {
                return Err(INVALID.into());
            }
            // Empty and binary objects have no eligible text. The object itself
            // was still read and verified before applying the selection policy.
            if !bytes.is_empty() && !bytes.contains(&0) && std::str::from_utf8(&bytes).is_ok() {
                stage(&path, &id, &bytes)?;
            }
        }
    }
    batch.finish()
}
