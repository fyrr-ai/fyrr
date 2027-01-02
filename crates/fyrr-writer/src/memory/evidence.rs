//! Reopen each local citation under the caller's OS identity, without following
//! links in the checkout. The revision is the content of that exact path, or of
//! one declaration in it. No citation path contains a colon, so the first one
//! always starts the declaration's name.
use crate::code::{Lost, declaration};
use fyrr_core::limits::digest;
use rustix::fs::{Mode, OFlags, open, openat};
use std::fs::File;
use std::io::Read;
use std::os::fd::OwnedFd;
use std::os::unix::fs::MetadataExt;
use std::path::Path;

const READ: OFlags = OFlags::RDONLY
    .union(OFlags::CLOEXEC)
    .union(OFlags::NOFOLLOW)
    .union(OFlags::NONBLOCK);

fn excluded(name: &str) -> bool {
    let name = name.to_ascii_lowercase();
    crate::folder::EXCLUDES
        .split_ascii_whitespace()
        .any(|pattern| match pattern.split_once('*') {
            Some((start, end)) => name.starts_with(start) && name.ends_with(end),
            None => name == pattern,
        })
}

/// The revision of each citation, or why a declaration has none. None if the list
/// is refused or a citation of a whole file cannot be read.
pub(super) fn revisions(root: &Path, refs: &[String]) -> Option<Vec<Result<String, Lost>>> {
    if refs.is_empty() || refs.len() > 16 {
        return None;
    }
    let root = directory(root)?;
    let mut remaining = 8 * 1024 * 1024u64;
    refs.iter()
        .map(|cited| match cited.split_once(':') {
            None => read(&root, cited, &mut remaining).map(|bytes| Ok(digest(&bytes))),
            Some((path, name)) => Some(
                read(&root, path, &mut remaining)
                    .ok_or(Lost::CannotCheck)
                    .and_then(|bytes| declaration(path, &bytes, name)),
            ),
        })
        .collect()
}

pub(crate) fn directory(path: &Path) -> Option<OwnedFd> {
    open(path, READ | OFlags::DIRECTORY, Mode::empty()).ok()
}

/// The content of a regular file, which counts towards `remaining`. None if the
/// path leads through a link, has another hard link or a private name.
pub(crate) fn read(root: &OwnedFd, path: &str, remaining: &mut u64) -> Option<Vec<u8>> {
    if path.contains('\\') || path.chars().any(char::is_control) {
        return None;
    }
    let mut dir = root;
    let mut child;
    let mut parts = path.split('/').peekable();
    while let Some(name) = parts.next() {
        if matches!(name, "" | "." | "..") || excluded(name) {
            return None;
        }
        if parts.peek().is_some() {
            child = openat(dir, name, READ | OFlags::DIRECTORY, Mode::empty()).ok()?;
            dir = &child;
            continue;
        }
        let file = File::from(openat(dir, name, READ, Mode::empty()).ok()?);
        let meta = file.metadata().ok()?;
        if !meta.is_file() || meta.nlink() != 1 || meta.len() > *remaining {
            return None;
        }
        let mut bytes = Vec::new();
        (&file).take(meta.len() + 1).read_to_end(&mut bytes).ok()?;
        let after = file.metadata().ok()?;
        if bytes.len() as u64 != meta.len()
            || (meta.ctime(), meta.ctime_nsec()) != (after.ctime(), after.ctime_nsec())
        {
            return None;
        }
        *remaining -= meta.len();
        return Some(bytes);
    }
    None
}
