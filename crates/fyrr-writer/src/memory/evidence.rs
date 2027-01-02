//! Reopen each local citation under the caller's OS identity, without following
//! links in the checkout. The revision is the content of that exact path.
use fyrr_core::limits::digest;
use rustix::fs::{Mode, OFlags, open, openat};
use std::fs::File;
use std::io::Read;
use std::os::unix::fs::MetadataExt;
use std::path::Path;

const READ: OFlags = OFlags::RDONLY
    .union(OFlags::CLOEXEC)
    .union(OFlags::NOFOLLOW)
    .union(OFlags::NONBLOCK);

pub(crate) fn excluded(name: &str) -> bool {
    let name = name.to_ascii_lowercase();
    crate::folder::EXCLUDES
        .split_ascii_whitespace()
        .any(|pattern| match pattern.split_once('*') {
            Some((start, end)) => name.starts_with(start) && name.ends_with(end),
            None => name == pattern,
        })
}

pub(super) fn revisions(root: &Path, refs: &[String]) -> Option<Vec<String>> {
    if refs.is_empty() || refs.len() > 16 {
        return None;
    }
    let root = open(root, READ | OFlags::DIRECTORY, Mode::empty()).ok()?;
    let mut remaining = 8 * 1024 * 1024u64;
    let mut revisions = Vec::new();
    for path in refs {
        if path.contains([':', '\\']) || path.chars().any(char::is_control) {
            return None;
        }
        let mut dir = &root;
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
            if !meta.is_file() || meta.nlink() != 1 || meta.len() > remaining {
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
            remaining -= meta.len();
            revisions.push(digest(&bytes));
        }
    }
    Some(revisions)
}
