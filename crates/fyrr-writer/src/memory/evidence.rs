//! Reopen each local citation under the caller's OS identity, without following
//! links in the checkout. The revision is the content of that exact path, or of
//! one declaration in it. No citation path contains a colon, so the first one
//! always starts the declaration's name.
use crate::code::{Lost, declaration};
use crate::project::{Project, git};
use fyrr_core::limits::digest;
use rustix::fs::{AtFlags, Mode, OFlags, open, openat, statat};
use rustix::io::Errno;
use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::io::{ErrorKind, Read};
use std::os::fd::OwnedFd;
use std::os::unix::fs::MetadataExt;
use std::path::Path;

/// What one check reads at most.
const MAX_BYTES: u64 = 8 * 1024 * 1024;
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
    let root = open(root, READ | OFlags::DIRECTORY, Mode::empty()).ok()?;
    let mut remaining = MAX_BYTES;
    refs.iter()
        .map(|cited| match cited.split_once(':') {
            None => read(&root, cited, &mut remaining).map(|bytes| Ok(digest(&bytes))),
            Some((path, name)) => Some(
                read(&root, path, &mut remaining)
                    .ok_or_else(|| match statat(&root, path, AtFlags::SYMLINK_NOFOLLOW) {
                        Err(Errno::NOENT) => Lost::NoFile,
                        _ => Lost::CannotCheck,
                    })
                    .and_then(|bytes| declaration(path, &bytes, name)),
            ),
        })
        .collect()
}

/// Finds declarations that are gone from their files. Git runs at most once for all
/// findings of a batch, and only when the first declaration is gone.
pub(super) struct Search {
    /// What the batch cites: the words in all names and the patterns of all files.
    words: BTreeSet<String>,
    patterns: BTreeSet<String>,
    /// The words that Git found in each file. None inside if the search failed.
    files: Option<Option<BTreeMap<String, BTreeSet<String>>>>,
    /// The files that differ from each commit. None if Git cannot compare them.
    changed: BTreeMap<String, Option<BTreeSet<String>>>,
    /// How many files one reply can still parse.
    left: usize,
}

impl Search {
    pub(super) const fn new() -> Self {
        Self {
            words: BTreeSet::new(),
            patterns: BTreeSet::new(),
            files: None,
            changed: BTreeMap::new(),
            left: 64,
        }
    }

    pub(super) fn batch<'a>(&mut self, refs: impl Iterator<Item = &'a String>) {
        *self = Self {
            left: self.left,
            ..Self::new()
        };
        for (path, name) in refs.filter_map(|cited| cited.split_once(':')) {
            self.words.extend(words(name).map(str::to_owned));
            self.patterns.insert(format!("*.{}", kind(path).2));
        }
    }

    /// The only new place with this content, as a citation. A file that declared the
    /// name already when the finding was saved has a function of its own, even if its
    /// text is the same.
    pub(super) fn find(
        &mut self,
        project: &Project,
        cited: &str,
        hash: &str,
        saved_at: &BTreeSet<&str>,
    ) -> Result<String, Lost> {
        let (path, name) = cited.split_once(':').ok_or(Lost::CannotCheck)?;
        if self.left == 0 {
            return Err(Lost::CannotCheck);
        }
        let files = self
            .files
            .get_or_insert_with(|| grep(project, &self.words, &self.patterns))
            .as_ref()
            .ok_or(Lost::CannotCheck)?;
        let mut candidates: Vec<_> = files
            .iter()
            .filter(|(file, found)| {
                kind(file) == kind(path) && words(name).all(|word| found.contains(word))
            })
            .map(|(file, _)| file)
            .collect();
        // A file with the same content as then is not a new place. No need to parse it.
        for revision in saved_at {
            let changed = self
                .changed
                .entry((*revision).to_owned())
                .or_insert_with(|| changed(project, revision, &self.patterns))
                .as_ref()
                .ok_or(Lost::CannotCheck)?;
            candidates.retain(|file| changed.contains(*file));
        }
        // Without a candidate, count the search itself.
        let cost = candidates.len().max(1);
        if cost > self.left.min(16) {
            return Err(Lost::CannotCheck);
        }
        self.left -= cost;
        let root = open(&project.root, READ | OFlags::DIRECTORY, Mode::empty())
            .map_err(|_| Lost::CannotCheck)?;
        let mut remaining = MAX_BYTES;
        let mut places = Vec::new();
        for file in candidates {
            let bytes = read(&root, file, &mut remaining).ok_or(Lost::CannotCheck)?;
            match declaration(file, &bytes, name) {
                Ok(found) if found == hash => {}
                Ok(_) | Err(Lost::Removed) => continue,
                Err(why) => return Err(why),
            }
            let mut old = false;
            for revision in saved_at {
                old |= declared(project, revision, file, name).ok_or(Lost::CannotCheck)?;
            }
            if !old {
                places.push(format!("{file}:{name}"));
            }
        }
        match places.pop() {
            None => Err(Lost::Removed),
            Some(place) if places.is_empty() => Ok(place),
            Some(_) => Err(Lost::SeveralCopies),
        }
    }
}

/// The words in a name, without the mark of a raw Rust name such as `r#type`.
fn words(name: &str) -> impl Iterator<Item = &str> {
    name.split("r#")
        .flat_map(|part| part.split(|c: char| c != '_' && !c.is_alphanumeric()))
        .filter(|word| !word.is_empty())
}

/// What must stay the same when a declaration moves: the extension, and in Go also the
/// directory, which is the package, and the end of a name such as `pay_linux.go` or
/// `pay_test.go`, which says when the file is built.
fn kind(path: &str) -> (&str, &str, &str) {
    let (stem, extension) = path.rsplit_once('.').unwrap_or((path, ""));
    if extension != "go" {
        return ("", "", extension);
    }
    let (directory, stem) = stem.rsplit_once('/').unwrap_or(("", stem));
    let build = stem.split_once('_').map_or("", |(_, build)| build);
    (directory, build, extension)
}

/// Which of the words each tracked file has in this worktree.
fn grep(
    project: &Project,
    words: &BTreeSet<String>,
    patterns: &BTreeSet<String>,
) -> Option<BTreeMap<String, BTreeSet<String>>> {
    let words: Vec<_> = words.iter().map(String::as_str).collect();
    let words = format!("({})", words.join("|"));
    let mut args = vec![
        "-c",
        "core.fsmonitor=false",
        "grep",
        "--no-color",
        "--no-line-number",
        "--no-column",
        "--no-recurse-submodules",
        "--text",
        "--null",
        "--only-matching",
        "--word-regexp",
        "--extended-regexp",
        "-e",
        &words,
        "--",
    ];
    args.extend(patterns.iter().map(String::as_str));
    let found = match run(project, &args) {
        Err(error) if error.kind() == ErrorKind::NotFound => Vec::new(),
        found => found.ok()?,
    };
    let mut files = BTreeMap::<&str, BTreeSet<String>>::new();
    // A file name that is not UTF-8 cannot be read later, which withholds the finding.
    let found = String::from_utf8_lossy(&found);
    let mut rest = &*found;
    while let Some((file, after)) = rest.split_once('\0') {
        let (word, after) = after.split_once('\n')?;
        rest = after;
        let words = files.entry(file).or_default();
        if !words.contains(word) {
            words.insert(word.to_owned());
        }
    }
    let files = files.into_iter();
    Some(
        files
            .map(|(file, words)| (file.to_owned(), words))
            .collect(),
    )
}

/// The tracked files that differ between a commit and this worktree. Git compares no
/// content here, so a file with a new modification time can be among them.
fn changed(
    project: &Project,
    revision: &str,
    patterns: &BTreeSet<String>,
) -> Option<BTreeSet<String>> {
    let mut args = vec!["-c", "core.fsmonitor=false", "diff-index"];
    args.extend(["--name-only", "--no-renames", "-z", revision, "--"]);
    args.extend(patterns.iter().map(String::as_str));
    let files = run(project, &args).ok()?;
    let files = String::from_utf8_lossy(&files);
    Some(files.split_terminator('\0').map(str::to_owned).collect())
}

/// Whether the file declared this name in a commit, with any content.
fn declared(project: &Project, revision: &str, file: &str, name: &str) -> Option<bool> {
    let args = ["--literal-pathspecs", "ls-tree", "-z", revision, "--", file];
    let entry = String::from_utf8(run(project, &args).ok()?).ok()?;
    if entry.is_empty() {
        return Some(false);
    }
    let blob = entry.split(['\t', ' ']).nth(2)?;
    let bytes = run(project, &["cat-file", "blob", blob]).ok()?;
    match declaration(file, &bytes, name) {
        Ok(_) => Some(true),
        Err(Lost::Removed) => Some(false),
        Err(_) => None,
    }
}

fn run(project: &Project, args: &[&str]) -> std::io::Result<Vec<u8>> {
    let home = std::env::home_dir().unwrap_or_default();
    git(&home, &project.root, args)
}

fn read(root: &OwnedFd, path: &str, remaining: &mut u64) -> Option<Vec<u8>> {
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
