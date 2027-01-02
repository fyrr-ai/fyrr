//! Private state for a Git repository and each of its linked worktrees.
use super::{Root, state_base};
use fyrr_core::exit;
use fyrr_core::limits::{Json, digest_json};
use fyrr_storage::{is_private_directory, private_directory};
use rustix::fs::{Access, access};
use std::env;
use std::ffi::OsStr;
use std::fs::{self, File};
use std::io::{self, ErrorKind};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::MetadataExt;
use std::path::{Component, Path, PathBuf};
use std::process::{Command, ExitCode};

mod clients;

/// The current worktree and its private, user-owned state directory.
#[derive(Debug)]
pub struct Project {
    pub root: PathBuf,
    /// State private to this worktree.
    pub state: PathBuf,
    /// Repository state shared with other verified worktrees.
    pub shared: PathBuf,
    pub worktree_id: String,
    /// Full symbolic ref, or None for a detached HEAD.
    pub branch: Option<String>,
    /// Full object ID, or None for an unborn branch.
    pub revision: Option<String>,
}

pub(crate) fn git(home: &Path, cwd: &Path, args: &[&str]) -> io::Result<Vec<u8>> {
    // Inherited GIT_DIR, GIT_WORK_TREE and configuration overrides must not
    // select another project's state. Never forward Git diagnostics to a client.
    let output = Command::new("git")
        .env_clear()
        .env("HOME", home)
        .env("PATH", env::var_os("PATH").unwrap_or_default())
        .env("GIT_NO_REPLACE_OBJECTS", "1")
        .env("GIT_NO_LAZY_FETCH", "1")
        .env("GIT_ALLOW_PROTOCOL", "")
        .env("GIT_OPTIONAL_LOCKS", "0")
        .arg("-C")
        .arg(cwd)
        .args(args)
        .output()?;
    if !output.status.success() {
        return Err(ErrorKind::InvalidInput.into());
    }
    Ok(output.stdout)
}

#[derive(Clone, Eq, PartialEq)]
struct Identity {
    path: PathBuf,
    key: String,
}

impl Identity {
    fn open(path: &Path) -> io::Result<Self> {
        let root = Root::open(path).ok_or(ErrorKind::InvalidInput)?;
        if !root.readable() {
            return Err(ErrorKind::PermissionDenied.into());
        }
        Self::identify(root)
    }

    fn identify(root: Root) -> io::Result<Self> {
        let meta = root.path.symlink_metadata()?;
        let uid = rustix::process::geteuid().as_raw();
        if meta.uid() != uid || (meta.dev(), meta.ino()) != (root.dev, root.ino) {
            return Err(ErrorKind::PermissionDenied.into());
        }
        // A delete and reclone can reuse both inodes immediately. A write
        // changes mtime, so it cannot identify a directory across sessions.
        let created = meta
            .created()
            .ok()
            .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
            .filter(|time| !time.is_zero())
            .ok_or_else(|| io::Error::other(
                "use a filesystem that reports directory creation times for the worktree and Git common directory",
            ))?;
        let key = digest_json(
            &(&root.path, uid, root.dev, root.ino, created),
            Json::Compact,
        );
        Ok(Self {
            path: root.path,
            key,
        })
    }

    fn verify(&self) -> io::Result<()> {
        if Self::open(&self.path)? != *self {
            return Err(changed());
        }
        Ok(())
    }
}

fn changed() -> io::Error {
    io::Error::other(
        "the Git repository or worktree has changed at this path. Restore it or choose a new path",
    )
}

fn worktree(home: &Path, cwd: &Path) -> io::Result<(Identity, Identity)> {
    let paths = git(
        home,
        cwd,
        &[
            "rev-parse",
            "--path-format=absolute",
            "--show-toplevel",
            "--git-common-dir",
            "--git-dir",
        ],
    )?;
    let paths = str::from_utf8(&paths)
        .map_err(|_| io::Error::other("use a worktree and Git directory with UTF-8 paths"))?;
    let mut paths = paths.split_terminator('\n').map(Path::new);
    let root = Identity::open(paths.next().ok_or(ErrorKind::InvalidInput)?)?;
    let common = Identity::open(paths.next().ok_or(ErrorKind::InvalidInput)?)?;
    let admin = paths
        .next()
        .ok_or(ErrorKind::InvalidInput)?
        .canonicalize()?;
    if paths.next().is_some() {
        return Err(ErrorKind::InvalidInput.into());
    }
    // A checkout's core.worktree must not point at a parent project.
    if !cwd.starts_with(&root.path) || home.starts_with(&root.path) {
        return Err(ErrorKind::InvalidInput.into());
    }
    for ancestor in cwd.ancestors().take_while(|p| *p != root.path) {
        if ancestor.join(".git").try_exists()? {
            return Err(ErrorKind::InvalidInput.into());
        }
    }
    let dot_git = root.path.join(".git");
    let meta = dot_git.symlink_metadata()?;
    if admin == common.path {
        if !meta.is_dir() || dot_git != admin {
            return Err(io::Error::other(
                "use a regular Git checkout or linked worktree. Submodules and --separate-git-dir are unsupported",
            ));
        }
    } else {
        // A copied .git file can point at a real linked worktree's admin
        // directory. Require Git's reverse link to name this checkout too.
        if !meta.is_file() || admin.parent() != Some(&common.path.join("worktrees")) {
            return Err(ErrorKind::InvalidInput.into());
        }
        let link = fs::read_to_string(admin.join("gitdir"))?;
        if admin.join(link.trim_end_matches('\n')).canonicalize()? != dot_git {
            return Err(ErrorKind::InvalidInput.into());
        }
    }
    Ok((root, common))
}

// Read only this worktree's HEAD as UTF-8. Git may also list paths and
// lock reasons containing arbitrary bytes in unrelated worktrees.
fn head(home: &Path, root: &Identity, list: &[u8]) -> io::Result<(Option<String>, Option<String>)> {
    let mut fields = list.split(|b| *b == 0);
    fields
        .find(|line| line.strip_prefix(b"worktree ") == Some(root.path.as_os_str().as_bytes()))
        .ok_or(ErrorKind::InvalidData)?;
    let mut fields = fields.map(|line| str::from_utf8(line).ok());
    let oid = fields
        .next()
        .flatten()
        .and_then(|line| line.strip_prefix("HEAD "))
        .ok_or(ErrorKind::InvalidData)?;
    if !matches!(oid.len(), 40 | 64) || !oid.bytes().all(|c| c.is_ascii_hexdigit()) {
        return Err(ErrorKind::InvalidData.into());
    }
    let branch = match fields.next().flatten() {
        Some("detached") => None,
        Some(line) if line.starts_with("branch refs/heads/") => {
            Some(line["branch ".len()..].to_owned())
        }
        _ => return Err(ErrorKind::InvalidData.into()),
    };
    let revision = if oid.bytes().all(|c| c == b'0') && branch.is_some() {
        None
    } else {
        // A ref alone does not prove that this clone has the commit.
        let commit = git(
            home,
            &root.path,
            &["rev-parse", "--verify", "HEAD^{commit}"],
        )
        .map_err(|_| io::Error::other("check that the HEAD commit is available locally"))?;
        if commit.strip_suffix(b"\n") != Some(oid.as_bytes()) {
            return Err(ErrorKind::InvalidData.into());
        }
        Some(oid.to_owned())
    };
    Ok((branch, revision))
}

fn registered(home: &Path, cwd: &Path, base: &Path) -> io::Result<Vec<u8>> {
    let list = git(home, cwd, &["worktree", "list", "--porcelain", "-z"]).map_err(|_| {
        io::Error::other(
            "check that Git 2.36 or newer is on PATH and git worktree list --porcelain -z works",
        )
    })?;
    check_base(base, &list)?;
    Ok(list)
}

fn paths(list: &[u8]) -> impl Iterator<Item = &Path> {
    list.split(|b| *b == 0)
        .filter_map(|line| line.strip_prefix(b"worktree "))
        .map(|path| Path::new(OsStr::from_bytes(path)))
}

// Check the destination before creating even the missing parent directories.
// The state home may be reached through a symlink into the worktree.
fn check_base(base: &Path, worktrees: &[u8]) -> io::Result<()> {
    if base.components().any(|c| c == Component::ParentDir) {
        return Err(ErrorKind::InvalidInput.into());
    }
    for ancestor in base.ancestors() {
        match ancestor.symlink_metadata() {
            Err(error) if error.kind() == ErrorKind::NotFound => continue,
            result => result?,
        };
        let existing = ancestor.canonicalize()?;
        for path in paths(worktrees) {
            if existing.starts_with(path) || (ancestor == base && path.starts_with(&existing)) {
                return Err(ErrorKind::InvalidInput.into());
            }
        }
        break;
    }
    Ok(())
}

fn directory(path: &Path, create: bool) -> io::Result<()> {
    if create {
        private_directory(path)
    } else if is_private_directory(&path.symlink_metadata()?) {
        Ok(())
    } else {
        Err(ErrorKind::InvalidInput.into())
    }
}

fn slot(parent: &Path, path: &Path) -> PathBuf {
    // Lock by path, independently of inode. A replacement at the same path
    // must not acquire either the old state or a second, silent binding.
    let key = digest_json(path, Json::Compact);
    parent.join(key.trim_start_matches("sha256:"))
}

// The open descriptor pins the inode even if the directory is unlinked
// while we wait. State storage need not support creation timestamps.
fn lock_directory(path: &Path) -> io::Result<File> {
    let lock = File::open(path)?;
    lock.lock()?;
    let meta = path.symlink_metadata()?;
    let locked = lock.metadata()?;
    if !is_private_directory(&meta) || (meta.dev(), meta.ino()) != (locked.dev(), locked.ino()) {
        return Err(ErrorKind::PermissionDenied.into());
    }
    Ok(lock)
}

/// Names a part of the private state that this process cannot write.
pub(crate) fn writable(path: &Path) -> io::Result<()> {
    access(path, Access::WRITE_OK).map_err(|error| {
        io::Error::other(format!(
            "cannot write to the private state {path:?}: {error}. \
             A sandbox can cause this. If you run in one, run this command outside it"
        ))
    })
}

fn bind(binding: &Path, source: &Identity, id: &str, create: bool) -> io::Result<PathBuf> {
    directory(binding, create)?;
    let lock = lock_directory(binding)?;
    source.verify()?;
    let state = binding.join(id);
    for entry in fs::read_dir(binding)? {
        if entry?.path() != state {
            return Err(changed());
        }
    }
    directory(&state, create)?;
    access(&state, Access::READ_OK | Access::EXEC_OK).map_err(|error| {
        io::Error::other(format!("cannot read the private state {state:?}: {error}"))
    })?;
    writable(&state)?;
    if create {
        // Staging contains only an empty identity directory. Never publish
        // old memory or an index found under an unfinished name.
        if fs::read_dir(&state)?.next().is_some() {
            return Err(ErrorKind::InvalidData.into());
        }
        lock.sync_all()?;
    }
    source.verify()?;
    Ok(state)
}

// Under the setup lock, publish both levels together. An interrupted mkdir
// leaves a private staging directory, never an ambiguous empty live slot.
fn reserve(projects: &Path, root: &Identity, id: &str) -> io::Result<()> {
    let active = slot(projects, &root.path);
    if !active.try_exists()? {
        let pending = active.with_extension("pending");
        bind(&pending, root, id, true)?;
        fs::rename(pending, active)?;
        File::open(projects)?.sync_all()?;
    }
    Ok(())
}

fn tree_id(repository: &str, root: &Identity) -> String {
    let id = digest_json(&(repository, &root.key), Json::Compact);
    id.trim_start_matches("sha256:").to_owned()
}

// Under the setup lock, an interrupted sibling registration can belong
// to an older checkout. Leave only well-formed foreign reservations alone.
// The current tree always goes through reserve and must match its binding.
fn foreign_reservation(projects: &Path, peer: &Identity, id: &str) -> io::Result<bool> {
    let pending = slot(projects, &peer.path).with_extension("pending");
    if !pending.try_exists()? {
        return Ok(false);
    }
    directory(&pending, false)?;
    let mut entries = fs::read_dir(&pending)?;
    let Some(entry) = entries.next().transpose()? else {
        return Ok(false);
    };
    let name = entry.file_name();
    if name == id {
        return Ok(false);
    }
    directory(&entry.path(), false)?;
    if name.len() != id.len()
        || !name.as_bytes().iter().all(u8::is_ascii_hexdigit)
        || entries.next().transpose()?.is_some()
        || fs::read_dir(entry.path())?.next().transpose()?.is_some()
    {
        return Err(ErrorKind::InvalidData.into());
    }
    Ok(true)
}

// Only the first explicit repository setup may reserve additional private
// bindings. Never infer consent from a missing directory on a read. Even an
// empty path slot (removed worktree state) must not be filled by another tree.
fn register_linked(
    home: &Path,
    projects: &Path,
    common: &Identity,
    current: &Identity,
    list: &[u8],
) -> io::Result<()> {
    for path in paths(list) {
        if path == current.path || !path.is_absolute() || home.starts_with(path) {
            continue;
        }
        // Git can list prunable, inaccessible and foreign checkouts. Do not
        // run Git there without checking the canonical root and its owner.
        let Ok(peer) = Identity::open(path) else {
            continue;
        };
        if peer.path != path {
            continue;
        }
        let Ok((root, other)) = worktree(home, path) else {
            continue;
        };
        if root != peer || other != *common || !matches!(head(home, &peer, list), Ok((_, Some(_))))
        {
            continue;
        }
        let id = tree_id(&common.key, &peer);
        if !foreign_reservation(projects, &peer, &id)? {
            reserve(projects, &peer, &id)?;
        }
    }
    Ok(())
}

fn resolve(create: bool) -> io::Result<Project> {
    let home = env::home_dir()
        .ok_or(ErrorKind::InvalidInput)?
        .canonicalize()?;
    let cwd = env::current_dir()?;
    let (root, common) = worktree(&home, &cwd).map_err(|error| {
        if error.kind() == ErrorKind::Other {
            return error;
        }
        io::Error::other(
            "run in a readable Git worktree with Git 2.36 or newer on PATH. The root cannot be your home directory or its parent",
        )
    })?;
    let base = state_base(&home);
    if create {
        head(&home, &root, &registered(&home, &cwd, &base)?)?;
    }
    directory(&base, create)?;
    let base = base.canonicalize()?;
    let repository = &common.key;
    let worktree_id = tree_id(repository, &root);
    let repositories = base.join("repositories");
    let projects = base.join("projects");
    directory(&repositories, create)?;
    directory(&projects, create)?;
    let active = slot(&repositories, &common.path);
    let pending = active.with_extension("pending");
    let id = repository.trim_start_matches("sha256:");
    // Serialize explicit registrations. Reads require both published bindings
    // and never wait for the registration of an unrelated repository.
    let setup = create.then(|| lock_directory(&repositories)).transpose()?;
    if create && worktree(&home, &cwd)? != (root.clone(), common.clone()) {
        return Err(changed());
    }
    let publish = if let Some(lock) = &setup
        && !active.try_exists()?
    {
        let list = registered(&home, &cwd, &base)?;
        head(&home, &root, &list)?;
        // Existing worktree bindings without a matching pending setup
        // indicate removed repository state, not a first initialization.
        if !pending.join(id).try_exists()? {
            for path in paths(&list).filter(|path| path.to_str().is_some()) {
                let binding = slot(&projects, path);
                if !binding.try_exists()? {
                    continue;
                }
                if path == root.path {
                    bind(&binding, &root, &worktree_id, false)?;
                } else {
                    // Even an unreadable directory can prove ownership of
                    // a surviving binding. A stale path alone cannot.
                    let Some(peer) =
                        Root::open(path).and_then(|root| Identity::identify(root).ok())
                    else {
                        continue;
                    };
                    if !binding.join(tree_id(repository, &peer)).try_exists()? {
                        continue;
                    }
                }
                return Err(io::Error::other(
                    "repository state is missing. Restore the original state before running init",
                ));
            }
        }
        bind(&pending, &common, id, true)?;
        lock.sync_all()?;
        register_linked(&home, &projects, &common, &root, &list)?;
        Some(lock)
    } else {
        bind(&active, &common, id, false)?;
        None
    };
    if create {
        reserve(&projects, &root, &worktree_id)?;
    }
    let state = bind(&slot(&projects, &root.path), &root, &worktree_id, false)?;
    // Either binding lock can block. Recheck Git's links after waiting.
    if env::current_dir()? != cwd || worktree(&home, &cwd)? != (root.clone(), common.clone()) {
        return Err(changed());
    }
    let list = registered(&home, &cwd, &base)?;
    let (branch, revision) = head(&home, &root, &list)?;
    if let Some(lock) = publish {
        fs::rename(&pending, &active)?;
        lock.sync_all()?;
    }
    let project = Project {
        root: root.path,
        state,
        shared: active.join(id),
        worktree_id,
        branch,
        revision,
    };
    let _ = crate::confirmed::expire_unasked(&project);
    Ok(project)
}

/// Revalidate the binding without initializing a missing project.
pub fn open() -> io::Result<Project> {
    resolve(false)
}

/// Prepare local state without starting a writer, then offer to connect the
/// installed clients. `yes` connects them without asking.
#[allow(clippy::print_stdout, clippy::print_stderr)]
pub fn init(yes: bool) -> ExitCode {
    match resolve(true) {
        Ok(project) => {
            let learning = match crate::confirmed::is_learning(&project) {
                Ok(true) => "Learning is on. `fyrr check --learn off` turns it off.",
                Ok(false) => "Learning is off.",
                Err(_) => {
                    "fyrr cannot tell whether learning is on, as its check store is in use or damaged."
                }
            };
            println!(
                "Private state is ready. Use `fyrr remember` and `fyrr recall` to share findings\n\
                 between the worktrees of this repository. Each finding lasts 24 hours.\n\
                 {learning} Setup does not index files."
            );
            clients::connect(yes, &project.root);
            ExitCode::SUCCESS
        }
        Err(error) => {
            if error.kind() == ErrorKind::Other {
                eprintln!("error: {error}");
            } else {
                eprintln!(
                    "error: check that your state directory is private, writable and outside the worktree"
                );
            }
            ExitCode::from(exit::CONFIG)
        }
    }
}
