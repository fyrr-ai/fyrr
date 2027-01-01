//! Private state for a Git repository and each of its linked worktrees.
use super::{Root, state_base};
use fyrr_core::exit;
use fyrr_core::limits::{Json, digest_json};
use fyrr_storage::{is_private_directory, private_directory};
use rustix::fs::{Access, access};
use std::env;
use std::fs::{self, File};
use std::io::{self, ErrorKind};
use std::os::unix::fs::MetadataExt;
use std::path::{Component, Path, PathBuf};
use std::process::{Command, ExitCode};

/// The current worktree and its private, user-owned state directory.
#[derive(Debug)]
pub struct Project {
    pub root: PathBuf,
    pub state: PathBuf,
    pub shared: PathBuf,
    pub worktree_id: String,
    /// Full symbolic ref, or None for a detached HEAD.
    pub branch: Option<String>,
    /// Full object ID, or None for an unborn branch.
    pub revision: Option<String>,
}

fn git(home: &Path, cwd: &Path, args: &[&str]) -> io::Result<String> {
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
    String::from_utf8(output.stdout).map_err(|_| ErrorKind::InvalidData.into())
}

fn owned(root: &Root) -> io::Result<()> {
    if !root.readable()
        || root.path.symlink_metadata()?.uid() != rustix::process::geteuid().as_raw()
    {
        return Err(ErrorKind::PermissionDenied.into());
    }
    Ok(())
}

fn worktree(home: &Path, cwd: &Path) -> io::Result<(Root, Root)> {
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
    let mut paths = paths.split_terminator('\n').map(Path::new);
    let root = paths
        .next()
        .and_then(Root::open)
        .ok_or(ErrorKind::InvalidInput)?;
    let common = paths
        .next()
        .and_then(Root::open)
        .ok_or(ErrorKind::InvalidInput)?;
    let admin = paths
        .next()
        .ok_or(ErrorKind::InvalidInput)?
        .canonicalize()?;
    if paths.next().is_some() {
        return Err(ErrorKind::InvalidInput.into());
    }
    owned(&root)?;
    owned(&common)?;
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
            return Err(ErrorKind::InvalidInput.into());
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

// Read the branch and object ID from the same registered worktree record.
// Other entries, including locked and prunable worktrees, are not our HEAD.
fn head(home: &Path, root: &Root, list: &str) -> io::Result<(Option<String>, Option<String>)> {
    let prefix = format!("worktree {}\0", root.path.display());
    let record = list
        .split("\0\0")
        .find_map(|entry| entry.strip_prefix(&prefix))
        .ok_or(ErrorKind::InvalidData)?;
    let mut fields = record.split('\0');
    let oid = fields
        .next()
        .and_then(|line| line.strip_prefix("HEAD "))
        .ok_or(ErrorKind::InvalidData)?;
    if !matches!(oid.len(), 40 | 64) || !oid.bytes().all(|c| c.is_ascii_hexdigit()) {
        return Err(ErrorKind::InvalidData.into());
    }
    let branch = match fields.next() {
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
        if commit.strip_suffix('\n') != Some(oid) {
            return Err(ErrorKind::InvalidData.into());
        }
        Some(oid.to_owned())
    };
    Ok((branch, revision))
}

fn registered(home: &Path, cwd: &Path, base: &Path) -> io::Result<String> {
    let list = git(home, cwd, &["worktree", "list", "--porcelain", "-z"])?;
    check_base(base, &list)?;
    Ok(list)
}

fn paths(list: &str) -> impl Iterator<Item = io::Result<&Path>> {
    list.split("\0\0").filter(|s| !s.is_empty()).map(|record| {
        let (path, _) = record
            .strip_prefix("worktree ")
            .and_then(|s| s.split_once('\0'))
            .ok_or(ErrorKind::InvalidData)?;
        Ok(Path::new(path))
    })
}

// Check the destination before creating even the missing parent directories.
// The state home may be reached through a symlink into the worktree.
fn check_base(base: &Path, worktrees: &str) -> io::Result<()> {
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
            let path = path?;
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

fn bind(binding: &Path, source: &Root, id: &str, create: bool) -> io::Result<PathBuf> {
    directory(binding, create)?;
    let lock = File::open(binding)?;
    lock.lock()?;
    let state = binding.join(id);
    for entry in fs::read_dir(binding)? {
        if entry?.path() != state {
            return Err(io::Error::other(
                "the Git repository or worktree has changed at this path",
            ));
        }
    }
    directory(&state, create)?;
    access(&state, Access::READ_OK | Access::WRITE_OK | Access::EXEC_OK)?;
    if create {
        // Staging contains only an empty identity directory. Never publish
        // old memory or an index found under an unfinished name.
        if fs::read_dir(&state)?.next().is_some() {
            return Err(ErrorKind::InvalidData.into());
        }
        lock.sync_all()?;
    }
    owned(source)?;
    Ok(state)
}

// Under the setup lock, publish both levels together. An interrupted mkdir
// leaves a private staging directory, never an ambiguous empty live slot.
fn reserve(projects: &Path, root: &Root, id: &str) -> io::Result<()> {
    let active = slot(projects, &root.path);
    if !active.try_exists()? {
        let pending = active.with_extension("pending");
        bind(&pending, root, id, true)?;
        fs::rename(pending, active)?;
        File::open(projects)?.sync_all()?;
    }
    Ok(())
}

fn tree_id(repository: &str, root: &Root) -> String {
    let id = digest_json(&(repository, root.id(false)), Json::Compact);
    id.trim_start_matches("sha256:").to_owned()
}

// Only the first explicit repository setup may reserve additional private
// bindings. Never infer consent from a missing directory on a read. Even an
// empty path slot (removed worktree state) must not be filled by another tree.
fn register_linked(
    home: &Path,
    projects: &Path,
    common: &Root,
    repository: &str,
    current: &Root,
    list: &str,
) -> io::Result<()> {
    for path in paths(list) {
        let path = path?;
        if path == current.path || !path.is_absolute() || home.starts_with(path) {
            continue;
        }
        // Git can list prunable, inaccessible and foreign checkouts. Do not
        // run Git there without checking the canonical root and its owner.
        let Some(peer) = Root::open(path) else {
            continue;
        };
        if peer.path != path || owned(&peer).is_err() {
            continue;
        }
        let Ok((root, other)) = worktree(home, path) else {
            continue;
        };
        if root != peer || other != *common || !matches!(head(home, &peer, list), Ok((_, Some(_))))
        {
            continue;
        }
        reserve(projects, &peer, &tree_id(repository, &peer))?;
    }
    Ok(())
}

fn resolve(create: bool) -> io::Result<Project> {
    let home = env::home_dir()
        .ok_or(ErrorKind::InvalidInput)?
        .canonicalize()?;
    let cwd = env::current_dir()?;
    let (root, common) = worktree(&home, &cwd).map_err(|_| {
        io::Error::other(
            "run in a readable Git worktree with Git on PATH. The root cannot be your home directory or its parent",
        )
    })?;
    let base = state_base(&home);
    if create {
        head(&home, &root, &registered(&home, &cwd, &base)?)?;
    }
    directory(&base, create)?;
    let base = base.canonicalize()?;
    let uid = rustix::process::geteuid().as_raw();
    let repository = digest_json(&(&common.path, uid, common.dev, common.ino), Json::Compact);
    let worktree_id = tree_id(&repository, &root);
    let repositories = base.join("repositories");
    let projects = base.join("projects");
    directory(&repositories, create)?;
    directory(&projects, create)?;
    let active = slot(&repositories, &common.path);
    let pending = active.with_extension("pending");
    let id = repository.trim_start_matches("sha256:");
    // Serialize explicit registrations. Reads require both published bindings
    // and never wait for the registration of an unrelated repository.
    let setup = create.then(|| File::open(&repositories)).transpose()?;
    if let Some(lock) = &setup {
        lock.lock()?;
        if worktree(&home, &cwd)? != (root.clone(), common.clone()) {
            return Err(ErrorKind::InvalidInput.into());
        }
    }
    let publish = if let Some(lock) = &setup
        && !active.try_exists()?
    {
        let list = registered(&home, &cwd, &base)?;
        head(&home, &root, &list)?;
        // Existing worktree bindings without a matching pending setup
        // indicate removed repository state, not a first initialization.
        if !pending.join(id).try_exists()? {
            for path in paths(&list) {
                if slot(&projects, path?).try_exists()? {
                    return Err(ErrorKind::InvalidInput.into());
                }
            }
        }
        bind(&pending, &common, id, true)?;
        lock.sync_all()?;
        register_linked(&home, &projects, &common, &repository, &root, &list)?;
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
        return Err(ErrorKind::InvalidInput.into());
    }
    let list = registered(&home, &cwd, &base)?;
    let (branch, revision) = head(&home, &root, &list)?;
    if let Some(lock) = publish {
        fs::rename(&pending, &active)?;
        lock.sync_all()?;
    }
    Ok(Project {
        root: root.path,
        state,
        shared: active.join(id),
        worktree_id,
        branch,
        revision,
    })
}

/// Revalidate the binding without initializing a missing project.
pub fn open() -> io::Result<Project> {
    resolve(false)
}

/// Prepare local state without starting a writer or changing client settings.
#[allow(clippy::print_stdout, clippy::print_stderr)]
pub fn init() -> ExitCode {
    match resolve(true) {
        Ok(_) => {
            println!(
                "Private repository and worktree state is ready. Learning is off. Setup does not index files or connect clients."
            );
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
