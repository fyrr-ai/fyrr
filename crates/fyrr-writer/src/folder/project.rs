//! Private state for a Git repository and each of its linked worktrees.
use super::{Root, state_base};
use fyrr_core::exit;
use fyrr_core::limits::{Json, digest_json};
use fyrr_storage::{is_private_directory, private_directory};
use rustix::fs::{Access, access};
use std::env;
use std::ffi::OsStr;
use std::fs::{self, File};
use std::io::{self, ErrorKind, IsTerminal, Write};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::MetadataExt;
use std::path::{Component, Path, PathBuf};
use std::process::{Command, ExitCode};

mod clients;
mod remove;
mod server;
pub use remove::remove;
pub use server::server_address;

/// The current worktree and the private state of its repository.
#[derive(Debug)]
pub struct Project {
    pub root: PathBuf,
    /// State of this setup, shared with the other verified worktrees.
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
    // Named by path, independently of inode. A replacement at the same path
    // must not acquire either the old state or a second, silent setup.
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

/// The paths in a private directory, or none if it is missing.
fn children(path: &Path) -> io::Result<Vec<PathBuf>> {
    match path.symlink_metadata() {
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(Vec::new()),
        result => result?,
    };
    directory(path, false)?;
    fs::read_dir(path)?.map(|entry| Ok(entry?.path())).collect()
}

const PENDING: &str = "pending";

/// The directory of the current setup, if there is one. Its random name keeps
/// processes and files of an earlier setup out: they know another path, and the
/// stores are bound to theirs.
fn current(active: &Path, id: &str) -> io::Result<Option<PathBuf>> {
    if children(active)?.iter().any(|path| !path.ends_with(id)) {
        return Err(changed());
    }
    let mut setups = children(&active.join(id))?;
    setups.retain(|path| !path.ends_with(PENDING));
    if setups.len() > 1 || setups.iter().any(|path| directory(path, false).is_err()) {
        return Err(io::Error::other(
            "the private state is damaged or from an earlier build. Run `fyrr init --remove`, which deletes its findings, then `fyrr init`",
        ));
    }
    Ok(setups.pop())
}

/// The directory of a repository, by its path and then by its identity.
fn place<'a>(common: &'a Identity, base: &Path) -> (PathBuf, &'a str) {
    let active = slot(&base.join("repositories"), &common.path);
    (active, common.key.trim_start_matches("sha256:"))
}

fn tree_id(repository: &str, root: &Identity) -> String {
    let id = digest_json(&(repository, &root.key), Json::Compact);
    id.trim_start_matches("sha256:").to_owned()
}

// Only the first explicit repository setup also covers the other worktrees.
fn register_linked(home: &Path, shared: &Path, common: &Identity, list: &[u8]) -> io::Result<()> {
    for path in paths(list) {
        if !path.is_absolute() || home.starts_with(path) {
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
        directory(&shared.join(tree_id(&common.key, &peer)), true)?;
    }
    Ok(())
}

/// The home and current directory, the worktree and the Git common directory.
fn here() -> io::Result<(PathBuf, PathBuf, Identity, Identity)> {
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
    Ok((home, cwd, root, common))
}

fn resolve(create: bool) -> io::Result<Project> {
    let (home, cwd, root, common) = here()?;
    let base = state_base(&home);
    if create {
        head(&home, &root, &registered(&home, &cwd, &base)?)?;
    }
    directory(&base, create)?;
    let base = base.canonicalize()?;
    let worktree_id = tree_id(&common.key, &root);
    let repositories = base.join("repositories");
    directory(&repositories, create)?;
    let (active, id) = place(&common, &base);
    // Serialize setups and removals. Reads never wait for them.
    let lock = create.then(|| lock_directory(&repositories)).transpose()?;
    if create && worktree(&home, &cwd)? != (root.clone(), common.clone()) {
        return Err(changed());
    }
    let setup = current(&active, id)?;
    let staged = active.join(id).join(PENDING);
    let shared = match &setup {
        Some(setup) => setup,
        None if create => {
            remove::finish(&active)?;
            // An interrupted setup holds only empty directories. Never publish
            // old memory found under an unfinished name.
            for record in children(&staged)? {
                fs::remove_dir(record)?;
            }
            directory(&staged, true)?;
            register_linked(&home, &staged, &common, &registered(&home, &cwd, &base)?)?;
            &staged
        }
        None => return Err(ErrorKind::NotFound.into()),
    };
    // Each worktree has a directory in the setup.
    directory(&shared.join(&worktree_id), create)?;
    access(shared, Access::READ_OK | Access::EXEC_OK).map_err(|error| {
        io::Error::other(format!("cannot read the private state {shared:?}: {error}"))
    })?;
    writable(shared)?;
    // The lock can block. Recheck Git's links after waiting.
    if env::current_dir()? != cwd || worktree(&home, &cwd)? != (root.clone(), common.clone()) {
        return Err(changed());
    }
    let list = registered(&home, &cwd, &base)?;
    let (branch, revision) = head(&home, &root, &list)?;
    let shared = if let Some(setup) = setup {
        setup
    } else {
        let name = crate::random_hex_16().map_err(io::Error::other)?;
        let setup = staged.with_file_name(name);
        fs::rename(&staged, &setup)?;
        setup
    };
    if lock.is_some() {
        for path in shared.ancestors().take(4) {
            File::open(path)?.sync_all()?;
        }
    }
    Ok(Project {
        root: root.path,
        shared,
        worktree_id,
        branch,
        revision,
    })
}

/// Revalidate the setup without initializing a missing one.
pub fn open() -> io::Result<Project> {
    resolve(false)
}

/// Whether the person agrees, which `yes` answers in advance. None if nobody can
/// be asked.
#[allow(clippy::print_stdout)]
fn ask(question: &str, yes: bool) -> Option<bool> {
    if yes {
        return Some(true);
    }
    if !io::stdin().is_terminal() || !io::stdout().is_terminal() {
        return None;
    }
    print!("{question} [y/N] ");
    let mut answer = String::new();
    let _ = io::stdout().flush();
    // Ctrl-D leaves the cursor behind the question.
    if matches!(io::stdin().read_line(&mut answer), Ok(0)) {
        println!();
    }
    Some(matches!(answer.trim().to_lowercase().as_str(), "y" | "yes"))
}

#[allow(clippy::print_stderr)]
fn refused(error: &io::Error) -> ExitCode {
    if error.kind() == ErrorKind::Other {
        eprintln!("error: {error}");
    } else {
        eprintln!(
            "error: check that your state directory is private, writable and outside the worktree"
        );
    }
    ExitCode::from(exit::CONFIG)
}

/// Prepare local state without starting a writer, then offer to connect the
/// installed clients. `yes` connects them without asking. With the address of a
/// team server it also works outside a repository, and connects them to it.
#[allow(clippy::print_stdout, clippy::print_stderr)]
pub fn init(yes: bool, server: Option<&str>) -> ExitCode {
    // Nothing changes before the server has answered.
    let server = match server.map(server::check).transpose() {
        Ok(server) => server,
        Err(error) => {
            eprintln!("error: {error}");
            return ExitCode::from(exit::FAILURE);
        }
    };
    match resolve(true) {
        Ok(project) => {
            println!(
                "Private state is ready. Use `fyrr remember` and `fyrr recall` to share findings\n\
                 between the worktrees of this repository. Each finding lasts 24 hours.\n\
                 Setup does not index files."
            );
            ExitCode::from(clients::connect(yes, Some(&project.root), server.as_ref()))
        }
        // The team server needs no repository.
        Err(error) if server.is_some() => {
            let code = if here().is_err() {
                println!(
                    "This folder is not a Git worktree that fyrr can use, so there are no private\n\
                     findings here. To get them, run `fyrr init` in a repository."
                );
                0
            } else {
                let _ = refused(&error);
                exit::CONFIG
            };
            ExitCode::from(clients::connect(yes, None, server.as_ref()).max(code))
        }
        Err(error) => refused(&error),
    }
}
