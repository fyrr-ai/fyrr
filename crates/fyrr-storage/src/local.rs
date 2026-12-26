//! Single-host storage in a local directory (`storage.uri = "file:///…"`).
//!
//! `object_store`'s `LocalFileSystem` publishes writes atomically but has no
//! compare-and-swap (`PutMode::Update`), and its e-tag (inode, modification
//! time in microseconds, size) can repeat: an inode freed by a replacement is
//! reused, and a same-size rewrite may land in the same timestamp tick.
//! [`LocalStore`] adds what fyrr's coordination needs on top of it:
//!
//! - each write gets a tag of 128 random bits from the operating system,
//!   stored as an xattr on its staging inode before publication. A tag never
//!   depends on timestamps, inode numbers or content, so a rewrite of the
//!   same bytes and an object created again after a delete get new ones;
//! - an object and its tag are flushed on a staging inode before the object
//!   gets its name. A create publishes with `renameat2(RENAME_NOREPLACE)`,
//!   which is atomic and needs no lock. After the publication the writer
//!   flushes the object's directory, and only then acknowledges. A crash
//!   leaves the old object or the new one, each complete;
//! - a write that replaces or removes an object locks that object: an
//!   exclusive `flock` on the inode the name currently means, then a check
//!   that the name still means it. If not, someone replaced the object and
//!   the writer starts over with the new inode. Every move of a name away
//!   from an inode needs that inode's lock, so two writers cannot both
//!   compare the same tag and publish. Only the comparison and the `rename`
//!   or `unlink` happen under the lock; nothing is flushed there. Writes to
//!   different objects never wait for each other;
//! - `flock` cannot be revoked, and a waiter cannot tell a stopped holder
//!   from a slow one. A writer therefore polls for an object's lock for at
//!   most [`LOCK_WAIT`] and then fails without writing. A process stopped
//!   inside that short section blocks later replacements and removals of
//!   that one object; creates and all other objects proceed;
//! - a reader can see an object before its writer flushed the directory.
//!   Whoever publishes a reference to something it only observed makes it
//!   durable first: a create that finds its object present flushes it before
//!   reporting so, and [`LocalStore::persist_control`] covers the rest.
//!   Native files are persisted explicitly before the contracts that
//!   reference them;
//!
//! - each write stages its bytes in its own file under
//!   `.fyrr-storage.stage.d/` and holds an exclusive `flock` on it while the
//!   name exists. A staging file nobody locks belongs to a dead writer; the
//!   first mutation of a store handle, every delete outside a cleanup batch
//!   and the end of a batch remove such files, so a killed writer cannot
//!   leave unlisted data through a purge. A stopped writer keeps its lock
//!   and its file.
//!
//! - every object is reached by walking from the held root descriptor, one
//!   `openat` per directory with `O_NOFOLLOW`, and is then read, published or
//!   removed relative to its parent descriptor. A symlink or a replaced
//!   directory cannot redirect an operation outside the root between a check
//!   and its use. Listings find names with `LocalFileSystem` and re-read each
//!   one this way.
//!
//! Reads take no lock. The locks are advisory and local to one kernel, so
//! the directory must not be shared between hosts; network file systems are
//! refused where `statfs` names them.
//!
//! Object paths are absolute paths without their leading `/`, as Lance names
//! the files of a local dataset, so the two agree on every path the way S3
//! keys do.

use futures::stream::{self, BoxStream, StreamExt, TryStreamExt};
use fyrr_core::layout::NamespaceLayout;
#[cfg(feature = "writer-support")]
use object_store::PutMode;
use object_store::local::LocalFileSystem;
use object_store::path::Path;
use object_store::{
    CopyOptions, Error, GetOptions, GetResult, GetResultPayload, ListResult, MultipartUpload,
    ObjectMeta, ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult, Result,
};
use rustix::fs::{Mode, OFlags};
use std::fs::{File, Metadata};
#[cfg(feature = "writer-support")]
use std::io::Write;
use std::io::{ErrorKind, Read};
use std::os::unix::fs::MetadataExt;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

const VERSION: &str = "user.fyrr.version";
#[cfg(target_os = "macos")]
const MISSING_VERSION: rustix::io::Errno = rustix::io::Errno::NOATTR;
#[cfg(not(target_os = "macos"))]
const MISSING_VERSION: rustix::io::Errno = rustix::io::Errno::NODATA;

const STORE: &str = "fyrr local storage";
/// The deletes of one `delete_stream` in flight at once, each on its own
/// blocking thread: the writer's `io::CONCURRENCY`, so a stream is no slower
/// than the futures it replaced.
#[cfg(feature = "writer-support")]
const DELETE_CONCURRENCY: usize = 8;

/// The error of opening a root that holds a marker of an earlier release.
#[derive(Debug)]
pub(super) struct OldRoot;
impl std::fmt::Display for OldRoot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("storage root of an earlier release")
    }
}
impl std::error::Error for OldRoot {}
/// Files that releases before 0.2.0 kept in the root, which they serialized
/// writes through. A root with one is refused with [`OldRoot`]; a root where
/// they cannot be checked for is refused with the error of the check.
const OLD_ROOT_FILES: [&str; 2] = [".fyrr-storage.lock", ".fyrr-storage.stage"];
/// The staging directory, outside all namespaces: one file per write in
/// progress, named by the write's tag and locked by its writer.
const STAGES: &str = ".fyrr-storage.stage.d";
/// How long a mutation polls for a `flock` before it fails without writing.
/// Nothing is flushed under a lock, so a live holder is done in far less.
/// Only time spent waiting for a lock counts; a slow system call does not.
#[cfg(feature = "writer-support")]
const LOCK_WAIT: std::time::Duration = std::time::Duration::from_secs(5);
/// How often a mutation starts over because the object changed under it.
/// Each new start means another writer got through, so this only ends a
/// writer that could otherwise lose to others indefinitely.
#[cfg(feature = "writer-support")]
const ATTEMPTS: usize = 64;
/// How many directories a cleanup batch holds open before it flushes them,
/// so a batch over many directories stays within the descriptor limit.
#[cfg(feature = "writer-support")]
const CLEANUP_DIRECTORIES: usize = 256;
/// `statfs` types of network and remote file systems, whose `flock`, rename
/// and timestamps do not give single-host guarantees: NFS, SMB, CIFS, SMB2,
/// AFS, Ceph and 9p.
#[cfg(not(target_os = "macos"))]
const REMOTE_FILE_SYSTEMS: [u64; 7] = [
    0x6969,
    0x517b,
    0xff53_4d42,
    0xfe53_4d42,
    0x5346_414f,
    0x00c3_6400,
    0x0102_1997,
];

/// The open namespace directory and the first name of the next page.
#[cfg(feature = "writer-support")]
type NamespaceCursor = (rustix::fs::Dir, String);

/// The object store of a `file://` storage root.
#[derive(Debug, Clone)]
pub(super) struct LocalStore {
    inner: Arc<LocalFileSystem>,
    root: Path,
    root_path: PathBuf,
    directory: Arc<File>,
    root_identity: (u64, u64),
    #[cfg(feature = "writer-support")]
    cleanup_directories: Option<Arc<std::sync::Mutex<std::collections::BTreeMap<PathBuf, File>>>>,
    /// Whether this handle already removed abandoned staging files.
    #[cfg(feature = "writer-support")]
    reaped: Arc<std::sync::atomic::AtomicBool>,
}

/// The lock on an object: an exclusive `flock` on the inode its name means.
/// Dropping it releases the lock.
#[cfg(feature = "writer-support")]
#[derive(Debug)]
struct Key {
    file: File,
    #[cfg(feature = "test-store")]
    path: PathBuf,
}

#[cfg(feature = "writer-support")]
impl Drop for Key {
    fn drop(&mut self) {
        #[cfg(feature = "test-store")]
        let _ = point(Point::Unlocked, &self.path);
    }
}

/// A write's staging file. The writer's `flock` on `file` marks it as live.
#[cfg(feature = "writer-support")]
#[derive(Debug)]
struct Stage {
    directory: Directory,
    name: String,
    file: File,
    path: PathBuf,
    tag: u128,
}

impl std::fmt::Display for LocalStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(STORE)
    }
}

/// A directory at or below the storage root, opened by walking from the held
/// root descriptor. `path` only names it in errors and the test recorder.
#[derive(Debug)]
struct Directory {
    file: File,
    path: PathBuf,
}

impl Directory {
    #[cfg(feature = "writer-support")]
    fn sync(&self) -> std::io::Result<()> {
        sync_file(&self.file, &self.path)
    }

    /// The entry `name` without following it, or `None` when it is missing.
    fn entry(&self, name: &str) -> std::io::Result<Option<rustix::fs::Stat>> {
        match rustix::fs::statat(&self.file, name, rustix::fs::AtFlags::SYMLINK_NOFOLLOW) {
            Ok(entry) => Ok(Some(entry)),
            Err(rustix::io::Errno::NOENT) => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    /// Opens the regular file `name` for reading; a symlink is refused.
    fn object(&self, name: &str) -> std::io::Result<(File, Metadata)> {
        let file = File::from(rustix::fs::openat(
            &self.file,
            name,
            OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
            Mode::empty(),
        )?);
        let metadata = file.metadata()?;
        if !metadata.is_file() {
            return Err(std::io::Error::other("not a regular file"));
        }
        Ok((file, metadata))
    }

    #[cfg(feature = "writer-support")]
    fn unlink(&self, name: &str) -> std::io::Result<()> {
        Ok(rustix::fs::unlinkat(
            &self.file,
            name,
            rustix::fs::AtFlags::empty(),
        )?)
    }
}

/// Where an object lives: its directories from the root down to its parent,
/// each opened from the one above without following symlinks, and its name.
/// Every operation on the object goes through the parent descriptor, so no
/// path is resolved again between a check and its use.
#[derive(Debug)]
struct Place {
    chain: Vec<Directory>,
    /// The names of `chain` below the root.
    #[cfg(feature = "writer-support")]
    names: Vec<String>,
    name: String,
    path: PathBuf,
}

impl Place {
    fn parent(&self) -> &Directory {
        self.chain.last().expect("the chain starts at the root")
    }
}

fn is_symlink(entry: &rustix::fs::Stat) -> bool {
    rustix::fs::FileType::from_raw_mode(entry.st_mode) == rustix::fs::FileType::Symlink
}

fn namespace_entry<'a>(
    dir: &rustix::fs::Dir,
    entry: &'a rustix::fs::DirEntry,
    prefix: &str,
) -> std::io::Result<Option<&'a str>> {
    use rustix::fs::{AtFlags, FileType, statat};
    let Ok(name) = entry.file_name().to_str() else {
        return Ok(None);
    };
    if !name.starts_with(prefix) || !fyrr_core::config::is_namespace_name(name) {
        return Ok(None);
    }
    match entry.file_type() {
        FileType::Directory => Ok(Some(name)),
        FileType::Unknown => match statat(dir.fd()?, name, AtFlags::SYMLINK_NOFOLLOW) {
            Ok(stat) => Ok(is_directory(&stat).then_some(name)),
            Err(rustix::io::Errno::NOENT) => Ok(None),
            Err(error) => Err(error.into()),
        },
        _ => Ok(None),
    }
}

fn is_directory(entry: &rustix::fs::Stat) -> bool {
    rustix::fs::FileType::from_raw_mode(entry.st_mode) == rustix::fs::FileType::Directory
}

#[cfg(feature = "writer-support")]
fn is_regular(entry: &rustix::fs::Stat) -> bool {
    rustix::fs::FileType::from_raw_mode(entry.st_mode) == rustix::fs::FileType::RegularFile
}

impl LocalStore {
    /// Opens `root`. With `writer-support`, creates it private (0700) when missing;
    /// in reader-only builds, requires it to already exist. An existing root must be
    /// a directory owned by this user with no group or other access, not a symlink,
    /// and not on a network file system.
    pub(super) fn open(root: &std::path::Path) -> std::io::Result<Self> {
        Self::open_with(root, true)
    }

    pub(super) fn open_with(root: &std::path::Path, create: bool) -> std::io::Result<Self> {
        if !root.is_absolute() {
            return Err(std::io::Error::other("storage root must be absolute"));
        }
        for ancestor in root.ancestors() {
            match std::fs::symlink_metadata(ancestor) {
                Ok(meta) if meta.file_type().is_symlink() => {
                    return Err(std::io::Error::other("symlink in storage root"));
                }
                Ok(_) => {}
                Err(error) if error.kind() == ErrorKind::NotFound => {}
                Err(error) => return Err(error),
            }
        }
        if cfg!(feature = "writer-support") && create {
            private_directory(root)?;
        } else {
            verify_existing_private_directory(root)?;
        }
        let fs = rustix::fs::statfs(root)?;
        // Darwin reports locality directly, including for unfamiliar file systems.
        #[cfg(target_os = "macos")]
        let remote = fs.f_flags & libc::MNT_LOCAL as u32 == 0;
        #[cfg(not(target_os = "macos"))]
        let remote = REMOTE_FILE_SYSTEMS.contains(&((fs.f_type as u64) & 0xffff_ffff));
        if remote {
            return Err(std::io::Error::other(
                "network file systems are not supported",
            ));
        }
        let directory = Arc::new(File::open(root)?);
        let metadata = directory.metadata()?;
        // The markers are looked up in the directory this handle holds, so a
        // root swapped meanwhile cannot pass. A marker found is `OldRoot`;
        // a marker that cannot be checked is any other error, and refuses too.
        for name in OLD_ROOT_FILES {
            match rustix::fs::statat(&*directory, name, rustix::fs::AtFlags::SYMLINK_NOFOLLOW) {
                Err(rustix::io::Errno::NOENT) => {}
                Ok(_) => return Err(std::io::Error::other(OldRoot)),
                Err(error) => return Err(error.into()),
            }
        }
        Ok(Self {
            inner: Arc::new(LocalFileSystem::new()),
            root: Path::from_absolute_path(root).map_err(std::io::Error::other)?,
            root_path: root.to_path_buf(),
            directory,
            root_identity: (metadata.dev(), metadata.ino()),
            #[cfg(feature = "writer-support")]
            cleanup_directories: None,
            #[cfg(feature = "writer-support")]
            reaped: Arc::default(),
        })
    }

    #[cfg(feature = "writer-support")]
    pub(super) fn persist_native(
        &self,
        dataset: &Path,
        files: &[fyrr_core::envelope::FileRef],
    ) -> std::io::Result<()> {
        let mut directories = std::collections::BTreeMap::new();
        for file in files {
            let location = crate::object_path(dataset, &file.path);
            if location.prefix_match(dataset).is_none() || !self.is_native_file(&location) {
                return Err(std::io::Error::other("native file outside dataset"));
            }
            let place = self.place(&location, false)?;
            let (opened, metadata) = place.parent().object(&place.name)?;
            if metadata.len() != file.size_bytes {
                return Err(std::io::Error::other("native file size changed"));
            }
            sync_file(&opened, &place.path)?;
            for directory in place.chain {
                directories.entry(directory.path).or_insert(directory.file);
            }
        }
        // Descendants before ancestors, including newly created native directories.
        for (path, directory) in directories.iter().rev() {
            sync_file(directory, path)?;
        }
        Ok(())
    }

    /// Flushes `namespace`, each directory in it and the directories above
    /// it. Control objects are flushed before they get a name, so a durable
    /// directory entry makes the whole object durable; that covers every
    /// control object visible when this starts, whoever wrote it. Control
    /// objects live in the namespace directory or one directory below it,
    /// so this reads only the namespace directory, however many objects the
    /// others hold. The dataset is Lance's and has [`Self::persist_native`].
    #[cfg(feature = "writer-support")]
    pub(super) async fn persist_control(&self, namespace: Path) -> Result<()> {
        self.blocking(move |store| {
            let path = store.inner.path_to_filesystem(&namespace)?;
            let names = store.names(&namespace)?;
            let chain = match store.chain(&names, false) {
                Ok(chain) => chain,
                Err(error) if error.kind() == ErrorKind::NotFound => return Ok(()),
                Err(error) => return Err(failure(&path, error)),
            };
            let directory = chain.last().expect("the chain starts at the root");
            sync_children(directory, NamespaceLayout::DATASET_NAME)
                .map_err(|error| failure(&path, error))?;
            for directory in chain.iter().rev() {
                directory.sync().map_err(|error| failure(&path, error))?;
            }
            Ok(())
        })
        .await
    }

    /// Only maintenance and purge opt into deferred directory durability.
    #[cfg(feature = "writer-support")]
    pub(super) fn cleanup_batch(mut self) -> Self {
        self.cleanup_directories = Some(Arc::new(std::sync::Mutex::new(Default::default())));
        self
    }

    /// A successful cleanup includes durable removal of every directory entry.
    #[cfg(feature = "writer-support")]
    pub(super) async fn finish_cleanup(&self) -> Result<()> {
        self.blocking(|store| {
            let directories = store.cleanup_directories.as_ref().expect("cleanup batch");
            store.flush_cleanup(&mut directories.lock().expect("cleanup directories lock"))?;
            let root = store
                .root_directory()
                .map_err(|error| failure(&store.root_path, error))?;
            store
                .reap(&root)
                .map_err(|error| failure(&store.root_path, error))?;
            point(Point::Acknowledged("cleanup"), &store.root_path)
                .map_err(|error| failure(&store.root_path, error))?;
            Ok(())
        })
        .await
    }

    /// Flushes the directories a cleanup batch deleted in and lets their
    /// descriptors go, then removes the ones it left empty. Once the unlinks
    /// are durable the removal is best-effort: a directory whose chain does not
    /// open again (removed with one below it, or no descriptor left) stays.
    #[cfg(feature = "writer-support")]
    fn flush_cleanup(
        &self,
        directories: &mut std::collections::BTreeMap<PathBuf, File>,
    ) -> Result<()> {
        for (path, directory) in directories.iter() {
            sync_file(directory, path).map_err(|error| failure(path, error))?;
        }
        // Every descriptor goes before any chain opens again. Iterate in reverse
        // BTreeMap order so deeper directories are pruned before their parents.
        let paths: Vec<PathBuf> = std::mem::take(directories).into_keys().collect();
        for path in paths.into_iter().rev() {
            let Ok(relative) = path.strip_prefix(&self.root_path) else {
                continue;
            };
            let names: Vec<String> = relative
                .iter()
                .map(|name| name.to_string_lossy().into_owned())
                .collect();
            if let Ok(chain) = self.chain(&names, false) {
                self.remove_empty(&chain, &names);
            }
        }
        Ok(())
    }

    /// Removes the empty directories of `chain` from the bottom up, below the
    /// root and its first level (`namespaces`): an object store has no empty
    /// prefix, and a listing must not show one. A put that opened one of them
    /// meanwhile opens its directories again ([`Self::put_blocking`]). The
    /// directory above the highest one removed is flushed; the removals below
    /// it are inside what that removal took away. Best-effort, after the
    /// caller made its unlink durable: a removal that fails or is lost in a
    /// crash leaves an empty directory, and the delete has still succeeded.
    #[cfg(feature = "writer-support")]
    fn remove_empty(&self, chain: &[Directory], names: &[String]) {
        let mut removed = None;
        for at in (2..chain.len()).rev() {
            let above = &chain[at - 1];
            match rustix::fs::unlinkat(
                &above.file,
                names[at - 1].as_str(),
                rustix::fs::AtFlags::REMOVEDIR,
            ) {
                Ok(()) => removed = Some(above),
                Err(rustix::io::Errno::NOENT) => {}
                // Not empty, or not removable (a mount point, a parent that is
                // not writable): the delete has succeeded, the directory stays.
                Err(_) => break,
            }
        }
        if let Some(directory) = removed {
            let _ = directory.sync();
        }
    }

    /// The object path of the storage root.
    pub(super) fn root(&self) -> &Path {
        &self.root
    }

    fn is_internal(&self, location: &Path) -> bool {
        location
            .prefix_match(&self.root)
            .is_some_and(|mut rest| rest.next().is_some_and(|part| part.as_ref() == STAGES))
    }

    /// The held root descriptor, after checking that the root path still
    /// names it: a replaced or redirected root must not be served.
    fn root_directory(&self) -> std::io::Result<Directory> {
        let current = std::fs::symlink_metadata(&self.root_path)?;
        if !current.is_dir() || (current.dev(), current.ino()) != self.root_identity {
            return Err(std::io::Error::other("storage root changed"));
        }
        Ok(Directory {
            file: self.directory.try_clone()?,
            path: self.root_path.clone(),
        })
    }

    /// The names of `location` below the root; only objects of this store.
    fn names(&self, location: &Path) -> Result<Vec<String>> {
        let outside = || unsupported("path outside the namespace");
        if self.is_internal(location) {
            return Err(outside());
        }
        let names: Vec<String> = location
            .prefix_match(&self.root)
            .ok_or_else(outside)?
            .map(|part| part.as_ref().to_owned())
            .collect();
        if names.is_empty()
            || names
                .iter()
                .any(|name| matches!(name.as_str(), "" | "." | "..") || name.contains('/'))
        {
            return Err(outside());
        }
        Ok(names)
    }

    /// Opens the directories `names` one below the other, starting at the
    /// held root descriptor. No component is followed when it is a symlink,
    /// so the result is beneath the root whatever happens to the tree
    /// meanwhile. `create` makes missing directories private.
    fn chain(&self, names: &[String], create: bool) -> std::io::Result<Vec<Directory>> {
        Self::chain_below(self.root_directory()?, names, create)
    }

    /// [`chain`](Self::chain) from `root`, a root descriptor already checked.
    fn chain_below(
        root: Directory,
        names: &[String],
        create: bool,
    ) -> std::io::Result<Vec<Directory>> {
        let mut chain = vec![root];
        for name in names {
            let above = chain.last().expect("the chain starts at the root");
            let below = Self::descend(above, name, create)?;
            chain.push(below);
        }
        Ok(chain)
    }

    /// The directory `name` in `above`, never through a symlink; `create` makes
    /// it private when it is missing. One step of [`chain`](Self::chain).
    fn descend(above: &Directory, name: &str, create: bool) -> std::io::Result<Directory> {
        let open = || {
            rustix::fs::openat(
                &above.file,
                name,
                OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                Mode::empty(),
            )
        };
        let opened = match open() {
            #[cfg(feature = "writer-support")]
            Err(rustix::io::Errno::NOENT) if create => {
                match rustix::fs::mkdirat(&above.file, name, Mode::RWXU) {
                    Ok(()) | Err(rustix::io::Errno::EXIST) => open(),
                    Err(error) => Err(error),
                }
            }
            opened => {
                #[cfg(not(feature = "writer-support"))]
                let _ = create;
                opened
            }
        };
        let file = match opened {
            Ok(file) => File::from(file),
            // Missing when it was opened, whoever creates it meanwhile.
            Err(error @ rustix::io::Errno::NOENT) => return Err(error.into()),
            Err(error) => {
                return Err(match above.entry(name) {
                    Ok(Some(entry)) if is_symlink(&entry) => {
                        std::io::Error::other("symlink in storage path")
                    }
                    Ok(Some(entry)) if !is_directory(&entry) => {
                        std::io::Error::from(ErrorKind::NotADirectory)
                    }
                    _ => error.into(),
                });
            }
        };
        Ok(Directory {
            file,
            path: above.path.join(name),
        })
    }

    fn place(&self, location: &Path, create: bool) -> Result<Place> {
        self.place_below(None, location, create)
    }

    /// [`place`](Self::place), from `root` when it is a root descriptor already
    /// checked.
    fn place_below(&self, root: Option<Directory>, location: &Path, create: bool) -> Result<Place> {
        let mut names = self.names(location)?;
        let name = names.pop().expect("an object has a name");
        let path = self.inner.path_to_filesystem(location)?;
        let chain = match root {
            Some(root) => Self::chain_below(root, &names, create),
            None => self.chain(&names, create),
        }
        .map_err(|error| failure(&path, error))?;
        Ok(Place {
            chain,
            #[cfg(feature = "writer-support")]
            names,
            name,
            path,
        })
    }

    #[cfg(feature = "writer-support")]
    fn put_blocking(
        &self,
        location: &Path,
        payload: PutPayload,
        mode: PutMode,
    ) -> Result<PutResult> {
        if matches!(&mode, PutMode::Update(expected) if expected.version.is_some()) {
            return Err(unsupported("historical object versions"));
        }
        self.names(location)?;
        let root = self
            .root_directory()
            .map_err(|error| failure(&self.root_path, error))?;
        // A delete removes a directory it leaves empty, which may be one this
        // write opened or created: then the write opens its directories again.
        let mut attempts = 0..ATTEMPTS;
        loop {
            let place = match self.place(location, true) {
                Err(Error::NotFound { .. }) if attempts.next().is_some() => continue,
                place => place?,
            };
            #[cfg(test)]
            tests::directory_hook(&place.parent().path);
            let io = |error| failure(&place.path, error);
            if !self.reaped.swap(true, std::sync::atomic::Ordering::SeqCst) {
                self.reap(&root).map_err(io)?;
            }
            // A write that cannot succeed is refused before it stages anything.
            self.admit(&place, &mode, None)?;
            let stage = self.stage(&root).map_err(io)?;
            let result = self.publish(&place, &stage, &payload, &mode);
            if result.is_err() {
                let _ = stage.directory.unlink(&stage.name);
            }
            // APFS can keep a nonzero link count on an open, removed
            // directory. Check each name against the descriptor we walked,
            // including when a concurrent put already recreated the name.
            #[cfg(target_os = "macos")]
            let removed = || {
                place
                    .chain
                    .windows(2)
                    .zip(&place.names)
                    .any(|(pair, name)| match pair[0].entry(name) {
                        Ok(None) => true,
                        Ok(Some(named)) => rustix::fs::fstat(&pair[1].file).is_ok_and(|opened| {
                            (named.st_dev, named.st_ino) != (opened.st_dev, opened.st_ino)
                        }),
                        Err(_) => false,
                    })
            };
            #[cfg(not(target_os = "macos"))]
            let removed = || {
                place.chain.iter().any(|directory| {
                    directory
                        .file
                        .metadata()
                        .is_ok_and(|metadata| metadata.nlink() == 0)
                })
            };
            if matches!(result, Err(Error::NotFound { .. })) && removed() {
                if attempts.next().is_some() {
                    continue;
                }
                return Err(io(contended()));
            }
            if result.is_ok() {
                point(Point::Acknowledged("put"), &place.path).map_err(io)?;
            }
            return result;
        }
    }

    /// Whether `mode` can apply to the object as it is now. `locked` is the
    /// held lock of the object when the answer must stay true until the
    /// caller publishes; without it the answer is only good for refusing,
    /// which is always correct: an object that exists was created, and a tag
    /// that does not match never matches again.
    #[cfg(feature = "writer-support")]
    fn admit(&self, place: &Place, mode: &PutMode, locked: Option<&Key>) -> Result<()> {
        let io = |error| failure(&place.path, error);
        let path = || place.path.display().to_string();
        let missing = || Error::Precondition {
            path: path(),
            source: "object does not exist".into(),
        };
        let current = match locked {
            Some(key) => Some(key.file.try_clone().map_err(io)?),
            None => match place.parent().entry(&place.name).map_err(io)? {
                Some(entry) if is_symlink(&entry) => {
                    return Err(io(std::io::Error::other("symlink in storage path")));
                }
                Some(entry) if !is_regular(&entry) => {
                    return Err(io(std::io::Error::other("not a regular file")));
                }
                Some(_) => match place.parent().object(&place.name) {
                    Ok((file, _)) => Some(file),
                    Err(error) if error.kind() == ErrorKind::NotFound => None,
                    Err(error) => return Err(io(error)),
                },
                None => None,
            },
        };
        match (mode, current) {
            (PutMode::Create, Some(_)) => {
                self.settle_existing(place).map_err(io)?;
                Err(Error::AlreadyExists {
                    path: path(),
                    source: "object exists".into(),
                })
            }
            (PutMode::Update(_), None) => Err(missing()),
            (PutMode::Update(expected), Some(file)) => match &expected.e_tag {
                Some(tag) if *tag == version_tag(read_version(&file).map_err(io)?) => Ok(()),
                Some(_) => Err(Error::Precondition {
                    path: path(),
                    source: "e-tag does not match".into(),
                }),
                None => Err(Error::Generic {
                    store: STORE,
                    source: "a conditional update needs an e-tag".into(),
                }),
            },
            _ => Ok(()),
        }
    }

    /// Publishes the staged object: flush, give it the name, release, flush
    /// the directory. Nothing is flushed while an object's lock is held.
    #[cfg(feature = "writer-support")]
    fn publish(
        &self,
        place: &Place,
        stage: &Stage,
        payload: &PutPayload,
        mode: &PutMode,
    ) -> Result<PutResult> {
        let io = |error| failure(&place.path, error);
        let parent = place.parent();
        let mut file = &stage.file;
        for chunk in payload.iter() {
            file.write_all(chunk).map_err(io)?;
        }
        point(Point::Staged, &place.path).map_err(io)?;
        set_version(&stage.file, stage.tag).map_err(io)?;
        sync_file(&stage.file, &stage.path).map_err(io)?;
        point(Point::Versioned, &place.path).map_err(io)?;
        let publishing = Point::Publishing {
            staged: &stage.path,
            payload,
        };
        point(publishing, &place.path).map_err(io)?;
        let replace = |key: Key| -> Result<()> {
            point(Point::Renaming, &place.path).map_err(io)?;
            rustix::fs::renameat(
                &stage.directory.file,
                stage.name.as_str(),
                &parent.file,
                place.name.as_str(),
            )
            .map_err(|error| io(error.into()))?;
            drop(key);
            Ok(())
        };
        let mut attempts = 0..ATTEMPTS;
        let created = loop {
            if attempts.next().is_none() {
                return Err(io(contended()));
            }
            match mode {
                PutMode::Create => {
                    if self.create(place, stage).map_err(io)? {
                        break true;
                    }
                    // Lost to another creator; this reports and flushes it.
                    self.admit(place, mode, None)?;
                }
                PutMode::Update(_) => {
                    let Some(key) = self.key(place).map_err(io)? else {
                        return Err(Error::Precondition {
                            path: place.path.display().to_string(),
                            source: "object does not exist".into(),
                        });
                    };
                    self.admit(place, mode, Some(&key))?;
                    replace(key)?;
                    break false;
                }
                PutMode::Overwrite => {
                    if self.create(place, stage).map_err(io)? {
                        break true;
                    }
                    if let Some(key) = self.key(place).map_err(io)? {
                        replace(key)?;
                        break false;
                    }
                    // Removed since the create found it; create again.
                }
            }
        };
        // The published inode still carries this writer's staging lock, which
        // is now a lock on the object. Release it before anything slow.
        point(Point::StageLocked, &place.path).map_err(io)?;
        stage.file.unlock().map_err(io)?;
        point(Point::StageUnlocked, &place.path).map_err(io)?;
        point(Point::Published, &place.path).map_err(io)?;
        parent.sync().map_err(io)?;
        if created {
            // Another writer or Lance may have created these directory names
            // without persisting them. A new object depends on the whole chain.
            for directory in place.chain.iter().rev().skip(1) {
                directory.sync().map_err(io)?;
            }
        }
        Ok(PutResult {
            e_tag: Some(version_tag(stage.tag)),
            version: None,
            extensions: Default::default(),
        })
    }

    /// Gives the staged object its name unless the name is taken; atomic, so
    /// it needs no lock. `false` when the object exists.
    #[cfg(feature = "writer-support")]
    fn create(&self, place: &Place, stage: &Stage) -> std::io::Result<bool> {
        use rustix::io::Errno;
        let (stages, staged) = (&stage.directory, stage.name.as_str());
        let (parent, name) = (place.parent(), place.name.as_str());
        match rustix::fs::renameat_with(
            &stages.file,
            staged,
            &parent.file,
            name,
            rustix::fs::RenameFlags::NOREPLACE,
        ) {
            Ok(()) => return Ok(true),
            Err(Errno::EXIST) => return Ok(false),
            // A file system without `RENAME_NOREPLACE`: link, then drop the
            // staging name. Between the two the object has both names, and a
            // reaper that finds the second removes only that name.
            Err(Errno::INVAL | Errno::NOSYS | Errno::OPNOTSUPP) => {}
            Err(error) => return Err(error.into()),
        }
        match rustix::fs::linkat(
            &stages.file,
            staged,
            &parent.file,
            name,
            rustix::fs::AtFlags::empty(),
        ) {
            Ok(()) => {}
            Err(Errno::EXIST) => return Ok(false),
            Err(error) => return Err(error.into()),
        }
        stages.unlink(staged)?;
        Ok(true)
    }

    /// Locks the object: the inode its name means now. `None` when there is
    /// no object. A lock obtained on an inode the name no longer means is
    /// worthless, because someone replaced or removed the object while this
    /// writer waited; then the new inode is locked instead. The descriptor
    /// held while waiting keeps the old inode number from being reused, so
    /// the comparison cannot be fooled.
    #[cfg(feature = "writer-support")]
    fn key(&self, place: &Place) -> std::io::Result<Option<Key>> {
        let (parent, name) = (place.parent(), place.name.as_str());
        for _ in 0..ATTEMPTS {
            let file = match rustix::fs::openat(
                &parent.file,
                name,
                OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
                Mode::empty(),
            ) {
                Ok(file) => File::from(file),
                Err(rustix::io::Errno::NOENT) => return Ok(None),
                Err(rustix::io::Errno::LOOP) => {
                    return Err(std::io::Error::other("symlink in storage path"));
                }
                Err(error) => return Err(error.into()),
            };
            let opened = rustix::fs::fstat(&file)?;
            if is_directory(&opened) {
                return Err(ErrorKind::IsADirectory.into());
            }
            if !is_regular(&opened) {
                return Err(std::io::Error::other("not a regular file"));
            }
            point(Point::Opened, &place.path)?;
            lock_exclusive(&file)?;
            match parent.entry(name)? {
                Some(named) if (named.st_dev, named.st_ino) == (opened.st_dev, opened.st_ino) => {
                    point(Point::Locked, &place.path)?;
                    return Ok(Some(Key {
                        file,
                        #[cfg(feature = "test-store")]
                        path: place.path.clone(),
                    }));
                }
                Some(_) => {}
                None => return Ok(None),
            }
        }
        Err(contended())
    }

    /// Before a create reports that its object exists: callers treat that
    /// answer as "stored", but the writer that won may not have flushed the
    /// name yet. Flush the object and every directory down to it, so the
    /// answer holds after a power loss as well.
    #[cfg(feature = "writer-support")]
    fn settle_existing(&self, place: &Place) -> std::io::Result<()> {
        match place.parent().object(&place.name) {
            Ok((file, _)) => sync_file(&file, &place.path)?,
            // Deleted since; it did exist when this create looked.
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
        for directory in place.chain.iter().rev() {
            directory.sync()?;
        }
        point(Point::Existing, &place.path)?;
        Ok(())
    }

    /// The private staging directory of the root; `create` makes it.
    #[cfg(feature = "writer-support")]
    fn stages(&self, root: &Directory, create: bool) -> std::io::Result<Option<Directory>> {
        let open = || {
            rustix::fs::openat(
                &root.file,
                STAGES,
                OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                Mode::empty(),
            )
        };
        let file = match open() {
            Err(rustix::io::Errno::NOENT) if !create => return Ok(None),
            Err(rustix::io::Errno::NOENT) => {
                match rustix::fs::mkdirat(&root.file, STAGES, Mode::RWXU) {
                    Ok(()) | Err(rustix::io::Errno::EXIST) => {}
                    Err(error) => return Err(error.into()),
                }
                root.sync()?;
                open()?
            }
            opened => opened?,
        };
        let file = File::from(file);
        let meta = file.metadata()?;
        if !is_private_directory(&meta) {
            return Err(std::io::Error::other("staging directory is not private"));
        }
        Ok(Some(Directory {
            file,
            path: root.path.join(STAGES),
        }))
    }

    /// A new staging file, named by a new tag and locked by this writer.
    #[cfg(feature = "writer-support")]
    fn stage(&self, root: &Directory) -> std::io::Result<Stage> {
        let directory = self
            .stages(root, true)?
            .expect("the staging directory was created");
        loop {
            let tag = new_tag()?;
            let name = format!("{tag:032x}");
            let file = File::from(rustix::fs::openat(
                &directory.file,
                name.as_str(),
                OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                Mode::RUSR | Mode::WUSR,
            )?);
            // A reaper may have found the file between its creation and this
            // lock and removed it as abandoned. Then stage under a new name.
            lock_exclusive(&file)?;
            if file.metadata()?.nlink() == 0 {
                continue;
            }
            let path = directory.path.join(&name);
            return Ok(Stage {
                directory,
                name,
                file,
                path,
                tag,
            });
        }
    }

    /// Removes the staging files of dead writers: those nobody holds a lock
    /// on. A stopped writer keeps its lock, so its file stays. Anything in
    /// the staging directory that is not a private regular file fails the
    /// caller, which then changes nothing.
    #[cfg(feature = "writer-support")]
    fn reap(&self, root: &Directory) -> std::io::Result<()> {
        let private = |entry: &rustix::fs::Stat| {
            is_regular(entry)
                && entry.st_uid == rustix::process::geteuid().as_raw()
                && entry.st_mode & 0o077 == 0
        };
        let foreign = || std::io::Error::other("staging object is not a private regular file");
        let Some(stages) = self.stages(root, false)? else {
            return Ok(());
        };
        let mut removed = false;
        for entry in rustix::fs::Dir::read_from(&stages.file)? {
            let entry = entry?;
            let name = entry.file_name().to_string_lossy().into_owned();
            if matches!(name.as_str(), "." | "..") {
                continue;
            }
            let file = match rustix::fs::openat(
                &stages.file,
                name.as_str(),
                OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
                Mode::empty(),
            ) {
                Ok(file) => File::from(file),
                // Published or removed since the directory was read.
                Err(rustix::io::Errno::NOENT) => continue,
                Err(rustix::io::Errno::LOOP) => return Err(foreign()),
                Err(error) => return Err(error.into()),
            };
            let opened = rustix::fs::fstat(&file)?;
            if !private(&opened) {
                return Err(foreign());
            }
            match file.try_lock() {
                Ok(()) => {}
                Err(std::fs::TryLockError::WouldBlock) => continue,
                Err(std::fs::TryLockError::Error(error)) => return Err(error),
            }
            // Only the name that still means the locked inode is removed.
            if stages
                .entry(&name)?
                .is_some_and(|named| (named.st_dev, named.st_ino) == (opened.st_dev, opened.st_ino))
            {
                match stages.unlink(&name) {
                    Ok(()) => removed = true,
                    Err(error) if error.kind() == ErrorKind::NotFound => {}
                    Err(error) => return Err(error),
                }
            }
        }
        if removed {
            stages.sync()?;
        }
        Ok(())
    }

    /// Lance owns the files below the dataset, including native commit
    /// metadata. All other objects belong to our versioned control protocol.
    fn is_native_file(&self, location: &Path) -> bool {
        let Some(mut parts) = location.prefix_match(&self.root) else {
            return false;
        };
        parts
            .next()
            .is_some_and(|part| part.as_ref() == "namespaces")
            && parts.next().is_some()
            && parts
                .next()
                .is_some_and(|part| part.as_ref() == NamespaceLayout::DATASET_NAME)
            && parts.next().is_some()
    }

    fn get_blocking(&self, location: Path, options: GetOptions) -> Result<GetResult> {
        let place = self.place(&location, false)?;
        let path = place.path.clone();
        self.read(place.parent(), &place.name, path, location, options)
    }

    /// Reads the object `name` of `parent`: the bytes, metadata and version
    /// all come from the one descriptor opened here.
    fn read(
        &self,
        parent: &Directory,
        name: &str,
        path: PathBuf,
        location: Path,
        options: GetOptions,
    ) -> Result<GetResult> {
        let io = |error| failure(&path, error);
        let (file, metadata) = parent.object(name).map_err(io)?;
        let mut meta = ObjectMeta {
            location,
            last_modified: metadata.modified().map_err(io)?.into(),
            size: metadata.len(),
            e_tag: Some(e_tag(&metadata)),
            version: None,
        };
        // Lance's immutable files are written by LocalFileSystem directly.
        // Only our control objects carry a tag. Missing
        // metadata is valid solely for files owned by Lance.
        match read_version(&file) {
            Ok(version) => meta.e_tag = Some(version_tag(version)),
            Err(error)
                if error.raw_os_error() == Some(MISSING_VERSION.raw_os_error())
                    && self.is_native_file(&meta.location) => {}
            Err(error) => return Err(io(error)),
        }
        options.check_preconditions(&meta)?;
        if options.version.is_some() {
            return Err(unsupported("historical object versions"));
        }
        let range = match options.range {
            Some(range) => range.as_range(meta.size).map_err(|source| Error::Generic {
                store: STORE,
                source: Box::new(source),
            })?,
            None => 0..meta.size,
        };
        // Finish small whole GETs on this blocking thread. Returning a file
        // would schedule another blocking task just to collect its bytes.
        let payload = if !options.head && meta.size <= 64 * 1024 && range == (0..meta.size) {
            let mut bytes = Vec::with_capacity(
                usize::try_from(meta.size + 1).expect("at most 64 KiB plus one byte"),
            );
            file.take(meta.size + 1)
                .read_to_end(&mut bytes)
                .map_err(io)?;
            if bytes.len() as u64 != meta.size {
                return Err(io(std::io::Error::other("object size changed")));
            }
            GetResultPayload::Stream(stream::once(async move { Ok(bytes.into()) }).boxed())
        } else {
            GetResultPayload::File(file, path)
        };
        Ok(GetResult {
            payload,
            meta,
            range,
            attributes: Default::default(),
            extensions: Default::default(),
        })
    }

    /// The listed objects with the metadata reads report. An object deleted
    /// since the directory walk is no longer part of the listing, as on S3.
    fn current(
        &self,
        listed: Vec<ObjectMeta>,
        abandoned: &std::sync::atomic::AtomicBool,
    ) -> Result<Vec<ObjectMeta>> {
        let mut objects = Vec::with_capacity(listed.len());
        // Listings arrive grouped by directory: walk each directory once.
        let mut walked: Option<(Vec<String>, Vec<Directory>)> = None;
        for object in listed {
            stop_if(abandoned)?;
            if self.is_internal(&object.location) {
                continue;
            }
            let mut names = self.names(&object.location)?;
            let name = names.pop().expect("an object has a name");
            let path = self.inner.path_to_filesystem(&object.location)?;
            if walked.as_ref().is_none_or(|(known, _)| *known != names) {
                walked = match self.chain(&names, false) {
                    Ok(chain) => Some((names, chain)),
                    Err(error) if error.kind() == ErrorKind::NotFound => continue,
                    Err(error) => return Err(failure(&path, error)),
                };
            }
            let parent = walked
                .as_ref()
                .and_then(|(_, chain)| chain.last())
                .expect("the chain starts at the root");
            if self.is_native_file(&object.location) {
                // Native files use the listing metadata and have no version xattr.
                // Validate containment for this listing operation, without reopening
                // every immutable file merely to reconstruct the same metadata.
                match parent.entry(&name).map_err(|error| failure(&path, error))? {
                    Some(entry) if is_symlink(&entry) => {
                        return Err(failure(
                            &path,
                            std::io::Error::other("symlink in storage path"),
                        ));
                    }
                    Some(_) => objects.push(object),
                    None => {}
                }
                continue;
            }
            let options = GetOptions {
                head: true,
                ..Default::default()
            };
            match self.read(parent, &name, path, object.location, options) {
                Ok(read) => objects.push(read.meta),
                Err(Error::NotFound { .. }) => {}
                Err(error) => return Err(error),
            }
        }
        Ok(objects)
    }

    /// Syncs every directory below the directory `location`, from the bottom up,
    /// and removes the ones left empty: a delete that unlinked an object and
    /// stopped before it synced the object's directory leaves the unlink in the
    /// page cache, in a directory that no listing shows. `location` itself is
    /// synced when one below it went.
    #[cfg(feature = "writer-support")]
    pub(super) async fn settle_directories(&self, location: Path) -> Result<()> {
        self.blocking(move |store| {
            let names = store.names(&location)?;
            let io = |error| failure(&store.root_path.join(names.join("/")), error);
            let chain = match store.chain(&names, false) {
                Ok(chain) => chain,
                Err(error) if error.kind() == ErrorKind::NotFound => return Ok(()),
                Err(error) => return Err(io(error)),
            };
            settle_below(chain.last().expect("the chain starts at the root")).map_err(io)
        })
        .await
    }

    /// Syncs the directory of `location`, and the one that holds it, when the
    /// object is not in it: a delete that unlinked it may have stopped before
    /// that sync. An object that is there is left as it is, and a missing
    /// directory needs nothing.
    #[cfg(feature = "writer-support")]
    pub(super) async fn sync_absent(&self, location: Path) -> Result<()> {
        self.blocking(move |store| {
            let place = match store.place(&location, false) {
                Ok(place) => place,
                Err(Error::NotFound { .. }) => return Ok(()),
                Err(error) => return Err(error),
            };
            let io = |error| failure(&place.path, error);
            let parent = place.parent();
            if parent.entry(&place.name).map_err(io)?.is_none() {
                parent.sync().map_err(io)?;
                if let Some(above) = place.chain.len().checked_sub(2) {
                    place.chain[above].sync().map_err(io)?;
                }
            }
            Ok(())
        })
        .await
    }

    #[cfg(feature = "writer-support")]
    pub(super) async fn delete_if_match(&self, location: Path, expected: String) -> Result<()> {
        self.blocking(move |store| {
            let place = store.place(&location, false)?;
            let io = |error| failure(&place.path, error);
            let (root, parent) = (&place.chain[0], place.parent());
            store.reap(root).map_err(io)?;
            let Some(key) = store.key(&place).map_err(io)? else {
                // Possibly unlinked by a delete that stopped before it synced the
                // directory: the directory is owed that sync before the object is
                // answered missing, as by `delete_blocking`.
                parent.sync().map_err(io)?;
                return Err(io(ErrorKind::NotFound.into()));
            };
            if version_tag(read_version(&key.file).map_err(io)?) != expected {
                return Err(Error::Precondition {
                    path: location.to_string(),
                    source: "namespace head changed".into(),
                });
            }
            parent.unlink(&place.name).map_err(io)?;
            drop(key);
            point(Point::Unlinked, &place.path).map_err(io)?;
            parent.sync().map_err(io)?;
            store.remove_empty(&place.chain, &place.names);
            point(Point::Acknowledged("delete"), &place.path).map_err(io)?;
            Ok(())
        })
        .await
    }

    /// Deleting a key no object is at succeeds, as on S3: a missing one, and
    /// one no file can be at ([`no_object`]). That is judged only below a root
    /// that still names the held one: a root that changed fails the delete.
    #[cfg(feature = "writer-support")]
    fn delete_blocking(&self, location: &Path) -> Result<()> {
        let root = self.root_directory().map_err(|_| {
            failure(
                &self.root_path,
                std::io::Error::other("storage root changed"),
            )
        })?;
        let place = match self.place_below(Some(root), location, false) {
            Ok(place) => place,
            Err(Error::NotFound { .. }) => return Ok(()),
            Err(Error::Generic { source, .. })
                if source
                    .downcast_ref::<std::io::Error>()
                    .is_some_and(no_object) =>
            {
                return Ok(());
            }
            Err(error) => return Err(error),
        };
        let io = |error| failure(&place.path, error);
        let (root, parent) = (&place.chain[0], place.parent());
        if self.cleanup_directories.is_none()
            || !self.reaped.swap(true, std::sync::atomic::Ordering::SeqCst)
        {
            self.reap(root).map_err(io)?;
        }
        let gone = |result: std::io::Result<()>| match result {
            Ok(()) => Ok(true),
            Err(error) if no_object(&error) => Ok(false),
            Err(error) => Err(error),
        };
        let removed = if self.is_native_file(location) {
            // Lance's files are immutable and never replaced through this
            // store, so there is no comparison to protect.
            match absent(parent.entry(&place.name)).map_err(io)? {
                Some(entry) if is_symlink(&entry) => {
                    return Err(io(std::io::Error::other("symlink in storage path")));
                }
                // Darwin reports EPERM for unlinking a directory. Only the
                // no-follow lookup can distinguish it from a denied unlink.
                #[cfg(target_os = "macos")]
                Some(entry) if is_directory(&entry) => false,
                Some(_) => gone(parent.unlink(&place.name)).map_err(io)?,
                None => false,
            }
        } else {
            match absent(self.key(&place)).map_err(io)? {
                Some(key) => {
                    let removed = gone(parent.unlink(&place.name)).map_err(io)?;
                    drop(key);
                    removed
                }
                None => false,
            }
        };
        // A missing object may be one an earlier delete unlinked and stopped
        // before its parent was synced: the parent is owed the same sync as
        // for a fresh unlink before the delete answers, and the emptied
        // directories are removed after it.
        if removed {
            point(Point::Removed, &place.path).map_err(io)?;
        }
        if let Some(directories) = &self.cleanup_directories {
            let mut directories = directories.lock().expect("cleanup directories lock");
            if !directories.contains_key(&parent.path) && directories.len() >= CLEANUP_DIRECTORIES {
                self.flush_cleanup(&mut directories)?;
            }
            let directory = parent.file.try_clone().map_err(io)?;
            match directories.entry(parent.path.clone()) {
                std::collections::btree_map::Entry::Vacant(entry) => {
                    entry.insert(directory);
                }
                // The directory recorded at this path was removed and made again
                // since: what it owes is synced now, and the batch syncs the one
                // that holds the path.
                std::collections::btree_map::Entry::Occupied(mut entry) => {
                    let (held, now) = (entry.get().metadata(), parent.file.metadata());
                    let (held, now) = (held.map_err(io)?, now.map_err(io)?);
                    if (held.dev(), held.ino()) != (now.dev(), now.ino()) {
                        sync_file(entry.get(), &parent.path).map_err(io)?;
                        entry.insert(directory);
                    }
                }
            }
            drop(directories);
            point(Point::Batched, &place.path).map_err(io)?;
            if removed {
                point(Point::Acknowledged("deferred"), &place.path).map_err(io)?;
            }
        } else {
            parent.sync().map_err(io)?;
            self.remove_empty(&place.chain, &place.names);
            if removed {
                point(Point::Acknowledged("delete"), &place.path).map_err(io)?;
            }
        }
        Ok(())
    }

    /// Reopen the directory at a saved position. A changed directory
    /// invalidates the cookie. Inspect at most 1,000 entries and one lookahead
    /// even for a prefix with no matches.
    pub(super) async fn public_page(
        &self,
        prefix: String,
        size: usize,
        cursor: Option<super::listing::DirectoryPosition>,
    ) -> Result<Option<super::listing::Page>> {
        use super::listing::{DirectoryPosition, Position};
        self.listing(move |store, abandoned| {
            let path = store.root_path.join("namespaces");
            let failed = |error| failure(&path, error);
            let root = store.root_directory().map_err(failed)?;
            let directory = match Self::descend(&root, "namespaces", false) {
                Ok(directory) => directory,
                Err(error) if error.kind() == ErrorKind::NotFound => {
                    return Ok(cursor.is_none().then_some((Vec::new(), None)));
                }
                Err(error) => return Err(failed(error)),
            };
            let identity = || {
                directory
                    .file
                    .metadata()
                    .map(|m| (m.dev(), m.ino(), m.ctime(), m.ctime_nsec()))
                    .map_err(failed)
            };
            let stamp = identity()?;
            #[cfg(not(target_os = "macos"))]
            let mut dir =
                rustix::fs::Dir::read_from(&directory.file).map_err(|e| failed(e.into()))?;
            if let Some(position) = &cursor {
                if position.stamp != stamp {
                    return Ok(None);
                }
                #[cfg(not(target_os = "macos"))]
                dir.seek(position.offset).map_err(|e| failed(e.into()))?;
            }
            // Darwin's telldir cookies belong to one open stream. Save the
            // kernel offset of the current readdir buffer and replay only
            // its consumed entries. fdopendir itself can fill the buffer.
            #[cfg(target_os = "macos")]
            let (mut dir, mut start, skip) = {
                use rustix::fs::{Dir, SeekFrom, seek};
                let (start, skip) = cursor.map_or((0, 0), |p| p.offset);
                let file = directory.file.try_clone().map_err(failed)?;
                if start != 0 {
                    seek(&file, SeekFrom::Start(start)).map_err(|e| failed(e.into()))?;
                }
                (Dir::new(file).map_err(|e| failed(e.into()))?, start, skip)
            };
            #[cfg(target_os = "macos")]
            let (mut end, mut consumed) = (start, 0);
            let mut names = Vec::new();
            let mut next = None;
            let limit = 1000;
            #[cfg(target_os = "macos")]
            let limit = skip + limit;
            for i in 1..=limit {
                stop_if(abandoned)?;
                let Some(entry) = dir.read() else {
                    #[cfg(target_os = "macos")]
                    if i <= skip {
                        return Ok(None);
                    }
                    break;
                };
                let entry = entry.map_err(|e| failed(e.into()))?;
                #[cfg(target_os = "macos")]
                {
                    let pos = rustix::fs::tell(&directory.file).map_err(|e| failed(e.into()))?;
                    if pos != end {
                        start = end;
                        end = pos;
                        consumed = 0;
                    }
                    consumed += 1;
                    if i <= skip {
                        continue;
                    }
                }
                if let Some(name) = namespace_entry(&dir, &entry, &prefix).map_err(failed)? {
                    names.push(name.to_owned());
                }
                if names.len() == size || i == limit {
                    if dir
                        .read()
                        .transpose()
                        .map_err(|e| failed(e.into()))?
                        .is_some()
                    {
                        next = Some(Position::Local(DirectoryPosition {
                            stamp,
                            #[cfg(not(target_os = "macos"))]
                            offset: entry.offset(),
                            #[cfg(target_os = "macos")]
                            offset: (start, consumed),
                        }));
                    }
                    break;
                }
            }
            Ok((identity()? == stamp).then_some((names, next)))
        })
        .await
    }

    /// One level only, through the held root. Keep the directory position and
    /// one name of lookahead so a full last page costs no extra listing.
    #[cfg(feature = "writer-support")]
    pub(super) async fn namespace_page(
        &self,
        cursor: Option<NamespaceCursor>,
    ) -> Result<(Vec<String>, Option<NamespaceCursor>)> {
        use rustix::fs::Dir;
        self.listing(move |store, abandoned| {
            let path = store.root_path.join("namespaces");
            let failed = |error| failure(&path, error);
            let mut names = Vec::new();
            let mut dir = match cursor {
                Some((dir, first)) => {
                    // This descriptor only supplies names. The writer opens
                    // the current root again for each namespace head.
                    names.push(first);
                    dir
                }
                None => {
                    let root = store.root_directory().map_err(failed)?;
                    let directory = match Self::descend(&root, "namespaces", false) {
                        Ok(directory) => directory,
                        Err(error) if error.kind() == ErrorKind::NotFound => {
                            return Ok((names, None));
                        }
                        Err(error) => return Err(failed(error)),
                    };
                    Dir::new(directory.file).map_err(|error| failed(error.into()))?
                }
            };
            while let Some(entry) = dir.read() {
                stop_if(abandoned)?;
                let entry = entry.map_err(|error| failed(error.into()))?;
                let Some(name) = namespace_entry(&dir, &entry, "").map_err(failed)? else {
                    continue;
                };
                if names.len() == fyrr_core::limits::listing::MAX_NAMESPACES {
                    return Ok((names, Some((dir, name.to_owned()))));
                }
                names.push(name.to_owned());
            }
            Ok((names, None))
        })
        .await
    }

    /// `operation` off the runtime, as [`Self::blocking`], with a flag set once its
    /// caller stops waiting for it: a listing checks the flag between entries,
    /// so that one whose request went away, queued or running, stops instead of
    /// holding a blocking thread that another request waits for.
    async fn listing<T: Send + 'static>(
        &self,
        operation: impl FnOnce(Self, &std::sync::atomic::AtomicBool) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        struct Waiting(Arc<std::sync::atomic::AtomicBool>);
        impl Drop for Waiting {
            fn drop(&mut self) {
                self.0.store(true, std::sync::atomic::Ordering::Relaxed);
            }
        }
        let abandoned = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let _waiting = Waiting(abandoned.clone());
        self.blocking(move |store| operation(store, &abandoned))
            .await
    }

    async fn blocking<T: Send + 'static>(
        &self,
        operation: impl FnOnce(Self) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let store = self.clone();
        tokio::task::spawn_blocking(move || operation(store))
            .await
            .map_err(|error| Error::Generic {
                store: STORE,
                source: Box::new(error),
            })?
    }
}

/// Syncs each directory below `directory`, deepest first, and removes the empty
/// ones; `directory` is synced when one of its entries went.
#[cfg(feature = "writer-support")]
fn settle_below(directory: &Directory) -> std::io::Result<()> {
    let mut removed = false;
    for entry in rustix::fs::Dir::read_from(&directory.file)? {
        let entry = entry?;
        let name = entry.file_name().to_string_lossy().into_owned();
        if matches!(name.as_str(), "." | "..") {
            continue;
        }
        let below = match rustix::fs::openat(
            &directory.file,
            name.as_str(),
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        ) {
            Ok(file) => Directory {
                file: File::from(file),
                path: directory.path.join(&name),
            },
            // Not a directory, a symlink, or removed since the read.
            Err(rustix::io::Errno::NOTDIR | rustix::io::Errno::LOOP | rustix::io::Errno::NOENT) => {
                continue;
            }
            Err(error) => return Err(error.into()),
        };
        settle_below(&below)?;
        below.sync()?;
        match rustix::fs::unlinkat(
            &directory.file,
            name.as_str(),
            rustix::fs::AtFlags::REMOVEDIR,
        ) {
            Ok(()) => removed = true,
            // Not empty, or removed since.
            Err(
                rustix::io::Errno::NOTEMPTY | rustix::io::Errno::EXIST | rustix::io::Errno::NOENT,
            ) => {}
            Err(error) => return Err(error.into()),
        }
    }
    if removed {
        directory.sync()?;
    }
    Ok(())
}

/// Flushes each directory that is an entry of `directory`, except `skip`.
#[cfg(feature = "writer-support")]
fn sync_children(directory: &Directory, skip: &str) -> std::io::Result<()> {
    for entry in rustix::fs::Dir::read_from(&directory.file)? {
        let entry = entry?;
        let name = entry.file_name().to_string_lossy().into_owned();
        if matches!(name.as_str(), "." | "..") || name == skip {
            continue;
        }
        match rustix::fs::openat(
            &directory.file,
            name.as_str(),
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        ) {
            Ok(file) => sync_file(&File::from(file), &directory.path.join(&name))?,
            // Not a directory, a symlink, or removed since the read.
            Err(rustix::io::Errno::NOTDIR | rustix::io::Errno::LOOP | rustix::io::Errno::NOENT) => {
            }
            Err(error) => return Err(error.into()),
        }
    }
    Ok(())
}

/// Stops a listing whose caller no longer waits for it; nobody reads the error.
fn stop_if(abandoned: &std::sync::atomic::AtomicBool) -> Result<()> {
    if abandoned.load(std::sync::atomic::Ordering::Relaxed) {
        return Err(Error::Generic {
            store: STORE,
            source: "the listing's caller went away".into(),
        });
    }
    Ok(())
}

#[cfg(feature = "writer-support")]
fn contended() -> std::io::Error {
    std::io::Error::new(
        ErrorKind::WouldBlock,
        "storage object kept changing under this write",
    )
}

/// Polls for an exclusive `flock` on `file` for at most [`LOCK_WAIT`].
/// `flock` cannot be revoked and a waiter cannot tell a stopped holder from
/// a slow one, so the caller fails closed instead of waiting forever.
#[cfg(feature = "writer-support")]
fn lock_exclusive(file: &File) -> std::io::Result<()> {
    let deadline = std::time::Instant::now() + LOCK_WAIT;
    loop {
        match file.try_lock() {
            Ok(()) => return Ok(()),
            Err(std::fs::TryLockError::WouldBlock) => {
                let remaining = deadline.saturating_duration_since(std::time::Instant::now());
                if remaining.is_zero() {
                    return Err(std::io::Error::new(
                        ErrorKind::WouldBlock,
                        "storage lock acquisition deadline exceeded",
                    ));
                }
                std::thread::sleep(remaining.min(std::time::Duration::from_millis(5)));
            }
            Err(std::fs::TryLockError::Error(error)) => return Err(error),
        }
    }
}

#[cfg(target_os = "macos")]
#[allow(unsafe_code)]
pub fn new_tag() -> std::io::Result<u128> {
    let mut bytes = [0u8; 16];
    // SAFETY: the writable buffer has exactly the requested length.
    if unsafe { libc::getentropy(bytes.as_mut_ptr().cast(), bytes.len()) } != 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(u128::from_be_bytes(bytes))
}

/// A tag no other write has: 128 bits from the operating system's generator.
/// A failure to obtain them fails the write.
#[cfg(not(target_os = "macos"))]
pub fn new_tag() -> std::io::Result<u128> {
    let mut bytes = [0u8; 16];
    let mut filled = 0;
    while filled < bytes.len() {
        match rustix::rand::getrandom(&mut bytes[filled..], rustix::rand::GetRandomFlags::empty()) {
            Ok(0) => return Err(std::io::Error::other("no random bytes for an object tag")),
            Ok(read) => filled += read,
            Err(rustix::io::Errno::INTR) => {}
            Err(error) => return Err(error.into()),
        }
    }
    Ok(u128::from_be_bytes(bytes))
}

fn read_version(file: &File) -> std::io::Result<u128> {
    let mut bytes = [0u8; 16];
    let size = rustix::fs::fgetxattr(file, VERSION, &mut bytes)?;
    if size != bytes.len() {
        return Err(std::io::Error::other("invalid storage version"));
    }
    Ok(u128::from_be_bytes(bytes))
}

#[cfg(any(test, feature = "writer-support"))]
fn set_version(file: &File, version: u128) -> std::io::Result<()> {
    rustix::fs::fsetxattr(
        file,
        VERSION,
        &version.to_be_bytes(),
        rustix::fs::XattrFlags::empty(),
    )?;
    Ok(())
}

fn version_tag(version: u128) -> String {
    format!("\"{version:x}\"")
}

/// The e-tag `LocalFileSystem` reports for the same file, so reads and
/// conditional writes compare equal values.
pub fn e_tag(meta: &Metadata) -> String {
    format!(
        "\"{:x}-{:x}-{:x}\"",
        meta.ino(),
        micros(modified(meta)),
        meta.len()
    )
}

fn modified(meta: &Metadata) -> SystemTime {
    meta.modified().unwrap_or(UNIX_EPOCH)
}

fn micros(at: SystemTime) -> u128 {
    at.duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_micros()
}

#[cfg(feature = "writer-support")]
fn sync_file(file: &File, path: &std::path::Path) -> std::io::Result<()> {
    file.sync_all()?;
    point(Point::Synced(file), path)
}

/// A named point of the write and delete paths, where a test build records
/// what happened (the sync log of `test-store`) or stops the process (the
/// pauses and holds of this file's tests). A shipping build does nothing.
#[cfg(feature = "writer-support")]
#[derive(Clone, Copy)]
#[cfg_attr(not(feature = "test-store"), allow(dead_code))]
enum Point<'a> {
    /// The staged bytes are written, before their version and sync.
    Staged,
    /// The staged file is versioned and synced.
    Versioned,
    /// The staged file is about to be published with `payload`.
    Publishing {
        staged: &'a std::path::Path,
        payload: &'a PutPayload,
    },
    /// The object is locked and about to be replaced by the staged file.
    Renaming,
    /// The published inode still carries its writer's staging lock, which
    /// locks the object until the writer drops it.
    StageLocked,
    StageUnlocked,
    /// Published, before the parent directory is synced.
    Published,
    /// An object opened for its lock, not yet locked.
    Opened,
    Locked,
    Unlocked,
    /// A create is about to report that its object already exists.
    Existing,
    Unlinked,
    /// A delete found its object already unlinked by an earlier one.
    Removed,
    /// A delete's parent directory is left to its cleanup batch to sync.
    Batched,
    /// A mutation is about to report success: `put`, `delete`, a `deferred`
    /// delete of a cleanup batch, or the `cleanup` batch itself.
    Acknowledged(&'static str),
    Synced(&'a File),
}

/// Passes `point` of the object at `path` to the test hooks of this build.
#[cfg(feature = "writer-support")]
fn point(point: Point<'_>, path: &std::path::Path) -> std::io::Result<()> {
    #[cfg(test)]
    tests::point(point, path);
    #[cfg(feature = "test-store")]
    {
        use super::test_store::sync;
        match point {
            Point::Publishing { staged, payload } => sync::publishing(path, staged, payload)?,
            Point::StageLocked => sync::stage_locked(path)?,
            Point::StageUnlocked => sync::stage_unlocked(path)?,
            Point::Locked => sync::locked(path)?,
            Point::Unlocked => sync::unlocked(path)?,
            Point::Existing => sync::existing(path)?,
            Point::Unlinked | Point::Removed => sync::unlinked(path)?,
            Point::Acknowledged(operation) => sync::acknowledged(operation, path)?,
            Point::Synced(file)
                if std::env::var_os(fyrr_core::knobs::Knob::SyncLog.variable()).is_some() =>
            {
                sync::synced(path, file.metadata()?.is_dir())?;
            }
            _ => {}
        }
    }
    #[cfg(not(any(test, feature = "test-store")))]
    let _ = (point, path);
    Ok(())
}

/// Whether `error` says no object can be at a key: nothing is there, its name is
/// longer than the filesystem holds, it is a directory, or a component above it
/// is a file.
#[cfg(feature = "writer-support")]
fn no_object(error: &std::io::Error) -> bool {
    matches!(
        error.kind(),
        ErrorKind::NotFound
            | ErrorKind::InvalidFilename
            | ErrorKind::IsADirectory
            | ErrorKind::NotADirectory
    )
}

/// `found`, with a key no object can be at answered as missing.
#[cfg(feature = "writer-support")]
fn absent<T>(found: std::io::Result<Option<T>>) -> std::io::Result<Option<T>> {
    match found {
        Err(error) if no_object(&error) => Ok(None),
        found => found,
    }
}

fn failure(target: &std::path::Path, error: std::io::Error) -> Error {
    let path = target.display().to_string();
    let source = Box::new(error);
    match source.kind() {
        ErrorKind::NotFound => Error::NotFound { path, source },
        // `link` refuses an existing target even without the lock.
        ErrorKind::AlreadyExists => Error::AlreadyExists { path, source },
        _ => Error::Generic {
            store: STORE,
            source,
        },
    }
}

fn unsupported(operation: &str) -> Error {
    Error::NotSupported {
        source: format!("{operation} is not used on fyrr local storage").into(),
    }
}

/// Create a missing private directory. An existing entry that is not a
/// private directory returns `InvalidInput`.
pub fn private_directory(directory: &std::path::Path) -> std::io::Result<()> {
    use std::os::unix::fs::DirBuilderExt;
    match verify_existing_private_directory(directory) {
        Err(error) if error.kind() == ErrorKind::NotFound => {
            std::fs::DirBuilder::new()
                .recursive(true)
                .mode(0o700)
                .create(directory)?;
            verify_existing_private_directory(directory)
        }
        result => result,
    }
}

fn verify_existing_private_directory(directory: &std::path::Path) -> std::io::Result<()> {
    // A trailing slash or `/.` makes even symlink_metadata follow the last link.
    let meta = std::fs::symlink_metadata(directory.components().as_path())?;
    if is_private_directory(&meta) {
        Ok(())
    } else {
        Err(std::io::Error::new(
            ErrorKind::InvalidInput,
            "storage_unavailable",
        ))
    }
}

/// The one rule for a directory private to this process: `meta`, read without
/// following a symlink (so a symlink is not a directory), is a directory that
/// this process's effective user ID owns, with no group or other permission
/// bits. The effective user ID is the owner of what the process creates.
pub fn is_private_directory(meta: &std::fs::Metadata) -> bool {
    private_directory_of(meta, rustix::process::geteuid().as_raw())
}

fn private_directory_of(meta: &std::fs::Metadata, uid: u32) -> bool {
    use std::os::unix::fs::MetadataExt;
    meta.is_dir() && meta.uid() == uid && meta.mode() & 0o077 == 0
}

#[cfg(not(feature = "writer-support"))]
fn read_only_unsupported() -> Error {
    Error::NotSupported {
        source: "read-only reader build".into(),
    }
}

#[async_trait::async_trait]
impl ObjectStore for LocalStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        #[cfg(feature = "writer-support")]
        {
            if !opts.attributes.is_empty() {
                return Err(Error::NotImplemented {
                    operation: "`put_opts` with `opts.attributes` specified".into(),
                    implementer: STORE.into(),
                });
            }
            let location = location.clone();
            self.blocking(move |store| store.put_blocking(&location, payload, opts.mode))
                .await
        }
        #[cfg(not(feature = "writer-support"))]
        {
            let _ = (location, payload, opts);
            Err(read_only_unsupported())
        }
    }

    /// Multipart uploads bypass the conditional-write path; fyrr's control
    /// objects never use them.
    async fn put_multipart_opts(
        &self,
        _: &Path,
        _: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        Err(unsupported("multipart upload"))
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        let location = location.clone();
        self.blocking(move |store| store.get_blocking(location, options))
            .await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        #[cfg(feature = "writer-support")]
        {
            let store = self.clone();
            locations
                .map(move |location| {
                    let store = store.clone();
                    async move {
                        let location = location?;
                        store
                            .blocking(move |store| {
                                store.delete_blocking(&location).map(|()| location)
                            })
                            .await
                    }
                })
                .buffered(DELETE_CONCURRENCY)
                .boxed()
        }
        #[cfg(not(feature = "writer-support"))]
        {
            let _ = locations;
            stream::once(async { Err(read_only_unsupported()) }).boxed()
        }
    }

    /// Ordered by path, as S3 lists; no prefix lists the root. This listing and
    /// the delimited one check their entries on a blocking thread of the Tokio
    /// runtime, so they need one (#399, N78).
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        let listing = self.inner.list(Some(prefix.unwrap_or(&self.root)));
        let store = self.clone();
        stream::once(async move {
            let listed = listing.try_collect().await?;
            // The checks open each directory and look at each file: off the runtime,
            // as every other filesystem call of this store.
            let objects = store
                .listing(move |store, abandoned| {
                    let mut objects = store.current(listed, abandoned)?;
                    objects.sort_by(|a, b| a.location.cmp(&b.location));
                    Ok(objects)
                })
                .await?;
            Ok::<_, Error>(stream::iter(objects.into_iter().map(Ok)))
        })
        .try_flatten()
        .boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        let prefix = prefix.unwrap_or(&self.root);
        let mut result = self.inner.list_with_delimiter(Some(prefix)).await?;
        // The checks open each directory: off the runtime, as in `list`.
        self.listing(move |store, abandoned| {
            result.objects = store.current(result.objects, abandoned)?;
            // Neither the staging directory nor a file of an older release is an object prefix.
            result
                .common_prefixes
                .retain(|prefix| !store.is_internal(prefix));
            let mut kept = Vec::with_capacity(result.common_prefixes.len());
            // The prefixes share the directory they are in: walk to it once, as
            // `current` does for objects, and open each prefix in it as `chain`
            // opens a directory, not again from the root for each (#916, R1-13).
            let mut walked: Option<(Vec<String>, Vec<Directory>)> = None;
            for prefix in std::mem::take(&mut result.common_prefixes) {
                stop_if(abandoned)?;
                #[cfg(all(test, feature = "writer-support"))]
                tests::directory_hook(&store.inner.path_to_filesystem(&prefix)?);
                let mut names = store.names(&prefix)?;
                let name = names.pop().expect("a prefix has a name");
                let failed = |error| match store.inner.path_to_filesystem(&prefix) {
                    Ok(path) => failure(&path, error),
                    Err(error) => error,
                };
                if walked.as_ref().is_none_or(|(known, _)| *known != names) {
                    walked = match store.chain(&names, false) {
                        Ok(chain) => Some((names, chain)),
                        // Removed since the walk: not listed, as a removed file is not.
                        Err(error) if error.kind() == ErrorKind::NotFound => continue,
                        Err(error) => return Err(failed(error)),
                    };
                }
                let above = walked
                    .as_ref()
                    .and_then(|(_, chain)| chain.last())
                    .expect("the chain starts at the root");
                match Self::descend(above, &name, false) {
                    Ok(_) => kept.push(prefix),
                    Err(error) if error.kind() == ErrorKind::NotFound => {}
                    Err(error) => return Err(failed(error)),
                }
            }
            result.common_prefixes = kept;
            result.objects.sort_by(|a, b| a.location.cmp(&b.location));
            result.common_prefixes.sort();
            Ok(result)
        })
        .await
    }

    /// fyrr never copies control objects through this store.
    async fn copy_opts(&self, _: &Path, _: &Path, _: CopyOptions) -> Result<()> {
        Err(unsupported("copy"))
    }
}

#[cfg(test)]
#[tokio::test]
async fn local_pages_resume_across_directory_buffers() {
    use super::listing::Position;
    let root = std::env::temp_dir().join(format!("fyrr-pages-{:x}", new_tag().unwrap()));
    private_directory(&root).unwrap();
    let store = LocalStore::open(&root).unwrap();
    let directory = root.join("namespaces");
    std::fs::create_dir(&directory).unwrap();
    let expected: Vec<_> = (0..1001).map(|i| format!("n{i:04}")).collect();
    for name in &expected {
        std::fs::create_dir(directory.join(name)).unwrap();
    }
    let mut names = Vec::new();
    let mut cursor = None;
    loop {
        let (page, next) = store
            .public_page("n".into(), 37, cursor)
            .await
            .unwrap()
            .unwrap();
        names.extend(page);
        assert!(names.len() <= expected.len());
        let Some(Position::Local(position)) = next else {
            break;
        };
        cursor = Some(position);
    }
    names.sort();
    assert_eq!(names, expected);
    std::fs::remove_dir_all(root).unwrap();
}

#[cfg(test)]
#[tokio::test]
async fn small_whole_reads_return_inline_bytes_and_honor_the_version() {
    use object_store::ObjectStoreExt;
    use std::os::unix::fs::DirBuilderExt;

    let root = std::env::temp_dir().join(format!("fyrr-get-{:x}", new_tag().unwrap()));
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(&root)
        .unwrap();
    let store = LocalStore::open(&root).unwrap();
    let path = store.root().clone().join("head.json");
    let size = 64 * 1024;
    let bytes = vec![42; usize::try_from(size).unwrap()];
    let mut file = File::create(root.join("head.json")).unwrap();
    std::io::Write::write_all(&mut file, &bytes).unwrap();
    set_version(&file, 42).unwrap();
    for range in [None, Some((0..size).into())] {
        let options = GetOptions {
            range,
            ..Default::default()
        };
        let result = store.get_opts(&path, options).await.unwrap();
        assert!(matches!(result.payload, GetResultPayload::Stream(_)));
        assert_eq!(result.meta.e_tag, Some(version_tag(42)));
        assert_eq!(result.bytes().await.unwrap(), bytes);
    }
    let options = GetOptions {
        if_none_match: Some(version_tag(42)),
        ..Default::default()
    };
    assert!(matches!(
        store.get_opts(&path, options).await,
        Err(Error::NotModified { .. })
    ));
    for options in [
        GetOptions {
            head: true,
            ..Default::default()
        },
        GetOptions {
            range: Some((0..1).into()),
            ..Default::default()
        },
    ] {
        assert!(matches!(
            store.get_opts(&path, options).await.unwrap().payload,
            GetResultPayload::File(..)
        ));
    }
    file.set_len(size + 1).unwrap();
    assert!(matches!(
        store.get(&path).await.unwrap().payload,
        GetResultPayload::File(..)
    ));
    std::fs::remove_dir_all(root).unwrap();
}

#[cfg(all(test, feature = "writer-support"))]
mod tests;

#[cfg(all(test, not(feature = "writer-support")))]
mod read_only_tests {
    use super::*;
    use object_store::ObjectStoreExt;
    use std::os::unix::fs::DirBuilderExt;

    #[tokio::test]
    async fn mutating_methods_return_not_supported_in_reader_only_build() {
        let root = std::env::temp_dir().join(format!(
            "fyrr-local-ro-{}-{:x}",
            std::process::id(),
            new_tag().unwrap()
        ));
        let missing = LocalStore::open(&root).unwrap_err();
        assert_eq!(missing.kind(), ErrorKind::NotFound);
        assert!(
            !root.exists(),
            "reader-only open must not create a missing local storage root"
        );

        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&root)
            .unwrap();
        let store = LocalStore::open(&root).unwrap();
        let target = store.root().clone().join("namespaces/ro/head.json");
        let other = store.root().clone().join("namespaces/ro/other.json");

        assert!(matches!(
            store
                .put_opts(
                    &target,
                    PutPayload::from_static(b"{}"),
                    PutOptions::default()
                )
                .await,
            Err(Error::NotSupported { .. })
        ));
        assert!(matches!(
            store
                .put_multipart_opts(&target, PutMultipartOptions::default())
                .await,
            Err(Error::NotSupported { .. })
        ));
        let target_for_delete = target.clone();
        let deleted: Vec<Result<Path>> = store
            .delete_stream(stream::once(async move { Ok(target_for_delete) }).boxed())
            .collect()
            .await;
        assert_eq!(deleted.len(), 1);
        assert!(matches!(deleted[0], Err(Error::NotSupported { .. })));
        assert!(matches!(
            store.delete(&target).await,
            Err(Error::NotSupported { .. })
        ));
        assert!(matches!(
            store
                .copy_opts(&target, &other, CopyOptions::default())
                .await,
            Err(Error::NotSupported { .. })
        ));
        assert!(matches!(
            store.rename(&target, &other).await,
            Err(Error::NotSupported { .. })
        ));

        assert!(std::fs::read_dir(&root).unwrap().next().is_none());
        std::fs::remove_dir(&root).unwrap();
    }
}

#[cfg(all(feature = "test-store", feature = "writer-support"))]
pub(super) mod fixture;
