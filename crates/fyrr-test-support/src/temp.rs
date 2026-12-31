//! RAII temporary directory removed on drop (both pass and panic).

use std::ffi::OsStr;
use std::ops::Deref;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

static SERIAL: AtomicU64 = AtomicU64::new(0);

/// A unique scratch directory removed automatically on drop.
#[must_use]
#[derive(Debug)]
pub struct TempDir {
    path: PathBuf,
}

impl TempDir {
    #[allow(clippy::disallowed_methods)] // Non-semantic uniqueness salt for test scratch paths.
    fn unique_path(parent: &Path, prefix: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos());
        let serial = SERIAL.fetch_add(1, Ordering::Relaxed);
        parent.join(format!("{prefix}-{}-{nanos}-{serial}", std::process::id(),))
    }

    /// Allocates a unique path under `std::env::temp_dir()` without creating it.
    pub fn new(prefix: &str) -> Self {
        Self {
            path: Self::unique_path(&std::env::temp_dir(), prefix),
        }
    }

    /// Allocates a unique path under `parent` (ensuring `parent` exists) without creating the leaf.
    pub fn in_dir(parent: &Path, prefix: &str) -> Self {
        if let Err(err) = std::fs::create_dir_all(parent) {
            panic!("create {}: {err}", parent.display());
        }
        Self {
            path: Self::unique_path(parent, prefix),
        }
    }

    /// Creates a unique directory under `parent`.
    pub fn create_in(parent: &Path, prefix: &str) -> Self {
        if let Err(err) = std::fs::create_dir_all(parent) {
            panic!("create {}: {err}", parent.display());
        }
        loop {
            let path = Self::unique_path(parent, prefix);
            match std::fs::create_dir(&path) {
                Ok(()) => return Self { path },
                Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(err) => panic!("create {}: {err}", path.display()),
            }
        }
    }

    /// Borrows the directory path.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl Deref for TempDir {
    type Target = Path;

    fn deref(&self) -> &Self::Target {
        &self.path
    }
}

impl AsRef<Path> for TempDir {
    fn as_ref(&self) -> &Path {
        &self.path
    }
}

impl AsRef<OsStr> for TempDir {
    fn as_ref(&self) -> &OsStr {
        self.path.as_os_str()
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}
