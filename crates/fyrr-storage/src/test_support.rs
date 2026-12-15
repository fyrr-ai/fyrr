//! Helpers the unit tests of this crate share.

use std::ops::Deref;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

/// A scratch directory removed on drop, on pass and panic alike.
#[must_use]
pub(crate) struct TempDir {
    path: PathBuf,
}

impl TempDir {
    /// A unique path under `target/lance-pin` with `prefix`.
    pub(crate) fn lance_pin(prefix: &str) -> Self {
        static SERIAL: AtomicU64 = AtomicU64::new(0);
        let parent = crate::repo().join("target/lance-pin");
        std::fs::create_dir_all(&parent).unwrap();
        let path = parent.join(format!(
            "{prefix}-{}-{}-{}",
            std::process::id(),
            fyrr_core::clock::now().timestamp_nanos_opt().unwrap(),
            SERIAL.fetch_add(1, Ordering::Relaxed),
        ));
        Self { path }
    }
}

impl Deref for TempDir {
    type Target = Path;

    fn deref(&self) -> &Self::Target {
        &self.path
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}
