//! Helpers the unit tests of this crate share.

use std::ffi::OsStr;
use std::ops::Deref;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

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

/// Awaits `probe` every `interval` until it succeeds, and answers its value;
/// fails the test once `timeout` passes, with what the probe last observed.
/// A test waits for what it can observe, not for a time it guesses, and goes
/// on as soon as the condition holds. The same shape as the `fyrr` binary
/// tests' `wait_until_async`.
pub(crate) async fn wait_until_async<T, E: std::fmt::Debug>(
    what: &str,
    timeout: Duration,
    interval: Duration,
    mut probe: impl AsyncFnMut() -> Result<T, E>,
) -> T {
    let deadline = Instant::now() + timeout;
    loop {
        match probe().await {
            Ok(value) => return value,
            Err(last) if Instant::now() >= deadline => {
                panic!("timed out after {timeout:?} waiting until {what}; last observed: {last:?}")
            }
            Err(_) => tokio::time::sleep(interval).await,
        }
    }
}
