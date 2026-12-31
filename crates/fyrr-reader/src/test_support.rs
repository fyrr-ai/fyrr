//! Helpers the unit tests of this crate share.

use std::time::{Duration, Instant};

/// A scratch directory removed on drop, on pass and panic alike.
pub(crate) struct TempDir(fyrr_test_support::temp::TempDir);

impl TempDir {
    /// A unique path under `target/lance-pin` with `prefix`.
    pub(crate) fn lance_pin(prefix: &str) -> Self {
        Self(fyrr_test_support::temp::TempDir::in_dir(
            &crate::repo().join("target/lance-pin"),
            prefix,
        ))
    }
}

impl std::ops::Deref for TempDir {
    type Target = std::path::Path;

    fn deref(&self) -> &Self::Target {
        &self.0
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
