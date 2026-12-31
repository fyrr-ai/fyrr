//! Helpers the unit tests of this crate share.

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
