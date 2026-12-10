//! The environment variables through which a test steers fyrr's executables. Each is listed
//! here once. Release builds read none of them: [`Knob::value`] and [`Knob::set`] answer only in
//! debug builds, and `SyncLog` is read only by builds with the feature `test-store`.
//!
//! `FYRR_TEST_CLOCK_FILE` is not listed: the release guard (`scripts/lib.sh`, `scripts/release`)
//! rejects a binary that contains its name, and only the `test-clock` build of
//! [`crate::clock`] reads it.

/// A variable a test sets in the environment of an executable it starts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Knob {
    /// The rows a maintenance step encodes; with it, an encoded, copied or merged row costs one
    /// and the rest nothing, so that a test does not depend on how fast its host is.
    StepRows,
    /// With `StepRows`: the bytes of full-text files that cost as much as a row.
    TextRowBytes,
    /// The vector index steps after which a run ends them, so that a test can leave an index
    /// between two models.
    VectorSteps,
    /// The most partitions a model grows to, as if training more did not fit a step.
    ModelPartitions,
    /// A restore takes the file lists of the indexes as unknown, as a listing that failed at
    /// commit leaves them.
    IndexFilesUnknown,
    /// A publication that would read a file back to take its digest fails.
    NoReadBack,
    /// The wait before a sidecar is tried again, in milliseconds.
    SidecarRetryMs,
    /// The bytes of sidecars a process holds at once.
    SidecarBudgetBytes,
    /// The log of fsyncs and publication boundaries (`test-store`).
    SyncLog,
}

impl Knob {
    /// The name of its variable.
    #[must_use]
    pub const fn variable(self) -> &'static str {
        match self {
            Self::StepRows => "FYRR_TEST_STEP_ROWS",
            Self::TextRowBytes => "FYRR_TEST_TEXT_ROW_BYTES",
            Self::VectorSteps => "FYRR_TEST_VECTOR_STEPS",
            Self::ModelPartitions => "FYRR_TEST_MODEL_PARTITIONS",
            Self::IndexFilesUnknown => "FYRR_TEST_INDEX_FILES_UNKNOWN",
            Self::NoReadBack => "FYRR_TEST_NO_READ_BACK",
            Self::SidecarRetryMs => "FYRR_TEST_SIDECAR_RETRY_MS",
            Self::SidecarBudgetBytes => "FYRR_TEST_SIDECAR_BUDGET_BYTES",
            Self::SyncLog => "FYRR_TEST_SYNC_LOG",
        }
    }

    /// Its value in a debug build; `None` when it is unset or does not parse, and in release
    /// builds.
    #[must_use]
    pub fn value<T: std::str::FromStr>(self) -> Option<T> {
        if !cfg!(debug_assertions) {
            return None;
        }
        std::env::var(self.variable()).ok()?.parse().ok()
    }

    /// Whether it is set, in a debug build; never in release builds.
    #[must_use]
    pub fn set(self) -> bool {
        cfg!(debug_assertions) && std::env::var_os(self.variable()).is_some()
    }
}
