//! Fixed operator event text. Arguments are borrowed until the synchronous write ends.
use std::sync::atomic::{AtomicBool, Ordering};

static SILENT: AtomicBool = AtomicBool::new(false);

/// Suppress operator events for the rest of this CLI process, keeping errors visible.
pub(crate) fn silence() {
    SILENT.store(true, Ordering::Relaxed);
}

#[inline]
#[allow(clippy::print_stderr)]
pub(crate) fn emit(event: std::fmt::Arguments<'_>) {
    if !SILENT.load(Ordering::Relaxed) {
        eprintln!("{event}");
    }
}

pub(crate) fn micros(duration: std::time::Duration) -> u64 {
    u64::try_from(duration.as_micros()).unwrap_or(u64::MAX)
}
