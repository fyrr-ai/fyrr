//! Mutexes of this crate.
use std::sync::{Mutex, MutexGuard};

/// Fail on poison.
#[track_caller]
pub(crate) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().expect("reader mutex poisoned")
}
