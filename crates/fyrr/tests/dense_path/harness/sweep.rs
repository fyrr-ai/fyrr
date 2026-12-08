//! Sweeps of a fault over every write position: positions run a few at a
//! time, each on a thread with a runtime and a test clock of its own.
use super::*;
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

thread_local! {
    /// The test clock of the sweep position that runs on this thread.
    static POSITION_CLOCK: RefCell<Option<PathBuf>> = const { RefCell::new(None) };
}

/// Gives `command` the test clock of the sweep position on this thread, if any.
pub(super) fn position_clock(command: &mut Command) {
    POSITION_CLOCK.with_borrow(|clock| {
        if let Some(clock) = clock {
            command.env("FYRR_TEST_CLOCK_FILE", clock);
        }
    });
}

/// Advances the test clock that the commands of this thread read: the one of
/// its sweep position, else the one of the test.
pub(super) fn advance(duration: Duration) {
    let Some(clock) = POSITION_CLOCK.with_borrow(Clone::clone) else {
        fyrr_core::clock::advance(duration).unwrap();
        return;
    };
    let offset: u64 = std::fs::read_to_string(&clock)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    let next = offset + u64::try_from(duration.as_millis()).unwrap();
    // Commands read the clock while it moves: a rename shows them all of it.
    let temporary = PathBuf::from(format!("{}.tmp", clock.display()));
    std::fs::write(&temporary, next.to_string()).unwrap();
    std::fs::rename(&temporary, &clock).unwrap();
}

/// What a position of a [`sweep`] found.
pub(super) enum Position<T> {
    /// The fault hit a write: the next position can hit one too.
    Cut(T),
    /// The fault hit nothing: no later position can.
    Last(T),
}

/// How many positions a sweep runs at once: `FYRR_TEST_SWEEP_JOBS`, else 2,
/// never more than the host's parallelism.
fn jobs() -> usize {
    let wanted = std::env::var("FYRR_TEST_SWEEP_JOBS").map_or(2, |jobs| {
        jobs.parse()
            .ok()
            .filter(|&jobs| jobs > 0)
            .expect("FYRR_TEST_SWEEP_JOBS: a positive number")
    });
    wanted.min(std::thread::available_parallelism().map_or(1, usize::from))
}

/// Runs `case` at the positions 0, 1, … up to the first that is
/// [`Position::Last`], a few at a time (see [`jobs`]), and gives what each
/// found, in position order.
///
/// Each position runs on a thread of its own, in a runtime of its own, with a
/// test clock of its own that starts where the test's is: one that advances it
/// expires no lease of another. Commands of `host_command` and `run_with` read
/// it, and so does [`advance`]. Positions are as independent as what `case`
/// shares, so it must make a fixture of its own.
///
/// A position past the last may run; what it found is dropped. After a failed
/// position no other starts, those that run end, and every failed position up
/// to the last is reported together, in position order.
pub(super) fn sweep<T: Send, F: Future<Output = Position<T>>>(
    case: impl Fn(usize) -> F + Sync,
) -> Vec<T> {
    let test_clock = std::env::var_os("FYRR_TEST_CLOCK_FILE").map(PathBuf::from);
    let next = AtomicUsize::new(0);
    // The first position that was last.
    let last = AtomicUsize::new(usize::MAX);
    let failed = AtomicBool::new(false);
    let found = Mutex::new(BTreeMap::new());
    std::thread::scope(|scope| {
        for _ in 0..jobs() {
            scope.spawn(|| {
                loop {
                    let position = next.fetch_add(1, Ordering::SeqCst);
                    if position > last.load(Ordering::SeqCst) || failed.load(Ordering::SeqCst) {
                        break;
                    }
                    let clock = test_clock.as_ref().map(|test_clock| {
                        let clock =
                            PathBuf::from(format!("{}.position-{position}", test_clock.display()));
                        std::fs::copy(test_clock, &clock).unwrap();
                        clock
                    });
                    POSITION_CLOCK.set(clock.clone());
                    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        tokio::runtime::Builder::new_multi_thread()
                            .worker_threads(2)
                            .enable_all()
                            .build()
                            .unwrap()
                            .block_on(case(position))
                    }));
                    POSITION_CLOCK.set(None);
                    if let Some(clock) = clock {
                        std::fs::remove_file(clock).unwrap();
                    }
                    match &outcome {
                        Ok(Position::Last(_)) => {
                            last.fetch_min(position, Ordering::SeqCst);
                        }
                        Ok(Position::Cut(_)) => {}
                        Err(_) => failed.store(true, Ordering::SeqCst),
                    }
                    found.lock().unwrap().insert(position, outcome);
                }
            });
        }
    });
    let last = last.into_inner();
    let mut kept = Vec::new();
    let mut failures = Vec::new();
    for (position, outcome) in found.into_inner().unwrap() {
        if position > last {
            break;
        }
        match outcome {
            Ok(Position::Cut(value) | Position::Last(value)) => kept.push(value),
            Err(panic) => {
                let message = panic
                    .downcast_ref::<String>()
                    .map(String::as_str)
                    .or_else(|| panic.downcast_ref::<&str>().copied())
                    .unwrap_or("a panic without a message");
                failures.push(format!("position {position}: {message}"));
            }
        }
    }
    assert!(
        failures.is_empty(),
        "{} positions failed:\n{}",
        failures.len(),
        failures.join("\n")
    );
    assert!(last != usize::MAX, "no position was the last");
    kept
}
