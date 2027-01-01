//! Wall time for persisted timestamps and validity decisions. Monotonic timers,
//! Tokio scheduling and external identity-provider clocks remain independent.

use chrono::{DateTime, Utc};

#[cfg(all(feature = "test-clock", not(debug_assertions)))]
compile_error!("test-clock must not be enabled in shipping builds");

/// The real wall clock, with a forward-only offset in instrumented test builds.
pub fn now() -> DateTime<Utc> {
    #[cfg(any(test, feature = "test-clock"))]
    if let Some(virtual_now) = test_clock::virtual_now() {
        return virtual_now;
    }
    #[allow(clippy::disallowed_methods)]
    let real: DateTime<Utc> = std::time::SystemTime::now().into();
    #[cfg(feature = "test-clock")]
    {
        real + chrono::Duration::milliseconds(test_clock::offset())
    }
    #[cfg(not(feature = "test-clock"))]
    real
}

#[cfg(feature = "test-clock")]
pub use test_clock::{VirtualClock, advance, park, parked, resume};

/// Whether a test parks the background loop `name` at this turn boundary: the
/// caller waits here, between two turns, while it is `true`. Only instrumented
/// test builds have it ([`park`]); elsewhere it is `false` and compiles away.
#[cfg(feature = "test-clock")]
pub fn park_wanted(name: &str) -> bool {
    test_clock::park_wanted(name)
}

/// Whether a test parks the background loop `name` at this turn boundary.
#[cfg(not(feature = "test-clock"))]
#[inline(always)]
pub const fn park_wanted(_name: &str) -> bool {
    false
}

/// Whether a test asks the background loop `name` to park, without saying that it has: what
/// waits for every task of that loop to reach a boundary asks this first.
#[cfg(feature = "test-clock")]
pub fn park_asked(name: &str) -> bool {
    test_clock::park_asked(name)
}

/// Whether a test asks the background loop `name` to park.
#[cfg(not(feature = "test-clock"))]
#[inline(always)]
pub const fn park_asked(_name: &str) -> bool {
    false
}

/// Whether this build parks loops for tests at all.
pub const PARKS: bool = cfg!(feature = "test-clock");

#[cfg(any(test, feature = "test-clock"))]
mod test_clock {
    use chrono::{DateTime, TimeDelta, Utc};
    use std::cell::Cell;
    use std::io;
    use std::marker::PhantomData;
    use std::os::unix::fs::PermissionsExt;
    use std::path::Path;
    use std::rc::Rc;
    use std::sync::atomic::{AtomicI64, Ordering};
    use std::time::Duration;

    thread_local! {
        static VIRTUAL_NOW: Cell<Option<DateTime<Utc>>> = const { Cell::new(None) };
        static TICK: Cell<TimeDelta> = const { Cell::new(TimeDelta::zero()) };
    }

    pub(super) fn virtual_now() -> Option<DateTime<Utc>> {
        let at = VIRTUAL_NOW.get()?;
        VIRTUAL_NOW.set(Some(at + TICK.get()));
        Some(at)
    }

    /// Thread-local virtual wall clock for deterministic in-process tests.
    /// Restores the previous clock state on drop; `!Send` so it stays on the
    /// current-thread test runtime that installed it.
    #[cfg_attr(not(feature = "test-clock"), allow(dead_code))]
    #[derive(Debug)]
    pub struct VirtualClock {
        previous: Option<DateTime<Utc>>,
        _local: PhantomData<Rc<()>>,
    }

    #[cfg_attr(not(feature = "test-clock"), allow(dead_code))]
    impl VirtualClock {
        pub fn start(at: DateTime<Utc>) -> Self {
            let previous = VIRTUAL_NOW.with(|cell| cell.replace(Some(at)));
            Self {
                previous,
                _local: PhantomData,
            }
        }

        pub fn now(&self) -> DateTime<Utc> {
            VIRTUAL_NOW.with(Cell::get).unwrap_or(DateTime::UNIX_EPOCH)
        }

        pub fn set(&self, at: DateTime<Utc>) {
            VIRTUAL_NOW.with(|cell| cell.set(Some(at)));
        }

        /// Advance after every reading, so a deadline can pass between two checks.
        pub fn tick(&self, delta: TimeDelta) {
            TICK.set(delta);
        }

        pub fn advance(&self, delta: TimeDelta) {
            VIRTUAL_NOW.with(|cell| {
                if let Some(current) = cell.get() {
                    cell.set(Some(current + delta));
                }
            });
        }
    }

    impl Drop for VirtualClock {
        fn drop(&mut self) {
            VIRTUAL_NOW.with(|cell| cell.set(self.previous));
            TICK.set(TimeDelta::zero());
        }
    }

    #[cfg(feature = "test-clock")]
    static OFFSET: AtomicI64 = AtomicI64::new(0);

    fn read(path: &Path, previous: &AtomicI64) -> io::Result<i64> {
        let value: i64 = std::fs::read_to_string(path)?
            .trim()
            .parse()
            .map_err(|_| io::Error::other("invalid test clock offset"))?;
        if !(0..=chrono::Duration::days(3650).num_milliseconds()).contains(&value) {
            return Err(io::Error::other("test clock offset is out of range"));
        }
        Ok(previous.fetch_max(value, Ordering::SeqCst).max(value))
    }

    #[cfg(feature = "test-clock")]
    pub(super) fn offset() -> i64 {
        let Some(path) = std::env::var_os("FYRR_TEST_CLOCK_FILE") else {
            return 0;
        };
        read(Path::new(&path), &OFFSET)
            .unwrap_or_else(|_| panic!("cannot read the test clock offset"))
    }

    fn advance_file(path: &Path, previous: &AtomicI64, duration: Duration) -> io::Result<()> {
        let millis = i64::try_from(duration.as_millis())
            .map_err(|_| io::Error::other("test clock advance is out of range"))?;
        let value = read(path, previous)?
            .checked_add(millis)
            .filter(|value| *value <= chrono::Duration::days(3650).num_milliseconds())
            .ok_or_else(|| io::Error::other("test clock advance is out of range"))?;
        // One controller per fixture writes; all child processes only read.
        // Rename makes every read see one complete offset.
        let temporary = path.with_extension(format!("{}-tmp", std::process::id()));
        std::fs::write(&temporary, value.to_string())?;
        std::fs::set_permissions(&temporary, std::fs::Permissions::from_mode(0o600))?;
        std::fs::rename(&temporary, path)?;
        previous.fetch_max(value, Ordering::SeqCst);
        Ok(())
    }

    /// Advance this fixture's wall time. Sleeps and operation timeouts stay real.
    #[cfg(feature = "test-clock")]
    pub fn advance(duration: Duration) -> io::Result<()> {
        let path = std::env::var_os("FYRR_TEST_CLOCK_FILE")
            .ok_or_else(|| io::Error::other("test clock requires scripts/ci"))?;
        advance_file(Path::new(&path), &OFFSET, duration)
    }

    /// The file beside this fixture's clock that `what` names for the loop `name`.
    #[cfg(feature = "test-clock")]
    fn park_file(what: &str, name: &str) -> Option<std::path::PathBuf> {
        let clock = std::env::var_os("FYRR_TEST_CLOCK_FILE")?;
        let mut path = clock;
        path.push(format!(".{what}-{name}"));
        Some(path.into())
    }

    /// Asks the loop `name` of every process of this fixture to park at its
    /// next turn boundary; [`parked`] says when one has.
    #[cfg(feature = "test-clock")]
    pub fn park(name: &str) -> io::Result<()> {
        let path = park_file("park", name).ok_or_else(|| io::Error::other("no test clock"))?;
        std::fs::write(path, b"")
    }

    /// Whether the loop `name` waits at its turn boundary.
    #[cfg(feature = "test-clock")]
    pub fn parked(name: &str) -> bool {
        park_file("parked", name).is_some_and(|path| path.exists())
    }

    /// Lets the loop `name` go on from its turn boundary, and forgets that it
    /// was parked, so that a later [`parked`] sees only a new park.
    #[cfg(feature = "test-clock")]
    pub fn resume(name: &str) -> io::Result<()> {
        for what in ["park", "parked"] {
            let path = park_file(what, name).ok_or_else(|| io::Error::other("no test clock"))?;
            match std::fs::remove_file(path) {
                Err(error) if error.kind() != io::ErrorKind::NotFound => return Err(error),
                _ => {}
            }
        }
        Ok(())
    }

    /// Whether [`park`] asks the loop `name` to park.
    #[cfg(feature = "test-clock")]
    pub(super) fn park_asked(name: &str) -> bool {
        park_file("park", name).is_some_and(|path| path.exists())
    }

    /// The loop's side of [`park`]: while asked, it says it is parked.
    #[cfg(feature = "test-clock")]
    pub(super) fn park_wanted(name: &str) -> bool {
        let (Some(asked), Some(parked)) = (park_file("park", name), park_file("parked", name))
        else {
            return false;
        };
        if asked.exists() {
            if !parked.exists() {
                std::fs::write(&parked, std::process::id().to_string())
                    .unwrap_or_else(|_| panic!("cannot mark the loop parked"));
            }
            return true;
        }
        let _ = std::fs::remove_file(parked);
        false
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn offset_only_moves_forward_and_is_shared_through_a_file() {
            let root = std::env::temp_dir().join(format!(
                "fyrr-clock-{}-{}",
                std::process::id(),
                super::super::now().timestamp_nanos_opt().unwrap()
            ));
            std::fs::create_dir(&root).unwrap();
            let path = root.join("offset");
            let parent = AtomicI64::new(0);
            let child = AtomicI64::new(0);
            std::fs::write(&path, "0").unwrap();
            assert_eq!(read(&path, &parent).unwrap(), 0);
            advance_file(&path, &parent, Duration::from_secs(5)).unwrap();
            assert_eq!(read(&path, &child).unwrap(), 5000);
            std::fs::write(&path, "2").unwrap();
            assert_eq!(read(&path, &parent).unwrap(), 5000);
            advance_file(&path, &parent, Duration::from_secs(7)).unwrap();
            assert_eq!(read(&path, &child).unwrap(), 12000);
            for invalid in ["-1", "bad", "99999999999999999999999"] {
                std::fs::write(&path, invalid).unwrap();
                assert!(read(&path, &parent).is_err());
            }
            std::fs::remove_dir_all(root).unwrap();
        }
    }
}
