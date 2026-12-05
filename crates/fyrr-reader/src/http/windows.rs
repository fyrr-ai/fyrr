//! Fixed rate windows by key, for the per-subject, per-user and per-group
//! limits and for control requests.
use std::collections::{BTreeMap, VecDeque};
use std::time::Instant;

/// Fixed windows of `RATE_WINDOW` by key, each from the moment its entry was
/// written. [`Windows::expire`] removes the entries whose window has passed at
/// one moment, read once for the pass, and visits only those: a queue holds
/// the entries in the order they were written, and every entry is written with
/// a start no earlier than the one before (the callers read the clock under
/// the map's lock). `retain(|_, (t, _)| t.elapsed() < RATE_WINDOW)` read the
/// clock for each entry, a little later for the later ones, so a window that
/// ends during such a pass can be removed one request later than by `retain`,
/// never earlier. The map is otherwise the one main keeps, and every check of
/// it decides as main does.
pub(crate) struct Windows<K, V> {
    entries: BTreeMap<K, (Instant, V)>,
    /// `(start, key)` of every entry written, oldest first. An entry written
    /// again leaves its earlier start here until it is popped and skipped.
    started: VecDeque<(Instant, K)>,
}

impl<K: Ord + Clone, V> Default for Windows<K, V> {
    fn default() -> Self {
        Self {
            entries: BTreeMap::new(),
            started: VecDeque::new(),
        }
    }
}

impl<K: Ord + Clone, V> Windows<K, V> {
    /// Removes the entries whose window has passed at `now`.
    pub(crate) fn expire(&mut self, now: Instant) {
        while let Some((start, _)) = self.started.front() {
            if now.saturating_duration_since(*start) < super::RATE_WINDOW {
                break;
            }
            let Some((start, key)) = self.started.pop_front() else {
                break;
            };
            if self.entries.get(&key).is_some_and(|(t, _)| *t == start) {
                self.entries.remove(&key);
            }
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.entries.len()
    }

    pub(crate) fn contains_key<Q: Ord + ?Sized>(&self, key: &Q) -> bool
    where
        K: std::borrow::Borrow<Q>,
    {
        self.entries.contains_key(key)
    }

    pub(crate) fn get<Q: Ord + ?Sized>(&self, key: &Q) -> Option<&(Instant, V)>
    where
        K: std::borrow::Borrow<Q>,
    {
        self.entries.get(key)
    }

    /// `entry(key).or_insert((start, value))`.
    pub(crate) fn or_insert(&mut self, key: K, start: Instant, value: V) -> &mut (Instant, V) {
        if !self.entries.contains_key(&key) {
            self.started.push_back((start, key.clone()));
        }
        self.entries.entry(key).or_insert((start, value))
    }

    /// `insert(key, (start, value))`: a new window for `key`.
    pub(crate) fn insert(&mut self, key: K, start: Instant, value: V) {
        self.started.push_back((start, key.clone()));
        self.entries.insert(key, (start, value));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    /// splitmix64, as in the reader's other generated tests.
    struct Rng(u64);
    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut z = self.0;
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            z ^ (z >> 31)
        }
        fn below(&mut self, n: u64) -> u64 {
            self.next() % n
        }
    }

    /// Against main's map and its `retain`, with the moments of a request
    /// read from a clock that moves forward by 0 to 20 s at a time, so that
    /// windows pass, are written again and land exactly on their edge.
    #[test]
    fn windows_keep_mains_map() {
        let window = super::super::RATE_WINDOW;
        for seed in 0..64 {
            let mut rng = Rng(seed);
            let origin = Instant::now();
            let (mut at, mut main, mut windows) = (
                origin,
                BTreeMap::<u8, (Instant, u32)>::new(),
                Windows::<u8, u32>::default(),
            );
            for step in 0..4_000 {
                // Steps of whole seconds reach the edge of a window exactly.
                at += match rng.below(4) {
                    0 => Duration::ZERO,
                    1 => Duration::from_secs(rng.below(21)),
                    2 => Duration::from_millis(rng.below(2_000)),
                    _ => window - Duration::from_secs(rng.below(2)),
                };
                let key = u8::try_from(rng.below(24)).unwrap();
                match rng.below(4) {
                    0 => {
                        main.retain(|_, (t, _)| at.saturating_duration_since(*t) < window);
                        windows.expire(at);
                    }
                    1 => {
                        main.entry(key).or_insert((at, 0)).1 += 1;
                        windows.or_insert(key, at, 0).1 += 1;
                    }
                    2 => {
                        main.insert(key, (at, 7));
                        windows.insert(key, at, 7);
                    }
                    _ => {
                        assert_eq!(windows.get(&key), main.get(&key), "seed {seed} step {step}");
                    }
                }
                assert_eq!(windows.len(), main.len(), "seed {seed} step {step}");
                assert_eq!(windows.contains_key(&key), main.contains_key(&key));
                assert!(windows.entries == main, "seed {seed} step {step}");
            }
        }
    }

    /// A local measurement for #744, not a check: one critical section of the
    /// user and group limit (expire, check two keys, count them) with `n` live
    /// windows, as main does it (`retain` over the map) and with `expire`. Run
    /// by hand: `cargo test -p fyrr-reader --lib windows_microbench --
    /// --ignored --nocapture`.
    #[test]
    #[ignore = "a measurement, run by hand"]
    #[allow(clippy::print_stderr)]
    fn windows_microbench() {
        let window = super::super::RATE_WINDOW;
        for n in [0usize, 100, 1_000, 10_000, 32_766] {
            let now = Instant::now();
            let mut main = BTreeMap::<String, (Instant, u32)>::new();
            let mut windows = Windows::<String, u32>::default();
            for k in 0..n {
                main.insert(format!("user:{k:064}"), (now, 1));
                windows.insert(format!("user:{k:064}"), now, 1);
            }
            let keys = [format!("user:{:064}", 1), format!("group:{:064}", 2)];
            let rounds = 2_000u32;
            let started = Instant::now();
            for _ in 0..rounds {
                main.retain(|_, (t, _)| t.elapsed() < window);
                if keys
                    .iter()
                    .any(|k| main.get(k).is_some_and(|(_, c)| *c == u32::MAX))
                {
                    unreachable!();
                }
                for key in &keys {
                    main.entry(key.clone()).or_insert((Instant::now(), 0)).1 += 1;
                }
            }
            let by_retain = started.elapsed() / rounds;
            let started = Instant::now();
            for _ in 0..rounds {
                windows.expire(Instant::now());
                if keys
                    .iter()
                    .any(|k| windows.get(k).is_some_and(|(_, c)| *c == u32::MAX))
                {
                    unreachable!();
                }
                for key in &keys {
                    windows.or_insert(key.clone(), Instant::now(), 0).1 += 1;
                }
            }
            let by_queue = started.elapsed() / rounds;
            eprintln!("{n} live windows: retain {by_retain:?}, expire {by_queue:?} per section");
        }
    }

    /// Entries written only by `or_insert` (the subject, user and group limits)
    /// have one start each in the queue: a write of a key already there adds
    /// none.
    #[test]
    fn or_insert_queues_one_start_per_entry() {
        let window = super::super::RATE_WINDOW;
        for seed in 0..16 {
            let mut rng = Rng(seed);
            let (mut at, mut windows) = (Instant::now(), Windows::<u8, u32>::default());
            for step in 0..2_000 {
                at += Duration::from_secs(rng.below(8));
                if rng.below(4) == 0 {
                    windows.expire(at);
                } else {
                    windows
                        .or_insert(u8::try_from(rng.below(24)).unwrap(), at, 0)
                        .1 += 1;
                }
                assert_eq!(
                    windows.started.len(),
                    windows.len(),
                    "seed {seed} step {step}"
                );
            }
            windows.expire(at + window);
            assert_eq!((windows.started.len(), windows.len()), (0, 0));
        }
    }

    /// The queue holds one start per write still in its window, so it stays
    /// within the writes of one window and the keys.
    #[test]
    fn windows_forget_passed_writes() {
        let window = super::super::RATE_WINDOW;
        let mut windows = Windows::<u8, u32>::default();
        let origin = Instant::now();
        for n in 0..1_000u32 {
            let at = origin + Duration::from_secs(u64::from(n));
            windows.expire(at);
            windows.insert(u8::try_from(n % 3).unwrap(), at, n);
        }
        assert!(windows.started.len() as u64 <= window.as_secs() + 1);
        assert_eq!(windows.len(), 3);
    }
}
