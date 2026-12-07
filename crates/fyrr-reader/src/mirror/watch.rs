//! What a mirror directory holds, brought up to date from the changes the
//! kernel reports in it rather than by listing it on every miss.

use super::*;
use rustix::fs::inotify::{self, CreateFlags, ReadFlags, WatchFlags};
use std::collections::BTreeSet;
use std::mem::MaybeUninit;
use std::sync::{Mutex, Weak};

/// The counted files of one mirror directory as this process last examined
/// them, shared by every mirror kept there, and the names the kernel reported
/// changed in it since, by this process or any other.
#[derive(Debug, Default)]
pub(super) struct Usage {
    /// Inode and apparent length of every counted file and partial, by name.
    pub(super) sizes: BTreeMap<String, (u64, u64)>,
    /// Counted files and partials changed since `sizes` was brought up to
    /// date; `None` while it can be brought up to date only by a listing:
    /// before the first one under a watch, after a lost report, or without
    /// a watch.
    pub(super) changed: Option<BTreeSet<String>>,
    /// Counts the reported changes of counted files, partials and leases,
    /// and every lost report.
    generation: u64,
    /// Set by a scan that evicted every unpinned file and still had no room:
    /// the generation after it, the bytes it counted, and the leases and
    /// downloads held then. While nothing changed since and each is still
    /// held, a scan would evict nothing and count the same bytes. Kept only
    /// under a watch: without one, no change moves the generation.
    full: Option<(u64, u64, Vec<PathBuf>)>,
    watch: Option<i32>,
}

/// One inotify instance for every mirror directory of the process: the
/// instances a user may hold are few.
struct Watches {
    inotify: Option<rustix::fd::OwnedFd>,
    started: bool,
    by_directory: BTreeMap<PathBuf, Weak<Mutex<Usage>>>,
    by_watch: BTreeMap<i32, Weak<Mutex<Usage>>>,
    buffer: Vec<MaybeUninit<u8>>,
}

static WATCHES: Mutex<Watches> = Mutex::new(Watches {
    inotify: None,
    started: false,
    by_directory: BTreeMap::new(),
    by_watch: BTreeMap::new(),
    buffer: Vec::new(),
});

/// More changed names than this between two counts are listed instead.
const CHANGED_MAX: usize = 1 << 16;

impl Usage {
    /// The usage of `directory`, shared by every mirror kept there.
    pub(super) fn of(directory: &std::path::Path) -> Arc<Mutex<Self>> {
        let mut watches = crate::sync::lock(&WATCHES);
        watches
            .by_directory
            .retain(|_, usage| usage.strong_count() > 0);
        if let Some(usage) = watches.by_directory.get(directory).and_then(Weak::upgrade) {
            return usage;
        }
        let usage = Arc::<Mutex<Self>>::default();
        watches
            .by_directory
            .insert(directory.to_path_buf(), Arc::downgrade(&usage));
        usage
    }

    /// Takes in every change reported so far, in every watched directory, and
    /// watches `directory` from now on if it is not watched yet. The caller
    /// holds the directory's host lock: every change another holder made
    /// before is reported by now, as the kernel queues a report before the
    /// call that made the change returns.
    pub(super) fn refresh(directory: &std::path::Path, usage: &Arc<Mutex<Self>>) {
        let mut watches = crate::sync::lock(&WATCHES);
        let Watches {
            inotify,
            started,
            by_watch,
            buffer,
            ..
        } = &mut *watches;
        if !*started {
            *started = true;
            *inotify = inotify::init(CreateFlags::CLOEXEC | CreateFlags::NONBLOCK).ok();
            buffer.resize(64 * 1024, MaybeUninit::uninit());
        }
        let Some(inotify) = inotify.as_ref() else {
            return;
        };
        {
            let mut ours = crate::sync::lock(usage);
            if ours.watch.is_none() {
                let flags = WatchFlags::CREATE
                    | WatchFlags::DELETE
                    | WatchFlags::MOVED_FROM
                    | WatchFlags::MOVED_TO
                    | WatchFlags::DELETE_SELF
                    | WatchFlags::MOVE_SELF
                    | WatchFlags::ONLYDIR;
                // A directory reached by two paths has one watch: the second
                // path is listed on every count, as without a watch.
                if let Ok(watch) = inotify::add_watch(inotify, directory, flags)
                    && by_watch
                        .get(&watch)
                        .is_none_or(|other| other.strong_count() == 0)
                {
                    by_watch.insert(watch, Arc::downgrade(usage));
                    ours.watch = Some(watch);
                    // Changes made before the watch were not reported.
                    ours.lose();
                }
            }
        }
        let mut reader = inotify::Reader::new(inotify, buffer);
        loop {
            let event = match reader.next() {
                Ok(event) => event,
                Err(rustix::io::Errno::AGAIN) => break,
                Err(rustix::io::Errno::INTR) => continue,
                Err(_) => {
                    Self::lose_all(by_watch);
                    break;
                }
            };
            let flags = event.events();
            if flags.contains(ReadFlags::QUEUE_OVERFLOW) {
                Self::lose_all(by_watch);
                continue;
            }
            let watch = event.wd();
            let Some(changed) = by_watch.get(&watch).and_then(Weak::upgrade) else {
                // The last mirror of that directory has ended.
                if by_watch.remove(&watch).is_some() {
                    let _ = inotify::remove_watch(inotify, watch);
                }
                continue;
            };
            let mut changed = crate::sync::lock(&changed);
            if flags.intersects(
                ReadFlags::DELETE_SELF
                    | ReadFlags::MOVE_SELF
                    | ReadFlags::UNMOUNT
                    | ReadFlags::IGNORED,
            ) {
                // The directory is gone or elsewhere: the next count watches
                // its path again and lists it.
                if by_watch.remove(&watch).is_some() && !flags.contains(ReadFlags::IGNORED) {
                    let _ = inotify::remove_watch(inotify, watch);
                }
                changed.watch = None;
                changed.lose();
                continue;
            }
            let Some(name) = event.file_name().and_then(|name| name.to_str().ok()) else {
                continue;
            };
            let counted = MirrorStore::counted(name) || MirrorStore::cache_name(name, ".partial");
            if counted || MirrorStore::cache_name(name, ".lease") {
                changed.generation += 1;
            }
            if counted && let Some(names) = changed.changed.as_mut() {
                names.insert(name.to_owned());
                if names.len() > CHANGED_MAX {
                    changed.changed = None;
                }
            }
        }
    }

    /// A report was lost: the next count lists the directory, and no scan
    /// result stands.
    fn lose(&mut self) {
        self.changed = None;
        self.generation += 1;
        self.full = None;
    }

    fn lose_all(by_watch: &BTreeMap<i32, Weak<Mutex<Self>>>) {
        for usage in by_watch.values().filter_map(Weak::upgrade) {
            crate::sync::lock(&usage).lose();
        }
    }

    /// Starts a count: the names to examine, or `None` when the directory
    /// must be listed. Changes reported meanwhile are kept for the next one.
    pub(super) fn begin_count(&mut self) -> Option<BTreeSet<String>> {
        let changed = self.changed.take();
        if self.watch.is_some() {
            self.changed = Some(BTreeSet::new());
        }
        changed
    }

    /// A count failed partway: the next one lists the directory.
    pub(super) fn count_failed(&mut self) {
        self.lose();
    }

    /// Records a scan that evicted every unpinned file, counted `used`
    /// bytes and still had no room, after `refresh` took in the scan's own
    /// changes.
    pub(super) fn record_full(&mut self, used: u64, held: Vec<PathBuf>) {
        if self.watch.is_some() {
            self.full = Some((self.generation, used, held));
        }
    }

    /// The bytes a scan now would count, having nothing to evict, if the
    /// recorded one stands: no counted file, partial or lease changed since,
    /// and every lease and download then held is held still. Without a
    /// watch, none stands. The caller holds the host lock and called
    /// `refresh`.
    pub(super) fn full_scan(&mut self) -> Option<u64> {
        let (generation, used, held) = self.full.as_ref()?;
        let stands = self.watch.is_some()
            && *generation == self.generation
            && held.iter().all(|path| {
                MirrorStore::private_file(path, false).is_ok_and(|file| {
                    matches!(file.try_lock(), Err(std::fs::TryLockError::WouldBlock))
                })
            });
        if !stands {
            self.full = None;
            return None;
        }
        Some(*used)
    }
}
