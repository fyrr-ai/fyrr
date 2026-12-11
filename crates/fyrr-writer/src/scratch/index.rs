//! Exact command-local evidence of a sync worker. SQL failure invalidates the
//! entire disposable index.
use super::{ERROR, check_space};
use crate::Result;
use fyrr_core::config::Config;
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};
use serde::{Serialize, de::DeserializeOwned};
use std::path::PathBuf;
use std::sync::Mutex;
#[cfg(test)]
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::{AtomicU32, Ordering};

/// Conservative writer page-count cap (`(1 << 30) - 1`, ~4 TiB at 4 KiB pages),
/// well within SQLite's default `SQLITE_MAX_PAGE_COUNT` (`4_294_967_294`).
const MAX_PAGE_COUNT: u32 = 1_073_741_823;

#[derive(Clone, Copy)]
pub(crate) enum Evidence {
    Preparation,
    PendingRevision,
}

#[derive(Debug)]
pub(crate) struct Index {
    db: Mutex<Option<Connection>>,
    /// What `max_page_count` was last set to: a batch queries `page_count`
    /// only when its tracked writes approach this cap.
    cap: AtomicU32,
    scratch: PathBuf,
    remove_directory: bool,
    #[cfg(test)]
    page_count_queries: AtomicUsize,
}
impl Drop for Index {
    fn drop(&mut self) {
        if let Ok(db) = self.db.get_mut() {
            *db = None;
        }
        if self.remove_directory {
            let _ = std::fs::remove_dir_all(&self.scratch);
        }
    }
}
impl Index {
    pub(crate) fn command(config: &Config) -> Result<Self> {
        Self::open(super::command_directory(config)?, true)
    }

    fn open(scratch: PathBuf, remove_directory: bool) -> Result<Self> {
        let result = Self::open_inner(scratch.clone(), remove_directory);
        if result.is_err() && remove_directory {
            let _ = std::fs::remove_dir_all(scratch);
        }
        result
    }

    pub(crate) fn is_valid(&self) -> bool {
        self.db.lock().is_ok_and(|db| db.is_some())
    }

    #[cfg(test)]
    pub(crate) fn invalidate(&self) {
        let _: Result<()> = self.with_db(|_| Err(ERROR));
    }

    #[cfg(test)]
    pub(crate) fn page_count_queries(&self) -> usize {
        self.page_count_queries.load(Ordering::Relaxed)
    }

    fn open_inner(scratch: PathBuf, remove_directory: bool) -> Result<Self> {
        const CAP: u32 = 2048;
        check_space(&scratch, 8 * 1024 * 1024)?;
        let db = super::open(&scratch)?;
        db.execute_batch(&format!(
            "PRAGMA journal_mode=MEMORY; PRAGMA synchronous=OFF;
             PRAGMA locking_mode=EXCLUSIVE; PRAGMA page_size=4096;
             PRAGMA cache_size=-2048; PRAGMA temp_store=MEMORY;
             PRAGMA max_page_count={CAP};
             CREATE TABLE evidence(kind INTEGER, key TEXT, value BLOB,
                 PRIMARY KEY(kind,key)) WITHOUT ROWID;"
        ))
        .map_err(|_| ERROR)?;
        Ok(Self {
            db: Mutex::new(Some(db)),
            cap: AtomicU32::new(CAP),
            scratch,
            remove_directory,
            #[cfg(test)]
            page_count_queries: AtomicUsize::new(0),
        })
    }

    fn invalidate_locked(&self, opened: &mut Option<Connection>) {
        *opened = None;
        if self.remove_directory {
            let _ = std::fs::remove_dir_all(&self.scratch);
        }
    }

    // Guards and statements never escape this synchronous boundary or cross an await.
    fn with_db<T>(&self, operation: impl FnOnce(&Connection) -> Result<T>) -> Result<T> {
        let mut opened = self.db.lock().map_err(|_| ERROR)?;
        let result = operation(opened.as_ref().ok_or(ERROR)?);
        if result.is_err() {
            self.invalidate_locked(&mut opened);
        }
        result
    }

    /// Runs `operation` inside one `BEGIN IMMEDIATE` transaction, checking
    /// `PRAGMA page_count` once per batch unless writes approach the current
    /// page allowance. A SQLite, serialization, or working-space failure rolls
    /// back and invalidates the index; a caller error rolls back without
    /// discarding previously committed entries.
    pub(crate) fn batch<T>(
        &self,
        operation: impl FnOnce(&mut Batch<'_>) -> Result<T>,
    ) -> Result<T> {
        let mut opened = self.db.lock().map_err(|_| ERROR)?;
        let (result, invalidate) = {
            let Some(db) = opened.as_mut() else {
                return Err(ERROR);
            };
            match db.transaction_with_behavior(TransactionBehavior::Immediate) {
                Ok(tx) => {
                    let mut batch = Batch {
                        index: self,
                        tx,
                        estimated_pages: None,
                        failed: false,
                    };
                    let result = operation(&mut batch);
                    let Batch { tx, failed, .. } = batch;
                    if failed {
                        let _ = tx.rollback();
                        (Err(ERROR), true)
                    } else {
                        match result {
                            Ok(value) => match tx.commit() {
                                Ok(()) => (Ok(value), false),
                                Err(_) => (Err(ERROR), true),
                            },
                            Err(error) => match tx.rollback() {
                                Ok(()) => (Err(error), false),
                                Err(_) => (Err(ERROR), true),
                            },
                        }
                    }
                }
                Err(_) => (Err(ERROR), true),
            }
        };
        if invalidate {
            self.invalidate_locked(&mut opened);
        }
        result
    }

    pub(crate) fn get<T: DeserializeOwned>(&self, kind: Evidence, key: &str) -> Result<Option<T>> {
        self.with_db(|db| get_from(db, kind, key))
    }

    #[cfg(test)]
    pub(crate) fn put(&self, kind: Evidence, key: &str, value: &impl Serialize) -> Result<()> {
        self.batch(|batch| batch.put(kind, key, value))
    }

    #[cfg(test)]
    pub(crate) fn replace(&self, kind: Evidence, key: &str, value: &impl Serialize) -> Result<()> {
        self.batch(|batch| batch.replace(kind, key, value))
    }

    /// Every entry of `kind`, in the order of their keys' bytes, which is the
    /// order of Rust strings.
    pub(crate) fn scan<T: DeserializeOwned>(&self, kind: Evidence) -> Result<Vec<(String, T)>> {
        self.with_db(|db| {
            let mut statement = db
                .prepare_cached("SELECT key, value FROM evidence WHERE kind=?1 ORDER BY key")
                .map_err(|_| ERROR)?;
            let rows = statement
                .query_map(params![kind as i64], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, Vec<u8>>(1)?))
                })
                .map_err(|_| ERROR)?;
            rows.map(|row| {
                let (key, bytes) = row.map_err(|_| ERROR)?;
                Ok((key, serde_json::from_slice(&bytes).map_err(|_| ERROR)?))
            })
            .collect()
        })
    }
}

fn get_from<T: DeserializeOwned>(db: &Connection, kind: Evidence, key: &str) -> Result<Option<T>> {
    let value: Option<Vec<u8>> = db
        .prepare_cached("SELECT value FROM evidence WHERE kind=?1 AND key=?2")
        .and_then(|mut statement| {
            statement
                .query_row(params![kind as i64, key], |row| row.get(0))
                .optional()
        })
        .map_err(|_| ERROR)?;
    value
        .map(|bytes| serde_json::from_slice(&bytes).map_err(|_| ERROR))
        .transpose()
}

/// Conservative upper bound on pages one write of `bytes` can allocate in a
/// 4 KiB-page `WITHOUT ROWID` B-tree (overflow chain plus leaf split).
fn write_pages(bytes: usize) -> Result<u32> {
    u32::try_from(bytes / 4096 + 1)
        .map_err(|_| ERROR)?
        .checked_mul(2)
        .ok_or(ERROR)
}

fn next_page_cap(pages: u32, cap: u32, bytes: usize) -> Result<Option<u32>> {
    let needed = write_pages(bytes)?.checked_add(16).ok_or(ERROR)?;
    let required = pages.checked_add(needed).ok_or(ERROR)?;
    if required < cap {
        return Ok(None);
    }
    let next = required
        .checked_add(2048)
        .filter(|n| *n <= MAX_PAGE_COUNT)
        .ok_or(ERROR)?;
    Ok(Some(next))
}

/// Scoped handle for one [`Index::batch`] transaction.
pub(crate) struct Batch<'a> {
    index: &'a Index,
    tx: Transaction<'a>,
    /// Upper bound on SQLite's `page_count` since the last `PRAGMA page_count`
    /// query in this batch; `None` until the first write.
    estimated_pages: Option<u32>,
    /// Set once any SQLite, serialization, or working-space operation fails.
    failed: bool,
}

impl Batch<'_> {
    fn record<T>(&mut self, result: Result<T>) -> Result<T> {
        if result.is_err() {
            self.failed = true;
        }
        result
    }

    fn reserve(&mut self, bytes: usize) -> Result<()> {
        let cap = self.index.cap.load(Ordering::Relaxed);
        let growth = write_pages(bytes)?;
        let pages = match self.estimated_pages {
            Some(estimated)
                if estimated
                    .checked_add(growth)
                    .and_then(|n| n.checked_add(16))
                    .is_some_and(|required| required < cap) =>
            {
                estimated
            }
            _ => {
                #[cfg(test)]
                self.index
                    .page_count_queries
                    .fetch_add(1, Ordering::Relaxed);
                let actual: u32 = self
                    .tx
                    .pragma_query_value(None, "page_count", |row| row.get(0))
                    .map_err(|_| ERROR)?;
                if let Some(next) = next_page_cap(actual, cap, bytes)? {
                    check_space(&self.index.scratch, u64::from(next - cap) * 4096)?;
                    let updated: u32 = self
                        .tx
                        .pragma_update_and_check(None, "max_page_count", next, |row| row.get(0))
                        .map_err(|_| ERROR)?;
                    if updated < next || updated > MAX_PAGE_COUNT {
                        return Err(ERROR);
                    }
                    self.index.cap.store(updated, Ordering::Relaxed);
                }
                actual
            }
        };
        self.estimated_pages = Some(pages.saturating_add(growth));
        Ok(())
    }

    pub(crate) fn get<T: DeserializeOwned>(
        &mut self,
        kind: Evidence,
        key: &str,
    ) -> Result<Option<T>> {
        if self.failed {
            return Err(ERROR);
        }
        let result = get_from(&self.tx, kind, key);
        self.record(result)
    }

    pub(crate) fn put(&mut self, kind: Evidence, key: &str, value: &impl Serialize) -> Result<()> {
        self.write(
            "INSERT OR IGNORE INTO evidence VALUES (?1,?2,?3)",
            kind,
            key,
            value,
        )
    }

    pub(crate) fn replace(
        &mut self,
        kind: Evidence,
        key: &str,
        value: &impl Serialize,
    ) -> Result<()> {
        self.write(
            "INSERT INTO evidence VALUES (?1,?2,?3) ON CONFLICT(kind,key) DO UPDATE SET value=excluded.value",
            kind,
            key,
            value,
        )
    }

    fn write(
        &mut self,
        sql: &str,
        kind: Evidence,
        key: &str,
        value: &impl Serialize,
    ) -> Result<()> {
        if self.failed {
            return Err(ERROR);
        }
        let result = (|| {
            let bytes = serde_json::to_vec(value).map_err(|_| ERROR)?;
            self.reserve(key.len().checked_add(bytes.len()).ok_or(ERROR)?)?;
            self.tx
                .prepare_cached(sql)
                .and_then(|mut statement| statement.execute(params![kind as i64, key, bytes]))
                .map_err(|_| ERROR)?;
            Ok(())
        })();
        self.record(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn index() -> (Index, std::path::PathBuf) {
        let (config, root) = crate::lease::tests::local_config("scratch-index");
        (Index::command(&config).unwrap(), root)
    }

    #[test]
    fn sql_failure_discards_all_cached_evidence() {
        let (index, root) = index();
        index.put(Evidence::Preparation, "known", &()).unwrap();
        assert_eq!(
            index.with_db(|db| db.execute("invalid SQL", []).map(|_| ()).map_err(|_| ERROR)),
            Err(ERROR)
        );
        assert_eq!(index.get::<()>(Evidence::Preparation, "known"), Err(ERROR));
        let _ = std::fs::remove_dir_all(root);
    }

    /// Sets the page allowance to `extra` pages above those in use, as the
    /// index would have set it.
    fn allow(index: &Index, extra: u32) {
        index
            .with_db(|db| {
                let pages: u32 = db
                    .pragma_query_value(None, "page_count", |r| r.get(0))
                    .map_err(|_| ERROR)?;
                db.pragma_update(None, "max_page_count", pages + extra)
                    .map_err(|_| ERROR)?;
                index.cap.store(pages + extra, Ordering::Relaxed);
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn unavailable_working_space_refuses_growth_and_poisons_the_index() {
        let (index, root) = index();
        allow(&index, 0);
        std::fs::remove_dir(&index.scratch).unwrap();
        assert_eq!(index.put(Evidence::Preparation, "new", &()), Err(ERROR));
        assert_eq!(index.get::<()>(Evidence::Preparation, "new"), Err(ERROR));
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn large_metadata_grows_the_page_allowance_before_insertion() {
        let (index, root) = index();
        allow(&index, 20);
        let value = "x".repeat(128 * 1024);
        index.put(Evidence::Preparation, "large", &value).unwrap();
        assert_eq!(
            index.get::<String>(Evidence::Preparation, "large").unwrap(),
            Some(value)
        );
        // The allowance the index keeps is the one SQLite enforces.
        let cap: u32 = index
            .with_db(|db| {
                db.pragma_query_value(None, "max_page_count", |r| r.get(0))
                    .map_err(|_| ERROR)
            })
            .unwrap();
        assert_eq!(cap, index.cap.load(Ordering::Relaxed));
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn a_scan_reads_one_kind_in_key_order() {
        let (index, root) = index();
        let keys = ["é", "b", "B", "a", "a0"];
        for (n, key) in keys.iter().enumerate() {
            index.replace(Evidence::PendingRevision, key, &n).unwrap();
        }
        index.put(Evidence::Preparation, "other kind", &9).unwrap();
        let mut sorted: Vec<String> = keys.iter().map(|k| (*k).to_owned()).collect();
        sorted.sort();
        let scanned: Vec<(String, usize)> = index.scan(Evidence::PendingRevision).unwrap();
        assert_eq!(
            scanned.iter().map(|(k, _)| k.clone()).collect::<Vec<_>>(),
            sorted
        );
        assert_eq!(scanned[0], ("B".into(), 2));
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn command_index_errors_remove_their_private_directory() {
        use std::os::unix::fs::PermissionsExt;
        let (config, root) = crate::lease::tests::local_config("scratch-error-cleanup");
        let index = Index::command(&config).unwrap();
        let directory = index.scratch.clone();
        index.invalidate();
        assert!(!index.is_valid());
        assert!(!directory.exists());
        let directory = super::super::command_directory(&config).unwrap();
        std::fs::set_permissions(&directory, std::fs::Permissions::from_mode(0o500)).unwrap();
        assert!(Index::open(directory.clone(), true).is_err());
        assert!(!directory.exists());
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn drop_removes_non_empty_scratch_directory_and_uses_memory_temp_store() {
        let (index, root) = index();
        let temp_store: i64 = index
            .with_db(|db| {
                db.pragma_query_value(None, "temp_store", |row| row.get(0))
                    .map_err(|_| ERROR)
            })
            .unwrap();
        assert_eq!(temp_store, 2, "temp_store must be MEMORY (2)");
        let scratch = index.scratch.clone();
        std::fs::write(scratch.join("leftover.tmp"), b"temp").unwrap();
        drop(index);
        assert!(
            !scratch.exists(),
            "Drop must remove non-empty scratch directory"
        );
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn page_cap_is_bounded_by_sqlite_max_page_count() {
        assert_eq!(
            next_page_cap(MAX_PAGE_COUNT - 10, MAX_PAGE_COUNT - 10, 4096),
            Err(ERROR)
        );
        assert_eq!(
            next_page_cap(MAX_PAGE_COUNT - 3000, MAX_PAGE_COUNT - 3000, 4096),
            Ok(Some(MAX_PAGE_COUNT - 3000 + 20 + 2048))
        );
    }

    #[test]
    fn batch_commits_atomically_with_one_page_count_check() {
        let (index, root) = index();
        index
            .batch(|tx| {
                for n in 0..120usize {
                    let key = if n == 0 {
                        "é".to_owned()
                    } else {
                        format!("k-{n:03}")
                    };
                    tx.put(Evidence::PendingRevision, &key, &n)?;
                }
                // `put` ignores an existing key; `replace` updates it and is visible in-batch.
                tx.put(Evidence::PendingRevision, "é", &999usize)?;
                assert_eq!(tx.get::<usize>(Evidence::PendingRevision, "é")?, Some(0));
                tx.replace(Evidence::PendingRevision, "é", &777usize)?;
                assert_eq!(tx.get::<usize>(Evidence::PendingRevision, "é")?, Some(777));
                Ok(())
            })
            .unwrap();
        assert_eq!(index.page_count_queries(), 1);
        assert_eq!(
            index.get::<usize>(Evidence::PendingRevision, "é").unwrap(),
            Some(777)
        );
        assert_eq!(
            index
                .scan::<usize>(Evidence::PendingRevision)
                .unwrap()
                .len(),
            120
        );
        // A read-only batch performs no `PRAGMA page_count` query.
        let read = index
            .batch(|tx| tx.get::<usize>(Evidence::PendingRevision, "k-119"))
            .unwrap();
        assert_eq!(read, Some(119));
        assert_eq!(index.page_count_queries(), 1);
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn batch_rolls_back_on_closure_error_without_poisoning_index() {
        let (index, root) = index();
        let journal_mode: String = index
            .with_db(|db| {
                db.pragma_query_value(None, "journal_mode", |row| row.get(0))
                    .map_err(|_| ERROR)
            })
            .unwrap();
        assert_eq!(journal_mode, "memory", "journal_mode must be MEMORY");
        index.put(Evidence::Preparation, "before", &"keep").unwrap();
        allow(&index, 20);
        let payload = "p".repeat(32 * 1024);
        let err = index.batch(|tx| {
            tx.replace(Evidence::Preparation, "before", &"changed")?;
            tx.put(Evidence::Preparation, "partial", &"gone")?;
            // Grow `max_page_count` mid-batch and exceed the 2 MiB SQLite page
            // cache so dirty pages spill before rollback.
            for n in 0..96usize {
                tx.put(Evidence::Preparation, &format!("spill-{n:03}"), &payload)?;
            }
            Err::<(), _>(crate::WriterError::PublicationInvalid)
        });
        assert_eq!(err, Err(crate::WriterError::PublicationInvalid));
        assert!(index.is_valid());
        assert_eq!(
            index
                .get::<String>(Evidence::Preparation, "before")
                .unwrap(),
            Some("keep".to_owned())
        );
        assert_eq!(
            index
                .get::<String>(Evidence::Preparation, "partial")
                .unwrap(),
            None
        );
        assert_eq!(
            index
                .get::<String>(Evidence::Preparation, "spill-000")
                .unwrap(),
            None
        );
        let cap: u32 = index
            .with_db(|db| {
                db.pragma_query_value(None, "max_page_count", |r| r.get(0))
                    .map_err(|_| ERROR)
            })
            .unwrap();
        assert_eq!(cap, index.cap.load(Ordering::Relaxed));
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn batch_grows_page_allowance_and_poisons_on_space_exhaustion() {
        let (index, root) = index();
        allow(&index, 20);
        let large = "x".repeat(64 * 1024);
        let overflow = "o".repeat(1024);
        index
            .batch(|tx| {
                for n in 0..80usize {
                    tx.put(Evidence::Preparation, &format!("large-{n:03}"), &large)?;
                }
                for n in 0..30usize {
                    tx.put(
                        Evidence::Preparation,
                        &format!("overflow-{n:03}"),
                        &overflow,
                    )?;
                }
                Ok(())
            })
            .unwrap();
        assert_eq!(
            index
                .get::<String>(Evidence::Preparation, "large-079")
                .unwrap(),
            Some(large)
        );
        assert_eq!(
            index
                .get::<String>(Evidence::Preparation, "overflow-029")
                .unwrap(),
            Some(overflow)
        );
        let cap: u32 = index
            .with_db(|db| {
                db.pragma_query_value(None, "max_page_count", |r| r.get(0))
                    .map_err(|_| ERROR)
            })
            .unwrap();
        assert_eq!(cap, index.cap.load(Ordering::Relaxed));
        assert!(
            index.page_count_queries() <= 4,
            "expected batched page_count queries, got {}",
            index.page_count_queries()
        );
        let _ = std::fs::remove_dir_all(root);

        // Space exhaustion mid-batch rolls back and poisons even if the closure ignores the error.
        let (index, root) = self::index();
        index.put(Evidence::Preparation, "before", &1usize).unwrap();
        allow(&index, 20);
        let scratch = index.scratch.clone();
        let huge = "y".repeat(128 * 1024);
        let result = index.batch(|tx| {
            tx.put(Evidence::Preparation, "first", &2usize)?;
            std::fs::remove_dir(&scratch).unwrap();
            let _ = tx.put(Evidence::Preparation, "second", &huge);
            Ok(())
        });
        assert_eq!(result, Err(ERROR));
        assert!(!index.is_valid());
        assert!(!scratch.exists());
        assert_eq!(
            index.get::<usize>(Evidence::Preparation, "before"),
            Err(ERROR)
        );
        assert_eq!(
            index.get::<usize>(Evidence::Preparation, "first"),
            Err(ERROR)
        );
        let _ = std::fs::remove_dir_all(root);
    }
}
