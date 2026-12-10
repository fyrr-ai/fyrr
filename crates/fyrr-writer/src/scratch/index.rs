//! Exact command-local evidence of a sync worker. SQL failure invalidates the
//! entire disposable index.
use super::{ERROR, check_space};
use crate::Result;
use fyrr_core::config::Config;
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Serialize, de::DeserializeOwned};
use std::path::PathBuf;
use std::sync::Mutex;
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
    /// What `max_page_count` was last set to: a write reads only `page_count`.
    cap: AtomicU32,
    scratch: PathBuf,
    remove_directory: bool,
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

    fn open_inner(scratch: PathBuf, remove_directory: bool) -> Result<Self> {
        const CAP: u32 = 2048;
        check_space(&scratch, 8 * 1024 * 1024)?;
        let db = super::open(&scratch)?;
        db.execute_batch(&format!(
            "PRAGMA journal_mode=OFF; PRAGMA synchronous=OFF;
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
        })
    }

    // Guards and statements never escape this synchronous boundary or cross an await.
    fn with_db<T>(&self, operation: impl FnOnce(&Connection) -> Result<T>) -> Result<T> {
        let mut opened = self.db.lock().map_err(|_| ERROR)?;
        let result = operation(opened.as_ref().ok_or(ERROR)?);
        if result.is_err() {
            *opened = None;
            if self.remove_directory {
                let _ = std::fs::remove_dir_all(&self.scratch);
            }
        }
        result
    }

    pub(crate) fn get<T: DeserializeOwned>(&self, kind: Evidence, key: &str) -> Result<Option<T>> {
        self.with_db(|db| Open { index: self, db }.get(kind, key))
    }

    pub(crate) fn put(&self, kind: Evidence, key: &str, value: &impl Serialize) -> Result<()> {
        self.with_db(|db| Open { index: self, db }.put(kind, key, value))
    }

    pub(crate) fn replace(&self, kind: Evidence, key: &str, value: &impl Serialize) -> Result<()> {
        self.with_db(|db| Open { index: self, db }.replace(kind, key, value))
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

/// The index's connection, for the operations of one `with_db` call.
pub(crate) struct Open<'a> {
    index: &'a Index,
    db: &'a Connection,
}

fn next_page_cap(pages: u32, cap: u32, bytes: usize) -> Result<Option<u32>> {
    let needed = u32::try_from(bytes / 4096 + 1)
        .map_err(|_| ERROR)?
        .checked_mul(2)
        .and_then(|n| n.checked_add(16))
        .ok_or(ERROR)?;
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

impl Open<'_> {
    fn reserve(&self, bytes: usize) -> Result<()> {
        let db = self.db;
        let pages: u32 = db
            .pragma_query_value(None, "page_count", |row| row.get(0))
            .map_err(|_| ERROR)?;
        let cap = self.index.cap.load(Ordering::Relaxed);
        if let Some(next) = next_page_cap(pages, cap, bytes)? {
            check_space(&self.index.scratch, u64::from(next - cap) * 4096)?;
            let actual: u32 = db
                .pragma_update_and_check(None, "max_page_count", next, |row| row.get(0))
                .map_err(|_| ERROR)?;
            if actual < next {
                return Err(ERROR);
            }
            self.index.cap.store(actual, Ordering::Relaxed);
        }
        Ok(())
    }

    pub(crate) fn get<T: DeserializeOwned>(&self, kind: Evidence, key: &str) -> Result<Option<T>> {
        let value: Option<Vec<u8>> = self
            .db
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

    pub(crate) fn put(&self, kind: Evidence, key: &str, value: &impl Serialize) -> Result<()> {
        self.write(
            "INSERT OR IGNORE INTO evidence VALUES (?1,?2,?3)",
            kind,
            key,
            value,
        )
    }

    pub(crate) fn replace(&self, kind: Evidence, key: &str, value: &impl Serialize) -> Result<()> {
        self.write(
            "INSERT INTO evidence VALUES (?1,?2,?3) ON CONFLICT(kind,key) DO UPDATE SET value=excluded.value",
            kind,
            key,
            value,
        )
    }

    fn write(&self, sql: &str, kind: Evidence, key: &str, value: &impl Serialize) -> Result<()> {
        let bytes = serde_json::to_vec(value).map_err(|_| ERROR)?;
        self.reserve(key.len().checked_add(bytes.len()).ok_or(ERROR)?)?;
        self.db
            .prepare_cached(sql)
            .and_then(|mut statement| statement.execute(params![kind as i64, key, bytes]))
            .map_err(|_| ERROR)?;
        Ok(())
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
}
