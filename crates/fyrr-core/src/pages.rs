//! The digest a content manifest records for each file (`FileRef::digest`): the
//! root of a tree over the file's 4 KiB pages, so that a reader can check a
//! single page as well as the whole file.
//!
//! - Level 0 holds one entry per page: the first 16 bytes of the SHA-256 of
//!   bytes `[4096 i, min(4096 (i + 1), len))`. The last page is hashed at its
//!   real length, without padding.
//! - Level `k + 1` holds one entry per chunk of 256 entries of level `k`: the
//!   first 16 bytes of the SHA-256 of their concatenation. The last chunk is
//!   shorter, without padding.
//! - The top level is the first that has at most 256 entries. The digest is
//!   `sha256:` and the hex of the whole SHA-256 of its concatenation.
//!
//! A file up to 1 MiB has level 0 as its top, a file up to 256 MiB level 1,
//! one up to 64 GiB level 2. An empty file has no pages: its digest is the
//! SHA-256 of no input. [`Table`] computes the root as the bytes stream past,
//! holding one partial page and one partial chunk per level.

use sha2::{Digest, Sha256};

/// Bytes of a page.
pub const PAGE_BYTES: usize = 4096;
/// Bytes of one entry of any level.
pub const ENTRY_BYTES: usize = 16;
/// Entries of one chunk: one page of entries.
pub const CHUNK_ENTRIES: usize = PAGE_BYTES / ENTRY_BYTES;

/// One entry: the first 16 bytes of a SHA-256.
pub type Entry = [u8; ENTRY_BYTES];

fn entry(hash: Sha256) -> Entry {
    let mut entry = [0; ENTRY_BYTES];
    entry.copy_from_slice(&hash.finalize()[..ENTRY_BYTES]);
    entry
}

/// One level as it is built: the chunk it is filling, and the entries it has
/// taken in all.
#[derive(Clone, Default)]
struct Level {
    chunk: Sha256,
    in_chunk: usize,
    total: u64,
}

/// The streaming root of [`crate::pages`]: feed the bytes in order with
/// [`Table::update`], in pieces of any size, and take the digest with
/// [`Table::finish`].
#[derive(Clone)]
pub struct Table {
    page: Sha256,
    in_page: usize,
    len: u64,
    levels: Vec<Level>,
    /// [`PAGE_BYTES`] and [`CHUNK_ENTRIES`]; a test takes smaller ones to
    /// build many levels from few bytes.
    page_bytes: usize,
    chunk_entries: usize,
}

impl std::fmt::Debug for Table {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Table")
            .field("len", &self.len)
            .field("levels", &self.levels.len())
            .finish_non_exhaustive()
    }
}

impl Default for Table {
    fn default() -> Self {
        Self::shaped(PAGE_BYTES, CHUNK_ENTRIES)
    }
}

impl Table {
    pub fn new() -> Self {
        Self::default()
    }

    fn shaped(page_bytes: usize, chunk_entries: usize) -> Self {
        Self {
            page: Sha256::new(),
            in_page: 0,
            len: 0,
            levels: Vec::new(),
            page_bytes,
            chunk_entries,
        }
    }

    /// The bytes fed so far.
    pub fn len(&self) -> u64 {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn update(&mut self, mut bytes: &[u8]) {
        self.len += bytes.len() as u64;
        while !bytes.is_empty() {
            let take = (self.page_bytes - self.in_page).min(bytes.len());
            self.page.update(&bytes[..take]);
            self.in_page += take;
            bytes = &bytes[take..];
            if self.in_page == self.page_bytes {
                let page = entry(std::mem::take(&mut self.page));
                self.in_page = 0;
                self.push(0, page);
            }
        }
    }

    /// Adds `entry` to level `level`. A full chunk goes up only when the next
    /// entry comes, so that a level of exactly 256 entries stays the top.
    fn push(&mut self, level: usize, value: Entry) {
        if self.levels.len() == level {
            self.levels.push(Level::default());
        }
        if self.levels[level].in_chunk == self.chunk_entries {
            let full = entry(std::mem::take(&mut self.levels[level].chunk));
            self.levels[level].in_chunk = 0;
            self.push(level + 1, full);
        }
        let current = &mut self.levels[level];
        current.chunk.update(value);
        current.in_chunk += 1;
        current.total += 1;
    }

    /// The digest of every byte fed: `sha256:<hex>`.
    pub fn finish(mut self) -> String {
        if self.in_page > 0 {
            let page = entry(std::mem::take(&mut self.page));
            self.push(0, page);
        }
        let mut level = 0;
        loop {
            let Some(current) = self.levels.get_mut(level) else {
                // No page at all, or the level above the last chunk: empty.
                return format!("sha256:{}", hex::encode(Sha256::digest(b"")));
            };
            if current.total <= self.chunk_entries as u64 {
                let top = std::mem::take(&mut current.chunk);
                return format!("sha256:{}", hex::encode(top.finalize()));
            }
            let last = entry(std::mem::take(&mut current.chunk));
            current.in_chunk = 0;
            self.push(level + 1, last);
            level += 1;
        }
    }
}

/// The digest of `bytes` (see [`crate::pages`]).
pub fn digest(bytes: &[u8]) -> String {
    let mut table = Table::new();
    table.update(bytes);
    table.finish()
}

#[cfg(test)]
#[path = "pages/tests.rs"]
mod tests;
