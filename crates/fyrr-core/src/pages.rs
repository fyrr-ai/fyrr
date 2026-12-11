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
//!
//! A file of more than [`SIDECAR_MIN_BYTES`] has a sidecar, at
//! [`sidecar_key`] under its namespace: every level of its tree, level 0
//! first, then a [`TRAILER_BYTES`] trailer (`FYRRPGS1`, the file's length as a
//! little-endian u64, the 32 bytes of the root, 16 zero bytes). Every offset
//! follows from the length. The key names the root, so a sidecar never stands
//! for other bytes at the same path.

use crate::limits::lowercase_hex;
use sha2::{Digest, Sha256};

/// Bytes of a page.
pub const PAGE_BYTES: usize = 4096;
/// Bytes of one entry of any level.
pub const ENTRY_BYTES: usize = 16;
/// Entries of one chunk: one page of entries.
pub const CHUNK_ENTRIES: usize = PAGE_BYTES / ENTRY_BYTES;

/// One entry: the first 16 bytes of a SHA-256.
pub type Entry = [u8; ENTRY_BYTES];
/// Files above this size have a sidecar.
pub const SIDECAR_MIN_BYTES: u64 = 1 << 20;
/// Bytes of a sidecar's trailer.
pub const TRAILER_BYTES: usize = 64;
const TRAILER_MAGIC: &[u8; 8] = b"FYRRPGS1";

/// The entries of each level of the tree of a file of `len` bytes, level 0
/// first and the top last; none for an empty file.
pub fn levels(len: u64) -> Vec<u64> {
    levels_in(len, PAGE_BYTES, CHUNK_ENTRIES).collect()
}

/// [`levels`] of a tree of another shape.
fn levels_in(len: u64, page_bytes: usize, chunk_entries: usize) -> impl Iterator<Item = u64> {
    let entries = len.div_ceil(page_bytes as u64);
    let chunk_entries = chunk_entries as u64;
    std::iter::successors((entries > 0).then_some(entries), move |&entries| {
        (entries > chunk_entries).then(|| entries.div_ceil(chunk_entries))
    })
}

/// Where each level of the tree of a file of `len` bytes starts in its nodes,
/// the levels laid out as in a sidecar (level 0 first): level `k` starts at
/// 16 × the entries of the levels below it.
pub fn level_offsets(len: u64) -> Vec<u64> {
    if len == 0 {
        return Vec::new();
    }
    // At most seven levels: 4096 × 256⁶ bytes fill six.
    let mut starts = Vec::with_capacity(7);
    starts.extend(offsets(levels_in(len, PAGE_BYTES, CHUNK_ENTRIES)));
    starts
}

fn offsets(levels: impl Iterator<Item = u64>) -> impl Iterator<Item = u64> {
    levels.scan(0, |below, entries| {
        let start = *below;
        *below += entries * ENTRY_BYTES as u64;
        Some(start)
    })
}

/// A chunk of the nodes of a file: the bytes it covers, and what checks it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Chunk {
    /// Its bytes in the nodes, laid out as [`level_offsets`] gives.
    pub bytes: std::ops::Range<u64>,
    /// Where its entry in the level above lies in the nodes; `None` for the
    /// top level, which the digest checks.
    pub parent: Option<u64>,
}

/// The chunk of level `level` that holds entry `index` of that level, in the
/// tree of a file of `len` bytes; `None` past the tree. Every chunk is
/// [`CHUNK_ENTRIES`] entries but the last of a level, and the top, which is
/// the whole top level.
pub fn chunk_of(len: u64, level: usize, index: u64) -> Option<Chunk> {
    chunk_in(
        levels_in(len, PAGE_BYTES, CHUNK_ENTRIES),
        CHUNK_ENTRIES,
        level,
        index,
    )
}

fn chunk_in(
    mut levels: impl Iterator<Item = u64>,
    chunk_entries: usize,
    level: usize,
    index: u64,
) -> Option<Chunk> {
    let below = levels.by_ref().take(level).sum::<u64>();
    let entries = levels.next()?;
    if index >= entries {
        return None;
    }
    let at = |entry| (below + entry) * ENTRY_BYTES as u64;
    if levels.next().is_none() {
        return Some(Chunk {
            bytes: at(0)..at(entries),
            parent: None,
        });
    }
    let chunk = index / chunk_entries as u64;
    let first = chunk * chunk_entries as u64;
    let end = (first + chunk_entries as u64).min(entries);
    Some(Chunk {
        bytes: at(first)..at(end),
        parent: Some(at(entries + chunk)),
    })
}

/// What a page of a file or a chunk of its nodes is checked against.
#[derive(Debug, Clone, Copy)]
pub enum Parent<'a> {
    /// Its entry one level up: the first 16 bytes of its SHA-256.
    Entry(&'a Entry),
    /// The file's digest, for the top level: its whole SHA-256.
    Root(&'a str),
}

/// Whether `bytes`, a page of a file or a chunk of its nodes, is the one
/// `parent` names. A page is checked against its level-0 entry, a chunk
/// against its entry in the level above, and the top level against the whole
/// SHA-256 the digest names, not its first 16 bytes. Checking every chunk up
/// to the top authenticates a page against the digest alone.
pub fn authentic(bytes: &[u8], parent: Parent<'_>) -> bool {
    let hash = Sha256::digest(bytes);
    match parent {
        Parent::Entry(entry) => hash[..ENTRY_BYTES] == entry[..],
        Parent::Root(digest) => {
            let mut root = [0; 32];
            root_hex(digest).is_some_and(|hex| hex::decode_to_slice(hex, &mut root).is_ok())
                && hash[..] == root
        }
    }
}

/// Bytes of the sidecar of a file of `len` bytes.
pub fn sidecar_len(len: u64) -> u64 {
    levels_in(len, PAGE_BYTES, CHUNK_ENTRIES).sum::<u64>() * ENTRY_BYTES as u64
        + TRAILER_BYTES as u64
}

/// The hex of a digest as this module writes it: 64 lowercase hex digits.
fn root_hex(digest: &str) -> Option<&str> {
    let hex = digest.strip_prefix("sha256:")?;
    lowercase_hex(hex, 64).then_some(hex)
}

/// The key of the sidecar of the file at `path` (relative to the dataset)
/// with `digest`, relative to the namespace's root: `pages/<path>.<root hex>`.
pub fn sidecar_key(path: &str, digest: &str) -> Option<String> {
    Some(format!("pages/{path}.{}", root_hex(digest)?))
}

/// The file path and the digest that `key`, relative to the namespace's root,
/// is the sidecar of: exactly `pages/<path>.<64 lowercase hex>`, nothing else.
pub fn sidecar_of(key: &str) -> Option<(&str, String)> {
    let (path, hex) = key.strip_prefix("pages/")?.rsplit_once('.')?;
    (!path.is_empty() && lowercase_hex(hex, 64)).then(|| (path, format!("sha256:{hex}")))
}

/// The trailer of the sidecar of a file of `len` bytes with `digest`.
pub fn trailer(len: u64, digest: &str) -> Option<[u8; TRAILER_BYTES]> {
    let mut trailer = [0; TRAILER_BYTES];
    trailer[..8].copy_from_slice(TRAILER_MAGIC);
    trailer[8..16].copy_from_slice(&len.to_le_bytes());
    hex::decode_to_slice(root_hex(digest)?, &mut trailer[16..48]).ok()?;
    Some(trailer)
}

/// Whether `sidecar` is the sidecar of a file of `len` (> [`SIDECAR_MIN_BYTES`])
/// bytes with `digest`: its trailer names both, level 0 gives that root, and
/// every level above is the one level 0 gives.
pub fn sidecar_holds(sidecar: &[u8], len: u64, digest: &str) -> bool {
    let Some(expected) = trailer(len, digest) else {
        return false;
    };
    if len <= SIDECAR_MIN_BYTES || sidecar.len() as u64 != sidecar_len(len) {
        return false;
    }
    let (tree, trailer) = sidecar.split_at(sidecar.len() - TRAILER_BYTES);
    if trailer != expected {
        return false;
    }
    let Ok(level0) = usize::try_from(len.div_ceil(PAGE_BYTES as u64) * ENTRY_BYTES as u64) else {
        return false;
    };
    let (level0, upper) = tree.split_at(level0);
    // Level 0 read as a file has level 1 as its level 0, and the same top.
    let mut table = Table::keeping();
    table.update(level0);
    let (root, levels) = table.finish_levels();
    root == digest
        && levels
            .iter()
            .try_fold(upper, |rest, level| rest.strip_prefix(level.as_slice()))
            .is_some_and(<[u8]>::is_empty)
}

fn entry(hash: &mut Sha256) -> Entry {
    let mut entry = [0; ENTRY_BYTES];
    entry.copy_from_slice(&hash.finalize_reset()[..ENTRY_BYTES]);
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
    /// Every entry of each level, when the table keeps them for a sidecar.
    kept: Option<Vec<Vec<u8>>>,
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
            kept: None,
        }
    }

    /// A table that keeps every level, for [`Table::finish_sidecar`].
    pub fn keeping() -> Self {
        Self {
            kept: Some(Vec::new()),
            ..Self::default()
        }
    }

    /// A table that keeps every level, level `i` allocated once for
    /// `entries[i]` entries, as [`levels`] counts them: kept levels of a
    /// file of that length never grow past what was counted. A level given 0
    /// grows as it fills.
    pub fn keeping_sized(entries: &[u64]) -> Self {
        let mut table = Self::keeping();
        table.reserve_kept(entries);
        table
    }

    /// Grows each kept level `i` to hold `entries[i]` entries in all, exactly,
    /// so that what it holds stays what [`levels`] counts as it grows.
    pub fn reserve_kept(&mut self, entries: &[u64]) {
        let Some(kept) = &mut self.kept else {
            return;
        };
        for (level, entries) in entries.iter().enumerate() {
            if kept.len() == level {
                kept.push(Vec::new());
            }
            let bytes = entries.saturating_mul(ENTRY_BYTES as u64);
            let bytes = usize::try_from(bytes).unwrap_or(0);
            let have = &mut kept[level];
            // A length no allocator grants is not reserved; the level grows as it fills.
            let _ = have.try_reserve_exact(bytes.saturating_sub(have.len()));
        }
    }

    /// Drops what it kept and keeps nothing more: the root alone remains.
    pub fn stop_keeping(&mut self) {
        self.kept = None;
    }

    /// Whether it keeps every level.
    pub fn is_keeping(&self) -> bool {
        self.kept.is_some()
    }

    /// The entries of level 0 kept so far. Pair with [`Table::clear_level0`] to
    /// stream level 0 as it is built while reusing its buffer capacity across
    /// chunks; [`Table::finish_levels`] and [`Table::finish_sidecar`] then hold
    /// only the entries kept after the last clear.
    pub fn level0(&self) -> &[u8] {
        self.kept
            .as_deref()
            .and_then(|kept| kept.first())
            .map_or(&[], Vec::as_slice)
    }

    /// Clears the entries of level 0 kept so far without releasing its buffer
    /// capacity, so subsequent updates reuse the allocation.
    pub fn clear_level0(&mut self) {
        if let Some(level0) = self.kept.as_mut().and_then(|kept| kept.first_mut()) {
            level0.clear();
        }
    }

    /// Bytes allocated for the levels kept so far.
    pub fn kept_capacity(&self) -> usize {
        self.kept.iter().flatten().map(Vec::capacity).sum()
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
        if self.in_page != 0 {
            let take = (self.page_bytes - self.in_page).min(bytes.len());
            self.page.update(&bytes[..take]);
            self.in_page += take;
            if self.in_page < self.page_bytes {
                return;
            }
            let page = entry(&mut self.page);
            self.push(0, page);
            bytes = &bytes[take..];
        }
        let pages = bytes.chunks_exact(self.page_bytes);
        let tail = pages.remainder();
        for bytes in pages {
            self.page.update(bytes);
            let page = entry(&mut self.page);
            self.push(0, page);
        }
        self.page.update(tail);
        self.in_page = tail.len();
    }

    /// Adds `entry` to level `level`. A full chunk goes up only when the next
    /// entry comes, so that a level of exactly 256 entries stays the top.
    fn push(&mut self, level: usize, value: Entry) {
        if self.levels.len() == level {
            self.levels.push(Level::default());
        }
        if self.levels[level].in_chunk == self.chunk_entries {
            let full = entry(&mut self.levels[level].chunk);
            self.levels[level].in_chunk = 0;
            self.push(level + 1, full);
        }
        if let Some(kept) = &mut self.kept {
            if kept.len() == level {
                kept.push(Vec::new());
            }
            kept[level].extend_from_slice(&value);
        }
        let current = &mut self.levels[level];
        current.chunk.update(value);
        current.in_chunk += 1;
        current.total += 1;
    }

    /// The digest of every byte fed: `sha256:<hex>`.
    pub fn finish(mut self) -> String {
        self.root()
    }

    /// The digest, and every level kept, level 0 first: none unless
    /// [`Table::keeping`].
    pub fn finish_levels(mut self) -> (String, Vec<Vec<u8>>) {
        let root = self.root();
        (root, self.kept.unwrap_or_default())
    }

    /// The digest, and the sidecar of the file in pieces, the trailer last:
    /// none unless the table kept every level of a file of more than
    /// [`SIDECAR_MIN_BYTES`].
    pub fn finish_sidecar(self) -> (String, Option<Vec<Vec<u8>>>) {
        let (len, keeping) = (self.len, self.kept.is_some());
        let (root, mut levels) = self.finish_levels();
        let sidecar = (keeping && len > SIDECAR_MIN_BYTES)
            .then(|| trailer(len, &root))
            .flatten()
            .map(|trailer| {
                levels.push(trailer.to_vec());
                levels
            });
        (root, sidecar)
    }

    fn root(&mut self) -> String {
        if self.in_page > 0 {
            let page = entry(&mut self.page);
            self.push(0, page);
        }
        let mut level = 0;
        loop {
            let Some(current) = self.levels.get_mut(level) else {
                // No page at all, or the level above the last chunk: empty.
                return crate::limits::digest(b"");
            };
            if current.total <= self.chunk_entries as u64 {
                return crate::limits::format_digest(&current.chunk.finalize_reset().into());
            }
            let last = entry(&mut current.chunk);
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
