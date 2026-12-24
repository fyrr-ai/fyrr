//! Page-granular read-through of `data/` and `_indices/` files.
//!
//! A Lance data file holds every column of its rows, and most reads want one
//! column or a few rows: the admission scan reads `source_id` of every file,
//! rescoring and hydration read scattered rows. An index file (a vector
//! partition, a full-text posting list, a scalar index page) is read the same
//! way, a few ranges of a large object. Copying the whole object on the first
//! such read downloads what the query never touches. A ranged read of a
//! `data/` or `_indices/` file larger than [`WHOLE_FILE_BYTES`] whose size the pinned
//! manifest states therefore fetches only the 4 KiB pages it lacks and keeps
//! them in two owned-private files named by the blob stem (a smaller file is
//! copied whole when the mirror has room for it):
//!
//! - `<stem>.sparse`: a sparse file of the object's length holding the pages
//!   fetched so far;
//! - `<stem>.map`: a header (magic, object size, a random generation, ETag of
//!   the first response) and one 16-byte entry per page, the truncated
//!   SHA-256 of the page as it was received, or zeros while it is absent.
//!
//! A page is written before its entry. A page whose entry is absent, torn or
//! does not match its bytes is fetched again, so no write needs a flush for
//! correctness. Each page is verified against its entry once per process and
//! per generation of the map before it is served: a stem removed and created
//! again, even on reused inodes, has a new generation and is verified anew.
//! A response whose size differs from the manifest, or whose ETag differs
//! from the one the map recorded, fails that read and drops the stem's pages.
//! A later read keeps the object again only if its size still matches.
//! Both files are created under the global locks, inside the byte budget, and
//! are evicted and swept with their stem. A complete `.blob` of the same
//! object, written by `prewarm` or a whole read, supersedes them.
use super::*;
use crate::shared::{Shared as SharedFuture, WeakShared};
use std::os::unix::fs::FileExt;

pub(super) const PAGE: u64 = 4096;
/// `PAGE` as a length in memory.
const PAGE_BYTES: usize = 4096;
const ENTRY_BYTES: usize = 16;
const ENTRY: u64 = ENTRY_BYTES as u64;
const HEADER_BYTES: usize = 128;
const HEADER: u64 = HEADER_BYTES as u64;
const MAGIC: &[u8; 8] = b"FYRRMAP1";
/// Header magic when the raw ETag exceeded [`MAX_INLINE_TAG`] and is stored as
/// its 32-byte SHA-256 digest. Distinct from [`MAGIC`] so hashed tags never
/// collide with inline raw ETags.
const MAGIC_HASHED: &[u8; 8] = b"FYRRMAP2";
/// Header layout: magic, size, generation, ETag length, ETag (or SHA-256 digest).
const GENERATION: std::ops::Range<usize> = 16..32;
const TAG: usize = 34;
const MAX_INLINE_TAG: usize = HEADER_BYTES - TAG;
/// Missing pages closer than this are fetched by one request, as Lance merges
/// its own reads (`block_size`, 64 KiB).
pub(super) const GAP_PAGES: u64 = 16;
/// Byte gap corresponding to [`GAP_PAGES`] (64 KiB), used to coalesce `get_ranges`.
pub(super) const COALESCE_GAP: u64 = GAP_PAGES * PAGE;
/// The largest single request, Lance's `max_iop_size` (16 MiB).
pub(super) const FETCH_PAGES: u64 = (16 << 20) / PAGE;
/// Requests of one read in flight at once.
const FETCH_CONCURRENCY: usize = 16;
/// A data or index file up to this size is downloaded whole on its first read rather
/// than in pages. Opening a reader touches the footer, the column metadata
/// and the first page of every data file, two or three dependent requests,
/// and warming then downloads the file anyway: one request instead of up to
/// four, at the cost of transferring the file before the first answer.
// shortcut: chosen from a measurement with added latency and no bandwidth
// limit; confirm it on an object store over a bandwidth-bound link.
pub(super) const WHOLE_FILE_BYTES: u64 = 2 << 20;

/// Pages of one stem verified in this process, valid for one map generation.
#[derive(Debug, Default)]
pub(super) struct VerifiedPages {
    generation: [u8; 16],
    bits: Vec<u64>,
}
impl VerifiedPages {
    fn get(&self, page: u64) -> bool {
        self.bits
            .get(usize::try_from(page / 64).unwrap_or(usize::MAX))
            .is_some_and(|word| word & (1 << (page % 64)) != 0)
    }
    fn set(&mut self, page: u64) {
        let Ok(word) = usize::try_from(page / 64) else {
            return;
        };
        if self.bits.len() <= word {
            self.bits.resize(word + 1, 0);
        }
        self.bits[word] |= 1 << (page % 64);
    }
}

/// Canonical ETag stored in a `.map` header: raw bytes when within
/// [`MAX_INLINE_TAG`], or a 32-byte SHA-256 digest under [`MAGIC_HASHED`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum HeaderTag {
    Inline(Vec<u8>),
    Hashed([u8; 32]),
}
impl HeaderTag {
    pub(super) fn from_raw(raw: &[u8]) -> Self {
        if raw.len() <= MAX_INLINE_TAG {
            Self::Inline(raw.to_vec())
        } else {
            Self::Hashed(Sha256::digest(raw).into())
        }
    }
}

/// The open sparse copy and page map of one stem.
pub(super) struct Pages {
    sparse: std::fs::File,
    map: std::fs::File,
    generation: [u8; 16],
    tag: HeaderTag,
}

/// One fetched run of pages: `[first, end)` and the bytes of those pages.
#[derive(Clone)]
pub(super) struct Fetched {
    pub(super) first: u64,
    pub(super) end: u64,
    /// The object size the response stated.
    pub(super) size: u64,
    pub(super) bytes: axum::body::Bytes,
}

/// Completed single-flight page run shared with coalesced waiters.
#[derive(Debug, Clone)]
struct FetchedRun {
    first: u64,
    end: u64,
    size: u64,
    bytes: axum::body::Bytes,
    raw_tag: Vec<u8>,
}

/// Cloneable error propagated from a single-flight page fetch to its waiters.
#[derive(Debug, Clone)]
struct FetchError {
    not_found_path: Option<String>,
    message: String,
}
impl FetchError {
    fn from_store(error: Error) -> Self {
        match error {
            Error::NotFound { path, source } => Self {
                not_found_path: Some(path),
                message: source.to_string(),
            },
            other => Self {
                not_found_path: None,
                message: other.to_string(),
            },
        }
    }
    fn failure() -> Self {
        Self {
            not_found_path: None,
            message: "storage_unavailable".to_owned(),
        }
    }
    fn into_store(self) -> Error {
        match self.not_found_path {
            Some(path) => Error::NotFound {
                path,
                source: self.message.into(),
            },
            None => Error::Generic {
                store: "mirror",
                source: self.message.into(),
            },
        }
    }
}

type InFlightOutcome = std::result::Result<Arc<FetchedRun>, FetchError>;
type SharedPageFetch = SharedFuture<InFlightOutcome>;

/// An in-flight remote page run tracked per blob so concurrent cold misses
/// of the same publication coalesce without outliving their last caller.
pub(super) struct InFlightRun {
    id: u64,
    first: u64,
    end: u64,
    size: u64,
    digest: Option<String>,
    result: WeakShared<InFlightOutcome>,
}
impl std::fmt::Debug for InFlightRun {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("InFlightRun")
            .field("id", &self.id)
            .field("first", &self.first)
            .field("end", &self.end)
            .field("size", &self.size)
            .finish_non_exhaustive()
    }
}

/// Removes an in-flight page fetch entry when the shared future finishes,
/// panics, or drops because its last caller was cancelled.
struct InFlightGuard {
    shared: Arc<Shared>,
    blob: PathBuf,
    id: u64,
    removed: bool,
}
impl InFlightGuard {
    fn remove(&mut self) {
        if self.removed {
            return;
        }
        self.removed = true;
        let mut fetches = crate::sync::lock(&self.shared.page_fetches);
        if let Some(runs) = fetches.get_mut(&self.blob) {
            runs.retain(|run| run.id != self.id);
            if runs.is_empty() {
                fetches.remove(&self.blob);
            }
        }
    }
}
impl Drop for InFlightGuard {
    fn drop(&mut self) {
        self.remove();
    }
}

impl MirrorStore {
    /// A `data/` or `_indices/` file of the bound dataset.
    pub(super) fn ranged_class(&self, location: &Path) -> bool {
        self.shared
            .dataset_cache_key
            .get()
            .is_some_and(|(_, root)| {
                location
                    .as_ref()
                    .strip_prefix(root.as_str())
                    .and_then(|relative| relative.strip_prefix('/'))
                    .is_some_and(|relative| {
                        relative.starts_with("data/") || relative.starts_with("_indices/")
                    })
            })
    }
    /// What the publication of this handle states for the object behind `blob`.
    pub(super) fn manifest_expected(&self, blob: &std::path::Path) -> Option<&Expected> {
        let name = blob.file_name()?.to_str()?;
        self.files.as_ref()?.by_name.get(name)?.expected.as_ref()
    }
    /// The size the publication of this handle states for the object behind `blob`.
    #[cfg(test)]
    pub(super) fn manifest_size(&self, blob: &std::path::Path) -> Option<u64> {
        self.manifest_expected(blob).map(|expected| expected.size)
    }
    /// The digest the publication of this handle states for the object behind `blob`.
    pub(super) fn manifest_digest(&self, blob: &std::path::Path) -> Option<&str> {
        self.manifest_expected(blob)
            .map(|expected| expected.digest.as_str())
    }
    /// A head of a paged file answered from the manifest: no request, no download.
    pub(super) fn head_result(location: &Path, blob: &std::path::Path, size: u64) -> GetResult {
        GetResult {
            payload: GetResultPayload::Stream(futures::stream::empty().boxed()),
            meta: Self::object_meta(location, blob, size),
            range: 0..0,
            attributes: Default::default(),
            extensions: Default::default(),
        }
    }
    /// Metadata of a paged object. The tag is derived from the blob name, which
    /// addresses this object: a head and a paged read of it agree, and no other
    /// object shares it. A read served by the complete file carries that file's
    /// local tag instead; Lance keys cached state by ETag only for version
    /// manifests, which are never paged.
    fn object_meta(location: &Path, blob: &std::path::Path, size: u64) -> ObjectMeta {
        ObjectMeta {
            location: location.clone(),
            last_modified: chrono::DateTime::UNIX_EPOCH,
            size,
            e_tag: blob
                .file_stem()
                .map(|stem| format!("\"fyrr-{}\"", stem.to_string_lossy())),
            version: None,
        }
    }
    /// An offset or length within one response or page.
    fn local(value: u64) -> Result<usize> {
        usize::try_from(value).map_err(|_| Self::failure())
    }
    fn page_digest(bytes: &[u8]) -> [u8; ENTRY_BYTES] {
        let digest = Sha256::digest(bytes);
        let mut entry = [0; ENTRY_BYTES];
        entry.copy_from_slice(&digest[..ENTRY_BYTES]);
        entry
    }
    /// Whether the page files of an object of `size` bytes fit the budget.
    pub(super) fn pages_fit(&self, size: u64) -> bool {
        size.saturating_add(Self::map_len(size)) <= self.shared.max_bytes
    }
    pub(super) fn map_len(size: u64) -> u64 {
        HEADER.saturating_add(size.div_ceil(PAGE).saturating_mul(ENTRY))
    }
    /// An owned private file, or `None` when it is absent or was unlinked
    /// (another task superseded or dropped the stem) since it was opened.
    fn open_existing(path: &std::path::Path) -> std::io::Result<Option<std::fs::File>> {
        let file = match std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .custom_flags(rustix::fs::OFlags::NOFOLLOW.bits() as i32)
            .open(path)
        {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error),
        };
        let meta = file.metadata()?;
        if meta.nlink() == 0 {
            return Ok(None);
        }
        if !Self::owned_private_file(&meta) {
            return Err(std::io::Error::other("storage_unavailable"));
        }
        Ok(Some(file))
    }
    /// The stem's files when both exist, are of the expected lengths and the
    /// map header names this object. A map without a valid header is still
    /// being created, or its creator died; either way it serves no pages.
    pub(super) fn open_pages(blob: &std::path::Path, size: u64) -> std::io::Result<Option<Pages>> {
        let Some(map) = Self::open_existing(&blob.with_extension("map"))? else {
            return Ok(None);
        };
        let Some(sparse) = Self::open_existing(&blob.with_extension("sparse"))? else {
            return Ok(None);
        };
        // A map unlinked while the sparse file was opened may belong to an
        // older generation than the sparse file: neither is used then.
        let map_meta = map.metadata()?;
        if map_meta.nlink() == 0
            || sparse.metadata()?.len() != size
            || map_meta.len() != Self::map_len(size)
        {
            return Ok(None);
        }
        let mut header = [0; HEADER_BYTES];
        map.read_exact_at(&mut header, 0)?;
        let Some((generation, tag)) = Self::parse_header(&header, size) else {
            return Ok(None);
        };
        Ok(Some(Pages {
            sparse,
            map,
            generation,
            tag,
        }))
    }
    pub(super) fn parse_header(
        header: &[u8; HEADER_BYTES],
        size: u64,
    ) -> Option<([u8; 16], HeaderTag)> {
        if header[8..16] != size.to_le_bytes() {
            return None;
        }
        let generation: [u8; 16] = header[GENERATION].try_into().ok()?;
        if generation == [0; 16] {
            return None;
        }
        let len = usize::from(u16::from_le_bytes([header[32], header[33]]));
        match &header[..8] {
            magic if magic == MAGIC => Some((
                generation,
                HeaderTag::Inline(header.get(TAG..TAG + len)?.to_vec()),
            )),
            magic if magic == MAGIC_HASHED => {
                if len != 32 {
                    return None;
                }
                let digest: [u8; 32] = header[TAG..TAG + 32].try_into().ok()?;
                Some((generation, HeaderTag::Hashed(digest)))
            }
            _ => None,
        }
    }
    pub(super) fn header(size: u64, generation: [u8; 16], tag: &HeaderTag) -> [u8; HEADER_BYTES] {
        let mut header = [0; HEADER_BYTES];
        header[8..16].copy_from_slice(&size.to_le_bytes());
        header[GENERATION].copy_from_slice(&generation);
        match tag {
            HeaderTag::Inline(bytes) => {
                header[..8].copy_from_slice(MAGIC);
                let len = u16::try_from(bytes.len()).expect("inline tag fits header");
                header[32..34].copy_from_slice(&len.to_le_bytes());
                header[TAG..TAG + bytes.len()].copy_from_slice(bytes);
            }
            HeaderTag::Hashed(digest) => {
                header[..8].copy_from_slice(MAGIC_HASHED);
                header[32..34].copy_from_slice(&(32_u16).to_le_bytes());
                header[TAG..TAG + 32].copy_from_slice(digest);
            }
        }
        header
    }
    /// Whether both `.sparse` and `.map` are still linked at `blob`'s paths
    /// with the same device and inode as the opened handles in `pages`.
    fn pages_still_linked(blob: &std::path::Path, pages: &Pages) -> bool {
        let linked = |file: &std::fs::File, extension: &str| -> bool {
            let Ok(fd_meta) = file.metadata() else {
                return false;
            };
            if fd_meta.nlink() == 0 {
                return false;
            }
            let Ok(path_meta) = blob.with_extension(extension).symlink_metadata() else {
                return false;
            };
            fd_meta.dev() == path_meta.dev() && fd_meta.ino() == path_meta.ino()
        };
        linked(&pages.sparse, "sparse") && linked(&pages.map, "map")
    }
    /// Checks `.map` before reading `.sparse` for pages `first..end`: a cold
    /// span with zero map entries allocates no buffer and issues no `.sparse`
    /// `pread`. Safe because `store_pages` always writes `.sparse` before `.map`.
    /// A page verified once in this generation of the map is not hashed again.
    fn read_span(
        &self,
        blob: &std::path::Path,
        pages: &Pages,
        (first, end): (u64, u64),
        size: u64,
    ) -> Result<(Vec<bool>, Option<Vec<u8>>)> {
        let count = Self::local(end.saturating_sub(first))?;
        let mut present = crate::sync::lock(&self.shared.verified_pages)
            .get(blob)
            .filter(|v| v.generation == pages.generation)
            .map_or_else(
                || vec![false; count],
                |v| (first..end).map(|page| v.get(page)).collect(),
            );
        let all_verified = present.iter().all(|verified| *verified);
        let entries = if all_verified {
            None
        } else {
            let mut entries = vec![0; count * ENTRY_BYTES];
            if pages
                .map
                .read_exact_at(
                    &mut entries,
                    HEADER.saturating_add(first.saturating_mul(ENTRY)),
                )
                .is_err()
            {
                return Ok((vec![false; count], None));
            }
            Some(entries)
        };
        let candidates: Vec<bool> = (0..count)
            .map(|index| {
                present[index]
                    || entries.as_ref().is_some_and(|buf| {
                        buf[index * ENTRY_BYTES..(index + 1) * ENTRY_BYTES] != [0; ENTRY_BYTES]
                    })
            })
            .collect();
        if !candidates.iter().any(|candidate| *candidate) {
            return Ok((present, None));
        }
        let span_start = first.saturating_mul(PAGE);
        let span_len = Self::local(
            end.saturating_mul(PAGE)
                .min(size)
                .saturating_sub(span_start),
        )?;
        let mut span = vec![0; span_len];
        let mut checked = Vec::new();
        let mut idx = 0;
        while idx < count {
            if !candidates[idx] {
                idx += 1;
                continue;
            }
            let run_start = idx;
            while idx < count && candidates[idx] {
                idx += 1;
            }
            let run_end = idx;
            let byte_start = run_start * PAGE_BYTES;
            let byte_end = (run_end * PAGE_BYTES).min(span_len);
            let file_offset = first.saturating_add(run_start as u64).saturating_mul(PAGE);
            #[cfg(test)]
            self.shared.test.sparse_reads.fetch_add(1, Ordering::SeqCst);
            if pages
                .sparse
                .read_exact_at(&mut span[byte_start..byte_end], file_offset)
                .is_err()
            {
                for flag in &mut present[run_start..run_end] {
                    *flag = false;
                }
                continue;
            }
            if let Some(entries) = entries.as_ref() {
                for page_idx in run_start..run_end {
                    if present[page_idx] {
                        continue;
                    }
                    let page_start = page_idx * PAGE_BYTES;
                    let page_end = (page_start + PAGE_BYTES).min(span_len);
                    let entry = &entries[page_idx * ENTRY_BYTES..(page_idx + 1) * ENTRY_BYTES];
                    if Self::page_digest(&span[page_start..page_end]) == entry {
                        present[page_idx] = true;
                        checked.push(first.saturating_add(page_idx as u64));
                    }
                }
            }
        }
        self.mark_verified(blob, pages, &checked);
        let buf = present.iter().any(|p| *p).then_some(span);
        Ok((present, buf))
    }
    fn mark_verified(&self, blob: &std::path::Path, pages: &Pages, page_indices: &[u64]) {
        if page_indices.is_empty() {
            return;
        }
        let mut verified = crate::sync::lock(&self.shared.verified_pages);
        // Guard under `verified_pages` lock against concurrent `remove_pages`
        // (which unlinks `.sparse`/`.map` before removing `blob` from this map).
        if !Self::pages_still_linked(blob, pages) {
            return;
        }
        let entry = verified.entry(blob.to_owned()).or_default();
        if entry.generation != pages.generation {
            *entry = VerifiedPages {
                generation: pages.generation,
                bits: Vec::new(),
            };
        }
        for page in page_indices {
            entry.set(*page);
        }
    }
    /// Missing pages grouped into requests: gaps up to `GAP_PAGES` are fetched
    /// with their neighbours unless an already in-flight run sits inside the
    /// gap, and no request exceeds `FETCH_PAGES`.
    pub(super) fn plan_avoiding(missing: &[u64], active: &[(u64, u64)]) -> Vec<(u64, u64)> {
        let mut runs: Vec<(u64, u64)> = Vec::new();
        for &page in missing {
            let bridged_active = runs.last().is_some_and(|&(_, end)| {
                active
                    .iter()
                    .any(|&(a_first, a_end)| a_first < page && end < a_end)
            });
            match runs.last_mut() {
                Some((first, end))
                    if !bridged_active
                        && page.saturating_sub(*end) <= GAP_PAGES
                        && page.saturating_add(1).saturating_sub(*first) <= FETCH_PAGES =>
                {
                    *end = page.saturating_add(1);
                }
                _ => runs.push((page, page.saturating_add(1))),
            }
        }
        runs
    }
    async fn fetch_run(
        &self,
        location: &Path,
        size: u64,
        (first, end): (u64, u64),
        counters: &IoCounters,
    ) -> Result<(Fetched, Vec<u8>)> {
        let range = first.saturating_mul(PAGE)..end.saturating_mul(PAGE).min(size);
        self.record(counters, Io::Request, 1);
        let response = self
            .target()
            .get_opts(
                location,
                GetOptions {
                    range: Some(range.clone().into()),
                    ..Default::default()
                },
            )
            .await?;
        if response.meta.size != size {
            let fetched = Fetched {
                first,
                end,
                size: response.meta.size,
                bytes: axum::body::Bytes::new(),
            };
            return Ok((fetched, Vec::new()));
        }
        if response.range != range {
            return Err(Self::failure());
        }
        let tag = response.meta.e_tag.clone().unwrap_or_default().into_bytes();
        let bytes = response.bytes().await?;
        self.record(counters, Io::Bytes, bytes.len() as u64);
        if bytes.len() as u64 != range.end.saturating_sub(range.start) {
            return Err(Self::failure());
        }
        Ok((
            Fetched {
                first,
                end,
                size,
                bytes,
            },
            tag,
        ))
    }
    /// Builds a shared single-flight page fetch that keeps running while any
    /// caller awaits it and cancels immediately when its last caller drops, so
    /// an abandoned fetch cannot outlive its lease or recreate swept files.
    #[allow(clippy::too_many_arguments)]
    fn build_page_fetch(
        &self,
        id: u64,
        location: Path,
        size: u64,
        run: (u64, u64),
        blob: PathBuf,
        pages: Option<Arc<Pages>>,
        counters: Arc<IoCounters>,
        semaphore: Arc<tokio::sync::Semaphore>,
    ) -> SharedPageFetch {
        let mirror = self.clone();
        let mut guard = InFlightGuard {
            shared: mirror.shared.clone(),
            blob: blob.clone(),
            id,
            removed: false,
        };
        SharedFuture::new(Box::pin(async move {
            let outcome = async {
                let _permit = semaphore
                    .acquire_owned()
                    .await
                    .map_err(|_| FetchError::failure())?;
                let (fetched, raw_tag) = mirror
                    .fetch_run(&location, size, run, &counters)
                    .await
                    .map_err(FetchError::from_store)?;
                if fetched.size != size {
                    // The object changed under its immutable name.
                    mirror.drop_pages(&blob).await;
                    return Err(FetchError::failure());
                }
                let header_tag = HeaderTag::from_raw(&raw_tag);
                let run = fetched.bytes.len() as u64;
                let pages = match pages {
                    Some(existing) if existing.tag != header_tag => {
                        mirror.drop_pages(&blob).await;
                        return Err(FetchError::failure());
                    }
                    Some(existing) if mirror.disk_fits(run) => Some(existing),
                    _ => mirror
                        .pages_with_room(&blob, size, &header_tag, run)
                        .await
                        .map_err(|_| FetchError::failure())?
                        .map(Arc::new),
                };
                if let Some(pages) = pages {
                    let store_mirror = mirror.clone();
                    let store_blob = blob.clone();
                    let to_store = fetched.clone();
                    let kept = tokio::task::spawn_blocking(move || {
                        store_mirror
                            .store_pages(&store_blob, &pages, &to_store)
                            .is_ok()
                            && store_mirror.disk_fits(0)
                    })
                    .await
                    .map_err(|_| FetchError::failure())?;
                    // Runs stored at once each saw the same room: together
                    // they may have filled the disk. The bytes are at hand.
                    if !kept {
                        mirror.drop_pages(&blob).await;
                    }
                }
                Ok(Arc::new(FetchedRun {
                    first: fetched.first,
                    end: fetched.end,
                    size: fetched.size,
                    bytes: fetched.bytes,
                    raw_tag,
                }))
            }
            .await;
            // Remove before `Shared` caches the outcome so errors are never
            // reused and subsequent readers see stored pages on disk.
            guard.remove();
            outcome
        }))
    }
    /// Answers `range` of a `data/` or `_indices/` object of `size` bytes from its pages,
    /// fetching the missing ones. File I/O and hashing run on the blocking pool.
    pub(super) async fn read_pages(
        &self,
        location: &Path,
        range: std::ops::Range<u64>,
        size: u64,
        blob: &std::path::Path,
        counters: &Arc<IoCounters>,
    ) -> Result<GetResult> {
        let mut results = self
            .read_pages_ranges(location, std::slice::from_ref(&range), size, blob, counters)
            .await?;
        let out = results.pop().ok_or_else(Self::failure)?;
        Ok(GetResult {
            payload: GetResultPayload::Stream(
                futures::stream::once(async move { Ok(out) }).boxed(),
            ),
            meta: Self::object_meta(location, blob, size),
            range,
            attributes: Default::default(),
            extensions: Default::default(),
        })
    }
    /// Answers multiple validated `ranges` of a paged object in one open/map
    /// check, coalescing missing pages by [`GAP_PAGES`] and single-flighting
    /// overlapping cold misses across concurrent callers.
    pub(super) async fn read_pages_ranges(
        &self,
        location: &Path,
        ranges: &[std::ops::Range<u64>],
        size: u64,
        blob: &std::path::Path,
        counters: &Arc<IoCounters>,
    ) -> Result<Vec<axum::body::Bytes>> {
        if ranges.is_empty() {
            return Ok(Vec::new());
        }
        let mut page_spans: Vec<(u64, u64)> = ranges
            .iter()
            .map(|r| (r.start / PAGE, r.end.div_ceil(PAGE)))
            .collect();
        page_spans.sort_unstable();
        let mut spans: Vec<(u64, u64)> = Vec::with_capacity(page_spans.len());
        for (first, end) in page_spans {
            match spans.last_mut() {
                Some((_, last_end)) if first <= *last_end => {
                    *last_end = (*last_end).max(end);
                }
                _ => spans.push((first, end)),
            }
        }
        let mut retried = false;
        loop {
            let (pages, buffers, missing) = {
                let mirror = self.clone();
                let blob = blob.to_owned();
                let spans = spans.clone();
                tokio::task::spawn_blocking(move || -> Result<_> {
                    let Some(pages) = Self::open_pages(&blob, size).map_err(|_| Self::failure())?
                    else {
                        let mut missing = Vec::new();
                        for &(first, end) in &spans {
                            missing.extend(first..end);
                        }
                        return Ok((None, vec![None; spans.len()], missing));
                    };
                    let mut buffers = Vec::with_capacity(spans.len());
                    let mut missing = Vec::new();
                    for &(first, end) in &spans {
                        let (present, buf) = mirror.read_span(&blob, &pages, (first, end), size)?;
                        for (offset, ok) in present.into_iter().enumerate() {
                            if !ok {
                                missing.push(first.saturating_add(offset as u64));
                            }
                        }
                        buffers.push(buf);
                    }
                    Ok((Some(Arc::new(pages)), buffers, missing))
                })
                .await
                .map_err(|_| Self::failure())??
            };
            if missing.is_empty() {
                self.record(counters, Io::Hit, 1);
                let span_bytes: Vec<axum::body::Bytes> = buffers
                    .into_iter()
                    .map(|buf| axum::body::Bytes::from(buf.unwrap_or_default()))
                    .collect();
                return self
                    .finish_pages_ranges(blob, size, ranges, &spans, &span_bytes)
                    .await;
            }
            let digest = self.manifest_digest(blob).map(str::to_owned);
            let mut stale: Vec<SharedPageFetch> = Vec::new();
            let waiters = {
                let mut waiters: Vec<(u64, SharedPageFetch)> = Vec::new();
                let mut active_spans: Vec<(u64, u64)> = Vec::new();
                let mut uncovered = Vec::new();
                let mut fetches = crate::sync::lock(&self.shared.page_fetches);
                if let Some(runs) = fetches.get(blob) {
                    for run in runs {
                        if run.size == size
                            && run.digest == digest
                            && let Some(shared) = run.result.upgrade()
                        {
                            if shared.peek().is_some_and(Result::is_err) {
                                stale.push(shared);
                            } else {
                                active_spans.push((run.first, run.end));
                                stale.push(shared);
                            }
                        }
                    }
                }
                for &page in &missing {
                    let mut joined = false;
                    if let Some(runs) = fetches.get(blob) {
                        for run in runs {
                            if run.first <= page
                                && page < run.end
                                && run.size == size
                                && run.digest == digest
                                && let Some(shared) = run.result.upgrade()
                            {
                                if shared.peek().is_some_and(Result::is_err) {
                                    stale.push(shared);
                                    continue;
                                }
                                if !waiters.iter().any(|(id, _)| *id == run.id) {
                                    waiters.push((run.id, shared));
                                } else {
                                    stale.push(shared);
                                }
                                joined = true;
                                break;
                            }
                        }
                    }
                    if !joined {
                        uncovered.push(page);
                    }
                }
                if !retried && !uncovered.is_empty() {
                    let freshly_verified = crate::sync::lock(&self.shared.verified_pages)
                        .get(blob)
                        .is_some_and(|v| uncovered.iter().any(|&p| v.get(p)));
                    if freshly_verified {
                        drop(fetches);
                        drop(stale);
                        drop(waiters);
                        retried = true;
                        continue;
                    }
                }
                let new_runs = Self::plan_avoiding(&uncovered, &active_spans);
                if !new_runs.is_empty() {
                    let semaphore = Arc::new(tokio::sync::Semaphore::new(FETCH_CONCURRENCY));
                    let active = fetches.entry(blob.to_owned()).or_default();
                    for run in new_runs {
                        let id = self
                            .shared
                            .next_page_fetch_id
                            .fetch_add(1, Ordering::Relaxed);
                        let shared = self.build_page_fetch(
                            id,
                            location.clone(),
                            size,
                            run,
                            blob.to_owned(),
                            pages.clone(),
                            counters.clone(),
                            semaphore.clone(),
                        );
                        let weak = shared.downgrade();
                        active.push(InFlightRun {
                            id,
                            first: run.0,
                            end: run.1,
                            size,
                            digest: digest.clone(),
                            result: weak,
                        });
                        waiters.push((id, shared));
                    }
                }
                waiters
            };
            drop(stale);
            let fetched: Vec<Arc<FetchedRun>> =
                futures::future::try_join_all(waiters.into_iter().map(|(_, shared)| async move {
                    shared.await.map_err(FetchError::into_store)
                }))
                .await?;
            if fetched.iter().any(|f| f.size != size) {
                self.drop_pages(blob).await;
                return Err(Self::failure());
            }
            let raw_tag = &fetched[0].raw_tag;
            let header_tag = HeaderTag::from_raw(raw_tag);
            if fetched.iter().any(|f| &f.raw_tag != raw_tag)
                || pages.as_ref().is_some_and(|p| p.tag != header_tag)
            {
                self.drop_pages(blob).await;
                return Err(Self::failure());
            }
            let mut span_bytes = Vec::with_capacity(spans.len());
            for (&(first, end), buf) in spans.iter().zip(buffers) {
                let start = first.saturating_mul(PAGE);
                let len = Self::local(end.saturating_mul(PAGE).min(size).saturating_sub(start))?;
                if buf.is_none()
                    && let Some(whole) = fetched.iter().find(|f| f.first <= first && end <= f.end)
                {
                    let source =
                        Self::local(first.saturating_sub(whole.first).saturating_mul(PAGE))?;
                    span_bytes.push(whole.bytes.slice(source..source + len));
                    continue;
                }
                let mut span = buf.unwrap_or_else(|| vec![0; len]);
                for f in &fetched {
                    // A run may reach past the span for the pages it groups.
                    let from = f.first.max(first);
                    let to = f.end.min(end);
                    if from >= to {
                        continue;
                    }
                    let source = Self::local(from.saturating_sub(f.first).saturating_mul(PAGE))?;
                    let target = Self::local(from.saturating_sub(first).saturating_mul(PAGE))?;
                    let copy_len = Self::local(
                        to.saturating_mul(PAGE)
                            .min(size)
                            .saturating_sub(from.saturating_mul(PAGE)),
                    )?;
                    span[target..target + copy_len]
                        .copy_from_slice(&f.bytes[source..source + copy_len]);
                }
                span_bytes.push(axum::body::Bytes::from(span));
            }
            return self
                .finish_pages_ranges(blob, size, ranges, &spans, &span_bytes)
                .await;
        }
    }
    fn covers_whole(ranges: &[std::ops::Range<u64>], size: u64) -> bool {
        let mut sorted: Vec<(u64, u64)> = ranges.iter().map(|r| (r.start, r.end)).collect();
        sorted.sort_unstable();
        let mut end = 0_u64;
        for (start, r_end) in sorted {
            if start > end {
                return false;
            }
            end = end.max(r_end);
        }
        end == size
    }
    /// Verifies the whole file against `Expected.digest` off the runtime when
    /// the requested ranges cover `0..size`, dropping pages on mismatch.
    async fn finish_pages_ranges(
        &self,
        blob: &std::path::Path,
        size: u64,
        ranges: &[std::ops::Range<u64>],
        spans: &[(u64, u64)],
        span_bytes: &[axum::body::Bytes],
    ) -> Result<Vec<axum::body::Bytes>> {
        if Self::covers_whole(ranges, size)
            && let Some(expected) = self.manifest_expected(blob)
            && span_bytes.len() == 1
            && span_bytes[0].len() as u64 == size
        {
            let whole = span_bytes[0].clone();
            let computed = tokio::task::spawn_blocking(move || fyrr_core::pages::digest(&whole))
                .await
                .map_err(|_| Self::failure())?;
            if computed != expected.digest {
                if let Some(name) = blob.file_name().and_then(|n| n.to_str()) {
                    Self::digest_mismatch(name);
                }
                self.drop_pages(blob).await;
                return Err(Self::failure());
            }
        }
        Self::slice_spans(spans, span_bytes, ranges)
    }
    fn slice_spans(
        spans: &[(u64, u64)],
        span_bytes: &[axum::body::Bytes],
        ranges: &[std::ops::Range<u64>],
    ) -> Result<Vec<axum::body::Bytes>> {
        let mut out = Vec::with_capacity(ranges.len());
        for r in ranges {
            let page = r.start / PAGE;
            let idx = spans
                .partition_point(|(first, _)| *first <= page)
                .checked_sub(1)
                .ok_or_else(Self::failure)?;
            let span_start = spans[idx].0.saturating_mul(PAGE);
            let from = Self::local(r.start.saturating_sub(span_start))?;
            let to = Self::local(r.end.saturating_sub(span_start))?;
            out.push(span_bytes[idx].slice(from..to));
        }
        Ok(out)
    }
    /// Writes fetched pages, each before its entry, skipping if the stem was
    /// concurrently unlinked or replaced.
    pub(super) fn store_pages(
        &self,
        blob: &std::path::Path,
        pages: &Pages,
        f: &Fetched,
    ) -> Result<()> {
        if !Self::pages_still_linked(blob, pages) {
            return Ok(());
        }
        #[cfg(test)]
        if self.shared.test.write_fails.load(Ordering::Relaxed) {
            return Err(Self::failure());
        }
        // The run's pages with one write, then their entries with one: no
        // entry is written before its page.
        pages
            .sparse
            .write_all_at(&f.bytes, f.first.saturating_mul(PAGE))
            .map_err(|_| Self::failure())?;
        let entries: Vec<u8> = f
            .bytes
            .chunks(PAGE_BYTES)
            .flat_map(Self::page_digest)
            .collect();
        pages
            .map
            .write_all_at(
                &entries,
                HEADER.saturating_add(f.first.saturating_mul(ENTRY)),
            )
            .map_err(|_| Self::failure())?;
        self.mark_verified(blob, pages, &(f.first..f.end).collect::<Vec<_>>());
        Ok(())
    }
    /// The stem's files with room for a run of `run` bytes, created inside the
    /// byte budget if there are none, or `None` when they or the run do not
    /// fit, the disk refuses them or the complete file exists (the read is
    /// then served without keeping its pages). It holds the global locks, so a
    /// map without a valid header seen here was left by a dead creator and is
    /// replaced.
    async fn pages_with_room(
        &self,
        blob: &std::path::Path,
        size: u64,
        tag: &HeaderTag,
        run: u64,
    ) -> Result<Option<Pages>> {
        let generation = fyrr_storage::random_tag()
            .map_err(|_| Self::failure())?
            .to_be_bytes();
        let header = Self::header(size, generation, tag);
        let locked = self.locked().await.map_err(|_| Self::failure())?;
        // The complete file, published or being downloaded, supersedes pages.
        // A partial left by a failed download is removed rather than obeyed.
        let partial = blob.with_extension("partial");
        if partial.exists() {
            Self::remove_idle_partial(&partial).map_err(|_| Self::failure())?;
        }
        if blob.symlink_metadata().is_ok() || partial.exists() {
            return Ok(None);
        }
        if let Some(pages) = Self::open_pages(blob, size).map_err(|_| Self::failure())? {
            if &pages.tag != tag {
                // The object changed under its immutable name.
                self.remove_pages(blob).map_err(|_| Self::failure())?;
                return Err(Self::failure());
            }
            let (_locked, room) = self.room(locked, 0, run, true).await?;
            return Ok(room.then_some(pages));
        }
        self.remove_pages(blob).map_err(|_| Self::failure())?;
        // The file counts at its length; of it only the run is written now.
        let map_len = Self::map_len(size);
        let (_locked, room) = self
            .room(
                locked,
                size.saturating_add(map_len),
                run.saturating_add(map_len),
                true,
            )
            .await?;
        if !room {
            return Ok(None);
        }
        let create = |path: &std::path::Path, len: u64| -> std::io::Result<std::fs::File> {
            let file = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .create_new(true)
                .mode(0o600)
                .custom_flags(rustix::fs::OFlags::NOFOLLOW.bits() as i32)
                .open(path)?;
            file.set_len(len)?;
            Ok(file)
        };
        let created = create(&blob.with_extension("sparse"), size).and_then(|sparse| {
            let map = create(&blob.with_extension("map"), map_len)?;
            map.write_all_at(&header, 0)?;
            Ok((sparse, map))
        });
        let Ok((sparse, map)) = created else {
            self.remove_pages(blob).map_err(|_| Self::failure())?;
            return Ok(None);
        };
        Ok(Some(Pages {
            sparse,
            map,
            generation,
            tag: tag.clone(),
        }))
    }
    /// Removes a stem's page files, under the global locks.
    async fn drop_pages(&self, blob: &std::path::Path) {
        let _lock = self.shared.lock.lock().await;
        if let Ok(_host) = self.host_lock().await {
            let _ = self.remove_pages(blob);
        }
    }
    /// Removes a stem's page files; the caller holds the global locks. The
    /// budget forgets their sizes, since a new file may reuse their inodes.
    pub(super) fn remove_pages(&self, blob: &std::path::Path) -> std::io::Result<()> {
        for extension in ["sparse", "map"] {
            let path = blob.with_extension(extension);
            Self::remove_partial(&path)?;
            if let Some(name) = path.file_name() {
                crate::sync::lock(&self.shared.usage)
                    .sizes
                    .remove(name.to_string_lossy().as_ref());
            }
        }
        crate::sync::lock(&self.shared.verified_pages).remove(blob);
        Ok(())
    }
}
