//! Optional local page trees for partial reads during a restart. A proof
//! authenticates only the pages read here. It never populates `verified`.
use super::*;
use axum::body::Bytes;
use fyrr_core::pages::{self, ENTRY_BYTES, PAGE_BYTES, Parent, Table};
use std::fs::File;
use std::ops::Range;
use std::os::unix::fs::FileExt;
use tokio::sync::{Semaphore, SemaphorePermit};

/// Bound the levels retained across all simultaneous fills and verifications.
/// Never wait for room. A file without a proof uses whole-file verification.
pub(super) struct Hash {
    pub(super) table: Table,
    pub(super) budget: Option<SemaphorePermit<'static>>,
}

impl Hash {
    pub(super) fn new(size: u64, keep: impl FnOnce() -> bool) -> Self {
        static ROOM: Semaphore = Semaphore::const_new(32 << 20);
        if size > pages::SIDECAR_MIN_BYTES
            && keep()
            && let Ok(bytes) = u32::try_from(pages::sidecar_len(size))
            && let Ok(permit) = ROOM.try_acquire_many(bytes)
        {
            Self {
                table: Table::keeping_sized(&pages::levels(size)),
                budget: Some(permit),
            }
        } else {
            Self {
                table: Table::new(),
                budget: None,
            }
        }
    }
}

impl MirrorStore {
    /// Reserve the final length under the same locks as a blob. Write outside
    /// them. A torn or concurrently evicted proof is just a miss.
    pub(super) fn save_proof(
        &self,
        blob: &std::path::Path,
        parts: Vec<Vec<u8>>,
        locked: Option<Locked>,
        fingerprint: &CachedFile,
    ) -> Option<()> {
        // A whole verification may itself be under the directory locks.
        // Never wait for them to backfill a missing proof.
        let locked = match locked {
            Some(locked) => locked,
            None => {
                let lock = self.shared.lock.clone().try_lock_owned().ok()?;
                let host =
                    Self::private_file(&self.shared.directory.join("mirror.lock"), true).ok()?;
                host.try_lock().ok()?;
                if Self::file_fingerprint(blob).ok()?? != *fingerprint {
                    return None;
                }
                Locked {
                    _host: host,
                    _lock: lock,
                }
            }
        };
        let bytes = parts.iter().map(|p| p.len() as u64).sum::<u64>();
        if self.used_bytes().ok()?.checked_add(bytes)? > self.shared.max_bytes {
            return None;
        }
        let mut output = std::fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .open(blob.with_extension("proof"))
            .ok()?;
        output.set_len(bytes).ok()?;
        drop(locked);
        for part in parts {
            output.write_all(&part).ok()?;
        }
        Some(())
    }

    /// The caller has already checked the ranges against the pinned size.
    /// Leave whole reads, fills, and the usual verified hit on their own path.
    pub(super) async fn proved_ranges(
        &self,
        blob: &std::path::Path,
        expected: Option<&Expected>,
        ranges: &[Range<u64>],
    ) -> Option<(std::fs::Metadata, Vec<Bytes>)> {
        let expected = expected?;
        if expected.size <= pages::SIDECAR_MIN_BYTES
            || self.shared.verified.read().expect("verified lock").contains_key(blob)
            // Count entire pages, even for one-byte ranges and before merging.
            || ranges.iter().try_fold(0_u64, |sum, r| {
                sum.checked_add(r.end.div_ceil(range::PAGE) - r.start / range::PAGE)
            })? >= expected.size.div_ceil(range::PAGE).min(range::FETCH_PAGES)
            || blob.symlink_metadata().is_err()
        {
            return None;
        }
        let expected = expected.clone();
        let blob = blob.to_owned();
        let ranges = ranges.to_vec();
        tokio::task::spawn_blocking(move || {
            let file = Self::private_file(&blob, false).ok()?;
            let meta = file.metadata().ok()?;
            if meta.len() != expected.size {
                return None;
            }
            let checksum = Self::private_file(&blob.with_extension("checksum"), false).ok()?;
            let mut digest = [0; crate::file_digest::DIGEST_LEN];
            if checksum.metadata().ok()?.len() != digest.len() as u64
                || checksum.read_exact_at(&mut digest, 0).is_err()
                || digest != expected.digest.as_bytes()
            {
                return None;
            }
            let tree = Self::private_file(&blob.with_extension("proof"), false).ok()?;
            let len = pages::sidecar_len(expected.size);
            let mut trailer = [0; pages::TRAILER_BYTES];
            if tree.metadata().ok()?.len() != len
                || tree
                    .read_exact_at(&mut trailer, len - pages::TRAILER_BYTES as u64)
                    .is_err()
                || trailer != pages::trailer(expected.size, &expected.digest)?
            {
                return None;
            }
            let proof = Proof { tree, expected };
            let bytes = Self::read_blob_ranges(&file, &ranges, Some(&proof)).ok()?;
            Some((meta, bytes))
        })
        .await
        .ok()?
    }
}

pub(super) struct Proof {
    tree: File,
    expected: Expected,
}

impl Proof {
    /// Read one chunk of leaf entries and authenticate its path to the
    /// manifest root. Only a page of entries per level is needed.
    fn entries(&self, level: usize, index: u64) -> Option<[u8; PAGE_BYTES]> {
        let chunk = pages::chunk_of(self.expected.size, level, index)?;
        let mut bytes = [0; PAGE_BYTES];
        let len = usize::try_from(chunk.bytes.end - chunk.bytes.start).ok()?;
        let data = &mut bytes[..len];
        self.tree.read_exact_at(data, chunk.bytes.start).ok()?;
        let parent;
        let check = if chunk.parent.is_some() {
            let next = index / pages::CHUNK_ENTRIES as u64;
            parent = self.entries(level + 1, next)?;
            Parent::Entry(entry(&parent, next))
        } else {
            Parent::Root(&self.expected.digest)
        };
        pages::authentic(data, check).then_some(bytes)
    }

    /// Extract only bytes from authenticated buffers, including both partial
    /// boundary pages and the possibly short final page of the file.
    pub(super) fn read(&self, file: &File, range: &Range<u64>) -> Option<Bytes> {
        let mut output = Vec::with_capacity(usize::try_from(range.end - range.start).ok()?);
        let mut page = [0; PAGE_BYTES];
        let mut entries = [0; PAGE_BYTES];
        let first = range.start / range::PAGE;
        for index in first..range.end.div_ceil(range::PAGE) {
            if index == first || index.is_multiple_of(pages::CHUNK_ENTRIES as u64) {
                entries = self.entries(0, index)?;
            }
            let offset = index * range::PAGE;
            let data = &mut page[..(self.expected.size - offset).min(range::PAGE) as usize];
            file.read_exact_at(data, offset).ok()?;
            if !pages::authentic(data, Parent::Entry(entry(&entries, index))) {
                return None;
            }
            let from = usize::try_from(range.start.saturating_sub(offset)).ok()?;
            let to = (range.end - offset).min(range::PAGE) as usize;
            output.extend_from_slice(&data[from..to]);
        }
        Some(output.into())
    }
}

fn entry(chunk: &[u8; PAGE_BYTES], index: u64) -> &pages::Entry {
    let within = usize::try_from(index % pages::CHUNK_ENTRIES as u64).expect("one chunk");
    let at = within * ENTRY_BYTES;
    chunk[at..at + ENTRY_BYTES].try_into().expect("one entry")
}
