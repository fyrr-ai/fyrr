//! The nodes of a complete mirror file, kept next to it as `<stem>.nodes`:
//! every level of its page tree, level 0 first, then a trailer, laid out as a
//! sidecar is ([`fyrr_core::pages`]). A download builds them as its bytes
//! pass and a blob without them builds them again, both into
//! `<stem>.npartial` under the stem's download lock. A read checks the
//! trailer first, which only filters: each page it serves is checked against
//! its level-0 entry, and each chunk of entries it uses against its entry one
//! level up, up to the top, which the handle's digest checks.

use axum::body::Bytes;
use fyrr_core::pages::{self, ENTRY_BYTES, Entry, PAGE_BYTES, Parent, TRAILER_BYTES};
use std::collections::{BTreeMap, BTreeSet};
use std::os::unix::fs::FileExt;

/// Bytes of the nodes of a file of `size` bytes.
pub(super) fn nodes_len(size: u64) -> u64 {
    pages::sidecar_len(size)
}

/// Bytes hashed between two writes of level 0: at most 64 pages, so a body
/// chunk of any size holds at most 1 KiB of level-0 entries at once.
const SLICE: usize = 256 * 1024;

/// Builds the nodes of a file of `size` bytes into `file`, sized at
/// [`nodes_len`], from the file's bytes in order: level 0 as its pages
/// complete, the levels above and the trailer at the end.
pub(super) struct NodesWriter {
    table: pages::Table,
    file: std::fs::File,
    size: u64,
    /// Bytes of level 0 written so far.
    written: u64,
    /// The most bytes of level 0 held at once, for tests.
    #[cfg(test)]
    most_held: usize,
}

impl NodesWriter {
    pub(super) fn new(file: std::fs::File, size: u64) -> Self {
        let mut entries = pages::levels(size);
        // Level 0 is written as it grows, never held whole.
        if let Some(first) = entries.first_mut() {
            *first = 0;
        }
        let mut table = pages::Table::keeping();
        table.reserve_kept(&entries);
        Self {
            table,
            file,
            size,
            written: 0,
            #[cfg(test)]
            most_held: 0,
        }
    }

    /// The bytes taken so far.
    pub(super) fn len(&self) -> u64 {
        self.table.len()
    }

    /// Takes the next `bytes` of the file.
    pub(super) fn update(&mut self, mut bytes: &[u8]) -> std::io::Result<()> {
        while !bytes.is_empty() {
            let take = bytes.len().min(SLICE);
            self.table.update(&bytes[..take]);
            bytes = &bytes[take..];
            let level0 = self.table.take_level0();
            #[cfg(test)]
            {
                self.most_held = self.most_held.max(level0.len());
            }
            self.write_level0(&level0)?;
        }
        Ok(())
    }

    fn write_level0(&mut self, entries: &[u8]) -> std::io::Result<()> {
        if !entries.is_empty() {
            self.file.write_all_at(entries, self.written)?;
            self.written += entries.len() as u64;
        }
        Ok(())
    }

    /// The root of every byte taken, once the rest of the nodes and the
    /// trailer are written, and the file they are in.
    pub(super) fn finish(mut self) -> std::io::Result<(String, std::fs::File)> {
        let table = std::mem::take(&mut self.table);
        let (root, mut levels) = table.finish_levels();
        let offsets = pages::level_offsets(self.size);
        if !levels.is_empty() {
            // The entries of level 0 not taken yet, its last page's among them.
            let rest = std::mem::take(&mut levels[0]);
            self.write_level0(&rest)?;
        }
        for (level, entries) in levels.iter().enumerate().skip(1) {
            let at = offsets.get(level).copied().ok_or_else(Self::malformed)?;
            self.file.write_all_at(entries, at)?;
        }
        let trailer = pages::trailer(self.size, &root).ok_or_else(Self::malformed)?;
        self.file
            .write_all_at(&trailer, nodes_len(self.size) - TRAILER_BYTES as u64)?;
        Ok((root, self.file))
    }

    fn malformed() -> std::io::Error {
        std::io::Error::other("the nodes do not have the file's shape")
    }
}

/// The root the trailer of `nodes` names for a blob of `size` bytes, if they
/// are nodes of a file of that size at all. It proves nothing: every chunk a
/// read uses is checked up to the digest.
pub(super) fn trailer_root(nodes: &std::fs::File, size: u64) -> std::io::Result<Option<String>> {
    if nodes.metadata()?.len() != nodes_len(size) {
        return Ok(None);
    }
    let mut trailer = [0; TRAILER_BYTES];
    nodes.read_exact_at(&mut trailer, nodes_len(size) - TRAILER_BYTES as u64)?;
    let root = format!("sha256:{}", hex::encode(&trailer[16..48]));
    Ok((pages::trailer(size, &root) == Some(trailer)).then_some(root))
}

/// What a verified read found wrong.
#[derive(Debug)]
pub(super) enum Corrupt {
    /// A page does not match its authenticated entry: the blob is bad.
    Page,
    /// A chunk of the nodes does not match its parent: the nodes are bad.
    Node,
    /// Neither could be read: no verdict on either.
    Io,
}

impl From<std::io::Error> for Corrupt {
    fn from(_: std::io::Error) -> Self {
        Self::Io
    }
}

/// What one verified read took: pages read from the blob, and the most bytes
/// of pages and nodes it held at once.
#[derive(Debug, Default)]
pub(super) struct ReadCost {
    pub(super) pages: u64,
    pub(super) most_held: usize,
}

/// Bytes `range` of a blob of `size` bytes, every page they lie in checked
/// against its entry in `nodes`, and every chunk of entries it takes checked
/// up to `digest`, unless `checked` holds it from the read before. On
/// return `checked` holds the chunks this read used, for the next.
pub(super) fn read_verified(
    blob: &std::fs::File,
    nodes: &std::fs::File,
    size: u64,
    digest: &str,
    range: std::ops::Range<u64>,
    checked: &mut BTreeMap<u64, Vec<u8>>,
    cost: &mut ReadCost,
) -> Result<Bytes, Corrupt> {
    if range.is_empty() {
        return Ok(Bytes::new());
    }
    let page = PAGE_BYTES as u64;
    let (first, end) = (range.start / page, range.end.div_ceil(page));
    let start = first * page;
    let mut bytes = vec![0; usize::try_from(size.min(end * page) - start).map_err(io)?];
    blob.read_exact_at(&mut bytes, start)?;
    cost.pages += end - first;
    let mut chunks = Chunks {
        nodes,
        size,
        digest,
        offsets: pages::level_offsets(size),
        checked: std::mem::take(checked),
        used: BTreeSet::new(),
    };
    for (index, page_bytes) in (first..end).zip(bytes.chunks(PAGE_BYTES)) {
        let entry = chunks.entry(0, index)?;
        if !pages::authentic(page_bytes, Parent::Entry(&entry)) {
            return Err(Corrupt::Page);
        }
    }
    let skip = usize::try_from(range.start - start).map_err(io)?;
    let length = usize::try_from(range.end - range.start).map_err(io)?;
    cost.most_held = cost
        .most_held
        .max(bytes.len() + chunks.checked.values().map(Vec::len).sum::<usize>());
    let Chunks {
        checked: mut kept,
        used,
        ..
    } = chunks;
    kept.retain(|start, _| used.contains(start));
    *checked = kept;
    // The part of the pages asked for, out of their own allocation.
    Ok(Bytes::from(bytes).slice(skip..skip + length))
}

fn io(error: std::num::TryFromIntError) -> std::io::Error {
    std::io::Error::other(error)
}

/// The chunks of one file's nodes a read has checked, by where they start.
struct Chunks<'a> {
    nodes: &'a std::fs::File,
    size: u64,
    digest: &'a str,
    offsets: Vec<u64>,
    checked: BTreeMap<u64, Vec<u8>>,
    /// The chunks this read used, checked now or before.
    used: BTreeSet<u64>,
}

impl Chunks<'_> {
    /// Entry `index` of level `level`, from a chunk checked up to the digest.
    fn entry(&mut self, level: usize, index: u64) -> Result<Entry, Corrupt> {
        let chunk = pages::chunk_of(self.size, level, index).ok_or(Corrupt::Node)?;
        self.used.insert(chunk.bytes.start);
        if !self.checked.contains_key(&chunk.bytes.start) {
            let mut bytes =
                vec![0; usize::try_from(chunk.bytes.end - chunk.bytes.start).map_err(io)?];
            self.nodes.read_exact_at(&mut bytes, chunk.bytes.start)?;
            let authentic = match chunk.parent {
                None => pages::authentic(&bytes, Parent::Root(self.digest)),
                Some(at) => {
                    let above = self.offsets.get(level + 1).ok_or(Corrupt::Node)?;
                    let parent = self.entry(level + 1, (at - above) / ENTRY_BYTES as u64)?;
                    pages::authentic(&bytes, Parent::Entry(&parent))
                }
            };
            if !authentic {
                return Err(Corrupt::Node);
            }
            self.checked.insert(chunk.bytes.start, bytes);
        }
        let at = self.offsets[level] + index * ENTRY_BYTES as u64 - chunk.bytes.start;
        let at = usize::try_from(at).map_err(io)?;
        let mut entry = [0; ENTRY_BYTES];
        entry.copy_from_slice(&self.checked[&chunk.bytes.start][at..at + ENTRY_BYTES]);
        Ok(entry)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample(len: usize) -> Vec<u8> {
        (0..len)
            .map(|i| u8::try_from((i * 7 + i / PAGE_BYTES) % 256).unwrap())
            .collect()
    }

    /// The root and the nodes of `bytes` fed in pieces of `step`, and the
    /// most bytes of level 0 held at once.
    fn nodes_of(bytes: &[u8], step: usize) -> (String, Vec<u8>, usize) {
        let path = std::env::temp_dir().join(format!(
            "fyrr-nodes-{}-{}-{step}",
            std::process::id(),
            bytes.len()
        ));
        let file = std::fs::File::options()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&path)
            .unwrap();
        file.set_len(nodes_len(bytes.len() as u64)).unwrap();
        let mut writer = NodesWriter::new(file, bytes.len() as u64);
        for piece in bytes.chunks(step.max(1)) {
            writer.update(piece).unwrap();
        }
        let held = writer.most_held;
        let (root, _) = writer.finish().unwrap();
        let nodes = std::fs::read(&path).unwrap();
        std::fs::remove_file(path).unwrap();
        (root, nodes, held)
    }

    /// The nodes match the writer's tree byte for byte: its sidecar above
    /// the threshold, its levels and trailer up to it.
    #[test]
    fn the_nodes_file_matches_the_writer_tree() {
        let t = usize::try_from(pages::SIDECAR_MIN_BYTES).unwrap();
        for len in [0, 5_000, t, t + 1] {
            let bytes = sample(len);
            let mut table = pages::Table::keeping();
            table.update(&bytes);
            let expected = if len > t {
                table.finish_sidecar().1.unwrap().concat()
            } else {
                let (root, levels) = table.finish_levels();
                let mut nodes = levels.concat();
                nodes.extend(pages::trailer(len as u64, &root).unwrap());
                nodes
            };
            for step in [1000, PAGE_BYTES, len] {
                let (root, nodes, _) = nodes_of(&bytes, step);
                assert_eq!(root, pages::digest(&bytes), "{len} by {step}");
                assert_eq!(nodes, expected, "{len} by {step}");
            }
        }
    }

    /// A run that starts past its first page yields its bytes out of the
    /// pages it read, holding no more at once than the run takes from the
    /// small pool.
    #[test]
    fn a_trimmed_run_holds_no_more_than_its_need() {
        let bytes = sample(100_000);
        let size = bytes.len() as u64;
        let (root, nodes, _) = nodes_of(&bytes, bytes.len());
        let path = std::env::temp_dir().join(format!("fyrr-trimmed-{}", std::process::id()));
        std::fs::write(path.with_extension("blob"), &bytes).unwrap();
        std::fs::write(path.with_extension("nodes"), &nodes).unwrap();
        let blob = std::fs::File::open(path.with_extension("blob")).unwrap();
        let nodes = std::fs::File::open(path.with_extension("nodes")).unwrap();
        let mut cost = ReadCost::default();
        let read = read_verified(
            &blob,
            &nodes,
            size,
            &root,
            1..65_536,
            &mut BTreeMap::new(),
            &mut cost,
        )
        .unwrap();
        assert_eq!(read[..], bytes[1..65_536]);
        assert_eq!(cost.pages, 16);
        let need = u64::from(super::super::reserve::run_need(size)) * 1024;
        assert!(cost.most_held as u64 <= need, "{} > {need}", cost.most_held);
        std::fs::remove_file(path.with_extension("blob")).unwrap();
        std::fs::remove_file(path.with_extension("nodes")).unwrap();
    }

    /// One body chunk of two write batches and three pages and a short page
    /// more builds the writer's tree, never holding more than 1 KiB of level 0.
    #[test]
    fn one_body_chunk_larger_than_two_batches_with_a_short_last_page() {
        let bytes = sample(2 * SLICE + 3 * PAGE_BYTES + 100);
        let mut table = pages::Table::keeping();
        table.update(&bytes);
        let (_, levels) = table.finish_levels();
        let (_, nodes, held) = nodes_of(&bytes, bytes.len());
        assert_eq!(&nodes[..nodes.len() - TRAILER_BYTES], levels.concat());
        assert!((1..=1024).contains(&held), "{held}");
    }
}
