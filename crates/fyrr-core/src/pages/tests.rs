use super::*;
use fyrr_test_support::testgen::Rng;

/// The tree of the module docs, built level by level in memory.
fn reference(bytes: &[u8], page_bytes: usize, chunk_entries: usize) -> String {
    let short =
        |bytes: &[u8]| -> Entry { Sha256::digest(bytes)[..ENTRY_BYTES].try_into().unwrap() };
    let mut level: Vec<Entry> = bytes.chunks(page_bytes).map(short).collect();
    while level.len() > chunk_entries {
        level = level
            .chunks(chunk_entries)
            .map(|chunk| short(&chunk.concat()))
            .collect();
    }
    format!("sha256:{}", hex::encode(Sha256::digest(level.concat())))
}

fn sample(len: usize) -> Vec<u8> {
    (0..len).map(|i| (i % 251) as u8).collect()
}

/// Fed in pieces cut at random places, of 0 bytes too.
fn streamed(bytes: &[u8], mut table: Table, rng: &mut Rng) -> String {
    let mut rest = bytes;
    while !rest.is_empty() {
        let take = (rng.below(rest.len() as u64 + 1) as usize).min(rest.len());
        table.update(&rest[..take]);
        rest = &rest[take..];
    }
    table.update(&[]);
    table.finish()
}

#[test]
fn the_digest_is_the_documented_tree() {
    // Computed apart from this crate, with Python's hashlib, from the module docs.
    let known = [
        (
            0,
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
        ),
        (
            1,
            "c8f6ef6889bd1c8c95d70269dd8861262161b352ec7a69bafa777e3145b17b57",
        ),
        (
            4095,
            "a5d3985cddb3c8693cee98b9d556946015219ae413d82453e15e31c5cca7e867",
        ),
        (
            4096,
            "d18cb118d01e39c76b00049d69537f7ac6f7702d626058a4c263fa7d84239c5e",
        ),
        (
            4097,
            "76aafcd873835e586eda28389d160dea3df11373ab19b456c531c598ce952df5",
        ),
        (
            1 << 20,
            "d47dc20859306f104983dcba4eea56e2e1dff16d92fcf03ea5a3cc633b6944f3",
        ),
        (
            (1 << 20) + 1,
            "26237512c359f171d2853177581dd2d8438abbc3a181ba0f152ec73487fd28de",
        ),
        (
            3 * (1 << 20) + 17,
            "fb08c266fa82f91c2c1eec8779693a87cc06d2fc124cbc0d8442b57412e2a189",
        ),
    ];
    for (len, root) in known {
        let bytes = sample(len);
        assert_eq!(digest(&bytes), format!("sha256:{root}"), "{len} bytes");
        assert_eq!(reference(&bytes, PAGE_BYTES, CHUNK_ENTRIES), digest(&bytes));
    }
    // An empty file is the SHA-256 of no input.
    assert_eq!(
        digest(&[]),
        format!("sha256:{}", hex::encode(Sha256::digest(b"")))
    );
    // Pages and chunks of 4 build five levels from 1,000 bytes.
    assert_eq!(
        streamed(&sample(1000), Table::shaped(4, 4), &mut Rng::new(1)),
        "sha256:f7feee1bfb661635b88c1e80aedb529c357d05bf3a8c2e4af0071ec3cf12f98b"
    );
}

#[test]
fn any_split_of_the_bytes_has_the_same_root() {
    let mut rng = Rng::new(0x105);
    // Small shapes reach many levels, and the exact edges of each.
    for (page, chunk) in [(1, 2), (2, 2), (3, 4), (4, 4), (5, 3)] {
        for len in 0..300 {
            let bytes: Vec<u8> = (0..len).map(|_| rng.below(256) as u8).collect();
            let expected = reference(&bytes, page, chunk);
            for _ in 0..4 {
                assert_eq!(
                    streamed(&bytes, Table::shaped(page, chunk), &mut rng),
                    expected,
                    "{len} bytes, pages of {page}, chunks of {chunk}"
                );
            }
        }
    }
    // The real shape at the page edges, cut where a multipart upload would be.
    for len in [
        4095,
        4096,
        4097,
        (1 << 20) - 1,
        1 << 20,
        (1 << 20) + 1,
        (1 << 20) + 3 * PAGE_BYTES + 17,
    ] {
        let bytes = sample(len);
        let expected = reference(&bytes, PAGE_BYTES, CHUNK_ENTRIES);
        for cut in [0, 1, 4095, 4096, 4097, len / 2, len] {
            let cut = cut.min(len);
            let mut table = Table::new();
            table.update(&bytes[..cut]);
            table.update(&bytes[cut..]);
            assert_eq!(table.len(), len as u64);
            assert_eq!(table.finish(), expected, "{len} bytes cut at {cut}");
        }
    }
}

#[test]
fn a_level_of_exactly_one_chunk_is_the_top() {
    // 256 pages: level 0 is the top. 257: level 1, of two entries.
    for pages in [255, 256, 257, 512, 513] {
        let bytes = sample(pages * PAGE_BYTES);
        assert_eq!(
            digest(&bytes),
            reference(&bytes, PAGE_BYTES, CHUNK_ENTRIES),
            "{pages} pages"
        );
    }
    // Chunks of 2: 2 entries stay the top, 4 entries make a third level.
    for len in [2, 3, 4, 5, 8, 9] {
        let bytes = sample(len);
        assert_eq!(
            streamed(&bytes, Table::shaped(1, 2), &mut Rng::new(len as u64)),
            reference(&bytes, 1, 2),
            "{len} bytes"
        );
    }
}

/// Every level of the module docs, built in memory, level 0 first.
fn reference_levels(bytes: &[u8]) -> Vec<Vec<u8>> {
    let short =
        |bytes: &[u8]| -> Entry { Sha256::digest(bytes)[..ENTRY_BYTES].try_into().unwrap() };
    let mut level: Vec<Entry> = bytes.chunks(PAGE_BYTES).map(short).collect();
    let mut levels = vec![level.concat()];
    while level.len() > CHUNK_ENTRIES {
        level = level
            .chunks(CHUNK_ENTRIES)
            .map(|chunk| short(&chunk.concat()))
            .collect();
        levels.push(level.concat());
    }
    levels
}

#[test]
fn a_sidecar_holds_every_level_and_its_trailer() {
    let mut rng = Rng::new(7);
    // Two levels, one more page, and three levels (64 MiB + 1 page of entries).
    for len in [(1 << 20) + 1, 3 << 20, (256 << 20) + 4097] {
        let bytes = sample(len);
        let mut table = Table::keeping();
        // Level 0 drained as it is built, as a streamed sidecar takes it; the
        // levels above it allocated once, of their length.
        let mut sized = levels(len as u64);
        sized[0] = (1 << 20) / PAGE_BYTES as u64;
        let (mut streamed, mut taken) = (Table::keeping_sized(&sized), Vec::new());
        let initial_cap = streamed.kept_capacity();
        let mut rest = &bytes[..];
        while !rest.is_empty() {
            let take = (rng.below(1 << 20) as usize + 1).min(rest.len());
            table.update(&rest[..take]);
            streamed.update(&rest[..take]);
            taken.extend_from_slice(streamed.level0());
            streamed.clear_level0();
            assert_eq!(
                streamed.kept_capacity(),
                initial_cap,
                "{len}: level0 or upper level reallocated"
            );
            rest = &rest[take..];
        }
        let (digest, sidecar) = table.finish_sidecar();
        assert_eq!(digest, reference(&bytes, PAGE_BYTES, CHUNK_ENTRIES));
        let sidecar = sidecar.unwrap().concat();
        let (root, rest) = streamed.finish_sidecar();
        let rest = rest.unwrap();
        for level in &rest[1..rest.len() - 1] {
            assert_eq!(level.capacity(), level.len(), "{len}: a level grew");
        }
        taken.extend(rest.concat());
        assert_eq!((root, &taken), (digest.clone(), &sidecar), "{len}");
        let expected = reference_levels(&bytes);
        assert_eq!(expected.len(), levels(len as u64).len());
        let (tree, end) = sidecar.split_at(sidecar.len() - TRAILER_BYTES);
        assert_eq!(tree, expected.concat(), "{len}");
        assert_eq!(&end[..8], b"FYRRPGS1");
        assert_eq!(end[8..16], (len as u64).to_le_bytes());
        assert_eq!(hex::encode(&end[16..48]), digest["sha256:".len()..]);
        assert_eq!(end[48..], [0; 16]);
        assert_eq!(sidecar.len() as u64, sidecar_len(len as u64));
        assert!(sidecar_holds(&sidecar, len as u64, &digest));
        // A changed byte anywhere, a wrong length or root, does not hold.
        for at in [
            0,
            expected[0].len(),
            tree.len() - 1,
            tree.len(),
            sidecar.len() - 40,
            sidecar.len() - 1,
        ] {
            let mut changed = sidecar.clone();
            changed[at] ^= 1;
            assert!(
                !sidecar_holds(&changed, len as u64, &digest),
                "{len} at {at}"
            );
        }
        assert!(!sidecar_holds(&sidecar[1..], len as u64, &digest));
        assert!(!sidecar_holds(&sidecar, len as u64 + 1, &digest));
        assert!(!sidecar_holds(
            &sidecar,
            len as u64,
            &super::digest(b"other")
        ));
    }
}

#[test]
fn a_file_up_to_the_threshold_has_no_sidecar() {
    for len in [0, 1, 1 << 20] {
        let mut table = Table::keeping();
        table.update(&sample(len));
        assert!(table.finish_sidecar().1.is_none(), "{len}");
    }
    let mut table = Table::new();
    table.update(&sample(2 << 20));
    assert!(table.finish_sidecar().1.is_none());
}

#[test]
fn a_sidecar_key_is_its_path_and_root_and_nothing_else() {
    let digest = super::digest(b"x");
    let hex = &digest["sha256:".len()..];
    let key = sidecar_key("data/a.lance", &digest).unwrap();
    assert_eq!(key, format!("pages/data/a.lance.{hex}"));
    assert_eq!(sidecar_of(&key), Some(("data/a.lance", digest.clone())));
    for other in [
        "pages/".to_owned(),
        "pages/x".to_owned(),
        format!("pages/.{hex}"),
        format!("pages/data/a.lance.{}", hex.to_uppercase()),
        format!("pages/data/a.lance.{}g", &hex[1..]),
        format!("pages/data/a.lance.{}é", &hex[2..]),
        format!("pages/data/a.lance.{}", &hex[1..]),
        format!("pages/data/a.lance.{hex}0"),
        format!("data/a.lance.{hex}"),
        format!("other/pages/a.{hex}"),
    ] {
        assert_eq!(sidecar_of(&other), None, "{other}");
    }
    assert_eq!(sidecar_key("data/a", "md5:00"), None);
}

/// Whether every page of `bytes` and every chunk of `nodes` check up to
/// `digest`, as a reader checks them, in a tree of `page_bytes` pages and
/// `chunk_entries` chunks.
fn authenticated(
    bytes: &[u8],
    nodes: &[u8],
    digest: &str,
    page_bytes: usize,
    chunk_entries: usize,
) -> bool {
    let levels: Vec<_> = levels_in(bytes.len() as u64, page_bytes, chunk_entries).collect();
    // A file of no page has no level: its top is empty.
    if levels.is_empty() {
        return authentic(&[], Parent::Root(digest));
    }
    let entry = |at: u64| -> &Entry { nodes[at as usize..][..ENTRY_BYTES].try_into().unwrap() };
    let pages = bytes
        .chunks(page_bytes)
        .enumerate()
        .all(|(page, bytes)| authentic(bytes, Parent::Entry(entry(page as u64 * 16))));
    let chunks = levels.iter().enumerate().all(|(level, &entries)| {
        (0..entries).step_by(chunk_entries).all(|index| {
            let chunk = chunk_in(levels.iter().copied(), chunk_entries, level, index).unwrap();
            let parent = chunk
                .parent
                .map_or(Parent::Root(digest), |at| Parent::Entry(entry(at)));
            authentic(
                &nodes[chunk.bytes.start as usize..chunk.bytes.end as usize],
                parent,
            )
        })
    });
    pages && chunks
}

/// A page checks up to the digest through every chunk above it, and a changed
/// page, leaf chunk, parent chunk or top does not; the short last chunk of
/// every level checks too (#105).
#[test]
fn a_page_authenticates_up_to_the_digest_and_a_changed_chunk_does_not() {
    // Pages of 2 bytes, chunks of 4 entries: 35 pages, 9 and 3 entries above,
    // each level with a short last chunk.
    let (page_bytes, chunk_entries) = (2, 4);
    let bytes = sample(70);
    let mut table = Table {
        kept: Some(Vec::new()),
        ..Table::shaped(page_bytes, chunk_entries)
    };
    table.update(&bytes);
    let (digest, kept) = table.finish_levels();
    assert_eq!(digest, reference(&bytes, page_bytes, chunk_entries));
    let shape: Vec<_> = levels_in(70, page_bytes, chunk_entries).collect();
    assert_eq!(shape, [35, 9, 3]);
    let lens: Vec<u64> = kept.iter().map(|level| level.len() as u64 / 16).collect();
    assert_eq!(lens, shape);
    let nodes = kept.concat();
    let at: Vec<_> = offsets(shape.iter().copied()).collect();
    assert_eq!(at, [0, 35 * 16, 44 * 16]);
    assert_eq!(
        chunk_in(shape.iter().copied(), chunk_entries, 0, 34),
        Some(Chunk {
            bytes: 32 * 16..35 * 16,
            parent: Some(at[1] + 8 * 16),
        })
    );
    assert_eq!(
        chunk_in(shape.iter().copied(), chunk_entries, 2, 1),
        Some(Chunk {
            bytes: at[2]..at[2] + 3 * 16,
            parent: None,
        })
    );
    assert_eq!(chunk_in(shape.iter().copied(), chunk_entries, 0, 35), None);
    assert_eq!(chunk_in(shape.iter().copied(), chunk_entries, 3, 0), None);
    assert!(authenticated(
        &bytes,
        &nodes,
        &digest,
        page_bytes,
        chunk_entries
    ));
    for (what, offset) in [
        ("a leaf chunk", at[0] + 5),
        ("its last, short chunk", at[1] - 1),
        ("a parent chunk", at[1] + 3),
        ("the top", at[2] + 1),
    ] {
        let mut changed = nodes.clone();
        changed[offset as usize] ^= 1;
        assert!(
            !authenticated(&bytes, &changed, &digest, page_bytes, chunk_entries),
            "{what} changed still checks"
        );
    }
    let mut page = bytes.clone();
    page[69] ^= 1;
    assert!(!authenticated(
        &page,
        &nodes,
        &digest,
        page_bytes,
        chunk_entries
    ));
}

/// The top is checked by its whole SHA-256: one that matches the digest in
/// its first 16 bytes only does not check, as an entry would.
#[test]
fn the_top_is_checked_by_its_whole_sha256() {
    let top = sample(48);
    let full = Sha256::digest(&top);
    assert!(authentic(
        &top,
        Parent::Root(&format!("sha256:{}", hex::encode(full)))
    ));
    let entry: Entry = full[..ENTRY_BYTES].try_into().unwrap();
    assert!(authentic(&top, Parent::Entry(&entry)));
    let mut last = entry;
    last[ENTRY_BYTES - 1] ^= 1;
    assert!(
        !authentic(&top, Parent::Entry(&last)),
        "an entry is compared to its last byte"
    );
    let mut half = full;
    half[31] ^= 1;
    assert!(!authentic(
        &top,
        Parent::Root(&format!("sha256:{}", hex::encode(half)))
    ));
    assert!(!authentic(&top, Parent::Root("sha256:00")));
}

/// Against the entry of a valid chunk, only that chunk checks: not one cut
/// short, one longer, another chunk of its level, nor its entries reordered.
#[test]
fn only_the_chunk_its_entry_names_checks() {
    let (page_bytes, chunk_entries) = (2, 4);
    let bytes = sample(70);
    let mut table = Table {
        kept: Some(Vec::new()),
        ..Table::shaped(page_bytes, chunk_entries)
    };
    table.update(&bytes);
    let nodes = table.finish_levels().1.concat();
    let shape: Vec<_> = levels_in(70, page_bytes, chunk_entries).collect();
    let span = |chunk: &Chunk| chunk.bytes.start as usize..chunk.bytes.end as usize;
    for level in 0..shape.len() - 1 {
        let chunk = chunk_in(shape.iter().copied(), chunk_entries, level, 0).unwrap();
        let next = chunk_in(
            shape.iter().copied(),
            chunk_entries,
            level,
            chunk_entries as u64,
        )
        .unwrap();
        let at = chunk.parent.unwrap() as usize;
        let entry: &Entry = nodes[at..][..ENTRY_BYTES].try_into().unwrap();
        let valid = &nodes[span(&chunk)];
        assert!(authentic(valid, Parent::Entry(entry)), "level {level}");
        let mut reordered = valid.to_vec();
        reordered[..2 * ENTRY_BYTES].rotate_left(ENTRY_BYTES);
        let longer = &nodes[chunk.bytes.start as usize..chunk.bytes.end as usize + ENTRY_BYTES];
        for (what, other) in [
            ("cut short", &valid[..valid.len() - ENTRY_BYTES]),
            ("longer", longer),
            ("another chunk", &nodes[span(&next)]),
            ("reordered", &reordered[..]),
        ] {
            assert!(
                !authentic(other, Parent::Entry(entry)),
                "level {level}: {what}"
            );
        }
    }
}

/// The nodes of a file are its levels laid out as a sidecar lays them out,
/// for files of no page, one short page, exactly the threshold, one byte
/// more and more than one chunk of pages (two levels): every level where
/// [`level_offsets`] says, and every page and chunk checks up to the digest.
#[test]
fn the_nodes_of_a_file_are_laid_out_as_its_sidecar() {
    let threshold = SIDECAR_MIN_BYTES as usize;
    for len in [0, 5000, threshold, threshold + 1, (2 << 20) + 100] {
        let bytes = sample(len);
        let mut table = Table::keeping();
        table.update(&bytes);
        let (digest, kept) = table.finish_levels();
        let entries = levels(len as u64);
        let lens: Vec<u64> = kept.iter().map(|level| level.len() as u64 / 16).collect();
        assert_eq!(lens, entries, "{len}");
        let mut below = 0;
        for (level, start) in level_offsets(len as u64).into_iter().enumerate() {
            assert_eq!(start, below, "{len} level {level}");
            below += kept[level].len() as u64;
            let last = entries[level] - 1;
            let chunk = chunk_of(len as u64, level, last).unwrap();
            assert_eq!(chunk.bytes.end, below, "{len} level {level}");
            assert_eq!(chunk.parent.is_none(), level + 1 == entries.len());
        }
        let mut nodes = kept.concat();
        nodes.extend(trailer(len as u64, &digest).unwrap());
        assert_eq!(nodes.len() as u64, sidecar_len(len as u64), "{len}");
        assert!(authenticated(
            &bytes,
            &nodes,
            &digest,
            PAGE_BYTES,
            CHUNK_ENTRIES
        ));
        if len > threshold {
            let mut writer = Table::keeping();
            writer.update(&bytes);
            assert_eq!(writer.finish_sidecar().1.unwrap().concat(), nodes, "{len}");
        }
    }
    assert_eq!(chunk_of(0, 0, 0), None);
    for (len, height) in [(1 << 60, 6), ((1 << 60) + 1, 7), (u64::MAX, 7)] {
        let offsets = level_offsets(len);
        assert_eq!(offsets.len(), height, "{len}");
        let mut start = 0;
        for (level, offset) in offsets.into_iter().enumerate() {
            let entries = len.div_ceil((PAGE_BYTES as u64) << (8 * level));
            let last = entries - 1;
            let chunk = last / CHUNK_ENTRIES as u64;
            let end = start + entries * ENTRY_BYTES as u64;
            assert_eq!(offset, start, "{len} level {level}");
            assert_eq!(
                chunk_of(len, level, last),
                Some(Chunk {
                    bytes: start + chunk * PAGE_BYTES as u64..end,
                    parent: (level + 1 < height).then_some(end + chunk * ENTRY_BYTES as u64),
                }),
                "{len} level {level}"
            );
            assert_eq!(chunk_of(len, level, entries), None);
            start = end;
        }
        assert_eq!(chunk_of(len, height, 0), None);
        assert_eq!(sidecar_len(len), start + TRAILER_BYTES as u64);
    }
    // The empty top of a file of no page checks against its digest only.
    let other = digest(b"x");
    assert!(!authenticated(&[], &[], &other, PAGE_BYTES, CHUNK_ENTRIES));
}

#[test]
fn a_length_no_allocator_grants_is_not_reserved() {
    let mut table = Table::keeping();
    let past_isize = (isize::MAX as u64 / ENTRY_BYTES as u64) + 1;
    table.reserve_kept(&[u64::MAX, past_isize, 1]);
    assert!(table.is_keeping());
}
