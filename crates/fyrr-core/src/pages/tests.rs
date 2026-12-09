use super::*;
use crate::testgen::Rng;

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
    for len in [4095, 4096, 4097, (1 << 20) - 1, 1 << 20, (1 << 20) + 1] {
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
        // Level 0 taken as it is built, as a streamed sidecar takes it; the
        // levels above it allocated once, of their length.
        let mut sized = levels(len as u64);
        sized[0] = 0;
        let (mut streamed, mut taken) = (Table::keeping_sized(&sized), Vec::new());
        let mut rest = &bytes[..];
        while !rest.is_empty() {
            let take = (rng.below(1 << 20) as usize + 1).min(rest.len());
            table.update(&rest[..take]);
            streamed.update(&rest[..take]);
            taken.extend(streamed.take_level0());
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
        for at in [0, tree.len() - 1, sidecar.len() - 40, sidecar.len() - 1] {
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
        format!("pages/data/a.lance.{}", &hex[1..]),
        format!("pages/data/a.lance.{hex}0"),
        format!("data/a.lance.{hex}"),
        format!("other/pages/a.{hex}"),
    ] {
        assert_eq!(sidecar_of(&other), None, "{other}");
    }
    assert_eq!(sidecar_key("data/a", "md5:00"), None);
}
