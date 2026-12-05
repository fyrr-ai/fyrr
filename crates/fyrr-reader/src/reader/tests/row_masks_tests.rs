//! T-diff-1 of #750: the batch steps of `row_masks` against the row-by-row
//! loops of main, on generated fragments, deletions, sources, grants, batch
//! orders and vector segments. A faster step (bulk masks, a partition table)
//! must give the same rows, counts, errors and partition counts for every seed.
// The generator draws indexes and offsets from u64 below small bounds, and the
// microbench prints what it measured.
#![allow(clippy::cast_possible_truncation, clippy::print_stderr)]
use super::row_masks::{self, PartitionCount};
use super::*;

/// The loops of main (9a486d3b) the steps replace, verbatim but for the
/// stream, which is a list of batches here. Do not change them with the steps:
/// they are what "the same as main" means.
mod on_main {
    use super::*;

    /// `rebuild_admission`: the admission scan.
    pub(super) fn admission(
        batches: &[(Vec<u64>, StringArray)],
        by_source: bool,
        retired: &BTreeMap<String, ()>,
    ) -> (RowAddrTreeMap, u64) {
        let mut admitted = 0u64;
        let mut eligible = RowAddrTreeMap::new();
        for (batch_ids, sources) in batches {
            if !by_source {
                for id in batch_ids {
                    admitted += u64::from(eligible.insert(*id));
                }
                continue;
            }
            for (row, id) in batch_ids.iter().enumerate() {
                let source = sources.value(row);
                // A retired source is denied for good.
                if !retired.contains_key(source) {
                    admitted += u64::from(eligible.insert(*id));
                }
            }
        }
        (eligible, admitted)
    }

    /// `filter_rows`, and `contains_rows` but for its count of matches.
    pub(super) fn filter_rows(
        batches: &[Vec<u64>],
        admitted: &RowAddrMask,
    ) -> Result<RowAddrTreeMap> {
        let mut allowed = RowAddrTreeMap::new();
        for batch in batches {
            for id in batch {
                if !admitted.selected(*id) {
                    return Err(AuthorizationUnavailable);
                }
                allowed.insert(*id);
            }
        }
        Ok(allowed)
    }

    /// `fetch_index_mask` below its bound of 65,536 matches.
    pub(super) fn fetch_index_mask(batches: &[Vec<u64>], selected: &RowAddrMask) -> RowAddrMask {
        let mut allowed = RowAddrTreeMap::new();
        for batch in batches {
            for id in batch {
                if selected.selected(*id) {
                    allowed.insert(*id);
                }
            }
        }
        RowAddrMask::from_allowed(allowed)
    }

    /// `partition_admission`: one partition file of one segment.
    pub(super) fn partition(
        batches: &[Vec<u64>],
        fragment_bitmap: Option<&BTreeSet<u32>>,
        eligible: &RowAddrMask,
    ) -> (u32, u64, bool) {
        let (mut rows, mut indexed, mut foreign) = (0u32, 0u64, false);
        for batch_ids in batches {
            for id in batch_ids {
                // Index membership is only a routing
                // hint. Row admission remains native.
                if fragment_bitmap.is_some_and(|b| b.contains(&((id >> 32) as u32))) {
                    indexed += 1;
                    rows += u32::from(eligible.selected(*id));
                } else {
                    foreign |= eligible.selected(*id);
                }
            }
        }
        (rows, indexed, foreign)
    }
}

/// splitmix64: a seeded stream of numbers without a new dependency.
struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n.max(1)
    }
    fn between(&mut self, low: u64, high: u64) -> u64 {
        low + self.below(high - low + 1)
    }
    fn chance(&mut self, p: f64) -> bool {
        (self.next() >> 11) as f64 / (1u64 << 53) as f64 * 100.0 < p * 100.0
    }
    fn shuffle<T>(&mut self, items: &mut [T]) {
        for i in (1..items.len()).rev() {
            items.swap(i, self.below(i as u64 + 1) as usize);
        }
    }
}

/// How a scan hands its rows over: Lance's scans are ascending, a scalar
/// index or a partition file need not be.
#[derive(Clone, Copy, Debug)]
enum Order {
    Ascending,
    BatchesReversed,
    Shuffled,
}

/// Splits `rows` into batches of 1 to `largest` rows in `order`.
fn batches(rng: &mut Rng, mut rows: Vec<u64>, order: Order, largest: u64) -> Vec<Vec<u64>> {
    if matches!(order, Order::Shuffled) {
        rng.shuffle(&mut rows);
    }
    let mut out = Vec::new();
    let mut rest = rows.as_slice();
    while !rest.is_empty() {
        let size = (rng.between(1, largest) as usize).min(rest.len());
        out.push(rest[..size].to_vec());
        rest = &rest[size..];
    }
    if matches!(order, Order::BatchesReversed) {
        out.reverse();
    }
    out
}

const SOURCES: [&str; 5] = ["api", "drive", "wiki-žluťoučký", "jira", "notes"];

/// One generated namespace: fragments with deleted rows (one deleted whole),
/// a source per row, and the rows each grant's predicate selects.
struct Namespace {
    /// Every physical row, deleted or not.
    rows: Vec<u64>,
    live: BTreeSet<u64>,
    source: BTreeMap<u64, &'static str>,
    fragments: Vec<u32>,
    retired: BTreeMap<String, ()>,
}

fn namespace(rng: &mut Rng) -> Namespace {
    let (mut rows, mut live, mut source, mut fragments) =
        (Vec::new(), BTreeSet::new(), BTreeMap::new(), Vec::new());
    let mut fragment = rng.below(3) as u32;
    let count = rng.between(5, 20);
    let gone = rng.below(count) as u32;
    for n in 0..count as u32 {
        // At times a fragment past one roaring container (65,536 rows).
        let physical = if rng.chance(0.05) {
            rng.between(65_536, 70_000)
        } else {
            rng.between(1, 2_500)
        };
        for offset in 0..physical {
            let id = (u64::from(fragment) << 32) | offset;
            rows.push(id);
            source.insert(id, SOURCES[rng.below(SOURCES.len() as u64) as usize]);
            if n != gone && !rng.chance(0.1) {
                live.insert(id);
            }
        }
        fragments.push(fragment);
        fragment += 1 + rng.below(3) as u32;
    }
    let mut names = SOURCES.to_vec();
    rng.shuffle(&mut names);
    let retired = [0, 1, 3][rng.below(3) as usize];
    let retired = names[..retired]
        .iter()
        .map(|s| (s.to_string(), ()))
        .collect();
    Namespace {
        rows,
        live,
        source,
        fragments,
        retired,
    }
}

fn addrs(map: &RowAddrTreeMap) -> Vec<u64> {
    map.clone().into_addr_iter().collect()
}

fn serialized(mut map: RowAddrTreeMap) -> Vec<u8> {
    map.optimize();
    let mut bytes = Vec::new();
    map.serialize_into(&mut bytes).unwrap();
    bytes
}

/// The steps over a list of batches, as the scans call them.
fn admission(
    batches: &[(Vec<u64>, StringArray)],
    by_source: bool,
    retired: &BTreeMap<String, ()>,
) -> (RowAddrTreeMap, u64) {
    let (mut eligible, mut admitted) = (RowAddrTreeMap::new(), 0);
    for (ids, sources) in batches {
        admitted += row_masks::admit(&mut eligible, ids, by_source.then_some(sources), retired);
    }
    (eligible, admitted)
}
fn filter_rows(batches: &[Vec<u64>], admitted: &RowAddrMask) -> Result<RowAddrTreeMap> {
    let mut allowed = RowAddrTreeMap::new();
    for batch in batches {
        row_masks::admit_checked(&mut allowed, batch, admitted)?;
    }
    Ok(allowed)
}
fn fetch_index_mask(batches: &[Vec<u64>], selected: &RowAddrMask) -> RowAddrMask {
    let mut allowed = RowAddrTreeMap::new();
    for batch in batches {
        row_masks::admit_selected(&mut allowed, batch, selected);
    }
    RowAddrMask::from_allowed(allowed)
}
fn partition(
    batches: &[Vec<u64>],
    fragment_bitmap: Option<&BTreeSet<u32>>,
    eligible: &RowAddrMask,
) -> PartitionCount {
    let mut count = PartitionCount::default();
    for batch in batches {
        row_masks::count_partition(
            &mut count,
            batch,
            |fragment| fragment_bitmap.is_some_and(|b| b.contains(&fragment)),
            eligible,
        );
    }
    count
}

/// One grant on one namespace: its admission, a filter and a `contains`
/// condition (with a row outside the grant at times, and repeated rows), a
/// fetch locator, and the walk of 2 or 3 vector segments, one of them encoded
/// again (foreign rows) and one with an unknown fragment bitmap.
fn grant(seed: u64, rng: &mut Rng, ns: &Namespace, density: f64) {
    let order = [Order::Ascending, Order::BatchesReversed, Order::Shuffled][rng.below(3) as usize];
    let context = format!("seed {seed}, density {density}, order {order:?}");
    // The admission scan returns the live rows its predicate selects, and at
    // times one of them twice: `admitted` counts rows, not what the scan saw.
    let mut selected: Vec<u64> = ns
        .live
        .iter()
        .copied()
        .filter(|_| rng.chance(density))
        .collect();
    if !selected.is_empty() && rng.chance(0.5) {
        let row = selected[rng.below(selected.len() as u64) as usize];
        selected.insert(rng.below(selected.len() as u64 + 1) as usize, row);
    }
    let scan: Vec<(Vec<u64>, StringArray)> = batches(rng, selected, order, 8_192)
        .into_iter()
        .map(|ids| {
            let sources = StringArray::from(ids.iter().map(|id| ns.source[id]).collect::<Vec<_>>());
            (ids, sources)
        })
        .collect();
    let by_source = !ns.retired.is_empty();
    let (eligible, admitted) = admission(&scan, by_source, &ns.retired);
    let (expected, expected_admitted) = on_main::admission(&scan, by_source, &ns.retired);
    assert_eq!(
        addrs(&eligible),
        addrs(&expected),
        "admission rows, {context}"
    );
    assert_eq!(admitted, expected_admitted, "admitted, {context}");
    assert_eq!(
        serialized(eligible.clone()),
        serialized(expected),
        "{context}"
    );
    let mut optimized = eligible;
    optimized.optimize();
    let eligible = RowAddrMask::from_allowed(optimized);
    let rows = addrs(eligible.allow_list().unwrap());

    // A filter or `contains` scan: a part of the grant, a row at times twice
    // (one match per element of an array), and at times one row outside it
    // (deleted, of a retired source, or not selected).
    let mut found: Vec<u64> = rows.iter().copied().filter(|_| rng.chance(0.5)).collect();
    for _ in 0..rng.below(4) {
        if let Some(row) = rows.get(rng.below(rows.len() as u64) as usize) {
            found.push(*row);
        }
    }
    let outside = rng.chance(0.3);
    if outside {
        let row = ns.rows[rng.below(ns.rows.len() as u64) as usize];
        if !eligible.selected(row) {
            found.insert(rng.below(found.len() as u64 + 1) as usize, row);
        }
    }
    found.sort_unstable();
    let found = batches(rng, found, order, 4_096);
    match (
        filter_rows(&found, &eligible),
        on_main::filter_rows(&found, &eligible),
    ) {
        (Ok(got), Ok(want)) => assert_eq!(addrs(&got), addrs(&want), "filter, {context}"),
        (Err(got), Err(want)) => assert_eq!(got.to_string(), want.to_string(), "{context}"),
        (got, want) => panic!("filter {got:?} against main {want:?}, {context}"),
    }

    // A fetch locator matches any row, the grant's or not.
    let mut located: Vec<u64> = ns
        .rows
        .iter()
        .copied()
        .filter(|_| rng.chance(0.05))
        .collect();
    located.sort_unstable();
    let located = batches(rng, located, order, 4_096);
    assert_eq!(
        fetch_index_mask(&located, &eligible),
        on_main::fetch_index_mask(&located, &eligible),
        "fetch, {context}"
    );
    // The fetch metric counts the located rows of the grant, none other.
    let counted: u64 = located
        .iter()
        .map(|batch| row_masks::admit_selected(&mut RowAddrTreeMap::new(), batch, &eligible))
        .sum();
    let granted = located
        .iter()
        .flatten()
        .filter(|id| eligible.selected(**id));
    assert_eq!(counted, granted.count() as u64, "fetch rows, {context}");

    // Vector segments: each answers for some fragments (one does not know
    // which); its files hold their rows, deleted ones included, those of a
    // fragment it was encoded from before (foreign) and, at times, those of a
    // fragment the dataset no longer has, or one row twice. The fragments of
    // none are the unindexed tail. The partition table must give main's
    // counts, or refuse.
    let mut physical = BTreeMap::<u32, u64>::new();
    for row in &ns.rows {
        *physical.entry((row >> 32) as u32).or_default() += 1;
    }
    let gone = ns.fragments.last().unwrap() + 7;
    // A fragment is answered for by one segment at most, as in Lance.
    let segments = rng.between(2, 3);
    // The production budget, shared by the segments of the generation.
    let mut budget =
        PreparationReservation::partition_table_bytes(physical.values().copied(), segments);
    let owner: BTreeMap<u32, u64> = ns
        .fragments
        .iter()
        .map(|fragment| (*fragment, rng.below(segments + 1)))
        .collect();
    for segment in 0..segments {
        let mut covered: BTreeSet<u32> = ns
            .fragments
            .iter()
            .copied()
            .filter(|fragment| owner[fragment] == segment)
            .collect();
        let mut files: BTreeSet<u32> = covered.clone();
        if segment == 0 {
            files.extend(ns.fragments.iter().copied().filter(|_| rng.chance(0.2)));
        }
        let partitions = rng.between(50, 200) as usize;
        let mut files_rows = vec![Vec::new(); partitions];
        for row in &ns.rows {
            if files.contains(&((row >> 32) as u32)) {
                files_rows[rng.below(partitions as u64) as usize].push(*row);
            }
        }
        if rng.chance(0.3) {
            covered.insert(gone);
            for offset in 0..rng.between(1, 300) {
                files_rows[rng.below(partitions as u64) as usize]
                    .push(u64::from(gone) << 32 | offset);
            }
        }
        // One row of a fragment the segment answers for, listed a second time.
        let listed: Vec<u64> = files_rows
            .iter()
            .flatten()
            .copied()
            .filter(|row| {
                let fragment = (row >> 32) as u32;
                fragment != gone && segment != 2 && covered.contains(&fragment)
            })
            .collect();
        let twice = rng.chance(0.1) && !listed.is_empty();
        if twice {
            let row = listed[rng.below(listed.len() as u64) as usize];
            files_rows[rng.below(partitions as u64) as usize].push(row);
        }
        let bitmap = (segment != 2).then_some(&covered);
        let (mut table, mut complete) = (row_masks::SegmentTable::new(partitions), true);
        let (mut admitted_main, mut indexed_main, mut foreign_main) = (Vec::new(), 0, false);
        for (n, rows) in files_rows.into_iter().enumerate() {
            let rows = batches(rng, rows, order, 1_024);
            let got = partition(&rows, bitmap, &eligible);
            let (admitted, indexed, foreign) = on_main::partition(&rows, bitmap, &eligible);
            assert_eq!(
                got,
                PartitionCount {
                    admitted,
                    indexed,
                    foreign
                },
                "segment {segment} partition {n}, {context}"
            );
            admitted_main.push(admitted);
            indexed_main += indexed;
            foreign_main |= foreign;
            for batch in &rows {
                complete &= table.add(
                    n,
                    batch,
                    |fragment| bitmap.is_some_and(|b| b.contains(&fragment)),
                    |fragment| physical.get(&fragment).copied(),
                    &mut budget,
                );
            }
        }
        // A row twice in one segment's files is counted twice by the walk by
        // row; the table refuses, and the grant walks by row.
        if twice {
            assert!(!complete, "a row twice was taken, {context}");
            continue;
        }
        assert!(complete, "segment {segment} refused, {context}");
        assert!(
            table.finish(&mut budget),
            "segment {segment} past its budget, {context}"
        );
        assert_eq!(table.indexed_rows(), indexed_main, "indexed, {context}");
        assert_eq!(
            table.count(&eligible),
            Some((admitted_main, foreign_main)),
            "segment {segment} table, {context}"
        );
    }
}

/// Between two models: an old segment holds two fragments and answers for one,
/// a new one answers for the other. The rows the old one no longer answers for
/// take no slots, so the table of both fits the budget of the dataset's rows.
#[test]
fn a_fragment_in_two_segments_fits_the_budget() {
    let (a, b): (Vec<u64>, Vec<u64>) =
        ((0..100).collect(), (0..100).map(|r| 1 << 32 | r).collect());
    let physical = |fragment: u32| (fragment < 2).then_some(100);
    let mut budget = PreparationReservation::partition_table_bytes([100, 100], 2);
    let (mut old, mut new) = (
        row_masks::SegmentTable::new(2),
        row_masks::SegmentTable::new(1),
    );
    assert!(old.add(0, &a, |f| f == 0, physical, &mut budget));
    assert!(old.add(1, &b, |f| f == 0, physical, &mut budget));
    assert!(old.finish(&mut budget));
    assert!(
        new.add(0, &b, |f| f == 1, physical, &mut budget),
        "budget left {budget}"
    );
    assert!(new.finish(&mut budget), "budget left {budget}");
    // A grant of every row of the second fragment: the new segment counts it,
    // the old one holds it as foreign.
    let eligible = RowAddrMask::from_allowed(b.iter().copied().collect());
    assert_eq!(old.count(&eligible), Some((vec![0, 0], true)));
    assert_eq!(new.count(&eligible), Some((vec![100], false)));
}

/// Foreign fragments with holes: an old segment holds every second row of
/// 20 fragments of 2,000 rows and answers for the last one, and a new segment
/// answers for each other fragment. Their roaring sets take 2 bytes a row, and
/// the production budget holds them.
#[test]
fn foreign_fragments_with_holes_fit_the_budget() {
    let (fragments, rows) = (20u32, 2_000u64);
    let physical = |f: u32| (f < fragments).then_some(rows);
    let mut budget = PreparationReservation::partition_table_bytes(
        (0..fragments).map(|_| rows),
        u64::from(fragments),
    );
    let held: Vec<u64> = (0..fragments)
        .flat_map(|f| (0..rows).step_by(2).map(move |o| u64::from(f) << 32 | o))
        .collect();
    let mut old = row_masks::SegmentTable::new(1);
    assert!(old.add(0, &held, |f| f == fragments - 1, physical, &mut budget));
    let before = budget;
    assert!(
        old.finish(&mut budget),
        "foreign rows past the budget: left {budget}"
    );
    assert!(
        budget < before,
        "the foreign rows are taken from the budget"
    );
    for f in 0..fragments - 1 {
        let all: Vec<u64> = (0..rows).map(|o| u64::from(f) << 32 | o).collect();
        let mut new = row_masks::SegmentTable::new(1);
        assert!(
            new.add(0, &all, |g| g == f, physical, &mut budget),
            "segment {f}: left {budget}"
        );
        assert!(new.finish(&mut budget), "segment {f}: left {budget}");
    }
    // Every second row of fragment 0 is foreign to the old segment.
    let eligible = RowAddrMask::from_allowed(RowAddrTreeMap::from_iter([1u64, 2]));
    assert_eq!(old.count(&eligible), Some((vec![0], true)));
    let odd = RowAddrMask::from_allowed(RowAddrTreeMap::from_iter([1u64, 3]));
    assert_eq!(old.count(&odd), Some((vec![0], false)));
}

/// A segment's foreign rows are taken from the budget when it ends: past it,
/// the table refuses and the budget is left as it was.
#[test]
fn foreign_rows_past_the_budget_refuse_the_table() {
    let physical = |f: u32| (f < 2).then_some(2_000);
    let held: Vec<u64> = (0..2_000).step_by(2).map(|o| 1 << 32 | o).collect();
    let mut table = row_masks::SegmentTable::new(1);
    let mut budget = 1_000;
    assert!(table.add(0, &held, |f| f == 0, physical, &mut budget));
    assert_eq!(budget, 1_000, "foreign rows take no slots");
    assert!(!table.finish(&mut budget));
    assert_eq!(budget, 1_000);
}

/// A table past its budget refuses, before it allocates: the grant walks by row.
#[test]
fn a_partition_table_past_its_budget_refuses() {
    let rows: Vec<u64> = (0..100).collect();
    let physical = |_| Some(100);
    let mut table = row_masks::SegmentTable::new(1);
    let mut budget = 527;
    assert!(!table.add(0, &rows, |_| true, physical, &mut budget));
    assert_eq!(budget, 527);
    let mut table = row_masks::SegmentTable::new(1);
    let mut budget = 528;
    assert!(table.add(0, &rows, |_| true, physical, &mut budget));
    assert_eq!(budget, 0);
    // A row past its fragment's physical rows.
    let mut budget = 528;
    let mut table = row_masks::SegmentTable::new(1);
    assert!(!table.add(0, &[100], |_| true, physical, &mut budget));
}

#[test]
fn row_mask_steps_match_main() {
    for seed in 0..32 {
        let mut rng = Rng(seed);
        let ns = namespace(&mut rng);
        for density in [0.0, 0.01, 0.1, 0.5, 1.0] {
            grant(seed, &mut rng, &ns, density);
        }
    }
}

/// The failure of a step is the failure of main's loop, not a panic: an
/// empty batch, a batch that leaves the grant at its first or last row.
#[test]
fn row_mask_steps_fail_closed_as_main() {
    let eligible = RowAddrMask::from_allowed(RowAddrTreeMap::from_iter([1u64, 2, 3, 1 << 32]));
    for found in [
        vec![vec![]],
        vec![vec![9, 1, 2]],
        vec![vec![1, 2], vec![3, (1 << 32) + 1]],
        vec![vec![1 << 32, 1, 1, 3]],
    ] {
        let got = filter_rows(&found, &eligible).map(|rows| addrs(&rows));
        let want = on_main::filter_rows(&found, &eligible).map(|rows| addrs(&rows));
        assert_eq!(format!("{got:?}"), format!("{want:?}"), "{found:?}");
    }
}

/// A local measurement for #750, not a check: the share of the row-by-row
/// insert and probe in a mask of 3,000,000 rows, as `bench-scale` lays them
/// out (60 fragments of 50,000; a grant of every row, every 10th, every 100th),
/// against a build from sorted runs, and the lookup of the source of each row
/// when a source is retired (a namespace written through the API has none, so
/// `bench-scale` cannot measure it). Run by hand: `cargo test -p fyrr-reader
/// --lib row_mask_steps_microbench -- --ignored --nocapture`.
#[test]
#[ignore = "a measurement, run by hand"]
fn row_mask_steps_microbench() {
    use std::time::Instant;
    const FRAGMENTS: u64 = 60;
    const ROWS: u64 = 50_000;
    let none = BTreeMap::<String, ()>::new();
    for every in [1u64, 10, 100] {
        let ids: Vec<u64> = (0..FRAGMENTS)
            .flat_map(|f| {
                (0..ROWS)
                    .filter(move |r| r % every == 0)
                    .map(move |r| (f << 32) | r)
            })
            .collect();
        let scan: Vec<&[u64]> = ids.chunks(8_192).collect();
        let best = |f: &mut dyn FnMut() -> RowAddrTreeMap| {
            (0..5)
                .map(|_| {
                    let started = Instant::now();
                    std::hint::black_box(f());
                    started.elapsed()
                })
                .min()
                .unwrap()
        };
        let by_row = best(&mut || {
            let mut eligible = RowAddrTreeMap::new();
            for batch in &scan {
                row_masks::admit(&mut eligible, batch, None, &none);
            }
            eligible
        });
        // With a retired source the scan reads `source_id`: one lookup a row.
        let retired = BTreeMap::from([("retired".to_string(), ())]);
        let sources: Vec<StringArray> = scan
            .iter()
            .map(|batch| StringArray::from(vec!["api"; batch.len()]))
            .collect();
        let by_source = best(&mut || {
            let mut eligible = RowAddrTreeMap::new();
            for (batch, sources) in scan.iter().zip(&sources) {
                row_masks::admit(&mut eligible, batch, Some(sources), &retired);
            }
            eligible
        });
        let by_runs = best(&mut || RowAddrTreeMap::from_sorted_runs(scan.iter().copied()));
        let mut mask = RowAddrTreeMap::from_sorted_runs(scan.iter().copied());
        mask.optimize();
        let mask = RowAddrMask::from_allowed(mask);
        let checked = best(&mut || {
            let mut allowed = RowAddrTreeMap::new();
            for batch in &scan {
                row_masks::admit_checked(&mut allowed, batch, &mask).unwrap();
            }
            allowed
        });
        // Every physical row, as the walk reads the partition files.
        let all: Vec<u64> = (0..FRAGMENTS)
            .flat_map(|f| (0..ROWS).map(move |r| (f << 32) | r))
            .collect();
        let started = Instant::now();
        let mut count = PartitionCount::default();
        for batch in all.chunks(550) {
            row_masks::count_partition(&mut count, batch, |_| true, &mask);
        }
        let walk = started.elapsed();
        assert_eq!(u64::from(count.admitted), ids.len() as u64);
        eprintln!(
            "every {every}: {} rows; admit by row {by_row:?}, with a retired source \
             {by_source:?}, from sorted runs {by_runs:?}; filter by row {checked:?}; \
             walk count of {} rows {walk:?}",
            ids.len(),
            all.len()
        );
    }
}
