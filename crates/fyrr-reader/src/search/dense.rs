use super::*;

/// A single source with unique roots and no ranking inputs beyond the search lanes.
#[derive(Clone, Copy)]
pub(crate) struct DensePage<'a> {
    pub key_source: Option<&'a str>,
    pub rescore: Rescore,
    /// For a warm single-query standalone vector page with uniform hit output,
    /// defer `root_id` reads until hydration when no distance tie crosses `cutoff`.
    pub defer_standalone: Option<usize>,
}

#[derive(Clone)]
pub(crate) enum DenseLane {
    Keys(Vec<Candidate>),
    Deferred(String, Vec<(u64, f32)>),
}

impl DenseLane {
    pub(super) fn len(&self) -> usize {
        match self {
            Self::Keys(rows) => rows.len(),
            Self::Deferred(_, rows) => rows.len(),
        }
    }

    pub(crate) fn keys(self) -> Result<Vec<Candidate>> {
        match self {
            Self::Keys(rows) => Ok(rows),
            Self::Deferred(..) => Err(SearchResultInvalid),
        }
    }
}

const PAGE_LEN: usize = 10;

impl<'a> DensePage<'a> {
    pub(super) fn new(
        source: &'a str,
        state: GenerationState,
        limit: usize,
        text_ranked: bool,
        batch: bool,
        uniform_output: bool,
    ) -> Self {
        let warm = state == GenerationState::WarmReady;
        // Standalone top-ten routing and refinement stay stable across warmup.
        // Hybrid key deferral and bounded refinement stay warm-only so cold
        // mirrors cannot incur extra identity or sparse vector reads.
        let rescore = if !text_ranked && !batch && limit <= PAGE_LEN {
            Rescore::TopTen
        } else if text_ranked && warm {
            Rescore::Hybrid
        } else {
            Rescore::Window
        };
        Self {
            key_source: warm.then_some(source),
            rescore,
            defer_standalone: (!text_ranked && !batch && warm && uniform_output).then_some(limit),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Rescore {
    Fixed,
    Window,
    Hybrid,
    TopTen,
}

/// Partition probe targets and the number of candidates to rescore.
///
/// The filter's rows are assumed to spread over partitions like the subject's
/// admitted rows, so the probe walk of [`take_probes`] needs `admitted ÷
/// selected` times the admitted rows it needs without a filter to see as many
/// selected rows. The index path reads a RaBitQ code for every row of the
/// partitions it probes plus the stored vectors of its rescore pool; the exact
/// scan reads the stored vector of every selected row. The cheaper one wins.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct ProbePlan {
    /// Probe targets are multiplied by `scale.0 / scale.1` (at least 1).
    pub(super) scale: (u128, u128),
    shortlist: usize,
    rescore: Rescore,
    // Keep the same partition walk if a tie disables adaptive rescoring.
    pub(super) automatic_probes: bool,
}

impl ProbePlan {
    pub(super) fn unfiltered(shortlist: usize, rescore: Rescore) -> Self {
        Self {
            scale: (1, 1),
            shortlist,
            rescore,
            automatic_probes: false,
        }
    }

    /// Only probe when the index costs less than scanning the selected rows.
    pub(super) fn filtered(
        maps: &[PartitionMap],
        selected: u64,
        nprobes: usize,
        shortlist: usize,
        dimensions: u32,
        element: fyrr_core::config::DenseElement,
        rq_bits: u8,
    ) -> Option<Self> {
        let admitted: u128 = maps.iter().map(|m| u128::from(m.admitted_rows())).sum();
        if admitted == 0 || selected == 0 {
            return None;
        }
        let selected = u128::from(selected);
        let scale = (admitted.max(selected), selected);
        let dims = u128::from(dimensions);
        // A RaBitQ code has `bits` per dimension and a few f32 factors per row.
        let vector_bytes = u128::from(element.bytes()) * dims;
        let code_bytes = (dims * u128::from(rq_bits)).div_ceil(8) + 16;
        let probed_rows: u128 = maps
            .iter()
            .map(|map| {
                let rows_in_allowed = map.rows_in_allowed_partitions();
                let wanted = u128::from(map.probe_target(nprobes)) * scale.0 / scale.1;
                let admitted = u128::from(map.admitted_rows()).max(1);
                rows_in_allowed.min(wanted * rows_in_allowed / admitted)
            })
            .sum();
        let index = probed_rows * code_bytes + shortlist as u128 * vector_bytes;
        let exact = selected * vector_bytes;
        (index < exact).then_some(Self {
            scale,
            shortlist,
            rescore: Rescore::Fixed,
            automatic_probes: false,
        })
    }

    pub(super) fn refinement(&self, all_admitted: bool) -> Rescore {
        if self.rescore == Rescore::Hybrid && !(self.automatic_probes && all_admitted) {
            Rescore::Window
        } else {
            self.rescore
        }
    }

    pub(super) fn target(&self, map: &PartitionMap, nprobes: usize) -> u64 {
        u64::try_from(u128::from(map.probe_target(nprobes)) * self.scale.0 / self.scale.1)
            .unwrap_or(u64::MAX)
    }
}

enum PartitionOrder {
    Ranked(crate::routing::RankedCentroids),
    PreSorted(UInt32Array, Float32Array),
}

impl PartitionOrder {
    fn separated(&self) -> bool {
        match self {
            Self::Ranked(ranked) => ranked.separated,
            Self::PreSorted(_, _) => false,
        }
    }

    fn take_probes(
        &mut self,
        admitted: &[u32],
        nprobes: usize,
        target: u64,
        widened: Option<(usize, u64)>,
    ) -> (Vec<u32>, Vec<f32>, bool) {
        match self {
            Self::Ranked(ranked) => ranked.take_probes(admitted, nprobes, target, widened),
            Self::PreSorted(partitions, distances) => take_probes(
                partitions
                    .values()
                    .iter()
                    .copied()
                    .zip(distances.values().iter().copied()),
                admitted,
                nprobes,
                target,
                widened,
            ),
        }
    }
}

fn partition_order(
    index: &dyn VectorIndex,
    query: &Query,
    cosine_routing: bool,
    cache: Option<crate::routing::CentroidCache<'_>>,
    initial_prefix: usize,
) -> Result<PartitionOrder> {
    if index.metric_type() == lance_linalg::distance::DistanceType::Cosine
        && let Some(centers) = index.ivf_model().centroids_array()
        && let Some(order) = crate::routing::centroid_order(
            centers,
            query.key.as_ref(),
            cosine_routing,
            cache,
            initial_prefix,
        )
    {
        return Ok(PartitionOrder::Ranked(order));
    }
    index
        .find_partitions(query)
        .map(|(ids, distances)| PartitionOrder::PreSorted(ids, distances))
        .map_err(|_| PartitionMapUnavailable)
}

/// Whether the searched vector index segments cover pairwise disjoint physical
/// fragments so no row ID can be emitted by two segments.
pub(super) fn segments_disjoint(
    uses_stable_row_ids: bool,
    indexes: &[lance_table::format::IndexMetadata],
    segments: &[usize],
) -> bool {
    if segments.len() <= 1 {
        return true;
    }
    if uses_stable_row_ids {
        return false;
    }
    for (i, &left) in segments.iter().enumerate() {
        let Some(left) = indexes[left].fragment_bitmap.as_ref() else {
            return false;
        };
        for &right in &segments[i + 1..] {
            let Some(right) = indexes[right].fragment_bitmap.as_ref() else {
                return false;
            };
            if !left.is_disjoint(right) {
                return false;
            }
        }
    }
    true
}

/// Deduplicate candidate `(row_id, distance)` pairs in place, keeping the
/// minimum distance per row ID with `f32::min` semantics.
pub(super) fn dedup_min_distance(candidates: &mut Vec<(u64, f32)>) {
    if candidates.len() <= 1 {
        return;
    }
    candidates.sort_unstable_by_key(|&(id, _)| id);
    let mut write = 0usize;
    for read in 1..candidates.len() {
        if candidates[read].0 == candidates[write].0 {
            candidates[write].1 = candidates[write].1.min(candidates[read].1);
        } else {
            write += 1;
            candidates[write] = candidates[read];
        }
    }
    candidates.truncate(write + 1);
}

pub(super) fn all_physical_rows_admitted(
    manifest: &lance_table::format::Manifest,
    selected: &RowAddrMask,
) -> bool {
    if !manifest.fragments.is_empty()
        && !manifest.uses_stable_row_ids()
        && let Some(allowed) = selected.allow_list()
        && manifest.fragments.iter().all(|fragment| {
            let (Ok(id), Some(rows), None) = (
                u32::try_from(fragment.id),
                fragment.physical_rows,
                &fragment.deletion_file,
            ) else {
                return false;
            };
            // Exactly n distinct offsets below n cover 0..n.
            allowed.get_fragment_bitmap(id).is_some_and(|bitmap| {
                bitmap.len() == rows as u64
                    && bitmap.max().is_none_or(|last| (last as usize) < rows)
            })
        })
    {
        return allowed.iter().count() == manifest.fragments.len();
    }
    false
}

/// A segment bitmap can still name retired fragments even when every stored
/// code is admitted. Let Lance check deletions in that case, without making
/// it intersect the full grant with its deletion mask on every query.
pub(super) fn vector_prefilter(
    dataset: &Arc<Dataset>,
    indexes: &[lance_table::format::IndexMetadata],
    selected: &Arc<RowAddrMask>,
    all_admitted: bool,
) -> Arc<dyn lance_index::prefilter::PreFilter> {
    if all_admitted
        && let Some(allowed) = selected.allow_list()
        && indexes
            .iter()
            .filter(|index| index.name == Layout::VECTOR_INDEX)
            .all(|index| {
                index.fragment_bitmap.as_ref().is_some_and(|coverage| {
                    coverage
                        .iter()
                        .all(|id| allowed.get_fragment_bitmap(id).is_some())
                })
            })
    {
        return Arc::new(lance_index::prefilter::NoFilter);
    }
    Arc::new(DatasetPreFilter::new(
        dataset.clone(),
        indexes,
        if all_admitted {
            None
        } else {
            Some(Box::new(RowAdmission(selected.clone())))
        },
    ))
}

/// Index only low fragment IDs. Whole fragments and block lists keep Lance's semantics.
pub(super) fn membership(selected: &RowAddrMask) -> impl Fn(u64) -> bool + '_ {
    let mut fragments = Vec::new();
    if let Some(allowed) = selected.allow_list() {
        for (&id, _) in allowed.iter() {
            if id >= 4096 {
                break;
            }
            fragments.resize(id as usize + 1, None);
            fragments[id as usize] = allowed.get_fragment_bitmap(id);
        }
    }
    move |id| {
        let address = lance_core::utils::address::RowAddress::from(id);
        fragments
            .get(address.fragment_id() as usize)
            .copied()
            .flatten()
            .map_or_else(
                || selected.selected(id),
                |rows| rows.contains(address.row_offset()),
            )
    }
}

/// Flat KNN applies an external mask after reading vectors. With physical
/// row IDs the mask also tells us which files it can skip entirely.
pub(super) fn masked_fragments(
    manifest: &lance_table::format::Manifest,
    selected: &RowAddrMask,
    bound: usize,
) -> Option<Vec<lance_table::format::Fragment>> {
    if manifest.uses_stable_row_ids() {
        return None;
    }
    let allowed = selected.allow_list()?;
    // Bound the metadata we clone even for a large selection.
    let count = allowed.iter().take(bound + 1).count();
    if count == 0 || count > bound || count >= manifest.fragments.len() {
        return None;
    }
    let mut fragments = Vec::with_capacity(count);
    for fragment in manifest.fragments.iter() {
        let id = u32::try_from(fragment.id).ok()?;
        if allowed.get(&id).is_some() {
            fragments.push(fragment.clone());
        }
    }
    (fragments.len() == count).then_some(fragments)
}

/// The vectors of a batch of Lance's own vector search when it scans rows flat,
/// about 1 MiB of them and from 64 to 1,024, and the batches it decodes ahead of
/// the distances (`batch_readahead`). Measured on 3,000,000 rows of 128
/// dimensions (#591), batches of 1,024 rows, one ahead, answered as fast as
/// Lance's default ones of 8,192 rows decoded on every compute thread, or
/// faster; smaller ones, slower.
const FLAT_BATCH_BYTES: u64 = 1 << 20;
const FLAT_BATCH_VECTORS: (u64, u64) = (64, 1024);
pub(super) const FLAT_READAHEAD: usize = 1;

/// An exact search reads every selected row, so it takes at most
/// `MAX_EXACT_ROWS` of them; a larger selection needs a narrower filter.
pub(super) fn exact_scan_bound(selected: u64) -> Result<()> {
    if selected > fyrr_core::limits::mcp::MAX_EXACT_ROWS {
        return Err(InvalidArgument);
    }
    Ok(())
}

/// A lone warm search can start a second wave of up to four segments
/// immediately when that uses at most half the compute pool. The copy
/// count is a scheduling hint. Never wait for or reserve another permit.
pub(super) fn segment_width(
    threads: usize,
    segments: usize,
    warm_unfiltered: bool,
    copy: Option<&tokio::sync::OwnedSemaphorePermit>,
    workers: usize,
) -> usize {
    if warm_unfiltered
        && (5..=8).contains(&segments)
        && segments <= threads / 2
        && copy.is_some_and(|p| p.semaphore().available_permits() + 1 == workers)
    {
        segments
    } else {
        threads.clamp(1, 4)
    }
}

/// Split the scoring budget across concurrent segments (#1055). Lance splits
/// probes only when they hold enough bytes. For one-bit codes the nearest k
/// are unchanged apart from ties at the cutoff. Multi-bit pruning uses each
/// task's own heap, so changing the split could drop other rows.
pub(super) fn scoring_tasks(
    width: usize,
    maps: &[PartitionMap],
    nprobes: usize,
    rq_bits: u8,
) -> impl Iterator<Item = i32> {
    let width = if rq_bits == 1 { width } else { 1 };
    let segments = maps.len().max(1);
    let share = i32::try_from((width / segments).max(1)).unwrap_or(1);
    // With at most four workers, only 3/2 and 4/3 leave a spare task.
    // Give it to the segment whose probes should inspect the most rows.
    let spare = if width > segments && !width.is_multiple_of(segments) {
        maps.iter()
            .enumerate()
            .max_by_key(|(_, map)| map.inspected_rows(nprobes))
            .map(|(i, _)| i)
    } else {
        None
    };
    (0..maps.len()).map(move |i| share + i32::from(spare == Some(i)))
}

/// Whether the approximate distances of the ranked rows are flat: the `k`-th
/// lies at least halfway from the best to the last of the first rescore pool.
/// Distances that rise evenly give a quarter. The rows near a query whose own
/// neighbourhood the filter excludes are all about as far as each other, and
/// one-bit distances cannot order those (#313).
pub(super) fn flat(ranked: &[(u64, f32)], k: usize) -> bool {
    let pool = k * RESCORE_INITIAL;
    ranked.len() > pool && (ranked[k - 1].1 - ranked[0].1) * 2.0 >= ranked[pool - 1].1 - ranked[0].1
}

/// The rows to rescore of `rows`, one distance per row id: the first `deepest`
/// in `(distance, id)` order when they are [`flat`], else the first
/// `shortlist`, and how many that is. Only the rows that either pool or
/// [`flat`] can reach are put in order (#919).
pub(super) fn shortlisted(
    mut rows: Vec<(u64, f32)>,
    k: usize,
    shortlist: usize,
    deepest: usize,
) -> (Vec<(u64, f32)>, usize) {
    let order = |a: &(u64, f32), b: &(u64, f32)| a.1.total_cmp(&b.1).then(a.0.cmp(&b.0));
    // [`flat`] reads the first `k * RESCORE_INITIAL` rows and whether there are more.
    let reached = if shortlist == deepest {
        shortlist
    } else {
        shortlist.max(deepest).max(k * RESCORE_INITIAL + 1)
    };
    if reached < rows.len() {
        rows.select_nth_unstable_by(reached, order);
        rows.truncate(reached);
    }
    // Fixed pools need only the IDs. Adaptive refinement orders its own pool.
    if shortlist == deepest {
        return (rows, shortlist);
    }
    // The ids are distinct, so the order is total and the sort stable.
    rows.sort_unstable_by(order);
    let pool = if flat(&rows, k) { deepest } else { shortlist };
    rows.truncate(pool);
    (rows, pool)
}

/// One-bit distance estimates are noisier in fewer dimensions. The relative
/// margins are recall heuristics, not bounds on the quantization error.
pub(super) fn rescore_prefix(
    ranked: &mut [(u64, f32)],
    retain: usize,
    dimensions: u32,
    rescore: Rescore,
) -> usize {
    // A standalone page can retain just ten rows. Keep the original ranking
    // window for the broad cap and the fallback on a zero tenth distance.
    let window = if rescore == Rescore::TopTen {
        DENSE_CANDIDATES
    } else {
        retain
    };
    let minimum = window * RESCORE_INITIAL;
    if rescore == Rescore::Fixed || ranked.len() < minimum {
        return ranked.len();
    }
    // The pool can arrive in any order. Keep all ties at the boundary.
    ranked.sort_unstable_by(|a, b| a.1.total_cmp(&b.1));
    if !ranked[0].1.is_sign_positive() || !ranked[ranked.len() - 1].1.is_finite() {
        return ranked.len();
    }
    let cutoff = f64::from(ranked[window - 1].1);
    if cutoff <= 0.0 {
        return ranked.len();
    }
    let margin = 1.0 + 4.0 / f64::from(dimensions).sqrt();
    let threshold = if rescore == Rescore::Hybrid {
        // Four full windows, including every estimate tied at the boundary.
        // An exact tie filling this pool restores the original shortlist.
        f64::from(ranked[minimum - 1].1)
    } else if rescore == Rescore::TopTen && ranked[PAGE_LEN - 1].1 > 0.0 {
        let target = f64::from(ranked[PAGE_LEN - 1].1) * margin;
        let floor = if retain == PAGE_LEN {
            // Identical vectors can have different estimates. Before shrinking
            // below the usual window, keep one row outside the margin so a
            // tied page need not repeat the search.
            let inside = ranked[..window].partition_point(|&(_, d)| f64::from(d) <= target);
            (PAGE_LEN * RESCORE_INITIAL).max(inside + 1)
        } else {
            window + 1
        };
        let ceiling = ranked.len().min(2 * minimum);
        target.clamp(
            f64::from(ranked[floor - 1].1),
            f64::from(ranked[ceiling - 1].1),
        )
    } else {
        (cutoff * margin).max(f64::from(ranked[minimum - 1].1))
    };
    ranked.partition_point(|&(_, distance)| f64::from(distance) <= threshold)
}

/// The rows of the unindexed tail that `selected` admits, as many as a count
/// of the rows `row_addrs` lists would find: none when the tail holds a whole
/// fragment, which `row_addrs` does not list. Counted from the bitmaps, not
/// row by row (#919).
pub(super) fn selected_unindexed(unindexed: &RowAddrTreeMap, selected: &RowAddrMask) -> u64 {
    if unindexed.iter().next().is_none() || unindexed.row_addrs().is_none() {
        return 0;
    }
    let count = |rows: RowAddrTreeMap| RowAddrMask::from_allowed(rows).max_len();
    let counted = match selected {
        RowAddrMask::AllowList(allowed) => count(unindexed.intersection(allowed)),
        RowAddrMask::BlockList(blocked) => count(unindexed.clone())
            .zip(count(unindexed.intersection(blocked)))
            .map(|(all, blocked)| all - blocked),
    };
    counted.unwrap_or_else(|| {
        (unindexed.row_addrs().into_iter().flatten())
            .filter(|addr| selected.selected(u64::from(*addr)))
            .count() as u64
    })
}

#[derive(Debug, Default)]
pub(super) struct ProbeWalk {
    searched: bool,
    widened: bool,
    cut: bool,
    page_only: bool,
    // A dense read can include rows outside the rescore prefix.
    score_only: Option<RowAddrMask>,
}

fn observed_dense(telemetry: &mut Telemetry) -> Option<&mut DenseExecution> {
    telemetry.diagnostics.as_mut()?.dense.as_mut()
}

enum DenseRefinement {
    Expand(usize),
    Rows(Vec<(u64, f32)>),
}

const BATCH: usize = 128;
const FRAGMENT_READS: usize = 16;
const MAX_SPARSE_WORKERS: usize = 4;
const MAX_SPARSE_DEMAND: usize = 3;
const MIN_GROUPS_PER_HELPER: usize = 8;

#[derive(Debug)]
pub(super) struct HelperPermit {
    pool: Arc<std::sync::atomic::AtomicUsize>,
}

impl Drop for HelperPermit {
    fn drop(&mut self) {
        self.pool.fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
    }
}

/// Borrow non-blocking helper tasks for [`score_fragments`] when request
/// demand is low (`demand <= MAX_SPARSE_DEMAND`) and the shared worker pool
/// has spare room (`demand + borrowed <= budget`). Permits return on drop,
/// including on error, panic, or cancellation.
pub(super) fn borrow_sparse_helpers(
    pool: &Arc<std::sync::atomic::AtomicUsize>,
    demand: usize,
    budget: usize,
    groups: usize,
) -> Vec<HelperPermit> {
    let demand = demand.max(1);
    if demand > MAX_SPARSE_DEMAND {
        return Vec::new();
    }
    let room = budget.saturating_sub(demand);
    let max_extra = MAX_SPARSE_WORKERS.saturating_sub(1);
    let want = (room / demand)
        .min(max_extra)
        .min(groups / MIN_GROUPS_PER_HELPER);
    if want == 0 {
        return Vec::new();
    }
    let mut current = pool.load(std::sync::atomic::Ordering::Acquire);
    loop {
        let avail = room.saturating_sub(current);
        let take = want.min(avail);
        if take == 0 {
            return Vec::new();
        }
        match pool.compare_exchange_weak(
            current,
            current + take,
            std::sync::atomic::Ordering::AcqRel,
            std::sync::atomic::Ordering::Acquire,
        ) {
            Ok(_) => {
                return (0..take)
                    .map(|_| HelperPermit {
                        pool: Arc::clone(pool),
                    })
                    .collect();
            }
            Err(observed) => current = observed,
        }
    }
}

#[derive(Default)]
pub(super) struct SparseScores {
    pub(super) rows: Vec<(u64, f32)>,
    read_us: u64,
    score_us: u64,
}

struct SparseRead<'a> {
    dataset: &'a Dataset,
    projection: &'a lance_core::datatypes::Schema,
    read_config: &'a lance::dataset::fragment::FragReadConfig,
    key: &'a arrow_array::ArrayRef,
    metric: lance_linalg::distance::DistanceType,
    start: Instant,
}

async fn score_fragment_group(
    read: &SparseRead<'_>,
    requested: &[u64],
    offsets: &mut Vec<u32>,
    scores: &mut SparseScores,
) -> Result<()> {
    use futures::StreamExt;
    use lance_core::utils::address::RowAddress;
    let file = read
        .dataset
        .get_fragment(RowAddress::from(requested[0]).fragment_id() as usize)
        .ok_or(PublicationInvalid)?;
    offsets.clear();
    offsets.extend(
        requested
            .iter()
            .map(|&id| RowAddress::from(id).row_offset()),
    );
    let reader = file
        .open(read.projection, read.read_config.clone())
        .await
        .map_err(|_| StorageUnavailable)?;
    let mut batches = reader
        .take(offsets, u32::MAX, None)
        .await
        .map_err(|_| StorageUnavailable)?;
    let mut seen = 0usize;
    while let Some(batch_fut) = batches.next().await {
        let batch = batch_fut.await.map_err(|_| StorageUnavailable)?;
        let elapsed = micros(read.start.elapsed());
        let ids = column::<UInt64Array>(&batch, "_rowaddr", SearchResultInvalid)?;
        let vectors =
            column::<arrow_array::FixedSizeListArray>(&batch, "vector", SearchResultInvalid)?;
        let expected = requested
            .get(seen..seen + batch.num_rows())
            .ok_or(SearchResultInvalid)?;
        if ids.null_count() != 0 || ids.values().as_ref() != expected || vectors.null_count() != 0 {
            return Err(SearchResultInvalid);
        }
        seen += batch.num_rows();
        let scoring = Instant::now();
        let distances = read
            .metric
            .batch(read.key.as_ref(), vectors)
            .map_err(|_| StorageUnavailable)?;
        scores.read_us = scores.read_us.max(elapsed);
        scores.score_us += micros(scoring.elapsed());
        scores.rows.extend(
            expected
                .iter()
                .copied()
                .zip(distances.values().iter().copied()),
        );
    }
    if seen != requested.len() {
        return Err(SearchResultInvalid);
    }
    Ok(())
}

struct SparseWork {
    dataset: Arc<Dataset>,
    admitted: Arc<[u64]>,
    groups: Vec<(usize, usize)>,
    projection: lance_core::datatypes::Schema,
    read_config: lance::dataset::fragment::FragReadConfig,
    key: arrow_array::ArrayRef,
    metric: lance_linalg::distance::DistanceType,
    start: Instant,
    next: std::sync::atomic::AtomicUsize,
}

async fn run_sparse_worker(work: &SparseWork, lanes: usize) -> Result<SparseScores> {
    let read = SparseRead {
        dataset: &work.dataset,
        projection: &work.projection,
        read_config: &work.read_config,
        key: &work.key,
        metric: work.metric,
        start: work.start,
    };
    let lane = || async {
        let mut offsets = Vec::new();
        let mut scores = SparseScores::default();
        while let Some(&(from, to)) = work
            .groups
            .get(work.next.fetch_add(1, std::sync::atomic::Ordering::Relaxed))
        {
            score_fragment_group(&read, &work.admitted[from..to], &mut offsets, &mut scores)
                .await?;
        }
        Ok::<_, ReaderError>(scores)
    };
    let mut scores = SparseScores::default();
    for part in futures::future::try_join_all((0..lanes).map(|_| lane())).await? {
        scores.read_us = scores.read_us.max(part.read_us);
        scores.score_us += part.score_us;
        scores.rows.extend(part.rows);
    }
    Ok(scores)
}

/// Score small groups where they arrive instead of waiting for a scan to
/// assemble a batch across many files. Each take shares one lite scheduler on
/// this request's store so warm reads do not spawn per-fragment I/O loops.
/// Under low demand on a multi-thread runtime, spare worker tasks share the
/// fragment decode and float16 scoring work while falling back to a single
/// task as demand rises. `slot` comes with the number of reserved copies: more
/// slots than those lend no more tasks. Lance takes logical offsets, which
/// equal physical offsets only without deletions. The sorted, deduplicated
/// candidates already passed the request's row mask.
pub(super) async fn score_fragments(
    dataset: &Arc<Dataset>,
    admitted: &[u64],
    threads: usize,
    key: &arrow_array::ArrayRef,
    metric: lance_linalg::distance::DistanceType,
    start: Instant,
    slot: Option<(&crate::sync::ExecutionSlot, usize)>,
) -> Result<Option<SparseScores>> {
    use lance_core::utils::address::RowAddress;
    let manifest = dataset.manifest();
    // Keep the scan on small tables where the shortlist touches few files.
    // On larger tables even a small shortlist spans dozens of fragments.
    if threads < FRAGMENT_READS
        || admitted.len() < FRAGMENT_READS
        || manifest.uses_stable_row_ids()
        || manifest.fragments.iter().any(|f| f.deletion_file.is_some())
    {
        return Ok(None);
    }
    let fragment = |id: u64| RowAddress::from(id).fragment_id();
    let groups: Vec<_> = admitted
        .chunk_by(|a, b| fragment(*a) == fragment(*b))
        .collect();
    if groups.len() < FRAGMENT_READS || groups.iter().any(|g| g.len() > BATCH) {
        return Ok(None);
    }
    let projection = dataset
        .schema()
        .project(&["vector"])
        .map_err(|_| PublicationInvalid)?;
    let store = dataset
        .object_store(None)
        .await
        .map_err(|_| StorageUnavailable)?;
    let scheduler = lance_io::scheduler::ScanScheduler::new(
        store.clone(),
        lance_io::scheduler::SchedulerConfig {
            io_buffer_size_bytes: lance_io::scheduler::SchedulerConfig::max_bandwidth_bytes(
                store.io_parallelism(),
            ),
            use_lite_scheduler: Some(true),
        },
    );
    let read_config = lance::dataset::fragment::FragReadConfig::default()
        .with_scan_scheduler(scheduler)
        .with_row_address(true);
    let helpers = match slot {
        Some((slot, copies))
            if tokio::runtime::Handle::current().runtime_flavor()
                == tokio::runtime::RuntimeFlavor::MultiThread =>
        {
            let budget = copies.min(threads / 2).max(1);
            borrow_sparse_helpers(slot.sparse_helpers(), slot.demand(), budget, groups.len())
        }
        _ => Vec::new(),
    };
    if helpers.is_empty() {
        let read = SparseRead {
            dataset,
            projection: &projection,
            read_config: &read_config,
            key,
            metric,
            start,
        };
        let next = std::sync::atomic::AtomicUsize::new(0);
        let worker = || async {
            let mut offsets = Vec::new();
            let mut scores = SparseScores::default();
            while let Some(&requested) =
                groups.get(next.fetch_add(1, std::sync::atomic::Ordering::Relaxed))
            {
                score_fragment_group(&read, requested, &mut offsets, &mut scores).await?;
            }
            Ok::<_, ReaderError>(scores)
        };
        let mut scores = SparseScores::default();
        scores.rows.reserve_exact(admitted.len());
        for part in futures::future::try_join_all((0..FRAGMENT_READS).map(|_| worker())).await? {
            scores.read_us = scores.read_us.max(part.read_us);
            scores.score_us += part.score_us;
            scores.rows.extend(part.rows);
        }
        return Ok(Some(scores));
    }
    let mut group_ranges = Vec::with_capacity(groups.len());
    let mut offset = 0usize;
    for group in &groups {
        let end = offset + group.len();
        group_ranges.push((offset, end));
        offset = end;
    }
    let total_workers = 1 + helpers.len();
    let lanes_for = |idx: usize| {
        FRAGMENT_READS / total_workers + usize::from(idx < FRAGMENT_READS % total_workers)
    };
    let shared = Arc::new(SparseWork {
        dataset: Arc::clone(dataset),
        admitted: Arc::from(admitted),
        groups: group_ranges,
        projection,
        read_config,
        key: key.clone(),
        metric,
        start,
        next: std::sync::atomic::AtomicUsize::new(0),
    });
    let mut tasks = tokio::task::JoinSet::new();
    for (idx, permit) in helpers.into_iter().enumerate() {
        let work = Arc::clone(&shared);
        let lanes = lanes_for(idx + 1);
        tasks.spawn(async move {
            let _permit = permit;
            run_sparse_worker(&work, lanes).await
        });
    }
    let drain = async {
        let mut merged = SparseScores::default();
        while let Some(part) = tasks.join_next().await {
            let part = part.map_err(|_| StorageUnavailable)??;
            merged.read_us = merged.read_us.max(part.read_us);
            merged.score_us += part.score_us;
            merged.rows.extend(part.rows);
        }
        Ok::<_, ReaderError>(merged)
    };
    let (local, remote) =
        futures::future::try_join(run_sparse_worker(&shared, lanes_for(0)), drain).await?;
    let mut scores = SparseScores {
        rows: Vec::with_capacity(admitted.len()),
        read_us: local.read_us.max(remote.read_us),
        score_us: local.score_us + remote.score_us,
    };
    scores.rows.extend(local.rows);
    scores.rows.extend(remote.rows);
    Ok(Some(scores))
}

impl PreparedReader {
    /// The dimensions of the vectors of a vector attribute: `None` is the
    /// built-in `vector`. A name the namespace does not declare is refused.
    pub(super) fn vector_dimensions(&self, attribute: Option<&str>) -> Result<u32> {
        match attribute {
            None => Ok(self.published().embedding().dimensions),
            Some(name) => self
                .published()
                .settings()
                .vectors
                .get(name)
                .map(|vector| vector.dimensions)
                .ok_or(InvalidArgument),
        }
    }

    /// Whether a vector attribute holds a list of vectors in each row: `None`,
    /// the built-in `vector`, does not.
    pub(super) fn is_multi(&self, attribute: Option<&str>) -> bool {
        attribute
            .and_then(|name| self.published().settings().vectors.get(name))
            .is_some_and(|vector| vector.multi)
    }

    /// How Lance's own vector search of an attribute scans rows flat: the rows of
    /// a batch, and the bytes of the vectors it holds at once. Those are the batch
    /// decoded ahead, one batch on each compute thread whose distances
    /// `KNNVectorDistanceExec` computes, and the rows its top-k keeps, up to
    /// twice the most a search asks for. A row of a multi-vector attribute holds
    /// up to the longest list a row has held, and all of them no more vectors
    /// than the table; one whose longest list is not known (an older release
    /// wrote it) is read a row at a time and priced at every vector of the table.
    pub(super) fn flat_scan(&self, attribute: Option<&str>) -> Result<(usize, u64)> {
        let element = self.published().settings().dense_element.bytes();
        let vector_bytes = u64::from(self.vector_dimensions(attribute)?) * element;
        let (least, most) = FLAT_BATCH_VECTORS;
        let batch = (FLAT_BATCH_BYTES / vector_bytes).clamp(least, most);
        let threads = lance_core::utils::tokio::get_num_compute_intensive_cpus() as u64;
        let (rows, vectors) = match attribute.filter(|_| self.is_multi(attribute)) {
            None => {
                let held = self.held_vectors(attribute.unwrap_or("vector"));
                (batch, ((1 + threads) * batch + 2 * RESCORED_ROWS).min(held))
            }
            Some(name) => {
                let held = self.held_vectors(name);
                match self.manifest.longest_lists.get(name).copied() {
                    None => (1, held),
                    Some(longest) => {
                        let longest = longest.max(1);
                        let alive =
                            (1 + threads) * batch.max(longest) + 2 * RESCORED_ROWS * longest;
                        ((batch / longest).max(1), alive.min(held))
                    }
                }
            }
        };
        let rows = usize::try_from(rows).map_err(|_| InvalidArgument)?;
        Ok((rows, vectors.saturating_mul(vector_bytes)))
    }

    /// The most vectors of the vector attribute `name` the table holds: a row
    /// each, or of a multi-vector attribute as many as its data files have room for.
    fn held_vectors(&self, name: &str) -> u64 {
        let fragments = &self.dataset.manifest().fragments;
        let rows: u64 = fragments
            .iter()
            .map(|fragment| fragment.physical_rows.unwrap_or(0) as u64)
            .sum();
        let bytes = fragments
            .iter()
            .map(fyrr_storage::data_bytes)
            .fold(0, u64::saturating_add);
        self.published().settings().vectors_held(name, rows, bytes)
    }

    /// The numbers that `rows` rows of a vector attribute decode, no fewer than
    /// rows of the built-in vector: their dimensions, times, of a multi-vector
    /// attribute, the longest list a row has held. The rows hold no more vectors
    /// than the table, so no more than the data files have room for are counted.
    pub(super) fn decoded_numbers(&self, attribute: Option<&str>, rows: u64) -> Result<u64> {
        let dimensions = u64::from(self.vector_dimensions(attribute)?);
        let floor = rows.saturating_mul(u64::from(self.published().embedding().dimensions));
        let Some(name) = attribute.filter(|_| self.is_multi(attribute)) else {
            return Ok(rows.saturating_mul(dimensions).max(floor));
        };
        // A namespace that an older release wrote does not know its longest lists.
        let longest = self.manifest.longest_lists.get(name).copied();
        let vectors = rows
            .saturating_mul(longest.unwrap_or(u64::MAX))
            .min(self.held_vectors(name))
            .max(rows);
        Ok(dimensions.saturating_mul(vectors).max(floor))
    }

    /// Checks the numbers of a query of a vector attribute: one vector of its
    /// dimensions, or, for a multi-vector attribute, one or more.
    pub(super) fn validate_query(&self, attribute: Option<&str>, key: &[f32]) -> Result<()> {
        let dimensions = self.vector_dimensions(attribute)?;
        let element = self.published().settings().dense_element;
        if !self.is_multi(attribute) {
            return Ok(embedding::validate(key, dimensions, element)?);
        }
        if key.is_empty() || !key.len().is_multiple_of(dimensions as usize) {
            return Err(EmbeddingInvalid);
        }
        for vector in key.chunks_exact(dimensions as usize) {
            embedding::validate(vector, dimensions, element)?;
        }
        Ok(())
    }

    /// The vector attribute a text query must select the rows of, so that its
    /// lexical lane returns none that the attribute cannot rank: the named
    /// attribute, when the request has text. A name the namespace does not
    /// declare is refused, before it is made part of any predicate.
    pub(super) fn present_vector<'a>(
        &self,
        attribute: Option<&'a str>,
        text: bool,
    ) -> Result<Option<&'a str>> {
        match attribute {
            Some(name) if !self.published().settings().vectors.contains_key(name) => {
                Err(InvalidArgument)
            }
            Some(name) if text => Ok(Some(name)),
            _ => Ok(None),
        }
    }

    /// The nearest rows by a vector attribute: `None` is the built-in `vector`.
    pub(crate) async fn dense_attribute(
        &self,
        attribute: Option<&str>,
        vector: &[f32],
        k: usize,
        exact: bool,
        page: Option<DensePage<'_>>,
        telemetry: &mut Telemetry,
    ) -> Result<DenseLane> {
        if let Some(path) = &mut telemetry.diagnostics {
            path.dense = Some(DenseExecution {
                candidate_limit: k,
                retained: 0,
                route: if exact {
                    VectorRoute::ExactRequested
                } else {
                    VectorRoute::ExactFallback
                },
                filter: SearchFilter::SelectedRows,
                probes_widened: false,
                probes_cut_short: false,
                widened: false,
            });
        }
        let rows = match attribute {
            None => {
                self.dense_traced(vector, k, exact, page, telemetry)
                    .await?
                    .0
            }
            Some(name) => {
                DenseLane::Keys(self.dense_named(name, vector, k, exact, telemetry).await?)
            }
        };
        if let Some(lane) = observed_dense(telemetry) {
            lane.retained = rows.len();
        }
        Ok(rows)
    }

    /// The nearest rows by a named vector attribute, by Lance's own search of
    /// its column, with the same admission and filter selection as the
    /// built-in vector: the request predicate prefilters it, and every row it
    /// returns is checked against the selection. A row with no vector in the
    /// attribute is never returned, so the answer may hold fewer rows than the
    /// selection does: it is no error.
    async fn dense_named(
        &self,
        column: &str,
        vector: &[f32],
        k: usize,
        exact: bool,
        telemetry: &mut Telemetry,
    ) -> Result<Vec<Candidate>> {
        self.validate_query(Some(column), vector)?;
        self.authorization()?;
        let wanted = k.min(
            usize::try_from(self.selected_rows().max_len().unwrap_or(0))
                .map_err(|_| StorageUnavailable)?,
        );
        if wanted == 0 {
            return Ok(Vec::new());
        }
        // The vectors of a multi-vector query are one list: Lance searches the
        // index with each and scores a row by the sum of its best similarities.
        let query: arrow_array::ArrayRef = if self.is_multi(Some(column)) {
            let dimensions = self.vector_dimensions(Some(column))?;
            Arc::new(
                arrow_array::FixedSizeListArray::try_new(
                    Arc::new(arrow_schema::Field::new(
                        "item",
                        arrow_schema::DataType::Float32,
                        true,
                    )),
                    i32::try_from(dimensions).map_err(|_| InvalidArgument)?,
                    Arc::new(Float32Array::from(vector.to_vec())),
                    None,
                )
                .map_err(|_| EmbeddingInvalid)?,
            )
        } else {
            Arc::new(Float32Array::from(vector.to_vec()))
        };
        let start = Instant::now();
        let (rows, _) = self
            .native_dense_rows(
                column,
                query.as_ref(),
                wanted,
                k,
                self.native_index_allowed(exact),
                self.namespace.config.vector_nprobes(),
                telemetry,
            )
            .await?;
        Self::stage_time(telemetry, "dense_named", start);
        Ok(rows)
    }

    /// A filtered index search already costs at least its initial rescore pool
    /// in stored vectors. If that covers the selection, even free probes cannot
    /// beat a scan. Decide before building or walking the grant's partition maps.
    fn filter_fits_rescore(&self, k: usize) -> bool {
        self.current.filter.is_some()
            && self
                .selected_rows()
                .max_len()
                .is_some_and(|rows| rows <= (k * RESCORE_INITIAL) as u64)
    }

    pub(super) async fn route_dense(&mut self, k: usize) -> Result<()> {
        if self.filter_fits_rescore(k) {
            return Ok(());
        }
        self.route().await
    }

    /// Recheck the reservation when falling back. Settlement can release
    /// the warm claim while a request is running.
    fn native_index_allowed(&self, exact: bool) -> bool {
        self.generation.reservation.warm() && self.current.filter.is_none() && !exact
    }

    pub(super) fn partition_plan(
        &self,
        maps: Option<&[PartitionMap]>,
        eligible: usize,
        k: usize,
        exact: bool,
        target: Rescore,
    ) -> Option<ProbePlan> {
        // A prior ANN request can leave maps even when this query is exact.
        if exact || !self.rows.maps_enabled() || self.filter_fits_rescore(k) {
            return None;
        }
        let maps = maps?;
        let nprobes = self.namespace.config.vector_nprobes();
        // Filter cost and flat-distance expansion keep their own pool. A tie
        // at the cutoff can still widen an explicitly chosen initial depth.
        if self.current.filter.is_none()
            && let Some(depth) = self.namespace.config.vector_search().rescore_candidates
        {
            return Some(ProbePlan::unfiltered(depth, Rescore::Fixed));
        }
        let published = self.published();
        let mut shortlist = k * RESCORE_INITIAL;
        if published.settings().dense_rq_bits == 1 {
            // One-bit distances rank a growing pool less precisely. Grow the exact
            // rescore pool sublinearly with the rows the probes inspect, up to the
            // depth that the tie expansion could already reach. An index whose partitions follow its
            // rows inspects a small share of them; one with few partitions inspects
            // them all.
            let probed: u64 = maps.iter().map(|map| map.inspected_rows(nprobes)).sum();
            let inspected = eligible.min(usize::try_from(probed).unwrap_or(usize::MAX));
            shortlist = inspected.isqrt().clamp(shortlist, k * RESCORE_MAXIMUM);
        }
        if self.current.filter.is_none() {
            // Keep the full pool for partial grants. An earlier probe stop
            // must never rescore more rows than probe_widening = 1.
            let smaller_window = matches!(target, Rescore::Hybrid | Rescore::Window);
            let rescore = if (k != DENSE_CANDIDATES && !smaller_window)
                || published.settings().dense_rq_bits != 1
                || (target == Rescore::Window && shortlist == k * RESCORE_INITIAL)
                || published.settings().dense_metric != fyrr_core::config::DenseMetric::Cosine
                || maps
                    .iter()
                    .any(|map| map.admitted_rows() != map.indexed_rows)
            {
                Rescore::Fixed
            } else {
                target
            };
            let mut plan = ProbePlan::unfiltered(shortlist, rescore);
            plan.automatic_probes = matches!(rescore, Rescore::TopTen | Rescore::Hybrid)
                && self.namespace.config.automatic_vector_probes();
            return Some(plan);
        }
        self.filtered_plan(maps, eligible, shortlist)
    }

    fn filtered_plan(
        &self,
        maps: &[PartitionMap],
        eligible: usize,
        shortlist: usize,
    ) -> Option<ProbePlan> {
        let published = self.published();
        ProbePlan::filtered(
            maps,
            eligible as u64,
            self.namespace.config.vector_nprobes(),
            shortlist,
            published.embedding().dimensions,
            published.settings().dense_element,
            published.settings().dense_rq_bits,
        )
    }

    /// The nearest rows by the built-in vector, and whether the vector index found them.
    pub(crate) async fn dense_traced(
        &self,
        vector: &[f32],
        k: usize,
        exact: bool,
        page: Option<DensePage<'_>>,
        telemetry: &mut Telemetry,
    ) -> Result<(DenseLane, bool)> {
        embedding::validate(
            vector,
            self.published().embedding().dimensions,
            self.published().settings().dense_element,
        )?;
        if !(1..=DENSE_CANDIDATES).contains(&k) {
            return Err(InvalidArgument);
        }
        self.authorization()?;
        let eligible = usize::try_from(self.selected_rows().max_len().unwrap_or(0))
            .map_err(|_| StorageUnavailable)?;
        if eligible == 0 {
            return Ok((DenseLane::Keys(Vec::new()), false));
        }
        let admission = self
            .rows
            .dense_admission()
            .ok_or(AuthorizationUnavailable)?;
        let mut probes = self.partition_plan(
            admission.maps.as_deref(),
            eligible,
            k,
            exact,
            page.map_or(Rescore::Window, |p| p.rescore),
        );
        // A sparse grant can cost less to scan than to probe even without
        // a request filter. Keep cold reads, tuned walks and batches on
        // their original paths. A batch has reserved only its rescore pool.
        if let Some(plan) = &probes
            && self.current.filter.is_none()
            && self.current.response_claim.is_none()
            && self.generation_state == GenerationState::WarmReady
            && self.generation.reservation.warm()
            && self.namespace.config.automatic_vector_probes()
            && !self.unrestricted()
            && exact_scan_bound(eligible as u64).is_ok()
            && let Some(maps) = admission.maps.as_deref()
            && self.filtered_plan(maps, eligible, plan.shortlist).is_none()
            && self.can_replay_vectors()
            && self.grant_scan_fits(eligible)?
        {
            let start = Instant::now();
            let settings = self.published().settings();
            let (batches, replay) = self.grant_vectors(eligible).await?;
            let mut rows = self
                .score_batches(
                    batches,
                    None,
                    embedding::query_array(vector, settings.dense_element),
                    embedding::distance_type(settings.dense_metric),
                    start,
                    replay,
                )
                .await?
                .rows;
            let wanted = k.min(eligible);
            if rows.len() != eligible {
                return Err(SearchResultInvalid);
            }
            let cutoff = rows
                .select_nth_unstable_by(wanted - 1, |a, b| a.1.total_cmp(&b.1))
                .1
                .1;
            rows.retain(|(_, distance)| distance.total_cmp(&cutoff).is_le());
            // A tie beyond the key budget needs the usual bounded walk.
            if rows.len() <= k * RESCORE_MAXIMUM {
                let lane = self.dense_lane(rows, wanted, page).await?;
                Self::stage_time(telemetry, "dense_refinement", start);
                telemetry.dense_candidates_fetched += eligible as u64;
                telemetry.unindexed_rows_scanned +=
                    selected_unindexed(&admission.unindexed, self.selected_rows());
                return Ok((lane, false));
            }
        }
        let has_index = self
            .generation
            .publication
            .indexes
            .iter()
            .any(|index| index.name == Layout::VECTOR_INDEX);
        // Only the native fallback needs a separate Arrow copy of the input.
        let mut query_array = None;
        loop {
            let start = Instant::now();
            let mut wanted = k.min(eligible);
            let routed = match &mut probes {
                Some(plan) if self.generation.reservation.warm() => {
                    match self.candidates(vector, k, plan).await {
                        Ok((rows, pool, found, walk)) => {
                            if walk.page_only {
                                wanted = PAGE_LEN;
                            }
                            if let Some(lane) = observed_dense(telemetry) {
                                lane.probes_widened |= walk.widened;
                                lane.probes_cut_short |= walk.cut;
                                lane.widened |= pool > plan.shortlist;
                                if walk.searched {
                                    lane.route = VectorRoute::Indexed;
                                    lane.filter = SearchFilter::PartitionRouting;
                                }
                            }
                            Some((plan, rows, pool, found, walk))
                        }
                        Err(PartitionMapUnavailable) => None,
                        Err(error) => return Err(error),
                    }
                }
                _ => None,
            };
            Self::stage_time(telemetry, "dense_routing_ann", start);
            let refine_start = Instant::now();
            let (mut rows, mut by_index) = if let Some((plan, candidates, pool, found, walk)) =
                routed
            {
                // A pass in which the earlier stop cut a walk short is the
                // last: a pool that grows would search and rescore more than
                // the walk without it.
                match self
                    .refine_dense_candidates(vector, candidates, wanted, k, pool, walk, telemetry)
                    .await?
                {
                    DenseRefinement::Rows(rows) => {
                        (self.dense_lane(rows, wanted, page).await?, found)
                    }
                    DenseRefinement::Expand(next) => {
                        Self::stage_time(telemetry, "dense_refinement", refine_start);
                        if let Some(lane) = observed_dense(telemetry) {
                            lane.widened = true;
                        }
                        // On a tie restore the original pool before widening it.
                        plan.rescore = Rescore::Fixed;
                        if pool >= plan.shortlist {
                            plan.shortlist = next;
                        }
                        continue;
                    }
                }
            } else {
                let (rows, found) = self
                    .native_dense_rows(
                        "vector",
                        query_array.get_or_insert_with(|| Float32Array::from(vector.to_vec())),
                        wanted,
                        k,
                        self.native_index_allowed(exact),
                        self.fallback_probes,
                        telemetry,
                    )
                    .await?;
                (DenseLane::Keys(rows), found)
            };
            if rows.len() < wanted {
                by_index = false;
                rows = DenseLane::Keys(
                    self.native_dense_rows(
                        "vector",
                        query_array.get_or_insert_with(|| Float32Array::from(vector.to_vec())),
                        wanted,
                        k,
                        false,
                        self.fallback_probes,
                        telemetry,
                    )
                    .await?
                    .0,
                );
            }
            if rows.len() != wanted {
                return Err(StorageUnavailable);
            }
            Self::stage_time(telemetry, "dense_refinement", refine_start);
            telemetry.unindexed_rows_scanned +=
                selected_unindexed(&admission.unindexed, self.selected_rows());
            return Ok((rows, has_index && by_index));
        }
    }

    /// Rescores `candidates`. A tie at the cutoff of a full pool grows the
    /// pool up to `k * RESCORE_MAXIMUM` unless the walk was cut short.
    /// A tie that cannot grow the pool counts as unresolved.
    #[allow(clippy::too_many_arguments)]
    async fn refine_dense_candidates(
        &self,
        vector: &[f32],
        candidates: Vec<u64>,
        wanted: usize,
        k: usize,
        shortlist: usize,
        walk: ProbeWalk,
        telemetry: &mut Telemetry,
    ) -> Result<DenseRefinement> {
        let tie_bound = k * RESCORE_MAXIMUM;

        let sparse_start = Instant::now();
        // Admit the unindexed tail as well as indexed candidates before
        // the sparse read of vectors or metadata. This finite mask
        // is authoritative; an equivalent SQL refine would reread ACLs.
        let mut admitted = candidates;
        let mut tail = self
            .rows
            .dense_admission()
            .ok_or(AuthorizationUnavailable)?
            .unindexed
            .row_addrs()
            .into_iter()
            .flatten()
            .map(u64::from)
            .filter(|id| self.selected_rows().selected(*id))
            .peekable();
        // A large tail goes directly into the bulk scan bitmap after this prefix.
        admitted.extend(tail.by_ref().take(tie_bound + 1));
        admitted.sort_unstable();
        admitted.dedup();
        self.authorization()?;
        let threads = lance_core::utils::tokio::get_num_compute_intensive_cpus();
        let key = embedding::query_array(vector, self.published().settings().dense_element);
        let metric = embedding::distance_type(self.published().settings().dense_metric);
        let fragments = if tail.peek().is_none()
            && admitted.len() <= tie_bound
            && self.generation_state == GenerationState::WarmReady
        {
            score_fragments(
                &self.dataset,
                &admitted,
                threads,
                &key,
                metric,
                sparse_start,
                self.current
                    .execution_slot
                    .as_deref()
                    .map(|slot| (slot, self.namespace.config.reader.reserved_slots())),
            )
            .await?
        } else {
            None
        };
        let SparseScores {
            rows: mut ranked,
            read_us,
            score_us,
        } = match fragments {
            Some(scores) => scores,
            None => {
                self.scan_candidates(
                    admitted.into_iter().chain(tail),
                    walk.score_only.as_ref(),
                    tie_bound,
                    key,
                    metric,
                    sparse_start,
                )
                .await?
            }
        };
        // Read time through the last batch and time spent scoring overlap.
        *telemetry
            .stage_us
            .entry("dense_sparse_read".into())
            .or_default() += read_us;
        *telemetry
            .stage_us
            .entry("float16_rescore".into())
            .or_default() += score_us;
        let fetched = ranked.len();
        telemetry.dense_candidates_fetched += fetched as u64;
        if fetched > wanted {
            let (_, cutoff, _) =
                ranked.select_nth_unstable_by(wanted - 1, |a, b| a.1.total_cmp(&b.1));
            let cutoff = cutoff.1;
            ranked.retain(|(_, distance)| distance.total_cmp(&cutoff).is_le());
            // If no row fell below the cutoff, the next candidate could tie.
            if ranked.len() == fetched
                && fetched >= shortlist
                && (fetched as u64) < self.selected_rows().max_len().unwrap_or(0)
            {
                if !walk.cut && shortlist < tie_bound {
                    return Ok(DenseRefinement::Expand((shortlist * 2).min(tie_bound)));
                }
                telemetry.dense_tie_bound_hits += 1;
            }
        }
        Ok(DenseRefinement::Rows(ranked))
    }

    async fn scan_candidates(
        &self,
        admitted: impl Iterator<Item = u64>,
        score_only: Option<&RowAddrMask>,
        tie_bound: usize,
        key: arrow_array::ArrayRef,
        metric: lance_linalg::distance::DistanceType,
        sparse_start: Instant,
    ) -> Result<SparseScores> {
        // A sparse Lance scan delivers batches in order. On fragmented tables
        // let other fragments progress while one stream waits for its next
        // batch. Keep each fragment in one scan and share the decode budget.
        let manifest = self.dataset.manifest();
        let threads = lance_core::utils::tokio::get_num_compute_intensive_cpus();
        let count = admitted.size_hint().0;
        // A long unindexed tail decodes a batch ahead on every thread.
        let _turn = if count > tie_bound {
            Some(self.scan_turn().await?)
        } else {
            None
        };
        let width = if manifest.uses_stable_row_ids() || count > tie_bound {
            1
        } else {
            (count.min(manifest.fragments.len()) / BATCH).clamp(1, threads.min(4))
        };
        let mut masks = vec![RowAddrTreeMap::new(); width];
        for id in admitted {
            let fragment = lance_core::utils::address::RowAddress::from(id).fragment_id();
            masks[fragment as usize % width].insert(id);
        }
        let streams = futures::future::try_join_all(masks.into_iter().map(|mask| async move {
            let mut scan = self.dataset.scan();
            scan.project(&["vector"]).map_err(|_| PublicationInvalid)?;
            scan.with_row_id()
                .with_row_id_prefilter(RowAddrMask::from_allowed(mask))
                .batch_size(BATCH)
                .batch_readahead(threads / width)
                .try_into_stream()
                .await
                .map_err(|_| StorageUnavailable)
        }))
        .await?;
        self.score_batches(
            futures::stream::select_all(streams).map_err(|_| StorageUnavailable),
            score_only,
            key,
            metric,
            sparse_start,
            None,
        )
        .await
    }

    async fn score_batches(
        &self,
        batches: impl futures::Stream<Item = Result<RecordBatch>> + Unpin,
        score_only: Option<&RowAddrMask>,
        key: arrow_array::ArrayRef,
        metric: lance_linalg::distance::DistanceType,
        sparse_start: Instant,
        replay: Option<Arc<filtered_vectors::Replay>>,
    ) -> Result<SparseScores> {
        // Only replay uses already resident batches. Share compute threads
        // with active and queued requests. Keep decoded scans at two batches.
        let width = if replay.is_some() {
            let demand = self
                .current
                .execution_slot
                .as_ref()
                .map_or(1, |s| s.demand());
            (lance_core::utils::tokio::get_num_compute_intensive_cpus() / demand)
                .clamp(1, MAX_SPARSE_WORKERS)
        } else {
            2
        };
        let mut read_us = 0;
        let mut batches = batches
            .map_ok(|batch| {
                read_us = micros(sparse_start.elapsed());
                let key = key.clone();
                let pin = replay.clone();
                async move {
                    let batch = if let Some(mask) = score_only {
                        let keep = arrow_array::BooleanArray::from_iter(
                            ids(&batch)?
                                .values()
                                .iter()
                                .map(|&id| Some(mask.selected(id))),
                        );
                        lance::deps::datafusion::arrow::compute::filter_record_batch(&batch, &keep)
                            .map_err(|_| StorageUnavailable)?
                    } else {
                        batch
                    };
                    let start = Instant::now();
                    let (rows, distances) = if let Some(pin) = pin {
                        // Replay is pure CPU work. Keep the claim in the
                        // work item even if the request is cancelled.
                        lance_core::utils::tokio::spawn_cpu(move || {
                            let _pin = pin;
                            let vectors = column::<arrow_array::FixedSizeListArray>(
                                &batch,
                                "vector",
                                SearchResultInvalid,
                            )?;
                            if vectors.null_count() != 0 {
                                return Err(SearchResultInvalid);
                            }
                            let distances = metric
                                .batch(key.as_ref(), vectors)
                                .map_err(|_| StorageUnavailable)?;
                            Ok((ids(&batch)?.clone(), distances))
                        })
                        .await?
                    } else {
                        let batch = lance_index::vector::flat::compute_distance(
                            key, metric, "vector", batch,
                        )
                        .await
                        .map_err(|_| StorageUnavailable)?;
                        let distances =
                            column::<Float32Array>(&batch, "_distance", SearchResultInvalid)?;
                        (ids(&batch)?.clone(), distances.clone())
                    };
                    Ok((rows, distances, micros(start.elapsed())))
                }
            })
            .try_buffered(width);
        let mut ranked = Vec::new();
        let mut score_us = 0;
        while let Some((row_ids, distances, elapsed)) = batches.try_next().await? {
            score_us += elapsed;
            ranked.extend(
                row_ids
                    .values()
                    .iter()
                    .copied()
                    .zip(distances.values().iter().copied()),
            );
        }
        drop(batches);
        Ok(SparseScores {
            rows: ranked,
            read_us,
            score_us,
        })
    }

    pub(super) async fn dense_lane(
        &self,
        mut rows: Vec<(u64, f32)>,
        wanted: usize,
        page: Option<DensePage<'_>>,
    ) -> Result<DenseLane> {
        // Refinement kept every exact cutoff tie. Only a tie spanning
        // the window (or the standalone page cutoff) needs roots ahead of
        // fusion or hydration.
        let deferred_source = match page {
            Some(DensePage {
                key_source: Some(source),
                rescore: Rescore::Hybrid,
                ..
            }) if rows.len() == wanted => Some(source),
            Some(DensePage {
                key_source: Some(source),
                defer_standalone: Some(cutoff),
                ..
            }) if rows.len() == wanted => {
                rows.sort_unstable_by(|a, b| a.1.total_cmp(&b.1));
                let cutoff_clear =
                    rows.len() <= cutoff || rows[cutoff - 1].1.total_cmp(&rows[cutoff].1).is_lt();
                cutoff_clear.then_some(source)
            }
            _ => None,
        };
        if let Some(source) = deferred_source {
            self.authorization()?;
            for &(id, distance) in &rows {
                if !self.selected_rows().selected(id) {
                    return Err(AuthorizationUnavailable);
                }
                if !distance.is_finite() {
                    return Err(StorageUnavailable);
                }
            }
            return Ok(DenseLane::Deferred(source.to_owned(), rows));
        }
        self.dense_keys(rows, wanted, page.and_then(|p| p.key_source))
            .await
            .map(DenseLane::Keys)
    }

    /// Keep the full recall window, including cutoff ties, even when only
    /// the page needs record IDs. In a one-record layout each root is unique.
    pub(super) async fn dense_keys(
        &self,
        mut ranked: Vec<(u64, f32)>,
        wanted: usize,
        single_source: Option<&str>,
    ) -> Result<Vec<Candidate>> {
        ranked.sort_unstable_by_key(|r| r.0);
        let selected: Vec<_> = ranked.iter().map(|r| r.0).collect();
        let columns: &[&str] = match single_source {
            Some(_) => &["root_id"],
            None => &["source_id", "root_id", "record_id"],
        };
        let keys = self
            .rows_by_id(&selected, columns, PublicationInvalid)
            .await?;
        if ids(&keys)?.values().as_ref() != selected.as_slice() {
            return Err(SearchResultInvalid);
        }
        let scores = Float32Array::from_iter_values(ranked.into_iter().map(|r| r.1));
        Self::scored_lane_rows(
            &keys,
            &scores,
            true,
            self.selected_rows(),
            wanted,
            single_source,
        )
    }

    /// Lance's flat KNN applies an external mask after reading the vectors.
    /// Take the whole selection up to the tie expansion bound. Scoring all
    /// its rows together resolves cutoff ties without another scan.
    async fn take_dense_rows(&self, query: &[f32], wanted: usize) -> Result<Vec<Candidate>> {
        let selected = self.selected_rows();
        let rows: Vec<_> = selected
            .iter_addrs()
            .ok_or(AuthorizationUnavailable)?
            .map(u64::from)
            .collect();
        if rows.iter().any(|id| !self.rows.eligible().selected(*id)) {
            return Err(AuthorizationUnavailable);
        }
        let batch = self
            .rows_by_id(
                &rows,
                &["vector", "source_id", "root_id", "record_id"],
                PublicationInvalid,
            )
            .await?;
        let vectors =
            column::<arrow_array::FixedSizeListArray>(&batch, "vector", SearchResultInvalid)?;
        let ids = ids(&batch)?;
        if ids.null_count() != 0 || ids.values().as_ref() != rows || vectors.null_count() != 0 {
            return Err(SearchResultInvalid);
        }
        let settings = self.published().settings();
        let key = embedding::query_array(query, settings.dense_element);
        let distances = embedding::distance_type(settings.dense_metric)
            .batch(key.as_ref(), vectors)
            .map_err(|_| StorageUnavailable)?;
        Self::scored_lane_rows(&batch, &distances, true, selected, wanted, None)
    }

    /// The nearest rows by Lance's own search, and whether the vector index
    /// found them: a short answer from the index is redone as an exact scan.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn native_dense_rows(
        &self,
        column: &str,
        query: &dyn Array,
        wanted: usize,
        k: usize,
        mut use_index: bool,
        nprobes: usize,
        telemetry: &mut Telemetry,
    ) -> Result<(Vec<Candidate>, bool)> {
        let bound = k * RESCORE_MAXIMUM;
        let pool = k * RESCORE_INITIAL;
        let eligible = usize::try_from(self.selected_rows().max_len().unwrap_or(0))
            .map_err(|_| StorageUnavailable)?;
        // Preserve k*refine for non-tied ANN queries. At k=75 this is
        // 100*3=300, exactly the previous 75*4=300 refinement pool.
        let next_divisor = |n: usize, pool: usize| {
            ((n + 1)..=pool)
                .find(|v| pool.is_multiple_of(*v))
                .unwrap_or(pool)
        };
        let mut requested = if use_index {
            next_divisor(wanted, pool)
        } else {
            wanted + 1
        }
        .min(eligible);
        // A request of several queries claims what a scan holds while it runs: its
        // queries run one after the other. Lance's index search scans the rows no
        // index answers for flat, too.
        let attribute = (column != "vector").then_some(column);
        let (batch_rows, holds) = self.flat_scan(attribute)?;
        let _turn = self.scan_turn().await?;
        let _flat = match self.current.response_claim {
            Some(_) => Some(self.namespace.budget.try_claim(holds).ok_or(Busy)?),
            None => None,
        };
        // A short index result may have brought us here for a flat retry.
        if let Some(lane) = observed_dense(telemetry) {
            if lane.route != VectorRoute::ExactRequested {
                lane.route = VectorRoute::ExactFallback;
            }
            lane.filter = SearchFilter::SelectedRows;
        }
        // A filtered withdrawal check already read the selected rows' keys.
        // Take their vectors directly, even on the first request, instead
        // of opening the root index again for the exclusion predicate.
        if !use_index
            && column == "vector"
            && (self.generation_state == GenerationState::WarmReady || self.rows.request_only())
            && self.current.filter.is_some()
            && eligible <= bound
            && let Some(query) = query.as_any().downcast_ref::<Float32Array>()
        {
            let rows = self.take_dense_rows(query.values(), wanted).await?;
            telemetry.dense_candidates_fetched += eligible as u64;
            return Ok((rows, false));
        }
        loop {
            let mut scan = self.dataset.scan();
            scan.project(&["source_id", "root_id", "record_id"])
                .map_err(|_| PublicationInvalid)?;
            scan.filter(&self.request_predicate()?)
                .map_err(|_| AuthorizationUnavailable)?
                .prefilter(true)
                .with_row_id();
            if let Some(mask) = self.required_mask() {
                scan.with_row_id_prefilter(mask.clone());
                if !use_index
                    && let Some(fragments) = masked_fragments(self.dataset.manifest(), mask, bound)
                {
                    scan.with_fragments(fragments);
                }
            }
            scan.batch_size(batch_rows);
            scan.batch_readahead(FLAT_READAHEAD);
            scan.nearest(column, query, requested)
                .map_err(|_| EmbeddingInvalid)?
                .use_index(use_index);
            scan.distance_metric(embedding::distance_type(
                self.published().settings().dense_metric,
            ));
            scan.nprobes(nprobes)
                .refine(u32::try_from((pool / requested).max(1)).map_err(|_| InvalidArgument)?);
            #[cfg(test)]
            if !use_index && self.test_hooks.flat_plan.lock().unwrap().is_some() {
                use lance::io::exec::filtered_read::FilteredReadExec;
                use std::fmt::Write as _;
                let mut plan = scan.analyze_plan().await.map_err(|_| StorageUnavailable)?;
                let mut nodes = vec![scan.create_plan().await.map_err(|_| StorageUnavailable)?];
                while let Some(node) = nodes.pop() {
                    if let Some(read) = node.downcast_ref::<FilteredReadExec>() {
                        let options = read.options();
                        let (threads, rows) = (options.threading_mode, options.batch_size);
                        let _ = write!(plan, "\nflat read: {threads:?} batch_size={rows:?}");
                    }
                    nodes.extend(node.children().into_iter().cloned());
                }
                *self.test_hooks.flat_plan.lock().unwrap() = Some(plan);
            }
            if let Some(lane) = observed_dense(telemetry) {
                lane.filter = if self.required_mask().is_some() {
                    SearchFilter::SqlAndRowMask
                } else {
                    SearchFilter::Sql
                };
            }
            let batch = if use_index && let Some(lane) = observed_dense(telemetry) {
                super::filtered_vectors::observed_scan(&scan, batch_rows, lane).await
            } else if !use_index
                && column == "vector"
                && self.generation_state == GenerationState::WarmReady
                && matches!(self.current.filter, Some(FilterSelection::Sql { .. }))
            {
                self.filtered_vectors(&scan, batch_rows, eligible).await
            } else {
                scan.try_into_batch().await
            }
            .map_err(|_| StorageUnavailable)?;
            let mut rows = Self::lane_rows(&batch, "_distance", true, self.selected_rows())?;
            telemetry.dense_candidates_fetched += rows.len() as u64;
            if rows.len() < wanted && use_index {
                if let Some(lane) = observed_dense(telemetry) {
                    lane.route = VectorRoute::ExactFallback;
                }
                use_index = false;
                requested = (wanted + 1).min(eligible);
                continue;
            }
            let unresolved = rows.len() == requested
                && rows.len() > wanted
                && rows.len() < eligible
                && rows[wanted - 1]
                    .score
                    .total_cmp(&rows[rows.len() - 1].score)
                    .is_eq();
            if !unresolved || requested == bound {
                telemetry.dense_tie_bound_hits += u64::from(unresolved);
                rows.truncate(wanted);
                // The index may have given up on the way: report the scan that answered.
                return Ok((rows, use_index));
            }
            if let Some(lane) = observed_dense(telemetry) {
                lane.widened = true;
            }
            requested = if use_index && requested < pool {
                next_divisor(requested, pool)
            } else if !use_index
                && self.generation_state == GenerationState::WarmReady
                && rows[0].score.total_cmp(&rows[wanted - 1].score).is_eq()
            {
                // Every distance tied. Skip a full scan only after prewarming:
                // a wider retry can otherwise fetch extra pages of keys.
                requested * 4
            } else {
                requested * 2
            }
            .min(bound)
            .min(eligible);
        }
    }

    /// The rows to rescore, how many the index was asked for, whether it
    /// found any, and whether the earlier stop of [`PartitionMap::widened`]
    /// cut the probe walk of a segment short: the `shortlist` approximately
    /// nearest, or the deepest pool when the rows that a filter leaves are
    /// [`flat`].
    pub(super) async fn candidates(
        &self,
        vector: &[f32],
        k: usize,
        plan: &ProbePlan,
    ) -> Result<(Vec<u64>, usize, bool, ProbeWalk)> {
        let shortlist = plan.shortlist;
        let deepest =
            if self.current.filter.is_some() && self.published().settings().dense_rq_bits == 1 {
                k * RESCORE_MAXIMUM
            } else {
                shortlist
            };
        let indexes = &self.generation.publication.indexes;
        let metric = self.published().settings().dense_metric;
        let RowSelection::Complete {
            admission,
            maps_enabled: true,
        } = &self.rows
        else {
            return Err(PartitionMapUnavailable);
        };
        let maps = admission.maps.as_deref().ok_or(PartitionMapUnavailable)?;
        let roots = self.generation.roots().ok_or(PartitionMapUnavailable)?;
        // Binding the admission checked segment UUIDs and partition counts
        // in publication order. Keep that alignment when skipping work.
        // Keep offsets in the lazy stream so its closures do not borrow
        // segment arguments across polls of the spawned request.
        let segments = (0..indexes.len()).filter(|&i| indexes[i].name == Layout::VECTOR_INDEX);
        if roots.len() != maps.len()
            || segments.clone().count() != maps.len()
            || maps
                .iter()
                .zip(roots.iter())
                .any(|(map, index)| map.admitted.len() != index.total_partitions())
        {
            return Err(PartitionMapUnavailable);
        }
        let mut candidates =
            Vec::<(u64, f32)>::with_capacity(deepest.saturating_mul(maps.len().min(8)).min(9_600));
        // Check the physical grant and every stored code, including codes
        // left behind by partial maintenance, before omitting the grant mask.
        let all_admitted = self.unrestricted()
            && self.published().settings().dense_rq_bits == 1
            && segments
                .clone()
                .all(|i| indexes[i].fragment_bitmap.is_some())
            && maps
                .iter()
                .zip(roots.iter())
                .all(|(map, root)| map.all_codes_admitted(root.num_rows()));
        let width = segment_width(
            lance_core::utils::tokio::get_num_compute_intensive_cpus(),
            maps.len(),
            all_admitted && self.generation_state == GenerationState::WarmReady,
            self.current.copy_claim.as_deref(),
            PreparationReservation::worker_count(&self.namespace.config),
        );
        let prefilter =
            vector_prefilter(&self.dataset, indexes, self.selected_rows(), all_admitted);
        let key = embedding::query_array(vector, self.published().settings().dense_element);
        // Cosine partitions are those of the normalized query; the other
        // metrics keep the length that they measure.
        let key = if metric == fyrr_core::config::DenseMetric::Cosine {
            lance_linalg::kernels::normalize_arrow(key.as_ref())
                .map_err(|_| EmbeddingInvalid)?
                .0
        } else {
            key
        };
        let nprobes = self.namespace.config.vector_nprobes();
        let widening = self.namespace.config.reader.probe_widening;
        let tasks = scoring_tasks(
            width,
            maps,
            nprobes,
            self.published().settings().dense_rq_bits,
        );
        let metrics = Arc::new(DenseSearchMetrics::new());
        let roots_before = roots.mirror.counters();
        let share = roots.len() > 1
            && *roots.same_routing.get_or_init(|| {
                crate::routing::same_routing(
                    roots
                        .iter()
                        .map(|root| (root.metric_type(), root.ivf_model().centroids_array())),
                )
            });
        // Only change the walk over a single, fully admitted routing model.
        // Keep the original shortlist budget and scoring parallelism.
        let automatic = plan.automatic_probes
            && all_admitted
            && (share || roots.len() == 1)
            && roots[0].total_partitions() > nprobes
            && admission.unindexed.iter().next().is_none();
        let cosine_routing = automatic
            || (self.current.filter.is_none()
                && self.namespace.config.vector_search().cosine_routing);
        let mut ranking = None;
        let mut walk = ProbeWalk::default();
        // Only a physical row address identifies its fragment. Keep the
        // original plan and the unindexed tail even if no segment survives.
        let active_segments: Vec<((usize, i32), usize)> = tasks
            .enumerate()
            .zip(segments)
            .filter(|((i, _), segment)| {
                self.current.filter.is_none()
                    || maps[*i].foreign
                    || lance::index::prefilter::prefilter_may_match_segment(
                        self.selected_rows(),
                        None,
                        indexes[*segment].fragment_bitmap.as_ref(),
                        !self.dataset.manifest().uses_stable_row_ids(),
                    )
            })
            .collect();
        let active_indices: Vec<usize> = active_segments.iter().map(|&(_, seg)| seg).collect();
        let disjoint = active_segments.iter().all(|&((i, _), _)| !maps[i].foreign)
            && segments_disjoint(
                self.dataset.manifest().uses_stable_row_ids(),
                indexes,
                &active_indices,
            );
        let initial_prefix = (nprobes + nprobes / 4).max(128);
        let searches =
            active_segments
                .into_iter()
                .map(|((map_no, scoring_tasks), segment)| -> Result<_> {
                    let map = &maps[map_no];
                    let index = &roots[map_no];
                    let query = Query {
                        column: "vector".into(),
                        key: key.clone(),
                        k: deepest,
                        lower_bound: None,
                        upper_bound: None,
                        minimum_nprobes: map.admitted.len(),
                        maximum_nprobes: Some(map.admitted.len()),
                        search_effort: 0.5,
                        ef: None,
                        refine_factor: None,
                        metric_type: None,
                        use_index: true,
                        query_parallelism: scoring_tasks,
                        dist_q_c: 0.0,
                        approx_mode: ApproxMode::default(),
                        rq_graph_scoring: Default::default(),
                    };
                    // Share only the unfiltered order. Each segment still walks it
                    // with its own admitted counts, probe target and prefilter.
                    let order = if share && let Some(order) = &mut ranking {
                        order
                    } else {
                        let cache =
                            (share || roots.len() == 1).then(|| crate::routing::CentroidCache {
                                budget: roots.centroid_budget.get().copied().unwrap_or_default(),
                                pool: Some(&self.namespace.budget),
                                cached: &roots.centroids,
                            });
                        ranking.insert(partition_order(
                            index.as_ref(),
                            &query,
                            cosine_routing,
                            cache,
                            initial_prefix,
                        )?)
                    };
                    let nprobes = if automatic && order.separated() {
                        192
                    } else {
                        nprobes
                    };
                    // A request filter keeps its own probe target and cost model.
                    let widened = match self.current.filter {
                        None => map.widened(nprobes, shortlist, widening),
                        Some(_) => None,
                    };
                    let (selected, selected_distances, segment_cut) = order.take_probes(
                        &map.admitted,
                        nprobes,
                        plan.target(map, nprobes),
                        widened,
                    );
                    walk.searched |= !selected.is_empty();
                    walk.cut |= segment_cut;
                    walk.widened |= selected.len() > nprobes;
                    let count = selected.len();
                    let index = index.clone();
                    let metrics = Arc::clone(&metrics);
                    // A segment whose files hold rows another segment answers for admits only its own
                    // fragments, so that those rows take no place in its candidates.
                    let prefilter = if map.foreign {
                        match indexes[segment].fragment_bitmap.as_ref() {
                            Some(coverage) => {
                                let mut own = RowAddrTreeMap::new();
                                for fragment in coverage {
                                    own.insert_fragment(fragment);
                                }
                                Arc::new(DatasetPreFilter::new(
                                    self.dataset.clone(),
                                    indexes.as_ref(),
                                    Some(Box::new(RowAdmission(Arc::new(
                                        self.selected_rows()
                                            .as_ref()
                                            .clone()
                                            .intersect(RowAddrMask::from_allowed(own)),
                                    )))),
                                ))
                            }
                            None => prefilter.clone(),
                        }
                    } else {
                        prefilter.clone()
                    };
                    Ok(async move {
                        let batches = index
                            .search_partitions(
                                query,
                                Arc::new(UInt32Array::from(selected)),
                                Arc::new(Float32Array::from(selected_distances)),
                                0,
                                count,
                                prefilter,
                                None,
                                metrics,
                            )
                            .await
                            .map_err(|_| StorageUnavailable)?;
                        crate::metrics::add(&crate::metrics::DENSE_PARTITIONS, &[], count as i64);
                        Ok(batches.map_err(|_| StorageUnavailable))
                    })
                });
        // Start another segment as soon as any search finishes. We merge by
        // minimum distance per row, then shortlist by (distance, row id).
        let mut batches = futures::stream::iter(searches)
            .try_buffer_unordered(width)
            .try_flatten();
        let selected = membership(self.selected_rows());
        let drain_result: Result<()> = async {
            while let Some(batch) = batches.try_next().await? {
                let row_ids = ids(&batch)?;
                let distance = column::<Float32Array>(&batch, "_distance", IndexRowsInvalid)?;
                for (&id, &d) in row_ids.values().iter().zip(distance.values().iter()) {
                    if !selected(id) {
                        return Err(AuthorizationUnavailable);
                    }
                    candidates.push((id, d));
                }
            }
            Ok(())
        }
        .await;
        // Pure Lance `index_cache` hits (`read_iops == 0`) always attribute 0
        // even under concurrent misses; overlapping cold misses on the same
        // generation share `roots.mirror`'s window until Lance exposes
        // `VectorIndex::with_object_store()` preserving `QueryScratchPool`.
        if metrics.read_iops() > 0 {
            let delta = roots.mirror.counters().saturating_sub(roots_before);
            self.mirror.add_request_counters(delta);
        }
        drain_result?;
        drop(batches);
        if !disjoint {
            dedup_min_distance(&mut candidates);
        }
        let (mut ranked, mut pool) = shortlisted(candidates, k, shortlist, deepest);
        if ranked.len() == pool && admission.unindexed.iter().next().is_none() {
            // Only a fully admitted, untuned standalone page can discard the
            // wider ranking window. A retry restores it with Rescore::Fixed.
            let page = plan.rescore == Rescore::TopTen && plan.automatic_probes && all_admitted;
            pool = rescore_prefix(
                &mut ranked,
                if page { PAGE_LEN } else { k },
                self.published().embedding().dimensions,
                plan.refinement(all_admitted),
            );
            walk.page_only = page && pool < shortlist;
            // On a small cold table the full window reads most or all of
            // the rows together. Dropping rows can split a single read into
            // dozens of requests. Keep that read and score only the prefix.
            if plan.rescore == Rescore::TopTen
                && pool < shortlist
                && self.generation_state != GenerationState::WarmReady
                && self.manifest.stats.rows <= 2 * shortlist as u64
            {
                walk.score_only = Some(RowAddrMask::from_allowed(
                    ranked[..pool].iter().map(|row| row.0).collect(),
                ));
            } else {
                ranked.truncate(pool);
            }
        }
        let found = !ranked.is_empty();
        let result = ranked.into_iter().map(|(id, _)| id).collect();
        Ok((result, pool, found, walk))
    }
}
