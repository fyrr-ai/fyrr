//! Complete-union scoring, document grouping and value caps.
use crate::error::*;
use fyrr_core::config::RetrievalConfig;
use fyrr_core::http_api::QueryRequest;
use fyrr_core::mcp::{Fusion, OutputMode};
use std::collections::{BTreeMap, BTreeSet};

/// Dense candidates of a query: what a request `limit` may ask for.
pub(crate) const DENSE_CANDIDATES: usize = fyrr_core::limits::mcp::MAX_SEARCH_LIMIT as usize;
/// Lexical candidates of a query for L2 normalization or multi-record/capped namespaces.
pub(crate) const LEXICAL_CANDIDATES: usize = 200;
/// Minimum per-lane candidate pool for hybrid reciprocal rank fusion.
pub(crate) const RRF_MIN_CANDIDATES: usize = 50;
/// Rows rescored at first, per dense candidate.
pub(crate) const RESCORE_INITIAL: usize = 4;
/// Rows rescored at most, per dense candidate.
pub(crate) const RESCORE_MAXIMUM: usize = fyrr_core::config::MAX_RESCORE_FACTOR;
/// The rows a search rescores: the deepest pool a tie expands to.
pub(crate) const RESCORED_ROWS: u64 = (DENSE_CANDIDATES * RESCORE_MAXIMUM) as u64;

/// Effective hybrid fusion mode for one query.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HybridMode {
    L2,
    Rrf { rank_constant: u32 },
}

impl HybridMode {
    pub(crate) fn from_config(retrieval: &RetrievalConfig) -> Self {
        match retrieval.fusion {
            fyrr_core::config::HybridFusion::L2 => Self::L2,
            fyrr_core::config::HybridFusion::Rrf => Self::Rrf {
                rank_constant: retrieval.rrf_rank_constant,
            },
        }
    }

    /// Per-lane `(dense_k, lexical_k)` candidate depths for a hybrid query.
    /// L2 normalization requires the full 75/200 windows; RRF only needs
    /// `max(depth, RRF_MIN_CANDIDATES)` when every row maps 1:1 to a document
    /// and no hard value cap can drop hits.
    pub(crate) fn candidate_limits(
        self,
        depth: usize,
        one_per_doc_uncapped: bool,
    ) -> (usize, usize) {
        match self {
            Self::L2 => (DENSE_CANDIDATES, LEXICAL_CANDIDATES),
            Self::Rrf { .. } if one_per_doc_uncapped => (
                depth.clamp(RRF_MIN_CANDIDATES, DENSE_CANDIDATES),
                depth.clamp(RRF_MIN_CANDIDATES, LEXICAL_CANDIDATES),
            ),
            Self::Rrf { .. } => (DENSE_CANDIDATES, LEXICAL_CANDIDATES),
        }
    }
}

/// An authorized lane row. A hybrid scan can defer its logical keys (`K = ()`)
/// until the weighted scores have determined which rows can reach the page.
#[derive(Debug, Clone)]
pub(crate) struct Candidate<K = String> {
    pub row_id: u64,
    pub source: K,
    pub root: K,
    /// A one-record document page may defer the record ID until hydration.
    pub record: Option<String>,
    pub score: f64,
    /// The raw lexical score and vector distance, kept for `fields.scores`.
    pub lexical: Option<f64>,
    pub distance: Option<f64>,
}
pub(crate) type Key<'a> = (&'a str, &'a str, Option<&'a str>);

impl Candidate {
    fn key(&self) -> Key<'_> {
        (&self.source, &self.root, self.record.as_deref())
    }
}
/// The row ids of the lanes' candidates, each once, in ascending order.
pub(crate) fn lane_row_ids(lanes: [&[Candidate]; 2]) -> Vec<u64> {
    lanes
        .into_iter()
        .flatten()
        .map(|row| row.row_id)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect()
}
/// The rows best first, ties by key; a nonfinite score is refused.
pub(crate) fn sorted(mut rows: Vec<Candidate>) -> Result<Vec<Candidate>> {
    if rows.iter().any(|r| !r.score.is_finite()) {
        return Err(StorageUnavailable);
    }
    rows.sort_by(|a, b| b.score.total_cmp(&a.score).then(a.key().cmp(&b.key())));
    Ok(rows)
}
/// A lane's rows `sorted`, with the best row of each record: a lane may hold a
/// record more than once. Rows that are already one per record need `sorted` only.
fn ranked(rows: Vec<Candidate>) -> Result<Vec<Candidate>> {
    Ok(first_of_each(sorted(rows)?, Candidate::key))
}
/// The first row of each `unit`, in the order of `rows`.
fn first_of_each(mut rows: Vec<Candidate>, unit: impl Fn(&Candidate) -> Key<'_>) -> Vec<Candidate> {
    let mut seen = BTreeSet::new();
    // The units borrow the rows: mark the rows to keep first, then keep them.
    let keep: Vec<bool> = rows.iter().map(|row| seen.insert(unit(row))).collect();
    drop(seen);
    let mut keep = keep.into_iter();
    rows.retain(|_| keep.next().unwrap_or(false));
    rows
}
/// Fit on the whole lane even when only a page needs document keys.
#[derive(Debug)]
pub(crate) struct Normalization {
    mean: f64,
    std: f64,
}
impl Normalization {
    pub(crate) fn fit(scores: impl ExactSizeIterator<Item = f64> + Clone) -> Self {
        let count = scores.len().max(1) as f64;
        let mean = scores.clone().sum::<f64>() / count;
        let std = (scores.map(|s| (s - mean).powi(2)).sum::<f64>() / count).sqrt();
        Self { mean, std }
    }

    pub(crate) fn apply(&self, score: f64) -> f64 {
        if self.std == 0.0 {
            0.5
        } else {
            1.0 / (1.0 + (-((score - self.mean) / self.std).clamp(-60.0, 60.0)).exp())
        }
    }
}
fn normalize<K>(rows: &mut [Candidate<K>]) {
    let normalization = Normalization::fit(rows.iter().map(|r| r.score));
    for row in rows {
        row.score = normalization.apply(row.score);
    }
}

/// Give each nonempty ranked lane unit L2 norm before weighting.
fn unit_length<K>(rows: &mut [Candidate<K>], floor: f64) {
    // Equal scores contribute 1/sqrt(n), independent of the common BM25
    // value. Summing their squares would introduce rounding drift on refresh.
    if rows[0].score == rows[rows.len() - 1].score {
        let tied = 1.0 / (rows.len() as f64).sqrt();
        for row in rows {
            row.score = tied;
        }
        return;
    }
    let norm = rows
        .iter()
        .map(|r| (r.score - floor).powi(2))
        .sum::<f64>()
        .sqrt();
    for row in rows {
        row.score = (row.score - floor) / norm;
    }
}

fn normalize_lanes<D, K>(dense: &mut [Candidate<D>], lexical: &mut [Candidate<K>], weight: f64) {
    // Only a full dense shortlist has a cutoff for omitted neighbors.
    // Keep single-lane scoring, including lexical fallback, unchanged.
    if dense.len() != DENSE_CANDIDATES || lexical.is_empty() || weight == 0.0 || weight == 1.0 {
        normalize(dense);
        normalize(lexical);
        return;
    }
    // BM25 has a natural zero. Distance contributes the improvement over
    // the last neighbor. A sigmoid would flatten the gaps at the top and
    // reward an ordinary hit in both lists over a strong one in just one.
    unit_length(dense, dense[DENSE_CANDIDATES - 1].score);
    unit_length(lexical, 0.0);
    // One scale for both lanes keeps their ratio and the unit range for boosts.
    let peak = dense[0].score.max(lexical[0].score);
    for row in dense {
        row.score /= peak;
    }
    for row in lexical {
        row.score /= peak;
    }
}

/// Keep the raw scores for the hit before normalizing both complete lanes.
fn prepare_lanes<D, K>(
    dense: &mut [Candidate<D>],
    lexical: &mut [Candidate<K>],
    weight: f64,
    mode: HybridMode,
) {
    match mode {
        HybridMode::L2 => {
            for row in &mut *dense {
                row.distance = Some(-row.score);
            }
            for row in &mut *lexical {
                row.lexical = Some(row.score);
            }
            normalize_lanes(dense, lexical, weight);
        }
        HybridMode::Rrf { rank_constant } => {
            let constant = f64::from(rank_constant);
            let top = constant + 1.0;
            for (rank, row) in dense.iter_mut().enumerate() {
                row.distance = Some(-row.score);
                row.score = top / (constant + (rank + 1) as f64);
            }
            for (rank, row) in lexical.iter_mut().enumerate() {
                row.lexical = Some(row.score);
                row.score = top / (constant + (rank + 1) as f64);
            }
        }
    }
}

type UnkeyedRows = Vec<Candidate<()>>;

fn unkeyed(rows: Vec<(u64, f32)>, sign: f64) -> UnkeyedRows {
    rows.into_iter()
        .map(|(row_id, score)| Candidate {
            row_id,
            source: (),
            root: (),
            record: None,
            score: sign * f64::from(score),
            lexical: None,
            distance: None,
        })
        .collect()
}

/// Refinement may return distances in any order. Equal distances are
/// interchangeable for normalization once the lane cutoff is resolved.
pub(crate) fn dense_scores(rows: Vec<(u64, f32)>) -> UnkeyedRows {
    let mut dense = unkeyed(rows, -1.0);
    dense.sort_unstable_by(|a, b| b.score.total_cmp(&a.score));
    dense
}

/// A pinned row ID identifies a whole document here. Both lanes are
/// unique and ranked. Keep both complete windows through normalization.
pub(crate) fn hybrid_page<D>(
    mut dense: Vec<Candidate<D>>,
    lexical: Vec<(u64, f32)>,
    weight: f64,
    mode: HybridMode,
    limit: usize,
) -> Result<(Vec<Candidate<D>>, UnkeyedRows)> {
    let mut lexical = unkeyed(lexical, 1.0);
    prepare_lanes(&mut dense, &mut lexical, weight, mode);
    // As in compose, start each sum at positive zero even for a zero weight.
    for row in &mut dense {
        row.score = 0.0 + row.score * weight;
    }
    // Keep the dense row for every overlap. A single source cannot
    // change the ordering through the soft source cap.
    let mut by_id: BTreeMap<_, _> = dense.iter_mut().map(|row| (row.row_id, row)).collect();
    lexical.retain_mut(|row| {
        row.score = 0.0 + row.score * (1.0 - weight);
        if let Some(hit) = by_id.get_mut(&row.row_id) {
            hit.score += row.score;
            hit.lexical = row.lexical;
            return false;
        }
        true
    });
    let mut scores: Vec<_> = dense
        .iter()
        .map(|row| row.score)
        .chain(lexical.iter().map(|row| row.score))
        .collect();
    if scores.iter().any(|score| !score.is_finite()) {
        return Err(StorageUnavailable);
    }
    // Include every final-score tie for the stable key ordering.
    if scores.len() > limit {
        let cutoff = *scores
            .select_nth_unstable_by(limit - 1, |a, b| b.total_cmp(a))
            .1;
        dense.retain(|row| row.score.total_cmp(&cutoff).is_ge());
        lexical.retain(|row| row.score.total_cmp(&cutoff).is_ge());
    }
    Ok((dense, lexical))
}

/// What a request changes in the selection of hits. The default is today's:
/// the best record of each document.
#[derive(Debug, Default)]
pub(crate) struct Selection {
    /// Every record is a hit of its own, not only the best of its document.
    pub records: bool,
    /// The caps on the hits per value of an attribute.
    pub caps: Vec<ValueCap>,
}
/// At most `max` hits per value of one attribute; a row without a value is not
/// capped.
#[derive(Debug)]
pub(crate) struct ValueCap {
    pub max: usize,
    /// The value of each candidate row, by row id.
    pub values: BTreeMap<u64, String>,
}
impl Selection {
    /// The best row of each document, or with `records` every row, in the order of `rows`.
    fn group(&self, rows: Vec<Candidate>) -> Vec<Candidate> {
        if self.records {
            // The rows are one per record already: `ranked` made the lanes so,
            // and the union holds each record once.
            return rows;
        }
        first_of_each(rows, |row| (&row.source, &row.root, None))
    }
}
/// How many hits each value of each capped attribute has among those selected.
struct Tally<'a> {
    caps: &'a [ValueCap],
    counts: Vec<BTreeMap<&'a str, usize>>,
}
impl<'a> Tally<'a> {
    fn new(selection: &'a Selection) -> Self {
        Self {
            caps: &selection.caps,
            counts: vec![BTreeMap::new(); selection.caps.len()],
        }
    }
    /// Whether a value of the row already has its most hits.
    fn full(&self, row: &Candidate) -> bool {
        self.caps.iter().zip(&self.counts).any(|(cap, counts)| {
            cap.values
                .get(&row.row_id)
                .is_some_and(|value| counts.get(value.as_str()).copied().unwrap_or(0) >= cap.max)
        })
    }
    fn take(&mut self, row: &Candidate) {
        for (cap, counts) in self.caps.iter().zip(&mut self.counts) {
            if let Some(value) = cap.values.get(&row.row_id) {
                *counts.entry(value.as_str()).or_default() += 1;
            }
        }
    }
}
/// What a request's boosts add to the score of a row, by row id; a row it does
/// not name gets nothing.
pub(crate) type Bonus = BTreeMap<u64, f64>;
/// A single lane keeps its raw scores unless a boost needs a common scale.
pub(crate) fn lexical_only(
    lexical: Vec<Candidate>,
    limit: usize,
    bonus: &Bonus,
    selection: &Selection,
) -> Result<Vec<Candidate>> {
    let mut rows = ranked(lexical)?;
    for row in &mut rows {
        row.lexical = Some(row.score);
    }
    single_lane(rows, limit, bonus, selection)
}

pub(crate) fn dense_only(
    dense: Vec<Candidate>,
    limit: usize,
    bonus: &Bonus,
    selection: &Selection,
) -> Result<Vec<Candidate>> {
    let mut rows = ranked(dense)?;
    for row in &mut rows {
        row.distance = Some(-row.score);
    }
    single_lane(rows, limit, bonus, selection)
}

fn single_lane(
    mut rows: Vec<Candidate>,
    limit: usize,
    bonus: &Bonus,
    selection: &Selection,
) -> Result<Vec<Candidate>> {
    if bonus.values().any(|bonus| *bonus != 0.0) {
        // Count the bonus against a score between 0 and 1.
        normalize(&mut rows);
        for row in &mut rows {
            row.score += bonus.get(&row.row_id).copied().unwrap_or(0.0);
        }
        // `ranked` above left one row per record.
        rows = sorted(rows)?;
    }
    let mut tally = Tally::new(selection);
    let mut rows = selection.group(rows);
    // A cap is hard: a hit over it is dropped, and the next one takes its place.
    rows.retain(|row| {
        let keep = !tally.full(row);
        if keep {
            tally.take(row);
        }
        keep
    });
    rows.truncate(limit);
    Ok(rows)
}
pub(crate) fn compose(
    dense: Vec<Candidate>,
    lexical: Vec<Candidate>,
    limit: usize,
    retrieval: &RetrievalConfig,
    bonus: &Bonus,
    selection: &Selection,
) -> Result<Vec<Candidate>> {
    let mut dense = ranked(dense)?;
    let mut lexical = ranked(lexical)?;
    prepare_lanes(
        &mut dense,
        &mut lexical,
        retrieval.dense_weight,
        HybridMode::from_config(retrieval),
    );
    // Each record once: the lane and place of its first row, its fused score
    // and the raw scores of its lanes. The keys borrow the lanes, and the rows
    // move out of them after.
    let mut union = BTreeMap::new();
    for (lane, (rows, weight)) in [
        (&dense, retrieval.dense_weight),
        (&lexical, 1.0 - retrieval.dense_weight),
    ]
    .into_iter()
    .enumerate()
    {
        for (place, row) in rows.iter().enumerate() {
            let (_, _, score, lexical, distance) = union
                .entry(row.key())
                .or_insert((lane, place, 0.0, None, None));
            *score += row.score * weight;
            *lexical = lexical.or(row.lexical);
            *distance = distance.or(row.distance);
        }
    }
    let union: Vec<_> = union.into_values().collect();
    let mut lanes = [dense, lexical];
    let union = union
        .into_iter()
        .map(|(lane, place, score, lexical, distance)| {
            let row = &mut lanes[lane][place];
            Candidate {
                row_id: row.row_id,
                source: std::mem::take(&mut row.source),
                root: std::mem::take(&mut row.root),
                record: std::mem::take(&mut row.record),
                // The boosts weigh in the fused score, before the hits are picked.
                score: score + bonus.get(&row.row_id).copied().unwrap_or(0.0),
                lexical,
                distance,
            }
        })
        .collect();
    // The union holds one row per record.
    let rows = selection.group(sorted(union)?);
    let mut selected = Vec::new();
    let mut skipped = Vec::new();
    let mut tally = Tally::new(selection);
    let mut sources = BTreeMap::<&str, usize>::new();
    for (index, row) in rows.iter().enumerate() {
        if selected.len() == limit {
            break;
        }
        if tally.full(row) {
            continue;
        }
        let of_source = sources.entry(&row.source).or_default();
        if retrieval.source_cap != 0 && *of_source == retrieval.source_cap {
            skipped.push(index);
            continue;
        }
        *of_source += 1;
        tally.take(row);
        selected.push(index);
    }
    // The source cap spreads the head of the answer; it never shortens the answer.
    // A cap on a value does: a row over it is no hit.
    for index in skipped {
        if selected.len() == limit {
            break;
        }
        if tally.full(&rows[index]) {
            continue;
        }
        tally.take(&rows[index]);
        selected.push(index);
    }
    let mut rows: Vec<_> = rows.into_iter().map(Some).collect();
    Ok(selected
        .into_iter()
        .filter_map(|index| rows[index].take())
        .collect())
}

/// Reciprocal rank fusion of ranked lists of documents, one per sub-query: a
/// document scores the sum of `weight / (rank_constant + rank)`, rank counted
/// from 1, over the lists that hold it. Best first, ties by document key. A
/// hit is the candidate of the list that gave it most, with that list's index.
pub(crate) fn reciprocal_rank_fusion(
    lists: Vec<Vec<Candidate>>,
    fusion: &Fusion,
) -> Vec<(usize, Candidate)> {
    let constant = f64::from(fusion.rank_constant());
    // Per document: its score so far, and what its best list gave it.
    let mut fused: BTreeMap<(String, String), (f64, f64, usize, Candidate)> = BTreeMap::new();
    for (list, rows) in lists.into_iter().enumerate() {
        for (rank, row) in rows.into_iter().enumerate() {
            let part = fusion.weight(list) / (constant + (rank + 1) as f64);
            match fused.entry((row.source.clone(), row.root.clone())) {
                std::collections::btree_map::Entry::Vacant(entry) => {
                    entry.insert((part, part, list, row));
                }
                std::collections::btree_map::Entry::Occupied(mut entry) => {
                    let (total, best, from, hit) = entry.get_mut();
                    *total += part;
                    if part > *best {
                        (*best, *from) = (part, list);
                        *hit = row;
                    }
                }
            }
        }
    }
    let mut rows: Vec<_> = fused
        .into_values()
        .map(|(score, _, list, row)| (list, Candidate { score, ..row }))
        .collect();
    // The map holds documents in key order; the sort is stable.
    rows.sort_by(|a, b| b.1.score.total_cmp(&a.1.score));
    rows
}

#[cfg(test)]
mod tests;

/// The text of a record that holds the name, its excerpt and its lines with the name.
pub(crate) type CheckedText = (
    String,
    (fyrr_core::mcp::Excerpt, Vec<fyrr_core::mcp::IdentifierLine>),
);

/// A surviving hit carries the winning query's text policy through hydration.
pub(crate) struct SelectedHit<'a> {
    pub candidate: Candidate,
    pub defer_root: bool,
    pub identifier: Option<CheckedText>,
    pub query: &'a str,
    pub query_index: Option<u32>,
    pub output: OutputMode,
    pub excerpt_chars: u32,
}

pub(crate) fn select_hits<'q>(
    mut ranked: Vec<Vec<Candidate>>,
    queries: &[&'q str],
    args: &QueryRequest,
    output: OutputMode,
    k: usize,
    max_documents: usize,
) -> Vec<SelectedHit<'q>> {
    // `k` is the hits a query gives text to when `text_hits` says nothing.
    let hit = |query_index: usize, rank: usize, k: usize, candidate: Candidate| SelectedHit {
        candidate,
        defer_root: false,
        identifier: None,
        query: queries[query_index],
        query_index: (args.search.queries.is_some() || args.members.sub_queries.is_some()).then(
            || {
                let Ok(index) = u32::try_from(query_index) else {
                    unreachable!("validated query batch index");
                };
                index
            },
        ),
        output: if rank < args.search.text_hits.map_or(k, |count| count as usize) {
            output
        } else {
            OutputMode::Metadata
        },
        excerpt_chars: args
            .search
            .excerpt_chars
            .unwrap_or(fyrr_core::limits::mcp::EXCERPT_CODEPOINTS),
    };
    if let Some(fusion) = &args.members.fusion
        && (args.search.queries.is_some() || args.members.sub_queries.is_some())
    {
        // Extra candidates kept for the reranker must not contribute
        // to fusion past the limit of their own sub-query.
        if let Some(subs) = &args.members.sub_queries {
            for (rows, sub) in ranked.iter_mut().zip(subs) {
                rows.truncate(sub.limit as usize);
            }
        }
        return reciprocal_rank_fusion(ranked, fusion)
            .into_iter()
            .take(k.min(max_documents))
            .enumerate()
            .map(|(rank, (query_index, candidate))| hit(query_index, rank, k, candidate))
            .collect();
    }
    let lists = ranked.into_iter().enumerate().map(|(index, rows)| {
        let limit = args
            .members
            .sub_queries
            .as_ref()
            .map_or(k, |subs| subs[index].limit as usize);
        rows.into_iter()
            .take(limit)
            .enumerate()
            .map(move |(rank, row)| hit(index, rank, limit, row))
    });
    // Each ranking already groups by document unless records were requested.
    // Only a batch of query strings deduplicates across rankings.
    if args.search.queries.is_none() {
        return lists.flatten().take(max_documents).collect();
    }
    let mut queries: Vec<_> = lists.collect();
    let mut seen = BTreeSet::new();
    let mut selected = Vec::new();
    loop {
        let mut more = false;
        for query in &mut queries {
            if let Some(hit) = query.next() {
                more = true;
                if seen.insert((hit.candidate.source.clone(), hit.candidate.root.clone())) {
                    selected.push(hit);
                    if selected.len() == max_documents {
                        return selected;
                    }
                }
            }
        }
        if !more {
            return selected;
        }
    }
}
