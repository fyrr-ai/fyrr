use super::query::LexicalLane;
use super::*;
use crate::excerpt::FieldTerms;
use crate::retrieval::CheckedText;
use fyrr_core::attributes::analyzer::{Analyzer, Tokenizer};
use fyrr_core::attributes::{AttributeType, attribute_index_name};
use fyrr_core::limits::mcp::{MAX_FUZZY_TERM_CHARS, MAX_FUZZY_TERMS};
use fyrr_core::limits::{Json, digest_json};
use fyrr_core::mcp::{Fuzziness, IdentifierMatches};
use lance_index::scalar::{
    FullTextSearchQuery,
    inverted::{
        InvertedIndex, prepare_bm25_query,
        query::{BooleanQuery, FtsQuery, FtsSearchParams, MatchQuery, Occur, Operator, Tokens},
        tokenizer::document_tokenizer::{DocType, LanceTokenizer},
    },
};
use std::collections::{HashMap, HashSet};

#[derive(Clone, Copy)]
pub(super) enum LexicalTarget<'a> {
    Candidates(usize),
    /// Warm direct candidate list bypassing DataFusion planning (with a
    /// speculative WAND score floor on unrestricted 3+ term OR queries).
    WarmCandidates(usize, &'a [lance_table::format::IndexMetadata]),
    /// Match by root, keeping the complete lane for hybrid fusion.
    Hybrid(
        &'a str,
        usize,
        Option<&'a [lance_table::format::IndexMetadata]>,
    ),
    /// A supplied vector can match the complete lane by row ID.
    Deferred(
        &'a str,
        usize,
        Option<&'a [lance_table::format::IndexMetadata]>,
    ),
    /// A single-source, one-row-per-document lane with no other ranking inputs.
    Page {
        source: &'a str,
        limit: usize,
        probe: bool,
        warm_indexes: Option<&'a [lance_table::format::IndexMetadata]>,
        // Only a hybrid fallback normalizes and weights the BM25 score.
        weight: Option<f64>,
        // Warm single-query pages without cutoff ties defer `root_id` until hydration.
        defer_keys: bool,
    },
}

fn lexical_fetch_bound(limit: usize) -> usize {
    limit.saturating_mul(1024).div_ceil(50).max(limit + 1)
}

/// The first characters of a term that no edit may change: few misspellings change the
/// first letter, and fewer words of the index are near.
const FUZZY_PREFIX: u32 = 1;
/// The most words of the index one term expands to, the nearest first: Lance's default
/// for a fuzzy match. Each is one more term that Lance ranks by; over three million rows
/// 128 of them cost five times the CPU of 50.
const FUZZY_EXPANSIONS: usize = 50;
/// The most windows of [`FUZZY_EXPANSIONS`] near words of one term that are set
/// aside because no row the caller may read holds any of them.
const FUZZY_UNREADABLE_WINDOWS: usize = 3;
/// The largest expansion window `near_words` asks Lance for on one edit pass:
/// well above the `(FUZZY_UNREADABLE_WINDOWS + 1) * FUZZY_EXPANSIONS + 1` (201)
/// words needed for three set-aside windows plus one kept window and the term
/// itself, leaving headroom for stems dropped by `spelling` while capping
/// exponential window doubling on pathological dictionaries.
pub(super) const FUZZY_MAX_WINDOW: usize = 1024;
/// The most checks of one request of whether its caller may read a row of a
/// full window of near words. A check is one search of the rows the caller's
/// grant admits, and, when that finds none, one more of every live row. Once
/// they are spent, a full window is kept as it is.
pub(super) const FUZZY_CHECKS: usize = 8;

/// Scan statistics of one full-text index in a generation. Holds only small
/// per-segment counts, never `InvertedIndex` handles or dictionaries, so
/// Lance's bounded `Session::index_cache` governs dictionary memory and every
/// worker rebinds its own `MirrorStore` counters through `open_scalar_index`.
#[derive(Debug, Clone)]
pub(crate) struct CachedFtsStats {
    pub(crate) stats: Vec<(u64, u64)>,
    pub(crate) unindexed: u64,
}

/// Generation-bound cache of full-text index scan statistics, keyed by index
/// name. Shared across a generation's workers and dropped with them; per-index
/// `OnceCell` coalesces concurrent opens and never caches errors.
#[derive(Debug, Default)]
pub(crate) struct FtsIndexCache {
    entries: std::sync::Mutex<HashMap<String, Arc<tokio::sync::OnceCell<Arc<CachedFtsStats>>>>>,
    #[cfg(test)]
    opens: std::sync::atomic::AtomicUsize,
}

impl FtsIndexCache {
    pub(crate) async fn get_or_open(
        &self,
        dataset: &Dataset,
        indexes: &[lance_table::format::IndexMetadata],
        name: &str,
        column: &str,
        open_error: ReaderError,
    ) -> Result<Arc<CachedFtsStats>> {
        let cell = {
            let mut entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
            entries
                .entry(name.to_owned())
                .or_insert_with(|| Arc::new(tokio::sync::OnceCell::new()))
                .clone()
        };
        let cached = cell
            .get_or_try_init(|| async {
                #[cfg(test)]
                self.opens
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                open_fts_stats(dataset, indexes, name, column, open_error)
                    .await
                    .map(Arc::new)
            })
            .await?;
        Ok(Arc::clone(cached))
    }

    #[cfg(test)]
    pub(crate) fn opens(&self) -> usize {
        self.opens.load(std::sync::atomic::Ordering::Relaxed)
    }
}

/// Opens every segment of the full-text index `name` on `column` from
/// `indexes` via `lance::index::scalar::open_scalar_index` so Lance reuses its
/// bounded session index cache while rebinding each segment to `dataset`'s
/// worker store without calling `dataset.load_indices()`.
async fn open_fts_segments(
    dataset: &Dataset,
    indexes: &[lance_table::format::IndexMetadata],
    name: &str,
    column: &str,
    open_error: ReaderError,
) -> Result<Vec<Arc<InvertedIndex>>> {
    let mut segments = Vec::new();
    for segment in indexes.iter().filter(|i| i.name == name) {
        let index = lance::index::scalar::open_scalar_index(
            dataset,
            column,
            segment,
            &NoOpMetricsCollector,
        )
        .await
        .map_err(|_| open_error)?;
        let inverted = index
            .as_any()
            .downcast_ref::<InvertedIndex>()
            .ok_or(IncompatibleIndex)?;
        segments.push(Arc::new(inverted.clone()));
    }
    Ok(segments)
}

impl PreparedReader {
    /// One batched lookup per local segment. A missing statistic only
    /// rules out reordering, never the query itself.
    pub(crate) async fn match_frequencies(
        &self,
        attribute: &str,
        terms: &[String],
    ) -> Option<Vec<usize>> {
        let segments = open_fts_segments(
            &self.dataset,
            &self.generation.publication.indexes,
            &TextMatch::index(attribute),
            attribute,
            IncompatibleIndex,
        )
        .await
        .ok()?;
        let mut totals = vec![0usize; terms.len()];
        for index in segments {
            let (_, _, counts) = index.bm25_stats_for_terms(terms, None).await.ok()?;
            for (total, count) in totals.iter_mut().zip(counts) {
                *total += count;
            }
        }
        Some(totals)
    }
}

/// Collects `(partition_count, num_docs)` stats and uncovered physical row
/// count for the full-text index `name` on `column`, dropping the opened
/// handles immediately so dictionaries remain governed by Lance's session cache.
pub(crate) async fn open_fts_stats(
    dataset: &Dataset,
    indexes: &[lance_table::format::IndexMetadata],
    name: &str,
    column: &str,
    open_error: ReaderError,
) -> Result<CachedFtsStats> {
    let meta: Vec<_> = indexes.iter().filter(|i| i.name == name).collect();
    let mut stats = Vec::with_capacity(meta.len());
    for segment in &meta {
        let index = lance::index::scalar::open_scalar_index(
            dataset,
            column,
            segment,
            &NoOpMetricsCollector,
        )
        .await
        .map_err(|_| open_error)?;
        let inverted = index
            .as_any()
            .downcast_ref::<InvertedIndex>()
            .ok_or(IncompatibleIndex)?;
        let documents = index
            .statistics()
            .ok()
            .and_then(|statistics| statistics["num_docs"].as_u64())
            .ok_or(IncompatibleIndex)?;
        stats.push((inverted.partition_count() as u64, documents));
    }
    let covered = |fragment: u64| {
        u32::try_from(fragment).is_ok_and(|id| {
            meta.iter().any(|segment| {
                segment
                    .fragment_bitmap
                    .as_ref()
                    .is_some_and(|bitmap| bitmap.contains(id))
            })
        })
    };
    let unindexed = dataset
        .manifest()
        .fragments
        .iter()
        .filter(|fragment| !covered(fragment.id))
        .map(|fragment| fragment.physical_rows.unwrap_or(0) as u64)
        .fold(0u64, u64::saturating_add);
    Ok(CachedFtsStats { stats, unindexed })
}

/// The rights a caller's full windows of near words are checked against: the
/// rows its grant admits, and the SQL form of the grant where the text lane
/// needs it, with the checks one request may make.
pub(crate) struct FuzzyRights<'a> {
    pub(crate) rows: &'a RowAddrMask,
    pub(crate) predicate: Option<&'a str>,
    /// The checks left to the request.
    pub(crate) checks: std::sync::atomic::AtomicUsize,
}
impl FuzzyRights<'_> {
    /// Takes one check, unless they are spent.
    fn take(&self) -> bool {
        use std::sync::atomic::Ordering::Relaxed;
        self.checks
            .try_update(Relaxed, Relaxed, |left| left.checked_sub(1))
            .is_ok()
    }
}

/// Keep the exact match texts in field order only when the caller wants a
/// snippet. Repeating expansion could spend a different grant-check budget.
pub(super) struct FuzzyQuery<'a> {
    pub(super) rights: Option<&'a FuzzyRights<'a>>,
    pub(super) expanded: Option<&'a mut Vec<String>>,
}

/// What the text lane of a query matches and scores: whether a document needs
/// every term, the full-text attributes it scores with their weights, and the
/// edits it allows. No attribute named: `searchable_text`.
type FuzzyExpansion = (
    Fuzziness,
    Vec<Arc<dyn LanceTokenizer>>,
    Arc<Vec<lance_table::format::IndexMetadata>>,
);

#[derive(Debug, Default, Clone)]
pub(crate) struct TextMatch {
    pub(crate) all_terms: bool,
    pub(crate) attributes: Vec<(String, f32)>,
    /// The edits, the tokenizer of each attribute's index in order, and the
    /// generation's cached index metadata so fuzzy expansion skips
    /// `dataset.load_indices()`.
    pub(crate) fuzzy: Option<FuzzyExpansion>,
}

impl TextMatch {
    const TEXT: &'static str = "searchable_text";

    pub(super) fn is_direct_fts(&self) -> bool {
        self.attributes.is_empty() && self.fuzzy.is_none()
    }

    /// The attributes the query scores, each with its weight.
    fn scored(&self) -> Vec<(&str, f32)> {
        if self.attributes.is_empty() {
            return vec![(Self::TEXT, 1.0)];
        }
        self.attributes
            .iter()
            .map(|(attribute, weight)| (attribute.as_str(), *weight))
            .collect()
    }

    /// The query of the text lane. One attribute is a match query with
    /// its weight as the boost; several are a boolean query of one optional
    /// match per attribute, which scores a document by the sum of the weighted
    /// scores (the pin test records that its best ten are the true best ten).
    ///
    /// With edits the match takes the near words of the index beside the text. Lance's
    /// own fuzzy match is not used: it first collects every posting of every word it
    /// expands to, seconds of CPU for one short term over three million rows, where a
    /// match of the same words reads what it needs for the best rows and scores alike
    /// (the pin test records that both score alike).
    async fn query(
        &self,
        dataset: &Dataset,
        mut fuzzy: Option<FuzzyQuery<'_>>,
        text: &str,
    ) -> Result<FtsQuery> {
        let mut attributes = Vec::new();
        for (n, (attribute, weight)) in self.scored().into_iter().enumerate() {
            let mut text = text.to_owned();
            if let Some((fuzziness, tokenizers, indexes)) = &self.fuzzy {
                let name = Self::index(attribute);
                let segments =
                    open_fts_segments(dataset, indexes, &name, attribute, StorageUnavailable)
                        .await?;
                for word in near_words_in(
                    dataset,
                    &segments,
                    fuzzy.as_ref().and_then(|q| q.rights),
                    attribute,
                    *fuzziness,
                    &*tokenizers[n],
                    &text,
                )
                .await?
                {
                    text.push(' ');
                    text.push_str(&word);
                }
                if let Some(expanded) = fuzzy.as_mut().and_then(|q| q.expanded.as_mut()) {
                    expanded.push(text.clone());
                }
            }
            attributes.push(FtsQuery::Match(
                MatchQuery::new(text)
                    .with_column(Some(attribute.into()))
                    .with_operator(if self.all_terms {
                        Operator::And
                    } else {
                        Operator::Or
                    })
                    .with_boost(weight),
            ));
        }
        Ok(match attributes.len() {
            1 => attributes.remove(0),
            _ => FtsQuery::Boolean(BooleanQuery::new(
                attributes.into_iter().map(|query| (Occur::Should, query)),
            )),
        })
    }

    /// The name of the full-text index of an attribute.
    fn index(attribute: &str) -> String {
        if attribute == Self::TEXT {
            Layout::FTS_INDEX.into()
        } else {
            attribute_index_name(attribute, IndexOption::FullText)
        }
    }

    /// The names of the full-text indexes the query reads.
    fn indexes(&self) -> Vec<String> {
        let scored = self.scored().into_iter();
        scored
            .map(|(attribute, _)| Self::index(attribute))
            .collect()
    }
}

/// The terms of a query as the analyzer of an index reduces them, one for each time
/// the query holds one, each with the edits it takes.
fn fuzzy_terms(
    fuzziness: Fuzziness,
    tokenizer: &mut dyn LanceTokenizer,
    text: &str,
) -> Result<Vec<(String, u32)>> {
    let edits = |term: &str| match fuzziness {
        _ if term.chars().count() > MAX_FUZZY_TERM_CHARS => 0,
        Fuzziness::Edits(edits) => edits,
        Fuzziness::Auto(_) => MatchQuery::auto_fuzziness(term),
    };
    let mut terms = Vec::new();
    let mut stream = tokenizer.token_stream_for_search(text);
    while let Some(token) = stream.try_next().map_err(|_| ConfigurationInvalid)? {
        terms.push((token.text.clone(), edits(&token.text)));
    }
    Ok(terms)
}

/// A text that the analyzer of the index reduces to `word`, a term of the index: the
/// word itself, or, where lowercasing made `İ` (the one letter it makes two characters
/// of) an `i` and a combining dot, the word with the `İ` back. None for a stem that its
/// stemmer would reduce again.
fn spelling(tokenizer: &mut dyn LanceTokenizer, word: &str) -> Result<Option<String>> {
    #[cfg(test)]
    FUZZY_SPELLINGS.with(|count| count.set(count.get() + 1));
    let mut reduces = |spelling: &str| -> Result<bool> {
        let mut reduced = Vec::new();
        let mut stream = tokenizer.token_stream_for_search(spelling);
        while let Some(token) = stream.try_next().map_err(|_| ConfigurationInvalid)? {
            reduced.push(token.text.clone());
        }
        Ok(reduced == [word])
    };
    if reduces(word)? {
        return Ok(Some(word.to_owned()));
    }
    // Built only for a word that does not reduce to itself.
    let dotted = word.replace("i\u{307}", "\u{130}");
    Ok((dotted != word && reduces(&dotted)?).then_some(dotted))
}

#[cfg(test)]
thread_local! {
    /// The native searches of near words this thread made.
    pub(super) static FUZZY_LOOKUPS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// The searches that check a full window of near words (`holds`).
    pub(super) static FUZZY_HOLDS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// The `spelling` round-trips checking whether a near word reduces to itself.
    pub(super) static FUZZY_SPELLINGS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// For each time a term of `text` that takes edits occurs in it, the words of the index
/// of an attribute near it, the term itself excepted, as texts the analyzer reduces to
/// them: at most [`FUZZY_EXPANSIONS`], the nearest first and then in alphabetical order,
/// over every segment. A word near two terms is near each, as in Lance's fuzzy match,
/// which scores each term by the sum of the scores of its words. The session of the
/// dataset holds the index open, and the search of the words reads the same of it.
///
/// shortcut: a match query reduces its text by the analyzer, so a word the analyzer
/// would change again is no near word: a stem that the stemmer of a language would
/// reduce again (2 % of the stems of a vocabulary), or, with ASCII folding or the
/// `icu` tokenizer, a word of a few rare characters; pass the words as they are when
/// Lance takes a query of terms.
#[cfg(test)]
pub(super) async fn near_words(
    dataset: &Dataset,
    rights: Option<&FuzzyRights<'_>>,
    attribute: &str,
    fuzziness: Fuzziness,
    tokenizer: &dyn LanceTokenizer,
    text: &str,
) -> Result<Vec<String>> {
    let indexes = dataset
        .load_indices()
        .await
        .map_err(|_| StorageUnavailable)?;
    let segments = open_fts_segments(
        dataset,
        &indexes,
        &TextMatch::index(attribute),
        attribute,
        StorageUnavailable,
    )
    .await?;
    near_words_in(
        dataset, &segments, rights, attribute, fuzziness, tokenizer, text,
    )
    .await
}

pub(super) async fn near_words_in(
    dataset: &Dataset,
    segments: &[Arc<InvertedIndex>],
    rights: Option<&FuzzyRights<'_>>,
    attribute: &str,
    fuzziness: Fuzziness,
    tokenizer: &dyn LanceTokenizer,
    text: &str,
) -> Result<Vec<String>> {
    let mut tokenizer = tokenizer.box_clone();
    let mut of_term: HashMap<String, Vec<String>> = HashMap::new();
    let mut near = Vec::new();
    for (term, most) in fuzzy_terms(fuzziness, tokenizer.as_mut(), text)? {
        if let Some(spellings) = of_term.get(&term) {
            near.extend_from_slice(spellings);
            continue;
        }
        // The words in index order, each with the text that reduces to it.
        let mut words: Vec<(String, String)> = Vec::new();
        // Words skipped on later windows and edit passes: full windows whose
        // words no row the caller's grant admits holds (at most
        // `FUZZY_UNREADABLE_WINDOWS` times per term and `FUZZY_CHECKS` checks
        // per request), plus words rejected by `spelling` so doubling `window`
        // never re-checks them.
        let mut aside: HashSet<String> = HashSet::new();
        let mut set_aside = 0;
        for edits in 1..=most {
            // Nearer words that take every place leave none to farther ones, so a
            // search that could add none is not made, nor can its failure refuse
            // the request.
            if words.len() == FUZZY_EXPANSIONS {
                break;
            }
            // The term and the nearer words come back too; a window of words that are
            // all taken or dropped is followed by a larger one, up to `FUZZY_MAX_WINDOW`.
            let mut window = FUZZY_EXPANSIONS + 1;
            loop {
                let params = FtsSearchParams::new()
                    .with_fuzziness(Some(edits))
                    .with_max_expansions(window)
                    .with_prefix_length(FUZZY_PREFIX);
                let tokens = Tokens::new(vec![term.clone()], DocType::Text);
                #[cfg(test)]
                FUZZY_LOOKUPS.with(|count| count.set(count.get() + 1));
                let found = prepare_bm25_query(segments, tokens, &params, None, None)
                    .await
                    .map_err(|_| StorageUnavailable)?;
                let found = found.tokens();
                for word in found.as_ref() {
                    if words.len() == FUZZY_EXPANSIONS {
                        break;
                    }
                    if *word != term
                        && !aside.contains(word)
                        && words.iter().all(|(taken, _)| taken != word)
                    {
                        match spelling(tokenizer.as_mut(), word)? {
                            Some(spelling) => words.push((word.clone(), spelling)),
                            None => {
                                aside.insert(word.clone());
                            }
                        }
                    }
                    if words.len() == FUZZY_EXPANSIONS
                        && set_aside < FUZZY_UNREADABLE_WINDOWS
                        && let Some(rights) = rights
                        && rights.take()
                        && !holds(dataset, Some(rights), attribute, &words).await?
                        && holds(dataset, None, attribute, &words).await?
                    {
                        set_aside += 1;
                        aside.extend(words.drain(..).map(|(word, _)| word));
                    }
                }
                if words.len() == FUZZY_EXPANSIONS
                    || found.len() < window
                    || window >= FUZZY_MAX_WINDOW
                {
                    break;
                }
                window = window.saturating_mul(2).min(FUZZY_MAX_WINDOW);
            }
        }
        let spellings: Vec<String> = words.into_iter().map(|(_, spelling)| spelling).collect();
        near.extend_from_slice(&spellings);
        of_term.insert(term, spellings);
    }
    Ok(near)
}

/// Whether a live row holds one of `words` in `attribute`, of the rows the
/// grant of `rights` admits if given: one search of its index, for one row.
async fn holds(
    dataset: &Dataset,
    rights: Option<&FuzzyRights<'_>>,
    attribute: &str,
    words: &[(String, String)],
) -> Result<bool> {
    #[cfg(test)]
    FUZZY_HOLDS.with(|count| count.set(count.get() + 1));
    let text = words
        .iter()
        .map(|(_, spelling)| spelling.as_str())
        .collect::<Vec<_>>()
        .join(" ");
    let query = MatchQuery::new(text).with_column(Some(attribute.into()));
    let mut scan = dataset.scan();
    scan.project::<&str>(&[]).map_err(|_| IncompatibleIndex)?;
    if let Some(rights) = rights {
        if let Some(predicate) = rights.predicate {
            scan.filter(predicate).map_err(|_| IncompatibleIndex)?;
        }
        scan.prefilter(true)
            .with_row_id_prefilter(rights.rows.clone());
    }
    scan.with_row_id();
    scan.full_text_search(FullTextSearchQuery::new_query(FtsQuery::Match(query)).limit(Some(1)))
        .map_err(|_| IncompatibleIndex)?;
    let batch = scan
        .try_into_batch()
        .await
        .map_err(|_| PreparedReader::scan_failed(&scan))?;
    Ok(batch.num_rows() > 0)
}

impl PreparedReader {
    /// The text lane of a request: each attribute it ranks by must have a
    /// full-text index a query may read (as for `contains`).
    /// shortcut: a string array stands alone, because Lance takes no query over
    /// an index of one document per element and one of one per row together
    /// (the pin test records it); lift it when a newer Lance does.
    /// The terms of `queries` that take edits are bounded, over all attributes.
    pub(super) fn text_match(&self, args: &QueryRequest, queries: &[&str]) -> Result<TextMatch> {
        if args.search.query_match == Some(TermMatch::Identifier) {
            // Only simple token boundaries agree with the whole-name check.
            let analyzer = &self.published().settings().analyzer;
            if analyzer.tokenizer != Tokenizer::Simple
                || rerank::configured(self, args.members.rerank.as_ref()).is_some()
            {
                return Err(InvalidArgument);
            }
            let tokenizer = self
                .generation
                .publication
                .tokenizers
                .get(analyzer)
                .map_err(|_| ConfigurationInvalid)?;
            if crate::excerpt::search_tokens(tokenizer.as_ref(), queries[0])
                .map_err(|_| InvalidArgument)?
                == 0
            {
                return Err(InvalidArgument);
            }
        }
        let mut attributes = Vec::new();
        let fields = args.members.query_attributes.as_deref().unwrap_or_default();
        for named in fields {
            if named.attribute != TextMatch::TEXT {
                self.check_full_text(&named.attribute)?;
            } else if fields.len() == 1 && named.weight() == 1.0 {
                // Use the same default as TextMatch::scored when the caller spells it out.
                continue;
            }
            // The weight is validated to lie in (0, 100]: no precision that matters is lost.
            #[allow(clippy::cast_possible_truncation)]
            attributes.push((named.attribute.clone(), named.weight() as f32));
        }
        if attributes.len() > 1
            && attributes.iter().any(|(attribute, _)| {
                matches!(
                    self.manifest.settings.namespace.attributes.get(attribute),
                    Some(AttributeType::Array(_))
                )
            })
        {
            return Err(InvalidArgument);
        }
        let mut text = TextMatch {
            all_terms: matches!(
                args.search.query_match,
                Some(TermMatch::All | TermMatch::Identifier)
            ),
            attributes,
            fuzzy: None,
        };
        // `0` is refused where another value is, as `query_match: "any"` is.
        if let Some(fuzziness) = args.members.query_fuzziness {
            let analyzers = self.fuzzy_analyzers(&text)?;
            if fuzziness != Fuzziness::Edits(0) {
                let tokenizers = analyzers
                    .iter()
                    .map(|analyzer| self.generation.publication.tokenizers.get(analyzer));
                let tokenizers = tokenizers.collect::<lance_core::Result<_>>();
                text.fuzzy = Some((
                    fuzziness,
                    tokenizers.map_err(|_| ConfigurationInvalid)?,
                    self.generation.publication.indexes.clone(),
                ));
            }
        }
        if let Some((fuzziness, tokenizers, _)) = &text.fuzzy {
            for query in queries {
                let mut edited = 0;
                for tokenizer in tokenizers {
                    let mut tokenizer = tokenizer.box_clone();
                    let terms = fuzzy_terms(*fuzziness, tokenizer.as_mut(), query)?;
                    edited += terms.iter().filter(|(_, edits)| *edits > 0).count();
                }
                if edited > MAX_FUZZY_TERMS {
                    return Err(InvalidArgument);
                }
            }
        }
        Ok(text)
    }

    /// The analyzer of the index of each attribute a fuzzy query scores: its own, or
    /// the namespace's. An n-gram has no near one: one edit of a word changes most of
    /// its n-grams.
    fn fuzzy_analyzers(&self, text: &TextMatch) -> Result<Vec<Analyzer>> {
        text.scored()
            .into_iter()
            .map(|(attribute, _)| {
                let analyzer = self.full_text_analyzer(attribute);
                (analyzer.tokenizer != Tokenizer::Ngram)
                    .then(|| analyzer.clone())
                    .ok_or(InvalidArgument)
            })
            .collect()
    }

    pub(super) fn snippet_terms(
        &self,
        args: &QueryRequest,
        queries: &[&str],
        text: &TextMatch,
        expanded: &[Vec<String>],
    ) -> Result<Vec<Vec<FieldTerms>>> {
        let options = args.members.fields.as_ref();
        if !options.is_some_and(|fields| fields.snippet) {
            return Ok(Vec::new());
        }
        let fields = text.scored();
        let tokenizers = &self.generation.publication.tokenizers;
        let mut batch = Vec::new();
        for (i, &query) in queries.iter().enumerate() {
            let mut terms = Vec::new();
            for (n, &(name, _)) in fields.iter().enumerate() {
                let tokenizer = tokenizers
                    .get(self.full_text_analyzer(name))
                    .map_err(|_| ConfigurationInvalid)?;
                let words = expanded
                    .get(i)
                    .and_then(|row| row.get(n))
                    .map_or(query, String::as_str);
                terms.push(
                    FieldTerms::new(name, tokenizer.as_ref(), words, text.all_terms)
                        .map_err(|_| ConfigurationInvalid)?,
                );
            }
            batch.push(terms);
        }
        Ok(batch)
    }

    pub(super) fn fts_requires_sql_prefilter(
        dataset: &Dataset,
        indexes: &[lance_table::format::IndexMetadata],
        text: &TextMatch,
    ) -> bool {
        // Flat FTS of several attributes, and of an array, computes corpus statistics
        // before applying an external mask. For one string attribute Lance counts the
        // whole unindexed tail, with the filter or without it, so it changes nothing.
        // Unknown coverage and overlays conservatively retain the SQL filter;
        // checking resident manifest metadata needs no storage reads or bitmap copy.
        // Every index the query reads must cover the fragment: one that does not
        // is read flat for it, whichever attribute it indexes.
        let names = text.indexes();
        dataset.manifest().fragments.iter().any(|fragment| {
            !fragment.overlays.is_empty()
                || names.iter().any(|name| {
                    !indexes.iter().any(|index| {
                        index.name == *name
                            && index.fragment_bitmap.as_ref().is_some_and(|coverage| {
                                coverage.contains(coverage_fragment(fragment.id))
                            })
                    })
                })
        })
    }

    /// With one scoring field and no dense lane, every hit must match
    /// the ranking terms. Get *all* such rows through the budgeted filter
    /// scan. A top-k ranking here could discard winners after filtering.
    pub(super) async fn lexical_selection(
        &self,
        args: &QueryRequest,
        text: &TextMatch,
    ) -> Result<Option<RowAddrMask>> {
        if let Some([condition]) = args.members.contains.as_deref()
            && let Some((any, false)) = condition.text()
            && let Some(query) = args.search.query.as_deref()
            && args.search.phrase.is_none()
            && args.search.vector.is_none()
            && args.search.vectors.is_none()
            && args.search.vector_attribute.is_none()
            && args.search.exact != Some(true)
            && !self.published().embedding().reader_live
            && self.current.filter.is_none()
            && text.fuzzy.is_none()
            && let [(attribute, 1.0)] = text.attributes.as_slice()
            && *attribute == condition.attribute
            && let Some(rows) = self.selected_rows().max_len()
            && let Some((_, broad)) = self.selective_match(attribute, any, std::iter::once((query, text.all_terms))).await
            // Only pay for a separate scan when the filter itself is broad.
            && broad >= rows.div_ceil(10)
            && !Self::fts_requires_sql_prefilter(
                &self.dataset,
                &self.generation.publication.indexes,
                text,
            )
        {
            let scan = self
                .contains_query(attribute, query, text.all_terms)
                .await?;
            let allowed = Self::contains_rows(
                &self.dataset,
                scan,
                self.selected_rows(),
                &self.namespace.budget,
            )
            .await?;
            // Beyond the final window even equal scores can be cut off by
            // Lance's segment merge. Keep the original ranking mask there.
            if allowed
                .max_len()
                .is_some_and(|count| count <= lexical_fetch_bound(LEXICAL_CANDIDATES) as u64)
            {
                return self
                    .filter_lexical_matches(attribute, any, &allowed)
                    .await
                    .map(Some);
            }
        }
        Ok(None)
    }

    pub(super) fn lexical_mask(
        eligible: &RowAddrMask,
        unrestricted: bool,
        rows: &[(u64, f32)],
    ) -> Option<RowAddrMask> {
        if rows.is_empty() {
            return (!unrestricted).then(|| eligible.clone());
        }
        Some(
            eligible
                .clone()
                .also_block(rows.iter().map(|row| row.0).collect()),
        )
    }

    #[cfg(test)]
    pub(super) async fn lexical(
        dataset: &Dataset,
        eligible: &RowAddrMask,
        predicate: Option<&str>,
        query: &str,
        text: &TextMatch,
        rights: Option<&FuzzyRights<'_>>,
        target: LexicalTarget<'_>,
    ) -> Result<super::query::LexicalRows> {
        Self::lexical_lane(
            dataset,
            (eligible, false),
            predicate,
            query,
            text,
            Some(FuzzyQuery {
                rights,
                expanded: None,
            }),
            target,
        )
        .await?
        .keys()
    }

    fn check_lexical_hit(eligible: &RowAddrMask, id: u64, score: f32) -> Result<()> {
        if !eligible.selected(id) {
            return Err(AuthorizationUnavailable);
        }
        if !score.is_finite() {
            return Err(StorageUnavailable);
        }
        Ok(())
    }

    fn estimated_floor(
        prepared: &lance_index::scalar::inverted::PreparedBm25Query,
        requested: usize,
    ) -> Option<f32> {
        use lance_index::scalar::inverted::Scorer;
        let scorer = prepared.scorer();
        let avg = scorer.avg_doc_length();
        if !avg.is_finite() || avg <= 0.0 {
            return None;
        }
        // Estimate the cutoff using distinct terms with enough postings
        // to fill the window. Cap rare terms and low-weight queries to
        // limit retries. No result depends on the accuracy of this guess.
        let terms = prepared.tokens();
        let mut seen = HashSet::new();
        let mut weight = 0.0;
        for i in 0..terms.len() {
            let term = terms.get_token(i);
            let idf = scorer.query_weight(term);
            if !idf.is_finite() || idf < 0.0 {
                return None;
            }
            if scorer.num_docs_containing_token(term) >= requested && seen.insert(term) {
                weight += idf.min(3.0);
            }
        }
        #[allow(clippy::cast_precision_loss)]
        let floor = (weight * (scorer.num_docs() as f32 / requested as f32).ln())
            .sqrt()
            .min(1.5 * weight);
        (floor.is_finite() && floor > 0.0).then_some(floor)
    }

    /// Search only the first window directly through Lance's prepared BM25 API,
    /// bypassing DataFusion planning across single- or multi-partition and
    /// single- or multi-segment full-text indexes, OR/AND operators, and
    /// row-address masks.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn warm_matches(
        dataset: &Dataset,
        indexes: &[lance_table::format::IndexMetadata],
        eligible: &RowAddrMask,
        unrestricted: bool,
        query: &str,
        operator: Operator,
        requested: usize,
    ) -> Result<Option<Vec<(u64, f32)>>> {
        use futures::stream::{self, StreamExt, TryStreamExt};
        use lance_index::prefilter::PreFilter;
        use lance_index::scalar::inverted::builder::ScoredDoc;
        use lance_index::scalar::inverted::query::try_collect_query_tokens;
        use std::cmp::Reverse;
        use std::collections::BinaryHeap;
        if requested == 0 {
            return Ok(Some(Vec::new()));
        }
        let Some(field) = dataset.schema().field(TextMatch::TEXT) else {
            return Ok(None);
        };
        let segments: Vec<_> = indexes
            .iter()
            .filter(|i| i.name == Layout::FTS_INDEX || i.fields.contains(&field.id))
            .cloned()
            .collect();
        if segments.is_empty()
            || segments
                .iter()
                .any(|s| s.name != Layout::FTS_INDEX || s.fields != [field.id])
            || indexes
                .iter()
                .any(|i| i.name == lance_index::frag_reuse::FRAG_REUSE_INDEX_NAME)
            || dataset.manifest().uses_stable_row_ids()
        {
            return Ok(None);
        }
        let mut live = HashSet::with_capacity(dataset.manifest().fragments.len());
        for fragment in dataset.manifest().fragments.iter() {
            if fragment.deletion_file.is_some() || !fragment.overlays.is_empty() {
                return Ok(None);
            }
            let Ok(id) = u32::try_from(fragment.id) else {
                return Ok(None);
            };
            live.insert(id);
        }
        let mut covered = HashSet::with_capacity(live.len());
        for segment in &segments {
            let Some(ids) = segment.fragment_bitmap.as_ref() else {
                return Ok(None);
            };
            for id in ids.iter() {
                if !live.contains(&id) || !covered.insert(id) {
                    return Ok(None);
                }
            }
        }
        if covered.len() != live.len() {
            return Ok(None);
        }
        let opened = open_fts_segments(
            dataset,
            &segments,
            Layout::FTS_INDEX,
            TextMatch::TEXT,
            StorageUnavailable,
        )
        .await
        .map_err(|_| StorageUnavailable)?;
        if opened.len() != segments.len()
            || !opened.iter().all(|index| {
                index.supports_wand_exactness_certificate()
                    && !index.params().get_document_granularity().is_list_element()
                    && index.deleted_fragments().is_empty()
                    && index.allowed_rows().is_none()
            })
        {
            return Ok(None);
        }
        let tokens = try_collect_query_tokens(query, &mut opened[0].tokenizer())
            .map_err(|_| StorageUnavailable)?;
        if tokens.is_empty() {
            return Ok(None);
        }
        let params = FtsSearchParams::new().with_limit(Some(requested));
        let prepared = prepare_bm25_query(&opened, tokens, &params, None, None)
            .await
            .map_err(|_| StorageUnavailable)?;
        // A starting score skips more work on multi-term OR queries. Restrict
        // the corpus-wide estimate to unrestricted 3+ term OR searches so
        // short queries, selective masks and conjunctions never waste a retry.
        let floor = if operator == Operator::Or && unrestricted && prepared.tokens().len() >= 3 {
            Self::estimated_floor(&prepared, requested)
        } else {
            None
        };
        // The coverage bitmap can omit retired fragments still in the postings.
        // Share one `DatasetPreFilter` across all segments (as Lance's own FTS
        // execution does): when every allocated fragment is live and covered,
        // unrestricted readers avoid per-row mask checks, while restricted
        // readers intersect their admission mask once.
        let loader = (!unrestricted).then(|| {
            Box::new(RowAdmission(Arc::new(eligible.clone())))
                as Box<dyn lance_index::prefilter::FilterLoader>
        });
        let filter: Arc<dyn PreFilter> = Arc::new(DatasetPreFilter::new(
            Arc::new(dataset.clone()),
            &segments,
            loader,
        ));
        filter
            .wait_for_ready()
            .await
            .map_err(|_| StorageUnavailable)?;
        let prepared = Arc::new(prepared);
        let params = Arc::new(params);
        let concurrency = lance_core::utils::tokio::get_num_compute_intensive_cpus().max(1);
        let search_segment = |index: Arc<InvertedIndex>, floor: Option<f32>| {
            let prepared = Arc::clone(&prepared);
            let params = Arc::clone(&params);
            let filter = Arc::clone(&filter);
            async move {
                let metrics = Arc::new(NoOpMetricsCollector);
                match floor {
                    Some(floor) => {
                        index
                            .bm25_search_prepared_documents_with_score_floor(
                                prepared, params, operator, filter, metrics, floor,
                            )
                            .await
                    }
                    None => {
                        index
                            .bm25_search_prepared_documents(
                                prepared, params, operator, filter, metrics,
                            )
                            .await
                    }
                }
                .map_err(|_| StorageUnavailable)
            }
        };
        let search_all = |floor: Option<f32>| {
            let opened = &opened;
            let search_segment = &search_segment;
            async move {
                if opened.len() == 1 {
                    let hits = search_segment(Arc::clone(&opened[0]), floor).await?;
                    for hit in &hits {
                        Self::check_lexical_hit(eligible, hit.row_id, hit.score.0)?;
                    }
                    return Ok::<Vec<ScoredDoc>, ReaderError>(hits);
                }
                let mut stream = stream::iter(
                    opened
                        .iter()
                        .cloned()
                        .map(|index| search_segment(index, floor)),
                )
                .buffer_unordered(concurrency);
                let mut top: BinaryHeap<Reverse<ScoredDoc>> = BinaryHeap::with_capacity(requested);
                while let Some(segment_hits) = stream.try_next().await? {
                    for hit in segment_hits {
                        Self::check_lexical_hit(eligible, hit.row_id, hit.score.0)?;
                        if top.len() < requested {
                            top.push(Reverse(hit));
                        } else if let Some(lowest) = top.peek()
                            && lowest.0.score < hit.score
                        {
                            top.pop();
                            top.push(Reverse(hit));
                        }
                    }
                }
                Ok(top
                    .into_sorted_vec()
                    .into_iter()
                    .map(|Reverse(hit)| hit)
                    .collect())
            }
        };
        let mut hits = None;
        if let Some(floor) = floor {
            let attempt = search_all(Some(floor)).await?;
            // WAND can prune scores at or below the exclusive floor. Require
            // the entire window, including the tie probe, strictly above it.
            // Every returned row was already validated inside `search_all`.
            if attempt.len() == requested && attempt.iter().all(|hit| hit.score.0 > floor) {
                hits = Some(attempt);
            }
        }
        let hits = match hits {
            Some(hits) => hits,
            None => search_all(None).await?,
        };
        Ok(Some(
            hits.into_iter()
                .map(|hit| (hit.row_id, hit.score.0))
                .collect(),
        ))
    }

    pub(super) async fn lexical_lane(
        dataset: &Dataset,
        (eligible, unrestricted): (&RowAddrMask, bool),
        predicate: Option<&str>,
        query: &str,
        text: &TextMatch,
        fuzzy: Option<FuzzyQuery<'_>>,
        target: LexicalTarget<'_>,
    ) -> Result<LexicalLane> {
        let eligible_count = eligible.max_len().unwrap_or(0);
        if eligible_count == 0 {
            return Ok(LexicalLane::Keys((Vec::new(), 0, 0, false)));
        }
        let text_query = text.query(dataset, fuzzy, query).await?;
        let limit = match target {
            LexicalTarget::Candidates(count)
            | LexicalTarget::WarmCandidates(count, _)
            | LexicalTarget::Hybrid(_, count, _)
            | LexicalTarget::Deferred(_, count, _) => count,
            LexicalTarget::Page { .. } => LEXICAL_CANDIDATES,
        };
        let fetch_bound = lexical_fetch_bound(limit);
        // Raw BM25 only needs one score past the page to prove a strict cutoff.
        // A tie requires another search, so keep the full window when a retry
        // could read from the object store or repeat a SQL prefilter.
        let first = match target {
            LexicalTarget::Page {
                limit: k,
                weight: None,
                probe: true,
                ..
            } if predicate.is_none() => k.min(limit) + 1,
            _ => limit + 1,
        };
        let mut window = first;
        let mut fetched = 0;
        let mut rows = Vec::<(u64, f32)>::new();
        loop {
            // A full page can contain only elements of one array. Keep each
            // row's best score and spend the rest of the window on unseen rows.
            let requested = window - rows.len();
            let warm_indexes = match target {
                LexicalTarget::Deferred(_, _, Some(indexes))
                | LexicalTarget::Hybrid(_, _, Some(indexes))
                | LexicalTarget::WarmCandidates(_, indexes) => Some(indexes),
                LexicalTarget::Page { warm_indexes, .. } => warm_indexes,
                _ => None,
            };
            let initial = if let Some(indexes) = warm_indexes
                && window == first
                && predicate.is_none()
                && text.is_direct_fts()
            {
                let operator = if text.all_terms {
                    Operator::And
                } else {
                    Operator::Or
                };
                Self::warm_matches(
                    dataset,
                    indexes,
                    eligible,
                    unrestricted,
                    query,
                    operator,
                    requested,
                )
                .await?
            } else {
                None
            };
            let start = rows.len();
            if let Some(matches) = initial {
                debug_assert!(rows.is_empty());
                rows = matches;
            } else {
                let mut scan = dataset.scan();
                scan.project::<&str>(&[]).map_err(|_| IncompatibleIndex)?;
                // The mask narrows top-k. Flat tail/overlay scoring of several attributes
                // and of an array also needs SQL admission before collecting N, avgdl and
                // term frequency.
                if let Some(predicate) = predicate {
                    scan.filter(predicate).map_err(|_| IncompatibleIndex)?;
                }
                scan.prefilter(true).with_row_id();
                if let Some(remaining) = Self::lexical_mask(eligible, unrestricted, &rows) {
                    scan.with_row_id_prefilter(remaining);
                }
                scan.full_text_search(
                    FullTextSearchQuery::new_query(text_query.clone())
                        .limit(Some(requested as i64)),
                )
                .map_err(|_| IncompatibleIndex)?;
                let batch = scan
                    .try_into_batch()
                    .await
                    .map_err(|_| Self::scan_failed(&scan))?;
                let scores = column::<Float32Array>(&batch, "_score", SearchResultInvalid)?;
                rows.extend(
                    ids(&batch)?
                        .values()
                        .iter()
                        .copied()
                        .zip(scores.values().iter().copied()),
                );
            }
            let returned = rows.len() - start;
            for (id, score) in &rows[start..] {
                Self::check_lexical_hit(eligible, *id, *score)?;
            }
            rows.sort_unstable_by(|a, b| b.1.total_cmp(&a.1));
            fetched += returned as u64;
            let saturated = returned == requested;
            let cutoff = rows.last().map(|row| row.1);
            let mut seen = HashSet::new();
            rows.retain(|row| seen.insert(row.0));
            // Once every eligible row has a score, even a full page is complete.
            let mut unresolved = saturated
                && (rows.len() as u64) < eligible_count
                && (rows.len() <= limit
                    || cutoff.is_some_and(|cutoff| rows[limit - 1].1.total_cmp(&cutoff).is_eq()));
            // Weighted pages always have the full normalization window. A tie
            // below the page needs no keys, even if it straddles the lane cutoff.
            // Compare final scores: weighting can turn distinct scores into ties.
            let page = match target {
                LexicalTarget::Page {
                    limit: k, weight, ..
                } => {
                    let lane = &rows[..rows.len().min(limit)];
                    let weighted = weight.map(|weight| {
                        (
                            crate::retrieval::Normalization::fit(
                                lane.iter().map(|row| f64::from(row.1)),
                            ),
                            weight,
                        )
                    });
                    let score = move |s| weighted.as_ref().map_or(s, |(norm, w)| norm.apply(s) * w);
                    if k < lane.len() {
                        let cutoff = score(f64::from(rows[k - 1].1));
                        if cutoff > score(f64::from(lane[lane.len() - 1].1)) {
                            unresolved = false;
                            rows.truncate(
                                rows.partition_point(|row| score(f64::from(row.1)) >= cutoff),
                            );
                        }
                    }
                    Some((k, score))
                }
                LexicalTarget::Candidates(_)
                | LexicalTarget::WarmCandidates(..)
                | LexicalTarget::Hybrid(..)
                | LexicalTarget::Deferred(..) => None,
            };
            if unresolved && window != fetch_bound {
                // A plain tie without repeated rows needs no exclusion mask.
                if requested == window && rows.len() == window {
                    rows.clear();
                }
                // A short probe still gets at most four scans. If the second
                // full window ties, go straight to the original tie bound.
                window = if window <= limit {
                    limit + 1
                } else if first <= limit && window > limit + 1 {
                    fetch_bound
                } else {
                    (window * 4).min(fetch_bound)
                };
                continue;
            }
            // Only rows at or above the cutoff need document keys. Include every
            // boundary tie so that the stable-key order decides among them.
            if rows.len() > limit {
                let cutoff = rows[limit - 1].1;
                rows.truncate(rows.partition_point(|row| row.1.total_cmp(&cutoff).is_ge()));
            }
            // A tie across the lane cutoff needs roots to decide which
            // scores enter fusion. Otherwise score order alone suffices.
            if let LexicalTarget::Deferred(source, _, _) = target
                && rows.len() <= limit
            {
                return Ok(LexicalLane::Hybrid(
                    source.to_owned(),
                    (rows, fetched, u64::from(unresolved), window > first),
                ));
            }
            // A warm single-query page with no tie across its cutoff needs no
            // `root_id` before hydration; any internal score tie is ordered
            // deterministically once hydration reads `root_id`.
            if let LexicalTarget::Page {
                source,
                limit: k,
                defer_keys: true,
                ..
            } = target
                && let Some((_, score)) = &page
                && rows.len() <= k
            {
                let mut deferred = Vec::with_capacity(rows.len());
                for &(row_id, raw) in &rows {
                    let raw = f64::from(raw);
                    let final_score = score(raw);
                    if !final_score.is_finite() {
                        return Err(StorageUnavailable);
                    }
                    deferred.push(Candidate {
                        row_id,
                        source: (),
                        root: (),
                        record: None,
                        score: final_score,
                        lexical: Some(raw),
                        distance: None,
                    });
                }
                deferred.sort_unstable_by(|a, b| b.score.total_cmp(&a.score));
                return Ok(LexicalLane::DeferredPage(
                    source.to_owned(),
                    (deferred, fetched, u64::from(unresolved), window > first),
                ));
            }
            rows.sort_unstable_by_key(|row| row.0);
            let selected: Vec<_> = rows.iter().map(|row| row.0).collect();
            // A page has one source and unique roots. Use the same projection
            // for every query in a batch so shared hydration reads each
            // winner's source and record just once, even with mixed ties.
            let (columns, source): (&[&str], _) = match target {
                LexicalTarget::Page { source, .. }
                | LexicalTarget::Hybrid(source, _, _)
                | LexicalTarget::Deferred(source, _, _) => (&["root_id", "_rowid"], Some(source)),
                LexicalTarget::Candidates(_) | LexicalTarget::WarmCandidates(..) => {
                    (&["source_id", "root_id", "record_id", "_rowid"], None)
                }
            };
            let projection = dataset
                .schema()
                .project_preserve_system_columns(columns)
                .map_err(|_| IncompatibleIndex)?;
            let keys = dataset
                .take_rows(&selected, projection)
                .await
                .map_err(|_| StorageUnavailable)?;
            if ids(&keys)?.values().as_ref() != selected.as_slice() {
                return Err(SearchResultInvalid);
            }
            let scores = Float32Array::from_iter_values(rows.into_iter().map(|row| row.1));
            let mut rows = Self::scored_lane_rows(&keys, &scores, false, eligible, limit, source)?;
            if let Some((k, score)) = page {
                for row in &mut rows {
                    row.lexical = Some(row.score);
                    row.score = score(row.score);
                }
                rows = crate::retrieval::sorted(rows)?;
                rows.truncate(k);
            }
            // At the bound only the fetched subset is stable-key ordered;
            // telemetry explicitly records incomplete cutoff-tie coverage.
            return Ok(LexicalLane::Keys((
                rows,
                fetched,
                u64::from(unresolved),
                window > first,
            )));
        }
    }
    pub(super) fn lane_rows(
        batch: &RecordBatch,
        score_column: &str,
        distance: bool,
        eligible: &RowAddrMask,
    ) -> Result<Vec<Candidate>> {
        let scores = column::<Float32Array>(batch, score_column, SearchResultInvalid)?;
        Self::scored_lane_rows(batch, scores, distance, eligible, batch.num_rows(), None)
    }

    pub(super) fn scored_lane_rows(
        batch: &RecordBatch,
        scores: &Float32Array,
        distance: bool,
        eligible: &RowAddrMask,
        limit: usize,
        single_source: Option<&str>,
    ) -> Result<Vec<Candidate>> {
        // A cutoff tie can span thousands of keys. Borrow them until selection
        // and use the batch position to preserve input order on identical keys.
        type Ranked<'a> = (f64, crate::retrieval::Key<'a>, usize);
        if batch.num_rows() == 0 {
            return Ok(Vec::new());
        }
        let ids = ids(batch)?;
        let sources = strings(batch, "source_id");
        let roots = strings(batch, "root_id");
        let records = strings(batch, "record_id");
        let mut rows = Vec::with_capacity(batch.num_rows());
        for row in 0..batch.num_rows() {
            if !eligible.selected(ids.value(row)) {
                return Err(AuthorizationUnavailable);
            }
            let score = f64::from(scores.value(row)) * if distance { -1.0 } else { 1.0 };
            if !score.is_finite() {
                return Err(StorageUnavailable);
            }
            let root = roots?.value(row);
            let key = match single_source {
                Some(source) => (source, root, None),
                None => (sources?.value(row), root, Some(records?.value(row))),
            };
            rows.push((score, key, row));
        }
        let order = |a: &Ranked<'_>, b: &Ranked<'_>| {
            b.0.total_cmp(&a.0)
                .then_with(|| a.1.cmp(&b.1))
                .then(a.2.cmp(&b.2))
        };
        if limit < rows.len() {
            rows.select_nth_unstable_by(limit, order);
            rows.truncate(limit);
        }
        rows.sort_unstable_by(order);
        Ok(rows
            .into_iter()
            .map(|(score, (source, root, record), row)| Candidate {
                row_id: ids.value(row),
                source: source.into(),
                root: root.into(),
                record: record.map(str::to_owned),
                score,
                lexical: None,
                distance: None,
            })
            .collect())
    }
}

/// A maximum of 1 MiB of record text (64 × 16 KiB), in BM25 and key order.
pub(super) const IDENTIFIER_ROWS: usize = 64;
/// A page ends after the record that brings it to this many lines.
const IDENTIFIER_LINES: usize = 200;

/// What the cursor of an identifier search says: `start.left_out.signature`.
#[derive(Default)]
pub(super) struct IdentifierPage {
    /// How many candidates the pages before this one passed.
    pub(super) start: usize,
    /// Whether they left out lines.
    left_out: bool,
    signature: Vec<u8>,
}

impl IdentifierPage {
    pub(super) fn parse(cursor: Option<&str>) -> Result<Self> {
        let Some(cursor) = cursor else {
            return Ok(Self::default());
        };
        let parts: Vec<_> = cursor.splitn(4, '.').collect();
        let [start, left_out @ ("0" | "1"), signature] = parts[..] else {
            return Err(StaleCursor);
        };
        if start.len() > 3 || signature.len() != 64 {
            return Err(StaleCursor);
        }
        Ok(Self {
            start: start.parse().ok().filter(|&n| n > 0).ok_or(StaleCursor)?,
            left_out: left_out == "1",
            signature: hex::decode(signature).map_err(|_| StaleCursor)?,
        })
    }
}

impl PreparedReader {
    /// What the cursor after `passed`, the admitted candidates of all pages so
    /// far, signs besides the caller and the incarnation. It fits only the same
    /// question on the same publication with the same rights to them, so a page
    /// cannot miss a record that moved behind it.
    fn identifier_digest(
        &self,
        args: &QueryRequest,
        passed: &[Candidate],
        left_out: bool,
    ) -> Result<String> {
        let mut args = args.clone();
        args.search.cursor = None;
        args.search.deadline_ms = None;
        let passed: Vec<_> = passed
            .iter()
            .map(|r| (&r.source, &r.root, r.row_id))
            .collect();
        let publication = &self.manifest.publication_id;
        // Nobody is signed in to a public search, and no principal has this name.
        let caller = if self.current.public {
            "public".to_owned()
        } else {
            self.principal()?
        };
        let bound = (caller, publication, args, &passed, left_out);
        Ok(digest_json(&bound, Json::Compact))
    }

    /// Check admitted records in rank order before grouping, after the cursor.
    /// One extra key distinguishes exhaustion from a bounded miss without
    /// taking its text.
    pub(super) async fn identifier_hits(
        &self,
        rows: &mut Vec<Candidate>,
        args: &QueryRequest,
        unresolved_tie: bool,
        degraded: &mut Vec<Lane>,
    ) -> Result<(Vec<CheckedText>, IdentifierMatches)> {
        let query = args.search.query.as_deref().ok_or(InvalidArgument)?;
        let cap = args
            .search
            .excerpt_chars
            .unwrap_or(fyrr_core::limits::mcp::EXCERPT_CODEPOINTS);
        let limit = args.effective_limit() as usize;
        let page = IdentifierPage::parse(args.search.cursor.as_deref())?;
        let (offset, left_out) = (page.start, page.left_out);
        let config = &self.namespace.config;
        let candidates = std::mem::take(rows);
        if args.search.cursor.is_some() {
            let passed = candidates.get(..offset).ok_or(StaleCursor)?;
            let digest = self.identifier_digest(args, passed, left_out)?;
            if self.current.public {
                if digest["sha256:".len()..] != hex::encode(&page.signature) {
                    return Err(StaleCursor);
                }
            } else {
                let signed = self.cursor_mac_input(&digest);
                verify_hash(config, "cursor", &signed, &page.signature)?;
            }
        }
        // A tie beyond the index's fetch bound cannot prove which keys come first.
        let mut count = candidates.len().min(offset + IDENTIFIER_ROWS);
        if unresolved_tie && let Some(last) = candidates.last() {
            count = candidates
                .partition_point(|r| r.score > last.score)
                .min(count);
        }
        let mut seen = HashSet::new();
        let mut matches = Vec::new();
        let (mut lines, mut skipped, mut full) = (0, left_out, false);
        let mut next = offset;
        for stop in [4, 16, IDENTIFIER_ROWS] {
            let end = count.min(offset + stop);
            if full || next >= end {
                break;
            }
            let page = &candidates[next..end];
            let ids_to_read: Vec<_> = page.iter().map(|r| r.row_id).collect();
            let batch = self
                .rows_by_id(&ids_to_read, &[TextMatch::TEXT], PublicationInvalid)
                .await?;
            if ids(&batch)?.values().as_ref() != ids_to_read {
                return Err(StorageUnavailable);
            }
            let texts = strings(&batch, TextMatch::TEXT)?;
            for (i, row) in page.iter().enumerate() {
                next += 1;
                let text = texts.value(i);
                let Some(found) = crate::excerpt::identifier(text, query, cap) else {
                    continue;
                };
                if args.members.group_documents != Some(false)
                    && !seen.insert((&row.source, &row.root))
                {
                    skipped = true;
                    continue;
                }
                rows.push(Candidate {
                    lexical: Some(row.score),
                    ..row.clone()
                });
                lines += found.1.len();
                matches.push((text.to_owned(), found));
                full = matches.len() == limit || lines >= IDENTIFIER_LINES;
                if full {
                    break;
                }
            }
        }
        let more = candidates.len() > next || unresolved_tie;
        if more && !full {
            degraded.push(Lane::Lexical);
        }
        let goes_on =
            more && next > offset && next < fyrr_core::limits::mcp::MAX_LISTING_WINDOW as usize;
        // Hits past `text_hits` show no line.
        let silent = args
            .search
            .text_hits
            .is_some_and(|n| matches.len() > n as usize);
        skipped |= silent || (more && !goes_on);
        let cursor = if goes_on {
            let digest = self.identifier_digest(args, &candidates[..next], skipped)?;
            // A public reader may have no hashing key, and its digest covers only
            // what everybody may read.
            let signature = if self.current.public {
                digest
            } else {
                hash_principal(config, "cursor", &self.cursor_mac_input(&digest))?
            };
            // Both prefixes, `sha256:` and `cursor:`, have seven characters.
            Some(format!("{next}.{}.{}", u8::from(skipped), &signature[7..]))
        } else {
            None
        };
        Ok((matches, IdentifierMatches::new(skipped, cursor)))
    }
}
