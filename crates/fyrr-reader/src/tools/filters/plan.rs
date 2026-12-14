//! Choose the order of validated scalar text filters before the executor
//! groups adjacent conjunctions. Estimates never decide which rows match.

use super::{AttributeType, Condition, ContainsScan, ContainsStep, PreparedReader};
use crate::generation::GenerationState;
use fyrr_core::attributes::analyzer::Tokenizer;
use lance_index::scalar::inverted::tokenizer::document_tokenizer::LanceTokenizer;
use std::ops::{Range, RangeInclusive};

/// One list of terms for the entire lookup. Each candidate keeps its
/// original position even when an intervening OR is too wide to move.
struct MatchTerms {
    terms: Vec<String>,
    leading: usize,
    candidates: Vec<(RangeInclusive<usize>, Range<usize>, bool)>,
}

impl MatchTerms {
    fn collect<'a>(
        tokenizer: &mut dyn LanceTokenizer,
        mut clauses: impl Iterator<Item = (&'a str, bool)>,
        cached: bool,
    ) -> Option<Self> {
        let offset = usize::from(cached);
        let mut terms = Vec::new();
        // Keep a cached first OR in place. Both it and the OR we
        // narrow must be unable to join a neighboring conjunction.
        for _ in 0..=offset {
            let (text, false) = clauses.next()? else {
                return None;
            };
            terms.clear();
            let mut stream = tokenizer.token_stream_for_search(text);
            // Three tokens already guarantee four slots in the scan budget.
            while terms.len() < 3
                && let Some(term) = stream.try_next().ok()?
            {
                terms.push(term.text.clone());
            }
            if terms.len() < 2 {
                return None;
            }
        }
        let leading = terms.len();
        let slots = usize::try_from(ContainsScan::term_slots(leading as u64)).ok()?;
        let mut candidates = Vec::new();
        for (i, (text, all)) in clauses.enumerate() {
            let start = terms.len();
            let mut stream = tokenizer.token_stream_for_search(text);
            while terms.len() - start <= slots
                && let Some(term) = stream.try_next().ok()?
            {
                terms.push(term.text.clone());
            }
            let count = terms.len() - start;
            if count > slots {
                terms.truncate(start);
            } else if count > 0 {
                candidates.push((offset..=offset + i + 1, start..terms.len(), all));
            }
            // Cross only multi-term ORs. A wider OR may stay put while
            // a later, cheaper match moves in front of it.
            if all || count < 2 {
                break;
            }
        }
        (!candidates.is_empty()).then_some(Self {
            terms,
            leading,
            candidates,
        })
    }

    /// An OR covers at least its most frequent term. A later match
    /// must be sparse relative to both that lower bound and this grant.
    fn choose(self, counts: &[usize], rows: u64) -> Option<(RangeInclusive<usize>, u64)> {
        let broad = *counts[..self.leading].iter().max()? as u64;
        let threshold = broad.min(rows).div_ceil(10);
        self.candidates
            .into_iter()
            .find_map(|(rotation, range, all)| {
                let counts = &counts[range];
                // Upper bounds hold even for duplicate terms.
                let rare = if all {
                    *counts.iter().min()?
                } else {
                    counts.iter().copied().fold(0, usize::saturating_add)
                } as u64;
                (rare < broad && rare <= threshold).then_some((rotation, broad))
            })
    }
}

impl PreparedReader {
    /// Only plan ahead on a warm mirror, where an extra posting list
    /// cannot cost a remote read. Both analyzers split on spaces.
    fn scalar_tokenizer(&self, attribute: &str) -> Option<Box<dyn LanceTokenizer>> {
        if self.generation_state != GenerationState::WarmReady
            || !matches!(
                self.manifest.settings.namespace.attributes.get(attribute),
                Some(AttributeType::String)
            )
        {
            return None;
        }
        let analyzer = self.full_text_analyzer(attribute);
        if !matches!(
            analyzer.tokenizer,
            Tokenizer::Simple | Tokenizer::Whitespace
        ) {
            return None;
        }
        Some(
            self.generation
                .publication
                .tokenizers
                .get(analyzer)
                .ok()?
                .box_clone(),
        )
    }

    /// Both filter execution and single-field ranking use the same
    /// selectivity bounds and the same memory limit as the original OR.
    pub(crate) async fn selective_match<'a>(
        &self,
        attribute: &str,
        any: &'a str,
        candidates: impl Iterator<Item = (&'a str, bool)>,
    ) -> Option<(RangeInclusive<usize>, u64)> {
        let rows = self.selected_rows().max_len()?;
        let mut candidates = candidates.peekable();
        candidates.peek()?;
        if rows == 0 {
            return None;
        }
        let mut tokenizer = self.scalar_tokenizer(attribute)?;
        let cached = self.cached_union(attribute, any).await;
        let clauses = std::iter::once((any, false)).chain(candidates);
        let terms = MatchTerms::collect(&mut *tokenizer, clauses, cached)?;
        let counts = self.match_frequencies(attribute, &terms.terms).await?;
        terms.choose(
            &counts,
            if cached {
                Self::broad_threshold(rows)
            } else {
                rows
            },
        )
    }

    /// Preserve the relative order of all other scans. Group lazily so
    /// that an empty mask still short-circuits the remaining conditions.
    pub(crate) async fn contains_steps<'a>(
        &'a self,
        validated: &'a mut [Condition<'_>],
    ) -> impl Iterator<Item = ContainsStep<'a>> + 'a {
        if let [(first, any, false), rest @ ..] = &*validated {
            let candidates = rest
                .iter()
                .take_while(|(condition, _, _)| condition.attribute == first.attribute)
                .map(|&(_, text, all)| (text, all));
            if let Some((rotation, _)) = self
                .selective_match(&first.attribute, any, candidates)
                .await
            {
                validated[rotation].rotate_right(1);
            }
        }
        let mut remaining = &*validated;
        std::iter::from_fn(move || {
            let attribute = remaining.first()?.0.attribute.as_str();
            let count = self.conjunction_len(attribute, remaining).max(1);
            let (conditions, rest) = remaining.split_at(count);
            remaining = rest;
            Some(ContainsStep {
                attribute,
                conditions,
            })
        })
    }

    /// A single-token OR can join an AND. A tokenless condition must
    /// still match nothing, even next to a real word.
    fn conjunction_len(&self, attribute: &str, conditions: &[Condition<'_>]) -> usize {
        if conditions
            .get(1)
            .is_none_or(|(next, _, _)| next.attribute != attribute)
        {
            return 0;
        }
        let Some(mut tokenizer) = self.scalar_tokenizer(attribute) else {
            return 0;
        };
        conditions
            .iter()
            .take_while(|(condition, text, all)| {
                if condition.attribute != attribute {
                    return false;
                }
                let mut stream = tokenizer.token_stream_for_search(text);
                matches!(stream.try_next(), Ok(Some(_)))
                    && (*all || matches!(stream.try_next(), Ok(None)))
            })
            .count()
    }
}
