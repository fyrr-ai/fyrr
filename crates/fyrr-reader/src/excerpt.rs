//! Anchored excerpt passages: sentence windows over byte spans, scored by the
//! query's terms they hold, its tokens as the index analyzer of the namespace
//! cuts them; offsets and the cap count codepoints.
use fyrr_core::attributes::analyzer::{Analyzer, Tokenizer};
use fyrr_core::config::NamespaceConfig;
use fyrr_core::limits::mcp::MAX_HIGHLIGHTS;
use fyrr_core::mcp::{Excerpt, IdentifierLine, Snippet};
use lance_index::scalar::InvertedIndexParams;
use lance_index::scalar::inverted::tokenizer::document_tokenizer::LanceTokenizer;
use std::sync::Arc;

/// The analyzer of the full-text index of `searchable_text`, which the writer
/// builds the index with and highlights and excerpts match with: the `analyzer`
/// of the namespace.
pub fn fts_params(namespace: &NamespaceConfig) -> lance_core::Result<InvertedIndexParams> {
    Ok(analyzer_params(&namespace.settings.analyzer)?
        .with_position(namespace.settings.fts_positions))
}

/// The parameters of a full-text index with an analyzer, without positions. A
/// language stems the terms and removes its stop words; a list of stop words
/// replaces the language's.
pub fn analyzer_params(analyzer: &Analyzer) -> lance_core::Result<InvertedIndexParams> {
    let mut fts = InvertedIndexParams::default()
        .base_tokenizer(
            match analyzer.tokenizer {
                Tokenizer::Simple => "simple",
                Tokenizer::Whitespace => "whitespace",
                Tokenizer::Unicode => "icu",
                Tokenizer::Ngram => "ngram",
            }
            .into(),
        )
        .with_position(false)
        .max_token_length(Some(analyzer.max_token_length as usize))
        .lower_case(true)
        .stem(analyzer.language.is_some())
        .remove_stop_words(analyzer.language.is_some() || analyzer.stop_words.is_some())
        .custom_stop_words(analyzer.stop_words.clone())
        .ascii_folding(analyzer.ascii_folding);
    if let Some(language) = analyzer.language {
        fts = fts.language(language.lance_name())?;
    }
    if analyzer.tokenizer == Tokenizer::Ngram {
        fts = fts
            .ngram_min_length(analyzer.ngram_min_length)
            .ngram_max_length(analyzer.ngram_max_length)
            .ngram_prefix_only(analyzer.prefix_only);
    }
    Ok(fts)
}

/// The tokenizers of a generation's analyzers, each built at its first use and
/// cloned after it: an analyzer is fixed for a publication, building one with a
/// language allocates its stop words (the `unicode` tokenizer those of every
/// language), and a clone shares them.
#[derive(Debug, Default)]
pub(crate) struct Tokenizers(std::sync::Mutex<Vec<(Analyzer, Arc<dyn LanceTokenizer>)>>);
impl Tokenizers {
    /// The tokenizer of `analyzer`, as the index cuts and reduces its terms;
    /// `box_clone` it to tokenize.
    pub(crate) fn get(&self, analyzer: &Analyzer) -> lance_core::Result<Arc<dyn LanceTokenizer>> {
        let mut built = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some((_, tokenizer)) = built.iter().find(|(known, _)| known == analyzer) {
            return Ok(tokenizer.clone());
        }
        let tokenizer: Arc<dyn LanceTokenizer> = analyzer_params(analyzer)?.build()?.into();
        built.push((analyzer.clone(), tokenizer.clone()));
        Ok(tokenizer)
    }
}

/// How many tokens `tokenizer`, the tokenizer of an index, cuts the search
/// `text` into, each repeat counted: the terms a full-text search of it looks up.
pub(crate) fn search_tokens(tokenizer: &dyn LanceTokenizer, text: &str) -> Result<u64, String> {
    let mut tokenizer = tokenizer.box_clone();
    let mut stream = tokenizer.token_stream_for_search(text);
    let mut tokens = 0;
    while stream.try_next()?.is_some() {
        tokens += 1;
    }
    Ok(tokens)
}

/// The tokens of `query` as the index analyzer cuts and reduces them, sorted
/// and without duplicates.
fn query_terms(tokenizer: &mut dyn LanceTokenizer, query: &str) -> Result<Vec<String>, String> {
    let mut terms = Vec::new();
    let mut stream = tokenizer.token_stream_for_search(query);
    while let Some(token) = stream.try_next()? {
        terms.push(token.text.clone());
    }
    drop(stream);
    terms.sort_unstable();
    terms.dedup();
    Ok(terms)
}

fn codepoints(text: &str) -> u32 {
    let Ok(count) = u32::try_from(text.chars().count()) else {
        unreachable!("admitted excerpt codepoint bound");
    };
    count
}

/// One scored field of one query, including the spellings sent to Lance.
/// Unlike sentence selection, this also handles overlapping n-grams.
pub(crate) struct FieldTerms {
    pub(crate) field: String,
    tokenizer: Box<dyn LanceTokenizer>,
    terms: Vec<String>,
    all: bool,
}

impl FieldTerms {
    pub(crate) fn new(
        field: &str,
        tokenizer: &dyn LanceTokenizer,
        query: &str,
        all: bool,
    ) -> Result<Self, String> {
        let mut tokenizer = tokenizer.box_clone();
        let terms = query_terms(tokenizer.as_mut(), query)?;
        Ok(Self {
            field: field.into(),
            tokenizer,
            terms,
            all,
        })
    }

    pub(crate) fn snippet(
        &self,
        text: &str,
        index: Option<u32>,
        cap: u32,
    ) -> Result<Option<Snippet>, String> {
        if self.terms.is_empty() || text.is_empty() {
            return Ok(None);
        }
        let mut tokenizer = self.tokenizer.box_clone();
        let mut stream = tokenizer.token_stream_for_doc(text);
        let mut missing = if self.all { self.terms.len() } else { 0 };
        let mut seen = vec![false; missing];
        let mut window = None;
        let mut ranges = Vec::new();
        let cap = cap as usize;
        while let Some(token) = stream.try_next()? {
            let (from, to) = (token.offset_from, token.offset_to);
            if missing == 0 && window.is_some_and(|(_, end)| from >= end) {
                break;
            }
            let Ok(term) = self.terms.binary_search(&token.text) else {
                continue;
            };
            // "all" must hold in this value, even outside the snippet.
            if missing > 0 && !seen[term] {
                seen[term] = true;
                missing -= 1;
            }
            if window.is_none() {
                let width = text[from..to].chars().count();
                if width > cap {
                    continue;
                }
                let before = (cap / 3).min(cap - width);
                let start = text[..from]
                    .char_indices()
                    .rev()
                    .take(before)
                    .last()
                    .map_or(from, |(at, _)| at);
                let end = text[start..]
                    .char_indices()
                    .nth(cap)
                    .map_or(text.len(), |(at, _)| start + at);
                window = Some((start, end));
            }
            // Tokenize the original value, never a clipped prefix or suffix.
            if let Some((start, end)) = window
                && from >= start
                && to <= end
                && ranges.len() < MAX_HIGHLIGHTS
            {
                let local = codepoints(&text[start..from]);
                ranges.push([local, local + codepoints(&text[from..to])]);
            }
            if missing == 0 && ranges.len() == MAX_HIGHLIGHTS {
                break;
            }
        }
        Ok(window.filter(|_| missing == 0).map(|(start, end)| Snippet {
            field: self.field.clone(),
            index,
            text: text[start..end].to_owned(),
            ranges,
        }))
    }
}

/// Plain-analyzer fast path for `Simple` and `Whitespace` without stemming,
/// stop words, or ASCII folding: matches Lance's tokenizer + `RemoveLongFilter`
/// + `LowerCaser` directly over slices without cloning the tokenizer per hit.
struct FastPlain {
    simple: bool,
    max_token_bytes: usize,
    min_term_bytes: usize,
    max_term_bytes: usize,
    first_ascii: [u64; 2],
}

impl FastPlain {
    fn from_analyzer(analyzer: &Analyzer, terms: &[String]) -> Option<Self> {
        // Exhaustive destructuring ensures any new Analyzer field is reviewed
        // before it can silently bypass the full Lance analyzer pipeline.
        let Analyzer {
            tokenizer,
            language: None,
            stop_words: None,
            ascii_folding: false,
            max_token_length,
            ngram_min_length: _,
            ngram_max_length: _,
            prefix_only: _,
        } = analyzer
        else {
            return None;
        };
        if !matches!(tokenizer, Tokenizer::Simple | Tokenizer::Whitespace) {
            return None;
        }
        let mut min_term_bytes = usize::MAX;
        let mut max_term_bytes = 0usize;
        let mut first_ascii = [0u64; 2];
        for term in terms {
            min_term_bytes = min_term_bytes.min(term.len());
            max_term_bytes = max_term_bytes.max(term.len());
            if let Some(&b) = term.as_bytes().first()
                && b < 0x80
            {
                first_ascii[usize::from(b >= 64)] |= 1u64 << (b & 63);
            }
        }
        Some(Self {
            simple: *tokenizer == Tokenizer::Simple,
            max_token_bytes: *max_token_length as usize,
            min_term_bytes,
            max_term_bytes,
            first_ascii,
        })
    }

    fn next_token(&self, text: &str, pos: &mut usize) -> Option<(usize, usize)> {
        let bytes = text.as_bytes();
        if self.simple {
            while *pos < bytes.len() {
                let b = bytes[*pos];
                if b < 0x80 {
                    if b.is_ascii_alphanumeric() {
                        break;
                    }
                    *pos += 1;
                } else {
                    let ch = text[*pos..].chars().next()?;
                    if ch.is_alphanumeric() {
                        break;
                    }
                    *pos += ch.len_utf8();
                }
            }
            if *pos >= bytes.len() {
                return None;
            }
            let start = *pos;
            while *pos < bytes.len() {
                let b = bytes[*pos];
                if b < 0x80 {
                    if b.is_ascii_alphanumeric() {
                        *pos += 1;
                    } else {
                        break;
                    }
                } else {
                    let ch = text[*pos..].chars().next()?;
                    if ch.is_alphanumeric() {
                        *pos += ch.len_utf8();
                    } else {
                        break;
                    }
                }
            }
            Some((start, *pos))
        } else {
            while *pos < bytes.len() && bytes[*pos].is_ascii_whitespace() {
                *pos += 1;
            }
            if *pos >= bytes.len() {
                return None;
            }
            let start = *pos;
            while *pos < bytes.len() && !bytes[*pos].is_ascii_whitespace() {
                *pos += 1;
            }
            Some((start, *pos))
        }
    }

    fn match_token(&self, raw: &str, terms: &[String], scratch: &mut String) -> Option<usize> {
        if raw.len() >= self.max_token_bytes {
            return None;
        }
        if raw.is_ascii() {
            if raw.len() < self.min_term_bytes || raw.len() > self.max_term_bytes {
                return None;
            }
            let first = raw.as_bytes()[0].to_ascii_lowercase();
            if (self.first_ascii[usize::from(first >= 64)] & (1u64 << (first & 63))) == 0 {
                return None;
            }
            if raw.len() <= 64 {
                let mut buf = [0u8; 64];
                for (dst, &src) in buf[..raw.len()].iter_mut().zip(raw.as_bytes()) {
                    *dst = src.to_ascii_lowercase();
                }
                let lower = &buf[..raw.len()];
                terms.binary_search_by(|t| t.as_bytes().cmp(lower)).ok()
            } else {
                scratch.clear();
                scratch.push_str(raw);
                scratch.make_ascii_lowercase();
                terms.binary_search(scratch).ok()
            }
        } else {
            scratch.clear();
            for ch in raw.chars() {
                scratch.extend(ch.to_lowercase());
            }
            terms.binary_search(scratch).ok()
        }
    }
}

/// The query of an excerpt: the tokens of the index analyzer, sorted and without
/// duplicates; the bit of a term in a window is its position here.
pub(crate) struct Terms {
    terms: Vec<String>,
    tokenizer: Box<dyn LanceTokenizer>,
    kind: Tokenizer,
    fast: Option<FastPlain>,
}
impl Terms {
    /// The terms of `query` as `tokenizer`, the tokenizer of the index, cuts them;
    /// `analyzer` is the namespace analyzer it was built with.
    ///
    /// `fyrr_core` refuses the `ngram` tokenizer for the text at `namespace.analyzer`,
    /// in a configuration file, and in the stored settings of a namespace
    /// (`NamespaceSettings::validate`, run when the policy artifact is read), and
    /// an excerpt is only ever of `searchable_text`: no n-gram tokenizer reaches
    /// `Terms`. N-gram tokens would match every sentence and cost a window per
    /// n-gram, so selection must not be given one.
    pub(crate) fn new(
        tokenizer: &dyn LanceTokenizer,
        analyzer: &Analyzer,
        query: &str,
    ) -> Result<Self, String> {
        let mut tokenizer = tokenizer.box_clone();
        let terms = query_terms(tokenizer.as_mut(), query)?;
        let fast = FastPlain::from_analyzer(analyzer, &terms);
        Ok(Self {
            terms,
            tokenizer,
            kind: analyzer.tokenizer,
            fast,
        })
    }
    pub(crate) fn select(&self, text: &str, cap: u32) -> Result<Excerpt, String> {
        let mut matcher = match &self.fast {
            Some(fast) => Matcher::Plain {
                terms: &self.terms,
                fast,
                scratch: String::new(),
            },
            None => Matcher::Analyzed {
                terms: &self.terms,
                tokenizer: self.tokenizer.box_clone(),
            },
        };
        select(&mut matcher, self.kind, text, cap)
    }
    /// Sets the match ranges of `excerpt`, a passage of `record`: the tokens of the
    /// record, as the index analyzer cuts and reduces them, that lie whole in the
    /// passage and equal a term. A token the passage cuts is not marked.
    pub(crate) fn highlight(&self, record: &str, excerpt: &mut Excerpt) -> Result<(), String> {
        // A query without terms marks nothing, without tokenizing the record.
        if self.terms.is_empty() {
            excerpt.highlights = Some(Vec::new());
            return Ok(());
        }
        let mut chars = record.chars();
        let mut skip = |count: u32| {
            if count > 0 {
                chars.nth(count as usize - 1);
            }
            record.len() - chars.as_str().len()
        };
        let from = skip(excerpt.start);
        let to = skip(excerpt.end - excerpt.start);
        // The record is tokenized from `head` to `tail`, outside the passage, so a
        // token that crosses an edge of the passage starts before it or ends after
        // it and is not marked. `simple` and `whitespace` end a token at the first
        // character of another class (not a letter or digit; ASCII white space),
        // whatever came before: one character beyond each edge is enough. `unicode`
        // segments a run of Chinese, Japanese or Thai letters from the start of the
        // run, so its slice runs from the ASCII white space before the passage to
        // the one after it, included: no run goes on across ASCII white space, and
        // the segmenter starts over at it. Other white space (U+00A0, U+202F) may
        // be inside a token.
        let (head, tail) = if matches!(self.kind, Tokenizer::Simple | Tokenizer::Whitespace) {
            (
                record[..from]
                    .char_indices()
                    .next_back()
                    .map_or(0, |(at, _)| at),
                record[to..]
                    .chars()
                    .next()
                    .map_or(to, |c| to + c.len_utf8()),
            )
        } else {
            (
                record[..from]
                    .rfind(|c: char| c.is_ascii_whitespace())
                    .unwrap_or(0),
                record[to..]
                    .find(|c: char| c.is_ascii_whitespace())
                    .map_or(record.len(), |at| to + at + 1),
            )
        };
        let mut ranges = Vec::new();
        let slice = &record[head..tail];
        if let Some(fast) = &self.fast {
            let mut pos = 0;
            let mut scratch = String::new();
            while ranges.len() < MAX_HIGHLIGHTS
                && let Some((token_from, token_to)) = fast.next_token(slice, &mut pos)
            {
                let (at, end) = (head + token_from, head + token_to);
                if at < from || end > to {
                    continue;
                }
                if fast
                    .match_token(&slice[token_from..token_to], &self.terms, &mut scratch)
                    .is_some()
                {
                    let start = excerpt.start + codepoints(&record[from..at]);
                    ranges.push([start, start + codepoints(&record[at..end])]);
                }
            }
        } else {
            let mut tokenizer = self.tokenizer.box_clone();
            let mut stream = tokenizer.token_stream_for_doc(slice);
            while ranges.len() < MAX_HIGHLIGHTS
                && let Some(token) = stream.try_next()?
            {
                let (at, end) = (head + token.offset_from, head + token.offset_to);
                if at < from || end > to || self.terms.binary_search(&token.text).is_err() {
                    continue;
                }
                let start = excerpt.start + codepoints(&record[from..at]);
                ranges.push([start, start + codepoints(&record[at..end])]);
            }
        }
        excerpt.highlights = Some(ranges);
        Ok(())
    }
}

fn select(
    matcher: &mut Matcher<'_>,
    kind: Tokenizer,
    text: &str,
    cap: u32,
) -> Result<Excerpt, String> {
    let cap = cap as usize;
    // A query without terms matches nothing: the head of the text, as the
    // fallback would find it, without tokenizing the text.
    if matcher.terms() == 0 {
        return Ok(head(text, cap));
    }
    let spans = sentence_spans(text);
    let words = matcher.terms().div_ceil(64);
    let mut matches = vec![0u64; words * spans.len()];
    let mut skipped = false;
    for (index, span) in spans.iter().enumerate() {
        if span.end_cp - span.start_cp <= cap {
            matcher.fill(
                &text[span.start..span.end],
                &mut matches[index * words..(index + 1) * words],
            )?;
        } else {
            skipped = true;
        }
    }
    let mut best = None;
    let mut counts = vec![0usize; matcher.terms()];
    let (mut left, mut score) = (0, 0);
    // Each sentence enters and leaves once. A redundant left edge never
    // helps a later window: its newer copies expire after that edge does.
    for (right, end) in spans.iter().enumerate() {
        for term in bit_indices(&matches[right * words..(right + 1) * words]) {
            score += usize::from(counts[term] == 0);
            counts[term] += 1;
        }
        while left <= right {
            let bits = &matches[left * words..(left + 1) * words];
            let too_long = end.end_cp - spans[left].start_cp > cap;
            let redundant = left < right && bit_indices(bits).all(|term| counts[term] > 1);
            if !too_long && !redundant {
                break;
            }
            for term in bit_indices(bits) {
                counts[term] -= 1;
                score -= usize::from(counts[term] == 0);
            }
            left += 1;
        }
        if left <= right && score != 0 {
            let span = &spans[left];
            let length = end.end_cp - span.start_cp;
            let candidate = (
                score,
                std::cmp::Reverse(length),
                std::cmp::Reverse(span.start_cp),
                left,
                right,
            );
            if best.is_none_or(|best| candidate > best) {
                best = Some(candidate);
            }
        }
    }
    if let Some((_, _, _, mut left, mut right)) = best {
        loop {
            let mut changed = false;
            if right + 1 < spans.len() && spans[right + 1].end_cp - spans[left].start_cp <= cap {
                right += 1;
                changed = true;
            }
            if left > 0 && spans[right].end_cp - spans[left - 1].start_cp <= cap {
                left -= 1;
                changed = true;
            }
            if !changed {
                break;
            }
        }
        let mut excerpt = passage(
            text,
            spans[left].start,
            spans[right].end,
            spans[left].start_cp,
            spans[right].end_cp,
        );
        // A sentence can expose part of a token as a word. Keep the chosen
        // passage, but check the record before marking a partial prefix.
        if spans[left].start == 0
            && spans[right].end < text.len()
            && kind != Tokenizer::Simple
            && !can_tokenize_by_sentence(kind, text, &spans)
        {
            let record_matches = &mut matches[..words];
            record_matches.fill(0);
            matcher.fill(text, record_matches)?;
            excerpt.head_only = record_matches.iter().all(|word| *word == 0);
        }
        return Ok(excerpt);
    }
    if !skipped && can_tokenize_by_sentence(kind, text, &spans) {
        return Ok(head(text, cap));
    }
    let mut covered = vec![0u64; words];
    matcher.fallback(text, cap, &mut covered)
}

fn can_tokenize_by_sentence(kind: Tokenizer, text: &str, spans: &[Span]) -> bool {
    // At ASCII white space between sentences every tokenizer ends a token
    // and starts over, so the record and its sentences have the same tokens. Other
    // white space, such as a no-break space after a full stop, may be inside a
    // `whitespace` or `unicode` token that crosses the edge. `unicode` also
    // joins a combining mark (U+093E, U+0345) that starts a sentence to the
    // space before it, which can make a token of them: there a sentence must
    // start with an ASCII character.
    let starts = spans.iter().map(|span| span.start).chain([text.len()]);
    let ends = std::iter::once(0).chain(spans.iter().map(|span| span.end));
    let space = |gap: &str| gap.bytes().all(|byte| byte.is_ascii_whitespace());
    (kind != Tokenizer::Unicode
        || spans
            .iter()
            .all(|span| text.as_bytes()[span.start].is_ascii()))
        && starts
            .zip(ends)
            .all(|(start, end)| space(&text[end..start]))
}

/// Every physical line with the whole name, or a window of a line longer than
/// `cap` from around its first occurrence. The excerpt is the first line that
/// fits. Offsets count the original CRLF as two codepoints, outside the passage.
pub(crate) fn identifier(
    text: &str,
    query: &str,
    cap: u32,
) -> Option<(Excerpt, Vec<IdentifierLine>)> {
    let name = |c: char| c == '_' || c.is_alphanumeric();
    let mut before = 0;
    let mut first = None;
    let mut lines = Vec::new();
    for raw in text.split_inclusive('\n') {
        let line = raw
            .strip_suffix("\r\n")
            .or_else(|| raw.strip_suffix('\n'))
            .unwrap_or(raw);
        if let Some((pos, _)) = line.match_indices(query).find(|&(i, _)| {
            !line[..i].ends_with(name) && !line[i + query.len()..].starts_with(name)
        }) {
            let fits = codepoints(line) <= cap;
            let room = cap.saturating_sub(codepoints(query)) as usize / 2;
            let from = if fits {
                0
            } else {
                let window = line[..pos].char_indices().rev().take(room);
                window.last().map_or(pos, |(at, _)| at)
            };
            if fits {
                first.get_or_insert(lines.len());
            }
            lines.push(IdentifierLine {
                start: before + codepoints(&line[..from]),
                text: line[from..].chars().take(cap as usize).collect(),
            });
        }
        before += codepoints(raw);
    }
    let IdentifierLine { start, text } = lines.get(first.unwrap_or(0))?.clone();
    let excerpt = Excerpt {
        end: start + codepoints(&text),
        start,
        text,
        head_only: false,
        highlights: None,
    };
    Some((excerpt, lines))
}

/// No query term matched. Show the first `cap` codepoints of `text`.
fn head(text: &str, cap: usize) -> Excerpt {
    let end = text
        .char_indices()
        .nth(cap)
        .map_or(text.len(), |(at, _)| at);
    Excerpt {
        head_only: end < text.len(),
        ..passage(text, 0, end, 0, text[..end].chars().count())
    }
}

enum Matcher<'a> {
    Plain {
        terms: &'a [String],
        fast: &'a FastPlain,
        scratch: String,
    },
    Analyzed {
        terms: &'a [String],
        tokenizer: Box<dyn LanceTokenizer>,
    },
}
impl Matcher<'_> {
    fn terms(&self) -> usize {
        match self {
            Self::Plain { terms, .. } | Self::Analyzed { terms, .. } => terms.len(),
        }
    }
    /// Sets the bit of every term that a token of `text` equals.
    fn fill(&mut self, text: &str, bits: &mut [u64]) -> Result<(), String> {
        match self {
            Self::Plain {
                terms,
                fast,
                scratch,
            } => {
                let mut pos = 0;
                while let Some((from, to)) = fast.next_token(text, &mut pos) {
                    if let Some(term) = fast.match_token(&text[from..to], terms, scratch) {
                        bits[term / 64] |= 1u64 << (term % 64);
                    }
                }
            }
            Self::Analyzed { terms, tokenizer } => {
                let mut stream = tokenizer.token_stream_for_doc(text);
                while let Some(token) = stream.try_next()? {
                    if let Ok(term) = terms.binary_search(&token.text) {
                        bits[term / 64] |= 1u64 << (term % 64);
                    }
                }
            }
        }
        Ok(())
    }
    /// The window of `cap` codepoints with the most distinct terms.
    fn fallback(&mut self, text: &str, cap: usize, covered: &mut [u64]) -> Result<Excerpt, String> {
        // No sentence window within the cap holds a term: score windows around
        // the tokens of the whole text. Offsets are needed only on this
        // fallback, and ASCII text needs no codepoint-to-byte map.
        let ascii = text.is_ascii();
        let offsets = if ascii {
            Vec::new()
        } else {
            text.char_indices()
                .map(|(byte, _)| byte)
                .chain([text.len()])
                .collect::<Vec<_>>()
        };
        let length = if ascii { text.len() } else { offsets.len() - 1 };
        let byte = |cp: usize| if ascii { cp } else { offsets[cp] };
        let codepoint = |byte: usize| {
            if ascii {
                byte
            } else {
                offsets.partition_point(|at| *at < byte)
            }
        };
        // The codepoint range and the term of every matching token, in order.
        let mut found = Vec::new();
        match self {
            Self::Plain {
                terms,
                fast,
                scratch,
            } => {
                let mut pos = 0;
                while let Some((from, to)) = fast.next_token(text, &mut pos) {
                    if let Some(term) = fast.match_token(&text[from..to], terms, scratch) {
                        found.push((codepoint(from), codepoint(to), term));
                    }
                }
            }
            Self::Analyzed { terms, tokenizer } => {
                let mut stream = tokenizer.token_stream_for_doc(text);
                while let Some(token) = stream.try_next()? {
                    if let Ok(term) = terms.binary_search(&token.text) {
                        found.push((
                            codepoint(token.offset_from),
                            codepoint(token.offset_to),
                            term,
                        ));
                    }
                }
            }
        }
        // A matching token longer than the cap still counts as a match.
        if found.is_empty() {
            return Ok(head(text, cap));
        }
        found.sort_unstable();
        let mut starts = vec![0];
        for (from, _, _) in &found {
            starts.push(from.saturating_sub(cap / 3).min(length.saturating_sub(cap)));
            starts.push(*from);
        }
        starts.sort_unstable();
        starts.dedup();
        let mut best = (0usize, std::cmp::Reverse(0usize));
        for start in starts {
            covered.fill(0);
            let end = (start + cap).min(length);
            let first = found.partition_point(|(from, _, _)| *from < start);
            for (_, to, term) in found[first..].iter().take_while(|(from, _, _)| *from < end) {
                if *to <= end {
                    covered[term / 64] |= 1u64 << (term % 64);
                }
            }
            let score = covered
                .iter()
                .map(|w| w.count_ones() as usize)
                .sum::<usize>();
            best = best.max((score, std::cmp::Reverse(start)));
        }
        let start = best.1.0;
        let end = (start + cap).min(length);
        Ok(passage(text, byte(start), byte(end), start, end))
    }
}

fn bit_indices(bits: &[u64]) -> impl Iterator<Item = usize> + '_ {
    bits.iter().enumerate().flat_map(|(word, bits)| {
        let mut remaining = *bits;
        std::iter::from_fn(move || {
            if remaining == 0 {
                return None;
            }
            let bit = remaining.trailing_zeros() as usize;
            remaining &= remaining - 1;
            Some(word * 64 + bit)
        })
    })
}

fn passage(text: &str, start: usize, end: usize, start_cp: usize, end_cp: usize) -> Excerpt {
    let (Ok(start_cp), Ok(end_cp)) = (u32::try_from(start_cp), u32::try_from(end_cp)) else {
        unreachable!("admitted record codepoint bound");
    };
    Excerpt {
        text: text[start..end].to_owned(),
        start: start_cp,
        end: end_cp,
        head_only: false,
        highlights: None,
    }
}

struct Span {
    start: usize,
    end: usize,
    start_cp: usize,
    end_cp: usize,
}
fn sentence_spans(text: &str) -> Vec<Span> {
    if text.is_ascii() {
        return ascii_sentence_spans(text);
    }
    let mut spans = Vec::new();
    let mut start = 0;
    let mut start_cp = 0;
    let mut end_cp = 0;
    let mut iter = text.char_indices().enumerate().peekable();
    while let Some((cp, (at, c))) = iter.next() {
        end_cp = cp + 1;
        let mut boundary = if matches!(c, '.' | '!' | '?')
            && iter.peek().is_none_or(|(_, (_, c))| c.is_whitespace())
        {
            Some((at + c.len_utf8(), cp + 1))
        } else {
            None
        };
        if c == '\n' && boundary.is_none() {
            for (cp, (at, c)) in iter.clone() {
                if !c.is_whitespace() {
                    break;
                }
                if c == '\n' {
                    boundary = Some((at + 1, cp + 1));
                }
            }
        }
        if let Some((end, cp)) = boundary {
            while iter.peek().is_some_and(|(_, (at, _))| *at < end) {
                iter.next();
            }
            end_cp = cp;
            push_span(text, &mut spans, start, end, start_cp, cp);
            start = end;
            start_cp = cp;
        }
    }
    push_span(text, &mut spans, start, text.len(), start_cp, end_cp);
    spans
}
fn ascii_sentence_spans(text: &str) -> Vec<Span> {
    let bytes = text.as_bytes();
    // char::is_whitespace includes vertical tab; u8::is_ascii_whitespace does not.
    let space = |byte: u8| matches!(byte, b'\t'..=b'\r' | b' ');
    let (mut start, mut at) = (0, 0);
    let mut spans = Vec::new();
    while at < bytes.len() {
        let mut end = if matches!(bytes[at], b'.' | b'!' | b'?')
            && bytes.get(at + 1).is_none_or(|byte| space(*byte))
        {
            Some(at + 1)
        } else {
            None
        };
        if bytes[at] == b'\n' {
            let mut lookahead = at + 1;
            while lookahead < bytes.len() && space(bytes[lookahead]) {
                if bytes[lookahead] == b'\n' {
                    end = Some(lookahead + 1);
                }
                lookahead += 1;
            }
        }
        if let Some(end) = end {
            push_span(text, &mut spans, start, end, start, end);
            start = end;
            at = end;
        } else {
            at += 1;
        }
    }
    push_span(text, &mut spans, start, bytes.len(), start, bytes.len());
    spans
}
fn push_span(
    text: &str,
    spans: &mut Vec<Span>,
    mut start: usize,
    end: usize,
    mut start_cp: usize,
    end_cp: usize,
) {
    for c in text[start..end].chars().take_while(|c| c.is_whitespace()) {
        start += c.len_utf8();
        start_cp += 1;
    }
    if start < end {
        spans.push(Span {
            start,
            end,
            start_cp,
            end_cp,
        });
    }
}

#[cfg(test)]
mod tests;
