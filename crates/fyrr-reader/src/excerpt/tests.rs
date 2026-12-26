use super::*;
use fyrr_core::limits::mcp::EXCERPT_CODEPOINTS;
use lance_index::scalar::InvertedIndexParams;

/// A namespace with `extra` keys next to its name.
fn namespace(extra: serde_json::Value) -> NamespaceConfig {
    let mut namespace = serde_json::json!({"name": "docs"});
    namespace.as_object_mut().unwrap().extend(
        extra
            .as_object()
            .unwrap()
            .iter()
            .map(|(key, value)| (key.clone(), value.clone())),
    );
    serde_json::from_value(namespace).unwrap()
}
/// The terms of `query` as the reader builds them for `namespace`.
fn terms(namespace: &NamespaceConfig, query: &str) -> Terms {
    let tokenizer = fts_params(namespace).unwrap().build().unwrap();
    Terms::new(tokenizer.as_ref(), &namespace.settings.analyzer, query).unwrap()
}
fn select_in(extra: serde_json::Value, text: &str, query: &str, cap: u32) -> Excerpt {
    terms(&namespace(extra), query).select(text, cap).unwrap()
}
/// A selection in a default namespace.
fn select(text: &str, query: &str, cap: u32) -> Excerpt {
    select_in(serde_json::json!({}), text, query, cap)
}
#[test]
fn excerpt_cases() {
    let unicode = "\u{85}😀 No.\n \n\t\n  Target café! End?";
    let long = format!("{} needle {}", "x".repeat(1600), "y".repeat(1600));
    let sentences = format!(
        "{}. Target. {}. {}.",
        "l".repeat(700),
        "r".repeat(700),
        "z".repeat(700)
    );
    for (name, text, query, cap, start, expected, head_only) in [
        (
            "unicode offsets",
            unicode,
            "CAFÉ",
            EXCERPT_CODEPOINTS,
            1,
            unicode.chars().skip(1).collect::<String>(),
            false,
        ),
        (
            "hard cut",
            long.as_str(),
            "needle",
            EXCERPT_CODEPOINTS,
            1201,
            long[1201..2401].into(),
            false,
        ),
        (
            "no match prefix",
            long.as_str(),
            "absent",
            EXCERPT_CODEPOINTS,
            0,
            long[..1200].into(),
            true,
        ),
        (
            "match longer than the cap",
            "A café.",
            "café",
            3,
            0,
            "A c".into(),
            false,
        ),
        (
            "empty input",
            "",
            "needle",
            EXCERPT_CODEPOINTS,
            0,
            String::new(),
            false,
        ),
        ("whole record", "Čaj", "?!", 3, 0, "Čaj".into(), false),
        (
            "right first expansion",
            sentences.as_str(),
            "target",
            EXCERPT_CODEPOINTS,
            702,
            format!("Target. {}.", "r".repeat(700)),
            false,
        ),
        (
            "duplicate terms",
            "a. xx. a. b.",
            "a b",
            6,
            7,
            "a. b.".into(),
            false,
        ),
    ] {
        let actual = select(text, query, cap);
        assert_eq!(
            actual,
            Excerpt {
                start,
                end: start + u32::try_from(expected.chars().count()).unwrap(),
                text: expected,
                head_only,
                highlights: None,
            },
            "{name}"
        );
    }
    let query = (0..100)
        .map(|n| format!("term{n}"))
        .collect::<Vec<_>>()
        .join(" ");
    let text = "😀 Absent. TERM99 café. Last.";
    let actual = select(text, &query, 20);
    assert!(actual.text.contains("TERM99"));
    assert_eq!(
        actual.text,
        text.chars()
            .skip(actual.start as usize)
            .take((actual.end - actual.start) as usize)
            .collect::<String>()
    );
}

#[test]
fn selection_follows_the_analyzer() {
    let cap = 30;
    let text = "Die Katze schläft lange. Wir sahen viele Häuser dort. Am Ende blieb Ruhe.";
    let german = || serde_json::json!({"analyzer": {"language": "german"}});
    // Stemming: `haus` and `Häuser` share a stem.
    let stemmed = select_in(german(), text, "haus", cap);
    assert_eq!(stemmed.text, "Wir sahen viele Häuser dort.");
    assert_eq!(stemmed.start, 25);
    // The default analyzer has no stemmer: the word is not found, the prefix is taken.
    let plain = select(text, "haus", cap);
    assert_eq!(
        (plain.start, plain.text.as_str()),
        (0, "Die Katze schläft lange. Wir s")
    );
    // Stop words match nothing: the query is empty and the excerpt is the prefix.
    let stop = select_in(german(), text, "die der", cap);
    assert_eq!(
        (stop.start, stop.text.as_str()),
        (0, "Die Katze schläft lange. Wir s")
    );
    // English stemming of the analyzer's language.
    let text = "Cats sleep. Dogs ran home. Birds fly.";
    let stemmed = select_in(
        serde_json::json!({"analyzer": {"language": "english"}}),
        text,
        "running dog",
        14,
    );
    assert_eq!(stemmed.text, "Dogs ran home.");
    // Folding: the accent of the text meets the plain letter of the query.
    let text = "Prague is old. The café is closed. Bye.";
    let folded = select_in(
        serde_json::json!({"analyzer": {"ascii_folding": true}}),
        text,
        "cafe",
        20,
    );
    assert_eq!(folded.text, "The café is closed.");
    let plain = select(text, "cafe", 20);
    assert_eq!(
        (plain.start, plain.text.as_str()),
        (0, "Prague is old. The c")
    );
    // The hard fallback finds a match inside a sentence longer than the cap.
    let long = format!("{} Häuser {}", "x ".repeat(100), "y ".repeat(100));
    let hard = select_in(german(), &long, "haus", cap);
    assert!(hard.text.contains("Häuser"), "{hard:?}");
}

/// The index keeps a token of fewer bytes than `max_token_length` and drops one of that many.
#[test]
fn a_token_as_long_as_max_token_length_is_dropped_one_byte_less_is_kept() {
    for (length, found) in [(39, true), (40, false)] {
        let word = "a".repeat(length);
        let text = format!("First sentence. {word}. Last.");
        let excerpt = select(&text, &word, 52);
        assert_eq!(excerpt.start == 16, found, "{length}: {excerpt:?}");
    }
    let analyzer = serde_json::json!({"analyzer": {"max_token_length": 8}});
    let text = "First sentence. 1234567. Last.";
    assert_eq!(select_in(analyzer.clone(), text, "1234567", 20).start, 16);
    let text = "First sentence. 12345678. Last.";
    assert_eq!(select_in(analyzer, text, "12345678", 20).start, 0);
}

/// `stop_words = []` keeps the stemming of a language and removes no stop word.
#[test]
fn a_language_with_no_stop_words_stems_and_keeps_them() {
    let text = "Cats sleep. The dogs ran home.";
    let english = serde_json::json!({"analyzer": {"language": "english"}});
    // The stop word is no term: nothing is found, the prefix is taken.
    assert_eq!(select_in(english, text, "the", 14).start, 0);
    let stemming_only = serde_json::json!({"analyzer": {"language": "english", "stop_words": []}});
    let found = select_in(stemming_only.clone(), text, "the", 20);
    assert_eq!(
        (found.start, found.text.as_str()),
        (12, "The dogs ran home.")
    );
    // And it still stems: `dog` finds `dogs`.
    assert_eq!(select_in(stemming_only, text, "dog", 20).start, 12);
}

#[test]
fn a_default_namespace_selects_with_the_tokens_of_the_index() {
    // The index drops a token over 40 bytes, so the analyzer finds no term in
    // this query and the excerpt is the start of the record.
    let word = "a".repeat(50);
    let text = format!("First sentence. {word}. Last.");
    let default = select(&text, &word, 52);
    assert_eq!(default.start, 0);
    // The index cuts `foo_bar` into `foo` and `bar`, and the first sentence
    // holds both of them: the excerpt is it, not the later `foo_bar`.
    let text = "foo bar now. Then foo_bar.";
    let default = select(text, "foo_bar", 14);
    assert_eq!((default.start, default.text.as_str()), (0, "foo bar now."));
}

/// The analyzer a test names in full: Lance's defaults stem, fold and drop stop words.
fn analyzer(stem: bool, fold: bool) -> (Analyzer, InvertedIndexParams) {
    let config = Analyzer {
        language: stem.then_some(fyrr_core::attributes::analyzer::Language::English),
        ascii_folding: fold,
        max_token_length: 40,
        ..Analyzer::default()
    };
    let params = InvertedIndexParams::default()
        .base_tokenizer("simple".into())
        .max_token_length(Some(40))
        .language("English")
        .unwrap()
        .lower_case(true)
        .stem(stem)
        .ascii_folding(fold)
        .remove_stop_words(false);
    (config, params)
}

/// The ranges of `query` in the passage `[start, end)` codepoints of `record`.
fn highlights(
    kind: Tokenizer,
    (mut config, params): (Analyzer, InvertedIndexParams),
    record: &str,
    (start, end): (usize, usize),
    query: &str,
) -> Vec<[u32; 2]> {
    let tokenizer = params.build().unwrap();
    let mut excerpt = Excerpt {
        text: record.chars().skip(start).take(end - start).collect(),
        start: u32::try_from(start).unwrap(),
        end: u32::try_from(end).unwrap(),
        head_only: false,
        highlights: None,
    };
    config.tokenizer = kind;
    Terms::new(tokenizer.as_ref(), &config, query)
        .unwrap()
        .highlight(record, &mut excerpt)
        .unwrap();
    excerpt.highlights.unwrap()
}

#[test]
fn highlights_follow_the_analyzer_in_codepoints_of_the_record() {
    // Codepoints: 😀 0, Runs 2-5, café 7-10, running 13-19, RUNNER 21-26.
    let record = "😀 Runs café, running RUNNER";
    let all = (0, 27);
    assert_eq!(
        highlights(Tokenizer::Simple, analyzer(true, false), record, all, "run"),
        [[2, 6], [13, 20]]
    );
    assert_eq!(
        highlights(
            Tokenizer::Simple,
            analyzer(false, false),
            record,
            all,
            "run"
        ),
        Vec::<[u32; 2]>::new()
    );
    assert_eq!(
        highlights(
            Tokenizer::Simple,
            analyzer(false, false),
            record,
            all,
            "runner"
        ),
        [[21, 27]]
    );
    // Folding matches a multi-byte letter and keeps the offsets of the original.
    assert_eq!(
        highlights(
            Tokenizer::Simple,
            analyzer(false, true),
            record,
            all,
            "cafe RUNNER"
        ),
        [[7, 11], [21, 27]]
    );
    assert_eq!(
        highlights(
            Tokenizer::Simple,
            analyzer(false, false),
            record,
            all,
            "café"
        ),
        [[7, 11]]
    );
    // A passage reports offsets of the record, not of itself.
    assert_eq!(
        highlights(
            Tokenizer::Simple,
            analyzer(true, false),
            record,
            (7, 27),
            "run"
        ),
        [[13, 20]]
    );
}

#[test]
fn highlights_skip_a_token_the_passage_cuts() {
    let plain = || analyzer(false, false);
    // `cat` of `catapult` is no token of the index, at either edge.
    let record = "catapult cat";
    assert_eq!(
        highlights(Tokenizer::Simple, plain(), record, (0, 3), "cat"),
        Vec::<[u32; 2]>::new()
    );
    assert_eq!(
        highlights(Tokenizer::Simple, plain(), record, (9, 12), "cat"),
        [[9, 12]]
    );
    // A query without terms marks nothing.
    assert_eq!(
        highlights(Tokenizer::Simple, plain(), "a cat", (0, 5), "!"),
        Vec::<[u32; 2]>::new()
    );
    let record = "concat é";
    assert_eq!(
        highlights(Tokenizer::Simple, plain(), record, (3, 6), "cat"),
        Vec::<[u32; 2]>::new()
    );
    // Selection and highlight together: the window of the whole token, not the
    // `cat` that starts `catapult`, which is no token of the index.
    let mut excerpt = select("catapult cat", "cat", 3);
    assert_eq!((excerpt.start, excerpt.text.as_str()), (9, "cat"));
    Terms::new(
        plain().1.build().unwrap().as_ref(),
        &Analyzer::default(),
        "cat",
    )
    .unwrap()
    .highlight("catapult cat", &mut excerpt)
    .unwrap();
    assert_eq!(excerpt.highlights, Some(vec![[9, 12]]));
    // A token set off by punctuation or a space is whole.
    let record = "a cat, b";
    assert_eq!(
        highlights(Tokenizer::Simple, plain(), record, (2, 5), "cat"),
        [[2, 5]]
    );
}

#[test]
fn highlights_are_bounded() {
    let record = "a ".repeat(MAX_HIGHLIGHTS + 50);
    let end = record.chars().count();
    let ranges = highlights(
        Tokenizer::Simple,
        analyzer(false, false),
        &record,
        (0, end),
        "a",
    );
    assert_eq!(ranges.len(), MAX_HIGHLIGHTS);
    assert_eq!(ranges[1], [2, 3]);
}

#[test]
fn highlights_end_where_the_tokenizer_ends_a_token() {
    // Only ASCII white space ends a token of `whitespace`, and `unicode` keeps
    // U+202F inside one: a passage that ends before the separator holds no `cat`.
    for (tokenizer, separator, ranges) in [
        ("whitespace", '\u{a0}', &[[0, 3]][..]),
        ("whitespace", '\u{b}', &[[0, 3]]),
        ("unicode", '\u{202f}', &[[0, 3]]),
        ("simple", '\u{a0}', &[[0, 3], [4, 7]]),
    ] {
        let settings = namespace(serde_json::json!({"analyzer": {"tokenizer": tokenizer}}));
        let terms = terms(&settings, "cat");
        let record = format!("cat cat{separator}dog");
        for (cap, text) in [(11, record.as_str()), (7, "cat cat")] {
            let mut excerpt = terms.select(&record, cap).unwrap();
            assert_eq!((excerpt.start, excerpt.text.as_str()), (0, text));
            terms.highlight(&record, &mut excerpt).unwrap();
            assert_eq!(excerpt.highlights.as_deref(), Some(ranges), "{tokenizer}");
        }
    }
}

/// The matches of `query` among the tokens of the whole record that lie whole in
/// the passage `[start, end)` codepoints: what the index holds.
fn whole_record_matches(
    tokenizer: &mut dyn LanceTokenizer,
    record: &str,
    (start, end): (usize, usize),
    query: &str,
) -> Vec<[u32; 2]> {
    let terms = query_terms(tokenizer, query).unwrap();
    let bytes: Vec<usize> = record
        .char_indices()
        .map(|(at, _)| at)
        .chain([record.len()])
        .collect();
    let codepoint = |byte: usize| u32::try_from(bytes.binary_search(&byte).unwrap()).unwrap();
    let (from, to) = (bytes[start], bytes[end]);
    let mut ranges = Vec::new();
    let mut stream = tokenizer.token_stream_for_doc(record);
    while let Some(token) = stream.try_next().unwrap() {
        if token.offset_from >= from
            && token.offset_to <= to
            && terms.binary_search(&token.text).is_ok()
            && ranges.len() < MAX_HIGHLIGHTS
        {
            ranges.push([codepoint(token.offset_from), codepoint(token.offset_to)]);
        }
    }
    ranges
}

#[test]
fn highlights_of_every_passage_are_the_tokens_of_the_whole_record() {
    let analyzers = [
        serde_json::json!({}),
        serde_json::json!({"analyzer": {"tokenizer": "whitespace"}}),
        serde_json::json!({"analyzer": {"tokenizer": "unicode"}}),
        serde_json::json!({"analyzer": {"language": "english"}}),
        serde_json::json!({"analyzer": {"tokenizer": "whitespace", "language": "english", "stop_words": []}}),
        serde_json::json!({"analyzer": {"tokenizer": "unicode", "ascii_folding": true}}),
    ];
    let long = format!("cat{} cat {}cat cat", "x".repeat(45), "y".repeat(45));
    let records = [
        ("a cat b cat\u{a0}dog c", "cat dog"),
        ("cat\u{3000}dog cat dog\u{3000}cat", "cat dog"),
        ("cat\u{202f}dog cat dog\u{202f}cat", "cat dog"),
        ("10\u{202f}000 cat 45\u{202f}PM 000", "000 cat pm 45 10"),
        ("cat\u{b}dog cat\u{85}dog cat\u{2028}dog\u{c}cat", "cat dog"),
        ("cat\tdog\ncat\r\ncat  dog", "cat dog"),
        (
            "e\u{301}cat cat\u{301} cat \u{301}cat a \u{93e}cat",
            "cat a",
        ),
        (
            "👩\u{200d}👩\u{200d}👧 cat 👨\u{200d}cat cat\u{200d}👩 cat",
            "cat",
        ),
        (
            "catapult cat-dog cat_dog cat.dog cat's concat cat",
            "cat dog cat-dog cat's",
        ),
        ("cat,dog,cat-dog,cat", "cat dog cat-dog"),
        (&long, "cat"),
        ("Running runs RUNNER café cafe run", "run cafe"),
        ("猫は cat 世界こんにちは cat 世界", "cat 世界"),
        ("研究生命起源", "生命 命 起源"),
        (" cat ", "cat"),
        ("cat", "cat"),
        ("cat.\u{a0}Dog ran. A cat.", "cat. cat dog"),
        ("\"new york\" New York new-york", "\"new york\""),
    ];
    for extra in analyzers {
        let namespace = namespace(extra);
        let kind = namespace.settings.analyzer.tokenizer;
        let mut tokenizer = fts_params(&namespace).unwrap().build().unwrap();
        for (record, query) in records {
            let terms = terms(&namespace, query);
            let length = record.chars().count();
            for start in 0..=length {
                for end in start..=length {
                    let mut excerpt = Excerpt {
                        text: record.chars().skip(start).take(end - start).collect(),
                        start: u32::try_from(start).unwrap(),
                        end: u32::try_from(end).unwrap(),
                        head_only: false,
                        highlights: None,
                    };
                    terms.highlight(record, &mut excerpt).unwrap();
                    assert_eq!(
                        excerpt.highlights.unwrap(),
                        whole_record_matches(tokenizer.as_mut(), record, (start, end), query),
                        "{kind:?} {record:?} ({start}, {end})"
                    );
                }
            }
            // And the passage `select` picks.
            for cap in 1..=u32::try_from(length).unwrap() + 1 {
                let mut excerpt = terms.select(record, cap).unwrap();
                let window = (excerpt.start as usize, excerpt.end as usize);
                terms.highlight(record, &mut excerpt).unwrap();
                assert_eq!(
                    excerpt.highlights.unwrap(),
                    whole_record_matches(tokenizer.as_mut(), record, window, query),
                    "{kind:?} {record:?} cap {cap}"
                );
            }
        }
    }
}

/// Where no sentence within the cap holds a term, the passage is the one the
/// fallback finds by tokenizing the whole record: the head of the record when
/// the query has no terms, or when the sentences tile the record with ASCII
/// white space between them (and, for `unicode`, start with an ASCII
/// character), and a window around a token that crosses a sentence edge
/// otherwise. In every analyzer, with a no-break space after a full stop, a
/// combining mark after a space, `İ`, CJK, terms at sentence and window edges,
/// and records longer than the cap.
#[test]
fn a_passage_without_a_sentence_window_is_the_one_of_the_fallback() {
    let analyzers = [
        serde_json::json!({}),
        serde_json::json!({"analyzer": {"tokenizer": "whitespace"}}),
        serde_json::json!({"analyzer": {"tokenizer": "unicode"}}),
        serde_json::json!({"analyzer": {"language": "english"}}),
        serde_json::json!({"analyzer": {"tokenizer": "unicode", "language": "german"}}),
        serde_json::json!({"analyzer": {"tokenizer": "whitespace", "ascii_folding": true}}),
    ];
    let long = format!("{} cat {}. Dog.", "x ".repeat(30), "y ".repeat(30));
    let records = [
        "cat.\u{a0}Dog ran. A cat.",
        "Dog ran.\u{a0}cat. End.",
        "cat.\u{a0}dog",
        "\u{a0}cat. Dog.",
        "Dog. cat \u{a0}",
        "Dog. Cat.\u{b}dog. End.",
        "Dog.\n\u{a0}\ncat. End.",
        "Dog.\n\n\u{2028}cat",
        "İstanbul. Dog. İSTANBUL ist.",
        "東京。大阪. 世界こんにちは. cat 世界.",
        "Ok. 研究生命起源. End.",
        "Dog ran. Cat sat.\u{3000}Mice.",
        "cat\u{202f}dog. 10\u{202f}000.",
        &long,
        "",
        "   ",
        "\u{a0}",
        // `unicode` joins a combining mark after a space to the space: in the
        // whole record that is a token, alone the sentence starts with the mark.
        "Aaa aaa aaa. Foo. \u{93e}bar baz. Ccc ccc ccc.",
        "Ab. Cd. Ef. Gh. Dog. \u{345}cat. End.",
        "Ab. Cd. \u{64b}x. Ef.",
    ];
    let queries = [
        "",
        "zebra",
        "cat",
        "cat.\u{a0}dog",
        "\u{a0}",
        "istanbul İstanbul",
        "世界 起源",
        "dog. cat",
        "\u{a0}cat",
        "q \u{93e}",
        "absent \u{345}!",
        "\u{64b}",
    ];
    for extra in analyzers {
        let namespace = namespace(extra);
        for record in records {
            let length = u32::try_from(record.chars().count()).unwrap();
            let spans = sentence_spans(record);
            for query in queries {
                let terms = terms(&namespace, query);
                let sentence_holds_term = |cap: usize| {
                    spans
                        .iter()
                        .filter(|span| span.end_cp - span.start_cp <= cap)
                        .any(|span| {
                            let mut bits = vec![0u64; terms.terms.len().div_ceil(64)];
                            Matcher::Analyzed {
                                terms: &terms.terms,
                                tokenizer: terms.tokenizer.box_clone(),
                            }
                            .fill(&record[span.start..span.end], &mut bits)
                            .unwrap();
                            bits.iter().any(|word| *word != 0)
                        })
                };
                for cap in (1..=length + 1).chain([7, 64, 1200]) {
                    if sentence_holds_term(cap as usize) {
                        continue;
                    }
                    let mut covered = vec![0u64; terms.terms.len().div_ceil(64)];
                    let fallback = Matcher::Analyzed {
                        terms: &terms.terms,
                        tokenizer: terms.tokenizer.box_clone(),
                    }
                    .fallback(record, cap as usize, &mut covered)
                    .unwrap();
                    assert_eq!(
                        terms.select(record, cap).unwrap(),
                        fallback,
                        "{namespace:?} {record:?} {query:?} cap {cap}"
                    );
                }
            }
        }
    }
}

/// A token that crosses a sentence edge at a no-break space is found by the
/// fallback, although every sentence is within the cap and holds no term.
#[test]
fn a_token_across_a_sentence_edge_is_found() {
    let record = "Ab. Cd. Ef. Gh. Ij. Kl. Dog.\u{a0}cat end.";
    let whitespace = serde_json::json!({"analyzer": {"tokenizer": "whitespace"}});
    // A no-break space joins "cat" to "Dog." in the record token.
    for (tail, head_only) in [("More follows.", true), ("Another cat here.", false)] {
        let record = format!("Dog.\u{a0}cat end. {tail}");
        let excerpt = select_in(whitespace.clone(), &record, "cat", 13);
        assert_eq!(excerpt.text, "Dog.\u{a0}cat end.");
        assert_eq!((excerpt.start, excerpt.end), (0, 13));
        assert_eq!(excerpt.head_only, head_only, "{record}");
    }
    let excerpt = select_in(whitespace, record, "dog.\u{a0}cat", 20);
    assert!(excerpt.text.contains("Dog.\u{a0}cat"), "{excerpt:?}");
    assert_ne!(excerpt.start, 0);

    // Fast plain matching matches Lance's tokenizer across ASCII, non-ASCII,
    // >64-byte tokens, max_token_length boundaries (including Turkish İ whose
    // lowercased UTF-8 length exceeds its raw length), fallback windows, and highlights.
    let long_word = format!("{}needle{}", "a".repeat(32), "z".repeat(36)); // 74 ASCII bytes
    let turkish = "İSTANBUL"; // 9 raw UTF-8 bytes -> 10 lowercased UTF-8 bytes
    let kelvin = "aaaaaa\u{212a}"; // 9 raw UTF-8 bytes -> 7 lowercased ASCII bytes ("aaaaaak")
    let records = [
        format!("Intro. Příliš žluťoučký kůň úpěl! {turkish} {kelvin} café ß 😀."),
        format!("{} {long_word} {}", "x".repeat(90), "y".repeat(90)),
        "Ab. Cd. Dog.\u{a0}cat\u{b}fox CAFÉ-123 ř_č.".to_owned(),
    ];
    let queries = [
        format!("kůň {turkish} aaaaaak café ß"),
        format!("{long_word} needle"),
        "dog.\u{a0}cat café 123 ř č".to_owned(),
    ];
    for tokenizer in ["simple", "whitespace"] {
        for max_token_length in [9u32, 10, 40, 80] {
            let ns = namespace(serde_json::json!({
                "analyzer": {
                    "tokenizer": tokenizer,
                    "max_token_length": max_token_length,
                }
            }));
            for (record, query) in records.iter().zip(&queries) {
                let fast = terms(&ns, query);
                assert!(fast.fast.is_some(), "expected FastPlain for {tokenizer}");
                let slow = Terms {
                    terms: fast.terms.clone(),
                    tokenizer: fast.tokenizer.box_clone(),
                    kind: fast.kind,
                    fast: None,
                };
                for cap in [12u32, 32, 1200] {
                    let mut fast_ex = fast.select(record, cap).unwrap();
                    let mut slow_ex = slow.select(record, cap).unwrap();
                    assert_eq!(
                        fast_ex, slow_ex,
                        "select mismatch tokenizer={tokenizer} max_len={max_token_length} cap={cap}"
                    );
                    fast.highlight(record, &mut fast_ex).unwrap();
                    slow.highlight(record, &mut slow_ex).unwrap();
                    assert_eq!(
                        fast_ex, slow_ex,
                        "highlight mismatch tokenizer={tokenizer} max_len={max_token_length} cap={cap}"
                    );
                }
            }
        }
    }
}
