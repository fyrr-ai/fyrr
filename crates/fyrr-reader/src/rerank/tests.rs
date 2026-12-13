use super::*;
use crate::ReaderError;

fn row(index: usize, score: f64) -> Candidate {
    Candidate {
        row_id: index as u64,
        source: "a".into(),
        root: index.to_string(),
        record: Some("0".into()),
        score,
        lexical: None,
        distance: None,
    }
}

#[test]
fn both_envelopes_require_exact_finite_index_coverage() {
    for envelope in ["data", "results"] {
        let valid = serde_json::json!({envelope:[{"index":1,
            "relevance_score":0.9},
            {"index":0,
            "relevance_score":0.1}],
            "usage":{"tokens":42}});
        assert_eq!(
            parse_scores(&serde_json::to_vec(&valid).unwrap(), 2).unwrap(),
            [0.1, 0.9]
        );
        for rows in [
            serde_json::json!([]),
            serde_json::json!([{"index":0,"relevance_score":1}]),
            serde_json::json!([{"index":0,"relevance_score":1},{"index":0,"relevance_score":2}]),
            serde_json::json!([{"index":0,"relevance_score":1},{"index":2,"relevance_score":2}]),
            serde_json::json!([{"index":0,"relevance_score":1},{"index":-1,"relevance_score":2}]),
            serde_json::json!([{"index":0,"relevance_score":1},{"index":1,"relevance_score":null}]),
            serde_json::json!([{"index":0,
                "relevance_score":1},
                {"index":1,
                "relevance_score":"NaN"}]),
        ] {
            assert_eq!(
                parse_scores(
                    &serde_json::to_vec(&serde_json::json!({envelope:rows})).unwrap(),
                    2
                ),
                Err(ReaderError::RerankResponseInvalid)
            );
        }
    }
    for bytes in [
        b"[]".as_slice(),
        b"{}",
        b"{\"data\":[],\"results\":[]}",
        b"{\"items\":[]}",
        b"{\"data\":[{\"index\":0,\"relevance_score\":1e999}]}",
    ] {
        assert_eq!(
            parse_scores(bytes, 1),
            Err(ReaderError::RerankResponseInvalid)
        );
    }
}

#[test]
fn pilot_score_blend_and_raw_endpoints_have_stable_ties() {
    let fusion = vec![row(0, 0.9), row(1, 0.6), row(2, 0.1)];
    let scores = [0.2, 0.8, 0.9];
    let mut rows = fusion.clone();
    blend(&mut rows, &scores, 0.5);
    // Pilot analyze.z: zf=[.752331956,.550341648,.212074818],
    // zr=[.197545423,.632664646,.703685971]; mixing puts index 1 first.
    assert_eq!(rows.iter().map(|r| r.row_id).collect::<Vec<_>>(), [1, 0, 2]);
    blend(&mut rows, &[0.2, 0.8, 0.9], 0.0);
    assert_eq!(rows[0].row_id, 1);
    let mut rows = fusion.clone();
    blend(&mut rows, &scores, 1.0);
    assert_eq!(rows.iter().map(|r| r.row_id).collect::<Vec<_>>(), [2, 1, 0]);
    let mut rows = fusion.clone();
    assert!(
        normalized(&[f64::MAX, f64::MAX, -f64::MAX])
            .iter()
            .all(|score| score.is_finite())
    );
    blend(&mut rows, &[f64::MAX, f64::MAX, -f64::MAX], 0.5);
    assert_eq!(rows[0].row_id, 0);
    let mut rows = fusion;
    blend(&mut rows, &[1.0, 1.0, 1.0], 1.0);
    assert_eq!(rows.iter().map(|r| r.row_id).collect::<Vec<_>>(), [0, 1, 2]);
    blend(&mut rows, &[0.0, -0.0, 0.0], 1.0);
    assert_eq!(rows.iter().map(|r| r.row_id).collect::<Vec<_>>(), [0, 1, 2]);
}

#[test]
fn text_window_is_bounded_term_seeking_and_utf8_safe() {
    assert_eq!(
        window("short text", &terms("text"), Some(200)),
        "short text"
    );
    let long = format!("{}needle haystack{}", "a ".repeat(400), " b".repeat(400));
    assert_eq!(window(&long, &terms("needle"), None), long);
    let chosen = window(&long, &terms("Needle"), Some(300));
    assert_eq!(chosen.chars().count(), 300);
    assert!(chosen.contains("needle"));
    // No query term anywhere: the head is kept.
    assert_eq!(window(&long, &terms("absent"), Some(300)), &long[..300]);
    let wide = "é".repeat(500) + " cible " + &"ü".repeat(500);
    let chosen = window(&wide, &terms("cible"), Some(240));
    assert_eq!(chosen.chars().count(), 240);
    assert!(chosen.contains("cible"));
    let tail = "x".repeat(300) + " needle";
    assert!(window(&tail, &terms("needle"), Some(200)).ends_with("needle"));
}

#[test]
fn concurrent_reservations_are_capped_and_never_overflow() {
    let config: RerankConfig =
        serde_json::from_value(serde_json::json!({"endpoint":"http://127.0.0.1/rerank",
        "model":"test",
        "candidates":1,
        "weight":1.0,
        "deadline":"1s",
        "spend_limit_microusd":100,
        "max_call_cost_microusd":10}))
        .unwrap();
    let reranker = Reranker::new().unwrap();
    let admitted = std::sync::atomic::AtomicUsize::new(0);
    std::thread::scope(|scope| {
        for _ in 0..32 {
            scope.spawn(|| {
                if reranker.reserve(&config).is_ok() {
                    admitted.fetch_add(1, Ordering::Relaxed);
                }
            });
        }
    });
    assert_eq!(admitted.load(Ordering::Relaxed), 10);
    assert_eq!(reranker.spent.load(Ordering::Relaxed), 100);
    reranker.spent.store(u64::MAX - 1, Ordering::Relaxed);
    assert_eq!(
        reranker.reserve(&config),
        Err(ReaderError::RerankSpendExhausted)
    );
}

#[tokio::test]
async fn payload_and_deadline_skip_before_spend_or_http() {
    let config: RerankConfig =
        serde_json::from_value(serde_json::json!({"endpoint":"http://127.0.0.1:9/rerank",
        "model":"test",
        "candidates":1,
        "weight":1.0,
        "deadline":"1s",
        "spend_limit_microusd":10,
        "max_call_cost_microusd":10}))
        .unwrap();
    let reranker = Reranker::new().unwrap();
    assert_eq!(
        reranker
            .scores(
                &config,
                "q",
                vec!["x".repeat(MAX_TEXT_BYTES)],
                Instant::now() + std::time::Duration::from_secs(1),
                std::future::ready(Ok(())),
            )
            .await,
        Err(ReaderError::RerankPayloadLimit)
    );
    assert_eq!(
        reranker
            .scores(
                &config,
                "q",
                vec!["text".into()],
                Instant::now() - std::time::Duration::from_secs(1),
                std::future::ready(Ok(())),
            )
            .await,
        Err(ReaderError::RerankDeadline)
    );
    assert_eq!(reranker.spent.load(Ordering::Relaxed), 0);
}

/// A provider that cannot be reached fails the call, charged as sent; a key
/// whose variable is not set fails it before it is charged.
#[tokio::test]
async fn an_unreachable_provider_or_an_unset_key_fails_the_call() {
    let mut config: RerankConfig =
        serde_json::from_value(serde_json::json!({"endpoint":"http://127.0.0.1:9/rerank",
        "model":"test",
        "candidates":1,
        "weight":1.0,
        "deadline":"5s",
        "spend_limit_microusd":100,
        "max_call_cost_microusd":10}))
        .unwrap();
    let reranker = Reranker::new().unwrap();
    let deadline = Instant::now() + std::time::Duration::from_secs(5);
    let text = || vec!["text".to_owned()];
    let ready = || std::future::ready(Ok(()));
    assert_eq!(
        reranker
            .scores(&config, "q", text(), deadline, ready())
            .await,
        Err(ReaderError::RerankProviderFailed)
    );
    assert_eq!(reranker.spent.load(Ordering::Relaxed), 10);
    config.api_key = Some(fyrr_core::config::SecretRef {
        env: "FYRR_TEST_UNSET_RERANK_KEY".into(),
    });
    assert_eq!(
        reranker
            .scores(&config, "q", text(), deadline, ready())
            .await,
        Err(ReaderError::RerankProviderFailed)
    );
    assert_eq!(reranker.spent.load(Ordering::Relaxed), 10);
}

#[test]
fn clients_that_share_a_counter_share_the_limit() {
    let config: RerankConfig =
        serde_json::from_value(serde_json::json!({"endpoint":"http://127.0.0.1/rerank",
        "model":"test",
        "candidates":1,
        "weight":1.0,
        "deadline":"1s",
        "spend_limit_microusd":30,
        "max_call_cost_microusd":10}))
        .unwrap();
    let spent = Arc::new(AtomicU64::new(0));
    let (first, second) = (
        Reranker::charging(spent.clone()).unwrap(),
        Reranker::charging(spent).unwrap(),
    );
    assert!(first.reserve(&config).is_ok());
    assert!(second.reserve(&config).is_ok());
    assert!(first.reserve(&config).is_ok());
    assert_eq!(
        second.reserve(&config),
        Err(ReaderError::RerankSpendExhausted)
    );
}

/// `window` as it scanned every window's text again, the reference the one
/// pass must equal.
fn window_by_scan<'a>(text: &'a str, query: &str, chars: usize) -> &'a str {
    let bounds: Vec<usize> = text
        .char_indices()
        .map(|(offset, _)| offset)
        .chain(std::iter::once(text.len()))
        .collect();
    let count = bounds.len() - 1;
    if count <= chars {
        return text;
    }
    let wanted = terms(query);
    let mut best = (0, 0);
    for start in (0..count - chars)
        .step_by((chars / 3).max(1))
        .chain(std::iter::once(count - chars))
    {
        let found = terms(&text[bounds[start]..bounds[start + chars]])
            .iter()
            .filter(|term| wanted.binary_search(term).is_ok())
            .count();
        if found > best.0 {
            best = (found, start);
        }
    }
    &text[bounds[best.1]..bounds[best.1 + chars]]
}

/// Words a window cuts count by their part inside it, as a scan of the
/// window's text finds them: in non-ASCII text, with `İ`, a final sigma, CJK,
/// a no-break space, and words of 39 and 40 bytes.
#[test]
fn the_window_is_the_one_a_scan_of_each_window_finds() {
    let (short, long, wide) = ("a".repeat(39), "a".repeat(40), "é".repeat(20));
    let edges = format!("{short} {long}");
    let words = [
        "needle",
        "Needle",
        "NEEDLE",
        "edle",
        "nee",
        "İstanbul",
        "istanbul",
        "ΟΔΟΣ",
        "οδοσ",
        "Straße",
        "東京大阪",
        "東京",
        "café",
        "naïve",
        "x_y",
        "3.14",
        "a\u{a0}b",
        "end.",
        &short,
        &long,
        &wide,
        "haystack",
        "—",
        "",
    ];
    let queries = [
        "needle",
        "İstanbul Straße",
        "οδος ΟΔΟΣ 東京大阪",
        "edle nee café",
        &edges,
        "absent",
        "a b 3 14 x y",
    ];
    let mut state = 0x2545_f491_4f6c_dd1du64;
    let mut next = |below: usize| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        usize::try_from(state % below as u64).unwrap()
    };
    for _ in 0..200 {
        let mut text = String::new();
        for _ in 0..next(120) {
            text.push_str(words[next(words.len())]);
            text.push_str([" ", "  ", ". ", "\u{a0}", ",", "\n"][next(6)]);
        }
        for query in queries {
            let wanted = terms(query);
            for chars in [1, 2, 3, 7, 20, 41, 100, 333] {
                let chosen = window(&text, &wanted, Some(chars));
                let reference = window_by_scan(&text, query, chars);
                let at = |part: &str| (part.as_ptr() as usize - text.as_ptr() as usize, part.len());
                assert_eq!(at(chosen), at(reference), "{chars} {query:?} {text:?}");
            }
        }
    }
}
