use super::*;
use crate::ReaderError;
use fyrr_core::limits::mcp::RESPONSE_MIN_HITS_PER_QUERY as FLOOR;

/// `per_query[q]` hits of query `q` in round-robin order; the first
/// `texted` hits of each query carry a 400-byte excerpt.
fn output(per_query: &[usize], texted: usize) -> SearchOutput {
    let mut out: SearchOutput = serde_json::from_str(include_str!(
        "../../../../fixtures/mcp/examples/search-output.json"
    ))
    .unwrap();
    let hit = out.hits[0].clone();
    out.hits.clear();
    for rank in 0..per_query.iter().copied().max().unwrap_or(0) {
        for (query, count) in per_query.iter().enumerate() {
            if rank < *count {
                let mut hit = hit.clone();
                hit.query_index = Some(u32::try_from(query).unwrap());
                hit.root_id = format!("q{query}r{rank}");
                if rank < texted {
                    hit.excerpt.as_mut().unwrap().text = "x".repeat(400);
                } else {
                    hit.excerpt = None;
                }
                out.hits.push(hit);
            }
        }
    }
    out
}

/// The bytes of the MCP `result` the reader sends for `out`: the tool result
/// built and serialized for the 2025 revisions.
fn sent_len(out: &SearchOutput) -> usize {
    let result = rmcp::model::CallToolResult::structured(serde_json::to_value(out).unwrap());
    serde_json::to_vec(&crate::serve::mcp::wire_result(result, false))
        .unwrap()
        .len()
}

fn sent_compact_len(out: &SearchOutput) -> usize {
    let result = crate::serve::compact::tool_result(Ok(crate::serve::compact::format_search(out)));
    serde_json::to_vec(&crate::serve::mcp::wire_result(result, false))
        .unwrap()
        .len()
}

fn per_query(out: &SearchOutput, query: u32) -> usize {
    out.hits
        .iter()
        .filter(|hit| hit.query_index == Some(query))
        .count()
}

fn texted(out: &SearchOutput) -> usize {
    out.hits.iter().filter(|hit| hit.excerpt.is_some()).count()
}

#[test]
fn wire_size_accounting_matches_serde_with_escaped_text_and_counters() {
    // Quotes, backslashes, control characters (escaped as `\n` or `\u0001`)
    // and multibyte text, which the text copy escapes a second time.
    let escaped = "\"\\\n\t\u{1}\u{1f}\u{7f}😃é\u{2028}";
    for count in [0, 1, 2, 9, 10, 20] {
        let mut out = output(&[count, count], count);
        for hit in &mut out.hits {
            if let Some(excerpt) = &mut hit.excerpt {
                excerpt.text = escaped.repeat(7);
            }
            hit.title = Some(escaped.into());
        }
        for dropped in [0, 9, 10, 99, 100, u32::MAX] {
            out.truncated = Some(Truncation {
                text_dropped: dropped,
                hits_dropped: dropped,
            });
            out.metadata.omitted_bytes = u64::from(dropped);
            for sent in [Sent::Mcp, Sent::McpCompact, Sent::Json] {
                let bytes: usize = out
                    .hits
                    .iter()
                    .enumerate()
                    .map(|(index, hit)| hit_size(index + 1, hit, sent).unwrap().sent)
                    .sum();
                let envelope = envelope_len(&out, sent).unwrap();
                assert_eq!(
                    sized_response_len(envelope, bytes, out.hits.len(), sent),
                    answer_len(&out, sent).unwrap(),
                    "{sent:?}"
                );
            }
        }
        for result in [
            rmcp::model::CallToolResult::structured(serde_json::to_value(&out).unwrap()),
            crate::serve::compact::tool_result(Ok(crate::serve::compact::format_search(&out))),
        ] {
            use crate::serve::mcp::{result_budget, wire_result};
            let legacy = serde_json::to_vec(&wire_result(result.clone(), false))
                .unwrap()
                .len();
            let modern = serde_json::to_vec(&wire_result(result, true))
                .unwrap()
                .len();
            assert!(modern > legacy);
            assert_eq!(result_budget(Some(modern), true), Some(legacy));
        }
        // At, one below and one above the budget: the trimmed answer fits,
        // keeps the order of what it holds, and one that fits is untouched.
        out.truncated = None;
        out.metadata.omitted_bytes = 0;
        let size = response_len(&out).unwrap();
        for max in [size - 1, size, size + 1] {
            let mut cut = out.clone();
            let fitted = fit_response(&mut cut, max, Sent::Mcp);
            if fitted == Err(ReaderError::Busy) {
                assert!(out.hits.is_empty() && max < size, "{count} {max}");
                continue;
            }
            fitted.unwrap();
            assert!(response_len(&cut).unwrap() <= max, "{count} {max}");
            // What is sent, not only what the budget counted.
            assert_eq!(sent_len(&cut), response_len(&cut).unwrap(), "{count} {max}");
            assert!(sent_len(&cut) <= max, "{count} {max}");
            if max >= size {
                assert_eq!(cut, out);
            }
            let positions: Vec<_> = cut
                .hits
                .iter()
                .map(|hit| out.hits.iter().position(|h| h.root_id == hit.root_id))
                .collect();
            assert!(positions.windows(2).all(|pair| pair[0] < pair[1]));
        }
    }
    // A hit's text copy is counted, not serialized into a second buffer.
    let hit = &output(&[1], 1).hits[0];
    BUDGET_SERIALIZED_BYTES.with(|count| count.set(0));
    hit_size(1, hit, Sent::Mcp).unwrap();
    let buffered = BUDGET_SERIALIZED_BYTES.with(|count| count.get());
    assert_eq!(buffered, serde_json::to_vec(hit).unwrap().len());
    assert_eq!(
        COMPACT_SEPARATOR_JSON_BYTES,
        json_len(crate::serve::compact::HIT_SEPARATOR, Json::Compact) - 2
    );
}

#[test]
fn counters_include_hits_removed_when_their_digits_grow() {
    let full = output(&[20, 20], 4);
    for max in [4096, 8192, 12000, 16000, response_len(&full).unwrap() - 1] {
        let mut cut = full.clone();
        fit_response(&mut cut, max, Sent::Mcp).unwrap();
        let removed: u64 = full
            .hits
            .iter()
            .filter(|hit| !cut.hits.iter().any(|kept| kept.root_id == hit.root_id))
            .map(|hit| serialized_len(hit).unwrap() as u64)
            .sum();
        assert!(cut.metadata.omitted_bytes >= full.metadata.omitted_bytes + removed);
        assert!(response_len(&cut).unwrap() <= max);
    }
}

#[test]
fn response_budget_cases() {
    #[derive(Clone, Copy, Debug)]
    enum Case {
        Untouched,
        Impossible,
        FairTail,
        Asymmetric,
        DropText,
        YieldFloor,
        MaximumBatch,
    }

    for (sent, text) in [Sent::Json, Sent::Mcp]
        .into_iter()
        .flat_map(|sent| ["", "x"].map(|text| (sent, text)))
    {
        let mut full = output(&[2], 1);
        full.hits[1].content = Some(text.into());
        let mut expected = full.clone();
        let excerpt = expected.hits[0].excerpt.take().unwrap();
        expected.metadata.omitted_bytes += excerpt.text.len() as u64;
        expected.truncated = Some(Truncation {
            text_dropped: 1,
            hits_dropped: 0,
        });
        let max = answer_len(&expected, sent).unwrap();
        fit_response(&mut full, max, sent).unwrap();
        assert_eq!(full, expected, "{sent:?}, {text:?}");
    }

    let full = output(&[8, 8, 8], 4);
    let size = response_len(&full).unwrap();
    let mut shorter = full.clone();
    shorter.hits.pop();
    let tail_hit = size - response_len(&shorter).unwrap();
    let asymmetric = output(&[12, FLOOR], 4);
    let asymmetric_max = response_len(&asymmetric).unwrap()
        - 5 * serialized_len(asymmetric.hits.last().unwrap()).unwrap();
    let mut maximum = output(&[20; 16], 4);
    for hit in &mut maximum.hits {
        if let Some(excerpt) = &mut hit.excerpt {
            excerpt.text = "\"\\\n😃".repeat(512);
        }
    }
    for (case, full, max) in [
        (Case::Untouched, full.clone(), size),
        (Case::Impossible, output(&[8], 4), 10),
        (Case::FairTail, full.clone(), size - 6 * tail_hit),
        (Case::Asymmetric, asymmetric, asymmetric_max),
        (
            Case::DropText,
            full.clone(),
            response_len(&output(&[FLOOR, FLOOR, FLOOR], 4)).unwrap() - 300,
        ),
        (
            Case::YieldFloor,
            full,
            response_len(&output(&[2, 2, 2], 0)).unwrap(),
        ),
        (Case::MaximumBatch, maximum, 48_000),
    ] {
        let mut cut = full.clone();
        let input_bytes = serde_json::to_vec(&full).unwrap().len();
        BUDGET_SERIALIZED_BYTES.with(|count| count.set(0));
        let result = fit_response(&mut cut, max, Sent::Mcp);
        let serialized = BUDGET_SERIALIZED_BYTES.with(|count| count.get());
        if matches!(case, Case::MaximumBatch) {
            assert!(serialized > 0, "the serialization observer must run");
            assert!(
                serialized <= 8 * input_bytes,
                "trimming serialized {serialized} bytes for {input_bytes} input bytes"
            );
        }
        if matches!(case, Case::Impossible) {
            assert_eq!(result, Err(ReaderError::Busy));
            assert!(cut.hits.is_empty());
            continue;
        }
        result.unwrap();
        assert!(response_len(&cut).unwrap() <= max, "{case:?}");
        assert!(
            cut.hits.windows(2).all(|pair| {
                let position =
                    |hit: &SearchHit| full.hits.iter().position(|h| h.root_id == hit.root_id);
                position(&pair[0]) < position(&pair[1])
            }),
            "{case:?}"
        );
        match case {
            Case::Untouched => {
                assert_eq!(cut, full);
                assert!(cut.truncated.is_none());
            }
            Case::FairTail => {
                let truncated = cut.truncated.as_ref().unwrap();
                assert_eq!(truncated.text_dropped, 0);
                assert!(truncated.hits_dropped >= 6);
                assert_eq!(texted(&cut), texted(&full));
                assert_eq!(cut.hits[0].root_id, "q0r0");
                let counts = [per_query(&cut, 0), per_query(&cut, 1), per_query(&cut, 2)];
                assert!(counts.iter().max().unwrap() - counts.iter().min().unwrap() <= 1);
                assert!(counts.iter().all(|count| *count >= FLOOR));
                assert!(cut.metadata.omitted_bytes > full.metadata.omitted_bytes);
            }
            Case::Asymmetric => {
                assert_eq!(per_query(&cut, 1), FLOOR);
                assert!((FLOOR..12).contains(&per_query(&cut, 0)));
                assert_eq!(cut.truncated.as_ref().unwrap().text_dropped, 0);
            }
            Case::DropText => {
                let truncated = cut.truncated.as_ref().unwrap();
                assert_eq!(truncated.hits_dropped as usize, 24 - 3 * FLOOR);
                assert!((1..3 * FLOOR).contains(&(truncated.text_dropped as usize)));
                assert_eq!(cut.hits.len(), 3 * FLOOR);
                assert!(cut.hits[..3].iter().all(|hit| hit.excerpt.is_some()));
                assert!(cut.hits.last().unwrap().excerpt.is_none());
            }
            Case::YieldFloor => {
                assert_eq!(
                    cut.truncated.as_ref().unwrap().text_dropped as usize,
                    3 * FLOOR
                );
                assert!(cut.hits.len() < 3 * FLOOR && !cut.hits.is_empty());
                assert_eq!(cut.hits[0].root_id, "q0r0");
                let mut none = full;
                assert_eq!(
                    fit_response(&mut none, 10, Sent::Mcp),
                    Err(ReaderError::Busy)
                );
                assert!(none.hits.is_empty());
                // A budget that holds the envelope but not one hit is an error,
                // not an empty page.
                let mut one = output(&[1], 0);
                let envelope = SearchOutput {
                    hits: vec![],
                    truncated: Some(Truncation {
                        text_dropped: 0,
                        hits_dropped: 1,
                    }),
                    identifier: None,
                    metadata: one.metadata.clone(),
                };
                let max = response_len(&envelope).unwrap();
                assert_eq!(
                    fit_response(&mut one, max, Sent::Mcp),
                    Err(ReaderError::Busy)
                );
            }
            Case::MaximumBatch => {}
            Case::Impossible => unreachable!(),
        }
    }
}

/// The JSON body of an HTTP route is the structured answer alone: the budget
/// counts it and no text copy, so an answer over half the budget but within it
/// is sent whole, and a trimmed one fits what is sent.
#[test]
fn a_json_answer_is_sized_by_its_body() {
    let body =
        |out: &SearchOutput| serde_json::to_vec(&serde_json::to_value(out).unwrap()).unwrap();
    let out = output(&[8, 8], 8);
    let size = body(&out).len();
    assert_eq!(answer_len(&out, Sent::Json).unwrap(), size);
    // Over half of the budget: the MCP tool result does not fit it, the body does.
    let max = size * 3 / 2;
    assert!(response_len(&out).unwrap() > max);
    let mut whole = out.clone();
    fit_response(&mut whole, max, Sent::Json).unwrap();
    assert_eq!(whole, out);
    let mut mcp = out.clone();
    fit_response(&mut mcp, max, Sent::Mcp).unwrap();
    assert!(mcp.truncated.is_some());
    // At, one below and one above the body's size.
    for max in [size - 1, size, size + 1, size / 2] {
        let mut cut = out.clone();
        fit_response(&mut cut, max, Sent::Json).unwrap();
        assert_eq!(
            body(&cut).len(),
            answer_len(&cut, Sent::Json).unwrap(),
            "{max}"
        );
        assert!(body(&cut).len() <= max, "{max}");
        assert_eq!(cut.truncated.is_none(), max >= size, "{max}");
    }

    // Lines go with the excerpt. The next page would not have them, so the
    // answer stops naming it and says that lines are left out.
    let mut named = output(&[FLOOR], FLOOR);
    named.identifier = Some(IdentifierMatches::new(false, Some("9".into())));
    for hit in &mut named.hits {
        hit.lines = Some(vec![fyrr_core::mcp::IdentifierLine {
            start: 0,
            text: "ž".repeat(400),
        }]);
    }
    let max = body(&named).len() - 1;
    fit_response(&mut named, max, Sent::Json).unwrap();
    assert!(body(&named).len() <= max);
    let last = named.hits.last().unwrap();
    assert_eq!(
        (named.hits.len(), &last.excerpt, &last.lines),
        (FLOOR, &None, &None)
    );
    assert_eq!(named.identifier, Some(IdentifierMatches::new(true, None)));

    // Single-pass JSON encoding serializes once when fitting and matches
    // `fit_response` byte-for-byte across fitting, boundary, and overflow caps.
    for max in [size + 1, size, size - 1, size / 2] {
        let mut expected = out.clone();
        fit_response(&mut expected, max, Sent::Json).unwrap();
        let expected_bytes = serde_json::to_vec(&expected).unwrap();

        let mut fast = out.clone();
        BUDGET_SERIALIZED_BYTES.with(|count| count.set(0));
        let fast_bytes = encode_json_response(&mut fast, Some(max)).unwrap();
        let serialized = BUDGET_SERIALIZED_BYTES.with(|count| count.get());
        assert_eq!(fast_bytes, expected_bytes, "max={max}");
        assert_eq!(fast, expected, "max={max}");
        if max >= size {
            assert_eq!(serialized, size, "fitting JSON must serialize only once");
        }
    }
    let mut impossible_json = out.clone();
    assert_eq!(
        encode_json_response(&mut impossible_json, Some(10)),
        Err(ReaderError::Busy)
    );

    // Compact MCP fits far more hits under the same budget, tracks interior
    // rank shifts (10 -> 9), and matches the exact serialized MCP wire bytes.
    let compact_size = sent_compact_len(&out);
    assert!(compact_size < size);
    let mut whole_compact = out.clone();
    fit_response(&mut whole_compact, compact_size, Sent::McpCompact).unwrap();
    assert_eq!(whole_compact, out);
    let mut asymmetric = output(&[10, FLOOR], 6);
    for hit in &mut asymmetric.hits {
        hit.record_uri = Some(format!("https://example.test/{}/", hit.root_id));
    }
    let asym_size = sent_compact_len(&asymmetric);
    for max in [asym_size - 1, asym_size / 2, asym_size / 4] {
        let mut cut = asymmetric.clone();
        fit_response(&mut cut, max, Sent::McpCompact).unwrap();
        assert_eq!(
            sent_compact_len(&cut),
            answer_len(&cut, Sent::McpCompact).unwrap(),
            "{max}"
        );
        assert!(sent_compact_len(&cut) <= max, "{max}");
        let rendered = crate::serve::compact::format_search(&cut);
        let links: Vec<_> = rendered
            .lines()
            .filter(|line| line.starts_with("https://"))
            .collect();
        let kept: Vec<_> = cut
            .hits
            .iter()
            .map(|hit| hit.record_uri.as_deref().unwrap())
            .collect();
        assert_eq!(links, kept);
    }
    let mut impossible = output(&[2], 1);
    assert_eq!(
        fit_response(&mut impossible, 10, Sent::McpCompact),
        Err(ReaderError::Busy)
    );
}
