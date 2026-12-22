use super::*;
use crate::ReaderError;
fn row(source: &str, root: &str, record: &str, score: f64) -> Candidate {
    Candidate {
        row_id: 0,
        source: source.into(),
        root: root.into(),
        record: Some(record.into()),
        score,
        lexical: None,
        distance: None,
    }
}
#[test]
fn the_lane_row_ids_are_those_of_both_lanes_once_in_ascending_order() {
    let lane = |ids: &[u64]| {
        ids.iter()
            .map(|id| Candidate {
                row_id: *id,
                ..row("a", "x", "1", 0.0)
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(
        lane_row_ids([&lane(&[9, 3, 9]), &lane(&[5, 3, 1])]),
        [1, 3, 5, 9]
    );
    assert!(lane_row_ids([&[], &[]]).is_empty());
}
#[test]
fn a_search_without_text_keeps_the_order_by_distance_whatever_the_weights() {
    let dense = vec![
        row("a", "z", "1", 0.2),
        row("a", "y", "1", 0.9),
        row("a", "y", "2", 0.8),
        row("a", "x", "1", 0.5),
    ];
    let order = |rows: Vec<Candidate>| {
        rows.iter()
            .map(|r| (r.root.clone(), r.score))
            .collect::<Vec<_>>()
    };
    // One row per document, best first, scores untouched.
    assert_eq!(
        order(dense_only(dense.clone(), 10, &Bonus::new(), &Selection::default()).unwrap()),
        [("y".into(), 0.9), ("x".into(), 0.5), ("z".into(), 0.2)]
    );
    assert_eq!(
        dense_only(dense, 2, &Bonus::new(), &Selection::default())
            .unwrap()
            .len(),
        2
    );
    // The fusion with a dense weight of zero loses that order.
    let none = RetrievalConfig {
        dense_weight: 0.0,
        ..RetrievalConfig::default()
    };
    let fused = compose(
        vec![row("a", "z", "1", 0.2), row("a", "y", "1", 0.9)],
        vec![],
        10,
        &none,
        &Bonus::new(),
        &Selection::default(),
    )
    .unwrap();
    assert!(fused.iter().all(|r| r.score == 0.0));
}

#[test]
fn a_fused_hit_keeps_the_raw_lexical_score_and_distance_of_its_lanes() {
    // The dense lane scores a hit by minus its distance.
    let dense = vec![row("a", "x", "1", -0.25), row("a", "y", "1", -0.5)];
    let lexical = vec![row("a", "x", "1", 7.5), row("a", "z", "1", 3.0)];
    let fused = compose(
        dense,
        lexical,
        10,
        &RetrievalConfig::default(),
        &Bonus::new(),
        &Selection::default(),
    )
    .unwrap();
    let raw = |root: &str| {
        let hit = fused.iter().find(|r| r.root == root).unwrap();
        (hit.lexical, hit.distance)
    };
    assert_eq!(raw("x"), (Some(7.5), Some(0.25)));
    assert_eq!(raw("y"), (None, Some(0.5)));
    assert_eq!(raw("z"), (Some(3.0), None));

    // Compare both complete windows to keyed composition, including
    // overlapping rows and a page with winners from both lanes.
    let keyed = |id: u64, score: f64| Candidate {
        row_id: id,
        ..row("a", &format!("{id:03}"), "1", score)
    };
    let distances: Vec<_> = (0..75).rev().map(|i| (i, i as f32 / 100.0)).collect();
    let scores: Vec<_> = (0..200).map(|i| (i * 3, (200 - i) as f32)).collect();
    let expected = compose(
        distances
            .iter()
            .map(|&(i, d)| keyed(i, -f64::from(d)))
            .collect(),
        scores
            .iter()
            .map(|&(i, s)| keyed(i, f64::from(s)))
            .collect(),
        60,
        &RetrievalConfig::default(),
        &Bonus::new(),
        &Selection::default(),
    )
    .unwrap();
    let (mut dense, lexical) = hybrid_page(
        dense_scores(distances.clone()),
        scores.clone(),
        0.5,
        HybridMode::L2,
        60,
    )
    .unwrap();
    assert!(!lexical.is_empty());
    dense.extend(lexical);
    dense.sort_by(|a, b| b.score.total_cmp(&a.score).then(a.row_id.cmp(&b.row_id)));
    assert_eq!(dense.len(), expected.len());
    for (hit, want) in dense.iter().zip(expected) {
        assert_eq!(
            (hit.row_id, hit.score, hit.distance, hit.lexical),
            (want.row_id, want.score, want.distance, want.lexical)
        );
    }
    // Hybrid RRF: normalized [0, 1] scale matches `compose` bit-for-bit,
    // preserves raw scores, and composes cleanly with boosts.
    let rrf_config = RetrievalConfig {
        fusion: fyrr_core::config::HybridFusion::Rrf,
        rrf_rank_constant: 60,
        dense_weight: 0.6,
        ..RetrievalConfig::default()
    };
    let expected_rrf = compose(
        distances
            .iter()
            .map(|&(i, d)| keyed(i, -f64::from(d)))
            .collect(),
        scores
            .iter()
            .map(|&(i, s)| keyed(i, f64::from(s)))
            .collect(),
        50,
        &rrf_config,
        &Bonus::new(),
        &Selection::default(),
    )
    .unwrap();
    assert!((expected_rrf[0].score - 1.0).abs() < 1e-12);
    assert!(expected_rrf.iter().all(|h| h.score > 0.0 && h.score <= 1.0));
    let (mut rrf_dense, rrf_lexical) = hybrid_page(
        dense_scores(distances.clone()),
        scores.clone(),
        0.6,
        HybridMode::Rrf { rank_constant: 60 },
        50,
    )
    .unwrap();
    rrf_dense.extend(rrf_lexical);
    rrf_dense.sort_by(|a, b| b.score.total_cmp(&a.score).then(a.row_id.cmp(&b.row_id)));
    assert_eq!(rrf_dense.len(), expected_rrf.len());
    for (hit, want) in rrf_dense.iter().zip(&expected_rrf) {
        assert_eq!(
            (hit.row_id, hit.score, hit.distance, hit.lexical),
            (want.row_id, want.score, want.distance, want.lexical)
        );
    }
    // A boost of +0.5 lifts a non-top RRF hit above 1.0 cleanly.
    let boosted_id = expected_rrf[5].row_id;
    let boosted = compose(
        distances
            .iter()
            .map(|&(i, d)| keyed(i, -f64::from(d)))
            .collect(),
        scores
            .iter()
            .map(|&(i, s)| keyed(i, f64::from(s)))
            .collect(),
        10,
        &rrf_config,
        &BTreeMap::from([(boosted_id, 0.5)]),
        &Selection::default(),
    )
    .unwrap();
    assert_eq!(boosted[0].row_id, boosted_id);

    // Hybrid candidate limits: L2 and multi-record/capped/boosted RRF keep
    // 75/200; single-record uncapped RRF clamps depth to [50, 75] / [50, 200].
    for (mode, depth, uncapped, expected_limits) in [
        (HybridMode::L2, 10, true, (75, 200)),
        (HybridMode::L2, 60, true, (75, 200)),
        (HybridMode::Rrf { rank_constant: 60 }, 10, true, (50, 50)),
        (HybridMode::Rrf { rank_constant: 60 }, 50, true, (50, 50)),
        (HybridMode::Rrf { rank_constant: 60 }, 60, true, (60, 60)),
        (HybridMode::Rrf { rank_constant: 60 }, 100, true, (75, 100)),
        (HybridMode::Rrf { rank_constant: 60 }, 10, false, (75, 200)),
    ] {
        assert_eq!(
            mode.candidate_limits(depth, uncapped),
            expected_limits,
            "{mode:?} depth={depth} uncapped={uncapped}"
        );
    }

    // Exact RRF scores for rank > 1 with non-default k=20 and weight=0.7, plus
    // degraded lexical-only fallback when the dense lane is empty.
    let custom_rrf = RetrievalConfig {
        fusion: fyrr_core::config::HybridFusion::Rrf,
        rrf_rank_constant: 20,
        dense_weight: 0.7,
        ..RetrievalConfig::default()
    };
    let ranked_rrf = compose(
        vec![keyed(1, -0.1), keyed(2, -0.2), keyed(3, -0.3)],
        vec![keyed(3, 9.0), keyed(1, 5.0), keyed(2, 2.0)],
        3,
        &custom_rrf,
        &Bonus::new(),
        &Selection::default(),
    )
    .unwrap();
    let score_of = |row_id| {
        ranked_rrf
            .iter()
            .find(|h| h.row_id == row_id)
            .unwrap()
            .score
    };
    let expected_1 = 0.7 * (21.0 / 21.0) + 0.3 * (21.0 / 22.0);
    let expected_2 = 0.7 * (21.0 / 22.0) + 0.3 * (21.0 / 23.0);
    let expected_3 = 0.7 * (21.0 / 23.0) + 0.3 * (21.0 / 21.0);
    assert!((score_of(1) - expected_1).abs() < 1e-12);
    assert!((score_of(2) - expected_2).abs() < 1e-12);
    assert!((score_of(3) - expected_3).abs() < 1e-12);

    let degraded = compose(
        Vec::new(),
        vec![keyed(1, 9.0), keyed(2, 5.0)],
        2,
        &custom_rrf,
        &Bonus::new(),
        &Selection::default(),
    )
    .unwrap();
    assert!((degraded[0].score - 0.3 * 1.0).abs() < 1e-12);
    assert!((degraded[1].score - 0.3 * (21.0 / 22.0)).abs() < 1e-12);
}

#[test]
fn composition_cases() {
    for (name, dense, lexical, expected, scores) in [
        (
            "constant lanes and union before grouping",
            vec![row("a", "x", "1", 4.0), row("b", "y", "1", 4.0)],
            vec![row("a", "x", "2", 9.0)],
            Ok(vec![("a", "x", "1"), ("b", "y", "1")]),
            vec![0.25, 0.25],
        ),
        (
            "source cap and unique documents",
            vec![
                row("a", "same", "same", 3.0),
                row("a", "two", "1", 2.0),
                row("a", "three", "1", 1.0),
                row("b", "same", "same", 0.0),
            ],
            vec![],
            Ok(vec![
                ("a", "same", "same"),
                ("a", "two", "1"),
                ("b", "same", "same"),
                ("a", "three", "1"),
            ]),
            vec![],
        ),
        (
            "nonfinite score",
            vec![row("a", "x", "1", f64::NAN)],
            vec![],
            Err(ReaderError::StorageUnavailable),
            vec![],
        ),
    ] {
        let result = compose(
            dense,
            lexical,
            75,
            &RetrievalConfig::default(),
            &Bonus::new(),
            &Selection::default(),
        );
        match expected {
            Err(error) => assert_eq!(result.unwrap_err(), error, "{name}"),
            Ok(keys) => {
                let result = result.unwrap();
                assert_eq!(
                    result.iter().map(Candidate::key).collect::<Vec<_>>(),
                    keys.into_iter()
                        .map(|(s, r, id)| (s, r, Some(id)))
                        .collect::<Vec<_>>(),
                    "{name}"
                );
                for (row, score) in result.iter().zip(scores) {
                    assert_eq!(row.score, score, "{name}");
                }
            }
        }
    }
    let single: Vec<_> = (0..80)
        .map(|i| row("a", &format!("{i:02}"), "0", 80.0 - f64::from(i)))
        .collect();
    let mut multi = single.clone();
    multi.extend([row("b", "b1", "0", -1.0), row("b", "b2", "0", -2.0)]);
    for (spread, rows, limit) in [
        (false, &single, 3),
        (false, &single, 50),
        (false, &single, 75),
        (true, &multi, 50),
        (true, &multi, 75),
    ] {
        let result = compose(
            rows.clone(),
            vec![],
            limit,
            &RetrievalConfig::default(),
            &Bonus::new(),
            &Selection::default(),
        )
        .unwrap();
        // The answer holds as many hits as the request asks for.
        assert_eq!(result.len(), limit);
        if spread {
            assert_eq!(
                result
                    .iter()
                    .take(4)
                    .map(|r| r.source.as_str())
                    .collect::<Vec<_>>(),
                ["a", "a", "b", "b"]
            );
            assert!(
                result
                    .iter()
                    .skip(4)
                    .enumerate()
                    .all(|(i, r)| r.root == format!("{:02}", i + 2))
            );
        } else {
            assert!(
                result
                    .iter()
                    .enumerate()
                    .all(|(i, r)| r.root == format!("{i:02}"))
            );
        }
    }
    for (weight, first) in [
        (1.0, "dense"),
        (0.0, "lexical"),
        (0.25, "lexical"),
        (0.5, "dense"),
    ] {
        let dense = vec![row("a", "dense", "0", 2.0), row("a", "shared", "0", 1.0)];
        let lexical = vec![row("b", "lexical", "0", 2.0), row("a", "shared", "0", 1.0)];
        let retrieval = RetrievalConfig {
            source_cap: 0,
            dense_weight: weight,
            ..RetrievalConfig::default()
        };
        let result = compose(
            dense,
            lexical,
            75,
            &retrieval,
            &Bonus::new(),
            &Selection::default(),
        )
        .unwrap();
        assert_eq!(result[0].root, first, "weight={weight}");
        if weight == 0.5 {
            assert_eq!(result[0].score, result[1].score);
            assert_eq!(result.len(), 3);
        }
    }

    // A common term matches the runner-up and many other records equally.
    // It should not erase a clear distance lead, but can decide a close race.
    for (distance, weight, first) in [
        (0.5, 0.5, "nearest"),
        (0.01, 0.5, "both"),
        (0.5, 0.1, "both"),
        (0.01, 0.99, "nearest"),
    ] {
        let mut dense = vec![
            row("s", "nearest", "1", 0.0),
            row("s", "both", "1", -distance),
        ];
        dense.extend((2..DENSE_CANDIDATES).map(|i| row("s", &format!("d{i}"), "1", -1.0)));
        let mut lexical = vec![row("s", "both", "1", 1.0)];
        lexical.extend((1..LEXICAL_CANDIDATES).map(|i| row("s", &format!("l{i}"), "1", 1.0)));
        let hits = compose(
            dense,
            lexical,
            1,
            &RetrievalConfig {
                dense_weight: weight,
                ..RetrievalConfig::default()
            },
            &Bonus::new(),
            &Selection::default(),
        )
        .unwrap();
        assert_eq!(hits[0].root, first, "distance={distance}, weight={weight}");
    }
}

#[test]
fn a_bonus_lifts_a_row_outside_the_limit_and_zero_bonuses_change_nothing() {
    let roots = |rows: &[Candidate]| rows.iter().map(|r| r.root.clone()).collect::<Vec<_>>();
    let lexical = || {
        // Two sources of three documents each, `w` the weakest of all.
        vec![
            row("s", "a", "1", 9.0),
            row("s", "b", "1", 8.0),
            row("s", "c", "1", 7.0),
            row("t", "x", "1", 3.0),
            row("t", "y", "1", 2.0),
            row("t", "w", "1", 1.0),
        ]
        .into_iter()
        .enumerate()
        .map(|(row_id, row)| Candidate {
            row_id: row_id as u64,
            ..row
        })
        .collect::<Vec<_>>()
    };
    let capped = RetrievalConfig {
        source_cap: 2,
        ..RetrievalConfig::default()
    };
    let run = |bonus: &Bonus, limit| {
        compose(
            vec![],
            lexical(),
            limit,
            &capped,
            bonus,
            &Selection::default(),
        )
        .unwrap()
    };
    // Without a bonus, `w` is outside the top 3.
    let plain = run(&Bonus::new(), 3);
    assert!(!roots(&plain).contains(&"w".to_owned()));
    // A bonus of zero everywhere, however it is spelled, leaves the answer as it was.
    let zeros: Bonus = (0..6).map(|id| (id, 0.0)).collect();
    assert_eq!(roots(&run(&zeros, 3)), roots(&plain));
    assert_eq!(roots(&run(&zeros, 6)), roots(&run(&Bonus::new(), 6)));
    // A bonus of 1 puts `w` first, over the whole candidate set.
    let lifted = run(&Bonus::from([(5, 1.0)]), 3);
    assert_eq!(roots(&lifted)[0], "w");
}

#[test]
fn a_distance_score_is_normalized_before_a_bonus_is_added() {
    // Scores are negated distances: a bonus of 1 would swamp them as they are.
    let dense = || {
        vec![
            row("a", "x", "1", -100.0),
            row("a", "y", "1", -300.0),
            row("a", "z", "1", -500.0),
        ]
        .into_iter()
        .enumerate()
        .map(|(row_id, row)| Candidate {
            row_id: row_id as u64,
            ..row
        })
        .collect::<Vec<_>>()
    };
    let roots = |rows: &[Candidate]| rows.iter().map(|r| r.root.clone()).collect::<Vec<_>>();
    // A small bonus does not reorder, and the reported distance stays raw.
    let small = dense_only(dense(), 3, &Bonus::from([(2, 0.05)]), &Selection::default()).unwrap();
    assert_eq!(roots(&small), ["x", "y", "z"]);
    assert!(small.iter().all(|r| (0.0..=1.05).contains(&r.score)));
    assert_eq!(small[0].distance, Some(100.0));
    let lifted = dense_only(dense(), 3, &Bonus::from([(2, 1.0)]), &Selection::default()).unwrap();
    assert_eq!(roots(&lifted), ["z", "x", "y"]);
}

/// `(source, root, record)` rows of one lane, best first, with row ids 0, 1, ...
fn lane(rows: &[(&str, &str, &str)]) -> Vec<Candidate> {
    rows.iter()
        .enumerate()
        .map(|(id, (source, root, record))| Candidate {
            row_id: id as u64,
            ..row(source, root, record, 100.0 - id as f64)
        })
        .collect()
}
/// A cap of at most `max` hits per value, given by the value of each row id.
fn cap(max: usize, values: &[Option<&str>]) -> ValueCap {
    ValueCap {
        max,
        values: values
            .iter()
            .enumerate()
            .filter_map(|(id, value)| Some((id as u64, (*value)?.to_owned())))
            .collect(),
    }
}
fn keys(rows: &[Candidate]) -> Vec<String> {
    rows.iter()
        .map(|r| format!("{}:{}", r.root, r.record.as_deref().unwrap()))
        .collect()
}

#[test]
fn a_cap_per_value_drops_the_hits_over_it_whatever_selects_them() {
    let rows = || {
        lane(&[
            ("a", "d0", "1"),
            ("a", "d1", "1"),
            ("a", "d2", "1"),
            ("a", "d3", "1"),
        ])
    };
    // Rows 0, 1 and 2 have the author x, row 3 the author y.
    let authors = [Some("x"), Some("x"), Some("x"), Some("y")];
    let selection = Selection {
        records: false,
        caps: vec![cap(2, &authors)],
    };
    let uncapped = RetrievalConfig {
        source_cap: 0,
        ..RetrievalConfig::default()
    };
    // The cap is hard: the limit does not bring the third hit of x back.
    let by_text = compose(vec![], rows(), 10, &uncapped, &Bonus::new(), &selection).unwrap();
    assert_eq!(keys(&by_text), ["d0:1", "d1:1", "d3:1"]);
    // The source cap skips d2 and d3 first; the rows it gives back honour the
    // cap: d2 fills the second place of x, so d3 is no hit.
    let spread = RetrievalConfig {
        source_cap: 2,
        ..RetrievalConfig::default()
    };
    let by_source = compose(
        vec![],
        rows(),
        10,
        &spread,
        &Bonus::new(),
        &Selection {
            records: false,
            caps: vec![cap(2, &[Some("x"), Some("y"), Some("x"), Some("x")])],
        },
    )
    .unwrap();
    assert_eq!(keys(&by_source), ["d0:1", "d1:1", "d2:1"]);
    // A vector ranking is capped the same way, then cut at the limit.
    let by_vector = dense_only(rows(), 2, &Bonus::new(), &selection).unwrap();
    assert_eq!(keys(&by_vector), ["d0:1", "d1:1"]);
    let deeper = dense_only(rows(), 3, &Bonus::new(), &selection).unwrap();
    assert_eq!(keys(&deeper), ["d0:1", "d1:1", "d3:1"]);
    // Two caps both hold, and a row with no value is under none.
    let both = Selection {
        records: false,
        caps: vec![
            cap(2, &authors),
            cap(1, &[None, Some("p"), None, Some("p")]),
        ],
    };
    let by_both = dense_only(rows(), 10, &Bonus::new(), &both).unwrap();
    assert_eq!(keys(&by_both), ["d0:1", "d1:1"]);
    let unvalued = Selection {
        records: false,
        caps: vec![cap(1, &[None, None, None, None])],
    };
    assert_eq!(
        dense_only(rows(), 10, &Bonus::new(), &unvalued)
            .unwrap()
            .len(),
        4
    );
}

#[test]
fn a_hit_is_a_record_only_when_the_request_asks_for_every_record() {
    let rows = || {
        lane(&[
            ("a", "d0", "1"),
            ("a", "d0", "2"),
            ("a", "d1", "1"),
            ("a", "d0", "3"),
        ])
    };
    let uncapped = RetrievalConfig {
        source_cap: 0,
        ..RetrievalConfig::default()
    };
    let every = Selection {
        records: true,
        caps: vec![],
    };
    let run = |selection: &Selection| {
        compose(rows(), vec![], 10, &uncapped, &Bonus::new(), selection).unwrap()
    };
    assert_eq!(keys(&run(&Selection::default())), ["d0:1", "d1:1"]);
    assert_eq!(keys(&run(&every)), ["d0:1", "d0:2", "d1:1", "d0:3"]);
    assert_eq!(
        keys(&dense_only(rows(), 10, &Bonus::new(), &every).unwrap()),
        ["d0:1", "d0:2", "d1:1", "d0:3"]
    );
    // A cap counts records then: two of the three records of d0, and d1.
    let capped = Selection {
        records: true,
        caps: vec![cap(2, &[Some("x"), Some("x"), Some("y"), Some("x")])],
    };
    assert_eq!(keys(&run(&capped)), ["d0:1", "d0:2", "d1:1"]);
}
#[test]
fn the_final_pass_keeps_one_row_per_record_and_refuses_a_nonfinite_score() {
    let with_id = |row_id: u64, score: f64| Candidate {
        row_id,
        ..row("a", "d0", "1", score)
    };
    let every = Selection {
        records: true,
        caps: vec![],
    };
    // A record twice in the dense lane, boosted: one row, the better one.
    let bonus = Bonus::from([(1, 0.5), (2, 0.25)]);
    let hits = dense_only(vec![with_id(1, 0.2), with_id(2, 0.9)], 10, &bonus, &every).unwrap();
    assert_eq!(hits.iter().map(|hit| hit.row_id).collect::<Vec<_>>(), [2]);
    let hits = compose(
        vec![with_id(1, 0.2), with_id(2, 0.9)],
        vec![with_id(3, 4.0), with_id(4, 1.0)],
        10,
        &RetrievalConfig::default(),
        &bonus,
        &every,
    )
    .unwrap();
    assert_eq!(hits.len(), 1);
    // A bonus that makes a score nonfinite reaches the final check of both paths.
    for bad in [f64::NAN, f64::INFINITY] {
        let bonus = Bonus::from([(1, bad)]);
        assert_eq!(
            dense_only(
                vec![with_id(1, 0.2), row("a", "d1", "1", 0.1)],
                10,
                &bonus,
                &every
            )
            .map(|_| ()),
            Err(ReaderError::StorageUnavailable)
        );
        assert_eq!(
            compose(
                vec![with_id(1, 0.2)],
                vec![],
                10,
                &RetrievalConfig::default(),
                &bonus,
                &every
            )
            .map(|_| ()),
            Err(ReaderError::StorageUnavailable)
        );
    }
}

/// A record in both lanes is one hit: the row and row id of the dense lane, the
/// weighted sum of both lanes' scores plus its bonus, and both raw scores.
/// Ties at zero, a negative zero among them, keep the order by key.
#[test]
fn a_record_of_both_lanes_is_the_dense_row_with_the_sum_of_their_scores() {
    let with_id = |id: u64, row: Candidate| Candidate { row_id: id, ..row };
    let dense = vec![
        with_id(1, row("a", "x", "1", -0.5)),
        with_id(2, row("a", "y", "1", -0.0)),
        with_id(3, row("b", "z", "1", 0.0)),
    ];
    let lexical = vec![
        with_id(7, row("a", "x", "1", 2.0)),
        with_id(8, row("b", "w", "1", 0.0)),
    ];
    let bonus = Bonus::from([(1, 0.25), (8, 0.0)]);
    let fused = compose(
        dense,
        lexical,
        10,
        &RetrievalConfig::default(),
        &bonus,
        &Selection::default(),
    )
    .unwrap();
    let observed: Vec<_> = fused
        .iter()
        .map(|r| (r.row_id, r.root.as_str(), r.score, r.lexical, r.distance))
        .collect();
    // The lanes as `compose` normalizes them, best first.
    let mut dense = vec![
        row("b", "z", "1", 0.0),
        row("a", "y", "1", -0.0),
        row("a", "x", "1", -0.5),
    ];
    let mut lexical = vec![row("a", "x", "1", 2.0), row("b", "w", "1", 0.0)];
    normalize(&mut dense);
    normalize(&mut lexical);
    let x = 0.0 + dense[2].score * 0.5 + lexical[0].score * 0.5 + 0.25;
    assert_eq!(observed[0], (1, "x", x, Some(2.0), Some(0.5)));
    assert_eq!(
        observed[1..].iter().map(|r| (r.0, r.1)).collect::<Vec<_>>(),
        [(2, "y"), (3, "z"), (8, "w")]
    );
}

/// Generated ranked lists, each holding a document at most once (`queries`
/// and `sub_queries` group by document), with every weight and rank constant a
/// request may give: each document is one hit; its score is the sum, over the
/// lists in request order, of the weight of the list over the rank constant
/// plus its rank; its candidate is the one of the first list that gave it
/// most; the hits are best first and, at an equal score, in document order.
#[test]
fn reciprocal_rank_fusion_matches_its_definition() {
    use fyrr_core::mcp::FusionMethod;
    let mut rng = fyrr_test_support::testgen::Rng::new(288);
    let documents = ["a", "b", "c", "d", "e", "f", "g", "h"];
    for case in 0..20_000 {
        let lists: Vec<Vec<Candidate>> = (0..rng.between(1, 4))
            .map(|list| {
                let mut roots = documents.to_vec();
                rng.shuffle(&mut roots);
                roots.truncate(rng.index(documents.len() + 1));
                roots
                    .into_iter()
                    .map(|root| Candidate {
                        row_id: list,
                        ..row(rng.pick(&["s", "t"]), root, "1", 0.0)
                    })
                    .collect()
            })
            .collect();
        let fusion = Fusion {
            method: FusionMethod::Rrf,
            rank_constant: rng.chance(0.5).then(|| *rng.pick(&[1, 2, 60, u32::MAX])),
            weights: rng.chance(0.7).then(|| {
                lists
                    .iter()
                    .map(|_| {
                        *rng.pick(&[
                            0.0,
                            0.5,
                            1.0,
                            1.0,
                            3.0,
                            fyrr_core::limits::mcp::MAX_FUSION_WEIGHT,
                        ])
                    })
                    .collect()
            }),
        };
        let constant = f64::from(fusion.rank_constant.unwrap_or(60));
        // Per document: the score, the best part and the first list that gave it.
        let mut expected: BTreeMap<(String, String), (f64, f64, usize)> = BTreeMap::new();
        for (list, rows) in lists.iter().enumerate() {
            let weight = fusion.weights.as_ref().map_or(1.0, |w| w[list]);
            for (rank, row) in rows.iter().enumerate() {
                let part = weight / (constant + rank as f64 + 1.0);
                let entry = expected
                    .entry((row.source.clone(), row.root.clone()))
                    .or_insert((0.0, f64::NEG_INFINITY, list));
                entry.0 += part;
                if part > entry.1 {
                    (entry.1, entry.2) = (part, list);
                }
            }
        }
        let fused = reciprocal_rank_fusion(lists.clone(), &fusion);
        let context = format!("case {case}: {fusion:?} {lists:?}");
        assert_eq!(fused.len(), expected.len(), "{context}");
        for (list, hit) in &fused {
            let (score, _, from) = expected[&(hit.source.clone(), hit.root.clone())];
            assert_eq!(hit.score, score, "{context}");
            assert_eq!((*list, hit.row_id), (from, from as u64), "{context}");
        }
        for pair in fused.windows(2) {
            let (a, b) = (&pair[0].1, &pair[1].1);
            assert!(
                a.score > b.score
                    || a.score == b.score && (&a.source, &a.root) < (&b.source, &b.root),
                "{context}"
            );
        }
    }
}
