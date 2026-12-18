use super::*;

#[test]
fn widened_distances_cover_the_last_partial_block_in_partition_order() {
    use arrow_array::types::Float16Type;
    use half::f16;

    // Two full blocks with equal distances and the nearest center in the tail.
    let rows = (0..35).map(|i| {
        let mut row = vec![Some(f16::ZERO); 1024];
        row[i] = Some(f16::ONE);
        Some(row)
    });
    let centers = FixedSizeListArray::from_iter_primitive::<Float16Type, _, _>(rows, 1024);
    let key = centers.value(34);
    let (ids, distances, _) = centroid_order(&centers, key.as_ref(), false, None, 16)
        .unwrap()
        .into_sorted();
    let norms_bytes = (35 * std::mem::size_of::<f32>()) as u64;
    let total_bytes = (35 * 1024 * std::mem::size_of::<f32>()) as u64 + norms_bytes;
    for budget in [norms_bytes - 1, total_bytes - 1, total_bytes] {
        let cached = CachedCentroids::default();
        for cosine in [false, true] {
            let cache = CentroidCache {
                budget,
                cached: &cached,
            };
            let (order, scores, _) =
                centroid_order(&centers, key.as_ref(), cosine, Some(cache), 16)
                    .unwrap()
                    .into_sorted();
            let (reference, expected, _) = centroid_order(&centers, key.as_ref(), cosine, None, 16)
                .unwrap()
                .into_sorted();
            assert_eq!(order, reference);
            assert!(
                scores
                    .iter()
                    .zip(expected.iter())
                    .all(|(a, b)| a.to_bits() == b.to_bits())
            );
            assert_eq!(cached.values.get().is_some(), budget == total_bytes);
            assert_eq!(
                cached.norms.get().is_some(),
                cosine && budget >= norms_bytes
            );
        }
    }
    // Exercise the slice kernel even when the dev build uses Arrow.
    let (direct, angles) = widened_distances::<false>(&centers, key.as_ref(), true, None).unwrap();
    let angles = angles.unwrap();
    for (i, &id) in ids.iter().enumerate() {
        assert_eq!(direct[id as usize], distances[i]);
        assert_eq!(angles[id as usize], if id == 34 { 0.0 } else { 1.0 });
    }
    let order: Vec<_> = ids.iter().copied().zip(distances.iter().copied()).collect();
    assert_eq!(order[0], (34, 0.0));
    let mut rest = order[1..].to_vec();
    rest.sort_unstable_by_key(|pair| pair.0);
    assert!(rest.into_iter().eq((0..34).map(|i| (i, 2.0))));

    // The short centroid is aligned with the query but farther away in L2.
    // Keep the native distances paired with the reordered partition IDs.
    let centers = FixedSizeListArray::from_iter_primitive::<Float16Type, _, _>(
        [[0.75, 0.25], [0.25, 0.0]].map(|r| Some(r.map(|x| Some(f16::from_f32(x))))),
        2,
    );
    let key = Float16Array::from(vec![f16::ONE, f16::ZERO]);
    let (ids, distances, _) = centroid_order(&centers, &key, true, None, 16)
        .unwrap()
        .into_sorted();
    assert_eq!(ids.as_slice(), &[1, 0]);
    assert_eq!(distances.as_slice(), &[0.5625, 0.125]);

    // A zero-length centroid produces NaN cosine distance and falls back to L2 order.
    let with_zero = FixedSizeListArray::from_iter_primitive::<Float16Type, _, _>(
        [[0.0, 0.0], [0.75, 0.25], [0.25, 0.0]].map(|r| Some(r.map(|x| Some(f16::from_f32(x))))),
        2,
    );
    let (ids, distances, separated) = centroid_order(&with_zero, &key, true, None, 16)
        .unwrap()
        .into_sorted();
    assert!(!separated);
    assert_eq!(ids.as_slice(), &[1, 2, 0]);
    assert_eq!(distances.as_slice(), &[0.125, 0.5625, 1.0]);

    // In 16 dimensions the gap must be at least one. Seven aligned
    // centers are insufficient, eight reach it, 128 leave no gap.
    for (aligned, separated) in [(7, false), (8, true), (128, false)] {
        let rows = (0..256).map(|i| {
            let mut row = [Some(f16::ZERO); 16];
            row[usize::from(i < 256 - aligned)] = Some(f16::ONE);
            Some(row)
        });
        let centers = FixedSizeListArray::from_iter_primitive::<Float16Type, _, _>(rows, 16);
        let key = centers.value(255);
        let ranked = centroid_order(&centers, key.as_ref(), true, None, 16).unwrap();
        assert_eq!(ranked.separated, separated);
        // Partial sort keeps the unsorted tail untouched until a sparse walk needs it.
        assert_eq!(ranked.sorted_prefix, 128);
    }

    // Derived cosine matches Lance's cosine batch kernel and lazy take_probes
    // matches a full sort across dense and sparse admitted counts.
    let mut rng = fyrr_test_support::testgen::Rng::new(90210);
    let dim = 64usize;
    let count = 300usize;
    let mut flat = Vec::with_capacity(count * dim);
    for _ in 0..(count * dim) {
        let v = (rng.below(2001) as f32 - 1000.0) / 1000.0;
        flat.push(Some(f16::from_f32(v)));
    }
    let rows = flat.chunks_exact(dim).map(|c| Some(c.to_vec()));
    let centers = FixedSizeListArray::from_iter_primitive::<Float16Type, _, _>(
        rows,
        i32::try_from(dim).unwrap(),
    );
    let key = centers.value(42);
    let (l2, angles) = widened_distances::<false>(&centers, key.as_ref(), true, None).unwrap();
    let angles = angles.unwrap();
    let q_f32 = key
        .as_any()
        .downcast_ref::<Float16Array>()
        .unwrap()
        .values()
        .to_f32_vec();
    let c_f32 = centers
        .values()
        .as_any()
        .downcast_ref::<Float16Array>()
        .unwrap()
        .values()
        .to_f32_vec();
    let mut ref_cos = vec![0.0f32; count];
    lance_linalg::distance::cosine_distance_batch_into(&q_f32, &c_f32, dim, &mut ref_cos);
    for (got, want) in angles.iter().zip(ref_cos.iter()) {
        assert!((got - want).abs() < 1e-5, "got={got} want={want}");
    }
    let mut lazy = RankedCentroids::new(l2.clone(), Some(angles.clone()), dim, 128);
    let (full_ids, full_dists, _) =
        RankedCentroids::new(l2, Some(angles), dim, count).into_sorted();
    let full_ranked = full_ids.iter().copied().zip(full_dists.iter().copied());
    let dense_admitted = vec![10u32; count];
    let got_dense = lazy.take_probes(&dense_admitted, 32, 320, None);
    let want_dense = take_probes(full_ranked.clone(), &dense_admitted, 32, 320, None);
    assert_eq!(got_dense, want_dense);
    assert_eq!(lazy.sorted_prefix, 128);
    let sparse_admitted: Vec<u32> = (0..count).map(|i| u32::from(i % 7 == 0)).collect();
    let got_sparse = lazy.take_probes(&sparse_admitted, 32, 40, Some((36, 36)));
    let want_sparse = take_probes(full_ranked, &sparse_admitted, 32, 40, Some((36, 36)));
    assert_eq!(got_sparse, want_sparse);
    assert_eq!(lazy.sorted_prefix, count);
}

#[test]
fn routing_needs_the_same_metric_and_the_same_centroids_in_order() {
    use DistanceType::{Cosine, L2};
    use arrow_array::types::Float16Type;
    use half::f16;

    let make = |values: [f32; 2]| {
        FixedSizeListArray::from_iter_primitive::<Float16Type, _, _>(
            values.map(|x| Some([Some(f16::from_f32(x))])),
            1,
        )
    };
    let a = make([1.0, 2.0]);
    let b = make([1.0, 2.0]);
    let reversed = make([2.0, 1.0]);
    let agrees = |last| same_routing([(Cosine, Some(&a)), (Cosine, Some(&b)), last].into_iter());
    assert!(agrees((Cosine, Some(&b))));
    assert!(!agrees((L2, Some(&b))));
    assert!(!agrees((Cosine, Some(&reversed))));
    assert!(!agrees((Cosine, None)));
}

#[test]
fn probes_stop_at_nprobes_for_full_partitions_and_widen_for_sparse_ones() {
    let ranked = |n: u32| (0..n).map(|p| (p, p as f32));
    // Unrestricted subject, partitions of average size: exactly nprobes.
    let full = vec![10; 8];
    assert_eq!(take_probes(ranked(8), &full, 3, 30, None).0, vec![0, 1, 2]);
    // Sparse subject: one admitted row per partition, every other partition
    // empty. It keeps probing until it has seen as many rows as the target.
    let sparse: Vec<u32> = (0..40).map(|p| u32::from(p % 2 == 0)).collect();
    let (ids, distances, cut) = take_probes(ranked(40), &sparse, 3, 5, None);
    assert_eq!(ids, vec![0, 2, 4, 6, 8]);
    assert_eq!(distances, vec![0.0, 2.0, 4.0, 6.0, 8.0]);
    assert!(!cut);
    // A subject with fewer rows than the target probes all its partitions.
    let (ids, _, cut) = take_probes(ranked(40), &sparse, 3, 1_000, None);
    assert_eq!(ids.len(), 20);
    assert!(!cut);
    // Large admitted partitions never cut the probe count below nprobes.
    assert_eq!(
        take_probes(ranked(8), &[1_000; 8], 3, 30, None).0,
        vec![0, 1, 2]
    );
    // The earlier stop: 4 partitions holding 2 rows end the walk that the
    // target would take to 20 partitions: it cuts the walk short. Only
    // partitions with a row count.
    let (ids, _, cut) = take_probes(ranked(40), &sparse, 3, 1_000, Some((4, 2)));
    assert_eq!(ids, vec![0, 2, 4, 6]);
    assert!(cut);
    // It needs its rows as well as its partitions.
    let (ids, _, _) = take_probes(ranked(40), &sparse, 3, 1_000, Some((4, 6)));
    assert_eq!(ids.len(), 6);
    // It never stops before nprobes partitions.
    let (ids, _, _) = take_probes(ranked(40), &sparse, 3, 1_000, Some((1, 1)));
    assert_eq!(ids.len(), 3);
    // A subject whose rows sit in fewer partitions than the limit searches
    // all of them, as without the earlier stop.
    let (ids, _, cut) = take_probes(ranked(40), &sparse, 3, 1_000, Some((30, 1)));
    assert_eq!(ids.len(), 20);
    assert!(!cut);
    // A stop after the last partition with a row cuts nothing short.
    let (ids, _, cut) = take_probes(ranked(40), &sparse, 3, 1_000, Some((20, 1)));
    assert_eq!(ids.len(), 20);
    assert!(!cut);
}

/// Over generated rankings, admitted counts, targets and earlier stops, the
/// walk with an earlier stop is a prefix of the walk without it: it searches
/// no partition that the walk without it does not, and stops at the first
/// position where either stop holds.
#[test]
#[allow(clippy::cast_possible_truncation)] // Generated values are small.
fn the_earlier_stop_walks_a_prefix_of_the_walk_without_it() {
    let mut rng = fyrr_test_support::testgen::Rng::new(1_365);
    let mut earlier = 0;
    for _ in 0..20_000 {
        let partitions = rng.between(1, 300) as usize;
        let empty = rng.below(100) as f64 / 100.0;
        let admitted: Vec<u32> = (0..partitions)
            .map(|_| {
                if rng.chance(empty) {
                    0
                } else {
                    rng.between(1, 60) as u32
                }
            })
            .collect();
        let mut order: Vec<u32> = (0..partitions as u32).collect();
        rng.shuffle(&mut order);
        // Some rankings are cut short or name a partition the map lacks.
        order.truncate(rng.between(0, partitions as u64) as usize + 1);
        if rng.chance(0.1) {
            order.push(partitions as u32 + 3);
        }
        let ranked = order.iter().map(|&p| (p, p as f32));
        let nprobes = rng.between(1, 64) as usize;
        let target = rng.below(admitted.iter().map(|&r| u64::from(r)).sum::<u64>() * 2 + 2);
        let widened = (rng.between(0, 400) as usize, rng.below(2_000));
        let (today, today_distances, today_cut) =
            take_probes(ranked.clone(), &admitted, nprobes, target, None);
        let (ids, distances, cut) = take_probes(ranked, &admitted, nprobes, target, Some(widened));
        assert!(today.starts_with(&ids), "{ids:?} of {today:?}");
        assert!(today_distances.starts_with(&distances));
        // It reports a cut exactly when it took fewer partitions.
        assert!(!today_cut);
        assert_eq!(cut, ids.len() < today.len());
        // It stops only where a stop holds or the ranking ends.
        let seen = |taken: &[u32]| {
            taken
                .iter()
                .map(|&p| u64::from(admitted[p as usize]))
                .sum::<u64>()
        };
        if ids.len() < today.len() {
            earlier += 1;
            assert!(ids.len() >= nprobes && ids.len() >= widened.0);
            assert!(seen(&ids) >= widened.1);
        }
        // And at the first such position: one partition fewer met neither stop.
        if let Some((_, before)) = ids.split_last()
            && before.len() >= nprobes
        {
            assert!(seen(before) < target);
            assert!(before.len() < widened.0 || seen(before) < widened.1);
        }
    }
    assert!(earlier > 1_000, "{earlier}");
}
