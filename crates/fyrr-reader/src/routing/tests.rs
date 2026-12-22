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
        let cached = std::sync::Arc::new(CachedCentroids::default());
        for cosine in [false, true] {
            let cache = CentroidCache {
                budget,
                pool: None,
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
            assert_eq!(cached.has_values(), budget == total_bytes);
            assert_eq!(
                cached.norms.get().is_some(),
                cosine && budget >= norms_bytes
            );
        }
    }
    // When spare table budget is short, widened centroids draw only the shortfall
    // from reclaimable MemoryPool permits and drop immediately on pool pressure.
    let values_bytes = (35 * 1024 * std::mem::size_of::<f32>()) as u64;
    let partial_budget = norms_bytes + 4096;
    let extra_bytes = values_bytes - 4096;
    let extra_pages = usize::try_from(extra_bytes.div_ceil(crate::generation::PAGE_BYTES)).unwrap();
    let pool = crate::generation::MemoryPool::new(
        std::sync::Arc::new(tokio::sync::Semaphore::new(extra_pages)),
        0,
    );
    let cached = std::sync::Arc::new(CachedCentroids::default());
    let cache = CentroidCache {
        budget: partial_budget,
        pool: Some(&pool),
        cached: &cached,
    };
    let (order, scores, _) = centroid_order(&centers, key.as_ref(), true, Some(cache), 16)
        .unwrap()
        .into_sorted();
    assert_eq!(order, ids);
    assert_eq!(scores, distances);
    assert!(cached.has_values(), "shortfall funded from pool permits");
    assert_eq!(
        pool.permits.available_permits(),
        0,
        "only the shortfall above spare budget is claimed"
    );
    // An active reader holding the read guard blocks synchronous reclaim until
    // the reader finishes, then `reclaim()` returns with every page already free.
    let read_guard = cached.lock_values_read();
    assert!(read_guard.is_some());
    let (reclaim_done_tx, reclaim_done_rx) = std::sync::mpsc::channel();
    let pool_for_reclaim = pool.clone();
    let reclaimer = std::thread::spawn(move || {
        let freed = pool_for_reclaim.reclaim();
        let avail = pool_for_reclaim.permits.available_permits();
        reclaim_done_tx.send((freed, avail)).unwrap();
    });
    assert!(
        reclaim_done_rx
            .recv_timeout(std::time::Duration::from_millis(20))
            .is_err(),
        "reclaim must wait for active reader guard before freeing permit"
    );
    assert_eq!(pool.permits.available_permits(), 0);
    drop(read_guard);
    let (freed, avail_after) = reclaim_done_rx
        .recv_timeout(std::time::Duration::from_secs(5))
        .unwrap();
    reclaimer.join().unwrap();
    assert!(freed);
    assert!(!cached.has_values());
    assert_eq!(
        avail_after, extra_pages,
        "reclaim must synchronously return every permit before returning"
    );
    // Refill cache, then verify QueryEmbeddings::prepare reclaims it instead of failing Busy.
    let cache = CentroidCache {
        budget: partial_budget,
        pool: Some(&pool),
        cached: &cached,
    };
    centroid_order(&centers, key.as_ref(), true, Some(cache), 16).unwrap();
    assert_eq!(pool.permits.available_permits(), 0);
    let embed_cfg = fyrr_core::config::EmbeddingConfig {
        reader_live: true,
        dimensions: 1024,
        spend: Some(fyrr_core::config::SpendConfig {
            limit_microusd: 1_000_000,
            max_call_microusd: 100,
        }),
        ..Default::default()
    };
    let query_embed = crate::embedding::QueryEmbeddings::charging(
        &embed_cfg,
        pool.clone(),
        &crate::provider::Spent::default(),
    )
    .unwrap();
    let work = query_embed
        .prepare(&["reclaims centroid cache"])
        .expect("embedding claim must reclaim optional centroid cache");
    assert!(!cached.has_values());
    drop(work);
    assert_eq!(pool.permits.available_permits(), extra_pages);
    // Refill cache once more and confirm direct pool.try_claim reclaims it too.
    let cache = CentroidCache {
        budget: partial_budget,
        pool: Some(&pool),
        cached: &cached,
    };
    centroid_order(&centers, key.as_ref(), true, Some(cache), 16).unwrap();
    assert_eq!(pool.permits.available_permits(), 0);
    // Any pool claim under pressure reclaims the cached centroids first.
    let reclaimed = pool
        .try_claim(extra_bytes)
        .expect("pool reclaims optional centroid cache under pressure");
    assert!(!cached.has_values());
    assert_eq!(pool.permits.available_permits(), 0);
    // With the pool exhausted, routing falls back cleanly without caching.
    let cache = CentroidCache {
        budget: partial_budget,
        pool: Some(&pool),
        cached: &cached,
    };
    let (fallback_order, fallback_scores, _) =
        centroid_order(&centers, key.as_ref(), true, Some(cache), 16)
            .unwrap()
            .into_sorted();
    assert_eq!(fallback_order, ids);
    assert_eq!(fallback_scores, distances);
    assert!(!cached.has_values());
    drop(reclaimed);
    // Astra P2 regression: distinct 64-d centroids must preserve main's exact
    // norm kernel per budget tier: f16 norms when budget < total (invariant to
    // permit availability), and f32 norms when budget >= total.
    let dim64 = 64usize;
    let eps = f16::from_f32(2.0_f32.powi(-13));
    let mut row_a = vec![f16::ZERO; dim64];
    let mut row_b = vec![f16::ZERO; dim64];
    row_a[0] = f16::from_f32(0.5);
    row_b[0] = f16::from_f32(0.5);
    for idx in [8, 24, 40, 56] {
        row_b[idx] = eps;
    }
    let centers64 = FixedSizeListArray::from_iter_primitive::<Float16Type, _, _>(
        [row_a, row_b].map(|r| Some(r.into_iter().map(Some))),
        i32::try_from(dim64).unwrap(),
    );
    let mut q64 = vec![f16::ZERO; dim64];
    q64[0] = f16::from_f32(-1.0);
    let q64_arr: arrow_array::ArrayRef = std::sync::Arc::new(Float16Array::from(q64));
    let norms64_bytes = (2 * std::mem::size_of::<f32>()) as u64;
    let total64_bytes = norms64_bytes + (2 * dim64 * std::mem::size_of::<f32>()) as u64;
    // Budget covers norms only (< total): both pool-cached and uncached paths use f16 norms.
    let uncached64 = std::sync::Arc::new(CachedCentroids::default());
    let (uncached_order, uncached_d, _) = centroid_order(
        &centers64,
        q64_arr.as_ref(),
        true,
        Some(CentroidCache {
            budget: norms64_bytes,
            pool: None,
            cached: &uncached64,
        }),
        2,
    )
    .unwrap()
    .into_sorted();
    assert!(!uncached64.has_values());
    let cached64 = std::sync::Arc::new(CachedCentroids::default());
    let (cached_order, cached_d, _) = centroid_order(
        &centers64,
        q64_arr.as_ref(),
        true,
        Some(CentroidCache {
            budget: norms64_bytes,
            pool: Some(&pool),
            cached: &cached64,
        }),
        2,
    )
    .unwrap()
    .into_sorted();
    assert!(cached64.has_values());
    assert_eq!(cached_order, uncached_order);
    assert_eq!(cached_d, uncached_d);
    drop(cached64);
    // Budget covers values + norms (>= total): uses f32 norms matching main's budget-cached path.
    let full64 = std::sync::Arc::new(CachedCentroids::default());
    let (full_order, full_d, _) = centroid_order(
        &centers64,
        q64_arr.as_ref(),
        true,
        Some(CentroidCache {
            budget: total64_bytes,
            pool: None,
            cached: &full64,
        }),
        2,
    )
    .unwrap()
    .into_sorted();
    let (no_cache_order, no_cache_d, _) =
        centroid_order(&centers64, q64_arr.as_ref(), true, None, 2)
            .unwrap()
            .into_sorted();
    assert!(full64.has_values());
    assert_eq!(full_order, no_cache_order);
    assert_eq!(full_d, no_cache_d);
    drop(full64);
    // A concurrent query that loses `filling.try_lock()` in the full-budget tier
    // still computes f32 norms rather than locking in f16 norms for the generation.
    let contended64 = std::sync::Arc::new(CachedCentroids::default());
    let fill_guard = contended64.filling.lock().unwrap();
    let (contended_order, contended_d, _) = centroid_order(
        &centers64,
        q64_arr.as_ref(),
        true,
        Some(CentroidCache {
            budget: total64_bytes,
            pool: None,
            cached: &contended64,
        }),
        2,
    )
    .unwrap()
    .into_sorted();
    drop(fill_guard);
    assert!(!contended64.has_values());
    assert_eq!(contended_order, no_cache_order);
    assert_eq!(contended_d, no_cache_d);
    let expected_f32_norms: Vec<f32> = centers64
        .values()
        .as_any()
        .downcast_ref::<Float16Array>()
        .unwrap()
        .values()
        .to_f32_vec()
        .as_chunks::<64>()
        .0
        .iter()
        .map(|row| lance_linalg::distance::norm_l2(row))
        .collect();
    assert_eq!(contended64.norms.get().unwrap(), &expected_f32_norms);
    drop(contended64);
    // A matrix paid strictly by `budget` holds no pool permits and survives reclaim.
    let budget_cached = std::sync::Arc::new(CachedCentroids::default());
    let cache = CentroidCache {
        budget: total_bytes,
        pool: Some(&pool),
        cached: &budget_cached,
    };
    centroid_order(&centers, key.as_ref(), true, Some(cache), 16).unwrap();
    assert!(budget_cached.has_values());
    assert_eq!(pool.permits.available_permits(), extra_pages);
    assert!(!pool.reclaim());
    assert!(budget_cached.has_values());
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
