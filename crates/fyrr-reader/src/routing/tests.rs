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
    let (ids, distances) = centroid_order(&centers, key.as_ref(), false).unwrap();
    // Exercise the slice kernel even when the dev build uses Arrow.
    let (direct, angles) = widened_distances::<false>(&centers, key.as_ref(), true).unwrap();
    let angles = angles.unwrap();
    for (i, &id) in ids.values().iter().enumerate() {
        assert_eq!(direct.value(id as usize), distances.value(i));
        assert_eq!(angles.value(id as usize), if id == 34 { 0.0 } else { 1.0 });
    }
    let order: Vec<_> = ids
        .values()
        .iter()
        .copied()
        .zip(distances.values().iter().copied())
        .collect();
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
    let (ids, distances) = centroid_order(&centers, &key, true).unwrap();
    assert_eq!(ids.values(), &[1, 0]);
    assert_eq!(distances.values(), &[0.5625, 0.125]);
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
    assert_eq!(take_probes(ranked(8), &full, 3, 30).0, vec![0, 1, 2]);
    // Sparse subject: one admitted row per partition, every other partition
    // empty. It keeps probing until it has seen as many rows as the target.
    let sparse: Vec<u32> = (0..40).map(|p| u32::from(p % 2 == 0)).collect();
    let (ids, distances, consumed) = take_probes(ranked(40), &sparse, 3, 5);
    assert_eq!(ids, vec![0, 2, 4, 6, 8]);
    assert_eq!(distances, vec![0.0, 2.0, 4.0, 6.0, 8.0]);
    assert_eq!(consumed, 9);
    // A subject with fewer rows than the target probes all its partitions.
    let (ids, _, consumed) = take_probes(ranked(40), &sparse, 3, 1_000);
    assert_eq!(ids.len(), 20);
    assert_eq!(consumed, 40);
    // Large admitted partitions never cut the probe count below nprobes.
    assert_eq!(take_probes(ranked(8), &[1_000; 8], 3, 30).0, vec![0, 1, 2]);
}
