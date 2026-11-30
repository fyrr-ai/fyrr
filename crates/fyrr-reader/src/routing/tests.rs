use super::*;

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
