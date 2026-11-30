//! The partitions of a vector index segment that a query probes.

/// Takes `(partition, distance)` pairs in `ranked` order, skipping partitions
/// without an admitted row, until at least `nprobes` are taken and they hold
/// at least `target` admitted rows, or the ranking ends. An unrestricted
/// subject stops at `nprobes` when its partitions are of average size; a
/// sparse subject probes further, so that it inspects about as many of its
/// own rows as an unrestricted query inspects rows. Returns the taken
/// partitions, their distances and how many entries of `ranked` were consumed.
pub(crate) fn take_probes(
    ranked: impl IntoIterator<Item = (u32, f32)>,
    admitted: &[u32],
    nprobes: usize,
    target: u64,
) -> (Vec<u32>, Vec<f32>, usize) {
    let (mut ids, mut distances, mut seen, mut consumed) = (Vec::new(), Vec::new(), 0u64, 0);
    for (partition, distance) in ranked {
        if ids.len() >= nprobes && seen >= target {
            break;
        }
        consumed += 1;
        let rows = admitted.get(partition as usize).copied().unwrap_or(0);
        if rows == 0 {
            continue;
        }
        ids.push(partition);
        distances.push(distance);
        seen += u64::from(rows);
    }
    (ids, distances, consumed)
}

#[cfg(test)]
#[path = "routing/tests.rs"]
mod tests;
