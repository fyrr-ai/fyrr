//! The steps that turn one batch of row IDs of a scan into rows of a mask or a
//! partition count. Every authorization path that reads row IDs goes through
//! one of them: the admission scan ([`admit`]), the filter and `contains`
//! scans ([`admit_checked`]), the fetch locator ([`admit_selected`]) and the
//! walk for the partition maps ([`count_partition`]). A faster way to build a
//! mask changes these alone, and `row_masks_tests` compares them with the
//! row-by-row steps they replaced.
use super::*;

/// Apply compressed withdrawals without expanding them to individual IDs.
pub(crate) fn withdrawn(ranges: &[[u64; 2]]) -> RowAddrTreeMap {
    let mut rows = RowAddrTreeMap::new();
    for &[start, end] in ranges {
        rows.insert_range(start..end);
    }
    rows
}

pub(super) fn containers(rows: &RowAddrTreeMap) -> usize {
    rows.iter()
        .map(|(fragment, _)| {
            rows.get_fragment_bitmap(*fragment)
                .map_or(1, |bitmap| bitmap.statistics().n_containers as usize)
        })
        .sum::<usize>()
}

/// The subject cache's allowance for one retained selection bitmap.
pub(crate) fn memory_bound(rows: &RowAddrMask) -> usize {
    use lance::cache::DeepSizeOf;
    1024 + 2 * rows.deep_size_of()
        + rows.allow_list().map_or(0, containers)
            * super::authorization::Admission::CONTAINER_OVERHEAD_BYTES
}

/// Adds the rows of one batch of the admission scan to `eligible`, less those
/// of a retired source. `sources` is the batch's `source_id` column, read only
/// when a source is retired. Returns the rows added.
pub(crate) fn admit<V>(
    eligible: &mut RowAddrTreeMap,
    ids: &[u64],
    sources: Option<&StringArray>,
    retired: &BTreeMap<String, V>,
) -> u64 {
    let mut admitted = 0u64;
    let Some(sources) = sources else {
        for id in ids {
            admitted += u64::from(eligible.insert(*id));
        }
        return admitted;
    };
    for (row, id) in ids.iter().enumerate() {
        let source = sources.value(row);
        // A retired source is denied for good.
        if !retired.contains_key(source) {
            admitted += u64::from(eligible.insert(*id));
        }
    }
    admitted
}

/// Adds the rows of one batch of a scan under the admission predicate to
/// `allowed`. A row outside `admitted` fails closed.
pub(crate) fn admit_checked(
    allowed: &mut RowAddrTreeMap,
    ids: &[u64],
    admitted: &RowAddrMask,
) -> Result<()> {
    for id in ids {
        if !admitted.selected(*id) {
            return Err(AuthorizationUnavailable);
        }
        allowed.insert(*id);
    }
    Ok(())
}

/// Adds the rows of one batch of a locator that `selected` selects to
/// `allowed`; the others are dropped. A match is never a permission to read.
/// Returns the rows of the batch that `selected` selects.
pub(crate) fn admit_selected(
    allowed: &mut RowAddrTreeMap,
    ids: &[u64],
    selected: &RowAddrMask,
) -> u64 {
    let mut admitted = 0u64;
    for id in ids {
        if selected.selected(*id) {
            allowed.insert(*id);
            admitted += 1;
        }
    }
    admitted
}

/// What a partition file of a vector segment holds for one grant.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct PartitionCount {
    /// Eligible rows of fragments the segment answers for.
    pub(crate) admitted: u32,
    /// Rows of fragments the segment answers for, eligible or not.
    pub(crate) indexed: u64,
    /// Whether it holds an eligible row of a fragment it no longer answers for.
    pub(crate) foreign: bool,
}

/// Counts one batch of a partition file of a segment that answers for the
/// fragments `covered` holds. Index membership is only a routing hint: row
/// admission remains native.
pub(crate) fn count_partition(
    count: &mut PartitionCount,
    ids: &[u64],
    covered: impl Fn(u32) -> bool,
    eligible: &RowAddrMask,
) {
    for id in ids {
        if covered((id >> 32) as u32) {
            count.indexed += 1;
            count.admitted += u32::from(eligible.selected(*id));
        } else {
            count.foreign |= eligible.selected(*id);
        }
    }
}

/// A slot of [`SegmentTable`] that no partition file names.
const NO_PARTITION: u32 = u32::MAX;

/// The partition of every row of one vector segment's files, read once per
/// generation, so that a grant's partition counts are one pass over its own
/// rows instead of a read of every partition file ([`count_partition`]).
#[derive(Debug, Default)]
pub(crate) struct SegmentTable {
    /// By fragment the segment answers for: the partition of each physical
    /// offset (`NO_PARTITION` for none).
    fragments: BTreeMap<u32, Vec<u32>>,
    /// The rows of its files in fragments of the dataset it no longer answers
    /// for (a step that encoded part of it again left them): only whether a
    /// grant selects one of them counts.
    foreign: RowAddrTreeMap,
    partitions: usize,
    /// Rows of the partition files of fragments the segment answers for.
    indexed_rows: u64,
}

impl SegmentTable {
    pub(crate) fn new(partitions: usize) -> Self {
        Self {
            partitions,
            ..Self::default()
        }
    }

    /// Adds one batch of partition `partition`. `physical` gives the physical
    /// rows of a fragment of the dataset (`None` for one it no longer has);
    /// `budget` is what the table may still take, in bytes. `false` when the
    /// table cannot give the counts of [`count_partition`]: a row listed twice,
    /// a row past its fragment's physical rows, or a table past its budget.
    pub(crate) fn add(
        &mut self,
        partition: usize,
        ids: &[u64],
        covered: impl Fn(u32) -> bool,
        physical: impl Fn(u32) -> Option<u64>,
        budget: &mut u64,
    ) -> bool {
        let Ok(partition) = u32::try_from(partition) else {
            return false;
        };
        if partition == NO_PARTITION {
            return false;
        }
        for id in ids {
            let fragment = (id >> 32) as u32;
            let Ok(offset) = usize::try_from(id & u64::from(u32::MAX)) else {
                return false;
            };
            // No grant selects a row of a fragment the dataset no longer has.
            if !covered(fragment) {
                if physical(fragment).is_some() {
                    self.foreign.insert(*id);
                }
                continue;
            }
            self.indexed_rows += 1;
            let Some(rows) = physical(fragment) else {
                continue;
            };
            let slots = match self.fragments.entry(fragment) {
                std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
                std::collections::btree_map::Entry::Vacant(entry) => {
                    let Some(len) = usize::try_from(rows).ok() else {
                        return false;
                    };
                    // The slots and the map entry (`partition_table_bytes`).
                    let bytes = rows.saturating_mul(4).saturating_add(128);
                    if bytes > *budget {
                        return false;
                    }
                    *budget -= bytes;
                    entry.insert(vec![NO_PARTITION; len])
                }
            };
            match slots.get_mut(offset) {
                Some(slot) if *slot == NO_PARTITION => *slot = partition,
                _ => return false,
            }
        }
        true
    }

    /// Ends the segment: its foreign rows are stored compact (a fragment's
    /// rows are one run) and taken from `budget`. `false` past it.
    pub(crate) fn finish(&mut self, budget: &mut u64) -> bool {
        self.foreign.optimize();
        let bytes = self.foreign.serialized_size() as u64 + 128;
        if bytes > *budget {
            return false;
        }
        *budget -= bytes;
        true
    }

    /// The counts of [`count_partition`] over every partition for the grant
    /// `eligible`: the eligible rows of each partition in fragments the
    /// segment answers for, and whether its files hold an eligible row of
    /// another fragment. `None` for a mask that is not a list of rows.
    pub(crate) fn count(&self, eligible: &RowAddrMask) -> Option<(Vec<u32>, bool)> {
        let allowed = eligible.allow_list()?;
        let mut admitted = vec![0u32; self.partitions];
        for (fragment, _) in allowed.iter() {
            let Some(slots) = self.fragments.get(fragment) else {
                continue;
            };
            // The admission scan inserts rows, never a whole fragment.
            let rows = allowed.get_fragment_bitmap(*fragment)?;
            for offset in rows {
                match slots.get(offset as usize) {
                    Some(&partition) if partition != NO_PARTITION => {
                        admitted[partition as usize] += 1;
                    }
                    _ => {}
                }
            }
        }
        // Exact for a list of rows: whether the two share a row.
        Some((admitted, eligible.may_select_any(&self.foreign)))
    }

    pub(crate) fn indexed_rows(&self) -> u64 {
        self.indexed_rows
    }
}
