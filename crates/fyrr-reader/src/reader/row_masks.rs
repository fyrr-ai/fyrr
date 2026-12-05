//! The steps that turn one batch of row IDs of a scan into rows of a mask or a
//! partition count. Every authorization path that reads row IDs goes through
//! one of them: the admission scan ([`admit`]), the filter and `contains`
//! scans ([`admit_checked`]), the fetch locator ([`admit_selected`]) and the
//! walk for the partition maps ([`count_partition`]). A faster way to build a
//! mask changes these alone, and `row_masks_tests` compares them with the
//! row-by-row steps they replaced.
use super::*;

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
