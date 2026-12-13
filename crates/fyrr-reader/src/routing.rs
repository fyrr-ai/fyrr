//! The partitions of a vector index segment that a query probes.

use arrow_array::{Array, FixedSizeListArray, Float16Array, Float32Array, UInt32Array};
use arrow_schema::DataType;
use half::slice::HalfFloatSliceExt;
use lance::deps::datafusion::arrow::compute::{cast, sort_to_indices, take};
use lance_linalg::distance::{DistanceType, l2_distance_batch_into};

/// Lance ranks IVF partitions by the metric and the ordered centroid array.
/// A maintenance step can leave an older model with the same partition count.
pub(crate) fn same_routing<'a>(
    mut models: impl Iterator<Item = (DistanceType, Option<&'a FixedSizeListArray>)>,
) -> bool {
    let Some((metric, Some(first))) = models.next() else {
        return false;
    };
    let centroids = first.to_data();
    models.all(|(other, array)| other == metric && array.is_some_and(|c| c.to_data() == centroids))
}

/// Lance routes normalized cosine queries by squared L2. Widen the f16
/// operands in blocks for its f32 batch kernel. Neither the stored vectors
/// nor the query passed to partition scoring change. The two kernels can
/// round near-equal distances differently at the edge of the probe window.
pub(crate) fn widened_order(
    centers: &FixedSizeListArray,
    key: &dyn Array,
) -> Option<(UInt32Array, Float32Array)> {
    let query = key.as_any().downcast_ref::<Float16Array>()?;
    let values = centers.values().as_any().downcast_ref::<Float16Array>()?;
    let dim = query.len();
    u32::try_from(centers.len()).ok()?;
    if dim == 0
        || centers.value_length() as usize != dim
        || values.len() != centers.len().checked_mul(dim)?
        || centers.null_count() != 0
        || values.null_count() != 0
        || query.null_count() != 0
    {
        return None;
    }
    // At most 64 KiB of conversion scratch, or one row for wider vectors.
    let rows = (16 * 1024 / dim).max(1);
    let query = query.values().to_f32_vec();
    let mut distances = vec![0.0; centers.len()];
    if cfg!(fyrr_unoptimized) {
        // The workspace dev profile optimizes Arrow but not the reader.
        for (i, output) in distances.chunks_mut(rows).enumerate() {
            let input = values.slice(i * rows * dim, output.len() * dim);
            let block = cast(&input, &DataType::Float32).ok()?;
            let scratch = block.as_any().downcast_ref::<Float32Array>()?;
            l2_distance_batch_into(&query, scratch.values(), dim, output);
        }
    } else {
        score_blocks(values.values(), &query, rows, &mut distances);
    }
    // Use the same full sort as Lance's kmeans_find_partitions.
    let distances = Float32Array::from(distances);
    let ids = sort_to_indices(&distances, None, Some(centers.len())).ok()?;
    let sorted = take(&distances, &ids, None).ok()?;
    Some((ids, sorted.as_any().downcast_ref::<Float32Array>()?.clone()))
}

fn score_blocks(values: &[half::f16], query: &[f32], rows: usize, distances: &mut [f32]) {
    let block = rows * query.len();
    let mut scratch = vec![0.0; block.min(values.len())];
    for (input, output) in values.chunks(block).zip(distances.chunks_mut(rows)) {
        let widened = &mut scratch[..input.len()];
        input.convert_to_f32_slice(widened);
        l2_distance_batch_into(query, widened, query.len(), output);
    }
}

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
