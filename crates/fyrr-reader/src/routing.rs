//! The partitions of a vector index segment that a query probes.

use arrow_array::{Array, FixedSizeListArray, Float16Array, Float32Array, UInt32Array};
use arrow_schema::DataType;
use half::slice::HalfFloatSliceExt;
use lance::deps::datafusion::arrow::compute::{cast, sort_to_indices, take};
use lance_linalg::distance::{DistanceType, cosine_distance_batch_into, l2_distance_batch_into};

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

pub(crate) struct CentroidCache<'a> {
    pub(crate) budget: u64,
    pub(crate) values: &'a std::sync::OnceLock<Vec<f32>>,
}

/// Rank a cosine index's partitions. The distances passed to Lance for
/// scoring must remain squared L2 even when the probe order changes. The
/// last value says whether the nearest centers are well separated.
pub(crate) fn centroid_order(
    centers: &FixedSizeListArray,
    key: &dyn Array,
    cosine_routing: bool,
    cache: Option<CentroidCache<'_>>,
) -> Option<(UInt32Array, Float32Array, bool)> {
    let (distances, angles) = match key.data_type() {
        DataType::Float16 => {
            widened_distances::<{ cfg!(fyrr_unoptimized) }>(centers, key, cosine_routing, cache)?
        }
        DataType::Float32 if cosine_routing => (
            DistanceType::L2.batch(key, centers).ok()?,
            DistanceType::Cosine.batch(key, centers).ok(),
        ),
        _ => return None,
    };
    // A zero-length center has no angle. Keep the segment's normal L2
    // order if Lance cannot rank every center by cosine.
    let angles = angles.filter(|v| v.null_count() == 0 && v.values().iter().all(|d| d.is_finite()));
    let ids = sort_to_indices(
        angles.as_ref().unwrap_or(&distances),
        None,
        Some(centers.len()),
    )
    .ok()?;
    let sorted = take(&distances, &ids, None).ok()?;
    // A broad neighborhood needs more probes. Compare the nearest eight
    // centers with rank 128 in units of 1/sqrt(dimensions), the scale of
    // cosine noise for isotropic vectors. This is a recall heuristic.
    let separated = angles.is_some_and(|angles| {
        let Some(&boundary) = ids.values().get(127) else {
            return false;
        };
        let nearest = ids.values()[..8]
            .iter()
            .map(|&i| angles.value(i as usize))
            .sum::<f32>()
            / 8.0;
        (angles.value(boundary as usize) - nearest) * (key.len() as f32).sqrt() >= 4.0
    });
    Some((
        ids,
        sorted.as_any().downcast_ref::<Float32Array>()?.clone(),
        separated,
    ))
}

/// Lance routes normalized cosine queries by squared L2. Widen the f16
/// operands in blocks for its f32 batch kernel. Neither the stored vectors
/// nor the query passed to partition scoring change. The two kernels can
/// round near-equal distances differently at the edge of the probe window.
fn widened_distances<const USE_ARROW: bool>(
    centers: &FixedSizeListArray,
    key: &dyn Array,
    cosine_routing: bool,
    cache: Option<CentroidCache<'_>>,
) -> Option<(Float32Array, Option<Float32Array>)> {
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
    let mut angles = cosine_routing.then(|| vec![0.0; centers.len()]);
    let cached = cache
        .filter(|cache| values.len() as u64 <= cache.budget / 4)
        .map(|cache| cache.values.get_or_init(|| values.values().to_f32_vec()))
        .filter(|matrix| matrix.len() == values.len());
    let mut scratch = Vec::new();
    for (i, output) in distances.chunks_mut(rows).enumerate() {
        let start = i * rows;
        let len = output.len() * dim;
        let block;
        let widened: &[f32] = if let Some(matrix) = cached {
            &matrix[start * dim..][..len]
        } else if USE_ARROW {
            // The workspace dev profile optimizes Arrow but not the reader.
            block = cast(&values.slice(start * dim, len), &DataType::Float32).ok()?;
            block.as_any().downcast_ref::<Float32Array>()?.values()
        } else {
            scratch.resize(len, 0.0);
            values.values()[start * dim..][..len].convert_to_f32_slice(&mut scratch);
            &scratch
        };
        l2_distance_batch_into(&query, widened, dim, output);
        if let Some(angles) = &mut angles {
            cosine_distance_batch_into(
                &query,
                widened,
                dim,
                &mut angles[start..start + output.len()],
            );
        }
    }
    Some((
        Float32Array::from(distances),
        angles.map(Float32Array::from),
    ))
}

/// Takes `(partition, distance)` pairs in `ranked` order, skipping partitions
/// without an admitted row, until at least `nprobes` are taken and they hold
/// at least `target` admitted rows, or the ranking ends. An unrestricted
/// subject stops at `nprobes` when its partitions are of average size; a
/// sparse subject probes further, so that it inspects about as many of its
/// own rows as an unrestricted query inspects rows. `widened`, a partition
/// count and a row count, stops the walk earlier: once that many partitions
/// are taken and they hold that many admitted rows. Returns the taken
/// partitions, their distances and whether that stop cut the walk short: the
/// walk without it would have taken another partition.
pub(crate) fn take_probes(
    ranked: impl IntoIterator<Item = (u32, f32)>,
    admitted: &[u32],
    nprobes: usize,
    target: u64,
    widened: Option<(usize, u64)>,
) -> (Vec<u32>, Vec<f32>, bool) {
    let rows_of = |partition: u32| admitted.get(partition as usize).copied().unwrap_or(0);
    let (mut ids, mut distances, mut seen) = (Vec::new(), Vec::new(), 0u64);
    let mut ranked = ranked.into_iter();
    while let Some((partition, distance)) = ranked.next() {
        if ids.len() >= nprobes {
            if seen >= target {
                break;
            }
            if widened.is_some_and(|(limit, rows)| ids.len() >= limit && seen >= rows) {
                let cut = rows_of(partition) > 0 || ranked.any(|(p, _)| rows_of(p) > 0);
                return (ids, distances, cut);
            }
        }
        let rows = rows_of(partition);
        if rows == 0 {
            continue;
        }
        ids.push(partition);
        distances.push(distance);
        seen += u64::from(rows);
    }
    (ids, distances, false)
}

#[cfg(test)]
mod tests;
