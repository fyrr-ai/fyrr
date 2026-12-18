//! The partitions of a vector index segment that a query probes.

use arrow_array::{Array, FixedSizeListArray, Float16Array, Float32Array};
use arrow_schema::DataType;
use half::slice::HalfFloatSliceExt;
use lance::deps::datafusion::arrow::compute::cast;
use lance_linalg::distance::{DistanceType, l2_distance_batch_into, norm_l2};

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

/// Widened centroid coordinates and their precomputed Euclidean norms, each
/// cached independently per serving generation within the unused partition-table
/// budget so compact norms still cache when the full widened matrix does not fit.
#[derive(Debug, Default)]
pub(crate) struct CachedCentroids {
    values: std::sync::OnceLock<Vec<f32>>,
    norms: std::sync::OnceLock<Vec<f32>>,
}

pub(crate) struct CentroidCache<'a> {
    pub(crate) budget: u64,
    pub(crate) cached: &'a CachedCentroids,
}

#[inline]
fn pair_cmp(a: &(f32, u32), b: &(f32, u32)) -> std::cmp::Ordering {
    a.0.total_cmp(&b.0).then_with(|| a.1.cmp(&b.1))
}

/// Derive cosine distance `1 - (q · c) / (||q|| ||c||)` from squared L2
/// distance `||q - c||^2` and vector norms without a second pass over the
/// centroid matrix. Returns `NaN` for zero-length vectors so callers fall back
/// to squared L2 order.
#[inline]
#[allow(clippy::cast_possible_truncation)] // Cosine distance narrows to f32 for partition ranking.
fn cosine_from_l2(l2: f32, q_norm: f64, c_norm: f32) -> f32 {
    let c_norm = f64::from(c_norm);
    let denom = 2.0 * q_norm * c_norm;
    if denom == 0.0 {
        f32::NAN
    } else {
        let diff = q_norm - c_norm;
        ((f64::from(l2) - diff * diff) / denom) as f32
    }
}

/// Centroid ranking with lazy sorting beyond an initial probe prefix. Dense
/// walks finish inside `sorted_prefix` without sorting all partitions; sparse
/// walks sort the remaining tail on demand and produce the exact same order.
pub(crate) struct RankedCentroids {
    pairs: Vec<(f32, u32)>,
    distances: Vec<f32>,
    sorted_prefix: usize,
    pub(crate) separated: bool,
}

impl RankedCentroids {
    fn new(
        distances: Vec<f32>,
        angles: Option<Vec<f32>>,
        dim: usize,
        initial_prefix: usize,
    ) -> Self {
        // A zero-length center has no angle. Keep the segment's normal L2
        // order if any center lacks a finite cosine distance.
        let angles = angles.filter(|v| v.iter().all(|d| d.is_finite()));
        let keys = angles.as_deref().unwrap_or(&distances);
        let mut pairs: Vec<(f32, u32)> = (0u32..)
            .zip(keys.iter().copied())
            .map(|(id, score)| (score, id))
            .collect();
        let prefix = initial_prefix.max(128).min(pairs.len());
        if prefix < pairs.len() {
            pairs.select_nth_unstable_by(prefix, pair_cmp);
        }
        pairs[..prefix].sort_unstable_by(pair_cmp);
        // A broad neighborhood needs more probes. Compare the nearest eight
        // centers with rank 128 in units of 1/sqrt(dimensions), the scale of
        // cosine noise for isotropic vectors. This is a recall heuristic.
        let separated = angles.is_some() && pairs.len() > 127 && {
            let nearest = pairs[..8].iter().map(|&(a, _)| a).sum::<f32>() / 8.0;
            (pairs[127].0 - nearest) * (dim as f32).sqrt() >= 4.0
        };
        Self {
            pairs,
            distances,
            sorted_prefix: prefix,
            separated,
        }
    }

    /// Takes `(partition, distance)` pairs in ranked order with the exact
    /// semantics of [`take_probes`], sorting past `sorted_prefix` only if the
    /// walk needs more partitions.
    pub(crate) fn take_probes(
        &mut self,
        admitted: &[u32],
        nprobes: usize,
        target: u64,
        widened: Option<(usize, u64)>,
    ) -> (Vec<u32>, Vec<f32>, bool) {
        let rows_of = |partition: u32| admitted.get(partition as usize).copied().unwrap_or(0);
        let (mut ids, mut distances, mut seen) = (
            Vec::with_capacity(nprobes),
            Vec::with_capacity(nprobes),
            0u64,
        );
        let mut i = 0usize;
        while i < self.pairs.len() {
            if i == self.sorted_prefix {
                self.pairs[self.sorted_prefix..].sort_unstable_by(pair_cmp);
                self.sorted_prefix = self.pairs.len();
            }
            let partition = self.pairs[i].1;
            i += 1;
            if ids.len() >= nprobes {
                if seen >= target {
                    break;
                }
                if widened.is_some_and(|(limit, rows)| ids.len() >= limit && seen >= rows) {
                    let cut = rows_of(partition) > 0
                        || self.pairs[i..].iter().any(|&(_, p)| rows_of(p) > 0);
                    return (ids, distances, cut);
                }
            }
            let rows = rows_of(partition);
            if rows == 0 {
                continue;
            }
            ids.push(partition);
            distances.push(self.distances[partition as usize]);
            seen += u64::from(rows);
        }
        (ids, distances, false)
    }

    #[cfg(test)]
    fn into_sorted(mut self) -> (Vec<u32>, Vec<f32>, bool) {
        if self.sorted_prefix < self.pairs.len() {
            self.pairs[self.sorted_prefix..].sort_unstable_by(pair_cmp);
        }
        let ids: Vec<u32> = self.pairs.iter().map(|&(_, id)| id).collect();
        let distances: Vec<f32> = ids.iter().map(|&id| self.distances[id as usize]).collect();
        (ids, distances, self.separated)
    }
}

/// Rank a cosine index's partitions. The distances passed to Lance for
/// scoring must remain squared L2 even when the probe order changes. The
/// returned [`RankedCentroids`] tracks whether the nearest centers are well
/// separated and lazily sorts beyond `initial_prefix`.
pub(crate) fn centroid_order(
    centers: &FixedSizeListArray,
    key: &dyn Array,
    cosine_routing: bool,
    cache: Option<CentroidCache<'_>>,
    initial_prefix: usize,
) -> Option<RankedCentroids> {
    let (distances, angles) = match key.data_type() {
        DataType::Float16 => {
            widened_distances::<{ cfg!(fyrr_unoptimized) }>(centers, key, cosine_routing, cache)?
        }
        DataType::Float32 if cosine_routing => {
            let query = key.as_any().downcast_ref::<Float32Array>()?;
            let values = centers.values().as_any().downcast_ref::<Float32Array>()?;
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
            let mut distances = vec![0.0; centers.len()];
            l2_distance_batch_into(query.values(), values.values(), dim, &mut distances);
            let q_norm = f64::from(norm_l2(query.values()));
            let norms_bytes = (centers.len() * std::mem::size_of::<f32>()) as u64;
            let cached_norms = cache
                .filter(|cache| norms_bytes <= cache.budget)
                .map(|cache| {
                    cache
                        .cached
                        .norms
                        .get_or_init(|| values.values().chunks_exact(dim).map(norm_l2).collect())
                })
                .filter(|norms| norms.len() == centers.len());
            let angles = if let Some(norms) = cached_norms {
                distances
                    .iter()
                    .zip(norms.iter())
                    .map(|(&l2, &c_norm)| cosine_from_l2(l2, q_norm, c_norm))
                    .collect()
            } else {
                distances
                    .iter()
                    .zip(values.values().chunks_exact(dim))
                    .map(|(&l2, center)| cosine_from_l2(l2, q_norm, norm_l2(center)))
                    .collect()
            };
            (distances, Some(angles))
        }
        _ => return None,
    };
    Some(RankedCentroids::new(
        distances,
        angles,
        key.len(),
        initial_prefix,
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
) -> Option<(Vec<f32>, Option<Vec<f32>>)> {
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
    let q_norm = cosine_routing.then(|| f64::from(norm_l2(&query)));
    let mut distances = vec![0.0; centers.len()];
    let mut angles = cosine_routing.then(|| vec![0.0; centers.len()]);
    let norms_bytes = (centers.len() * std::mem::size_of::<f32>()) as u64;
    let values_bytes = (values.len() * std::mem::size_of::<f32>()) as u64;
    let cached_values = cache
        .as_ref()
        .filter(|cache| values_bytes <= cache.budget.saturating_sub(norms_bytes))
        .map(|cache| {
            cache
                .cached
                .values
                .get_or_init(|| values.values().to_f32_vec())
        })
        .filter(|matrix| matrix.len() == values.len());
    let cached_norms = cosine_routing
        .then_some(cache.as_ref())
        .flatten()
        .filter(|cache| norms_bytes <= cache.budget)
        .map(|cache| {
            cache.cached.norms.get_or_init(|| {
                if let Some(matrix) = cached_values {
                    matrix.chunks_exact(dim).map(norm_l2).collect()
                } else {
                    values.values().chunks_exact(dim).map(norm_l2).collect()
                }
            })
        })
        .filter(|norms| norms.len() == centers.len());
    let mut scratch = Vec::new();
    for (i, output) in distances.chunks_mut(rows).enumerate() {
        let start = i * rows;
        let len = output.len() * dim;
        let block;
        let widened: &[f32] = if let Some(matrix) = cached_values {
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
        if let (Some(angles), Some(q_norm)) = (&mut angles, q_norm) {
            let out_angles = &mut angles[start..start + output.len()];
            if let Some(norms) = cached_norms {
                for ((dst, &l2), &c_norm) in out_angles
                    .iter_mut()
                    .zip(output.iter())
                    .zip(norms[start..start + output.len()].iter())
                {
                    *dst = cosine_from_l2(l2, q_norm, c_norm);
                }
            } else {
                for ((dst, &l2), center) in out_angles
                    .iter_mut()
                    .zip(output.iter())
                    .zip(widened.chunks_exact(dim))
                {
                    *dst = cosine_from_l2(l2, q_norm, norm_l2(center));
                }
            }
        }
    }
    Some((distances, angles))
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
