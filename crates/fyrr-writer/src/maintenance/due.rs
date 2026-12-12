//! What maintenance is due, judged from the served manifest, and the merges a turn skips.
use super::{INDEX_SEGMENT_LIMIT, Run, age, copy_rows, max_dimensions};
use chrono::Utc;
use fyrr_core::attributes::stale_analyzers;
use fyrr_core::config::Config;
use fyrr_core::limits::{MAX_ENVELOPE_AGE, VERSION_GRACE};
use fyrr_core::publication::ContentManifest;
use std::collections::BTreeMap;

/// Maximum `(namespace, index)` skip entries retained in [`MERGE_SKIPPED`].
/// Bounds process memory under dynamic namespace churn while keeping active
/// skipped namespaces resident via LRU eviction.
pub(super) const MAX_MERGE_SKIPPED: usize = 4_096;

/// Bounded LRU registry of skipped index merges keyed by `(namespace, index)`.
pub(super) struct SkipCache {
    cap: usize,
    tick: u64,
    entries: BTreeMap<(String, String), (String, u64, u64)>,
    order: BTreeMap<u64, (String, String)>,
}

impl SkipCache {
    pub(super) const fn new(cap: usize) -> Self {
        Self {
            cap,
            tick: 0,
            entries: BTreeMap::new(),
            order: BTreeMap::new(),
        }
    }

    pub(super) fn is_skipped(
        &mut self,
        namespace: &str,
        incarnation: &str,
        index: &str,
        version: u64,
    ) -> bool {
        let key = (namespace.to_owned(), index.to_owned());
        match self.entries.get(&key) {
            Some((at, skip, old_tick)) if at == incarnation => match (*skip).cmp(&version) {
                std::cmp::Ordering::Equal => {
                    let old_tick = *old_tick;
                    self.order.remove(&old_tick);
                    self.tick = self.tick.wrapping_add(1);
                    let now = self.tick;
                    if let Some((_, _, tick)) = self.entries.get_mut(&key) {
                        *tick = now;
                    }
                    self.order.insert(now, key);
                    true
                }
                // A lookup at an earlier version, from a head read before the skip, leaves it be.
                std::cmp::Ordering::Greater => false,
                std::cmp::Ordering::Less => {
                    if let Some((_, _, old_tick)) = self.entries.remove(&key) {
                        self.order.remove(&old_tick);
                    }
                    false
                }
            },
            // Another incarnation's skip says nothing of this one, and this one's lookup
            // nothing of it.
            Some(_) | None => false,
        }
    }

    pub(super) fn record(&mut self, namespace: &str, incarnation: &str, index: &str, version: u64) {
        if self.cap == 0 {
            return;
        }
        let key = (namespace.to_owned(), index.to_owned());
        self.tick = self.tick.wrapping_add(1);
        let now = self.tick;
        if let Some((_, _, old_tick)) = self
            .entries
            .insert(key.clone(), (incarnation.to_owned(), version, now))
        {
            self.order.remove(&old_tick);
        }
        self.order.insert(now, key);
        while self.entries.len() > self.cap {
            let Some((_, oldest)) = self.order.pop_first() else {
                break;
            };
            self.entries.remove(&oldest);
        }
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.entries.len()
    }
}

/// The indexes whose merge step ran out of time, by namespace and name, with the incarnation and
/// head version the turn that skipped them ended at. In memory: a `writer serve` keeps it between
/// runs. Until the head is another version (a new publication) neither `maintain` nor `due` tries
/// them again, so a step that does not fit its deadline is wasted once per publication, never on
/// every tick. A skip ends only with a new content version: an identity-only publication keeps
/// `lance_version`, and the data it would merge is the same. A namespace deleted and created again
/// under its name is another incarnation, whose dataset counts its versions from the start: a skip
/// of the old one never holds for it.
///
/// An entry lives until a lookup finds its incarnation at a later version, where it can never hold
/// again, until a later skip of the same index replaces it, or until LRU eviction reclaims the
/// least-recently-used entry once [`MAX_MERGE_SKIPPED`] entries are held. A lookup of another
/// incarnation neither uses nor ends it: a manifest of a deleted incarnation read late by a
/// concurrent pass must not end the new one's skip.
pub(super) static MERGE_SKIPPED: std::sync::Mutex<SkipCache> =
    std::sync::Mutex::new(SkipCache::new(MAX_MERGE_SKIPPED));

pub(super) fn merge_skipped(namespace: &str, incarnation: &str, index: &str, version: u64) -> bool {
    MERGE_SKIPPED
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .is_skipped(namespace, incarnation, index, version)
}

pub(super) fn skip_merge(namespace: &str, incarnation: &str, index: &str, version: u64) {
    MERGE_SKIPPED
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .record(namespace, incarnation, index, version);
}

/// The dimensions of the vector index `name`, those `merge_tier` copies it at; the widest
/// vector column's for a name that is not a vector index.
fn vector_dimensions(config: &Config, name: &str) -> usize {
    match vector_column(config, name) {
        Some("vector") => config.embedding.dimensions as usize,
        Some(column) => config.namespace.settings.vectors[column].dimensions as usize,
        None => max_dimensions(config),
    }
}

/// The column of the vector index `name`: the one that `merge_tier` packs, as against the scalar
/// ones, which Lance merges in one step.
pub(crate) fn vector_column<'a>(config: &'a Config, name: &str) -> Option<&'a str> {
    if name == "vector_idx" {
        return Some("vector");
    }
    let mut vectors = config.namespace.settings.vectors.keys();
    vectors
        .find(|vector| fyrr_core::attributes::vector_index_name(vector) == name)
        .map(String::as_str)
}

/// For a vector index of more segments than `INDEX_SEGMENT_LIMIT`, from each live segment's first
/// fragment and rows: the smallest sum of the rows of two neighbors in fragment order. `merge_tier`
/// has a run to execute exactly when this is at most the rows one step may rewrite: next-fit
/// packing makes a run of two or more segments iff some neighbors fit together.
pub(crate) fn crowded_pair_rows(mut segments: Vec<(u32, u64)>) -> Option<u64> {
    if segments.len() <= INDEX_SEGMENT_LIMIT {
        return None;
    }
    segments.sort_unstable();
    segments
        .windows(2)
        .map(|pair| pair[0].1.saturating_add(pair[1].1))
        .min()
}

/// Why maintenance is due.
#[derive(Debug, Default)]
pub(crate) struct Due {
    /// A step is due at once: a crowded index, or an attribute index to build.
    pub(crate) step: bool,
    /// A run is due since then, once no write waits.
    pub(crate) run: Option<chrono::DateTime<Utc>>,
    /// Of the namespace that this is judged of.
    pub(crate) incarnation: String,
}
impl Due {
    pub(crate) fn any(&self) -> bool {
        self.step || self.run.is_some()
    }
}

/// What maintenance is due, judged from the served manifest alone, so that
/// an idle `writer serve` tick asks storage for nothing more. An index with
/// more live vector segments than the limit is due at once if two neighbors fit one merge step,
/// so that an index of full segments never makes every tick run maintenance. Everything else waits for
/// `VERSION_GRACE` since the last maintenance, so that steady upserts,
/// which leave a deletion in a fragment each, or a short purge window do
/// not run it on every publication: then a fragment with deletions is due, and
/// so is the span reaching the window after which a version is purgeable or an
/// applied envelope is old. A namespace never maintained is due. A run
/// ends by recording its completion, which restarts both spans. An attribute
/// index that the settings ask for and the manifest does not hold is due at once,
/// and so is a full-text index the manifest records with another analyzer.
pub(crate) fn due(config: &Config, manifest: &ContentManifest) -> Due {
    let window = config
        .writer
        .purge_window
        .as_duration()
        .saturating_sub(VERSION_GRACE)
        .min(MAX_ENVELOPE_AGE)
        .max(VERSION_GRACE);
    // Two neighbors of a crowded index are copied into one segment, priced by that
    // index's own vector dimensions.
    let crowded = manifest.merge_pair_rows.iter().any(|(index, &pair)| {
        pair <= copy_rows(config, vector_dimensions(config, index))
            && !merge_skipped(
                &config.namespace.name,
                &manifest.incarnation,
                index,
                manifest.lance_version,
            )
    });
    let deletions = manifest
        .files
        .iter()
        .any(|file| file.path.starts_with("_deletions/"));
    let now = fyrr_core::clock::now();
    let run = match manifest.maintenance_completed_at {
        Some(at) => match age(at) {
            Some(age) if age >= window => Some(at + window),
            Some(age) if age >= VERSION_GRACE && deletions => Some(now),
            _ => None,
        },
        None => Some(manifest.stats.first_published_at),
    };
    Due {
        step: crowded || lacks_index(config, manifest),
        run,
        incarnation: manifest.incarnation.clone(),
    }
}

/// Whether an attribute index is to be built, for the first time or for another analyzer.
pub(super) fn lacks_index(config: &Config, manifest: &ContentManifest) -> bool {
    let settings = &config.namespace.settings;
    fyrr_reader::search::attribute_indexes(&settings.attributes, &settings.attribute_indexes)
        .any(|(_, name, _)| !manifest.indexes.iter().any(|index| index.name == name))
        || stale_analyzers(
            &settings.attribute_indexes,
            &manifest.settings.namespace.attribute_indexes,
        )
        .next()
        .is_some()
}

/// The indexes above the limit, the one to merge before anything else first: the one with the
/// most segments. A vector index, which alone makes maintenance due, comes last among equals.
pub(super) fn crowded(config: &Config, run: &Run, manifest: &ContentManifest) -> Vec<String> {
    let mut segments = BTreeMap::<&String, usize>::new();
    for index in &manifest.indexes {
        *segments.entry(&index.name).or_default() += 1;
    }
    let mut crowded: Vec<_> = segments
        .into_iter()
        .filter(|&(name, segments)| {
            segments > INDEX_SEGMENT_LIMIT
                && !run.skipped.contains(name)
                && !merge_skipped(
                    &config.namespace.name,
                    &manifest.incarnation,
                    name,
                    manifest.lance_version,
                )
        })
        .map(|(name, segments)| ((segments, vector_column(config, name).is_none()), name))
        .collect();
    // The last of equals first, as `max_by_key` picked it.
    crowded.sort_by(|a, b| b.cmp(a));
    crowded.into_iter().map(|(_, name)| name.clone()).collect()
}
