//! Bounded native work under the namespace lease; manifests remain the only visibility point.
use crate::{Result, WriterError};
pub(crate) mod local_staging;

use crate::{apply, commit, lease::LeaseGuard, prepare};
use arrow_array::Array;
use chrono::Utc;
use futures::{FutureExt, Stream, StreamExt, TryStreamExt};
use fyrr_core::Contract;
use fyrr_core::attributes::stale_analyzers;
use fyrr_core::config::Config;
use fyrr_core::connector::SyncKind;
use fyrr_core::directory::DirectorySnapshot;
use fyrr_core::envelope::EnvelopePayload;
use fyrr_core::identity::{IdentityArtifact, IdentityInputKind};
use fyrr_core::limits::{MAX_ENVELOPE_AGE, VERSION_GRACE};
use fyrr_core::publication::{
    CommitLineage, ContentManifest, ContentPointer, GenerationPointer, HISTORY_CUT_OBJECT,
    HistoryCut, PolicyArtifact, ServingHead,
};
use fyrr_reader::storage::{dataset_uri, namespace_store, pinned, read_contract};
use lance::Dataset;
use lance::dataset::cleanup::CleanupPolicy;
use lance::dataset::optimize::{CompactionOptions, CompactionTask, plan_compaction};
use lance::dataset::transaction::{Operation, RewriteGroup};
use lance::index::DatasetIndexExt;
use lance::index::DatasetIndexInternalExt;
use lance::index::optimize::{
    IndexSegmentResult, OptimizeIndexMerge, OptimizeIndexTask, OptimizeIndicesPlan,
    commit_optimize_indices, plan_optimize_indices,
};
use lance::index::vector::{StageParams, ivf::build_ivf_model};
use lance_index::IndexType;
use lance_index::metrics::NoOpMetricsCollector;
use lance_index::optimize::OptimizeOptions;
use lance_index::progress::NoopIndexBuildProgress;
use lance_index::vector::ivf::builder::recommended_num_partitions;
use object_store::{ObjectStore, ObjectStoreExt, PutMode, path::Path};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

// Bound catalog-wide index opens.
pub(crate) const INDEX_SEGMENT_LIMIT: usize = 64;
/// At most the keys of one page of an S3 listing: the history cleanup takes what a listing
/// has answered, up to this many, and reads the head in storage once before it deletes from
/// them.
const LISTING_PAGE: usize = 1000;
// Rows × partitions × dimensions that a step encodes per second: a row is compared with every
// centroid of the model. The slowest step measured on #319, its own work included: 150,000 rows
// of 128 dimensions against 4,096 partitions in 104.0 s (350,000 rows took 80-108 s), on `writer
// maintain`, cores 0-3, `writer.threads = 2`, a host at load 10 to 20. Re-measure with
// `scripts/bench-scale` when the step changes.
const ENCODE_DISTANCES_PER_SECOND: f64 = 750e6;
// Partitions² × `VECTOR_SAMPLE_RATE` × dimensions that training computes per second: k-means over
// the sample and its loss against every centroid. Measured on #319: 4,096 partitions × 64 × 128
// dimensions in 66-101 s, and 1,090 × 128 × 128 in 14.2 s.
const TRAIN_DISTANCES_PER_SECOND: f64 = 1.3e9;
// Rows × dimensions that a step copies per second into one segment. The slowest measured on #319:
// 3,000,000 rows of 128 dimensions in 37.7 s on a host at load 20.
const COPY_DIMENSIONS_PER_SECOND: f64 = 9.6e6;
// Bytes of data files that a compaction reads, writes again and adds to every index per second,
// against small models. The slowest step measured on #332: 80,000 rows of 500 words, 293 MB, in
// 19.1 s, a debug build on tmpfs, a host at load 20; a third less for slower storage.
const REWRITE_BYTES_PER_SECOND: f64 = 10e6;
// Bytes of full-text index files that a step merges into one segment per second: it decodes the
// postings of every partition it merges and writes them again, so its time follows the bytes and
// not the rows (a row of 240 words costs ten of 24). The slowest step measured on #319: 3,000,000
// rows of 24 words, about 231 MB once merged, in 110.8 s, Lance 14, a host at load 10 to 20. On
// Lance 15 a debug build merged 13 to 38 MB a second (#381). Re-measure with `scripts/bench-scale`:
// a higher rate only makes the next run merge what there is into larger segments.
const TEXT_BYTES_PER_SECOND: f64 = 2e6;
// A vector index gets a new model when its rows ask for this many times the partitions of the
// model it has, or for Lance's ceiling: each model serves until the rows about double.
const MODEL_GROWTH: usize = 2;

/// The work of one maintenance step, priced by `step_cost`.
#[derive(Clone, Copy)]
enum Work<'a> {
    /// Rows encoded into every vector index of `models`, each `(partitions, dimensions)`: an
    /// encode step, the encoding of a step that trains, or a compaction.
    Encode {
        rows: u64,
        models: &'a [(usize, usize)],
    },
    /// Data files read, written as new ones and added to the indexes that are no vector index.
    Rewrite { bytes: u64 },
    /// Rows of `dimensions` copied into one segment.
    Copy { rows: u64, dimensions: usize },
    /// Full-text segments of `rows`, whose files hold `bytes`, merged into one.
    Text { rows: u64, bytes: u64 },
    /// Training a model of `partitions` of `dimensions` on `VECTOR_SAMPLE_RATE` vectors each.
    Train {
        partitions: usize,
        dimensions: usize,
    },
}

/// The seconds `work` takes at the slowest rates measured, the one estimate every step, the
/// compaction and `due` decide by. With `FYRR_TEST_STEP_ROWS` (debug builds) an encoded, copied or
/// merged row costs one and the rest nothing, so that a test does not depend on how fast its host
/// is.
fn step_cost(work: Work) -> f64 {
    let test = test_env::<u64>("FYRR_TEST_STEP_ROWS").is_some();
    match work {
        Work::Encode { rows, models } if test => (rows * models.len().max(1) as u64) as f64,
        Work::Encode { rows, models } => {
            models
                .iter()
                .map(|&(partitions, dimensions)| rows as f64 * (partitions * dimensions) as f64)
                .sum::<f64>()
                / ENCODE_DISTANCES_PER_SECOND
        }
        Work::Copy { rows, .. } if test => rows as f64,
        Work::Text { rows, bytes } if test => test_env::<f64>("FYRR_TEST_TEXT_ROW_BYTES")
            .map_or(rows as f64, |row| bytes as f64 / row),
        Work::Train { .. } | Work::Rewrite { .. } if test => 0.0,
        Work::Rewrite { bytes } => bytes as f64 / REWRITE_BYTES_PER_SECOND,
        Work::Copy { rows, dimensions } => {
            rows as f64 * dimensions as f64 / COPY_DIMENSIONS_PER_SECOND
        }
        Work::Text { bytes, .. } => bytes as f64 / TEXT_BYTES_PER_SECOND,
        Work::Train {
            partitions,
            dimensions,
        } => {
            (partitions * partitions * crate::commit::VECTOR_SAMPLE_RATE * dimensions) as f64
                / TRAIN_DISTANCES_PER_SECOND
        }
    }
}

/// What a step's main work may cost: half of `step_max_duration`, in the units of `step_cost`.
/// The other half covers opening the segments, writing the version and publishing it.
fn step_budget(config: &Config) -> f64 {
    test_env::<u64>("FYRR_TEST_STEP_ROWS").map_or_else(
        || {
            config
                .writer
                .maintenance
                .step_max_duration
                .as_duration()
                .as_secs_f64()
                / 2.0
        },
        |rows| rows as f64,
    )
}

/// `work` as one step: it ends after `step_max_duration`.
fn within_step<T>(
    config: &Config,
    work: impl Future<Output = Result<T>>,
) -> impl Future<Output = Result<T>> {
    tokio::time::timeout(
        config.writer.maintenance.step_max_duration.as_duration(),
        work,
    )
    .map(|result| result.unwrap_or(Err(WriterError::MaintenanceStepDeadline)))
}

/// The time since `at`; none if `at` is in the future.
pub(crate) fn age(at: chrono::DateTime<Utc>) -> Option<std::time::Duration> {
    (fyrr_core::clock::now() - at).to_std().ok()
}

/// Debug builds only: the test variable `name`, so that a test of small namespaces does not
/// depend on how fast its host is. `FYRR_TEST_STEP_ROWS` fixes the rows a step encodes; with it,
/// `FYRR_TEST_TEXT_ROW_BYTES` bytes of full-text files cost as much as a row.
/// `FYRR_TEST_VECTOR_STEPS` ends a run's vector index steps after that many, so that a test can
/// leave an index between two models. `FYRR_TEST_MODEL_PARTITIONS` is the most partitions a model
/// grows to, as if training more did not fit a step.
fn test_env<T: std::str::FromStr>(name: &str) -> Option<T> {
    if cfg!(debug_assertions) {
        std::env::var(name)
            .ok()
            .and_then(|value| value.parse().ok())
    } else {
        None
    }
}

/// The most rows of which `work` (given for one row) fits `budget`, at least 1.
#[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
fn rows_within(budget: f64, one_row: f64) -> u64 {
    if one_row <= 0.0 {
        return u64::MAX;
    }
    (budget / one_row).clamp(1.0, u64::MAX as f64) as u64
}

/// The rows a step copies into one segment of `dimensions`: 11,250,000 of 128 dimensions by
/// default.
fn copy_rows(config: &Config, dimensions: usize) -> u64 {
    rows_within(
        step_budget(config),
        step_cost(Work::Copy {
            rows: 1,
            dimensions,
        }),
    )
}

/// The partitions a model of `dimensions` grows to: Lance's ceiling of 4,096, or fewer where its
/// training must fit a step's main work (about 1,720 of 1,024 dimensions by default).
fn largest_model(config: &Config, dimensions: usize) -> usize {
    let ceiling = recommended_num_partitions(usize::MAX, 1);
    let one = step_cost(Work::Train {
        partitions: 1,
        dimensions,
    });
    let fits = rows_within(step_budget(config), one) as f64;
    usize::try_from(rows_within(fits.sqrt(), 1.0))
        .unwrap_or(ceiling)
        .min(test_env("FYRR_TEST_MODEL_PARTITIONS").unwrap_or(ceiling))
        .min(ceiling)
}

/// What a compaction step rewrites: fragments, their rows and the bytes of their data files.
#[derive(Clone, Copy, Default)]
struct Extent {
    fragments: usize,
    rows: u64,
    bytes: u64,
}

impl Extent {
    fn and(self, other: Self) -> Self {
        Self {
            fragments: self.fragments + other.fragments,
            rows: self.rows + other.rows,
            bytes: self.bytes.saturating_add(other.bytes),
        }
    }
}

/// Whether one compaction step may rewrite `rows` in data files of `bytes`. Lance encodes them
/// again into every vector index, so they must fit half a step against the largest models of all
/// of them at once: no fragment it makes outgrows a later encode step, nor the half of one that
/// the step that trains encodes. 107,000 rows for one column of 128 dimensions by default. With
/// the rest of the work, the other indexes included, they must fit the step's whole main work.
fn compaction_fits(config: &Config, Extent { rows, bytes, .. }: Extent) -> bool {
    let settings = &config.namespace.settings;
    let encode: f64 = settings
        .vectors
        .iter()
        .map(|(name, vector)| (name.as_str(), vector.dimensions))
        .chain([("vector", config.embedding.dimensions)])
        .map(|(name, dimensions)| {
            let dimensions = dimensions as usize;
            step_cost(Work::Encode {
                rows: settings.vectors_held(name, rows, bytes),
                models: &[(largest_model(config, dimensions), dimensions)],
            })
        })
        .sum();
    let budget = step_budget(config);
    encode <= budget / 2.0 && encode + step_cost(Work::Rewrite { bytes }) <= budget
}

/// The widest vector column of the namespace.
fn max_dimensions(config: &Config) -> usize {
    config
        .namespace
        .settings
        .vectors
        .values()
        .map(|vector| vector.dimensions)
        .chain([config.embedding.dimensions])
        .max()
        .unwrap_or(1) as usize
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
/// again, or until a later skip of the same index replaces it, which is how a new incarnation's
/// skip takes over. A lookup of another incarnation neither uses nor ends it: a manifest of a
/// deleted incarnation read late by a concurrent pass must not end the new one's skip. So the
/// registry holds at most one entry per namespace name and index; those of a name this process
/// never looks at again (deleted for good, or no longer maintained here) stay, each the size of
/// its key, as on main, which kept them by name too.
static MERGE_SKIPPED: std::sync::Mutex<BTreeMap<(String, String), (String, u64)>> =
    std::sync::Mutex::new(BTreeMap::new());

fn merge_skipped(namespace: &str, incarnation: &str, index: &str, version: u64) -> bool {
    let mut skipped = MERGE_SKIPPED
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let key = (namespace.to_owned(), index.to_owned());
    match skipped.get(&key) {
        Some((at, skip)) if at == incarnation => match (*skip).cmp(&version) {
            std::cmp::Ordering::Equal => true,
            // A lookup at an earlier version, from a head read before the skip, leaves it be.
            std::cmp::Ordering::Greater => false,
            std::cmp::Ordering::Less => {
                skipped.remove(&key);
                false
            }
        },
        // Another incarnation's skip says nothing of this one, and this one's lookup
        // nothing of it.
        Some(_) | None => false,
    }
}

fn skip_merge(namespace: &str, incarnation: &str, index: &str, version: u64) {
    MERGE_SKIPPED
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert(
            (namespace.to_owned(), index.to_owned()),
            (incarnation.to_owned(), version),
        );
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
    // Two neighbors of a crowded index are copied into one segment.
    let target = copy_rows(config, max_dimensions(config));
    let crowded = manifest.merge_pair_rows.iter().any(|(index, &pair)| {
        pair <= target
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
fn lacks_index(config: &Config, manifest: &ContentManifest) -> bool {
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

pub(crate) fn lineage(lease: &LeaseGuard, head: &ServingHead) -> CommitLineage {
    CommitLineage {
        holder: lease.holder().holder.clone(),
        epoch: lease.holder().epoch,
        base_version: head.content.as_ref().map_or(0, |p| p.lance_version),
        recovery_version: None,
        transactions: Vec::new(),
    }
}

/// Every native step starts from the head after fresh authorization discovery.
/// Orphan recovery runs once at command start and again after a failed native step.
async fn boundary(
    config: &Config,
    lease: &LeaseGuard,
    log_read: &mut commit::Read,
) -> Result<ServingHead> {
    commit::drain_authorization(config, lease, log_read).await?;
    lease.head().await
}

// A failed maintenance step must yield to fresh authorization discovery before
// reading new publication history or recovering its unpublished native suffix.
async fn command_recover(
    config: &Config,
    lease: &LeaseGuard,
    run: &Run,
    log_read: &mut commit::Read,
) -> Result<ServingHead> {
    commit::drain_authorization(config, lease, log_read).await?;
    let outcome = &mut Default::default();
    commit::commit_as(config, !run.swept, false, lease, Vec::new(), outcome).await?;
    lease.head().await
}

/// Publishes the version of a retained publication again: a plain Lance restore
/// under the namespace lease. The rows come back as they were then, with the
/// readers they had. Only a namespace written through the write API restores; one
/// of connector sources fails with `restore_unsupported` and recovers by a sync or
/// `writer namespace copy`. So does one with a retired source, whose purged rows a
/// restore would bring back.
pub async fn restore(config: &Config, publication: &str) -> Result<serde_json::Value> {
    if !fyrr_core::limits::prefixed_hex(publication, "pub-", 32) {
        return Err(WriterError::PublicationIdInvalid);
    }
    // Judged before the lease, so a refusal writes nothing, and again under
    // it, where a retirement can no longer land in between.
    if let Some(head) = fyrr_reader::storage::optional_head(config).await? {
        restorable(config, &head).await?;
    }
    crate::lease::LeaseGuard::with(config, |lease| async move {
        restorable(config, &lease.head().await?).await?;
        // Keep the native publication future off the caller's stack.
        Box::pin(restore_held(config, &lease, publication)).await
    })
    .await
}

/// Publishes the version of the head again when the manifest it names is missing (#884:
/// a maintenance that missed a lease takeover could delete it, and nothing reads or writes
/// the namespace then), in a namespace of either kind. No version is written and none goes
/// back: the new publication holds the version the missing one did, so the writes of the
/// API it holds stay, and follows the newest manifest still in storage whose chain is whole,
/// with its chains: what a connector wrote after that one is taken again by the next commit,
/// which skips a change the version holds and refuses a delete of a document already gone.
/// The longest lists of multi-vector attributes are left unknown, as the chosen manifest's
/// may be shorter than the version's. A head whose manifest is there is left as it is. It fails with
/// `head_unrecoverable` when no such manifest is left, when a file of the version is gone,
/// when a newer version than the head's was written, or when a permission or member read
/// is pending after that manifest: the next commit could publish an older right than the
/// head's version holds. Everything is judged before the lease, so a refusal writes
/// nothing, and again under it.
pub async fn restore_missing_head(config: &Config) -> Result<serde_json::Value> {
    let Some(head) = fyrr_reader::storage::optional_head(config).await? else {
        return Ok(serde_json::json!({"restored": false}));
    };
    if !manifest_missing(config, &head).await? {
        return Ok(serde_json::json!({"restored": false}));
    }
    recoverable(config, &head).await?;
    crate::lease::LeaseGuard::with(config, |lease| async move {
        Box::pin(restore_missing_held(config, &lease)).await
    })
    .await
}

/// Whether `head` names a publication manifest that storage does not have.
async fn manifest_missing(config: &Config, head: &ServingHead) -> Result<bool> {
    let Some(pointer) = head.content.as_ref() else {
        return Ok(false);
    };
    let (store, root) = namespace_store(config)?;
    match store
        .head(&Path::from(format!("{root}/{}", pointer.manifest)))
        .await
    {
        Ok(_) => Ok(false),
        Err(object_store::Error::NotFound { .. }) => Ok(true),
        Err(_) => Err(WriterError::StorageUnavailable),
    }
}

/// The manifest the new publication follows and the head's version, if the head whose
/// manifest is missing can be published again.
async fn recoverable(config: &Config, head: &ServingHead) -> Result<(ContentManifest, Dataset)> {
    let missing = head
        .content
        .as_ref()
        .ok_or(WriterError::PublicationUnavailable)?;
    let chosen = newest_whole(config, head, missing.sequence).await?;
    let dataset = pinned(config, head).await?;
    if dataset.latest_version_id().await? != missing.lance_version {
        return Err(WriterError::HeadUnrecoverable);
    }
    version_whole(config, &dataset).await?;
    // The rights of the head's version are at least those of every permission and member
    // read up to it; one pending after the chosen manifest, taken again, could put an
    // older one back. Permissions are applied by revision, not in order.
    let mut after_chosen = head.clone();
    after_chosen.content = Some(pointer_of(&chosen));
    if commit::authorization_pending(config, &after_chosen).await? {
        return Err(WriterError::HeadUnrecoverable);
    }
    Ok((chosen, dataset))
}

fn pointer_of(manifest: &ContentManifest) -> ContentPointer {
    ContentPointer {
        publication_id: manifest.publication_id.clone(),
        sequence: manifest.sequence,
        lance_version: manifest.lance_version,
        manifest: format!("publications/{}.json", manifest.publication_id),
        committed_at: manifest.committed_at,
    }
}

async fn restore_missing_held(config: &Config, lease: &LeaseGuard) -> Result<serde_json::Value> {
    let head = lease.head().await?;
    if !manifest_missing(config, &head).await? {
        return Ok(serde_json::json!({"restored": false}));
    }
    let missing = head
        .content
        .clone()
        .ok_or(WriterError::PublicationUnavailable)?;
    let (chosen, dataset) = recoverable(config, &head).await?;
    // The new publication follows the chosen one, with a sequence above the missing one:
    // readers that served that one see this one as newer.
    let pointer = ContentPointer {
        sequence: missing.sequence.max(chosen.sequence),
        ..pointer_of(&chosen)
    };
    // Of the missing publication's version, which it publishes as it is.
    let work = lineage(lease, &head);
    let mut after = head;
    after.content = Some(pointer.clone());
    // What the version's longest lists are, the chosen manifest does not tell: writes after
    // it may have added longer ones. Unknown, the reader sizes for any length.
    let mut follows = chosen.clone();
    follows.longest_lists.clear();
    commit::publish(
        config,
        lease,
        &dataset,
        after,
        work,
        &[],
        false,
        false,
        None,
        Some((&pointer, &follows)),
    )
    .await?;
    Ok(serde_json::json!({
        "restored": true,
        "lance_version": missing.lance_version,
        "after_publication": chosen.publication_id,
        "missing_publication": missing.publication_id,
    }))
}

/// Every data, deletion and index file of `dataset`'s version is in storage.
async fn version_whole(config: &Config, dataset: &Dataset) -> Result<()> {
    let (store, root) = namespace_store(config)?;
    let dataset_root = root.join("dataset.lance");
    let files: BTreeSet<String> = store
        .list(Some(&dataset_root))
        .map_ok(|object| fyrr_reader::storage::relative_path(&object.location, &dataset_root))
        .try_collect()
        .await?;
    let indexes = dataset.load_indices().await?;
    let whole = fyrr_reader::storage::data_paths(dataset)
        .iter()
        .all(|path| files.contains(path))
        && indexes.iter().all(|index| {
            let prefix = format!("_indices/{}/", index.uuid);
            match &index.files {
                Some(named) => named
                    .iter()
                    .all(|file| files.contains(&format!("{prefix}{}", file.path))),
                None => files.iter().any(|file| file.starts_with(&prefix)),
            }
        });
    if !whole {
        return Err(WriterError::HeadUnrecoverable);
    }
    Ok(())
}

/// The newest manifest in storage of `head`'s namespace, below `sequence` or at it, whose
/// chain is whole down to the cut: each manifest it names before the cut is listed, reads
/// as a manifest, and has a lower sequence. A read that fails is an error, not a hole.
async fn newest_whole(
    config: &Config,
    head: &ServingHead,
    sequence: u64,
) -> Result<ContentManifest> {
    let (store, root) = namespace_store(config)?;
    let objects: Vec<_> = store
        .list(Some(&root.clone().join("publications")))
        .try_collect()
        .await?;
    let mut manifests = BTreeMap::new();
    for object in objects {
        let relative = fyrr_reader::storage::relative_path(&object.location, &root);
        match fyrr_reader::storage::read_manifest(store.as_ref(), &root, &relative).await {
            Ok(manifest) => drop(manifests.insert(manifest.publication_id.clone(), manifest)),
            // One that does not parse is no link of a chain.
            Err(fyrr_reader::storage::StorageError::PublicationInvalid) => {}
            Err(error) => return Err(error.into()),
        }
    }
    let cut: Option<HistoryCut> = match store.get(&root.clone().join(HISTORY_CUT_OBJECT)).await {
        Ok(object) => Some(fyrr_reader::storage::parse_stored(
            &object
                .bytes()
                .await
                .map_err(|_| WriterError::StorageUnavailable)?,
            fyrr_reader::storage::StorageError::PublicationInvalid,
        )?),
        Err(object_store::Error::NotFound { .. }) => None,
        Err(_) => return Err(WriterError::StorageUnavailable),
    };
    let fits = |manifest: &ContentManifest| {
        manifest.incarnation == head.incarnation
            && manifest.namespace == config.namespace.name
            && manifest.chunk_profile == crate::prepare::chunk_identity()
            && crate::lease::rewritten::<ContentManifest>(manifest.schema_version).is_ok()
    };
    let whole = |manifest: &ContentManifest| {
        let mut link = manifest;
        loop {
            if cut
                .as_ref()
                .is_some_and(|cut| cut.publication_id == link.publication_id)
            {
                return true;
            }
            let Some(previous) = &link.previous_publication_id else {
                return true;
            };
            match manifests.get(previous) {
                Some(older) if older.sequence < link.sequence && fits(older) => link = older,
                _ => return false,
            }
        }
    };
    let mut candidates: Vec<_> = manifests
        .values()
        .filter(|manifest| manifest.sequence <= sequence && fits(manifest))
        .collect();
    candidates
        .sort_by_key(|manifest| std::cmp::Reverse((manifest.sequence, manifest.committed_at)));
    candidates
        .into_iter()
        .find(|manifest| whole(manifest))
        .cloned()
        .ok_or(WriterError::HeadUnrecoverable)
}

/// The namespace kind is fixed at creation, so the policy of `head` tells a
/// write API namespace whatever the configuration lists.
async fn restorable(config: &Config, head: &ServingHead) -> Result<()> {
    let (store, root) = namespace_store(config)?;
    let policy: std::sync::Arc<PolicyArtifact> = fyrr_reader::storage::artifact(
        config,
        store.as_ref(),
        &root,
        &head.incarnation,
        &head.policy,
    )
    .await?;
    if policy.settings.namespace.write_api.is_none() || !policy.retired_sources.is_empty() {
        return Err(WriterError::RestoreUnsupported);
    }
    Ok(())
}

async fn restore_held(
    config: &Config,
    lease: &LeaseGuard,
    publication: &str,
) -> Result<serde_json::Value> {
    // Damaged history and a target that cannot come back are refused before
    // recovery writes a native version or publishes.
    let head = lease.head().await?;
    let retained = retained(config, &head, None).await?;
    let target = retained
        .iter()
        .find(|m| m.publication_id == publication)
        .filter(|m| {
            age(m.committed_at).is_some_and(|age| age < config.writer.purge_window.as_duration())
        })
        .ok_or(WriterError::RestoreHorizonExpired)?;
    let mut dataset = pinned(config, &head)
        .await?
        .checkout_version(target.lance_version)
        .await
        .map_err(|_| WriterError::RestoreHorizonExpired)?;
    // Recover an unpublished native suffix, so the restore follows the head.
    let recovered =
        commit::commit_one(config, false, lease, Vec::new(), &mut Default::default()).await?;
    let head = lease.head().await?;
    let mut work = lineage(lease, &head);
    commit::native_step(lease, dataset.restore(), WriterError::RestoreCommitFailed).await?;
    commit::record_transaction(&dataset, &mut work, recovered).await?;
    // The settings hold the attributes of now: a version from before one was
    // added has no column for it, and gets one that reads null.
    Box::pin(commit::add_attribute_columns(
        config,
        lease,
        &mut dataset,
        &mut work,
    ))
    .await?;
    // An index that the settings have switched off since does not come back.
    commit::drop_attribute_indexes(config, lease, &mut dataset, &mut work).await?;
    let version = commit::publish(
        config,
        lease,
        &dataset,
        head,
        work,
        &[],
        true,
        false,
        // The indexes stand as the restored publication built them.
        Some(&target.settings.namespace.attribute_indexes),
        None,
    )
    .await?
    .1
    .lance_version;
    Ok(serde_json::json!({
        "restored": true,
        "lance_version": version,
        "from_publication": target.publication_id,
    }))
}

/// A run of maintenance, as far as its turns have come. Only in the memory of its process:
/// storage alone says what is left to do, and a run that starts over does some of it twice.
#[derive(Default)]
pub(crate) struct Run {
    incarnation: String,
    /// Of a namespace that nobody writes to: when the maintenance before it was complete.
    idle: Option<Option<chrono::DateTime<Utc>>>,
    /// It was found by a look at the deployment: it keeps the identity and the policy that the
    /// namespace has, also once this process writes to it.
    swept: bool,
    /// Of a namespace that nobody writes to: since when it is passed over, with no turn since.
    waits: Option<tokio::time::Instant>,
    /// A step is due at once.
    step: bool,
    /// A crowded index was merged: the next steps join neighbors, which its merge made possible,
    /// of the fragments there are then.
    join: bool,
    joins: Option<u64>,
    /// Since when the run is due.
    since: Option<chrono::DateTime<Utc>>,
    /// It read the history to its end, or as far as this manifest.
    verified: bool,
    history: Option<String>,
    /// The newest fragment that it compacts. A later one waits for the next run, so that this one
    /// ends however much is written.
    newest: Option<u64>,
    /// A wide compaction step ran out of time.
    narrow: bool,
    compacted: bool,
    /// The indexes it has merged, and those that no step of it could merge.
    merged: BTreeSet<String>,
    skipped: BTreeSet<String>,
    /// The parts of the cleanup that are done, and the oldest version that its files remain of.
    cleanup: u8,
    oldest: Option<u64>,
    vector_steps: usize,
    compaction_steps: u64,
    index_merge_steps: u64,
    deleted_files: usize,
    protected: usize,
    unverified_protected: usize,
    deleted_envelopes: usize,
    /// How often a purge step ran out of time: each halves the roots of the next.
    purge_narrowed: u32,
    /// What it read of the publication chain.
    chain: Chain,
}

/// Of a publication manifest, what maintenance reads.
#[derive(Debug)]
pub(crate) struct Kept {
    publication_id: String,
    previous_publication_id: Option<String>,
    sequence: u64,
    lance_version: u64,
    committed_at: chrono::DateTime<Utc>,
    epoch: u64,
    policy: GenerationPointer,
    identity: GenerationPointer,
}

impl From<ContentManifest> for Kept {
    fn from(manifest: ContentManifest) -> Self {
        Self {
            publication_id: manifest.publication_id,
            previous_publication_id: manifest.previous_publication_id,
            sequence: manifest.sequence,
            lance_version: manifest.lance_version,
            committed_at: manifest.committed_at,
            epoch: manifest.lineage.epoch,
            policy: manifest.policy,
            identity: manifest.identity,
        }
    }
}

/// The manifests a run read, by publication ID, and the incarnation and lease epoch it
/// read them under. A manifest is immutable and deleted only under the lease, so the
/// next turn takes them as they are only when its lease follows that one with no other
/// holder between.
#[derive(Default)]
struct Chain {
    under: Option<(String, u64)>,
    read: BTreeMap<String, Arc<Kept>>,
}

impl Chain {
    /// At the start of a turn under the lease `epoch` of the namespace `incarnation`.
    fn follow(&mut self, incarnation: &str, epoch: u64) {
        let follows = (self.under.as_ref()).is_some_and(|(under, last)| {
            under == incarnation && last.checked_add(1) == Some(epoch)
        });
        if !follows {
            self.read.clear();
        }
        self.under = Some((incarnation.to_owned(), epoch));
    }

    /// `manifest`, read at `path`: held when it is the publication its path names.
    fn insert(&mut self, path: &str, manifest: ContentManifest) -> Arc<Kept> {
        let kept = Arc::new(Kept::from(manifest));
        if manifest_id(path) == Some(kept.publication_id.as_str()) {
            (self.read).insert(kept.publication_id.clone(), kept.clone());
        }
        kept
    }
}

impl Run {
    pub(crate) fn note(&mut self, due: &Due) {
        if self.incarnation != due.incarnation {
            *self = Self {
                incarnation: due.incarnation.clone(),
                ..Self::default()
            };
        }
        // What is written here is maintained like any other.
        self.idle = None;
        self.step = due.step;
        self.since = match (self.since, due.run) {
            (Some(since), Some(run)) => Some(since.min(run)),
            (_, run) => run,
        };
    }

    /// The run of a namespace that nobody writes to, which is `due` since the maintenance that
    /// was complete at `completed`.
    pub(crate) fn idle(due: &Due, completed: Option<chrono::DateTime<Utc>>) -> Self {
        let mut run = Self::default();
        run.note(due);
        run.idle = Some(completed);
        run.swept = true;
        run
    }

    /// It had no turn where one could come: a write, a schema change or a pause went first.
    /// `took` is what the turns of other runs took meanwhile, which does not count.
    pub(crate) fn passed_over(&mut self, took: std::time::Duration) {
        if self.is_idle() {
            let now = tokio::time::Instant::now;
            self.waits = Some(self.waits.map_or_else(now, |since| since + took));
        }
    }

    /// Whether the run of a namespace that nobody writes to has been passed over for a turn
    /// ([`commit::TURN`]), the turns of other runs not counted: it then gives its place up to the
    /// next namespace, and is looked at again the next time.
    pub(crate) fn waited_out(&self) -> bool {
        let waits = self.waits.filter(|_| self.is_idle());
        waits.is_some_and(|since| since.elapsed() >= commit::TURN)
    }

    pub(crate) fn is_idle(&self) -> bool {
        self.idle.is_some()
    }

    /// Whether it has a step for a turn that follows a publication.
    pub(crate) fn next_step(&self) -> bool {
        self.step || self.join
    }

    /// Whether it is a maintenance interval late: it then goes before the writes.
    pub(crate) fn overdue(&self) -> bool {
        self.since
            .is_some_and(|since| age(since).is_some_and(|late| late >= VERSION_GRACE))
    }
}

/// When a turn gives the lease up: at the first boundary after a step of it where a write waits.
struct Boundaries<'a> {
    began: tokio::time::Instant,
    /// How long it looks at no write.
    first: std::time::Duration,
    one_step: bool,
    steps: usize,
    waits: &'a mut dyn FnMut() -> bool,
}
impl Boundaries<'_> {
    /// Whether the turn ends here, after one more step.
    fn step(&mut self) -> bool {
        self.steps += 1;
        self.ends()
    }

    fn ends(&mut self) -> bool {
        self.steps > 0 && (self.one_step || self.waited_for())
    }

    /// What waits in another process cannot be seen: `TURN` stands in for it.
    fn waited_for(&mut self) -> bool {
        let held = self.began.elapsed();
        held >= self.first && (held >= commit::TURN || (self.waits)())
    }
}

/// How a turn left its run.
#[derive(Debug, PartialEq)]
pub(crate) enum Outcome {
    GoesOn,
    /// At its end, with a version cleanup that left something and got no further.
    Ended,
    Completed,
}

/// `fyrr writer maintain`: the turns of one run, with a gap between them for a process that
/// waits for the lease.
pub async fn maintain(config: &Config) -> Result<serde_json::Value> {
    let mut run = Run::default();
    loop {
        match turn(config, &mut run, false, &mut || false).await {
            Ok(Outcome::GoesOn) => {}
            Ok(Outcome::Ended | Outcome::Completed) => break,
            Err(WriterError::CommitterBusy) if !run.incarnation.is_empty() => {}
            // Deleted meanwhile, and maybe not created again yet.
            Err(WriterError::StorageUnavailable)
                if !run.incarnation.is_empty()
                    && matches!(fyrr_reader::storage::optional_head(config).await, Ok(None)) =>
            {
                break;
            }
            Err(error) => return Err(error),
        }
        tokio::time::sleep(commit::GAP).await;
    }
    Ok(
        serde_json::json!({"compaction_steps":run.compaction_steps,"index_merge_steps":run.index_merge_steps,"deleted_files":run.deleted_files,"protected_fragment_files":run.protected,"unverified_protected_fragment_files":run.unverified_protected,"deleted_envelopes":run.deleted_envelopes}),
    )
}

/// The next turn of `run`, under one lease: steps until the run is over, or until a write waits,
/// also one of another process. With `one_step`, for a turn between two publications, only the
/// next one of those that keep the namespace bounded.
pub(crate) async fn turn(
    config: &Config,
    run: &mut Run,
    one_step: bool,
    waits: &mut dyn FnMut() -> bool,
) -> Result<Outcome> {
    let outcome = crate::lease::LeaseGuard::with(config, |lease| {
        let run = &mut *run;
        async move {
            let began = tokio::time::Instant::now();
            let head = lease.head().await?;
            let (store, root) = namespace_store(config)?;
            // A run is of one namespace: one created again meanwhile is another, which its own
            // publications or a look at the deployment find due.
            if !run.incarnation.is_empty() && run.incarnation != head.incarnation {
                return Ok(Outcome::Ended);
            }
            if let Some(completed) = run.idle {
                // Maintained by another process meanwhile: no longer due.
                let manifest = commit::previous_manifest(store.as_ref(), &root, &head).await?;
                let due =
                    |manifest: ContentManifest| manifest.maintenance_completed_at == completed;
                if !manifest.is_some_and(due) {
                    return Ok(Outcome::Ended);
                }
            }
            run.incarnation.clone_from(&head.incarnation);
            run.chain.follow(&head.incarnation, lease.holder().epoch);
            let mut turn = Boundaries {
                began,
                first: match run.overdue() {
                    true => config.writer.maintenance.step_max_duration.as_duration(),
                    false => std::time::Duration::ZERO,
                },
                one_step,
                steps: 0,
                waits,
            };
            run.step = false;
            // The settings may have changed since the turn before.
            let policy = commit::rewritable_policy(config, store.as_ref(), &root, &head).await?;
            let config = &config
                .with_settings(&policy.settings)
                .ok_or(WriterError::ConfigurationInvalid)?;
            // The envelopes the authorization drain of this turn has read.
            let mut log_read = commit::Read::default();
            let mut result =
                Box::pin(turn_held(config, &lease, run, &mut turn, &mut log_read)).await;
            // Every expired native step yields to authorization, including storage
            // reads during purge/compaction/index planning before cleanup begins.
            if result
                .as_ref()
                .is_err_and(|error| *error == WriterError::MaintenanceStepDeadline)
                && let Err(error) = command_recover(config, &lease, run, &mut log_read).await
            {
                result = Err(error);
            }
            if result.is_ok() {
                // The turn's own publications moved the head on: the skips follow it.
                let head = lease.head().await?;
                for index in &run.skipped {
                    skip_merge(
                        &config.namespace.name,
                        &head.incarnation,
                        index,
                        version(&head),
                    );
                }
            }
            result
        }
    })
    .await;
    run.waits = None;
    outcome
}

fn version(head: &ServingHead) -> u64 {
    head.content.as_ref().map_or(0, |p| p.lance_version)
}

async fn turn_held(
    config: &Config,
    lease: &LeaseGuard,
    run: &mut Run,
    turn: &mut Boundaries<'_>,
    log_read: &mut commit::Read,
) -> Result<Outcome> {
    let began = lease.head().await?;
    if !turn.one_step && !run.verified {
        // Before anything is recovered or deleted.
        run.verified = verify_history(config, &began, run, turn).await?;
        if !run.verified || turn.waited_for() {
            return Ok(Outcome::GoesOn);
        }
    }
    // Recover the previous command's private suffix and reconcile configuration
    // once. Quiet native boundaries need only fresh authorization discovery.
    let head = command_recover(config, lease, run, log_read).await?;
    let mut manifest = commit::served_manifest(config, &head).await?;
    if let Some(manifest) = manifest.as_ref().filter(|m| lacks_index(config, m)) {
        build_indexes(config, lease, head, manifest).await?;
        if turn.step() {
            return Ok(Outcome::GoesOn);
        }
    }
    while let Some(name) = manifest.as_ref().and_then(|m| crowded(config, run, m)) {
        match Box::pin(merge_once(config, lease, run, log_read, &name, None)).await? {
            Some("skip") => {}
            Some(_) => run.join = true,
            None => drop(run.skipped.insert(name)),
        }
        if turn.step() {
            return Ok(Outcome::GoesOn);
        }
        let head = lease.head().await?;
        manifest = commit::served_manifest(config, &head).await?;
    }
    if turn.one_step {
        if run.join {
            let head = boundary(config, lease, log_read).await?;
            let dataset = pinned(config, &head).await?;
            let newest = *run.joins.get_or_insert(newest_fragment(&dataset));
            let old = |id| id <= newest;
            let step = compact_step(
                config,
                lease,
                dataset,
                head,
                &old,
                false,
                INDEX_SEGMENT_LIMIT,
            );
            run.join = match within_step(config, Box::pin(step)).await {
                Ok(joined) => joined,
                Err(WriterError::MaintenanceStepDeadline) => {
                    command_recover(config, lease, run, log_read).await?;
                    false
                }
                Err(error) => return Err(error),
            };
            if !run.join {
                run.joins = None;
                // An index that ran out of time is tried again when one is crowded the next time.
                run.skipped.clear();
            }
        }
        return Ok(Outcome::GoesOn);
    }
    // What this turn writes is compacted, too: nothing else is written meanwhile.
    let mut written = None;
    while !run.compacted {
        let head = boundary(config, lease, log_read).await?;
        if head.content.is_none() {
            break;
        }
        let mut dataset = pinned(config, &head).await?;
        let most = (PURGE_ROOTS >> run.purge_narrowed).max(1);
        let purge = purge_denied(config, lease, &head, &mut dataset, most);
        match within_step(config, purge).await {
            Ok(true) => {
                if turn.step() {
                    return Ok(Outcome::GoesOn);
                }
                continue;
            }
            Ok(false) => {}
            // Fewer roots fit; one that does not fails the run, as it did alone. The attempt
            // was a step: a write that waits goes first at the same boundaries as before.
            Err(WriterError::MaintenanceStepDeadline) if most > 1 => {
                command_recover(config, lease, run, log_read).await?;
                run.purge_narrowed += 1;
                if turn.step() {
                    return Ok(Outcome::GoesOn);
                }
                continue;
            }
            Err(error) => return Err(error),
        }
        let newest = newest_fragment(&dataset);
        let written = *written.get_or_insert(newest);
        let newest = *run.newest.get_or_insert(newest);
        let old = |id| id <= newest || id > written;
        let deletions = deletions(&dataset, &old).next().is_some();
        // A run starts at little more than this many publications, so that one step joins them.
        let most = if run.narrow { 1 } else { INDEX_SEGMENT_LIMIT };
        let step = Box::pin(compact_step(config, lease, dataset, head, &old, true, most));
        match within_step(config, step).await {
            Ok(true) => run.compaction_steps += 1,
            Ok(false) => {
                run.compacted = true;
                (run.join, run.joins) = (false, None);
                break;
            }
            // A wide step that ran out of time: the run goes on with the smallest ones, so that it
            // gets past the compaction wherever those fit.
            Err(WriterError::MaintenanceStepDeadline) if !run.narrow => {
                command_recover(config, lease, run, log_read).await?;
                run.narrow = true;
            }
            // A join is optional: the merges and the cleanup do not wait for it. Deleted rows must
            // leave storage, so a run that cannot rewrite their fragment does not complete.
            Err(WriterError::MaintenanceStepDeadline) if !deletions => {
                command_recover(config, lease, run, log_read).await?;
                run.compacted = true;
                (run.join, run.joins) = (false, None);
            }
            Err(error) => return Err(error),
        }
        if turn.step() {
            return Ok(Outcome::GoesOn);
        }
    }
    // One index name per interruptible step: `vector_step` for a vector index, `text_step` for a
    // full-text one, a merge of all the segments for any other.
    let head = boundary(config, lease, log_read).await?;
    if head.content.is_some() {
        let dataset = pinned(config, &head).await?;
        let mut names = BTreeMap::<String, usize>::new();
        for index in dataset.load_indices().await?.iter() {
            *names.entry(index.name.clone()).or_default() += 1;
        }
        let listed = (head.incarnation.as_str(), version(&head));
        for (name, segments) in names {
            // An index that ran out of time on this version waits for a new publication.
            if run.merged.contains(&name)
                || run.skipped.contains(&name)
                || merge_skipped(
                    &config.namespace.name,
                    &head.incarnation,
                    &name,
                    version(&head),
                )
            {
                continue;
            }
            // Each step merges the newest segments only, so the next one finds
            // the step's output among them.
            let mut listed = Some((listed, segments));
            while let Some(kind) = Box::pin(merge_once(
                config,
                lease,
                run,
                log_read,
                &name,
                listed.take(),
            ))
            .await?
            {
                if turn.step() {
                    // What is written until the next turn adds a segment, which waits for the
                    // next run.
                    if matches!(kind, "merge" | "copy") {
                        run.merged.insert(name);
                    }
                    return Ok(Outcome::GoesOn);
                }
                if kind == "skip"
                    || test_env::<usize>("FYRR_TEST_VECTOR_STEPS")
                        .is_some_and(|most| run.vector_steps >= most)
                {
                    break;
                }
            }
            run.merged.insert(name);
        }
    }
    if turn.ends() {
        return Ok(Outcome::GoesOn);
    }
    // One retained set for both cleanups: a manifest goes only with the
    // version files that this set protects. Each part is done once in a run.
    let mut head = boundary(config, lease, log_read).await?;
    // Once the history is cut, or while files of a version stay protected, no part
    // left reads the retained set.
    let mut kept = Vec::new();
    if run.cleanup < 2 || (run.cleanup == 2 && run.protected == 0) {
        let walk = retained_kept(config, &head, run.oldest, &mut run.chain);
        kept = within_step(config, walk).await?;
    }
    if run.cleanup == 0 {
        // Before the cleanup lists the log: what a members cursor confirmed under an
        // epoch that it has left is then in it.
        let inputs = within_step(
            config,
            superseded_inputs(config, lease, &[&began, &head], &kept),
        )
        .await?;
        let (deleted, waiting) =
            within_step(config, crate::envelopes::cleanup_held(config, lease)).await?;
        run.deleted_envelopes += deleted;
        if let Some(waiting) = waiting {
            let inputs = inputs.into_iter().filter(|key| !waiting.contains(key));
            run.deleted_files +=
                delete_inputs(config, lease, log_read, &head, inputs.collect()).await?;
        }
        run.cleanup = 1;
        if turn.step() {
            return Ok(Outcome::GoesOn);
        }
        let now = lease.head().await?;
        if now.content != head.content {
            kept = within_step(config, retained_kept(config, &now, None, &mut run.chain)).await?;
            head = now;
        }
    }
    if run.cleanup == 1 {
        let (removed, protected, unverified_protected, cleaned) = within_step(
            config,
            cleanup_versions(config, lease, log_read, &head, &kept),
        )
        .await?;
        run.deleted_files += removed;
        (run.protected, run.unverified_protected) = (protected, unverified_protected);
        let staging = local_staging::plan(config).await?;
        run.deleted_files += local_staging::remove(config, lease, staging).await?;
        if !cleaned {
            let moved = lease.head().await?.content != head.content;
            return Ok(match removed > 0 || moved {
                true => Outcome::GoesOn,
                false => Outcome::Ended,
            });
        }
        run.oldest = kept.iter().map(|manifest| manifest.lance_version).min();
        run.cleanup = 2;
        if turn.step() {
            return Ok(Outcome::GoesOn);
        }
        let now = lease.head().await?;
        if now.content != head.content {
            kept = within_step(
                config,
                retained_kept(config, &now, run.oldest, &mut run.chain),
            )
            .await?;
            head = now;
        }
    }
    // A manifest is the proof that its version's files were removed: it goes
    // only once the version cleanup of this run has left none behind.
    if run.cleanup == 2 && run.protected == 0 {
        run.deleted_files += superseded_history(config, lease, log_read, &head, &kept).await?;
        run.cleanup = 3;
        if turn.step() {
            return Ok(Outcome::GoesOn);
        }
    }
    let head = boundary(config, lease, log_read).await?;
    if head.content.is_some() {
        let dataset = pinned(config, &head).await?;
        let work = lineage(lease, &head);
        publish(config, lease, &dataset, head, work, false, true, None).await?;
    }
    Ok(Outcome::Completed)
}

/// The attribute indexes that were switched on appear with this publication,
/// and so do the full-text ones built again for another analyzer: the old
/// index serves until then.
async fn build_indexes(
    config: &Config,
    lease: &LeaseGuard,
    head: ServingHead,
    manifest: &ContentManifest,
) -> Result<()> {
    let mut dataset = pinned(config, &head).await?;
    let mut work = lineage(lease, &head);
    let mut built = manifest.settings.namespace.attribute_indexes.clone();
    let rebuilt = Box::pin(commit::build_attribute_indexes(
        config,
        lease,
        &mut dataset,
        &mut work,
        &built,
    ))
    .await?;
    // What was built again carries the analyzer of the settings.
    built.retain(|name, _| !rebuilt.contains(name));
    publish(
        config,
        lease,
        &dataset,
        head,
        work,
        false,
        false,
        Some(&built),
    )
    .await?;
    Ok(())
}

/// `commit::publish` of a maintenance step. The manifest the head serves is taken from
/// what this process holds of it, and the one it writes is held: the next step does not
/// read back what this one wrote. Each manifest is immutable.
#[allow(clippy::too_many_arguments)]
async fn publish(
    config: &Config,
    lease: &LeaseGuard,
    dataset: &Dataset,
    head: ServingHead,
    work: CommitLineage,
    acl_changed: bool,
    maintenance_completed: bool,
    carry: Option<&fyrr_core::attributes::AttributeIndexes>,
) -> Result<()> {
    let served = commit::served_manifest(config, &head).await?;
    if let Some(manifest) = &served {
        crate::lease::rewritten::<ContentManifest>(manifest.schema_version)?;
    }
    let checked = head.content.clone().zip(served);
    let incarnation = head.incarnation.clone();
    let (pointer, manifest) = commit::publish(
        config,
        lease,
        dataset,
        head,
        work,
        &[],
        acl_changed,
        maintenance_completed,
        carry,
        checked
            .as_ref()
            .map(|(pointer, manifest)| (pointer, &**manifest)),
    )
    .await?;
    commit::hold_published(config, incarnation, &pointer, manifest)
}

/// The index to merge before anything else: the one with the most segments of those above the
/// limit. A vector index, which alone makes maintenance due, comes last among equals.
fn crowded(config: &Config, run: &Run, manifest: &ContentManifest) -> Option<String> {
    let mut segments = BTreeMap::<&String, usize>::new();
    for index in &manifest.indexes {
        *segments.entry(&index.name).or_default() += 1;
    }
    segments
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
        .max_by_key(|&(name, segments)| (segments, vector_column(config, name).is_none()))
        .map(|(name, _)| name.clone())
}

/// One merge step of an index, and its kind, `skip` if it ran out of time; none if the index has
/// one segment, or no step for it. `listed` is the incarnation and Lance version at which the
/// caller counted the index's segments, and their number: at that version the dataset is not
/// opened again to count them.
async fn merge_once(
    config: &Config,
    lease: &LeaseGuard,
    run: &mut Run,
    log_read: &mut commit::Read,
    name: &str,
    listed: Option<((&str, u64), usize)>,
) -> Result<Option<&'static str>> {
    let head = boundary(config, lease, log_read).await?;
    if listed.is_some_and(|(at, segments)| {
        at == (head.incarnation.as_str(), version(&head)) && segments <= 1
    }) {
        return Ok(None);
    }
    let dataset = pinned(config, &head).await?;
    let segments = dataset
        .load_indices()
        .await?
        .iter()
        .filter(|i| i.name == name)
        .count();
    // A merged bitmap may still name retired fragment IDs. It is a coverage
    // hint, not evidence that the segment needs another rewrite.
    if segments <= 1 {
        return Ok(None);
    }
    let start = std::time::Instant::now();
    let at = version(&head);
    let incarnation = head.incarnation.clone();
    match within_step(
        config,
        merge_step(config, lease, dataset, head, name.to_owned()),
    )
    .await
    {
        Ok(Some((kind, rows))) => {
            run.index_merge_steps += 1;
            run.vector_steps += usize::from(vector_column(config, name).is_some());
            crate::telemetry::index_merge_done(kind, rows, start.elapsed());
            Ok(Some(kind))
        }
        // A crowded index that no step can merge waits for a new publication, so that
        // `due` does not run maintenance for it again on every tick.
        Ok(None) => {
            if segments > INDEX_SEGMENT_LIMIT {
                skip_merge(&config.namespace.name, &incarnation, name, at);
                run.skipped.insert(name.to_owned());
            }
            Ok(None)
        }
        // The other indexes and the steps after the merges still run.
        Err(WriterError::MaintenanceStepDeadline) => {
            // Recorded now: a later step of this run may fail before the run ends.
            skip_merge(&config.namespace.name, &incarnation, name, at);
            run.skipped.insert(name.to_owned());
            crate::telemetry::index_merge_skipped(name);
            command_recover(config, lease, run, log_read).await?;
            Ok(Some("skip"))
        }
        Err(error) => Err(error),
    }
}

fn newest_fragment(dataset: &Dataset) -> u64 {
    dataset.manifest().max_fragment_id().unwrap_or(0)
}

/// The `old` fragments with deletions.
fn deletions<'a>(
    dataset: &'a Dataset,
    old: &'a (dyn Fn(u64) -> bool + Sync),
) -> impl Iterator<Item = &'a lance::table::format::Fragment> {
    let fragments = dataset.manifest().fragments.iter();
    fragments.filter(move |f| f.deletion_file.is_some() && old(f.id))
}

/// Merge the first group of `plan`, which packs the segments of an index into runs of at most
/// `max_rows_per_segment` rows: the result to commit and the rows it rewrote; none if there is no
/// run. A run is one step: it rewrites no more than that, and a segment that is that large already
/// stays.
async fn merge_tier(
    dataset: &Dataset,
    plan: &OptimizeIndicesPlan,
) -> lance::Result<Option<(IndexSegmentResult, u64)>> {
    for merge in &plan.merges {
        let mut built = Vec::new();
        for task in plan.tasks.iter().filter(|task| task.group == merge.group) {
            built.extend(task.execute(dataset).await?);
        }
        if let Some(result) = merge.execute(dataset, &built).await? {
            let rows = result
                .segment
                .fragment_bitmap
                .iter()
                .flat_map(|bitmap| bitmap.iter())
                .filter_map(|id| dataset.get_fragment(id as usize))
                .map(|fragment| fragment.metadata().num_rows().unwrap_or(0) as u64)
                .sum::<u64>();
            return Ok(Some((result, rows)));
        }
    }
    Ok(None)
}

/// Whether `name` is a full-text index.
async fn is_text(dataset: &Dataset, name: &str) -> lance::Result<bool> {
    Ok(dataset.load_indices().await?.iter().any(|segment| {
        let details = segment.index_details.as_ref();
        segment.name == name
            && details.is_some_and(|details| details.type_url.ends_with("InvertedIndexDetails"))
    }))
}

/// One step of a full-text index: its kind and the rows it rewrote, 0 if the index is as it
/// should be.
///
/// While the whole index fits a step (300 MB of files by default), that is one merge of it. A
/// larger one is merged in tiers, each step one segment of at most the rows that a step merges:
///
/// 1. The runs of neighbors that fit together, but for the last one, which grows with the writes.
/// 2. The segments in no run that hold documents of fragments that are gone, if they fit the
///    whole time of a step: BM25 counts a document until its segment is rewritten. A run whose
///    files are more than a step, because few of their rows are left, waits for these.
/// 3. The last run, which is second for a crowded index.
///
/// `tier` is a step with another one after it. `merge` is the last one, which takes in what is
/// written meanwhile. The statistics are then those of one merge of the whole index.
// shortcut: the bytes of a row are the mean of the index. Segments of single writes hold up to
// 2.4 times the bytes of a merged one for a row (#381), so a run of them reads that much more
// than the budget; pack by the bytes of each segment when a step comes near its limit.
async fn text_step(
    config: &Config,
    dataset: &mut Dataset,
    name: &str,
    mut options: OptimizeOptions,
) -> lance::Result<(&'static str, u64)> {
    let fragments = fragment_rows(dataset);
    let rows_of = |covered: &[u32]| covered.iter().map(|id| fragments[id]).sum::<u64>();
    let segments = index_segments(&dataset.load_indices().await?, name, &fragments);
    // What merging segments costs: their files, which a merge reads whole, and their rows.
    let live: BTreeMap<_, _> = segments
        .iter()
        .map(|(segment, covered)| (segment.uuid, rows_of(covered)))
        .collect();
    let cost = |segments: &mut dyn Iterator<Item = &lance::table::format::IndexMetadata>| {
        let (mut bytes, mut rows) = (0, 0);
        for segment in segments {
            let files = segment.files.iter().flatten();
            bytes += files.map(|file| file.size_bytes).sum::<u64>();
            rows += live.get(&segment.uuid).copied().unwrap_or(0);
        }
        step_cost(Work::Text { rows, bytes })
    };
    let budget = step_budget(config);
    let rows: u64 = live.values().sum();
    let whole = cost(&mut segments.iter().map(|(segment, _)| segment));
    if whole <= budget {
        dataset.optimize_indices(&options).await?;
        return Ok(("merge", rows));
    }
    options.max_rows_per_segment = Some(rows_within(budget, whole / rows.max(1) as f64));
    // Planning opens every segment of the index, so its cost grows with their number.
    let mut plan = plan_optimize_indices(dataset, &options).await?;
    // Lance packs runs by the rows that are left, and a merge reads the files whole.
    let heavy = |merge: &OptimizeIndexMerge| cost(&mut merge.old_segments.iter()) > budget;
    let taken = |segment: &lance::table::format::IndexMetadata,
                 runs: &mut dyn Iterator<Item = &OptimizeIndexMerge>| {
        let tasks = plan.tasks.iter().flat_map(|task| &task.old_segments);
        let mut merged = runs.flat_map(|merge| &merge.old_segments).chain(tasks);
        merged.any(|other| other.uuid == segment.uuid)
    };
    // A rewrite reads one segment that may have been filled to the budget with longer rows than
    // the mean: it may take the step's whole time.
    let stale: Vec<_> = segments
        .iter()
        .filter(|(segment, covered)| {
            let held = segment
                .fragment_bitmap
                .as_ref()
                .map_or(0, |held| held.len());
            !covered.is_empty()
                && held > covered.len() as u64
                && cost(&mut std::iter::once(segment)) <= 2.0 * budget
                && !taken(
                    segment,
                    &mut plan.merges.iter().filter(|merge| !heavy(merge)),
                )
        })
        .collect();
    // A run that reads more than a step waits until its stale segments are rewritten.
    let waits = |merge: &OptimizeIndexMerge| {
        heavy(merge)
            && stale
                .iter()
                .any(|(segment, _)| taken(segment, &mut std::iter::once(merge)))
    };
    let runs: Vec<_> = plan
        .merges
        .iter()
        .filter(|merge| !waits(merge))
        .cloned()
        .collect();
    plan.merges = runs;
    let steps = plan.merges.len() + stale.len();
    let last = usize::from(segments.len() <= INDEX_SEGMENT_LIMIT);
    let merged = match stale.first().filter(|_| plan.merges.len() <= last) {
        Some((segment, covered)) => rewritten(dataset, &plan, segment, covered, &fragments)
            .await?
            .map(|result| (result, rows_of(covered))),
        None => merge_tier(dataset, &plan).await?,
    };
    let Some((mut result, rows)) = merged else {
        return Ok(("merge", 0));
    };
    // The merge kept no document of a fragment that is gone.
    if let Some(held) = &mut result.segment.fragment_bitmap {
        *held = held
            .iter()
            .filter(|id| fragments.contains_key(id))
            .collect();
    }
    commit_optimize_indices(dataset, vec![result], &options).await?;
    Ok((if steps > 1 { "tier" } else { "merge" }, rows))
}

/// A full-text segment without the documents of fragments that are gone. Lance merges no segment
/// with nothing, so the text of its smallest fragment is indexed again and merged with the rest.
async fn rewritten(
    dataset: &Dataset,
    plan: &OptimizeIndicesPlan,
    segment: &lance::table::format::IndexMetadata,
    covered: &[u32],
    fragments: &BTreeMap<u32, u64>,
) -> lance::Result<Option<IndexSegmentResult>> {
    let Some(&again) = covered.iter().min_by_key(|id| fragments[id]) else {
        return Ok(None);
    };
    let mut rest = segment.clone();
    let kept = covered.iter().copied().filter(|&id| id != again);
    rest.fragment_bitmap = Some(kept.collect());
    let task = OptimizeIndexTask {
        plan_id: plan.plan_id,
        read_version: plan.read_version,
        group: 0,
        fragments: vec![again],
        reference: segment.clone(),
        old_segments: vec![rest],
        num_indices_to_merge: Some(1),
        enable_partition_rebalancing: false,
        retrain: false,
    };
    task.execute(dataset).await
}

/// The rows of each fragment of the dataset.
fn fragment_rows(dataset: &Dataset) -> BTreeMap<u32, u64> {
    dataset
        .manifest()
        .fragments
        .iter()
        .map(|f| (crate::narrow_u32(f.id), f.num_rows().unwrap_or(0) as u64))
        .collect()
}

/// The segments of the index `name` in the order of the manifest, the order they were
/// committed in, each with the fragments it still answers for.
fn index_segments(
    indices: &[lance::table::format::IndexMetadata],
    name: &str,
    fragments: &BTreeMap<u32, u64>,
) -> Vec<(lance::table::format::IndexMetadata, Vec<u32>)> {
    indices
        .iter()
        .filter(|segment| segment.name == name)
        .map(|segment| {
            let covered = segment
                .fragment_bitmap
                .iter()
                .flat_map(|bitmap| bitmap.iter())
                .filter(|id| fragments.contains_key(id))
                .collect();
            (segment.clone(), covered)
        })
        .collect()
}

/// The newest segment that answers for a fragment, its column and its model: the one Lance
/// encodes the next write against. None for an index without one.
// shortcut: Lance drops a segment once every row it answers for is gone, in the commit that
// deletes them. A model lives only in its segments, so if the rows of the one segment a model
// was trained into are all deleted before another step encodes against it (a run that stopped
// right after training), the model is lost and a later step trains it again (#385).
async fn newest_model(
    dataset: &Dataset,
    segments: &[(lance::table::format::IndexMetadata, Vec<u32>)],
) -> lance::Result<
    Option<(
        lance::table::format::IndexMetadata,
        String,
        std::sync::Arc<dyn lance_index::vector::VectorIndex>,
    )>,
> {
    let Some((segment, _)) = segments
        .iter()
        .rev()
        .find(|(_, covered)| !covered.is_empty())
    else {
        return Ok(None);
    };
    let column = dataset
        .schema()
        .field_by_id(segment.fields[0])
        .map(|field| field.name.clone())
        .unwrap_or_default();
    let model = dataset
        .open_vector_index(&column, &segment.uuid, &NoOpMetricsCollector)
        .await?;
    Ok(Some((segment.clone(), column, model)))
}

/// One step of a vector index: its kind and the rows it rewrote (of an encode step, the vectors),
/// 0 if the index is as it should be. A row of a multi-vector attribute counts as the vectors its
/// fragment's data files have room for (`vectors_held`).
///
/// Every segment is encoded against an IVF model, and a write encodes against the model of the
/// newest segment. The model of the first write has the partitions of that write's rows, so an
/// index that grew is searched in partitions far above `dense_partition_rows`, and recall falls.
/// The steps:
///
/// 1. `train`: the vectors the segments index ask for `MODEL_GROWTH` times the partitions of the
///    newest model, or for the largest model whose training fits a step (`largest_model`). The
///    step trains a model of that many partitions on a sample of the whole table and encodes the
///    smallest segment with it, at most half an encode step. The new segment is the newest, so
///    the writes follow the new model.
/// 2. `encode`: a segment has another model than the newest. The step encodes the oldest such
///    segments again against the newest model, at most an encode step, as one new segment.
/// 3. `copy`: every segment has the newest model. The step copies neighbors into one segment of
///    at most `copy_rows`. Of an index larger than an encode step, the largest segment joins only
///    once the others together hold half its rows; until then they are copied into segments of at
///    most twice their rows.
///
/// A step that reaches only part of a segment encodes its first fragments, at least one, and
/// commits the segment again answering for the others. Each step is one Lance version, so a run
/// that stops continues from the table alone. Segments of two models are searched each with its
/// own, so every state in between serves.
async fn vector_step(
    config: &Config,
    dataset: &mut Dataset,
    name: &str,
    options: OptimizeOptions,
) -> lance::Result<(&'static str, u64)> {
    let fragments = fragment_rows(dataset);
    let segments = index_segments(&dataset.load_indices().await?, name, &fragments);
    let Some((newest, column, model)) = newest_model(dataset, &segments).await? else {
        return Ok(("copy", 0));
    };
    let dimensions = model.ivf_model().dimension();
    // A row of a multi-vector attribute holds a list, and a step encodes or copies each of its
    // vectors: the budgets below count the vectors of each fragment.
    let settings = &config.namespace.settings;
    let vectors: BTreeMap<u32, u64> = (dataset.manifest().fragments.iter())
        .map(|fragment| {
            let id = crate::narrow_u32(fragment.id);
            let bytes = fyrr_reader::storage::data_bytes(fragment);
            (id, settings.vectors_held(&column, fragments[&id], bytes))
        })
        .collect();
    let encode_rows = |partitions: usize, share: f64| {
        rows_within(
            step_budget(config) * share,
            step_cost(Work::Encode {
                rows: 1,
                models: &[(partitions, dimensions)],
            }),
        )
    };
    // shortcut: a model grows to at most `largest_model` partitions, 4,096 above about 2,250,000
    // vectors of 128 dimensions and about 1,720 of 1,024 dimensions by default; a partition then
    // holds more than twice `dense_partition_rows` above 4,500,000 and 1,900,000 vectors. Train
    // a larger model over several steps when searches of such an index prove slow.
    let largest = largest_model(config, dimensions);
    let current = model.total_partitions();
    let partitions = |vectors: u64| {
        let wanted = recommended_num_partitions(
            crate::narrow_usize(vectors),
            config.namespace.settings.dense_partition_rows as usize,
        )
        .min(largest);
        // A model near the largest grows only by a quarter or more: a step encodes every row again.
        (4 * wanted >= 5 * current && wanted >= (MODEL_GROWTH * current).min(largest))
            .then_some(wanted)
    };
    // The vectors the fragments have room for bound those of the index (a row of a multi-vector
    // attribute holds several), so only their count opens every segment. The vectors are those
    // its segments index, not rows that leave the column null (a segment may still hold some of
    // rows since deleted).
    let mut wanted = partitions(vectors.values().sum());
    if wanted.is_some() {
        let mut indexed = 0;
        for (segment, covered) in &segments {
            if !covered.is_empty() {
                indexed += dataset
                    .open_vector_index(&column, &segment.uuid, &NoOpMetricsCollector)
                    .await?
                    .num_rows();
            }
        }
        wanted = partitions(indexed);
    }
    // shortcut: training runs in the step's process and cannot stop at the deadline. It holds
    // the sample, 4,096 × 64 vectors (1.07 GB of 1,024 dimensions); `step_cost` keeps it within
    // half a step on the measured host.
    let (kind, trained, mut stale, budget) = if let Some(wanted) = wanted {
        let start = std::time::Instant::now();
        let settings = &config.namespace.settings;
        let mut params = commit::vector_index_params(
            0,
            settings.dense_rq_bits,
            settings.dense_partition_rows,
            settings.dense_metric,
        );
        let StageParams::Ivf(ivf) = &mut params.stages[0] else {
            unreachable!("an IVF_RQ index has an IVF stage first");
        };
        ivf.num_partitions = Some(wanted);
        let model = build_ivf_model(
            dataset,
            &column,
            dimensions,
            params.metric_type,
            ivf,
            None,
            std::sync::Arc::new(NoopIndexBuildProgress),
        )
        .await?;
        ivf.centroids = model.centroids.map(std::sync::Arc::new);
        crate::telemetry::index_model_trained(name, wanted, start.elapsed());
        // Training spent up to half the step's main work: the step encodes half as many rows.
        let budget = encode_rows(wanted, 0.5);
        (
            "train",
            Some(params),
            segments.iter().collect::<Vec<_>>(),
            budget,
        )
    } else {
        let mut stale = Vec::new();
        for segment in &segments {
            if segment.0.uuid == newest.uuid || segment.1.is_empty() {
                continue;
            }
            let other = dataset
                .open_vector_index(&column, &segment.0.uuid, &NoOpMetricsCollector)
                .await?;
            if other.ivf_model().centroids_array().map(|c| c.to_data())
                != model.ivf_model().centroids_array().map(|c| c.to_data())
            {
                stale.push(segment);
            }
        }
        let budget = encode_rows(current, 1.0);
        ("encode", None, stale, budget)
    };
    stale.retain(|(_, covered)| !covered.is_empty());
    let rows_of = |covered: &[u32]| covered.iter().map(|id| vectors[id]).sum::<u64>();
    if stale.is_empty() {
        // Neighbors in fragment order, packed by their vectors as Lance packs segments by their
        // rows, and merged directly, as they share the model: the first run of two or more.
        let mut order: Vec<_> = segments.iter().filter(|(_, c)| !c.is_empty()).collect();
        order.sort_by_key(|(_, covered)| covered[0]);
        let sizes: Vec<u64> = order.iter().map(|(_, covered)| rows_of(covered)).collect();
        let largest = sizes.iter().copied().max().unwrap_or(0);
        let others = sizes.iter().sum::<u64>() - largest;
        let run = if 2 * others >= largest || largest + others <= budget {
            largest + others
        } else {
            2 * others
        };
        let limit = copy_rows(config, dimensions).min(run).max(1);
        let mut runs: Vec<(Vec<usize>, u64)> = Vec::new();
        for (at, &size) in sizes.iter().enumerate() {
            match runs.last_mut() {
                Some((members, sum)) if *sum + size <= limit => {
                    members.push(at);
                    *sum += size;
                }
                _ => runs.push((vec![at], size)),
            }
        }
        let Some((members, _)) = runs.into_iter().find(|(members, _)| members.len() > 1) else {
            return Ok(("copy", 0));
        };
        let merge = OptimizeIndexMerge {
            plan_id: newest.uuid,
            read_version: dataset.version().version,
            group: 0,
            old_segments: members.iter().map(|&at| order[at].0.clone()).collect(),
            replaces: Vec::new(),
        };
        let Some(result) = merge.execute(dataset, &[]).await? else {
            return Ok(("copy", 0));
        };
        let rows = (members.iter().flat_map(|&at| &order[at].1))
            .map(|id| fragments[id])
            .sum();
        commit_optimize_indices(dataset, vec![result], &options).await?;
        return Ok(("copy", rows));
    }
    // The step that trained takes the smallest segment, the newest of them, which a later step
    // can copy into the run before it.
    if kind == "train" {
        stale = stale
            .into_iter()
            .rev()
            .min_by_key(|(_, covered)| rows_of(covered))
            .into_iter()
            .collect();
    }
    // Whole segments, oldest first, while they fit the step; of a larger first one, its first
    // fragments.
    // shortcut: a fragment is encoded whole. A compacted one holds at most what `compaction_fits`,
    // half of what a step encodes against the largest model, and a write's one at most
    // 50,000 rows (`write::MAX_ROWS`, within an encode step up to 1,024 dimensions); a wider
    // vector column, or a write of long lists of a multi-vector one, can make one step encode
    // more than its budget (#385).
    let (mut encode, mut replaces, mut rows) = (Vec::new(), Vec::new(), 0u64);
    let mut rest = None;
    for (segment, covered) in stale {
        let more = rows_of(covered);
        if rows + more <= budget {
            encode.extend(covered.iter().copied());
            replaces.push(segment.uuid);
            rows += more;
            continue;
        }
        if replaces.is_empty() {
            let mut taken = 0;
            for id in covered {
                if taken > 0 && rows + vectors[id] > budget {
                    break;
                }
                encode.push(*id);
                rows += vectors[id];
                taken += 1;
            }
            if taken == covered.len() {
                replaces.push(segment.uuid);
            } else {
                let mut left = segment.clone();
                left.fragment_bitmap = Some(covered[taken..].iter().copied().collect());
                rest = Some(left);
            }
        }
        break;
    }
    // A segment none of whose fragments is left answers for nothing: it goes with the step.
    replaces.extend(
        segments
            .iter()
            .filter(|(_, covered)| covered.is_empty())
            .map(|(segment, _)| segment.uuid),
    );
    encode.sort_unstable();
    let read_version = dataset.version().version;
    let mut result = if let Some(params) = trained {
        let segment = dataset
            .create_index_builder(&[column.as_str()], IndexType::Vector, &params)
            .name(name.to_owned())
            .replace(true)
            .fragments(encode)
            .execute_uncommitted()
            .await?;
        IndexSegmentResult {
            plan_id: segment.uuid,
            read_version,
            group: 0,
            segment,
            replaces: Vec::new(),
        }
    } else {
        let task = OptimizeIndexTask {
            plan_id: newest.uuid,
            read_version,
            group: 0,
            fragments: encode,
            reference: newest,
            old_segments: Vec::new(),
            num_indices_to_merge: Some(0),
            enable_partition_rebalancing: false,
            retrain: false,
        };
        let Some(result) = task.execute(dataset).await? else {
            return Ok((kind, 0));
        };
        result
    };
    result.replaces = replaces;
    // The segment with the rest of its fragments comes first, so that the encoded one stays the
    // newest: the one the next write is encoded against.
    let mut results = Vec::new();
    if let Some(left) = rest {
        results.push(IndexSegmentResult {
            plan_id: result.plan_id,
            read_version: result.read_version,
            group: result.group,
            replaces: vec![left.uuid],
            segment: left,
        });
    }
    results.push(result);
    commit_optimize_indices(dataset, results, &options).await?;
    Ok((kind, rows))
}

async fn merge_step(
    config: &Config,
    lease: &LeaseGuard,
    mut dataset: Dataset,
    head: ServingHead,
    name: String,
) -> Result<Option<(&'static str, u64)>> {
    let before = dataset.version().version;
    let mut work = lineage(lease, &head);
    let mut options = OptimizeOptions::merge(usize::MAX);
    options.index_names = Some(vec![name.clone()]);
    options.retrain = false;
    let rows = if vector_column(config, &name).is_some() {
        commit::native_step(
            lease,
            Box::pin(vector_step(config, &mut dataset, &name, options)),
            WriterError::IndexMergeFailed,
        )
        .await?
    } else if is_text(&dataset, &name)
        .await
        .map_err(|_| WriterError::IndexMergeFailed)?
    {
        commit::native_step(
            lease,
            Box::pin(text_step(config, &mut dataset, &name, options)),
            WriterError::IndexMergeFailed,
        )
        .await?
    } else {
        // shortcut: an index of any other kind merges all its segments in one step, which took at
        // most 28 s at 3,000,000 rows (#377); `merge_tier` bounds it, too, when one needs that.
        commit::native_step(
            lease,
            dataset.optimize_indices(&options),
            WriterError::IndexMergeFailed,
        )
        .await?;
        ("merge", dataset.count_rows(None).await? as u64)
    };
    commit::record_transaction(&dataset, &mut work, before).await?;
    if dataset.version().version == before {
        return Ok(None);
    }
    publish(config, lease, &dataset, head, work, false, false, None).await?;
    Ok(Some(rows))
}

/// Document roots that one purge step rewrites at most; a step that runs out of time
/// halves them for the rest of the run.
const PURGE_ROOTS: usize = 256;

/// Remove unreadable chunks; wholly unreadable content becomes a row-local state marker.
/// A later grant requires content refetch; a stale content envelope keeps the marker.
/// The denied documents of the first source that has any, at most `most` of them in
/// scan order, are purged in one write and one publication of `dataset`, the version
/// `head` serves.
async fn purge_denied(
    config: &Config,
    lease: &LeaseGuard,
    head: &ServingHead,
    dataset: &mut Dataset,
    most: usize,
) -> Result<bool> {
    for source in &config.sources {
        let filter = if source.permissions == fyrr_core::config::PermissionsMode::Fixed {
            if !source.readers.is_empty() {
                continue;
            }
            format!("source_id = {}", fyrr_reader::storage::sql(&source.id))
        } else {
            format!(
                "source_id = {} AND empty(readers)",
                fyrr_reader::storage::sql(&source.id)
            )
        };
        let roots = denied_roots(dataset, &filter, most).await?;
        if roots.is_empty() {
            continue;
        }
        let mut steps = apply::Steps::default();
        for root in &roots {
            purged(config, dataset, source, root, &mut steps).await?;
        }
        let output = steps.finish(config).await?;
        let filter = apply::keys_filter(&source.id, &roots);
        let mut work = lineage(lease, head);
        commit::apply_staged(config, dataset, lease, &mut work, vec![filter], output).await?;
        // Purged roots may hold every row that a vector index answers for, as a write's
        // deletes may: that is encoded first, as a write does, or the append trains anew.
        encode_uncovered(config, lease, dataset, &mut work).await?;
        let before = dataset.version().version;
        crate::commit::native_step(
            lease,
            dataset.optimize_indices(&OptimizeOptions::append()),
            WriterError::IndexBuildFailed,
        )
        .await?;
        commit::record_transaction(dataset, &mut work, before).await?;
        publish(
            config,
            lease,
            dataset,
            head.clone(),
            work,
            true,
            false,
            None,
        )
        .await?;
        return Ok(true);
    }
    Ok(false)
}

/// The first `most` distinct roots of the rows that `filter` selects, in scan order.
async fn denied_roots(dataset: &Dataset, filter: &str, most: usize) -> Result<Vec<String>> {
    let mut scan = dataset.scan();
    scan.project(&["root_id"])
        .map_err(|_| WriterError::ChangedRowsInvalid)?
        .filter(filter)
        .map_err(|_| WriterError::ChangedRowsInvalid)?;
    let mut stream = scan
        .try_into_stream()
        .await
        .map_err(|_| WriterError::ChangedRowScanFailed)?;
    let (mut roots, mut seen) = (Vec::new(), BTreeSet::new());
    while roots.len() < most
        && let Some(rows) = stream
            .try_next()
            .await
            .map_err(|_| WriterError::ChangedRowScanFailed)?
    {
        for root in apply::strings(&rows, "root_id")?.iter().flatten() {
            if roots.len() < most && seen.insert(root.to_owned()) {
                roots.push(root.to_owned());
            }
        }
    }
    Ok(roots)
}

/// What is left of the document `root`, added to `steps`: its readable rows, or its
/// state marker.
async fn purged(
    config: &Config,
    dataset: &Dataset,
    source: &fyrr_core::config::SourceConfig,
    root: &String,
    steps: &mut apply::Steps,
) -> Result<()> {
    let mut scan = dataset.scan();
    scan.filter(&apply::keys_filter(&source.id, std::slice::from_ref(root)))
        .map_err(|_| WriterError::ChangedRowsInvalid)?;
    let mut stream = apply::in_steps(&mut scan)
        .try_into_stream()
        .await
        .map_err(|_| WriterError::ChangedRowScanFailed)?;
    let (mut state, mut readable) = (None, false);
    while let Some(rows) = stream
        .try_next()
        .await
        .map_err(|_| WriterError::ChangedRowScanFailed)?
    {
        // The first row of a run of readable rows.
        let mut run = None;
        for row in 0..rows.num_rows() {
            if state.is_none() {
                state = Some(apply::state(&rows, row)?);
            }
            // A partial section revoke retains admitted chunks and their canonical state.
            let admitted = source.permissions != fyrr_core::config::PermissionsMode::Fixed
                && apply::has_readers(&rows, row)?;
            readable |= admitted;
            match (admitted, run) {
                (true, None) => run = Some(row),
                (false, Some(start)) => {
                    steps.push(config, rows.slice(start, row - start)).await?;
                    run = None;
                }
                _ => {}
            }
        }
        if let Some(start) = run {
            steps
                .push(config, rows.slice(start, rows.num_rows() - start))
                .await?;
        }
    }
    if !readable {
        let mut state = state.ok_or(WriterError::ChangedRowsInvalid)?;
        state.content_purged = true;
        let marker = apply::marker_row(
            config.embedding.dimensions,
            config.namespace.settings.dense_element,
            &source.id,
            root,
            &state,
        )?;
        steps.push(config, marker).await?;
    }
    Ok(())
}

/// Keep the publication window and, independently, the grace after retirement; with `oldest`
/// also what is past them back to that version.
pub(crate) async fn retained(
    config: &Config,
    head: &ServingHead,
    oldest: Option<u64>,
) -> Result<Vec<ContentManifest>> {
    let (store, root) = namespace_store(config)?;
    let mut chain = fyrr_reader::storage::manifest_chain(
        store,
        root,
        head.content.as_ref().map(|p| p.manifest.clone()),
    );
    let mut retired: Option<chrono::DateTime<Utc>> = None;
    let mut keep = Vec::new();
    while let Some(manifest) = chain.try_next().await? {
        if past_retention(
            config,
            oldest,
            retired,
            manifest.lance_version,
            manifest.committed_at,
        ) {
            break;
        }
        retired = Some(manifest.committed_at);
        keep.push(manifest);
    }
    Ok(keep)
}

/// Whether [`retained`] ends before the manifest of `lance_version` committed at
/// `committed_at`, retired at `retired` by the one after it.
fn past_retention(
    config: &Config,
    oldest: Option<u64>,
    retired: Option<chrono::DateTime<Utc>>,
    lance_version: u64,
    committed_at: chrono::DateTime<Utc>,
) -> bool {
    oldest.is_none_or(|oldest| lance_version < oldest)
        && retired.is_some_and(|at| {
            age(at).is_some_and(|age| age >= VERSION_GRACE)
                && age(committed_at)
                    .is_some_and(|age| age >= config.writer.purge_window.as_duration())
        })
}

/// [`retained`], of each manifest what maintenance reads, read only where `chain` does
/// not have it: the walk follows the links from `head` to the cut, which it reads first,
/// as [`fyrr_reader::storage::manifest_chain`] does.
async fn retained_kept(
    config: &Config,
    head: &ServingHead,
    oldest: Option<u64>,
    chain: &mut Chain,
) -> Result<Vec<Arc<Kept>>> {
    let Some(pointer) = head.content.as_ref() else {
        return Ok(Vec::new());
    };
    let (store, root) = namespace_store(config)?;
    let cut = fyrr_reader::storage::history_cut(store.as_ref(), &root).await?;
    let mut next = Some(pointer.manifest.clone());
    let (mut newer, mut retired, mut keep) = (None, None, Vec::new());
    while let Some(path) = next.take() {
        let held = manifest_id(&path)
            .and_then(|id| chain.read.get(id))
            .cloned();
        let kept = match held {
            Some(kept) => kept,
            None => {
                let manifest = if newer.is_none() {
                    fyrr_reader::storage::read_manifest(store.as_ref(), &root, &path).await?
                } else {
                    let older = fyrr_reader::storage::read_older_manifest(
                        store.as_ref(),
                        &root,
                        &path,
                        cut.as_ref(),
                    );
                    match older.await? {
                        Some(manifest) => manifest,
                        None => break,
                    }
                };
                chain.insert(&path, manifest)
            }
        };
        if newer.is_some_and(|sequence| kept.sequence >= sequence) {
            return Err(WriterError::PublicationInvalid);
        }
        newer = Some(kept.sequence);
        if past_retention(
            config,
            oldest,
            retired,
            kept.lance_version,
            kept.committed_at,
        ) {
            break;
        }
        retired = Some(kept.committed_at);
        if cut.as_ref() != Some(&kept.publication_id) {
            next =
                (kept.previous_publication_id.as_ref()).map(|id| format!("publications/{id}.json"));
        }
        keep.push(kept);
    }
    Ok(keep)
}

/// The publication ID that the manifest at `path` is stored under.
fn manifest_id(path: &str) -> Option<&str> {
    path.strip_prefix("publications/")?.strip_suffix(".json")
}

/// Walk the whole chain, so a manifest missing before the cut, or one of a newer
/// minor, is found before anything is deleted: cleanup reads the served manifest only.
/// Whether it came to the end: the walk of a long chain goes on in the next turn.
async fn verify_history(
    config: &Config,
    head: &ServingHead,
    run: &mut Run,
    turn: &mut Boundaries<'_>,
) -> Result<bool> {
    let (store, root) = namespace_store(config)?;
    let first = head.content.as_ref().map(|p| p.manifest.clone());
    let first = run.history.clone().or(first);
    let mut chain = fyrr_reader::storage::manifest_chain(store, root, first.clone());
    // Where the next manifest of the walk is read.
    let mut at = first;
    let mut read = 0;
    let walk = async {
        loop {
            let manifest = match chain.try_next().await {
                Ok(Some(manifest)) => manifest,
                Ok(None) => return Ok(true),
                // Another process cut the history before the manifest that this walk came to:
                // it begins again, and finds what is really lost.
                Err(_) if read == 0 && run.history.take().is_some() => return Ok(false),
                Err(error) => return Err(error.into()),
            };
            crate::lease::rewritten::<ContentManifest>(manifest.schema_version)?;
            run.history = Some(format!("publications/{}.json", manifest.publication_id));
            let previous = (manifest.previous_publication_id.as_ref())
                .map(|id| format!("publications/{id}.json"));
            let path = std::mem::replace(&mut at, previous);
            run.chain
                .insert(path.as_deref().unwrap_or_default(), manifest);
            read += 1;
            // The first one is the last one of the turn before.
            if read > 1 && turn.waited_for() {
                return Ok(false);
            }
        }
    };
    match within_step(config, walk).await {
        Err(WriterError::MaintenanceStepDeadline) if read > 1 => Ok(false),
        walked => walked,
    }
}

/// Delete the publication manifests that are not retained, and the policy and
/// identity generations older than any a retained manifest or the head names. The
/// oldest retained manifest is recorded as the cut first: the walks of the chain end
/// there, and a manifest missing anywhere else is a lost one. What is deleted is
/// history no restore or receipt reaches. Like the other steps, the pass is
/// bounded by `step_max_duration`, listing included, meets the revocation
/// boundary every 64 deletes and ends when the head publishes; what it leaves,
/// the next `writer maintain` removes. Before it deletes from a page of a listing it reads
/// the head in storage: it deletes nothing more once that names another holder, and never
/// the manifest it names (#884).
async fn superseded_history(
    config: &Config,
    lease: &LeaseGuard,
    log_read: &mut commit::Read,
    head: &ServingHead,
    kept: &[Arc<Kept>],
) -> Result<usize> {
    let start = std::time::Instant::now();
    within_step(config, async {
        if head.content.is_none() || kept.is_empty() {
            return Ok(0);
        }
        let mut named: BTreeSet<_> = kept
            .iter()
            .map(|manifest| format!("publications/{}.json", manifest.publication_id))
            .collect();
        // Record the cut before anything goes: a crash leaves older manifests
        // that the next pass deletes, never a chain with a hole.
        if let Some(oldest) = kept.last()
            && oldest.previous_publication_id.is_some()
        {
            let (store, root) = namespace_store(config)?;
            let path = root.join(HISTORY_CUT_OBJECT);
            // Read with its version: the write replaces exactly this cut, so a
            // writer that lost the lease cannot move a newer one back.
            let (current, mode) = match store.get(&path).await {
                Ok(object) => {
                    let version = crate::lease::version_of(&object.meta);
                    let bytes = object
                        .bytes()
                        .await
                        .map_err(|_| WriterError::StorageUnavailable)?;
                    let cut: HistoryCut = fyrr_reader::storage::parse_stored(
                        &bytes,
                        fyrr_reader::storage::StorageError::PublicationInvalid,
                    )?;
                    (Some(cut), PutMode::Update(version))
                }
                Err(object_store::Error::NotFound { .. }) => (None, PutMode::Create),
                Err(_) => return Err(WriterError::StorageUnavailable),
            };
            // The cut only moves forward; a pass that knows less deletes nothing.
            if current
                .as_ref()
                .is_some_and(|cut| cut.sequence > oldest.sequence)
            {
                return Ok(0);
            }
            if current.as_ref().map(|cut| &cut.publication_id) != Some(&oldest.publication_id) {
                let cut = HistoryCut {
                    schema_version: <HistoryCut as Contract>::VERSION,
                    namespace: config.namespace.name.as_str().to_owned(),
                    publication_id: oldest.publication_id.clone(),
                    sequence: oldest.sequence,
                };
                lease.head().await?;
                match crate::lease::cas_put(store.as_ref(), &path, &cut, mode).await {
                    Ok(_) => {}
                    // Another writer moved the cut: delete nothing from here.
                    Err(
                        object_store::Error::Precondition { .. }
                        | object_store::Error::AlreadyExists { .. },
                    ) => return Ok(0),
                    Err(_) => return Err(WriterError::StorageUnavailable),
                }
            }
        }
        // A policy or identity generation is named by the head and by each
        // retained manifest, and generations only grow along the head. Only
        // one below the oldest generation they name is deleted; higher ones,
        // orphans of a failed publication included, stay until the head passes
        // them. A reader that loaded an older head-only generation (a
        // directory pull, a retire, the read-only switch publish no manifest)
        // can read it gone once and fails closed with `StorageUnavailable`; a
        // fresh head fixes that.
        let policy_floor = kept
            .iter()
            .map(|manifest| manifest.policy.generation)
            .fold(head.policy.generation, u64::min);
        let identity_floor = kept
            .iter()
            .map(|manifest| manifest.identity.generation)
            .fold(head.identity.generation, u64::min);
        let (store, root, durability) = fyrr_reader::storage::cleanup_namespace_store(config)?;
        // The object a pointer names is kept whatever its key says: the
        // contract does not make the key the canonical name of the generation.
        // The key is the one the reader resolves, `//` and all.
        named.extend(
            kept.iter()
                .flat_map(|manifest| [&manifest.policy, &manifest.identity])
                .chain([&head.policy, &head.identity])
                .map(|pointer| {
                    fyrr_reader::storage::relative_path(
                        &Path::from(format!("{root}/{}", pointer.object)),
                        &root,
                    )
                }),
        );
        // What a listing has answered so far at a time (an S3 page, of up to 1,000 keys), the
        // head is read in storage before anything of it goes: a holder that took the lease since
        // this run's last check, with a clock ahead of this run's, has written its head by
        // then, and the deletion stops. A slow page holds up only what it lists.
        let mut deleted = 0;
        'prefixes: for (prefix, floor) in [
            ("publications", None),
            ("policy", Some(policy_floor)),
            ("identity", Some(identity_floor)),
        ] {
            let superseded = |object: &object_store::ObjectMeta, named: &BTreeSet<String>| {
                let relative = fyrr_reader::storage::relative_path(&object.location, &root);
                !named.contains(&relative)
                    && floor.is_none_or(|floor| {
                        matches!(generation_of(&relative, prefix), Some((None, g)) if g < floor)
                    })
            };
            let mut pages = std::pin::pin!(
                store
                    .list(Some(&root.clone().join(prefix)))
                    .map_err(WriterError::from)
                    .try_ready_chunks(LISTING_PAGE)
            );
            while let Some(page) = pages.try_next().await.map_err(|error| error.1)? {
                if !page.iter().any(|object| superseded(object, &named)) {
                    continue;
                }
                let stored = lease.held_in_storage().await?;
                named.extend(stored.content.map(|pointer| pointer.manifest));
                let objects: Vec<_> = page
                    .iter()
                    .filter(|object| superseded(object, &named))
                    .map(|object| Ok(object.location.clone()))
                    .collect();
                if !delete_each(
                    config,
                    lease,
                    log_read,
                    head,
                    &store,
                    start,
                    futures::stream::iter(objects),
                    &mut deleted,
                )
                .await?
                {
                    break 'prefixes;
                }
            }
        }
        durability.finish().await?;
        Ok(deleted)
    })
    .await
}

/// Deletes `objects` within the step that began at `start`, and counts them in
/// `deleted`; false once the head published, since `objects` are superseded by
/// what the publication of `head` names.
#[allow(clippy::too_many_arguments)]
async fn delete_each(
    config: &Config,
    lease: &LeaseGuard,
    log_read: &mut commit::Read,
    head: &ServingHead,
    store: &dyn ObjectStore,
    start: std::time::Instant,
    objects: impl Stream<Item = Result<Path>>,
    deleted: &mut usize,
) -> Result<bool> {
    let served = |head: &ServingHead| head.content.as_ref().map(|p| p.publication_id.clone());
    let mut objects = std::pin::pin!(objects);
    while let Some(object) = objects.try_next().await? {
        if start.elapsed() >= config.writer.maintenance.step_max_duration.as_duration() {
            break;
        }
        let current = if deleted.is_multiple_of(64) {
            boundary(config, lease, log_read).await?
        } else {
            lease.head().await?
        };
        if served(&current) != served(head) {
            return Ok(false);
        }
        match store.delete(&object).await {
            Ok(()) => *deleted += 1,
            Err(object_store::Error::NotFound { .. }) => {}
            Err(_) => return Err(WriterError::StorageUnavailable),
        }
    }
    Ok(true)
}

/// The keys of the `grants/`, `directory/` and `members/` objects that nothing
/// names any more but, for a members part, an envelope of the log. They are read
/// through the identity of the head that the reader loaded, so what a head of the
/// last `VERSION_GRACE` names is kept: that of `heads`, the one this run began with
/// and the one it has now, and of the retained publications that are newer than
/// the grace. If the run began with a newer head, so is what the newest older
/// publication names, and what is written since, under its epoch or a later one.
/// An older object that they do not name is never named again: a holder of the
/// namespace lease names what it wrote itself or what the identity already names.
/// A worker's part is named first by an envelope that its cursor confirms, which no
/// worker does whose epoch the cursor has left.
async fn superseded_inputs(
    config: &Config,
    lease: &LeaseGuard,
    heads: &[&ServingHead; 2],
    kept: &[Arc<Kept>],
) -> Result<Vec<String>> {
    let old = |at| age(at).is_some_and(|age| age >= VERSION_GRACE);
    let at = kept.iter().position(|m| old(m.committed_at));
    let [began, _] = heads;
    let (epoch, recent, older) = match at {
        _ if old(began.updated_at)
            && at.is_none_or(|at| kept[at].committed_at <= began.updated_at) =>
        {
            let recent = &kept[..at.unwrap_or(kept.len())];
            (lease.holder().epoch, recent, None)
        }
        Some(at) => (kept[at].epoch, &kept[..at], Some(&kept[at].identity)),
        None => return Ok(Vec::new()),
    };
    let (store, root) = namespace_store(config)?;
    let key = |path: &Path| fyrr_reader::storage::relative_path(path, &root);
    let mut superseded = Vec::new();
    let mut parts = BTreeMap::<_, Vec<_>>::new();
    for prefix in ["grants", "directory", "members"] {
        let mut listing = store.list(Some(&root.clone().join(prefix)));
        while let Some(object) = listing.try_next().await? {
            let key = key(&object.location);
            match (prefix, generation_of(&key, prefix)) {
                ("members", Some((Some(source), of))) => {
                    parts.entry(source.to_owned()).or_default().push((of, key));
                }
                (_, Some((None, of))) | ("directory", Some((Some("state"), of))) if of < epoch => {
                    superseded.push(key);
                }
                _ => {}
            }
        }
    }
    if superseded.is_empty() && parts.is_empty() {
        return Ok(superseded);
    }
    let states = superseded
        .iter()
        .any(|key| key.starts_with("directory/state-"));
    let identities: BTreeMap<_, _> = recent
        .iter()
        .map(|manifest| &manifest.identity)
        .chain(heads.map(|head| &head.identity))
        .map(|pointer| (&pointer.object, pointer))
        .collect();
    // Last, so that what the others name as well is read for them.
    let older = older.filter(|pointer| !identities.contains_key(&pointer.object));
    let pointers = identities.into_values().map(|pointer| (pointer, false));
    let mut named = BTreeSet::new();
    for (pointer, older) in pointers.chain(older.map(|pointer| (pointer, true))) {
        let identity: std::sync::Arc<IdentityArtifact> = fyrr_reader::storage::artifact(
            config,
            store.as_ref(),
            &root,
            &began.incarnation,
            pointer,
        )
        .await?;
        for input in crate::membership::inputs(&identity)? {
            let path = Path::from(format!("{root}/{}", input.object));
            if named.insert(key(&path)) && states && input.kind == IdentityInputKind::Directory {
                let read = crate::secrets::read(
                    config,
                    store.as_ref(),
                    &path,
                    crate::secrets::DIRECTORY_READ_MAX,
                )
                .await;
                // An earlier pass deleted the snapshot, as no head of its grace named
                // it, and ended before the state, which then nothing else names.
                let gone = async || {
                    let head = store.head(&path).await;
                    matches!(head, Err(object_store::Error::NotFound { .. }))
                };
                if older && read.is_err() && gone().await {
                    continue;
                }
                let snapshot: DirectorySnapshot = read?;
                named.extend(
                    snapshot
                        .state
                        .map(|state| key(&Path::from(format!("{root}/{}", state.object)))),
                );
            }
        }
    }
    superseded.retain(|key| !named.contains(key));
    for (source, mut parts) in parts {
        parts.retain(|(_, key)| !named.contains(key));
        if parts.is_empty() {
            continue;
        }
        let cursor = crate::sync_lease::CursorLease::peek(config, &source, SyncKind::Members);
        let epoch = match cursor.await {
            Ok(Some(cursor)) => cursor.lease.map_or(0, |lease| lease.epoch),
            // Nothing of a retired source is named again.
            Ok(None) if crate::source::retired(config, &source).await? => u64::MAX,
            // A lost cursor starts again at an epoch that may be older than a part.
            Ok(None) | Err(WriterError::CursorInvalid) => 0,
            Err(error) => return Err(error),
        };
        superseded.extend(
            parts
                .into_iter()
                .filter(|(part, _)| *part < epoch)
                .map(|(_, key)| key),
        );
    }
    Ok(superseded)
}

/// Deletes the identity inputs at `keys` in one step, as `superseded_history`
/// deletes what precedes the window.
async fn delete_inputs(
    config: &Config,
    lease: &LeaseGuard,
    log_read: &mut commit::Read,
    head: &ServingHead,
    keys: Vec<String>,
) -> Result<usize> {
    let start = std::time::Instant::now();
    within_step(config, async {
        let (store, root, durability) = fyrr_reader::storage::cleanup_namespace_store(config)?;
        let objects =
            futures::stream::iter(keys).map(|key| Ok(Path::from(format!("{root}/{key}"))));
        let mut deleted = 0;
        delete_each(
            config,
            lease,
            log_read,
            head,
            &store,
            start,
            objects,
            &mut deleted,
        )
        .await?;
        durability.finish().await?;
        Ok(deleted)
    })
    .await
}

/// The generation or epoch of an object whose key is exactly what the writer
/// gives one, `<prefix>/<number>-<64 hex digits>.json`, with the name before the
/// number, if there is one (`<name>-<number>-<64 hex digits>.json`); any other key
/// has none, and is kept.
fn generation_of<'a>(relative: &'a str, prefix: &str) -> Option<(Option<&'a str>, u64)> {
    let name = relative.strip_prefix(prefix)?.strip_prefix('/')?;
    let (name, digest) = name.strip_suffix(".json")?.rsplit_once('-')?;
    let (name, generation) = match name.rsplit_once('-') {
        Some((name, generation)) => (Some(name), generation),
        None => (None, name),
    };
    let number: u64 = generation.parse().ok()?;
    (number.to_string() == generation
        && digest.len() == 64
        && digest
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)))
    .then_some((name, number))
}

#[cfg(test)]
mod generation_key_tests {
    use super::generation_of;

    #[test]
    fn only_the_writers_own_key_has_a_generation() {
        let hex = "0123456789abcdef".repeat(4);
        assert_eq!(
            generation_of(&format!("policy/9-{hex}.json"), "policy"),
            Some((None, 9))
        );
        for (name, scope) in [("a-1-9", "a-1"), ("7-9", "7"), ("-9", "")] {
            assert_eq!(
                generation_of(&format!("members/{name}-{hex}.json"), "members"),
                Some((Some(scope), 9))
            );
        }
        for key in [
            "policy/1-backup.json".to_owned(),
            format!("policy/09-{hex}.json"),
            format!("policy/{hex}.json"),
            format!("policy/+9-{hex}.json"),
            format!("policy/9-{}.json", hex.to_uppercase()),
            format!("policy/9-{hex}.bak"),
            format!("policy/inputs/9-{hex}.json"),
            format!("identity/9-{hex}.json"),
        ] {
            assert_eq!(generation_of(&key, "policy"), None, "{key}");
        }
    }
}

async fn cleanup_versions(
    config: &Config,
    lease: &LeaseGuard,
    log_read: &mut commit::Read,
    head: &ServingHead,
    kept: &[Arc<Kept>],
) -> Result<(usize, usize, usize, bool)> {
    if head.content.is_none() {
        return Ok((0, 0, 0, true));
    }
    let dataset = pinned(config, head).await?;
    let versions: BTreeSet<_> = kept.iter().map(|m| m.lance_version).collect();
    let oldest = *versions
        .first()
        .ok_or(WriterError::PublicationUnavailable)?;
    let policy = CleanupPolicy {
        before_version: Some(oldest),
        delete_unverified: false,
        ..Default::default()
    };
    // Native cleanup doesn't know prepared envelopes. Filter its candidates under
    // the namespace lease; protect every fragment of what no publication took.
    let (store, root, durability) = fyrr_reader::storage::cleanup_namespace_store(config)?;
    let mut objects = commit::envelope_objects(config).await?;
    let taken = commit::taken(config, head).await?;
    // One whose name states a taken ID is not read, as the committer does not read it.
    objects.retain(|object| {
        !commit::envelope_id_of(&object.location).is_some_and(|id| taken.contains(id))
    });
    // Of each envelope, the files it names, kept as it is read.
    let (named, _) =
        commit::read_envelopes_with(config, &objects, |_, envelope| match envelope.payload {
            EnvelopePayload::Content(payload) if !taken.contains(&envelope.envelope_id) => {
                (payload.fragments.into_iter())
                    .flat_map(|fragment| fragment.files)
                    .map(|file| file.path)
                    .collect()
            }
            _ => Vec::new(),
        })
        .await?;
    let protected: BTreeSet<_> = named.into_iter().flatten().collect();
    let plan = dataset
        .cleanup(policy)
        .with_max_candidate_files(100_000)
        .explain()
        .await
        .map_err(|_| WriterError::VersionCleanupFailed)?;
    if !plan.referenced_branches.is_empty() {
        return Err(WriterError::CleanupBranchUnavailable);
    }
    let dataset_root = root.join("dataset.lance");
    let start = std::time::Instant::now();
    // The plan lists at most 100,000 files; a full list may be a cut one.
    let listed_all = plan.candidate_files.len() < 100_000;
    let mut removed = 0;
    let mut protected_count = 0;
    let mut unverified_protected = 0;
    let mut candidates = Vec::new();
    for candidate in plan.candidate_files {
        // The staging file of an upload to local storage (`name#digits`), which no
        // object path reaches: `local_staging` alone removes it.
        let staging = candidate.path.rsplit_once('#');
        if staging.is_some_and(|(_, digits)| digits.bytes().all(|byte| byte.is_ascii_digit())) {
            continue;
        }
        let path = Path::from(candidate.path);
        let relative = path.prefix_match(&dataset_root).map_or_else(
            || path.to_string(),
            |p| {
                p.map(|p| p.as_ref().to_owned())
                    .collect::<Vec<_>>()
                    .join("/")
            },
        );
        if protected.contains(&relative) {
            protected_count += 1;
            unverified_protected += usize::from(candidate.unverified);
            continue;
        }
        candidates.push(relative);
    }
    let deletion_store = store.as_ref();
    for chunk in candidates.chunks(crate::io::CONCURRENCY) {
        let remaining =
            crate::narrow_usize(fyrr_reader::storage::group_max_rows()).saturating_sub(removed);
        if remaining == 0
            || start.elapsed() >= config.writer.maintenance.step_max_duration.as_duration()
        {
            break;
        }
        // Keep the 64-delete revocation boundary and the row/time budgets.
        let current = if removed % 64 == 0 {
            boundary(config, lease, log_read).await?
        } else {
            lease.head().await?
        };
        if current.content.as_ref().map(|p| p.lance_version) != Some(plan.read_version) {
            break;
        }
        let dataset_root = &dataset_root;
        let read_version = plan.read_version;
        let results = crate::io::bounded(
            &chunk[..chunk.len().min(remaining)],
            |relative| async move {
                let current = lease.head().await?;
                if current.content.as_ref().map(|p| p.lance_version) != Some(read_version) {
                    return Ok(false);
                }
                deletion_store
                    .delete(&Path::from(format!("{dataset_root}/{relative}")))
                    .await?;
                Ok(true)
            },
        )
        .await?;
        let changed = results.iter().any(|deleted| !deleted);
        removed += results.into_iter().filter(|deleted| *deleted).count();
        if changed {
            break;
        }
    }
    durability.finish().await?;
    // Complete: nothing the plan found remains, protected files aside.
    Ok((
        removed,
        protected_count,
        unverified_protected,
        listed_all && removed == candidates.len(),
    ))
}

/// Explicit full-content scan; ordinary commits still verify only changed rows.
pub async fn verify(config: &Config) -> Result<serde_json::Value> {
    let head = fyrr_reader::storage::optional_head(config)
        .await?
        .ok_or(WriterError::NamespaceUnavailable)?;
    let (store, root) = namespace_store(config)?;
    let manifest: ContentManifest = read_contract(
        store.as_ref(),
        &Path::from(format!(
            "{root}/{}",
            head.content
                .as_ref()
                .ok_or(WriterError::PublicationUnavailable)?
                .manifest
        )),
    )
    .await?;
    // The same check as the reader's: the publication matches the namespace's settings.
    let policy: std::sync::Arc<PolicyArtifact> = fyrr_reader::storage::artifact(
        config,
        store.as_ref(),
        &root,
        &head.incarnation,
        &head.policy,
    )
    .await?;
    if !manifest.built_with(&policy.settings) {
        return Err(WriterError::IncompatibleIndex);
    }
    let dataset = pinned(config, &head).await?;
    let mut stream = dataset
        .scan()
        .try_into_stream()
        .await
        .map_err(|_| WriterError::VerificationFailed)?;
    let mut keys = BTreeSet::new();
    let mut states = BTreeMap::new();
    let mut rows = 0u64;
    while let Some(batch) = stream
        .try_next()
        .await
        .map_err(|_| WriterError::VerificationFailed)?
    {
        for row in 0..batch.num_rows() {
            let source = apply::strings(&batch, "source_id")?.value(row);
            let root = apply::strings(&batch, "root_id")?.value(row);
            let record = apply::strings(&batch, "record_id")?.value(row);
            if !keys.insert((source.to_owned(), root.to_owned(), record.to_owned())) {
                return Err(WriterError::DuplicateChangedRows);
            }
            if !apply::valid_vector(&batch, row, config.embedding.dimensions)? {
                return Err(WriterError::ChangedRowsInvalid);
            }
            let state = apply::state(&batch, row)?;
            let key = (source.to_owned(), root.to_owned());
            if states.get(&key).is_some_and(|old| old != &state) {
                return Err(WriterError::DocumentStateInvalid);
            }
            states.insert(key, state.clone());
            if source.starts_with("__fyrr_state_") {
                if apply::has_readers(&batch, row)?
                    || !apply::strings(&batch, "searchable_text")?
                        .value(row)
                        .is_empty()
                {
                    return Err(WriterError::TombstoneInvalid);
                }
            } else if state.deleted
                || state.content_purged
                || state.revision.as_deref()
                    != Some(apply::strings(&batch, "source_revision")?.value(row))
                || apply::strings(&batch, "searchable_text")?
                    .value(row)
                    .is_empty()
            {
                return Err(WriterError::ChangedRowsInvalid);
            }
            rows += 1;
        }
    }
    // Use the production reader's native index-kind and coverage verification.
    fyrr_reader::search::verify_indices(&dataset, &manifest, config)
        .await
        .map_err(WriterError::from)?;
    Ok(serde_json::json!({"verified":true,"lance_version":dataset.version().version,"rows":rows}))
}

/// A bounded, conservative warning, with no source/document identifiers or counts.
pub(crate) async fn purge_warnings(
    config: &Config,
    head: &ServingHead,
    served: Option<&ContentManifest>,
) -> Result<Vec<&'static str>> {
    let check = async {
        let Some(current) = served else {
            return Ok(false);
        };
        let (store, root) = namespace_store(config)?;
        let threshold = config
            .writer
            .purge_window
            .as_duration()
            .saturating_sub(VERSION_GRACE);
        let old = |at: chrono::DateTime<Utc>| age(at).is_some_and(|age| age >= threshold);
        if old(current
            .maintenance_completed_at
            .unwrap_or(current.committed_at))
        {
            return Ok(true);
        }
        let dataset = pinned(config, head).await?;
        // `empty`, not `array_length`: Lance reads the lengths of a list by a path
        // of its own, which opens every data file once more.
        let rows = dataset
            .scan()
            .project(&["metadata_json", "source_revision"])?
            // `starts_with`, not `LIKE`, whose `_` would match any character.
            .filter(&format!(
                "empty(readers) AND NOT starts_with(source_id, '{}')",
                fyrr_core::connector::STATE_SOURCE_PREFIX
            ))?
            .limit(Some(64), None)?
            .try_into_batch()
            .await?;
        if rows.num_rows() == 64 {
            return Ok(true);
        }
        let revoked_at: BTreeSet<_> = (0..rows.num_rows())
            .map(|row| apply::state(&rows, row).map(|s| s.publication_sequence))
            .collect::<Result<_, _>>()?;
        let mut probes = 0;
        let files: BTreeSet<_> = current.files.iter().map(|f| f.path.clone()).collect();
        let cut = fyrr_reader::storage::history_cut(store.as_ref(), &root).await?;
        let mut previous = if cut.as_ref() == Some(&current.publication_id) {
            None
        } else {
            current.previous_publication_id.clone()
        };
        for _ in 0..64 {
            let Some(id) = previous else {
                return Ok(false);
            };
            // A maintenance that cut the history meanwhile ends the walk.
            let older = fyrr_reader::storage::read_older_manifest(
                store.as_ref(),
                &root,
                &format!("publications/{id}.json"),
                cut.as_ref(),
            )
            .await;
            let manifest = match older {
                Ok(Some(manifest)) => manifest,
                Ok(None) => return Ok(false),
                // What a lost manifest kept is not known.
                Err(fyrr_reader::storage::StorageError::PublicationInvalid) => return Ok(true),
                Err(error) => return Err(error.into()),
            };
            if old(manifest.committed_at) {
                if revoked_at.contains(&manifest.sequence) {
                    return Ok(true);
                }
                // Old payloads retained for restore also need to be removed before
                // the deadline. Check existence, never count their rows or files.
                for file in manifest.files.iter().filter(|f| !files.contains(&f.path)) {
                    if probes == 64 {
                        return Ok(true);
                    }
                    probes += 1;
                    match store
                        .head(&Path::from(format!("{root}/dataset.lance/{}", file.path)))
                        .await
                    {
                        Ok(_) => return Ok(true),
                        Err(object_store::Error::NotFound { .. }) => {}
                        Err(_) => return Err(WriterError::StorageUnavailable),
                    }
                }
            }
            // Maintenance deleted the history before the cut.
            previous = if cut.as_ref() == Some(&manifest.publication_id) {
                None
            } else {
                manifest.previous_publication_id
            };
        }
        // More history than the bounded probe can certify is conservatively warned.
        Ok::<_, WriterError>(previous.is_some())
    };
    let risk = match tokio::time::timeout(
        config.writer.maintenance.step_max_duration.as_duration(),
        check,
    )
    .await
    {
        Ok(result) => result?,
        Err(_) => true,
    };
    Ok(if risk {
        vec!["physical_purge_deadline_at_risk"]
    } else {
        Vec::new()
    })
}

#[cfg(test)]
mod purge_tests {
    use super::*;
    use arrow_array::{ArrayRef, RecordBatch, RecordBatchIterator, StringArray};
    use std::sync::Arc;

    /// A purge keeps the readable rows of every step that it reads of a document, and
    /// its marker when no row of any is readable.
    #[tokio::test]
    async fn a_purge_reads_every_step_of_a_document() {
        let directory = crate::repo()
            .join("target")
            .canonicalize()
            .unwrap()
            .join(format!("purge-steps-{}", std::process::id()));
        let config = fyrr_core::config::parse(&format!(
            "[namespace]\nname='purge'\n[storage]\nuri='file://{}'\n\
             [embedding]\nendpoint='http://127.0.0.1:9/v1'\n\
             [[sources]]\nid='one'\ntype='test'\npermissions='sync'\n\
             [sources.intervals]\npermissions='5m'\n",
            directory.display()
        ))
        .unwrap()
        .config;
        let count = 2 * apply::STEP_ROWS + 1;
        // Of three steps all rows but the first are readable, the last alone, or none.
        for (readable, kept) in [(1..count, count - 1), (count - 1..count, 1), (0..0, 1)] {
            std::fs::remove_dir_all(&directory).ok();
            let rows: Vec<_> = (0..count)
                .map(|n| {
                    let (dimensions, element) = (
                        config.embedding.dimensions,
                        config.namespace.settings.dense_element,
                    );
                    let state = apply::DocumentState::default();
                    let row = apply::marker_row(dimensions, element, "one", "root", &state);
                    let row = row.unwrap();
                    let readers: Vec<String> = match readable.contains(&n) {
                        true => vec!["tok:a".into()],
                        false => Vec::new(),
                    };
                    let readers = prepare::string_lists(std::iter::once(&readers[..]));
                    let set: [(&str, ArrayRef); 2] = [
                        ("source_id", Arc::new(StringArray::from(vec!["one"]))),
                        ("readers", Arc::new(readers)),
                    ];
                    let mut columns = row.columns().to_vec();
                    for (name, column) in set {
                        columns[row.schema().index_of(name).unwrap()] = column;
                    }
                    RecordBatch::try_new(row.schema(), columns).unwrap()
                })
                .collect();
            let schema = rows[0].schema();
            let rows = arrow_select::concat::concat_batches(&schema, &rows).unwrap();
            let rows = RecordBatchIterator::new([Ok(rows)], schema);
            let dataset = Dataset::write(rows, directory.join("read").to_str().unwrap(), None)
                .await
                .unwrap();
            let mut steps = apply::Steps::default();
            purged(
                &config,
                &dataset,
                &config.sources[0],
                &"root".into(),
                &mut steps,
            )
            .await
            .unwrap();
            let left = steps.finish(&config).await.unwrap();
            let rows: u64 = (left.iter())
                .map(|f| f["physical_rows"].as_u64().unwrap())
                .sum();
            assert_eq!(rows, kept as u64, "{readable:?}");
        }
        std::fs::remove_dir_all(&directory).unwrap();
    }
}

#[cfg(test)]
mod chain_tests {
    use super::{Arc, Chain, GenerationPointer, Kept};

    fn kept(id: &str) -> Arc<Kept> {
        let pointer = GenerationPointer {
            object: String::new(),
            generation: 1,
            digest: String::new(),
        };
        Arc::new(Kept {
            publication_id: id.to_owned(),
            previous_publication_id: None,
            sequence: 1,
            lance_version: 1,
            committed_at: chrono::DateTime::UNIX_EPOCH,
            epoch: 1,
            policy: pointer.clone(),
            identity: pointer,
        })
    }

    /// What a run read is taken as it is only in the turn whose lease follows that of
    /// the turn before, of the same namespace incarnation, with no other holder between.
    #[test]
    fn what_a_run_read_is_kept_only_under_the_next_lease() {
        let mut chain = Chain::default();
        chain.follow("one", 4);
        chain.read.insert("a".to_owned(), kept("a"));
        chain.follow("one", 5);
        assert!(chain.read.contains_key("a"), "the next lease of the run");
        // Another holder took the lease between two turns.
        chain.follow("one", 7);
        assert!(chain.read.is_empty());
        chain.read.insert("a".to_owned(), kept("a"));
        chain.follow("two", 8);
        assert!(chain.read.is_empty(), "the namespace was created again");
        chain.read.insert("a".to_owned(), kept("a"));
        chain.follow("two", 8);
        assert!(
            chain.read.is_empty(),
            "the same epoch is not the next lease"
        );
    }
}

#[cfg(test)]
mod merge_run_tests {
    use super::{
        Extent, INDEX_SEGMENT_LIMIT, MERGE_SKIPPED, REWRITE_BYTES_PER_SECOND, compaction_fits,
        crowded_pair_rows, due, merge_skipped, runs, skip_merge,
    };

    #[test]
    fn a_compaction_prices_every_vector_index_it_encodes_again() {
        let config = |vectors: &str| {
            fyrr_core::config::parse(&format!(
                "[namespace]\nname='compaction'\n[namespace.write_api]\n{vectors}[storage]\n\
                 uri='s3://compaction'\n[embedding]\nendpoint='https://cache.invalid'\n\
                 dimensions=128\n"
            ))
            .unwrap()
            .config
        };
        let compaction_fits = |config, (rows, bytes)| {
            let fragments = 1;
            compaction_fits(
                config,
                Extent {
                    fragments,
                    rows,
                    bytes,
                },
            )
        };
        // One column of 128 dimensions: 107,288 rows fit half a 5-minute step against a model of
        // 4,096 partitions.
        let one = config("");
        assert!(compaction_fits(&one, (107_288, 0)));
        assert!(!compaction_fits(&one, (107_289, 0)));
        // Eight such columns: Lance encodes the rows into each, so an eighth of them fits.
        let eight = config(
            &(0..7)
                .map(|i| format!("[namespace.vectors.v{i}]\ndimensions=128\n"))
                .collect::<String>(),
        );
        assert!(compaction_fits(&eight, (13_411, 0)));
        assert!(!compaction_fits(&eight, (13_412, 0)));
        // A multi-vector attribute holds as many vectors as the files have room for, 256 bytes
        // each (`f16`), and at least one a row.
        let multi = config("[namespace.vectors.parts]\ndimensions=128\nmulti=true\n");
        assert!(compaction_fits(&multi, (53_644, 0)));
        assert!(!compaction_fits(&multi, (53_645, 0)));
        assert!(compaction_fits(&multi, (1_000, 100_000 * 256)));
        assert!(!compaction_fits(&multi, (1_000, 107_000 * 256)));
        // The other indexes: all of the work fits half a 5-minute step.
        let files = |seconds: f64| (seconds * REWRITE_BYTES_PER_SECOND) as u64;
        assert!(compaction_fits(&one, (0, files(150.0))));
        assert!(!compaction_fits(&one, (1_000, files(150.0))));
        assert!(compaction_fits(&one, (107_288, files(75.0))));
        assert!(!compaction_fits(&one, (107_288, files(76.0))));
    }

    #[test]
    fn the_runs_of_a_step_are_the_neighbors_that_fit_it_together() {
        let run = |rows: &[u64]| {
            let size = |&rows| Extent {
                fragments: 1,
                rows,
                bytes: 0,
            };
            let sizes: Vec<_> = rows.iter().map(size).collect();
            let runs = runs(&sizes, &mut Extent::default(), |all| all.rows <= 10);
            let ends = runs.iter().map(|run| (run.start, run.end));
            ends.collect::<Vec<_>>()
        };
        assert!(run(&[]).is_empty());
        assert!(run(&[1]).is_empty());
        assert_eq!(run(&[1, 1, 1]), [(0, 3)]);
        assert_eq!(run(&[4, 4, 4]), [(0, 2)]);
        // A fragment too large for its neighbor, or for a step, stays, and the rest goes on.
        assert_eq!(run(&[9, 4, 4, 4]), [(1, 3)]);
        assert_eq!(run(&[11, 11, 5, 5]), [(2, 4)]);
        assert_eq!(run(&[4, 4, 11, 1, 1]), [(0, 2), (3, 5)]);
        assert!(run(&[9, 9, 9]).is_empty());
        assert!(run(&[9, 2, 9]).is_empty());
        assert_eq!(run(&[1; 30]), [(0, 10)]);
    }

    #[test]
    fn the_smallest_pair_is_of_neighbors_in_fragment_order_and_of_a_crowded_index_only() {
        let crowded = |extra: Vec<(u32, u64)>| {
            // Past the limit, in fragment order from 1000 on, each of a full step of 100 rows.
            let full = (0..INDEX_SEGMENT_LIMIT as u32).map(|i| (1000 + i, 100));
            full.chain(extra).collect::<Vec<_>>()
        };
        assert_eq!(crowded_pair_rows(vec![(0, 40), (1, 40)]), None);
        assert_eq!(crowded_pair_rows(crowded(vec![])), None);
        // Every pair is above a step of 100 rows: no merge is due.
        assert_eq!(crowded_pair_rows(crowded(vec![(2000, 100)])), Some(200));
        // The manifest order is not the fragment order: the 40s are not neighbors.
        assert_eq!(
            crowded_pair_rows(crowded(vec![(500, 40), (550, 100), (600, 40)])),
            Some(140)
        );
        assert_eq!(
            crowded_pair_rows(crowded(vec![(2000, 40), (2001, 60)])),
            Some(100)
        );
    }

    #[test]
    fn a_skip_recorded_before_the_run_publishes_keeps_due_false_for_that_version() {
        let config = fyrr_core::config::parse(
            "[namespace]\nname='due-skip'\n[storage]\nuri='s3://due-skip'\n[embedding]\n\
                endpoint='https://cache.invalid'\n",
        )
        .unwrap()
        .config;
        let mut manifest: fyrr_core::publication::ContentManifest = serde_json::from_str(
            include_str!("../../../fixtures/contracts/content-manifest/manifest.json"),
        )
        .unwrap();
        // Just maintained, and holding every index the settings ask for, so that only a crowded
        // vector index with a pair that fits one step is due.
        manifest.maintenance_completed_at = Some(fyrr_core::clock::now());
        manifest.indexes = fyrr_reader::search::attribute_indexes(
            &config.namespace.settings.attributes,
            &config.namespace.settings.attribute_indexes,
        )
        .map(|(_, name, _)| fyrr_core::publication::IndexIdentity {
            name,
            uuid: "00000000-0000-0000-0000-000000000000".into(),
            partitions: None,
        })
        .collect();
        manifest.settings.namespace.attribute_indexes.clear();
        assert!(!due(&config, &manifest).any());
        manifest.merge_pair_rows.insert("vector_idx".into(), 1);
        assert!(due(&config, &manifest).any());
        // The merge ran out of time at the version the run began with, and the run then failed
        // before it published: the manifest is still that version.
        skip_merge(
            "due-skip",
            &manifest.incarnation,
            "vector_idx",
            manifest.lance_version,
        );
        assert!(!due(&config, &manifest).any());
        // The namespace deleted and created again under its name: its new dataset reached the
        // same version, with the same crowded index. The skip was of the deleted one.
        let deleted = std::mem::replace(&mut manifest.incarnation, "inc-recreated".into());
        assert!(due(&config, &manifest).any());
        // The incarnation that skipped it, at its next version, may merge again.
        manifest.incarnation = deleted;
        skip_merge(
            "due-skip",
            &manifest.incarnation,
            "vector_idx",
            manifest.lance_version,
        );
        manifest.lance_version += 1;
        assert!(due(&config, &manifest).any());
    }

    #[test]
    fn a_skipped_index_waits_for_a_new_version_of_its_incarnation() {
        assert!(!merge_skipped("skip-ns", "a", "vector_idx", 7));
        skip_merge("skip-ns", "a", "vector_idx", 7);
        assert!(merge_skipped("skip-ns", "a", "vector_idx", 7));
        // A head read before the skip, at an earlier version, leaves it in place.
        assert!(!merge_skipped("skip-ns", "a", "vector_idx", 6));
        assert!(merge_skipped("skip-ns", "a", "vector_idx", 7));
        assert!(!merge_skipped("skip-ns", "a", "readers_idx", 7));
        assert!(!merge_skipped("other-ns", "a", "vector_idx", 7));
        // Another incarnation of the name at the same version: never the skipped dataset.
        assert!(!merge_skipped("skip-ns", "b", "vector_idx", 7));
        skip_merge("skip-ns", "a", "vector_idx", 7);
        assert!(!merge_skipped("skip-ns", "a", "vector_idx", 8));
        assert!(
            !merge_skipped("skip-ns", "a", "vector_idx", 7),
            "a later version ends it"
        );
    }

    /// The registry holds what can still suppress a merge: a lookup of its incarnation at a later
    /// version retires an entry, so names that move on leave nothing behind. A lookup of another
    /// incarnation leaves it.
    #[test]
    fn skips_of_namespaces_that_moved_on_are_retired() {
        let held = || {
            MERGE_SKIPPED
                .lock()
                .unwrap()
                .keys()
                .filter(|(namespace, _)| namespace.starts_with("churn-"))
                .count()
        };
        for n in 0..10_000 {
            skip_merge(&format!("churn-{n}"), "a", "vector_idx", 7);
        }
        assert_eq!(held(), 10_000);
        for n in 0..10_000 {
            assert!(!merge_skipped(&format!("churn-{n}"), "b", "vector_idx", 7));
        }
        assert_eq!(held(), 10_000, "another incarnation ends none");
        for n in 0..10_000 {
            assert!(!merge_skipped(&format!("churn-{n}"), "a", "vector_idx", 8));
        }
        assert_eq!(held(), 0);
    }

    /// A namespace deleted and created again skips a merge at v121; a concurrent pass then reads
    /// a late manifest of the deleted incarnation at v120. That lookup neither uses the new skip
    /// nor ends it: the next lookup of the new incarnation at v121 is still skipped.
    #[test]
    fn delayed_manifest_of_deleted_incarnation_preserves_current_skip() {
        skip_merge("late-ns", "old", "vector_idx", 120);
        skip_merge("late-ns", "new", "vector_idx", 121);
        assert!(!merge_skipped("late-ns", "old", "vector_idx", 120));
        assert!(!merge_skipped("late-ns", "old", "vector_idx", 121));
        assert!(merge_skipped("late-ns", "new", "vector_idx", 121));
        // A due() of the old incarnation's manifest, the same: it does not suppress the merge
        // of the old dataset, and leaves the new skip.
        let config = fyrr_core::config::parse(
            "[namespace]\nname='late-ns'\n[storage]\nuri='s3://late-ns'\n[embedding]\n\
                endpoint='https://cache.invalid'\n",
        )
        .unwrap()
        .config;
        let mut manifest: fyrr_core::publication::ContentManifest = serde_json::from_str(
            include_str!("../../../fixtures/contracts/content-manifest/manifest.json"),
        )
        .unwrap();
        manifest.maintenance_completed_at = Some(fyrr_core::clock::now());
        manifest.indexes = fyrr_reader::search::attribute_indexes(
            &config.namespace.settings.attributes,
            &config.namespace.settings.attribute_indexes,
        )
        .map(|(_, name, _)| fyrr_core::publication::IndexIdentity {
            name,
            uuid: "00000000-0000-0000-0000-000000000000".into(),
            partitions: None,
        })
        .collect();
        manifest.settings.namespace.attribute_indexes.clear();
        manifest.merge_pair_rows.insert("vector_idx".into(), 1);
        manifest.incarnation = "old".into();
        manifest.lance_version = 120;
        assert!(due(&config, &manifest).any());
        manifest.incarnation = "new".into();
        manifest.lance_version = 121;
        assert!(
            !due(&config, &manifest).any(),
            "the new incarnation's skip holds"
        );
    }
}

/// The runs of two or more neighbors that fit a step together with `all`, each as long as it fits,
/// and with them in `all`.
fn runs(
    sizes: &[Extent],
    all: &mut Extent,
    fits: impl Fn(Extent) -> bool,
) -> Vec<std::ops::Range<usize>> {
    let (mut runs, mut start, mut run) = (Vec::new(), 0, Extent::default());
    for (end, &size) in sizes.iter().enumerate() {
        if fits(all.and(run).and(size)) {
            run = run.and(size);
            continue;
        }
        if end - start > 1 {
            *all = all.and(run);
            runs.push(start..end);
        }
        (start, run) = (end, size);
    }
    if sizes.len() - start > 1 {
        *all = all.and(run);
        runs.push(start..sizes.len());
    }
    runs
}

/// What the next compaction step rewrites of the `old` fragments, none if there is nothing left.
/// With `rewrites`, those with deletions come first: as many as fit one step, at most
/// `most`. Without them, runs of small neighbors that fit one step, at most `most` pairs;
/// each becomes one fragment.
///
/// Lance joins neighbors only if the same segments of every index answer for them. Each
/// publication and each step adds its own segment to every index, so publications of one
/// fragment join once a run has merged the indexes, in the next one.
async fn compaction_tasks(
    config: &Config,
    dataset: &Dataset,
    old: &(dyn Fn(u64) -> bool + Sync),
    rewrites: bool,
    most: usize,
) -> Result<Vec<CompactionTask>> {
    use lance::table::format::Fragment;
    let fragments = &dataset.manifest().fragments;
    let size = |fragment: &Fragment| Extent {
        fragments: 1,
        rows: fragment.physical_rows.unwrap_or(0) as u64,
        bytes: fyrr_reader::storage::data_bytes(fragment),
    };
    // shortcut: a fragment with deletions is rewritten whole, since its deleted rows must leave
    // storage. It holds at most 50,000 rows (`write::MAX_ROWS`) or, once compacted,
    // `compaction_fits`.
    let mut selected = BTreeSet::new();
    let mut all = Extent::default();
    for fragment in deletions(dataset, old).filter(|_| rewrites) {
        let more = all.and(size(fragment));
        if selected.is_empty() || more.fragments <= most && compaction_fits(config, more) {
            selected.insert(fragment.id);
            all = more;
        }
    }
    let joins = selected.is_empty();
    if joins {
        let small =
            |f: &&Fragment| old(f.id) && size(f).rows < fyrr_reader::storage::group_max_rows();
        selected.extend(fragments.iter().filter(small).map(|f| f.id));
    }
    let options = CompactionOptions {
        materialize_deletions: true,
        defer_index_remap: true,
        materialize_deletions_threshold: 0.0,
        excluded_fragment_ids: fragments
            .iter()
            .filter(|f| !selected.contains(&f.id))
            .map(|f| crate::narrow_u32(f.id))
            .collect(),
        ..Default::default()
    };
    let plan = plan_compaction(dataset, &options)
        .await
        .map_err(|_| WriterError::CompactionPlanFailed)?;
    if !joins {
        return Ok(plan.compaction_tasks().collect());
    }
    // A planned task is all the neighbors that may join: the step takes the runs that fit.
    let fits = |size: Extent| size.fragments <= 2 * most && compaction_fits(config, size);
    let mut tasks = Vec::new();
    for task in plan.compaction_tasks() {
        let sizes: Vec<_> = task.task.fragments.iter().map(size).collect();
        for run in runs(&sizes, &mut all, fits) {
            let mut task = task.clone();
            task.task.fragments = task.task.fragments[run].to_vec();
            tasks.push(task);
        }
    }
    Ok(tasks)
}

/// Encodes every fragment of a vector index whose segments answer for none against the model of
/// the newest of them, one version each. A compaction that rewrites, or a write that removes,
/// every fragment an index answers for leaves it so (Lance's Update keeps one such segment).
/// Lance's append would train a new model instead, sized by the rows of the table: for a column
/// that few rows hold, more partitions than it has vectors, which fails every later attempt.
pub(crate) async fn encode_uncovered(
    config: &Config,
    lease: &LeaseGuard,
    dataset: &mut Dataset,
    work: &mut CommitLineage,
) -> Result<()> {
    let fragments = fragment_rows(dataset);
    let indices = dataset
        .load_indices()
        .await
        .map_err(|_| WriterError::IndexBuildFailed)?;
    let names: BTreeSet<_> = indices
        .iter()
        .map(|segment| segment.name.as_str())
        .filter(|name| vector_column(config, name).is_some())
        .collect();
    for name in names {
        let segments = index_segments(&indices, name, &fragments);
        let Some((reference, _)) = segments.last() else {
            continue;
        };
        if fragments.is_empty() || segments.iter().any(|(_, covered)| !covered.is_empty()) {
            continue;
        }
        let task = OptimizeIndexTask {
            plan_id: reference.uuid,
            read_version: dataset.version().version,
            group: 0,
            fragments: fragments.keys().copied().collect(),
            reference: reference.clone(),
            old_segments: Vec::new(),
            num_indices_to_merge: Some(0),
            enable_partition_rebalancing: false,
            retrain: false,
        };
        let replaces = segments.iter().map(|(segment, _)| segment.uuid).collect();
        let before = dataset.version().version;
        let encode = async {
            let Some(mut result) = task.execute(dataset).await? else {
                return Ok(());
            };
            result.replaces = replaces;
            commit_optimize_indices(dataset, vec![result], &OptimizeOptions::append()).await
        };
        commit::native_step(lease, encode, WriterError::IndexBuildFailed).await?;
        commit::record_transaction(dataset, work, before).await?;
    }
    Ok(())
}

/// One compaction step, of at most `most` fragments with deletions or pairs.
async fn compact_step(
    config: &Config,
    lease: &LeaseGuard,
    mut dataset: Dataset,
    head: ServingHead,
    old: &(dyn Fn(u64) -> bool + Sync),
    rewrites: bool,
    most: usize,
) -> Result<bool> {
    let tasks = compaction_tasks(config, &dataset, old, rewrites, most).await?;
    if tasks.is_empty() {
        return Ok(false);
    }
    let rewritten = tasks
        .iter()
        .flat_map(|task| &task.task.fragments)
        .map(|fragment| fragment.physical_rows.unwrap_or(0) as u64)
        .sum();
    let start = std::time::Instant::now();
    let mut work = lineage(lease, &head);
    let mut groups = Vec::new();
    for task in &tasks {
        let rewritten = task
            .execute(&dataset)
            .await
            .map_err(|_| WriterError::CompactionFailed)?;
        groups.push(RewriteGroup {
            old_fragments: rewritten.original_fragments,
            new_fragments: rewritten.new_fragments,
        });
    }
    let before = dataset.version().version;
    // A rewrite leaves changed fragments unindexed. Append deltas below,
    // without the remapper's extra reservation commit or stale rebase.
    dataset = commit::native_step(
        lease,
        Dataset::commit(
            dataset_uri(config).as_str(),
            Operation::Rewrite {
                groups,
                rewritten_indices: Vec::new(),
                frag_reuse_index: None,
            },
            Some(before),
            Some(prepare::store_params(config)?),
            None,
            dataset.session(),
            false,
        ),
        WriterError::CompactionCommitFailed,
    )
    .await?;
    commit::record_transaction(&dataset, &mut work, before).await?;
    encode_uncovered(config, lease, &mut dataset, &mut work).await?;
    let before = dataset.version().version;
    crate::commit::native_step(
        lease,
        dataset.optimize_indices(&OptimizeOptions::append()),
        WriterError::IndexBuildFailed,
    )
    .await?;
    commit::record_transaction(&dataset, &mut work, before).await?;
    publish(config, lease, &dataset, head, work, false, false, None).await?;
    crate::telemetry::compaction_done(rewritten, start.elapsed());
    Ok(true)
}
