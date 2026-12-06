//! Permission-aware partition selection with Lance native search and refinement.
use crate::telemetry::{emit, micros};
use crate::tools::revision as record_revision;
use fyrr_core::layout::NamespaceLayout as Layout;

use crate::embedding::{self, digest};
use crate::error::*;
use crate::generation::{GenerationState, MemoryPool, NativeSession, PreparationReservation};
use crate::mirror::{MirrorLease, MirrorRequest, MirrorStore};
use crate::retrieval::{
    Bonus, Candidate, DENSE_CANDIDATES, LEXICAL_CANDIDATES, RESCORE_INITIAL, RESCORE_MAXIMUM,
    Selection, compose, reciprocal_rank_fusion,
};
use crate::routing::take_probes;
use crate::storage::*;
use arrow_array::{Array, Float32Array, RecordBatch, StringArray, UInt32Array, UInt64Array};
use futures::TryStreamExt;
use fyrr_core::attributes::{
    AttributeIndex, AttributeIndexes, AttributeSchema, IndexOption, possible_indexes,
};
use fyrr_core::config::{Config, ProcessEnvironment};
use fyrr_core::identity::IndexedIdentity;
use fyrr_core::mcp::*;
use fyrr_core::publication::*;
use lance::Dataset;
use lance::dataset::scanner::{RowAddrMask, RowAddrTreeMap};
use lance::index::prefilter::DatasetPreFilter;
use lance::index::{DatasetIndexExt, DatasetIndexInternalExt};
use lance_index::{
    IndexType,
    metrics::NoOpMetricsCollector,
    vector::{ApproxMode, Query, VectorIndex},
};
use lance_io::object_store::WrappingObjectStore;
use object_store::path::Path;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Instant;

/// A surviving hit carries the winning query's text policy through hydration.
pub(crate) struct SelectedHit<'a> {
    pub candidate: Candidate,
    pub query: &'a str,
    pub query_index: Option<u32>,
    pub output: OutputMode,
    pub excerpt_chars: u32,
}

pub(crate) const AUTHORIZATION_CACHE_MAX_BYTES: usize = 128 * 1024 * 1024;
const AUTHORIZATION_CACHE_SUBJECTS: usize = 1024;

/// Per-partition admitted row counts of one vector segment. The map names its
/// segment but does not own the root: a cached admission must not keep a
/// generation's native index (and the memory its reservation pays for) alive.
#[derive(Debug)]
pub struct PartitionMap {
    segment: String,
    /// Rows the subject may read in each partition; zero means the partition
    /// is never probed for this subject.
    admitted: Vec<u32>,
    /// Rows of the segment's partitions that belong to covered fragments.
    indexed_rows: u64,
    /// Whether the segment's files hold admitted rows of fragments it no longer answers for: a
    /// maintenance step that encoded part of a segment again leaves them, and another segment
    /// answers for those rows. A search of the segment then admits only its own fragments.
    pub(crate) foreign: bool,
}

impl PartitionMap {
    pub(crate) fn segment(&self) -> &str {
        &self.segment
    }

    pub(crate) fn admitted_rows(&self) -> u64 {
        self.admitted.iter().map(|rows| u64::from(*rows)).sum()
    }

    /// Indexed rows of the partitions that hold an admitted row, estimated
    /// from the average partition size.
    pub(crate) fn rows_in_allowed_partitions(&self) -> u128 {
        let allowed = self.admitted.iter().filter(|rows| **rows > 0).count() as u128;
        u128::from(self.indexed_rows) * allowed / (self.admitted.len().max(1) as u128)
    }

    /// Admitted rows a query should inspect: as many as `nprobes` partitions
    /// of average size hold, which is what an unrestricted query inspects.
    pub(crate) fn probe_target(&self, nprobes: usize) -> u64 {
        let partitions = self.admitted.len().max(1) as u128;
        u64::try_from(u128::from(self.indexed_rows) * nprobes as u128 / partitions)
            .unwrap_or(u64::MAX)
    }

    /// Indexed rows an unrestricted query inspects: its `nprobes` partitions
    /// of average size, never more than the segment holds.
    pub(crate) fn inspected_rows(&self, nprobes: usize) -> u64 {
        self.probe_target(nprobes).min(self.indexed_rows)
    }
}

// Completion order selects the sample. Retain the existing embedding and
// predicate with 600 bytes of row-ID scratch until the successful reply.
pub(crate) type DenseCompletion = (
    Vec<f32>,
    [u64; fyrr_core::limits::mcp::MAX_SEARCH_LIMIT as usize],
    usize,
    String,
);

fn select_hits<'q>(
    ranked: Vec<Vec<Candidate>>,
    queries: &[&'q str],
    args: &SearchInput,
    output: OutputMode,
    k: usize,
    max_documents: usize,
) -> Vec<SelectedHit<'q>> {
    // `k` is the hits a query gives text to when `text_hits` says nothing.
    let hit = |query_index: usize, rank: usize, k: usize, candidate: Candidate| SelectedHit {
        candidate,
        query: queries[query_index],
        query_index: (args.queries.is_some() || args.members.sub_queries.is_some()).then(|| {
            let Ok(index) = u32::try_from(query_index) else {
                unreachable!("validated query batch index");
            };
            index
        }),
        output: if rank < args.text_hits.map_or(k, |count| count as usize) {
            output
        } else {
            OutputMode::Metadata
        },
        excerpt_chars: args
            .excerpt_chars
            .unwrap_or(fyrr_core::limits::mcp::EXCERPT_CODEPOINTS),
    };
    if let Some(fusion) = &args.members.fusion {
        return reciprocal_rank_fusion(ranked, fusion)
            .into_iter()
            .take(k.min(max_documents))
            .enumerate()
            .map(|(rank, (query_index, candidate))| hit(query_index, rank, k, candidate))
            .collect();
    }
    let selected: Vec<Vec<_>> = ranked
        .into_iter()
        .enumerate()
        .map(|(query_index, mut rows)| {
            // A sub-query is cut at its own limit.
            let k = args
                .members
                .sub_queries
                .as_ref()
                .map_or(k, |subs| subs[query_index].limit as usize);
            rows.truncate(k);
            rows.into_iter()
                .enumerate()
                .map(|(rank, candidate)| hit(query_index, rank, k, candidate))
                .collect()
        })
        .collect();
    if args.members.sub_queries.is_some() || args.members.group_documents == Some(false) {
        // Each sub-query keeps its own hits, in request order; so does the one
        // query that asks for every record, which `interleave` would take
        // once for each document.
        return selected.into_iter().flatten().take(max_documents).collect();
    }
    interleave(selected, max_documents)
}

fn interleave(queries: Vec<Vec<SelectedHit<'_>>>, cap: usize) -> Vec<SelectedHit<'_>> {
    let mut queries: Vec<_> = queries.into_iter().map(Vec::into_iter).collect();
    let mut seen = BTreeSet::new();
    let mut selected = Vec::new();
    loop {
        let mut more = false;
        for query in &mut queries {
            if let Some(hit) = query.next() {
                more = true;
                if seen.insert((hit.candidate.source.clone(), hit.candidate.root.clone())) {
                    selected.push(hit);
                    if selected.len() == cap {
                        return selected;
                    }
                }
            }
        }
        if !more {
            return selected;
        }
    }
}

fn recall_at_k(rows: &[u64], reference: &UInt64Array, distances: &Float32Array, k: usize) -> f64 {
    let denominator = reference.len().min(k);
    let hits = rows[..rows.len().min(k)]
        .iter()
        .filter(|id| {
            reference
                .values()
                .iter()
                .position(|candidate| candidate == *id)
                .is_some_and(|rank| {
                    // @10 accepts any exact neighbour tied at its distance boundary.
                    // @75 remains membership: the reference ends there, so ties
                    // beyond rank 75 can still make the measured recall read low.
                    k == 75 || distances.value(rank) <= distances.value(denominator - 1)
                })
        })
        .count();
    hits as f64 / denominator as f64
}

pub(crate) struct RecallSample {
    completion: DenseCompletion,
    identity: GenerationPointer,
    policy: GenerationPointer,
    expires: Option<i64>,
}

/// Authorized data never crosses a subject or publication boundary.
#[derive(Debug, Clone, PartialEq, Eq)]
struct AuthorizationCacheKey {
    namespace: String,
    incarnation: String,
    subject: String,
    identity: String,
    identity_generation: u64,
    policy: String,
    policy_generation: u64,
    content: u64,
}
impl AuthorizationCacheKey {
    fn memory_bound(&self) -> usize {
        std::mem::size_of::<Self>()
            + self.namespace.capacity()
            + self.incarnation.capacity()
            + self.subject.capacity()
            + self.identity.capacity()
            + self.policy.capacity()
    }
}
/// One completed admission: the rows a caller may read and the routing hints
/// derived from them. It is immutable once built. The subject cache and every
/// prepared reader that binds the subject share one `Arc` of it, so a request
/// can neither alter what another request sees nor pay for a private copy.
#[derive(Debug)]
pub(crate) struct Admission {
    pub(crate) eligible: RowAddrMask,
    /// The rows the certified grant admits; none for a listing's page and
    /// before a binding. Equal to the live rows that hold a document, the grant
    /// admits every document (`PreparedReader::every_content_row`).
    pub(crate) admitted: Option<u64>,
    /// Eligible rows of fragments outside the vector index coverage.
    unindexed: RowAddrTreeMap,
    maps: Option<Vec<PartitionMap>>,
    fallback_probes: usize,
}
impl Admission {
    /// Charged per roaring container on top of the serialized bitmap size.
    const CONTAINER_OVERHEAD_BYTES: usize = 128;

    /// Admits nothing; the state of a reader before its first binding.
    pub(crate) fn nothing() -> Self {
        Self {
            eligible: RowAddrMask::allow_nothing(),
            admitted: None,
            unindexed: RowAddrTreeMap::new(),
            maps: None,
            fallback_probes: 0,
        }
    }
    fn bitmap_bytes(&self) -> usize {
        use lance::cache::DeepSizeOf;
        self.eligible.deep_size_of() + self.unindexed.deep_size_of()
    }
    fn partition_bytes(&self) -> usize {
        self.maps.as_ref().map_or(0, |m| {
            std::mem::size_of_val(m.as_slice())
                + m.iter()
                    .map(|p| p.admitted.capacity() * 4 + p.segment.capacity())
                    .sum::<usize>()
        })
    }
    /// Lance bitmap accounting and owned buffers, excluding shared native indexes.
    fn estimated_private_bytes(&self) -> usize {
        std::mem::size_of::<Self>() + self.bitmap_bytes() + self.partition_bytes()
    }
    /// Roaring containers of both bitmaps. Each costs a container struct, its
    /// own allocation and allocator slack that the serialized size omits; a
    /// sparse mask (a few rows per 65,536-row chunk) is mostly that overhead.
    fn bitmap_containers(&self) -> usize {
        let containers = |rows: &RowAddrTreeMap| {
            rows.iter()
                .map(|(fragment, _)| {
                    rows.get_fragment_bitmap(*fragment)
                        .map_or(1, |bitmap| bitmap.statistics().n_containers as usize)
                })
                .sum::<usize>()
        };
        self.eligible.allow_list().map_or(0, containers) + containers(&self.unindexed)
    }
    /// What the subject cache charges for retaining this admission: an
    /// estimate above its own size. The bitmaps are counted twice because
    /// Lance's serialized size omits the spare capacity of array containers,
    /// plus a fixed charge per container for the overhead it also omits.
    pub(crate) fn memory_bound(&self) -> usize {
        1024 + 2 * self.bitmap_bytes()
            + Self::CONTAINER_OVERHEAD_BYTES * self.bitmap_containers()
            + self.partition_bytes()
            + self.maps.as_ref().map_or(0, |m| m.len() * 128)
    }
}
#[derive(Debug)]
struct CachedAdmission {
    _cache_claim: Arc<tokio::sync::OwnedSemaphorePermit>,
    admission: Arc<Admission>,
}
impl CachedAdmission {
    fn estimated_private_bytes(&self) -> usize {
        std::mem::size_of::<Self>() + self.admission.estimated_private_bytes()
    }
}

/// The content-row count of one content version, set by its first count.
pub(crate) type ContentRows = Arc<tokio::sync::OnceCell<Option<u64>>>;

#[derive(Debug)]
pub(crate) struct AuthorizationCache {
    entries: std::collections::VecDeque<(AuthorizationCacheKey, Arc<CachedAdmission>)>,
    /// The live rows of one content version of one namespace incarnation that
    /// hold a document, not a state marker; counted once per version
    /// (`content_rows`), unknown if that failed. Every worker shares the cell,
    /// so queries that need the count at once await one count. A namespace
    /// created again restarts its versions, so the incarnation is part of the key.
    content_rows: Option<(String, u64, ContentRows)>,
    budget: Arc<tokio::sync::Semaphore>,
    max_bytes: usize,
}
impl Default for AuthorizationCache {
    fn default() -> Self {
        Self::with_max_bytes(AUTHORIZATION_CACHE_MAX_BYTES)
    }
}
impl AuthorizationCache {
    pub(crate) fn with_max_bytes(max_bytes: usize) -> Self {
        Self {
            entries: Default::default(),
            content_rows: None,
            budget: Arc::new(tokio::sync::Semaphore::new(max_bytes)),
            max_bytes,
        }
    }
    pub(crate) fn retain_content(&mut self, version: u64) {
        self.entries.retain(|(key, _)| key.content == version);
        self.entries.shrink_to_fit();
        if self
            .content_rows
            .as_ref()
            .is_some_and(|(_, kept, _)| *kept != version)
        {
            self.content_rows = None;
        }
    }
    /// The cell of the content rows of `version` of `incarnation`: the one kept
    /// for them, or a new empty one that replaces the cell of another version.
    pub(crate) fn content_rows(&mut self, incarnation: &str, version: u64) -> ContentRows {
        match &self.content_rows {
            Some((of, kept, rows)) if of == incarnation && *kept == version => rows.clone(),
            _ => {
                let rows = ContentRows::default();
                self.content_rows = Some((incarnation.to_owned(), version, rows.clone()));
                rows
            }
        }
    }
    fn get(&mut self, key: &AuthorizationCacheKey) -> Option<Arc<CachedAdmission>> {
        let i = self.entries.iter().position(|(k, _)| k == key)?;
        let entry = self.entries.remove(i)?;
        let result = entry.1.clone();
        self.entries.push_back(entry);
        Some(result)
    }
    /// Evict before reserving; held entries keep their permits after eviction.
    /// The caller must not insert the entry until this succeeds.
    fn reserve(
        &mut self,
        key: &AuthorizationCacheKey,
        incoming: usize,
    ) -> Option<Arc<tokio::sync::OwnedSemaphorePermit>> {
        if incoming > self.max_bytes {
            return None;
        }
        self.entries.retain(|(k, _)| k != key);
        self.entries.shrink_to_fit();
        loop {
            if self.entries.len() < AUTHORIZATION_CACHE_SUBJECTS
                && let Ok(claim) = self
                    .budget
                    .clone()
                    .try_acquire_many_owned(u32::try_from(incoming).ok()?)
            {
                return Some(Arc::new(claim));
            }
            self.entries.pop_front()?;
            self.entries.shrink_to_fit();
        }
    }
    /// Retains a complete admission and returns the one of its key to bind: an
    /// entry with partition maps, which another worker made meanwhile, is not
    /// replaced by one without. The caller holds the cache's lock throughout.
    fn keep(&mut self, key: AuthorizationCacheKey, admission: Arc<Admission>) -> Arc<Admission> {
        if admission.maps.is_none()
            && let Some(routed) = self.get(&key)
            && routed.admission.maps.is_some()
        {
            return routed.admission.clone();
        }
        // The cache pays for the one shared admission. Workers that bind it
        // hold the same allocation, so no per-worker copy exists to charge.
        let incoming = key.memory_bound() + admission.memory_bound();
        if let Some(claim) = self.reserve(&key, incoming) {
            self.insert(
                key,
                CachedAdmission {
                    _cache_claim: claim,
                    admission: admission.clone(),
                },
            );
        }
        admission
    }
    fn insert(&mut self, key: AuthorizationCacheKey, value: CachedAdmission) {
        self.entries.push_back((key, Arc::new(value)));
        let estimated = self
            .entries
            .iter()
            .map(|(k, e)| k.memory_bound() + e.estimated_private_bytes())
            .sum::<usize>();
        let accounted = self.max_bytes - self.budget.available_permits();
        // Fixed numeric operator metrics; no identity labels.
        crate::telemetry::emit(format_args!(
            "authorization_cache subjects={} estimated_private_bytes={estimated} \
                accounted_bytes={accounted} capacity_subjects={AUTHORIZATION_CACHE_SUBJECTS} capacity_bytes={}",
            self.entries.len(),
            self.max_bytes
        ));
    }
}

/// Required adapter for Lance's native prefilter ABI; no authorization logic lives here.
struct RowAdmission(RowAddrMask);
#[async_trait::async_trait]
impl lance_index::prefilter::FilterLoader for RowAdmission {
    async fn load(self: Box<Self>) -> lance::Result<Arc<RowAddrMask>> {
        Ok(Arc::new(self.0))
    }
}

// Shared host resources: one session/cache envelope, mirror and process caches.
type SharedReaderResources = (
    std::sync::Weak<NativeSession>,
    Arc<MirrorStore>,
    Arc<std::sync::Mutex<AuthorizationCache>>,
    Arc<embedding::QueryEmbeddings>,
    crate::storage::ArtifactCache<PolicyArtifact>,
    crate::storage::ArtifactCache<IndexedIdentity>,
    crate::storage::HeadCache,
    ServingHead,
);

/// The SQL predicate and mask belong to one completed request-filter scan.
#[derive(Debug)]
pub(crate) struct FilterSelection {
    pub(crate) predicate: String,
    /// Shared with a lexical lane that runs while the dense lane routes.
    pub(crate) eligible: Arc<RowAddrMask>,
    /// `eligible` holds rows that `predicate` does not describe (`contains`), so
    /// a scan by predicate must also take the mask.
    pub(crate) masked: bool,
}

/// A content pin and the authorization artifacts used to admit its queries.
#[derive(Debug)]
pub struct PreparedReader {
    #[cfg(test)]
    pub(crate) test_hooks: Arc<crate::serve::TestHooks>,
    /// Per-lane stage keys of the current search while recording
    /// (`record_stages`); `None` otherwise.
    #[cfg(test)]
    stage_trace: Option<serde_json::Value>,
    /// The configuration with the namespace's own settings.
    pub(crate) config: Arc<Config>,
    /// The process configuration they were laid over; every reopen starts from it.
    pub(crate) process_config: Arc<Config>,
    pub(crate) dataset: Arc<Dataset>,
    pub manifest: Arc<ContentManifest>,
    pub(crate) head: ServingHead,
    pub(crate) head_cache: crate::storage::HeadCache,
    policy: Arc<PolicyArtifact>,
    pub(crate) policy_cache: crate::storage::ArtifactCache<PolicyArtifact>,
    identity: Arc<IndexedIdentity>,
    pub(crate) identity_cache: crate::storage::ArtifactCache<IndexedIdentity>,
    scope: scope::RequestScope,
    pub(crate) admission_cache: Arc<std::sync::Mutex<AuthorizationCache>>,
    pub(crate) admission_build_us: u64,
    /// The binding's admission, shared with the subject cache.
    pub(crate) admission: Arc<Admission>,
    /// Whether `admission` is the one of the certified grant. While it is not,
    /// `admission` is empty or holds the page of the last listing.
    rows_admitted: bool,
    /// Whether this reader may route by the admission's partition maps.
    maps_enabled: bool,
    pub(crate) indexes: Arc<Vec<lance_table::format::IndexMetadata>>,
    fallback_probes: usize,
    // Native v2 reconstruction allocates scratch per root. Subjects and workers
    // share these publication-bound roots; admissions are immutable and shared.
    pub(crate) vector_roots: Arc<tokio::sync::OnceCell<VectorRoots>>,
    /// The content rows of this publication's version, counted once for all its
    /// workers (see `AuthorizationCache::content_rows`): a cache that drops its
    /// cell for a newer version does not make another query of this one count
    /// again.
    pub(crate) content_rows: ContentRows,
    /// The tokenizers of the publication's analyzers, shared by its workers.
    pub(crate) tokenizers: Arc<crate::excerpt::Tokenizers>,
    pub(crate) mirror: Arc<MirrorStore>,
    pub(crate) mirror_pin: Arc<MirrorLease>,
    pub(crate) generation_state: GenerationState,
    pub(crate) generation_id: Arc<()>,
    pub(crate) native_session: Arc<NativeSession>,
    pub(crate) preparation_budget: crate::generation::MemoryPool,
    pub(crate) preparation_reservation: Arc<PreparationReservation>,
    pub(crate) reranker: Option<Arc<crate::rerank::Reranker>>,
    pub(crate) query_embeddings: Arc<embedding::QueryEmbeddings>,
    pub(crate) control_store: Arc<dyn object_store::ObjectStore>,
    pub(crate) control_backend: Arc<dyn object_store::ObjectStore>,
    pub(crate) control_root: Path,
    pub(crate) filter_selection: Option<FilterSelection>,
    pub(crate) response_claim: Option<Arc<tokio::sync::OwnedSemaphorePermit>>,
    pub(crate) execution_slot: Option<Arc<crate::serve::ExecutionSlot>>,
}

#[allow(clippy::cast_possible_truncation)] // Preserve native fragment-key bit extraction.
pub(crate) const fn coverage_fragment(id: u64) -> u32 {
    id as u32
}

pub(crate) fn column<'a, T: Array + 'static>(
    batch: &'a RecordBatch,
    name: &str,
    error: ReaderError,
) -> Result<&'a T> {
    batch
        .column_by_name(name)
        .and_then(|array| array.as_any().downcast_ref())
        .ok_or(error)
}
/// The opened vector index segments of a generation, in the order of its
/// index metadata, and their partition table once a walk has read it. The
/// table lives and goes with the roots it was read from.
#[derive(Debug)]
pub(crate) struct VectorRoots {
    pub(crate) segments: Vec<Arc<dyn VectorIndex>>,
    /// `None` when the table cannot stand for the row-by-row walk (see
    /// [`row_masks::SegmentTable::add`]): every grant then walks by row.
    pub(crate) table: tokio::sync::OnceCell<Option<Arc<Vec<row_masks::SegmentTable>>>>,
}
impl std::ops::Deref for VectorRoots {
    type Target = Vec<Arc<dyn VectorIndex>>;
    fn deref(&self) -> &Self::Target {
        &self.segments
    }
}

/// The physical rows of every fragment of a dataset version, deleted ones
/// included: what the reservation and the partition table are sized by.
pub(crate) fn physical_rows(manifest: &lance_table::format::Manifest) -> Result<u64> {
    manifest.fragments.iter().try_fold(0u64, |sum, fragment| {
        fragment
            .physical_rows
            .and_then(|n| sum.checked_add(n as u64))
            .ok_or(PublicationInvalid)
    })
}

pub(crate) fn ids(batch: &RecordBatch) -> Result<&UInt64Array> {
    column(batch, "_rowid", IndexRowsInvalid)
}
pub(crate) fn strings<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a StringArray> {
    column(batch, name, PublicationRowsInvalid)
}

#[path = "reader/row_masks.rs"]
pub(crate) mod row_masks;
#[path = "reader/scope.rs"]
mod scope;

#[path = "reader/authorization.rs"]
mod authorization;
#[path = "reader/dense.rs"]
mod dense;
#[path = "reader/hydrate.rs"]
mod hydrate;
#[path = "reader/lexical.rs"]
mod lexical;
use lexical::{FUZZY_CHECKS, FuzzyRights, TextMatch};
#[path = "reader/open.rs"]
mod open;
#[path = "reader/query.rs"]
mod query;
#[path = "reader/recall.rs"]
mod recall;
#[path = "reader/report.rs"]
mod report;

/// Index opens kept in flight at once. Each is a few small reads (footers and
/// lookup tables), and Lance bounds its own I/O below them.
const INDEX_OPEN_CONCURRENCY: usize = 16;

/// The index kinds every namespace carries, in the order they are verified.
const INDEX_KINDS: [(&str, &str, IndexType); 8] = [
    ("readers", "readers_idx", IndexType::LabelList),
    ("searchable_text", Layout::FTS_INDEX, IndexType::Inverted),
    ("source_uri", "source_uri_idx", IndexType::BTree),
    ("source_type", "source_type_idx", IndexType::Bitmap),
    ("project", "project_idx", IndexType::Bitmap),
    ("author", "author_idx", IndexType::Bitmap),
    ("updated_at", "updated_at_idx", IndexType::BTree),
    ("attributes", "attributes_idx", IndexType::LabelList),
];

/// The indexes the attributes have where `options` say so, as column, name and
/// kind: the scalar index of the attribute's type (a bitmap for `bool`, a label
/// list for an array, a B-tree for every other type but `bytes`, which has
/// none) unless the attribute opts out, and the text indexes it asks for.
pub fn attribute_indexes(
    attributes: &AttributeSchema,
    options: &AttributeIndexes,
) -> impl Iterator<Item = (String, String, IndexType)> {
    possible_indexes(attributes)
        .filter(|(name, _, option, _)| {
            options.get(*name).map_or_else(
                || AttributeIndex::default().has(*option),
                |o| o.has(*option),
            )
        })
        .map(|(name, kind, option, index)| {
            let index_type = match option {
                IndexOption::FullText => IndexType::Inverted,
                IndexOption::Ngram => IndexType::NGram,
                IndexOption::Scalar => match kind.index_kind() {
                    Some("bitmap") => IndexType::Bitmap,
                    Some("label_list") => IndexType::LabelList,
                    _ => IndexType::BTree,
                },
            };
            (name.to_owned(), index, index_type)
        })
}

/// The indexes a namespace carries, as column, name and kind, in the order
/// they are verified: the built-in ones, then those of the attributes.
pub fn expected_indexes(
    attributes: &AttributeSchema,
    options: &AttributeIndexes,
) -> Vec<(String, String, IndexType)> {
    INDEX_KINDS
        .iter()
        .map(|&(column, name, kind)| (column.to_owned(), name.to_owned(), kind))
        .chain(attribute_indexes(attributes, options))
        .collect()
}

/// Verify native index kinds and coverage without opening a query embedding cache.
pub async fn verify_indices(
    dataset: &Dataset,
    manifest: &ContentManifest,
    config: &Config,
) -> Result<Arc<Vec<lance_table::format::IndexMetadata>>, IndexVerificationError> {
    let indexes = dataset
        .load_indices()
        .await
        .map_err(|_| IndexVerificationError::StorageUnavailable)?;
    let (built, configured) = (&manifest.settings.namespace, &config.namespace.settings);
    let fts_compatible =
        built.analyzer == configured.analyzer && built.fts_positions == configured.fts_positions;
    let fragments: Vec<u32> = dataset
        .manifest()
        .fragments
        .iter()
        .map(|f| coverage_fragment(f.id))
        .collect();
    if !attribute_columns_match(
        dataset.schema(),
        &manifest.settings.namespace.attributes,
        &indexes,
    ) || !vector_columns_match(
        dataset.schema(),
        &manifest.settings.namespace.vectors,
        manifest.settings.namespace.dense_element,
        &indexes,
    ) {
        return Err(IndexVerificationError::IncompatibleIndex);
    }
    verify_loaded_indices(
        &indexes,
        &fragments,
        fts_compatible,
        &expected_indexes(
            &manifest.settings.namespace.attributes,
            &manifest.settings.namespace.attribute_indexes,
        ),
        |column, index| async move {
            dataset
                .open_generic_index(&column, &index.uuid, &NoOpMetricsCollector)
                .await
                .map(|opened| opened.index_type())
                .map_err(|_| IndexVerificationError::StorageUnavailable)
        },
    )
    .await?;
    Ok(indexes)
}

/// Every attribute is a nullable column of its type, and its indexes are built
/// on that column: an index of the right kind says nothing about what it indexes.
fn attribute_columns_match(
    schema: &lance::datatypes::Schema,
    attributes: &AttributeSchema,
    indexes: &[lance_table::format::IndexMetadata],
) -> bool {
    attributes.iter().all(|(name, kind)| {
        schema.field(name).is_some_and(|field| {
            field.nullable
                && field.data_type() == kind.arrow_type()
                && IndexOption::ALL.into_iter().all(|option| {
                    let index = fyrr_core::attributes::attribute_index_name(name, option);
                    indexes
                        .iter()
                        .filter(|i| i.name == index)
                        .all(|i| i.fields == [field.id])
                })
        })
    })
}

/// Every named vector attribute is a nullable column of vectors of its
/// dimensions in the namespace's element type, or of lists of them when it is
/// multi-vector, and its index, once built, is on that column.
fn vector_columns_match(
    schema: &lance::datatypes::Schema,
    vectors: &fyrr_core::attributes::VectorAttributes,
    element: fyrr_core::config::DenseElement,
    indexes: &[lance_table::format::IndexMetadata],
) -> bool {
    use arrow_schema::DataType;
    let item = match element {
        fyrr_core::config::DenseElement::F16 => DataType::Float16,
        fyrr_core::config::DenseElement::F32 => DataType::Float32,
    };
    vectors.iter().all(|(name, vector)| {
        schema.field(name).is_some_and(|field| {
            let index = fyrr_core::attributes::vector_index_name(name);
            let stored = match field.data_type() {
                DataType::List(inner) if vector.multi => inner.data_type().clone(),
                other if !vector.multi => other,
                _ => return false,
            };
            field.nullable
                && matches!(
                    stored,
                    DataType::FixedSizeList(inner, dimensions)
                        if u32::try_from(dimensions) == Ok(vector.dimensions)
                            && *inner.data_type() == item
                )
                && indexes
                    .iter()
                    .filter(|i| i.name == index)
                    .all(|i| i.fields == [field.id])
        })
    })
}

/// The checks of `verify_indices` over loaded index metadata. Opening is the
/// only I/O: up to `INDEX_OPEN_CONCURRENCY` opens run at once, in the order the
/// checks consume them, and the checks run in the fixed kind order. The error
/// reported is therefore the one a strictly sequential pass reports: an open or
/// kind failure of an earlier index, or a coverage or compatibility failure of
/// an earlier kind, always wins over anything later.
async fn verify_loaded_indices<F, Fut>(
    indexes: &[lance_table::format::IndexMetadata],
    fragments: &[u32],
    fts_compatible: bool,
    expected: &[(String, String, IndexType)],
    open: F,
) -> Result<(), IndexVerificationError>
where
    F: Fn(String, lance_table::format::IndexMetadata) -> Fut,
    Fut: std::future::Future<Output = Result<IndexType, IndexVerificationError>>,
{
    use futures::StreamExt;
    let mut queued = std::collections::VecDeque::new();
    for (column, name, _) in expected {
        for index in indexes.iter().filter(|i| i.name == *name) {
            queued.push_back((column.clone(), index.clone()));
        }
    }
    let mut opened = futures::stream::FuturesOrdered::new();
    for (column, name, kind) in expected {
        let error = if column == "readers" {
            IndexVerificationError::ReadersIndexMissing
        } else {
            IndexVerificationError::IncompatibleIndex
        };
        if name == Layout::FTS_INDEX && !fts_compatible {
            return Err(IndexVerificationError::IncompatibleIndex);
        }
        for _ in indexes.iter().filter(|i| i.name == *name) {
            while opened.len() < INDEX_OPEN_CONCURRENCY
                && let Some((column, index)) = queued.pop_front()
            {
                opened.push_back(open(column, index));
            }
            let Some(actual) = opened.next().await else {
                unreachable!("one open is queued for every index of every kind");
            };
            if actual? != *kind {
                return Err(error);
            }
        }
        let coverage = coverage(indexes, name);
        if fragments
            .iter()
            .any(|fragment| !coverage.contains(fragment))
        {
            return Err(error);
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "reader/tests.rs"]
mod tests;

#[cfg(test)]
#[path = "reader/tests/fts_partition_tests.rs"]
mod fts_partition_tests;

#[cfg(test)]
#[path = "reader/tests/filter_selection_tests.rs"]
mod filter_selection_tests;

#[cfg(test)]
#[path = "reader/tests/filtered_ann_tests.rs"]
mod filtered_ann_tests;

#[cfg(test)]
#[path = "reader/tests/authorization_cache_tests.rs"]
mod authorization_cache_tests;

#[cfg(test)]
#[path = "reader/tests/row_masks_tests.rs"]
mod row_masks_tests;

#[cfg(all(test, feature = "test-store"))]
#[path = "reader/tests/open_tests.rs"]
mod open_tests;
