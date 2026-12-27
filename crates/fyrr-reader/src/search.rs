//! Permission-aware partition selection with Lance native search and refinement.
use crate::telemetry::{emit, micros};
use fyrr_core::layout::NamespaceLayout as Layout;
use fyrr_core::limits::record_revision;

use crate::embedding::{self, digest};
use crate::error::*;
use crate::generation::{
    AUTHORIZATION_CACHE_MAX_BYTES, GenerationState, MemoryPool, NativeSession,
    PreparationReservation,
};
use crate::head_cache::{ArtifactCache, HeadCache};
use crate::mirror::{MirrorLease, MirrorRequest, MirrorStore};
use crate::retrieval::{
    Bonus, Candidate, DENSE_CANDIDATES, LEXICAL_CANDIDATES, RESCORE_INITIAL, RESCORE_MAXIMUM,
    RESCORED_ROWS, Selection, compose,
};
use crate::routing::take_probes;
use arrow_array::{Array, Float32Array, RecordBatch, StringArray, UInt32Array, UInt64Array};
use futures::TryStreamExt;
use fyrr_core::attributes::{
    AttributeIndex, AttributeIndexes, AttributeSchema, IndexOption, possible_indexes,
};
use fyrr_core::config::{Config, Namespace, PersistedSettings, ProcessEnvironment};
use fyrr_core::http_api::QueryRequest;
use fyrr_core::identity::IndexedIdentity;
use fyrr_core::mcp::*;
use fyrr_core::publication::*;
use fyrr_storage::*;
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

struct DenseCompletion {
    vector: Vec<f32>,
    rows: Vec<u64>,
    // Exact, pre-fusion dense distances for ties outside the flat reference.
    top_distances: [f64; 10],
    predicate: String,
}
impl DenseCompletion {
    fn new(vector: Vec<f32>, dense: &[Candidate], predicate: String) -> Self {
        let mut top_distances = [f64::INFINITY; 10];
        for (distance, row) in top_distances.iter_mut().zip(dense) {
            *distance = -row.score;
        }
        Self {
            vector,
            rows: dense
                .iter()
                .take(DENSE_CANDIDATES)
                .map(|row| row.row_id)
                .collect(),
            top_distances,
            predicate,
        }
    }
}

/// Required adapter for Lance's native prefilter ABI; no authorization logic lives here.
struct RowAdmission(Arc<RowAddrMask>);
#[async_trait::async_trait]
impl lance_index::prefilter::FilterLoader for RowAdmission {
    async fn load(self: Box<Self>) -> lance::Result<Arc<RowAddrMask>> {
        Ok(self.0)
    }
}

/// Shared by every publication of one open namespace. This mirror is bound
/// to the dataset only. Each publication adds its own file checks, and each
/// request gets independent I/O counters.
#[derive(Debug)]
#[cfg_attr(test, derive(Clone))]
pub(crate) struct NamespaceResources {
    /// Process configuration for this name, shared across policy changes.
    pub(crate) config: Arc<Config>,
    pub(crate) budget: MemoryPool,
    pub(crate) mirror: MirrorStore,
    pub(crate) control_backend: Arc<dyn object_store::ObjectStore>,
    /// For opens and version checks. Workers wrap the backend with their own counters.
    pub(crate) control_store: Arc<dyn object_store::ObjectStore>,
    pub(crate) control_root: Path,
    pub(crate) listing: Option<NamespaceListing>,
    pub(crate) head_cache: HeadCache,
    pub(crate) policy_cache: ArtifactCache<PolicyArtifact>,
    pub(crate) identity_cache: ArtifactCache<IndexedIdentity>,
    pub(crate) admission_cache: Arc<std::sync::Mutex<AuthorizationCache>>,
    // Replay the active selection without competing with subject admission.
    vector_slot: std::sync::Weak<tokio::sync::RwLock<Option<filtered_vectors::Vectors>>>,
    vector_capacity: usize,
    vector_fill: Arc<std::sync::Mutex<Option<filtered_vectors::GrantFill>>>,
    /// One permit for each copy a generation reserves memory for (`scan_turn`).
    scans: Arc<tokio::sync::Semaphore>,
}

/// A scalar filter can be replayed as SQL. A text match can only be
/// replayed with its rows, even when SQL narrowed the rows first.
#[derive(Debug)]
pub(crate) enum FilterSelection {
    Sql {
        predicate: String,
        eligible: Arc<RowAddrMask>,
    },
    Masked {
        predicate: Option<String>,
        eligible: Arc<RowAddrMask>,
    },
}

/// A content pin and the authorization artifacts used to admit its queries.
/// Not `Clone`: every copy of a generation is made by `request`, which the
/// scheduler takes a place for among the copies its memory reservation counts.
#[derive(Debug)]
pub struct PreparedReader {
    #[cfg(test)]
    pub(crate) test_hooks: Arc<crate::serve::TestHooks>,
    pub(crate) namespace: Arc<NamespaceResources>,
    pub(crate) dataset: Arc<Dataset>,
    pub manifest: Arc<ContentManifest>,
    /// The last head this copy checked. Refresh replaces the handle, leaving
    /// snapshots held by other requests and in-flight calls unchanged.
    pub(crate) head: Arc<ServingHead>,
    policy: Arc<PolicyArtifact>,
    identity: Arc<IndexedIdentity>,
    scope: scope::RequestScope,
    pub(crate) rows: RowSelection,
    fallback_probes: usize,
    pub(crate) mirror: Arc<MirrorStore>,
    pub(crate) generation: Arc<Generation>,
    /// A worker observes a failed settlement independently of its siblings.
    pub(crate) generation_state: GenerationState,
    pub(crate) control_store: Arc<dyn object_store::ObjectStore>,
    pub(crate) current: RequestState,
}

/// One activation of a publication. Its Arc identifies the workers that
/// may teach the template, even when warming reuses the same publication.
#[derive(Debug)]
pub(crate) struct Generation {
    public_rows: tokio::sync::OnceCell<Arc<Admission>>,
    public_route: tokio::sync::OnceCell<Arc<Admission>>,
    // Drop the roots before the session and the reservation paying for them.
    // Some(None) records a failed settlement for every worker.
    roots: Arc<tokio::sync::OnceCell<Option<VectorRoots>>>,
    pub(crate) publication: Arc<PublicationResources>,
    pub(crate) reservation: Arc<PreparationReservation>,
}

impl Generation {
    fn new(
        publication: Arc<PublicationResources>,
        reservation: Arc<PreparationReservation>,
    ) -> Arc<Self> {
        Arc::new(Self {
            public_rows: Default::default(),
            public_route: Default::default(),
            roots: Arc::default(),
            publication,
            reservation,
        })
    }

    fn roots(&self) -> Option<&VectorRoots> {
        self.roots.get().and_then(Option::as_ref)
    }
}

/// Keep the live clients across a handover without pinning the old dataset,
/// its session or its memory reservation. Query caches stay namespace-local.
#[derive(Clone, Debug)]
pub(crate) struct Providers {
    pub(crate) reranker: Option<Arc<crate::provider::rerank::Reranker>>,
    pub(crate) query_embeddings: Option<Arc<embedding::QueryEmbeddings>>,
}

/// Opened once per publication and shared across warm upgrades.
#[derive(Debug)]
pub(crate) struct PublicationResources {
    /// Resolved once from the policy checked against this manifest.
    config: Namespace,
    pub(crate) providers: Providers,
    /// The generation's dataset without the mirror, whose Lance store every
    /// worker of the namespace's session shares.
    pub(crate) unmirrored: Arc<Dataset>,
    pub(crate) indexes: Arc<Vec<lance_table::format::IndexMetadata>>,
    /// The content rows of this publication's version, counted once for all its
    /// workers (see `AuthorizationCache::content_rows`): a cache that drops its
    /// cell for a newer version does not make another query of this one count
    /// again.
    pub(crate) content_rows: ContentRows,
    /// Publication-scoped full-text scan statistics, shared by this
    /// publication's workers and dropped with them.
    pub(crate) fts_indexes: FtsIndexCache,
    pub(crate) contains_scans: crate::tools::ContainsScans,
    /// The tokenizers of the publication's analyzers, shared by its workers.
    pub(crate) tokenizers: crate::excerpt::Tokenizers,
    pub(crate) mirror_pin: Arc<MirrorLease>,
    pub(crate) native_session: Arc<NativeSession>,
}

impl PreparedReader {
    pub(crate) fn published(&self) -> &Namespace {
        &self.generation.publication.config
    }

    /// A turn for one scan that can hold more memory than a search is priced
    /// at: searches beyond the reserved copies never add to such scans. A
    /// request runs one at a time and waits for nothing else while it does.
    pub(crate) async fn scan_turn(&self) -> Result<tokio::sync::SemaphorePermit<'_>> {
        self.namespace.scans.acquire().await.map_err(|_| Busy)
    }

    pub(crate) fn providers(&self) -> &Providers {
        &self.generation.publication.providers
    }
}

impl PublicationResources {
    fn new(
        config: Namespace,
        providers: Providers,
        unmirrored: Arc<Dataset>,
        indexes: Arc<Vec<lance_table::format::IndexMetadata>>,
        mirror_pin: Arc<MirrorLease>,
        native_session: Arc<NativeSession>,
    ) -> Arc<Self> {
        Arc::new(Self {
            config,
            providers,
            unmirrored,
            indexes,
            content_rows: ContentRows::default(),
            fts_indexes: FtsIndexCache::default(),
            contains_scans: Default::default(),
            tokenizers: crate::excerpt::Tokenizers::default(),
            mirror_pin,
            native_session,
        })
    }
}

/// A request copy starts empty even when its source holds a grant,
/// a filter or permits for an in-flight request.
#[derive(Debug, Default)]
pub(crate) struct RequestState {
    pub(crate) chatgpt_search: bool,
    pub(crate) chatgpt_place: Option<String>,
    pub(crate) public: bool,
    pub(crate) admission_build_us: u64,
    /// Nonempty rankings before deduplication or fusion. Listings and empty
    /// selections skip ranking entirely.
    pub(crate) ranked_hits: Option<u32>,
    pub(crate) filter: Option<FilterSelection>,
    pub(crate) response_claim: Option<Arc<tokio::sync::OwnedSemaphorePermit>>,
    pub(crate) execution_slot: Option<Arc<crate::sync::ExecutionSlot>>,
    /// What a request copy holds for its memory while it lives: a place among
    /// the copies its generation reserved, or a claim of its own.
    pub(crate) copy_claim: Option<Arc<tokio::sync::OwnedSemaphorePermit>>,
    /// The grant of the request currently running on this reader copy, set
    /// before tool execution and cleared immediately after.
    pub(crate) grant: Option<crate::auth::RequestGrant>,
    /// The version check of this strong read has not ended, or had not when
    /// its search started: the search reads no head, policy or identity from
    /// storage and is refused once the held head names other rights. The files
    /// it reads are local, because warming put them there and the pin keeps
    /// them.
    pub(crate) early: bool,
    /// Whether the request has read its grant in `request_prologue`. Nothing
    /// before that depends on a selected row.
    pub(crate) granted: bool,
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
    /// The native session has the full cache budget for this publication.
    pub(crate) cache_fits: bool,
    /// Only immutable model data survives a query. Compare on first use, off the
    /// publication path, and never carry a ranking or a mask across queries.
    pub(crate) same_routing: std::sync::OnceLock<bool>,
    /// Only spend unused table bytes. Never claim pages from the next generation.
    pub(crate) centroid_budget: std::sync::OnceLock<u64>,
    pub(crate) centroids: Arc<crate::routing::CachedCentroids>,
    /// Dedicated mirror handle shared by all operations on `segments` so no
    /// worker's live request counters are ever pinned to shared roots.
    pub(crate) mirror: MirrorStore,
    /// `None` when the table cannot stand for the row-by-row walk (see
    /// [`row_masks::SegmentTable::add`]): every grant then walks by row.
    pub(crate) table: tokio::sync::OnceCell<Option<Arc<Vec<row_masks::SegmentTable>>>>,
}
impl Drop for VectorRoots {
    fn drop(&mut self) {
        // Release any reclaimable centroid permit while strong references still
        // exist so a concurrent reclaim never sees a dead Weak before Drop runs.
        self.centroids.evict();
    }
}
impl std::ops::Deref for VectorRoots {
    type Target = Vec<Arc<dyn VectorIndex>>;
    fn deref(&self) -> &Self::Target {
        &self.segments
    }
}

/// Coarse I/O presence collector passed to Lance vector-index reads on shared
/// `VectorRoots`, so pure Lance `index_cache` hits (`read_iops() == 0`) always
/// attribute 0 even under concurrent cold misses on the same generation.
pub(crate) struct DenseSearchMetrics(lance_io::scheduler::IoStats);
impl DenseSearchMetrics {
    pub(crate) fn new() -> Self {
        Self(lance_io::scheduler::IoStats::new())
    }

    pub(crate) fn read_iops(&self) -> u64 {
        self.0.snapshot().iops
    }
}
impl lance_index::metrics::MetricsCollector for DenseSearchMetrics {
    fn record_parts_loaded(&self, _: usize) {}
    fn record_index_loads(&self, _: usize) {}
    fn record_comparisons(&self, _: usize) {}
    fn io_stats(&self) -> Option<lance_io::scheduler::IoStats> {
        Some(self.0.clone())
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

pub(crate) mod row_masks;
mod scope;

mod authorization;
mod authorization_cache;
mod dense;
mod filtered_vectors;
mod hydrate;
pub(crate) use hydrate::ConnectorColumns;
mod lexical;
#[cfg(test)]
pub(crate) use lexical::open_fts_stats;
use lexical::{FUZZY_CHECKS, FtsIndexCache, FuzzyRights, LexicalTarget, TextMatch};
mod open;
mod query;
mod ranking;
mod recall;
mod report;
mod rerank;
mod verification;

pub(crate) use crate::retrieval::{SelectedHit, select_hits};
use authorization::{Admission, PartitionMap, RowSelection};
#[cfg(test)]
use authorization_cache::CachedAdmission;
use authorization_cache::{AuthorizationCache, AuthorizationCacheKey, ContentRows};
#[cfg(test)]
use recall::recall_at_k;
use verification::INDEX_OPEN_CONCURRENCY;
#[cfg(all(test, feature = "test-store"))]
use verification::{INDEX_KINDS, attribute_columns_match, expected_indexes, verify_loaded_indices};
pub use verification::{attribute_indexes, verify_indices};

#[cfg(test)]
mod tests;
#[cfg(test)]
pub(crate) use tests::synthetic_reader;

#[cfg(test)]
mod fts_partition_tests;

#[cfg(test)]
mod filter_selection_tests;

#[cfg(test)]
mod filtered_ann_tests;

#[cfg(test)]
pub(crate) mod authorization_cache_tests;

#[cfg(test)]
mod row_masks_tests;

#[cfg(all(test, feature = "test-store"))]
mod open_tests;
