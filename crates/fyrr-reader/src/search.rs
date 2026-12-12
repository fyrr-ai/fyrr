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
    Selection, compose,
};
use crate::routing::take_probes;
use crate::storage::*;
use arrow_array::{Array, Float32Array, RecordBatch, StringArray, UInt32Array, UInt64Array};
use futures::TryStreamExt;
use fyrr_core::attributes::{
    AttributeIndex, AttributeIndexes, AttributeSchema, IndexOption, possible_indexes,
};
use fyrr_core::config::{Config, ProcessEnvironment};
use fyrr_core::http_api::QueryRequest;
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

pub(crate) struct DenseCompletion {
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

// Shared host resources: the namespace's control store and root, one
// session/cache envelope, mirror and process caches.
type SharedReaderResources = (
    (Arc<dyn object_store::ObjectStore>, Path),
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
#[derive(Clone, Debug)]
pub(crate) struct FilterSelection {
    pub(crate) predicate: String,
    /// Shared with a lexical lane that runs while the dense lane routes.
    pub(crate) eligible: Arc<RowAddrMask>,
    /// `eligible` holds rows that `predicate` does not describe (`contains`), so
    /// a scan by predicate must also take the mask.
    pub(crate) masked: bool,
}

/// A content pin and the authorization artifacts used to admit its queries.
/// Not `Clone`: every copy of a generation is made by `request`, which the
/// scheduler takes a place for among the copies its memory reservation counts.
#[derive(Debug)]
pub struct PreparedReader {
    #[cfg(test)]
    pub(crate) test_hooks: Arc<crate::serve::TestHooks>,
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
    /// The binding's admission, shared with the subject cache.
    pub(crate) admission: Arc<Admission>,
    /// Whether `admission` is the one of the certified grant. While it is not,
    /// `admission` is empty or holds the page of the last listing.
    rows_admitted: bool,
    /// Whether this reader may route by the admission's partition maps.
    maps_enabled: bool,
    fallback_probes: usize,
    // Native v2 reconstruction allocates scratch per root. Subjects and workers
    // share these publication-bound roots; admissions are immutable and shared.
    // `Some(None)` records an over-budget settlement so siblings never pin roots.
    pub(crate) vector_roots: Arc<tokio::sync::OnceCell<Option<VectorRoots>>>,
    pub(crate) mirror: Arc<MirrorStore>,
    pub(crate) shared: Arc<PublicationResources>,
    pub(crate) generation_state: GenerationState,
    pub(crate) generation_id: Arc<()>,
    pub(crate) preparation_budget: crate::generation::MemoryPool,
    pub(crate) preparation_reservation: Arc<PreparationReservation>,
    pub(crate) reranker: Option<Arc<crate::rerank::Reranker>>,
    pub(crate) query_embeddings: Arc<embedding::QueryEmbeddings>,
    pub(crate) control_store: Arc<dyn object_store::ObjectStore>,
    pub(crate) control_backend: Arc<dyn object_store::ObjectStore>,
    pub(crate) control_root: Path,
    pub(crate) current: RequestState,
}

/// Opened once per publication and shared by every request and warming copy.
/// A cold-to-warm upgrade can replace the reservation and vector roots
/// independently, so those stay on the reader.
#[derive(Debug)]
pub(crate) struct PublicationResources {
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
    /// The tokenizers of the publication's analyzers, shared by its workers.
    pub(crate) tokenizers: crate::excerpt::Tokenizers,
    pub(crate) mirror_pin: Arc<MirrorLease>,
    pub(crate) native_session: Arc<NativeSession>,
}

impl PublicationResources {
    fn new(
        unmirrored: Arc<Dataset>,
        indexes: Arc<Vec<lance_table::format::IndexMetadata>>,
        mirror_pin: Arc<MirrorLease>,
        native_session: Arc<NativeSession>,
    ) -> Arc<Self> {
        Arc::new(Self {
            unmirrored,
            indexes,
            content_rows: ContentRows::default(),
            fts_indexes: FtsIndexCache::default(),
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
    /// Per-lane stage keys of the current search while recording
    /// (`record_stages`); `None` otherwise.
    #[cfg(test)]
    stage_trace: Option<serde_json::Value>,
    pub(crate) admission_build_us: u64,
    pub(crate) filter: Option<FilterSelection>,
    pub(crate) response_claim: Option<Arc<tokio::sync::OwnedSemaphorePermit>>,
    pub(crate) execution_slot: Option<Arc<crate::serve::ExecutionSlot>>,
    /// A request copy's place among the copies the scheduler keeps alive.
    pub(crate) copy_claim: Option<Arc<tokio::sync::OwnedSemaphorePermit>>,
    /// The grant of the request currently running on this reader copy, set
    /// before tool execution and cleared immediately after.
    pub(crate) grant: Option<crate::auth::RequestGrant>,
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
    /// Dedicated mirror handle shared by all operations on `segments` so no
    /// worker's live request counters are ever pinned to shared roots.
    pub(crate) mirror: MirrorStore,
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
pub(crate) use hydrate::ConnectorColumns;
#[path = "reader/lexical.rs"]
mod lexical;
#[cfg(test)]
pub(crate) use lexical::open_fts_stats;
use lexical::{FUZZY_CHECKS, FtsIndexCache, FuzzyRights, TextMatch};
#[path = "reader/open.rs"]
mod open;
#[path = "reader/query.rs"]
mod query;
#[path = "reader/recall.rs"]
mod recall;
#[path = "reader/report.rs"]
mod report;
#[path = "reader/verification.rs"]
mod verification;

pub(crate) use crate::retrieval::{SelectedHit, select_hits};
pub(crate) use authorization::{
    AUTHORIZATION_CACHE_MAX_BYTES, Admission, AuthorizationCache, ContentRows, PartitionMap,
};
#[cfg(test)]
use authorization::{AuthorizationCacheKey, CachedAdmission};
pub(crate) use recall::RecallSample;
#[cfg(test)]
use recall::recall_at_k;
use verification::INDEX_OPEN_CONCURRENCY;
#[cfg(all(test, feature = "test-store"))]
use verification::{INDEX_KINDS, attribute_columns_match, expected_indexes, verify_loaded_indices};
pub use verification::{attribute_indexes, verify_indices};

#[cfg(test)]
#[path = "reader/tests.rs"]
mod tests;
#[cfg(test)]
pub(crate) use tests::synthetic_reader;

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
