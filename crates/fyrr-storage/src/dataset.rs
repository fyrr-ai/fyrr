//! Lance datasets: opening a published version, the sessions they share,
//! and the files and fragments a manifest names.

#[cfg(feature = "writer-support")]
use super::StorageError;
use super::diagnostics;
#[cfg(feature = "test-store")]
use super::test_store;
use fyrr_core::config::Config;
#[cfg(feature = "writer-support")]
use fyrr_core::config::ProcessEnvironment;
use fyrr_core::config::StorageOptions;
use lance::Dataset;
use lance::dataset::builder::DatasetBuilder;
use object_store::path::Path;
use std::sync::Arc;

/// The bytes of the data files of a fragment. A file whose size Lance did not record
/// counts as all the bytes there are.
pub fn data_bytes(fragment: &lance::table::format::Fragment) -> u64 {
    fragment
        .files
        .iter()
        .map(|file| {
            file.file_size_bytes
                .get()
                .map_or(u64::MAX, std::num::NonZero::get)
        })
        .fold(0, u64::saturating_add)
}

type Wrapper = Arc<dyn lance_io::object_store::WrappingObjectStore>;
type WeakWrapper = std::sync::Weak<dyn lance_io::object_store::WrappingObjectStore>;
pub(super) type WrapperCache = std::collections::HashMap<usize, (WeakWrapper, WeakWrapper)>;

/// Chains `outer` in front of `mirror` (or returns `outer` when `mirror` is
/// `None`), caching the resulting wrapper per `mirror` `Arc` address so Lance
/// reuses its store across calls.
pub(super) fn chain_cached(
    cache: &std::sync::OnceLock<std::sync::Mutex<WrapperCache>>,
    outer: Wrapper,
    mirror: Option<Wrapper>,
) -> Wrapper {
    let Some(mirror) = mirror else {
        return outer;
    };
    let mut cache = crate::sync::lock(cache.get_or_init(Default::default));
    cache.retain(|_, (_, wrapped)| wrapped.strong_count() > 0);
    let key = Arc::as_ptr(&mirror) as *const () as usize;
    if let Some((orig, wrapped)) = cache.get(&key)
        && let Some(wrapped) = wrapped.upgrade()
        && orig
            .upgrade()
            .is_some_and(|orig| Arc::ptr_eq(&orig, &mirror))
    {
        return wrapped;
    }
    let wrapped: Wrapper = Arc::new(lance_io::object_store::ChainedWrappingObjectStore::new(
        vec![outer, Arc::clone(&mirror)],
    ));
    cache.insert(key, (Arc::downgrade(&mirror), Arc::downgrade(&wrapped)));
    wrapped
}

pub fn native_store_params(mirror: Option<Wrapper>) -> lance_io::object_store::ObjectStoreParams {
    let mirror = diagnostics::native_wrapper(mirror);
    // A reader-only build enforces read-only at the ObjectStore boundary even
    // when a native Lance handle is opened without a MirrorStore (e.g. unmirrored).
    #[cfg(not(feature = "writer-support"))]
    let mirror = Some(read_only_native_wrapper(mirror));
    // A writer process records what it writes through Lance.
    #[cfg(feature = "writer-support")]
    let mirror = match (super::written::wrapper(), mirror) {
        (Some(recorder), None) => Some(recorder),
        (Some(recorder), Some(mirror)) => Some(Arc::new(
            lance_io::object_store::ChainedWrappingObjectStore::new(vec![recorder, mirror]),
        ) as Wrapper),
        (None, mirror) => mirror,
    };
    #[cfg(feature = "test-store")]
    let mirror = test_store::native_wrapper(mirror);
    lance_io::object_store::ObjectStoreParams {
        object_store_wrapper: mirror,
        ..Default::default()
    }
}

#[cfg(not(feature = "writer-support"))]
fn read_only_native_wrapper(mirror: Option<Wrapper>) -> Wrapper {
    static CHAINED: std::sync::OnceLock<std::sync::Mutex<WrapperCache>> =
        std::sync::OnceLock::new();
    chain_cached(&CHAINED, super::stores::read_only_wrapper(), mirror)
}

/// The Lance URI of the namespace's dataset. A local dataset uses Lance's
/// `file-object-store` scheme: unlike `file`, it sends every read and write
/// through `object_store`, so the reader's mirror sees each request as on S3.
pub fn dataset_uri(config: &Config) -> String {
    let uri = fyrr_core::layout::NamespaceLayout::new(&config.storage.uri, &config.namespace.name)
        .dataset_uri();
    match uri.strip_prefix("file://") {
        Some(path) => format!("file-object-store://{path}"),
        None => uri,
    }
}

/// SQL string literal escaping shared by writer keys and reader predicates.
pub fn sql(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

/// Match every section of a withdrawn document, both when publishing row
/// addresses and when resolving the same keys on another version.
pub fn hidden_predicate(policy: &fyrr_core::publication::PolicyArtifact) -> String {
    policy
        .hidden_documents
        .iter()
        .map(|key| {
            format!(
                "(source_id={} AND root_id={})",
                sql(&key.source_id),
                sql(&key.root_id)
            )
        })
        .collect::<Vec<_>>()
        .join(" OR ")
}

/// Opens the dataset at `uri` pinned to exactly `version`.
pub async fn open_version(
    uri: &str,
    options: StorageOptions,
    version: u64,
    shared: Option<(Arc<lance::session::Session>, Option<Wrapper>)>,
) -> lance::Result<Dataset> {
    let (session, wrapper) = shared.unzip();
    let mut builder = DatasetBuilder::from_uri(uri)
        .with_store_params(native_store_params(wrapper.flatten()))
        .with_storage_options(options.into_map().into_iter().collect())
        .with_version(version);
    if let Some(session) = session {
        builder = builder.with_session(session);
    }
    builder.load().await
}

/// `dataset` without the reader's mirror: the same opened version, metadata
/// and session, over the namespace session's one Lance store. Each request
/// derives its own handle from it with `Dataset::with_object_store_wrappers`,
/// which reuses this store with its client, throttle and lister, so its reads
/// are counted in its own mirror without a store of its own.
pub async fn unmirrored(dataset: &Dataset, options: StorageOptions) -> lance::Result<Dataset> {
    let params = lance_io::object_store::ObjectStoreParams {
        storage_options_accessor: Some(Arc::new(
            lance_io::object_store::StorageOptionsAccessor::with_static_options(
                options.into_map().into_iter().collect(),
            ),
        )),
        ..native_store_params(None)
    };
    let (store, _) = lance_io::object_store::ObjectStore::from_uri_and_params(
        dataset.session().store_registry(),
        dataset.uri(),
        &params,
    )
    .await?;
    Ok(dataset.with_object_store(store, Some(params)))
}

/// The Lance session of each namespace this process writes, by dataset URI,
/// least recently used first, with the incarnation it belongs to. Lance keys
/// index metadata by dataset URI and version, which a namespace created again
/// at the same URI reuses for other rows, so a session never serves another
/// incarnation.
#[cfg(feature = "writer-support")]
type HeldSession = (String, String, Arc<lance::session::Session>);
#[cfg(feature = "writer-support")]
static SESSIONS: std::sync::Mutex<Vec<HeldSession>> = std::sync::Mutex::new(Vec::new());
#[cfg(feature = "writer-support")]
const SESSIONS_MAX: usize = 4;
#[cfg(feature = "writer-support")]
const SESSION_INDEX_BYTES: usize = 32 * 1024 * 1024;
#[cfg(feature = "writer-support")]
const SESSION_METADATA_BYTES: usize = 16 * 1024 * 1024;

/// The session that every open and commit of `incarnation` at `uri` shares.
/// The indexes it caches hold I/O tasks of the runtime that opened them, so a
/// process that drops its runtime opens with [`pinned_with`] instead.
#[cfg(feature = "writer-support")]
pub fn session(uri: &str, incarnation: &str) -> Result<Arc<lance::session::Session>, StorageError> {
    let mut held = SESSIONS
        .lock()
        .map_err(|_| StorageError::StorageUnavailable)?;
    let at = held.iter().position(|(held, ..)| held == uri);
    let session = match at.map(|at| held.remove(at)) {
        Some((_, of, session)) if of == incarnation => session,
        _ => Arc::new(lance::session::Session::new(
            SESSION_INDEX_BYTES,
            SESSION_METADATA_BYTES,
            Arc::default(),
        )),
    };
    if held.len() >= SESSIONS_MAX {
        held.remove(0);
    }
    held.push((uri.to_owned(), incarnation.to_owned(), session.clone()));
    Ok(session)
}

#[cfg(feature = "writer-support")]
pub async fn pinned(
    config: &Config,
    head: &fyrr_core::publication::ServingHead,
) -> Result<Dataset, StorageError> {
    let session = session(&dataset_uri(config), &head.incarnation)?;
    pinned_with(config, head, Some(session)).await
}

/// [`pinned`] with `session`, or with one of its own.
#[cfg(feature = "writer-support")]
pub async fn pinned_with(
    config: &Config,
    head: &fyrr_core::publication::ServingHead,
    session: Option<Arc<lance::session::Session>>,
) -> Result<Dataset, StorageError> {
    open_version(
        &dataset_uri(config),
        config
            .storage
            .object_store_options(&ProcessEnvironment)
            .map_err(|_| StorageError::StorageConfigurationInvalid)?,
        head.content
            .as_ref()
            .ok_or(StorageError::PublicationUnavailable)?
            .lance_version,
        session.map(|session| (session, None)),
    )
    .await
    .map_err(|_| StorageError::StorageUnavailable)
}

#[cfg(feature = "writer-support")]
pub fn data_paths(dataset: &Dataset) -> std::collections::BTreeSet<String> {
    fragment_paths(&dataset.manifest().fragments)
}

/// The data and deletion files of `fragments`, relative to the dataset root.
/// A deletion vector Lance keeps inline in the manifest has no file.
#[cfg(feature = "writer-support")]
pub(super) fn fragment_paths(
    fragments: &[lance_table::format::Fragment],
) -> std::collections::BTreeSet<String> {
    let mut paths = std::collections::BTreeSet::new();
    for fragment in fragments {
        for file in &fragment.files {
            paths.insert(format!("data/{}", file.path));
        }
        if let Some(deletion) = fragment.deletion_file.as_ref().filter(|d| !d.is_inline()) {
            paths.insert(lance_table::io::deletion::relative_deletion_file_path(
                fragment.id,
                deletion,
            ));
        }
    }
    paths
}
/// The size of each file of a manifest's inventory, by its path.
#[cfg(feature = "writer-support")]
pub fn file_sizes(files: &[fyrr_core::envelope::FileRef]) -> std::collections::HashMap<&str, u64> {
    files
        .iter()
        .map(|file| (file.path.as_str(), file.size_bytes))
        .collect()
}

/// The live rows of a fragment and the bytes of its data files, whose sizes
/// `sizes` holds; deletion files and indexes count no bytes.
// shortcut: a fragment whose row count its Lance manifest does not state counts
// no rows; Lance states it for every fragment it writes. Upgrade when a
// dataset written by another tool is served.
#[cfg(feature = "writer-support")]
pub fn fragment_extent(
    fragment: &lance_table::format::Fragment,
    sizes: &std::collections::HashMap<&str, u64>,
) -> (u64, u64) {
    let rows = fragment.num_rows().unwrap_or(0) as u64;
    let bytes = fragment
        .files
        .iter()
        .map(|file| {
            sizes
                .get(format!("data/{}", file.path).as_str())
                .copied()
                .unwrap_or(0)
        })
        .sum();
    (rows, bytes)
}

/// The object `relative`, a path with `/`, below `root`. Never build it from the
/// text of `root`: a local root holds the characters of its directory as they are,
/// and `Path::from` encodes some of them, such as `é`, `%` and `~`, once more.
pub fn object_path(root: &Path, relative: &str) -> Path {
    relative.split('/').fold(root.clone(), Path::join)
}

#[cfg(feature = "writer-support")]
pub fn relative_path(path: &Path, root: &Path) -> String {
    path.prefix_match(root).map_or_else(
        || path.to_string(),
        |parts| {
            parts
                .map(|part| part.as_ref().to_owned())
                .collect::<Vec<_>>()
                .join("/")
        },
    )
}

pub fn coverage(
    indexes: &[lance_table::format::IndexMetadata],
    name: &str,
) -> std::collections::BTreeSet<u32> {
    indexes
        .iter()
        .filter(|i| i.name == name)
        .flat_map(|i| i.fragment_bitmap.iter().flat_map(|bitmap| bitmap.iter()))
        .collect()
}

#[cfg(all(test, not(feature = "writer-support")))]
mod read_only_tests {
    use super::*;
    use arrow_array::{Int64Array, RecordBatch, RecordBatchIterator};
    use arrow_schema::{DataType, Field, Schema};
    use futures::{StreamExt, stream};
    use lance_io::object_store::WrappingObjectStore;
    use object_store::{
        CopyOptions, Error, ObjectStore, ObjectStoreExt, PutMultipartOptions, PutOptions,
        PutPayload, memory::InMemory, path::Path,
    };

    #[derive(Debug)]
    struct DummyPaginated;
    #[async_trait::async_trait]
    impl object_store::list::PaginatedListStore for DummyPaginated {
        async fn list_paginated(
            &self,
            _: Option<&str>,
            _: object_store::list::PaginatedListOptions,
        ) -> object_store::Result<object_store::list::PaginatedListResult> {
            unimplemented!()
        }
    }

    #[derive(Debug)]
    struct PassThroughWrapper;
    impl WrappingObjectStore for PassThroughWrapper {
        fn wrap(&self, _: &str, original: Arc<dyn ObjectStore>) -> Arc<dyn ObjectStore> {
            original
        }
        fn wrap_paginated(
            &self,
            _: &str,
            original: Arc<dyn object_store::list::PaginatedListStore>,
        ) -> Option<Arc<dyn object_store::list::PaginatedListStore>> {
            Some(original)
        }
    }

    async fn assert_refuses_mutations(store: &dyn ObjectStore) {
        let target = Path::from("ro-probe.json");
        let other = Path::from("ro-other.json");
        assert!(matches!(
            store
                .put_opts(
                    &target,
                    PutPayload::from_static(b"{}"),
                    PutOptions::default(),
                )
                .await,
            Err(Error::NotSupported { .. })
        ));
        assert!(matches!(
            store
                .put_multipart_opts(&target, PutMultipartOptions::default())
                .await,
            Err(Error::NotSupported { .. })
        ));
        let target_for_delete = target.clone();
        let deleted: Vec<object_store::Result<Path>> = store
            .delete_stream(stream::once(async move { Ok(target_for_delete) }).boxed())
            .collect()
            .await;
        assert_eq!(deleted.len(), 1);
        assert!(matches!(deleted[0], Err(Error::NotSupported { .. })));
        assert!(matches!(
            store.delete(&target).await,
            Err(Error::NotSupported { .. })
        ));
        assert!(matches!(
            store
                .copy_opts(&target, &other, CopyOptions::default())
                .await,
            Err(Error::NotSupported { .. })
        ));
        assert!(matches!(
            store.rename(&target, &other).await,
            Err(Error::NotSupported { .. })
        ));
    }

    #[tokio::test]
    async fn unmirrored_and_composed_native_stores_refuse_mutations_in_reader_only_build() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from_iter_values([1]))],
        )
        .unwrap();
        let uri = format!("memory://ro-unmirrored-{}", std::process::id());
        let dataset = Dataset::write(
            RecordBatchIterator::new(vec![Ok(batch)], schema),
            &uri,
            None,
        )
        .await
        .unwrap();
        let loaded = fyrr_core::config::parse(
            "[namespace]\nname='ro-unmirrored'\n[storage]\nuri='file:///tmp'\n\
             [embedding]\nendpoint='http://127.0.0.1:9/v1'\n",
        )
        .unwrap();
        let options = loaded
            .config
            .storage
            .object_store_options(&fyrr_core::config::ProcessEnvironment)
            .unwrap();
        let ro = unmirrored(&dataset, options).await.unwrap();
        let store = ro.object_store(None).await.unwrap();
        assert_refuses_mutations(store.inner.as_ref()).await;

        // Composed `[read_only, mirror]` preserves Arc identity across calls,
        // preserves paginated listing, still allows reads, and refuses mutations.
        let inner_wrapper: Arc<dyn WrappingObjectStore> = Arc::new(PassThroughWrapper);
        let first = native_store_params(Some(Arc::clone(&inner_wrapper)))
            .object_store_wrapper
            .unwrap();
        let second = native_store_params(Some(Arc::clone(&inner_wrapper)))
            .object_store_wrapper
            .unwrap();
        assert!(
            Arc::ptr_eq(&first, &second),
            "composed read-only wrapper must preserve Arc identity across calls"
        );
        assert!(
            first
                .wrap_paginated("mem", Arc::new(DummyPaginated))
                .is_some(),
            "composed read-only wrapper must preserve paginated listing"
        );
        let backing = Arc::new(InMemory::new());
        let readable = Path::from("existing.json");
        backing
            .put(&readable, PutPayload::from_static(b"ok"))
            .await
            .unwrap();
        let composed = first.wrap("mem", backing);
        let bytes = composed
            .get(&readable)
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        assert_eq!(bytes.as_ref(), b"ok");
        assert_refuses_mutations(composed.as_ref()).await;
    }
}
