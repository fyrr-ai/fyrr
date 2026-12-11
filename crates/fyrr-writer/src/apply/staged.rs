//! The checks of what an envelope staged: its files, its table and its rows.
use super::strings;
use crate::prepare::ObjectPin;
use crate::{Result, WriterError};
use arrow_array::{Array, FixedSizeListArray, RecordBatch};
use futures::stream::BoxStream;
use fyrr_core::config::Config;
use fyrr_core::envelope::{
    ContentPayload, DocumentIntent, EnvelopePayload, FileRef, PreparedEnvelope,
    TABLE_SCHEMA_VERSION,
};
use fyrr_reader::storage::namespace_store;
use lance::Dataset;
use lance::io::WrappingObjectStore;
use lance::table::format::Fragment;
use object_store::path::{Path, PathPart};
use object_store::{
    CopyOptions, GetOptions, GetRange, GetResult, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions,
};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::Arc;

/// What it means that the rows of `envelope` cannot be read now. That refuses no write
/// of the API. A connector's envelope is refused and prepared again: it waits for days,
/// and would hold the other sources that long. With `retry`, of the first publication
/// of connectors, which a refusal fails whole, the commit is tried again.
fn unread(envelope: &PreparedEnvelope, retry: bool) -> WriterError {
    match retry || envelope.source_id == fyrr_core::connector::API_SOURCE_ID {
        true => WriterError::StorageUnavailable,
        false => WriterError::ChangedRowsInvalid,
    }
}
/// Parses every fragment of `payload` and checks that Lance reads only the
/// files it bound: no other data file, no base path, no deletion file and no
/// overlay. Reads nothing from storage.
pub(crate) fn check_fragments(payload: &ContentPayload) -> Result<Vec<Fragment>> {
    let mut fragments = Vec::with_capacity(payload.fragments.len());
    for fragment in &payload.fragments {
        let lance: Fragment = serde_json::from_value(fragment.lance_fragment.clone())
            .map_err(|_| WriterError::ChangedRowsInvalid)?;
        if !reads_only(&lance, &fragment.files) {
            return Err(WriterError::ChangedRowsInvalid);
        }
        fragments.push(lance);
    }
    Ok(fragments)
}

/// The Lance fragments of `payload`, after checking that its files are those it
/// bound and that Lance reads only them: no other data file, no base path, no
/// deletion file and no overlay. The fragments are judged on their parsed
/// metadata; only the files are read.
pub(crate) async fn verify_files(
    config: &Config,
    envelope: &PreparedEnvelope,
    payload: &ContentPayload,
    retry: bool,
) -> Result<Vec<Fragment>> {
    let (store, root) = namespace_store(config)?;
    let fragments = check_fragments(payload)?;
    for fragment in &payload.fragments {
        let paths: Vec<_> = fragment
            .files
            .iter()
            .map(|file| file.path.clone())
            .collect();
        let (files, binding) = crate::prepare::bind_files(store.as_ref(), &root, &paths, None)
            .await
            .map_err(|error| match error {
                // It was read when it was written, and storage shows a written file
                // from then on: it was deleted.
                object_store::Error::NotFound { .. } => WriterError::ChangedRowsInvalid,
                _ => unread(envelope, retry),
            })?;
        if files != fragment.files || fragment.digest != binding {
            return Err(WriterError::ChangedRowsInvalid);
        }
    }
    Ok(fragments)
}
/// Whether Lance reads `fragment` from exactly `files`, in their order: the data
/// files the worker wrote under `data/`, and nothing else.
fn reads_only(fragment: &Fragment, files: &[FileRef]) -> bool {
    fragment.deletion_file.is_none()
        && fragment.overlays.is_empty()
        && fragment.files.len() == files.len()
        && fragment.files.iter().zip(files).all(|(read, bound)| {
            read.base_id.is_none() && staged_name(&bound.path) == Some(read.path.as_str())
        })
}
/// The name under `data/` of a staged file's `path`, if it is one the committer
/// takes and a purge deletes: one name directly under `data/` that object
/// storage keeps as it is, without `..`. Lance joins a name as one path segment,
/// a bound path splits it at each `/`, and the publication's inventory compares
/// listed objects with the name as written.
pub(crate) fn staged_name(path: &str) -> Option<&str> {
    path.strip_prefix("data/").filter(|name| {
        !name.is_empty() && !name.contains("..") && PathPart::from(*name).as_ref() == *name
    })
}
/// Whether this build commits `payload`: fragments of its table major and,
/// once the table exists, a table that holds connector maps in their rows.
/// Anything else was written before table 2.0, and its namespace is
/// recreated, never upgraded.
pub(crate) fn check_table(payload: &ContentPayload, dataset: Option<&Dataset>) -> Result<()> {
    if payload.table_schema_version.major != TABLE_SCHEMA_VERSION.major
        || dataset.is_some_and(|dataset| dataset.schema().field("connector_map").is_none())
    {
        return Err(WriterError::NamespaceLayoutOld);
    }
    Ok(())
}
/// Staged Lance fragments together with the exact object-store version identity
/// (`e_tag`, `version`, `size`) captured by the `GET` that verified their
/// digests, so the subsequent Lance scan cannot read a replaced object.
#[derive(Debug)]
pub(crate) struct VerifiedFragments {
    fragments: Vec<Fragment>,
    pins: BTreeMap<Path, ObjectPin>,
}

/// Verifies `payload`'s staged files through `dataset`'s own `ObjectStore` and
/// returns the parsed fragments along with each file's `(e_tag, version, size)`
/// pin so [`verified_staged_fragments`] binds the Lance scan to the exact
/// object version whose digest matched.
pub(crate) async fn verify_files_in(
    dataset: &Dataset,
    envelope: &PreparedEnvelope,
    payload: &ContentPayload,
    retry: bool,
) -> Result<VerifiedFragments> {
    let fragments = check_fragments(payload)?;
    let store = dataset
        .object_store(None)
        .await
        .map_err(|_| unread(envelope, retry))?
        .inner
        .clone();
    let data_dir = dataset.data_dir();
    let mut pins = BTreeMap::new();
    for fragment in &payload.fragments {
        let mut files = Vec::with_capacity(fragment.files.len());
        let mut bound = Vec::new();
        for file in &fragment.files {
            let Some(name) = staged_name(&file.path) else {
                return Err(WriterError::ChangedRowsInvalid);
            };
            let location = data_dir.clone().join(name);
            let (file_digest, size_bytes, pin) =
                crate::prepare::streamed_digest_pinned(store.as_ref(), &location)
                    .await
                    .map_err(|error| match error {
                        object_store::Error::NotFound { .. } => WriterError::ChangedRowsInvalid,
                        _ => unread(envelope, retry),
                    })?;
            // Fail closed if storage returns neither an ETag nor a version ID,
            // since later scan reads could not be pinned to the verified bytes.
            if pin.e_tag.is_none() && pin.version.is_none() {
                return Err(WriterError::ChangedRowsInvalid);
            }
            if let Some(previous) = pins.insert(location, pin.clone())
                && previous != pin
            {
                return Err(WriterError::ChangedRowsInvalid);
            }
            bound.extend_from_slice(file_digest.as_bytes());
            files.push(FileRef {
                path: file.path.clone(),
                size_bytes,
                digest: file_digest,
            });
        }
        if files != fragment.files || fragment.digest != fyrr_reader::embedding::digest(&bound) {
            return Err(WriterError::ChangedRowsInvalid);
        }
    }
    Ok(VerifiedFragments { fragments, pins })
}

#[derive(Debug)]
struct PinnedReads {
    pins: Arc<BTreeMap<Path, ObjectPin>>,
}

impl PinnedReads {
    fn new(pins: BTreeMap<Path, ObjectPin>) -> Self {
        Self {
            pins: Arc::new(pins),
        }
    }
}

impl WrappingObjectStore for PinnedReads {
    fn wrap(&self, _store_prefix: &str, original: Arc<dyn ObjectStore>) -> Arc<dyn ObjectStore> {
        Arc::new(PinnedReadsStore {
            inner: original,
            pins: self.pins.clone(),
        })
    }

    fn wrap_paginated(
        &self,
        _store_prefix: &str,
        original: Arc<dyn object_store::list::PaginatedListStore>,
    ) -> Option<Arc<dyn object_store::list::PaginatedListStore>> {
        Some(original)
    }
}

#[derive(Debug)]
struct PinnedReadsStore {
    inner: Arc<dyn ObjectStore>,
    pins: Arc<BTreeMap<Path, ObjectPin>>,
}

impl fmt::Display for PinnedReadsStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "PinnedReads({})", self.inner)
    }
}

#[async_trait::async_trait]
impl ObjectStore for PinnedReadsStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &Path,
        mut options: GetOptions,
    ) -> object_store::Result<GetResult> {
        let Some(pin) = self.pins.get(location) else {
            return self.inner.get_opts(location, options).await;
        };
        if pin.e_tag.is_none() && pin.version.is_none() {
            return Err(object_store::Error::Precondition {
                path: location.to_string(),
                source: "missing staged file version pin".into(),
            });
        }
        options.if_match = pin.e_tag.clone();
        options.version = pin.version.clone();
        let got = self.inner.get_opts(location, options).await?;
        if got.meta.e_tag != pin.e_tag
            || got.meta.version != pin.version
            || got.meta.size != pin.size
        {
            return Err(object_store::Error::Precondition {
                path: location.to_string(),
                source: "staged object changed after digest verification".into(),
            });
        }
        Ok(got)
    }

    async fn get_ranges(
        &self,
        location: &Path,
        ranges: &[std::ops::Range<u64>],
    ) -> object_store::Result<Vec<axum::body::Bytes>> {
        if !self.pins.contains_key(location) {
            return self.inner.get_ranges(location, ranges).await;
        }
        let mut out = Vec::with_capacity(ranges.len());
        for range in ranges {
            let got = self
                .get_opts(
                    location,
                    GetOptions {
                        range: Some(GetRange::Bounded(range.clone())),
                        ..Default::default()
                    },
                )
                .await?;
            out.push(got.bytes().await?);
        }
        Ok(out)
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }

    async fn rename_opts(
        &self,
        from: &Path,
        to: &Path,
        options: RenameOptions,
    ) -> object_store::Result<()> {
        self.inner.rename_opts(from, to, options).await
    }
}

fn is_precondition_cause(error: &(dyn std::error::Error + 'static)) -> bool {
    let mut current: Option<&(dyn std::error::Error + 'static)> = Some(error);
    while let Some(err) = current {
        if let Some(lance_err) = err.downcast_ref::<lance::Error>() {
            return is_precondition(lance_err);
        }
        if let Some(store_err) = err.downcast_ref::<object_store::Error>()
            && matches!(store_err, object_store::Error::Precondition { .. })
        {
            return true;
        }
        current = err.source();
    }
    false
}

fn is_precondition(error: &lance::Error) -> bool {
    match error {
        lance::Error::IO { source, .. } => is_precondition_cause(source.as_ref()),
        lance::Error::Wrapped { error, .. } | lance::Error::External { source: error } => {
            is_precondition_cause(error.as_ref())
        }
        lance::Error::Shared { source } => is_precondition(source),
        _ => std::error::Error::source(error).is_some_and(is_precondition_cause),
    }
}

fn scan_error(error: lance::Error, envelope: &PreparedEnvelope, retry: bool) -> WriterError {
    // Deleted or replaced after its digest was verified: refuse this envelope alone.
    if crate::commit::is_not_found(&error) || is_precondition(&error) {
        WriterError::ChangedRowsInvalid
    } else {
        unread(envelope, retry)
    }
}

/// The staged rows of `verified` — which [`verify_files_in`] bound to exact
/// object versions — verified against `envelope` and `payload` on both
/// publication paths.
/// `retry`: rows that cannot be read now are `StorageUnavailable`, whatever the source.
pub(super) async fn verified_staged_fragments(
    config: &Config,
    dataset: &Dataset,
    envelope: &PreparedEnvelope,
    payload: &ContentPayload,
    verified: VerifiedFragments,
    retry: bool,
) -> Result<RecordBatch> {
    let staged = if verified.fragments.is_empty() {
        RecordBatch::new_empty(crate::prepare::schema(
            config.embedding.dimensions,
            config.namespace.settings.dense_element,
        ))
    } else {
        let pinned = dataset.with_object_store_wrappers([
            Arc::new(PinnedReads::new(verified.pins)) as Arc<dyn WrappingObjectStore>,
        ]);
        pinned
            .scan()
            .with_fragments(verified.fragments)
            .try_into_batch()
            .await
            .map_err(|error| scan_error(error, envelope, retry))?
    };
    let documents: BTreeMap<_, _> = payload
        .documents
        .iter()
        .map(|d| (d.root_id.as_str(), d))
        .collect();
    if documents.len() != payload.documents.len() {
        return Err(WriterError::DuplicateDocumentChange);
    }
    let mut counts = BTreeMap::new();
    let mut keys = BTreeSet::new();
    for row in 0..staged.num_rows() {
        let root = strings(&staged, "root_id")?.value(row);
        let Some(document) = documents.get(root) else {
            return Err(WriterError::ChangedRowsInvalid);
        };
        if strings(&staged, "source_id")?.value(row) != envelope.source_id
            || Some(strings(&staged, "source_revision")?.value(row))
                != document.source_revision.as_deref()
            || document.intent != DocumentIntent::Replace
            || !keys.insert((root, strings(&staged, "record_id")?.value(row)))
            || !valid_vector(&staged, row, config.embedding.dimensions)?
            || strings(&staged, "searchable_text")?.value(row).is_empty()
        {
            return Err(WriterError::ChangedRowsInvalid);
        }
        *counts.entry(root).or_insert(0u32) += 1;
    }
    if payload
        .documents
        .iter()
        .any(|d| counts.get(d.root_id.as_str()).copied().unwrap_or(0) != d.records)
    {
        return Err(WriterError::ChangedRowsInvalid);
    }
    Ok(staged)
}

/// The exact prepared fragments, including undeclared rows, are checked on both publication paths.
/// `retry`: rows that cannot be read now are `StorageUnavailable`, whatever the source.
pub(crate) async fn verified_staged(
    config: &Config,
    dataset: &Dataset,
    envelope: &PreparedEnvelope,
    retry: bool,
) -> Result<RecordBatch> {
    let EnvelopePayload::Content(payload) = &envelope.payload else {
        return Err(WriterError::EnvelopeInvalid);
    };
    let verified = verify_files_in(dataset, envelope, payload, retry).await?;
    verified_staged_fragments(config, dataset, envelope, payload, verified, retry).await
}

/// Whether the stored vector of `row` has the namespace's dimension, only finite
/// numbers (of one of the two element types) and a nonzero one.
pub(crate) fn valid_vector(batch: &RecordBatch, row: usize, dimensions: u32) -> Result<bool> {
    let values = batch
        .column_by_name("vector")
        .and_then(|a| a.as_any().downcast_ref::<FixedSizeListArray>())
        .ok_or(WriterError::ChangedRowsInvalid)?
        .value(row);
    Ok(
        fyrr_reader::embedding::stored_values(values.as_ref()).is_some_and(|values| {
            values.len() == dimensions as usize
                && values.iter().all(|v| v.is_finite())
                && values.iter().any(|v| *v != 0.0)
        }),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use lance::table::format::{DataFile, DeletionFile, DeletionFileType};

    /// Lance reads a staged fragment from the files its envelope bound, and from
    /// nothing else.
    #[test]
    fn a_fragment_reads_only_the_files_it_bound() {
        let mut written = Fragment::new(0);
        for path in ["a.lance", "b.lance"] {
            (written.files).push(DataFile::new_legacy_from_fields(path, vec![0], None));
        }
        let files: Vec<_> = ["data/a.lance", "data/b.lance"]
            .map(|path| FileRef {
                path: path.into(),
                size_bytes: 1,
                digest: String::new(),
            })
            .into();
        assert!(reads_only(&written, &files));
        // An overlay as Lance serializes one, with empty coverage.
        let overlay = serde_json::json!({
            "data_file": serde_json::to_value(&written).unwrap()["files"][0],
            "coverage": {"Shared": [58, 48, 0, 0, 0, 0, 0, 0]},
            "committed_version": 1,
        });
        type Change = fn(&mut Fragment, &mut Vec<FileRef>);
        let cases: [(&str, Change); 14] = [
            ("another file", |f, _| f.files[1].path = "c.lance".into()),
            ("a file it did not bind", |_, b| drop(b.pop())),
            ("a file it bound and does not read", |f, _| {
                drop(f.files.pop())
            }),
            ("another order", |f, _| f.files.reverse()),
            ("outside data/", |_, b| b[0].path = "a.lance".into()),
            ("a parent", |f, b| {
                f.files[0].path = "../a.lance".into();
                b[0].path = "data/../a.lance".into();
            }),
            ("a nested name", |f, b| {
                f.files[0].path = "nested/a.lance".into();
                b[0].path = "data/nested/a.lance".into();
            }),
            ("a leading slash", |f, b| {
                f.files[0].path = "/a.lance".into();
                b[0].path = "data//a.lance".into();
            }),
            ("an encoded name", |f, b| {
                f.files[0].path = "a%2Fb.lance".into();
                b[0].path = "data/a%2Fb.lance".into();
            }),
            ("a character storage encodes", |f, b| {
                f.files[0].path = "a~b.lance".into();
                b[0].path = "data/a~b.lance".into();
            }),
            ("an empty name", |f, b| {
                f.files[0].path = String::new();
                b[0].path = "data/".into();
            }),
            ("the directory", |f, b| {
                f.files[0].path = ".".into();
                b[0].path = "data/.".into();
            }),
            ("a base path", |f, _| f.files[0].base_id = Some(1)),
            ("a deletion file", |f, _| {
                f.deletion_file = Some(DeletionFile {
                    read_version: 1,
                    id: 1,
                    file_type: DeletionFileType::Array,
                    num_deleted_rows: Some(1),
                    base_id: None,
                    path: None,
                    inline: None,
                });
            }),
        ];
        for (case, change) in cases {
            let (mut fragment, mut files) = (written.clone(), files.clone());
            change(&mut fragment, &mut files);
            assert!(!reads_only(&fragment, &files), "{case}");
        }
        let mut overlaid = serde_json::to_value(&written).unwrap();
        overlaid["overlays"] = serde_json::json!([overlay]);
        let overlaid: Fragment = serde_json::from_value(overlaid).unwrap();
        assert!(!overlaid.overlays.is_empty());
        assert!(!reads_only(&overlaid, &files), "an overlay");
    }

    /// The committer takes a staged file and a purge deletes it by the same
    /// judgment of its name.
    #[test]
    fn a_staged_name_is_one_the_committer_takes() {
        for (name, staged) in [
            ("7d1e4c2a-0b3f-4f8e-9a51-2c6d8e0f1a23.lance", true),
            (".hidden.lance", true),
            ("a b.lance", true),
            ("a..b.lance", false),
            ("..", false),
            (".", false),
            ("", false),
            ("x/a.lance", false),
            ("a%2Fb.lance", false),
            ("a~b.lance", false),
            ("a\\b.lance", false),
            ("a\nb.lance", false),
        ] {
            let mut fragment = Fragment::new(0);
            (fragment.files).push(DataFile::new_legacy_from_fields(name, vec![0], None));
            let path = format!("data/{name}");
            let bound = [FileRef {
                path: path.clone(),
                size_bytes: 1,
                digest: String::new(),
            }];
            assert_eq!(staged_name(&path).is_some(), staged, "{name:?}");
            assert_eq!(reads_only(&fragment, &bound), staged, "{name:?}");
        }
        assert_eq!(staged_name("a.lance"), None);
    }

    /// A staged fragment file deleted before Lance scans it is refused as
    /// `ChangedRowsInvalid` even for API writes (`retry == false`), while
    /// non-not-found storage failures remain `StorageUnavailable`.
    #[tokio::test]
    async fn deleted_staged_fragment_scan_refuses_api_write_instead_of_retrying() {
        use arrow_array::{RecordBatchIterator, StringArray};
        use arrow_schema::{DataType, Field, Schema};
        use std::sync::Arc;

        let (config, root) = crate::lease::tests::local_config("staged-scan-gone");
        std::fs::create_dir_all(&root).unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Utf8, false)]));
        let batch =
            RecordBatch::try_new(schema.clone(), vec![Arc::new(StringArray::from(vec!["a"]))])
                .unwrap();
        let uri = root.join("rows.lance");
        let dataset = Dataset::write(
            RecordBatchIterator::new([Ok(batch.clone())], schema.clone()),
            uri.to_str().unwrap(),
            None,
        )
        .await
        .unwrap();
        let fragment =
            lance::dataset::fragment::write::FragmentCreateBuilder::new(uri.to_str().unwrap())
                .write(RecordBatchIterator::new([Ok(batch)], schema), None)
                .await
                .unwrap();
        for file in &fragment.files {
            std::fs::remove_file(uri.join("data").join(&file.path)).unwrap();
        }
        let real_error = dataset
            .scan()
            .with_fragments(vec![fragment])
            .try_into_batch()
            .await
            .unwrap_err();
        let api_envelope = crate::commit::direct::tests::envelope(&config);
        assert_eq!(
            scan_error(real_error, &api_envelope, false),
            WriterError::ChangedRowsInvalid
        );
        let denied = lance::Error::External {
            source: Box::new(object_store::Error::PermissionDenied {
                path: "x".into(),
                source: "denied".into(),
            }),
        };
        assert_eq!(
            scan_error(denied, &api_envelope, false),
            WriterError::StorageUnavailable
        );
        std::fs::remove_dir_all(root).unwrap();
    }
}
