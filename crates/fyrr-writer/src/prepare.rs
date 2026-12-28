//! Rust preparation inside a source's worker; envelope durability precedes cursor advancement.

use crate::{Result, WriterError};
mod bounds;
mod envelope;
mod objects;
mod page;
mod permissions;
mod table;
pub use crate::sync_lease::initial_cursor;
use bounds::pages;
#[cfg(test)]
use bounds::quarantine_reason;
pub(crate) use bounds::{BASE_BYTES, longest_lists, patch_bound, record_estimate, within};
pub use bounds::{ContentChange, Judged, check_atomic};
#[cfg(test)]
use bounds::{listed_bytes, patch_bytes, weigh_change};
#[cfg(test)]
use envelope::next_id;
pub(crate) use envelope::non_content;
use envelope::{build_envelope, put_envelope, put_envelope_in};
#[cfg(test)]
use objects::DIGEST_CHUNK_BYTES;
#[cfg(test)]
pub(crate) use objects::STREAMED_DIGEST_READS;
pub use objects::put_immutable;
pub(crate) use objects::{
    ObjectPin, SCRATCH_COPY_STORE, bind_files, generation_object, put_generation, streamed_digest,
    streamed_digest_pinned,
};
use page::content_page;
pub(crate) use page::{section_texts, texts_to_embed};
pub(crate) use permissions::{HeldPermissions, PermissionCheck, permission_end, permission_parts};
#[cfg(test)]
use permissions::{LIST_OPEN, permission_envelope};
pub(crate) use permissions::{PermissionRepeats, already_verified, item_bytes};
pub(crate) use table::{
    AttributeColumns, named_vector_column, named_vector_type, nullable_vector_column, string_lists,
    vector_column,
};
pub(crate) use table::{schema, schema_with};

use crate::embedding::WriterEmbedding;
use arrow_array::{
    ArrayRef, FixedSizeListArray, LargeBinaryArray, RecordBatch, RecordBatchIterator, StringArray,
    TimestampMicrosecondArray, UInt64Array,
};
use arrow_schema::Field;
#[cfg(test)]
use arrow_schema::{DataType, Schema};
#[cfg(test)]
use fyrr_core::config::DenseElement;
use fyrr_core::config::{Config, PermissionsMode, ProcessEnvironment};
use fyrr_core::connector::{ChangeOp, ConnectorBatch, CursorState, DocumentChange, SyncKind};
use fyrr_core::envelope::*;
#[cfg(test)]
use fyrr_core::write_contract;
use fyrr_reader::embedding::digest;
use fyrr_storage::{dataset_uri, namespace_store};
use lance::dataset::WriteParams;
use lance::dataset::fragment::write::FragmentCreateBuilder;
use lance::dataset::progress::WriteFragmentProgress;
use lance::io::{ObjectStoreParams, StorageOptionsAccessor};
use lance_table::format::Fragment;
#[cfg(test)]
use object_store::ObjectStore;
use object_store::ObjectStoreExt;
use std::sync::Arc;

fn github_record_uri<'a>(source: &str, source_type: &str, label: &'a str) -> Option<&'a str> {
    // Match the connector's owner/name and positive GitHub IDs before any URL normalization.
    let name = |s: &str| {
        !matches!(s, "" | "." | "..")
            && s.bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"_.-".contains(&b))
    };
    let number = |s: &str| {
        !s.starts_with('0') && s.bytes().all(|b| b.is_ascii_digit()) && s.parse::<i64>().is_ok()
    };
    let (path, ordinal) = source
        .strip_prefix("https://github.com/")?
        .rsplit_once('/')?;
    let (repo, kind) = path.rsplit_once('/')?;
    let (owner, project) = repo.split_once('/')?;
    if repo.len() > 256 || !name(owner) || !name(project) || !number(ordinal) {
        return None;
    }
    let pull = match (source_type, kind) {
        ("github-issue", "issues") => false,
        ("github-pr", "pull") => true,
        _ => return None,
    };
    // Only inline comments append a display path and optional line to the link.
    // Trimming a whitespace-only path without a line leaves just the colon.
    let uri = label.strip_suffix(':').unwrap_or(label);
    let uri = uri.split_once(": ").map_or(uri, |(uri, _)| uri);
    let fragment = uri.strip_prefix(source)?.strip_prefix('#')?;
    if let Some(id) = fragment.strip_prefix("discussion_r") {
        return (pull && number(id)).then_some(uri);
    }
    if uri != label {
        return None;
    }
    if let Some(id) = fragment.strip_prefix("issuecomment-") {
        return number(id).then_some(uri);
    }
    let id = fragment.strip_prefix("pullrequestreview-")?;
    (pull && number(id)).then_some(uri)
}

/// Extract only a provider's known permalink. The complete location still
/// identifies the record, including the part index of a long comment.
fn record_uri<'a>(
    provider: &str,
    change: &DocumentChange,
    section: &'a fyrr_core::connector::Section,
) -> Option<&'a str> {
    let location = section.location.as_ref()?;
    let metadata = change.metadata.as_ref()?;
    let source = &metadata.source_uri;
    if provider == "jira" && location.kind == "comment" {
        let uri = location.label.as_deref()?;
        let id = uri
            .strip_prefix(source)?
            .strip_prefix("?focusedCommentId=")?;
        let url = reqwest::Url::parse(source).ok()?;
        let key = url.path().strip_prefix("/browse/")?;
        return (url.scheme() == "https"
            && url.username().is_empty()
            && url.password().is_none()
            && url.query().is_none()
            && url.fragment().is_none()
            && !source.contains(char::is_whitespace)
            && !source.contains('\\')
            && !key.is_empty()
            && !key.contains('/')
            && (1..=18).contains(&id.len())
            && !id.starts_with('0')
            && id.bytes().all(|b| b.is_ascii_digit()))
        .then_some(uri);
    }
    if location.kind != "message" {
        return None;
    }
    let label = location.label.as_deref()?;
    if provider == "github" {
        return github_record_uri(source, &metadata.source_type, label);
    }
    let (uri, _) = label.split_once(" · ")?;
    if provider == "teams" {
        // Graph may escape the same channel differently on a post and a reply.
        let channel = |url: &str| {
            let path = url
                .strip_prefix("https://teams.microsoft.com/")?
                .split('?')
                .next()?;
            let (_, id) = path.strip_prefix("l/message/")?.split_once('/')?;
            if id.is_empty() || !id.bytes().all(|b| b.is_ascii_digit()) {
                return None;
            }
            let decoded = object_store::path::Path::from_url_path(path).ok()?;
            decoded.parent()
        };
        return (!uri.contains(['#', '\\'])
            && !uri.contains(char::is_whitespace)
            && channel(source)? == channel(uri)?)
        .then_some(uri);
    }
    if provider != "slack" {
        return None;
    }
    let (channel, _) = source.rsplit_once("/p")?;
    let stamp = uri.strip_prefix(channel)?.strip_prefix("/p")?;
    let url = reqwest::Url::parse(uri).ok()?;
    (url.scheme() == "https"
        && url.host_str()?.ends_with(".slack.com")
        && url.username().is_empty()
        && url.password().is_none()
        && url.query().is_none()
        && url.fragment().is_none()
        && !uri.contains(char::is_whitespace)
        && !stamp.is_empty()
        && stamp.bytes().all(|b| b.is_ascii_digit()))
    .then_some(uri)
}

pub(crate) fn store_params(config: &Config) -> Result<ObjectStoreParams> {
    Ok(ObjectStoreParams {
        storage_options_accessor: Some(Arc::new(StorageOptionsAccessor::with_static_options(
            config
                .storage
                .object_store_options(&ProcessEnvironment)
                .map_err(|_| WriterError::StorageConfigurationInvalid)?
                .into_map()
                .into_iter()
                .collect(),
        ))),
        ..fyrr_storage::native_store_params(None)
    })
}

pub(crate) fn chunk_identity() -> ChunkProfileIdentity {
    ChunkProfileIdentity {
        name: "whole-unit-v5".into(),
        max_unit_bytes: 16384,
        overlap_bytes: 0,
        digest: digest(b"whole-unit-v5:utf8:16384:no-overlap:structural-boundaries:stable-section-location-record-identities"),
    }
}

/// The data files that are written for a page, from before storage has them: an
/// error does not tell whether it does.
#[derive(Debug, Default)]
pub(crate) struct Staged(std::sync::Mutex<Vec<String>>);
#[async_trait::async_trait]
impl WriteFragmentProgress for Staged {
    async fn begin(&self, fragment: &Fragment) -> lance::Result<()> {
        self.add(fragment.files.iter().map(|file| file.path.as_str()));
        Ok(())
    }
    async fn complete(&self, _: &Fragment) -> lance::Result<()> {
        Ok(())
    }
}
impl Staged {
    fn lock(&self) -> std::sync::MutexGuard<'_, Vec<String>> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub(crate) fn add<'a>(&self, names: impl Iterator<Item = &'a str>) {
        self.lock().extend(names.map(|name| format!("data/{name}")));
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.lock().is_empty()
    }

    /// Removes the files, which no version names; maintenance removes what is left
    /// when that fails.
    pub(crate) async fn remove(&self, config: &Config) {
        let Ok((store, root)) = namespace_store(config) else {
            return;
        };
        let files = self.lock().split_off(0);
        for file in files {
            let path = fyrr_storage::object_path(&root, &format!("dataset.lance/{file}"));
            let _ = store.delete(&path).await;
        }
    }
}

/// Retained until the queued write is answered or dropped, including retries.
#[derive(Debug)]
pub(crate) enum QueuedRows {
    Memory {
        batch: RecordBatch,
        _room: tokio::sync::OwnedSemaphorePermit,
    },
    // A spill file also identifies columns by position. Keep its original names.
    Spill(arrow_schema::SchemaRef),
}

/// One envelope for all of `changes`, which [`check_atomic`] holds to the
/// bounds of a single page: a request that does not fit is refused, never
/// split, so that it stays atomic. It is never stored: the committer that
/// publishes it gives it its place in the order.
pub(crate) async fn atomic(
    config: &Config,
    source: &fyrr_core::config::SourceConfig,
    envelope_id: String,
    changes: Vec<ContentChange>,
    cache: &mut WriterEmbedding,
    attributes: &[(String, ArrayRef)],
    (staged, room): (&Arc<Staged>, Arc<tokio::sync::Semaphore>),
) -> Result<(PreparedEnvelope, Option<QueuedRows>)> {
    let (mut payload, batch) =
        page::stage(config, source, changes, &None, cache, false, attributes).await?;
    let mut queued = None;
    if let Some(batch) = batch {
        let bytes = batch.get_array_memory_size();
        // A later request might hold the remaining bytes while waiting for
        // this request's turn. Fall back immediately instead of waiting.
        let permit = u32::try_from(bytes)
            .ok()
            .and_then(|n| room.try_acquire_many_owned(n).ok());
        if let Some(permit) = permit {
            queued = Some(QueuedRows::Memory {
                batch,
                _room: permit,
            });
        } else {
            queued = Some(QueuedRows::Spill(batch.schema()));
            payload
                .fragments
                .push(page::write_fragment(config, batch, staged.clone(), None).await?);
        }
    }
    Ok((
        PreparedEnvelope {
            schema_version: ENVELOPE_CONTRACT_VERSION,
            envelope_id,
            namespace: config.namespace.name.clone(),
            source_id: source.id.clone(),
            kind: SyncKind::Content,
            sequence: 0,
            rejection_generation: 0,
            cursor: fyrr_core::connector::CursorStep {
                start: None,
                end: "api".into(),
            },
            advances_cursor: false,
            base_head: None,
            created_at: fyrr_core::clock::now(),
            lease_generation: 0,
            previous: None,
            payload: EnvelopePayload::Content(payload),
        },
        queued,
    ))
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn content(
    config: &Config,
    source: &fyrr_core::config::SourceConfig,
    batch: &ConnectorBatch,
    changes: Vec<ContentChange>,
    state: &mut CursorState,
    lease: &crate::sync_lease::CursorLease,
    base_head: Option<BaseHead>,
    dataset: Option<&lance::Dataset>,
    cache: &mut WriterEmbedding,
    permission_stream: bool,
    complete_batch: bool,
    mut check_page: impl FnMut(&ContentPayload) -> Result<()>,
) -> Result<u64> {
    let pages = pages(config, source, changes)?;
    let count = pages.len();
    let mut quarantined = 0;
    for (index, page) in pages.into_iter().enumerate() {
        let last = complete_batch && index + 1 == count;
        let mut part = batch.clone();
        part.cursor.start = state.cursor.clone();
        if !last {
            part.cursor.end = state.cursor.clone().unwrap_or_default();
        }
        quarantined += content_page(
            config,
            source,
            &part,
            page,
            state,
            lease,
            base_head.clone(),
            dataset,
            cache,
            last,
            permission_stream,
            &mut check_page,
        )
        .await?;
    }
    Ok(quarantined)
}

/// Upper bound on embedding requests for one content batch, without retries:
/// splits into pages and chunks as a real sync does, with no cache hits or
/// deduplication.
pub(crate) fn embedding_calls(
    config: &Config,
    source: &fyrr_core::config::SourceConfig,
    changes: Vec<DocumentChange>,
) -> u64 {
    if config.embedding.omitted
        || config.embedding.endpoint.is_empty()
        || config.embedding.spend.is_none()
    {
        return 0;
    }
    if source.pre_index.is_some() {
        // A dry run neither calls the service nor splits unprocessed text.
        // Each nonempty section needs a record and subsequent splits consume
        // at least half the chunk limit. Allow a separate call for every record.
        return changes
            .iter()
            .filter(|c| c.op == ChangeOp::Upsert)
            .map(|c| {
                c.sections.len() as u64
                    + config.writer.document_max_bytes.as_u64()
                        / (crate::chunk::MAX_BYTES as u64 / 2)
            })
            .sum();
    }
    let batch_size = u64::from(config.embedding.batch_size.max(1));
    let judged = changes
        .into_iter()
        .map(|change| ContentChange::Write(Judged::new(config, source, change), None))
        .collect();
    let Ok(pages) = pages(config, source, judged) else {
        return 0;
    };
    pages
        .iter()
        .map(|page| (page::section_texts(config, page).len() as u64).div_ceil(batch_size))
        .sum()
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::path::Path;

    #[test]
    fn github_comment_links_require_the_matching_conversation_and_entry() {
        let issue = "https://github.com/org/repo/issues/1";
        let pr = "https://github.com/org/repo/pull/2";
        let link = |parent: &str, label: &str| {
            let source_type = if parent == issue {
                "github-issue"
            } else {
                "github-pr"
            };
            let change: DocumentChange = serde_json::from_value(serde_json::json!({
                "op": "upsert", "root_id": "topic", "source_revision": "new",
                "metadata": {"source_uri": parent, "source_type": source_type},
            }))
            .unwrap();
            let section = serde_json::from_value(serde_json::json!({
                "text": "comment", "location": {"kind": "message", "label": label}
            }))
            .unwrap();
            record_uri("github", &change, &section).map(str::to_owned)
        };
        let comment = format!("{issue}#issuecomment-42");
        assert_eq!(link(issue, &comment).as_ref(), Some(&comment));
        assert_eq!(link(pr, &comment), None);
        let inline = format!("{pr}#discussion_r44");
        assert_eq!(link(pr, &format!("{inline}: src/čaj 2.rs:7")), Some(inline));
        let file = format!("{pr}#discussion_r901");
        assert_eq!(link(pr, &format!("{file}:foo")), None);
        assert_eq!(link(pr, &format!("{file}x:")), None);
        assert_eq!(link(pr, &format!("{file}:")), Some(file));
        for suffix in [
            "#discussion_r44",
            "#pullrequestreview-43",
            "#issuecomment-42:",
            "#issuecomment-42: suffix",
            "#issuecomment-",
            "#issuecomment-0",
            "#issuecomment-+1",
            "#issuecomment-01",
            "#issuecomment-9223372036854775808",
            "#issuecomment-42?x",
            "#issuecomment-42/path",
            "#issuecomment-42 ",
            "#issuecomment-42#x",
            "0#issuecomment-42",
        ] {
            assert_eq!(link(issue, &format!("{issue}{suffix}")), None, "{suffix}");
        }
        for parent in [
            "https://example.org/org/repo/pull/2",
            "https://github.com/org/repo/more/pull/2",
            "https://github.com/org/repo/pull/2?x",
            "https://github.com/org/a b/pull/2",
            "https://github.com/org/../pull/2",
            "https://github.com/org/repo/issues/2",
            "https://github.com/org/repo/pull/0",
        ] {
            assert_eq!(
                link(parent, &format!("{parent}#issuecomment-42")),
                None,
                "{parent}"
            );
        }
    }

    #[test]
    fn jira_comment_links_accept_only_the_issue_and_one_comment_id() {
        let issue = "https://jira.example.org/browse/OPS-1";
        let change: DocumentChange = serde_json::from_value(serde_json::json!({
            "op": "upsert", "root_id": "issue", "source_revision": "new",
            "metadata": {"source_uri": issue, "source_type": "jira-issue"},
        }))
        .unwrap();
        for (suffix, valid) in [
            ("?focusedCommentId=42", true),
            ("0?focusedCommentId=42", false),
            ("?focusedCommentId=", false),
            ("?focusedCommentId=0", false),
            ("?focusedCommentId=1000000000000000000", false),
            ("?focusedCommentId=42&other=1", false),
            ("?focusedCommentId=42#fragment", false),
        ] {
            let label = format!("{issue}{suffix}");
            let section = serde_json::from_value(serde_json::json!({
                "text": "comment", "location": {"kind": "comment", "label": label}
            }))
            .unwrap();
            assert_eq!(
                record_uri("jira", &change, &section),
                valid.then_some(label.as_str())
            );
        }
    }

    /// A store whose reads of `data/cut.lance` end early or fail part way.
    fn cut_store(inner: Arc<dyn ObjectStore>, fail: bool) -> fyrr_storage::hooked::Hooked {
        fyrr_storage::hooked::Hooked::new(inner).on_get(move |inner, path, options| async move {
            let read = inner.get_opts(&path, options).await?;
            if !path.as_ref().ends_with("cut.lance") {
                return Ok(read);
            }
            let bytes = read.bytes().await?;
            let half = bytes.slice(..bytes.len() / 2);
            let rest = if fail {
                Err(object_store::Error::Generic {
                    store: "cut",
                    source: "the read failed part way".into(),
                })
            } else {
                Ok(half.slice(..0))
            };
            Ok(object_store::GetResult {
                payload: object_store::GetResultPayload::Stream(Box::pin(futures::stream::iter([
                    Ok(half),
                    rest,
                ]))),
                ..inner.get(&path).await?
            })
        })
    }

    /// The binding of staged files is computed as it was over each whole file:
    /// the digest of each file, in order, their lengths, on a store that answers
    /// with files (local) and one that answers with a stream (S3). A missing,
    /// changed, cut or failing file is not bound as the one written.
    #[tokio::test]
    async fn staged_files_are_bound_part_by_part_as_whole() {
        let directory = std::env::temp_dir().join(format!(
            "fyrr-bind-{}-{}",
            std::process::id(),
            fyrr_core::clock::now().timestamp_nanos_opt().unwrap()
        ));
        std::fs::create_dir_all(&directory).unwrap();
        let local: Arc<dyn ObjectStore> =
            Arc::new(object_store::local::LocalFileSystem::new_with_prefix(&directory).unwrap());
        let memory: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let root = Path::from("ns");
        // Empty, one byte, a chunk and one byte more, and three chunks and a half.
        let sizes = [
            0,
            1,
            DIGEST_CHUNK_BYTES + 1,
            3 * DIGEST_CHUNK_BYTES + DIGEST_CHUNK_BYTES / 2,
        ];
        let contents: Vec<Vec<u8>> = sizes
            .iter()
            .enumerate()
            .map(|(n, &size)| (0..size).map(|i| (i * 31 + n * 7) as u8).collect())
            .collect();
        let paths: Vec<String> = (0..sizes.len())
            .map(|n| format!("data/{n}.lance"))
            .collect();
        // Each file by the root of its pages; the fragment by those, in order.
        let mut whole = Vec::new();
        for bytes in &contents {
            whole.extend_from_slice(fyrr_core::pages::digest(bytes).as_bytes());
        }
        let expected = (
            paths
                .iter()
                .zip(&contents)
                .map(|(path, bytes)| FileRef {
                    path: path.clone(),
                    size_bytes: bytes.len() as u64,
                    digest: fyrr_core::pages::digest(bytes),
                })
                .collect::<Vec<_>>(),
            digest(&whole),
        );
        for store in [&local, &memory] {
            for (path, bytes) in paths.iter().zip(&contents) {
                store
                    .put(
                        &Path::from(format!("{root}/dataset.lance/{path}")),
                        bytes.clone().into(),
                    )
                    .await
                    .unwrap();
            }
            assert_eq!(
                bind_files(store.as_ref(), &root, &paths, None)
                    .await
                    .unwrap(),
                expected
            );
            // Another order binds otherwise.
            let reversed: Vec<_> = paths.iter().rev().cloned().collect();
            assert_ne!(
                bind_files(store.as_ref(), &root, &reversed, None)
                    .await
                    .unwrap()
                    .1,
                expected.1
            );
            // A missing file.
            let missing = [String::from("data/missing.lance")];
            assert!(matches!(
                bind_files(store.as_ref(), &root, &missing, None).await,
                Err(object_store::Error::NotFound { .. })
            ));
            // A changed byte.
            let mut changed = contents[3].clone();
            changed[DIGEST_CHUNK_BYTES * 2] ^= 1;
            store
                .put(
                    &Path::from(format!("{root}/dataset.lance/data/3.lance")),
                    changed.clone().into(),
                )
                .await
                .unwrap();
            let (files, binding) = bind_files(store.as_ref(), &root, &paths, None)
                .await
                .unwrap();
            let mut changed_files = expected.0.clone();
            changed_files[3].digest = fyrr_core::pages::digest(&changed);
            assert_ne!(changed_files[3].digest, expected.0[3].digest);
            assert_eq!(files, changed_files);
            assert_ne!(binding, expected.1);
        }
        // A read that ends early, or fails part way, binds nothing.
        for fail in [false, true] {
            let cut = cut_store(memory.clone(), fail);
            cut.put(
                &Path::from(format!("{root}/dataset.lance/data/cut.lance")),
                contents[3].clone().into(),
            )
            .await
            .unwrap();
            let cut_paths = [String::from("data/cut.lance")];
            assert!(
                bind_files(&cut, &root, &cut_paths, None).await.is_err(),
                "fail {fail}"
            );
        }
        std::fs::remove_dir_all(directory).unwrap();
    }
    #[test]
    fn a_patch_of_a_number_is_weighed_by_the_width_of_the_numbers_of_its_namespace() {
        use fyrr_core::attributes::{AttributeSchema, AttributeType, ElementType};
        let floats: AttributeSchema = (0..64)
            .map(|n| (format!("f{n}"), AttributeType::Float))
            .collect();
        // 16 KiB of text, 64 numbers of 8 bytes and the part of any record.
        let record = 2048 + 1024 * 2;
        assert_eq!(patch_bytes(&floats, record), 16384 + 64 * 8 + record);
        assert!(patch_bytes(&floats, record) < 256 * 1024);
        // A namespace of arrays weighs 4 MiB a patch, which is not held against
        // a request in a group of 256 KiB: a patch of a number still fits.
        let arrays: AttributeSchema = (0..64)
            .map(|n| (format!("a{n}"), AttributeType::Array(ElementType::Uint)))
            .collect();
        let bound = patch_bytes(&arrays, record);
        assert!(bound > 256 * 1024);
        let taken = BASE_BYTES + 100;
        assert!(taken + within(bound, 256 * 1024, taken) <= 256 * 1024);
        assert_eq!(within(5, 256 * 1024, taken), 5, "a small bound is kept");
        // The patches of an envelope share one clamp, so a delete beside them
        // still fits: 100 bytes of patch and 3 KiB of delete.
        let taken = taken + 3 * 1024;
        assert!(taken + within(2 * bound, 256 * 1024, taken) <= 256 * 1024);
        // Each other type takes the most its column can hold of it.
        let weigh = |kind| {
            patch_bytes(&AttributeSchema::from([("a".into(), kind)]), record) - (16384 + record)
        };
        assert_eq!(weigh(AttributeType::Uint), 8);
        assert_eq!(weigh(AttributeType::Uuid), 16);
        assert_eq!(weigh(AttributeType::Bool), 1);
        assert_eq!(weigh(AttributeType::String), 4096);
        assert_eq!(weigh(AttributeType::Bytes), 4096);
        assert_eq!(
            weigh(AttributeType::Array(ElementType::Float)),
            (1 << 19) * 8
        );
        assert_eq!(
            weigh(AttributeType::Array(ElementType::String)),
            (1 << 20) + 4 * (1 << 19)
        );
    }
    #[test]
    fn a_multi_vector_attribute_weighs_the_vectors_its_rows_carry_not_the_room_of_one() {
        let head = "[namespace]\nname='multi'\n[storage]\nuri='file:///x'\n\
                    [embedding]\nendpoint='http://127.0.0.1:9/v1'\n[namespace.write_api]\n";
        let declared: String = (0..16)
            .map(|n| format!("[namespace.vectors.m{n}]\ndimensions=8192\nmulti=true\n"))
            .collect();
        let multi = fyrr_core::config::parse(&format!("{head}{declared}"))
            .unwrap()
            .config;
        let plain = fyrr_core::config::parse(head).unwrap().config;
        // A record with no list takes no more room than one without the attributes.
        assert_eq!(record_estimate(&multi), record_estimate(&plain));
        // Two rows carry vectors, two carry none, one of them an empty list.
        let spec = &multi.namespace.settings.vectors["m0"];
        let flat = vec![0.5_f32; 2 * 8192];
        let column = named_vector_column(
            multi.namespace.settings.dense_element,
            spec,
            [
                None,
                Some(flat.as_slice()),
                Some(&[][..]),
                Some(&flat[..8192]),
            ]
            .into_iter(),
        );
        let attributes = [("m0".to_owned(), column)];
        assert_eq!(
            listed_bytes(&multi, &attributes),
            3 * 8192 * multi.namespace.settings.dense_element.bytes()
        );
        assert_eq!(listed_bytes(&multi, &[]), 0);
        assert_eq!(listed_bytes(&plain, &attributes), 0);
    }
    /// A source of each of `modes`; a fixed one has the most readers.
    fn with_sources(modes: &[&str]) -> Config {
        let mut text = String::from(
            "[namespace]\nname='rights'\n[storage]\nuri='file:///x'\n\
             [embedding]\nendpoint='http://127.0.0.1:9/v1'\ndimensions=8\n",
        );
        for mode in modes {
            let rights = match *mode {
                "fixed" => "readers=['grp:a']\n",
                _ => "[sources.intervals]\npermissions='5m'\n",
            };
            text +=
                &format!("[[sources]]\nid='{mode}'\ntype='test'\npermissions='{mode}'\n{rights}");
        }
        let mut config = fyrr_core::config::parse(&text).unwrap().config;
        for source in &mut config.sources {
            if !source.readers.is_empty() {
                source.readers = vec!["grp:a".into(); fyrr_core::limits::MAX_READERS];
            }
        }
        config
    }
    #[test]
    fn a_page_holds_the_connector_map_of_every_record_within_its_bounds() {
        let config = fyrr_core::config::parse(
            "[namespace]\nname='maps'\n[storage]\nuri='file:///x'\n\
             [embedding]\nendpoint='http://127.0.0.1:9/v1'\ndimensions=8\n\
             [writer]\ndocument_max_bytes='64KiB'\n\
             [writer.commit]\ngroup_max_bytes='1MiB'\n",
        )
        .unwrap()
        .config;
        let map = "m".repeat(16_000);
        let change = |n: usize| -> DocumentChange {
            serde_json::from_value(serde_json::json!({
                "op": "upsert", "root_id": format!("doc-{n}"), "source_revision": "r1",
                "metadata": {"source_uri": "u", "source_type": "t", "connector_map": {"m": map}},
                "sections": [{"text": "a"}, {"text": "b"}, {"text": "c"}],
            }))
            .unwrap()
        };
        let source = &with_sources(&["sync"]).sources[0];
        let pages = pages(
            &config,
            source,
            (0..64)
                .map(|n| ContentChange::Write(Judged::new(&config, source, change(n)), None))
                .collect(),
        )
        .unwrap();
        // 64 documents of three records hold 3 MiB of maps: no page of 1 MiB
        // takes them all.
        assert!(pages.len() > 3, "{} pages", pages.len());
        assert_eq!(pages.iter().map(Vec::len).sum::<usize>(), 64);
        let stored = serde_json::to_vec(&serde_json::json!({"m": map}))
            .unwrap()
            .len();
        for page in &pages {
            assert!(
                (page.len() * 3 * stored) as u64 <= config.writer.commit.group_max_bytes.as_u64()
            );
        }
    }
    /// Roots of every shape a permission read holds: escapes, text outside
    /// ASCII, no readers, containers, and grants after documents.
    fn held_roots() -> HeldPermissions {
        let mut held = HeldPermissions::new(crate::batch::Limits {
            max_rows: 256,
            max_bytes: u64::MAX,
            document_max_bytes: u64::MAX,
            row_error: None,
            retention_days: None,
        });
        // Readers as they are held: tokens of the hashing key's digest width.
        let token = |t: &str| digest(t.as_bytes());
        let ids = [
            "a",
            "quote\"back\\slash",
            "line\nbreak\u{1}",
            "žluťoučký kůň 🐎",
            "x",
        ];
        for (n, id) in ids.iter().enumerate() {
            let document = fyrr_core::connector::DocumentPermission {
                root_id: (*id).into(),
                permission_revision: format!("r{n}é"),
                readers: (0..n).map(|r| token(&format!("grp:g{r}"))).collect(),
                containers: (0..n % 3).map(|c| format!("folder/{c}ü")).collect(),
            };
            let bytes = item_bytes(&document);
            held.documents
                .insert(document.root_id.clone(), (document, bytes));
        }
        for (n, id) in ["f1", "ß/\"\t"].iter().enumerate() {
            let grant = fyrr_core::connector::ContainerGrant {
                container_id: (*id).into(),
                container_kind: "folder".into(),
                permission_revision: format!("g{n}"),
                readers: (0..n * 2).map(|r| token(&format!("usr:u{r}"))).collect(),
            };
            let bytes = item_bytes(&grant);
            held.container_grants
                .insert(grant.container_id.clone(), (grant, bytes));
        }
        held
    }

    /// A part's bytes are its header's, its lists empty, and what its roots
    /// add, to the byte: `fitting` takes, for any bound on bytes or rows, the
    /// most roots whose envelope, as it is put, is within it, as main found
    /// by encoding each candidate part.
    #[test]
    fn a_permission_part_holds_the_most_roots_whose_encoding_fits() {
        let config = with_sources(&["sync"]);
        let mut held = held_roots();
        let state = initial_cursor(&config, "sync", SyncKind::Permissions);
        let header = permission_envelope(
            &config,
            "sync",
            (Vec::new(), Vec::new()),
            None,
            false,
            &state,
            &None,
        )
        .unwrap();
        let header_bytes = write_contract(&header).len() as u64;
        let encoded: Vec<u64> = (0..=held.len())
            .map(|count| {
                let mut part = header.clone();
                let EnvelopePayload::Permissions(payload) = &mut part.payload else {
                    unreachable!()
                };
                (payload.documents, payload.container_grants) = held.first(count);
                write_contract(&part).len() as u64
            })
            .collect();
        for max_rows in [1, 3, 5, 6, 256] {
            for &size in &encoded {
                for max_bytes in [size - 1, size, size + 1] {
                    held.limits.max_rows = max_rows;
                    held.limits.max_bytes = max_bytes;
                    let most = (0..=held.len())
                        .filter(|&k| k as u64 <= max_rows && encoded[k] <= max_bytes)
                        .max()
                        .unwrap_or(0);
                    assert_eq!(
                        held.fitting(header_bytes),
                        most,
                        "{max_rows} rows, {max_bytes} bytes"
                    );
                }
            }
        }
        // A root alone: the largest header and the root, as main encoded it.
        let largest = held.largest_header(&config, "sync", &state, &None).unwrap();
        for (document, bytes) in held
            .documents
            .values()
            .map(|(d, b)| (d.clone(), *b))
            .collect::<Vec<_>>()
        {
            let mut part = header.clone();
            let EnvelopePayload::Permissions(payload) = &mut part.payload else {
                unreachable!()
            };
            payload.documents = vec![document];
            let alone = write_contract(&part).len() as u64 - write_contract(&header).len() as u64;
            assert_eq!(alone, LIST_OPEN + bytes);
            held.limits.max_bytes = largest + LIST_OPEN + bytes;
            assert!(held.alone(largest, bytes).is_ok());
            held.limits.max_bytes -= 1;
            assert_eq!(
                held.alone(largest, bytes),
                Err(WriterError::PermissionRootOversized)
            );
        }
    }

    /// A delete carries only its ID, so no size quarantines it, while an upsert that
    /// weighs as much is quarantined. A delete that is invalid still is.
    #[test]
    fn a_delete_is_never_quarantined_for_its_size() {
        let mut config = with_sources(&["sync"]);
        let source = config.sources[0].clone();
        let change =
            |value: serde_json::Value| -> DocumentChange { serde_json::from_value(value).unwrap() };
        let delete = change(serde_json::json!({
            "op": "delete", "root_id": "doc", "source_revision": "r2",
        }));
        let upsert = change(serde_json::json!({
            "op": "upsert", "root_id": "doc", "source_revision": "r2",
            "metadata": {"source_uri": "u", "source_type": "t"},
            "sections": [{"text": "a"}],
        }));
        assert_eq!(quarantine_reason(&config, &source, &delete), None);
        assert_eq!(quarantine_reason(&config, &source, &upsert), None);
        // A group that holds no record.
        config.writer.commit.group_max_bytes = fyrr_core::units::ByteSize::bytes(1);
        assert_eq!(quarantine_reason(&config, &source, &delete), None);
        assert_eq!(
            quarantine_reason(&config, &source, &upsert),
            Some("document_oversized")
        );
        let mut invalid = delete.clone();
        invalid.sections = upsert.sections.clone();
        assert_eq!(
            quarantine_reason(&config, &source, &invalid),
            Some(WriterError::DocumentInvalid.as_str())
        );
    }

    /// Each record holds the rights of its document: what one Arrow array cannot hold of
    /// them is on no page, though the changes themselves are small.
    #[test]
    fn a_page_holds_the_rights_of_every_record_within_one_array() {
        let config = fyrr_core::config::parse(
            "[namespace]\nname='rights'\n[storage]\nuri='file:///x'\n\
             [embedding]\nendpoint='http://127.0.0.1:9/v1'\ndimensions=8\n",
        )
        .unwrap()
        .config;
        let own = with_sources(&["sync"]).sources.remove(0);
        // 16,384 containers of 512 bytes in each of `records` records.
        let change = |id: &str, records: usize| -> DocumentChange {
            let containers: Vec<_> = (0..fyrr_core::limits::MAX_READERS)
                .map(|n| format!("{n:0>512}"))
                .collect();
            let sections: Vec<_> = (0..records)
                .map(|n| serde_json::json!({"text": "a", "location": {"kind": "heading", "label": n.to_string()}}))
                .collect();
            let change: DocumentChange = serde_json::from_value(serde_json::json!({
                "op": "upsert", "root_id": id, "source_revision": "r1",
                "metadata": {"source_uri": "u", "source_type": "t", "labels": []},
                "containers": containers, "sections": sections,
            }))
            .unwrap();
            change
        };
        assert_eq!(quarantine_reason(&config, &own, &change("a", 100)), None);
        let over = quarantine_reason(&config, &own, &change("a", 200));
        assert_eq!(over, Some("document_oversized"));
        let write = |id| ContentChange::Write(Judged::new(&config, &own, change(id, 100)), None);
        assert!(check_atomic(&config, &own, &[write("a")], &[]).is_ok());
        assert!(check_atomic(&config, &own, &[write("a"), write("b")], &[]).is_err());
        let pages = pages(&config, &own, vec![write("a"), write("b")]).unwrap();
        assert_eq!(pages.len(), 2);

        // The readers of a fixed source are in its own rows alone.
        let config = with_sources(&["sync", "fixed"]);
        let plain = |records: usize, containers: usize| -> DocumentChange {
            let mut change = change("a", records);
            change.containers.clear();
            change
                .containers
                .extend((0..containers).map(|n| n.to_string()));
            change
        };
        let (other, fixed) = (&config.sources[0], &config.sources[1]);
        assert_eq!(quarantine_reason(&config, other, &plain(1385, 0)), None);
        assert_eq!(
            quarantine_reason(&config, fixed, &plain(1385, 0)),
            Some("document_oversized")
        );
        let write =
            |source| ContentChange::Write(Judged::new(&config, source, plain(1000, 0)), None);
        let of = |source| {
            super::pages(&config, source, vec![write(source), write(source)])
                .unwrap()
                .len()
        };
        assert_eq!((of(other), of(fixed)), (1, 2));
        // They are beside its containers: 2,228,224,000 bytes of one column.
        let max = fyrr_core::limits::MAX_READERS;
        let (_, _, column) = weigh_change(&config, fixed, &plain(1000, max)).unwrap();
        assert!(column >= 2_228_224_000, "{column}");
    }
    #[tokio::test]
    async fn only_a_table_of_this_major_with_connector_maps_is_committed() {
        let envelope: PreparedEnvelope = fyrr_core::parse_contract(include_bytes!(
            "../../../fixtures/contracts/prepared-envelope/content.json"
        ))
        .unwrap();
        let EnvelopePayload::Content(mut payload) = envelope.payload else {
            panic!("a content envelope");
        };
        payload.table_schema_version = fyrr_core::SchemaVersion::new(1, 2);
        assert!(matches!(
            crate::apply::check_table(&payload, None),
            Err(WriterError::NamespaceLayoutOld)
        ));
        payload.table_schema_version = fyrr_core::envelope::TABLE_SCHEMA_VERSION;
        assert!(crate::apply::check_table(&payload, None).is_ok());
        let table = |name: &'static str, schema: Arc<Schema>| async move {
            let rows = RecordBatch::new_empty(schema.clone());
            lance::Dataset::write(
                RecordBatchIterator::new(vec![Ok(rows)], schema),
                &format!("memory://{name}"),
                None,
            )
            .await
            .unwrap()
        };
        let current = schema(8, DenseElement::F16);
        // The table before 2.0 held a digest of the map in `connector_map_ref`.
        let old = Arc::new(Schema::new(
            current
                .fields()
                .iter()
                .filter(|f| f.name() != "connector_map")
                .map(|f| f.as_ref().clone())
                .chain([Field::new("connector_map_ref", DataType::Utf8, true)])
                .collect::<Vec<_>>(),
        ));
        assert!(matches!(
            crate::apply::check_table(&payload, Some(&table("old", old).await)),
            Err(WriterError::NamespaceLayoutOld)
        ));
        assert!(
            crate::apply::check_table(&payload, Some(&table("current", current).await)).is_ok()
        );
    }
    #[test]
    fn the_table_holds_exactly_the_reserved_built_in_columns() {
        let schema = schema(8, DenseElement::F16);
        let names: Vec<_> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(names, fyrr_core::attributes::BUILT_IN_COLUMNS);
    }
    #[tokio::test]
    async fn generation_pointer_reads_the_immutable_object_and_checks_its_digest() {
        let config = &crate::lease::tests::local_config("generation-pointer").0;
        let store = object_store::memory::InMemory::new();
        let root = Path::from("namespace");
        let policy: fyrr_core::publication::PolicyArtifact = fyrr_core::parse_contract(
            include_bytes!("../../../fixtures/contracts/policy-artifact/valid.json"),
        )
        .unwrap();
        let pointer = put_generation(&store, &root, "policy", policy.generation, &policy)
            .await
            .unwrap();
        let read: std::sync::Arc<fyrr_core::publication::PolicyArtifact> =
            fyrr_reader::artifact(config, &store, &root, "incarnation", &pointer)
                .await
                .unwrap();
        assert_eq!(*read, policy);
        store
            .put(
                &Path::from(format!("{root}/{}", pointer.object)),
                b"{}".to_vec().into(),
            )
            .await
            .unwrap();
        assert_eq!(
            fyrr_reader::artifact::<fyrr_core::publication::PolicyArtifact>(
                config,
                &store,
                &root,
                "another incarnation",
                &pointer
            )
            .await
            .unwrap_err(),
            fyrr_storage::StorageError::AuthorizationUnavailable
        );
    }

    /// The envelope after the last sequence is refused, not numbered again.
    #[test]
    fn a_cursor_at_its_last_sequence_puts_no_envelope() {
        let (config, _) = crate::lease::tests::local_config("sequence-limit");
        let mut state = initial_cursor(&config, "docs", SyncKind::Content);
        state.sequence = u64::MAX;
        assert_eq!(
            next_id(&config, &state, SyncKind::Content, "docs").unwrap_err(),
            WriterError::CursorSequenceOverflow
        );
        state.sequence = u64::MAX - 1;
        next_id(&config, &state, SyncKind::Content, "docs").unwrap();
    }

    #[test]
    fn embedding_calls_counts_split_texts_and_skips_quarantined_or_unpaid() {
        let doc = |op: ChangeOp, text: &str, vector: Option<Vec<f32>>| DocumentChange {
            op,
            root_id: "doc-1".into(),
            source_revision: (op == ChangeOp::Upsert).then(|| "r1".into()),
            revision_order: None,
            expected_prior_revision: None,
            permission_revision: None,
            readers: vec!["grp:team".into()],
            containers: Vec::new(),
            metadata: (op == ChangeOp::Upsert).then(|| fyrr_core::connector::DocumentMetadata {
                source_uri: "https://example.test/doc-1".into(),
                source_type: "page".into(),
                title: Some("Doc".into()),
                author: None,
                team: None,
                project: None,
                status: None,
                labels: Vec::new(),
                created_at: None,
                updated_at: None,
                connector_map: None,
            }),
            attributes: Vec::new(),
            sections: if op == ChangeOp::Upsert {
                vec![fyrr_core::connector::Section {
                    text: text.into(),
                    location: None,
                    readers: None,
                    vector,
                }]
            } else {
                Vec::new()
            },
        };
        let config_for = |extra: &str| {
            fyrr_core::config::parse(&format!(
                "[namespace]\nname='test'\n[storage]\nuri='file:///unused'\n\
                 {extra}\n\
                 [[sources]]\nid='docs'\ntype='local-files'\npermissions='fixed'\nreaders=['grp:team']\n"
            ))
            .unwrap()
            .config
        };
        let split_text = "ž".repeat(10_000);
        assert!(split_text.len() > crate::chunk::MAX_BYTES);

        let batch_one = config_for(
            "[embedding]\nendpoint='http://127.0.0.1:9/v1'\nbatch_size=1\n\
             spend={limit_microusd=100,max_call_microusd=10}",
        );
        assert_eq!(
            embedding_calls(
                &batch_one,
                &batch_one.sources[0],
                vec![doc(ChangeOp::Upsert, &split_text, None)]
            ),
            2
        );

        let batch_two = config_for(
            "[embedding]\nendpoint='http://127.0.0.1:9/v1'\nbatch_size=2\n\
             spend={limit_microusd=100,max_call_microusd=10}",
        );
        assert_eq!(
            embedding_calls(
                &batch_two,
                &batch_two.sources[0],
                vec![doc(ChangeOp::Upsert, &split_text, None)]
            ),
            1
        );

        // Deletes, pre-computed vectors, and quarantined oversized documents make no calls.
        let mut small_limit = batch_one.clone();
        small_limit.writer.document_max_bytes = fyrr_core::units::ByteSize::bytes(1_000);
        assert_eq!(
            embedding_calls(
                &small_limit,
                &small_limit.sources[0],
                vec![doc(ChangeOp::Upsert, &split_text, None)]
            ),
            0
        );
        assert_eq!(
            embedding_calls(
                &batch_one,
                &batch_one.sources[0],
                vec![
                    doc(ChangeOp::Delete, "", None),
                    doc(
                        ChangeOp::Upsert,
                        "short",
                        Some(vec![1.0; batch_one.embedding.vector_dimensions() as usize]),
                    ),
                ]
            ),
            0
        );

        // Without a paid service, no embedding calls are priced.
        let unpaid = config_for("[embedding]\nendpoint='http://127.0.0.1:9/v1'");
        assert_eq!(
            embedding_calls(
                &unpaid,
                &unpaid.sources[0],
                vec![doc(ChangeOp::Upsert, &split_text, None)]
            ),
            0
        );
        let keyword_only = config_for("");
        assert_eq!(
            embedding_calls(
                &keyword_only,
                &keyword_only.sources[0],
                vec![doc(ChangeOp::Upsert, &split_text, None)]
            ),
            0
        );
    }
}
