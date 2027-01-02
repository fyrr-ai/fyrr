//! A complete, authorized Git tree from the local project, without a provider host.
use super::{CommandCache, Preparation, kind_config, revisions, served_identity};
use crate::embedding::WriterEmbedding;
use crate::folder::project::Renderers;
use crate::lease::LeaseGuard;
use crate::prepare::{self, ContentChange, Judged};
use crate::sync_lease::{CursorLease, ScopeError};
use crate::{Result, WriterError, commit};
use futures::TryStreamExt;
use fyrr_core::Contract;
use fyrr_core::config::{Config, LoadedConfig, PermissionsMode, SourceConfig, StorageBackend};
use fyrr_core::connector::{
    BatchBody, CONNECTOR_CONTRACT_VERSION, ChangeOp, ConnectorBatch, CursorState, CursorStep,
    DocumentChange, SyncKind,
};
use fyrr_core::envelope::{BaseHead, EnvelopePayload, PreparedEnvelope};
use fyrr_core::limits::{Json, digest_json, json_len};
use fyrr_core::publication::ServingHead;
use std::collections::BTreeMap;

const SOURCE: &str = "folder";
const KIND: SyncKind = SyncKind::Content;

async fn tree_config(loaded: &LoadedConfig) -> Result<(Config, SourceConfig)> {
    if !matches!(
        loaded.config.storage.backend(),
        Some(StorageBackend::Local { .. })
    ) || loaded.config.sources.len() != 1
    {
        return Err(WriterError::SourceInvalid);
    }
    let (config, source) = kind_config(loaded, SOURCE, KIND).await?;
    if source.provider != "local-files"
        || source.permissions != PermissionsMode::Fixed
        || source.readers.is_empty()
        || source.readers != config.identity.stdio_readers
        || config.identity.stdio_user.is_none()
        || !config.identity.api_keys.is_empty()
        || config.identity.oidc.is_some()
        || source.pre_index.is_some()
        || source.retention_days.is_some()
        || source.row_error.is_some()
        || !config.embedding.omitted
        || config.namespace.settings.write_api.is_some()
    {
        return Err(WriterError::SourceInvalid);
    }
    Ok((config, source))
}

/// The head this tree would follow, and whether it already serves exactly
/// this cursor. Checks the live identity and policy first.
async fn served(
    config: &Config,
    renderers: Renderers,
    oid: &str,
    end: &str,
) -> Result<(ServingHead, bool)> {
    let revision = renderers.revision(oid);
    if renderers.cursor_revision(end).ok() != Some(&revision) {
        return Err(WriterError::BatchInvalid);
    }
    let cursor = CursorLease::peek(config, SOURCE, KIND).await?;
    let head = LeaseGuard::peek(config).await?;
    let current = cursor
        .as_ref()
        .and_then(|state| state.cursor.as_deref())
        .map(|cursor| renderers.cursor_revision(cursor))
        .transpose()?;
    if current.is_none() && head.content.is_some() {
        return Err(WriterError::CursorInvalid);
    }
    let identity = crate::io::identity(config, &head).await?;
    let policy = crate::io::policy(config, &head).await?;
    if *identity != commit::configured_identity(config, head.identity.generation)?
        || policy.fixed_grants != commit::fixed_grants(config)?
        || policy.read_only
        || policy.retired_sources.contains_key(SOURCE)
    {
        return Err(WriterError::AuthorizationUnavailable);
    }
    // A confirmed cursor alone says nothing about visibility after a crash.
    // Avoid both leases (and their writes) only for the published tree.
    if let Some(state) = &cursor
        && let Some(start) = &state.cursor
        && current == Some(&revision)
        && published(config, &head, state).await?
    {
        // An empty tree has no stored rows against which to check a replay.
        if start != end {
            return Err(WriterError::ChangedRowsInvalid);
        }
        return Ok((head, true));
    }
    Ok((head, false))
}

/// The cursor of this tree. The documents must be in the order of their IDs.
pub(crate) fn tree_cursor(renderers: Renderers, oid: &str, documents: &[DocumentChange]) -> String {
    let digest = digest_json(documents, Json::Compact);
    format!("{}:{digest}", renderers.revision(oid))
}

/// Accept a tree without its documents only if exactly this cursor is served.
pub(crate) async fn check_git_snapshot(
    loaded: &LoadedConfig,
    renderers: Renderers,
    oid: &str,
    end: &str,
) -> Result<()> {
    let (config, _) = tree_config(loaded).await?;
    if !served(&config, renderers, oid, end).await?.1 {
        return Err(WriterError::PublicationUnavailable);
    }
    Ok(())
}

/// Called only by the initialized project for its private worktree index.
/// The caller must finish and authorize the entire scan before calling, even
/// for an empty tree. Only this function derives deletes and predecessors.
/// Returns the served cursor and whether this call published it. A tree that
/// is already served is confirmed without a write.
pub(crate) async fn sync_git_snapshot(
    loaded: &LoadedConfig,
    renderers: Renderers,
    oid: &str,
    mut documents: Vec<DocumentChange>,
) -> Result<(String, bool)> {
    let (config, source) = tree_config(loaded).await?;
    let token = renderers.revision(oid);
    if documents.iter().any(|d| {
        d.op != ChangeOp::Upsert
            || d.source_revision.as_ref() != Some(&token)
            || d.expected_prior_revision.is_some()
            || d.revision_order.is_some()
            || d.permission_revision.is_some()
            || !d.containers.is_empty()
            || d.sections.iter().any(|s| s.vector.is_some())
    }) {
        return Err(WriterError::BatchInvalid);
    }
    if json_len(&documents, Json::Compact) as u64 > config.writer.envelope_max_bytes().as_u64() {
        return Err(WriterError::EnvelopeBoundsInvalid);
    }
    documents.sort_unstable_by(|a, b| a.root_id.cmp(&b.root_id));
    if documents
        .windows(2)
        .any(|pair| pair[0].root_id == pair[1].root_id)
    {
        return Err(WriterError::BatchInvalid);
    }
    let end = tree_cursor(renderers, oid, &documents);
    let (head, done) = served(&config, renderers, oid, &end).await?;
    if done {
        return Ok((end, false));
    }

    let (config, source) = (&config, &source);
    CursorLease::with(config, SOURCE, KIND, |lease| async move {
        LeaseGuard::with(config, |writer| async move {
            if served_identity(&writer.head().await?) != served_identity(&head) {
                return Err(WriterError::NamespaceChanged);
            }
            let preparation = Preparation {
                config,
                source,
                kind: KIND,
                lease: &lease,
                credentials: &Default::default(),
                revision_orders: false,
            };
            let published = preparation
                .git_tree(&writer, renderers, &token, documents, end.clone())
                .await?;
            Ok((end, published))
        })
        .await
    })
    .await
    .map_err(|error| match error {
        ScopeError::Operation(error) | ScopeError::Lease(error) => error,
    })
}

async fn published(config: &Config, head: &ServingHead, state: &CursorState) -> Result<bool> {
    let taken = commit::taken(config, head).await?;
    Ok(
        taken.watermark(SOURCE, KIND) == state.last.as_ref()
            && taken.rewind(SOURCE, KIND).is_none(),
    )
}

/// Accept only the single confirmed tree of this private index.
async fn pending_tree(
    config: &Config,
    renderers: Renderers,
    head: &ServingHead,
    state: &CursorState,
) -> Result<PreparedEnvelope> {
    let pending = commit::pending(config, head).await?;
    let [tree]: [_; 1] = pending.try_into().map_err(|_| WriterError::CursorInvalid)?;
    let EnvelopePayload::Content(payload) = &tree.payload else {
        return Err(WriterError::EnvelopeInvalid);
    };
    if state
        .last
        .as_ref()
        .is_none_or(|last| last.id != tree.envelope_id)
        || state.cursor.as_ref() != Some(&tree.cursor.end)
        || !tree.advances_cursor
        || renderers.cursor_revision(&tree.cursor.end).is_err()
        || tree
            .cursor
            .start
            .as_deref()
            .is_some_and(|s| renderers.cursor_revision(s).is_err())
        || !payload.quarantined.is_empty()
        || payload.documents.is_empty()
    {
        return Err(WriterError::CursorInvalid);
    }
    Ok(tree)
}

async fn publish(
    config: &Config,
    renderers: Renderers,
    writer: &LeaseGuard,
    state: &CursorState,
    count: usize,
) -> Result<()> {
    let tree = pending_tree(config, renderers, &writer.head().await?, state).await?;
    let mode = commit::CommitMode::Snapshot(count);
    Box::pin(commit::commit_as(
        config,
        mode,
        false,
        writer,
        vec![tree],
        &mut Default::default(),
        None,
    ))
    .await?;
    if !published(config, &writer.head().await?, state).await? {
        return Err(WriterError::BatchRejected);
    }
    Ok(())
}

impl Preparation<'_> {
    /// Returns whether it published the tree, not just confirmed its cursor.
    async fn git_tree(
        &self,
        writer: &LeaseGuard,
        renderers: Renderers,
        revision: &str,
        documents: Vec<DocumentChange>,
        end: String,
    ) -> Result<bool> {
        let config = self.config;
        let head = writer.head().await?;
        let pending = self.scan(&mut CommandCache::default(), &head).await?;
        let (mut state, _, _) = self.cursor_state(&pending, false).await?;
        if pending.confirmed_waits {
            // The previous process confirmed a tree but never served it. The
            // fresh scan may already be on a different branch. Link the new
            // complete tree directly to the publication, keeping the sequence
            // above the abandoned attempt. Only the cursor CAS supersedes it.
            let tree = pending_tree(config, renderers, &head, &state).await?;
            state.last = commit::taken(config, &head)
                .await?
                .watermark(SOURCE, KIND)
                .cloned();
            if tree.previous.as_ref() != state.last.as_ref().map(|last| &last.id) {
                return Err(WriterError::CursorInvalid);
            }
            state.cursor = tree.cursor.start;
        }
        // Compare with the effective predecessor, even after a rewind or
        // abandoning a confirmed proposal. An empty tree has no live rows.
        let prior_token = state
            .cursor
            .as_deref()
            .map(|cursor| renderers.cursor_revision(cursor))
            .transpose()?
            .map(str::to_owned);
        if prior_token.is_none() && head.content.is_some() {
            return Err(WriterError::CursorInvalid);
        }
        if prior_token.as_deref() == Some(revision) {
            if state.cursor.as_ref() != Some(&end) {
                return Err(WriterError::ChangedRowsInvalid);
            }
            if pending.confirmed_waits && published(config, &head, &state).await? {
                self.lease.write(state).await?;
                return Ok(false);
            }
        }
        let mut batch = ConnectorBatch {
            schema_version: CONNECTOR_CONTRACT_VERSION,
            source_id: SOURCE.into(),
            kind: KIND,
            cursor: CursorStep {
                start: state.cursor.clone(),
                end,
            },
            body: BatchBody::DocumentChanges { changes: documents },
        };
        batch.validate().map_err(|_| WriterError::BatchInvalid)?;
        let BatchBody::DocumentChanges { changes } = &mut batch.body else {
            unreachable!()
        };
        let mut changes = std::mem::take(changes);
        let mut previous = BTreeMap::new();
        let dataset = if commit::served_manifest(config, &head).await?.is_some() {
            let dataset = fyrr_storage::pinned(config, &head).await?;
            let mut pages =
                revisions::published_pages(&dataset, SOURCE, false, false, None, false).await?;
            while let Some(page) = pages.try_next().await? {
                for (root, prior) in page {
                    // A connector replay skips an unchanged source revision.
                    // Never let that hide different inputs under the same OID.
                    if Some(&prior) != prior_token.as_ref()
                        || prior == revision
                        || previous.insert(root, prior).is_some()
                    {
                        return Err(WriterError::ChangedRowsInvalid);
                    }
                }
            }
            Some(dataset)
        } else {
            None
        };
        for change in &mut changes {
            change.expected_prior_revision = previous.remove(&change.root_id);
        }
        changes.extend(previous.into_iter().map(|(root_id, prior)| DocumentChange {
            op: ChangeOp::Delete,
            root_id,
            expected_prior_revision: Some(prior),
            source_revision: None,
            revision_order: None,
            permission_revision: None,
            readers: Vec::new(),
            containers: Vec::new(),
            metadata: None,
            attributes: Vec::new(),
            sections: Vec::new(),
        }));
        state.updated_at = fyrr_core::clock::now();
        if changes.is_empty() {
            state.cursor = Some(batch.cursor.end);
            self.lease.write(state).await?;
            return Ok(false);
        }
        let changes: Vec<_> = changes
            .into_iter()
            .map(|change| {
                let judged = Judged::new(config, self.source, change);
                if judged.verdict.is_some() {
                    return Err(WriterError::DocumentInvalid);
                }
                Ok(ContentChange::Write(judged, None))
            })
            .collect::<Result<_>>()?;
        // A provider page confirms its own cursor. Refuse a tree that would
        // split across pages or lose a quarantined document.
        prepare::check_atomic(config, self.source, &changes, &[])?;
        let count = changes.len();
        let base = head.content.as_ref().map(|p| BaseHead {
            content_publication_id: p.publication_id.clone(),
            content_sequence: p.sequence,
            lance_version: p.lance_version,
        });
        let mut cache = WriterEmbedding::open(config, SOURCE).await?;
        prepare::content(
            config,
            self.source,
            &batch,
            changes,
            &mut state,
            self.lease,
            base,
            dataset.as_ref(),
            &mut cache,
            false,
            true,
            |page| {
                if page.documents.len() != count || !page.quarantined.is_empty() {
                    return Err(WriterError::DocumentInvalid);
                }
                Ok(())
            },
        )
        .await?;
        publish(config, renderers, writer, &state, count).await?;
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::apply::strings;
    use crate::python::sync_git_snapshot;
    use serde_json::json;

    #[tokio::test]
    async fn publish_one_complete_git_tree_or_keep_the_previous_one() {
        let (_, storage) = crate::lease::tests::local_config("git-tree");
        let loaded = fyrr_core::config::parse(&format!(
            "[namespace]\nname='folder'\n[storage]\nuri='file://{}'\n\
             [identity]\nstdio_user='me'\nstdio_readers=['usr:me']\nhashing_key={{env='PATH'}}\n\
             [[sources]]\nid='folder'\ntype='local-files'\npermissions='fixed'\nreaders=['usr:me']\n",
            storage.display()
        )).unwrap();
        let config = &loaded.config;
        commit::create(config).await.unwrap();
        let a = "a".repeat(40);
        let b = "b".repeat(40);
        let (old, new) = (Renderers(&[1]), Renderers(&[1, 2]));
        let document = |root: &str, revision: &str| -> DocumentChange {
            serde_json::from_value(json!({
                "root_id": root, "op": "upsert", "source_revision": old.revision(revision),
                "readers": ["usr:me"], "sections": [{"text": "příliš žluťoučký"}],
                "metadata": {"source_type": "git", "source_uri": root,
                    "connector_map": {"path": root, "revision": revision}}
            }))
            .unwrap()
        };
        let first = vec![document("old.rs", &a), document("lib.rs", &a)];
        let sync = async |revision: &str, documents| {
            Box::pin(sync_git_snapshot(&loaded, old, revision, documents)).await
        };
        let head = async || fyrr_storage::optional_head(config).await.unwrap().unwrap();
        let cursor = async || {
            CursorLease::peek(config, SOURCE, KIND)
                .await
                .unwrap()
                .unwrap()
        };

        // Fail the manifest write after the cursor has confirmed the whole tree.
        let manifests = storage.join("namespaces/folder/publications");
        std::fs::write(&manifests, []).unwrap();
        assert!(sync(&a, first.clone()).await.is_err());
        assert!(head().await.content.is_none());
        assert!(cursor().await.last.is_some());
        std::fs::remove_file(manifests).unwrap();
        assert!(sync(&a, first.clone()).await.unwrap().1);
        let before = head().await;
        let confirmed = cursor().await;
        let digest = digest_json(&first, Json::Compact);
        let cursor_text = confirmed.cursor.as_deref().unwrap();
        assert!(cursor_text.starts_with(&format!("git1:{a}:sha256:")));
        for invalid in [
            format!("git:{a}:{digest}"),
            format!("git2:{a}:{digest}"),
            format!("git01:{a}:{digest}"),
            format!("git1:{}:{digest}", "0".repeat(40)),
            format!("git1:{}:{digest}", a.to_uppercase()),
            format!("git1:{a}:sha256:bad"),
        ] {
            assert_eq!(
                old.cursor_revision(&invalid),
                Err(WriterError::CursorInvalid)
            );
        }
        assert_eq!(before.content.as_ref().unwrap().sequence, 1);
        let replay = sync(&a, first.iter().rev().cloned().collect()).await;
        assert!(!replay.unwrap().1);
        assert_eq!(head().await, before);
        assert_eq!(cursor().await, confirmed);

        assert_eq!(sync(&a, vec![]).await, Err(WriterError::ChangedRowsInvalid));
        assert_eq!(
            sync(&a, vec![first[0].clone(), first[0].clone()]).await,
            Err(WriterError::BatchInvalid)
        );
        let next = vec![document("nový soubor.rs", &b), document("lib.rs", &b)];
        let mut small = loaded.clone();
        // One file fits in a page, two would force a split.
        small.config.writer.commit.group_max_bytes =
            fyrr_core::units::ByteSize::bytes(prepare::BASE_BYTES + 4096);
        assert_eq!(
            Box::pin(sync_git_snapshot(&small, old, &b, next.clone())).await,
            Err(WriterError::EnvelopeBoundsInvalid)
        );
        let mut bad = next.clone();
        bad[0].sections[0].text.clear();
        assert_eq!(sync(&b, bad).await, Err(WriterError::DocumentInvalid));
        assert_eq!(head().await.content, before.content);
        assert_eq!(cursor().await.last, confirmed.last);
        assert_eq!(sync(&a, next.clone()).await, Err(WriterError::BatchInvalid));
        let mut denied = next.clone();
        denied[0].readers = vec!["usr:other".into()];
        assert_eq!(
            sync(&b, denied).await,
            Err(WriterError::LocalFilesReadersInvalid)
        );
        assert_eq!(head().await.content, before.content);

        sync(&b, next.clone()).await.unwrap();
        let after = head().await;
        assert_eq!(after.content.as_ref().unwrap().sequence, 2);
        assert_eq!(after.identity, before.identity);
        let policy = crate::io::policy(config, &after).await.unwrap();
        assert_eq!(policy.row_acl_sequence, Some(2));
        assert_eq!(
            policy.fixed_grants,
            crate::io::policy(config, &before)
                .await
                .unwrap()
                .fixed_grants
        );
        let rows = async |config: &Config, head: &ServingHead| {
            fyrr_storage::pinned(config, head)
                .await
                .unwrap()
                .scan()
                .filter("source_id = 'folder'")
                .unwrap()
                .try_into_batch()
                .await
                .unwrap()
        };
        let check_tree = |rows: arrow_array::RecordBatch, revision: &str, other: &str| {
            assert_eq!(rows.num_rows(), 2);
            let maps = rows
                .column_by_name("connector_map")
                .unwrap()
                .as_any()
                .downcast_ref::<arrow_array::LargeBinaryArray>()
                .unwrap();
            let paths = strings(&rows, "root_id").unwrap();
            let mut found = Vec::new();
            for row in 0..rows.num_rows() {
                let path = paths.value(row);
                found.push(path);
                assert_eq!(
                    strings(&rows, "source_revision").unwrap().value(row),
                    format!("git1:{revision}")
                );
                assert_eq!(
                    serde_json::from_slice::<serde_json::Value>(maps.value(row)).unwrap(),
                    json!({"path": path, "revision": revision})
                );
            }
            found.sort_unstable();
            assert_eq!(found, ["lib.rs", other]);
        };
        check_tree(rows(config, &after).await, &b, "nový soubor.rs");
        // A checkout can return to A, restoring a deleted root without B's rows.
        sync(&a, first.clone()).await.unwrap();
        let back = head().await;
        assert_eq!(back.content.as_ref().unwrap().sequence, 3);
        check_tree(rows(config, &back).await, &a, "old.rs");
        assert_eq!(sync(&a, next.clone()).await, Err(WriterError::BatchInvalid));

        // Same source and namespace, separate worktree storage. An interrupted
        // A there must never be published on the way to the new checkout B.
        let (other, directory) = crate::lease::tests::local_config("other-tree");
        let mut linked = loaded.clone();
        linked.config.storage = other.storage;
        commit::create(&linked.config).await.unwrap();
        let blocked = directory.join("namespaces/folder/publications");
        // Before any publication an empty tree confirms only its commit. It
        // also abandons an interrupted A.
        let c = "c".repeat(40);
        for _ in 0..2 {
            let empty = Box::pin(sync_git_snapshot(&linked, old, &c, vec![])).await;
            let (end, published) = empty.unwrap();
            assert!(!published);
            let peek = async || CursorLease::peek(&linked.config, SOURCE, KIND).await;
            let confirmed = peek().await.unwrap().unwrap();
            assert!(confirmed.last.is_none());
            let replay = Box::pin(sync_git_snapshot(&linked, old, &c, vec![])).await;
            assert_eq!(replay, Ok((end.clone(), false)));
            assert_eq!(peek().await.unwrap().unwrap(), confirmed);
            let check = async |end| crate::python::check_git_snapshot(&linked, old, &c, end).await;
            check(&end).await.unwrap();
            std::fs::write(&blocked, []).unwrap();
            assert!(
                Box::pin(sync_git_snapshot(&linked, old, &a, first.clone()))
                    .await
                    .is_err()
            );
            // The cursor names A now, which nothing serves.
            assert!(check(&end).await.is_err());
            std::fs::remove_file(&blocked).unwrap();
        }
        Box::pin(sync_git_snapshot(&linked, old, &b, next.clone()))
            .await
            .unwrap();
        let other_head = fyrr_storage::optional_head(&linked.config)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(other_head.content.as_ref().unwrap().sequence, 1);
        check_tree(
            rows(&linked.config, &other_head).await,
            &b,
            "nový soubor.rs",
        );
        sync(&a, first).await.unwrap();
        assert_eq!(head().await, back);
        sync(&c, vec![]).await.unwrap();
        assert_eq!(rows(config, &head().await).await.num_rows(), 0);
        assert_eq!(
            sync(&c, vec![document("old.rs", &c)]).await,
            Err(WriterError::ChangedRowsInvalid)
        );

        // A later renderer replaces the tree of an unchanged commit once.
        // An empty one advances only the cursor.
        let upgraded = |root: &str, oid: &str| {
            let mut change = document(root, oid);
            change.source_revision = Some(new.revision(oid));
            change.sections.push(
                serde_json::from_value(json!({
                    "text": "kůň", "location": {"kind": "code", "index": 2}
                }))
                .unwrap(),
            );
            change
        };
        let empty = head().await;
        let replace =
            async |documents| Box::pin(sync_git_snapshot(&loaded, new, &c, documents)).await;
        replace(vec![]).await.unwrap();
        assert_eq!(head().await.content, empty.content);
        let confirmed = cursor().await;
        assert!(confirmed.cursor.as_ref().unwrap().starts_with("git2:"));
        replace(vec![]).await.unwrap();
        assert_eq!(cursor().await, confirmed);
        assert_eq!(
            replace(vec![upgraded("old.rs", &c)]).await,
            Err(WriterError::ChangedRowsInvalid)
        );
        assert_eq!(sync(&c, vec![]).await, Err(WriterError::CursorInvalid));

        // Interrupt a populated upgrade after its cursor is confirmed.
        let sync = async |renderers, oid: &str, documents: &[DocumentChange]| {
            Box::pin(sync_git_snapshot(
                &linked,
                renderers,
                oid,
                documents.to_vec(),
            ))
            .await
        };
        let head = async || {
            fyrr_storage::optional_head(&linked.config)
                .await
                .unwrap()
                .unwrap()
        };
        let cursor = async || {
            let state = CursorLease::peek(&linked.config, SOURCE, KIND).await;
            state.unwrap().unwrap().cursor.unwrap()
        };
        let allow = |mode| {
            use std::os::unix::fs::PermissionsExt;
            let manifests = directory.join("namespaces/folder/publications");
            std::fs::set_permissions(manifests, std::fs::Permissions::from_mode(mode)).unwrap();
        };
        let tree = [upgraded("nový soubor.rs", &b), upgraded("lib.rs", &b)];
        let served = cursor().await;
        allow(0o500);
        let interrupted = sync(new, &b, &tree).await;
        allow(0o700);
        assert_eq!(interrupted, Err(WriterError::StorageUnavailable));
        assert_eq!(head().await.content, other_head.content);
        assert!(cursor().await.starts_with("git2:"));
        // Neither build may answer now. The old one can no longer write.
        assert_eq!(sync(old, &b, &next).await, Err(WriterError::CursorInvalid));
        for end in [cursor().await, served] {
            let check = crate::python::check_git_snapshot(&linked, new, &b, &end);
            assert!(check.await.is_err());
        }
        let mut denied = tree.clone();
        denied[0].readers = vec!["usr:other".into()];
        assert_eq!(
            sync(new, &b, &denied).await,
            Err(WriterError::LocalFilesReadersInvalid)
        );
        assert_eq!(head().await.content, other_head.content);

        let check = async |oid: &str, count: usize| {
            let rows = rows(&linked.config, &head().await).await;
            assert_eq!(rows.num_rows(), count);
            let revisions = strings(&rows, "source_revision").unwrap();
            assert!((0..count).all(|row| revisions.value(row) == format!("git2:{oid}")));
        };
        sync(new, &b, &tree).await.unwrap();
        let done = head().await;
        assert_eq!(done.content.as_ref().unwrap().sequence, 2);
        assert_eq!(done.identity, other_head.identity);
        check(&b, 4).await;
        sync(new, &b, &tree).await.unwrap();
        assert_eq!(head().await, done);
        // The same generation must always render the same tree.
        for other in [&tree[..1], &[]] {
            assert_eq!(
                sync(new, &b, other).await,
                Err(WriterError::ChangedRowsInvalid)
            );
        }
        for refused in [old, Renderers(&[1, 3])] {
            let mut change = document("lib.rs", &b);
            change.source_revision = Some(refused.revision(&b));
            assert_eq!(
                sync(refused, &b, &[change]).await,
                Err(WriterError::CursorInvalid)
            );
        }
        assert_eq!(head().await, done);
        sync(new, &a, &[upgraded("old.rs", &a)]).await.unwrap();
        check(&a, 2).await;
        sync(new, &b, &tree).await.unwrap();
        check(&b, 4).await;

        // Exclusive maintenance starts only from the publication that was verified.
        let verified = head().await;
        let maintain = async |id: &str| {
            Box::pin(crate::maintenance::maintain_exclusive(
                &linked.config,
                id.into(),
            ))
            .await
        };
        let replaced = &done.content.as_ref().unwrap().publication_id;
        assert_eq!(
            maintain(replaced).await,
            Err(WriterError::PublicationUnavailable)
        );
        assert_eq!(head().await.content, verified.content);
        let current = &verified.content.as_ref().unwrap().publication_id;
        let removed = maintain(current).await.unwrap();
        assert!(removed["deleted_files"].as_u64() > Some(0));
        check(&b, 4).await;
    }
}
