//! Restoring a publication, and a head whose manifest is gone.

use crate::{Result, WriterError};

use super::{age, lineage, retained};
use crate::{commit, lease::LeaseGuard};
use futures::TryStreamExt;
use fyrr_core::config::Config;
use fyrr_core::publication::{
    ContentManifest, ContentPointer, HISTORY_CUT_OBJECT, HistoryCut, ServingHead,
};
use fyrr_storage::{namespace_store, pinned};
use lance::Dataset;
use lance::index::DatasetIndexExt;
use lance::table::format::IndexMetadata;
use object_store::{ObjectStore, ObjectStoreExt};
use std::collections::{BTreeMap, BTreeSet};

/// Publishes the version of a retained publication again: a plain Lance restore
/// under the namespace lease. The rows come back as they were then, with the
/// readers they had. Only a namespace written through the write API restores; one
/// of connector sources fails with `restore_unsupported` and recovers by a sync or
/// `writer namespace copy`. So does one with a retired source, whose purged rows a
/// restore would bring back.
pub(crate) async fn restore(config: &Config, publication: &str) -> Result<serde_json::Value> {
    if !fyrr_core::limits::prefixed_hex(publication, "pub-", 32) {
        return Err(WriterError::PublicationIdInvalid);
    }
    // Judged before the lease, so a refusal writes nothing, and again under
    // it, where a retirement can no longer land in between.
    if let Some(head) = fyrr_storage::optional_head(config).await? {
        restorable(config, &head).await?;
    }
    // Its one scan is of what it publishes ([`crate::sidecars::scan_published`]).
    crate::lease::LeaseGuard::with_unscanned(config, |lease| async move {
        restorable(config, &lease.head().await?).await?;
        // Keep the native publication future off the caller's stack.
        Box::pin(restore_held(config, &lease, publication)).await
    })
    .await
}

/// Publishes the version of the head again when the manifest it names is missing (a
/// maintenance that missed a lease takeover could delete it, and nothing reads or writes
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
pub(crate) async fn restore_missing_head(config: &Config) -> Result<serde_json::Value> {
    let Some(head) = fyrr_storage::optional_head(config).await? else {
        return Ok(serde_json::json!({"restored": false}));
    };
    if !manifest_missing(config, &head).await? {
        return Ok(serde_json::json!({"restored": false}));
    }
    let effective = effective_config(config, &head).await?;
    recoverable(&effective, &head).await?;
    crate::lease::LeaseGuard::with_unscanned(config, |lease| async move {
        Box::pin(restore_missing_held(config, &lease)).await
    })
    .await
}

/// Whether `head` names a publication manifest that storage does not have.
pub(super) async fn manifest_missing(config: &Config, head: &ServingHead) -> Result<bool> {
    let Some(pointer) = head.content.as_ref() else {
        return Ok(false);
    };
    let (store, root) = namespace_store(config)?;
    match store
        .head(&fyrr_storage::object_path(&root, &pointer.manifest))
        .await
    {
        Ok(_) => Ok(false),
        Err(object_store::Error::NotFound { .. }) => Ok(true),
        Err(_) => Err(WriterError::StorageUnavailable),
    }
}

/// The manifest the new publication follows and the head's version, if the head whose
/// manifest is missing can be published again.
pub(super) async fn recoverable(
    config: &Config,
    head: &ServingHead,
) -> Result<(ContentManifest, Dataset)> {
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

pub(super) fn pointer_of(manifest: &ContentManifest) -> ContentPointer {
    ContentPointer {
        publication_id: manifest.publication_id.clone(),
        sequence: manifest.sequence,
        lance_version: manifest.lance_version,
        manifest: format!("publications/{}.json", manifest.publication_id),
        committed_at: manifest.committed_at,
    }
}

/// The configuration overlaid with the namespace's current policy settings, read
/// fresh from storage and bound to the head's namespace and policy generation.
async fn effective_config(config: &Config, head: &ServingHead) -> Result<Config> {
    let (store, root) = namespace_store(config)?;
    let policy = crate::commit::rewritable_policy(config, store.as_ref(), &root, head).await?;
    if policy.namespace != config.namespace.name || policy.generation != head.policy.generation {
        return Err(WriterError::AuthorizationUnavailable);
    }
    config
        .with_settings(&policy.settings)
        .ok_or(WriterError::ConfigurationInvalid)
}

pub(super) async fn restore_missing_held(
    config: &Config,
    lease: &LeaseGuard,
) -> Result<serde_json::Value> {
    let head = lease.head().await?;
    if !manifest_missing(config, &head).await? {
        return Ok(serde_json::json!({"restored": false}));
    }
    let config = &effective_config(config, &head).await?;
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
    // The missing version could have added sources, records or distinct URIs.
    follows.stats.documents = None;
    // The first connector publication builds the locator indexes. The file
    // may name a source that has never synced, or omit one that has.
    if config.namespace.settings.write_api.is_none()
        || chosen.has_connector_sources()
        || (config.namespace.settings.has_connector_columns()
            && dataset
                .load_indices()
                .await?
                .iter()
                .any(|i| i.name == "source_uri_idx"))
    {
        follows.stats.documents = Some(Default::default());
        follows.stats.empty_metadata = None;
    }
    let incarnation = after.incarnation.clone();
    let (_, manifest) = commit::publish(
        config,
        lease,
        &dataset,
        after,
        work,
        commit::PublishOptions {
            checked: Some((&pointer, &follows)),
            ..commit::PublishOptions::default()
        },
    )
    .await?;
    crate::sidecars::scan_published(config, &incarnation, &manifest).await;
    Ok(serde_json::json!({
        "restored": true,
        "lance_version": missing.lance_version,
        "after_publication": chosen.publication_id,
        "missing_publication": missing.publication_id,
    }))
}

/// Every data, deletion and index file of `dataset`'s version is in storage.
pub(super) async fn version_whole(config: &Config, dataset: &Dataset) -> Result<()> {
    let indexes = dataset.load_indices().await?;
    if !files_present(config, dataset, &indexes, |_| true, None).await? {
        return Err(WriterError::HeadUnrecoverable);
    }
    Ok(())
}

/// Whether every data and deletion file of `dataset`'s version is in storage,
/// and every file of each of its `indexes` that `kept` names, by one listing of
/// the dataset. An index's files are those Lance names, and those `manifest`, a
/// publication of the version, lists under the index.
///
/// Lance names none when it could not list them at commit. Which files such an
/// index needs is then not known, so the version is not taken as whole: one
/// that lost a file would pass every check.
async fn files_present(
    config: &Config,
    dataset: &Dataset,
    indexes: &[IndexMetadata],
    kept: impl Fn(&str) -> bool,
    manifest: Option<&ContentManifest>,
) -> Result<bool> {
    let (store, root) = namespace_store(config)?;
    let dataset_root = root.join("dataset.lance");
    let files: BTreeSet<String> = store
        .list(Some(&dataset_root))
        .map_ok(|object| fyrr_storage::relative_path(&object.location, &dataset_root))
        .try_collect()
        .await?;
    let kept: Vec<_> = indexes.iter().filter(|index| kept(&index.name)).collect();
    // Debug builds only: a test takes the file lists as unknown, as a listing
    // that failed at commit leaves them, to drive this refusal through a command.
    let unknown = fyrr_core::knobs::Knob::IndexFilesUnknown.set();
    let Some(named) = kept
        .iter()
        .map(|index| index.files.as_ref().filter(|_| !unknown))
        .collect::<Option<Vec<_>>>()
    else {
        return Ok(false);
    };
    Ok(fyrr_storage::data_paths(dataset)
        .iter()
        .all(|path| files.contains(path))
        && kept.iter().zip(named).all(|(index, named)| {
            let prefix = format!("_indices/{}/", index.uuid);
            named
                .iter()
                .all(|file| files.contains(&format!("{prefix}{}", file.path)))
                && manifest
                    .iter()
                    .flat_map(|manifest| &manifest.files)
                    .filter(|file| file.path.starts_with(&prefix))
                    .all(|file| files.contains(&file.path))
        }))
}

/// The newest manifest in storage of `head`'s namespace, below `sequence` or at it, whose
/// chain is whole down to the cut: each manifest it names before the cut is listed, reads
/// as a manifest, and has a lower sequence. A read that fails is an error, not a hole.
pub(super) async fn newest_whole(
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
        let relative = fyrr_storage::relative_path(&object.location, &root);
        match fyrr_storage::read_manifest(store.as_ref(), &root, &relative).await {
            Ok(manifest) => drop(manifests.insert(manifest.publication_id.clone(), manifest)),
            // One that does not parse is no link of a chain.
            Err(fyrr_storage::StorageError::PublicationInvalid) => {}
            Err(error) => return Err(error.into()),
        }
    }
    let cut: Option<HistoryCut> = match store.get(&root.clone().join(HISTORY_CUT_OBJECT)).await {
        Ok(object) => Some(fyrr_storage::parse_stored(
            &object
                .bytes()
                .await
                .map_err(|_| WriterError::StorageUnavailable)?,
            fyrr_storage::StorageError::PublicationInvalid,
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

/// Refuse connector inputs before taking the lease. Check the chains in the
/// retained manifests when restore reads them under the lease.
pub(super) async fn restorable(config: &Config, head: &ServingHead) -> Result<()> {
    let policy = crate::io::policy(config, head).await?;
    if policy.settings.namespace.write_api.is_none()
        || !config.sources.is_empty()
        || policy.has_connector_grants()
    {
        return Err(WriterError::RestoreUnsupported);
    }
    Ok(())
}

pub(super) async fn restore_held(
    config: &Config,
    lease: &LeaseGuard,
    publication: &str,
) -> Result<serde_json::Value> {
    // Damaged history and a target that cannot come back are refused before
    // recovery writes a native version or publishes.
    let head = lease.head().await?;
    let config = &effective_config(config, &head).await?;
    let retained = retained(config, &head, None).await?;
    if retained.iter().any(ContentManifest::has_connector_sources) {
        return Err(WriterError::RestoreUnsupported);
    }
    let target = retained
        .iter()
        .find(|m| m.publication_id == publication)
        .filter(|m| {
            age(m.committed_at).is_none_or(|age| age < config.writer.purge_window.as_duration())
        })
        .ok_or(WriterError::RestoreHorizonExpired)?;
    let served = pinned(config, &head).await?;
    let mut dataset = served
        .checkout_version(target.lance_version)
        .await
        .map_err(|_| WriterError::RestoreHorizonExpired)?;
    // Every file the restored publication lists is still in storage: its
    // version's data and deletion files, and the files of the indexes it keeps.
    // An index the settings have switched off since is dropped below, so its
    // files are not needed. A file that is gone refuses the restore before
    // anything is written.
    let indexes = dataset.load_indices().await?;
    let built: BTreeSet<_> = indexes.iter().map(|index| index.name.clone()).collect();
    let dropped = commit::switched_off(config, &built);
    let kept = |name: &str| {
        commit::published_index(config, name) && !dropped.iter().any(|index| index == name)
    };
    if !files_present(config, &dataset, &indexes, kept, Some(target)).await? {
        return Err(WriterError::RestoreHorizonExpired);
    }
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
        Some(&served),
    ))
    .await?;
    // An index that the settings have switched off since does not come back.
    commit::drop_attribute_indexes(config, lease, &mut dataset, &mut work).await?;
    let incarnation = head.incarnation.clone();
    let (_, manifest) = commit::publish(
        config,
        lease,
        &dataset,
        head,
        work,
        commit::PublishOptions {
            acl_changed: true,
            // The indexes stand as the restored publication built them.
            carry: Some(&target.settings.namespace.attribute_indexes),
            // Its files come back with the digests their writer recorded.
            known: Some(target),
            ..commit::PublishOptions::default()
        },
    )
    .await?;
    let version = manifest.lance_version;
    // Its files come from `target`, so no job was queued for their sidecars.
    crate::sidecars::scan_published(config, &incarnation, &manifest).await;
    Ok(serde_json::json!({
        "restored": true,
        "lance_version": version,
        "from_publication": target.publication_id,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use fyrr_core::envelope::FileRef;
    use object_store::path::Path;

    /// A version that keeps an index Lance names no files of is not whole, even
    /// with every file its publication lists in storage, or with no publication
    /// (`--missing-head`'s `version_whole`) and files of the index in storage:
    /// which files the index needs is not known, so one that lost a file could
    /// not be told apart. Switched off, the index is not needed.
    #[tokio::test]
    async fn a_kept_index_lance_names_no_files_of_refuses_a_restore() {
        let (config, root) = crate::lease::tests::local_config("unnamed-present");
        // A namespace whose storage the writer recognizes.
        crate::lease::tests::put_head(&config).await;
        let uri = fyrr_storage::dataset_uri(&config);
        let (dataset, index) = crate::lease::tests::unnamed_index(&uri).await;
        let native = std::path::PathBuf::from(uri.strip_prefix("file-object-store://").unwrap());
        let prefix = format!("_indices/{}/", index.uuid);
        let mut target: ContentManifest = serde_json::from_str(include_str!(
            "../../../../fixtures/contracts/content-manifest/manifest.json"
        ))
        .unwrap();
        target.files = std::fs::read_dir(native.join(&prefix))
            .unwrap()
            .map(|entry| FileRef {
                path: format!("{prefix}{}", entry.unwrap().file_name().to_str().unwrap()),
                size_bytes: 0,
                digest: fyrr_core::pages::digest(b""),
            })
            .collect();
        let versions = dataset.versions().await.unwrap().len();
        let indexes = [index.clone()];
        let present = async |kept: bool, manifest| {
            files_present(&config, &dataset, &indexes, |_| kept, manifest).await
        };
        assert!(!present(true, Some(&target)).await.unwrap());
        assert!(present(false, Some(&target)).await.unwrap());
        assert!(!present(true, None).await.unwrap());
        assert!(present(false, None).await.unwrap());
        let latest = lance::Dataset::open(&uri).await.unwrap();
        assert_eq!(latest.versions().await.unwrap().len(), versions);
        std::fs::remove_dir_all(root).unwrap();
    }

    /// Forward clock skew on a publishing writer must not cause `restore_held` to
    /// falsely reject a publication whose `committed_at` is in the future, while
    /// an expired publication is still rejected with `RestoreHorizonExpired`.
    #[tokio::test]
    async fn restore_held_accepts_future_skewed_publication_timestamp() {
        let (config, root) = crate::lease::tests::created("clock-skew-restore").await;
        let lease = LeaseGuard::acquire(&config).await.unwrap();
        let (store, ns) = namespace_store(&config).unwrap();
        let mut head = lease.head().await.unwrap();
        let mut manifest: ContentManifest = serde_json::from_str(include_str!(
            "../../../../fixtures/contracts/content-manifest/manifest.json"
        ))
        .unwrap();
        let now = fyrr_core::clock::now();
        let purge_window =
            chrono::Duration::from_std(config.writer.purge_window.as_duration()).unwrap();
        manifest.namespace = config.namespace.name.clone();
        manifest.incarnation = head.incarnation.clone();
        let chains = std::mem::take(&mut manifest.chains);
        manifest.previous_publication_id = None;
        manifest.sequence = 1;
        manifest.publication_id = format!("pub-{}", "1".repeat(32));
        manifest.committed_at = now - purge_window - chrono::Duration::minutes(1);
        let expired_id = manifest.publication_id.clone();
        let expired_path = format!("publications/{expired_id}.json");
        store
            .put(
                &Path::from(format!("{ns}/{expired_path}")),
                fyrr_core::write_contract(&manifest).into(),
            )
            .await
            .unwrap();

        let mut future = manifest;
        future.previous_publication_id = Some(expired_id.clone());
        future.sequence = 2;
        future.publication_id = format!("pub-{}", "2".repeat(32));
        future.committed_at = now + chrono::Duration::minutes(10);
        let future_id = future.publication_id.clone();
        let future_path = format!("publications/{future_id}.json");
        store
            .put(
                &Path::from(format!("{ns}/{future_path}")),
                fyrr_core::write_contract(&future).into(),
            )
            .await
            .unwrap();

        head.content = Some(ContentPointer {
            publication_id: future_id.clone(),
            sequence: future.sequence,
            lance_version: future.lance_version,
            manifest: future_path.clone(),
            committed_at: future.committed_at,
        });
        lease.publish(head).await.unwrap();

        assert_eq!(
            restore_held(&config, &lease, &expired_id)
                .await
                .unwrap_err(),
            WriterError::RestoreHorizonExpired
        );
        // Past the purge-window filter, `restore_held` proceeds to open the
        // absent dataset (`StorageUnavailable`), never failing with
        // `RestoreHorizonExpired`.
        let err = restore_held(&config, &lease, &future_id).await.unwrap_err();
        assert_eq!(
            err,
            WriterError::StorageUnavailable,
            "future-skewed publication must pass the horizon check and hit missing dataset"
        );

        future.chains = chains;
        store
            .put(
                &Path::from(format!("{ns}/{future_path}")),
                fyrr_core::write_contract(&future).into(),
            )
            .await
            .unwrap();
        assert_eq!(
            restore_held(&config, &lease, &future_id).await,
            Err(WriterError::RestoreUnsupported)
        );
        lease.release().await.unwrap();
        std::fs::remove_dir_all(root).unwrap();
    }

    /// On a schema-changed API namespace whose live `policy.settings` diverge from a
    /// stale CLI `config` (different dimensions, analyzer, and newly added attributes),
    /// `verify`, `restore_missing_head`, and `restore` must all operate on the live
    /// policy settings so readers and subsequent `verify` runs never see `IncompatibleIndex`.
    #[tokio::test]
    async fn restore_missing_head_restore_and_verify_use_live_policy_settings() {
        use fyrr_core::attributes::{AttributeIndex, AttributeType};
        use std::sync::atomic::AtomicBool;

        let (_, root) = crate::lease::tests::local_config("schema-restore-verify");
        let mut api_config = fyrr_core::config::parse(&format!(
            "[namespace]\nname='schema-restore-verify'\n\
             [namespace.analyzer]\nlanguage='english'\n\
             [namespace.write_api]\nopen=true\n\
             [storage]\nuri='file://{}'\n\
             [embedding]\nendpoint='http://127.0.0.1:9/v1'\ndimensions=8\n",
            root.display()
        ))
        .unwrap()
        .config;
        api_config.identity.hashing_key = Some(fyrr_core::config::SecretRef { env: "PATH".into() });
        crate::commit::create(&api_config).await.unwrap();

        // Publish an initial document (pub 1) via the direct write API path.
        let head1 = fyrr_storage::optional_head(&api_config)
            .await
            .unwrap()
            .unwrap();
        let (writes, mut queue) = crate::commit::Queue::new();
        let (write, reply) = crate::commit::direct::tests::write(&api_config, &head1.incarnation);
        assert!(writes.send(write).is_ok());
        crate::commit::direct(
            &api_config,
            &mut queue,
            false,
            &AtomicBool::new(false),
            &|| false,
        )
        .await
        .unwrap();
        assert!(matches!(reply.await, Ok(Ok(_))));
        let pub1_head = fyrr_storage::optional_head(&api_config)
            .await
            .unwrap()
            .unwrap();
        let pub1_id = pub1_head.content.as_ref().unwrap().publication_id.clone();
        let mut mixed = api_config.clone();
        mixed.sources = serde_json::from_str(r#"[{"id":"docs","type":"test"}]"#).unwrap();
        assert_eq!(
            restorable(&mixed, &pub1_head).await,
            Err(WriterError::RestoreUnsupported)
        );

        // Change schema via the API path: add attribute `category` with full_text enabled (pub 2).
        crate::commit::change_schema(&api_config, |_, current| {
            let mut next = current.clone();
            next.namespace
                .attributes
                .insert("category".into(), AttributeType::String);
            next.namespace.attribute_indexes.insert(
                "category".into(),
                AttributeIndex {
                    full_text: true,
                    ..AttributeIndex::default()
                },
            );
            Ok(next)
        })
        .await
        .unwrap();
        let pub2_head = fyrr_storage::optional_head(&api_config)
            .await
            .unwrap()
            .unwrap();
        let pub2_manifest_path = pub2_head.content.as_ref().unwrap().manifest.clone();

        // Stale CLI config: default dimensions (1024), default analyzer, no `category` attribute.
        let mut stale_config = fyrr_core::config::parse(&format!(
            "[namespace]\nname='schema-restore-verify'\n\
             [storage]\nuri='file://{}'\n\
             [embedding]\nendpoint='http://127.0.0.1:9/v1'\n",
            root.display()
        ))
        .unwrap()
        .config;
        stale_config.identity.hashing_key =
            Some(fyrr_core::config::SecretRef { env: "PATH".into() });

        // 1. `verify` with stale CLI config must succeed against live policy settings.
        let verified = crate::maintenance::verify(&stale_config).await.unwrap();
        assert_eq!(verified["verified"], true);

        // 2. Delete pub 2's manifest and run `restore_missing_head` with stale CLI config.
        let (store, ns) = namespace_store(&stale_config).unwrap();
        store
            .delete(&Path::from(format!("{ns}/{pub2_manifest_path}")))
            .await
            .unwrap();
        let recovered = restore_missing_head(&stale_config).await.unwrap();
        assert_eq!(recovered["restored"], true);
        let after_missing = fyrr_storage::optional_head(&stale_config)
            .await
            .unwrap()
            .unwrap();
        let after_manifest: ContentManifest = fyrr_storage::read_manifest(
            store.as_ref(),
            &ns,
            &after_missing.content.as_ref().unwrap().manifest,
        )
        .await
        .unwrap();
        assert!(
            after_manifest
                .settings
                .namespace
                .attributes
                .contains_key("category"),
            "restored missing-head manifest must carry live policy attributes"
        );
        assert_eq!(
            crate::maintenance::verify(&stale_config).await.unwrap()["verified"],
            true
        );

        // 3. `restore` back to pub 1 (before `category` existed) with stale CLI config must
        //    add the `category` column from live policy settings and pass `verify`.
        let restored = restore(&stale_config, &pub1_id).await.unwrap();
        assert_eq!(restored["restored"], true);
        let after_restore = fyrr_storage::optional_head(&stale_config)
            .await
            .unwrap()
            .unwrap();
        let restored_dataset = pinned(&stale_config, &after_restore).await.unwrap();
        assert!(
            restored_dataset.schema().field("category").is_some(),
            "restored dataset must include live policy attribute column `category`"
        );
        assert_eq!(
            crate::maintenance::verify(&stale_config).await.unwrap()["verified"],
            true
        );

        // 4. `effective_config` / `restore_missing_held` must bypass any pre-lease
        //    artifact cache: deleting the policy object after warming the cache must
        //    fail recovery instead of publishing a manifest with an unreadable policy.
        let latest = fyrr_storage::optional_head(&stale_config)
            .await
            .unwrap()
            .unwrap();
        crate::io::policy_in(&stale_config, store.as_ref(), &ns, &latest)
            .await
            .unwrap();
        store
            .delete(&Path::from(format!("{ns}/{}", latest.policy.object)))
            .await
            .unwrap();
        store
            .delete(&Path::from(format!(
                "{ns}/{}",
                latest.content.as_ref().unwrap().manifest
            )))
            .await
            .unwrap();
        let lease = LeaseGuard::acquire(&stale_config).await.unwrap();
        assert_eq!(
            restore_missing_held(&stale_config, &lease)
                .await
                .unwrap_err(),
            WriterError::StorageUnavailable,
            "missing policy object must fail restore_missing_held even when cached"
        );
        let _ = lease.release().await;
        std::fs::remove_dir_all(root).unwrap();
    }
}
