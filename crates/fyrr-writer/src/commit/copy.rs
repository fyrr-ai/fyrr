use super::namespace::{new_head, remove};
use super::publication::write_manifest;
use super::*;
use crate::lease::rewritten;
use fyrr_core::config::{StorageBackend, StorageConfig};
use fyrr_core::connector::CursorState;

mod inputs;

/// What a copy writes before its head exists, with its sidecars
/// ([`crate::sidecars::is_sidecar`]). Whatever else lies under the
/// destination's prefix, a deletion's fence or another key under `pages/`
/// included, is not its debris.
const DEBRIS: [&str; 8] = [
    "dataset.lance/",
    "identity/",
    "policy/",
    "publications/",
    "cursors/",
    "members/",
    "grants/",
    "directory/",
];

/// Whether one storage is the other, contains it or lies inside it, so that
/// removing the outer one removes both. The location only: the key does not
/// make another storage.
fn overlaps(from: &StorageConfig, to: &StorageConfig) -> bool {
    match (from.backend(), to.backend()) {
        (Some(StorageBackend::Local { root: from }), Some(StorageBackend::Local { root: to })) => {
            let (from, to) = (resolved(&from), resolved(&to));
            from.starts_with(&to) || to.starts_with(&from)
        }
        (
            Some(StorageBackend::S3 { bucket, prefix }),
            Some(StorageBackend::S3 {
                bucket: to_bucket,
                prefix: to_prefix,
            }),
        ) => {
            let (prefix, to_prefix) = (Path::from(prefix), Path::from(to_prefix));
            (&from.endpoint, bucket) == (&to.endpoint, to_bucket)
                && (prefix.prefix_matches(&to_prefix) || to_prefix.prefix_matches(&prefix))
        }
        _ => false,
    }
}

/// The path with the symlinks of its existing part resolved; the rest, which a
/// copy would create, has none.
fn resolved(root: &std::path::Path) -> std::path::PathBuf {
    root.ancestors()
        .find_map(|existing| {
            let rest = root.strip_prefix(existing).ok()?;
            Some(existing.canonicalize().ok()?.join(rest))
        })
        .unwrap_or_else(|| root.to_owned())
}

/// Copies the namespace `from` into the storage of `to`, under the same name:
/// the hashes in its rows are keyed by the name, so no other name would find
/// them.
///
/// The copy is the version the source's head serves when the command starts,
/// with the policy and identity the head names. Lance copies that version's
/// files. The source is only read. The copy's head is written last, so a copy
/// that stops earlier leaves no namespace, and the next run clears what it left
/// and starts over.
///
/// A copy that carries synchronized rights, or whose configuration reads
/// them, opens behind a recovery gate ([`inputs::recovery`]): its identity
/// serves the operators' literal readers alone, and the source's rights are
/// carried, sealed for the copy, until the reads they came from are made again.
/// Everything is read and checked before the copy writes.
pub(crate) async fn copy(from: &Config, to: &Config) -> Result<serde_json::Value> {
    if overlaps(&from.storage, &to.storage) {
        return Err(WriterError::CopySameStorage);
    }
    let started = std::time::Instant::now();
    let (source_store, source_root) = namespace_store(from)?;
    let head = fyrr_reader::storage::optional_head(from)
        .await?
        .ok_or(WriterError::NamespaceUnavailable)?;
    let pointer = head
        .content
        .as_ref()
        .ok_or(WriterError::NamespaceNotPublished)?;
    let manifest =
        fyrr_reader::storage::read_manifest(source_store.as_ref(), &source_root, &pointer.manifest)
            .await?;
    rewritten::<ServingHead>(head.schema_version)?;
    rewritten::<ContentManifest>(manifest.schema_version)?;
    // What the head serves, not what the manifest was published with: a source
    // retired or a directory published since must stay in force. The copy is
    // writable whether or not the source is frozen.
    let policy = rewritable_policy(from, source_store.as_ref(), &source_root, &head).await?;
    // Read as the reader reads it, and its text kept: the inputs a copy
    // carries must be of a form this build knows whole, which the parse that
    // serves, tolerant of what it does not know, cannot tell.
    let stored = source_store
        .get(&Path::from(format!(
            "{source_root}/{}",
            head.identity.object
        )))
        .await?
        .bytes()
        .await?;
    let unavailable = fyrr_reader::storage::StorageError::AuthorizationUnavailable;
    if fyrr_core::limits::digest(&stored) != head.identity.digest {
        return Err(unavailable.into());
    }
    let identity: std::sync::Arc<IdentityArtifact> =
        std::sync::Arc::new(fyrr_reader::storage::parse_stored(&stored, unavailable)?);
    if !fyrr_core::identity::inputs_known_whole(&stored) {
        return Err(WriterError::NewerReleaseRequired);
    }
    let carried = inputs::carried(&identity)?;
    let carried =
        inputs::Carried::checked(from, source_store.as_ref(), &source_root, carried).await?;

    let source = from
        .with_settings(&policy.settings)
        .ok_or(WriterError::ConfigurationInvalid)?;
    // The destination's own identity and sources: whom the copy serves while
    // its gate is closed, and which reads must follow it.
    let mut destination = source.clone();
    destination.storage = to.storage.clone();
    destination.identity = to.identity.clone();
    destination.sources = to.sources.clone();
    // The rows hold keyed hashes: another key could not match any of them.
    if hash_principal(&source, "key", "")? != hash_principal(&destination, "key", "")? {
        return Err(WriterError::HashingKeyMismatch);
    }

    let mut pinned = fyrr_reader::storage::pinned(&source, &head).await?;
    // The cursors keep their sequences, which the revisions and the envelope
    // IDs of the next writes must exceed, read after the version was pinned so
    // that they are not behind it.
    let cursors = read_cursors(source_store.as_ref(), &source_root).await?;
    let scanned = std::time::Instant::now();
    // A scan that fails on a file of this version that is not whole says so.
    let rows = match inputs::row_sources(&pinned).await {
        Ok(rows) => rows,
        Err(error) => {
            whole(&manifest, source_store.as_ref(), &source_root).await?;
            return Err(error);
        }
    };
    let origin_scan_seconds = scanned.elapsed().as_secs_f64();
    let recovery = inputs::recovery(
        &destination,
        inputs::Held {
            identity: &identity,
            carried: &carried.inputs,
            cursors: &cursors,
            rows,
            chains: &manifest.chains,
            fixed: &policy.fixed_grants,
            updated_at: head.updated_at,
        },
    )?;
    let checked = destination.clone();
    tokio::task::spawn_blocking(move || inputs::supported(&checked))
        .await
        .map_err(|_| WriterError::RuntimeUnavailable)??;
    // Sealed objects are opened with the source's key and sealed again with
    // the destination's, checked before the build opens the destination.
    if recovery.is_some() && carried.sealed() {
        crate::secrets::check_key(from)?;
        crate::secrets::check_key(&destination)?;
    }
    let new_policy = PolicyArtifact {
        generation: 1,
        read_only: false,
        ..policy
    };
    // The copy's first holder writes above every epoch the source wrote under.
    let epoch = match &recovery {
        Some(_) => {
            let epoch = head
                .lease
                .as_ref()
                .map_or(0, |lease| lease.epoch)
                .max(carried.epoch());
            epoch
                .checked_add(1)
                .ok_or(WriterError::LeaseEpochOverflow)?;
            epoch.max(1)
        }
        None => 1,
    };
    let new_identity = match &recovery {
        Some(recovery) => {
            let configured = configured_identity(&destination, 1)?;
            crate::membership::build(
                &destination,
                &[],
                Some(recovery),
                &new_policy,
                &[],
                configured,
                epoch,
                crate::membership::Holding::Fresh,
                None,
            )
            .await?
        }
        None => IdentityArtifact {
            schema_version: IDENTITY_CONTRACT_VERSION,
            generation: 1,
            ..(*identity).clone()
        },
    };
    // A gate that opens at once refers to nothing it carried.
    let carrying = new_identity.recovery.is_some() && !carried.inputs.is_empty();
    let credentials = source_store
        .list(Some(&source_root.clone().join("credentials")))
        .try_fold(0u64, |count, _| async move { Ok(count + 1) })
        .await?;

    // The refusals above come before the destination is opened: a refused
    // copy writes nothing there.
    let (store, root) = namespace_store(&destination)?;
    if fyrr_reader::storage::optional_head(&destination)
        .await?
        .is_some()
    {
        return Err(WriterError::NamespaceExists);
    }
    let mut stale = Vec::new();
    let mut present = store.list(Some(&root));
    while let Some(object) = present.try_next().await? {
        let relative = fyrr_reader::storage::relative_path(&object.location, &root);
        if !DEBRIS.iter().any(|dir| relative.starts_with(dir))
            && !crate::sidecars::is_sidecar(&relative)
        {
            return Err(WriterError::NamespaceDeleting);
        }
        stale.push(object.location);
    }
    drop(present);

    crate::io::bounded(&stale, |path| remove(store.as_ref(), path)).await?;
    let cloned = pinned
        .deep_clone(
            &dataset_uri(&destination),
            manifest.lance_version,
            Some(store_params(&destination)?),
        )
        .await
        .map_err(|_| WriterError::StorageUnavailable)?;
    // The source may have removed a file of this version while Lance listed
    // the others; a version that is not whole is never published.
    whole(&manifest, store.as_ref(), &root).await?;

    if carrying {
        carried
            .write(
                (from, source_store.as_ref(), &source_root),
                (&destination, store.as_ref(), &root),
            )
            .await?;
    }
    let mut created = new_head(
        &destination,
        store.as_ref(),
        &root,
        &new_identity,
        &new_policy,
    )
    .await?;
    if new_identity.recovery.is_some() {
        created.lease = Some(Lease {
            holder: format!("copy-{}", created.incarnation),
            epoch,
            expires_at: chrono::DateTime::UNIX_EPOCH,
        });
    }
    let lineage = CommitLineage {
        holder: format!("copy-{}", created.incarnation),
        epoch,
        base_version: cloned.version().version,
        recovery_version: None,
        transactions: Vec::new(),
    };
    // The copy continues the source's publication sequence: its rows' state
    // is compared with it.
    let (copied, _) = write_manifest(
        &destination,
        &cloned,
        &mut created,
        &lineage,
        manifest.sequence,
        PublishOptions {
            carry: Some(&manifest.settings.namespace.attribute_indexes),
            ..PublishOptions::default()
        },
        Some(&manifest),
    )
    .await?;

    crate::sidecars::copy_into(
        (source_store.as_ref(), &source_root),
        (store.as_ref(), &root),
        &copied,
    )
    .await?;

    // The cursors' positions are dropped: a source reads again from the start,
    // never past what the copy does not hold.
    for (relative, mut state) in cursors {
        state.cursor = None;
        // The envelopes are not copied: no chain, and nothing applied, in the copy.
        state.last = None;
        // Behind a recovery gate, the cursor's next holder, like the head's,
        // writes above every epoch the source wrote under, its own cursor's
        // too: maintenance then finds each carried members part older than
        // the copy's cursor once no identity names it.
        let source_epoch = state.lease.as_ref().map_or(0, |lease| lease.epoch);
        state.lease = recovery.is_some().then(|| Lease {
            holder: String::new(),
            epoch: epoch.max(source_epoch),
            expires_at: chrono::DateTime::UNIX_EPOCH,
        });
        state.updated_at = chrono::DateTime::UNIX_EPOCH;
        // No members are applied in the copy: its first read replaces none.
        if state.kind == SyncKind::Members {
            state.completed_generation = state.rejection_generation;
        }
        store
            .put_opts(
                &Path::from(format!("{root}/{relative}")),
                write_contract(&state).into(),
                object_store::PutMode::Create.into(),
            )
            .await?;
    }

    // A namespace deleted and created again meanwhile is another one.
    if fyrr_reader::storage::optional_head(from)
        .await?
        .is_none_or(|now| now.incarnation != head.incarnation)
    {
        return Err(WriterError::CopySourceChanged);
    }
    put_immutable(store.as_ref(), &root.clone().join("head.json"), &created).await?;
    Ok(serde_json::json!({
        "copied": true,
        "namespace": destination.namespace.name,
        "publication_sequence": copied.sequence,
        "lance_version": copied.lance_version,
        "files": copied.files.len(),
        "bytes": copied.files.iter().map(|file| file.size_bytes).sum::<u64>(),
        "seconds": started.elapsed().as_secs_f64(),
        "origin_scan_seconds": origin_scan_seconds,
        "credentials_not_copied": credentials,
        "recovery": new_identity.recovery.as_ref().map(|recovery| serde_json::json!({
            "required": recovery.required,
            "carried": recovery.carried.as_ref().map_or(0, Vec::len),
            "rights_as_of": recovery.rights_as_of,
            "copied_at": recovery.copied_at,
        })),
    }))
}

/// `copy_incomplete` unless every data, deletion and index file of
/// `manifest`'s version is in the namespace at `root` at its published size.
async fn whole(manifest: &ContentManifest, store: &dyn ObjectStore, root: &Path) -> Result<()> {
    let indexes: BTreeSet<_> = manifest.indexes.iter().map(|i| i.uuid.as_str()).collect();
    let dataset_root = root.clone().join("dataset.lance");
    let named = |path: &str| {
        path.starts_with("data/")
            || path.starts_with("_deletions/")
            || path
                .strip_prefix("_indices/")
                .and_then(|path| path.split_once('/'))
                .is_some_and(|(uuid, _)| indexes.contains(uuid))
    };
    crate::io::bounded(
        manifest.files.iter().filter(|file| named(&file.path)),
        |file| {
            let location = Path::from(format!("{dataset_root}/{}", file.path));
            async move {
                match store.head(&location).await {
                    Ok(meta) if meta.size == file.size_bytes => Ok(()),
                    _ => Err(WriterError::CopyIncomplete),
                }
            }
        },
    )
    .await
    .map(drop)
}

/// The cursors of the namespace at `root`, by their path under it.
async fn read_cursors(store: &dyn ObjectStore, root: &Path) -> Result<Vec<(String, CursorState)>> {
    let mut cursors = Vec::new();
    let mut listed = store.list(Some(&root.clone().join("cursors")));
    while let Some(object) = listed.try_next().await? {
        // A cursor that is being written has a temporary name of its own.
        if !object.location.as_ref().ends_with(".json") {
            continue;
        }
        let bytes = store.get(&object.location).await?.bytes().await?;
        let mut state: CursorState =
            fyrr_core::parse_contract(&bytes).map_err(|_| WriterError::CursorInvalid)?;
        state.schema_version = rewritten::<CursorState>(state.schema_version)?;
        cursors.push((
            fyrr_reader::storage::relative_path(&object.location, root),
            state,
        ));
    }
    Ok(cursors)
}
