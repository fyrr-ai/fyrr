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

/// Coordination record for an in-flight copy into a destination prefix.
/// Prevents a concurrent copy or creation from treating in-flight files as
/// debris and deleting them before `head.json` is published.
const COPY_CLAIM: &str = ".namespace-copy.json";

#[derive(Clone, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct CopyClaim {
    version: u8,
    namespace: String,
    holder: String,
    expires_at: chrono::DateTime<chrono::Utc>,
}

struct HeldClaim {
    claim: CopyClaim,
    version: object_store::UpdateVersion,
    since: tokio::time::Instant,
    lost: bool,
}

struct CopyClaimGuard {
    namespace: String,
    store: Arc<dyn ObjectStore>,
    root: Path,
    path: Path,
    ttl: std::time::Duration,
    held: tokio::sync::Mutex<HeldClaim>,
}

impl CopyClaimGuard {
    async fn read_claim(
        store: &dyn ObjectStore,
        path: &Path,
    ) -> Result<Option<(CopyClaim, object_store::UpdateVersion)>> {
        let object = match store.get(path).await {
            Ok(object) => object,
            Err(object_store::Error::NotFound { .. }) => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        if object.meta.size > 4096 {
            return Err(WriterError::NamespaceDeleting);
        }
        let version = crate::lease::version_of(&object.meta);
        let claim: CopyClaim = serde_json::from_slice(&object.bytes().await?)
            .map_err(|_| WriterError::NamespaceDeleting)?;
        Ok(Some((claim, version)))
    }

    async fn put_claim(
        store: &dyn ObjectStore,
        path: &Path,
        namespace: &str,
        holder: &str,
        ttl: std::time::Duration,
        mode: object_store::PutMode,
    ) -> Result<HeldClaim, object_store::Error> {
        let since = tokio::time::Instant::now();
        let claim = CopyClaim {
            version: 1,
            namespace: namespace.to_owned(),
            holder: holder.to_owned(),
            expires_at: fyrr_core::clock::now() + ttl,
        };
        let bytes = serde_json::to_vec(&claim).map_err(|error| object_store::Error::Generic {
            store: "fyrr copy claim",
            source: Box::new(error),
        })?;
        let result = store.put_opts(path, bytes.into(), mode.into()).await?;
        Ok(HeldClaim {
            claim,
            version: result.into(),
            since,
            lost: false,
        })
    }

    fn matches(
        &self,
        state: &HeldClaim,
        existing: &CopyClaim,
        current: &object_store::UpdateVersion,
    ) -> bool {
        current.e_tag == state.version.e_tag
            && current.version == state.version.version
            && existing.version == 1
            && existing.namespace == self.namespace
            && existing.holder == state.claim.holder
    }

    fn locally_live(&self, state: &HeldClaim) -> bool {
        !state.lost
            && state.since.elapsed() < self.ttl
            && state.claim.expires_at > fyrr_core::clock::now()
    }

    /// Atomically claims the destination prefix, or takes over an expired claim
    /// left by a crashed copy.
    async fn acquire(
        namespace: &str,
        store: Arc<dyn ObjectStore>,
        root: Path,
    ) -> Result<Arc<Self>> {
        let mut nonce = [0; 16];
        ring::rand::SecureRandom::fill(&ring::rand::SystemRandom::new(), &mut nonce)
            .map_err(|_| WriterError::RuntimeUnavailable)?;
        let holder = format!("copy-{}", hex::encode(nonce));
        let ttl = fyrr_reader::storage::lease_ttl();
        let path = root.clone().join(COPY_CLAIM);
        for attempt in 0..2 {
            let held = match Self::put_claim(
                store.as_ref(),
                &path,
                namespace,
                &holder,
                ttl,
                object_store::PutMode::Create,
            )
            .await
            {
                Ok(held) => held,
                Err(
                    object_store::Error::AlreadyExists { .. }
                    | object_store::Error::Precondition { .. },
                ) => {
                    let Some((existing, existing_version)) =
                        Self::read_claim(store.as_ref(), &path).await?
                    else {
                        if fyrr_reader::storage::head_in(store.as_ref(), &root)
                            .await?
                            .is_some()
                        {
                            return Err(WriterError::NamespaceExists);
                        }
                        if attempt == 0 {
                            continue;
                        }
                        return Err(WriterError::NamespaceDeleting);
                    };
                    if existing.version != 1
                        || existing.namespace != namespace
                        || existing.expires_at > fyrr_core::clock::now()
                    {
                        return Err(WriterError::NamespaceDeleting);
                    }
                    match Self::put_claim(
                        store.as_ref(),
                        &path,
                        namespace,
                        &holder,
                        ttl,
                        object_store::PutMode::Update(existing_version),
                    )
                    .await
                    {
                        Ok(held) => held,
                        Err(
                            object_store::Error::Precondition { .. }
                            | object_store::Error::AlreadyExists { .. }
                            | object_store::Error::NotFound { .. },
                        ) => return Err(WriterError::NamespaceDeleting),
                        Err(error) => return Err(error.into()),
                    }
                }
                Err(error) => return Err(error.into()),
            };
            return Ok(Arc::new(Self {
                namespace: namespace.to_owned(),
                store,
                root,
                path,
                ttl,
                held: tokio::sync::Mutex::new(held),
            }));
        }
        Err(WriterError::NamespaceDeleting)
    }

    fn keepalive(self: &Arc<Self>) -> crate::lease::Renewal {
        let guard = self.clone();
        crate::lease::Renewal::spawn(guard.ttl / 3, move || {
            let guard = guard.clone();
            async move { guard.renew().await }
        })
    }

    async fn renew(&self) -> bool {
        let mut state = self.held.lock().await;
        if !self.locally_live(&state) {
            state.lost = true;
            return false;
        }
        match Self::put_claim(
            self.store.as_ref(),
            &self.path,
            &self.namespace,
            &state.claim.holder,
            self.ttl,
            object_store::PutMode::Update(state.version.clone()),
        )
        .await
        {
            Ok(held) => {
                *state = held;
                true
            }
            Err(_) => {
                state.lost = true;
                false
            }
        }
    }

    /// Confirms this copy still owns its claim and no deletion fence appeared.
    async fn verify(&self) -> Result<()> {
        let mut state = self.held.lock().await;
        if !self.locally_live(&state) {
            state.lost = true;
            return Err(WriterError::LeaseLost);
        }
        let (existing, current) = match Self::read_claim(self.store.as_ref(), &self.path).await {
            Ok(Some(found)) => found,
            Ok(None) | Err(WriterError::NamespaceDeleting) => {
                state.lost = true;
                return Err(WriterError::LeaseLost);
            }
            Err(error) => return Err(error),
        };
        if !self.matches(&state, &existing, &current)
            || existing.expires_at <= fyrr_core::clock::now()
        {
            state.lost = true;
            return Err(WriterError::LeaseLost);
        }
        if super::namespace::fence_of(&self.namespace, self.store.as_ref(), &self.root)
            .await?
            .is_some()
        {
            return Err(WriterError::NamespaceDeleting);
        }
        Ok(())
    }

    /// Removes the claim if this copy still owns it; never removes a claim
    /// taken over by another copy.
    async fn release(&self, verified: bool) {
        let mut state = self.held.lock().await;
        if state.lost {
            return;
        }
        if !verified {
            let owned = matches!(
                Self::read_claim(self.store.as_ref(), &self.path).await,
                Ok(Some((existing, current))) if self.matches(&state, &existing, &current)
            );
            if !owned {
                state.lost = true;
                return;
            }
        }
        let _ = remove(self.store.as_ref(), &self.path).await;
        state.lost = true;
    }
}

/// Claims the destination prefix and removes debris of an earlier interrupted
/// copy, refusing if a live namespace, active copy, deletion fence or foreign
/// object occupies it.
async fn prepare_destination(
    namespace: &str,
    store: Arc<dyn ObjectStore>,
    root: &Path,
) -> Result<Arc<CopyClaimGuard>> {
    if fyrr_reader::storage::head_in(store.as_ref(), root)
        .await?
        .is_some()
    {
        return Err(WriterError::NamespaceExists);
    }
    let claim = CopyClaimGuard::acquire(namespace, store.clone(), root.clone()).await?;
    let head_path = root.clone().join("head.json");
    let mut stale = Vec::new();
    let listed = async {
        let mut present = store.list(Some(root));
        while let Some(object) = present.try_next().await? {
            if object.location == claim.path {
                continue;
            }
            if object.location == head_path {
                return Err(WriterError::NamespaceExists);
            }
            let relative = fyrr_reader::storage::relative_path(&object.location, root);
            if !DEBRIS.iter().any(|dir| relative.starts_with(dir))
                && !crate::sidecars::is_sidecar(&relative)
            {
                return Err(WriterError::NamespaceDeleting);
            }
            stale.push(object.location);
        }
        Ok(())
    }
    .await;
    if let Err(error) = listed {
        claim.release(false).await;
        return Err(error);
    }
    if !stale.is_empty() {
        if let Err(error) = claim.verify().await {
            claim.release(false).await;
            return Err(error);
        }
        if let Err(error) = crate::io::bounded(&stale, |path| remove(store.as_ref(), path)).await {
            claim.release(false).await;
            return Err(error);
        }
    }
    Ok(claim)
}

/// Canonical form of an S3 endpoint URL (lowercased scheme and host, explicit
/// default port, no trailing slash) so equivalent endpoints compare equal.
fn normalized_endpoint(endpoint: Option<&str>) -> Option<String> {
    let endpoint = endpoint?;
    if let Ok(url) = reqwest::Url::parse(endpoint) {
        let scheme = url.scheme();
        let host = url.host_str().unwrap_or("");
        let port = url
            .port_or_known_default()
            .map(|port| format!(":{port}"))
            .unwrap_or_default();
        let path = url.path().trim_end_matches('/');
        Some(format!("{scheme}://{host}{port}{path}"))
    } else {
        Some(endpoint.trim_end_matches('/').to_ascii_lowercase())
    }
}

/// The lease epoch written into a copy's cursor behind a recovery gate: at
/// least the head's and the source cursor's, and below `u64::MAX` so the next
/// holder can advance it.
fn copied_cursor_epoch(head_epoch: u64, source_epoch: u64) -> Result<u64> {
    source_epoch
        .checked_add(1)
        .ok_or(WriterError::LeaseEpochOverflow)?;
    Ok(head_epoch.max(source_epoch))
}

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
            (normalized_endpoint(from.endpoint.as_deref()), bucket)
                == (normalized_endpoint(to.endpoint.as_deref()), to_bucket)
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
    if to.namespace.name != from.namespace.name {
        return Err(WriterError::ConfigurationInvalid);
    }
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
            for (_, state) in &cursors {
                let source_epoch = state.lease.as_ref().map_or(0, |lease| lease.epoch);
                copied_cursor_epoch(epoch, source_epoch)?;
            }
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
    let claim = prepare_destination(&destination.namespace.name, store.clone(), &root).await?;
    let mut keepalive = Some(claim.keepalive());
    let result: Result<ContentManifest> = async {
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
            state.lease = match &recovery {
                Some(_) => Some(Lease {
                    holder: String::new(),
                    epoch: copied_cursor_epoch(epoch, source_epoch)?,
                    expires_at: chrono::DateTime::UNIX_EPOCH,
                }),
                None => None,
            };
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

        // Stop renewals before verifying our claim, so a concurrent renewal
        // cannot advance the stored version underneath `verify`.
        if let Some(keepalive) = keepalive.take() {
            keepalive.stop().await?;
        }
        claim.verify().await?;
        // A namespace deleted and created again meanwhile is another one.
        if fyrr_reader::storage::optional_head(from)
            .await?
            .is_none_or(|now| now.incarnation != head.incarnation)
        {
            return Err(WriterError::CopySourceChanged);
        }
        put_immutable(store.as_ref(), &root.clone().join("head.json"), &created).await?;
        Ok(copied)
    }
    .await;
    let copied = match result {
        Ok(copied) => {
            claim.release(true).await;
            copied
        }
        Err(error) => {
            if let Some(keepalive) = keepalive.take() {
                let _ = keepalive.stop().await;
            }
            claim.release(false).await;
            return Err(error);
        }
    };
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::commit::namespace_tests::create_in;

    fn s3_storage(endpoint: Option<&str>, uri: &str) -> StorageConfig {
        let mut config = fyrr_core::config::parse(&format!(
            "[namespace]\nname='copy-test'\n[storage]\nuri='{uri}'\n\
             [embedding]\nendpoint='http://127.0.0.1:9/v1'\n"
        ))
        .unwrap()
        .config
        .storage;
        config.endpoint = endpoint.map(str::to_owned);
        config
    }

    #[test]
    fn overlaps_normalizes_s3_endpoints_and_cursor_epoch_checks_overflow() {
        for (a, b, expected) in [
            (
                Some("HTTPS://S3.Example.COM:443/"),
                Some("https://s3.example.com"),
                true,
            ),
            (Some("http://127.0.0.1:80/"), Some("HTTP://127.0.0.1"), true),
            (
                Some("https://s3.example.com:9000/sub/"),
                Some("https://S3.EXAMPLE.COM:9000/sub"),
                true,
            ),
            (
                Some("https://s3.example.com:9000"),
                Some("https://s3.example.com:9001"),
                false,
            ),
            (
                Some("http://s3.example.com:443"),
                Some("https://s3.example.com:443"),
                false,
            ),
            (None, None, true),
        ] {
            let from = s3_storage(a, "s3://bucket/prefix");
            let to = s3_storage(b, "s3://bucket/prefix/nested");
            assert_eq!(overlaps(&from, &to), expected, "{a:?} vs {b:?}");
        }
        assert_eq!(
            copied_cursor_epoch(1, u64::MAX),
            Err(WriterError::LeaseEpochOverflow)
        );
        assert_eq!(copied_cursor_epoch(5, 10), Ok(10));
        assert_eq!(copied_cursor_epoch(10, 5), Ok(10));
    }

    #[tokio::test]
    async fn copy_rejects_mismatched_destination_namespace_name() {
        let (from, root_from) = crate::lease::tests::local_config("source-ns");
        let (to, root_to) = crate::lease::tests::local_config("other-ns");
        assert_eq!(
            copy(&from, &to).await.unwrap_err(),
            WriterError::ConfigurationInvalid
        );
        assert!(!root_to.exists());
        let _ = std::fs::remove_dir_all(root_from);
    }

    /// A destination copy claim stops a second concurrent `copy` or `create`
    /// from classifying in-flight files as debris, rejects publication if the
    /// claim is lost or fenced, and allows recovery once an abandoned claim expires.
    #[tokio::test]
    async fn destination_claim_coordinates_concurrent_copy_create_and_recovery() {
        let (mut config, root) = crate::lease::tests::local_config("copy-claim");
        config.identity.hashing_key = Some(fyrr_core::config::SecretRef { env: "PATH".into() });
        let (store, ns) = namespace_store(&config).unwrap();

        let claim1 = prepare_destination(&config.namespace.name, store.clone(), &ns)
            .await
            .unwrap();
        let data = Path::from(format!("{ns}/dataset.lance/data/a.lance"));
        let sidecar = Path::from(format!(
            "{ns}/{}",
            fyrr_core::pages::sidecar_key("data/a.lance", &fyrr_core::pages::digest(b"a")).unwrap()
        ));
        store.put(&data, "in-flight".into()).await.unwrap();
        store.put(&sidecar, "sidecar".into()).await.unwrap();

        // Concurrent copy and concurrent create are both refused without touching in-flight files.
        assert_eq!(
            prepare_destination(&config.namespace.name, store.clone(), &ns)
                .await
                .err(),
            Some(WriterError::NamespaceDeleting)
        );
        assert_eq!(
            create_in(
                &config,
                store.as_ref(),
                &ns,
                super::namespace::namespace_settings(&config),
            )
            .await
            .unwrap_err(),
            WriterError::NamespaceDeleting
        );
        assert!(store.head(&data).await.is_ok());
        assert!(store.head(&sidecar).await.is_ok());

        // A deletion fence causes `verify` to refuse head publication.
        let fence_path = ns.clone().join(".namespace-delete.json");
        let fence = serde_json::json!({
            "version": 1, "namespace": config.namespace.name, "incarnation": "",
            "holder": format!("holder-{}", "0".repeat(32)), "epoch": 0,
        });
        store
            .put(&fence_path, serde_json::to_vec(&fence).unwrap().into())
            .await
            .unwrap();
        assert_eq!(
            claim1.verify().await.unwrap_err(),
            WriterError::NamespaceDeleting
        );
        store.delete(&fence_path).await.unwrap();
        claim1.verify().await.unwrap();

        // Simulate an abandoned/expired claim left by a crashed copy: a retry takes it over
        // and clears the old debris.
        let expired = CopyClaim {
            version: 1,
            namespace: config.namespace.name.clone(),
            holder: "copy-crashed".into(),
            expires_at: fyrr_core::clock::now() - chrono::Duration::seconds(10),
        };
        store
            .put(
                &ns.clone().join(COPY_CLAIM),
                serde_json::to_vec(&expired).unwrap().into(),
            )
            .await
            .unwrap();
        let claim2 = prepare_destination(&config.namespace.name, store.clone(), &ns)
            .await
            .unwrap();
        assert!(store.head(&data).await.is_err());
        assert!(store.head(&sidecar).await.is_err());

        // The stalled first copy sees its claim was lost and does not delete `claim2`'s claim.
        assert_eq!(claim1.verify().await.unwrap_err(), WriterError::LeaseLost);
        claim1.release(false).await;
        claim2.verify().await.unwrap();

        // Releasing cleanly removes the claim object.
        claim2.release(true).await;
        assert!(store.head(&ns.clone().join(COPY_CLAIM)).await.is_err());
        std::fs::remove_dir_all(root).unwrap();
    }
}
