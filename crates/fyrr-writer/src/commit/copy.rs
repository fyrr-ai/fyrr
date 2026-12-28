use super::namespace::{configured_policy, listed, new_head};
use super::publication::{PublishOptions, write_manifest};
use super::{configured_identity, rewritable_policy};
use crate::io::remove;
use crate::lease::rewritten;
use crate::prepare::{put_immutable, store_params};
use crate::{Result, WriterError};
use futures::TryStreamExt;
use fyrr_core::config::{Config, StorageBackend, StorageConfig};
use fyrr_core::connector::{CursorState, SyncKind};
#[cfg(test)]
use fyrr_core::identity::Recovery;
use fyrr_core::identity::{IdentityArtifact, IdentityInput, IdentityInputKind};
use fyrr_core::publication::{CommitLineage, ContentManifest, Lease, PolicyArtifact, ServingHead};
use fyrr_core::write_contract;
use fyrr_storage::{dataset_uri, hashing_key_mac, namespace_store};
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

mod inputs;

/// Coordination record for an in-flight `writer namespace copy` into a
/// destination prefix. Serializes concurrent copies, blocks `create_new` once
/// the claim lands, and prevents `purge` from deleting in-flight copy files.
pub(super) const COPY_CLAIM: &str = ".namespace-copy.json";

/// Subtrees that only a `copy` writes (never `create_new`), always starting
/// with `dataset.lance/` before `identity/` or `policy/`.
const COPY_ONLY_DEBRIS: [&str; 6] = [
    "dataset.lance/",
    "publications/",
    "cursors/",
    "members/",
    "grants/",
    "directory/",
];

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

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct CopyClaim {
    version: u8,
    namespace: String,
    holder: String,
    expires_at: chrono::DateTime<chrono::Utc>,
}

struct HeldCopyClaim {
    claim: CopyClaim,
    version: object_store::UpdateVersion,
    since: tokio::time::Instant,
    lost: bool,
}

async fn read_copy_claim(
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

/// Whether `path` holds an active (unexpired) copy claim for `namespace`.
/// Expired or malformed records return `Ok(false)` so `purge` can clear debris.
pub(super) async fn copy_claim_active(
    namespace: &str,
    store: &dyn ObjectStore,
    path: &Path,
) -> Result<bool> {
    match read_copy_claim(store, path).await {
        Ok(Some((claim, _))) => Ok(claim.version == 1
            && claim.namespace == namespace
            && claim.expires_at > fyrr_core::clock::now()),
        Ok(None) | Err(WriterError::NamespaceDeleting) => Ok(false),
        Err(error) => Err(error),
    }
}

async fn put_copy_claim(
    store: &dyn ObjectStore,
    path: &Path,
    namespace: &str,
    holder: &str,
    expires_at: chrono::DateTime<chrono::Utc>,
    mode: object_store::PutMode,
) -> Result<HeldCopyClaim, object_store::Error> {
    let since = tokio::time::Instant::now();
    let claim = CopyClaim {
        version: 1,
        namespace: namespace.to_owned(),
        holder: holder.to_owned(),
        expires_at,
    };
    let bytes = serde_json::to_vec(&claim).map_err(|error| object_store::Error::Generic {
        store: "fyrr copy claim",
        source: Box::new(error),
    })?;
    let result = store.put_opts(path, bytes.into(), mode.into()).await?;
    Ok(HeldCopyClaim {
        claim,
        version: result.into(),
        since,
        lost: false,
    })
}

fn copy_claim_locally_live(state: &HeldCopyClaim, ttl: std::time::Duration) -> bool {
    let margin = ttl / 3;
    let margin_chrono = chrono::Duration::from_std(margin).unwrap_or_default();
    !state.lost
        && state.since.elapsed() < ttl.saturating_sub(margin)
        && fyrr_core::clock::now() + margin_chrono < state.claim.expires_at
}

/// Why a claim could not be put, where no other copy is the reason.
fn claim_failed(error: &object_store::Error) -> WriterError {
    if fyrr_storage::conditional_put_unimplemented(error) {
        WriterError::ConditionalPutUnsupported
    } else {
        WriterError::Storage(crate::StorageCause::of(error))
    }
}

/// Atomically claims `COPY_CLAIM` under `root`. Adopts our own record if an S3
/// 5xx retry turned a committed PUT into `412`, and takes over an expired claim
/// via CAS `PutMode::Update`.
async fn acquire_copy_claim(
    namespace: &str,
    store: &dyn ObjectStore,
    root: &Path,
) -> Result<HeldCopyClaim> {
    let mut nonce = [0; 16];
    ring::rand::SecureRandom::fill(&ring::rand::SystemRandom::new(), &mut nonce)
        .map_err(|_| WriterError::RuntimeUnavailable)?;
    let holder = format!("copy-{}", hex::encode(nonce));
    let ttl = fyrr_storage::lease_ttl();
    let path = root.clone().join(COPY_CLAIM);
    for attempt in 0..3 {
        let expires_at = fyrr_core::clock::now() + ttl;
        let since = tokio::time::Instant::now();
        match put_copy_claim(
            store,
            &path,
            namespace,
            &holder,
            expires_at,
            object_store::PutMode::Create,
        )
        .await
        {
            Ok(held) => return Ok(held),
            Err(
                object_store::Error::AlreadyExists { .. }
                | object_store::Error::Precondition { .. },
            ) => {
                let Some((existing, existing_version)) = read_copy_claim(store, &path).await?
                else {
                    if fyrr_storage::head_in(store, root).await?.is_some() {
                        return Err(WriterError::NamespaceExists);
                    }
                    if attempt < 2 {
                        continue;
                    }
                    return Err(WriterError::NamespaceDeleting);
                };
                if existing.version == 1 && existing.namespace == namespace {
                    // An S3 retry on 5xx can turn our own committed Create into 412.
                    if existing.holder == holder && existing.expires_at > fyrr_core::clock::now() {
                        return Ok(HeldCopyClaim {
                            claim: existing,
                            version: existing_version,
                            since,
                            lost: false,
                        });
                    }
                    if existing.expires_at > fyrr_core::clock::now() {
                        return Err(WriterError::NamespaceDeleting);
                    }
                    let takeover_expires = fyrr_core::clock::now() + ttl;
                    let takeover_since = tokio::time::Instant::now();
                    match put_copy_claim(
                        store,
                        &path,
                        namespace,
                        &holder,
                        takeover_expires,
                        object_store::PutMode::Update(existing_version),
                    )
                    .await
                    {
                        Ok(held) => return Ok(held),
                        Err(
                            object_store::Error::Precondition { .. }
                            | object_store::Error::AlreadyExists { .. },
                        ) => {
                            if let Some((after, after_version)) =
                                read_copy_claim(store, &path).await?
                                && after.version == 1
                                && after.namespace == namespace
                                && after.holder == holder
                                && after.expires_at > fyrr_core::clock::now()
                            {
                                return Ok(HeldCopyClaim {
                                    claim: after,
                                    version: after_version,
                                    since: takeover_since,
                                    lost: false,
                                });
                            }
                            return Err(WriterError::NamespaceDeleting);
                        }
                        Err(object_store::Error::NotFound { .. }) => continue,
                        Err(error) => return Err(claim_failed(&error)),
                    }
                }
                return Err(WriterError::NamespaceDeleting);
            }
            Err(error) => return Err(claim_failed(&error)),
        }
    }
    Err(WriterError::NamespaceDeleting)
}

async fn renew_copy_claim(
    namespace: &str,
    store: &dyn ObjectStore,
    path: &Path,
    ttl: std::time::Duration,
    state: &mut HeldCopyClaim,
) -> Result<()> {
    if !copy_claim_locally_live(state, ttl) {
        state.lost = true;
        return Err(WriterError::LeaseLost);
    }
    let target_expires = fyrr_core::clock::now() + ttl;
    let since = tokio::time::Instant::now();
    match put_copy_claim(
        store,
        path,
        namespace,
        &state.claim.holder,
        target_expires,
        object_store::PutMode::Update(state.version.clone()),
    )
    .await
    {
        Ok(held) => {
            *state = held;
            Ok(())
        }
        Err(object_store::Error::Precondition { .. } | object_store::Error::Generic { .. }) => {
            if let Ok(Some((existing, current))) = read_copy_claim(store, path).await
                && existing.version == 1
                && existing.namespace == namespace
                && existing.holder == state.claim.holder
                && existing.expires_at == target_expires
            {
                state.claim = existing;
                state.version = current;
                state.since = since;
                state.lost = false;
                return Ok(());
            }
            state.lost = true;
            Err(WriterError::LeaseLost)
        }
        Err(_) => {
            state.lost = true;
            Err(WriterError::LeaseLost)
        }
    }
}

async fn release_copy_claim(
    config: &Config,
    store: &dyn ObjectStore,
    path: &Path,
    state: &mut HeldCopyClaim,
) {
    if state.lost {
        return;
    }
    match fyrr_storage::delete_if_match(config, COPY_CLAIM, &state.version).await {
        Ok(())
        | Err(object_store::Error::NotFound { .. } | object_store::Error::Precondition { .. }) => {
            state.lost = true;
            return;
        }
        Err(object_store::Error::NotSupported { .. }) => {
            // Conditional delete unsupported: conditionally expire our exact version
            // instead of issuing an unconditional DELETE.
            let _ = put_copy_claim(
                store,
                path,
                &state.claim.namespace,
                &state.claim.holder,
                chrono::DateTime::UNIX_EPOCH,
                object_store::PutMode::Update(state.version.clone()),
            )
            .await;
        }
        Err(_) => {
            // Transient transport or permission error: leave the claim to expire
            // naturally rather than issuing another unconditional or overwriting request.
        }
    }
    state.lost = true;
}

struct CopyClaimGuard {
    config: Config,
    store: Arc<dyn ObjectStore>,
    root: Path,
    path: Path,
    ttl: std::time::Duration,
    held: tokio::sync::Mutex<HeldCopyClaim>,
}

impl CopyClaimGuard {
    async fn acquire(
        config: &Config,
        store: Arc<dyn ObjectStore>,
        root: Path,
    ) -> Result<Arc<Self>> {
        let ttl = fyrr_storage::lease_ttl();
        let path = root.clone().join(COPY_CLAIM);
        let held = acquire_copy_claim(&config.namespace.name, store.as_ref(), &root).await?;
        Ok(Arc::new(Self {
            config: config.clone(),
            store,
            root,
            path,
            ttl,
            held: tokio::sync::Mutex::new(held),
        }))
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
        renew_copy_claim(
            &self.config.namespace.name,
            self.store.as_ref(),
            &self.path,
            self.ttl,
            &mut state,
        )
        .await
        .is_ok()
    }

    /// Returns the remaining time before our local safety margin (`ttl / 3`
    /// before expiry) elapses, or `LeaseLost` if the claim is no longer live.
    async fn remaining_margin(&self) -> Result<std::time::Duration> {
        let mut state = self.held.lock().await;
        if !copy_claim_locally_live(&state, self.ttl) {
            state.lost = true;
            return Err(WriterError::LeaseLost);
        }
        let wall_left = (state.claim.expires_at - fyrr_core::clock::now())
            .to_std()
            .unwrap_or(std::time::Duration::ZERO);
        let mono_left = self.ttl.saturating_sub(state.since.elapsed());
        let left = wall_left.min(mono_left).saturating_sub(self.ttl / 3);
        if left.is_zero() {
            state.lost = true;
            return Err(WriterError::LeaseLost);
        }
        Ok(left)
    }

    /// Aborts early if keepalive lost the claim or the local safety margin expired.
    async fn check_live(&self) -> Result<()> {
        let _ = self.remaining_margin().await?;
        Ok(())
    }

    /// Confirms no deletion fence appeared and atomically renews our claim via
    /// CAS `PutMode::Update`, proving ownership and granting a full `ttl`
    /// margin right before `head.json` is written.
    async fn refresh_and_verify(&self) -> Result<()> {
        let mut state = self.held.lock().await;
        if super::namespace::fence_of(&self.config.namespace.name, self.store.as_ref(), &self.root)
            .await?
            .is_some()
        {
            return Err(WriterError::NamespaceDeleting);
        }
        renew_copy_claim(
            &self.config.namespace.name,
            self.store.as_ref(),
            &self.path,
            self.ttl,
            &mut state,
        )
        .await
    }

    /// Proves with the claim, put again as it is, that the store honors conditional PUT.
    /// A renewal waits meanwhile, so that no older claim is put over a newer one.
    async fn check_store(&self) -> Result<()> {
        let budget = self.remaining_margin().await?;
        let state = self.held.lock().await;
        let bytes = serde_json::to_vec(&state.claim).map_err(|_| WriterError::LeaseInvalid)?;
        let check = super::namespace::check_conditional_put(
            &self.config,
            self.store.as_ref(),
            &self.path,
            bytes,
        );
        tokio::time::timeout(budget, check)
            .await
            .map_err(|_| WriterError::LeaseLost)?
    }

    /// Conditionally deletes our exact claim version via `If-Match` (never an
    /// unconditional DELETE), so a taken-over claim is never disturbed.
    async fn release(&self) {
        let mut state = self.held.lock().await;
        release_copy_claim(&self.config, self.store.as_ref(), &self.path, &mut state).await;
    }
}

/// Claims the destination prefix (starting keepalive immediately) and removes
/// debris of an earlier interrupted copy, refusing if a live namespace, active
/// copy, in-flight `create` (`identity/`/`policy/` without copy debris),
/// deletion fence, active conditional-delete probe or foreign object occupies it.
async fn prepare_destination(
    destination: &Config,
    store: Arc<dyn ObjectStore>,
    root: &Path,
) -> Result<(Arc<CopyClaimGuard>, crate::lease::Renewal)> {
    if fyrr_storage::head_in(store.as_ref(), root).await?.is_some() {
        return Err(WriterError::NamespaceExists);
    }
    let claim = CopyClaimGuard::acquire(destination, store.clone(), root.clone()).await?;
    let keepalive = claim.keepalive();
    let head_path = root.clone().join("head.json");
    let prepare = async {
        claim.check_store().await?;
        let mut stale: Vec<(Path, String)> = Vec::new();
        let mut present = store.list(Some(root));
        while let Some(object) = present.try_next().await? {
            if object.location == claim.path {
                continue;
            }
            if object.location == head_path {
                return Err(WriterError::NamespaceExists);
            }
            let relative = fyrr_storage::relative_path(&object.location, root);
            // A crashed S3 conditional-delete probe can leave a `.conditional-delete-probe-*`
            // marker directly under `root`; clean it once older than 2 × claim TTL (leaving
            // headroom for client/server clock skew above the probe's 15 s timeout), while
            // leaving fresh probes untouched.
            let stale_probe =
                super::namespace::stale_conditional_delete_probe(&object, root, claim.ttl);
            if !DEBRIS.iter().any(|dir| relative.starts_with(dir))
                && !crate::sidecars::is_sidecar(&relative)
                && !stale_probe
            {
                return Err(WriterError::NamespaceDeleting);
            }
            stale.push((object.location, relative));
        }
        // `create_new` holds no claim (preserving zero extra requests on
        // namespace creation and Write API auto-create) and writes only
        // `identity/` and `policy/` before `head.json`, whereas `copy` always
        // writes `dataset.lance/` first. Refuse without deleting whenever only
        // `identity/`/`policy/` are present without copy-only debris — even
        // after taking over an expired claim — so `copy` can never leave an
        // in-flight `create` with a dangling `head.json`.
        let has_create_files = stale
            .iter()
            .any(|(_, rel)| rel.starts_with("identity/") || rel.starts_with("policy/"));
        let has_copy_only_debris = stale
            .iter()
            .any(|(_, rel)| COPY_ONLY_DEBRIS.iter().any(|dir| rel.starts_with(dir)));
        if has_create_files && !has_copy_only_debris {
            return Err(WriterError::NamespaceDeleting);
        }
        // Delete all `identity/` and `policy/` objects in their own phase
        // BEFORE deleting any `dataset.lance/` or other copy-only debris, so a
        // partial failure within a batch can never remove the last copy-only
        // file while leaving `identity/`/`policy/` stranded alone.
        let (create_debris, rest_debris): (Vec<_>, Vec<_>) = stale
            .into_iter()
            .partition(|(_, rel)| rel.starts_with("identity/") || rel.starts_with("policy/"));
        for phase in [create_debris, rest_debris] {
            for batch in phase.chunks(crate::io::CONCURRENCY) {
                claim.check_live().await?;
                if fyrr_storage::head_in(store.as_ref(), root).await?.is_some() {
                    return Err(WriterError::NamespaceExists);
                }
                crate::io::bounded(batch, |(path, _)| async {
                    let budget = claim.remaining_margin().await?;
                    tokio::time::timeout(budget, remove(store.as_ref(), path))
                        .await
                        .map_err(|_| WriterError::LeaseLost)?
                })
                .await?;
            }
        }
        Ok(())
    }
    .await;
    if let Err(error) = prepare {
        let _ = keepalive.stop().await;
        claim.release().await;
        return Err(error);
    }
    Ok((claim, keepalive))
}

/// Writes `bytes` at `path` via `PutMode::Create`, accepting an `AlreadyExists`
/// or `Precondition` (e.g. after an S3 5xx retry of our own PUT) if the stored
/// object holds the exact same bytes.
async fn put_immutable_bytes(store: &dyn ObjectStore, path: &Path, bytes: Vec<u8>) -> Result<()> {
    match store
        .put_opts(
            path,
            bytes.clone().into(),
            object_store::PutMode::Create.into(),
        )
        .await
    {
        Ok(_) => Ok(()),
        Err(
            object_store::Error::AlreadyExists { .. } | object_store::Error::Precondition { .. },
        ) => {
            let existing = store.get(path).await?.bytes().await?;
            if existing.as_ref() == bytes.as_slice() {
                Ok(())
            } else {
                Err(WriterError::ImmutableObjectConflict)
            }
        }
        Err(error) => Err(error.into()),
    }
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
            .map_or_default(|port| format!(":{port}"));
        let path = url.path().trim_end_matches('/');
        Some(format!("{scheme}://{host}{port}{path}"))
    } else {
        Some(endpoint.trim_end_matches('/').to_ascii_lowercase())
    }
}

/// Effective S3 endpoint resolved the same way `fyrr_storage::s3_builder`
/// and `object_store` resolve it: `AWS_ENDPOINT_URL_S3` overrides general
/// endpoints, then explicit `storage.endpoint`, then `AWS_ENDPOINT_URL` /
/// `AWS_ENDPOINT`.
fn effective_endpoint(
    storage: &StorageConfig,
    env: &dyn Fn(&str) -> Option<String>,
) -> Option<String> {
    let env_s3 = env("AWS_ENDPOINT_URL_S3");
    let env_general = env("AWS_ENDPOINT_URL").or_else(|| env("AWS_ENDPOINT"));
    let raw = env_s3
        .as_deref()
        .or(storage.endpoint.as_deref())
        .or(env_general.as_deref());
    normalized_endpoint(raw)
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
    overlaps_with_env(from, to, &|name| std::env::var(name).ok())
}

fn overlaps_with_env(
    from: &StorageConfig,
    to: &StorageConfig,
    env: &dyn Fn(&str) -> Option<String>,
) -> bool {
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
            (effective_endpoint(from, env), bucket) == (effective_endpoint(to, env), to_bucket)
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

/// Whether the source namespace can contain only write API rows (and writer
/// state rows), making the full `row_sources` dataset scan unnecessary because
/// [`inputs::recovery`] strips `_api` and `_state:*` from `origins`.
///
/// Creation-time policy fixes `write_api` for a namespace's lifetime and the
/// committer refuses connector envelopes when `write_api` is set; the extra
/// checks on retired sources, fixed grants, configs, cursors, chains, carried
/// inputs and any closed recovery gate guard against any non-API origin ever
/// being missed.
fn is_pure_api_namespace(
    policy: &PolicyArtifact,
    source: &Config,
    destination: &Config,
    cursors: &[(String, CursorState)],
    manifest: &ContentManifest,
    carried: &[IdentityInput],
    identity: &IdentityArtifact,
) -> bool {
    policy.settings.namespace.write_api.is_some()
        && policy.retired_sources.is_empty()
        && policy.fixed_grants.is_empty()
        && source.sources.is_empty()
        && destination.sources.is_empty()
        && cursors.is_empty()
        && manifest
            .chains
            .keys()
            .all(|source_id| source_id == fyrr_core::connector::API_SOURCE_ID)
        && carried
            .iter()
            .all(|input| input.kind == IdentityInputKind::Directory)
        && identity.closed().is_none_or(|gate| gate.drop.is_empty())
}

/// Copies the namespace `from` into the storage of `to`, under the same name:
/// the hashes in its rows are keyed by the name, so no other name would find
/// them.
///
/// The copy is the version the source's head serves when the command starts,
/// with the policy and identity the head names, except that the readers of
/// `fixed` sources, stdio and API keys are those `to` names. A source that `to`
/// does not name keeps the reader list published for it, as in a commit, and one
/// that was `fixed` and `to` synchronizes admits nobody until its permissions are
/// read. Lance copies that version's files. The source is only read. The copy's
/// head is written last, so a copy that stops earlier leaves no namespace, and the
/// next run clears what it left and starts over.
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
    let head = fyrr_storage::optional_head(from)
        .await?
        .ok_or(WriterError::NamespaceUnavailable)?;
    let pointer = head
        .content
        .as_ref()
        .ok_or(WriterError::NamespaceNotPublished)?;
    let manifest =
        fyrr_storage::read_manifest(source_store.as_ref(), &source_root, &pointer.manifest).await?;
    rewritten::<ServingHead>(head.schema_version)?;
    rewritten::<ContentManifest>(manifest.schema_version)?;
    // What the head serves, not what the manifest was published with: a source
    // retired or a directory published since must stay in force. The copy is
    // writable whether or not the source is frozen.
    let policy = rewritable_policy(from, source_store.as_ref(), &source_root, &head).await?;
    let (identity, carried) =
        inputs::read_identity(from, source_store.as_ref(), &source_root, &head).await?;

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
    crate::io::check_hashing_key(&source, identity.hashing_key_mac.as_deref())?;
    if !fyrr_storage::hashing_key_matches(&destination, &hashing_key_mac(&source)?)? {
        return Err(WriterError::HashingKeyMismatch);
    }

    let mut pinned = fyrr_storage::pinned(&source, &head).await?;
    // The cursors keep their sequences, which the revisions and the envelope
    // IDs of the next writes must exceed, read after the version was pinned so
    // that they are not behind it.
    let cursors = read_cursors(source_store.as_ref(), &source_root).await?;
    let (rows, origin_scan_seconds) = if is_pure_api_namespace(
        &policy,
        &source,
        &destination,
        &cursors,
        &manifest,
        &carried.inputs,
        &identity,
    ) {
        (BTreeSet::new(), 0.0)
    } else {
        let scanned = std::time::Instant::now();
        // A scan that fails on a file of this version that is not whole says so.
        let rows = match inputs::row_sources(&pinned).await {
            Ok(rows) => rows,
            Err(error) => {
                whole(&manifest, source_store.as_ref(), &source_root).await?;
                return Err(error);
            }
        };
        (rows, scanned.elapsed().as_secs_f64())
    };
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
    tokio::task::spawn_blocking(move || inputs::supported(checked))
        .await
        .map_err(|_| WriterError::RuntimeUnavailable)??;
    // Sealed objects are opened with the source's key and sealed again with
    // the destination's, checked before the build opens the destination.
    if recovery.is_some() && carried.sealed() {
        crate::secrets::check_key(from)?;
        crate::secrets::check_key(&destination)?;
    }
    let mut new_policy = PolicyArtifact {
        generation: 1,
        read_only: false,
        ..configured_policy(&destination, &policy, &BTreeMap::new())?.unwrap_or(policy)
    };
    // A source that the destination synchronizes waits for its rights like the others:
    // its list admits nobody until a whole read of its permissions ends it.
    for source in &destination.sources {
        if listed(&destination, &new_policy, &source.id) {
            new_policy
                .fixed_grants
                .insert(source.id.clone(), Vec::new());
        }
    }
    // The copy's first holder writes above every epoch the source wrote under.
    let epoch = if recovery.is_some() {
        let epoch = head
            .lease
            .as_ref()
            .map_or(0, |lease| lease.epoch)
            .max(carried.epoch())
            .max(1);
        epoch
            .checked_add(1)
            .ok_or(WriterError::LeaseEpochOverflow)?;
        for (_, state) in &cursors {
            copied_cursor_epoch(epoch, state.lease.as_ref().map_or(0, |lease| lease.epoch))?;
        }
        epoch
    } else {
        1
    };
    let new_identity = crate::membership::build(
        &destination,
        &[],
        recovery.as_ref().or(identity.recovery.as_ref()),
        &new_policy,
        &[],
        configured_identity(&destination, 1)?,
        epoch,
        None,
    )
    .await?;
    // A gate that opens at once refers to nothing it carried.
    let carried =
        (new_identity.recovery.is_some() && !carried.inputs.is_empty()).then_some(carried);
    let credentials = source_store
        .list(Some(&source_root.clone().join("credentials")))
        .try_fold(0u64, |count, _| async move { Ok(count + 1) })
        .await?;

    // The refusals above come before the destination is opened: a refused
    // copy writes nothing there.
    let (store, root) = namespace_store(&destination)?;
    let (claim, keepalive) = prepare_destination(&destination, store.clone(), &root).await?;
    let mut keepalive = Some(keepalive);
    let result: Result<ContentManifest> = async {
        claim.check_live().await?;
        let Ok(cloned) = pinned
            .deep_clone(
                &dataset_uri(&destination),
                manifest.lance_version,
                Some(store_params(&destination)?),
            )
            .await
        else {
            // Preserve `CopyIncomplete` diagnostics when a pure API copy
            // skipped `row_sources` and failed on a missing source file.
            whole(&manifest, source_store.as_ref(), &source_root).await?;
            return Err(WriterError::StorageUnavailable);
        };
        // The source may have removed a file of this version while Lance listed
        // the others; a version that is not whole is never published.
        claim.check_live().await?;
        whole(&manifest, store.as_ref(), &root).await?;

        if fyrr_storage::head_in(store.as_ref(), &root)
            .await?
            .is_some()
        {
            return Err(WriterError::NamespaceExists);
        }
        claim.check_live().await?;
        if let Some(carried) = carried {
            carried
                .write(
                    (&source, source_store.as_ref(), &source_root),
                    (&destination, store.as_ref(), &root),
                )
                .await?;
        }
        claim.check_live().await?;
        if !new_policy.hidden_documents.is_empty() {
            new_policy.hidden_rows =
                crate::membership::document::hidden_rows(&cloned, &new_policy).await?;
        }
        let mut created = new_head(
            &destination,
            store.as_ref(),
            &root,
            &new_identity,
            &new_policy,
        )
        .await?;
        let holder = format!("copy-{}", created.incarnation);
        if new_identity.recovery.is_some() {
            created.lease = Some(Lease {
                holder: holder.clone(),
                epoch,
                expires_at: chrono::DateTime::UNIX_EPOCH,
            });
        }
        let lineage = CommitLineage {
            holder,
            epoch,
            base_version: cloned.version().version,
            recovery_version: None,
            transactions: Vec::new(),
        };
        // The copy continues the source's publication sequence: its rows' state
        // is compared with it.
        claim.check_live().await?;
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

        claim.check_live().await?;
        crate::sidecars::copy_into(
            (source_store.as_ref(), &source_root),
            (store.as_ref(), &root),
            &copied,
        )
        .await?;

        // The cursors' positions are dropped: a source reads again from the start,
        // never past what the copy does not hold.
        write_cursors(
            store.as_ref(),
            &root,
            cursors,
            recovery.is_some(),
            epoch,
            claim.as_ref(),
        )
        .await?;

        // Check the source incarnation while keepalive is still renewing the
        // destination claim, then stop keepalive and perform a final renewing
        // CAS PUT so `head.json` is published with a full `ttl` margin.
        if fyrr_storage::optional_head(from)
            .await?
            .is_none_or(|now| now.incarnation != head.incarnation)
        {
            return Err(WriterError::CopySourceChanged);
        }
        if let Some(keepalive) = keepalive.take() {
            keepalive.stop().await?;
        }
        publish_copied_head(store.as_ref(), &root, claim.as_ref(), &created).await?;
        Ok(copied)
    }
    .await;
    // On early failure the renewal task may still be running.
    if let Some(keepalive) = keepalive {
        let _ = keepalive.stop().await;
    }
    claim.release().await;
    let copied = result?;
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

/// Refreshes and verifies the destination copy claim, then publishes `head.json`
/// within the remaining local safety margin (`2/3 * lease_ttl`) so a stalled PUT
/// aborts while `ttl / 3` still remains for any already-sent request to settle
/// before `.namespace-copy.json` expires.
async fn publish_copied_head(
    store: &dyn ObjectStore,
    root: &Path,
    claim: &CopyClaimGuard,
    created: &ServingHead,
) -> Result<()> {
    claim.refresh_and_verify().await?;
    let budget = claim.remaining_margin().await?;
    tokio::time::timeout(
        budget,
        put_immutable(store, &root.clone().join("head.json"), created),
    )
    .await
    .map_err(|_| WriterError::LeaseLost)?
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
            let location = fyrr_storage::object_path(&dataset_root, &file.path);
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

/// The cursors of the namespace at `root`, by their path under it, read with
/// bounded concurrency and returned in deterministic path order.
async fn read_cursors(store: &dyn ObjectStore, root: &Path) -> Result<Vec<(String, CursorState)>> {
    let mut locations = Vec::new();
    let mut listed = store.list(Some(&root.clone().join("cursors")));
    while let Some(object) = listed.try_next().await? {
        // A cursor that is being written has a temporary name of its own.
        if object.location.as_ref().ends_with(".json") {
            locations.push(object.location);
        }
    }
    locations.sort();
    let mut cursors = crate::io::bounded(locations, |location| async move {
        let bytes = store.get(&location).await?.bytes().await?;
        let state: CursorState =
            fyrr_core::parse_contract(&bytes).map_err(|_| WriterError::CursorInvalid)?;
        rewritten::<CursorState>(state.schema_version)?;
        Ok((fyrr_storage::relative_path(&location, root), state))
    })
    .await?;
    cursors.sort_by(|(a, _), (b, _)| a.cmp(b));
    Ok(cursors)
}

/// Writes the copy's reset cursors under `root` with bounded concurrency,
/// checking the destination claim before each write and joining admitted writes
/// before returning any failure.
async fn write_cursors(
    store: &dyn ObjectStore,
    root: &Path,
    cursors: Vec<(String, CursorState)>,
    recovery: bool,
    epoch: u64,
    claim: &CopyClaimGuard,
) -> Result<()> {
    let mut prepared = Vec::with_capacity(cursors.len());
    for (relative, mut state) in cursors {
        state.cursor = None;
        // The envelopes are not copied: no chain, and nothing applied, in the copy.
        state.last = None;
        // Behind a recovery gate, the cursor's next holder, like the head's,
        // writes above every epoch the source wrote under, its own cursor's
        // too: maintenance then finds each carried members part older than
        // the copy's cursor once no identity names it.
        let source_epoch = state.lease.as_ref().map_or(0, |lease| lease.epoch);
        state.lease = if recovery {
            Some(Lease {
                holder: String::new(),
                epoch: copied_cursor_epoch(epoch, source_epoch)?,
                expires_at: chrono::DateTime::UNIX_EPOCH,
            })
        } else {
            None
        };
        state.updated_at = chrono::DateTime::UNIX_EPOCH;
        state.last_complete_listing = None;
        state.without_text = None;
        state.too_large = None;
        state.unsupported_type = None;
        // No members are applied in the copy: its first read replaces none.
        if state.kind == SyncKind::Members {
            state.completed_generation = state.rejection_generation;
        }
        prepared.push((
            fyrr_storage::object_path(root, &relative),
            write_contract(&state),
        ));
    }
    crate::io::bounded(prepared, |(path, bytes)| async move {
        claim.check_live().await?;
        put_immutable_bytes(store, &path, bytes).await
    })
    .await
    .map(drop)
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
            assert_eq!(
                overlaps_with_env(&from, &to, &|_| None),
                expected,
                "{a:?} vs {b:?}"
            );
        }
        // Env-supplied endpoint must match an explicit equivalent config endpoint.
        let from_env = s3_storage(None, "s3://bucket/prefix");
        let to_explicit = s3_storage(Some("http://127.0.0.1:9000/"), "s3://bucket/prefix/nested");
        assert!(overlaps_with_env(&from_env, &to_explicit, &|k| {
            (k == "AWS_ENDPOINT_URL").then(|| "http://127.0.0.1:9000".into())
        }));
        assert!(!overlaps_with_env(&from_env, &to_explicit, &|_| None));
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

    /// The destination claim coordinates `copy` vs `copy`, blocks `create`
    /// while held, refuses to delete in-flight `create` `identity/`/`policy/`
    /// files, adopts self-committed claims after a 412 retry, never deletes a
    /// foreign claim via `release()`, and allows recovery once an abandoned
    /// claim expires.
    #[tokio::test]
    async fn destination_claim_coordinates_concurrent_copy_create_and_recovery() {
        let (mut config, root) = crate::lease::tests::local_config("copy-claim");
        config.identity.hashing_key = Some(fyrr_core::config::SecretRef { env: "PATH".into() });
        let (store, ns) = namespace_store(&config).unwrap();

        let (claim1, keepalive1) = prepare_destination(&config, store.clone(), &ns)
            .await
            .unwrap();
        // Assert `create_in` is refused by the claim ALONE (before any debris exists).
        assert_eq!(
            create_in(&config, store.as_ref(), &ns, config.namespace_settings())
                .await
                .unwrap_err(),
            WriterError::NamespaceDeleting
        );
        // Second concurrent copy is also refused.
        assert_eq!(
            prepare_destination(&config, store.clone(), &ns).await.err(),
            Some(WriterError::NamespaceDeleting)
        );
        let data = Path::from(format!("{ns}/dataset.lance/data/a.lance"));
        let sidecar = Path::from(format!(
            "{ns}/{}",
            fyrr_core::pages::sidecar_key("data/a.lance", &fyrr_core::pages::digest(b"a")).unwrap()
        ));
        store.put(&data, "in-flight".into()).await.unwrap();
        store.put(&sidecar, "sidecar".into()).await.unwrap();

        // A deletion fence causes `refresh_and_verify` to refuse publication.
        let fence_path = ns.clone().join(".namespace-delete.json");
        let fence = serde_json::json!({
            "version": 1, "namespace": config.namespace.name, "incarnation": "",
            "holder": format!("holder-{}", "0".repeat(32)), "epoch": 0,
        });
        store
            .put(&fence_path, serde_json::to_vec(&fence).unwrap().into())
            .await
            .unwrap();
        keepalive1.stop().await.unwrap();
        assert_eq!(
            claim1.refresh_and_verify().await.unwrap_err(),
            WriterError::NamespaceDeleting
        );
        store.delete(&fence_path).await.unwrap();
        claim1.refresh_and_verify().await.unwrap();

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
        let (claim2, keepalive2) = prepare_destination(&config, store.clone(), &ns)
            .await
            .unwrap();
        keepalive2.stop().await.unwrap();
        assert!(store.head(&data).await.is_err());
        assert!(store.head(&sidecar).await.is_err());

        // Calling `claim1.release()` directly (WITHOUT calling `refresh_and_verify()`
        // first, so `claim1`'s local `lost` flag is still false!) must use
        // conditional `If-Match` delete and leave `claim2`'s claim untouched.
        claim1.release().await;
        claim2.refresh_and_verify().await.unwrap();

        // Clean release removes the claim object.
        claim2.release().await;
        assert!(store.head(&ns.clone().join(COPY_CLAIM)).await.is_err());

        // Reverse direction: if an in-flight `create_new` has written
        // `identity/` and/or `policy/` without copy-only debris,
        // `prepare_destination` refuses without deleting them — even when
        // taking over an expired copy claim — and releases its own claim.
        let id_file = Path::from(format!("{ns}/identity/1-abcd.json"));
        let policy_file = Path::from(format!("{ns}/policy/1-ef01.json"));
        store.put(&id_file, "{}".into()).await.unwrap();
        store.put(&policy_file, "{}".into()).await.unwrap();
        for with_expired_claim in [false, true] {
            if with_expired_claim {
                store
                    .put(
                        &ns.clone().join(COPY_CLAIM),
                        serde_json::to_vec(&expired).unwrap().into(),
                    )
                    .await
                    .unwrap();
            }
            assert_eq!(
                prepare_destination(&config, store.clone(), &ns).await.err(),
                Some(WriterError::NamespaceDeleting)
            );
            assert!(store.head(&id_file).await.is_ok());
            assert!(store.head(&policy_file).await.is_ok());
            assert!(store.head(&ns.clone().join(COPY_CLAIM)).await.is_err());
        }
        store.delete(&id_file).await.unwrap();
        store.delete(&policy_file).await.unwrap();

        // A fresh `.conditional-delete-probe-*` refuses copy, whereas one
        // older than a full claim TTL is cleaned up so a crashed probe never
        // wedges retries.
        let probe_rel = ".conditional-delete-probe-999-1-0";
        let probe_path = ns.clone().join(probe_rel);
        store.put(&probe_path, "probe".into()).await.unwrap();
        assert_eq!(
            prepare_destination(&config, store.clone(), &ns).await.err(),
            Some(WriterError::NamespaceDeleting)
        );
        assert!(store.head(&probe_path).await.is_ok());
        let probe_disk = root
            .join("namespaces")
            .join(&config.namespace.name)
            .join(probe_rel);
        std::fs::OpenOptions::new()
            .write(true)
            .open(&probe_disk)
            .unwrap()
            .set_modified(std::time::SystemTime::from(
                fyrr_core::clock::now() - chrono::Duration::seconds(180),
            ))
            .unwrap();
        let (claim_probe, keepalive_probe) = prepare_destination(&config, store.clone(), &ns)
            .await
            .unwrap();
        keepalive_probe.stop().await.unwrap();
        assert!(store.head(&probe_path).await.is_err());
        claim_probe.release().await;

        // S3 5xx retry ambiguity: Create commits on storage, returns 412;
        // `acquire_copy_claim` adopts our own claim instead of returning `NamespaceDeleting`.
        let claim_path = ns.clone().join(COPY_CLAIM);
        let flaky = Arc::new(fyrr_storage::hooked::Hooked::new(store.clone()).on_put({
            let claim_path = claim_path.clone();
            move |inner, location, payload, options| {
                let claim_path = claim_path.clone();
                async move {
                    let result = inner.put_opts(&location, payload, options).await?;
                    if location == claim_path {
                        return Err(object_store::Error::Precondition {
                            path: location.to_string(),
                            source: "simulated 504->412 retry".into(),
                        });
                    }
                    Ok(result)
                }
            }
        }));
        let mut adopted = acquire_copy_claim(&config.namespace.name, flaky.as_ref(), &ns)
            .await
            .unwrap();
        assert!(store.head(&claim_path).await.is_ok());
        release_copy_claim(&config, store.as_ref(), &claim_path, &mut adopted).await;
        assert!(store.head(&claim_path).await.is_err());

        // A store that does not implement the condition of the claim's PUT is named as
        // such, for a first claim and for the takeover of an expired one.
        let unimplemented = Arc::new(fyrr_storage::hooked::Hooked::new(store.clone()).on_put(
            |_, _, _, _| async {
                Err(object_store::Error::NotImplemented {
                    operation: "conditional PUT".into(),
                    implementer: "fixture".into(),
                })
            },
        ));
        let taken_over = Arc::new(fyrr_storage::hooked::Hooked::new(store.clone()).on_put(
            |inner, location, payload, options| async move {
                if matches!(options.mode, object_store::PutMode::Update(_)) {
                    return Err(object_store::Error::NotImplemented {
                        operation: "conditional PUT".into(),
                        implementer: "fixture".into(),
                    });
                }
                inner.put_opts(&location, payload, options).await
            },
        ));
        store
            .put(&claim_path, serde_json::to_vec(&expired).unwrap().into())
            .await
            .unwrap();
        for unsuitable in [unimplemented, taken_over] {
            assert_eq!(
                acquire_copy_claim(&config.namespace.name, unsuitable.as_ref(), &ns)
                    .await
                    .err(),
                Some(WriterError::ConditionalPutUnsupported)
            );
        }
        store.delete(&claim_path).await.unwrap();

        // A stalled `head.json` publish (or a `refresh_and_verify` that exhausts the
        // claim's safety margin) must abort with `LeaseLost` instead of publishing
        // `head.json` after `.namespace-copy.json` could expire.
        tokio::time::pause();
        let mem: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let seed_ns = Path::from(format!("namespaces/{}-seed", config.namespace.name));
        create_in(&config, mem.as_ref(), &seed_ns, config.namespace_settings())
            .await
            .unwrap();
        let sample_head = fyrr_storage::head_in(mem.as_ref(), &seed_ns)
            .await
            .unwrap()
            .unwrap();
        let ttl = fyrr_storage::lease_ttl();
        for stall_refresh in [false, true] {
            let ns_case = Path::from(format!(
                "namespaces/{}-timeout-{stall_refresh}",
                config.namespace.name
            ));
            let stalled = Arc::new(fyrr_storage::hooked::Hooked::new(mem.clone()).on_put(
                move |inner, location, payload, options| async move {
                    if stall_refresh
                        && location.as_ref().ends_with(COPY_CLAIM)
                        && matches!(options.mode, object_store::PutMode::Update(_))
                    {
                        let res = inner.put_opts(&location, payload, options).await?;
                        tokio::time::advance(ttl).await;
                        return Ok(res);
                    }
                    if !stall_refresh && location.as_ref().ends_with("/head.json") {
                        tokio::time::sleep(ttl).await;
                    }
                    inner.put_opts(&location, payload, options).await
                },
            ));
            let claim_case = CopyClaimGuard::acquire(&config, stalled.clone(), ns_case.clone())
                .await
                .unwrap();
            assert_eq!(
                publish_copied_head(
                    stalled.as_ref(),
                    &ns_case,
                    claim_case.as_ref(),
                    &sample_head
                )
                .await
                .unwrap_err(),
                WriterError::LeaseLost,
                "stall_refresh={stall_refresh}"
            );
            assert!(
                mem.head(&ns_case.clone().join("head.json")).await.is_err(),
                "stalled copy must not publish head.json (stall_refresh={stall_refresh})"
            );
        }

        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn cursors_read_and_write_concurrently_and_pure_api_guard_rejects_connector_signals() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let root = Path::from("namespaces/copy-cursors");
        let source_inner: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let mk_cursor = |source: &str, kind: SyncKind, epoch: u64| CursorState {
            schema_version: fyrr_core::connector::CURSOR_CONTRACT_VERSION,
            namespace: "copy-cursors".into(),
            source_id: source.into(),
            kind,
            cursor: Some("tok".into()),
            sequence: 7,
            rejection_generation: 2,
            updated_at: fyrr_core::clock::now(),
            lease: Some(Lease {
                holder: "src".into(),
                epoch,
                expires_at: fyrr_core::clock::now(),
            }),
            last: None,
            last_complete_listing: None,
            pre_index: None,
            pre_index_in_progress: None,
            without_text: None,
            too_large: None,
            unsupported_type: None,
            completed_generation: 5,
        };
        let specs = [
            ("cursors/z-members.json", "z", SyncKind::Members, 12),
            ("cursors/a-content.json", "a", SyncKind::Content, 3),
            ("cursors/m-permissions.json", "m", SyncKind::Permissions, 9),
        ];
        for (rel, src, kind, epoch) in specs {
            source_inner
                .put(
                    &Path::from(format!("{root}/{rel}")),
                    write_contract(&mk_cursor(src, kind, epoch)).into(),
                )
                .await
                .unwrap();
        }
        source_inner
            .put(
                &Path::from(format!("{root}/cursors/tmp-in-flight.tmp")),
                b"ignored".to_vec().into(),
            )
            .await
            .unwrap();

        let read_barrier = Arc::new(tokio::sync::Barrier::new(2));
        let read_arrived = Arc::new(AtomicUsize::new(0));
        let read_inflight = Arc::new(AtomicUsize::new(0));
        let read_peak = Arc::new(AtomicUsize::new(0));
        let source = fyrr_storage::hooked::Hooked::new(source_inner.clone()).on_get({
            let (barrier, arrived, inflight, peak) = (
                read_barrier.clone(),
                read_arrived.clone(),
                read_inflight.clone(),
                read_peak.clone(),
            );
            move |inner, location, options| {
                let (barrier, arrived, inflight, peak) = (
                    barrier.clone(),
                    arrived.clone(),
                    inflight.clone(),
                    peak.clone(),
                );
                async move {
                    let cur = inflight.fetch_add(1, Ordering::SeqCst) + 1;
                    peak.fetch_max(cur, Ordering::SeqCst);
                    if arrived.fetch_add(1, Ordering::SeqCst) < 2 {
                        let _ =
                            tokio::time::timeout(std::time::Duration::from_secs(2), barrier.wait())
                                .await;
                    }
                    let res = inner.get_opts(&location, options).await;
                    inflight.fetch_sub(1, Ordering::SeqCst);
                    res
                }
            }
        });
        let cursors = read_cursors(&source, &root).await.unwrap();
        assert!(
            read_peak.load(Ordering::SeqCst) >= 2,
            "cursors read concurrently"
        );
        let names: Vec<&str> = cursors.iter().map(|(p, _)| p.as_str()).collect();
        assert_eq!(
            names,
            [
                "cursors/a-content.json",
                "cursors/m-permissions.json",
                "cursors/z-members.json",
            ]
        );

        // Invalid cursor fails fast with CursorInvalid.
        source_inner
            .put(
                &Path::from(format!("{root}/cursors/bad.json")),
                b"not-json".to_vec().into(),
            )
            .await
            .unwrap();
        assert_eq!(
            read_cursors(source_inner.as_ref(), &root)
                .await
                .unwrap_err(),
            WriterError::CursorInvalid
        );

        // Concurrent cursor writes preserve reset invariants and honor claim liveness.
        let (config, tmp_root) = crate::lease::tests::local_config("copy-cursors");
        let (claim_store, claim_root) = namespace_store(&config).unwrap();
        let (claim, keepalive) = prepare_destination(&config, claim_store, &claim_root)
            .await
            .unwrap();
        let write_inner: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let write_barrier = Arc::new(tokio::sync::Barrier::new(2));
        let write_arrived = Arc::new(AtomicUsize::new(0));
        let write_inflight = Arc::new(AtomicUsize::new(0));
        let write_peak = Arc::new(AtomicUsize::new(0));
        let dest = fyrr_storage::hooked::Hooked::new(write_inner.clone()).on_put({
            let (barrier, arrived, inflight, peak) = (
                write_barrier.clone(),
                write_arrived.clone(),
                write_inflight.clone(),
                write_peak.clone(),
            );
            move |inner, location, payload, options| {
                let (barrier, arrived, inflight, peak) = (
                    barrier.clone(),
                    arrived.clone(),
                    inflight.clone(),
                    peak.clone(),
                );
                async move {
                    let cur = inflight.fetch_add(1, Ordering::SeqCst) + 1;
                    peak.fetch_max(cur, Ordering::SeqCst);
                    if arrived.fetch_add(1, Ordering::SeqCst) < 2 {
                        let _ =
                            tokio::time::timeout(std::time::Duration::from_secs(2), barrier.wait())
                                .await;
                    }
                    let res = inner.put_opts(&location, payload, options).await;
                    inflight.fetch_sub(1, Ordering::SeqCst);
                    res
                }
            }
        });
        write_cursors(&dest, &root, cursors.clone(), true, 10, claim.as_ref())
            .await
            .unwrap();
        assert!(
            write_peak.load(Ordering::SeqCst) >= 2,
            "cursors written concurrently"
        );
        let written = read_cursors(write_inner.as_ref(), &root).await.unwrap();
        assert_eq!(written.len(), 3);
        for (_, state) in &written {
            assert_eq!(state.cursor, None);
            assert_eq!(state.last, None);
            assert_eq!(state.updated_at, chrono::DateTime::UNIX_EPOCH);
            let expected_epoch = if state.source_id == "z" { 12 } else { 10 };
            assert_eq!(state.lease.as_ref().unwrap().epoch, expected_epoch);
            if state.kind == SyncKind::Members {
                assert_eq!(state.completed_generation, state.rejection_generation);
            }
        }
        keepalive.stop().await.unwrap();
        claim.release().await;
        assert_eq!(
            write_cursors(
                write_inner.as_ref(),
                &root,
                cursors,
                false,
                1,
                claim.as_ref()
            )
            .await
            .unwrap_err(),
            WriterError::LeaseLost
        );
        std::fs::remove_dir_all(tmp_root).unwrap();

        // Pure API namespace guard: true only when write_api is enabled and no connector
        // signal exists anywhere in policy, configs, cursors, manifest, carried inputs or gate.
        let mut policy: PolicyArtifact = fyrr_core::parse_contract(include_bytes!(
            "../../../../fixtures/contracts/policy-artifact/valid.json"
        ))
        .unwrap();
        let mut manifest: ContentManifest = fyrr_core::parse_contract(include_bytes!(
            "../../../../fixtures/contracts/content-manifest/manifest.json"
        ))
        .unwrap();
        manifest.chains.clear();
        let identity: IdentityArtifact = fyrr_core::parse_contract(include_bytes!(
            "../../../../fixtures/contracts/identity-artifact/artifact.json"
        ))
        .unwrap();
        let api_cfg = fyrr_core::config::parse(
            "[namespace]\nname='acme'\n[namespace.write_api]\nopen=true\n\
             [storage]\nuri='file:///acme'\n[embedding]\nendpoint='http://127.0.0.1:9/v1'\n",
        )
        .unwrap()
        .config;
        let dir_input = IdentityInput {
            kind: IdentityInputKind::Directory,
            id: "scim".into(),
            object: "directory/1-a.json".into(),
            digest: "sha256:0".into(),
            read_at: chrono::DateTime::UNIX_EPOCH,
        };
        assert!(is_pure_api_namespace(
            &policy,
            &api_cfg,
            &api_cfg,
            &[],
            &manifest,
            std::slice::from_ref(&dir_input),
            &identity,
        ));

        let mut no_api = policy.clone();
        no_api.settings.namespace.write_api = None;
        assert!(!is_pure_api_namespace(
            &no_api,
            &api_cfg,
            &api_cfg,
            &[],
            &manifest,
            &[],
            &identity
        ));

        let mut retired = policy.clone();
        retired.retired_sources.insert(
            "s".into(),
            fyrr_core::publication::RetiredSource {
                retired_at: chrono::DateTime::UNIX_EPOCH,
                purged_at: None,
            },
        );
        assert!(!is_pure_api_namespace(
            &retired,
            &api_cfg,
            &api_cfg,
            &[],
            &manifest,
            &[],
            &identity
        ));

        policy.fixed_grants.insert("s".into(), vec!["tok".into()]);
        assert!(!is_pure_api_namespace(
            &policy,
            &api_cfg,
            &api_cfg,
            &[],
            &manifest,
            &[],
            &identity
        ));
        policy.fixed_grants.clear();

        let with_source = fyrr_core::config::parse(
            "[namespace]\nname='acme'\n[storage]\nuri='file:///acme'\n\
             [embedding]\nendpoint='http://127.0.0.1:9/v1'\n\
             [[sources]]\nid='docs'\ntype='test'\npermissions='fixed'\nreaders=['staff']\n",
        )
        .unwrap()
        .config;
        assert!(!is_pure_api_namespace(
            &policy,
            &with_source,
            &api_cfg,
            &[],
            &manifest,
            &[],
            &identity
        ));
        assert!(!is_pure_api_namespace(
            &policy,
            &api_cfg,
            &with_source,
            &[],
            &manifest,
            &[],
            &identity
        ));

        let one_cursor = [(
            "cursors/docs-content.json".into(),
            mk_cursor("docs", SyncKind::Content, 1),
        )];
        assert!(!is_pure_api_namespace(
            &policy,
            &api_cfg,
            &api_cfg,
            &one_cursor,
            &manifest,
            &[],
            &identity
        ));

        let mut conn_manifest = manifest.clone();
        conn_manifest
            .chains
            .insert("docs".into(), Default::default());
        assert!(!is_pure_api_namespace(
            &policy,
            &api_cfg,
            &api_cfg,
            &[],
            &conn_manifest,
            &[],
            &identity
        ));

        let src_input = IdentityInput {
            kind: IdentityInputKind::Source,
            ..dir_input
        };
        assert!(!is_pure_api_namespace(
            &policy,
            &api_cfg,
            &api_cfg,
            &[],
            &manifest,
            &[src_input],
            &identity
        ));

        let mut gated = identity.clone();
        gated.recovery = Some(Recovery {
            rights_as_of: chrono::DateTime::UNIX_EPOCH,
            copied_at: chrono::DateTime::UNIX_EPOCH,
            carried: Some(Vec::new()),
            required: BTreeSet::from(["docs:permissions".into()]),
            cleared: BTreeSet::new(),
            drop: BTreeSet::from(["docs".into()]),
            accepted_at: None,
        });
        assert!(!is_pure_api_namespace(
            &policy,
            &api_cfg,
            &api_cfg,
            &[],
            &manifest,
            &[],
            &gated
        ));
    }
}
