use super::*;
use crate::lease::rewritten;

pub(crate) fn configured_identity(config: &Config, generation: u64) -> Result<IdentityArtifact> {
    // Even an empty HTTP-only namespace must have its HMAC key available.
    let hashing_key_mac = Some(fyrr_storage::hashing_key_mac(config)?);
    let user = fyrr_storage::stdio_principal(config)?;
    let mut tokens: Vec<_> = config
        .identity
        .stdio_readers
        .iter()
        .map(|t| hash_principal(config, "tok", t))
        .collect::<Result<_, _>>()?;
    tokens.sort();
    tokens.dedup();
    Ok(IdentityArtifact {
        schema_version: IDENTITY_CONTRACT_VERSION,
        namespace: config.namespace.name.clone(),
        generation,
        hashing_key_mac,
        hashing: HashingScheme {
            algorithm: "hmac-sha256".into(),
            key_id: "namespace-v1".into(),
        },
        principals: user
            .map(|key| Principal {
                accounts: Default::default(),
                key,
                tokens: (0..crate::narrow_u32(tokens.len() as u64)).collect(),
                groups: Vec::new(),
            })
            .into_iter()
            .collect(),
        tokens,
        directory: false,
        inputs: Some(Vec::new()),
        subjects: Vec::new(),
        recovery: None,
    })
}

/// Reserve row keys only when a namespace or attribute is new. A published
/// namespace that already used one keeps its original interpretation.
pub(crate) fn takes_row_key(
    settings: &NamespaceSettings,
    current: Option<&NamespaceSettings>,
) -> bool {
    let namespace = &settings.namespace;
    namespace.write_api.as_ref().is_some_and(|api| {
        ["id", "sections"].iter().any(|&name| {
            (current.is_none()
                && (api.text_attribute == name || namespace.vectors.contains_key(name)))
                || (namespace.attributes.contains_key(name)
                    && current.is_none_or(|old| !old.namespace.attributes.contains_key(name)))
        })
    })
}

/// A namespace that exists: creating it again changes nothing with the same
/// settings and is refused with other ones, which are fixed for its life.
async fn repeat_create(
    config: &Config,
    store: &dyn ObjectStore,
    root: &Path,
    head: &ServingHead,
    mut settings: NamespaceSettings,
) -> Result<()> {
    let policy = crate::io::policy_in(config, store, root, head).await?;
    // A 0.2 configuration could omit the table and still create a vector namespace.
    if settings.embedding.is_none() {
        settings.embedding.clone_from(&policy.settings.embedding);
    }
    if policy.settings == settings {
        Ok(())
    } else {
        Err(WriterError::NamespaceSettingsFixed)
    }
}

pub(crate) async fn create(config: &Config) -> Result<()> {
    create_with(config, config.namespace_settings()).await
}

/// `create` with the settings the caller chose, which a configuration file
/// only supplies the defaults of.
pub(crate) async fn create_with(config: &Config, settings: NamespaceSettings) -> Result<()> {
    let (store, root) = namespace_store(config)?;
    create_in(config, store.as_ref(), &root, settings).await
}

/// `create_with` in `store`, under `root`.
pub(crate) async fn create_in(
    config: &Config,
    store: &dyn ObjectStore,
    root: &Path,
    settings: NamespaceSettings,
) -> Result<()> {
    if let Some(head) = fyrr_storage::head_in(store, root).await? {
        return repeat_create(config, store, root, &head, settings).await;
    }
    match create_new(config, store, root, settings.clone()).await {
        // A concurrent creation won: judge its settings as a repeated one.
        Err(WriterError::ImmutableObjectConflict) => {
            let head = fyrr_storage::head_in(store, root)
                .await?
                .ok_or(WriterError::ImmutableObjectConflict)?;
            repeat_create(config, store, root, &head, settings).await
        }
        result => result,
    }
}

/// Bound on repeated sidecar-removal passes in `create_new` and `purge`, so a
/// stuck sidecar-named object (such as an S3 folder marker) fails instead of
/// looping forever.
const MAX_DEBRIS_PASSES: usize = 8;

async fn create_new(
    config: &Config,
    store: &dyn ObjectStore,
    root: &Path,
    settings: NamespaceSettings,
) -> Result<()> {
    // The dimension is chosen here and binds the namespace for good, and the
    // dense index cannot be built over any other. Stored settings that predate
    // this check are read as they are.
    if !u64::from(settings.vector_dimensions())
        .is_multiple_of(fyrr_core::config::DIMENSIONS_MULTIPLE)
        || takes_row_key(&settings, None)
        || (!config.sources.is_empty() && !settings.namespace.has_connector_columns())
    {
        return Err(WriterError::SettingsInvalid);
    }
    crate::serve::file::unchanged()?;
    let identity = configured_identity(config, 1)?;
    let policy = PolicyArtifact {
        fixed_grants: fixed_grants(config)?,
        row_acl_sequence: None,
        retired_sources: Default::default(),
        hidden_documents: Default::default(),
        hidden_rows: None,
        read_only: false,
        schema_version: if settings.embedding.is_none() {
            PolicyArtifact::VECTORLESS_VERSION
        } else {
            <PolicyArtifact as fyrr_core::Contract>::VERSION
        },
        namespace: config.namespace.name.clone(),
        generation: 1,
        settings,
    };
    // A deletion that removed the head may still be removing objects, and a new
    // head would be removed with them: run the deletion again first. Any other
    // object under the prefix, a deletion fence or an in-flight copy claim
    // included, refuses the creation. The objects of this creation are
    // tolerated, so that it can be repeated after an interruption or run
    // concurrently. So are sidecars, which a job of the deleted namespace may
    // write late: without a head they are removed, and the prefix is listed
    // again before the head is written.
    let own: Vec<_> = [
        crate::prepare::generation_object("identity", 1, &identity).0,
        crate::prepare::generation_object("policy", 1, &policy).0,
        "head.json".into(),
    ]
    .into_iter()
    .map(|object| fyrr_storage::object_path(root, &object))
    .collect();
    let mut passes = 0;
    let started = loop {
        let attempt_started = tokio::time::Instant::now();
        match clear_to_create(store, root, &own).await? {
            ClearToCreate::HeadExists => return Err(WriterError::ImmutableObjectConflict),
            ClearToCreate::Sidecars(debris) if debris.is_empty() => break attempt_started,
            ClearToCreate::Sidecars(debris) => {
                if passes >= MAX_DEBRIS_PASSES {
                    return Err(WriterError::NamespaceDeleting);
                }
                passes += 1;
                crate::io::bounded(&debris, |path| crate::io::remove(store, path)).await?;
            }
        }
    };
    // `purge` waits one `lease_ttl` after writing a debris fence before
    // removing objects. Bound creation from the final clear listing to half a
    // lease TTL so a stalled creation aborts without starting `PUT head.json`
    // late, leaving the remaining half of `lease_ttl` for any already-started
    // `head.json` PUT to settle before `purge` wakes.
    let deadline = started + fyrr_storage::lease_ttl() / 2;
    if tokio::time::Instant::now() >= deadline {
        return Err(WriterError::StorageUnavailable);
    }
    tokio::time::timeout_at(deadline, async {
        let head = new_head(config, store, root, &identity, &policy)
            .await
            .map_err(|error| match error {
                WriterError::Storage(crate::StorageCause::NotImplemented) => {
                    WriterError::ConditionalPutUnsupported
                }
                error => error,
            })?;
        check_conditional_put(config, store, &own[0], write_contract(&identity)).await?;
        if tokio::time::Instant::now() >= deadline {
            return Err(WriterError::StorageUnavailable);
        }
        put_immutable(store, &root.clone().join("head.json"), &head).await
    })
    .await
    .map_err(|_| WriterError::StorageUnavailable)?
}

/// Whether `location` is a sidecar of the namespace at `root`.
fn sidecar(location: &Path, root: &Path) -> bool {
    crate::sidecars::is_sidecar(&fyrr_storage::relative_path(location, root))
}

/// Whether `relative` (directly under a namespace root) matches the exact
/// `.conditional-delete-probe-<pid>-<nanos>-<seq>` marker written by
/// `fyrr_storage::conditional::probe`.
pub(super) fn is_conditional_delete_probe(relative: &str) -> bool {
    let Some(rest) = relative.strip_prefix(".conditional-delete-probe-") else {
        return false;
    };
    let mut parts = rest.split('-');
    let valid = |part: Option<&str>| {
        part.is_some_and(|s| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()))
    };
    valid(parts.next()) && valid(parts.next()) && valid(parts.next()) && parts.next().is_none()
}

/// Whether `object` is an orphaned conditional-delete probe older than
/// `2 * ttl` (headroom for client/server clock skew above the probe's 15 s
/// timeout), safe to ignore in export verification or remove as debris.
pub(super) fn stale_conditional_delete_probe(
    object: &object_store::ObjectMeta,
    root: &Path,
    ttl: std::time::Duration,
) -> bool {
    is_conditional_delete_probe(&fyrr_storage::relative_path(&object.location, root))
        && chrono::Duration::from_std(ttl * 2)
            .is_ok_and(|age| object.last_modified + age < fyrr_core::clock::now())
}

#[derive(Debug, PartialEq, Eq)]
enum ClearToCreate {
    /// No live `head.json` was listed; remove these headless sidecars first.
    Sidecars(Vec<Path>),
    /// A live `head.json` was listed; route straight to `repeat_create`.
    HeadExists,
}

/// The sidecars under `root` that a creation removes first, read from one
/// whole listing: [`ClearToCreate::HeadExists`] when it holds a head. Any
/// object that is neither one of `own` nor a sidecar refuses the creation.
async fn clear_to_create(
    store: &dyn ObjectStore,
    root: &Path,
    own: &[Path],
) -> Result<ClearToCreate> {
    let listed: Vec<_> = store.list(Some(root)).try_collect().await?;
    if listed
        .iter()
        .any(|object| object.location == root.clone().join("head.json"))
    {
        return Ok(ClearToCreate::HeadExists);
    }
    let ttl = fyrr_storage::lease_ttl();
    let mut debris = Vec::new();
    for object in &listed {
        if sidecar(&object.location, root) || stale_conditional_delete_probe(object, root, ttl) {
            debris.push(object.location.clone());
        } else if !own.contains(&object.location) {
            return Err(WriterError::NamespaceDeleting);
        }
    }
    Ok(ClearToCreate::Sidecars(debris))
}

/// Refuses an S3 store that ignores a condition of a PUT, on which the lease and the
/// head rely, with the object at `path`, which was just put as `bytes`. Local storage
/// implements both conditions itself.
pub(super) async fn check_conditional_put(
    config: &Config,
    store: &dyn ObjectStore,
    path: &Path,
    bytes: Vec<u8>,
) -> Result<()> {
    if !matches!(
        config.storage.backend(),
        Some(fyrr_core::config::StorageBackend::S3 { .. })
    ) {
        return Ok(());
    }
    match fyrr_storage::probe_conditional_put(store, path, bytes.into()).await {
        Err(object_store::Error::NotSupported { .. }) => {
            Err(WriterError::ConditionalPutUnsupported)
        }
        result => Ok(result?),
    }
}

/// Writes generation 1 of the identity and policy of a new namespace, and
/// returns its head with no content: the head becomes visible, and the
/// namespace exists, only when the caller writes `head.json`.
pub(super) async fn new_head(
    config: &Config,
    store: &dyn ObjectStore,
    root: &Path,
    identity: &IdentityArtifact,
    policy: &PolicyArtifact,
) -> Result<ServingHead> {
    let mut incarnation = [0; 16];
    ring::rand::SecureRandom::fill(&ring::rand::SystemRandom::new(), &mut incarnation)
        .map_err(|_| WriterError::RuntimeUnavailable)?;
    // Side by side: the round trip this saves is the one a creation checks the store in.
    let (identity_pointer, policy_pointer) = tokio::join!(
        crate::prepare::put_generation(store, root, "identity", 1, identity),
        crate::prepare::put_generation(store, root, "policy", 1, policy),
    );
    Ok(ServingHead {
        schema_version: <ServingHead as fyrr_core::Contract>::VERSION,
        hashing_key_mac: identity.hashing_key_mac.clone(),
        writes: Some(WriteWindow::default()),
        namespace: config.namespace.name.clone(),
        content: None,
        identity: identity_pointer?,
        policy: policy_pointer?,
        recovering: identity.closed().is_some(),
        lease: None,
        rejected_envelope_ids: Vec::new(),
        updated_at: fyrr_core::clock::now(),
        incarnation: hex::encode(incarnation),
    })
}

// This coordination record is not a publication or user data. Its authority is
// the matching namespace lease and incarnation, never the record's existence.
const DELETE_FENCE: &str = ".namespace-delete.json";

#[derive(Debug, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct DeleteFence {
    version: u8,
    namespace: String,
    incarnation: String,
    holder: String,
    epoch: u64,
}

async fn deletion_fence(
    config: &Config,
    store: &dyn ObjectStore,
    root: &Path,
) -> Result<Option<(DeleteFence, object_store::UpdateVersion)>> {
    fence_in(&config.namespace.name, store, root).await
}

/// The deletion fence of the namespace `namespace` under `root`.
pub(crate) async fn fence_of(
    namespace: &str,
    store: &dyn ObjectStore,
    root: &Path,
) -> Result<Option<DeleteFence>> {
    Ok(fence_in(namespace, store, root)
        .await?
        .map(|(fence, ..)| fence))
}

/// Whether `fence` is a deletion that holds the lease `head` carries: one that
/// runs, or one that stopped with no lease taken since. A fence that a failed
/// deletion left behind stops counting at the next lease taken.
pub(crate) fn deleting(fence: &DeleteFence, head: &ServingHead) -> bool {
    head.incarnation == fence.incarnation
        && head
            .lease
            .as_ref()
            .is_some_and(|lease| lease.holder == fence.holder && lease.epoch == fence.epoch)
}

async fn fence_in(
    namespace: &str,
    store: &dyn ObjectStore,
    root: &Path,
) -> Result<Option<(DeleteFence, object_store::UpdateVersion)>> {
    let object = match store.get(&root.clone().join(DELETE_FENCE)).await {
        Ok(object) => object,
        Err(object_store::Error::NotFound { .. }) => return Ok(None),
        Err(_) => return Err(WriterError::StorageUnavailable),
    };
    if object.meta.size > 4096 {
        return Err(WriterError::LeaseInvalid);
    }
    let version = crate::lease::version_of(&object.meta);
    let fence: DeleteFence =
        serde_json::from_slice(&object.bytes().await?).map_err(|_| WriterError::LeaseInvalid)?;
    if fence.version != 1
        || fence.namespace != namespace
        || (!fence.incarnation.is_empty() && !fyrr_core::limits::ascii_hex(&fence.incarnation, 32))
        || !fence
            .holder
            .strip_prefix("holder-")
            .is_some_and(|holder| fyrr_core::limits::ascii_hex(holder, 32))
    {
        return Err(WriterError::LeaseInvalid);
    }
    Ok(Some((fence, version)))
}

/// Whether the namespace exists or is being deleted: what is under its prefix is not
/// left for good.
pub(crate) async fn in_use(config: &Config) -> Result<bool> {
    let (store, root) = namespace_store(config)?;
    Ok(deletion_fence(config, store.as_ref(), &root)
        .await?
        .is_some()
        || fyrr_storage::optional_head(config).await?.is_some())
}

/// The policy of `head`, as this build writes the next generation of it.
/// The policy `head` names, read from storage: what is changed and written back
/// starts from what is stored, not from what this process holds.
pub(crate) async fn rewritable_policy(
    config: &Config,
    store: &dyn ObjectStore,
    root: &Path,
    head: &ServingHead,
) -> Result<PolicyArtifact> {
    let mut policy: PolicyArtifact = (*fyrr_reader::artifact_fresh::<PolicyArtifact>(
        config,
        store,
        root,
        &head.incarnation,
        &head.policy,
    )
    .await?)
        .clone();
    policy.schema_version = rewritten::<PolicyArtifact>(policy.schema_version)?;
    Ok(policy)
}

/// Publishes `policy` as the next generation of the head the lease holds.
pub(crate) async fn publish_policy(
    config: &Config,
    lease: &LeaseGuard,
    mut head: ServingHead,
    mut policy: PolicyArtifact,
) -> Result<()> {
    let (store, root) = namespace_store(config)?;
    policy.generation = head
        .policy
        .generation
        .checked_add(1)
        .ok_or(WriterError::PolicyGenerationOverflow)?;
    head.policy =
        crate::prepare::put_generation(store.as_ref(), &root, "policy", policy.generation, &policy)
            .await?;
    lease.publish(head).await
}

/// Freezes the namespace or thaws it, under the namespace lease, as a new
/// policy generation. Whether it changed anything: a repeated call is a no-op.
pub(crate) async fn set_read_only(config: &Config, read_only: bool) -> Result<bool> {
    fyrr_storage::optional_head(config)
        .await?
        .ok_or(WriterError::NamespaceUnavailable)?;
    LeaseGuard::with_unscanned(config, |lease| async move {
        set_read_only_held(config, &lease, read_only).await
    })
    .await
}

/// `set_read_only` by a caller that holds the namespace lease already.
pub async fn set_read_only_held(
    config: &Config,
    lease: &LeaseGuard,
    read_only: bool,
) -> Result<bool> {
    let (store, root) = namespace_store(config)?;
    let head = lease.head().await?;
    let mut policy = rewritable_policy(config, store.as_ref(), &root, &head).await?;
    if policy.read_only == read_only {
        return Ok(false);
    }
    policy.read_only = read_only;
    publish_policy(config, lease, head, policy).await?;
    Ok(true)
}

/// Refuses a write of `kind` into a read-only namespace: content and
/// listings are frozen; permissions and members pass, so that a revoke is
/// published whatever the switch (owner decision, 2026-11-23). It reads the
/// published head each time: a writer calls it as its envelope is about to
/// become durable, under its cursor lease, so a switch published since the
/// request was accepted is honoured. An envelope that was durable before the
/// switch is still committed.
pub(crate) async fn ensure_writable(config: &Config, kind: SyncKind) -> Result<()> {
    if kind.is_authorization() {
        return Ok(());
    }
    let (store, root) = namespace_store(config)?;
    let head = fyrr_storage::optional_head(config)
        .await?
        .ok_or(WriterError::NamespaceUnavailable)?;
    let policy = crate::io::policy_in(config, store.as_ref(), &root, &head).await?;
    if policy.read_only {
        return Err(WriterError::NamespaceReadOnly);
    }
    Ok(())
}

/// Cursor acquisition checks on both sides of its CAS, returning the live
/// `head.incarnation` so a new cursor cannot cross a delete-and-recreate
/// boundary or enter between the deletion fence and the active-worker inventory.
pub(crate) async fn sources_allowed(
    config: &Config,
    store: &dyn ObjectStore,
    root: &Path,
) -> Result<String> {
    let fence = deletion_fence(config, store, root).await?;
    // A source writes only into a namespace that exists: not after its head
    // was removed, whether the deletion is still running or has finished.
    let head = fyrr_storage::head_in(store, root)
        .await?
        .ok_or(WriterError::NamespaceUnavailable)?;
    let Some((fence, _)) = fence else {
        return Ok(head.incarnation);
    };
    if head.namespace != config.namespace.name {
        return Err(WriterError::PublicationNamespaceInvalid);
    }
    if deleting(&fence, &head) {
        if head
            .lease
            .as_ref()
            .is_some_and(|lease| lease.expires_at > fyrr_core::clock::now())
        {
            return Err(WriterError::SyncBusy);
        }
        // An expired deleter may still have a conditional request in flight.
        // Advance the namespace token before permitting a source to write.
        LeaseGuard::with_unscanned(config, |_| async { Ok::<(), WriterError>(()) }).await?;
    }
    Ok(head.incarnation)
}

/// A deletion fence written by this run, with the storage version returned by
/// its `put_opts` and the monotonic instant it landed. Passing it directly to
/// `purge` guarantees a run never adopts another run's takeover fence.
#[derive(Debug)]
struct HeldFence {
    record: DeleteFence,
    version: object_store::UpdateVersion,
    fenced_at: tokio::time::Instant,
}

async fn fence_sources(
    config: &Config,
    store: &dyn ObjectStore,
    root: &Path,
    lease: &LeaseGuard,
) -> Result<HeldFence> {
    let head = lease.head().await?;
    let fence = DeleteFence {
        version: 1,
        namespace: config.namespace.name.clone(),
        incarnation: head.incarnation,
        holder: lease.holder().holder.clone(),
        epoch: lease.holder().epoch,
    };
    let mode = match deletion_fence(config, store, root).await? {
        Some((existing, version)) => {
            if existing.incarnation == fence.incarnation && existing.epoch >= lease.holder().epoch {
                return Err(WriterError::LeaseLost);
            }
            // Confirm storage still names this lease holder before overwriting
            // an existing fence: a stale holder fails with `LeaseLost`, while
            // the live holder of a recreated incarnation can replace a stray
            // fence left behind by an older incarnation or debris.
            lease.held_in_storage().await?;
            object_store::PutMode::Update(version)
        }
        None => {
            lease.check().await?;
            object_store::PutMode::Create
        }
    };
    let bytes = serde_json::to_vec(&fence).map_err(|_| WriterError::LeaseInvalid)?;
    let result = match store
        .put_opts(&root.clone().join(DELETE_FENCE), bytes.into(), mode.into())
        .await
    {
        Ok(result) => result,
        Err(
            object_store::Error::AlreadyExists { .. }
            | object_store::Error::Precondition { .. }
            | object_store::Error::NotFound { .. },
        ) => return Err(WriterError::NamespaceDeleting),
        Err(error) => return Err(error.into()),
    };
    let held = HeldFence {
        record: fence,
        version: result.into(),
        fenced_at: tokio::time::Instant::now(),
    };
    let cursors: Vec<_> = store
        .list(Some(&root.clone().join("cursors")))
        .try_collect()
        .await?;
    for object in cursors {
        // A cursor that is being written has a temporary name of its own.
        if !object.location.as_ref().ends_with(".json") {
            continue;
        }
        lease.head().await?;
        let state: fyrr_core::connector::CursorState =
            fyrr_storage::read_contract(store, &object.location).await?;
        if state.namespace != config.namespace.name {
            return Err(WriterError::CursorInvalid);
        }
        if state
            .lease
            .as_ref()
            .is_some_and(|lease| lease.expires_at > fyrr_core::clock::now())
        {
            return Err(WriterError::SyncBusy);
        }
    }
    Ok(held)
}

/// Deletes the namespace: unpublishes it, then removes every object under its
/// root and the fence last. `export` is verified against storage before
/// anything is removed; without it, `confirm` must repeat the namespace name.
/// A deletion that stopped after the head went, and one that an earlier
/// release left behind, ask for the same confirmation. Every step is
/// idempotent: an interrupted deletion is run again and finishes.
pub async fn delete(
    config: &Config,
    export: Option<&std::path::Path>,
    confirm: Option<&str>,
) -> Result<serde_json::Value> {
    if confirm.is_some_and(|name| name != config.namespace.name) {
        return Err(WriterError::DeleteConfirmationInvalid);
    }
    let (store, root) = namespace_store(config)?;
    delete_in(config, store, &root, export, confirm).await
}

/// `delete` in `store`, under `root`, once its confirmation holds.
async fn delete_in(
    config: &Config,
    store: Arc<dyn ObjectStore>,
    root: &Path,
    export: Option<&std::path::Path>,
    confirm: Option<&str>,
) -> Result<serde_json::Value> {
    // Read the fence before `head.json`: if a fence already existed and
    // `head.json` is subsequently absent, that fence version cannot belong to
    // an active `unpublish` (which keeps `head.json` live until it unpublishes)
    // or to a future incarnation (which cannot be created while the fence stands).
    let existing_fence = deletion_fence(config, store.as_ref(), root).await?;
    let mut published = fyrr_storage::head_in(store.as_ref(), root).await?.is_some();
    // Without a head, a fence marks a deletion that is still under way, and
    // objects without one are the debris of an interrupted creation.
    if !published && existing_fence.is_none() && store.list(Some(root)).try_next().await?.is_none()
    {
        fence_removed(config).await?;
        return Ok(serde_json::json!({"deleted":true}));
    }
    if export.is_none() && confirm.is_none() {
        let objects: Vec<_> = store.list(Some(root)).try_collect().await?;
        return Ok(
            serde_json::json!({"dry_run":true,"objects":objects.len(),"bytes":objects.iter().map(|object|object.size).sum::<u64>()}),
        );
    }
    let mut held = if !published {
        if let Some((fence, version)) = existing_fence {
            let held = take_over(store.as_ref(), root, fence, version).await?;
            // A concurrent creation may have published `head.json` before a
            // debris fence landed; re-check so we never skip `unpublish`.
            if held.record.incarnation.is_empty() {
                published = fyrr_storage::head_in(store.as_ref(), root).await?.is_some();
            }
            Some(held)
        } else {
            let held = fence_debris(config, store.as_ref(), root).await?;
            // A concurrent creation may have published `head.json` before the
            // debris fence landed; re-check so we never skip `unpublish`.
            published = fyrr_storage::head_in(store.as_ref(), root).await?.is_some();
            Some(held)
        }
    } else {
        None
    };
    let verified = if published {
        let (verified, unpublished) = unpublish(config, store.clone(), root, export).await?;
        held = Some(unpublished);
        verified
    } else if let Some(export) = export {
        Some(verify_export(store.as_ref(), root, None, export).await?)
    } else {
        None
    };
    let held = held.ok_or(WriterError::LeaseInvalid)?;
    purge(config, store.as_ref(), root, verified.as_ref(), held).await?;
    Ok(serde_json::json!({"deleted":true}))
}

/// A holder no lease names, for a fence written without one.
fn fence_holder() -> Result<String> {
    let mut holder = [0; 16];
    ring::rand::SecureRandom::fill(&ring::rand::SystemRandom::new(), &mut holder)
        .map_err(|_| WriterError::RuntimeUnavailable)?;
    Ok(format!("holder-{}", hex::encode(holder)))
}

/// Replaces the exact fence version that a deletion left after its head went,
/// so that the run that wrote it, if it still runs, stops at its next fence
/// check. Pinning `version` from before `head.json` was observed absent ensures
/// a stalled run can never overwrite a recreated namespace's live `unpublish`
/// source fence. The batch the prior run may have checked the old fence for is
/// bounded in `purge`, which this run waits out before it removes anything. Of
/// two runs that take the same fence over, one is refused.
async fn take_over(
    store: &dyn ObjectStore,
    root: &Path,
    mut fence: DeleteFence,
    version: object_store::UpdateVersion,
) -> Result<HeldFence> {
    fence.holder = fence_holder()?;
    let bytes = serde_json::to_vec(&fence).map_err(|_| WriterError::LeaseInvalid)?;
    match store
        .put_opts(
            &root.clone().join(DELETE_FENCE),
            bytes.into(),
            object_store::PutMode::Update(version).into(),
        )
        .await
    {
        Ok(result) => Ok(HeldFence {
            record: fence,
            version: result.into(),
            fenced_at: tokio::time::Instant::now(),
        }),
        Err(object_store::Error::Precondition { .. } | object_store::Error::NotFound { .. }) => {
            Err(WriterError::NamespaceDeleting)
        }
        Err(error) => Err(error.into()),
    }
}

/// What a run answers when the fence is no longer the one it holds: with none
/// left another run finished, and with a new one another run deletes the name.
async fn fence_lost(config: &Config, store: &dyn ObjectStore, root: &Path) -> Result<()> {
    if deletion_fence(config, store, root).await?.is_some() {
        return Err(WriterError::NamespaceDeleting);
    }
    fence_removed(config).await
}

/// Debris has no head to hold a lease with: its fence names no incarnation, so
/// that the deletion can be run again like any other.
async fn fence_debris(config: &Config, store: &dyn ObjectStore, root: &Path) -> Result<HeldFence> {
    // A fence that cannot be deleted conditionally would never go.
    match fyrr_storage::conditional_delete_supported(config).await {
        Ok(()) => {}
        Err(object_store::Error::NotSupported { .. }) => {
            return Err(WriterError::ConditionalDeleteUnsupported);
        }
        Err(_) => return Err(WriterError::StorageUnavailable),
    }
    let fence = DeleteFence {
        version: 1,
        namespace: config.namespace.name.clone(),
        incarnation: String::new(),
        holder: fence_holder()?,
        epoch: 0,
    };
    let bytes = serde_json::to_vec(&fence).map_err(|_| WriterError::LeaseInvalid)?;
    let result = match store
        .put_opts(
            &root.clone().join(DELETE_FENCE),
            bytes.into(),
            object_store::PutMode::Create.into(),
        )
        .await
    {
        Ok(result) => result,
        Err(object_store::Error::AlreadyExists { .. }) => {
            return Err(WriterError::NamespaceDeleting);
        }
        Err(error) => return Err(error.into()),
    };
    Ok(HeldFence {
        record: fence,
        version: result.into(),
        fenced_at: tokio::time::Instant::now(),
    })
}

/// Fences the sources, checks the export when there is one and removes the
/// head. Returns the keys the export verified and the fence written by this run.
async fn unpublish(
    config: &Config,
    store: Arc<dyn ObjectStore>,
    root: &Path,
    export: Option<&std::path::Path>,
) -> Result<(Option<BTreeSet<Path>>, HeldFence)> {
    LeaseGuard::with_unscanned(config, |lease| async move {
        let head = lease.head().await?;
        let held = fence_sources(config, store.as_ref(), root, &lease).await?;
        let verified = match export {
            Some(export) => Some(verify_export(store.as_ref(), root, Some(&lease), export).await?),
            None => None,
        };
        lease.delete_head(config).await?;
        // This process writes no more sidecars into it. Until here a job
        // drops on the fence, which a deletion that fails leaves for the
        // next lease to end.
        crate::sidecars::cancel(&crate::sidecars::Target::of(config, &head.incarnation)?);
        Ok((verified, held))
    })
    .await
}

/// Checks the export against storage and returns the keys it verified.
async fn verify_export(
    store: &dyn ObjectStore,
    root: &Path,
    lease: Option<&LeaseGuard>,
    export: &std::path::Path,
) -> Result<BTreeSet<Path>> {
    // Sidecars are derived from verified files: no export lists them, and
    // one may land while this runs ([`crate::sidecars`]). Stale orphaned S3
    // conditional-delete probes are likewise ignored; fresh probes are active
    // and return retryable `NamespaceDeleting` instead of `ExportInvalid`.
    let ttl = fyrr_storage::lease_ttl();
    let derived = |object: &object_store::ObjectMeta| {
        sidecar(&object.location, root) || stale_conditional_delete_probe(object, root, ttl)
    };
    let fresh_probe = |object: &object_store::ObjectMeta| {
        is_conditional_delete_probe(&fyrr_storage::relative_path(&object.location, root))
            && !stale_conditional_delete_probe(object, root, ttl)
    };
    let mut objects: Vec<_> = store.list(Some(root)).try_collect().await?;
    if objects.iter().any(fresh_probe) {
        return Err(WriterError::NamespaceDeleting);
    }
    objects.retain(|object| !derived(object));
    let verified: BTreeMap<_, _> = objects
        .iter()
        .filter(|object| {
            object.location != root.clone().join(DELETE_FENCE)
                && object.location != root.clone().join("head.json")
        })
        .map(|object| {
            (
                object.location.clone(),
                (
                    object.e_tag.clone(),
                    object.version.clone(),
                    object.size,
                    object.last_modified,
                ),
            )
        })
        .collect();
    for object in objects {
        if object.location == root.clone().join(DELETE_FENCE) {
            continue;
        }
        if let Some(lease) = lease {
            lease.head().await?;
        }
        let saved = export.join(fyrr_storage::relative_path(&object.location, root));
        let matches = if object.location == root.clone().join("head.json") {
            let bytes = store.get(&object.location).await?.bytes().await?;
            let saved = tokio::fs::read(saved)
                .await
                .map_err(|_| WriterError::ExportInvalid)?;
            // Taking/renewing the fence changes only volatile lease fields.
            let mut current: ServingHead =
                fyrr_core::parse_contract(&bytes).map_err(|_| WriterError::ExportInvalid)?;
            let mut exported: ServingHead =
                fyrr_core::parse_contract(&saved).map_err(|_| WriterError::ExportInvalid)?;
            current.lease = None;
            exported.lease = None;
            write_contract(&current) == write_contract(&exported)
        } else {
            same_bytes(store, &object, &saved).await?
        };
        if !matches {
            return Err(WriterError::ExportInvalid);
        }
    }
    // A worker stalled past lease expiry may finish an already admitted PUT.
    // Its immutable envelope must be included in this verified export.
    let current: Vec<_> = store.list(Some(root)).try_collect().await?;
    if current.iter().any(fresh_probe) {
        return Err(WriterError::NamespaceDeleting);
    }
    let current: BTreeMap<_, _> = current
        .into_iter()
        .filter(|object| {
            object.location != root.clone().join(DELETE_FENCE)
                && object.location != root.clone().join("head.json")
                && !derived(object)
        })
        .map(|object| {
            (
                object.location,
                (
                    object.e_tag,
                    object.version,
                    object.size,
                    object.last_modified,
                ),
            )
        })
        .collect();
    if current != verified {
        return Err(WriterError::ExportInvalid);
    }
    Ok(verified.into_keys().collect())
}

/// Whether the exported file `saved` holds the bytes of `object`: a regular file
/// of the size the listing states first, then both read in step, one chunk of
/// the stored object at a time, so that neither is held whole. A missing or
/// unreadable file is refused before the object is read.
async fn same_bytes(
    store: &dyn ObjectStore,
    object: &object_store::ObjectMeta,
    saved: &std::path::Path,
) -> Result<bool> {
    use tokio::io::AsyncReadExt;
    let mut file = tokio::fs::File::open(saved)
        .await
        .map_err(|_| WriterError::ExportInvalid)?;
    let metadata = file
        .metadata()
        .await
        .map_err(|_| WriterError::ExportInvalid)?;
    if !metadata.is_file() || metadata.len() != object.size {
        return Ok(false);
    }
    let mut stored = store.get(&object.location).await?.into_stream();
    let (mut read, mut buffer) = (0, Vec::new());
    while let Some(chunk) = stored.try_next().await? {
        read += chunk.len() as u64;
        buffer.resize(chunk.len(), 0);
        file.read_exact(&mut buffer)
            .await
            .map_err(|_| WriterError::ExportInvalid)?;
        if buffer != chunk {
            return Ok(false);
        }
    }
    Ok(read == object.size)
}

/// Whether `held` is still the fence in storage: another run that finished
/// leaves none, or a new one, and the name may belong to a new namespace.
async fn fence_held(
    config: &Config,
    store: &dyn ObjectStore,
    root: &Path,
    held: &object_store::UpdateVersion,
) -> Result<bool> {
    Ok(matches!(
        deletion_fence(config, store, root).await?,
        Some((_, now)) if now.e_tag == held.e_tag && now.version == held.version
    ))
}

/// Removes every object under the root, the fence last, so that a deletion
/// stopped part way still has its fence and is run again. It first waits out
/// the leases that may still be writing: a worker whose lease expired just
/// before the fence can finish a request admitted earlier. Writers of the
/// namespace must be stopped first: after the last pass it waits once more and
/// lists again, and what has appeared is removed, or with an export (`verified`)
/// is an error. A pass that lists only what the one before was to remove is an
/// error too. With an export only the verified keys are removed; any other
/// key stops the deletion with nothing more removed. It also stops at once,
/// before every batch, when the fence is no longer the one it read.
///
/// Sidecars (`pages/<path>.<root>`, [`crate::sidecars`]) are the exception:
/// they are derived from files the export verified, so they are removed
/// without an export entry, and one that a job wrote after the prefix settled
/// is removed too. A sidecar that lands after the last listing is removed by
/// the next deletion, or by a recreation ([`create_new`]), or by the first
/// orphan cleanup that finds it.
async fn purge(
    config: &Config,
    store: &dyn ObjectStore,
    root: &Path,
    verified: Option<&BTreeSet<Path>>,
    held: HeldFence,
) -> Result<()> {
    let fence_record = held.record;
    let version = held.version;
    // Wait monotonically for one full `lease_ttl` (measured from when this
    // call wrote the fence) rather than subtracting local wall clock from
    // remote `last_modified`.
    let ttl = fyrr_storage::lease_ttl();
    let wait = ttl.saturating_sub(held.fenced_at.elapsed());
    if !wait.is_zero() {
        tokio::time::sleep(wait).await;
    }
    let fence = root.clone().join(DELETE_FENCE);
    let head_path = root.clone().join("head.json");
    let claim_path = root.clone().join(super::copy::COPY_CLAIM);
    let mut settled = false;
    let mut last = Vec::new();
    let mut sidecar_passes = 0;
    loop {
        if !fence_held(config, store, root, &version).await? {
            return fence_lost(config, store, root).await;
        }
        let objects: Vec<_> = store.list(Some(root)).try_collect().await?;
        let mut stale_probes = BTreeSet::new();
        for object in &objects {
            if is_conditional_delete_probe(&fyrr_storage::relative_path(&object.location, root)) {
                if stale_conditional_delete_probe(object, root, ttl) {
                    stale_probes.insert(object.location.clone());
                } else {
                    return Err(WriterError::NamespaceDeleting);
                }
            }
        }
        let rest: Vec<_> = objects
            .into_iter()
            .map(|object| object.location)
            .filter(|location| *location != fence)
            .collect();
        // Refuse to delete a live head: a concurrent creation may have written
        // `head.json` around debris fencing, or `unpublish` has not removed it.
        if rest.contains(&head_path)
            && let Some(head) = fyrr_storage::head_in(store, root).await?
        {
            return Err(
                if fence_record.incarnation.is_empty() || !deleting(&fence_record, &head) {
                    WriterError::NamespaceChanged
                } else {
                    WriterError::NamespaceDeleting
                },
            );
        }
        // Refuse to purge objects under an active in-flight copy claim.
        if rest.contains(&claim_path)
            && super::copy::copy_claim_active(&config.namespace.name, store, &claim_path).await?
        {
            return Err(WriterError::NamespaceDeleting);
        }
        // A sidecar or stale conditional-delete probe needs no export, and is
        // removed like any other debris, also once the prefix has settled.
        let ignorable = |key: &Path| sidecar(key, root) || stale_probes.contains(key);
        let kept: Vec<_> = rest.iter().filter(|key| !ignorable(key)).collect();
        if verified.is_some_and(|keys| kept.iter().any(|key| settled || !keys.contains(key))) {
            return Err(WriterError::ExportInvalid);
        }
        if rest.is_empty() {
            if settled {
                break;
            }
            settled = true;
            tokio::time::sleep(ttl).await;
            continue;
        }
        // A delete does not remove the folder marker `x/` of S3, which is listed as `x`.
        if !kept.is_empty()
            && last
                .iter()
                .filter(|key| !ignorable(key))
                .eq(kept.iter().copied())
        {
            return Err(WriterError::NamespaceDeleting);
        }
        if kept.is_empty() {
            if sidecar_passes >= MAX_DEBRIS_PASSES {
                return Err(WriterError::NamespaceDeleting);
            }
            sidecar_passes += 1;
        }
        // The fence before every `CONCURRENCY` deletes. For a debris fence, also
        // verify no concurrent creation published `head.json` after the listing.
        //
        // A run that takes the name over waits one `lease_ttl` after it replaced
        // the fence. A batch is sent within half of one from before its fence
        // check, or not at all, which leaves the other half for a request
        // already sent to settle: no batch of this run reaches storage after
        // another run finished and the name was created again.
        for batch in rest.chunks(crate::io::CONCURRENCY) {
            let deadline = tokio::time::Instant::now() + ttl / 2;
            if !fence_held(config, store, root, &version).await? {
                return fence_lost(config, store, root).await;
            }
            if fence_record.incarnation.is_empty()
                && fyrr_storage::head_in(store, root).await?.is_some()
            {
                return Err(WriterError::NamespaceChanged);
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(WriterError::StorageUnavailable);
            }
            tokio::time::timeout_at(
                deadline,
                crate::io::delete_all(store, batch.iter().cloned()),
            )
            .await
            .map_err(|_| WriterError::StorageUnavailable)??;
        }
        last = rest;
    }
    // A run that stopped between the unlink of an object and the sync of its
    // directory left that unlink unsynced, in a directory no listing shows: it
    // is made durable, and the directory removed, before the fence goes.
    fyrr_storage::settle_directories(config)
        .await
        .map_err(|_| WriterError::StorageUnavailable)?;
    match fyrr_storage::delete_if_match(config, DELETE_FENCE, &version).await {
        Ok(()) => Ok(()),
        Err(object_store::Error::NotFound { .. }) => fence_removed(config).await,
        Err(object_store::Error::Precondition { .. }) => fence_lost(config, store, root).await,
        Err(object_store::Error::NotSupported { .. }) => {
            Err(WriterError::ConditionalDeleteUnsupported)
        }
        Err(_) => Err(WriterError::StorageUnavailable),
    }
}

/// A deletion that finds the fence gone, which a run that stopped right after
/// it removed the fence leaves, makes that removal durable before it answers:
/// it may not have reached the namespace's directory on disk.
async fn fence_removed(config: &Config) -> Result<()> {
    fyrr_storage::sync_removed(config, DELETE_FENCE)
        .await
        .map_err(|_| WriterError::StorageUnavailable)
}

/// The identity and policy, by namespace incarnation, from which this process
/// last built an identity that changed nothing. With no envelope that adds an
/// input, a build from the same pointers gives the same identity again.
/// The namespace incarnation, the identity and policy pointers, and the digest of
/// the configuration an identity build reads.
type Unchanged = (
    (String, String),
    GenerationPointer,
    GenerationPointer,
    String,
);
static UNCHANGED: std::sync::Mutex<Vec<Unchanged>> = std::sync::Mutex::new(Vec::new());
const UNCHANGED_MAX: usize = 16;

/// What an identity build of `head` under `config` is remembered by: the
/// pointers, and the configuration it reads with a digest of each secret that
/// shapes what it writes (the hashing and encryption keys and the API keys'
/// secrets), never the secret itself: a changed reader grant, source or key
/// builds again.
pub(super) fn unchanged_key(
    config: &Config,
    head: &ServingHead,
    env: &dyn fyrr_core::config::Environment,
) -> Result<Unchanged> {
    let secret = |reference: Option<&fyrr_core::config::SecretRef>| {
        reference
            .and_then(|reference| reference.resolve(env).ok())
            .map_or_default(|secret| digest(secret.expose().as_bytes()))
    };
    let identity = &config.identity;
    let secrets = [
        secret(identity.hashing_key.as_ref()),
        secret(identity.encryption_key.as_ref()),
    ]
    .into_iter()
    .chain(identity.api_keys.iter().map(|key| secret(Some(&key.key))))
    .collect::<Vec<_>>();
    let read = serde_json::to_vec(&(identity, &config.sources, secrets))
        .map_err(|_| WriterError::ConfigurationInvalid)?;
    Ok((
        (namespace_location(config)?, head.incarnation.clone()),
        head.identity.clone(),
        head.policy.clone(),
        digest(&read),
    ))
}

/// Whether `envelopes` leave the inputs of the identity as they are: no members
/// snapshot and no container grants.
pub(super) fn keeps_inputs(envelopes: &[PreparedEnvelope]) -> bool {
    envelopes.iter().all(|envelope| match &envelope.payload {
        EnvelopePayload::Members(_) => false,
        EnvelopePayload::Permissions(p) => p.container_grants.is_empty(),
        _ => true,
    })
}

/// The identity the configuration and the inputs give, and whether the head
/// must point at a new generation of it. `epoch` is that of the lease under which
/// the objects of `envelopes` are written.
pub(super) async fn next_identity(
    config: &Config,
    store: &dyn ObjectStore,
    root: &Path,
    head: &ServingHead,
    policy: &PolicyArtifact,
    envelopes: &[PreparedEnvelope],
    epoch: u64,
) -> Result<(std::sync::Arc<IdentityArtifact>, bool)> {
    let current_identity = crate::io::identity_in(config, store, root, head).await?;
    crate::io::check_hashing_key(config, current_identity.hashing_key_mac.as_deref())?;
    let built = unchanged_key(config, head, &fyrr_core::config::ProcessEnvironment)?;
    let unchanged = || {
        UNCHANGED
            .lock()
            .map_err(|_| WriterError::RuntimeUnavailable)
    };
    // While a recovery gate is closed, every commit builds: one may clear a read.
    let closed = current_identity.closed().is_some();
    if !closed && keeps_inputs(envelopes) && unchanged()?.contains(&built) {
        return Ok((current_identity, false));
    }
    let identity_generation = head
        .identity
        .generation
        .checked_add(1)
        .ok_or(WriterError::IdentityGenerationOverflow)?;
    let configured = configured_identity(config, identity_generation)?;
    let mut next_identity = crate::membership::build(
        config,
        crate::membership::inputs(&current_identity)?,
        current_identity.recovery.as_ref(),
        policy,
        envelopes,
        configured,
        epoch,
        None,
    )
    .await?;
    // Readers withhold sources by the recovery: a change of it is theirs too.
    let identity_changed = next_identity.principals != current_identity.principals
        || next_identity.tokens != current_identity.tokens
        || next_identity.subjects != current_identity.subjects
        || next_identity.recovery != current_identity.recovery;
    if !identity_changed {
        next_identity.generation = head.identity.generation;
    }
    // Adding the key check to a 3.0 identity changes no reader's rights.
    let pointer_changed = identity_changed
        || next_identity.inputs != current_identity.inputs
        || current_identity.hashing_key_mac.is_none();
    if !pointer_changed && !closed && keeps_inputs(envelopes) {
        let mut unchanged = unchanged()?;
        unchanged.retain(|held| held.0 != built.0);
        if unchanged.len() >= UNCHANGED_MAX {
            unchanged.remove(0);
        }
        unchanged.push(built);
    }
    Ok((std::sync::Arc::new(next_identity), pointer_changed))
}

pub(super) async fn refresh_identity(
    config: &Config,
    lease: &LeaseGuard,
    store: &dyn ObjectStore,
    root: &Path,
    head: &mut ServingHead,
    policy: &PolicyArtifact,
    envelopes: &[PreparedEnvelope],
) -> Result<bool> {
    let (next_identity, pointer_changed) = next_identity(
        config,
        store,
        root,
        head,
        policy,
        envelopes,
        lease.holder().epoch,
    )
    .await?;
    if pointer_changed {
        head.identity = crate::prepare::put_generation(
            store,
            root,
            "identity",
            next_identity.generation,
            next_identity.as_ref(),
        )
        .await?;
        crate::io::bind_identity(head, &next_identity);
    }
    Ok(pointer_changed)
}

/// After the listings of a commit are applied: of each source in `listed`,
/// whose final complete listing applied every delete it derives, the listing
/// the recovery gate of the identity `head` names waits for has followed the
/// copy. The identity is built again with those entries cleared, and the head
/// names it; it opens when nothing else is pending. Nothing is read or written
/// when the head says no gate is closed, or no listing here clears.
pub(super) async fn clear_listings(
    config: &Config,
    lease: &LeaseGuard,
    store: &dyn ObjectStore,
    root: &Path,
    head: &mut ServingHead,
    policy: &PolicyArtifact,
    listed: &std::collections::BTreeSet<String>,
) -> Result<bool> {
    if !head.recovering || listed.is_empty() {
        return Ok(false);
    }
    let current = crate::io::identity_in(config, store, root, head).await?;
    let Some(gate) = current.closed() else {
        return Ok(false);
    };
    let mut recovery = gate.clone();
    let required = crate::membership::running(config);
    for source in listed {
        let entry = format!("{source}:reconcile");
        if recovery.required.contains(&entry) || required.contains(&entry) {
            recovery.cleared.insert(entry);
        }
    }
    if recovery.cleared == gate.cleared {
        return Ok(false);
    }
    let generation = head
        .identity
        .generation
        .checked_add(1)
        .ok_or(WriterError::IdentityGenerationOverflow)?;
    let next = crate::membership::build(
        config,
        crate::membership::inputs(&current)?,
        Some(&recovery),
        policy,
        &[],
        configured_identity(config, generation)?,
        lease.holder().epoch,
        None,
    )
    .await?;
    head.identity =
        crate::prepare::put_generation(store, root, "identity", generation, &next).await?;
    crate::io::bind_identity(head, &next);
    Ok(true)
}

/// Whether `config` synchronizes `source`, which is still served by the reader list
/// published while it was `fixed`.
pub(crate) fn listed(config: &Config, policy: &PolicyArtifact, source: &str) -> bool {
    policy.fixed_grants.contains_key(source)
        && config
            .sources
            .iter()
            .any(|s| s.id == source && s.permissions == fyrr_core::config::PermissionsMode::Sync)
}

/// The [`listed`] sources whose list ends in the commit of `envelopes`, which hold a
/// whole read of their permissions, each with the documents it names. Content that waits
/// behind an `open` rejection of the source may be older than that read: the list stays,
/// and the next read is whole again.
pub(super) fn ended_lists(
    config: &Config,
    policy: &PolicyArtifact,
    envelopes: &[PreparedEnvelope],
    open: &[String],
) -> BTreeMap<String, BTreeSet<String>> {
    if !(config.sources.iter()).any(|source| listed(config, policy, &source.id)) {
        return BTreeMap::new();
    }
    let blocked = blocked_sources(open, policy);
    let mut ended = crate::membership::whole_permission_reads(envelopes);
    ended.retain(|source, _| listed(config, policy, source) && !blocked.contains(source));
    ended
}

/// The configured policy, when it differs from the one published. A source that
/// `config` does not hold as `fixed` keeps the reader list published for it: its
/// rows state only the readers they were indexed with. The list goes when the
/// source is retired, or with those of `ended` ([`ended_lists`]).
pub(super) fn configured_policy(
    config: &Config,
    current_policy: &PolicyArtifact,
    ended: &BTreeMap<String, BTreeSet<String>>,
) -> Result<Option<PolicyArtifact>> {
    let mut source_grants = fixed_grants(config)?;
    for (source, readers) in &current_policy.fixed_grants {
        if !current_policy.retired_sources.contains_key(source) && !ended.contains_key(source) {
            let kept = source_grants.entry(source.clone());
            kept.or_insert_with(|| readers.clone());
        }
    }
    if current_policy.fixed_grants == source_grants {
        return Ok(None);
    }
    let mut policy = current_policy.clone();
    policy.fixed_grants = source_grants;
    Ok(Some(policy))
}

pub(super) async fn refresh_policy(
    config: &Config,
    store: &dyn ObjectStore,
    root: &Path,
    head: &mut ServingHead,
    current_policy: &PolicyArtifact,
    envelopes: &[PreparedEnvelope],
    ended: &BTreeMap<String, BTreeSet<String>>,
) -> Result<(bool, bool)> {
    let acl_changed = envelopes
        .iter()
        .any(|e| matches!(&e.payload,EnvelopePayload::Permissions(p) if !p.documents.is_empty()));
    let policy_changed = if let Some(mut policy) = configured_policy(config, current_policy, ended)?
    {
        policy.generation = head
            .policy
            .generation
            .checked_add(1)
            .ok_or(WriterError::PolicyGenerationOverflow)?;
        head.policy =
            crate::prepare::put_generation(store, root, "policy", policy.generation, &policy)
                .await?;
        true
    } else {
        false
    };
    Ok((policy_changed, acl_changed))
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    pub(crate) use super::create_in;

    /// `store`, in which `late` appears once a deletion found the prefix `ns` empty but for its
    /// fence, while it waits to list it again: as a late sidecar could. The state ends at 3 when
    /// `late` was written after that, and a listing of `ns` found it.
    fn late_after_settled(
        store: Arc<dyn ObjectStore>,
        ns: &Path,
        late: Path,
    ) -> (Arc<dyn ObjectStore>, Arc<std::sync::atomic::AtomicU8>) {
        use std::sync::atomic::{AtomicU8, Ordering};
        // 0: not yet settled; 1: `ns` listed with only its fence; 2: `late` written; 3: `late`
        // listed. Each step follows the one before.
        let state = Arc::new(AtomicU8::new(0));
        let appeared = state.clone();
        let fence = ns.clone().join(DELETE_FENCE);
        let ns = ns.clone();
        let hooked = fyrr_storage::hooked::Hooked::new(store).on_list(move |inner, prefix| {
            let (state, fence, late, ns) = (state.clone(), fence.clone(), late.clone(), ns.clone());
            async move {
                if state
                    .compare_exchange(1, 2, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok()
                {
                    inner.put(&late, "x".into()).await?;
                }
                let listed: Vec<_> = inner.list(prefix.as_ref()).try_collect().await?;
                if prefix.as_ref() == Some(&ns) {
                    let step = match listed.as_slice() {
                        [only] if only.location == fence => (0, 1),
                        _ if listed.iter().any(|object| object.location == late) => (2, 3),
                        _ => (u8::MAX, u8::MAX),
                    };
                    let _ =
                        state.compare_exchange(step.0, step.1, Ordering::AcqRel, Ordering::Acquire);
                }
                Ok(listed)
            }
        });
        (Arc::new(hooked), appeared)
    }

    /// A copy of every object of the namespace at `ns`, as an export is.
    fn export_of(root: &std::path::Path, ns: &str) -> std::path::PathBuf {
        let from = root.join("namespaces").join(ns);
        let to = root.with_extension("export");
        let mut pending = vec![from.clone()];
        while let Some(directory) = pending.pop() {
            for entry in std::fs::read_dir(directory).unwrap() {
                let path = entry.unwrap().path();
                let copy = to.join(path.strip_prefix(&from).unwrap());
                if path.is_dir() {
                    pending.push(path);
                } else {
                    std::fs::create_dir_all(copy.parent().unwrap()).unwrap();
                    std::fs::copy(&path, copy).unwrap();
                }
            }
        }
        to
    }

    /// A sidecar under `ns`, of the sidecars' grammar.
    fn a_sidecar(ns: &Path, seed: &[u8]) -> Path {
        let key = fyrr_core::pages::sidecar_key("data/a.lance", &fyrr_core::pages::digest(seed));
        Path::from(format!("{ns}/{}", key.unwrap()))
    }

    /// A deletion with an export removes the sidecars no export lists: one
    /// written before the export was taken, and one that lands after the
    /// prefix was found empty. A deletion stopped after its head went, a
    /// sidecar landing since, runs again with the same export.
    #[tokio::test(start_paused = true)]
    async fn an_export_delete_removes_unlisted_and_late_sidecars() {
        let _serial = crate::sidecars::tests::SERIAL.lock().await;
        for case in ["before", "settled", "interrupted"] {
            let (config, root) = crate::lease::tests::created("export-sidecars").await;
            let (store, ns) = namespace_store(&config).unwrap();
            let export = export_of(&root, &config.namespace.name);
            let mut late = None;
            let deleting = match case {
                "before" => {
                    store.put(&a_sidecar(&ns, b"1"), "x".into()).await.unwrap();
                    store.clone()
                }
                "settled" => {
                    let (hooked, appeared) =
                        late_after_settled(store.clone(), &ns, a_sidecar(&ns, b"2"));
                    late = Some(appeared);
                    hooked
                }
                _ => {
                    unpublish(&config, store.clone(), &ns, Some(&export))
                        .await
                        .unwrap();
                    store.put(&a_sidecar(&ns, b"3"), "x".into()).await.unwrap();
                    store.clone()
                }
            };
            delete_in(&config, deleting, &ns, Some(&export), None)
                .await
                .unwrap();
            if let Some(late) = late {
                assert_eq!(
                    late.load(std::sync::atomic::Ordering::Acquire),
                    3,
                    "no sidecar written after the prefix settled and listed again"
                );
            }
            let left: Vec<_> = store.list(Some(&ns)).try_collect().await.unwrap();
            assert!(left.is_empty(), "{case}: {left:?}");
            let _ = std::fs::remove_dir_all(root);
            std::fs::remove_dir_all(export).unwrap();
        }

        // Orphaned `.conditional-delete-probe-<pid>-<nanos>-<seq>` markers:
        // fresh probes are protected (`NamespaceDeleting`), stale probes (> 2 * ttl)
        // are ignored by export verification and cleaned up by `purge` and `create_in`,
        // while non-matching foreign objects still fail with `ExportInvalid`.
        let (config, root) = crate::lease::tests::created("export-stale-probe").await;
        let (store, ns) = namespace_store(&config).unwrap();
        let export = export_of(&root, &config.namespace.name);
        let probe_rel = ".conditional-delete-probe-42-1000-0";
        let probe_path = ns.clone().join(probe_rel);
        store.put(&probe_path, "probe".into()).await.unwrap();
        assert_eq!(
            delete_in(&config, store.clone(), &ns, Some(&export), None)
                .await
                .unwrap_err(),
            WriterError::NamespaceDeleting,
            "fresh probe must be protected, not treated as ExportInvalid"
        );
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
        // A non-matching name with the prefix must still fail export verification.
        let bogus = ns.clone().join(".conditional-delete-probe-not-valid");
        store.put(&bogus, "bogus".into()).await.unwrap();
        assert_eq!(
            delete_in(&config, store.clone(), &ns, Some(&export), None)
                .await
                .unwrap_err(),
            WriterError::ExportInvalid
        );
        store.delete(&bogus).await.unwrap();
        delete_in(&config, store.clone(), &ns, Some(&export), None)
            .await
            .unwrap();
        let left: Vec<_> = store.list(Some(&ns)).try_collect().await.unwrap();
        assert!(left.is_empty(), "stale probe must be purged: {left:?}");

        // Stale probe left alone in an empty prefix does not block `create_in`,
        // whereas a fresh probe still refuses creation.
        store.put(&probe_path, "probe".into()).await.unwrap();
        assert_eq!(
            create_in(&config, store.as_ref(), &ns, config.namespace_settings())
                .await
                .unwrap_err(),
            WriterError::NamespaceDeleting
        );
        std::fs::OpenOptions::new()
            .write(true)
            .open(&probe_disk)
            .unwrap()
            .set_modified(std::time::SystemTime::from(
                fyrr_core::clock::now() - chrono::Duration::seconds(180),
            ))
            .unwrap();
        create_in(&config, store.as_ref(), &ns, config.namespace_settings())
            .await
            .unwrap();
        assert!(store.head(&probe_path).await.is_err());
        let _ = std::fs::remove_dir_all(root);
        std::fs::remove_dir_all(export).unwrap();
    }

    /// An export whose copy of an object differs from it in its last byte, or in
    /// its size, is refused; the exact copy is verified. The object spans many
    /// chunks of a read.
    #[tokio::test]
    async fn an_export_that_differs_in_one_byte_or_its_size_is_refused() {
        let _serial = crate::sidecars::tests::SERIAL.lock().await;
        let (config, root) = crate::lease::tests::created("export-bytes").await;
        let (store, ns) = namespace_store(&config).unwrap();
        let bytes: Vec<u8> = (0..300_000_u32).map(|i| (i % 251) as u8).collect();
        let object = ns.clone().join("data").join("large.bin");
        store.put(&object, bytes.clone().into()).await.unwrap();
        let export = export_of(&root, &config.namespace.name);
        let verified = verify_export(store.as_ref(), &ns, None, &export).await;
        assert!(verified.unwrap().contains(&object));
        let mut last = bytes.clone();
        *last.last_mut().unwrap() ^= 1;
        for (case, copy) in [
            ("last byte", last),
            ("shorter", bytes[1..].to_vec()),
            ("longer", [&bytes[..], b"x"].concat()),
        ] {
            std::fs::write(export.join("data/large.bin"), copy).unwrap();
            let refused = verify_export(store.as_ref(), &ns, None, &export).await;
            assert!(matches!(refused, Err(WriterError::ExportInvalid)), "{case}");
        }
        // A directory in place of the copy is refused before the object is read,
        // even where its size is the object's.
        let copy = export.join("data/large.bin");
        std::fs::remove_file(&copy).unwrap();
        std::fs::create_dir(&copy).unwrap();
        let size = std::fs::metadata(&copy).unwrap().len();
        store
            .put(&object, vec![0_u8; size as usize].into())
            .await
            .unwrap();
        let reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let hooked = fyrr_storage::hooked::Hooked::new(store.clone()).on_get({
            let (reads, object) = (reads.clone(), object.clone());
            move |inner, location, options| {
                if location == object {
                    reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                }
                async move { inner.get_opts(&location, options).await }
            }
        });
        let refused = verify_export(&hooked, &ns, None, &export).await;
        assert!(
            matches!(refused, Err(WriterError::ExportInvalid)),
            "directory"
        );
        assert_eq!(reads.load(std::sync::atomic::Ordering::SeqCst), 0);
        std::fs::remove_dir_all(root).unwrap();
        std::fs::remove_dir_all(export).unwrap();
    }

    /// A deletion reads its fence before every `CONCURRENCY` deletes: as many
    /// as it may send after another run has taken the name.
    #[tokio::test(start_paused = true)]
    async fn a_deletion_checks_its_fence_before_every_eight_deletes() {
        let _serial = crate::sidecars::tests::SERIAL.lock().await;
        let (config, root) = crate::lease::tests::local_config("purge-fence");
        let (inner, ns) = namespace_store(&config).unwrap();
        let fence = ns.clone().join(DELETE_FENCE);
        let body = serde_json::json!({
            "version": 1, "namespace": "purge-fence", "incarnation": "",
            "holder": format!("holder-{}", "0".repeat(32)), "epoch": 1,
        });
        inner
            .put(&fence, serde_json::to_vec(&body).unwrap().into())
            .await
            .unwrap();
        for i in 0..30 {
            let key = ns.clone().join(format!("data/{i}.bin"));
            inner.put(&key, "x".into()).await.unwrap();
        }
        let calls = Arc::new(std::sync::Mutex::new(Vec::new()));
        let store = fyrr_storage::hooked::Hooked::new(inner.clone())
            .on_get({
                let (calls, fence) = (calls.clone(), fence.clone());
                move |inner, location, options| {
                    if location == fence {
                        calls.lock().unwrap().push("fence");
                    }
                    async move { inner.get_opts(&location, options).await }
                }
            })
            .on_delete({
                let calls = calls.clone();
                move |inner, location| {
                    calls.lock().unwrap().push("delete");
                    async move { inner.delete(&location).await.map(|()| location) }
                }
            });
        let held = held_fence(&config, inner.as_ref(), &ns, None).await;
        purge(&config, &store, &ns, None, held).await.unwrap();
        let calls = calls.lock().unwrap().clone();
        let runs: Vec<_> = calls
            .split(|call| *call == "fence")
            .map(<[_]>::len)
            .collect();
        assert_eq!(runs.iter().sum::<usize>(), 30, "{calls:?}");
        assert_eq!(
            runs.iter().max(),
            Some(&crate::io::CONCURRENCY),
            "{calls:?}"
        );
        let left: Vec<_> = inner.list(Some(&ns)).try_collect().await.unwrap();
        assert!(left.is_empty(), "{left:?}");
        std::fs::remove_dir_all(root).unwrap();
    }

    /// Reads a test-planted deletion fence as a `HeldFence` for direct `purge` tests.
    async fn held_fence(
        config: &Config,
        store: &dyn ObjectStore,
        ns: &Path,
        fenced_at: Option<tokio::time::Instant>,
    ) -> HeldFence {
        let (record, version) = deletion_fence(config, store, ns).await.unwrap().unwrap();
        HeldFence {
            record,
            version,
            fenced_at: fenced_at.unwrap_or_else(tokio::time::Instant::now),
        }
    }

    /// A fence of a deletion whose head went, and `count` objects beside it.
    async fn fenced_debris(store: &dyn ObjectStore, ns: &Path, name: &str, count: usize) {
        let body = serde_json::json!({
            "version": 1, "namespace": name, "incarnation": "f".repeat(32),
            "holder": format!("holder-{}", "0".repeat(32)), "epoch": 1,
        });
        store
            .put(
                &ns.clone().join(DELETE_FENCE),
                serde_json::to_vec(&body).unwrap().into(),
            )
            .await
            .unwrap();
        for i in 0..count {
            let key = ns.clone().join(format!("data/{i}.bin"));
            store.put(&key, "x".into()).await.unwrap();
        }
    }

    /// A deletion that stalls between its fence check and its batch, while a
    /// second one finishes and the name is used again, sends no batch: the
    /// object the new namespace stores under an old key stays.
    #[tokio::test(start_paused = true)]
    async fn a_stalled_batch_is_not_sent_once_the_name_is_used_again() {
        let _serial = crate::sidecars::tests::SERIAL.lock().await;
        let (config, root) = crate::lease::tests::local_config("purge-stall");
        let (inner, ns) = namespace_store(&config).unwrap();
        fenced_debris(inner.as_ref(), &ns, "purge-stall", 3).await;
        let fence = ns.clone().join(DELETE_FENCE);
        let reused = ns.clone().join("data/0.bin");
        let reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let store = fyrr_storage::hooked::Hooked::new(inner.clone()).on_get({
            let (config, ns, reused) = (config.clone(), ns.clone(), reused.clone());
            move |inner, location, options| {
                let (config, ns, reused) = (config.clone(), ns.clone(), reused.clone());
                let read = (location == fence)
                    .then(|| reads.fetch_add(1, std::sync::atomic::Ordering::AcqRel));
                async move {
                    let answer = inner.get_opts(&location, options).await;
                    // The second read is the check before the first batch.
                    if read == Some(1) {
                        let name = config.namespace.name.clone();
                        let second = delete_in(&config, inner.clone(), &ns, None, Some(&name))
                            .await
                            .unwrap();
                        assert_eq!(second["deleted"], true);
                        inner.put(&reused, "new".into()).await.unwrap();
                    }
                    answer
                }
            }
        });
        let held = held_fence(&config, inner.as_ref(), &ns, None).await;
        assert_eq!(
            purge(&config, &store, &ns, None, held).await.unwrap_err(),
            WriterError::StorageUnavailable
        );
        let kept = inner.get(&reused).await.unwrap().bytes().await.unwrap();
        assert_eq!(kept.as_ref(), b"new");
        std::fs::remove_dir_all(root).unwrap();
    }

    /// A deletion that finds the fence of another takes it over: the first
    /// run stops at its next check with nothing more removed, and says that
    /// the name is still being deleted.
    #[tokio::test(start_paused = true)]
    async fn a_second_deletion_takes_the_fence_from_the_first() {
        let _serial = crate::sidecars::tests::SERIAL.lock().await;
        let (config, root) = crate::lease::tests::local_config("purge-takeover");
        let (inner, ns) = namespace_store(&config).unwrap();
        fenced_debris(inner.as_ref(), &ns, "purge-takeover", 3).await;
        let taken = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let store = fyrr_storage::hooked::Hooked::new(inner.clone()).on_list({
            let (config, ns) = (config.clone(), ns.clone());
            move |inner, prefix| {
                let (config, ns) = (config.clone(), ns.clone());
                let first = !taken.swap(true, std::sync::atomic::Ordering::AcqRel);
                async move {
                    if first {
                        let (fence, version) = deletion_fence(&config, inner.as_ref(), &ns)
                            .await
                            .unwrap()
                            .unwrap();
                        take_over(inner.as_ref(), &ns, fence, version)
                            .await
                            .unwrap();
                    }
                    inner.list(prefix.as_ref()).try_collect().await
                }
            }
        });
        let held = held_fence(&config, inner.as_ref(), &ns, None).await;
        assert_eq!(
            purge(&config, &store, &ns, None, held).await.unwrap_err(),
            WriterError::NamespaceDeleting
        );
        let left: Vec<_> = inner.list(Some(&ns)).try_collect().await.unwrap();
        assert_eq!(left.len(), 4, "{left:?}");
        // The run that took the fence finishes the deletion.
        let name = config.namespace.name.clone();
        let second = delete_in(&config, inner.clone(), &ns, None, Some(&name)).await;
        assert_eq!(second.unwrap()["deleted"], true);
        let left: Vec<_> = inner.list(Some(&ns)).try_collect().await.unwrap();
        assert!(left.is_empty(), "{left:?}");
        std::fs::remove_dir_all(root).unwrap();

        // P0: A takeover between Run 1 writing its fence and Run 1 entering
        // `purge` (here during `verify_export`) must NOT be adopted by Run 1;
        // Run 1 must stop with `NamespaceDeleting` instead of sharing Run 2's
        // fence version and deleting objects alongside it.
        let (config, root) = crate::lease::tests::local_config("purge-adopt");
        let (inner, ns) = namespace_store(&config).unwrap();
        fenced_debris(inner.as_ref(), &ns, "purge-adopt", 1).await;
        let data_key = ns.clone().join("data/0.bin");
        let export = export_of(&root, &config.namespace.name);
        let took = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let store = Arc::new(fyrr_storage::hooked::Hooked::new(inner.clone()).on_get({
            let (config, inner, ns, data_key, took) = (
                config.clone(),
                inner.clone(),
                ns.clone(),
                data_key.clone(),
                took.clone(),
            );
            move |store, location, options| {
                let (config, inner, ns, data_key, took) = (
                    config.clone(),
                    inner.clone(),
                    ns.clone(),
                    data_key.clone(),
                    took.clone(),
                );
                async move {
                    let result = store.get_opts(&location, options).await;
                    // While Run 1 is streaming `data/0.bin` in `verify_export`
                    // (after taking over the fence, before entering `purge`),
                    // Run 2 takes over the fence.
                    if location == data_key && !took.swap(true, std::sync::atomic::Ordering::AcqRel)
                    {
                        let (fence, version) = deletion_fence(&config, inner.as_ref(), &ns)
                            .await
                            .unwrap()
                            .unwrap();
                        take_over(inner.as_ref(), &ns, fence, version)
                            .await
                            .unwrap();
                    }
                    result
                }
            }
        }));
        assert_eq!(
            delete_in(&config, store, &ns, Some(&export), None)
                .await
                .unwrap_err(),
            WriterError::NamespaceDeleting,
            "Run 1 must not adopt a fence replaced before purge"
        );
        assert!(
            inner.head(&data_key).await.is_ok(),
            "Run 1 must not delete objects after losing its fence before purge"
        );
        std::fs::remove_dir_all(export).unwrap();
        std::fs::remove_dir_all(root).unwrap();

        // P1: A stalled `delete_in` that saw `head.json` absent must not hijack a
        // recreated namespace's live `unpublish` source fence via `take_over`.
        let (mut config, root) = crate::lease::tests::local_config("purge-hijack");
        config.identity.hashing_key = Some(fyrr_core::config::SecretRef { env: "PATH".into() });
        let (inner, ns) = namespace_store(&config).unwrap();
        fenced_debris(inner.as_ref(), &ns, "purge-hijack", 1).await;
        let head_path = ns.clone().join("head.json");
        let hijacked = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let live_lease: Arc<tokio::sync::Mutex<Option<Arc<LeaseGuard>>>> =
            Arc::new(tokio::sync::Mutex::new(None));
        let store = Arc::new(fyrr_storage::hooked::Hooked::new(inner.clone()).on_get({
            let (config, inner, ns, head_path, hijacked, live_lease) = (
                config.clone(),
                inner.clone(),
                ns.clone(),
                head_path.clone(),
                hijacked.clone(),
                live_lease.clone(),
            );
            move |store, location, options| {
                let (config, inner, ns, head_path, hijacked, live_lease) = (
                    config.clone(),
                    inner.clone(),
                    ns.clone(),
                    head_path.clone(),
                    hijacked.clone(),
                    live_lease.clone(),
                );
                async move {
                    let answer = store.get_opts(&location, options).await;
                    // After Run 2 observed `v1` and `head.json` absent (right
                    // before `take_over`), Run 1 finishes, `I2` is created, and
                    // Run 3 enters `unpublish` (live head + live source fence).
                    if location == head_path
                        && !hijacked.swap(true, std::sync::atomic::Ordering::AcqRel)
                    {
                        let name = config.namespace.name.clone();
                        delete_in(&config, inner.clone(), &ns, None, Some(&name))
                            .await
                            .unwrap();
                        create_in(&config, inner.as_ref(), &ns, config.namespace_settings())
                            .await
                            .unwrap();
                        let lease = LeaseGuard::acquire(&config).await.unwrap();
                        fence_sources(&config, inner.as_ref(), &ns, &lease)
                            .await
                            .unwrap();
                        *live_lease.lock().await = Some(lease);
                    }
                    answer
                }
            }
        }));
        let name = config.namespace.name.clone();
        assert_eq!(
            delete_in(&config, store, &ns, None, Some(&name))
                .await
                .unwrap_err(),
            WriterError::NamespaceDeleting,
            "stalled delete_in must not overwrite a recreated namespace's live source fence"
        );
        assert_eq!(
            sources_allowed(&config, inner.as_ref(), &ns)
                .await
                .unwrap_err(),
            WriterError::SyncBusy,
            "live unpublish source fence on recreated namespace must remain intact"
        );
        if let Some(lease) = live_lease.lock().await.take() {
            lease.release().await.unwrap();
        }
        std::fs::remove_dir_all(root).unwrap();

        // P1: A stalled `fence_sources` whose lease was superseded in storage
        // must fail with `LeaseLost` instead of overwriting the newer holder's
        // live source fence via CAS.
        let (config, root) = crate::lease::tests::created("fence-sources-stale").await;
        let (inner, ns) = namespace_store(&config).unwrap();
        let stale_lease = LeaseGuard::acquire(&config).await.unwrap();
        let fence_path = ns.clone().join(DELETE_FENCE);
        let replaced = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let newer_lease: Arc<tokio::sync::Mutex<Option<Arc<LeaseGuard>>>> =
            Arc::new(tokio::sync::Mutex::new(None));
        let store = fyrr_storage::hooked::Hooked::new(inner.clone()).on_get({
            let (config, inner, ns, fence_path, replaced, newer_lease) = (
                config.clone(),
                inner.clone(),
                ns.clone(),
                fence_path.clone(),
                replaced.clone(),
                newer_lease.clone(),
            );
            move |store, location, options| {
                let (config, inner, ns, fence_path, replaced, newer_lease) = (
                    config.clone(),
                    inner.clone(),
                    ns.clone(),
                    fence_path.clone(),
                    replaced.clone(),
                    newer_lease.clone(),
                );
                async move {
                    // Right before stale_lease reads `deletion_fence`, a newer
                    // holder takes over the lease in storage and writes its fence.
                    if location == fence_path
                        && !replaced.swap(true, std::sync::atomic::Ordering::AcqRel)
                    {
                        let head_path = ns.clone().join("head.json");
                        let raw = inner.get(&head_path).await.unwrap().bytes().await.unwrap();
                        let mut head: ServingHead = fyrr_core::parse_contract(&raw).unwrap();
                        head.lease.as_mut().unwrap().expires_at =
                            fyrr_core::clock::now() - chrono::Duration::seconds(1);
                        inner
                            .put(&head_path, write_contract(&head).into())
                            .await
                            .unwrap();
                        let fresh = LeaseGuard::acquire(&config).await.unwrap();
                        fence_sources(&config, inner.as_ref(), &ns, &fresh)
                            .await
                            .unwrap();
                        *newer_lease.lock().await = Some(fresh);
                    }
                    store.get_opts(&location, options).await
                }
            }
        });
        assert_eq!(
            fence_sources(&config, &store, &ns, &stale_lease)
                .await
                .unwrap_err(),
            WriterError::LeaseLost,
            "superseded lease must not overwrite newer holder's live fence"
        );
        assert_eq!(
            sources_allowed(&config, inner.as_ref(), &ns)
                .await
                .unwrap_err(),
            WriterError::SyncBusy,
            "newer holder's live source fence must remain intact"
        );
        if let Some(lease) = newer_lease.lock().await.take() {
            lease.release().await.unwrap();
        }
        std::fs::remove_dir_all(root).unwrap();

        // A live lease holder of a recreated incarnation can replace a stray
        // fence left behind by an earlier incarnation once `held_in_storage`
        // proves it holds the live head, so deletion is never wedged.
        let (config, root) = crate::lease::tests::created("fence-stray-incarnation").await;
        let (inner, ns) = namespace_store(&config).unwrap();
        let stray = DeleteFence {
            version: 1,
            namespace: config.namespace.name.clone(),
            incarnation: "e".repeat(32),
            holder: fence_holder().unwrap(),
            epoch: 99,
        };
        inner
            .put(
                &ns.clone().join(DELETE_FENCE),
                serde_json::to_vec(&stray).unwrap().into(),
            )
            .await
            .unwrap();
        let name = config.namespace.name.clone();
        let deleted = delete_in(&config, inner.clone(), &ns, None, Some(&name))
            .await
            .unwrap();
        assert_eq!(deleted["deleted"], true);
        let left: Vec<_> = inner.list(Some(&ns)).try_collect().await.unwrap();
        assert!(left.is_empty(), "{left:?}");
        std::fs::remove_dir_all(root).unwrap();
    }

    /// A listing that holds a head is another creation's: a creation removes
    /// nothing from it, sidecars included.
    #[tokio::test]
    async fn a_creation_removes_nothing_beside_a_head() {
        let (config, root) = crate::lease::tests::local_config("debris-head");
        let (store, ns) = namespace_store(&config).unwrap();
        let sidecar =
            fyrr_core::pages::sidecar_key("data/a", &fyrr_core::pages::digest(b"")).unwrap();
        let sidecar = Path::from(format!("{ns}/{sidecar}"));
        store.put(&sidecar, "x".into()).await.unwrap();
        let own = [ns.clone().join("head.json")];
        assert_eq!(
            clear_to_create(store.as_ref(), &ns, &own).await.unwrap(),
            ClearToCreate::Sidecars(vec![sidecar])
        );
        store.put(&own[0], "{}".into()).await.unwrap();
        // Even non-`own`, non-sidecar objects beside a live head must not be
        // treated as `NamespaceDeleting`, so idempotent concurrent creates route
        // directly to `repeat_create` without writing orphan artifacts.
        store
            .put(
                &Path::from(format!("{ns}/dataset.lance/data/a.lance")),
                "x".into(),
            )
            .await
            .unwrap();
        assert_eq!(
            clear_to_create(store.as_ref(), &ns, &own).await.unwrap(),
            ClearToCreate::HeadExists
        );
        std::fs::remove_dir_all(root).unwrap();
    }

    /// A debris deletion must re-check `head.json` after fencing so a
    /// concurrently created namespace goes through `unpublish` instead of
    /// skipping it, and `purge` must never delete a live `head.json`.
    #[tokio::test(start_paused = true)]
    async fn debris_delete_and_purge_refuse_a_live_head() {
        let _serial = crate::sidecars::tests::SERIAL.lock().await;
        // 1. Concurrent `create` publishes `head.json` right as `fence_debris` writes the fence.
        let (mut config, root) = crate::lease::tests::local_config("debris-race");
        config.identity.hashing_key = Some(fyrr_core::config::SecretRef { env: "PATH".into() });
        let (store, ns) = namespace_store(&config).unwrap();
        store
            .put(&Path::from(format!("{ns}/data/debris.bin")), "old".into())
            .await
            .unwrap();
        let fence_path = ns.clone().join(DELETE_FENCE);
        let injected = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let bound_fence = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let hooked = fyrr_storage::hooked::Hooked::new(store.clone()).on_put({
            let (config, ns, fence_path, injected, bound_fence) = (
                config.clone(),
                ns.clone(),
                fence_path.clone(),
                injected.clone(),
                bound_fence.clone(),
            );
            move |inner, location, payload, options| {
                let (config, ns, fence_path, injected, bound_fence) = (
                    config.clone(),
                    ns.clone(),
                    fence_path.clone(),
                    injected.clone(),
                    bound_fence.clone(),
                );
                async move {
                    if location == fence_path && injected.load(std::sync::atomic::Ordering::Acquire)
                    {
                        let raw: Vec<u8> =
                            payload.iter().flat_map(|b| b.as_ref()).copied().collect();
                        if let Ok(fence) = serde_json::from_slice::<DeleteFence>(&raw)
                            && !fence.incarnation.is_empty()
                        {
                            bound_fence.store(true, std::sync::atomic::Ordering::Release);
                        }
                    }
                    let result = inner.put_opts(&location, payload, options).await?;
                    if location == fence_path
                        && !injected.swap(true, std::sync::atomic::Ordering::AcqRel)
                    {
                        let identity = configured_identity(&config, 1).unwrap();
                        let policy = PolicyArtifact {
                            fixed_grants: fixed_grants(&config).unwrap(),
                            row_acl_sequence: None,
                            retired_sources: Default::default(),
                            hidden_documents: Default::default(),
                            hidden_rows: None,
                            read_only: false,
                            schema_version: <PolicyArtifact as fyrr_core::Contract>::VERSION,
                            namespace: config.namespace.name.clone(),
                            generation: 1,
                            settings: config.namespace_settings(),
                        };
                        let head = new_head(&config, inner.as_ref(), &ns, &identity, &policy)
                            .await
                            .unwrap();
                        put_immutable(inner.as_ref(), &ns.clone().join("head.json"), &head)
                            .await
                            .unwrap();
                    }
                    Ok(result)
                }
            }
        });
        let confirm = config.namespace.name.clone();
        let res = delete_in(&config, Arc::new(hooked), &ns, None, Some(&confirm))
            .await
            .unwrap();
        assert_eq!(res["deleted"], true);
        assert!(
            bound_fence.load(std::sync::atomic::Ordering::Acquire),
            "delete_in must run unpublish and bind the fence when a live head appears after fence_debris"
        );
        std::fs::remove_dir_all(root).unwrap();

        // 2. `purge` itself refuses to delete a live head under a debris fence,
        // mismatched fence (`NamespaceChanged`), or same-incarnation active-lease fence (`NamespaceDeleting`).
        let (config, root) = crate::lease::tests::created("purge-live-head").await;
        let (store, ns) = namespace_store(&config).unwrap();
        let lease = LeaseGuard::acquire(&config).await.unwrap();
        let live_head = lease.head().await.unwrap();
        let live_lease = live_head.lease.as_ref().unwrap().clone();
        let live_data = Path::from(format!("{ns}/data/live.bin"));
        store.put(&live_data, "live".into()).await.unwrap();
        for (incarnation, holder, epoch, expected) in [
            (
                "",
                format!("holder-{}", "0".repeat(32)),
                0_u64,
                WriterError::NamespaceChanged,
            ),
            (
                &"f".repeat(32),
                format!("holder-{}", "0".repeat(32)),
                1_u64,
                WriterError::NamespaceChanged,
            ),
            (
                live_head.incarnation.as_str(),
                live_lease.holder.clone(),
                live_lease.epoch,
                WriterError::NamespaceDeleting,
            ),
        ] {
            let fence = serde_json::json!({
                "version": 1, "namespace": config.namespace.name, "incarnation": incarnation,
                "holder": holder, "epoch": epoch,
            });
            store
                .put(
                    &ns.clone().join(DELETE_FENCE),
                    serde_json::to_vec(&fence).unwrap().into(),
                )
                .await
                .unwrap();
            let held = held_fence(&config, store.as_ref(), &ns, None).await;
            assert_eq!(
                purge(&config, store.as_ref(), &ns, None, held)
                    .await
                    .unwrap_err(),
                expected
            );
            assert!(
                fyrr_storage::head_in(store.as_ref(), &ns)
                    .await
                    .unwrap()
                    .is_some()
            );
            assert!(store.head(&live_data).await.is_ok());
        }
        lease.release().await.unwrap();

        // 3. If `head.json` appears AFTER `purge`'s listing under a debris fence,
        // the per-batch head check stops deletion before any object is removed.
        let head_path = ns.clone().join("head.json");
        let saved_head = store.get(&head_path).await.unwrap().bytes().await.unwrap();
        store.delete(&head_path).await.unwrap();
        let fence = serde_json::json!({
            "version": 1, "namespace": config.namespace.name, "incarnation": "",
            "holder": format!("holder-{}", "0".repeat(32)), "epoch": 0_u64,
        });
        let fence_path = ns.clone().join(DELETE_FENCE);
        store
            .put(&fence_path, serde_json::to_vec(&fence).unwrap().into())
            .await
            .unwrap();
        let fence_reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let racing = fyrr_storage::hooked::Hooked::new(store.clone()).on_get({
            let (fence_reads, head_path, fence_path, saved_head) = (
                fence_reads.clone(),
                head_path.clone(),
                fence_path.clone(),
                saved_head,
            );
            move |inner, location, options| {
                let (fence_reads, head_path, fence_path, saved_head) = (
                    fence_reads.clone(),
                    head_path.clone(),
                    fence_path.clone(),
                    saved_head.clone(),
                );
                async move {
                    let result = inner.get_opts(&location, options).await;
                    // 1st GET: loop-head `fence_held` (before `store.list`);
                    // 2nd GET: per-batch `fence_held` (after `store.list`, right
                    // before `delete_all`).
                    if location == fence_path
                        && fence_reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1 == 2
                    {
                        let _ = inner.put(&head_path, saved_head.into()).await;
                    }
                    result
                }
            }
        });
        let held = held_fence(&config, store.as_ref(), &ns, None).await;
        assert_eq!(
            purge(&config, &racing, &ns, None, held).await.unwrap_err(),
            WriterError::NamespaceChanged
        );
        assert!(store.head(&live_data).await.is_ok());
        std::fs::remove_dir_all(root).unwrap();

        // 4. A stalled `create_new` must abort instead of publishing `head.json`
        // once half a `lease_ttl` has elapsed since its final clear listing
        // (both when a write stalls past the deadline and when `new_head`
        // completes right at/past the deadline before `put_immutable`).
        for advance_in_place in [false, true] {
            let (mut config, root) = crate::lease::tests::local_config("create-deadline");
            config.identity.hashing_key = Some(fyrr_core::config::SecretRef { env: "PATH".into() });
            let mem: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
            let ns = Path::from(format!("namespaces/{}", config.namespace.name));
            let stalled = fyrr_storage::hooked::Hooked::new(mem.clone()).on_put(
                move |inner, location, payload, options| async move {
                    if location.as_ref().contains("/policy/") {
                        let half = fyrr_storage::lease_ttl() / 2;
                        if advance_in_place {
                            let res = inner.put_opts(&location, payload, options).await?;
                            tokio::time::advance(half).await;
                            return Ok(res);
                        }
                        tokio::time::sleep(half + std::time::Duration::from_secs(1)).await;
                    }
                    inner.put_opts(&location, payload, options).await
                },
            );
            assert_eq!(
                create_in(&config, &stalled, &ns, config.namespace_settings())
                    .await
                    .unwrap_err(),
                WriterError::StorageUnavailable,
                "advance_in_place={advance_in_place}"
            );
            assert!(
                mem.head(&ns.clone().join("head.json")).await.is_err(),
                "stalled create_new must not publish head.json (advance_in_place={advance_in_place})"
            );
            let _ = std::fs::remove_dir_all(root);
        }

        // 5. `purge` must wait monotonically for `lease_ttl` regardless of
        // remote `last_modified` clock skew (neither skipping the wait under
        // forward client skew nor sleeping past `lease_ttl` under backward skew).
        let ttl = fyrr_storage::lease_ttl();
        for skew_secs in [-600_i64, 600_i64] {
            let (config, root) =
                crate::lease::tests::local_config(&format!("purge-skew-{skew_secs}"));
            let (store, ns) = namespace_store(&config).unwrap();
            let fence_path = ns.clone().join(DELETE_FENCE);
            let fence = DeleteFence {
                version: 1,
                namespace: config.namespace.name.clone(),
                incarnation: String::new(),
                holder: format!("holder-{}", "5".repeat(32)),
                epoch: 0,
            };
            store
                .put(&fence_path, serde_json::to_vec(&fence).unwrap().into())
                .await
                .unwrap();
            let skewed = fyrr_storage::hooked::Hooked::new(store.clone()).on_get({
                let fence_path = fence_path.clone();
                move |inner, location, options| {
                    let fence_path = fence_path.clone();
                    async move {
                        let mut result = inner.get_opts(&location, options).await?;
                        if location == fence_path {
                            result.meta.last_modified =
                                fyrr_core::clock::now() + chrono::Duration::seconds(skew_secs);
                        }
                        Ok(result)
                    }
                }
            });
            let before = tokio::time::Instant::now();
            let held = held_fence(&config, &skewed, &ns, Some(before)).await;
            purge(&config, &skewed, &ns, None, held).await.unwrap();
            let elapsed = before.elapsed();
            assert!(
                elapsed >= ttl * 2,
                "skew={skew_secs}s: purge must wait both lease_ttl windows (got {elapsed:?})"
            );
            assert!(
                elapsed < ttl * 2 + std::time::Duration::from_secs(5),
                "skew={skew_secs}s: purge must not sleep for remote clock skew (got {elapsed:?})"
            );
            let _ = std::fs::remove_dir_all(root);
        }
    }

    /// A stuck sidecar-named object (whose delete succeeds without removing it)
    /// must fail in bounded passes rather than looping forever in `create_new` or `purge`.
    #[tokio::test(start_paused = true)]
    async fn stuck_sidecars_bound_retries_in_create_and_purge() {
        let _serial = crate::sidecars::tests::SERIAL.lock().await;
        let (mut config, root) = crate::lease::tests::local_config("stuck-sidecar");
        config.identity.hashing_key = Some(fyrr_core::config::SecretRef { env: "PATH".into() });
        let (inner, ns) = namespace_store(&config).unwrap();
        let stuck_key = a_sidecar(&ns, b"stuck");
        inner.put(&stuck_key, "x".into()).await.unwrap();
        let deletes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let stuck = fyrr_storage::hooked::Hooked::new(inner.clone()).on_delete({
            let (deletes, stuck_key) = (deletes.clone(), stuck_key.clone());
            move |inner, location| {
                let (deletes, stuck_key) = (deletes.clone(), stuck_key.clone());
                async move {
                    if location == stuck_key {
                        deletes.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        return Ok(location);
                    }
                    inner.delete(&location).await.map(|()| location)
                }
            }
        });
        assert_eq!(
            create_in(&config, &stuck, &ns, config.namespace_settings())
                .await
                .unwrap_err(),
            WriterError::NamespaceDeleting
        );
        assert_eq!(
            deletes.load(std::sync::atomic::Ordering::SeqCst),
            MAX_DEBRIS_PASSES
        );

        let fence = serde_json::json!({
            "version": 1, "namespace": config.namespace.name, "incarnation": "",
            "holder": format!("holder-{}", "0".repeat(32)), "epoch": 0,
        });
        inner
            .put(
                &ns.clone().join(DELETE_FENCE),
                serde_json::to_vec(&fence).unwrap().into(),
            )
            .await
            .unwrap();
        deletes.store(0, std::sync::atomic::Ordering::SeqCst);
        let held = held_fence(&config, inner.as_ref(), &ns, None).await;
        assert_eq!(
            purge(&config, &stuck, &ns, None, held).await.unwrap_err(),
            WriterError::NamespaceDeleting
        );
        assert_eq!(
            deletes.load(std::sync::atomic::Ordering::SeqCst),
            MAX_DEBRIS_PASSES
        );
        std::fs::remove_dir_all(root).unwrap();
    }

    /// `fence_sources` ignores non-`.json` temporary cursor files, and `create_in`,
    /// `sources_allowed`, and `delete_in` read `head.json` through their passed `store`.
    #[tokio::test]
    async fn fence_sources_skips_temp_cursors_and_helpers_use_passed_store() {
        let (config, root) = crate::lease::tests::created("cursor-temp").await;
        let (store, ns) = namespace_store(&config).unwrap();
        store
            .put(
                &ns.clone().join("cursors").join("src-content.json#tmp"),
                "not json".into(),
            )
            .await
            .unwrap();
        let lease = LeaseGuard::acquire(&config).await.unwrap();
        fence_sources(&config, store.as_ref(), &ns, &lease)
            .await
            .unwrap();
        lease.release().await.unwrap();
        std::fs::remove_dir_all(root).unwrap();

        // Use an in-memory store distinct from `config`'s empty local storage.
        let (mut config, root) = crate::lease::tests::local_config("passed-store");
        config.identity.hashing_key = Some(fyrr_core::config::SecretRef { env: "PATH".into() });
        let mem: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let ns = Path::from(format!("namespaces/{}", config.namespace.name));
        let settings = config.namespace_settings();
        create_in(&config, mem.as_ref(), &ns, settings.clone())
            .await
            .unwrap();
        // Repeat create with same and different settings must read `head.json` from `mem`.
        create_in(&config, mem.as_ref(), &ns, settings.clone())
            .await
            .unwrap();
        let mut other = settings;
        other.embedding.as_mut().unwrap().dimensions = 256;
        assert_eq!(
            create_in(&config, mem.as_ref(), &ns, other)
                .await
                .unwrap_err(),
            WriterError::NamespaceSettingsFixed
        );
        // `sources_allowed` must read `head.json` from `mem`, not `config`'s empty local root.
        sources_allowed(&config, mem.as_ref(), &ns).await.unwrap();
        // `delete_in` must read `head.json` through its passed store.
        let head_reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let head_path = ns.clone().join("head.json");
        let observed = Arc::new(fyrr_storage::hooked::Hooked::new(mem).on_get({
            let (head_reads, head_path) = (head_reads.clone(), head_path.clone());
            move |inner, location, options| {
                if location == head_path {
                    head_reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                }
                async move { inner.get_opts(&location, options).await }
            }
        }));
        let dry = delete_in(&config, observed, &ns, None, None).await.unwrap();
        assert_eq!(dry["dry_run"], true);
        assert!(head_reads.load(std::sync::atomic::Ordering::SeqCst) >= 1);
        let _ = std::fs::remove_dir_all(root);
    }

    fn parse(namespace: &str, embedding: &str) -> Config {
        fyrr_core::config::parse(&format!(
            "[namespace]\nname='round-trip'\n{namespace}\n[storage]\nuri='s3://round-trip'\n\
             [embedding]\nendpoint='http://127.0.0.1:9/v1'\n{embedding}\n"
        ))
        .unwrap()
        .config
    }

    /// The settings a configuration asks for, laid over another configuration
    /// and read back, are unchanged; what the other one owns stays its own.
    #[test]
    fn settings_round_trip_through_a_configuration() {
        let created = parse(
            "analyzer = { language = \"english\" }\ndense_rq_bits = 3\ndense_partition_rows = 64\n\
             retrieval = { dense_weight = 0.3, source_cap = 5, max_documents = 90 }\n\
             [namespace.rerank]\nendpoint = 'http://127.0.0.1:9/created'\nmodel = 'm'\n\
             candidates = 9\nweight = 0.7\ntext_chars = 300\ndeadline = '1s'\n\
             spend_limit_microusd = 100\nmax_call_cost_microusd = 10",
            "model = 'other-model'\ndimensions = 256\nsend_dimensions = true\n\
             [embedding.roles.document]\nprefix = 'p: '\ninput_type = 'doc'",
        );
        let settings = created.namespace_settings();
        let process = parse(
            "[namespace.rerank]\nendpoint = 'http://127.0.0.1:9/process'\nmodel = 'x'\n\
             candidates = 1\nweight = 0.1\ndeadline = '2s'\n\
             spend_limit_microusd = 7\nmax_call_cost_microusd = 3",
            "",
        );
        let effective = process.with_settings(&settings).unwrap();
        assert_eq!(effective.namespace_settings(), settings);
        assert_eq!(effective.namespace.settings, created.namespace.settings);
        let rerank = effective.namespace.rerank.as_ref().unwrap();
        assert_eq!(rerank.endpoint, "http://127.0.0.1:9/process");
        assert_eq!(rerank.spend_limit_microusd, 7);
        // Without a reranker of its own, a process cannot reach the namespace's.
        assert!(parse("", "").with_settings(&settings).is_none());
    }

    /// A deletion fence that is too long, does not parse or is not this
    /// namespace's is refused, not taken for a namespace without one.
    #[tokio::test]
    async fn a_deletion_fence_that_is_not_one_is_refused() {
        let config = parse("", "");
        let store = object_store::memory::InMemory::new();
        let root = Path::from("namespaces/round-trip");
        let at = root.clone().join(DELETE_FENCE);
        assert!(
            deletion_fence(&config, &store, &root)
                .await
                .unwrap()
                .is_none()
        );
        let fence = |namespace: &str| {
            serde_json::to_vec(&serde_json::json!({
                "version": 1, "namespace": namespace, "incarnation": "",
                "holder": format!("holder-{}", "0".repeat(32)), "epoch": 1,
            }))
            .unwrap()
        };
        let mut oversized = fence("round-trip");
        oversized.resize(4097, b' ');
        for refused in [b"not json".to_vec(), oversized, fence("other")] {
            store.put(&at, refused.into()).await.unwrap();
            assert_eq!(
                deletion_fence(&config, &store, &root).await.err(),
                Some(WriterError::LeaseInvalid)
            );
        }
        store.put(&at, fence("round-trip").into()).await.unwrap();
        assert!(
            deletion_fence(&config, &store, &root)
                .await
                .unwrap()
                .is_some()
        );
    }

    /// A policy is not published past its last generation.
    #[tokio::test]
    async fn a_policy_at_its_last_generation_is_not_published_again() {
        let (config, storage) = crate::lease::tests::created("policy-limit").await;
        let lease = LeaseGuard::acquire(&config).await.unwrap();
        let (store, root) = namespace_store(&config).unwrap();
        let mut head = lease.head().await.unwrap();
        let policy = rewritable_policy(&config, store.as_ref(), &root, &head)
            .await
            .unwrap();
        head.policy.generation = u64::MAX;
        assert_eq!(
            publish_policy(&config, &lease, head.clone(), policy.clone())
                .await
                .unwrap_err(),
            WriterError::PolicyGenerationOverflow
        );
        head.policy.generation = u64::MAX - 1;
        publish_policy(&config, &lease, head, policy).await.unwrap();
        lease.release().await.unwrap();
        std::fs::remove_dir_all(storage).unwrap();
    }
}
