//! History cleanup: what a namespace keeps, and the superseded objects it deletes.

use super::{Boundaries, Chain, Kept, Run, StepDeadline, age, boundary, within_step};
use crate::{Result, WriterError};
use crate::{commit, lease::LeaseGuard};
use chrono::Utc;
use futures::{Stream, StreamExt, TryStreamExt};
use fyrr_core::Contract;
use fyrr_core::config::Config;
use fyrr_core::connector::SyncKind;
use fyrr_core::directory::DirectorySnapshot;
use fyrr_core::envelope::{EnvelopePayload, FileRef};
use fyrr_core::identity::{IdentityArtifact, IdentityInputKind};
use fyrr_core::limits::VERSION_GRACE;
use fyrr_core::publication::{ContentManifest, HISTORY_CUT_OBJECT, HistoryCut, ServingHead};
use fyrr_reader::storage::{namespace_store, pinned};
use lance::dataset::cleanup::CleanupPolicy;
use object_store::{ObjectStore, ObjectStoreExt, PutMode, path::Path};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;

/// At most the keys of one page of an S3 listing: the history cleanup takes what a listing
/// has answered, up to this many, and reads the head in storage once before it deletes from
/// them.
pub(super) const LISTING_PAGE: usize = 1000;
/// Keep the publication window and, independently, the grace after retirement; with `oldest`
/// also what is past them back to that version.
pub(crate) async fn retained(
    config: &Config,
    head: &ServingHead,
    oldest: Option<u64>,
) -> Result<Vec<ContentManifest>> {
    let (store, root) = namespace_store(config)?;
    let mut chain = fyrr_reader::storage::manifest_chain(
        store,
        root,
        head.content.as_ref().map(|p| p.manifest.clone()),
    );
    let mut retired: Option<chrono::DateTime<Utc>> = None;
    let mut keep = Vec::new();
    while let Some(manifest) = chain.try_next().await? {
        if past_retention(
            config,
            oldest,
            retired,
            manifest.lance_version,
            manifest.committed_at,
        ) {
            break;
        }
        retired = Some(manifest.committed_at);
        keep.push(manifest);
    }
    Ok(keep)
}

/// Whether [`retained`] ends before the manifest of `lance_version` committed at
/// `committed_at`, retired at `retired` by the one after it.
pub(super) fn past_retention(
    config: &Config,
    oldest: Option<u64>,
    retired: Option<chrono::DateTime<Utc>>,
    lance_version: u64,
    committed_at: chrono::DateTime<Utc>,
) -> bool {
    oldest.is_none_or(|oldest| lance_version < oldest)
        && retired.is_some_and(|at| {
            age(at).is_some_and(|age| age >= VERSION_GRACE)
                && age(committed_at)
                    .is_some_and(|age| age >= config.writer.purge_window.as_duration())
        })
}

/// [`retained`], of each manifest what maintenance reads, read only where `chain` does
/// not have it: the walk follows the links from `head` to the cut, which it reads first,
/// as [`fyrr_reader::storage::manifest_chain`] does.
pub(super) async fn retained_kept(
    config: &Config,
    head: &ServingHead,
    oldest: Option<u64>,
    chain: &mut Chain,
) -> Result<Vec<Arc<Kept>>> {
    let Some(pointer) = head.content.as_ref() else {
        return Ok(Vec::new());
    };
    let (store, root) = namespace_store(config)?;
    let cut = fyrr_reader::storage::history_cut(store.as_ref(), &root).await?;
    let mut next = Some(pointer.manifest.clone());
    let (mut newer, mut retired, mut keep) = (None, None, Vec::new());
    while let Some(path) = next.take() {
        let held = manifest_id(&path)
            .and_then(|id| chain.read.get(id))
            .cloned();
        let kept = match held {
            Some(kept) => kept,
            None => {
                let manifest = if newer.is_none() {
                    fyrr_reader::storage::read_manifest(store.as_ref(), &root, &path).await?
                } else {
                    let older = fyrr_reader::storage::read_older_manifest(
                        store.as_ref(),
                        &root,
                        &path,
                        cut.as_ref(),
                    );
                    match older.await? {
                        Some(manifest) => manifest,
                        None => break,
                    }
                };
                chain.insert(&path, manifest)
            }
        };
        if newer.is_some_and(|sequence| kept.sequence >= sequence) {
            return Err(WriterError::PublicationInvalid);
        }
        newer = Some(kept.sequence);
        if past_retention(
            config,
            oldest,
            retired,
            kept.lance_version,
            kept.committed_at,
        ) {
            break;
        }
        retired = Some(kept.committed_at);
        if cut.as_ref() != Some(&kept.publication_id) {
            next =
                (kept.previous_publication_id.as_ref()).map(|id| format!("publications/{id}.json"));
        }
        keep.push(kept);
    }
    Ok(keep)
}

/// The publication ID that the manifest at `path` is stored under.
pub(super) fn manifest_id(path: &str) -> Option<&str> {
    path.strip_prefix("publications/")?.strip_suffix(".json")
}

/// Walk the whole chain, so a manifest missing before the cut, or one of a newer
/// minor, is found before anything is deleted: cleanup reads the served manifest only.
/// Whether it came to the end: the walk of a long chain goes on in the next turn.
pub(super) async fn verify_history(
    config: &Config,
    head: &ServingHead,
    run: &mut Run,
    turn: &mut Boundaries<'_>,
) -> Result<bool> {
    let (store, root) = namespace_store(config)?;
    let first = head.content.as_ref().map(|p| p.manifest.clone());
    let first = run.history.clone().or(first);
    let mut chain = fyrr_reader::storage::manifest_chain(store, root, first.clone());
    // Where the next manifest of the walk is read.
    let mut at = first;
    let mut read = 0;
    let walk = async {
        loop {
            let manifest = match chain.try_next().await {
                Ok(Some(manifest)) => manifest,
                Ok(None) => return Ok(true),
                // Another process cut the history before the manifest that this walk came to:
                // it begins again, and finds what is really lost.
                Err(_) if read == 0 && run.history.take().is_some() => return Ok(false),
                Err(error) => return Err(error.into()),
            };
            crate::lease::rewritten::<ContentManifest>(manifest.schema_version)?;
            run.history = Some(format!("publications/{}.json", manifest.publication_id));
            let previous = (manifest.previous_publication_id.as_ref())
                .map(|id| format!("publications/{id}.json"));
            let path = std::mem::replace(&mut at, previous);
            run.chain
                .insert(path.as_deref().unwrap_or_default(), manifest);
            read += 1;
            // The first one is the last one of the turn before.
            if read > 1 && turn.waited_for() {
                return Ok(false);
            }
        }
    };
    match within_step(config, walk).await {
        Err(WriterError::MaintenanceStepDeadline) if read > 1 => Ok(false),
        walked => walked,
    }
}

/// How a cleanup pass ended its stream of objects.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum DeleteOutcome {
    /// Every eligible object in the pass was deleted.
    Complete,
    /// The served publication changed before the remaining chunks were deleted.
    HeadMoved,
    /// The step deadline expired before the remaining chunks were deleted.
    Deadline,
    /// A bounded listing or per-pass cap left more eligible objects for a later turn.
    Truncated,
}

/// Delete the publication manifests that are not retained, and the policy and
/// identity generations older than any a retained manifest or the head names. The
/// oldest retained manifest is recorded as the cut first: the walks of the chain end
/// there, and a manifest missing anywhere else is a lost one. What is deleted is
/// history no restore or receipt reaches. Like the other steps, the pass is
/// bounded by `step_max_duration`, listing included, meets the revocation
/// boundary every 64 deletes and ends when the head publishes; what it leaves,
/// the next turn removes. Before it deletes from a chunk it reads the head in
/// storage: it deletes nothing more once that names another holder, and never
/// the manifest it names (#884). Returns `(deleted, outcome)`.
pub(super) async fn superseded_history(
    config: &Config,
    lease: &LeaseGuard,
    log_read: &mut commit::Read,
    head: &ServingHead,
    kept: &[Arc<Kept>],
) -> Result<(usize, DeleteOutcome)> {
    let deadline = StepDeadline::start(config);
    if head.content.is_none() || kept.is_empty() {
        return Ok((0, DeleteOutcome::Complete));
    }
    let mut named: BTreeSet<_> = kept
        .iter()
        .map(|manifest| format!("publications/{}.json", manifest.publication_id))
        .collect();
    // Record the cut before anything goes: a crash leaves older manifests
    // that the next pass deletes, never a chain with a hole.
    if let Some(oldest) = kept.last()
        && oldest.previous_publication_id.is_some()
    {
        let (store, root) = namespace_store(config)?;
        let path = root.join(HISTORY_CUT_OBJECT);
        // Read with its version: the write replaces exactly this cut, so a
        // writer that lost the lease cannot move a newer one back.
        let (current, mode) = deadline
            .within(async {
                match store.get(&path).await {
                    Ok(object) => {
                        let version = crate::lease::version_of(&object.meta);
                        let bytes = object
                            .bytes()
                            .await
                            .map_err(|_| WriterError::StorageUnavailable)?;
                        let cut: HistoryCut = fyrr_reader::storage::parse_stored(
                            &bytes,
                            fyrr_reader::storage::StorageError::PublicationInvalid,
                        )?;
                        Ok((Some(cut), PutMode::Update(version)))
                    }
                    Err(object_store::Error::NotFound { .. }) => Ok((None, PutMode::Create)),
                    Err(_) => Err(WriterError::StorageUnavailable),
                }
            })
            .await?;
        // The cut only moves forward; a pass that knows less deletes nothing.
        if current
            .as_ref()
            .is_some_and(|cut| cut.sequence > oldest.sequence)
        {
            return Ok((0, DeleteOutcome::Complete));
        }
        if current.as_ref().map(|cut| &cut.publication_id) != Some(&oldest.publication_id) {
            if deadline.exceeded() {
                return Err(WriterError::MaintenanceStepDeadline);
            }
            let cut = HistoryCut {
                schema_version: <HistoryCut as Contract>::VERSION,
                namespace: config.namespace.name.as_str().to_owned(),
                publication_id: oldest.publication_id.clone(),
                sequence: oldest.sequence,
            };
            lease.head().await?;
            match crate::lease::cas_put(store.as_ref(), &path, &cut, mode).await {
                Ok(_) => {}
                // Another writer moved the cut: delete nothing from here.
                Err(
                    object_store::Error::Precondition { .. }
                    | object_store::Error::AlreadyExists { .. },
                ) => return Ok((0, DeleteOutcome::Complete)),
                Err(_) => return Err(WriterError::StorageUnavailable),
            }
        }
    }
    // A policy or identity generation is named by the head and by each
    // retained manifest, and generations only grow along the head. Only
    // one below the oldest generation they name is deleted; higher ones,
    // orphans of a failed publication included, stay until the head passes
    // them. A reader that loaded an older head-only generation (a
    // directory pull, a retire, the read-only switch publish no manifest)
    // can read it gone once and fails closed with `StorageUnavailable`; a
    // fresh head fixes that.
    let policy_floor = kept
        .iter()
        .map(|manifest| manifest.policy.generation)
        .fold(head.policy.generation, u64::min);
    let identity_floor = kept
        .iter()
        .map(|manifest| manifest.identity.generation)
        .fold(head.identity.generation, u64::min);
    let (store, root, durability) = fyrr_reader::storage::cleanup_namespace_store(config)?;
    // The object a pointer names is kept whatever its key says: the
    // contract does not make the key the canonical name of the generation.
    // The key is the one the reader resolves, `//` and all.
    named.extend(
        kept.iter()
            .flat_map(|manifest| [&manifest.policy, &manifest.identity])
            .chain([&head.policy, &head.identity])
            .map(|pointer| {
                fyrr_reader::storage::relative_path(
                    &Path::from(format!("{root}/{}", pointer.object)),
                    &root,
                )
            }),
    );
    // What a listing has answered so far at a time (an S3 page, of up to 1,000 keys), the
    // head is read in storage before anything of it goes: a holder that took the lease since
    // this run's last check, with a clock ahead of this run's, has written its head by
    // then, and the deletion stops. A slow page holds up only what it lists.
    let mut deleted: usize = 0;
    let mut outcome = DeleteOutcome::Complete;
    let result: Result<()> = async {
        'prefixes: for (prefix, floor) in [
            ("publications", None),
            ("policy", Some(policy_floor)),
            ("identity", Some(identity_floor)),
        ] {
            let superseded = |object: &object_store::ObjectMeta, named: &BTreeSet<String>| {
                let relative = fyrr_reader::storage::relative_path(&object.location, &root);
                !named.contains(&relative)
                    && floor.is_none_or(|floor| {
                        matches!(generation_of(&relative, prefix), Some((None, g)) if g < floor)
                    })
            };
            let mut pages = std::pin::pin!(
                store
                    .list(Some(&root.clone().join(prefix)))
                    .map_err(WriterError::from)
                    .try_ready_chunks(LISTING_PAGE)
            );
            loop {
                let page = match deadline
                    .within(async { pages.try_next().await.map_err(|error| error.1) })
                    .await
                {
                    Ok(Some(page)) => page,
                    Ok(None) => break,
                    Err(WriterError::MaintenanceStepDeadline) => {
                        outcome = DeleteOutcome::Deadline;
                        break 'prefixes;
                    }
                    Err(error) => return Err(error),
                };
                if !page.iter().any(|object| superseded(object, &named)) {
                    continue;
                }
                if deadline.exceeded() {
                    outcome = DeleteOutcome::Deadline;
                    break 'prefixes;
                }
                if deleted.is_multiple_of(crate::io::DELETE_CHUNK) {
                    boundary(config, lease, log_read).await?;
                }
                let stored = lease.held_in_storage().await?;
                named.extend(
                    stored
                        .content
                        .as_ref()
                        .map(|pointer| pointer.manifest.clone()),
                );
                let objects: Vec<_> = page
                    .iter()
                    .filter(|object| superseded(object, &named))
                    .map(|object| Ok(object.location.clone()))
                    .collect();
                match delete_each(
                    config,
                    lease,
                    log_read,
                    head,
                    &store,
                    deadline,
                    Some(stored),
                    futures::stream::iter(objects),
                    &mut deleted,
                )
                .await?
                {
                    DeleteOutcome::Complete => {}
                    other => {
                        outcome = other;
                        break 'prefixes;
                    }
                }
            }
        }
        Ok(())
    }
    .await;
    match result {
        Ok(()) => durability.finish().await?,
        Err(error) => {
            let _ = durability.finish().await;
            return Err(error);
        }
    }
    if outcome == DeleteOutcome::Deadline && deleted == 0 {
        return Err(WriterError::MaintenanceStepDeadline);
    }
    Ok((deleted, outcome))
}

/// Deletes `objects` before `deadline`, and counts them in `deleted`; returns
/// [`DeleteOutcome::HeadMoved`] once the head published (since `objects` are
/// superseded by what the publication of `head` names) and
/// [`DeleteOutcome::Deadline`] when the step deadline expires between chunks.
/// Before each chunk it verifies the head in storage (reusing `verified` for
/// the first chunk when the caller has already checked it), and at every 64th
/// delete of `deleted`, which runs across calls, meets the revocation boundary:
/// a chunk ends there.
#[allow(clippy::too_many_arguments)]
pub(super) async fn delete_each(
    config: &Config,
    lease: &LeaseGuard,
    log_read: &mut commit::Read,
    head: &ServingHead,
    store: &dyn ObjectStore,
    deadline: StepDeadline,
    mut verified: Option<ServingHead>,
    objects: impl Stream<Item = Result<Path>>,
    deleted: &mut usize,
) -> Result<DeleteOutcome> {
    let served = |head: &ServingHead| head.content.as_ref().map(|p| p.publication_id.clone());
    let mut objects = std::pin::pin!(objects);
    let mut chunk = Vec::new();
    loop {
        let next = objects.try_next().await?;
        let last = next.is_none();
        let room = crate::io::DELETE_CHUNK - *deleted % crate::io::DELETE_CHUNK;
        chunk.extend(next);
        if !last && chunk.len() < room {
            continue;
        }
        if chunk.is_empty() {
            return Ok(DeleteOutcome::Complete);
        }
        if deadline.exceeded() {
            return Ok(DeleteOutcome::Deadline);
        }
        let current = match verified.take() {
            Some(current) => current,
            None => {
                if deleted.is_multiple_of(crate::io::DELETE_CHUNK) {
                    boundary(config, lease, log_read).await?;
                }
                lease.held_in_storage().await?
            }
        };
        if served(&current) != served(head) {
            return Ok(DeleteOutcome::HeadMoved);
        }
        // Re-check after awaiting `boundary` / `held_in_storage` so a slow
        // check never starts a new delete batch past the step deadline.
        if deadline.exceeded() {
            return Ok(DeleteOutcome::Deadline);
        }
        *deleted += crate::io::delete_all(store, chunk.drain(..)).await?;
        if last {
            return Ok(DeleteOutcome::Complete);
        }
    }
}

/// The keys of the `grants/`, `directory/` and `members/` objects that nothing
/// names any more but, for a members part, an envelope of the log. They are read
/// through the identity of the head that the reader loaded, so what a head of the
/// last `VERSION_GRACE` names is kept: that of `heads`, the one this run began with
/// and the one it has now, and of the retained publications that are newer than
/// the grace. If the run began with a newer head, so is what the newest older
/// publication names, and what is written since, under its epoch or a later one.
/// An older object that they do not name is never named again: a holder of the
/// namespace lease names what it wrote itself or what the identity already names.
/// A worker's part is named first by an envelope that its cursor confirms, which no
/// worker does whose epoch the cursor has left.
pub(super) async fn superseded_inputs(
    config: &Config,
    lease: &LeaseGuard,
    heads: &[&ServingHead; 2],
    kept: &[Arc<Kept>],
) -> Result<Vec<String>> {
    let old = |at| age(at).is_some_and(|age| age >= VERSION_GRACE);
    let at = kept.iter().position(|m| old(m.committed_at));
    let [began, _] = heads;
    let (epoch, recent, older) = match at {
        _ if old(began.updated_at)
            && at.is_none_or(|at| kept[at].committed_at <= began.updated_at) =>
        {
            let recent = &kept[..at.unwrap_or(kept.len())];
            (lease.holder().epoch, recent, None)
        }
        Some(at) => (kept[at].epoch, &kept[..at], Some(&kept[at].identity)),
        None => return Ok(Vec::new()),
    };
    let (store, root) = namespace_store(config)?;
    let key = |path: &Path| fyrr_reader::storage::relative_path(path, &root);
    let mut superseded = Vec::new();
    let mut parts = BTreeMap::<_, Vec<_>>::new();
    for prefix in ["grants", "directory", "members"] {
        let mut listing = store.list(Some(&root.clone().join(prefix)));
        while let Some(object) = listing.try_next().await? {
            let key = key(&object.location);
            match (prefix, generation_of(&key, prefix)) {
                ("members", Some((Some(source), of))) => {
                    parts.entry(source.to_owned()).or_default().push((of, key));
                }
                (_, Some((None, of))) | ("directory", Some((Some("state"), of))) if of < epoch => {
                    superseded.push(key);
                }
                _ => {}
            }
        }
    }
    if superseded.is_empty() && parts.is_empty() {
        return Ok(superseded);
    }
    let states = superseded
        .iter()
        .any(|key| key.starts_with("directory/state-"));
    let identities: BTreeMap<_, _> = recent
        .iter()
        .map(|manifest| &manifest.identity)
        .chain(heads.map(|head| &head.identity))
        .map(|pointer| (&pointer.object, pointer))
        .collect();
    // Last, so that what the others name as well is read for them.
    let older = older.filter(|pointer| !identities.contains_key(&pointer.object));
    let pointers = identities.into_values().map(|pointer| (pointer, false));
    let mut named = BTreeSet::new();
    for (pointer, older) in pointers.chain(older.map(|pointer| (pointer, true))) {
        let identity: std::sync::Arc<IdentityArtifact> = fyrr_reader::storage::artifact(
            config,
            store.as_ref(),
            &root,
            &began.incarnation,
            pointer,
        )
        .await?;
        for input in crate::membership::referenced(&identity)? {
            let path = Path::from(format!("{root}/{}", input.object));
            if named.insert(key(&path)) && states && input.kind == IdentityInputKind::Directory {
                let read = crate::secrets::read(
                    config,
                    store.as_ref(),
                    &path,
                    crate::secrets::DIRECTORY_READ_MAX,
                )
                .await;
                // An earlier pass deleted the snapshot, as no head of its grace named
                // it, and ended before the state, which then nothing else names.
                let gone = async || {
                    let head = store.head(&path).await;
                    matches!(head, Err(object_store::Error::NotFound { .. }))
                };
                if older && read.is_err() && gone().await {
                    continue;
                }
                let snapshot: DirectorySnapshot = read?;
                named.extend(
                    snapshot
                        .state
                        .map(|state| key(&Path::from(format!("{root}/{}", state.object)))),
                );
            }
        }
    }
    superseded.retain(|key| !named.contains(key));
    for (source, mut parts) in parts {
        parts.retain(|(_, key)| !named.contains(key));
        if parts.is_empty() {
            continue;
        }
        let cursor = crate::sync_lease::CursorLease::peek(config, &source, SyncKind::Members);
        let epoch = match cursor.await {
            Ok(Some(cursor)) => cursor.lease.map_or(0, |lease| lease.epoch),
            // Nothing of a retired source is named again.
            Ok(None) if crate::source::retired(config, &source).await? => u64::MAX,
            // A lost cursor starts again at an epoch that may be older than a part.
            Ok(None) | Err(WriterError::CursorInvalid) => 0,
            Err(error) => return Err(error),
        };
        superseded.extend(
            parts
                .into_iter()
                .filter(|(part, _)| *part < epoch)
                .map(|(_, key)| key),
        );
    }
    Ok(superseded)
}

/// Deletes the identity inputs at `keys` in one step, as `superseded_history`
/// deletes what precedes the window. Returns `(deleted, outcome)`.
pub(super) async fn delete_inputs(
    config: &Config,
    lease: &LeaseGuard,
    log_read: &mut commit::Read,
    head: &ServingHead,
    keys: Vec<String>,
) -> Result<(usize, DeleteOutcome)> {
    if keys.is_empty() {
        return Ok((0, DeleteOutcome::Complete));
    }
    let deadline = StepDeadline::start(config);
    let (store, root, durability) = fyrr_reader::storage::cleanup_namespace_store(config)?;
    let objects = futures::stream::iter(keys).map(|key| Ok(Path::from(format!("{root}/{key}"))));
    let mut deleted = 0;
    let outcome = match delete_each(
        config,
        lease,
        log_read,
        head,
        &store,
        deadline,
        None,
        objects,
        &mut deleted,
    )
    .await
    {
        Ok(outcome) => {
            durability.finish().await?;
            outcome
        }
        Err(error) => {
            let _ = durability.finish().await;
            return Err(error);
        }
    };
    if outcome == DeleteOutcome::Deadline && deleted == 0 {
        return Err(WriterError::MaintenanceStepDeadline);
    }
    Ok((deleted, outcome))
}

/// The generation or epoch of an object whose key is exactly what the writer
/// gives one, `<prefix>/<number>-<64 hex digits>.json`, with the name before the
/// number, if there is one (`<name>-<number>-<64 hex digits>.json`); any other key
/// has none, and is kept.
pub(crate) fn generation_of<'a>(relative: &'a str, prefix: &str) -> Option<(Option<&'a str>, u64)> {
    let name = relative.strip_prefix(prefix)?.strip_prefix('/')?;
    let (name, digest) = name.strip_suffix(".json")?.rsplit_once('-')?;
    let (name, generation) = match name.rsplit_once('-') {
        Some((name, generation)) => (Some(name), generation),
        None => (None, name),
    };
    let number: u64 = generation.parse().ok()?;
    (number.to_string() == generation
        && digest.len() == 64
        && digest
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)))
    .then_some((name, number))
}

/// The most files one cleanup plan lists.
pub(super) const MAX_CANDIDATES: usize = 100_000;

pub(super) async fn cleanup_versions(
    config: &Config,
    lease: &LeaseGuard,
    log_read: &mut commit::Read,
    head: &ServingHead,
    kept: &[Arc<Kept>],
    chain: &mut Chain,
) -> Result<(usize, usize, usize, DeleteOutcome)> {
    let deadline = StepDeadline::start(config);
    if head.content.is_none() {
        // A namespace created again keeps no late sidecar of the one before.
        let (orphans, outcome) =
            orphan_sidecars(config, lease, log_read, head, kept, chain, deadline).await?;
        if outcome == DeleteOutcome::Deadline && orphans == 0 {
            return Err(WriterError::MaintenanceStepDeadline);
        }
        return Ok((orphans, 0, 0, outcome));
    }
    let (store, root, durability) = fyrr_reader::storage::cleanup_namespace_store(config)?;
    let (protected, plan) = deadline
        .within(async {
            let dataset = pinned(config, head).await?;
            let versions: BTreeSet<_> = kept.iter().map(|m| m.lance_version).collect();
            let oldest = *versions
                .first()
                .ok_or(WriterError::PublicationUnavailable)?;
            let policy = CleanupPolicy {
                before_version: Some(oldest),
                delete_unverified: false,
                ..Default::default()
            };
            // Native cleanup doesn't know prepared envelopes. Filter its candidates under
            // the namespace lease; protect every fragment of what no publication took.
            let mut objects = commit::envelope_objects(config).await?;
            let taken = commit::taken(config, head).await?;
            // One whose name states a taken ID is not read, as the committer does not read it.
            objects.retain(|object| {
                !commit::envelope_id_of(&object.location).is_some_and(|id| taken.contains(id))
            });
            // Of each envelope, the files it names, kept as it is read.
            let (named, _) = commit::read_envelopes_with(config, &objects, |_, envelope| {
                match envelope.payload {
                    EnvelopePayload::Content(payload) if !taken.contains(&envelope.envelope_id) => {
                        (payload.fragments.into_iter())
                            .flat_map(|fragment| fragment.files)
                            .map(|file| file.path)
                            .collect()
                    }
                    _ => Vec::new(),
                }
            })
            .await?;
            let protected: BTreeSet<_> = named.into_iter().flatten().collect();
            let plan = dataset
                .cleanup(policy)
                .with_max_candidate_files(MAX_CANDIDATES)
                .explain()
                .await
                .map_err(|_| WriterError::VersionCleanupFailed)?;
            if !plan.referenced_branches.is_empty() {
                return Err(WriterError::CleanupBranchUnavailable);
            }
            Ok((protected, plan))
        })
        .await?;
    let dataset_root = root.join("dataset.lance");
    // The plan lists at most `MAX_CANDIDATES` files and says when it cut more.
    let listed_all = !plan.candidate_files_truncated;
    let mut removed = 0;
    let mut protected_count = 0;
    let mut unverified_protected = 0;
    let mut candidates = Vec::new();
    for candidate in plan.candidate_files {
        // The staging file of an upload to local storage (`name#digits`), which no
        // object path reaches: `local_staging` alone removes it.
        let staging = candidate.path.rsplit_once('#');
        if staging.is_some_and(|(_, digits)| digits.bytes().all(|byte| byte.is_ascii_digit())) {
            continue;
        }
        let path = Path::from(candidate.path);
        let relative = path.prefix_match(&dataset_root).map_or_else(
            || path.to_string(),
            |p| {
                p.map(|p| p.as_ref().to_owned())
                    .collect::<Vec<_>>()
                    .join("/")
            },
        );
        if protected.contains(&relative) {
            protected_count += 1;
            unverified_protected += usize::from(candidate.unverified);
            continue;
        }
        candidates.push(relative);
    }
    let mut version_outcome = DeleteOutcome::Complete;
    let result: Result<()> = async {
        for chunk in delete_chunks(&mut candidates) {
            let remaining =
                crate::narrow_usize(fyrr_reader::storage::group_max_rows()).saturating_sub(removed);
            if remaining == 0 {
                version_outcome = DeleteOutcome::Truncated;
                break;
            }
            if deadline.exceeded() {
                version_outcome = DeleteOutcome::Deadline;
                break;
            }
            // The revocation boundary, the stored lease/head, and the version read,
            // before each chunk; the row and time budgets.
            boundary(config, lease, log_read).await?;
            let current = lease.held_in_storage().await?;
            if current
                .content
                .as_ref()
                .map(|p| (&p.publication_id, p.lance_version))
                != head
                    .content
                    .as_ref()
                    .map(|p| (&p.publication_id, plan.read_version))
            {
                version_outcome = DeleteOutcome::HeadMoved;
                break;
            }
            if deadline.exceeded() {
                version_outcome = DeleteOutcome::Deadline;
                break;
            }
            let paths = chunk[..chunk.len().min(remaining)]
                .iter()
                .map(|relative| Path::from(format!("{dataset_root}/{relative}")));
            removed += crate::io::delete_all(store.as_ref(), paths).await?;
        }
        Ok(())
    }
    .await;
    match result {
        Ok(()) => durability.finish().await?,
        Err(error) => {
            let _ = durability.finish().await;
            return Err(error);
        }
    }
    if version_outcome == DeleteOutcome::Complete && (!listed_all || removed < candidates.len()) {
        version_outcome = DeleteOutcome::Truncated;
    }
    // Stop immediately on head movement, deadline, or truncation instead of
    // listing/reading `pages/` in `orphan_sidecars` for a stale or partial pass.
    if version_outcome != DeleteOutcome::Complete {
        if version_outcome == DeleteOutcome::Deadline && removed == 0 {
            return Err(WriterError::MaintenanceStepDeadline);
        }
        return Ok((
            removed,
            protected_count,
            unverified_protected,
            version_outcome,
        ));
    }
    let (orphans, orphans_outcome) = if deadline.exceeded() {
        (0, DeleteOutcome::Deadline)
    } else {
        match orphan_sidecars(config, lease, log_read, head, kept, chain, deadline).await {
            Ok(result) => result,
            Err(WriterError::MaintenanceStepDeadline) if removed > 0 => {
                (0, DeleteOutcome::Deadline)
            }
            Err(error) => return Err(error),
        }
    };
    let total = removed + orphans;
    if orphans_outcome == DeleteOutcome::Deadline && total == 0 {
        return Err(WriterError::MaintenanceStepDeadline);
    }
    Ok((
        total,
        protected_count,
        unverified_protected,
        orphans_outcome,
    ))
}

/// The chunks `candidates` are deleted in: the manifests (`_versions/`) last, in
/// chunks of their own, once every other file is gone. A file whose last
/// manifest went first could no longer be told from a write in progress
/// (`delete_unverified: false`): a run stopped there would leave it for good.
fn delete_chunks(candidates: &mut [String]) -> impl Iterator<Item = &[String]> {
    let manifest = |relative: &String| relative.starts_with("_versions/");
    candidates.sort_by_key(manifest);
    let candidates: &[String] = candidates;
    let (files, manifests) = candidates.split_at(candidates.partition_point(|c| !manifest(c)));
    (files.chunks(crate::io::DELETE_CHUNK)).chain(manifests.chunks(crate::io::DELETE_CHUNK))
}

/// Removes the sidecars ([`crate::sidecars`]) that no retained publication
/// needs: a `pages/<path>.<root>` older than `VERSION_GRACE` whose root none
/// of `kept` records for `<path>`. Such is one a job wrote for a file never
/// published, for the bytes a path held in an earlier lineage, or of a
/// deleted namespace, and one whose file version cleanup removed. A sidecar of
/// a publication in flight is younger than the grace. Nothing is removed when
/// a retained manifest cannot be read.
///
/// It reads no manifest a run read already: the served one is held
/// ([`commit::served_files`]), and `chain` holds the files of each it read
/// ([`unneeded`]).
pub(super) async fn orphan_sidecars(
    config: &Config,
    lease: &LeaseGuard,
    log_read: &mut commit::Read,
    head: &ServingHead,
    kept: &[Arc<Kept>],
    chain: &mut Chain,
    deadline: StepDeadline,
) -> Result<(usize, DeleteOutcome)> {
    let (store, root) = namespace_store(config)?;
    let orphans = deadline
        .within(async {
            let listed: Vec<_> = store
                .list(Some(&root.clone().join("pages")))
                .try_collect()
                .await?;
            let orphans: HashMap<Of, Path> = listed
                .into_iter()
                .filter_map(|object| {
                    let key = fyrr_reader::storage::relative_path(&object.location, &root);
                    let (path, digest) = fyrr_core::pages::sidecar_of(&key)?;
                    let old = age(object.last_modified).is_some_and(|age| age >= VERSION_GRACE);
                    old.then(|| ((path.to_owned(), digest), object.location))
                })
                .collect();
            if orphans.is_empty() {
                return Ok(None);
            }
            let served = commit::served_files(config, head).await?;
            let retained = (store.as_ref(), &root, kept);
            Ok(unneeded(served.as_deref(), chain, retained, orphans).await)
        })
        .await?;
    let Some(orphans) = orphans else {
        return Ok((0, DeleteOutcome::Complete));
    };
    let mut deleted = 0;
    let objects = futures::stream::iter(orphans.into_values().map(Ok));
    let outcome = delete_each(
        config,
        lease,
        log_read,
        head,
        store.as_ref(),
        deadline,
        None,
        objects,
        &mut deleted,
    )
    .await?;
    Ok((deleted, outcome))
}

/// What a sidecar is of: the path of a file and its digest.
type Of = (String, String);

/// Of `orphans`, the sidecars that neither `served` nor a publication of
/// `kept` (whose manifests are at `root` in the store) needs; none when a
/// manifest it reads cannot be read. A publication of `kept` that `chain`
/// read is not read again: `chain` names the newest publication it read that
/// lists each file, and `kept` holds every publication from the oldest it
/// keeps up to the head, so that file is needed exactly when that publication
/// is kept. Only one `chain` has not read is read, once, and then held there.
async fn unneeded(
    served: Option<&ContentManifest>,
    chain: &mut Chain,
    (store, root, kept): (&dyn ObjectStore, &Path, &[Arc<Kept>]),
    mut orphans: HashMap<Of, Path>,
) -> Option<HashMap<Of, Path>> {
    // Only a file above `SIDECAR_MIN_BYTES` has a sidecar: one of a smaller
    // file is debris, whichever publication lists it.
    let large = |file: &&FileRef| file.size_bytes > fyrr_core::pages::SIDECAR_MIN_BYTES;
    for file in served
        .iter()
        .flat_map(|manifest| &manifest.files)
        .filter(large)
    {
        orphans.remove(&(file.path.clone(), file.digest.clone()));
    }
    let retained: HashSet<&str> = kept.iter().map(|m| m.publication_id.as_str()).collect();
    chain
        .sidecars
        .retain(|_, (_, publication)| retained.contains(publication.as_str()));
    orphans.retain(|file, _| !chain.sidecars.contains_key(file));
    for manifest in kept {
        if orphans.is_empty() {
            break;
        }
        if chain.read.contains_key(&manifest.publication_id) {
            continue;
        }
        let path = format!("publications/{}.json", manifest.publication_id);
        let read = fyrr_reader::storage::read_manifest(store, root, &path)
            .await
            .ok()?;
        for file in read.files.iter().filter(large) {
            orphans.remove(&(file.path.clone(), file.digest.clone()));
        }
        chain.insert(&path, read);
    }
    Some(orphans)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The orphan step removes a sidecar older than the grace whose root no
    /// retained publication records at its path: a late one of other bytes,
    /// and one whose file no publication lists. It keeps the retained root and
    /// a young sidecar, and removes nothing when a retained manifest cannot
    /// be read.
    #[tokio::test]
    async fn a_late_sidecar_put_never_deletes_a_retained_one() {
        let (config, root) = crate::lease::tests::created("orphan-sidecars").await;
        let (store, ns) = namespace_store(&config).unwrap();
        let mut manifest: ContentManifest = serde_json::from_str(include_str!(
            "../../../../fixtures/contracts/content-manifest/manifest.json"
        ))
        .unwrap();
        let digest = |seed: &[u8]| fyrr_core::pages::digest(seed);
        manifest.files = vec![fyrr_core::envelope::FileRef {
            path: "data/a.lance".into(),
            size_bytes: 2 << 20,
            digest: digest(b"a"),
        }];
        let path = format!("{ns}/publications/{}.json", manifest.publication_id);
        let bytes = fyrr_core::write_contract(&manifest);
        store.put(&Path::from(path), bytes.into()).await.unwrap();
        // Stored as a writer stores it, then made `hours` old.
        let sidecar = async |path: &str, seed: &[u8], hours: u64| {
            let key = fyrr_core::pages::sidecar_key(path, &digest(seed)).unwrap();
            let location = Path::from(format!("{ns}/{key}"));
            store.put(&location, "x".into()).await.unwrap();
            let at = fyrr_core::clock::now() - chrono::Duration::hours(hours.try_into().unwrap());
            let file = root
                .join("namespaces")
                .join(&config.namespace.name)
                .join(&key);
            std::fs::File::open(file)
                .unwrap()
                .set_modified(at.into())
                .unwrap();
            key
        };
        let retained = sidecar("data/a.lance", b"a", 2).await;
        let other_bytes = sidecar("data/a.lance", b"b", 2).await;
        let young = sidecar("data/b.lance", b"c", 0).await;
        let no_file = sidecar("data/c.lance", b"d", 2).await;
        let listed = async || {
            let mut keys: Vec<_> = store
                .list(Some(&ns.clone().join("pages")))
                .map_ok(|object| fyrr_reader::storage::relative_path(&object.location, &ns))
                .try_collect()
                .await
                .unwrap();
            keys.sort();
            keys
        };
        let lease = LeaseGuard::acquire(&config).await.unwrap();
        let head = lease.head().await.unwrap();
        let mut log_read = commit::Read::default();
        let mut unreadable = manifest.clone();
        unreadable.publication_id = format!("pub-{}", "0".repeat(32));
        let kept = |manifests: &[&ContentManifest]| -> Vec<Arc<Kept>> {
            manifests
                .iter()
                .map(|manifest| Arc::new(Kept::from((*manifest).clone())))
                .collect()
        };
        let before = listed().await;
        let both = kept(&[&manifest, &unreadable]);
        let mut chain = Chain::default();
        let gone = orphan_sidecars(
            &config,
            &lease,
            &mut log_read,
            &head,
            &both,
            &mut chain,
            StepDeadline::start(&config),
        );
        assert_eq!(gone.await.unwrap(), (0, DeleteOutcome::Complete));
        assert_eq!(listed().await, before);
        let one = kept(&[&manifest]);
        let mut chain = Chain::default();
        let gone = orphan_sidecars(
            &config,
            &lease,
            &mut log_read,
            &head,
            &one,
            &mut chain,
            StepDeadline::start(&config),
        );
        assert_eq!(gone.await.unwrap(), (2, DeleteOutcome::Complete));
        let mut left = vec![retained, young];
        left.sort();
        assert_eq!(listed().await, left);
        assert!(!listed().await.contains(&other_bytes) && !listed().await.contains(&no_file));
        lease.release().await.unwrap();
        std::fs::remove_dir_all(root).unwrap();
    }

    /// Of the files a version cleanup deletes, the manifests go last, in chunks
    /// of their own.
    #[test]
    fn manifests_are_deleted_after_every_other_file() {
        let mut candidates: Vec<String> = (0..70).map(|i| format!("data/{i}.lance")).collect();
        for (at, version) in [(0, 1), (40, 2), (72, 3)] {
            candidates.insert(at, format!("_versions/{version}.manifest"));
        }
        let chunks: Vec<_> = delete_chunks(&mut candidates).collect();
        assert_eq!(
            chunks.iter().map(|c| c.len()).collect::<Vec<_>>(),
            [64, 6, 3]
        );
        let manifest = |relative: &String| relative.starts_with("_versions/");
        assert!(chunks[..2].iter().copied().flatten().all(|c| !manifest(c)));
        assert!(chunks[2].iter().all(manifest));
    }

    /// A deletion reads the head before each chunk, and a chunk ends at every
    /// 64th delete of the count, which runs across calls: once a publication
    /// lands at a chunk's end, no delete of the next chunk is sent.
    #[tokio::test]
    async fn a_deletion_stops_at_the_chunk_after_a_publication() {
        let (config, root) = crate::lease::tests::created("delete-each-stop").await;
        let lease = LeaseGuard::acquire(&config).await.unwrap();
        let fixture: ServingHead = serde_json::from_str(include_str!(
            "../../../../fixtures/contracts/serving-head/head.json"
        ))
        .unwrap();
        // The publication it names is stored: the revocation boundary at the
        // chunk after it reads that publication's log.
        let mut manifest: ContentManifest = serde_json::from_str(include_str!(
            "../../../../fixtures/contracts/content-manifest/manifest.json"
        ))
        .unwrap();
        manifest.namespace = config.namespace.name.clone();
        let pointer = fixture.content.as_ref().unwrap();
        assert_eq!(manifest.publication_id, pointer.publication_id);
        let (store, ns) = namespace_store(&config).unwrap();
        let location = Path::from(format!("{ns}/{}", pointer.manifest));
        let bytes = fyrr_core::write_contract(&manifest);
        store.put(&location, bytes.into()).await.unwrap();
        // Deleted before the call, objects, deletes sent.
        for (before, count, sent) in [(0, 70, 64), (60, 10, 4)] {
            let head = lease.head().await.unwrap();
            let mut published = head.clone();
            published.content = match &head.content {
                Some(_) => None,
                None => fixture.content.clone(),
            };
            let inner: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
            let objects: Vec<_> = (0..count).map(|i| Path::from(format!("o/{i}"))).collect();
            for object in &objects {
                inner.put(object, "x".into()).await.unwrap();
            }
            let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let store = fyrr_reader::storage::hooked::Hooked::new(inner.clone()).on_delete({
                let (lease, calls) = (lease.clone(), calls.clone());
                move |inner, location| {
                    let (lease, published) = (lease.clone(), published.clone());
                    let call = calls.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
                    async move {
                        if call == sent {
                            lease.publish(published).await.unwrap();
                        }
                        inner.delete(&location).await.map(|()| location)
                    }
                }
            });
            let mut deleted = before;
            let objects = futures::stream::iter(objects.into_iter().map(Ok));
            let (mut log_read, deadline) = (commit::Read::default(), StepDeadline::start(&config));
            let done = delete_each(
                &config,
                &lease,
                &mut log_read,
                &head,
                &store,
                deadline,
                None,
                objects,
                &mut deleted,
            );
            assert_eq!(done.await.unwrap(), DeleteOutcome::HeadMoved, "{before}");
            assert_eq!(deleted, before + sent, "{before}");
            let left: Vec<_> = inner.list(None).try_collect().await.unwrap();
            assert_eq!(left.len(), count - sent, "{before}");
        }
        lease.release().await.unwrap();
        std::fs::remove_dir_all(root).unwrap();
    }

    /// Before every 64th delete of the count a deletion reads the publication's
    /// log, which a head read alone does not: with the served publication's
    /// manifest missing, it sends no delete of that chunk and fails.
    #[tokio::test]
    async fn a_deletion_reads_the_publication_log_before_every_64th_delete() {
        let (config, root) = crate::lease::tests::created("delete-each-boundary").await;
        let lease = LeaseGuard::acquire(&config).await.unwrap();
        let fixture: ServingHead = serde_json::from_str(include_str!(
            "../../../../fixtures/contracts/serving-head/head.json"
        ))
        .unwrap();
        let mut head = lease.head().await.unwrap();
        head.content = fixture.content.clone();
        lease.publish(head).await.unwrap();
        let head = lease.head().await.unwrap();
        // Deleted before the call, objects, deletes sent before the failure.
        for (before, count, sent) in [(0, 10, 0), (60, 10, 4)] {
            let store = object_store::memory::InMemory::new();
            for i in 0..count {
                store
                    .put(&Path::from(format!("o/{i}")), "x".into())
                    .await
                    .unwrap();
            }
            let objects = (0..count).map(|i| Ok(Path::from(format!("o/{i}"))));
            let mut deleted = before;
            let (mut log_read, deadline) = (commit::Read::default(), StepDeadline::start(&config));
            let done = delete_each(
                &config,
                &lease,
                &mut log_read,
                &head,
                &store,
                deadline,
                None,
                futures::stream::iter(objects),
                &mut deleted,
            );
            assert_eq!(
                done.await.map_err(WriterError::as_str),
                Err("storage_unavailable"),
                "{before}"
            );
            assert_eq!(deleted, before + sent, "{before}");
            let left: Vec<_> = store.list(None).try_collect().await.unwrap();
            assert_eq!(left.len(), count - sent, "{before}");
        }
        lease.release().await.unwrap();
        std::fs::remove_dir_all(root).unwrap();
    }

    /// The orphan step reads no manifest that the run's chain read: a missing
    /// manifest shows any read. It reads one the chain has not, once, and a
    /// sidecar whose newest publication is no longer kept is an orphan. Of
    /// the kept ones only the newer lists the file; one older than every kept
    /// publication lists it too, and does not make it an orphan.
    #[tokio::test]
    async fn the_orphan_step_reads_no_manifest_the_chain_read() {
        let store = object_store::memory::InMemory::new();
        let root = Path::from("namespaces/needed");
        let mut manifest: ContentManifest = serde_json::from_str(include_str!(
            "../../../../fixtures/contracts/content-manifest/manifest.json"
        ))
        .unwrap();
        let digest = fyrr_core::pages::digest(b"a");
        manifest.files = vec![fyrr_core::envelope::FileRef {
            path: "data/a.lance".into(),
            size_bytes: 2 << 20,
            digest: digest.clone(),
        }];
        let path = format!("publications/{}.json", manifest.publication_id);
        let mut older = manifest.clone();
        older.publication_id = format!("pub-{}", "1".repeat(32));
        older.sequence -= 1;
        older.files.clear();
        let sidecar: Of = ("data/a.lance".into(), digest);
        let kept = |manifests: &[&ContentManifest]| -> Vec<Arc<Kept>> {
            manifests
                .iter()
                .map(|manifest| Arc::new(Kept::from((*manifest).clone())))
                .collect()
        };
        let mut ancient = manifest.clone();
        ancient.publication_id = format!("pub-{}", "2".repeat(32));
        ancient.sequence -= 2;
        let (newer, none) = (kept(&[&manifest, &older]), kept(&[&older]));
        let left = async |chain: &mut Chain, kept: &[Arc<Kept>]| {
            let orphans = HashMap::from([(sidecar.clone(), Path::from("x"))]);
            let retained = (&store as &dyn ObjectStore, &root, kept);
            let left = unneeded(None, chain, retained, orphans).await;
            left.map(|left| left.into_keys().collect::<Vec<_>>())
        };
        // Neither manifest stored: a read fails.
        assert_eq!(left(&mut Chain::default(), &newer).await, None);
        // The run's chain read both: nothing is read.
        let mut chain = Chain::default();
        chain.insert(&path, manifest.clone());
        let older_path = format!("publications/{}.json", older.publication_id);
        chain.insert(&older_path, older.clone());
        // Read after the newest, the oldest is not the file's newest.
        let ancient_path = format!("publications/{}.json", ancient.publication_id);
        chain.insert(&ancient_path, ancient.clone());
        assert_eq!(left(&mut chain, &newer).await, Some(Vec::new()));
        // One the chain did not read is read once, then held.
        let mut chain = Chain::default();
        chain.insert(&older_path, older.clone());
        let location = root
            .clone()
            .join("publications")
            .join(format!("{}.json", manifest.publication_id));
        store
            .put(&location, fyrr_core::write_contract(&manifest).into())
            .await
            .unwrap();
        assert_eq!(left(&mut chain, &newer).await, Some(Vec::new()));
        store.delete(&location).await.unwrap();
        assert_eq!(left(&mut chain, &newer).await, Some(Vec::new()));
        // Its newest publication no longer kept: an orphan, with no read.
        assert_eq!(left(&mut chain, &none).await, Some(vec![sidecar.clone()]));
        // A sidecar of a file of 1 MiB or less is debris, even served.
        let mut small = manifest.clone();
        small.files[0].size_bytes = 1 << 20;
        let orphans = HashMap::from([(sidecar.clone(), Path::from("x"))]);
        let retained = (&store as &dyn ObjectStore, &root, &[] as &[Arc<Kept>]);
        let left = unneeded(Some(&small), &mut Chain::default(), retained, orphans).await;
        let left = left.map(|left| left.into_keys().collect::<Vec<_>>());
        assert_eq!(left, Some(vec![sidecar.clone()]));
    }

    /// `delete_each` must verify `lease.held_in_storage()` before each chunk so a
    /// clock-skew lease takeover stops deletion immediately, and must distinguish a
    /// partial step deadline (`DeleteOutcome::Deadline`) from normal completion.
    #[tokio::test]
    async fn delete_each_checks_held_in_storage_and_propagates_deadline() {
        let (mut config, root) = crate::lease::tests::created("delete-each-guard").await;
        let lease = LeaseGuard::acquire(&config).await.unwrap();
        let head = lease.head().await.unwrap();
        let (ns_store, ns_root) = namespace_store(&config).unwrap();

        // Part 1: another holder takes the lease in storage while local `lease` is still live.
        let mut stolen = head.clone();
        stolen.lease = Some(fyrr_core::publication::Lease {
            holder: format!("holder-{}", "a".repeat(32)),
            epoch: lease.holder().epoch + 1,
            expires_at: fyrr_core::clock::now() + chrono::Duration::minutes(15),
        });
        ns_store
            .put(
                &ns_root.clone().join("head.json"),
                fyrr_core::write_contract(&stolen).into(),
            )
            .await
            .unwrap();

        let mem = object_store::memory::InMemory::new();
        let objects: Vec<_> = (0..5).map(|i| Path::from(format!("o/{i}"))).collect();
        for path in &objects {
            mem.put(path, "x".into()).await.unwrap();
        }
        let mut deleted = 0;
        let mut log_read = commit::Read::default();
        let result = delete_each(
            &config,
            &lease,
            &mut log_read,
            &head,
            &mem,
            StepDeadline::start(&config),
            None,
            futures::stream::iter(objects.into_iter().map(Ok)),
            &mut deleted,
        )
        .await;
        assert_eq!(result, Err(WriterError::LeaseLost));
        assert_eq!(deleted, 0);
        let left: Vec<_> = mem.list(None).try_collect().await.unwrap();
        assert_eq!(left.len(), 5, "no object deleted after storage takeover");

        // Part 2: restore the original head and verify partial timeout returns Deadline.
        ns_store
            .put(
                &ns_root.join("head.json"),
                fyrr_core::write_contract(&head).into(),
            )
            .await
            .unwrap();
        config.writer.maintenance.step_max_duration =
            fyrr_core::units::ConfigDuration::from_secs(1);
        tokio::time::pause();
        let deadline = StepDeadline::start(&config);
        let inner: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let objects: Vec<_> = (0..70).map(|i| Path::from(format!("d/{i}"))).collect();
        for path in &objects {
            inner.put(path, "x".into()).await.unwrap();
        }
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let hooked = fyrr_reader::storage::hooked::Hooked::new(inner.clone()).on_delete({
            let calls = calls.clone();
            move |inner, location| {
                let call = calls.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
                async move {
                    let res = inner.delete(&location).await.map(|()| location);
                    if call == crate::io::DELETE_CHUNK {
                        tokio::time::advance(std::time::Duration::from_secs(2)).await;
                    }
                    res
                }
            }
        });
        let mut deleted = 0;
        let mut log_read = commit::Read::default();
        let outcome = delete_each(
            &config,
            &lease,
            &mut log_read,
            &head,
            &hooked,
            deadline,
            None,
            futures::stream::iter(objects.into_iter().map(Ok)),
            &mut deleted,
        )
        .await
        .unwrap();
        assert_eq!(outcome, DeleteOutcome::Deadline);
        assert_eq!(deleted, crate::io::DELETE_CHUNK);
        let left: Vec<_> = inner.list(None).try_collect().await.unwrap();
        assert_eq!(left.len(), 70 - crate::io::DELETE_CHUNK);

        tokio::time::resume();
        let _ = lease.release().await;
        std::fs::remove_dir_all(root).unwrap();
    }
}
