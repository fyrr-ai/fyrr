//! Namespace coordination through the existing head lease and conditional writes.

mod step;

use crate::telemetry::{self, HeadWriteStage};
use crate::{Result, WriterError};
use chrono::{DateTime, Utc};
use fyrr_core::config::Config;
use fyrr_core::limits::digest;
use fyrr_core::publication::{Lease, ServingHead};
use fyrr_core::{Contract, SchemaVersion, write_contract};
use fyrr_storage::{StorageError, delete_if_match, namespace_store};
use object_store::path::Path;
use object_store::{ObjectMeta, ObjectStore, ObjectStoreExt, PutMode, PutOptions, UpdateVersion};
use std::collections::BTreeMap;
use std::sync::{Arc, Weak};
use std::time::Duration;
pub(crate) use step::within_step;
// The time of the last renewal is the runtime's, which a test can pause.
use tokio::sync::{Mutex, watch};
use tokio::time::Instant;

/// Stop between renewals, never by cancelling a conditional write whose
/// response may be lost after the store has already committed it.
pub(crate) struct Renewal {
    stop: tokio::sync::oneshot::Sender<()>,
    task: tokio::task::JoinHandle<()>,
}

impl Renewal {
    pub(crate) fn spawn<F, Fut>(interval: Duration, mut renew: F) -> Self
    where
        F: FnMut() -> Fut + Send + 'static,
        Fut: std::future::Future<Output = bool> + Send,
    {
        let (stop, mut stopping) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(async move {
            // Renewals start `interval` apart, counted from the start of the
            // last one: a slow write, as on a busy disk, delays the next
            // renewal only by as much as it outlasts the interval, so the
            // lease lapses only when one renewal takes longer than the TTL.
            let mut ticks =
                tokio::time::interval_at(tokio::time::Instant::now() + interval, interval);
            ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    biased;
                    _ = &mut stopping => break,
                    _ = ticks.tick() => {}
                }
                if !renew().await {
                    break;
                }
            }
        });
        Self { stop, task }
    }

    pub(crate) async fn stop(self) -> Result<()> {
        let _ = self.stop.send(());
        self.task.await.map_err(|_| WriterError::RuntimeUnavailable)
    }
}

pub(crate) fn new_lease(
    previous: Option<&Lease>,
    now: DateTime<Utc>,
    ttl: Duration,
    seed: &[u8],
) -> Result<Lease> {
    Ok(Lease {
        holder: format!("holder-{}", &digest(seed)[7..39]),
        epoch: previous.map_or(Ok(1), |lease| {
            lease
                .epoch
                .checked_add(1)
                .ok_or(WriterError::LeaseEpochOverflow)
        })?,
        expires_at: now + ttl,
    })
}

pub(crate) fn version_of(meta: &ObjectMeta) -> UpdateVersion {
    UpdateVersion {
        e_tag: meta.e_tag.clone(),
        version: meta.version.clone(),
    }
}

/// The version of a stored document that is written again. One of a newer minor
/// holds fields that this build does not know and would drop.
pub(crate) fn rewritten<T: Contract>(found: SchemaVersion) -> Result<SchemaVersion> {
    let current = T::version_for(found);
    if found > current {
        return Err(WriterError::NewerReleaseRequired);
    }
    Ok(current)
}

pub(crate) async fn cas_put<T: Contract>(
    store: &dyn ObjectStore,
    path: &Path,
    document: &T,
    mode: PutMode,
) -> Result<UpdateVersion, object_store::Error> {
    let result = store
        .put_opts(
            path,
            write_contract(document).into(),
            PutOptions {
                mode,
                ..Default::default()
            },
        )
        .await
        .map(Into::into);
    // A test can have the answer come late, as a slow store's does.
    #[cfg(test)]
    tests::answer_late().await;
    result
}

/// A stored document that carries the lease it is held under.
pub(crate) trait Leased: Contract + Clone {
    fn lease(&mut self) -> &mut Option<Lease>;
}
macro_rules! leased {
    ($($document:ty),*) => {$(impl Leased for $document {
        fn lease(&mut self) -> &mut Option<Lease> { &mut self.lease }
    })*};
}
leased!(ServingHead, fyrr_core::connector::CursorState);

/// Ends the live lease of the document at `path`, if there is one, as if it ran
/// out now: `UNIX_EPOCH` would say that its holder gave it back. Only for a
/// caller that knows that the holder is gone or about to end.
async fn end<D: Leased>(store: &dyn ObjectStore, path: &Path) -> Result<()> {
    let object = match store.get(path).await {
        Ok(object) => object,
        Err(object_store::Error::NotFound { .. }) => return Ok(()),
        Err(error) => return Err(error.into()),
    };
    let version = version_of(&object.meta);
    let mut document: D =
        fyrr_storage::parse_stored(&object.bytes().await?, StorageError::PublicationInvalid)?;
    rewritten::<D>(document.schema_version())?;
    let now = fyrr_core::clock::now();
    if let Some(lease) = document.lease()
        && lease.expires_at > now
    {
        lease.expires_at = now;
        cas_put(store, path, &document, PutMode::Update(version)).await?;
    }
    Ok(())
}

/// [`end`]s what a killed folder session and its worker held: the lease of the
/// namespace and those of the cursors. The caller holds the folder's lock, which
/// admits one writer. The worker outlives its session by the time its signal takes,
/// so it can still take a lease after this.
pub(crate) async fn end_killed(config: &Config) -> Result<()> {
    let (store, root) = namespace_store(config)?;
    end::<ServingHead>(store.as_ref(), &root.clone().join("head.json")).await?;
    for source in &config.sources {
        for kind in fyrr_core::connector::SyncKind::ALL {
            let path = crate::sync_lease::cursor_path(&root, &source.id, kind);
            end::<fyrr_core::connector::CursorState>(store.as_ref(), &path).await?;
        }
    }
    Ok(())
}

/// A document held under its lease: as it was last written, the version a write
/// must replace, and the instant its stored expiry is counted from. That instant
/// is taken before the write that stored the expiry, not at its answer, so the
/// local guard never outlives the lease it wrote.
#[derive(Debug)]
pub(crate) struct HeldLease<D> {
    pub(crate) document: D,
    pub(crate) version: UpdateVersion,
    pub(crate) since: Instant,
}

impl<D: Leased> HeldLease<D> {
    /// Writes `document` in `mode`; with `ttl`, its lease runs for `ttl` from now.
    pub(crate) async fn take(
        store: &dyn ObjectStore,
        path: &Path,
        mut document: D,
        mode: PutMode,
        ttl: Option<Duration>,
    ) -> Result<Self, object_store::Error> {
        let since = Instant::now();
        if let (Some(ttl), Some(lease)) = (ttl, document.lease()) {
            lease.expires_at = fyrr_core::clock::now() + ttl;
        }
        let version = cas_put(store, path, &document, mode).await?;
        Ok(Self {
            document,
            version,
            since,
        })
    }

    /// [`take`](Self::take) in place of the held version; without `ttl`, the
    /// lease runs from where it did.
    pub(crate) async fn write(
        &mut self,
        store: &dyn ObjectStore,
        path: &Path,
        document: D,
        ttl: Option<Duration>,
    ) -> Result<(), object_store::Error> {
        let mode = PutMode::Update(self.version.clone());
        let held = Self::take(store, path, document, mode, ttl).await?;
        let since = ttl.map_or(self.since, |_| held.since);
        *self = Self { since, ..held };
        Ok(())
    }

    /// Within `ttl` of `since`, and its stored expiry not past.
    pub(crate) fn live(&mut self, ttl: Duration) -> bool {
        self.since.elapsed() < ttl
            && (self.document.lease())
                .as_ref()
                .is_some_and(|l| l.expires_at > fyrr_core::clock::now())
    }

    /// Renews the lease for `ttl`. A failed write ends it here too.
    pub(crate) async fn renew(
        &mut self,
        store: &dyn ObjectStore,
        path: &Path,
        ttl: Duration,
    ) -> Result<(), object_store::Error> {
        let document = self.document.clone();
        let renewed = self.write(store, path, document, Some(ttl)).await;
        if renewed.is_err()
            && let Some(lease) = self.document.lease()
        {
            lease.expires_at = fyrr_core::clock::now();
        }
        renewed
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HeadStatus {
    Live,
    /// A conditional write was rejected by storage (`412 Precondition Failed`):
    /// guaranteed not committed.
    Rejected,
    /// A conditional write failed ambiguously: storage may have committed it.
    Failed,
    Deleted,
}

#[derive(Debug)]
struct HeldHead {
    held: HeldLease<ServingHead>,
    status: HeadStatus,
    /// Successful publications by this holder, excluding renewals.
    publications: u64,
}

/// The head with no live lease on it, as this build writes it, and the version a
/// write must replace.
#[allow(clippy::print_stderr)]
async fn free_head_on(
    store: Arc<dyn ObjectStore>,
    path: Path,
    namespace: &str,
) -> Result<(Arc<dyn ObjectStore>, Path, UpdateVersion, ServingHead)> {
    let object = store.get(&path).await?;
    let expected = version_of(&object.meta);
    let mut head: ServingHead =
        fyrr_storage::parse_stored(&object.bytes().await?, StorageError::PublicationInvalid)?;
    // Taking a lease alone does not upgrade a legacy head. A writer must
    // preserve any keyed receipts and the published hashing key check.
    rewritten::<ServingHead>(head.schema_version)?;
    head.schema_version = head
        .schema_version
        .max(fyrr_core::publication::PUBLICATION_CONTRACT_VERSION);
    if head.namespace != namespace {
        return Err(WriterError::PublicationNamespaceInvalid);
    }
    if let Some(lease) = &head.lease
        && lease.expires_at > fyrr_core::clock::now()
    {
        // The holder is generated by fyrr; reject external values before logging.
        if lease
            .holder
            .strip_prefix("holder-")
            .is_some_and(|value| fyrr_core::limits::ascii_hex(value, 32))
        {
            eprintln!(
                "writer_busy holder={} expires_at={}",
                lease.holder, lease.expires_at
            );
        }
        return Err(WriterError::CommitterBusy);
    }
    Ok((store, path, expected, head))
}

async fn free_head(
    config: &Config,
) -> Result<(Arc<dyn ObjectStore>, Path, UpdateVersion, ServingHead)> {
    let (store, root) = namespace_store(config)?;
    free_head_on(store, root.join("head.json"), &config.namespace.name).await
}

/// SCIM waits in order. Only the first waiter can ask storage, and it
/// sleeps through a local publication until the holder drops its sender.
/// The stored lease still decides every acquisition, including takeovers.
#[derive(Default)]
struct Local {
    queue: Mutex<()>,
    holder: std::sync::Mutex<Option<watch::Receiver<()>>>,
}

impl Local {
    fn for_namespace(config: &Config) -> Arc<Self> {
        static ACTIVE: std::sync::Mutex<BTreeMap<String, Weak<Local>>> =
            std::sync::Mutex::new(BTreeMap::new());
        let key = fyrr_storage::dataset_uri(config);
        let mut active = ACTIVE
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(local) = active.get(&key).and_then(Weak::upgrade) {
            return local;
        }
        active.retain(|_, local| local.strong_count() > 0);
        let local = Arc::new(Self::default());
        active.insert(key, Arc::downgrade(&local));
        local
    }

    fn holder(&self) -> std::sync::MutexGuard<'_, Option<watch::Receiver<()>>> {
        self.holder
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// A lease that is renewed until it is released.
pub(crate) struct Held {
    lease: Arc<LeaseGuard>,
    keepalive: Renewal,
    _local: (Arc<Local>, watch::Sender<()>),
}
impl Held {
    /// The lease of a caller that publishes content: it also lets the
    /// namespace's sidecars be scanned ([`crate::sidecars::after_acquire`]).
    pub(crate) async fn acquire(config: &Config) -> Result<Self> {
        let held = Self::acquire_unscanned(config).await?;
        if let Ok(head) = held.lease.head().await {
            crate::sidecars::after_acquire(config, &head);
        }
        Ok(held)
    }

    /// Acquire without starting a scan of the served content.
    pub(crate) async fn acquire_unscanned(config: &Config) -> Result<Self> {
        let lease = LeaseGuard::acquire(config).await?;
        Ok(Self::start(lease, Local::for_namespace(config)))
    }

    fn start(lease: Arc<LeaseGuard>, local: Arc<Local>) -> Self {
        let keepalive = lease.keepalive();
        let (sender, receiver) = watch::channel(());
        *local.holder() = Some(receiver);
        Self {
            lease,
            keepalive,
            _local: (local, sender),
        }
    }

    /// Wait only for contention. Never cancel a conditional acquisition:
    /// if it answers late we must still release the lease it took.
    pub(crate) async fn wait_unscanned(config: &Config, deadline: Instant) -> Result<Self> {
        let local = Local::for_namespace(config);
        let _turn = tokio::time::timeout_at(deadline, local.queue.lock())
            .await
            .map_err(|_| WriterError::CommitterBusy)?;
        loop {
            let holder = local.holder().clone();
            if let Some(mut holder) = holder {
                let _ = tokio::time::timeout_at(deadline, holder.changed())
                    .await
                    .map_err(|_| WriterError::CommitterBusy)?;
            }
            if Instant::now() >= deadline {
                return Err(WriterError::CommitterBusy);
            }
            match LeaseGuard::acquire_before(config, Some(deadline)).await {
                Err(WriterError::CommitterBusy) => {
                    let retry = Instant::now() + crate::commit::direct::RETRY;
                    tokio::time::sleep_until(retry.min(deadline)).await;
                }
                Ok(lease) if Instant::now() >= deadline => {
                    let _ = lease.release().await;
                    return Err(WriterError::CommitterBusy);
                }
                result => return result.map(|lease| Self::start(lease, local.clone())),
            }
        }
    }

    pub(crate) fn lease(&self) -> &LeaseGuard {
        &self.lease
    }

    pub(crate) async fn release(self) -> Result<()> {
        self.release_head().await.map(drop)
    }

    /// [`release`](Self::release), and the head it wrote back: see
    /// [`LeaseGuard::release_head`].
    pub(crate) async fn release_head(self) -> Result<Option<ServingHead>> {
        self.keepalive.stop().await?;
        self.lease.release_head().await
    }

    pub(crate) async fn with<T, E, F, Fut>(self, body: F) -> Result<T, E>
    where
        E: From<WriterError>,
        F: FnOnce(Arc<LeaseGuard>) -> Fut,
        Fut: std::future::Future<Output = Result<T, E>>,
    {
        let result = body(self.lease.clone()).await;
        let published = self.lease.published().await;
        let release = self.release().await;
        // Once `body` committed to `head.json`, a failed release does not undo
        // that publication and must not turn a committed result into a retryable error.
        if result.is_ok() && !published {
            release.map_err(E::from)?;
        }
        result
    }
}

#[cfg(test)]
impl LeaseGuard {
    pub(crate) fn swap_store(
        this: &mut Arc<Self>,
        wrap: impl FnOnce(Arc<dyn ObjectStore>) -> Arc<dyn ObjectStore>,
    ) {
        let inner = Arc::get_mut(this).expect("exclusive lease handle in test");
        inner.store = wrap(inner.store.clone());
    }

    pub(crate) async fn lock_state_for_test(&self) -> impl Drop + '_ {
        self.state.lock().await
    }
}

/// A process-local handle to the S3 authority, not another durable state store.
#[derive(Debug)]
pub struct LeaseGuard {
    store: Arc<dyn ObjectStore>,
    path: Path,
    lease: Lease,
    ttl: Duration,
    /// Whether an `object_store::Error::Precondition` on `head.json` is
    /// guaranteed uncommitted (true for local atomic CAS; false for S3 where
    /// `object_store` may internally retry a 5xx/504 with the same `If-Match`
    /// after the first attempt already committed).
    precondition_is_certain: bool,
    state: Mutex<HeldHead>,
    observed: fyrr_storage::ObservedDurability,
}

impl LeaseGuard {
    /// `body` under the lease, for a caller that publishes content: see
    /// [`Held::acquire`].
    pub async fn with<T, E, F, Fut>(config: &Config, body: F) -> Result<T, E>
    where
        E: From<WriterError>,
        F: FnOnce(Arc<Self>) -> Fut,
        Fut: std::future::Future<Output = Result<T, E>>,
    {
        let held = Held::acquire(config).await.map_err(E::from)?;
        held.with(body).await
    }

    /// Run `body` without starting a sidecar scan for a change to rights,
    /// secrets, sources, namespace switches or deletion. A restore scans
    /// what it publishes. A pull starts a scan only if it serves a write.
    pub(crate) async fn with_unscanned<T, E, F, Fut>(config: &Config, body: F) -> Result<T, E>
    where
        E: From<WriterError>,
        F: FnOnce(Arc<Self>) -> Fut,
        Fut: std::future::Future<Output = Result<T, E>>,
    {
        let held = Held::acquire_unscanned(config).await.map_err(E::from)?;
        held.with(body).await
    }

    /// The head, read without taking the lease: a committer that has nothing
    /// to commit never writes it. Fails as `acquire` does while another holds
    /// the lease.
    pub(crate) async fn peek(config: &Config) -> Result<ServingHead> {
        Ok(free_head(config).await?.3)
    }

    #[allow(clippy::too_many_arguments)]
    async fn acquire_on(
        store: Arc<dyn ObjectStore>,
        path: Path,
        namespace: &str,
        observed: fyrr_storage::ObservedDurability,
        ttl: Duration,
        precondition_is_certain: bool,
        holder_tag: &str,
        deadline: Option<Instant>,
    ) -> Result<Arc<Self>> {
        let read = free_head_on(store, path, namespace);
        let (store, path, expected, mut head) = match deadline {
            Some(end) => tokio::time::timeout_at(end, read)
                .await
                .map_err(|_| WriterError::CommitterBusy)??,
            None => read.await?,
        };
        if deadline.is_some_and(|end| Instant::now() >= end) {
            return Err(WriterError::CommitterBusy);
        }
        let now = fyrr_core::clock::now();
        let lease = new_lease(
            head.lease.as_ref(),
            now,
            ttl,
            format!("{holder_tag}:{now:?}").as_bytes(),
        )?;
        head.lease = Some(lease.clone());
        let mode = PutMode::Update(expected);
        let held = HeldLease::take(store.as_ref(), &path, head, mode, Some(ttl))
            .await
            .map_err(|error| match error {
                object_store::Error::Precondition { .. } => WriterError::CommitterBusy,
                _ => WriterError::StorageUnavailable,
            })?;
        Ok(Arc::new(Self {
            observed,
            store,
            path,
            lease,
            ttl,
            precondition_is_certain,
            state: Mutex::new(HeldHead {
                held,
                status: HeadStatus::Live,
                publications: 0,
            }),
        }))
    }

    pub async fn acquire(config: &Config) -> Result<Arc<Self>> {
        Self::acquire_before(config, None).await
    }

    async fn acquire_before(config: &Config, deadline: Option<Instant>) -> Result<Arc<Self>> {
        // Before the lease is taken: a failure after it would leave it held.
        let observed = fyrr_storage::observed_durability(config)?;
        let (store, root) = namespace_store(config)?;
        let ttl = fyrr_storage::lease_ttl();
        let precondition_is_certain = matches!(
            config.storage.backend(),
            Some(fyrr_core::config::StorageBackend::Local { .. })
        );
        let holder_tag = format!("{}:{}", config.namespace.name, std::process::id());
        let guard = Self::acquire_on(
            store,
            root.join("head.json"),
            &config.namespace.name,
            observed,
            ttl,
            precondition_is_certain,
            &holder_tag,
            deadline,
        )
        .await?;
        // Another process may have held the lease since this one wrote, and
        // written other bytes at a path this one recorded.
        fyrr_storage::written::forget(&fyrr_storage::dataset_uri(config));
        Ok(guard)
    }

    pub(crate) fn holder(&self) -> &Lease {
        &self.lease
    }

    fn live(&self, state: &mut HeldHead) -> Result<()> {
        if state.status != HeadStatus::Live || !state.held.live(self.ttl) {
            return Err(WriterError::LeaseLost);
        }
        Ok(())
    }

    pub async fn head(&self) -> Result<ServingHead> {
        let mut state = self.state.lock().await;
        self.live(&mut state)?;
        Ok(state.held.document.clone())
    }

    /// [`head`](Self::head) without its copy: that this holder still holds it.
    pub(crate) async fn check(&self) -> Result<()> {
        self.live(&mut *self.state.lock().await)
    }

    /// [`head`](Self::head), and the stored head still names this holder: a
    /// clock that disagrees with the next holder's cannot keep a lease that
    /// storage gave to another. It returns the stored head.
    pub(crate) async fn held_in_storage(&self) -> Result<ServingHead> {
        self.head().await?;
        self.stored().await.map(|(head, _)| head)
    }

    /// The stored head and its version, while it names this holder.
    async fn stored(&self) -> Result<(ServingHead, UpdateVersion)> {
        let object = self.store.get(&self.path).await?;
        let version = version_of(&object.meta);
        let head: ServingHead =
            fyrr_storage::parse_stored(&object.bytes().await?, StorageError::PublicationInvalid)?;
        if head
            .lease
            .as_ref()
            .is_none_or(|l| l.holder != self.lease.holder || l.epoch != self.lease.epoch)
        {
            return Err(WriterError::LeaseLost);
        }
        Ok((head, version))
    }

    /// Renewals and publication share one CAS token, serialized only in this holder.
    pub async fn publish(&self, mut head: ServingHead) -> Result<()> {
        // The head makes its manifest, policy and identity objects, the
        // envelopes and rejections they record, and everything those were
        // derived from reachable. Other processes wrote some of them. The
        // caller observed them before this call, so flush first: renewals
        // need the state below, and a flush on a busy disk outlasts a lease.
        self.observed.persist().await?;
        #[cfg(test)]
        tests::flushed().await;
        let mut state = self.state.lock().await;
        self.live(&mut state)?;
        head.lease = state.held.document.lease.clone();
        // Enter the uncancellable critical section immediately before the head
        // CAS write so slow flushes or lock waits past a maintenance step
        // deadline can still cancel without starting a late CAS.
        let _publishing = step::enter_critical()?;
        self.write(&mut state, head, HeadWriteStage::Publish)
            .await?;
        state.publications += 1;
        Ok(())
    }

    /// Whether a conditional head write on this lease failed ambiguously
    /// (not `412 Precondition Failed`), so storage may have committed it.
    pub(crate) async fn write_uncertain(&self) -> bool {
        self.state.lock().await.status == HeadStatus::Failed
    }

    /// Whether this lease has already committed a publication to `head.json`.
    pub(crate) async fn published(&self) -> bool {
        self.publications().await != 0
    }

    pub(crate) async fn publications(&self) -> u64 {
        self.state.lock().await.publications
    }

    async fn write(
        &self,
        state: &mut HeldHead,
        head: ServingHead,
        stage: HeadWriteStage,
    ) -> Result<()> {
        let written = (state.held)
            .write(self.store.as_ref(), &self.path, head, None)
            .await;
        written.map_err(|error| {
            state.status = match error {
                object_store::Error::Precondition { .. } if self.precondition_is_certain => {
                    HeadStatus::Rejected
                }
                _ => HeadStatus::Failed,
            };
            telemetry::head_write_failed(stage, &error);
            WriterError::HeadCasFailed
        })
    }

    /// Serialize the final conditional deletion with renewal on the same token.
    pub(crate) async fn delete_head(&self, config: &Config) -> Result<()> {
        let mut state = self.state.lock().await;
        self.live(&mut state)?;
        match delete_if_match(config, "head.json", &state.held.version).await {
            Ok(()) => {
                state.status = HeadStatus::Deleted;
                Ok(())
            }
            Err(error) => {
                state.status = HeadStatus::Failed;
                Err(match error {
                    object_store::Error::Precondition { .. } => WriterError::HeadCasFailed,
                    object_store::Error::NotSupported { .. } => {
                        WriterError::ConditionalDeleteUnsupported
                    }
                    _ => WriterError::StorageUnavailable,
                })
            }
        }
    }

    async fn renew_once(&self) -> bool {
        let mut state = self.state.lock().await;
        if state.status != HeadStatus::Live {
            return false;
        }
        let (store, path, ttl) = (self.store.as_ref(), &self.path, self.ttl);
        let renewed = state.held.live(ttl)
            && (state.held.renew(store, path, ttl).await)
                .inspect_err(|e| telemetry::head_write_failed(HeadWriteStage::Renew, e))
                .is_ok();
        if !renewed {
            state.status = HeadStatus::Failed;
        }
        renewed
    }

    pub(crate) fn keepalive(self: &Arc<Self>) -> Renewal {
        let guard = self.clone();
        Renewal::spawn(guard.ttl / 3, move || {
            let guard = guard.clone();
            async move { guard.renew_once().await }
        })
    }

    pub async fn release(&self) -> Result<()> {
        self.release_head().await.map(drop)
    }

    /// [`release`](Self::release), and the head it wrote back: the stored head
    /// while it names this lease, written under the version it was read at.
    /// None when this holder deleted the head.
    pub(crate) async fn release_head(&self) -> Result<Option<ServingHead>> {
        let mut state = self.state.lock().await;
        if state.status == HeadStatus::Deleted {
            return Ok(None);
        }
        // A publication response may have been lost. Read the S3 authority
        // before release and preserve every pointer it actually published.
        let (mut head, expected) = self.stored().await?;
        state.held.version = expected;
        // Retain the epoch after release so the next holder cannot reuse it. The
        // time tells a lease given back from one that ran out, whose holder may
        // still have a head write in flight.
        if let Some(lease) = &mut head.lease {
            lease.expires_at = DateTime::UNIX_EPOCH;
        }
        self.write(&mut state, head.clone(), HeadWriteStage::Release)
            .await?;
        Ok(Some(head))
    }
}

#[cfg(test)]
mod sim_tests;
#[cfg(test)]
pub(crate) mod tests;

#[cfg(test)]
mod write_and_with_tests {
    use super::*;

    /// `LeaseGuard::write` treats `412 Precondition` as uncommitted only on
    /// backends without internal PUT retries (local); on S3-like backends and
    /// for ambiguous errors, `write_uncertain()` remains `true`.
    #[tokio::test]
    async fn precondition_is_not_uncertain_while_other_write_errors_are() {
        for (label, precondition, certain_backend, expected_uncertain) in [
            ("local-412", true, true, false),
            ("s3-412", true, false, true),
            ("local-503", false, true, true),
        ] {
            let (config, root) = tests::local_config(&format!("write-kind-{label}"));
            let head = tests::put_head(&config).await;
            let mut lease = LeaseGuard::acquire(&config).await.unwrap();
            let store = fyrr_storage::hooked::Hooked::new(lease.store.clone()).on_put(
                move |_inner, path, _payload, _options| async move {
                    Err(if precondition {
                        object_store::Error::Precondition {
                            path: path.to_string(),
                            source: "412".into(),
                        }
                    } else {
                        object_store::Error::Generic {
                            store: "test",
                            source: "503".into(),
                        }
                    })
                },
            );
            let inner = Arc::get_mut(&mut lease).unwrap();
            inner.store = Arc::new(store);
            inner.precondition_is_certain = certain_backend;
            assert_eq!(
                lease.publish(head).await.err(),
                Some(WriterError::HeadCasFailed)
            );
            assert_eq!(lease.write_uncertain().await, expected_uncertain, "{label}");
            std::fs::remove_dir_all(root).unwrap();
        }
    }

    /// `Held::with` preserves a committed result when `body` already published
    /// to `head.json` and `release()` subsequently fails, while still reporting
    /// release failure when `body` published nothing.
    #[tokio::test]
    async fn held_with_preserves_committed_result_when_release_fails() {
        for publish_in_body in [true, false] {
            let (config, root) = tests::local_config(&format!("with-release-{publish_in_body}"));
            tests::put_head(&config).await;
            let mut held = Held::acquire_unscanned(&config).await.unwrap();
            let fail_release = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let armed = fail_release.clone();
            let inner = held.lease.store.clone();
            let hooked = fyrr_storage::hooked::Hooked::new(inner).on_put(
                move |inner, path, payload, options| {
                    let armed = armed.clone();
                    async move {
                        if armed.load(std::sync::atomic::Ordering::Acquire) {
                            return Err(object_store::Error::Generic {
                                store: "test",
                                source: "release failed".into(),
                            });
                        }
                        inner.put_opts(&path, payload, options).await
                    }
                },
            );
            // Stop the keepalive before mutating the lease store, then re-arm it.
            held.keepalive.stop().await.unwrap();
            Arc::get_mut(&mut held.lease).unwrap().store = Arc::new(hooked);
            held.keepalive = held.lease.keepalive();
            let result = held
                .with(|lease| {
                    let fail_release = fail_release.clone();
                    async move {
                        if publish_in_body {
                            let head = lease.head().await?;
                            lease.publish(head).await?;
                        }
                        fail_release.store(true, std::sync::atomic::Ordering::Release);
                        Ok::<_, WriterError>(42u32)
                    }
                })
                .await;
            if publish_in_body {
                assert_eq!(result, Ok(42));
            } else {
                assert_eq!(result, Err(WriterError::HeadCasFailed));
            }
            std::fs::remove_dir_all(root).unwrap();
        }
    }
}
