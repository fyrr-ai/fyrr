//! Per-source/per-kind cursor CAS: the lease fences cursor writes, not content publication.
use crate::lease::{HeldLease, new_lease, rewritten, version_of};
use crate::{Result, WriterError};
use fyrr_core::config::Config;
use fyrr_core::connector::{CursorState, SyncKind};
use fyrr_core::parse_contract;
pub(crate) use fyrr_storage::cursor_path;
use fyrr_storage::namespace_store;
use object_store::{ObjectStore, ObjectStoreExt, PutMode, UpdateVersion, path::Path};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;

/// Keep lease failures separate from operation errors with paid-call accounting.
#[derive(Debug, PartialEq)]
pub(crate) enum ScopeError<E> {
    Lease(WriterError),
    Operation(E),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CursorStatus {
    Live,
    /// A conditional progress write failed (possibly ambiguously after storage
    /// committed it): subsequent `state()`, `write()`, and `keepalive()` fail
    /// closed, while `release()` may still release our unchanged version via CAS
    /// without clobbering any committed write.
    Failed,
    /// Renewal failed or release already ran: no further storage writes.
    Lost,
}

#[derive(Debug)]
struct HeldCursor {
    held: HeldLease<CursorState>,
    status: CursorStatus,
}

impl HeldCursor {
    fn live(&mut self, ttl: Duration) -> bool {
        self.status == CursorStatus::Live && self.held.live(ttl)
    }
}

#[derive(Debug)]
pub struct CursorLease {
    store: Arc<dyn ObjectStore>,
    path: Path,
    held: Mutex<HeldCursor>,
    ttl: Duration,
    observed: fyrr_storage::ObservedDurability,
}

/// The lease of no worker, whose generation the next one follows.
fn expired(generation: u64) -> Option<fyrr_core::publication::Lease> {
    (generation > 0).then(|| fyrr_core::publication::Lease {
        holder: String::new(),
        epoch: generation,
        expires_at: chrono::DateTime::UNIX_EPOCH,
    })
}

/// Makes `state` a cursor that confirms the watermark and nothing after it.
fn follow(state: &mut CursorState, log: crate::commit::ChainLog) -> Result<()> {
    state.sequence = log.sequence;
    state.rejection_generation = log
        .rejection_generation
        .checked_add(1)
        .ok_or(WriterError::RejectionGenerationOverflow)?;
    state.last = log.watermark;
    state.lease = expired(log.generation);
    Ok(())
}

impl CursorLease {
    pub(crate) async fn with<T, E, F, Fut>(
        config: &Config,
        source: &str,
        kind: SyncKind,
        body: F,
    ) -> Result<T, ScopeError<E>>
    where
        F: FnOnce(Arc<Self>) -> Fut,
        Fut: std::future::Future<Output = Result<T, E>>,
    {
        let lease = Self::acquire(config, source, kind)
            .await
            .map_err(ScopeError::Lease)?;
        let renewal = lease.keepalive();
        let lease_for_body = lease.clone();
        let result = futures::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(async move {
            body(lease_for_body).await
        }))
        .await;
        let result = match result {
            Ok(result) => result,
            Err(payload) => {
                // Signal stop immediately and give the task a short bounded
                // chance to exit without blocking unwind on stalled I/O.
                let _ = tokio::time::timeout(Duration::from_millis(50), renewal.stop()).await;
                std::panic::resume_unwind(payload);
            }
        };
        let release = async {
            renewal.stop().await?;
            lease.release().await
        }
        .await;
        if result.is_ok() {
            release.map_err(ScopeError::Lease)?;
        }
        result.map_err(ScopeError::Operation)
    }

    /// The stored cursor and its version; `None` before the first read.
    async fn read(
        config: &Config,
        store: &dyn ObjectStore,
        path: &Path,
        source: &str,
        kind: SyncKind,
    ) -> Result<Option<(CursorState, UpdateVersion)>> {
        let object = match store.get(path).await {
            Ok(object) => object,
            Err(object_store::Error::NotFound { .. }) => return Ok(None),
            Err(_) => return Err(WriterError::StorageUnavailable),
        };
        let version = version_of(&object.meta);
        let state = parse_contract::<CursorState>(&object.bytes().await?)
            .map_err(|_| WriterError::CursorInvalid)?;
        if state.namespace != config.namespace.name
            || state.source_id != source
            || state.kind != kind
        {
            return Err(WriterError::CursorInvalid);
        }
        Ok(Some((state, version)))
    }

    /// The stored cursor, read without the lease: a schedule decision that
    /// takes the lease only when it finds the kind possibly due.
    pub(crate) async fn peek(
        config: &Config,
        source: &str,
        kind: SyncKind,
    ) -> Result<Option<CursorState>> {
        let (store, root) = namespace_store(config)?;
        let path = cursor_path(&root, source, kind);
        Ok(Self::read(config, store.as_ref(), &path, source, kind)
            .await?
            .map(|(state, _)| state))
    }

    /// The new permissions cursor of `source`, whose cursor was not there. One
    /// whose chain is left is lost: a new one would confirm a chain without
    /// it, and the source stays blocked until it is purged. A chain that a
    /// concurrent first read left and confirmed meanwhile is not: its cursor is
    /// there now, and this read is `sync_busy`. A new one follows every lease
    /// generation of the log.
    pub(crate) async fn new_permissions_cursor(
        config: &Config,
        store: &dyn ObjectStore,
        path: &Path,
        source: &str,
    ) -> Result<CursorState> {
        let kind = SyncKind::Permissions;
        let log = crate::commit::chain_log(config, source, kind).await?;
        if log.left {
            return Err(
                if Self::read(config, store, path, source, kind)
                    .await?
                    .is_some()
                {
                    WriterError::SyncBusy
                } else {
                    WriterError::PermissionCursorLost
                },
            );
        }
        let mut state = crate::prepare::initial_cursor(config, source, kind);
        if log.watermark.is_some() {
            follow(&mut state, log)?;
        } else {
            state.lease = expired(log.generation);
        }
        Ok(state)
    }

    async fn take_cursor(
        config: &Config,
        store: &dyn ObjectStore,
        path: &Path,
        mut state: CursorState,
        mode: PutMode,
        ttl: Duration,
    ) -> Result<HeldLease<CursorState>> {
        // Keep 2.0 writable by older workers until this source opts in.
        rewritten::<CursorState>(state.schema_version)?;
        let now = fyrr_core::clock::now();
        if state.lease.as_ref().is_some_and(|l| l.expires_at > now) {
            return Err(WriterError::SyncBusy);
        }
        let mut nonce = [0; 16];
        ring::rand::SecureRandom::fill(&ring::rand::SystemRandom::new(), &mut nonce)
            .map_err(|_| WriterError::RuntimeUnavailable)?;
        let mut seed = format!(
            "{}:{}:{}:{now}:",
            state.source_id,
            state.kind.as_str(),
            std::process::id()
        )
        .into_bytes();
        seed.extend_from_slice(&nonce);
        let lease = new_lease(state.lease.as_ref(), now, ttl, &seed)?;
        let holder = lease.holder.clone();
        let epoch = lease.epoch;
        let source = state.source_id.clone();
        let kind = state.kind;
        state.lease = Some(lease);
        let is_create = matches!(mode, PutMode::Create);
        let since = tokio::time::Instant::now();
        match HeldLease::take(store, path, state, mode, Some(ttl)).await {
            Ok(held) => Ok(held),
            Err(error) => {
                // An S3 5xx retry can turn our own committed PutMode::Create
                // into 412/AlreadyExists (or an ambiguous transport error);
                // adopt it if storage holds our unique holder and epoch so
                // caller cleanup and progress stay accurate.
                if is_create
                    && let Ok(Some((existing, version))) =
                        Self::read(config, store, path, &source, kind).await
                    && existing
                        .lease
                        .as_ref()
                        .is_some_and(|l| l.holder == holder && l.epoch == epoch)
                {
                    return Ok(HeldLease {
                        document: existing,
                        version,
                        since,
                    });
                }
                Err(match error {
                    object_store::Error::Precondition { .. }
                    | object_store::Error::AlreadyExists { .. } => WriterError::SyncBusy,
                    _ => WriterError::StorageUnavailable,
                })
            }
        }
    }

    /// Acquires a new content, members or listing cursor of `source`, whose
    /// cursor was not there. A source with nothing in the log starts new. So
    /// does a listing, with no read of the log, while no publication applied
    /// one of its source and none is in flight, as the last holder of the
    /// namespace lease gave it back: an envelope of a lost cursor that has the
    /// ID of its first part fails one read, and the next takes another lease
    /// generation. Otherwise the new cursor confirms what the publication
    /// applied and nothing after it, built and created under a renewed
    /// namespace lease so that no publication moves it meanwhile: the envelopes
    /// a worker left unconfirmed are dead, and the connector reads from the
    /// start again, which the three kinds may. It follows every lease
    /// generation and sequence of the log, and a rejection generation above
    /// every one of the log and its markers, so that no marker rewinds the read
    /// it starts. If releasing the namespace lease fails after this replacement
    /// cursor was created, only this version is deleted (falling back to a
    /// conditional UNIX_EPOCH lease release if conditional delete fails) so no
    /// stale live cursor remains in storage.
    pub(crate) async fn new_reread_cursor(
        config: &Config,
        store: &dyn ObjectStore,
        root: &Path,
        path: &Path,
        source: &str,
        kind: SyncKind,
        ttl: Duration,
    ) -> Result<HeldLease<CursorState>> {
        let mut state = crate::prepare::initial_cursor(config, source, kind);
        let new = if kind == SyncKind::Reconcile
            && let Some(head) = fyrr_storage::optional_head(config).await?
            && head
                .lease
                .as_ref()
                .is_none_or(|lease| lease.expires_at == chrono::DateTime::UNIX_EPOCH)
        {
            crate::commit::taken(config, &head)
                .await?
                .watermark(source, kind)
                .is_none()
        } else {
            let log = crate::commit::chain_log(config, source, kind).await?;
            log.sequence == 0 && log.watermark.is_none()
        };
        if new {
            return Self::take_cursor(config, store, path, state, PutMode::Create, ttl).await;
        }
        let mut created: Option<HeldLease<CursorState>> = None;
        let mut body_err: Option<WriterError> = None;
        let namespace = crate::lease::Held::acquire_unscanned(config).await?;
        let release_result = namespace
            .with(|guard| {
                let (created, body_err) = (&mut created, &mut body_err);
                async move {
                    let step = async {
                        let log = crate::commit::chain_log(config, source, kind).await?;
                        follow(&mut state, log)?;
                        guard.check().await?;
                        Self::take_cursor(config, store, path, state, PutMode::Create, ttl).await
                    }
                    .await;
                    match step {
                        Ok(held) => *created = Some(held),
                        Err(error) => *body_err = Some(error),
                    }
                    Ok::<(), WriterError>(())
                }
            })
            .await;
        if let Err(release_error) = release_result {
            if let Some(mut held) = created {
                let file = fyrr_storage::relative_path(path, root);
                match fyrr_storage::delete_if_match(config, &file, &held.version).await {
                    Ok(())
                    | Err(
                        object_store::Error::NotFound { .. }
                        | object_store::Error::Precondition { .. },
                    ) => {}
                    Err(_) => {
                        // Conditional delete failed or unsupported: release our exact
                        // cursor version via CAS with UNIX_EPOCH so retries are not
                        // locked out with a live lease until TTL.
                        let mut released = held.document.clone();
                        if let Some(lease) = released.lease.as_mut() {
                            lease.expires_at = chrono::DateTime::UNIX_EPOCH;
                            let _ = held.write(store, path, released, None).await;
                        }
                    }
                }
            }
            return Err(release_error);
        }
        if let Some(error) = body_err {
            return Err(error);
        }
        created.ok_or(WriterError::SyncLeaseLost)
    }

    pub async fn acquire(config: &Config, source: &str, kind: SyncKind) -> Result<Arc<Self>> {
        // Before the lease is taken: a failure after it would leave it held.
        let observed = fyrr_storage::observed_durability(config)?;
        let (store, root) = namespace_store(config)?;
        Self::acquire_in(config, observed, store, root, source, kind).await
    }

    async fn acquire_in(
        config: &Config,
        observed: fyrr_storage::ObservedDurability,
        store: Arc<dyn ObjectStore>,
        root: Path,
        source: &str,
        kind: SyncKind,
    ) -> Result<Arc<Self>> {
        let incarnation = crate::commit::sources_allowed(config, store.as_ref(), &root).await?;
        let path = cursor_path(&root, source, kind);
        let ttl = fyrr_storage::lease_ttl();
        let (held, created) = match Self::read(config, store.as_ref(), &path, source, kind).await? {
            Some((state, version)) => (
                Self::take_cursor(
                    config,
                    store.as_ref(),
                    &path,
                    state,
                    PutMode::Update(version),
                    ttl,
                )
                .await?,
                false,
            ),
            None if kind == SyncKind::Permissions => {
                let state =
                    Self::new_permissions_cursor(config, store.as_ref(), &path, source).await?;
                (
                    Self::take_cursor(config, store.as_ref(), &path, state, PutMode::Create, ttl)
                        .await?,
                    true,
                )
            }
            None => (
                Self::new_reread_cursor(config, store.as_ref(), &root, &path, source, kind, ttl)
                    .await?,
                true,
            ),
        };
        let version = held.version.clone();
        let lease = Arc::new(Self {
            observed,
            store: store.clone(),
            path,
            held: Mutex::new(HeldCursor {
                held,
                status: CursorStatus::Live,
            }),
            ttl,
        });
        let post_check = crate::commit::sources_allowed(config, store.as_ref(), &root)
            .await
            .and_then(|after| {
                if after == incarnation {
                    Ok(())
                } else {
                    Err(WriterError::NamespaceChanged)
                }
            });
        if let Err(error) = post_check {
            // A cursor created in a namespace that was deleted or recreated
            // meanwhile would outlive it and be taken for the state of a new
            // incarnation. Only our exact created version goes.
            if created
                && matches!(
                    error,
                    WriterError::NamespaceUnavailable | WriterError::NamespaceChanged
                )
            {
                let file = fyrr_storage::relative_path(&lease.path, &root);
                let _ = fyrr_storage::delete_if_match(config, &file, &version).await;
            } else {
                let _ = lease.release().await;
            }
            return Err(error);
        }
        Ok(lease)
    }
    /// The held cursor, while its lease is live.
    async fn live(&self) -> Result<tokio::sync::MutexGuard<'_, HeldCursor>> {
        let mut held = self.held.lock().await;
        held.live(self.ttl)
            .then_some(held)
            .ok_or(WriterError::SyncLeaseLost)
    }
    pub async fn state(&self) -> Result<CursorState> {
        Ok(self.live().await?.held.document.clone())
    }
    /// Before this worker publishes an envelope: the envelope records the
    /// head it was based on and builds on pending envelopes and shared
    /// objects that other processes wrote.
    pub(crate) async fn persist_observed(&self) -> Result<()> {
        Ok(self.observed.persist().await?)
    }
    pub async fn write(&self, mut state: CursorState) -> Result<()> {
        if !self.held.lock().await.live(self.ttl) {
            return Err(WriterError::SyncLeaseLost);
        }
        // A cursor advances because an envelope exists, possibly one that an
        // earlier worker published without living to flush its name.
        self.persist_observed().await?;
        let mut held = self.live().await?;
        state.lease = held.held.document.lease.clone();
        (held
            .held
            .write(self.store.as_ref(), &self.path, state, Some(self.ttl)))
        .await
        .map_err(|_| {
            held.status = CursorStatus::Failed;
            WriterError::SyncLeaseLost
        })
    }
    pub async fn release(&self) -> Result<()> {
        let mut held = self.held.lock().await;
        if held.status == CursorStatus::Lost || !held.held.live(self.ttl) {
            return Err(WriterError::SyncLeaseLost);
        }
        let mut state = held.held.document.clone();
        let lease = state.lease.as_mut().ok_or(WriterError::SyncLeaseLost)?;
        lease.expires_at = chrono::DateTime::UNIX_EPOCH;
        let released = held
            .held
            .write(self.store.as_ref(), &self.path, state, None)
            .await;
        held.status = CursorStatus::Lost;
        released.map_err(|_| WriterError::SyncLeaseLost)
    }
    async fn renew_once(&self) -> bool {
        let mut held = self.held.lock().await;
        if held.status != CursorStatus::Live {
            return false;
        }
        let (store, ttl) = (self.store.as_ref(), self.ttl);
        let renewed = held.held.live(ttl) && held.held.renew(store, &self.path, ttl).await.is_ok();
        if !renewed {
            held.status = CursorStatus::Lost;
        }
        renewed
    }
    pub(crate) fn keepalive(self: &Arc<Self>) -> crate::lease::Renewal {
        let lease = self.clone();
        crate::lease::Renewal::spawn(self.ttl / 3, move || {
            let lease = lease.clone();
            async move { lease.renew_once().await }
        })
    }
}

pub fn initial_cursor(config: &Config, source: &str, kind: SyncKind) -> CursorState {
    CursorState {
        schema_version: fyrr_core::SchemaVersion::new(2, 0),
        namespace: config.namespace.name.clone(),
        source_id: source.into(),
        kind,
        cursor: None,
        sequence: 0,
        rejection_generation: 0,
        // No read has completed yet: the kind is due at once.
        updated_at: chrono::DateTime::UNIX_EPOCH,
        lease: None,
        last: None,
        last_complete_listing: None,
        pre_index: None,
        pre_index_in_progress: None,
        without_text: None,
        too_large: None,
        unsupported_type: None,
        unread_parts: Default::default(),
        completed_generation: 0,
    }
}

#[cfg(test)]
#[path = "sync_lease_sim_tests.rs"]
mod sim_tests;

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use tokio::time::Instant;

    pub(crate) async fn renewal_finishes_before_release(config: &Config) {
        let mut lease = CursorLease::acquire(config, "renewal", SyncKind::Members)
            .await
            .unwrap();
        let (store, entered, resume) = crate::lease::tests::delayed_store(lease.store.clone());
        let held = Arc::get_mut(&mut lease).unwrap();
        (held.store, held.ttl) = (store, crate::lease::tests::SHORT_TTL);
        let renewal = lease.keepalive();
        crate::lease::tests::finish_held_renewal(renewal, entered, resume).await;
        lease.release().await.unwrap();
        let next = CursorLease::acquire(config, "renewal", SyncKind::Members)
            .await
            .expect("the completed renewal must not leave the cursor leased");
        assert!(next.state().await.unwrap().lease.unwrap().epoch > 1);
        next.release().await.unwrap();
    }

    /// How late the tests below have a cursor write answered.
    const LATE: Duration = Duration::from_secs(20);

    /// The lease is live until the expiry a write counted from `written`
    /// stored, and no longer: its local guard runs from that instant, not
    /// from the late answer.
    async fn lost_at_the_expiry_it_wrote(lease: &CursorLease, written: Instant) {
        tokio::time::sleep_until(written + lease.ttl - Duration::from_millis(1)).await;
        assert!(
            lease.state().await.is_ok(),
            "live before the expiry it wrote"
        );
        tokio::time::sleep_until(written + lease.ttl).await;
        assert!(
            matches!(lease.state().await, Err(WriterError::SyncLeaseLost)),
            "the cursor lease outlived the expiry it wrote"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_late_answered_cursor_acquisition_holds_no_longer_than_the_expiry_it_wrote() {
        let (config, root) = crate::lease::tests::local_config("late-cursor-acquisition");
        crate::lease::tests::put_head(&config).await;
        // The cursor exists, so the acquisition below is one conditional write.
        let first = CursorLease::acquire(&config, "late", SyncKind::Members)
            .await
            .unwrap();
        first.release().await.unwrap();
        let written = Instant::now();
        let lease = crate::lease::tests::answered_late(
            LATE,
            CursorLease::acquire(&config, "late", SyncKind::Members),
        )
        .await
        .unwrap();
        assert_eq!(written.elapsed(), LATE);
        lost_at_the_expiry_it_wrote(&lease, written).await;
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_late_answered_cursor_write_holds_no_longer_than_the_expiry_it_wrote() {
        let (config, root) = crate::lease::tests::local_config("late-cursor-write");
        crate::lease::tests::put_head(&config).await;
        let lease = CursorLease::acquire(&config, "late", SyncKind::Members)
            .await
            .unwrap();
        // Later than the acquisition, so the write moves the expiry on.
        tokio::time::sleep(Duration::from_secs(10)).await;
        let state = lease.state().await.unwrap();
        let written = Instant::now();
        crate::lease::tests::answered_late(LATE, lease.write(state))
            .await
            .unwrap();
        assert_eq!(written.elapsed(), LATE);
        lost_at_the_expiry_it_wrote(&lease, written).await;
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_late_answered_cursor_renewal_holds_no_longer_than_the_expiry_it_wrote() {
        let (config, root) = crate::lease::tests::local_config("late-cursor-renewal");
        crate::lease::tests::put_head(&config).await;
        let mut lease = CursorLease::acquire(&config, "late", SyncKind::Members)
            .await
            .unwrap();
        let (store, entered, resume) = crate::lease::tests::held_store(lease.store.clone(), true);
        Arc::get_mut(&mut lease).unwrap().store = store;
        let renewal = lease.keepalive();
        tokio::time::timeout(lease.ttl, entered.notified())
            .await
            .expect("the renewal reached its write");
        // Its expiry was computed as the write began; the answer comes later.
        let written = Instant::now();
        tokio::time::sleep(LATE).await;
        let stopping = renewal.stop();
        resume.notify_one();
        stopping.await.unwrap();
        lost_at_the_expiry_it_wrote(&lease, written).await;
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn cursor_renewal_finishes_before_release_on_local_storage() {
        let (config, root) = crate::lease::tests::local_config("cursor-renewal");
        crate::lease::tests::put_head(&config).await;
        renewal_finishes_before_release(&config).await;
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    #[ignore = "real cursor lease and RustFS; scripts/ci"]
    async fn scoped_cursor_lease_preserves_error_priority_on_storage() {
        let mut config = fyrr_core::config::parse(
            "[namespace]\nname='cursor-scope'\n[storage]\nuri='s3://cursor-scope'\n[embedding]\nendpoint='http://127.0.0.1:9/v1'\n",
        ).unwrap().config;
        let root = std::env::temp_dir().join(format!(
            "fyrr-cursor-scope-{}-{}",
            std::process::id(),
            fyrr_core::clock::now().timestamp_nanos_opt().unwrap(),
        ));
        config.storage.uri = format!("file://{}", root.display());
        crate::lease::tests::put_head(&config).await;
        for (index, (operation_failed, release_failed)) in
            [(false, false), (true, false), (false, true), (true, true)]
                .into_iter()
                .enumerate()
        {
            let result = CursorLease::with(
                &config,
                &format!("source-{index}"),
                SyncKind::Members,
                |lease| async move {
                    if release_failed {
                        let mut state = lease.state().await.unwrap();
                        state.cursor = Some("changed".into());
                        lease
                            .store
                            .put(&lease.path, fyrr_core::write_contract(&state).into())
                            .await
                            .unwrap();
                    }
                    if operation_failed {
                        Err(WriterError::ProviderFailure)
                    } else {
                        Ok(())
                    }
                },
            )
            .await;
            let expected = if operation_failed {
                Err(ScopeError::Operation(WriterError::ProviderFailure))
            } else if release_failed {
                Err(ScopeError::Lease(WriterError::SyncLeaseLost))
            } else {
                Ok(())
            };
            assert_eq!(
                result, expected,
                "operation_failed={operation_failed}, release_failed={release_failed}"
            );
        }
        std::fs::remove_dir_all(root).unwrap();
    }

    /// A cursor made to follow a chain whose rejection generation is the last
    /// one is refused, not wrapped to a generation an older envelope carries.
    #[test]
    fn a_cursor_cannot_follow_a_chain_at_its_last_rejection_generation() {
        let (config, _) = crate::lease::tests::local_config("follow-limit");
        let mut state = crate::prepare::initial_cursor(&config, "docs", SyncKind::Content);
        let chain = |rejection_generation| crate::commit::ChainLog {
            left: false,
            generation: 0,
            watermark: None,
            sequence: 0,
            rejection_generation,
        };
        assert_eq!(
            follow(&mut state, chain(u32::MAX)).unwrap_err(),
            WriterError::RejectionGenerationOverflow
        );
        follow(&mut state, chain(u32::MAX - 1)).unwrap();
        assert_eq!(state.rejection_generation, u32::MAX);
    }

    async fn rewrite_json(
        config: &Config,
        file: &str,
        change: impl FnOnce(&mut serde_json::Value),
    ) {
        let (store, root) = namespace_store(config).unwrap();
        let path = Path::from(format!("{root}/{file}"));
        let object = store.get(&path).await.unwrap();
        let version = version_of(&object.meta);
        let mut document: serde_json::Value =
            serde_json::from_slice(&object.bytes().await.unwrap()).unwrap();
        change(&mut document);
        store
            .put_opts(
                &path,
                serde_json::to_vec_pretty(&document).unwrap().into(),
                object_store::PutOptions {
                    mode: PutMode::Update(version),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
    }

    /// An early error while building or taking a replacement cursor (such as
    /// epoch or rejection-generation overflow) releases the namespace lease.
    #[tokio::test]
    async fn reread_cursor_releases_namespace_lease_on_early_error() {
        use fyrr_core::envelope::{
            ENVELOPE_CONTRACT_VERSION, EnvelopePayload, MembersPayload, PreparedEnvelope,
            leased_envelope_id,
        };
        for (label, rejection_generation, lease_generation, expected) in [
            (
                "epoch-overflow",
                0u32,
                u64::MAX,
                WriterError::LeaseEpochOverflow,
            ),
            (
                "rejection-overflow",
                u32::MAX,
                1u64,
                WriterError::RejectionGenerationOverflow,
            ),
        ] {
            let (config, root) = crate::lease::tests::local_config(&format!("reread-{label}"));
            crate::lease::tests::put_head(&config).await;
            let (source, kind) = ("replaced", SyncKind::Members);
            let id = leased_envelope_id(
                &config.namespace.name,
                source,
                kind,
                1,
                rejection_generation,
                None,
                lease_generation,
            );
            let (store, namespace) = namespace_store(&config).unwrap();
            let envelope = PreparedEnvelope {
                schema_version: ENVELOPE_CONTRACT_VERSION,
                envelope_id: id.clone(),
                namespace: config.namespace.name.clone(),
                source_id: source.into(),
                kind,
                sequence: 1,
                rejection_generation,
                cursor: fyrr_core::connector::CursorStep {
                    start: None,
                    end: "c1".into(),
                },
                advances_cursor: true,
                base_head: None,
                created_at: fyrr_core::clock::now(),
                lease_generation,
                previous: None,
                payload: EnvelopePayload::Members(MembersPayload {
                    complete_read: true,
                    snapshot_id: "snap-1".into(),
                    snapshot_object: "members/snap-1.json".into(),
                    snapshot_digest: format!("sha256:{}", "0".repeat(64)),
                    part: 0,
                    last: true,
                    principals: 0,
                }),
            };
            store
                .put(
                    &namespace.join("envelopes").join(format!("{id}.json")),
                    fyrr_core::write_contract(&envelope).into(),
                )
                .await
                .unwrap();
            assert_eq!(
                CursorLease::acquire(&config, source, kind).await.err(),
                Some(expected),
                "{label}"
            );
            assert_eq!(
                CursorLease::peek(&config, source, kind).await.unwrap(),
                None
            );
            // The namespace lease must not be leaked after the early error.
            let guard = crate::lease::LeaseGuard::acquire(&config)
                .await
                .expect("namespace lease must be released after early cursor error");
            guard.release().await.unwrap();
            std::fs::remove_dir_all(root).unwrap();
        }
    }

    /// Replacing a lost cursor renews its namespace lease while slow work is in
    /// flight, and if releasing the namespace lease fails, deletes only its own
    /// created cursor version (leaving a newer cursor written by another worker
    /// untouched).
    #[tokio::test(start_paused = true)]
    async fn reread_cursor_renews_namespace_lease_and_deletes_only_own_version_on_release_failure()
    {
        // Part 1: keepalive renews `head.json` during slow replacement acquisition.
        {
            let (config, root) = crate::lease::tests::local_config("reread-keepalive");
            crate::lease::tests::put_head(&config).await;
            let (source, kind) = ("slow", SyncKind::Members);
            let id = fyrr_core::envelope::leased_envelope_id(
                &config.namespace.name,
                source,
                kind,
                1,
                0,
                None,
                0,
            );
            rewrite_json(&config, "head.json", |head| {
                head["rejected_envelope_ids"] = serde_json::json!([id]);
            })
            .await;
            let (store, namespace) = namespace_store(&config).unwrap();
            let head_path = namespace.join("head.json");
            let observer = async {
                // `LeaseGuard::acquire` finishes at t=25s; first keepalive tick fires at t=45s.
                tokio::time::sleep(Duration::from_secs(26)).await;
                let before = store.head(&head_path).await.unwrap().e_tag;
                tokio::time::sleep(Duration::from_secs(20)).await;
                let after = store.head(&head_path).await.unwrap().e_tag;
                (before, after)
            };
            let (taken, (before, after)) = tokio::join!(
                crate::lease::tests::answered_late(
                    Duration::from_secs(25),
                    CursorLease::acquire(&config, source, kind),
                ),
                observer
            );
            assert_ne!(
                before, after,
                "namespace lease keepalive must renew head.json during slow replacement"
            );
            let lease = taken.expect("replacement cursor acquisition succeeds");
            lease.release().await.unwrap();
            std::fs::remove_dir_all(root).unwrap();
        }

        // Part 2: conditional `delete_if_match` removes only our version when
        // namespace release fails and leaves another worker's cursor intact.
        {
            let (config, root) = crate::lease::tests::local_config("reread-delete-if-match");
            crate::lease::tests::put_head(&config).await;
            let (source, kind) = ("replaced", SyncKind::Members);
            let id = fyrr_core::envelope::leased_envelope_id(
                &config.namespace.name,
                source,
                kind,
                1,
                0,
                None,
                0,
            );
            rewrite_json(&config, "head.json", |head| {
                head["rejected_envelope_ids"] = serde_json::json!([id]);
            })
            .await;
            let other = async {
                tokio::time::sleep(Duration::from_secs(30)).await;
                rewrite_json(&config, "head.json", |head| {
                    head["lease"]["expires_at"] = serde_json::to_value(
                        fyrr_core::clock::now() - chrono::TimeDelta::seconds(1),
                    )
                    .unwrap();
                })
                .await;
                let guard = crate::lease::LeaseGuard::acquire(&config).await.unwrap();
                // Overwrite the cursor with a newer version before `taken` cleans up.
                rewrite_json(&config, "cursors/replaced-members.json", |cursor| {
                    cursor["cursor"] = serde_json::json!("newer-worker");
                })
                .await;
                guard
            };
            let (taken, other) = tokio::join!(
                crate::lease::tests::answered_late(
                    Duration::from_secs(20),
                    CursorLease::acquire(&config, source, kind),
                ),
                other
            );
            assert_eq!(taken.err(), Some(WriterError::LeaseLost));
            let stored = CursorLease::peek(&config, source, kind)
                .await
                .unwrap()
                .expect("another worker's newer cursor must not be deleted");
            assert_eq!(stored.cursor.as_deref(), Some("newer-worker"));
            other.release().await.unwrap();
            std::fs::remove_dir_all(root).unwrap();
        }

        // Part 3: an S3 5xx->412 retry on our own `PutMode::Create` adopts our
        // committed cursor so `new_reread_cursor` succeeds cleanly (or cleans
        // it up if releasing the namespace lease fails), and when both cursor
        // creation and namespace release fail, the release error wins.
        {
            let (config, root) = crate::lease::tests::local_config("reread-create-412");
            crate::lease::tests::put_head(&config).await;
            let (source, kind) = ("retry412", SyncKind::Members);
            let id = fyrr_core::envelope::leased_envelope_id(
                &config.namespace.name,
                source,
                kind,
                1,
                0,
                None,
                0,
            );
            rewrite_json(&config, "head.json", |head| {
                head["rejected_envelope_ids"] = serde_json::json!([id]);
            })
            .await;
            let (store, namespace) = namespace_store(&config).unwrap();
            let path = cursor_path(&namespace, source, kind);
            let flaky = fyrr_storage::hooked::Hooked::new(store.clone()).on_put({
                let path = path.clone();
                move |inner, location, payload, options| {
                    let path = path.clone();
                    async move {
                        let result = inner.put_opts(&location, payload, options).await?;
                        if location == path {
                            return Err(object_store::Error::Precondition {
                                path: location.to_string(),
                                source: "simulated 504->412 retry".into(),
                            });
                        }
                        Ok(result)
                    }
                }
            });
            let held = CursorLease::new_reread_cursor(
                &config,
                &flaky,
                &namespace,
                &path,
                source,
                kind,
                Duration::from_secs(60),
            )
            .await
            .expect("self-committed PutMode::Create after 412 retry must be adopted");
            assert!(held.document.lease.is_some());

            // Double failure: cursor already exists (`SyncBusy`) AND namespace lease
            // is taken over before release (`LeaseLost`) -> release error wins.
            let steal = async {
                tokio::time::sleep(Duration::from_secs(21)).await;
                rewrite_json(&config, "head.json", |head| {
                    head["lease"]["expires_at"] = serde_json::to_value(
                        fyrr_core::clock::now() - chrono::TimeDelta::seconds(1),
                    )
                    .unwrap();
                })
                .await;
                crate::lease::LeaseGuard::acquire(&config).await.unwrap()
            };
            let (reread, stolen) = tokio::join!(
                crate::lease::tests::answered_late(
                    Duration::from_secs(20),
                    CursorLease::new_reread_cursor(
                        &config,
                        store.as_ref(),
                        &namespace,
                        &path,
                        source,
                        kind,
                        Duration::from_secs(60),
                    ),
                ),
                steal
            );
            assert_eq!(
                reread.err(),
                Some(WriterError::LeaseLost),
                "namespace release failure must win over body SyncBusy on double failure"
            );
            stolen.release().await.unwrap();
            std::fs::remove_dir_all(root).unwrap();
        }
    }

    /// `CursorLease::release` writes `DateTime::UNIX_EPOCH` and checks
    /// `held.live(self.ttl)`, refusing without touching storage once released or
    /// invalidated by a failed renewal (even while `since.elapsed() < ttl`).
    #[tokio::test(start_paused = true)]
    async fn cursor_release_writes_unix_epoch_and_checks_liveness() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let (config, root) = crate::lease::tests::local_config("cursor-release-epoch");
        crate::lease::tests::put_head(&config).await;
        let mut lease = CursorLease::acquire(&config, "epoch", SyncKind::Members)
            .await
            .unwrap();
        let puts = Arc::new(AtomicUsize::new(0));
        let counter = puts.clone();
        let store = fyrr_storage::hooked::Hooked::new(lease.store.clone()).on_put(
            move |inner, path, payload, options| {
                let counter = counter.clone();
                async move {
                    counter.fetch_add(1, Ordering::SeqCst);
                    inner.put_opts(&path, payload, options).await
                }
            },
        );
        Arc::get_mut(&mut lease).unwrap().store = Arc::new(store);
        lease.release().await.unwrap();
        assert_eq!(puts.load(Ordering::SeqCst), 1);

        let stored = CursorLease::peek(&config, "epoch", SyncKind::Members)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            stored.lease.unwrap().expires_at,
            chrono::DateTime::UNIX_EPOCH
        );
        // Second release fails locally via `CursorStatus::Lost` without touching storage.
        assert_eq!(
            lease.release().await.err(),
            Some(WriterError::SyncLeaseLost)
        );
        assert_eq!(puts.load(Ordering::SeqCst), 1);

        // A lease whose renewal failed while `since.elapsed() < ttl` must also
        // be refused by `release()` without issuing another PUT.
        let mut second = CursorLease::acquire(&config, "epoch", SyncKind::Members)
            .await
            .unwrap();
        let ttl = second.ttl;
        let second_puts = Arc::new(AtomicUsize::new(0));
        let counter = second_puts.clone();
        let store = fyrr_storage::hooked::Hooked::new(second.store.clone()).on_put(
            move |inner, path, payload, options| {
                let counter = counter.clone();
                async move {
                    counter.fetch_add(1, Ordering::SeqCst);
                    inner.put_opts(&path, payload, options).await
                }
            },
        );
        Arc::get_mut(&mut second).unwrap().store = Arc::new(store);
        let renewal = second.keepalive();
        rewrite_json(&config, "cursors/epoch-members.json", |cursor| {
            cursor["cursor"] = serde_json::json!("stolen");
        })
        .await;
        tokio::time::sleep(ttl / 3 + Duration::from_millis(1)).await;
        renewal.stop().await.unwrap();
        let after_failed_renewal = second_puts.load(Ordering::SeqCst);
        assert_eq!(
            second.release().await.err(),
            Some(WriterError::SyncLeaseLost)
        );
        assert_eq!(
            second_puts.load(Ordering::SeqCst),
            after_failed_renewal,
            "release must not touch storage after a failed renewal"
        );
        std::fs::remove_dir_all(root).unwrap();
    }

    /// After an ambiguous cursor write error, `HeldCursor` stays poisoned so
    /// subsequent `state()` and `write()` fail closed without touching storage
    /// again, a keepalive tick exits without downgrading `Failed` to `Lost`,
    /// and `release()` still succeeds via CAS if storage holds our unchanged
    /// version (never clobbering a write whose response was lost).
    #[tokio::test(start_paused = true)]
    async fn failed_cursor_write_poisons_subsequent_state_write_and_release() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

        for committed_before_error in [false, true] {
            let label = if committed_before_error {
                "committed-then-503"
            } else {
                "rejected-503"
            };
            let (config, root) =
                crate::lease::tests::local_config(&format!("cursor-write-poison-{label}"));
            crate::lease::tests::put_head(&config).await;
            let mut lease = CursorLease::acquire(&config, "poison", SyncKind::Members)
                .await
                .unwrap();
            let ttl = lease.ttl;
            let fail_put = Arc::new(AtomicBool::new(true));
            let puts = Arc::new(AtomicUsize::new(0));
            let fail_flag = fail_put.clone();
            let counter = puts.clone();
            let store = fyrr_storage::hooked::Hooked::new(lease.store.clone()).on_put(
                move |inner, path, payload, options| {
                    let fail_flag = fail_flag.clone();
                    let counter = counter.clone();
                    async move {
                        counter.fetch_add(1, Ordering::SeqCst);
                        if fail_flag.load(Ordering::SeqCst) {
                            if committed_before_error {
                                let _ = inner.put_opts(&path, payload, options).await;
                            }
                            return Err(object_store::Error::Generic {
                                store: "test",
                                source: "ambiguous 503".into(),
                            });
                        }
                        inner.put_opts(&path, payload, options).await
                    }
                },
            );
            Arc::get_mut(&mut lease).unwrap().store = Arc::new(store);
            let renewal = lease.keepalive();
            let mut state = lease.state().await.unwrap();
            state.cursor = Some("advanced".into());
            assert_eq!(
                lease.write(state.clone()).await.err(),
                Some(WriterError::SyncLeaseLost),
                "{label}"
            );
            // Storage recovers, and a keepalive tick fires before release:
            // keepalive must stop without turning `Failed` into `Lost`.
            fail_put.store(false, Ordering::SeqCst);
            puts.store(0, Ordering::SeqCst);
            tokio::time::advance(ttl / 3 + Duration::from_millis(1)).await;
            renewal.stop().await.unwrap();
            assert_eq!(
                lease.state().await.err(),
                Some(WriterError::SyncLeaseLost),
                "{label}"
            );
            assert_eq!(
                lease.write(state).await.err(),
                Some(WriterError::SyncLeaseLost),
                "{label}"
            );
            assert_eq!(
                puts.load(Ordering::SeqCst),
                0,
                "{label}: poisoned cursor lease and keepalive must not issue further progress writes"
            );
            if committed_before_error {
                // CAS release must fail and leave the committed progress intact.
                assert_eq!(
                    lease.release().await.err(),
                    Some(WriterError::SyncLeaseLost),
                    "{label}"
                );
                let stored = CursorLease::peek(&config, "poison", SyncKind::Members)
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(stored.cursor.as_deref(), Some("advanced"));
            } else {
                // Storage still holds our unchanged version, so CAS release succeeds
                // with UNIX_EPOCH and unblocks the next sync immediately.
                lease.release().await.unwrap();
                let stored = CursorLease::peek(&config, "poison", SyncKind::Members)
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(
                    stored.lease.unwrap().expires_at,
                    chrono::DateTime::UNIX_EPOCH
                );
            }
            // Any subsequent release fails locally with zero storage writes.
            let after_release = puts.load(Ordering::SeqCst);
            assert_eq!(
                lease.release().await.err(),
                Some(WriterError::SyncLeaseLost),
                "{label}"
            );
            assert_eq!(puts.load(Ordering::SeqCst), after_release, "{label}");
            std::fs::remove_dir_all(root).unwrap();
        }

        // If the namespace is deleted and recreated with a new incarnation
        // between pre- and post-create `sources_allowed` checks, acquisition
        // must fail with `NamespaceChanged` and remove the stale created cursor.
        let (config, root) = crate::lease::tests::local_config("cursor-incarnation-swap");
        crate::lease::tests::put_head(&config).await;
        let (store, ns) = namespace_store(&config).unwrap();
        let observed = fyrr_storage::observed_durability(&config).unwrap();
        let head_path = ns.clone().join("head.json");
        let cursor = cursor_path(&ns, "swap", SyncKind::Permissions);
        let hooked: Arc<dyn ObjectStore> =
            Arc::new(fyrr_storage::hooked::Hooked::new(store.clone()).on_put({
                let head_path = head_path.clone();
                let cursor = cursor.clone();
                move |inner, path, payload, options| {
                    let head_path = head_path.clone();
                    let cursor = cursor.clone();
                    async move {
                        let res = inner.put_opts(&path, payload, options).await?;
                        if path == cursor {
                            let bytes = inner.get(&head_path).await?.bytes().await?;
                            let mut head: fyrr_core::publication::ServingHead =
                                fyrr_core::parse_contract(&bytes).unwrap();
                            head.incarnation = format!("{}-recreated", head.incarnation);
                            inner
                                .put(&head_path, fyrr_core::write_contract(&head).into())
                                .await?;
                        }
                        Ok(res)
                    }
                }
            }));
        assert_eq!(
            CursorLease::acquire_in(
                &config,
                observed,
                hooked,
                ns.clone(),
                "swap",
                SyncKind::Permissions,
            )
            .await
            .err(),
            Some(WriterError::NamespaceChanged)
        );
        assert!(
            store.head(&cursor).await.is_err(),
            "stale cursor created across incarnation swap must be removed"
        );
        std::fs::remove_dir_all(root).unwrap();
    }

    /// A panic inside `CursorLease::with` stops and joins the background
    /// renewal task during unwind instead of leaking it.
    #[test]
    fn scoped_cursor_lease_stops_renewal_on_panic() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let (config, root) = crate::lease::tests::local_config("cursor-with-panic");
        rt.block_on(crate::lease::tests::put_head(&config));
        let weak = std::sync::OnceLock::new();
        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = rt.block_on(CursorLease::with(
                &config,
                "panic",
                SyncKind::Members,
                |lease| {
                    weak.set(Arc::downgrade(&lease)).unwrap();
                    async move {
                        let _keep = lease;
                        panic!("simulated worker panic");
                        #[allow(unreachable_code)]
                        Ok::<(), WriterError>(())
                    }
                },
            ));
        }));
        assert!(panicked.is_err());
        assert_eq!(
            weak.get().unwrap().strong_count(),
            0,
            "renewal task must be stopped and dropped on unwind"
        );
        std::fs::remove_dir_all(root).unwrap();
    }
}
