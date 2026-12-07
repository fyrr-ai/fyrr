//! Per-source/per-kind cursor CAS: the lease fences cursor writes, not content publication.
use crate::lease::{HeldLease, new_lease, rewritten, version_of};
use crate::{Result, WriterError};
use fyrr_core::config::Config;
use fyrr_core::connector::{CursorState, SyncKind};
use fyrr_core::parse_contract;
use fyrr_reader::storage::namespace_store;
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

#[derive(Debug)]
pub struct CursorLease {
    store: Arc<dyn ObjectStore>,
    path: Path,
    held: Mutex<HeldLease<CursorState>>,
    ttl: Duration,
    observed: fyrr_reader::storage::ObservedDurability,
}
pub(crate) fn cursor_path(root: &Path, source: &str, kind: SyncKind) -> Path {
    root.clone()
        .join("cursors")
        .join(format!("{source}-{}.json", kind.as_str()))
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
    pub(crate) fn with<T, E>(
        rt: &tokio::runtime::Runtime,
        config: &Config,
        source: &str,
        kind: SyncKind,
        body: impl FnOnce(&Arc<Self>) -> Result<T, E>,
    ) -> Result<T, ScopeError<E>> {
        let lease = rt
            .block_on(Self::acquire(config, source, kind))
            .map_err(ScopeError::Lease)?;
        let renewal = {
            let _entered = rt.enter();
            lease.keepalive()
        };
        let result = body(&lease);
        let release = rt.block_on(async {
            renewal.stop().await?;
            lease.release().await
        });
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

    /// The new content, members or listing cursor of `source`, whose cursor was
    /// not there, and the namespace lease it is written under when it replaces a
    /// lost one. A source with nothing in the log starts new. So does a listing,
    /// with no read of the log, while no publication applied one of its source
    /// and none is in flight, as the last holder of the namespace lease gave it
    /// back: an envelope of a lost cursor that has the ID of its first part
    /// fails one read, and the next takes another lease generation. Otherwise
    /// the new cursor confirms what the publication applied and nothing after
    /// it, read under the namespace lease so that no publication moves it
    /// meanwhile: the envelopes a worker left unconfirmed are dead, and the
    /// connector reads from the start again, which the three kinds may. It follows every lease
    /// generation and sequence of the log, and a rejection generation above
    /// every one of the log and its markers, so that no marker rewinds the
    /// read it starts.
    pub(crate) async fn new_reread_cursor(
        config: &Config,
        source: &str,
        kind: SyncKind,
    ) -> Result<(CursorState, Option<Arc<crate::lease::LeaseGuard>>)> {
        let mut state = crate::prepare::initial_cursor(config, source, kind);
        let new = if kind == SyncKind::Reconcile
            && let Some(head) = fyrr_reader::storage::optional_head(config).await?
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
            return Ok((state, None));
        }
        let guard = crate::lease::LeaseGuard::acquire(config).await?;
        let built = async {
            let log = crate::commit::chain_log(config, source, kind).await?;
            follow(&mut state, log)?;
            Ok(state)
        }
        .await;
        match built {
            Ok(state) => Ok((state, Some(guard))),
            Err(error) => {
                let _ = guard.release().await;
                Err(error)
            }
        }
    }

    pub async fn acquire(config: &Config, source: &str, kind: SyncKind) -> Result<Arc<Self>> {
        // Before the lease is taken: a failure after it would leave it held.
        let observed = fyrr_reader::storage::observed_durability(config)?;
        let (store, root) = namespace_store(config)?;
        crate::commit::sources_allowed(config, store.as_ref(), &root).await?;
        let path = cursor_path(&root, source, kind);
        let mut namespace = None;
        let (mut state, mode) =
            match Self::read(config, store.as_ref(), &path, source, kind).await? {
                Some((state, version)) => (state, PutMode::Update(version)),
                None if kind == SyncKind::Permissions => (
                    Self::new_permissions_cursor(config, store.as_ref(), &path, source).await?,
                    PutMode::Create,
                ),
                None => {
                    let (state, guard) = Self::new_reread_cursor(config, source, kind).await?;
                    namespace = guard;
                    (state, PutMode::Create)
                }
            };
        let created = matches!(mode, PutMode::Create);
        state.schema_version = rewritten::<CursorState>(state.schema_version)?;
        let now = fyrr_core::clock::now();
        if state.lease.as_ref().is_some_and(|l| l.expires_at > now) {
            return Err(WriterError::SyncBusy);
        }
        let ttl = fyrr_reader::storage::lease_ttl();
        state.lease = Some(new_lease(
            state.lease.as_ref(),
            now,
            ttl,
            format!("{source}:{}:{}:{now}", kind.as_str(), std::process::id()).as_bytes(),
        )?);
        let result = HeldLease::take(store.as_ref(), &path, state, mode, Some(ttl))
            .await
            .map_err(|e| match e {
                object_store::Error::Precondition { .. }
                | object_store::Error::AlreadyExists { .. } => WriterError::SyncBusy,
                _ => WriterError::StorageUnavailable,
            });
        // A replaced cursor is written before publication may move again.
        let released = match namespace {
            Some(namespace) => namespace.release().await,
            None => Ok(()),
        };
        // A failed release is answered before a failed cursor write, as before.
        let held = result.map_err(|error| released.err().unwrap_or(error))?;
        let version = held.version.clone();
        let lease = Arc::new(Self {
            observed,
            store: store.clone(),
            path,
            held: Mutex::new(held),
            ttl,
        });
        // A failed release gives back the cursor lease taken, as a refusal does.
        let allowed = match released {
            Ok(()) => crate::commit::sources_allowed(config, store.as_ref(), &root).await,
            Err(error) => Err(error),
        };
        if let Err(error) = allowed {
            // A cursor created in a namespace that was deleted meanwhile would
            // outlive it and be taken for the state of a new one. Only this
            // cursor goes: a new incarnation may have written its own.
            if created && error == WriterError::NamespaceUnavailable {
                let file = fyrr_reader::storage::relative_path(&lease.path, &root);
                let _ = fyrr_reader::storage::delete_if_match(config, &file, &version).await;
            } else {
                let _ = lease.release().await;
            }
            return Err(error);
        }
        Ok(lease)
    }
    /// The held cursor, while its lease is live.
    async fn live(&self) -> Result<tokio::sync::MutexGuard<'_, HeldLease<CursorState>>> {
        let mut held = self.held.lock().await;
        held.live(self.ttl)
            .then_some(held)
            .ok_or(WriterError::SyncLeaseLost)
    }
    pub async fn state(&self) -> Result<CursorState> {
        Ok(self.live().await?.document.clone())
    }
    /// Before this worker publishes an envelope: the envelope records the
    /// head it was based on and builds on pending envelopes and shared
    /// objects that other processes wrote.
    pub(crate) async fn persist_observed(&self) -> Result<()> {
        Ok(self.observed.persist().await?)
    }
    pub async fn write(&self, mut state: CursorState) -> Result<()> {
        // A cursor advances because an envelope exists, possibly one that an
        // earlier worker published without living to flush its name.
        self.persist_observed().await?;
        let mut held = self.live().await?;
        state.lease = held.document.lease.clone();
        (held.write(self.store.as_ref(), &self.path, state, Some(self.ttl)))
            .await
            .map_err(|_| WriterError::SyncLeaseLost)
    }
    pub async fn release(&self) -> Result<()> {
        let mut held = self.held.lock().await;
        if held.since.elapsed() >= self.ttl {
            return Err(WriterError::SyncLeaseLost);
        }
        let mut state = held.document.clone();
        let lease = state.lease.as_mut().ok_or(WriterError::SyncLeaseLost)?;
        lease.expires_at = fyrr_core::clock::now();
        (held.write(self.store.as_ref(), &self.path, state, None))
            .await
            .map_err(|_| WriterError::SyncLeaseLost)
    }
    pub(crate) fn keepalive(self: &Arc<Self>) -> crate::lease::Renewal {
        let lease = self.clone();
        crate::lease::Renewal::spawn(self.ttl / 3, move || {
            let lease = lease.clone();
            async move {
                let mut held = lease.held.lock().await;
                let (store, ttl) = (lease.store.as_ref(), lease.ttl);
                held.live(ttl) && held.renew(store, &lease.path, ttl).await.is_ok()
            }
        })
    }
}

pub fn initial_cursor(config: &Config, source: &str, kind: SyncKind) -> CursorState {
    CursorState {
        schema_version: fyrr_core::connector::CURSOR_CONTRACT_VERSION,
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
        completed_generation: 0,
    }
}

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
    /// from the late answer (#399, N94).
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

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cursor_renewal_finishes_before_release_on_local_storage() {
        let (config, root) = crate::lease::tests::local_config("cursor-renewal");
        crate::lease::tests::put_head(&config).await;
        renewal_finishes_before_release(&config).await;
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    #[ignore = "real cursor lease and RustFS; scripts/ci"]
    fn scoped_cursor_lease_preserves_error_priority_on_storage() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let mut config = fyrr_core::config::parse(
            "[namespace]\nname='cursor-scope'\n[storage]\nuri='s3://cursor-scope'\n[embedding]\nendpoint='http://127.0.0.1:9/v1'\n",
        ).unwrap().config;
        let root = std::env::temp_dir().join(format!(
            "fyrr-cursor-scope-{}-{}",
            std::process::id(),
            fyrr_core::clock::now().timestamp_nanos_opt().unwrap(),
        ));
        config.storage.uri = format!("file://{}", root.display());
        rt.block_on(crate::lease::tests::put_head(&config));
        for (index, (operation_failed, release_failed)) in
            [(false, false), (true, false), (false, true), (true, true)]
                .into_iter()
                .enumerate()
        {
            let result = CursorLease::with(
                &rt,
                &config,
                &format!("source-{index}"),
                SyncKind::Members,
                |lease| {
                    if release_failed {
                        let mut state = rt.block_on(lease.state()).unwrap();
                        state.cursor = Some("changed".into());
                        rt.block_on(
                            lease
                                .store
                                .put(&lease.path, fyrr_core::write_contract(&state).into()),
                        )
                        .unwrap();
                    }
                    if operation_failed {
                        Err(WriterError::ProviderFailure)
                    } else {
                        Ok(())
                    }
                },
            );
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
}
