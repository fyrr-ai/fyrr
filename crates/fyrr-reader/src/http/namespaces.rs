//! The namespaces a request path can name and their opening.
use super::*;

/// Namespaces opened by request path besides the configured one. The least
/// recently used one is closed when another needs the place.
const MAX_OPEN_NAMESPACES: usize = 8;

/// A namespace this reader serves: its configuration, admission and scheduler.
pub(super) struct Served {
    pub(super) config: Arc<Config>,
    pub(super) admission: Arc<admission::Admission>,
    pub(super) service: crate::serve::McpService,
}
impl Served {
    /// The admission of `reader`; every namespace shares the deployment's API keys.
    pub(super) fn admission_of(
        reader: &crate::search::PreparedReader,
        api_keys: crate::storage::HeadCache<fyrr_core::identity::ApiKeysArtifact>,
    ) -> Arc<admission::Admission> {
        Arc::new(admission::Admission::new(
            reader.control_store.clone(),
            reader.control_root.clone(),
            reader.identity_cache.clone(),
            reader.head_cache.clone(),
            api_keys,
        ))
    }
}

/// What admits callers to a prewarm of a namespace that is not open yet.
pub(super) struct Opening {
    pub(super) config: Config,
    pub(super) admission: admission::Admission,
    identities: crate::storage::ArtifactCache<fyrr_core::identity::IndexedIdentity>,
}

/// What a route that names a namespace acts on: the namespace, open, or what
/// admits a caller to a prewarm that is yet to open it.
#[derive(Clone)]
pub(super) enum Named {
    Served(Arc<Served>),
    Opening(Arc<Opening>),
}

/// The namespaces a request path can name: the configured one, always, and
/// others opened on their first request. At most `MAX_OPEN_NAMESPACES` others
/// are open, each with an eighth of the reader's subject-cache budget, inside
/// the configured reader's memory envelope. A namespace that the envelope
/// cannot fund in full closes the least recently used idle one and opens
/// again. All of them keep their mirror in the directory of the configured
/// one, so together they stay inside `reader.mirror_max_bytes`.
pub(super) struct Namespaces {
    /// The configuration the file holds, to which a namespace's name is added.
    process: Arc<Config>,
    budget: crate::generation::MemoryPool,
    api_keys: crate::storage::HeadCache<fyrr_core::identity::ApiKeysArtifact>,
    configured: Arc<Served>,
    open: std::sync::Mutex<Open<Served>>,
    /// The namespaces that a prewarm waits for.
    opening: std::sync::Mutex<BTreeMap<String, Arc<Opening>>>,
    /// One per live namespace, held by its scheduler until it ends.
    slots: Arc<Semaphore>,
    /// Woken when a namespace has ended and returned what it held.
    closed: Arc<tokio::sync::Notify>,
    /// Where a namespace asks for room in the mirror.
    asks: tokio::sync::mpsc::UnboundedSender<(String, Arc<crate::serve::RoomReply>)>,
}
/// A place among the live namespaces. It goes with the scheduler of the
/// namespace, which has stopped by then.
pub(super) struct Slot {
    pub(super) closed: Arc<tokio::sync::Notify>,
    pub(super) _permit: tokio::sync::OwnedSemaphorePermit,
}
impl Drop for Slot {
    fn drop(&mut self) {
        // The scheduler's readers, and the memory they held, are gone by now.
        self.closed.notify_waiters();
    }
}
/// How long a prewarm may wait and keep a namespace awake.
pub(super) fn prewarm_limit() -> Duration {
    #[cfg(feature = "test-store")]
    if let Some(limit) = crate::storage::test_store::preparation_limit() {
        return limit;
    }
    fyrr_core::limits::MAX_PREPARATION
}
/// Open namespaces, least recently used first. Each has one place that
/// concurrent requests share, so a namespace is opened once.
pub(super) type Open<T> = VecDeque<(String, Arc<tokio::sync::OnceCell<Arc<T>>>)>;

/// Closes the least recently used namespace that nothing but `open` holds: not
/// one that is opening, failed to open or serves a request, and not `except`.
/// Its name, if there was one.
pub(super) fn close_idle<T>(open: &mut Open<T>, except: Option<&str>) -> Option<String> {
    let idle = open.iter().position(|(name, cell)| {
        Some(name.as_str()) != except
            && Arc::strong_count(cell) == 1
            && cell
                .get()
                .is_some_and(|served| Arc::strong_count(served) == 1)
    })?;
    open.remove(idle).map(|(name, _)| name)
}

/// The place of `name` in `open`, made most recent. A name without one gets it
/// only with `create`, by dropping the places of failed opens or else closing
/// the least recently used namespace that nothing but `open` holds: not one
/// that is opening or serving a request. `Busy` when there is none.
pub(super) fn place<T>(
    open: &mut Open<T>,
    name: &str,
    create: bool,
    capacity: usize,
) -> Result<Option<Arc<tokio::sync::OnceCell<Arc<T>>>>> {
    let held = open
        .iter()
        .position(|(held, _)| held == name)
        .and_then(|index| open.remove(index));
    let entry = match held {
        Some(entry) => entry,
        None if create => {
            if open.len() >= capacity {
                open.retain(|(_, cell)| Arc::strong_count(cell) > 1 || cell.get().is_some());
            }
            if open.len() >= capacity && close_idle(open, None).is_none() {
                return Err(Busy);
            }
            (name.to_owned(), Arc::default())
        }
        None => return Ok(None),
    };
    let cell = entry.1.clone();
    open.push_back(entry);
    Ok(Some(cell))
}
/// Sets `fyrr_reader_open_namespaces`: the configured namespace, which is
/// always open, and those of `open` that opened, not one whose open is under
/// way or failed.
pub(super) fn report_open<T>(open: &Open<T>) {
    let opened = open.iter().filter(|(_, cell)| cell.get().is_some()).count();
    crate::metrics::set(
        &crate::metrics::OPEN_NAMESPACES,
        &[],
        i64::try_from(opened + 1).unwrap_or(i64::MAX),
    );
}
impl Namespaces {
    pub(super) fn new(
        process: Arc<Config>,
        budget: crate::generation::MemoryPool,
        api_keys: crate::storage::HeadCache<fyrr_core::identity::ApiKeysArtifact>,
        configured: Arc<Served>,
        asks: tokio::sync::mpsc::UnboundedSender<(String, Arc<crate::serve::RoomReply>)>,
    ) -> Self {
        Self {
            process,
            budget,
            api_keys,
            configured,
            asks,
            open: std::sync::Mutex::default(),
            opening: std::sync::Mutex::default(),
            slots: Arc::new(Semaphore::new(MAX_OPEN_NAMESPACES)),
            closed: Arc::default(),
        }
    }
    /// The configuration of the namespace `name`.
    fn config(&self, name: &str) -> Config {
        let mut config = (*self.process).clone();
        name.clone_into(&mut config.namespace.name);
        config
    }
    pub(super) fn cell(
        &self,
        name: &str,
        create: bool,
    ) -> Result<Option<Arc<tokio::sync::OnceCell<Arc<Served>>>>> {
        let mut open = crate::sync::lock(&self.open);
        let cell = place(&mut open, name, create, MAX_OPEN_NAMESPACES);
        report_open(&open);
        cell
    }
    /// Closes the least recently used namespace that serves nothing, except
    /// `except`, logged with `reason`. Whether there was one.
    fn close_idle(&self, except: Option<&str>, reason: &str) -> bool {
        let mut open = crate::sync::lock(&self.open);
        let Some(name) = close_idle(&mut open, except) else {
            return false;
        };
        report_open(&open);
        crate::telemetry::emit(format_args!(
            "telemetry namespace=closed reason={reason} name={name}"
        ));
        true
    }
    /// Makes the room that `requester` asked for in the mirror: closes the
    /// least recently used namespace but it that serves nothing and, once a
    /// namespace has ended, lets the requester warm again. A requester that
    /// has been closed since it asked gets nothing.
    pub(super) async fn make_room(&self, requester: &str, reply: &crate::serve::RoomReply) {
        let open = requester == self.configured.config.namespace.name
            || crate::sync::lock(&self.open)
                .iter()
                .any(|(name, _)| name == requester);
        if !open {
            return;
        }
        let closed = self.closed.notified();
        tokio::pin!(closed);
        closed.as_mut().enable();
        if self.close_idle(Some(requester), "mirror_capacity") {
            // shortcut: any close or the timeout wakes the requester, which may
            // warm before the victim's pins are gone and then close one more
            // namespace than needed; wait for that victim itself if it shows.
            let _ = tokio::time::timeout(IO_TIMEOUT, closed).await;
            reply.made.notify_one();
        } else {
            reply
                .denied
                .store(true, std::sync::atomic::Ordering::Relaxed);
        }
    }
    /// The namespace `name`, if it is open.
    fn opened(&self, name: &str) -> Result<Option<Arc<Served>>> {
        if name == self.configured.config.namespace.name {
            return Ok(Some(self.configured.clone()));
        }
        Ok(self.cell(name, false)?.and_then(|cell| cell.get().cloned()))
    }
    /// The namespace `name`, opened if it is not; `None` when it has no head
    /// or no content. A namespace that cannot be served costs one read of its
    /// head and nothing is kept for it. The open outlives a request that gives
    /// up on it. Whether this request read storage for it comes with it.
    pub(super) async fn get(self: &Arc<Self>, name: &str) -> Result<Option<(Arc<Served>, bool)>> {
        if let Some(served) = self.opened(name)? {
            return Ok(Some((served, false)));
        }
        if crate::storage::unopened_head(&self.config(name))
            .await?
            .is_none_or(|head| head.content.is_none())
        {
            return Ok(None);
        }
        let Some(cell) = self.cell(name, true)? else {
            unreachable!("a place is made on request");
        };
        let (this, name) = (self.clone(), name.to_owned());
        let namespaces = self.clone();
        tokio::spawn(async move {
            let opened = cell
                .get_or_try_init(|| async move {
                    // A namespace that is closing holds its place until it is gone.
                    let permit =
                        tokio::time::timeout(IO_TIMEOUT, this.slots.clone().acquire_owned())
                            .await
                            .map_err(|_| Busy)?
                            .map_err(|_| Busy)?;
                    let config = this.config(&name);
                    // The mirror of the configured namespace: one budget for all.
                    let mirror =
                        crate::search::PreparedReader::mirror_dataset_directory(&this.process)?;
                    let slot = Slot {
                        closed: this.closed.clone(),
                        _permit: permit,
                    };
                    let reader = loop {
                        let reader = crate::search::PreparedReader::open_in(
                            &config,
                            this.budget.clone(),
                            crate::search::AUTHORIZATION_CACHE_MAX_BYTES / MAX_OPEN_NAMESPACES,
                            Some(mirror.clone()),
                        )
                        .await?;
                        let funded = reader.readiness_state();
                        if funded.state != crate::generation::GenerationState::Cold
                            && !funded.cache_degraded
                        {
                            break reader;
                        }
                        // The envelope is shared by every open namespace: one it
                        // cannot fund in full takes the memory of the least
                        // recently used one that serves nothing, once that has ended.
                        let closed = this.closed.notified();
                        tokio::pin!(closed);
                        closed.as_mut().enable();
                        if !this.close_idle(None, "memory_budget") {
                            break reader;
                        }
                        drop(reader);
                        let _ = tokio::time::timeout(IO_TIMEOUT, closed).await;
                    };
                    let config = reader.config.clone();
                    let admission = Served::admission_of(&reader, this.api_keys.clone());
                    let room = crate::serve::Room {
                        name: name.clone(),
                        asks: this.asks.clone(),
                        reply: Arc::default(),
                    };
                    let service =
                        crate::serve::start_guarded(reader, slot, true, Some(room)).await?;
                    Ok(Arc::new(Served {
                        config,
                        admission,
                        service,
                    }))
                })
                .await
                .cloned();
            // Here, not in the caller, which may have stopped waiting.
            if opened.is_ok() {
                report_open(&crate::sync::lock(&namespaces.open));
            }
            opened
        })
        .await
        .map_err(|_| StorageUnavailable)?
        .map(|served| Some((served, true)))
    }
    /// The namespace `name` for a request to prewarm it, which does not wait for
    /// its open: the open one, or what admits callers to one that is not, read
    /// anew when a prewarm that waits for it holds none young enough; `None` as
    /// for [`Self::get`].
    pub(super) async fn named(&self, name: &str) -> Result<Option<Named>> {
        let known = crate::sync::lock(&self.opening).get(name).cloned();
        if let Some(opening) = &known
            && opening.admission.holds_head().await
        {
            return Ok(Some(Named::Opening(opening.clone())));
        }
        if let Some(served) = self.opened(name)? {
            return Ok(Some(Named::Served(served)));
        }
        let config = self.config(name);
        let Some(heads) = crate::storage::HeadCache::first(&config).await? else {
            return Ok(None);
        };
        let identities = known.map_or_else(Default::default, |known| known.identities.clone());
        let (store, root) = crate::storage::unopened_store(&config)?;
        let found = Arc::new(Opening {
            admission: admission::Admission::new(
                store,
                root,
                identities.clone(),
                heads,
                self.api_keys.clone(),
            ),
            config,
            identities,
        });
        if let Some(known) = crate::sync::lock(&self.opening).get_mut(name) {
            known.clone_from(&found);
        }
        Ok(Some(Named::Opening(found)))
    }
    /// Opens a namespace in the background, as a query does, and asks it to
    /// warm, unless a prewarm waits for it already. `Busy` without a place. It
    /// waits no longer than a preparation may take; the open goes on.
    pub(super) fn prewarm(self: &Arc<Self>, asked: &Arc<Opening>) -> Result<()> {
        let until = tokio::time::Instant::now() + prewarm_limit();
        let name = asked.config.namespace.name.clone();
        let mut opening = crate::sync::lock(&self.opening);
        if opening.contains_key(&name) {
            return Ok(());
        }
        let place = self.cell(&name, true)?;
        opening.insert(name.clone(), asked.clone());
        drop(opening);
        let held = Prewarming {
            namespaces: self.clone(),
            name,
        };
        tokio::spawn(async move {
            let Prewarming { namespaces, name } = &held;
            let opened = tokio::time::timeout_at(until, namespaces.get(name)).await;
            drop(place);
            let warming = match opened {
                Ok(Ok(Some((served, _)))) => served.service.prewarm(until),
                Ok(Ok(None)) => return,
                Ok(Err(code)) => Err(code),
                Err(_) => Err(PreparationDeadline),
            };
            if let Err(code) = warming {
                crate::telemetry::emit(format_args!(
                    "telemetry namespace=prewarm_failed reason={code} name={name}"
                ));
            }
        });
        Ok(())
    }
}
/// A prewarm that waits for a namespace to open.
pub(super) struct Prewarming {
    namespaces: Arc<Namespaces>,
    name: String,
}
impl Drop for Prewarming {
    fn drop(&mut self) {
        crate::sync::lock(&self.namespaces.opening).remove(&self.name);
    }
}
