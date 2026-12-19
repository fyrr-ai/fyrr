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
    pub(super) room_reply: Option<Arc<crate::serve::RoomReply>>,
}
impl Served {
    pub(super) fn is_live(&self) -> bool {
        !self.service.is_closed()
    }
    /// The admission of `reader`; every namespace shares the deployment's API keys.
    pub(super) fn admission_of(
        reader: &crate::search::PreparedReader,
        api_keys: crate::head_cache::HeadCache<fyrr_core::identity::ApiKeysArtifact>,
    ) -> Arc<admission::Admission> {
        let mut admission = admission::Admission::new(
            reader.control_store.clone(),
            reader.namespace.control_root.clone(),
            reader.namespace.identity_cache.clone(),
            reader.namespace.head_cache.clone(),
            api_keys,
        );
        admission.s3_listing = reader
            .namespace
            .s3_listing
            .clone()
            .map(|listing| (listing, reader.namespace.mirror.clone()));
        Arc::new(admission)
    }
}

/// What admits callers to a prewarm of a namespace that is not open yet.
pub(super) struct Opening {
    pub(super) config: Config,
    pub(super) admission: admission::Admission,
    identities: crate::head_cache::ArtifactCache<fyrr_core::identity::IndexedIdentity>,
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
    api_keys: crate::head_cache::HeadCache<fyrr_core::identity::ApiKeysArtifact>,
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
    if let Some(limit) = fyrr_storage::test_store::preparation_limit() {
        return limit;
    }
    fyrr_core::limits::MAX_PREPARATION
}
/// One open attempt. Only successes remain in the namespace map.
pub(super) type OpenCell<T> = Arc<tokio::sync::OnceCell<Result<Arc<T>>>>;

fn ready<T>(cell: &OpenCell<T>) -> Option<&Arc<T>> {
    cell.get()?.as_ref().ok()
}

/// One entry in [`Open`].
pub(super) type OpenEntry<T> = (String, OpenCell<T>);
/// Open namespaces, least recently used first. Each has one place that
/// concurrent requests share, so a namespace is opened once.
pub(super) type Open<T> = VecDeque<OpenEntry<T>>;

/// Removes initialized entries that are no longer live, returning them so the
/// caller drops them outside the lock.
fn evict_closed<T>(open: &mut Open<T>, live: &impl Fn(&T) -> bool) -> Vec<OpenEntry<T>> {
    let mut evicted = Vec::new();
    let mut index = 0;
    while index < open.len() {
        if ready(&open[index].1).is_some_and(|served| !live(served)) {
            if let Some(entry) = open.remove(index) {
                evicted.push(entry);
            }
        } else {
            index += 1;
        }
    }
    evicted
}

/// Closes the least recently used live namespace that nothing but `open` holds:
/// not one that is opening, failed to open, already closed or serves a request,
/// and not `except`. Returns the removed entry so the caller drops it outside
/// the lock.
pub(super) fn close_idle<T>(
    open: &mut Open<T>,
    except: Option<&str>,
    live: impl Fn(&T) -> bool,
) -> Option<OpenEntry<T>> {
    let idle = open.iter().position(|(name, cell)| {
        Some(name.as_str()) != except
            && Arc::strong_count(cell) == 1
            && ready(cell).is_some_and(|served| live(served) && Arc::strong_count(served) == 1)
    })?;
    open.remove(idle)
}

/// The place of `name` in `open`, made most recent, along with any evicted
/// entries to drop outside the lock. An initialized entry that is no longer
/// live is evicted rather than reused. A name without one gets it only with
/// `create`, by dropping closed entries or failed opens or else closing the
/// least recently used live namespace that nothing but `open` holds: not one
/// that is opening or serving a request. `Busy` when there is none.
pub(super) fn place<T>(
    open: &mut Open<T>,
    name: &str,
    create: bool,
    capacity: usize,
    live: impl Fn(&T) -> bool,
) -> (Result<Option<OpenCell<T>>>, Vec<OpenEntry<T>>) {
    let mut evicted = Vec::new();
    let held = open
        .iter()
        .position(|(held, _)| held == name)
        .and_then(|index| open.remove(index));
    let held = match held {
        Some(entry) if ready(&entry.1).is_some_and(|served| !live(served)) => {
            evicted.push(entry);
            None
        }
        other => other,
    };
    let entry = match held {
        Some(entry) => entry,
        None if create => {
            if open.len() >= capacity {
                evicted.extend(evict_closed(open, &live));
            }
            if open.len() >= capacity {
                let mut index = 0;
                while index < open.len() {
                    if Arc::strong_count(&open[index].1) == 1 && open[index].1.get().is_none() {
                        if let Some(entry) = open.remove(index) {
                            evicted.push(entry);
                        }
                    } else {
                        index += 1;
                    }
                }
            }
            if open.len() >= capacity {
                let Some(closed) = close_idle(open, None, &live) else {
                    return (Err(Busy), evicted);
                };
                evicted.push(closed);
            }
            (name.to_owned(), Arc::default())
        }
        None => return (Ok(None), evicted),
    };
    let cell = entry.1.clone();
    open.push_back(entry);
    (Ok(Some(cell)), evicted)
}
/// How many dynamic namespaces in `open` have finished opening.
fn open_count<T>(open: &Open<T>) -> usize {
    open.iter()
        .filter(|(_, cell)| ready(cell).is_some())
        .count()
}
/// Sets `fyrr_reader_open_namespaces`: the configured namespace, which is
/// always open, and `opened` dynamic namespaces.
fn report_open_count(opened: usize) {
    crate::metrics::set(
        &crate::metrics::OPEN_NAMESPACES,
        &[],
        i64::try_from(opened + 1).unwrap_or(i64::MAX),
    );
}
#[derive(Clone, Copy, PartialEq, Eq)]
enum CloseOutcome {
    Closed,
    EvictedDead,
    None,
}

impl Namespaces {
    pub(super) fn new(
        process: Arc<Config>,
        budget: crate::generation::MemoryPool,
        api_keys: crate::head_cache::HeadCache<fyrr_core::identity::ApiKeysArtifact>,
        configured: Arc<Served>,
        asks: tokio::sync::mpsc::UnboundedSender<(String, Arc<crate::serve::RoomReply>)>,
    ) -> Self {
        report_open_count(0);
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
    pub(super) fn cell(&self, name: &str, create: bool) -> Result<Option<OpenCell<Served>>> {
        let (cell, evicted) = {
            let mut open = crate::sync::lock(&self.open);
            let before = open_count(&open);
            let (cell, evicted) = place(
                &mut open,
                name,
                create,
                MAX_OPEN_NAMESPACES,
                Served::is_live,
            );
            let after = open_count(&open);
            if after != before {
                report_open_count(after);
            }
            (cell, evicted)
        };
        drop(evicted);
        cell
    }
    fn finish_close(
        closed: Option<OpenEntry<Served>>,
        evicted: Vec<OpenEntry<Served>>,
        reason: &str,
    ) -> CloseOutcome {
        let evicted_any = !evicted.is_empty();
        drop(evicted);
        let Some((name, cell)) = closed else {
            return if evicted_any {
                CloseOutcome::EvictedDead
            } else {
                CloseOutcome::None
            };
        };
        drop(cell);
        crate::telemetry::emit(format_args!(
            "telemetry namespace=closed reason={reason} name={name}"
        ));
        CloseOutcome::Closed
    }
    /// Closes the least recently used namespace that serves nothing, except
    /// `except`, logged with `reason`.
    fn close_idle(&self, except: Option<&str>, reason: &str) -> CloseOutcome {
        let (closed, evicted) = {
            let mut open = crate::sync::lock(&self.open);
            let before = open_count(&open);
            let evicted = evict_closed(&mut open, &Served::is_live);
            // If dead entries were evicted, let their teardown free resources
            // before evicting a healthy LRU namespace.
            let closed = if evicted.is_empty() {
                close_idle(&mut open, except, Served::is_live)
            } else {
                None
            };
            let after = open_count(&open);
            if after != before {
                report_open_count(after);
            }
            (closed, evicted)
        };
        Self::finish_close(closed, evicted, reason)
    }
    /// Makes the room that `requester` asked for in the mirror: closes the
    /// least recently used namespace but it that serves nothing and, once a
    /// namespace has ended, lets the requester warm again. A requester that
    /// has been closed since it asked gets nothing.
    pub(super) async fn make_room(&self, requester: &str, reply: &Arc<crate::serve::RoomReply>) {
        let closed_notify = self.closed.notified();
        tokio::pin!(closed_notify);
        closed_notify.as_mut().enable();
        let outcome = {
            let mut open = crate::sync::lock(&self.open);
            let matches_requester = |served: &Served| {
                served.is_live()
                    && served
                        .room_reply
                        .as_ref()
                        .is_some_and(|own| Arc::ptr_eq(own, reply))
            };
            let requester_open = (requester == self.configured.config.namespace.name
                && matches_requester(&self.configured))
                || open.iter().any(|(name, cell)| {
                    name == requester
                        && ready(cell).is_some_and(|served| matches_requester(served.as_ref()))
                });
            if !requester_open {
                // Setting `denied` is harmless for a dead requester and allows
                // a still-opening scheduler to retry once its cell is populated.
                reply
                    .denied
                    .store(true, std::sync::atomic::Ordering::Relaxed);
                return;
            }
            let before = open_count(&open);
            let evicted = evict_closed(&mut open, &Served::is_live);
            let closed = if evicted.is_empty() {
                close_idle(&mut open, Some(requester), Served::is_live)
            } else {
                None
            };
            let after = open_count(&open);
            if after != before {
                report_open_count(after);
            }
            (closed, evicted)
        };
        match Self::finish_close(outcome.0, outcome.1, "mirror_capacity") {
            CloseOutcome::Closed => {
                // shortcut: any close or the timeout wakes the requester, which may
                // warm before the victim's pins are gone and then close one more
                // namespace than needed; wait for that victim itself if it shows.
                let _ = tokio::time::timeout(IO_TIMEOUT, closed_notify).await;
                reply.made.notify_one();
            }
            CloseOutcome::EvictedDead | CloseOutcome::None => {
                reply
                    .denied
                    .store(true, std::sync::atomic::Ordering::Relaxed);
            }
        }
    }
    /// The namespace `name`, if it is open.
    fn opened(&self, name: &str) -> Result<Option<Arc<Served>>> {
        if name == self.configured.config.namespace.name {
            return Ok(Some(self.configured.clone()));
        }
        Ok(self
            .cell(name, false)?
            .and_then(|cell| ready(&cell).cloned())
            .filter(|served| served.is_live()))
    }
    /// The namespace `name`, opened if it is not; `None` when it has no head
    /// or no content. A namespace that cannot be served costs one read of its
    /// head and nothing is kept for it. The open outlives a request that gives
    /// up on it. Whether this request read storage for it comes with it.
    pub(super) async fn get(self: &Arc<Self>, name: &str) -> Result<Option<(Arc<Served>, bool)>> {
        if let Some(served) = self.opened(name)? {
            return Ok(Some((served, false)));
        }
        if fyrr_storage::unopened_head(&self.process.named(name))
            .await?
            .is_none_or(|head| head.content.is_none())
        {
            return Ok(None);
        }
        let Some(cell) = self.cell(name, true)? else {
            unreachable!("a place is made on request");
        };
        let (this, name) = (self.clone(), name.to_owned());
        tokio::spawn(async move {
            let opened = cell
                .get_or_init(|| async {
                    this.open_one(name).await.inspect_err(|_| {
                        // Publish the error to existing waiters, but let a new
                        // request retry immediately, even if a waiter cancelled.
                        crate::sync::lock(&this.open).retain(|(_, held)| !Arc::ptr_eq(held, &cell));
                    })
                })
                .await;
            // The caller may have stopped waiting.
            if opened.is_ok() {
                report_open_count(open_count(&crate::sync::lock(&this.open)));
            }
            opened.clone()
        })
        .await
        .map_err(|_| StorageUnavailable)?
        .map(|served| Some((served, true)))
    }

    async fn open_one(&self, name: String) -> Result<Arc<Served>> {
        // A namespace that is closing holds its place until it is gone.
        let permit = tokio::time::timeout(IO_TIMEOUT, self.slots.clone().acquire_owned())
            .await
            .map_err(|_| Busy)?
            .map_err(|_| Busy)?;
        let config = Arc::new(self.process.named(&name));
        // The mirror of the configured namespace: one budget for all.
        let mirror = crate::search::PreparedReader::mirror_dataset_directory(&self.process)?;
        let slot = Slot {
            closed: self.closed.clone(),
            _permit: permit,
        };
        let reader = loop {
            let reader = match crate::search::PreparedReader::open_in(
                config.clone(),
                self.budget.clone(),
                crate::generation::AUTHORIZATION_CACHE_MAX_BYTES / MAX_OPEN_NAMESPACES,
                Some(mirror.clone()),
            )
            .await
            {
                Ok(reader) => {
                    let funded = reader.readiness_state();
                    if funded.state != crate::generation::GenerationState::Cold
                        && !funded.cache_degraded
                    {
                        break reader;
                    }
                    Some(reader)
                }
                // Even the cold claim needs room. Only temporary
                // pressure can improve when an idle reader stops.
                Err(PreparationBudgetExhausted) => None,
                Err(error) => return Err(error),
            };
            // The envelope is shared by every open namespace: one it
            // cannot fund in full takes the memory of the least
            // recently used one that serves nothing, once that has ended.
            let closed = self.closed.notified();
            tokio::pin!(closed);
            closed.as_mut().enable();
            match self.close_idle(None, "memory_budget") {
                CloseOutcome::Closed => {
                    drop(reader);
                    let _ = tokio::time::timeout(IO_TIMEOUT, closed).await;
                }
                CloseOutcome::EvictedDead => {}
                CloseOutcome::None => break reader.ok_or(Busy)?,
            }
        };
        let admission = Served::admission_of(&reader, self.api_keys.clone());
        let reply: Arc<crate::serve::RoomReply> = Arc::default();
        let room = crate::serve::Room {
            name,
            asks: self.asks.clone(),
            reply: reply.clone(),
        };
        let service = crate::serve::start_guarded(reader, slot, true, false, Some(room)).await?;
        Ok(Arc::new(Served {
            config,
            admission,
            service,
            room_reply: Some(reply),
        }))
    }

    /// The namespace `name` for a request to prewarm it, which does not wait for
    /// its open: the open one, or what admits callers to one that is not, read
    /// anew when a prewarm that waits for it holds none young enough and handed
    /// to the head cache that prewarm admits by; `None` as for [`Self::get`].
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
        let revision = known.as_ref().map(|known| known.admission.head_revision());
        let config = self.process.named(name);
        let Some(heads) = crate::head_cache::HeadCache::first(&config).await? else {
            return Ok(None);
        };
        // A pending open admits by one head cache, which orders every read of
        // it: this read is handed to it, not put in its place.
        let pending = crate::sync::lock(&self.opening).get(name).cloned();
        if let Some(pending) = pending {
            let same = known
                .as_ref()
                .is_some_and(|known| Arc::ptr_eq(known, &pending));
            let revision = revision.filter(|_| same).unwrap_or(0);
            pending.admission.adopt(&heads, revision).await?;
            return Ok(Some(Named::Opening(pending)));
        }
        let identities = known.map_or_else(Default::default, |known| known.identities.clone());
        let (store, root) = fyrr_storage::unopened_store(&config)?;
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
