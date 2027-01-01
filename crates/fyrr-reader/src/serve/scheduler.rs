use super::*;
use futures::future::OptionFuture;

mod checks;
use checks::{TICK, VersionChecks};

mod early;
pub(super) use early::EarlySearch;

mod warming;
use warming::Warming;

/// Leave room for I/O and scheduler timers even when every native slot
/// is busy decoding, scoring or building an answer between awaits.
pub(crate) fn serving_runtime(config: &fyrr_core::config::Config) -> tokio::runtime::Builder {
    let concurrency = crate::generation::PreparationReservation::execution_slots(config);
    let copies = crate::generation::PreparationReservation::worker_count(config).max(concurrency);
    let workers = std::thread::available_parallelism().map_or(2, |cpus| cpus.get().min(8));
    let mut builder = tokio::runtime::Builder::new_multi_thread();
    builder
        .worker_threads(workers + concurrency)
        // Bound blocking I/O and two checksum verifiers consistently on both paths.
        .max_blocking_threads(copies.saturating_add(concurrency.max(2)).saturating_add(2))
        .enable_all();
    builder
}

pub(crate) async fn start(reader: PreparedReader) -> Result<McpService> {
    start_guarded(reader, (), false, false, None).await
}

/// `start`, with a `guard` that the scheduler holds through reader teardown.
/// With `sleeps`, the scheduler makes no storage request while it serves
/// nothing: after one check interval without a request it stops its version
/// checks, and the next request waits for a check before it is answered.
/// With `shared_runtime`, the configured HTTP namespace shares the caller's
/// multi-thread runtime instead of starting a second runtime thread.
/// With a `room`, a namespace whose files do not fit the mirror asks for the
/// room of another one.
pub(crate) async fn start_guarded<G: Send + 'static>(
    reader: PreparedReader,
    guard: G,
    sleeps: bool,
    shared_runtime: bool,
    room: Option<Room>,
) -> Result<McpService> {
    Ok(launch(
        reader.namespace.config.clone(),
        Some(reader),
        guard,
        sleeps,
        shared_runtime,
        room,
    ))
}

/// A folder session starts the MCP transport before its first publication.
pub(super) fn launch<G: Send + 'static>(
    config: Arc<fyrr_core::config::Config>,
    reader: Option<PreparedReader>,
    guard: G,
    sleeps: bool,
    shared_runtime: bool,
    room: Option<Room>,
) -> McpService {
    let http = config.reader.http.is_some();
    let mcp_format = config.reader.mcp_format;
    let max_response_bytes = config.reader.max_response_bytes;
    let instructions = config.reader.served_instructions().map(str::to_owned);
    let cap = crate::generation::PreparationReservation::execution_slots(&config);
    let worker_count = crate::generation::PreparationReservation::worker_count(&config);
    let native_slots = Arc::new(tokio::sync::Semaphore::new(cap));
    let slots = Arc::new(tokio::sync::Semaphore::new(cap * 2));
    let admitted = slots.clone();
    #[cfg(test)]
    let observed_native_slots = native_slots.clone();
    let (sender, mut input) = mpsc::channel::<Job>(cap * 2);
    let readiness = reader.as_ref().map_or_else(
        || crate::readiness::Readiness {
            vectorless: true,
            ..Default::default()
        },
        PreparedReader::readiness_state,
    );
    let publication = Arc::new(tokio::sync::RwLock::new(readiness));
    let served = publication.clone();
    let opening = config.clone();
    let (reload, control) = mpsc::channel::<oneshot::Sender<Result<Value>>>(1);
    let (prewarm, prewarm_asked) = mpsc::channel::<Instant>(1);
    let run = async move {
        let template = match reader {
            Some(reader) => reader,
            None => {
                let Some(reader) = first_publication(&opening, &mut input).await else {
                    return;
                };
                *served.write().await = reader.readiness_state();
                reader
            }
        };
        let overtaken = template
            .namespace
            .head_cache
            .past(template.manifest.sequence);
        // A newer publication met by the open may have revoked rows of this one.
        let first_check = overtaken.then_some(Duration::from_secs(1));
        Scheduler::new(
            first_check,
            sleeps,
            prewarm_asked,
            room,
            native_slots,
            admitted,
            template,
            input,
            control,
            served,
            worker_count,
            cap,
        )
        .run()
        .await;
    };
    if shared_runtime
        && !sleeps
        && tokio::runtime::Handle::current().runtime_flavor()
            == tokio::runtime::RuntimeFlavor::MultiThread
    {
        tokio::spawn(async move {
            let _guard = guard;
            run.await;
        });
    } else {
        // Stdio and evictable namespaces run their scheduler on a dedicated
        // runtime so even detached native work stops before the teardown
        // guard drops (and before Slot wakes an opener).
        std::thread::spawn(move || {
            let _guard = guard;
            let runtime = serving_runtime(&config)
                .build()
                .unwrap_or_else(|error| panic!("reader runtime: {error:?}"));
            runtime.block_on(run);
        });
    }
    McpService {
        #[cfg(test)]
        native_slots: observed_native_slots,
        http,
        folder_failure: None,
        mcp_format,
        max_response_bytes,
        instructions,
        sender,
        cancellations: Arc::new(std::sync::Mutex::new(std::collections::HashMap::new())),
        slots,
        waiters: Arc::new(tokio::sync::Semaphore::new(max_admission_waiters(cap))),
        reload,
        prewarm,
        publication,
    }
}

/// Keep the same bounded queue through startup. Tool calls do not wait
/// behind the folder scan or restart an in-progress open.
async fn first_publication(
    config: &fyrr_core::config::Config,
    input: &mut mpsc::Receiver<Job>,
) -> Option<PreparedReader> {
    let open = async {
        loop {
            match PreparedReader::open(config).await {
                Err(NamespaceUnavailable | PublicationUnavailable) => {
                    tokio::time::sleep(config.reader.version_check_interval.as_duration()).await;
                }
                other => return other,
            }
        }
    };
    tokio::pin!(open);
    loop {
        tokio::select! {
            result = &mut open => return result.inspect_err(|error| emit(format_args!("error: {error}"))).ok(),
            job = input.recv() => job?.reply.refuse(PublicationUnavailable),
        }
    }
}

type PreparationCompletion = <VersionPreparation as std::future::Future>::Output;

/// The shortest time between two accounting lines of the preparation budget.
const ACCOUNTING_INTERVAL: Duration = Duration::from_secs(1);

/// Whether an accounting line may be written at `now`, the last one having
/// been written at `reported`.
fn accounting_due(reported: Option<Instant>, now: Instant) -> bool {
    reported.is_none_or(|at| now >= at + ACCOUNTING_INTERVAL)
}
struct Scheduler {
    context: PreparationContext,
    checks: VersionChecks,
    /// The requests to prewarm (`McpService::prewarm`).
    prewarm_asked: mpsc::Receiver<Instant>,
    preparation: Option<VersionPreparation>,
    collection: Option<tokio::task::JoinHandle<bool>>,
    head_failed: bool,
    collection_failed: bool,
    served_check_failed: bool,
    warm: Warming,
    handover: bool,
    /// Jobs still using replaced incarnations. Zero waits for a successful
    /// check before pruning, None means there is nothing to prune.
    replaced_jobs: Option<usize>,
    reported_reserved: Option<u64>,
    /// When the last accounting line was written.
    reported_at: Option<Instant>,
    /// Whether the reservation changed since the last accounting line.
    unreported: bool,
    running: FuturesUnordered<tokio::task::JoinHandle<Finished>>,
    pending: VecDeque<Job>,
    hup: tokio::signal::unix::Signal,
    next_tick: Instant,
    eof: bool,
    reload_reply: Option<oneshot::Sender<Result<Value>>>,
    reload_force: bool,
    native_slots: Arc<tokio::sync::Semaphore>,
    admitted: Arc<tokio::sync::Semaphore>,
    sparse_helpers: Arc<std::sync::atomic::AtomicUsize>,
    /// A request gave its native permit up (for a provider wait or on drop),
    /// or waits to take one back. It holds a weak reference while it waits.
    released: Arc<tokio::sync::Notify>,
    /// The request copies of the template that the generation's memory
    /// reservation counts besides the template (`worker_count`). A copy holds
    /// its permit until it is dropped, also while its finished result waits in
    /// `running`. A copy beyond them holds a claim of its own (`extra_copy`).
    copies: Arc<tokio::sync::Semaphore>,
    #[cfg(test)]
    copies_total: usize,
    /// The copies of stopped early searches that have not ended.
    stopped: early::Stopped,
    template: Option<PreparedReader>,
    input: mpsc::Receiver<Job>,
    control: mpsc::Receiver<oneshot::Sender<Result<Value>>>,
    served: Arc<tokio::sync::RwLock<crate::readiness::Readiness>>,
    cap: usize,
    /// The threads that all searches of this process score on.
    compute_threads: usize,
}

impl Scheduler {
    #[allow(clippy::too_many_arguments)]
    fn new(
        first_check: Option<Duration>,
        sleeps: bool,
        prewarm_asked: mpsc::Receiver<Instant>,
        room: Option<Room>,
        native_slots: Arc<tokio::sync::Semaphore>,
        admitted: Arc<tokio::sync::Semaphore>,
        template: PreparedReader,
        input: mpsc::Receiver<Job>,
        control: mpsc::Receiver<oneshot::Sender<Result<Value>>>,
        served: Arc<tokio::sync::RwLock<crate::readiness::Readiness>>,
        worker_count: usize,
        cap: usize,
    ) -> Self {
        let context = PreparationContext {
            namespace: template.namespace.clone(),
            providers: template.providers().clone(),
            #[cfg(test)]
            test_hooks: template.test_hooks.clone(),
        };
        let interval = context
            .namespace
            .config
            .reader
            .version_check_interval
            .as_duration();
        let started = Instant::now();
        Self {
            context,
            checks: VersionChecks::new(started, interval, first_check, sleeps),
            prewarm_asked,
            warm: Warming::new(&template, started, room),
            preparation: None,
            collection: None,
            head_failed: false,
            collection_failed: false,
            served_check_failed: false,
            handover: false,
            replaced_jobs: None,
            reported_reserved: None,
            reported_at: None,
            unreported: false,
            running: FuturesUnordered::new(),
            pending: VecDeque::new(),
            hup: tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup())
                .unwrap_or_else(|error| panic!("signal: {error:?}")),
            next_tick: started,
            eof: false,
            reload_reply: None,
            reload_force: false,
            native_slots,
            admitted,
            sparse_helpers: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            released: Arc::default(),
            copies: Arc::new(tokio::sync::Semaphore::new(worker_count)),
            #[cfg(test)]
            copies_total: worker_count,
            stopped: Arc::default(),
            template: Some(template),
            input,
            control,
            served,
            cap,
            compute_threads: lance_core::utils::tokio::get_num_compute_intensive_cpus(),
        }
    }
    async fn run(mut self) {
        #[cfg(test)]
        {
            use std::sync::atomic::Ordering::SeqCst;
            if self.context.test_hooks.held_tick.load(SeqCst) {
                self.next_tick += Duration::from_secs(3600);
            }
        }
        let mut control_closed = false;
        // When the loop waited idle, remember its timer (if any).
        let mut idle_wait = None;
        loop {
            let now = Instant::now();
            self.checks.notice_stall(now, idle_wait);
            self.end_prewarm(now);
            if !self.keeps_awake() && self.input.is_empty() && self.checks.sleep_if_due(now) {
                // A fill that goes on would ask storage for files while asleep.
                self.warm.cancel();
            }
            let namespace = &self.context.namespace;
            let budget = &namespace.budget;
            let reserved = budget.cap.saturating_sub(
                budget.permits.available_permits() as u64 * crate::generation::PAGE_BYTES,
            );
            // At most one line, and one read of the resident memory, per
            // `ACCOUNTING_INTERVAL`: a change within it is reported once it
            // has passed, by the timer if nothing else wakes the loop.
            self.unreported = self.reported_reserved != Some(reserved);
            if self.unreported && accounting_due(self.reported_at, Instant::now()) {
                self.unreported = false;
                self.reported_at = Some(Instant::now());
                emit(format_args!(
                    "telemetry generation_preparation=accounting reserved_bytes={reserved} \
                        capacity_bytes={} budget_bytes={} rss_bytes={}",
                    budget.cap,
                    namespace.config.reader.memory_max_bytes.as_u64(),
                    crate::generation::PreparationReservation::rss().unwrap_or(0)
                ));
                self.reported_reserved = Some(reserved);
            }
            self.refresh_template_state().await;
            self.prepare_if_due(now);
            self.start_warming(now);
            // Sweep once in arrival order, reusing the queue on every wake.
            for _ in 0..self.pending.len() {
                let job = self.pending.pop_front().expect("pending job");
                if job.timing.cancelled.is_cancelled() {
                    job.reply.refuse(Cancelled);
                } else if now >= job.timing.deadline {
                    job.reply.refuse(if self.handover {
                        Busy
                    } else {
                        DeadlineExceeded
                    });
                } else {
                    self.pending.push_back(job);
                }
            }
            self.dispatch(now);
            if self.eof && self.pending.is_empty() && self.running.is_empty() {
                break;
            }
            // A fill may run until dormancy. A pin can outlive its request
            // and has no wakeup when it stops blocking a due fill.
            let busy = self.keeps_awake()
                || self.warm.active.is_some()
                || (self.warm_due(now) && self.context.namespace.mirror.requests() > 0);
            let timer = busy.then_some(self.next_tick).or_else(|| self.timer(now));
            idle_wait = (!busy).then_some(timer);
            tokio::select! {
                // Drop the sleep when an event wins, so a busy tick cannot wake an idle loop.
                Some(()) = OptionFuture::from(timer.map(tokio::time::sleep_until)) => {
                    if busy {
                        // Skip missed ticks without shifting the next deadline.
                        let now = Instant::now();
                        let offset = (now - self.next_tick).as_nanos() % TICK.as_nanos();
                        self.next_tick = now + TICK - Duration::from_nanos_u128(offset);
                    }
                },
                () = self.released.notified() => {},
                Some(()) = OptionFuture::from(
                    self.warm.room.as_ref().map(|room| room.reply.made.notified())
                ) => self.warm.room_made(),
                Some(until) = self.prewarm_asked.recv() => self.on_prewarm(until),
                _ = self.hup.recv() => self.request_reload(),
                // After the last service drops, recv keeps returning None.
                request = self.control.recv(), if !control_closed && self.reload_reply.is_none() => {
                    if let Some(reply) = request {
                        self.reload_reply = Some(reply);
                        self.request_reload();
                    } else {
                        control_closed = true;
                    }
                },
                Some(result) = OptionFuture::from(self.collection.as_mut()) => {
                    self.on_collected(result).await;
                },
                Some(prepared) = OptionFuture::from(self.preparation.as_mut()) => {
                    self.on_prepared(prepared).await;
                },
                Some(warmed) = OptionFuture::from(
                    self.warm.active.as_mut().map(|active| &mut active.task)
                ) => self.on_warmed(warmed).await,
                Some(result) = self.running.next(), if !self.running.is_empty() => {
                    let Ok(result) = result else {
                        self.fail("request_task_failed").await;
                        break;
                    };
                    self.on_finished(result);
                },
                job = self.input.recv(), if !self.eof && self.pending.len() < self.cap => {
                    self.on_job(job);
                },
            }
        }

        // A shared runtime outlives this scheduler. Dropping a JoinHandle
        // would detach its task and let it retain a reader after shutdown.
        for task in self.running.iter() {
            task.abort();
        }
        if let Some(task) = self.collection.take() {
            task.abort();
            let _ = task.await;
        }
        for task in [
            self.preparation.take(),
            self.warm.active.take().map(|warm| warm.task),
        ]
        .into_iter()
        .flatten()
        {
            task.abort();
            let _ = task.await;
        }
        while self.running.next().await.is_some() {}
    }
    async fn fail(&mut self, reason: &str) {
        // Publish failure before dropping readers and native sessions:
        // their cleanup can delay destruction of the input receiver.
        self.input.close();
        self.warm.cancel();
        self.served.write().await.ready = false;
        #[cfg(test)]
        self.context.test_hooks.scheduler_failed.notify_one();
        emit(format_args!(
            "telemetry reader_scheduler=unavailable reason={reason}"
        ));
    }
    /// Work that prevents dormancy. Even between slot releases and task
    /// completions we must see cancellations and wall-clock jumps that
    /// bring a version check or a retired pin's expiry forward.
    fn keeps_awake(&self) -> bool {
        !self.pending.is_empty()
            || !self.running.is_empty()
            || self.preparation.is_some()
            || self.collection.is_some()
            || self.warm.requested_until.is_some()
            || self.handover
    }
    /// When an idle loop must pass next: unless dormant, at its idle tick,
    /// its next version check or mirror collection; when it falls dormant;
    /// when a warming is due; when a retired pin expires. `None`: only a
    /// request, a prewarm, a signal, a control or room made wakes it.
    fn timer(&self, now: Instant) -> Option<Instant> {
        let template = self.template.as_ref();
        let due = [
            self.checks.timer(now),
            self.warm_at(),
            template
                .and_then(PreparedReader::pin_expires_in)
                .map(|left| now + left),
            // A change of the reservation not yet reported.
            self.unreported
                .then(|| self.reported_at.map(|at| at + ACCOUNTING_INTERVAL))
                .flatten(),
        ];
        due.into_iter().flatten().min()
    }
    async fn set_check_failed(&mut self, check_failed: bool) {
        if self.served_check_failed != check_failed {
            self.served.write().await.check_failed = check_failed;
            self.served_check_failed = check_failed;
        }
    }
    async fn on_collected(&mut self, result: std::result::Result<bool, tokio::task::JoinError>) {
        self.collection = None;
        let failed = result.unwrap_or(true);
        self.collection_failed = failed;
        if failed {
            self.checks.retry_collection(Instant::now());
        }
        self.set_check_failed(self.head_failed || failed).await;
    }

    fn prepare_if_due(&mut self, now: Instant) {
        // Run periodic mirror collection on its own task so strong freshness
        // checks never block on a full directory walk, and never start one
        // during sequential handover when no template lease is held.
        if !self.handover
            && self.template.is_some()
            && self.collection.is_none()
            && self.checks.collection_due(now)
        {
            let mirror = self.context.namespace.mirror.clone();
            self.collection = Some(tokio::spawn(async move {
                // Match the 10 ms bound previously enforced inline in `prepare_version`:
                // a timeout leaves `check_failed` clear rather than wedging readiness.
                matches!(
                    tokio::time::timeout(Duration::from_millis(10), mirror.evict_unpinned()).await,
                    Ok(Err(_))
                )
            }));
        }
        if self.preparation.is_some() {
            return;
        }
        let trigger = if self.handover {
            // Release the old generation only after its users, warming and any
            // in-flight collection have drained so the template pin stays held.
            // A scan of a stopped search can outlive its task.
            if !self.running.is_empty()
                || !crate::sync::lock(&self.stopped).is_empty()
                || self.warm.active.is_some()
                || self.collection.is_some()
            {
                return;
            }
            if self.template.take().is_some() {
                self.replaced_jobs = None;
                let removed = crate::sync::lock(&self.context.namespace.admission_cache)
                    .retain_content(|_, _| false);
                drop(removed);
                self.checks.check_by(now);
            }
            Trigger::Reload
        } else {
            if self.checks.dormant()
                && self.pending.is_empty()
                && self.warm.requested_until.is_none()
            {
                return;
            }
            Trigger::Freshness
        };
        if self.checks.advance_if_due(now) {
            self.prepare(trigger);
        }
    }

    fn prepare(&mut self, trigger: Trigger) {
        self.checks.start();
        self.preparation = Some(prepare_version(
            &self.context,
            self.template.as_ref(),
            trigger,
            self.warm
                .active
                .as_ref()
                .map(|active| active.cancel.clone()),
        ));
    }
    fn dispatch(&mut self, now: Instant) {
        self.stop_unconfirmable();
        // The oldest request that no longer waits for a check: one with
        // little time must not expire behind one that can wait longer.
        while !self.handover
            && let Some(template) = &self.template
            && let Some(oldest) = self
                .pending
                .iter()
                .position(|job| !self.checks.awaits_check(job, now))
        {
            if early::hand_over(&mut self.pending, oldest) {
                continue;
            }
            let reserved = match self.copies.clone().try_acquire_owned() {
                Ok(copy) => Some((oldest, Arc::new(copy), None)),
                Err(_) => early::lend(&self.stopped, &mut self.pending)
                    .map(|lent| (oldest, lent.copy.clone(), Some(lent))),
            };
            let Some((next, copy, lent)) = reserved.or_else(|| {
                let (next, copy) = self.extra_copy(template, now)?;
                Some((next, Arc::new(copy), None))
            }) else {
                if let Some(active) = &self.warm.active {
                    active.yield_to_request.cancel();
                }
                #[cfg(test)]
                self.context.test_hooks.copy_waited.notify_one();
                return;
            };
            let Some(permit) = early::slot(&self.native_slots, &mut self.pending) else {
                crate::sync::lock(&self.stopped).extend(lent);
                return;
            };
            let Some(job) = self.pending.remove(next) else {
                unreachable!("dispatch requires a pending job");
            };
            let reader = self.request_copy(template, copy, self.execution_slot(permit));
            #[cfg(test)]
            let hooks = reader.test_hooks.clone();
            let pin = reader.generation.publication.mirror_pin.request();
            // Keep each request in its own task for panic isolation. The
            // scheduler recovers the copy and learns from it on completion.
            self.running.push(tokio::spawn(async move {
                #[cfg(test)]
                let _ = hooks.request_thread.set(std::thread::current().id());
                let _pin = pin;
                if let Some(lent) = lent {
                    // The early search still uses the memory of the copy.
                    lent.ended.cancelled().await;
                }
                Ok(answer(reader, job).await)
            }));
        }
        self.start_early();
    }
    fn execution_slot(&self, permit: tokio::sync::OwnedSemaphorePermit) -> Arc<ExecutionSlot> {
        ExecutionSlot::new(
            self.native_slots.clone(),
            self.admitted.clone(),
            self.cap,
            self.sparse_helpers.clone(),
            self.released.clone(),
            permit,
        )
    }
    fn request_copy(
        &self,
        template: &PreparedReader,
        copy: Arc<tokio::sync::OwnedSemaphorePermit>,
        slot: Arc<ExecutionSlot>,
    ) -> PreparedReader {
        let mut reader = template.request();
        reader.current.copy_claim = Some(copy);
        reader.current.execution_slot = Some(slot);
        #[cfg(test)]
        {
            // Every reserved copy alive holds one of the permits.
            let live = self.copies_total - self.copies.available_permits();
            (self.context.test_hooks.copies_max)
                .fetch_max(live, std::sync::atomic::Ordering::SeqCst);
        }
        reader
    }
    /// The oldest search that may run beyond the reserved copies, and the
    /// memory for it. It starts only once they are all taken, so each of them
    /// still finds its execution slot. Every other call waits for one of them.
    /// Without a free slot it takes no memory: a grouped result may need it.
    /// Before its files are local a search can hold more than its price. Once
    /// a newer version is known, nothing more competes with opening it.
    fn extra_copy(
        &self,
        template: &PreparedReader,
        now: Instant,
    ) -> Option<(usize, tokio::sync::OwnedSemaphorePermit)> {
        let namespace = &self.context.namespace;
        if self.cap <= namespace.config.reader.reserved_slots()
            || self.native_slots.available_permits() == 0
            || template.generation_state != crate::generation::GenerationState::WarmReady
            || template.generation.publication.mirror_pin.retired()
        {
            return None;
        }
        let next = self.pending.iter().position(|job| {
            !self.checks.awaits_check(job, now)
                && matches!(&job.request, ToolCall::Search(args) | ToolCall::ChatgptSearch(args) if template.is_plain(args))
        })?;
        let reservation = &template.generation.reservation;
        Some((next, reservation.extra_copy(&namespace.budget)?))
    }
    fn request_reload(&mut self) {
        self.reload_force = true;
        if self.preparation.is_none() && !self.handover {
            self.prepare(Trigger::Reload);
            self.reload_force = false;
        }
    }
    async fn on_prepared(&mut self, prepared: PreparationCompletion) {
        self.preparation = None;
        let superseded = matches!(prepared, Ok(Err(PreparationSuperseded)));
        // Readiness follows the last check that was not superseded.
        if !superseded {
            let failed = !matches!(prepared, Ok(Ok(_)) | Ok(Err(PreparationBudgetExhausted)));
            self.head_failed = failed;
            self.set_check_failed(failed || self.collection_failed)
                .await;
        }
        self.checks.finish(matches!(prepared, Ok(Ok(_))));
        match prepared {
            Ok(Ok(Some(new))) => {
                // Serving readiness retains the last active state
                // across a drain; abandoned preparations never log it.
                new.report_cache_degradation(self.served.read().await.cache_degraded);
                self.warm.cancel();
                self.prune_admissions(Some(&new));
                let reader = self.template.insert(new);
                self.context.providers = reader.providers().clone();
                // A newer publication that this preparation met may have revoked its rows.
                if reader.namespace.head_cache.past(reader.manifest.sequence) {
                    self.checks
                        .check_by(Instant::now() + Duration::from_secs(1));
                }
                self.handover = false;
                if self.collection.is_none() {
                    // `reopen` already completed its own `evict_unpinned()` sweep.
                    self.collection_failed = false;
                }
                let mut state = reader.readiness_state();
                state.check_failed = self.collection_failed;
                *self.served.write().await = state;
                self.served_check_failed = self.collection_failed;
                log_refresh("ready", reader.manifest.sequence);
                self.warm.replaced(reader);
            }
            Ok(Ok(None)) => self.prune_admissions(None),
            Ok(Err(PreparationBudgetExhausted)) if self.template.is_some() => {
                // Pause before draining, including mandatory ACL/restore switches.
                // Running requests own their old pins and claims independently.
                self.handover = true;
                self.warm.cancel();
                self.served.write().await.ready = false;
                emit(format_args!(
                    "telemetry generation_preparation=degraded reason=sequential_handover"
                ));
            }
            _ => {
                // Nothing older may answer what this check was to confirm.
                let (failed, kept) = std::mem::take(&mut self.pending)
                    .into_iter()
                    .partition::<VecDeque<_>, _>(|job| {
                        !superseded
                            && if job.strong {
                                self.checks.started_at_or_after(job.timing.arrived)
                            } else {
                                self.checks.dormant()
                            }
                    });
                self.pending = kept;
                for job in failed {
                    job.reply.refuse(StorageUnavailable);
                }
                if !superseded && self.checks.dormant() {
                    self.warm.requested_until = None;
                }
                // Only strong reads that arrived later or whose check was
                // superseded, or waking reads whose check was superseded, need
                // an immediate retry.
                let behind = self
                    .pending
                    .iter()
                    .any(|job| job.strong || (superseded && self.checks.dormant()));
                log_refresh(
                    "retry",
                    self.template.as_ref().map_or(0, |r| r.manifest.sequence),
                );
                self.checks.retry(behind);
                if let Some(reply) = self.reload_reply.take() {
                    let _ = reply.send(Err(StorageUnavailable));
                }
            }
        }
        if !self.handover {
            if self.reload_force {
                self.prepare(Trigger::Reload);
                self.reload_force = false;
            } else if let Some(reply) = self.reload_reply.take() {
                let _ = reply.send(Ok(self.served.read().await.clone().into_wire()));
            }
        }
    }
    /// Only a successful check can discard the candidate of a failed open.
    fn prune_admissions(&mut self, next: Option<&PreparedReader>) {
        let Some(live) = next.or(self.template.as_ref()) else {
            return;
        };
        let live = &live.manifest;
        if let Some(old) = &self.template
            && old.manifest.incarnation != live.incarnation
        {
            // All jobs dispatched before this switch belong to older incarnations.
            self.replaced_jobs = Some(self.running.len());
        }
        // A switch cancels any old warming. Later warming and requests of
        // the live incarnation cannot refill the old admissions.
        if self.replaced_jobs == Some(0)
            && !self
                .warm
                .active
                .as_ref()
                .is_some_and(|task| task.cancel.is_cancelled())
        {
            self.replaced_jobs = None;
        } else if next.is_none() {
            return;
        }
        let removed = crate::sync::lock(&self.context.namespace.admission_cache).retain_content(
            |of, version| {
                (next.is_none() || version == live.lance_version)
                    && (self.replaced_jobs.is_some() || of == live.incarnation)
            },
        );
        drop(removed);
    }
    fn on_finished(&mut self, finished: Finished) {
        // An early search that was stopped answered nobody.
        if finished.is_ok() {
            self.checks.touch();
        }
        if let Some(template) = &mut self.template {
            if let Some(remaining) = &mut self.replaced_jobs
                && *finished
                    .as_ref()
                    .map_or_else(|of| of, |reader| &reader.manifest.incarnation)
                    != template.manifest.incarnation
            {
                *remaining -= 1;
            }
            if let Ok(reader) = finished {
                template.learn(reader);
            }
        }
        #[cfg(test)]
        self.context.test_hooks.request_finished.notify_one();
    }
    fn on_job(&mut self, job: Option<Job>) {
        let Some(job) = job else {
            self.eof = true;
            return;
        };
        // Ignore a job whose caller already answered it in the channel before
        // waking a dormant namespace or scheduling a check.
        if !job.queued.swap(false, std::sync::atomic::Ordering::AcqRel) {
            return;
        }
        self.checks.on_job(&job, self.preparation.is_some());
        self.pending.push_back(job);
    }
}

/// What a task of `running` gives back: the reader of a request, or the
/// incarnation that an early search ran under which was stopped. That one keeps
/// no memory until the scheduler looks at it.
type Finished = std::result::Result<PreparedReader, String>;

/// Binds and runs one dispatched job.
async fn answer(mut reader: PreparedReader, job: Job) -> PreparedReader {
    #[cfg(test)]
    let hooks = reader.test_hooks.clone();
    let read_storage =
        matches!(&job.access, RequestAccess::Authenticated(subject) if subject.read_storage);
    reader.mirror.start_request(read_storage);
    if let Err(code) = job.bind(&mut reader).await {
        // Answer a timed-out binding before cleanup (#399 N126).
        job.reply.refuse(code);
        if code == DeadlineExceeded {
            tokio::task::yield_now().await;
            clean_up(&mut reader).await;
        }
        reader.current.execution_slot.take();
        return reader;
    }
    let finished = execute(reader, job, None).await;
    #[cfg(test)]
    hooks.request_return.wait_once().await;
    finished
}

#[cfg(test)]
mod accounting_tests {
    use super::*;

    /// One accounting line per interval at most (#925, R6-10).
    #[test]
    fn accounting_is_due_once_per_interval() {
        let now = Instant::now();
        assert!(accounting_due(None, now));
        assert!(!accounting_due(Some(now), now));
        assert!(!accounting_due(Some(now), now + ACCOUNTING_INTERVAL / 2));
        assert!(accounting_due(Some(now), now + ACCOUNTING_INTERVAL));
    }

    fn parse_fixture<T: serde::de::DeserializeOwned>(json: &str) -> T {
        serde_json::from_str(json).unwrap()
    }

    fn write_control_object(ns_root: &std::path::Path, rel: &str, bytes: &[u8]) {
        use std::io::Write;
        let path = ns_root.join(rel);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        let tag = fyrr_storage::random_tag().unwrap();
        let tmp = path.with_extension(format!("tmp-{tag:032x}"));
        let mut file = std::fs::File::create(&tmp).unwrap();
        file.write_all(bytes).unwrap();
        rustix::fs::fsetxattr(
            &file,
            "user.fyrr.version",
            &tag.to_be_bytes(),
            rustix::fs::XattrFlags::empty(),
        )
        .unwrap();
        std::fs::rename(&tmp, &path).unwrap();
    }

    struct LocalPublication {
        _dir: crate::test_support::TempDir,
        ns_root: std::path::PathBuf,
        config: fyrr_core::config::Config,
        head: fyrr_core::publication::ServingHead,
        manifest: fyrr_core::publication::ContentManifest,
    }

    impl LocalPublication {
        async fn create(label: &str) -> Self {
            use arrow_array::{RecordBatch, RecordBatchIterator};
            use arrow_schema::{DataType, Field, Schema};
            use fyrr_core::attributes::{AttributeType, ElementType};

            let dir = crate::test_support::TempDir::lance_pin(label);
            let store_root = dir.join("store");
            fyrr_storage::private_directory(&store_root).unwrap();
            let ns_root = store_root.join("namespaces/acme");
            std::fs::create_dir_all(&ns_root).unwrap();
            let dataset_path = ns_root.join("dataset.lance");
            let schema = Arc::new(Schema::new(vec![
                Field::new("source_id", DataType::Utf8, false),
                Field::new("project", DataType::Utf8, true),
                Field::new("author", DataType::Utf8, true),
                Field::new("updated_at", AttributeType::Datetime.arrow_type(), true),
                Field::new(
                    "attributes",
                    AttributeType::Array(ElementType::String).arrow_type(),
                    true,
                ),
            ]));
            let dataset = lance::Dataset::write(
                RecordBatchIterator::new(vec![Ok(RecordBatch::new_empty(schema.clone()))], schema),
                dataset_path.to_str().unwrap(),
                None,
            )
            .await
            .unwrap();
            let lance_version = dataset.version().version;

            let now_utc = fyrr_core::clock::now();
            let mut head: fyrr_core::publication::ServingHead = parse_fixture(include_str!(
                "../../../../fixtures/contracts/serving-head/head.json"
            ));
            head.incarnation = format!("sched-{label}-{}", std::process::id());
            head.content.as_mut().unwrap().lance_version = lance_version;
            head.content.as_mut().unwrap().committed_at = now_utc;

            let mut policy: fyrr_core::publication::PolicyArtifact = parse_fixture(include_str!(
                "../../../../fixtures/contracts/policy-artifact/valid.json"
            ));
            policy.generation = head.policy.generation;
            policy.settings.namespace.attributes.clear();
            policy.settings.namespace.vectors.clear();
            policy.settings.namespace.write_api.as_mut().unwrap().open = true;
            let policy_bytes = fyrr_core::write_contract(&policy);

            let mut identity: fyrr_core::identity::IdentityArtifact = parse_fixture(include_str!(
                "../../../../fixtures/contracts/identity-artifact/artifact.json"
            ));
            let principal = identity.principals[0].key.clone();
            identity.subjects.push(fyrr_core::identity::SubjectBinding {
                subject: principal.clone(),
                principal,
            });
            let identity_bytes = fyrr_core::write_contract(&identity);

            head.policy.digest = crate::embedding::digest(&policy_bytes);
            head.identity.digest = crate::embedding::digest(&identity_bytes);

            let mut manifest: fyrr_core::publication::ContentManifest = parse_fixture(
                include_str!("../../../../fixtures/contracts/content-manifest/manifest.json"),
            );
            manifest.incarnation = head.incarnation.clone();
            manifest.lance_version = lance_version;
            manifest.committed_at = now_utc;
            manifest.lineage.base_version = lance_version - 1;
            manifest.lineage.transactions[0].version = lance_version;
            manifest.policy.digest = head.policy.digest.clone();
            manifest.identity.digest = head.identity.digest.clone();
            manifest.settings = policy.settings.clone();
            manifest.chains.clear();
            manifest.indexes.retain(|i| i.name == "readers_idx");
            // The empty Lance table has no metadata indexes.
            manifest.stats.empty_metadata = Some(fyrr_core::publication::EmptyMetadata {
                author: true,
                project: true,
                updated_at: true,
                attributes: true,
            });
            manifest.files = std::fs::read_dir(dataset_path.join("_versions"))
                .unwrap()
                .filter_map(|entry| {
                    let path = entry.unwrap().path();
                    path.extension().is_some_and(|e| e == "manifest").then(|| {
                        let bytes = std::fs::read(&path).unwrap();
                        fyrr_core::envelope::FileRef {
                            path: format!(
                                "_versions/{}",
                                path.file_name().unwrap().to_str().unwrap()
                            ),
                            size_bytes: bytes.len() as u64,
                            digest: fyrr_core::pages::digest(&bytes),
                        }
                    })
                })
                .collect();

            let config = fyrr_core::config::parse(&format!(
                "[namespace]\nname='acme'\n\
                 [storage]\nuri='file://{}'\n\
                 [embedding]\nendpoint='https://cache.invalid'\n\
                 [reader]\nmirror_path='{}'\n\
                 [reader.http]\nlisten='127.0.0.1:0'\npublic_url='https://reader.invalid/mcp'\n",
                store_root.display(),
                dir.join("mirror").display(),
            ))
            .unwrap()
            .config;

            for (rel, bytes) in [
                (head.policy.object.as_str(), policy_bytes),
                (head.identity.object.as_str(), identity_bytes),
                (
                    head.content.as_ref().unwrap().manifest.as_str(),
                    fyrr_core::write_contract(&manifest),
                ),
                ("head.json", fyrr_core::write_contract(&head)),
            ] {
                write_control_object(&ns_root, rel, &bytes);
            }

            Self {
                _dir: dir,
                ns_root,
                config,
                head,
                manifest,
            }
        }

        async fn put_head(&self, head: &fyrr_core::publication::ServingHead) {
            write_control_object(&self.ns_root, "head.json", &fyrr_core::write_contract(head));
        }

        async fn open_reader(&self) -> PreparedReader {
            PreparedReader::open(&self.config).await.unwrap()
        }

        fn subject(&self) -> crate::auth::AuthenticatedSubject {
            crate::auth::AuthenticatedSubject {
                read_storage: false,
                key: "key:ecc32707a296a7fde094dd0e5f5e052bf011711f7d465a9aa9795bd86bc166d1".into(),
                identity: Some(self.head.identity.clone()),
                admitted: None,
                api_key: None,
                expires: fyrr_core::clock::now().timestamp() + 3600,
            }
        }
    }

    fn scheduler_for(reader: PreparedReader) -> (Scheduler, mpsc::Sender<Job>) {
        let cap =
            crate::generation::PreparationReservation::execution_slots(&reader.namespace.config);
        let worker_count =
            crate::generation::PreparationReservation::worker_count(&reader.namespace.config);
        let (sender, input) = mpsc::channel::<Job>(cap * 2);
        let (_, control) = mpsc::channel(1);
        let (_, prewarm_asked) = mpsc::channel(1);
        let served = Arc::new(tokio::sync::RwLock::new(reader.readiness_state()));
        let scheduler = Scheduler::new(
            None,
            true,
            prewarm_asked,
            None,
            Arc::new(tokio::sync::Semaphore::new(cap)),
            Arc::new(tokio::sync::Semaphore::new(cap * 2)),
            reader,
            input,
            control,
            served,
            worker_count,
            cap,
        );
        (scheduler, sender)
    }

    fn degrade_estimate(scheduler: &Scheduler) {
        let res = &scheduler.template.as_ref().unwrap().generation.reservation;
        let (warm, _excess) = res.settle(res.bytes() + 1, 0).unwrap();
        assert!(!warm && !res.estimate_valid());
    }

    #[tokio::test]
    async fn handover_preserves_ready_false_when_unreserved_roots_release() {
        let fixture = LocalPublication::create("handover-ready").await;
        let mut reader = fixture.open_reader().await;
        reader.generation_state = crate::generation::GenerationState::WarmReady;
        let (mut scheduler, _tx) = scheduler_for(reader);

        scheduler
            .on_prepared(Ok(Err(PreparationBudgetExhausted)))
            .await;
        assert!(scheduler.handover && !scheduler.served.read().await.ready);

        degrade_estimate(&scheduler);
        scheduler.refresh_template_state().await;
        let served = scheduler.served.read().await.clone();
        assert_eq!(served.state, crate::generation::GenerationState::Cold);
        assert!(!served.ready, "handover must keep ready=false");

        // Control: outside handover, ready stays true and check_failed is preserved.
        let mut control_reader = fixture.open_reader().await;
        control_reader.generation_state = crate::generation::GenerationState::WarmReady;
        let (mut control, _tx2) = scheduler_for(control_reader);
        control.served.write().await.check_failed = true;
        degrade_estimate(&control);
        control.refresh_template_state().await;
        let served = control.served.read().await.clone();
        assert_eq!(served.state, crate::generation::GenerationState::Cold);
        assert!(served.ready && served.check_failed);
    }

    #[tokio::test]
    async fn failed_preparation_preserves_live_authorization_cache_and_activation_evicts_old() {
        let fixture = LocalPublication::create("deferred-retain").await;
        let reader = fixture.open_reader().await;
        let mut worker = reader.request();
        let subject = fixture.subject();
        worker.bind_subject(&subject, true).await.unwrap();
        let cached = worker.admission().clone();
        worker.bind_subject(&subject, true).await.unwrap();
        assert!(Arc::ptr_eq(worker.admission(), &cached));

        let (mut scheduler, _tx) = scheduler_for(reader);
        // An open may have cached the candidate's count before its last
        // head read failed. A retry should reuse it even with the old template.
        let candidate = crate::sync::lock(&scheduler.context.namespace.admission_cache)
            .content_rows("replacement", worker.manifest.lance_version);
        let mut broken = fixture.head.clone();
        let pointer = broken.content.as_mut().unwrap();
        pointer.sequence += 1;
        pointer.lance_version += 1;
        pointer.publication_id = "pub-000043".into();
        pointer.manifest = "publications/pub-000043.json".into();
        fixture.put_head(&broken).await;

        let prepared = prepare_version(
            &scheduler.context,
            scheduler.template.as_ref(),
            Trigger::Reload,
            None,
        )
        .await;
        assert!(matches!(prepared, Ok(Err(_))), "{prepared:?}");
        scheduler.on_prepared(prepared).await;
        let retained_for_retry = Arc::strong_count(&candidate) == 2;

        worker.bind_subject(&subject, true).await.unwrap();
        assert!(
            Arc::ptr_eq(worker.admission(), &cached),
            "live cached admission must survive failed preparation"
        );

        // A replacement may reuse the Lance version. A job of the old
        // incarnation can still look up its admission after the switch.
        fixture.put_head(&fixture.head).await;
        let mut replacement = fixture.open_reader().await;
        Arc::make_mut(&mut replacement.manifest).incarnation = "replacement".into();
        scheduler
            .running
            .push(tokio::spawn(std::future::ready(Ok(worker))));
        scheduler.on_prepared(Ok(Ok(Some(replacement)))).await;
        let mut done = scheduler.running.next().await.unwrap().unwrap().unwrap();
        done.bind_subject(&subject, true).await.unwrap();
        assert_eq!(
            (retained_for_retry, Arc::ptr_eq(done.admission(), &cached)),
            (true, true),
            "keep the retry count and the running job's admission"
        );
        let mut worker = done.request();
        // The new incarnation stays busy across the next check.
        let current = scheduler.template.as_ref().unwrap().request();
        let (release, wait) = oneshot::channel();
        scheduler.running.push(tokio::spawn(async move {
            wait.await.unwrap();
            Ok(current)
        }));
        scheduler.on_finished(Ok(done));
        scheduler.on_prepared(Ok(Ok(None))).await;
        worker.bind_subject(&subject, true).await.unwrap();
        assert!(
            !Arc::ptr_eq(worker.admission(), &cached),
            "old incarnation drained while its replacement is busy"
        );
        release.send(()).unwrap();
        let current = scheduler.running.next().await.unwrap().unwrap();
        scheduler.on_finished(current);
        let cached = worker.admission().clone();

        // Activating a new generation evicts old-version cache entries.
        let mut next = fixture.open_reader().await;
        let mut manifest = (*next.manifest).clone();
        manifest.lance_version += 1;
        next.manifest = Arc::new(manifest);
        scheduler.on_prepared(Ok(Ok(Some(next)))).await;
        worker.bind_subject(&subject, true).await.unwrap();
        assert!(
            !Arc::ptr_eq(worker.admission(), &cached),
            "activation must evict old-version admissions"
        );
    }

    /// A subject admitted under another object of the served identity's generation
    /// binds only if both give it the same rights; one of a later generation never does.
    #[tokio::test]
    async fn a_subject_binds_across_one_generation_only_with_equal_rights() {
        use fyrr_core::identity::{IdentityArtifact, Recovery};
        type Change = fn(&mut IdentityArtifact);
        let fixture = LocalPublication::create("one-generation").await;
        let reader = fixture.open_reader().await;
        let stored = std::fs::read(fixture.ns_root.join(&fixture.head.identity.object)).unwrap();
        let cases: [(&str, u64, Change, bool); 9] = [
            ("inputs", 0, |i| i.inputs = None, true),
            ("later generation", 1, |_| {}, false),
            (
                "token",
                0,
                |i| i.tokens.iter_mut().for_each(|t| t.push('0')),
                false,
            ),
            ("tokens", 0, |i| i.principals[0].tokens.clear(), false),
            ("groups", 0, |i| i.principals[0].groups.push(0), false),
            (
                "accounts",
                0,
                |i| {
                    (i.principals[0].accounts).insert("other".into(), vec![0]);
                },
                false,
            ),
            ("no principal", 0, |i| i.subjects.clear(), false),
            (
                "recovery",
                0,
                |i| {
                    i.recovery = Some(Recovery {
                        rights_as_of: fyrr_core::clock::now(),
                        copied_at: fyrr_core::clock::now(),
                        carried: None,
                        required: Default::default(),
                        cleared: Default::default(),
                        drop: Default::default(),
                        accepted_at: None,
                    });
                },
                false,
            ),
            ("not held", 0, |_| {}, false),
        ];
        for (name, later, change, binds) in cases {
            let mut identity: IdentityArtifact = serde_json::from_slice(&stored).unwrap();
            change(&mut identity);
            let mut subject = fixture.subject();
            let pointer = subject.identity.as_mut().unwrap();
            pointer.generation += later;
            pointer.digest = crate::embedding::digest(name.as_bytes());
            subject.admitted = (name != "not held").then(|| Arc::new(identity.into()));
            let bound = reader.request().bind_subject(&subject, true).await;
            let expected = if binds {
                Ok(())
            } else {
                Err(AuthorizationUnavailable)
            };
            assert_eq!(bound, expected, "{name}");
        }
    }

    #[derive(Default)]
    struct Wakes(std::sync::atomic::AtomicUsize);

    impl std::task::Wake for Wakes {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
    }

    #[tokio::test]
    async fn closed_control_does_not_wake_the_loop_again() {
        let fixture = LocalPublication::create("closed-control").await;
        let reader = fixture.open_reader().await;
        tokio::time::pause();
        // `scheduler_for` drops the control sender; the input stays open.
        let (mut scheduler, _tx) = scheduler_for(reader);
        scheduler.warm.next = Instant::now() + Duration::from_secs(3600);
        // Start between ticks. The check completes on the first yield.
        tokio::time::advance(TICK / 2).await;
        scheduler.preparation = Some(tokio::spawn(std::future::ready(Ok(None))));

        let wakes = Arc::new(Wakes::default());
        let waker = std::task::Waker::from(wakes.clone());
        let mut run = std::pin::pin!(scheduler.run());
        let mut poll = || {
            run.as_mut()
                .poll(&mut std::task::Context::from_waker(&waker))
        };
        assert!(poll().is_pending());
        tokio::task::yield_now().await;
        assert!(poll().is_pending());
        wakes.0.store(0, std::sync::atomic::Ordering::SeqCst);
        // Neither the closed channel nor the busy tick may wake the idle loop.
        tokio::time::advance(TICK).await;
        tokio::task::yield_now().await;
        assert_eq!(wakes.0.load(std::sync::atomic::Ordering::SeqCst), 0);
    }

    fn strong_job(queued: bool) -> Job {
        let (reply, _rx) = oneshot::channel();
        let now = Instant::now();
        Job {
            request: ToolCall::Report,
            reply: Reply::Json(reply),
            timing: RequestTiming {
                arrived: now,
                deadline: now + Duration::from_secs(10),
                cancelled: CancellationToken::new(),
            },
            access: RequestAccess::Stdio,
            response_claims: Arc::default(),
            strong: true,
            queued: Arc::new(std::sync::atomic::AtomicBool::new(queued)),
            early: None,
        }
    }

    #[tokio::test]
    async fn strong_reads_leave_sweeps_on_the_periodic_deadline() {
        use std::os::unix::fs::PermissionsExt;

        let fixture = LocalPublication::create("strong-sweep").await;
        let (mut scheduler, _tx) = scheduler_for(fixture.open_reader().await);
        let namespace = scheduler.context.namespace.clone();
        let opened = namespace.mirror.sweep_runs();
        let start = Instant::now();
        let interval = Duration::from_secs(8);
        scheduler.checks = VersionChecks::new(start, interval, None, true);
        let lock = PreparedReader::mirror_dataset_directory(&fixture.config)
            .unwrap()
            .join("mirror.lock");

        // Strong reads before the periodic deadline run no mirror sweep.
        for step in 1..=3 {
            scheduler.on_job(Some(strong_job(true)));
            let now = start + interval / 4 * step;
            scheduler.prepare_if_due(now);
            assert!(scheduler.collection.is_none());
            let prepared = scheduler.preparation.take().unwrap().await;
            // Passing freshness checks must not take a write lock on `served`
            // when `check_failed` is already unchanged.
            let served = Arc::clone(&scheduler.served);
            let read_guard = served.read().await;
            tokio::time::timeout(Duration::from_millis(250), scheduler.on_prepared(prepared))
                .await
                .expect("healthy freshness check must not block on served write lock");
            assert!(!read_guard.check_failed);
            drop(read_guard);
            let job = scheduler.pending.pop_front().unwrap();
            assert!(!scheduler.checks.awaits_check(&job, now));
            assert_eq!(namespace.mirror.sweep_runs() - opened, 0);
        }

        // At the periodic deadline, a failing sweep marks readiness unhealthy
        // and schedules a 1 s retry without being cleared by a passing head check.
        std::fs::set_permissions(&lock, std::fs::Permissions::from_mode(0o644)).unwrap();
        scheduler.on_job(Some(strong_job(true)));
        let due = start + interval;
        scheduler.prepare_if_due(due);
        let collection = scheduler.collection.take().unwrap();
        scheduler.on_collected(collection.await).await;
        std::fs::set_permissions(&lock, std::fs::Permissions::from_mode(0o600)).unwrap();
        let prepared = scheduler.preparation.take().unwrap().await;
        scheduler.on_prepared(prepared).await;
        let _ = scheduler.pending.pop_front().unwrap();
        assert!(scheduler.served.read().await.check_failed);
        assert_eq!(namespace.mirror.sweep_runs() - opened, 1);

        // Passing strong head check before the 1 s retry keeps `check_failed`.
        let before_retry = Instant::now() + Duration::from_millis(100);
        scheduler.on_job(Some(strong_job(true)));
        scheduler.prepare_if_due(before_retry);
        assert!(scheduler.collection.is_none());
        let prepared = scheduler.preparation.take().unwrap().await;
        scheduler.on_prepared(prepared).await;
        let _ = scheduler.pending.pop_front().unwrap();
        assert!(scheduler.served.read().await.check_failed);

        // Handover suppresses collection without consuming the retry deadline.
        let saved_template = scheduler.template.take();
        scheduler.handover = true;
        let after_retry = Instant::now() + Duration::from_secs(2);
        scheduler.prepare_if_due(after_retry);
        assert!(scheduler.collection.is_none());
        if let Some(prep) = scheduler.preparation.take() {
            prep.abort();
        }
        scheduler.handover = false;
        scheduler.template = saved_template;

        // Once handover ends, the pending retry runs immediately and clears readiness.
        scheduler.prepare_if_due(after_retry);
        let collection = scheduler.collection.take().unwrap();
        scheduler.on_collected(collection.await).await;
        if let Some(prep) = scheduler.preparation.take() {
            prep.abort();
        }
        assert!(!scheduler.served.read().await.check_failed);
        assert_eq!(namespace.mirror.sweep_runs() - opened, 2);

        // A timed-out collection (`Ok(false)`) also clears a prior failure, matching main.
        scheduler.on_collected(Ok(true)).await;
        assert!(scheduler.served.read().await.check_failed);
        scheduler.on_collected(Ok(false)).await;
        assert!(!scheduler.served.read().await.check_failed);

        // Dormancy suppresses both collection and head checks.
        let idle = after_retry + interval * 2;
        assert!(scheduler.checks.sleep_if_due(idle));
        scheduler.prepare_if_due(idle);
        assert!(scheduler.collection.is_none() && scheduler.preparation.is_none());
    }

    /// Beyond the eight copies a generation reserves, a plain search starts
    /// while its claim leaves half of the grouped results' memory free. It
    /// passes calls that need a reserved copy. None starts before the version
    /// is warm, once a newer one is known, or beyond a configured number.
    #[tokio::test]
    async fn only_plain_searches_run_beyond_the_reserved_copies() {
        let mut fixture = LocalPublication::create("extra-copies").await;
        let rows = 1_000_000;
        let mib = 1024 * 1024u64;
        // 1,200 vectors of 1,024 half floats, and the state of each row.
        let claim = (4 * mib + 1200 * 1024 * 2 + rows * 3).div_ceil(crate::generation::PAGE_BYTES);
        let search = |arguments: serde_json::Value| {
            ToolCall::Search(Box::new(serde_json::from_value(arguments).unwrap()))
        };
        for (concurrency, version, room, started) in [
            (None, "warm", 0, 8),
            (None, "warm", 3 * claim - 1, 10),
            (None, "warm", 3 * claim, 11),
            (None, "warm", 9 * claim, 12),
            (None, "cold", 9 * claim, 8),
            (None, "superseded", 9 * claim, 8),
            (Some(8), "warm", 9 * claim, 8),
        ] {
            fixture.config.reader.concurrency = concurrency;
            let mut reader = fixture.open_reader().await;
            Arc::get_mut(&mut reader.generation).unwrap().reservation =
                crate::generation::PreparationReservation::acquire(
                    &fixture.config,
                    &fixture.manifest,
                    rows,
                    Arc::new(tokio::sync::Semaphore::new(1 << 20)),
                )
                .unwrap();
            if version != "cold" {
                reader.generation_state = crate::generation::GenerationState::WarmReady;
            }
            if version == "superseded" {
                reader.generation.publication.mirror_pin.retire();
            }
            let budget = reader.namespace.budget.clone();
            let half = 128 * mib / crate::generation::PAGE_BYTES;
            let pages = usize::try_from(half + room).unwrap();
            let all = budget.aggregate.available_permits();
            budget.aggregate.forget_permits(all - pages);
            let free = budget.permits.available_permits();
            let (mut scheduler, _tx) = scheduler_for(reader);
            // Twelve slots whatever the host has.
            scheduler.native_slots = Arc::new(tokio::sync::Semaphore::new(12));
            if concurrency.is_none() {
                scheduler.cap = 12;
            }
            let mut calls = vec![ToolCall::Report; 7];
            for arguments in [
                json!({"queries": ["a", "b"]}),
                json!({"query": "a", "contains": [{"attribute": "searchable_text", "any": "b"}]}),
                json!({"query": "a", "fields": {"include": ["vector"]}}),
                json!({"order": "updated_at"}),
            ] {
                calls.push(search(arguments));
            }
            calls.extend((0..5).map(|_| search(json!({"query": "a"}))));
            for request in calls {
                let mut job = strong_job(true);
                (job.request, job.strong) = (request, false);
                scheduler.pending.push_back(job);
            }
            scheduler.dispatch(Instant::now());
            let case = format!("{concurrency:?}, {version}, room for {room} pages");
            assert_eq!(scheduler.running.len(), started, "{case}");
            // The three calls that no reserved copy was left for wait first.
            let plain = |job: &Job| {
                matches!(&job.request, ToolCall::Search(args)
                    if scheduler.template.as_ref().unwrap().is_plain(args))
            };
            assert_eq!(
                scheduler
                    .pending
                    .iter()
                    .take_while(|job| !plain(job))
                    .count(),
                3,
                "{case}"
            );
            assert!(scheduler.pending.iter().skip(3).all(plain), "{case}");
            // Nothing that cannot start takes memory, not even for a moment.
            let template = scheduler.template.as_ref().unwrap();
            assert!(
                scheduler.extra_copy(template, Instant::now()).is_none(),
                "{case}"
            );
            // The memory of new versions and other namespaces is untouched,
            // and the copies give the rest back.
            assert_eq!(budget.permits.available_permits(), free, "{case}");
            if started == 12 {
                // As at shutdown, with every search under way.
                tokio::task::yield_now().await;
                scheduler.running.iter().for_each(|task| task.abort());
            }
            while scheduler.running.next().await.is_some() {}
            assert_eq!(budget.aggregate.available_permits(), pages, "{case}");
            assert_eq!(scheduler.copies.available_permits(), 8, "{case}");
        }
    }

    /// One of the running tasks ends.
    async fn end_one(scheduler: &mut Scheduler) {
        let finished = scheduler.running.next().await.unwrap().unwrap();
        scheduler.on_finished(finished);
    }

    async fn end_all(scheduler: &mut Scheduler) {
        while !scheduler.running.is_empty() {
            end_one(scheduler).await;
        }
    }

    /// A strong read that waits for its check is searched in a free place, and
    /// stays queued. A request that may run gets that place in the same pass,
    /// and begins once the search has ended. On every version that is not the
    /// warm one no search starts, nor where the compute threads are busy.
    #[tokio::test]
    async fn an_early_search_gives_its_place_to_a_request_that_may_run() {
        let mut fixture = LocalPublication::create("early-search").await;
        fixture.config.reader.concurrency = Some(1);
        fixture.config.embedding.reader_live = false;
        let subject = RequestAccess::Authenticated(fixture.subject());
        let job = |request, strong| {
            let mut job = strong_job(true);
            (job.request, job.strong, job.access) = (request, strong, subject.clone());
            job
        };
        let search = |arguments: serde_json::Value| {
            let arguments = serde_json::from_value(arguments).unwrap();
            job(ToolCall::Search(Box::new(arguments)), true)
        };
        let cached = || job(ToolCall::Report, false);
        let open = |job: &Job| (job.early.as_ref()).is_some_and(|early| early.place.is_some());
        for version in ["cold", "superseded", "warm"] {
            let mut reader = fixture.open_reader().await;
            if version != "cold" {
                reader.generation_state = crate::generation::GenerationState::WarmReady;
            }
            if version == "superseded" {
                reader.generation.publication.mirror_pin.retire();
            }
            let (mut scheduler, _tx) = scheduler_for(reader);
            scheduler.pending.push_back(search(json!({"query": "a"})));
            scheduler.dispatch(Instant::now());
            assert_eq!(scheduler.pending.len(), 1, "{version}");
            let early = scheduler.pending[0].early.is_some();
            assert_eq!(early, version == "warm", "{version}");
            assert_eq!(scheduler.running.len(), usize::from(early), "{version}");
            if !early {
                continue;
            }
            // The check hands the read over to its search. A search of another
            // version, under other rights or of an earlier namespace of the
            // same name answers nothing: its read runs from the start.
            let changes: [fn(&mut ServingHead); 5] = [
                |_| (),
                |head| head.content = None,
                |head| head.policy.generation += 1,
                |head| head.identity.generation += 1,
                |head| head.incarnation.push('2'),
            ];
            for (at, change) in changes.into_iter().enumerate() {
                let early = scheduler.pending[0].early.as_mut().unwrap();
                change(Arc::make_mut(&mut early.head));
                let head = early.head.clone();
                scheduler.checks.start();
                scheduler.checks.finish(true);
                scheduler.dispatch(Instant::now());
                assert!(scheduler.pending.is_empty());
                let tasks = 1 + usize::from(at > 0);
                assert_eq!(scheduler.running.len(), tasks, "{head:?}");
                end_all(&mut scheduler).await;
                scheduler.pending.push_back(search(json!({"query": "a"})));
                scheduler.dispatch(Instant::now());
            }
            // A request keeps the place when the check confirms the older read
            // before the search has ended, and that read runs after it.
            scheduler.pending.push_back(cached());
            for running in [2, 1] {
                scheduler.dispatch(Instant::now());
                assert_eq!(scheduler.running.len(), running);
                assert_eq!(scheduler.pending.len(), 1);
                assert!(scheduler.pending[0].strong && !open(&scheduler.pending[0]));
                scheduler.checks.start();
                scheduler.checks.finish(true);
                end_one(&mut scheduler).await;
            }
            scheduler.dispatch(Instant::now());
            assert!(scheduler.pending.is_empty());
            end_one(&mut scheduler).await;
            // An older read that is not searched early gets the place of a
            // later one. One whose search has failed runs in its own.
            let count = json!({"aggregations": [{"op": "count"}]});
            let count = ToolCall::Aggregate(serde_json::from_value(count).unwrap());
            let unknown = json!({"field": "unknown", "op": "eq", "value": 1});
            let failing = search(json!({"query": "a", "filter": unknown})).request;
            for (older, holder) in [(count, 1), (failing, 0)] {
                let older = job(older, true);
                let arrived = older.timing.arrived;
                scheduler.pending.push_back(older);
                scheduler.pending.push_back(search(json!({"query": "a"})));
                scheduler.dispatch(Instant::now());
                assert!(open(&scheduler.pending[holder]) && !open(&scheduler.pending[1 - holder]));
                if holder == 0 {
                    end_one(&mut scheduler).await;
                }
                scheduler.checks.start();
                scheduler.checks.finish(true);
                scheduler.dispatch(Instant::now());
                assert_eq!(scheduler.pending.len(), 1);
                assert!(scheduler.pending[0].timing.arrived > arrived);
                scheduler.pending.clear();
                end_all(&mut scheduler).await;
            }
            // The next request also gets the place of a read whose caller has
            // left. It begins when nothing of that search runs any more: a scan
            // inside a synchronous poll goes on for a while, with the slot.
            scheduler.pending.push_back(search(json!({"query": "a"})));
            scheduler.dispatch(Instant::now());
            let early = scheduler.pending[0].early.as_ref().unwrap();
            let scan = early.place.as_ref().unwrap().slot.clone();
            scheduler.pending.clear();
            // The stopped search itself keeps no reader, thus no memory.
            assert!(scheduler.running.next().await.unwrap().unwrap().is_err());
            // That of the scan keeps a sequential handover waiting.
            scheduler.handover = true;
            scheduler.prepare_if_due(Instant::now());
            assert!(scheduler.template.is_some());
            scheduler.handover = false;
            scheduler.pending.push_back(cached());
            scheduler.dispatch(Instant::now());
            assert!(scheduler.pending.is_empty());
            let begun = tokio::time::timeout(Duration::from_millis(50), scheduler.running.next());
            assert!(begun.await.is_err());
            drop(scan);
            end_one(&mut scheduler).await;
            // So does a running request that takes its slot back after a
            // provider call.
            let permit = scheduler.native_slots.clone().try_acquire_owned().unwrap();
            let slot = scheduler.execution_slot(permit);
            slot.release();
            scheduler.pending.push_back(search(json!({"query": "a"})));
            scheduler.dispatch(Instant::now());
            assert!(open(&scheduler.pending[0]));
            {
                let mut back = std::pin::pin!(slot.reacquire());
                assert!(futures::FutureExt::now_or_never(&mut back).is_none());
                scheduler.dispatch(Instant::now());
                assert!(futures::FutureExt::now_or_never(&mut back).is_some());
            }
            drop(slot);
            end_all(&mut scheduler).await;
            // No read is searched early twice.
            scheduler.dispatch(Instant::now());
            assert!(scheduler.running.is_empty());
            scheduler.pending.clear();
            // Where a copy is free a request takes no more than the slot, and
            // one that finds no slot leaves the copy to the next.
            scheduler.copies.add_permits(1);
            scheduler.copies_total = 2;
            scheduler.pending.push_back(search(json!({"query": "a"})));
            scheduler.dispatch(Instant::now());
            assert!(open(&scheduler.pending[0]));
            scheduler.pending.extend([cached(), cached()]);
            scheduler.dispatch(Instant::now());
            assert_eq!(scheduler.pending.len(), 2);
            assert_eq!(crate::sync::lock(&scheduler.stopped).len(), 1);
            scheduler.pending.clear();
            end_all(&mut scheduler).await;
            // Of two searches that of the last read stops, also for a request
            // that may run beyond the reserved copies.
            scheduler.native_slots.add_permits(2);
            scheduler.cap = 3;
            scheduler.compute_threads = 12;
            scheduler.pending.push_back(search(json!({"query": "a"})));
            scheduler.pending.push_back(search(json!({"query": "a"})));
            scheduler.dispatch(Instant::now());
            assert!(scheduler.pending.iter().all(open));
            let budget = scheduler.context.namespace.budget.clone();
            let free = budget.aggregate.available_permits();
            let plain = search(json!({"query": "a"})).request;
            scheduler.pending.push_back(job(plain, false));
            scheduler.dispatch(Instant::now());
            assert_eq!(scheduler.pending.len(), 2);
            assert!(open(&scheduler.pending[0]) && !open(&scheduler.pending[1]));
            assert_eq!(budget.aggregate.available_permits(), free);
            scheduler.pending.clear();
            end_all(&mut scheduler).await;
            scheduler.dispatch(Instant::now());
            assert_eq!(scheduler.copies.available_permits(), 2);
            assert_eq!(scheduler.native_slots.available_permits(), 3);
            // Each search scores on four threads. The first starts on any host.
            scheduler.cap = 4;
            for (threads, used, starts) in
                [(14, 2, true), (14, 3, false), (3, 0, true), (3, 1, false)]
            {
                scheduler.compute_threads = threads;
                scheduler.native_slots = Arc::new(tokio::sync::Semaphore::new(4 - used));
                scheduler.pending.push_back(search(json!({"query": "a"})));
                scheduler.dispatch(Instant::now());
                assert_eq!(open(&scheduler.pending[0]), starts, "{used} of {threads}");
                scheduler.pending.clear();
                end_all(&mut scheduler).await;
            }
        }
    }

    #[tokio::test]
    async fn on_job_ignores_already_answered_dead_job() {
        let fixture = LocalPublication::create("dead-job").await;
        let (mut scheduler, _tx) = scheduler_for(fixture.open_reader().await);
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(60)).await;
        let now = Instant::now();
        assert!(scheduler.checks.sleep_if_due(now));
        assert!(scheduler.checks.advance_if_due(now));

        scheduler.on_job(Some(strong_job(false)));
        assert!(scheduler.checks.dormant());
        assert!(!scheduler.checks.advance_if_due(now));
        assert!(scheduler.pending.is_empty());

        scheduler.on_job(Some(strong_job(true)));
        assert_eq!(scheduler.pending.len(), 1);
        assert!(scheduler.checks.advance_if_due(now));

        // A check started before the wake cannot release the live job.
        scheduler.on_prepared(Ok(Ok(None))).await;
        assert!(scheduler.checks.dormant());
        assert!(scheduler.checks.awaits_check(&scheduler.pending[0], now));
        assert!(scheduler.checks.advance_if_due(now));
        scheduler.checks.start();
        // A superseded wake preparation keeps pending cached/strong jobs and
        // prewarm alive and schedules an immediate retry instead of refusing them.
        scheduler.warm.requested_until = Some(now + Duration::from_secs(30));
        let mut cached = strong_job(true);
        cached.strong = false;
        scheduler.pending.push_back(cached);
        scheduler.on_prepared(Ok(Err(PreparationSuperseded))).await;
        assert!(scheduler.checks.dormant());
        assert_eq!(scheduler.pending.len(), 2);
        assert!(scheduler.warm.requested_until.is_some());
        assert!(scheduler.checks.advance_if_due(Instant::now()));

        // A real wake failure refuses cached jobs covered by the failed check,
        // clears prewarm, but keeps a strong job that arrived after the check started.
        scheduler.checks.start();
        tokio::time::advance(Duration::from_millis(10)).await;
        let mut late_strong = strong_job(true);
        late_strong.timing.arrived = Instant::now();
        scheduler.pending.push_back(late_strong);
        scheduler.on_prepared(Ok(Err(StorageUnavailable))).await;
        assert!(scheduler.checks.dormant());
        assert_eq!(scheduler.pending.len(), 1);
        assert!(scheduler.pending[0].strong);
        assert!(scheduler.warm.requested_until.is_none());
        assert!(scheduler.checks.advance_if_due(Instant::now()));

        scheduler.checks.start();
        // A second cached request arriving while the wake check is in flight
        // must not force another wake check or block dispatch once it completes.
        tokio::time::advance(Duration::from_millis(10)).await;
        let mut cached2 = strong_job(true);
        cached2.strong = false;
        cached2.timing.arrived = Instant::now();
        scheduler.checks.on_job(&cached2, true);
        scheduler.pending.push_back(cached2);
        let after_second = Instant::now();
        scheduler.on_prepared(Ok(Ok(None))).await;
        assert!(!scheduler.checks.dormant());
        assert!(!scheduler.checks.advance_if_due(after_second));
        assert!(
            !scheduler
                .checks
                .awaits_check(&scheduler.pending[0], after_second)
        );
        assert!(
            !scheduler
                .checks
                .awaits_check(&scheduler.pending[1], after_second)
        );

        scheduler.on_job(None);
        assert!(scheduler.eof);
    }

    #[tokio::test]
    async fn invalid_warm_estimate_stops_prepare_warm_retries_and_timers() {
        let fixture = LocalPublication::create("invalid-estimate").await;
        let mut reader = fixture.open_reader().await;
        reader.generation_state = crate::generation::GenerationState::Serving;
        let (mut scheduler, _tx) = scheduler_for(reader);
        let now = Instant::now();
        scheduler.warm.next = now - Duration::from_secs(1);

        assert!(scheduler.warm_due(now));
        assert_eq!(scheduler.timer(now), Some(scheduler.warm.next));

        degrade_estimate(&scheduler);
        scheduler.refresh_template_state().await;
        assert!(!scheduler.warm_due(now));
        scheduler.start_warming(now);
        assert!(scheduler.warm.active.is_none());
        assert!(scheduler.timer(now).is_some_and(|at| at > now));
        scheduler.warm.requested_until = Some(now + Duration::from_secs(30));
        scheduler.end_prewarm(now);
        assert!(scheduler.warm.requested_until.is_none());

        // Control: Cold with a valid estimate (memory_budget pressure) still retries warming.
        let cold_pages = usize::try_from(
            crate::generation::PreparationReservation::cold_bytes(
                &fixture.config,
                &fixture.manifest,
                0,
            )
            .div_ceil(crate::generation::PAGE_BYTES),
        )
        .unwrap();
        let mut cold_reader = fixture.open_reader().await;
        Arc::get_mut(&mut cold_reader.generation)
            .unwrap()
            .reservation = crate::generation::PreparationReservation::acquire(
            &fixture.config,
            &fixture.manifest,
            0,
            Arc::new(tokio::sync::Semaphore::new(cold_pages)),
        )
        .unwrap();
        cold_reader.generation_state = crate::generation::GenerationState::Cold;
        assert!(cold_reader.generation.reservation.estimate_valid());
        let (mut cold_scheduler, _tx2) = scheduler_for(cold_reader);
        cold_scheduler.warm.next = now - Duration::from_secs(1);
        assert!(cold_scheduler.warm_due(now));
    }

    #[tokio::test]
    async fn prepare_warm_keeps_copy_claim_until_activation() {
        let fixture = LocalPublication::create("warm-copy-claim").await;
        let reader = fixture.open_reader().await;
        assert!(reader.generation.reservation.warm());
        let source = Arc::downgrade(&reader.generation);
        let (mut scheduler, _tx) = scheduler_for(reader);
        let total = scheduler.copies_total;
        let until = Instant::now() + Duration::from_secs(30);
        scheduler.on_prewarm(until);
        scheduler.start_warming(Instant::now());
        let mut newer = fixture.head.clone();
        let pointer = newer.content.as_mut().unwrap();
        pointer.sequence += 1;
        pointer.publication_id = "pub-000043".into();
        pointer.manifest = "publications/pub-000043.json".into();
        fixture.put_head(&newer).await;
        let warmed = (&mut scheduler.warm.active.as_mut().unwrap().task).await;
        assert!(
            matches!(warmed, Ok(Err(PreparationSuperseded))),
            "{warmed:?}"
        );
        scheduler.on_warmed(warmed).await;
        assert_eq!(scheduler.warm.requested_until, Some(until));
        assert!(scheduler.checks.advance_if_due(Instant::now()));

        // Only a real failure makes a new prewarm wait out the retry delay.
        scheduler.end_prewarm(until);
        let next = until + Duration::from_secs(30);
        scheduler.on_prewarm(next);
        let immediate = scheduler.warm_due(Instant::now());
        write_control_object(&fixture.ns_root, "head.json", b"invalid");
        scheduler.start_warming(scheduler.warm.next);
        let warmed = (&mut scheduler.warm.active.as_mut().unwrap().task).await;
        assert!(matches!(warmed, Ok(Err(PublicationInvalid))), "{warmed:?}");
        scheduler.on_warmed(warmed).await;
        assert_eq!(scheduler.warm.requested_until, None);
        scheduler.on_prewarm(next);
        assert!(!scheduler.warm_due(Instant::now()));
        assert!(immediate, "supersession recorded a warming failure");

        fixture.put_head(&fixture.head).await;
        scheduler.start_warming(scheduler.warm.next);
        let warmed = (&mut scheduler.warm.active.as_mut().unwrap().task).await;
        assert!(
            matches!(warmed, Ok(Ok(Some(_)))),
            "expected successful warm completion"
        );
        assert_eq!(
            scheduler.copies.available_permits(),
            total - 1,
            "warming copy must keep its permit past upgrade() until on_warmed swaps template"
        );
        scheduler.on_warmed(warmed).await;
        assert!(
            source.upgrade().is_none(),
            "activation kept the old generation"
        );
        assert!(scheduler.warm.active.is_none());
        assert_eq!(
            scheduler.copies.available_permits(),
            total,
            "on_warmed must release the warming copy permit after replacing template"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn dispatch_uses_the_callers_worker_and_releases_the_guard_last() {
        struct Guard {
            publication: std::sync::Weak<crate::search::PublicationResources>,
            released: mpsc::UnboundedSender<bool>,
        }
        impl Drop for Guard {
            fn drop(&mut self) {
                let _ = self.released.send(self.publication.upgrade().is_none());
            }
        }

        let fixture = LocalPublication::create("handoff").await;
        let reader = fixture.open_reader().await;
        let hooks = reader.test_hooks.clone();
        let (released, mut done) = mpsc::unbounded_channel();
        let guard = Guard {
            publication: Arc::downgrade(&reader.generation.publication),
            released,
        };
        // Only one async worker. A blocking-pool task also has a runtime
        // handle, but cannot run on this thread.
        let worker = tokio::spawn(async { std::thread::current().id() })
            .await
            .unwrap();
        // Keep a second reader alive until the scheduler shuts down.
        hooks
            .cache_warming
            .enabled
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let service = start_guarded(reader, guard, false, true, None)
            .await
            .unwrap();
        tokio::time::timeout(
            Duration::from_secs(10),
            hooks.cache_warming.entered.notified(),
        )
        .await
        .unwrap();
        service
            .call_json(
                ToolCall::Report,
                RequestAccess::Authenticated(fixture.subject()),
                Instant::now(),
                Arc::default(),
                false,
            )
            .await
            .unwrap();
        drop(service);
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(10), done.recv())
                .await
                .unwrap(),
            Some(true)
        );
        assert_eq!(hooks.request_thread.get(), Some(&worker));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn warming_yields_its_copy_to_a_request_at_concurrency_one() {
        let fixture = LocalPublication::create("warm-yield-concurrency-one").await;
        let mut config = fixture.config.clone();
        config.reader.concurrency = Some(1);
        config.embedding.reader_live = false;
        let reader = PreparedReader::open(&config).await.unwrap();
        assert_eq!(
            crate::generation::PreparationReservation::worker_count(&config),
            1
        );
        let hooks = reader.test_hooks.clone();
        hooks
            .cache_warming
            .enabled
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let service = start(reader).await.unwrap();
        tokio::time::timeout(
            Duration::from_secs(10),
            hooks.cache_warming.entered.notified(),
        )
        .await
        .expect("warming starts and holds the sole copy permit");

        let caller = service.clone();
        let subject = fixture.subject();
        let answer = tokio::spawn(async move {
            caller
                .call_json(
                    ToolCall::Report,
                    crate::serve::RequestAccess::Authenticated(subject),
                    Instant::now(),
                    Arc::default(),
                    false,
                )
                .await
        });
        tokio::time::timeout(Duration::from_secs(10), hooks.warming_busy.notified())
            .await
            .expect("warming yields its copy permit with Busy");
        let report = tokio::time::timeout(Duration::from_secs(10), answer)
            .await
            .expect("foreground request completes while cache_warming is still gated")
            .unwrap();
        assert!(report.is_ok(), "{report:?}");
        assert_eq!(
            hooks.copies_max.load(std::sync::atomic::Ordering::SeqCst),
            1
        );

        hooks
            .cache_warming
            .enabled
            .store(false, std::sync::atomic::Ordering::SeqCst);
        hooks.cache_warming.release.add_permits(1);
        tokio::time::timeout(Duration::from_secs(10), async {
            while service.publication().await["warm_ready"] != true {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("warming resumes and reaches warm_ready after the request finishes");
    }
}
