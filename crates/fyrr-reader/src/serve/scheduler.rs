use super::*;

fn blocking_thread_limit(worker_count: usize, concurrency: usize) -> usize {
    worker_count
        .saturating_add(concurrency.max(2))
        .saturating_add(2)
}

pub(crate) async fn start(reader: PreparedReader) -> Result<McpService> {
    start_guarded(reader, (), false, None).await
}

/// `start`, with a `guard` that the scheduler's thread holds until it ends.
/// With `sleeps`, the scheduler makes no storage request while it serves
/// nothing: after one check interval without a request it stops its version
/// checks, and the next request waits for a check before it is answered.
/// With a `room`, a namespace whose files do not fit the mirror asks for the
/// room of another one.
pub(crate) async fn start_guarded<G: Send + 'static>(
    reader: PreparedReader,
    guard: G,
    sleeps: bool,
    room: Option<Room>,
) -> Result<McpService> {
    #[cfg(test)]
    let (sample_events, _) = tokio::sync::broadcast::channel(16);
    #[cfg(test)]
    let observed_samples = sample_events.clone();
    let http = reader.config.reader.http.is_some();
    let instructions = reader
        .config
        .reader
        .served_instructions()
        .map(str::to_owned);
    let cap = reader.config.reader.concurrency;
    let worker_count = crate::generation::PreparationReservation::worker_count(&reader.config);
    let native_slots = Arc::new(tokio::sync::Semaphore::new(cap));
    #[cfg(test)]
    let observed_native_slots = native_slots.clone();
    let template = reader;
    // Each refresh lays the namespace's settings over the process configuration again.
    let config = template.process_config.as_ref().clone();
    let (sender, input) = mpsc::channel::<Job>(cap * 2);
    let publication = Arc::new(tokio::sync::RwLock::new(template.readiness_state()));
    let served = publication.clone();
    let context = PreparationContext::from_reader(&template, config.clone());
    let overtaken = template.head_cache.past(template.manifest.sequence);
    // A newer publication met by the open may have revoked rows of this one.
    let first_check = overtaken.then_some(Duration::from_secs(1));
    let (reload, control) = mpsc::channel::<oneshot::Sender<Result<Value>>>(1);
    let (prewarm, prewarm_asked) = mpsc::channel::<Instant>(1);
    std::thread::spawn(move || {
        // Dropped last: after the runtime and the readers it owned.
        let _guard = guard;
        // Native scans include CPU decoding on Tokio workers. Cap the pool on
        // large hosts; request admission and generation budgets remain separate.
        let worker_threads =
            std::thread::available_parallelism().map_or(2, |cpus| cpus.get().min(8));
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(worker_threads)
            // Every driver may park on native I/O. Two checksum verifiers can
            // also block; reserve those independently plus at least two I/O
            // workers (one per admitted request at scale). An artifact read on
            // a miss (a policy or an identity) is hashed and parsed here too:
            // it takes a thread for that time only, and waits for one when
            // none is free.
            .max_blocking_threads(blocking_thread_limit(worker_count, cap))
            .enable_all()
            .build()
            .unwrap_or_else(|error| panic!("reader runtime: {error:?}"));
        runtime.block_on(async move {
            Scheduler::new(
                context,
                config,
                first_check,
                sleeps,
                prewarm_asked,
                room,
                native_slots,
                template,
                input,
                control,
                served,
                worker_count,
                cap,
                #[cfg(test)]
                observed_samples,
            )
            .run()
            .await;
        });
    });
    Ok(McpService {
        #[cfg(test)]
        sample_events,
        #[cfg(test)]
        native_slots: observed_native_slots,
        http,
        instructions,
        sender,
        cancellations: Arc::new(std::sync::Mutex::new(std::collections::HashMap::new())),
        slots: Arc::new(tokio::sync::Semaphore::new(cap * 2)),
        reload,
        prewarm,
        publication,
    })
}

type ExecutionResult = (
    PreparedReader,
    Option<(crate::search::DenseCompletion, Option<i64>)>,
);
type PreparationCompletion = <VersionPreparation as std::future::Future>::Output;

/// How often the scheduler loop passes while it has work: a request pending
/// or running, a check, a warming or a prewarm. Idle, it passes when
/// something wakes it, when one of its timers is due, and, unless dormant,
/// every [`IDLE_TICK`].
const TICK: Duration = Duration::from_millis(10);
/// A gap between two passes of the scheduler loop, or past a timer of an
/// idle loop, that means the process did not run: far above the tick and a
/// busy host's scheduling delay.
const STALL: Duration = Duration::from_secs(1);
/// How often an idle scheduler that is not dormant passes: well below
/// [`STALL`], so that a gap from a pass at most this old says the process did
/// not run. A dormant one has no tick: it answers no request before a check
/// has read the head.
const IDLE_TICK: Duration = Duration::from_millis(500);
/// The shortest time between two accounting lines of the preparation budget.
const ACCOUNTING_INTERVAL: Duration = Duration::from_secs(1);

/// Whether an accounting line may be written at `now`, the last one having
/// been written at `reported`.
fn accounting_due(reported: Option<Instant>, now: Instant) -> bool {
    reported.is_none_or(|at| now >= at + ACCOUNTING_INTERVAL)
}
/// How long requests wait for the version check that follows such a gap
/// before they are answered from the version the reader holds.
const VERSION_WAIT: Duration = Duration::from_secs(2);

struct Scheduler {
    context: PreparationContext,
    config: fyrr_core::config::Config,
    interval: Duration,
    next_check: Instant,
    /// The last pass of the loop, on the monotonic and the wall clock.
    alive: (Instant, chrono::DateTime<chrono::Utc>),
    check_started: Instant,
    /// When the latest check that read the head and ended well started. A
    /// strong read waits for one that started after it arrived.
    checked: Option<Instant>,
    /// When the loop found that the process had not run for a while and a
    /// version check was due or cut off; cleared by a check started later.
    stalled: Option<Instant>,
    /// Whether the scheduler stops its checks when idle (`start_guarded`).
    sleeps: bool,
    /// No check runs, and no request is answered before one has read the head.
    dormant: bool,
    /// When the last request arrived while dormant: only a check that started
    /// after it ends the dormancy.
    woke: Option<Instant>,
    /// The last request that arrived or finished; the only measure of idleness.
    last_request: Instant,
    /// The requests to prewarm (`McpService::prewarm`).
    prewarm_asked: mpsc::Receiver<Instant>,
    /// Until when a prewarm in progress keeps the scheduler awake. It ends
    /// earlier with the warming it waits for, whatever the outcome.
    prewarm: Option<Instant>,
    preparation: Option<VersionPreparation>,
    warming: Option<(Arc<()>, VersionPreparation)>,
    warm_cancel: CancellationToken,
    /// A foreground request needed the warming copy's permit: yields warming
    /// with `Busy` without aborting any concurrent version check.
    warm_yield: CancellationToken,
    next_warm: Instant,
    warm_delay: Duration,
    warm_loss: Option<&'static str>,
    /// Where to ask for room in the mirror, if the reader holds more than this.
    room: Option<Room>,
    /// Room was made for the current loss: no more is asked for it.
    room_made: bool,
    handover: bool,
    reported_reserved: Option<u64>,
    /// When the last accounting line was written.
    reported_at: Option<Instant>,
    /// Whether the reservation changed since the last accounting line.
    unreported: bool,
    running: FuturesUnordered<tokio::task::JoinHandle<ExecutionResult>>,
    sample_cancel: CancellationToken,
    successful_dense: u64,
    selected_samples: u64,
    completed_samples: u64,
    pending: VecDeque<Job>,
    hup: tokio::signal::unix::Signal,
    tick: tokio::time::Interval,
    /// Set when the loop last waited idle: until its next timer, if any.
    asleep: Option<Option<Instant>>,
    eof: bool,
    reload_reply: Option<oneshot::Sender<Result<Value>>>,
    reload_force: bool,
    native_slots: Arc<tokio::sync::Semaphore>,
    /// A request gave its native permit up (for a provider wait or on drop).
    released: Arc<tokio::sync::Notify>,
    /// The request copies of the template that may be alive at once, the
    /// `worker_count` the generation's memory reservation counts besides the
    /// template. A copy holds its permit until it is dropped, also while its
    /// finished result waits in `running` and while it serves a recall sample.
    copies: Arc<tokio::sync::Semaphore>,
    #[cfg(test)]
    copies_total: usize,
    template: Option<PreparedReader>,
    input: mpsc::Receiver<Job>,
    control: mpsc::Receiver<oneshot::Sender<Result<Value>>>,
    served: Arc<tokio::sync::RwLock<crate::readiness::Readiness>>,
    cap: usize,
    #[cfg(test)]
    sample_events: tokio::sync::broadcast::Sender<Value>,
}

impl PreparationContext {
    fn from_reader(template: &PreparedReader, config: fyrr_core::config::Config) -> Self {
        Self {
            policy_cache: template.policy_cache.clone(),
            identity_cache: template.identity_cache.clone(),
            head_cache: template.head_cache.clone(),
            control_backend: template.control_backend.clone(),
            control_root: template.control_root.clone(),
            reranker: template.reranker.clone(),
            #[cfg(test)]
            test_hooks: template.test_hooks.clone(),
            config,
            mirror: template.mirror.clone(),
            query_embeddings: template.query_embeddings.clone(),
            cache: template.admission_cache.clone(),
            budget: template.preparation_budget.clone(),
        }
    }
}

impl Scheduler {
    #[allow(clippy::too_many_arguments)]
    fn new(
        context: PreparationContext,
        config: fyrr_core::config::Config,
        first_check: Option<Duration>,
        sleeps: bool,
        prewarm_asked: mpsc::Receiver<Instant>,
        room: Option<Room>,
        native_slots: Arc<tokio::sync::Semaphore>,
        template: PreparedReader,
        input: mpsc::Receiver<Job>,
        control: mpsc::Receiver<oneshot::Sender<Result<Value>>>,
        served: Arc<tokio::sync::RwLock<crate::readiness::Readiness>>,
        worker_count: usize,
        cap: usize,
        #[cfg(test)] sample_events: tokio::sync::broadcast::Sender<Value>,
    ) -> Self {
        let interval = config
            .reader
            .version_check_interval
            .as_duration()
            .min(Duration::from_secs(30));
        let started = Instant::now();
        let next_check = started + first_check.map_or(interval, |d| d.min(interval));
        #[cfg(test)]
        let held_tick = context
            .test_hooks
            .held_tick
            .load(std::sync::atomic::Ordering::SeqCst);
        #[cfg(not(test))]
        let held_tick = false;
        let warm_loss = (!template.preparation_reservation.warm()).then_some("memory_budget");
        let mut tick = if held_tick {
            let period = Duration::from_secs(3600);
            tokio::time::interval_at(Instant::now() + period, period)
        } else {
            tokio::time::interval(TICK)
        };
        // A process that did not run passes once, not once per missed tick.
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        Self {
            context,
            config,
            interval,
            next_check,
            alive: (started, fyrr_core::clock::now()),
            check_started: started,
            checked: None,
            stalled: None,
            sleeps,
            dormant: false,
            woke: None,
            last_request: started,
            prewarm_asked,
            prewarm: None,
            warm_cancel: CancellationToken::new(),
            warm_yield: CancellationToken::new(),
            next_warm: started,
            warm_loss,
            room,
            room_made: false,
            preparation: None,
            warming: None,
            warm_delay: Duration::from_secs(30),
            handover: false,
            reported_reserved: None,
            reported_at: None,
            unreported: false,
            running: FuturesUnordered::new(),
            sample_cancel: CancellationToken::new(),
            successful_dense: 0,
            selected_samples: 0,
            completed_samples: 0,
            pending: VecDeque::new(),
            hup: tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup())
                .unwrap_or_else(|error| panic!("signal: {error:?}")),
            tick,
            asleep: None,
            eof: false,
            reload_reply: None,
            reload_force: false,
            native_slots,
            released: Arc::default(),
            copies: Arc::new(tokio::sync::Semaphore::new(worker_count)),
            #[cfg(test)]
            copies_total: worker_count,
            template: Some(template),
            input,
            control,
            served,
            cap,
            #[cfg(test)]
            sample_events,
        }
    }
    async fn run(mut self) {
        // Only one recall can run at a time. Run it on a blocking thread off
        // this loop so flat-KNN CPU scans cannot stall job intake, dispatch,
        // cancellation, or stall detection.
        let mut sampling: FuturesUnordered<tokio::task::JoinHandle<SampleResult>> =
            FuturesUnordered::new();
        loop {
            let now = Instant::now();
            self.notice_stall(now);
            let sampling_idle = sampling.is_empty();
            self.end_prewarm(now);
            if self.sleeps
                && !self.dormant
                && now >= self.last_request + self.interval
                && self.pending.is_empty()
                && self.input.is_empty()
                && self.running.is_empty()
                && sampling_idle
                && self.preparation.is_none()
                && self.prewarm.is_none()
                && !self.handover
            {
                self.dormant = true;
                // A fill that goes on would ask storage for files while asleep.
                self.warm_cancel.cancel();
            }
            let reserved = self.context.budget.cap.saturating_sub(
                self.context.budget.permits.available_permits() as u64
                    * crate::generation::PAGE_BYTES,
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
                    self.context.budget.cap,
                    self.config.reader.memory_max_bytes.as_u64(),
                    crate::generation::PreparationReservation::rss().unwrap_or(0)
                ));
                self.reported_reserved = Some(reserved);
            }
            self.release_template_roots().await;
            if self.handover
                && self.running.is_empty()
                && sampling_idle
                && self.warming.is_none()
                && self.preparation.is_none()
            {
                if self.template.take().is_some() {
                    let removed = crate::sync::lock(&self.context.cache).retain_content(u64::MAX);
                    drop(removed);
                    self.next_check = now;
                }
                if now >= self.next_check {
                    self.prepare(Trigger::Reload);
                    self.next_check = now + self.interval;
                }
            } else if !self.handover
                && self.preparation.is_none()
                && now >= self.next_check
                && (!self.dormant || !self.pending.is_empty() || self.prewarm.is_some())
            {
                self.prepare(Trigger::Collect);
                self.next_check = now + self.interval;
            }
            // Warming downloads nothing while a request holds a pin of the
            // mirror (see `prewarm`), including one that outlives its query.
            if self.should_warm(now)
                && let Some(reader) = &self.template
                && let Ok(copy) = self.copies.clone().try_acquire_owned()
            {
                self.warm_cancel = CancellationToken::new();
                self.warm_yield = CancellationToken::new();
                self.warming = Some((
                    reader.generation_id.clone(),
                    prepare_warm(
                        reader,
                        copy,
                        self.warm_cancel.clone(),
                        self.warm_yield.clone(),
                    ),
                ));
            }
            if self.eof
                || !self.pending.is_empty()
                || !self.input.is_empty()
                || self.handover
                || self.preparation.is_some()
                || self.warming.is_some()
            {
                self.sample_cancel.cancel();
            }
            let mut retained = VecDeque::new();
            while let Some(job) = self.pending.pop_front() {
                let code = if job.timing.cancelled.is_cancelled() {
                    Some(Cancelled)
                } else if now >= job.timing.deadline {
                    Some(if self.handover {
                        Busy
                    } else {
                        DeadlineExceeded
                    })
                } else {
                    None
                };
                if let Some(code) = code {
                    let _ = job.reply.send(Err(code));
                } else {
                    retained.push_back(job);
                }
            }
            self.pending = retained;
            self.dispatch(now);
            if self.eof && self.pending.is_empty() && self.running.is_empty() && sampling.is_empty()
            {
                break;
            }
            let made = self.room.as_ref().map(|room| room.reply.clone());
            let busy = self.busy(now, sampling.is_empty());
            let timer = if busy { None } else { self.timer(now) };
            self.asleep = (!busy).then_some(timer);
            tokio::select! {
                _ = self.tick.tick(), if busy => {},
                () = self.released.notified() => {},
                () = tokio::time::sleep_until(timer.unwrap_or(now)),
                    if timer.is_some() => {},
                () = async {
                    match &made {
                        Some(made) => made.made.notified().await,
                        None => std::future::pending().await,
                    }
                } => {
                    // Warm at once rather than after the delay, if awake.
                    self.next_warm = Instant::now();
                    self.room_made = true;
                },
                Some(until) = self.prewarm_asked.recv() => self.on_prewarm(until),
                _ = self.hup.recv() => self.on_hup(),
                request = self.control.recv(), if self.reload_reply.is_none() => {
                    self.on_control(request);
                },
                Some(prepared) = futures::future::OptionFuture::from(self.preparation.as_mut()),
                    if self.preparation.is_some() => self.on_prepared(prepared).await,
                Some(warmed) = futures::future::OptionFuture::from(
                    self.warming.as_mut().map(|(_, task)| task)),
                    if self.warming.is_some() => self.on_warmed(warmed).await,
                Some(result) = self.running.next(), if !self.running.is_empty() => {
                    let Ok(result) = result else {
                        self.fail("request_task_failed").await;
                        break;
                    };
                    if let Some(work) = self.on_finished(result, sampling.is_empty()) {
                        sampling.push(work.spawn());
                    }
                },
                Some(result) = sampling.next(), if !sampling.is_empty() => {
                    let Ok(result) = result else {
                        self.fail("recall_task_failed").await;
                        break;
                    };
                    self.on_sample(result);
                },
                job = self.input.recv(), if !self.eof && self.pending.len() < self.cap => {
                    self.on_job(job);
                },
            }
        }
    }
    async fn fail(&mut self, reason: &str) {
        // Publish failure before dropping readers and native sessions:
        // their cleanup can delay destruction of the input receiver.
        self.input.close();
        self.sample_cancel.cancel();
        self.warm_cancel.cancel();
        self.served.write().await.ready = false;
        #[cfg(test)]
        self.context.test_hooks.scheduler_failed.notify_one();
        emit(format_args!(
            "telemetry reader_scheduler=unavailable reason={reason}"
        ));
    }
    async fn release_template_roots(&mut self) {
        if let Some(reader) = &mut self.template {
            reader.expire_pin();
            if reader.release_unreserved_roots() {
                // Only a version check sets or clears a failed check; sequential
                // handover keeps readiness false until the replacement activates.
                let mut served = self.served.write().await;
                let failed = served.check_failed;
                *served = reader.readiness_state();
                served.check_failed = failed;
                if self.handover {
                    served.ready = false;
                }
                drop(served);
                self.warm_loss = Some("memory_budget");
            }
        }
    }
    /// Whether `reader` can still be warmed to `WarmReady`. A generation whose
    /// warm estimate failed settlement cannot upgrade and is not retried.
    fn can_warm(reader: &PreparedReader) -> bool {
        reader.generation_state != crate::generation::GenerationState::WarmReady
            && reader.preparation_reservation.estimate_valid()
    }
    fn should_warm(&self, now: Instant) -> bool {
        !self.handover
            && !self.dormant
            && self.pending.is_empty()
            && self.running.is_empty()
            && self.preparation.is_none()
            && self.warming.is_none()
            && self.context.mirror.requests() == 0
            && now >= self.next_warm
            && self.template.as_ref().is_some_and(Self::can_warm)
    }
    /// Whether the loop has work that needs it to pass every tick: a request
    /// pending or running, a recall sample, a check, a warming, a prewarm, a
    /// handover, or a warming that is due but waits for the requests' pins.
    fn busy(&self, now: Instant, sampling_idle: bool) -> bool {
        !self.pending.is_empty()
            || !self.running.is_empty()
            || !sampling_idle
            || self.preparation.is_some()
            || self.warming.is_some()
            || self.prewarm.is_some()
            || self.handover
            || (self.warm_due(now) && self.context.mirror.requests() > 0)
    }
    /// Whether a warming of the template is due, pins aside.
    fn warm_due(&self, now: Instant) -> bool {
        !self.dormant && now >= self.next_warm && self.template.as_ref().is_some_and(Self::can_warm)
    }
    /// When an idle loop must pass next: unless dormant, at its idle tick and
    /// its next version check; when it falls dormant; when a warming is due;
    /// when a retired pin expires. `None`: only a request, a prewarm, a
    /// signal, a control or room made wakes it.
    fn timer(&self, now: Instant) -> Option<Instant> {
        let template = self.template.as_ref();
        let due = [
            (!self.dormant).then_some(now + IDLE_TICK),
            (!self.dormant).then_some(self.next_check),
            (self.sleeps && !self.dormant).then_some(self.last_request + self.interval),
            template
                .is_some_and(|reader| !self.dormant && Self::can_warm(reader))
                .then_some(self.next_warm),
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
    /// A process that did not run for a while missed its version checks: an
    /// environment frozen between requests runs only while it serves one, and
    /// a suspended host does not run at all. A busy loop passes every 10 ms
    /// and an idle one at least every [`IDLE_TICK`], so a longer gap from the
    /// last pass, on either clock, says the process did not run. A dormant
    /// loop has no tick: it is taken to have run until it woke or until its
    /// timer, whichever came first. When a check is due after such a gap it starts in this
    /// pass, or again once a check the gap cut off ends, and requests wait for
    /// it ([`VERSION_WAIT`] from the gap) rather than answer from a version
    /// the check is about to replace.
    fn notice_stall(&mut self, now: Instant) {
        // Only a dormant loop, which has no tick, is taken to have run until
        // its timer or until it woke; any other loop's gap is from its last
        // pass.
        if let Some(timer) = self.asleep.take().filter(|_| self.dormant) {
            let ran = timer
                .map_or(now, |timer| timer.min(now))
                .saturating_duration_since(self.alive.0);
            self.alive.0 += ran;
            self.alive.1 += chrono::Duration::from_std(ran).unwrap_or_default();
        }
        if self.stalled.is_some_and(|at| now >= at + VERSION_WAIT) {
            self.stalled = None;
        }
        let wall = fyrr_core::clock::now();
        let (seen, seen_wall) = std::mem::replace(&mut self.alive, (now, wall));
        let gap = now - seen;
        // A monotonic clock may stand still while the process is frozen.
        // Below a tick the difference is the distance between the two reads.
        let hidden = (wall - seen_wall)
            .to_std()
            .unwrap_or_default()
            .saturating_sub(gap);
        if hidden >= TICK {
            self.next_check = self.next_check.checked_sub(hidden).unwrap_or(now);
        }
        if gap + hidden >= STALL && now >= self.next_check {
            self.stalled = Some(now);
        }
    }
    /// Whether `job` still waits for a check. After a gap it waits no longer
    /// than [`VERSION_WAIT`], and no longer than half of the time it has. A
    /// dormant scheduler holds none of the version it would answer from, so it
    /// waits for the check as long as the request has time.
    fn awaits_check(&self, job: &Job, now: Instant) -> bool {
        let wait = VERSION_WAIT.min((job.timing.deadline - job.timing.arrived) / 2);
        self.dormant
            || self.unchecked(job)
            || (self.stalled.is_some() && now < job.timing.arrived + wait)
    }
    /// A strong read, which no check that started after it arrived has
    /// confirmed yet. It waits for one as long as it has time, and never
    /// runs on the view held before.
    fn unchecked(&self, job: &Job) -> bool {
        job.strong && !self.checked.is_some_and(|at| at >= job.timing.arrived)
    }
    fn prepare(&mut self, trigger: Trigger) {
        // The admission of a strong read read the head after the read arrived
        // (`HeadCache::read_strong`) and bound its subject to that head's
        // identity: the check uses that head, and starts when its read did, so
        // a strong read admitted on it is answered from it.
        let strong = self
            .pending
            .iter()
            .filter(|job| self.unchecked(job))
            .map(|job| job.timing.arrived)
            .max();
        let held = strong.and_then(|since| self.context.head_cache.held_since(since));
        self.check_started = held
            .as_ref()
            .map_or_else(Instant::now, |(started, _)| *started);
        self.preparation = Some(prepare_version(
            &self.context,
            self.template.as_ref(),
            trigger,
            self.warm_cancel.clone(),
            held.map(|(_, head)| head),
        ));
    }
    fn dispatch(&mut self, now: Instant) {
        // The oldest request that no longer waits for a check: one with
        // little time must not expire behind one that can wait longer.
        while !self.handover
            && let Some(template) = &self.template
            && let Some(next) = self
                .pending
                .iter()
                .position(|job| !self.awaits_check(job, now))
        {
            let Ok(copy) = self.copies.clone().try_acquire_owned() else {
                if self.warming.is_some() {
                    self.warm_yield.cancel();
                }
                #[cfg(test)]
                self.context.test_hooks.copy_waited.notify_one();
                break;
            };
            let Ok(permit) = self.native_slots.clone().try_acquire_owned() else {
                break;
            };
            let Some(mut job) = self.pending.remove(next) else {
                unreachable!("dispatch requires a pending job");
            };
            #[allow(clippy::cast_possible_truncation)]
            // Keep the sampling counter's wrapping policy.
            let query_index = match &job.request {
                ToolCall::Search(args) => {
                    self.selected_samples as usize
                        % args.search.queries.as_ref().map_or(1, Vec::len)
                }
                _ => 0,
            };
            job.recall_query_index = query_index;
            let mut reader = template.request();
            reader.copy_claim = Some(Arc::new(copy));
            #[cfg(test)]
            let hooks = {
                // Every copy alive holds one of the permits, this one's too.
                let live = self.copies_total - self.copies.available_permits();
                (self.context.test_hooks.copies_max)
                    .fetch_max(live, std::sync::atomic::Ordering::SeqCst);
                self.context.test_hooks.clone()
            };
            reader.execution_slot = Some(ExecutionSlot::new(
                self.native_slots.clone(),
                self.released.clone(),
                permit,
            ));
            let mut timing = RequestTiming {
                arrived: job.timing.arrived,
                deadline: job.timing.deadline,
                cancelled: job.timing.cancelled.clone(),
                authorization_build_us: 0,
            };
            job.timing.cancelled = CancellationToken::new();
            let pin = reader.mirror_pin.request();
            // A request does CPU work (decoding, scoring, excerpts) between
            // its awaits. Polled on a blocking thread of its own, which
            // `blocking_thread_limit` reserves, it keeps that work off the
            // runtime workers that run this loop and drive I/O. The permit
            // and pin move with it; completion returns the reader here.
            self.running.push(tokio::task::spawn_blocking(move || {
                tokio::runtime::Handle::current().block_on(async move {
                    let _pin = pin;
                    let admitted = job.subject.as_ref();
                    reader
                        .mirror
                        .start_request(admitted.is_some_and(|subject| subject.read_storage));
                    // The report reads no rows: it needs no principal.
                    if let Some(subject) = &job.subject
                        && !matches!(job.request, ToolCall::Report)
                    {
                        let granted = grant(&reader.head);
                        let rows = match &job.request {
                            ToolCall::Aggregate(_) | ToolCall::ListFilters(_) => false,
                            ToolCall::Search(args) => !args.is_listing(),
                            _ => true,
                        };
                        let bound = bounded(&timing, reader.bind_subject(subject, rows)).await;
                        if let Err(code) = bound {
                            // A binding its deadline stopped is answered
                            // before its cleanup (#399 N126).
                            let Err(code) = settle::<()>(&mut reader, granted, Err(code)).await
                            else {
                                unreachable!("a refused binding cannot settle successfully");
                            };
                            let _ = job.reply.send(Err(code));
                            if code == DeadlineExceeded {
                                clean_up(&mut reader).await;
                            }
                            reader.execution_slot.take();
                            return (reader, None);
                        }
                    }
                    timing.authorization_build_us = reader.admission_build_us;
                    let finished = execute(reader, job, timing).await;
                    #[cfg(test)]
                    hooks.request_return.wait_once().await;
                    finished
                })
            }));
        }
    }
    fn on_hup(&mut self) {
        self.sample_cancel.cancel();
        self.reload_force = true;
        if self.preparation.is_none() && !self.handover {
            self.prepare(Trigger::Reload);
            self.reload_force = false;
        }
    }
    /// A prewarm ends once the version it asked for is warm (or cannot warm),
    /// and no later than its time is up.
    fn end_prewarm(&mut self, now: Instant) {
        let settled = !self.dormant
            && self.preparation.is_none()
            && self.warming.is_none()
            && self
                .template
                .as_ref()
                .is_some_and(|reader| !Self::can_warm(reader));
        if settled || self.prewarm.is_some_and(|until| now >= until) {
            self.prewarm = None;
        }
    }
    /// Warms now rather than later and, like any request, wakes the scheduler.
    /// One more while a prewarm is in progress changes nothing.
    fn on_prewarm(&mut self, until: Instant) {
        if self.prewarm.is_some() {
            return;
        }
        self.wake();
        self.prewarm = Some(until);
        // A warming that failed is repeated when its delay has passed.
        if self.warm_loss.is_none() {
            self.next_warm = self.last_request;
        }
    }
    fn on_control(&mut self, request: Option<oneshot::Sender<Result<Value>>>) {
        self.sample_cancel.cancel();
        if let Some(request) = request {
            self.reload_reply = Some(request);
            self.reload_force = true;
            if self.preparation.is_none() && !self.handover {
                self.prepare(Trigger::Reload);
                self.reload_force = false;
            }
        }
    }
    async fn on_prepared(&mut self, prepared: PreparationCompletion) {
        self.preparation = None;
        // A check from before the gap read the head before it: run another.
        let outdated = self.stalled.is_some_and(|at| self.check_started < at);
        // A check from before the request that woke the namespace likewise.
        let early = self.woke.is_some_and(|at| self.check_started < at);
        // A check whose namespace was replaced meanwhile, or that started before
        // a strong read arrived, leaves that read waiting for the next one.
        let superseded = matches!(prepared, Ok(Err(PreparationSuperseded)));
        let behind = self
            .pending
            .iter()
            .any(|job| job.strong && (superseded || self.check_started < job.timing.arrived));
        if matches!(prepared, Ok(Ok(_))) {
            self.checked = Some(self.check_started);
        }
        // Readiness follows the last check that was not superseded.
        if !superseded {
            let failed = !matches!(prepared, Ok(Ok(_)) | Ok(Err(PreparationBudgetExhausted)));
            self.served.write().await.check_failed = failed;
        }
        if outdated || early {
            self.next_check = Instant::now();
        } else if matches!(prepared, Ok(Ok(_))) {
            self.stalled = None;
            self.dormant = false;
            self.woke = None;
        }
        match prepared {
            Ok(Ok(Some(new))) => {
                // Serving readiness retains the last active state
                // across a drain; abandoned preparations never log it.
                new.report_cache_degradation(self.served.read().await.cache_degraded);
                self.warm_cancel.cancel();
                let reader = self.template.insert(new);
                let removed = crate::sync::lock(&self.context.cache)
                    .retain_content(reader.manifest.lance_version);
                drop(removed);
                self.context.adopt(reader);
                // A newer publication that this preparation met may have revoked its rows.
                if reader.head_cache.past(reader.manifest.sequence) {
                    self.next_check = self.next_check.min(Instant::now() + Duration::from_secs(1));
                }
                self.handover = false;
                *self.served.write().await = reader.readiness_state();
                log_refresh("ready", reader.manifest.sequence);
                self.next_warm = Instant::now();
                if self.prewarm.is_none() {
                    self.next_warm += Duration::from_secs(30);
                }
                self.warm_delay = Duration::from_secs(30);
                self.room_made = false;
                self.warm_loss =
                    if reader.generation_state == crate::generation::GenerationState::Cold {
                        Some("memory_budget")
                    } else {
                        None
                    };
            }
            Ok(Ok(None)) => {}
            Ok(Err(PreparationBudgetExhausted)) if self.template.is_some() => {
                // Pause before draining, including mandatory ACL/restore switches.
                // Running requests own their old pins and claims independently.
                self.handover = true;
                self.warm_cancel.cancel();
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
                        job.strong && !superseded && job.timing.arrived <= self.check_started
                    });
                self.pending = kept;
                for job in failed {
                    let _ = job.reply.send(Err(StorageUnavailable));
                }
                if self.dormant {
                    // Nothing older may answer what waited for this check.
                    for job in self.pending.drain(..) {
                        let _ = job.reply.send(Err(StorageUnavailable));
                    }
                    self.prewarm = None;
                }
                log_refresh(
                    "retry",
                    self.template.as_ref().map_or(0, |r| r.manifest.sequence),
                );
                if behind {
                    self.next_check = Instant::now();
                } else if !outdated {
                    self.next_check = Instant::now() + Duration::from_secs(1);
                }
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
    async fn on_warmed(&mut self, warmed: PreparationCompletion) {
        let Some((source_id, _)) = self.warming.take() else {
            unreachable!("a warming completion owns its source generation");
        };
        let cut_off = self.handover || self.warm_cancel.is_cancelled();
        let superseded = matches!(warmed, Ok(Err(PreparationSuperseded)));
        let mut asked = false;
        if !cut_off {
            match warmed {
                Ok(Ok(Some(mut new)))
                    if self.template.as_ref().is_some_and(|r| {
                        Arc::ptr_eq(&r.generation_id, &source_id)
                            && r.manifest.sequence == new.manifest.sequence
                    }) =>
                {
                    new.report_cache_degradation(self.served.read().await.cache_degraded);
                    let old_copy = new.copy_claim.take();
                    let reader = self.template.insert(new);
                    drop(old_copy);
                    self.context.adopt(reader);
                    // Warming never sets or clears a failed check.
                    let mut served = self.served.write().await;
                    let failed = served.check_failed;
                    *served = reader.readiness_state();
                    served.check_failed = failed;
                    drop(served);
                    self.warm_loss = None;
                    self.room_made = false;
                    log_refresh("ready", reader.manifest.sequence);
                    emit(format_args!(
                        "telemetry namespace=warmed name={}",
                        self.config.namespace.name
                    ));
                }
                // Requests came first: warm again once none holds a pin.
                Ok(Err(Busy)) => {
                    #[cfg(test)]
                    self.context.test_hooks.warming_busy.notify_one();
                    self.next_warm = Instant::now();
                    return;
                }
                Ok(Err(reason)) => {
                    let capacity = reason == MirrorCapacityExhausted;
                    let reason = if capacity {
                        "mirror_capacity"
                    } else if reason == PreparationBudgetExhausted {
                        "memory_budget"
                    } else {
                        "warming_failed"
                    };
                    let first = self.warm_loss != Some(reason);
                    if first {
                        emit(format_args!(
                            "telemetry generation_preparation=degraded reason={reason}"
                        ));
                        self.warm_loss = Some(reason);
                    }
                    // For a loss, until room has been made once: later it is the
                    // fault of the pins, not of idle namespaces. Asked again only
                    // while none could be made.
                    let denied = self.room.as_ref().is_some_and(|room| {
                        room.reply
                            .denied
                            .swap(false, std::sync::atomic::Ordering::Relaxed)
                    });
                    if capacity && !self.room_made && (first || denied) {
                        asked = self.ask_for_room();
                    }
                }
                _ => {}
            }
            if superseded {
                // Newer than the version the reader holds: look for it now.
                if self.prewarm.is_some() {
                    self.next_check = Instant::now();
                }
            } else if !asked {
                self.prewarm = None;
            }
        }
        // The version that took the place of this one is warmed for the prewarm.
        if self.prewarm.is_some()
            && self
                .template
                .as_ref()
                .is_none_or(|reader| !Arc::ptr_eq(&reader.generation_id, &source_id))
        {
            return;
        }
        self.next_warm = Instant::now() + self.warm_delay;
        self.warm_delay = (self.warm_delay * 2).min(Duration::from_secs(300));
    }
    /// Asks the reader for the room of an idle namespace, if the files of this
    /// one would fit the mirror alone: otherwise no room made could help.
    /// Whether it asked.
    fn ask_for_room(&self) -> bool {
        let (Some(room), Some(reader)) = (&self.room, &self.template) else {
            return false;
        };
        // shortcut: the pins of the configured namespace, which cannot be
        // closed, are not counted, so a namespace that fits alone but not
        // beside them closes one other namespace and then reads from storage
        // until its next generation; count them when that is seen.
        let files: u64 = reader.manifest.files.iter().map(|f| f.size_bytes).sum();
        files <= reader.config.reader.mirror_max_bytes
            && room
                .asks
                .send((room.name.clone(), room.reply.clone()))
                .is_ok()
    }
    fn on_finished(&mut self, result: ExecutionResult, sampling_idle: bool) -> Option<SampleWork> {
        let (reader, dense) = result;
        self.last_request = Instant::now();
        if let Some((completion, expires)) = dense {
            self.successful_dense += 1;
            if self.successful_dense.is_multiple_of(100) {
                self.selected_samples += 1;
                let skip = if !sampling_idle {
                    Some(SampleSkip::InFlight)
                } else if !self.pending.is_empty()
                    || !self.input.is_empty()
                    || (self.config.embedding.reader_live && !self.running.is_empty())
                {
                    Some(SampleSkip::ForegroundQueued)
                } else if self.handover
                    || self.preparation.is_some()
                    || self.warming.is_some()
                    || self.template.as_ref().is_none_or(|current| {
                        !Arc::ptr_eq(&current.generation_id, &reader.generation_id)
                    })
                {
                    Some(SampleSkip::Preparation)
                } else {
                    None
                };
                let native = self.native_slots.clone().try_acquire_owned().ok();
                let skip =
                    skip.or_else(|| native.is_none().then_some(SampleSkip::ForegroundQueued));
                if let Some(reason) = skip {
                    self.report_sample(Err(reason));
                } else {
                    let sample = reader.recall_sample(completion, expires);
                    let pin = reader.mirror_pin.request();
                    self.sample_cancel = CancellationToken::new();
                    let cancelled = self.sample_cancel.clone();
                    self.report_sample(Ok(json!({"recall_started":1,"recall_in_flight":1})));
                    return Some(SampleWork {
                        reader,
                        sample,
                        pin,
                        native,
                        cancelled,
                        expires,
                    });
                }
            }
        }
        if let Some(template) = &mut self.template {
            template.learn(reader);
        }
        #[cfg(test)]
        self.context.test_hooks.request_finished.notify_one();

        None
    }
    fn on_sample(&mut self, sample: SampleResult) {
        let (reader, result, expires) = sample;

        // Foreground arrival or activation may race a ready reference.
        // Only the scheduler records measurements, after these checks.
        let result = if self.sample_cancel.is_cancelled()
            || self.eof
            || !self.pending.is_empty()
            || !self.input.is_empty()
            || self.handover
            || self.preparation.is_some()
            || self.warming.is_some()
            || self
                .template
                .as_ref()
                .is_none_or(|current| !Arc::ptr_eq(&current.generation_id, &reader.generation_id))
        {
            Err(SampleSkip::Cancelled)
        } else if expires.is_some_and(|expiry| {
            !crate::auth::unexpired(expiry, fyrr_core::clock::now().timestamp())
        }) {
            Err(SampleSkip::AuthorizationChanged)
        } else {
            result
        };
        if result.is_ok() {
            self.completed_samples += 1;
        }
        self.report_sample(result);
        if let Some(template) = &mut self.template {
            template.learn(reader);
        }
    }
    /// Notes that a request arrived, which ends the dormancy.
    fn wake(&mut self) {
        self.last_request = Instant::now();
        if self.dormant {
            self.next_check = self.last_request;
            self.woke = Some(self.last_request);
        }
    }
    fn on_job(&mut self, job: Option<Job>) {
        let Some(job) = job else {
            self.sample_cancel.cancel();
            self.eof = true;
            return;
        };
        // Ignore a job whose caller already answered it in the channel before
        // cancelling recall, waking a dormant namespace, or scheduling a check.
        if !job.queued.swap(false, std::sync::atomic::Ordering::AcqRel) {
            return;
        }
        self.sample_cancel.cancel();
        self.wake();
        #[cfg(feature = "test-store")]
        if crate::storage::test_store::version_check()
            == Some(crate::storage::test_store::VersionCheck::Every)
        {
            let now = Instant::now();
            self.next_check = now;
            self.stalled = Some(now);
        }
        // A strong read starts a check, unless the one running began after it arrived.
        if self.unchecked(&job)
            && (self.preparation.is_none() || self.check_started < job.timing.arrived)
        {
            self.next_check = self.last_request;
        }
        self.pending.push_back(job);
    }

    fn report_sample(&self, result: Result<Value, SampleSkip>) {
        let event = recall_telemetry(
            self.successful_dense,
            self.selected_samples,
            self.completed_samples,
            result,
        );
        #[cfg(test)]
        let _ = self.sample_events.send(event);
        #[cfg(not(test))]
        drop(event);
    }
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
        let tag = crate::storage::random_tag().unwrap();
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

            let dir = crate::test_support::TempDir::lance_pin(label);
            let store_root = dir.join("store");
            crate::mirror::MirrorStore::private_directory(&store_root).unwrap();
            let ns_root = store_root.join("namespaces/acme");
            std::fs::create_dir_all(&ns_root).unwrap();
            let dataset_path = ns_root.join("dataset.lance");
            let schema = Arc::new(Schema::new(vec![Field::new(
                "source_id",
                DataType::Utf8,
                false,
            )]));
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
            manifest.indexes.retain(|i| i.name == "readers_idx");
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
                api_key: None,
                expires: fyrr_core::clock::now().timestamp() + 3600,
            }
        }
    }

    fn scheduler_for(reader: PreparedReader) -> (Scheduler, mpsc::Sender<Job>) {
        let cap = reader.config.reader.concurrency;
        let worker_count = crate::generation::PreparationReservation::worker_count(&reader.config);
        let config = reader.process_config.as_ref().clone();
        let context = PreparationContext::from_reader(&reader, config.clone());
        let (sender, input) = mpsc::channel::<Job>(cap * 2);
        let (_, control) = mpsc::channel(1);
        let (_, prewarm_asked) = mpsc::channel(1);
        let served = Arc::new(tokio::sync::RwLock::new(reader.readiness_state()));
        let scheduler = Scheduler::new(
            context,
            config,
            None,
            true,
            prewarm_asked,
            None,
            Arc::new(tokio::sync::Semaphore::new(cap)),
            reader,
            input,
            control,
            served,
            worker_count,
            cap,
            tokio::sync::broadcast::channel(16).0,
        );
        (scheduler, sender)
    }

    fn degrade_estimate(scheduler: &Scheduler) {
        let res = &scheduler.template.as_ref().unwrap().preparation_reservation;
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
        scheduler.release_template_roots().await;
        let served = scheduler.served.read().await.clone();
        assert_eq!(served.state, crate::generation::GenerationState::Cold);
        assert!(!served.ready, "handover must keep ready=false");

        // Control: outside handover, ready stays true and check_failed is preserved.
        let mut control_reader = fixture.open_reader().await;
        control_reader.generation_state = crate::generation::GenerationState::WarmReady;
        let (mut control, _tx2) = scheduler_for(control_reader);
        control.served.write().await.check_failed = true;
        degrade_estimate(&control);
        control.release_template_roots().await;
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
        let cached = worker.admission.clone();
        worker.bind_subject(&subject, true).await.unwrap();
        assert!(Arc::ptr_eq(&worker.admission, &cached));

        let (mut scheduler, _tx) = scheduler_for(reader);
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
            CancellationToken::new(),
            None,
        )
        .await;
        assert!(matches!(prepared, Ok(Err(_))), "{prepared:?}");
        scheduler.on_prepared(prepared).await;

        worker.bind_subject(&subject, true).await.unwrap();
        assert!(
            Arc::ptr_eq(&worker.admission, &cached),
            "live cached admission must survive failed preparation"
        );

        // Activating a new generation evicts old-version cache entries.
        fixture.put_head(&fixture.head).await;
        let mut next = fixture.open_reader().await;
        let mut manifest = (*next.manifest).clone();
        manifest.lance_version += 1;
        next.manifest = Arc::new(manifest);
        scheduler.on_prepared(Ok(Ok(Some(next)))).await;
        worker.bind_subject(&subject, true).await.unwrap();
        assert!(
            !Arc::ptr_eq(&worker.admission, &cached),
            "activation must evict old-version admissions"
        );
    }

    #[tokio::test]
    async fn on_job_ignores_already_answered_dead_job() {
        let fixture = LocalPublication::create("dead-job").await;
        let (mut scheduler, _tx) = scheduler_for(fixture.open_reader().await);
        let past = Instant::now() - Duration::from_secs(60);
        let future = Instant::now() + Duration::from_secs(60);
        scheduler.dormant = true;
        scheduler.last_request = past;
        scheduler.next_check = future;
        scheduler.woke = None;

        let make_job = |queued: bool| {
            let (reply, _rx) = oneshot::channel();
            let now = Instant::now();
            let permit = Arc::new(
                Arc::new(tokio::sync::Semaphore::new(1))
                    .try_acquire_owned()
                    .unwrap(),
            );
            Job {
                request: ToolCall::Report,
                reply,
                sent: crate::response_budget::Sent::Json,
                timing: RequestTiming {
                    arrived: now,
                    deadline: now + Duration::from_secs(10),
                    cancelled: CancellationToken::new(),
                    authorization_build_us: 0,
                },
                subject: None,
                _permit: permit,
                response_claims: Arc::default(),
                recall_query_index: 0,
                strong: true,
                queued: Arc::new(std::sync::atomic::AtomicBool::new(queued)),
            }
        };

        scheduler.on_job(Some(make_job(false)));
        assert!(!scheduler.sample_cancel.is_cancelled());
        assert!(scheduler.dormant && scheduler.woke.is_none());
        assert_eq!(
            (scheduler.last_request, scheduler.next_check),
            (past, future)
        );
        assert!(scheduler.pending.is_empty());

        scheduler.on_job(Some(make_job(true)));
        assert!(scheduler.sample_cancel.is_cancelled() && scheduler.woke.is_some());
        assert!(scheduler.next_check < future && scheduler.pending.len() == 1);

        scheduler.sample_cancel = CancellationToken::new();
        scheduler.on_job(None);
        assert!(scheduler.sample_cancel.is_cancelled() && scheduler.eof);
    }

    #[tokio::test]
    async fn invalid_warm_estimate_stops_prepare_warm_retries_and_timers() {
        let fixture = LocalPublication::create("invalid-estimate").await;
        let mut reader = fixture.open_reader().await;
        reader.generation_state = crate::generation::GenerationState::Serving;
        let (mut scheduler, _tx) = scheduler_for(reader);
        let now = Instant::now();
        scheduler.next_warm = now - Duration::from_secs(1);

        assert!(scheduler.should_warm(now) && scheduler.warm_due(now));
        assert_eq!(scheduler.timer(now), Some(scheduler.next_warm));

        degrade_estimate(&scheduler);
        scheduler.release_template_roots().await;
        assert!(!scheduler.should_warm(now) && !scheduler.warm_due(now));
        assert!(scheduler.timer(now).is_some_and(|at| at > now));
        scheduler.prewarm = Some(now + Duration::from_secs(30));
        scheduler.end_prewarm(now);
        assert!(scheduler.prewarm.is_none());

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
        cold_reader.preparation_reservation = crate::generation::PreparationReservation::acquire(
            &fixture.config,
            &fixture.manifest,
            0,
            Arc::new(tokio::sync::Semaphore::new(cold_pages)),
        )
        .unwrap();
        cold_reader.generation_state = crate::generation::GenerationState::Cold;
        assert!(cold_reader.preparation_reservation.estimate_valid());
        let (mut cold_scheduler, _tx2) = scheduler_for(cold_reader);
        cold_scheduler.next_warm = now - Duration::from_secs(1);
        assert!(cold_scheduler.should_warm(now) && cold_scheduler.warm_due(now));
    }

    #[tokio::test]
    async fn prepare_warm_keeps_copy_claim_until_activation() {
        let fixture = LocalPublication::create("warm-copy-claim").await;
        let reader = fixture.open_reader().await;
        assert!(reader.preparation_reservation.warm());
        let (mut scheduler, _tx) = scheduler_for(reader);
        let total = scheduler.copies_total;
        let source_id = scheduler.template.as_ref().unwrap().generation_id.clone();
        let copy = scheduler.copies.clone().try_acquire_owned().unwrap();
        let handle = prepare_warm(
            scheduler.template.as_ref().unwrap(),
            copy,
            CancellationToken::new(),
            CancellationToken::new(),
        );
        scheduler.warming = Some((source_id, handle));
        let warmed = (&mut scheduler.warming.as_mut().unwrap().1).await;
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
        assert_eq!(
            scheduler.copies.available_permits(),
            total,
            "on_warmed must release the warming copy permit after replacing template"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn warming_yields_its_copy_to_a_request_at_concurrency_one() {
        let fixture = LocalPublication::create("warm-yield-concurrency-one").await;
        let mut config = fixture.config.clone();
        config.reader.concurrency = 1;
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
                    Some(subject),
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
