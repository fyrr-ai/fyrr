//! The task of one namespace in `writer serve`: its writes with their turns and leases asked
//! for, and its run of maintenance. The task of the configured namespace also has the coalescing
//! timer and the directory timer, and pulls the directory itself.
//!
//! Its loop is the one loop `writer serve` had before each namespace got its own task, restricted
//! to one namespace: the same rounds and the same rules for a turn after them. Where it waits for
//! another namespace, it waits in the scheduler, in a branch of its `select!` beside its timers.

use crate::WriterError;
use crate::commit::Queue;
use crate::maintenance::{Due, Outcome, Run};
use crate::scheduler::{Maintaining, Publishing, Readiness, Scheduler};
use crate::sweep::Found;
use fyrr_core::config::{Config, DirectoryProvider};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::{Instant, Interval};
use tokio_util::sync::CancellationToken;

/// What every task of `writer serve` shares.
#[derive(Debug)]
pub(super) struct Shared {
    /// Of the configured namespace.
    pub(super) config: Config,
    pub(super) scheduler: Arc<Scheduler>,
    pub(super) stop: Arc<AtomicBool>,
    pub(super) stop_admin: CancellationToken,
    /// A task holds it for reading through each round, turn and pull: a test that parks the
    /// service holds it for writing, so that no task is in one. Only builds whose tests park the
    /// service have it ([`fyrr_core::clock::PARKS`]).
    pub(super) park: Option<Arc<tokio::sync::RwLock<()>>>,
    /// Whoever started the tasks watches them through it; `writer serve` has none.
    pub(super) observer: Option<Arc<dyn Observer>>,
    /// Each round of the configured namespace's timer: it is one of every run's, as when one loop
    /// served them all.
    pub(super) ticks: watch::Receiver<u64>,
    pub(super) reports: mpsc::UnboundedSender<Report>,
    /// The deadline of a directory pull's read.
    pub(super) timeout: Duration,
}

impl Shared {
    /// Held through a round, turn or pull: see `park`.
    async fn between_rounds(&self) -> Option<tokio::sync::OwnedRwLockReadGuard<()>> {
        match &self.park {
            Some(park) => Some(park.clone().read_owned().await),
            None => None,
        }
    }
}

/// What a task shows whoever started it, and where it lets that one hold it.
pub(super) trait Observer: std::fmt::Debug + Send + Sync {
    /// The task chose `event`: `true` drops it unserved.
    fn chose(&self, _event: &Event) -> bool {
        false
    }
    /// The configured namespace finished a successful timer commit, even if idle.
    fn committed(&self, _began: std::time::Instant) {}
    /// A round of the task's writes begins.
    fn writes_round(&self) {}
    /// The task has looked at its queue for the last time and asks the router to end once this
    /// is done.
    fn leaving(&self) -> futures::future::BoxFuture<'_, ()> {
        Box::pin(std::future::ready(()))
    }
}

/// What the router tells a task.
pub(super) enum Control {
    /// The sweep found the namespace due, and its find has the place of number `.0`.
    Find(u64, Found),
    /// Another find waits: give the place `.0` up if its run waited out.
    Drop(u64),
}

/// What a task tells the router.
pub(super) enum Report {
    /// It holds nothing, and has taken in `received` writes and finds: it ends if nothing else was
    /// sent to it.
    Exit {
        namespace: String,
        generation: u64,
        received: u64,
        answer: oneshot::Sender<bool>,
    },
    /// The run of the find `.0` waited out.
    WaitedOut(u64),
    /// The place of the find `.0` is free.
    Gave(u64),
}

/// A task, as the router starts it.
pub(super) struct Owner {
    pub(super) namespace: String,
    pub(super) generation: u64,
    pub(super) queue: Queue,
    pub(super) control: mpsc::UnboundedReceiver<Control>,
}

/// What only the configured namespace's task has.
#[derive(Debug)]
pub(super) struct Timers {
    pub(super) timer: Interval,
    pub(super) directory: Interval,
    pub(super) ticks: watch::Sender<u64>,
}

pub(super) enum Round {
    /// The coalescing timer fired.
    Timer,
    /// There is a write of the API to publish.
    Writes,
    /// Nothing came for the gap in which another process takes a lease: maintenance goes on.
    Pause,
}

async fn next_round(timer: Option<&mut Interval>, queue: &mut Queue, maintains: bool) -> Round {
    tokio::select! {
        () = tick(timer) => Round::Timer,
        () = queue.ready() => Round::Writes,
        () = tokio::time::sleep(crate::commit::GAP), if maintains => Round::Pause,
    }
}

async fn tick(timer: Option<&mut Interval>) {
    match timer {
        Some(timer) => {
            timer.tick().await;
        }
        None => std::future::pending().await,
    }
}

pub(super) enum Event {
    Stop,
    Granted(Maintaining),
    Publish(Publishing),
    Pull,
    Round(Round),
    Tick,
    Control(Control),
    Leave,
}

struct Task {
    shared: Arc<Shared>,
    name: String,
    queue: Queue,
    run: Option<Run>,
    /// The find whose place its run has.
    swept: Option<u64>,
    /// Since when its run waits for the maintenance permit, if it does.
    place: Option<Instant>,
    /// The directory is not pulled before the next decision on a turn: its place was skipped
    /// during the last pull.
    defer_pull: bool,
    /// The finds it took in.
    received: u64,
    pins: crate::commit::Pins,
}

/// Serves `owner` until it holds nothing and the router lets it end, or until a stop. Returns
/// its namespace and generation.
#[allow(clippy::print_stderr)]
pub(super) async fn serve(
    shared: Arc<Shared>,
    owner: Owner,
    mut timers: Option<Timers>,
) -> (String, u64) {
    let Owner {
        namespace,
        generation,
        mut queue,
        mut control,
    } = owner;
    queue.tell(shared.scheduler.changed());
    let mut ticks = shared.ticks.clone();
    ticks.mark_unchanged();
    let serve = &shared.config.writer.serve;
    let committer = serve.committer;
    let configured = timers.is_some();
    let pulls = configured
        && (shared.config.identity.directory.links_file.is_some()
            || matches!(
                shared.config.identity.directory.provider,
                DirectoryProvider::Keycloak | DirectoryProvider::Snapshot
            ));
    let mut task = Task {
        shared: shared.clone(),
        name: namespace.clone(),
        queue,
        run: None,
        swept: None,
        place: None,
        defer_pull: false,
        received: 0,
        pins: crate::commit::Pins::default(),
    };
    // It waits for the publication permit.
    let mut publishing = false;
    let stop_admin = shared.stop_admin.clone();
    let scheduler = shared.scheduler.clone();
    loop {
        task.update(publishing);
        let leaves = (!configured
            && !publishing
            && task.run.is_none()
            && task.place.is_none()
            && task.swept.is_none())
        .then(|| task.queue.empty_from())
        .flatten();
        let (defer_pull, maintains, waits_turn) =
            (task.defer_pull, task.run.is_some(), task.place.is_some());
        let pause = maintains && !waits_turn;
        let (timer, directory) = match &mut timers {
            Some(timers) => (Some(&mut timers.timer), Some(&mut timers.directory)),
            None => (None, None),
        };
        let queue = &mut task.queue;
        let event = tokio::select! {
            biased;
            () = stop_admin.cancelled() => Event::Stop,
            granted = scheduler.granted(&namespace, &stop_admin), if waits_turn => {
                granted.map_or(Event::Stop, Event::Granted)
            },
            permit = scheduler.publication(&namespace, &stop_admin), if publishing => {
                permit.map_or(Event::Stop, Event::Publish)
            },
            // Between these, as between the arms of the one loop before, the choice is free.
            event = async {
                let (pull, round) = (pulls && !defer_pull, committer && !publishing);
                tokio::select! {
                    event = pull_or_round(directory, pull, timer, queue, pause, round), if pull || round => event,
                    Ok(()) = ticks.changed(), if !configured && pause && committer => Event::Tick,
                    Some(control) = control.recv() => Event::Control(control),
                    () = sleep_until(leaves), if leaves.is_some() => Event::Leave,
                    else => std::future::pending().await,
                }
            } => event,
        };
        if let Some(observer) = &shared.observer
            && observer.chose(&event)
        {
            continue;
        }
        match event {
            Event::Stop => break,
            Event::Granted(permit) => {
                if task.granted(permit).await {
                    break;
                }
                ticks.mark_unchanged();
                task.boundary();
            }
            Event::Publish(permit) => {
                publishing = false;
                if task.round(Round::Writes, Some(permit), None).await {
                    break;
                }
                task.boundary();
            }
            Event::Pull => task.pull().await,
            Event::Round(Round::Writes) if !configured => {
                // A write of the API waits for its place among the namespaces. A round that only
                // gives back a lease asked for publishes nothing and waits for no place: it has
                // no write, so none would come before it.
                if let Some(observer) = &shared.observer {
                    observer.writes_round();
                }
                if task.give_back().await {
                    task.boundary();
                } else {
                    publishing = true;
                }
            }
            Event::Round(round) => {
                if task.round(round, None, timers.as_ref()).await {
                    break;
                }
                task.boundary();
            }
            Event::Tick => {
                let _round = task.shared.between_rounds().await;
                task.maintain(false).await;
                if task.shared.stop.load(Ordering::Acquire) {
                    break;
                }
                task.boundary();
            }
            Event::Control(Control::Find(number, found)) => task.find(number, found),
            Event::Control(Control::Drop(number)) => task.give_up(number),
            Event::Leave => {
                if task
                    .queue
                    .empty_from()
                    .is_some_and(|at| at <= Instant::now())
                    && task.leaves(generation).await
                {
                    break;
                }
            }
        }
    }
    let Task {
        queue, swept, name, ..
    } = task;
    queue.close().await;
    if let Some(number) = swept {
        let _ = shared.reports.send(Report::Gave(number));
    }
    shared.scheduler.forget(&name);
    crate::telemetry::clear_pending_envelopes(&name);
    (namespace, generation)
}

/// A pull of the directory or a round, whichever is ready; when both are, either, as when they
/// were two of the four arms of the one loop before: another arm beside them does not
/// change the odds between the two.
async fn pull_or_round(
    directory: Option<&mut Interval>,
    pull: bool,
    timer: Option<&mut Interval>,
    queue: &mut Queue,
    maintains: bool,
    round: bool,
) -> Event {
    tokio::select! {
        () = tick(directory), if pull => Event::Pull,
        round = next_round(timer, queue, maintains), if round => Event::Round(round),
    }
}

async fn sleep_until(at: Option<Instant>) {
    match at {
        Some(at) => tokio::time::sleep_until(at).await,
        None => std::future::pending().await,
    }
}

impl Task {
    fn configured(&self) -> bool {
        self.name == self.shared.config.namespace.name
    }

    /// Tells the scheduler when its writes are due, and whether it can take a turn now.
    fn update(&mut self, publishing: bool) {
        let scheduler = &self.shared.scheduler;
        if !self.configured() {
            scheduler.due(&self.name, self.queue.due_of());
        }
        if self.place.is_some() {
            let ready = if self.queue.asks_another() {
                Readiness::Foreign
            } else if publishing || self.queue.holds() {
                Readiness::Writes
            } else {
                Readiness::Ready
            };
            scheduler.ready(&self.name, ready);
        }
    }

    /// Between two rounds: a swept run that waited out says so, and the router decides whether
    /// it gives its place up.
    fn boundary(&mut self) {
        self.settle();
        if let (Some(number), Some(run)) = (self.swept, &self.run)
            && run.waited_out()
        {
            let _ = self.shared.reports.send(Report::WaitedOut(number));
        }
    }

    /// The time its run waited for the permit is other runs' turns.
    fn settle(&mut self) {
        if let (Some(since), Some(run)) = (&mut self.place, &mut self.run) {
            run.other_turns(since.elapsed());
            *since = Instant::now();
        }
    }

    /// Whether main's rules give its run no turn now. After a round of writes (`written`) only
    /// what keeps a namespace bounded is done, one step of it, and what is overdue.
    fn denied(&mut self, written: bool) -> bool {
        let Some(run) = &self.run else {
            return true;
        };
        let (overdue, next_step) = (run.overdue(), run.next_step());
        let stop = self.shared.stop.load(Ordering::Acquire);
        let waits =
            stop || self.shared.scheduler.schema_change_waits(&self.name) || self.queue.waits();
        (!written && (waits || self.queue.in_gap()))
            || self.queue.passed()
            || (written && !overdue && !next_step)
            // Another process has the lease, which a write of this one is to get next.
            || self.queue.asks()
    }

    /// A round's or a tick's decision on a turn of its run: now, when the permit is free, or once
    /// it is granted to its place.
    async fn maintain(&mut self, written: bool) {
        if self.run.is_none() {
            return;
        }
        if self.denied(written) {
            if let Some(run) = &mut self.run {
                run.passed_over(Duration::ZERO);
            }
            self.leave();
            return;
        }
        let one_step = self
            .run
            .as_ref()
            .is_some_and(|run| run.step_only() || (written && !run.overdue()));
        match self.shared.scheduler.maintain(&self.name) {
            Some(permit) => {
                self.settle();
                self.place = None;
                self.turn(permit, one_step).await;
            }
            None => {
                self.place.get_or_insert_with(Instant::now);
            }
        }
    }

    fn leave(&mut self) {
        self.settle();
        self.place = None;
        self.defer_pull = false;
        self.shared.scheduler.leave(&self.name);
    }

    /// The permit came to its place, between two rounds. Returns whether it stops.
    async fn granted(&mut self, permit: Maintaining) -> bool {
        self.settle();
        self.place = None;
        self.defer_pull = false;
        if self.denied(false) {
            drop(permit);
            if let Some(run) = &mut self.run {
                run.passed_over(Duration::ZERO);
            }
            return self.shared.stop.load(Ordering::Acquire);
        }
        let _turn = self.shared.between_rounds().await;
        let one_step = self.run.as_ref().is_some_and(Run::step_only);
        self.turn(permit, one_step).await;
        self.shared.stop.load(Ordering::Acquire)
    }

    /// A turn of its run, under the permit.
    #[allow(clippy::print_stderr)]
    async fn turn(&mut self, permit: Maintaining, one_step: bool) {
        self.defer_pull = false;
        let Some(mut run) = self.run.take() else {
            return;
        };
        let namespace = self.shared.config.named(&self.name);
        let (stop, queue) = (&self.shared.stop, &mut self.queue);
        let mut waits = || {
            stop.load(Ordering::Acquire)
                || self.shared.scheduler.schema_change_waits(&self.name)
                || queue.waits()
        };
        let turn = crate::maintenance::turn(&namespace, &mut run, one_step, &mut waits).await;
        self.queue.pass();
        match turn {
            Ok(Outcome::Completed) => eprintln!("writer_service event=maintained"),
            Ok(Outcome::Ended) => {}
            Ok(Outcome::GoesOn) => self.run = Some(run),
            Err(WriterError::CommitterBusy) => {
                eprintln!("writer_service event=committer_busy");
                // What another process works on is not idle.
                if !run.is_idle() {
                    self.run = Some(run);
                }
            }
            Err(error)
                if error.is_storage_unavailable()
                    && run.is_idle()
                    && matches!(fyrr_storage::optional_head(&namespace).await, Ok(None)) =>
            {
                crate::telemetry::clear_pending_envelopes(&self.name);
            }
            Err(error) => eprintln!(
                "writer_service event=maintenance_failed namespace={} code={}{}",
                self.name,
                error.as_str(),
                error.cause_field()
            ),
        }
        drop(permit);
        if self.run.is_none() {
            self.gave();
        }
    }

    /// Its swept run is no longer one, or is gone: the place of its find is free.
    fn gave(&mut self) {
        if let Some(number) = self.swept.take() {
            let _ = self.shared.reports.send(Report::Gave(number));
        }
    }

    /// Begins the run that is `due`, unless it has one.
    fn note(&mut self, due: &Due) {
        match &mut self.run {
            Some(run) => run.note(due),
            None if due.any() => {
                let mut run = Run::default();
                run.note(due);
                self.run = Some(run);
            }
            None => {}
        }
        // What is written here is maintained like any other.
        if self.run.as_ref().is_some_and(|run| !run.is_idle()) {
            self.gave();
        }
    }

    /// One round, as the one loop before ran it for each namespace, and the decision on a turn
    /// after it. Returns whether it stops.
    async fn round(
        &mut self,
        round: Round,
        permit: Option<Publishing>,
        timers: Option<&Timers>,
    ) -> bool {
        let shared = self.shared.clone();
        let _round = shared.between_rounds().await;
        let stop = &shared.stop;
        let config = match round {
            Round::Timer => Some(shared.config.clone()),
            Round::Writes if self.queue.due_now() => Some(shared.config.named(&self.name)),
            Round::Writes | Round::Pause => None,
        };
        let mut ended = false;
        if let Some(config) = config {
            let name = &config.namespace.name;
            let began = std::time::Instant::now();
            let tick = if let Round::Timer = round {
                let commit = crate::commit::commit_until_stopped(
                    &config,
                    false,
                    Some(stop),
                    Some(&self.pins),
                );
                commit.await.map(|(_, tick)| tick)
            } else {
                let one_group = self.run.as_ref().is_some_and(Run::next_step);
                let scheduler = &shared.scheduler;
                let contended = || scheduler.contended(name);
                crate::commit::direct(&config, &mut self.queue, one_group, stop, &contended).await
            };
            let failed = self.record(tick, began, &round);
            if stop.load(Ordering::Acquire) {
                return true;
            }
            if !failed
                && matches!(round, Round::Timer)
                && let Some(observer) = &shared.observer
            {
                observer.committed(began);
            }
            if matches!(round, Round::Writes) {
                if failed {
                    self.queue.end(true);
                } else {
                    ended = true;
                }
            }
        }
        // A maintenance turn uses its own slot. Release the publication slot first.
        drop(permit);
        if let (Round::Timer, Some(timers)) = (&round, timers) {
            timers.ticks.send_modify(|ticks| *ticks += 1);
        }
        let written = matches!(round, Round::Writes);
        let maintain_started = Instant::now();
        self.maintain(written).await;
        let maintain_elapsed = maintain_started.elapsed();
        if stop.load(Ordering::Acquire) {
            return true;
        }
        if ended {
            self.queue.end_after(false, maintain_elapsed);
        }
        false
    }

    /// Record the round, remember its maintenance and return whether the commit failed.
    #[allow(clippy::print_stderr)]
    fn record(
        &mut self,
        tick: crate::Result<crate::commit::Tick>,
        began: std::time::Instant,
        round: &Round,
    ) -> bool {
        let failed = tick.is_err();
        let outcome = match tick {
            Ok(tick) => {
                let outcome = if tick.published { "published" } else { "idle" };
                eprintln!("writer_service event={outcome}");
                // The tick judged this from the manifest it read anyway. Of writes that
                // gave up it read none.
                if self.shared.config.writer.serve.maintenance
                    && (tick.published || tick.maintenance.any() || matches!(round, Round::Timer))
                {
                    self.note(&tick.maintenance);
                }
                if tick.published {
                    fyrr_reader::metrics::observe(
                        &crate::telemetry::COMMIT_DURATION,
                        &[],
                        began.elapsed(),
                    );
                }
                outcome
            }
            Err(WriterError::CommitterBusy) => {
                eprintln!("writer_service event=committer_busy");
                "busy"
            }
            Err(error) => {
                eprintln!(
                    "writer_service event=commit_failed code={}{}",
                    error.as_str(),
                    error.cause_field()
                );
                "failed"
            }
        };
        fyrr_reader::metrics::add(&crate::telemetry::COMMIT_ROUNDS, &[("outcome", outcome)], 1);
        failed
    }

    /// A round of its writes that only gives back a lease asked for, no write to its namespace
    /// waiting: it publishes nothing, so it needs no publication permit.
    /// False when a write waits: its round waits for the permit.
    #[allow(clippy::print_stderr)]
    async fn give_back(&mut self) -> bool {
        let shared = self.shared.clone();
        let _round = shared.between_rounds().await;
        let failed = match self.queue.give_back().await {
            Ok(false) => return false,
            Ok(true) => {
                eprintln!("writer_service event=idle");
                false
            }
            Err(error) => {
                eprintln!(
                    "writer_service event=commit_failed code={}{}",
                    error.as_str(),
                    error.cause_field()
                );
                true
            }
        };
        let outcome = if failed { "failed" } else { "idle" };
        fyrr_reader::metrics::add(&crate::telemetry::COMMIT_ROUNDS, &[("outcome", outcome)], 1);
        self.queue.end(failed);
        true
    }

    /// Pulls the directory. Its place for a turn, if it has one, is skipped meanwhile, and comes
    /// first after it.
    #[allow(clippy::print_stderr)]
    async fn pull(&mut self) {
        let shared = self.shared.clone();
        // A stop ends the pull's read and releases the lease; an error of its publication is
        // logged as without a stop.
        self.pulling(async |task| {
            let pulled = crate::directory_pull::pull_during(
                &shared.config,
                shared.timeout,
                Some(&shared.stop_admin),
                |lease, done| task.write_during_pull(lease, done),
            );
            if let Err(error) = pulled.await {
                eprintln!(
                    "writer_service event=directory_pull_failed code={}{}",
                    error.as_str(),
                    error.cause_field()
                );
            }
        })
        .await;
    }

    /// Only the configured namespace runs pulls. As in a normal write round, it
    /// needs no publication permit. Maintenance resumes after the pull releases.
    async fn write_during_pull(
        &mut self,
        lease: Arc<crate::lease::LeaseGuard>,
        done: CancellationToken,
    ) {
        let shared = self.shared.clone();
        if !shared.config.writer.serve.committer || self.queue.asks() {
            return;
        }
        loop {
            tokio::select! {
                biased;
                () = done.cancelled() => return,
                () = self.queue.ready() => {}
            }
            if !self.queue.due_now() {
                continue;
            }
            let began = std::time::Instant::now();
            let contended = || done.is_cancelled() || shared.scheduler.contended(&self.name);
            let result = crate::commit::direct::direct_with(
                &shared.config,
                &mut self.queue,
                self.run.as_ref().is_some_and(Run::next_step),
                &shared.stop,
                &contended,
                Some(lease.clone()),
            )
            .await;
            let failed = self.record(result, began, &Round::Writes);
            self.queue.end(failed);
            if failed || shared.stop.load(Ordering::Acquire) {
                return;
            }
        }
    }

    /// Runs `pull` between two rounds, with its place, if it has one, skipped meanwhile.
    async fn pulling(&mut self, pull: impl AsyncFnOnce(&mut Self)) {
        let shared = self.shared.clone();
        if self.place.is_some() {
            shared.scheduler.ready(&self.name, Readiness::Pulling);
        }
        {
            let _pull = shared.between_rounds().await;
            pull(self).await;
        }
        if self.place.is_some() {
            self.update(false);
            self.defer_pull = shared.scheduler.skipped(&self.name);
        }
    }

    /// A find of the sweep, which has the place `number`: an idle run, unless it has a run or a
    /// write waits, which judges the namespace as it is published.
    fn find(&mut self, number: u64, found: Found) {
        self.received += 1;
        if self.run.is_some() || self.queue.holds() {
            let _ = self.shared.reports.send(Report::Gave(number));
        } else {
            self.run = Some(Run::idle(&found.due, found.completed));
            self.swept = Some(number);
        }
    }

    /// Another find waits: the run of the find `number` gives its place up if it still has it and
    /// waited out.
    fn give_up(&mut self, number: u64) {
        self.settle();
        let waited_out = self
            .run
            .as_ref()
            .is_some_and(|run| run.is_idle() && run.waited_out());
        if self.swept == Some(number) && waited_out {
            self.run = None;
            self.leave();
            self.gave();
        }
    }

    /// Asks the router to end. It does unless something was sent meanwhile.
    async fn leaves(&mut self, generation: u64) -> bool {
        if let Some(observer) = &self.shared.observer {
            observer.leaving().await;
        }
        let received = self.queue.received() + self.received;
        // A write taken in with the count, after the last look, is published first: the router
        // would let it end, as it sent no more than that.
        if self.queue.empty_from().is_none() {
            return false;
        }
        let (answer, answered) = oneshot::channel();
        let exit = Report::Exit {
            namespace: self.name.clone(),
            generation,
            received,
            answer,
        };
        if self.shared.reports.send(exit).is_err() {
            return true;
        }
        answered.await.unwrap_or(true)
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use crate::lease::Held;

    pub(in crate::serve) fn shared(config: &Config) -> Arc<Shared> {
        shared_with(config, mpsc::unbounded_channel().0)
    }

    pub(in crate::serve) fn shared_with(
        config: &Config,
        reports: mpsc::UnboundedSender<Report>,
    ) -> Arc<Shared> {
        observed(config, reports, None)
    }

    fn observed(
        config: &Config,
        reports: mpsc::UnboundedSender<Report>,
        observer: Option<Arc<dyn Observer>>,
    ) -> Arc<Shared> {
        Arc::new(Shared {
            config: config.clone(),
            scheduler: Scheduler::new(&config.namespace.name),
            stop: Arc::default(),
            stop_admin: CancellationToken::new(),
            park: Some(Arc::default()),
            observer,
            ticks: watch::channel(0).1,
            reports,
            timeout: Duration::from_secs(1),
        })
    }

    fn task(shared: &Arc<Shared>, queue: Queue) -> Task {
        Task {
            shared: shared.clone(),
            name: shared.config.namespace.name.clone(),
            queue,
            run: None,
            swept: None,
            place: None,
            defer_pull: false,
            received: 0,
            pins: crate::commit::Pins::default(),
        }
    }

    /// No turn begins before a write that is to be published, unless it comes after a round and
    /// the write waited behind none, nor in a namespace whose lease a write of it asks for. A turn
    /// that begins here fails, as the namespace has no policy, and its run is forgotten.
    #[tokio::test]
    async fn a_turn_does_not_go_before_a_write_that_waits() {
        let (config, root) = crate::lease::tests::local_config("turns");
        crate::lease::tests::put_head(&config).await;
        let name = config.namespace.name.as_str();
        let shared = shared(&config);
        let (writes, queue) = Queue::new();
        let mut task = task(&shared, queue);
        let begins = async |task: &mut Task, written| {
            let due = Due {
                step: true,
                ..Default::default()
            };
            task.run = None;
            task.note(&due);
            task.maintain(written).await;
            task.shared.scheduler.leave(name);
            task.place = None;
            task.run.is_none()
        };
        assert!(begins(&mut task, false).await);
        let (waits, _answer) = crate::commit::direct::tests::write(&config, "");
        assert!(writes.send(waits).is_ok());
        assert!(!begins(&mut task, false).await, "the timer fired");
        assert!(begins(&mut task, true).await, "it came meanwhile");
        assert!(!begins(&mut task, true).await, "it waited behind that turn");

        // Another process has the lease: the namespace is asked for it.
        let other = Held::acquire(&config).await.unwrap();
        let stop = AtomicBool::new(false);
        let busy = crate::commit::direct(&config, &mut task.queue, false, &stop, &|| false);
        assert_eq!(busy.await.err(), Some(WriterError::CommitterBusy));
        task.queue.end(true);
        other.release().await.unwrap();
        assert!(!begins(&mut task, false).await);
        task.queue.close().await;
        std::fs::remove_dir_all(root).unwrap();
    }

    /// The permit freed while the configured namespace pulls goes to the place behind its own,
    /// which is skipped; after the pull its place comes first, and the next pull waits for the
    /// decision on a turn.
    #[tokio::test]
    async fn a_place_skipped_during_a_pull_comes_first_and_defers_the_next_pull() {
        let (config, _) = crate::lease::tests::local_config("pulls");
        let shared = shared(&config);
        let scheduler = shared.scheduler.clone();
        let (_, queue) = Queue::new();
        let mut task = task(&shared, queue);
        let holder = scheduler.maintain("holder").unwrap();
        task.note(&Due {
            step: true,
            ..Default::default()
        });
        task.maintain(false).await;
        assert!(task.place.is_some(), "it waits for the permit");
        assert!(scheduler.maintain("other").is_none());
        task.pulling(async |_| drop(holder)).await;
        let other = scheduler.maintain("other");
        assert!(
            other.is_some(),
            "granted to the place behind it while it pulled"
        );
        assert!(task.defer_pull, "the next pull waits");
        drop(other);
        let stop = CancellationToken::new();
        let granted = scheduler.granted(&task.name, &stop);
        tokio::pin!(granted);
        assert!(
            futures::poll!(granted.as_mut()).is_ready(),
            "its place first"
        );
    }

    fn found(namespace: &str) -> Found {
        Found {
            namespace: namespace.into(),
            due: Due {
                step: true,
                ..Default::default()
            },
            completed: None,
        }
    }

    fn gaves(reports: &mut mpsc::UnboundedReceiver<Report>) -> Vec<u64> {
        let mut gave = Vec::new();
        while let Ok(report) = reports.try_recv() {
            if let Report::Gave(number) = report {
                gave.push(number);
            }
        }
        gave
    }

    /// A find that creates no run gives its place back at once: the namespace has a run, or a
    /// write of it waits.
    #[tokio::test]
    async fn a_find_that_creates_no_run_gives_its_place_back_at_once() {
        let (config, _) = crate::lease::tests::local_config("finds");
        let (reports, mut reported) = mpsc::unbounded_channel();
        let shared = shared_with(&config, reports);
        let (writes, queue) = Queue::new();
        let mut task = task(&shared, queue);
        let (write, _answer) = crate::commit::direct::tests::write(&config, "");
        assert!(writes.send(write).is_ok());
        task.find(1, found("finds"));
        assert!(task.run.is_none() && task.swept.is_none());
        assert_eq!(gaves(&mut reported), [1]);

        let (_, queue) = Queue::new();
        let mut task = super::tests::task(&shared, queue);
        task.note(&Due {
            step: true,
            ..Default::default()
        });
        task.find(2, found("finds"));
        assert!(task.swept.is_none() && !task.run.as_ref().unwrap().is_idle());
        assert_eq!(gaves(&mut reported), [2]);
        assert_eq!(task.received, 1);
    }

    /// A write that makes the swept run of its namespace one like any other gives the place back,
    /// once: a `Drop` that comes after it is not of that run.
    #[tokio::test(start_paused = true)]
    async fn a_write_between_waited_out_and_drop_gives_the_place_back_once() {
        let (config, _) = crate::lease::tests::local_config("swept");
        let (reports, mut reported) = mpsc::unbounded_channel();
        let shared = shared_with(&config, reports);
        let (_, queue) = Queue::new();
        let mut task = task(&shared, queue);
        task.find(7, found("swept"));
        assert_eq!(task.swept, Some(7));
        task.run.as_mut().unwrap().passed_over(Duration::ZERO);
        tokio::time::advance(crate::commit::TURN).await;
        task.boundary();
        assert!(matches!(reported.try_recv(), Ok(Report::WaitedOut(7))));
        // Its namespace is published to.
        task.note(&Due::default());
        assert_eq!(gaves(&mut reported), [7]);
        task.give_up(7);
        assert!(task.run.as_ref().is_some_and(|run| !run.is_idle()));
        assert!(gaves(&mut reported).is_empty());
        task.boundary();
        assert!(reported.try_recv().is_err(), "no longer a swept run");
    }

    /// A swept run that waited out gives its place up on a `Drop`; one that did not, or the place
    /// of another find, keeps it. The time it waits for the permit does not count.
    #[tokio::test(start_paused = true)]
    async fn only_a_swept_run_that_waited_out_gives_its_place_up() {
        let (config, _) = crate::lease::tests::local_config("gives");
        let (reports, mut reported) = mpsc::unbounded_channel();
        let shared = shared_with(&config, reports);
        let (_, queue) = Queue::new();
        let mut task = task(&shared, queue);
        task.find(3, found("gives"));
        task.run.as_mut().unwrap().passed_over(Duration::ZERO);
        // It waits for the permit, which another holds, for longer than a turn.
        let holder = shared.scheduler.maintain("other").unwrap();
        task.maintain(false).await;
        assert!(task.place.is_some());
        tokio::time::advance(crate::commit::TURN * 2).await;
        task.give_up(3);
        assert!(task.run.is_some() && gaves(&mut reported).is_empty());
        drop(holder);
        task.leave();
        tokio::time::advance(crate::commit::TURN).await;
        task.give_up(2);
        assert!(task.run.is_some() && gaves(&mut reported).is_empty());
        task.give_up(3);
        assert!(task.run.is_none() && task.swept.is_none());
        assert_eq!(gaves(&mut reported), [3]);
    }

    async fn api_namespace(name: &str) -> (Config, std::path::PathBuf) {
        let (mut config, root) = crate::lease::tests::local_config(name);
        config.identity.hashing_key = Some(fyrr_core::config::SecretRef { env: "PATH".into() });
        config.namespace.settings.write_api = Some(fyrr_core::config::WriteApiSettings {
            open: true,
            text_attribute: "text".into(),
        });
        crate::commit::create(&config).await.unwrap();
        (config, root)
    }

    /// A task that asks to end tells `reached`, and waits for `resume` before it counts what it
    /// took in.
    #[derive(Debug, Default)]
    struct Leaving {
        reached: tokio::sync::Notify,
        resume: tokio::sync::Notify,
    }

    impl Observer for Leaving {
        fn leaving(&self) -> futures::future::BoxFuture<'_, ()> {
            Box::pin(async {
                self.reached.notify_one();
                self.resume.notified().await;
            })
        }
    }

    /// A write that comes after the task's last look at its queue, while it asks the router to end, is
    /// published: the task takes it in with its count and stays.
    #[tokio::test]
    async fn a_write_that_comes_while_the_task_asks_to_end_is_published() {
        let (target, root) = api_namespace("retiring").await;
        let config = target.named("configured");
        let (reports, reported) = mpsc::unbounded_channel();
        let leaving = Arc::new(Leaving::default());
        let shared = observed(&config, reports, Some(leaving.clone()));
        let (intake, writes) = mpsc::unbounded_channel();
        let (_found, finds) = mpsc::channel(1);
        let state = shared.clone();
        let spawn = move |owner: Owner| {
            let state = state.clone();
            async move {
                if owner.namespace == "configured" {
                    state.stop_admin.cancelled().await;
                    (owner.namespace, owner.generation)
                } else {
                    serve(state, owner, None).await
                }
            }
        };
        let router = tokio::spawn(super::super::router::run(
            shared.clone(),
            writes,
            finds,
            reported,
            spawn,
        ));
        // Start an API owner with a request that has already gone away.
        let (seed, gone) = crate::commit::direct::tests::write(&target, "");
        drop(gone);
        assert!(intake.send(seed).is_ok());
        leaving.reached.notified().await;
        assert!(!shared.scheduler.contended("configured"));
        // The owner passed its last emptiness check. Wait until the real router has
        // accepted the second write, then release the owner to send its exit request.
        let head = fyrr_storage::optional_head(&target).await.unwrap().unwrap();
        let (live, reply) = crate::commit::direct::tests::write(&target, &head.incarnation);
        let taken = live.taken.clone();
        assert!(intake.send(live).is_ok());
        while !shared.scheduler.contended("configured") {
            tokio::task::yield_now().await;
        }
        leaving.resume.notify_one();
        // A write that is dropped is answered at once; the bound only ends a hang. The first
        // publication to a new namespace takes seconds on a busy disk.
        let result = tokio::time::timeout(Duration::from_secs(60), reply).await;
        let stopping = shared.stop_admin.is_cancelled();
        shared.stop.store(true, Ordering::Release);
        shared.stop_admin.cancel();
        leaving.resume.notify_one();
        router.await.unwrap();
        std::fs::remove_dir_all(root).unwrap();
        assert!(!stopping);
        assert!(
            matches!(result, Ok(Ok(Ok(_)))),
            "live write lost its reply: result={result:?}, taken={}",
            taken.load(Ordering::Acquire)
        );
    }

    /// A task tells it as it begins a round of its writes.
    #[derive(Debug, Default)]
    struct WritesRound(tokio::sync::Notify);

    impl Observer for WritesRound {
        fn writes_round(&self) {
            self.0.notify_one();
        }
    }

    /// The pulls and the timer rounds that a task chose. It counts them and does neither.
    #[derive(Debug, Default)]
    struct Choices {
        pulls: std::sync::atomic::AtomicU32,
        rounds: std::sync::atomic::AtomicU32,
    }

    impl Observer for Choices {
        fn chose(&self, event: &Event) -> bool {
            let chosen = match event {
                Event::Pull => &self.pulls,
                Event::Round(Round::Timer) => &self.rounds,
                _ => return false,
            };
            chosen.fetch_add(1, Ordering::Relaxed);
            true
        }
    }

    /// With a pull and a timer round both ready at every choice, the task chooses either about as
    /// often as the other, as in the one loop before, where they were two of its four arms (one
    /// round in five when they were two of the five arms of one `select!`).
    #[tokio::test]
    async fn the_task_chooses_a_pull_and_a_timer_round_alike() {
        let (mut config, root) = crate::lease::tests::local_config("choosing");
        config.identity.directory.provider = DirectoryProvider::Snapshot;
        config.writer.serve.committer = true;
        let (reports, _reported) = mpsc::unbounded_channel();
        let choices = Arc::new(Choices::default());
        let shared = observed(&config, reports, Some(choices.clone()));
        let (_writes, queue) = Queue::new();
        let (_control, control) = mpsc::unbounded_channel();
        let owner = Owner {
            namespace: "choosing".to_owned(),
            generation: 1,
            queue,
            control,
        };
        // Each is due again as soon as it fired.
        let every = || tokio::time::interval(Duration::from_nanos(1));
        let timers = Timers {
            timer: every(),
            directory: every(),
            ticks: watch::channel(0).0,
        };
        let worker = tokio::spawn(serve(shared.clone(), owner, Some(timers)));
        let count =
            || choices.pulls.load(Ordering::Relaxed) + choices.rounds.load(Ordering::Relaxed);
        let counted = tokio::time::timeout(Duration::from_secs(30), async {
            while count() < 400 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await;
        shared.stop_admin.cancel();
        worker.await.unwrap();
        let _ = std::fs::remove_dir_all(root);
        assert!(counted.is_ok(), "{} choices in 30 s", count());
        let (rounds, all) = (choices.rounds.load(Ordering::Relaxed), count());
        // Expected one half; at 400 choices or more the standard deviation is at most 2.5 %.
        let share = f64::from(rounds) / f64::from(all);
        assert!(
            (0.35..=0.65).contains(&share),
            "{rounds} timer rounds of {all} choices"
        );
    }

    /// A round of an API namespace that only gives back a lease asked for, its write gone, takes
    /// no publication permit: while writes to other namespaces are due before it, the lease is
    /// given back at once and not held for turns another process waits for.
    #[tokio::test]
    async fn a_lease_asked_for_whose_write_went_is_given_back_while_others_are_due() {
        let (target, root) = api_namespace("orphan").await;
        let name = &target.namespace.name;
        let config = target.named("configured");
        let (reports, reported) = mpsc::unbounded_channel();
        drop(reported);
        let round = Arc::new(WritesRound::default());
        let shared = observed(&config, reports, Some(round.clone()));
        let (writes, mut queue) = Queue::new();
        let (seed, gone) = crate::commit::direct::tests::write(&target, "");
        assert!(writes.send(seed).is_ok());
        let foreign = Held::acquire(&target).await.unwrap();
        let busy = crate::commit::direct(&target, &mut queue, false, &shared.stop, &|| false).await;
        assert_eq!(busy.err(), Some(WriterError::CommitterBusy));
        queue.end(true);
        drop(gone);
        foreign.release().await.unwrap();
        // Two other namespaces have writes due, accepted before any of its own, and keep them.
        let _due = (
            shared.scheduler.accept("other"),
            shared.scheduler.accept("another"),
        );

        let (_control, control) = mpsc::unbounded_channel();
        let owner = Owner {
            namespace: name.to_owned(),
            generation: 1,
            queue,
            control,
        };
        let worker = tokio::spawn(serve(shared.clone(), owner, None));
        // The lease asked for is held by this process: its round is due.
        tokio::time::timeout(Duration::from_secs(8), round.0.notified())
            .await
            .unwrap();
        // Below the 10 s for which the lease asked for is held once it is ready.
        let until = Instant::now() + Duration::from_secs(6);
        let freed = loop {
            match Held::acquire(&target).await {
                Ok(held) => break Some(held),
                Err(WriterError::CommitterBusy) if Instant::now() < until => {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                Err(_) => break None,
            }
        };
        let free = freed.is_some();
        if let Some(held) = freed {
            held.release().await.unwrap();
        }
        shared.stop.store(true, Ordering::Release);
        shared.stop_admin.cancel();
        worker.await.unwrap();
        std::fs::remove_dir_all(root).unwrap();
        assert!(
            free,
            "the lease is still held 6 s after its round became due"
        );
    }

    /// A round of an API namespace that would only settle a lease asked for, its write gone, takes in
    /// a write that comes before it gives the lease back: that write waits for the publication permit,
    /// and is not published while another namespace holds it.
    #[tokio::test]
    async fn a_round_that_settles_a_lease_asked_for_waits_for_the_permit() {
        let (target, root) = api_namespace("settling").await;
        let name = &target.namespace.name;
        let config = target.named("configured");
        let (reports, _reported) = mpsc::unbounded_channel();
        drop(_reported);
        let round = Arc::new(WritesRound::default());
        let shared = observed(&config, reports, Some(round.clone()));
        let (writes, mut queue) = Queue::new();
        let (seed, gone) = crate::commit::direct::tests::write(&target, "");
        assert!(writes.send(seed).is_ok());
        let foreign = Held::acquire(&target).await.unwrap();
        let busy = crate::commit::direct(&target, &mut queue, false, &shared.stop, &|| false).await;
        assert_eq!(busy.err(), Some(WriterError::CommitterBusy));
        queue.end(true);
        drop(gone);
        foreign.release().await.unwrap();

        let other = shared
            .scheduler
            .publication("other", &shared.stop_admin)
            .await
            .unwrap();
        let between_rounds = shared.park.as_ref().unwrap().write().await;
        let (_control, control) = mpsc::unbounded_channel();
        let owner = Owner {
            namespace: name.to_owned(),
            generation: 1,
            queue,
            control,
        };
        let worker = tokio::spawn(serve(shared.clone(), owner, None));
        tokio::time::timeout(Duration::from_secs(8), round.0.notified())
            .await
            .unwrap();
        // The orphan Asked is ready. The empty-write guard has passed, but the
        // round cannot enter the read side of the park barrier yet.
        let head = fyrr_storage::optional_head(&target).await.unwrap().unwrap();
        let (mut live, mut reply) = crate::commit::direct::tests::write(&target, &head.incarnation);
        live.ticket = shared.scheduler.accept(name);
        assert!(writes.send(live).is_ok());
        drop(between_rounds);
        let observed = tokio::time::timeout(Duration::from_secs(4), &mut reply).await;
        let after = fyrr_storage::optional_head(&target).await.unwrap().unwrap();
        drop(other);
        shared.stop.store(true, Ordering::Release);
        shared.stop_admin.cancel();
        worker.await.unwrap();
        std::fs::remove_dir_all(root).unwrap();
        assert_eq!(
            head.content.as_ref().map(|c| c.sequence),
            after.content.as_ref().map(|c| c.sequence),
            "published with the other namespace still holding the sole permit: {observed:?}"
        );
    }

    /// Counts `Round::Pause` selections without interfering with them.
    #[derive(Debug, Default)]
    struct PauseCount(std::sync::atomic::AtomicU32);

    impl Observer for PauseCount {
        fn chose(&self, event: &Event) -> bool {
            if matches!(event, Event::Round(Round::Pause)) {
                self.0.fetch_add(1, Ordering::Relaxed);
            }
            false
        }
    }

    /// While a namespace already holds a place waiting for the maintenance permit, `Round::Pause`
    /// does not keep firing every 550 ms.
    #[tokio::test(start_paused = true)]
    async fn a_waiting_task_does_not_fire_pause_rounds_while_queued_for_maintenance() {
        let (mut config, root) = crate::lease::tests::local_config("queued-pause");
        config.writer.serve.committer = true;
        let (reports, mut reported) = mpsc::unbounded_channel();
        let pauses = Arc::new(PauseCount::default());
        let shared = observed(&config, reports, Some(pauses.clone()));
        let holder = shared.scheduler.maintain("holder").unwrap();
        let (_writes, queue) = Queue::new();
        let (controls, control) = mpsc::unbounded_channel();
        let owner = Owner {
            namespace: "api-ns".to_owned(),
            generation: 1,
            queue,
            control,
        };
        // Emulate the router refusing `Report::Exit` while `Control::Find` is
        // still in flight (`sent != received`), preventing a select-order
        // deadlock if `Event::Leave` fires before `Control::Find` is received.
        let router = tokio::spawn(async move {
            while let Some(report) = reported.recv().await {
                if let Report::Exit { answer, .. } = report {
                    let _ = answer.send(false);
                }
            }
        });
        let worker = tokio::spawn(serve(shared.clone(), owner, None));
        controls.send(Control::Find(1, found("api-ns"))).unwrap();
        for _ in 0..10 {
            tokio::task::yield_now().await;
            tokio::time::advance(crate::commit::GAP + Duration::from_millis(1)).await;
            tokio::task::yield_now().await;
        }
        shared.stop.store(true, Ordering::Release);
        shared.stop_admin.cancel();
        worker.await.unwrap();
        drop(holder);
        drop(shared);
        router.await.unwrap();
        let _ = std::fs::remove_dir_all(root);
        assert_eq!(
            pauses.0.load(Ordering::Relaxed),
            1,
            "queued task should pause once to take its place, not every GAP"
        );
    }

    /// `Task::round` excludes maintenance duration from `TURN` (so maintenance
    /// never injects a spurious 550 ms `GAP`), while starting a full free `GAP`
    /// only *after* maintenance finishes when the write turn itself exhausted
    /// `TURN` (so a peer writer can acquire the lease during the pause).
    #[tokio::test]
    async fn maintenance_duration_is_not_charged_to_the_write_turn() {
        let (target, root) = api_namespace("turn-accounting").await;
        let name = target.namespace.name.clone();
        let config = target.named("configured");
        let shared = shared(&config);
        let (writes, queue) = Queue::new();
        let mut task = Task {
            shared: shared.clone(),
            name: name.clone(),
            queue,
            run: None,
            swept: None,
            place: None,
            defer_pull: false,
            received: 0,
            pins: crate::commit::Pins::default(),
        };
        let head = fyrr_storage::optional_head(&target).await.unwrap().unwrap();
        // Make maintenance overdue so `self.maintain(true)` enters `maintenance::turn(...)`.
        let overdue = Due {
            step: false,
            run: Some(fyrr_core::clock::now() - chrono::TimeDelta::hours(2)),
            incarnation: head.incarnation.clone(),
        };
        task.note(&overdue);
        let (write, reply) = crate::commit::direct::tests::write(&target, &head.incarnation);
        assert!(writes.send(write).is_ok());
        let permit = shared
            .scheduler
            .publication(&name, &shared.stop_admin)
            .await
            .unwrap();
        // `round` drops `permit` right before entering `self.maintain(true)`. Pause and advance
        // virtual time past `TURN` only while maintenance runs (avoiding paused-clock auto-advance
        // on `Renewal`'s timer during `direct`'s blocking Lance I/O).
        let probe = async {
            let _ = shared
                .scheduler
                .publication("probe", &shared.stop_admin)
                .await;
            tokio::time::pause();
            tokio::time::advance(crate::commit::TURN + Duration::from_secs(1)).await;
            tokio::time::resume();
        };
        let (stopped, ()) = tokio::join!(task.round(Round::Writes, Some(permit), None), probe);
        assert!(!stopped);
        assert!(matches!(reply.await, Ok(Ok(_))));
        assert!(
            task.run.is_none(),
            "overdue maintenance turn must actually run during the round"
        );
        let due = task.queue.due_of();
        assert!(
            due.turn.is_some_and(|at| at <= Instant::now()),
            "maintenance time injected a spurious GAP or dropped the active turn: due={due:?}, now={:?}",
            Instant::now()
        );

        // Part 2: when the write turn itself has accumulated `TURN` of active write time
        // and maintenance runs after it for longer than `GAP`, the full `GAP` must begin
        // *after* maintenance finishes so a peer writer can acquire the lease during the pause.
        let (target2, root2) = api_namespace("turn-accounting-gap").await;
        let name2 = target2.namespace.name.clone();
        let config2 = target2.named("configured");
        let shared2 = tests::shared(&config2);
        let (writes2, queue2) = Queue::new();
        let mut task2 = Task {
            shared: shared2.clone(),
            name: name2.clone(),
            queue: queue2,
            run: None,
            swept: None,
            place: None,
            defer_pull: false,
            received: 0,
            pins: crate::commit::Pins::default(),
        };
        let head2 = fyrr_storage::optional_head(&target2)
            .await
            .unwrap()
            .unwrap();
        // Seed the write turn with one non-overdue write (leaving `maintenance_completed_at`
        // unset so the second write's overdue maintenance runs).
        let (write2a, reply2a) = crate::commit::direct::tests::write(&target2, &head2.incarnation);
        assert!(writes2.send(write2a).is_ok());
        let permit2a = shared2
            .scheduler
            .publication(&name2, &shared2.stop_admin)
            .await
            .unwrap();
        assert!(!task2.round(Round::Writes, Some(permit2a), None).await);
        assert!(matches!(reply2a.await, Ok(Ok(_))));

        tokio::time::pause();
        let seed_end = Instant::now();
        while seed_end.elapsed() + Duration::from_millis(500) < crate::commit::TURN {
            tokio::time::advance(Duration::from_millis(200)).await;
            task2.queue.end_after(false, Duration::ZERO);
        }
        tokio::time::advance(Duration::from_millis(500)).await;
        tokio::time::resume();

        task2.note(&Due {
            step: false,
            run: Some(fyrr_core::clock::now() - chrono::TimeDelta::hours(2)),
            incarnation: head2.incarnation.clone(),
        });
        let (write2b, reply2b) = crate::commit::direct::tests::write(&target2, &head2.incarnation);
        assert!(writes2.send(write2b).is_ok());
        let permit2b = shared2
            .scheduler
            .publication(&name2, &shared2.stop_admin)
            .await
            .unwrap();
        let probe2 = async {
            let _ = shared2
                .scheduler
                .publication("probe2", &shared2.stop_admin)
                .await;
            tokio::time::pause();
            tokio::time::advance(crate::commit::GAP + Duration::from_millis(200)).await;
            tokio::time::resume();
        };
        let (stopped2, ()) = tokio::join!(task2.round(Round::Writes, Some(permit2b), None), probe2);
        assert!(!stopped2);
        assert!(matches!(reply2b.await, Ok(Ok(_))));
        assert!(
            task2.run.is_none(),
            "overdue maintenance turn must actually run during the second round"
        );
        let after_maintain = Instant::now();
        let due_after = task2.queue.due_of();
        assert!(
            due_after.turn.is_some_and(
                |at| at >= after_maintain + crate::commit::GAP - Duration::from_millis(50)
            ),
            "full GAP must start after maintenance finishes, not during it: due={due_after:?}, now={after_maintain:?}"
        );
        // During the active GAP, background maintenance (`granted` / `Event::Tick`)
        // must also stay denied even with an empty local write queue.
        task2.note(&Due {
            step: true,
            run: None,
            incarnation: head2.incarnation.clone(),
        });
        assert!(
            task2.denied(false),
            "maintenance must stay denied during GAP"
        );
        let gap_permit = shared2.scheduler.maintain(&name2).unwrap();
        assert!(!task2.granted(gap_permit).await);
        assert!(
            task2.run.is_some(),
            "granted() must yield instead of running maintenance during GAP"
        );
        // Sanity check: the lease is free immediately during the GAP.
        let peer_lease = crate::lease::LeaseGuard::acquire(&target2).await.unwrap();
        peer_lease.release().await.unwrap();

        task.queue.close().await;
        task2.queue.close().await;
        let _ = std::fs::remove_dir_all(root);
        let _ = std::fs::remove_dir_all(root2);
    }

    /// A `due.step = true` (`due.run = None`) run stays single-step on `Round::Pause` and
    /// `Event::Granted`, ending cleanly without escalating into a full maintenance run.
    #[tokio::test]
    async fn a_step_only_run_does_not_escalate_to_a_full_run_on_pause() {
        let (target, root) = api_namespace("step-only").await;
        let name = target.namespace.name.clone();
        let config = target.named("configured");
        let shared = shared(&config);
        let (writes, mut queue) = Queue::new();
        let head = fyrr_storage::optional_head(&target).await.unwrap().unwrap();
        let (write, reply) = crate::commit::direct::tests::write(&target, &head.incarnation);
        assert!(writes.send(write).is_ok());
        crate::commit::direct(&target, &mut queue, false, &shared.stop, &|| false)
            .await
            .unwrap();
        assert!(matches!(reply.await, Ok(Ok(_))));
        crate::maintenance::maintain(&target).await.unwrap();
        let head = fyrr_storage::optional_head(&target).await.unwrap().unwrap();
        let before = crate::commit::served_manifest(&target, &head)
            .await
            .unwrap()
            .unwrap();
        assert!(before.maintenance_completed_at.is_some());

        let mut task = Task {
            shared: shared.clone(),
            name: name.clone(),
            queue,
            run: None,
            swept: None,
            place: None,
            defer_pull: false,
            received: 0,
            pins: crate::commit::Pins::default(),
        };
        let step_due = Due {
            step: true,
            run: None,
            incarnation: head.incarnation.clone(),
        };
        task.note(&step_due);
        assert!(task.run.as_ref().is_some_and(Run::step_only));
        assert!(!task.round(Round::Pause, None, None).await);
        assert!(
            task.run.is_none(),
            "step-only run should end instead of lingering"
        );

        // Same when the permit arrives through `granted`.
        task.note(&step_due);
        let permit = shared.scheduler.maintain(&name).unwrap();
        assert!(!task.granted(permit).await);
        assert!(task.run.is_none());

        let after_head = fyrr_storage::optional_head(&target).await.unwrap().unwrap();
        let after = crate::commit::served_manifest(&target, &after_head)
            .await
            .unwrap()
            .unwrap();
        task.queue.close().await;
        let _ = std::fs::remove_dir_all(root);
        assert_eq!(
            after.maintenance_completed_at, before.maintenance_completed_at,
            "step-only run escalated into a full maintenance run"
        );
    }

    /// Exiting a namespace task removes its entry from `telemetry::PENDING`.
    #[tokio::test]
    async fn exiting_a_namespace_task_clears_its_pending_telemetry() {
        let (config, root) = crate::lease::tests::local_config("pending-exit");
        let shared = shared(&config);
        let (_writes, queue) = Queue::new();
        let (_controls, control) = mpsc::unbounded_channel();
        let ns = "pending-exit-api".to_owned();
        crate::telemetry::pending_envelopes(&ns, 9);
        assert_eq!(crate::telemetry::pending_of(&ns), Some(9));
        let owner = Owner {
            namespace: ns.clone(),
            generation: 1,
            queue,
            control,
        };
        shared.stop_admin.cancel();
        serve(shared, owner, None).await;
        let _ = std::fs::remove_dir_all(root);
        assert_eq!(crate::telemetry::pending_of(&ns), None);
    }
}
