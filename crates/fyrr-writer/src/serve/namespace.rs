//! The task of one namespace in `writer serve`: its writes with their turns and leases asked
//! for, and its run of maintenance. The task of the configured namespace also has the coalescing
//! timer and the directory timer, and pulls the directory itself.
//!
//! Its loop is the one loop of `writer serve` before (#892), restricted to one namespace: the same
//! rounds and the same rules for a turn after them. Where it waits for another namespace, it waits
//! in the scheduler, in a branch of its `select!` beside its timers.

use super::scheduler::{Maintaining, Publishing, Readiness, Scheduler};
use crate::WriterError;
use crate::commit::Queue;
use crate::maintenance::{Due, Outcome, Run};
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
    /// service holds it for writing, so that no task is in one.
    pub(super) park: Arc<tokio::sync::RwLock<()>>,
    /// Each round of the configured namespace's timer: it is one of every run's, as when one loop
    /// served them all.
    pub(super) ticks: watch::Receiver<u64>,
    pub(super) reports: mpsc::UnboundedSender<Report>,
    /// The deadline of a directory pull's read.
    pub(super) timeout: Duration,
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

enum Event {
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
        && matches!(
            shared.config.identity.directory.provider,
            DirectoryProvider::Keycloak | DirectoryProvider::Snapshot
        );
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
                tokio::select! {
                    () = tick(directory), if pulls && !defer_pull => Event::Pull,
                    round = next_round(timer, queue, maintains), if committer && !publishing => {
                        Event::Round(round)
                    },
                    Ok(()) = ticks.changed(), if !configured && maintains && committer => Event::Tick,
                    Some(control) = control.recv() => Event::Control(control),
                    () = sleep_until(leaves), if leaves.is_some() => Event::Leave,
                    else => std::future::pending().await,
                }
            } => event,
        };
        match event {
            Event::Stop => break,
            Event::Granted(permit) => {
                if task.granted(permit).await {
                    break;
                }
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
            Event::Round(Round::Writes) if !configured && task.queue.writes(&task.name) => {
                // A write of the API waits for its place among the namespaces.
                publishing = true;
            }
            Event::Round(round) => {
                if task.round(round, None, timers.as_ref()).await {
                    break;
                }
                task.boundary();
            }
            Event::Tick => {
                let park = task.shared.park.clone();
                let _round = park.read().await;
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
    (namespace, generation)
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
            scheduler.due(&self.name, self.queue.due_of(&self.name));
        }
        if self.place.is_some() {
            let ready = if self.queue.asks_another(&self.name) {
                Readiness::Foreign
            } else if publishing || self.queue.holds(&self.name) {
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
        let waits = stop || crate::write_api::schema_change_waits() || self.queue.waits();
        (!written && waits)
            || self.queue.passed()
            || (written && !overdue && !next_step)
            // Another process has the lease, which a write of this one is to get next.
            || self.queue.asks(&self.name)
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
        let one_step = written && self.run.as_ref().is_some_and(|run| !run.overdue());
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
        let park = self.shared.park.clone();
        let _turn = park.read().await;
        self.turn(permit, false).await;
        self.shared.stop.load(Ordering::Acquire)
    }

    /// A turn of its run, under the permit.
    #[allow(clippy::print_stderr)]
    async fn turn(&mut self, permit: Maintaining, one_step: bool) {
        self.defer_pull = false;
        let Some(mut run) = self.run.take() else {
            return;
        };
        let namespace = crate::write_api::named(&self.shared.config, &self.name);
        let (stop, queue) = (&self.shared.stop, &mut self.queue);
        let mut waits = || {
            stop.load(Ordering::Acquire) || crate::write_api::schema_change_waits() || queue.waits()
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
            Err(WriterError::StorageUnavailable)
                if run.is_idle()
                    && matches!(
                        fyrr_reader::storage::optional_head(&namespace).await,
                        Ok(None)
                    ) => {}
            Err(_) => eprintln!("writer_service event=maintenance_failed"),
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
    #[allow(clippy::print_stderr)]
    async fn round(
        &mut self,
        round: Round,
        permit: Option<Publishing>,
        timers: Option<&Timers>,
    ) -> bool {
        let shared = self.shared.clone();
        let _round = shared.park.read().await;
        let stop = &shared.stop;
        let namespaces = match round {
            Round::Timer => vec![shared.config.clone()],
            Round::Writes => (self.queue.namespaces().iter())
                .map(|name| crate::write_api::named(&shared.config, name))
                .collect(),
            Round::Pause => Vec::new(),
        };
        let mut ended = Vec::new();
        for config in namespaces {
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
            let failed = tick.is_err();
            let outcome = match tick {
                Ok(tick) => {
                    let outcome = if tick.published { "published" } else { "idle" };
                    eprintln!("writer_service event={outcome}");
                    // The tick judged this from the manifest it read anyway. Of writes that
                    // gave up it read none.
                    if shared.config.writer.serve.maintenance
                        && (tick.published || matches!(round, Round::Timer))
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
                    eprintln!("writer_service event=commit_failed code={}", error.as_str());
                    "failed"
                }
            };
            fyrr_reader::metrics::add(&crate::telemetry::COMMIT_ROUNDS, &[("outcome", outcome)], 1);
            if stop.load(Ordering::Acquire) {
                return true;
            }
            if failed && matches!(round, Round::Writes) {
                self.queue.end(name, true);
            } else {
                ended.push(name.clone());
            }
        }
        // One API publication at a time, not one publication and the turn after it.
        drop(permit);
        if let (Round::Timer, Some(timers)) = (&round, timers) {
            timers.ticks.send_modify(|ticks| *ticks += 1);
        }
        let written = matches!(round, Round::Writes);
        self.maintain(written).await;
        if stop.load(Ordering::Acquire) {
            return true;
        }
        if written {
            for name in ended {
                self.queue.end(&name, false);
            }
        }
        false
    }

    /// Pulls the directory. Its place for a turn, if it has one, is skipped meanwhile, and comes
    /// first after it.
    #[allow(clippy::print_stderr)]
    async fn pull(&mut self) {
        let shared = self.shared.clone();
        if self.place.is_some() {
            shared.scheduler.ready(&self.name, Readiness::Pulling);
        }
        {
            let _pull = shared.park.read().await;
            // A stop ends the pull's read and releases the lease; an error of its publication is
            // logged as without a stop.
            let pulled = crate::directory_pull::pull_until(
                &shared.config,
                shared.timeout,
                Some(&shared.stop_admin),
            );
            if let Err(error) = pulled.await {
                eprintln!(
                    "writer_service event=directory_pull_failed code={}",
                    error.as_str()
                );
            }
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
        if self.run.is_some() || self.queue.holds(&self.name) {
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
        let received = self.queue.received() + self.received;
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
        Arc::new(Shared {
            config: config.clone(),
            scheduler: Scheduler::new(&config.namespace.name),
            stop: Arc::default(),
            stop_admin: CancellationToken::new(),
            park: Arc::default(),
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
        task.queue.end(name, true);
        other.release().await.unwrap();
        assert!(!begins(&mut task, false).await);
        task.queue.close().await;
        std::fs::remove_dir_all(root).unwrap();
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
}
