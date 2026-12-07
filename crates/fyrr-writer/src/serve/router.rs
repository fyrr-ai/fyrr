//! The router of `writer serve`: it takes every write of the API and every find of the sweep,
//! and hands each to the task of its namespace, which it starts when there is none. Only it
//! changes the map of tasks, so that a write is never handed to a task that ends.

use super::namespace::{Control, Owner, Report, Shared};
use crate::commit::{Queue, Write};
use crate::sweep::Found;
use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use tokio::sync::mpsc;
use tokio::task::{Id, JoinSet};

/// A namespace's task, one generation of it at a time.
struct Record {
    generation: u64,
    /// The writes and finds sent to it.
    sent: u64,
    writes: mpsc::UnboundedSender<Write>,
    control: mpsc::UnboundedSender<Control>,
    /// It ends: what comes meanwhile waits for the next generation.
    leaving: Option<Kept>,
}

#[derive(Default)]
struct Kept {
    writes: Vec<Write>,
    find: Option<(u64, Found)>,
}

/// The panic of a task, which the service ends with once every other task has ended.
pub(super) type Panic = Box<dyn std::any::Any + Send + 'static>;

struct Router<S> {
    shared: Arc<Shared>,
    spawn: S,
    owners: HashMap<String, Record>,
    tasks: JoinSet<(String, u64)>,
    ids: HashMap<Id, String>,
    generations: u64,
    /// The find whose run has the sweep's one place, and its namespace.
    place: Option<(u64, String)>,
    finds: u64,
}

/// Routes until a stop, then until every task ended. `spawn` makes the task of an owner; the
/// configured namespace's is started first and never ends before a stop.
pub(super) async fn run<S, F>(
    shared: Arc<Shared>,
    mut intake: mpsc::UnboundedReceiver<Write>,
    mut found: mpsc::Receiver<Found>,
    mut reports: mpsc::UnboundedReceiver<Report>,
    spawn: S,
) -> Option<Panic>
where
    S: FnMut(Owner) -> F,
    F: Future<Output = (String, u64)> + Send + 'static,
{
    let mut router = Router {
        shared: shared.clone(),
        spawn,
        owners: HashMap::new(),
        tasks: JoinSet::new(),
        ids: HashMap::new(),
        generations: 0,
        place: None,
        finds: 0,
    };
    router.start(&shared.config.namespace.name);
    let mut stopping = false;
    let mut panic = None;
    loop {
        tokio::select! {
            biased;
            () = shared.stop_admin.cancelled(), if !stopping => {
                // What waits for a generation that ends is dropped: its requests answer
                // `503 unavailable`, as those that a task's queue drops.
                stopping = true;
                for record in router.owners.values_mut() {
                    record.leaving.take();
                }
            }
            Some(joined) = router.tasks.join_next_with_id() => match joined {
                Ok((id, (name, generation))) => {
                    router.ids.remove(&id);
                    router.ended(&name, generation, stopping);
                }
                Err(error) => {
                    let name = router.ids.remove(&error.id());
                    if let Some(name) = name {
                        router.owners.remove(&name);
                    }
                    shared.stop.store(true, Ordering::Release);
                    shared.stop_admin.cancel();
                    if error.is_panic() && panic.is_none() {
                        panic = Some(error.into_panic());
                    }
                }
            },
            Some(report) = reports.recv() => router.report(report, &found, stopping),
            Some(write) = intake.recv() => {
                if !stopping {
                    router.accept(write);
                }
            }
            Some(find) = found.recv(), if !stopping && router.place.is_none() => router.find(find),
        }
        if stopping && router.tasks.is_empty() {
            return panic;
        }
    }
}

impl<S, F> Router<S>
where
    S: FnMut(Owner) -> F,
    F: Future<Output = (String, u64)> + Send + 'static,
{
    fn start(&mut self, namespace: &str) {
        self.generations += 1;
        let generation = self.generations;
        let (writes, queue) = Queue::new();
        let (control, controls) = mpsc::unbounded_channel();
        let owner = Owner {
            namespace: namespace.to_owned(),
            generation,
            queue,
            control: controls,
        };
        let id = self.tasks.spawn((self.spawn)(owner)).id();
        self.ids.insert(id, namespace.to_owned());
        let record = Record {
            generation,
            sent: 0,
            writes,
            control,
            leaving: None,
        };
        self.owners.insert(namespace.to_owned(), record);
    }

    /// The record of `namespace`'s task, which begins unless there is one.
    fn record(&mut self, namespace: &str) -> &mut Record {
        if !self.owners.contains_key(namespace) {
            self.start(namespace);
        }
        let Some(record) = self.owners.get_mut(namespace) else {
            unreachable!("started")
        };
        record
    }

    /// Numbers a write for the order of publications and hands it over.
    fn accept(&mut self, mut write: Write) {
        write.ticket = self.shared.scheduler.accept(&write.namespace);
        let namespace = write.namespace.clone();
        let record = self.record(&namespace);
        if let Some(kept) = &mut record.leaving {
            kept.writes.push(write);
            return;
        }
        record.sent += 1;
        // A task that is gone answers nothing: its request answers `503 unavailable`.
        let _ = record.writes.send(write);
    }

    /// Takes the sweep's place for `find` and hands it over.
    fn find(&mut self, find: Found) {
        self.finds += 1;
        let number = self.finds;
        self.place = Some((number, find.namespace.clone()));
        let namespace = find.namespace.clone();
        let record = self.record(&namespace);
        if let Some(kept) = &mut record.leaving {
            kept.find = Some((number, find));
            return;
        }
        record.sent += 1;
        let _ = record.control.send(Control::Find(number, find));
    }

    fn report(&mut self, report: Report, found: &mpsc::Receiver<Found>, stopping: bool) {
        match report {
            Report::Exit {
                namespace,
                generation,
                received,
                answer,
            } => {
                let record = self.owners.get_mut(&namespace);
                let ends = stopping
                    || record.is_some_and(|record| {
                        let quiet = record.generation == generation
                            && record.sent == received
                            && record.leaving.is_none();
                        if quiet {
                            record.leaving = Some(Kept::default());
                        }
                        quiet
                    });
                let _ = answer.send(ends);
            }
            Report::WaitedOut(number) => {
                if let Some((held, namespace)) = &self.place
                    && *held == number
                    && !found.is_empty()
                    && let Some(record) = self.owners.get(namespace)
                {
                    let _ = record.control.send(Control::Drop(number));
                }
            }
            Report::Gave(number) => {
                if self.place.as_ref().is_some_and(|(held, _)| *held == number) {
                    self.place = None;
                }
            }
        }
    }

    /// A generation ended: the next one begins with what came meanwhile.
    fn ended(&mut self, namespace: &str, generation: u64, stopping: bool) {
        let Some(record) = self.owners.get_mut(namespace) else {
            return;
        };
        if record.generation != generation {
            return;
        }
        let kept = record.leaving.take().unwrap_or_default();
        self.owners.remove(namespace);
        if stopping || (kept.writes.is_empty() && kept.find.is_none()) {
            return;
        }
        let record = self.record(namespace);
        for write in kept.writes {
            record.sent += 1;
            let _ = record.writes.send(write);
        }
        if let Some((number, find)) = kept.find {
            record.sent += 1;
            let _ = record.control.send(Control::Find(number, find));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::maintenance::Due;
    use crate::serve::namespace::tests::shared_with;
    use std::time::Duration;
    use tokio::sync::{Notify, oneshot};

    fn write(namespace: &str) -> (Write, crate::commit::direct::tests::Answer) {
        let (config, _) = crate::lease::tests::local_config(namespace);
        crate::commit::direct::tests::write(&config, "")
    }

    /// A task that asks to end once it took in what it was sent, and ends once `go` lets it:
    /// what each generation took in is reported.
    fn ending(
        reports: mpsc::UnboundedSender<Report>,
        seen: mpsc::UnboundedSender<(u64, u64)>,
        go: Arc<Notify>,
        stop: tokio_util::sync::CancellationToken,
        configured: String,
    ) -> impl FnMut(Owner) -> std::pin::Pin<Box<dyn Future<Output = (String, u64)> + Send>> {
        move |owner: Owner| {
            let (reports, seen, go, stop) =
                (reports.clone(), seen.clone(), go.clone(), stop.clone());
            let configured = owner.namespace == configured;
            Box::pin(async move {
                let Owner {
                    namespace,
                    generation,
                    mut queue,
                    ..
                } = owner;
                if configured {
                    stop.cancelled().await;
                    return (namespace, generation);
                }
                loop {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                    let received = queue.received();
                    let (answer, answered) = oneshot::channel();
                    let exit = Report::Exit {
                        namespace: namespace.clone(),
                        generation,
                        received,
                        answer,
                    };
                    let _ = reports.send(exit);
                    if answered.await.unwrap_or(true) {
                        go.notified().await;
                        let _ = seen.send((generation, received));
                        return (namespace, generation);
                    }
                }
            })
        }
    }

    /// A write that comes while its namespace's task ends goes to the next generation, which
    /// begins only once that one ended; a task that asks to end after something was sent to it
    /// goes on.
    #[tokio::test]
    async fn a_write_for_a_task_that_ends_goes_to_the_next_generation() {
        let (config, _) = crate::lease::tests::local_config("routed");
        let (reports, reported) = mpsc::unbounded_channel();
        let shared = shared_with(&config, reports.clone());
        let (intake, writes) = mpsc::unbounded_channel();
        let (_found, finds) = mpsc::channel(1);
        let (seen, mut generations) = mpsc::unbounded_channel();
        let go = Arc::new(Notify::new());
        let stop = shared.stop_admin.clone();
        let spawn = ending(reports, seen, go.clone(), stop, "routed".into());
        let router = tokio::spawn(run(shared.clone(), writes, finds, reported, spawn));
        let (first, _a) = write("a");
        assert!(intake.send(first).is_ok());
        // It asked to end, and was let: the next write is kept for the next generation.
        tokio::time::sleep(Duration::from_millis(100)).await;
        let (second, _b) = write("a");
        let (third, _c) = write("a");
        assert!(intake.send(second).is_ok() && intake.send(third).is_ok());
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(generations.try_recv().is_err(), "one generation at a time");
        go.notify_one();
        assert_eq!(generations.recv().await, Some((2, 1)));
        go.notify_one();
        assert_eq!(generations.recv().await, Some((3, 2)));
        shared.stop_admin.cancel();
        assert!(router.await.unwrap().is_none());
    }

    /// A task that panics stops the service: every other task ends as at a stop, so that its
    /// writes are answered, and the panic is the router's answer.
    #[tokio::test]
    async fn a_task_that_panics_stops_every_other() {
        let (config, _) = crate::lease::tests::local_config("panics");
        let (reports, reported) = mpsc::unbounded_channel();
        let shared = shared_with(&config, reports);
        let (intake, writes) = mpsc::unbounded_channel();
        let (_found, finds) = mpsc::channel(1);
        let stop = shared.stop_admin.clone();
        let spawn = move |owner: Owner| {
            let stop = stop.clone();
            Box::pin(async move {
                let mut queue = owner.queue;
                if owner.namespace == "b" {
                    queue.received();
                    panic!("of the test");
                }
                stop.cancelled().await;
                queue.close().await;
                (owner.namespace, owner.generation)
            }) as std::pin::Pin<Box<dyn Future<Output = (String, u64)> + Send>>
        };
        let router = tokio::spawn(run(shared.clone(), writes, finds, reported, spawn));
        let (waits, answer) = write("a");
        assert!(intake.send(waits).is_ok());
        tokio::time::sleep(Duration::from_millis(20)).await;
        let (panics, _) = write("b");
        assert!(intake.send(panics).is_ok());
        let panic = router.await.unwrap().unwrap();
        assert_eq!(panic.downcast_ref::<&str>(), Some(&"of the test"));
        assert!(shared.stop.load(Ordering::Acquire) && shared.stop_admin.is_cancelled());
        assert!(answer.await.is_err(), "answered `503 unavailable`");
    }

    /// The router takes the sweep's next find only once the place is given back, and asks a run
    /// that waited out to give it up only while a find waits.
    #[tokio::test]
    async fn the_next_find_waits_for_the_place() {
        let (config, _) = crate::lease::tests::local_config("sweeps");
        let (reports, reported) = mpsc::unbounded_channel();
        let shared = shared_with(&config, reports.clone());
        let (_intake, writes) = mpsc::unbounded_channel::<Write>();
        let (found, finds) = mpsc::channel(1);
        let (seen, mut controls) = mpsc::unbounded_channel();
        let spawn = move |owner: Owner| {
            let seen = seen.clone();
            Box::pin(async move {
                let mut control = owner.control;
                while let Some(message) = control.recv().await {
                    let _ = seen.send(match message {
                        Control::Find(number, found) => (found.namespace, number, true),
                        Control::Drop(number) => (owner.namespace.clone(), number, false),
                    });
                }
                (owner.namespace, owner.generation)
            }) as std::pin::Pin<Box<dyn Future<Output = (String, u64)> + Send>>
        };
        let router = tokio::spawn(run(shared.clone(), writes, finds, reported, spawn));
        let find = |namespace: &str| crate::sweep::Found {
            namespace: namespace.into(),
            due: Due::default(),
            completed: None,
        };
        found.send(find("b")).await.unwrap();
        assert_eq!(controls.recv().await, Some(("b".into(), 1, true)));
        // No find waits: a run that waited out keeps its place.
        reports.send(Report::WaitedOut(1)).unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(controls.try_recv().is_err());
        found.send(find("c")).await.unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(controls.try_recv().is_err(), "the place is b's");
        reports.send(Report::WaitedOut(1)).unwrap();
        assert_eq!(controls.recv().await, Some(("b".into(), 1, false)));
        // A stale `Gave` frees nothing.
        reports.send(Report::Gave(0)).unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(controls.try_recv().is_err());
        reports.send(Report::Gave(1)).unwrap();
        assert_eq!(controls.recv().await, Some(("c".into(), 2, true)));
        shared.stop_admin.cancel();
        drop(router);
    }

    /// A stop answers a write that waits for the next generation `503 unavailable`, unbegun, and the
    /// router still waits for the task that ends (Astra on #983).
    #[tokio::test]
    async fn a_stop_drops_what_waits_for_a_generation_that_ends() {
        let (config, _) = crate::lease::tests::local_config("stopping");
        let (reports, reported) = mpsc::unbounded_channel();
        let shared = shared_with(&config, reports.clone());
        let (intake, writes) = mpsc::unbounded_channel();
        let (_found, finds) = mpsc::channel(1);
        let leaving = Arc::new(Notify::new());
        let finish = Arc::new(Notify::new());
        let spawn = {
            let state = shared.clone();
            let leaving = leaving.clone();
            let finish = finish.clone();
            move |mut owner: Owner| {
                let state = state.clone();
                let leaving = leaving.clone();
                let finish = finish.clone();
                async move {
                    if owner.namespace == "stopping" {
                        state.stop_admin.cancelled().await;
                    } else {
                        // Only the initial, already-disconnected request is sent to this owner.
                        assert_eq!(owner.queue.received(), 1);
                        let (answer, answered) = oneshot::channel();
                        state
                            .reports
                            .send(Report::Exit {
                                namespace: owner.namespace.clone(),
                                generation: owner.generation,
                                received: 1,
                                answer,
                            })
                            .unwrap();
                        assert!(answered.await.unwrap());
                        leaving.notify_one();
                        finish.notified().await;
                    }
                    (owner.namespace, owner.generation)
                }
            }
        };
        let router = tokio::spawn(run(shared.clone(), writes, finds, reported, spawn));
        let (seed, gone) = write("buffered");
        drop(gone);
        assert!(intake.send(seed).is_ok());
        leaving.notified().await;
        let (next, answer) = write("buffered");
        let taken = next.taken.clone();
        assert!(intake.send(next).is_ok());
        while !shared.scheduler.contended("stopping") {
            tokio::task::yield_now().await;
        }
        shared.stop.store(true, Ordering::Release);
        shared.stop_admin.cancel();
        assert!(answer.await.is_err());
        assert!(!taken.load(Ordering::Acquire));
        assert!(!router.is_finished());
        finish.notify_one();
        assert!(router.await.unwrap().is_none());
    }
}
