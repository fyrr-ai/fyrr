//! Bound concurrent publications and maintenance turns across namespace tasks.
//! Each task still runs serially.
//!
//! The configured namespace takes no publication permit: its timer commits, its pull and its own
//! writes are the work it does one at a time, beside the other namespace tasks.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::Notify;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

#[derive(Debug)]
pub(crate) struct Scheduler {
    /// Its writes are published by its own task, which takes no publication permit.
    configured: String,
    state: std::sync::Mutex<State>,
    /// Publication-queue changes and asked-lease readiness notifications.
    /// Maintenance waiters each listen on their own per-place [`Notify`].
    changed: Arc<Notify>,
}

#[derive(Debug, Default)]
struct State {
    slots: usize,
    publishing: HashSet<String>,
    /// The writes accepted and not answered yet, by acceptance number.
    accepted: BTreeMap<u64, String>,
    next: u64,
    /// When each namespace's writes are due, as its task last said.
    due: HashMap<String, Due>,
    /// Maintenance grants by namespace. True once the task takes the grant.
    maintaining: HashMap<String, bool>,
    /// The exclusive preparation gate admits one schema change per namespace.
    schema: HashMap<String, Arc<Notify>>,
    /// The namespace whose write round the permit waits for.
    reserved: Option<String>,
    places: Vec<Place>,
    /// How often the maintenance permit was released.
    releases: u64,
    arrivals: u64,
}

/// When a namespace's writes may be published, as `commit::Queue` judges it.
#[derive(Debug, Clone, Default)]
pub(crate) struct Due {
    /// Its turn's due time; none when it has no turn.
    pub(crate) turn: Option<Instant>,
    /// The lease that another process holds and that is asked for: due once it is ready.
    pub(crate) asked: Option<Arc<AtomicBool>>,
}
impl Due {
    fn at(&self, now: Instant) -> Option<Instant> {
        match &self.asked {
            Some(ready) => ready.load(Ordering::Acquire).then_some(now),
            None => Some(self.turn.unwrap_or(now)),
        }
    }
}

/// Whether a task can take the maintenance permit now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Readiness {
    Ready,
    /// The configured task pulls the directory.
    Pulling,
    /// A write of its namespace waits.
    Writes,
    /// A write of its namespace waits for a lease that another process holds.
    Foreign,
}

#[derive(Debug)]
struct Place {
    name: String,
    ready: Readiness,
    arrival: u64,
    /// The release at which it was first skipped: it comes before every place that was not.
    skipped: Option<u64>,
    /// It was skipped for its write round: the next release waits for that round.
    reserve: bool,
    /// Woken only when the maintenance permit is granted to this place.
    notify: Arc<Notify>,
}

impl State {
    /// Whether `name` currently holds the maintenance permit and cannot enter `publication`.
    fn busy_maintaining(&self, name: &str) -> bool {
        self.maintaining.get(name) == Some(&true)
    }

    /// The namespace whose oldest write, among those that are due now and not blocked in
    /// maintenance, was accepted first, and the next time another becomes due.
    fn first_due(&self, now: Instant) -> (Option<&str>, Option<Instant>) {
        let mut next: Option<Instant> = None;
        for name in self.accepted.values() {
            if self.busy_maintaining(name) || self.publishing.contains(name) {
                continue;
            }
            let due = self.due.get(name).map_or(Some(now), |due| due.at(now));
            match due {
                Some(at) if at <= now => return (Some(name), next),
                Some(at) => next = Some(next.map_or(at, |next| next.min(at))),
                None => {}
            }
        }
        (None, next)
    }

    fn is_due(&self, name: &str, now: Instant) -> bool {
        if self.busy_maintaining(name) || self.publishing.contains(name) {
            return false;
        }
        let due = self.due.get(name).map_or(Some(now), |due| due.at(now));
        due.is_some_and(|at| at <= now)
    }

    /// The places in the order they are granted: those skipped first, by the release they were
    /// skipped at, then by arrival.
    fn order(&self) -> Vec<usize> {
        let mut order: Vec<usize> = (0..self.places.len()).collect();
        order.sort_by_key(|&at| {
            let place = &self.places[at];
            (place.skipped.is_none(), place.skipped, place.arrival)
        });
        order
    }

    fn place(&mut self, name: &str) -> Option<&mut Place> {
        self.places.iter_mut().find(|place| place.name == name)
    }

    /// Gives a free maintenance permit to the first place whose task can take it now, returning
    /// its notifier so only the granted task is woken.
    fn grant(&mut self) -> Option<Arc<Notify>> {
        if self.maintaining.len() >= self.slots {
            return None;
        }
        if let Some(reserved) = self
            .reserved
            .clone()
            .filter(|n| !self.maintaining.contains_key(n))
        {
            match self
                .place(&reserved)
                .map(|place| (place.ready, place.notify.clone()))
            {
                Some((Readiness::Ready, notify)) => {
                    self.maintaining.insert(reserved, false);
                    return Some(notify);
                }
                // Its write round ends within one `direct`.
                Some((Readiness::Writes, _)) if self.maintaining.len() + 1 == self.slots => {
                    return None;
                }
                Some((Readiness::Writes, _)) => {}
                // Gone, pulling, or behind a lease of another process: nothing to wait for.
                _ => self.reserved = None,
            }
        }
        let mut skipped = Vec::new();
        for at in self.order() {
            if self.maintaining.contains_key(&self.places[at].name) {
                continue;
            }
            if self.places[at].ready == Readiness::Ready {
                self.maintaining.insert(self.places[at].name.clone(), false);
                let notify = self.places[at].notify.clone();
                for at in skipped {
                    self.skip(at);
                }
                return Some(notify);
            }
            skipped.push(at);
        }
        None
    }

    fn skip(&mut self, at: usize) {
        let releases = self.releases;
        let place = &mut self.places[at];
        match place.ready {
            Readiness::Pulling => {
                place.skipped.get_or_insert(releases);
            }
            Readiness::Writes => {
                place.skipped.get_or_insert(releases);
                place.reserve = true;
            }
            // A lease of another process is not waited for.
            Readiness::Foreign | Readiness::Ready => {}
        }
    }

    fn release(&mut self) -> Option<Arc<Notify>> {
        self.releases += 1;
        if self.reserved.is_none() {
            // A reservation waits for no place before it that can take the permit now.
            let first = self.order().into_iter().find(|&at| {
                let place = &self.places[at];
                !self.maintaining.contains_key(&place.name)
                    && (place.reserve || place.ready == Readiness::Ready)
            });
            if let Some(at) = first.filter(|&at| self.places[at].reserve) {
                self.places[at].reserve = false;
                self.reserved = Some(self.places[at].name.clone());
            }
        }
        self.grant()
    }
}

/// A write accepted by the router: it counts for the order of publications until it is dropped,
/// which is when it is answered or its request gave up.
#[derive(Debug)]
pub(crate) struct Ticket {
    scheduler: Arc<Scheduler>,
    number: u64,
}
impl Drop for Ticket {
    fn drop(&mut self) {
        let removed = self.scheduler.lock_state().accepted.remove(&self.number);
        if removed.is_some() {
            self.scheduler.changed.notify_waiters();
        }
    }
}

/// The publication permit, held for one `commit::direct`.
#[derive(Debug)]
pub(crate) struct Publishing {
    namespace: String,
    scheduler: Arc<Scheduler>,
}
impl Drop for Publishing {
    fn drop(&mut self) {
        self.scheduler
            .lock_state()
            .publishing
            .remove(&self.namespace);
        self.scheduler.changed.notify_waiters();
    }
}

/// The maintenance permit, held for one turn.
#[derive(Debug)]
pub(crate) struct Maintaining {
    namespace: String,
    scheduler: Arc<Scheduler>,
}
impl Drop for Maintaining {
    fn drop(&mut self) {
        let (granted, wake_pub) = {
            let mut state = self.scheduler.lock_state();
            state.maintaining.remove(&self.namespace);
            if let Some(waiter) = state.schema.get(&self.namespace) {
                waiter.notify_one();
            }
            let wake_pub = state.accepted.values().any(|name| name == &self.namespace);
            let granted = state.release();
            (granted, wake_pub)
        };
        if let Some(notify) = granted {
            notify.notify_one();
        }
        if wake_pub {
            self.scheduler.changed.notify_waiters();
        }
    }
}

/// Asks the current turn to yield at its next boundary. Registration lasts
/// through lease acquisition so maintenance cannot take another turn in the gap.
pub(crate) struct SchemaWait<'a> {
    scheduler: &'a Scheduler,
    name: &'a str,
    released: Arc<Notify>,
}

impl SchemaWait<'_> {
    pub(crate) async fn retry_after(&self, pause: std::time::Duration) {
        if self.scheduler.lock_state().busy_maintaining(self.name) {
            // notify_one retains the permit if release races this check.
            self.released.notified().await;
        } else {
            tokio::time::sleep(pause).await;
        }
    }
}

impl Drop for SchemaWait<'_> {
    fn drop(&mut self) {
        self.scheduler.lock_state().schema.remove(self.name);
    }
}

impl Scheduler {
    pub(crate) fn schema_change_waits(&self, name: &str) -> bool {
        self.lock_state().schema.contains_key(name)
    }

    pub(crate) fn wait_for_schema<'a>(&'a self, name: &'a str) -> SchemaWait<'a> {
        let released = Arc::new(Notify::new());
        self.lock_state()
            .schema
            .insert(name.to_owned(), released.clone());
        SchemaWait {
            scheduler: self,
            name,
            released,
        }
    }

    pub(crate) fn new(configured: &str) -> Arc<Self> {
        // Use the effective runtime size, including when writer.threads is unset.
        let slots = tokio::runtime::Handle::current()
            .metrics()
            .num_workers()
            .min(2);
        Arc::new(Self {
            configured: configured.to_owned(),
            state: std::sync::Mutex::new(State {
                slots,
                ..State::default()
            }),
            changed: Arc::default(),
        })
    }

    /// Recovers a poisoned mutex rather than double-panicking in `Drop` or sibling cleanup.
    fn lock_state(&self) -> std::sync::MutexGuard<'_, State> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Woken by a lease asked for that became ready.
    pub(crate) fn changed(&self) -> Arc<Notify> {
        self.changed.clone()
    }

    /// Accepts a write to `namespace`: its number orders it, and the ticket keeps it in that order
    /// while it is alive. A write of the configured namespace has no place in it.
    pub(crate) fn accept(self: &Arc<Self>, namespace: &str) -> Option<Ticket> {
        if namespace == self.configured {
            return None;
        }
        let number = {
            let mut state = self.lock_state();
            let number = state.next;
            state.next += 1;
            state.accepted.insert(number, namespace.to_owned());
            number
        };
        Some(Ticket {
            scheduler: self.clone(),
            number,
        })
    }

    /// When the writes of `namespace` are due, as its task now knows it.
    pub(crate) fn due(&self, namespace: &str, due: Due) {
        let mut state = self.lock_state();
        let same = |known: &Due| {
            let asked = match (&known.asked, &due.asked) {
                (Some(known), Some(asked)) => Arc::ptr_eq(known, asked),
                (known, asked) => known.is_none() && asked.is_none(),
            };
            known.turn == due.turn && asked
        };
        if state.due.get(namespace).is_some_and(same) {
            return;
        }
        state.due.insert(namespace.to_owned(), due);
        drop(state);
        self.changed.notify_waiters();
    }

    /// The task of `namespace` ended: until another begins, its writes are due at once.
    pub(crate) fn forget(&self, namespace: &str) {
        let (granted, wake_pub) = {
            let mut state = self.lock_state();
            let due_removed = state.due.remove(namespace).is_some();
            state.places.retain(|place| place.name != namespace);
            if state.reserved.as_deref() == Some(namespace) {
                state.reserved = None;
            }
            if !state.busy_maintaining(namespace) {
                state.maintaining.remove(namespace);
            }
            (state.grant(), due_removed)
        };
        if let Some(notify) = granted {
            notify.notify_one();
        }
        if wake_pub {
            self.changed.notify_waiters();
        }
    }

    /// Whether a namespace other than `namespace` has a write that is due now: the group in hand
    /// is then the last one of its turn.
    pub(crate) fn contended(&self, namespace: &str) -> bool {
        let state = self.lock_state();
        let now = Instant::now();
        let mut others = state.accepted.values().filter(|name| *name != namespace);
        others.any(|name| state.is_due(name, now))
    }

    /// The publication permit for `namespace`, once no due namespace has an older write. None
    /// when `stop` is cancelled first. Cancel safe.
    pub(crate) async fn publication(
        self: &Arc<Self>,
        namespace: &str,
        stop: &CancellationToken,
    ) -> Option<Publishing> {
        loop {
            let notified = self.changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let next = {
                let mut state = self.lock_state();
                let now = Instant::now();
                let (first, next) = state.first_due(now);
                if state.publishing.len() < state.slots
                    && !state.busy_maintaining(namespace)
                    && first.is_none_or(|first| first == namespace)
                    && state.publishing.insert(namespace.to_owned())
                {
                    if state.publishing.len() < state.slots {
                        self.changed.notify_waiters();
                    }
                    return Some(Publishing {
                        namespace: namespace.to_owned(),
                        scheduler: self.clone(),
                    });
                }
                next
            };
            let until = async {
                match next {
                    Some(next) => tokio::time::sleep_until(next).await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                () = stop.cancelled() => return None,
                () = notified => {}
                () = until => {}
            }
        }
    }

    /// Takes a place for a turn of `namespace`, unless it has one, and the permit if it is
    /// granted to it now.
    pub(crate) fn maintain(self: &Arc<Self>, namespace: &str) -> Option<Maintaining> {
        let (permit, granted, wake_pub) = {
            let mut state = self.lock_state();
            if state.busy_maintaining(namespace) || state.publishing.contains(namespace) {
                return None;
            }
            if state.place(namespace).is_none() {
                let arrival = state.arrivals;
                state.arrivals += 1;
                state.places.push(Place {
                    name: namespace.to_owned(),
                    ready: Readiness::Ready,
                    arrival,
                    skipped: None,
                    reserve: false,
                    notify: Arc::new(Notify::new()),
                });
            }
            let granted = Self::ready_in(&mut state, namespace, Readiness::Ready);
            let (permit, wake_pub) = self.take(&mut state, namespace);
            // A second free slot may have been granted to another task.
            // Its notification must survive even if we took our own grant.
            (permit, granted, wake_pub)
        };
        if let Some(notify) = granted {
            notify.notify_one();
        }
        if wake_pub {
            self.changed.notify_waiters();
        }
        permit
    }

    fn take(self: &Arc<Self>, state: &mut State, namespace: &str) -> (Option<Maintaining>, bool) {
        match state.maintaining.get_mut(namespace) {
            Some(taken) if !*taken => *taken = true,
            _ => return (None, false),
        }
        state.places.retain(|place| place.name != namespace);
        if state.reserved.as_deref() == Some(namespace) {
            state.reserved = None;
        }
        let wake_pub = state.accepted.values().any(|name| name == namespace);
        (
            Some(Maintaining {
                namespace: namespace.to_owned(),
                scheduler: self.clone(),
            }),
            wake_pub,
        )
    }

    /// Whether the task of `namespace` can take the permit now. A task that cannot gives a grant
    /// back, which goes to the next place.
    pub(crate) fn ready(&self, namespace: &str, ready: Readiness) {
        let granted = {
            let mut state = self.lock_state();
            if !state
                .places
                .iter()
                .any(|place| place.name == namespace && place.ready != ready)
            {
                return;
            }
            Self::ready_in(&mut state, namespace, ready)
        };
        if let Some(notify) = granted {
            notify.notify_one();
        }
    }

    fn ready_in(state: &mut State, namespace: &str, ready: Readiness) -> Option<Arc<Notify>> {
        let at = state.places.iter().position(|p| p.name == namespace)?;
        state.places[at].ready = ready;
        if ready != Readiness::Ready && state.maintaining.get(namespace) == Some(&false) {
            state.maintaining.remove(namespace);
            state.skip(at);
        }
        if ready == Readiness::Foreign && state.reserved.as_deref() == Some(namespace) {
            state.reserved = None;
        }
        state.grant()
    }

    /// The maintenance permit, once it is granted to the place of `namespace`. None when `stop`
    /// is cancelled first. Cancel safe: the place stays.
    pub(crate) async fn granted(
        self: &Arc<Self>,
        namespace: &str,
        stop: &CancellationToken,
    ) -> Option<Maintaining> {
        loop {
            let wait = {
                let mut state = self.lock_state();
                let (permit, wake_pub) = self.take(&mut state, namespace);
                if let Some(permit) = permit {
                    drop(state);
                    if wake_pub {
                        self.changed.notify_waiters();
                    }
                    return Some(permit);
                }
                state
                    .places
                    .iter()
                    .find(|place| place.name == namespace)
                    .map(|place| place.notify.clone())
            };
            match wait {
                Some(notify) => {
                    tokio::select! {
                        () = stop.cancelled() => return None,
                        () = notify.notified() => {}
                    }
                }
                None => {
                    stop.cancelled().await;
                    return None;
                }
            }
        }
    }

    /// Whether the place of `namespace` was skipped and comes before every other place.
    pub(crate) fn skipped(&self, namespace: &str) -> bool {
        let state = self.lock_state();
        let place = state.places.iter().find(|place| place.name == namespace);
        place.is_some_and(|place| place.skipped.is_some())
    }

    /// `namespace` wants no turn any more.
    pub(crate) fn leave(&self, namespace: &str) {
        let granted = {
            let mut state = self.lock_state();
            let before = state.places.len();
            state.places.retain(|place| place.name != namespace);
            if state.places.len() == before {
                return;
            }
            if state.reserved.as_deref() == Some(namespace) {
                state.reserved = None;
            }
            if state.maintaining.get(namespace) == Some(&false) {
                state.maintaining.remove(namespace);
            }
            state.grant()
        };
        if let Some(notify) = granted {
            notify.notify_one();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn stop() -> CancellationToken {
        CancellationToken::new()
    }

    /// The oldest accepted write goes first among the namespaces that are due, also when its
    /// task has not taken it in yet; a namespace whose lease another holds is not waited for.
    #[tokio::test(start_paused = true)]
    async fn publications_follow_the_order_of_acceptance() {
        let scheduler = Scheduler::new("configured");
        let concurrent = Scheduler::new("configured");
        concurrent.lock_state().slots = 2;
        let stop_token = stop();
        let [a, _b, _c] = ["a", "b", "c"].map(|name| concurrent.accept(name).unwrap());
        let first = concurrent.publication("a", &stop_token).await.unwrap();
        let second = futures::poll!(Box::pin(concurrent.publication("b", &stop_token)));
        assert!(matches!(second, std::task::Poll::Ready(Some(_))));
        assert!(futures::poll!(Box::pin(concurrent.publication("c", &stop_token))).is_pending());
        drop(first);
        drop(a);
        assert!(futures::poll!(Box::pin(concurrent.publication("c", &stop_token))).is_ready());
        let _one = concurrent.maintain("x").unwrap();
        let two = concurrent.maintain("y").unwrap();
        assert!(concurrent.maintain("z").is_none());
        drop(two);
        assert!(concurrent.maintain("z").is_some());

        assert!(scheduler.accept("configured").is_none());
        let a = scheduler.accept("a").unwrap();
        let _b = scheduler.accept("b").unwrap();
        let stop = stop();
        // A's task has not said anything yet: its write is due at once.
        let b = scheduler.publication("b", &stop);
        tokio::pin!(b);
        assert!(futures::poll!(b.as_mut()).is_pending());
        assert!(scheduler.contended("b") && scheduler.contended("configured"));
        let first = scheduler.publication("a", &stop).await.unwrap();
        assert!(futures::poll!(b.as_mut()).is_pending());
        drop(first);
        // A's write is still waiting, but its lease is another's.
        let ready = Arc::new(AtomicBool::new(false));
        scheduler.due(
            "a",
            Due {
                turn: None,
                asked: Some(ready.clone()),
            },
        );
        assert!(!scheduler.contended("b"));
        let second = b.await.unwrap();
        ready.store(true, Ordering::Release);
        scheduler.changed().notify_waiters();
        let a_waits = scheduler.publication("a", &stop);
        tokio::pin!(a_waits);
        assert!(futures::poll!(a_waits.as_mut()).is_pending());
        drop(second);
        assert!(a_waits.await.is_some());
        drop(a);
        assert!(!scheduler.contended("b"));
    }

    /// A namespace in its gap is not waited for: the next one goes, and the first comes back once
    /// its gap is over.
    #[tokio::test(start_paused = true)]
    async fn a_namespace_in_its_gap_lets_the_next_publish() {
        let scheduler = Scheduler::new("configured");
        let (_a, _b) = (scheduler.accept("a"), scheduler.accept("b"));
        let gap = Instant::now() + Duration::from_millis(550);
        scheduler.due(
            "a",
            Due {
                turn: Some(gap),
                asked: None,
            },
        );
        let stop = stop();
        let b = scheduler.publication("b", &stop).await.unwrap();
        drop(b);
        let a = scheduler.publication("a", &stop).await;
        assert!(a.is_some() && Instant::now() >= gap);
    }

    /// A stop wakes every waiter.
    #[tokio::test]
    async fn a_stop_wakes_the_waiters() {
        let scheduler = Scheduler::new("configured");
        let (_a, _b) = (scheduler.accept("a"), scheduler.accept("b"));
        let stop = stop();
        let held = scheduler.publication("a", &stop).await.unwrap();
        let first = scheduler.maintain("c").unwrap();
        assert!(scheduler.maintain("d").is_none());
        stop.cancel();
        assert!(scheduler.publication("b", &stop).await.is_none());
        assert!(scheduler.granted("d", &stop).await.is_none());
        drop((held, first));
    }

    /// The permit goes to the places in the order they came; one skipped because its task pulls
    /// comes first at the next release, but no permit waits for the pull.
    #[tokio::test]
    async fn a_place_skipped_during_a_pull_comes_first_after_it() {
        let scheduler = Scheduler::new("a");
        let stop = stop();
        let b = scheduler.maintain("b").unwrap();
        assert!(scheduler.maintain("a").is_none() && scheduler.maintain("c").is_none());
        scheduler.ready("a", Readiness::Pulling);
        drop(b);
        // C takes its turn during the pull: nothing is held idle for A.
        let c = scheduler.granted("c", &stop).await.unwrap();
        assert!(scheduler.skipped("a"));
        assert!(scheduler.maintain("b").is_none());
        scheduler.ready("a", Readiness::Ready);
        drop(c);
        // A comes before B, which came before A's skip but after its arrival.
        let a = scheduler.granted("a", &stop).await.unwrap();
        drop(a);
        assert!(scheduler.granted("b", &stop).await.is_some());
    }

    /// A place skipped because a write of its namespace waits gets the next release, which waits
    /// for that write's round; a place whose write waits for another process's lease keeps its
    /// position but gets no reservation.
    #[tokio::test]
    async fn a_place_skipped_for_its_write_reserves_the_next_release() {
        let scheduler = Scheduler::new("configured");
        let stop = stop();
        let holder = scheduler.maintain("d").unwrap();
        for name in ["c", "f", "a"] {
            assert!(scheduler.maintain(name).is_none());
        }
        scheduler.ready("c", Readiness::Writes);
        scheduler.ready("f", Readiness::Foreign);
        drop(holder);
        // C and F are skipped; A takes the turn.
        let a = scheduler.granted("a", &stop).await.unwrap();
        assert!(scheduler.skipped("c") && !scheduler.skipped("f"));
        assert!(scheduler.maintain("a").is_none());
        drop(a);
        // The release is C's: nobody takes it until C's round ends.
        scheduler.ready("f", Readiness::Ready);
        let f = scheduler.granted("f", &stop);
        tokio::pin!(f);
        assert!(futures::poll!(f.as_mut()).is_pending());
        let c = scheduler.maintain("c").unwrap();
        drop(c);
        assert!(f.await.is_some());
    }

    /// A reservation is dropped when its place's lease turns out to be another process's, or when
    /// the place is left.
    #[tokio::test]
    async fn a_reservation_waits_for_no_other_process() {
        let scheduler = Scheduler::new("configured");
        let stop = stop();
        let holder = scheduler.maintain("d").unwrap();
        assert!(scheduler.maintain("c").is_none() && scheduler.maintain("a").is_none());
        scheduler.ready("c", Readiness::Writes);
        drop(holder);
        drop(scheduler.granted("a", &stop).await.unwrap());
        assert!(scheduler.maintain("a").is_none());
        // Reserved for C, whose lease another process now holds.
        scheduler.ready("c", Readiness::Foreign);
        let a = scheduler.granted("a", &stop).await.unwrap();
        scheduler.ready("c", Readiness::Ready);
        assert!(scheduler.maintain("e").is_none());
        drop(a);
        // C keeps its position, before E.
        drop(scheduler.granted("c", &stop).await.unwrap());
        drop(scheduler.granted("e", &stop).await.unwrap());
        // A place that is left is not waited for.
        let holder = scheduler.maintain("d").unwrap();
        assert!(scheduler.maintain("c").is_none() && scheduler.maintain("a").is_none());
        scheduler.ready("c", Readiness::Writes);
        drop(holder);
        drop(scheduler.granted("a", &stop).await.unwrap());
        assert!(scheduler.maintain("a").is_none());
        scheduler.leave("c");
        assert!(scheduler.granted("a", &stop).await.is_some());
    }

    /// Several places skipped before A, the configured run, are served first, each once, in the
    /// order of their skips and then of their arrival; one that comes back goes behind A.
    #[tokio::test]
    async fn several_skipped_places_are_served_once_each() {
        let scheduler = Scheduler::new("a");
        let stop = stop();
        let holder = scheduler.maintain("d").unwrap();
        for name in ["b", "c", "a", "e"] {
            assert!(scheduler.maintain(name).is_none());
        }
        for name in ["b", "c"] {
            scheduler.ready(name, Readiness::Writes);
        }
        scheduler.ready("a", Readiness::Pulling);
        drop(holder);
        // B, C and A are skipped at the same release; E takes it.
        let e = scheduler.granted("e", &stop).await.unwrap();
        for name in ["b", "c", "a"] {
            assert!(scheduler.skipped(name), "{name}");
        }
        drop(e);
        // B's write round, then its turn; C's next.
        let b = scheduler.maintain("b").unwrap();
        scheduler.ready("a", Readiness::Ready);
        drop(b);
        assert!(scheduler.maintain("b").is_none());
        let c = scheduler.maintain("c").unwrap();
        drop(c);
        // A before B, which came back.
        drop(scheduler.granted("a", &stop).await.unwrap());
        drop(scheduler.granted("b", &stop).await.unwrap());
    }

    /// A place whose write waits for a lease that another process holds stands before A, the
    /// configured run, which pulls: once A's pull ends A takes the permit at once, and nothing
    /// waits for that lease. The place keeps its position for when its write is due.
    #[tokio::test]
    async fn a_place_behind_another_process_s_lease_is_not_waited_for() {
        let scheduler = Scheduler::new("a");
        let stop = stop();
        let holder = scheduler.maintain("d").unwrap();
        assert!(scheduler.maintain("c").is_none() && scheduler.maintain("a").is_none());
        scheduler.ready("c", Readiness::Foreign);
        scheduler.ready("a", Readiness::Pulling);
        drop(holder);
        scheduler.ready("a", Readiness::Ready);
        let a = scheduler.granted("a", &stop);
        tokio::pin!(a);
        let a = futures::poll!(a.as_mut());
        assert!(
            matches!(a, std::task::Poll::Ready(Some(_))),
            "A waits for nothing"
        );
        assert!(scheduler.maintain("e").is_none());
        scheduler.ready("c", Readiness::Ready);
        drop(a);
        drop(scheduler.granted("c", &stop).await.unwrap());
        drop(scheduler.granted("e", &stop).await.unwrap());
    }

    /// A place skipped during a pull goes before an older place that was not skipped, such as one
    /// whose lease another process held: places go by the release they were skipped at, then by
    /// arrival (R5.1; Opus on #983: M1).
    #[tokio::test]
    async fn a_place_skipped_during_a_pull_goes_before_an_older_one_that_was_not() {
        let scheduler = Scheduler::new("a");
        let holder = scheduler.maintain("holder").unwrap();
        for name in ["c", "a", "r"] {
            assert!(scheduler.maintain(name).is_none());
        }
        scheduler.ready("c", Readiness::Foreign);
        scheduler.ready("a", Readiness::Pulling);
        drop(holder);
        let stop = stop();
        let r = scheduler.granted("r", &stop).await.unwrap();
        assert!(scheduler.skipped("a") && !scheduler.skipped("c"));
        scheduler.ready("c", Readiness::Ready);
        scheduler.ready("a", Readiness::Ready);
        drop(r);
        let a = scheduler.granted("a", &stop);
        tokio::pin!(a);
        let first = futures::poll!(a.as_mut());
        assert!(matches!(first, std::task::Poll::Ready(Some(_))), "A first");
        assert!(scheduler.maintain("c").is_none());
        drop(first);
    }

    /// Two places skipped at the same release: the older one, ready now, is granted before the younger
    /// one's reservation (Astra on #983).
    #[tokio::test]
    async fn an_older_ready_place_goes_before_a_younger_reservation() {
        let scheduler = Scheduler::new("a");
        let holder = scheduler.maintain("holder").unwrap();
        for name in ["a", "younger", "running"] {
            assert!(scheduler.maintain(name).is_none());
        }
        scheduler.ready("a", Readiness::Pulling);
        scheduler.ready("younger", Readiness::Writes);
        drop(holder);
        let stop = stop();
        let running = scheduler.granted("running", &stop).await.unwrap();
        assert!(scheduler.skipped("a") && scheduler.skipped("younger"));
        scheduler.ready("a", Readiness::Ready);
        drop(running);
        let a = scheduler.granted("a", &stop);
        tokio::pin!(a);
        let goes_first = futures::poll!(a.as_mut()).is_ready();
        if !goes_first {
            let younger = scheduler.maintain("younger").expect("younger was reserved");
            drop(younger);
            assert!(futures::poll!(a.as_mut()).is_ready());
        }
        assert!(
            goes_first,
            "younger write reservation ran before the older ready configured place"
        );
    }

    /// A namespace holding the maintenance permit cannot enter `publication`, so an accepted write
    /// for it does not head-of-line stall sibling namespaces waiting for a publication permit.
    #[tokio::test(start_paused = true)]
    async fn a_maintaining_namespace_does_not_stall_sibling_publications() {
        let scheduler = Scheduler::new("configured");
        let stop = stop();
        let maint = scheduler.maintain("a").unwrap();
        let _a = scheduler.accept("a").unwrap();
        let _b = scheduler.accept("b").unwrap();
        assert!(!scheduler.contended("b"));
        let b = scheduler.publication("b", &stop);
        tokio::pin!(b);
        let permit = match futures::poll!(b.as_mut()) {
            std::task::Poll::Ready(Some(permit)) => permit,
            other => panic!("sibling stalled behind maintaining namespace: {other:?}"),
        };
        drop(permit);
        // Once A finishes maintenance, its older accepted write regains priority.
        drop(maint);
        assert!(scheduler.contended("b"));
        let b_again = scheduler.publication("b", &stop);
        tokio::pin!(b_again);
        assert!(futures::poll!(b_again.as_mut()).is_pending());
        // Taking the maintenance permit while B waits wakes B immediately.
        let maint_again = scheduler.maintain("a").unwrap();
        assert!(b_again.await.is_some());
        drop(maint_again);
    }

    /// Calling `maintain` repeatedly while another namespace holds the permit does not broadcast
    /// to publication waiters or wake sibling maintenance waiters, and releasing the permit wakes
    /// only the granted namespace.
    #[tokio::test]
    async fn repeated_maintain_does_not_broadcast_wake_waiters() {
        use std::sync::atomic::AtomicUsize;
        use std::task::{Context, Wake};

        struct Counter(AtomicUsize);
        impl Wake for Counter {
            fn wake(self: Arc<Self>) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
            fn wake_by_ref(self: &Arc<Self>) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }

        let scheduler = Scheduler::new("configured");
        let stop = stop();
        let holder = scheduler.maintain("holder").unwrap();
        assert!(scheduler.maintain("a").is_none());
        assert!(scheduler.maintain("b").is_none());

        let pub_woke = scheduler.changed();
        let pub_notified = pub_woke.notified();
        tokio::pin!(pub_notified);
        pub_notified.as_mut().enable();

        let b_wakes = Arc::new(Counter(AtomicUsize::new(0)));
        let b_waker = std::task::Waker::from(b_wakes.clone());
        let mut b_cx = Context::from_waker(&b_waker);
        let mut b_granted = Box::pin(scheduler.granted("b", &stop));
        assert!(b_granted.as_mut().poll(&mut b_cx).is_pending());

        for _ in 0..20 {
            assert!(scheduler.maintain("a").is_none());
            assert!(scheduler.maintain("b").is_none());
        }
        assert!(
            futures::poll!(pub_notified.as_mut()).is_pending(),
            "no-op maintain broadcast to publication waiters"
        );
        assert_eq!(
            b_wakes.0.load(Ordering::SeqCst),
            0,
            "no-op maintain woke sibling maintenance waiter"
        );

        // Releasing holder grants A only; B is not woken.
        drop(holder);
        assert_eq!(
            b_wakes.0.load(Ordering::SeqCst),
            0,
            "granting A woke unrelated waiter B"
        );
        let a = scheduler.granted("a", &stop).await.unwrap();
        drop(a);
        assert_eq!(b_wakes.0.load(Ordering::SeqCst), 1, "granting B wakes B");
        assert!(matches!(
            b_granted.as_mut().poll(&mut b_cx),
            std::task::Poll::Ready(Some(_))
        ));
    }

    /// Dropping `Ticket`, `Publishing`, and `Maintaining` recovers a poisoned mutex instead of
    /// double-panicking.
    #[tokio::test]
    async fn scheduler_guards_drop_cleanly_after_mutex_poison() {
        let scheduler = Scheduler::new("configured");
        let stop = stop();
        let ticket = scheduler.accept("a").unwrap();
        let publishing = scheduler.publication("a", &stop).await.unwrap();
        let maintaining = scheduler.maintain("b").unwrap();

        let poisoned = scheduler.clone();
        let _ = std::thread::spawn(move || {
            let _guard = poisoned.state.lock().unwrap();
            panic!("poison scheduler state");
        })
        .join();
        assert!(scheduler.state.is_poisoned());

        drop(ticket);
        drop(publishing);
        drop(maintaining);
        scheduler.forget("a");

        let state = scheduler.lock_state();
        assert!(state.accepted.is_empty());
        assert!(state.publishing.is_empty());
        assert!(state.maintaining.is_empty());
    }
}
