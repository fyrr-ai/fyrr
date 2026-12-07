//! What the namespace tasks of `writer serve` share: one publication of the API and one turn of
//! maintenance at a time. It is the only place where the work of a namespace waits for another's.
//!
//! The configured namespace takes no publication permit: its timer commits, its pull and its own
//! writes are the work it does one at a time, beside one API publication and one turn.

use std::collections::{BTreeMap, HashMap};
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
    /// Every change of `state`, and every lease asked for that became ready.
    changed: Arc<Notify>,
}

#[derive(Debug, Default)]
struct State {
    /// The namespace that publishes writes of the API.
    publishing: Option<String>,
    /// The writes accepted and not answered yet, by acceptance number.
    accepted: BTreeMap<u64, String>,
    next: u64,
    /// When each namespace's writes are due, as its task last said.
    due: HashMap<String, Due>,
    /// The namespace that the maintenance permit is granted to, and whether its task took it.
    maintaining: Option<(String, bool)>,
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
}

impl State {
    /// The namespace whose oldest write, among those that are due now, was accepted first, and
    /// the next time another becomes due.
    fn first_due(&self, now: Instant) -> (Option<&str>, Option<Instant>) {
        let mut next: Option<Instant> = None;
        for name in self.accepted.values() {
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

    /// Gives a free maintenance permit to the first place whose task can take it now.
    fn grant(&mut self) {
        if self.maintaining.is_some() {
            return;
        }
        if let Some(reserved) = self.reserved.clone() {
            match self.place(&reserved).map(|place| place.ready) {
                Some(Readiness::Ready) => {
                    self.maintaining = Some((reserved, false));
                    return;
                }
                // Its write round ends within one `direct`.
                Some(Readiness::Writes) => return,
                // Gone, pulling, or behind a lease of another process: nothing to wait for.
                _ => self.reserved = None,
            }
        }
        let mut skipped = Vec::new();
        for at in self.order() {
            if self.places[at].ready == Readiness::Ready {
                self.maintaining = Some((self.places[at].name.clone(), false));
                for at in skipped {
                    self.skip(at);
                }
                return;
            }
            skipped.push(at);
        }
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

    fn release(&mut self) {
        self.maintaining = None;
        self.releases += 1;
        if self.reserved.is_none() {
            // A reservation waits for no place before it that can take the permit now.
            let first = self.order().into_iter().find(|&at| {
                let place = &self.places[at];
                place.reserve || place.ready == Readiness::Ready
            });
            if let Some(at) = first.filter(|&at| self.places[at].reserve) {
                self.places[at].reserve = false;
                self.reserved = Some(self.places[at].name.clone());
            }
        }
        self.grant();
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
        crate::lock(&self.scheduler.state)
            .accepted
            .remove(&self.number);
        self.scheduler.changed.notify_waiters();
    }
}

/// The publication permit, held for one `commit::direct`.
#[derive(Debug)]
pub(crate) struct Publishing {
    scheduler: Arc<Scheduler>,
}
impl Drop for Publishing {
    fn drop(&mut self) {
        crate::lock(&self.scheduler.state).publishing = None;
        self.scheduler.changed.notify_waiters();
    }
}

/// The maintenance permit, held for one turn.
#[derive(Debug)]
pub(crate) struct Maintaining {
    scheduler: Arc<Scheduler>,
}
impl Drop for Maintaining {
    fn drop(&mut self) {
        crate::lock(&self.scheduler.state).release();
        self.scheduler.changed.notify_waiters();
    }
}

impl Scheduler {
    pub(crate) fn new(configured: &str) -> Arc<Self> {
        Arc::new(Self {
            configured: configured.to_owned(),
            state: std::sync::Mutex::default(),
            changed: Arc::default(),
        })
    }

    /// Woken by a lease asked for that became ready.
    pub(crate) fn changed(&self) -> Arc<Notify> {
        self.changed.clone()
    }

    fn change<T>(&self, change: impl FnOnce(&mut State) -> T) -> T {
        let changed = change(&mut crate::lock(&self.state));
        self.changed.notify_waiters();
        changed
    }

    /// Accepts a write to `namespace`: its number orders it, and the ticket keeps it in that order
    /// while it is alive. A write of the configured namespace has no place in it.
    pub(crate) fn accept(self: &Arc<Self>, namespace: &str) -> Option<Ticket> {
        if namespace == self.configured {
            return None;
        }
        let number = self.change(|state| {
            let number = state.next;
            state.next += 1;
            state.accepted.insert(number, namespace.to_owned());
            number
        });
        Some(Ticket {
            scheduler: self.clone(),
            number,
        })
    }

    /// When the writes of `namespace` are due, as its task now knows it.
    pub(crate) fn due(&self, namespace: &str, due: Due) {
        let same = |known: &Due| {
            let asked = match (&known.asked, &due.asked) {
                (Some(known), Some(asked)) => Arc::ptr_eq(known, asked),
                (known, asked) => known.is_none() && asked.is_none(),
            };
            known.turn == due.turn && asked
        };
        if crate::lock(&self.state)
            .due
            .get(namespace)
            .is_some_and(same)
        {
            return;
        }
        self.change(|state| state.due.insert(namespace.to_owned(), due));
    }

    /// The task of `namespace` ended: until another begins, its writes are due at once.
    pub(crate) fn forget(&self, namespace: &str) {
        self.change(|state| {
            state.due.remove(namespace);
            state.places.retain(|place| place.name != namespace);
            if state.reserved.as_deref() == Some(namespace) {
                state.reserved = None;
            }
            if state
                .maintaining
                .as_ref()
                .is_some_and(|(name, taken)| name == namespace && !taken)
            {
                state.maintaining = None;
            }
            state.grant();
        });
    }

    /// Whether a namespace other than `namespace` has a write that is due now: the group in hand
    /// is then the last one of its turn.
    pub(crate) fn contended(&self, namespace: &str) -> bool {
        let state = crate::lock(&self.state);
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
                let mut state = crate::lock(&self.state);
                let now = Instant::now();
                let (first, next) = state.first_due(now);
                if state.publishing.is_none() && first.is_none_or(|first| first == namespace) {
                    state.publishing = Some(namespace.to_owned());
                    return Some(Publishing {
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
        self.change(|state| {
            if state.place(namespace).is_none() {
                let arrival = state.arrivals;
                state.arrivals += 1;
                state.places.push(Place {
                    name: namespace.to_owned(),
                    ready: Readiness::Ready,
                    arrival,
                    skipped: None,
                    reserve: false,
                });
            }
            Self::ready_in(state, namespace, Readiness::Ready);
            self.take(state, namespace)
        })
    }

    fn take(self: &Arc<Self>, state: &mut State, namespace: &str) -> Option<Maintaining> {
        match &mut state.maintaining {
            Some((name, taken)) if name == namespace && !*taken => *taken = true,
            _ => return None,
        }
        state.places.retain(|place| place.name != namespace);
        if state.reserved.as_deref() == Some(namespace) {
            state.reserved = None;
        }
        Some(Maintaining {
            scheduler: self.clone(),
        })
    }

    /// Whether the task of `namespace` can take the permit now. A task that cannot gives a grant
    /// back, which goes to the next place.
    pub(crate) fn ready(&self, namespace: &str, ready: Readiness) {
        let changes = {
            let state = crate::lock(&self.state);
            state
                .places
                .iter()
                .any(|place| place.name == namespace && place.ready != ready)
        };
        if changes {
            self.change(|state| Self::ready_in(state, namespace, ready));
        }
    }

    fn ready_in(state: &mut State, namespace: &str, ready: Readiness) {
        let Some(at) = state.places.iter().position(|p| p.name == namespace) else {
            return;
        };
        state.places[at].ready = ready;
        if ready != Readiness::Ready
            && state.maintaining.as_ref() == Some(&(namespace.to_owned(), false))
        {
            state.maintaining = None;
            state.skip(at);
        }
        if ready == Readiness::Foreign && state.reserved.as_deref() == Some(namespace) {
            state.reserved = None;
        }
        state.grant();
    }

    /// The maintenance permit, once it is granted to the place of `namespace`. None when `stop`
    /// is cancelled first. Cancel safe: the place stays.
    pub(crate) async fn granted(
        self: &Arc<Self>,
        namespace: &str,
        stop: &CancellationToken,
    ) -> Option<Maintaining> {
        loop {
            let notified = self.changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if let Some(permit) = self.take(&mut crate::lock(&self.state), namespace) {
                return Some(permit);
            }
            tokio::select! {
                () = stop.cancelled() => return None,
                () = notified => {}
            }
        }
    }

    /// Whether the place of `namespace` was skipped and comes before every other place.
    pub(crate) fn skipped(&self, namespace: &str) -> bool {
        let state = crate::lock(&self.state);
        let place = state.places.iter().find(|place| place.name == namespace);
        place.is_some_and(|place| place.skipped.is_some())
    }

    /// `namespace` wants no turn any more.
    pub(crate) fn leave(&self, namespace: &str) {
        let held = {
            let state = crate::lock(&self.state);
            state.places.iter().any(|place| place.name == namespace)
        };
        if !held {
            return;
        }
        self.change(|state| {
            state.places.retain(|place| place.name != namespace);
            if state.reserved.as_deref() == Some(namespace) {
                state.reserved = None;
            }
            if state.maintaining.as_ref() == Some(&(namespace.to_owned(), false)) {
                state.maintaining = None;
            }
            state.grant();
        });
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
}
