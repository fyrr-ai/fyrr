//! Uploads record when they start but take a turn only once complete. In
//! each namespace complete requests decide on schema in turn and publish
//! overlapping changes in that order. An upload passed by a later request
//! must never undo that request, even after its turn has left the queue.
use super::{ApiError, MAX_ROWS};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, MutexGuard};

/// What a request may change in its namespace.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Touches {
    /// Its documents, by their IDs.
    Documents(BTreeSet<String>),
    /// Anything: a filter write, settings, or a namespace it creates or whose
    /// schema it changes.
    All,
}

impl Touches {
    fn meets(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Documents(ours), Self::Documents(theirs)) => !ours.is_disjoint(theirs),
            _ => true,
        }
    }
}

/// Retain at most one request's worth of IDs per upload. Several uploads
/// passed by the same write share its set. If we lose track, refuse the
/// late request just as for a filter that could have touched anything.
#[derive(Debug, Default)]
struct Passed {
    rows: u64,
    writes: Vec<Arc<Touches>>,
}

impl Passed {
    fn record(&mut self, touches: &Arc<Touches>) {
        if self.rows > MAX_ROWS {
            return;
        }
        self.rows += match touches.as_ref() {
            Touches::Documents(ids) => ids.len() as u64,
            Touches::All => MAX_ROWS + 1,
        };
        if self.rows > MAX_ROWS {
            self.writes.clear();
        } else {
            self.writes.push(touches.clone());
        }
    }

    fn conflicts(&self, touches: &Touches) -> bool {
        self.rows > MAX_ROWS || self.writes.iter().any(|other| other.meets(touches))
    }
}

/// The requests that arrived and are not published yet, by their arrival.
#[derive(Debug, Default)]
pub(super) struct Order {
    state: Mutex<State>,
    changed: tokio::sync::Notify,
}

#[derive(Debug, Default)]
struct State {
    arrived: u64,
    waiting: BTreeMap<u64, Entry>,
}

#[derive(Debug)]
struct Entry {
    gate: Arc<tokio::sync::RwLock<()>>,
    namespace: String,
    /// Equal to the map key until the upload takes its turn.
    started: u64,
    passed: Passed,
    /// Whether it has read the namespace and taken the gate it prepares under.
    decided: bool,
    /// What it touches, once it is checked.
    touches: Option<Arc<Touches>>,
}

impl Order {
    #[cfg(test)]
    pub(super) fn arrive(self: &Arc<Self>, namespace: &str) -> Turn {
        self.upload(namespace).complete().unwrap()
    }

    pub(super) fn upload(self: &Arc<Self>, namespace: &str) -> Turn {
        let mut state = self.lock();
        state.arrived += 1;
        let at = state.arrived;
        // At most UPLOADS + IN_FLIGHT entries share these gates.
        let gate = state
            .waiting
            .values()
            .find(|e| e.namespace == namespace)
            .map_or_default(|e| e.gate.clone());
        let entry = Entry {
            gate,
            namespace: namespace.to_owned(),
            started: at,
            passed: Passed::default(),
            decided: false,
            touches: None,
        };
        state.waiting.insert(at, entry);
        Turn {
            order: self.clone(),
            at,
        }
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// The place of one request among those that arrived. Dropped, it gives way to
/// the requests after it.
#[derive(Debug)]
pub(super) struct Turn {
    order: Arc<Order>,
    at: u64,
}

impl Turn {
    pub(super) fn complete(mut self) -> Result<Self, ApiError> {
        let mut state = self.order.lock();
        let entry = state
            .waiting
            .remove(&self.at)
            .ok_or(ApiError::UNAVAILABLE)?;
        state.arrived += 1;
        self.at = state.arrived;
        state.waiting.insert(self.at, entry);
        drop(state);
        Ok(self)
    }

    pub(super) fn gate(&self) -> Arc<tokio::sync::RwLock<()>> {
        self.order.lock().waiting[&self.at].gate.clone()
    }

    /// Waits until every request that completed before this one in its
    /// namespace has decided.
    pub(super) async fn after_earlier_decisions(&self) {
        self.when(|state, at| state.undecided_before(at), |_| ())
            .await;
    }

    /// Says that the request has read the namespace and holds the gate it
    /// prepares under.
    pub(super) fn decided(&self) {
        if let Some(entry) = self.order.lock().waiting.get_mut(&self.at) {
            entry.decided = true;
        }
        self.order.changed.notify_waiters();
    }

    /// Before any side effect, check every write that went ahead of us.
    /// Then remember ours for uploads that began earlier but finish later.
    pub(super) fn touches(&self, touches: Touches) -> Result<(), ApiError> {
        let mut state = self.order.lock();
        // The decision barrier has closed our history. Compare the sets
        // without holding up uploads and publications in other namespaces.
        let Some(mut ours) = state.waiting.get_mut(&self.at) else {
            return Err(ApiError::UNAVAILABLE);
        };
        if ours.passed.rows > 0 {
            let passed = std::mem::take(&mut ours.passed);
            drop(state);
            if passed.conflicts(&touches) {
                return Err(ApiError::BUSY);
            }
            state = self.order.lock();
            ours = state
                .waiting
                .get_mut(&self.at)
                .ok_or(ApiError::UNAVAILABLE)?;
        }
        let touches = Arc::new(touches);
        ours.touches = Some(touches.clone());
        let started = ours.started;
        let namespace = ours.namespace.clone();
        for (&at, entry) in &mut state.waiting {
            if entry.started < started
                && (entry.started == at || at > self.at)
                && entry.namespace == namespace
            {
                entry.passed.record(&touches);
            }
        }
        drop(state);
        self.order.changed.notify_waiters();
        Ok(())
    }

    /// Runs `hand` once no request that arrived before this one and touches
    /// what it touches is waiting, and gives way to the requests after it in
    /// the same step.
    pub(super) async fn publish<T>(self, hand: impl FnOnce() -> T) -> T {
        self.when(State::blocked, |state| {
            let handed = hand();
            state.waiting.remove(&self.at);
            handed
        })
        .await
        // Dropped, the turn tells the requests after it.
    }

    /// Runs `then` under the lock once `waits` is false.
    async fn when<T>(
        &self,
        waits: impl Fn(&State, u64) -> bool,
        then: impl FnOnce(&mut State) -> T,
    ) -> T {
        loop {
            let changed = self.order.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            {
                let mut state = self.order.lock();
                if !waits(&state, self.at) {
                    return then(&mut state);
                }
            }
            changed.await;
        }
    }
}

impl Drop for Turn {
    fn drop(&mut self) {
        self.order.lock().waiting.remove(&self.at);
        self.order.changed.notify_waiters();
    }
}

impl State {
    /// The requests that completed before `at` in its namespace.
    fn earlier(&self, at: u64) -> impl Iterator<Item = &Entry> {
        let namespace = self.waiting.get(&at).map(|entry| &entry.namespace);
        self.waiting
            .range(..at)
            .filter(|(at, entry)| **at != entry.started)
            .map(|(_, entry)| entry)
            .filter(move |entry| Some(&entry.namespace) == namespace)
    }

    fn undecided_before(&self, at: u64) -> bool {
        // An overtaking request may have decided on schema but still be
        // checking its rows. Wait for its IDs before checking our history.
        self.earlier(at).any(|entry| {
            !entry.decided || (entry.started > self.waiting[&at].started && entry.touches.is_none())
        })
    }

    /// Whether a request that arrived before `at` in its namespace may touch
    /// what it touches.
    fn blocked(&self, at: u64) -> bool {
        let ours = self
            .waiting
            .get(&at)
            .and_then(|entry| entry.touches.as_deref())
            .unwrap_or(&Touches::All);
        self.earlier(at).any(|entry| {
            entry
                .touches
                .as_ref()
                .is_none_or(|theirs| ours.meets(theirs))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn documents(ids: &[&str]) -> Touches {
        Touches::Documents(ids.iter().map(|id| (*id).to_owned()).collect())
    }

    /// A request waits for the earlier ones on its documents, on anything, or
    /// not yet checked, in its namespace only.
    #[test]
    fn a_request_waits_for_the_earlier_ones_it_meets() {
        let order = Arc::<Order>::default();
        let first = order.arrive("a");
        let second = order.arrive("a");
        let other = order.arrive("b");
        let third = order.arrive("a");
        let blocked = |turn: &Turn| order.lock().blocked(turn.at);
        // Not checked yet: it may touch anything.
        assert!(!blocked(&first) && blocked(&second) && !blocked(&other));
        first.touches(documents(&["x", "y"])).unwrap();
        second.touches(documents(&["z"])).unwrap();
        third.touches(documents(&["y"])).unwrap();
        assert!(!blocked(&second) && blocked(&third));
        drop(first);
        assert!(!blocked(&third));
        second.touches(Touches::All).unwrap();
        assert!(blocked(&third));
        other.touches(Touches::All).unwrap();
        drop(second);
        assert!(!blocked(&third), "another namespace is not in the way");
    }

    /// A request decides after the earlier ones in its namespace have, and
    /// its wait ends only then.
    #[test]
    fn a_request_decides_after_the_earlier_ones() {
        use futures::FutureExt;
        let order = Arc::<Order>::default();
        let first = order.arrive("a");
        let other = order.arrive("b");
        let second = order.arrive("a");
        let undecided = |turn: &Turn| order.lock().undecided_before(turn.at);
        assert!(!undecided(&first) && !undecided(&other) && undecided(&second));
        assert!(
            second.after_earlier_decisions().now_or_never().is_none(),
            "the first has not decided"
        );
        first.decided();
        assert!(!undecided(&second));
        second
            .after_earlier_decisions()
            .now_or_never()
            .expect("the first has decided");
        let third = order.arrive("a");
        assert!(undecided(&third));
        drop(second);
        assert!(!undecided(&third));

        // The slow upload finishes while its overtaker is still checking IDs.
        let slow = order.upload("c");
        let fast = order.arrive("c");
        fast.decided();
        let slow = slow.complete().unwrap();
        assert!(undecided(&slow));
        fast.touches(documents(&["x"])).unwrap();
        assert!(!undecided(&slow));
        assert_eq!(slow.touches(documents(&["x"])), Err(ApiError::BUSY));
    }

    /// A request that waits is handed on once the earlier one it meets is
    /// published.
    #[tokio::test]
    async fn a_request_is_published_after_the_earlier_one_it_meets() {
        let order = Arc::<Order>::default();
        let first = order.arrive("a");
        let second = order.arrive("a");
        first.touches(documents(&["x"])).unwrap();
        second.touches(documents(&["x"])).unwrap();
        let published = Mutex::new(Vec::new());
        let later = second.publish(|| published.lock().unwrap().push(2));
        tokio::pin!(later);
        // One poll runs the request up to its wait: it waits, unpublished.
        assert!(
            futures::poll!(&mut later).is_pending(),
            "it overtook the first"
        );
        assert!(published.lock().unwrap().is_empty());
        first.publish(|| published.lock().unwrap().push(1)).await;
        later.await;
        assert_eq!(*published.lock().unwrap(), [1, 2]);
        assert!(order.lock().waiting.is_empty());
    }
}

#[cfg(test)]
#[path = "order_sim_tests.rs"]
mod sim_tests;
