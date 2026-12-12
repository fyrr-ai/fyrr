//! The order of the requests that are prepared at once. A request arrives when
//! it takes the bytes of its body, where it took the one slot before. In its
//! namespace, in the order of arrival:
//! - each reads the namespace and decides whether it changes its schema after
//!   the ones before it have decided, so a request is checked against the
//!   schema that the requests before it left, as under the slot;
//! - each is handed to the committer after every earlier one that touches
//!   what it touches, so a later delete or write of a document is never
//!   applied before an earlier one. Requests on other documents may overtake
//!   each other, which only makes a write visible earlier.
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
    /// Whether it has read the namespace and taken the gate it prepares under.
    decided: bool,
    /// What it touches, once it is checked.
    touches: Option<Touches>,
}

impl Order {
    /// A request on `namespace` that arrives now.
    pub(super) fn arrive(self: &Arc<Self>, namespace: &str) -> Turn {
        let mut state = self.lock();
        state.arrived += 1;
        let at = state.arrived;
        // At most IN_FLIGHT entries. Dropping the last turn drops the gate.
        let gate = state
            .waiting
            .values()
            .find(|e| e.namespace == namespace)
            .map(|e| e.gate.clone())
            .unwrap_or_default();
        let entry = Entry {
            gate,
            namespace: namespace.to_owned(),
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
    pub(super) fn gate(&self) -> Arc<tokio::sync::RwLock<()>> {
        self.order.lock().waiting[&self.at].gate.clone()
    }

    /// Waits until every request that arrived before this one in its
    /// namespace has decided.
    pub(super) async fn after_earlier_decisions(&self) {
        self.when(|state, at| state.undecided_before(at), |_| ())
            .await;
    }

    /// Says that the request has read the namespace and holds the gate it
    /// prepares under.
    pub(super) fn decided(&self) {
        self.set(|entry| entry.decided = true);
    }

    /// Says what the request touches, once that is known; until then it is
    /// taken to touch anything.
    pub(super) fn touches(&self, touches: Touches) {
        self.set(|entry| entry.touches = Some(touches));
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

    fn set(&self, change: impl FnOnce(&mut Entry)) {
        if let Some(entry) = self.order.lock().waiting.get_mut(&self.at) {
            change(entry);
        }
        self.order.changed.notify_waiters();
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
    /// The requests that arrived before `at` in its namespace.
    fn earlier(&self, at: u64) -> impl Iterator<Item = &Entry> {
        let namespace = self.waiting.get(&at).map(|entry| &entry.namespace);
        self.waiting
            .range(..at)
            .map(|(_, entry)| entry)
            .filter(move |entry| Some(&entry.namespace) == namespace)
    }

    fn undecided_before(&self, at: u64) -> bool {
        self.earlier(at).any(|entry| !entry.decided)
    }

    /// Whether a request that arrived before `at` in its namespace may touch
    /// what it touches.
    fn blocked(&self, at: u64) -> bool {
        let ours = self
            .waiting
            .get(&at)
            .and_then(|entry| entry.touches.as_ref())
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
        first.touches(documents(&["x", "y"]));
        second.touches(documents(&["z"]));
        third.touches(documents(&["y"]));
        assert!(!blocked(&second) && blocked(&third));
        drop(first);
        assert!(!blocked(&third));
        second.touches(Touches::All);
        assert!(blocked(&third));
        other.touches(Touches::All);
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
    }

    /// A request that waits is handed on once the earlier one it meets is
    /// published.
    #[tokio::test]
    async fn a_request_is_published_after_the_earlier_one_it_meets() {
        let order = Arc::<Order>::default();
        let first = order.arrive("a");
        let second = order.arrive("a");
        first.touches(documents(&["x"]));
        second.touches(documents(&["x"]));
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
