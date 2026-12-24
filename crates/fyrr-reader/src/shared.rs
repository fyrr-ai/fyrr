//! One future that every request waiting for the same read polls together.
//!
//! It runs while anybody waits for it, is dropped with its last waiter, and
//! hands its output to each of them. `futures::future::Shared` does the same,
//! except that a waiter which comes during another one's poll can miss a wake
//! that came earlier in that poll: only the poller hears of it, and if that
//! one leaves, or is not polled again, nobody drives the future any more.
//! Here a poll that ends hands such a wake on to everyone who is waiting.
use crate::sync::lock;
use futures::future::BoxFuture;
use std::collections::BTreeMap;
use std::pin::Pin;
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::task::{Context, Poll, Wake, Waker};

/// One waiter. A clone is another one, and registers with its first poll. It
/// keeps the call, and so the output, until it is dropped.
pub(crate) struct Shared<T> {
    call: Arc<Call<T>>,
    id: Option<u64>,
}

/// Finds a future that still has a waiter, without being one.
pub(crate) struct WeakShared<T>(Weak<Call<T>>);

struct Call<T> {
    /// Locked before `waiting` where both are.
    step: Mutex<Step<T>>,
    output: OnceLock<T>,
    /// Apart from the future, which a waker must not keep alive.
    waiting: Arc<Waiting>,
}

enum Step<T> {
    Idle(BoxFuture<'static, T>),
    Polling,
    /// Without an output when the poll panicked; a later poll panics then.
    Ended,
}

#[derive(Default)]
struct Waiting(Mutex<Wakers>);

#[derive(Default)]
struct Wakers {
    registered: BTreeMap<u64, Waker>,
    last_id: u64,
    /// A wake came since the latest poll began.
    woken: bool,
}

impl Wake for Waiting {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        let registered = {
            let mut wakers = lock(&self.0);
            wakers.woken = true;
            std::mem::take(&mut wakers.registered)
        };
        registered.into_values().for_each(Waker::wake);
    }
}

impl<T> Shared<T> {
    pub(crate) fn new(future: BoxFuture<'static, T>) -> Self {
        Self {
            call: Arc::new(Call {
                step: Mutex::new(Step::Idle(future)),
                output: OnceLock::new(),
                waiting: Arc::default(),
            }),
            id: None,
        }
    }
    /// The output, once the future has ended.
    pub(crate) fn peek(&self) -> Option<&T> {
        self.call.output.get()
    }
    pub(crate) fn downgrade(&self) -> WeakShared<T> {
        WeakShared(Arc::downgrade(&self.call))
    }
    pub(crate) fn ptr_eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.call, &other.call)
    }
}

impl<T> WeakShared<T> {
    pub(crate) fn upgrade(&self) -> Option<Shared<T>> {
        let call = self.0.upgrade()?;
        Some(Shared { call, id: None })
    }
}

impl<T> Clone for Shared<T> {
    fn clone(&self) -> Self {
        Self {
            call: self.call.clone(),
            id: None,
        }
    }
}

impl<T> std::fmt::Debug for Shared<T> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("Shared").finish_non_exhaustive()
    }
}

impl<T> Drop for Shared<T> {
    fn drop(&mut self) {
        if let Some(id) = self.id {
            lock(&self.call.waiting.0).registered.remove(&id);
        }
    }
}

impl<T: Clone> Future for Shared<T> {
    type Output = T;
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<T> {
        let Self { call, id } = &mut *self;
        let future = {
            let mut step = lock(&call.step);
            if matches!(*step, Step::Ended) {
                drop(step);
                let output = call.output.get().expect("the shared future panicked");
                return Poll::Ready(output.clone());
            }
            let mut wakers = lock(&call.waiting.0);
            let id = *id.get_or_insert_with(|| {
                wakers.last_id += 1;
                wakers.last_id
            });
            wakers.registered.insert(id, cx.waker().clone());
            let Step::Idle(future) = std::mem::replace(&mut *step, Step::Polling) else {
                return Poll::Pending;
            };
            wakers.woken = false;
            future
        };
        let mut turn = Turn {
            call,
            next: Step::Ended,
        };
        // Declared after `turn`: a panic drops the future before the step ends.
        let mut future = future;
        let waker = Waker::from(call.waiting.clone());
        match future.as_mut().poll(&mut Context::from_waker(&waker)) {
            Poll::Pending => {
                turn.next = Step::Idle(future);
                Poll::Pending
            }
            Poll::Ready(output) => {
                drop(future);
                let _ = call.output.set(output.clone());
                Poll::Ready(output)
            }
        }
    }
}

/// One poll of the future, whose end hands a wake or the output on to those
/// who wait.
struct Turn<'a, T> {
    call: &'a Call<T>,
    next: Step<T>,
}

impl<T> Drop for Turn<'_, T> {
    fn drop(&mut self) {
        let registered = {
            let mut step = lock(&self.call.step);
            *step = std::mem::replace(&mut self.next, Step::Ended);
            let mut wakers = lock(&self.call.waiting.0);
            // Not after a panic: it may be contained where it happened, and a
            // request task that panics too stops the scheduler.
            let wake = match *step {
                Step::Idle(_) => wakers.woken,
                _ => self.call.output.get().is_some(),
            };
            if wake {
                std::mem::take(&mut wakers.registered)
            } else {
                BTreeMap::new()
            }
        };
        registered.into_values().for_each(Waker::wake);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::FutureExt;
    use std::panic::AssertUnwindSafe;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Default)]
    struct Woken(AtomicUsize);
    impl Wake for Woken {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    /// A waiter that comes during another one's poll is woken when that poll
    /// ends after a wake, whether the poller then leaves or stays without
    /// being polled again, and when it ends the future. The wake is handed on
    /// once: a later poll without one wakes nobody. After a panic the waiter
    /// is not woken, and panics if it is polled.
    #[test]
    fn a_waiter_that_comes_during_a_poll_is_not_forgotten() {
        for poller in ["leaves", "stays", "ends", "panics"] {
            let late = Arc::new(Mutex::new(None::<Shared<u8>>));
            let woken = Arc::new(Woken::default());
            let (joining, waker) = (late.clone(), Waker::from(woken.clone()));
            let late_waker = waker.clone();
            let mut polls = 0;
            let mut first = Shared::new(
                futures::future::poll_fn(move |cx| {
                    polls += 1;
                    match polls {
                        1 => {}
                        2 => return Poll::Pending,
                        _ => return Poll::Ready(7),
                    }
                    if matches!(poller, "leaves" | "stays") {
                        cx.waker().wake_by_ref();
                    }
                    let mut late = joining.lock().unwrap().take().unwrap();
                    let joined = late.poll_unpin(&mut Context::from_waker(&waker));
                    assert!(joined.is_pending());
                    *joining.lock().unwrap() = Some(late);
                    match poller {
                        "ends" => Poll::Ready(7),
                        "panics" => panic!("the shared read"),
                        _ => Poll::Pending,
                    }
                })
                .boxed(),
            );
            *late.lock().unwrap() = Some(first.clone());
            let poll = |waiter: &mut Shared<u8>| {
                let mut cx = Context::from_waker(Waker::noop());
                std::panic::catch_unwind(AssertUnwindSafe(|| waiter.poll_unpin(&mut cx))).ok()
            };
            let (polled, wakes, output) = match poller {
                "ends" => (Some(Poll::Ready(7)), 1, Some(Poll::Ready(7))),
                "panics" => (None, 0, None),
                _ => (Some(Poll::Pending), 1, Some(Poll::Ready(7))),
            };
            assert_eq!(poll(&mut first), polled);
            let _first = (poller == "stays").then_some(first);
            assert_eq!(woken.0.load(Ordering::SeqCst), wakes, "{poller}");
            let mut late = late.lock().unwrap().take().unwrap();
            if polled == Some(Poll::Pending) {
                let again = late.poll_unpin(&mut Context::from_waker(&late_waker));
                assert!(again.is_pending());
                assert_eq!(woken.0.load(Ordering::SeqCst), wakes, "{poller} once");
            }
            assert_eq!(poll(&mut late), output);
        }
    }
}
