//! Native execution slots and reader mutexes.
use crate::error::{Busy, Result};
use std::sync::{Arc, Mutex, MutexGuard};

/// Fail on poison. Fallible authorization locks stay local.
#[track_caller]
pub(crate) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().expect("reader mutex poisoned")
}

/// One request's native turn. The reader and its content pin remain owned by
/// the executing future while only this permit is released for provider wait.
#[derive(Debug)]
pub(crate) struct ExecutionSlot {
    pool: Arc<tokio::sync::Semaphore>,
    admitted: Arc<tokio::sync::Semaphore>,
    cap: usize,
    sparse_helpers: Arc<std::sync::atomic::AtomicUsize>,
    /// Wakes the scheduler, which dispatches pending requests with a permit
    /// given up here.
    released: Arc<tokio::sync::Notify>,
    held: Mutex<Option<tokio::sync::OwnedSemaphorePermit>>,
}
impl ExecutionSlot {
    pub(crate) fn new(
        pool: Arc<tokio::sync::Semaphore>,
        admitted: Arc<tokio::sync::Semaphore>,
        cap: usize,
        sparse_helpers: Arc<std::sync::atomic::AtomicUsize>,
        released: Arc<tokio::sync::Notify>,
        held: tokio::sync::OwnedSemaphorePermit,
    ) -> Arc<Self> {
        Arc::new(Self {
            pool,
            admitted,
            cap,
            sparse_helpers,
            released,
            held: Mutex::new(Some(held)),
        })
    }
    /// Current request demand across active native turns and admitted or queued
    /// requests (`McpService::slots`), paired with the configured concurrency cap.
    pub(crate) fn demand(&self) -> (usize, usize) {
        let active = self.cap.saturating_sub(self.pool.available_permits());
        let in_flight = (self.cap * 2).saturating_sub(self.admitted.available_permits());
        (active.max(in_flight).max(1), self.cap)
    }
    pub(crate) fn sparse_helpers(&self) -> &Arc<std::sync::atomic::AtomicUsize> {
        &self.sparse_helpers
    }
    /// Gives the slot up for a provider wait during which the request runs
    /// nothing native; `reacquire` takes one back before it does. Returns the
    /// permit before waking the scheduler, so that its dispatch finds it free
    /// unless a request taking one back is queued for it first.
    pub(crate) fn release(&self) {
        if let Some(permit) = lock(&self.held).take() {
            drop(permit);
            self.released.notify_one();
        }
    }
    pub(crate) fn held(&self) -> bool {
        lock(&self.held).is_some()
    }
    /// Takes the slot back if it was given up. The check and the store are
    /// two locks apart: only the request that owns the slot calls this, and
    /// never twice at once.
    pub(crate) async fn reacquire(&self) -> Result<()> {
        if !self.held() {
            let permit = self.pool.clone().acquire_owned().await.map_err(|_| Busy)?;
            *lock(&self.held) = Some(permit);
        }
        Ok(())
    }
    /// Awaits `wait`, which runs nothing native, beside the request's native
    /// `lane`. A lane that ends first gives the slot up for the rest of the
    /// wait, and the slot is taken back after it; a wait that ends first keeps
    /// the slot while the lane goes on. Returns the lane's output if it ended.
    pub(crate) async fn wait_beside<L: Future + Unpin, W: Future>(
        slot: Option<&Self>,
        lane: &mut L,
        wait: W,
    ) -> Result<(Option<L::Output>, W::Output)> {
        let mut wait = std::pin::pin!(wait);
        tokio::select! {
            biased;
            waited = &mut wait => Ok((None, waited)),
            ended = lane => {
                if let Some(slot) = slot {
                    slot.release();
                }
                let waited = wait.await;
                if let Some(slot) = slot {
                    slot.reacquire().await?;
                }
                Ok((Some(ended), waited))
            }
        }
    }
}

/// A slot dropped with its permit, as by a request that ends while it holds
/// the slot, wakes the scheduler as a release does.
impl Drop for ExecutionSlot {
    fn drop(&mut self) {
        let held = self
            .held
            .get_mut()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(permit) = held.take() {
            drop(permit);
            self.released.notify_one();
        }
    }
}
