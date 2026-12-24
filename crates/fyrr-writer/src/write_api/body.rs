//! Separate space for receiving bodies and preparing complete ones.
use super::{ApiError, BODY_IDLE, BODY_TIMEOUT, Body, StreamExt};
use std::sync::{Arc, Mutex};
use tokio::sync::Notify;

const UNIT: usize = 1024;

#[derive(Debug)]
pub(super) struct Budget {
    max: usize,
    free: Mutex<usize>,
    released: Notify,
}

#[derive(Debug)]
pub(super) struct Room {
    budget: Arc<Budget>,
    held: usize,
}

impl Budget {
    pub(super) fn new(max: u64) -> Arc<Self> {
        let max = crate::narrow_usize(max);
        Arc::new(Self {
            max,
            free: Mutex::new(max),
            released: Notify::new(),
        })
    }

    fn free(&self) -> std::sync::MutexGuard<'_, usize> {
        self.free
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn charge(&self, len: usize) -> usize {
        len.max(1).next_multiple_of(UNIT).min(self.max)
    }

    pub(super) fn empty(self: &Arc<Self>) -> Room {
        Room {
            budget: self.clone(),
            held: 0,
        }
    }

    pub(super) async fn reserve(self: &Arc<Self>, length: Option<u64>) -> Room {
        let mut room = self.empty();
        while !room.grow(crate::narrow_usize(length.unwrap_or(0))) {
            self.released.notified().await;
        }
        room
    }

    #[cfg(test)]
    pub(super) fn available(&self) -> usize {
        *self.free()
    }
}

impl Room {
    fn grow(&mut self, len: usize) -> bool {
        let needed = self.budget.charge(len);
        if needed <= self.held {
            return true;
        }
        let mut free = self.budget.free();
        let Some(left) = free.checked_sub(needed - self.held) else {
            return false;
        };
        *free = left;
        self.held = needed;
        true
    }

    pub(super) async fn read(mut self, body: Body) -> Result<(Vec<u8>, Self), ApiError> {
        let read = async {
            let mut bytes = Vec::with_capacity(self.held);
            let mut stream = body.into_data_stream();
            while let Some(chunk) = tokio::time::timeout(BODY_IDLE, stream.next())
                .await
                .map_err(|_| ApiError::REQUEST_TIMEOUT)?
            {
                let chunk = chunk.map_err(|_| ApiError::BODY_INVALID)?;
                if chunk.len() > self.budget.max - bytes.len() {
                    return Err(ApiError::BODY_TOO_LARGE);
                }
                // Charge only the bytes received, even with Content-Length.
                if !self.grow(bytes.len() + chunk.len()) {
                    return Err(ApiError::BUSY);
                }
                // Vec's geometric growth could exceed the space we hold.
                bytes.reserve_exact(self.held - bytes.len());
                bytes.extend_from_slice(&chunk);
            }
            Ok(bytes)
        };
        let bytes = tokio::time::timeout(BODY_TIMEOUT, read)
            .await
            .map_err(|_| ApiError::REQUEST_TIMEOUT)??;
        Ok((bytes, self))
    }
}

impl Drop for Room {
    fn drop(&mut self) {
        *self.budget.free() += self.held;
        self.budget.released.notify_one();
    }
}
