//! The Dispatch pool: a semaphore capping generations in flight. Drain loops
//! take a slot before they receive, so a saturated pool leaves work on SQS
//! instead of holding it invisible in memory.

use std::sync::Arc;

use tokio::sync::{OwnedSemaphorePermit, Semaphore};

#[derive(Clone, Debug)]
pub struct DispatchPool {
    semaphore: Arc<Semaphore>,
    capacity: u32,
}

impl DispatchPool {
    pub fn new(capacity: usize) -> Self {
        let capacity = u32::try_from(capacity.max(1)).unwrap_or(u32::MAX);
        Self {
            semaphore: Arc::new(Semaphore::new(capacity as usize)),
            capacity,
        }
    }

    pub fn capacity(&self) -> u32 {
        self.capacity
    }

    /// Waits for a free slot; the slot returns when the permit drops.
    pub async fn acquire(&self) -> OwnedSemaphorePermit {
        Arc::clone(&self.semaphore)
            .acquire_owned()
            .await
            .expect("the dispatch pool semaphore is never closed")
    }

    /// Resolves once every slot is free: no attempt is in flight.
    pub async fn quiesce(&self) {
        let all = self
            .semaphore
            .acquire_many(self.capacity)
            .await
            .expect("the dispatch pool semaphore is never closed");
        drop(all);
    }
}
