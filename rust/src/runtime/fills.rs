//! Local cache-fill coordination. A lane carries no value or execution result:
//! every owner must read its own store and settle its own fenced Attempt.
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use tokio::sync::{Mutex as AsyncMutex, MutexGuard};

use crate::CacheStore;

type Identity = (usize, String);

#[derive(Default)]
struct Lane {
    users: usize,
    gate: Arc<AsyncMutex<()>>,
}

#[derive(Default)]
pub(super) struct CacheFills(Mutex<HashMap<Identity, Lane>>);

pub(super) struct Ticket<'a> {
    registry: &'a CacheFills,
    identity: Identity,
    gate: Arc<AsyncMutex<()>>,
}

impl CacheFills {
    pub fn join<'a>(&'a self, store: &'a dyn CacheStore, key: &str) -> Option<Ticket<'a>> {
        // Keep the borrowed authority alive for the ticket lifetime. A ZST
        // has no unique address, so a custom ZST store bypasses coalescing.
        if std::mem::size_of_val(store) == 0 {
            return None;
        }
        let identity = (std::ptr::from_ref(store).addr(), key.to_owned());
        let mut lanes = self.0.lock().expect("cache fill registry poisoned");
        let lane = lanes.entry(identity.clone()).or_default();
        lane.users += 1;
        Some(Ticket {
            registry: self,
            identity,
            gate: lane.gate.clone(),
        })
    }
}

impl Ticket<'_> {
    pub async fn acquire(&self) -> MutexGuard<'_, ()> {
        self.gate.lock().await
    }
}

impl Drop for Ticket<'_> {
    fn drop(&mut self) {
        // Dropping a cancelled waiter never unlocks another ticket's guard.
        // Update the reference count and remove the last entry atomically.
        let mut lanes = self
            .registry
            .0
            .lock()
            .expect("cache fill registry poisoned");
        let lane = lanes
            .get_mut(&self.identity)
            .expect("registered cache fill");
        lane.users -= 1;
        if lane.users == 0 {
            lanes.remove(&self.identity);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::MemoryBackend;

    #[tokio::test]
    async fn authority_and_cancellation_are_isolated_and_idle_lanes_disappear() {
        let lanes = CacheFills::default();
        let a = MemoryBackend::new();
        let b = MemoryBackend::new();
        let owner = lanes.join(&a, "v1:item").unwrap();
        let guard = owner.acquire().await;
        let remote = lanes.join(&b, "v1:item").unwrap();
        assert!(remote.gate.try_lock().is_ok());
        let waiter = lanes.join(&a, "v1:item").unwrap();
        assert!(waiter.gate.try_lock().is_err());
        drop(waiter);
        let next = lanes.join(&a, "v1:item").unwrap();
        assert!(next.gate.try_lock().is_err());
        drop(guard);
        assert!(next.gate.try_lock().is_ok());
        drop((owner, remote, next));
        assert!(lanes.0.lock().unwrap().is_empty());
    }
}
