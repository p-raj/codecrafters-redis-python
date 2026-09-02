//! Per-key locks — port of `app/models.py::KeyLocks`.
//!
//! ## Educational overview: why per-key locks?
//!
//! The server runs one task per connection, all mutating the same store. To
//! keep commands on the *same key* serialized (but let different keys run
//! concurrently), every command declares the keys it touches and acquires a
//! lock per key before executing.
//!
//! ## Deadlock-freedom
//!
//! If two commands lock overlapping key sets in different orders they could
//! deadlock. The Python code prevents this by **always acquiring in sorted key
//! order**; we do the same. Release happens in reverse-acquisition order via
//! RAII guards, which also makes lock handling *cancellation-safe*: if a
//! tokio task is dropped mid-hold, guards drop and the locks are released
//! (Python relied on try/finally; cancel-during-acquire was the tested
//! behavior — see `tests/test_key_locks.py::
//! test_cancelled_multi_key_wait_releases_acquired_locks`).
//!
//! ## Usage
//!
//! ```text
//! let guard = shared.key_locks.hold(vec![k1, k2]).await; // sorted + unique
//! ... command body ...
//! drop(guard); // releases in reverse order
//! ```
//!
//! ## Implementation note
//!
//! We use `Arc<tokio::sync::Mutex<()>>` + `lock_owned()` so the returned
//! `OwnedMutexGuard` has no lifetime dependency on `&self` — the guard can be
//! moved freely across awaits and dropped anywhere (including task teardown).

use std::collections::BTreeSet;
use std::sync::Arc;

use bytes::Bytes;
use tokio::sync::{Mutex, OwnedMutexGuard};

/// Key → lock registry. Grows forever (like the Python dict); entries are tiny
/// (an empty mutex), so that is fine for this server's lifetime.
pub struct KeyLocks {
    inner: parking_lot::RwLock<std::collections::HashMap<Bytes, Arc<Mutex<()>>>>,
}

/// Holds zero or more acquired key locks. Dropping releases them in reverse
/// order (mirrors Python's `finally: for lock in reversed(acquired)`).
pub struct KeyLockGuard {
    /// Reverse-of-acquisition order: last acquired is dropped first.
    guards: Vec<OwnedMutexGuard<()>>,
}

impl KeyLocks {
    pub fn new() -> Self {
        Self {
            inner: parking_lot::RwLock::new(std::collections::HashMap::new()),
        }
    }

    /// Get (or create) the lock for one key — PY: `_lock_for`.
    fn lock_for(&self, key: &Bytes) -> Arc<Mutex<()>> {
        // Fast path: read-lock the registry (no writer contention normally).
        if let Some(l) = self.inner.read().get(key) {
            return l.clone();
        }
        // Slow path: create under the write lock, re-checking to avoid a
        // double-create race with a concurrent slow-path writer.
        let mut w = self.inner.write();
        w.entry(key.clone())
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .clone()
    }

    /// Acquire locks for all keys, in sorted+deduped order (Python parity:
    /// `sorted(set(keys))`).
    pub async fn hold(&self, keys: Vec<Bytes>) -> KeyLockGuard {
        let sorted: BTreeSet<Bytes> = keys.into_iter().collect();
        let mut guards = Vec::with_capacity(sorted.len());
        for key in sorted {
            let lock = self.lock_for(&key);
            guards.push(lock.lock_owned().await);
        }
        KeyLockGuard { guards }
    }
}

impl Drop for KeyLockGuard {
    fn drop(&mut self) {
        // Vec::pop drops the last element first → reverse acquisition order.
        while self.guards.pop().is_some() {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn hold_serializes_same_key_and_allows_different_keys() {
        let locks = KeyLocks::new();
        let a = locks.hold(vec![Bytes::from("a")]).await;
        // Different key does not block:
        let b = tokio::time::timeout(
            std::time::Duration::from_millis(50),
            locks.hold(vec![Bytes::from("b")]),
        )
        .await
        .expect("different-key lock must not block");
        drop(b);
        // Same key DOES block (we prove it by timing out):
        let blocked = tokio::time::timeout(
            std::time::Duration::from_millis(50),
            locks.hold(vec![Bytes::from("a")]),
        )
        .await;
        assert!(blocked.is_err(), "same-key lock must block while held");
        drop(a);
        // And it is free again after release:
        let a2 = tokio::time::timeout(
            std::time::Duration::from_millis(50),
            locks.hold(vec![Bytes::from("a")]),
        )
        .await
        .expect("lock must be free after release");
        drop(a2);
    }

    #[tokio::test]
    async fn cancelled_hold_releases_acquired_locks() {
        // Port of test_cancelled_multi_key_wait_releases_acquired_locks:
        // task holds "b"; a waiter for ["a","b"] acquires "a" then blocks;
        // cancelling the waiter must release "a".
        let locks = std::sync::Arc::new(KeyLocks::new());
        let b = locks.hold(vec![Bytes::from("b")]).await;

        let locks2 = locks.clone();
        let waiter_task = tokio::spawn(async move {
            let _g = locks2.hold(vec![Bytes::from("a"), Bytes::from("b")]).await;
        });
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        waiter_task.abort();
        let _ = waiter_task.await;

        drop(b);
        // Both keys must now be acquirable.
        let g = tokio::time::timeout(
            std::time::Duration::from_millis(50),
            locks.hold(vec![Bytes::from("a"), Bytes::from("b")]),
        )
        .await
        .expect("locks must be free after abort + release");
        drop(g);
    }
}