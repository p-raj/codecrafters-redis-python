//! Waiter registries for the blocking commands.
//!
//! PY: the `blpop_wait: dict` and `ctx.bl_xread_wait: dict` structures,
//! threaded through the handlers:
//!
//! ```python
//! blpop_wait = {list_key: {client_id: timeout_seconds}}
//! ```
//!
//! ## What the Python code actually does with them
//!
//! The registries are *not* wakeup channels — the Python loops poll the store
//! every 10 ms (BLPOP) / 1 ms (XREAD) anyway. They track each waiter's
//! **deadline** (`timeout` in seconds, `inf` for "no timeout") so that when
//! one blocking client's deadline passes, its own loop iteration notices and
//! returns `*-1` while other waiters keep waiting.
//!
//! We reproduce the same structure: `key → client_id → deadline` where the
//! deadline is an absolute epoch-seconds float (`f64::INFINITY` for
//! block-forever). One subtlety: Python registers the waiter *after* the first
//! pop attempt (so an immediately satisfiable BLPOP never registers). We do
//! the same to keep observable behavior identical.

use std::collections::HashMap;

use bytes::Bytes;

/// `key → {client_id → deadline}`.
#[derive(Debug, Clone, Default)]
pub struct WaitRegistry {
    inner: HashMap<Bytes, HashMap<String, f64>>,
}

impl WaitRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// PY `_update_client_list`: register only if this client isn't already
    /// waiting on this key (first registration wins).
    pub fn register(&mut self, key: &Bytes, client_id: &str, deadline: f64) {
        self.inner
            .entry(key.clone())
            .or_default()
            .entry(client_id.to_string())
            .or_insert(deadline);
    }

    /// PY: `ctx.blpop_wait[list_name].pop(client_id, None)` — remove a waiter.
    pub fn remove(&mut self, key: &Bytes, client_id: &str) {
        if let Some(waiters) = self.inner.get_mut(key) {
            waiters.remove(client_id);
            if waiters.is_empty() {
                self.inner.remove(key);
            }
        }
    }

    /// The registered deadline for a client waiting on `key`, if any.
    pub fn deadline(&self, key: &Bytes, client_id: &str) -> Option<f64> {
        self.inner.get(key).and_then(|m| m.get(client_id).copied())
    }

    /// PY: `if not ctx.blpop_wait[list_name]:` — no waiters left on a key.
    pub fn is_empty_for(&self, key: &Bytes) -> bool {
        self.inner.get(key).map(|m| m.is_empty()).unwrap_or(true)
    }

    /// PY: cleanup on disconnect — `session.multi_wait = None` etc.
    /// (Python never fully cleans blpop_wait on disconnect; the entries just
    /// linger. We remove them: strictly better, invisible on the wire.)
    pub fn remove_client(&mut self, client_id: &str) {
        let keys: Vec<Bytes> = self
            .inner
            .iter()
            .filter(|(_, m)| m.contains_key(client_id))
            .map(|(k, _)| k.clone())
            .collect();
        for k in keys {
            self.remove(&k, client_id);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn registers_and_removes() {
        let mut reg = WaitRegistry::new();
        let key = Bytes::from("q");
        reg.register(&key, "c1", 5.0);
        // First registration wins (no overwrite):
        reg.register(&key, "c1", 99.0);
        assert_eq!(reg.deadline(&key, "c1"), Some(5.0));
        assert!(!reg.is_empty_for(&key));
        reg.remove(&key, "c1");
        assert!(reg.is_empty_for(&key));
        assert_eq!(reg.deadline(&key, "c1"), None);
    }
}