//! Short-lived, account-scoped memo for remote bytes.
//!
//! Two callers need exactly the same discipline — the sticker catalog's remote
//! metadata and the decoded chat-image previews — so it lives here once instead
//! of being copied per caller:
//!
//! * an entry is reused only while it is younger than the caller's TTL;
//! * concurrent requests for one key share a single fetch (the entry's value
//!   mutex is held across `get_one`, so the second caller finds the result);
//! * an entry larger than the caller's per-entry cap is dropped rather than
//!   stored, so one huge reply cannot crowd out the whole map;
//! * `invalidate_account` drops the entries whose key begins with the
//!   `"<len>:<account>:"` prefix, so a logout cannot leave one account's bytes
//!   reachable from the next session on the same daemon.
//!
//! The value is whatever the caller stores. Key prefixes are what make the
//! account sweep work, so a caller must build its key with
//! [`scoped_key`] rather than formatting the account in by hand.
use anyhow::{Result, anyhow};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

/// Build the `<len>:<account>:<rest>` key whose length prefix lets
/// `invalidate_account` match an account exactly instead of by substring — an
/// account named `one` must not sweep the entries of one named `one2`.
pub(crate) fn scoped_key(account: &str, rest: &str) -> String {
    format!("{}:{}:{}", account.len(), account, rest)
}

/// One cached value, its timestamp, and the cell that holds it.
struct Slot<T> {
    at: Instant,
    value: T,
}

struct Cell<T> {
    created: Instant,
    value: Mutex<Option<Slot<T>>>,
}

impl<T> Default for Cell<T> {
    fn default() -> Self {
        Self {
            created: Instant::now(),
            value: Mutex::new(None),
        }
    }
}

/// A bounded TTL map with per-key single-flight fetches.
pub(crate) struct ScopedCache<T> {
    entries: Mutex<HashMap<String, Arc<Cell<T>>>>,
    ttl: Duration,
    entries_cap: usize,
    entry_bytes: usize,
}

impl<T: Clone> ScopedCache<T> {
    /// `ttl` is how long a stored value stays usable; `entries_cap` bounds how
    /// many keys are tracked at once; `entry_bytes` is the largest value worth
    /// keeping, measured by `size` below.
    pub(crate) fn new(ttl: Duration, entries_cap: usize, entry_bytes: usize) -> Self {
        Self {
            entries: Mutex::new(HashMap::new()),
            ttl,
            entries_cap,
            entry_bytes,
        }
    }

    /// Drop every entry whose key belongs to `account`.
    pub(crate) fn invalidate_account(&self, account: &str) {
        let prefix = format!("{}:{}:", account.len(), account);
        if let Ok(mut entries) = self.entries.lock() {
            entries.retain(|key, _| !key.starts_with(&prefix));
        }
    }

    /// How large a value is, for the per-entry cap. Callers that cache a struct
    /// return the size of the field that dominates it.
    pub(crate) fn get_with(
        &self,
        key: String,
        size: impl Fn(&T) -> usize,
        fetch: impl FnOnce() -> Result<T>,
    ) -> Result<T> {
        let cell = {
            let mut entries = self
                .entries
                .lock()
                .map_err(|_| anyhow!("cache unavailable"))?;
            self.sweep(&mut entries, &size);
            if let Some(cell) = entries.get(&key) {
                cell.clone()
            } else if entries.len() < self.entries_cap {
                let cell = Arc::new(Cell::default());
                entries.insert(key, cell.clone());
                cell
            } else {
                // The map is full of live entries: answer this caller without
                // caching rather than evicting something still in use.
                drop(entries);
                return fetch();
            }
        };
        let mut slot = cell
            .value
            .lock()
            .map_err(|_| anyhow!("cache request interrupted"))?;
        if let Some(Slot { at, value }) = &*slot {
            if at.elapsed() < self.ttl {
                return Ok(value.clone());
            }
        }
        let value = fetch()?;
        if size(&value) <= self.entry_bytes {
            *slot = Some(Slot {
                at: Instant::now(),
                value: value.clone(),
            });
        }
        Ok(value)
    }

    /// Answer from memory without fetching, if a fresh entry is there.
    pub(crate) fn lookup(&self, key: &str) -> Option<T> {
        let entries = self.entries.lock().ok()?;
        let cell = entries.get(key)?;
        let slot = cell.value.lock().ok()?;
        let Slot { at, value } = slot.as_ref()?;
        (at.elapsed() < self.ttl).then(|| value.clone())
    }

    /// Keep a value the caller already produced. Values over the entry cap are
    /// dropped: they would evict more useful entries than they are worth.
    pub(crate) fn remember(&self, key: String, value: T, size: impl Fn(&T) -> usize) {
        if size(&value) > self.entry_bytes {
            return;
        }
        let Ok(mut entries) = self.entries.lock() else {
            return;
        };
        if entries.len() >= self.entries_cap {
            self.sweep(&mut entries, &size);
            if entries.len() >= self.entries_cap {
                return;
            }
        }
        // Clone the handle out of the map before locking its value: the map
        // guard must not be held while the entry lock is taken.
        let cell: Arc<Cell<T>> = entries
            .entry(key)
            .or_insert_with(|| Arc::new(Cell::default()))
            .clone();
        drop(entries);
        let Ok(mut slot) = cell.value.lock() else {
            return;
        };
        *slot = Some(Slot {
            at: Instant::now(),
            value,
        });
    }

    /// Drop entries that have expired or grown past the cap. An entry whose
    /// value lock is busy is in the middle of a fetch, so it stays.
    fn sweep(&self, entries: &mut HashMap<String, Arc<Cell<T>>>, size: &impl Fn(&T) -> usize) {
        entries.retain(|_, cell| match cell.value.try_lock() {
            Ok(slot) => match slot.as_ref() {
                Some(Slot { at, value }) => {
                    at.elapsed() < self.ttl && size(value) <= self.entry_bytes
                }
                None => cell.created.elapsed() < self.ttl,
            },
            Err(_) => true,
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// The value is an `Arc<Vec<u8>>`; the cap is measured on the bytes it holds.
    fn sized(bytes: &Arc<Vec<u8>>) -> usize {
        bytes.len()
    }

    fn cache() -> ScopedCache<Arc<Vec<u8>>> {
        ScopedCache::new(Duration::from_secs(60), 64, 1024)
    }

    #[test]
    fn simultaneous_callers_share_one_fetch() {
        let cache = Arc::new(cache());
        let calls = Arc::new(AtomicUsize::new(0));
        let start = Arc::new(std::sync::Barrier::new(8));
        let threads: Vec<_> = (0..8)
            .map(|_| {
                let cache = cache.clone();
                let calls = calls.clone();
                let start = start.clone();
                std::thread::spawn(move || {
                    start.wait();
                    cache
                        .get_with(scoped_key("one", "pack"), sized, || {
                            calls.fetch_add(1, Ordering::SeqCst);
                            std::thread::sleep(Duration::from_millis(30));
                            Ok(Arc::new(vec![1, 2]))
                        })
                        .unwrap()
                })
            })
            .collect();
        for thread in threads {
            assert_eq!(&**thread.join().unwrap(), &[1, 2]);
        }
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn remember_answers_without_running_the_fetch() {
        let cache = cache();
        let calls = AtomicUsize::new(0);
        cache.remember(
            scoped_key("one", "asset:src:dst"),
            Arc::new(b"jpeg".to_vec()),
            sized,
        );
        let hit = cache
            .get_with(scoped_key("one", "asset:src:dst"), sized, || {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(Arc::new(b"other".to_vec()))
            })
            .unwrap();
        assert_eq!(&**hit, b"jpeg");
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn a_different_key_misses() {
        let cache = cache();
        cache.remember(
            scoped_key("one", "asset:src:dst"),
            Arc::new(b"old".to_vec()),
            sized,
        );
        let fresh = cache
            .get_with(scoped_key("one", "asset:src:dst2"), sized, || {
                Ok(Arc::new(b"new".to_vec()))
            })
            .unwrap();
        assert_eq!(&**fresh, b"new");
    }

    #[test]
    fn logging_out_drops_only_that_accounts_entries() {
        let cache = cache();
        cache.remember(scoped_key("one", "a"), Arc::new(b"one".to_vec()), sized);
        cache.remember(scoped_key("two", "b"), Arc::new(b"two".to_vec()), sized);
        cache.invalidate_account("one");
        assert!(cache.lookup(&scoped_key("one", "a")).is_none());
        assert!(cache.lookup(&scoped_key("two", "b")).is_some());
    }

    /// The length prefix exists so `one` cannot sweep `one2`'s entries.
    #[test]
    fn an_account_prefix_does_not_match_a_longer_account() {
        let cache = cache();
        cache.remember(scoped_key("one2", "a"), Arc::new(b"keep".to_vec()), sized);
        cache.invalidate_account("one");
        assert!(cache.lookup(&scoped_key("one2", "a")).is_some());
    }

    #[test]
    fn oversized_values_are_not_retained() {
        let cache = cache();
        cache.remember(scoped_key("one", "big"), Arc::new(vec![0u8; 1025]), sized);
        assert!(cache.lookup(&scoped_key("one", "big")).is_none());
    }

    #[test]
    fn a_full_map_answers_uncached_instead_of_evicting_live_entries() {
        let cache = ScopedCache::new(Duration::from_secs(60), 2, 1024);
        cache.remember("k1".into(), Arc::new(b"a".to_vec()), sized);
        cache.remember("k2".into(), Arc::new(b"b".to_vec()), sized);
        let calls = AtomicUsize::new(0);
        let fresh = cache
            .get_with("k3".into(), sized, || {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(Arc::new(b"c".to_vec()))
            })
            .unwrap();
        assert_eq!(&**fresh, b"c");
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert!(cache.lookup("k1").is_some());
        assert!(cache.lookup("k2").is_some());
        assert!(cache.lookup("k3").is_none());
    }

    #[test]
    fn failures_are_not_cached() {
        let cache = cache();
        assert!(
            cache
                .get_with(scoped_key("one", "fail"), sized, || anyhow::bail!("boom"))
                .is_err()
        );
        let ok = cache
            .get_with(scoped_key("one", "fail"), sized, || Ok(Arc::new(vec![7])))
            .unwrap();
        assert_eq!(&**ok, &[7]);
    }

    #[test]
    fn expired_values_are_refetched() {
        let cache = ScopedCache::new(Duration::from_millis(0), 8, 1024);
        cache.remember("k".into(), Arc::new(b"old".to_vec()), sized);
        let calls = AtomicUsize::new(0);
        let fresh = cache
            .get_with("k".into(), sized, || {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(Arc::new(b"new".to_vec()))
            })
            .unwrap();
        assert_eq!(&**fresh, b"new");
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }
}
