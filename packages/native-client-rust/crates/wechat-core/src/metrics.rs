//! Runtime counters for the performance investigation.
//!
//! Plain atomics with no account, SQL or credential content, so they are safe to
//! leave enabled while measuring. `spawn_dump` emits cumulative counters every
//! interval to `WECHAT_PERF_LOG`; when that variable is unset nothing is
//! written and the increments stay a single relaxed atomic op each.
use std::{
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};

fn bump(counter: &AtomicU64) {
    counter.fetch_add(1, Ordering::Relaxed);
}

/// Seconds since the Unix epoch, so a dumped line lines up with an external
/// CPU sample taken at the same moment.
fn unix_seconds() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

/// Saturating millisecond value, so the dump stays readable as integers.
pub(crate) fn ms(d: Duration) -> u64 {
    d.as_millis().min(u64::MAX as u128) as u64
}

fn store_max(counter: &AtomicU64, value: u64) {
    let mut current = counter.load(Ordering::Relaxed);
    while value > current {
        match counter.compare_exchange_weak(current, value, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => return,
            Err(observed) => current = observed,
        }
    }
}

macro_rules! counters {
    ($($field:ident),* $(,)?) => {
        #[derive(Default)]
        pub(crate) struct PerfCounters {
            $(pub $field: AtomicU64,)*
        }

        impl PerfCounters {
            /// Every counter as `name=value`, cumulative since process start.
            pub(crate) fn snapshot(&self) -> String {
                let mut line = String::new();
                $(
                    if !line.is_empty() {
                        line.push(' ');
                    }
                    line.push_str(concat!(stringify!($field), "="));
                    line.push_str(&self.$field.load(Ordering::Relaxed).to_string());
                )*
                line
            }
        }
    };
}

counters! {
    // --- read path -------------------------------------------------------
    read_total,
    read_serial,
    read_account_wait_ms,
    read_account_wait_max_ms,
    read_snapshot_ms,
    read_snapshot_max_ms,
    read_query_ms,
    read_query_max_ms,
    read_queue_ms,
    read_queue_max_ms,

    // --- full state validation & seal ------------------------------------
    push_state_calls,
    push_state_ms,
    push_state_max_ms,
    held_cheap_hits,
    held_full_fallbacks,
    seal_calls,
    seal_bytes,
    seal_ms,
    save_push_calls,
    save_push_identical,
    save_push_early_return,

    // --- contact drain ---------------------------------------------------
    contact_drains,
    contact_pages,
    contact_pages_max,
    contact_drain_ms,
    contact_upstream_ms,
    contact_commit_ms,
    contact_state_ms,

    // --- push sync drain -------------------------------------------------
    push_drain_rounds,
    push_drain_sync_ms,
    push_drain_commit_ms,
    push_drain_state_ms,
    push_rounds,
    push_round_ms,

    // --- catalog_page breakdown ------------------------------------------
    cat_reader_ms,
    cat_rows_ms,
    cat_tail_ms,
    cat_total_ms,
    cat_messages,
    cat_threads,
    cat_contacts,
    cat_other,
    cat_pages,
    cat_threads_ms,
    cat_contacts_ms,
    cat_groups_ms,
    cat_members_ms,
    cat_messages_ms,
    cat_ser_ms,
    cat_index_probed,
    // Sidecar `control()` calls made while serving one catalog page. Each takes
    // the store's locks, so this count is the direct measure of per-row queries.
    cat_sidecar_calls,
    cat_sidecar_ms,
    cat_paginate_ms,
    cat_summaries_ms,
    cat_sum_muted_ms,
    cat_sum_pinned_ms,
    cat_sum_runtime_ms,
    cat_sum_latest_ms,
    cat_sum_avatar_ms,
    cat_sum_labels_ms,
    // Label cache outcome, so a catalog page can be told apart from a scan.
    cat_labels_hit,
    cat_labels_scan,
    cat_classify_ms,
    cat_privacy_ms,
    cat_meta_ms,
    cat_order_rows,
}

impl PerfCounters {
    pub(crate) fn observe_read(&self, timing: &crate::read_view::ReadTimings) {
        bump(&self.read_total);
        if !timing.parallel {
            bump(&self.read_serial);
        }
        let account = ms(timing.account);
        let snapshot = ms(timing.snapshot);
        let query = ms(timing.query);
        let queue = ms(timing.queue);
        self.read_account_wait_ms.fetch_add(account, Ordering::Relaxed);
        self.read_snapshot_ms.fetch_add(snapshot, Ordering::Relaxed);
        self.read_query_ms.fetch_add(query, Ordering::Relaxed);
        self.read_queue_ms.fetch_add(queue, Ordering::Relaxed);
        store_max(&self.read_account_wait_max_ms, account);
        store_max(&self.read_snapshot_max_ms, snapshot);
        store_max(&self.read_query_max_ms, query);
        store_max(&self.read_queue_max_ms, queue);
    }

    pub(crate) fn observe_push_state(&self, elapsed: Duration) {
        bump(&self.push_state_calls);
        self.push_state_ms.fetch_add(ms(elapsed), Ordering::Relaxed);
        store_max(&self.push_state_max_ms, ms(elapsed));
    }

    pub(crate) fn observe_seal(&self, elapsed: Duration, bytes: usize) {
        bump(&self.seal_calls);
        self.seal_bytes.fetch_add(bytes as u64, Ordering::Relaxed);
        self.seal_ms.fetch_add(ms(elapsed), Ordering::Relaxed);
    }

    pub(crate) fn observe_contact_drain(
        &self,
        pages: u64,
        total: Duration,
        upstream: Duration,
        commit: Duration,
        state: Duration,
    ) {
        bump(&self.contact_drains);
        self.contact_pages.fetch_add(pages, Ordering::Relaxed);
        store_max(&self.contact_pages_max, pages);
        self.contact_drain_ms.fetch_add(ms(total), Ordering::Relaxed);
        self.contact_upstream_ms.fetch_add(ms(upstream), Ordering::Relaxed);
        self.contact_commit_ms.fetch_add(ms(commit), Ordering::Relaxed);
        self.contact_state_ms.fetch_add(ms(state), Ordering::Relaxed);
    }
}

/// Emit cumulative counters to `WECHAT_PERF_LOG` every `interval`.
///
/// Counters live in `CoreShared`, which the dump thread reaches through a
/// holder, so the shared `Arc` is passed in instead of the counters owning
/// one: an `Arc<Self>` field would make the struct unsized for `Default`.
pub(crate) fn spawn_dump(shared: &std::sync::Arc<crate::runtime::CoreShared>, interval: Duration) {
    let Ok(path) = std::env::var("WECHAT_PERF_LOG") else {
        return;
    };
    let shared = shared.clone();
    std::thread::spawn(move || loop {
        std::thread::sleep(interval);
        if let Ok(mut file) = std::fs::OpenOptions::new().create(true).append(true).open(&path)
        {
            use std::io::Write;
            let mut line = shared.perf.snapshot();
            if let Ok(slot) = CONTACT_INDEXES.lock() {
                if let Some(names) = slot.as_deref() {
                    line.push_str(" contact_idx=");
                    line.push_str(names);
                }
            }
            let _ = writeln!(file, "{} {}", unix_seconds(), line);
        }
    });
}

/// Index names found on the contact table, captured once per process.
pub(crate) static CONTACT_INDEXES: std::sync::Mutex<Option<String>> =
    std::sync::Mutex::new(None);

/// Record the contact-table index inventory for the next perf dump.
pub(crate) fn record_index_probe(names: &[&str]) {
    if let Ok(mut slot) = CONTACT_INDEXES.lock() {
        *slot = Some(names.join("|"));
    }
}
