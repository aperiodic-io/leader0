//! One live listener per session: every event of every session must reach its listener, in
//! order, once. The hub checks that and measures how late each event arrives.

use crate::model::now_us;
use crate::stats::Stats;
use parking_lot::Mutex;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;

pub struct Hub {
    subs: Mutex<HashMap<String, u32>>,
    pub stats: Arc<Stats>,
}

impl Hub {
    pub fn new(stats: Arc<Stats>) -> Arc<Hub> {
        Arc::new(Hub { subs: Mutex::new(HashMap::new()), stats })
    }

    /// A session's listener, from its first event (registered before the session writes).
    pub fn register(&self, key: &str) {
        self.subs.lock().insert(key.to_string(), 0);
        self.stats.listened.fetch_add(1, Relaxed);
    }

    /// Event `seq` of session `key`, appended at `ts_us`. True when it was the session's last.
    pub fn deliver(&self, key: &str, seq: u32, ts_us: u64, finished: bool) -> bool {
        let s = &self.stats;
        let mut subs = self.subs.lock();
        let Some(next) = subs.get_mut(key) else {
            s.listen_stray.fetch_add(1, Relaxed);
            return false;
        };
        if seq < *next {
            s.listen_dups.fetch_add(1, Relaxed);
            return false;
        }
        if seq > *next {
            s.listen_gaps.fetch_add((seq - *next) as u64, Relaxed);
        }
        *next = seq + 1;
        drop(subs);
        s.listen.record(now_us().saturating_sub(ts_us));
        s.listen_events.fetch_add(1, Relaxed);
        if finished {
            self.subs.lock().remove(key);
            s.listen_done.fetch_add(1, Relaxed);
        }
        finished
    }

    pub fn open(&self) -> usize {
        self.subs.lock().len()
    }
}

/// `ts_us` and whether the event is a session's last, from its JSON.
pub fn head(json: &[u8]) -> (u64, bool) {
    #[derive(serde::Deserialize)]
    struct H<'a> {
        ts_us: u64,
        #[serde(borrow)]
        kind: &'a str,
    }
    match serde_json::from_slice::<H>(json) {
        Ok(h) => (h.ts_us, h.kind == "session.finished"),
        Err(_) => (0, false),
    }
}
