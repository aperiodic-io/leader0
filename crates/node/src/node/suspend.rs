//! Suspended prefixes on a node (`control::Command::Suspend`; the Suspend model,
//! crates/models/src/suspend.rs): a client's request is counted, then checked, and a node says
//! that a prefix is suspended once what it admitted before is answered.

use super::*;
use crate::addon::Addon;
use leader0_wire::control::{Level, Suspension};
use std::sync::Weak;

/// The clients' requests under way, writes and reads apart: a reader that takes its answers
/// slowly holds up no suspension of writes.
#[derive(Default)]
pub(crate) struct Admissions {
    writes: Counted,
    reads: Counted,
    /// What was under way as the node first said that it goes by a prefix's suspension: asked
    /// again, it waits for that and for nothing since, or a busy node would never be done.
    drains: parking_lot::Mutex<HashMap<String, (Suspension, Drain)>>,
}

/// Requests in the order of their admission as far as a drain needs it: those of now, and
/// those from before each drain that began.
#[derive(Default)]
struct Counted(parking_lot::RwLock<(Arc<()>, Vec<Weak<()>>)>);

/// A request under way, until it is dropped.
pub struct Admitted(#[allow(dead_code)] Arc<()>);

impl Counted {
    /// Counts a request (the model's Count): before what it may do is checked.
    fn count(&self) -> Admitted {
        Admitted(self.0.read().0.clone())
    }

    /// Every request counted before this call and not answered yet.
    fn drain(&self) -> Drain {
        let mut a = self.0.write();
        let now = std::mem::take(&mut a.0);
        a.1.push(Arc::downgrade(&now));
        drop(now);
        a.1.retain(|g| g.strong_count() > 0);
        Drain(a.1.clone())
    }
}

impl Admissions {
    fn count(&self, level: Level) -> Admitted {
        match level {
            Level::Writes => self.writes.count(),
            Level::Reads => self.reads.count(),
        }
    }

    /// Whether each request that `prefix`'s suspension `now` refuses, admitted before this was
    /// first asked of it, is answered. (No two suspensions of a prefix are equal with a time
    /// between them when it was not suspended so: `StateOf::suspend`.)
    fn drained(&self, prefix: &str, now: Suspension) -> bool {
        let mut drains = self.drains.lock();
        let drain = match drains.get(prefix).filter(|(of, _)| *of == now) {
            Some((_, d)) => d,
            None => {
                let mut d = self.writes.drain();
                if now.level == Some(Level::Reads) {
                    d.0.extend(self.reads.drain().0);
                }
                drains.insert(prefix.into(), (now, d));
                &drains[prefix].1
            }
        };
        drain.answered()
    }
}

struct Drain(Vec<Weak<()>>);

impl Drain {
    fn answered(&self) -> bool {
        self.0.iter().all(|g| g.strong_count() == 0)
    }
}

/// The streams a client's request is about, and what has to be suspended of one for it to be
/// refused.
fn asks(c: &Control) -> Option<(Vec<&str>, Level)> {
    match (c, need(c)) {
        // (a reader's position is a write, whoever may read may make it; an owner's log fetched
        // is a read, whoever may write may make it)
        (Control::Commit { stream, .. }, _) => Some((vec![stream], Level::Writes)),
        (Control::FetchLog { log, .. }, _) => Some((vec![&log.stream], Level::Reads)),
        (Control::Fetch { ids }, _) => {
            let of = ids.iter().map(|id| id.log.stream.as_str());
            Some((of.collect(), Level::Reads))
        }
        (_, Need::Write(stream)) => Some((vec![stream], Level::Writes)),
        (_, Need::Read(stream)) => Some((vec![stream], Level::Reads)),
        _ => None,
    }
}

impl<A: Addon> LocalNode<A> {
    /// Admits a client's request about `stream`, refused where `level` of it is suspended: what
    /// this returns is held until the request is answered (the Suspend model, `count_first`).
    pub(super) fn admit(&self, _stream: &str, level: Level) -> Result<Admitted> {
        self.admit_all(level)
    }

    fn admit_all(&self, level: Level) -> Result<Admitted> {
        Ok(self.admissions.count(level))
    }

    /// Admits a request of a copy into `stream` (`Import`), under the suspension its run made and
    /// no other: counted as the writes are, so that a later run's suspension waits for it (the
    /// Import model, `token`).
    pub(super) fn admit_import(&self, stream: &str, token: Option<u64>) -> Result<Admitted> {
        let admitted = self.admissions.count(Level::Writes);
        ensure!(
            token.is_none(),
            "stream {stream:?} is not under the copy's token {token:?}: None"
        );
        Ok(admitted)
    }

    /// `admit` for a control request. A node's own requests to another are part of one admitted
    /// where it came in, or its repair: a peer passes a client's on, which is refused here too.
    pub(super) fn admit_control(&self, c: &Control, ident: Ident) -> Result<Option<Admitted>> {
        let nodes_own = matches!(
            c,
            Control::FetchLog { .. }
                | Control::Fetch { .. }
                | Control::Floor { .. }
                | Control::CursorAt { .. }
                | Control::Promise { .. }
                | Control::Own { .. }
                | Control::Owned { .. }
        );
        match asks(c) {
            Some((_, level)) if !(nodes_own && matches!(ident, Ident::Peer(..))) => {
                self.admit_all(level).map(Some)
            }
            _ => Ok(None),
        }
    }

    /// The writes admitted since the last drain began and not yet answered, for a test.
    #[cfg(any(test, feature = "test-util"))]
    pub fn admissions_now(&self) -> usize {
        Arc::strong_count(&self.admissions.writes.0.read().0) - 1
    }

    /// Waits until each request that `prefix`'s suspension `now` refuses and that was admitted
    /// before is answered, `within` that long: whether they all are.
    pub async fn drained(&self, prefix: &str, now: Suspension, within: Duration) -> bool {
        let all = async {
            while !self.admissions.drained(prefix, now) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        tokio::time::timeout(within, all).await.is_ok()
    }
}

#[cfg(test)]
mod model {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        /// Why: whoever suspended a prefix takes it for quiet once a node says so, and a request
        /// it admitted before that still runs would write to it after; and a node that has
        /// always some request under way has to say so all the same. Against a list of every
        /// request: a suspension's drain, of whichever prefix, is over when each write counted
        /// before it was first asked for is answered, and each read if it suspends those,
        /// however often it is asked again; and it waits for none counted after.
        #[test]
        fn a_drain_is_over_once_all_before_it_is_answered(
            steps in prop::collection::vec((0u8..4, any::<prop::sample::Index>()), 1..60),
        ) {
            let a = Admissions::default();
            let mut running: Vec<(usize, Level, Admitted)> = vec![];
            let mut drains: HashMap<(usize, usize), usize> = HashMap::new();
            for (n, (step, i)) in steps.into_iter().enumerate() {
                let levels = [Level::Writes, Level::Reads];
                match step {
                    0 | 1 => {
                        let level = levels[step as usize];
                        running.push((n, level, a.count(level)));
                    }
                    2 if !running.is_empty() => drop(running.remove(i.index(running.len()))),
                    // (one of two prefixes, writes or reads too)
                    _ => {
                        let which = i.index(4);
                        drains.entry((which / 2, which % 2)).or_insert(n);
                        // (the reads' suspension comes after the writes', and is the last)
                        if drains.contains_key(&(which / 2, 1)) {
                            drains.remove(&(which / 2, 0));
                        }
                    }
                }
                for (&(prefix, level), at) in &drains {
                    let now = Suspension { token: 1, level: Some(levels[level]) };
                    let left = running.iter().any(|r| r.0 < *at && r.1 <= levels[level]);
                    prop_assert_eq!(a.drained(&format!("{prefix}/"), now), !left);
                }
            }
            // (and it keeps nothing of those that are: a node drains for as long as it runs)
            running.clear();
            prop_assert!(a.writes.drain().0.is_empty());
        }
    }

    /// Why: a request passed over here is served from, or written to, a suspended stream.
    #[test]
    fn each_control_request_about_a_stream_asks_for_it() {
        let of = |c: serde_json::Value| {
            let c: Control = serde_json::from_value(c).unwrap();
            asks(&c).map(|(s, l)| (s.join(","), l))
        };
        let id = |s: &str| {
            serde_json::json!({"log": {"stream": s, "writer": "w", "epoch": 1},
            "first_seq": 0})
        };
        let fetch = serde_json::json!({"op": "fetch", "ids": [id("a"), id("b")]});
        assert_eq!(of(fetch), Some(("a,b".into(), Level::Reads)));
        let delete = serde_json::json!({"op": "delete", "stream": "a"});
        assert_eq!(of(delete), Some(("a".into(), Level::Writes)));
        let read = serde_json::json!({"op": "latest", "stream": "a"});
        assert_eq!(of(read), Some(("a".into(), Level::Reads)));
        assert_eq!(of(serde_json::json!({"op": "status"})), None);
        // (one that reads, whoever may write may ask it; and one that writes, whoever may read)
        let mut log = id("a")["log"].clone();
        log["writer"] = crate::proto::OWNER.into();
        let fetch = serde_json::json!({"op": "fetch_log", "log": log, "from_seq": 0,
            "max_bytes": 1});
        assert_eq!(of(fetch), Some(("a".into(), Level::Reads)));
        let commit = serde_json::json!({"op": "commit", "stream": "a", "group": "g",
            "cursor": []});
        assert_eq!(of(commit), Some(("a".into(), Level::Writes)));
    }
}
