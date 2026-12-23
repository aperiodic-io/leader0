//! Suspended prefixes on a node (`control::Command::Suspend`; the Suspend model,
//! crates/models/src/suspend.rs): a client's request is counted, then checked, and a node says
//! that a prefix is suspended once what it admitted before is answered.

use super::*;
use crate::addon::Addon;
use leader0_wire::control::Level;
use std::sync::Weak;

/// The requests under way, in the order of their admission as far as a drain needs it: those
/// of now, and those from before each drain that began.
#[derive(Default)]
pub(crate) struct Admissions(parking_lot::RwLock<(Arc<()>, Vec<Weak<()>>)>);

/// A request under way, until it is dropped.
pub struct Admitted(#[allow(dead_code)] Arc<()>);

impl Admissions {
    /// Counts a request (the model's Count): before what it may do is checked.
    pub(crate) fn count(&self) -> Admitted {
        Admitted(self.0.read().0.clone())
    }

    /// Every request counted before this call: `answered` says when there is none left. (A
    /// drain given up and begun again waits for what the first waited for too.)
    pub(crate) fn drain(&self) -> Drain {
        let mut a = self.0.write();
        let now = std::mem::take(&mut a.0);
        a.1.push(Arc::downgrade(&now));
        drop(now);
        a.1.retain(|g| g.strong_count() > 0);
        Drain(a.1.clone())
    }
}

pub(crate) struct Drain(Vec<Weak<()>>);

impl Drain {
    pub(crate) fn answered(&self) -> bool {
        self.0.iter().all(|g| g.strong_count() == 0)
    }
}

/// The stream a client's request is about, and what has to be suspended for it to be refused.
fn asks(c: &Control) -> Option<(&str, Level)> {
    match (c, need(c)) {
        // (a reader's position is a write, whoever may read may make it; an owner's log fetched
        // is a read, whoever may write may make it)
        (Control::Commit { stream, .. }, _) => Some((stream, Level::Writes)),
        (Control::FetchLog { log, .. }, _) => Some((&log.stream, Level::Reads)),
        (_, Need::Write(stream)) => Some((stream, Level::Writes)),
        (_, Need::Read(stream)) => Some((stream, Level::Reads)),
        _ => None,
    }
}

impl<A: Addon> LocalNode<A> {
    /// Admits a client's request about `stream`, refused where `level` of it is suspended: what
    /// this returns is held until the request is answered (the Suspend model, `count_first`).
    pub(super) fn admit(&self, stream: &str, level: Level) -> Result<Admitted> {
        let admitted = self.admissions.count();
        let held = self.ext().and_then(|x| x.suspended(stream));
        ensure!(
            held.is_none_or(|h| h < level),
            "stream {stream:?} is suspended: ask again later"
        );
        Ok(admitted)
    }

    /// `admit` for a control request. A node's own requests to another are part of one admitted
    /// where it came in, or its repair: a peer passes a client's on, which is refused here too.
    pub(super) fn admit_control(&self, c: &Control, ident: Ident) -> Result<Option<Admitted>> {
        let nodes_own = matches!(
            c,
            Control::FetchLog { .. }
                | Control::CursorAt { .. }
                | Control::Promise { .. }
                | Control::Own { .. }
                | Control::Owned { .. }
        );
        match asks(c) {
            Some((stream, level)) if !(nodes_own && matches!(ident, Ident::Peer(..))) => {
                self.admit(stream, level).map(Some)
            }
            _ => Ok(None),
        }
    }

    /// The requests admitted since the last drain began and not yet answered, for a test.
    #[cfg(any(test, feature = "test-util"))]
    pub fn admissions_now(&self) -> usize {
        Arc::strong_count(&self.admissions.0.read().0) - 1
    }

    /// Waits until each request admitted before this call is answered, `within` that long:
    /// whether they all are.
    pub async fn drained(&self, within: Duration) -> bool {
        let drain = self.admissions.drain();
        let all = async {
            while !drain.answered() {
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
        /// it admitted before that still runs would write to it after. Against a list of
        /// every request: a drain, whichever came before it and was given up, is over when
        /// each request counted before it is answered, and waits for none counted after.
        #[test]
        fn a_drain_is_over_once_all_before_it_is_answered(
            steps in prop::collection::vec((0u8..3, any::<prop::sample::Index>()), 1..60),
        ) {
            let a = Admissions::default();
            let mut running: Vec<(usize, Admitted)> = vec![];
            let mut drains: Vec<(usize, Drain)> = vec![];
            for (n, (step, i)) in steps.into_iter().enumerate() {
                match step {
                    0 => running.push((n, a.count())),
                    1 if !running.is_empty() => drop(running.remove(i.index(running.len()))),
                    _ => drains.push((n, a.drain())),
                }
                for (at, d) in &drains {
                    prop_assert_eq!(d.answered(), running.iter().all(|r| r.0 > *at));
                }
            }
        }
    }
}
