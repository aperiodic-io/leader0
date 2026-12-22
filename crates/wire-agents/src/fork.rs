//! Forks of owned streams (the model is `crates/models/src/fork.rs`):
//! the fork event, why a fork is refused, and how a retry resumes one.

use bytes::Bytes;
use leader0_wire::owned::ControlEvent;

/// Why a fork was refused (`fork`), as a `downcast_ref` of its error says.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ForkRefused {
    /// The stream forked from is not an owned stream ("first
    /// N" is exact only on an owned stream's dense sequence numbers).
    NotOwned,
    /// `at` is past the events its readers read: how many they read.
    BeyondEnd(u64),
    /// The stream forked to is a fork of this stream, at another point (its first events are
    /// this stream's, and a later one is not this fork's).
    Conflict,
    /// The stream forked to exists and is no fork of this stream: it holds a writer's
    /// events, or an owner's that are not the stream's first.
    Exists,
}

impl std::fmt::Display for ForkRefused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ForkRefused::NotOwned => write!(f, "not an owned stream: only one is forked"),
            ForkRefused::BeyondEnd(len) => write!(f, "past the stream's end: it has {len} events"),
            ForkRefused::Conflict => write!(f, "the stream forked to holds other events"),
            ForkRefused::Exists => write!(f, "the stream forked to exists, and is not this fork"),
        }
    }
}

impl std::error::Error for ForkRefused {}

/// The fork event a fork of `from` at `at` writes at its sequence number `at` (decision 7):
/// its provenance, `ControlEvent::Fork`.
pub fn fork_event(from: &str, at: u64) -> Vec<u8> {
    let from = from.into();
    ControlEvent::Fork { from, at }.encode()
}

/// What a fork does with the stream it forks to, as its readers read it (`fork_resume`, the
/// model's `Start(c)`, rule `check_prefix`): `a` is the first `at` events (time, payload) of
/// the stream forked from, `b` the first of the stream forked to (up to `at + 1` of them).
/// Ok(true): it holds this fork whole (a retry after the fork finished); Ok(false): it holds a
/// prefix of `a`, time and bytes alike, and the copy goes on from its length (rule
/// `resume_len`; nothing yet is a new fork); else `ForkRefused::Exists` if its first event is
/// not this fork's, and `ForkRefused::Conflict` if a later one is not.
pub fn fork_resume(
    a: &[(u64, Bytes)],
    b: &[(u64, Bytes)],
    fork: &[u8],
) -> Result<bool, ForkRefused> {
    for (k, e) in b.iter().enumerate() {
        if resume_step(k as u64, a.get(k), e, fork)? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// `fork_resume` at B's event `k` (`b`), against A's (`a`; None at `at`): Ok(true) at this
/// fork's event, Ok(false) at A's own.
pub fn resume_step(
    k: u64,
    a: Option<&(u64, Bytes)>,
    b: &(u64, Bytes),
    fork: &[u8],
) -> Result<bool, ForkRefused> {
    match a {
        Some(a) if a == b => Ok(false),
        None if b.1 == fork => Ok(true),
        _ if k == 0 => Err(ForkRefused::Exists),
        _ => Err(ForkRefused::Conflict),
    }
}

#[cfg(test)]
mod props {
    use super::*;

    proptest::proptest! {
        /// Why: a retry of a fork (the model's `Start`, rule `check_prefix`) goes on only over
        /// a prefix of the events it copies, returns only on its own fork whole, and refuses
        /// anything else: a claimant's event, another fork's event, an event out of place.
        #[test]
        fn a_fork_resumes_only_over_its_own_prefix(
            a in proptest::collection::vec(0u8..3, 0..6),
            k in 0usize..8,
            other in proptest::option::of((0usize..8, 3u8..5, proptest::bool::ANY)),
            done in proptest::bool::ANY,
        ) {
            let a: Vec<(u64, Bytes)> = (a.iter().enumerate())
                .map(|(i, x)| (i as u64, Bytes::from(vec![*x])))
                .collect();
            let fork = fork_event("acme/a", a.len() as u64);
            let k = k.min(a.len());
            let mut b = a[..k].to_vec();
            let whole = done && k == a.len();
            if whole {
                b.push((7, Bytes::from(fork.clone())));
            }
            let mut want = Ok(whole);
            if let Some((i, x, time)) = other {
                // an event that is not this fork's, at `i` (in place or past the end): other
                // bytes, or A's bytes at another time
                let i = i.min(b.len());
                let e = match (time, a.get(i)) {
                    (true, Some(e)) => (e.0 + 1, e.1.clone()),
                    _ => (0, Bytes::from(vec![x])),
                };
                if i == b.len() {
                    b.push(e);
                } else {
                    b[i] = e;
                }
                if i <= a.len() {
                    want = Err(if i == 0 { ForkRefused::Exists } else { ForkRefused::Conflict });
                }
            }
            proptest::prop_assert_eq!(fork_resume(&a, &b, &fork), want);
        }
    }

    /// Why: the fork event names what was forked, at what: a fork of another stream or at
    /// another point is another fork's.
    #[test]
    fn a_fork_event_names_its_stream_and_point() {
        let e: serde_json::Value = serde_json::from_slice(&fork_event("acme/a", 3)).unwrap();
        assert_eq!(
            e,
            serde_json::json!({"type": "fork", "from": "acme/a", "at": 3})
        );
        assert_ne!(fork_event("acme/a", 3), fork_event("acme/a", 2));
        assert_ne!(fork_event("acme/a", 3), fork_event("acme/b", 3));
        // and a refusal says which (the door passes the words on)
        assert!(
            ForkRefused::NotOwned
                .to_string()
                .contains("not an owned stream")
        );
        assert!(ForkRefused::BeyondEnd(5).to_string().contains("5 events"));
        assert!(ForkRefused::Conflict.to_string().contains("other events"));
    }
}
