//! When a delete is answered, against reads of any node: a reader asks more than one node and takes
//! what any of them has (R11 of clients/ARCHITECTURE.md), so a delete is answered only once no node
//! that may be read shows the stream. The code is `Core::done_by_all` and `Node::answer_deletes` in
//! crates/cell (`serve.rs`): a node answers a delete it applied once the leader said that every
//! member applied it, or that the members that did not were silent for longer than a lease, or once
//! it applied it a lease and more ago.
//!
//! One leader, which applies the delete as it is committed, and two followers, the first of which
//! may be the node that answers it (else the leader does). A follower learns that it is committed,
//! then applies it; it says to the leader how far it applied with each message it sends (`Peer::Raft`),
//! and may be cut off at any time, and come back. A follower shows a reader what it applied while it
//! holds a lease (`Core::fresh`, whose own rules are `CellLease`'s, `cell_lease.rs`): one begins once it
//! applied what the answer to its question named (`applied_first` there), and the leader hears it ask.
//! Time is in steps; the clocks keep one rate (`CellLease` has a slower one, and the margin is for it).
//!
//! `Unseen`: no node shows the stream to a reader once the delete was answered.
//!
//! - `every`: the answer waits for the leader to say that every member applied it (off: the node that
//!   answers applied it, as the leader did: the cell up to this model).
//! - `after_apply`: a follower says it applied an entry once it did (off: once it knew it was committed,
//!   as Raft's answer to the leader's message that said so does).
//! - `lease_over`: a member that did not say so counts once the leader heard nothing of it for a lease
//!   and more (off: for less than a lease: its lease may still stand).
//! - `lapsed`: or the node answers once it applied the delete a lease and more ago, whatever the leader
//!   said: a member's lease that began before the commit is over by then, and none begins after it
//!   before the member applies it (off: less than a lease ago).

use crate::checker::{Case, CheckResult, Model, check_safety};

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct Follower {
    /// It knows the delete is committed, and applied it.
    learned: bool,
    applied: bool,
    /// The age of its lease, by the step it asked in; None: it holds none.
    lease: Option<u8>,
    /// What the leader heard of it: that it applied the delete, and how long ago it heard it at all.
    said: bool,
    heard: u8,
    cut: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct State {
    committed: bool,
    /// The first follower answers the delete (else the leader does).
    by_follower: bool,
    f: [Follower; 2],
    /// The node that answers was told that every member applied it; and how long ago it was committed.
    told: bool,
    since: u8,
    acked: bool,
    broke: bool,
}

struct DeleteAck {
    lease: u8,
    every: bool,
    after_apply: bool,
    lease_over: bool,
    lapsed: bool,
}

const ACK: DeleteAck = DeleteAck {
    lease: 3,
    every: true,
    after_apply: true,
    lease_over: true,
    lapsed: true,
};

impl DeleteAck {
    fn fresh(&self, f: &Follower) -> bool {
        f.lease.is_some_and(|a| a < self.lease)
    }

    /// Whether the leader may say that every member that may show what it has applied the delete
    /// (`Core::done_by_all`).
    fn all(&self, s: &State) -> bool {
        // (silent past a lease, and one tick for a clock's rate: its lease is over)
        let silent = if self.lease_over {
            self.lease + 1
        } else {
            self.lease - 1
        };
        !self.every || s.f.iter().all(|f| f.said || f.heard >= silent)
    }

    fn with(s: &State, i: usize, f: Follower) -> State {
        let mut t = *s;
        t.f[i] = f;
        t
    }
}

impl Model for DeleteAck {
    type State = State;

    fn init(&self) -> Vec<State> {
        [false, true]
            .map(|by_follower| State {
                by_follower,
                ..State::default()
            })
            .to_vec()
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        // Commit, and the leader applies it
        if !s.committed {
            out.push(State {
                committed: true,
                ..*s
            });
        }
        // A step of time
        let mut t = *s;
        if s.committed {
            t.since = (s.since + 1).min(self.lease + 1);
        }
        for f in &mut t.f {
            f.lease = f.lease.map(|a| (a + 1).min(self.lease));
            f.heard = (f.heard + 1).min(self.lease + 1);
        }
        out.push(t);
        for (i, f) in s.f.iter().enumerate() {
            // Learn that it is committed (`Peer::Raft`), and apply it (`Core::apply`)
            if s.committed && !f.cut && !f.learned {
                out.push(Self::with(
                    s,
                    i,
                    Follower {
                        learned: true,
                        ..*f
                    },
                ));
            }
            if f.learned && !f.applied {
                out.push(Self::with(
                    s,
                    i,
                    Follower {
                        applied: true,
                        ..*f
                    },
                ));
            }
            if !f.cut {
                // Say to the leader how far it applied (`Core::says`)
                let did = f.applied || (!self.after_apply && f.learned);
                out.push(Self::with(
                    s,
                    i,
                    Follower {
                        said: f.said || did,
                        heard: 0,
                        ..*f
                    },
                ));
                // Ask how far the log is committed, and begin a lease once it applied that
                if !s.committed || f.applied {
                    out.push(Self::with(
                        s,
                        i,
                        Follower {
                            lease: Some(0),
                            heard: 0,
                            ..*f
                        },
                    ));
                }
            }
            // Cut off, and back
            out.push(Self::with(s, i, Follower { cut: !f.cut, ..*f }));
            // A read of it, after the answer
            if s.acked && self.fresh(f) && !f.applied {
                out.push(State { broke: true, ..*s });
            }
        }
        // The leader says that every member applied it, to the follower that answers
        let first = s.f[0];
        if s.by_follower && !first.cut && s.committed && self.all(s) {
            out.push(State { told: true, ..*s });
        }
        // The answer (`Node::answer_deletes`)
        let lapsed = match self.lapsed {
            true => s.since > self.lease,
            false => s.since + 1 >= self.lease,
        };
        let may = match s.by_follower {
            true => first.applied && (s.told || !self.every || lapsed),
            false => s.committed && (self.all(s) || lapsed),
        };
        if may && !s.acked {
            out.push(State { acked: true, ..*s });
        }
    }

    fn check_inv(&self, s: &State, _: bool) -> Result<(), &'static str> {
        if s.broke { Err("Unseen") } else { Ok(()) }
    }
}

macro_rules! cases {
    ($($name:literal, $expect:expr, $nightly:literal, $model:expr;)*) => {
        vec![$(Case {
            name: concat!("cell_delete_ack/", $name),
            spec: "CellDeleteAck",
            source_file: file!(),
            expect: $expect,
            nightly: $nightly,
            run: || -> CheckResult { check_safety(&$model) },
        }),*]
    };
}

#[rustfmt::skip]
pub fn cases() -> Vec<Case> {
    const SEEN: Option<&str> = Some("Unseen");
    cases! {
        "MC_delete_ack", None, false, ACK;
        "Nightly_delete_ack", None, true, DeleteAck { lease: 6, ..ACK };
        "MC_delete_ack_by_one", SEEN, false, DeleteAck { every: false, ..ACK };
        "MC_delete_ack_said_on_commit", SEEN, false, DeleteAck { after_apply: false, ..ACK };
        "MC_delete_ack_silent_short", SEEN, false, DeleteAck { lease_over: false, ..ACK };
        "MC_delete_ack_lapsed_short", SEEN, false, DeleteAck { lapsed: false, ..ACK };
    }
}
