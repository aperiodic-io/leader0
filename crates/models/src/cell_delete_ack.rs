//! When a delete is answered, against reads of any node: a reader asks more than one node and takes
//! what any of them has (R11 of clients/ARCHITECTURE.md), so a delete is answered only once no node
//! that may be read shows the stream. The code is `Core::done_by_all` and `Node::answer_deletes` in
//! crates/cell (`serve.rs`): a node answers a delete it applied once the leader said that every
//! member applied it, or that the members that did not were silent for longer than a lease, or once
//! it applied it a lease and more ago.
//!
//! One leader, which applies the delete as it is committed, and two followers, the first of which
//! may be the node that answers it (else the leader does). A follower learns that it is committed,
//! then applies it; it says to the leader how far it applied with each message it sends (`Peer::Raft`).
//! Each way between the leader and a follower may lose all it carries, from any step on, and carry
//! again: one way alone, or both (a follower down or cut off). A follower shows a reader what it
//! applied while it holds a lease (`Core::fresh`, whose own rules are `CellLease`'s, `cell_lease.rs`):
//! one is the answer to its own question (Raft's ReadIndex), counted from when it asked by its own
//! clock, and begins once it applied what the answer named (`applied_first` there). Its clock may stand
//! still for one step of each lease (one that is slow within the bound); the leader's goes on.
//!
//! `Unseen`: no node shows the stream to a reader once the delete was answered.
//! `InTime`: the node answers a lease and two steps after it applied it at the latest, a follower
//! down or not (each step in which it may answer, it does: `answer_deletes` runs each turn).
//!
//! - `every`: the answer waits for the leader to say that every member applied it (off: the node that
//!   answers applied it, as the leader did: the cell up to this model).
//! - `after_apply`: a follower says it applied an entry once it did (off: once it knew it was committed,
//!   as Raft's answer to the leader's message that said so does).
//! - `skips`: the leader leaves out a member it heard nothing of for a lease and more (off: it waits for
//!   every member's word).
//! - `lease_over`: and a lease and one more step, for a slow clock (off: a lease).
//! - `asks`: a lease is the answer to a question the leader heard, so the leader hears what it
//!   grants (off: the leader's word alone gives one: a follower whose own messages are lost goes on
//!   showing what it has after the leader left it out).
//! - `lapsed`: or the node answers once it applied the delete a lease and more ago, whatever the leader
//!   said: a member's lease that began before the commit is over by then, and none begins after it
//!   before the member applies it (off: a lease ago).
//! - `falls_back`: that answer at all (off, with `skips` off: a follower down holds the delete for ever).

use crate::checker::{Case, CheckResult, Model, check_safety};

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct Follower {
    /// It knows the delete is committed, and applied it.
    learned: bool,
    applied: bool,
    /// The age of its lease by its own clock, and whether that stood still once in it; None: none.
    lease: Option<u8>,
    slowed: bool,
    /// What the leader heard of it: that it applied the delete, and how long ago it heard it at all.
    said: bool,
    heard: u8,
    /// What the leader sends it is lost; what it sends the leader is.
    lost_in: bool,
    lost_out: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct State {
    committed: bool,
    /// The first follower answers the delete (else the leader does).
    by_follower: bool,
    f: [Follower; 2],
    /// The node that answers was told that every member applied it; how long ago it applied it.
    told: bool,
    waited: Option<u8>,
    acked: bool,
    broke: Option<&'static str>,
}

struct DeleteAck {
    lease: u8,
    every: bool,
    after_apply: bool,
    skips: bool,
    lease_over: bool,
    asks: bool,
    lapsed: bool,
    falls_back: bool,
}

const ACK: DeleteAck = DeleteAck {
    lease: 3,
    every: true,
    after_apply: true,
    skips: true,
    lease_over: true,
    asks: true,
    lapsed: true,
    falls_back: true,
};

impl DeleteAck {
    fn fresh(&self, f: &Follower) -> bool {
        f.lease.is_some_and(|a| a < self.lease)
    }

    /// Whether the leader may say that every member that may show what it has applied the delete
    /// (`Core::done_by_all`).
    fn all(&self, s: &State) -> bool {
        let silent = if self.lease_over {
            self.lease + 1
        } else {
            self.lease
        };
        let out = |f: &Follower| self.skips && f.heard >= silent;
        !self.every || s.f.iter().all(|f| f.said || out(f))
    }

    /// Whether the node that answers may answer now (`Node::answer_deletes`).
    fn may(&self, s: &State) -> bool {
        let Some(w) = s.waited else { return false };
        let lapsed = match self.lapsed {
            true => w > self.lease,
            false => w >= self.lease,
        };
        let lapsed = self.falls_back && lapsed;
        match s.by_follower {
            true => s.f[0].applied && (s.told || !self.every || lapsed),
            false => self.all(s) || lapsed,
        }
    }

    fn with(s: &State, i: usize, f: Follower) -> State {
        let mut t = *s;
        t.f[i] = f;
        t
    }

    /// A step of time; `slow`: whose clock stands still in it.
    fn time(&self, s: &State, slow: [bool; 2]) -> Option<State> {
        let mut t = *s;
        let most = self.lease + 2;
        t.waited = s.waited.map(|w| (w + 1).min(most));
        if t.waited == Some(most) && !s.acked {
            t.broke = Some("InTime");
        }
        for (f, slow) in t.f.iter_mut().zip(slow) {
            if slow && (f.slowed || f.lease.is_none()) {
                return None;
            }
            if !slow {
                f.lease = f.lease.map(|a| (a + 1).min(self.lease));
            }
            f.slowed |= slow;
            f.heard = (f.heard + 1).min(self.lease + 1);
        }
        Some(t)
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
        if s.broke.is_some() {
            return;
        }
        // Commit, and the leader applies it
        if !s.committed {
            out.push(State {
                committed: true,
                waited: if s.by_follower { None } else { Some(0) },
                ..*s
            });
        }
        // The answer (`Node::answer_deletes`), in the step it may come in; no time passes before it
        if !s.acked && self.may(s) {
            out.push(State { acked: true, ..*s });
        } else {
            let slows = [[false, false], [true, false], [false, true]];
            out.extend(slows.into_iter().filter_map(|slow| self.time(s, slow)));
        }
        for (i, f) in s.f.iter().enumerate() {
            // Learn that it is committed (`Peer::Raft`), and apply it (`Core::apply`)
            if s.committed && !f.lost_in && !f.learned {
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
                let mut t = Self::with(
                    s,
                    i,
                    Follower {
                        applied: true,
                        ..*f
                    },
                );
                if s.by_follower && i == 0 {
                    t.waited = Some(0);
                }
                out.push(t);
            }
            if !f.lost_out {
                // Say to the leader how far it applied (`Core::post`, `Core::heard`)
                let did = f.applied || (!self.after_apply && f.learned);
                let said = f.said || did;
                out.push(Self::with(
                    s,
                    i,
                    Follower {
                        said,
                        heard: 0,
                        ..*f
                    },
                ));
            }
            // A lease: the answer to its question, which the leader heard (`Core::barrier`, `Core::named`);
            // or, but for the rule, one that the leader's word alone gives. It begins once it applied
            // what the answer named
            let heard = match self.asks {
                true => (!f.lost_out).then_some(0),
                false => Some(f.heard),
            };
            if let Some(heard) = heard
                && !f.lost_in
                && (!s.committed || f.applied)
            {
                let lease = Some(0);
                out.push(Self::with(
                    s,
                    i,
                    Follower {
                        lease,
                        slowed: false,
                        heard,
                        ..*f
                    },
                ));
            }
            // A way loses all it carries, or carries again
            out.push(Self::with(
                s,
                i,
                Follower {
                    lost_in: !f.lost_in,
                    ..*f
                },
            ));
            out.push(Self::with(
                s,
                i,
                Follower {
                    lost_out: !f.lost_out,
                    ..*f
                },
            ));
            // A read of it, after the answer
            if s.acked && self.fresh(f) && !f.applied {
                out.push(State {
                    broke: Some("Unseen"),
                    ..*s
                });
            }
        }
        // The leader says that every member applied it, to the follower that answers
        if s.by_follower && !s.f[0].lost_in && s.committed && self.all(s) && !s.told {
            out.push(State { told: true, ..*s });
        }
    }

    fn check_inv(&self, s: &State, _: bool) -> Result<(), &'static str> {
        match s.broke {
            Some(why) => Err(why),
            None => Ok(()),
        }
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
        "MC_delete_ack_by_heartbeat", SEEN, false, DeleteAck { asks: false, ..ACK };
        "MC_delete_ack_lapsed_short", SEEN, false, DeleteAck { lapsed: false, ..ACK };
        "MC_delete_ack_waits_for_all", Some("InTime"), false, DeleteAck { skips: false, falls_back: false, ..ACK };
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Each config's verdict, and the states it went through to it: a step or an invariant
    /// changed changes one of them (a config with a rule off takes steps the others do not).
    #[test]
    fn each_config_finds_what_it_found() {
        let got: Vec<_> = (cases().iter().filter(|c| !c.nightly))
            .map(|c| {
                let r = (c.run)();
                (c.name, r.violated, r.distinct)
            })
            .collect();
        let seen = Some("Unseen");
        assert_eq!(
            got,
            [
                ("cell_delete_ack/MC_delete_ack", None, 2_116_944),
                ("cell_delete_ack/MC_delete_ack_by_one", seen, 2_021),
                (
                    "cell_delete_ack/MC_delete_ack_said_on_commit",
                    seen,
                    109_124
                ),
                ("cell_delete_ack/MC_delete_ack_silent_short", seen, 40_687),
                ("cell_delete_ack/MC_delete_ack_by_heartbeat", seen, 125_049),
                ("cell_delete_ack/MC_delete_ack_lapsed_short", seen, 40_214),
                (
                    "cell_delete_ack/MC_delete_ack_waits_for_all",
                    Some("InTime"),
                    12_389
                ),
            ]
        );
    }
}
