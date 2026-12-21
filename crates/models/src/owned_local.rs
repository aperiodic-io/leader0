//! `OwnedLocal`: an owned stream's owner on one node alone (`leader0_node::owner::Local`), with
//! no coordinator: the node's own copy (`owned::Copy`, durable in `streams.redb`) is the whole
//! of the stream's ownership, and the owner asks it directly. A node of a cluster runs the
//! coordinator its cluster's layer supplies (`Ext::owner`); `OwnedStreams` (owned.rs) and
//! `OwnerRpc` (owner_rpc.rs) are that one.
//!
//! The stream is one copy: a fence (the newest claim's epoch it promised), a delete floor, and
//! a log of sequence numbers, each held by the epoch of the owner that wrote it. Clients claim
//! at epochs 1..=`EPOCHS`, two requests an epoch at most (a clock read twice, or a claim sent
//! again), and an owner appends at the number it expects (`Expect-Seq`), which a client may
//! give one past the owner's length.
//!
//! Actions, and the code each is:
//! - `Promise(e, r)`: claim request `r` at epoch `e` reaches the node: `Local::claim`'s
//!   `Control::Promise` (`LocalNode::owned_control`, `Copy::promise`, `decide::promise`) and its
//!   `Control::Own` adopting the copy's runs cut where it holds them (`decide::adopt`).
//!   Refused at or below the fence, or below the delete floor.
//! - `Persist`: the fence a promise raised reaches the disk (only where `fence_durable` is
//!   off: else the promise's own step writes it, `owned::replica`'s `Persist` before `Reply`).
//! - `Answer(e, r)`: the node answers the claim `Claimed { len }` (`Local::serve`).
//! - `Store(e, r, skip)`: owner `(e, r)` appends at its length plus `skip` (`Local::append`:
//!   `decide::expect_matches`, `decide::owner_batch_matches`, then a `Control::Own` with the
//!   batch). Refused below the fence (`Copy::accept`), below the floor, or at a number other
//!   than the copy's length.
//! - `Ack(e, r)`: the node answers the append `Stored` (after the `Control::Own` that tells
//!   the copy the mark, `Local::append`).
//! - `Crash`: the node dies and restarts: what is in RAM (its owners, `Local`'s claims; the
//!   fence in RAM, `LocalNode::note_owned_fence`) is gone, the disk is kept. Between `Promise`
//!   and `Answer` it is the node killed between the promise and the answer.
//! - `Delete`: the stream is deleted (`LocalNode::delete`, `Store::floor`): the floor goes
//!   above every fence, and the log of the old generation is no longer the stream's.
//!
//! Invariants:
//! - `OneOwnerPerEpoch`: no two claims at one epoch are both answered (the owner log
//!   `(stream, OWNER, e)` is one writer's).
//! - `Superseded`: the node takes no append of an epoch below a claim answered before it (a
//!   superseded owner stops at its next batch, across a restart too; one it took before the
//!   claim is on the claim's log, and may be answered after it).
//! - `Dense`: every acknowledged number has every number below it on the log.
//! - `AckedKept`: an acknowledged event is on the log at its number until a delete.
//! - `DeletedStays`: nothing on the log is of an epoch below the delete floor (an owner from
//!   before a delete writes nothing to the stream named again).
//!
//! Rules, each with a config that turns it off and must fail:
//! - `fence_durable` (`MC_owned_local_answer_first`): the claim is answered only once its
//!   fence is on disk; off, the answer goes first, and a restart forgets the fence the answer
//!   promised (a claim at that epoch is taken again: `OneOwnerPerEpoch`).
//! - `refuse_at_fence` (`MC_owned_local_equal_fence`, `OneOwnerPerEpoch`): a promise at the
//!   fence is refused (`decide::promise`, `epoch <= fence`); off, only one below it.
//! - `dense` (`MC_owned_local_gaps`, `Dense`): an append is stored at the copy's length alone
//!   (`decide::expect_matches`, `owner_batch_matches`); off, where its client says.
//! - `append_fence` (`MC_owned_local_append_unfenced`, `Superseded`): an append below the
//!   fence is refused (`Copy::accept`, `decide::accept`: `epoch < fence`); off, the owner a
//!   newer claim superseded goes on appending.
//! - `delete_floor` (`MC_owned_local_no_floor`, `DeletedStays`): a claim or an append below
//!   the floor is refused (`decide::promise`, `decide::accept`: `Refused::Deleted`); off, the
//!   owner a delete superseded appends to the new generation.

use crate::checker::{Case, CheckResult, Model, check_safety};

/// Epochs 1..=EPOCHS.
const EPOCHS: usize = 3;
/// Claim requests an epoch.
const REQS: usize = 2;
/// Sequence numbers 0..LOG.
const LOG: usize = 3;
const MAX_CRASHES: u8 = 2;
const MAX_DELETES: u8 = 1;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
enum Claim {
    /// Not sent yet.
    #[default]
    Fresh,
    /// Promised by the node, not answered: the owner's length it will answer.
    Promised(u8),
    /// Answered: an owner, its length as it knows it.
    Owner(u8),
    /// An append stored, not answered: the number it took, and whether a delete landed
    /// since (its answer then says nothing of the stream named again).
    Storing(u8, bool),
    /// Refused, failed, or forgotten by a restart: its client claims again at another epoch.
    Done,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct State {
    disk_fence: u8,
    floor: u8,
    /// The epoch that wrote each number (0: none).
    log: [u8; LOG],
    ram_fence: u8,
    /// A promise's fence not on disk yet (0: none; only with `fence_durable` off).
    pending: u8,
    claims: [[Claim; REQS]; EPOCHS + 1],
    crashes: u8,
    deletes: u8,
    // ghost: what clients were told
    answered: [u8; EPOCHS + 1],
    max_answered: u8,
    acked: [u8; LOG],
    superseded_took: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct Rules {
    fence_durable: bool,
    append_fence: bool,
    refuse_at_fence: bool,
    dense: bool,
    delete_floor: bool,
}

const ALL: Rules = Rules {
    fence_durable: true,
    append_fence: true,
    refuse_at_fence: true,
    dense: true,
    delete_floor: true,
};

struct OwnedLocal {
    r: Rules,
}

impl OwnedLocal {
    /// How far the copy holds its log without a gap (`Copy::held`).
    fn held(s: &State) -> u8 {
        s.log.iter().take_while(|&&e| e != 0).count() as u8
    }

    /// Whether the node refuses a promise at `e` (`decide::promise`).
    fn refuses_promise(&self, s: &State, e: u8) -> bool {
        let fenced = match self.r.refuse_at_fence {
            true => e <= s.ram_fence,
            false => e < s.ram_fence,
        };
        fenced || (self.r.delete_floor && e < s.floor)
    }
}

impl Model for OwnedLocal {
    type State = State;

    fn init(&self) -> Vec<State> {
        vec![State::default()]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        for e in 1..=EPOCHS {
            let eb = e as u8;
            for r in 0..REQS {
                match s.claims[e][r] {
                    // `Promise(e, r)`
                    Claim::Fresh => {
                        let mut t = *s;
                        if self.refuses_promise(s, eb) {
                            t.claims[e][r] = Claim::Done;
                        } else {
                            t.ram_fence = t.ram_fence.max(eb);
                            match self.r.fence_durable {
                                true => t.disk_fence = t.ram_fence,
                                false => t.pending = t.ram_fence,
                            }
                            t.claims[e][r] = Claim::Promised(OwnedLocal::held(s));
                        }
                        out.push(t);
                    }
                    // `Answer(e, r)`
                    Claim::Promised(len) => {
                        let mut t = *s;
                        t.claims[e][r] = Claim::Owner(len);
                        t.answered[e] += 1;
                        t.max_answered = t.max_answered.max(eb);
                        out.push(t);
                    }
                    // `Store(e, r, skip)`
                    Claim::Owner(len) => {
                        for skip in 0..2u8 {
                            let mut t = *s;
                            let expect = len + skip;
                            let held = OwnedLocal::held(s);
                            if (self.r.append_fence && s.ram_fence > eb)
                                || (self.r.delete_floor && eb < s.floor)
                            {
                                // (fenced or deleted: the owner steps down)
                                t.claims[e][r] = Claim::Done;
                            } else if self.r.dense && expect != held {
                                // (`seq_mismatch`: refused, the owner as it was)
                                continue;
                            } else if (expect as usize) < LOG {
                                t.log[expect as usize] = eb;
                                if eb < s.max_answered {
                                    t.superseded_took = true;
                                }
                                t.claims[e][r] = Claim::Storing(expect, false);
                            } else {
                                continue;
                            }
                            out.push(t);
                        }
                    }
                    // `Ack(e, r)`
                    Claim::Storing(seq, deleted) => {
                        let mut t = *s;
                        if !deleted {
                            t.acked[seq as usize] = eb;
                        }
                        t.claims[e][r] = Claim::Owner(seq + 1);
                        out.push(t);
                    }
                    Claim::Done => {}
                }
            }
        }
        // `Persist`
        if s.pending != 0 {
            let mut t = *s;
            t.disk_fence = t.disk_fence.max(s.pending);
            t.pending = 0;
            out.push(t);
        }
        // `Crash`
        if s.crashes < MAX_CRASHES {
            let mut t = *s;
            t.crashes += 1;
            t.ram_fence = t.disk_fence;
            t.pending = 0;
            for c in t.claims.iter_mut().flatten() {
                if *c != Claim::Fresh {
                    *c = Claim::Done;
                }
            }
            out.push(t);
        }
        // `Delete`
        if s.deletes < MAX_DELETES {
            let mut t = *s;
            t.deletes += 1;
            t.floor = s.ram_fence.max(s.floor) + 1;
            t.log = [0; LOG];
            t.acked = [0; LOG];
            for c in t.claims.iter_mut().flatten() {
                if let Claim::Storing(seq, _) = *c {
                    *c = Claim::Storing(seq, true);
                }
            }
            out.push(t);
        }
    }

    fn check_inv(&self, s: &State, _has_next: bool) -> Result<(), &'static str> {
        if s.answered.iter().any(|&n| n > 1) {
            return Err("OneOwnerPerEpoch");
        }
        if s.superseded_took {
            return Err("Superseded");
        }
        for i in 0..LOG {
            if s.acked[i] != 0 && s.log[..i].contains(&0) {
                return Err("Dense");
            }
            if s.acked[i] != 0 && s.acked[i] != s.log[i] {
                return Err("AckedKept");
            }
        }
        if s.log.iter().any(|&e| e != 0 && e < s.floor) {
            return Err("DeletedStays");
        }
        Ok(())
    }
}

fn run(r: Rules) -> CheckResult {
    check_safety(&OwnedLocal { r })
}

macro_rules! config {
    ($name:ident $(, $rule:ident)*) => {
        fn $name() -> CheckResult {
            #[allow(unused_mut)]
            let mut r = ALL;
            $(r.$rule = false;)*
            run(r)
        }
    };
}
config!(cfg_all);
config!(cfg_answer_first, fence_durable);
config!(cfg_equal_fence, refuse_at_fence);
config!(cfg_gaps, dense);
config!(cfg_no_floor, delete_floor);
config!(cfg_append_unfenced, append_fence);

pub fn cases() -> Vec<Case> {
    let case = |name, expect, run: fn() -> CheckResult| Case {
        name,
        spec: "OwnedLocal",
        source_file: file!(),
        expect,
        nightly: false,
        run,
    };
    vec![
        case("owned_local/MC_owned_local", None, cfg_all),
        case(
            "owned_local/MC_owned_local_answer_first",
            Some("OneOwnerPerEpoch"),
            cfg_answer_first,
        ),
        case(
            "owned_local/MC_owned_local_equal_fence",
            Some("OneOwnerPerEpoch"),
            cfg_equal_fence,
        ),
        case("owned_local/MC_owned_local_gaps", Some("Dense"), cfg_gaps),
        case(
            "owned_local/MC_owned_local_append_unfenced",
            Some("Superseded"),
            cfg_append_unfenced,
        ),
        case(
            "owned_local/MC_owned_local_no_floor",
            Some("DeletedStays"),
            cfg_no_floor,
        ),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Why: each rule of the one-node owner is needed, and the all-rules bound holds.
    #[test]
    fn the_owned_local_model_holds_and_each_rule_is_needed() {
        let expected = [
            ("owned_local/MC_owned_local", 513_441),
            ("owned_local/MC_owned_local_answer_first", 8_694),
            ("owned_local/MC_owned_local_equal_fence", 1_532),
            ("owned_local/MC_owned_local_gaps", 1_545),
            ("owned_local/MC_owned_local_append_unfenced", 4_715),
            ("owned_local/MC_owned_local_no_floor", 1_626),
        ];
        let all = cases();
        assert_eq!(all.len(), expected.len());
        for (case, (name, count)) in all.iter().zip(expected) {
            assert_eq!(case.name, name);
            let got = (case.run)();
            assert_eq!(got.violated, case.expect, "{}", case.name);
            assert_eq!(got.distinct, count, "{}", case.name);
        }
    }
}
