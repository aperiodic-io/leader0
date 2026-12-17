//! A claim of a stream a writer wrote first (`OwnedWriter`): an owner's takeover
//! (`Owner::takeover`) never makes a stream it does not own yet its own over a writer's batch
//! the stream already acknowledged. Modelled before it is built (AGENTS.md, Formal
//! verification 5). The owned protocol itself (`owned.rs`, `OwnedStreams`) is taken as given:
//! here a node's copy is its fence and whether it holds an owner's log; a writer's batches are
//! one batch, which no fence stops (a writer is not an owner).
//!
//! Three nodes; a writer's batch and two claims (epochs 1 and 2):
//! - `Store(n)` (a writer's append, `Node::append` and its replicas): node `n` holds the
//!   writer's batch; it is acknowledged once a majority does.
//! - `Record(c, n)` (`owned::Copy::promise`, in `Node::owned_control`): node `n` raises its
//!   fence to claim `c`'s epoch, or refuses it as fenced.
//! - `Look(c, n)` (`Node::owned_control`, after the promise; what it holds now, and its copy
//!   as the promise left it, which holds an owner's log no later than here): node `n` answers the claim. With
//!   `refuse_written`, it refuses (`Refused::Written`) a claim while it holds a writer's batch
//!   and no owner's log; its fence stays raised.
//! - `Own(c)`: a majority promised; `Adopt(c, n)` (`Owner::append`): node `n` takes the
//!   owner's log, unless fenced past it.
//!
//! Invariant `WriterStreamUnclaimed`: if the writer's batch was acknowledged before any claim's
//! first promise was recorded (a writer's stream), no claim owns it. A writer racing a claim
//! (acknowledged after a promise) is not one: the stream is then the claim's, the writer's
//! batch in it, as before.
//!
//! Its rules, a switch each, each off fails:
//! - `refuse_written`: a node holding a writer's batch and no owner's log refuses a promise (off:
//!   a majority that holds the writer's batch promises, `MC_owned_writer_claimed`).
//! - `look_after`: the node looks at what it holds after it records the promise (off: before,
//!   and the writer's batch stored and acknowledged between the look and the record is not
//!   seen, `MC_owned_writer_look_first`).
//! - `by_log`: a node refuses while it holds no owner's log, not while its fence is 0 (off: a
//!   promise it refused raised its fence, and the next claim's promise is taken,
//!   `MC_owned_writer_by_fence`).
//!
//! The writer's batch is acknowledged on a majority: a writer that asks fewer copies (a
//! class of one) is acknowledged on fewer, which a claim's majority may miss: not kept.
//! Not modelled: more than one batch or writer (any one acknowledged before the claim refuses
//! it alike), retention and deletes (a node keeps a writer's log in its ends as retention
//! takes its batches, `Store::ends`; a delete drops them, and the stream is new).

use crate::checker::{Case, CheckResult, Model, check_safety};

const NODES: usize = 3;
const MAJORITY: u32 = 2;
const CLAIMS: usize = 2;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct State {
    /// The nodes that hold the writer's batch (a bit each).
    stored: u8,
    /// It was acknowledged before any promise was recorded.
    written_first: bool,
    /// Any promise recorded yet.
    promised_any: bool,
    fence: [u8; NODES],
    /// The node holds an owner's log.
    owner_log: [bool; NODES],
    /// Per claim: the nodes that recorded its promise; per node, with `look_after` its fence
    /// was 0 before the record, and without it the node held the writer's batch at its look
    /// (taken before the record); the nodes that looked; the nodes that promised; whether it
    /// owns.
    recorded: [u8; CLAIMS],
    saw: [u8; CLAIMS],
    looked: [u8; CLAIMS],
    promised: [u8; CLAIMS],
    owns: [bool; CLAIMS],
}

#[derive(Clone, Copy)]
struct Rules {
    refuse_written: bool,
    look_after: bool,
    by_log: bool,
}

const ALL: Rules = Rules {
    refuse_written: true,
    look_after: true,
    by_log: true,
};

struct OwnedWriter {
    r: Rules,
}

impl OwnedWriter {
    /// Whether node `n` refuses a claim, from what it holds (`written`) and its copy: no
    /// owner's log (`by_log`), or a fence of 0 before this promise (`fence0`).
    fn refuses(&self, written: bool, s: &State, n: usize, fence0: bool) -> bool {
        let unowned = match self.r.by_log {
            true => !s.owner_log[n],
            false => fence0,
        };
        self.r.refuse_written && written && unowned
    }
}

impl Model for OwnedWriter {
    type State = State;

    fn init(&self) -> Vec<State> {
        vec![State::default()]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        for n in 0..NODES {
            // Store(n)
            if s.stored & 1 << n == 0 {
                let mut ns = *s;
                ns.stored |= 1 << n;
                if ns.stored.count_ones() >= MAJORITY && !s.promised_any {
                    ns.written_first = true;
                }
                out.push(ns);
            }
        }
        for c in 0..CLAIMS {
            let epoch = c as u8 + 1;
            for n in 0..NODES {
                let bit = 1 << n;
                // `look_after` off: the look first, what the node holds then
                if !self.r.look_after && s.looked[c] & bit == 0 {
                    let mut ns = *s;
                    ns.looked[c] |= bit;
                    if s.stored & bit != 0 {
                        ns.saw[c] |= bit;
                    }
                    out.push(ns);
                }
                let can_record = self.r.look_after || s.looked[c] & bit != 0;
                // Record(c, n), and with `look_after` off its answer at once
                if can_record && s.recorded[c] & bit == 0 && epoch > s.fence[n] {
                    let mut ns = *s;
                    let fence0 = s.fence[n] == 0;
                    ns.fence[n] = epoch;
                    ns.promised_any = true;
                    if self.r.look_after {
                        ns.recorded[c] |= bit;
                        // (the fence before it, for `by_log` off)
                        if fence0 {
                            ns.saw[c] |= bit;
                        }
                    } else {
                        // (`saw` holds what the look saw; fence0 as recorded now)
                        let written = s.saw[c] & bit != 0;
                        if !self.refuses(written, s, n, fence0) {
                            ns.promised[c] |= bit;
                        }
                        ns.recorded[c] |= bit;
                    }
                    out.push(ns);
                }
                // Look(c, n): after the record, what the node holds now
                if self.r.look_after && s.recorded[c] & bit != 0 && s.looked[c] & bit == 0 {
                    let mut ns = *s;
                    ns.looked[c] |= bit;
                    let written = s.stored & bit != 0;
                    let fence0 = s.saw[c] & bit != 0;
                    if !self.refuses(written, s, n, fence0) {
                        ns.promised[c] |= bit;
                    }
                    out.push(ns);
                }
                // Adopt(c, n)
                if s.owns[c] && !s.owner_log[n] && s.fence[n] <= epoch {
                    let mut ns = *s;
                    ns.owner_log[n] = true;
                    out.push(ns);
                }
            }
            // Own(c)
            if !s.owns[c] && s.promised[c].count_ones() >= MAJORITY {
                let mut ns = *s;
                ns.owns[c] = true;
                out.push(ns);
            }
        }
    }

    fn check_inv(&self, s: &State, _has_next: bool) -> Result<(), &'static str> {
        if s.written_first && s.owns.iter().any(|&o| o) {
            return Err("WriterStreamUnclaimed");
        }
        Ok(())
    }
}

fn run(r: Rules) -> CheckResult {
    check_safety(&OwnedWriter { r })
}

/// `ALL` with the rules `f` turns off.
fn off(f: fn(&mut Rules)) -> Rules {
    let mut r = ALL;
    f(&mut r);
    r
}

pub fn cases() -> Vec<Case> {
    let case = |name, expect, run| Case {
        name,
        spec: "OwnedWriter",
        source_file: file!(),
        expect,
        nightly: false,
        run,
    };
    vec![
        case("owned_writer/MC_owned_writer", None, || run(ALL)),
        // the writer's batch on two nodes, then a claim they promise (Core's takeover before
        // `Refused::Written`)
        case(
            "owned_writer/MC_owned_writer_claimed",
            Some("WriterStreamUnclaimed"),
            || run(off(|r| r.refuse_written = false)),
        ),
        // a node looks, the writer's batch is stored there and on another and acknowledged,
        // then the node records the promise
        case(
            "owned_writer/MC_owned_writer_look_first",
            Some("WriterStreamUnclaimed"),
            || run(off(|r| r.look_after = false)),
        ),
        // claim 1 refused by two nodes holding the batch, its fence raised there; claim 2's
        // promises taken
        case(
            "owned_writer/MC_owned_writer_by_fence",
            Some("WriterStreamUnclaimed"),
            || run(off(|r| r.by_log = false)),
        ),
    ]
}
