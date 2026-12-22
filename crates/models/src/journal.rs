//! An agent's journal of tool calls over an owned stream: replicas of one
//! agent each claim the session's stream and step through its tool calls, and each step's
//! result is recorded once. Modelled before it is built (AGENTS.md, Formal verification 5):
//! the code is the SDKs' `Journal` (`clients/typescript/index.js`, `clients/python/leader0.py`),
//! each action below naming what it is there, and their `model` tests take these steps against
//! the SDK's fake door.
//!
//! The log is the owned stream as `owned_local.rs` (`OwnedLocal`) proves it: entries in order, each
//! acknowledged once and never lost (`NoLostAck`), and an owner refused once a newer claim took
//! over (rule `fence` there). Here it is one sequence and the newest claim's epoch, and the
//! replicas are the gateway's clients (`crates/gateway/src/http.rs`).
//! - `Claim(r)` (`Leader0.journal`'s claim): replica `r` takes the stream at a new epoch, which
//!   fences every older one; it is told the log's length (`next_seq`).
//! - `Replay(r)` (`Journal`'s replay, an owned read): it reads the log: each step recorded,
//!   with its result.
//! - `Step(r)` (`Journal.step`): its next step, if recorded, returns the result recorded; else
//!   it runs the tool (the side effect) and holds the result to append.
//! - `Append(r)` (`Journal.step`'s append, with `Leader0-Expect-Seq`): the result is recorded
//!   at the log's end, or refused: fenced (the replica stops), or the end is not where it
//!   expected (`SeqMismatch`: it replays, and steps again). Its answer may be lost: the
//!   gateway's owner unusable after it (the replica claims again, `Reclaim`), or the answer
//!   cut on its way back with the claim still good (the step fails with no status: an owned
//!   append is sent again only after 429, and the caller steps again on the same journal).
//!
//! Invariants: `RecordedOnce` (no step's result is in the log twice) and `FencedZombie` (no
//! result is recorded by a replica after a newer claim: a zombie's side effect is never
//! recorded as done; it may have run, and the live replica runs the step itself).
//!
//! Its rules, a switch each:
//! - `replay`: a replica reads the log after its claim and before its steps (off: it knows the
//!   log's length from its claim, not which steps are in it, and runs a recorded step again).
//! - `fence`: an append of an older claim than the newest is refused (the platform's: owned
//!   streams; off, as a broker without epochs).
//! - `expect_seq`: an append is recorded only at the end the replica expects.
//!
//! What the model says: each rule is needed. `replay` off and `expect_seq` off each fail
//! `RecordedOnce`: a step stored with its answer cut, and stepped again on the same claim,
//! runs its tool again, and only the expected end turns that second append into
//! `SeqMismatch`, then a replay that finds the step recorded (`MC_journal_no_expect`; the
//! first model lost an answer only with the claim). `fence` off fails
//! `FencedZombie` (and still keeps `RecordedOnce`, by the expected end).

use crate::checker::{Case, CheckResult, Model, check_safety};

/// Replicas of the agent.
const REPLICAS: usize = 2;
/// Its steps, in order.
const STEPS: u8 = 2;
/// Claims at most (a first each, and one after a lost answer).
const CLAIMS: u8 = 3;
/// Entries the log holds at most: room for a step recorded twice.
const LEN: usize = 3;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct Replica {
    /// Its claim's epoch (0: none yet).
    epoch: u8,
    /// The log's end as it knows it, and the steps it knows recorded (a bit each).
    known_len: u8,
    known: u8,
    replayed: bool,
    /// Its next step, and the step whose tool ran and whose result is to be appended (0:
    /// none; else the step + 1).
    pc: u8,
    pending: u8,
    /// Fenced: it stops. Or an answer was lost: it claims again.
    dead: bool,
    reclaim: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct State {
    /// Each entry's step + 1.
    log: [u8; LEN],
    len: u8,
    /// The newest claim's epoch, and how many claims were made.
    fence: u8,
    claims: u8,
    replicas: [Replica; REPLICAS],
    recorded_twice: bool,
    zombie_recorded: bool,
}

struct Journal {
    replay: bool,
    fence: bool,
    expect_seq: bool,
    /// `FencedZombie` is asked (with no epochs, as a broker without owned streams, there is no
    /// zombie to tell apart, and only `RecordedOnce` is).
    zombies: bool,
}

impl Model for Journal {
    type State = State;

    fn init(&self) -> Vec<State> {
        vec![State::default()]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        for r in 0..REPLICAS {
            let rp = s.replicas[r];
            if rp.dead {
                continue;
            }
            let fenced = self.fence && rp.epoch < s.fence;
            // Claim(r)
            if (rp.epoch == 0 || rp.reclaim) && s.claims < CLAIMS {
                let mut ns = *s;
                ns.claims += 1;
                ns.fence = ns.claims;
                ns.replicas[r] = Replica {
                    epoch: ns.claims,
                    known_len: s.len,
                    pc: rp.pc,
                    ..Default::default()
                };
                out.push(ns);
            }
            if rp.epoch == 0 || rp.reclaim {
                continue;
            }
            // Replay(r): an owned read, refused to a fenced claim
            if !rp.replayed {
                let mut ns = *s;
                let w = &mut ns.replicas[r];
                if fenced {
                    w.dead = true;
                } else {
                    w.replayed = true;
                    if self.replay {
                        w.known_len = s.len;
                        w.known = (0..s.len as usize).fold(0, |k, i| k | 1 << (s.log[i] - 1));
                    }
                }
                out.push(ns);
                continue;
            }
            // Step(r)
            if rp.pending == 0 && rp.pc < STEPS {
                let mut ns = *s;
                let w = &mut ns.replicas[r];
                if rp.known & (1 << rp.pc) != 0 {
                    w.pc += 1;
                } else {
                    w.pending = rp.pc + 1;
                }
                out.push(ns);
            }
            // Append(r)
            if rp.pending != 0 {
                if fenced {
                    let mut ns = *s;
                    ns.replicas[r].dead = true;
                    out.push(ns);
                    continue;
                }
                if self.expect_seq && rp.known_len != s.len {
                    let mut ns = *s;
                    let w = &mut ns.replicas[r];
                    (w.pending, w.replayed) = (0, false);
                    out.push(ns);
                    continue;
                }
                if (s.len as usize) < LEN {
                    let mut ns = *s;
                    ns.recorded_twice |= s.log[..s.len as usize].contains(&rp.pending);
                    ns.zombie_recorded |= rp.epoch < s.fence;
                    ns.log[s.len as usize] = rp.pending;
                    ns.len += 1;
                    // its answer; or none, and the gateway's owner unusable (`Reclaim`: a claim
                    // again); or none, lost on the way back with the claim still good (the step
                    // fails with no status, and the caller steps again on the same journal)
                    let (mut lost, mut cut) = (ns, ns);
                    let w = &mut ns.replicas[r];
                    w.known |= 1 << (rp.pending - 1);
                    (w.known_len, w.pc, w.pending) = (ns.len, rp.pc + 1, 0);
                    out.push(ns);
                    let w = &mut lost.replicas[r];
                    (w.pending, w.replayed, w.reclaim) = (0, false, true);
                    out.push(lost);
                    cut.replicas[r].pending = 0;
                    out.push(cut);
                }
            }
        }
    }

    fn check_inv(&self, s: &State, _has_next: bool) -> Result<(), &'static str> {
        if s.recorded_twice {
            return Err("RecordedOnce");
        }
        if self.zombies && s.zombie_recorded {
            return Err("FencedZombie");
        }
        Ok(())
    }
}

fn run(replay: bool, fence: bool, expect_seq: bool) -> CheckResult {
    check_safety(&Journal {
        replay,
        fence,
        expect_seq,
        zombies: true,
    })
}

pub fn cases() -> Vec<Case> {
    let case = |name, expect, run| Case {
        name,
        spec: "Journal",
        source_file: file!(),
        expect,
        nightly: false,
        run,
    };
    vec![
        case("journal/MC_journal", None, || run(true, true, true)),
        // a replica whose answer was lost claims again and, not reading the log, runs the
        // step it recorded and records it at the end its claim told it
        case("journal/MC_journal_no_replay", Some("RecordedOnce"), || {
            run(false, true, true)
        }),
        // with no epochs, a zombie that read the log before the newer claim records its
        // result at the end it expected, before the live replica does
        case("journal/MC_journal_no_fence", Some("FencedZombie"), || {
            run(true, false, true)
        }),
        // and with no expected end either, both replicas record the step
        case(
            "journal/MC_journal_no_fence_no_expect",
            Some("RecordedOnce"),
            || {
                check_safety(&Journal {
                    replay: true,
                    fence: false,
                    expect_seq: false,
                    zombies: false,
                })
            },
        ),
        // an append stored and its answer lost on the way, the claim kept: the caller steps
        // again, the tool runs again, and with no expected end its result is recorded twice
        case("journal/MC_journal_no_expect", Some("RecordedOnce"), || {
            run(true, true, false)
        }),
    ]
}
