//! MCP tasks (the `io.modelcontextprotocol/tasks` extension of the 2026-07-28 revision) kept
//! in owned streams, modelled before they are built (AGENTS.md, Formal verification 5). The
//! code is `crates/agents/src/tasks.rs` and `mcp.rs`; each action names the function it is.
//!
//! A task is one owned stream of status records: `working`, `input_required`, and one of the
//! terminal ones, `completed`, `failed` and `cancelled`. Its status is its last record. The
//! owned protocol (`owned_local.rs`, `OwnedLocal`) is taken as given: a claim takes a new epoch,
//! the stream's fence, and reads the log as it stands; an append from an epoch below the fence
//! is refused.
//!
//! Actions:
//! - `Create`: `tools/call` of a tool the gateway runs as a task (`Http::task_create`): it
//!   claims the task's stream (epoch 1), appends `working`, and answers the client with the
//!   task's id. The driver (driver 0) then runs the tool.
//! - `Input(d)`, `Resume(d)`: a driver appends `input_required`, and `working` again once the
//!   client's `tasks/update` comes (no tool of the gateway asks for input today; the record is
//!   the spec's, and the rules hold for it).
//! - `Finish(d)`: the driver appends `completed` or `failed` with the tool's answer
//!   (`tasks::drive`'s end). Acknowledged: the gateway stored that result.
//! - `Crash(d)`: the driver's gateway dies mid-task.
//! - `Redrive(d)`: `tasks/get` on any gateway finds a task its driver's deadline has passed
//!   without a terminal record (`Task::redrive`, then `Task::after_claim`): it claims the stream, reads it, and drives
//!   the tool again (only tools that may run twice are tasks). The deadline is not modelled:
//!   a re-drive may come at any time, a live but slow driver's too.
//! - `Cancel`: `tasks/cancel` (`Http::task_cancel`): it claims the stream, reads it, and
//!   appends `cancelled` if the task has not ended (`Task::after_claim`).
//! - `Get`: `tasks/get` (`Http::task_get`): the client reads the task's status.
//!
//! Invariants:
//! - `OneTerminal`: a task's log holds at most one terminal record, and nothing after it: its
//!   status, once ended, never changes (the spec: "once reached, the task's state does not
//!   change"). Cancel racing completion ends one way.
//! - `ResultKept`: a result a driver stored is the task's end (a cancel or a re-drive after it
//!   leaves it as it is).
//! - `KnownOnceCreated`: a task the client was told of is found by `tasks/get` (the spec: the
//!   task is durable before `CreateTaskResult` is sent).
//! - `Driven`: a task that has not ended has a driver holding its newest claim (running, or
//!   gone with it): a claim that fences the driver takes the task over, or ends it.
//!
//! Its rules, a switch each, each off fails:
//! - `fence`: an append from an epoch below the stream's fence is refused (off: a driver
//!   cancelled meanwhile appends its result after `cancelled`; `OneTerminal`).
//! - `cancel_reads`: a cancel appends `cancelled` only to a task that has not ended (off:
//!   `cancelled` after `completed`; `OneTerminal`, and `ResultKept` with it).
//! - `redrive_claims`: a re-drive claims a new epoch before it drives (off: the old driver and
//!   the new one both store a result; `OneTerminal`).
//! - `redrive_reads`: a re-drive reads the log and drives no task that has ended (off:
//!   `working` after a terminal record; `OneTerminal`).
//! - `durable_create`: the client is told of the task once its first record is stored (off:
//!   told first, and a `tasks/get` before the record finds nothing; `KnownOnceCreated`).
//! - `redrive_takes_over`: a re-drive that claimed a task that has not ended drives it, though
//!   it finds another's re-drive since its decision (off: it leaves it as it stands, having
//!   fenced that driver, whose result is refused; two pollers past the deadline kill each
//!   other's runs; `Driven`).
//!
//! Not modelled: the TTL (an ended task is read as it is until its stream is deleted; one
//! past its TTL that has not ended is ended `failed` by `tasks/get`, a cancel by the gateway),
//! and the tool's own work (each tool that is a task is checked as a door request elsewhere).

use crate::checker::{Case, CheckResult, Model, check_safety};

/// Records a log holds at most, and drivers (the first and its re-drives).
const LOG: usize = 6;
const DRIVERS: usize = 3;

const WORKING: u8 = 1;
const INPUT: u8 = 2;
const COMPLETED: u8 = 3;
const FAILED: u8 = 4;
const CANCELLED: u8 = 5;

fn terminal(r: u8) -> bool {
    r >= COMPLETED
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct Driver {
    /// 0 not started, 1 driving, 2 done (stored its end, or found the task ended), 3 gone
    /// (crashed, or its append refused).
    phase: u8,
    epoch: u8,
    /// `Input` and `Resume` it took (one each at most: the bound).
    asked: bool,
    resumed: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct State {
    log: [u8; LOG],
    len: u8,
    fence: u8,
    /// Epochs claimed so far.
    epochs: u8,
    drivers: [Driver; DRIVERS],
    /// The client was told the task's id; the first record is still to be appended (rule
    /// `durable_create` off).
    told: bool,
    pending_first: bool,
    /// 0 not asked, 1 done.
    cancelled: u8,
    /// The end a driver stored, if one did.
    stored: u8,
    /// A `tasks/get` found no task the client was told of.
    unknown: bool,
}

#[derive(Clone, Copy)]
struct Rules {
    fence: bool,
    cancel_reads: bool,
    redrive_claims: bool,
    redrive_reads: bool,
    durable_create: bool,
    redrive_takes_over: bool,
}

const ALL: Rules = Rules {
    fence: true,
    cancel_reads: true,
    redrive_claims: true,
    redrive_reads: true,
    durable_create: true,
    redrive_takes_over: true,
};

struct Tasks {
    r: Rules,
}

impl Tasks {
    /// An append of `rec` from `epoch`: refused below the fence (rule `fence`) or past the
    /// bound. False if not taken.
    fn append(&self, s: &mut State, epoch: u8, rec: u8) -> bool {
        if (self.r.fence && epoch < s.fence) || s.len as usize == LOG {
            return false;
        }
        s.log[s.len as usize] = rec;
        s.len += 1;
        true
    }

    fn last(s: &State) -> u8 {
        if s.len == 0 {
            0
        } else {
            s.log[s.len as usize - 1]
        }
    }

    fn ended(s: &State) -> bool {
        s.log[..s.len as usize].iter().any(|&r| terminal(r))
    }

    /// A claim: a new epoch, the fence.
    fn claim(s: &mut State) -> u8 {
        s.epochs += 1;
        s.fence = s.epochs;
        s.epochs
    }
}

impl Model for Tasks {
    type State = State;

    fn init(&self) -> Vec<State> {
        vec![State::default()]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        // Create: driver 0 claims epoch 1 and appends `working`; the client is told
        if s.epochs == 0 {
            let mut ns = *s;
            let e = Self::claim(&mut ns);
            ns.drivers[0] = Driver {
                phase: 1,
                epoch: e,
                ..Driver::default()
            };
            ns.told = true;
            if self.r.durable_create {
                self.append(&mut ns, e, WORKING);
            } else {
                ns.pending_first = true;
            }
            out.push(ns);
        }
        // the first record, after the client was told (rule `durable_create` off)
        if s.pending_first && s.drivers[0].phase == 1 {
            let mut ns = *s;
            ns.pending_first = false;
            if !self.append(&mut ns, s.drivers[0].epoch, WORKING) {
                ns.drivers[0].phase = 3;
            }
            out.push(ns);
        }
        for d in 0..DRIVERS {
            let dv = s.drivers[d];
            if dv.phase == 1 && !(d == 0 && s.pending_first) {
                // Input, Resume
                if !dv.asked && Self::last(s) == WORKING {
                    let mut ns = *s;
                    ns.drivers[d].asked = true;
                    if !self.append(&mut ns, dv.epoch, INPUT) {
                        ns.drivers[d].phase = 3;
                    }
                    out.push(ns);
                }
                if !dv.resumed && Self::last(s) == INPUT {
                    let mut ns = *s;
                    ns.drivers[d].resumed = true;
                    if !self.append(&mut ns, dv.epoch, WORKING) {
                        ns.drivers[d].phase = 3;
                    }
                    out.push(ns);
                }
                // Finish
                for end in [COMPLETED, FAILED] {
                    let mut ns = *s;
                    if self.append(&mut ns, dv.epoch, end) {
                        ns.drivers[d].phase = 2;
                        ns.stored = end;
                    } else {
                        ns.drivers[d].phase = 3;
                    }
                    out.push(ns);
                }
                // Crash
                let mut ns = *s;
                ns.drivers[d].phase = 3;
                out.push(ns);
            }
            // Redrive: a later driver, once the task is created
            if d > 0 && dv.phase == 0 && s.drivers[d - 1].phase != 0 && s.len > 0 {
                let mut ns = *s;
                let e = if self.r.redrive_claims {
                    Self::claim(&mut ns)
                } else {
                    s.fence
                };
                if self.r.redrive_reads && Self::ended(s) {
                    ns.drivers[d] = Driver {
                        phase: 2,
                        epoch: e,
                        ..Driver::default()
                    };
                } else {
                    ns.drivers[d] = Driver {
                        phase: 1,
                        epoch: e,
                        ..Driver::default()
                    };
                    if !self.append(&mut ns, e, WORKING) {
                        ns.drivers[d].phase = 3;
                    }
                }
                out.push(ns);
                // (rule `redrive_takes_over` off: it claimed, found another's re-drive since its
                // decision, and leaves the task as it stands, driving nothing)
                if !self.r.redrive_takes_over && !Self::ended(s) {
                    let mut ns = *s;
                    let e = Self::claim(&mut ns);
                    ns.drivers[d] = Driver {
                        phase: 2,
                        epoch: e,
                        ..Driver::default()
                    };
                    out.push(ns);
                }
            }
        }
        // Cancel: claim, read, append `cancelled` unless ended (rule `cancel_reads`)
        // (not at the log's bound, where its record would be refused: the bound is the model's)
        if s.cancelled == 0 && s.told && (s.len as usize) < LOG {
            let mut ns = *s;
            let e = Self::claim(&mut ns);
            ns.cancelled = 1;
            if !(self.r.cancel_reads && Self::ended(s)) {
                self.append(&mut ns, e, CANCELLED);
            }
            out.push(ns);
        }
        // Get: a task the client was told of is found
        if s.told && s.len == 0 && !s.unknown {
            let mut ns = *s;
            ns.unknown = true;
            out.push(ns);
        }
    }

    fn check_inv(&self, s: &State, _has_next: bool) -> Result<(), &'static str> {
        let log = &s.log[..s.len as usize];
        if let Some(i) = log.iter().position(|&r| terminal(r))
            && i + 1 != log.len()
        {
            return Err("OneTerminal");
        }
        if s.stored != 0 && Self::last(s) != s.stored {
            return Err("ResultKept");
        }
        if s.unknown {
            return Err("KnownOnceCreated");
        }
        let held = |d: &Driver| d.epoch == s.fence && d.phase != 2;
        if !Self::ended(s) && !s.drivers.iter().any(held) {
            return Err("Driven");
        }
        Ok(())
    }
}

fn run(r: Rules) -> CheckResult {
    check_safety(&Tasks { r })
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
        spec: "Tasks",
        source_file: file!(),
        expect,
        nightly: false,
        run,
    };
    vec![
        // a task, its driver and two re-drives, input asked and given, a cancel, crashes
        case("tasks/MC_tasks", None, || run(ALL)),
        // the driver, cancelled meanwhile, appends `completed` after `cancelled`
        case("tasks/MC_tasks_no_fence", Some("OneTerminal"), || {
            run(off(|r| r.fence = false))
        }),
        // a cancel after `completed` appends `cancelled`
        case("tasks/MC_tasks_blind_cancel", Some("OneTerminal"), || {
            run(off(|r| r.cancel_reads = false))
        }),
        // a re-drive at the old driver's epoch: both store a result
        case(
            "tasks/MC_tasks_redrive_unclaimed",
            Some("OneTerminal"),
            || run(off(|r| r.redrive_claims = false)),
        ),
        // a re-drive of an ended task appends `working`
        case("tasks/MC_tasks_redrive_blind", Some("OneTerminal"), || {
            run(off(|r| r.redrive_reads = false))
        }),
        // the client told of the task before its first record, and a get in between
        case(
            "tasks/MC_tasks_told_early",
            Some("KnownOnceCreated"),
            || run(off(|r| r.durable_create = false)),
        ),
        // a re-drive claims, finds another's re-drive, and leaves the task as it stands
        case("tasks/MC_tasks_redrive_stands", Some("Driven"), || {
            run(off(|r| r.redrive_takes_over = false))
        }),
    ]
}

#[cfg(test)]
mod tests {
    /// Why: `leader0-models pr` runs the cases, `cargo test` (what mutants run) did not, so a
    /// mutant of `next` that changes what a config finds, or the states it reaches, fails here.
    #[test]
    fn the_tasks_cases_find_what_they_expect() {
        assert_eq!(super::cases().len(), 7);
        for c in super::cases() {
            let r = (c.run)();
            assert_eq!(r.violated, c.expect, "{}", c.name);
            if c.name == "tasks/MC_tasks" {
                assert_eq!(r.distinct, 1250, "{}: the states it reaches", c.name);
            }
        }
    }
}
