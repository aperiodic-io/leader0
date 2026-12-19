//! `OwnedGroup`: the group commit of a node's owned-stream copies across streams
//! (`crates/node/src/owned.rs`, `Copies::drive` and `Copies::group`): requests of several
//! streams that wait for the copies' write lock join one redb write transaction, and one
//! durable commit (`Db::durable`, one fsync) covers them all. Before it every request took the
//! lock, its own transaction and its own fsync, so a node's owned appends queued behind each
//! other's fsyncs, one stream after another.
//!
//! Actions, and the code each is:
//! - `Arrive(req)`: a request that must write, or might, waits for the lock
//!   (`Copies::drive` with `wait`; it queues its job in `Copies::queue`).
//! - `Open`: a waiting request takes the lock (`Copies::writes`) and leads a group.
//! - `Join(j)`: the leader takes a queued job into its transaction (`Copies::group`): it
//!   reads the stream's copy through the transaction, runs the engine
//!   (`Replica::step`), and inserts a `Persist`'s record; a request that writes nothing runs
//!   its `Keep` there and then, as `drive` always did.
//! - `Commit` / `CommitFail`: the one durable commit of the group (`Db::durable`), or its
//!   failure (the node is fenced, `Db::fence_now`).
//! - `Reply(j)`: the job's result is handed back and its reply released (`Action::Reply` in
//!   `LocalNode::execute_replica`).
//!
//! The value of a stream's copy is its checkpoint (`Copy::ckpt`): retention is told it
//! (`Action::Keep`, `Store::keep`) and trims below it, so a checkpoint told before it is
//! durable loses the log a crash then recovers to.
//!
//! Invariants:
//! - `ReplyDurable`: no reply states a copy that is not on disk (a crash then forgets what an
//!   owner counted: Ack means durable).
//! - `KeepDurable`: retention is told no checkpoint that is not on disk.
//! - `FailedFences`: a job of a group whose commit failed releases no reply.
//!
//! Rules, each with a config that turns it off and must fail:
//! - `reply_after_commit` (`MC_owned_group_reply_first`, `ReplyDurable`): a job's result is
//!   handed back only after the group's commit; off, a writing job replies once its record is
//!   in the transaction.
//! - `one_per_stream` (`MC_owned_group_two_of_a_stream`, `KeepDurable`): a group takes one job
//!   of a stream (`Copies::group` leaves a second for the next group); off, a second job reads
//!   the first's record through the transaction, undurable, and tells retention its checkpoint.
//! - `fail_all` (`MC_owned_group_failed_released`, `FailedFences`): a failed commit fails every
//!   job of the group; off, only the leader's.

use crate::checker::{Case, CheckResult, Model, check_safety};

const STREAMS: usize = 2;
const SLOTS: usize = 3;
const MAX_REQS: u8 = 3;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Kind {
    /// Raises the stream's checkpoint to this (a `Persist` when it grows).
    Write(u8),
    /// Writes nothing: tells retention the checkpoint it read and answers it.
    Look,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct Req {
    stream: u8,
    kind: Kind,
}

const REQS: &[Req] = &[
    Req {
        stream: 0,
        kind: Kind::Write(1),
    },
    Req {
        stream: 0,
        kind: Kind::Write(2),
    },
    Req {
        stream: 0,
        kind: Kind::Look,
    },
    Req {
        stream: 1,
        kind: Kind::Write(1),
    },
];

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Phase {
    Queued,
    /// In the open group: `writes` is whether it inserted a record.
    InGroup {
        writes: bool,
    },
    Ready,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct Job {
    req: Req,
    phase: Phase,
    answer: u8,
    /// Its group's commit failed.
    failed: bool,
    /// The job that opened the group.
    leader: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct State {
    disk: [u8; STREAMS],
    /// The open group's transaction: each stream's staged checkpoint.
    tx: [Option<u8>; STREAMS],
    open: bool,
    jobs: [Option<Job>; SLOTS],
    issued: u8,
    fenced: bool,
    reply_undurable: bool,
    keep_undurable: bool,
    failed_reply: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct Rules {
    reply_after_commit: bool,
    one_per_stream: bool,
    fail_all: bool,
}

const ALL: Rules = Rules {
    reply_after_commit: true,
    one_per_stream: true,
    fail_all: true,
};

struct OwnedGroup {
    r: Rules,
}

impl OwnedGroup {
    /// `Copies::group`'s look at a stream's copy: through the transaction.
    fn view(s: &State, stream: usize) -> u8 {
        s.tx[stream].unwrap_or(s.disk[stream])
    }

    fn keep(t: &mut State, stream: usize, ckpt: u8) {
        if ckpt > t.disk[stream] {
            t.keep_undurable = true;
        }
    }
}

impl Model for OwnedGroup {
    type State = State;

    fn init(&self) -> Vec<State> {
        vec![State::default()]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        // `Arrive(req)`: a request waits for the lock (none once the node is fenced).
        if !s.fenced
            && s.issued < MAX_REQS
            && let Some(slot) = s.jobs.iter().position(Option::is_none)
        {
            for &req in REQS {
                let mut t = *s;
                t.issued += 1;
                t.jobs[slot] = Some(Job {
                    req,
                    phase: Phase::Queued,
                    answer: 0,
                    failed: false,
                    leader: false,
                });
                out.push(t);
            }
        }
        // `Open`: a queued request takes the lock and leads a group; it joins first.
        if !s.open && !s.fenced {
            for (i, j) in s.jobs.iter().enumerate() {
                if let Some(j) = j.filter(|j| j.phase == Phase::Queued) {
                    let mut t = *s;
                    t.open = true;
                    t.jobs[i] = Some(Job { leader: true, ..j });
                    out.push(t);
                }
            }
        }
        // `Join(j)`: the leader takes a queued job into the transaction (the leader's own
        // first: a group is never open without it).
        let leader_waits = s
            .jobs
            .iter()
            .flatten()
            .any(|j| j.leader && j.phase == Phase::Queued);
        if s.open {
            for (i, j) in s.jobs.iter().enumerate() {
                let Some(j) = j.filter(|j| j.phase == Phase::Queued) else {
                    continue;
                };
                if leader_waits && !j.leader {
                    continue;
                }
                let stream = j.req.stream as usize;
                let same = s.jobs.iter().flatten().any(|o| {
                    o.req.stream == j.req.stream && matches!(o.phase, Phase::InGroup { .. })
                });
                if same && self.r.one_per_stream {
                    continue;
                }
                let mut t = *s;
                let view = OwnedGroup::view(s, stream);
                let job = match j.req.kind {
                    Kind::Write(v) if v > view => {
                        t.tx[stream] = Some(v);
                        let phase = match self.r.reply_after_commit {
                            true => Phase::InGroup { writes: true },
                            false => Phase::Ready,
                        };
                        Job {
                            phase,
                            answer: v,
                            ..j
                        }
                    }
                    // (writes nothing: its `Keep` runs here, in the lock, as `drive`'s did)
                    Kind::Write(_) | Kind::Look => {
                        OwnedGroup::keep(&mut t, stream, view);
                        Job {
                            phase: Phase::InGroup { writes: false },
                            answer: view,
                            ..j
                        }
                    }
                };
                t.jobs[i] = Some(job);
                out.push(t);
            }
        }
        // `Commit` / `CommitFail`: the group's one durable commit, once its leader joined.
        let leader_joined = s
            .jobs
            .iter()
            .flatten()
            .any(|j| j.leader && j.phase != Phase::Queued);
        if s.open && leader_joined {
            let mut t = *s;
            for k in 0..STREAMS {
                if let Some(v) = s.tx[k] {
                    t.disk[k] = v;
                }
            }
            for j in t.jobs.iter_mut().flatten() {
                if let Phase::InGroup { writes } = j.phase {
                    if writes {
                        // (the engine's `Keep` after `Persisted`: durable now)
                        OwnedGroup::keep_after(&mut t.keep_undurable, t.disk, j);
                    }
                    j.phase = Phase::Ready;
                }
                j.leader = false;
            }
            t.tx = [None; STREAMS];
            t.open = false;
            out.push(t);

            let mut t = *s;
            t.fenced = true;
            t.tx = [None; STREAMS];
            t.open = false;
            for slot in t.jobs.iter_mut() {
                if let Some(j) = slot {
                    let joined = matches!(j.phase, Phase::InGroup { .. });
                    let (fails, writes) = match j.phase {
                        Phase::InGroup { writes } => (self.r.fail_all || j.leader, writes),
                        _ => (false, false),
                    };
                    if fails {
                        *slot = None;
                    } else if joined {
                        j.phase = Phase::Ready;
                        j.failed = writes;
                        j.leader = false;
                    } else {
                        j.leader = false;
                    }
                }
            }
            out.push(t);
        }
        // `Reply(j)`: a ready job's answer is released.
        for (i, j) in s.jobs.iter().enumerate() {
            if let Some(j) = j.filter(|j| j.phase == Phase::Ready) {
                let mut t = *s;
                if j.answer > s.disk[j.req.stream as usize] {
                    t.reply_undurable = true;
                }
                if j.failed {
                    t.failed_reply = true;
                }
                t.jobs[i] = None;
                out.push(t);
            }
        }
    }

    fn check_inv(&self, s: &State, _has_next: bool) -> Result<(), &'static str> {
        if s.failed_reply {
            return Err("FailedFences");
        }
        if s.reply_undurable {
            return Err("ReplyDurable");
        }
        if s.keep_undurable {
            return Err("KeepDurable");
        }
        Ok(())
    }
}

impl OwnedGroup {
    fn keep_after(latch: &mut bool, disk: [u8; STREAMS], j: &Job) {
        if j.answer > disk[j.req.stream as usize] {
            *latch = true;
        }
    }
}

fn run(r: Rules) -> CheckResult {
    check_safety(&OwnedGroup { r })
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
config!(cfg_reply_first, reply_after_commit);
config!(cfg_two_of_a_stream, one_per_stream);
config!(cfg_failed_released, fail_all);

pub fn cases() -> Vec<Case> {
    let case = |name, expect, run: fn() -> CheckResult| Case {
        name,
        spec: "OwnedGroup",
        source_file: file!(),
        expect,
        nightly: false,
        run,
    };
    vec![
        case("owned_group/MC_owned_group", None, cfg_all),
        case(
            "owned_group/MC_owned_group_reply_first",
            Some("ReplyDurable"),
            cfg_reply_first,
        ),
        case(
            "owned_group/MC_owned_group_two_of_a_stream",
            Some("KeepDurable"),
            cfg_two_of_a_stream,
        ),
        case(
            "owned_group/MC_owned_group_failed_released",
            Some("FailedFences"),
            cfg_failed_released,
        ),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Why: each rule of the copies' group commit is needed, and the all-rules bound holds.
    #[test]
    fn the_owned_group_model_holds_and_each_rule_is_needed() {
        let expected = [
            ("owned_group/MC_owned_group", 6_020),
            ("owned_group/MC_owned_group_reply_first", 440),
            ("owned_group/MC_owned_group_two_of_a_stream", 667),
            ("owned_group/MC_owned_group_failed_released", 2_166),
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
