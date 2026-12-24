//! Where a reader that starts at a time starts in a writer log (`Client::cursor_at` and its
//! `start_at` in `clients/rust/src/lib.rs`, `startAt` in `clients/go/client.go` and
//! `clients/typescript/src/consumer.ts`, `start_at` in the Python SDK's `mesh.py` and the C
//! SDK's `client.c`, the gateway's frames door that answers with it), against what the stream's
//! nodes hold (`Control::CursorAt` in `crates/node/src/node/rpc.rs`, `Store::cursor_at`).
//!
//! A producer sends a log's batches in order, several in flight: a node may hold a later one and
//! lack one before it (it was down), and take that one late, by repair, or never. Each node
//! notes when it logged a batch; here only whether that was before the time `T` the reader asks
//! for. A batch is acknowledged once `COPIES` nodes hold it. Retention takes the log's first
//! batch everywhere: a node that held it knows it is gone, one that never did (new to the stream
//! since) takes it for a gap that never fills. Asked for `T`, a node answers the lowest sequence it logged at or after
//! it, else one past the last it holds, and, if it lacks the one just below that, the first
//! it lacks (a gap that ends before it, it does not name); a node that has nothing of the log
//! does not name it.
//!
//! Invariants, checked in every state after `T` against every read the rules allow (every set of
//! nodes it may ask):
//! - `SkipsNone`: every acknowledged batch before the start was sent before `T`.
//! - `StartsAtTime`: every batch acknowledged before `T` is before the start (nothing older is
//!   read), if each node asked logged the batches it had before `T` in order: one that lacks a
//!   batch before them, or took it after `T`, vouches for less, and a few older ones are read.
//! - `Readable`: the start is not the batch retention took, which every node asked lacks for
//!   good: the reader would wait there for ever.
//!
//! Its rules, a switch each (`start_at` is the last three):
//! - `quorum`: a read asks `n - COPIES + 1` nodes, which meet every `COPIES` that acknowledged a
//!   batch (as `EndCoversAcked`). Off: one node: `StartsAtTime`.
//! - `furthest`: the start is the furthest a node vouches for: every batch up to there was sent
//!   before `T`. Off: the least: `StartsAtTime`.
//! - `gaps`: a node vouches for no more than the first sequence it names as lacking. Off: for
//!   its position, past a batch it lacks that was sent after `T`: `SkipsNone`.
//! - `held`: the start is no less than the least position a node answers: an acknowledged batch
//!   logged after `T` alone is at or past the position of the node asked that holds it. Off:
//!   `Readable`.
//!
//! Limitation: the nodes' clocks agree on `T`, and a batch sent before it that every node logged
//! after it may be skipped, if a node logged a later one of its log before `T`.

use crate::checker::{Case, CheckResult, Model, check_safety};

const COPIES: usize = 2;
const BATCHES: usize = 3;
const NODES: usize = 4;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Copy {
    Lacks,
    Before,
    After,
    /// Held, then taken by retention.
    Gone,
}

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
struct State {
    /// Whether the time the reader asks for has passed.
    passed: bool,
    sent: usize,
    /// How many of them before the time.
    sent_before: usize,
    copies: [[Copy; BATCHES]; NODES],
    acked: [bool; BATCHES],
    acked_before: [bool; BATCHES],
    /// The first batch is taken by retention.
    trimmed: bool,
}

struct Start {
    nodes: usize,
    quorum: bool,
    furthest: bool,
    gaps: bool,
    held: bool,
}

/// What a node says of the log: its position, and, if it lacks the one just before it, the first
/// that it lacks.
type Answer = (usize, Option<usize>);

impl Start {
    /// Node n's answer (`Store::cursor_at` and the gaps named with it).
    fn answer(s: &State, n: usize) -> Option<Answer> {
        let log = &s.copies[n];
        let past = log.iter().rposition(|c| *c != Copy::Lacks)? + 1;
        let at = (log.iter().position(|c| *c == Copy::After)).unwrap_or(past);
        let gap = log[..at].iter().position(|c| *c == Copy::Lacks);
        let lacks = |i: usize| log[i] == Copy::Lacks;
        Some((at, gap.filter(|_| lacks(at - 1))))
    }

    /// The start of a read that asked `asked` (`start_at`); `None`: no node named the log, which
    /// is read from its start.
    fn start(&self, s: &State, asked: &[usize]) -> Option<usize> {
        let said: Vec<Answer> = asked.iter().filter_map(|&n| Self::answer(s, n)).collect();
        let vouched = (said.iter()).map(|&(at, gap)| gap.filter(|_| self.gaps).unwrap_or(at));
        let start = match self.furthest {
            true => vouched.max(),
            false => vouched.min(),
        };
        let least = said.iter().map(|a| a.0).min();
        start.map(|x| x.max(least.filter(|_| self.held).unwrap_or(0)))
    }
}

impl Model for Start {
    type State = State;

    fn init(&self) -> Vec<State> {
        vec![State {
            passed: false,
            sent: 0,
            sent_before: 0,
            copies: [[Copy::Lacks; BATCHES]; NODES],
            acked: [false; BATCHES],
            acked_before: [false; BATCHES],
            trimmed: false,
        }]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        let mut step = |f: &dyn Fn(&mut State)| {
            let mut ns = s.clone();
            f(&mut ns);
            out.push(ns);
        };
        if !s.passed {
            step(&|x| x.passed = true);
        }
        if s.sent < BATCHES {
            step(&|x| {
                x.sent += 1;
                x.sent_before += !x.passed as usize;
            });
        }
        for i in 0..s.sent {
            // Copy(i, n): an append, replication, or a repair pass; nobody has a batch
            // retention took to copy it from
            if i > 0 || !s.trimmed {
                for n in (0..self.nodes).filter(|&n| s.copies[n][i] == Copy::Lacks) {
                    let c = if s.passed { Copy::After } else { Copy::Before };
                    step(&|x| x.copies[n][i] = c);
                }
            }
            // Ack(i): on COPIES nodes
            let holds = |n: &usize| !matches!(s.copies[*n][i], Copy::Lacks | Copy::Gone);
            if !s.acked[i] && (0..self.nodes).filter(holds).count() >= COPIES {
                step(&|x| {
                    x.acked[i] = true;
                    x.acked_before[i] = !x.passed;
                });
            }
        }
        // Trim: retention takes the first batch, older than `T` everywhere
        let old = |n: usize| s.copies[n][0] != Copy::After;
        if s.acked[0] && !s.trimmed && (0..self.nodes).all(old) {
            step(&|x| {
                x.trimmed = true;
                for log in &mut x.copies {
                    if log[0] == Copy::Before {
                        log[0] = Copy::Gone;
                    }
                }
            });
        }
        // Replace(n): a node that holds nothing but the batch that is gone, replaced by a new one
        let bare = |n: &usize| {
            let log = &s.copies[*n];
            log[0] == Copy::Gone && log[1..].iter().all(|c| *c == Copy::Lacks)
        };
        for n in (0..self.nodes).filter(bare) {
            step(&|x| x.copies[n][0] = Copy::Lacks);
        }
    }

    fn check_inv(&self, s: &State, _has_next: bool) -> Result<(), &'static str> {
        if !s.passed {
            return Ok(());
        }
        let need = match self.quorum {
            true => self.nodes - COPIES + 1,
            false => 1,
        };
        for set in 0u32..1 << self.nodes {
            let asked: Vec<usize> = (0..self.nodes).filter(|n| set >> n & 1 == 1).collect();
            if asked.len() != need {
                continue;
            }
            let start = self.start(s, &asked);
            let at = start.unwrap_or(0);
            // (one retention took is read by no one)
            let taken = |i: usize| i == 0 && s.trimmed;
            if (s.sent_before..at).any(|i| s.acked[i]) {
                return Err("SkipsNone");
            }
            let had = |c: &Copy| matches!(c, Copy::Before | Copy::Gone);
            let in_order = |&n: &usize| {
                let past = s.copies[n].iter().rposition(had).map_or(0, |i| i + 1);
                s.copies[n][..past].iter().all(had)
            };
            let whole = asked.iter().all(in_order);
            let older = |i: usize| s.acked_before[i] && !taken(i);
            if whole && (at..BATCHES).any(older) {
                return Err("StartsAtTime");
            }
            let gone = |&n: &usize| s.copies[n][0] == Copy::Gone;
            if start == Some(0) && s.trimmed && !asked.iter().any(gone) {
                return Err("Readable");
            }
        }
        Ok(())
    }
}

fn run(nodes: usize, off: &str) -> CheckResult {
    check_safety(&Start {
        nodes,
        quorum: off != "quorum",
        furthest: off != "furthest",
        gaps: off != "gaps",
        held: off != "held",
    })
}

pub fn cases() -> Vec<Case> {
    let case = |name, expect, nightly, run| Case {
        name,
        spec: "StartTime",
        source_file: file!(),
        expect,
        nightly,
        run,
    };
    vec![
        case("start_time/MC_start", None, false, || run(3, "")),
        case("start_time/MC_start_4", None, true, || run(4, "")),
        // the client before the fix: one node's answer
        case(
            "start_time/MC_start_one_node",
            Some("StartsAtTime"),
            false,
            || run(3, "quorum"),
        ),
        case(
            "start_time/MC_start_least",
            Some("StartsAtTime"),
            false,
            || run(3, "furthest"),
        ),
        case(
            "start_time/MC_start_no_gaps",
            Some("SkipsNone"),
            false,
            || run(3, "gaps"),
        ),
        case("start_time/MC_start_gone", Some("Readable"), false, || {
            run(3, "held")
        }),
    ]
}
