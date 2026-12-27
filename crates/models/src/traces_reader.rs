//! `TracesReader` (docs/proposals/one-node-binary.md, "The traces table"): the traces table
//! written by a process beside the gateway, which reads the node as any client does. Modelled
//! before it is built (PR 16, `apps/traces`), as AGENTS.md asks: each rule of the design has a
//! switch, and a config that turns it off must fail. The export model (`export.rs`) holds what
//! the node's exporter does; this one holds only what changes when the writer is a client.
//!
//! One log of `N` spans, each naming a message of its own, two tables (messages and spans) and
//! two writers, either of which may crash. A table is its versions, each one commit: the rows
//! its file holds, and the watermark its `txn` says. A delete takes every span appended so far;
//! the node asked for its floor may not have applied it yet, and then answers that nothing is
//! deleted.
//!
//! The rules, and what each is for:
//! - `create`: a commit is the exclusive create of the next version (`PutMode::Create`), so one
//!   of two writers wins it. Overwrite instead: one commit replaces the other's rows, messages
//!   that committed spans name among them.
//! - `reread`: a writer whose create is refused reads the table again and, if the watermark has
//!   moved, drops its whole batch and reads again (`Exporter::catch_up`). Off: it commits the
//!   same rows one version later.
//! - `messages_first`: the messages of a batch are committed before its spans, and the spans'
//!   watermark is what a restarted writer reads from. Off: a crash between the two leaves spans
//!   whose messages are never written.
//! - `ask_written`: before it writes a batch's files, a writer asks `Floor` for their streams
//!   and leaves out what is deleted. Off: rows the node had said were deleted are written.
//! - `round`: a writer asks `Floor` in turn for the streams with live files, and removes what is
//!   deleted, a commit a table. Off: a file written from a stale answer stays.
//!
//! Invariants. `Once`: no span, and no message, is in two live files. `NoLoss`: every row
//! below its table's watermark, not deleted, is in a live file. `Referenced`: every span in a
//! live file, not deleted, has its message in one. `NoResurrect`: no commit holds a row below
//! the floor that its writer was answered before writing it. `DeletesPropagate`: after a round
//! answered by a node that had applied the delete, and no commit of rows since it asked, no live
//! file holds a deleted row. (That a later round comes at all is not checked: no liveness.)
//!
//! Abstracted: one stream (the floor of each is asked alone), a writer's read of the log as one
//! step (`dedup_read` and `chunked_read` are the consumer's), Parquet and compaction, a bounded
//! number of streams a round asks for, and a writer's memory of the messages it has written
//! (each span here names a message of its own): a message shared by spans, and one another
//! writer's round removed since it was remembered, are for the model test of `apps/traces`.

use crate::checker::{Case, CheckResult, Model, check_safety};

const N: u8 = 2;
const V: usize = 5;
const W: usize = 2;
const MESSAGES: usize = 0;
const SPANS: usize = 1;

fn below(n: u8) -> u8 {
    (1u16 << n) as u8 - 1
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct Table {
    nv: u8,
    files: [u8; V],
    wms: [u8; V],
}

impl Table {
    fn watermark(&self) -> u8 {
        match self.nv {
            0 => 0,
            n => self.wms[n as usize - 1],
        }
    }

    fn live(&self) -> impl Iterator<Item = u8> + '_ {
        self.files[..self.nv as usize].iter().copied()
    }

    fn rows(&self) -> u8 {
        self.live().fold(0, |a, f| a | f)
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
enum Phase {
    /// Not started, or crashed: it reads the tables first.
    #[default]
    Down,
    Idle,
    /// Spans `from..to` read.
    Read,
    /// The floor asked for what was read.
    Asked,
    /// The first of the two commits done.
    Half,
    /// The floor asked for the live files; then, their spans' removed.
    Round,
    RoundHalf,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct Writer {
    phase: Phase,
    /// The rows of the batch it holds, and how far it read for it.
    buf: u8,
    to: u8,
    /// The floor it was answered for the batch.
    floor: u8,
    /// In a round: no commit of rows since it asked.
    clean: bool,
    /// Each table as it last read it: its next version and its watermark.
    ver: [u8; 2],
    wm: [u8; 2],
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct St {
    end: u8,
    /// The delete's floor, 0 before it.
    del: u8,
    deleted: bool,
    /// The node asked has not applied the delete yet.
    behind: bool,
    tables: [Table; 2],
    w: [Writer; W],
    /// A current round, and no commit of rows since.
    rounded: bool,
    crashes: u8,
    /// A commit held a row its writer had been told was deleted.
    resurrected: bool,
}

#[allow(clippy::struct_excessive_bools)]
struct TracesReader {
    /// Not a rule: the check of the full design's progress, `Reached` once the spans'
    /// watermark covers every span (a config that must fail it).
    goal: bool,
    create: bool,
    reread: bool,
    messages_first: bool,
    ask_written: bool,
    round: bool,
}

impl TracesReader {
    const ALL: Self = Self {
        goal: false,
        create: true,
        reread: true,
        messages_first: true,
        ask_written: true,
        round: true,
    };

    /// The answers a node may give now.
    fn answers(s: &St) -> impl Iterator<Item = u8> {
        let stale = (s.deleted && s.behind).then_some(0);
        std::iter::once(s.del).chain(stale)
    }

    fn load(s: &St, w: &mut Writer) {
        for t in [MESSAGES, SPANS] {
            (w.ver[t], w.wm[t]) = (s.tables[t].nv, s.tables[t].watermark());
        }
        w.phase = Phase::Idle;
        (w.buf, w.to, w.floor) = (0, 0, 0);
    }

    /// The order the two tables are committed in.
    fn order(&self) -> [usize; 2] {
        match self.messages_first {
            true => [MESSAGES, SPANS],
            false => [SPANS, MESSAGES],
        }
    }

    /// Writer `i` commits its batch to the table whose turn it is.
    fn commit(&self, s: &St, i: usize, out: &mut Vec<St>) {
        let mut ns = *s;
        let mut w = s.w[i];
        let first = w.phase == Phase::Asked;
        let t = self.order()[usize::from(!first)];
        let v = w.ver[t] as usize;
        if v >= V {
            return;
        }
        // (what that table's watermark has passed is in it already)
        let adds = w.buf & !below(w.wm[t]);
        let refused = self.create && s.tables[t].nv as usize != v;
        if refused {
            let moved = s.tables[t].watermark() != w.wm[t];
            w.ver[t] = s.tables[t].nv;
            if self.reread && moved {
                Self::load(s, &mut w);
            }
        } else {
            if adds != 0 || w.to > w.wm[t] {
                let table = &mut ns.tables[t];
                table.files[v] = adds;
                table.wms[v] = w.to.max(w.wm[t]);
                table.nv = table.nv.max(v as u8 + 1);
                (w.ver[t], w.wm[t]) = (v as u8 + 1, table.wms[v]);
                if adds != 0 {
                    ns.rounded = false;
                    ns.w.iter_mut().for_each(|o| o.clean = false);
                    w.clean = false;
                    ns.resurrected |= adds & below(w.floor) != 0;
                }
            }
            w.phase = if first { Phase::Half } else { Phase::Idle };
        }
        ns.w[i] = w;
        out.push(ns);
    }

    /// Writer `i` removes what its round was answered is deleted from one table, the spans'
    /// first: a commit of the next version, refused if another took it.
    fn sweep(&self, s: &St, i: usize, out: &mut Vec<St>) {
        let mut ns = *s;
        let mut w = s.w[i];
        let t = match w.phase {
            Phase::Round => SPANS,
            _ => MESSAGES,
        };
        let mut done = true;
        let table = &mut ns.tables[t];
        if self.round && table.rows() & below(w.floor) != 0 {
            let v = table.nv as usize;
            if w.ver[t] as usize != v || v >= V {
                // (refused: the table is read again, and the round asks again)
                Self::load(s, &mut w);
                done = false;
            } else {
                let wm = table.watermark();
                table.files.iter_mut().for_each(|f| *f &= !below(w.floor));
                table.wms[v] = wm;
                table.nv += 1;
                w.ver[t] = table.nv;
            }
        }
        if done && w.phase == Phase::Round {
            w.phase = Phase::RoundHalf;
        } else if done {
            ns.rounded |= w.clean && s.deleted && w.floor == s.del;
            w.phase = Phase::Idle;
        }
        ns.w[i] = w;
        out.push(ns);
    }
}

impl Model for TracesReader {
    type State = St;

    fn init(&self) -> Vec<St> {
        let table = Table {
            nv: 0,
            files: [0; V],
            wms: [0; V],
        };
        vec![St {
            end: 0,
            del: 0,
            deleted: false,
            behind: false,
            tables: [table; 2],
            w: [Writer::default(); W],
            rounded: false,
            crashes: 0,
            resurrected: false,
        }]
    }

    fn next(&self, s: &St, out: &mut Vec<St>) {
        if s.end < N {
            out.push(St {
                end: s.end + 1,
                ..*s
            });
        }
        if !s.deleted && s.end > 0 {
            out.push(St {
                del: s.end,
                deleted: true,
                behind: true,
                ..*s
            });
        }
        if s.behind {
            out.push(St {
                behind: false,
                ..*s
            });
        }
        for i in 0..W {
            let w = s.w[i];
            let with = |f: &dyn Fn(&mut Writer)| {
                let mut ns = *s;
                f(&mut ns.w[i]);
                ns
            };
            if s.crashes < 2 && w.phase != Phase::Down {
                let mut ns = with(&|w| *w = Writer::default());
                ns.crashes += 1;
                out.push(ns);
            }
            match w.phase {
                Phase::Down => {
                    let mut ns = *s;
                    Self::load(s, &mut ns.w[i]);
                    out.push(ns);
                }
                Phase::Idle => {
                    let from = w.wm[SPANS];
                    if from < s.end {
                        out.push(with(&|w| {
                            w.phase = Phase::Read;
                            (w.buf, w.to) = (below(s.end) & !below(from), s.end);
                        }));
                    }
                    for floor in Self::answers(s) {
                        if floor > 0 {
                            out.push(with(&|w| {
                                w.phase = Phase::Round;
                                (w.floor, w.clean) = (floor, true);
                            }));
                        }
                    }
                }
                Phase::Read => {
                    for floor in Self::answers(s) {
                        out.push(with(&|w| {
                            w.phase = Phase::Asked;
                            w.floor = floor;
                            if self.ask_written {
                                w.buf &= !below(floor);
                            }
                        }));
                    }
                }
                Phase::Asked | Phase::Half => self.commit(s, i, out),
                Phase::Round | Phase::RoundHalf => self.sweep(s, i, out),
            }
        }
    }

    fn check_inv(&self, s: &St, _has_next: bool) -> Result<(), &'static str> {
        for t in &s.tables {
            let mut seen = 0;
            for f in t.live() {
                if seen & f != 0 {
                    return Err("Once");
                }
                seen |= f;
            }
        }
        let kept = !below(s.del);
        let [messages, spans] = s.tables;
        let lost = |t: &Table| below(t.watermark()) & kept & !t.rows() != 0;
        if s.tables.iter().any(lost) {
            return Err("NoLoss");
        }
        if spans.rows() & kept & !messages.rows() != 0 {
            return Err("Referenced");
        }
        if s.resurrected {
            return Err("NoResurrect");
        }
        if s.rounded && (spans.rows() | messages.rows()) & below(s.del) != 0 {
            return Err("DeletesPropagate");
        }
        if self.goal && spans.watermark() == N {
            return Err("Reached");
        }
        Ok(())
    }
}

fn off(f: fn(&mut TracesReader)) -> CheckResult {
    let mut m = TracesReader::ALL;
    f(&mut m);
    check_safety(&m)
}

macro_rules! case {
    ($name:literal, $expect:expr, $f:expr) => {
        Case {
            name: concat!("traces_reader/", $name),
            spec: "TracesReader",
            source_file: file!(),
            expect: $expect,
            nightly: false,
            run: || off($f),
        }
    };
}

pub fn cases() -> Vec<Case> {
    vec![
        case!("MC_traces_reader", None, |_| {}),
        // (the full design gets somewhere: a table whose watermark covers every span)
        case!("MC_traces_reader_reaches_the_end", Some("Reached"), |m| m
            .goal =
            true),
        case!("MC_traces_reader_overwrite", Some("Referenced"), |m| m
            .create =
            false),
        case!("MC_traces_reader_no_reread", Some("Once"), |m| m.reread =
            false),
        case!("MC_traces_reader_spans_first", Some("Referenced"), |m| m
            .messages_first =
            false),
        case!(
            "MC_traces_reader_writes_deleted",
            Some("NoResurrect"),
            |m| m.ask_written = false
        ),
        case!("MC_traces_reader_no_round", Some("DeletesPropagate"), |m| {
            m.round = false
        }),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Why: the PR configs as a test, so a mutant of the model fails under `cargo test` as it
    /// does under `leader0-models pr`.
    #[test]
    fn the_design_holds_and_each_rule_is_needed() {
        for c in cases() {
            let got = (c.run)();
            assert_eq!(got.violated, c.expect, "{}", c.name);
            // (a guard that lets more or fewer states through moves the count)
            if c.expect.is_none() {
                assert_eq!(got.distinct, 1_298_542, "{}", c.name);
            }
        }
    }

    /// Why: the invariants the design keeps say nothing unless they refuse the state that
    /// breaks them, in either table.
    #[test]
    fn each_invariant_refuses_the_state_that_breaks_it() {
        let m = TracesReader::ALL;
        let table = |files: [u8; 2], wm: u8| {
            let mut t = Table {
                nv: 2,
                files: [0; V],
                wms: [0; V],
            };
            (t.files[0], t.files[1], t.wms[1]) = (files[0], files[1], wm);
            t
        };
        let mut s = m.init()[0];
        (s.end, s.del, s.deleted, s.rounded) = (2, 2, true, true);
        for t in [MESSAGES, SPANS] {
            let mut one = s;
            one.tables[t] = table([0b01, 0], 2);
            assert_eq!(m.check_inv(&one, false), Err("DeletesPropagate"), "{t}");
        }
        let mut both = s;
        both.tables = [table([0b01, 0], 2); 2];
        assert_eq!(m.check_inv(&both, false), Err("DeletesPropagate"));
        let mut s = m.init()[0];
        s.end = 2;
        s.tables = [table([0b01, 0], 1); 2];
        assert_eq!(m.check_inv(&s, false), Ok(()));
        let goal = TracesReader {
            goal: true,
            ..TracesReader::ALL
        };
        assert_eq!(goal.check_inv(&s, false), Ok(()));
        s.tables = [table([0b01, 0b10], 2); 2];
        assert_eq!(goal.check_inv(&s, false), Err("Reached"));
    }
}
