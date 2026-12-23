//! `ChunkedRead`: a consumer that puts an event's chunks back together, over logs that may hold
//! the event twice. The nodes' dedup is best effort (`DedupRead`), so two copies of an event
//! under one dedup id may both be stored; `DedupRead` has the consumer's window for events of
//! one piece. Here an event is two chunks, its head and its tail, in the writer log of the
//! producer that sent it, the id on the tail (`ChunkedDedup`, rule `last`).
//!
//! Copy `A` and copy `B`, each in a log of its own, chunks stored in order, at any time. One
//! consumer reads the logs in any order, holds an event in the making a log, commits, and starts
//! again from what it committed with nothing else. Retention may cut `A`'s head before the
//! consumer read any of it: `A` is no whole event then, and `B` is the event.
//!
//! Rules, a switch each, each off in a config that fails:
//!   window    an event whose id the consumer delivered is not delivered again (`Consumer::take`,
//!             `Seen::admit`). Off: Once
//!   complete  a tail claims its id only if the consumer has the event whole: one whose head it
//!             never saw is passed over, and claims nothing. Off: Read
//!   rebuild   a consumer that starts past events indexes the ids of those it is past
//!             (`Consumer::rebuild`). Off: Once
//!   rebuild_complete  the rebuild claims an id as a read does, for an event it reads back
//!             whole. Off: a tail the consumer passed over claims its id at the next start: Read
//!
//! Invariants:
//!   Once  the consumer delivers the event from one copy at most, over what its commit covers and
//!         what it delivered since
//!   Read  a consumer past a copy that is whole, from its start, delivered the event
//!
//! The bounds, a config each, expected to fail. `MC_chunked_read_cut_late`: retention cuts `A`'s head
//! after the consumer delivered `A`, within the window. Its rebuild cannot tell that from a head
//! it never saw, and delivers `B` too: twice, not never. An event of one piece has the same bound
//! (a rebuild reads back only what is kept). `MC_chunked_read_inside`: the consumer began inside
//! `A` (at the log's end while it was being sent), so passed its tail over. Its position does not
//! say so, and its rebuild reads `A` back whole and claims the id: `B`, read after that start, is
//! skipped. So is it for a consumer whose rebuild reads a node that still holds a head retention
//! had taken from the node it read.
//! Abstracted: the window's time and cap, and which node is read (`DedupRead`).

use crate::checker::{Case, CheckResult, Model, check_safety};

const A: usize = 0;
/// The chunks of a copy.
const WHOLE: u8 = 2;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct State {
    /// The chunks stored of each copy, and whether retention cut `A`'s head.
    stored: [u8; 2],
    cut: bool,
    /// The consumer: the chunks it is past in each log, whether it holds the head of the event
    /// it is inside, and whether its window holds the id.
    at: [u8; 2],
    head: [bool; 2],
    seen: bool,
    delivered: [bool; 2],
    committed: [u8; 2],
}

struct ChunkedRead {
    window: bool,
    complete: bool,
    rebuild: bool,
    rebuild_complete: bool,
    cut_late: bool,
    /// The consumer's first position is past `A`'s head.
    inside: bool,
}

impl Model for ChunkedRead {
    type State = State;

    fn init(&self) -> Vec<State> {
        let head = [self.inside as u8, 0];
        vec![State {
            stored: head,
            at: head,
            committed: head,
            ..Default::default()
        }]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        for c in 0..2 {
            // a chunk is stored
            if s.stored[c] < WHOLE {
                let mut ns = *s;
                ns.stored[c] += 1;
                out.push(ns);
            }
            // the consumer reads a chunk: a head it holds, or a tail, with its head or without
            if s.at[c] < s.stored[c] {
                let mut ns = *s;
                ns.at[c] += 1;
                ns.head[c] = s.at[c] == 0 && !(c == A && s.cut);
                if s.at[c] == 1 {
                    let whole = s.head[c];
                    ns.delivered[c] = whole && !(self.window && s.seen);
                    ns.seen |= whole || !self.complete;
                }
                out.push(ns);
            }
        }
        // retention
        if !s.cut && s.stored[A] > 0 && (s.at[A] == 0 || self.cut_late) {
            out.push(State { cut: true, ..*s });
        }
        // a commit: the start of the event it is inside (`Assembly::boundary`)
        let mut ns = *s;
        for c in 0..2 {
            ns.committed[c] = if s.head[c] { 0 } else { s.at[c] };
        }
        out.push(ns);
        // a start from it: what was delivered past it is delivered again, as ever
        let mut ns = *s;
        (ns.at, ns.head, ns.seen) = (s.committed, [false; 2], false);
        for c in 0..2 {
            let past = s.committed[c] == WHOLE;
            ns.delivered[c] &= past;
            let whole = !(c == A && s.cut);
            ns.seen |= self.rebuild && past && (whole || !self.rebuild_complete);
        }
        out.push(ns);
    }

    fn check_inv(&self, s: &State, _: bool) -> Result<(), &'static str> {
        if s.delivered == [true; 2] {
            return Err("Once");
        }
        let past = |c: usize| s.at[c] == WHOLE && !(c == A && (s.cut || self.inside));
        if (past(0) || past(1)) && s.delivered == [false; 2] {
            return Err("Read");
        }
        Ok(())
    }
}

/// The rules, `off` turned off (or the bound it names met).
fn run(off: &str) -> CheckResult {
    check_safety(&ChunkedRead {
        window: off != "window",
        complete: off != "complete",
        rebuild: off != "rebuild",
        rebuild_complete: off != "rebuild_complete",
        cut_late: off == "cut_late",
        inside: off == "inside",
    })
}

pub fn cases() -> Vec<Case> {
    let case = |name, expect, run: fn() -> CheckResult| Case {
        name,
        spec: "ChunkedRead",
        source_file: file!(),
        expect,
        nightly: false,
        run,
    };
    let (once, read) = (Some("Once"), Some("Read"));
    vec![
        case("chunked/MC_chunked_read", None, || run("")),
        case("chunked/MC_chunked_read_no_window", once, || run("window")),
        case("chunked/MC_chunked_read_tail_claims", read, || {
            run("complete")
        }),
        case("chunked/MC_chunked_read_no_rebuild", once, || {
            run("rebuild")
        }),
        case("chunked/MC_chunked_read_rebuild_tail_claims", read, || {
            run("rebuild_complete")
        }),
        case("chunked/MC_chunked_read_cut_late", once, || run("cut_late")),
        case("chunked/MC_chunked_read_inside", read, || run("inside")),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Each with the states it explored: a change to a step or an invariant that leaves the
    /// verdicts as they were still moves these.
    #[test]
    fn the_design_holds_and_each_rule_is_needed() {
        let got: Vec<_> = (cases().iter())
            .map(|c| (c.name, (c.run)()))
            .map(|(n, r)| (n, r.violated, r.distinct))
            .collect();
        let (once, read) = (Some("Once"), Some("Read"));
        let want = [
            ("chunked/MC_chunked_read", None, 114),
            ("chunked/MC_chunked_read_no_window", once, 98),
            ("chunked/MC_chunked_read_tail_claims", read, 117),
            ("chunked/MC_chunked_read_no_rebuild", once, 134),
            ("chunked/MC_chunked_read_rebuild_tail_claims", read, 120),
            ("chunked/MC_chunked_read_cut_late", once, 147),
            ("chunked/MC_chunked_read_inside", read, 34),
        ];
        assert_eq!(got, want);
    }
}
