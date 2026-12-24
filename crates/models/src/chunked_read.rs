//! `ChunkedRead`: a consumer that puts an event's chunks back together, over logs that may hold
//! the event twice. The nodes' dedup is best effort (`DedupRead`), so two copies of an event
//! under one dedup id may both be stored; `DedupRead` has the consumer's window for events of
//! one piece. Here an event is two chunks, its head and its tail, in the writer log of the
//! producer that sent it, the id on the tail (`ChunkedDedup`, rule `last`); or one chunk
//! (`MC_chunked_read_one`), as every event is to the Go SDK's consumer (`Consumer.take`).
//!
//! Copy `A` and copy `B`, each in a log of its own, chunks stored in order, at any time. One
//! consumer reads the logs in any order, holds an event in the making a log, commits, and starts
//! again from what it committed with nothing else. The consumer may begin inside `A`.
//! Retention may cut `A`'s head, then its tail, at any time: before the consumer read them, `A` is
//! no whole event, and `B` is the event; a consumer behind the cut goes on past it. The node a start reads back from may have cut it, or not yet.
//!
//! Rules, a switch each, each off in a config that fails:
//!   window    an event whose id the consumer delivered is not delivered again (`Consumer::take`,
//!             `Seen::admit`). Off: Once
//!   complete  a tail claims its id only if the consumer has the event whole: one whose head it
//!             never saw is passed over, and claims nothing. Off: Read
//!   rebuild   a consumer that starts past events indexes the ids of those it is past
//!             (`Consumer::rebuild`). Off: Once
//!   missed    the position says which events the consumer passed over without having them whole,
//!             and the rebuild claims the ids of all but those. Off: Read
//!   jumped    those include what a consumer behind retention's cut went on past, unread. Off: Read
//!   dropped   and an event of one chunk the node it read held as a duplicate dropped, `B` being
//!             stored (`Batch::without`): another node may hold that batch whole, and be the one
//!             a start reads back from. Off: Read
//!   indexed   a start that reads back `A` dropped claims its id as one read whole does
//!             (`Seen::index_back`): the consumer is past it, and had it elsewhere if its
//!             position says nothing. Off: Once
//!
//! Invariants:
//!   Once  the consumer delivers the event from one copy at most, over what its commit covers and
//!         what it delivered since
//!   Read  a consumer past a copy that is whole, from its start, delivered the event
//!
//! Abstracted: the window's time and cap, and which node is read (`DedupRead`).

use crate::checker::{Case, CheckResult, Model, check_safety};

const A: usize = 0;
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct State {
    /// The chunks stored of each copy, and how many retention cut of `A`.
    stored: [u8; 2],
    cut: u8,
    /// The consumer: the chunks it is past in each log, whether it holds the head of the event
    /// it is inside, and whether its window holds the id.
    at: [u8; 2],
    head: [bool; 2],
    seen: bool,
    delivered: [bool; 2],
    committed: [u8; 2],
    /// Whether the consumer's first position was past `A`'s head; whether it passed `A`'s tail
    /// over, and whether its committed position says so.
    inside: bool,
    missed: bool,
    said: bool,
    /// Whether the consumer read `A` as dropped.
    dropped: bool,
}

struct ChunkedRead {
    /// The chunks of a copy: two, or one.
    chunks: u8,
    window: bool,
    complete: bool,
    rebuild: bool,
    missed: bool,
    jumped: bool,
    dropped: bool,
    indexed: bool,
    /// Whether a node may hold `A` dropped.
    drops: bool,
}

impl Model for ChunkedRead {
    type State = State;

    fn init(&self) -> Vec<State> {
        let inside = State {
            stored: [1, 0],
            at: [1, 0],
            committed: [1, 0],
            inside: true,
            ..Default::default()
        };
        // (no position is inside an event of one chunk)
        let mut from = vec![State::default(), inside];
        from.truncate(self.chunks.into());
        from
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        for c in 0..2 {
            // a chunk is stored
            if s.stored[c] < self.chunks {
                let mut ns = *s;
                ns.stored[c] += 1;
                out.push(ns);
            }
            // the consumer reads a chunk: a head it holds, or a tail, with its head or without
            if s.at[c] < s.stored[c] && !(c == A && s.at[c] < s.cut) {
                let mut ns = *s;
                ns.at[c] += 1;
                let tail = ns.at[c] == self.chunks;
                ns.head[c] = !tail;
                if tail {
                    let whole = s.head[c] || self.chunks == 1;
                    ns.delivered[c] = whole && !(self.window && s.seen);
                    ns.seen |= whole || !self.complete;
                    ns.missed |= c == A && !whole;
                }
                out.push(ns);
            }
        }
        // the consumer reads `A` at a node that holds it as a duplicate of `B`, dropped
        if self.drops && s.at[A] == s.cut && s.at[A] < s.stored[A] && s.stored[1] == self.chunks {
            let mut ns = *s;
            ns.at[A] += 1;
            ns.dropped = true;
            ns.missed |= self.dropped;
            out.push(ns);
        }
        // retention
        if s.cut < s.stored[A] {
            out.push(State {
                cut: s.cut + 1,
                ..*s
            });
        }
        // a consumer behind its cut goes on past it
        if s.at[A] < s.cut {
            let mut ns = *s;
            ns.at[A] = s.cut;
            ns.head[A] = false;
            ns.missed |= self.jumped && s.cut == self.chunks;
            out.push(ns);
        }
        // a commit: the start of the event it is inside (`Assembly::boundary`)
        let mut ns = *s;
        for c in 0..2 {
            ns.committed[c] = if s.head[c] { 0 } else { s.at[c] };
        }
        ns.said = s.missed;
        out.push(ns);
        // a start from it: what was delivered past it is delivered again, as ever
        // (read back from a node that holds `A` whole, or dropped as a duplicate of `B`)
        for gone in [false, true] {
            if gone && !(self.drops && s.stored == [self.chunks; 2]) {
                continue;
            }
            let mut ns = *s;
            (ns.at, ns.head, ns.seen) = (s.committed, [false; 2], false);
            ns.missed = s.said;
            for c in 0..2 {
                let past = s.committed[c] == self.chunks;
                ns.delivered[c] &= past;
                // (a tail claims, its head read back or not: the position says what was missed)
                let said = self.missed && c == A && s.said;
                let read = c != A || !gone || self.indexed;
                ns.seen |= self.rebuild && past && !said && read;
            }
            out.push(ns);
        }
    }

    fn check_inv(&self, s: &State, _: bool) -> Result<(), &'static str> {
        if s.delivered == [true; 2] {
            return Err("Once");
        }
        let past =
            |c: usize| s.at[c] == self.chunks && !(c == A && (s.cut > 0 || s.inside || s.dropped));
        if (past(0) || past(1)) && s.delivered == [false; 2] {
            return Err("Read");
        }
        Ok(())
    }
}

/// The rules, `off` turned off, over events of so many chunks.
fn run(chunks: u8, drops: bool, off: &str) -> CheckResult {
    check_safety(&ChunkedRead {
        chunks,
        window: off != "window",
        complete: off != "complete",
        rebuild: off != "rebuild",
        missed: off != "missed",
        jumped: off != "jumped",
        dropped: off != "dropped",
        indexed: off != "indexed",
        drops,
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
        case("chunked/MC_chunked_read", None, || run(2, false, "")),
        case("chunked/MC_chunked_read_no_window", once, || {
            run(2, false, "window")
        }),
        case("chunked/MC_chunked_read_tail_claims", read, || {
            run(2, false, "complete")
        }),
        case("chunked/MC_chunked_read_no_rebuild", once, || {
            run(2, false, "rebuild")
        }),
        case("chunked/MC_chunked_read_missed_unsaid", read, || {
            run(2, false, "missed")
        }),
        case("chunked/MC_chunked_read_jump_unsaid", read, || {
            run(2, false, "jumped")
        }),
        case("chunked/MC_chunked_read_one", None, || run(1, false, "")),
        case("chunked/MC_chunked_read_one_jump_unsaid", read, || {
            run(1, false, "jumped")
        }),
        case("chunked/MC_chunked_read_dropped", None, || run(1, true, "")),
        case("chunked/MC_chunked_read_drop_unsaid", read, || {
            run(1, true, "dropped")
        }),
        case("chunked/MC_chunked_read_drop_unindexed", once, || {
            run(1, true, "indexed")
        }),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `Read` is about either copy: one passed over whole, and undelivered, is a lost read.
    #[test]
    fn a_copy_passed_undelivered_is_a_lost_read_whichever_it_is() {
        let m = ChunkedRead {
            chunks: 2,
            window: true,
            complete: true,
            rebuild: true,
            missed: true,
            jumped: true,
            dropped: true,
            indexed: true,
            drops: false,
        };
        for at in [[2, 0], [0, 2]] {
            let s = State {
                stored: at,
                at,
                ..Default::default()
            };
            assert_eq!(m.check_inv(&s, false), Err("Read"));
        }
    }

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
            ("chunked/MC_chunked_read", None, 286),
            ("chunked/MC_chunked_read_no_window", once, 231),
            ("chunked/MC_chunked_read_tail_claims", read, 202),
            ("chunked/MC_chunked_read_no_rebuild", once, 328),
            ("chunked/MC_chunked_read_missed_unsaid", read, 284),
            ("chunked/MC_chunked_read_jump_unsaid", read, 330),
            ("chunked/MC_chunked_read_one", None, 40),
            ("chunked/MC_chunked_read_one_jump_unsaid", read, 40),
            ("chunked/MC_chunked_read_dropped", None, 74),
            ("chunked/MC_chunked_read_drop_unsaid", read, 69),
            ("chunked/MC_chunked_read_drop_unindexed", once, 66),
        ];
        assert_eq!(got, want);
    }
}
