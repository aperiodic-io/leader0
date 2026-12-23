//! The stream-state API of the Durable Streams door, modelled before the code
//! (`crates/durable/src/lib.rs`): an append that says where the stream ends
//! (`Stream-Expected-Offset`), a read that says it is up to date, and a takeover that starts
//! from a checkpoint in the log.
//!
//! Two gateways serve one stream, whichever a request reaches. Each writer reads the stream,
//! then sends its next batch, named as a producer's (`Producer-Id`, `-Seq`), expecting the end
//! it read; the second writer may also send one that expects nothing. An answer may be lost,
//! and any request sent may arrive again at any gateway at any time (a retry, or one the
//! network held). A gateway may crash and forget what it held.
//!
//! A gateway answers from the table it holds of what the log says. It builds the table when it
//! takes the stream over (`load`): from the log's latest checkpoint, which holds each
//! producer's last batch alone, and the events after it. A gateway puts a checkpoint of its
//! table in front of any batch it stores, in the same owner append (`store`).
//!
//! `durable.rs` has the producers' epochs, a batch's bytes and the expiry; they are left out
//! here. Offsets count batches here (the code's count events: `Numbers` in the code is held to
//! a reference by a property test).
//!
//! The invariants:
//! - `ExpectedEnd`: a batch stored that expected the end N was stored at N.
//! - `OneWinner`: no two batches stored expected the same end.
//! - `NoDuplicate`: the log holds each batch once.
//! - `StoredNotRefused`: a batch the log holds is never answered as refused: its writer would
//!   take a write that happened for one that did not.
//! - `RefusedAtEnd`: a refusal names where the stream ends when it is made.
//! - `FreshRead`: a read that says it is up to date holds every batch acknowledged before it.
//!
//! Its rules, a switch each (each off must fail):
//! - `compare`: the end expected is compared (`post`'s plan); off, it is a note no one reads.
//! - `redecide`: an append refused because another gateway took the stream over is decided
//!   again from the log (`store`); off, it is appended as it was decided.
//! - `fresh_answers`: a refusal is made from the log as it is (`store`); off, from the table
//!   held, which another gateway's appends may have left behind.
//! - `producer_first`: a producer's retry is judged by its identity before the end it expects
//!   (`post`'s plan); off, the retry of a stored batch is refused, by its own first copy.
//! - `fresh_reads`: a gateway that no longer holds the stream does not say its read is up to
//!   date (`found`); off, it answers from what it knew.
//! - `ckpt_tail`: a takeover reads the events after the checkpoint (`load`); off, the
//!   checkpoint alone is its table.
//! - `older_from_log`: a batch older than what the checkpoint holds of its producer is looked
//!   for in the whole log (`whole`); off, it is taken for one not stored.
//! - `whole_or_none`: a read of the whole log that ends short (its client went away) leaves the
//!   gateway no table (`whole`); off, what it had read by then is its table.

use crate::checker::{Case, CheckResult, Model, check_safety};

const GATEWAYS: usize = 2;
const WRITERS: usize = 2;
/// Batches a writer sends, and log entries at most (the bound).
const SEQS: u8 = 2;
const MAX_LOG: usize = 4;

/// What a table says of one producer: the batches it knows stored are `base..next`; of those
/// below `base` it knows only that there are some.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default)]
struct Known {
    base: u8,
    next: u8,
}

type Table = [Known; WRITERS];

/// A stored batch: its producer and sequence number, the end it expected, and the checkpoint
/// in front of it.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
struct Entry {
    writer: u8,
    seq: u8,
    expected: Option<u8>,
    ckpt: Option<Table>,
}

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default)]
struct Gateway {
    /// None: it has not loaded the stream.
    table: Option<Table>,
    /// It holds the stream's owner, and no other gateway took it over since.
    holds: bool,
    /// The log's length as it knows it.
    len: u8,
}

#[derive(Clone, PartialEq, Eq, Hash, Debug, Default)]
struct Writer {
    /// The end it read, to be expected by its next batch.
    read: Option<u8>,
    /// Its next batch.
    seq: u8,
    /// That batch is sent, and its answer has not come.
    waits: bool,
    /// Every request it sent: (seq, the end expected).
    sent: Vec<(u8, Option<u8>)>,
}

#[derive(Clone, PartialEq, Eq, Hash, Debug, Default)]
struct State {
    log: Vec<Entry>,
    gw: [Gateway; GATEWAYS],
    writers: [Writer; WRITERS],
    /// The log's length through the last batch acknowledged.
    acked: u8,
    /// An answer that broke an invariant.
    broken: Option<&'static str>,
}

struct StreamState {
    compare: bool,
    redecide: bool,
    fresh_answers: bool,
    producer_first: bool,
    fresh_reads: bool,
    ckpt_tail: bool,
    older_from_log: bool,
    whole_or_none: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Decision {
    Append,
    Duplicate,
    /// 409 with the end the gateway knows.
    Refuse(u8),
    /// A gap in the producer's batches.
    Gap,
}

/// The table after a batch `(writer, seq)` (`Producers::stored`).
fn stored(t: &mut Table, writer: u8, seq: u8) {
    let k = &mut t[writer as usize];
    if seq == k.next {
        k.next += 1;
    }
}

/// The table of the whole log (`whole`).
fn whole(log: &[Entry]) -> Table {
    let mut t = Table::default();
    for e in log {
        stored(&mut t, e.writer, e.seq);
    }
    t
}

/// A checkpoint of `t`: each producer's last batch alone (`Producers::recent`).
fn checkpoint(t: &Table) -> Table {
    t.map(|k| Known {
        base: k.base.max(k.next.saturating_sub(1)),
        ..k
    })
}

impl StreamState {
    /// Gateway `g` takes the stream over and builds its table (`load`).
    fn take_over(&self, st: &mut State, g: usize) {
        for x in st.gw.iter_mut() {
            x.holds = false;
        }
        let at = st.log.iter().rposition(|e| e.ckpt.is_some());
        let mut t = at.and_then(|k| st.log[k].ckpt).unwrap_or_default();
        if self.ckpt_tail || at.is_none() {
            for e in &st.log[at.unwrap_or(0)..] {
                stored(&mut t, e.writer, e.seq);
            }
        }
        st.gw[g] = Gateway {
            table: Some(t),
            holds: true,
            len: st.log.len() as u8,
        };
    }

    /// What gateway `g` decides of a request (`post`'s plan) from the table it holds.
    fn decide(&self, st: &mut State, g: usize, w: u8, seq: u8, expected: Option<u8>) -> Decision {
        let len = st.gw[g].len;
        let refuse = self.compare && expected.is_some_and(|n| n != len);
        if refuse && !self.producer_first {
            return Decision::Refuse(len);
        }
        let mut k = st.gw[g].table.expect("loaded")[w as usize];
        if seq < k.base && self.older_from_log {
            // (the log as far as this gateway knows it: its owner reads no further)
            let t = whole(&st.log[..len as usize]);
            st.gw[g].table = Some(t);
            k = t[w as usize];
        }
        match () {
            _ if (k.base..k.next).contains(&seq) => Decision::Duplicate,
            _ if seq > k.next => Decision::Gap,
            _ if refuse => Decision::Refuse(len),
            _ => Decision::Append,
        }
    }

    /// Request `(seq, expected)` of writer `w` arrives at gateway `g` (`post`, `store`), whose
    /// append carries a checkpoint if `ckpt`. `heard`: its answer reaches the writer.
    fn request(
        &self,
        st: &State,
        (g, w): (usize, usize),
        (seq, expected): (u8, Option<u8>),
        (ckpt, heard): (bool, bool),
    ) -> State {
        let mut st = st.clone();
        let fresh = st.gw[g].table.is_none();
        if fresh {
            self.take_over(&mut st, g);
        }
        let mut d = self.decide(&mut st, g, w as u8, seq, expected);
        if !st.gw[g].holds {
            let again = match d {
                // (refused by the nodes: fenced)
                Decision::Append => self.redecide,
                _ => self.fresh_answers,
            };
            if d == Decision::Append || again {
                self.take_over(&mut st, g);
            }
            if again {
                d = self.decide(&mut st, g, w as u8, seq, expected);
            }
        }
        let is_stored = |st: &State| (st.log.iter()).any(|e| (e.writer, e.seq) == (w as u8, seq));
        match d {
            Decision::Append => {
                let table = st.gw[g].table.as_mut().expect("loaded");
                let entry = Entry {
                    writer: w as u8,
                    seq,
                    expected,
                    ckpt: ckpt.then(|| checkpoint(table)),
                };
                stored(table, w as u8, seq);
                st.log.push(entry);
                st.gw[g].len = st.log.len() as u8;
                st.acked = st.gw[g].len;
            }
            Decision::Duplicate => {}
            Decision::Refuse(_) if is_stored(&st) => st.broken = Some("StoredNotRefused"),
            Decision::Refuse(end) if end as usize != st.log.len() => {
                st.broken = Some("RefusedAtEnd")
            }
            Decision::Refuse(_) | Decision::Gap => {}
        }
        let writer = &mut st.writers[w];
        if heard {
            writer.waits = false;
            writer.read = None;
            if matches!(d, Decision::Append | Decision::Duplicate) {
                writer.seq += 1;
            }
        }
        st
    }

    /// Writer `w` reads the stream through gateway `g` to its end (`found`).
    fn read(&self, st: &State, g: usize, w: usize) -> State {
        let mut st = st.clone();
        if st.gw[g].table.is_none() || (self.fresh_reads && !st.gw[g].holds) {
            self.take_over(&mut st, g);
        }
        let end = st.gw[g].len;
        if end < st.acked {
            st.broken = Some("FreshRead");
        }
        st.writers[w].read = Some(end);
        st
    }
}

impl Model for StreamState {
    type State = State;

    fn init(&self) -> Vec<State> {
        vec![State::default()]
    }

    /// The gateways are alike: a state and the one with them swapped are one.
    fn canonicalize(&self, mut st: State) -> State {
        st.gw.sort_unstable();
        st
    }

    fn next(&self, st: &State, out: &mut Vec<State>) {
        if st.broken.is_some() {
            return;
        }
        for g in 0..GATEWAYS {
            if st.gw[g] != Gateway::default() {
                let mut s = st.clone();
                s.gw[g] = Gateway::default();
                out.push(s);
            }
            // (a read of the whole log, for what a checkpoint left out, ends short: that it
            // leaves no table is the step above)
            let left_out = |t: &Table| t.iter().any(|k| k.base > 0);
            if !self.whole_or_none && st.gw[g].table.as_ref().is_some_and(left_out) {
                for read in 0..st.gw[g].len as usize {
                    let mut s = st.clone();
                    s.gw[g].table = Some(whole(&st.log[..read]));
                    out.push(s);
                }
            }
            for w in 0..WRITERS {
                let writer = &st.writers[w];
                if !writer.waits && writer.seq < SEQS {
                    out.push(self.read(st, g, w));
                }
                if st.log.len() >= MAX_LOG {
                    continue;
                }
                for &r in &writer.sent {
                    // (an answer no writer waits for is as one lost)
                    let awaited = writer.waits && writer.seq == r.0;
                    for ckpt in [false, true] {
                        out.push(self.request(st, (g, w), r, (ckpt, false)));
                        if awaited {
                            out.push(self.request(st, (g, w), r, (ckpt, true)));
                        }
                    }
                }
            }
        }
        for w in 0..WRITERS {
            let writer = &st.writers[w];
            if writer.waits || writer.seq >= SEQS {
                continue;
            }
            // (the second writer may send a batch that expects nothing)
            let plain = (w == 1).then_some(None);
            for expected in writer.read.map(Some).into_iter().chain(plain) {
                let mut s = st.clone();
                let x = &mut s.writers[w];
                x.waits = true;
                if !x.sent.contains(&(x.seq, expected)) {
                    x.sent.push((x.seq, expected));
                    x.sent.sort_unstable();
                }
                out.push(s);
            }
        }
    }

    fn check_inv(&self, st: &State, _has_next: bool) -> Result<(), &'static str> {
        if let Some(why) = st.broken {
            return Err(why);
        }
        for (i, e) in st.log.iter().enumerate() {
            let before = &st.log[..i];
            if (before.iter()).any(|b| (b.writer, b.seq) == (e.writer, e.seq)) {
                return Err("NoDuplicate");
            }
            if e.expected.is_some() && before.iter().any(|b| b.expected == e.expected) {
                return Err("OneWinner");
            }
            if e.expected.is_some_and(|n| n as usize != i) {
                return Err("ExpectedEnd");
            }
        }
        Ok(())
    }
}

/// Every rule on.
const BASE: StreamState = StreamState {
    compare: true,
    redecide: true,
    fresh_answers: true,
    producer_first: true,
    fresh_reads: true,
    ckpt_tail: true,
    older_from_log: true,
    whole_or_none: true,
};

fn run(m: StreamState) -> CheckResult {
    check_safety(&m)
}

pub fn cases() -> Vec<Case> {
    let case = |name, expect, run| Case {
        name,
        spec: "StreamState",
        source_file: file!(),
        expect,
        nightly: false,
        run,
    };
    vec![
        case("stream_state/MC_stream_state", None, || run(BASE)),
        case(
            "stream_state/MC_stream_state_no_compare",
            Some("ExpectedEnd"),
            || {
                run(StreamState {
                    compare: false,
                    ..BASE
                })
            },
        ),
        case(
            "stream_state/MC_stream_state_no_redecide",
            Some("NoDuplicate"),
            || {
                run(StreamState {
                    redecide: false,
                    ..BASE
                })
            },
        ),
        case(
            "stream_state/MC_stream_state_cached_refusal",
            Some("RefusedAtEnd"),
            || {
                run(StreamState {
                    fresh_answers: false,
                    ..BASE
                })
            },
        ),
        case(
            "stream_state/MC_stream_state_end_first",
            Some("StoredNotRefused"),
            || {
                run(StreamState {
                    producer_first: false,
                    ..BASE
                })
            },
        ),
        case(
            "stream_state/MC_stream_state_stale_read",
            Some("FreshRead"),
            || {
                run(StreamState {
                    fresh_reads: false,
                    ..BASE
                })
            },
        ),
        case(
            "stream_state/MC_stream_state_checkpoint_alone",
            Some("NoDuplicate"),
            || {
                run(StreamState {
                    ckpt_tail: false,
                    ..BASE
                })
            },
        ),
        case(
            "stream_state/MC_stream_state_older_forgotten",
            Some("NoDuplicate"),
            || {
                run(StreamState {
                    older_from_log: false,
                    ..BASE
                })
            },
        ),
        case(
            "stream_state/MC_stream_state_half_a_log",
            Some("StoredNotRefused"),
            || {
                run(StreamState {
                    whole_or_none: false,
                    ..BASE
                })
            },
        ),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_design_holds_and_each_rule_is_needed() {
        // (each with the states it explored: a change to a step or an invariant that leaves
        // the verdicts as they were still moves these)
        let got: Vec<_> = (cases().iter())
            .map(|c| (c.name, (c.run)()))
            .map(|(n, r)| (n, r.violated, r.distinct))
            .collect();
        let want = [
            ("stream_state/MC_stream_state", None, 2616218),
            (
                "stream_state/MC_stream_state_no_compare",
                Some("ExpectedEnd"),
                1546,
            ),
            (
                "stream_state/MC_stream_state_no_redecide",
                Some("NoDuplicate"),
                440,
            ),
            (
                "stream_state/MC_stream_state_cached_refusal",
                Some("RefusedAtEnd"),
                2754,
            ),
            (
                "stream_state/MC_stream_state_end_first",
                Some("StoredNotRefused"),
                444,
            ),
            (
                "stream_state/MC_stream_state_stale_read",
                Some("FreshRead"),
                418,
            ),
            (
                "stream_state/MC_stream_state_checkpoint_alone",
                Some("NoDuplicate"),
                298,
            ),
            (
                "stream_state/MC_stream_state_older_forgotten",
                Some("NoDuplicate"),
                18613,
            ),
            (
                "stream_state/MC_stream_state_half_a_log",
                Some("StoredNotRefused"),
                60712,
            ),
        ];
        assert_eq!(got, want);
    }

    /// Why: `OneWinner` follows from `ExpectedEnd`, whose shorter counterexample every config
    /// finds first: that two batches of one expected end are refused is shown on its own.
    #[test]
    fn two_batches_that_expected_one_end_are_two_winners() {
        let entry = |writer, expected| Entry {
            writer,
            seq: 0,
            expected,
            ckpt: None,
        };
        let inv = |log| {
            let st = State {
                log,
                ..State::default()
            };
            BASE.check_inv(&st, true)
        };
        assert_eq!(inv(vec![entry(0, Some(0)), entry(1, Some(1))]), Ok(()));
        assert_eq!(inv(vec![entry(0, None), entry(1, None)]), Ok(()));
        let two = vec![entry(0, Some(0)), entry(1, Some(0))];
        assert_eq!(inv(two), Err("OneWinner"));
        let twice = vec![entry(0, None), entry(0, None)];
        assert_eq!(inv(twice), Err("NoDuplicate"));
    }
}
