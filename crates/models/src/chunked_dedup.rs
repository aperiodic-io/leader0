//! `ChunkedDedup`: an event larger than a chunk under a dedup id. The SDK cuts it into chunks,
//! events of its writer log in sequence, which may go in several batches
//! (`Producer::set_chunked`); the nodes know one id an event of a log and nothing of chunks. The
//! promise: an event acknowledged to a producer is read whole, whichever producer's chunks a
//! node dropped as duplicates.
//!
//! One event of two batches, its head and its tail. Producer `A` sends it, both in flight at
//! once if the rules let it, and may die at any step, what it had in flight arriving or not. A
//! batch of its first epoch may be refused: it goes on in a new epoch and its application sends
//! the event again. Producer `B` (another replica, or `A` started again) sends the same event
//! under the same id. One node holds every copy, so a batch is acknowledged as it is stored
//! (which node a batch reaches, and claims that wait for an ack, are `Replication`'s).
//!
//! Rules, each a switch, each off in a config that fails `AckedWhole`:
//!   last     the id is on the event's last chunk, so an event cut short claims nothing (the
//!            code: `Producer::send`)
//!   wait     the batch with the last chunk of an event begun in an earlier batch goes once
//!            every batch before it is acknowledged, so a claimed event has no gap before it
//!            (`ends_event`, asked by `Producer::flush`)
//!   rest     a refusal inside an event drops the rest of it from the producer's buffer, so no
//!            tail goes without its head in the new epoch (`Producer::drop_rest`)
//!   derived  an event of several chunks has a key of its own, not the bare id (`chunked_key`).
//!            `old`: `A` is of an SDK before these rules, its key the bare id
//!
//! Invariants:
//!   AckedWhole  the event acknowledged to `A` or to `B` is read whole from some writer log, at
//!               every step from the ack on. Of an `old` producer beside a new one, what the
//!               new one is acknowledged: the rules are the producer's, and `A` has none
//!   Once        it is read whole from one log at most. Not of an `old` producer beside a new
//!               one: they do not know each other's ids, and the event is stored twice

use crate::checker::{Case, CheckResult, Model, check_safety};

const HEAD: u8 = 1;
const TAIL: u8 = 2;
/// A chunk stored as dropped, a duplicate.
const DROPPED: u8 = 9;
const SEQS: usize = 3;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Outcome {
    Air,
    Stored,
    Refused,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct Flight {
    epoch: u8,
    seq: u8,
    chunk: u8,
    outcome: Outcome,
}

#[derive(Clone, PartialEq, Eq, Hash, Debug, Default)]
pub(crate) struct State {
    /// `A`: its epoch, the next sequence, what it buffers and has in flight (oldest first).
    epoch: u8,
    next_seq: u8,
    buffered: Vec<u8>,
    flight: Vec<Flight>,
    dead: bool,
    refused: bool,
    /// `A`'s log by epoch, and `B`'s: 0 none, a chunk, or `DROPPED`.
    a: [[u8; SEQS]; 2],
    b: [u8; 2],
    /// Who claimed the bare id and the derived key: 0 none, `1 + epoch * SEQS + seq` for `A`,
    /// `B`.
    window: [u8; 2],
    acked: [bool; 2],
}

const B: u8 = 100;

pub(crate) struct ChunkedDedup {
    last: bool,
    wait: bool,
    rest: bool,
    derived: bool,
    old: bool,
}

fn contiguous(log: &[u8]) -> usize {
    log.iter().take_while(|&&c| c != 0).count()
}

impl ChunkedDedup {
    /// The key `chunk` carries, an index of the window: a new producer's, or `old`.
    fn key(&self, chunk: u8, old: bool) -> Option<usize> {
        match old || !self.last {
            true => (chunk == HEAD).then_some(0),
            false => (chunk == TAIL).then_some(self.derived as usize),
        }
    }

    /// What the node stores of `chunk` from `who`: it, or that it was a duplicate.
    fn take(&self, s: &mut State, chunk: u8, old: bool, who: u8) -> u8 {
        let Some(k) = self.key(chunk, old) else {
            return chunk;
        };
        if s.window[k] != 0 {
            return DROPPED;
        }
        s.window[k] = who;
        chunk
    }

    /// The writer logs the event is read whole from.
    fn whole(s: &State) -> usize {
        (s.a.iter().map(|l| &l[..]))
            .chain([&s.b[..]])
            .map(|l| &l[..contiguous(l)])
            .filter(|l| l.windows(2).any(|w| w == [HEAD, TAIL]))
            .count()
    }
}

impl Model for ChunkedDedup {
    type State = State;

    fn init(&self) -> Vec<State> {
        vec![State {
            buffered: vec![HEAD, TAIL],
            ..Default::default()
        }]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        // A sends its next chunk
        let waits = |&c: &u8| self.wait && !self.old && c == TAIL && !s.flight.is_empty();
        if let Some(&chunk) = (s.buffered.first()).filter(|c| !s.dead && !waits(c)) {
            let mut ns = s.clone();
            ns.buffered.remove(0);
            ns.flight.push(Flight {
                epoch: s.epoch,
                seq: s.next_seq,
                chunk,
                outcome: Outcome::Air,
            });
            ns.next_seq += 1;
            out.push(ns);
        }
        // a batch of A arrives: refused once at most, or stored; of a dead producer, or never
        for (i, f) in s.flight.iter().enumerate() {
            if f.outcome != Outcome::Air {
                continue;
            }
            if s.dead {
                let mut ns = s.clone();
                ns.flight.remove(i);
                out.push(ns);
            }
            if !s.refused && f.epoch == 0 {
                let mut ns = s.clone();
                ns.refused = true;
                ns.flight[i].outcome = Outcome::Refused;
                out.push(ns);
            }
            let mut ns = s.clone();
            let (e, seq) = (f.epoch as usize, f.seq as usize);
            // (a newer epoch: what the older one stored past a gap claims nothing, DedupGap's
            // `release`)
            if e == 1 {
                let read = contiguous(&s.a[0]) as u8;
                for w in &mut ns.window {
                    if (1 + read..=SEQS as u8).contains(w) {
                        *w = 0;
                    }
                }
            }
            let who = 1 + (e * SEQS + seq) as u8;
            ns.a[e][seq] = self.take(&mut ns, f.chunk, self.old, who);
            ns.flight[i].outcome = Outcome::Stored;
            out.push(ns);
        }
        // A takes its oldest batch's outcome
        if let Some(f) = (s.flight.first()).filter(|f| !s.dead && f.outcome != Outcome::Air) {
            let mut ns = s.clone();
            ns.flight.remove(0);
            // (a younger batch of the epoch refused is told refused: the event is sent again
            // already)
            if f.outcome == Outcome::Refused {
                (ns.epoch, ns.next_seq) = (1, 0);
                if self.rest && !self.old && ns.buffered.first() == Some(&TAIL) {
                    ns.buffered.remove(0);
                }
                ns.buffered.extend([HEAD, TAIL]);
            }
            ns.acked[0] = ns.buffered.is_empty() && ns.flight.is_empty();
            out.push(ns);
        }
        if !s.dead && !s.acked[0] {
            out.push(State {
                dead: true,
                ..s.clone()
            });
        }
        // B's next batch arrives, acknowledged
        if !s.acked[1] {
            let mut ns = s.clone();
            let i = contiguous(&s.b);
            ns.b[i] = self.take(&mut ns, [HEAD, TAIL][i], false, B);
            ns.acked[1] = i == 1;
            out.push(ns);
        }
    }

    fn check_inv(&self, s: &State, _: bool) -> Result<(), &'static str> {
        let whole = Self::whole(s);
        if (s.acked[0] && !self.old || s.acked[1]) && whole == 0 {
            return Err("AckedWhole");
        }
        if !self.old && whole > 1 {
            return Err("Once");
        }
        Ok(())
    }
}

/// The rules, `off` turned off, beside a producer of the new SDK or an `old` one.
fn run(off: &str, old: bool) -> CheckResult {
    check_safety(&ChunkedDedup {
        last: off != "last",
        wait: off != "wait",
        rest: off != "rest",
        derived: off != "derived",
        old,
    })
}

pub fn cases() -> Vec<Case> {
    let case = |name, expect, run: fn() -> CheckResult| Case {
        name,
        spec: "ChunkedDedup",
        source_file: file!(),
        expect,
        nightly: false,
        run,
    };
    let fails = Some("AckedWhole");
    vec![
        case("chunked/MC_chunked_dedup", None, || run("", false)),
        case("chunked/MC_chunked_dedup_old", None, || run("", true)),
        case("chunked/MC_chunked_dedup_first", fails, || {
            run("last", false)
        }),
        case("chunked/MC_chunked_dedup_no_wait", fails, || {
            run("wait", false)
        }),
        case("chunked/MC_chunked_dedup_rest_sent", fails, || {
            run("rest", false)
        }),
        case("chunked/MC_chunked_dedup_bare_id", fails, || {
            run("derived", true)
        }),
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
        let fails = Some("AckedWhole");
        let want = [
            ("chunked/MC_chunked_dedup", None, 156),
            ("chunked/MC_chunked_dedup_old", None, 702),
            ("chunked/MC_chunked_dedup_first", fails, 49),
            ("chunked/MC_chunked_dedup_no_wait", fails, 132),
            ("chunked/MC_chunked_dedup_rest_sent", fails, 115),
            ("chunked/MC_chunked_dedup_bare_id", fails, 97),
        ];
        assert_eq!(got, want);
    }

    /// Why: which claims of the older epoch the newer one's first batch releases decides what a
    /// node drops, and no count of states tells: the ones past the gap, and none before it.
    #[test]
    fn a_newer_epoch_releases_the_claims_past_the_older_one_s_gap_alone() {
        let model = |last| ChunkedDedup {
            last,
            wait: false,
            rest: true,
            derived: true,
            old: false,
        };
        let second = |last, chunk, log| {
            let sent = |seq, chunk| Flight {
                epoch: 0,
                seq,
                chunk,
                outcome: Outcome::Air,
            };
            let m = model(last);
            let mut s = State::default();
            // (`log`: the batches of the first epoch that were stored)
            for f in log {
                let f: Flight = sent(f, [HEAD, TAIL][f as usize]);
                s.a[0][f.seq as usize] = f.chunk;
                if let Some(k) = m.key(f.chunk, false) {
                    s.window[k] = 1 + f.seq;
                }
            }
            s.flight = vec![Flight {
                epoch: 1,
                ..sent(0, chunk)
            }];
            let mut out = Vec::new();
            m.next(&s, &mut out);
            let stored = |n: &&State| n.flight.iter().any(|f| f.outcome == Outcome::Stored);
            let n = out.iter().find(stored).expect("a step that stores it");
            (n.a[1][0], n.window)
        };
        // the end alone was stored, past a gap: released, claimed by the new epoch's
        assert_eq!(second(true, TAIL, vec![1]), (TAIL, [0, 1 + SEQS as u8]));
        // the start was stored, before the gap: its claim stands
        assert_eq!(second(false, HEAD, vec![0]), (DROPPED, [1, 0]));
    }
}
