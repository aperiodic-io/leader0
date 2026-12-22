//! A Claude Agent SDK session store over two streams: a session's transcript, and its project's
//! index, which says which sessions there are and which was written last. The code is the SDKs'
//! `Leader0SessionStore` (`clients/python/src/leader0_client/claude_agent_sdk.py`,
//! `clients/typescript/gateway/claude-agent-sdk.js`), over the
//! Durable Streams door (`durable.rs` models a producer's batch there).
//!
//! The agent's SDK mirrors its session a batch at a time (`append`): it tries a batch `TRIES`
//! times, then drops it and goes on with the next. A send may be stored and its answer lost, or
//! not stored; the process may be killed anywhere, and another goes on with later batches. A
//! user deletes the session, and the delete may be cut between its steps and asked again.
//!
//! Actions:
//! - `Begin` (`append`): what is left of the batch before is sent first, then this batch's
//!   index record and its entries (`_Log.pending`).
//! - `Send` (`_Log.flush`): the next one goes under its producer's sequence number. The door
//!   answers a stored number with the same bytes as a duplicate, with others as a conflict; a
//!   stream that is not there is created, and numbered from 0 (`_Producer.send`).
//! - `Refuse`: what is left of a batch the SDK dropped is refused for good (400, 409, 413) as it
//!   is settled: it is dropped here too.
//! - `Crash`: the process is killed; the next one is a new producer.
//! - `Elsewhere`: another process writes the session that was deleted: its transcript exists
//!   again, and knows no producer of this process.
//! - `Delete` (`delete`): the transcript is deleted, then the index says so. Another process's, or
//!   this one's, which may still have a batch pending that the SDK dropped, of a session the
//!   index may not name yet.
//!
//! Invariants: `StoredOnce` (a batch is once in the transcript, and once in the index),
//! `InOrder`, `Listed` (the index names a session that holds anything: it can be resumed, and
//! its delete can be asked again), `AckedStored` (a batch whose append returned is in the
//! transcript), `NoConflict` (no append is refused as another's) and `Deleted` (a batch dropped
//! before this process's delete is not stored after it). Rules, a switch each,
//! every one of which off fails:
//! - `index_first`: the index record is stored before the entries. Off: a process killed
//!   between the two leaves a session no listing names.
//! - `identity`: a send names its producer's sequence number. Off: a send repeated after a lost
//!   answer is stored twice.
//! - `same_batch`: a batch given again while it is pending is the pending one
//!   (`_Log.text`). Off: the SDK's retry is a second batch.
//! - `settle`: what is left of a batch the SDK dropped is sent before the next. Off: the next
//!   takes a number that may be stored.
//! - `renew_dropped`: a producer whose send is dropped is a new one from then on. Off: the send may
//!   have been stored, its answer lost, and its number is taken: every batch after is refused.
//! - `renew_unknown`: a producer the stream does not know (400) is a new one, as after a 404. Off:
//!   the session deleted and written elsewhere refuses this process for good.
//! - `delete_drops`: this process's delete drops what is pending, whether the index names the
//!   session or not. Off (only if it does): the next append brings back a batch from before it.
//! - `gone_last`: the index says a session is deleted once its transcript is. Off: a delete cut
//!   between leaves entries nothing names.
//! - `quiet_delete`: no process is writing the session that is deleted. The caller's to keep,
//!   not the code's: off, an append whose record came before the delete stores entries after it.

use crate::checker::{Case, CheckResult, Model, check_safety};

/// Batches the agent's SDK mirrors, and how often it tries each (three, in the SDK).
const BATCHES: u8 = 3;
const TRIES: u8 = 2;
/// Another process's batch (this one's are from 1).
const ELSEWHERE: u8 = 0;

const INDEX: u8 = 0;
const TRANSCRIPT: u8 = 1;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Deleting {
    No,
    /// Its first step is done.
    Half,
}

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
struct State {
    /// The index: a batch's record, or None: the session is deleted.
    index: Vec<Option<u8>>,
    transcript: Vec<u8>,
    /// Whether each stream exists, and what the door holds of the live producer's numbers.
    exists: [bool; 2],
    table: [Vec<u8>; 2],
    /// The process: the batch its SDK is at, its try, whether an append runs and this batch is
    /// among `pending`; what is left to send, and of which batch; its next numbers.
    at: u8,
    tries: u8,
    running: bool,
    taken: bool,
    pending: Vec<(u8, u8)>,
    seqs: [u8; 2],
    deleting: Deleting,
    deletes: u8,
    acked: Vec<u8>,
    conflict: bool,
    elsewhere: bool,
    /// When this process last deleted the session: the batch the SDK was at, and the index's end.
    deleted_at: u8,
    since: u8,
    faults: u8,
}

struct SessionStore {
    index_first: bool,
    identity: bool,
    same_batch: bool,
    settle: bool,
    renew_dropped: bool,
    renew_unknown: bool,
    delete_drops: bool,
    gone_last: bool,
    quiet_delete: bool,
    max_faults: u8,
}

impl SessionStore {
    fn batch(&self, b: u8) -> Vec<(u8, u8)> {
        match self.index_first {
            true => vec![(INDEX, b), (TRANSCRIPT, b)],
            false => vec![(TRANSCRIPT, b), (INDEX, b)],
        }
    }

    /// The door takes the send at the head of `pending`: whether it is stored now.
    fn store(&self, s: &mut State) {
        let (stream, b) = s.pending[0];
        let i = stream as usize;
        if !s.exists[i] {
            // (404: created, and a producer's numbers start again)
            (s.exists[i], s.seqs[i]) = (true, 0);
            s.table[i].clear();
        }
        if self.renew_unknown && s.seqs[i] as usize > s.table[i].len() {
            // (400: its numbers start at 0, those of a new producer)
            s.seqs[i] = 0;
        }
        if s.seqs[i] as usize > s.table[i].len() {
            return s.conflict = true;
        }
        if self.identity {
            match s.table[i].get(s.seqs[i] as usize) {
                Some(&had) if had == b => return,
                Some(_) => return s.conflict = true,
                None => {}
            }
        }
        s.table[i].push(b);
        match stream {
            INDEX => s.index.push(Some(b)),
            _ => s.transcript.push(b),
        }
    }

    fn delete_step(&self, s: &mut State, first: bool) {
        if first == self.gone_last {
            s.transcript.clear();
            s.exists[TRANSCRIPT as usize] = false;
        } else {
            s.index.push(None);
        }
    }
}

impl Model for SessionStore {
    type State = State;

    fn init(&self) -> Vec<State> {
        vec![State {
            index: vec![],
            transcript: vec![],
            exists: [false; 2],
            table: Default::default(),
            at: 1,
            tries: 0,
            running: false,
            taken: false,
            pending: vec![],
            seqs: [0; 2],
            deleting: Deleting::No,
            deletes: 0,
            acked: vec![],
            conflict: false,
            elsewhere: false,
            deleted_at: 0,
            since: 0,
            faults: 0,
        }]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        let fault = s.faults < self.max_faults;
        let quiet = !self.quiet_delete || s.deleting == Deleting::No;
        // Begin(at)
        if !s.running && s.at <= BATCHES && quiet {
            let mut ns = s.clone();
            ns.running = true;
            let mine = s.pending.first().is_some_and(|(_, b)| *b == s.at);
            ns.taken = self.same_batch && mine;
            if !self.settle && !mine {
                ns.pending.clear();
            }
            // Refuse
            if fault && !mine && !ns.pending.is_empty() {
                let mut ns = ns.clone();
                ns.faults += 1;
                for (stream, _) in std::mem::take(&mut ns.pending) {
                    if self.renew_dropped {
                        ns.seqs[stream as usize] = 0;
                        ns.table[stream as usize].clear();
                    }
                }
                out.push(ns);
            }
            out.push(ns);
        }
        if s.running && s.pending.is_empty() {
            let mut ns = s.clone();
            if s.taken {
                // the append returns
                ns.acked.push(s.at);
                (ns.at, ns.tries, ns.running) = (s.at + 1, 0, false);
            } else {
                (ns.pending, ns.taken) = (self.batch(s.at), true);
            }
            out.push(ns);
        } else if s.running {
            // Send: stored and answered
            let mut ns = s.clone();
            self.store(&mut ns);
            let stored = ns.clone();
            let (stream, _) = ns.pending.remove(0);
            ns.seqs[stream as usize] += 1;
            out.push(ns);
            // or its answer lost, or it never came: the append fails, and the SDK tries the
            // batch again, or drops it
            if fault {
                for mut ns in [stored, s.clone()] {
                    ns.faults += 1;
                    (ns.running, ns.tries) = (false, s.tries + 1);
                    if ns.tries == TRIES {
                        (ns.at, ns.tries) = (s.at + 1, 0);
                    }
                    out.push(ns);
                }
            }
        }
        // Crash: another process goes on, with the batches after
        if s.running && fault {
            let mut ns = s.clone();
            ns.faults += 1;
            (ns.at, ns.tries, ns.running, ns.taken) = (s.at + 1, 0, false, false);
            (ns.pending, ns.seqs, ns.table) = (vec![], [0; 2], Default::default());
            out.push(ns);
        }
        // Delete
        let idle = !s.running && s.pending.is_empty();
        let named = matches!(s.index.last(), Some(Some(_)));
        if s.deleting == Deleting::No && s.deletes < 2 {
            let mut ns = s.clone();
            ns.deletes += 1;
            ns.acked.clear();
            if named {
                self.delete_step(&mut ns, true);
                ns.deleting = Deleting::Half;
            }
            // (another process's)
            if named && (idle || !self.quiet_delete) {
                out.push(ns.clone());
            }
            // (this one's)
            if !s.running && (named || !idle) {
                (ns.deleted_at, ns.since) = (s.at, s.index.len() as u8);
                if named || self.delete_drops {
                    (ns.pending, ns.seqs, ns.table) = (vec![], [0; 2], Default::default());
                }
                out.push(ns);
            }
        }
        // Elsewhere
        if s.deletes > 0
            && s.deleting == Deleting::No
            && idle
            && !s.elsewhere
            && !s.exists[TRANSCRIPT as usize]
        {
            let mut ns = s.clone();
            ns.elsewhere = true;
            ns.index.push(Some(ELSEWHERE));
            ns.transcript.push(ELSEWHERE);
            ns.exists[TRANSCRIPT as usize] = true;
            ns.table[TRANSCRIPT as usize].clear();
            out.push(ns);
        }
        if s.deleting == Deleting::Half {
            let mut ns = s.clone();
            self.delete_step(&mut ns, false);
            ns.deleting = Deleting::No;
            out.push(ns);
            if fault {
                let mut ns = s.clone();
                (ns.faults, ns.deleting) = (s.faults + 1, Deleting::No);
                out.push(ns);
            }
        }
    }

    fn check_inv(&self, s: &State, _has_next: bool) -> Result<(), &'static str> {
        if s.conflict {
            return Err("NoConflict");
        }
        let twice = |log: &[u8]| (0..=BATCHES).any(|b| log.iter().filter(|x| **x == b).count() > 1);
        // (a batch whose tries a delete came between is recorded again after it)
        let since = &s.index[s.since as usize..];
        let records: Vec<u8> = since.iter().flatten().copied().collect();
        if twice(&s.transcript) || twice(&records) {
            return Err("StoredOnce");
        }
        if !s.transcript.is_sorted() {
            return Err("InOrder");
        }
        if !s.transcript.is_empty() && !matches!(s.index.last(), Some(Some(_))) {
            return Err("Listed");
        }
        if self.quiet_delete && s.acked.iter().any(|b| !s.transcript.contains(b)) {
            return Err("AckedStored");
        }
        if s.transcript.iter().any(|b| (1..s.deleted_at).contains(b)) {
            return Err("Deleted");
        }
        Ok(())
    }
}

const ALL: SessionStore = SessionStore {
    index_first: true,
    identity: true,
    same_batch: true,
    settle: true,
    renew_dropped: true,
    renew_unknown: true,
    delete_drops: true,
    gone_last: true,
    quiet_delete: true,
    max_faults: 3,
};

/// Every rule on, but the one `off` turns off.
fn run(off: fn(&mut SessionStore)) -> CheckResult {
    let mut m = ALL;
    off(&mut m);
    check_safety(&m)
}

pub fn cases() -> Vec<Case> {
    let case = |name, expect, run| Case {
        name,
        spec: "SessionStore",
        source_file: file!(),
        expect,
        nightly: false,
        run,
    };
    vec![
        case("session_store/MC_store", None, || run(|_| ())),
        case("session_store/MC_store_index_last", Some("Listed"), || {
            run(|m| m.index_first = false)
        }),
        case(
            "session_store/MC_store_no_identity",
            Some("StoredOnce"),
            || run(|m| m.identity = false),
        ),
        case(
            "session_store/MC_store_retry_is_new",
            Some("StoredOnce"),
            || run(|m| m.same_batch = false),
        ),
        case(
            "session_store/MC_store_no_settle",
            Some("NoConflict"),
            || run(|m| m.settle = false),
        ),
        case(
            "session_store/MC_store_dropped_number_kept",
            Some("NoConflict"),
            || run(|m| m.renew_dropped = false),
        ),
        case(
            "session_store/MC_store_unknown_producer_kept",
            Some("NoConflict"),
            || run(|m| m.renew_unknown = false),
        ),
        case(
            "session_store/MC_store_delete_keeps_pending",
            Some("Deleted"),
            || run(|m| m.delete_drops = false),
        ),
        case("session_store/MC_store_gone_first", Some("Listed"), || {
            run(|m| m.gone_last = false)
        }),
        case(
            "session_store/MC_store_delete_while_written",
            Some("Listed"),
            || run(|m| m.quiet_delete = false),
        ),
    ]
}

#[cfg(test)]
mod tests {
    /// Why: `leader0-models pr` runs the configs and `cargo test` does not: these take a few ms,
    /// so a mutant of the model that changes what a config finds, or the states it reaches,
    /// fails a test.
    #[test]
    fn the_session_store_cases_find_what_they_expect() {
        for c in super::cases() {
            let r = (c.run)();
            assert_eq!(r.violated, c.expect, "{}", c.name);
            if c.name == "session_store/MC_store" {
                assert_eq!(r.distinct, 31691, "{}: the states it reaches", c.name);
            }
        }
    }

    /// Why: the config that fails `StoredOnce` need not say which stream it was: a batch twice
    /// in the transcript alone, or in the index alone, is caught.
    #[test]
    fn a_batch_twice_in_one_stream_is_caught() {
        use super::*;
        for (index, transcript) in [(vec![Some(1)], vec![1, 1]), (vec![Some(1); 2], vec![1])] {
            let mut s = ALL.init().remove(0);
            (s.index, s.transcript) = (index, transcript);
            assert_eq!(ALL.check_inv(&s, false), Err("StoredOnce"));
        }
    }
}
