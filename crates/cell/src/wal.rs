//! Raft's log and vote on leader0's log (`leader0_storage::Log`): an entry is a record. It is the
//! node's only copy of the batches: an index (`seg`) and a read (`read`) name a batch by its entry.
//!
//! What a round has to keep is handed off (`Wal::hand`), and a thread writes it (`Writer::write`): what was
//! handed off meanwhile is one group, with one `fdatasync`. Till then the log's readers have it from
//! memory, and the round is not `done`: its node says nothing on the strength of it (the rules are
//! crates/models/src/cell_sync.rs's). Whatever else changes the log writes what is under way
//! first.
use crate::op::u64_at;
use anyhow::{Result, ensure};
use bytes::Bytes;
use leader0_storage::record::Meta;
use leader0_storage::{Config, Log, Lsn, Reader, Sealed, Stats};
use parking_lot::{Mutex, MutexGuard, RwLock};
use raft::eraftpb::{ConfState, Entry, EntryType, HardState, Snapshot};
use raft::{GetEntriesContext, RaftState, Storage, StorageError};
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

/// No entry is at this place or past it: a place is added to, and no log gets near the end of
/// the numbers.
pub const PLACES: u64 = u64::MAX / 2;
const ENTRY: &[u8] = b"e";
/// A change of the cell's members (`ConfChangeV2`).
const CONF: &[u8] = b"c";
/// A vote: its term, its vote and what was committed, in its record's `Meta` (`hard_record`).
const HARD: &[u8] = b"h";
/// The `count` of a vote's record: 2 since cell disk format 2 (`core::DISK`); a build before wrote
/// 1, with the vote in its payload alone.
const HARD_FORMAT: u32 = 2;
/// An entry written again, from a peer: the record it was no longer reads.
const AGAIN: &[u8] = b"r";

/// Entries `idx..idx + n`, all of `term`, at the records from `lsn` on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Run {
    idx: u64,
    lsn: Lsn,
    n: u64,
    term: u64,
}

#[derive(Default)]
struct State {
    runs: Vec<Run>,
    again: HashMap<u64, Lsn>,
    /// The log's end that is under way, each entry with the number of its record: over whatever the runs
    /// have from the first of them on.
    ahead: VecDeque<(u64, Entry)>,
    hard: HardState,
    conf: ConfState,
    /// The entry that Raft is to hand out next (`Store::look`).
    next: Option<Entry>,
    /// Where the runs start if they are none: the place of a snapshot, and its term.
    base: (u64, u64),
}

impl State {
    fn last(&self) -> u64 {
        match self.ahead.back() {
            Some((_, e)) => e.index,
            None => self.synced(),
        }
    }
    /// The last entry that is on the disk and in the log still.
    fn synced(&self) -> u64 {
        let end = self.runs.last().map_or(self.base.0, |r| r.idx + r.n - 1);
        end.min(self.from() - 1)
    }
    /// The first entry under way.
    fn from(&self) -> u64 {
        self.ahead.front().map_or(PLACES, |(_, e)| e.index)
    }
    fn ahead(&self, idx: u64) -> Option<&Entry> {
        let i = idx.checked_sub(self.from())?;
        self.ahead.get(i as usize).map(|(_, e)| e)
    }
    /// Entries from `idx` on are replaced, or new.
    fn cut(&mut self, idx: u64) {
        while self.ahead.back().is_some_and(|(_, e)| e.index >= idx) {
            self.ahead.pop_back();
        }
    }
    /// The oldest entry whose term is known: Raft's log starts after it.
    fn before(&self) -> u64 {
        self.runs
            .first()
            .map_or(self.base.0, |r| if r.idx == 1 { 0 } else { r.idx })
    }
    fn run(&self, idx: u64) -> Option<&Run> {
        let i = self.runs.partition_point(|r| r.idx <= idx);
        let run = self.runs[..i].last().filter(|r| idx < r.idx + r.n);
        run.filter(|_| idx < self.from())
    }
    fn term(&self, idx: u64) -> Option<u64> {
        match idx {
            0 => Some(0),
            _ if idx == self.base.0 && self.runs.first().is_none_or(|r| idx < r.idx) => {
                Some(self.base.1)
            }
            _ => match self.ahead(idx) {
                Some(e) => Some(e.term),
                None => self.run(idx).map(|r| r.term),
            },
        }
    }
    /// Entry `idx` is the record `lsn`: what was there from `idx` on is not in the log.
    fn put(&mut self, idx: u64, term: u64, lsn: Lsn) {
        while let Some(r) = self.runs.last_mut().filter(|r| r.idx + r.n > idx) {
            match r.idx < idx {
                true => r.n = idx - r.idx,
                false => _ = self.runs.pop(),
            }
        }
        self.again.retain(|&i, _| i < idx);
        match self.runs.last_mut() {
            Some(r) if (r.idx + r.n, r.lsn + r.n, r.term) == (idx, lsn, term) => r.n += 1,
            _ => self.runs.push(Run {
                idx,
                lsn,
                n: 1,
                term,
            }),
        }
    }
}

/// What Raft reads in a round for the peers that are behind, half for each of two: so many bytes, each
/// entry counted as `READ` more, for one that is on the disk alone takes a read of its own; and each has
/// what the last round wrote besides, or it would stay behind under enough writes. A leader that reads
/// for longer than its followers' patience is replaced (rule `patience` of `CellFailover`).
pub const AT_ONCE: u64 = 4 << 20;
pub const READ: u64 = 4 << 10;

/// What each peer has in this round, and what is left of it for those that were read for.
#[derive(Default)]
struct Shares {
    each: u64,
    left: HashMap<u64, u64>,
}

/// The peer that Raft reads for, 0 if it does not say. (It does so in what it prints alone: an answer
/// of one peer has it read for the others too)
fn reads_for(of: &GetEntriesContext) -> u64 {
    let s = format!("{of:?}");
    let id = s.split("to: ").nth(1).and_then(|s| s.split(',').next());
    id.and_then(|id| id.parse().ok()).unwrap_or(0)
}

/// The log as Raft and the readers see it, on any thread.
#[derive(Clone)]
pub struct Store {
    reader: Reader,
    state: Arc<RwLock<State>>,
    /// Raft asked for an entry whose record does not read: it is to be had from a peer.
    pub damaged: Arc<AtomicBool>,
    /// Raft is to send no entry for now: none is read for it.
    pub hold: Arc<AtomicBool>,
    shares: Arc<Mutex<Shares>>,
}

impl Store {
    /// The bytes of entry `idx`; none if it is not here (retention took it, or not yet written).
    pub fn entry(&self, idx: u64) -> leader0_storage::Result<Option<Bytes>> {
        if let Some(e) = self.state.read().ahead(idx) {
            return Ok(Some(e.data.clone()));
        }
        match self.lsn_of(idx) {
            Some(lsn) => Ok(self.reader.read(lsn)?.map(|r| r.payload)),
            None => Ok(None),
        }
    }

    /// Its bytes from the disk, whatever is in memory still.
    pub fn on_disk(&self, idx: u64) -> leader0_storage::Result<Option<Bytes>> {
        match self.lsn_of(idx) {
            Some(lsn) => Ok(self.reader.read_disk(lsn)?.map(|r| r.payload)),
            None => Ok(None),
        }
    }

    /// The record that entry `idx` is in.
    fn lsn_of(&self, idx: u64) -> Option<Lsn> {
        let s = self.state.read();
        // (one under way is not in a record yet, whatever the log had there)
        if idx >= s.from() {
            return None;
        }
        let again = s.again.get(&idx).copied();
        again.or_else(|| s.run(idx).map(|r| r.lsn + (idx - r.idx)))
    }

    /// Entry `idx` whole: its term and whether it changes the cell's members too.
    pub fn whole(&self, idx: u64) -> Result<Option<Entry>> {
        let at = {
            let s = self.state.read();
            if let Some(e) = s.ahead(idx) {
                return Ok(Some(e.clone()));
            }
            let of = |r: &Run| (r.term, r.lsn + (idx - r.idx));
            let again = s.again.get(&idx).copied();
            s.run(idx)
                .map(of)
                .map(|(t, first)| (t, first, again.unwrap_or(first)))
        };
        let Some((term, first, lsn)) = at else {
            return Ok(None);
        };
        Ok(self.reader.read(lsn)?.map(|r| {
            // (one written again keeps its kind in its count)
            let conf = r.meta.key == CONF || (first != lsn && r.meta.count == 2);
            let mut e = Entry {
                index: idx,
                term,
                data: r.payload,
                ..Entry::default()
            };
            if conf {
                e.set_entry_type(EntryType::EntryConfChangeV2);
            }
            e
        }))
    }

    /// Whether entry `idx` reads, if it is here. It is Raft's next to hand out, which ends the
    /// process if it does not: so it gets this one, and not what a second read of the disk says.
    pub fn look(&self, idx: u64) -> Result<()> {
        let e = self.whole(idx)?;
        self.state.write().next = e;
        Ok(())
    }

    pub fn first(&self) -> u64 {
        let s = self.state.read();
        match s.runs.first() {
            Some(r) => r.idx.min(s.from()),
            None => s.ahead.front().map_or(u64::MAX, |(_, e)| e.index),
        }
    }

    pub fn last(&self) -> u64 {
        self.state.read().last()
    }

    /// The last entry that is on this disk: what the others may count on.
    pub fn synced(&self) -> u64 {
        self.state.read().synced()
    }

    pub fn term_of(&self, idx: u64) -> Option<u64> {
        self.state.read().term(idx)
    }

    pub fn conf(&self) -> ConfState {
        self.state.read().conf.clone()
    }

    pub fn set_conf(&self, conf: ConfState) {
        self.state.write().conf = conf;
    }

    pub fn hard(&self) -> HardState {
        self.state.read().hard.clone()
    }

    /// `Storage::entries`, for the peer `to`.
    fn read(
        &self,
        low: u64,
        high: u64,
        max: impl Into<Option<u64>>,
        to: Option<u64>,
    ) -> raft::Result<Vec<Entry>> {
        // (what is left out is asked for again: as the peer says that it has what it was sent, or at
        // its next word)
        let left = to.map_or(u64::MAX, |to| {
            let s = self.shares.lock();
            s.left.get(&to).copied().unwrap_or(s.each)
        });
        let later = Err(raft::Error::Store(StorageError::LogTemporarilyUnavailable));
        if to.is_some() && self.hold.load(Ordering::Relaxed) {
            return later;
        }
        if low <= self.state.read().before() {
            return Err(raft::Error::Store(StorageError::Compacted));
        }
        if left == 0 {
            return later;
        }
        let max = max.into().unwrap_or(u64::MAX);
        let (mut out, mut bytes, mut cost) = (vec![], 0, 0);
        // (what goes to a peer may wait: it is not for that)
        let mut next = match to {
            Some(_) => None,
            None => self.state.write().next.take_if(|e| e.index == low),
        };
        for idx in low..high {
            if cost >= left {
                break;
            }
            match next.take().map_or_else(|| self.whole(idx), |e| Ok(Some(e))) {
                Ok(Some(e)) => {
                    // (as Raft counts, or, for what this node applies, as `core::ROUND` does)
                    bytes += e.data.len() as u64 + if to.is_some() { 32 } else { READ };
                    if bytes > max && !out.is_empty() {
                        break;
                    }
                    cost += e.data.len() as u64 + READ;
                    out.push(e);
                }
                Ok(None) => return Err(raft::Error::Store(StorageError::Unavailable)),
                // (the peer is sent what comes before it, and waits for the rest)
                Err(_) if !out.is_empty() => break,
                Err(_) => {
                    self.damaged.store(true, Ordering::Relaxed);
                    let later = StorageError::LogTemporarilyUnavailable;
                    return Err(raft::Error::Store(later));
                }
            }
        }
        if let Some(to) = to {
            self.shares
                .lock()
                .left
                .insert(to, left.saturating_sub(cost));
        }
        Ok(out)
    }
}

impl Storage for Store {
    fn initial_state(&self) -> raft::Result<RaftState> {
        let s = self.state.read();
        Ok(RaftState::new(s.hard.clone(), s.conf.clone()))
    }

    fn entries(
        &self,
        low: u64,
        high: u64,
        max_size: impl Into<Option<u64>>,
        of: GetEntriesContext,
    ) -> raft::Result<Vec<Entry>> {
        self.read(low, high, max_size, of.can_async().then(|| reads_for(&of)))
    }

    fn term(&self, idx: u64) -> raft::Result<u64> {
        let s = self.state.read();
        match s.term(idx) {
            Some(t) => Ok(t),
            None if idx <= s.last() => Err(raft::Error::Store(StorageError::Compacted)),
            None => Err(raft::Error::Store(StorageError::Unavailable)),
        }
    }

    fn first_index(&self) -> raft::Result<u64> {
        Ok(self.state.read().before() + 1)
    }

    fn last_index(&self) -> raft::Result<u64> {
        Ok(self.last())
    }

    /// Where a peer behind this log starts: no state in it, which the peer fetches (`copy`).
    fn snapshot(&self, request: u64, _: u64) -> raft::Result<Snapshot> {
        let s = self.state.read();
        let at = s.hard.commit.max(request).min(s.last());
        let mut snap = Snapshot::default();
        let m = snap.mut_metadata();
        m.index = at;
        m.term = s.term(at).unwrap_or(0);
        *m.mut_conf_state() = s.conf.clone();
        Ok(snap)
    }
}

/// A record under way.
struct Item {
    /// Its number, and that of the round it is of.
    at: u64,
    round: u64,
    rec: (Meta, Bytes),
    /// The entry it is: its place and term.
    entry: Option<(u64, u64)>,
}

/// What of the log is asked for while a write may hold it.
#[derive(Default)]
struct Seen {
    sealed: Vec<Sealed>,
    stats: Stats,
    spare: bool,
}

/// The log, and what is to be written to it, in order (rule `in_order`: one lock, one queue, one file).
pub struct Writer {
    log: Mutex<Log>,
    items: Mutex<VecDeque<Item>>,
    /// The bytes of `items`, and of what is being written.
    pub bytes: AtomicU64,
    state: Arc<RwLock<State>>,
    seen: RwLock<Seen>,
    /// The last round that is on the disk, with all before it.
    done: AtomicU64,
    /// A write failed: none after it is made (rule `fail_stops`). And why, till the loop asks.
    failed: AtomicBool,
    fault: Mutex<Option<anyhow::Error>>,
    /// How long each sync took that is not counted yet, whichever thread made it.
    took: Mutex<Vec<Duration>>,
    /// The largest group written at once.
    most: usize,
}

/// A write under way: unless it is forgotten, it failed.
struct Fails<'a>(&'a AtomicBool);

impl Drop for Fails<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

impl Writer {
    /// Writes a group of what is under way, and returns with it on disk; false if there is nothing to
    /// write. A failure is the loop's to hear of (`Wal::done`).
    pub fn write(&self) -> bool {
        self.group(&mut self.log.lock())
    }

    fn group(&self, log: &mut Log) -> bool {
        let (mut group, mut of, mut bytes) = (vec![], vec![], 0);
        let (mut round, mut took) = (None, 0);
        {
            let mut items = self.items.lock();
            if self.failed.load(Ordering::Acquire) {
                items.clear();
                return false;
            }
            while let Some(i) = items.front() {
                // (more than one group takes, or than a small segment does: several, in order)
                let len = i.entry.map_or(0, |_| i.rec.1.len() + 256);
                if bytes > 0 && bytes + len > self.most {
                    break;
                }
                let i = items.pop_front().expect("just seen");
                bytes += len;
                took = i.at;
                // (the round is done if none of it is left)
                if items.front().is_none_or(|n| n.round != i.round) {
                    round = Some(i.round);
                }
                group.push(i.rec);
                of.push(i.entry);
            }
        }
        if took == 0 {
            return false;
        }
        // (as this goes, before the log's lock does: a panic took the group along)
        let fails = Fails(&self.failed);
        let began = crate::node::now();
        let lsn = match log.append_bytes(&group) {
            Ok(lsn) => lsn,
            Err(e) => {
                *self.fault.lock() = Some(e.into());
                return false;
            }
        };
        self.took.lock().push(crate::node::now() - began);
        let mut s = self.state.write();
        for (of, lsn) in of.into_iter().zip(lsn..) {
            if let Some((idx, term)) = of {
                s.put(idx, term, lsn);
            }
        }
        while s.ahead.front().is_some_and(|(at, _)| *at <= took) {
            s.ahead.pop_front();
        }
        drop(s);
        self.see(log);
        self.bytes.fetch_sub(bytes as u64, Ordering::AcqRel);
        if let Some(n) = round {
            self.done.store(n, Ordering::Release);
        }
        std::mem::forget(fails);
        true
    }

    /// As after a write that failed.
    #[cfg(test)]
    pub fn fail(&self) {
        *self.fault.lock() = Some(anyhow::anyhow!("the disk is gone"));
        self.failed.store(true, Ordering::Release);
    }

    fn see(&self, log: &Log) {
        let stats = log.stats();
        let (spare, mut seen) = (log.spare_ready(), self.seen.write());
        // (what is listed changes with a segment that ends or goes alone)
        if (stats.segments, stats.room) != (seen.stats.segments, seen.stats.room) {
            seen.sealed = log.segments().0;
        }
        (seen.stats, seen.spare) = (stats, spare);
    }
}

pub struct Wal {
    /// What the thread that writes has of it.
    pub writer: Arc<Writer>,
    pub store: Store,
    /// The rounds handed off, and the records.
    round: u64,
    at: u64,
    /// What was written since the round began, as `AT_ONCE` counts.
    wrote: u64,
}

impl Wal {
    /// The log in `cfg`'s directory. `conf`, `base`: the cell's members at the newest snapshot
    /// of the table, and its place and term.
    pub fn open(mut cfg: Config, conf: ConfState, base: (u64, u64)) -> Result<Wal> {
        // (what goes out after a write counts on it: a vote has no other copy)
        cfg.flush_delay_ms = 0;
        let most = (cfg.segment_size as usize / 2).min(9 << 20);
        let log = Log::open(cfg)?;
        let reader = log.reader();
        let mut s = State {
            conf,
            base,
            ..State::default()
        };
        let mut from = log.first_lsn();
        let mut vote = None;
        loop {
            let es = reader.entries(from, 1 << 16)?;
            let Some(last) = es.last() else { break };
            from = last.lsn + 1;
            for e in es {
                let m = &e.meta;
                match &m.key[..] {
                    ENTRY | CONF => {
                        ensure!(
                            m.first_seq < PLACES,
                            "corrupt: an entry at place {} in the log",
                            m.first_seq
                        );
                        s.put(m.first_seq, m.tag, e.lsn);
                        s.hard.commit = s.hard.commit.max(m.accept_ms);
                    }
                    AGAIN => _ = s.again.insert(m.first_seq, e.lsn),
                    // (from the index alone: a segment cut short or damaged past it does not
                    // take the vote with it, and only the newest one, by its place in the log, counts)
                    HARD => {
                        let v = vote_of(m).ok_or_else(|| {
                            anyhow::anyhow!(
                                "corrupt: a vote's record of another format ({}) in the log",
                                m.count
                            )
                        })?;
                        if vote.is_none_or(|(at, _)| at < e.lsn) {
                            vote = Some((e.lsn, v));
                        }
                    }
                    k => anyhow::bail!("corrupt: a record of an unknown kind {k:?} in the log"),
                }
            }
        }
        if let Some((_, (term, vote, commit))) = vote {
            (s.hard.term, s.hard.vote) = (term, vote);
            s.hard.commit = s.hard.commit.max(commit);
        }
        // (a hole: entries a peer's copy or a torn write left out)
        for w in s.runs.windows(2) {
            ensure!(
                w[0].idx + w[0].n == w[1].idx,
                "corrupt: the log goes from entry {} to {}",
                w[0].idx + w[0].n - 1,
                w[1].idx
            );
        }
        s.hard.commit = s.hard.commit.max(base.0).min(s.last());
        s.hard.term = s.hard.term.max(s.term(s.last()).unwrap_or(0));
        let state = Arc::new(RwLock::new(s));
        let store = Store {
            reader,
            state: state.clone(),
            damaged: Arc::default(),
            hold: Arc::default(),
            shares: Arc::default(),
        };
        let writer = Writer {
            seen: RwLock::new(Seen {
                sealed: log.segments().0,
                stats: log.stats(),
                spare: log.spare_ready(),
            }),
            log: Mutex::new(log),
            items: Mutex::default(),
            bytes: AtomicU64::new(0),
            state,
            done: AtomicU64::new(0),
            failed: AtomicBool::new(false),
            fault: Mutex::default(),
            took: Mutex::default(),
            most,
        };
        Ok(Wal {
            writer: Arc::new(writer),
            store,
            round: 0,
            at: 0,
            wrote: 0,
        })
    }

    /// The last round whose write is on the disk, with all before it (rule `told`): an error once one
    /// failed.
    pub fn done(&self) -> Result<u64> {
        if self.writer.failed.load(Ordering::Acquire) {
            let e = self.writer.fault.lock().take();
            return Err(e.unwrap_or_else(|| anyhow::anyhow!("a write of the log failed")));
        }
        Ok(self.writer.done.load(Ordering::Acquire))
    }

    /// Whether there is news of round `n`: it is on the disk, or a write failed.
    pub fn over(&self, n: u64) -> bool {
        self.writer.failed.load(Ordering::Acquire) || self.writer.done.load(Ordering::Acquire) >= n
    }

    /// The largest group written at once.
    pub fn most(&self) -> usize {
        self.writer.most
    }

    pub fn next_lsn(&self) -> Lsn {
        self.store.reader.next_lsn()
    }

    /// How many rounds are under way.
    pub fn under_way(&self) -> u64 {
        self.round - self.writer.done.load(Ordering::Acquire)
    }

    /// The bytes of the entries under way: no disk has them yet.
    pub fn owes(&self) -> u64 {
        self.writer.bytes.load(Ordering::Acquire)
    }

    /// The log with nothing under way: what is, is written here.
    fn still(&self) -> Result<MutexGuard<'_, Log>> {
        let mut log = self.writer.log.lock();
        while self.writer.group(&mut log) {}
        self.done()?;
        Ok(log)
    }

    /// Returns once all that was handed off is on the disk.
    pub fn wait(&self) -> Result<()> {
        self.still().map(drop)
    }

    /// How long the syncs took that it was not asked of yet.
    pub fn took(&self) -> Vec<Duration> {
        std::mem::take(&mut self.writer.took.lock())
    }

    /// As the log is now, or was at its last write if one is being made.
    fn seen<T>(&self, of: impl FnOnce(&Seen) -> T) -> T {
        if let Some(log) = self.writer.log.try_lock() {
            self.writer.see(&log);
        }
        of(&self.writer.seen.read())
    }

    pub fn sealed(&self) -> Vec<Sealed> {
        self.seen(|s| s.sealed.clone())
    }

    pub fn stats(&self) -> Stats {
        self.seen(|s| s.stats.clone())
    }

    /// A round begins (`AT_ONCE`). What a large one allowed goes by halves: the answers to what it sent
    /// come in the next few.
    pub fn round(&mut self) {
        let wrote = std::mem::take(&mut self.wrote);
        let mut s = self.store.shares.lock();
        s.each = (AT_ONCE / 2 + wrote).max(s.each / 2);
        s.left.clear();
    }

    /// Writes what a round of Raft has to keep, and returns with it on disk (`hand`).
    pub fn write(
        &mut self,
        entries: &[Entry],
        hard: Option<&HardState>,
        commit: u64,
        keep: bool,
    ) -> Result<()> {
        self.hand(entries, hard, commit, keep);
        self.wait()
    }

    /// Hands off what a round of Raft has to keep, and returns its number: the entries, and the vote if it
    /// changed. `commit` goes with them, for a restart to know what is committed. `keep`: it is to be
    /// known for certain (a change of members was applied), entries or none.
    pub fn hand(
        &mut self,
        entries: &[Entry],
        hard: Option<&HardState>,
        commit: u64,
        keep: bool,
    ) -> u64 {
        let (round, mut at) = (self.round + 1, self.at);
        let mut item = |rec, entry| {
            at += 1;
            Item {
                at,
                round,
                rec,
                entry,
            }
        };
        let cost = |e: &Entry| e.data.len() as u64 + READ;
        self.wrote += entries.iter().map(cost).sum::<u64>();
        let mut items = Vec::with_capacity(entries.len() + 1);
        let mut s = self.store.state.write();
        let mut h = hard.unwrap_or(&s.hard).clone();
        h.commit = h.commit.max(s.hard.commit).max(commit);
        if keep || (h.term, h.vote) != (s.hard.term, s.hard.vote) {
            // (it may be there without the entries: it says nothing of what they replace)
            let mut of = h.clone();
            of.commit = of
                .commit
                .min(entries.first().map_or(PLACES, |e| e.index - 1));
            items.push(item(hard_record(&of), None));
        }
        if let Some(e) = entries.first() {
            s.cut(e.index);
        }
        for e in entries {
            let key = match e.get_entry_type() {
                EntryType::EntryNormal => ENTRY,
                _ => CONF,
            };
            let m = Meta {
                key: key.into(),
                first_seq: e.index,
                count: 1,
                tag: e.term,
                time_ms: time_of(e),
                accept_ms: commit,
            };
            let i = item((m, e.data.clone()), Some((e.index, e.term)));
            s.ahead.push_back((i.at, e.clone()));
            items.push(i);
        }
        if let Some(h) = hard {
            s.hard = h.clone();
        }
        s.hard.commit = s.hard.commit.max(commit);
        drop(s);
        self.at = at;
        let bytes: usize = entries.iter().map(|e| e.data.len() + 256).sum();
        self.writer.bytes.fetch_add(bytes as u64, Ordering::AcqRel);
        // (one with nothing to keep is done as those before it are)
        self.round += !items.is_empty() as u64;
        self.writer.items.lock().extend(items);
        self.round
    }

    /// Entry `e` from a peer, in place of the record of it that does not read.
    pub fn again(&mut self, e: &Entry) -> Result<()> {
        let mut log = self.still()?;
        ensure!(
            self.store.term_of(e.index) == Some(e.term),
            "a peer's entry {} is of another term",
            e.index
        );
        // (a start refuses a last segment with damage before its end: it is to be none by then)
        let sealed = self.store.reader.sealed().last().map_or(0, |s| s.1);
        // (no spare ready, or no room for one more: it is asked for again)
        let had = self.store.lsn_of(e.index);
        if had.is_some_and(|lsn| lsn >= sealed) && !(log.spare_ready() && self.seal(&mut log)?) {
            return Ok(());
        }
        let conf = e.get_entry_type() != EntryType::EntryNormal;
        let m = Meta {
            key: AGAIN.into(),
            first_seq: e.index,
            count: 1 + conf as u32,
            tag: e.term,
            time_ms: time_of(e),
            accept_ms: 0,
        };
        let lsn = log.append_bytes(&[(m, e.data.clone())])?;
        self.store.state.write().again.insert(e.index, lsn);
        Ok(())
    }

    /// Drops the segments whose every entry is below `to`: the oldest ones, whole.
    pub fn drop_to(&mut self, to: u64) -> Result<()> {
        let mut log = self.still()?;
        let end = {
            let s = self.store.state.read();
            match s.run(to) {
                Some(r) => r.lsn + (to - r.idx),
                None => return Ok(()),
            }
        };
        let (sealed, _) = log.segments();
        if sealed.first().is_none_or(|s| s.end > end) {
            return Ok(());
        }
        // (the vote may be in a segment that goes)
        log.append_bytes(&[hard_record(&self.store.hard())])?;
        // (no file is kept to write the next segment to: it has all that is to be gone, for as long as
        // a quiet cell needs none)
        let (floor, files) = log.begin_drop(end, false)?;
        files.finish()?;
        let mut s = self.store.state.write();
        while let Some(r) = s.runs.first_mut().filter(|r| r.lsn < floor) {
            let gone = (floor - r.lsn).min(r.n);
            if gone == r.n {
                s.runs.remove(0);
                continue;
            }
            (r.idx, r.lsn, r.n) = (r.idx + gone, r.lsn + gone, r.n - gone);
        }
        s.again.retain(|_, lsn| *lsn >= floor);
        drop(s);
        // (as many as before, if the vote began one)
        self.writer.seen.write().sealed = log.segments().0;
        self.writer.see(&log);
        Ok(())
    }

    /// How many segments a log that ends at entry `idx` has still to begin, to come to this one's end.
    pub fn past(&self, idx: u64) -> usize {
        let lsn = {
            let s = self.store.state.read();
            match s.ahead(idx) {
                Some(_) => return 0,
                None => s.run(idx).map_or(0, |r| r.lsn + (idx - r.idx)),
            }
        };
        self.seen(|l| l.sealed.iter().filter(|s| s.end > lsn).count())
    }

    /// Where retention would drop to: the first entry past the oldest segments that go for the
    /// log to be within `max_bytes`, and to hold none whose newest record is before `min_time`.
    /// An entry before that lets all before it go, whatever times those have (rule `drop_through`).
    pub fn retire(&self, max_bytes: Option<u64>, min_time: Option<u64>) -> Option<u64> {
        let (segs, mut left) = self.seen(|s| (s.sealed.clone(), s.stats.log_bytes));
        // (`Log::retirable`)
        let goes = |s: &&Sealed| {
            let by_size = max_bytes.is_some_and(|m| left > m);
            left -= s.bytes;
            by_size || min_time.is_some_and(|t| s.max_time < t)
        };
        let n = segs.iter().take_while(goes).count();
        let min = min_time.unwrap_or(0);
        let by_age = (n + 1..=segs.len())
            .rev()
            .filter(|&n| segs[n - 1].max_time < min);
        // (the entry itself is asked: a segment may have none with a time, or old ones once more)
        let old = |to: &u64| {
            let e = self.store.whole(to - 1).ok().flatten();
            e.is_some_and(|e| (1..min).contains(&time_of(&e)))
        };
        by_age
            .filter_map(|n| self.after(n))
            .find(old)
            .or_else(|| self.after(n))
    }

    /// Whether `end` has a file ready to go on in: to make one takes long.
    pub fn may_end(&self) -> bool {
        self.seen(|s| s.spare)
    }

    /// Ends the last segment now, though it is not full. False: the log has no room for one more.
    pub fn end(&mut self) -> Result<bool> {
        self.seal(&mut *self.still()?)
    }

    fn seal(&self, log: &mut Log) -> Result<bool> {
        match log.seal_active() {
            Err(leader0_storage::Error::Full(_)) => return Ok(false),
            r => r?,
        };
        self.writer.see(log);
        Ok(true)
    }

    /// The time of the first entry in the last segment that has one and is `lasts`.
    pub fn begun(&self, lasts: impl Fn(&[u8]) -> bool) -> Option<u64> {
        let first = match self.sealed().len() {
            0 => self.store.first(),
            n => self.after(n)?,
        };
        // (one that does not read is fetched later: it says no time)
        (first..=self.store.last())
            .filter_map(|i| self.store.whole(i).ok()?)
            .find(|e| time_of(e) > 0 && lasts(&e.data))
            .map(|e| time_of(&e))
    }

    /// How many segments of `size` bytes at most have all that the sealed ones have. (None takes more than
    /// half of one, so each but the last is half full at least)
    pub fn packed(&self, size: u64) -> u64 {
        let sealed = self.sealed();
        let bytes: u64 = sealed.iter().map(|s| s.bytes).sum();
        (sealed.len() as u64).min(2 * bytes / size + 1)
    }

    /// The first entry past the `n` oldest segments: the next one to come, if they have all there are
    /// (what drops them is an entry itself). None: there are fewer.
    pub fn after(&self, n: usize) -> Option<u64> {
        let end = self.seen(|s| Some(s.sealed.get(n.checked_sub(1)?)?.end))?;
        let s = self.store.state.read();
        let r = s.runs.iter().find(|r| r.lsn + r.n > end);
        let at = r.map_or(s.last() + 1, |r| r.idx + end.saturating_sub(r.lsn));
        Some(at.min(s.from()))
    }
}

/// When entry `e` was accepted: a change of members has no time.
fn time_of(e: &Entry) -> u64 {
    let op = e.get_entry_type() == EntryType::EntryNormal;
    u64_at(&e.data, 0).filter(|_| op).unwrap_or(0)
}

/// A vote's record: all of it is in its `Meta`, which the segment's index holds as well as the
/// record's header (the term is its tag, the vote its `first_seq`, what was committed its
/// `accept_ms`), so a start reads it from the index and a segment cut short does not lose it.
/// A vote's record's `Meta`, as the index or a record's header gave it back: its term, its vote
/// and what was committed. None: one of another format (`hard_record`).
fn vote_of(m: &Meta) -> Option<(u64, u64, u64)> {
    (m.count == HARD_FORMAT).then_some((m.tag, m.first_seq, m.accept_ms))
}

fn hard_record(h: &HardState) -> (Meta, Bytes) {
    let m = Meta {
        key: HARD.into(),
        first_seq: h.vote,
        count: HARD_FORMAT,
        tag: h.term,
        time_ms: 0,
        accept_ms: h.commit,
    };
    (m, Bytes::new())
}

#[cfg(test)]
mod model {
    use super::*;
    use proptest::prelude::*;

    fn entry(index: u64, term: u64, len: usize) -> Entry {
        let data = vec![index as u8 ^ term as u8; len].into();
        Entry {
            index,
            term,
            data,
            ..Entry::default()
        }
    }

    /// Why: a node whose log has nothing past its newest snapshot is at that snapshot: were it at
    /// entry 0, it would not start ("the log ends before a snapshot does"), and Raft would ask
    /// for entries from the beginning.
    #[test]
    fn an_empty_log_is_at_its_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = Config {
            segment_size: 1 << 20,
            spares: 0,
            ..Config::new(dir.path().join("log"))
        };
        let wal = Wal::open(cfg, ConfState::default(), (7, 3)).unwrap();
        assert_eq!((wal.store.last(), wal.store.term_of(7)), (7, Some(3)));
    }

    #[derive(Clone, Debug)]
    enum Do {
        /// Entries from `back` before the end, of a term `up` above the last: what a new leader
        /// makes a follower replace.
        Write {
            back: u64,
            n: u64,
            up: u64,
            vote: bool,
            len: usize,
            /// It is not waited for.
            hand: bool,
        },
        Again {
            at: u64,
        },
        Drop {
            at: u64,
        },
        /// The thread that writes comes to a group.
        Land,
        Restart,
    }

    proptest! {
        #![proptest_config(ProptestConfig { cases: 64, ..Default::default() })]
        /// Why: Raft is right only if the disk gives back what it was told is on it: the vote,
        /// and the last entry written at each place, whatever was dropped or written twice. What
        /// is under way reads as if it were there; a crash leaves the rounds that are done, and of the
        /// next a beginning (rules `told`, `in_order`).
        #[test]
        fn it_is_the_entries_and_the_vote_written_last(steps in prop::collection::vec(prop_oneof![
            6 => (0u64..4, 0u64..5, 0u64..2, any::<bool>(), 8usize..6000, any::<bool>()).prop_map(
                |(back, n, up, vote, len, hand)| Do::Write { back, n, up, vote, len, hand }),
            3 => Just(Do::Land),
            1 => (0u64..40).prop_map(|at| Do::Again { at }),
            1 => (0u64..40).prop_map(|at| Do::Drop { at }),
            1 => Just(Do::Restart),
        ], 1..40)) {
            let dir = tempfile::tempdir().unwrap();
            let cfg = || Config { segment_size: 32 << 10, spares: 0, ..Config::new(dir.path()) };
            let mut wal = Wal::open(cfg(), ConfState::default(), (0, 0)).unwrap();
            // what is to be there: entry i at i - 1; the vote; where drops may have gone to
            let (mut log, mut hard, mut floor) = (Vec::<Entry>::new(), (0, 0), 1);
            // and as each round left it: its first new entry too
            let mut was = vec![(log.clone(), hard, 0)];
            for s in steps {
                match s {
                    Do::Write { back, n, up, vote, len, hand } => {
                        let at = (log.len() as u64).saturating_sub(back).max(floor) + 1;
                        let at = at.min(log.len() as u64 + 1);
                        // (two entries of one place and one term are one entry: what replaces another is of a later)
                        let term = hard.0 + up.max((n > 0 && at <= log.len() as u64) as u64);
                        log.truncate(at as usize - 1);
                        let new: Vec<_> = (at..at + n).map(|i| entry(i, term, len)).collect();
                        log.extend(new.clone());
                        hard = (term, if vote || term > hard.0 { term % 3 } else { hard.1 });
                        let h = HardState { term: hard.0, vote: hard.1, ..HardState::default() };
                        // (a leader replaces what it means to add to)
                        if n == 0 {
                            log = was.last().unwrap().0.clone();
                        }
                        // (a round with nothing to keep is the one before it)
                        if n > 0 || hard != was.last().unwrap().1 {
                            was.push((log.clone(), hard, at));
                        }
                        match hand {
                            true => prop_assert_eq!(wal.hand(&new, Some(&h), 0, false), was.len() as u64 - 1),
                            false => wal.write(&new, Some(&h), 0, false).unwrap(),
                        }
                        prop_assert!(hand || wal.under_way() == 0);
                    }
                    Do::Land => {
                        let (more, before) = (wal.under_way() > 0, wal.done().unwrap());
                        prop_assert_eq!(wal.writer.write(), more);
                        // (a group may be a part of a round, and has several if they are small)
                        prop_assert!(wal.done().unwrap() >= before);
                        prop_assert_eq!(wal.owes() > 0 , wal.store.synced() < wal.store.last());
                    }
                    Do::Again { at } => if let Some(e) = log.get(at as usize).filter(|e| e.index >= wal.store.first()) {
                        wal.again(e).unwrap();
                    }
                    Do::Drop { at } => {
                        let at = at.min(log.len() as u64);
                        wal.drop_to(at).unwrap();
                        floor = floor.max(at);
                    }
                    Do::Restart => {
                        let done = wal.done().unwrap() as usize;
                        drop(wal);
                        wal = Wal::open(cfg(), ConfState::default(), (0, 0)).unwrap();
                        let (l, h, _) = was[done].clone();
                        let mut may = vec![(l.clone(), h)];
                        if let Some((next, h, at)) = was.get(done + 1) {
                            may.extend((at - 1..=next.len() as u64).map(|to| {
                                let new = to >= *at;
                                (if new { next[..to as usize].to_vec() } else { l.clone() }, *h)
                            }));
                        }
                        let end = wal.store.last();
                        let is = |i: &(Vec<Entry>, (u64, u64))| {
                            let h = wal.store.hard();
                            i.0.len() as u64 == end && i.0.last().map(|e| e.term) == wal.store.term_of(end)
                                .filter(|_| end > 0) && i.1 == (h.term, h.vote)
                        };
                        let got = may.into_iter().find(is);
                        prop_assert!(got.is_some(), "the disk ends at {end}, after round {done}");
                        (log, hard) = got.unwrap();
                        was = vec![(log.clone(), hard, 0)];
                    }
                }
                let st = &wal.store;
                prop_assert_eq!(st.last(), log.len() as u64);
                prop_assert_eq!((st.hard().term, st.hard().vote), hard);
                let first = st.first_index().unwrap();
                prop_assert!(first <= floor + 1, "{} past {}", first, floor);
                for e in log.iter().filter(|e| e.index + 1 >= first) {
                    prop_assert_eq!(st.term(e.index).unwrap(), e.term);
                }
                if first <= st.last() {
                    let got = st.entries(first, st.last() + 1, None, GetEntriesContext::empty(false)).unwrap();
                    prop_assert_eq!(&got[..], &log[first as usize - 1..]);
                }
            }
        }
    }

    /// Why: a disk that failed once may have lost what it said it took, and what follows it in the file
    /// is past a hole. So nothing after it is ever said to be done (rule `fail_stops`).
    #[test]
    fn nothing_is_done_after_a_write_that_failed() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = Config::new(dir.path().join("log"));
        let fails = Arc::new(AtomicBool::new(false));
        cfg.failpoints.data_sync_error_once = Some(fails.clone());
        let mut wal = Wal::open(cfg, ConfState::default(), (0, 0)).unwrap();
        wal.hand(&[entry(1, 1, 100)], None, 0, false);
        assert!(wal.writer.write() && !wal.writer.write());
        assert_eq!((wal.done().unwrap(), wal.store.synced()), (1, 1));
        fails.store(true, Ordering::Release);
        wal.hand(&[entry(2, 1, 100)], None, 0, false);
        assert!(!wal.writer.write());
        wal.hand(&[entry(3, 1, 100)], None, 0, false);
        assert!(!wal.writer.write());
        assert_eq!((wal.under_way(), wal.store.synced()), (2, 1));
        assert!(wal.done().is_err() && wal.done().is_err() && wal.wait().is_err());
    }

    /// Why: the loop hands off and reads while the thread writes: an entry is there at every moment, from
    /// memory or the disk, and is the newest one of its place.
    #[test]
    fn an_entry_reads_while_it_is_written() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = Config {
            segment_size: 256 << 10,
            ..Config::new(dir.path().join("log"))
        };
        let mut wal = Wal::open(cfg, ConfState::default(), (0, 0)).unwrap();
        let (tx, rx) = std::sync::mpsc::channel::<()>();
        let w = wal.writer.clone();
        let t = std::thread::spawn(move || {
            while rx.recv().is_ok() {
                while w.write() {}
            }
        });
        for i in 1..400u64 {
            // (every other round replaces the entry before it too)
            let from = (i - (i % 2)).max(1);
            let es: Vec<_> = (from..=i).map(|n| entry(n, i, 500)).collect();
            let n = wal.hand(&es, None, 0, false);
            tx.send(()).unwrap();
            for back in 0..5 {
                let idx = i.saturating_sub(back).max(1);
                let e = wal.store.whole(idx).unwrap().unwrap();
                let term = wal.store.term_of(idx).unwrap();
                assert_eq!(
                    (e.index, e.term, e.data[0]),
                    (idx, term, idx as u8 ^ term as u8)
                );
                assert_eq!(
                    term,
                    if idx == i {
                        i
                    } else {
                        idx + (idx % 2 == 0) as u64
                    }
                );
                assert_eq!(wal.store.entry(idx).unwrap().unwrap(), e.data);
            }
            assert!(wal.done().unwrap() <= n && wal.store.last() == i);
        }
        wal.wait().unwrap();
        assert_eq!((wal.done().unwrap(), wal.owes()), (399, 0));
        drop(tx);
        t.join().unwrap();
    }

    /// Why: a vote, an answer to the leader and an acknowledgement go out when `write` returns,
    /// so the group is on disk then, whatever today's node is told of write caching.
    #[test]
    fn a_write_is_synced_whatever_the_config_says_of_caching() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = Config {
            flush_delay_ms: 60_000,
            ..Config::new(dir.path().join("log"))
        };
        let mut wal = Wal::open(cfg, ConfState::default(), (0, 0)).unwrap();
        let before = wal.stats().syncs;
        wal.write(&[entry(1, 1, 100)], None, 0, false).unwrap();
        assert!(wal.stats().syncs > before);
    }

    /// Why: a thread that ends in the middle of a write takes the group along, and the loop writes what
    /// comes next itself. Were that said to be done, so would be what no disk has (rule `fail_stops`).
    /// (A release build counts on past the last place: nothing there ends the thread.)
    #[cfg(debug_assertions)]
    #[test]
    fn nothing_is_done_after_a_write_that_did_not_end() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = Config::new(dir.path().join("log"));
        let mut wal = Wal::open(cfg, ConfState::default(), (0, 0)).unwrap();
        // (no count goes past the last place: the second one there ends the thread)
        for _ in 0..2 {
            wal.hand(&[entry(u64::MAX, 1, 100)], None, 0, false);
        }
        let w = wal.writer.clone();
        assert!(std::thread::spawn(move || w.write()).join().is_err());
        assert!(wal.over(1));
        wal.hand(&[entry(1, 1, 100)], None, 0, false);
        assert!(wal.wait().is_err() && wal.done().is_err());
        assert_eq!(wal.under_way(), 3);
    }

    /// Why: a scrub compares what the disk has with a peer's. While a round replaces an entry that was
    /// repaired, the disk has the one that goes, which would pass for damage or be given to a peer.
    #[test]
    fn a_replaced_entry_is_not_read_from_the_disk() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = Config {
            segment_size: 32 << 10,
            ..Config::new(dir.path().join("log"))
        };
        let mut wal = Wal::open(cfg, ConfState::default(), (0, 0)).unwrap();
        wal.hand(&[entry(1, 1, 100)], None, 0, false);
        assert!(wal.store.on_disk(1).unwrap().is_none() && wal.writer.write());
        // (it waits for a spare segment)
        while !wal.store.state.read().again.contains_key(&1) {
            wal.again(&entry(1, 1, 100)).unwrap();
        }
        assert!(wal.store.on_disk(1).unwrap().is_some());
        wal.hand(&[entry(1, 2, 100)], None, 0, false);
        assert!(wal.store.on_disk(1).unwrap().is_none());
    }

    /// Why: the vote of a round may be on the disk without its first entry. Were the place committed
    /// with it past that one, a start would take what the round replaces for committed.
    #[test]
    fn a_vote_commits_nothing_that_its_round_replaces() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = Config {
            segment_size: 32 << 10,
            spares: 0,
            ..Config::new(dir.path())
        };
        let mut wal = Wal::open(cfg.clone(), ConfState::default(), (0, 0)).unwrap();
        let len = wal.writer.most - 256;
        wal.hand(&[entry(1, 1, len)], None, 0, false);
        let hard = HardState {
            term: 2,
            ..HardState::default()
        };
        wal.hand(&[entry(1, 2, len)], Some(&hard), 1, false);
        assert!(wal.writer.write());
        drop(wal);
        let wal = Wal::open(cfg, ConfState::default(), (0, 0)).unwrap();
        let h = wal.store.hard();
        assert_eq!((h.term, h.commit), (2, 0), "{:?}", wal.store.term_of(1));
    }

    /// Why: a drop writes the vote again, which may begin a segment as another goes: as many as there
    /// were, and not the same. Retention goes by what is listed.
    #[test]
    fn a_drop_lists_the_segments_that_are_there() {
        let mut began = 0;
        for len in (0..500).step_by(20) {
            let dir = tempfile::tempdir().unwrap();
            let cfg = Config {
                segment_size: 32 << 10,
                spares: 0,
                ..Config::new(dir.path())
            };
            let mut wal = Wal::open(cfg, ConfState::default(), (0, 0)).unwrap();
            for at in 1..=4 {
                wal.write(&[entry(at, 1, 14_000)], None, 0, false).unwrap();
            }
            let last = [entry(5, 1, 14_000), entry(6, 1, 14_000)];
            wal.write(&last, None, 0, false).unwrap();
            let last = [entry(7, 1, len)];
            wal.write(&last, None, 0, false).unwrap();
            let had = wal.stats().segments;
            wal.drop_to(3).unwrap();
            began += (wal.stats().segments == had) as u32;
            let is = wal.writer.log.lock().segments().0;
            let of = |l: &[Sealed]| l.iter().map(|s| s.end).collect::<Vec<_>>();
            assert_eq!(of(&wal.sealed()), of(&is), "{len}");
        }
        assert!(began > 0);
    }

    /// Why: an entry of more than one group takes is a group of its own: were it left for the next one,
    /// it and all after it would never be written. And what fits in one group is synced once.
    #[test]
    fn a_group_takes_what_it_may_and_one_entry_at_least() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = Config {
            segment_size: 32 << 10,
            spares: 0,
            ..Config::new(dir.path())
        };
        let mut wal = Wal::open(cfg, ConfState::default(), (0, 0)).unwrap();
        let of = |at, len| entry(at, 1, len);
        let most = wal.writer.most;
        let mut syncs = |e: &[Entry]| {
            wal.took();
            wal.write(e, None, 0, false).unwrap();
            assert_eq!(wal.store.last(), e.last().unwrap().index);
            wal.took().len()
        };
        assert_eq!(syncs(&[of(1, most + 1000)]), 1);
        assert_eq!(syncs(&[of(2, most / 2 - 256), of(3, most / 2 - 256)]), 1);
        assert_eq!(syncs(&[of(4, most / 2 - 256), of(5, most / 2 - 255)]), 2);
    }

    proptest! {
        #![proptest_config(ProptestConfig { cases: 128, ..Default::default() })]
        /// Why: an old stamp lets all before it go, for they are older; that is all that may. An
        /// entry written once more, or a segment with nothing that has a time, says nothing of
        /// what was written before it.
        #[test]
        fn what_age_takes_is_before_an_old_entry(steps in prop::collection::vec(
            prop_oneof![4 => (1u64..200).prop_map(Ok), 1 => (0usize..40).prop_map(Err)], 1..60
        ), min in 1u64..200) {
            let dir = tempfile::tempdir().unwrap();
            let cfg = Config { segment_size: 32 << 10, spares: 0, ..Config::new(dir.path()) };
            let mut wal = Wal::open(cfg, ConfState::default(), (0, 0)).unwrap();
            let mut log = Vec::<Entry>::new();
            for s in steps {
                match s {
                    Ok(at) => {
                        let mut e = entry(log.len() as u64 + 1, 1, 0);
                        e.data = [&at.to_le_bytes()[..], &[1; 9000]].concat().into();
                        if at % 7 == 0 {
                            e.set_entry_type(EntryType::EntryConfChangeV2);
                        }
                        wal.write(&[e.clone()], None, 0, false).unwrap();
                        log.push(e);
                    }
                    Err(i) => if let Some(e) = log.get(i) { wal.again(e).unwrap() },
                }
            }
            let old = |e: &Entry| (1..min).contains(&time_of(e));
            let to = wal.retire(None, Some(min)).unwrap_or(1) as usize;
            let gone = &log[..(to - 1).min(log.len())];
            // (or it has no time itself, and is with those before the last that does)
            let timed = gone.iter().rposition(|e| time_of(e) > 0);
            prop_assert!(timed.is_none_or(|i| old(&gone[i])), "to {to}, min {min}");
        }
    }

    /// Why: to make a file to go on in takes seconds, in which a node would serve nobody. A segment ends for
    /// its age once there is one.
    #[test]
    fn a_segment_may_end_only_with_a_file_ready_for_the_next() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = Config {
            segment_size: 64 << 20,
            spares: 1,
            ..Config::new(dir.path())
        };
        let mut wal = Wal::open(cfg, ConfState::default(), (0, 0)).unwrap();
        while !wal.may_end() {
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        wal.write(&[entry(1, 1, 100)], None, 0, false).unwrap();
        assert!(wal.end().unwrap());
        assert!(!wal.may_end(), "64 MiB were written at once");
    }

    /// Why: a log that can list no more segments goes on in the one it has: a node that ended for it
    /// would end at each start.
    #[test]
    fn a_log_with_no_room_for_one_more_segment_ends_none() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = Config {
            segment_size: 32 << 10,
            spares: 0,
            ..Config::new(dir.path())
        };
        let mut wal = Wal::open(cfg, ConfState::default(), (0, 0)).unwrap();
        let mut at = 0;
        loop {
            at += 1;
            wal.write(&[entry(at, 1, 0)], None, 0, false).unwrap();
            if !wal.end().unwrap() {
                break;
            }
            assert!(at < 10_000);
        }
        let had = wal.sealed().len();
        wal.write(&[entry(at + 1, 1, 0)], None, 0, false).unwrap();
        assert_eq!((wal.sealed().len(), wal.store.last()), (had, at + 1));
        assert_eq!(had as u64, at - 1);
    }

    /// Why: one time that is ahead, in the oldest segment, must not keep all after it; nor may what
    /// is young go with it. And there is an entry where the log is to begin.
    #[test]
    fn age_takes_all_up_to_the_last_old_segment() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = Config {
            segment_size: 32 << 10,
            spares: 0,
            ..Config::new(dir.path())
        };
        let mut wal = Wal::open(cfg, ConfState::default(), (0, 0)).unwrap();
        // (three to a segment)
        let mut first = None;
        for (i, at) in (1..).zip([100u64, 10, 10, 20, 20, 10, 200, 200, 200]) {
            let mut e = entry(i, 1, 0);
            e.data = [&at.to_le_bytes()[..], &[1; 9000]].concat().into();
            wal.write(&[e.clone()], None, 0, false).unwrap();
            first.get_or_insert(e);
        }
        wal.again(&first.unwrap()).unwrap();
        assert_eq!(wal.sealed().len(), 3);
        assert_eq!(wal.retire(None, Some(50)), Some(7));
        assert_eq!(wal.retire(None, Some(20)), None);
        // (nothing is after the last one yet: the log is to begin at the next entry, whichever that is)
        assert_eq!((wal.begun(|_| true), wal.after(4)), (None, None));
        assert_eq!(wal.retire(None, Some(300)), Some(10));
        let mut e = entry(10, 1, 0);
        e.data = 200u64.to_le_bytes().to_vec().into();
        wal.write(&[e], None, 0, false).unwrap();
        assert_eq!(wal.begun(|_| true), Some(200));
        assert_eq!(wal.retire(None, Some(300)), Some(10));
        // (one with a time that no segment ends for is not it)
        assert_eq!(wal.begun(|_| true), Some(200));
        assert_eq!(wal.begun(|_| false), None);
        assert!(wal.end().unwrap());
        assert_eq!((wal.sealed().len(), wal.begun(|_| true)), (4, None));
        assert_eq!(wal.retire(None, Some(300)), Some(11));
        // (each has less than a half of what one may)
        assert_eq!((wal.packed(32 << 10), wal.packed(1 << 30)), (4, 1));
    }

    /// Why: a change of members is no op with a time first: read as one, it is of the year 292
    /// million, and retention by age stops at its segment for good.
    #[test]
    fn an_entry_put_back_is_the_same_one_and_a_change_of_members_has_no_time() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = Config::new(dir.path().join("log"));
        let mut wal = Wal::open(cfg, ConfState::default(), (0, 0)).unwrap();
        let mut e = entry(1, 2, 100);
        e.set_entry_type(EntryType::EntryConfChangeV2);
        wal.write(&[e.clone()], None, 0, false).unwrap();
        wal.again(&e).unwrap();
        // (nor is one of another term, of a peer that has another there, taken: rule `same_term`)
        e.term += 1;
        assert!(wal.again(&e).is_err());
        let all = wal.store.reader.entries(0, 1 << 16).unwrap();
        assert_eq!(all.iter().map(|e| e.meta.time_ms).max(), Some(0));
    }

    /// Why: with no spare ready, ending a segment makes one inline, and on a full disk that fails the log
    /// for good. The entry is asked for again instead.
    #[test]
    fn an_entry_is_not_put_back_while_no_spare_is_ready() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = Config {
            segment_size: 64 << 20,
            spares: 1,
            ..Config::new(dir.path().join("log"))
        };
        let mut wal = Wal::open(cfg, ConfState::default(), (0, 0)).unwrap();
        while !wal.may_end() {
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        wal.write(&[entry(1, 1, 100)], None, 0, false).unwrap();
        // (the one spare goes, and the next takes a while to fill)
        assert!(wal.end().unwrap());
        let e = entry(2, 1, 100);
        wal.write(std::slice::from_ref(&e), None, 0, true).unwrap();
        wal.again(&e).unwrap();
        assert_eq!(wal.sealed().len(), 1);
        assert!(!wal.store.state.read().again.contains_key(&2));
    }

    /// Why: only an entry of the last segment needs that segment ended first, and each is written again.
    #[test]
    fn an_entry_ends_the_last_segment_only_if_it_is_in_it() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = Config {
            segment_size: 1 << 20,
            spares: 1,
            ..Config::new(dir.path().join("log"))
        };
        let mut wal = Wal::open(cfg, ConfState::default(), (0, 0)).unwrap();
        let ready = |wal: &Wal| {
            while !wal.may_end() {
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
        };
        let all: Vec<Entry> = (1..=4).map(|i| entry(i, 1, 100)).collect();
        wal.write(&all[..2], None, 0, true).unwrap();
        ready(&wal);
        assert!(wal.end().unwrap());
        wal.write(&all[2..], None, 0, true).unwrap();
        for (e, sealed) in [(&all[1], 1), (&all[2], 2)] {
            ready(&wal);
            wal.again(e).unwrap();
            assert_eq!(wal.sealed().len(), sealed, "entry {}", e.index);
            assert!(wal.store.state.read().again.contains_key(&e.index));
        }
    }

    /// Why: of two nodes that are behind one may be the one that a majority needs. The other's catching up
    /// must not take all that is read; nor may what one busy round allowed be read at once long after,
    /// or a node that needs a copy wait for it behind a node that reads.
    #[test]
    fn each_node_that_is_behind_is_read_for_in_every_round_and_no_more_than_its_share() {
        let dir = tempfile::tempdir().unwrap();
        let mut w = Wal::open(
            Config::new(dir.path().join("log")),
            ConfState::default(),
            (0, 0),
        )
        .unwrap();
        let n = AT_ONCE / READ;
        let all: Vec<Entry> = (1..=4 * n).map(|i| entry(i, 1, 0)).collect();
        w.write(&all, None, 0, true).unwrap();
        let got = |w: &Wal, to| {
            let mut got = 0;
            while let Ok(e) = w.store.read(got + 1, 4 * n + 1, None, Some(to)) {
                got += e.len() as u64;
                if got == 4 * n {
                    break;
                }
            }
            got
        };
        // (it wrote `4 * n`, and has some for each: less each round, down to the least)
        w.round();
        assert_eq!(got(&w, 1), 4 * n);
        w.round();
        assert!((n..4 * n).contains(&got(&w, 1)));
        (0..10).for_each(|_| w.round());
        assert_eq!(got(&w, 1), n / 2);
        assert_eq!(got(&w, 2), n / 2);
        assert_eq!(got(&w, 1), 0);
        // (what is gone from the log is said at once: its node is to have a copy)
        assert!(matches!(
            w.store.read(0, 2, None, Some(1)),
            Err(raft::Error::Store(StorageError::Compacted))
        ));
        w.round();
        assert_eq!(got(&w, 1), n / 2);
    }

    /// Why: Raft asks for what a follower lacks, and goes by which answer it gets: gone, for a
    /// copy, or not there yet. The wrong one ends the process or sends a log with a hole.
    #[test]
    fn what_the_log_lacks_is_said_to_be_gone_or_not_there_yet() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = Config {
            segment_size: 64 << 10,
            spares: 0,
            ..Config::new(dir.path().join("log"))
        };
        let mut wal = Wal::open(cfg.clone(), ConfState::default(), (0, 0)).unwrap();
        for i in 1..=40 {
            wal.write(&[entry(i, 1, 10_000)], None, 0, false).unwrap();
        }
        let store = wal.store.clone();
        let ctx = || GetEntriesContext::empty(false);
        let gone = raft::Error::Store(StorageError::Compacted);
        let not_yet = raft::Error::Store(StorageError::Unavailable);
        // (one written again, in a segment that stays)
        let again = store.whole(35).unwrap().unwrap();
        wal.again(&again).unwrap();
        wal.drop_to(30).unwrap();
        assert!(store.state.read().again.contains_key(&35));
        let first = store.first_index().unwrap();
        assert!(first > 2);
        assert_eq!(store.entries(1, 3, None, ctx()).unwrap_err(), gone);
        assert_eq!(store.entries(40, 42, None, ctx()).unwrap_err(), not_yet);
        assert_eq!(store.term(1).unwrap_err(), gone);
        assert_eq!(store.term(41).unwrap_err(), not_yet);
        assert!(store.whole(41).unwrap().is_none());
        assert!(store.whole(1).unwrap().is_none());
    }

    /// Why: a log with a record this release does not write, or with an entry missing in the
    /// middle, is another's or damaged: a node that started on it would show a hole.
    #[test]
    fn a_log_that_is_not_one_is_refused() {
        type With = fn(&mut Wal);
        let bad: [(&str, With); 3] = [
            ("from entry 2 to 5", |w| {
                w.write(&[entry(5, 1, 9)], None, 0, false).unwrap()
            }),
            // (disk format 1's: the vote in its payload alone)
            ("a vote's record of another format (1)", |w| {
                let m = Meta {
                    key: HARD.into(),
                    count: 1,
                    ..Meta::default()
                };
                let b = Bytes::from([[3u8; 8], [1; 8], [2; 8]].concat());
                w.writer.log.lock().append_bytes(&[(m, b)]).unwrap();
            }),
            ("unknown kind", |w| {
                let m = Meta {
                    key: b"?".into(),
                    count: 1,
                    ..Meta::default()
                };
                w.writer
                    .log
                    .lock()
                    .append_bytes(&[(m, Bytes::new())])
                    .unwrap();
            }),
        ];
        for (why, with) in bad {
            let dir = tempfile::tempdir().unwrap();
            let cfg = Config::new(dir.path().join("log"));
            let open = || Wal::open(cfg.clone(), ConfState::default(), (0, 0));
            let mut wal = open().unwrap();
            wal.write(&[entry(1, 1, 9), entry(2, 1, 9)], None, 0, false)
                .unwrap();
            with(&mut wal);
            drop(wal);
            let e = format!("{:#}", open().err().unwrap());
            assert!(e.contains(why), "{e}");
        }
    }

    /// Why: an entry's place is added to: one that no log reaches is damage, not an overflow.
    #[test]
    fn an_entry_at_no_place_a_log_has_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = || Config::new(dir.path().join("log"));
        let mut log = Log::open(cfg()).unwrap();
        let m = Meta {
            key: ENTRY.into(),
            first_seq: u64::MAX,
            count: 1,
            tag: 1,
            ..Meta::default()
        };
        log.append_bytes(&[(m, Bytes::new())]).unwrap();
        drop(log);
        assert!(Wal::open(cfg(), ConfState::default(), (0, 0)).is_err());
    }
}

#[cfg(kani)]
mod proofs {
    use super::*;

    /// A vote's `Meta` from any index or header bytes: no panic, read only of format 2, and then
    /// as `hard_record` writes it (`props_vote::a_vote_reads_back_as_it_was_written`).
    #[kani::proof]
    fn a_vote_is_read_of_its_format_alone_and_never_panics() {
        let m = Meta {
            key: vec![],
            first_seq: kani::any(),
            count: kani::any(),
            tag: kani::any(),
            time_ms: kani::any(),
            accept_ms: kani::any(),
        };
        match vote_of(&m) {
            Some(v) => assert!(m.count == HARD_FORMAT && v == (m.tag, m.first_seq, m.accept_ms)),
            None => assert!(m.count != HARD_FORMAT),
        }
    }
}

/// A vote whose record's segment was cut short or damaged after it was sealed (features/damage.feature,
/// the oldest sealed segment cut short: a start failed reading the vote's record from the cut file).
#[cfg(test)]
mod props_vote {
    use super::*;
    use leader0_storage::SEG_HEADER;
    use leader0_storage::record::{Decoded, HEADER, decode};
    use proptest::prelude::*;
    use std::path::{Path, PathBuf};

    fn entry(index: u64, term: u64, len: usize) -> Entry {
        Entry {
            index,
            term,
            data: vec![index as u8; len].into(),
            ..Entry::default()
        }
    }

    fn cfg(dir: &Path) -> Config {
        Config {
            segment_size: 32 << 10,
            spares: 0,
            ..Config::new(dir.join("log"))
        }
    }

    /// The log's segment files, oldest first.
    fn segments(dir: &Path) -> Vec<PathBuf> {
        let mut v: Vec<_> = std::fs::read_dir(dir.join("log"))
            .unwrap()
            .map(|e| e.unwrap().path())
            .filter(|p| {
                p.file_name().unwrap().to_string_lossy().starts_with("seg-")
                    && p.extension().is_some_and(|x| x == "log")
            })
            .collect();
        v.sort();
        v
    }

    /// The offsets of a segment's records and the ends of their bytes.
    fn records(seg: &[u8]) -> Vec<(u64, u64)> {
        numbered(seg).into_iter().map(|(o, e, _)| (o, e)).collect()
    }

    /// `records`, each with its record's number in the log.
    fn numbered(seg: &[u8]) -> Vec<(u64, u64, Lsn)> {
        let generation = u64::from_le_bytes(seg[16..24].try_into().unwrap());
        let (mut off, mut v) = (SEG_HEADER as usize, vec![]);
        while let Decoded::Record { header, next, .. } = decode(seg, off, generation) {
            v.push((off as u64, (off + header.len as usize) as u64, header.lsn));
            off = next;
        }
        v
    }

    /// What a start says of the log: its vote, its last entry and that entry's term.
    fn said(w: &Wal) -> ((u64, u64, u64), u64, Option<u64>) {
        let h = w.store.hard();
        let last = w.store.last();
        ((h.term, h.vote, h.commit), last, w.store.term_of(last))
    }

    fn vote(w: &mut Wal, term: u64, vote: u64, commit: u64) {
        let h = HardState {
            term,
            vote,
            commit,
            ..HardState::default()
        };
        w.write(&[], Some(&h), 0, true).unwrap();
    }

    fn append(w: &mut Wal, n: u64, term: u64, len: usize) {
        let at = w.store.last() + 1;
        let es: Vec<_> = (at..at + n).map(|i| entry(i, term, len)).collect();
        w.write(&es, None, 0, false).unwrap();
    }

    proptest! {
        /// Why: the vote has no other copy than its record's `Meta`: what is read is what was
        /// written, and one of another format is refused.
        #[test]
        fn a_vote_reads_back_as_it_was_written(x: [u64; 3], count: u32) {
            let h = HardState { term: x[0], vote: x[1], commit: x[2], ..HardState::default() };
            let (mut m, b) = hard_record(&h);
            prop_assert_eq!(vote_of(&m), Some((x[0], x[1], x[2])));
            prop_assert!(b.is_empty() && m.key == HARD);
            m.count = count;
            prop_assert_eq!(vote_of(&m).is_some(), count == HARD_FORMAT);
        }
    }

    /// Why: a disk may hand a sealed segment back shorter. A start reads only its index (the
    /// entries are fetched from a peer when a read of one fails), so it starts at any cut, and
    /// with the vote it gave: one forgotten is a second vote in a term. (Failed first: a cut past
    /// a vote's record failed the start, "failed to fill whole buffer".)
    #[test]
    fn a_start_keeps_the_newest_vote_wherever_its_oldest_sealed_segment_is_cut() {
        let dir = tempfile::tempdir().unwrap();
        let mut w = Wal::open(cfg(dir.path()), ConfState::default(), (0, 0)).unwrap();
        vote(&mut w, 1, 1, 0);
        append(&mut w, 4, 1, 700);
        vote(&mut w, 2, 2, 3);
        append(&mut w, 4, 2, 700);
        vote(&mut w, 3, 0, 6);
        append(&mut w, 4, 3, 700);
        // (the newest one, past some entries)
        vote(&mut w, 3, 3, 9);
        append(&mut w, 2, 3, 700);
        assert!(w.end().unwrap());
        append(&mut w, 3, 3, 700);
        let want = said(&w);
        assert_eq!(want, ((3, 3, 9), 17, Some(3)));
        drop(w);
        let segs = segments(dir.path());
        assert_eq!(segs.len(), 2, "{segs:?}");
        let seg = &segs[0];
        let whole = std::fs::read(seg).unwrap();
        let recs = records(&whole);
        assert_eq!(recs.len(), 18, "4 votes and 14 entries");
        let mut cuts = vec![SEG_HEADER];
        for &(off, end) in &recs {
            cuts.extend([
                off + 1,
                off + HEADER as u64 / 2,
                (off + end) / 2,
                end - 1,
                end,
            ]);
        }
        for cut in cuts {
            std::fs::write(seg, &whole).unwrap();
            let f = std::fs::OpenOptions::new().write(true).open(seg).unwrap();
            f.set_len(cut).unwrap();
            drop(f);
            let w = Wal::open(cfg(dir.path()), ConfState::default(), (0, 0));
            let w = w.unwrap_or_else(|e| panic!("cut at {cut}: {e:#}"));
            assert_eq!(said(&w), want, "cut at {cut}");
        }
    }

    /// Why: until a segment is sealed its index is the records' headers, and a sealed one whose
    /// index file is gone (a crash before it was written) or does not read is indexed again from
    /// the segment: the vote is in a record's header, synced with it before the vote is answered
    /// (`Wal::write`, rule `told`), and found there.
    #[test]
    fn the_newest_vote_is_found_in_the_segment_when_its_index_is_gone_or_damaged() {
        for damage in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let mut w = Wal::open(cfg(dir.path()), ConfState::default(), (0, 0)).unwrap();
            vote(&mut w, 1, 1, 0);
            append(&mut w, 3, 1, 700);
            vote(&mut w, 2, 0, 2);
            append(&mut w, 3, 2, 700);
            vote(&mut w, 2, 2, 5);
            assert!(w.end().unwrap());
            append(&mut w, 2, 2, 700);
            let want = said(&w);
            drop(w);
            let idx = segments(dir.path())[0].with_extension("idx");
            match damage {
                true => {
                    let mut b = std::fs::read(&idx).unwrap();
                    let at = b.len() / 2;
                    b[at] ^= 0xA5;
                    std::fs::write(&idx, b).unwrap();
                }
                false => std::fs::remove_file(&idx).unwrap(),
            }
            let w = Wal::open(cfg(dir.path()), ConfState::default(), (0, 0)).unwrap();
            assert_eq!(said(&w), want, "index damaged: {damage}");
            assert_eq!(said(&w).0, (2, 2, 5));
        }
    }

    /// Why: the active segment's index is its records' headers, and a start cuts a torn last
    /// group. A vote is answered only once its group is synced (`Wal::write`, rule `told`), so
    /// a torn one was never answered, and the start may say the vote before it; a vote's group
    /// torn with a later one after it is damage, and the start fails. (Here the newest vote's
    /// group stands for one that a power cut caught before its sync.)
    #[test]
    fn a_torn_last_group_s_vote_was_never_answered_and_the_one_before_it_is_kept() {
        for later in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let mut w = Wal::open(cfg(dir.path()), ConfState::default(), (0, 0)).unwrap();
            vote(&mut w, 1, 1, 0);
            append(&mut w, 3, 1, 700);
            vote(&mut w, 2, 2, 2);
            append(&mut w, 2, 2, 700);
            let before = said(&w);
            let torn = w.next_lsn();
            vote(&mut w, 3, 1, 4);
            if later {
                append(&mut w, 2, 3, 700);
            }
            drop(w);
            let seg = segments(dir.path()).pop().unwrap();
            let b = std::fs::read(&seg).unwrap();
            let (off, end, _) = numbered(&b).into_iter().find(|r| r.2 == torn).unwrap();
            let at = off + HEADER as u64 / 2;
            patch(&seg, at, &vec![0u8; (end - at) as usize]);
            match (
                Wal::open(cfg(dir.path()), ConfState::default(), (0, 0)),
                later,
            ) {
                (Ok(w), false) => assert_eq!(said(&w), before),
                (Err(e), true) => assert!(format!("{e:#}").contains("corrupt"), "{e:#}"),
                (Ok(w), true) => panic!("a torn group before a later one: {:?}", said(&w)),
                (Err(e), false) => panic!("a torn last group: {e:#}"),
            }
        }
    }

    fn patch(p: &Path, at: u64, b: &[u8]) {
        use std::os::unix::fs::FileExt;
        let f = std::fs::OpenOptions::new().write(true).open(p).unwrap();
        f.write_all_at(b, at).unwrap();
    }

    #[derive(Clone, Debug)]
    enum Do {
        /// A vote: the term `up` above the last, for `vote`, what is committed `on` more.
        Vote {
            up: u64,
            vote: u64,
            on: u64,
        },
        Append {
            n: u64,
            len: usize,
        },
        Seal,
    }

    proptest! {
        #![proptest_config(ProptestConfig { cases: 64, ..Default::default() })]
        /// Why: Raft is safe only if a node keeps the last vote it gave. Whatever votes were
        /// written, and wherever a sealed segment is cut (its index damaged too, or not), a start
        /// says the newest vote, the term and what it said was committed, and every entry; or it
        /// fails. It never says an older vote.
        #[test]
        fn a_start_says_the_newest_vote_or_fails(
            steps in prop::collection::vec(prop_oneof![
                2 => (0u64..2, 0u64..4, 0u64..3).prop_map(|(up, vote, on)| Do::Vote { up, vote, on }),
                3 => (1u64..6, 8usize..3000).prop_map(|(n, len)| Do::Append { n, len }),
                1 => Just(Do::Seal),
            ], 1..30),
            which in any::<prop::sample::Index>(),
            at in 0.0f64..1.0,
            index_damaged: bool,
        ) {
            let dir = tempfile::tempdir().unwrap();
            let mut w = Wal::open(cfg(dir.path()), ConfState::default(), (0, 0)).unwrap();
            let mut newest = (1, 0, 0);
            vote(&mut w, 1, 0, 0);
            for s in steps {
                match s {
                    Do::Vote { up, vote: v, on } => {
                        let term = newest.0 + up;
                        let commit = (newest.2 + on).min(w.store.last());
                        newest = (term, v, commit);
                        vote(&mut w, term, v, commit);
                    }
                    Do::Append { n, len } => append(&mut w, n, newest.0, len),
                    Do::Seal => _ = w.end().unwrap(),
                }
            }
            let want = said(&w);
            prop_assert_eq!(want.0, newest);
            drop(w);
            let segs = segments(dir.path());
            // (the last is the active one)
            if segs.len() > 1 {
                let seg = &segs[which.index(segs.len() - 1)];
                let len = std::fs::metadata(seg).unwrap().len();
                let cut = SEG_HEADER + ((len - SEG_HEADER) as f64 * at) as u64;
                let f = std::fs::OpenOptions::new().write(true).open(seg).unwrap();
                f.set_len(cut).unwrap();
                if index_damaged {
                    std::fs::remove_file(seg.with_extension("idx")).unwrap();
                }
            }
            match Wal::open(cfg(dir.path()), ConfState::default(), (0, 0)) {
                Ok(w) => prop_assert_eq!(said(&w), want),
                Err(e) => prop_assert!(index_damaged && segs.len() > 1, "{:#}", e),
            }
        }
    }
}
