//! Raft's log and vote on leader0's log (`leader0_storage::Log`): an entry is a record, and what
//! one round of the loop writes is one group, with one `fdatasync` (rules `synced_only`,
//! `vote_synced` of crates/models/src/cell_log.rs). It is the node's only copy of the
//! batches: an index (`seg`) and a read (`read`) name a batch by its entry.
use crate::op::u64_at;
use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use leader0_storage::record::Meta;
use leader0_storage::{Config, Log, Lsn, Reader};
use parking_lot::{Mutex, RwLock};
use raft::eraftpb::{ConfState, Entry, EntryType, HardState, Snapshot};
use raft::{GetEntriesContext, RaftState, Storage, StorageError};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

/// No entry is at this place or past it: a place is added to, and no log gets near the end of
/// the numbers.
pub const PLACES: u64 = u64::MAX / 2;
const ENTRY: &[u8] = b"e";
/// A change of the cell's members (`ConfChangeV2`).
const CONF: &[u8] = b"c";
/// `u64 term | u64 vote | u64 commit`.
const HARD: &[u8] = b"h";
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
    hard: HardState,
    conf: ConfState,
    /// The entry that Raft is to hand out next (`Store::look`).
    next: Option<Entry>,
    /// Where the runs start if they are none: the place of a snapshot, and its term.
    base: (u64, u64),
}

impl State {
    fn last(&self) -> u64 {
        self.runs.last().map_or(self.base.0, |r| r.idx + r.n - 1)
    }
    /// The oldest entry whose term is known: Raft's log starts after it.
    fn before(&self) -> u64 {
        self.runs
            .first()
            .map_or(self.base.0, |r| if r.idx == 1 { 0 } else { r.idx })
    }
    fn run(&self, idx: u64) -> Option<&Run> {
        let i = self.runs.partition_point(|r| r.idx <= idx);
        self.runs[..i].last().filter(|r| idx < r.idx + r.n)
    }
    fn term(&self, idx: u64) -> Option<u64> {
        match idx {
            0 => Some(0),
            _ if idx == self.base.0 && self.runs.first().is_none_or(|r| idx < r.idx) => {
                Some(self.base.1)
            }
            _ => self.run(idx).map(|r| r.term),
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
        let again = s.again.get(&idx).copied();
        again.or_else(|| s.run(idx).map(|r| r.lsn + (idx - r.idx)))
    }

    /// Entry `idx` whole: its term and whether it changes the cell's members too.
    pub fn whole(&self, idx: u64) -> Result<Option<Entry>> {
        let at = {
            let s = self.state.read();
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
        self.state.read().runs.first().map_or(u64::MAX, |r| r.idx)
    }

    pub fn last(&self) -> u64 {
        self.state.read().last()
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

pub struct Wal {
    pub log: Log,
    /// The largest group written at once.
    pub most: usize,
    pub store: Store,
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
                    HARD => {
                        let r = reader.read(e.lsn)?.context("a vote's record is gone")?;
                        let (term, vote, commit) =
                            hard_of(&r.payload).context("a vote's record is short")?;
                        (s.hard.term, s.hard.vote) = (term, vote);
                        s.hard.commit = s.hard.commit.max(commit);
                    }
                    k => anyhow::bail!("corrupt: a record of an unknown kind {k:?} in the log"),
                }
            }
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
        let store = Store {
            reader,
            state: Arc::new(RwLock::new(s)),
            damaged: Arc::default(),
            hold: Arc::default(),
            shares: Arc::default(),
        };
        Ok(Wal {
            log,
            most,
            store,
            wrote: 0,
        })
    }

    /// A round begins (`AT_ONCE`). What a large one allowed goes by halves: the answers to what it sent
    /// come in the next few.
    pub fn round(&mut self) {
        let wrote = std::mem::take(&mut self.wrote);
        let mut s = self.store.shares.lock();
        s.each = (AT_ONCE / 2 + wrote).max(s.each / 2);
        s.left.clear();
    }

    /// Writes what a round of Raft has to keep, and returns with it on disk: the entries, and
    /// the vote if it changed. `commit` goes with them, for a restart to know what is committed.
    /// `keep`: it is to be known for certain (a change of members was applied), entries or none.
    pub fn write(
        &mut self,
        entries: &[Entry],
        hard: Option<&HardState>,
        commit: u64,
        keep: bool,
    ) -> Result<()> {
        let voted = {
            let s = self.store.state.read();
            let mut h = hard.unwrap_or(&s.hard).clone();
            h.commit = h.commit.max(s.hard.commit).max(commit);
            Some(h).filter(|h| keep || (h.term, h.vote) != (s.hard.term, s.hard.vote))
        };
        let mut group: Vec<(Meta, Bytes)> = Vec::with_capacity(entries.len() + 1);
        group.extend(voted.as_ref().map(hard_record));
        let (first, mut lsn) = (group.len() as u64, None);
        let cost = |e: &Entry| e.data.len() as u64 + READ;
        self.wrote += entries.iter().map(cost).sum::<u64>();
        let mut bytes = 0;
        for e in entries {
            // (more than one group takes, or than a small segment does: several, in order)
            if bytes > 0 && bytes + e.data.len() + 256 > self.most {
                let at = self.log.append_bytes(&group)?;
                lsn = lsn.or(Some(at));
                (group, bytes) = (vec![], 0);
            }
            bytes += e.data.len() + 256;
            let key = match e.get_entry_type() {
                EntryType::EntryNormal => ENTRY,
                _ => CONF,
            };
            group.push((
                Meta {
                    key: key.into(),
                    first_seq: e.index,
                    count: 1,
                    tag: e.term,
                    time_ms: time_of(e),
                    accept_ms: commit,
                },
                e.data.clone(),
            ));
        }
        if !group.is_empty() {
            let at = self.log.append_bytes(&group)?;
            lsn = lsn.or(Some(at));
        }
        let lsn = lsn.unwrap_or(0) + first;
        let mut s = self.store.state.write();
        for (e, lsn) in entries.iter().zip(lsn..) {
            s.put(e.index, e.term, lsn);
        }
        if let Some(h) = hard {
            s.hard = h.clone();
        }
        s.hard.commit = s.hard.commit.max(commit);
        Ok(())
    }

    /// Entry `e` from a peer, in place of the record of it that does not read.
    pub fn again(&mut self, e: &Entry) -> Result<()> {
        ensure!(
            self.store.term_of(e.index) == Some(e.term),
            "a peer's entry {} is of another term",
            e.index
        );
        // (a start refuses a last segment with damage before its end: it is to be none by then)
        let sealed = self.store.reader.sealed().last().map_or(0, |s| s.1);
        // (no spare ready, or no room for one more: it is asked for again)
        if self.store.lsn_of(e.index).is_some_and(|lsn| lsn >= sealed)
            && !(self.may_end() && self.end()?)
        {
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
        let lsn = self.log.append_bytes(&[(m, e.data.clone())])?;
        self.store.state.write().again.insert(e.index, lsn);
        Ok(())
    }

    /// Drops the segments whose every entry is below `to`: the oldest ones, whole.
    pub fn drop_to(&mut self, to: u64) -> Result<()> {
        let end = {
            let s = self.store.state.read();
            match s.run(to) {
                Some(r) => r.lsn + (to - r.idx),
                None => return Ok(()),
            }
        };
        let (sealed, _) = self.log.segments();
        if sealed.first().is_none_or(|s| s.end > end) {
            return Ok(());
        }
        // (the vote may be in a segment that goes)
        self.log.append_bytes(&[hard_record(&self.store.hard())])?;
        // (no file is kept to write the next segment to: it has all that is to be gone, for as long as
        // a quiet cell needs none)
        let (floor, files) = self.log.begin_drop(end, false)?;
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
        Ok(())
    }

    /// How many segments a log that ends at entry `idx` has still to begin, to come to this one's end.
    pub fn past(&self, idx: u64) -> usize {
        let lsn = {
            let s = self.store.state.read();
            s.run(idx).map_or(0, |r| r.lsn + (idx - r.idx))
        };
        let (sealed, _) = self.log.segments();
        sealed.iter().filter(|s| s.end > lsn).count()
    }

    /// Where retention would drop to: the first entry past the oldest segments that go for the
    /// log to be within `max_bytes`, and to hold none whose newest record is before `min_time`.
    /// An entry before that lets all before it go, whatever times those have (rule `drop_through`).
    pub fn retire(&self, max_bytes: Option<u64>, min_time: Option<u64>) -> Option<u64> {
        let n = self.log.retirable(max_bytes, min_time);
        let segs = self.log.segments().0;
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
        self.log.spare_ready()
    }

    /// Ends the last segment now, though it is not full. False: the log has no room for one more.
    pub fn end(&mut self) -> Result<bool> {
        match self.log.seal_active() {
            Err(leader0_storage::Error::Full(_)) => Ok(false),
            r => Ok(r.map(|_| true)?),
        }
    }

    /// The time of the first entry in the last segment that has one and is `lasts`.
    pub fn begun(&self, lasts: impl Fn(&[u8]) -> bool) -> Option<u64> {
        let first = match self.log.segments().0.len() {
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
        let (sealed, _) = self.log.segments();
        let bytes: u64 = sealed.iter().map(|s| s.bytes).sum();
        (sealed.len() as u64).min(2 * bytes / size + 1)
    }

    /// The first entry past the `n` oldest segments: the next one to come, if they have all there are
    /// (what drops them is an entry itself). None: there are fewer.
    pub fn after(&self, n: usize) -> Option<u64> {
        let end = self.log.segments().0.get(n.checked_sub(1)?)?.end;
        let s = self.store.state.read();
        let r = s.runs.iter().find(|r| r.lsn + r.n > end);
        Some(r.map_or(s.last() + 1, |r| r.idx + end.saturating_sub(r.lsn)))
    }
}

/// When entry `e` was accepted: a change of members has no time.
fn time_of(e: &Entry) -> u64 {
    let op = e.get_entry_type() == EntryType::EntryNormal;
    u64_at(&e.data, 0).filter(|_| op).unwrap_or(0)
}

/// A vote's record read: its term, its vote and what was committed.
fn hard_of(b: &[u8]) -> Option<(u64, u64, u64)> {
    Some((u64_at(b, 0)?, u64_at(b, 8)?, u64_at(b, 16)?))
}

fn hard_record(h: &HardState) -> (Meta, Bytes) {
    let mut b = Vec::with_capacity(24);
    [h.term, h.vote, h.commit]
        .iter()
        .for_each(|x| b.extend(x.to_le_bytes()));
    let m = Meta {
        key: HARD.into(),
        count: 1,
        ..Meta::default()
    };
    (m, b.into())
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
        },
        Again {
            at: u64,
        },
        Drop {
            at: u64,
        },
        Restart,
    }

    proptest! {
        #![proptest_config(ProptestConfig { cases: 64, ..Default::default() })]
        /// Why: Raft is right only if the disk gives back what it was told is on it: the vote,
        /// and the last entry written at each place, whatever was dropped or written twice.
        #[test]
        fn it_is_the_entries_and_the_vote_written_last(steps in prop::collection::vec(prop_oneof![
            6 => (0u64..4, 1u64..5, 0u64..2, any::<bool>(), 8usize..3000)
                .prop_map(|(back, n, up, vote, len)| Do::Write { back, n, up, vote, len }),
            1 => (0u64..40).prop_map(|at| Do::Again { at }),
            1 => (0u64..40).prop_map(|at| Do::Drop { at }),
            1 => Just(Do::Restart),
        ], 1..40)) {
            let dir = tempfile::tempdir().unwrap();
            let cfg = || Config { segment_size: 32 << 10, spares: 0, ..Config::new(dir.path()) };
            let mut wal = Wal::open(cfg(), ConfState::default(), (0, 0)).unwrap();
            // what is to be there: entry i at i - 1; the vote; where drops may have gone to
            let (mut log, mut hard, mut floor) = (Vec::<Entry>::new(), (0, 0), 1);
            for s in steps {
                match s {
                    Do::Write { back, n, up, vote, len } => {
                        let at = (log.len() as u64).saturating_sub(back).max(floor) + 1;
                        let at = at.min(log.len() as u64 + 1);
                        let term = hard.0 + up;
                        log.truncate(at as usize - 1);
                        let new: Vec<_> = (at..at + n).map(|i| entry(i, term, len)).collect();
                        log.extend(new.clone());
                        hard = (term, if vote || up > 0 { term % 3 } else { hard.1 });
                        let h = HardState { term: hard.0, vote: hard.1, ..HardState::default() };
                        wal.write(&new, Some(&h), 0, false).unwrap();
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
                        drop(wal);
                        wal = Wal::open(cfg(), ConfState::default(), (0, 0)).unwrap();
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
        let before = wal.log.stats().syncs;
        wal.write(&[entry(1, 1, 100)], None, 0, false).unwrap();
        assert!(wal.log.stats().syncs > before);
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
        assert_eq!(wal.log.segments().0.len(), 3);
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
        assert_eq!((wal.log.segments().0.len(), wal.begun(|_| true)), (4, None));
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
        let all = wal.log.reader().entries(0, 1 << 16).unwrap();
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
        assert_eq!(wal.log.reader().sealed().len(), 1);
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
            assert_eq!(wal.log.reader().sealed().len(), sealed, "entry {}", e.index);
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
        let bad: [(&str, With); 2] = [
            ("from entry 2 to 5", |w| {
                w.write(&[entry(5, 1, 9)], None, 0, false).unwrap()
            }),
            ("unknown kind", |w| {
                let m = Meta {
                    key: b"?".into(),
                    count: 1,
                    ..Meta::default()
                };
                w.log.append_bytes(&[(m, Bytes::new())]).unwrap();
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

    proptest! {
        /// Why: the vote has no other copy: what is read is what was written, and a record cut
        /// short is refused.
        #[test]
        fn a_vote_reads_back_and_a_cut_one_is_refused(x: [u64; 3], cut in 0usize..24) {
            let h = HardState { term: x[0], vote: x[1], commit: x[2], ..HardState::default() };
            let (_, b) = hard_record(&h);
            prop_assert_eq!(hard_of(&b), Some((x[0], x[1], x[2])));
            prop_assert_eq!(hard_of(&b[..cut]), None);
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
    #[kani::proof]
    fn a_vote_is_read_of_24_bytes_or_refused() {
        let b: [u8; 26] = kani::any();
        let n: usize = kani::any();
        kani::assume(n <= b.len());
        match super::hard_of(&b[..n]) {
            Some((term, _, commit)) => {
                assert!(n >= 24 && term == u64::from_le_bytes(b[..8].try_into().unwrap()));
                assert!(commit == u64::from_le_bytes(b[16..24].try_into().unwrap()));
            }
            None => assert!(n < 24),
        }
    }
}
