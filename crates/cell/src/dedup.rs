//! Events whose dedup key was there within the window are left out as the leader logs their batch,
//! so every node stores the same. Each node has an index of its own, of all it applies, and a leader
//! goes by its. The rules are `CellDedup`'s (crates/models/src/cell_dedup.rs).
//!
//! It is best effort, as in a node of the mesh: a copy may be stored twice, and a consumer of the SDK,
//! which is told the window (`ControlResp::Nodes`), delivers it once. An event is never left out
//! for a copy that readers do not see as it is logged. Retention may take that copy at any time after.
//!
//! The index is not today's, which goes through all it has now and then, for up to half a second: here
//! the thread that does it also says that the node is alive. This one does a little a batch.
//!
//! ponytail: a node that starts has the keys of the log past its last snapshot, up to a segment, and
//! one that copied a peer's files none before. Read the window back from the segments if a cell of
//! one node is to drop more than that after a restart.
use crate::op::{self, Kind};
use crate::table::{Born, Rec, Table};
use bytes::Bytes;
use leader0_export::seed::digests;
use leader0_wire::proto::{Batch, OWNER};
use rustc_hash::{FxHashMap, FxHashSet};
use std::collections::{HashSet, VecDeque};

/// The window, and the most keys of a stream and of all of them.
#[derive(Clone, Copy, Debug)]
pub struct Window {
    pub ms: u64,
    pub each: usize,
    pub all: usize,
}

impl Window {
    fn secs(&self) -> u64 {
        self.ms.div_ceil(1000).max(1)
    }
}

/// An event that readers were shown: its key's digest, and its batch.
#[derive(Clone, Copy)]
struct Seen {
    key: u64,
    idx: u64,
    upto: u64,
    s: u32,
    lid: u32,
}

/// The most keys in one piece of a stream's: none is ever copied to where there is room for more.
const PIECE: usize = 64;

/// A key that is of more seconds to come is of a clock that was wrong: how old it is nobody knows, so
/// it is none (`Left::back`).
const AHEAD: u64 = 60;

/// A stream's, oldest first, each with a number that stays its own.
#[derive(Default)]
struct Its {
    /// Each full but for the last.
    pieces: VecDeque<Vec<Seen>>,
    /// The number of the first of the first piece, and of the oldest that is not gone.
    base: u64,
    from: u64,
    /// One past the last.
    to: u64,
}

impl Its {
    fn len(&self) -> usize {
        (self.to - self.from) as usize
    }
    fn get(&self, n: u64) -> Option<&Seen> {
        let i = n.checked_sub(self.base).filter(|_| n >= self.from)? as usize;
        self.pieces.get(i / PIECE)?.get(i % PIECE)
    }
    fn push(&mut self, e: Seen) -> u64 {
        if self.pieces.back().is_none_or(|p| p.len() == PIECE) {
            self.pieces.push_back(vec![]);
        }
        self.pieces.back_mut().unwrap().push(e);
        self.to += 1;
        self.to - 1
    }
    fn pop(&mut self) {
        self.from += 1;
        if self.from == self.base + PIECE as u64 {
            self.pieces.pop_front();
            self.base = self.from;
        }
    }
}

/// Into one of the maps of `Keys::by_key`. A full one is made again for what it has, and a quarter more:
/// left to itself, one whose keys come and go doubles, and holds mostly the slots of those that went.
fn put(map: &mut FxHashMap<u64, u64>, key: u64, n: u64) {
    if map.len() == map.capacity() {
        let room = map.len() + map.len() / 4 + 4;
        let mut next = FxHashMap::with_capacity_and_hasher(room, Default::default());
        next.extend(map.drain());
        *map = next;
    }
    map.insert(key, n);
}

pub struct Keys {
    pub window: Window,
    /// Each key's newest, by its digest, which has the stream in it: its number there. In parts, by
    /// the digest: one that grows hashes all of its own again.
    by_key: Vec<FxHashMap<u64, u64>>,
    /// By the stream's row.
    rows: Vec<Option<Box<Its>>>,
    /// The rows that have any, each once, and when it is to be looked at.
    look: VecDeque<(u64, u32)>,
    /// Keys in all.
    pub len: usize,
    /// Nothing is left out before the entry here is applied (rules `delete_first`, `own_term`).
    pub quiet: u64,
    /// Events left out here.
    pub dropped: u64,
    /// Keys that a cap took within the window.
    pub capped: u64,
    /// Those of them that came in the second they were taken in.
    pub capped_now: u64,
    /// When one did last, and how old the youngest was, lately.
    short: Option<(u64, u64)>,
    /// When that was last told of.
    said_s: Option<u64>,
}

fn part(key: u64) -> usize {
    (key >> 40) as u8 as usize
}

impl Keys {
    pub fn new(window: Window) -> Keys {
        Keys {
            window,
            by_key: vec![FxHashMap::default(); 256],
            rows: vec![],
            look: VecDeque::new(),
            len: 0,
            quiet: 0,
            dropped: 0,
            capped: 0,
            capped_now: 0,
            short: None,
            said_s: None,
        }
    }

    /// Readers see `batch`, which `r` says of stream `row`, from entry `r.seen` on: its own, or the one
    /// that filled the gap that it waited at (rules `applied_only`, `shown_only`).
    pub fn shown(&mut self, row: u32, r: &Rec, batch: Bytes) {
        let Ok(b) = Batch::parse(batch) else { return };
        // (an owner's are never left out)
        if b.id.log.writer == OWNER {
            return;
        }
        let keys = digests(&b);
        let now_s = r.accept_ms / 1000;
        if !keys.is_empty() {
            let at = row as usize;
            self.rows.resize_with(self.rows.len().max(at + 1), || None);
            let its = self.rows[at].get_or_insert_with(|| {
                self.look.push_back((now_s + self.window.secs(), row));
                Box::default()
            });
            for (_, key) in &keys {
                let e = Seen {
                    key: *key,
                    idx: r.seen,
                    upto: r.upto,
                    s: now_s as u32,
                    lid: r.lid,
                };
                put(&mut self.by_key[part(*key)], *key, its.push(e));
            }
            self.len += keys.len();
            // (what comes in is made up for, and some more)
            let mut most = 2 * keys.len() + 64;
            let was = self.capped;
            while most > 0 && self.pop(row, now_s, self.over(row)) {
                most -= 1;
            }
            if self.capped != was {
                self.said(&b.id.log.stream, now_s);
            }
        }
        self.sweep(now_s, 2 * keys.len() + 64);
    }

    fn over(&self, row: u32) -> bool {
        let its = self.rows[row as usize].as_ref();
        its.is_some_and(|i| i.len() > self.window.each)
    }

    /// Lets go of what is past the window or, past the cap on all, of each stream's oldest in turn:
    /// `most` steps of it.
    fn sweep(&mut self, now_s: u64, mut most: usize) {
        while most > 0
            && let Some(&(due, row)) = self.look.front()
            && (due <= now_s
                || due > now_s + self.window.secs() + AHEAD
                || self.len > self.window.all)
        {
            let len = self.rows[row as usize].as_ref().map_or(0, |i| i.len());
            let mut turn = len.div_ceil(4);
            while most > 0 {
                let over = turn > 0 && self.len > self.window.all;
                if !self.pop(row, now_s, over) {
                    break;
                }
                turn = turn.saturating_sub(1);
                most -= 1;
            }
            // (one that has more to let go of stays the first)
            if most > 0 {
                most -= 1;
                self.look.pop_front();
                match &self.rows[row as usize] {
                    Some(i) if i.len() > 0 => {
                        self.look.push_back((now_s + self.window.secs(), row));
                    }
                    _ => self.rows[row as usize] = None,
                }
            }
        }
    }

    /// The oldest of stream `row` goes, if it is past the window, or in any case if `over`.
    fn pop(&mut self, row: u32, now_s: u64, over: bool) -> bool {
        let Some(its) = &mut self.rows[row as usize] else {
            return false;
        };
        let Some(&e) = its.get(its.from) else {
            return false;
        };
        let age = now_s.saturating_sub(e.s as u64);
        let old = age > self.window.secs() || e.s as u64 > now_s + AHEAD;
        if !old && !over {
            return false;
        }
        let part = &mut self.by_key[part(e.key)];
        if part.get(&e.key) == Some(&its.from) {
            part.remove(&e.key);
            if part.capacity() > 1024 && part.len() < part.capacity() / 8 {
                part.shrink_to(part.capacity() / 4);
            }
        }
        its.pop();
        self.len -= 1;
        if !old {
            self.capped += 1;
            self.capped_now += (age == 0) as u64;
            let lately = (self.short).filter(|s| s.0 + self.window.secs() >= now_s);
            self.short = Some((now_s, lately.map_or(age, |s| s.1.min(age))));
        }
        true
    }

    /// How far back the keys go, in the stream that has the least of them since a while.
    pub fn window_s(&self, now_s: u64) -> u64 {
        let w = self.window.secs();
        self.short.filter(|s| s.0 + w >= now_s).map_or(w, |s| s.1)
    }

    /// What it takes, about.
    pub fn bytes(&self) -> u64 {
        // (a slot has a byte beside; a stream's first piece and the list of its pieces have room for four)
        let maps: usize = self.by_key.iter().map(|m| m.capacity() * 17).sum();
        let a_row = 16 + size_of::<Its>() + 4 * (size_of::<Seen>() + size_of::<Vec<Seen>>());
        let rows = self.rows.capacity() * 8 + self.look.len() * a_row;
        (maps + rows + self.len * size_of::<Seen>()) as u64
    }

    fn said(&mut self, stream: &str, now_s: u64) {
        if self.said_s.is_none_or(|s| s + 60 <= now_s) {
            self.said_s = Some(now_s);
            crate::node::say(format_args!(
                "dedup: {stream} past dedup_max_entries ({}): an event sent again may be stored \
                 again before {} s went by",
                self.window.each,
                self.window.secs()
            ));
        }
    }

    /// Group `g` as it is logged, by a leader that applied all up to `applied`: without the events
    /// that readers have. `t`: what it applied.
    pub fn without(&mut self, g: Vec<u8>, t: &Table, applied: u64) -> Vec<u8> {
        let g = Bytes::from(g);
        let ms = t.counts(op::u64_at(&g, 0).unwrap_or(0));
        let ops = op::ops(&g, op::GROUP_HEAD).unwrap_or_default();
        let mut less = vec![];
        for (i, o) in ops.iter().enumerate() {
            // (what may take a copy that readers have: `logged` says where it is. A limit takes nothing that
            // the archive has not, till `Stored` says so)
            if matches!(
                o.kind,
                Kind::Delete
                    | Kind::Recorded
                    | Kind::Move
                    | Kind::Command
                    | Kind::Drop
                    | Kind::Stored
                    | Kind::Indexed
            ) {
                self.quiet = u64::MAX;
            }
            if o.kind == Kind::Append && self.quiet <= applied {
                less.extend(
                    self.less(g.slice(o.at..o.at + o.len), t, ms)
                        .map(|b| (i, b)),
                );
            }
        }
        if less.is_empty() {
            return g.into();
        }
        let mut out = g[..op::GROUP_HEAD].to_vec();
        let mut less = less.into_iter().peekable();
        for (i, o) in ops.iter().enumerate() {
            let body = match less.next_if(|l| l.0 == i) {
                Some((_, b)) => b,
                None => g.slice(o.at..o.at + o.len),
            };
            // (what it says of its stream goes with it)
            op::put_opening(
                &mut out,
                o.kind,
                (o.whole, o.tier),
                o.origin,
                o.tag,
                &[&body],
            );
        }
        out
    }

    /// It leads from now on, in a new term, and its log ends at `last` (`Core::give`). What that has
    /// may be another leader's, that `without` never saw: a delete, a move's step, a drop. Till all
    /// of it is applied, nothing is left out (rule `own_term` of `CellDedup`).
    pub fn leads(&mut self, last: u64) {
        self.quiet = last;
    }

    /// The log ends at `last`, with the group that `without` had.
    pub fn logged(&mut self, last: u64) {
        if self.quiet == u64::MAX {
            self.quiet = last;
        }
    }

    fn less(&mut self, batch: Bytes, t: &Table, ms: u64) -> Option<Bytes> {
        let b = Batch::parse(batch).ok()?;
        let (log, at) = (&b.id.log, digests(&b));
        if at.is_empty() {
            return None;
        }
        let row = t.find(&log.stream);
        let s = row.map(|r| &t.streams[r as usize]);
        let its = s.and_then(|s| s.log_of(&log.writer, log.epoch));
        if its.is_some_and(|l| b.id.first_seq < l.next) {
            return None; // (sent again: it is not stored, so none of it is left out)
        }
        let within = (ms / 1000).saturating_sub(self.window.secs())..=ms / 1000 + AHEAD;
        let sees = std::cell::LazyCell::new(|| s.map(|s| t.sees(s)));
        // (of all at once: a stream may have many logs, and a batch many such events)
        let lids = std::cell::LazyCell::new(|| -> FxHashSet<u32> {
            s.into_iter().flat_map(|s| &s.logs).map(|l| l.lid).collect()
        });
        let rows = &self.rows;
        // (a delete took the logs, and a new one has another `lid`: rule `forgets`)
        let has = |key: u64| {
            let its = rows.get(row? as usize)?.as_ref()?;
            let n = self.by_key[part(key)].get(&key)?;
            let e = its
                .get(*n)
                .filter(|e| e.key == key && within.contains(&(e.s as u64)))?;
            let sees = sees.as_ref()?;
            let born = Born {
                idx: e.idx,
                upto: e.upto,
                accept_ms: e.s as u64 * 1000,
                first: 0,
            };
            (lids.contains(&e.lid) && sees.has(born)).then_some(())
        };
        let (mut drop, mut here) = (vec![false; b.count as usize], HashSet::new());
        for (i, key) in at {
            drop[i] = !here.insert(key) || has(key).is_some();
        }
        let n = drop.iter().filter(|x| **x).count() as u64;
        // (the same: none is dropped, or its own identity is 0)
        let less = b.without(&drop).ok().filter(|l| *l != b.bytes)?;
        self.dropped += n;
        Some(less)
    }
}

#[cfg(test)]
mod model {
    use super::*;
    use crate::edition::model::Names;
    use crate::op::GROUP_HEAD;
    use leader0_wire::proto::LogId;
    use proptest::prelude::*;
    use std::collections::{BTreeMap, BTreeSet};

    const WINDOW: Window = Window {
        ms: 60_000,
        each: 1 << 20,
        all: 1 << 20,
    };

    fn keyed(stream: &str, (writer, epoch): (&str, u64), first: u64, keys: &[u8]) -> Bytes {
        let log = LogId {
            stream: stream.into(),
            writer: writer.into(),
            epoch,
        };
        let keys: Vec<Vec<u8>> = keys.iter().map(|k| vec![*k; (*k > 0) as usize]).collect();
        let e: Vec<_> = keys
            .iter()
            .map(|k| (1, &k[..], &b"what it says"[..]))
            .collect();
        Batch::encode_keyed(&log, first, &e).unwrap()
    }

    fn group(ms: u64, ops: &[(Kind, &[u8])]) -> Vec<u8> {
        let mut g = ms.to_le_bytes().to_vec();
        for (kind, b) in ops {
            op::put(&mut g, *kind, 1, 7, &[b]);
        }
        g
    }

    /// A node: its log, and what it applied of it.
    struct One {
        keys: Keys,
        table: Table,
        log: Vec<Bytes>,
        applied: usize,
    }

    impl One {
        fn new() -> One {
            let mut table = Table::new(1);
            table.edition = Box::new(Names::default());
            One {
                keys: Keys::new(WINDOW),
                table,
                log: vec![],
                applied: 0,
            }
        }
        /// As `Core::give`.
        fn put(&mut self, g: Vec<u8>) {
            let g = self.keys.without(g, &self.table, self.applied as u64);
            self.log.push(g.into());
            self.keys.logged(self.log.len() as u64);
        }
        /// As `Core::apply`.
        fn apply(&mut self) {
            let b = self.log[self.applied].clone();
            self.applied += 1;
            let (idx, keys, log) = (self.applied as u64, &mut self.keys, &self.log);
            let mut show = |s: u32, r: &Rec| {
                let (e, at) = (&log[r.idx as usize - 1], r.off as usize);
                keys.shown(s, r, e.slice(at..at + r.len as usize));
            };
            crate::seg::apply(&mut self.table, idx, &b, &mut show, |_, _, _, _| {}).unwrap();
        }
    }

    /// A drop: of all below entry `to`, and of what a stream has past this many bytes or before `from_ms`.
    fn retain(to: u64, most: Option<(u64, u64)>) -> Vec<u8> {
        let keep = most.map(|(most, from_ms)| crate::table::Keep { most, from_ms });
        let most = keep
            .map(|k| ("*".to_string(), Some(k)))
            .into_iter()
            .collect();
        serde_json::to_vec(&(
            to,
            crate::table::Limits {
                remote: Default::default(),
                halved: 0,
                most,
                taken: None,
                logs: None,
            },
        ))
        .unwrap()
    }

    /// The keys that are left in entry `e` of one batch.
    fn left(e: &Bytes) -> Vec<u8> {
        let o = op::op_at(e, GROUP_HEAD).unwrap();
        let b = Batch::parse(e.slice(o.at..o.at + o.len)).unwrap();
        b.keys().flatten().map(|k| k[0]).collect()
    }

    /// The keys that a reader who comes after all of `log` gets of stream `name`.
    fn seen(log: &[Bytes], name: &str) -> BTreeSet<u8> {
        let mut t = Table::new(1);
        let mut had = vec![];
        for (i, b) in log.iter().enumerate() {
            let mut show = |s: u32, r: &Rec| had.push((s, *r));
            crate::seg::apply(&mut t, i as u64 + 1, b, &mut show, |_, _, _, _| {}).unwrap();
        }
        let Some(s) = t.get(name) else {
            return [].into();
        };
        let sees = t.sees(s);
        had.retain(|(at, r)| {
            t.find(name) == Some(*at) && s.log(r.lid).is_some() && sees.has(r.born())
        });
        let keys = |r: &Rec| {
            let e = &log[r.idx as usize - 1];
            let b = Batch::parse(e.slice(r.off as usize..(r.off + r.len) as usize)).unwrap();
            b.keys().flatten().map(|k| k[0]).collect::<Vec<_>>()
        };
        had.iter().flat_map(|(_, r)| keys(r)).collect()
    }

    /// The keys that a reader has of each stream after all of `log`.
    fn shown(log: &[Bytes]) -> BTreeMap<String, Vec<u8>> {
        let mut t = Table::new(1);
        let has = std::cell::RefCell::new(BTreeMap::<String, Vec<u8>>::new());
        for (i, b) in log.iter().enumerate() {
            let mut show = |_: u32, r: &Rec| {
                let e = &log[r.idx as usize - 1];
                let b = Batch::parse(e.slice(r.off as usize..(r.off + r.len) as usize)).unwrap();
                let mut has = has.borrow_mut();
                let its = has.entry(b.id.log.stream.clone()).or_default();
                its.extend(b.keys().flatten().map(|k| k[0]));
            };
            let gone = |_: &Table, o: &op::Op, _, _| {
                if o.kind == Kind::Delete {
                    let s = std::str::from_utf8(&b[o.at + 8..o.at + o.len]).unwrap();
                    has.borrow_mut().remove(s);
                }
            };
            crate::seg::apply(&mut t, i as u64 + 1, b, &mut show, gone).unwrap();
        }
        has.into_inner()
    }

    /// Why: a retry is known by what the first batch was, so one that lost events keeps that name; and a
    /// disk that changes a byte of it must not be believed for the name it has.
    #[test]
    fn a_batch_without_some_events_keeps_its_name_unless_it_is_damaged() {
        let mut n = One::new();
        n.put(group(
            5,
            &[(Kind::Append, &keyed("s", ("a", 1), 0, &[1, 2]))],
        ));
        n.apply();
        let b = keyed("s", ("b", 1), 0, &[2, 3, 0, 3]);
        n.put(group(6, &[(Kind::Append, &b)]));
        let o = op::op_at(&n.log[1], GROUP_HEAD).unwrap();
        let less = n.log[1].slice(o.at..o.at + o.len);
        let has: Vec<_> = Batch::parse(less.clone())
            .unwrap()
            .keys()
            .map(|k| k.map(|k| k[0]))
            .collect();
        // (its own second one too; an event of no key is never left out)
        assert_eq!(has, [None, Some(3), None, None]);
        assert_eq!(Batch::parse(less.clone()).unwrap().events().count(), 2);
        assert_eq!((op::ident(&less), n.keys.dropped), (op::ident(&b), 2));
        assert!(less.len() <= b.len());
        for at in 0..less.len() {
            let mut bad = less.to_vec();
            bad[at] ^= 1;
            assert_ne!(op::ident(&bad.into()), op::ident(&b), "byte {at}");
        }
    }

    /// Why: a key is an event sent again only within the window.
    #[test]
    fn a_key_is_new_again_after_the_window() {
        let mut n = One::new();
        for (i, ms) in [1000, 61_000, 122_000].into_iter().enumerate() {
            let w = format!("w{i}");
            n.put(group(ms, &[(Kind::Append, &keyed("s", (&w, 1), 0, &[1]))]));
            n.apply();
        }
        assert_eq!([0, 1, 2].map(|i| left(&n.log[i]).len()), [1, 0, 1]);
        // (and an idle stream's go by themselves, once anything is written)
        n.put(group(
            200_000,
            &[(Kind::Append, &keyed("t", ("a", 1), 0, &[1]))],
        ));
        n.apply();
        assert_eq!((n.keys.len, n.keys.look.len()), (1, 1));
    }

    /// Why: a leader may have stamped by a clock years ahead. A key of then would be within the window for as
    /// long, and what is sent again long after be left out; and it would keep the others from going.
    #[test]
    fn a_key_of_a_clock_far_ahead_is_none_once_the_clocks_are_right() {
        const YEARS: u64 = 1 << 40;
        let mut n = One::new();
        let puts = [
            (YEARS, "s", 1),
            (1000, "s", 2),
            (2000, "t", 3),
            (3000, "s", 1),
            (90_000, "s", 2),
            (91_000, "s", 1),
        ];
        for (i, (ms, s, key)) in puts.into_iter().enumerate() {
            n.put(group(
                ms,
                &[(Kind::Append, &keyed(s, (&format!("w{i}"), 1), 0, &[key]))],
            ));
            n.apply();
        }
        assert!((0..6).all(|i| left(&n.log[i]).len() == 1));
        assert_eq!((n.keys.len, n.keys.look.len()), (2, 1));
    }

    /// Why: a clock some minutes ahead is as wrong as one years ahead: what it stamped is not of just now.
    #[test]
    fn a_key_of_a_clock_minutes_ahead_is_none() {
        let mut n = One::new();
        for (writer, ms) in [("a", 300_000), ("b", 100_000)] {
            let b = keyed("s", (writer, 1), 0, &[1]);
            n.put(group(ms, &[(Kind::Append, &b)]));
            n.apply();
        }
        assert_eq!(left(&n.log[1]), [1]);
    }

    /// `keys`' events, of stream `row`, are shown at `s`.
    fn show(k: &mut Keys, row: u32, first: u64, s: u64, keys: &[u8]) {
        let r = Rec {
            lid: 0,
            count: keys.len() as u32,
            first,
            idx: first + 1,
            seen: first + 1,
            off: 0,
            len: 1,
            ident: 1,
            accept_ms: s * 1000,
            upto: 1,
            prev: (0, 0),
        };
        k.shown(row, &r, keyed(&format!("s{row}"), ("w", 1), first, keys));
    }

    /// Why: an operator is to be told that the cap is too small, and not by a line for each batch. And the cap
    /// is what was set, not one less.
    #[test]
    fn a_cap_that_takes_keys_is_told_of_once_a_minute() {
        let mut k = Keys::new(Window { each: 2, ..WINDOW });
        show(&mut k, 0, 0, 100, &[1, 2]);
        assert_eq!((k.len, k.capped, k.said_s), (2, 0, None));
        for (i, (s, said)) in [(100, 100), (159, 100), (160, 160)].into_iter().enumerate() {
            show(&mut k, 0, 2 + i as u64, s, &[3 + i as u8]);
            assert_eq!((k.len, k.capped), (2, 1 + i as u64));
            // (only the first took a key of the second it came in)
            assert_eq!(k.capped_now, 1);
            assert_eq!(k.said_s, Some(said), "at {s}");
        }
    }

    fn has(k: &Keys, row: usize) -> usize {
        k.rows[row].as_ref().map_or(0, |i| i.len())
    }

    /// Why: a node serves nobody while it lets go of keys. An hour's that are all past the window go with
    /// the batches that come, some with each: of one stream that has many, and of many that have one.
    #[test]
    fn a_batch_lets_go_of_no_more_than_its_share() {
        let mut k = Keys::new(WINDOW);
        show(&mut k, 0, 0, 100, &(1..=255).collect::<Vec<_>>());
        show(&mut k, 1, 0, 1000, &[1]);
        // (two for its own, and 64)
        assert_eq!((has(&k, 0), k.look.front()), (255 - 66, Some(&(160, 0))));

        // (of its own stream as many, and as many again in turn: by how many it brings)
        let mut k = Keys::new(WINDOW);
        show(&mut k, 0, 0, 100, &(1..=255).collect::<Vec<_>>());
        show(&mut k, 0, 255, 1000, &[1, 2, 3]);
        assert_eq!(has(&k, 0), 255 + 3 - 2 * (2 * 3 + 64));

        let mut k = Keys::new(WINDOW);
        (0..200).for_each(|row| show(&mut k, row, 0, 100, &[1]));
        show(&mut k, 200, 0, 1000, &[1]);
        // (one to let go of a key, and one to see that the stream has no more)
        assert_eq!((k.len, k.look.len()), (200 - 33 + 1, 200 - 33 + 1));
    }

    /// Why: past the cap on all, each stream gives a quarter in turn, or the first would lose all it has. At
    /// the cap nothing is to be done, or each batch would go through the streams for nothing.
    #[test]
    fn past_the_cap_on_all_each_stream_gives_some() {
        let mut k = Keys::new(Window { all: 16, ..WINDOW });
        show(&mut k, 0, 0, 100, &[1, 2, 3, 4, 5, 6, 7, 8]);
        show(&mut k, 1, 0, 101, &[1, 2, 3, 4, 5, 6, 7, 8]);
        assert_eq!((k.len, &k.look), (16, &[(160, 0), (161, 1)].into()));
        show(&mut k, 2, 0, 110, &[1, 2, 3, 4]);
        assert_eq!([0, 1, 2].map(|row| has(&k, row)), [6, 6, 4]);
        // (and each that has some left is looked at again after a window)
        assert_eq!(k.look, [(170, 2), (170, 0), (170, 1)]);
    }

    /// Why: a stream whose keys all went past the window has no row left, and is asked of no more:
    /// one shown since starts a row again, and nothing of the old one is let go of twice.
    #[test]
    fn a_stream_with_none_left_has_nothing_to_let_go_of() {
        let mut k = Keys::new(WINDOW);
        show(&mut k, 0, 0, 0, &[1]);
        show(&mut k, 1, 0, 0, &[1]);
        show(&mut k, 2, 0, 1_000, &[1]);
        assert!(k.rows[0].is_none() && k.rows[1].is_none() && k.len == 1);
        assert!(!k.pop(0, 1_000, true) && !k.pop(1, 1_000, false));
        show(&mut k, 0, 1, 1_000, &[2]);
        assert_eq!(k.len, 2);
    }

    /// Why: the streams wait in a row to be looked at. One that a clock ten minutes ahead put there would
    /// keep all behind it from going till then.
    #[test]
    fn a_stream_of_a_clock_minutes_ahead_does_not_hold_up_the_others() {
        let mut k = Keys::new(WINDOW);
        show(&mut k, 0, 0, 700, &[1]);
        show(&mut k, 1, 0, 100, &[1]);
        assert_eq!((k.len, &k.look), (1, &[(160, 1)].into()));
        // (what is a minute ahead is no more than two clocks may differ by)
        assert!(!k.pop(1, 40, false) && k.pop(1, 39, false));
    }

    /// Why: an operator is told how far back the keys go: as far as they did at the worst, for a window from
    /// then on, and not of a cap that took some long before.
    #[test]
    fn how_far_back_the_keys_go_is_the_least_of_late() {
        let mut k = Keys::new(Window { each: 1, ..WINDOW });
        show(&mut k, 0, 0, 100, &[1]);
        assert_eq!(k.window_s(100), 60);
        // (each takes the one before it: of 5 s, of 20 s 60 s later, of 9 s 61 s after that)
        for (i, (s, back)) in [(105, 5), (125, 5), (165, 5), (226, 60), (235, 9)]
            .into_iter()
            .enumerate()
        {
            show(&mut k, 0, 1 + i as u64, s, &[2]);
            assert_eq!(k.window_s(s), back, "at {s}");
        }
    }

    /// Why: a map is as large as it ever was, and there are 256: an index that once was at its cap and is
    /// not any more gives the memory back. (One key at a time, so not each time that one goes.)
    #[test]
    fn a_part_that_is_nearly_empty_gives_memory_back() {
        let mut k = Keys::new(WINDOW);
        let of = |part: usize, n: u64| (part as u64) << 40 | n;
        let mut its = Its::default();
        let all = [(0, 2000), (1, 100)];
        for (part, n) in all {
            for i in 0..n {
                let key = of(part, i);
                let n = its.push(Seen {
                    key,
                    idx: 0,
                    upto: 0,
                    s: 0,
                    lid: 0,
                });
                k.by_key[part].insert(key, n);
                k.len += 1;
            }
        }
        k.rows.push(Some(Box::new(its)));
        let was = [0, 1].map(|p| k.by_key[p].capacity());
        assert!(was[0] > 1024 && was[1] <= 1024, "{was:?}");
        // (an eighth of it or more is in use)
        while k.by_key[0].len() > was[0] / 8 {
            assert!(k.pop(0, 0, true));
        }
        assert_eq!(k.by_key[0].capacity(), was[0]);
        assert!(k.pop(0, 0, true));
        let now = k.by_key[0].capacity();
        assert!((was[0] / 4..was[0]).contains(&now), "{now} of {}", was[0]);
        // (and a small one stays as it is)
        while k.pop(0, 0, true) {}
        assert_eq!((k.by_key[1].len(), k.by_key[1].capacity()), (0, was[1]));
    }

    /// Why: the memory of keys that went is to go too, though the stream has more that came after.
    #[test]
    fn a_stream_s_pieces_go_with_their_keys() {
        let mut its = Its::default();
        let e = |idx| Seen {
            key: idx,
            idx,
            upto: 0,
            s: 0,
            lid: 0,
        };
        let all = 3 * PIECE as u64;
        for i in 0..all {
            assert_eq!(its.push(e(i)), i);
        }
        for i in 0..all {
            assert_eq!(its.pieces.len() as u64, (all - i).div_ceil(PIECE as u64));
            assert_eq!(its.get(i).map(|e| e.idx), Some(i));
            its.pop();
            assert!(its.get(i).is_none());
        }
        assert!(its.pieces.is_empty());
    }

    /// Why: a cap on all leaves each of many streams with a few keys, and what stays allocated for a stream
    /// goes by what it has, not by what it had: else thousands of them take the node's memory.
    #[test]
    fn a_stream_that_keeps_few_of_its_keys_takes_little() {
        let mut its = Its::default();
        let e = Seen {
            key: 0,
            idx: 0,
            upto: 0,
            s: 0,
            lid: 0,
        };
        (0..2000).for_each(|_| {
            its.push(e);
        });
        (0..1900).for_each(|_| its.pop());
        let room: usize = its.pieces.iter().map(Vec::capacity).sum();
        assert!(room <= its.len() + 128, "{room} for {}", its.len());
    }

    /// Why: at a cap keys come and go all the time, and a map that grows by the slots of those that went
    /// takes the node's memory: what it holds room for goes by the keys it has.
    #[test]
    fn maps_at_the_cap_hold_room_for_what_they_have() {
        let mut k = Keys::new(Window {
            all: 300_000,
            each: usize::MAX,
            ms: 600_000,
        });
        for row in 0..1000u32 {
            let keys: Vec<Vec<u8>> = (0..2000u32)
                .map(|e| [row.to_le_bytes(), e.to_le_bytes()].concat())
                .collect();
            let evs: Vec<(u64, &[u8], &[u8])> =
                keys.iter().map(|k| (0, &k[..], &b"x"[..])).collect();
            let log = LogId {
                stream: format!("s{row}"),
                writer: "w".into(),
                epoch: 1,
            };
            let r = Rec {
                lid: 0,
                count: 2000,
                first: 0,
                idx: 1,
                seen: 1,
                off: 0,
                len: 1,
                ident: 1,
                accept_ms: 100_000,
                upto: 1,
                prev: (0, 0),
            };
            k.shown(row, &r, Batch::encode_keyed(&log, 0, &evs).unwrap());
        }
        let slots: usize = k.by_key.iter().map(|m| m.capacity()).sum();
        assert!(slots <= 2 * k.len, "{slots} slots for {} keys", k.len);
    }

    /// Why: a map that grows hashes all of its own again, while the node serves nobody: it is of a 256th.
    #[test]
    fn each_part_has_a_share_of_the_keys() {
        let all: BTreeSet<_> = (0..256).map(|i| part(i << 40 | 7)).collect();
        assert_eq!(all, (0..256).collect());
    }

    /// Why: an operator sets the caps by what a node says that the keys take.
    #[test]
    fn what_the_keys_take_is_what_was_allocated_for_them() {
        let mut k = Keys::new(WINDOW);
        assert_eq!(k.bytes(), 0);
        // (17 a slot of the maps; 8 a row; 16 + 56 a stream and 32 + 24 for each of its first four keys and
        // pieces; 32 a key)
        for (n, more) in [(1u64, 0), (2, 1), (3, 2)] {
            show(&mut k, more, n, 100, &[n as u8]);
            let slots: usize = k.by_key.iter().map(|m| m.capacity()).sum();
            let rows = k.rows.capacity();
            let want = 17 * slots as u64 + 8 * rows as u64 + n * (16 + 56 + 4 * 56) + n * 32;
            assert_eq!(k.bytes(), want);
            assert!(slots as u64 >= n && rows as u64 >= n);
        }
    }

    /// Why: a clock that was far ahead is put right, and the first that comes then is what says so. By the
    /// time the log had, its key would be of a moment ago, though it was an hour.
    #[test]
    fn the_first_batch_after_a_clock_was_far_ahead_goes_by_its_own_time() {
        let mut n = One::new();
        for (writer, ms) in [("a", 1 << 40), ("b", 3_600_000)] {
            let b = keyed("s", (writer, 1), 0, &[1]);
            n.put(group(ms, &[(Kind::Append, &b)]));
            n.apply();
        }
        assert_eq!(left(&n.log[1]), [1]);
    }

    /// Why: what is within the window goes by the time that the next batch will count as of, which is no
    /// earlier than any age took what was written.
    #[test]
    fn a_batch_is_looked_at_by_the_time_it_will_have() {
        let mut n = One::new();
        n.put(group(1 << 40, &[(Kind::Command, b"aged:s:7200000")]));
        n.apply();
        assert_eq!(n.table.counts(3_600_000), 7_200_000);
        n.put(group(
            3_600_000,
            &[(Kind::Append, &keyed("s", ("a", 1), 0, &[1]))],
        ));
        n.apply();
        assert_eq!(n.table.left.ms, 7_200_000);
    }

    /// Why: that an append opens its stream kept whole, or tiered, goes with the op into the log. A group that has
    /// a copy of an event left out is written again op by op, and an opener written plain would open an ordinary
    /// stream.
    #[test]
    fn a_group_that_is_rewritten_keeps_what_each_append_says_of_its_stream() {
        let mut n = One::new();
        n.put(group(1, &[(Kind::Append, &keyed("s", ("a", 1), 0, &[1]))]));
        n.apply();
        // (the second is a copy of the first: left out, and so the group is rewritten)
        let mut g = 2u64.to_le_bytes().to_vec();
        op::put_as(
            &mut g,
            Kind::Append,
            true,
            1,
            7,
            &[&keyed("t", ("w", 1), 0, &[0])],
        );
        op::put(
            &mut g,
            Kind::Append,
            1,
            8,
            &[&keyed("s", ("b", 1), 0, &[1])],
        );
        // (and one that opens its stream tiered: `Stream::tier`)
        op::put_opening(
            &mut g,
            Kind::Append,
            (false, true),
            1,
            9,
            &[&keyed("u", ("w", 1), 0, &[2])],
        );
        n.put(g);
        let ops = op::ops(&n.log[1], op::GROUP_HEAD).unwrap();
        assert_eq!(
            ops.iter().map(|o| (o.whole, o.tier)).collect::<Vec<_>>(),
            [(true, false), (false, false), (false, true)]
        );
    }

    /// Why: a drop that is logged takes the copy before what is logged after it: left out there, the event is
    /// nowhere. So does the word that the archive has it, if a limit waited for that.
    #[test]
    fn nothing_is_left_out_while_what_may_take_its_copy_is_not_applied() {
        let stored = [1u64, 1].map(u64::to_le_bytes).concat();
        let all = [
            (Kind::Drop, retain(2, None)),
            (Kind::Stored, stored),
            (Kind::Command, vec![]),
            (
                Kind::Recorded,
                [&[1, 0, 0, 0, b'x'][..], &[0xff; 8], b"other"].concat(),
            ),
        ];
        for (kind, d) in all {
            let mut n = One::new();
            n.put(group(1, &[(Kind::Append, &keyed("s", ("a", 1), 0, &[1]))]));
            n.apply();
            n.put(group(2, &[(kind, &d)]));
            n.put(group(3, &[(Kind::Append, &keyed("s", ("b", 1), 0, &[1]))]));
            assert_eq!(left(&n.log[2]), [1], "{kind:?}");
            (0..2).for_each(|_| n.apply());
            n.put(group(4, &[(Kind::Append, &keyed("s", ("c", 1), 0, &[1]))]));
            // (and once it is, the copy that came after it counts)
            assert_eq!(left(&n.log[3]), [0u8; 0], "{kind:?}");
        }
    }

    /// Why: what retention took is no copy that a reader can come back for, so what is sent again then is
    /// all there is of it: by the log's end, by a stream's bytes, by its age, and by its tenant's.
    #[test]
    fn an_event_whose_copy_retention_took_is_stored_again() {
        let ends = |d: &[u8]| d == retain(2, None) || d == retain(1, Some((1, 0)));
        for (kind, d) in [
            (Kind::Drop, retain(2, None)),
            (Kind::Drop, retain(1, Some((1, 0)))),
            (Kind::Drop, retain(1, Some((1 << 20, 2000)))),
            (Kind::Command, b"aged:s:2000".to_vec()),
        ] {
            let mut n = One::new();
            n.put(group(
                1000,
                &[(Kind::Append, &keyed("s", ("a", 1), 0, &[1]))],
            ));
            let more = keyed("s", ("c", 1), 0, &[2]);
            n.put(group(2400, &[(Kind::Append, &more)]));
            n.put(group(2500, &[(kind, &d)]));
            (0..3).for_each(|_| n.apply());
            n.put(group(
                3000,
                &[(Kind::Append, &keyed("s", ("b", 1), 0, &[1]))],
            ));
            assert_eq!(left(&n.log[3]), [1], "{}", String::from_utf8_lossy(&d));
            if !ends(&d) {
                // (and one that is not past its age yet is there)
                let again = keyed("s", ("d", 1), 0, &[2]);
                n.put(group(3000, &[(Kind::Append, &again)]));
                assert_eq!(left(&n.log[4]), [0u8; 0]);
            }
        }
    }

    /// Why: what an owner writes is never left out, so its keys would only take the room of others'.
    #[test]
    fn an_owner_s_keys_are_not_kept() {
        let mut n = One::new();
        let r = Rec {
            lid: 0,
            count: 1,
            first: 0,
            idx: 1,
            seen: 1,
            off: 0,
            len: 1,
            ident: 1,
            accept_ms: 1,
            upto: 1,
            prev: (0, 0),
        };
        n.keys.shown(0, &r, keyed("s", (OWNER, 1), 0, &[1]));
        assert_eq!(n.keys.len, 0);
    }

    /// Why: a new leader's log may end with what another leader logged and it did not apply, as a
    /// delete: an event sent again then, left out for the copy that the delete takes, would be
    /// nowhere. So it is stored twice, till the leader has applied what its log had as it came to
    /// lead; from then on it is left out again. (`CellDedup`'s `own_term`.)
    #[test]
    fn a_new_leader_leaves_nothing_out_till_it_applied_what_its_log_had() {
        let del = [&u64::MAX.to_le_bytes()[..], b"s"].concat();
        let mut n = One::new();
        n.put(group(1, &[(Kind::Append, &keyed("s", ("a", 1), 0, &[1]))]));
        n.apply();
        // (another leader logged it, and this node did not apply it)
        n.log.push(group(2, &[(Kind::Delete, &del)]).into());
        n.keys.leads(n.log.len() as u64);
        // (of an epoch past the delete's)
        n.put(group(3, &[(Kind::Append, &keyed("s", ("b", 2), 0, &[1]))]));
        assert_eq!(left(&n.log[2]), [1]);
        (0..2).for_each(|_| n.apply());
        assert_eq!(seen(&n.log, "s"), [1].into());

        // (and once it applied up to there, a copy counts)
        let mut n = One::new();
        n.put(group(1, &[(Kind::Append, &keyed("s", ("a", 1), 0, &[1]))]));
        n.log
            .push(group(2, &[(Kind::Append, &keyed("t", ("x", 1), 0, &[2]))]).into());
        n.keys.leads(n.log.len() as u64);
        n.apply();
        n.put(group(3, &[(Kind::Append, &keyed("s", ("b", 1), 0, &[1]))]));
        assert_eq!(left(&n.log[2]), [1], "the log it came with is not applied");
        n.apply();
        n.put(group(4, &[(Kind::Append, &keyed("s", ("c", 1), 0, &[1]))]));
        assert_eq!(left(&n.log[3]), [0u8; 0]);
    }

    /// Why: a step of a tenant's move may take its streams from readers, as a delete does.
    #[test]
    fn nothing_is_left_out_while_a_move_is_not_applied() {
        let mut n = One::new();
        n.put(group(1, &[(Kind::Append, &keyed("s", ("a", 1), 0, &[1]))]));
        n.apply();
        n.put(group(2, &[(Kind::Move, b"{}")]));
        for (i, has) in [(2, vec![1]), (3, vec![])] {
            let w = format!("w{i}");
            n.put(group(3, &[(Kind::Append, &keyed("s", (&w, 1), 0, &[1]))]));
            assert_eq!(left(&n.log[i]), has);
            n.apply();
        }
    }

    #[derive(Clone, Copy, Debug)]
    enum Gap {
        No,
        /// It leaves one before it.
        Leaves,
        /// Its first event fills the oldest that its log has.
        Fills,
    }

    /// (stream, writer, keys)
    #[derive(Clone, Debug)]
    enum Do {
        Append(u8, u8, Vec<u8>, Gap),
        /// Of two streams' batches and a delete between them, as one entry.
        Mixed(u8, u8),
        Delete(u8),
        Apply(u8),
        /// Of what is that many entries back, or of what a stream has past so many bytes, or both.
        Drop(u8, Option<u16>),
        /// Another led for a while, and wrote over some of what was not applied.
        Lead(u8),
    }

    fn step() -> impl Strategy<Value = Do> {
        let keys = prop::collection::vec(0u8..5, 1..4);
        let gap = prop_oneof![7 => Just(Gap::No), 1 => Just(Gap::Leaves), 2 => Just(Gap::Fills)];
        prop_oneof![
            6 => (0u8..2, 0u8..3, keys, gap).prop_map(|(s, w, k, g)| Do::Append(s, w, k, g)),
            1 => (0u8..2, 1u8..5).prop_map(|(s, k)| Do::Mixed(s, k)),
            1 => (0u8..2).prop_map(Do::Delete),
            6 => (1u8..4).prop_map(Do::Apply),
            1 => (0u8..4).prop_map(Do::Lead),
            1 => (0u8..5, prop::option::of(1u16..600)).prop_map(|(n, b)| Do::Drop(n, b)),
        ]
    }

    proptest! {
        #![proptest_config(ProptestConfig { cases: 512, ..Default::default() })]

        /// Why: an event left out for one that nobody can read is lost, though it was acknowledged. And
        /// one whose copy readers had as it was logged is stored once. (`CellDedup::NoLoss`.)
        #[test]
        fn what_is_left_out_is_what_readers_have(steps in prop::collection::vec(step(), 1..60)) {
            let mut n = One::new();
            let (mut next, mut ms) = (BTreeMap::<(u8, u8), u64>::new(), 1000);
            let mut epoch = [1, 1];
            let mut gaps = BTreeMap::<(u8, u8, u64), VecDeque<u64>>::new();
            // (for each entry, by stream: the keys that were sent, whether or not they are in it)
            let mut sent: Vec<Vec<(String, BTreeSet<u8>)>> = vec![];
            let mut fresh = 0;
            for d in steps {
                ms += 1;
                match d {
                    Do::Append(s, w, mut k, gap) => {
                        let gaps = gaps.entry((s, w, epoch[s as usize])).or_default();
                        let mut filled = None;
                        match gap {
                            Gap::No => {}
                            Gap::Leaves => {
                                let at = next.entry((s, w)).or_default();
                                gaps.push_back(*at);
                                *at += 1;
                            }
                            Gap::Fills => filled = gaps.pop_front(),
                        }
                        filled.iter().for_each(|_| k.truncate(1));
                        let at = match &mut filled {
                            Some(at) => at,
                            None => next.entry((s, w)).or_default(),
                        };
                        let name = format!("s{s}");
                        let b = keyed(&name, (&format!("w{w}"), epoch[s as usize]), *at, &k);
                        *at += k.len() as u64;
                        let before = seen(&n.log[..n.applied], &name);
                        let was = n.keys.dropped;
                        let calm = n.keys.quiet <= n.applied as u64;
                        n.put(group(ms, &[(Kind::Append, &b)]));
                        let known = k.iter().filter(|k| before.contains(k)).count() as u64;
                        prop_assert!(n.keys.dropped - was <= k.len() as u64);
                        prop_assert!(calm || n.keys.dropped == was);
                        if calm {
                            prop_assert!(n.keys.dropped - was >= known, "{known} of {k:?} were there");
                        }
                        // (or it has it itself)
                        let is = left(n.log.last().unwrap());
                        prop_assert!(k.iter().all(|k| *k == 0 || before.contains(k) || is.contains(k)), "{is:?} of {k:?}, {before:?}");
                        sent.push(vec![(name, k.into_iter().filter(|k| *k > 0).collect())]);
                    }
                    Do::Mixed(s, k) => {
                        fresh += 1;
                        let (name, w) = (format!("s{s}"), format!("m{fresh}"));
                        let del = [&u64::MAX.to_le_bytes()[..], name.as_bytes()].concat();
                        let one = keyed(&name, (&w, epoch[s as usize]), 0, &[k]);
                        epoch[s as usize] += 1;
                        next.retain(|a, _| a.0 != s);
                        let two = keyed(&name, (&w, epoch[s as usize]), 0, &[k]);
                        n.put(group(ms, &[(Kind::Append, &one), (Kind::Delete, &del), (Kind::Append, &two)]));
                        sent.push(vec![(name, [k].into())]);
                    }
                    Do::Delete(s) => {
                        let del = [&u64::MAX.to_le_bytes()[..], format!("s{s}").as_bytes()].concat();
                        n.put(group(ms, &[(Kind::Delete, &del)]));
                        epoch[s as usize] += 1;
                        next.retain(|a, _| a.0 != s);
                        sent.push(vec![]);
                    }
                    Do::Drop(back, most) => {
                        let to = (n.log.len() as u64).saturating_sub(back as u64).max(1);
                        n.put(group(ms, &[(Kind::Drop, &retain(to, most.map(|m| (m as u64, 0))))]));
                        sent.push(vec![]);
                    }
                    Do::Apply(m) => (0..m).for_each(|_| if n.applied < n.log.len() { n.apply() }),
                    Do::Lead(cut) => {
                        let to = n.log.len().saturating_sub(cut as usize).max(n.applied);
                        n.log.truncate(to);
                        sent.truncate(to);
                        n.keys.leads(to as u64); // (`Core::give`)
                    }
                }
                // wherever the log is cut: a batch that readers have has its keys, there or before
                let mut t = Table::new(1);
                for (i, e) in n.log.iter().enumerate() {
                    let row = std::cell::Cell::new(false);
                    let mut show = |_: u32, r: &Rec| row.set(row.get() || r.idx == i as u64 + 1);
                    crate::seg::apply(&mut t, i as u64 + 1, e, &mut show, |_, _, _, _| {}).unwrap();
                    if row.get() {
                        let has = shown(&n.log[..=i]);
                        for (s, keys) in &sent[i] {
                            let it = has.get(s).cloned().unwrap_or_default();
                            prop_assert!(keys.iter().all(|k| it.contains(k)), "entry {}: {keys:?} of {it:?}", i + 1);
                        }
                    }
                }
            }
        }

        /// Why: the index takes a bounded part of the memory, whatever comes, and is not gone through to
        /// keep to that. What it lets go of is the oldest: the newest is what is sent again soonest.
        #[test]
        fn the_index_keeps_to_its_caps_and_to_the_newest(
            all in prop::collection::vec((0u32..5, prop::collection::vec(0u8..255, 1..6), 0u64..40), 1..120)
        ) {
            let window = Window { ms: 60_000, each: 7, all: 15 };
            let (mut k, mut s, mut n) = (Keys::new(window), 1, 0);
            for (i, (row, keys, after)) in all.into_iter().enumerate() {
                (s, n) = (s + after, n + keys.len() as u64);
                let name = format!("s{row}");
                let b = keyed(&name, ("w", 1), i as u64 * 9, &keys);
                let r = Rec { lid: 0, count: 1, first: 0, idx: i as u64, seen: i as u64, off: 0, len: 1, ident: 1, accept_ms: s * 1000, upto: n, prev: (0, 0) };
                k.shown(row, &r, b.clone());
                let its = |row: usize| k.rows[row].as_ref().map_or(0, |i| i.len());
                prop_assert!(k.len <= 15, "{}", k.len);
                prop_assert!((0..k.rows.len()).all(|r| its(r) <= 7));
                prop_assert_eq!((0..k.rows.len()).map(its).sum::<usize>(), k.len);
                // (each stream that has any is to be looked at, once)
                let mut rows: Vec<_> = k.look.iter().map(|l| l.1 as usize).collect();
                rows.sort_unstable();
                prop_assert_eq!(rows, (0..k.rows.len()).filter(|&r| k.rows[r].is_some()).collect::<Vec<_>>());
                // every key that is found is one that is there, and this batch's newest is
                for (key, n) in k.by_key.iter().flatten() {
                    prop_assert!(k.rows.iter().flatten().any(|i| i.get(*n).is_some_and(|e| e.key == *key)));
                }
                if let Some((_, key)) = digests(&Batch::parse(b).unwrap()).last() {
                    prop_assert!(k.by_key[part(*key)].contains_key(key));
                }
            }
            // and all go, some a batch, once their time is over
            for i in 0..20 {
                let r = Rec { lid: 0, count: 1, first: 0, idx: 999, seen: 999, off: 0, len: 1, ident: 1, accept_ms: (s + 100 + i * 100) * 1000, upto: n, prev: (0, 0) };
                k.shown(9, &r, keyed("t", ("w", 1), i, &[0]));
            }
            prop_assert!(k.len == 0 && k.look.is_empty(), "{}", k.len);
        }
    }
}
