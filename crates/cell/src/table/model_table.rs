//! The table against a reference that keeps every batch it ever took and works each answer out
//! from all of them, over the same random entries.
use super::*;
use crate::op::{self, GROUP_HEAD};
use leader0_wire::cursor::{FOLDED, join_positions};
use leader0_wire::proto::{Batch, LogId};
use proptest::prelude::*;

#[derive(Clone, Debug)]
pub enum Do {
    Append {
        s: usize,
        w: usize,
        epoch: u64,
        first: u64,
        n: usize,
        salt: u8,
    },
    Own {
        s: usize,
        epoch: u64,
        first: Option<u64>,
        n: usize,
        salt: u8,
        expect: bool,
        ckpt: bool,
    },
    Claim {
        s: usize,
        epoch: u64,
    },
    Delete {
        s: usize,
        by: Option<u64>,
    },
    /// The entries before the `back` last go, but for what the two streams keep: so many bytes, of
    /// the batches that are not older than so many ms.
    Drop {
        back: u64,
        most: [Option<u64>; 2],
        ages: [u64; 2],
        halved: u32,
        /// The cell has an archive.
        archive: bool,
        /// The other streams are limited too.
        rest: bool,
    },
    /// The cell was made again, by when producers may have had that epoch.
    Again(u64),
    /// The archive has the entries from `first` on, all but the last so many. (With 0 this one
    /// too, which cannot be)
    Stored {
        first: u64,
        back: u64,
    },
    /// A group's position.
    Commit {
        s: usize,
    },
    Cut,
}

pub const STREAMS: [&str; 2] = ["a", "b/c"];
const WRITERS: [&str; 2] = ["w", "x"];

pub fn step() -> impl Strategy<Value = Do> {
    let (s, w, e) = (0usize..2, 0usize..2, 1u64..4);
    prop_oneof![
        12 => (s.clone(), w, e.clone(), 0u64..9, 1usize..4, 0u8..2)
            .prop_map(|(s, w, epoch, first, n, salt)| Do::Append { s, w, epoch, first, n, salt }),
        6 => (s.clone(), e.clone(), prop::option::weighted(0.2, 0u64..9), 1usize..3, 0u8..2, any::<bool>(), any::<bool>())
            .prop_map(|(s, epoch, first, n, salt, expect, ckpt)| Do::Own { s, epoch, first, n, salt, expect, ckpt }),
        2 => (s.clone(), 1u64..6).prop_map(|(s, epoch)| Do::Claim { s, epoch }),
        1 => (s, prop::option::of(e)).prop_map(|(s, by)| Do::Delete { s, by }),
        2 => (0u64..12, [most(), most()], [age(), age()], 0u32..2, any::<bool>(), prop::bool::weighted(0.7))
            .prop_map(|(back, most, ages, halved, archive, rest)| Do::Drop { back, most, ages, halved, archive, rest }),
        2 => (prop_oneof![3 => Just(1), 1 => 1u64..30], 0u64..16).prop_map(|(first, back)| Do::Stored { first, back }),
        1 => (0usize..2).prop_map(|s| Do::Commit { s }),
        1 => (0u64..4).prop_map(Do::Again),
        1 => Just(Do::Cut),
    ]
}

fn most() -> impl Strategy<Value = Option<u64>> {
    prop::option::weighted(0.9, 0u64..400)
}
fn age() -> impl Strategy<Value = u64> {
    prop_oneof![Just(99), 0u64..20]
}

/// When entry `idx` is accepted: some leaders' clocks are behind the last one's.
pub fn time(idx: u64) -> u64 {
    100_100 + idx - (idx % 7) / 5 * 4
}

/// What its leader says of that: one in a while by a clock that is far ahead, or far behind.
fn said(idx: u64) -> u64 {
    match (idx % 11, idx % 13) {
        (4, _) => time(idx) + 200_000,
        (_, 9) => time(idx) - 70_000,
        _ => time(idx),
    }
}

/// A drop's, whose clock may be ahead of its entry's.
fn from_ms(idx: u64, age: u64) -> u64 {
    (time(idx) + 5).saturating_sub(age)
}

fn batch(stream: &str, writer: &str, epoch: u64, first: u64, n: usize, salt: u8) -> bytes::Bytes {
    let log = LogId {
        stream: stream.into(),
        writer: writer.into(),
        epoch,
    };
    let p = [salt];
    Batch::encode(&log, first, &vec![(7, &p[..]); n]).unwrap()
}

/// `d` as entry `idx`; `len`: an owned stream's length now.
pub fn encode(d: &Do, len: impl Fn(usize) -> u64, idx: u64, oldest: &mut u64) -> Vec<u8> {
    encode_at(d, len, (idx, idx), oldest)
}

/// `now`: what the entry's time goes by, for logs whose entries are not at the same places.
pub fn encode_at(
    d: &Do,
    len: impl Fn(usize) -> u64,
    (idx, now): (u64, u64),
    oldest: &mut u64,
) -> Vec<u8> {
    let mut b = time(now).to_le_bytes().to_vec();
    let mut put = |k, body: &[&[u8]]| op::put(&mut b, k, 0, 0, body);
    match *d {
        Do::Append {
            s,
            w,
            epoch,
            first,
            n,
            salt,
        } => {
            put(
                Kind::Append,
                &[&batch(STREAMS[s], WRITERS[w], epoch, first, n, salt)],
            );
        }
        Do::Own {
            s,
            epoch,
            first,
            n,
            salt,
            expect,
            ckpt,
        } => {
            let at = first.unwrap_or(len(s));
            let e = if expect { at } else { u64::MAX };
            let x = batch(STREAMS[s], OWNER, epoch, at, n, salt);
            put(Kind::Own, &[&e.to_le_bytes(), &[ckpt as u8], &x]);
        }
        Do::Claim { s, epoch } => put(Kind::Claim, &[&epoch.to_le_bytes(), STREAMS[s].as_bytes()]),
        Do::Delete { s, by } => {
            put(
                Kind::Delete,
                &[&by.unwrap_or(u64::MAX).to_le_bytes(), STREAMS[s].as_bytes()],
            );
        }
        Do::Commit { s } => {
            let p = ("g", STREAMS[s], now, WireCursor::new());
            put(Kind::Commit, &[&serde_json::to_vec(&p).unwrap()]);
        }
        Do::Drop {
            back,
            most,
            ages,
            halved,
            archive,
            rest,
        } => {
            *oldest = (*oldest).max(idx.saturating_sub(back));
            // (one by its name, the other by its class, of which the longest is meant)
            let keep = |i: usize| {
                let from_ms = from_ms(now, ages[i]);
                most[i].map(|most| Keep { most, from_ms })
            };
            let all = Keep {
                most: 9999,
                from_ms: from_ms(now, 0),
            };
            let most = [("a", keep(0)), ("*", rest.then_some(all)), ("b/*", keep(1))];
            let most = most.map(|(k, b)| (k.to_string(), b)).into();
            let b = serde_json::to_vec(&(
                *oldest,
                Limits {
                    remote: Default::default(),
                    halved,
                    most,
                    taken: archive.then_some(0),
                    logs: None,
                },
            ))
            .unwrap();
            put(Kind::Drop, &[&b]);
        }
        Do::Stored { first, back } => {
            let last = idx.saturating_sub(back);
            put(Kind::Stored, &[&first.to_le_bytes(), &last.to_le_bytes()]);
        }
        Do::Again(epoch) => put(Kind::Again, &[&epoch.to_le_bytes()]),
        Do::Cut => {}
    }
    b
}

#[derive(Clone, Debug)]
struct Held {
    writer: String,
    epoch: u64,
    first: u64,
    end: u64,
    ident: u64,
    idx: u64,
    len: u64,
    /// The latest that a leader's clock said by then, or the least that one far less has said since.
    ms: u64,
    /// The entry that showed it (0: it waits); `ms` is that one's from then on.
    seen: u64,
}

#[derive(Debug, Default)]
pub struct Ref {
    /// Every batch taken and not deleted, in the order that they were shown.
    took: Vec<Held>,
    /// The writers' epochs that had one which waited, and was due: nothing may be left of them but that.
    knew: Vec<(String, u64)>,
    floor: u64,
    claim: Option<u64>,
    len: u64,
    ckpt: Option<u64>,
    /// The last entry that an archive has.
    stored: u64,
    /// With an archive, the last entry when it came, if there were limits by then: they took what they
    /// took. (None: without one)
    taken: Option<u64>,
    /// Some stream was limited by now.
    limited: bool,
    /// Each drop's entry, the oldest that it left, what the stream keeps, and that of the others.
    drops: Vec<(u64, u64, Option<Keep>, u32)>,
    /// When its group's position was committed, and by which entry.
    position: Option<(u64, u64)>,
    /// The newest epoch from before the cell was made again: what is missing of it never comes.
    again: u64,
}

impl Ref {
    /// Whether the archive has yet to have entry `idx`: no limit takes it before.
    fn safe(&self, idx: u64) -> bool {
        self.taken.is_some_and(|t| idx > t.max(self.stored))
    }

    /// The oldest time a batch of it may be of.
    fn age_floor(&self) -> u64 {
        let all = self.drops.iter().filter_map(|d| d.2);
        all.map(|k| k.from_ms).max().unwrap_or(0)
    }

    /// The batches readers see: all after the newest that is past its age, or has as many bytes
    /// after it as the stream had at any time since it was written. One that is of an owner's
    /// newest checkpoint on is neither.
    fn seen(&self) -> Vec<&Held> {
        let mut newer = 0;
        let mut out = vec![];
        for h in self.took.iter().rev().filter(|h| h.seen > 0) {
            let next = |i: usize| self.drops.get(i + 1).map_or(u64::MAX, |d| d.0);
            let since = (self.drops.iter().enumerate()).filter(|(i, _)| next(*i) > h.seen);
            let since: Vec<_> = since.map(|x| x.1).collect();
            let oldest = self.drops.iter().map(|d| d.1).max().unwrap_or(0);
            let most = |d: &&(u64, u64, Option<Keep>, u32)| match (d.2, h.seen >= oldest) {
                (None, true) => u64::MAX,
                (None, false) => 0,
                (Some(k), true) => k.most,
                (Some(k), false) => k.most >> d.3,
            };
            let most = since.iter().map(most).min().unwrap_or(u64::MAX);
            let pinned = self.ckpt.is_some_and(|c| h.first >= c) && !since.is_empty();
            let safe = h.seen >= oldest && self.safe(h.seen);
            if !pinned && !safe && (newer >= most || h.ms < self.age_floor()) {
                break;
            }
            out.push(h);
            newer += h.len;
        }
        out.reverse();
        out
    }

    /// The end of what readers see of a log: from its start, batch after batch.
    fn next(&self, w: &str, e: u64) -> u64 {
        let of = |h: &&Held| h.writer == w && h.epoch == e;
        let start = match w {
            OWNER => self
                .took
                .iter()
                .filter(of)
                .map(|h| h.first)
                .min()
                .unwrap_or(0),
            _ => 0,
        };
        let mut at = start;
        while let Some(h) = self.took.iter().filter(of).find(|h| h.first == at) {
            at = h.end;
        }
        at
    }
    fn append(&mut self, w: &str, h: Held, oldest: u64) -> Done {
        if h.epoch < self.floor {
            return Done::Refused(Refusal::Deleted(self.floor));
        }
        if self.claim.is_some() {
            return Done::Refused(Refusal::Other);
        }
        let newest = self.took.iter().filter(|x| x.writer == w).map(|x| x.epoch);
        let knew = self.knew.iter().filter(|x| x.0 == w).map(|x| x.1);
        let newest = newest.chain(knew).max();
        if let Some(e) = newest.filter(|&e| h.epoch < e) {
            return Done::Refused(Refusal::Fenced(e));
        }
        let next = self.next(w, h.epoch);
        if h.epoch <= self.again && h.first > next {
            return Done::Refused(Refusal::Lost(next));
        }
        let mine = |x: &&Held| x.writer == w && x.epoch == h.epoch;
        if let Some(x) = self
            .took
            .iter()
            .filter(mine)
            .find(|x| x.first < h.end && h.first < x.end)
        {
            // (the same batch, and still there: what retention took is on no disk)
            let same = (x.first, x.end, x.ident) == (h.first, h.end, h.ident);
            return match same && x.seen.max(x.idx) >= oldest {
                true => Done::Duplicate,
                false => Done::Taken,
            };
        }
        let (first, epoch, seen, ms) = (h.first, h.epoch, h.idx, h.ms);
        let mut next = self.next(w, epoch);
        self.took.push(h);
        let is = |x: &Held, next| x.writer == w && x.epoch == epoch && x.first == next;
        while let Some(i) = self.took.iter().position(|x| is(x, next)) {
            let h = self.took.remove(i);
            next = h.end;
            self.took.push(Held { seen, ms, ..h });
        }
        match first < next {
            true => Done::Stored(first),
            false => Done::Waits,
        }
    }

    /// A drop: one that waits, and is due, is as if it had never come.
    fn forget(&mut self, oldest: u64) {
        let due = |h: &mut Held| h.seen == 0 && h.idx < oldest;
        let due = self.took.extract_if(.., due);
        self.knew.extend(due.map(|h| (h.writer, h.epoch)));
    }
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 2000, ..Default::default() })]
    #[test]
    fn the_table_is_what_every_entry_so_far_comes_to(steps in prop::collection::vec(step(), 1..40)) {
        let mut t = Table::new(1);
        let mut r = [Ref::default(), Ref::default()];
        let (mut fills, mut shown) = (BTreeMap::new(), vec![]);
        let (mut oldest, mut ms, mut top) = (0, 0u64, 0);
        for (i, d) in steps.iter().enumerate() {
            let idx = i as u64 + 1;
            // (`core::form_alone`'s entry has no clock's time, and says nothing of what is before it)
            let now = if matches!(d, Do::Again(_)) { 0 } else { said(idx) };
            if !matches!(d, Do::Cut) {
                let was = ms;
                ms = match now {
                    0 => was,
                    now if now + 60_000 < was => now.max(top),
                    now => now.max(was),
                };
                for m in &mut r {
                    m.took.iter_mut().for_each(|h| h.ms = h.ms.min(ms));
                    m.position = m.position.map(|p| (p.0.min(ms), p.1));
                }
            }
            let b: bytes::Bytes = encode(d, |s| r[s].len, idx, &mut oldest).into();
            let mut ident = 0;
            let want = match *d {
                Do::Append { s, w, epoch, first, n, salt } => {
                    let x = batch(STREAMS[s], WRITERS[w], epoch, first, n, salt);
                    ident = op::ident(&x);
                    r[s].append(WRITERS[w], Held { writer: WRITERS[w].into(), epoch, first, end: first + n as u64, ident, idx, len: x.len() as u64, ms, seen: 0 }, oldest)
                }
                Do::Own { s, epoch, first, n, salt, ckpt, .. } => {
                    let m = &mut r[s];
                    let at = first.unwrap_or(m.len);
                    let x = batch(STREAMS[s], OWNER, epoch, at, n, salt);
                    ident = op::ident(&x);
                    let last = m.took.last().is_some_and(|h| (h.epoch, h.first, h.ident) == (epoch, at, ident));
                    match m.claim {
                        _ if epoch < m.floor => Done::Refused(Refusal::Deleted(m.floor)),
                        None => Done::Refused(Refusal::Fenced(0)),
                        Some(c) if epoch > c => Done::Refused(Refusal::Fenced(0)),
                        Some(c) if epoch < c => Done::Refused(Refusal::Fenced(c)),
                        _ if last => Done::Stored(at),
                        _ if at != m.len => Done::Refused(Refusal::NotNext(m.len)),
                        _ => {
                            m.len = at + n as u64;
                            m.ckpt = if ckpt { Some(at) } else { m.ckpt };
                            m.took.push(Held { writer: OWNER.into(), epoch, first: at, end: m.len, ident, idx, len: x.len() as u64, ms, seen: idx });
                            Done::Stored(at)
                        }
                    }
                }
                Do::Claim { s, epoch } => {
                    let m = &mut r[s];
                    match m.claim {
                        _ if epoch < m.floor => Done::Refused(Refusal::Deleted(m.floor)),
                        None if !m.took.is_empty() || !m.knew.is_empty() => Done::Refused(Refusal::Other),
                        Some(c) if epoch <= c => Done::Refused(Refusal::Fenced(c)),
                        _ => {
                            m.claim = Some(epoch);
                            Done::Claimed { len: m.len, ckpt: m.ckpt }
                        }
                    }
                }
                Do::Delete { s, by } => {
                    let m = &mut r[s];
                    match (m.claim, by) {
                        (Some(c), Some(by)) if by < c => Done::Refused(Refusal::Fenced(c)),
                        _ => match m.took.iter().map(|h| h.epoch).chain(m.knew.iter().map(|x| x.1)).chain(m.claim).max() {
                            None => Done::Deleted(0),
                            Some(e) => {
                                let drops = std::mem::take(&mut m.drops);
                                *m = Ref { floor: m.floor.max(e + 1), drops, stored: m.stored, taken: m.taken, limited: m.limited, position: m.position, again: m.again, ..Ref::default() };
                                Done::Deleted(m.floor)
                            }
                        },
                    }
                }
                Do::Drop { most, ages, halved, archive, rest, .. } => {
                    for (i, m) in r.iter_mut().enumerate() {
                        // (what the limits took before there was an archive does not come back)
                        let before = if m.limited { idx - 1 } else { 0 };
                        m.taken = archive.then(|| m.taken.unwrap_or(before));
                        m.limited |= rest || most.iter().any(Option::is_some);
                        let keep = most[i].map(|most| Keep { most, from_ms: from_ms(idx, ages[i]).min(ms) });
                        m.drops.push((idx, oldest, keep, halved));
                        m.forget(oldest);
                    }
                    // (the ages that it took, of the classes that it has)
                    let took = most.iter().zip(ages).filter(|x| x.0.is_some()).map(|x| x.1);
                    let took = took.chain(rest.then_some(0)).map(|a| from_ms(idx, a).min(ms));
                    top = top.max(took.max().unwrap_or(0));
                    Done::Committed
                }
                Do::Stored { first, back } => {
                    let last = idx.saturating_sub(back);
                    // (none is left out before it, and it says nothing of itself)
                    match back > 0 && first <= r[0].stored + 1 {
                        true => {
                            r.iter_mut().for_each(|m| m.stored = m.stored.max(last));
                            Done::Committed
                        }
                        false => Done::Refused(Refusal::Malformed),
                    }
                }
                Do::Again(epoch) => {
                    r.iter_mut().for_each(|m| m.again = m.again.max(epoch));
                    Done::Committed
                }
                Do::Commit { s } => {
                    r[s].position = Some((ms, idx));
                    Done::Committed
                }
                Do::Cut => {
                    let f = t.cut();
                    fills.insert(f.seg, f.recs);
                    continue;
                }
            };
            let o = op::op_at(&b, GROUP_HEAD).unwrap();
            let got = t.apply((idx, now), &b, &o, ident, &mut |s, rec| {
                shown.push((s, *rec));
            });
            // (the batch taken last is known; another held is `Taken`, for its index to say)
            match (&got, &want) {
                (Done::Taken, Done::Duplicate) => {}
                _ => prop_assert_eq!(&got, &want, "{:?}", d),
            }
            // (a row that was only asked for goes, and its place is another's. No other does)
            t.row("asked");
            (0..t.streams.len() as u32).for_each(|at| t.unname(at));
            prop_assert!(t.get("asked").is_none() && t.streams.len() <= STREAMS.len() + 1);
            // (one at a time, as a node lets go of those past their age: two calls see both)
            t.sweep(1);
            if i % 3 == 0 {
                t.sweep(1);
                t.sweep(1);
                prop_assert_eq!(t.kept.len(), t.positions(None).count());
            }
            for (name, m) in STREAMS.iter().zip(&mut r) {
                // (one that is past its age, and all before it)
                m.position = m.position.filter(|p| p.0 >= m.age_floor() || m.safe(p.1));
                let p = t.position(&("g".to_string(), name.to_string()));
                let at = |p: &super::At| (super::time(&t.left.back, p.1, p.2), p.1);
                prop_assert_eq!(p.map(at), m.position);
                let Some(s) = t.get(name) else {
                    prop_assert!(m.floor == 0 && m.claim.is_none() && m.took.is_empty());
                    continue;
                };
                prop_assert_eq!(s.floor, m.floor);
                prop_assert_eq!(s.own.as_ref().map(|o| (o.epoch, o.len, o.ckpt)), m.claim.map(|c| (c, m.len, m.ckpt)));
                for l in &s.logs {
                    prop_assert_eq!(l.next, m.next(&l.writer, l.epoch), "{:?}", l);
                    prop_assert!(l.held.values().all(|h| h.first > l.next));
                    // (what waits may show yet, and what is not there may not)
                    let waits = m.took.iter().filter(|h| h.seen == 0 && (&*h.writer, h.epoch) == (&*l.writer, l.epoch));
                    let mut waits: Vec<_> = waits.map(|h| h.first).collect();
                    waits.sort();
                    prop_assert!(l.held.keys().eq(&waits), "{:?} hold {:?}", l, waits);
                    // (an owner's is the next, or refused: none waits)
                    prop_assert!(l.writer.as_ref() != OWNER || waits.is_empty() && l.held.is_empty());
                    prop_assert_eq!(l.shows(l.next), None);
                    prop_assert!(waits.iter().all(|&h| l.shows(h) == Some(false)));
                    prop_assert!(l.next == 0 || l.shows(l.next - 1) == Some(true));
                }
                for h in m.seen() {
                    prop_assert!(s.log_of(&h.writer, h.epoch).is_some(), "{:?} has no row", h);
                }
                // (one that waits is asked for by its number: `Control::Fetch`)
                for h in m.took.iter().filter(|h| h.seen == 0) {
                    let l = s.log_of(&h.writer, h.epoch);
                    prop_assert!(l.is_some_and(|l| l.held.contains_key(&h.first)), "{:?} is forgotten", h);
                }
                // the records' chain: every batch shown, the newest first
                let (mut at, mut chain) = (s.tail, vec![]);
                while at.0 != 0 {
                    let of = if at.0 == t.fill.seg { &t.fill.recs } else { &fills[&at.0] };
                    let x = &of[at.1 as usize];
                    chain.push((*x, (x.idx, x.first, x.ident)));
                    at = x.prev;
                }
                let of = |h: &Held| (h.idx, h.first, h.ident);
                let want: Vec<_> = m.took.iter().rev().filter(|h| h.seen > 0).map(of).collect();
                let all: Vec<_> = chain.iter().map(|x| x.1).collect();
                prop_assert_eq!(&all[..want.len()], &want[..]);
                // (and of them, those that readers see)
                let sees = t.sees(s);
                let got: Vec<_> = chain.iter().take_while(|x| sees.has(x.0.born())).map(|x| x.1).collect();
                let want: Vec<_> = m.seen().into_iter().rev().map(of).collect();
                prop_assert_eq!(&got[..want.len().min(got.len())], &want[..], "{:?} {:?}", d, m);
                prop_assert!(got.len() == want.len() || m.floor > 0);
            }
        }
        // each log's batches showed once, in sequence
        let mut ends = BTreeMap::new();
        for (s, rec) in shown {
            let e = ends.entry((s, rec.lid)).or_insert(0);
            prop_assert!(rec.first >= *e);
            *e = rec.end();
        }
    }
}

/// Why: a reader may commit late, by another node, what it had read before: a position that went
/// back has it read all that again. One that is past its stream's age is no more, and holds nothing.
#[test]
fn a_position_goes_back_only_once_it_is_past_its_age() {
    let mut t = Table::new(1);
    let k = ("g".to_string(), "a".to_string());
    let at = |t: &Table| t.position(&k).map(|p| p.0.0);
    for (g, want) in [(5, 5), (3, 5), (6, 6)] {
        t.commit(k.clone(), (g, WireCursor::new()), (g, 100));
        assert_eq!(at(&t), Some(want));
    }
    let keep = |from_ms| Some(Keep { most: 9, from_ms });
    t.left.ms = 200;
    let most = [("a".to_string(), keep(101))].into();
    t.left.drop(
        9,
        0,
        Limits {
            remote: Default::default(),
            halved: 0,
            most,
            taken: None,
            logs: None,
        },
    );
    assert_eq!(at(&t), None);
    t.commit(k.clone(), (2, WireCursor::new()), (9, 150));
    assert_eq!(at(&t), Some(2));
}

/// Why: a drop by which some stream keeps more must not stand for the one before it: what that let
/// go is gone.
#[test]
fn limits_are_within_others_only_if_no_stream_keeps_more() {
    let of = |name: &str, halved, most, from_ms| Limits {
        remote: Default::default(),
        taken: None,
        logs: None,
        halved,
        most: [(name.to_string(), Some(Keep { most, from_ms }))].into(),
    };
    let was = of("a", 1, 10, 10);
    for (l, want) in [
        (of("a", 1, 10, 10), true),
        (of("a", 2, 9, 11), true),
        (of("a", 0, 10, 10), false),
        (of("a", 1, 11, 10), false),
        (of("a", 1, 10, 9), false),
        (of("b", 1, 10, 10), false),
        (Limits::default(), false),
    ] {
        assert_eq!(l.within(&was), want, "{l:?}");
    }
    let mut none = was.clone();
    none.most.insert("a".into(), None);
    assert!(!none.within(&was) && !was.within(&none) && none.within(&none));
}

/// Why: a gap that lasts is told to the operator, and one that just came is not.
#[test]
fn a_log_is_counted_at_a_gap_once_it_waited_there() {
    let mut t = Table::new(1);
    assert_eq!(t.gaps(u64::MAX), 0);
    for (idx, s) in [(1, 0), (2, 1)] {
        let (epoch, first, n, salt, w) = (1, 5, 1, 0, 0);
        let d = Do::Append {
            s,
            w,
            epoch,
            first,
            n,
            salt,
        };
        let b: bytes::Bytes = encode(&d, |_| 0, idx, &mut 0).into();
        let o = op::op_at(&b, GROUP_HEAD).unwrap();
        t.apply((idx, 100), &b, &o, idx, &mut |_, _| {});
    }
    assert_eq!([100, 101].map(|ms| t.gaps(ms)), [0, 2]);
}

/// Why: nobody was told that a batch is stored which waits at a gap (`Done::Waits`). So one that is due
/// there may go, and its writer sends it again, in the same epoch: a log that took no more would cost it
/// all that it has on its way. What is not due yet stays (`forgets` of `CellHole`).
#[test]
fn a_batch_that_is_due_at_its_gap_is_forgotten_alone_and_taken_again() {
    let mut t = Table::new(1);
    let mut idx = 0;
    let mut take = |t: &mut Table, d: Do| {
        idx += 1;
        let b: bytes::Bytes = encode(&d, |_| 0, idx, &mut 0).into();
        let o = op::op_at(&b, GROUP_HEAD).unwrap();
        t.apply((idx, 100), &b, &o, idx, &mut |_, _| {})
    };
    let by = |w, first| Do::Append {
        s: 0,
        w,
        epoch: 1,
        first,
        n: 1,
        salt: 0,
    };
    let put = |first| by(0, first);
    let held = |t: &Table| {
        let l = t.get(STREAMS[0]).unwrap().log_of(WRITERS[0], 1).unwrap();
        l.held.keys().copied().collect::<Vec<_>>()
    };
    assert_eq!(
        [2, 1].map(|n| take(&mut t, put(n))),
        [Done::Waits, Done::Waits]
    );
    t.left.oldest = 2; // (a drop of the entry of 2)
    t.forget();
    assert_eq!((held(&t), t.forgot, t.gapped().count()), (vec![1], 1, 1));
    t.left.oldest = 3;
    t.forget();
    assert_eq!((held(&t), t.forgot, t.gapped().count()), (vec![], 2, 0));
    let all = [1, 0, 2].map(|n| take(&mut t, put(n)));
    assert_eq!(all, [Done::Waits, Done::Stored(0), Done::Stored(2)]);
    // (what an operator is told: whose the last one was)
    let both = [by(0, 9), by(1, 9)].map(|d| take(&mut t, d));
    assert_eq!(both, [Done::Waits, Done::Waits]);
    for (w, oldest) in [(0, 7), (1, 8)] {
        t.left.oldest = oldest;
        t.forget();
        let lid = t
            .get(STREAMS[0])
            .unwrap()
            .log_of(WRITERS[w], 1)
            .unwrap()
            .lid;
        assert_eq!((t.stuck, t.forgot), ((0, lid), 3 + w as u64));
    }
}

/// Why: every node applies the entry of a cell's next stream on the thread that says it is alive.
/// One that made the names' index anew had it stand still for 80 ms at 458,753 streams, and the cell
/// changed its leader.
#[test]
fn one_more_stream_is_a_small_step_however_many_there_are() {
    let (mut t, mut most) = (Table::new(1), 0);
    for i in 0..300_000 {
        let was = HASHED.get();
        assert_eq!(t.row(&format!("agents/{i}")), i);
        most = most.max(HASHED.get() - was);
    }
    assert!(most < 2_500, "{most}");
    assert!((0..300_000).all(|i| t.find(&format!("agents/{i}")) == Some(i)));
}

/// Why: an op is a peer's bytes that a majority has: one that no node of this release writes must
/// be the same refusal on every node, and never the end of them all.
#[test]
fn an_op_that_is_none_is_refused_and_so_is_a_log_with_too_many_gaps() {
    let mut t = Table::new(1);
    let mut put = |kind, idx, body: &[u8]| {
        let mut b = 5u64.to_le_bytes().to_vec();
        op::put(&mut b, kind, 0, 0, &[body]);
        let o = op::op_at(&b, GROUP_HEAD).unwrap();
        t.apply((idx, 5), &b, &o, idx, &mut |_, _| {})
    };
    use Kind::*;
    // (a command is the edition's to apply: a table that took it would answer for what was not done)
    for kind in [Append, Own, Delete, Claim, Commit, Drop, Command, Stored] {
        let done = put(kind, 1, &[0xff; 12]);
        assert_eq!(done, Done::Refused(Refusal::Malformed), "{kind:?}");
    }
    let done = put(Again, 1, &[0xff; 7]);
    assert_eq!(done, Done::Refused(Refusal::Malformed));
    // each past a gap, and one more
    for i in 0..HELD_MAX as u64 {
        let done = put(Append, i + 2, &batch("a", "w", 1, 2 * i + 1, 1, 0));
        assert_eq!(done, Done::Waits);
    }
    let far = |t: &mut dyn FnMut(Kind, u64, &[u8]) -> Done, first| {
        t(Append, 9_999, &batch("a", "w", 1, first, 1, 0))
    };
    assert_eq!(far(&mut put, 9_999), Done::Refused(Refusal::Far));
    // (what fills the first of them is taken still)
    assert_eq!(far(&mut put, 0), Done::Stored(0));
    // an owner's batch, sent again as its leader died
    let own = [
        &u64::MAX.to_le_bytes()[..],
        &[0],
        &batch("o", OWNER, 1, 0, 1, 0),
    ]
    .concat();
    assert_eq!(
        put(Claim, 10_000, &[&1u64.to_le_bytes()[..], b"o"].concat()),
        Done::Claimed { len: 0, ckpt: None }
    );
    assert_eq!(put(Own, 10_001, &own), Done::Stored(0));
    assert_eq!(put(Own, 10_001, &own), Done::Stored(0));
}

/// Why: a tenant that is suspended or deleted takes no write on any node, whoever sends it and when; and
/// a writer whose answer was lost is to hear all the same that its batch is stored, or it would write it
/// to the next cell too. A refused name leaves no row: whoever has no right to write fills no table.
#[test]
fn what_the_edition_refuses_is_not_taken_and_what_is_stored_is_still_told() {
    use crate::edition::{No, State as _, model::Names};
    let mut t = Table::new(1);
    let mut names = Names::default();
    let mut say = |t: &mut Table, name: &str| {
        names.apply(name.as_bytes(), (1, 1)).unwrap().unwrap();
        t.edition = Box::new(Names(names.0.clone(), names.1.clone()));
    };
    let put = |t: &mut Table, kind, body: &[u8]| {
        let mut b = 5u64.to_le_bytes().to_vec();
        op::put(&mut b, kind, 1, 1, &[body]);
        let o = op::op_at(&b, GROUP_HEAD).unwrap();
        t.apply((9, 5), &b, &o, u64::from(b[b.len() - 1]), &mut |_, _| {})
    };
    use Kind::*;
    let own = |first, salt| {
        let head = [&u64::MAX.to_le_bytes()[..], &[0]].concat();
        [&head[..], &batch("o", OWNER, 1, first, 1, salt)].concat()
    };
    let at = |n: u64, s: &str| [&n.to_le_bytes()[..], s.as_bytes()].concat();
    let commit = |s: &str| serde_json::to_vec(&("g", s, 0, WireCursor::new())).unwrap();
    let ab = [batch("a", "w", 1, 0, 1, 1), batch("a", "w", 1, 1, 1, 2)];
    assert_eq!(put(&mut t, Append, &ab[0]), Done::Stored(0));
    assert_eq!(put(&mut t, Append, &ab[1]), Done::Stored(1));
    put(&mut t, Claim, &at(1, "o"));
    assert_eq!(put(&mut t, Own, &own(0, 1)), Done::Stored(0));
    for (word, again) in [("hold", true), ("shut", false)] {
        for s in ["a", "o", "new"] {
            say(&mut t, &format!("{word}:{s}"));
        }
        let why = "the edition refuses it";
        let no = Done::Refused(Refusal::Edition(No { why, again }));
        let was = t.streams.clone();
        assert_eq!(put(&mut t, Append, &ab[1]), Done::Duplicate);
        assert_eq!(put(&mut t, Append, &ab[0]), Done::Taken);
        assert_eq!(put(&mut t, Own, &own(0, 1)), Done::Stored(0));
        for (kind, body) in [
            (Append, batch("a", "w", 1, 2, 1, 3).to_vec()),
            (Append, batch("a", "x", 1, 0, 1, 3).to_vec()),
            (Append, batch("new", "w", 1, 0, 1, 3).to_vec()),
            (Own, own(1, 3)),
            (Claim, at(2, "o")),
            (Claim, at(2, "new")),
            (Delete, at(u64::MAX, "a")),
            (Commit, commit("a")),
        ] {
            assert_eq!(put(&mut t, kind, &body), no, "{kind:?}");
        }
        assert_eq!(t.streams, was);
        assert!(t.positions(None).next().is_none());
    }
    assert_eq!(put(&mut t, Commit, &commit("b")), Done::Committed);
}

/// Why: two leaders' clocks may differ by a minute, and that takes no time back. By more, the last
/// one's was wrong, and what is written next is as old as it is.
#[test]
fn a_clock_a_minute_behind_is_not_a_step_back() {
    let mut l = super::Left {
        ms: 100_000,
        ..Default::default()
    };
    assert_eq!((l.stamp(5, 40_000, 0), l.back.len()), (100_000, 0));
    assert_eq!((l.stamp(6, 39_999, 0), l.back), (39_999, vec![(6, 39_999)]));
}

/// What happens to two streams that have an age by the edition.
#[derive(Clone, Debug)]
enum Age {
    Write(usize),
    Commit(usize),
    /// The stream's floor is to be so much before now; or after it, as a leader's clock that is ahead says.
    Floor(usize, u64),
    /// Limits by the config, or none, and whether there is an archive.
    Drop(bool, bool),
    Stored(u64),
    /// The next entries' clock is so much further, or it was put back so far.
    On(u64),
    Back(u64),
    /// From a snapshot.
    Start,
}

fn age_step() -> impl Strategy<Value = Age> {
    prop_oneof![
        6 => (0usize..2).prop_map(Age::Write),
        2 => (0usize..2).prop_map(Age::Commit),
        3 => (0usize..2, 0u64..9).prop_map(|(s, a)| Age::Floor(s, a)),
        2 => (any::<bool>(), any::<bool>()).prop_map(|(l, a)| Age::Drop(l, a)),
        2 => (0u64..4).prop_map(Age::Stored),
        3 => (1u64..4).prop_map(Age::On),
        1 => (1u64..9).prop_map(Age::Back),
        1 => Just(Age::Start),
    ]
}

/// The same by the words of `CellAges`: each batch with the time that it counts as of.
#[derive(Default)]
struct Aged {
    ms: u64,
    floor: [u64; 2],
    /// Batches and positions: entry, stream, time.
    all: Vec<(u64, usize, u64)>,
    kept: [Option<(u64, u64)>; 2],
    archive: bool,
    stored: u64,
    /// What the floors were when it came.
    sure: [u64; 2],
}

impl Aged {
    /// Rule `over_floor`; the time of an entry whose clock said `ms`.
    fn stamp(&mut self, ms: u64) {
        let most = self.floor[0].max(self.floor[1]);
        let to = if ms + super::SLACK < self.ms {
            ms.max(most)
        } else {
            ms.max(self.ms)
        };
        if to < self.ms {
            self.all.iter_mut().for_each(|b| b.2 = b.2.min(to));
            self.kept
                .iter_mut()
                .flatten()
                .for_each(|k| k.1 = k.1.min(to));
        }
        self.ms = to;
    }
    /// Rules `stored_first` and `counts_floors`.
    fn hides(&self, idx: u64, s: usize, ms: u64) -> bool {
        let lacks = self.archive && idx > self.stored;
        ms < if lacks { self.sure[s] } else { self.floor[s] }
    }
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 2000, ..Default::default() })]
    /// Why: what a tenant's age hides is hidden for good, on every node alike and after a start, and
    /// nothing is that the archive lacks, or that was written since.
    #[test]
    fn what_is_past_its_tenant_s_age_is_what_the_rules_say(
        steps in prop::collection::vec(age_step(), 1..40),
    ) {
        use crate::edition::model::Names;
        const STEP: u64 = 100_000;
        let (mut t, mut r) = (Table::new(1), Aged::default());
        t.edition = Box::new(Names::default());
        let mut clock = 10 * STEP;
        let mut first = [0; 2];
        for (idx, step) in (1..).zip(steps) {
            // (no entry)
            match step {
                Age::On(n) => clock += n * STEP,
                Age::Back(n) => clock = clock.saturating_sub(n * STEP).max(1),
                Age::Start => {
                    let mut new = Table::new(1);
                    new.left = t.left.clone();
                    new.edition = crate::edition::model::names(&t.edition.save()).unwrap();
                    for s in t.streams.drain(..) {
                        new.put(s);
                    }
                    new.commits(std::mem::take(&mut t.kept).into_iter().collect());
                    new.fill = std::mem::take(&mut t.fill);
                    t = new;
                }
                _ => {}
            }
            if matches!(step, Age::On(_) | Age::Back(_) | Age::Start) {
                continue;
            }
            let mut b = clock.to_le_bytes().to_vec();
            r.stamp(clock);
            match step {
                Age::Write(s) => {
                    let of = batch(STREAMS[s], "w", 1, first[s], 1, 0);
                    op::put(&mut b, Kind::Append, 1, 1, &[&of]);
                    r.all.push((idx, s, r.ms));
                    first[s] += 1;
                }
                Age::Commit(s) => {
                    let of = serde_json::to_vec(&("g", STREAMS[s], 0, WireCursor::new())).unwrap();
                    op::put(&mut b, Kind::Commit, 1, 1, &[&of]);
                    // (a position that is there as it was is not said again)
                    r.kept[s] = Some((idx, r.ms));
                }
                Age::Floor(s, a) => {
                    let to = (clock + 2 * STEP).saturating_sub(a * STEP);
                    let of = format!("aged:{}:{to}", STREAMS[s]);
                    op::put(&mut b, Kind::Command, 0, 0, &[of.as_bytes()]);
                    r.floor[s] = r.floor[s].max(to.min(r.ms));
                }
                Age::Drop(limited, archive) => {
                    let keep = limited.then_some(Keep { most: u64::MAX, from_ms: 0 });
                    let l = Limits { remote: Default::default(),
                        halved: 0,
                        most: STREAMS.map(|s| (s.to_string(), keep)).into(),
                        taken: archive.then_some(0),
                    logs: None,
                    };
                    op::put(&mut b, Kind::Drop, 0, 0, &[&serde_json::to_vec(&(0, l)).unwrap()]);
                    if archive && !r.archive {
                        r.sure = r.floor;
                    }
                    r.archive = archive;
                }
                Age::Stored(back) => {
                    let to = (idx - 1).saturating_sub(back);
                    let of = [1, to].map(u64::to_le_bytes).concat();
                    op::put(&mut b, Kind::Stored, 0, 0, &[&of]);
                    r.stored = r.stored.max(to);
                }
                Age::On(_) | Age::Back(_) | Age::Start => unreachable!(),
            }
            let mut n = 0;
            crate::seg::apply(&mut t, idx, &b.into(), &mut |_, _| {}, |_, _, _, d| {
                n += matches!(d, Done::Refused(_)) as u32;
            }).unwrap();
            prop_assert_eq!(n, 0);
            // (what the leader goes by, for a cell that nobody writes to to rest)
            prop_assert_eq!(t.newest_ms, r.all.last().map_or(0, |b| b.2));
            let recs = t.fill.recs.clone();
            prop_assert_eq!(recs.len(), r.all.len());
            for (rec, &(at, s, ms)) in recs.iter().zip(&r.all) {
                let sees = t.sees(t.get(STREAMS[s]).unwrap());
                prop_assert_eq!(rec.idx, at);
                prop_assert_eq!(!sees.has(rec.born()), r.hides(at, s, ms), "{} of {}", at, s);
            }
            for (s, k) in r.kept.iter().enumerate() {
                let of = ("g".to_string(), STREAMS[s].to_string());
                let want = k.is_some_and(|(at, ms)| !r.hides(at, s, ms));
                prop_assert_eq!(t.position(&of).is_some(), want, "a position of {}", s);
            }
        }
    }
}

/// What happens to the reader groups of tenant `t`, in the words of `CellGroups` (crates/models).
#[derive(Clone, Debug)]
enum Reads {
    Commit(usize, usize),
    /// All that the tenant's groups committed before is past its age now.
    Age,
    Max(u64),
    /// Limits by the config on some streams, by which what is before now is past its age or nothing is,
    /// and whether there is an archive.
    Drop([bool; 3], bool, bool),
    /// The archive has all up to so many entries ago.
    Stored(u64),
    /// A stream comes from another cell, with a group's position from long ago or from now, and not those
    /// it had here.
    Moved(usize, usize, bool),
    Sweep(usize),
    /// A clock that was far ahead is put right, or goes ahead.
    Clock(bool),
    /// From a snapshot, as it is written.
    Start,
}

fn reads_step() -> impl Strategy<Value = Reads> {
    prop_oneof![
        12 => (0usize..4, 0usize..3).prop_map(|(g, s)| Reads::Commit(g, s)),
        2 => Just(Reads::Age),
        2 => (0u64..4).prop_map(Reads::Max),
        2 => any::<([bool; 3], bool, bool)>().prop_map(|(s, old, a)| Reads::Drop(s, old, a)),
        1 => (0u64..3).prop_map(Reads::Stored),
        1 => (0usize..4, 0usize..3, any::<bool>()).prop_map(|(g, s, o)| Reads::Moved(g, s, o)),
        2 => (1usize..4).prop_map(Reads::Sweep),
        1 => any::<bool>().prop_map(Reads::Clock),
        1 => Just(Reads::Start),
    ]
}

/// The groups that hold a position under `t/`, each position looked at.
fn holders(t: &Table) -> std::collections::BTreeSet<String> {
    let of = t.positions(None).filter(|(k, _)| k.1.starts_with("t/"));
    of.map(|(k, _)| k.0.clone()).collect()
}

/// Why: a tenant's client has the cell log a command with each delete. Had each of them every position of
/// the tenant looked at once more, by the next commit, a few small requests would stop the cell.
#[test]
fn a_command_that_ages_nothing_has_no_position_looked_at_again() {
    use crate::edition::{State as _, model::Names};
    let mut t = Table::new(1);
    let mut names = Names::default();
    names.apply(b"most:t:1", (1, 5)).unwrap().unwrap();
    t.edition = Box::new(names);
    let mut put = |idx, kind, body: &[u8]| {
        let mut b = 5u64.to_le_bytes().to_vec();
        op::put(&mut b, kind, 1, 1, &[body]);
        LOOKED.set(0);
        crate::seg::apply(&mut t, idx, &b.into(), &mut |_, _| {}, |_, _, _, _| {}).unwrap();
        LOOKED.get()
    };
    let of = |t: &str, s: u64| {
        serde_json::to_vec(&("g", format!("{t}/{s}"), 0, WireCursor::new())).unwrap()
    };
    let commit = |s| of("t", s);
    for s in 0..100 {
        put(2 + s, Kind::Commit, &commit(s));
        // (another tenant's group of the same name, which is none of its)
        put(2 + s, Kind::Commit, &of("u", s));
    }
    // (and one that no quota is of, though its name begins alike)
    let near = serde_json::to_vec(&("other", "t.x", 0, WireCursor::new())).unwrap();
    put(199, Kind::Commit, &near);
    put(200, Kind::Command, b"another");
    assert!(put(201, Kind::Commit, &commit(0)) <= 1);
    put(202, Kind::Command, b"aged:t/:5");
    assert_eq!(put(203, Kind::Commit, &commit(0)), 101);
    assert_eq!(t.full("g", "t/0"), None);
    assert_eq!(
        t.full("other", "t/0"),
        Some(Refusal::Groups { held: 1, max: 1 })
    );
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 4000, ..Default::default() })]
    /// Why: with no bound, a key that commits under new names fills the memory of every node. And nodes that
    /// do not count alike come apart: each lets go of what is past its age as it comes to it.
    #[test]
    fn a_tenant_s_reader_groups_are_as_many_as_its_class_says(
        steps in prop::collection::vec(reads_step(), 1..60),
    ) {
        use crate::edition::model::{Names, names};
        use crate::mv::{Move, Page, Step};
        const OF: [&str; 3] = ["t/a", "t/b", "t/c"];
        const AHEAD: u64 = 1_000_000;
        // (one that lets go of them as it comes to them and starts again, and one that never does)
        let mut nodes = [Table::new(1), Table::new(1)];
        nodes.iter_mut().for_each(|t| t.edition = Box::new(Names::default()));
        let (mut clock, mut max, mut token) = (AHEAD, None, 0);
        for (idx, step) in (1u64..).zip(steps) {
            let (mut want, mut moves) = (None, vec![]);
            clock += 1;
            let now = nodes[0].left.ms + 1;
            let (kind, body) = match step {
                Reads::Commit(g, s) => {
                    let (g, held) = (format!("g{g}"), holders(&nodes[1]));
                    let full = max.filter(|m| !held.contains(&g) && held.len() as u64 >= *m);
                    want = full.map(|max| Refusal::Groups { held: held.len(), max });
                    let c = serde_json::to_vec(&(g, OF[s], 0, WireCursor::new())).unwrap();
                    (Kind::Commit, c)
                }
                Reads::Age => {
                    clock = clock.max(now);
                    (Kind::Command, format!("aged:t/:{now}").into())
                }
                Reads::Max(n) => {
                    // (each is a name of its own)
                    max = Some(n);
                    (Kind::Command, format!("most:t:{}{n}", "0".repeat(idx as usize)).into())
                }
                Reads::Drop(of, old, archive) => {
                    clock = clock.max(now);
                    let from_ms = if old { now } else { 0 };
                    let keep = |s: usize| of[s].then_some(Keep { most: u64::MAX, from_ms });
                    let l = Limits { remote: Default::default(),
                        halved: 0,
                        most: (0..3).map(|s| (OF[s].to_string(), keep(s))).collect(),
                        taken: archive.then_some(0),
                    logs: None,
                    };
                    (Kind::Drop, serde_json::to_vec(&(0, l)).unwrap())
                }
                Reads::Stored(back) => {
                    let to = (idx - 1).saturating_sub(back);
                    (Kind::Stored, [1, to].map(u64::to_le_bytes).concat())
                }
                Reads::Moved(g, s, old) => {
                    let at = ((0, Default::default()), if old { 1 } else { clock });
                    let key = (format!("g{g}"), OF[s].to_string());
                    let p = Page { positions: vec![(key, at)], ..Page::default() };
                    token += 1;
                    use Step::*;
                    let away = [Fence, Close, Retire];
                    let here = [Hold { src: (token, 0) }, Rows(p), Open];
                    moves = away.into_iter().chain(here).map(|step| {
                        let (tenant, prefixes) = (OF[s].into(), vec![OF[s].into()]);
                        serde_json::to_vec(&Move { tenant, prefixes, token, step }).unwrap()
                    }).collect();
                    (Kind::Move, moves.pop().unwrap())
                }
                Reads::Clock(ahead) => {
                    clock = if ahead { clock + AHEAD } else { clock.saturating_sub(AHEAD).max(1) };
                    continue;
                }
                Reads::Sweep(n) => {
                    nodes[0].sweep(n);
                    continue;
                }
                Reads::Start => {
                    let was = &nodes[0];
                    let mut t = Table::new(1);
                    t.left = was.left.clone();
                    t.edition = names(&was.edition.save()).unwrap();
                    t.commits(was.positions(None).map(|(k, p)| (k.clone(), p.clone())).collect());
                    nodes[0] = t;
                    continue;
                }
            };
            let mut b = clock.to_le_bytes().to_vec();
            moves.push(body);
            moves.iter().for_each(|m| op::put(&mut b, kind, 1, 1, &[m]));
            let b = b.into();
            for t in &mut nodes {
                let mut no = None;
                crate::seg::apply(t, idx, &b, &mut |_, _| {}, |_, _, _, d| {
                    match d {
                        Done::Refused(r) => no = Some(r),
                        Done::Moved(m) => assert!(m.is_ok(), "{m:?}"),
                        _ => {}
                    }
                }).unwrap();
                prop_assert_eq!(no, want);
            }
            prop_assert!(nodes[0].positions(None).eq(nodes[1].positions(None)));
        }
        // (and it has no more in memory, once it went through it all)
        for t in &mut nodes {
            t.swept = None;
            t.sweep(usize::MAX);
            let held = t.positions(None).count();
            prop_assert_eq!(t.kept.len(), held);
            let n = t.groups.values().flat_map(|g| g.of.values());
            prop_assert_eq!(n.map(|n| n[0]).sum::<usize>(), held);
            t.drop_positions(|_| true);
            prop_assert!(t.groups.is_empty());
        }
    }
}

/// What happens to the positions of the streams of one name.
#[derive(Clone, Debug)]
enum Bytes {
    /// Of a group and a stream, with a cursor of so many logs of this name's length.
    Commit(usize, usize, usize, usize),
    Age,
    /// The stream is of a deleted tenant from here on.
    Gone(usize),
    /// The first node goes through some, or starts from a snapshot.
    Sweep(usize),
    Start,
}

/// Why: what may be held is all of it, to the byte, by who comes new and by who was there.
#[test]
fn positions_fill_their_bound_to_the_byte() {
    let key = |g: &str| (g.to_string(), "t".to_string());
    let of = |bytes: usize| {
        let none = size(&key("g"), &((0, vec![].into()), 0, 0));
        (0, vec![("w".repeat(bytes - none - 64), 1, 1)])
    };
    let mut t = Table::new(1);
    let past = t.commit(key("g"), of(MOST_HELD + 1), (1, 1));
    assert!(matches!(past, Done::Refused(Refusal::Positions)));
    assert!(matches!(
        t.commit(key("g"), of(MOST_HELD), (2, 1)),
        Done::Committed
    ));
    let none = t.commit(key("h"), (0, vec![]), (3, 1));
    assert!(matches!(none, Done::Refused(Refusal::Positions)));
    // (a log more, of as much again)
    let more = |past: usize| (0, vec![("v".repeat(MOST_HELD - 64 + past), 1, 1)]);
    let was = t.position(&key("g")).cloned();
    let past = t.commit(key("g"), more(1), (4, 1));
    assert!(matches!(past, Done::Refused(Refusal::Positions)));
    assert_eq!(t.position(&key("g")).cloned(), was);
    assert!(matches!(
        t.commit(key("g"), more(0), (5, 1)),
        Done::Committed
    ));
}

proptest! {
    /// Why: a group's next readers go on from the higher generation's position. What it takes is counted as it is, or
    /// a node that started since, and counted anew, rules otherwise on the next one than the rest.
    #[test]
    fn a_position_goes_on_by_generation(
        all in prop::collection::vec((1..4u64, "[a-c]", 1..5u64, prop_oneof![3 => 1..9u64, 1 => Just(FOLDED)]), 1..20),
    ) {
        let (mut t, key) = (Table::new(1), ("g".to_string(), "t/a".to_string()));
        let mut want = (0, vec![], Default::default());
        for (idx, (g, w, e, at)) in (1u64..).zip(all) {
            let c = vec![(w, e, at)];
            want = join_positions(want, (g, c.clone(), Default::default()));
            prop_assert!(matches!(t.commit(key.clone(), (g, c), (idx, 1)), Done::Committed));
            prop_assert_eq!(t.position(&key), Some(&((want.0, want.1.clone().into()), idx, 1)));
            prop_assert_eq!(t.groups["t"].bytes, size(&key, &t.kept[&key]));
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 1000, ..Default::default() })]
    /// Why: a token that only reads could fill the memory of every node with groups, or with few that name ever more
    /// logs. The rule is by what is held (`CellGroups`), or nodes that let go of old ones at other times come apart.
    #[test]
    fn positions_take_no_more_than_their_bound(
        steps in prop::collection::vec(prop_oneof![
            12 => (0usize..5, 0usize..4, 0usize..6, 9_000usize..40_000).prop_map(|(g, s, n, l)| Bytes::Commit(g, s, n, l)),
            1 => Just(Bytes::Age),
            1 => (0usize..4).prop_map(Bytes::Gone),
            2 => (1usize..4).prop_map(Bytes::Sweep),
            1 => Just(Bytes::Start),
        ], 1..60),
    ) {
        use crate::edition::model::{Names, names};
        const OF: [&str; 4] = ["t", "t.a", "t/b", "t/c/d"];
        let mut nodes = [Table::new(1), Table::new(1)];
        nodes.iter_mut().for_each(|t| t.edition = Box::new(Names::default()));
        let mut gone = [false; 4];
        for (idx, step) in (1u64..).zip(steps) {
            let mut want = None;
            let (kind, body) = match step {
                Bytes::Commit(_, s, ..) if gone[s] => continue,
                Bytes::Gone(s) => {
                    gone[s] = true;
                    (Kind::Command, format!("shut:{}", OF[s]).into())
                }
                Bytes::Commit(g, s, n, l) => {
                    let key = (format!("g{g}"), OF[s].to_string());
                    let c: WireCursor = (0..n).map(|i| (format!("{i}{}", "w".repeat(l)), 1, 1)).collect();
                    let held: usize = nodes[1].positions(None).map(|(k, p)| size(k, p)).sum();
                    // (logs are named by their length: a cursor of another has others)
                    let had = nodes[1].position(&key).cloned();
                    let mut all = had.clone().map_or(vec![], |p| p.0.1.wire());
                    all.extend(c.iter().filter(|c| !all.iter().any(|a| a.0 == c.0)).cloned().collect::<Vec<_>>());
                    let now = size(&key, &((0, all.into()), 0, 0));
                    let was = had.as_ref().map_or(0, |p| size(&key, p));
                    let most = if had.is_some() { 2 * MOST_HELD } else { MOST_HELD };
                    want = (now > was && held - was + now > most).then_some(Refusal::Positions);
                    (Kind::Commit, serde_json::to_vec(&(&key.0, &key.1, 0, c)).unwrap())
                }
                Bytes::Age => (Kind::Command, format!("aged:t/:{}", idx + 1).into()),
                Bytes::Sweep(n) => {
                    nodes[0].sweep(n);
                    continue;
                }
                Bytes::Start => {
                    let was = &nodes[0];
                    let mut t = Table::new(1);
                    t.left = was.left.clone();
                    t.edition = names(&was.edition.save()).unwrap();
                    t.commits(was.positions(None).map(|(k, p)| (k.clone(), p.clone())).collect());
                    nodes[0] = t;
                    continue;
                }
            };
            let mut b = idx.to_le_bytes().to_vec();
            op::put(&mut b, kind, 1, 1, &[&body]);
            let b = b.into();
            for t in &mut nodes {
                let mut no = None;
                crate::seg::apply(t, idx, &b, &mut |_, _| {}, |_, _, _, d| {
                    if let Done::Refused(r) = d {
                        no = Some(r);
                    }
                }).unwrap();
                prop_assert_eq!(no, want);
            }
            prop_assert!(nodes[0].positions(None).eq(nodes[1].positions(None)));
            let held: usize = nodes[1].positions(None).map(|(k, p)| size(k, p)).sum();
            prop_assert!(held <= 2 * MOST_HELD);
        }
        for t in &mut nodes {
            let all: usize = t.kept.iter().map(|(k, p)| size(k, p)).sum();
            prop_assert_eq!(t.groups.values().map(|g| g.bytes).sum::<usize>(), all);
        }
    }

    /// Why: a stream whose groups are of another name than the token that reaches it is a way past the bound.
    #[test]
    fn all_that_a_prefix_reaches_is_of_one_name(prefix in "[ab/.]{1,4}", stream in "[ab/.]{1,6}") {
        if leader0_wire::serve::reaches(&prefix, &stream, false) {
            prop_assert_eq!(name(&stream), name(&prefix));
        }
    }
}

/// Why: nothing raises a deleted tenant's floor any more, so its readers' positions were in the memory of
/// every node, and in each snapshot, for as long as the cell runs. Those of a tenant that is suspended
/// are to be there when it is back.
#[test]
fn positions_that_no_commit_may_move_again_go() {
    use crate::edition::{State as _, model::Names};
    let mut t = Table::new(1);
    let commit = |t: &mut Table, idx, s: &str| {
        let body = serde_json::to_vec(&("g", s, 0, WireCursor::new())).unwrap();
        let mut b = 5u64.to_le_bytes().to_vec();
        op::put(&mut b, Kind::Commit, 1, 1, &[&body]);
        let o = op::op_at(&b, GROUP_HEAD).unwrap();
        t.apply((idx, 5), &b, &o, idx, &mut |_, _| {})
    };
    for (idx, s) in (1..).zip(["t/a", "u/a", "v"]) {
        assert_eq!(commit(&mut t, idx, s), Done::Committed);
    }
    let mut names = Names::default();
    names.apply(b"shut:t/a", (4, 5)).unwrap().unwrap();
    names.apply(b"hold:u/a", (5, 5)).unwrap().unwrap();
    t.edition = Box::new(names);
    let left = |t: &Table| -> Vec<_> { t.positions(None).map(|(k, _)| k.1.clone()).collect() };
    assert_eq!(left(&t), ["u/a", "v"]);
    t.sweep(9);
    assert_eq!(t.kept.len(), 2);
}

/// Why: an owner starts again from its newest checkpoint: with none of it left it starts from nothing,
/// though it wrote since. What is before it goes by the age.
#[test]
fn an_owner_s_newest_checkpoint_is_past_no_age() {
    use crate::edition::{State as _, model::Names};
    let mut t = Table::new(1);
    let mut names = Names::default();
    names.apply(b"aged:o:9", (9, 9)).unwrap().unwrap();
    let put = |t: &mut Table, idx, kind, body: &[u8]| {
        let mut b = 5u64.to_le_bytes().to_vec();
        op::put(&mut b, kind, 1, 1, &[body]);
        let o = op::op_at(&b, GROUP_HEAD).unwrap();
        t.apply((idx, 5), &b, &o, idx, &mut |_, _| {})
    };
    put(
        &mut t,
        1,
        Kind::Claim,
        &[&1u64.to_le_bytes()[..], b"o"].concat(),
    );
    for n in 0..3u64 {
        let head = [&u64::MAX.to_le_bytes()[..], &[(n == 1) as u8]].concat();
        let own = [&head[..], &batch("o", OWNER, 1, n, 1, 0)].concat();
        assert_eq!(put(&mut t, n + 2, Kind::Own, &own), Done::Stored(n));
    }
    t.edition = Box::new(names);
    let sees = t.sees(t.get("o").unwrap());
    let has: Vec<_> = t.fill.recs.iter().map(|r| sees.has(r.born())).collect();
    assert_eq!(has, [false, true, true]);
}

/// Why: an owner's newest checkpoint is kept whether or not its class sets a limit of its own: an
/// owner that started again from nothing, though a checkpoint was written, would do its work twice
/// and be told nothing. What the log's cap took of it is kept in the file of what was taken.
#[test]
fn an_owner_s_newest_checkpoint_is_kept_under_a_class_with_no_limit_too() {
    let mut t = Table::new(1);
    let put = |t: &mut Table, idx, kind, body: &[u8]| {
        let mut b = 5u64.to_le_bytes().to_vec();
        op::put(&mut b, kind, 1, 1, &[body]);
        let o = op::op_at(&b, GROUP_HEAD).unwrap();
        t.apply((idx, 5), &b, &o, idx, &mut |_, _| {})
    };
    put(
        &mut t,
        1,
        Kind::Claim,
        &[&1u64.to_le_bytes()[..], b"o"].concat(),
    );
    for n in 0..3u64 {
        let head = [&u64::MAX.to_le_bytes()[..], &[(n == 1) as u8]].concat();
        let own = [&head[..], &batch("o", OWNER, 1, n, 1, 0)].concat();
        assert_eq!(put(&mut t, n + 2, Kind::Own, &own), Done::Stored(n));
    }
    // the log's cap took all three entries, and "o" has no limit of its own in the drop
    let l = Limits {
        remote: Default::default(),
        halved: 0,
        most: [("o".to_string(), None)].into(),
        taken: None,
        logs: None,
    };
    t.left.drop(10, 5, l);
    let sees = t.sees(t.get("o").unwrap());
    let has: Vec<_> = t.fill.recs.iter().map(|r| sees.has(r.born())).collect();
    assert_eq!(has, [false, true, true]);
}

/// Why: a log that has shown nothing, as retention took what waited in it, is nothing for a reader:
/// its stream is not in a list, whatever a limit leaves room for.
#[test]
fn a_log_that_has_shown_nothing_has_nothing_under_a_limit() {
    let mut t = Table::new(1);
    let mut b = 500u64.to_le_bytes().to_vec();
    op::put(&mut b, Kind::Append, 0, 1, &[&batch("a", "w", 1, 0, 1, 0)]);
    crate::seg::apply(&mut t, 1, &b.into(), &mut |_, _| {}, |_, _, _, _| {}).unwrap();
    let room = Keep {
        most: u64::MAX,
        from_ms: 0,
    };
    let l = Limits {
        remote: Default::default(),
        halved: 0,
        most: [("a".to_string(), Some(room))].into(),
        taken: None,
        logs: None,
    };
    t.left.drop(2, 0, l);
    let sees = t.sees(t.get("a").unwrap());
    assert!(sees.has(t.fill.recs[0].born()));
    assert!(!sees.has(Born::default()));
}

/// Why: a tenant's age is no reason for another's data to be missing from the archive. What limits took
/// before there was one is gone, but a floor took nothing from other streams.
#[test]
fn a_tenant_s_floor_costs_the_archive_nothing_of_another_stream() {
    use crate::edition::model::Names;
    let mut t = Table::new(1);
    t.edition = Box::<Names>::default();
    let mut idx = 0;
    let mut put = |t: &mut Table, kind, body: &[u8]| {
        idx += 1;
        let mut b = 500u64.to_le_bytes().to_vec();
        op::put(&mut b, kind, 0, 1, &[body]);
        crate::seg::apply(t, idx, &b.into(), &mut |_, _| {}, |_, _, _, d| {
            assert!(!matches!(d, Done::Refused(_)), "{d:?}")
        })
        .unwrap();
    };
    put(&mut t, Kind::Append, &batch("b/c", "w", 1, 0, 1, 0));
    put(&mut t, Kind::Command, b"aged:a:400");
    let l = Limits {
        remote: Default::default(),
        halved: 0,
        most: [(
            "b/*".to_string(),
            Some(Keep {
                most: 0,
                from_ms: 0,
            }),
        )]
        .into(),
        taken: Some(0),
        logs: None,
    };
    put(&mut t, Kind::Drop, &serde_json::to_vec(&(0, l)).unwrap());
    let seen = |t: &Table| t.sees(t.get("b/c").unwrap()).has(t.fill.recs[0].born());
    assert!(seen(&t));
    put(
        &mut t,
        Kind::Stored,
        &[1u64, 3].map(u64::to_le_bytes).concat(),
    );
    assert!(!seen(&t));
}

/// Why: what a drop by limits took is decided by what the entries up to `limited_to` showed, the
/// one at it too: were that one taken for newer than the drop, a reader would be given what the
/// stream's limit says it no longer keeps.
#[test]
fn a_batch_at_the_last_entry_the_limits_took_from_is_held_to_them() {
    let sees = Sees {
        whole: false,
        oldest: 0,
        limited_to: 5,
        bytes: 10,
        from_ms: 0,
        aged_to: 0,
        floor: Default::default(),
        ckpt: None,
        most: vec![Most {
            from: 0,
            past: 3,
            within: 3,
        }],
        back: vec![],
    };
    let at = |idx| Born {
        idx,
        upto: 0,
        accept_ms: 0,
        first: 0,
    };
    assert_eq!((sees.has(at(5)), sees.has(at(6))), (false, true));
}

/// Why: a recovering client reads from the owner's epoch history who wrote what. An epoch that
/// wrote nothing leaves no run; one that wrote keeps its.
#[test]
fn a_claim_keeps_the_runs_of_the_owners_that_wrote() {
    let mut t = Table::new(1);
    let runs = |t: &Table| t.get("s").unwrap().own.as_ref().unwrap().runs.clone();
    t.claim("s", 1);
    t.claim("s", 2);
    assert_eq!(runs(&t), [(2, 0)]);
    let at = t.row("s");
    t.streams[at as usize].own.as_mut().unwrap().len = 3;
    t.claim("s", 3);
    assert_eq!(runs(&t), [(2, 0), (3, 3)]);
}

/// Why: a stream that came from another cell with nothing in it yet has only the place that its copy
/// goes on from. Taken for one that nobody wrote, it would be copied from its start again.
#[test]
fn a_stream_half_copied_keeps_its_row() {
    let mut t = Table::new(1);
    let (kept, gone) = (t.row("kept"), t.row("gone"));
    t.streams[kept as usize].from = (1, 0);
    [kept, gone].into_iter().for_each(|at| t.unname(at));
    assert_eq!(
        (t.get("kept").is_some(), t.get("gone").is_some()),
        (true, false)
    );
}

/// Why: rows that many connections named and left go, and so does what they took, once no more
/// than a quarter of it is used; but not at each row, and with room left to grow without copying.
#[test]
fn a_table_whose_rows_go_gives_back_what_they_took_but_not_at_each_row() {
    let mut t = Table::new(1);
    (0..1000).for_each(|i| _ = t.row(&format!("s{i}")));
    let all = t.streams.capacity();
    let mut first = None;
    for at in (0..1000).rev() {
        t.unname(at);
        let (len, cap) = (t.streams.len(), t.streams.capacity());
        if first.is_none() && cap != all {
            first = Some((len, cap));
        }
    }
    let (len, cap) = first.expect("it gives back what it took");
    assert_eq!(len, all / 4 - 1, "{all} {cap}");
    assert!((2 * len..all).contains(&cap), "{len} {cap} {all}");
    assert_eq!(t.named(), 0);
}

/// Why: only an append, or an owner's of the epoch that owns its stream, is told it is stored when it
/// is a retry. An owner's of another epoch is fenced: told it is stored, its writer would go on.
#[test]
fn only_a_retry_of_who_may_write_is_told_it_is_stored() {
    let mut t = Table::new(1);
    t.claim("s", 2);
    let at = t.row("s");
    let b = Batch::encode(
        &LogId {
            stream: "s".into(),
            writer: OWNER.into(),
            epoch: 1,
        },
        0,
        &[(1, &b"x"[..])],
    )
    .unwrap();
    let own = t.streams[at as usize].logs.is_empty();
    assert!(own, "a claim writes no log");
    for kind in [Kind::Own, Kind::Delete, Kind::Claim] {
        assert_eq!(t.retried(kind, &b), None, "{kind:?}");
    }
}

/// Why: an edition that keeps a count of what the log takes (`edition::State::stored`) hears of each
/// batch once, on every node alike, as the entry is applied: not of a retry, whether it comes as a
/// duplicate or as an owner's batch that is stored already; of one that waits at a gap, once the gap is
/// filled; and never of the cell's own writes. And it is told the cell's own batch as it was stored.
#[test]
fn an_edition_hears_of_each_batch_the_log_takes_once() {
    #[derive(Default)]
    struct Counted(BTreeMap<String, (u64, u64)>, Vec<(String, u64, usize)>);
    impl crate::edition::State for Counted {
        fn apply(&mut self, _: &[u8], _: (u64, u64)) -> anyhow::Result<Result<(), String>> {
            Ok(Ok(()))
        }
        fn save(&self) -> Vec<u8> {
            vec![]
        }
        fn any(&self) -> &dyn std::any::Any {
            self
        }
        fn stored(&mut self, stream: &str, events: u64, bytes: u64, _: u64) {
            let c = self.0.entry(stream.into()).or_default();
            *c = (c.0 + events, c.1 + bytes);
        }
        fn wrote(&mut self, stream: &str, first: u64, batch: &[u8]) {
            self.1.push((stream.into(), first, batch.len()));
        }
    }
    let mut t = Table::new(1);
    t.edition = Box::new(Counted::default());
    // (`ident`: the same for an op sent again)
    let sent = |t: &mut Table, idx, ident, kind, (origin, tag), body: &[u8]| {
        let mut b = 5u64.to_le_bytes().to_vec();
        op::put(&mut b, kind, origin, tag, &[body]);
        let o = op::op_at(&b, GROUP_HEAD).unwrap();
        t.apply((idx, 5), &b, &o, ident, &mut |_, _| {})
    };
    let put = |t: &mut Table, idx, kind, by, body: &[u8]| sent(t, idx, idx, kind, by, body);
    fn counted(t: &Table) -> &Counted {
        t.edition.any().downcast_ref::<Counted>().unwrap()
    }
    let of = |t: &Table, s: &str| counted(t).0.get(s).copied().unwrap_or_default();
    let client = (1, 1);
    let [b0, b1, b2] = [0, 1, 2].map(|n| batch("s", "w", 1, n * 2, 2, 0));
    let len = |b: &bytes::Bytes| b.len() as u64;
    assert_eq!(put(&mut t, 1, Kind::Append, client, &b0), Done::Stored(0));
    // (a retry: the same batch, of the same identity)
    let again = sent(&mut t, 2, 1, Kind::Append, client, &b0);
    assert_eq!(again, Done::Duplicate);
    assert_eq!(of(&t, "s"), (2, len(&b0)));
    // (one past a gap waits, and is counted with the one that fills it)
    put(&mut t, 3, Kind::Append, client, &b2);
    assert_eq!(of(&t, "s"), (2, len(&b0)));
    assert_eq!(put(&mut t, 4, Kind::Append, client, &b1), Done::Stored(2));
    assert_eq!(of(&t, "s"), (6, len(&b0) + len(&b1) + len(&b2)));
    // an owner's batch sent again after its leader died: stored already, and not counted again
    let claim = [&1u64.to_le_bytes()[..], b"o"].concat();
    put(&mut t, 5, Kind::Claim, client, &claim);
    let head = [&u64::MAX.to_le_bytes()[..], &[0]].concat();
    let own = [&head[..], &batch("o", OWNER, 1, 0, 3, 0)].concat();
    for idx in [6, 7] {
        assert_eq!(
            sent(&mut t, idx, 99, Kind::Own, client, &own),
            Done::Stored(0)
        );
    }
    assert_eq!(of(&t, "o").0, 3);
    // (the cell's own: `Op::is_cell_s`), told as it was stored and not counted
    let c = batch("c", "w", 1, 0, 1, 0);
    put(&mut t, 8, Kind::Append, (0, 0), &c);
    assert_eq!(of(&t, "c"), (0, 0));
    assert_eq!(counted(&t).1, [("c".to_string(), 0, c.len())]);
}

/// What a test sends: batch `first` of `writer`'s log, by a client or the cell, and the cap from now on.
#[derive(Clone, Debug)]
enum Opens {
    Batch(usize, bool),
    Again(usize),
    Cap(Option<u64>),
}

fn opens() -> impl Strategy<Value = Opens> {
    prop_oneof![
        6 => (0..8usize, prop::bool::weighted(0.1)).prop_map(|(w, cell)| Opens::Batch(w, cell)),
        2 => (0..8usize).prop_map(Opens::Again),
        1 => prop::option::of(0..6u64).prop_map(Opens::Cap),
    ]
}

/// Applies one op at entry `idx`, at `ms`.
fn one(t: &mut Table, (idx, ms): (u64, u64), kind: Kind, tag: u64, body: &[u8]) -> Done {
    let mut b = ms.to_le_bytes().to_vec();
    op::put(&mut b, kind, 0, tag, &[body]);
    let mut done = None;
    crate::seg::apply(t, idx, &b.into(), &mut |_, _| {}, |_, _, _, d| {
        done = Some(d)
    })
    .unwrap();
    done.unwrap()
}

fn capped(logs: Option<u64>, keep: Option<Keep>) -> Vec<u8> {
    let most = [("s".to_string(), keep)].into();
    let l = Limits {
        most,
        logs,
        ..Limits::default()
    };
    serde_json::to_vec(&(0, l)).unwrap()
}

proptest! {
    /// Why: a stream is in RAM with all its writer logs (docs/MEMORY.md, finding 8), so an operator caps those that
    /// clients open. A cap that is lowered under what a stream has may not refuse the writers that are there, nor
    /// the retry of a batch whose acknowledgement was lost; and what the cell itself writes is owed.
    #[test]
    fn a_stream_opens_writer_logs_up_to_the_cap_of_then(steps in prop::collection::vec(opens(), 1..60)) {
        let (mut t, mut next, mut cap) = (Table::new(1), BTreeMap::<usize, u64>::new(), LOGS_MAX);
        for (i, step) in steps.into_iter().enumerate() {
            let at = (i as u64 + 1, 1000);
            let of = |w: usize, first| batch("s", &format!("w{w}"), 1, first, 1, 0);
            match step {
                Opens::Cap(to) => {
                    cap = to.map_or(LOGS_MAX, |n| n as usize);
                    prop_assert_eq!(one(&mut t, at, Kind::Drop, 0, &capped(to, None)), Done::Committed);
                    prop_assert_eq!(t.most_logs(), cap);
                }
                Opens::Batch(w, cell) => {
                    let first = next.get(&w).copied().unwrap_or(0);
                    let takes = next.contains_key(&w) || cell || next.len() < cap;
                    let want = if takes { Done::Stored(first) } else { Done::Refused(Refusal::Logs) };
                    prop_assert_eq!(one(&mut t, at, Kind::Append, !cell as u64, &of(w, first)), want);
                    if takes {
                        next.insert(w, first + 1);
                    }
                }
                Opens::Again(w) => {
                    for first in 0..next.get(&w).copied().unwrap_or(0) {
                        let want = if first + 1 == next[&w] { Done::Duplicate } else { Done::Taken };
                        prop_assert_eq!(one(&mut t, at, Kind::Append, 1, &of(w, first)), want);
                    }
                }
            }
            let has: BTreeMap<_, _> = t.get("s").into_iter().flat_map(|s| &s.logs)
                .map(|l| (l.writer[1..].parse().unwrap(), l.next)).collect();
            prop_assert_eq!(&has, &next);
        }
    }
}

/// Why: a stream whose writers each have a name of their own comes to its cap, however small, and would take no new
/// one ever again, though retention left nothing of the old.
#[test]
fn a_stream_at_a_small_cap_has_room_once_retention_emptied_a_log() {
    let mut t = Table::new(1);
    let of = |w: &str| batch("s", w, 1, 0, 1, 0);
    let keep = |from_ms| {
        Some(Keep {
            most: u64::MAX,
            from_ms,
        })
    };
    let mut idx = 0;
    let mut put = |t: &mut Table, ms, kind, b: &[u8]| {
        idx += 1;
        one(t, (idx, ms), kind, 1, b)
    };
    let cap = capped(Some(2), keep(0));
    assert_eq!(put(&mut t, 1000, Kind::Drop, &cap), Done::Committed);
    for w in ["a", "b"] {
        assert_eq!(
            put(&mut t, 1000, Kind::Append, &of(w)),
            Done::Stored(0),
            "{w}"
        );
    }
    let full = Done::Refused(Refusal::Logs);
    assert_eq!(put(&mut t, 1000, Kind::Append, &of("c")), full);
    let cap = capped(Some(2), keep(1100));
    assert_eq!(put(&mut t, 1200, Kind::Drop, &cap), Done::Committed);
    assert_eq!(put(&mut t, 1200, Kind::Append, &of("c")), Done::Stored(0));
}

/// Why: a build that does not know the cap reads what this one logs with none, and this one what was logged before.
#[test]
fn a_drop_with_no_cap_reads_as_it_did() {
    let was = r#"{"halved":0,"most":{},"stored":null}"#;
    let l: Limits = serde_json::from_str(was).unwrap();
    assert_eq!(l, Limits::default());
    assert_eq!(serde_json::to_string(&l).unwrap(), was);
}

/// Why: an extents stream is kept whole, and that is a fact of the stream, said by the append that opens
/// it and taken from no config: once it is so, every batch of it is read for ever, whatever limits and ages
/// any drop says, and whatever kind of append (a node that lacks the class writes plain ones) comes after.
/// A stream that was opened plain is never made whole by a later append that says so: it is refused, for
/// what retention took of it may be what the events after it name (rules `whole`, `opened`).
#[derive(Clone, Debug)]
enum Whole {
    Append {
        whole: bool,
    },
    /// A drop with the node-wide limit `*`: so little, and by this age.
    Drop {
        most: u64,
        age: u64,
        archive: bool,
    },
}

fn whole_step() -> impl Strategy<Value = Whole> {
    prop_oneof![
        4 => any::<bool>().prop_map(|whole| Whole::Append { whole }),
        3 => (0u64..50, 0u64..30, any::<bool>()).prop_map(|(most, age, archive)| Whole::Drop { most, age, archive }),
    ]
}

proptest! {
    #[test]
    fn a_stream_opened_whole_loses_no_batch_and_one_opened_plain_is_never_made_so(
        steps in prop::collection::vec(whole_step(), 1..30),
    ) {
        let mut t = Table::new(1);
        let (mut first, mut whole) = (0u64, None::<bool>);
        for (i, step) in steps.into_iter().enumerate() {
            let idx = i as u64 + 1;
            let ms = 100_000 + idx * 10;
            let mut b = ms.to_le_bytes().to_vec();
            let mut said = None;
            match step {
                Whole::Append { whole: says } => {
                    let a = batch("x/s", "w", 1, first, 1, 0);
                    op::put_as(&mut b, Kind::Append, says, 0, idx, &[&a]);
                    first += 1;
                    said = Some(says);
                }
                Whole::Drop { most, age, archive } => {
                    let from_ms = (ms + 5).saturating_sub(age * 10);
                    let l = Limits { remote: Default::default(),
                        halved: 0,
                        logs: Default::default(),
                        most: [("*".to_string(), Some(Keep { most, from_ms }))].into(),
                        taken: archive.then_some(0),
                    };
                    op::put(&mut b, Kind::Drop, 0, idx, &[&serde_json::to_vec(&(0, l)).unwrap()]);
                }
            }
            let mut got = None;
            crate::seg::apply(&mut t, idx, &b.into(), &mut |_, _| {}, |_, _, _, d| got = Some(d)).unwrap();
            if let Some(says) = said {
                let refused = matches!(got, Some(Done::Refused(Refusal::Whole)));
                // (the first append says what the stream is; one that says whole to a plain stream is refused)
                match whole {
                    None => whole = Some(says),
                    Some(false) if says => {
                        prop_assert!(refused, "{got:?}");
                        first -= 1;
                    }
                    _ => prop_assert!(!refused, "{got:?}"),
                }
            }
            if let (Some(true), Some(s)) = (whole, t.get("x/s")) {
                prop_assert!(s.whole);
                let sees = t.sees(s);
                for r in t.fill.recs.iter().map(|r| r.born()) {
                    prop_assert!(sees.has(r), "entry {} of a whole stream is gone after entry {idx}", r.idx);
                }
            }
            if whole == Some(false) {
                prop_assert!(!t.get("x/s").is_some_and(|s| s.whole));
            }
        }
    }
}

fn whole_run(t: &mut Table, idx: u64, kind: Kind, whole: bool, body: &[u8]) -> Done {
    let mut b = (100_000 + idx * 10).to_le_bytes().to_vec();
    op::put_as(&mut b, kind, whole, 0, idx, &[body]);
    let mut got = None;
    crate::seg::apply(t, idx, &b.into(), &mut |_, _| {}, |_, _, _, d| {
        got = Some(d)
    })
    .unwrap();
    got.unwrap()
}

fn keyed_batch(stream: &str, writer: &str, first: u64, key: &[u8]) -> bytes::Bytes {
    let log = LogId {
        stream: stream.into(),
        writer: writer.into(),
        epoch: 1,
    };
    Batch::encode_keyed(&log, first, &[(1, key, &b"e"[..])]).unwrap()
}

/// Why: a stream that was deleted holds nothing, and is opened again by what is written to it next, whole or
/// not: a deleted whole stream written plain is an ordinary one that retention trims, and a deleted plain one
/// may be opened whole (rule `opened`).
#[test]
fn a_deleted_stream_is_opened_again_as_the_next_append_says() {
    let del = |t: &mut Table, idx| {
        let body = [&1u64.to_le_bytes()[..], b"x/s"].concat();
        assert!(matches!(
            whole_run(t, idx, Kind::Delete, false, &body),
            Done::Deleted(_)
        ));
    };
    let mut t = Table::new(1);
    assert!(matches!(
        whole_run(
            &mut t,
            1,
            Kind::Append,
            true,
            &batch("x/s", "w", 1, 0, 1, 0)
        ),
        Done::Stored(_)
    ));
    assert!(t.get("x/s").unwrap().whole);
    del(&mut t, 2);
    let b = batch("x/s", "w", 2, 0, 1, 0);
    assert!(matches!(
        whole_run(&mut t, 3, Kind::Append, false, &b),
        Done::Stored(_)
    ));
    assert!(!t.get("x/s").unwrap().whole);
    del(&mut t, 4);
    let b = batch("x/s", "w", 3, 0, 1, 0);
    assert!(
        matches!(
            whole_run(&mut t, 5, Kind::Append, true, &b),
            Done::Stored(_)
        ),
        "a deleted plain one is no stream that holds batches"
    );
    assert!(t.get("x/s").unwrap().whole);
}

/// Why: a node that lacks the class sends keyed batches too, and a rewrite that leaves an event out of a whole
/// stream leaves a hole in a chain that later events name: the table refuses them, whoever sends them.
#[test]
fn a_whole_stream_takes_no_dedup_key_from_any_node() {
    let mut t = Table::new(1);
    assert!(matches!(
        whole_run(
            &mut t,
            1,
            Kind::Append,
            true,
            &batch("x/s", "w", 1, 0, 1, 0)
        ),
        Done::Stored(_)
    ));
    let keyed = keyed_batch("x/s", "k", 0, b"id");
    assert!(matches!(
        whole_run(&mut t, 2, Kind::Append, false, &keyed),
        Done::Refused(Refusal::Whole)
    ));
    assert!(matches!(
        whole_run(&mut t, 3, Kind::Append, true, &keyed),
        Done::Refused(Refusal::Whole)
    ));
    // (a plain stream takes it, as ever)
    let other = keyed_batch("y/s", "k", 0, b"id");
    assert!(matches!(
        whole_run(&mut t, 4, Kind::Append, false, &other),
        Done::Stored(_)
    ));
    assert_eq!(t.get("x/s").unwrap().logs.len(), 1);
}

/// Why: a retry of a batch that the stream stored before its class was set is a retry, answered as one: the
/// client that sent it was told it was stored, and is told so again, not that it is refused.
#[test]
fn a_retry_of_a_batch_stored_before_the_class_was_set_is_a_duplicate() {
    let mut t = Table::new(1);
    let b = batch("x/s", "w", 1, 0, 1, 0);
    assert!(matches!(
        whole_run(&mut t, 1, Kind::Append, false, &b),
        Done::Stored(_)
    ));
    assert!(matches!(
        whole_run(&mut t, 2, Kind::Append, true, &b),
        Done::Duplicate
    ));
    assert!(!t.get("x/s").unwrap().whole);
    // (but a new one that says whole is refused)
    let next = batch("x/s", "w", 1, 1, 1, 0);
    assert!(matches!(
        whole_run(&mut t, 3, Kind::Append, true, &next),
        Done::Refused(Refusal::Whole)
    ));
}

/// Why: a batch that opens a stream whole and is refused for another reason (the stream was deleted at a later
/// epoch) opens nothing: the stream is whole once what opens it is taken.
#[test]
fn a_refused_append_that_says_whole_does_not_make_its_stream_so() {
    let mut t = Table::new(1);
    assert!(matches!(
        whole_run(
            &mut t,
            1,
            Kind::Append,
            false,
            &batch("x/s", "w", 1, 0, 1, 0)
        ),
        Done::Stored(_)
    ));
    let body = [&5u64.to_le_bytes()[..], b"x/s"].concat();
    assert!(matches!(
        whole_run(&mut t, 2, Kind::Delete, false, &body),
        Done::Deleted(_)
    ));
    // (a late one, of the epoch before the delete)
    let late = batch("x/s", "w", 1, 1, 1, 0);
    let done = whole_run(&mut t, 3, Kind::Append, true, &late);
    assert!(
        matches!(done, Done::Refused(Refusal::Deleted(_))),
        "{done:?}"
    );
    assert!(!t.get("x/s").is_some_and(|s| s.whole));
}

/// Why: whether a stream is tiered is a fact of the stream, said by the append that opens it, so that a
/// node whose config says otherwise, leading or not, ends no stream's history
/// (`CellTier`'s tiered stream). A later append says nothing of it, whichever way; a delete empties the
/// stream, and the append after it opens it again as it says. A snapshot's row keeps it.
#[derive(Clone, Debug)]
enum Tier {
    Append { tier: bool },
    Delete,
    Snapshot,
}

fn tier_step() -> impl Strategy<Value = Tier> {
    prop_oneof![
        5 => any::<bool>().prop_map(|tier| Tier::Append { tier }),
        1 => Just(Tier::Delete),
        1 => Just(Tier::Snapshot),
    ]
}

proptest! {
    #[test]
    fn a_stream_is_tiered_as_the_append_that_opens_it_says_and_nothing_after_it(
        steps in prop::collection::vec(tier_step(), 1..30),
    ) {
        let mut t = Table::new(1);
        let (mut first, mut epoch, mut tier) = (0u64, 1u64, None::<bool>);
        for (i, step) in steps.into_iter().enumerate() {
            let idx = i as u64 + 1;
            let mut b = (100_000 + idx * 10).to_le_bytes().to_vec();
            match step {
                Tier::Append { tier: says } => {
                    let a = batch("x/s", "w", epoch, first, 1, 0);
                    op::put_opening(&mut b, Kind::Append, (false, says), 0, idx, &[&a]);
                    first += 1;
                    tier.get_or_insert(says);
                }
                Tier::Delete => {
                    let body = [&u64::MAX.to_le_bytes()[..], b"x/s"].concat();
                    op::put(&mut b, Kind::Delete, 0, idx, &[&body]);
                    // (the writer's epoch is deleted: it writes again under the next)
                    (tier, epoch, first) = (None, epoch + 1, 0);
                }
                Tier::Snapshot => {
                    if let Some(s) = t.get("x/s") {
                        let mut row = vec![];
                        crate::seg::put_row(&mut row, s);
                        let back = crate::seg::get_row(&row, u32::MAX).unwrap();
                        prop_assert_eq!(back.tier, s.tier);
                    }
                    continue;
                }
            }
            crate::seg::apply(&mut t, idx, &b.into(), &mut |_, _| {}, |_, _, _, _| {}).unwrap();
            let got = t.get("x/s").filter(|s| !s.logs.is_empty()).map(|s| s.tier);
            prop_assert_eq!(got, tier, "after entry {}", idx);
        }
    }
}

/// Why: retention may let every writer log of a stream go (`Stream::crowded`, which sets `forgot`) while the
/// stream is not deleted: it holds its history still, in the archive too. An append after that opens nothing,
/// whatever it says: a node whose class says otherwise is not to end, or begin, the stream's tiering
/// (`Stream::tier`). A delete is what opens it again.
#[test]
fn a_stream_whose_logs_went_keeps_whether_it_is_tiered() {
    for tier in [true, false] {
        let mut t = Table::new(1);
        let put = |t: &mut Table, idx: u64, writer: &str, says: bool| {
            let mut b = (100_000 + idx * 10).to_le_bytes().to_vec();
            let a = batch("x/s", writer, 1, 0, 1, 0);
            op::put_opening(&mut b, Kind::Append, (false, says), 0, idx, &[&a]);
            let mut got = None;
            crate::seg::apply(t, idx, &b.into(), &mut |_, _| {}, |_, _, _, d| {
                got = Some(d)
            })
            .unwrap();
            got.unwrap()
        };
        assert!(matches!(put(&mut t, 1, "w", tier), Done::Stored(_)));
        // (as `Stream::crowded` leaves it: every log gone, and some forgotten)
        let at = t.row("x/s");
        let s = &mut t.streams[at as usize];
        (s.logs, s.forgot) = (Logs::default(), true);
        let got = put(&mut t, 2, "v", !tier);
        assert!(matches!(got, Done::Stored(_)), "{got:?}");
        assert_eq!(t.get("x/s").unwrap().tier, tier);
    }
}

/// Why: the archive's index of a tiered stream is what a cold read goes by, and what a sweep of the
/// bucket keeps (`CellTier`'s `in_table`, `sweep_stored`): it must be the same on every node, from the
/// ops alone. A run's op indexes its chunks only if it stores what was not stored (else a sweep may have
/// taken its packs already), of a stream that is tiered, of the stream's writers since its last delete,
/// and not past the archive's floor; a chunk that one there covers adds nothing. A drop's remote floor
/// lets go of the chunks whose newest batch is past it, and a delete of them all. A snapshot keeps it.
#[derive(Clone, Debug)]
enum Ix {
    Append {
        s: usize,
        tier: bool,
    },
    /// A run's op: `first` is `d` before what the table has stored (2: one past it, a hole); its last
    /// entry `back` before this one; each chunk's stream, writer, whether of the epoch before, from,
    /// length and newest time.
    Indexed {
        d: u64,
        back: u64,
        chunks: Vec<(usize, usize, bool, u64, u64, u64)>,
    },
    Remote(u64),
    Delete(usize),
    Snapshot,
}

fn ix_step() -> impl Strategy<Value = Ix> {
    let chunk = (
        0..2usize,
        0..2usize,
        any::<bool>(),
        0..6u64,
        1..4u64,
        0..6u64,
    );
    prop_oneof![
        3 => (0..2usize, any::<bool>()).prop_map(|(s, tier)| Ix::Append { s, tier }),
        4 => (0..3u64, 0..3u64, prop::collection::vec(chunk, 0..4))
            .prop_map(|(d, back, chunks)| Ix::Indexed { d, back, chunks }),
        1 => (0..6u64).prop_map(Ix::Remote),
        1 => (0..2usize).prop_map(Ix::Delete),
        1 => Just(Ix::Snapshot),
    ]
}

proptest! {
    #[test]
    fn a_tiered_stream_s_index_is_what_its_ops_say_and_no_more(
        steps in prop::collection::vec(ix_step(), 1..40),
    ) {
        const NAMES: [&str; 2] = ["x/0", "x/1"];
        let mut t = Table::new(1);
        // (the reference: each stream's tiering, epoch and chunks, what is stored, the floor)
        // (and each stream's epoch floor, which its delete raises: `Stream::floor`)
        let (mut tier, mut epoch, mut fl) = ([None::<bool>; 2], [1u64; 2], [0u64; 2]);
        let mut want: [Vec<Chunk>; 2] = Default::default();
        let (mut stored, mut floor, mut first) = (0u64, 0u64, [0u64; 2]);
        for (i, step) in steps.into_iter().enumerate() {
            let idx = i as u64 + 1;
            let mut b = (100_000 + idx * 10).to_le_bytes().to_vec();
            match step {
                Ix::Append { s, tier: says } => {
                    let a = batch(NAMES[s], "w0", epoch[s], first[s], 1, 0);
                    op::put_opening(&mut b, Kind::Append, (false, says), 0, idx, &[&a]);
                    first[s] += 1;
                    tier[s].get_or_insert(says);
                }
                Ix::Indexed { d, back, chunks } => {
                    let from = (stored + 1).saturating_sub(d.min(1)) + (d == 2) as u64;
                    let last = idx.saturating_sub(back);
                    let chunks: Vec<(Box<str>, Chunk)> = (chunks.iter().enumerate())
                        .map(|(k, &(s, w, before, from, len, ms))| {
                            let c = Chunk {
                                writer: format!("w{w}").into(),
                                epoch: epoch[s].saturating_sub(before as u64),
                                from,
                                to: from + len,
                                ms,
                                pack: format!("p{idx}-{k}").into(),
                                off: k as u64,
                                len,
                            };
                            (NAMES[s].into(), c)
                        })
                        .collect();
                    let json = serde_json::to_vec(&chunks).unwrap();
                    let body = [&from.to_le_bytes()[..], &last.to_le_bytes(), &json];
                    op::put(&mut b, Kind::Indexed, 0, 0, &body);
                    if from <= stored + 1 && last < idx {
                        if last > stored {
                            for (name, c) in chunks {
                                let s = NAMES.iter().position(|n| **n == *name).unwrap();
                                let covered = want[s].iter().any(|e| {
                                    (&e.writer, e.epoch) == (&c.writer, c.epoch)
                                        && e.from <= c.from
                                        && c.to <= e.to
                                });
                                let live = c.epoch >= fl[s] && c.ms >= floor;
                                if tier[s] == Some(true) && live && !covered {
                                    want[s].push(c);
                                }
                            }
                        }
                        stored = stored.max(last);
                    }
                }
                Ix::Remote(ms) => {
                    let limits = Limits {
                        remote: [("x/*".to_string(), ms)].into(),
                        ..Limits::default()
                    };
                    let body = serde_json::to_vec(&(0u64, limits)).unwrap();
                    op::put(&mut b, Kind::Drop, 0, 0, &[&body]);
                    floor = ms;
                    for w in &mut want {
                        w.retain(|c| c.ms >= floor);
                    }
                }
                Ix::Delete(s) => {
                    let body = [&u64::MAX.to_le_bytes()[..], NAMES[s].as_bytes()].concat();
                    op::put(&mut b, Kind::Delete, 0, idx, &[&body]);
                    if tier[s].is_some() {
                        (tier[s], fl[s], first[s]) = (None, epoch[s] + 1, 0);
                        epoch[s] += 1;
                    }
                    want[s].clear();
                }
                Ix::Snapshot => {
                    let h = crate::seg::SnapHead {
                        seg: 1,
                        upto: idx - 1,
                        term: 1,
                        conf: raft::prelude::ConfState::default(),
                        old: 0,
                        again: false,
                        count: Default::default(),
                    };
                    let mut o = vec![];
                    crate::seg::put_head(&mut o, &h, &t);
                    let (_, back) = crate::seg::get_head(&o).unwrap();
                    prop_assert_eq!(&back.index, &t.index);
                    continue;
                }
            }
            crate::seg::apply(&mut t, idx, &b.into(), &mut |_, _| {}, |_, _, _, _| {}).unwrap();
            prop_assert_eq!(t.left.stored, stored, "after entry {}", idx);
            for (s, name) in NAMES.iter().enumerate() {
                let got = t.index.get(*name).cloned().unwrap_or_default();
                prop_assert_eq!(&got, &want[s], "{} after entry {}", name, idx);
            }
        }
    }
}

/// Why: a tiered stream whose batches have all left the disk is read from the archive still: a list of
/// the streams names it, and a reader group's position on it lasts as long as the archive keeps what is
/// before it (`Limits::remote`), not the disk's age. One that is not tiered goes by the disk's.
#[test]
fn a_tiered_stream_the_archive_holds_is_listed_and_its_positions_last_as_long() {
    for tier in [true, false] {
        let mut t = Table::new(1);
        let idx = std::cell::Cell::new(0);
        let put = |t: &mut Table, ms: u64, kind: Kind, body: &[&[u8]], opens: bool| {
            idx.set(idx.get() + 1);
            let mut b = ms.to_le_bytes().to_vec();
            op::put_opening(&mut b, kind, (false, opens), 0, idx.get(), body);
            crate::seg::apply(t, idx.get(), &b.into(), &mut |_, _| {}, |_, _, _, _| {}).unwrap();
        };
        let a = batch("x/s", "w", 1, 0, 1, 0);
        put(&mut t, 1000, Kind::Append, &[&a], tier);
        let p = ("g", "x/s", 1000u64, vec![("w".to_string(), 1u64, 1u64)]);
        let p = serde_json::to_vec(&p).unwrap();
        put(&mut t, 1100, Kind::Commit, &[&p], false);
        let key = ("g".to_string(), "x/s".to_string());
        assert!(t.position(&key).is_some(), "a position");
        let at = t.position(&key).map(|p| t.counted(p.1, p.2)).unwrap();
        let c = Chunk {
            writer: "w".into(),
            epoch: 1,
            from: 0,
            to: 1,
            ms: 1000,
            pack: "p".into(),
            off: 0,
            len: 1,
        };
        let json = serde_json::to_vec(&vec![(Box::<str>::from("x/s"), c)]).unwrap();
        let last = idx.get();
        put(
            &mut t,
            1200,
            Kind::Indexed,
            &[&1u64.to_le_bytes(), &last.to_le_bytes(), &json],
            false,
        );
        // (the disk's age takes it, and the archive's floor is before it, at it, then past it: the
        // batch is held while its time is not before the floor, and the position while its own is not)
        for remote in [500, 1000, 1001, at, at + 1, 5000] {
            let (holds, kept) = (tier && remote <= 1000, tier && remote <= at);
            let limits = Limits {
                most: [(
                    "x/*".to_string(),
                    Some(Keep {
                        most: 1 << 20,
                        from_ms: 5000,
                    }),
                )]
                .into(),
                remote: [("x/*".to_string(), remote)].into(),
                ..Limits::default()
            };
            let body = serde_json::to_vec(&(idx.get() + 1, limits)).unwrap();
            put(&mut t, 9000, Kind::Drop, &[&body], false);
            let s = t.get("x/s").unwrap();
            assert_eq!(t.holds(s), holds, "tier {tier}, floor {remote}");
            let key = ("g".to_string(), "x/s".to_string());
            assert_eq!(
                t.position(&key).is_some(),
                kept,
                "tier {tier}, floor {remote}"
            );
        }
    }
}

/// Why: a writer log of a tiered stream that its batches left the disk of is the archive's still. Its row is
/// what a restore keeps the archive's batches by, a group's position on it counts, and a delete takes its
/// epoch: so no new epoch of the writer, and no crowded stream, lets it go while the index names it. One not
/// named goes as before.
#[test]
fn a_tiered_writer_s_log_stays_while_the_archive_has_it() {
    for indexed in [true, false] {
        let mut t = Table::new(1);
        let idx = std::cell::Cell::new(0);
        let put = |t: &mut Table, ms: u64, kind: Kind, body: &[&[u8]], opens: bool| {
            idx.set(idx.get() + 1);
            let mut b = ms.to_le_bytes().to_vec();
            op::put_opening(&mut b, kind, (false, opens), 0, idx.get(), body);
            crate::seg::apply(t, idx.get(), &b.into(), &mut |_, _| {}, |_, _, _, _| {}).unwrap();
        };
        put(
            &mut t,
            1000,
            Kind::Append,
            &[&batch("x/s", "w", 1, 0, 1, 0)],
            true,
        );
        if indexed {
            let c = Chunk {
                writer: "w".into(),
                epoch: 1,
                from: 0,
                to: 1,
                ms: 1000,
                pack: "p".into(),
                off: 0,
                len: 1,
            };
            let json = serde_json::to_vec(&vec![(Box::<str>::from("x/s"), c)]).unwrap();
            let body = [&1u64.to_le_bytes()[..], &idx.get().to_le_bytes(), &json];
            put(&mut t, 1100, Kind::Indexed, &body, false);
        }
        // (the disk's age takes it)
        let limits = Limits {
            most: [(
                "x/*".to_string(),
                Some(Keep {
                    most: 1 << 20,
                    from_ms: 5000,
                }),
            )]
            .into(),
            ..Limits::default()
        };
        let body = serde_json::to_vec(&(idx.get() + 1, limits)).unwrap();
        put(&mut t, 9000, Kind::Drop, &[&body], false);
        put(
            &mut t,
            9100,
            Kind::Append,
            &[&batch("x/s", "w", 2, 0, 1, 0)],
            false,
        );
        let s = t.get("x/s").unwrap();
        assert_eq!(s.log_of("w", 1).is_some(), indexed, "indexed {indexed}");
        assert!(s.log_of("w", 2).is_some());
    }
}

/// Why: a crowded stream lets its emptied logs go, but not those the archive has of a tiered one: else its
/// delete would find no log to take the epoch of, and leave the index, and the stream readable.
#[test]
fn a_crowded_tiered_stream_keeps_what_the_archive_has_and_a_delete_takes_it() {
    let mut t = Table::new(1);
    let idx = std::cell::Cell::new(0);
    let put = |t: &mut Table, ms: u64, kind: Kind, body: &[&[u8]], opens: bool| {
        idx.set(idx.get() + 1);
        let mut b = ms.to_le_bytes().to_vec();
        op::put_opening(&mut b, kind, (false, opens), 0, idx.get(), body);
        crate::seg::apply(t, idx.get(), &b.into(), &mut |_, _| {}, |_, _, _, _| {}).unwrap()
    };
    for (i, w) in ["a", "b", "c"].into_iter().enumerate() {
        put(
            &mut t,
            1000,
            Kind::Append,
            &[&batch("x/s", w, 1, 0, 1, 0)],
            i == 0,
        );
    }
    let c = Chunk {
        writer: "a".into(),
        epoch: 1,
        from: 0,
        to: 1,
        ms: 1000,
        pack: "p".into(),
        off: 0,
        len: 1,
    };
    let json = serde_json::to_vec(&vec![(Box::<str>::from("x/s"), c)]).unwrap();
    put(
        &mut t,
        1100,
        Kind::Indexed,
        &[&1u64.to_le_bytes(), &idx.get().to_le_bytes(), &json],
        false,
    );
    // (the disk's age takes them all, and a stream has room for 20 logs: past 2 it is crowded)
    let limits = Limits {
        most: [(
            "x/*".to_string(),
            Some(Keep {
                most: 1 << 20,
                from_ms: 5000,
            }),
        )]
        .into(),
        logs: Some(20),
        ..Limits::default()
    };
    let body = serde_json::to_vec(&(idx.get() + 1, limits)).unwrap();
    put(&mut t, 9000, Kind::Drop, &[&body], false);
    put(
        &mut t,
        9100,
        Kind::Append,
        &[&batch("x/s", "d", 1, 0, 1, 0)],
        false,
    );
    let s = t.get("x/s").unwrap();
    let has = |w| s.log_of(w, 1).is_some();
    assert_eq!(["a", "b", "c", "d"].map(has), [true, false, false, true]);
    // (the delete takes the stream's epochs, and the archive's with it)
    put(
        &mut t,
        9200,
        Kind::Delete,
        &[&u64::MAX.to_le_bytes(), b"x/s"],
        false,
    );
    assert!(!t.index.contains_key("x/s"));
    assert!(t.get("x/s").is_none_or(|s| !t.holds(s)));
}
