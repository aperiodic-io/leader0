//! Reads: what the loop knows of a stream (`View`) is taken in one step, and the rest, on
//! whichever thread, from files that do not change: the segments' indexes and the log. So a read
//! sees applied entries alone (rule `read_committed`), all those applied when it was asked.
use crate::old::Old;
use crate::seg::{Seg, Segs};
use crate::table::{Rec, Sees, Table};
use crate::wal::Store;
use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use leader0_wire::proto::{Batch, Event, MAX_FRAME_BYTES};
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::Arc;

/// A read stops once it has this much, whatever the reader asked for.
pub const MOST: usize = 16 << 20;
/// The most of the events of an answer by time: a frame, and room for what else it says.
const ANSWER: usize = MAX_FRAME_BYTES - (1 << 20);

/// A writer log as a read has it.
#[derive(Clone, Debug)]
pub struct Want {
    pub lid: u32,
    pub writer: Box<str>,
    pub epoch: u64,
    /// Wanted from here, to `to`.
    pub from: u64,
    pub to: u64,
    /// The events of `from..to` not come upon yet.
    left: u64,
}

/// A read of a stream, begun: its records in the segment being filled, and where the ones
/// before those are.
#[derive(Clone, Debug)]
pub struct View {
    pub stream: Box<str>,
    pub logs: Vec<Want>,
    /// How many of them want more.
    wants: usize,
    /// Newest first.
    recs: VecDeque<Rec>,
    /// The bytes of a page that it keeps records for (`paged`), the bytes of those, and whether it
    /// let go of newer ones for that.
    most: (u64, u64, bool),
    next: (u32, u32),
    sees: Sees,
    /// Retention took one, and all before it (`Left::ms`).
    gone: bool,
    /// The place of the last record come upon (`Rec::upto`).
    at: u64,
    /// Only records past this one's place are wanted, and whether one before was come upon.
    past: (u64, bool),
    /// And only of those that a later entry than this showed.
    since: u64,
}

impl View {
    /// Of `stream`, what `range` says of each of its logs (its row, to the range wanted).
    pub fn of(
        t: &Table,
        stream: &str,
        range: impl Fn(&crate::table::Log) -> (u64, u64),
    ) -> Option<View> {
        View::begin(t, stream, range, (0, 0), u64::MAX)
    }

    /// `of`, for one page of `most` bytes: it keeps the oldest records that the page can take, and
    /// the next.
    pub fn paged(
        t: &Table,
        stream: &str,
        range: impl Fn(&crate::table::Log) -> (u64, u64),
        most: usize,
    ) -> Option<View> {
        View::begin(t, stream, range, (0, 0), most as u64)
    }

    /// Every batch of the stream that readers saw after the one whose place (`Rec::upto`) is `past`.
    pub fn past(t: &Table, stream: &str, past: u64) -> Option<View> {
        View::begin(t, stream, |_| (0, u64::MAX), (past, 0), u64::MAX)
    }

    /// Every batch of the stream that readers saw by an entry past `entry`.
    pub fn since(t: &Table, stream: &str, entry: u64) -> Option<View> {
        View::begin(t, stream, |_| (0, u64::MAX), (0, entry), u64::MAX)
    }

    fn begin(
        t: &Table,
        stream: &str,
        range: impl Fn(&crate::table::Log) -> (u64, u64),
        (past, since): (u64, u64),
        most: u64,
    ) -> Option<View> {
        let s = t.get(stream)?;
        let logs = s.logs.iter().map(|l| {
            let (from, to) = range(l);
            let from = from.max(l.start);
            Want {
                lid: l.lid,
                writer: l.writer.clone(),
                epoch: l.epoch,
                from,
                to,
                left: to.saturating_sub(from),
            }
        });
        let logs: Vec<Want> = logs.collect();
        let mut v = View {
            stream: stream.into(),
            wants: logs.iter().filter(|l| l.left > 0).count(),
            logs,
            recs: VecDeque::new(),
            most: (most, 0, false),
            next: s.tail,
            sees: t.sees(s),
            gone: false,
            at: u64::MAX,
            past: (past, false),
            since,
        };
        while v.next.0 == t.fill.seg && v.wants() {
            let r = t.fill.recs[v.next.1 as usize];
            v.next = r.prev;
            v.see(r);
        }
        Some(v)
    }

    /// The time that a record of it counts as of.
    pub fn counted(&self, r: &Rec) -> u64 {
        self.sees.counted(r.seen, r.accept_ms)
    }

    fn wants(&self) -> bool {
        self.wants > 0
    }

    fn see(&mut self, r: Rec) {
        self.at = r.upto;
        if r.upto > self.sees.bytes {
            return; // (its segment was sealed since, and has more)
        }
        self.gone |= !self.sees.has(r.born());
        if self.gone {
            self.next = (0, 0);
            return;
        }
        // (one that is still there, so all since are: its segment's index has those that went too)
        if r.upto <= self.past.0 || r.seen <= self.since {
            (self.next, self.past.1) = ((0, 0), true);
            return;
        }
        // (none: its writer began another log since, and this one had nothing left)
        let Ok(l) = self.logs.binary_search_by_key(&r.lid, |l| l.lid) else {
            return;
        };
        let l = &mut self.logs[l];
        let (from, to) = (r.first.max(l.from), r.end().min(l.to));
        if from < to {
            l.left -= to - from;
            self.wants -= (l.left == 0) as usize;
            self.recs.push_back(r);
            self.most.1 += r.len as u64;
            // (records come newest first, and a page takes the oldest: one whose older ones fill the
            // page is never read)
            while let Some(n) = self.recs.front().filter(|_| self.recs.len() > 1)
                && self.most.1 - n.len as u64 > self.most.0
            {
                self.most.1 -= n.len as u64;
                self.most.2 = true;
                self.recs.pop_front();
            }
        }
    }

    /// How many records it holds and their bytes, which it lets go of: what it reads after is the rest.
    pub fn tally(&mut self) -> (u64, u64) {
        let bytes = self.recs.iter().map(|r| r.len as u64).sum();
        (std::mem::take(&mut self.recs).len() as u64, bytes)
    }

    /// The bytes that it holds.
    pub fn held(&self) -> usize {
        let logs = self.logs.iter().map(|l| size_of::<Want>() + l.writer.len());
        size_of::<Rec>() * self.recs.len() + logs.sum::<usize>()
    }

    /// Whether the rest is on disk: else `records` waits for none.
    pub fn on_disk(&self) -> bool {
        self.next.0 != 0 && self.wants()
    }

    /// Comes upon every record wanted that is on disk.
    fn walk(&mut self, segs: &Segs) -> Result<()> {
        // Limitation: a read far behind walks every segment with the stream back to its cursor,
        // at each page; keep the walk for the next page if readers catching up are too slow
        while self.on_disk() {
            self.step(segs)?;
        }
        Ok(())
    }

    /// The records past `View::past`, and whether they are all that is left of the stream:
    /// whatever was before them is gone, and there may have been more between.
    pub fn rest(self, segs: &Segs) -> Result<(Vec<Rec>, bool)> {
        let mut v = self;
        v.walk(segs)?;
        Ok((v.recs.into_iter().rev().collect(), !v.past.1))
    }

    /// Every record wanted, each log's in its sequence, the logs' together as readers came to
    /// see them: a batch that waited for a gap to fill comes when the gap's did.
    pub fn records(self, segs: &Segs) -> Result<(Vec<Rec>, Vec<Want>)> {
        let (recs, logs, _) = self.records_cut(segs)?;
        Ok((recs, logs))
    }

    /// `records`, and whether it let go of some past them for its page (`paged`).
    pub fn records_cut(mut self, segs: &Segs) -> Result<(Vec<Rec>, Vec<Want>, bool)> {
        self.walk(segs)?;
        Ok((
            self.recs.into_iter().rev().collect(),
            self.logs,
            self.most.2,
        ))
    }

    /// On to the records before those come upon, of one place.
    fn step(&mut self, segs: &Segs) -> Result<()> {
        match segs.get(self.next.0) {
            // (retention's: what is kept of it, and before it, is in the file for that)
            None => {
                self.next = (0, 0);
                let old = segs.old().map(|o| o.records(&self.stream)).transpose()?;
                for (r, _) in old.into_iter().flatten().rev() {
                    if r.upto < self.at {
                        self.see(r);
                    }
                }
            }
            Some(Seg::Fill(f)) => {
                let r = f.recs[self.next.1 as usize];
                self.next = r.prev;
                self.see(r);
            }
            Some(Seg::Index(i)) => {
                let (recs, prev) = i.records(&self.stream)?;
                self.next = (prev, u32::MAX);
                // (some may be come upon: it was in memory till now)
                for r in recs.into_iter().rev() {
                    if r.upto < self.at {
                        self.see(r);
                    }
                }
                // (its place in a segment still in memory is not in the index)
                if let Some(Seg::Fill(_)) = segs.get(prev) {
                    anyhow::bail!("corrupt: segment {prev} has no index, and a later one does");
                }
            }
        }
        Ok(())
    }
}

/// An entry of the log whose record does not read, for whatever reason (a disk that fails to give it
/// has lost it as much as one that gives other bytes), or what a stream keeps of one: a peer has it. And
/// the streams whose batches in it are asked for.
#[derive(Clone, Debug)]
pub struct Damaged(pub u64, pub Vec<String>);

impl std::fmt::Display for Damaged {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "corrupt: entry {} does not read", self.0)
    }
}
impl std::error::Error for Damaged {}

/// Where a stream's batches are.
#[derive(Clone, Copy)]
pub struct Place<'a> {
    pub stream: &'a str,
    pub segs: &'a Segs,
    pub store: &'a Store,
}

/// A file of what streams keep, and one stream's records in it by place.
type Kept = (Arc<Old>, Vec<(Rec, u64)>);

/// Reads batches by their records; entry by entry, for a stream's batches often share one.
pub struct Batches<'a> {
    at: Place<'a>,
    last: (u64, Bytes),
    /// What the stream keeps of what is not in the log any more, once one was not.
    old: Option<Kept>,
}

impl<'a> Batches<'a> {
    pub fn new(at: Place<'a>) -> Batches<'a> {
        Batches {
            at,
            last: (0, Bytes::new()),
            old: None,
        }
    }
    /// The bytes of `r`; none if retention took them since.
    pub fn get(&mut self, r: &Rec) -> Result<Option<Bytes>> {
        if self.last.0 != r.idx {
            match self.at.store.entry(r.idx) {
                Ok(Some(b)) => self.last = (r.idx, b),
                Ok(None) => return self.kept(r),
                // (it may be in the file of what is kept by now, whole)
                Err(e) => {
                    let b = self.kept(r)?;
                    if b.is_none() && self.at.segs.mended(self.at.stream, r).is_none() {
                        return Err(e).with_context(|| self.damage(r));
                    }
                    return Ok(b);
                }
            }
        }
        let (at, end) = (r.off as usize, r.off as usize + r.len as usize);
        let b = &self.last.1;
        ensure!(end <= b.len(), "corrupt: an index past entry {}", r.idx);
        Ok(Some(b.slice(at..end)))
    }

    fn damage(&self, r: &Rec) -> Damaged {
        Damaged(r.idx, vec![self.at.stream.into()])
    }

    fn kept(&mut self, r: &Rec) -> Result<Option<Bytes>> {
        // (none of it at a peer that had let go of it: a later drop took it)
        if let Some(b) = self.at.segs.mended(self.at.stream, r) {
            return Ok(b);
        }
        loop {
            if let Some((o, recs)) = &self.old {
                let at = recs.binary_search_by_key(&r.upto, |(r, _)| r.upto);
                if let Ok(i) = at {
                    let b = o.batch(&recs[i])?;
                    return b.map(Some).ok_or_else(|| self.damage(r).into());
                }
            }
            // (the log let go of more since that file was made: there is a newer)
            let had = self.old.as_ref().map(|o| o.0.n);
            let Some(o) = self.at.segs.old().filter(|o| Some(o.n) != had) else {
                return Ok(None);
            };
            let recs = o.records(self.at.stream)?;
            self.old = Some((o, recs));
        }
    }
}

/// The first batches of `recs`, about `max` bytes of them and at least one, each with when it
/// was accepted.
pub fn batches(at: Place, recs: &[Rec], max: usize) -> Result<Vec<(Bytes, u64)>> {
    Ok(page(at, recs, max)?.0)
}

/// What a cursor read of a tiered stream may have of the archive (`CellTier`'s cold read): of each of
/// its writer logs in the table's index, every chunk past where the cursor is, in order, of those not past
/// the archive's floor (`start_at_remote`).
#[derive(Clone)]
pub struct Cold {
    pub stream: Box<str>,
    /// Each chunk, and the first batch of it that is wanted: by log, and in a log by its first batch.
    pub chunks: Vec<(crate::table::Chunk, u64)>,
    /// No batch accepted before it is served (`floors_gate`).
    pub floor: u64,
    pub packs: crate::bucket::Packs,
}

impl Cold {
    /// Of `stream`, if it is tiered and its index has what is past `at` (the first batch of each writer
    /// log that the cursor wants: 0 for one it does not name).
    pub fn of(
        t: &Table,
        stream: &str,
        at: impl Fn(&str, u64) -> Option<u64>,
        packs: &crate::bucket::Packs,
    ) -> Option<Cold> {
        let s = t.get(stream).filter(|s| s.tier)?;
        let floor = t.left.limits.last().map_or(0, |l| l.1.remote_of(stream));
        let mut chunks: Vec<_> = (t.index.get(stream)?.iter())
            .map(|c| (c, at(&c.writer, c.epoch).unwrap_or(0)))
            .filter(|(c, from)| c.to > *from && c.ms >= floor && c.epoch >= s.floor)
            .map(|(c, from)| (c.clone(), from))
            .collect();
        chunks.sort_by(|a, b| {
            (&a.0.writer, a.0.epoch, a.0.from).cmp(&(&b.0.writer, b.0.epoch, b.0.from))
        });
        (!chunks.is_empty()).then(|| Cold {
            stream: stream.into(),
            chunks,
            floor,
            packs: packs.clone(),
        })
    }

    /// The batches of the archive that a read is to have before `got`, the disk's (each with when it was
    /// accepted): of the first chunk, by log and then in the log, that holds what is wanted of its log below
    /// the first that `got` has of it, those batches, as they were taken. None: `got` is all there is to read.
    /// A chunk whose pack is not there refuses the read, to be asked again: the index of a node that is behind
    /// may name a pack that a sweep took by a newer one, and it is caught up by then (`CellTier`'s `Readable`);
    /// a store that is not the cell's says so.
    pub fn read(&self, got: &[(Bytes, u64)], most: usize) -> Result<Option<Vec<(Bytes, u64)>>> {
        let mut low: HashMap<(String, u64), u64> = HashMap::new();
        for (b, _) in got {
            let id = Batch::parse(b.clone())?.id;
            let at = low.entry((id.log.writer, id.log.epoch)).or_insert(u64::MAX);
            *at = (*at).min(id.first_seq);
        }
        for (c, from) in &self.chunks {
            let hot = low.get(&(c.writer.to_string(), c.epoch)).copied();
            let below = hot.unwrap_or(u64::MAX);
            if c.from.max(*from) >= below {
                continue;
            }
            let Some(b) = (self.packs)(&c.pack, c.off, c.len)? else {
                anyhow::bail!("{} is not in the archive: ask again", c.pack);
            };
            let log = leader0_wire::proto::LogId {
                stream: self.stream.to_string(),
                writer: c.writer.to_string(),
                epoch: c.epoch,
            };
            let chunk = leader0_export::archive::decode_chunk(&b, &log, c.from, c.to)
                .with_context(|| format!("{} in the archive", c.pack))?;
            let (mut out, mut bytes) = (vec![], 0);
            for (b, ms) in chunk.batches.into_iter().zip(chunk.accept_ms) {
                let first = Batch::parse(b.clone())?.id.first_seq;
                if first < *from || first >= below || ms < self.floor {
                    continue;
                }
                if !out.is_empty() && bytes + b.len() > most {
                    break;
                }
                bytes += b.len();
                out.push((b, ms));
            }
            if !out.is_empty() {
                return Ok(Some(out));
            }
        }
        Ok(None)
    }
}

/// One event of an extents stream (`Control::ReadEvent`, rule `rebuilt`), the one whose first stored event has
/// sequence number `seq`, as a reader reads it: rebuilt from its arena's stored events, which are those of one
/// writer log, `recs`, in the order of their sequence numbers. `None`: there is none to give: `seq` is past what
/// the log holds, or events between the arena's start and the event are not there (nothing of an extents stream
/// is trimmed, so a gap is a log that is not whole yet). An error: `seq` is inside an event, the events are no
/// extents log's, or the event is more than a frame holds.
pub fn event(at: Place, recs: &[Rec], seq: u64) -> Result<Option<Vec<u8>>> {
    use leader0_wire::extents as codec;
    let end = |r: &Rec| r.first + r.count as u64;
    let mut read = Batches::new(at);
    let Some(i) = recs.iter().position(|r| r.first <= seq && seq < end(r)) else {
        return Ok(None);
    };
    let b = (read.get(&recs[i])?).context("the batch of the event went as it was read")?;
    let first = Batch::parse(b)?.events().find(|e| e.seq == seq);
    let Some(first) = first else { return Ok(None) };
    let base = codec::arena_start(&first)?.context("not the start of an event")?;
    // (the batch of `seq` ends after `base`: the arena's start is in it or before it)
    let from = recs.iter().position(|r| end(r) > base).unwrap_or(i);
    let damage = std::cell::RefCell::new(None);
    let events = recs[from..]
        .iter()
        .map_while(|r| read.get(r).transpose())
        .map_while(|b| b.map_err(|e| *damage.borrow_mut() = Some(e)).ok())
        .filter_map(|b| Batch::parse(b).ok())
        .flat_map(|b| b.events().collect::<Vec<_>>())
        .filter(|e| e.seq >= base);
    let rebuilt = codec::rebuild(events, base, seq);
    damage.take().map_or(Ok(()), Err)?;
    let event = rebuilt?;
    ensure!(
        event
            .as_ref()
            .is_none_or(|e| e.len() < MAX_FRAME_BYTES - 1024),
        "an event larger than a frame is read with the SDK"
    );
    Ok(event)
}

/// `batches`, and whether none of `recs` is left to read: retention took what is not among them.
pub fn page(at: Place, recs: &[Rec], max: usize) -> Result<(Vec<(Bytes, u64)>, bool)> {
    let (mut out, mut bytes, mut read) = (vec![], 0, Batches::new(at));
    for r in recs {
        if bytes > 0 && bytes + r.len as usize > max.min(MOST) {
            return Ok((out, false));
        }
        let Some(b) = read.get(r)? else {
            // (it went as this was read, and what was before it: no page has a hole)
            if out.is_empty() {
                continue;
            }
            return Ok((out, false));
        };
        bytes += b.len();
        out.push((b, r.accept_ms));
    }
    Ok((out, true))
}

/// What an event takes of an answer's JSON, about: a byte that is no text takes up to six there.
fn said(e: &Event) -> usize {
    let p = String::from_utf8_lossy(&e.payload);
    let p = p.bytes().map(|b| match b {
        b'"' | b'\\' | b'\n' | b'\r' | b'\t' | 8 | 12 => 2,
        ..32 => 6,
        _ => 1,
    });
    128 + e.stream.len() + e.writer.len() + p.sum::<usize>()
}

/// The stream's first `limit` events by (time, writer, epoch, sequence) from time `from` on, or as many
/// of the first as one answer has room for.
pub fn by_time(at: Place, recs: &[Rec], from: u64, limit: usize) -> Result<Vec<Event>> {
    type Order = (u64, String, u64, u64);
    let (mut first, mut bytes) = (BTreeMap::<Order, (Event, usize)>::new(), 0);
    // (the first that found no room: none from there on is taken, or the answer would skip it)
    let mut cut: Option<Order> = None;
    let mut read = Batches::new(at);
    for r in recs {
        let Some(b) = read.get(r)? else { continue };
        for e in Batch::parse(b)?.try_events()? {
            let order = (e.event_time_us, e.writer.clone(), e.epoch, e.seq);
            if e.event_time_us < from || cut.as_ref().is_some_and(|c| order >= *c) {
                continue;
            }
            let n = said(&e);
            bytes += n;
            if let Some((_, was)) = first.insert(order, (e, n)) {
                bytes -= was;
            }
            while first.len() > limit || (bytes > ANSWER && first.len() > 1) {
                if let Some((order, (_, n))) = first.pop_last() {
                    bytes -= n;
                    cut = Some(order);
                }
            }
        }
    }
    ensure!(
        bytes <= ANSWER,
        "an event too large for one answer by time: read it with a consumer"
    );
    Ok(first.into_values().map(|e| e.0).collect())
}

pub type Latest = (Vec<(Vec<u8>, Vec<u8>)>, Vec<(u64, String, u64, u64)>);

/// The newest value of every key of the stream, and its order.
pub fn latest(at: Place, recs: &[Rec], max: usize) -> Result<Latest> {
    let mut m = BTreeMap::<Vec<u8>, ((u64, String, u64, u64), Vec<u8>)>::new();
    let mut read = Batches::new(at);
    // (what the map takes. Its answer takes more, so what is past `max` here is too: known at once, and
    // not once the node holds every key of a stream of any size)
    let mut held = 0;
    for r in recs {
        anyhow::ensure!(
            held <= max,
            "the stream has too many keys, or values too large, for Latest (more than {max} bytes): \
             read the stream from a consumer"
        );
        let Some(b) = read.get(r)? else { continue };
        let b = Batch::parse(b)?;
        let log = &b.id.log;
        for (seq, time, k, p) in b.keyed().context("a batch that does not read")? {
            let order = (time, log.writer.clone(), log.epoch, seq);
            let was = m.get(&k);
            if was.is_none_or(|(o, _)| *o <= order) {
                held -= was.map_or(0, |w| k.len() + w.1.len() + 96);
                held += k.len() + p.len() + 96;
                m.insert(k, (order, p.to_vec()));
            }
        }
    }
    let size: usize = m
        .iter()
        .map(|(k, (_, p))| 4 * (k.len() + p.len()) + 96)
        .sum();
    ensure!(
        size <= max,
        "the newest values are too large for Latest (about {size} bytes of answer, past a \
         frame's {max}): read the stream from a consumer"
    );
    Ok(m.into_iter().map(|(k, (o, p))| ((k, p), o)).unzip())
}

/// Whether the batch at `first..end` of one log is the one held there (`Done::Taken`), of the
/// records `recs` of that range; none if retention took what was.
pub fn same(recs: &[Rec], (first, end): (u64, u64), ident: u64) -> Option<bool> {
    let mut over = recs.iter().filter(|r| r.first < end && first < r.end());
    let r = over.next()?;
    Some((r.first, r.end(), r.ident) == (first, end, ident))
}

/// Each log's first batch accepted at or after `time_ms`, or its end.
pub fn at_time(recs: &[Rec], logs: &[Want], time_ms: u64) -> Vec<(String, u64, u64)> {
    let mut at = HashMap::<u32, u64>::new();
    for r in recs.iter().filter(|r| r.accept_ms >= time_ms) {
        let x = at.entry(r.lid).or_insert(r.first);
        *x = (*x).min(r.first);
    }
    let of = |l: &Want| at.get(&l.lid).copied().unwrap_or(l.to);
    logs.iter()
        .map(|l| (l.writer.to_string(), l.epoch, of(l)))
        .collect()
}

/// Per log, where retention took it to: its oldest record's start, or its end.
pub fn trimmed(recs: &[Rec], logs: &[Want]) -> Vec<(String, u64, u64, u64)> {
    let mut first = HashMap::<u32, u64>::new();
    for r in recs {
        let x = first.entry(r.lid).or_insert(r.first);
        *x = (*x).min(r.first);
    }
    let of = |l: &Want| {
        let f = first.get(&l.lid).copied().unwrap_or(l.to);
        if f <= l.from { 0 } else { f }
    };
    (logs.iter())
        .map(|l| (l.writer.to_string(), l.epoch, of(l), l.to))
        .collect()
}

#[cfg(test)]
mod model {
    use super::*;
    use crate::op::{self, Kind};
    use crate::seg::{self, SnapHead, apply};
    use crate::table::{Done, Table, model_table::*};
    use crate::wal::Wal;
    use proptest::prelude::*;
    use raft::eraftpb::{ConfState, Entry};

    proptest! {
        /// Why: a read by time stops at what one answer's JSON holds, by `said`: one that counts
        /// a byte for less than its escape makes an answer that no frame holds.
        #[test]
        fn what_an_event_takes_of_an_answer_is_what_its_json_takes(
            payload in prop::collection::vec(prop_oneof![any::<u8>(), 0..40u8, Just(b'"'), Just(b'\\')], 0..64),
        ) {
            let e = Event {
                stream: "s".into(), writer: "w".into(), epoch: 1, seq: 0, event_time_us: 0,
                payload: payload.into(),
            };
            let json = serde_json::to_string(&String::from_utf8_lossy(&e.payload)).unwrap();
            // (the string's, without its quotes)
            prop_assert_eq!(said(&e), 128 + e.stream.len() + e.writer.len() + json.len() - 2);
        }
    }

    /// A tiered stream's batches of two writers, in packs of some of them each (`bucket::packs`, as a pass
    /// puts them), indexed as a pass's op says: each with its first number, when it was accepted, its bytes.
    type Of = Vec<Vec<(u64, u64, Bytes)>>;

    fn cold_of(cuts: &[Vec<u64>; 2], gone: &[usize]) -> (Table, crate::bucket::Packs, Of) {
        use leader0_export::archive::{Entry as Ix, pack_index};
        use leader0_wire::proto::{Batch, LogId};
        let mut t = Table::new(1);
        let mut g = 1000u64.to_le_bytes().to_vec();
        let log = |w: usize| LogId {
            stream: "x/s".into(),
            writer: format!("w{w}"),
            epoch: 1,
        };
        let open = Batch::encode(&log(0), 0, &[(0, &b"open"[..])]).unwrap();
        op::put_opening(&mut g, Kind::Append, (false, true), 0, 1, &[&open]);
        apply(&mut t, 1, &g.into(), &mut |_, _| {}, |_, _, _, _| {}).unwrap();
        let (mut all, mut packs, mut index) = (vec![vec![], vec![]], HashMap::new(), vec![]);
        for (w, cuts) in cuts.iter().enumerate() {
            // (each writer's batches 1.., accepted 10 ms apart, cut into packs where `cuts` says)
            let n = cuts.iter().copied().max().unwrap_or(0) + 1;
            let mut due = vec![];
            for seq in 1..=n {
                let b = Batch::encode(&log(w), seq, &[(seq, &[w as u8; 40][..])]).unwrap();
                all[w].push((seq, seq * 10, b.clone()));
                due.push((b, seq * 10));
                if cuts.contains(&seq) || seq == n {
                    for (_, pack) in crate::bucket::packs(&due).unwrap() {
                        let name = format!("p{}", packs.len());
                        for (l, e) in pack_index(&pack, pack.len() as u64).unwrap() {
                            let Ix::Chunk {
                                from, to, off, len, ..
                            } = e
                            else {
                                panic!()
                            };
                            let ms = (from..to).map(|s| s * 10).max().unwrap();
                            let c = crate::table::Chunk {
                                writer: l.writer.into(),
                                epoch: 1,
                                from,
                                to,
                                ms,
                                pack: name.as_str().into(),
                                off,
                                len,
                            };
                            index.push(c);
                        }
                        packs.insert(name, Bytes::from(pack));
                    }
                    due.clear();
                }
            }
        }
        t.index.insert("x/s".into(), index);
        for n in gone {
            packs.remove(&format!("p{n}"));
        }
        let packs: crate::bucket::Packs = Arc::new(move |name: &str, off: u64, len: u64| {
            Ok(packs
                .get(name)
                .map(|p| p.slice(off as usize..(off + len) as usize)))
        });
        (t, packs, all)
    }

    proptest! {
        /// Why: a cursor read below what the disk has of a tiered stream is served from the archive's
        /// packs (`CellTier`'s cold read): the batches as they were taken, byte for byte, from where the
        /// cursor is, up to what the disk has of the log, and none accepted before the archive's floor
        /// (`floors_gate`, `start_at_remote`), the first writer's that has any first. A pack that is gone
        /// gives nothing, and the read goes on without it.
        #[test]
        fn a_cold_read_gives_what_the_packs_hold_below_the_disk_from_the_cursor_on(
            cuts in [prop::collection::vec(1..12u64, 0..4), prop::collection::vec(1..12u64, 0..4)],
            from in [prop::option::of(0..14u64), prop::option::of(0..14u64)],
            low in [prop::option::of(0..14u64), prop::option::of(0..14u64)],
            floor in prop_oneof![0..150u64, (0..15u64).prop_map(|n| n * 10)],
            gone in prop::collection::vec(0..8usize, 0..2),
            most in prop::option::of((any::<bool>(), 1..600usize)),
        ) {
            let (mut t, packs, all) = cold_of(&cuts, &gone);
            // (or at its edge: so many batches' bytes exactly, each of one length)
            let one = all.iter().flatten().next().map_or(1, |b| b.2.len());
            let most = most.map(|(edge, n)| if edge { one * (n % 8 + 1) } else { n });
            t.left.limits.push((1, crate::table::Limits {
                remote: [("x/*".to_string(), floor)].into(),
                ..Default::default()
            }));
            // (what the disk has: of each writer from `low` on)
            let got: Vec<(Bytes, u64)> = (0..2)
                .flat_map(|w| all[w].iter().filter(move |b| low[w].is_some_and(|l| b.0 >= l)).map(|b| (b.2.clone(), b.1)))
                .collect();
            let at = |w: &str, _| from[(w == "w1") as usize];
            let Some(cold) = Cold::of(&t, "x/s", at, &packs) else {
                // (none: no chunk past the cursor and the floor)
                for (w, from) in from.iter().enumerate() {
                    let past = t.index["x/s"].iter().any(|c| *c.writer == *format!("w{w}") && c.to > from.unwrap_or(0) && c.ms >= floor);
                    prop_assert!(!past);
                }
                return Ok(());
            };
            let served = cold.read(&got, most.unwrap_or(usize::MAX)).ok();
            // the reference: of each writer in turn, each chunk past the cursor and the floor in order, and of
            // the first that has any, the batches from the cursor to the disk's, not before the floor. A chunk
            // that is to be read and whose pack is gone: an error, and nothing skipped
            let mut want = Some(None);
            'all: for w in 0..2 {
                let mut of_w: Vec<_> = (t.index["x/s"].iter())
                    .filter(|c| *c.writer == *format!("w{w}") && c.to > from[w].unwrap_or(0) && c.ms >= floor)
                    .collect();
                of_w.sort_by_key(|c| c.from);
                let below = low[w].filter(|&l| all[w].iter().any(|b| b.0 >= l)).unwrap_or(u64::MAX);
                for c in of_w {
                    if c.from.max(from[w].unwrap_or(0)) >= below {
                        continue;
                    }
                    if gone.iter().any(|n| *c.pack == *format!("p{n}")) {
                        want = None;
                        break 'all;
                    }
                    let of: Vec<(Bytes, u64)> = (all[w].iter())
                        .filter(|b| (c.from..c.to).contains(&b.0) && b.0 >= from[w].unwrap_or(0))
                        .filter(|b| b.0 < below && b.1 >= floor)
                        .map(|b| (b.2.clone(), b.1))
                        .collect();
                    if !of.is_empty() {
                        // (the first batch, and those after it while the answer is no more than `most`)
                        let (mut bytes, most) = (0, most.unwrap_or(usize::MAX));
                        let n = (of.iter().position(|b| { bytes += b.0.len(); bytes > most }))
                            .map_or(of.len(), |n| n.max(1));
                        want = Some(Some(of[..n].to_vec()));
                        break 'all;
                    }
                }
            }
            prop_assert_eq!(served, want);
        }
    }

    /// Why: the answer's size was looked at once every key of the stream was in memory, and a stream may have
    /// gigabytes of them.
    #[test]
    fn the_newest_values_are_given_up_as_soon_as_they_are_too_many() {
        use leader0_wire::proto::{Batch, LogId};
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let segs = Segs::default();
        let dir = tempfile::tempdir().unwrap();
        let cfg = leader0_storage::Config::new(dir.path().join("log"));
        let mut wal = Wal::open(cfg, ConfState::default(), (0, 0)).unwrap();
        let mut t = Table::new(1);
        let mut recs = vec![];
        for i in 0..20u64 {
            // (one key again and again, then one after the other)
            let key = format!("{:0>100}", i.saturating_sub(9));
            let b = Batch::encode_keyed(&log, i, &[(i, key.as_bytes(), &[7; 1000][..])]).unwrap();
            let mut g = 1000u64.to_le_bytes().to_vec();
            op::put(&mut g, Kind::Append, 0, 0, &[&b]);
            let e = Entry {
                index: i + 1,
                term: 1,
                data: g.into(),
                ..Entry::default()
            };
            wal.write(std::slice::from_ref(&e), None, 0, false).unwrap();
            apply(
                &mut t,
                i + 1,
                &e.data,
                &mut |_, r| recs.push(*r),
                |_, _, _, _| {},
            )
            .unwrap();
        }
        let at = || Place {
            stream: "s",
            segs: &segs,
            store: &wal.store,
        };
        // (4 for each byte of its answer)
        let one = 4 * 1100 + 96;
        assert_eq!(latest(at(), &recs[..10], one).unwrap().0.len(), 1);
        assert_eq!(latest(at(), &recs, 11 * one).unwrap().0.len(), 11);
        assert!(latest(at(), &recs, 11 * one - 1).is_err());
        let e = latest(at(), &recs, 5000).unwrap_err().to_string();
        assert!(e.contains("too many keys"), "{e}");
    }

    /// Why: an entry may be stamped before the last (a guess that was ahead is over). A reader that
    /// asks for a time then gets more than it asked for, and misses nothing accepted since.
    #[test]
    fn a_time_that_steps_back_hides_nothing() {
        let rec = |(first, accept_ms)| Rec {
            lid: 0,
            count: 1,
            first,
            idx: first + 1,
            seen: first + 1,
            off: 0,
            len: 1,
            ident: 0,
            accept_ms,
            upto: 0,
            prev: (0, 0),
        };
        let recs: Vec<Rec> = [(0, 10), (1, 90), (2, 20), (3, 30)].map(rec).into();
        let logs = [Want {
            lid: 0,
            writer: "w".into(),
            epoch: 1,
            from: 0,
            to: 4,
            left: 4,
        }];
        let at = |ms| at_time(&recs, &logs, ms)[0].2;
        assert_eq!([5, 20, 30, 90, 91].map(at), [0, 1, 1, 1, 4]);
    }

    proptest! {
        /// Why: batch identity is `(stream, writer, epoch, first_seq)` and a byte-identical retry
        /// is a duplicate; any other overlap is a conflict, and a retry of what retention took is
        /// neither (`same` answers none). A `same` that called a partial or split overlap a
        /// duplicate would acknowledge a batch that is not what was stored. The reference takes
        /// the sequence numbers one by one.
        #[test]
        fn a_retry_is_a_duplicate_only_of_the_batch_it_repeats(
            held in prop::collection::vec((1u64..5, 0u64..3, 0u64..3, any::<bool>()), 0..6),
            pick in any::<prop::sample::Index>(),
            (first, len, ident, kind) in (0u64..30, 1u64..9, 0u64..3, 0u8..3),
            reversed in any::<bool>(),
        ) {
            // the stored batches (disjoint, as one writer log holds them), some taken by retention
            let (mut at, mut recs, mut all) = (0u64, vec![], vec![]);
            for (count, gap, ident, kept) in held {
                at += gap;
                all.push((at, at + count, ident));
                if kept {
                    recs.push(Rec {
                        lid: 0, count: count as u32, first: at, idx: 1, seen: 1, off: 0, len: 1,
                        ident, accept_ms: 0, upto: 0, prev: (0, 0),
                    });
                }
                at += count;
            }
            if reversed {
                recs.reverse();
            }
            // a retry: a repeat of a batch that was (or is) stored, its range with any bytes, or
            // any range
            let (first, end, ident) = match (kind, all.is_empty()) {
                (0, false) => all[pick.index(all.len())],
                (1, false) => {
                    let (first, end, _) = all[pick.index(all.len())];
                    (first, end, ident)
                }
                _ => (first, first + len, ident),
            };
            let want = if recs.iter().all(|r| r.end() <= first || end <= r.first) {
                None
            } else {
                Some(recs.iter().any(|r| (r.first, r.end(), r.ident) == (first, end, ident)))
            };
            prop_assert_eq!(same(&recs, (first, end), ident), want);
        }
    }

    /// Why: a record of the segment being filled may be of a log that went since: its writer began another
    /// epoch once retention had emptied it, or the stream had too many (`Stream::crowded`). A read passes over
    /// it, and reads the rest.
    #[test]
    fn a_record_of_a_log_that_went_is_passed_over() {
        let mut t = Table::new(1);
        let mut oldest = 0;
        let put = |w, epoch| Do::Append {
            s: 0,
            w,
            epoch,
            first: 0,
            n: 1,
            salt: 0,
        };
        for (i, d) in [put(0, 1), put(1, 1)].iter().enumerate() {
            let b = encode(d, |_| 0, i as u64 + 1, &mut oldest);
            apply(
                &mut t,
                i as u64 + 1,
                &b.into(),
                &mut |_, _| {},
                |_, _, _, _| {},
            )
            .unwrap();
        }
        let v = View::of(&t, STREAMS[0], |l| (0, l.next)).unwrap();
        assert_eq!(v.recs.len(), 2);
        // (as if it went: the record of it is in the segment still)
        let s = t.row(STREAMS[0]) as usize;
        t.streams[s].logs.retain(|l| *l.writer != *"w");
        let v = View::of(&t, STREAMS[0], |l| (0, l.next)).unwrap();
        assert_eq!(v.logs.len(), 1);
        assert_eq!(
            v.recs.iter().map(|r| r.lid).collect::<Vec<_>>(),
            [v.logs[0].lid]
        );
    }

    proptest! {
        #![proptest_config(ProptestConfig { cases: 128, ..Default::default() })]
        /// Why: a reader goes by its cursor alone. From any cursor it must get every batch of
        /// each log past it that readers see and retention left, whole, once and in sequence,
        /// wherever they are kept: in the log, or in the file of what its stream keeps. One that
        /// began before the last seal and drop gets all of it that is there still, with no hole
        /// (rule `log_then_old`).
        #[test]
        fn a_read_is_every_batch_past_its_cursor(
            steps in prop::collection::vec(step(), 1..80), from in 0u64..9, most in 1usize..600,
        ) {
            let dir = tempfile::tempdir().unwrap();
            let cfg = leader0_storage::Config { segment_size: 5 << 10, spares: 0, ..leader0_storage::Config::new(dir.path().join("log")) };
            let mut wal = Wal::open(cfg, ConfState::default(), (0, 0)).unwrap();
            let (segs, mut t) = (Segs::default(), Table::new(1));
            // every batch shown and not deleted since, by stream, log and place
            let mut shown = BTreeMap::<(u32, u32, u64), (Rec, Bytes)>::new();
            let (mut idx, mut oldest, mut cut_at) = (0, 0, 0);
            let mut before = begin(&t, from);
            for d in steps {
                if let Do::Cut = d {
                    if cut_at == idx { continue }
                    cut_at = idx;
                    let f = Arc::new(t.cut());
                    segs.sealing(f.clone());
                    let h = SnapHead { seg: f.seg, upto: idx, term: 1, ..SnapHead::default() };
                    if idx % 3 == 0 {
                        // (read while its index is not there yet)
                        check(&t, (true, begin(&t, from)), &segs, &wal, &shown)?;
                    }
                    segs.sealed(seg::seal(dir.path(), (&wal.store, &segs), &h, &|_| true).unwrap());
                    wal.drop_to(oldest).unwrap();
                    segs.drop_to(oldest).unwrap();
                    check(&t, (false, before), &segs, &wal, &shown)?;
                    check(&t, (true, begin(&t, from)), &segs, &wal, &shown)?;
                    before = begin(&t, from);
                    continue;
                }
                idx += 1;
                let len = |s: usize| t.get(STREAMS[s]).and_then(|s| s.own.as_ref()).map_or(0, |o| o.len);
                let b: Bytes = encode(&d, len, idx, &mut oldest).into();
                wal.write(&[Entry { index: idx, term: 1, data: b.clone(), ..Entry::default() }], None, 0, false).unwrap();
                let mut new = vec![];
                apply(&mut t, idx, &b, &mut |s, r| new.push((s, *r)), |t, o, _, done| {
                    if let (Kind::Delete, Done::Deleted(1..)) = (o.kind, done) {
                        let name = std::str::from_utf8(&b[o.at + 8..o.at + o.len]).unwrap();
                        let at = t.find(name).unwrap();
                        shown.retain(|k, _| k.0 != at);
                    }
                }).unwrap();
                for (s, r) in new {
                    let at = Place { stream: &t.streams[s as usize].name.clone(), segs: &segs, store: &wal.store };
                    let bytes = Batches::new(at).get(&r).unwrap().unwrap();
                    prop_assert_eq!(op::ident(&bytes), r.ident);
                    shown.insert((s, r.lid, r.first), (r, bytes));
                }
                check(&t, (true, begin(&t, from)), &segs, &wal, &shown)?;
                check_paged(&t, most, &segs, &wal)?;
            }
        }
    }

    /// Why: the file of what a stream keeps is made anew at each drop, and a reader may have one
    /// open that is of the drop before: it must look in the newer for what that lacks, or it takes
    /// for gone what is kept.
    #[test]
    fn a_reader_of_an_older_file_looks_in_the_newer() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = leader0_storage::Config {
            segment_size: 5 << 10,
            spares: 0,
            ..leader0_storage::Config::new(dir.path().join("log"))
        };
        let mut wal = Wal::open(cfg, ConfState::default(), (0, 0)).unwrap();
        let (segs, mut t) = (Segs::default(), Table::new(1));
        let store = wal.store.clone();
        let (mut idx, mut oldest) = (0, 0);
        let mut put = |wal: &mut Wal, t: &mut Table, d| {
            idx += 1;
            let b: Bytes = encode(&d, |_| 0, idx, &mut oldest).into();
            let e = Entry {
                index: idx,
                term: 1,
                data: b.clone(),
                ..Entry::default()
            };
            wal.write(&[e], None, 0, false).unwrap();
            apply(t, idx, &b, &mut |_, _| {}, |_, _, _, _| {}).unwrap();
            if let Do::Drop { .. } = d {
                let h = SnapHead {
                    seg: t.cut().seg,
                    upto: idx,
                    term: 1,
                    ..SnapHead::default()
                };
                segs.sealed(seg::seal(dir.path(), (&wal.store, &segs), &h, &|_| true).unwrap());
                wal.drop_to(t.left.oldest).unwrap();
                segs.drop_to(t.left.oldest).unwrap();
            }
        };
        let write = |s, first, n| Do::Append {
            s,
            w: 0,
            epoch: 1,
            first,
            n,
            salt: 0,
        };
        let gone = Do::Drop {
            archive: false,
            rest: true,
            back: 0,
            most: [Some(9999), Some(0)],
            ages: [999; 2],
            halved: 0,
        };
        put(&mut wal, &mut t, write(0, 0, 1));
        (0..8).for_each(|i| put(&mut wal, &mut t, write(1, i, 1)));
        put(&mut wal, &mut t, gone.clone());
        put(&mut wal, &mut t, write(0, 1, 1));
        let v = View::of(&t, "a", |l| (l.start, l.next)).unwrap();
        let (recs, _) = v.records(&segs).unwrap();
        let mut read = Batches::new(Place {
            stream: "a",
            segs: &segs,
            store: &store,
        });
        assert!(store.entry(recs[0].idx).unwrap().is_none());
        assert!(read.get(&recs[0]).unwrap().is_some());
        (8..16).for_each(|i| put(&mut wal, &mut t, write(1, i, 1)));
        put(&mut wal, &mut t, gone);
        assert!(store.entry(recs[1].idx).unwrap().is_none());
        assert!(read.get(&recs[1]).unwrap().is_some());
    }

    /// Why: a writer's batches may be in the log in another order than its own. Retention took the
    /// later one first, and a reader was led past it with nothing said (rule `by_shown`). And the one
    /// that stays has its bytes where the log has let go of them.
    #[test]
    fn a_batch_that_waited_is_kept_with_the_one_that_showed_it() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = leader0_storage::Config {
            segment_size: 5 << 10,
            spares: 0,
            ..leader0_storage::Config::new(dir.path().join("log"))
        };
        let mut wal = Wal::open(cfg, ConfState::default(), (0, 0)).unwrap();
        let (segs, mut t) = (Segs::default(), Table::new(1));
        let write = |s, first| Do::Append {
            s,
            w: 0,
            epoch: 1,
            first,
            n: 1,
            salt: 0,
        };
        let gone = |back| Do::Drop {
            back,
            most: [None; 2],
            ages: [99; 2],
            halved: 0,
            archive: false,
            rest: true,
        };
        let mut all = vec![write(0, 1)];
        all.extend((0..9).map(|i| write(1, i)));
        all.push(write(0, 0));
        all.extend((9..12).map(|i| write(1, i)));
        // (the entry of 0, which showed both, is 11)
        all.extend([gone(4), gone(0)]);
        let (mut oldest, mut got) = (0, vec![]);
        for (idx, d) in (1..).zip(&all) {
            let b: Bytes = encode(d, |_| 0, idx, &mut oldest).into();
            let e = Entry {
                index: idx,
                term: 1,
                data: b.clone(),
                ..Entry::default()
            };
            wal.write(&[e], None, 0, false).unwrap();
            apply(&mut t, idx, &b, &mut |_, _| {}, |_, _, _, _| {}).unwrap();
            if [5, 13, 15, 16].contains(&idx) {
                let h = SnapHead {
                    seg: t.cut().seg,
                    upto: idx,
                    term: 1,
                    ..SnapHead::default()
                };
                segs.sealed(seg::seal(dir.path(), (&wal.store, &segs), &h, &|_| true).unwrap());
                wal.drop_to(t.left.oldest).unwrap();
                segs.drop_to(t.left.oldest).unwrap();
            }
            if idx > 14 {
                let v = View::of(&t, "a", |l| (l.start, l.next)).unwrap();
                let recs = v.records(&segs).unwrap().0;
                let at = Place {
                    stream: "a",
                    segs: &segs,
                    store: &wal.store,
                };
                let there = batches(at, &recs, 1 << 20).unwrap().into_iter();
                let first = there.map(|(b, _)| Batch::parse(b).unwrap().id.first_seq);
                got.push(first.collect::<Vec<_>>());
                if idx == 15 {
                    assert!(
                        wal.store.entry(1).unwrap().is_none(),
                        "the log has it still"
                    );
                }
            }
        }
        assert_eq!(got, [vec![0, 1], vec![]]);
    }

    /// Why: nodes cut their segments where they like, and all of them must show the same. A batch
    /// whose leader's clock was behind was past an age before an older one was, and its writer
    /// began another log: the older one came back, on the nodes that had put both in their files.
    #[test]
    fn where_a_node_cuts_its_log_changes_nothing_that_it_shows() {
        let show = |cut: u64| {
            let dir = tempfile::tempdir().unwrap();
            let cfg = leader0_storage::Config::new(dir.path().join("log"));
            let mut wal = Wal::open(cfg, ConfState::default(), (0, 0)).unwrap();
            let (segs, mut t) = (Segs::default(), Table::new(1));
            let write = |s, w, epoch, first| Do::Append {
                s,
                w,
                epoch,
                first,
                n: 1,
                salt: 0,
            };
            let gone = |back, age| Do::Drop {
                archive: false,
                rest: true,
                back,
                most: [Some(9999); 2],
                ages: [age; 2],
                halved: 0,
            };
            let all = [
                write(1, 0, 1, 0),
                write(1, 0, 1, 1),
                write(1, 0, 1, 2),
                write(0, 1, 1, 0),
                write(0, 0, 1, 0), // (accepted before the one before it: `time`)
                gone(99, 0),
                write(0, 0, 2, 0),
                write(1, 0, 1, 3),
                gone(0, 12),
            ];
            let mut oldest = 0;
            for (idx, d) in (1..).zip(&all) {
                let b: Bytes = encode(d, |_| 0, idx, &mut oldest).into();
                let e = Entry {
                    index: idx,
                    term: 1,
                    data: b.clone(),
                    ..Entry::default()
                };
                wal.write(&[e], None, 0, false).unwrap();
                apply(&mut t, idx, &b, &mut |_, _| {}, |_, _, _, _| {}).unwrap();
                if idx == cut || idx == 9 {
                    let h = SnapHead {
                        seg: t.cut().seg,
                        upto: idx,
                        term: 1,
                        ..SnapHead::default()
                    };
                    segs.sealed(seg::seal(dir.path(), (&wal.store, &segs), &h, &|_| true).unwrap());
                    segs.drop_to(t.left.oldest).unwrap();
                }
            }
            let v = View::of(&t, "a", |l| (l.start, l.next)).unwrap();
            let recs = v.records(&segs).unwrap().0;
            recs.iter().map(|r| r.idx).collect::<Vec<_>>()
        };
        for cut in 4..9 {
            assert_eq!(show(cut), [4, 5, 7], "cut at {cut}");
        }
    }

    /// Why: a read that has all it wants is answered on the loop, with no look at the disk; one that went on
    /// back through every older segment would read files for nothing, and wait for a thread to.
    #[test]
    fn a_read_that_has_all_it_wants_goes_back_no_further() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = leader0_storage::Config::new(dir.path().join("log"));
        let mut wal = Wal::open(cfg, ConfState::default(), (0, 0)).unwrap();
        let (segs, mut t) = (Segs::default(), Table::new(1));
        let mut put = |t: &mut Table, first: u64| {
            let d = Do::Append {
                s: 0,
                w: 0,
                epoch: 1,
                first,
                n: 1,
                salt: 0,
            };
            let b: Bytes = encode(&d, |_| 0, first + 1, &mut 0).into();
            let e = Entry {
                index: first + 1,
                term: 1,
                data: b.clone(),
                ..Entry::default()
            };
            wal.write(&[e], None, 0, false).unwrap();
            apply(t, first + 1, &b, &mut |_, _| {}, |_, _, _, _| {}).unwrap();
        };
        (0..3).for_each(|first| put(&mut t, first));
        segs.sealing(Arc::new(t.cut()));
        put(&mut t, 3);
        // (the newest alone, which the segment being filled has)
        let v = View::of(&t, "a", |l| (l.next - 1, l.next)).unwrap();
        assert!(!v.on_disk());
        let (recs, _) = v.records(&segs).unwrap();
        assert_eq!(recs.iter().map(|r| r.first).collect::<Vec<_>>(), [3]);
        // (and one that wants an older one goes on to it)
        assert!(
            View::of(&t, "a", |l| (l.next - 2, l.next))
                .unwrap()
                .on_disk()
        );
    }

    /// Why: a segment's index is done while reads go through its records in memory. One that is in
    /// the middle of them goes on in the index: what it has, it must not take again, or an owner
    /// that replays its log has an event twice.
    #[test]
    fn a_segment_sealed_in_the_middle_of_a_read_is_read_once() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = leader0_storage::Config::new(dir.path().join("log"));
        let mut wal = Wal::open(cfg, ConfState::default(), (0, 0)).unwrap();
        let (segs, mut t) = (Segs::default(), Table::new(1));
        for first in 0..3 {
            let d = Do::Append {
                s: 0,
                w: 0,
                epoch: 1,
                first,
                n: 1,
                salt: 0,
            };
            let b: Bytes = encode(&d, |_| 0, first + 1, &mut 0).into();
            let e = Entry {
                index: first + 1,
                term: 1,
                data: b.clone(),
                ..Entry::default()
            };
            wal.write(&[e], None, 0, false).unwrap();
            apply(&mut t, first + 1, &b, &mut |_, _| {}, |_, _, _, _| {}).unwrap();
        }
        let f = Arc::new(t.cut());
        segs.sealing(f.clone());
        let mut v = View::of(&t, "a", |l| (0, l.next)).unwrap();
        v.step(&segs).unwrap();
        // (a stream may have tens of thousands of logs, and a view names each)
        let recs = v.recs.len() * size_of::<Rec>();
        let logs = v.logs.len() * size_of::<Want>() + v.logs[0].writer.len();
        assert!(recs > 0 && v.logs.len() == 1 && v.held() == recs + logs);
        let h = SnapHead {
            seg: f.seg,
            upto: 3,
            term: 1,
            ..SnapHead::default()
        };
        segs.sealed(seg::seal(dir.path(), (&wal.store, &segs), &h, &|_| true).unwrap());
        let (recs, _) = v.records(&segs).unwrap();
        assert_eq!(recs.iter().map(|r| r.first).collect::<Vec<_>>(), [0, 1, 2]);
    }

    /// A page of a view that keeps only what the page takes is the page of one that keeps all, and
    /// says as well whether there is more.
    fn check_paged(t: &Table, most: usize, segs: &Segs, wal: &Wal) -> Result<(), TestCaseError> {
        for n in STREAMS {
            // (each log whole: a page of what a cursor at its start reads)
            let range = |l: &crate::table::Log| (0, l.next);
            let (Some(all), Some(some)) = (View::of(t, n, range), View::paged(t, n, range, most))
            else {
                continue;
            };
            let at = Place {
                stream: n,
                segs,
                store: &wal.store,
            };
            let all = all.records(segs).unwrap().0;
            let (some, _, cut) = some.records_cut(segs).unwrap();
            let (whole, part) = (
                page(at, &all, most).unwrap(),
                page(at, &some, most).unwrap(),
            );
            prop_assert_eq!(&whole.0, &part.0, "{}", n);
            prop_assert_eq!(whole.1, part.1 && !cut, "{}", n);
            // (what it keeps is that page and the one past it at the most)
            let bytes: usize = some.iter().map(|r| r.len as usize).sum();
            let last = some.last().map_or(0, |r| r.len as usize);
            prop_assert!(bytes - last <= most, "{} keeps {} for {}", n, bytes, most);
            // one tallied as it is begun holds no record, and counts the same with the rest
            let mut v = View::of(t, n, range).unwrap();
            let had = v.tally();
            prop_assert_eq!(
                v.held(),
                View {
                    recs: VecDeque::new(),
                    ..v.clone()
                }
                .held()
            );
            prop_assert!(v.recs.is_empty());
            let rest = v.records(segs).unwrap().0;
            let rest = (
                rest.len() as u64,
                rest.iter().map(|r| r.len as u64).sum::<u64>(),
            );
            let whole = (
                all.len() as u64,
                all.iter().map(|r| r.len as u64).sum::<u64>(),
            );
            prop_assert_eq!((had.0 + rest.0, had.1 + rest.1), whole, "{}", n);
        }
        Ok(())
    }

    /// Reads of all the streams from `from` on, begun.
    fn begin(t: &Table, from: u64) -> Vec<View> {
        let of = |n: &&str| View::of(t, n, |l| (from, l.next));
        STREAMS.iter().filter_map(of).collect()
    }

    /// Their rest: each log's batches that are there by now, and maybe some before them that went
    /// since the read began (`now`: it began just now, and has none).
    fn check(
        t: &Table,
        (now, views): (bool, Vec<View>),
        segs: &Segs,
        wal: &Wal,
        shown: &BTreeMap<(u32, u32, u64), (Rec, Bytes)>,
    ) -> Result<(), TestCaseError> {
        for v in views {
            let row = t.find(&v.stream).unwrap();
            // (the newest that retention took: none before it is seen)
            let s = &t.streams[row as usize];
            let all = shown.range((row, 0, 0)..(row + 1, 0, 0)).map(|x| &x.1.0);
            let gone = all.filter(|r| !t.sees(s).has(r.born()));
            let gone = gone.map(|r| r.upto).max();
            let at = Place {
                stream: &v.stream.clone(),
                segs,
                store: &wal.store,
            };
            let (recs, logs) = v.records(segs).unwrap();
            let mut read = Batches::new(at);
            let (mut got, mut first) = (vec![], None);
            for r in &recs {
                match read.get(r).unwrap() {
                    Some(b) => {
                        first.get_or_insert((b.clone(), r.accept_ms));
                        got.push((b, r.accept_ms));
                    }
                    // (a page ends before one that went since: `page`)
                    None => got.clear(),
                }
            }
            for l in &logs {
                let all: Vec<_> = (shown.range((row, l.lid, 0)..=(row, l.lid, u64::MAX)))
                    .filter(|(_, (r, _))| r.end() > l.from && r.first < l.to)
                    .map(|(_, (r, b))| (Some(r.upto) > gone, b.clone()))
                    .collect();
                let mine: Vec<_> = got
                    .iter()
                    .filter(|(b, _)| {
                        let b = Batch::parse(b.clone()).unwrap();
                        (&*b.id.log.writer, b.id.log.epoch) == (&*l.writer, l.epoch)
                    })
                    .map(|(b, _)| b.clone())
                    .collect();
                if t.streams[row as usize].log(l.lid).is_none() {
                    continue; // (deleted since)
                }
                // (the log's last ones, always: what is gone of it is its beginning)
                let mut mine = mine.into_iter().peekable();
                let (mut more, mut began) = (0, false);
                for (left, b) in all {
                    let is = mine.next_if_eq(&b).is_some();
                    prop_assert!(is || !began, "{} {:?}: one within is gone", at.stream, l);
                    began |= is;
                    prop_assert!(is || !left, "{} {:?}: a hole", at.stream, l);
                    more += (is && !left) as usize;
                }
                prop_assert!(mine.next().is_none());
                prop_assert!(
                    !now || more == 0,
                    "{} {:?}: more than is left",
                    at.stream,
                    l
                );
            }
            // a page is a start of it, and never none of what there is
            let page = batches(at, &recs, 1).unwrap();
            prop_assert_eq!(page.first(), first.as_ref());
            // (and a read by time that is given a record twice has its events once, and counts
            // the room they take once)
            let twice = [&recs[..], &recs[..]].concat();
            for limit in [1, 3, usize::MAX] {
                let once = by_time(at, &recs, 0, limit).map_err(|e| format!("{e:#}"));
                let again = by_time(at, &twice, 0, limit).map_err(|e| format!("{e:#}"));
                prop_assert_eq!(again, once);
            }
        }
        Ok(())
    }

    /// Why: what a read lacks is retention's or damage, and a reader told of the wrong one takes a
    /// hole for all there is.
    #[test]
    fn a_page_ends_at_what_went_and_damage_is_no_end() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = leader0_storage::Config::new(dir.path().join("log"));
        let mut wal = Wal::open(cfg, ConfState::default(), (0, 0)).unwrap();
        let (segs, mut t) = (Segs::default(), Table::new(1));
        let mut fills = vec![];
        for first in 0..3 {
            let d = Do::Append {
                s: 0,
                w: 0,
                epoch: 1,
                first,
                n: 1,
                salt: 0,
            };
            let b: Bytes = encode(&d, |_| 0, first + 1, &mut 0).into();
            let e = Entry {
                index: first + 1,
                term: 1,
                data: b.clone(),
                ..Entry::default()
            };
            wal.write(&[e], None, 0, false).unwrap();
            apply(&mut t, first + 1, &b, &mut |_, _| {}, |_, _, _, _| {}).unwrap();
            if first < 2 {
                fills.push(Arc::new(t.cut()));
            }
        }
        // the second segment's index is there, and the first's is still being made
        let seal = |seg, upto| {
            let h = SnapHead {
                seg,
                upto,
                term: 1,
                ..SnapHead::default()
            };
            seg::seal(dir.path(), (&wal.store, &segs), &h, &|_| true).unwrap()
        };
        let one = seal(1, 1);
        segs.sealed(seal(2, 2));
        segs.sealing(fills[0].clone());
        let v = || View::of(&t, "a", |l| (0, l.next)).unwrap();
        let e = v().records(&segs).unwrap_err().to_string();
        assert!(e.contains("segment 1 has no index"), "{e}");
        segs.sealed(one);
        let (mut recs, _) = v().records(&segs).unwrap();
        // (an entry that went as the page was read)
        recs[1].idx = 77;
        let at = Place {
            stream: "a",
            segs: &segs,
            store: &wal.store,
        };
        let (got, all) = page(at, &recs, 1 << 20).unwrap();
        assert_eq!((got.len(), all), (1, false));
        // (and none before it: what is there still)
        let (got, all) = page(at, &recs[1..], 1 << 20).unwrap();
        assert_eq!((got.len(), all), (1, true));
    }

    /// Why: a disk may give other bytes than it was given, or an error in place of them. A peer
    /// has the batch either way.
    #[test]
    fn an_entry_that_the_disk_does_not_give_is_a_lost_copy() {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("log");
        let cfg = leader0_storage::Config {
            tail_cache_bytes: 0,
            ..leader0_storage::Config::new(log.clone())
        };
        let mut wal = Wal::open(cfg, ConfState::default(), (0, 0)).unwrap();
        let (segs, mut t) = (Segs::default(), Table::new(1));
        let d = Do::Append {
            s: 0,
            w: 0,
            epoch: 1,
            first: 0,
            n: 1,
            salt: 0,
        };
        let b: Bytes = encode(&d, |_| 0, 1, &mut 0).into();
        let e = Entry {
            index: 1,
            term: 1,
            data: b.clone(),
            ..Entry::default()
        };
        wal.write(&[e], None, 0, false).unwrap();
        apply(&mut t, 1, &b, &mut |_, _| {}, |_, _, _, _| {}).unwrap();
        for f in std::fs::read_dir(&log).unwrap() {
            let p = f.unwrap().path();
            if p.extension().is_some_and(|e| e == "log") {
                std::fs::File::options()
                    .write(true)
                    .open(p)
                    .unwrap()
                    .set_len(100)
                    .unwrap();
            }
        }
        let v = View::of(&t, "a", |l| (0, l.next)).unwrap();
        let (recs, _) = v.records(&segs).unwrap();
        let get = || {
            Batches::new(Place {
                stream: "a",
                segs: &segs,
                store: &wal.store,
            })
            .get(&recs[0])
        };
        assert!(get().unwrap_err().is::<Damaged>());
        let h = SnapHead {
            seg: 1,
            upto: 1,
            term: 1,
            ..SnapHead::default()
        };
        let sealed = seg::seal(dir.path(), (&wal.store, &segs), &h, &|_| true);
        assert!(sealed.err().unwrap().is::<Damaged>());
        // as a peer has it
        segs.mend_whole(1, b);
        assert_eq!(get().unwrap().map(|b| op::ident(&b)), Some(recs[0].ident));
    }
}
