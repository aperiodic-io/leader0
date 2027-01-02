//! What the one log comes to: the table of streams, a pure function of the entries applied, in
//! their order (`Decide` of crates/models/src/cell_log.rs; `Table` there). No clock, no
//! file, no node of its own: every node that applied the same entries holds the same rows, and
//! what an entry does is decided here, as it is applied, never where its request arrived.
//!
//! - rule `decide`: a batch's identity is checked against the rows (`Table::plain`, `Table::own`).
//! - rule `fence`: a delete's floor refuses the epochs below it (`Stream::floor`).
//! - rule `claim`, `in_turn`: an owner's batch is its stream's claim's, and the next (`Table::own`).
//! - rule `hold`: a batch past a gap of its writer log shows once the gap is filled (`Log::held`).
//! - rule `by_shown`: it is as old as that, for retention and for readers (`Rec::seen`; `Hole` of the models).
//! - rules `at_shown`, `forgets`: one that waits is not acknowledged (`Done::Waits`), so once it is due it
//!   is forgotten, and its writer sends it again (`Table::forget`).
//! - rules `refuses`, `held_too`, `for_good`, `by_epoch` (`CellGap`, cell_gap.rs): but for a gap that
//!   may be of what the cell lost when it was made again (`Left::again`): nothing past it is taken.
//! - rule `drop_by_log`: retention is an entry, and moves `Left::oldest`. What a stream keeps past it follows from
//!   its rows (`Sees`; `Keep` of the models).
//! - a tenant that is being moved takes no client's op where it is not served (`mv`), and what the edition
//!   refuses (`edition::State::refuses`) is not taken, though what is stored is still told.
use crate::edition::{Floor, No};
use crate::logs::Logs;
use crate::mv::{Mark, Marks, Why};
use crate::op::{Head, Kind, Op, u64_at};
use crate::reads::Reads;
use hashbrown::HashTable;
use leader0_wire::proto::{OWNER, WireCursor};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::hash::BuildHasher;
use std::ops::Bound::{Excluded, Unbounded};

/// The batches a writer log holds past its gap at most: one more is refused.
pub const HELD_MAX: usize = 1024;
/// The writer logs that a stream may have. (A position names 4,096 at most, and a reader of more waits for
/// retention to take some. An owned stream has one a claim, and is not held to it.)
pub const LOGS_MAX: usize = if cfg!(test) { 1000 } else { 10_000 };
/// Emptied logs are looked for no more often than this.
const LOOK_MS: u64 = if cfg!(test) { 5 } else { 10_000 };
/// But not a log that was written so lately: a stream that keeps few bytes lets go of a batch as others are
/// written, and its writer may still send it again, or the next.
const QUIET_MS: u64 = if cfg!(test) { 50 } else { 60_000 };
pub const NONE: u32 = u32::MAX;

/// Where a batch is, and what its index says of it. The bytes are the entry's (`idx`, from
/// `off` on), in the replicated log alone.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Rec {
    /// The writer log in its stream (`Log::lid`).
    pub lid: u32,
    pub count: u32,
    pub first: u64,
    /// The log entry that holds it.
    pub idx: u64,
    /// The one that showed it to readers, which retention takes it with: a later one, if it waited
    /// at a gap (`idx`, while it does).
    pub seen: u64,
    pub off: u32,
    pub len: u32,
    pub ident: u64,
    /// When `seen` was accepted.
    pub accept_ms: u64,
    /// The bytes of the stream's batches through this one (`Stream::bytes`), and so its place among
    /// them. (0, while it waits.)
    pub upto: u64,
    /// The stream's record before it: its segment (0: none), and its place there while that
    /// segment is in memory.
    pub prev: (u32, u32),
}

impl Rec {
    pub fn end(&self) -> u64 {
        self.first + self.count as u64
    }
    pub fn born(&self) -> Born {
        Born {
            idx: self.seen,
            upto: self.upto,
            accept_ms: self.accept_ms,
            first: self.first,
        }
    }
}

/// What retention goes by of a batch (`Rec`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Born {
    pub idx: u64,
    pub upto: u64,
    pub accept_ms: u64,
    pub first: u64,
}

/// A writer's log of one epoch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Log {
    pub lid: u32,
    pub writer: Box<str>,
    pub epoch: u64,
    /// Where it starts: 0, or where its owner took the stream over.
    pub start: u64,
    /// One past the last batch readers see.
    pub next: u64,
    /// The last batch shown (its first number, its identity, the entry that showed it): a retry of it
    /// is answered with no look at an index, till retention takes the entry.
    pub last: (u64, u64, u64),
    /// That one's.
    pub newest: Born,
    pub held: BTreeMap<u64, Rec>,
}

impl Log {
    /// Lets go of what waits and is due; how many. It never goes past the gap: a reader would miss what
    /// was in it.
    fn forget(&mut self, oldest: u64) -> usize {
        let had = self.held.len();
        self.held.retain(|_, r| r.idx >= oldest);
        had - self.held.len()
    }
    /// Whether readers see its batch `first`, which it took. None: it is forgotten.
    pub fn shows(&self, first: u64) -> Option<bool> {
        let shown = first < self.next;
        (shown || self.held.contains_key(&first)).then_some(shown)
    }
    pub fn high(&self) -> u64 {
        self.held
            .last_key_value()
            .map_or(self.next, |(_, r)| r.end())
    }
}

/// An owned stream's: its claim, and each owner's epoch with where it began.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Own {
    pub epoch: u64,
    pub runs: Vec<(u64, u64)>,
    pub len: u64,
    pub ckpt: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Stream {
    pub name: Box<str>,
    /// No batch of an epoch below it is taken, and none is held.
    pub floor: u64,
    /// The newest record of it: its segment (0: none), and its place there.
    pub tail: (u32, u32),
    pub next_lid: u32,
    pub logs: Logs,
    /// Some of its logs went once retention had emptied them (`crowded`): of a writer that has none, only a
    /// first batch is taken.
    pub forgot: bool,
    /// When they were last looked for.
    pub looked: u64,
    pub own: Option<Box<Own>>,
    /// Of all the batches it ever showed.
    pub bytes: u64,
    /// How far its batches are copied from another cell (`mv`).
    pub from: crate::mv::Upto,
    /// Kept whole: no age, limit or floor takes a batch of it, for each is stored as what it adds to those
    /// before it, and no part of the stream is of use without the rest (an extents class). Set once, by the
    /// append that opens the stream (`Op::whole`, which the node that took it says by its class), on every
    /// node alike, and a snapshot and the stream's deletion are all that end it: no node's config does.
    pub whole: bool,
    /// Tiered: the archive keeps its batches past the disk's age limit
    /// (`CellTier` in crates/models). Set as `whole` is, by the append that opens the stream (`Op::tier`),
    /// and ended only by the stream's deletion: no node's config does, the leader's neither.
    pub tier: bool,
}

impl Stream {
    /// It is as `row` makes it: nothing that was logged is in it.
    fn unmade(&self) -> bool {
        let n = (self.floor, self.bytes, self.next_lid);
        n == (0, 0, 0)
            && self.from == (0, 0)
            && self.tail == (0, 0)
            && self.logs.is_empty()
            && self.own.is_none()
            && !self.whole
    }

    pub fn log(&self, lid: u32) -> Option<&Log> {
        self.logs.numbered(lid)
    }
    pub fn log_of(&self, writer: &str, epoch: u64) -> Option<&Log> {
        self.logs.at(writer, epoch).map(|i| &self.logs[i])
    }
    fn takes(
        &mut self,
        (writer, epoch, start): (&str, u64, u64),
        sees: impl Fn(&Stream) -> Sees,
        archived: impl Fn(&Log) -> bool,
    ) -> usize {
        if let Some(i) = self.logs.at(writer, epoch) {
            return i;
        }
        // (a writer that starts again opens a log a time: those of its that retention emptied go, but for
        // what the archive has of a tiered one: `CellTier`)
        let sees = sees(self);
        self.logs.retain_of(writer, |l| {
            sees.has(l.newest) || !l.held.is_empty() || archived(l)
        });
        let l = self.fresh(writer, epoch, start);
        self.logs.push(l)
    }

    /// One more log is to be opened, and it has many: those that retention emptied go, whoever's they are. Else a
    /// stream whose writers each have a name of their own comes to the cap (`Limits::logs`), and has
    /// room never again. A writer that was only quiet is told that it is not known (`Refusal::Lost`), and goes
    /// on in a new epoch. An older epoch of a writer whose logs all went is not fenced any more: its first batch
    /// is a new log's. `crowded` is a tenth of the cap: past it the emptied logs are looked for.
    ///
    /// (Here, and not at a drop: a snapshot is made of the rows that entries name, `seg::seal`.)
    fn crowded(
        &mut self,
        (ms, cap): (u64, usize),
        sees: impl Fn(&Stream) -> Sees,
        archived: impl Fn(&Log) -> bool,
    ) {
        if self.logs.len() <= cap / 10 || ms.abs_diff(self.looked) < LOOK_MS {
            return;
        }
        self.looked = ms;
        let (sees, had) = (sees(self), self.logs.len());
        // (not one that waits at a gap: what it holds is forgotten once it is due, `Table::forget`, and then it goes
        // as others do. A stream full of such has room again by then)
        let quiet = |m: Born| ms.saturating_sub(sees.counted(m.idx, m.accept_ms)) >= QUIET_MS;
        self.logs.retain(|l| {
            sees.has(l.newest) || !l.held.is_empty() || !quiet(l.newest) || archived(l)
        });
        self.forgot |= self.logs.len() < had;
    }

    /// A log of no batch yet.
    pub fn fresh(&mut self, writer: &str, epoch: u64, start: u64) -> Log {
        self.next_lid += 1;
        Log {
            lid: self.next_lid - 1,
            writer: writer.into(),
            epoch,
            start,
            next: start,
            last: (u64::MAX, 0, 0),
            newest: Born::default(),
            held: BTreeMap::new(),
        }
    }
}

/// What an op came to, for the node that answers it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Done {
    /// Taken, at this sequence number, and readers see it.
    Stored(u64),
    /// Taken, and it waits at a gap: nobody reads it yet (`Log::shows`).
    Waits,
    /// The very batch taken last.
    Duplicate,
    /// Its range is taken: whether by the same batch, its index says.
    Taken,
    /// Refused, with nothing done.
    Refused(Refusal),
    /// The stream's floor after a delete (0: it held nothing).
    Deleted(u64),
    Committed,
    Claimed {
        len: u64,
        ckpt: Option<u64>,
    },
    /// A step of a tenant's move, and what the cell knows of it now.
    Moved(Result<Box<Mark>, Why>),
    /// What the edition said of its command.
    Ruled(Result<(), String>),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refusal {
    /// Of an epoch below the stream's floor (its number).
    Deleted(u64),
    /// Of an epoch below its writer's newest, or below the claim (its number).
    Fenced(u64),
    /// Past a gap that may be of what the cell lost (`Left::again`), from its number on.
    Lost(u64),
    /// It would open one log too many in its stream (`Limits::logs`).
    Logs,
    /// Too many batches past a gap.
    Far,
    /// An owner's batch that is not at the stream's end (its number).
    NotNext(u64),
    /// The stream has an owner and the batch none, or the other way round.
    Other,
    /// Its tenant is being moved, or was: it is asked again, and by then of the cell that has it.
    Moving,
    /// Its tenant is at its share of the log (`share::Shares`, by its number there).
    Share(u64),
    /// Not an op this version reads.
    Malformed,
    /// The edition does not take it (`edition::State::refuses`).
    Edition(No),
    /// Of a new reader group, where the tenant's hold as many positions as they may (`Table::full`).
    Groups { held: usize, max: u64 },
    /// Of a reader group, where those of the streams of one name hold as many bytes as they may (`Table::room`).
    Positions,
    /// An append that says its stream is kept whole, to a stream that holds batches and is not.
    Whole,
}

/// The records of the segment being filled, or of the one before it while its index is written.
#[derive(Debug, Default)]
pub struct Fill {
    pub seg: u32,
    /// The batches taken meanwhile, those that wait at a gap too.
    pub took: usize,
    pub recs: Vec<Rec>,
}

/// A chunk of a tiered stream's writer log in a pack of the archive (`bucket::Store::upload`): its batches
/// from `from` to `to` (their first numbers), the newest accepted at `ms`, `len` bytes at `off` in `pack`
/// (an object's name under the store's prefix).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Chunk {
    pub writer: Box<str>,
    pub epoch: u64,
    pub from: u64,
    pub to: u64,
    pub ms: u64,
    pub pack: Box<str>,
    pub off: u64,
    pub len: u64,
}

/// What each stream keeps, as a drop says it: by the stream's name, else by its longest class
/// (`a/*`). None: what the log has, and no more.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Limits {
    /// How often `Keep::most` is halved for what the log does not have any more.
    pub halved: u32,
    pub most: BTreeMap<String, Option<Keep>>,
    /// The cell has an archive: no batch that is not stored there yet (`Left::stored`) is past any limit
    /// (rule `stored_first`), but for what limits took before there was one: up to this entry. A
    /// drop says 0, and the table what was taken.
    #[serde(default, rename = "stored")]
    pub taken: Option<u64>,
    /// The most writer logs that a stream may have for a client's append to open one more, if fewer than
    /// `LOGS_MAX` (`max_writer_logs_per_stream`). The leader's config says it for the cell, as it does the rest: were
    /// each node to go by its own, two that differ would take different batches of the same log.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub logs: Option<u64>,
    /// Of each tiered stream, by its name or its longest class: no batch accepted before this time is in the
    /// archive any more (its `remote_retention_ms`; `CellTier`'s remote floor, which the leader's config
    /// says, as it does the rest). One it does not name is kept there for good.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub remote: BTreeMap<String, u64>,
}

/// The newest batches of a stream: this many bytes of them, in the log and past it, and none
/// accepted before `from_ms`. An owner's newest checkpoint, and what came after it, stays.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Keep {
    pub most: u64,
    pub from_ms: u64,
}

/// What `of` says of `name`: by its name, else its longest class (`a/*`).
fn by_class<'a, T>(of: &'a BTreeMap<String, T>, name: &str) -> Option<&'a T> {
    let class = |(k, _): &(&String, _)| k.strip_suffix('*').is_some_and(|k| name.starts_with(k));
    let class = || of.iter().filter(class).max_by_key(|(k, _)| k.len());
    of.get(name).or_else(|| Some(class()?.1))
}

impl Limits {
    fn of(&self, name: &str) -> Option<Keep> {
        *by_class(&self.most, name)?
    }

    /// The archive's floor of tiered stream `name`: the time before which none of its batches is kept.
    pub fn remote_of(&self, name: &str) -> u64 {
        by_class(&self.remote, name).copied().unwrap_or(0)
    }
    /// Whether no stream keeps more by these than by `was`.
    fn within(&self, was: &Limits) -> bool {
        let mut both = self.most.iter().zip(&was.most);
        self.most.len() == was.most.len()
            && self.halved >= was.halved
            && both.all(|((k, a), (l, b))| {
                let less = |(a, b): (Keep, Keep)| a.most <= b.most && a.from_ms >= b.from_ms;
                k == l && a.is_some() == b.is_some() && a.zip(*b).is_none_or(less)
            })
    }
}

/// By how much a time is before the last one's for that to have been wrong (rule `takes_back`): two
/// leaders' clocks differ by less.
const SLACK: u64 = 60_000;

/// What retention left.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Left {
    /// It took every entry below it, but for what streams keep.
    pub oldest: u64,
    /// An archive has every entry up to it.
    pub stored: u64,
    /// The newest epoch of a writer that may have been told that a batch is stored which this cell
    /// lost (0: it lost none): it was made again from a disk that was behind, and what such a
    /// writer lacks here it never sends again.
    pub again: u64,
    /// The last entry with anything of clients' or movers' in it: what an archive gets to in time
    /// though nothing follows, as the log's own entries it may not. The same on every node.
    pub written: u64,
    /// When the last entry was accepted: the latest that any leader's clock said, for the next one's
    /// may be behind. Nothing is then younger than what comes after it, and what is written next is
    /// never past an age already (rules `never_back`, `not_ahead`).
    pub ms: u64,
    /// Where a clock was far behind the last: an entry, and that nothing before it is of a later time
    /// (rule `takes_back`). Each is of a later time than the one before it.
    ///
    /// ponytail: none is ever let go of, and each read has a copy. They are 16 bytes for each time that a
    /// clock was wrong; behind an `Arc`, should a cell have tens of thousands.
    pub back: Vec<(u64, u64)>,
    /// The limits since the first drop, each with the entry from which on: a batch goes by the
    /// least of those since it was written, for what they took is gone (rule `raised_for_new`).
    pub limits: Vec<(u64, Limits)>,
}

impl Left {
    /// Entry `idx` is accepted, and its leader's clock said `ms`: the time it counts as of. (0: no clock
    /// said any, `core::form_alone`, which is no sign that the last was wrong: rule `no_time`.) `floor`:
    /// the edition's highest (`edition::State::floors`).
    fn stamp(&mut self, idx: u64, ms: u64, floor: u64) -> u64 {
        let ms = self.counts(ms, floor);
        if ms < self.ms {
            while self.back.pop_if(|b| b.1 >= ms).is_some() {}
            self.back.push((idx, ms));
        }
        self.ms = ms;
        ms
    }

    fn counts(&self, ms: u64, floor: u64) -> u64 {
        if ms == 0 || ms.saturating_add(SLACK) >= self.ms {
            return ms.max(self.ms);
        }
        // (but what is written is seen, whatever age was taken: rule `over_floor`)
        let took = self.limits.iter().flat_map(|l| l.1.most.values().flatten());
        ms.max(took.map(|k| k.from_ms).max().unwrap_or(0).max(floor))
    }

    /// The drop at entry `idx`.
    fn drop(&mut self, mut idx: u64, to: u64, mut l: Limits) {
        for k in l.most.values_mut().flatten() {
            k.from_ms = k.from_ms.min(self.ms);
        }
        for ms in l.remote.values_mut() {
            *ms = (*ms).min(self.ms);
        }
        // (what they took before there was an archive does not come back: rules `once`, `if_limited` of
        // `CellOwed`, cell_owed.rs)
        let was = self.limits.last().and_then(|l| l.1.taken);
        let limited = (self.limits.iter()).any(|l| l.1.most.values().any(Option::is_some));
        let before = if limited { idx - 1 } else { 0 };
        l.taken = l.taken.map(|_| was.unwrap_or(before));
        self.oldest = self.oldest.max(to);
        while let Some((from, _)) = self.limits.pop_if(|(_, was)| l.within(was)) {
            idx = from;
        }
        self.limits.push((idx, l));
    }

    /// There is an archive, as the last drop said.
    fn archived(&self) -> bool {
        self.limits.last().is_some_and(|l| l.1.taken.is_some())
    }

    /// The last entry that an age by the edition may have taken something of.
    fn aged_to(&self) -> u64 {
        if self.archived() {
            self.stored
        } else {
            u64::MAX
        }
    }

    /// The last entry that limits may have taken something of.
    pub fn limited_to(&self) -> u64 {
        let taken = self.limits.last().and_then(|l| l.1.taken);
        taken.map_or(u64::MAX, |t| t.max(self.stored))
    }

    /// `floor`: the stream's by the edition (`edition::State::floor`).
    fn sees(&self, s: &Stream, floor: Floor) -> Sees {
        let mut from_ms = 0;
        let of = |(from, l): &(u64, Limits)| {
            let k = l.of(&s.name);
            from_ms = from_ms.max(k.map_or(0, |k| k.from_ms));
            let past = |k: Keep| k.most.checked_shr(l.halved).unwrap_or(0);
            Most {
                from: *from,
                past: k.map_or(0, past),
                within: k.map_or(u64::MAX, |k| k.most),
            }
        };
        let mut most: Vec<_> = self.limits.iter().map(of).collect();
        for i in (1..most.len()).rev() {
            let (l, next) = (most[i - 1], most[i]);
            most[i - 1] = Most {
                from: l.from,
                past: l.past.min(next.past),
                within: l.within.min(next.within),
            };
        }
        Sees {
            whole: s.whole,
            oldest: self.oldest,
            limited_to: self.limited_to(),
            bytes: s.bytes,
            from_ms,
            aged_to: self.aged_to(),
            floor,
            ckpt: s.own.as_ref().and_then(|o| o.ckpt),
            most,
            back: self.back.clone(),
        }
    }

    /// The newest time that retention took a batch of stream `name` by.
    fn age_floor(&self, name: &str) -> u64 {
        let all = self.limits.iter().filter_map(|l| l.1.of(name));
        all.map(|k| k.from_ms).max().unwrap_or(0)
    }
}

/// Whether the index names a chunk of the log: its batches are the archive's, and its row stays (`CellTier`).
fn archived(index: &BTreeMap<Box<str>, Vec<Chunk>>, stream: &str, l: &Log) -> bool {
    let of = |c: &Chunk| *c.writer == *l.writer && c.epoch == l.epoch;
    index.get(stream).is_some_and(|c| c.iter().any(of))
}

/// What a stream keeps of the batches from an entry on.
#[derive(Clone, Copy, Debug)]
struct Most {
    from: u64,
    /// Bytes, past the log and in it.
    past: u64,
    within: u64,
}

/// Which batches of a stream readers see: of those that retention left the entries of, and of the
/// others, the newest, as many bytes as the stream has of each, that are not past their age.
///
/// All from one on, in the log's order, if a reader goes back from the newest and stops at the
/// first that it does not see: no batch is younger than one after it (`Left::ms`).
#[derive(Clone, Debug)]
pub struct Sees {
    /// `Stream::whole`.
    whole: bool,
    oldest: u64,
    /// `Left::limited_to`.
    limited_to: u64,
    pub bytes: u64,
    from_ms: u64,
    /// `Left::aged_to`.
    aged_to: u64,
    floor: Floor,
    ckpt: Option<u64>,
    most: Vec<Most>,
    back: Vec<(u64, u64)>,
}

impl Sees {
    /// As `Table::counted`.
    pub fn counted(&self, idx: u64, ms: u64) -> u64 {
        time(&self.back, idx, ms)
    }

    pub fn has(&self, m: Born) -> bool {
        // (no age, no limit, no floor of an edition: a part of such a stream is of no use without the rest)
        if self.whole {
            return m.idx > 0;
        }
        let pinned = self.ckpt.is_some_and(|c| m.first >= c);
        if !pinned && self.counted(m.idx, m.accept_ms) < past(self.floor, m.idx, self.aged_to) {
            return false;
        }
        if m.idx >= self.oldest && m.idx > self.limited_to {
            return true;
        }
        let since = self.most.iter().rfind(|l| l.from <= m.idx);
        let Some(l) = since.or(self.most.first()) else {
            return m.idx > 0 && m.idx >= self.oldest;
        };
        let most = match m.idx >= self.oldest {
            true => l.within,
            false => l.past,
        };
        // (entry 0: a log that has shown nothing yet)
        m.idx > 0
            && (pinned
                || (self.bytes - m.upto < most && self.counted(m.idx, m.accept_ms) >= self.from_ms))
    }
}

/// The time before which what entry `idx` has is not read (`Floor`).
fn past(floor: Floor, idx: u64, aged_to: u64) -> u64 {
    if idx > aged_to { floor.sure } else { floor.ms }
}

/// The time that entry `idx` counts as of, of which `ms` was said then (`Left::back`).
fn time(back: &[(u64, u64)], idx: u64, ms: u64) -> u64 {
    let since = back.iter().find(|b| b.0 > idx);
    since.map_or(ms, |b| b.1.min(ms))
}

/// A group's position: its generation, and where it reads each writer's log from.
// ponytail: not what its readers missed (leader0's `Position`), which the cell does not keep yet
pub type Kept = (u64, Reads);

/// A group's position, the entry that it was committed by, and when.
pub type At = (Kept, u64, u64);

/// The most bytes that the positions of the streams of one name (`name`) take, for one more to be added: some
/// 100,000 groups of one log. Those there are may grow to twice that, as the streams they read have more writers.
// Limitation: with as many, `make_clean` stops the loop for some 60 ms after a drop (130 ms were measured at twice
// this); the positions of a name would need an order by age for more
pub const MOST_HELD: usize = if cfg!(test) { 256 << 10 } else { 32 << 20 };

/// The memory that a position takes, near enough.
fn size((group, stream): &(String, String), ((_, reads), ..): &At) -> usize {
    256 + group.len() + stream.len() + reads.size()
}

/// The reader groups of the streams of one name that have positions, with how many each: those past their age
/// too, but for `clean`.
#[derive(Default)]
struct Groups {
    of: BTreeMap<String, [usize; 2]>,
    /// Those with some under `<name>/`, a tenant's: the second number. What it may have goes by them alone.
    tenants: usize,
    /// What those positions take (`size`).
    bytes: usize,
    /// None was past its age as of so many `Table::ages`, with that floor of the tenant, and so many deleted.
    clean: Option<(u64, Floor, usize)>,
}

/// What `stream`'s name begins with: its tenant, if it has one. All that a token's prefix reaches (`reaches` in
/// leader0-wire) is of one, unless the prefix is empty.
fn name(stream: &str) -> &str {
    stream.split(['/', '.']).next().unwrap_or(stream)
}

/// Whether `stream` is under `<name>/`, as a tenant's are.
fn tenants(stream: &str) -> bool {
    stream[name(stream).len()..].starts_with('/')
}

#[derive(Default)]
pub struct Table {
    /// Where the archive holds each tiered stream's batches (`Stream::tier`), by its name: what a cold
    /// read goes by, and what a sweep of the bucket keeps (`CellTier`'s `in_table`). Its ops say it
    /// (`indexed`), and it is in a snapshot.
    ///
    /// ponytail: a chunk for each of a stream's writers in each run, some hundred bytes, all in memory and
    /// in each snapshot; by pack, or on disk, if tiered streams are ever kept for long at a pass a second
    pub index: BTreeMap<Box<str>, Vec<Chunk>>,
    /// ponytail: one array, which is copied as it doubles: 28 ms at a million streams, on the thread
    /// that says the node is alive. In pages, once a cell is to have several millions.
    pub streams: Vec<Stream>,
    /// In parts (`part`): one that grows hashes all its names again, and the cell waits for it.
    by_name: Vec<HashTable<u32>>,
    /// The rows that are no stream's (`unname`): without a name.
    free: BTreeSet<u32>,
    /// Each with the entry it was committed by, and when. Those past their stream's age too, till
    /// `sweep`: none of these is said (`position`, `positions`).
    pub(crate) kept: BTreeMap<(String, String), At>,
    /// The reader groups that have some, by their streams' `name`.
    groups: BTreeMap<String, Groups>,
    /// How many entries were applied that some may be past their age since, but for the edition's: those
    /// raise a floor.
    ages: u64,
    /// Up to which of them `sweep` came.
    swept: Option<(String, String)>,
    pub left: Left,
    pub fill: Fill,
    /// Streams and logs with batches past a gap, for retention to look at.
    pub(crate) gapped: std::collections::BTreeSet<(u32, u32)>,
    pub marks: Marks,
    /// How many batches were forgotten at a gap since this node started.
    pub forgot: u64,
    /// The last of them: its stream and its log.
    pub stuck: (u32, u32),
    /// How often a stream was emptied since then: a read from before that may show what is deleted.
    pub gone: u64,
    pub edition: Box<dyn crate::edition::State>,
    /// The time that the newest batch of any stream counts as of, for the leader alone to go by (`Core::age`):
    /// after a start, of those that are not deleted.
    pub newest_ms: u64,
    pub batches: u64,
}

#[cfg(test)]
thread_local! {
    /// How many names were hashed on this thread: each is a wait for memory.
    static HASHED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// How many positions `make_clean` looked at.
    static LOOKED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn hash(name: &str) -> u64 {
    #[cfg(test)]
    HASHED.set(HASHED.get() + 1);
    rustc_hash::FxBuildHasher.hash_one(name)
}

/// The part of `by_name` that a hash is in, by bits that its tables make little use of.
fn part(hash: u64) -> usize {
    (hash >> 40) as u8 as usize
}

impl Table {
    pub fn new(seg: u32) -> Table {
        Table {
            fill: Fill {
                seg,
                ..Fill::default()
            },
            by_name: vec![HashTable::new(); 256],
            ..Table::default()
        }
    }

    pub fn find(&self, name: &str) -> Option<u32> {
        let same = |&i: &u32| *self.streams[i as usize].name == *name;
        let h = hash(name);
        self.by_name[part(h)].find(h, same).copied()
    }

    pub fn get(&self, name: &str) -> Option<&Stream> {
        self.find(name).map(|i| &self.streams[i as usize])
    }

    /// The streams there are, and those a feed waits for.
    pub fn named(&self) -> usize {
        self.streams.len() - self.free.len()
    }

    /// Row `at` is another stream's from now on, if there never was any of its own.
    pub fn unname(&mut self, at: u32) {
        if let Some(s) = self.streams.get_mut(at as usize)
            && !s.name.is_empty()
            && s.unmade()
        {
            let h = hash(&std::mem::take(&mut s.name));
            let row = self.by_name[part(h)].find_entry(h, |&i| i == at);
            row.expect("each has its name").remove();
            self.free.insert(at);
            // (the last ones go: what many connections asked for is not kept for good)
            while self.streams.last().is_some_and(|s| s.name.is_empty()) {
                self.streams.pop();
                self.free.remove(&(self.streams.len() as u32));
            }
            if self.streams.len() < self.streams.capacity() / 4 {
                self.streams.shrink_to(self.streams.len() * 2);
            }
        }
    }

    /// A row as it is, from a snapshot. (Which has it as the last entry about it left it: a drop
    /// since is about all of them.)
    pub fn put(&mut self, mut s: Stream) -> u32 {
        if !self.marks.imports(&s.name) {
            let oldest = self.left.oldest;
            s.logs.iter_mut().for_each(|l| _ = l.forget(oldest));
        }
        let i = self.free.pop_first().unwrap_or(self.streams.len() as u32);
        let (streams, h) = (&self.streams, hash(&s.name));
        self.by_name[part(h)].insert_unique(h, i, |&i| hash(&streams[i as usize].name));
        let gapped = s
            .logs
            .iter()
            .filter(|l| !l.held.is_empty())
            .map(|l| (i, l.lid));
        self.gapped.extend(gapped);
        let of = |b: Born| time(&self.left.back, b.idx, b.accept_ms);
        let ms = s.logs.iter().map(|l| of(l.newest)).max();
        self.newest_ms = self.newest_ms.max(ms.unwrap_or(0));
        match self.streams.get_mut(i as usize) {
            Some(row) => *row = s,
            None => self.streams.push(s),
        }
        i
    }

    /// The row of `name`, made if there is none.
    pub fn row(&mut self, name: &str) -> u32 {
        self.find(name).unwrap_or_else(|| {
            self.put(Stream {
                name: name.into(),
                floor: 0,
                tail: (0, 0),
                next_lid: 0,
                logs: Logs::default(),
                forgot: false,
                looked: 0,
                own: None,
                bytes: 0,
                from: (0, 0),
                whole: false,
                tier: false,
            })
        })
    }

    /// Whether the append of `batch` to its stream, which `says` opens it kept whole or not, may be taken, as
    /// rule `whole` has it: a stream that holds batches and is not whole takes none that says it is (what
    /// retention took of it may be what the events after it name), and a stream that is whole takes none with a
    /// dedup key, whoever sends it (a rewrite that left an event out would leave a hole in a chain). A retry of
    /// what the stream has is no more than that: what it says is not asked.
    fn admits_whole(&self, h: Head, says: bool, batch: &[u8]) -> Option<bool> {
        let s = self.get(h.stream);
        let (whole, empty) = s.map_or((false, true), |s| {
            (s.whole, s.logs.is_empty() && s.own.is_none())
        });
        if s.and_then(|s| s.log_of(h.writer, h.epoch))
            .is_some_and(|l| h.first < l.next)
        {
            return Some(false);
        }
        let opens = says && !whole && empty;
        if says && !whole && !opens {
            return None;
        }
        let keyed = || {
            let b = leader0_wire::proto::Batch::parse(bytes::Bytes::copy_from_slice(batch));
            b.is_ok_and(|b| !b.keys().all(|k| k.is_none_or(|k| k.is_empty())))
        };
        (!(whole || opens) || !keyed()).then_some(opens)
    }

    /// The logs that wait at a gap, each with its stream's row.
    pub fn gapped(&self) -> impl Iterator<Item = (u32, &Log)> {
        let log = |&(at, lid): &(u32, u32)| Some((at, self.streams[at as usize].log(lid)?));
        self.gapped.iter().filter_map(log)
    }

    /// How many logs wait at a gap since before `ms`.
    pub fn gaps(&self, ms: u64) -> usize {
        let waits = |(_, l): &(u32, &Log)| {
            (l.held.values()).any(|r| time(&self.left.back, r.idx, r.accept_ms) < ms)
        };
        self.gapped().filter(waits).count()
    }

    /// The most writer logs that a stream may have for a client's append to open one more (`Limits::logs`).
    pub fn most_logs(&self) -> usize {
        let said = self.left.limits.last().and_then(|l| l.1.logs);
        said.map_or(LOGS_MAX, |n| LOGS_MAX.min(n as usize))
    }

    pub fn sees(&self, s: &Stream) -> Sees {
        let mut sees = self.left.sees(s, self.edition.floor(&s.name));
        // (its owner's checkpoint is said last, by its row: till then any may be before it)
        if self.marks.imports(&s.name) {
            sees.ckpt = Some(0);
        }
        sees
    }

    /// Whether there is anything of it for a reader, or somebody is about to write it.
    pub fn holds(&self, s: &Stream) -> bool {
        let sees = self.sees(s);
        // (what waits at a gap has no age till it shows: rule `by_shown`)
        let any = |l: &Log| !l.held.is_empty() || sees.has(l.newest);
        // (and a tiered one whose batches the archive has: `CellTier`)
        let archived = s.tier && self.index.get(&s.name).is_some_and(|c| !c.is_empty());
        s.logs.iter().any(any) || s.logs.is_empty() && s.own.is_some() || archived
    }

    /// The time that entry `idx` counts as of, of which `ms` was said then.
    pub fn counted(&self, idx: u64, ms: u64) -> u64 {
        time(&self.left.back, idx, ms)
    }

    /// Whether all before a position is past its stream's age: a reader that comes back with it
    /// reads what one with none does. (Not so while the archive has yet to have what is before it.)
    fn expired(&self, (_, stream): &(String, String), p: &At) -> bool {
        let ms = self.counted(p.1, p.2);
        // (nor is one held that no commit can move any more: a deleted tenant's would stay for good)
        // (a tiered stream's goes by what the archive keeps, not the disk's age: `Limits::remote`)
        let remote = (self.get(stream).filter(|s| s.tier))
            .map(|_| self.left.limits.last().map_or(0, |l| l.1.remote_of(stream)));
        let aged = match remote {
            Some(floor) => ms < floor,
            None => p.1 <= self.left.limited_to() && ms < self.left.age_floor(stream),
        };
        self.edition.gone(stream)
            || ms < past(self.edition.floor(stream), p.1, self.left.aged_to())
            || aged
    }

    pub fn position(&self, key: &(String, String)) -> Option<&At> {
        self.kept.get(key).filter(|p| !self.expired(key, p))
    }

    /// Those after `from`, by group and stream.
    pub fn positions(
        &self,
        from: Option<&(String, String)>,
    ) -> impl Iterator<Item = (&(String, String), &At)> {
        let from = from.map_or(Unbounded, Excluded);
        let all = self.kept.range::<(String, String), _>((from, Unbounded));
        all.filter(|(k, p)| !self.expired(k, p))
    }

    /// As from a snapshot.
    pub fn commits(&mut self, all: Vec<((String, String), At)>) {
        (self.kept, self.groups) = Default::default();
        all.into_iter().for_each(|(k, p)| self.put_position(k, p));
    }

    pub(crate) fn put_position(&mut self, key: (String, String), p: At) {
        self.take_position(&key);
        let g = self.groups.entry(name(&key.1).into()).or_default();
        let n = g.of.entry(key.0.clone()).or_default();
        n[0] += 1;
        if tenants(&key.1) {
            n[1] += 1;
            g.tenants += (n[1] == 1) as usize;
        }
        g.bytes += size(&key, &p);
        self.kept.insert(key, p);
    }

    fn take_position(&mut self, key: &(String, String)) -> Option<At> {
        let was = self.kept.remove(key)?;
        let t = name(&key.1);
        if let Some(g) = self.groups.get_mut(t)
            && let Some(n) = g.of.get_mut(&key.0)
        {
            g.bytes -= size(key, &was);
            n[0] -= 1;
            if tenants(&key.1) {
                n[1] -= 1;
                g.tenants -= (n[1] == 0) as usize;
            }
            if n[0] == 0 {
                g.of.remove(&key.0);
            }
            if g.of.is_empty() {
                self.groups.remove(t);
            }
        }
        Some(was)
    }

    /// Those of the streams that `gone` says are no more.
    pub(crate) fn drop_positions(&mut self, gone: impl Fn(&str) -> bool) {
        let gone = self.kept.keys().filter(|(_, s)| gone(s));
        for k in gone.cloned().collect::<Vec<_>>() {
            self.take_position(&k);
        }
    }

    /// Why `group` may not commit a position of `stream`: it has none of the tenant's streams, and as many
    /// others have as may (rules `holders`, `live` of `CellGroups`, crates/models). Asked as the
    /// commit is applied alone: a node that is behind would refuse a group that holds one.
    fn full(&mut self, group: &str, stream: &str) -> Option<Refusal> {
        let max = self.edition.groups_max(stream)?;
        self.make_clean(stream);
        let g = self.groups.get(name(stream));
        let held = g.map_or(0, |g| g.tenants);
        let holds = g.is_some_and(|g| g.of.get(group).is_some_and(|n| n[1] > 0));
        (!holds && held as u64 >= max).then_some(Refusal::Groups { held, max })
    }

    /// Why `key`'s position, `there` or not, may not take `more` bytes: the positions of its streams' `name`
    /// take as much as they may. Rules `at_apply`, `holders`, `live` and `there` of `CellGroups`: what is past its
    /// age is let go of only as there would be no room, and each node says the same, whatever it let go of before.
    fn room(&mut self, key: &(String, String), there: bool, more: usize) -> Option<Refusal> {
        let most = if there { 2 * MOST_HELD } else { MOST_HELD };
        let full = |t: &Self| t.groups.get(name(&key.1)).map_or(0, |g| g.bytes) + more > most;
        if more > 0 && full(self) {
            self.make_clean(&key.1);
            return full(self).then_some(Refusal::Positions);
        }
        None
    }

    /// Lets go of what is past its age of the streams of `stream`'s name, if anything may be since it last did
    /// (rule `again`): at each commit, it would be a way to stop the cell.
    fn make_clean(&mut self, stream: &str) {
        let t = name(stream);
        let Some(g) = self.groups.get(t) else {
            return;
        };
        // (of streams of this name, only a tenant's have a floor of the edition's. Any may be a deleted tenant's:
        // the router's, `_route/<tenant>/...`)
        let floor = self.edition.floor(&format!("{t}/"));
        let now = Some((self.ages, floor, self.edition.goes()));
        if g.clean == now {
            return;
        }
        let mut old = vec![];
        for group in g.of.keys() {
            // (`t` itself, and all from `t.` to the last of `t/`: the one follows the other)
            let of = |s: String| (group.clone(), s);
            let one = self.kept.get_key_value(&of(t.into()));
            let all = one
                .into_iter()
                .chain(self.kept.range(of(format!("{t}."))..of(format!("{t}0"))));
            #[cfg(test)]
            let all = all.inspect(|_| LOOKED.set(LOOKED.get() + 1));
            old.extend(all.filter(|(k, p)| self.expired(k, p)).map(|x| x.0.clone()));
        }
        for k in old {
            self.take_position(&k);
        }
        if let Some(g) = self.groups.get_mut(t) {
            g.clean = now;
        }
    }

    /// Lets go of the positions past their age among the next `rows`: a drop is one entry, and to
    /// go through all of them then would stop the cell. Nothing that is said changes.
    pub fn sweep(&mut self, rows: usize) {
        let from = self.swept.as_ref().map_or(Unbounded, Excluded);
        let mut piece = self.kept.range::<(String, String), _>((from, Unbounded));
        let (mut last, mut old) = (None, vec![]);
        for (k, p) in piece.by_ref().take(rows) {
            last = Some(k);
            if self.expired(k, p) {
                old.push(k.clone());
            }
        }
        self.swept = last.filter(|_| piece.next().is_some()).cloned();
        for k in old {
            self.take_position(&k);
        }
    }

    /// The segment being filled is over (`Fill`): the next record is the next segment's.
    pub fn cut(&mut self) -> Fill {
        let seg = self.fill.seg + 1;
        std::mem::replace(
            &mut self.fill,
            Fill {
                seg,
                ..Fill::default()
            },
        )
    }

    /// The time that the next entry is to count as of, if its leader's clock says `ms`.
    pub fn counts(&self, ms: u64) -> u64 {
        self.left.counts(ms, self.edition.floors())
    }

    /// `Left::stamp`.
    pub fn stamp(&mut self, idx: u64, ms: u64) -> u64 {
        let ms = self.left.stamp(idx, ms, self.edition.floors());
        // (what is written so far counts as of no later time)
        self.newest_ms = self.newest_ms.min(ms);
        ms
    }

    /// Applies op `op` of entry `idx`, whose bytes are `b`. `ident`: of its batch, if it has one.
    /// `show`: each batch readers see from now on, in its log's order.
    pub fn apply(
        &mut self,
        (idx, accept_ms): (u64, u64),
        b: &[u8],
        op: &Op,
        ident: u64,
        show: &mut dyn FnMut(u32, &Rec),
    ) -> Done {
        let body = &b[op.at..op.at + op.len];
        let bad = Done::Refused(Refusal::Malformed);
        let accept_ms = self.stamp(idx, accept_ms);
        // (what a client sends makes no position older: rule `over_floor` of `CellAges`)
        self.ages += matches!(
            op.kind,
            Kind::Drop | Kind::Move | Kind::Stored | Kind::Indexed
        ) as u64;
        let (skip, name) = match op.kind {
            Kind::Own => (9, None),
            _ => (0, body.get(8..).and_then(|n| std::str::from_utf8(n).ok())),
        };
        let cell = op.is_cell_s();
        let no = |t: &Self, stream| t.edition.refuses(stream, op.kind, cell);
        match op.kind {
            Kind::Append | Kind::Own => {
                let Some(h) = body.get(skip..).and_then(Head::of) else {
                    return bad;
                };
                if !self.marks.writes(h.stream) {
                    return Done::Refused(Refusal::Moving);
                }
                let no = no(self, h.stream);
                // (nothing is stored of it, and it gets no row)
                if let Some(no) = no.filter(|_| self.find(h.stream).is_none()) {
                    return Done::Refused(Refusal::Edition(no));
                }
                let rec = Rec {
                    lid: 0,
                    count: h.count,
                    first: h.first,
                    idx,
                    seen: idx,
                    off: (op.at + skip) as u32,
                    len: (op.len - skip) as u32,
                    ident,
                    accept_ms,
                    upto: 0,
                    prev: (0, 0),
                };
                // (each batch the log takes, as it shows it, on every node alike: one that waited at a
                // gap with the one that fills it, a retry never: `State::stored`)
                let (mut events, mut bytes) = (0u64, 0u64);
                let show = &mut |at: u32, r: &Rec| {
                    (events, bytes) = (events + r.count as u64, bytes + r.len as u64);
                    show(at, r)
                };
                // (it is whole once the batch that opens it is taken, not when it is refused for another reason)
                let mut opens = false;
                if op.kind == Kind::Append
                    && (op.whole || self.get(h.stream).is_some_and(|s| s.whole))
                {
                    match self.admits_whole(h, op.whole, &body[skip..]) {
                        Some(o) => opens = o,
                        None => return Done::Refused(Refusal::Whole),
                    }
                }
                let done = match op.kind {
                    Kind::Append => {
                        // (what the cell writes itself is owed: it would be written again for ever)
                        let most = if cell { LOGS_MAX } else { self.most_logs() };
                        // (none of whose logs went with retention, `Stream::crowded`: such a one holds its
                        // history still)
                        let empty = (self.get(h.stream))
                            .is_none_or(|s| s.logs.is_empty() && s.own.is_none() && !s.forgot);
                        let done = self.plain(h, rec, no, most, show);
                        let taken = matches!(done, Done::Stored(_) | Done::Waits);
                        if taken && (opens || empty) {
                            let at = self.row(h.stream);
                            let s = &mut self.streams[at as usize];
                            s.whole |= opens;
                            // (the append that opens it says whether it is tiered: `Stream::tier`)
                            if empty {
                                s.tier = op.tier;
                            }
                        }
                        match done {
                            Done::Stored(_) | Done::Waits | Done::Duplicate if cell => {
                                self.edition.wrote(h.stream, h.first, &body[skip..]);
                            }
                            Done::Taken if cell => {
                                let l = self.get(h.stream);
                                let l = l.and_then(|s| s.log_of(h.writer, h.epoch));
                                let next = l.map_or(0, Log::high);
                                self.edition.taken(h.stream, h.first, next);
                            }
                            _ => {}
                        }
                        done
                    }
                    _ => {
                        let how = (u64_at(body, 0).unwrap_or(0), body[8] != 0);
                        self.own(h, rec, how, no, show)
                    }
                };
                if events > 0 && !cell {
                    self.edition.stored(h.stream, events, bytes, accept_ms);
                }
                done
            }
            Kind::Delete | Kind::Claim => match (u64_at(body, 0), name) {
                (_, Some(name)) if !self.marks.writes(name) => Done::Refused(Refusal::Moving),
                (Some(n), Some(name)) => match (no(self, name), op.kind) {
                    (Some(no), _) => Done::Refused(Refusal::Edition(no)),
                    (_, Kind::Delete) => self.delete(name, n),
                    _ => self.claim(name, n),
                },
                _ => bad,
            },
            Kind::Commit => match serde_json::from_slice::<(String, String, u64, WireCursor)>(body)
            {
                Ok((_, stream, ..)) if !self.marks.writes(&stream) => {
                    Done::Refused(Refusal::Moving)
                }
                Ok((group, stream, generation, cursor)) => match no(self, &stream) {
                    Some(no) => Done::Refused(Refusal::Edition(no)),
                    None => self.commit((group, stream), (generation, cursor), (idx, accept_ms)),
                },
                Err(_) => bad,
            },
            Kind::Drop => match serde_json::from_slice(body) {
                Ok((to, limits)) => {
                    let (was, had) = (self.left.oldest, self.left.archived());
                    self.left.drop(idx, to, limits);
                    if self.left.archived() && !had {
                        self.edition.archived();
                    }
                    if self.left.oldest > was {
                        self.forget();
                    }
                    self.unindex();
                    Done::Committed
                }
                Err(_) => bad,
            },
            Kind::Move => match serde_json::from_slice(body) {
                Ok(m) => self.moved(m, idx),
                Err(_) => Done::Moved(Err(Why::Malformed)),
            },
            Kind::Import => self.import(b, op, idx),
            // (one of a run that began past what is stored leaves a hole)
            Kind::Stored => match (u64_at(body, 0), u64_at(body, 8)) {
                (Some(first), Some(last)) if first <= self.left.stored + 1 && last < idx => {
                    self.left.stored = self.left.stored.max(last);
                    Done::Committed
                }
                _ => bad,
            },
            Kind::Indexed => {
                let chunks = body
                    .get(16..)
                    .map(serde_json::from_slice::<Vec<(Box<str>, Chunk)>>);
                match (u64_at(body, 0), u64_at(body, 8), chunks) {
                    (Some(first), Some(last), Some(Ok(chunks)))
                        if first <= self.left.stored + 1 && last < idx =>
                    {
                        if last > self.left.stored {
                            self.indexed(chunks);
                        }
                        self.left.stored = self.left.stored.max(last);
                        Done::Committed
                    }
                    _ => bad,
                }
            }
            Kind::Full => Done::Refused(Refusal::Share(u64_at(body, 0).unwrap_or(0))),
            Kind::Again => match u64_at(body, 0) {
                Some(epoch) => {
                    self.left.again = self.left.again.max(epoch);
                    Done::Committed
                }
                None => bad,
            },
            // (`seg::apply` has the edition do it)
            Kind::Command | Kind::Recorded => bad,
        }
    }

    /// Forgets what waits at a gap and is due: its bytes are to go, and nobody was told that it is stored,
    /// so its writer sends it again (rule `forgets`). Not in a stream that is copied here: its row says
    /// what still waits (`rows`), and what is due goes as it opens.
    // Limitation: a drop looks at every log that waits at a gap, with the loop stopped; kept by
    // their oldest entry if there are ever a great many
    pub(crate) fn forget(&mut self) {
        let (streams, oldest) = (&mut self.streams, self.left.oldest);
        self.gapped.retain(|&(at, lid)| {
            let s = &mut streams[at as usize];
            if self.marks.imports(&s.name) {
                return true;
            }
            let i = s.logs.binary_search_by_key(&lid, |l| l.lid);
            i.is_ok_and(|i| {
                let n = s.logs[i].forget(oldest) as u64;
                self.forgot += n;
                if n > 0 {
                    self.stuck = (at, lid);
                }
                !s.logs[i].held.is_empty()
            })
        });
    }

    fn plain(
        &mut self,
        h: Head,
        rec: Rec,
        no: Option<No>,
        most: usize,
        show: &mut dyn FnMut(u32, &Rec),
    ) -> Done {
        let at = self.row(h.stream);
        let s = &mut self.streams[at as usize];
        let refused = |r| Done::Refused(r);
        if h.epoch < s.floor {
            return refused(Refusal::Deleted(s.floor));
        }
        if s.own.is_some() || h.writer == OWNER {
            return refused(Refusal::Other);
        }
        match s.logs.newest(h.writer) {
            Some(e) if h.epoch < e => return refused(Refusal::Fenced(e)),
            Some(e) if h.epoch == e => {}
            _ => s.crowded(
                (self.left.ms, most),
                |s| self.left.sees(s, self.edition.floor(&s.name)),
                |l| archived(&self.index, h.stream, l),
            ),
        }
        let next = s.log_of(h.writer, h.epoch).map_or(0, |l| l.next);
        if h.epoch <= self.left.again && h.first > next {
            return refused(Refusal::Lost(next));
        }
        if let Some(l) = s.log_of(h.writer, h.epoch) {
            if l.last.2 >= self.left.oldest && (l.last.0, l.last.1) == (h.first, rec.ident) {
                return Done::Duplicate;
            }
            let after = l.held.range(..h.end()).next_back();
            if h.first < l.next || after.is_some_and(|(_, r)| r.end() > h.first) {
                return Done::Taken;
            }
            if h.first > l.next && l.held.len() >= HELD_MAX {
                return refused(Refusal::Far);
            }
        } else if h.first > 0 && s.forgot {
            return refused(Refusal::Lost(0));
        } else if s.logs.len() >= most {
            return refused(Refusal::Logs);
        }
        if let Some(no) = no {
            return refused(Refusal::Edition(no));
        }
        let sees = |s: &Stream| self.left.sees(s, self.edition.floor(&s.name));
        let l = s.takes((h.writer, h.epoch, 0), sees, |l| {
            archived(&self.index, h.stream, l)
        });
        self.take(at, l, rec, show);
        match h.first < self.streams[at as usize].logs[l].next {
            true => Done::Stored(h.first),
            false => Done::Waits,
        }
    }

    /// What is said of batch `b` if it is stored already, a retry: the newest of its writer log, or, of a stream
    /// with no owner, one at a place before (`Taken`: whether that is the same is looked up).
    pub fn retried(&self, kind: Kind, b: &bytes::Bytes) -> Option<Done> {
        let h = Head::of(b)?;
        let s = self.get(h.stream)?;
        let (l, done) = match kind {
            Kind::Append => (s.log_of(h.writer, h.epoch)?, Done::Duplicate),
            Kind::Own if s.own.as_ref()?.epoch == h.epoch => {
                (s.log_of(OWNER, h.epoch)?, Done::Stored(h.first))
            }
            _ => return None,
        };
        let there =
            l.last.2 >= self.left.oldest && (l.last.0, l.last.1) == (h.first, crate::op::ident(b));
        let before = kind == Kind::Append && h.first < l.next;
        there.then_some(done).or(before.then_some(Done::Taken))
    }

    fn own(
        &mut self,
        h: Head,
        rec: Rec,
        (expect, ckpt): (u64, bool),
        no: Option<No>,
        show: &mut dyn FnMut(u32, &Rec),
    ) -> Done {
        let at = self.row(h.stream);
        let s = &mut self.streams[at as usize];
        let refused = |r| Done::Refused(r);
        if h.epoch < s.floor {
            return refused(Refusal::Deleted(s.floor));
        }
        let Some(own) = s.own.as_deref_mut().filter(|o| h.epoch <= o.epoch) else {
            // (never claimed, or a claim of no entry before this one)
            return refused(Refusal::Fenced(0));
        };
        if h.epoch < own.epoch {
            return refused(Refusal::Fenced(own.epoch));
        }
        // (sent again after its leader died: the very batch is stored already)
        let l = s.logs.at(OWNER, h.epoch).map(|i| &s.logs[i]);
        if l.is_some_and(|l| (l.last.0, l.last.1) == (h.first, rec.ident)) {
            return Done::Stored(h.first);
        }
        if let Some(no) = no {
            return refused(Refusal::Edition(no));
        }
        if h.first != own.len || (expect != u64::MAX && expect != own.len) {
            return refused(Refusal::NotNext(own.len));
        }
        own.len = h.end();
        if ckpt {
            own.ckpt = Some(h.first);
        }
        let sees = |s: &Stream| self.left.sees(s, self.edition.floor(&s.name));
        // (an owned stream is never tiered: `streams.{k}.owned`)
        let l = s.takes((OWNER, h.epoch, h.first), sees, |_| false);
        self.take(at, l, rec, show);
        Done::Stored(h.first)
    }

    /// Puts `rec` of log `l` of stream `at` after the stream's others: readers see it, or will once
    /// a move's target opens.
    pub(crate) fn record(&mut self, at: u32, l: usize, rec: Rec) -> Rec {
        let s = &mut self.streams[at as usize];
        s.bytes += rec.len as u64;
        let l = &mut s.logs[l];
        let rec = Rec {
            lid: l.lid,
            upto: s.bytes,
            prev: s.tail,
            ..rec
        };
        s.tail = (self.fill.seg, self.fill.recs.len() as u32);
        self.fill.recs.push(rec);
        l.newest = rec.born();
        self.newest_ms = self.newest_ms.max(rec.accept_ms);
        rec
    }

    /// A batch that waits at a gap of log `l` of stream `at`.
    pub(crate) fn hold(&mut self, at: u32, l: usize, rec: Rec) {
        let l = &mut self.streams[at as usize].logs[l];
        l.held.insert(rec.first, Rec { lid: l.lid, ..rec });
        self.gapped.insert((at, l.lid));
    }

    pub(crate) fn count(&mut self) {
        self.fill.took += 1;
        self.batches += 1;
    }

    /// Log `l` of stream `at` has `rec`: it, and what waited for it, shows.
    fn take(&mut self, at: u32, l: usize, rec: Rec, show: &mut dyn FnMut(u32, &Rec)) {
        self.count();
        if rec.first != self.streams[at as usize].logs[l].next {
            return self.hold(at, l, rec);
        }
        let (seen, accept_ms) = (rec.seen, rec.accept_ms);
        let mut next = Some(rec);
        while let Some(r) = next {
            let r = Rec {
                seen,
                accept_ms,
                ..r
            };
            let r = self.record(at, l, r);
            show(at, &r);
            let l = &mut self.streams[at as usize].logs[l];
            l.last = (r.first, r.ident, seen);
            l.next = r.end();
            next = l.held.remove(&l.next);
        }
        let l = &self.streams[at as usize].logs[l];
        if l.held.is_empty() {
            self.gapped.remove(&(at, l.lid));
        }
    }

    /// Whether a client's delete of `name` at epoch `by` takes something here: it is not refused
    /// (`Table::apply`'s rules) and the stream holds a log or an owner, as `delete` goes by.
    pub fn takes_delete(&self, name: &str, by: u64) -> bool {
        if !self.marks.writes(name) || self.edition.refuses(name, Kind::Delete, false).is_some() {
            return false;
        }
        let Some(s) = self.get(name) else {
            return false;
        };
        let own = s.own.as_ref().map(|o| o.epoch);
        let newest = s.logs.iter().map(|l| l.epoch).chain(own).max();
        !own.is_some_and(|e| by < e) && newest.is_some()
    }

    /// A run's chunks of the tiered streams, in the index: of a run that stores what was not stored, or
    /// a sweep may have taken its packs (`CellTier`'s `sweep_stored`). Of a stream that is tiered, of its
    /// writers since its delete, past the archive's floor; one that a chunk there covers adds nothing (two
    /// runs may put the same batches).
    fn indexed(&mut self, chunks: Vec<(Box<str>, Chunk)>) {
        for (name, c) in chunks {
            let floor = self.left.limits.last().map_or(0, |l| l.1.remote_of(&name));
            let tiered = self
                .get(&name)
                .is_some_and(|s| s.tier && c.epoch >= s.floor);
            if !tiered || c.ms < floor {
                continue;
            }
            let of = self.index.entry(name).or_default();
            let covers = |e: &Chunk| {
                (&e.writer, e.epoch) == (&c.writer, c.epoch) && e.from <= c.from && c.to <= e.to
            };
            if !of.iter().any(covers) {
                of.push(c);
            }
        }
    }

    /// Lets go of the chunks whose newest batch is past the archive's floor, as the last drop says it
    /// (`CellTier`'s: a pack no chunk names goes by a sweep).
    fn unindex(&mut self) {
        let l = self.left.limits.last().map(|l| &l.1);
        self.index.retain(|name, of| {
            let floor = l.map_or(0, |l| l.remote_of(name));
            of.retain(|c| c.ms >= floor);
            !of.is_empty()
        });
    }

    fn delete(&mut self, name: &str, by: u64) -> Done {
        let Some(at) = self.find(name) else {
            return Done::Deleted(0);
        };
        let s = &mut self.streams[at as usize];
        let own = s.own.as_ref().map(|o| o.epoch);
        if own.is_some_and(|e| by < e) {
            return Done::Refused(Refusal::Fenced(own.unwrap_or(0)));
        }
        // (a log at the last epoch would have no floor above it: none is taken there)
        let newest = s.logs.iter().map(|l| l.epoch).chain(own).max();
        let Some(newest) = newest else {
            return Done::Deleted(0);
        };
        s.floor = s.floor.max(newest.saturating_add(1));
        let floor = s.floor;
        self.clear(at);
        Done::Deleted(floor)
    }

    /// Stream `at` holds nothing any more.
    pub(crate) fn clear(&mut self, at: u32) {
        self.gone += 1;
        let s = &mut self.streams[at as usize];
        self.index.remove(&s.name);
        for l in &s.logs {
            self.gapped.remove(&(at, l.lid));
        }
        (s.logs, s.own, s.tail) = (Logs::default(), None, (0, 0));
        (s.forgot, s.looked) = (false, 0);
        // (what is written to it next opens it again, whole or not, tiered or not)
        (s.whole, s.tier) = (false, false);
    }

    fn claim(&mut self, name: &str, epoch: u64) -> Done {
        let at = self.row(name);
        let s = &mut self.streams[at as usize];
        if epoch < s.floor {
            return Done::Refused(Refusal::Deleted(s.floor));
        }
        // (once it is owned, all are its owners')
        if s.own.is_none() && s.logs.iter().any(|l| *l.writer != *OWNER) {
            return Done::Refused(Refusal::Other);
        }
        let own = s.own.get_or_insert_default();
        if epoch <= own.epoch {
            return Done::Refused(Refusal::Fenced(own.epoch));
        }
        own.epoch = epoch;
        // (an owner that wrote nothing leaves no run)
        own.runs.retain(|r| r.1 < own.len);
        own.runs.push((epoch, own.len));
        Done::Claimed {
            len: own.len,
            ckpt: own.ckpt,
        }
    }

    fn commit(
        &mut self,
        key: (String, String),
        p: (u64, WireCursor),
        (idx, accept_ms): (u64, u64),
    ) -> Done {
        if let Some(no) = self.full(&key.0, &key.1) {
            return Done::Refused(no);
        }
        let (generation, cursor) = p;
        let old = self.position(&key);
        let there = old.is_some();
        let Some(o) = old.filter(|o| o.0.0 >= generation) else {
            let new = ((generation, Reads::from(cursor)), idx, accept_ms);
            let had = old.map_or(0, |o| size(&key, o));
            if let Some(no) = self.room(&key, there, size(&key, &new).saturating_sub(had)) {
                return Done::Refused(no);
            }
            self.put_position(key, new);
            return Done::Committed;
        };
        // (one of a generation of before says no more than that the group is there)
        let says = if o.0.0 == generation { cursor } else { vec![] };
        let (by, more, less) = o.0.1.changes(says);
        if let Some(no) = self.room(&key, there, more.saturating_sub(less)) {
            return Done::Refused(no);
        }
        if let Some(g) = self.groups.get_mut(name(&key.1)) {
            g.bytes = g.bytes + more - less;
        }
        if let Some(((_, reads), at, ms)) = self.kept.get_mut(&key) {
            reads.change(by);
            (*at, *ms) = (idx, accept_ms);
        }
        Done::Committed
    }
}

#[cfg(test)]
pub mod model_table;
