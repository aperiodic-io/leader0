//! Moving a tenant between two cells: what each cell's log holds of it (
//! `CellMove` of crates/models/src/cell_move.rs, whose rules are named here). A step is an
//! op of the log, so every node decides it alike, and what clients write is before it or after it.
//!
//! A tenant is the streams whose names begin with one of its prefixes. While a cell has a `Mark`
//! of one that does not serve, an op of a client's on those streams is refused as it is applied
//! (`Marks::writes`), and a read before it is begun (`Marks::reads`).
//!
//! A batch is copied with when it was accepted, in the order that readers saw its stream's, and is
//! out of readers' sight until the target opens. One that waits at a gap is copied as such, and
//! again once it shows (`Upto`). What the table says of a stream besides (`Row`: its logs' next numbers,
//! its floor, its owner) comes last, once the source takes no more writes, and is taken as it is.
use crate::edition::Floor;
use crate::op::{Head, Op, u32_at, u64_at};
use crate::read::{Batches, Place, View};
use crate::seg::Segs;
use crate::table::{Done, Kept, Log, Own, Rec, Stream, Table};
use crate::wal::Store;
use anyhow::Result as Tried;
use leader0_wire::control::Suspension;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// How far a stream's batches are copied: the place of the last that readers saw (`Rec::upto`: up to
/// a thousand show with one entry, so an entry's number would be no place to stop at), and the last
/// entry with one that waits at a gap. The first goes first: a copy that is past it has what
/// waited then, or that has shown since; and once the source is fenced nothing shows.
pub type Upto = (u64, u64);

/// Which stay of a tenant in which cell a copy is of: the cell, and the token under which it
/// began to serve there (rule `same_source`).
pub type Src = (u64, u64);

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Phase {
    /// It reads and writes here. `born`: the token it was opened under; 0: it was never moved here.
    Serves { born: u64 },
    /// Its writes are refused.
    Fenced { born: u64 },
    /// And its reads.
    Closed { born: u64 },
    /// It is copied here. `rows`: the streams' rows are here through this name; `whole`: all are.
    Import { src: Src, rows: String, whole: bool },
    /// It left, and its streams are deleted.
    Gone,
}

/// What a cell knows of a tenant that was ever moved.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Mark {
    pub prefixes: Vec<String>,
    /// The highest token seen (rules `source_token`, `target_token`).
    pub token: u64,
    pub phase: Phase,
}

/// Why a command did nothing.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Why {
    /// A run of a higher token came before it.
    Older,
    /// Not from the phase that the tenant is in here.
    Phase,
    /// The copy is not as far as the row, or not where the batches begin.
    Behind,
    /// The cell has streams of those names that no move brought.
    InUse,
    /// The prefixes are not the ones the tenant has here, or another's.
    Prefixes,
    Malformed,
    /// Its edition takes no more suspensions.
    Full,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Move {
    /// Empty, with the one prefix that is empty: the cell itself, restored from its archive
    /// (`CellRestore`). No tenant is named so.
    pub tenant: String,
    pub prefixes: Vec<String>,
    /// The run's: a version of the directory (rule `own_token`).
    pub token: u64,
    pub step: Step,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Step {
    // the target's
    Hold {
        src: Src,
    },
    Rows(Page),
    /// The source's suspensions of the tenant's prefixes (`CellHeld`).
    Held(Vec<(String, Suspension)>),
    Open,
    // the source's
    Fence,
    Close,
    /// Serves again. `sure`: the target said, under this token, that it is not open.
    Lift {
        sure: bool,
    },
    /// What is here of the tenant is deleted: it is in another cell, or a copy given up.
    Retire,
    /// `Open`, of a whole cell that was restored, and in the same entry a mark on each tenant that
    /// the restore left out, by its prefixes: it is copied here, and no more of it comes. (There is
    /// no moment at which the cell is open and serves one of them.)
    /// What was suspended goes in the same entry: the cell is at no moment open without it.
    OpenBut(Vec<(String, Vec<String>)>, Vec<(String, Suspension)>),
}

/// The rows of every stream of the tenant past the name `after`, through `upto` (none: of all).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Page {
    pub after: String,
    pub upto: Option<String>,
    pub rows: Vec<Row>,
    /// Of readers' groups: `((group, stream), (position, when it was committed))`.
    pub positions: Vec<((String, String), (Kept, u64))>,
    /// `Left::again`, which goes with every stream (rule `travels` of `CellGap`): the source's, or later than
    /// any producer began whose streams come from an archive.
    #[serde(default)]
    pub again: u64,
}

impl Page {
    /// An empty one of a cell whose table is `t`.
    pub fn of(t: &Table) -> Page {
        Page {
            again: t.left.again,
            ..Page::default()
        }
    }
}

/// A stream but for its batches.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Row {
    pub name: String,
    pub floor: u64,
    /// How far a whole copy is (rule `whole`).
    pub newest: Upto,
    pub logs: Vec<RowLog>,
    /// `Stream::forgot`. (A page of a node that knows of none says none)
    #[serde(default)]
    pub forgot: bool,
    /// `Stream::whole`: a stream that is kept whole is so where it is moved to, whatever that cell's config says.
    #[serde(default)]
    pub whole: bool,
    /// `Stream::tier`: a tiered stream is so where it is moved to, likewise.
    #[serde(default)]
    pub tier: bool,
    pub own: Option<Own>,
    /// Nothing of it that was accepted before is read, by its tenant's age (rule `moves_along` of `CellAges`).
    #[serde(default)]
    pub aged: Floor,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RowLog {
    pub writer: String,
    pub epoch: u64,
    pub start: u64,
    pub next: u64,
    /// `Log::last`'s first number and identity.
    pub last: (u64, u64),
    /// The batches past a gap: first number, events, identity, when it was accepted.
    pub held: Vec<(u64, u32, u64, u64)>,
}

/// How far a copy of all that `s` has is.
pub fn newest(s: &Stream) -> Upto {
    let held = s.logs.iter().flat_map(|l| l.held.values());
    let shown = if s.logs.is_empty() { 0 } else { s.bytes };
    (shown, held.map(|r| r.idx).max().unwrap_or(0))
}

impl Row {
    /// None if the stream has nothing to say.
    pub fn of(t: &Table, s: &Stream) -> Option<Row> {
        if s.logs.is_empty() && s.own.is_none() && s.floor == 0 {
            return None;
        }
        let log = |l: &Log| RowLog {
            writer: l.writer.to_string(),
            epoch: l.epoch,
            start: l.start,
            next: l.next,
            last: (l.last.0, l.last.1),
            held: l
                .held
                .values()
                .map(|r| (r.first, r.count, r.ident, r.accept_ms))
                .collect(),
        };
        Some(Row {
            name: s.name.to_string(),
            floor: s.floor,
            newest: newest(s),
            logs: s.logs.iter().map(log).collect(),
            forgot: s.forgot,
            whole: s.whole,
            tier: s.tier,
            own: s.own.as_deref().cloned(),
            aged: t.edition.floor(&s.name),
        })
    }
}

// ---- batches on their way ----

/// A stream's batches past `from`, through `to`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Chunk<'a> {
    pub stream: &'a str,
    pub from: Upto,
    pub to: Upto,
    /// They are all that the source has of it: what was copied before is gone there (deleted, or
    /// retention's), and with it perhaps some that was not copied.
    pub anew: bool,
    /// The stream is kept whole (`Stream::whole`).
    pub whole: bool,
    pub recs: Vec<Copied<'a>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Copied<'a> {
    /// It waits at a gap in the source.
    pub held: bool,
    pub accept_ms: u64,
    pub ident: u64,
    /// Where it is in the op.
    pub at: usize,
    pub batch: &'a [u8],
}

fn put_name(o: &mut Vec<u8>, s: &str) {
    o.extend((s.len() as u16).to_le_bytes());
    o.extend_from_slice(s.as_bytes());
}

/// The head of an import: `chunk`s follow it.
pub fn import_head(token: u64, tenant: &str) -> Vec<u8> {
    let mut o = token.to_le_bytes().to_vec();
    put_name(&mut o, tenant);
    o
}

pub fn put_chunk<'a>(
    o: &mut Vec<u8>,
    chunk: (&str, Upto, Upto, bool),
    recs: impl ExactSizeIterator<Item = (bool, u64, u64, &'a [u8])>,
) {
    put_chunk_as(o, chunk, false, recs)
}

/// As `put_chunk`; `whole`: the stream is kept whole (`Stream::whole`), which its batches come with, not
/// after them: a target that gave up the copy in between would hold them as any other stream's.
pub fn put_chunk_as<'a>(
    o: &mut Vec<u8>,
    (stream, from, to, anew): (&str, Upto, Upto, bool),
    whole: bool,
    recs: impl ExactSizeIterator<Item = (bool, u64, u64, &'a [u8])>,
) {
    // (a whole stream's name leads with 0xFF, which no name does: a cell that does not know the mark refuses
    // the import as damaged, where it would take it for any stream's and trim it)
    if whole {
        o.extend((stream.len() as u16 + 1).to_le_bytes());
        o.push(WHOLE_NAME);
        o.extend_from_slice(stream.as_bytes());
    } else {
        put_name(o, stream);
    }
    [from.0, from.1, to.0, to.1]
        .iter()
        .for_each(|x| o.extend(x.to_le_bytes()));
    o.push(anew as u8);
    o.extend((recs.len() as u32).to_le_bytes());
    for (held, ms, ident, b) in recs {
        o.push(held as u8);
        [ms, ident].iter().for_each(|x| o.extend(x.to_le_bytes()));
        o.extend((b.len() as u32).to_le_bytes());
        o.extend_from_slice(b);
    }
}

/// What leads the name of a stream kept whole in a chunk, which is no byte of a name.
const WHOLE_NAME: u8 = 0xff;

fn name(b: &[u8], at: &mut usize) -> Option<std::ops::Range<usize>> {
    let n = b.get(*at..at.checked_add(2)?)?;
    let from = *at + 2;
    *at = from + u16::from_le_bytes([n[0], n[1]]) as usize;
    std::str::from_utf8(b.get(from..*at)?).ok()?;
    Some(from..*at)
}

/// The chunks of `b` from `at` on, or None if any byte is not one's.
pub fn chunks(b: &[u8], mut at: usize) -> Option<Vec<Chunk<'_>>> {
    let mut out = vec![];
    while at < b.len() {
        let whole = b.get(at + 2) == Some(&WHOLE_NAME);
        let stream = if whole {
            let n = u16::from_le_bytes([b[at], b[at + 1]]) as usize;
            let from = at + 3;
            at = at + 2 + n;
            std::str::from_utf8(b.get(from..at)?).ok()?
        } else {
            std::str::from_utf8(&b[name(b, &mut at)?]).ok()?
        };
        let from = (u64_at(b, at)?, u64_at(b, at + 8)?);
        let to = (u64_at(b, at + 16)?, u64_at(b, at + 24)?);
        let (flags, n) = (*b.get(at + 32)?, u32_at(b, at + 33)?);
        let anew = flags != 0;
        at += 37;
        let mut recs = vec![];
        for _ in 0..n {
            let (held, ms, ident) = (*b.get(at)?, u64_at(b, at + 1)?, u64_at(b, at + 9)?);
            let len = u32_at(b, at + 17)? as usize;
            at += 21;
            let batch = b.get(at..at.checked_add(len)?)?;
            recs.push(Copied {
                held: held != 0,
                accept_ms: ms,
                ident,
                at,
                batch,
            });
            at += len;
        }
        out.push(Chunk {
            stream,
            from,
            to,
            anew,
            whole,
            recs,
        });
    }
    Some(out)
}

/// A stream to be copied, as the loop has it; a thread reads the rest.
#[derive(Clone)]
pub struct Pull {
    from: Upto,
    to: Upto,
    view: View,
    /// Those that wait at a gap, as the log has them.
    held: Vec<Rec>,
    /// `Stream::whole`.
    whole: bool,
}

impl Pull {
    /// What `stream` has past `from`; none if that is nothing.
    pub fn of(t: &Table, stream: &str, from: Upto) -> Option<Pull> {
        let s = t.get(stream)?;
        if from >= newest(s) {
            return None;
        }
        Some(Pull::new(s, from, View::past(t, stream, from.0)?))
    }

    /// What `stream` has by entries past `entry`: what readers saw by them, and what waits. So one that
    /// waited comes twice, if an entry past a later `entry` shows it; each time with its age then.
    pub fn since(t: &Table, stream: &str, entry: u64) -> Option<Pull> {
        let s = t.get(stream)?;
        // (nearly every stream has nothing new, and its last record may be on disk)
        match s.logs.iter().any(|l| l.newest.idx > entry) {
            true => Some(Pull::new(s, (0, entry), View::since(t, stream, entry)?)),
            false => Pull::of(t, stream, (s.bytes, entry)),
        }
    }

    fn new(s: &Stream, from: Upto, view: View) -> Pull {
        let held = s.logs.iter().flat_map(|l| l.held.values());
        let mut held: Vec<Rec> = held.copied().collect();
        held.sort_unstable_by_key(|r| (r.idx, r.off));
        Pull {
            from,
            to: newest(s),
            view,
            held,
            whole: s.whole,
        }
    }
}

/// Chunks of `all`, in turn: of `most` bytes at the most, or one batch's, or what waits of one
/// entry, if that is more.
pub fn pull(all: &[Pull], segs: &Segs, store: &Store, most: usize) -> Tried<Vec<u8>> {
    let mut out = vec![];
    for p in all {
        // (of streams with nothing left there may be many)
        if out.len() > most {
            break;
        }
        let mut bytes = 0;
        let (recs, alone) = p.view.clone().rest(segs)?;
        // (with nothing shown since, nothing is known to be gone)
        let anew = alone && p.from.0 > 0 && p.to.0 > p.from.0;
        // (what waited here too goes with the rest: all that waits is sent again)
        let had = if anew { 0 } else { p.from.1 };
        let held: Vec<Rec> = p.held.iter().filter(|r| r.idx > had).copied().collect();
        let at = Place {
            stream: &p.view.stream,
            segs,
            store,
        };
        let (mut got, mut read, mut to, mut full) =
            (vec![], Batches::new(at), (p.from.0, had), false);
        // (one shown is a place to stop at; what waits goes by whole entries)
        let shown = recs.chunks(1).map(|c| (false, c));
        for (waits, of) in shown.chain(held.chunk_by(|a, b| a.idx == b.idx).map(|c| (true, c))) {
            let len: usize = of.iter().map(|r| r.len as usize).sum();
            full = out.len() + bytes > 0 && out.len() + bytes + len > most;
            if full {
                break;
            }
            if waits {
                to.0 = p.to.0;
            }
            bytes += len;
            for r in of {
                let Some(b) = read.get(r)? else {
                    // (retention took it as this was read: asked again, it is not among them)
                    return Ok(out);
                };
                got.push((waits, *r, b));
                match waits {
                    true => to.1 = r.idx,
                    false => to.0 = r.upto,
                }
            }
        }
        if !full {
            to = (p.to.0, had.max(p.to.1));
        }
        if full && got.is_empty() {
            break;
        }
        let recs = got
            .iter()
            .map(|(waits, r, b)| (*waits, p.view.counted(r), r.ident, &b[..]));
        put_chunk_as(&mut out, (&p.view.stream, p.from, to, anew), p.whole, recs);
        if full {
            break;
        }
    }
    Ok(out)
}

/// An import's token, tenant and chunks.
pub fn import(b: &[u8]) -> Option<(u64, &str, Vec<Chunk<'_>>)> {
    let (token, mut at) = (u64_at(b, 0)?, 8);
    let tenant = std::str::from_utf8(&b[name(b, &mut at)?]).ok()?;
    Some((token, tenant, chunks(b, at)?))
}

// ---- what a cell knows ----

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Marks {
    of: BTreeMap<String, Mark>,
    /// Whose a prefix is. None begins with another, so the last at or before a name is its.
    by: BTreeMap<String, String>,
    /// How often a phase changed here, or the edition's state: who serves feeds looks at them again.
    pub changes: u64,
}

impl Marks {
    pub fn all(&self) -> &BTreeMap<String, Mark> {
        &self.of
    }

    pub fn from(of: BTreeMap<String, Mark>) -> Marks {
        let mut m = Marks::default();
        for (t, k) in of {
            m.set(&t, k);
        }
        m
    }

    fn set(&mut self, tenant: &str, m: Mark) {
        for p in &m.prefixes {
            // (rule `lets_go`: once a whole cell is here, or given up, its names are anyone's)
            match tenant.is_empty() && !matches!(m.phase, Phase::Import { .. }) {
                true => _ = self.by.remove(p),
                false => _ = self.by.insert(p.clone(), tenant.into()),
            }
        }
        self.of.insert(tenant.into(), m);
        self.changes += 1;
    }

    fn at(&self, name: &str) -> Option<&Phase> {
        // (nearly every cell has none, and every op asks)
        if self.by.is_empty() {
            return None;
        }
        let upto = (std::ops::Bound::Unbounded, std::ops::Bound::Included(name));
        let (p, t) = self.by.range::<str, _>(upto).next_back()?;
        name.starts_with(&**p).then(|| &self.of[t].phase)
    }

    /// Why this cell takes no suspension or resume of `prefix` now (rules `fenced`, `imports`, `gone`
    /// of `CellHeld`): the mover may have read the source's already, or the tenant is elsewhere.
    pub fn refuses(&self, prefix: &str) -> Option<&'static str> {
        // (the whole cell's own restore is no tenant's move, and sets what was suspended)
        let tenants = self.of.iter().filter(|(t, _)| !t.is_empty());
        let elsewhere = tenants.into_iter().any(|(_, m)| {
            let within = m.prefixes.iter().any(|p| prefix.starts_with(&**p));
            let covers = m.prefixes.iter().any(|p| p.starts_with(prefix));
            match m.phase {
                Phase::Serves { .. } => false,
                // (a tenant that a restore left out stays so for good: others' are not held up by it)
                Phase::Gone | Phase::Import { .. } => within,
                _ => within || covers,
            }
        });
        elsewhere.then_some(
            "a tenant of that prefix is moving or has moved: ask the cell that has it, after the move",
        )
    }

    /// Whether clients write to stream `name` here.
    pub fn writes(&self, name: &str) -> bool {
        matches!(self.at(name), None | Some(Phase::Serves { .. }))
    }

    /// Whether it is copied here.
    pub fn imports(&self, name: &str) -> bool {
        matches!(self.at(name), Some(Phase::Import { .. }))
    }

    /// Whether they read it.
    pub fn reads(&self, name: &str) -> bool {
        self.stay(name).is_some()
    }

    /// Which stay a tenant that no move touched is in: the whole cell's, if it was restored. (A feed
    /// from before that is not one of it.)
    fn born(&self) -> u64 {
        match self.of.get("").map(|m| &m.phase) {
            Some(Phase::Serves { born }) => *born,
            _ => 0,
        }
    }

    /// Which stay of its tenant's here a reader of it is in, if any.
    pub fn stay(&self, name: &str) -> Option<u64> {
        match self.at(name) {
            None => Some(self.born()),
            Some(Phase::Serves { born } | Phase::Fenced { born }) => Some(*born),
            Some(Phase::Closed { .. } | Phase::Import { .. } | Phase::Gone) => None,
        }
    }

    /// Whether `m`'s prefixes are the tenant's here, or free, and none begins with another.
    fn fits(&self, m: &Move) -> bool {
        if m.tenant.is_empty() {
            return m.prefixes == [""]; // (what else is here, `nothing` says)
        }
        let of = self.of.get(&m.tenant);
        let apart = |p: &String, q: &String| !p.starts_with(&**q) && !q.starts_with(&**p);
        let mine = |(i, p): (usize, &String)| {
            let others = self.by.iter().filter(|x| *x.1 != m.tenant);
            !p.is_empty()
                && m.prefixes[..i].iter().all(|q| apart(p, q))
                && others.map(|x| x.0).all(|q| apart(p, q))
        };
        !m.prefixes.is_empty()
            && of.is_none_or(|k| k.prefixes == m.prefixes)
            && m.prefixes.iter().enumerate().all(mine)
    }
}

/// Whether these are tenants' prefixes: none empty or beginning with another, no tenant twice.
fn apart(of: &[(String, Vec<String>)]) -> bool {
    let all = || of.iter().flat_map(|x| &x.1);
    let ids: std::collections::BTreeSet<&String> = of.iter().map(|x| &x.0).collect();
    ids.len() == of.len()
        && !ids.iter().any(|t| t.is_empty())
        && of.iter().all(|x| !x.1.is_empty())
        && all().all(|p| !p.is_empty() && all().filter(|q| q.starts_with(&**p)).count() == 1)
}

pub fn under(prefixes: &[String], name: &str) -> bool {
    prefixes.iter().any(|p| name.starts_with(&**p))
}

/// What the op may touch, for who applies it to some of the rows alone (`seg::seal`): streams by
/// name, and all of a prefix.
pub fn touches(m: &Move, name: &mut dyn FnMut(&str), prefixes: &mut Vec<String>) {
    match &m.step {
        Step::Hold { .. } | Step::Retire => prefixes.extend(m.prefixes.iter().cloned()),
        Step::Rows(p) => p.rows.iter().for_each(|r| name(&r.name)),
        _ => {}
    }
}

impl Table {
    /// Applies a step of a move (`CellMove::land`).
    pub fn moved(&mut self, m: Move, idx: u64) -> Done {
        Done::Moved(self.step(m, idx).map(Box::new))
    }

    fn step(&mut self, m: Move, idx: u64) -> Result<Mark, Why> {
        use Phase::*;
        if !self.marks.fits(&m) {
            return Err(Why::Prefixes);
        }
        let was = self.marks.of.get(&m.tenant).cloned();
        if was.as_ref().is_some_and(|k| m.token < k.token) {
            return Err(Why::Older);
        }
        let same = was.as_ref().is_some_and(|k| k.token == m.token);
        // (a tenant that no move touched is served, if it is here at all)
        let phase = was.as_ref().map(|k| k.phase.clone());
        let now = phase.clone().unwrap_or(Serves {
            born: self.marks.born(),
        });
        let begun = |src| Import {
            src,
            rows: String::new(),
            whole: false,
        };
        let mut but = vec![];
        let next = match (m.step, now) {
            // (a whole cell is no source, and is never served by a mark that no hold made)
            (Step::Fence | Step::Close | Step::Lift { .. }, _) if m.tenant.is_empty() => {
                return Err(Why::Phase);
            }
            (Step::Rows(_) | Step::Open, _) if m.tenant.is_empty() && phase.is_none() => {
                return Err(Why::Phase);
            }
            // (rules `empty`, `as_applied`, `each`)
            (Step::Hold { .. }, _)
                if m.tenant.is_empty() && matches!(phase, None | Some(Gone)) && !self.nothing() =>
            {
                return Err(Why::InUse);
            }
            (Step::Hold { .. }, _) if phase.is_none() && self.has(&m.prefixes) => {
                return Err(Why::InUse);
            }
            (Step::Hold { src }, _) if phase.is_none() => begun(src),
            // (a hold that comes twice takes nothing back)
            (Step::Hold { src }, now @ Import { src: s, .. }) if s == src && same => now,
            (Step::Hold { src }, Import { src: s, .. }) if s == src => begun(src),
            (Step::Hold { src }, Import { .. } | Gone) => {
                self.wipe(&m.prefixes);
                begun(src)
            }
            // (rule `open_stays`: it is told so, and no older run's command does anything)
            (Step::Hold { .. }, now @ Serves { .. }) => now,
            (Step::Held(held), now @ Import { .. }) if same => {
                if !self.edition.carry(&held) {
                    return Err(Why::Full);
                }
                now
            }
            (Step::Rows(p), Import { src, rows, whole }) if same => {
                // (a page that comes twice is one it has)
                let has = whole || p.upto.as_ref().is_some_and(|u| *u <= rows);
                match has {
                    true => Import { src, rows, whole },
                    false if p.after != rows => return Err(Why::Behind),
                    false => {
                        let whole = p.upto.is_none();
                        let upto = p.upto.clone().unwrap_or_default();
                        self.rows(&m.prefixes, p, idx)?;
                        Import {
                            src,
                            rows: upto,
                            whole,
                        }
                    }
                }
            }
            // (a whole cell's stay is the archive that filled it, which a run that completes or
            // records its restore is held to)
            (
                step @ (Step::Open | Step::OpenBut(..)),
                Import {
                    src, whole: true, ..
                },
            ) if same => {
                if let Step::OpenBut(left, held) = step {
                    if !self.edition.carry(&held) {
                        return Err(Why::Full);
                    }
                    if !m.tenant.is_empty() || !apart(&left) {
                        return Err(Why::Prefixes);
                    }
                    but = left;
                }
                Serves {
                    born: match m.tenant.is_empty() && src.1 != 0 {
                        true => src.1,
                        false => m.token,
                    },
                }
            }
            (Step::Open | Step::OpenBut(..), Serves { born })
                if born == m.token || m.tenant.is_empty() && same =>
            {
                Serves { born }
            }
            (Step::Fence, Serves { born } | Fenced { born }) => Fenced { born },
            // (rule `closed_stays`)
            (Step::Fence, Closed { born }) => Closed { born },
            (Step::Close, Fenced { born } | Closed { born }) if same => Closed { born },
            (Step::Lift { .. }, Serves { born } | Fenced { born }) => Serves { born },
            (Step::Lift { sure: true }, Closed { born }) => Serves { born },
            (Step::Retire, Closed { .. } | Import { .. }) => {
                self.wipe(&m.prefixes);
                Gone
            }
            // (rule `retires_once`: of a whole cell, clients may have written here since)
            (Step::Retire, Gone) => Gone,
            // (rule `gives_up_first`: its hold may still come)
            (Step::Retire, _) if m.tenant.is_empty() && phase.is_none() => Gone,
            _ => return Err(Why::Phase),
        };
        let mark = Mark {
            prefixes: m.prefixes,
            token: m.token,
            phase: next,
        };
        if was.as_ref() != Some(&mark) {
            self.marks.set(&m.tenant, mark.clone());
            // (after the whole cell's, which lets every name go)
            for (tenant, prefixes) in but {
                let left = Mark {
                    prefixes,
                    token: m.token,
                    phase: begun((0, 0)),
                };
                self.marks.set(&tenant, left);
            }
            self.forget(); // (what was due while it was copied)
        }
        Ok(mark)
    }

    fn has(&self, prefixes: &[String]) -> bool {
        let used = |s: &Stream| !s.logs.is_empty() || s.own.is_some() || s.floor > 0;
        (self.streams.iter()).any(|s| used(s) && under(prefixes, &s.name))
            || self.positions(None).any(|((_, s), _)| under(prefixes, s))
    }

    /// Whether the cell is as it was made: no stream, tenant or key.
    fn nothing(&self) -> bool {
        !self.has(&[String::new()])
            && self.marks.of.keys().all(|t| t.is_empty())
            && self.edition.save().is_empty()
    }

    /// Every stream of the prefixes is as if it had never been.
    fn wipe(&mut self, prefixes: &[String]) {
        for at in 0..self.streams.len() as u32 {
            let s = &mut self.streams[at as usize];
            if under(prefixes, &s.name) {
                (s.floor, s.from) = (0, (0, 0));
                self.clear(at);
            }
        }
        self.drop_positions(|s| under(prefixes, s));
        if prefixes == [""] {
            self.edition = Default::default();
        }
    }

    fn rows(&mut self, prefixes: &[String], p: Page, idx: u64) -> Result<(), Why> {
        let here = |n: &str| {
            under(prefixes, n) && *n > *p.after && p.upto.as_ref().is_none_or(|u| n <= &**u)
        };
        // (what no cell could have sent would have every node count past the end)
        let adds = |l: &RowLog| {
            let past =
                |h: &(u64, u32, u64, u64)| h.0 > l.next && h.0.checked_add(h.1 as u64).is_some();
            l.start <= l.next && l.held.iter().all(past)
        };
        // (and a log of each writer's epoch: `Logs::at` finds one)
        let once = |r: &Row| {
            let mut of: Vec<_> = r.logs.iter().map(|l| (&l.writer, l.epoch)).collect();
            of.sort_unstable();
            of.windows(2).all(|w| w[0] != w[1])
        };
        let row = |r: &Row| here(&r.name) && r.logs.iter().all(adds) && once(r);
        let good = p.rows.iter().all(row) && p.positions.iter().all(|x| here(&x.0.1));
        if !good {
            return Err(Why::Malformed);
        }
        let from = |r: &Row| self.get(&r.name).map_or((0, 0), |s| s.from);
        if p.rows.iter().any(|r| from(r) < r.newest) {
            return Err(Why::Behind);
        }
        for r in p.rows {
            let at = self.row(&r.name);
            let s = &mut self.streams[at as usize];
            let had = std::mem::take(&mut s.logs).into_iter();
            let mut had: BTreeMap<_, _> = had.map(|l| ((l.writer.clone(), l.epoch), l)).collect();
            let mut logs = vec![];
            for l in r.logs {
                let mine = had.remove(&(l.writer.as_str().into(), l.epoch));
                let mut to = mine.unwrap_or_else(|| s.fresh(&l.writer, l.epoch, l.start));
                (to.start, to.next) = (l.start, l.next);
                to.last = (l.last.0, l.last.1, to.newest.idx);
                let mut waits = std::mem::take(&mut to.held);
                // (one that is due is forgotten as this opens: `forget`)
                let held = l.held.into_iter().filter_map(|(first, _, ident, _)| {
                    let r = waits.remove(&first)?;
                    (r.ident == ident).then_some((first, r))
                });
                to.held = held.collect();
                match to.held.is_empty() {
                    true => self.gapped.remove(&(at, to.lid)),
                    false => self.gapped.insert((at, to.lid)),
                };
                logs.push(to);
            }
            // (`Logs::from` has them in their order: `Stream::log`)
            (s.logs, s.forgot) = (logs.into(), r.forgot);
            (s.whole, s.tier) = (r.whole, r.tier);
            (s.floor, s.own) = (r.floor, r.own.map(Box::new));
            // ponytail: it is the tenant's here, for all of its streams: one that is split over two cells whose
            // classes differ has the shorter age's floor in both
            // (what the source's archive has and this one's lacks is read again, till it has it too)
            if r.aged != Floor::default() {
                let ms = r.aged.ms.min(self.left.ms);
                let sure = r.aged.sure.min(ms);
                self.edition.aged(&r.name, Floor { ms, sure });
            }
        }
        self.left.again = self.left.again.max(p.again);
        self.drop_positions(here);
        for (k, x) in p.positions {
            self.put_position(k, (x.0, idx, x.1.min(self.left.ms)));
        }
        Ok(())
    }

    /// Batches of a tenant that is copied here: they follow what their stream has, and no reader
    /// sees them yet.
    pub fn import(&mut self, b: &[u8], op: &Op, idx: u64) -> Done {
        Done::Moved(
            self.copied(&b[op.at..op.at + op.len], op.at, idx)
                .map(Box::new),
        )
    }

    fn copied(&mut self, body: &[u8], base: usize, idx: u64) -> Result<Mark, Why> {
        let (token, tenant, chunks) = import(body).ok_or(Why::Malformed)?;
        let mark = self.marks.of.get(tenant).ok_or(Why::Phase)?.clone();
        if token < mark.token {
            return Err(Why::Older);
        }
        match &mark.phase {
            // (a row says what its stream has in the end)
            Phase::Import { rows, whole, .. } if token == mark.token => {
                if *whole || !rows.is_empty() {
                    return Err(Why::Phase);
                }
            }
            _ => return Err(Why::Phase),
        }
        let good = |c: &Chunk| {
            let of = |r: &Copied| Head::of(r.batch).is_some_and(|h| h.stream == c.stream);
            under(&mark.prefixes, c.stream) && c.recs.iter().all(of)
        };
        if !chunks.iter().all(good) {
            return Err(Why::Malformed);
        }
        let from = |s: &str| self.get(s).map_or((0, 0), |s| s.from);
        // (rule `in_turn`: what it has is passed over; a batch is never stepped over)
        if (chunks.iter()).any(|c| from(c.stream) < c.to && c.from != from(c.stream)) {
            return Err(Why::Behind);
        }
        for c in chunks {
            let at = self.row(c.stream);
            if self.streams[at as usize].from >= c.to {
                continue;
            }
            if c.anew {
                self.clear(at);
            }
            // (with its first chunk, before any batch: rows come last)
            self.streams[at as usize].whole |= c.whole;
            let newest = self.streams[at as usize].logs.iter().map(|l| l.newest);
            let mut last = newest.map(|b| self.counted(b.idx, b.accept_ms)).max();
            for r in &c.recs {
                let h = Head::of(r.batch).ok_or(Why::Malformed)?;
                // (no older than what came before it, that may have come with the time of a clock far ahead:
                // rule `in_order`. And no younger than what is written here after it: `Left::ms`)
                // One that waits has no place among them yet, and gets its time as it shows.
                let least = last.filter(|_| !r.held).unwrap_or(0);
                let accept_ms = r.accept_ms.max(least).min(self.left.ms);
                last = if r.held { last } else { Some(accept_ms) };
                let s = &mut self.streams[at as usize];
                let l = s.logs.at(h.writer, h.epoch).unwrap_or_else(|| {
                    let l = s.fresh(h.writer, h.epoch, 0);
                    s.logs.push(l)
                });
                let rec = Rec {
                    lid: 0,
                    count: h.count,
                    first: h.first,
                    idx,
                    seen: idx,
                    off: (base + r.at) as u32,
                    len: r.batch.len() as u32,
                    ident: r.ident,
                    accept_ms,
                    upto: 0,
                    prev: (0, 0),
                };
                let held = &mut self.streams[at as usize].logs[l].held;
                // (it came before, while it waited)
                if held.remove(&h.first).is_none() {
                    self.count();
                }
                match r.held {
                    true => self.hold(at, l, rec),
                    false => _ = self.record(at, l, rec),
                }
            }
            self.streams[at as usize].from = c.to;
        }
        Ok(mark)
    }
}

#[cfg(test)]
mod model_mv;

#[cfg(test)]
mod props {
    use super::*;
    use proptest::prelude::*;

    /// Why: a suspension taken where the mover does not look any more is said to hold a tenant that
    /// writes (`CellHeld`), and one refused where no tenant is in the way cannot be had at all.
    #[test]
    fn a_suspension_is_refused_only_while_its_tenant_moves_or_once_it_is_gone() {
        let prefixes = vec!["a/".to_string()];
        let import = Phase::Import {
            src: (1, 0),
            rows: String::new(),
            whole: false,
        };
        let of = |tenant: &str, phase: &Phase| {
            let mark = Mark {
                token: 1,
                phase: phase.clone(),
                prefixes: prefixes.clone(),
            };
            Marks::from([(tenant.to_string(), mark)].into())
        };
        for (phase, within, covering) in [
            (Phase::Serves { born: 0 }, false, false),
            (import, true, false),
            (Phase::Fenced { born: 0 }, true, true),
            (Phase::Closed { born: 0 }, true, true),
            (Phase::Gone, true, false),
        ] {
            let m = of("a", &phase);
            assert_eq!(m.refuses("a/").is_some(), within, "{phase:?}");
            assert_eq!(m.refuses("a/x/").is_some(), within, "{phase:?}");
            assert_eq!(m.refuses("a").is_some(), covering, "{phase:?}");
            assert_eq!(m.refuses("b/"), None, "{phase:?}");
            // (the whole cell's own restore is no tenant's)
            assert_eq!(of("", &phase).refuses("a/"), None, "{phase:?}");
        }
    }

    type One = (String, (Upto, Upto, bool), Vec<(bool, u64, u64, Vec<u8>)>);

    fn put(token: u64, tenant: &str, all: &[One]) -> Vec<u8> {
        let mut b = import_head(token, tenant);
        for (s, (from, to, anew), recs) in all {
            let recs = recs.iter().map(|(h, ms, i, b)| (*h, *ms, *i, &b[..]));
            put_chunk(&mut b, (s, *from, *to, *anew), recs);
        }
        b
    }

    proptest! {
        /// Why: what a target takes is what the source sent; a cut import that read as a whole
        /// one would have the copy step over batches.
        #[test]
        fn an_import_reads_back_and_a_cut_one_is_refused_or_shorter(
            token: u64, tenant in "[a-zé]{0,9}",
            all in prop::collection::vec(("[a-z/é]{1,9}", any::<(Upto, Upto, bool)>(),
                prop::collection::vec((any::<bool>(), any::<u64>(), any::<u64>(),
                    prop::collection::vec(any::<u8>(), 0..20)), 0..4)), 0..4),
            cut: prop::sample::Index,
        ) {
            let b = put(token, &tenant, &all);
            let (t, n, got) = import(&b).unwrap();
            prop_assert_eq!((t, n), (token, &*tenant));
            let of = |c: &Chunk| {
                let r = c.recs.iter().map(|r| {
                    assert_eq!(&b[r.at..r.at + r.batch.len()], r.batch);
                    (r.held, r.accept_ms, r.ident, r.batch.to_vec())
                });
                (c.stream.to_string(), (c.from, c.to, c.anew), r.collect())
            };
            prop_assert_eq!(&got.iter().map(of).collect::<Vec<One>>(), &all);
            // (cut between two chunks it is one of fewer, whole ones)
            let cut = cut.index(b.len());
            let whole = (0..=all.len()).any(|n| put(token, &tenant, &all[..n]).len() == cut);
            prop_assert_eq!(import(&b[..cut]).is_some(), whole);
        }

        /// Why: they come over the network, and are read again from the log at every start.
        #[test]
        fn any_bytes_are_an_import_or_none(b in prop::collection::vec(any::<u8>(), 0..99), n in 0usize..5) {
            let mut x = import_head(1, "t");
            x.extend_from_slice(&[n as u8, 0]);
            x.extend_from_slice(&b);
            let (_, _) = (import(&b), import(&x));
        }

        /// Why: `Marks::writes` is asked for every op, and one prefix taken for another's would
        /// refuse a tenant that stays, or serve one that left.
        #[test]
        fn a_name_is_its_prefix_s_tenant_s(
            all in prop::collection::vec(("[a-c]", prop::collection::vec("[ab/]{1,3}", 1..3), any::<bool>()), 0..6),
            name in "[ab/]{0,5}",
        ) {
            let mut t = Table::new(1);
            for (i, (tenant, prefixes, fence)) in all.into_iter().enumerate() {
                let step = if fence { Step::Fence } else { Step::Lift { sure: false } };
                let _ = t.step(Move { tenant, prefixes, token: i as u64, step }, 1);
            }
            let of = |m: &&Mark| under(&m.prefixes, &name);
            let mine: Vec<&Mark> = t.marks.of.values().filter(of).collect();
            prop_assert!(mine.len() < 2, "{:?}", mine);
            let fenced = mine.iter().any(|m| matches!(m.phase, Phase::Fenced { .. }));
            prop_assert_eq!(t.marks.writes(&name), !fenced);
            prop_assert!(t.marks.reads(&name));
            prop_assert_eq!(&Marks::from(t.marks.of.clone()).by, &t.marks.by);
        }
    }
}

#[cfg(kani)]
mod proofs {
    /// A mover's bytes: reading the copied batches of a stream never panics, and each is within
    /// them. Of a stream with no name and one batch: CBMC does not finish on more.
    #[kani::proof]
    #[kani::unwind(4)]
    fn a_copied_batch_is_within_its_import() {
        let mut b: [u8; 61] = kani::any();
        (b[0], b[1]) = (0, 0);
        // (the count of batches)
        b[35..39].copy_from_slice(&1u32.to_le_bytes());
        let n: usize = kani::any();
        kani::assume(n <= b.len());
        if let Some(v) = super::chunks(&b[..n], 0) {
            for r in v.iter().flat_map(|c| &c.recs) {
                assert!(r.at >= 60 && r.at + r.batch.len() <= n);
            }
        }
    }
}
