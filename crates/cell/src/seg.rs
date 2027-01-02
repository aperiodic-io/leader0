//! The files a node derives from its log, off the loop: an index of a range of entries (`idx-N`),
//! sorted by stream, and the table as that range left it (`snap-N`). Both come from the entries
//! alone and the snapshot before (`seal`), so the loop hands nothing over but where to stop, and
//! never walks its table. A segment is that range of entries; its batches stay in the log.
use crate::logs::Logs;
use crate::mv::{self, Marks};
use crate::old::Old;
use crate::op::{self, GROUP_HEAD, Head, Kind, u32_at, u64_at};
use crate::read::Damaged;
use crate::share::Count;
use crate::table::{Born, Chunk, Done, Fill, Log, NONE, Own, Rec, Stream, Table};
use crate::wal::{PLACES, Store};
use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use hashbrown::HashSet;
use parking_lot::RwLock;
use raft::eraftpb::ConfState;
use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::io::{BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

const IDX: &[u8; 8] = b"L0CIDX03";
pub const SNAP: &[u8; 8] = b"L0CSNP29";
/// As `SNAP`, of a build whose limits have no cap on writer logs (`Limits::logs`): read as none.
const UNCAPPED: &[u8; 8] = b"L0CSNP25";
/// As `SNAP`, of a build whose rows say nothing of whether a stream is kept whole (`Stream::whole`): read as not.
const UNWHOLE: &[u8; 8] = b"L0CSNP26";
/// As `SNAP`, of a build whose rows say nothing of whether a stream is tiered (`Stream::tier`): read as not.
const UNTIERED: &[u8; 8] = b"L0CSNP27";
/// As `SNAP`, of a build whose head has no index of the archive's (`Table::index`): read as empty.
const UNINDEXED: &[u8; 8] = b"L0CSNP28";
const IDX_HEAD: u64 = 72;
pub const REC: usize = 64;
pub const DIR: usize = 32;

pub fn key(name: &str) -> u128 {
    xxhash_rust::xxh3::xxh3_128(name.as_bytes())
}

pub fn name(dir: &Path, kind: &str, n: u32) -> PathBuf {
    dir.join(format!("{kind}-{n:08}"))
}

/// The numbers of the files of `kind` in `dir`, in order.
pub fn list(dir: &Path, kind: &str) -> Result<Vec<u32>> {
    let mut v = vec![];
    for e in std::fs::read_dir(dir)? {
        let n = e?.file_name();
        let n = n
            .to_str()
            .and_then(|n| n.strip_prefix(kind)?.strip_prefix('-'));
        v.extend(n.and_then(|n| n.parse::<u32>().ok()));
    }
    v.sort_unstable();
    Ok(v)
}

/// Syncs as it goes: a whole file left to one sync makes the log's next one wait for it. And stops
/// where there is no `room` for more.
struct Slowly<'a> {
    f: File,
    since: usize,
    room: &'a dyn Fn(u64) -> bool,
}

impl Write for Slowly<'_> {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        if !(self.room)(b.len() as u64) {
            return Err(std::io::ErrorKind::StorageFull.into());
        }
        let n = self.f.write(b)?;
        self.since += n;
        if self.since >= 1 << 20 {
            self.since = 0;
            self.f.sync_data()?;
        }
        Ok(n)
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// A file named only once it is whole and on disk, its name with it. `then`: what is written in it
/// again after.
pub fn place(
    to: &Path,
    write: impl FnOnce(&mut dyn Write) -> Result<()>,
    then: impl FnOnce(&File) -> Result<()>,
) -> Result<()> {
    place_if(&|_| true, to, write, then)
}

/// `place`, as long as `room` says that so many more bytes may be written. What does not come whole
/// leaves nothing.
pub fn place_if(
    room: &dyn Fn(u64) -> bool,
    to: &Path,
    write: impl FnOnce(&mut dyn Write) -> Result<()>,
    then: impl FnOnce(&File) -> Result<()>,
) -> Result<()> {
    let tmp = to.with_extension("tmp");
    let made = || -> Result<()> {
        let f = (File::options()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true))
        .open(&tmp)?;
        let mut w = BufWriter::with_capacity(1 << 18, Slowly { f, since: 0, room });
        let done = write(&mut w).and_then(|()| Ok(w.flush()?));
        // (its buffer is not written once more after an error)
        let f = w.into_parts().0.f;
        done?;
        then(&f)?;
        Ok(f.sync_data()?)
    };
    made().inspect_err(|_| _ = std::fs::remove_file(&tmp))?;
    std::fs::rename(&tmp, to)?;
    sync_dir(to)
}

/// Syncs the directory of `p`, so that what was added, renamed or removed there stays so.
fn sync_dir(p: &Path) -> Result<()> {
    File::open(p.parent().context("a file of no directory")?)?.sync_all()?;
    Ok(())
}

/// Removes the files, and syncs their directory if any was there.
fn remove(files: impl IntoIterator<Item = PathBuf>) -> Result<()> {
    let mut last = None;
    for p in files {
        std::fs::remove_file(&p)?;
        last = Some(p);
    }
    last.map_or(Ok(()), |p| sync_dir(&p))
}

/// Why bytes off a disk or the network were not read. A plain string, and no `anyhow`: CBMC does
/// not finish on the drop glue of one.
#[derive(Debug, PartialEq, Eq)]
pub struct Unread(pub &'static str);

impl std::fmt::Display for Unread {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}

impl std::error::Error for Unread {}

/// Reads what `Put` wrote, or fails: the bytes are a disk's.
pub struct Get<'a>(pub &'a [u8]);

impl<'a> Get<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8], Unread> {
        let (a, b) = (self.0.split_at_checked(n)).ok_or(Unread("corrupt: cut short"))?;
        self.0 = b;
        Ok(a)
    }
    pub fn u8(&mut self) -> Result<u8, Unread> {
        Ok(self.take(1)?[0])
    }
    pub fn u32(&mut self) -> Result<u32, Unread> {
        u32_at(self.take(4)?, 0).ok_or(Unread("corrupt"))
    }
    pub fn u64(&mut self) -> Result<u64, Unread> {
        u64_at(self.take(8)?, 0).ok_or(Unread("corrupt"))
    }
    pub fn bytes(&mut self) -> Result<&'a [u8], Unread> {
        let n = self.u32()? as usize;
        self.take(n)
    }
    fn str(&mut self) -> Result<Box<str>, Unread> {
        let s = std::str::from_utf8(self.bytes()?);
        Ok(s.map_err(|_| Unread("corrupt: not a name"))?.into())
    }
    fn opt(&mut self) -> Result<Option<u64>, Unread> {
        Ok(self.u64()?.checked_sub(1))
    }
    /// How many of at least `each` bytes follow.
    fn n(&mut self, each: usize) -> Result<usize, Unread> {
        let n = self.u32()? as usize;
        if n > self.0.len() / each {
            return Err(Unread("corrupt: a count past the bytes left"));
        }
        Ok(n)
    }
}

pub fn put_bytes(o: &mut Vec<u8>, b: &[u8]) {
    o.extend((b.len() as u32).to_le_bytes());
    o.extend_from_slice(b);
}

pub fn put_u64s(o: &mut Vec<u8>, xs: &[u64]) {
    xs.iter().for_each(|x| o.extend(x.to_le_bytes()));
}

pub fn put_rec(o: &mut Vec<u8>, r: &Rec) {
    [r.lid, r.count]
        .iter()
        .for_each(|x| o.extend(x.to_le_bytes()));
    put_u64s(o, &[r.first, r.idx, r.seen]);
    [r.off, r.len]
        .iter()
        .for_each(|x| o.extend(x.to_le_bytes()));
    put_u64s(o, &[r.ident, r.accept_ms, r.upto]);
}

pub fn get_rec(g: &mut Get) -> Result<Rec, Unread> {
    let r = Rec {
        lid: g.u32()?,
        count: g.u32()?,
        first: g.u64()?,
        idx: g.u64()?,
        seen: g.u64()?,
        off: g.u32()?,
        len: g.u32()?,
        ident: g.u64()?,
        accept_ms: g.u64()?,
        upto: g.u64()?,
        prev: (0, NONE),
    };
    if r.first.checked_add(r.count as u64).is_none() {
        return Err(Unread("corrupt: a record"));
    }
    Ok(r)
}

/// A row: first whether a log of it holds a batch past a gap, whether some went (`Stream::forgot`),
/// whether it is kept whole (`Stream::whole`), and whether it is tiered (`Stream::tier`).
/// (Public for the instruction gate's `snapshot_row` alone.)
#[doc(hidden)]
pub fn put_row(o: &mut Vec<u8>, s: &Stream) {
    o.push(
        s.logs.iter().any(|l| !l.held.is_empty()) as u8
            | (s.forgot as u8) << 1
            | (s.whole as u8) << 2
            | (s.tier as u8) << 3,
    );
    put_bytes(o, s.name.as_bytes());
    put_u64s(o, &[s.floor, s.bytes, s.from.0, s.from.1, s.looked]);
    [s.tail.0, s.next_lid, s.logs.len() as u32]
        .iter()
        .for_each(|x| o.extend(x.to_le_bytes()));
    for l in &s.logs {
        o.extend(l.lid.to_le_bytes());
        put_bytes(o, l.writer.as_bytes());
        put_u64s(
            o,
            &[
                l.epoch,
                l.start,
                l.next,
                l.last.0,
                l.last.1,
                l.last.2,
                l.newest.idx,
                l.newest.upto,
                l.newest.accept_ms,
                l.newest.first,
            ],
        );
        o.extend((l.held.len() as u32).to_le_bytes());
        l.held.values().for_each(|r| put_rec(o, r));
    }
    o.push(s.own.is_some() as u8);
    if let Some(w) = &s.own {
        put_u64s(o, &[w.epoch, w.len, w.ckpt.map_or(0, |c| c + 1)]);
        o.extend((w.runs.len() as u32).to_le_bytes());
        w.runs.iter().for_each(|r| put_u64s(o, &[r.0, r.1]));
    }
}

/// A row of a snapshot of segment `last`: the segment of its newest record is no later.
/// The names of the streams `of`, by their keys, as the newest snapshot in `dir` has them.
pub fn names(dir: &Path, of: BTreeSet<u128>) -> Result<BTreeMap<u128, String>> {
    let n = list(dir, "snap")?.into_iter().max();
    let n = n.context("streams keep some, and there is no snapshot")?;
    let (mut rows, mut names) = (Rows::open(&name(dir, "snap", n))?, BTreeMap::new());
    while let Some((k, b)) = rows.row()? {
        if of.contains(&k) {
            names.insert(k, get_row(&b, n)?.name.to_string());
        }
    }
    Ok(names)
}

pub(crate) fn get_row(b: &[u8], last: u32) -> Result<Stream, Unread> {
    let mut g = Get(b);
    let flags = g.u8()?;
    let (forgot, whole, tier) = (flags & 2 != 0, flags & 4 != 0, flags & 8 != 0);
    let (name, floor, bytes) = (g.str()?, g.u64()?, g.u64()?);
    let (from, looked) = ((g.u64()?, g.u64()?), g.u64()?);
    let (seg, next_lid) = (g.u32()?, g.u32()?);
    if seg > last {
        return Err(Unread("corrupt: a row of a segment to come"));
    }
    let mut s = Stream {
        name,
        floor,
        tail: (seg, NONE),
        next_lid,
        logs: Logs::default(),
        forgot,
        looked,
        own: None,
        bytes,
        from,
        whole,
        tier,
    };
    for _ in 0..g.n(85)? {
        let (lid, writer) = (g.u32()?, g.str()?);
        let (epoch, start, next) = (g.u64()?, g.u64()?, g.u64()?);
        let last = (g.u64()?, g.u64()?, g.u64()?);
        let newest = Born {
            idx: g.u64()?,
            upto: g.u64()?,
            accept_ms: g.u64()?,
            first: g.u64()?,
        };
        let held = (0..g.n(REC)?).map(|_| get_rec(&mut g).map(|r| (r.first, r)));
        if s.logs.last().is_some_and(|l| l.lid >= lid) || lid >= next_lid {
            return Err(Unread("corrupt: a log out of its order"));
        }
        s.logs.push(Log {
            lid,
            writer,
            epoch,
            start,
            next,
            last,
            newest,
            held: held.collect::<Result<_, Unread>>()?,
        });
    }
    if g.u8()? != 0 {
        let (epoch, len, ckpt) = (g.u64()?, g.u64()?, g.opt()?);
        let runs = (0..g.n(16)?).map(|_| Ok::<_, Unread>((g.u64()?, g.u64()?)));
        s.own = Some(Box::new(Own {
            epoch,
            runs: runs.collect::<Result<_, _>>()?,
            len,
            ckpt,
        }));
    }
    if !g.0.is_empty() {
        return Err(Unread("corrupt: more than a row"));
    }
    Ok(s)
}

/// What a snapshot says before its rows.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct SnapHead {
    pub seg: u32,
    /// The last entry applied, and its term.
    pub upto: u64,
    pub term: u64,
    pub conf: ConfState,
    /// The file of what streams keep that goes with it (`old-N`; 0: none), which `seal` sets.
    pub old: u32,
    /// What streams keep is to be written again, though no drop is due (`Core::frees`).
    pub again: bool,
    /// What the log has of each tenant's by then (and in `old`, which `seal` sets too).
    pub count: Count,
}

pub(crate) fn put_head(o: &mut Vec<u8>, h: &SnapHead, t: &Table) {
    [h.seg, h.old]
        .iter()
        .for_each(|x| o.extend(x.to_le_bytes()));
    put_u64s(o, &[h.upto, h.term, t.left.oldest, t.left.ms]);
    let c = &h.conf;
    for v in [&c.voters, &c.learners, &c.voters_outgoing, &c.learners_next] {
        o.extend((v.len() as u32).to_le_bytes());
        put_u64s(o, v);
    }
    o.push(c.auto_leave as u8);
    let p: Vec<_> = t.positions(None).collect();
    put_bytes(
        o,
        &serde_json::to_vec(&(
            p,
            &t.left.limits,
            t.marks.all(),
            t.left.stored,
            t.left.again,
            t.left.written,
            &t.left.back,
            &t.index,
        ))
        .expect("positions are JSON"),
    );
    put_bytes(o, &t.edition.save());
    put_bytes(o, &serde_json::to_vec(&h.count).expect("counts are JSON"));
}

pub(crate) fn get_head(b: &[u8]) -> Result<(SnapHead, Table)> {
    let mut g = Get(b);
    let mut h = SnapHead {
        seg: g.u32()?,
        old: g.u32()?,
        upto: g.u64()?,
        term: g.u64()?,
        conf: ConfState::default(),
        again: false,
        count: Count::default(),
    };
    let after = h.seg.checked_add(1);
    let mut t = Table::new(after.context("corrupt: a snapshot of no segment")?);
    (t.left.oldest, t.left.ms) = (g.u64()?, g.u64()?);
    ensure!(
        h.upto < PLACES,
        "corrupt: a snapshot through entry {}",
        h.upto
    );
    let mut ids = || {
        (0..g.n(8)?)
            .map(|_| g.u64())
            .collect::<Result<Vec<u64>, _>>()
    };
    let c = &mut h.conf;
    (c.voters, c.learners) = (ids()?, ids()?);
    (c.voters_outgoing, c.learners_next) = (ids()?, ids()?);
    c.auto_leave = g.u8()? != 0;
    // (one of before has no index: `UNINDEXED`)
    let b = g.bytes()?;
    let p: (Vec<_>, _, _, u64, u64, u64, _, _) = match serde_json::from_slice(b) {
        Ok(p) => p,
        Err(_) => {
            let p: (Vec<_>, _, _, u64, u64, u64, _) =
                serde_json::from_slice(b).context("corrupt: positions")?;
            (p.0, p.1, p.2, p.3, p.4, p.5, p.6, BTreeMap::new())
        }
    };
    let (p, limits, marks, stored, again, written, back, index) = p;
    t.index = index;
    ensure!(stored <= h.upto, "corrupt: what is stored is to come");
    (t.left.stored, t.left.again, t.left.written) = (stored, again, written);
    t.marks = Marks::from(marks);
    (t.left.limits, t.left.back) = (limits, back);
    t.commits(p);
    t.edition = crate::edition::load(g.bytes()?)?;
    h.count = serde_json::from_slice(g.bytes()?).context("corrupt: counts")?;
    Ok((h, t))
}

/// A snapshot read from its start on, and checked against its hash at its end.
struct Rows {
    f: BufReader<File>,
    hash: xxhash_rust::xxh3::Xxh3,
    head: Vec<u8>,
}

impl Rows {
    fn open(p: &Path) -> Result<Rows> {
        Rows::of(File::open(p)?).with_context(|| format!("corrupt: {}", p.display()))
    }
    fn of(f: File) -> Result<Rows> {
        let f = BufReader::with_capacity(1 << 18, f);
        let mut r = Rows {
            f,
            hash: xxhash_rust::xxh3::Xxh3::new(),
            head: vec![],
        };
        let mut m = [0; 8];
        r.exact(&mut m)?;
        ensure!(
            [SNAP, UNINDEXED, UNTIERED, UNWHOLE, UNCAPPED].contains(&&m),
            "corrupt: no snapshot this version reads"
        );
        r.head = r.part()?.context("corrupt: a snapshot with no head")?;
        Ok(r)
    }
    fn exact(&mut self, b: &mut [u8]) -> Result<()> {
        self.f
            .read_exact(b)
            .context("corrupt: a snapshot cut short")?;
        self.hash.update(b);
        Ok(())
    }
    /// The next part; none at the end, which is right by the hash.
    fn part(&mut self) -> Result<Option<Vec<u8>>> {
        let mut n = [0; 4];
        self.exact(&mut n)?;
        let n = u32::from_le_bytes(n);
        if n == NONE {
            let (want, mut got) = (self.hash.digest(), [0; 8]);
            self.f
                .read_exact(&mut got)
                .context("corrupt: a snapshot cut short")?;
            ensure!(
                want == u64::from_le_bytes(got) && self.f.read(&mut [0])? == 0,
                "corrupt: a damaged snapshot"
            );
            return Ok(None);
        }
        // (a length is not believed until its bytes are there)
        let mut b = vec![];
        (&mut self.f).take(n as u64).read_to_end(&mut b)?;
        ensure!(b.len() == n as usize, "corrupt: a snapshot cut short");
        self.hash.update(&b);
        Ok(Some(b))
    }
    /// The next row, with its stream's key.
    fn row(&mut self) -> Result<Option<(u128, Vec<u8>)>> {
        let Some(b) = self.part()? else {
            return Ok(None);
        };
        let mut g = Get(&b);
        g.u8()?;
        let k = xxhash_rust::xxh3::xxh3_128(g.bytes()?);
        Ok(Some((k, b)))
    }
}

/// The first entry that snapshot `p` counts on the log for, and its `SnapHead::old`.
pub fn oldest(p: &Path) -> Result<(u64, SnapHead)> {
    let (h, t) = get_head(&Rows::open(p)?.head)?;
    Ok((t.left.oldest, h))
}

/// The table as snapshot `p` has it.
pub fn load(p: &Path) -> Result<(SnapHead, Table)> {
    load_of(&File::open(p)?)
}

/// `load`, of a file that may have no name any more.
pub fn load_of(mut f: &File) -> Result<(SnapHead, Table)> {
    f.seek(SeekFrom::Start(0))?;
    let mut rows = Rows::of(f.try_clone()?)?;
    let (h, mut t) = get_head(&rows.head)?;
    while let Some((_, b)) = rows.row()? {
        t.put(get_row(&b, h.seg)?);
    }
    Ok((h, t))
}

/// Applies entry `b` (its bytes, `idx` its place), as the loop does: `each` op's outcome.
pub fn apply(
    t: &mut Table,
    idx: u64,
    b: &Bytes,
    show: &mut dyn FnMut(u32, &Rec),
    mut each: impl FnMut(&Table, &op::Op, u64, Done),
) -> Result<()> {
    let accept = u64_at(b, 0).context("corrupt: an entry cut short")?;
    let ops = op::ops(b, GROUP_HEAD).context("corrupt: an entry's ops")?;
    // (here, so that a snapshot says it as the node that cuts it does)
    if crate::core::clients(b) {
        t.left.written = idx;
    }
    for mut o in ops {
        let skip = match o.kind {
            Kind::Append => Some(0),
            Kind::Own => Some(9),
            _ => None,
        };
        let batch = skip
            .filter(|&s| s <= o.len)
            .map(|s| b.slice(o.at + s..o.at + o.len));
        let ident = batch.as_ref().map_or(0, op::ident);
        let done = match o.kind {
            Kind::Command => {
                let c = &b[o.at..o.at + o.len];
                // (what it opens or hides may be another by now: who serves feeds looks at them)
                t.marks.changes += 1;
                // (no later than what it goes by: rule `not_ahead`)
                let ms = t.stamp(idx, accept);
                let moving = t.edition.suspends(c);
                match moving.iter().find_map(|p| t.marks.refuses(p)) {
                    Some(why) => Done::Ruled(Err(why.into())),
                    None => Done::Ruled(t.edition.apply(c, (idx, ms))?),
                }
            }
            Kind::Recorded => {
                let (record, delete) = op::recorded(b, &o).context("corrupt: a delete's record")?;
                o = delete;
                let ms = t.stamp(idx, accept);
                // (a client's retry of a delete that was taken takes nothing, and records nothing:
                // only a delete that changes something is a change to record)
                let body = &b[o.at..o.at + o.len];
                let name = body.get(8..).and_then(|n| std::str::from_utf8(n).ok());
                let takes = u64_at(body, 0)
                    .zip(name)
                    .is_some_and(|(n, s)| t.takes_delete(s, n));
                if !takes {
                    t.apply((idx, accept), b, &o, ident, show)
                } else {
                    t.marks.changes += 1;
                    match t.edition.apply(&b[record], (idx, ms))? {
                        Ok(()) => t.apply((idx, accept), b, &o, ident, show),
                        no => Done::Ruled(no),
                    }
                }
            }
            _ => t.apply((idx, accept), b, &o, ident, show),
        };
        each(t, &o, ident, done);
    }
    Ok(())
}

/// The rows that ops are about, to be looked for: their keys, and prefixes of their names.
/// (Retention's touch none.)
#[derive(Default)]
struct Touched {
    keys: HashSet<u128>,
    under: Vec<String>,
}

impl Touched {
    fn by(&mut self, b: &[u8], o: &op::Op) {
        let body = &b[o.at..o.at + o.len];
        let one = |body: Option<&[u8]>| body.and_then(Head::of).map(|h| key(h.stream));
        match o.kind {
            Kind::Append => self.keys.extend(one(Some(body))),
            Kind::Own => self.keys.extend(one(body.get(9..))),
            Kind::Delete | Kind::Claim => {
                let name = body.get(8..).and_then(|n| std::str::from_utf8(n).ok());
                self.keys.extend(name.map(key));
            }
            Kind::Recorded => {
                if let Some((_, delete)) = op::recorded(b, o) {
                    self.by(b, &delete);
                }
            }
            Kind::Import => {
                let of = mv::import(body).into_iter().flat_map(|i| i.2);
                self.keys.extend(of.map(|c| key(c.stream)));
            }
            Kind::Move => {
                if let Ok(m) = serde_json::from_slice(body) {
                    let mut name = |n: &str| _ = self.keys.insert(key(n));
                    mv::touches(&m, &mut name, &mut self.under);
                }
            }
            // (the streams it indexes: `Table::indexed` indexes none whose row it does not have)
            Kind::Indexed => {
                let chunks = body
                    .get(16..)
                    .map(serde_json::from_slice::<Vec<(Box<str>, Chunk)>>);
                let of = chunks.and_then(Result::ok).into_iter().flatten();
                self.keys.extend(of.map(|(name, _)| key(&name)));
            }
            Kind::Commit | Kind::Drop | Kind::Command | Kind::Stored | Kind::Again | Kind::Full => {
            }
        }
    }
    fn has(&self, k: u128, row: &[u8]) -> Result<bool> {
        if self.keys.contains(&k) || self.under.is_empty() {
            return Ok(self.keys.contains(&k));
        }
        Ok(mv::under(&self.under, &Get(&row[1..]).str()?))
    }
}

/// Makes segment `h.seg` of the entries after the snapshot before it, through `h.upto`: its
/// index, then the file of what streams keep of the entries that the log lets go of next, then
/// the snapshot, which names it (rules `paired`, `unlink_by_snap`). The file in the middle may be of
/// any size: it is written while there is `room` for so many bytes more, and else the error is the
/// disk's, `StorageFull`, and all is as it was.
pub fn seal(
    dir: &Path,
    (store, segs): (&Store, &Segs),
    h: &SnapHead,
    room: &dyn Fn(u64) -> bool,
) -> Result<(Index, Option<Old>)> {
    let old = list(dir, "snap")?.into_iter().rfind(|&n| n < h.seg);
    ensure!(
        old.unwrap_or(0) + 1 == h.seg,
        "corrupt: no snapshot before {}",
        h.seg
    );
    let old = old.map(|n| name(dir, "snap", n));
    let (from, was, mut t) = match &old {
        Some(p) => {
            let (h, t) = get_head(&Rows::open(p)?.head)?;
            (h.upto + 1, h.old, t)
        }
        None => (1, 0, Table::new(1)),
    };
    let gone = t.left.oldest;
    // the rows the entries touch. (One entry in memory at a time, and each read twice: they are a
    // gigabyte together)
    let ops = |idx| {
        let e = store.whole(idx).context(Damaged(idx, vec![]))?;
        let e = e.with_context(|| format!("entry {idx} is not here"))?;
        let op = e.get_entry_type() == raft::eraftpb::EntryType::EntryNormal;
        anyhow::Ok(Some(e.data).filter(|b| op && !b.is_empty()))
    };
    let mut touched = Touched::default();
    for idx in from..=h.upto {
        let Some(b) = ops(idx)? else { continue };
        for o in op::ops(&b, GROUP_HEAD).context("corrupt: an entry's ops")? {
            touched.by(&b, &o);
        }
    }
    if let Some(p) = &old {
        let mut rows = Rows::open(p)?;
        while let Some((k, b)) = rows.row()? {
            if touched.has(k, &b)? {
                t.put(get_row(&b, h.seg - 1)?);
            }
        }
    }
    for idx in from..=h.upto {
        if let Some(b) = ops(idx)? {
            apply(&mut t, idx, &b, &mut |_, _| {}, |_, _, _, _| {})?;
        }
    }
    let mut order: Vec<(u128, u32)> = (0..)
        .zip(&t.streams)
        .map(|(i, s)| (key(&s.name), i))
        .collect();
    order.sort_unstable();
    let p = name(dir, "idx", h.seg);
    let index = |w: &mut dyn Write| write_index(w, (h.seg, from, h.upto), &t, &order);
    place(&p, index, |_| Ok(()))?;
    let mut kept = (was > 0).then(|| Old::open(dir, was)).transpose()?;
    let mut of = h.count.kept.clone();
    if t.left.oldest > gone || h.again {
        of.clear();
        let idx = list(dir, "idx")?.into_iter().filter(|&n| n <= h.seg);
        let idx = idx.map(|n| Index::open(&name(dir, "idx", n)));
        let mut idx = idx.collect::<Result<Vec<_>>>()?;
        // (one that waited at a gap is in a later index than its entry is)
        idx.retain(|i| i.to >= gone && i.least < t.left.oldest);
        // (the rows as they are after this segment, those it does not touch from the snapshot)
        let mut rows = old.as_deref().map(Rows::open).transpose()?;
        let mut last = None;
        let row = |k| {
            if let Ok(i) = order.binary_search_by_key(&k, |o| o.0) {
                return Ok(Some(t.streams[order[i].1 as usize].clone()));
            }
            while let Some(r) = &mut rows
                && last.as_ref().is_none_or(|(l, _)| *l < k)
            {
                let next = r.row()?;
                last = Some(next.context("corrupt: a stream of an index is in no snapshot")?);
            }
            let mine = last.as_ref().filter(|(l, _)| *l == k);
            Ok(mine.map(|(_, b)| get_row(b, h.seg)).transpose()?)
        };
        kept = crate::old::merge(
            (dir, room),
            h.seg,
            (kept.as_ref(), &idx, gone),
            (store, segs),
            &t,
            row,
            &mut |stream, n| Count::keep(&mut of, &h.count.shares, stream, n),
        )?;
    }
    if let Some(old) = &mut kept {
        old.of = of.clone();
    }
    let h = &SnapHead {
        old: kept.as_ref().map_or(0, |o| o.n),
        count: h.count.clone().keeping(of),
        ..h.clone()
    };
    let snap = name(dir, "snap", h.seg);
    let rows = |w: &mut dyn Write| {
        let mut hash = xxhash_rust::xxh3::Xxh3::new();
        let mut put = |b: &[u8]| {
            hash.update(b);
            w.write_all(b)
        };
        put(SNAP)?;
        let mut o = vec![];
        let part = |o: &mut Vec<u8>, put: &mut dyn FnMut(&[u8]) -> std::io::Result<()>| {
            put(&(o.len() as u32).to_le_bytes())?;
            put(o)?;
            o.clear();
            std::io::Result::Ok(())
        };
        put_head(&mut o, h, &t);
        part(&mut o, &mut put)?;
        let mut new = order.iter().peekable();
        let mut rows = old.as_deref().map(Rows::open).transpose()?;
        while let Some((k, mut b)) = rows.as_mut().map_or(Ok(None), Rows::row)? {
            while let Some(&(_, i)) = new.next_if(|n| n.0 < k) {
                put_row(&mut o, &t.streams[i as usize]);
                part(&mut o, &mut put)?;
            }
            if let Some(&(_, i)) = new.next_if(|n| n.0 == k) {
                b.clear();
                put_row(&mut b, &t.streams[i as usize]);
            }
            part(&mut b, &mut put)?;
        }
        for &(_, i) in new {
            put_row(&mut o, &t.streams[i as usize]);
            part(&mut o, &mut put)?;
        }
        put(&NONE.to_le_bytes())?;
        w.write_all(&hash.digest().to_le_bytes())?;
        Ok(())
    };
    place(&snap, rows, |_| Ok(())).inspect_err(|_| {
        // (tried again, it is made beside what there was: this one more would find no room)
        if h.old != was {
            _ = std::fs::remove_file(name(dir, "old", h.old));
        }
    })?;
    // (a power loss would bring them back, for the next start to remove)
    let was = (was != h.old && was > 0).then(|| name(dir, "old", was));
    remove(old.into_iter().chain(was))?;
    Ok((Index::open(&p)?, kept))
}

/// A directory of `DIR` bytes a stream, each its key first, in their order, read from its start on.
pub struct Dir<'a> {
    r: BufReader<At<'a>>,
    left: u32,
    head: Option<(u128, [u8; DIR])>,
}

struct At<'a>(&'a File, u64);

impl Read for At<'_> {
    fn read(&mut self, b: &mut [u8]) -> std::io::Result<usize> {
        let n = self.0.read_at(b, self.1)?;
        self.1 += n as u64;
        Ok(n)
    }
}

impl<'a> Dir<'a> {
    pub fn new(f: &'a File, at: u64, streams: u32) -> Dir<'a> {
        Dir {
            r: BufReader::with_capacity(1 << 16, At(f, at)),
            left: streams,
            head: None,
        }
    }
    /// The next stream's key.
    pub fn key(&mut self) -> Result<Option<u128>> {
        if self.head.is_none() && self.left > 0 {
            let mut d = [0; DIR];
            self.r.read_exact(&mut d)?;
            self.left -= 1;
            self.head = Some((u128::from_le_bytes(d[..16].try_into()?), d));
        }
        Ok(self.head.map(|h| h.0))
    }
    pub fn head(&mut self) -> Result<Option<(u128, [u8; DIR])>> {
        self.key()?;
        Ok(self.head.take())
    }
    /// The next, if it is stream `k`'s.
    pub fn take(&mut self, k: u128) -> Result<Option<[u8; DIR]>> {
        match self.key()? == Some(k) {
            true => Ok(self.head()?.map(|h| h.1)),
            false => Ok(None),
        }
    }
}

/// Stream `k` in the directory of `streams` at `at` of `f`.
pub fn find(f: &File, at: u64, streams: u32, k: u128) -> Result<Option<[u8; DIR]>> {
    let (mut lo, mut hi, mut d) = (0, streams, [0; DIR]);
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        f.read_exact_at(&mut d, at + mid as u64 * DIR as u64)?;
        match u128::from_le_bytes(d[..16].try_into()?).cmp(&k) {
            std::cmp::Ordering::Less => lo = mid + 1,
            std::cmp::Ordering::Greater => hi = mid,
            std::cmp::Ordering::Equal => return Ok(Some(d)),
        }
    }
    Ok(None)
}

fn write_index(
    w: &mut dyn Write,
    (seg, from, to): (u32, u64, u64),
    t: &Table,
    order: &[(u128, u32)],
) -> Result<()> {
    let mut b = IDX.to_vec();
    let recs = &t.fill.recs;
    b.extend(seg.to_le_bytes());
    let streams = order
        .iter()
        .filter(|(_, i)| t.streams[*i as usize].tail.0 == seg);
    // (a deleted stream's records are in no row's chain, and in no index)
    b.extend((streams.clone().count() as u32).to_le_bytes());
    put_u64s(&mut b, &[from, to]);
    let (mut dir, mut n, mut events, mut bytes) = (vec![], 0u32, 0u64, 0u64);
    let (mut body, mut least) = (vec![], u64::MAX);
    for &(k, i) in streams {
        let (mut at, mut mine) = (t.streams[i as usize].tail, vec![]);
        while at.0 == seg {
            mine.push(recs[at.1 as usize]);
            at = recs[at.1 as usize].prev;
        }
        let start = body.len();
        mine.iter().rev().for_each(|r| put_rec(&mut body, r));
        dir.extend(k.to_le_bytes());
        let d = dir.len();
        [n, mine.len() as u32, at.0]
            .iter()
            .for_each(|x| dir.extend(x.to_le_bytes()));
        let crc = crc32c::crc32c_append(crc32c::crc32c(&dir[d - 16..]), &body[start..]);
        dir.extend(crc.to_le_bytes());
        n += mine.len() as u32;
        least = mine.iter().map(|r| r.idx).fold(least, u64::min);
        events += mine.iter().map(|r| r.count as u64).sum::<u64>();
        bytes += mine.iter().map(|r| r.len as u64).sum::<u64>();
    }
    put_u64s(&mut b, &[n as u64, events, bytes, least]);
    let crc = crc32c::crc32c(&b);
    b.extend(crc.to_le_bytes());
    b.resize(IDX_HEAD as usize, 0);
    w.write_all(&b)?;
    w.write_all(&body)?;
    w.write_all(&dir)?;
    Ok(())
}

/// What an index says of itself: its first `IDX_HEAD` bytes.
struct IdxHead {
    seg: u32,
    streams: u32,
    from: u64,
    to: u64,
    batches: u64,
    events: u64,
    bytes: u64,
    least: u64,
}

fn idx_head(b: &[u8; IDX_HEAD as usize]) -> Result<IdxHead, Unread> {
    if &b[..8] != IDX {
        return Err(Unread("corrupt: no index this version reads"));
    }
    if u32_at(b, 64) != Some(crc32c::crc32c(&b[..64])) {
        return Err(Unread("corrupt: a damaged index"));
    }
    let mut g = Get(&b[8..64]);
    Ok(IdxHead {
        seg: g.u32()?,
        streams: g.u32()?,
        from: g.u64()?,
        to: g.u64()?,
        batches: g.u64()?,
        events: g.u64()?,
        bytes: g.u64()?,
        least: g.u64()?,
    })
}

/// A stream's place in an index of `batches` records and of segment `seg`, from its directory
/// entry (past its key): its first record, how many, the segment with those before them, and the
/// checksum of entry and records.
fn dir_ent(d: &[u8; DIR], batches: u64, seg: u32) -> Result<(u32, u32, u32, u32), Unread> {
    let mut g = Get(&d[16..]);
    let (start, n, prev, crc) = (g.u32()?, g.u32()?, g.u32()?, g.u32()?);
    if start as u64 + n as u64 > batches || prev >= seg {
        return Err(Unread("corrupt: a damaged index"));
    }
    Ok((start, n, prev, crc))
}

/// A segment's index, open.
#[derive(Debug)]
pub struct Index {
    file: File,
    pub path: PathBuf,
    pub seg: u32,
    pub from: u64,
    pub to: u64,
    /// The first entry that holds a batch of these: before `from`, if it waited at a gap.
    pub least: u64,
    streams: u32,
    pub batches: u64,
    pub events: u64,
    pub bytes: u64,
}

impl Index {
    pub fn open(p: &Path) -> Result<Index> {
        let file = File::open(p)?;
        let mut b = [0; IDX_HEAD as usize];
        file.read_exact_at(&mut b, 0)
            .context("corrupt: an index cut short")?;
        let h = idx_head(&b).with_context(|| format!("corrupt: {}", p.display()))?;
        let i = Index {
            file,
            path: p.into(),
            seg: h.seg,
            from: h.from,
            to: h.to,
            least: h.least,
            streams: h.streams,
            batches: h.batches,
            events: h.events,
            bytes: h.bytes,
        };
        let len = i
            .batches
            .checked_mul(REC as u64)
            .and_then(|b| b.checked_add(IDX_HEAD + i.streams as u64 * DIR as u64));
        ensure!(
            len == Some(i.file.metadata()?.len()),
            "corrupt: {} cut short",
            p.display()
        );
        Ok(i)
    }

    fn dir_at(&self) -> u64 {
        IDX_HEAD + self.batches * REC as u64
    }

    /// Whether all of it reads.
    pub fn check(&self) -> Result<()> {
        let mut dir = self.dir();
        while let Some((_, d)) = dir.head()? {
            self.part(&d)?;
        }
        Ok(())
    }

    pub fn dir(&self) -> Dir<'_> {
        Dir::new(&self.file, self.dir_at(), self.streams)
    }

    /// The stream's records here, in their order, and the segment with those before them.
    pub fn records(&self, stream: &str) -> Result<(Vec<Rec>, u32)> {
        let d = find(&self.file, self.dir_at(), self.streams, key(stream))?;
        let lacks = || format!("corrupt: {} lacks stream {stream:?}", self.path.display());
        self.part(&d.with_context(lacks)?)
    }

    pub fn part(&self, d: &[u8; DIR]) -> Result<(Vec<Rec>, u32)> {
        let (start, n, prev, crc) = dir_ent(d, self.batches, self.seg)
            .with_context(|| format!("corrupt: {}", self.path.display()))?;
        let bad = || format!("corrupt: a damaged index {}", self.path.display());
        let mut b = vec![0; n as usize * REC];
        self.file
            .read_exact_at(&mut b, IDX_HEAD + start as u64 * REC as u64)?;
        ensure!(
            crc == crc32c::crc32c_append(crc32c::crc32c(&d[..28]), &b),
            bad()
        );
        let mut g = Get(&b);
        let recs = (0..n).map(|_| get_rec(&mut g)).collect::<Result<_, _>>()?;
        Ok((recs, prev))
    }
}

/// Batches of an entry that a peer had and this node could not read: bytes, and where they were in
/// the entry; for the streams that were asked for, or for all.
#[derive(Default)]
struct Mended {
    whole: bool,
    of: BTreeSet<String>,
    parts: Vec<(u32, Bytes)>,
}

/// The segments a reader looks in, on any thread: those with an index, and the one whose index
/// is being written, still in memory.
#[derive(Clone, Default)]
pub struct Segs(Arc<RwLock<SegsIn>>);

#[derive(Default)]
struct SegsIn {
    /// What streams keep of the entries before those.
    old: Option<Arc<Old>>,
    done: BTreeMap<u32, Arc<Index>>,
    sealing: Option<Arc<Fill>>,
    /// Entries that do not read here, as a peer had them: pieces, by where each begins. In the next
    /// file of what is kept, they are in place again.
    mended: BTreeMap<u64, Mended>,
}

pub enum Seg {
    Index(Arc<Index>),
    Fill(Arc<Fill>),
}

impl Segs {
    /// The files of snapshot `h`, whose log begins at entry `oldest`.
    pub fn open(dir: &Path, h: &SnapHead, oldest: u64) -> Result<Segs> {
        let (upto, mut s) = (h.seg, SegsIn::default());
        // (what a crash left: files half made, and those that the newest snapshot takes the place of)
        let mut gone = vec![];
        for e in std::fs::read_dir(dir)? {
            let p = e?.path();
            let is = |kind| {
                p.file_name()
                    .is_some_and(|n| n.to_string_lossy().starts_with(kind))
            };
            if p.extension().is_some_and(|x| x == "tmp") && ["idx-", "old-", "snap-"].iter().any(is)
            {
                gone.push(p);
            }
        }
        for (kind, there) in [("old", h.old), ("snap", h.seg)] {
            for n in list(dir, kind)?.into_iter().filter(|&n| n != there) {
                gone.push(name(dir, kind, n));
            }
        }
        if h.old > 0 {
            s.old = Some(Arc::new(Old::open(dir, h.old)?));
        }
        for n in list(dir, "idx")? {
            // (one past the newest snapshot: a crash came between the two files)
            match n <= upto {
                true => {
                    _ = s
                        .done
                        .insert(n, Arc::new(Index::open(&name(dir, "idx", n))?))
                }
                false => gone.push(name(dir, "idx", n)),
            }
        }
        remove(gone)?;
        // (a reader takes a segment without an index for one that retention took)
        let mut next = oldest.max(1);
        for i in s.done.values().filter(|i| i.to >= oldest) {
            next = if i.from <= next { i.to + 1 } else { next };
        }
        ensure!(
            next > h.upto,
            "corrupt: no index has entry {next}, and a snapshot goes to {}",
            h.upto
        );
        Ok(Segs(Arc::new(RwLock::new(s))))
    }
    pub fn sealing(&self, f: Arc<Fill>) {
        self.0.write().sealing = Some(f);
    }
    /// Whether a segment's files are being written.
    pub fn being_sealed(&self) -> bool {
        self.0.read().sealing.is_some()
    }
    pub fn sealed(&self, (i, old): (Index, Option<Old>)) {
        let mut s = self.0.write();
        // (the file as it was has them damaged still)
        if s.old.as_ref().map(|o| o.n) != old.as_ref().map(|o| o.n) {
            s.mended.clear();
        }
        s.old = old.map(Arc::new);
        s.done.insert(i.seg, Arc::new(i));
        s.sealing = None;
    }
    /// Segment `n`; none if retention took it.
    pub fn get(&self, n: u32) -> Option<Seg> {
        let s = self.0.read();
        match s.sealing.as_ref().filter(|f| f.seg == n) {
            Some(f) => Some(Seg::Fill(f.clone())),
            None => s.done.get(&n).cloned().map(Seg::Index),
        }
    }
    /// Those that are written.
    pub fn indexes(&self) -> Vec<Arc<Index>> {
        self.0.read().done.values().cloned().collect()
    }
    /// Where what is in no segment any more is: to be looked in after them (rule `log_then_old`).
    pub fn old(&self) -> Option<Arc<Old>> {
        self.0.read().old.clone()
    }
    /// What a peer has of entry `idx` for `streams`: of those alone, for it was asked for no other.
    pub fn mend(&self, idx: u64, streams: Vec<String>, parts: Vec<(u32, Bytes)>) {
        let mut s = self.0.write();
        let m = s.mended.entry(idx).or_default();
        m.of.extend(streams);
        m.parts.extend(parts);
    }
    /// All of entry `idx`, as a peer has it.
    pub fn mend_whole(&self, idx: u64, data: Bytes) {
        let (whole, of, parts) = (true, BTreeSet::new(), vec![(0, data)]);
        let m = Mended { whole, of, parts };
        self.0.write().mended.insert(idx, m);
    }
    /// Whether a peer answered for `stream`'s batches in entry `idx`.
    pub fn mends(&self, idx: u64, stream: &str) -> bool {
        let s = self.0.read();
        let m = s.mended.get(&idx);
        m.is_some_and(|m| m.whole || m.of.contains(stream))
    }
    /// Batch `r` of `stream` as a peer had it, if it was asked for: none if it had it no more.
    pub fn mended(&self, stream: &str, r: &Rec) -> Option<Option<Bytes>> {
        let s = self.0.read();
        let m = s.mended.get(&r.idx);
        let m = m.filter(|m| m.whole || m.of.contains(stream))?;
        let of = m.parts.iter().filter(|p| p.0 <= r.off);
        let of = of.max_by_key(|p| p.0).and_then(|(at, b)| {
            let at = (r.off - at) as usize;
            b.get(at..at + r.len as usize)?;
            Some(b.slice(at..at + r.len as usize))
        });
        Some(of.filter(|b| op::ident(b) == r.ident))
    }
    /// What this node keeps of entry `idx` for `streams`. None if some of it does not read.
    pub fn kept(&self, idx: u64, streams: &[String]) -> Result<Option<Vec<(u32, Bytes)>>> {
        let (Some(o), mut all) = (self.old(), vec![]) else {
            return Ok(Some(vec![]));
        };
        for s in streams {
            let recs = o.records(s)?;
            for r in recs.iter().filter(|r| r.0.idx == idx) {
                let Some(b) = o.batch(r)? else {
                    return Ok(None);
                };
                all.push((r.0.off, b));
            }
        }
        Ok(Some(all))
    }
    pub fn old_len(&self) -> u64 {
        self.0.read().old.as_ref().map_or(0, |o| o.len)
    }
    /// Of it, what streams keep past the log.
    pub fn kept_len(&self) -> u64 {
        self.0.read().old.as_ref().map_or(0, |o| o.len - o.new)
    }
    /// Those whose every entry is below `oldest` go. A reader that has one open reads it still.
    pub fn drop_to(&self, oldest: u64) -> Result<()> {
        let mut s = self.0.write();
        let mut gone = None;
        while let Some(e) = s.done.first_entry().filter(|e| e.get().to < oldest) {
            std::fs::remove_file(&e.get().path)?;
            gone = Some(e.remove().path.clone());
        }
        gone.map_or(Ok(()), |p| sync_dir(&p))
    }
    /// The batches, events and bytes of the segments with an index.
    pub fn held(&self) -> (u64, u64, u64) {
        let s = self.0.read();
        let f = s.sealing.iter().flat_map(|f| &f.recs);
        let old = |o: &Arc<Old>| (o.batches, o.events, o.len);
        let f = f.fold(s.old.as_ref().map_or((0, 0, 0), old), |a, r| {
            (a.0 + 1, a.1 + r.count as u64, a.2 + r.len as u64)
        });
        (s.done.values()).fold(f, |a, i| (a.0 + i.batches, a.1 + i.events, a.2 + i.bytes))
    }
}

#[cfg(test)]
mod model {
    use super::*;
    use crate::table::model_table::{Do, STREAMS, encode, step};
    use crate::wal::Wal;
    use proptest::prelude::*;
    use raft::eraftpb::Entry;

    /// The stream of a client's op.
    fn about<'a>(b: &'a [u8], o: &op::Op) -> Option<&'a str> {
        let body = &b[o.at..o.at + o.len];
        match o.kind {
            Kind::Append => Head::of(body).map(|h| h.stream),
            Kind::Own => Head::of(body.get(9..)?).map(|h| h.stream),
            _ => std::str::from_utf8(body.get(8..)?).ok(),
        }
    }

    /// Why: a node that restarts counts what its streams keep by its snapshot. Were the snapshot to
    /// have what was kept before the seal, a tenant would be charged for what it no longer keeps, or
    /// not for what it does, till the next seal.
    #[test]
    fn a_snapshot_counts_what_is_kept_after_its_seal() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = leader0_storage::Config {
            segment_size: 1 << 20,
            spares: 0,
            ..leader0_storage::Config::new(dir.path().join("log"))
        };
        let mut wal = Wal::open(cfg, ConfState::default(), (0, 0)).unwrap();
        let mut oldest = 0;
        let put = |s, first| Do::Append {
            s,
            w: 0,
            epoch: 1,
            first,
            n: 1,
            salt: 0,
        };
        let gone = Do::Drop {
            archive: false,
            rest: true,
            back: 0,
            most: [Some(9999); 2],
            ages: [99; 2],
            halved: 0,
        };
        for (i, d) in [put(0, 0), put(1, 0), put(0, 1), gone]
            .into_iter()
            .enumerate()
        {
            let data = encode(&d, |_| 0, i as u64 + 1, &mut oldest).into();
            wal.write(
                &[Entry {
                    index: i as u64 + 1,
                    term: 1,
                    data,
                    ..Entry::default()
                }],
                None,
                0,
                false,
            )
            .unwrap();
        }
        let mut h = SnapHead {
            seg: 1,
            upto: 4,
            term: 1,
            ..Default::default()
        };
        h.count.kept = [("before".to_string(), 7)].into();
        let (_, old) = seal(dir.path(), (&wal.store, &Segs::default()), &h, &|_| true).unwrap();
        let of = old.expect("streams keep what was dropped").of;
        assert!(!of.is_empty());
        let snap = get_head(&Rows::open(&name(dir.path(), "snap", 1)).unwrap().head)
            .unwrap()
            .0;
        assert_eq!(snap.count.kept, of);
    }

    /// Why: a file a start removes (one half made, a snapshot that a newer one took the place of,
    /// an index past the newest snapshot) is removed for good: a power loss after the start must
    /// not bring it back ("Directory entries are durable").
    #[test]
    fn what_a_start_removes_a_power_loss_does_not_bring_back() {
        let dir = tempfile::tempdir().unwrap();
        let gone = [
            "idx-00000001.tmp",
            "snap-00000003",
            "old-00000002",
            "idx-00000005",
        ];
        for n in gone {
            std::fs::write(dir.path().join(n), b"x").unwrap();
        }
        std::fs::File::open(dir.path()).unwrap().sync_all().unwrap();
        let r = crate::disk::Recorder::new(dir.path());
        Segs::open(dir.path(), &SnapHead::default(), 0).unwrap();
        assert_eq!(r.differs(), None);
        let mut rng = rand::SeedableRng::seed_from_u64(0);
        let i = r.now().lost(crate::disk::Order::Any, 0.0, &mut rng);
        for n in gone {
            assert!(
                !i.contains_key(Path::new(n)),
                "{n} is back after a power loss"
            );
        }
    }

    /// A row but for what only the node that filled a segment knows: a record's place in it.
    fn same(s: &Stream) -> Stream {
        let mut s = s.clone();
        s.tail.1 = NONE;
        for l in s.logs.iter_mut() {
            l.held.values_mut().for_each(|r| r.prev = (0, NONE));
        }
        s
    }

    fn chain(t: &Table, segs: &Segs, name: &str) -> Vec<(u64, u64, u64)> {
        let mut out = vec![];
        let mut at = t.get(name).map_or((0, 0), |s| s.tail);
        while at.0 != 0 {
            let f = match at.0 == t.fill.seg {
                true => None,
                false => match segs.get(at.0) {
                    None => break,
                    Some(Seg::Fill(f)) => Some(f),
                    Some(Seg::Index(i)) => {
                        let (recs, prev) = i.records(name).unwrap();
                        out.extend(recs.iter().rev().map(|r| (r.seen, r.first, r.ident)));
                        at = (prev, 0);
                        continue;
                    }
                },
            };
            let r = f.as_deref().unwrap_or(&t.fill).recs[at.1 as usize];
            out.push((r.seen, r.first, r.ident));
            at = r.prev;
        }
        out
    }

    proptest! {
        #![proptest_config(ProptestConfig { cases: 128, ..Default::default() })]
        /// Why: a node starts again from its newest snapshot and the entries after it, and reads
        /// through the indexes: both must say what the table that took the entries one by one
        /// says (`Held`, `SameFiles` of the Files model), wherever it was cut or restarted.
        #[test]
        fn a_restart_from_the_files_is_the_table_that_ran_on(
            steps in prop::collection::vec((step(), any::<bool>()), 1..60),
        ) {
            let dir = tempfile::tempdir().unwrap();
            let cfg = leader0_storage::Config { segment_size: 1 << 20, spares: 0, ..leader0_storage::Config::new(dir.path().join("log")) };
            let mut wal = Wal::open(cfg, ConfState::default(), (0, 0)).unwrap();
            let mut segs = Segs::default();
            let mut all = Table::new(1);
            let mut kept: BTreeMap<&str, Vec<(u64, u64, u64)>> = BTreeMap::new();
            let (mut idx, mut oldest) = (0, 0);
            for (d, seal_now) in steps {
                if let Do::Cut = d {
                    if idx == 0 || all.fill.seg > 1 && load(&name(dir.path(), "snap", all.fill.seg - 1)).unwrap().0.upto == idx {
                        continue;
                    }
                    let f = Arc::new(all.cut());
                    segs.sealing(f.clone());
                    for s in STREAMS { chain(&all, &segs, s); }
                    let h = SnapHead { seg: f.seg, upto: idx, term: 1, conf: ConfState { voters: vec![1, 2, 3], ..Default::default() }, old: 0, again: false, count: Default::default() };
                    segs.sealed(seal(dir.path(), (&wal.store, &segs), &h, &|_| true).unwrap());
                    segs.drop_to(oldest).unwrap();
                    let (got, t) = load(&name(dir.path(), "snap", f.seg)).unwrap();
                    // (what the files alone say)
                    prop_assert_eq!(&SnapHead { old: 0, count: Default::default(), ..got.clone() }, &h);
                    prop_assert_eq!(t.streams.len(), all.streams.len());
                    for s in &all.streams {
                        prop_assert_eq!(same(t.get(&s.name).unwrap()), same(s));
                    }
                    prop_assert_eq!(&t.left, &all.left);
                    prop_assert!(t.positions(None).eq(all.positions(None)));
                    if seal_now {
                        // the node starts again
                        all = t;
                        segs = Segs::open(dir.path(), &got, all.left.oldest).unwrap();
                    }
                    continue;
                }
                idx += 1;
                let len = |s: usize| all.get(STREAMS[s]).and_then(|s| s.own.as_ref()).map_or(0, |o| o.len);
                let b: Bytes = encode(&d, len, idx, &mut oldest).into();
                wal.write(&[Entry { index: idx, term: 1, data: b.clone(), ..Entry::default() }], None, 0, false).unwrap();
                let mut new = vec![];
                apply(&mut all, idx, &b, &mut |s, r| new.push((s, *r)), |_, o, _, done| {
                    if let (Kind::Delete, crate::table::Done::Deleted(1..)) = (o.kind, done) {
                        kept.remove(about(&b, o).unwrap());
                    }
                }).unwrap();
                for (s, r) in new {
                    let name = STREAMS.into_iter().find(|n| all.find(n) == Some(s)).unwrap();
                    kept.entry(name).or_default().push((r.seen, r.first, r.ident));
                }
                for s in STREAMS {
                    let want: Vec<_> = kept.get(s).into_iter().flatten().rev().copied().collect();
                    let got = chain(&all, &segs, s);
                    let (live, gone): (Vec<_>, Vec<_>) = want.iter().copied().partition(|r| r.0 >= oldest);
                    prop_assert!(got.starts_with(&live), "{:?} lacks some of {:?}", got, live);
                    prop_assert!(got.len() <= live.len() + gone.len());
                }
            }
        }

        /// Why: a build before this one says less in the same places. Its files are refused by name,
        /// and not read as others, nor called damaged.
        #[test]
        fn files_of_an_older_build_are_refused_by_name(of in 0usize..4, more in prop::collection::vec(any::<u8>(), 200..300)) {
            let dir = tempfile::tempdir().unwrap();
            let (kind, magic) = [("snap", b"L0CSNP17"), ("snap", b"L0CSNP21"), ("idx", b"L0CIDX02"), ("old", b"L0COLD01")][of];
            let p = name(dir.path(), kind, 1);
            let mut b = more;
            // (that of what is kept has its head at its end)
            let at = if kind == "old" { b.len() - crate::old::TAIL as usize } else { 0 };
            b[at..at + 8].copy_from_slice(magic);
            std::fs::write(&p, b).unwrap();
            let e = match kind {
                "snap" => load(&p).err(),
                "idx" => Index::open(&p).err(),
                _ => Old::open(dir.path(), 1).err(),
            };
            let e = format!("{:#}", e.unwrap());
            prop_assert!(e.contains("this version reads"), "{}", e);
        }

        /// Why: a build of before the cap on writer logs would read a snapshot that has one as if
        /// it had none, and take batches that the others refuse: it is to refuse the file by name.
        /// Its own snapshots have no cap to lose, and are read, so its nodes need no empty disk.
        #[test]
        fn a_snapshot_with_a_cap_is_not_one_of_before(cap in prop::option::of(0u64..20_000), upto in 1u64..1000) {
            let dir = tempfile::tempdir().unwrap();
            let p = name(dir.path(), "snap", 1);
            let put = |magic: &[u8], logs| {
                let mut t = Table::new(2);
                t.left.limits.push((1, crate::table::Limits { logs, ..Default::default() }));
                let mut head = vec![];
                put_head(&mut head, &SnapHead { seg: 1, upto, term: 1, ..Default::default() }, &t);
                let mut b = magic.to_vec();
                put_bytes(&mut b, &head);
                b.extend(NONE.to_le_bytes());
                b.extend(xxhash_rust::xxh3::xxh3_64(&b).to_le_bytes());
                std::fs::write(&p, b).unwrap();
                load(&p).map(|(h, t)| (h.upto, t.left.limits))
            };
            let says = |logs| (upto, vec![(1, crate::table::Limits { logs, ..Default::default() })]);
            prop_assert_ne!(SNAP, UNCAPPED);
            prop_assert_eq!(put(SNAP, cap).unwrap(), says(cap));
            prop_assert_eq!(put(UNCAPPED, None).unwrap(), says(None));
            prop_assert_eq!(put(UNWHOLE, cap).unwrap(), says(cap));
            prop_assert_eq!(put(UNTIERED, cap).unwrap(), says(cap));
            prop_assert_eq!(put(UNINDEXED, cap).unwrap(), says(cap));
            for magic in [b"L0CSNP24", b"L0CSNP30"] {
                let e = format!("{:#}", put(magic, cap).unwrap_err());
                prop_assert!(e.contains("no snapshot this version reads"), "{}", e);
            }
        }

        /// Why: a snapshot and an index are bytes off a disk: one that is damaged is refused,
        /// wherever the damage is, and never read as another table.
        #[test]
        fn damage_is_refused(at in any::<prop::sample::Index>(), bit in 0u8..8, cut: bool) {
            let dir = tempfile::tempdir().unwrap();
            let cfg = leader0_storage::Config { segment_size: 1 << 20, spares: 0, ..leader0_storage::Config::new(dir.path().join("log")) };
            let mut wal = Wal::open(cfg, ConfState::default(), (0, 0)).unwrap();
            let mut oldest = 0;
            let put = |s, first| Do::Append { s, w: 0, epoch: 1, first, n: 1, salt: 0 };
            let gone = Do::Drop { archive: false, rest: true, back: 0, most: [Some(9999); 2], ages: [99; 2], halved: 0 };
            for (i, d) in [put(0, 0), put(1, 0), put(0, 1), gone].into_iter().enumerate() {
                let data = encode(&d, |_| 0, i as u64 + 1, &mut oldest).into();
                wal.write(&[Entry { index: i as u64 + 1, term: 1, data, ..Entry::default() }], None, 0, false).unwrap();
            }
            let (_, old) = seal(dir.path(), (&wal.store, &Segs::default()), &SnapHead { seg: 1, upto: 4, term: 1, ..Default::default() }, &|_| true).unwrap();
            prop_assert_eq!(old.map(|o| (o.batches, o.events)), Some((3, 3)));
            for kind in ["snap", "idx", "old"] {
                let p = name(dir.path(), kind, 1);
                let mut b = std::fs::read(&p).unwrap();
                let i = at.index(b.len());
                // (padding)
                if kind == "idx" && (68..72).contains(&i) || kind == "old" && i + 12 >= b.len() { continue; }
                match cut {
                    true => b.truncate(i),
                    false => b[i] ^= 1 << bit,
                }
                std::fs::write(&p, &b).unwrap();
                match kind {
                    "snap" => prop_assert!(load(&p).is_err()),
                    "old" => {
                        let all = |o: Old| STREAMS.iter().try_for_each(|s| {
                            o.records(s)?.iter().try_for_each(|r| o.batch(r)?.map(|_| ()).context("damaged"))
                        });
                        prop_assert!(Old::open(dir.path(), 1).and_then(all).is_err(), "byte {i}");
                    }
                    _ => {
                        let r = Index::open(&p).and_then(|x| STREAMS.iter().try_for_each(|s| x.records(s).map(|_| ())));
                        prop_assert!(r.is_err(), "byte {i}");
                    }
                }
            }
        }
    }

    /// Why: a file is made beside the one it takes the place of: one that does not come whole, for
    /// want of room or for an error, leaves the old one, and none of itself.
    #[test]
    fn a_file_comes_whole_or_not_at_all() {
        let dir = tempfile::tempdir().unwrap();
        let (at, tmp) = (dir.path().join("x"), dir.path().join("x.tmp"));
        let left = std::cell::Cell::new(5u64 << 20);
        let room = |n| left.replace(left.get().saturating_sub(n)) > n;
        let write = |w: &mut dyn Write| Ok(w.write_all(&vec![7; 3 << 20])?);
        place_if(&room, &at, write, |_| Ok(())).unwrap();
        let e = place_if(&room, &at, write, |_| Ok(())).unwrap_err();
        let kind = e.downcast_ref::<std::io::Error>().map(|e| e.kind());
        assert_eq!(kind, Some(std::io::ErrorKind::StorageFull));
        assert!(!tmp.exists());
        assert!(place(&at, write, |_| anyhow::bail!("later")).is_err());
        assert!(!tmp.exists());
        assert_eq!(std::fs::read(&at).unwrap().len(), 3 << 20);
    }

    /// Why: a node on a short disk starts again with what a crash left of files half made. Nothing
    /// else takes them away, and with them there it may have no room to make the next.
    #[test]
    fn a_start_takes_away_what_a_crash_left() {
        let dir = tempfile::tempdir().unwrap();
        let of = |kind, n| name(dir.path(), kind, n);
        let tmp = [("snap", 7), ("old", 8), ("idx", 8)];
        let mut left = tmp
            .map(|(kind, n)| of(kind, n).with_extension("tmp"))
            .to_vec();
        left.extend([of("old", 6), of("snap", 6)]);
        let there = [of("snap", 7), dir.path().join("log.tmp")];
        for f in left.iter().chain(&there) {
            std::fs::write(f, "x").unwrap();
        }
        let h = SnapHead {
            seg: 7,
            ..SnapHead::default()
        };
        Segs::open(dir.path(), &h, 1).unwrap();
        for f in left {
            assert!(!f.exists(), "{}", f.display());
        }
        assert!(there.iter().all(|f| f.exists()));
    }

    /// Why: what a peer is told of what is kept is all of it or nothing: a part of it would be
    /// taken for all.
    #[test]
    fn what_is_kept_is_given_whole_or_not_at_all() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = leader0_storage::Config::new(dir.path().join("log"));
        let mut wal = Wal::open(cfg, ConfState::default(), (0, 0)).unwrap();
        let (segs, mut t, mut oldest) = (Segs::default(), Table::new(1), 0);
        let one = Do::Append {
            s: 0,
            w: 0,
            epoch: 1,
            first: 0,
            n: 1,
            salt: 0,
        };
        let gone = Do::Drop {
            archive: false,
            rest: true,
            back: 0,
            most: [Some(9999); 2],
            ages: [99; 2],
            halved: 0,
        };
        let mut of = 0;
        for (i, d) in (1..).zip([one, gone]) {
            let b: Bytes = encode(&d, |_| 0, i, &mut oldest).into();
            wal.write(
                &[Entry {
                    index: i,
                    term: 1,
                    data: b.clone(),
                    ..Entry::default()
                }],
                None,
                0,
                false,
            )
            .unwrap();
            apply(&mut t, i, &b, &mut |_, r| of = r.idx, |_, _, _, _| {}).unwrap();
        }
        // (a snapshot that finds no room is tried again, and what is kept with it)
        let snap = name(dir.path(), "snap", 1).with_extension("tmp");
        std::fs::create_dir(&snap).unwrap();
        let h = SnapHead {
            seg: 1,
            upto: 2,
            term: 1,
            ..SnapHead::default()
        };
        assert!(seal(dir.path(), (&wal.store, &segs), &h, &|_| true).is_err());
        assert!(!name(dir.path(), "old", 1).exists());
        std::fs::remove_dir(&snap).unwrap();
        // (a peer that had let go of the entry had none of it: as here, soon)
        let none = Segs::default();
        none.mend(of, vec!["a".into()], vec![]);
        let other = tempfile::tempdir().unwrap();
        let h = SnapHead {
            seg: 1,
            upto: 2,
            term: 1,
            ..SnapHead::default()
        };
        let made = seal(other.path(), (&wal.store, &none), &h, &|_| true).unwrap();
        assert_eq!(made.1.map(|o| o.batches), Some(1));
        let names = ["a".to_string()];
        assert_eq!(segs.kept(of, &names).unwrap(), Some(vec![]));
        // (counted while its index is made, too)
        let f = Arc::new(t.cut());
        segs.sealing(f.clone());
        assert_eq!((segs.held().0, segs.held().1), (1, 1));
        let h = SnapHead {
            seg: f.seg,
            upto: 2,
            term: 1,
            ..SnapHead::default()
        };
        segs.sealed(seal(dir.path(), (&wal.store, &segs), &h, &|_| true).unwrap());
        assert_eq!(segs.kept(of, &names).unwrap().unwrap().len(), 1);
        let (at, len) = (
            segs.old().unwrap().records("a").unwrap()[0].1,
            segs.old().unwrap().path.clone(),
        );
        let mut b = std::fs::read(&len).unwrap();
        b[at as usize + 20] ^= 1;
        std::fs::write(&len, b).unwrap();
        assert_eq!(segs.kept(of, &names).unwrap(), None);
    }

    /// Why: a stream whose writers each have a name of their own (a process a run) had a log for each for ever,
    /// and every batch looked through them all. And a node that starts again has its table from a snapshot,
    /// which is made of the rows that the entries name: had it more logs than the others, or fewer, it
    /// would take what they refuse.
    #[test]
    fn a_stream_has_so_many_logs_and_the_same_after_a_restart() {
        use crate::table::{LOGS_MAX, Limits, Refusal};
        let dir = tempfile::tempdir().unwrap();
        let cfg = leader0_storage::Config::new(dir.path().join("log"));
        let mut wal = Wal::open(cfg, ConfState::default(), (0, 0)).unwrap();
        let (mut t, mut idx, mut upto) = (Table::new(1), 0, 0);
        let mut run = |t: &mut Table, ms: u64, kind, body: &[&[u8]]| {
            idx += 1;
            let mut b = ms.to_le_bytes().to_vec();
            op::put(&mut b, kind, 0, 0, body);
            let e = Entry {
                index: idx,
                term: 1,
                data: b.into(),
                ..Entry::default()
            };
            wal.write(std::slice::from_ref(&e), None, 0, false).unwrap();
            let mut done = None;
            apply(t, idx, &e.data, &mut |_, _| {}, |_, _, _, d| done = Some(d)).unwrap();
            // (what a node that starts here would have)
            if idx - upto > 150 {
                let f = t.cut();
                let conf = ConfState::default();
                let (old, again, count) = (0, false, Default::default());
                let h = SnapHead {
                    seg: f.seg,
                    upto: idx,
                    term: 1,
                    conf,
                    old,
                    again,
                    count,
                };
                seal(dir.path(), (&wal.store, &Segs::default()), &h, &|_| true).unwrap();
                let read = load(&name(dir.path(), "snap", h.seg)).unwrap().1;
                let mut all = (read.streams.clone(), t.streams.clone());
                all.0.sort_by(|a, b| a.name.cmp(&b.name));
                all.1.sort_by(|a, b| a.name.cmp(&b.name));
                for (a, b) in all.0.iter().zip(&all.1) {
                    assert_eq!(same(a), same(b));
                }
                assert_eq!(all.0.len(), all.1.len());
                upto = idx;
            }
            done.unwrap()
        };
        let batch = |stream: &str, writer: &str, epoch, first| {
            let log = leader0_wire::proto::LogId {
                stream: stream.into(),
                writer: writer.into(),
                epoch,
            };
            leader0_wire::proto::Batch::encode(&log, first, &[(7, b"x")]).unwrap()
        };
        type Bat<'a> = (&'a str, &'a str, u64, u64);
        let mut put = |t: &mut Table, ms, (stream, writer, epoch, first): Bat| {
            run(t, ms, Kind::Append, &[&batch(stream, writer, epoch, first)])
        };
        let of = |i: usize| format!("run-{i}");
        // (one that waits at a gap)
        assert_eq!(put(&mut t, 1000, ("s", "waits", 1, 3)), Done::Waits);
        for i in 1..LOGS_MAX {
            assert_eq!(put(&mut t, 1000, ("s", &of(i), 1, 0)), Done::Stored(0));
        }
        for i in 1..10 {
            assert_eq!(put(&mut t, 1000, ("few", &of(i), 1, 0)), Done::Stored(0));
        }
        // all are there still: no more, but each goes on, and other streams do
        let more = Done::Refused(Refusal::Logs);
        for i in 0..=200 {
            assert_eq!(put(&mut t, 1000 + i, ("s", "one-more", 1, 0)), more);
        }
        assert_eq!(put(&mut t, 1200, ("s", &of(1), 1, 1)), Done::Stored(1));
        assert_eq!(
            put(&mut t, 1200, ("other", "one-more", 1, 0)),
            Done::Stored(0)
        );
        let left = |t: &Table| t.get("s").map(|s| (s.logs.len(), s.forgot)).unwrap();
        assert_eq!(left(&t), (LOGS_MAX, false));
        // retention takes all but what came last, and what waits at a gap: that goes once its entries do
        // (`Table::forget`)
        let mut l = Limits::default();
        let keep = crate::table::Keep {
            most: u64::MAX,
            from_ms: 1100,
        };
        l.most.insert("s".into(), Some(keep));
        l.most.insert("few".into(), Some(keep));
        let few = crate::table::Keep {
            most: 1,
            from_ms: 0,
        };
        l.most.insert("capped".into(), Some(few));
        let l = serde_json::to_vec(&(0, l)).unwrap();
        assert_eq!(run(&mut t, 1201, Kind::Drop, &[&l]), Done::Committed);
        let mut put = |t: &mut Table, ms, (stream, writer, epoch, first): Bat| {
            run(t, ms, Kind::Append, &[&batch(stream, writer, epoch, first)])
        };
        // (it looked just now)
        assert_eq!(put(&mut t, 1201, ("s", "one-more", 1, 0)), more);
        assert_eq!(put(&mut t, 1300, ("s", "one-more", 1, 0)), Done::Stored(0));
        // one that went is told, and not taken to wait for what will never come
        let lost = Done::Refused(Refusal::Lost(0));
        assert_eq!(put(&mut t, 1301, ("s", &of(2), 1, 1)), lost);
        // (what waits at a gap has no age till it shows, rule `by_shown`: its log stays)
        assert_eq!(left(&t), (3, true));
        assert_eq!(put(&mut t, 1301, ("s", &of(2), 2, 0)), Done::Stored(0));
        assert_eq!(put(&mut t, 1302, ("s", &of(1), 1, 2)), Done::Stored(2));
        assert_eq!(put(&mut t, 1303, ("s", "waits", 1, 0)), Done::Stored(0));
        assert_eq!(left(&t), (4, true));
        // (and where none went, a batch may still come before those it follows: it waits for them)
        assert_eq!(put(&mut t, 1304, ("other", "new", 1, 4)), Done::Waits);
        // a stream of few keeps them, and with them which epoch of a writer is fenced
        put(&mut t, 1400, ("few", "one-more", 1, 0));
        let few = t.get("few").unwrap();
        assert_eq!((few.logs.len(), few.forgot), (10, false));
        for i in 0..200 {
            put(&mut t, 1400 + i, ("few", "w", 500 + i, 0));
        }
        // a stream that keeps few bytes lets go of a batch as others are written: its writer is not quiet for that
        assert_eq!(put(&mut t, 2000, ("capped", "w", 1, 0)), Done::Stored(0));
        for i in 0..=LOGS_MAX / 10 {
            let at = 2010 + i as u64 / 4;
            assert_eq!(put(&mut t, at, ("capped", &of(i), 1, 0)), Done::Stored(0));
        }
        assert_eq!(put(&mut t, 2030, ("capped", "w", 1, 0)), Done::Duplicate);
        assert_eq!(put(&mut t, 2030, ("capped", "w", 1, 1)), Done::Stored(1));
        assert_eq!(put(&mut t, 2031, ("capped", &of(1), 1, 1)), Done::Stored(1));
        assert!(!t.get("capped").unwrap().forgot);
        assert_eq!(put(&mut t, 2200, ("capped", "new", 1, 0)), Done::Stored(0));
        let gone = Done::Refused(Refusal::Lost(0));
        assert_eq!(put(&mut t, 2200, ("capped", "w", 1, 2)), gone);
    }

    /// Why: a file with more after its hash is not the file that was written.
    #[test]
    fn a_snapshot_with_bytes_after_its_hash_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = leader0_storage::Config {
            segment_size: 1 << 20,
            spares: 0,
            ..leader0_storage::Config::new(dir.path().join("log"))
        };
        let wal = Wal::open(cfg, ConfState::default(), (0, 0)).unwrap();
        seal(
            dir.path(),
            (&wal.store, &Segs::default()),
            &SnapHead {
                seg: 1,
                ..Default::default()
            },
            &|_| true,
        )
        .unwrap();
        let p = name(dir.path(), "snap", 1);
        assert!(load(&p).is_ok());
        let mut b = std::fs::read(&p).unwrap();
        b.push(0);
        std::fs::write(&p, b).unwrap();
        assert!(load(&p).is_err());
    }

    /// Why: each of these read as it says would be another stream's records, or a chain of
    /// records that never ends.
    #[test]
    fn what_points_past_where_it_may_is_refused() {
        // a directory entry of 2 records from `start` of 3, in segment 5, after one in `prev`
        let ent = |start: u32, prev: u32| {
            let mut d = [0; DIR];
            d[16..20].copy_from_slice(&start.to_le_bytes());
            d[20..24].copy_from_slice(&2u32.to_le_bytes());
            d[24..28].copy_from_slice(&prev.to_le_bytes());
            dir_ent(&d, 3, 5)
        };
        assert!(ent(1, 4).is_ok());
        assert!(ent(2, 4).is_err());
        assert!(ent(1, 5).is_err());
        // a count of things of 4 bytes each, with 8 left
        let n = |count: u8| Get(&[count, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]).n(4);
        assert_eq!(n(2), Ok(2));
        let no = n(3).unwrap_err();
        assert_eq!(no.to_string(), "corrupt: a count past the bytes left");
    }

    /// Why: a snapshot is made of the rows that its segment's entries are about. Of a stream whose delete is
    /// recorded, and that nothing else there is about, it would have the row as it was: a node that starts
    /// from it has the stream still.
    #[test]
    fn a_snapshot_has_a_delete_that_is_recorded() {
        crate::edition::model::of_the_tests();
        let dir = tempfile::tempdir().unwrap();
        let cfg = leader0_storage::Config {
            segment_size: 1 << 20,
            spares: 0,
            ..leader0_storage::Config::new(dir.path().join("log"))
        };
        let mut wal = Wal::open(cfg, ConfState::default(), (0, 0)).unwrap();
        let segs = Segs::default();
        let [one, two] = [1, 2].map(|epoch| {
            let log = leader0_wire::proto::LogId {
                stream: STREAMS[0].into(),
                writer: "w".into(),
                epoch,
            };
            leader0_wire::proto::Batch::encode(&log, 0, &[(1, b"x")]).unwrap()
        });
        // (the second is not: its record's name is taken)
        let delete = [&[1, 0, 0, 0, b'x'][..], &[0xff; 8], STREAMS[0].as_bytes()].concat();
        let all = [
            (Kind::Append, &one[..], 1),
            (Kind::Recorded, &delete, 0),
            (Kind::Append, &two, 1),
            (Kind::Recorded, &delete, 1),
        ];
        let mut t = Table::new(1);
        for (idx, (kind, body, logs)) in (1..).zip(all) {
            let mut group = 0u64.to_le_bytes().to_vec();
            op::put(&mut group, kind, 0, 0, &[body]);
            let group = Bytes::from(group);
            // (and the record may change what is shown to whom, as any command)
            t.marks.changes = 0;
            apply(&mut t, idx, &group, &mut |_, _| {}, |_, _, _, _| {}).unwrap();
            assert_eq!(t.marks.changes, u64::from(kind == Kind::Recorded), "{idx}");
            let e = Entry {
                index: idx,
                term: 1,
                data: group,
                ..Entry::default()
            };
            wal.write(&[e], None, 0, false).unwrap();
            let h = SnapHead {
                seg: idx as u32,
                upto: idx,
                term: 1,
                ..SnapHead::default()
            };
            segs.sealed(seal(dir.path(), (&wal.store, &segs), &h, &|_| true).unwrap());
            let (_, t) = load(&name(dir.path(), "snap", idx as u32)).unwrap();
            assert_eq!(t.get(STREAMS[0]).map_or(0, |s| s.logs.len()), logs, "{idx}");
        }
    }

    /// Why: a client whose answer to a delete was lost asks again, and the second takes nothing:
    /// the stream has had no write since. Its record (an edition's audit of the delete) would be a
    /// second entry of one delete, for each try. Only a delete that takes something is recorded.
    #[test]
    fn a_delete_that_takes_nothing_records_nothing() {
        crate::edition::model::of_the_tests();
        let log = leader0_wire::proto::LogId {
            stream: STREAMS[0].into(),
            writer: "w".into(),
            epoch: 1,
        };
        let append = leader0_wire::proto::Batch::encode(&log, 0, &[(1, b"x")]).unwrap();
        let delete = |record: &[u8]| {
            let len = (record.len() as u32).to_le_bytes();
            [&len[..], record, &[0xff; 8], STREAMS[0].as_bytes()].concat()
        };
        let (x, y, z) = (delete(b"x"), delete(b"y"), delete(b"z"));
        let mut t = Table::new(1);
        let mut done = vec![];
        let all = [
            (Kind::Append, &append[..]),
            (Kind::Recorded, &x),
            // (the retry)
            (Kind::Recorded, &y),
            (Kind::Recorded, &y),
        ];
        for (idx, (kind, body)) in (1..).zip(all) {
            let mut group = 0u64.to_le_bytes().to_vec();
            op::put(&mut group, kind, 0, 0, &[body]);
            let group = Bytes::from(group);
            let changes = t.marks.changes;
            apply(&mut t, idx, &group, &mut |_, _| {}, |_, _, _, d| {
                done.push(d)
            })
            .unwrap();
            // (a record that is not applied changes nothing that is shown)
            assert_eq!(t.marks.changes - changes, u64::from(idx == 2), "{idx}");
        }
        assert!(matches!(done[2], Done::Deleted(0)), "{:?}", done[2]);
        // x was recorded: its name is taken. y was not: it is not.
        assert!(t.edition.apply(b"x", (9, 9)).unwrap().is_err());
        assert_eq!(t.edition.apply(b"y", (9, 9)).unwrap(), Ok(()));
        // and a delete after a write (of a later epoch: the stream's floor is above the first) records again
        let again = leader0_wire::proto::LogId {
            epoch: 2,
            ..log.clone()
        };
        let mut group = 0u64.to_le_bytes().to_vec();
        op::put(
            &mut group,
            Kind::Append,
            0,
            0,
            &[&leader0_wire::proto::Batch::encode(&again, 0, &[(1, b"x")]).unwrap()],
        );
        apply(
            &mut t,
            5,
            &Bytes::from(group),
            &mut |_, _| {},
            |_, _, _, _| {},
        )
        .unwrap();
        let mut group = 0u64.to_le_bytes().to_vec();
        op::put(&mut group, Kind::Recorded, 0, 0, &[&z]);
        apply(
            &mut t,
            6,
            &Bytes::from(group),
            &mut |_, _| {},
            |_, _, _, _| {},
        )
        .unwrap();
        assert!(t.edition.apply(b"z", (9, 9)).unwrap().is_err());
    }

    /// Why: a delete of a stream that was never written, or that the edition refuses, takes nothing,
    /// and is no more recorded than a retry of one taken.
    #[test]
    fn a_delete_of_a_stream_never_written_records_nothing() {
        crate::edition::model::of_the_tests();
        let mut t = Table::new(1);
        let record = b"x";
        let body = [
            &(record.len() as u32).to_le_bytes()[..],
            record,
            &[0xff; 8],
            b"nobody",
        ]
        .concat();
        assert!(!t.takes_delete("nobody", u64::MAX));
        // (a stream the edition refuses the delete of takes none either, written or not)
        t.edition.apply(b"shut:nobody", (1, 1)).unwrap().unwrap();
        assert!(t.edition.refuses("nobody", Kind::Delete, false).is_some());
        assert!(!t.takes_delete("nobody", u64::MAX));
        let mut group = 0u64.to_le_bytes().to_vec();
        op::put(&mut group, Kind::Recorded, 0, 0, &[&body]);
        let mut done = vec![];
        apply(
            &mut t,
            1,
            &Bytes::from(group),
            &mut |_, _| {},
            |_, _, _, d| done.push(d),
        )
        .unwrap();
        assert!(matches!(done[..], [Done::Deleted(0)]), "{done:?}");
        assert_eq!(t.edition.apply(b"x", (9, 9)).unwrap(), Ok(()));
    }

    /// Why: a row of the segment being made, read off the one before, is followed into records
    /// that are not there.
    #[test]
    fn a_seal_over_a_row_of_its_own_segment_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = leader0_storage::Config {
            segment_size: 1 << 20,
            spares: 0,
            ..leader0_storage::Config::new(dir.path().join("log"))
        };
        let mut wal = Wal::open(cfg, ConfState::default(), (0, 0)).unwrap();
        let mut group = 0u64.to_le_bytes().to_vec();
        op::put(&mut group, Kind::Delete, 0, 0, &[&[0xff; 8], b"s"]);
        for (index, data) in [(1, vec![]), (2, group)] {
            let e = raft::eraftpb::Entry {
                index,
                term: 1,
                data: data.into(),
                ..Default::default()
            };
            wal.write(&[e], None, 0, false).unwrap();
        }
        let mut head = vec![];
        let h = SnapHead {
            seg: 1,
            upto: 1,
            ..Default::default()
        };
        put_head(&mut head, &h, &Table::new(2));
        let mut row = vec![];
        let s = Stream {
            whole: false,
            tier: false,
            from: (0, 0),
            name: "s".into(),
            floor: 0,
            tail: (2, NONE),
            next_lid: 0,
            logs: vec![].into(),
            forgot: false,
            looked: 0,
            own: None,
            bytes: 0,
        };
        put_row(&mut row, &s);
        let mut b = SNAP.to_vec();
        put_bytes(&mut b, &head);
        put_bytes(&mut b, &row);
        b.extend(NONE.to_le_bytes());
        let hash = xxhash_rust::xxh3::xxh3_64(&b);
        b.extend(hash.to_le_bytes());
        std::fs::write(name(dir.path(), "snap", 1), b).unwrap();
        let h = SnapHead {
            seg: 2,
            upto: 2,
            ..h
        };
        let no = seal(dir.path(), (&wal.store, &Segs::default()), &h, &|_| true).unwrap_err();
        assert!(format!("{no:#}").contains("segment to come"), "{no:#}");
    }

    /// Why: the archive's index of the tiered streams is in a snapshot's head, so a node given one reads
    /// what came before (`CellTier`'s `in_table`); a head of a build before it (`UNINDEXED`) reads with
    /// none, as its table had none, and one that is damaged there is refused.
    #[test]
    fn a_snapshot_s_head_keeps_the_index_and_one_of_before_has_none() {
        let mut t = Table::new(2);
        t.left.stored = 1;
        let c = crate::table::Chunk {
            writer: "w".into(),
            epoch: 1,
            from: 0,
            to: 3,
            ms: 5,
            pack: "run/p".into(),
            off: 7,
            len: 9,
        };
        t.index.insert("s".into(), vec![c]);
        let h = SnapHead {
            seg: 1,
            upto: 2,
            term: 1,
            ..Default::default()
        };
        let mut o = vec![];
        put_head(&mut o, &h, &t);
        let (_, back) = get_head(&o).unwrap();
        assert_eq!((back.index, back.left.stored), (t.index.clone(), 1));
        // (its positions' JSON, as a build of before wrote it: with no index last)
        let at = o.iter().position(|&b| b == b'[').unwrap();
        let len = u32::from_le_bytes(o[at - 4..at].try_into().unwrap()) as usize;
        let mut json: Vec<serde_json::Value> = serde_json::from_slice(&o[at..at + len]).unwrap();
        json.pop();
        let old = |json: &[u8]| {
            let n = (json.len() as u32).to_le_bytes();
            [&o[..at - 4], &n, json, &o[at + len..]].concat()
        };
        let (_, back) = get_head(&old(&serde_json::to_vec(&json).unwrap())).unwrap();
        assert_eq!((back.index.len(), back.left.stored), (0, 1));
        json.pop();
        assert!(get_head(&old(&serde_json::to_vec(&json).unwrap())).is_err());
    }

    /// Why: a stream that is kept whole, or tiered, is so after a snapshot and a restart, whatever the
    /// node's config says then, and one that is not stays so.
    #[test]
    fn a_row_keeps_whether_its_stream_is_kept_whole_or_tiered() {
        for (whole, tier) in [(true, false), (false, true), (true, true), (false, false)] {
            let s = Stream {
                whole,
                tier,
                from: (0, 0),
                name: "s".into(),
                floor: 0,
                tail: (2, NONE),
                next_lid: 0,
                logs: vec![].into(),
                forgot: !whole,
                looked: 0,
                own: None,
                bytes: 0,
            };
            let mut row = vec![];
            put_row(&mut row, &s);
            let got = get_row(&row, 2).unwrap();
            assert_eq!((got.whole, got.tier, got.forgot), (whole, tier, !whole));
        }
    }

    /// Why: a size that a damaged or a made-up file names must be an error, never an overflow
    /// that stops the node, or an allocation of more than the file holds.
    #[test]
    fn a_size_past_the_file_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("idx");
        for batches in [u64::MAX, u64::MAX / REC as u64] {
            let mut b = vec![0; IDX_HEAD as usize];
            b[..8].copy_from_slice(IDX);
            b[32..40].copy_from_slice(&batches.to_le_bytes());
            let crc = crc32c::crc32c(&b[..64]);
            b[64..68].copy_from_slice(&crc.to_le_bytes());
            std::fs::write(&p, &b).unwrap();
            assert!(Index::open(&p).is_err(), "{batches}");
        }
        // a record of more events than there are numbers for
        let mut b = [0; REC];
        b[4] = 1;
        b[8..16].fill(u8::MAX);
        assert!(get_rec(&mut Get(&b)).is_err());
        b[4] = 0;
        assert!(get_rec(&mut Get(&b)).is_ok());
        // a snapshot of the last segment there is a number for
        let mut o = vec![];
        put_head(
            &mut o,
            &SnapHead {
                seg: u32::MAX,
                ..Default::default()
            },
            &Table::new(1),
        );
        let mut b = [
            &SNAP[..],
            &(o.len() as u32).to_le_bytes(),
            &o,
            &NONE.to_le_bytes(),
        ]
        .concat();
        let hash = xxhash_rust::xxh3::xxh3_64(&b);
        b.extend(hash.to_le_bytes());
        std::fs::write(&p, &b).unwrap();
        assert!(load(&p).is_err());
        // one through an entry at no place a log has; one with a stream whose newest record is
        // in a segment after it, which is in memory or nowhere
        for (upto, tail, whole) in [(1, 1, true), (u64::MAX, 1, false), (1, 2, false)] {
            let mut head = vec![];
            let h = SnapHead {
                seg: 1,
                upto,
                ..Default::default()
            };
            put_head(&mut head, &h, &Table::new(2));
            let mut row = vec![];
            let s = Stream {
                whole: false,
                tier: false,
                from: (0, 0),
                name: "s".into(),
                floor: 0,
                tail: (tail, NONE),
                next_lid: 0,
                logs: vec![].into(),
                forgot: false,
                looked: 0,
                own: None,
                bytes: 0,
            };
            put_row(&mut row, &s);
            let mut b = SNAP.to_vec();
            put_bytes(&mut b, &head);
            put_bytes(&mut b, &row);
            b.extend(NONE.to_le_bytes());
            let hash = xxhash_rust::xxh3::xxh3_64(&b);
            b.extend(hash.to_le_bytes());
            std::fs::write(&p, &b).unwrap();
            assert_eq!(load(&p).is_ok(), whole, "{upto} {tail}");
        }
    }
}

#[cfg(kani)]
mod proofs {
    use super::*;

    fn crc_any(_: &[u8]) -> u32 {
        kani::any()
    }

    /// A record of an index or a snapshot, off a disk: read whole, or refused, and its end is a
    /// number.
    #[kani::proof]
    fn a_record_is_read_of_56_bytes_or_refused() {
        let b: [u8; REC + 2] = kani::any();
        let n: usize = kani::any();
        kani::assume(n <= b.len());
        let mut g = Get(&b[..n]);
        match get_rec(&mut g) {
            Ok(r) => {
                assert!(n >= REC && g.0.len() == n - REC);
                assert!(r.first.checked_add(r.count as u64).is_some());
            }
            Err(_) => {
                let first = u64_at(&b, 8).unwrap();
                let count = u32_at(&b, 4).unwrap() as u64;
                assert!(n < REC || first.checked_add(count).is_none());
            }
        }
    }

    /// A count is believed only if that many of at least `each` bytes can follow it.
    #[kani::proof]
    fn a_count_is_bounded_by_the_bytes_left() {
        let b: [u8; 16] = kani::any();
        let (n, each): (usize, usize) = (kani::any(), kani::any());
        kani::assume(n <= b.len() && each > 0);
        let mut g = Get(&b[..n]);
        if let Ok(k) = g.n(each) {
            assert!(k <= (n - 4) / each);
        }
    }

    /// Whatever its checksum is taken to be: an index's head never panics, and only this
    /// version's is read.
    #[kani::proof]
    #[kani::stub(crc32c::crc32c, crc_any)]
    #[kani::unwind(10)]
    fn an_index_head_is_read_or_refused() {
        let b: [u8; IDX_HEAD as usize] = kani::any();
        if let Ok(h) = idx_head(&b) {
            assert!(b[..8] == *IDX);
            assert!(h.batches == u64_at(&b, 32).unwrap());
        }
    }

    #[kani::proof]
    fn a_directory_entry_points_within_its_index() {
        let d: [u8; DIR] = kani::any();
        let (batches, seg): (u64, u32) = (kani::any(), kani::any());
        if let Ok((start, n, prev, _)) = dir_ent(&d, batches, seg) {
            assert!(start as u64 + n as u64 <= batches && prev < seg);
        }
    }

    /// A snapshot's row, before the snapshot's hash has been checked: never a panic. Of a stream
    /// with no name, no writer's log and no owner: CBMC does not finish on more.
    #[kani::proof]
    #[kani::unwind(4)]
    fn a_row_is_read_or_refused() {
        let mut b: [u8; 58] = kani::any();
        // (the name's length, the count of logs, and whether it is owned)
        b[1..5].copy_from_slice(&0u32.to_le_bytes());
        b[53..58].copy_from_slice(&[0; 5]);
        kani::cover!(get_row(&b, kani::any()).is_ok(), "a row is read");
    }
}
