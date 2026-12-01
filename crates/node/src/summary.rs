//! Dormant streams on disk (docs/ARCHITECTURE.md, "Dormant streams").
//!
//! The store keeps a stream in RAM only while it is used; the rest are summaries in one redb
//! database (`<data_dir>/streams.redb`, already a dependency of the workspace, pure Rust, crash
//! safe by copy-on-write pages and a two-phase commit). Per stream one value: its retention
//! floor and totals, per absorbed segment its totals, and per writer log its frontier and its
//! sequence range per absorbed segment. One more value, the checkpoint, says up to where the
//! summaries cover the segment log: a restart replays only the log past it. A writer log that
//! holds nothing any more leaves its stream's summary for a value of its own in `retired`,
//! written in the same transaction (`Store::begin_checkpoint`, spec/store/Retire.tla).
//!
//! Values are this module's own format (versioned, CRC-32C), not redb's: a newer node refuses an
//! older one loudly instead of misreading it.

use crate::store::{Age, Cold, ColdStream};
use precog_storage::Lsn;
use redb::{ReadableDatabase, ReadableTable, ReadableTableMetadata, TableDefinition};
use std::sync::{Arc, Mutex};

const STREAMS: TableDefinition<&str, &[u8]> = TableDefinition::new("streams");
const META: TableDefinition<&str, &[u8]> = TableDefinition::new("meta");
/// Retired writer logs by their key (`proto::encode_log_key`: a stream's are together).
const RETIRED: TableDefinition<&[u8], &[u8]> = TableDefinition::new("retired");
const CHECKPOINT: &str = "checkpoint";

/// The format of a stream's summary and of the checkpoint; bumped on any change.
/// 3: a stream's summary has its epoch floor (`Store::set_floor`: a deleted stream).
/// 4: and the LSN it was given up below (`Store::release`: a stream that moved away).
/// 5: a writer log has the sequence it is packed to (`Store::set_packed`: its batches below
/// are in an object store, `crate::packs`).
/// 6: whether some of its writer logs are retired (in `RETIRED`, not in the summary): the
/// release before would take such a stream for one without them, so it refuses it instead.
/// 7: a writer log has the ranges it dropped below its floor (`store::Log::gone`: a batch
/// held or never held between them is not one it forgot).
/// 8: the checkpoint has what deletes doom (`Checkpoint::doomed`, the residue), and a writer
/// log out of order its highest LSN (`LogSum::top`: what a delete of it dooms).
pub const VERSION: u8 = 8;
/// The format of a retired writer log's value; bumped on any change.
/// 2: and the ranges it dropped below its floor (as a summary's at 7). Written as 1 where 1
/// says it all (none), so the release before reads it.
const RETIRED_VERSION: u8 = 2;
/// The oldest version still read, the lowest this release and the oldest one
/// features/upgrade.feature starts from write: one below 5 is a stream with no log packed, one
/// below 7 a stream whose logs dropped all below their floors. Versions 2 and 3 (no epoch floor,
/// no LSN given up below), which no release kept writes, are refused (`why`).
const OLDEST: u8 = 4;

pub type Result<T> = std::result::Result<T, String>;

/// One writer log of a dormant stream.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LogSum {
    pub writer: String,
    pub epoch: u64,
    pub cold: Vec<Cold>,
    pub trimmed: u64,
    pub contig: u64,
    pub high: u64,
    pub ooo: bool,
    /// The log to this sequence is in the object store, in the object named for it (0: not
    /// packed).
    pub packed: u64,
    /// The ranges of sequences it dropped below `trimmed`, ascending and apart (empty: all of
    /// `0..trimmed`, as every version before 6 means).
    pub gone: Vec<(u64, u64)>,
    /// For a log out of order, the highest LSN of a record of it (0: not known, written
    /// before version 8): what a delete of it dooms, wherever its trimmed records lie.
    pub top: Lsn,
}

/// A stream as the store holds it, less its batches in RAM (a stream leaves RAM only once it has
/// none).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StreamSum {
    pub floor: Age,
    pub bytes: u64,
    /// Its writer logs with a lower epoch are deleted (0: never deleted).
    pub epoch_floor: u64,
    /// Its records below this LSN were given up (0: never).
    pub since: Lsn,
    /// Some of its writer logs are retired: each is a value of its own (`Db::retired`).
    pub retired: bool,
    pub cold: Vec<(Lsn, ColdStream)>,
    pub logs: Vec<LogSum>,
}

/// Up to where the summaries cover the log, and the store's other state then. Every record below
/// `cold_end` is in a summary. The records in `ram` (runs of LSNs: the store's batches in RAM)
/// were indexed and counted in the summaries and totals: a restart puts them back in RAM without
/// counting them again. Other records below `contiguous` were indexed and forgotten (retention, a
/// replacement, a second copy): a restart skips them. Records past those are replayed as new.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Checkpoint {
    pub cold_end: Lsn,
    pub contiguous: Lsn,
    pub ram: Vec<(Lsn, Lsn)>,
    pub floor: Lsn,
    /// Retained (batches, events, bytes), hot and dormant streams together.
    pub totals: (u64, u64, u64),
    /// Per absorbed segment (base, end), what every stream retains in it: dropping it subtracts
    /// these.
    pub segs: Vec<(Lsn, Lsn, (u64, u64, u64))>,
    pub dead: Vec<Lsn>,
    /// Repair's position in each peer's log: (peer, its incarnation, next LSN).
    pub peers: Vec<(u32, u64, u64)>,
    /// This node's boots, oldest first: (incarnation, where its log ended when it opened).
    pub boots: Vec<(u64, u64)>,
    /// What deletes doom (`Store::doomed`): the log up to each LSN holds bytes of a stream
    /// deleted at that time (ms), the LSNs rising and the times with them.
    pub doomed: Vec<(Lsn, u64)>,
    /// Since when (ms) the spares and the active segment's tail are to be scrubbed
    /// (`Store::residue`; 0: not).
    pub residue: u64,
}

struct W(Vec<u8>);

impl W {
    /// LEB128: seven bits a byte, low first, the top bit set on all but the last.
    fn u64(&mut self, mut x: u64) {
        // at most nine bytes before the last (a bound, not a condition: any change to the loop
        // still ends)
        for _ in 0..9 {
            if x < 0x80 {
                break;
            }
            self.0.push(x as u8 | 0x80);
            x >>= 7;
        }
        self.0.push(x as u8);
    }
    fn age(&mut self, a: Age) {
        for x in [a.0, a.1, a.2] {
            self.u64(x);
        }
    }
    fn str(&mut self, s: &str) {
        self.u64(s.len() as u64);
        self.0.extend_from_slice(s.as_bytes());
    }
    /// A log's dropped ranges (`LogSum::gone`): their count, then each one's bounds.
    fn ranges(&mut self, gone: &[(u64, u64)]) {
        self.u64(gone.len() as u64);
        for &(lo, hi) in gone {
            self.u64(lo);
            self.u64(hi);
        }
    }
    /// Seals the value: a CRC-32C of everything before it.
    fn done(mut self) -> Vec<u8> {
        let c = crc32c::crc32c(&self.0);
        self.0.extend_from_slice(&c.to_le_bytes());
        self.0
    }
}

/// A reader: a count is a u64 read like any other, nothing is allocated for it, and a count
/// past the bytes left fails its first short read.
struct R<'a>(&'a [u8]);

impl<'a> R<'a> {
    fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        let (a, b) = self.0.split_at_checked(n)?;
        self.0 = b;
        Some(a)
    }
    /// A number in its one LEB128 form: no longer than it needs, at most 64 bits.
    fn u64(&mut self) -> Option<u64> {
        // (the tenth byte ends it: past 1 it is refused, and 1 or less has no top bit)
        let (mut x, mut i) = (0, 0);
        loop {
            let b = self.take(1)?[0];
            if i == 9 && b > 1 || i > 0 && b == 0 {
                return None;
            }
            x |= u64::from(b & 0x7f) << (7 * i);
            if b < 0x80 {
                return Some(x);
            }
            i += 1;
        }
    }
    fn age(&mut self) -> Option<Age> {
        Some((self.u64()?, self.u64()?, self.u64()?))
    }
    fn str(&mut self) -> Option<String> {
        let n = usize::try_from(self.u64()?).ok()?;
        String::from_utf8(self.take(n)?.to_vec()).ok()
    }
    /// A log's dropped ranges: ascending and apart, each one not empty; anything else is damage.
    fn ranges(&mut self) -> Option<Vec<(u64, u64)>> {
        let (mut v, mut end) = (vec![], None);
        for _ in 0..self.u64()? {
            let (lo, hi) = (self.u64()?, self.u64()?);
            if lo >= hi || end.is_some_and(|e| lo <= e) {
                return None;
            }
            end = Some(hi);
            v.push((lo, hi));
        }
        Some(v)
    }
}

/// The value's version and its body, after its checksum and version are checked.
fn open(b: &[u8]) -> Option<(u8, R<'_>)> {
    open_in(b, OLDEST..=VERSION)
}

/// Why a summary or the checkpoint is refused, for the error that says so: the format it is
/// of, where its checksum holds and this node does not read that format, or damage.
fn why(b: &[u8]) -> String {
    match open_in(b, 0..=u8::MAX) {
        Some((v, _)) if !(OLDEST..=VERSION).contains(&v) => {
            format!("format {v}: this node reads {OLDEST} to {VERSION}")
        }
        _ => "damaged".into(),
    }
}

fn open_in(b: &[u8], versions: std::ops::RangeInclusive<u8>) -> Option<(u8, R<'_>)> {
    let (body, crc) = b.split_at_checked(b.len().checked_sub(4)?)?;
    if crc32c::crc32c(body) != u32::from_le_bytes(crc.try_into().ok()?) {
        return None;
    }
    let (&v, rest) = body.split_first()?;
    versions.contains(&v).then_some((v, R(rest)))
}

/// Written as the oldest version that says it all (4: no log packed, none retired; 5: none
/// retired; 6: no log with a range dropped apart from the rest; 7: no log out of order with
/// its top known): the releases before read it, so a node can be rolled back to them while
/// its logs need nothing newer.
pub fn encode_stream(s: &StreamSum) -> Vec<u8> {
    let packed = s.logs.iter().any(|l| l.packed > 0);
    let gone = s.logs.iter().any(|l| !l.gone.is_empty());
    let top = s.logs.iter().any(|l| l.top > 0);
    encode_stream_as(
        s,
        if top {
            8
        } else if gone {
            7
        } else if s.retired {
            6
        } else if packed {
            5
        } else {
            4
        },
    )
}

/// The summary as `version` wrote it (the tests' older versions; a field a version did not
/// have is left out).
fn encode_stream_as(s: &StreamSum, version: u8) -> Vec<u8> {
    // room for a stream of one log in one segment: no regrowth
    let mut w = W(Vec::with_capacity(256));
    w.0.push(version);
    w.age(s.floor);
    w.u64(s.bytes);
    w.u64(s.epoch_floor);
    w.u64(s.since);
    if version >= 6 {
        w.u64(s.retired as u64);
    }
    w.u64(s.cold.len() as u64);
    for (base, c) in &s.cold {
        for x in [*base, c.end, c.batches, c.events, c.bytes, c.max_time] {
            w.u64(x);
        }
        w.age(c.min);
    }
    w.u64(s.logs.len() as u64);
    for l in &s.logs {
        w.str(&l.writer);
        for x in [l.epoch, l.trimmed, l.contig, l.high, l.ooo as u64] {
            w.u64(x);
        }
        if version >= 5 {
            w.u64(l.packed);
        }
        if version >= 8 {
            w.u64(l.top);
        }
        w.u64(l.cold.len() as u64);
        for c in &l.cold {
            for x in [c.base, c.lo, c.hi] {
                w.u64(x);
            }
        }
        if version >= 7 {
            w.ranges(&l.gone);
        }
    }
    w.done()
}

pub fn decode_stream(b: &[u8]) -> Option<StreamSum> {
    let (version, mut r) = open(b)?;
    let mut s = StreamSum {
        floor: r.age()?,
        bytes: r.u64()?,
        epoch_floor: r.u64()?,
        since: r.u64()?,
        retired: version >= 6 && flag(&mut r)?,
        ..Default::default()
    };
    for _ in 0..r.u64()? {
        let base = r.u64()?;
        let c = ColdStream {
            end: r.u64()?,
            batches: r.u64()?,
            events: r.u64()?,
            bytes: r.u64()?,
            max_time: r.u64()?,
            min: r.age()?,
        };
        s.cold.push((base, c));
    }
    for _ in 0..r.u64()? {
        let mut l = LogSum {
            writer: r.str()?,
            epoch: r.u64()?,
            trimmed: r.u64()?,
            contig: r.u64()?,
            high: r.u64()?,
            ooo: r.u64()? != 0,
            packed: if version < 5 { 0 } else { r.u64()? },
            top: if version < 8 { 0 } else { r.u64()? },
            gone: vec![],
            cold: vec![],
        };
        for _ in 0..r.u64()? {
            l.cold.push(Cold {
                base: r.u64()?,
                lo: r.u64()?,
                hi: r.u64()?,
            });
        }
        if version >= 7 {
            l.gone = r.ranges()?;
        }
        s.logs.push(l);
    }
    r.0.is_empty().then_some(s)
}

/// A flag: 0 or 1, nothing else.
fn flag(r: &mut R<'_>) -> Option<bool> {
    match r.u64()? {
        0 => Some(false),
        1 => Some(true),
        _ => None,
    }
}

/// A retired writer log (`RETIRED`): its writer log's frontier, and the LSN its stream was given
/// up below when it retired (`StreamSum::since`: a later one voids it). It holds nothing: no
/// range in a segment, nothing packed.
pub fn encode_retired(l: &LogSum, since: Lsn) -> Vec<u8> {
    let mut w = W(Vec::with_capacity(32 + l.writer.len() + 16 * l.gone.len()));
    w.0.push(if l.gone.is_empty() {
        1
    } else {
        RETIRED_VERSION
    });
    w.str(&l.writer);
    for x in [l.epoch, l.trimmed, l.contig, l.high, l.ooo as u64, since] {
        w.u64(x);
    }
    if !l.gone.is_empty() {
        w.ranges(&l.gone);
    }
    w.done()
}

pub fn decode_retired(b: &[u8]) -> Option<(LogSum, Lsn)> {
    let (version, mut r) = open_in(b, 1..=RETIRED_VERSION)?;
    let mut l = LogSum {
        writer: r.str()?,
        epoch: r.u64()?,
        trimmed: r.u64()?,
        contig: r.u64()?,
        high: r.u64()?,
        ooo: flag(&mut r)?,
        cold: vec![],
        packed: 0,
        top: 0,
        gone: vec![],
    };
    let since = r.u64()?;
    if version >= 2 {
        // (none is written as version 1)
        l.gone = Some(r.ranges()?).filter(|g| !g.is_empty())?;
    }
    r.0.is_empty().then_some((l, since))
}

/// Version 4 with nothing doomed: the checkpoint did not change at 5, 6 or 7, and the
/// releases before read it. 8 with something doomed, which they refuse.
pub fn encode_checkpoint(c: &Checkpoint) -> Vec<u8> {
    let doomed = !c.doomed.is_empty() || c.residue > 0;
    let mut w = W(vec![if doomed { 8 } else { 4 }]);
    for x in [
        c.cold_end,
        c.contiguous,
        c.floor,
        c.totals.0,
        c.totals.1,
        c.totals.2,
    ] {
        w.u64(x);
    }
    w.u64(c.ram.len() as u64);
    for &(a, b) in &c.ram {
        w.u64(a);
        w.u64(b);
    }
    w.u64(c.dead.len() as u64);
    for &x in &c.dead {
        w.u64(x);
    }
    w.u64(c.segs.len() as u64);
    for &(base, end, (b, e, n)) in &c.segs {
        for x in [base, end, b, e, n] {
            w.u64(x);
        }
    }
    w.u64(c.peers.len() as u64);
    for &(p, inc, next) in &c.peers {
        for x in [p as u64, inc, next] {
            w.u64(x);
        }
    }
    w.u64(c.boots.len() as u64);
    for &(inc, lsn) in &c.boots {
        w.u64(inc);
        w.u64(lsn);
    }
    if doomed {
        w.u64(c.doomed.len() as u64);
        for &(lsn, at) in &c.doomed {
            w.u64(lsn);
            w.u64(at);
        }
        w.u64(c.residue);
    }
    w.done()
}

pub fn decode_checkpoint(b: &[u8]) -> Option<Checkpoint> {
    let (v, mut r) = open(b)?;
    let mut c = Checkpoint {
        cold_end: r.u64()?,
        contiguous: r.u64()?,
        floor: r.u64()?,
        totals: (r.u64()?, r.u64()?, r.u64()?),
        ..Default::default()
    };
    for _ in 0..r.u64()? {
        c.ram.push((r.u64()?, r.u64()?));
    }
    for _ in 0..r.u64()? {
        c.dead.push(r.u64()?);
    }
    for _ in 0..r.u64()? {
        c.segs
            .push((r.u64()?, r.u64()?, (r.u64()?, r.u64()?, r.u64()?)));
    }
    for _ in 0..r.u64()? {
        let p = u32::try_from(r.u64()?).ok()?;
        c.peers.push((p, r.u64()?, r.u64()?));
    }
    for _ in 0..r.u64()? {
        c.boots.push((r.u64()?, r.u64()?));
    }
    if v >= 8 {
        for _ in 0..r.u64()? {
            c.doomed.push((r.u64()?, r.u64()?));
        }
        c.residue = r.u64()?;
    }
    r.0.is_empty().then_some(c)
}

type Table = redb::ReadOnlyTable<&'static str, &'static [u8]>;

/// What the handles of one database share.
struct Shared {
    db: redb::Database,
    /// The streams table as of the last commit, kept open between reads (a read transaction
    /// per wake costs more than the read); dropped at each commit, so old pages are freed.
    table: Mutex<Option<Table>>,
    /// Test fault injection: "summary:before_commit" fails a commit before it writes anything,
    /// "summary:after_commit" right after it is durable, "summary:read" every read.
    fail_at: Mutex<Option<&'static str>>,
    /// Summaries read (tests: what a restart costs).
    reads: std::sync::atomic::AtomicU64,
}

/// The summaries of dormant streams and the checkpoint.
pub struct Db(Option<Arc<Shared>>);

/// The databases open in this process, by path.
static OPEN: Mutex<Vec<(std::path::PathBuf, Arc<Shared>)>> = Mutex::new(vec![]);

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

fn err(e: impl std::fmt::Display) -> String {
    format!("streams database: {e}")
}

impl Drop for Db {
    /// The last handle closes the database, under the lock of the open ones: an open after it
    /// finds the file free.
    fn drop(&mut self) {
        let mut open = lock(&OPEN);
        let s = self.0.take().expect("held until dropped");
        if Arc::strong_count(&s) == 2 {
            open.retain(|(_, x)| !Arc::ptr_eq(x, &s));
        }
        drop(s);
    }
}

impl Db {
    /// Opens (or creates) the database at `path`, with a page cache of at most `cache` bytes.
    /// The file is locked while open, against other processes; in this process an open shares
    /// the database a node still closing holds (its last tasks keep it), as its segment log does.
    pub fn open(path: &std::path::Path, cache: usize) -> Result<Db> {
        let mut open = lock(&OPEN);
        if let Some((_, s)) = open.iter().find(|(p, _)| p == path) {
            return Ok(Db(Some(s.clone())));
        }
        let mut b = redb::Database::builder();
        let s = Db::shared(b.set_cache_size(cache).create(path).map_err(err)?)?;
        open.push((path.to_path_buf(), s.clone()));
        Ok(Db(Some(s)))
    }

    /// Both tables exist from the start: no read meets a missing one.
    fn shared(db: redb::Database) -> Result<Arc<Shared>> {
        let mut tx = db.begin_write().map_err(err)?;
        // (with the allocator's state, as every commit: a kill before the start's checkpoint
        // must not cost the next start a walk of the whole file)
        tx.set_quick_repair(true);
        tx.open_table(STREAMS).map_err(err)?;
        tx.open_table(META).map_err(err)?;
        tx.open_table(RETIRED).map_err(err)?;
        tx.commit().map_err(err)?;
        let (table, fail_at, reads) = Default::default();
        Ok(Arc::new(Shared {
            db,
            table,
            fail_at,
            reads,
        }))
    }

    /// A database in RAM (a store without a data directory: tests and tools).
    pub fn memory() -> Db {
        let db = redb::Database::builder()
            .create_with_backend(redb::backends::InMemoryBackend::new())
            .expect("an in-memory database opens");
        Db(Some(Db::shared(db).expect("its tables")))
    }

    fn s(&self) -> &Shared {
        self.0.as_ref().expect("held until dropped")
    }

    /// Another handle to the same database (a store reopened over it in this process).
    pub fn share(&self) -> Db {
        Db(self.0.clone())
    }

    /// Sets the fault every handle of this database injects (tests).
    pub fn set_failpoint(&self, at: Option<&'static str>) {
        *lock(&self.s().fail_at) = at;
    }

    pub fn with_failpoint(self, at: Option<&'static str>) -> Db {
        self.set_failpoint(at);
        self
    }

    fn fault(&self, at: &'static str) -> Result<()> {
        match *lock(&self.s().fail_at) == Some(at) {
            true => Err(err(format!("failpoint {at}"))),
            false => Ok(()),
        }
    }

    /// Summaries read by every handle of this database so far (tests).
    #[cfg(any(test, feature = "test-util"))]
    pub fn reads(&self) -> u64 {
        self.s().reads.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// The stream's summary, if it has one.
    pub fn stream(&self, stream: &str) -> Result<Option<StreamSum>> {
        self.fault("summary:read")?;
        (self.s().reads).fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let mut t = lock(&self.s().table);
        if t.is_none() {
            *t = Some(
                self.s()
                    .db
                    .begin_read()
                    .map_err(err)?
                    .open_table(STREAMS)
                    .map_err(err)?,
            );
        }
        let got = t.as_ref().expect("opened").get(stream).map_err(err)?;
        let refused = |b: &[u8]| {
            err(format!(
                "the summary of stream {stream:?} does not decode ({})",
                why(b)
            ))
        };
        got.map(|v| decode_stream(v.value()).ok_or_else(|| refused(v.value())))
            .transpose()
    }

    pub fn checkpoint(&self) -> Result<Option<Checkpoint>> {
        let tx = self.s().db.begin_read().map_err(err)?;
        let got = tx
            .open_table(META)
            .map_err(err)?
            .get(CHECKPOINT)
            .map_err(err)?;
        let refused = |b: &[u8]| err(format!("the checkpoint does not decode ({})", why(b)));
        got.map(|v| decode_checkpoint(v.value()).ok_or_else(|| refused(v.value())))
            .transpose()
    }

    /// Visits every stream's summary that decodes, then refuses those that did not, each
    /// named: one does not hide the streams after it from a walk of them all (a node's
    /// inventory, retention's cut), and none is passed over in silence.
    pub fn each(&self, mut f: impl FnMut(&str, StreamSum)) -> Result<()> {
        self.fault("summary:read")?;
        let tx = self.s().db.begin_read().map_err(err)?;
        let mut refused = vec![];
        for kv in tx.open_table(STREAMS).map_err(err)?.iter().map_err(err)? {
            let (k, v) = kv.map_err(err)?;
            match decode_stream(v.value()) {
                Some(s) => f(k.value(), s),
                None => refused.push(format!("{:?} ({})", k.value(), why(v.value()))),
            }
        }
        match refused.is_empty() {
            true => Ok(()),
            false => Err(err(format!(
                "summaries that do not decode, passed over: {}",
                refused.join(", ")
            ))),
        }
    }

    /// Visits the summaries of the streams named after `after` in order, until `f` says
    /// stop (false). `streams` listing: the table is ordered by name.
    pub fn after(&self, after: &str, mut f: impl FnMut(&str, StreamSum) -> bool) -> Result<()> {
        self.fault("summary:read")?;
        let tx = self.s().db.begin_read().map_err(err)?;
        let t = tx.open_table(STREAMS).map_err(err)?;
        let range = (std::ops::Bound::Excluded(after), std::ops::Bound::Unbounded);
        for kv in t.range::<&str>(range).map_err(err)? {
            let (k, v) = kv.map_err(err)?;
            (self.s().reads).fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let refused = || {
                err(format!(
                    "the summary of {:?} does not decode ({})",
                    k.value(),
                    why(v.value())
                ))
            };
            if !f(k.value(), decode_stream(v.value()).ok_or_else(refused)?) {
                break;
            }
        }
        Ok(())
    }

    /// How many streams have a summary.
    pub fn streams(&self) -> Result<u64> {
        let tx = self.s().db.begin_read().map_err(err)?;
        tx.open_table(STREAMS).map_err(err)?.len().map_err(err)
    }

    /// The retired writer log of this key (`proto::encode_log_key`), and the LSN its stream was
    /// given up below then.
    pub fn retired(&self, key: &[u8]) -> Result<Option<(LogSum, Lsn)>> {
        self.fault("summary:read")?;
        let tx = self.s().db.begin_read().map_err(err)?;
        let got = tx.open_table(RETIRED).map_err(err)?.get(key).map_err(err)?;
        let refused = || err("a retired writer log does not decode (a newer format?)");
        got.map(|v| decode_retired(v.value()).ok_or_else(refused))
            .transpose()
    }

    /// The retired writer logs whose keys start with `prefix` (a stream's: its name as the key
    /// begins with it; every one: empty), each with the key's stream.
    pub fn retired_from(&self, prefix: &[u8]) -> Result<Vec<(String, LogSum, Lsn)>> {
        self.fault("summary:read")?;
        let tx = self.s().db.begin_read().map_err(err)?;
        let t = tx.open_table(RETIRED).map_err(err)?;
        let mut out = vec![];
        for kv in t.range::<&[u8]>(prefix..).map_err(err)? {
            let (k, v) = kv.map_err(err)?;
            if !k.value().starts_with(prefix) {
                break;
            }
            let refused = || err("a retired writer log does not decode (a newer format?)");
            let id = crate::proto::decode_log_key(k.value()).map_err(|_| refused())?;
            let (l, since) = decode_retired(v.value()).ok_or_else(refused)?;
            out.push((id.stream, l, since));
        }
        Ok(out)
    }

    /// Writes the summaries (encoded), the retired writer logs (key, encoded) and the
    /// checkpoint in one durable transaction.
    pub fn commit(
        &self,
        c: &Checkpoint,
        streams: &[(String, Vec<u8>)],
        retired: &[(Vec<u8>, Vec<u8>)],
    ) -> Result<()> {
        self.fault("summary:before_commit")?;
        let mut tx = self.s().db.begin_write().map_err(err)?;
        // the allocator state goes with each commit: a crash costs no walk of the whole file
        tx.set_quick_repair(true);
        {
            let mut t = tx.open_table(STREAMS).map_err(err)?;
            for (k, v) in streams {
                t.insert(k.as_str(), v.as_slice()).map_err(err)?;
            }
            let mut r = tx.open_table(RETIRED).map_err(err)?;
            for (k, v) in retired {
                r.insert(k.as_slice(), v.as_slice()).map_err(err)?;
            }
            let mut m = tx.open_table(META).map_err(err)?;
            m.insert(CHECKPOINT, encode_checkpoint(c).as_slice())
                .map_err(err)?;
        }
        tx.commit().map_err(err)?;
        *lock(&self.s().table) = None;
        self.fault("summary:after_commit")
    }
}

#[cfg(test)]
mod props {
    use super::*;
    use proptest::prelude::*;

    fn age() -> impl Strategy<Value = Age> {
        (any::<u64>(), any::<u64>(), any::<u64>())
    }

    fn stream() -> impl Strategy<Value = StreamSum> {
        let cold = (any::<u64>(), prop::array::uniform5(any::<u64>()), age()).prop_map(
            |(base, x, min)| {
                let c = ColdStream {
                    end: x[0],
                    batches: x[1],
                    events: x[2],
                    bytes: x[3],
                    max_time: x[4],
                    min,
                };
                (base, c)
            },
        );
        // ascending and apart: every other bound starts a range
        let gone = prop::collection::btree_set(any::<u64>(), 0..7).prop_map(|b| {
            let b: Vec<u64> = b.into_iter().collect();
            b.chunks_exact(2).map(|p| (p[0], p[1])).collect::<Vec<_>>()
        });
        let log = (
            ".{0,12}",
            prop::array::uniform5(any::<u64>()),
            any::<bool>(),
            prop::collection::vec(prop::array::uniform3(any::<u64>()), 0..4),
            gone,
            prop_oneof![Just(0u64), any::<u64>()],
        )
            .prop_map(|(writer, x, ooo, cold, gone, top)| LogSum {
                writer,
                epoch: x[0],
                trimmed: x[1],
                contig: x[2],
                high: x[3],
                ooo,
                packed: x[4],
                gone,
                top,
                cold: cold
                    .into_iter()
                    .map(|c| Cold {
                        base: c[0],
                        lo: c[1],
                        hi: c[2],
                    })
                    .collect(),
            });
        (
            age(),
            any::<u64>(),
            any::<u64>(),
            any::<u64>(),
            prop::collection::vec(cold, 0..4),
            prop::collection::vec(log, 0..4),
            any::<bool>(),
        )
            .prop_map(|(floor, bytes, epoch_floor, since, cold, logs, retired)| {
                StreamSum {
                    floor,
                    bytes,
                    epoch_floor,
                    since,
                    retired,
                    cold,
                    logs,
                }
            })
    }

    fn checkpoint() -> impl Strategy<Value = Checkpoint> {
        let v = || prop::collection::vec(any::<u64>(), 0..5);
        (
            prop::array::uniform6(any::<u64>()),
            prop::collection::vec((any::<u64>(), any::<u64>()), 0..4),
            v(),
            prop::collection::vec(
                (
                    any::<u64>(),
                    any::<u64>(),
                    prop::array::uniform3(any::<u64>()),
                ),
                0..4,
            ),
            prop::collection::vec((any::<u32>(), any::<u64>(), any::<u64>()), 0..4),
            prop::collection::vec((any::<u64>(), any::<u64>()), 0..4),
            (
                prop::collection::vec((any::<u64>(), any::<u64>()), 0..3),
                prop_oneof![Just(0u64), any::<u64>()],
            ),
        )
            .prop_map(
                |(x, ram, dead, segs, peers, boots, (doomed, residue))| Checkpoint {
                    cold_end: x[0],
                    contiguous: x[1],
                    floor: x[2],
                    totals: (x[3], x[4], x[5]),
                    ram,
                    dead,
                    segs: segs
                        .into_iter()
                        .map(|(b, e, t)| (b, e, (t[0], t[1], t[2])))
                        .collect(),
                    peers,
                    boots,
                    doomed,
                    residue,
                },
            )
    }

    /// Every way of damaging `b`: each byte flipped, cut at each length, a byte more.
    fn damaged(b: &[u8]) -> Vec<Vec<u8>> {
        let mut out: Vec<Vec<u8>> = (0..b.len())
            .map(|i| {
                let mut v = b.to_vec();
                v[i] ^= 0x41;
                v
            })
            .collect();
        out.extend((0..b.len()).map(|n| b[..n].to_vec()));
        out.push([b, &[0]].concat());
        out
    }

    proptest! {
        /// Why: a dormant stream comes back from its summary, so the summary must say exactly
        /// what RAM held, and a damaged one (a bad sector, another version) must be refused
        /// rather than read as some other stream's state.
        #[test]
        fn a_summary_round_trips_and_damage_is_refused(s in stream()) {
            let b = encode_stream(&s);
            prop_assert_eq!(decode_stream(&b), Some(s));
            for d in damaged(&b) {
                prop_assert_eq!(decode_stream(&d), None);
            }
        }

        #[test]
        fn a_checkpoint_round_trips_and_damage_is_refused(c in checkpoint()) {
            let b = encode_checkpoint(&c);
            prop_assert_eq!(decode_checkpoint(&b), Some(c));
            for d in damaged(&b) {
                prop_assert_eq!(decode_checkpoint(&d), None);
            }
        }

        /// Why: a node is rolled back to the release before it (docs/ARCHITECTURE.md,
        /// "Upgrading and rolling back"), which reads summaries and checkpoints up to version
        /// 4. What version 4 can say is written as version 4: a stream with no log packed or
        /// retired, and a checkpoint with nothing doomed (whose format did not change at 5, 6 or
        /// 7); only a packed log's summary is version 5, one with retired logs version 6, and
        /// those the releases before refuse loudly.
        /// Likewise each version for what it can say: only a log that dropped a range below its
        /// floor (`Log::gone`) makes a summary version 7, and a log out of order with its top
        /// known (`LogSum::top`) version 8, as a checkpoint with something doomed is.
        #[test]
        fn what_version_4_can_say_is_written_as_version_4(s in stream(), c in checkpoint()) {
            let mut plain = StreamSum { retired: false, ..s.clone() };
            plain.logs.iter_mut().for_each(|l| (l.packed, l.gone, l.top) = (0, vec![], 0));
            prop_assert_eq!(encode_stream(&plain), encode_stream_as(&plain, 4));
            let packed = s.logs.iter().any(|l| l.packed > 0);
            let gone = s.logs.iter().any(|l| !l.gone.is_empty());
            let top = s.logs.iter().any(|l| l.top > 0);
            let v = if top {
                8
            } else if gone {
                7
            } else if s.retired {
                6
            } else if packed {
                5
            } else {
                4
            };
            prop_assert_eq!(encode_stream(&s)[0], v);
            if !gone && !top {
                prop_assert_eq!(encode_stream(&s), encode_stream_as(&s, v));
            }
            let doomed = !c.doomed.is_empty() || c.residue > 0;
            prop_assert_eq!(encode_checkpoint(&c)[0], if doomed { 8 } else { 4 });
            let none = Checkpoint { doomed: vec![], residue: 0, ..c };
            prop_assert_eq!(decode_checkpoint(&encode_checkpoint(&none)), Some(none));
        }

        /// Why: a range a log dropped is what `reserve` refuses and a cursor passes over. One
        /// that is out of order, empty or touching the one before is damage, not a range: a
        /// summary holding one is refused.
        #[test]
        fn a_summary_whose_ranges_are_not_ascending_and_apart_is_refused(s in stream(), i in 0usize..4, how in 0u8..3) {
            let mut s = s;
            prop_assume!(!s.logs.is_empty());
            let n = s.logs.len();
            let l = &mut s.logs[i % n];
            match how {
                0 => l.gone.push((7, 7)),
                1 => l.gone = vec![(1, 3), (3, 5)],
                _ => l.gone = vec![(4, 6), (1, 2)],
            }
            prop_assert_eq!(decode_stream(&encode_stream(&s)), None);
        }

        /// Why: a node upgraded in place opens the summaries its older version wrote, from
        /// version 4 on (the oldest release features/upgrade.feature starts from writes 4 to 8,
        /// the lowest that says it all). One of version 3 (no LSN it was given up below) or 2
        /// (no epoch floor either), which no release kept since writes, or of any other version
        /// is refused, loudly, naming its format, not read as something else.
        #[test]
        fn summaries_of_version_4_still_read_and_older_or_another_is_refused(s in stream(), other: u8) {
            let mut s = StreamSum { epoch_floor: 0, since: 0, retired: false, ..s };
            // a version 4 summary (no pointer to a pack) reads as that stream, no log packed;
            // one of 4, 5 or 6 as a stream whose logs dropped all below their floors
            let packed = s.clone();
            s.logs.iter_mut().for_each(|l| (l.gone, l.top) = (vec![], 0));
            let mut v5 = s.clone();
            v5.logs.iter_mut().for_each(|l| l.packed |= 1);
            prop_assert_eq!(decode_stream(&encode_stream_as(&v5, 5)), Some(v5));
            s.logs.iter_mut().for_each(|l| l.packed = 0);
            let v4 = encode_stream_as(&s, 4);
            prop_assert_eq!(decode_stream(&v4), Some(s.clone()));
            prop_assert_eq!(decode_stream(&encode_stream(&packed)), Some(packed.clone()));
            // as version 3 wrote it: the same, without the byte of `since` after the floor's;
            // as version 2 did: without the floor's byte after the bytes either
            let mut at = W(vec![]);
            at.age(s.floor);
            at.u64(s.bytes);
            let at = 1 + at.0.len();
            let v3 = [&v4[..at + 1], &v4[at + 2..]].concat();
            prop_assert_eq!(v4[at + 1], 0, "since");
            let seal = |version: u8, body: &[u8]| {
                let mut v = [&[version][..], body].concat();
                let c = crc32c::crc32c(&v);
                v.extend_from_slice(&c.to_le_bytes());
                v
            };
            let body = &v3[1..v3.len() - 4];
            prop_assert_eq!(body[at - 1], 0, "the floor");
            let old = [&body[..at - 1], &body[at..]].concat();
            prop_assert_eq!(decode_stream(&seal(2, &old)), None);
            prop_assert_eq!(why(&seal(2, &old)), "format 2: this node reads 4 to 8");
            prop_assert_eq!(decode_stream(&seal(3, body)), None);
            prop_assert_eq!(why(&seal(3, body)), "format 3: this node reads 4 to 8");
            prop_assert_eq!(decode_stream(&encode_stream(&s)), Some(s));
            // the checkpoint did not change between them
            let c = encode_checkpoint(&Checkpoint::default());
            let c = &c[1..c.len() - 4];
            prop_assert_eq!(decode_checkpoint(&seal(4, c)), Some(Checkpoint::default()));
            prop_assert_eq!(decode_checkpoint(&seal(3, c)), None);
            if !(4..=VERSION).contains(&other) {
                prop_assert_eq!(why(&seal(other, c)), format!("format {other}: this node reads 4 to 8"));
                prop_assert_eq!(decode_stream(&seal(other, &old)), None);
                prop_assert_eq!(decode_stream(&seal(other, body)), None);
                prop_assert_eq!(decode_checkpoint(&seal(other, c)), None);
            }
        }

        /// Why: a node opens values another version wrote. Whatever the bytes, the decoders
        /// answer or refuse; they never panic or allocate what the bytes merely claim.
        #[test]
        fn any_bytes_decode_or_are_refused(b in prop::collection::vec(any::<u8>(), 0..200)) {
            let _ = decode_stream(&b);
            let _ = decode_checkpoint(&b);
            let _ = decode_retired(&b);
            // the same bytes behind a valid checksum and version: past the outer checks
            let mut v = vec![VERSION];
            v.extend_from_slice(&b);
            let c = crc32c::crc32c(&v);
            v.extend_from_slice(&c.to_le_bytes());
            let _ = decode_stream(&v);
            let _ = decode_checkpoint(&v);
            v[0] = RETIRED_VERSION;
            let c = crc32c::crc32c(&v[..v.len() - 4]);
            let n = v.len();
            v[n - 4..].copy_from_slice(&c.to_le_bytes());
            let _ = decode_retired(&v);
        }

        /// Why: a retired writer log's frontier is all that refuses a late retry or a repair of
        /// what retention took of it (spec/store/Retire.tla): it must read back as written, and
        /// a damaged one must be refused, not read as another frontier.
        /// Its dropped ranges too (`Log::gone`): without them a late batch between two is
        /// refused once the log is back, as one it forgot. One with none is version 1, which
        /// the release before reads.
        #[test]
        fn a_retired_log_round_trips_and_damage_is_refused(
            writer in ".{0,12}",
            x in prop::array::uniform5(any::<u64>()),
            ooo: bool,
            bounds in prop::collection::btree_set(any::<u64>(), 0..7),
        ) {
            let bounds: Vec<u64> = bounds.into_iter().collect();
            let l = LogSum {
                writer,
                epoch: x[0],
                trimmed: x[1],
                contig: x[2],
                high: x[3],
                ooo,
                gone: bounds.chunks_exact(2).map(|p| (p[0], p[1])).collect(),
                ..Default::default()
            };
            let b = encode_retired(&l, x[4]);
            prop_assert_eq!(b[0], if l.gone.is_empty() { 1 } else { 2 });
            prop_assert_eq!(decode_retired(&b), Some((l, x[4])));
            for d in damaged(&b) {
                prop_assert_eq!(decode_retired(&d), None);
            }
        }

        /// Why: a retired log is found by its key (a batch names it) and listed by its stream
        /// (a feed, the frontiers): the same one each way, its stream's alone, after a reopen.
        #[test]
        fn retired_logs_are_read_back_by_key_and_by_stream(
            logs in prop::collection::btree_set(("[ab]{1,2}", "[xy]{1,2}", 0u64..3), 1..6),
        ) {
            let d = tempfile::tempdir().unwrap();
            let p = d.path().join("s.redb");
            let id = |(stream, writer, epoch): &(String, String, u64)| crate::proto::LogId {
                stream: stream.clone(),
                writer: writer.clone(),
                epoch: *epoch,
            };
            let sum = |x: &(String, String, u64)| LogSum {
                writer: x.1.clone(),
                epoch: x.2,
                high: x.2 + 1,
                ..Default::default()
            };
            {
                let db = Db::open(&p, 1 << 20).unwrap();
                let vals: Vec<(Vec<u8>, Vec<u8>)> = (logs.iter())
                    .map(|x| (crate::proto::encode_log_key(&id(x)), encode_retired(&sum(x), x.2)))
                    .collect();
                db.commit(&Checkpoint::default(), &[], &vals).unwrap();
            }
            let db = Db::open(&p, 1 << 20).unwrap();
            for x in &logs {
                let key = crate::proto::encode_log_key(&id(x));
                prop_assert_eq!(db.retired(&key).unwrap(), Some((sum(x), x.2)));
            }
            let all = db.retired_from(&[]).unwrap();
            prop_assert_eq!(all.len(), logs.len());
            for stream in ["a", "b", "ab"] {
                let prefix = crate::proto::encode_log_key(&crate::proto::LogId {
                    stream: stream.into(),
                    writer: String::new(),
                    epoch: 0,
                });
                let mut got = db.retired_from(&prefix[..2 + stream.len()]).unwrap();
                got.sort_by(|a, b| (&a.1.writer, a.1.epoch).cmp(&(&b.1.writer, b.1.epoch)));
                let want: Vec<_> = (logs.iter())
                    .filter(|x| x.0 == stream)
                    .map(|x| (x.0.clone(), sum(x), x.2))
                    .collect();
                prop_assert_eq!(got, want);
            }
        }

        /// Why: what a commit wrote is what a reopened database reads, streams and checkpoint.
        #[test]
        fn a_commit_is_read_back_after_a_reopen(ss in prop::collection::vec(stream(), 1..4), c in checkpoint()) {
            let d = tempfile::tempdir().unwrap();
            let p = d.path().join("s.redb");
            let names: Vec<String> = (0..ss.len()).map(|i| format!("s{i}")).collect();
            {
                let db = Db::open(&p, 1 << 20).unwrap();
                prop_assert_eq!(db.checkpoint().unwrap(), None);
                prop_assert_eq!(db.stream("s0").unwrap(), None);
                let vals: Vec<(String, Vec<u8>)> =
                    names.iter().cloned().zip(ss.iter().map(encode_stream)).collect();
                db.commit(&c, &vals, &[]).unwrap();
            }
            let db = Db::open(&p, 1 << 20).unwrap();
            prop_assert_eq!(db.checkpoint().unwrap(), Some(c));
            let mut seen = vec![];
            db.each(|k, s| seen.push((k.to_string(), s))).unwrap();
            prop_assert_eq!(seen, names.into_iter().zip(ss).collect::<Vec<_>>());
        }
    }

    /// Why: a node that finds a summary or the checkpoint it does not read must say which
    /// format it found and which it reads (a value of format 2, which no release kept writes),
    /// or that it is damaged, wherever it reads one: one stream, every stream, a page of them.
    #[test]
    fn a_value_that_does_not_read_is_refused_naming_its_format_or_damage() {
        let d = tempfile::tempdir().unwrap();
        let db = Db::open(&d.path().join("streams.redb"), 1 << 20).unwrap();
        db.commit(&Checkpoint::default(), &[], &[]).unwrap();
        let v2 = |b: &[u8]| {
            let mut v = b.to_vec();
            v[0] = 2;
            let n = v.len() - 4;
            let c = crc32c::crc32c(&v[..n]);
            v[n..].copy_from_slice(&c.to_le_bytes());
            v
        };
        let put = |key: &str, v: &[u8], cp: Option<&[u8]>| {
            let tx = db.s().db.begin_write().unwrap();
            tx.open_table(STREAMS).unwrap().insert(key, v).unwrap();
            if let Some(cp) = cp {
                tx.open_table(META).unwrap().insert(CHECKPOINT, cp).unwrap();
            }
            tx.commit().unwrap();
            *lock(&db.s().table) = None;
        };
        let old = "format 2: this node reads 4 to 8";
        // one in the middle of the table hides none after it from a walk of every stream (a
        // node's inventory, retention's cut): those are visited, then it is refused, named
        let sum = |bytes| StreamSum {
            bytes,
            ..Default::default()
        };
        put("a", &encode_stream(&sum(1)), None);
        put("m", &v2(&encode_stream(&sum(2))), None);
        put("z", &encode_stream(&sum(3)), None);
        let mut seen = vec![];
        let e = db
            .each(|k, s| seen.push((k.to_string(), s.bytes)))
            .unwrap_err();
        assert_eq!(seen, [("a".to_string(), 1), ("z".to_string(), 3)]);
        assert!(e.contains("\"m\"") && e.contains(old), "{e}");
        let cp = v2(&encode_checkpoint(&Checkpoint::default()));
        put("s", &v2(&encode_stream(&StreamSum::default())), Some(&cp));
        assert!(db.checkpoint().unwrap_err().contains(old));
        assert!(db.stream("s").unwrap_err().contains(old));
        assert!(db.each(|_, _| ()).unwrap_err().contains(old));
        assert!(db.after("", |_, _| true).unwrap_err().contains(old));
        let mut bad = encode_stream(&StreamSum::default());
        bad[1] ^= 1;
        put("s", &bad, None);
        assert!(db.stream("s").unwrap_err().contains("(damaged)"));
        // of a format it reads, its checksum right, and not a summary all the same
        let mut short = encode_stream(&StreamSum::default());
        short.truncate(short.len() - 5);
        let c = crc32c::crc32c(&short);
        short.extend_from_slice(&c.to_le_bytes());
        put("s", &short, None);
        assert!(db.stream("s").unwrap_err().contains("(damaged)"));
    }

    /// Why: a node is killed at any time, also while it starts (a liveness probe that gives
    /// up on a long recovery, issue #76), and the first start of a new version finds what the
    /// version before wrote. Killed at any step of that start, the next one must find the
    /// checkpoint (the old one until the new one is whole) and open the database without
    /// walking all of it: opening used to commit without the allocator's state, so a kill
    /// before the start's checkpoint left a file whose every page the next start read to
    /// repair it, in silence.
    #[test]
    fn a_start_killed_at_any_step_leaves_the_checkpoint_and_a_database_that_opens_without_repair() {
        let d = tempfile::tempdir().unwrap();
        let p = d.path().join("streams.redb");
        let old = Checkpoint {
            cold_end: 7,
            contiguous: 9,
            ..Default::default()
        };
        let new = Checkpoint {
            cold_end: 9,
            contiguous: 9,
            boots: vec![(1, 9)],
            ..Default::default()
        };
        let sum = |bytes| StreamSum {
            bytes,
            ..Default::default()
        };
        let streams = |bytes| -> Vec<(String, Vec<u8>)> {
            (0..500)
                .map(|i| (format!("s{i:04}"), encode_stream(&sum(bytes))))
                .collect()
        };
        {
            // the version before: its checkpoint, then stopped
            let db = Db::open(&p, 1 << 20).unwrap();
            db.commit(&old, &streams(1), &[]).unwrap();
        }
        // the file as a kill leaves it: as it is while the node has it open
        let killed = |name: &str| {
            let image = d.path().join(name);
            std::fs::copy(&p, &image).unwrap();
            image
        };
        let check = |image: &std::path::Path, cp: &Checkpoint, bytes: u64| {
            let walks = Arc::new(std::sync::atomic::AtomicU64::new(0));
            let n = walks.clone();
            let copy = image.with_extension("copy");
            std::fs::copy(image, &copy).unwrap();
            let mut b = redb::Database::builder();
            b.set_repair_callback(move |_| {
                n.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            });
            drop(b.create(&copy).unwrap());
            let walks = walks.load(std::sync::atomic::Ordering::Relaxed);
            assert_eq!(walks, 0, "{}: repaired by a walk", image.display());
            let db = Db::open(image, 1 << 20).unwrap();
            assert_eq!(db.checkpoint().unwrap().as_ref(), Some(cp));
            assert_eq!(db.stream("s0007").unwrap(), Some(sum(bytes)));
            assert_eq!(db.streams().unwrap(), 500);
        };
        let db = Db::open(&p, 1 << 20).unwrap();
        check(&killed("opened"), &old, 1);
        assert_eq!(
            db.checkpoint().unwrap(),
            Some(old.clone()),
            "the version before"
        );
        db.set_failpoint(Some("summary:before_commit"));
        assert!(db.commit(&new, &streams(2), &[]).is_err());
        check(&killed("before"), &old, 1);
        db.set_failpoint(Some("summary:after_commit"));
        assert!(db.commit(&new, &streams(2), &[]).is_err());
        check(&killed("after"), &new, 2);
        // and a second kill during the start after any of those
        for name in ["opened", "before", "after"] {
            let image = d.path().join(name);
            let db = Db::open(&image, 1 << 20).unwrap();
            let again = d.path().join(format!("{name}-again"));
            std::fs::copy(&image, &again).unwrap();
            drop(db);
            let (cp, bytes) = if name == "after" {
                (&new, 2)
            } else {
                (&old, 1)
            };
            check(&again, cp, bytes);
        }
    }

    /// A value behind a valid version and checksum, as the decoders see it past those checks.
    fn sealed(body: &[u8]) -> Vec<u8> {
        let mut v = vec![VERSION];
        v.extend_from_slice(body);
        let c = crc32c::crc32c(&v);
        v.extend_from_slice(&c.to_le_bytes());
        v
    }

    #[test]
    fn a_stream_of_one_log_in_one_segment_has_a_summary_of_under_a_hundred_bytes() {
        // Why: each checkpoint writes the summary of every stream that changed, and each new
        // stream changed. Their size sets what the database writes per checkpoint (B-tree
        // pages, copied on write) and its size on disk per dormant stream. Its numbers are mostly
        // small: counts, sequences, an LSN, a time in milliseconds.
        let (lsn, t) = (40_000_000, 1_790_000_000_000);
        let s = StreamSum {
            floor: (t, 0, lsn),
            bytes: 64,
            epoch_floor: 0,
            since: 0,
            retired: false,
            cold: vec![(
                lsn - 1000,
                ColdStream {
                    end: lsn + 70_000,
                    batches: 1,
                    events: 1,
                    bytes: 64,
                    max_time: t,
                    min: (t, 0, lsn),
                },
            )],
            logs: vec![LogSum {
                writer: "s2".into(),
                epoch: 1,
                cold: vec![Cold {
                    base: lsn - 1000,
                    lo: 0,
                    hi: 1,
                }],
                trimmed: 0,
                contig: 1,
                high: 1,
                ooo: false,
                packed: 0,
                top: 0,
                gone: vec![],
            }],
        };
        let n = encode_stream(&s).len();
        assert!(n < 100, "{n} bytes");
    }

    #[test]
    fn a_number_longer_than_it_needs_or_past_64_bits_is_refused() {
        // Why: one number has one encoding, so a value reads back only as what was written: a
        // longer form of a number, or one past 64 bits, is damage, not some other number.
        let ok = |b: &[u8]| R(b).u64();
        assert_eq!(ok(&[0x7f]), Some(127));
        assert_eq!(ok(&[0x80, 0x01]), Some(128));
        let max = [0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01];
        assert_eq!(ok(&max), Some(u64::MAX));
        assert_eq!(ok(&[0x80, 0x00]), None, "a longer form of 0");
        assert_eq!(ok(&[0xff, 0x80, 0x00]), None, "a longer form of 127");
        let mut past = max;
        past[9] = 0x02;
        assert_eq!(ok(&past), None, "65 bits");
        assert_eq!(ok(&[0x80; 11]), None, "11 bytes");
        assert_eq!(ok(&[0x80]), None, "cut short");
        // the same behind a valid checksum: a checkpoint of that number is refused
        assert_eq!(decode_checkpoint(&sealed(&[0x80, 0x00])), None);
    }

    #[test]
    fn failpoints_fail_a_commit_before_or_after_it_is_durable() {
        let c = Checkpoint {
            cold_end: 7,
            ..Default::default()
        };
        let db = Db::memory().with_failpoint(Some("summary:before_commit"));
        // an operator reading the node's error can tell which store failed, and where
        let e = db.commit(&c, &[], &[]).unwrap_err().to_string();
        assert_eq!(e, "streams database: failpoint summary:before_commit");
        assert_eq!(db.checkpoint().unwrap(), None, "nothing written");
        let db = Db::memory().with_failpoint(Some("summary:after_commit"));
        assert!(db.commit(&c, &[], &[]).is_err());
        assert_eq!(db.checkpoint().unwrap(), Some(c), "durable, then the fault");
        db.share().set_failpoint(Some("summary:read"));
        assert!(
            db.stream("s").is_err() && db.each(|_, _| ()).is_err(),
            "shared by handles"
        );
    }
}
