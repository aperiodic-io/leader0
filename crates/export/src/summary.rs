//! Dormant streams on disk (docs/ARCHITECTURE.md, "Dormant streams").
//!
//! The store keeps a stream in RAM only while it is used; the rest are summaries in one redb
//! database (`<data_dir>/streams.redb`, already a dependency of the workspace, pure Rust, crash
//! safe by copy-on-write pages and a two-phase commit). Per stream one value: its retention
//! floor and totals, per absorbed segment its totals, and per writer log its frontier and its
//! sequence range per absorbed segment. One more value, the checkpoint, says up to where the
//! summaries cover the segment log: a restart replays only the log past it. A writer log that
//! holds nothing any more leaves its stream's summary for a value of its own in `retired`,
//! written in the same transaction (`Store::begin_checkpoint`, the Retire model in crates/models/src/store.rs).
//!
//! Values are this module's own format (versioned, CRC-32C), not redb's: a newer node refuses an
//! older one loudly instead of misreading it.

use leader0_storage::Lsn;
use redb::{ReadableDatabase, ReadableTable, ReadableTableMetadata, TableDefinition};
use std::sync::{Arc, Mutex};

/// A log's batches in one sealed segment: their sequences lie in `lo..hi`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Cold {
    pub base: Lsn,
    pub lo: u64,
    pub hi: u64,
}

/// A stream's batches still retained in one absorbed segment.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ColdStream {
    pub end: Lsn,
    pub batches: u64,
    pub events: u64,
    pub bytes: u64,
    pub max_time: u64,
    /// At most the age of its oldest batch (exact when absorbed).
    pub min: Age,
}

/// The order a stream trims in, oldest first: (append time, first sequence, LSN). A copy forward
/// keeps its time and sequence; append times tie (milliseconds), and the sequence then keeps a
/// log's batches in order where the copy's later LSN would not. The LSN only orders other logs.
pub type Age = (u64, u64, Lsn);

/// The node's copies of its owned streams (leader0-node's `owned`).
pub const OWNED: TableDefinition<&str, &[u8]> = TableDefinition::new("owned");
/// The export's ids (leader0-node's `export::ids`): by the table's scope, when its event was accepted (ms),
/// its log's key and its sequence; the dedup key itself (`proto::id_digest`'s seed is a
/// process's own).
pub const IDS: TableDefinition<(&str, u64, &[u8], u64), &[u8]> = TableDefinition::new("export_ids");
/// How far `IDS` holds all a log's ids: by the table's scope and the log's key.
pub const MARKS: TableDefinition<(&str, &[u8]), u64> = TableDefinition::new("export_marks");

const STREAMS: TableDefinition<&str, &[u8]> = TableDefinition::new("streams");
const META: TableDefinition<&str, &[u8]> = TableDefinition::new("meta");
/// Retired writer logs by their key (`proto::encode_log_key`: a stream's are together).
const RETIRED: TableDefinition<&[u8], &[u8]> = TableDefinition::new("retired");
const CHECKPOINT: &str = "checkpoint";
/// Present once a look at all the object store holds went through on this disk (`set_adopted`).
const ADOPTED: &str = "adopted";
/// The list of nodes a cluster adopted (`Db::placement`).
const PLACEMENT: &str = "placement";
/// Present from the database's creation (a new node's, or one's that lost its disk) until a
/// cluster's node took its peers' fences (`Db::clear_unfenced`).
const UNFENCED: &str = "unfenced";
/// The chunks the object store holds of each log (`tier::Uploader`): by the log's key and the
/// chunk's end, its pack and place there (`Remote`).
const REMOTE: TableDefinition<(&[u8], u64), &[u8]> = TableDefinition::new("remote");
/// The packs `REMOTE` names, by the number a row gives (`encode_pack_name`).
const PACK_NAMES: TableDefinition<u32, &[u8]> = TableDefinition::new("pack_names");
/// The compacted streams' snapshots, by stream (`node::encode_snapshot`, PCS2: its own magic
/// and CRC-32C).
const COMPACT: TableDefinition<&str, &[u8]> = TableDefinition::new("compact");

/// The format of a stream's summary, of the checkpoint and of the object store's rows (`REMOTE`,
/// `PACK_NAMES`); bumped on any change. It is the only one this release reads: a database of
/// any other (a release before wrote it) is refused by name (`why`). 12: a summary has its
/// epoch floor, the LSN it was given up below, whether some of its writer logs are retired (in
/// `RETIRED`), and per writer log a word no longer used (0), its highest LSN out of order
/// (`LogSum::top`), the newest append time of its batches (`LogSum::newest`) and the ranges it
/// dropped below its floor (`store::Log::gone`); the checkpoint has what deletes doom
/// (`Checkpoint::doomed`, the residue); the database holds the owned streams' copies
/// (`owned::TABLE`), the list of nodes a cluster adopted (`META`'s `placement`) and the compacted
/// streams' snapshots (`COMPACT`).
pub const VERSION: u8 = 12;
/// The format of a retired writer log's value; bumped on any change. 2 has the ranges it
/// dropped below its floor (as a summary's); one with none is written as 1, which says it all.
const RETIRED_VERSION: u8 = 2;

pub type Result<T> = std::result::Result<T, String>;

/// A chunk of a log the object store holds (`REMOTE`, keyed by the log and the chunk's end
/// `to`): the sequences `from..to`, in the pack `PACK_NAMES` names `pack`, at `off..off + len`,
/// of the log's generation `era`, its last batch accepted at `accept_ms`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Remote {
    pub pack: u32,
    pub from: u64,
    pub off: u64,
    pub len: u64,
    pub era: u32,
    pub accept_ms: u64,
}

/// A row of `REMOTE`, sealed as a summary is, of `VERSION`.
pub fn encode_remote(r: &Remote) -> Vec<u8> {
    let mut w = W(vec![VERSION]);
    for x in [
        r.pack as u64,
        r.from,
        r.off,
        r.len,
        r.era as u64,
        r.accept_ms,
    ] {
        w.u64(x);
    }
    w.done()
}

pub fn decode_remote(b: &[u8]) -> Option<Remote> {
    let (_, mut r) = open(b)?;
    let row = Remote {
        pack: r.u64()?.try_into().ok()?,
        from: r.u64()?,
        off: r.u64()?,
        len: r.u64()?,
        era: r.u64()?.try_into().ok()?,
        accept_ms: r.u64()?,
    };
    r.0.is_empty().then_some(row)
}

/// A pack's name in `PACK_NAMES`, sealed as a row is.
pub fn encode_pack_name(name: &str) -> Vec<u8> {
    let mut w = W(vec![VERSION]);
    w.str(name);
    w.done()
}

pub fn decode_pack_name(b: &[u8]) -> Option<String> {
    let (_, mut r) = open(b)?;
    let name = r.str()?;
    r.0.is_empty().then_some(name)
}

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
    /// The ranges of sequences it dropped below `trimmed`, ascending and apart (empty: all of
    /// `0..trimmed`, as every version before 6 means).
    pub gone: Vec<(u64, u64)>,
    /// For a log out of order, the highest LSN of a record of it (0: not known, written
    /// before version 8): what a delete of it dooms, wherever its trimmed records lie.
    pub top: Lsn,
    /// At least the append time (ms) of each batch it holds (`store::Log::newest`).
    pub newest: u64,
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
    open_in(b, VERSION..=VERSION)
}

/// Why a summary, the checkpoint or a row of the object store's is refused, for the error that
/// says so: the format it is of, where its checksum holds and it is not `VERSION`, or damage.
fn why(b: &[u8]) -> String {
    match open_in(b, 0..=u8::MAX) {
        Some((v, _)) if v != VERSION => format!(
            "format {v}: this release reads only format {VERSION} (a release before or after it \
             wrote it): start on an empty data directory"
        ),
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

/// Written as this version (`VERSION`), whatever it holds.
pub fn encode_stream(s: &StreamSum) -> Vec<u8> {
    // room for a stream of one log in one segment: no regrowth
    let mut w = W(Vec::with_capacity(256));
    w.0.push(VERSION);
    w.age(s.floor);
    w.u64(s.bytes);
    w.u64(s.epoch_floor);
    w.u64(s.since);
    w.u64(s.retired as u64);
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
        // (a word no longer used: the sequence a log was packed to, in a store gone since)
        w.u64(0);
        w.u64(l.top);
        w.u64(l.newest);
        w.u64(l.cold.len() as u64);
        for c in &l.cold {
            for x in [c.base, c.lo, c.hi] {
                w.u64(x);
            }
        }
        w.ranges(&l.gone);
    }
    w.done()
}

/// A summary, None where it does not decode.
pub fn decode_stream(b: &[u8]) -> Option<StreamSum> {
    let (_, mut r) = open(b)?;
    let mut s = StreamSum {
        floor: r.age()?,
        bytes: r.u64()?,
        epoch_floor: r.u64()?,
        since: r.u64()?,
        retired: flag(&mut r)?,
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
            // (after it, a word no longer used: 0)
            top: match r.u64()? {
                0 => r.u64()?,
                _ => return None,
            },
            newest: r.u64()?,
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
        l.gone = r.ranges()?;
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
/// range in a segment.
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
        top: 0,
        // (it holds nothing)
        newest: 0,
        gone: vec![],
    };
    let since = r.u64()?;
    if version >= 2 {
        // (none is written as version 1)
        l.gone = Some(r.ranges()?).filter(|g| !g.is_empty())?;
    }
    r.0.is_empty().then_some((l, since))
}

/// Of `VERSION`.
pub fn encode_checkpoint(c: &Checkpoint) -> Vec<u8> {
    let mut w = W(vec![VERSION]);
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
    // (the positions in peers' logs and this node's boots, which a node with no peers has none
    // of: their counts stay, for the format)
    w.u64(0);
    w.u64(0);
    w.u64(c.doomed.len() as u64);
    for &(lsn, at) in &c.doomed {
        w.u64(lsn);
        w.u64(at);
    }
    w.u64(c.residue);
    w.done()
}

pub fn decode_checkpoint(b: &[u8]) -> Option<Checkpoint> {
    let (_, mut r) = open(b)?;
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
    // (an older node's positions in peers' logs, and its boots: read past)
    for words in [3, 2] {
        for _ in 0..r.u64()? {
            for _ in 0..words {
                r.u64()?;
            }
        }
    }
    for _ in 0..r.u64()? {
        c.doomed.push((r.u64()?, r.u64()?));
    }
    c.residue = r.u64()?;
    r.0.is_empty().then_some(c)
}

/// The small writes whose freed pages are used again together (`Db::durable_in_runs`).
const RUN: u32 = 8;

/// What the handles of one database share.
struct Shared {
    /// The read that keeps the pages the last commits freed, and how many (`durable_in_runs`).
    /// (Before `db`, so it ends before the database closes, which frees what it can.)
    freed: Mutex<Option<(u32, redb::ReadTransaction)>>,
    db: redb::Database,
    /// Test fault injection: "summary:before_commit" fails a commit before it writes anything,
    /// "summary:after_commit" right after it is durable, "summary:read" every read.
    fail_at: Mutex<Option<&'static str>>,
    /// Summaries read (tests: what a restart costs).
    reads: std::sync::atomic::AtomicU64,
    /// The node's fatal flag (its log's, `Wal::fatal`), which a failed write sets (`fence_with`).
    fence: Mutex<Option<Arc<std::sync::atomic::AtomicBool>>>,
}

/// The summaries of dormant streams and the checkpoint.
pub struct Db(Option<Arc<Shared>>);

/// The databases open in this process, by path.
static OPEN: Registry<Shared> = Registry(parking_lot::Mutex::new(vec![]));

/// redb databases open in this process, by path: a node opened again in the process (a test's
/// restart) shares the one a node still closing holds (its last tasks keep it), as its segment
/// log does, since redb locks the file against a second open. The summaries' `Db` and the
/// owned streams' `Copies` keep one each.
pub struct Registry<T>(pub parking_lot::Mutex<Vec<(std::path::PathBuf, std::sync::Weak<T>)>>);

impl<T> Registry<T> {
    /// The database open at `path`, or `create`'s, kept for the next open.
    pub fn open<E>(
        &self,
        path: &std::path::Path,
        create: impl FnOnce() -> std::result::Result<T, E>,
    ) -> std::result::Result<Arc<T>, E> {
        let mut open = self.0.lock();
        open.retain(|(_, d)| d.strong_count() > 0);
        if let Some(d) = open
            .iter()
            .find(|(p, _)| p == path)
            .and_then(|(_, d)| d.upgrade())
        {
            return Ok(d);
        }
        let d = Arc::new(create()?);
        open.push((path.to_path_buf(), Arc::downgrade(&d)));
        Ok(d)
    }

    /// Drops a handle under the lock of the opens: the last one closes the database before an
    /// open can look, which then finds the file free, never still locked by a close on another
    /// thread (CI on an earlier change: a node opened again right after its shutdown).
    pub fn close(&self, handle: Option<Arc<T>>) {
        let _open = self.0.lock();
        drop(handle);
    }
}

/// A write of `db` whose commit takes the allocator's state with it: a kill costs the next
/// open no walk of the whole file (redb's quick repair).
pub fn write(
    db: &redb::Database,
) -> std::result::Result<redb::WriteTransaction, redb::TransactionError> {
    let mut tx = db.begin_write()?;
    tx.set_quick_repair(true);
    Ok(tx)
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

fn err(e: impl std::fmt::Display) -> String {
    format!("streams database: {e}")
}

impl Drop for Db {
    /// (`Registry::close`)
    fn drop(&mut self) {
        OPEN.close(self.0.take());
    }
}

impl Db {
    /// Opens (or creates) the database at `path`, with a page cache of at most `cache` bytes.
    /// The file is locked while open, against other processes; in this process an open shares
    /// the database a node still closing holds (its last tasks keep it), as its segment log does.
    pub fn open(path: &std::path::Path, cache: usize) -> Result<Db> {
        let create = || -> Result<Shared> {
            // (read from disk, not from pages a failed fsync left in the cache: fsyncgate, as
            // the log's active segment, `leader0_storage::log::drop_cached`)
            if path.exists() {
                leader0_storage::log::drop_cached(path).map_err(err)?;
            }
            let mut b = redb::Database::builder();
            let s = Db::shared(b.set_cache_size(cache).create(path).map_err(err)?)?;
            // (the file's directory entry, durable before a checkpoint is: Directory entries are
            // durable; lost, the next start rebuilds its summaries from the log, retention floors and
            // all, but not the owned streams' copies or a cluster's placement, 11 on: a rebuild
            // that finds owner logs is refused, `LocalNode::open_any`)
            let dir = path.parent().unwrap_or(".".as_ref());
            std::fs::File::open(dir)
                .and_then(|d| d.sync_all())
                .map_err(err)?;
            Ok(s)
        };
        Ok(Db(Some(OPEN.open(path, create)?)))
    }

    /// Both tables exist from the start: no read meets a missing one.
    fn shared(db: redb::Database) -> Result<Shared> {
        // (with the allocator's state, as every commit: a kill before the start's checkpoint
        // must not cost the next start a walk of the whole file)
        let tx = write(&db).map_err(err)?;
        // (in the write that makes the tables: a crash leaves neither or both)
        let new = tx.list_tables().map_err(err)?.next().is_none();
        if new {
            let mut t = tx.open_table(META).map_err(err)?;
            t.insert(UNFENCED, &[][..]).map_err(err)?;
        }
        tx.open_table(STREAMS).map_err(err)?;
        tx.open_table(META).map_err(err)?;
        tx.open_table(RETIRED).map_err(err)?;
        tx.open_table(REMOTE).map_err(err)?;
        tx.open_table(PACK_NAMES).map_err(err)?;
        tx.open_table(OWNED).map_err(err)?;
        tx.open_table(COMPACT).map_err(err)?;
        #[cfg(feature = "export")]
        {
            tx.open_table(IDS).map_err(err)?;
            tx.open_table(MARKS).map_err(err)?;
        }
        tx.commit().map_err(err)?;
        let (freed, fail_at, reads, fence) = Default::default();
        Ok(Shared {
            db,
            freed,
            fail_at,
            reads,
            fence,
        })
    }

    /// A database in RAM (a store without a data directory: tests and tools).
    pub fn memory() -> Db {
        let db = redb::Database::builder()
            .create_with_backend(redb::backends::InMemoryBackend::new())
            .expect("an in-memory database opens");
        Db(Some(Arc::new(Db::shared(db).expect("its tables"))))
    }

    /// A database in RAM, kept as the one open at `path` (a node started there shares it,
    /// `Registry`), whose fsyncs fail while `fail` is set, as a disk's would (tests).
    #[cfg(any(test, feature = "test-util"))]
    #[doc(hidden)]
    pub fn open_failing(path: &std::path::Path, fail: Arc<std::sync::atomic::AtomicBool>) -> Db {
        Db::open_counting(path, fail, Default::default())
    }

    /// `open_failing`, counting in `syncs` the fsyncs the database asks for (tests).
    #[cfg(any(test, feature = "test-util"))]
    #[doc(hidden)]
    pub fn open_counting(
        path: &std::path::Path,
        fail: Arc<std::sync::atomic::AtomicBool>,
        syncs: Arc<std::sync::atomic::AtomicU64>,
    ) -> Db {
        #[derive(Debug)]
        struct Failing(
            redb::backends::InMemoryBackend,
            Arc<std::sync::atomic::AtomicBool>,
            Arc<std::sync::atomic::AtomicU64>,
        );
        impl redb::StorageBackend for Failing {
            fn len(&self) -> std::io::Result<u64> {
                self.0.len()
            }
            fn read(&self, at: u64, out: &mut [u8]) -> std::io::Result<()> {
                self.0.read(at, out)
            }
            fn set_len(&self, len: u64) -> std::io::Result<()> {
                self.0.set_len(len)
            }
            fn sync_data(&self) -> std::io::Result<()> {
                self.2.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                match self.1.load(std::sync::atomic::Ordering::Acquire) {
                    true => Err(std::io::Error::from_raw_os_error(5)), // EIO
                    false => self.0.sync_data(),
                }
            }
            fn write(&self, at: u64, data: &[u8]) -> std::io::Result<()> {
                self.0.write(at, data)
            }
        }
        let create = || {
            let b = redb::backends::InMemoryBackend::new();
            let db = redb::Database::builder().create_with_backend(Failing(b, fail, syncs));
            Db::shared(db.map_err(err)?)
        };
        Db(Some(OPEN.open(path, create).unwrap()))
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

    pub fn fault(&self, at: &'static str) -> Result<()> {
        match *lock(&self.s().fail_at) == Some(at) {
            true => Err(err(format!("failpoint {at}"))),
            false => Ok(()),
        }
    }

    /// A failed write fences the node with `fatal` (its log's flag): redb latches the failure
    /// (every later commit and read of the file fails), and a commit whose fsync failed may
    /// have lost what it wrote, as a log's may (Ack means durable). The node exits (70) and
    /// recovers from its log at the next start.
    pub fn fence_with(&self, fatal: Arc<std::sync::atomic::AtomicBool>) {
        *lock(&self.s().fence) = Some(fatal);
    }

    /// Fences the node now: a failed write of the database stops it answering, as an fsync
    /// failure of its log does (`Ack means durable`).
    pub fn fence_now(&self) {
        if let Some(f) = &*lock(&self.s().fence) {
            f.store(true, std::sync::atomic::Ordering::Release);
        }
    }

    fn fenced<T, E>(&self, r: std::result::Result<T, E>) -> std::result::Result<T, E> {
        if r.is_err()
            && let Some(f) = &*lock(&self.s().fence)
        {
            f.store(true, std::sync::atomic::Ordering::Release);
        }
        r
    }

    /// A write of the database (`write`); a storage failure fences the node (`fence_with`).
    pub fn write(&self) -> std::result::Result<redb::WriteTransaction, redb::TransactionError> {
        let r = write(self.redb());
        match r {
            Err(redb::TransactionError::Storage(_)) => self.fenced(r),
            r => r,
        }
    }

    /// `tx` committed, durably; a failure fences the node (`fence_with`).
    pub fn durable(
        &self,
        tx: redb::WriteTransaction,
    ) -> std::result::Result<(), redb::CommitError> {
        let r = self.fenced(tx.commit());
        // (after it: a small write that committed before this one may begin its read only now)
        *lock(&self.s().freed) = None;
        r
    }

    /// `durable`, of a small write that comes again and again (an owned stream's copy): the
    /// pages the last `RUN` of them freed are used again all at once. A page freed is the next
    /// one written, one here and one there, each a write of the disk's own; many freed one
    /// after the other are written side by side, in fewer. What it keeps is the pages of `RUN`
    /// commits, each of up to a group of streams' records: any other write (`durable`) lets
    /// them go.
    pub fn durable_in_runs(
        &self,
        tx: redb::WriteTransaction,
    ) -> std::result::Result<(), redb::CommitError> {
        self.fenced(tx.commit())?;
        let mut freed = lock(&self.s().freed);
        match &mut *freed {
            Some((n, _)) if *n < RUN => *n += 1,
            f => {
                // (the one before ends first: a read as old as it would keep its pages)
                *f = None;
                *f = self.redb().begin_read().ok().map(|r| (1, r));
            }
        }
        Ok(())
    }

    /// The database itself (the owned streams' copies, `owned::Copies`, share it).
    pub fn redb(&self) -> &redb::Database {
        &self.s().db
    }

    /// The list of nodes a cluster adopted, as leader0-cluster encodes it (`set_placement`).
    pub fn placement(&self) -> anyhow::Result<Option<Vec<u8>>> {
        let tx = self.redb().begin_read()?;
        let got = tx.open_table(META)?.get(PLACEMENT)?;
        Ok(got.map(|v| v.value().to_vec()))
    }

    /// Stores the list of nodes a cluster adopted, durably before it returns.
    pub fn set_placement(&self, b: &[u8]) -> anyhow::Result<()> {
        self.fault("placement:write").map_err(anyhow::Error::msg)?;
        let tx = self.write()?;
        tx.open_table(META)?.insert(PLACEMENT, b)?;
        Ok(self.durable(tx)?)
    }

    /// Whether the node started on an empty disk and has not yet taken its peers' fences.
    pub fn unfenced(&self) -> anyhow::Result<bool> {
        let tx = self.redb().begin_read()?;
        Ok(tx.open_table(META)?.get(UNFENCED)?.is_some())
    }

    /// Records that it took them all, durably before it returns.
    pub fn clear_unfenced(&self) -> anyhow::Result<()> {
        let tx = self.write()?;
        tx.open_table(META)?.remove(UNFENCED)?;
        Ok(self.durable(tx)?)
    }

    /// A compacted stream's snapshot (`node::encode_snapshot`), if one was written.
    pub fn snapshot(&self, stream: &str) -> anyhow::Result<Option<Vec<u8>>> {
        let tx = self.redb().begin_read()?;
        let got = tx.open_table(COMPACT)?.get(stream)?;
        Ok(got.map(|v| v.value().to_vec()))
    }

    /// Writes the compacted streams' snapshots, in one commit, durably before it returns.
    pub fn set_snapshots(&self, snaps: &[(String, Vec<u8>)]) -> anyhow::Result<()> {
        let tx = self.write()?;
        {
            let mut t = tx.open_table(COMPACT)?;
            for (s, b) in snaps {
                t.insert(s.as_str(), b.as_slice())?;
            }
        }
        self.fault("snapshots:before_commit")
            .map_err(anyhow::Error::msg)?;
        Ok(self.durable(tx)?)
    }

    /// Summaries read by every handle of this database so far (tests).
    #[cfg(any(test, feature = "test-util"))]
    #[doc(hidden)]
    pub fn reads(&self) -> u64 {
        self.s().reads.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// The stream's summary, if it has one. Its read of the database ends with it: one kept open
    /// keeps every page freed since from being used again, and each write grows the file.
    pub fn stream(&self, stream: &str) -> Result<Option<StreamSum>> {
        self.fault("summary:read")?;
        (self.s().reads).fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let tx = self.s().db.begin_read().map_err(err)?;
        let t = tx.open_table(STREAMS).map_err(err)?;
        let got = t.get(stream).map_err(err)?;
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

    /// The rows of `REMOTE` of `log` whose chunk ends are within `lo..=hi`, in order (`rev`:
    /// backwards), all of them or the `first`.
    fn remote_range(
        &self,
        log: &crate::proto::LogId,
        (lo, hi): (u64, u64),
        rev: bool,
        first: bool,
    ) -> Result<Vec<(u64, Remote)>> {
        // (from the log's key to its key: never into another log's keys)
        let key = crate::proto::encode_log_key(log);
        let tx = self.s().db.begin_read().map_err(err)?;
        let t = tx.open_table(REMOTE).map_err(err)?;
        let mut it = t.range((&key[..], lo)..=(&key[..], hi)).map_err(err)?;
        let mut out = vec![];
        while let Some(kv) = if rev { it.next_back() } else { it.next() } {
            let (k, v) = kv.map_err(err)?;
            let refused = || {
                let why = why(v.value());
                err(format!(
                    "a row of REMOTE of {log:?} does not decode ({why})"
                ))
            };
            out.push((k.value().1, decode_remote(v.value()).ok_or_else(refused)?));
            if first {
                break;
            }
        }
        Ok(out)
    }

    /// The chunks the store holds of `log`, by their ends.
    pub fn remote_rows(&self, log: &crate::proto::LogId) -> Result<Vec<(u64, Remote)>> {
        self.remote_range(log, (0, u64::MAX), false, false)
    }

    /// The row of `log` ending at `to`.
    pub fn remote_row(&self, log: &crate::proto::LogId, to: u64) -> Result<Option<Remote>> {
        let got = self.remote_range(log, (to, to), false, true)?;
        Ok(got.into_iter().next().map(|r| r.1))
    }

    /// The chunk holding sequence `seq` of `log`: the first that ends past it, if it begins
    /// at or below it.
    pub fn remote_at(&self, log: &crate::proto::LogId, seq: u64) -> Result<Option<(u64, Remote)>> {
        Ok(self.remote_after(log, seq)?.filter(|(_, r)| r.from <= seq))
    }

    /// The first chunk of `log` that ends past `seq` (a cold read's: one past it where the
    /// store's log begins above `seq`).
    pub fn remote_after(
        &self,
        log: &crate::proto::LogId,
        seq: u64,
    ) -> Result<Option<(u64, Remote)>> {
        let got = self.remote_range(log, (seq.saturating_add(1), u64::MAX), false, true)?;
        Ok(got.into_iter().next())
    }

    /// Where the first and the last chunk the store holds of `log` end; None: it holds none.
    pub fn remote_ends(&self, log: &crate::proto::LogId) -> Result<Option<(u64, u64)>> {
        let first = self.remote_range(log, (0, u64::MAX), false, true)?;
        let last = self.remote_range(log, (0, u64::MAX), true, true)?;
        Ok(first.first().zip(last.first()).map(|(f, l)| (f.0, l.0)))
    }

    /// The logs `REMOTE` holds rows of whose keys begin with `prefix` (a stream's: its name's
    /// length and its name; every one: empty), a seek each.
    pub fn remote_logs(&self, prefix: &[u8]) -> Result<Vec<crate::proto::LogId>> {
        use std::ops::Bound::*;
        let tx = self.s().db.begin_read().map_err(err)?;
        let t = tx.open_table(REMOTE).map_err(err)?;
        let (mut out, mut from) = (vec![], (prefix.to_vec(), 0, false));
        loop {
            let at = (&from.0[..], from.1);
            let start = if from.2 { Excluded(at) } else { Included(at) };
            let mut it = t.range::<(&[u8], u64)>((start, Unbounded)).map_err(err)?;
            let Some(kv) = it.next() else { break };
            let key = kv.map_err(err)?.0.value().0.to_vec();
            if !key.starts_with(prefix) {
                break;
            }
            let log = crate::proto::decode_log_key(&key)
                .map_err(|_| err("a key of REMOTE is no log's"))?;
            out.push(log);
            from = (key, u64::MAX, true);
        }
        Ok(out)
    }

    /// The pack `REMOTE` names by `id`.
    pub fn pack_name(&self, id: u32) -> Result<Option<String>> {
        let tx = self.s().db.begin_read().map_err(err)?;
        let got = tx
            .open_table(PACK_NAMES)
            .map_err(err)?
            .get(id)
            .map_err(err)?;
        let refused = |b: &[u8]| err(format!("a pack's name does not decode ({})", why(b)));
        got.map(|v| decode_pack_name(v.value()).ok_or_else(|| refused(v.value())))
            .transpose()
    }

    /// Every pack `REMOTE` names, by its number.
    pub fn pack_names(&self) -> Result<Vec<(u32, String)>> {
        let tx = self.s().db.begin_read().map_err(err)?;
        let mut out = vec![];
        for kv in tx
            .open_table(PACK_NAMES)
            .map_err(err)?
            .iter()
            .map_err(err)?
        {
            let (k, v) = kv.map_err(err)?;
            let refused = || {
                err(format!(
                    "a pack's name does not decode ({})",
                    why(v.value())
                ))
            };
            out.push((k.value(), decode_pack_name(v.value()).ok_or_else(refused)?));
        }
        Ok(out)
    }

    /// The number the next pack named takes: one past the highest named.
    pub fn next_pack(&self) -> Result<u32> {
        let tx = self.s().db.begin_read().map_err(err)?;
        let t = tx.open_table(PACK_NAMES).map_err(err)?;
        let last = t.last().map_err(err)?;
        Ok(last.map_or(0, |(k, _)| k.value() + 1))
    }

    /// Names packs (`names`) and forgets others (`dropped`), and records rows of `REMOTE`
    /// (`rows`: each log, chunk end and row; None drops it), in one durable transaction.
    pub fn remote_commit(
        &self,
        names: &[(u32, String)],
        dropped: &[u32],
        rows: &[(crate::proto::LogId, u64, Option<Remote>)],
    ) -> Result<()> {
        let tx = self.write().map_err(err)?;
        {
            let mut n = tx.open_table(PACK_NAMES).map_err(err)?;
            for id in dropped {
                n.remove(id).map_err(err)?;
            }
            for (id, name) in names {
                n.insert(id, encode_pack_name(name).as_slice())
                    .map_err(err)?;
            }
            let mut t = tx.open_table(REMOTE).map_err(err)?;
            for (log, to, r) in rows {
                let key = crate::proto::encode_log_key(log);
                match r {
                    Some(r) => t
                        .insert((&key[..], *to), encode_remote(r).as_slice())
                        .map(drop),
                    None => t.remove((&key[..], *to)).map(drop),
                }
                .map_err(err)?;
            }
        }
        self.durable(tx).map_err(err)
    }

    /// Whether a look at all the object store holds went through on this disk (`set_adopted`):
    /// `REMOTE` then names what the store holds of the logs the node holds, after a restart
    /// too (what passes put since is recorded as they put it). A disk new to the store (a node
    /// replaced empty) has had none.
    pub fn adopted(&self) -> Result<bool> {
        let tx = self.s().db.begin_read().map_err(err)?;
        let got = tx.open_table(META).map_err(err)?.get(ADOPTED);
        Ok(got.map_err(err)?.is_some())
    }

    /// A look at all the object store holds went through (`tier::Uploader::adopt`, or every
    /// destination's in leader0-cluster's archive): recorded once, durable.
    pub fn set_adopted(&self) -> Result<()> {
        if self.adopted()? {
            return Ok(());
        }
        let tx = self.write().map_err(err)?;
        tx.open_table(META)
            .map_err(err)?
            .insert(ADOPTED, &[][..])
            .map_err(err)?;
        self.durable(tx).map_err(err)
    }

    /// A row's bytes and a pack name's as they are (a test's: of another format).
    #[cfg(any(test, feature = "test-util"))]
    #[doc(hidden)]
    pub fn remote_put_raw(&self, log: &crate::proto::LogId, to: u64, b: &[u8]) {
        let tx = write(&self.s().db).unwrap();
        {
            let mut t = tx.open_table(REMOTE).unwrap();
            let key = crate::proto::encode_log_key(log);
            t.insert((&key[..], to), b).unwrap();
            tx.open_table(PACK_NAMES).unwrap().insert(1, b).unwrap();
        }
        tx.commit().unwrap();
    }

    /// A stream's summary as `b`, whatever it is: a row that never reads again.
    #[cfg(any(test, feature = "test-util"))]
    #[doc(hidden)]
    pub fn put_raw(&self, stream: &str, b: &[u8]) {
        let tx = write(&self.s().db).unwrap();
        tx.open_table(STREAMS).unwrap().insert(stream, b).unwrap();
        tx.commit().unwrap();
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
        let tx = self.write().map_err(err)?;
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
        self.durable(tx).map_err(err)?;
        self.fault("summary:after_commit")
    }
}

#[cfg(test)]
mod props {
    use super::*;
    use proptest::prelude::*;

    /// Why: a store opened again in the process (a test's restart) opens the database while
    /// the last handle of the old one may be closing on another thread: the open must share
    /// it or find it closed, never find the file still locked (`Registry::close`, CI on an earlier change).
    #[test]
    fn an_open_while_the_last_handle_closes_finds_the_database() {
        let d = tempfile::tempdir().unwrap();
        let p = d.path().join("streams.redb");
        for _ in 0..1000 {
            let old = Db::open(&p, 1 << 20).unwrap();
            let closing = std::thread::spawn(move || drop(old));
            let again = Db::open(&p, 1 << 20);
            closing.join().unwrap();
            again.unwrap();
        }
    }

    /// Why: each write of an owned stream's copy puts its record on new pages and frees the old
    /// ones, and a stream looked up before it kept a read open, so that none was used again until the
    /// next checkpoint: the file, and the RAM that holds its pages, grew with every write.
    /// Whatever is read before the writes, the file stays within a few times what it holds.
    /// (Failed first: 200 writes of 4 KiB took a file of 143 KB to 18 MB.)
    #[test]
    fn writes_after_a_wake_use_the_pages_freed_before_them() {
        let d = tempfile::tempdir().unwrap();
        let p = d.path().join("streams.redb");
        let db = Db::open(&p, 1 << 20).unwrap();
        let len = || std::fs::metadata(&p).unwrap().len();
        let write = |n: u32| {
            let v = vec![n as u8; 4 << 10];
            db.set_snapshots(&[("s".into(), v)]).unwrap();
        };
        (0..50).for_each(write);
        let before = len();
        assert!(db.stream("s").unwrap().is_none(), "a wake reads");
        (0..200).for_each(write);
        assert!(len() <= before * 2, "{} from {before} bytes", len());
    }

    /// Why: a volume is sold by its writes a second, and an owned append's commit on the pages
    /// the one before it freed, scattered, took a quarter more of them than one at the file's
    /// end. Commits in runs write fewer stretches of the file than as many alone, keep the file
    /// bounded, and leave nothing kept past any other write.
    #[test]
    fn small_writes_in_runs_write_fewer_stretches_and_keep_the_file_bounded() {
        let written = |runs: bool| {
            let d = tempfile::tempdir().unwrap();
            let p = d.path().join("streams.redb");
            let db = Db::open(&p, 1 << 20).unwrap();
            let read = || std::fs::read(&p).unwrap();
            let write = |n: u32| {
                let tx = db.write().unwrap();
                let v = [n as u8; 200];
                (tx.open_table(STREAMS).unwrap())
                    .insert(format!("s{}", n % 40).as_str(), &v[..])
                    .unwrap();
                match runs {
                    true => db.durable_in_runs(tx).unwrap(),
                    false => db.durable(tx).unwrap(),
                }
            };
            (0..100).for_each(write);
            let (mut before, start, mut stretches) = (read(), read().len(), 0);
            for n in 100..300 {
                write(n);
                let after = read();
                let page = |b: &[u8], i: usize| b.get(i * 4096..(i + 1) * 4096).map(<[u8]>::to_vec);
                let changed = |i: &usize| page(&before, *i) != page(&after, *i);
                let changed: Vec<usize> = (0..after.len() / 4096).filter(changed).collect();
                stretches += 1 + changed.windows(2).filter(|w| w[1] != w[0] + 1).count();
                before = after;
            }
            assert!(
                before.len() <= start * 2,
                "{} from {start} bytes",
                before.len()
            );
            let size = before.len();
            assert_eq!(lock(&db.s().freed).is_some(), runs);
            db.set_snapshots(&[("s".into(), vec![1])]).unwrap();
            assert!(lock(&db.s().freed).is_none(), "another write keeps none");
            (stretches, size)
        };
        let ((alone, size), (runs, kept)) = (written(false), written(true));
        // (561 KB, 143 alone; 18 MB with a read that never ends)
        assert!(kept <= 1 << 20, "{kept} bytes in runs, {size} alone");
        assert!(
            runs * 10 <= alone * 9,
            "{runs} stretches in runs, {alone} alone"
        );
    }

    /// How many pages of the file at `path` the page cache holds, of how many (`mincore` over
    /// a mapping of it).
    #[allow(unsafe_code)]
    fn cached_pages(path: &std::path::Path) -> (usize, usize) {
        use std::os::fd::AsRawFd;
        let f = std::fs::File::open(path).unwrap();
        let len = f.metadata().unwrap().len() as usize;
        // SAFETY: a read-only shared mapping of a file this test owns, unmapped before return,
        // and one byte per page of it for `mincore` to fill
        unsafe {
            let p = libc::mmap(
                std::ptr::null_mut(),
                len,
                libc::PROT_READ,
                libc::MAP_SHARED,
                f.as_raw_fd(),
                0,
            );
            assert_ne!(p, libc::MAP_FAILED, "mmap");
            let mut v = vec![0u8; len.div_ceil(4096)];
            assert_eq!(libc::mincore(p, len, v.as_mut_ptr()), 0, "mincore");
            libc::munmap(p, len);
            (v.iter().filter(|b| **b & 1 == 1).count(), v.len())
        }
    }

    /// Why: fsyncgate, as for the log's active segment (`leader0_storage::log::drop_cached`).
    /// A failed fsync of the streams database fences the node, which exits; on ext4 and XFS the
    /// pages it did not write stay in the page cache, clean, with their new bytes, and the next
    /// start would read a checkpoint that is not on disk. The open drops the file's clean pages
    /// before redb reads it: of a file the cache held whole, it holds only what redb read again.
    #[test]
    fn the_open_reads_the_database_from_disk_not_from_the_page_cache() {
        let d = tempfile::tempdir().unwrap();
        let p = d.path().join("streams.redb");
        drop(Db::open(&p, 1 << 20).unwrap());
        std::fs::read(&p).unwrap();
        let (cached, pages) = cached_pages(&p);
        assert_eq!(cached, pages, "the file is cached whole");
        let _db = Db::open(&p, 1 << 20).unwrap();
        let (cached, pages) = cached_pages(&p);
        assert!(
            cached < pages,
            "the open read the database through the page cache: {cached} of {pages} pages cached"
        );
    }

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
            prop_oneof![Just(0u64), any::<u64>(), Just(u64::MAX)],
        )
            .prop_map(|(writer, x, ooo, cold, gone, top, newest)| LogSum {
                writer,
                epoch: x[0],
                trimmed: x[1],
                contig: x[2],
                high: x[3],
                ooo,
                gone,
                top,
                newest,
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
            .prop_map(
                |(floor, bytes, epoch_floor, since, cold, mut logs, retired)| {
                    // (some of a log's segments the stream's: what its newest time is rebuilt from)
                    for (l, (base, _)) in logs.iter_mut().zip(&cold) {
                        if let Some(c) = l.cold.first_mut() {
                            c.base = *base;
                        }
                    }
                    StreamSum {
                        floor,
                        bytes,
                        epoch_floor,
                        since,
                        retired,
                        cold,
                        logs,
                    }
                },
            )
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
            (
                prop::collection::vec((any::<u64>(), any::<u64>()), 0..3),
                prop_oneof![Just(0u64), any::<u64>()],
            ),
        )
            .prop_map(|(x, ram, dead, segs, (doomed, residue))| Checkpoint {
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
                doomed,
                residue,
            })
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

        /// Why: a checkpoint of this version written by a node with peers holds its positions
        /// in their logs and its boots, which a node of this build reads past, not for damage.
        #[test]
        fn a_checkpoint_with_a_peer_s_positions_reads_past_them(
            c in checkpoint(),
            positions in prop::collection::vec(any::<[u64; 3]>(), 0..4),
            boots in prop::collection::vec(any::<[u64; 2]>(), 0..4),
        ) {
            let body = |c: &Checkpoint| {
                let b = encode_checkpoint(c);
                b[..b.len() - 4].to_vec()
            };
            // (the bytes before the two counts: a checkpoint's whose last two counts and residue are 0)
            let before = body(&Checkpoint { doomed: vec![], residue: 0, ..c.clone() });
            let before = &before[..before.len() - 4];
            let mut w = W(before.to_vec());
            w.u64(positions.len() as u64);
            positions.iter().flatten().for_each(|&x| w.u64(x));
            w.u64(boots.len() as u64);
            boots.iter().flatten().for_each(|&x| w.u64(x));
            w.0.extend_from_slice(&body(&c)[before.len() + 2..]);
            prop_assert_eq!(decode_checkpoint(&w.done()), Some(c));
        }

        #[test]
        fn a_checkpoint_round_trips_and_damage_is_refused(c in checkpoint()) {
            let b = encode_checkpoint(&c);
            prop_assert_eq!(decode_checkpoint(&b), Some(c));
            for d in damaged(&b) {
                prop_assert_eq!(decode_checkpoint(&d), None);
            }
        }

        /// Why: a node reads only the summaries of its release: a summary is written as this
        /// version whatever it holds, a log's newest time with it, and reads back as written
        /// (one of another version is refused, `a_summary_of_a_version_before_this_one_is_
        /// refused_by_name`).
        #[test]
        fn a_summary_is_written_as_this_version_with_its_newest_times(s in stream(), c in checkpoint()) {
            let mut s = s;
            s.logs.iter_mut().for_each(|l| l.newest = l.newest.max(1));
            let b = encode_stream(&s);
            prop_assert_eq!(b[0], VERSION);
            prop_assert_eq!(decode_stream(&b), Some(s.clone()));
            // (the checkpoint is written as this version too: a release before it must refuse
            // a database whose owned streams, placement and snapshots it would not find)
            prop_assert_eq!(encode_checkpoint(&c)[0], VERSION);
            prop_assert_eq!(decode_checkpoint(&encode_checkpoint(&c)), Some(c.clone()));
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

        /// Why: a log's word no longer used is written 0, and one that is not is damage, not a
        /// word to read past: a summary holding one is refused.
        #[test]
        fn a_summary_whose_unused_word_is_not_0_is_refused(word in 1u64.., top: u64) {
            let l = LogSum { writer: "w".into(), top, ..Default::default() };
            let s = StreamSum { logs: vec![l], ..Default::default() };
            let b = encode_stream(&s);
            let body = &b[..b.len() - 4];
            // (the log's last: the word, its top, its newest, its cold and gone counts)
            let mut tail = W(vec![]);
            [0, top, 0, 0, 0].into_iter().for_each(|x| tail.u64(x));
            let at = body.len() - tail.0.len();
            prop_assert_eq!(&body[at..], &tail.0[..]);
            let mut w = W(body[..at].to_vec());
            [word, top, 0, 0, 0].into_iter().for_each(|x| w.u64(x));
            prop_assert_eq!(decode_stream(&b), Some(s));
            prop_assert_eq!(decode_stream(&w.done()), None);
        }

        /// Why: this release reads only the summaries, the checkpoint and the object store's
        /// rows it writes (`VERSION`): one of any version before it (a release before wrote it)
        /// or after is refused, loudly, naming its format and what the operator does, never
        /// read as something else.
        #[test]
        fn a_summary_of_a_version_before_this_one_is_refused_by_name(s in stream(), other: u8) {
            let seal = |version: u8, b: &[u8]| {
                let mut v = [&[version][..], &b[1..b.len() - 4]].concat();
                let c = crc32c::crc32c(&v);
                v.extend_from_slice(&c.to_le_bytes());
                v
            };
            let b = encode_stream(&s);
            prop_assert_eq!(decode_stream(&seal(VERSION, &b)), Some(s.clone()));
            let c = encode_checkpoint(&Checkpoint::default());
            prop_assert_eq!(decode_checkpoint(&seal(VERSION, &c)), Some(Checkpoint::default()));
            let r = encode_remote(&Remote::default());
            prop_assert_eq!(decode_remote(&seal(VERSION, &r)), Some(Remote::default()));
            for v in [4, 11, other].into_iter().filter(|&v| v != VERSION) {
                let said = format!(
                    "format {v}: this release reads only format {VERSION} (a release before or \
                     after it wrote it): start on an empty data directory"
                );
                prop_assert_eq!(decode_stream(&seal(v, &b)), None);
                prop_assert_eq!(why(&seal(v, &b)), said.clone());
                prop_assert_eq!(decode_checkpoint(&seal(v, &c)), None);
                prop_assert_eq!(why(&seal(v, &c)), said.clone());
                prop_assert_eq!(decode_remote(&seal(v, &r)), None);
                prop_assert_eq!(why(&seal(v, &r)), said);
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
        /// what retention took of it (the Retire model in crates/models/src/store.rs): it must read back as written, and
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
        };
        let old = "format 2: this release reads only format 12";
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
    /// up on a long recovery, an earlier change), and the first start of a new version finds what the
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
            floor: 1,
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
                top: 0,
                newest: t,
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

/// The `REMOTE` table (`tier`): the chunks the object store holds of each log.
#[cfg(test)]
mod props_remote {
    use super::*;
    use crate::proto::LogId;
    use proptest::prelude::*;

    fn row() -> impl Strategy<Value = Remote> {
        (
            any::<u32>(),
            any::<u64>(),
            any::<u64>(),
            any::<u64>(),
            any::<u32>(),
            any::<u64>(),
        )
            .prop_map(|(pack, from, off, len, era, accept_ms)| Remote {
                pack,
                from,
                off,
                len,
                era,
                accept_ms,
            })
    }

    fn log(stream: &str, epoch: u64) -> LogId {
        LogId {
            stream: stream.into(),
            writer: "w".into(),
            epoch,
        }
    }

    proptest! {
        /// Why: a row says where in the store a log's sequences are; one misread names other
        /// bytes. A row round-trips, and one damaged or cut short is refused, never read as
        /// another.
        #[test]
        fn a_remote_row_round_trips_and_damage_is_refused(r in row(), at in any::<prop::sample::Index>()) {
            let b = encode_remote(&r);
            prop_assert_eq!(b[0], VERSION);
            prop_assert_eq!(decode_remote(&b), Some(r));
            let i = at.index(b.len());
            let mut flipped = b.clone();
            flipped[i] ^= 1;
            prop_assert_eq!(decode_remote(&flipped), None);
            prop_assert_eq!(decode_remote(&b[..i]), None);
            prop_assert_eq!(decode_pack_name(&encode_pack_name("_/pack/1-0-0.9")), Some("_/pack/1-0-0.9".to_string()));
        }

        /// Why: a cold read takes the chunk of its sequence by the row `REMOTE` names for it
        /// (the first whose end is past it, checked to begin at or below it). For chunks that
        /// follow one another from where the log begins, every sequence finds the one that
        /// holds it, none past the last is found, and another log's rows (one whose stream's
        /// name begins with this one's) are never taken for this one's.
        #[test]
        fn a_look_up_for_a_sequence_returns_the_row_covering_it(
            begin in 0u64..5, cuts in prop::collection::vec(1u64..6, 1..6),
        ) {
            let db = Db::memory();
            let (a, b) = (log("s", 1), log("s/x", 1));
            let (mut rows, mut at) = (vec![], begin);
            for (i, n) in cuts.iter().enumerate() {
                let r = Remote { pack: i as u32, from: at, off: 0, len: 1, era: 0, accept_ms: 0 };
                rows.push((a.clone(), at + n, r));
                at += n;
            }
            let other = Remote { pack: 99, from: 0, off: 0, len: 1, era: 0, accept_ms: 0 };
            rows.push((b.clone(), 1000, other));
            let put: Vec<_> = rows.iter().map(|(l, to, r)| (l.clone(), *to, Some(*r))).collect();
            db.remote_commit(&[(0, "p".into())], &[], &put).unwrap();
            prop_assert_eq!(db.remote_ends(&a).unwrap(), Some((rows[0].1, at)));
            for seq in 0..at + 3 {
                let got = db.remote_at(&a, seq).unwrap();
                match got {
                    Some((to, r)) => prop_assert!(r.from <= seq && seq < to && r.pack != 99),
                    None => prop_assert!(seq < begin || seq >= at),
                }
                prop_assert_eq!(got.is_some(), seq >= begin && seq < at);
            }
            let mut logs = db.remote_logs(&[]).unwrap();
            logs.sort();
            prop_assert_eq!(logs, vec![a.clone(), b.clone()]);
            let key = crate::proto::encode_log_key(&a);
            prop_assert_eq!(db.remote_logs(&key[..3]).unwrap(), vec![a.clone()]);
            // a row dropped is gone, and its pack's name with the names dropped
            db.remote_commit(&[], &[0], &[(a.clone(), rows[0].1, None)]).unwrap();
            prop_assert_eq!(db.remote_row(&a, rows[0].1).unwrap(), None);
            prop_assert_eq!(db.pack_name(0).unwrap(), None);
            prop_assert_eq!(db.next_pack().unwrap(), 0);
        }
    }

    /// Why: a newer node's row read by this one would name bytes by a layout it does not know:
    /// it is refused, naming its format, as a summary is.
    #[test]
    fn a_row_of_a_newer_format_is_refused_naming_it() {
        let db = Db::memory();
        let r = Remote {
            pack: 1,
            from: 0,
            off: 0,
            len: 1,
            era: 0,
            accept_ms: 0,
        };
        db.remote_commit(&[(1, "p".into())], &[], &[(log("s", 1), 4, Some(r))])
            .unwrap();
        assert_eq!(db.remote_rows(&log("s", 1)).unwrap(), vec![(4, r)]);
        let mut b = encode_remote(&r);
        b.truncate(b.len() - 4);
        b[0] = VERSION + 1;
        let c = crc32c::crc32c(&b);
        b.extend_from_slice(&c.to_le_bytes());
        db.remote_put_raw(&log("s", 1), 4, &b);
        let e = db.remote_rows(&log("s", 1)).unwrap_err();
        assert!(e.contains(&format!("format {}", VERSION + 1)), "{e}");
        for e in [db.pack_name(1).unwrap_err(), db.pack_names().unwrap_err()] {
            assert!(e.contains(&format!("format {}", VERSION + 1)), "{e}");
        }
    }
}
