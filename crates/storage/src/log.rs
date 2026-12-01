//! The segment log: one per node.
//!
//! Files in `Config::dir`:
//! - `seg-<id>.log`: a segment. A 4 KiB header page (magic, id, generation, base LSN, CRC)
//!   followed by records (see `record`). Segments are written once, front to back.
//! - `seg-<id>.idx`: the index of a sealed segment, read from disk, not held in RAM (a node
//!   retains tens of millions of records): one fixed-size entry per record in LSN order, the
//!   same entries grouped by key (keys in byte order, each key's records by `first_seq`), and the
//!   key table. Rebuilt from the segment if missing, damaged or of an older version.
//! - `spare-<n>.log`: preallocated (zero-filled) or recycled segment files, ready to be renamed
//!   into place on a roll. A background thread keeps `Config::spares` of them.
//! - `MANIFEST`: two checksummed slots, written alternately: segments, generations, the retention
//!   floor. The manifest is a cache of what the segment headers already say: a successor segment
//!   with a valid header and contiguous LSNs is adopted even if the manifest missed it.
//!
//! Durability: `append` returns after `fdatasync`, or, with a deferred flush
//! (`Config::flush_delay_ms`), once written: the fsync then follows within the delay or once
//! `flush_bytes` are unsynced, as Redpanda's write caching does (the replicas carry durability in
//! between). Any I/O error on the write path is fatal (fsyncgate): the log refuses further writes
//! and the caller must restart and recover.

use crate::record::{self, Decoded, Meta};
use crate::{Error, Lsn, Result};
use std::collections::{HashMap, VecDeque};
// The log's files: the kernel's, or under `sim` (the deterministic simulation's build, never
// shipped) the simulated host's disk (turmoil's `unstable-fs`), where what was written but not
// synced is lost at the host's crash, torn at a block (spec/README.md, "Deterministic
// simulation"). Only the directory's `LOCK` stays on the kernel's (`lock_dir`).
use fs::{File, OpenOptions};
#[cfg(not(feature = "sim"))]
use std::fs;
use std::io::Write;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
#[cfg(feature = "sim")]
use turmoil::fs::shim::std::fs;
// What readers and the appender share (the segments, their entries, the tail cache, the LSN
// bounds): shuttle's in `model_shuttle`, which runs them under its schedules.
#[cfg(all(test, shuttle))]
use shuttle::sync::{RwLock, atomic::AtomicU64 as Bound};
#[cfg(not(all(test, shuttle)))]
use std::sync::{RwLock, atomic::AtomicU64 as Bound};

/// A segment's header page: what a roll adds to the log's bytes before any record.
pub const SEG_HEADER: u64 = 4096;
const SEG_MAGIC: u32 = u32::from_le_bytes(*b"PCSG");
const IDX_MAGIC: u32 = u32::from_le_bytes(*b"PCIX");
const MF_MAGIC: u32 = u32::from_le_bytes(*b"PCMF");
const FORMAT_VERSION: u32 = 1;
/// The index file's own version: 2 has fixed-size entries and the by-key section.
const IDX_VERSION: u32 = 2;
const IDX_HEADER: usize = 40;
const IDX_ENTRY: usize = 40;
/// ponytail: 64 KiB manifest slots hold ~1,300 segments (1.3 TB at 1 GiB); grow the slot when needed.
const MF_SLOT: usize = 64 << 10;
/// Largest write group. Bounds the recovery search window (2x this) on restart.
pub const MAX_GROUP: usize = 32 << 20;

#[derive(Clone, Debug)]
pub struct Config {
    pub dir: PathBuf,
    /// Size of each segment file, header page included.
    pub segment_size: u64,
    /// Preallocated spare segments to keep ready.
    pub spares: usize,
    /// Bytes of recent records kept in memory for tail readers.
    pub tail_cache_bytes: usize,
    /// How fast the background preallocator zero-fills a spare (0: unpaced). Full speed
    /// saturates the disk and the log's fsyncs queue behind it; 64 MiB/s readies a 1 GiB spare
    /// in 16 s. A roll that finds no spare fills one at full speed (counted in `roll_stalls`).
    pub prealloc_bytes_per_s: u64,
    /// A spare's space is reserved with `fallocate` (nothing written) rather than zero-filled,
    /// where the filesystem has it (else zero-filled). Either way it is taken before a roll
    /// needs it. Zeros (the default) make each later fsync cheaper: a group commit over a
    /// `fallocate`d extent converts it, which at high throughput is most of the fsync (#414).
    /// `fallocate` spares the disk a segment of writes per roll, which a disk shared by many
    /// small streams' nodes pays for in fsyncs.
    pub fallocate_spares: bool,
    /// 0: `append` fsyncs every group. Otherwise a group is acknowledged once written and the
    /// fsync is deferred to the caller's `flush` (or `begin_flush`), due once the oldest
    /// unsynced group is this old or `flush_bytes` are unsynced (`flush_due` says when).
    pub flush_delay_ms: u64,
    pub flush_bytes: u64,
    /// `precog-node`'s WAL thread (PostgreSQL's `commit_delay` and `commit_siblings`): once a
    /// group commit held at least `commit_siblings` batches, the next waits up to this many µs
    /// (and no longer than that group's write and fsync took) before its own, until as many
    /// have queued, so they share its fsync. 0: no wait. Acks still follow the group's fsync.
    pub commit_delay_us: u64,
    pub commit_siblings: usize,
    pub failpoints: Failpoints,
    /// Where `Log::open` is, for whoever reports it while it runs.
    pub progress: Arc<Progress>,
}

/// How far an open is: the segments it has opened (the one it is at included) of those the
/// log lists.
#[derive(Debug, Default)]
pub struct Progress {
    pub done: AtomicU64,
    pub total: AtomicU64,
}

/// Fault injection for tests. Leave at `Default` in production.
#[derive(Clone, Debug, Default)]
pub struct Failpoints {
    /// The data sync after this many successful ones fails.
    pub fail_data_sync_after: Option<u64>,
    /// Fail at a named step ("roll:after_spare_rename", "roll:after_header", "spare:fallocate",
    /// "spare:full",
    /// "roll:after_manifest", "roll:after_switch", "seal:before_index_sync",
    /// "retain:before_manifest", "retain:after_manifest").
    pub fail_at: Option<&'static str>,
    /// Every write of a sealed segment's index waits for this lock first.
    pub hold_index: Option<Arc<std::sync::Mutex<()>>>,
    /// Every data sync waits for this lock first: a test that holds it holds the log's syncs
    /// (and what waits for them) where they are.
    pub hold_data_sync: Option<Arc<std::sync::Mutex<()>>>,
    /// The node's checkpoint (the commit of its summary database, `precog-node`) waits for
    /// this lock first: a test that holds it holds that commit as a slow disk would.
    pub hold_checkpoint: Option<Arc<std::sync::Mutex<()>>>,
    /// Every commit of the control plane's log (`precog-cluster`'s consensus) waits for this
    /// lock first: a test that holds it holds the control plane as a slow disk would.
    pub hold_control_commit: Option<Arc<std::sync::Mutex<()>>>,
}

impl Config {
    pub fn new(dir: impl AsRef<Path>) -> Config {
        Config {
            dir: dir.as_ref().into(),
            segment_size: 1 << 30,
            spares: 1,
            tail_cache_bytes: 64 << 20,
            prealloc_bytes_per_s: 64 << 20,
            fallocate_spares: false,
            flush_delay_ms: 0,
            flush_bytes: 256 << 10,
            commit_delay_us: 0,
            commit_siblings: 4,
            failpoints: Failpoints::default(),
            progress: Arc::default(),
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct Stats {
    pub segments: usize,
    /// Bytes of records in the log (sealed segments' ends plus the active segment's offset).
    pub log_bytes: u64,
    /// Sealed segments whose index file was missing or invalid at startup and was rebuilt.
    pub index_rebuilds: u64,
    pub bytes: u64,
    pub recovery_scanned_bytes: u64,
    pub spare_hits: u64,
    pub roll_stalls: u64,
    pub recycled: u64,
    /// Files of dropped segments whose removal failed (the next open removes them).
    pub removes_failed: u64,
    /// Spares zero-filled (by the preallocator or on a roll that found none).
    pub spares_made: u64,
    /// Spares in the pool now, ready for the next roll.
    pub spares_ready: usize,
    pub cache_hits: u64,
    pub syncs: u64,
    /// Bytes the fsyncs so far made durable (a group commit's bytes: the difference across it).
    pub synced_bytes: u64,
}

/// A sealed segment as retention sees it: its LSNs `base..end`, the bytes it adds to the log and
/// the append time of its newest record.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Sealed {
    pub base: Lsn,
    pub end: Lsn,
    pub bytes: u64,
    pub max_time: u64,
}

#[derive(Clone, Debug)]
pub struct Record {
    pub lsn: Lsn,
    pub meta: Meta,
    pub payload: bytes::Bytes,
}

/// Index entry of one record.
#[derive(Clone, Debug)]
pub struct Entry {
    pub lsn: Lsn,
    pub segment: u64,
    pub offset: u64,
    pub payload_len: u32,
    pub meta: Meta,
}

#[derive(Clone, Debug)]
struct IdxEntry {
    offset: u64,
    len: u32,
    meta: Meta,
}

struct Seg {
    id: u64,
    generation: u64,
    base_lsn: Lsn,
    file: File,
    /// The active segment's index, in RAM; emptied once the segment is sealed.
    entries: RwLock<Vec<IdxEntry>>,
    /// A sealed segment's index, on disk.
    disk: OnceLock<DiskIdx>,
    /// No longer appended to. Its index may still be being written (`Log::roll`): till then
    /// it is read from `entries`.
    sealed: AtomicBool,
}

impl Seg {
    fn new(id: u64, generation: u64, base_lsn: Lsn, file: File, disk: Option<DiskIdx>) -> Seg {
        Seg {
            id,
            generation,
            base_lsn,
            file,
            entries: RwLock::new(vec![]),
            sealed: AtomicBool::new(disk.is_some()),
            disk: disk.map_or_else(OnceLock::new, OnceLock::from),
        }
    }

    // `entries` is locked before `disk` is checked: `seal` sets `disk` before it empties
    // `entries`, so a reader that finds `disk` unset still holds the full RAM index
    fn end_lsn(&self) -> Lsn {
        let ents = self.entries.read().unwrap();
        match self.disk.get() {
            Some(d) => self.base_lsn + d.n as u64,
            None => self.base_lsn + ents.len() as u64,
        }
    }

    /// Up to `limit` index entries from the segment's `rel`-th record.
    fn index(&self, rel: u64, limit: usize) -> Result<Vec<IdxEntry>> {
        let ents = self.entries.read().unwrap();
        match self.disk.get() {
            Some(d) => {
                drop(ents);
                let n = (d.n as u64).saturating_sub(rel).min(limit as u64) as u32;
                Ok(d.read(0, rel as u32, n)?.into_iter().map(|x| x.1).collect())
            }
            None => {
                let from = (rel as usize).min(ents.len());
                Ok(ents[from..ents.len().min(from.saturating_add(limit))].to_vec())
            }
        }
    }

    /// `(offset, len)` of the segment's `rel`-th record without copying its key.
    fn offset_len(&self, rel: u64) -> Result<Option<(u64, u32)>> {
        let ents = self.entries.read().unwrap();
        match self.disk.get() {
            Some(d) => {
                drop(ents);
                if rel >= d.n as u64 {
                    return Ok(None);
                }
                let mut b = [0u8; 12];
                let at = IDX_HEADER as u64 + rel * IDX_ENTRY as u64;
                d.file.read_exact_at(&mut b, at)?;
                Ok(Some((u64_at(&b, 0), u32_at(&b, 8))))
            }
            None => Ok(ents.get(rel as usize).map(|e| (e.offset, e.len))),
        }
    }
}

/// The most bytes of an index's key section one read takes for the keys a read of entries needs.
/// (A test's keys cross a few spans.)
const KEY_SPAN: u64 = if cfg!(test) { 1_024 } else { 262_144 };

/// A sealed segment's index file: `n` records, and per key where it is in the file and where its
/// run starts in the by-key section. The key bytes stay on disk: a segment holding millions of
/// streams' records costs 8 bytes of RAM per key, not the key.
struct DiskIdx {
    file: File,
    n: u32,
    /// The key section, up to the checksum: where `Keys` offsets count from, and its end.
    keys_at: u64,
    keys_end: u64,
    keys: Keys,
}

/// A sealed segment's keys in byte order: each one's (key record's offset in the key section,
/// run start in the by-key section). A run ends where the next starts (the last at `n`), a key
/// where the next key's record starts (the last at the section's end).
type Keys = Vec<(u32, u32)>;

impl DiskIdx {
    /// Key `k`'s bytes (one read).
    fn key(&self, k: u32) -> Result<Vec<u8>> {
        let (off, _) = *(self.keys.get(k as usize))
            .ok_or_else(|| Error::Corrupt(format!("index key {k} out of range")))?;
        let end =
            (self.keys.get(k as usize + 1)).map_or(self.keys_end, |x| self.keys_at + x.0 as u64);
        let at = self.keys_at + off as u64 + 10;
        let mut b = vec![0u8; end.saturating_sub(at) as usize];
        self.file.read_exact_at(&mut b, at)?;
        Ok(b)
    }

    /// Key `k`'s run in the by-key section: (start, length).
    fn run(&self, k: usize) -> (u32, u32) {
        let start = self.keys[k].1;
        let end = self.keys.get(k + 1).map_or(self.n, |x| x.1);
        (start, end - start)
    }

    /// The index of the key equal to `key`, if there is one (a binary search: a read a probe).
    fn find(&self, key: &[u8]) -> Result<Option<usize>> {
        let (mut lo, mut hi) = (0, self.keys.len());
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            match self.key(mid as u32)?.as_slice().cmp(key) {
                std::cmp::Ordering::Less => lo = mid + 1,
                std::cmp::Ordering::Greater => hi = mid,
                std::cmp::Ordering::Equal => return Ok(Some(mid)),
            }
        }
        Ok(None)
    }

    /// `(first_seq, count)` of entry `i` in the by-key section (one 12-byte read).
    fn seq_count_at(&self, i: u32) -> Result<(u64, u32)> {
        let mut b = [0u8; 12];
        let at = IDX_HEADER as u64 + (self.n as u64 + i as u64) * IDX_ENTRY as u64 + 16;
        self.file.read_exact_at(&mut b, at)?;
        Ok((u64_at(&b, 0), u32_at(&b, 8)))
    }

    /// `n` entries from the `i`-th of a section (0: by LSN, 1: by key), with each entry's key
    /// field: its key's index in `keys` (by LSN) or its record's index (by key).
    fn read(&self, section: u64, i: u32, n: u32) -> Result<Vec<(u32, IdxEntry)>> {
        let mut b = vec![0u8; n as usize * IDX_ENTRY];
        let at = IDX_HEADER as u64 + (section * self.n as u64 + i as u64) * IDX_ENTRY as u64;
        self.file.read_exact_at(&mut b, at)?;
        let key_of = |e: &[u8], at: u32| match section {
            0 => u32_at(e, 12),
            _ => self.key_of(at),
        };
        let mut want: Vec<u32> = (b.chunks_exact(IDX_ENTRY).zip(i..))
            .map(|(e, at)| key_of(e, at))
            .collect();
        want.sort_unstable();
        want.dedup();
        let keys = self.keys_of(&want)?;
        b.chunks_exact(IDX_ENTRY)
            .zip(i..)
            .map(|(e, at)| {
                let k = u32_at(e, 12);
                let key = &keys[want.binary_search(&key_of(e, at)).expect("a wanted key")];
                Ok((
                    k,
                    IdxEntry {
                        offset: u64_at(e, 0),
                        len: u32_at(e, 8),
                        meta: Meta {
                            key: key.clone(),
                            first_seq: u64_at(e, 16),
                            count: u32_at(e, 24),
                            tag: u32_at(e, 28),
                            time_ms: u64_at(e, 32),
                        },
                    },
                ))
            })
            .collect()
    }

    /// The bytes of keys `want` (sorted, distinct), in its order: those close together in the
    /// key section in one read, up to `KEY_SPAN` bytes (the dormant scan reads a whole index:
    /// a read a key was a pread a stream).
    fn keys_of(&self, want: &[u32]) -> Result<Vec<Vec<u8>>> {
        // key k's record: [start, end) of the file, its bytes 10 past the start
        let span = |k: u32| -> Result<(u64, u64)> {
            let (off, _) = *(self.keys.get(k as usize))
                .ok_or_else(|| Error::Corrupt(format!("index key {k} out of range")))?;
            let end = (self.keys.get(k as usize + 1))
                .map_or(self.keys_end, |x| self.keys_at + x.0 as u64);
            Ok((self.keys_at + off as u64, end))
        };
        let mut out = Vec::with_capacity(want.len());
        let mut rest = want;
        while let Some(&first) = rest.first() {
            let (start, _) = span(first)?;
            let fits = |k: &&u32| span(**k).is_ok_and(|(_, e)| e.saturating_sub(start) <= KEY_SPAN);
            let (here, after) = rest.split_at(rest.iter().take_while(fits).count().max(1));
            let (_, end) = span(here[here.len() - 1])?;
            let mut b = vec![0u8; end.saturating_sub(start) as usize];
            self.file.read_exact_at(&mut b, start)?;
            for &k in here {
                let (s, e) = span(k)?;
                let from = (s + 10).saturating_sub(start) as usize;
                let to = e.saturating_sub(start) as usize;
                out.push(b.get(from..to).unwrap_or_default().to_vec());
            }
            rest = after;
        }
        Ok(out)
    }

    /// The key whose by-key run holds position `i`.
    fn key_of(&self, i: u32) -> u32 {
        (self.keys.partition_point(|k| k.1 <= i) as u32).saturating_sub(1)
    }
}

struct Shared {
    segs: RwLock<Vec<Arc<Seg>>>,
    first_lsn: Bound,
    /// Published after the group that contains it is durable.
    next_lsn: Bound,
    cache: RwLock<TailCache>,
    cache_hits: AtomicU64,
    /// Why the index write a roll handed off failed (`Log::roll`): the log is fenced from
    /// then on, as by a failed fsync of its own (`Log::refuse_if_failed`).
    seal_failed: OnceLock<String>,
    /// Notified once that index write is published, or has failed (`Reader::wait_indexed`).
    indexed: (Mutex<()>, Condvar),
}

#[derive(Default)]
struct TailCache {
    recs: VecDeque<Record>,
    bytes: usize,
    cap: usize,
}

impl TailCache {
    fn push(&mut self, r: Record) {
        if self.cap == 0 {
            return;
        }
        self.bytes += r.payload.len();
        self.recs.push_back(r);
        while self.bytes > self.cap {
            let x = self.recs.pop_front().unwrap();
            self.bytes -= x.payload.len();
        }
    }
    fn get_ref(&self, lsn: Lsn) -> Option<&Record> {
        let first = self.recs.front()?.lsn;
        if lsn < first {
            return None;
        }
        // appends push contiguous LSNs; checking costs nothing and keeps a wrong slot impossible
        self.recs
            .get((lsn - first) as usize)
            .filter(|r| r.lsn == lsn)
    }
    fn get(&self, lsn: Lsn) -> Option<Record> {
        self.get_ref(lsn).cloned()
    }
    fn get_payload(&self, lsn: Lsn) -> Option<bytes::Bytes> {
        self.get_ref(lsn).map(|r| r.payload.clone())
    }
    fn clear(&mut self) {
        self.recs.clear();
        self.bytes = 0;
    }
}

const COALESCE_MAX_GAP: u64 = 65_536;
const COALESCE_MAX_SPAN: u64 = 4_194_304;

/// Groups sorted `(seg_idx, offset, len)` items into `(lo, hi, span, detach)` runs within the same
/// segment where consecutive items have gap `<= max_gap` and total span `<= max_span`. `detach` is
/// true when gap bytes exceed half the run so callers copy payloads out instead of pinning a sparse
/// slab.
fn coalesce_runs(
    items: &[(usize, u64, u32)],
    max_gap: u64,
    max_span: u64,
) -> Vec<(usize, usize, u64, bool)> {
    let mut runs = Vec::new();
    let mut lo = 0;
    while lo < items.len() {
        let (seg, start, len0) = items[lo];
        let mut end_off = start.saturating_add(len0 as u64);
        let mut useful = len0 as u64;
        let mut hi = lo + 1;
        while hi < items.len() {
            let (s, off, len) = items[hi];
            let next_end = end_off.max(off.saturating_add(len as u64));
            if s != seg || off.saturating_sub(end_off) > max_gap || next_end - start > max_span {
                break;
            }
            end_off = next_end;
            useful = useful.saturating_add(len as u64);
            hi += 1;
        }
        let span = end_off - start;
        runs.push((lo, hi, span, useful.saturating_mul(2) < span));
        lo = hi;
    }
    runs
}

/// Cheap, cloneable read handle; safe to use from any thread while the log appends.
#[derive(Clone)]
pub struct Reader {
    shared: Arc<Shared>,
}

impl Reader {
    /// The record at `lsn`, or `None` if it is not (or no longer) in the log.
    /// Damaged records are an error, never returned.
    pub fn read(&self, lsn: Lsn) -> Result<Option<Record>> {
        let s = &self.shared;
        if lsn >= s.next_lsn.load(Ordering::Acquire) || self.trimmed(lsn) {
            return Ok(None);
        }
        let hit = s.cache.read().unwrap().get(lsn);
        if let Some(r) = hit {
            s.cache_hits.fetch_add(1, Ordering::Relaxed);
            return Ok(Some(r));
        }
        self.read_disk(lsn)
    }

    /// `read`, from the disk whatever the tail cache holds: what a scrub checks. (Past the
    /// log's end no index entry is there; below its floor no segment, or a recycled one.)
    pub fn read_disk(&self, lsn: Lsn) -> Result<Option<Record>> {
        let s = &self.shared;
        let seg = {
            let segs = s.segs.read().unwrap();
            let i = segs.partition_point(|g| g.base_lsn <= lsn);
            if i == 0 {
                return Ok(None);
            }
            segs[i - 1].clone()
        };
        let Some(e) = seg.index(lsn - seg.base_lsn, 1)?.pop() else {
            return Ok(None);
        };
        let mut buf = vec![0u8; e.len as usize];
        seg.file.read_exact_at(&mut buf, e.offset)?;
        match record::decode(&buf, 0, seg.generation) {
            Decoded::Record { header, key, .. } if header.lsn == lsn => {
                let meta = meta_of(&header, key);
                let start = record::HEADER + header.key_len as usize;
                let end = header.len as usize;
                Ok(Some(Record {
                    lsn,
                    meta,
                    payload: bytes::Bytes::from(buf).slice(start..end),
                }))
            }
            // retention may have recycled the file under this read
            _ if self.trimmed(lsn) => Ok(None),
            _ => Err(Error::Corrupt(format!(
                "segment {} offset {}: record {lsn} fails validation",
                seg.id, e.offset
            ))),
        }
    }

    fn decode_payload(
        &self,
        seg: &Seg,
        lsn: Lsn,
        off: u64,
        bytes: &bytes::Bytes,
        range: std::ops::Range<usize>,
        detach: bool,
    ) -> Result<Option<bytes::Bytes>> {
        let start = range.start;
        match record::decode(&bytes[range], 0, seg.generation) {
            Decoded::Record { header, .. } if header.lsn == lsn => {
                let p_start = start + record::HEADER + header.key_len as usize;
                let p_end = start + header.len as usize;
                let payload = if detach {
                    bytes::Bytes::copy_from_slice(&bytes[p_start..p_end])
                } else {
                    bytes.slice(p_start..p_end)
                };
                Ok(Some(payload))
            }
            _ if self.trimmed(lsn) => Ok(None),
            _ => Err(Error::Corrupt(format!(
                "segment {} offset {off}: record {lsn} fails validation",
                seg.id
            ))),
        }
    }

    /// Raw payloads for `lsns`, in order: one tail-cache read lock for hits and coalesced
    /// contiguous `pread`s per segment for misses. Every record read from disk is validated with
    /// `record::decode` (CRC-32C, generation, LSN); a damaged or unreadable record returns `Err`
    /// at its slot without affecting earlier valid records.
    pub fn read_payload_many(&self, lsns: &[Lsn]) -> Vec<Result<Option<bytes::Bytes>>> {
        let s = &self.shared;
        let next = s.next_lsn.load(Ordering::Acquire);
        let first = s.first_lsn.load(Ordering::Acquire);
        let mut out: Vec<Result<Option<bytes::Bytes>>> =
            (0..lsns.len()).map(|_| Ok(None)).collect();
        let mut misses: Vec<(usize, Lsn)> = Vec::new();
        {
            let mut hits = 0u64;
            let c = s.cache.read().unwrap();
            for (i, &lsn) in lsns.iter().enumerate() {
                if !(first..next).contains(&lsn) {
                    continue;
                }
                if let Some(b) = c.get_payload(lsn) {
                    out[i] = Ok(Some(b));
                    hits += 1;
                } else {
                    misses.push((i, lsn));
                }
            }
            s.cache_hits.fetch_add(hits, Ordering::Relaxed);
        }
        if misses.is_empty() {
            return out;
        }
        let segs = s.segs.read().unwrap().clone();
        // (seg_idx, out_idx, lsn, off, len)
        let mut by_seg: Vec<(usize, usize, Lsn, u64, u32)> = Vec::with_capacity(misses.len());
        for (out_idx, lsn) in misses {
            let Some(seg_idx) = segs.partition_point(|g| g.base_lsn <= lsn).checked_sub(1) else {
                continue;
            };
            match segs[seg_idx].offset_len(lsn - segs[seg_idx].base_lsn) {
                Ok(Some((off, len))) => by_seg.push((seg_idx, out_idx, lsn, off, len)),
                Ok(None) => {}
                Err(e) => out[out_idx] = Err(e),
            }
        }
        by_seg.sort_unstable_by_key(|&(si, _, _, off, _)| (si, off));
        let keys: Vec<(usize, u64, u32)> = by_seg
            .iter()
            .map(|&(si, _, _, off, len)| (si, off, len))
            .collect();
        for (lo, hi, span, detach) in coalesce_runs(&keys, COALESCE_MAX_GAP, COALESCE_MAX_SPAN) {
            let seg = &segs[by_seg[lo].0];
            let run_start = by_seg[lo].3;
            let mut buf = vec![0u8; span as usize];
            match seg.file.read_exact_at(&mut buf, run_start) {
                Ok(()) => {
                    let bytes = bytes::Bytes::from(buf);
                    for &(_, out_idx, lsn, off, len) in &by_seg[lo..hi] {
                        let start = (off - run_start) as usize;
                        out[out_idx] = self.decode_payload(
                            seg,
                            lsn,
                            off,
                            &bytes,
                            start..start + len as usize,
                            detach,
                        );
                    }
                }
                Err(_) => {
                    for &(_, out_idx, lsn, off, len) in &by_seg[lo..hi] {
                        let mut one = vec![0u8; len as usize];
                        out[out_idx] = match seg.file.read_exact_at(&mut one, off) {
                            Ok(()) => {
                                let bytes = bytes::Bytes::from(one);
                                self.decode_payload(seg, lsn, off, &bytes, 0..len as usize, false)
                            }
                            Err(e) => Err(e.into()),
                        };
                    }
                }
            }
        }
        out
    }

    /// The append time of the record at `lsn`, from its segment's index (`None`: not in the log).
    pub fn time_ms(&self, lsn: Lsn) -> Result<Option<u64>> {
        let seg = {
            let segs = self.shared.segs.read().unwrap();
            match segs.partition_point(|g| g.base_lsn <= lsn).checked_sub(1) {
                Some(i) => segs[i].clone(),
                None => return Ok(None),
            }
        };
        let rel = lsn - seg.base_lsn;
        // the active segment's (every append asks): its entry in RAM, without a copy of its key
        if seg.disk.get().is_none()
            && let Some(e) = seg.entries.read().unwrap().get(rel as usize)
        {
            return Ok(Some(e.meta.time_ms));
        }
        Ok(seg.index(rel, 1)?.first().map(|e| e.meta.time_ms))
    }

    /// Below the retention floor.
    fn trimmed(&self, lsn: Lsn) -> bool {
        lsn < self.shared.first_lsn.load(Ordering::Acquire)
    }

    /// Index entries from `from`, at most `limit`, of durable records only (a sealed segment's
    /// are read from its index file). It looks only at the segments the window covers, from
    /// the one `from` is in: a caller reads a record at a time (a feed's own records,
    /// `Store::tail_picks`), and a look at each of a log's segments cost more than the read.
    pub fn entries(&self, from: Lsn, limit: usize) -> Result<Vec<Entry>> {
        let s = &self.shared;
        let end = s.next_lsn.load(Ordering::Acquire);
        let from = from.max(s.first_lsn.load(Ordering::Acquire));
        let segs: Vec<Arc<Seg>> = {
            let g = s.segs.read().unwrap();
            let at = g.partition_point(|x| x.base_lsn <= from).saturating_sub(1);
            g[at..].to_vec()
        };
        let mut out = Vec::new();
        for seg in segs {
            if out.len() >= limit {
                break;
            }
            let lsn = from.max(seg.base_lsn);
            let n = end.min(seg.end_lsn()).saturating_sub(lsn);
            let n = n.min((limit - out.len()) as u64) as usize;
            if n == 0 {
                continue;
            }
            let got = seg.index(lsn - seg.base_lsn, n)?;
            out.extend(
                got.into_iter()
                    .enumerate()
                    .map(|(i, e)| entry(&seg, lsn + i as u64, e)),
            );
        }
        Ok(out)
    }

    /// The sealed segments in the log: (first LSN, end LSN), oldest first.
    pub fn sealed(&self) -> Vec<(Lsn, Lsn)> {
        let segs = self.shared.segs.read().unwrap();
        segs.iter()
            .filter(|g| g.sealed.load(Ordering::Acquire))
            .map(|g| (g.base_lsn, g.end_lsn()))
            .collect()
    }

    /// Waits until the index of every sealed segment is published (a roll writes the newest
    /// one's after it returns), or its write has failed. For a caller that would read the
    /// segment by its index a lot and can wait (`Store::absorb`); a disk that hangs holds it.
    pub fn wait_indexed(&self) {
        let s = &self.shared;
        let pending = || {
            let segs = s.segs.read().unwrap();
            let mut it = segs.iter();
            s.seal_failed.get().is_none()
                && it.any(|g| g.sealed.load(Ordering::Acquire) && g.disk.get().is_none())
        };
        let mut g = s.indexed.0.lock().unwrap();
        while pending() {
            g = s.indexed.1.wait(g).unwrap();
        }
    }

    /// The sealed segments whose index is published, (first LSN, end LSN), oldest first: all
    /// of `sealed` but, for a moment after a roll, the newest (`Log::roll`). Until then
    /// `by_key` scans that one (`wait_indexed` waits for it).
    pub fn indexed(&self) -> Vec<(Lsn, Lsn)> {
        let segs = self.shared.segs.read().unwrap();
        segs.iter()
            .filter(|g| g.disk.get().is_some())
            .map(|g| (g.base_lsn, g.end_lsn()))
            .collect()
    }

    /// The records with this key of the sealed segment starting at `base`, by `first_seq` (two
    /// reads of its index file). None for the active segment or one no longer in the log.
    pub fn by_key(&self, base: Lsn, key: &[u8]) -> Result<Vec<Entry>> {
        self.by_key_from(base, key, 0)
    }

    /// Like `by_key`, binary-searching `first_seq` inside the key's sorted run so records whose
    /// non-overlapping range ends at or before `from_seq` are not read from the index file.
    pub fn by_key_from(&self, base: Lsn, key: &[u8], from_seq: u64) -> Result<Vec<Entry>> {
        let seg = {
            let segs = self.shared.segs.read().unwrap();
            match segs.iter().find(|g| g.base_lsn == base) {
                Some(g) => g.clone(),
                None => return Ok(vec![]),
            }
        };
        let ents = seg.entries.read().unwrap();
        let Some(d) = seg.disk.get() else {
            if !seg.sealed.load(Ordering::Acquire) {
                return Ok(vec![]);
            }
            // its index is being written (`Log::roll`): from its entries in RAM. ponytail: a
            // scan of the segment a lookup while it is written; an order by key in RAM if
            // lookups in that window show up
            let mut v: Vec<(usize, &IdxEntry)> = (ents.iter().enumerate())
                .filter(|(_, e)| e.meta.key == key)
                // what the search below skips on disk (0: all, as `by_key`)
                .filter(|(_, e)| {
                    from_seq == 0
                        || e.meta.first_seq as u128 + e.meta.count as u128 > from_seq as u128
                })
                .collect();
            v.sort_by_key(|(i, e)| (e.meta.first_seq, *i));
            let v = v
                .into_iter()
                .map(|(i, e)| entry(&seg, base + i as u64, e.clone()));
            return Ok(v.collect());
        };
        drop(ents);
        let Some(k) = d.find(key)? else {
            return Ok(vec![]);
        };
        let (start, n) = d.run(k);
        let mut lo = 0u32;
        if from_seq != 0 {
            let mut hi = n;
            while lo < hi {
                let mid = lo + (hi - lo) / 2;
                let (first, count) = d.seq_count_at(start + mid)?;
                if first as u128 + count as u128 <= from_seq as u128 {
                    lo = mid + 1;
                } else {
                    hi = mid;
                }
            }
        }
        Ok(d.read(1, start + lo, n - lo)?
            .into_iter()
            .map(|(rel, e)| entry(&seg, base + rel as u64, e))
            .collect())
    }

    pub fn next_lsn(&self) -> Lsn {
        self.shared.next_lsn.load(Ordering::Acquire)
    }

    pub fn first_lsn(&self) -> Lsn {
        self.shared.first_lsn.load(Ordering::Acquire)
    }

    pub fn clear_cache(&self) {
        self.shared.cache.write().unwrap().clear();
    }
}

fn entry(seg: &Seg, lsn: Lsn, e: IdxEntry) -> Entry {
    Entry {
        lsn,
        segment: seg.id,
        offset: e.offset,
        payload_len: e.len - (record::HEADER + e.meta.key.len()) as u32,
        meta: e.meta,
    }
}

fn meta_of(h: &record::Header, key: &[u8]) -> Meta {
    Meta {
        key: key.to_vec(),
        first_seq: h.first_seq,
        count: h.count,
        tag: h.tag,
        time_ms: h.time_ms,
    }
}

// ---------------------------------------------------------------------------
// manifest

#[derive(Clone, Debug, Default, PartialEq)]
struct MfSeg {
    id: u64,
    generation: u64,
    base_lsn: Lsn,
    sealed: bool,
    end_offset: u64,
    end_lsn: Lsn,
    max_time: u64,
}

#[derive(Clone, Debug, Default, PartialEq)]
struct Manifest {
    seq: u64,
    next_generation: u64,
    next_segment_id: u64,
    first_lsn: Lsn,
    segs: Vec<MfSeg>,
}

impl Manifest {
    fn encode(&self) -> Result<Vec<u8>> {
        let mut body = Vec::new();
        for v in [self.next_generation, self.next_segment_id, self.first_lsn] {
            body.extend_from_slice(&v.to_le_bytes());
        }
        body.extend_from_slice(&(self.segs.len() as u32).to_le_bytes());
        for s in &self.segs {
            for v in [s.id, s.generation, s.base_lsn] {
                body.extend_from_slice(&v.to_le_bytes());
            }
            body.push(s.sealed as u8);
            for v in [s.end_offset, s.end_lsn, s.max_time] {
                body.extend_from_slice(&v.to_le_bytes());
            }
        }
        if body.len() + 24 > MF_SLOT {
            return Err(Error::Invalid(format!(
                "manifest exceeds {MF_SLOT} bytes ({} segments)",
                self.segs.len()
            )));
        }
        let mut out = Vec::with_capacity(MF_SLOT);
        out.extend_from_slice(&MF_MAGIC.to_le_bytes());
        out.extend_from_slice(&FORMAT_VERSION.to_le_bytes());
        out.extend_from_slice(&self.seq.to_le_bytes());
        out.extend_from_slice(&(body.len() as u32).to_le_bytes());
        let mut h = crc32c::crc32c(&out[..20]);
        h = crc32c::crc32c_append(h, &body);
        out.extend_from_slice(&h.to_le_bytes());
        out.extend_from_slice(&body);
        out.resize(MF_SLOT, 0);
        Ok(out)
    }

    fn decode(b: &[u8]) -> Option<Manifest> {
        let h = b.get(..24)?;
        if u32_at(h, 0) != MF_MAGIC || u32_at(h, 4) != FORMAT_VERSION {
            return None;
        }
        let body = b.get(24..24usize.checked_add(u32_at(h, 16) as usize)?)?;
        if body.len() < 28 || crc32c::crc32c_append(crc32c::crc32c(&b[..20]), body) != u32_at(b, 20)
        {
            return None;
        }
        let mut m = Manifest {
            seq: u64_at(b, 8),
            next_generation: u64_at(body, 0),
            next_segment_id: u64_at(body, 8),
            first_lsn: u64_at(body, 16),
            segs: vec![],
        };
        let n = u32_at(body, 24) as usize;
        let mut o = 28;
        for _ in 0..n {
            if o + 49 > body.len() {
                return None;
            }
            m.segs.push(MfSeg {
                id: u64_at(body, o),
                generation: u64_at(body, o + 8),
                base_lsn: u64_at(body, o + 16),
                sealed: body[o + 24] == 1,
                end_offset: u64_at(body, o + 25),
                end_lsn: u64_at(body, o + 33),
                max_time: u64_at(body, o + 41),
            });
            o += 49;
        }
        Some(m)
    }
}

fn u32_at(b: &[u8], o: usize) -> u32 {
    u32::from_le_bytes(b[o..o + 4].try_into().unwrap())
}
fn u64_at(b: &[u8], o: usize) -> u64 {
    u64::from_le_bytes(b[o..o + 8].try_into().unwrap())
}

fn sync_dir(dir: &Path) -> std::io::Result<()> {
    #[cfg(feature = "sim")]
    return fs::sync_dir(dir);
    #[cfg(not(feature = "sim"))]
    File::open(dir)?.sync_all()
}

/// `f`, to run on another thread on this thread's disk: under `sim`, the simulated host's
/// (turmoil's `FsHandle`), which a thread outside the host's runtime has only once entered.
pub fn on_this_disk<T>(
    f: impl FnOnce() -> T + Send + 'static,
) -> impl FnOnce() -> T + Send + 'static {
    #[cfg(feature = "sim")]
    let disk = turmoil::fs::FsHandle::current();
    move || {
        #[cfg(feature = "sim")]
        let _on = disk.enter();
        f()
    }
}

fn seg_path(dir: &Path, id: u64) -> PathBuf {
    dir.join(format!("seg-{id:016}.log"))
}
fn idx_path(dir: &Path, id: u64) -> PathBuf {
    dir.join(format!("seg-{id:016}.idx"))
}

fn seg_header(id: u64, generation: u64, base_lsn: Lsn) -> Vec<u8> {
    let mut b = Vec::with_capacity(SEG_HEADER as usize);
    b.extend_from_slice(&SEG_MAGIC.to_le_bytes());
    b.extend_from_slice(&FORMAT_VERSION.to_le_bytes());
    for v in [id, generation, base_lsn] {
        b.extend_from_slice(&v.to_le_bytes());
    }
    let c = crc32c::crc32c(&b);
    b.extend_from_slice(&c.to_le_bytes());
    b.resize(SEG_HEADER as usize, 0);
    b
}

/// (id, generation, base_lsn) of a segment file, if its header is valid.
fn read_seg_header(f: &File) -> Option<(u64, u64, Lsn)> {
    let mut b = [0u8; 36];
    f.read_exact_at(&mut b, 0).ok()?;
    if u32_at(&b, 0) != SEG_MAGIC
        || u32_at(&b, 4) != FORMAT_VERSION
        || crc32c::crc32c(&b[..32]) != u32_at(&b, 32)
    {
        return None;
    }
    Some((u64_at(&b, 8), u64_at(&b, 16), u64_at(&b, 24)))
}

fn idx_entry(b: &mut Vec<u8>, e: &IdxEntry, k: u32) {
    b.extend_from_slice(&e.offset.to_le_bytes());
    b.extend_from_slice(&e.len.to_le_bytes());
    b.extend_from_slice(&k.to_le_bytes());
    b.extend_from_slice(&e.meta.first_seq.to_le_bytes());
    b.extend_from_slice(&e.meta.count.to_le_bytes());
    b.extend_from_slice(&e.meta.tag.to_le_bytes());
    b.extend_from_slice(&e.meta.time_ms.to_le_bytes());
}

/// Header (magic, version, id, generation, base LSN, n records, k keys), n entries by LSN (key
/// field: the key's index), the same n entries by key (key field: the record's index), the k
/// keys (run start, run length, key length u16, key), CRC-32C of all before it.
fn encode_index(id: u64, generation: u64, base_lsn: Lsn, ents: &[IdxEntry]) -> Vec<u8> {
    // each record's key index, looked up once: a segment has many records of few keys, and
    // the lookup per comparison of the sort below took a second per 400k records, on the WAL
    // thread at every roll (issue #60)
    let keys: std::collections::BTreeSet<&[u8]> =
        ents.iter().map(|e| e.meta.key.as_slice()).collect();
    let keys: Vec<&[u8]> = keys.into_iter().collect();
    let key = |e: &IdxEntry| keys.binary_search(&e.meta.key.as_slice()).unwrap() as u32;
    let key: Vec<u32> = ents.iter().map(key).collect();
    let mut b = Vec::with_capacity(IDX_HEADER + ents.len() * 2 * IDX_ENTRY + 4);
    b.extend_from_slice(&IDX_MAGIC.to_le_bytes());
    b.extend_from_slice(&IDX_VERSION.to_le_bytes());
    for v in [id, generation, base_lsn] {
        b.extend_from_slice(&v.to_le_bytes());
    }
    b.extend_from_slice(&(ents.len() as u32).to_le_bytes());
    b.extend_from_slice(&(keys.len() as u32).to_le_bytes());
    for (e, &k) in ents.iter().zip(&key) {
        idx_entry(&mut b, e, k);
    }
    let mut by_key: Vec<u32> = (0..ents.len() as u32).collect();
    by_key.sort_unstable_by_key(|&i| (key[i as usize], ents[i as usize].meta.first_seq, i));
    for &i in &by_key {
        idx_entry(&mut b, &ents[i as usize], i);
    }
    let mut start = 0u32;
    for (k, kb) in keys.iter().enumerate() {
        let n = by_key[start as usize..]
            .iter()
            .take_while(|&&i| key[i as usize] == k as u32)
            .count() as u32;
        b.extend_from_slice(&start.to_le_bytes());
        b.extend_from_slice(&n.to_le_bytes());
        b.extend_from_slice(&(kb.len() as u16).to_le_bytes());
        b.extend_from_slice(kb);
        start += n;
    }
    let c = crc32c::crc32c(&b);
    b.extend_from_slice(&c.to_le_bytes());
    b
}

/// Checks an index file and returns its record count, its key table and where its key section
/// starts and ends.
fn decode_index(
    b: &[u8],
    id: u64,
    generation: u64,
    base_lsn: Lsn,
) -> Option<(u32, Keys, (u64, u64))> {
    let (body, crc) = b.split_at_checked(b.len().checked_sub(4)?)?;
    if crc32c::crc32c(body) != u32_at(crc, 0) {
        return None;
    }
    let h = body.get(..IDX_HEADER)?;
    if u32_at(h, 0) != IDX_MAGIC || u32_at(h, 4) != IDX_VERSION {
        return None;
    }
    if (u64_at(h, 8), u64_at(h, 16), u64_at(h, 24)) != (id, generation, base_lsn) {
        return None;
    }
    let (n, k) = (u32_at(h, 32), u32_at(h, 36));
    let at = IDX_HEADER.checked_add((n as usize).checked_mul(2 * IDX_ENTRY)?)?;
    let section = body.get(at..)?;
    let mut rest = section;
    let mut keys = Vec::with_capacity((k as usize).min(section.len() / 10));
    let (mut next, mut prev): (u32, Option<&[u8]>) = (0, None);
    for _ in 0..k {
        let e = rest.get(..10)?;
        let (start, len) = (u32_at(e, 0), u32_at(e, 4));
        let key = rest.get(10..10 + u16::from_le_bytes(e[8..10].try_into().unwrap()) as usize)?;
        // the runs tile the by-key section in key order
        if start != next || prev.is_some_and(|p| p >= key) {
            return None;
        }
        next = start.checked_add(len)?;
        let off = u32::try_from(section.len() - rest.len()).ok()?;
        rest = &rest[10 + key.len()..];
        prev = Some(key);
        keys.push((off, start));
    }
    (rest.is_empty() && next == n).then_some((n, keys, (at as u64, body.len() as u64)))
}

/// Writes a sealed segment's index file and opens it for reads.
fn write_index(dir: &Path, seg: &Seg, ents: &[IdxEntry], fp: &Failpoints) -> Result<DiskIdx> {
    let b = encode_index(seg.id, seg.generation, seg.base_lsn, ents);
    let tmp = dir.join(format!("seg-{:016}.idx.tmp", seg.id));
    let mut f = File::create(&tmp)?;
    f.write_all(&b)?;
    if fp.fail_at == Some("seal:before_index_sync") {
        return Err(std::io::Error::other("failpoint seal:before_index_sync").into());
    }
    f.sync_all()?;
    fs::rename(&tmp, idx_path(dir, seg.id))?;
    sync_dir(dir)?;
    let (n, keys, (keys_at, keys_end)) =
        decode_index(&b, seg.id, seg.generation, seg.base_lsn).unwrap();
    Ok(DiskIdx {
        file: File::open(idx_path(dir, seg.id))?,
        n,
        keys_at,
        keys_end,
        keys,
    })
}

/// Seals `seg`: its index goes to disk and leaves RAM.
fn seal(dir: &Path, seg: &Seg, fp: &Failpoints) -> Result<()> {
    let _held = fp.hold_index.as_ref().map(|h| h.lock());
    seg.sealed.store(true, Ordering::Release);
    let d = write_index(dir, seg, &seg.entries.read().unwrap(), fp)?;
    let _ = seg.disk.set(d);
    *seg.entries.write().unwrap() = Vec::new();
    Ok(())
}

// ---------------------------------------------------------------------------
// spare preallocation

struct Spares {
    pool: Mutex<Vec<PathBuf>>,
    cv: Condvar,
    stop: AtomicBool,
    target: usize,
    size: u64,
    rate: u64,
    /// `Config::fallocate_spares`, and what `fallocate` answers instead under the failpoints
    /// `spare:fallocate` (the filesystem has none) and `spare:full`.
    fallocate: bool,
    fault: Option<rustix::io::Errno>,
    dir: PathBuf,
    counter: AtomicU64,
    made: AtomicU64,
    /// Until when the log counts as recycling: `RECYCLING` after retention last recycled a
    /// segment into the pool.
    recycling_until: Mutex<Option<std::time::Instant>>,
    /// The spares that were segments (recycled, or found at the open): they hold the bytes
    /// they held until a roll writes over them (`Log::drop_until_with`, `Log::roll`).
    recycled: Mutex<std::collections::HashSet<PathBuf>>,
}

/// A log that recycled a segment this recently is at its retention budget: each roll is followed
/// by a recycle, so the preallocator waits up to `RECYCLE_WAIT` for one before zero-filling.
const RECYCLING: std::time::Duration = std::time::Duration::from_secs(60);
const RECYCLE_WAIT: std::time::Duration = std::time::Duration::from_secs(5);

impl Spares {
    /// Waits (pool lock held) while the pool is short but a recycle is due; true when the pool
    /// filled up meanwhile.
    fn wait_for_recycle<'a>(
        &self,
        mut pool: std::sync::MutexGuard<'a, Vec<PathBuf>>,
    ) -> (std::sync::MutexGuard<'a, Vec<PathBuf>>, bool) {
        let recycling = self
            .recycling_until
            .lock()
            .unwrap()
            .is_some_and(|u| u.checked_duration_since(crate::clock::now()).is_some());
        if !recycling {
            return (pool, false);
        }
        let until = crate::clock::now() + RECYCLE_WAIT;
        while pool.len() < self.target && !self.stop.load(Ordering::Acquire) {
            let Some(left) = until.checked_duration_since(crate::clock::now()) else {
                return (pool, false);
            };
            pool = self.cv.wait_timeout(pool, left).unwrap().0;
        }
        let filled = pool.len() >= self.target;
        (pool, filled)
    }

    /// Creates one spare file, its space reserved by `fallocate` (`reserve`) or zero-filled,
    /// durably named; `paced`: zeros at `rate`, synced every 4 MiB, so they never flood the disk
    /// the log fsyncs on.
    fn make(&self, paced: bool) -> std::io::Result<PathBuf> {
        let n = self.counter.fetch_add(1, Ordering::Relaxed);
        let tmp = self.dir.join(format!("spare-tmp-{n}"));
        let path = self.dir.join(format!("spare-{n:08}.log"));
        let f = File::create(&tmp)?;
        self.made.fetch_add(1, Ordering::Relaxed);
        let zeros = vec![0u8; 4 << 20]; // paced, each chunk is synced
        let (start, mut done) = (crate::clock::now(), 0u64);
        let mut fallocate = self.fallocate;
        while done < self.size {
            let k = (self.size - done).min(zeros.len() as u64) as usize;
            // the chunk's space reserved, at the zeros' pace (a spare reserved at once takes its
            // segment of disk at the open: `spares_are_filled_at_a_paced_rate_in_the_background`),
            // or zeros where the filesystem has no `fallocate`
            fallocate = fallocate && self.reserve(&f, done, k as u64)?;
            if !fallocate {
                f.write_all_at(&zeros[..k], done)?;
            }
            done += k as u64;
            if paced && self.rate > 0 {
                f.sync_data()?;
                let due = std::time::Duration::from_secs_f64(done as f64 / self.rate as f64);
                if let Some(wait) = due.checked_sub(crate::clock::now() - start) {
                    // (not a sleep: a log that closes meanwhile ends the pause, `Drop`)
                    let pool = self.pool.lock().unwrap();
                    let stopped = |_: &mut Vec<PathBuf>| !self.stop.load(Ordering::Acquire);
                    drop(self.cv.wait_timeout_while(pool, wait, stopped).unwrap());
                }
                if self.stop.load(Ordering::Acquire) {
                    drop(f);
                    let _ = fs::remove_file(&tmp);
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::Interrupted,
                        "log closed",
                    ));
                }
            }
        }
        f.sync_all()?;
        fs::rename(&tmp, &path)?;
        sync_dir(&self.dir)?;
        Ok(path)
    }

    /// Reserves `len` bytes of the spare from `at` with `fallocate`; false where the filesystem
    /// has none.
    fn reserve(&self, f: &File, at: u64, len: u64) -> std::io::Result<bool> {
        #[cfg(not(feature = "sim"))]
        let r = match self.fault {
            Some(e) => Err(e),
            None => rustix::fs::fallocate(f, rustix::fs::FallocateFlags::empty(), at, len),
        };
        // (the simulated disk has none)
        #[cfg(feature = "sim")]
        let r = {
            let _ = (f, at, len, self.fault);
            Err(rustix::io::Errno::OPNOTSUPP)
        };
        match r {
            Ok(()) => Ok(true),
            Err(rustix::io::Errno::OPNOTSUPP) => Ok(false),
            Err(e) => Err(e.into()),
        }
    }

    fn run(self: Arc<Self>) {
        loop {
            {
                let mut pool = self.pool.lock().unwrap();
                while pool.len() >= self.target && !self.stop.load(Ordering::Acquire) {
                    pool = self.cv.wait(pool).unwrap();
                }
                let (_pool, filled) = self.wait_for_recycle(pool);
                if self.stop.load(Ordering::Acquire) {
                    return;
                }
                if filled {
                    continue;
                }
            }
            match self.make(true) {
                Ok(p) => self.pool.lock().unwrap().push(p),
                Err(_) => {
                    // the roll path creates its own when none is ready; retry later
                    std::thread::sleep(std::time::Duration::from_millis(100));
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// the log

pub struct Log {
    cfg: Config,
    shared: Arc<Shared>,
    manifest: Manifest,
    /// Writable handle and state of the active segment.
    active: Option<Active>,
    failed: Option<String>,
    spares: Arc<Spares>,
    prealloc: Option<std::thread::JoinHandle<()>>,
    stats: Stats,
    buf: Vec<u8>,
    /// Bytes written to the active segment since its last fsync, and when the first of them was.
    unsynced: u64,
    unsynced_since: Option<std::time::Instant>,
    /// Bytes an outstanding `Flush` (`begin_flush`) covers and has not synced yet (0: none out).
    inflight: u64,
    /// The directory's lock (`lock_dir`), held as long as the log is open, let go after its
    /// preallocator stops (`close`, `Drop`).
    lock: Option<std::fs::File>,
    /// Sealed segments whose files may hold records past their ends (by id): every one found
    /// at the open (a roll that crashed before its cut, or sealed before cuts were made, or the
    /// open's own seal of a successor's predecessor), until `scrub` cuts them.
    slack: std::collections::BTreeSet<u64>,
    /// The index write of the segment the last roll sealed (`Log::roll`), if it is out.
    sealer: Option<std::thread::JoinHandle<()>>,
}

/// A deferred fsync taken out of the log (`Log::begin_flush`), so appends go on while it runs.
pub struct Flush {
    seg: Arc<Seg>,
    fail: bool,
}

impl Flush {
    /// Runs the fsync; hand the result to `Log::end_flush`.
    pub fn sync(&self) -> std::io::Result<()> {
        if self.fail {
            return Err(std::io::Error::other("failpoint: data sync"));
        }
        self.seg.file.sync_data()
    }
}

struct Active {
    seg: Arc<Seg>,
    file: File,
    offset: u64,
    capacity: u64,
    max_time: u64,
    /// The file was a segment before (a recycled spare, or found at the open): past
    /// `offset` it holds what it held then, cut away when it is sealed.
    recycled: bool,
}

/// Result of scanning one segment.
struct Scan {
    entries: Vec<IdxEntry>,
    end: u64,
    max_time: u64,
    /// The scan stopped at damage (torn tail), not at clean zeroes/stale data.
    damaged: bool,
    /// Bytes past `end` that may hold stale same-generation data (zero them before reuse).
    dirty_end: u64,
    scanned: u64,
}

/// The name of the file a log locks in its directory: one log a directory, in one process or
/// in another (two would hand out the same LSNs and write each other's records over).
pub const LOCK: &str = "LOCK";

/// Locks the directory for one log, before anything of it is read or changed: `Locked` if
/// another holds it, or the lock fails. The lock is the operating system's on `LOCK` (an empty file, never
/// removed): it goes with the file's handle, so with a process that ends however it ends.
fn lock_dir(dir: &Path) -> Result<std::fs::File> {
    let path = dir.join(LOCK);
    #[cfg(feature = "sim")]
    std::fs::create_dir_all(dir)?;
    let f = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(&path)?;
    // (a lock that fails for another reason is refused all the same: no other log is ruled
    // out, as for the control plane's log)
    match f.try_lock() {
        Ok(()) => Ok(f),
        Err(e) => Err(Error::Locked(format!(
            "{}: another log holds this directory ({e})",
            path.display()
        ))),
    }
}

impl Log {
    pub fn open(cfg: Config) -> Result<Log> {
        fs::create_dir_all(&cfg.dir)?;
        let dir = cfg.dir.clone();
        let lock = lock_dir(&dir)?;
        let mf_path = dir.join("MANIFEST");
        let mut manifest = if fs::metadata(&mf_path).is_ok() {
            let b = fs::read(&mf_path)?;
            let a = b.get(..MF_SLOT).and_then(Manifest::decode);
            let c = b.get(MF_SLOT..2 * MF_SLOT).and_then(Manifest::decode);
            match (a, c) {
                (Some(x), Some(y)) => {
                    if x.seq >= y.seq {
                        x
                    } else {
                        y
                    }
                }
                (Some(x), None) | (None, Some(x)) => x,
                (None, None) => {
                    return Err(Error::Corrupt("both manifest slots are invalid".into()));
                }
            }
        } else {
            let has_segments = fs::read_dir(&dir)?
                .flatten()
                .any(|e| e.file_name().to_string_lossy().starts_with("seg-"));
            if has_segments {
                return Err(Error::Corrupt(
                    "segments exist but MANIFEST is missing".into(),
                ));
            }
            let m = Manifest {
                seq: 0,
                next_generation: 1,
                next_segment_id: 1,
                first_lsn: 0,
                segs: vec![],
            };
            let mut f = OpenOptions::new()
                .create(true)
                .truncate(true)
                .write(true)
                .open(&mf_path)?;
            let mut m1 = m.clone();
            m1.seq = 1;
            f.write_all(&m1.encode()?)?;
            let mut m2 = m.clone();
            m2.seq = 2;
            f.write_all(&m2.encode()?)?;
            f.sync_all()?;
            sync_dir(&dir)?;
            m2
        };

        // Leftover temporary spares are discarded; complete spares of the right size are pooled.
        // A segment below every one the manifest lists is one a drop removed only from the
        // manifest (a crash, or a removal that failed): it is removed now, with what it holds.
        let mut pool = vec![];
        let mut counter = 0u64;
        let lowest = (manifest.segs.first()).map_or(manifest.next_segment_id, |s| s.id);
        let dropped = |name: &str| {
            let id = (name.strip_prefix("seg-"))
                .and_then(|s| s.strip_suffix(".log").or_else(|| s.strip_suffix(".idx")))
                .and_then(|s| s.parse::<u64>().ok());
            id.is_some_and(|id| id < lowest)
        };
        let mut swept = false;
        for e in fs::read_dir(&dir)?.flatten() {
            let name = e.file_name().to_string_lossy().to_string();
            if dropped(&name) {
                fs::remove_file(e.path())?;
                swept = true;
                continue;
            }
            // a closing log's paced preallocator may still rename or remove its own spare while
            // this lists them (a quick restart in one process)
            if name.starts_with("spare-tmp-") || name.ends_with(".idx.tmp") {
                // (an index a seal had not renamed into place: the seal writes it again)
                let _ = fs::remove_file(e.path()); // best effort: gone is as good
            } else if let Some(n) = name
                .strip_prefix("spare-")
                .and_then(|s| s.strip_suffix(".log"))
            {
                counter = counter.max(n.trim_start_matches('r').parse::<u64>().unwrap_or(0) + 1);
                match fs::metadata(e.path()) {
                    Ok(m) if m.len() == cfg.segment_size => pool.push(e.path()),
                    Ok(_) => fs::remove_file(e.path())?,
                    Err(x) if x.kind() == std::io::ErrorKind::NotFound => {} // gone since listed
                    Err(x) => return Err(x.into()),
                }
            }
        }
        if swept {
            sync_dir(&dir)?;
        }

        let shared = Arc::new(Shared {
            segs: RwLock::new(vec![]),
            first_lsn: Bound::new(manifest.first_lsn),
            next_lsn: Bound::new(manifest.first_lsn),
            cache: RwLock::new(TailCache {
                cap: cfg.tail_cache_bytes,
                ..Default::default()
            }),
            cache_hits: AtomicU64::new(0),
            seal_failed: OnceLock::new(),
            indexed: Default::default(),
        });
        // (what the spares found held before is not known)
        let recycled = Mutex::new(pool.iter().cloned().collect());
        let spares = Arc::new(Spares {
            pool: Mutex::new(pool),
            cv: Condvar::new(),
            stop: AtomicBool::new(false),
            // (none under `sim`: a spare made on the machine's timing would land among the
            // simulation's steps where it pleased, and a seed would not replay; a roll makes
            // its own)
            target: if cfg!(feature = "sim") { 0 } else { cfg.spares },
            size: cfg.segment_size,
            rate: cfg.prealloc_bytes_per_s,
            fallocate: cfg.fallocate_spares,
            fault: match cfg.failpoints.fail_at {
                Some("spare:fallocate") => Some(rustix::io::Errno::OPNOTSUPP),
                Some("spare:full") => Some(rustix::io::Errno::NOSPC),
                _ => None,
            },
            dir: dir.clone(),
            counter: AtomicU64::new(counter),
            made: AtomicU64::new(0),
            recycling_until: Mutex::new(None),
            recycled,
        });
        let mut log = Log {
            cfg,
            shared,
            manifest: manifest.clone(),
            active: None,
            failed: None,
            spares,
            prealloc: None,
            stats: Stats::default(),
            buf: Vec::with_capacity(1 << 20),
            unsynced: 0,
            unsynced_since: None,
            inflight: 0,
            lock: Some(lock),
            slack: Default::default(),
            sealer: None,
        };

        let unsynced = (log.cfg.flush_delay_ms > 0).then(|| Log::unsynced_bound(&log.cfg));
        // Sealed segments: drop ones missing at the head (retention whose manifest write was lost),
        // load their indexes (or rebuild them).
        let mut segs: Vec<Arc<Seg>> = vec![];
        let mut first_lsn = manifest.first_lsn;
        let listed = std::mem::take(&mut manifest.segs);
        let mut kept = vec![];
        let progress = log.cfg.progress.clone();
        progress.done.store(0, Ordering::Relaxed);
        progress.total.store(listed.len() as u64, Ordering::Relaxed);
        for (i, m) in listed.iter().enumerate() {
            progress.done.fetch_add(1, Ordering::Relaxed);
            let path = seg_path(&dir, m.id);
            let file = match OpenOptions::new().read(true).write(!m.sealed).open(&path) {
                Ok(f) => f,
                Err(e)
                    if e.kind() == std::io::ErrorKind::NotFound && segs.is_empty() && m.sealed =>
                {
                    first_lsn = listed.get(i + 1).map_or(m.end_lsn, |n| n.base_lsn);
                    continue;
                }
                Err(e) => {
                    return Err(Error::Corrupt(format!(
                        "segment {} listed in MANIFEST: {e}",
                        m.id
                    )));
                }
            };
            match read_seg_header(&file) {
                Some((id, g, b)) if id == m.id && g == m.generation && b == m.base_lsn => {}
                _ if segs.is_empty() && m.sealed => {
                    // recycled after a retention whose manifest write was lost
                    first_lsn = listed.get(i + 1).map_or(m.end_lsn, |n| n.base_lsn);
                    continue;
                }
                _ => {
                    return Err(Error::Corrupt(format!(
                        "segment {} header does not match MANIFEST",
                        m.id
                    )));
                }
            }
            if m.sealed {
                let index = fs::read(idx_path(&dir, m.id))
                    .ok()
                    .and_then(|b| decode_index(&b, m.id, m.generation, m.base_lsn))
                    .filter(|e| m.base_lsn + e.0 as u64 == m.end_lsn);
                let seg = match index {
                    Some((n, keys, (keys_at, keys_end))) => {
                        let file2 = File::open(idx_path(&dir, m.id))?;
                        Seg::new(
                            m.id,
                            m.generation,
                            m.base_lsn,
                            file,
                            Some(DiskIdx {
                                file: file2,
                                n,
                                keys_at,
                                keys_end,
                                keys,
                            }),
                        )
                    }
                    None => {
                        let s = scan(&file, m.generation, m.base_lsn, Some(m.end_offset), None)?;
                        log.stats.index_rebuilds += 1;
                        log.stats.recovery_scanned_bytes += s.scanned;
                        if s.damaged {
                            return Err(Error::Corrupt(format!(
                                "sealed segment {} is damaged",
                                m.id
                            )));
                        }
                        if m.base_lsn + s.entries.len() as u64 != m.end_lsn {
                            return Err(Error::Corrupt(format!(
                                "sealed segment {} disagrees with MANIFEST",
                                m.id
                            )));
                        }
                        let seg = Seg::new(m.id, m.generation, m.base_lsn, file, None);
                        *seg.entries.write().unwrap() = s.entries;
                        seal(&dir, &seg, &Failpoints::default())?;
                        seg
                    }
                };
                segs.push(Arc::new(seg));
                kept.push(m.clone());
            } else {
                segs.push(Arc::new(Seg::new(
                    m.id,
                    m.generation,
                    m.base_lsn,
                    file,
                    None,
                )));
                kept.push(m.clone());
            }
        }
        manifest.segs = kept;
        manifest.first_lsn = first_lsn;
        log.shared.first_lsn.store(first_lsn, Ordering::Release);

        // The active segment (if any), then any successors the manifest missed.
        let mut next_lsn = segs.last().map_or(first_lsn, |s| {
            if manifest.segs.last().unwrap().sealed {
                s.end_lsn()
            } else {
                s.base_lsn
            }
        });
        let mut active: Option<(Arc<Seg>, Scan)> = None;
        if let Some(last) = manifest.segs.last()
            && !last.sealed
        {
            let seg = segs.pop().unwrap();
            let s = scan(&seg.file, seg.generation, seg.base_lsn, None, unsynced)?;
            log.stats.recovery_scanned_bytes += s.scanned;
            next_lsn = seg.base_lsn + s.entries.len() as u64;
            active = Some((seg, s));
        }
        loop {
            let id = manifest.next_segment_id;
            let path = seg_path(&dir, id);
            if fs::metadata(&path).is_err() {
                break;
            }
            let file = OpenOptions::new().read(true).write(true).open(&path)?;
            match read_seg_header(&file) {
                Some((hid, g, b))
                    if hid == id
                        && b == next_lsn
                        && g >= manifest.next_generation.saturating_sub(1) =>
                {
                    let s = scan(&file, g, b, None, unsynced)?;
                    log.stats.recovery_scanned_bytes += s.scanned;
                    if let Some((prev, ps)) = active.take() {
                        // Lost records would make the successor's base LSN mismatch (refused
                        // below); bytes past the last record of a full segment hold nothing.
                        // seal the previous active segment
                        *prev.entries.write().unwrap() = ps.entries;
                        let mf = manifest.segs.last_mut().unwrap();
                        mf.sealed = true;
                        mf.end_offset = ps.end;
                        mf.end_lsn = prev.end_lsn();
                        mf.max_time = ps.max_time;
                        seal(&dir, &prev, &Failpoints::default())?;
                        segs.push(prev);
                    }
                    manifest.segs.push(MfSeg {
                        id,
                        generation: g,
                        base_lsn: b,
                        ..Default::default()
                    });
                    manifest.next_segment_id = id + 1;
                    manifest.next_generation = manifest.next_generation.max(g + 1);
                    next_lsn = b + s.entries.len() as u64;
                    let seg = Arc::new(Seg::new(id, g, b, file, None));
                    active = Some((seg, s));
                    log.write_manifest(&mut manifest)?;
                }
                Some((hid, g, b)) if hid == id => {
                    // A durable successor that does not continue the log: something before it
                    // is damaged or missing. Recycling it would discard acknowledged records.
                    return Err(Error::Corrupt(format!(
                        "segment {id} (generation {g}) starts at lsn {b} but the log before it ends at lsn {next_lsn}"
                    )));
                }
                _ => {
                    // a roll that crashed before its header was durable: return the file to the pool
                    drop(file);
                    log.recycle_file(&path)?;
                    break;
                }
            }
        }
        // a sealed tail with no active segment is fine: the next append rolls
        if let Some((seg, s)) = active {
            // zero the torn group's leftovers so a shorter write can never be followed by them
            let zeros = vec![0u8; s.dirty_end.saturating_sub(s.end) as usize];
            if !zeros.is_empty() {
                seg.file.write_all_at(&zeros, s.end)?;
                seg.file.sync_data()?;
            }
            *seg.entries.write().unwrap() = s.entries;
            let file = seg.file.try_clone()?;
            let capacity = file.metadata()?.len();
            log.active = Some(Active {
                seg: seg.clone(),
                file,
                offset: s.end,
                capacity,
                max_time: s.max_time,
                recycled: true,
            });
            segs.push(seg);
        }
        log.stats.segments = segs.len();
        *log.shared.segs.write().unwrap() = segs;
        log.shared.next_lsn.store(next_lsn, Ordering::Release);
        log.slack = (manifest.segs.iter())
            .filter(|m| m.sealed)
            .map(|m| m.id)
            .collect();
        log.manifest = manifest;

        // Start with an active segment so no append ever waits for a spare to be zero-filled.
        if log.active.is_none() {
            log.roll()?;
        }
        let sp = log.spares.clone();
        log.prealloc = Some(
            std::thread::Builder::new()
                .name("precog-prealloc".into())
                .spawn(on_this_disk(move || sp.run()))?,
        );
        Ok(log)
    }

    pub fn reader(&self) -> Reader {
        Reader {
            shared: self.shared.clone(),
        }
    }

    pub fn next_lsn(&self) -> Lsn {
        self.shared.next_lsn.load(Ordering::Acquire)
    }

    /// The newest append time of a record in the log (0: none).
    pub fn max_time(&self) -> u64 {
        let sealed = self.manifest.segs.iter().map(|s| s.max_time);
        sealed
            .chain(self.active.as_ref().map(|a| a.max_time))
            .max()
            .unwrap_or(0)
    }

    pub fn first_lsn(&self) -> Lsn {
        self.shared.first_lsn.load(Ordering::Acquire)
    }

    /// When the deferred flush is due (`None`: nothing unsynced, every group is synced or
    /// covered by a `Flush` that is out, or the log is fenced). Past `flush_bytes` it is due at once.
    pub fn flush_due(&self) -> Option<std::time::Instant> {
        // (a fenced log flushes nothing again: the groups that never synced are not due)
        if self.is_fenced() {
            return None;
        }
        let t = self.unsynced_since?;
        if self.unsynced >= self.cfg.flush_bytes {
            return Some(t);
        }
        Some(t + std::time::Duration::from_millis(self.cfg.flush_delay_ms))
    }

    /// The most bytes a crash can leave unsynced under write caching: what an outstanding flush
    /// covers plus what was appended meanwhile stays below twice `flush_bytes` (an append past it
    /// syncs), plus the group that crossed it. Recovery bounds a lost unsynced tail by this.
    pub fn unsynced_bound(cfg: &Config) -> u64 {
        cfg.flush_bytes
            .saturating_mul(2)
            .saturating_add(MAX_GROUP as u64)
    }

    /// Fsyncs what was written since the last fsync (nothing to do: free).
    pub fn flush(&mut self) -> Result<()> {
        let Some(f) = self.begin_flush()? else {
            return Ok(());
        };
        let r = f.sync();
        self.end_flush(f, r)
    }

    /// Takes the deferred fsync out of the log: run `Flush::sync` without holding the log, then
    /// `end_flush`. Groups appended meanwhile are not covered and keep their own deadline.
    pub fn begin_flush(&mut self) -> Result<Option<Flush>> {
        self.refuse_if_failed()?;
        if self.unsynced_since.is_none() {
            return Ok(None);
        }
        let fail = self
            .cfg
            .failpoints
            .fail_data_sync_after
            .is_some_and(|n| self.stats.syncs >= n);
        let seg = self.active.as_ref().unwrap().seg.clone();
        self.inflight = self.unsynced;
        self.unsynced = 0;
        self.unsynced_since = None;
        Ok(Some(Flush { seg, fail }))
    }

    /// Ends a `begin_flush`: a failed fsync is fatal, as under the lock.
    pub fn end_flush(&mut self, _flush: Flush, r: std::io::Result<()>) -> Result<()> {
        let covered = std::mem::take(&mut self.inflight);
        if let Err(e) = r {
            return self.fail(format!("deferred flush: {e}"));
        }
        self.stats.syncs += 1;
        self.stats.synced_bytes += covered;
        match &self.failed {
            Some(f) => Err(Error::Fatal(f.clone())),
            None => Ok(()),
        }
    }

    fn sync_active(&mut self) -> std::io::Result<()> {
        if let Some(n) = self.cfg.failpoints.fail_data_sync_after
            && self.stats.syncs >= n
        {
            return Err(std::io::Error::other("failpoint: data sync"));
        }
        let _ = (self.cfg.failpoints.hold_data_sync.as_ref()).map(|h| h.lock());
        if let Some(a) = &self.active {
            a.file.sync_data()?;
        }
        self.stats.syncs += 1;
        self.stats.synced_bytes += self.unsynced + self.inflight;
        self.unsynced = 0;
        self.inflight = 0; // the whole file is synced, what an outstanding flush covers included
        self.unsynced_since = None;
        Ok(())
    }

    /// A fatal error refused all further writes; reopen to recover.
    pub fn is_fenced(&self) -> bool {
        self.failed.is_some() || self.shared.seal_failed.get().is_some()
    }

    /// Refuses a write once the log failed, or the index write a roll handed off did.
    fn refuse_if_failed(&mut self) -> Result<()> {
        if self.failed.is_none()
            && let Some(e) = self.shared.seal_failed.get()
        {
            self.failed = Some(format!("index of a sealed segment: {e}"));
        }
        match &self.failed {
            Some(f) => Err(Error::Fatal(f.clone())),
            None => Ok(()),
        }
    }

    pub fn stats(&self) -> Stats {
        let mut s = self.stats.clone();
        s.cache_hits = self.shared.cache_hits.load(Ordering::Relaxed);
        s.spares_made = self.spares.made.load(Ordering::Relaxed);
        s.spares_ready = self.spares.pool.lock().unwrap().len();
        s.segments = self.shared.segs.read().unwrap().len();
        s.log_bytes = self
            .manifest
            .segs
            .iter()
            .filter(|m| m.sealed)
            .map(|m| m.end_offset)
            .sum::<u64>()
            + self.active.as_ref().map_or(0, |a| a.offset);
        s
    }

    fn fail<T>(&mut self, what: impl Into<String>) -> Result<T> {
        let w = what.into();
        self.failed = Some(w.clone());
        Err(Error::Fatal(w))
    }

    /// Fails at a named step; only on rolls that seal a segment, so the crash leaves data to recover.
    fn failpoint(&mut self, step: &'static str, sealing: bool) -> Result<()> {
        if sealing && self.cfg.failpoints.fail_at == Some(step) {
            return self.fail(format!("failpoint {step}"));
        }
        Ok(())
    }

    /// Whether appending `group` rolls the segment first (a roll seals and syncs the segment, and
    /// can zero-fill its successor: slow).
    pub fn rolls<P: AsRef<[u8]>>(&self, group: &[(Meta, P)]) -> bool {
        let total = group
            .iter()
            .map(|(m, p)| record::encoded_len(m.key.len(), p.as_ref().len()) as u64);
        self.must_roll(total.sum())
    }

    fn must_roll(&self, total: u64) -> bool {
        self.active
            .as_ref()
            .is_none_or(|a| a.offset + total > a.capacity)
    }

    /// Appends one write group. Returns the LSN of its first record after the whole group is
    /// on stable storage. On an I/O error the log becomes unusable (`Error::Fatal`).
    pub fn append(&mut self, group: &[(Meta, &[u8])]) -> Result<Lsn> {
        self.append_with(group, |p| bytes::Bytes::copy_from_slice(p))
    }

    /// Like `append`, passing caller-owned `Bytes` into the tail cache without copying.
    pub fn append_bytes(&mut self, group: &[(Meta, bytes::Bytes)]) -> Result<Lsn> {
        self.append_with(group, Clone::clone)
    }

    fn append_with<P: AsRef<[u8]>>(
        &mut self,
        group: &[(Meta, P)],
        to_bytes: impl Fn(&P) -> bytes::Bytes,
    ) -> Result<Lsn> {
        self.refuse_if_failed()?;
        if group.is_empty() {
            return Err(Error::Invalid("empty group".into()));
        }
        let mut total = 0usize;
        for (m, p) in group {
            let p = p.as_ref();
            if m.key.len() > record::MAX_KEY {
                return Err(Error::Invalid(format!(
                    "key of {} bytes exceeds {}",
                    m.key.len(),
                    record::MAX_KEY
                )));
            }
            if record::HEADER + m.key.len() + p.len() > record::MAX_RECORD {
                return Err(Error::Invalid(format!(
                    "record of {} bytes exceeds {}",
                    p.len(),
                    record::MAX_RECORD
                )));
            }
            total += record::encoded_len(m.key.len(), p.len());
        }
        let room = (self.cfg.segment_size - SEG_HEADER) as usize;
        if total > MAX_GROUP.min(room) {
            return Err(Error::Invalid(format!(
                "group of {total} bytes exceeds {}",
                MAX_GROUP.min(room)
            )));
        }
        if self.must_roll(total as u64) {
            self.roll()?;
        }
        let first = self.next_lsn();
        let a = self.active.as_mut().unwrap();
        let group_start = a.offset;
        self.buf.clear();
        let mut new = Vec::with_capacity(group.len());
        for (i, (m, p)) in group.iter().enumerate() {
            let p = p.as_ref();
            let off = a.offset + self.buf.len() as u64;
            record::encode(
                &mut self.buf,
                a.seg.generation,
                group_start,
                first + i as u64,
                m,
                p,
            );
            new.push(IdxEntry {
                offset: off,
                len: (record::HEADER + m.key.len() + p.len()) as u32,
                meta: m.clone(),
            });
        }
        let res = a.file.write_all_at(&self.buf, group_start).and_then(|_| {
            self.unsynced += self.buf.len() as u64;
            self.unsynced_since.get_or_insert_with(crate::clock::now);
            if self.cfg.flush_delay_ms == 0
                || self.unsynced + self.inflight >= self.cfg.flush_bytes.saturating_mul(2)
            {
                self.sync_active()
            } else {
                Ok(())
            }
        });
        if let Err(e) = res {
            return self.fail(format!("write/sync of group at lsn {first}: {e}"));
        }
        let a = self.active.as_mut().unwrap();
        a.offset += self.buf.len() as u64;
        for (m, _) in group {
            a.max_time = a.max_time.max(m.time_ms);
        }
        a.seg.entries.write().unwrap().extend(new);
        self.stats.bytes += self.buf.len() as u64;
        if self.cfg.tail_cache_bytes != 0 {
            let mut c = self.shared.cache.write().unwrap();
            for (i, (m, p)) in group.iter().enumerate() {
                c.push(Record {
                    lsn: first + i as u64,
                    meta: m.clone(),
                    payload: to_bytes(p),
                });
            }
        }
        self.shared
            .next_lsn
            .store(first + group.len() as u64, Ordering::Release);
        Ok(first)
    }

    fn write_manifest(&mut self, m: &mut Manifest) -> Result<()> {
        m.seq += 1;
        let bytes = m.encode()?;
        let f = OpenOptions::new()
            .write(true)
            .open(self.cfg.dir.join("MANIFEST"))?;
        f.write_all_at(&bytes, (m.seq % 2) * MF_SLOT as u64)?;
        f.sync_data()?;
        Ok(())
    }

    fn take_spare(&mut self) -> Result<PathBuf> {
        let p = {
            let mut pool = self.spares.pool.lock().unwrap();
            let p = pool.pop();
            self.spares.cv.notify_all(); // under the lock, so the preallocator cannot miss it
            p
        };
        Ok(match p {
            Some(p) => {
                self.stats.spare_hits += 1;
                p
            }
            None => {
                self.stats.roll_stalls += 1;
                self.spares.make(false)?
            }
        })
    }

    /// Seals the active segment (if any) and starts a new one from a spare.
    /// The bytes of records in the active segment.
    pub fn active_bytes(&self) -> u64 {
        (self.active.as_ref()).map_or(0, |a| a.offset - SEG_HEADER)
    }

    /// Whether a roll now would find its segment ready: a spare is in the pool, or the log
    /// keeps none (every roll then makes its own). False: a roll would zero-fill a segment on
    /// the caller's thread, which a caller that need not roll (an early seal) waits out.
    pub fn spare_ready(&self) -> bool {
        self.spares.target == 0 || !self.spares.pool.lock().unwrap().is_empty()
    }

    /// Seals the active segment now, though it is not full, if it holds a record (true: it
    /// did), and cuts its file to what it holds, so that sealing early costs no disk. The
    /// owner seals early to let the segment's batches leave RAM (docs/MEMORY.md, finding 5).
    /// A cut file is not recycled as a spare (`recycle_file` takes whole ones only).
    pub fn seal_active(&mut self) -> Result<bool> {
        self.refuse_if_failed()?;
        let Some((file, end)) = (self.active.as_ref())
            .filter(|a| a.offset > SEG_HEADER)
            .map(|a| (a.file.try_clone(), a.offset))
        else {
            return Ok(false);
        };
        self.roll()?;
        // (after the roll, and as well as it can: a crash before this, or a cut that fails,
        // leaves the file whole, a sealed segment like any other)
        let _ = file.and_then(|f| f.set_len(end));
        Ok(true)
    }

    /// Waits until the index of every sealed segment is written (a roll writes the last one's
    /// after it returns): for tests that need the index files on disk now.
    #[doc(hidden)]
    pub fn wait_index(&mut self) -> Result<()> {
        self.join_sealer()
    }

    /// Waits for the index write a roll handed off (at most one is out; a disk that hangs
    /// holds the caller, `close` and `Drop` included). One that failed fences the log.
    fn join_sealer(&mut self) -> Result<()> {
        if let Some(t) = self.sealer.take() {
            let _ = t.join(); // (it catches its own panic)
        }
        self.refuse_if_failed()
    }

    fn roll(&mut self) -> Result<()> {
        self.join_sealer()?;
        let dir = self.cfg.dir.clone();
        let id = self.manifest.next_segment_id;
        let generation = self.manifest.next_generation;
        let base = self.next_lsn();
        let sealing = self.active.is_some();
        // a sealed segment is never written again: its unsynced tail is synced now or never (a
        // `Flush` that is out may not have run yet)
        if (self.unsynced_since.is_some() || self.inflight > 0)
            && let Err(e) = self.sync_active()
        {
            return self.fail(format!("sync of the segment being sealed: {e}"));
        }
        let res: Result<()> = (|| {
            let spare = self.take_spare()?;
            let recycled = self.spares.recycled.lock().unwrap().remove(&spare);
            let path = seg_path(&dir, id);
            fs::rename(&spare, &path)?;
            sync_dir(&dir)?;
            self.failpoint("roll:after_spare_rename", sealing)?;
            let file = OpenOptions::new().read(true).write(true).open(&path)?;
            file.write_all_at(&seg_header(id, generation, base), 0)?;
            file.sync_data()?;
            self.failpoint("roll:after_header", sealing)?;

            let mut m = self.manifest.clone();
            if let Some(a) = &self.active {
                let last = m.segs.last_mut().unwrap();
                last.sealed = true;
                last.end_offset = a.offset;
                last.end_lsn = base;
                last.max_time = a.max_time;
            }
            m.segs.push(MfSeg {
                id,
                generation,
                base_lsn: base,
                ..Default::default()
            });
            m.next_segment_id = id + 1;
            m.next_generation = generation + 1;
            self.write_manifest(&mut m)?;
            self.manifest = m;
            self.failpoint("roll:after_manifest", sealing)?;

            let seg = Arc::new(Seg::new(id, generation, base, file.try_clone()?, None));
            let capacity = file.metadata()?.len();
            if let Some(a) = &self.active {
                a.seg.sealed.store(true, Ordering::Release);
            }
            let prev = self.active.replace(Active {
                seg: seg.clone(),
                file,
                offset: SEG_HEADER,
                capacity,
                max_time: 0,
                recycled,
            });
            self.shared.segs.write().unwrap().push(seg);
            if let Some(p) = prev {
                // what a recycled file held past the records is no longer on the disk: the
                // file cut there and grown again (its tail reads as zeros, and it is still
                // whole, to be recycled again)
                if p.recycled {
                    p.file.set_len(p.offset)?;
                    p.file.set_len(p.capacity)?;
                    p.file.sync_all()?;
                }
                // the index is written after the roll returns, appends going on meanwhile
                // (#60; SegmentRoll's steps 6 to 9): until it is, the segment is read from RAM,
                // and a crash leaves no index or a partial one, which the open rebuilds
                let (dir, fp) = (dir.clone(), self.cfg.failpoints.clone());
                let shared = self.shared.clone();
                let t = std::thread::Builder::new().name("precog-seal".into());
                self.sealer = Some(t.spawn(on_this_disk(move || {
                    let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        seal(&dir, &p.seg, &fp)
                    }));
                    let panicked = || Some("the index write panicked".to_string());
                    let failed = r.map_or_else(|_| panicked(), |r| r.err().map(|e| e.to_string()));
                    if let Some(e) = failed {
                        let _ = shared.seal_failed.set(e);
                    }
                    let _g = shared.indexed.0.lock().unwrap();
                    shared.indexed.1.notify_all();
                }))?);
                // (the simulation's disk steps only with the host: the seal is done here)
                #[cfg(feature = "sim")]
                self.join_sealer()?;
            }
            self.failpoint("roll:after_switch", sealing)?;
            Ok(())
        })();
        match res {
            Ok(()) => Ok(()),
            Err(Error::Fatal(e)) => Err(Error::Fatal(e)),
            Err(e) => self.fail(format!("segment roll: {e}")),
        }
    }

    /// Returns a segment file to the spare pool (or deletes it when the pool is full).
    fn recycle_file(&mut self, path: &Path) -> Result<()> {
        let pool_len = self.spares.pool.lock().unwrap().len();
        let size_ok = fs::metadata(path)
            .map(|m| m.len() == self.cfg.segment_size)
            .unwrap_or(false);
        if pool_len < self.cfg.spares.max(1) * 2 && size_ok {
            let n = self.spares.counter.fetch_add(1, Ordering::Relaxed);
            let to = self.cfg.dir.join(format!("spare-{n:08}.log"));
            fs::rename(path, &to)?;
            sync_dir(&self.cfg.dir)?;
            self.spares.recycled.lock().unwrap().insert(to.clone());
            *self.spares.recycling_until.lock().unwrap() = Some(crate::clock::now() + RECYCLING);
            let mut pool = self.spares.pool.lock().unwrap();
            pool.push(to);
            self.spares.cv.notify_all();
            drop(pool);
            self.stats.recycled += 1;
        } else {
            fs::remove_file(path)?;
            sync_dir(&self.cfg.dir)?;
        }
        Ok(())
    }

    /// Drops the oldest sealed segments while the log holds more than `max_bytes` (total of
    /// segment bytes written), or while a segment's newest record is older than
    /// `min_time_ms`. The active segment is never dropped. Returns the new first LSN.
    pub fn retain(&mut self, max_bytes: Option<u64>, min_time_ms: Option<u64>) -> Result<Lsn> {
        self.refuse_if_failed()?;
        let (segs, _) = self.segments();
        match self.retirable(max_bytes, min_time_ms) {
            0 => Ok(self.first_lsn()),
            n => self.drop_until(segs[n - 1].end),
        }
    }

    /// The sealed segments, oldest first, and the log's bytes now.
    pub fn segments(&self) -> (Vec<Sealed>, u64) {
        let segs = self.manifest.segs.iter().filter(|s| s.sealed);
        let v = segs
            .map(|s| Sealed {
                base: s.base_lsn,
                end: s.end_lsn,
                bytes: s.end_offset,
                max_time: s.max_time,
            })
            .collect();
        (v, self.stats().log_bytes)
    }

    /// How many of the oldest sealed segments `retain` drops.
    pub fn retirable(&self, max_bytes: Option<u64>, min_time_ms: Option<u64>) -> usize {
        let (segs, mut left) = self.segments();
        let mut n = 0;
        for s in segs {
            let by_size = max_bytes.is_some_and(|m| left > m);
            let by_age = min_time_ms.is_some_and(|t| s.max_time < t);
            if !(by_size || by_age) {
                break;
            }
            left -= s.bytes;
            n += 1;
        }
        n
    }

    /// Makes everything written durable (write caching: a copy forward of what the dropped
    /// segments hold may be unsynced), then drops the sealed segments that end at or below
    /// `end`, oldest first (never the active one). Returns the new first LSN.
    pub fn drop_until(&mut self, end: Lsn) -> Result<Lsn> {
        self.drop_until_with(end, true)
    }

    /// `drop_until`, and with `recycle` false no dropped file becomes a spare: a spare keeps
    /// the bytes it held until a roll writes over them, and what a delete dooms must leave the
    /// disk (the owner's deletion bound).
    pub fn drop_until_with(&mut self, end: Lsn, recycle: bool) -> Result<Lsn> {
        self.flush()?; // a fenced log refuses
        let drop_n = self
            .manifest
            .segs
            .iter()
            .take_while(|s| s.sealed && s.end_lsn <= end)
            .count();
        if drop_n == 0 {
            return Ok(self.first_lsn());
        }
        // (the segment whose index is out may be one of them)
        self.join_sealer()?;
        self.failpoint("retain:before_manifest", true)?;
        let mut m = self.manifest.clone();
        let dropped: Vec<MfSeg> = m.segs.drain(..drop_n).collect();
        m.first_lsn = m.segs.first().map_or(self.next_lsn(), |s| s.base_lsn);
        if let Err(e) = self.write_manifest(&mut m) {
            return self.fail(format!("manifest write during retention: {e}"));
        }
        self.manifest = m;
        let floor = self.manifest.first_lsn;
        self.shared.first_lsn.store(floor, Ordering::Release);
        self.shared.segs.write().unwrap().drain(..drop_n);
        self.failpoint("retain:after_manifest", true)?;
        let mut removed = false;
        for s in dropped {
            let _ = fs::remove_file(idx_path(&self.cfg.dir, s.id));
            let path = seg_path(&self.cfg.dir, s.id);
            match recycle {
                true => self.recycle_file(&path)?,
                // (one that is not removed now is removed by the next open: it is below the
                // segments the manifest lists)
                false => match fs::remove_file(&path) {
                    Ok(()) => removed = true,
                    Err(_) => self.stats.removes_failed += 1,
                },
            }
        }
        // (the directory once for all of them)
        if removed {
            sync_dir(&self.cfg.dir)?;
        }
        Ok(floor)
    }

    /// Scrubs what the files of the log hold past their records, for the owner's deletion
    /// bound: each spare that was a segment, the active segment's tail if its file was one,
    /// and each sealed segment's slack that the open found (`slack`), is cut and grown again (it reads as zeros, and is a spare or a segment as
    /// before: nothing is zero-filled, and no roll waits). With `seal`, the active segment is
    /// then sealed, if it holds a record and a spare is ready.
    pub fn scrub(&mut self, seal: bool) -> Result<()> {
        self.refuse_if_failed()?;
        let pool = self.spares.pool.lock().unwrap().clone();
        for p in pool {
            if !self.spares.recycled.lock().unwrap().contains(&p) {
                continue;
            }
            let f = OpenOptions::new().write(true).open(&p)?;
            f.set_len(0)?;
            f.set_len(self.cfg.segment_size)?;
            f.sync_all()?;
            self.spares.recycled.lock().unwrap().remove(&p);
        }
        if let Some(a) = self.active.as_mut().filter(|a| a.recycled) {
            a.file.set_len(a.offset)?;
            a.file.set_len(a.capacity)?;
            a.file.sync_all()?;
            a.recycled = false;
        }
        // (a sealed segment's slack: its file past its records)
        let ends: HashMap<u64, u64> = (self.manifest.segs.iter())
            .filter(|m| m.sealed)
            .map(|m| (m.id, m.end_offset))
            .collect();
        let slack: Vec<u64> = std::mem::take(&mut self.slack).into_iter().collect();
        for (i, &id) in slack.iter().enumerate() {
            let Some(&end) = ends.get(&id) else {
                continue; // dropped since
            };
            let f = OpenOptions::new()
                .write(true)
                .open(seg_path(&self.cfg.dir, id));
            let res = f.and_then(|f| {
                let len = f.metadata()?.len();
                if len > end {
                    f.set_len(end)?;
                    f.set_len(len)?;
                    f.sync_all()?;
                }
                Ok(())
            });
            if let Err(e) = res {
                self.slack.extend(&slack[i..]);
                return Err(e.into());
            }
        }
        if seal && self.spare_ready() {
            self.seal_active()?;
        }
        Ok(())
    }
}

impl Log {
    /// Closes the log while handles to it may live on (a node shutting down whose tasks still
    /// hold it): its preallocator stops, every later write fails, and the directory's lock is
    /// let go, so the next open of the directory goes ahead. What was synced stays; reads of
    /// it go on.
    pub fn close(&mut self) {
        let _ = self.join_sealer();
        self.stop_prealloc();
        self.failed
            .get_or_insert_with(|| "the log is closed".into());
        self.lock = None;
    }

    fn stop_prealloc(&mut self) {
        {
            // under the pool lock: the preallocator checks `stop` under it before waiting
            let _g = self.spares.pool.lock().unwrap();
            self.spares.stop.store(true, Ordering::Release);
            self.spares.cv.notify_all();
        }
        if let Some(t) = self.prealloc.take() {
            let _ = t.join();
        }
    }
}

impl Drop for Log {
    fn drop(&mut self) {
        let _ = self.join_sealer();
        self.stop_prealloc();
    }
}

/// Scans a segment's records. For a sealed segment `end` bounds the scan and any invalid
/// record before it is damage. For the active segment the scan stops at the first invalid
/// record and decides between a torn tail (truncate) and interior damage (error).
///
/// `unsynced`: with write caching, at most this many bytes at the end can have been unsynced at
/// a crash (`Log::unsynced_bound`), and the kernel writes them back in any order. Damage
/// followed only by records within that bound is that tail, partly lost: it is dropped as a
/// whole (none of it was acknowledged on this node's fsync). Found by spec/storage.
fn scan(
    file: &File,
    generation: u64,
    base_lsn: Lsn,
    end: Option<u64>,
    unsynced: Option<u64>,
) -> Result<Scan> {
    let len = file.metadata()?.len();
    let limit = end.unwrap_or(len).min(len);
    let mut s = Scan {
        entries: vec![],
        end: SEG_HEADER,
        max_time: 0,
        damaged: false,
        dirty_end: 0,
        scanned: 0,
    };
    let mut w = Window {
        file,
        len,
        buf: vec![],
        start: SEG_HEADER,
        scanned: 0,
    };
    let mut off = SEG_HEADER;
    let mut group = SEG_HEADER;
    let mut stopped_on_written = false;
    while off < limit {
        let rel = w.cover_ahead(off, limit)?;
        match record::decode(&w.buf, rel, generation) {
            Decoded::Record {
                header, key, next, ..
            } => {
                let lsn_ok = header.lsn == base_lsn + s.entries.len() as u64;
                let group_ok = header.group_start == off || header.group_start == group;
                if !lsn_ok || !group_ok {
                    stopped_on_written = true;
                    break;
                }
                group = header.group_start;
                s.entries.push(IdxEntry {
                    offset: off,
                    len: header.len,
                    meta: meta_of(&header, key),
                });
                s.max_time = s.max_time.max(header.time_ms);
                off += (next - rel) as u64;
                s.end = off;
            }
            // Short: the record runs past the end of the file
            Decoded::Short => break,
            Decoded::Invalid => {
                stopped_on_written = w.written_at(rel, generation);
                break;
            }
        }
    }
    s.scanned = w.scanned;
    if let Some(e) = end {
        // sealed: the scan must reach the recorded end exactly
        s.damaged = s.end != e;
        return Ok(s);
    }
    if s.end >= limit {
        return Ok(s);
    }
    // The active segment stopped at x. Look for a later valid record of this generation within
    // the window a torn group can span: one of a later group means interior damage; ones of the
    // torn group itself mean the group reached disk in part.
    let x = s.end;
    let window_end = x.saturating_add(SEARCH_WINDOW).min(len);
    let mut later = None;
    let mut torn: Option<u64> = None;
    // a record of this generation was written at x but fails validation: damage, not a clean end
    let mut dirty = x + u64::from(stopped_on_written);
    let mut pos = x + 8;
    while pos < window_end {
        let rel = w.cover_ahead(pos, window_end)?;
        if w.written_at(rel, generation) {
            // zeroing a record's header is enough to make it unreadable for good
            dirty = dirty.max(pos + record::HEADER as u64);
            if let Decoded::Record { header, next, .. } = record::decode(&w.buf, rel, generation) {
                if header.group_start > x {
                    later = Some(header.group_start);
                    break;
                }
                torn = Some(torn.map_or(header.group_start, |t| t.min(header.group_start)));
                pos += (next - rel) as u64;
                continue;
            }
        }
        pos += 8;
    }
    // With write caching, a later group may be part of the unsynced tail: everything written
    // past x must then lie within the bound. `dirty` ends at or before the end of the furthest
    // record (a record is at least its header).
    let lost_tail = match (later, unsynced) {
        (Some(_), Some(u)) => {
            dirty = dirty.max(written_end(&mut w, pos, window_end, generation)?);
            dirty <= x.saturating_add(u)
        }
        _ => false,
    };
    s.scanned = w.scanned;
    if let Some(g) = later.filter(|_| !lost_tail) {
        return Err(Error::Corrupt(format!(
            "damage at offset {x} of the active segment is followed by a later group at offset {g}"
        )));
    }
    match torn.or(later.map(|_| x)) {
        Some(g) => {
            // drop the whole torn group (it was never acknowledged), and with write caching
            // the unsynced groups after it
            s.entries
                .truncate(s.entries.iter().take_while(|e| e.offset < g).count());
            s.end = g;
            s.max_time = s.entries.iter().map(|e| e.meta.time_ms).max().unwrap_or(0);
            s.damaged = true;
        }
        // nothing valid follows: a clean end, or a torn tail whose valid prefix is kept
        None => s.damaged = dirty > x,
    }
    if s.damaged {
        // zero at least one record header past the end, so a torn group's remains are gone
        s.dirty_end = dirty.max(x + record::HEADER as u64).min(len);
    }
    Ok(s)
}

/// The end of the header of the last record of this generation written in `[pos, end)`
/// (`pos` if none), skipping over the records that decode.
fn written_end(w: &mut Window<'_>, mut pos: u64, end: u64, generation: u64) -> Result<u64> {
    let mut last = pos;
    while pos < end {
        let rel = w.cover_ahead(pos, end)?;
        if w.written_at(rel, generation) {
            last = pos + record::HEADER as u64;
            if let Decoded::Record { next, .. } = record::decode(&w.buf, rel, generation) {
                pos += (next - rel) as u64;
                continue;
            }
        }
        pos += 8;
    }
    Ok(last)
}

/// How far past a torn write recovery looks for later records: a torn group spans at most
/// MAX_GROUP bytes, so a later group must start within this window.
const SEARCH_WINDOW: u64 = (2 * MAX_GROUP + record::MAX_RECORD) as u64;

/// A buffered view of a file region for scanning, read ahead in large chunks.
struct Window<'a> {
    file: &'a File,
    len: u64,
    buf: Vec<u8>,
    start: u64,
    scanned: u64,
}

impl Window<'_> {
    /// Makes the buffer hold `[from, to)` (reading ahead by at least 8 MiB, within the file)
    /// and returns `from`'s offset in it.
    fn cover(&mut self, from: u64, to: u64) -> Result<usize> {
        const CHUNK: u64 = 8 << 20;
        let end = self.start + self.buf.len() as u64;
        if from < self.start || from > end {
            self.buf.clear();
            self.start = from;
        } else if to > end && from - self.start >= CHUNK {
            // drop what was consumed only once it is large, so the shift is amortized
            self.buf.drain(..(from - self.start) as usize);
            self.start = from;
        }
        let have = self.start + self.buf.len() as u64;
        if to > have {
            let upto = to.max(have + CHUNK).min(self.len).max(to);
            let at = self.buf.len();
            self.buf.resize(at + (upto - have) as usize, 0);
            self.file.read_exact_at(&mut self.buf[at..], have)?;
            self.scanned += upto - have;
        }
        Ok((from - self.start) as usize)
    }

    /// Covers `[from, min(from + one maximal record, limit))`: enough to decode any record there.
    fn cover_ahead(&mut self, from: u64, limit: u64) -> Result<usize> {
        const MAX_SCAN: u64 = (record::MAX_RECORD + record::HEADER) as u64;
        self.cover(from, from.saturating_add(MAX_SCAN).min(limit))
    }

    /// Bytes at `rel` start with this generation's record magic: something was written there.
    fn written_at(&self, rel: usize, generation: u64) -> bool {
        let b = &self.buf[rel..];
        b.len() >= 24 && u32_at(b, 0) == record::MAGIC && u64_at(b, 16) == generation
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rec(lsn: Lsn, n: usize) -> Record {
        Record {
            lsn,
            meta: Meta::default(),
            payload: vec![0u8; n].into(),
        }
    }

    #[test]
    fn tail_cache_evicts_oldest_beyond_its_byte_budget() {
        let mut c = TailCache {
            cap: 80,
            ..Default::default()
        };
        c.push(rec(1, 40));
        c.push(rec(2, 40));
        assert_eq!(
            (c.recs.len(), c.bytes),
            (2, 80),
            "exactly at the budget: nothing evicted"
        );
        c.push(rec(3, 40));
        assert_eq!((c.recs.len(), c.bytes), (2, 80));
        assert!(c.get(1).is_none());
        assert_eq!(
            c.get(2).unwrap().lsn,
            2,
            "the oldest cached record is a hit"
        );
        assert_eq!(c.get(3).unwrap().lsn, 3);
        assert!(c.get(4).is_none());
    }

    fn mf(n: usize) -> Manifest {
        Manifest {
            seq: 9,
            next_generation: 5,
            next_segment_id: 7,
            first_lsn: 100,
            segs: (0..n as u64)
                .map(|i| MfSeg {
                    id: i,
                    generation: i + 1,
                    base_lsn: 100 + i * 10,
                    sealed: i + 1 < n as u64,
                    end_offset: 4096 + i,
                    end_lsn: 110 + i * 10,
                    max_time: i,
                })
                .collect(),
        }
    }

    #[test]
    fn manifest_roundtrip_and_bounds() {
        let m = mf(3);
        let b = m.encode().unwrap();
        assert_eq!(b.len(), MF_SLOT);
        assert_eq!(Manifest::decode(&b).unwrap(), m);
        // the slot's capacity: the largest manifest that fits encodes, one more segment does not
        let fits = (MF_SLOT - 24 - 28) / 49;
        assert!(mf(fits).encode().is_ok());
        assert!(matches!(mf(fits + 1).encode(), Err(Error::Invalid(_))));
        // too short, a length past the end, or a segment list cut short: rejected
        assert!(Manifest::decode(&b[..23]).is_none());
        assert!(Manifest::decode(&b[..24]).is_none());
        let mut long = b.clone();
        long[16..20].copy_from_slice(&((MF_SLOT - 23) as u32).to_le_bytes());
        assert!(Manifest::decode(&long).is_none());
        // a wrong magic or version is refused even under a valid checksum
        for (at, bad) in [(0, 0xdead_beef_u32), (4, 9)] {
            let mut v = b.clone();
            v[at..at + 4].copy_from_slice(&bad.to_le_bytes());
            let len = u32_at(&v, 16) as usize;
            let c = crc32c::crc32c_append(crc32c::crc32c(&v[..20]), &v[24..24 + len]);
            v[20..24].copy_from_slice(&c.to_le_bytes());
            assert!(Manifest::decode(&v).is_none(), "field at {at}");
        }
    }

    #[test]
    fn a_manifest_body_too_short_for_its_fields_is_refused_not_a_panic() {
        // Why: a slot is refused unless it decodes; a body shorter than its fixed fields under a
        // valid checksum (a torn or foreign write that happens to check) must read as invalid,
        // so the other slot is used. Found by the Kani proof `manifest_decode_never_panics`.
        for n in 0..28usize {
            let mut b = Vec::new();
            b.extend_from_slice(&MF_MAGIC.to_le_bytes());
            b.extend_from_slice(&FORMAT_VERSION.to_le_bytes());
            b.extend_from_slice(&1u64.to_le_bytes());
            b.extend_from_slice(&(n as u32).to_le_bytes());
            let body = vec![0u8; n];
            let c = crc32c::crc32c_append(crc32c::crc32c(&b), &body);
            b.extend_from_slice(&c.to_le_bytes());
            b.extend_from_slice(&body);
            assert!(Manifest::decode(&b).is_none(), "body of {n} bytes");
        }
        // exactly the fixed fields: a manifest of no segments (a fresh log's first slots)
        assert_eq!(Manifest::decode(&mf(0).encode().unwrap()), Some(mf(0)));
    }

    fn header_with(magic: u32, version: u32, id: u64, generation: u64, base: Lsn) -> Vec<u8> {
        let mut b = vec![];
        b.extend_from_slice(&magic.to_le_bytes());
        b.extend_from_slice(&version.to_le_bytes());
        for v in [id, generation, base] {
            b.extend_from_slice(&v.to_le_bytes());
        }
        let c = crc32c::crc32c(&b);
        b.extend_from_slice(&c.to_le_bytes());
        b.resize(SEG_HEADER as usize, 0);
        b
    }

    #[test]
    fn segment_headers_need_magic_version_and_checksum() {
        let d = tempfile::tempdir().unwrap();
        let p = d.path().join("h");
        let check = |b: &[u8]| {
            std::fs::write(&p, b).unwrap();
            read_seg_header(&File::open(&p).unwrap())
        };
        assert_eq!(check(&seg_header(3, 4, 5)), Some((3, 4, 5)));
        assert_eq!(
            check(&header_with(SEG_MAGIC, FORMAT_VERSION, 3, 4, 5)),
            Some((3, 4, 5))
        );
        // each check on its own, with a valid checksum
        assert_eq!(
            check(&header_with(SEG_MAGIC ^ 1, FORMAT_VERSION, 3, 4, 5)),
            None
        );
        assert_eq!(
            check(&header_with(SEG_MAGIC, FORMAT_VERSION + 1, 3, 4, 5)),
            None
        );
        let mut bad_crc = seg_header(3, 4, 5);
        bad_crc[32] ^= 1;
        assert_eq!(check(&bad_crc), None);
        assert_eq!(check(&[0u8; 10]), None);
    }

    #[test]
    fn index_files_roundtrip_and_reject_damage() {
        // Why: a sealed segment's index is read from disk, not RAM: by LSN for reads, and each
        // key's records by first_seq for lookups; a damaged or foreign file must be refused
        // (and the segment rescanned), never trusted
        let d = tempfile::tempdir().unwrap();
        let keys: [&[u8]; 3] = [b"kb", b"ka", b"kab"];
        let entries: Vec<IdxEntry> = (0..7u64)
            .map(|i| IdxEntry {
                offset: 4096 + i * 100,
                len: 90 + i as u32,
                meta: Meta {
                    key: keys[i as usize % 3].to_vec(),
                    first_seq: 10 - i, // each key's run is reordered by first_seq
                    count: 2 + i as u32,
                    tag: 7 * i as u32,
                    time_ms: 9 + i,
                },
            })
            .collect();
        let b = encode_index(3, 4, 50, &entries);
        let (n, ks, (keys_at, keys_end)) = decode_index(&b, 3, 4, 50).unwrap();
        assert_eq!(n, 7);
        let p = d.path().join("i");
        std::fs::write(&p, &b).unwrap();
        let idx = DiskIdx {
            file: File::open(&p).unwrap(),
            n,
            keys_at,
            keys_end,
            keys: ks.clone(),
        };
        let names: Vec<Vec<u8>> = (0..3).map(|k| idx.key(k).unwrap()).collect();
        assert_eq!(names, [&b"ka"[..], b"kab", b"kb"], "keys in byte order");
        assert!(idx.key(3).is_err(), "past the keys");
        for (k, name) in names.iter().enumerate() {
            assert_eq!(idx.find(name).unwrap(), Some(k), "found by its bytes");
        }
        for absent in [&b""[..], b"k", b"kaa", b"kac", b"kc"] {
            assert_eq!(idx.find(absent).unwrap(), None, "{absent:?}");
        }
        let by_lsn = idx.read(0, 0, 7).unwrap();
        for ((_, a), e) in by_lsn.iter().zip(&entries) {
            assert_eq!((a.offset, a.len, &a.meta), (e.offset, e.len, &e.meta));
        }
        assert_eq!(idx.read(0, 5, 2).unwrap()[1].1.offset, entries[6].offset);
        for (k, name) in names.iter().enumerate() {
            let (start, len) = idx.run(k);
            let run = idx.read(1, start, len).unwrap();
            let rels: Vec<u32> = run.iter().map(|x| x.0).collect();
            let want: Vec<u32> = (0..7u32)
                .rev()
                .filter(|&i| keys[i as usize % 3] == name.as_slice())
                .collect();
            assert_eq!(rels, want, "key {k}: its records by first_seq");
            for (rel, e) in &run {
                let x = &entries[*rel as usize];
                assert_eq!((e.offset, e.len, &e.meta), (x.offset, x.len, &x.meta));
            }
        }
        // a read across runs gives each entry its own key
        let all = idx.read(1, 0, 7).unwrap();
        for (rel, e) in &all {
            assert_eq!(e.meta.key, entries[*rel as usize].meta.key, "record {rel}");
        }
        assert!(idx.read(0, 6, 2).is_err(), "past the section");
        // another segment's identity, any flipped byte, or a cut: rejected
        assert!(decode_index(&b, 3, 5, 50).is_none());
        assert!(decode_index(&b, 2, 4, 50).is_none());
        assert!(decode_index(&b, 3, 4, 51).is_none());
        for i in 0..b.len() {
            let mut v = b.clone();
            v[i] ^= 0x10;
            assert!(decode_index(&v, 3, 4, 50).is_none(), "flip at {i}");
        }
        for cut in [0, 10, 39, b.len() - 1] {
            assert!(decode_index(&b[..cut], 3, 4, 50).is_none(), "cut at {cut}");
        }
        // under a valid checksum: a wrong magic or version (version 1 is the old format), an
        // entry or key count that lies, key runs that do not tile the section in key order
        let resealed = |at: usize, v: &[u8]| {
            let mut x = b[..b.len() - 4].to_vec();
            x[at..at + v.len()].copy_from_slice(v);
            let c = crc32c::crc32c(&x);
            x.extend_from_slice(&c.to_le_bytes());
            decode_index(&x, 3, 4, 50)
        };
        let keys_at = IDX_HEADER + 7 * 2 * IDX_ENTRY;
        for (at, v) in [
            (0, 0xdead_beef_u32),
            (4, 1),
            (32, 6),
            (32, 8),
            (36, 2),
            (36, 4),
            (keys_at, 1),     // the first run starts past 0
            (keys_at + 4, 3), // the first run is one too long
        ] {
            assert!(
                resealed(at, &v.to_le_bytes()).is_none(),
                "field at {at} = {v}"
            );
        }
        assert!(resealed(keys_at + 10, b"kc").is_none(), "keys out of order");
        let mut trailing = b[..b.len() - 4].to_vec();
        trailing.push(0);
        let c = crc32c::crc32c(&trailing);
        trailing.extend_from_slice(&c.to_le_bytes());
        assert!(
            decode_index(&trailing, 3, 4, 50).is_none(),
            "a byte after the keys"
        );
        assert!(
            resealed(keys_at, &0u32.to_le_bytes()).is_some(),
            "unchanged"
        );
    }

    #[test]
    fn a_zero_budget_cache_holds_nothing() {
        let mut c = TailCache::default();
        c.push(rec(1, 10));
        assert!(c.get(1).is_none());
    }
}

/// Bounded proofs (Kani): the decoders of the files recovery reads never panic, whatever the
/// bytes. CRC-32C is stubbed with an unconstrained value, so every checksum may or may not
/// match: the proofs cover torn or foreign writes that happen to check.
#[cfg(kani)]
mod proofs {
    use super::*;

    fn crc(_b: &[u8]) -> u32 {
        kani::any()
    }
    fn crc_append(_c: u32, _b: &[u8]) -> u32 {
        kani::any()
    }

    #[kani::proof]
    #[kani::stub(crc32c::crc32c, crc)]
    #[kani::stub(crc32c::crc32c_append, crc_append)]
    #[kani::unwind(3)]
    fn manifest_decode_never_panics() {
        let b: [u8; 24 + 28 + 49] = kani::any();
        let n: usize = kani::any();
        kani::assume(n <= b.len());
        let _ = Manifest::decode(&b[..n]);
    }

    /// A version-2 index file of `N` bytes, at most `k` keys declared, never panics the decoder,
    /// and an accepted one declares what it holds and its key runs cover its by-key section:
    /// what `DiskIdx::read` and `Reader::by_key` index by (key order: the unit tests).
    fn index_decodes<const N: usize>(k: u32) {
        let b: [u8; N] = kani::any();
        let len: usize = kani::any();
        kani::assume(len <= b.len());
        kani::assume(u32_at(&b, 36) <= k);
        if let Some((n, keys, (at, end))) =
            decode_index(&b[..len], kani::any(), kani::any(), kani::any())
        {
            assert_eq!(n, u32_at(&b, 32));
            assert_eq!(keys.len(), u32_at(&b, 36) as usize);
            assert_eq!(
                end as usize + 4,
                len,
                "the key section ends at the checksum"
            );
            assert!(at <= end);
            // the runs and the key records each start at the section's start, in order: a run
            // ends at the next one's start (the last at n), a key at the next one's record
            assert!(keys.first().is_none_or(|k| *k == (0, 0)));
            for w in keys.windows(2) {
                assert!(w[0].1 <= w[1].1 && w[0].0 + 10 <= w[1].0);
            }
            assert!(
                keys.last()
                    .is_none_or(|k| k.1 <= n && at + k.0 as u64 + 10 <= end)
            );
        }
    }

    /// No records, up to two keys of up to 2 bytes.
    #[kani::proof]
    #[kani::stub(crc32c::crc32c, crc)]
    #[kani::unwind(3)]
    fn index_decode_two_keys() {
        index_decodes::<{ IDX_HEADER + 2 * (10 + 2) + 4 }>(2);
    }

    /// Up to one record in both sections and one key of up to 4 bytes: its run covers it.
    #[kani::proof]
    #[kani::stub(crc32c::crc32c, crc)]
    #[kani::unwind(3)]
    fn index_decode_covers_records() {
        index_decodes::<{ IDX_HEADER + 2 * IDX_ENTRY + 10 + 4 + 4 }>(1);
    }
}

#[cfg(test)]
mod props_disk_idx {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(64))]
        /// Why: a sealed segment's index gives every entry its own key, whichever window of
        /// either section is read: the dormant scan reads a segment's whole index at once, and
        /// its keys are read in spans of the key section (`KEY_SPAN`), not one read a key.
        #[test]
        fn a_window_of_an_index_gives_every_entry_its_own_key(
            names in proptest::collection::vec(proptest::collection::vec(any::<u8>(), 0..300), 1..40),
            picks in proptest::collection::vec(any::<prop::sample::Index>(), 1..200),
            window in (any::<prop::sample::Index>(), any::<prop::sample::Index>()),
            by_key in any::<bool>(),
        ) {
            let d = tempfile::tempdir().unwrap();
            let entries: Vec<IdxEntry> = (picks.iter().enumerate())
                .map(|(i, k)| IdxEntry {
                    offset: 4096 + i as u64 * 100,
                    len: 90,
                    meta: Meta {
                        key: k.get(&names).clone(),
                        first_seq: i as u64,
                        count: 1,
                        tag: 0,
                        time_ms: 0,
                    },
                })
                .collect();
            let b = encode_index(3, 4, 50, &entries);
            let (n, keys, (keys_at, keys_end)) = decode_index(&b, 3, 4, 50).unwrap();
            let p = d.path().join("i");
            std::fs::write(&p, &b).unwrap();
            let idx = DiskIdx { file: File::open(&p).unwrap(), n, keys_at, keys_end, keys };
            let from = window.0.index(n as usize) as u32;
            let len = window.1.index((n - from) as usize + 1) as u32;
            let got = idx.read(by_key as u64, from, len).unwrap();
            prop_assert_eq!(got.len(), len as usize);
            for (k, e) in &got {
                // by LSN: the entry is the record at its position; by key: its field says which
                let rel = if by_key { *k as usize } else { e.offset as usize / 100 - 40 };
                prop_assert_eq!(&e.meta.key, &entries[rel].meta.key);
                prop_assert_eq!(e.offset, entries[rel].offset);
            }
        }
    }
}

#[cfg(test)]
mod props_coalesce {
    use super::*;

    #[test]
    fn coalesce_runs_splits_on_segment_gap_span_and_detach_boundaries() {
        assert_eq!(coalesce_runs(&[], 64, 1024), vec![]);
        // Exact max_gap (64) coalesces; 65 splits. Exact max_span (200) coalesces; 201 splits.
        let items = vec![
            (0, 0, 100),  // 0..100
            (0, 100, 36), // 100..136 (gap 0, span 136, useful 136)
            (0, 200, 0), // gap = 64 == max_gap, span = 200 == max_span -> [0..3), useful=136, 272>=200 (dense)
            (0, 200, 1), // span = 201 > max_span -> [3..4), span=1, useful=1 (dense)
            (0, 266, 10), // gap = 65 > max_gap -> [4..6), span=10, useful=20 (dense)
            (0, 266, 10), // duplicate offset -> same run [4..6)
            (1, 0, 10),  // different segment -> [6..8)
            (1, 30, 10), // gap=20 <= 64, span=40, useful=20 -> 40 == 40 (dense)
            (2, 0, 9),   // different segment -> [8..10)
            (2, 30, 10), // span=40, useful=19 -> 38 < 40 (sparse => detach=true)
        ];
        assert_eq!(
            coalesce_runs(&items, 64, 200),
            vec![
                (0, 3, 200, false),
                (3, 4, 1, false),
                (4, 6, 10, false),
                (6, 8, 40, false),
                (8, 10, 40, true),
            ]
        );
    }

    #[test]
    fn offset_len_cache_hits_races_and_decode_payload_edge_cases() {
        let d = tempfile::tempdir().unwrap();
        let mut c = Config::new(d.path());
        c.segment_size = 64 << 10;
        c.spares = 0;
        c.tail_cache_bytes = 64 << 10;
        c.flush_delay_ms = 1000;
        let mut log = Log::open(c).unwrap();
        let m = Meta {
            key: b"k".to_vec(),
            first_seq: 0,
            count: 1,
            tag: 1,
            time_ms: 1,
        };
        log.append(&[(m.clone(), b"hello".as_slice())]).unwrap();
        let reader = log.reader();

        // Tail-cache hit via read_payload_many increments cache_hits by exact count.
        let before_hits = reader.shared.cache_hits.load(Ordering::Relaxed);
        let hit = reader.read_payload_many(&[0, 0]);
        assert_eq!(
            hit[0].as_ref().unwrap().as_deref(),
            Some(b"hello".as_slice())
        );
        assert_eq!(
            hit[1].as_ref().unwrap().as_deref(),
            Some(b"hello".as_slice())
        );
        assert_eq!(
            reader.shared.cache_hits.load(Ordering::Relaxed),
            before_hits + 2
        );

        // Seal and clear cache to exercise disk + race paths.
        assert!(log.seal_active().unwrap());
        log.wait_index().unwrap();
        reader.clear_cache();
        let seg = reader.shared.segs.read().unwrap()[0].clone();
        // Out-of-range rel on sealed segment returns Ok(None) for both == n and > n.
        assert_eq!(seg.offset_len(1).unwrap(), None);
        assert_eq!(seg.offset_len(2).unwrap(), None);

        // decode_payload detach=false shares backing buffer; detach=true copies out.
        let (off, len) = seg.offset_len(0).unwrap().unwrap();
        let mut raw = vec![0u8; len as usize];
        seg.file.read_exact_at(&mut raw, off).unwrap();
        let backing = bytes::Bytes::from(raw);
        let backing_range = backing.as_ptr() as usize..backing.as_ptr() as usize + backing.len();
        let sliced = reader
            .decode_payload(&seg, 0, off, &backing, 0..len as usize, false)
            .unwrap()
            .unwrap();
        assert!(backing_range.contains(&(sliced.as_ptr() as usize)));
        let detached = reader
            .decode_payload(&seg, 0, off, &backing, 0..len as usize, true)
            .unwrap()
            .unwrap();
        assert!(!backing_range.contains(&(detached.as_ptr() as usize)));
        assert_eq!(sliced, detached);
        // Valid record with mismatched LSN must be rejected as corrupt.
        assert!(
            reader
                .decode_payload(&seg, 999, off, &backing, 0..len as usize, false)
                .is_err()
        );

        // Race 1: next_lsn ahead of sealed segment's d.n hits Ok(None) => {} in read_payload_many.
        let segs_backup = reader.shared.segs.read().unwrap().clone();
        reader.shared.segs.write().unwrap().truncate(1);
        reader.shared.next_lsn.store(2, Ordering::Release);
        let race1 = reader.read_payload_many(&[1]);
        assert_eq!(race1[0].as_ref().unwrap(), &None);

        // Race 2: segs empty while first_lsn < next_lsn hits checked_sub(1) None.
        reader.shared.segs.write().unwrap().clear();
        let race2 = reader.read_payload_many(&[0]);
        assert_eq!(race2[0].as_ref().unwrap(), &None);
        *reader.shared.segs.write().unwrap() = segs_backup;
        reader.shared.next_lsn.store(1, Ordering::Release);

        // Corrupt bytes with trimmed LSN return Ok(None) (recycled segment race).
        reader.shared.first_lsn.store(1, Ordering::Release);
        let bad = bytes::Bytes::from_static(&[0u8; 80]);
        assert_eq!(
            reader
                .decode_payload(&seg, 0, 0, &bad, 0..bad.len(), false)
                .unwrap(),
            None
        );

        // Truncated .idx file surfaces an Err from offset_len / read_payload_many.
        reader.shared.first_lsn.store(0, Ordering::Release);
        let idx_path = std::fs::read_dir(d.path())
            .unwrap()
            .filter_map(|e| e.ok())
            .map(|e| e.path())
            .find(|p| p.file_name().unwrap().to_string_lossy().ends_with(".idx"))
            .unwrap();
        std::fs::OpenOptions::new()
            .write(true)
            .open(&idx_path)
            .unwrap()
            .set_len(0)
            .unwrap();
        let res = reader.read_payload_many(&[0]);
        assert_eq!(res.len(), 1);
        assert!(res[0].is_err());
    }
}

/// The tail cache under shuttle (`--cfg shuttle`, ci.yml's `shuttle` job): random and PCT
/// schedules of the appender (`Log::append_with`: the entries, the cache's inserts, then
/// `next_lsn`) with a reader (`Reader::read`, `read_payload_many`) and a `clear_cache`, on the
/// real log in a temporary directory. A record below the end a reader saw is read back, the
/// same, whether the cache holds it, evicted it or was cleared under the read.
#[cfg(all(test, shuttle))]
mod model_shuttle {
    use super::*;

    const P: usize = 64;

    fn payload(lsn: Lsn) -> Vec<u8> {
        vec![lsn as u8 + 1; P]
    }

    fn reads_back(reader: &Reader) {
        let end = reader.next_lsn();
        for lsn in 0..3 {
            let r = reader.read(lsn).unwrap();
            assert!(
                lsn >= end || r.is_some(),
                "lsn {lsn} below the end {end}: gone"
            );
            if let Some(r) = r {
                assert_eq!((r.lsn, &r.payload[..]), (lsn, &payload(lsn)[..]));
            }
        }
        let end = reader.next_lsn();
        for (lsn, r) in reader.read_payload_many(&[0, 1, 2]).into_iter().enumerate() {
            let (lsn, r) = (lsn as Lsn, r.unwrap());
            assert!(
                lsn >= end || r.is_some(),
                "lsn {lsn} below the end {end}: gone"
            );
            if let Some(p) = r {
                assert_eq!(&p[..], &payload(lsn)[..]);
            }
        }
    }

    fn check(clear: bool, cache_records: usize) {
        let iterations = std::env::var("SHUTTLE_ITERATIONS").map_or(1000, |v| v.parse().unwrap());
        let run = move || {
            let dir = tempfile::tempdir().unwrap();
            let mut c = Config::new(dir.path());
            c.segment_size = 64 << 10; // (no roll: the index write it hands off is a std thread)
            c.spares = 0;
            c.tail_cache_bytes = cache_records * P;
            let mut log = Log::open(c).unwrap();
            let reader = log.reader();
            let appender = shuttle::thread::spawn(move || {
                let (p0, p1, p2) = (payload(0), payload(1), payload(2));
                let m = Meta::default();
                assert_eq!(log.append(&[(m.clone(), &p0[..])]).unwrap(), 0);
                assert_eq!(
                    log.append(&[(m.clone(), &p1[..]), (m, &p2[..])]).unwrap(),
                    1
                );
                log
            });
            let clearer = clear.then(|| {
                let r = reader.clone();
                shuttle::thread::spawn(move || r.clear_cache())
            });
            reads_back(&reader);
            clearer.map(|t| t.join().unwrap());
            drop(appender.join().unwrap());
            reads_back(&reader);
        };
        shuttle::check_random(run, iterations);
        shuttle::check_pct(run, iterations, 3);
    }

    #[test]
    fn a_read_below_the_end_finds_a_cached_record() {
        check(false, 3);
    }

    #[test]
    fn a_read_below_the_end_finds_an_evicted_record_on_disk() {
        check(false, 1);
    }

    #[test]
    fn a_read_below_the_end_finds_a_record_cleared_from_the_cache_under_it() {
        check(true, 3);
    }
}

#[cfg(test)]
mod props_fenced {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(16))]
        /// Why: a log whose sync failed refuses every later write, so nothing it holds is ever
        /// due a flush. A deadline left in the past (the group that failed to sync still
        /// counted as unsynced) has the WAL thread wake at once, find the flush refused, log
        /// it and wake again: a core spun and the log flooded until the node exits. Found by
        /// the deterministic simulation (its fenced node's thread on the machine's timing).
        #[test]
        fn a_log_whose_sync_failed_has_no_flush_due(ok in 0u64..4, deferred in any::<bool>()) {
            let dir = tempfile::tempdir().unwrap();
            let mut cfg = Config::new(dir.path());
            cfg.segment_size = 1 << 20;
            cfg.spares = 0;
            cfg.flush_delay_ms = if deferred { 50 } else { 0 };
            cfg.flush_bytes = 1;
            let opened = Log::open(cfg.clone()).unwrap().stats().syncs;
            drop(dir);
            let dir = tempfile::tempdir().unwrap();
            cfg.dir = dir.path().into();
            cfg.failpoints.fail_data_sync_after = Some(opened + ok);
            let mut log = Log::open(cfg).unwrap();
            let failed = (0..=ok).find(|_| log.append(&[(Meta::default(), b"x")]).is_err());
            prop_assert!(failed.is_some() && log.is_fenced());
            prop_assert_eq!(log.flush_due(), None);
        }
    }
}

#[cfg(test)]
mod props_sweep {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(8))]
        /// Why: a drop writes the manifest before it removes the files; a crash between leaves
        /// segments below every one the manifest lists, holding records below the floor. The
        /// next open must remove exactly those (else a later roll can reuse their ids, or a
        /// scan adopt them again) and keep every record from the floor on.
        #[test]
        fn an_open_removes_the_segments_a_drop_left_below_the_manifest(dropped in 1usize..3) {
            let dir = tempfile::tempdir().unwrap();
            let mut cfg = Config::new(dir.path());
            cfg.segment_size = 64 << 10;
            cfg.spares = 0;
            let segs = |d: &Path| -> Vec<String> {
                let mut v: Vec<String> = std::fs::read_dir(d).unwrap().flatten()
                    .map(|e| e.file_name().to_string_lossy().into_owned())
                    .filter(|n| n.starts_with("seg-") && n.ends_with(".log"))
                    .collect();
                v.sort();
                v
            };
            let mut log = Log::open(cfg.clone()).unwrap();
            while log.segments().0.len() < 3 {
                log.append(&[(Meta::default(), &[7u8; 8 << 10][..])]).unwrap();
            }
            let floor = log.segments().0[dropped - 1].end;
            let next = log.next_lsn();
            let before = segs(dir.path());
            drop(log);
            cfg.failpoints.fail_at = Some("retain:after_manifest");
            let mut log = Log::open(cfg.clone()).unwrap();
            prop_assert!(log.drop_until(floor).is_err());
            prop_assert_eq!(segs(dir.path()), before.clone()); // (the files are still there)
            drop(log);
            cfg.failpoints.fail_at = None;
            let log = Log::open(cfg).unwrap();
            prop_assert_eq!(segs(dir.path()), before[dropped..].to_vec());
            prop_assert_eq!((log.first_lsn(), log.next_lsn()), (floor, next));
            for lsn in floor..next {
                prop_assert!(log.reader().read(lsn).unwrap().is_some(), "{} is gone", lsn);
            }
        }
    }
}
