//! The node's own ordered store (docs/proposals/dependency-rewrites.md, brief 1): tables of rows
//! by key, changed in whole commits. Its design is the model `DbLog` (crates/models/src/db_log.rs),
//! whose rules the comments here name.
//!
//! - **A commit** is one frame appended to a log in place, one write and one `fdatasync`
//!   (`Tx::commit`), then put in a sorted table in RAM (`State`). Its rows are seen by no reader
//!   before they are on disk (`sync_commit`).
//! - **The table in RAM** is layers. A commit goes into the newest (`active`) in place; one of
//!   many rows, or one made while a reader holds that layer, freezes it and starts another. So a
//!   reader never holds up the writer, and sees no part of a later commit.
//! - **Full, the log is sealed** and the next one, ready, takes the commits. A thread (`Back`)
//!   writes the sealed log's rows to a sorted file (`run`) and names it in the manifest; then the
//!   log's file is the next one again, with a new generation.
//! - **Files are merged** by that thread too, the newest ones into one (`pick`, `Back::merge`). It
//!   writes no faster than `Options::rate`, a chunk at a time and in order, so that the segment
//!   log beside it keeps its disk; but at full speed once a commit waits for it.
//! - **A failed write is final** (`Shared::end`, `fail_final`): every commit after it is refused,
//!   and the node restarts.
#![forbid(unsafe_code)]

mod bytes;
mod disk;
mod frame;
mod manifest;
mod run;
mod scan;

#[cfg(any(test, kani, feature = "fuzz"))]
mod decoders;
#[cfg(test)]
mod model;
#[cfg(test)]
#[cfg(shuttle)]
mod model_shuttle;

use bytes::R;
#[cfg(all(test, shuttle))]
use shuttle::{
    sync::{Condvar, Mutex, MutexGuard, RwLock},
    thread,
};
#[cfg(not(all(test, shuttle)))]
use std::{
    sync::{Condvar, Mutex, MutexGuard, RwLock},
    thread,
};

#[cfg(feature = "fuzz")]
pub use decoders::decode_all as fuzz;
pub use disk::Syncs;
use disk::{File, OpenOptions};
use leader0_storage::clock;
use manifest::{Manifest, Refused};
use run::Run;
use scan::Source;
use std::collections::BTreeMap;
use std::io::{Error, ErrorKind, Result};
use std::ops::Bound;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::Ordering::SeqCst;
use std::time::{Duration, Instant};

/// Rows by key, None: a removal, which hides the key's row in what is older.
type Layer = BTreeMap<Box<[u8]>, Option<Box<[u8]>>>;

/// What a row takes in a layer beside its bytes: two boxes, their allocations' rounding and the
/// tree's slack.
const ROW: usize = 64;
/// A commit of so many rows is a layer of its own: put in another, a checkpoint's tens of
/// thousands would hold up every reader.
const OWN_LAYER: usize = 512;
/// So many layers seal the log, however little they hold.
const LAYERS: usize = 16;
/// With so many files, none is written beside a merge: each is a descriptor, and a place every
/// read looks in. `pick` leaves a few; more, of sizes made to, are merged with none beside.
const FILES: usize = 32;
/// A log grows by zeros written ahead, at least and at most so many at a time: a commit within
/// what is there changes no metadata of the file, and its `fdatasync` writes none.
const GROW: (usize, usize) = (64 << 10, 4 << 20);

#[derive(Clone, Debug)]
pub struct Options {
    /// Bytes of rows in RAM at which the log is sealed.
    pub mem: usize,
    /// Bytes at which a log is sealed.
    pub log: u64,
    /// Bytes a second the thread writes its files at, their last chunks aside, unless a commit
    /// waits for it.
    pub rate: u64,
    /// Bytes written to a file between two of its syncs, so that they never flood the disk the
    /// segment log syncs on.
    pub chunk: usize,
    /// The syncs, and the fault a test injects in them.
    pub syncs: Syncs,
}

impl Default for Options {
    fn default() -> Options {
        Options {
            mem: 8 << 20,
            log: 32 << 20,
            rate: 64 << 20,
            chunk: 1 << 20,
            syncs: Syncs::default(),
        }
    }
}

impl Options {
    /// Files under this are merged as if of this size.
    fn small(&self) -> u64 {
        self.mem as u64 / 128
    }

    /// The time so many bytes of a file are to take.
    fn pause(&self, bytes: usize) -> Duration {
        Duration::from_secs_f64(bytes as f64 / self.rate.max(1) as f64)
    }
}

#[derive(Clone, Default)]
struct State {
    active: Arc<Layer>,
    /// Oldest first, of the open log.
    frozen: Vec<Arc<Layer>>,
    /// What `active` and `frozen` take.
    bytes: usize,
    sealed: Option<Sealed>,
    /// Oldest first.
    runs: Arc<Vec<Arc<Run>>>,
}

/// A full log's rows, until they are in a sorted file.
#[derive(Clone)]
struct Sealed {
    layers: Vec<Arc<Layer>>,
    log: u64,
    /// The first commit after it.
    next_seq: u64,
}

fn cost(k: &[u8], v: Option<&[u8]>) -> usize {
    k.len() + v.map_or(0, <[u8]>::len) + ROW
}

impl State {
    fn apply(&mut self, batch: Layer) {
        let own = batch.len() >= OWN_LAYER;
        if (own || Arc::get_mut(&mut self.active).is_none()) && !self.active.is_empty() {
            self.frozen.push(std::mem::take(&mut self.active));
        }
        if own {
            let rows = batch.iter().map(|(k, v)| cost(k, v.as_deref()));
            self.bytes += rows.sum::<usize>();
            return self.frozen.push(Arc::new(batch));
        }
        // (a layer a reader holds is empty by here, and as good as none)
        if Arc::get_mut(&mut self.active).is_none() {
            self.active = Arc::default();
        }
        let active = Arc::get_mut(&mut self.active).expect("no reader holds it");
        for (k, v) in batch {
            let n = k.len();
            self.bytes += cost(&k, v.as_deref());
            if let Some(old) = active.insert(k, v) {
                self.bytes -= n + old.map_or(0, |v| v.len()) + ROW;
            }
        }
    }

    /// The layers so far, those of `log`, wait for a sorted file.
    fn seal(&mut self, log: u64, next_seq: u64) {
        let mut layers = std::mem::take(&mut self.frozen);
        layers.push(std::mem::take(&mut self.active));
        self.bytes = 0;
        self.sealed = Some(Sealed {
            layers,
            log,
            next_seq,
        });
    }

    /// The layers, newest first.
    fn layers(&self) -> impl Iterator<Item = &Arc<Layer>> {
        let sealed = self.sealed.iter().flat_map(|s| s.layers.iter().rev());
        std::iter::once(&self.active)
            .chain(self.frozen.iter().rev())
            .chain(sealed)
    }
}

/// A log's file, and where the commits after the last go in it.
struct Log {
    id: u64,
    file: File,
    generation: u64,
    at: u64,
    len: u64,
}

struct Writer {
    log: Log,
    seq: u64,
    buf: Vec<u8>,
}

struct Turn {
    /// The writer, unless a `Tx` has it.
    writer: Option<Writer>,
    /// The log to take once the writer's is full.
    next: Option<Log>,
    /// A commit waits for the thread.
    hurry: bool,
    /// Why no commit is taken any more: a failed write, or the store is closed.
    ended: Option<String>,
}

impl Turn {
    fn whole(&self) -> Result<()> {
        match &self.ended {
            None => Ok(()),
            Some(why) => Err(Error::other(format!("the store takes no commit: {why}"))),
        }
    }
}

struct Shared {
    dir: PathBuf,
    opts: Options,
    /// (locked after `turn` where both are)
    state: RwLock<State>,
    turn: Mutex<Turn>,
    /// The writer is back, a log is ready, or it ended: for the commits.
    turned: Condvar,
    /// A log is sealed, or it ended: for the thread.
    wake: Condvar,
    _lock: std::fs::File,
}

/// The store, open. One process and one handle have it (`LOCK`).
pub struct Db {
    s: Arc<Shared>,
    thread: Option<thread::JoinHandle<()>>,
}

impl Drop for Db {
    fn drop(&mut self) {
        self.s.end("it is closed".into());
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

fn log_path(dir: &Path, id: u64) -> PathBuf {
    dir.join(format!("log-{id:016}"))
}

fn damaged(path: &Path, what: impl std::fmt::Display) -> Error {
    let e = format!("{}: {what}", path.display());
    Error::new(ErrorKind::InvalidData, e)
}

fn generation() -> Result<u64> {
    let mut b = [0; 8];
    rustix::rand::getrandom(&mut b, rustix::rand::GetRandomFlags::empty())?;
    Ok(u64::from_le_bytes(b))
}

/// The store's own files in `dir` but its manifest.
fn files(dir: &Path) -> Result<Vec<PathBuf>> {
    let mut out = vec![];
    for e in disk::read_dir(dir)? {
        let e = e?;
        let name = e.file_name();
        let name = name.to_string_lossy();
        if name.starts_with("log-") || name.starts_with("run-") {
            out.push(e.path());
        }
    }
    Ok(out)
}

/// The log `(id, generation)` as a crash left it, its commits from `seq` on applied to a table,
/// and the number after its last. It ends at the first frame that is not whole. That one is a
/// crash's, never answered for, if nothing is after it: a commit is written once the one before it
/// is on disk. Anything after it says it was: damage (`look_past`).
fn replay(
    dir: &Path,
    syncs: &Syncs,
    (id, generation): (u64, u64),
    mut seq: u64,
) -> Result<(State, Log, u64)> {
    let path = log_path(dir, id);
    let file = OpenOptions::new().read(true).write(true).open(&path)?;
    syncs.settle(&file)?;
    let b = disk::read(&path)?;
    let (mut at, mut state) = (0, State::default());
    while let Some((n, rows, len)) = frame::decode(&b[at..], generation, at as u64) {
        if n != seq {
            // (`check_seq`: the end of the log before it is gone)
            return Err(damaged(
                &path,
                format_args!("commit {n} where {seq} belongs"),
            ));
        }
        let rows = frame::rows(R(rows));
        state.apply(rows.ok_or_else(|| damaged(&path, format_args!("commit {n}'s rows")))?);
        seq += 1;
        at += len;
    }
    let headers = (at + 8..b.len()).step_by(8);
    let ours = |&later: &usize| frame::header(&b[later..], generation, later as u64).is_some();
    if let Some(later) = headers.into_iter().find(ours) {
        let e = format_args!("the commit at {at} is damaged, and one at {later} follows it");
        return Err(damaged(&path, e));
    }
    let log = Log {
        id,
        file,
        generation,
        at: at as u64,
        len: b.len() as u64,
    };
    Ok((state, log, seq))
}

impl Db {
    pub fn open(dir: &Path, opts: Options) -> Result<Db> {
        // (its parent is there: one made here too would be a name no one syncs)
        if let Err(e) = disk::create_dir(dir)
            && disk::metadata(dir).is_err()
        {
            return Err(e);
        }
        // (the kernel's, whatever the store's files are on)
        #[cfg(feature = "sim")]
        std::fs::create_dir_all(dir)?;
        let lock = std::fs::File::create(dir.join("LOCK"))?;
        lock.try_lock()
            .map_err(|e| Error::other(format!("{}: in use: {e}", dir.display())))?;
        let parent = dir.parent().filter(|p| !p.as_os_str().is_empty());
        let syncs = &opts.syncs;
        syncs.dir(parent.unwrap_or(Path::new(".")))?;
        // (a rename a killed process left unsynced, before that name is renamed over again: the
        // simulated disk keeps a file by its path, and would lose the bytes)
        syncs.dir(dir)?;
        let name = dir.join(manifest::NAME);
        let m = match disk::read(&name) {
            Ok(b) => Manifest::decode(&b).map_err(|e| match e {
                Refused::Damaged => damaged(&name, "damaged"),
                Refused::Format(f) => {
                    let f = f.escape_ascii();
                    let e = format_args!("format {f}, which this release does not read");
                    damaged(&name, e)
                }
            })?,
            Err(e) if e.kind() == ErrorKind::NotFound => Db::create(dir, syncs)?,
            Err(e) => return Err(e),
        };
        // (a rename whose sync failed can be in the page cache alone, marked clean: named again,
        // so that what is removed and written over below is named by no manifest on disk, DbLog's
        // `name_again_on_open`)
        m.write(dir, syncs)?;
        let logs = m.logs.iter().map(|l| log_path(dir, l.0));
        let named: Vec<_> = logs
            .chain(m.runs.iter().map(|r| run::path(dir, r.0)))
            .collect();
        for f in files(dir)? {
            if !named.contains(&f) {
                disk::remove_file(f)?;
            }
        }
        // (the simulated disk keeps a file by its path: a removal not synced would take the file
        // that has the name next)
        #[cfg(feature = "sim")]
        syncs.dir(dir)?;
        let open = |&(id, len): &(u64, u64)| Run::open(dir, id, len).map(Arc::new);
        let runs = m.runs.iter().map(open).collect::<Result<Vec<_>>>()?;
        let (mut state, first, next_seq) = replay(dir, syncs, m.logs[0], m.first_seq)?;
        let (after, second, seq) = replay(dir, syncs, m.logs[1], next_seq)?;
        // (the second log begun: the first was full)
        let (log, next) = if seq > next_seq {
            state.seal(first.id, next_seq);
            state = State {
                sealed: state.sealed,
                ..after
            };
            (second, None)
        } else {
            (first, Some(second))
        };
        state.runs = Arc::new(runs);
        let writer = Some(Writer {
            log,
            seq,
            buf: vec![],
        });
        let s = Arc::new(Shared {
            dir: dir.to_path_buf(),
            opts,
            state: RwLock::new(state),
            turn: Mutex::new(Turn {
                writer,
                next,
                hurry: false,
                ended: None,
            }),
            turned: Condvar::new(),
            wake: Condvar::new(),
            _lock: lock,
        });
        let shared = s.clone();
        let work = leader0_storage::log::on_this_disk(move || {
            let (s, due) = (shared, clock::now());
            Back { s, m, due }.work()
        });
        let thread = thread::Builder::new().name("leader0-db".into());
        Ok(Db {
            s,
            thread: Some(thread.spawn(work)?),
        })
    }

    /// A store of nothing: two empty logs, for a manifest to name. A file that holds something
    /// and no manifest is a store that lost it.
    fn create(dir: &Path, syncs: &Syncs) -> Result<Manifest> {
        for f in files(dir)? {
            if File::open(&f)?.metadata()?.len() > 0 {
                return Err(damaged(&f, "it holds something, and no manifest names it"));
            }
        }
        let logs = [(0, generation()?), (1, generation()?)];
        for (id, _) in logs {
            File::create(log_path(dir, id))?;
        }
        // (or a power loss leaves a manifest that names a log that is not there)
        syncs.dir(dir)?;
        Ok(Manifest {
            next_file: 2,
            first_seq: 0,
            logs,
            runs: vec![],
        })
    }

    /// Begins a commit once the one before it is done.
    pub fn write(&self) -> Result<Tx> {
        let mut t = self.s.turn();
        loop {
            t.whole()?;
            if let Some(w) = t.writer.take() {
                return Ok(Tx {
                    s: self.s.clone(),
                    writer: Some(w),
                    batch: Layer::new(),
                });
            }
            t = self.s.turned.wait(t).unwrap();
        }
    }

    pub fn get(&self, table: u8, key: &[u8]) -> Result<Option<Vec<u8>>> {
        self.s.get(&row_key(table, key))
    }

    /// The store as it is now, whatever is committed after.
    pub fn snapshot(&self) -> Snapshot {
        Snapshot(self.s.state.read().unwrap().clone())
    }
}

fn row_key(table: u8, key: &[u8]) -> Box<[u8]> {
    [&[table], key].concat().into()
}

pub struct Snapshot(State);

impl Snapshot {
    /// Visits the rows of `table` within the range, in order (`rev`: backwards), until `f` says
    /// stop (false).
    pub fn scan(
        &self,
        table: u8,
        (lo, hi): scan::Range<'_>,
        rev: bool,
        mut f: impl FnMut(&[u8], &[u8]) -> Result<bool>,
    ) -> Result<()> {
        // (the table's own keys alone: from its number's to the next one's)
        let lo = match lo {
            Bound::Unbounded => Bound::Included(row_key(table, &[])),
            b => b.map(|k| row_key(table, k)),
        };
        let hi = match hi {
            Bound::Unbounded => match table.checked_add(1) {
                Some(next) => Bound::Excluded(row_key(next, &[])),
                None => Bound::Unbounded,
            },
            b => b.map(|k| row_key(table, k)),
        };
        let range = (lo.as_ref().map(|k| &k[..]), hi.as_ref().map(|k| &k[..]));
        if scan::is_empty(range) {
            return Ok(());
        }
        let layers = self.0.layers().filter(|l| !l.is_empty());
        let mut sources: Vec<_> = layers.map(|l| Source::layer(l, range, rev)).collect();
        for r in self.0.runs.iter().rev() {
            sources.push(Source::run(r, range, rev)?);
        }
        scan::walk(sources, range, rev, |k, v| {
            v.map_or(Ok(true), |v| f(&k[1..], v))
        })
    }
}

/// A commit being made: the one writer until it is dropped. Its own changes are read by it, and
/// by no one else before `commit` returns.
pub struct Tx {
    s: Arc<Shared>,
    writer: Option<Writer>,
    batch: Layer,
}

impl Drop for Tx {
    fn drop(&mut self) {
        self.s.turn().writer = self.writer.take();
        self.s.turned.notify_one();
    }
}

impl Tx {
    pub fn get(&self, table: u8, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let k = row_key(table, key);
        match self.batch.get(&k) {
            Some(v) => Ok(v.as_ref().map(|v| v.to_vec())),
            None => self.s.get(&k),
        }
    }

    pub fn put(&mut self, table: u8, key: &[u8], value: &[u8]) {
        self.batch.insert(row_key(table, key), Some(value.into()));
    }

    pub fn remove(&mut self, table: u8, key: &[u8]) {
        self.batch.insert(row_key(table, key), None);
    }

    /// The changes on disk, then seen; or an error, and the store takes no other commit.
    pub fn commit(mut self) -> Result<()> {
        let batch = std::mem::take(&mut self.batch);
        let w = self.writer.as_mut().expect("held until dropped");
        self.s.ready(w)?;
        if batch.is_empty() {
            return Ok(());
        }
        let done = self.s.append(w, &batch);
        done.inspect_err(|e| self.s.end(format!("a write failed: {e}")))?;
        self.s.state.write().unwrap().apply(batch);
        Ok(())
    }
}

impl Shared {
    fn turn(&self) -> MutexGuard<'_, Turn> {
        self.turn.lock().unwrap()
    }

    fn end(&self, why: String) {
        self.turn().ended.get_or_insert(why);
        self.turned.notify_all();
        self.wake.notify_all();
    }

    fn get(&self, k: &[u8]) -> Result<Option<Vec<u8>>> {
        let runs = {
            let s = self.state.read().unwrap();
            if let Some(v) = s.layers().find_map(|l| l.get(k)) {
                return Ok(v.as_ref().map(|v| v.to_vec()));
            }
            s.runs.clone()
        };
        for r in runs.iter().rev() {
            if let Some(v) = r.get(k)? {
                return Ok(v);
            }
        }
        Ok(None)
    }

    /// A log with room, in a store that is whole: where the writer's is full and the next one is
    /// ready, that one. Without one the writer's grows on, to twice its size; then the commit
    /// waits for the thread.
    fn ready(&self, w: &mut Writer) -> Result<()> {
        let mut t = self.turn();
        loop {
            t.whole()?;
            let (bytes, layers) = {
                let s = self.state.read().unwrap();
                (s.bytes, s.frozen.len())
            };
            let full = |n| {
                w.log.at >= n as u64 * self.opts.log
                    || bytes >= n * self.opts.mem
                    || layers >= n * LAYERS
            };
            // (an empty log has nothing to write out, whatever the options say)
            if w.log.at == 0 || !full(1) {
                return Ok(());
            }
            if let Some(next) = t.next.take() {
                let old = std::mem::replace(&mut w.log, next);
                self.state.write().unwrap().seal(old.id, w.seq);
                self.wake.notify_one();
                return Ok(());
            }
            if !full(2) {
                return Ok(());
            }
            t.hurry = true;
            self.wake.notify_one();
            t = self.turned.wait(t).unwrap();
        }
    }

    /// The commit's frame at the end of the log, and on disk.
    fn append(&self, w: &mut Writer, batch: &Layer) -> Result<()> {
        let (at, log) = (w.log.at, &mut w.log);
        let place = frame::At {
            generation: log.generation,
            start: at,
            seq: w.seq,
        };
        w.buf.clear();
        frame::encode(&mut w.buf, place, batch)?;
        let end = at + w.buf.len() as u64;
        if end > log.len {
            let more = (end as usize).clamp(GROW.0, GROW.1);
            w.buf.resize(w.buf.len() + more, 0);
            log.len = end + more as u64;
        }
        log.file.write_all_at(&w.buf, at)?;
        self.opts.syncs.file(&log.file)?;
        log.at = end;
        w.seq += 1;
        // (a checkpoint's megabytes are not kept)
        if w.buf.capacity() > GROW.1 {
            w.buf = vec![];
        }
        Ok(())
    }
}

/// The thread that writes sealed logs out and merges files: the only one that changes the manifest.
struct Back {
    s: Arc<Shared>,
    m: Manifest,
    /// When the next chunk is to be written.
    due: Instant,
}

/// A panic in the thread ends the store as a failed write does: a commit that waits for it would
/// wait for ever.
impl Drop for Back {
    fn drop(&mut self) {
        self.s.end("its thread is gone".into());
    }
}

/// The files to merge into one, given each one's length, oldest first: from this one to the
/// newest. That is the oldest file of all, once the ones after it hold as much (so rows replaced
/// take little more than those that are not; rows removed keep their room until then, for a
/// removal is small); or another, once they hold three times as much, so that files of a size are
/// merged by fours. Files under `small` count as of that size.
///
/// Where there is none to merge, each file but the oldest is over a third of all that are newer:
/// so their number grows as the logarithm of what they hold, whatever the sizes.
fn pick(len: &[u64], small: u64) -> Option<usize> {
    let size = |i: usize| len[i].max(small);
    (0..len.len().saturating_sub(1)).find(|&i| {
        let newer: u64 = (i + 1..len.len()).map(size).sum();
        newer >= size(i) * if i == 0 { 1 } else { 3 }
    })
}

impl Back {
    fn work(mut self) {
        if let Err(e) = self.run() {
            // (or the store was closed under it, and has its reason)
            self.s.end(format!("its files are not written: {e}"));
        }
    }

    /// Writes out and merges what there is to, until the store ends.
    fn run(&mut self) -> Result<()> {
        loop {
            let s = self.s.clone();
            {
                let mut t = s.turn();
                while s.state.read().unwrap().sealed.is_none() && self.pick().is_none() {
                    t.whole()?;
                    t = s.wake.wait(t).unwrap();
                }
                t.whole()?;
            }
            self.flush()?;
            if let Some(from) = self.pick() {
                self.merge(from)?;
            }
        }
    }

    fn pick(&self) -> Option<usize> {
        let len: Vec<_> = self.m.runs.iter().map(|r| r.1).collect();
        pick(&len, self.s.opts.small())
    }

    fn writer<'a>(&mut self, s: &'a Shared) -> Result<run::Writer<'a>> {
        self.m.next_file += 1;
        run::Writer::new(&s.opts, &s.dir, self.m.next_file - 1)
    }

    /// Waits, a chunk of `bytes` written, until the next one is due (`Options::rate`): not at all for a
    /// commit that waits for the thread, and an error once the store has ended. Time a chunk
    /// was late is not made up for, so a merge that waited for a flush does not flood the disk.
    fn pace(&mut self, bytes: usize) -> Result<()> {
        let now = clock::now;
        self.due = self.due.max(now()) + self.s.opts.pause(bytes);
        let mut t = self.s.turn();
        loop {
            t.whole()?;
            let left = self.due.saturating_duration_since(now());
            if t.hurry || left.is_zero() {
                return Ok(());
            }
            t = self.s.wake.wait_timeout(t, left).unwrap().0;
        }
    }

    /// The sealed log's rows into a sorted file, if there is one, and its file the next log.
    fn flush(&mut self) -> Result<()> {
        let s = self.s.clone();
        let Some(sealed) = s.state.read().unwrap().sealed.clone() else {
            return Ok(());
        };
        let mut out = self.writer(&s)?;
        let all = (Bound::Unbounded, Bound::Unbounded);
        let layers = sealed.layers.iter().rev();
        let sources = layers.map(|l| Source::layer(l, all, false)).collect();
        scan::walk(sources, all, false, |k, v| {
            match out.push(k, v)? {
                0 => {}
                n => self.pace(n)?,
            }
            Ok(true)
        })?;
        let run = out.finish()?;
        self.m.runs.extend(run.iter().map(|r| (r.id, r.len)));
        self.m.first_seq = sealed.next_seq;
        // (`new_generation`: a frame of the file's last use is none of its next)
        let generation = generation()?;
        self.m.logs = [self.m.logs[1], (sealed.log, generation)];
        self.m.write(&s.dir, &s.opts.syncs)?;
        {
            let mut st = s.state.write().unwrap();
            Arc::make_mut(&mut st.runs).extend(run.map(Arc::new));
            st.sealed = None;
        }
        // (only now that no manifest names its last use: `sync_name_before_reuse`)
        let mut open = OpenOptions::new();
        let file = open.write(true).open(log_path(&s.dir, sealed.log))?;
        let next = Log {
            id: sealed.log,
            len: file.metadata()?.len(),
            file,
            generation,
            at: 0,
        };
        {
            let mut t = s.turn();
            (t.next, t.hurry) = (Some(next), false);
        }
        s.turned.notify_all();
        Ok(())
    }

    /// The files from `from` on, one. The logs sealed meanwhile are written out beside it, until
    /// there are `FILES`; then a commit that finds the log twice full waits for the merge's end,
    /// and it goes at full speed. (It needs room for all it writes: a full disk ends the store.)
    fn merge(&mut self, from: usize) -> Result<()> {
        let s = self.s.clone();
        let old = s.state.read().unwrap().runs[from..].to_vec();
        let to = from + old.len();
        let mut out = self.writer(&s)?;
        let all = (Bound::Unbounded, Bound::Unbounded);
        let sources = old.iter().rev().map(|r| Source::run(r, all, false));
        scan::walk(sources.collect::<Result<_>>()?, all, false, |k, v| {
            // (`keep_removals`: one has nothing left to hide in the oldest file alone)
            if v.is_none() && from == 0 {
                return Ok(true);
            }
            let n = out.push(k, v)?;
            if n > 0 {
                if self.m.runs.len() < FILES {
                    self.flush()?;
                }
                self.pace(n)?;
            }
            Ok(true)
        })?;
        let run = out.finish()?;
        let named = run.as_ref().map(|r| (r.id, r.len));
        self.m.runs.splice(from..to, named);
        self.m.write(&s.dir, &s.opts.syncs)?;
        let mut st = s.state.write().unwrap();
        Arc::make_mut(&mut st.runs).splice(from..to, run.map(Arc::new));
        // (only now that no manifest names them: `sync_name_before_remove`)
        old.iter().for_each(|r| r.dead.store(true, SeqCst));
        Ok(())
    }
}
