//! The node's own ordered store (docs/proposals/dependency-rewrites.md, brief 1): tables of rows
//! by key, changed in whole commits.
//!
//! - **A commit** is one frame appended to a log in place, one write and one `fdatasync`
//!   (`Tx::commit`), then put in a sorted table in RAM (`State`). Its rows are seen by no reader
//!   before they are on disk.
//! - **The table in RAM** is layers. A commit goes into the newest (`active`) in place; one of
//!   many rows, or one made while a reader holds that layer, freezes it and starts another. So a
//!   reader never holds up the writer, and sees no part of a later commit.
//! - **Full, the log is sealed** and the next one, ready, takes the commits. A thread writes the
//!   sealed log's rows to a sorted file (`run`), names it in the manifest, and the log's file is
//!   the next one again, with a new generation. It merges the files as they add up (`pick`).
//! - **A failed write is final** (`Shared::fail`): every commit after it is refused, and the node
//!   restarts.
#![forbid(unsafe_code)]

mod bytes;
mod frame;
mod manifest;
mod run;
mod scan;

use bytes::R;
use manifest::Manifest;
use parking_lot::{Condvar, Mutex, RwLock};
use run::Run;
use scan::Source;
use std::collections::BTreeMap;
use std::fs::File;
use std::io::{Error, ErrorKind, Result};
use std::ops::Bound;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

/// Rows by key, None: a removal, which hides the key's row in what is older.
type Layer = BTreeMap<Box<[u8]>, Option<Box<[u8]>>>;

/// What a row takes in a layer beside its bytes: two boxes, their allocations' rounding and the
/// tree's slack.
const ROW: usize = 64;
/// A commit of so many rows is a layer of its own.
const OWN_LAYER: usize = 512;
/// So many layers seal the log, however little they hold.
const LAYERS: usize = 16;
/// A log grows by zeros written ahead, at least and at most so many at a time: a commit within
/// what is there changes no metadata of the file, and its `fdatasync` writes none.
const GROW: (usize, usize) = (64 << 10, 4 << 20);

#[derive(Clone, Debug)]
pub struct Options {
    /// Rows in RAM at which the log is sealed.
    pub mem: usize,
    /// Bytes at which a log is sealed.
    pub log: u64,
    /// Bytes a second a sorted file is written at, unless a commit waits for it.
    pub rate: u64,
    /// The fault a test injects, and what the store did.
    pub disk: Disk,
}

impl Default for Options {
    fn default() -> Options {
        Options {
            mem: 8 << 20,
            log: 32 << 20,
            rate: 64 << 20,
            disk: Disk::default(),
        }
    }
}

/// Every write and sync of the store's files: a sync fails while `fail` is set, as a disk's
/// would (tests), and each is counted.
#[derive(Clone, Debug, Default)]
pub struct Disk {
    pub fail: Arc<AtomicBool>,
    pub syncs: Arc<AtomicU64>,
    pub written: Arc<AtomicU64>,
}

impl Disk {
    fn write(&self, f: &File, b: &[u8], at: u64) -> Result<()> {
        self.written.fetch_add(b.len() as u64, Ordering::Relaxed);
        f.write_all_at(b, at)
    }

    fn sync(&self, f: &File) -> Result<()> {
        self.synced()?;
        f.sync_data()
    }

    fn sync_dir(&self, dir: &Path) -> Result<()> {
        self.synced()?;
        File::open(dir)?.sync_all()
    }

    fn synced(&self) -> Result<()> {
        self.syncs.fetch_add(1, Ordering::Relaxed);
        match self.fail.load(Ordering::Acquire) {
            true => Err(Error::from_raw_os_error(5)), // EIO
            false => Ok(()),
        }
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

fn cost(k: &[u8], v: &Option<Box<[u8]>>) -> usize {
    k.len() + v.as_ref().map_or(0, |v| v.len()) + ROW
}

impl State {
    fn apply(&mut self, batch: Layer) {
        let own = batch.len() >= OWN_LAYER;
        if (own || Arc::get_mut(&mut self.active).is_none()) && !self.active.is_empty() {
            self.frozen.push(std::mem::take(&mut self.active));
        }
        if own {
            self.bytes += batch.iter().map(|(k, v)| cost(k, v)).sum::<usize>();
            return self.frozen.push(Arc::new(batch));
        }
        // (an empty layer a reader holds is as good as none)
        if Arc::get_mut(&mut self.active).is_none() {
            self.active = Default::default();
        }
        let active = Arc::get_mut(&mut self.active).expect("no reader holds it");
        for (k, v) in batch {
            self.bytes += cost(&k, &v);
            let n = k.len();
            if let Some(old) = active.insert(k, v) {
                self.bytes -= n + old.map_or(0, |v| v.len()) + ROW;
            }
        }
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

#[derive(Default)]
struct Turn {
    /// The writer, unless a `Tx` has it.
    writer: Option<Writer>,
    /// The log to take once the writer's is full.
    next: Option<Log>,
}

struct Shared {
    dir: PathBuf,
    opts: Options,
    state: RwLock<State>,
    turn: Mutex<Turn>,
    turned: Condvar,
    /// A commit waits for the sealed log to be written out.
    hurry: AtomicBool,
    stop: Mutex<bool>,
    wake: Condvar,
    failed: Mutex<Option<String>>,
    _lock: File,
}

/// The store, open. One process and one handle have it (`LOCK`).
pub struct Db {
    s: Arc<Shared>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Drop for Db {
    fn drop(&mut self) {
        *self.s.stop.lock() = true;
        self.s.wake.notify_all();
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

fn log_path(dir: &Path, id: u64) -> PathBuf {
    dir.join(format!("log-{id:016}"))
}

fn damaged(what: String) -> Error {
    Error::new(ErrorKind::InvalidData, what)
}

fn generation() -> Result<u64> {
    let mut b = [0; 8];
    rustix::rand::getrandom(&mut b, rustix::rand::GetRandomFlags::empty())?;
    Ok(u64::from_le_bytes(b))
}

/// What a log holds at an open.
struct Replayed {
    at: u64,
    seq: u64,
}

/// The commits of the log at `path` from number `seq` on, each given to `f`; it ends at the
/// first that is not whole. That one is a crash's, never answered for, if nothing is after it:
/// a commit is written once the one before it is on disk. Anything after it says it was: damage.
fn replay(
    path: &Path,
    file: &File,
    generation: u64,
    mut seq: u64,
    mut f: impl FnMut(Layer),
) -> Result<Replayed> {
    // (a commit whose process was killed before its sync is only in the page cache: on disk
    // before anything is answered by it. And read from disk, not from pages a failed sync left
    // in the cache, as the segment log's)
    leader0_storage::log::drop_cached(path)?;
    let mut b = vec![];
    std::io::Read::read_to_end(&mut &*file, &mut b)?;
    let mut at = 0;
    while let Some((n, rows, len)) = frame::decode(&b[at..], generation, at as u64) {
        if n != seq {
            let e = format!("{}: commit {n} where {seq} belongs", path.display());
            return Err(damaged(e));
        }
        let (mut r, mut layer) = (R(rows), Layer::new());
        while !r.0.is_empty() {
            let (k, v) = frame::next_row(&mut r)
                .ok_or_else(|| damaged(format!("{}: commit {n}'s rows", path.display())))?;
            layer.insert(k.into(), v.map(Into::into));
        }
        f(layer);
        seq += 1;
        at += len;
    }
    for later in (at + 8..b.len()).step_by(8) {
        if frame::header(&b[later..], generation, later as u64).is_some() {
            return Err(damaged(format!(
                "{}: the commit at {at} is damaged, and one at {later} follows it",
                path.display()
            )));
        }
    }
    Ok(Replayed { at: at as u64, seq })
}

impl Db {
    pub fn open(dir: &Path, opts: Options) -> Result<Db> {
        std::fs::create_dir_all(dir)?;
        let lock = File::create(dir.join("LOCK"))?;
        lock.try_lock()
            .map_err(|e| Error::other(format!("{}: in use: {e}", dir.display())))?;
        // (a manifest renamed but not yet synced, and the store's own name)
        opts.disk.sync_dir(dir)?;
        opts.disk.sync_dir(dir.parent().unwrap_or(dir))?;
        let m = match std::fs::read(dir.join(manifest::NAME)) {
            Ok(b) => Manifest::decode(&b)
                .ok_or_else(|| damaged(format!("{}: its manifest", dir.display())))?,
            Err(e) if e.kind() == ErrorKind::NotFound => Db::create(dir, &opts.disk)?,
            Err(e) => return Err(e),
        };
        Db::sweep(dir, &m)?;
        let runs = (m.runs.iter())
            .map(|&(id, len)| Run::open(dir, id, len).map(Arc::new))
            .collect::<Result<Vec<_>>>()?;
        let mut state = State {
            runs: Arc::new(runs),
            ..Default::default()
        };
        let (mut logs, mut seq) = (vec![], m.first_seq);
        for &(id, generation) in &m.logs {
            let path = log_path(dir, id);
            let file = File::options().read(true).write(true).open(&path)?;
            let mut rows = State::default();
            let r = replay(&path, &file, generation, seq, |l| rows.apply(l))?;
            // (the first log full, the second begun: the first's rows are to be written out)
            if r.seq > seq && !logs.is_empty() {
                let mut layers = std::mem::take(&mut state.frozen);
                layers.push(std::mem::take(&mut state.active));
                state.bytes = 0;
                state.sealed = Some(Sealed {
                    layers,
                    log: m.logs[0].0,
                    next_seq: seq,
                });
            }
            if r.seq > seq {
                state.frozen = rows.frozen;
                state.active = rows.active;
                state.bytes = rows.bytes;
            }
            seq = r.seq;
            logs.push(Log {
                id,
                len: file.metadata()?.len(),
                file,
                generation,
                at: r.at,
            });
        }
        let [first, second] = <[Log; 2]>::try_from(logs)
            .map_err(|_| damaged(format!("{}: not two logs", dir.display())))?;
        let (log, next) = match state.sealed {
            Some(_) => (second, None),
            None => (first, Some(second)),
        };
        let writer = Some(Writer {
            log,
            seq,
            buf: vec![],
        });
        let s = Arc::new(Shared {
            dir: dir.to_path_buf(),
            opts,
            state: RwLock::new(state),
            turn: Mutex::new(Turn { writer, next }),
            turned: Condvar::new(),
            hurry: AtomicBool::new(false),
            stop: Mutex::new(false),
            wake: Condvar::new(),
            failed: Mutex::new(None),
            _lock: lock,
        });
        let back = Back { s: s.clone(), m };
        let thread = std::thread::Builder::new()
            .name("leader0-db".into())
            .spawn(move || back.work())?;
        Ok(Db {
            s,
            thread: Some(thread),
        })
    }

    /// A store of nothing: two empty logs, then the manifest that names them. Files that hold
    /// something without a manifest are a store that lost it.
    fn create(dir: &Path, disk: &Disk) -> Result<Manifest> {
        for e in std::fs::read_dir(dir)? {
            let e = e?;
            let name = e.file_name();
            let name = name.to_string_lossy();
            let ours = name.starts_with("log-") || name.starts_with("run-");
            if ours && e.metadata()?.len() > 0 {
                let e = format!("{}: it holds {name} and no manifest", dir.display());
                return Err(damaged(e));
            }
        }
        let logs = vec![(0, generation()?), (1, generation()?)];
        for (id, _) in &logs {
            File::create(log_path(dir, *id))?;
        }
        disk.sync_dir(dir)?;
        let m = Manifest {
            next_file: 2,
            logs,
            ..Default::default()
        };
        m.write(dir, disk)?;
        Ok(m)
    }

    /// Removes the files no manifest names: a crash's.
    fn sweep(dir: &Path, m: &Manifest) -> Result<()> {
        let logs = m.logs.iter().map(|l| log_path(dir, l.0));
        let runs = m.runs.iter().map(|r| run::path(dir, r.0));
        let named: Vec<_> = logs.chain(runs).collect();
        for e in std::fs::read_dir(dir)? {
            let e = e?;
            let name = e.file_name();
            let name = name.to_string_lossy();
            let ours = name.starts_with("log-") || name.starts_with("run-");
            if ours && !named.contains(&e.path()) {
                std::fs::remove_file(e.path())?;
            }
        }
        Ok(())
    }

    /// Begins a commit once the one before it is done.
    pub fn write(&self) -> Result<Tx> {
        let mut t = self.s.turn.lock();
        loop {
            self.s.whole()?;
            if let Some(w) = t.writer.take() {
                return Ok(Tx {
                    s: self.s.clone(),
                    writer: Some(w),
                    batch: Layer::new(),
                });
            }
            self.s.turned.wait(&mut t);
        }
    }

    pub fn get(&self, table: u8, key: &[u8]) -> Result<Option<Vec<u8>>> {
        self.s.get(&row_key(table, key))
    }

    /// The store as it is now, whatever is committed after.
    pub fn snapshot(&self) -> Snapshot {
        Snapshot(self.s.state.read().clone())
    }

    /// The sorted files, and the bytes of rows in RAM (measurements).
    pub fn shape(&self) -> (Vec<u64>, usize) {
        let s = self.s.state.read();
        (s.runs.iter().map(|r| r.len).collect(), s.bytes)
    }
}

fn row_key(table: u8, key: &[u8]) -> Box<[u8]> {
    let mut k = Vec::with_capacity(key.len() + 1);
    k.push(table);
    k.extend_from_slice(key);
    k.into()
}

pub struct Snapshot(State);

impl Snapshot {
    /// Visits the rows of `table` within `range`, in order (`rev`: backwards), until `f` says
    /// stop (false).
    pub fn scan(
        &self,
        table: u8,
        (lo, hi): scan::Range<'_>,
        rev: bool,
        mut f: impl FnMut(&[u8], &[u8]) -> Result<bool>,
    ) -> Result<()> {
        // (the table's own keys alone: from its number's to the next one's)
        let (first, next) = ([table], [table + 1]);
        let (a, b);
        let lo = match lo {
            Bound::Unbounded => Bound::Included(&first[..]),
            Bound::Included(k) => {
                a = row_key(table, k);
                Bound::Included(&a[..])
            }
            Bound::Excluded(k) => {
                a = row_key(table, k);
                Bound::Excluded(&a[..])
            }
        };
        let hi = match hi {
            Bound::Unbounded => Bound::Excluded(&next[..]),
            Bound::Included(k) => {
                b = row_key(table, k);
                Bound::Included(&b[..])
            }
            Bound::Excluded(k) => {
                b = row_key(table, k);
                Bound::Excluded(&b[..])
            }
        };
        let layers = self.0.layers().filter(|l| !l.is_empty());
        let mut sources: Vec<_> = layers.map(|l| Source::layer(l, (lo, hi), rev)).collect();
        for r in self.0.runs.iter().rev() {
            sources.push(Source::run(r, (lo, hi), rev)?);
        }
        scan::walk(sources, (lo, hi), rev, |k, v| {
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
        self.s.turn.lock().writer = self.writer.take();
        // (all: a `Tx` that waits for a log, `ready`, waits on the same)
        self.s.turned.notify_all();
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
        if batch.is_empty() {
            return Ok(());
        }
        let s = self.s.clone();
        let w = self.writer.as_mut().expect("held until dropped");
        s.ready(w)
            .and_then(|()| s.append(w, &batch))
            .inspect_err(|e| s.fail(e))?;
        s.state.write().apply(batch);
        Ok(())
    }
}

impl Shared {
    fn whole(&self) -> Result<()> {
        match &*self.failed.lock() {
            None => Ok(()),
            Some(why) => Err(Error::other(format!("an earlier write failed: {why}"))),
        }
    }

    fn fail(&self, e: &Error) {
        self.failed.lock().get_or_insert_with(|| e.to_string());
        // (under the lock a waiting commit looks at `failed` by: no wakeup is lost)
        let _t = self.turn.lock();
        self.turned.notify_all();
    }

    fn get(&self, k: &[u8]) -> Result<Option<Vec<u8>>> {
        let runs = {
            let s = self.state.read();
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

    /// A log with room: where the writer's is full and the next one is ready, that one. Without
    /// one the writer's grows on, to twice its size; then the commit waits for the thread.
    fn ready(&self, w: &mut Writer) -> Result<()> {
        let (bytes, layers) = {
            let s = self.state.read();
            (s.bytes, s.frozen.len())
        };
        let over = |n: u64| w.log.at >= n * self.opts.log || bytes >= n as usize * self.opts.mem;
        if !over(1) && layers < LAYERS {
            return Ok(());
        }
        let mut t = self.turn.lock();
        while t.next.is_none() {
            self.whole()?;
            if !over(2) {
                return Ok(());
            }
            self.hurry.store(true, Ordering::Release);
            self.turned.wait(&mut t);
        }
        self.hurry.store(false, Ordering::Release);
        let old = std::mem::replace(&mut w.log, t.next.take().expect("looked"));
        drop(t);
        let mut s = self.state.write();
        let mut layers = std::mem::take(&mut s.frozen);
        layers.push(std::mem::take(&mut s.active));
        s.bytes = 0;
        s.sealed = Some(Sealed {
            layers,
            log: old.id,
            next_seq: w.seq,
        });
        drop(s);
        let _stop = self.stop.lock();
        self.wake.notify_all();
        Ok(())
    }

    /// The commit's frame at the end of the log, and on disk.
    fn append(&self, w: &mut Writer, batch: &Layer) -> Result<()> {
        w.buf.clear();
        frame::begin(&mut w.buf);
        for (k, v) in batch {
            frame::row(&mut w.buf, k, v.as_deref());
        }
        let (at, log) = (w.log.at, &mut w.log);
        let place = frame::At {
            generation: log.generation,
            start: at,
            seq: w.seq,
        };
        if !frame::end(&mut w.buf, place) {
            return Err(Error::other("a commit over its largest size"));
        }
        let end = at + w.buf.len() as u64;
        if end > log.len {
            let more = (end as usize).clamp(GROW.0, GROW.1);
            w.buf.resize(w.buf.len() + more, 0);
            log.len = end + more as u64;
        }
        self.opts.disk.write(&log.file, &w.buf, at)?;
        self.opts.disk.sync(&log.file)?;
        log.at = end;
        w.seq += 1;
        // (a checkpoint's megabytes are not kept)
        if w.buf.capacity() > GROW.1 {
            w.buf = vec![];
        }
        Ok(())
    }
}

/// The thread that writes sealed logs out and merges files: the only one that changes the
/// manifest.
struct Back {
    s: Arc<Shared>,
    m: Manifest,
}

/// Which files to merge: from this one to the newest. All of them once the others add up to the
/// oldest (removed and replaced rows take at most as much again as the live ones); else the
/// newest four once they are of a size, so that a row is written once for each four times the
/// store grows.
fn pick(len: &[u64]) -> Option<usize> {
    let newer: u64 = len.iter().skip(1).sum();
    if len.len() > 1 && newer >= len[0] {
        return Some(0);
    }
    let class = |n: u64| n.max(64 << 10).ilog(4);
    // (from the oldest: a merge takes the newer, smaller ones along)
    (0..len.len().saturating_sub(3)).find(|&i| class(len[i]) == class(len[i + 3]))
}

impl Back {
    fn work(mut self) {
        loop {
            {
                let mut stop = self.s.stop.lock();
                while !*stop && !self.due() {
                    self.s.wake.wait(&mut stop);
                }
                if *stop {
                    return;
                }
            }
            if let Err(e) = self.step() {
                if e.kind() != ErrorKind::Interrupted {
                    self.s.fail(&e);
                }
                return;
            }
        }
    }

    fn lens(&self) -> Vec<u64> {
        self.m.runs.iter().map(|r| r.1).collect()
    }

    fn due(&self) -> bool {
        self.s.state.read().sealed.is_some() || pick(&self.lens()).is_some()
    }

    fn step(&mut self) -> Result<()> {
        self.flush()?;
        match pick(&self.lens()) {
            Some(from) => self.merge(from),
            None => Ok(()),
        }
    }

    fn file(&mut self) -> u64 {
        self.m.next_file += 1;
        self.m.next_file - 1
    }

    /// The sealed log's rows into a sorted file, if there is one, and its file the next log.
    fn flush(&mut self) -> Result<()> {
        let Some(sealed) = self.s.state.read().sealed.clone() else {
            return Ok(());
        };
        let s = self.s.clone();
        let mut out = run::Writer::new(&s.opts.disk, &s.dir, self.file())?;
        let all = (Bound::Unbounded, Bound::Unbounded);
        let layers = sealed.layers.iter().rev().filter(|l| !l.is_empty());
        let sources = layers.map(|l| Source::layer(l, all, false)).collect();
        scan::walk(sources, all, false, |k, v| {
            if out.push(k, v)? {
                s.pace(&out)?;
            }
            Ok(true)
        })?;
        let run = out.finish()?;
        self.m.runs.extend(run.as_ref().map(|r| (r.id, r.len)));
        self.m.first_seq = sealed.next_seq;
        let generation = generation()?;
        self.m.logs.retain(|l| l.0 != sealed.log);
        self.m.logs.push((sealed.log, generation));
        self.m.write(&s.dir, &s.opts.disk)?;
        {
            let mut st = s.state.write();
            Arc::make_mut(&mut st.runs).extend(run.map(Arc::new));
            st.sealed = None;
        }
        // (only now that no manifest names its last use)
        let file = File::options()
            .read(true)
            .write(true)
            .open(log_path(&s.dir, sealed.log))?;
        let next = Log {
            id: sealed.log,
            len: file.metadata()?.len(),
            file,
            generation,
            at: 0,
        };
        s.turn.lock().next = Some(next);
        s.turned.notify_all();
        Ok(())
    }

    /// The files from `from` on, one.
    fn merge(&mut self, from: usize) -> Result<()> {
        let s = self.s.clone();
        let old = s.state.read().runs[from..].to_vec();
        let mut out = run::Writer::new(&s.opts.disk, &s.dir, self.file())?;
        let all = (Bound::Unbounded, Bound::Unbounded);
        let sources = (old.iter().rev())
            .map(|r| Source::run(r, all, false))
            .collect::<Result<_>>()?;
        scan::walk(sources, all, false, |k, v| {
            // (a removal has nothing left to hide in the oldest file)
            if (v.is_some() || from > 0) && out.push(k, v)? {
                // (a log sealed meanwhile does not wait for the merge)
                self.flush()?;
                s.pace(&out)?;
            }
            Ok(true)
        })?;
        let run = out.finish()?;
        let to = from + old.len();
        let named = run.as_ref().map(|r| (r.id, r.len));
        self.m.runs.splice(from..to, named);
        self.m.write(&s.dir, &s.opts.disk)?;
        let mut st = s.state.write();
        Arc::make_mut(&mut st.runs).splice(from..to, run.map(Arc::new));
        for r in &old {
            r.dead.store(true, Ordering::Release);
        }
        Ok(())
    }
}

impl Shared {
    /// Waits until the file is no further than its rate has it, unless a commit waits for the
    /// thread; an error once the store closes.
    fn pace(&self, out: &run::Writer<'_>) -> Result<()> {
        let mut stop = self.stop.lock();
        loop {
            if *stop {
                return Err(ErrorKind::Interrupted.into());
            }
            let ahead = out.ahead(self.opts.rate);
            if ahead < Duration::from_millis(1) || self.hurry.load(Ordering::Acquire) {
                return Ok(());
            }
            self.wake.wait_for(&mut stop, ahead);
        }
    }
}
