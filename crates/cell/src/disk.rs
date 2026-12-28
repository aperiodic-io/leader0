//! What a power loss leaves of a directory. The file calls of this process are seen as they are
//! made (this test binary's own `write`, `rename`, `fdatasync` and the rest, which std's and
//! rustix's calls link to), done on the real files, and noted. From the notes comes the directory
//! as any moment's power loss may leave it.
//!
//! What is kept is what POSIX says, on a disk that loses its cache with the power: of a file, what
//! was synced, and of each later write all, none or any of its sectors, the file as long as it made
//! it or not, zeros where a sector is not; of a directory, the changes made before its last sync, and of the later
//! ones any (`Order::Any`), or the first few, each directory by itself (`Order::Each`), or all
//! directories' in the one order they were made in, as the journal of ext4 or XFS has them
//! (`Order::One`). A call not seen
//! here is found by `Recorder::differs`: the notes and the real files are then not the same.
#![allow(unsafe_code)]
use rand::Rng;
use rand::rngs::StdRng;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ffi::{CStr, OsStr, c_char, c_int, c_void};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, MutexGuard};
use std::time::Duration;

const SECTOR: usize = 512;
type Id = u64;
/// A file, by its file system and its number there: tests of one process may be on two.
type Ino = (u64, u64);
type Name = (Id, String);

#[derive(Clone, Debug)]
pub enum Op {
    /// And whether it is a directory.
    Add(Name, Id, bool),
    Remove(Name),
    /// Of this very file or directory: not of another that had the name before it.
    Rename(Name, Name, Id),
    Write(Id, usize, Vec<u8>),
    Len(Id, usize),
    Sync(Id),
    SyncDir(Id),
}

impl Op {
    /// The directories it changes.
    fn dirs(&self) -> Vec<Id> {
        match self {
            Op::Add(n, ..) | Op::Remove(n) => vec![n.0],
            Op::Rename(a, b, _) => vec![a.0, b.0],
            _ => vec![],
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Order {
    Any,
    Each,
    One,
}

/// The names in each directory, by its id; the root is 0.
type Tree = HashMap<Id, BTreeMap<String, Id>>;
/// A directory's files by their paths (`None`: a directory).
pub type Image = BTreeMap<PathBuf, Option<Vec<u8>>>;

fn change(t: &mut Tree, op: &Op) {
    match op {
        Op::Add((d, n), id, _) => _ = t.entry(*d).or_default().insert(n.clone(), *id),
        Op::Remove((d, n)) => _ = t.entry(*d).or_default().remove(n),
        Op::Rename((a, x), (b, y), id) => {
            let from = t.entry(*a).or_default();
            if from.get(x) == Some(id) {
                from.remove(x);
            }
            t.entry(*b).or_default().insert(y.clone(), *id);
        }
        _ => {}
    }
}

fn put(f: &mut Vec<u8>, op: &Op) {
    match op {
        Op::Write(_, at, b) => {
            f.resize(f.len().max(at + b.len()), 0);
            f[*at..at + b.len()].copy_from_slice(b);
        }
        Op::Len(_, n) => f.resize(*n, 0),
        _ => {}
    }
}

#[derive(Clone, Default)]
struct File {
    synced: Vec<u8>,
    later: Vec<Op>,
    /// What a sync that failed was to keep. The system may count it as written: it is still read,
    /// and no later sync takes it to the disk.
    dead: Vec<Op>,
    /// The file as it is read, once a sync failed.
    read: Option<Vec<u8>>,
}

impl File {
    fn whole(&self) -> Vec<u8> {
        self.read.clone().unwrap_or_else(|| {
            let mut b = self.synced.clone();
            self.later.iter().for_each(|op| put(&mut b, op));
            b
        })
    }
}

#[derive(Clone, Default)]
pub struct Disk {
    synced: Tree,
    now: Tree,
    /// Changes of names no sync of their directory covered, and whether a later one was synced.
    later: Vec<(Op, bool)>,
    files: HashMap<Id, File>,
    dirs: BTreeSet<Id>,
}

impl Disk {
    /// The changes of `later` that come with those that `want` says.
    fn with(&self, order: Order, want: impl Fn(usize) -> bool) -> Vec<bool> {
        let (mut take, mut dirs, mut any) = (vec![false; self.later.len()], BTreeSet::new(), false);
        for i in (0..self.later.len()).rev() {
            let of = self.later[i].0.dirs();
            let before = match order {
                Order::Any => false,
                Order::Each => of.iter().any(|d| dirs.contains(d)),
                Order::One => any || self.later[i].1,
            };
            if want(i) || before {
                take[i] = true;
                any = true;
                dirs.extend(of);
            }
        }
        take
    }

    pub fn apply(&mut self, op: &Op) {
        match op {
            Op::Write(id, ..) | Op::Len(id, _) => {
                let f = self.files.entry(*id).or_default();
                f.read.iter_mut().for_each(|b| put(b, op));
                f.later.push(op.clone());
            }
            Op::Sync(id) => {
                let f = self.files.entry(*id).or_default();
                f.dead.clear();
                for op in std::mem::take(&mut f.later) {
                    put(&mut f.synced, &op);
                }
            }
            Op::SyncDir(d) => {
                let take = self.with(Order::Each, |i| self.later[i].0.dirs().contains(d));
                let last = take.iter().rposition(|&t| t).unwrap_or(0);
                let later = std::mem::take(&mut self.later);
                for (i, (op, one)) in later.into_iter().enumerate() {
                    match take[i] {
                        true => change(&mut self.synced, &op),
                        false => self.later.push((op, one || i < last)),
                    }
                }
            }
            _ => {
                if let Op::Add(_, id, true) = op {
                    self.dirs.insert(*id);
                }
                change(&mut self.now, op);
                self.later.push((op.clone(), false));
            }
        }
    }

    /// A sync of file `id` failed.
    fn fail(&mut self, id: Id) {
        let f = self.files.entry(id).or_default();
        f.read = Some(f.whole());
        f.dead.append(&mut f.later);
    }

    fn image(&self, t: &Tree, mut file: impl FnMut(&File) -> Vec<u8>) -> Image {
        let (mut out, mut todo) = (Image::new(), vec![(PathBuf::new(), 0)]);
        while let Some((at, d)) = todo.pop() {
            for (n, id) in t.get(&d).into_iter().flatten() {
                let p = at.join(n);
                if self.dirs.contains(id) {
                    out.insert(p.clone(), None);
                    todo.push((p, *id));
                } else {
                    let f = self.files.get(id).cloned().unwrap_or_default();
                    out.insert(p, Some(file(&f)));
                }
            }
        }
        out
    }

    /// All that was done, as a process that starts now sees it.
    pub fn whole(&self) -> Image {
        self.image(&self.now, File::whole)
    }

    /// The directory after a power loss now. `more`: how much of what no sync covered is kept
    /// all the same.
    pub fn lost(&self, order: Order, more: f64, rng: &mut StdRng) -> Image {
        let want: Vec<bool> = (self.later.iter()).map(|_| rng.random_bool(more)).collect();
        let take = self.with(order, |i| want[i]);
        let mut t = self.synced.clone();
        for ((op, _), _) in self.later.iter().zip(&take).filter(|x| *x.1) {
            change(&mut t, op);
        }
        self.image(&t, |f| {
            let mut b = f.synced.clone();
            for op in f
                .dead
                .iter()
                .chain(&f.later)
                .filter(|_| rng.random_bool(more))
                .collect::<Vec<_>>()
            {
                match op {
                    Op::Write(id, at, w) if rng.random_bool(0.4) => {
                        if rng.random_bool(0.5) {
                            let n = b.len().max(at + w.len());
                            b.resize(n, 0);
                        }
                        let mut from = 0;
                        while from < w.len() {
                            // (to the next sector of the file)
                            let to = (from + SECTOR - (at + from) % SECTOR).min(w.len());
                            if rng.random_bool(0.5) {
                                put(&mut b, &Op::Write(*id, at + from, w[from..to].to_vec()));
                            }
                            from = to;
                        }
                    }
                    op => put(&mut b, op),
                }
            }
            b
        })
    }

    /// The directory `at` as it is, all of it on disk.
    fn of(at: &Path, inos: &mut HashMap<Ino, (PathBuf, Id)>, next: &mut Id) -> Disk {
        let mut d = Disk::default();
        for (p, b) in read(at) {
            *next += 1;
            let up = d.id(p.parent().unwrap()).unwrap();
            let name = (up, p.file_name().unwrap().to_str().unwrap().to_string());
            change(&mut d.synced, &Op::Add(name.clone(), *next, b.is_none()));
            change(&mut d.now, &Op::Add(name, *next, b.is_none()));
            match b {
                None => _ = d.dirs.insert(*next),
                Some(synced) => {
                    let m = std::fs::metadata(at.join(&p)).unwrap();
                    let ino = (m.dev(), m.ino());
                    inos.insert(ino, (at.into(), *next));
                    let f = File {
                        synced,
                        later: vec![],
                        ..File::default()
                    };
                    d.files.insert(*next, f);
                }
            }
        }
        d
    }

    fn id(&self, p: &Path) -> Option<Id> {
        p.iter()
            .try_fold(0, |d, n| self.now.get(&d)?.get(n.to_str()?).copied())
    }
    fn name(&self, p: &Path) -> Option<Name> {
        Some((self.id(p.parent()?)?, p.file_name()?.to_str()?.to_string()))
    }
}

/// What is in `at`, a directory before what is in it.
pub fn read(at: &Path) -> Image {
    let (mut out, mut todo) = (Image::new(), vec![PathBuf::new()]);
    while let Some(d) = todo.pop() {
        for e in std::fs::read_dir(at.join(&d)).unwrap() {
            let p = d.join(e.unwrap().file_name());
            let b = match at.join(&p).is_dir() {
                true => {
                    todo.push(p.clone());
                    None
                }
                false => Some(std::fs::read(at.join(&p)).unwrap()),
            };
            out.insert(p, b);
        }
    }
    out
}

/// Puts `i` in the place of what is in `at`.
pub fn place(i: &Image, at: &Path) {
    if at.exists() {
        std::fs::remove_dir_all(at).unwrap();
    }
    std::fs::create_dir_all(at).unwrap();
    for (p, b) in i {
        match b {
            None => std::fs::create_dir(at.join(p)).unwrap(),
            Some(b) => std::fs::write(at.join(p), b).unwrap(),
        }
    }
}

// ---- the calls ----

#[derive(Default)]
struct Watch {
    disk: Disk,
    /// The same on a disk that says it synced, and most times did not.
    /// (Kept once it is asked for, `Recorder::lying`: what no sync covers is never let go)
    lies: Option<Disk>,
    /// The syncs so far.
    syncs: u64,
    /// What was done since `begin`.
    ops: Option<Vec<Op>>,
    /// The power is gone: no sync is done any more, so its node can promise nothing further.
    cut: bool,
    /// The next sync fails, and says so.
    fails: bool,
    /// The next write finds no room, though there was some when last asked: another program took it.
    full: bool,
    /// The errors these gave.
    failed: BTreeSet<c_int>,
    /// A call that is not as the notes have it.
    odd: Option<String>,
}

#[derive(Default)]
struct All {
    watched: HashMap<PathBuf, Watch>,
    inos: HashMap<Ino, (PathBuf, Id)>,
    next: Id,
}

static ALL: Mutex<Option<All>> = Mutex::new(None);
static WATCHED: AtomicUsize = AtomicUsize::new(0);

/// The notes, for one thread at a time. They go by the numbers that the file system gives files, which
/// are others in each run: what they take of the heap is none of the world's.
struct Notes(MutexGuard<'static, Option<All>>, bool);
impl std::ops::Deref for Notes {
    type Target = Option<All>;
    fn deref(&self) -> &Option<All> {
        &self.0
    }
}
impl std::ops::DerefMut for Notes {
    fn deref_mut(&mut self) -> &mut Option<All> {
        &mut self.0
    }
}
impl Drop for Notes {
    fn drop(&mut self) {
        crate::world::aside(self.1);
    }
}

fn all() -> Notes {
    let g = ALL.lock().unwrap_or_else(|e| e.into_inner());
    Notes(g, crate::world::aside(true))
}

impl All {
    fn note(&mut self, at: &Path, op: Result<Op, String>) {
        let Some(w) = self.watched.get_mut(at) else {
            return;
        };
        match op {
            Ok(op) => {
                w.disk.apply(&op);
                let sync = matches!(op, Op::Sync(_) | Op::SyncDir(_));
                w.syncs += sync as u64;
                // (which are true is of no seed: a thread of the log's syncs too)
                if !sync || w.syncs.wrapping_mul(0x9e37_79b9_7f4a_7c15) >> 61 == 0 {
                    w.lies.iter_mut().for_each(|d| d.apply(&op));
                }
                w.ops.iter_mut().for_each(|o| o.push(op.clone()));
            }
            Err(e) => _ = w.odd.get_or_insert(e),
        }
    }
    /// The watched directory that `p` is in, and where.
    fn find(&self, p: &Path) -> Option<(PathBuf, PathBuf)> {
        let at = p.ancestors().find(|a| self.watched.contains_key(*a))?;
        Some((at.into(), p.strip_prefix(at).ok()?.into()))
    }
}

/// The notes on one directory, till it is dropped.
pub struct Recorder(PathBuf);

impl Recorder {
    pub fn new(at: &Path) -> Recorder {
        let r = Recorder(at.into());
        r.reset();
        r
    }
    /// What is there now is all on disk.
    pub fn reset(&self) {
        let mut g = all();
        let a = g.get_or_insert_default();
        let (mut inos, mut next) = (HashMap::new(), a.next);
        // (it only reads, which takes no lock here)
        let disk = Disk::of(&self.0, &mut inos, &mut next);
        a.next = a.next.max(next);
        a.inos.retain(|_, x| x.0 != self.0);
        a.inos.extend(inos);
        let w = Watch {
            disk,
            ..Watch::default()
        };
        if a.watched.insert(self.0.clone(), w).is_none() {
            WATCHED.fetch_add(1, Ordering::SeqCst);
        }
    }
    fn with<T>(&self, f: impl FnOnce(&mut Watch) -> T) -> T {
        f(all().as_mut().unwrap().watched.get_mut(&self.0).unwrap())
    }
    /// The disk as it is, and from now on what is done to it is kept for `end`.
    pub fn begin(&self) -> Disk {
        self.with(|w| {
            w.ops = Some(vec![]);
            w.disk.clone()
        })
    }
    /// From now on it is a disk that lies, too.
    pub fn lying(&self) {
        self.with(|w| w.lies = Some(w.disk.clone()));
    }
    /// The disk that lies, as it is.
    pub fn lies(&self) -> Disk {
        self.with(|w| w.lies.clone().expect("it was asked for"))
    }
    /// The next sync fails, says so, and takes nothing to the disk; or no more does.
    pub fn fails(&self, yes: bool) {
        self.with(|w| w.fails = yes);
    }
    /// The next write finds no room.
    pub fn full(&self) {
        self.with(|w| w.full = true);
    }
    /// The errors given since `reset`.
    pub fn failed(&self) -> BTreeSet<c_int> {
        self.with(|w| w.failed.clone())
    }
    /// The disk now.
    pub fn now(&self) -> Disk {
        self.with(|w| w.disk.clone())
    }
    pub fn end(&self) -> Vec<Op> {
        self.with(|w| w.ops.take()).unwrap_or_default()
    }
    /// Puts `i` there, as what a power loss left.
    pub fn put(&self, i: &Image) {
        self.unwatch();
        place(i, &self.0);
        self.reset();
    }
    fn unwatch(&self) {
        if let Some(a) = all().as_mut()
            && a.watched.remove(&self.0).is_some()
        {
            WATCHED.fetch_sub(1, Ordering::SeqCst);
            a.inos.retain(|_, x| x.0 != self.0);
        }
    }
    /// Where the notes are not what is there, which is a call not seen.
    pub fn differs(&self) -> Option<String> {
        // (the log writes a segment's index on a thread: not between the two looks. Reading takes no
        // lock here)
        let (odd, want, got) = self.with(|w| (w.odd.clone(), w.disk.whole(), read(&self.0)));
        if odd.is_some() {
            return odd;
        }
        let of = |i: &Image, p| i.get(p).map(|b| b.as_ref().map(Vec::len));
        (want.keys().chain(got.keys()))
            .find(|p| want.get(*p) != got.get(*p))
            .map(|p| format!("{}: {:?}, not {:?}", p.display(), of(&got, p), of(&want, p)))
    }
}

impl Drop for Recorder {
    fn drop(&mut self) {
        self.unwatch();
    }
}

/// Cuts the power of all of `r` at one moment: their disks as they are then. A sync after it fails.
pub fn cut(r: &[&Recorder]) -> Vec<Disk> {
    let mut a = all();
    let a = a.as_mut().unwrap();
    let mut one = |r: &&Recorder| {
        let w = a.watched.get_mut(&r.0).unwrap();
        w.cut = true;
        w.disk.clone()
    };
    r.iter().map(&mut one).collect()
}

fn path(p: *const c_char) -> PathBuf {
    // SAFETY: a caller of these functions gives a string that ends.
    PathBuf::from(OsStr::from_bytes(unsafe { CStr::from_ptr(p) }.to_bytes()))
}

fn there(p: *const c_char) -> bool {
    // SAFETY: as `path`; `s` is a `stat` to be filled.
    unsafe {
        let mut s: libc::stat = std::mem::zeroed();
        libc::syscall(
            libc::SYS_newfstatat,
            libc::AT_FDCWD,
            p,
            &mut s,
            libc::AT_SYMLINK_NOFOLLOW,
        ) == 0
    }
}

fn ino(fd: c_int) -> Ino {
    // SAFETY: `s` is a `stat` to be filled.
    unsafe {
        let mut s: libc::stat = std::mem::zeroed();
        libc::syscall(libc::SYS_fstat, fd, &mut s);
        (s.st_dev, s.st_ino)
    }
}

/// The path that `fd` is open at.
fn opened(fd: c_int) -> PathBuf {
    let mut b = [0u8; 4096];
    let p = format!("/proc/self/fd/{fd}\0");
    // SAFETY: the name ends, and the buffer is as long as is said.
    let n = unsafe {
        libc::syscall(
            libc::SYS_readlinkat,
            libc::AT_FDCWD,
            p.as_ptr(),
            b.as_mut_ptr(),
            b.len(),
        )
    };
    PathBuf::from(OsStr::from_bytes(&b[..n.max(0) as usize]))
}

/// Does `call`, and notes `op` of it if it went well.
fn on_fd(fd: c_int, call: impl FnOnce() -> i64, op: impl FnOnce(Id, i64) -> Op) -> i64 {
    crate::world::touches();
    if WATCHED.load(Ordering::SeqCst) == 0 {
        return call();
    }
    let mut g = all();
    let r = call();
    if r >= 0
        && let Some(a) = g.as_mut()
        && let Some((at, id)) = a.inos.get(&ino(fd)).cloned()
    {
        a.note(&at, Ok(op(id, r)));
    }
    r
}

fn on_path(
    p: PathBuf,
    call: impl FnOnce() -> i64,
    op: impl FnOnce(&mut All, &Path, &Path) -> Option<Op>,
) -> i64 {
    crate::world::touches();
    if WATCHED.load(Ordering::SeqCst) == 0 {
        return call();
    }
    let mut g = all();
    let r = call();
    if r >= 0
        && let Some(a) = g.as_mut()
        && let Some((at, rel)) = a.find(&p)
    {
        let op = op(a, &at, &rel).ok_or_else(|| format!("a call on {}", p.display()));
        a.note(&at, op);
    }
    r
}

/// Syncs of files below each of these take so long more.
static SLOW: Mutex<Vec<(PathBuf, Duration)>> = Mutex::new(vec![]);
static SLOWS: AtomicUsize = AtomicUsize::new(0);

/// A disk that is slow at syncs, till this is dropped.
pub struct Slow(PathBuf);
fn slows() -> MutexGuard<'static, Vec<(PathBuf, Duration)>> {
    SLOW.lock().unwrap_or_else(|e| e.into_inner())
}
pub fn slow(at: &Path, by: Duration) -> Slow {
    slows().push((at.to_path_buf(), by));
    SLOWS.fetch_add(1, Ordering::SeqCst);
    Slow(at.to_path_buf())
}
impl Drop for Slow {
    fn drop(&mut self) {
        SLOWS.fetch_sub(1, Ordering::SeqCst);
        let mut all = slows();
        let at = all.iter().position(|s| s.0 == self.0);
        at.map(|i| all.remove(i));
    }
}

fn sync(fd: c_int, call: i64) -> c_int {
    crate::world::syncs();
    let r = synced(fd, call);
    crate::world::syncs();
    r
}
fn synced(fd: c_int, call: i64) -> c_int {
    if SLOWS.load(Ordering::SeqCst) > 0 {
        let p = opened(fd);
        let by = slows().iter().find(|s| p.starts_with(&s.0)).map(|s| s.1);
        by.into_iter().for_each(std::thread::sleep);
    }
    // SAFETY: the call as it was asked for.
    let real = || unsafe { libc::syscall(call, fd) };
    if WATCHED.load(Ordering::SeqCst) == 0 {
        return real() as c_int;
    }
    let p = opened(fd);
    // (one lock over it all: a sync is before a cut, and noted, or after it, and fails)
    let mut g = all();
    let Some((a, (at, rel))) = g.as_mut().and_then(|a| a.find(&p).map(|x| (a, x))) else {
        drop(g);
        return on_fd(fd, real, |id, _| Op::Sync(id)) as c_int;
    };
    let w = a.watched.get_mut(&at).unwrap();
    let fails = std::mem::take(&mut w.fails);
    if fails {
        w.failed.insert(libc::EIO);
        if let Some(x) = a.inos.get(&ino(fd)) {
            w.disk.fail(x.1);
            w.lies.iter_mut().for_each(|d| d.fail(x.1));
        }
    }
    if w.cut || fails {
        drop(g); // (which makes system calls: they have an `errno` too)
        // SAFETY: this thread's own `errno`.
        unsafe { *libc::__errno_location() = libc::EIO };
        return -1;
    }
    let dir = (w.disk.id(&rel)).filter(|id| *id == 0 || w.disk.dirs.contains(id));
    let r = real();
    let op = match dir {
        Some(id) => Some(Op::SyncDir(id)),
        None => a.inos.get(&ino(fd)).map(|x| Op::Sync(x.1)),
    };
    if r >= 0
        && let Some(op) = op
    {
        a.note(&at, Ok(op));
    }
    r as c_int
}

// SAFETY (all of these): each takes what the libc function of its name takes, does that system
// call with it, and returns what it did.
#[unsafe(no_mangle)]
unsafe extern "C" fn fsync(fd: c_int) -> c_int {
    sync(fd, libc::SYS_fsync)
}
#[unsafe(no_mangle)]
unsafe extern "C" fn fdatasync(fd: c_int) -> c_int {
    sync(fd, libc::SYS_fdatasync)
}

/// A lock that is held is asked for again for a second. A test that starts a program (`mkfifo`, a seed)
/// gives it, till it runs, all that this process has open: a lock that the test beside it let go
/// of just then is held a moment longer, and its log was refused as another's. (A node waits for
/// its own by itself: `node::open`.)
#[unsafe(no_mangle)]
unsafe extern "C" fn flock(fd: c_int, op: c_int) -> c_int {
    // (a seed's process starts none, and its time is not this one's)
    let tries = if crate::world::is_on() { 1 } else { 500 };
    for left in (0..tries).rev() {
        // SAFETY: the call as it was asked for.
        let r = unsafe { libc::syscall(libc::SYS_flock, fd, op) } as c_int;
        // SAFETY: this thread's own `errno`.
        let held = r < 0 && unsafe { *libc::__errno_location() } == libc::EWOULDBLOCK;
        if !held || left == 0 {
            return r;
        }
        std::thread::sleep(Duration::from_millis(2));
    }
    unreachable!()
}

/// A write that finds no room (`Recorder::full`).
fn no_room(fd: c_int) -> bool {
    if WATCHED.load(Ordering::SeqCst) == 0 {
        return false;
    }
    let mut g = all();
    let Some(a) = g.as_mut() else { return false };
    let Some(w) = a.inos.get(&ino(fd)).and_then(|x| a.watched.get_mut(&x.0)) else {
        return false;
    };
    let full = std::mem::take(&mut w.full);
    if full {
        w.failed.insert(libc::ENOSPC);
        drop(g);
        // SAFETY: this thread's own `errno`.
        unsafe { *libc::__errno_location() = libc::ENOSPC };
    }
    full
}

/// The bytes at `b` written at `at`, or where the file's own place was before them.
fn wrote(fd: c_int, b: *const c_void, at: Option<i64>, call: impl FnOnce() -> i64) -> isize {
    if no_room(fd) {
        return -1;
    }
    on_fd(fd, call, |id, n| {
        // SAFETY: the call read these `n` bytes.
        let b = unsafe { std::slice::from_raw_parts(b.cast::<u8>(), n as usize) };
        // SAFETY: asks where the file is.
        let at = at.unwrap_or_else(
            || unsafe { libc::syscall(libc::SYS_lseek, fd, 0, libc::SEEK_CUR) } - n,
        );
        Op::Write(id, at as usize, b.to_vec())
    }) as isize
}
#[unsafe(no_mangle)]
unsafe extern "C" fn write(fd: c_int, b: *const c_void, n: usize) -> isize {
    if let Some(r) = crate::world::writes(fd, b, n) {
        return r as isize;
    }
    wrote(fd, b, None, || unsafe {
        libc::syscall(libc::SYS_write, fd, b, n)
    })
}
#[unsafe(no_mangle)]
unsafe extern "C" fn pwrite64(fd: c_int, b: *const c_void, n: usize, at: i64) -> isize {
    wrote(fd, b, Some(at), || unsafe {
        libc::syscall(libc::SYS_pwrite64, fd, b, n, at)
    })
}
#[unsafe(no_mangle)]
unsafe extern "C" fn ftruncate64(fd: c_int, n: i64) -> c_int {
    if n > 0 && no_room(fd) {
        return -1;
    }
    let call = || unsafe { libc::syscall(libc::SYS_ftruncate, fd, n) };
    on_fd(fd, call, |id, _| Op::Len(id, n as usize)) as c_int
}
#[unsafe(no_mangle)]
unsafe extern "C" fn fallocate64(fd: c_int, mode: c_int, at: i64, n: i64) -> c_int {
    if no_room(fd) {
        return -1;
    }
    let call = || unsafe { libc::syscall(libc::SYS_fallocate, fd, mode, at, n) };
    on_fd(fd, call, |id, _| {
        // SAFETY: asks how long the file is, and leaves its place.
        let mut s: libc::stat64 = unsafe { std::mem::zeroed() };
        let r = unsafe { libc::fstat64(fd, &raw mut s) };
        Op::Len(id, if r == 0 { s.st_size as usize } else { 0 })
    }) as c_int
}
#[unsafe(no_mangle)]
unsafe extern "C" fn open64(p: *const c_char, flags: c_int, mode: libc::mode_t) -> c_int {
    let fd = opens(p, flags, mode);
    crate::world::opens(fd);
    fd
}
fn opens(p: *const c_char, flags: c_int, mode: libc::mode_t) -> c_int {
    let call = || unsafe { libc::syscall(libc::SYS_openat, libc::AT_FDCWD, p, flags, mode) };
    if flags & (libc::O_CREAT | libc::O_TRUNC) == 0 || WATCHED.load(Ordering::SeqCst) == 0 {
        return call() as c_int;
    }
    let mut g = all();
    let (was, fd) = (there(p), call() as c_int);
    if let Some(a) = g.as_mut().filter(|_| !was && fd >= 0) {
        // (a new file, of any test: it may have the number of one removed, and a power loss may
        // bring that one back, with nothing in it that this one is given)
        a.inos.remove(&ino(fd));
    }
    if let Some(a) = g.as_mut().filter(|_| fd >= 0)
        && let Some((at, rel)) = a.find(&path(p))
    {
        let op = match was {
            true if flags & libc::O_TRUNC == 0 => return fd,
            true => a.inos.get(&ino(fd)).map(|x| Op::Len(x.1, 0)),
            false => {
                a.next += 1;
                a.inos.insert(ino(fd), (at.clone(), a.next));
                a.watched[&at]
                    .disk
                    .name(&rel)
                    .map(|n| Op::Add(n, a.next, false))
            }
        };
        a.note(&at, op.ok_or_else(|| format!("opened {}", rel.display())));
    }
    fd
}
#[unsafe(no_mangle)]
unsafe extern "C" fn mkdir(p: *const c_char, mode: libc::mode_t) -> c_int {
    let call = || unsafe { libc::syscall(libc::SYS_mkdirat, libc::AT_FDCWD, p, mode) };
    on_path(path(p), call, |a, at, rel| {
        a.next += 1;
        let (id, d) = (a.next, &a.watched[at].disk);
        if rel.as_os_str().is_empty() {
            return Some(Op::SyncDir(0));
        }
        d.name(rel).map(|n| Op::Add(n, id, true))
    }) as c_int
}
#[unsafe(no_mangle)]
unsafe extern "C" fn rename(p: *const c_char, q: *const c_char) -> c_int {
    let call =
        || unsafe { libc::syscall(libc::SYS_renameat, libc::AT_FDCWD, p, libc::AT_FDCWD, q) };
    let to = path(q);
    on_path(path(p), call, |a, at, rel| {
        let d = &a.watched[at].disk;
        let (from, to) = (d.name(rel)?, d.name(to.strip_prefix(at).ok()?)?);
        Some(Op::Rename(from, to, d.id(rel)?))
    }) as c_int
}
fn removed(p: PathBuf, call: impl FnOnce() -> i64) -> c_int {
    on_path(p, call, |a, at, rel| {
        let d = &mut a.watched.get_mut(at)?.disk;
        if rel.as_os_str().is_empty() {
            // (the whole of it: another disk comes in its place)
            *d = Disk::default();
            let lies = &mut a.watched.get_mut(at)?.lies;
            lies.iter_mut().for_each(|d| *d = Disk::default());
            return Some(Op::SyncDir(0));
        }
        Some(Op::Remove(d.name(rel)?))
    }) as c_int
}
#[unsafe(no_mangle)]
unsafe extern "C" fn unlink(p: *const c_char) -> c_int {
    removed(path(p), || unsafe {
        libc::syscall(libc::SYS_unlinkat, libc::AT_FDCWD, p, 0)
    })
}
#[unsafe(no_mangle)]
unsafe extern "C" fn rmdir(p: *const c_char) -> c_int {
    let call =
        || unsafe { libc::syscall(libc::SYS_unlinkat, libc::AT_FDCWD, p, libc::AT_REMOVEDIR) };
    removed(path(p), call)
}
#[unsafe(no_mangle)]
unsafe extern "C" fn unlinkat(d: c_int, p: *const c_char, flags: c_int) -> c_int {
    let at = if d == libc::AT_FDCWD {
        path(p)
    } else {
        opened(d).join(path(p))
    };
    removed(at, || unsafe {
        libc::syscall(libc::SYS_unlinkat, d, p, flags)
    })
}

/// Why: a file that was removed comes back with a power loss before the removal is on disk, and must
/// have what it had: not what went meanwhile into another file, in a directory nobody watches, that
/// the file system gave its number.
#[test]
fn a_removed_file_comes_back_as_it_was_whoever_has_its_number() {
    let dir = tempfile::tempdir().unwrap();
    let at = dir.path().join("watched");
    std::fs::create_dir(&at).unwrap();
    std::fs::write(at.join("a"), b"its own").unwrap();
    let r = Recorder::new(&at);
    let was = std::fs::metadata(at.join("a")).unwrap().ino();
    std::fs::remove_file(at.join("a")).unwrap();
    // (which gets the number is the file system's to say: one of many)
    let got = (0..200).any(|i| {
        let p = dir.path().join(format!("other{i}"));
        std::fs::write(&p, b"another's").unwrap();
        std::fs::File::open(&p).unwrap().sync_all().unwrap();
        std::fs::metadata(&p).unwrap().ino() == was
    });
    let mut rng = rand::SeedableRng::seed_from_u64(0);
    let i = r.begin().lost(Order::Any, 0.0, &mut rng);
    let back = i[Path::new("a")].as_deref();
    assert_eq!(
        back,
        Some(&b"its own"[..]),
        "its number was given again: {got}"
    );
}

/// Why: a segment's space is reserved before the log has it. A call that is not noted has every test that
/// takes the power away say so, and one noted as more than it is would hide a segment that is too short.
#[test]
fn what_is_reserved_is_as_long_as_that_and_no_more_is_kept_than_was_synced() {
    let dir = tempfile::tempdir().unwrap();
    let r = Recorder::new(dir.path());
    let f = std::fs::File::create(dir.path().join("a")).unwrap();
    let reserve = |at, n| {
        let none = rustix::fs::FallocateFlags::empty();
        rustix::fs::fallocate(&f, none, at, n).unwrap();
        assert_eq!(r.differs(), None);
    };
    reserve(0, 1000);
    f.sync_all().unwrap();
    std::fs::File::open(dir.path()).unwrap().sync_all().unwrap();
    // (what is there already stays as long as it is)
    reserve(100, 10);
    reserve(1000, 500);
    let mut rng = rand::SeedableRng::seed_from_u64(0);
    let d = r.begin();
    for (more, len) in [(0.0, 1000), (1.0, 1500)] {
        let i = d.lost(Order::Any, more, &mut rng);
        assert_eq!(i[Path::new("a")], Some(vec![0; len]));
    }
}

/// Why: what a child of this process holds for a moment is no other log's. (A handle that is a copy
/// has the lock as a child's has.)
#[test]
fn a_lock_that_is_held_a_moment_longer_is_waited_for() {
    let dir = tempfile::tempdir().unwrap();
    let open = || std::fs::File::create(dir.path().join("LOCK")).unwrap();
    let one = open();
    one.try_lock().unwrap();
    let child = one.try_clone().unwrap();
    drop(one);
    let ends = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(100));
        drop(child);
    });
    let two = open();
    two.try_lock().unwrap();
    ends.join().unwrap();
    assert!(open().try_lock().is_err());
}
