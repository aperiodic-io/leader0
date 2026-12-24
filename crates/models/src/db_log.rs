//! `DbLog`: the node's own store in place of redb (docs/proposals/dependency-rewrites.md,
//! brief 1), modelled before it was built. Two logs taken in turn, a sorted table in RAM, sorted
//! files, and a manifest that names the logs and the files.
//!
//! Actions, and the code each is (crates/db/src/lib.rs):
//! - `Write`, `Sync`, `SyncFail`: a commit, one frame at the end of the open log and its one
//!   `fdatasync`. Answered, and seen by readers, after the sync. One at a time.
//! - `Rotate`: the open log is full: its rows are sealed, and the ready log takes the commits.
//! - `Flush`: the sealed rows into a sorted file, in steps a crash can part: the file written,
//!   the file and its directory entry synced, the manifest written and renamed, the rename
//!   synced; then the sealed log is the ready one again.
//! - `Merge`: the newest files, two or more, into one, by the same steps; then its inputs are
//!   removed. A flush can come between its start and its file.
//!   The rename's sync can fail (`NameFail`): the thread stops.
//! - `Kill` (the page cache stays), `PowerLoss` (what was not synced is there, torn or not
//!   there, each by itself) and `Open`: the recovery.
//! - `Damage`: a frame on disk goes bad, once.
//!
//! A commit changes one of two keys or both, each to a value (the commit's number, so no two
//! are alike) or to nothing.
//!
//! Invariants, of a store that is open:
//! - `Durable`: it holds what was answered for, and nothing else but the one commit that was
//!   not answered when a crash came, all of its rows or none.
//! - `Opens`: without damage, an open refuses nothing.
//! - `FailClosed`: with damage, it is refused, or holds what `Durable` says; but for the last
//!   commit, whose bad frame looks as one a crash tore: that commit alone may be gone.
//!
//! The rules (`Rules`), each with a config that turns it off and must fail, are at their fields.
//!
//! Not modelled: the store's creation (two empty logs, then the manifest that names them), a
//! failed sync of a sorted file (no manifest names it: as at a `Kill`), damage to a sorted file
//! or the manifest (a checksum refuses it at the open), a reader's snapshot and the frame's bytes
//! (tests of the code's), and when a flush or a merge is due.

use crate::checker::{Case, CheckResult, Model, check_safety};

const KEYS: usize = 2;
/// Frames a log's file has room for.
const FRAMES: usize = 3;
/// One more than the commits of the largest bound: a merge of every file has room for its own.
const FILES: usize = 6;

/// A row in RAM or in a sorted file: the number of the commit that set it.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
enum Cell {
    #[default]
    None,
    Removed,
    Set(u8),
}

type Rows = [Cell; KEYS];

/// What a commit does: `Cell::None` for a key it leaves.
type Change = Rows;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
enum Frame {
    /// Zeros, or torn, or damaged: no frame reads there.
    #[default]
    Invalid,
    Whole {
        generation: u8,
        seq: u8,
        change: Change,
    },
}

/// A frame's place in a log's file.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct Place {
    disk: Frame,
    /// What a read of the file finds.
    cache: Frame,
    /// The kernel is still to write `cache`. A failed sync clears it and leaves both as they
    /// are (ext4 and XFS: the page stays, marked clean).
    dirty: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct File {
    rows: Rows,
    synced: bool,
}

/// Files by their slot, oldest first.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct List {
    n: u8,
    at: [u8; FILES],
}

impl List {
    fn get(&self) -> &[u8] {
        &self.at[..self.n as usize]
    }

    /// `n` of the files from `from` on replaced by `by`.
    fn splice(&self, from: u8, n: u8, by: u8) -> List {
        let mut v = self.get().to_vec();
        v.splice(from as usize..(from + n) as usize, [by]);
        let mut l = List {
            n: v.len() as u8,
            ..Default::default()
        };
        l.at[..v.len()].copy_from_slice(&v);
        l
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct Manifest {
    files: List,
    /// Each log's file and the generation of its frames, in the order they are written.
    logs: [(u8, u8); 2],
    /// The number of the first commit the logs hold.
    first: u8,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Step {
    Written,
    Synced,
    /// The manifest with it is written and renamed.
    Named,
    /// And the rename synced.
    NameSynced,
}

/// The thread's work on one sorted file: `n` files from `from` on become it (a flush: none, at
/// the end).
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct Job {
    step: Step,
    file: u8,
    from: u8,
    n: u8,
}

/// The process's memory.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct Ram {
    /// The manifest as the store goes by it.
    manifest: Manifest,
    active: Rows,
    /// A full log's rows, and the number of the first commit after them.
    sealed: Option<(Rows, u8)>,
    /// The open log's place in `manifest.logs`, and its next frame's in it.
    log: u8,
    at: u8,
    seq: u8,
    /// A frame written and not yet synced.
    writing: Option<Change>,
    job: Option<Job>,
    /// A merge begun: its inputs, `n` from `from` on.
    merging: Option<(u8, u8)>,
    /// A sync failed: no commit after it.
    failed: bool,
    /// A sync of the thread's failed: it does nothing more. (The code refuses the commits
    /// after that too; here they go on, which is more.)
    stopped: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct State {
    logs: [[Place; FRAMES]; 2],
    files: [Option<File>; FILES],
    /// The manifest on disk, and the one a read finds (a rename not yet synced).
    disk: Manifest,
    cache: Manifest,
    /// The rename's sync failed: the directory's page has it, marked clean, and a sync writes
    /// nothing of it.
    name_clean: bool,
    /// `cache`'s own bytes are not synced.
    torn_name: bool,
    /// No manifest reads: a rename reached the disk before the bytes did.
    unreadable: bool,
    /// None: the process is down.
    ram: Option<Ram>,
    /// What the store is to hold; what that was before the last commit in it; and the commit
    /// written and not answered for, or answered as failed, which a crash may keep.
    want: Rows,
    before: Rows,
    /// The number after the last commit in `want`.
    seq: u8,
    maybe: Option<Change>,
    commits: u8,
    crashes: u8,
    damaged: bool,
    /// The damage is to the last commit answered for.
    last_damaged: bool,
    /// An open's verdict against `Durable`, `Opens` or `FailClosed`.
    broken: Option<&'static str>,
}

#[derive(Clone, Copy)]
struct Rules {
    /// A commit is answered after its frame is synced (`Durable`: a power loss takes it).
    sync_commit: bool,
    /// A failed sync is final. Off: it is tried again, finds clean pages and succeeds
    /// (`Durable`).
    fail_final: bool,
    /// A sorted file and its directory entry are synced before a manifest names it (`Opens`:
    /// the manifest names a file that is not there).
    sync_file: bool,
    /// The manifest's rename is synced before the log it no longer names is written again
    /// (`Opens`: a power loss brings back the manifest before, whose commits are written over;
    /// `check_seq` finds them gone, where the next log has the ones after).
    sync_name_before_reuse: bool,
    /// And before the files it no longer names are removed (`Opens`).
    sync_name_before_remove: bool,
    /// A log's next use has a generation of its own (`Opens`: a frame of its last use, whole,
    /// after the new ones).
    new_generation: bool,
    /// An open syncs the logs before it answers by what it read in them (`Durable`: a commit a
    /// killed process had written is answered for, and a power loss takes it).
    sync_on_open: bool,
    /// And drops the pages it read them from, so that it reads the disk (`Durable`: a page a
    /// failed sync left behind is answered for).
    drop_cache: bool,
    /// An open syncs the directory before it removes the files the manifest it read does not
    /// name (`Opens`: a power loss brings back the manifest before, which names them).
    sync_dir_on_open: bool,
    /// And writes that manifest and renames it again first (`Opens`: after a failed sync of the
    /// rename, a sync alone succeeds and writes nothing).
    name_again_on_open: bool,
    /// A manifest's bytes are synced before its rename (`Opens`: a power loss leaves the name
    /// with no manifest in it).
    sync_manifest: bool,
    /// A frame's checksum covers all its rows (`Durable`: a torn one reads as some of them).
    checksum: bool,
    /// A frame that does not read, with one of its log after it, is damage (`FailClosed`).
    look_past: bool,
    /// The commits' numbers follow each other across the logs (`FailClosed`: the sealed log's
    /// last commit, bad, is passed over).
    check_seq: bool,
    /// A merge keeps a removal unless it takes the oldest file (`Durable`: the row it hid in
    /// an older file is back).
    keep_removals: bool,
}

const ALL: Rules = Rules {
    sync_commit: true,
    fail_final: true,
    sync_file: true,
    sync_name_before_reuse: true,
    sync_name_before_remove: true,
    new_generation: true,
    sync_on_open: true,
    drop_cache: true,
    sync_dir_on_open: true,
    name_again_on_open: true,
    sync_manifest: true,
    checksum: true,
    look_past: true,
    check_seq: true,
    keep_removals: true,
};

struct DbLog {
    r: Rules,
    commits: u8,
    crashes: u8,
    damage: bool,
    /// The sync of the manifest's rename can fail.
    name_fails: bool,
}

/// `new` over `old`.
fn over(new: Rows, old: Rows) -> Rows {
    std::array::from_fn(|k| match new[k] {
        Cell::None => old[k],
        v => v,
    })
}

/// As a reader has it: a removal is no row.
fn seen(rows: Rows) -> Rows {
    rows.map(|c| match c {
        Cell::Removed => Cell::None,
        c => c,
    })
}

impl State {
    /// What a read finds in the open store.
    fn view(&self, ram: &Ram) -> Rows {
        let files = ram.manifest.files.get().iter();
        let old = files.fold(Rows::default(), |old, &f| {
            over(self.files[f as usize].map_or(old, |f| f.rows), old)
        });
        let sealed = ram.sealed.map_or(old, |(rows, _)| over(rows, old));
        seen(over(ram.active, sealed))
    }

    /// A slot no manifest names (the thread, which asks, has no file under way, and an open
    /// removed the rest).
    fn free(&self) -> Option<u8> {
        let named = |i: u8| {
            let ram = self.ram.map(|r| r.manifest);
            let all = [Some(self.disk), Some(self.cache), ram];
            all.iter().flatten().any(|m| m.files.get().contains(&i))
        };
        (0..FILES as u8).find(|&i| !named(i))
    }
}

/// What the logs hold from commit `first` on: each log's rows and the place after its last
/// frame, and the next commit's number; None: refused.
fn replay(r: &Rules, s: &State, m: &Manifest) -> Option<([(Rows, u8); 2], u8)> {
    let mut seq = m.first;
    let mut out = [(Rows::default(), 0); 2];
    for (i, &(file, ours)) in m.logs.iter().enumerate() {
        let log = &s.logs[file as usize];
        let mut end = FRAMES;
        for (at, p) in log.iter().enumerate() {
            match p.cache {
                Frame::Whole {
                    generation,
                    seq: n,
                    change,
                } if generation == ours => {
                    if n != seq && r.check_seq {
                        return None;
                    }
                    seq = n + 1;
                    out[i] = (over(change, out[i].0), at as u8 + 1);
                }
                _ => {
                    end = at;
                    break;
                }
            }
        }
        let later = log
            .iter()
            .skip(end)
            .any(|p| matches!(p.cache, Frame::Whole { generation, .. } if generation == ours));
        if later && r.look_past {
            return None;
        }
    }
    Some((out, seq))
}

impl DbLog {
    /// The recovery, in one step: it changes nothing a second run of it would not.
    fn open(&self, s: &State) -> State {
        let mut t = *s;
        let m = s.cache;
        if self.r.sync_dir_on_open && (self.r.name_again_on_open || !s.name_clean) {
            t.disk = m;
            t.name_clean = false;
        }
        for p in t.logs.iter_mut().flatten() {
            if self.r.sync_on_open && p.dirty {
                p.disk = p.cache;
                p.dirty = false;
            }
            if self.r.drop_cache && !p.dirty {
                p.cache = p.disk;
            }
        }
        for (i, f) in t.files.iter_mut().enumerate() {
            if !m.files.get().contains(&(i as u8)) {
                *f = None;
            }
        }
        let whole = m.files.get().iter().all(|&f| t.files[f as usize].is_some());
        let Some(([first, second], seq)) =
            replay(&self.r, &t, &m).filter(|_| whole && !s.unreadable)
        else {
            // (refused: with damage, as it should be)
            if !s.damaged {
                t.broken = Some("Opens");
            }
            // (and it stays down)
            t.crashes = u8::MAX;
            return t;
        };
        // (the second log begun: the first is full, its rows are to be written out)
        let begun = second.1 > 0;
        let ram = Ram {
            manifest: m,
            active: if begun { second.0 } else { first.0 },
            sealed: begun.then(|| (first.0, seq - second.1)),
            log: begun as u8,
            at: if begun { second.1 } else { first.1 },
            seq,
            writing: None,
            job: None,
            merging: None,
            failed: false,
            stopped: false,
        };
        let view = t.view(&ram);
        // (what it is to hold, by its last commit's number: all, or one more, or all but the
        // last; no other number is right)
        let right = match s.maybe {
            _ if seq == s.seq => Some((s.want, s.before)),
            Some(c) if seq == s.seq + 1 => Some((over(c, s.want), s.want)),
            _ if seq + 1 == s.seq && s.last_damaged => Some((s.before, s.before)),
            _ => None,
        };
        let (want, before) = right.unwrap_or_default();
        if right.is_none() || view != seen(want) {
            t.broken = Some(if s.damaged { "FailClosed" } else { "Durable" });
        }
        (t.want, t.before, t.maybe, t.seq) = (want, before, None, seq);
        t.last_damaged = false;
        t.ram = Some(ram);
        t
    }

    /// The process's steps.
    fn steps(&self, s: &State, ram: &Ram, out: &mut Vec<State>) {
        let mut push = |t: State, r: Ram| out.push(State { ram: Some(r), ..t });
        let (file, generation) = ram.manifest.logs[ram.log as usize];
        // `Write`
        if ram.writing.is_none()
            && !ram.failed
            && s.commits < self.commits
            && (ram.at as usize) < FRAMES
        {
            // (one key set, either, or removed, and both changed: the keys are alike, so what is
            // left out is one of these with the keys the other way round, or removes both)
            let commit = s.commits + 1;
            let (none, gone, set) = (Cell::None, Cell::Removed, Cell::Set(commit));
            for change in [
                [set, none],
                [none, set],
                [gone, none],
                [set, set],
                [gone, set],
            ] {
                let (mut t, mut r) = (*s, *ram);
                t.commits = commit;
                t.maybe = Some(change);
                t.logs[file as usize][ram.at as usize].cache = Frame::Whole {
                    generation,
                    seq: ram.seq,
                    change,
                };
                t.logs[file as usize][ram.at as usize].dirty = true;
                r.writing = Some(change);
                push(t, r);
            }
        }
        if let Some(change) = ram.writing {
            // `Sync`: the commit answered for, and seen
            let done = |on_disk: bool| {
                let (mut t, mut r) = (*s, *ram);
                let p = &mut t.logs[file as usize][ram.at as usize];
                if on_disk {
                    p.disk = p.cache;
                    p.dirty = false;
                }
                (t.before, t.want, t.maybe) = (s.want, over(change, s.want), None);
                t.last_damaged = false;
                t.seq += 1;
                r.active = over(change, r.active);
                r.writing = None;
                r.at += 1;
                r.seq += 1;
                (t, r)
            };
            if !ram.failed {
                let (t, r) = done(self.r.sync_commit);
                push(t, r);
                // `SyncFail`: answered as failed, and the page left as if written, whatever of
                // it is on disk
                let p = s.logs[file as usize][ram.at as usize];
                for disk in [p.disk, p.cache, Frame::Invalid] {
                    let (mut t, mut r) = (*s, *ram);
                    t.logs[file as usize][ram.at as usize] = Place {
                        disk,
                        dirty: false,
                        ..p
                    };
                    r.failed = true;
                    push(t, r);
                }
            } else if !self.r.fail_final {
                let (t, mut r) = done(false);
                r.failed = false;
                push(t, r);
            }
        }
        // `Rotate` (the ready log is `logs[1]`; none while a sealed one is not written out)
        if ram.writing.is_none() && ram.log == 0 && ram.at > 0 {
            let mut r = *ram;
            r.sealed = Some((r.active, r.seq));
            r.active = Rows::default();
            (r.log, r.at) = (1, 0);
            push(*s, r);
        }
        match ram.job {
            _ if ram.stopped => {}
            None => self.begin(s, ram, &mut push),
            Some(job) => self.go_on(s, ram, job, &mut push),
        }
    }

    /// The thread's next file.
    fn begin(&self, s: &State, ram: &Ram, push: &mut impl FnMut(State, Ram)) {
        let mut write = |rows: Rows, from: u8, n: u8| {
            let Some(file) = s.free() else { return };
            let (mut t, mut r) = (*s, *ram);
            t.files[file as usize] = Some(File {
                rows,
                synced: false,
            });
            r.job = Some(Job {
                step: Step::Written,
                file,
                from,
                n,
            });
            push(t, r);
        };
        let files = ram.manifest.files;
        if let Some((rows, _)) = ram.sealed {
            write(rows, files.n, 0);
        }
        if let Some((from, n)) = ram.merging {
            let inputs = &files.get()[from as usize..(from + n) as usize];
            let mut rows = inputs.iter().fold(Rows::default(), |old, &f| {
                over(s.files[f as usize].map_or(old, |f| f.rows), old)
            });
            if from == 0 || !self.r.keep_removals {
                rows = seen(rows);
            }
            write(rows, from, n);
        } else {
            for from in 0..files.n.saturating_sub(1) {
                let mut r = *ram;
                r.merging = Some((from, files.n - from));
                push(*s, r);
            }
        }
    }

    /// The next step of the thread's file.
    fn go_on(&self, s: &State, ram: &Ram, job: Job, push: &mut impl FnMut(State, Ram)) {
        let (mut t, mut r) = (*s, *ram);
        let flush = job.n == 0;
        let old = ram.manifest;
        // the sealed log is `logs[0]`, and the open one after it
        let named = || {
            let mut m = old;
            m.files = old.files.splice(job.from, job.n, job.file);
            if flush {
                let (file, generation) = old.logs[0];
                let next = old.logs[1].1.max(generation) + 1;
                let next = if self.r.new_generation {
                    next
                } else {
                    generation
                };
                m.logs = [old.logs[1], (file, next)];
                m.first = ram.sealed.expect("a flush has its rows").1;
            }
            m
        };
        let remove = |t: &mut State| {
            for &f in &old.files.get()[job.from as usize..(job.from + job.n) as usize] {
                t.files[f as usize] = None;
            }
        };
        let finish = |t: &mut State, r: &mut Ram| {
            r.job = None;
            r.manifest = named();
            if flush {
                r.sealed = None;
                r.log = 0;
            } else {
                r.merging = None;
                remove(t);
            }
        };
        let to = |step| Some(Job { step, ..job });
        match job.step {
            Step::Written if self.r.sync_file => {
                t.files[job.file as usize] =
                    s.files[job.file as usize].map(|f| File { synced: true, ..f });
                r.job = to(Step::Synced);
            }
            Step::Written | Step::Synced => {
                t.cache = named();
                t.name_clean = false;
                t.torn_name = !self.r.sync_manifest;
                r.job = to(Step::Named);
            }
            Step::Named => {
                let early = match flush {
                    true => !self.r.sync_name_before_reuse,
                    false => !self.r.sync_name_before_remove,
                };
                if early {
                    finish(&mut t, &mut r);
                } else {
                    // `NameFail`
                    if self.name_fails {
                        let (mut f, mut stopped) = (*s, *ram);
                        f.name_clean = true;
                        stopped.stopped = true;
                        push(f, stopped);
                    }
                    t.disk = t.cache;
                    r.job = to(Step::NameSynced);
                }
            }
            Step::NameSynced => finish(&mut t, &mut r),
        }
        push(t, r);
    }

    /// What a power loss leaves: each thing not synced there, torn or not there.
    fn power_loss(&self, s: &State, out: &mut Vec<State>) {
        let mut all = vec![*s];
        // (a rename can be there though its sync never came, or failed)
        if s.disk != s.cache {
            all.push(State {
                disk: s.cache,
                ..*s
            });
        }
        if s.torn_name {
            all.push(State {
                unreadable: true,
                ..*s
            });
        }
        for i in 0..FILES {
            if s.files[i].is_some_and(|f| !f.synced) {
                for mut t in all.clone() {
                    t.files[i] = None;
                    all.push(t);
                }
            }
        }
        for (l, at) in (0..2).flat_map(|l| (0..FRAMES).map(move |at| (l, at))) {
            if s.logs[l][at].dirty {
                let cache = s.logs[l][at].cache;
                let mut left = vec![cache, Frame::Invalid];
                if let Frame::Whole {
                    generation,
                    seq,
                    change: [first, _],
                } = cache
                    && !self.r.checksum
                {
                    left.push(Frame::Whole {
                        generation,
                        seq,
                        change: [first, Cell::None],
                    });
                }
                for mut t in all.clone() {
                    for &disk in &left {
                        t.logs[l][at].disk = disk;
                        all.push(t);
                    }
                }
            }
        }
        for mut t in all {
            t.cache = t.disk;
            (t.name_clean, t.torn_name) = (false, false);
            for p in t.logs.iter_mut().flatten() {
                (p.cache, p.dirty) = (p.disk, false);
            }
            for f in t.files.iter_mut().flatten() {
                f.synced = true;
            }
            t.ram = None;
            out.push(t);
        }
    }

    /// A frame of a log the manifest names goes bad, if it holds a commit answered for.
    fn damage(s: &State, out: &mut Vec<State>) {
        for &(file, ours) in &s.disk.logs {
            for at in 0..FRAMES {
                let Frame::Whole {
                    generation, seq, ..
                } = s.logs[file as usize][at].disk
                else {
                    continue;
                };
                if generation != ours || seq >= s.seq {
                    continue;
                }
                let mut t = *s;
                t.logs[file as usize][at] = Place::default();
                t.damaged = true;
                t.last_damaged = seq + 1 == s.seq;
                out.push(t);
            }
        }
    }
}

impl Model for DbLog {
    type State = State;

    fn init(&self) -> Vec<State> {
        let m = Manifest {
            files: List::default(),
            logs: [(0, 1), (1, 2)],
            first: 1,
        };
        let down = State {
            logs: Default::default(),
            files: Default::default(),
            disk: m,
            cache: m,
            name_clean: false,
            torn_name: false,
            unreadable: false,
            ram: None,
            want: Rows::default(),
            before: Rows::default(),
            seq: 1,
            maybe: None,
            commits: 0,
            crashes: 0,
            damaged: false,
            last_damaged: false,
            broken: None,
        };
        vec![down]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        if s.crashes == u8::MAX {
            return;
        }
        match &s.ram {
            None => {
                out.push(self.open(s));
                if self.damage && !s.damaged {
                    DbLog::damage(s, out);
                }
            }
            Some(ram) => self.steps(s, ram, out),
        }
        if s.crashes < self.crashes {
            let c = State {
                crashes: s.crashes + 1,
                ..*s
            };
            // `Kill`
            if s.ram.is_some() {
                out.push(State { ram: None, ..c });
            }
            self.power_loss(&c, out);
        }
    }

    fn check_inv(&self, s: &State, _has_next: bool) -> Result<(), &'static str> {
        if let Some(broken) = s.broken {
            return Err(broken);
        }
        match &s.ram {
            Some(ram) if s.view(ram) != seen(s.want) => Err("Durable"),
            _ => Ok(()),
        }
    }
}

fn run(r: Rules, commits: u8, crashes: u8, damage: bool) -> CheckResult {
    check_safety(&DbLog {
        r,
        commits,
        crashes,
        damage,
        name_fails: true,
    })
}

macro_rules! config {
    ($name:ident, $commits:expr, $crashes:expr, $damage:expr $(, $rule:ident)*) => {
        fn $name() -> CheckResult {
            #[allow(unused_mut)]
            let mut r = ALL;
            $(r.$rule = false;)*
            run(r, $commits, $crashes, $damage)
        }
    };
}
config!(cfg_all, 4, 2, false);
config!(cfg_damage, 4, 1, true);
config!(cfg_nightly, 5, 3, false);
config!(cfg_nightly_damage, 4, 2, true);
config!(cfg_answer_first, 3, 2, false, sync_commit);
config!(cfg_sync_again, 3, 2, false, fail_final);
config!(cfg_file_unsynced, 3, 2, false, sync_file);
config!(cfg_reuse_first, 3, 2, false, sync_name_before_reuse);
config!(cfg_remove_first, 3, 2, false, sync_name_before_remove);
config!(cfg_one_generation, 3, 2, false, new_generation);
config!(cfg_open_unsynced, 3, 2, false, sync_on_open);
config!(cfg_open_cached, 3, 2, false, drop_cache);
config!(cfg_open_dir_unsynced, 3, 2, false, sync_dir_on_open);
config!(cfg_open_name_kept, 3, 2, false, name_again_on_open);
config!(cfg_manifest_unsynced, 3, 2, false, sync_manifest);
config!(cfg_no_checksum, 3, 2, false, checksum);
config!(cfg_stops_at_damage, 3, 1, true, look_past);
config!(cfg_any_seq, 3, 1, true, check_seq);
config!(cfg_removals_dropped, 3, 2, false, keep_removals);

pub fn cases() -> Vec<Case> {
    let case = |name, expect, run: fn() -> CheckResult| Case {
        name,
        spec: "DbLog",
        source_file: file!(),
        expect,
        nightly: false,
        run,
    };
    let nightly = |name, run| Case {
        nightly: true,
        ..case(name, None, run)
    };
    vec![
        case("db_log/MC_db_log", None, cfg_all),
        case("db_log/MC_db_log_damage", None, cfg_damage),
        nightly("db_log/MC_db_log_nightly", cfg_nightly),
        nightly("db_log/MC_db_log_damage_nightly", cfg_nightly_damage),
        case(
            "db_log/MC_db_log_answer_first",
            Some("Durable"),
            cfg_answer_first,
        ),
        case(
            "db_log/MC_db_log_sync_again",
            Some("Durable"),
            cfg_sync_again,
        ),
        case(
            "db_log/MC_db_log_file_unsynced",
            Some("Opens"),
            cfg_file_unsynced,
        ),
        case(
            "db_log/MC_db_log_reuse_first",
            Some("Opens"),
            cfg_reuse_first,
        ),
        case(
            "db_log/MC_db_log_remove_first",
            Some("Opens"),
            cfg_remove_first,
        ),
        case(
            "db_log/MC_db_log_one_generation",
            Some("Opens"),
            cfg_one_generation,
        ),
        case(
            "db_log/MC_db_log_open_unsynced",
            Some("Durable"),
            cfg_open_unsynced,
        ),
        case(
            "db_log/MC_db_log_open_cached",
            Some("Durable"),
            cfg_open_cached,
        ),
        case(
            "db_log/MC_db_log_open_dir_unsynced",
            Some("Opens"),
            cfg_open_dir_unsynced,
        ),
        case(
            "db_log/MC_db_log_open_name_kept",
            Some("Opens"),
            cfg_open_name_kept,
        ),
        case(
            "db_log/MC_db_log_manifest_unsynced",
            Some("Opens"),
            cfg_manifest_unsynced,
        ),
        case(
            "db_log/MC_db_log_no_checksum",
            Some("Durable"),
            cfg_no_checksum,
        ),
        case(
            "db_log/MC_db_log_stops_at_damage",
            Some("FailClosed"),
            cfg_stops_at_damage,
        ),
        case("db_log/MC_db_log_any_seq", Some("FailClosed"), cfg_any_seq),
        case(
            "db_log/MC_db_log_removals_dropped",
            Some("Durable"),
            cfg_removals_dropped,
        ),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Why: a step or a fault that stops being reached leaves the invariants checked over
    /// less, with every config still as it should be: so the states are counted, and each rule
    /// is needed. (The whole bounds are the `pr` run's.)
    #[test]
    fn the_store_s_log_model_reaches_what_it_did_and_each_rule_is_needed() {
        let got = [
            (3, 1, false),
            (3, 1, true),
            (2, 2, false),
            (4, 0, false),
            (2, 2, true),
        ]
        .map(|(commits, crashes, damage)| run(ALL, commits, crashes, damage));
        assert!(got.iter().all(|r| r.violated.is_none()), "{got:?}");
        assert_eq!(
            got.map(|r| r.distinct),
            [84_712, 149_761, 6_848, 533_367, 11_621]
        );
        let off = cases().into_iter().filter(|c| c.expect.is_some());
        let mut rules = 0;
        for c in off {
            assert_eq!((c.run)().violated, c.expect, "{}", c.name);
            rules += 1;
        }
        assert_eq!(rules, 15);
        assert_eq!(cases().iter().filter(|c| c.nightly).count(), 2);
        // (a manifest written again at an open is for a failed sync of its name alone)
        let got = check_safety(&DbLog {
            r: Rules {
                name_again_on_open: false,
                ..ALL
            },
            commits: 3,
            crashes: 2,
            damage: false,
            name_fails: false,
        });
        assert_eq!(got.violated, None);
        // (what a merge loses is seen as the store runs, not at the next open alone)
        let keep_removals = false;
        let got = run(
            Rules {
                keep_removals,
                ..ALL
            },
            4,
            0,
            false,
        );
        assert_eq!(got.violated, Some("Durable"));
    }
}
