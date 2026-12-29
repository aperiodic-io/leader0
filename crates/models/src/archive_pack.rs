//! ArchivePack (results/archive-packing.md): the archive packed across logs. Each archiver puts
//! one object a pass holding every new chunk of the logs it archives, not an object per log, so
//! many quiet streams cost a PUT a pass, not a PUT a stream. Modelled before it is built, as
//! AGENTS.md asks: each rule of the design has a switch, and a config that turns it off must fail.
//!
//! What a shared object adds to Archive. Takeover of a log between archivers stays per log,
//! as Archive has it; this model is two archivers and a move of a log between them.
//! - One object holds several logs' chunks, and those logs can have different archivers once a
//!   log moves. So no archiver may remove bytes from an object.
//! - Each archiver records what it decides in the store instead, as marks in the object it puts:
//!   a log's delete (a tomb), how far retention has dropped it (a floor), and, on every chunk,
//!   where the log began when it was put and the generation of its bytes.
//! - One compactor rewrites objects, judging from the store alone.
//!
//! The rules, and what each is for:
//! - `confirm`: an archiver counts a log as archived up to an object's chunk only once the
//!   object reads back whole (Archive's Confirm and Reads, per object). Otherwise a torn PUT
//!   is counted, and the log's next pass starts past a hole.
//! - `resume_reads`: an archiver new to a log (a restart, a move) learns where it is archived to
//!   from the objects that read whole. Otherwise a torn object's index counts as chunks.
//! - `compact_confirms`: compaction deletes an old object only once the new one, with the old
//!   one's live chunks and marks, reads back whole. Otherwise a torn rewrite loses them.
//! - `by_record`: compaction judges a chunk dead from the store's marks alone (a tomb, a floor,
//!   a newer generation), never from what the log's nodes know. The compactor need not hold the
//!   log, and a delete the store does not hold yet leaves the log alive to a restore. Otherwise a
//!   restore finds the log alive and its chunks gone.
//! - `gone_filter`: a restore leaves out every log whose tomb the store holds, though its chunks
//!   may still be in objects. Otherwise a deleted log comes back.
//! - `all_dead`: an object is dropped whole only once every chunk in it is dead and no mark in it
//!   is still needed. Otherwise one dead chunk takes the other logs' live chunks with it.
//! - `marks_kept`: compaction keeps a mark while another object holds a chunk of its log below
//!   it (any chunk, for a tomb). Otherwise the tomb goes first, and a restore gives the deleted
//!   log back; or the floor goes first, and a restore starts the log below a hole.
//! - `era_wins`: a replaced batch's new bytes are put with the log's next generation, and a
//!   restore takes the newest generation the store holds of each sequence. Otherwise the store
//!   holds old and new bytes of a sequence, and a restore cannot tell which were acknowledged.
//!   (No archiver can drop the old bytes first: they may be in an object of the log's archiver
//!   before a move.)
//! - `dedupe`: compaction drops a chunk that another object of the same compactor holds as it
//!   is (code: one the node put, of a later pack). A crash between a rewrite's put and the old
//!   object's delete leaves its live chunks in both, and the next rewrite of the old one puts a
//!   third copy; otherwise those copies stay for good (`Duplicated`).
//! - `one_compactor`: only one node compacts (code: the first fresh node, as for the control
//!   plane's state). Otherwise two nodes rewrite one object from two reads: one drops a tomb
//!   while the other's rewrite brings the log's chunks back, or (`dedupe`) each drops a copy of
//!   a chunk for the other's, and neither is left (`Lost`).
//!
//! `owners`, the variant the code runs: each object is compacted by the node that put it (and
//! by the first fresh node of one that is not fresh, a takeover as Archive has it, not
//! modelled), judging from the store as the one compactor does. Two compactors are then never
//! of one object, and it holds: a node can rewrite its own packs at once on a delete, which the
//! deletion bound needs, where one compactor learns of a tomb only at its look at everything.
//!
//! The design it replaces (`per_owner`, fix one): no marks and no generations; each object is
//! compacted by the node that put it, judging by what that node knows of the logs it archives,
//! and a replaced log's old bytes are compacted away before its new ones are put. It holds while
//! no log moves; after a move the log's old bytes are in an object its new archiver cannot
//! compact, and a replace leaves the store with both generations (`Ambiguous`).
//!
//! Invariants. `Lost` never holds: a log the store holds no tomb of, archived (as its archiver
//! counts it) past what a restore from the store alone gives back without a hole from where the
//! store says it begins. `Resurrected` never holds: a restore gives back a log whose tomb the store
//! has held. `Ambiguous` never holds: a restore gives back a sequence of an older generation than
//! the store also holds of it. `Duplicated` never holds: no compaction is left to do, yet two
//! objects one node compacts hold a chunk alike.

use crate::checker::{Case, CheckResult, Model, check_safety};

const LOGS: usize = 2;
const NODES: usize = 2;
const OBJS: usize = 4;

/// A log's chunk `from..to` (none when `from == to`): where the log began when it was put, its
/// bytes from `at` on of generation `era`, those below of the first.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default)]
struct Chunk {
    from: u8,
    to: u8,
    begin: u8,
    era: u8,
    at: u8,
}

impl Chunk {
    fn some(&self) -> bool {
        self.from < self.to
    }

    /// The generation of its bytes at `k`.
    fn era_of(&self, k: u8) -> u8 {
        match k >= self.at {
            true => self.era,
            false => 0,
        }
    }
}

/// An object: a chunk of each log, and each log's marks.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default)]
struct Obj {
    used: bool,
    whole: bool,
    /// The node that put it (`per_owner` alone: else 0).
    owner: u8,
    e: [Chunk; LOGS],
    floor: [u8; LOGS],
    tomb: [bool; LOGS],
}

impl Obj {
    fn empty(&self) -> bool {
        !self.e.iter().any(Chunk::some) && self.floor == [0; LOGS] && self.tomb == [false; LOGS]
    }
}

/// A compaction read and not yet put: the object as read, and what replaces it (an empty
/// object: none, it is dropped).
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
struct Comp {
    read: Obj,
    new: Obj,
    /// The rewrite is put; the object read is still to delete.
    put: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
struct St {
    /// Each log's batches `0..end` (synced on its nodes: what a pass may put).
    end: [u8; LOGS],
    /// Retention dropped each log below this on its nodes.
    floor: [u8; LOGS],
    /// Each log's delete, on its nodes; and whether the store has held its tomb.
    deleted: [bool; LOGS],
    tombed: [bool; LOGS],
    /// Each log's bytes from `replaced` on are of generation `era` (a batch replaced bumps it).
    era: [u8; LOGS],
    replaced: [u8; LOGS],
    /// Which node archives each log, and where it counts the log archived to (its memory).
    arch: [u8; LOGS],
    known: [u8; LOGS],
    objs: [Obj; OBJS],
    comp: [Option<Comp>; NODES],
    /// Faults left: a torn object, a crash; replaces and moves left.
    tears: u8,
    crashes: u8,
    replaces: u8,
    moves: u8,
}

struct ArchivePack {
    batches: u8,
    tears: u8,
    crashes: u8,
    replaces: u8,
    moves: u8,
    confirm: bool,
    resume_reads: bool,
    compact_confirms: bool,
    by_record: bool,
    gone_filter: bool,
    all_dead: bool,
    marks_kept: bool,
    era_wins: bool,
    dedupe: bool,
    one_compactor: bool,
    /// The design before marks (fix one): no marks and no generations; each object compacted by
    /// the node that put it, by what that node knows of the logs it archives, a replaced log's
    /// old bytes compacted away before its new ones are put. A move leaves a log's old bytes in
    /// an object its new archiver cannot compact.
    per_owner: bool,
    /// Each object compacted by the node that put it (code: by each node of its own packs,
    /// and by the first fresh node of a node's that is not fresh), judging from the store as
    /// the one compactor does: two compactors, never of one object.
    owners: bool,
    deletes: bool,
}

impl ArchivePack {
    fn base() -> Self {
        Self {
            batches: 2,
            tears: 0,
            crashes: 0,
            replaces: 0,
            moves: 1,
            confirm: true,
            resume_reads: true,
            compact_confirms: true,
            by_record: true,
            gone_filter: true,
            all_dead: true,
            marks_kept: true,
            era_wins: true,
            dedupe: true,
            one_compactor: true,
            per_owner: false,
            owners: false,
            deletes: true,
        }
    }

    /// The bytes of `log` at `seq` are of this generation on its nodes.
    fn era_at(s: &St, log: usize, seq: u8) -> u8 {
        match seq >= s.replaced[log] {
            true => s.era[log],
            false => 0,
        }
    }

    fn whole(s: &St) -> impl Iterator<Item = &Obj> {
        s.objs.iter().filter(|o| o.used && o.whole)
    }

    /// Whether the store holds the log's tomb.
    fn tomb(s: &St, log: usize) -> bool {
        Self::whole(s).any(|o| o.tomb[log])
    }

    /// Where the store says the log begins: the highest floor or chunk's begin it holds.
    fn base_of(s: &St, log: usize) -> u8 {
        let begins = Self::whole(s).map(|o| match o.e[log].some() {
            true => o.floor[log].max(o.e[log].begin),
            false => o.floor[log],
        });
        begins.max().unwrap_or(0)
    }

    /// The generation a restore takes of the log at `k`, of those the store holds there (the
    /// newest, `era_wins`; else, unable to tell, the oldest); none when it holds none.
    fn chosen(&self, s: &St, log: usize, k: u8) -> Option<u8> {
        let held = Self::whole(s)
            .map(|o| o.e[log])
            .filter(|c| c.from <= k && k < c.to);
        let eras = held.map(|c| c.era_of(k));
        match self.era_wins {
            true => eras.max(),
            false => eras.min(),
        }
    }

    /// The sequences of the log a restore gives back of its current bytes.
    fn held(&self, s: &St, log: usize) -> u8 {
        let mut have = 0u8;
        for k in 0..8 {
            if self.chosen(s, log, k) == Some(Self::era_at(s, log, k)) {
                have |= 1 << k;
            }
        }
        have
    }

    /// What a restore from the store alone gives back of the log (`Dest::restore_log`): the
    /// sequences `lo..hi` of its current bytes from where the store says it begins; none for a
    /// log it leaves out or holds nothing of; Err for a hole, which a restore refuses.
    fn restored(&self, s: &St, log: usize) -> Result<Option<(u8, u8)>, ()> {
        if self.gone_filter && Self::tomb(s, log) {
            return Ok(None);
        }
        let ks = self.held(s, log) & (0xffu8 << Self::base_of(s, log));
        if ks == 0 {
            return Ok(None);
        }
        let (lo, hi) = (ks.trailing_zeros() as u8, 8 - ks.leading_zeros() as u8);
        let run = ((1u16 << hi) - (1u16 << lo)) as u8;
        if ks != run {
            return Err(());
        }
        Ok(Some((lo, hi)))
    }

    /// The end of the run of `have` from `floor`.
    fn run_from(have: u8, floor: u8) -> u8 {
        let mut k = floor;
        while k < 8 && have & (1 << k) != 0 {
            k += 1;
        }
        k
    }

    /// Where an archiver new to the log counts it archived to (`resume_reads`: by the objects
    /// that read whole; else by every object's index).
    fn resume(&self, s: &St, log: usize) -> u8 {
        let floor = s.floor[log];
        if self.resume_reads {
            return Self::run_from(self.held(s, log), floor).max(floor);
        }
        let top = s.objs.iter().filter(|o| o.used).map(|o| o.e[log].to);
        top.max().unwrap_or(0).max(floor)
    }

    /// Whether the log's chunk `c` is dead: every sequence of it below where the log begins,
    /// or of a generation the store holds newer bytes of; any, for a log deleted (`by_record`:
    /// by the store's tomb and marks; else by its nodes).
    fn dead(&self, s: &St, log: usize, c: &Chunk) -> bool {
        let gone = match self.by_record {
            true => Self::tomb(s, log),
            false => s.deleted[log],
        };
        let base = match self.by_record {
            true => Self::base_of(s, log),
            false => s.floor[log],
        };
        let newer = |k: u8| self.chosen(s, log, k).is_some_and(|e| e > c.era_of(k));
        gone || (c.from..c.to).all(|k| k < base || newer(k))
    }

    /// Whether a mark of the log is still needed: a chunk of the log is in a whole object other
    /// than `i` below `below` (any, for a tomb).
    fn needed(s: &St, i: usize, log: usize, below: Option<u8>) -> bool {
        let other = (s.objs.iter().enumerate()).filter(|(j, o)| *j != i && o.used && o.whole);
        other
            .map(|(_, o)| o.e[log])
            .any(|c| c.some() && below.is_none_or(|f| c.from < f))
    }

    /// Whether another whole object of node `n`'s holds the log's chunk `c` as it is.
    fn dup(s: &St, n: u8, i: usize, log: usize, c: &Chunk) -> bool {
        let own = (s.objs.iter().enumerate()).filter(|(j, o)| *j != i && o.used && o.whole);
        own.filter(|(_, o)| o.owner == n)
            .any(|(_, o)| o.e[log] == *c)
    }

    /// What node `n` would put in place of object `i`: its live chunks and needed marks (an
    /// empty object: drop it); none when it is to stay as it is.
    fn rewrite(&self, s: &St, n: u8, i: usize) -> Option<Obj> {
        let old = s.objs[i];
        let mut new = old;
        for log in 0..LOGS {
            let c = &old.e[log];
            let dup = self.dedupe && Self::dup(s, n, i, log, c);
            if c.some() && (self.dead(s, log, c) || dup) {
                new.e[log] = Chunk::default();
            }
        }
        for log in 0..LOGS {
            match self.marks_kept {
                true => {
                    if old.tomb[log] && !Self::needed(s, i, log, None) {
                        new.tomb[log] = false;
                    }
                    let floor = old.floor[log];
                    if floor > 0 && !Self::needed(s, i, log, Some(floor)) {
                        new.floor[log] = 0;
                    }
                }
                // (a mark goes with the object's last chunk)
                false if !new.e.iter().any(Chunk::some) => {
                    (new.tomb[log], new.floor[log]) = (false, 0);
                }
                false => {}
            }
        }
        if new == old {
            return None;
        }
        // all_dead off: an object with any dead chunk dropped whole
        let any_dead = (0..LOGS).any(|l| old.e[l].some() && !new.e[l].some());
        if !self.all_dead && any_dead {
            return Some(Obj::default());
        }
        Some(new)
    }

    /// Whether an object node `n` put holds bytes of the log that a replace made old.
    fn stale_in(&self, s: &St, n: u8, log: usize) -> bool {
        let own = s.objs.iter().filter(|o| o.used && o.owner == n);
        own.map(|o| o.e[log])
            .any(|c| (c.from.max(s.replaced[log])..c.to).any(|k| c.era_of(k) < s.era[log]))
    }

    /// `per_owner`: what node `n` would put in place of its object `i`, by what it knows of the
    /// logs it archives (a delete, retention, a replace: its chunk trimmed at the replaced
    /// sequence); a log another node archives is kept as it is.
    fn rewrite_own(&self, s: &St, n: u8, i: usize) -> Option<Obj> {
        let old = s.objs[i];
        let mut new = old;
        for log in (0..LOGS).filter(|&l| s.arch[l] == n && old.e[l].some()) {
            let c = old.e[log];
            let old_bytes = (c.from.max(s.replaced[log])..c.to).any(|k| c.era_of(k) < s.era[log]);
            new.e[log] = match () {
                _ if s.deleted[log] || c.to <= s.floor[log] => Chunk::default(),
                _ if old_bytes && c.from < s.replaced[log] => Chunk {
                    to: s.replaced[log],
                    ..c
                },
                _ if old_bytes => Chunk::default(),
                _ => c,
            };
        }
        if !new.e.iter().any(Chunk::some) {
            return Some(Obj::default());
        }
        (new != old).then_some(new)
    }

    /// Puts `o` in a free slot, whole or (a fault) torn, with whether it reads back whole;
    /// nothing when no slot is free.
    fn put(&self, s: &St, o: Obj, out: &mut Vec<(St, bool)>) {
        let Some(i) = s.objs.iter().position(|o| !o.used) else {
            return;
        };
        let mut ns = *s;
        ns.objs[i] = Obj {
            used: true,
            whole: true,
            ..o
        };
        out.push((ns, true));
        if s.tears > 0 {
            let mut ns = *s;
            ns.objs[i] = Obj {
                used: true,
                whole: false,
                ..o
            };
            ns.tears -= 1;
            out.push((ns, false));
        }
    }

    /// Notes each tomb the store holds now as one it has held.
    fn note(mut s: St) -> St {
        for log in 0..LOGS {
            s.tombed[log] |= Self::tomb(&s, log);
        }
        s
    }
}

/// The state with its two logs swapped.
fn swapped(mut s: St) -> St {
    fn obj(o: &mut Obj) {
        o.e.swap(0, 1);
        o.floor.swap(0, 1);
        o.tomb.swap(0, 1);
    }
    s.end.swap(0, 1);
    s.floor.swap(0, 1);
    s.deleted.swap(0, 1);
    s.tombed.swap(0, 1);
    s.era.swap(0, 1);
    s.replaced.swap(0, 1);
    s.arch.swap(0, 1);
    s.known.swap(0, 1);
    s.objs.iter_mut().for_each(obj);
    for c in s.comp.iter_mut().flatten() {
        obj(&mut c.read);
        obj(&mut c.new);
    }
    s
}

impl Model for ArchivePack {
    type State = St;

    fn init(&self) -> Vec<St> {
        vec![St {
            end: [0; LOGS],
            floor: [0; LOGS],
            deleted: [false; LOGS],
            tombed: [false; LOGS],
            era: [0; LOGS],
            replaced: [0; LOGS],
            arch: [0; LOGS],
            known: [0; LOGS],
            objs: [Obj::default(); OBJS],
            comp: [None; NODES],
            tears: self.tears,
            crashes: self.crashes,
            replaces: self.replaces,
            moves: self.moves,
        }]
    }

    fn next(&self, s: &St, out: &mut Vec<St>) {
        self.step(s, out);
    }

    /// Which slot holds an object says nothing, nor which log is which (both begin alike):
    /// the least of the state and its logs swapped, each with its objects in order.
    fn canonicalize(&self, s: St) -> St {
        let sorted = |mut s: St| {
            s.objs.sort_unstable();
            s
        };
        sorted(s).min(sorted(swapped(s)))
    }

    fn check_inv(&self, s: &St, has_next: bool) -> Result<(), &'static str> {
        self.inv(s, has_next)
    }
}

impl ArchivePack {
    fn step(&self, s: &St, out: &mut Vec<St>) {
        for log in 0..LOGS {
            // a batch of the log, synced (`Node::append`)
            if !s.deleted[log] && s.end[log] < self.batches {
                let mut ns = *s;
                ns.end[log] += 1;
                out.push(ns);
            }
            // retention drops the log's oldest batch on its nodes (`Store::apply_retention`)
            if s.floor[log] < s.end[log] {
                let mut ns = *s;
                ns.floor[log] += 1;
                ns.known[log] = ns.known[log].max(ns.floor[log]);
                out.push(ns);
            }
            // a batch of the log replaced by other bytes, from `seq` on (`Node::replace_with`):
            // what is archived of it from there is put again
            if s.replaces > 0 && !s.deleted[log] {
                for seq in s.floor[log]..s.end[log] {
                    let mut ns = *s;
                    ns.replaces -= 1;
                    (ns.era[log], ns.replaced[log]) = (s.era[log] + 1, seq);
                    ns.known[log] = s.known[log].min(seq);
                    out.push(ns);
                }
            }
            // the log deleted on its nodes
            if self.deletes && !s.deleted[log] {
                let mut ns = *s;
                ns.deleted[log] = true;
                out.push(ns);
            }
            // the log moves to the other node (a placement change, or a takeover): its new
            // archiver learns where it is archived to from the store (`Dest::sweep`)
            if s.moves > 0 {
                let mut ns = *s;
                ns.moves -= 1;
                ns.arch[log] = 1 - s.arch[log];
                ns.known[log] = self.resume(s, log);
                out.push(ns);
            }
        }
        for n in 0..NODES as u8 {
            // a pass of node `n`: one object of each of its logs' chunk from where it is
            // archived to its end, and its marks (`Dest::pass`, packed)
            let mut o = Obj {
                owner: if self.per_owner || self.owners { n } else { 0 },
                ..Obj::default()
            };
            for log in (0..LOGS).filter(|&l| s.arch[l] == n) {
                // (per_owner: no marks; a replaced log waits until its old bytes are gone
                // from the node's own objects)
                if self.per_owner && (s.deleted[log] || self.stale_in(s, n, log)) {
                    continue;
                }
                if s.deleted[log] {
                    o.tomb[log] = !Self::tomb(s, log);
                    continue;
                }
                if s.known[log] < s.end[log] {
                    o.e[log] = Chunk {
                        from: s.known[log],
                        to: s.end[log],
                        begin: s.floor[log],
                        era: s.era[log],
                        at: s.replaced[log],
                    };
                }
                if !self.per_owner && s.floor[log] > Self::base_of(s, log) {
                    o.floor[log] = s.floor[log];
                }
            }
            if !o.empty() {
                let mut puts = vec![];
                self.put(s, o, &mut puts);
                for (mut ns, whole) in puts {
                    if !self.confirm || whole {
                        for log in 0..LOGS {
                            if o.e[log].some() {
                                ns.known[log] = o.e[log].to;
                            }
                        }
                    }
                    out.push(Self::note(ns));
                }
            }
            // compaction (`Dest::compact`): read an object and work out its rewrite, then
            // put the rewrite and delete the object read
            match s.comp[n as usize] {
                None => {
                    for i in 0..OBJS {
                        if let Some(new) = self.compaction(s, n, i) {
                            let mut ns = *s;
                            ns.comp[n as usize] = Some(Comp {
                                read: s.objs[i],
                                new,
                                put: false,
                            });
                            out.push(ns);
                        }
                    }
                }
                Some(c) => {
                    let mut base = *s;
                    base.comp[n as usize] = None;
                    // (the object read is deleted by its name: a no-op once it is gone)
                    let drop_read = |mut ns: St| {
                        if let Some(i) = ns.objs.iter().position(|o| *o == c.read) {
                            ns.objs[i] = Obj::default();
                        }
                        ns
                    };
                    if c.put || c.new.empty() {
                        out.push(drop_read(base));
                    } else {
                        // (the rewrite put; the delete is a step of its own, a crash between)
                        let mut puts = vec![];
                        self.put(s, c.new, &mut puts);
                        for (mut ns, whole) in puts {
                            ns.comp[n as usize] = match !self.compact_confirms || whole {
                                true => Some(Comp { put: true, ..c }),
                                false => None,
                            };
                            out.push(Self::note(ns));
                        }
                    }
                }
            }
            // node `n` crashes and starts again: it forgets its compaction, and learns where
            // each of its logs is archived to from the store
            if s.crashes > 0 {
                let mut ns = *s;
                ns.crashes -= 1;
                ns.comp[n as usize] = None;
                for log in (0..LOGS).filter(|&l| s.arch[l] == n) {
                    ns.known[log] = self.resume(s, log);
                }
                out.push(ns);
            }
        }
        // the store removes a torn object (the node that looks at everything, `Dest::sweep`)
        for i in 0..OBJS {
            if s.objs[i].used && !s.objs[i].whole {
                let mut ns = *s;
                ns.objs[i] = Obj::default();
                out.push(ns);
            }
        }
    }

    /// What node `n` would put in place of object `i` if it compacts it (`owners`,
    /// `per_owner`: an object it put; else, `one_compactor`, node 0), as `rewrite` (or
    /// `rewrite_own`) says; none when it does not compact it or it stays as it is.
    fn compaction(&self, s: &St, n: u8, i: usize) -> Option<Obj> {
        let o = &s.objs[i];
        let compacts = match self.per_owner || self.owners {
            true => o.owner == n,
            false => !self.one_compactor || n == 0,
        };
        if !(o.used && o.whole && compacts) {
            return None;
        }
        match self.per_owner {
            true => self.rewrite_own(s, n, i),
            false => self.rewrite(s, n, i),
        }
    }

    fn inv(&self, s: &St, _has_next: bool) -> Result<(), &'static str> {
        // no compaction left to do, and a chunk twice in objects of one compactor
        let busy = s.comp.iter().any(Option::is_some)
            || (0..NODES as u8).any(|n| (0..OBJS).any(|i| self.compaction(s, n, i).is_some()));
        let twice = (0..OBJS).any(|i| {
            let o = &s.objs[i];
            let whole = o.used && o.whole;
            whole && (0..LOGS).any(|l| o.e[l].some() && Self::dup(s, o.owner, i, l, &o.e[l]))
        });
        if !busy && twice {
            return Err("Duplicated");
        }
        for log in 0..LOGS {
            // a restore takes an older generation of a sequence than the store holds
            for k in 0..8 {
                let newest = (Self::whole(s).map(|o| o.e[log]))
                    .filter(|c| c.from <= k && k < c.to)
                    .map(|c| c.era_of(k))
                    .max();
                if self.chosen(s, log, k) < newest {
                    return Err("Ambiguous");
                }
            }
            let got = self.restored(s, log);
            if s.tombed[log] && got != Ok(None) {
                return Err("Resurrected");
            }
            // (archived as its archiver counts it, from where its nodes begin it)
            let (floor, known) = (s.floor[log], s.known[log]);
            let covers = |g: Result<Option<(u8, u8)>, ()>| match g {
                Ok(Some((lo, hi))) => lo <= floor && known <= hi,
                _ => false,
            };
            if !s.tombed[log] && known > floor && !covers(got) {
                return Err("Lost");
            }
        }
        Ok(())
    }
}

pub fn cases() -> Vec<Case> {
    let case = |name, expect, nightly, run: fn() -> CheckResult| Case {
        name,
        spec: "ArchivePack",
        source_file: file!(),
        expect,
        nightly,
        run,
    };
    // (the base with these faults: tears, crashes, replaces, moves of a log between the
    // archivers; and one rule changed)
    fn with(faults: [u8; 4], f: fn(&mut ArchivePack)) -> CheckResult {
        let [tears, crashes, replaces, moves] = faults;
        let mut m = ArchivePack {
            tears,
            crashes,
            replaces,
            moves,
            ..ArchivePack::base()
        };
        f(&mut m);
        check_safety(&m)
    }
    vec![
        case("archivepack/MC_archivepack_torn", None, false, || {
            with([1, 0, 0, 1], |_| {})
        }),
        case("archivepack/MC_archivepack_crash", None, false, || {
            with([0, 1, 0, 1], |_| {})
        }),
        case("archivepack/MC_archivepack_replace", None, false, || {
            with([0, 0, 1, 1], |_| {})
        }),
        case(
            "archivepack/MC_archivepack_unconfirmed",
            Some("Lost"),
            false,
            || with([1, 0, 0, 1], |m| m.confirm = false),
        ),
        case(
            "archivepack/MC_archivepack_resume_by_index",
            Some("Lost"),
            false,
            || with([1, 0, 0, 1], |m| m.resume_reads = false),
        ),
        case(
            "archivepack/MC_archivepack_compact_unconfirmed",
            Some("Lost"),
            false,
            || with([1, 0, 0, 1], |m| m.compact_confirms = false),
        ),
        case(
            "archivepack/MC_archivepack_compact_by_node",
            Some("Lost"),
            false,
            || with([0, 0, 0, 1], |m| m.by_record = false),
        ),
        case(
            "archivepack/MC_archivepack_no_gone_filter",
            Some("Resurrected"),
            false,
            || with([0, 0, 0, 1], |m| m.gone_filter = false),
        ),
        case(
            "archivepack/MC_archivepack_drop_on_any_dead",
            Some("Lost"),
            false,
            || with([0, 0, 0, 1], |m| m.all_dead = false),
        ),
        case(
            "archivepack/MC_archivepack_marks_dropped",
            Some("Resurrected"),
            false,
            || with([0, 0, 0, 1], |m| m.marks_kept = false),
        ),
        case(
            "archivepack/MC_archivepack_no_eras",
            Some("Ambiguous"),
            false,
            || with([0, 0, 1, 1], |m| m.era_wins = false),
        ),
        case(
            "archivepack/MC_archivepack_two_compactors",
            Some("Lost"),
            false,
            || with([0, 0, 0, 1], |m| m.one_compactor = false),
        ),
        case("archivepack/MC_archivepack_owners", None, false, || {
            with([0, 0, 0, 1], |m| m.owners = true)
        }),
        case(
            "archivepack/MC_archivepack_owners_crash",
            None,
            false,
            || with([0, 1, 0, 1], |m| m.owners = true),
        ),
        case(
            "archivepack/MC_archivepack_owners_crash_no_dedupe",
            Some("Duplicated"),
            false,
            || with([0, 1, 0, 1], |m| (m.owners, m.dedupe) = (true, false)),
        ),
        case(
            "archivepack/Nightly_archivepack_owners_torn",
            None,
            true,
            || with([1, 0, 0, 1], |m| m.owners = true),
        ),
        case(
            "archivepack/Nightly_archivepack_owners_replace",
            None,
            true,
            || with([0, 0, 1, 1], |m| m.owners = true),
        ),
        case(
            "archivepack/MC_archivepack_per_owner",
            Some("Ambiguous"),
            false,
            || {
                with([0, 0, 1, 1], |m| {
                    (m.per_owner, m.era_wins, m.marks_kept) = (true, false, false);
                    (m.by_record, m.gone_filter, m.deletes) = (false, false, false);
                })
            },
        ),
        case(
            "archivepack/Nightly_archivepack_torn_crash",
            None,
            true,
            || with([1, 1, 0, 0], |_| {}),
        ),
        case(
            "archivepack/Nightly_archivepack_torn_replace",
            None,
            true,
            || with([1, 0, 1, 0], |_| {}),
        ),
        case(
            "archivepack/Nightly_archivepack_crash_replace",
            None,
            true,
            || with([0, 1, 1, 0], |_| {}),
        ),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Why: which node starts a compaction of an object, and with what, is what `owners`,
    /// `one_compactor` and `per_owner` change; `Duplicated` holds only while no node has one
    /// to start. A log deleted on its nodes, its chunk in an object node 0 put: by the store
    /// (no tomb yet) nothing is dead; by what node 0 knows (`per_owner`) the chunk is.
    #[test]
    fn a_compaction_is_its_compactor_s_by_its_rule() {
        let chunk = Chunk {
            to: 1,
            ..Chunk::default()
        };
        let mut obj = Obj {
            used: true,
            whole: true,
            ..Obj::default()
        };
        obj.e[0] = chunk;
        let mut s = ArchivePack::base().init()[0];
        (s.end[0], s.known[0], s.deleted[0], s.objs[0]) = (1, 1, true, obj);
        let starts = |m: &ArchivePack, s: &St, n: u8| {
            let mut out = vec![];
            m.step(s, &mut out);
            let c = out.iter().filter_map(|ns| ns.comp[n as usize]);
            c.map(|c| c.new).collect::<Vec<_>>()
        };
        let per_owner = ArchivePack {
            per_owner: true,
            ..ArchivePack::base()
        };
        assert_eq!(starts(&per_owner, &s, 0), [Obj::default()]);
        assert_eq!(starts(&per_owner, &s, 1), []);
        assert_eq!(starts(&ArchivePack::base(), &s, 0), []);
        // with its tomb in the store, the one compactor (0) drops it, and with `owners` the
        // node that put it (1)
        s.objs[1] = Obj {
            used: true,
            whole: true,
            tomb: [true, false],
            ..Obj::default()
        };
        let one = ArchivePack::base();
        assert_eq!(starts(&one, &s, 0).len(), 1);
        assert_eq!(starts(&one, &s, 1), []);
        assert!(one.compaction(&s, 1, 0).is_none() && one.compaction(&s, 0, 0).is_some());
        let owners = ArchivePack {
            owners: true,
            ..ArchivePack::base()
        };
        s.objs[0].owner = 1;
        assert_eq!(starts(&owners, &s, 0), []);
        assert_eq!(starts(&owners, &s, 1).len(), 1);
        assert!(owners.compaction(&s, 0, 0).is_none() && owners.compaction(&s, 1, 0).is_some());
    }

    #[test]
    fn the_design_holds_and_each_rule_is_needed() {
        for c in cases().into_iter().filter(|c| !c.nightly) {
            assert_eq!((c.run)().violated, c.expect, "{}", c.name);
        }
    }
}
