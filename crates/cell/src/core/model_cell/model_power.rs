//! The cell of `model_cell`, whose nodes also lose power: what was not synced is gone, or some of
//! it is (`disk`). It is cut in the middle of what a node does to its files: a segment's seal and
//! its snapshot, a peer's copy taken in and put in place, retention's unlinks, a start, a round.
//! The disk as a power loss may leave it after each call of that (some of them, if they are many) is
//! opened by itself: the node starts, and has what it said it had. One of them may be what
//! the node goes on with. All its writes are lost and torn so, its log's (`leader0-storage`) with
//! its own. The node's loop and its threads are not in it.
use super::*;
use crate::disk::{Disk, Image, Op, Order, Recorder, place};
use std::path::PathBuf;

const KINDS: [&str; 6] = ["seal", "copy", "take", "drop", "start", "round"];

#[derive(Clone, Copy, Debug, Default)]
struct Tally {
    /// Of each kind: how often it was cut before its end, and how many disks were opened.
    cut: [usize; 6],
    opened: [usize; 6],
    /// Power losses that the cell went on from, wherever they came.
    lost: usize,
}

/// What a node told others, and has to have after any power loss.
struct Was {
    me: u64,
    hard: HardState,
    terms: BTreeMap<u64, u64>,
}

fn was(c: &Core<Req>) -> Was {
    let (first, last) = (c.wal.store.first(), c.last());
    Was {
        me: c.me,
        hard: c.hard(),
        terms: (first..=last)
            .filter_map(|i| Some((i, c.wal.store.term_of(i)?)))
            .collect(),
    }
}

struct Power {
    s: Sim,
    rng: StdRng,
    disks: Vec<Recorder>,
    tally: Tally,
    orders: &'static [Order],
}

impl Power {
    fn new(seed: u64, orders: &'static [Order]) -> Power {
        let mut s = Sim::new(seed);
        (0..N).for_each(|n| s.stop(n));
        let disks = (0..N).map(|n| Recorder::new(&s.cfg(n).dir)).collect();
        (0..N).for_each(|n| s.start(n));
        Power {
            s,
            rng: StdRng::seed_from_u64(seed ^ 0x0063_7574),
            disks,
            tally: Tally::default(),
            orders,
        }
    }

    /// Node `n` starts on disk `i`, a copy of its own after a power loss.
    fn opens(&mut self, n: u32, i: &Image, was: &Was, now: &Was, what: &str) {
        let at = self.s.dir.path().join("cut");
        place(i, &at);
        let mut cfg = self.s.cfg(n);
        cfg.log.dir = at.join(LOG);
        cfg.dir = at;
        let seed = self.s.seed;
        let c = Core::<Req>::open(cfg, 1).unwrap_or_else(|e| {
            let kept = std::env::temp_dir().join(format!("cell-cut-{seed}"));
            place(i, &kept);
            panic!(
                "seed {seed} node {n}, {what}: {e:#}\nits disk: {}",
                kept.display()
            )
        });
        let what = format!("seed {seed} node {n}, {what}");
        assert_eq!(c.me, was.me, "{what}: another name");
        let (h, w) = (c.hard(), &was.hard);
        assert!(
            h.term > w.term || h.term == w.term && (w.vote == 0 || h.vote == w.vote),
            "{what}: it voted {w:?}, and has {h:?}"
        );
        // (an entry that another leader's took the place of meanwhile may be gone)
        let end = now.terms.last_key_value().map_or(0, |x| *x.0);
        for (i, t) in was.terms.range(c.wal.store.first().min(c.last() + 1)..) {
            let got = c.wal.store.term_of(*i);
            assert!(
                got == Some(*t) || *i > end || got.is_some() && got == now.terms.get(i).copied(),
                "{what}: entry {i} of term {t} is {got:?}"
            );
        }
        // (its table, segments and log go together: every batch that is to be there reads)
        let own = self.s.nodes[n as usize].core.replace(c);
        self.s.seen(n);
        self.s.nodes[n as usize].core = own;
    }

    /// Opens what is left by a power loss after each of `ops`, done from `disk` on.
    fn cuts(&mut self, kind: usize, n: u32, (disk, ops): (&Disk, &[Op]), was: &Was, now: &Was) {
        if let Some(d) = self.disks[n as usize].differs() {
            panic!("the notes of a {} lack a call: {d}", KINDS[kind]);
        }
        let mut d = disk.clone();
        for k in 0..=ops.len() {
            if k > 0 {
                d.apply(&ops[k - 1]);
            }
            // (some of those of a long one: the seeds come to all)
            if !self
                .rng
                .random_bool((16.0 / (ops.len() + 1) as f64).min(1.0))
            {
                continue;
            }
            for &order in self.orders {
                let more = [0.0, 0.5, 1.0][self.rng.random_range(0..3)];
                let i = d.lost(order, more, &mut self.rng);
                let of = ops.len();
                let next = ops.get(k);
                let what = format!(
                    "{} cut after {k} of {of}, before {}, {order:?} {more}",
                    KINDS[kind],
                    next.map_or("its end".into(), short)
                );
                self.tally.opened[kind] += 1;
                // (a copy's is the other node)
                let was = if k == of && kind != 1 { now } else { was };
                self.opens(n, &i, was, now, &what);
            }
        }
    }

    /// The node goes on, after a while, with what a power loss left of its disk after some of
    /// `ops`, or after them all.
    fn cut(&mut self, kind: usize, n: u32, (mut disk, ops): (Disk, Vec<Op>), all: bool) {
        let k = match all {
            true => ops.len(),
            false => self.rng.random_range(0..=ops.len()),
        };
        self.tally.lost += 1;
        self.tally.cut[kind] += (0 < k && k < ops.len()) as usize;
        ops[..k].iter().for_each(|op| disk.apply(op));
        let order = self.orders[self.rng.random_range(0..self.orders.len())];
        let more = [0.0, 0.5, 1.0][self.rng.random_range(0..3)];
        let i = disk.lost(order, more, &mut self.rng);
        self.s.nodes[n as usize].seal = None;
        if self.s.nodes[n as usize].core.is_some() {
            self.s.stop(n);
        }
        self.s.nodes[n as usize].down_for = self.rng.random_range(1..15);
        self.disks[n as usize].put(&i);
    }

    fn start(&mut self, kind: usize, n: u32, had: &Was) {
        let disk = self.disks[n as usize].begin();
        self.s.start(n);
        let ops = self.disks[n as usize].end();
        let now = was(self.s.core(n));
        self.cuts(kind, n, (&disk, &ops), had, &now);
        if self.rng.random_bool(0.5) {
            self.cut(kind, n, (disk, ops), false);
        }
    }

    fn power(&mut self, n: u32) {
        let Some(c) = &self.s.nodes[n as usize].core else {
            return;
        };
        let (had, last) = (was(c), c.last());
        let drops = c.sealed_drop.0 > c.unlinked;
        let seals = self.s.nodes[n as usize].seal.is_some();
        // (a copy takes the place only of what it goes past, as when a node asks for one)
        let from = (0..N).find(|&m| {
            let c = self.s.nodes[m as usize].core.as_ref();
            m != n && c.is_some_and(|c| c.applied >= last && c.formed() && c.applied > 0)
        });
        let kind = match self.rng.random_range(0..100) {
            _ if drops => 3,
            0..50 if seals => 0,
            50..70 if from.is_some() && c.formed() => 1,
            70..85 => 4,
            85.. => 5,
            _ => return,
        };
        let i = n as usize;
        let end = self.rng.random_bool(0.5);
        match kind {
            1 => {
                let from = self.s.nodes[from.unwrap() as usize].core.as_ref().unwrap();
                let mut b = vec![];
                let (store, said) = (&from.wal.store, from.say());
                crate::copy::send(&from.cfg.dir, store, from.applied, &said, &mut b).unwrap();
                // (its entries may have been others than the cell's)
                let theirs = was(from);
                let cfg = self.s.cfg(n);
                let c = self.s.core(n);
                let (hard, own) = (c.hard(), c.disk());
                let disk = self.disks[i].begin();
                // (what its own log ends with has no part here: the power goes while a copy is written)
                let none = (0, 0);
                crate::copy::receive(&mut &b[..], &cfg.dir, &cfg.log, &hard, none, own, &|_| true)
                    .unwrap();
                let ops = self.disks[i].end();
                self.cuts(kind, n, (&disk, &ops), &had, &theirs);
                if end {
                    return self.cut(kind, n, (disk, ops), false);
                }
                self.s.copies += 1;
                self.s.nodes[i].seal = None;
                self.s.stop(n);
                self.start(2, n, &had);
            }
            4 => {
                self.s.nodes[i].seal = None;
                self.s.stop(n);
                self.start(kind, n, &had);
            }
            _ => {
                let disk = self.disks[i].begin();
                match kind {
                    0 => self.s.seal(n),
                    // (what it is about to send may go: a round's sync is not in it)
                    3 => self.s.round(n, end),
                    _ => self.s.round(n, false),
                }
                let ops = self.disks[i].end();
                let now = self.s.nodes[i].core.as_ref().map(was);
                let now = now.as_ref().unwrap_or(&had);
                // (a round may have ended in a copy, and a start with it)
                if self.s.nodes[i].core.is_some() {
                    self.cuts(kind, n, (&disk, &ops), &had, now);
                }
                if end {
                    // (a round's answers went out with its end)
                    self.cut(kind, n, (disk, ops), kind == 5);
                }
            }
        }
    }

    fn step(&mut self) {
        self.s.step(true);
        for n in 0..N {
            let node = &self.s.nodes[n as usize];
            let drops = (node.core.as_ref()).is_some_and(|c| c.sealed_drop.0 > c.unlinked);
            let p = match node.seal.is_some() {
                _ if drops => 0.5,
                true => 0.01,
                false => 0.001,
            };
            if self.rng.random_bool(p) {
                self.power(n);
            }
        }
    }
}

fn short(op: &Op) -> String {
    match op {
        Op::Write(id, at, b) => format!("Write({id}, {at}, {} bytes)", b.len()),
        op => format!("{op:?}"),
    }
}

fn run(seed: u64, steps: usize, orders: &'static [Order]) -> Tally {
    let mut p = Power::new(seed, orders);
    for _ in 0..steps {
        p.step();
    }
    let s = &mut p.s;
    for i in 0.. {
        assert!(i < 60_000, "seed {seed}: the cell did not come together");
        s.rest(i);
        s.step(false);
        if i % 500 == 0 && s.whole() && !s.acked.is_empty() && s.answered() {
            break;
        }
    }
    for n in 0..N {
        let seen = s.seen(n);
        for (k, ident) in &s.acked {
            let lacks = s.owed(k) && seen.get(k) != Some(ident);
            assert!(!lacks, "seed {seed}: node {n} lacks {k:?}");
        }
    }
    p.tally
}

/// Why: a node whose machine loses power has less than one that was killed: the page cache goes,
/// and the names no directory's sync covered. It starts all the same wherever that cuts it, and has
/// every vote and entry it told of, or the cell loses what it acknowledged.
#[test]
fn a_power_loss_at_any_call_leaves_a_disk_the_node_starts_on_with_all_it_told() {
    let var = |n: &str, or: u64| std::env::var(n).map_or(or, |s| s.parse().unwrap());
    let (from, seeds) = (var("CELL_FROM", 0), var("CELL_SEEDS", 24));
    let orders: &'static [Order] = match std::env::var("CELL_ORDER").as_deref() {
        Ok("one") => &[Order::One],
        Ok("each") => &[Order::Each],
        Ok("any") => &[Order::Any],
        _ => &[Order::One, Order::Each, Order::Any],
    };
    let next = std::sync::atomic::AtomicU64::new(from);
    let (sum, failed) = (
        std::sync::Mutex::new(Tally::default()),
        std::sync::Mutex::new(vec![]),
    );
    std::thread::scope(|t| {
        for _ in 0..4 {
            t.spawn(|| {
                loop {
                    let seed = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    if seed >= from + seeds {
                        break;
                    }
                    match std::panic::catch_unwind(|| run(seed, 15_000, orders)) {
                        Err(_) => failed.lock().unwrap().push(seed),
                        Ok(t) => {
                            let mut sum = sum.lock().unwrap();
                            sum.lost += t.lost;
                            for i in 0..KINDS.len() {
                                sum.cut[i] += t.cut[i];
                                sum.opened[i] += t.opened[i];
                            }
                        }
                    }
                }
            });
        }
    });
    let (sum, failed) = (sum.into_inner().unwrap(), failed.into_inner().unwrap());
    eprintln!("{KINDS:?}: {sum:?}");
    assert!(
        failed.is_empty(),
        "failed (CELL_FROM=<seed> CELL_SEEDS=1): {failed:?}"
    );
    // (each was cut in the middle, or the run proves nothing of it)
    assert!(seeds < 24 || sum.cut[..5].iter().all(|&n| n > 0), "{sum:?}");
}

/// Why: a disk that says it synced and did not takes what a node told its peers with it, and no
/// protocol gives that back. The node must not make it worse: it starts, or says what is wrong with its files;
/// it does not fall over, and shows no reader a stream with a hole or other bytes in it.
#[test]
fn a_node_on_a_disk_that_lied_starts_or_says_what_is_wrong() {
    let var = |n: &str, or: u64| std::env::var(n).map_or(or, |s| s.parse().unwrap());
    let (from, seeds) = (var("CELL_FROM", 0), var("CELL_SEEDS", 24));
    // started with all it told, with less, and not
    let (mut all, mut less, mut why) = (0, 0, BTreeMap::<String, usize>::new());
    let mut bad = vec![];
    for seed in from..from + seeds {
        let mut p = Power::new(seed, &[Order::Any]);
        p.disks.iter().for_each(Recorder::lying);
        for step in 0..15_000 {
            p.s.step(true);
            let n = p.rng.random_range(0..N);
            if !p.rng.random_bool(0.005) || p.s.nodes[n as usize].core.is_none() {
                continue;
            }
            let more = [0.0, 0.5][p.rng.random_range(0..2)];
            let i = p.disks[n as usize]
                .lies()
                .lost(Order::Any, more, &mut p.rng);
            let told = was(p.s.core(n));
            let at = p.s.dir.path().join("cut");
            place(&i, &at);
            let mut cfg = p.s.cfg(n);
            cfg.log.dir = at.join(LOG);
            cfg.dir = at;
            let own = p.s.nodes[n as usize].core.take();
            let got = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let c = Core::<Req>::open(cfg, 1).map_err(|e| format!("{e:#}"))?;
                let kept = c.me == told.me && c.hard().term >= told.hard.term;
                let kept = kept && c.last() >= told.terms.last_key_value().map_or(0, |x| *x.0);
                p.s.nodes[n as usize].core = Some(c);
                p.s.seen(n);
                Ok::<_, String>(kept)
            }));
            p.s.nodes[n as usize].core = own;
            match got {
                Ok(Ok(true)) => all += 1,
                Ok(Ok(false)) => less += 1,
                Ok(Err(e)) => {
                    // (without the names and numbers in it)
                    let e = e.replace(&p.s.dir.path().display().to_string(), "");
                    let e: String = e.chars().filter(|c| !c.is_ascii_digit()).collect();
                    *why.entry(e).or_default() += 1;
                }
                // (a read that says so is not one with a hole)
                Err(e)
                    if e.downcast_ref::<String>()
                        .is_some_and(|e| e.contains("corrupt:")) =>
                {
                    *why.entry("a read that names the file".into()).or_default() += 1;
                }
                Err(_) => {
                    let kept = std::env::temp_dir().join(format!("cell-lied-{seed}-{step}"));
                    place(&i, &kept);
                    bad.push(kept);
                }
            }
        }
    }
    eprintln!("started with all {all}, with less {less}; did not: {why:#?}");
    assert!(bad.is_empty(), "fell over, or showed a hole: {bad:?}");
}

/// Why: the mark that stops a node of leader0 up to 0.10 (`mark`) is written once, before the disk
/// has a name. Had a power loss left the name and not the mark, no later start would write it, and
/// that node would take the disk for an empty one of its own.
#[test]
fn a_disk_with_a_name_has_its_mark() {
    let s = Sim::new(0);
    let at = s.dir.path().join("fresh");
    std::fs::create_dir(&at).unwrap();
    let mut cfg = s.cfg(0);
    cfg.log.dir = at.join(LOG);
    cfg.dir = at.clone();
    let r = Recorder::new(&at);
    let mut disk = r.begin();
    drop(Core::<Req>::open(cfg, 1).unwrap());
    let ops = r.end();
    let mark = PathBuf::from("log").join("MANIFEST");
    let whole = std::fs::read(at.join(&mark)).unwrap();
    let mut rng = StdRng::seed_from_u64(0);
    let mut named = [0; 3];
    for k in 0..=ops.len() {
        for (o, order) in [Order::Any, Order::Each, Order::One]
            .into_iter()
            .enumerate()
        {
            for _ in 0..200 {
                let i = disk.lost(order, 0.5, &mut rng);
                if i.contains_key(Path::new("cell.json")) {
                    named[o] += 1;
                    let got = i.get(&mark).and_then(|b| b.as_ref());
                    assert!(
                        got == Some(&whole),
                        "{order:?}, after {k} calls: a name and no mark"
                    );
                }
            }
        }
        if let Some(op) = ops.get(k) {
            disk.apply(op);
        }
    }
    assert!(named.iter().all(|&n| n > 0), "{named:?}");
}

/// File `name` in `dir` as a process leaves it that ends between its rename and the directory's sync.
fn only_named(dir: &Path, name: &str) {
    let (named, tmp) = (dir.join(name), dir.join("tmp"));
    std::fs::rename(&named, &tmp).unwrap();
    std::fs::File::open(dir).unwrap().sync_all().unwrap();
    std::fs::rename(&tmp, &named).unwrap();
}

/// Why: a process may end between a file's rename and the sync of its directory. The next one finds the
/// file, for the system has it, and joins a cell under the name in it. A power loss after that would
/// take the file away, had the start not synced the directory first; and the directory with all in
/// it, had it not synced its parent.
#[test]
fn a_start_has_on_disk_the_name_that_a_process_before_it_left() {
    let s = Sim::new(0);
    let up = s.dir.path().join("up");
    std::fs::create_dir(&up).unwrap();
    let r = Recorder::new(&up);
    let at = up.join("n");
    let mut cfg = s.cfg(0);
    (cfg.dir, cfg.log.dir) = (at.clone(), at.join(LOG));
    drop(Core::<Req>::open(cfg.clone(), 1).unwrap());
    only_named(&at, "cell.json");
    let is_there = |r: &Recorder| {
        let i = r
            .begin()
            .lost(Order::Any, 0.0, &mut StdRng::seed_from_u64(0));
        i.contains_key(Path::new("n/cell.json"))
    };
    assert!(!is_there(&r));
    let c = Core::<Req>::open(cfg, 2).unwrap();
    assert!(is_there(&r), "it runs on a name that is not on disk");
    drop(c);
}

/// Why: the same of a snapshot: the next process goes by it, and has the log let go of what it covers.
/// Then the power goes, and with it the snapshot, had the start not synced its directory: the one
/// before it needs entries that no disk of this node has any more.
#[test]
fn a_start_lets_go_of_no_entry_for_a_snapshot_that_is_not_on_disk() {
    let (mut s, l) = aged();
    let n = (l + 1) % N;
    s.stop(n);
    let dir = s.cfg(n).dir;
    let r = Recorder::new(&dir);
    s.start(n);
    (0..300).for_each(|_| turn(&mut s));
    (0..N).for_each(|n| s.core(n).cfg.retention_ms = Some(1));
    // a segment is full, whose snapshot has the log let go of some
    let drops = |s: &mut Sim| {
        let c = s.core(n);
        c.sealed_drop.1 > c.unlinked && s.nodes[n as usize].seal.is_some()
    };
    let i = (0..2_000).find(|_| {
        drops(&mut s) || {
            turn(&mut s);
            false
        }
    });
    assert!(i.is_some(), "nothing was dropped");
    // (or all there is goes by its age, and nothing is left to compare)
    (0..N).for_each(|n| s.core(n).cfg.retention_ms = None);
    let last = |dir: &Path| {
        let n = *seg::list(dir, "snap").unwrap().last().unwrap();
        seg::name(dir, "snap", n)
    };
    let was = last(&dir);
    let old = std::fs::read(&was).unwrap();
    s.seal(n);
    let now = last(&dir);
    assert_ne!(was, now);
    // the process ends between its rename and the sync: the one before it is still there
    let first = s.core(n).wal.store.first();
    s.nodes[n as usize].core = None;
    seg::place(&was, |w| Ok(w.write_all(&old)?), |_| Ok(())).unwrap();
    only_named(&dir, now.file_name().unwrap().to_str().unwrap());
    // the next one starts, and lets go of what that snapshot covers
    let mut c = Core::<Req>::open(s.cfg(n), 2).unwrap();
    c.begin(s.now, &mut Out::default()).unwrap();
    assert!(c.wal.store.first() > first, "the log let go of nothing");
    drop(c);
    r.put(&(r.begin()).lost(Order::Any, 0.0, &mut StdRng::seed_from_u64(0)));
    // and goes on as if nothing had been: it has what the others have
    s.start(n);
    (0..300).for_each(|_| turn(&mut s));
    let (has, all) = (s.seen(n), s.seen(l));
    assert!(
        !all.is_empty() && has == all,
        "{} of {}",
        has.len(),
        all.len()
    );
}
