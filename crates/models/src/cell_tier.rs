//! `CellTier`: tiered streams on a cell (docs/SIMPLIFICATION.md, T), modelled before they are built.
//! A tiered stream's batches stay in the cell's archive (`CellBucket`, `crates/cell/src/bucket.rs`)
//! past the disk's age limit, until `remote_retention_ms`, and a cursor read below the disk's floor is
//! served by a ranged GET of the pack the table's index names. The promises are the old `Tiered`
//! model's (`tiered.rs`), on a replicated log: what one node decides is an op that every node applies
//! later, or never if the leader changes first. A node's config decides what goes only as the leader, by a
//! floor in the log (whether the stream is tiered is no config's: `Stream::tier`), and node 1's floor goes
//! with the disk's, as a leader's whose `remote_retention_ms` is its `retention_ms`.
//!
//! One cell of two nodes and one log; two streams: `A`, tiered (3 batches), and `B`, not (1). The log
//! is what is committed (`Tbl`, the table after the last op applied) and each node's view of it: the
//! leader's is the log (it applies as it commits, and a node applies all that is committed before it
//! leads), a follower's some table the log had before (applying is a jump to the newest, so every
//! earlier table is a follower's view at some time). The leader decides a floor, a pass's op and a
//! compaction's as an op (`pending`) that is applied later, after other ops, or dropped by a leader
//! change: what it decided from is not what the op is applied to. A pass reads the table, then puts its
//! packs and its state, then proposes its op: each a step, and the put may die (the next pass puts it
//! again) or land after an election, on the node that no longer leads. Such a node goes on with what it
//! began in the bucket (that put, its compaction's state and reap), beside the new leader's own pass and
//! compaction, and proposes nothing more. A
//! follower may be replaced empty and given the leader's snapshot.
//!
//! The bucket: packs (never one name twice) and runs, each with a state: the marks of the table it was
//! put from and the packs it names. A restore is `CellBucket`'s: every run's packs, as far as the newest
//! state (by the entry it was put at) says is live. A move's copy, and a restore's, reads a stream
//! through the same read path (`Readable` covers its cold reads) from where `FromStart` says.
//!
//! Each rule, what it is for, and the code it is to be (none built yet: the names are the plan's):
//! - `stored_first`: the disk drops a batch only once a run that holds it is logged as stored
//!   (`CellBucket`'s rule, `Core::drop`; off: `Kept`).
//! - `in_table`: the archive's index (stream → pack) is in the table, so in a snapshot (off: a node's
//!   own, from the ops it applied; one given a snapshot has none of what came before: `Readable`).
//! - `catch_up`: a cold read whose pack is gone (a 404) applies the log as far as the leader has it
//!   before it looks again (off: a node behind looks in the index it had: `Readable`).
//! - `retry_while`: and looks again while that names another pack (off, once: two compactions within
//!   one read take the rewrite the retry was given: `Readable`, the old model's find).
//! - `reap_after_apply`: a compaction deletes the old pack only once its op, naming the rewrite, is
//!   applied on the node that reaps (off: a leader change drops the op, the index names a pack gone:
//!   `Kept`).
//! - `restate`: the rewrite is named by a state of its run, put before the old pack goes (off: a restore
//!   finds a pack its run's state names gone: `Restores`).
//! - `state_as_read`: and only over the state the compaction read (a conditional put, or the like), or the
//!   compaction is given up: one that led may put it late, over what the new leader's compaction of the
//!   same run said (off: it names again a pack the other reaped: `Restores`). Every other put of the
//!   archive is of a new name (`PutMode::Create`); this is the one that writes over an object.
//! - `cut_as_stored`: compaction drops only below the floors a stored run's state has, not the table's
//!   own (off: the newest state in the bucket says live what was dropped, and a restore has a hole:
//!   `Restores`). So a pass is due for a floor's op alone, with no batch to store (`bucket::upload`'s
//!   runs are of entries, and a floor is one).
//! - `cut_by_table`: and by the table's floors, never the node's own config (node 1's says `A` is not
//!   tiered; off: it cuts `A` at the disk's floor: `Kept`).
//! - `floors_gate`: a cold read is served only what the node's table says is live, not whatever a pack
//!   still has (compaction comes later; off: `NoResurrect`).
//! - `start_at_remote`: a read from the start of a tiered stream begins at its remote floor (off: at the
//!   disk's, past batches the archive keeps: `FromStart`).
//! - `split`: a busy stream (`A`, past `split_stream_bytes`) is in packs of its own (off: a compaction for
//!   its age limit rewrites `B`'s batch too: `OthersWhole`).
//! - `paced_pass`: the upload cap paces the pass's puts, off the append path (off: on it, an append waits
//!   for the cap: `AckFree`). The archive's lag, and so the disk's retention, waits instead; every
//!   interleaving of a late pass is in the model already.
//!
//! More than is needed, of the plan's design: a delete need not ask the store, nor be refused while it
//! does not answer. The old engine asked because a node replaced empty knew nothing of a log the store
//! held; a cell's table has every batch's place and the delete is an op of its log, applied at its place
//! (`Delete` below asks nothing, and `NoResurrect` and `Restores` hold). Nor need the index be in a run's
//! state for a restore: a restore reads every run's packs, as `CellBucket`'s does, and a restored cell
//! archives what it was given again; only the floors and the deletes, in the state already, are needed.
//!
//! A late put holds as it is: its state has the marks of an older table, so it is not the newest a
//! restore takes once a later one is there, and before that a restore is of the table it read, as if
//! it had landed in time; its op is never proposed. Nor can a run's op roll the index back: ops are
//! applied in the order they were decided, each run ends at the table its pass read, and the op takes
//! the most of each and indexes only what is past what is stored.
//!
//! Not modelled: a torn put (`CellBucket`'s `confirm`, `by_union`); runs an emptied run's state
//! is dropped from (none is: a run's state stays, with no packs, or a restore would see a gap); the
//! store down (a read says try again, a pass and a compaction wait); the disk's room while a restore's
//! copy is stored again (`CellRoom`'s); what no index names (a late run's packs, a rewrite whose op was
//! dropped), which compaction never looks at, so the code must sweep it or deleted batches stay in the
//! bucket; a death within a reap (its state is put without the old pack's name before the pack goes); a read racing a delete (it may return what it began on, as a
//! node behind shows what its view has); more than one tiered stream (`split` stands for them).
//!
//! `Kept`: every batch of `A` live in the table and off the disk is in a pack the table's index names.
//! `Readable`: a cold read of a live batch returns it. `NoResurrect`: none returns one its node's table
//! says is not live. `FromStart`: a read from the start begins at the first live batch. `Restores`: the
//! bucket's packs a restore takes are there, and give every batch of `A` the newest state says is
//! live (`B`'s is `CellBucket`'s `Lost`).
//! `OthersWhole`: no compaction copies a batch of a stream it drops nothing of. `AckFree`: no append
//! waits for the upload cap.

use crate::checker::{Case, CheckResult, Model, check_safety};

/// `A`'s batches are bits `0..A`, `B`'s batch bit `A`.
const A: u8 = 3;
const NB: usize = A as usize + 1;
const BIT_B: u8 = 1 << A;
const ALL_A: u8 = BIT_B - 1;
const SLOTS: usize = 6;
const RUNS: usize = 3;
const NONE: u8 = u8::MAX;

/// A table: of the log as far as some op. (Every field but the index only grows, so of two states of
/// runs the later is the one with the more of each.)
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default)]
struct Tbl {
    a_end: u8,
    b_end: u8,
    /// How far a stored run has each stream.
    a_st: u8,
    b_st: u8,
    /// The disk's floors; `B`'s is its archive's too.
    disk_a: u8,
    disk_b: u8,
    /// `A`'s remote floor, and its delete's (`gone`: no more appends).
    rem: u8,
    del: u8,
    gone: bool,
    /// The floors of the newest stored run's state (`cut_as_stored`).
    cut_a: u8,
    cut_b: u8,
    /// The pack that holds each batch (`NONE`: none).
    idx: [u8; NB],
}

impl Tbl {
    fn floor_a(&self) -> u8 {
        self.rem.max(self.del)
    }
    /// Whether `A`'s batch `k`, acknowledged (each asked of is below `a_end`: under the disk's floor
    /// or a delete's), is to be served.
    fn live(&self, k: usize) -> bool {
        k as u8 >= self.floor_a()
    }
}

/// A run's state: the marks of the table it was put from, and the packs it names.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
struct Run {
    to: (u8, u8),
    floor_a: u8,
    disk_b: u8,
    packs: u8,
    /// Its state is in the bucket (it is put last).
    put: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
struct Pack {
    mask: u8,
    run: u8,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
enum Op {
    Stored(u8),
    Floor { disk_a: u8, disk_b: u8, rem: u8 },
    Compacted { old: u8, new: u8, drop: u8 },
    Delete,
}

/// A compaction: its rewrite put (`new`, `NONE`: dropped whole), the packs its run's state named then
/// (`base`); that state put again naming the rewrite (`stated`); its op proposed, and applied.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
struct Comp {
    node: u8,
    old: u8,
    new: u8,
    drop: u8,
    base: u8,
    stated: bool,
    proposed: bool,
    applied: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
struct Node {
    view: Tbl,
    /// The index the node reads by: the table's (`in_table`), or its own.
    idx: [u8; NB],
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
struct Read {
    node: u8,
    k: u8,
    slot: u8,
    last: bool,
    /// Not live in its node's table as it looked (a read racing a delete may return what it began on).
    dead: bool,
}

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
struct St {
    log: Tbl,
    nodes: [Node; 2],
    leader: u8,
    pending: [Option<Op>; 2],
    packs: [Option<Pack>; SLOTS],
    next: u8,
    runs: [Option<Run>; RUNS],
    /// Each node's pass (two may be at it: the leader, and one that led): its node, its run, and the packs it is to put (none: put, its op to propose).
    pass: [Option<(u8, u8, [u8; 2])>; 2],
    comp: [Option<Comp>; 2],
    read: Option<Read>,
    budget: u8,
    terms: u8,
    comps: u8,
    replaces: u8,
    reads: u8,
    failed: bool,
    served_dead: bool,
    others_copied: bool,
    ack_held: bool,
}

#[allow(clippy::struct_excessive_bools)]
struct Tier {
    /// `A`'s batches (at most `A`), `B`'s (at most 1), the passes, whether `A` may be deleted.
    a: u8,
    b: u8,
    passes: usize,
    delete: bool,
    terms: u8,
    comps: u8,
    replaces: u8,
    reads: u8,
    stored_first: bool,
    in_table: bool,
    catch_up: bool,
    retry_while: bool,
    reap_after_apply: bool,
    restate: bool,
    state_as_read: bool,
    cut_as_stored: bool,
    cut_by_table: bool,
    floors_gate: bool,
    start_at_remote: bool,
    split: bool,
    paced_pass: bool,
}

const TIER: Tier = Tier {
    a: A,
    b: 0,
    passes: 2,
    delete: true,
    terms: 1,
    comps: 2,
    replaces: 1,
    reads: 1,
    stored_first: true,
    in_table: true,
    catch_up: true,
    retry_while: true,
    reap_after_apply: true,
    restate: true,
    state_as_read: true,
    cut_as_stored: true,
    cut_by_table: true,
    floors_gate: true,
    start_at_remote: true,
    split: true,
    paced_pass: true,
};

fn bit(b: usize) -> u8 {
    1 << b
}

impl Tier {
    fn push(s: &mut St, op: Op) -> bool {
        match s.pending.iter().position(Option::is_none) {
            Some(i) => {
                s.pending[i] = Some(op);
                true
            }
            None => false,
        }
    }

    /// `Core::apply` of an op: every node does the same with it, whatever its config.
    fn apply(s: &mut St, op: Op) {
        let t = &mut s.log;
        match op {
            Op::Stored(r) => {
                let run = s.runs[r as usize].expect("a run's state is put before its op");
                // (it begins no later than what is stored, `CellBucket`'s `in_turn`: its pass read the
                // leader's table, and the ops of passes are applied in the order they were put)
                for b in 0..NB {
                    let (at, to) = match b < A as usize {
                        true => (t.a_st, run.to.0),
                        false => (t.b_st, run.to.1),
                    };
                    let k = if b < A as usize { b as u8 } else { 0 };
                    if k < at || k >= to {
                        continue;
                    }
                    // (the run's pack of the stream, for the range: whether it holds each batch of
                    // it is `Kept`'s to see)
                    let of = if b < A as usize { ALL_A } else { BIT_B };
                    let held = (0..SLOTS).find(|&p| {
                        run.packs & bit(p) != 0 && s.packs[p].is_some_and(|p| p.mask & of != 0)
                    });
                    t.idx[b] = held.map_or(NONE, |p| p as u8);
                }
                t.a_st = t.a_st.max(run.to.0);
                t.b_st = t.b_st.max(run.to.1);
                t.cut_a = t.cut_a.max(run.floor_a);
                t.cut_b = t.cut_b.max(run.disk_b);
            }
            Op::Floor {
                disk_a,
                disk_b,
                rem,
            } => {
                t.disk_a = t.disk_a.max(disk_a);
                t.disk_b = t.disk_b.max(disk_b);
                t.rem = t.rem.max(rem);
            }
            Op::Compacted { old, new, drop } => {
                for b in 0..NB {
                    if t.idx[b] == old {
                        t.idx[b] = if drop & bit(b) != 0 { NONE } else { new };
                    }
                }
                for c in s
                    .comp
                    .iter_mut()
                    .flatten()
                    .filter(|c| c.old == old && c.new == new)
                {
                    c.applied = true;
                }
            }
            Op::Delete => {
                if !t.gone {
                    (t.del, t.gone) = (t.a_end, true);
                }
            }
        }
    }

    /// A node applies the log as far as it is committed.
    fn catch_up(&self, s: &mut St, i: usize) {
        let n = &mut s.nodes[i];
        for b in 0..NB {
            if self.in_table || n.view.idx[b] != s.log.idx[b] {
                n.idx[b] = s.log.idx[b];
            }
        }
        n.view = s.log;
    }

    fn put(s: &mut St, mask: u8, run: u8) -> u8 {
        let p = s.next;
        s.packs[p as usize] = Some(Pack { mask, run });
        s.next += 1;
        p
    }

    fn appends(&self, s: &St, out: &mut Vec<St>) {
        let mut go = |f: &dyn Fn(&mut Tbl)| {
            let mut n = s.clone();
            if !self.paced_pass {
                if s.budget == 0 {
                    n.ack_held = true;
                    out.push(n);
                    return;
                }
                n.budget -= 1;
            }
            f(&mut n.log);
            self.catch_up(&mut n, s.leader as usize);
            out.push(n);
        };
        if !s.log.gone && s.log.a_end < self.a {
            go(&|t| t.a_end += 1);
        }
        if s.log.b_end < self.b {
            go(&|t| t.b_end += 1);
        }
    }

    /// The leader's decisions, from its view: each an op proposed.
    fn decide(&self, s: &St, out: &mut Vec<St>) {
        let l = s.leader as usize;
        let v = s.nodes[l].view;
        let mut propose = |op: Op| {
            let mut n = s.clone();
            if !s.pending.contains(&Some(op)) && Self::push(&mut n, op) {
                out.push(n);
            }
        };
        let (most_a, most_b) = match self.stored_first {
            true => (v.a_st, v.b_st),
            false => (v.a_end, v.b_end),
        };
        let floor = |disk_a, disk_b, rem| Op::Floor {
            disk_a,
            disk_b,
            rem,
        };
        if v.disk_a < most_a {
            // (node 1's config says `A` is not tiered: its remote floor goes with the disk's)
            let rem = if l == 1 { v.disk_a + 1 } else { v.rem };
            propose(floor(v.disk_a + 1, v.disk_b, rem));
        }
        if l == 0 && v.rem < v.disk_a {
            propose(floor(v.disk_a, v.disk_b, v.rem + 1));
        }
        if v.disk_b < most_b {
            propose(floor(v.disk_a, v.disk_b + 1, v.rem));
        }
        if self.delete && !v.gone {
            propose(Op::Delete);
        }
    }

    /// A pass (`bucket::upload`): the batches its view has not stored, in packs, and a state that
    /// names them; its op is proposed apart.
    fn pass(&self, s: &St, out: &mut Vec<St>) {
        let l = s.leader as usize;
        let v = s.nodes[l].view;
        let Some(r) = s
            .runs
            .iter()
            .position(Option::is_none)
            .filter(|&r| r < self.passes)
        else {
            return;
        };
        // (due for what the log has past the last stored run: a floor's op too)
        let marks = (v.floor_a(), v.disk_b) != (v.cut_a, v.cut_b);
        if s.pass[l].is_some() || (v.a_st == v.a_end && v.b_st == v.b_end && !marks) {
            return;
        }
        // (what its disk has of them: past `stored_first`, not all)
        let a = (v.a_st.max(v.disk_a)..v.a_end).fold(0, |m, k| m | bit(k as usize));
        let b = if v.b_st < v.b_end && v.disk_b == 0 {
            BIT_B
        } else {
            0
        };
        let mut n = s.clone();
        let groups = match self.split {
            true => [a, b],
            false => [a | b, 0],
        };
        n.runs[r] = Some(Run {
            to: (v.a_end, v.b_end),
            floor_a: v.floor_a(),
            disk_b: v.disk_b,
            packs: 0,
            put: false,
        });
        n.pass[l] = Some((l as u8, r as u8, groups));
        out.push(n);
    }

    /// A compaction (the archive's own retention): a pack the leader's index names, rewritten with what
    /// is above the cut.
    fn compact(&self, s: &St, out: &mut Vec<St>) {
        let l = s.leader as usize;
        let v = s.nodes[l].view;
        if s.comp[l].is_some() || s.comps == 0 || s.next as usize >= SLOTS {
            return;
        }
        let (mut cut_a, cut_b) = match self.cut_as_stored {
            true => (v.cut_a, v.cut_b),
            false => (v.floor_a(), v.disk_b),
        };
        if !self.cut_by_table && l == 1 {
            cut_a = cut_a.max(v.disk_a);
        }
        let dead = (0..cut_a.min(A)).fold(0, |m, k| m | bit(k as usize))
            | if cut_b > 0 { BIT_B } else { 0 };
        // (a pack named twice gives the same states twice, which the search takes once)
        for &p in s.nodes[l].idx.iter().filter(|&&p| p != NONE) {
            let Some(pack) = s.packs[p as usize] else {
                continue;
            };
            let drop = pack.mask & dead;
            if drop == 0 {
                continue;
            }
            let keep = pack.mask & !drop;
            let mut n = s.clone();
            n.comps -= 1;
            let new = match keep {
                0 => NONE,
                _ => Self::put(&mut n, keep, pack.run),
            };
            let base = s.runs[pack.run as usize].expect("a pack's run").packs;
            let copies_a = keep & ALL_A != 0 && drop & ALL_A == 0;
            let copies_b = keep & BIT_B != 0 && drop & BIT_B == 0;
            n.others_copied |= copies_a || copies_b;
            n.comp[l] = Some(Comp {
                base,
                stated: new == NONE || !self.restate,
                node: l as u8,
                old: p,
                new,
                drop,
                proposed: false,
                applied: false,
            });
            out.push(n);
        }
    }

    fn read_end(&self, s: &St, r: Read, out: &mut Vec<St>) {
        let (i, k) = (r.node as usize, r.k as usize);
        let mut n = s.clone();
        n.read = None;
        let has =
            |s: &St, p: u8| p != NONE && s.packs[p as usize].is_some_and(|p| p.mask & bit(k) != 0);
        if has(s, r.slot) {
            n.served_dead |= r.dead;
            out.push(n);
            return;
        }
        // a 404 (or no pack at all): look again
        if self.catch_up {
            self.catch_up(&mut n, i);
        }
        let again = n.nodes[i].idx[k];
        if !n.nodes[i].view.live(k) && self.floors_gate {
            // (it went meanwhile: the read is refused)
        } else if !r.last && again != r.slot {
            n.read = Some(Read {
                slot: again,
                last: !self.retry_while,
                // (as it began: with `floors_gate` it is live still, or was refused above)
                ..r
            });
        } else if s.log.live(k) {
            n.failed = true;
        }
        out.push(n);
    }
}

impl Model for Tier {
    type State = St;

    fn init(&self) -> Vec<St> {
        let t = Tbl {
            idx: [NONE; NB],
            ..Tbl::default()
        };
        let node = Node {
            view: t,
            idx: [NONE; NB],
        };
        vec![St {
            log: t,
            nodes: [node; 2],
            leader: 0,
            pending: [None; 2],
            packs: [None; SLOTS],
            next: 0,
            runs: [None; RUNS],
            pass: [None; 2],
            comp: [None; 2],
            read: None,
            budget: 1,
            terms: self.terms,
            comps: self.comps,
            replaces: self.replaces,
            reads: self.reads,
            failed: false,
            served_dead: false,
            others_copied: false,
            ack_held: false,
        }]
    }

    fn next(&self, s: &St, out: &mut Vec<St>) {
        let l = s.leader;
        self.appends(s, out);
        self.decide(s, out);
        if s.next as usize + 2 <= SLOTS {
            self.pass(s, out);
        }
        self.compact(s, out);
        // Commit: the first op proposed, applied to the log.
        if let Some(op) = s.pending[0] {
            let mut n = s.clone();
            n.pending = [s.pending[1], None];
            Self::apply(&mut n, op);
            self.catch_up(&mut n, l as usize);
            out.push(n);
        }
        // A pass's op: proposed by its node if it still leads, or left (the run in the bucket, never
        // logged as stored).
        for (node, r, groups) in s.pass.into_iter().flatten() {
            let run = s.runs[r as usize].expect("a pass's run");
            if !run.put {
                // Its put, on the node that began it, though another leads by now: its packs, then
                // its state. Or it dies first (a timeout, a crash): the next pass puts them again.
                let mut n = s.clone();
                let mut packs = 0;
                let room = s.next as usize + groups.iter().filter(|&&m| m != 0).count() <= SLOTS;
                for m in groups.into_iter().filter(|&m| m != 0) {
                    packs |= bit(Self::put(&mut n, m, r) as usize);
                }
                n.runs[r as usize] = Some(Run {
                    packs,
                    put: true,
                    ..run
                });
                if room {
                    out.push(n);
                }
                let mut n = s.clone();
                n.pass[node as usize] = None;
                n.runs[r as usize] = None;
                out.push(n);
            } else {
                let mut n = s.clone();
                n.pass[node as usize] = None;
                if node != l || Self::push(&mut n, Op::Stored(r)) {
                    out.push(n);
                }
            }
        }
        for c in s.comp.into_iter().flatten() {
            let mut n = s.clone();
            if !c.stated {
                // Its run's state put again, on the node that began it, though another leads by now.
                let w = s.packs[c.new as usize].expect("a rewrite").run as usize;
                let run = n.runs[w].as_mut().expect("a pack's run");
                if self.state_as_read && run.packs != c.base {
                    n.comp[c.node as usize] = None;
                } else {
                    run.packs = c.base | bit(c.new as usize);
                    n.comp[c.node as usize] = Some(Comp { stated: true, ..c });
                }
                out.push(n);
            } else if !c.proposed {
                // Its op, or it is given up (its node no longer leads).
                let op = Op::Compacted {
                    old: c.old,
                    new: c.new,
                    drop: c.drop,
                };
                if c.node != l {
                    n.comp[c.node as usize] = None;
                    out.push(n);
                } else if Self::push(&mut n, op) {
                    n.comp[c.node as usize] = Some(Comp {
                        proposed: true,
                        ..c
                    });
                    out.push(n);
                }
            } else if !self.reap_after_apply
                // (its node has applied it: its table names the old pack nowhere, which no op
                // after it does again)
                || (c.applied && !s.nodes[c.node as usize].view.idx.contains(&c.old))
            {
                // Reap (`Packer::reap`): the old pack, and its name from its run's state.
                n.comp[c.node as usize] = None;
                // (another node's compaction of the same pack may have reaped it)
                let Some(run) = s.packs[c.old as usize].map(|p| p.run) else {
                    out.push(n);
                    continue;
                };
                n.packs[c.old as usize] = None;
                if self.restate {
                    let run = n.runs[run as usize].as_mut().expect("a pack's run");
                    run.packs &= !bit(c.old as usize);
                }
                out.push(n);
            }
        }
        for i in 0..2 {
            // Apply
            if s.nodes[i].view != s.log {
                let mut n = s.clone();
                self.catch_up(&mut n, i);
                out.push(n);
            }
            // A node replaced empty, given the leader's snapshot.
            if i != l as usize && s.replaces > 0 {
                let mut n = s.clone();
                n.replaces -= 1;
                n.nodes[i] = Node {
                    view: s.log,
                    idx: if self.in_table { s.log.idx } else { [NONE; NB] },
                };
                out.push(n);
            }
            // A cold read of `A` below the node's disk.
            let v = s.nodes[i].view;
            if s.read.is_none() && s.reads > 0 {
                for k in 0..v.disk_a.min(v.a_end) {
                    if self.floors_gate && !v.live(k as usize) {
                        continue;
                    }
                    let mut n = s.clone();
                    n.reads -= 1;
                    n.read = Some(Read {
                        node: i as u8,
                        k,
                        slot: s.nodes[i].idx[k as usize],
                        last: false,
                        dead: !v.live(k as usize),
                    });
                    out.push(n);
                }
            }
        }
        if let Some(r) = s.read {
            self.read_end(s, r, out);
        }
        // Lead: the other node; what was proposed and not committed kept or dropped.
        if s.terms > 0 {
            for drop in [false, true] {
                let mut n = s.clone();
                n.terms -= 1;
                n.leader ^= 1;
                let to = n.leader as usize;
                self.catch_up(&mut n, to);
                if drop {
                    n.pending = [None; 2];
                    // (a compaction whose op is gone reaps nothing: its node is told so)
                    if self.reap_after_apply {
                        n.comp = n.comp.map(|c| c.filter(|c| !c.proposed || c.applied));
                    }
                }
                out.push(n);
            }
        }
        // The upload cap's next second.
        if s.budget == 0 {
            let mut n = s.clone();
            n.budget = 1;
            out.push(n);
        }
    }

    fn check_inv(&self, s: &St, _: bool) -> Result<(), &'static str> {
        let t = &s.log;
        let has = |p: u8, b: usize| {
            p != NONE && s.packs[p as usize].is_some_and(|p| p.mask & bit(b) != 0)
        };
        for k in 0..t.disk_a.min(A) as usize {
            if t.live(k) && !has(t.idx[k], k) {
                return Err("Kept");
            }
        }
        if s.failed {
            return Err("Readable");
        }
        if s.served_dead {
            return Err("NoResurrect");
        }
        for n in &s.nodes {
            let v = &n.view;
            let start = match self.start_at_remote {
                true => v.floor_a(),
                false => v.disk_a.max(v.del),
            };
            if (0..start.min(A)).any(|k| v.live(k as usize)) {
                return Err("FromStart");
            }
        }
        // A restore: every run's packs, as far as the newest state says is live.
        let runs = s.runs.iter().flatten().filter(|r| r.put);
        if let Some(newest) = runs.clone().max_by_key(|r| (r.to, r.floor_a, r.disk_b)) {
            let mut got = 0;
            for r in runs {
                for p in (0..SLOTS).filter(|&p| r.packs & bit(p) != 0) {
                    match s.packs[p] {
                        Some(p) => got |= p.mask,
                        None => return Err("Restores"),
                    }
                }
            }
            // (of `A`: a stream that is not tiered is `CellBucket`'s)
            let live = (newest.floor_a..newest.to.0).fold(0, |m, k| m | bit(k as usize));
            if got & live != live {
                return Err("Restores");
            }
        }
        if s.others_copied {
            return Err("OthersWhole");
        }
        if s.ack_held {
            return Err("AckFree");
        }
        Ok(())
    }
}

macro_rules! cases {
    ($($name:literal, $expect:expr, $nightly:literal, $model:expr;)*) => {
        vec![$(Case {
            name: concat!("cell_tier/", $name),
            spec: "CellTier",
            source_file: file!(),
            expect: $expect,
            nightly: $nightly,
            run: || -> CheckResult { check_safety(&$model) },
        }),*]
    };
}

#[rustfmt::skip]
pub fn cases() -> Vec<Case> {
    cases! {
        "MC_tier", None, false, TIER;
        "MC_tier_two_streams", None, false, Tier { b: 1, delete: false, ..TIER };
        "MC_tier_blind_restate", Some("Restores"), false, Tier { state_as_read: false, ..TIER };
        "Nightly_tier", None, true, Tier { passes: RUNS, ..TIER };
        "MC_tier_drops_first", Some("Kept"), false, Tier { stored_first: false, ..TIER };
        "MC_tier_own_index", Some("Readable"), false, Tier { in_table: false, ..TIER };
        "MC_tier_no_catch_up", Some("Readable"), false, Tier { catch_up: false, ..TIER };
        "MC_tier_retry_once", Some("Readable"), false, Tier { retry_while: false, passes: 3, terms: 0, replaces: 0, delete: false, ..TIER };
        "MC_tier_reaps_early", Some("Kept"), false, Tier { reap_after_apply: false, ..TIER };
        "MC_tier_no_restate", Some("Restores"), false, Tier { restate: false, ..TIER };
        "MC_tier_cut_by_log", Some("Restores"), false, Tier { cut_as_stored: false, ..TIER };
        "MC_tier_cut_by_config", Some("Kept"), false, Tier { cut_by_table: false, ..TIER };
        "MC_tier_no_floors_gate", Some("NoResurrect"), false, Tier { floors_gate: false, ..TIER };
        "MC_tier_start_on_disk", Some("FromStart"), false, Tier { start_at_remote: false, ..TIER };
        "MC_tier_shared_packs", Some("OthersWhole"), false, Tier { b: 1, delete: false, split: false, ..TIER };
        "MC_tier_cap_on_appends", Some("AckFree"), false, Tier { paced_pass: false, ..TIER };
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Why: the PR configs as a test, so a mutant of the model fails under `cargo test` as it does
    /// under `leader0-models pr`: the design holds, each rule is needed, and a step that a change
    /// drops or a bound it moves shows in how many states each goes through.
    #[test]
    fn the_design_holds_and_each_rule_is_needed_over_the_states_it_has() {
        let got: Vec<_> = cases()
            .iter()
            .filter(|c| !c.nightly)
            .map(|c| {
                let r = (c.run)();
                (c.name, r.violated, r.distinct)
            })
            .collect();
        let want = [
            ("cell_tier/MC_tier", None, 2_290_184),
            ("cell_tier/MC_tier_two_streams", None, 8_022_548),
            ("cell_tier/MC_tier_blind_restate", Some("Restores"), 916_694),
            ("cell_tier/MC_tier_drops_first", Some("Kept"), 103),
            ("cell_tier/MC_tier_own_index", Some("Readable"), 16_757),
            ("cell_tier/MC_tier_no_catch_up", Some("Readable"), 1_261_730),
            ("cell_tier/MC_tier_retry_once", Some("Readable"), 1_391_030),
            ("cell_tier/MC_tier_reaps_early", Some("Kept"), 651_921),
            ("cell_tier/MC_tier_no_restate", Some("Restores"), 22_762),
            ("cell_tier/MC_tier_cut_by_log", Some("Restores"), 24_157),
            ("cell_tier/MC_tier_cut_by_config", Some("Kept"), 28_017),
            (
                "cell_tier/MC_tier_no_floors_gate",
                Some("NoResurrect"),
                15_655,
            ),
            ("cell_tier/MC_tier_start_on_disk", Some("FromStart"), 2222),
            (
                "cell_tier/MC_tier_shared_packs",
                Some("OthersWhole"),
                132_160,
            ),
            ("cell_tier/MC_tier_cap_on_appends", Some("AckFree"), 18),
        ];
        assert_eq!(got, want);
    }
}
