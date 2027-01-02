//! `CellTier`: tiered streams on a cell, modelled before they are built.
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
//! earlier table is a follower's view at some time). The leader decides a floor and a pass's op as an
//! op (`pending`) that is applied later, after other ops, or dropped by a leader change: what it decided
//! from is not what the op is applied to. A pass reads the table, then puts its packs and its state,
//! then proposes its op: each a step, and the put may die (the next pass puts it again) or land after an
//! election, on the node that no longer leads. Such a node goes on with what it began in the bucket
//! (that put, a sweep), beside the new leader's own, and proposes nothing more. A follower may be
//! replaced empty and given the leader's snapshot.
//!
//! The bucket: packs (never one name twice) and runs, each with a state that names its packs. A restore
//! takes every pack of `A`'s that the bucket lists, and every run's packs. A move's copy, and a restore's, reads a stream
//! through the same read path (`Readable` covers its cold reads) from where `FromStart` says.
//!
//! A tiered stream's batches are put in packs of their own, one for each run, and a pack is never
//! written again: the index names, of each batch, the pack that first stored it, till the batch is dead.
//! Then the index lets go of it (at the op that ends the last live batch of its chunk: a floor's, a
//! delete's), and a pack that no index names goes by a sweep. So there is no compaction: a pack goes whole, once none of it is live.
//!
//! Each rule, what it is for, and the code it is (`crates/cell`):
//! - `stored_first`: the disk drops a batch only once a run that holds it is logged as stored
//!   (`CellBucket`'s rule, `Core::over`; off: `Kept`).
//! - `in_table`: the archive's index (stream → pack) is in the table, so in a snapshot (`Table::index`,
//!   `seg::put_head`; off: a node's own, from the ops it applied; one given a snapshot has none of what
//!   came before, and its sweep deletes the packs it does not know of: `Restores`).
//! - `sweep_stored`: a sweep deletes only a pack of a run that the table says is stored, as well as
//!   unnamed (`bucket::Store::sweep`; off: it deletes the packs of a pass whose op is not applied yet,
//!   which then names them: `Restores`). So an op indexes only what is past what is stored (`Table::indexed`):
//!   once a run's entries are stored, nothing names its packs again.
//! - `cut_by_table`: a sweep goes by the table's index, never the node's own config (node 1's says `A`
//!   is not tiered; off: it deletes `A`'s packs below its disk's floor: `Kept`).
//! - `floors_gate`: a cold read is served only what the node's table says is live, not whatever a pack
//!   still has (a sweep comes later; `read::Cold`; off: `NoResurrect`).
//! - `start_at_remote`: a read from the start of a tiered stream begins at its remote floor (off: at the
//!   disk's, past batches the archive keeps: `FromStart`).
//! - `split`: a tiered stream is in packs of its own (`bucket::packs`' `tiered`; off: a sweep of its pack
//!   takes `B`'s batch too: `OthersWhole`).
//! - `rows_kept`: a writer log's row stays while the index names a chunk of it, though its batches left the
//!   disk and the writer went on in a new epoch or the stream was crowded (`table::archived`, in
//!   `Stream::takes` and `crowded`; off: a restore, which keeps a batch by its log's row, loses it: `Restores`.
//!   A delete, which takes the epochs of the rows, and a scoped commit, which goes by them, lean on it too).
//! - `refuse_missing`: a cold read whose pack is not there is refused, to be asked again (`read::Cold::read`;
//!   off: it reads on from the disk, past what the archive has: `InOrder`). A node behind may name a pack a
//!   newer table let go of; a 404 is never taken to say that a batch is dead.
//! - `feeds_cold`: a feed behind reads the archive below the disk as a cursor does (the feed's catch-up in
//!   `Node`'s behind loop, `serve.rs`; off: from the disk alone: `InOrder`).
//! - `paced_pass`: the upload cap paces the pass's puts, off the append path (off: on it, an append waits
//!   for the cap: `AckFree`). The archive's lag, and so the disk's retention, waits instead; every
//!   interleaving of a late pass is in the model already.
//!
//! More than is needed, of the plan's design: a delete need not ask the store, nor be refused while it
//! does not answer. The old engine asked because a node replaced empty knew nothing of a log the store
//! held; a cell's table has every batch's place and the delete is an op of its log, applied at its place
//! (`Delete` below asks nothing, and `NoResurrect` and `Restores` hold). Nor need the index be in a run's
//! state for a restore: a restore reads every tiered pack the bucket lists, and every run's packs, as
//! `CellBucket`'s does. Nor a compaction: with a pack of its own for each run, a tiered stream's packs
//! are as old as the runs they are of, and go whole; one with live batches left stays, and a read is
//! served only those (`floors_gate`). A compaction's rewrite is what asked for the first model's rules of a
//! read that catches up and looks again, a reap after the op that names the rewrite, and a state put again
//! over only the one read: with no rewrite, no pack a table names is gone while the batch is live, and a
//! read that finds its pack gone was of a dead batch.
//!
//! A late put holds as it is: its packs are named by no op (a pass's op is not proposed once its node
//! no longer leads), and they go by the sweep once what they hold is stored. Nor can a run's op roll
//! the index back: ops are applied in the order they were decided, and each indexes only what is past
//! what is stored.
//!
//! Not modelled: a torn put (`CellBucket`'s `confirm`, `by_union`); the store down (a read says try
//! again, a pass and a sweep wait); the disk's room while a restore's copy is stored again (`CellRoom`'s); a
//! read racing a delete (it may return what it began on, as a node behind shows what its view has); more
//! than one tiered stream (`split` stands for them); packs of another line of the cell (a cell made
//! again from one disk), which the sweep leaves.
//!
//! `Kept`: every batch of `A` live in the table and off the disk is in a pack the table's index names.
//! `Readable`: a cold read of a live batch returns it. `NoResurrect`: none returns one its node's table
//! says is not live. `FromStart`: a read from the start begins at the first live batch. `Restores`: the
//! bucket has every batch of `A` that is stored and live (`B`'s is `CellBucket`'s `Lost`).
//! `InOrder`: a cursor read, or a feed's, serves no batch past one live in the log that it passed over.
//! `OthersWhole`: no sweep takes a batch of a stream that is not tiered. `AckFree`: no append waits
//! for the upload cap.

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
    /// The pack that holds each batch (`NONE`: none).
    idx: [u8; NB],
    /// `A`'s batches below it have no row of their writer log any more: it went on in a new epoch (whose
    /// row has those after it), or the stream was crowded, once they were off the disk
    /// (`table::Stream::takes`, `crowded`). 0: every batch has its row.
    rowless: u8,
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

/// A run: how far the table it was put from has each stream, and its packs.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
struct Run {
    to: (u8, u8),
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
    Delete,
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
    read: Option<Read>,
    budget: u8,
    terms: u8,
    replaces: u8,
    reads: u8,
    failed: bool,
    served_dead: bool,
    others_lost: bool,
    ack_held: bool,
    /// Cursor reads and feeds' catch-ups left (`cursors`), and whether one served a batch past one live in
    /// the log (`InOrder`).
    cursors: u8,
    skipped: bool,
}

#[allow(clippy::struct_excessive_bools)]
struct Tier {
    /// `A`'s batches (at most `A`), `B`'s (at most 1), the passes, whether `A` may be deleted.
    a: u8,
    b: u8,
    passes: usize,
    delete: bool,
    terms: u8,
    replaces: u8,
    reads: u8,
    stored_first: bool,
    in_table: bool,
    sweep_stored: bool,
    cut_by_table: bool,
    floors_gate: bool,
    start_at_remote: bool,
    split: bool,
    paced_pass: bool,
    cursors: u8,
    rows_kept: bool,
    refuse_missing: bool,
    feeds_cold: bool,
}

const TIER: Tier = Tier {
    a: A,
    b: 0,
    passes: 2,
    delete: true,
    terms: 1,
    replaces: 1,
    reads: 1,
    stored_first: true,
    in_table: true,
    sweep_stored: true,
    cut_by_table: true,
    floors_gate: true,
    start_at_remote: true,
    split: true,
    paced_pass: true,
    cursors: 1,
    rows_kept: true,
    refuse_missing: true,
    feeds_cold: true,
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

    /// `Table::apply` of an op: every node does the same with it, whatever its config.
    fn apply(s: &mut St, op: Op) {
        let t = &mut s.log;
        match op {
            Op::Stored(r) => {
                let run = s.runs[r as usize].expect("a run's state is put before its op");
                // (it begins no later than what is stored, `CellBucket`'s `in_turn`: its pass read the
                // leader's table, and the ops of passes are applied in the order they were put. It
                // indexes only what is past what is stored, `Table::indexed`, and live)
                for k in t.a_st..run.to.0 {
                    if !t.live(k as usize) {
                        continue;
                    }
                    // (the run's pack of the stream: whether it holds the batch is `Kept`'s to see)
                    let held = (0..SLOTS).find(|&p| {
                        run.packs & bit(p) != 0 && s.packs[p].is_some_and(|p| p.mask & ALL_A != 0)
                    });
                    t.idx[k as usize] = held.map_or(NONE, |p| p as u8);
                }
                t.a_st = t.a_st.max(run.to.0);
                t.b_st = t.b_st.max(run.to.1);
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
            Op::Delete => {
                if !t.gone {
                    (t.del, t.gone) = (t.a_end, true);
                }
            }
        }
        // (the index lets go of a pack's chunk once none of it is live, `Table::unindex`: a chunk is of
        // several batches, and one that is live keeps the rest named too)
        for k in 0..A as usize {
            let p = t.idx[k];
            if p != NONE && (0..A as usize).all(|j| t.idx[j] != p || !t.live(j)) {
                t.idx[k] = NONE;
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
        if s.pass[l].is_some() || (v.a_st == v.a_end && v.b_st == v.b_end) {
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
            packs: 0,
            put: false,
        });
        n.pass[l] = Some((l as u8, r as u8, groups));
        out.push(n);
    }

    /// A sweep (`bucket::Store::sweep`, the archive's own retention): a node deletes a pack of `A`'s that
    /// its table's index names nowhere, of a run its table says is stored. A node that led may be at it
    /// still, by the table it had: its view.
    fn sweep(&self, s: &St, out: &mut Vec<St>) {
        for (i, node) in s.nodes.iter().enumerate() {
            let v = node.view;
            for (p, pack) in s.packs.iter().enumerate() {
                let Some(pack) = pack.filter(|k| k.mask & ALL_A != 0) else {
                    continue;
                };
                let Some(run) = s.runs[pack.run as usize] else {
                    continue;
                };
                let named = node.idx[..A as usize].contains(&(p as u8));
                let stored = run.to.0 <= v.a_st && run.to.1 <= v.b_st;
                // (node 1's config says `A` is not tiered: what is off its disk is its to drop)
                let by_config = !self.cut_by_table
                    && i == 1
                    && (0..A as usize).all(|k| pack.mask & bit(k) == 0 || (k as u8) < v.disk_a);
                if (named || (self.sweep_stored && !stored)) && !by_config {
                    continue;
                }
                let mut n = s.clone();
                n.packs[p] = None;
                n.others_lost |= pack.mask & BIT_B != 0;
                out.push(n);
            }
        }
    }

    /// A cursor read of `A` on a node, from any place: the first batch past it that its view says is live, from
    /// the disk or, below it, from the pack its index names (`read::Cold`). A pack that is gone refuses the
    /// read, to be asked again (`refuse_missing`: `Cold::read`; off: it reads on from the disk, past the
    /// archive, as the first code did). A feed behind reads the same (`feeds_cold`: the feed's catch-up,
    /// `Node::behind`'s; off: from the disk alone). `InOrder`: what is served has no batch live in the log
    /// before it, past the place.
    fn cursor_reads(&self, s: &St, out: &mut Vec<St>) {
        if s.cursors == 0 {
            return;
        }
        for node in &s.nodes {
            let v = node.view;
            for (p, feed) in (0..v.a_end).flat_map(|p| [(p, false), (p, true)]) {
                let live = |k: &u8| v.live(*k as usize);
                let Some(k) = (p..v.a_end).find(live) else {
                    continue;
                };
                let disk = (p.max(v.disk_a)..v.a_end).find(live);
                let served = match k < v.disk_a {
                    false => Some(k),
                    true if feed && !self.feeds_cold => disk,
                    true => {
                        let slot = node.idx[k as usize];
                        let has = slot != NONE
                            && s.packs[slot as usize]
                                .is_some_and(|q| q.mask & bit(k as usize) != 0);
                        match (has, self.refuse_missing) {
                            (true, _) => Some(k),
                            (false, true) => None,
                            (false, false) => disk,
                        }
                    }
                };
                let Some(got) = served else { continue };
                let mut n = s.clone();
                n.cursors -= 1;
                n.skipped |= (p..got).any(|j| j < s.log.a_end && s.log.live(j as usize));
                out.push(n);
            }
        }
    }

    fn read_end(s: &St, r: Read, out: &mut Vec<St>) {
        let k = r.k as usize;
        let mut n = s.clone();
        n.read = None;
        match r.slot != NONE && s.packs[r.slot as usize].is_some_and(|p| p.mask & bit(k) != 0) {
            true => n.served_dead |= r.dead,
            // (a 404, or no pack at all: refused, to be asked again. Of a live batch, a failure)
            false => n.failed |= s.log.live(k),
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
            read: None,
            budget: 1,
            terms: self.terms,
            replaces: self.replaces,
            reads: self.reads,
            failed: false,
            served_dead: false,
            others_lost: false,
            ack_held: false,
            cursors: self.cursors,
            skipped: false,
        }]
    }

    fn next(&self, s: &St, out: &mut Vec<St>) {
        let l = s.leader;
        self.appends(s, out);
        self.decide(s, out);
        if s.next as usize + 2 <= SLOTS {
            self.pass(s, out);
        }
        self.sweep(s, out);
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
            Self::read_end(s, r, out);
        }
        self.cursor_reads(s, out);
        // `A`'s writer goes on in a new epoch once all it had is off the disk: its row goes, but for what the
        // index names (`rows_kept`: `table::archived`)
        let t = &s.log;
        let named = t.idx[..A as usize].iter().any(|&p| p != NONE);
        if t.rowless == 0 && t.a_end > 0 && t.disk_a >= t.a_end && !(self.rows_kept && named) {
            let mut n = s.clone();
            n.log.rowless = t.a_end;
            self.catch_up(&mut n, l as usize);
            out.push(n);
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
        // A restore: every pack of `A`'s the bucket lists, and every run's (`B`'s is `CellBucket`'s).
        // (and keeps them by their log's row, `restore::placed`)
        let got = s.packs.iter().flatten().fold(0, |m, p| m | p.mask);
        let kept = |k: usize| got & bit(k) != 0 && k >= t.rowless as usize;
        if (0..t.a_st.min(A) as usize).any(|k| t.live(k) && !kept(k)) {
            return Err("Restores");
        }
        if s.skipped {
            return Err("InOrder");
        }
        if s.others_lost {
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
        "Nightly_tier", None, true, Tier { passes: RUNS, ..TIER };
        "MC_tier_drops_first", Some("Kept"), false, Tier { stored_first: false, ..TIER };
        "MC_tier_own_index", Some("Restores"), false, Tier { in_table: false, ..TIER };
        "MC_tier_sweeps_unstored", Some("Restores"), false, Tier { sweep_stored: false, ..TIER };
        "MC_tier_cut_by_config", Some("Kept"), false, Tier { cut_by_table: false, ..TIER };
        "MC_tier_no_floors_gate", Some("NoResurrect"), false, Tier { floors_gate: false, ..TIER };
        "MC_tier_start_on_disk", Some("FromStart"), false, Tier { start_at_remote: false, ..TIER };
        "MC_tier_shared_packs", Some("OthersWhole"), false, Tier { b: 1, delete: false, split: false, ..TIER };
        "MC_tier_cap_on_appends", Some("AckFree"), false, Tier { paced_pass: false, ..TIER };
        "MC_tier_rows_go", Some("Restores"), false, Tier { rows_kept: false, ..TIER };
        "MC_tier_skips_missing", Some("InOrder"), false, Tier { refuse_missing: false, ..TIER };
        "MC_tier_feeds_disk", Some("InOrder"), false, Tier { feeds_cold: false, ..TIER };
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
            ("cell_tier/MC_tier", None, 2_436_732),
            ("cell_tier/MC_tier_two_streams", None, 8_459_356),
            ("cell_tier/MC_tier_drops_first", Some("Kept"), 122),
            ("cell_tier/MC_tier_own_index", Some("Restores"), 3055),
            ("cell_tier/MC_tier_sweeps_unstored", Some("Restores"), 1643),
            ("cell_tier/MC_tier_cut_by_config", Some("Kept"), 11_368),
            (
                "cell_tier/MC_tier_no_floors_gate",
                Some("NoResurrect"),
                28_990,
            ),
            ("cell_tier/MC_tier_start_on_disk", Some("FromStart"), 3009),
            (
                "cell_tier/MC_tier_shared_packs",
                Some("OthersWhole"),
                15_188,
            ),
            ("cell_tier/MC_tier_cap_on_appends", Some("AckFree"), 19),
            ("cell_tier/MC_tier_rows_go", Some("Restores"), 5917),
            (
                "cell_tier/MC_tier_skips_missing",
                Some("InOrder"),
                1_129_063,
            ),
            ("cell_tier/MC_tier_feeds_disk", Some("InOrder"), 8029),
        ];
        assert_eq!(got, want);
    }
}
