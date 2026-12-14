//! `Positions`: reader-group positions (`apply_compacted`) and cursor failover.
//! `Resume`: which commit a reader group resumes from (`commit_position`, `Control::Position`),
//! under late and retried commits, skewed node clocks, restarts and an explicit rewind; the
//! rule that picks the newest commit is a switch (`Rule`), modelled before it is built.

use crate::checker::{Case, CheckResult, Model, check_safety};

const NODES: usize = 3;
const MAX_COMMIT_CAP: usize = 4;
const MAX_SEQ_CAP: usize = 5; // MaxSeq = 4 -> 5 sequences (0..=4)

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
struct NodeState {
    held_len: u8,
    held: [u8; MAX_COMMIT_CAP],
    served: u8,
    store: u8,
}

impl NodeState {
    const fn empty() -> Self {
        Self {
            held_len: 0,
            held: [0; MAX_COMMIT_CAP],
            served: 0,
            store: 0,
        }
    }

    fn held_slice(&self) -> &[u8] {
        &self.held[..self.held_len as usize]
    }

    fn held_max(&self) -> u8 {
        self.held_slice().iter().copied().max().unwrap_or(0)
    }

    fn newest(&self, by_read_order: bool) -> u8 {
        if self.held_len == 0 {
            0
        } else if by_read_order {
            self.held_max()
        } else {
            self.held[self.held_len as usize - 1]
        }
    }

    fn push_held(&mut self, c: u8, by_read_order: bool) {
        self.held[self.held_len as usize] = c;
        self.held_len += 1;
        self.served = self.newest(by_read_order);
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct State {
    nodes: [NodeState; NODES],
    last: u8,
    cursor: u8,
    delivered_len: u8,
    delivered: [u8; MAX_SEQ_CAP],
}

struct Positions {
    max_commit: u8,
    by_read_order: bool,
    max_seq: u8,
    check_serves_newest: bool,
    check_no_regression: bool,
    check_no_loss: bool,
}

impl Positions {
    fn serves_newest_ok(s: &State) -> bool {
        s.nodes.iter().all(|n| n.served == n.held_max())
    }
}

impl Model for Positions {
    type State = State;

    fn init(&self) -> Vec<State> {
        vec![State {
            nodes: [NodeState::empty(); NODES],
            last: 0,
            cursor: 0,
            delivered_len: 0,
            delivered: [0; MAX_SEQ_CAP],
        }]
    }

    fn canonicalize(&self, mut s: State) -> State {
        // All actions and invariants are symmetric across `Nodes`.
        s.nodes.sort_unstable();
        s
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        // Commit(n)
        if s.last < self.max_commit {
            let next_c = s.last + 1;
            for n in 0..NODES {
                let mut ns = *s;
                ns.last = next_c;
                ns.nodes[n].push_held(next_c, self.by_read_order);
                out.push(ns);
            }
        }

        // Deliver(c, n)
        for c in 1..=s.last {
            for n in 0..NODES {
                if !s.nodes[n].held_slice().contains(&c) {
                    let mut ns = *s;
                    ns.nodes[n].push_held(c, self.by_read_order);
                    out.push(ns);
                }
            }
        }

        // Store(n, seq)
        for n in 0..NODES {
            for seq in 0..=self.max_seq {
                let bit = 1u8 << seq;
                if (s.nodes[n].store & bit) == 0 {
                    let mut ns = *s;
                    ns.nodes[n].store |= bit;
                    out.push(ns);
                }
            }
        }

        // Poll(n, k)
        for n in 0..NODES {
            let store = s.nodes[n].store;
            let mut k = 1u8;
            while s.cursor + k - 1 <= self.max_seq && (store & (1u8 << (s.cursor + k - 1))) != 0 {
                let mut ns = *s;
                for i in 0..k {
                    ns.delivered[ns.delivered_len as usize] = s.cursor + i;
                    ns.delivered_len += 1;
                }
                ns.cursor = s.cursor + k;
                out.push(ns);
                k += 1;
            }
        }
    }

    fn check_inv(&self, s: &State, _has_next: bool) -> Result<(), &'static str> {
        if self.check_serves_newest && !Self::serves_newest_ok(s) {
            return Err("ServesNewestHeld");
        }
        if self.check_no_loss {
            if s.delivered_len != s.cursor {
                return Err("NoLossNoRepeat");
            }
            for i in 0..s.cursor as usize {
                if s.delivered[i] != i as u8 {
                    return Err("NoLossNoRepeat");
                }
            }
        }
        Ok(())
    }

    fn check_step(&self, prev: &State, next: &State) -> Result<(), &'static str> {
        // Match TLC: evaluate state invariants on `next` before action properties on `(prev, next)`.
        if self.check_serves_newest && !Self::serves_newest_ok(next) {
            return Err("ServesNewestHeld");
        }
        if self.check_no_regression {
            for n in 0..NODES {
                if next.nodes[n].served < prev.nodes[n].served {
                    return Err("NoRegression");
                }
            }
        }
        Ok(())
    }
}

fn run_cfg(
    max_commit: u8,
    by_read_order: bool,
    max_seq: u8,
    check_serves_newest: bool,
    check_no_regression: bool,
    check_no_loss: bool,
) -> CheckResult {
    check_safety(&Positions {
        max_commit,
        by_read_order,
        max_seq,
        check_serves_newest,
        check_no_regression,
        check_no_loss,
    })
}

/// How a node picks a key's newest commit among those it holds (`apply_compacted`).
#[derive(Clone, Copy)]
enum Rule {
    /// The rule before peer protocol 9: newest by (the processing node's clock, writer, seq)
    /// (`commit_position`'s `pos_time`, now only a tie's order).
    NodeTime,
    /// Alternative A, a monotone merge with no clock: the max by (generation, position), a
    /// rewind raising the group's generation; `generation` off, by position alone. The code's
    /// since peer protocol 9: `apply_compacted` and the SDKs' `newest_position` keep the join
    /// (`join_positions`: a cursor's per-log max, `ResumeLogs`' `LogFloor`) of the highest
    /// generation, and `Client::rewind` commits the next generation.
    MaxMerge { generation: bool },
    /// Alternative B: newest by a per-group counter the reader sends with each commit. A
    /// restarted reader takes its counter back from `Recover`.
    ReaderCounter { recover: Recover },
}

#[derive(Clone, Copy)]
enum Recover {
    /// Starts again at 0.
    Not,
    /// The counter of the commit it resumed from: a counter it sent that landed unread, or
    /// is still in flight, is sent again with another position.
    FromRead,
    /// The reader keeps its counter durably itself (or takes it from a clock of its own).
    Durable,
}

const R_REQS: usize = 3; // commit requests, rewinds included
const R_POS: u8 = 2; // positions 1..=2 (0: nothing committed, or rewound to the start)
const R_INCS: u8 = 2; // reopens
const R_CLOCK: u8 = 3; // node clocks 0..=3
const R_REWINDS: u8 = 1;

/// One commit request as the reader sent it; `done`: the nodes that processed it (a late or
/// retried request is processed again, at any node, at any time).
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default)]
struct Req {
    p: u8,
    generation: u8,
    ctr: u8,
    epoch: u8, // ghost: the rewinds the group had issued when it sent this
    rewind: bool,
    done: u8,
    acked: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
struct RState {
    reqs: [Req; R_REQS],
    n_req: u8,
    // the record of request r processed at node a is bit r * NODES + a; its time
    time: [[u8; NODES]; R_REQS],
    held: [u16; NODES],
    clock: [u8; NODES],
    // the reader
    cur: u8,
    generation: u8,
    ctr: u8,
    inc: u8,
    // ghosts: rewinds issued, the highest position acked since the last, the highest
    // position sent since the last, whether the last was acked
    epoch: u8,
    floor: u8,
    top: u8,
    rewind_acked: bool,
    bad: Option<&'static str>,
}

struct Resume {
    rule: Rule,
    /// A reopen reads `NODES - copies + 1` nodes (2 of 3) and keeps the newest by the rule
    /// (the Rust SDK's `Client::position`, `newest_position`; the Go SDK's `Client.position`),
    /// as `Client::end` does; off, one node (`Client::resolve`'s `Control::Position` before).
    quorum_read: bool,
}

impl Resume {
    /// The newest commit among the records `nodes` hold: (position, generation, counter)
    /// (`newest_position` over the nodes' answers, each the newest its node holds by
    /// `apply_compacted`'s order: the newest of the union).
    fn newest(&self, s: &RState, nodes: u8) -> (u8, u8, u8) {
        let held = (0..NODES)
            .filter(|n| nodes & (1 << n) != 0)
            .fold(0u16, |h, n| h | s.held[n]);
        (0..R_REQS * NODES)
            .filter(|b| held & (1 << b) != 0)
            .map(|b| (b / NODES, b % NODES))
            .max_by_key(|&(r, a)| {
                let q = &s.reqs[r];
                match self.rule {
                    Rule::NodeTime => (s.time[r][a], a as u8, r as u8),
                    Rule::MaxMerge { generation } => {
                        (if generation { q.generation } else { 0 }, q.p, 0)
                    }
                    Rule::ReaderCounter { .. } => (q.ctr, a as u8, r as u8),
                }
            })
            .map_or((0, 0, 0), |(r, _)| {
                let q = &s.reqs[r];
                (q.p, q.generation, q.ctr)
            })
    }

    fn send(s: &mut RState, q: Req) {
        s.reqs[s.n_req as usize] = q;
        s.n_req += 1;
    }
}

impl Model for Resume {
    type State = RState;

    fn init(&self) -> Vec<RState> {
        vec![RState {
            reqs: [Req::default(); R_REQS],
            n_req: 0,
            time: [[0; NODES]; R_REQS],
            held: [0; NODES],
            clock: [0; NODES],
            cur: 0,
            generation: 0,
            ctr: 0,
            inc: 0,
            epoch: 0,
            floor: 0,
            top: 0,
            rewind_acked: true,
            bad: None,
        }]
    }

    fn next(&self, s: &RState, out: &mut Vec<RState>) {
        if s.bad.is_some() {
            return;
        }
        let room = (s.n_req as usize) < R_REQS;
        // Commit: the reader read one more and commits it (`Client::commit`)
        if room && s.cur < R_POS {
            let mut ns = *s;
            ns.cur += 1;
            ns.ctr += 1;
            ns.top = ns.top.max(ns.cur);
            let q = Req {
                p: ns.cur,
                generation: s.generation,
                ctr: ns.ctr,
                epoch: s.epoch,
                ..Req::default()
            };
            Resume::send(&mut ns, q);
            out.push(ns);
        }
        // Rewind: the group goes back to the start on purpose, a commit of the next generation
        if room && s.cur > 0 && s.epoch < R_REWINDS {
            let mut ns = *s;
            ns.cur = 0;
            ns.ctr += 1;
            ns.generation += 1;
            ns.epoch += 1;
            ns.floor = 0;
            ns.top = 0;
            ns.rewind_acked = false;
            let q = Req {
                p: 0,
                generation: ns.generation,
                ctr: ns.ctr,
                epoch: ns.epoch,
                rewind: true,
                ..Req::default()
            };
            Resume::send(&mut ns, q);
            out.push(ns);
        }
        for r in 0..s.n_req as usize {
            let q = s.reqs[r];
            for n in 0..NODES {
                // Process(r, n): a node takes the request, on time, late or again
                // (`commit_position`)
                // (once again at most: `done` holds 2 nodes)
                if q.done & (1 << n) == 0 && q.done.count_ones() < 2 {
                    let mut ns = *s;
                    ns.time[r][n] = s.clock[n];
                    ns.clock[n] = (s.clock[n] + 1).min(R_CLOCK);
                    ns.held[n] |= 1 << (r * NODES + n);
                    ns.reqs[r].done |= 1 << n;
                    out.push(ns);
                }
                // Replicate: a record reaches another node (replication, repair)
                for a in 0..NODES {
                    let bit = 1u16 << (r * NODES + a);
                    if s.held[n] & bit == 0 && s.held.iter().any(|h| h & bit != 0) {
                        let mut ns = *s;
                        ns.held[n] |= bit;
                        out.push(ns);
                    }
                }
            }
            // Ack(r): one record of it on 2 nodes, to the reader that sent it (`acked`: or
            // that reader is gone)
            let copies = |a: usize| {
                let bit = 1u16 << (r * NODES + a);
                s.held.iter().filter(|h| *h & bit != 0).count()
            };
            if !q.acked && (0..NODES).any(|a| copies(a) >= 2) {
                let mut ns = *s;
                ns.reqs[r].acked = true;
                if q.epoch == s.epoch {
                    ns.floor = ns.floor.max(q.p);
                    ns.rewind_acked |= q.rewind;
                }
                out.push(ns);
            }
        }
        // Tick(n): a node's clock runs ahead of the others' (skew)
        if matches!(self.rule, Rule::NodeTime) {
            for n in 0..NODES {
                if s.clock[n] < R_CLOCK {
                    let mut ns = *s;
                    ns.clock[n] += 1;
                    out.push(ns);
                }
            }
        }
        // Reopen: the reader restarts and resumes where its group committed
        // (`Start::Committed`). Limitation: not while its rewind is unacknowledged (a rewind
        // call that failed may still take effect later, as any failed write).
        let rewinding = s.reqs[..s.n_req as usize]
            .iter()
            .any(|q| q.rewind && !q.acked);
        if s.inc < R_INCS && !rewinding {
            let reads: &[u8] = if self.quorum_read {
                &[0b011, 0b101, 0b110]
            } else {
                &[0b001, 0b010, 0b100]
            };
            for &nodes in reads {
                let (p, generation, ctr) = self.newest(s, nodes);
                let mut ns = *s;
                ns.inc += 1;
                for q in &mut ns.reqs {
                    q.acked = true; // what is in flight lands later, unacknowledged
                }
                ns.cur = p;
                ns.generation = generation;
                ns.ctr = match self.rule {
                    Rule::ReaderCounter {
                        recover: Recover::Not,
                    } => 0,
                    Rule::ReaderCounter {
                        recover: Recover::Durable,
                    } => s.ctr,
                    _ => ctr,
                };
                if p < s.floor {
                    ns.bad = Some("NoRewind");
                } else if s.epoch > 0 && s.rewind_acked && p > s.top {
                    ns.bad = Some("RewindKept");
                }
                out.push(ns);
            }
        }
    }

    fn canonicalize(&self, mut s: RState) -> RState {
        // what the rule does not read
        if !matches!(self.rule, Rule::NodeTime) {
            s.time = [[0; NODES]; R_REQS];
            s.clock = [0; NODES];
        }
        if !matches!(self.rule, Rule::ReaderCounter { .. }) {
            s.ctr = 0;
            s.reqs.iter_mut().for_each(|q| q.ctr = 0);
        }
        if !matches!(self.rule, Rule::MaxMerge { generation: true }) {
            s.generation = 0;
            s.reqs.iter_mut().for_each(|q| q.generation = 0);
        }
        // the nodes are symmetric where no tie the rule breaks by node is between two
        // commits (a durable counter is a request's own, sent again only as itself): the
        // least of their orders
        let by_node = match self.rule {
            Rule::MaxMerge { .. } => false,
            Rule::ReaderCounter { recover } => !matches!(recover, Recover::Durable),
            Rule::NodeTime => true,
        };
        if by_node {
            return s;
        }
        const PERMS: [[usize; NODES]; 6] = [
            [0, 1, 2],
            [0, 2, 1],
            [1, 0, 2],
            [1, 2, 0],
            [2, 0, 1],
            [2, 1, 0],
        ];
        let bits = |m: u16, to: &[usize; NODES]| {
            (0..R_REQS * NODES)
                .filter(|b| m & (1 << b) != 0)
                .fold(0u16, |o, b| o | 1 << ((b / NODES) * NODES + to[b % NODES]))
        };
        PERMS
            .iter()
            .map(|to| {
                let mut t = s;
                for n in 0..NODES {
                    t.held[to[n]] = bits(s.held[n], to);
                    t.clock[to[n]] = s.clock[n];
                    for r in 0..R_REQS {
                        t.time[r][to[n]] = s.time[r][n];
                    }
                }
                for r in 0..R_REQS {
                    t.reqs[r].done = (0..NODES)
                        .filter(|n| s.reqs[r].done & (1 << n) != 0)
                        .fold(0, |o, n| o | 1 << to[n]);
                }
                t
            })
            .min()
            .unwrap()
    }

    fn check_inv(&self, s: &RState, _has_next: bool) -> Result<(), &'static str> {
        s.bad.map_or(Ok(()), Err)
    }
}

/// How a reopen joins the records of a cursor that spans two epochs of one writer
/// (`ResumeLogs`): rule A once a position is a map of logs, within one generation.
#[derive(Clone, Copy)]
enum Join {
    /// Per log `(writer, epoch)`, the max seq; per writer, a floor epoch (every epoch below it
    /// read to its end and folded), joined by max, and the logs below it dropped by the join.
    LogFloor,
    /// Per writer, the max `(epoch, seq)`: a record naming the newer epoch stands for the
    /// whole writer.
    WriterMax,
    /// Per log, the max seq; a fold removes the log from the record, and the join is the
    /// union of the logs the records name.
    LogRemove,
    /// One record, the max by a scalar progress (the sum of the cursor's seqs, a folded log
    /// counted at its end), ties to the one sent first: a late record is processed last, so
    /// today's tie-break by the node's time picks it.
    Sum,
}

const L_END: u8 = 2; // the older epoch's end: read to 2, it may fold
const L_NEW: u8 = 1; // the newer epoch read to 1 at most
const L_REQS: usize = 4;

/// A cursor as a commit sends it: the older log's seq, the newer's, and whether the older
/// is folded.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default)]
struct Cur {
    old: u8,
    new: u8,
    folded: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default)]
struct LReq {
    c: Cur,
    acked: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
struct LState {
    reqs: [LReq; L_REQS],
    n_req: u8,
    held: [u8; L_REQS], // the nodes that hold request r's record (its bytes are the same wherever processed)
    cur: Cur,
    inc: u8,
    acked: Cur, // ghost: the most an acknowledged commit said, per log
    bad: Option<&'static str>,
}

struct ResumeLogs {
    join: Join,
    /// The reader folds the older epoch once read to its end; off, it never folds (two logs
    /// read side by side only).
    fold: bool,
}

impl ResumeLogs {
    /// What a reopen resumes from, the records `nodes` hold joined by the rule (the
    /// compaction of `__positions` and the quorum reopen take the same join).
    fn resumed(&self, s: &LState, nodes: u8) -> Cur {
        let seen = |r: usize| s.held[r] & nodes != 0;
        let recs = (0..L_REQS).filter(|&r| seen(r)).map(|r| s.reqs[r].c);
        match self.join {
            Join::LogFloor => recs.fold(Cur::default(), |a, c| {
                let folded = a.folded || c.folded;
                let old = if folded { L_END } else { a.old.max(c.old) };
                Cur {
                    old,
                    new: a.new.max(c.new),
                    folded,
                }
            }),
            Join::WriterMax => {
                // (epoch, seq): the newer epoch once it is named at all
                let top = recs
                    .map(|c| match c.folded || c.new > 0 {
                        true => (1, c.new),
                        false => (0, c.old),
                    })
                    .max()
                    .unwrap_or((0, 0));
                match top {
                    (1, new) => Cur {
                        old: L_END,
                        new,
                        folded: true,
                    },
                    (_, old) => Cur {
                        old,
                        new: 0,
                        folded: false,
                    },
                }
            }
            Join::Sum => (0..L_REQS)
                .filter(|&r| seen(r))
                .max_by_key(|&r| {
                    let c = s.reqs[r].c;
                    (c.old + c.new, std::cmp::Reverse(r))
                })
                .map_or(Cur::default(), |r| s.reqs[r].c),
            Join::LogRemove => {
                let recs: Vec<Cur> = recs.collect();
                let named: Vec<&Cur> = recs.iter().filter(|c| !c.folded).collect();
                let new = recs.iter().map(|c| c.new).max().unwrap_or(0);
                match named.iter().map(|c| c.old).max() {
                    // a log some record still names is read on from there
                    Some(old) => Cur {
                        old,
                        new,
                        folded: false,
                    },
                    None if recs.is_empty() => Cur::default(),
                    None => Cur {
                        old: L_END,
                        new,
                        folded: true,
                    },
                }
            }
        }
    }
}

impl Model for ResumeLogs {
    type State = LState;

    fn init(&self) -> Vec<LState> {
        vec![LState {
            reqs: [LReq::default(); L_REQS],
            n_req: 0,
            held: [0; L_REQS],
            cur: Cur::default(),
            inc: 0,
            acked: Cur::default(),
            bad: None,
        }]
    }

    fn next(&self, s: &LState, out: &mut Vec<LState>) {
        if s.bad.is_some() {
            return;
        }
        let commit = |c: Cur| {
            let mut ns = *s;
            ns.cur = c;
            ns.reqs[s.n_req as usize] = LReq { c, acked: false };
            ns.n_req += 1;
            ns
        };
        if (s.n_req as usize) < L_REQS {
            let c = s.cur;
            // Read one more of the older epoch, and commit (`Client::commit`)
            if !c.folded && c.old < L_END {
                out.push(commit(Cur {
                    old: c.old + 1,
                    ..c
                }));
            }
            // Read one more of the newer epoch: a writer that started again is read beside
            // the older epoch until that one ends everywhere
            if c.new < L_NEW {
                out.push(commit(Cur {
                    new: c.new + 1,
                    ..c
                }));
            }
            // Fold the older epoch, read to its end (the cursor's fold)
            if self.fold && !c.folded && c.old == L_END {
                out.push(commit(Cur { folded: true, ..c }));
            }
        }
        for r in 0..s.n_req as usize {
            for n in 0..NODES {
                // Process(r, n) or replicate it to n: on time, late or again (`commit_position`)
                if s.held[r] & (1 << n) == 0 {
                    let mut ns = *s;
                    ns.held[r] |= 1 << n;
                    out.push(ns);
                }
            }
            // Ack(r): its record on 2 nodes
            let q = s.reqs[r];
            let on2 = s.held[r].count_ones() >= 2;
            if !q.acked && on2 {
                let mut ns = *s;
                ns.reqs[r].acked = true;
                ns.acked = Cur {
                    old: s.acked.old.max(q.c.old),
                    new: s.acked.new.max(q.c.new),
                    folded: s.acked.folded || q.c.folded,
                };
                out.push(ns);
            }
        }
        // Reopen from 2 of 3 nodes (`Start::Committed`, `Client::end`)
        if s.inc < 2 {
            for nodes in [0b011u8, 0b101, 0b110] {
                let c = self.resumed(s, nodes);
                let mut ns = *s;
                ns.inc += 1;
                ns.reqs.iter_mut().for_each(|q| q.acked = true);
                ns.cur = c;
                let sent = |f: fn(&Cur) -> bool| s.reqs[..s.n_req as usize].iter().any(|q| f(&q.c));
                if c.folded && !sent(|c| c.folded) {
                    ns.bad = Some("NoSkip"); // a log not read to its end taken as read
                } else if s.acked.folded && !c.folded {
                    ns.bad = Some("NoResurrect"); // a folded log read again
                } else if c.new < s.acked.new || (!c.folded && c.old < s.acked.old) {
                    ns.bad = Some("NoRewind");
                }
                out.push(ns);
            }
        }
    }

    fn check_inv(&self, s: &LState, _has_next: bool) -> Result<(), &'static str> {
        s.bad.map_or(Ok(()), Err)
    }
}

/// How a cursor over three epochs of one writer is written into a record and joined
/// (`ResumeEpochs`): the SDK's fold (`fold` in clients/rust/src/lib.rs, CursorBound's
/// NameUnread) folds an epoch read to its end while a lower one is still read, so a cursor can
/// be `{(w, e0, 1), (w, e1, FOLDED)}`.
#[derive(Clone, Copy)]
enum Mark {
    /// The writer's floor is its lowest epoch not folded; every folded epoch at or above it is
    /// kept as an entry at FOLDED, which wins the per-log max; the join takes per log the max,
    /// per writer the max floor, and drops the logs below it.
    FoldedEntries,
    /// The same floor, but a folded epoch above it is removed from the record.
    Removed,
    /// The floor is the fold's mark (above the highest folded epoch), every epoch below it
    /// dropped, an unfinished lower one too.
    AboveFolds,
    /// The SDK's record as it is (`fold`): every epoch not folded named at its seq, the
    /// highest folded one named at FOLDED (the mark), the folded ones below it removed; the
    /// join reads each record by `position()` (an epoch named reads at its entry, one not
    /// named below the record's mark reads FOLDED, any other 0) and takes per log the max
    /// (`join_positions`, crates/wire/src/cursor.rs).
    ImplicitBelow,
    /// ImplicitBelow's record, read without `position()`'s rule: an epoch not named reads at
    /// its start, below a mark too (the rule off: a folded epoch the record dropped is read
    /// again, NoResurrect).
    BelowUnread,
}

const E_END: [u8; 3] = [2, 2, 1]; // e0, e1 end at 2 and may fold; e2 is read to 1
/// Ends at which both e0 and e1 fold within E_REQS commits (two each), so a record names e1 as
/// the mark and drops e0 below it: what ImplicitBelow's read is for. At E_END both take six.
const E_END_SHORT: [u8; 3] = [1, 1, 1];
const E_REQS: usize = 4;
const FOLDED: u8 = u8::MAX;

/// A cursor: each epoch's seq, and whether e0 and e1 are folded.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default)]
struct Cur3 {
    seq: [u8; 3],
    folded: [bool; 2],
}

impl Cur3 {
    fn done(&self, e: usize) -> bool {
        e < 2 && self.folded[e]
    }
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default)]
struct EReq {
    c: Cur3,
    acked: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
struct EState {
    reqs: [EReq; E_REQS],
    n_req: u8,
    held: [u8; E_REQS], // the nodes that hold request r's record
    cur: Cur3,
    inc: u8,
    acked_seq: [u8; 3], // ghosts: the most acknowledged commits said
    acked_folded: [bool; 2],
    bad: Option<&'static str>,
}

struct ResumeEpochs {
    mark: Mark,
    /// Reopens (the PR bound one, nightly two: what is in flight across two restarts).
    reopens: u8,
    /// Each epoch's end (E_END, or E_END_SHORT).
    ends: [u8; 3],
}

impl ResumeEpochs {
    /// A record as the commit writes it: the writer's floor and each epoch's entry at or
    /// above it (None: not named).
    fn record(&self, c: &Cur3) -> (usize, [Option<u8>; 3]) {
        let floor = match self.mark {
            Mark::FoldedEntries | Mark::Removed => (0..3).find(|&e| !c.done(e)).unwrap_or(2),
            Mark::AboveFolds => (0..2).rev().find(|&e| c.done(e)).map_or(0, |e| e + 1),
            Mark::ImplicitBelow | Mark::BelowUnread => 0,
        };
        let mark = (0..2).rev().find(|&e| c.done(e));
        let mut entries = [None; 3];
        for (e, entry) in entries.iter_mut().enumerate().skip(floor) {
            *entry = match (c.done(e), self.mark) {
                (true, Mark::FoldedEntries) => Some(FOLDED),
                (true, Mark::ImplicitBelow | Mark::BelowUnread) if Some(e) == mark => Some(FOLDED),
                (true, _) => None,
                (false, _) => Some(c.seq[e]),
            };
        }
        (floor, entries)
    }

    /// What a reopen resumes from: per writer the max floor, per log the max entry, the logs
    /// below the floor dropped (folded); a log not named is read from its start.
    #[allow(clippy::needless_range_loop)]
    fn resumed(&self, s: &EState, nodes: u8) -> Cur3 {
        let recs: Vec<_> = (0..E_REQS)
            .filter(|&r| s.held[r] & nodes != 0)
            .map(|r| self.record(&s.reqs[r].c))
            .collect();
        let floor = recs.iter().map(|(f, _)| *f).max().unwrap_or(0);
        let mut c = Cur3::default();
        // (`position()`: an epoch not named below the record's mark reads FOLDED)
        let read = |en: &[Option<u8>; 3], e: usize| match en[e] {
            Some(q) => Some(q),
            None if matches!(self.mark, Mark::ImplicitBelow)
                && (e + 1..3).any(|m| en[m] == Some(FOLDED)) =>
            {
                Some(FOLDED)
            }
            None => None,
        };
        for e in 0..3 {
            let top = recs.iter().filter_map(|(_, en)| read(en, e)).max();
            match (e < floor, top) {
                (true, _) | (false, Some(FOLDED)) => {
                    c.seq[e] = self.ends[e];
                    if e < 2 {
                        c.folded[e] = true;
                    }
                }
                (false, Some(q)) => c.seq[e] = q,
                (false, None) => {}
            }
        }
        c
    }
}

#[allow(clippy::needless_range_loop)] // (an epoch indexes the cursor and its ghosts alike)
impl Model for ResumeEpochs {
    type State = EState;

    fn init(&self) -> Vec<EState> {
        vec![EState {
            reqs: [EReq::default(); E_REQS],
            n_req: 0,
            held: [0; E_REQS],
            cur: Cur3::default(),
            inc: 0,
            acked_seq: [0; 3],
            acked_folded: [false; 2],
            bad: None,
        }]
    }

    fn next(&self, s: &EState, out: &mut Vec<EState>) {
        if s.bad.is_some() {
            return;
        }
        let commit = |c: Cur3| {
            let mut ns = *s;
            ns.cur = c;
            ns.reqs[s.n_req as usize] = EReq { c, acked: false };
            ns.n_req += 1;
            ns
        };
        if (s.n_req as usize) < E_REQS {
            for e in 0..3 {
                // Read one more of epoch e, in any order across the epochs
                if !s.cur.done(e) && s.cur.seq[e] < self.ends[e] {
                    let mut c = s.cur;
                    c.seq[e] += 1;
                    out.push(commit(c));
                }
                // Fold epoch e once read to its end, whether or not a lower one is (NameUnread)
                if e < 2 && !s.cur.done(e) && s.cur.seq[e] == self.ends[e] {
                    let mut c = s.cur;
                    c.folded[e] = true;
                    out.push(commit(c));
                }
            }
        }
        for r in 0..s.n_req as usize {
            for n in 0..NODES {
                if s.held[r] & (1 << n) == 0 {
                    let mut ns = *s;
                    ns.held[r] |= 1 << n;
                    out.push(ns);
                }
            }
            let q = s.reqs[r];
            if !q.acked && s.held[r].count_ones() >= 2 {
                let mut ns = *s;
                ns.reqs[r].acked = true;
                for e in 0..3 {
                    ns.acked_seq[e] = ns.acked_seq[e].max(q.c.seq[e]);
                }
                for e in 0..2 {
                    ns.acked_folded[e] |= q.c.folded[e];
                }
                out.push(ns);
            }
        }
        if s.inc < self.reopens {
            for nodes in [0b011u8, 0b101, 0b110] {
                let c = self.resumed(s, nodes);
                let mut ns = *s;
                ns.inc += 1;
                ns.reqs.iter_mut().for_each(|q| q.acked = true);
                ns.cur = c;
                let sent = |e: usize| s.reqs[..s.n_req as usize].iter().any(|q| q.c.folded[e]);
                for e in 0..3 {
                    if c.done(e) && !sent(e) {
                        ns.bad = Some("NoSkip");
                    } else if e < 2 && s.acked_folded[e] && !c.done(e) {
                        ns.bad = Some("NoResurrect");
                    } else if !c.done(e) && c.seq[e] < s.acked_seq[e] {
                        ns.bad = Some("NoRewind");
                    }
                    if ns.bad.is_some() {
                        break;
                    }
                }
                out.push(ns);
            }
        }
    }

    fn check_inv(&self, s: &EState, _has_next: bool) -> Result<(), &'static str> {
        s.bad.map_or(Ok(()), Err)
    }
}

fn run_resume(rule: Rule, quorum_read: bool) -> CheckResult {
    check_safety(&Resume { rule, quorum_read })
}

pub fn cases() -> Vec<Case> {
    vec![
        Case {
            name: "consumers/MC_resume_max_merge",
            spec: "Resume",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || run_resume(Rule::MaxMerge { generation: true }, true),
        },
        Case {
            name: "consumers/MC_resume_reader_time",
            spec: "Resume",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                let recover = Recover::Durable;
                run_resume(Rule::ReaderCounter { recover }, true)
            },
        },
        Case {
            name: "consumers/MC_resume_reader_time_from_read",
            spec: "Resume",
            source_file: file!(),
            expect: Some("RewindKept"),
            nightly: false,
            run: || {
                let recover = Recover::FromRead;
                run_resume(Rule::ReaderCounter { recover }, true)
            },
        },
        Case {
            name: "consumers/MC_resume_node_time",
            spec: "Resume",
            source_file: file!(),
            expect: Some("NoRewind"),
            nightly: false,
            run: || run_resume(Rule::NodeTime, true),
        },
        Case {
            name: "consumers/MC_resume_max_merge_no_generation",
            spec: "Resume",
            source_file: file!(),
            expect: Some("RewindKept"),
            nightly: false,
            run: || run_resume(Rule::MaxMerge { generation: false }, true),
        },
        Case {
            name: "consumers/MC_resume_reader_time_unrecovered",
            spec: "Resume",
            source_file: file!(),
            expect: Some("NoRewind"),
            nightly: false,
            run: || {
                let recover = Recover::Not;
                run_resume(Rule::ReaderCounter { recover }, true)
            },
        },
        Case {
            name: "consumers/MC_resume_max_merge_one_node",
            spec: "Resume",
            source_file: file!(),
            expect: Some("NoRewind"),
            nightly: false,
            run: || run_resume(Rule::MaxMerge { generation: true }, false),
        },
        Case {
            name: "consumers/MC_resume_logs",
            spec: "ResumeLogs",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                check_safety(&ResumeLogs {
                    join: Join::LogFloor,
                    fold: true,
                })
            },
        },
        Case {
            name: "consumers/MC_resume_logs_writer_max",
            spec: "ResumeLogs",
            source_file: file!(),
            expect: Some("NoSkip"),
            nightly: false,
            run: || {
                check_safety(&ResumeLogs {
                    join: Join::WriterMax,
                    fold: true,
                })
            },
        },
        Case {
            name: "consumers/MC_resume_logs_sum",
            spec: "ResumeLogs",
            source_file: file!(),
            expect: Some("NoResurrect"),
            nightly: false,
            run: || {
                check_safety(&ResumeLogs {
                    join: Join::Sum,
                    fold: true,
                })
            },
        },
        Case {
            name: "consumers/MC_resume_logs_sum_no_fold",
            spec: "ResumeLogs",
            source_file: file!(),
            expect: Some("NoRewind"),
            nightly: false,
            run: || {
                check_safety(&ResumeLogs {
                    join: Join::Sum,
                    fold: false,
                })
            },
        },
        Case {
            name: "consumers/MC_resume_logs_removed",
            spec: "ResumeLogs",
            source_file: file!(),
            expect: Some("NoResurrect"),
            nightly: false,
            run: || {
                check_safety(&ResumeLogs {
                    join: Join::LogRemove,
                    fold: true,
                })
            },
        },
        Case {
            name: "consumers/MC_resume_epochs",
            spec: "ResumeEpochs",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                check_safety(&ResumeEpochs {
                    mark: Mark::FoldedEntries,
                    reopens: 1,
                    ends: E_END,
                })
            },
        },
        Case {
            name: "consumers/Nightly_resume_epochs",
            spec: "ResumeEpochs",
            source_file: file!(),
            expect: None,
            nightly: true,
            run: || {
                check_safety(&ResumeEpochs {
                    mark: Mark::FoldedEntries,
                    reopens: 2,
                    ends: E_END,
                })
            },
        },
        Case {
            name: "consumers/MC_resume_epochs_implicit",
            spec: "ResumeEpochs",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                check_safety(&ResumeEpochs {
                    mark: Mark::ImplicitBelow,
                    reopens: 1,
                    ends: E_END,
                })
            },
        },
        Case {
            name: "consumers/Nightly_resume_epochs_implicit",
            spec: "ResumeEpochs",
            source_file: file!(),
            expect: None,
            nightly: true,
            run: || {
                check_safety(&ResumeEpochs {
                    mark: Mark::ImplicitBelow,
                    reopens: 2,
                    ends: E_END,
                })
            },
        },
        Case {
            name: "consumers/MC_resume_epochs_implicit_both_folded",
            spec: "ResumeEpochs",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                check_safety(&ResumeEpochs {
                    mark: Mark::ImplicitBelow,
                    reopens: 1,
                    ends: E_END_SHORT,
                })
            },
        },
        Case {
            name: "consumers/MC_resume_epochs_below_unread",
            spec: "ResumeEpochs",
            source_file: file!(),
            expect: Some("NoResurrect"),
            nightly: false,
            run: || {
                check_safety(&ResumeEpochs {
                    mark: Mark::BelowUnread,
                    reopens: 1,
                    ends: E_END_SHORT,
                })
            },
        },
        Case {
            name: "consumers/MC_resume_epochs_removed",
            spec: "ResumeEpochs",
            source_file: file!(),
            expect: Some("NoResurrect"),
            nightly: false,
            run: || {
                check_safety(&ResumeEpochs {
                    mark: Mark::Removed,
                    reopens: 1,
                    ends: E_END,
                })
            },
        },
        Case {
            name: "consumers/MC_resume_epochs_at_mark",
            spec: "ResumeEpochs",
            source_file: file!(),
            expect: Some("NoSkip"),
            nightly: false,
            run: || {
                check_safety(&ResumeEpochs {
                    mark: Mark::AboveFolds,
                    reopens: 1,
                    ends: E_END,
                })
            },
        },
        Case {
            name: "consumers/MC_positions",
            spec: "Positions",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || run_cfg(3, true, 0, true, true, false),
        },
        Case {
            name: "consumers/MC_positions_lsn",
            spec: "Positions",
            source_file: file!(),
            expect: Some("ServesNewestHeld"),
            nightly: false,
            run: || run_cfg(3, false, 0, true, true, false),
        },
        Case {
            name: "consumers/MC_cursor",
            spec: "Positions",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || run_cfg(0, true, 4, false, false, true),
        },
        Case {
            name: "consumers/Nightly_positions",
            spec: "Positions",
            source_file: file!(),
            expect: None,
            nightly: true,
            run: || run_cfg(4, true, 1, true, true, true),
        },
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Each PR case's states, pinned (the checker is a serial BFS, so a failing case's count
    /// to its counterexample is fixed too): a model's step or rule changed changes them.
    const DISTINCT: [(&str, usize); 21] = [
        ("consumers/MC_resume_max_merge", 3275345),
        ("consumers/MC_resume_reader_time", 3242321),
        ("consumers/MC_resume_reader_time_from_read", 397630),
        ("consumers/MC_resume_node_time", 98428),
        ("consumers/MC_resume_max_merge_no_generation", 5061),
        ("consumers/MC_resume_reader_time_unrecovered", 96830),
        ("consumers/MC_resume_max_merge_one_node", 594),
        ("consumers/MC_resume_logs", 3650642),
        ("consumers/MC_resume_logs_writer_max", 258),
        ("consumers/MC_resume_logs_sum", 93839),
        ("consumers/MC_resume_logs_sum_no_fold", 94560),
        ("consumers/MC_resume_logs_removed", 91050),
        ("consumers/MC_resume_epochs", 8104119),
        ("consumers/MC_resume_epochs_implicit", 8104119),
        ("consumers/MC_resume_epochs_implicit_both_folded", 6163191),
        ("consumers/MC_resume_epochs_below_unread", 229180),
        ("consumers/MC_resume_epochs_removed", 194276),
        ("consumers/MC_resume_epochs_at_mark", 13350),
        ("consumers/MC_positions", 5983),
        ("consumers/MC_positions_lsn", 14),
        ("consumers/MC_cursor", 25787),
    ];

    /// Why: a reopen behind an acknowledged commit is NoRewind in each model, though no
    /// case's design reaches one first (each off rule fails another invariant before it).
    #[test]
    fn a_reopen_behind_an_acknowledged_commit_is_a_rewind() {
        let c = Cur {
            old: 1,
            new: 0,
            folded: false,
        };
        let mut s = ResumeLogs {
            join: Join::LogFloor,
            fold: true,
        }
        .init()[0];
        (s.reqs[0], s.n_req, s.held[0]) = (LReq { c, acked: true }, 1, 0b111);
        s.acked = Cur { old: 2, ..c };
        let mut out = vec![];
        ResumeLogs {
            join: Join::LogFloor,
            fold: true,
        }
        .next(&s, &mut out);
        assert!(out.iter().any(|n| n.bad == Some("NoRewind")));

        let m = ResumeEpochs {
            mark: Mark::ImplicitBelow,
            reopens: 1,
            ends: E_END,
        };
        let mut s = m.init()[0];
        let c = Cur3 {
            seq: [1, 0, 0],
            folded: [false; 2],
        };
        (s.reqs[0], s.n_req, s.held[0], s.acked_seq) =
            (EReq { c, acked: true }, 1, 0b111, [2, 0, 0]);
        let mut out = vec![];
        m.next(&s, &mut out);
        assert!(out.iter().any(|n| n.bad == Some("NoRewind")));
    }

    #[test]
    fn the_design_holds_and_each_rule_is_needed() {
        let cases: Vec<Case> = cases().into_iter().filter(|c| !c.nightly).collect();
        assert_eq!(cases.len(), DISTINCT.len());
        let (mut got, mut want) = (vec![], vec![]);
        for (c, (name, distinct)) in cases.into_iter().zip(DISTINCT) {
            let r = (c.run)();
            got.push((c.name, r.violated, r.distinct));
            want.push((name, c.expect, distinct));
        }
        assert_eq!(got, want);
    }
}
