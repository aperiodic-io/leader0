//! An owned stream's appends pipelined through its coordinator: an owner keeps several
//! appends of the stream in flight (`owned::coordinator`'s `Pipeline`, at most `DEPTH`), each at
//! the number after the one before it, and releases their acknowledgements in order. Modelled
//! before it is built (AGENTS.md, Formal verification 5), over `owned_coordinator.rs`'s
//! boundary: the takeover is one step, and the nodes keep only the prefix of their log that
//! agrees with the owner's runs.
//!
//! Three nodes, one client and a rival. Actions (each names the code that it is):
//! - `Claim(M)`, `Rival(M)` (`Owner::takeover`): a claim at the next epoch through the majority
//!   `M`, in one step; a rival's while the client's pipeline is in flight leaves its appends
//!   to land fenced, or not at all. No node of `M` promised a newer owner.
//! - `Promise(n)`: a newer rival's promise lands on node `n` alone (its claim not done): the
//!   node refuses this owner from now on.
//!
//! Bounds: in `pr`, no rival claims and a promise may land on each node (every node may refuse
//! an append); in `nightly` (`_takeover`), a rival claims mid-pipeline and one promise lands.
//! - `Send` (`serve`'s `OwnerReq::Append`, `Coordinator::append` with appends in flight): the
//!   client's next event, without waiting for the ones before it, at the owner's next number
//!   (its length and every append in flight), its `Control::Own` to each node; at most `DEPTH`
//!   in flight, none once the owner is poisoned.
//! - `Deliver(m)`: a node takes the request: fenced, short of the batch's number (an earlier
//!   one of the pipeline not landed there yet: a request reordered), or the batch written
//!   over the prefix that agrees. A node short of it whose whole log agrees keeps the batch
//!   past its gap (`owned::Copy` keeps a batch that fits its run) and holds it once the gap is
//!   filled.
//! - `Answer(m)`, `Lose(m)`: the answer reaches the engine, or the request or its answer is
//!   lost (a request may still land).
//! - `Resend(i, n)` (the engine's retry): an append node `n` answered short of is sent to it
//!   again (once), the same bytes at the same number, after the append before it is answered
//!   there.
//! - `Decide(i)`: append `i`, every send of it answered, is stored once a majority took it and
//!   none answered fenced, refused when every node refused it, else its outcome is unknown.
//!
//! Invariants:
//! - `AckHeld`: an acknowledged entry is held at its number by a majority (no lost ack).
//! - `OneLogPerEpoch`: no two nodes hold different entries at one number of one epoch
//!   (agreement).
//! - `InOrder`: an owner's acknowledgements are released in the order of their numbers.
//! - `NoAckPastUnknown`: no append of an epoch is acknowledged at a number past one of that
//!   epoch whose client was told its outcome is unknown (or refused).
//! - `RefusedHeldNowhere`: an entry told refused is held by no node.
//!
//! Its rules, a switch each, each off fails:
//! - `in_order`: only the first append in flight is decided (off: a later one is acknowledged
//!   before an earlier one whose outcome is then unknown; `InOrder`).
//! - `poison_later`: an append whose outcome is unknown fails every append after it, unknown,
//!   and poisons the owner (off: a later one is acknowledged past it; `NoAckPastUnknown`).
//! - `join_round`: an append is decided once every send of it is answered (off: refused once a
//!   majority refused, and the third node takes it; `RefusedHeldNowhere`).
//! - `match_call`: an answer counts only for the owner, append and node of its call (off: an
//!   answer of the append before counts for the next; `AckHeld`).
//! - `resend_unknown` (`Coordinator::step_resend`): a node that refuses the batch sent again
//!   is not a refusal of the append, whose outcome is then not known (off: a node that kept it
//!   past a gap is sent it again, refuses it fenced, and the append is told refused though the
//!   node holds it; `RefusedHeldNowhere`). The model test's simulated nodes found it
//!   (`owned::coordinator::model_pipe`).
//!
//! Not a switch: the engine counts a later append's node by the most it is known to hold
//! (`Coordinator::holds`), as its answer to the append before may be newer than its own. It
//! is a node's own word that it holds the log through the end, so either way is safe: it
//! only lets an append be acknowledged that would else be unknown (here every answer is
//! taken as it is).

use crate::checker::{Case, CheckResult, Model, check_safety};

const NODES: usize = 3;
const LEN: usize = 2;
const EVENTS: u8 = 2;
const CLAIMS: u8 = 2;
const MSGS: usize = 6;
const DEPTH: usize = 2;
const NEED: usize = NODES / 2 + 1;
/// The epoch of a rival's promise that lands on one node alone (`Promise`).
const RIVAL: u8 = CLAIMS + 1;

const PENDING: u8 = 0;
const TOOK: u8 = 1;
const SHORT: u8 = 2;
const FENCED: u8 = 3;
const FAILED: u8 = 4;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct Node {
    fence: u8,
    len: u8,
    log: [(u8, u8); LEN],
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct Msg {
    live: bool,
    node: u8,
    owner: u8,
    op: u8,
    seq: u8,
    entry: u8,
    base: [(u8, u8); LEN],
    answer: Option<u8>,
    /// The batch sent again (`Resend`).
    resend: bool,
    ghost: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct Op {
    id: u8,
    seq: u8,
    entry: u8,
    answers: [u8; NODES],
    resent: [bool; NODES],
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct Owner {
    epoch: u8,
    /// Acknowledged through here; its log, with the entries in flight past it.
    len: u8,
    log: [(u8, u8); LEN],
    poisoned: bool,
    ops: u8,
    /// The appends in flight, by number.
    fly: [Option<Op>; DEPTH],
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct State {
    nodes: [Node; NODES],
    msgs: [Msg; MSGS],
    claims: u8,
    owner: Owner,
    ev: u8,
    again: bool,
    /// Rivals' promises that landed on one node each (`Promise`).
    promised: u8,
    /// Each number's acknowledged entry; per epoch, where its owner started, the numbers it
    /// acknowledged and those told unknown or refused (bit masks); the entries told refused.
    acked: [(u8, u8); LEN],
    start: [u8; CLAIMS as usize + 1],
    acks: [u8; CLAIMS as usize + 1],
    unknown: [u8; CLAIMS as usize + 1],
    refused: [(u8, u8); EVENTS as usize],
}

struct OwnerPipeline {
    in_order: bool,
    poison_later: bool,
    join_round: bool,
    match_call: bool,
    resend_unknown: bool,
    /// Bounds: whether a rival claims (`Rival`), and how many single-node promises land.
    rival: bool,
    promises: u8,
}

const MAJORITIES: [[bool; NODES]; 3] = [
    [true, true, false],
    [true, false, true],
    [false, true, true],
];

impl OwnerPipeline {
    fn takeover(s: &mut State, m: &[bool; NODES]) -> (u8, Node) {
        s.claims += 1;
        let e = s.claims;
        let rank = |n: &Node| match n.len {
            0 => (0, 0),
            l => (n.log[l as usize - 1].0, l),
        };
        let mut best: Option<Node> = None;
        for (n, _) in s.nodes.iter().zip(m).filter(|x| *x.1) {
            if best.is_none_or(|b| rank(n) >= rank(&b)) {
                best = Some(*n);
            }
        }
        let b = best.expect("a majority");
        for (n, _) in s.nodes.iter_mut().zip(m).filter(|x| *x.1) {
            n.fence = e;
            n.len = b.len;
            for k in 0..LEN {
                n.log[k] = if k < b.len as usize { b.log[k] } else { (0, 0) };
            }
        }
        (e, b)
    }

    fn put(s: &mut State, m: Msg) {
        *s.msgs.iter_mut().find(|m| !m.live).expect("a free slot") = m;
    }

    fn free(s: &State) -> usize {
        s.msgs.iter().filter(|m| !m.live).count()
    }

    fn request(o: &Owner, op: &Op, n: usize) -> Msg {
        let mut base = [(0, 0); LEN];
        base[..op.seq as usize].copy_from_slice(&o.log[..op.seq as usize]);
        Msg {
            live: true,
            node: n as u8,
            owner: o.epoch,
            op: op.id,
            seq: op.seq,
            entry: op.entry,
            base,
            answer: None,
            resend: false,
            ghost: false,
        }
    }

    /// The append in flight and node an answer `m` counts for (`match_call`: its own; else
    /// any append's waiting slot at that node).
    fn slot(&self, s: &State, m: &Msg) -> Option<(usize, usize)> {
        let n = m.node as usize;
        (0..DEPTH).find_map(|i| {
            let op = s.owner.fly[i]?;
            let ours = m.owner == s.owner.epoch && m.op == op.id;
            (op.answers[n] == PENDING && (ours || !self.match_call)).then_some((i, n))
        })
    }

    fn decided(&self, op: &Op) -> Option<Result<(), bool>> {
        let count = |a| op.answers.iter().filter(|&&x| x == a).count();
        let (took, fenced) = (count(TOOK), count(FENCED));
        let early = !self.join_round && (took >= NEED || fenced >= NEED);
        if count(PENDING) > 0 && !early {
            return None;
        }
        let answered = NODES - count(PENDING);
        Some(match fenced {
            0 if took >= NEED => Ok(()),
            f if f > 0 && f == answered => Err(true),
            _ => Err(false),
        })
    }

    /// The client is told `op`'s outcome is not known (or refused).
    fn failed(s: &mut State, op: &Op, refused: bool) {
        let e = s.owner.epoch as usize;
        s.unknown[e] |= 1 << op.seq;
        if refused {
            s.refused[op.entry as usize - 1] = (s.owner.epoch, op.entry);
        }
    }
}

impl Model for OwnerPipeline {
    type State = State;

    fn init(&self) -> Vec<State> {
        vec![State {
            again: true,
            ..State::default()
        }]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        let o = s.owner;
        let flying = o.fly.iter().flatten().count();
        // Claim(M) (once the client's appends all have their outcome), Rival(M): a majority
        // of nodes none of which promised a newer owner
        let e = s.claims + 1;
        let free = |m: &&[bool; NODES]| (m.iter().zip(&s.nodes)).all(|(&x, n)| !x || n.fence < e);
        for m in MAJORITIES.iter().filter(|_| s.claims < CLAIMS).filter(free) {
            if s.again && flying == 0 && s.ev < EVENTS {
                let mut ns = *s;
                let (e, b) = Self::takeover(&mut ns, m);
                ns.owner = Owner {
                    epoch: e,
                    len: b.len,
                    log: b.log,
                    ..Owner::default()
                };
                ns.start[e as usize] = b.len;
                ns.again = false;
                out.push(ns);
            }
            if self.rival {
                let mut ns = *s;
                Self::takeover(&mut ns, m);
                out.push(ns);
            }
        }
        // Promise(n): a rival's promise lands on node `n` alone, which refuses this owner from
        // now on
        for n in (0..NODES).filter(|&n| s.promised < self.promises && s.nodes[n].fence < RIVAL) {
            let mut ns = *s;
            (ns.nodes[n].fence, ns.promised) = (RIVAL, s.promised + 1);
            out.push(ns);
        }
        // Send: the client's next event, the ones before it still in flight
        let next = o.len + flying as u8;
        let open = !s.again && o.epoch != 0 && !o.poisoned && flying < DEPTH;
        if open && s.ev < EVENTS && (next as usize) < LEN && Self::free(s) >= NODES {
            let mut ns = *s;
            let op = Op {
                id: o.ops,
                seq: next,
                entry: s.ev + 1,
                ..Op::default()
            };
            ns.owner.ops += 1;
            ns.owner.log[next as usize] = (o.epoch, op.entry);
            ns.owner.fly[flying] = Some(op);
            ns.ev += 1;
            for n in 0..NODES {
                let m = Self::request(&ns.owner, &op, n);
                Self::put(&mut ns, m);
            }
            out.push(ns);
        }
        for (i, m) in s.msgs.iter().enumerate().filter(|m| m.1.live) {
            match m.answer {
                // Deliver(m)
                None => {
                    let mut ns = *s;
                    let n = &mut ns.nodes[m.node as usize];
                    let agree = (0..m.seq.min(n.len) as usize)
                        .find(|&k| n.log[k] != m.base[k])
                        .map_or(m.seq.min(n.len), |k| k as u8);
                    let answer = if n.fence > m.owner {
                        FENCED
                    } else if agree < m.seq {
                        n.fence = m.owner;
                        if agree == n.len {
                            // (all it holds agrees: it keeps the batch past its gap)
                            n.log[m.seq as usize] = (m.owner, m.entry);
                        } else {
                            n.len = agree;
                            for k in agree as usize..LEN {
                                n.log[k] = (0, 0);
                            }
                        }
                        SHORT
                    } else {
                        n.fence = m.owner;
                        // (the same entry again, a resend: what it holds past it stays; else
                        // what it kept past it of another owner goes, and its own stays)
                        let same = n.len > m.seq && n.log[m.seq as usize] == (m.owner, m.entry);
                        if !same {
                            n.log[m.seq as usize] = (m.owner, m.entry);
                            for k in m.seq as usize + 1..LEN {
                                if n.log[k].0 != m.owner {
                                    n.log[k] = (0, 0);
                                }
                            }
                            n.len = m.seq + 1;
                            // (the gap filled: what it kept past it is held)
                            while (n.len as usize) < LEN && n.log[n.len as usize].0 == m.owner {
                                n.len += 1;
                            }
                        }
                        TOOK
                    };
                    ns.msgs[i] = match m.ghost {
                        true => Msg::default(),
                        false => Msg {
                            answer: Some(answer),
                            ..*m
                        },
                    };
                    out.push(ns);
                }
                // Answer(m)
                Some(a) => {
                    let mut ns = *s;
                    ns.msgs[i] = Msg::default();
                    // (a node that refuses the batch sent again may hold it from before)
                    let a = match (m.resend, a, self.resend_unknown) {
                        (true, FENCED, true) => FAILED,
                        _ => a,
                    };
                    if let Some((k, n)) = self.slot(s, m) {
                        ns.owner.fly[k].as_mut().expect("in flight").answers[n] = a;
                    }
                    out.push(ns);
                }
            }
            // Lose(m)
            if !m.ghost {
                let mut ns = *s;
                ns.msgs[i] = match m.answer {
                    None => Msg { ghost: true, ..*m },
                    Some(_) => Msg::default(),
                };
                if let Some((k, n)) = self.slot(s, m) {
                    ns.owner.fly[k].as_mut().expect("in flight").answers[n] = FAILED;
                }
                out.push(ns);
            }
        }
        for k in 0..DEPTH {
            let Some(op) = o.fly[k] else { continue };
            // Resend(k, n): the same bytes to a node that answered short, once the append
            // before it is answered there
            for n in 0..NODES {
                let before = k == 0 || o.fly[k - 1].is_none_or(|p| p.answers[n] != PENDING);
                if op.answers[n] == SHORT && !op.resent[n] && before && Self::free(s) > 0 {
                    let mut ns = *s;
                    let f = ns.owner.fly[k].as_mut().expect("in flight");
                    (f.answers[n], f.resent[n]) = (PENDING, true);
                    let again = Msg {
                        resend: true,
                        ..Self::request(&o, &op, n)
                    };
                    Self::put(&mut ns, again);
                    out.push(ns);
                }
            }
            // Decide(k): the first in flight, or (without `in_order`) any
            if k > 0 && self.in_order {
                continue;
            }
            let Some(outcome) = self.decided(&op) else {
                continue;
            };
            let mut ns = *s;
            let e = o.epoch as usize;
            match outcome {
                Ok(()) => {
                    ns.acked[op.seq as usize] = (o.epoch, op.entry);
                    ns.acks[e] |= 1 << op.seq;
                    ns.owner.len = ns.owner.len.max(op.seq + 1);
                    ns.owner.fly[k] = None;
                }
                Err(refused) => {
                    Self::failed(&mut ns, &op, refused);
                    ns.owner.fly[k] = None;
                    ns.owner.poisoned = true;
                    ns.again = true;
                    if self.poison_later {
                        // (every append after it: unknown, the owner forgotten)
                        for later in o.fly.iter().flatten().filter(|p| p.seq > op.seq) {
                            Self::failed(&mut ns, later, false);
                        }
                        ns.owner.fly = [None; DEPTH];
                    }
                }
            }
            // (the appends in flight stay in number order)
            let mut fly: Vec<Op> = ns.owner.fly.iter().flatten().copied().collect();
            fly.sort_by_key(|p| p.seq);
            ns.owner.fly = [None; DEPTH];
            for (j, p) in fly.into_iter().enumerate() {
                ns.owner.fly[j] = Some(p);
            }
            if ns.owner.fly.iter().all(Option::is_none) && ns.owner.poisoned {
                ns.owner = Owner::default();
            }
            out.push(ns);
        }
    }

    fn check_inv(&self, s: &State, _: bool) -> Result<(), &'static str> {
        // (held through its length; kept past a gap, held once the gap fills)
        let holds = |n: &Node, k: usize| (n.len as usize > k).then_some(n.log[k]);
        let keeps = |n: &Node, k: usize| (n.log[k] != (0, 0)).then_some(n.log[k]);
        for k in 0..LEN {
            for a in 0..NODES {
                for b in a + 1..NODES {
                    let (x, y) = (keeps(&s.nodes[a], k), keeps(&s.nodes[b], k));
                    if let (Some(x), Some(y)) = (x, y)
                        && x.0 == y.0
                        && x.1 != y.1
                    {
                        return Err("OneLogPerEpoch");
                    }
                }
            }
            let ack = s.acked[k];
            if ack.0 != 0 && s.nodes.iter().filter(|n| holds(n, k) == Some(ack)).count() < NEED {
                return Err("AckHeld");
            }
            for r in s.refused.iter().filter(|r| r.0 != 0) {
                if s.nodes.iter().any(|n| keeps(n, k) == Some(*r)) {
                    return Err("RefusedHeldNowhere");
                }
            }
        }
        for e in 1..=CLAIMS as usize {
            let (acks, unknown) = (s.acks[e], s.unknown[e]);
            // (from where its owner started, without a gap)
            if unknown != 0 && acks >> unknown.trailing_zeros() > 1 {
                return Err("NoAckPastUnknown");
            }
            let from = acks >> s.start[e];
            if acks != 0 && (acks.trailing_zeros() as u8) != s.start[e] || from & (from + 1) != 0 {
                return Err("InOrder");
            }
        }
        Ok(())
    }
}

const ALL: OwnerPipeline = OwnerPipeline {
    in_order: true,
    poison_later: true,
    join_round: true,
    match_call: true,
    resend_unknown: true,
    rival: false,
    promises: NODES as u8,
};

/// The bigger bound (nightly): a rival's claim mid-pipeline (a takeover: a majority fenced,
/// its copies the best of theirs), and one promise more on the third node.
const TAKEOVER: OwnerPipeline = OwnerPipeline {
    rival: true,
    promises: 1,
    ..ALL
};

fn run(f: fn(&mut OwnerPipeline)) -> CheckResult {
    let mut m = ALL;
    f(&mut m);
    check_safety(&m)
}

fn run_takeover(f: fn(&mut OwnerPipeline)) -> CheckResult {
    let mut m = TAKEOVER;
    f(&mut m);
    check_safety(&m)
}

pub fn cases() -> Vec<Case> {
    let case = |name, expect, run| Case {
        name,
        spec: "OwnerPipeline",
        source_file: file!(),
        expect,
        nightly: false,
        run,
    };
    vec![
        case("owner_pipeline/MC_owner_pipeline", None, || run(|_| {})),
        case(
            "owner_pipeline/MC_owner_pipeline_out_of_order",
            Some("InOrder"),
            || run(|m| m.in_order = false),
        ),
        case(
            "owner_pipeline/MC_owner_pipeline_past_unknown",
            Some("NoAckPastUnknown"),
            || run(|m| m.poison_later = false),
        ),
        case(
            "owner_pipeline/MC_owner_pipeline_early_refusal",
            Some("RefusedHeldNowhere"),
            || run(|m| m.join_round = false),
        ),
        case(
            "owner_pipeline/MC_owner_pipeline_stale_answer",
            Some("RefusedHeldNowhere"),
            || run(|m| m.match_call = false),
        ),
        case(
            "owner_pipeline/MC_owner_pipeline_resend_refused",
            Some("RefusedHeldNowhere"),
            || run(|m| m.resend_unknown = false),
        ),
        Case {
            nightly: true,
            ..case("owner_pipeline/MC_owner_pipeline_takeover", None, || {
                run_takeover(|_| {})
            })
        },
        Case {
            nightly: true,
            ..case(
                "owner_pipeline/MC_owner_pipeline_takeover_resend_refused",
                Some("RefusedHeldNowhere"),
                || run_takeover(|m| m.resend_unknown = false),
            )
        },
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Why: each `pr` config's verdict, and the states it reaches to it: a change to an
    /// action, a bound or a rule changes the count even where no invariant notices. (Minutes in
    /// a debug build: run in release, and by the `models` job's `pr`.)
    #[test]
    #[cfg_attr(debug_assertions, ignore)]
    fn the_design_holds_and_each_rule_is_needed() {
        let want = [
            14_192_537, 747_992, 4_496_740, 245_021, 5_774_711, 13_813_513,
        ];
        let got: Vec<_> = (cases().into_iter().filter(|c| !c.nightly))
            .map(|c| {
                let r = (c.run)();
                assert_eq!(r.violated, c.expect, "{}", c.name);
                r.distinct
            })
            .collect();
        assert_eq!(got, want);
    }

    /// Why: with every rule on, the model reaches what the pipeline is: two appends in
    /// flight at once, both acknowledged in one epoch, a resend, a fenced answer in flight,
    /// an unknown outcome that fails the append after it, a batch a node keeps past a gap,
    /// and an append told refused; that the invariants hold is not because it never gets
    /// there.
    #[test]
    fn the_design_reaches_each_outcome() {
        use std::collections::{HashSet, VecDeque};
        type Goal = (&'static str, fn(&State) -> bool);
        let goals: [Goal; 7] = [
            ("two in flight", |s| s.owner.fly.iter().all(Option::is_some)),
            ("two acked", |s| s.acks.iter().any(|a| a.count_ones() == 2)),
            ("resent", |s| {
                s.owner
                    .fly
                    .iter()
                    .flatten()
                    .any(|o| o.resent.contains(&true))
            }),
            ("fenced", |s| {
                s.owner
                    .fly
                    .iter()
                    .flatten()
                    .any(|o| o.answers.contains(&FENCED))
            }),
            ("poisoned tail", |s| {
                s.unknown.iter().any(|u| u.count_ones() == 2)
            }),
            ("kept past a gap", |s| {
                s.nodes
                    .iter()
                    .any(|n| (n.len as usize..LEN).any(|k| n.log[k] != (0, 0)))
            }),
            ("refused", |s| s.refused.iter().any(|r| r.0 != 0)),
        ];
        let mut left: Vec<_> = goals.to_vec();
        let (mut seen, mut queue, mut next) = (HashSet::new(), VecDeque::new(), vec![]);
        queue.extend(ALL.init());
        while let Some(s) = queue.pop_front() {
            left.retain(|g| !(g.1)(&s));
            if left.is_empty() {
                return;
            }
            next.clear();
            ALL.next(&s, &mut next);
            for n in next.drain(..) {
                if seen.insert(n) {
                    queue.push_back(n);
                }
            }
        }
        let left: Vec<_> = left.iter().map(|g| g.0).collect();
        panic!("never reached: {left:?}");
    }
}
