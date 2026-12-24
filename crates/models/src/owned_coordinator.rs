//! Five rules of an owned stream's coordinator (`crates/cluster/src/owner/coordinator.rs`,
//! `Coordinator::step`) and its host (`crates/cluster/src/owner.rs`) for appends: an append's
//! answers are matched to the request that sent them, an outcome is decided only once each of
//! its sends is answered, an append whose future is dropped leaves its owner taking no other
//! append, and a node looks at its fence again once it stored a batch (two rules, of what it answers). It is not a model of the engine and host whole: the takeover is one step, and
//! sync and catch-up, reads, `current`, the lookup, tells and tellings, and the host's routing
//! (`drive`, `start_tells`) are not modelled (the differential check
//! `owner::coordinator::model_coordinator` and `owned.rs`'s `OwnedStreams` are theirs). The
//! protocol the sends serve (promises, ranking, catch-up, lists) is `owned.rs`'s, and what moving
//! the owner into a node adds (a claim again, `reclaim`, `expect`) is `owner_rpc.rs`'s.
//!
//! Three nodes, one client and a rival. Actions (each names the code that it is):
//! - `Claim(M)` (`Owner::takeover`; the engine's `Takeover` op): the client claims the stream
//!   at a new epoch: the nodes of the majority `M` promise it (their fence raised), the best
//!   of their copies (`decide::best`: the newest run held, then the furthest, the last of a
//!   tie) is the owner's log, cut where it holds it, and `M` takes it (`sync`). The owner is
//!   held under that epoch, its length the log's (`Owners::claimed`).
//! - `Rival(M)`: another client's claim, the same way; the client's owner is now fenced at `M`.
//! - `Send` (`serve`'s `OwnerReq::Append`, `Owner::append`; the engine's `Append` op): the
//!   client's next event goes to its owner, which refuses it at once if an earlier append's
//!   outcome is unknown (`poisoned`); else it sends `Control::Own` with the batch at its
//!   length to each node (`Action::Send`, one call id each: `Call { op, node }`).
//! - `Fence` (a takeover that ends after its promises): a rival's claim every node promised, which
//!   goes no further. The nodes' logs are as they were.
//! - `Deliver(m)` (`LocalNode::owned_control`, `owned::Replica`): a node takes the request: a
//!   fence above the owner's epoch refuses it (`Refused::Fenced`), a node short of the batch's
//!   number holds less than its end (not taken, not refused), else the batch is on its way to the
//!   node's log (what the copy held past it cut).
//! - `Store(m)` (`LocalNode::own_batch`): the batch is on the node's disk, in its owner's log, and
//!   the node answers that it holds it. A claim may have come in between.
//! - `Answer(m)` (`Event::Answered`): the answer reaches the engine.
//! - `Lose(m)`: the request or its answer is lost (the host's call fails): the engine is told
//!   so (`Reply::Failed`), and a request not yet delivered may still be (a late request).
//! - `Decide` (the engine's step on the round's last answer): with every send answered, the
//!   append is stored once a majority holds it and none answered fenced (`decide::enough`,
//!   `decide::fenced`), refused when every node refused it (`decide::not_taken`), else its
//!   outcome is unknown. Either failure forgets the owner (`Owners::failed`): the client
//!   claims again.
//! - `Cancel` (the request's future dropped mid-append; `serve`'s caller gone): the operation
//!   is dropped, its sends may still land and be answered, and the owner stays held. Its
//!   client gives the event up (its outcome unknown) and may send its next one to the owner.
//!
//! Invariants:
//! - `OneLogPerEpoch`: no two nodes hold different entries at one number in one owner's epoch
//!   (a second log of the epoch: a takeover may rank either copy best).
//! - `AckHeld`: an acknowledged entry is held at its number by a majority of the nodes.
//! - `RefusedHeldNowhere`: an entry the client was told refused is held by no node.
//!
//! Its rules, a switch each, each off fails:
//! - `poison_first` (`Coordinator`'s `poisoned`, set as the append's sends are returned): off,
//!   poisoned only once the outcome is known unknown, a dropped append leaves the owner
//!   serving the next event at the same number: `OneLogPerEpoch`
//!   (`MC_owned_coordinator_late_poison`).
//! - `match_call` (`Coordinator::step` takes an answer only of the operation and node of its
//!   call, `Call`): off, an answer of a dropped append counts for a later one at that node:
//!   `AckHeld` (`MC_owned_coordinator_stale_answer`).
//! - `join_round` (the engine decides once every send of the round is answered, as the old
//!   `futures_lite` join did): off, it decides once a majority took it or refused it, and a
//!   node that takes it later holds an entry told refused: `RefusedHeldNowhere`
//!   (`MC_owned_coordinator_early_refusal`).
//! - `fence_again` (`LocalNode::execute_replica`): once the batch is stored the node looks at its fence
//!   again, and does not say it holds a batch that a newer claim's promise may not have counted.
//!   Off, the claim goes by a log without it: `AckHeld` (`MC_owned_coordinator_fence_once`).
//! - `late_unknown` (the same): it answers an error, and no refusal, since a refusal says the
//!   batch is held nowhere: `RefusedHeldNowhere` (`MC_owned_coordinator_late_refused`).

use crate::checker::{Case, CheckResult, Model, check_safety};

/// The stream's nodes, the log's sequence numbers, the client's events, claims at most, and
/// messages in flight at most.
const NODES: usize = 3;
const LEN: usize = 2;
const EVENTS: u8 = 3;
const CLAIMS: u8 = 3;
const MSGS: usize = 5;
const NEED: usize = NODES / 2 + 1;

/// An answer slot of an append's send: not yet answered, the node holds the batch, it holds
/// less (behind), it refused as fenced, or the call failed.
const PENDING: u8 = 0;
const TOOK: u8 = 1;
const SHORT: u8 = 2;
const FENCED: u8 = 3;
const FAILED: u8 = 4;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default)]
struct Node {
    fence: u8,
    /// The owner whose log its copy names last.
    of: u8,
    len: u8,
    /// Each number's entry: the epoch of the owner that wrote it, and the client's event
    /// (one past its index).
    log: [(u8, u8); LEN],
}

/// A message: the request of an append (`Control::Own` with its batch) from the owner of
/// `owner` (its epoch), its operation `op`, to `node`, or its answer on the way back.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default)]
struct Msg {
    live: bool,
    node: u8,
    owner: u8,
    op: u8,
    seq: u8,
    entry: u8,
    /// The owner's log below `seq` (`Control::Own`'s runs: a node keeps only what agrees).
    base: [(u8, u8); LEN],
    /// The node took the request, and stores its batch.
    storing: bool,
    /// None: the request on its way; Some: the answer (`TOOK`, `SHORT`, `FENCED`).
    answer: Option<u8>,
    /// The request was lost to its caller (its answer is not wanted), and may still land.
    ghost: bool,
}

/// The owner the client holds (epoch 0: none), as the engine keeps it.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct Owner {
    epoch: u8,
    len: u8,
    log: [(u8, u8); LEN],
    poisoned: bool,
    /// Operations it started (the next op's id), and the one in flight.
    ops: u8,
    op: Option<Op>,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct Op {
    id: u8,
    seq: u8,
    entry: u8,
    answers: [u8; NODES],
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct State {
    nodes: [Node; NODES],
    msgs: [Msg; MSGS],
    claims: u8,
    owner: Owner,
    /// The client: its next event, and whether it must claim again.
    ev: u8,
    again: bool,
    /// Each number's acknowledged entry (epoch, event; 0: none), and the entries told refused.
    acked: [(u8, u8); LEN],
    refused: [(u8, u8); EVENTS as usize],
}

struct OwnedCoordinator {
    poison_first: bool,
    match_call: bool,
    join_round: bool,
    fence_again: bool,
    late_unknown: bool,
}

/// The majorities of the three nodes.
const MAJORITIES: [[bool; NODES]; 3] = [
    [true, true, false],
    [true, false, true],
    [false, true, true],
];

impl OwnedCoordinator {
    /// A claim at the next epoch through the majority `m` (`Owner::takeover`, in one step):
    /// the nodes promise, the best copy is the log, and each of `m` takes it. Its length.
    fn takeover(s: &mut State, m: &[bool; NODES]) -> (u8, Node) {
        s.claims += 1;
        let e = s.claims;
        // (`decide::best`: the epoch of the last entry held, then how far; the last of a tie)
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
            (n.fence, n.of) = (e, e);
            n.len = b.len;
            for k in 0..LEN {
                n.log[k] = if k < b.len as usize { b.log[k] } else { (0, 0) };
            }
        }
        (e, b)
    }

    fn free(s: &State) -> usize {
        s.msgs.iter().filter(|m| !m.live).count()
    }

    fn put(s: &mut State, m: Msg) {
        let slot = s.msgs.iter_mut().find(|m| !m.live).expect("a free slot");
        *slot = m;
    }

    /// The op's answer slot for message `m`, if the engine takes it (`match_call`: only of its
    /// own operation and owner).
    fn slot(&self, s: &State, m: &Msg) -> Option<usize> {
        let op = s.owner.op?;
        let ours = m.owner == s.owner.epoch && m.op == op.id;
        let n = m.node as usize;
        (op.answers[n] == PENDING && (ours || !self.match_call)).then_some(n)
    }

    /// The outcome of the op in flight, if the engine decides it now: Some(Ok) stored,
    /// Some(Err(true)) refused, Some(Err(false)) unknown.
    fn decided(&self, op: &Op) -> Option<Result<(), bool>> {
        let count = |a| op.answers.iter().filter(|&&x| x == a).count();
        let (took, fenced) = (count(TOOK), count(FENCED));
        let all = count(PENDING) == 0;
        let early = !self.join_round && (took >= NEED || fenced >= NEED);
        if !all && !early {
            return None;
        }
        let answered = NODES - count(PENDING);
        Some(match fenced {
            0 if took >= NEED => Ok(()),
            f if f > 0 && f == answered => Err(true),
            _ => Err(false),
        })
    }
}

impl Model for OwnedCoordinator {
    type State = State;

    fn init(&self) -> Vec<State> {
        vec![State {
            again: true,
            ..State::default()
        }]
    }

    /// The nodes are alike, and so are the places of the messages: the nodes in the order of what
    /// they hold and answered, the messages in theirs.
    fn canonicalize(&self, s: State) -> State {
        let answered = |n: usize| s.owner.op.map(|op| op.answers[n]);
        let mut from = [0, 1, 2];
        from.sort_by_key(|&n| (s.nodes[n], answered(n)));
        let mut t = s;
        for (to, &n) in from.iter().enumerate() {
            t.nodes[to] = s.nodes[n];
            if let (Some(op), Some(was)) = (&mut t.owner.op, s.owner.op) {
                op.answers[to] = was.answers[n];
            }
        }
        for m in t.msgs.iter_mut().filter(|m| m.live) {
            let to = from.iter().position(|&n| n == m.node as usize);
            m.node = to.expect("a node") as u8;
        }
        t.msgs.sort_unstable();
        t
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        // Claim(M), Rival(M)
        for m in MAJORITIES.iter().filter(|_| s.claims < CLAIMS) {
            if s.again && s.ev < EVENTS {
                let mut ns = *s;
                let (e, b) = Self::takeover(&mut ns, m);
                ns.owner = Owner {
                    epoch: e,
                    len: b.len,
                    log: b.log,
                    ..Owner::default()
                };
                ns.again = false;
                out.push(ns);
            }
            let mut ns = *s;
            Self::takeover(&mut ns, m);
            out.push(ns);
        }
        // Fence
        if s.claims < CLAIMS {
            let mut ns = *s;
            ns.claims += 1;
            for n in &mut ns.nodes {
                n.fence = ns.claims;
            }
            out.push(ns);
        }
        let o = s.owner;
        // Send: the client's next event to its owner
        let idle = !s.again && o.epoch != 0 && o.op.is_none();
        if idle && s.ev < EVENTS && (o.len as usize) < LEN && Self::free(s) >= NODES {
            let mut ns = *s;
            if o.poisoned {
                // (an earlier append's outcome is unknown: refused at once, as unknown)
                (ns.again, ns.owner) = (true, Owner::default());
            } else {
                let op = Op {
                    id: o.ops,
                    seq: o.len,
                    entry: s.ev + 1,
                    answers: [PENDING; NODES],
                };
                ns.owner.ops += 1;
                ns.owner.op = Some(op);
                ns.owner.poisoned = self.poison_first;
                for n in 0..NODES {
                    Self::put(
                        &mut ns,
                        Msg {
                            live: true,
                            node: n as u8,
                            owner: o.epoch,
                            op: op.id,
                            seq: op.seq,
                            entry: op.entry,
                            base: o.log,
                            storing: false,
                            answer: None,
                            ghost: false,
                        },
                    );
                }
            }
            out.push(ns);
        }
        for (i, m) in s.msgs.iter().enumerate().filter(|m| m.1.live) {
            match m.answer {
                // Store(m)
                None if m.storing => {
                    let mut ns = *s;
                    let n = &mut ns.nodes[m.node as usize];
                    // (a copy that names a newer owner's log holds nothing of this one past it)
                    if n.of == m.owner && n.len >= m.seq {
                        n.log[m.seq as usize] = (m.owner, m.entry);
                        n.len = n.len.max(m.seq + 1);
                    }
                    let answer = match n.fence > m.owner && self.fence_again {
                        true if self.late_unknown => FAILED,
                        true => FENCED,
                        false => TOOK,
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
                // Deliver(m)
                None => {
                    let mut ns = *s;
                    let n = &mut ns.nodes[m.node as usize];
                    // (`decide::accept`: the node takes the owner's runs, and keeps of its own
                    // only the prefix that agrees with them, `truncate_losers`)
                    let agree = (0..m.seq.min(n.len) as usize)
                        .find(|&k| n.log[k] != m.base[k])
                        .map_or(m.seq.min(n.len), |k| k as u8);
                    let answer = if n.fence > m.owner {
                        Some(FENCED)
                    } else if agree < m.seq {
                        (n.fence, n.of) = (m.owner, m.owner);
                        n.len = agree;
                        for k in agree as usize..LEN {
                            n.log[k] = (0, 0);
                        }
                        Some(SHORT)
                    } else {
                        (n.fence, n.of) = (m.owner, m.owner);
                        for k in m.seq as usize..LEN {
                            n.log[k] = (0, 0);
                        }
                        n.len = m.seq;
                        None
                    };
                    let storing = answer.is_none();
                    ns.msgs[i] = match m.ghost && !storing {
                        true => Msg::default(),
                        false => Msg {
                            answer,
                            storing,
                            ..*m
                        },
                    };
                    out.push(ns);
                }
                // Answer(m)
                Some(a) => {
                    let mut ns = *s;
                    ns.msgs[i] = Msg::default();
                    if let Some(k) = self.slot(s, m) {
                        ns.owner.op.as_mut().expect("an op").answers[k] = a;
                    }
                    out.push(ns);
                }
            }
            // Lose(m): its caller told the call failed; a request may still land
            if !m.ghost {
                let mut ns = *s;
                ns.msgs[i] = match m.answer {
                    None => Msg { ghost: true, ..*m },
                    Some(_) => Msg::default(),
                };
                if let Some(k) = self.slot(s, m) {
                    ns.owner.op.as_mut().expect("an op").answers[k] = FAILED;
                }
                out.push(ns);
            }
        }
        if let Some(op) = o.op {
            // Decide
            if let Some(outcome) = self.decided(&op) {
                let mut ns = *s;
                ns.owner.op = None;
                match outcome {
                    Ok(()) => {
                        ns.acked[op.seq as usize] = (o.epoch, op.entry);
                        ns.owner.log[op.seq as usize] = (o.epoch, op.entry);
                        (ns.owner.len, ns.owner.poisoned) = (op.seq + 1, false);
                        ns.ev += 1;
                    }
                    Err(refused) => {
                        if refused {
                            ns.refused[op.entry as usize - 1] = (o.epoch, op.entry);
                        }
                        // (`Owners::failed`: the client claims again; its event goes on)
                        (ns.again, ns.owner) = (true, Owner::default());
                        ns.ev += 1;
                    }
                }
                out.push(ns);
            }
            // Cancel: the request's future dropped; the owner stays held, its client goes on
            let mut ns = *s;
            ns.owner.op = None;
            ns.ev += 1;
            out.push(ns);
        }
    }

    fn check_inv(&self, s: &State, _: bool) -> Result<(), &'static str> {
        let holds = |n: &Node, k: usize| (n.len as usize > k).then_some(n.log[k]);
        for k in 0..LEN {
            for a in 0..NODES {
                for b in a + 1..NODES {
                    let (x, y) = (holds(&s.nodes[a], k), holds(&s.nodes[b], k));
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
                if s.nodes.iter().any(|n| holds(n, k) == Some(*r)) {
                    return Err("RefusedHeldNowhere");
                }
            }
        }
        Ok(())
    }
}

const ALL: OwnedCoordinator = OwnedCoordinator {
    poison_first: true,
    match_call: true,
    join_round: true,
    fence_again: true,
    late_unknown: true,
};

fn run(f: fn(&mut OwnedCoordinator)) -> CheckResult {
    let mut m = ALL;
    f(&mut m);
    check_safety(&m)
}

pub fn cases() -> Vec<Case> {
    let case = |name, expect, run| Case {
        name,
        spec: "OwnedCoordinator",
        source_file: file!(),
        expect,
        nightly: false,
        run,
    };
    vec![
        case("owned_coordinator/MC_owned_coordinator", None, || {
            run(|_| {})
        }),
        case(
            "owned_coordinator/MC_owned_coordinator_late_poison",
            Some("OneLogPerEpoch"),
            || run(|m| m.poison_first = false),
        ),
        case(
            "owned_coordinator/MC_owned_coordinator_stale_answer",
            Some("AckHeld"),
            || run(|m| m.match_call = false),
        ),
        case(
            "owned_coordinator/MC_owned_coordinator_early_refusal",
            Some("RefusedHeldNowhere"),
            || run(|m| m.join_round = false),
        ),
        case(
            "owned_coordinator/MC_owned_coordinator_fence_once",
            Some("AckHeld"),
            || run(|m| m.fence_again = false),
        ),
        case(
            "owned_coordinator/MC_owned_coordinator_late_refused",
            Some("RefusedHeldNowhere"),
            || run(|m| m.late_unknown = false),
        ),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Why: each config's verdict, and the states it reaches to it: a change to an action, a
    /// bound or a rule changes the count even where no invariant notices.
    #[test]
    fn the_design_holds_and_each_rule_is_needed() {
        let states = [3_418_136, 17_204, 810_519, 17_006, 22_303, 24_483];
        for (c, n) in cases().into_iter().zip(states) {
            let r = (c.run)();
            assert_eq!((r.violated, r.distinct), (c.expect, n), "{}", c.name);
        }
    }

    /// Why: with every rule on, the model reaches what its invariants are about, so that
    /// they hold is not because it never gets there: an append acknowledged, one refused (by
    /// its event), one decided with a call that failed, a lost request that still lands, and
    /// a node fenced by a rival's claim.
    #[test]
    fn the_design_reaches_each_outcome() {
        use std::collections::{HashSet, VecDeque};
        type Goal = (&'static str, fn(&State) -> bool);
        let goals: [Goal; 5] = [
            ("acked", |s| s.acked.iter().any(|a| a.0 != 0)),
            ("refused", |s| {
                s.refused
                    .iter()
                    .enumerate()
                    .any(|(k, r)| r.0 != 0 && r.1 == k as u8 + 1)
            }),
            ("failed", |s| {
                s.owner.op.is_some_and(|o| o.answers.contains(&FAILED))
            }),
            ("ghost lands", |s| s.msgs.iter().any(|m| m.live && m.ghost)),
            ("fenced", |s| {
                s.owner.op.is_some_and(|o| o.answers.contains(&FENCED))
            }),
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
