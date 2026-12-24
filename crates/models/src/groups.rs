//! Placement groups: nodes laid out in groups, a stream on nodes of one group, and what may then
//! wait for a group alone and not for every node. Modelled before the code, which will name the
//! functions given here as "(to build)".
//!
//! A list gives each node a group and each group a weight (`Member::group`, `Rules::groups`, to
//! build). A stream's group is chosen from the groups' ids and weights alone, never from who is in
//! them, so a node that comes or goes moves streams within its group only; its nodes are chosen in
//! the group as `placement::nodes_of` chooses them in a cluster.
//!
//! - `GroupPlace`: what a layout must hold for a stream to survive a failure domain.
//! - `GroupMove`: a settle that waits for the nodes a node shares streams with, not for all.
//! - `GroupReplace`: the controller's One and Settle, per group.
//! - `LeaderProbe`: probes by the control plane's leader alone.

use crate::checker::{Case, FairModel, Model, check_liveness, check_safety};

fn has(set: u8, i: usize) -> bool {
    set & (1 << i) != 0
}

fn members(set: u8) -> impl Iterator<Item = usize> {
    (0..8).filter(move |&i| has(set, i))
}

// ---------------------------------------------------------------------------
// GroupPlace
// ---------------------------------------------------------------------------

const PLACE_NODES: usize = 6;
const PLACE_DOMAINS: u8 = 3;

/// Every layout of six nodes, in three failure domains, into two groups, and every choice of a
/// stream's two nodes a hash could make in its group; then a domain is lost.
///
/// Rules:
/// - `spans`: each group has nodes in as many domains as a stream has copies, else the list is
///   refused (`Members::new`, to build). Off: a stream of that group has fewer copies than its
///   class says (`Placed`).
/// - `per_domain`: a stream's nodes in its group are one per domain (`placement::nodes_of`).
///   Off: a domain takes every copy (`DomainLossKeeps`).
struct GroupPlace {
    spans: bool,
    per_domain: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct PlaceState {
    /// The nodes in group 1 (the others are in group 0), and each node's domain.
    group1: u8,
    domain: [u8; PLACE_NODES],
    /// The nodes an acknowledged batch is on (0: none yet), and the domain lost.
    on: u8,
    lost: Option<u8>,
}

impl PlaceState {
    fn domains(&self, nodes: u8) -> u32 {
        (members(nodes).fold(0u8, |m, n| m | 1 << self.domain[n])).count_ones()
    }
}

/// The copies of a stream in every model here.
const COPIES: u32 = 2;

impl Model for GroupPlace {
    type State = PlaceState;

    fn init(&self) -> Vec<PlaceState> {
        let all = (1u8 << PLACE_NODES) - 1;
        let mut out = vec![];
        for group1 in 1..all {
            for code in 0..(PLACE_DOMAINS as usize).pow(PLACE_NODES as u32) {
                let domain = std::array::from_fn(|n| (code / 3usize.pow(n as u32) % 3) as u8);
                let s = PlaceState {
                    group1,
                    domain,
                    on: 0,
                    lost: None,
                };
                let spans = |g: u8| s.domains(g) >= COPIES;
                if !self.spans || spans(group1) && spans(all & !group1) {
                    out.push(s);
                }
            }
        }
        out
    }

    fn next(&self, s: &PlaceState, out: &mut Vec<PlaceState>) {
        let all = (1u8 << PLACE_NODES) - 1;
        if s.on == 0 {
            // Place: any nodes of a group the weights could make the heaviest
            for g in [s.group1, all & !s.group1] {
                let most = match self.per_domain {
                    true => s.domains(g),
                    false => g.count_ones(),
                }
                .min(COPIES);
                for on in (1..=all).filter(|&on| on & g == on && on.count_ones() == most) {
                    if !self.per_domain || s.domains(on) == most {
                        out.push(PlaceState { on, ..*s });
                    }
                }
            }
        } else if s.lost.is_none() {
            // Lose: a domain, and every disk in it
            out.extend((0..PLACE_DOMAINS).map(|d| PlaceState {
                lost: Some(d),
                ..*s
            }));
        }
    }

    fn check_inv(&self, s: &PlaceState, _has_next: bool) -> Result<(), &'static str> {
        if s.on != 0 && s.on.count_ones() < COPIES {
            return Err("Placed");
        }
        if let Some(d) = s.lost
            && members(s.on).all(|n| s.domain[n] == d)
        {
            return Err("DomainLossKeeps");
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// GroupMove
// ---------------------------------------------------------------------------

const MOVE_NODES: usize = 5;
const LISTS: usize = 4;
/// `List::group` of a node the list leaves out.
const OUT: u8 = u8::MAX;

/// A list as a node reads it: each node's group, each group's weight, and the stream's nodes by
/// it. The stream's nodes are one group's, and the group changes only as the weights let it
/// (`GroupMove::sound`).
#[derive(Clone, Copy)]
struct List {
    group: [u8; MOVE_NODES],
    weight: [u8; 3],
    /// The other rules (copies, owned classes, the scheme), as a number: equal or not.
    rules: u8,
    stream: u8,
}

impl List {
    fn nodes(&self) -> u8 {
        (0..MOVE_NODES).fold(0, |m, n| m | ((self.group[n] != OUT) as u8) << n)
    }

    fn of_group(&self, g: u8) -> u8 {
        (0..MOVE_NODES).fold(0, |m, n| m | ((self.group[n] == g) as u8) << n)
    }
}

/// Whether a stream may go from group `a` to group `b` between two lists: only if `b` weighs more
/// than it did, or `a` less (weighted rendezvous: a group's score rises only with its weight).
fn flows(from: &List, to: &List, a: usize, b: usize) -> bool {
    to.weight[b] > from.weight[b] || to.weight[a] < from.weight[a]
}

/// One stream and one batch while the list of nodes changes, each node learning of it in its own
/// time, as `Placement` (crates/models/src/mesh_b.rs) has it; here a node settles without asking
/// every node.
///
/// `Store(n)` is a client's, a peer's or repair's batch taken durably (`Node::takes`);
/// `Acknowledge(n)` counts the stream's nodes by the list and by each list since it settled
/// (`Node::joint`); `Release(n)` is `Node::hand_off_stream` with every vouch in one step
/// (`Placement` has them one by one); `Settle(n)` is `Node::peers_go_by`, the follow after it and
/// `Node::record_handed_off`; `Look(n)` is `Node::look`.
///
/// `Give` is `leader0-node place`, which gives no list while more than one node has not settled
/// under the newest (`cli::unsettled`), or, with `controller`, the control plane's leader, whose
/// gate is another (`GroupReplace`), and is not checked with a settle by group.
///
/// Invariants: `EndCoversAcked` (a reader that goes by the list of any node that is up, and is
/// told "nothing more" by as many of the stream's nodes as make it caught up, has every
/// acknowledged batch), `AckedDurable` (an acknowledged batch is on as many disks as a stream
/// has copies), `LooksAgain` (while every node is up, one that started can look), and `SettlesApart`
/// (with node `apart`, which shares no stream with the others, down or
/// behind for good, the others settle once they are up).
///
/// Rules, a switch each:
/// - `scoped`: a settle waits for the nodes in its scope (`placement::shares`, to build). Off, as
///   built: for every node (`SettlesApart`).
/// - `since_too`: the scope is by each list since the node settled too, not the newest alone
///   (`EndCoversAcked`).
/// - `linked`: and holds the nodes of every group a stream may have gone to or come from as the
///   weights changed (`EndCoversAcked`).
/// - `rules_all`: a list that changes the other rules, a class's copies say, has every node in
///   scope: a node of no changed stream still tells a reader the old rules (`EndCoversAcked`).
/// - `gate`: `Give` waits. Off (`place --force`): a node that comes to a group from another knows
///   nothing of the lists the group has not settled under, and its settle by its own lists does
///   not wait for the nodes on them (`EndCoversAcked`).
/// - `look_group`: a node that starts hears a node of its own group before it answers. Off, as
///   built: the whole list's nodes, by `look_half`. With that off too, one of another group may be
///   on the old list still, as nothing waited for it (`EndCoversAcked`).
/// - `look_alone`: a node the list has in no group, or alone in its own, hears the whole list's
///   nodes. Off: it never looks (`LooksAgain`).
/// - `look_half` (`Node::look`, `heard_half`): a node that hears the whole list's nodes, as every
///   node does while `look_group` is not built, hears more than half of them, itself counted if it
///   is one. Off: one of them. Two nodes that lists left out while they were down then start by each
///   other's word alone, on lists the others have settled past (`EndCoversAcked`).
/// - `look_taken`: they are more than half of the list it goes by once it took the newest it
///   heard. Off: of the one it went by before, which may be shorter (`EndCoversAcked`).
struct GroupMove {
    lists: [List; LISTS],
    latest: u8,
    apart: Option<usize>,
    scoped: bool,
    since_too: bool,
    linked: bool,
    rules_all: bool,
    gate: bool,
    /// A `Give` that takes a node out is the controller's (`node::replacement`), one node a list: every other of
    /// the newest list goes by it, and has settled or waits only for that one.
    controller: bool,
    look_group: bool,
    look_alone: bool,
    look_half: bool,
    look_taken: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct MoveState {
    /// The newest list given, the list each node goes by, and the lists it went by since it
    /// settled (`Node::since`: a bit per list).
    given: u8,
    ver: [u8; MOVE_NODES],
    since: [u8; MOVE_NODES],
    /// The nodes that hold the batch, those an accepting node heard say so, and whether it is
    /// acknowledged.
    has: u8,
    conf: u8,
    acked: bool,
    up: u8,
    looked: u8,
}

impl GroupMove {
    /// The model's own lists are ones the placement could give.
    fn sound(&self) -> bool {
        let group = |l: &List| l.group[l.stream.trailing_zeros() as usize] as usize;
        self.lists[..=self.latest as usize].iter().all(|l| {
            let one = members(l.stream).all(|n| l.group[n] as usize == group(l));
            let moves = self.lists[..=self.latest as usize]
                .iter()
                .all(|k| group(k) == group(l) || flows(k, l, group(k), group(l)));
            one && moves && l.stream.count_ones() >= COPIES
        })
    }

    fn nodes(&self) -> u8 {
        self.lists.iter().fold(0, |m, l| m | l.nodes())
    }

    fn list(&self, v: u8) -> &List {
        &self.lists[v as usize]
    }

    fn mine(&self, s: &MoveState, n: usize) -> bool {
        has(self.list(s.ver[n]).stream, n)
    }

    /// The lists node `n` went by since it settled, and the one it goes by.
    fn by(&self, s: &MoveState, n: usize) -> impl Iterator<Item = &List> {
        members(s.since[n] | 1 << s.ver[n]).map(|v| &self.lists[v])
    }

    /// The nodes node `n` may share a stream with by the lists it goes by and went by
    /// (`placement::shares`, to build).
    fn scope(&self, s: &MoveState, n: usize) -> u8 {
        let by: Vec<&List> = match self.since_too {
            true => self.by(s, n).collect(),
            false => vec![self.list(s.ver[n])],
        };
        let every = by.iter().fold(0, |m, l| m | l.nodes());
        if !self.scoped || self.rules_all && by.iter().any(|l| l.rules != by[0].rules) {
            return every;
        }
        let groups = by.iter().fold(0u8, |m, l| match l.group[n] {
            OUT => m,
            g => m | 1 << g,
        });
        let mut near = groups;
        if self.linked {
            for (k, l) in by.iter().flat_map(|k| by.iter().map(move |l| (k, l))) {
                for (a, b) in (0..3).flat_map(|a| (0..3).map(move |b| (a, b))) {
                    // (and from `b` to `a`: the two lists come in either order)
                    if a != b && flows(k, l, a, b) {
                        near |= (has(groups, a) as u8) << b;
                    }
                }
            }
        }
        by.iter()
            .flat_map(|l| members(near).map(|g| l.of_group(g as u8)))
            .fold(0, |m, g| m | g)
    }

    fn settles(&self, s: &MoveState, n: usize) -> bool {
        self.settles_but(s, n, 0)
    }

    /// Whether node `n` settles, or would if it did not wait for the nodes `x`.
    fn settles_but(&self, s: &MoveState, n: usize, x: u8) -> bool {
        let list = self.list(s.ver[n]);
        let scope = self.scope(s, n);
        let go_by = members(scope & !x).all(|m| match has(s.up, m) {
            // (the very list, not a newer one: the follow after `peers_go_by` takes a peer's newer
            // list, `Node::repair_peer`, and `record_handed_off` then settles nothing)
            true => s.ver[m] == s.ver[n],
            // (one the list leaves out that is down is settled without: `silent_of`)
            false => list.group[m] == OUT,
        });
        // (fault bound: a list that takes out every node with a copy of an acknowledged batch,
        // each of them down, loses it whatever the rules)
        let lost = s.acked && s.has & (s.up | list.nodes()) == 0;
        let held = s.has & s.up & scope;
        let done = match self.mine(s, n) {
            true => held == 0 || has(s.has, n), // followed
            false => !has(s.has, n),            // handed off
        };
        has(s.looked, n) && s.since[n] != 0 && go_by && done && !lost
    }

    fn acks(&self, s: &MoveState, n: usize) -> bool {
        has(s.up & s.looked & s.conf, n)
            && self.mine(s, n)
            && (self.by(s, n)).all(|l| (s.conf & l.stream).count_ones() >= COPIES)
    }

    /// What `n`'s "nothing more" says: whether it has the batch; None if it says nothing (down,
    /// not looked yet, not one of the stream's nodes, or new to the stream: `Node::unsettled`).
    fn answer(&self, s: &MoveState, n: usize) -> Option<bool> {
        let tells = has(s.up & s.looked, n) && self.by(s, n).all(|l| has(l.stream, n));
        tells.then_some(has(s.has, n))
    }

    /// The node counts every list up to the one it goes to among those since it settled.
    fn learn(&self, s: &mut MoveState, n: usize, v: u8) {
        if v > s.ver[n] {
            s.since[n] |= (1 << v) - (1 << s.ver[n]);
            s.ver[n] = v;
        }
    }

    /// Whether `place` gives the next list: every node of the newest but one has settled under it.
    /// (A node an earlier list left out is not asked: it is on no `--cluster` any more.)
    fn gives(&self, s: &MoveState) -> bool {
        let shorter = |v: u8| self.list(v).nodes() & !self.list(v + 1).nodes() != 0;
        if self.controller && s.given < self.latest && shorter(s.given) {
            let (now, next) = (self.list(s.given).nodes(), self.list(s.given + 1).nodes());
            let (x, left) = (now & !next, now & next);
            // (fault bounds: the node gone is down, and does not hold the last copy that is up)
            let last = s.acked && s.has & s.up & left == 0;
            let ready = |n| {
                let settled = s.since[n] == 0 || self.settles_but(s, n, x);
                has(s.up, n) && s.ver[n] == s.given && settled
            };
            return x.count_ones() == 1 && x & s.up == 0 && !last && members(left).all(ready);
        }
        let settled = |n: &usize| has(s.up, *n) && s.ver[*n] == s.given && s.since[*n] == 0;
        let asked = self.list(s.given).nodes();
        let waits = members(asked).filter(|n| !settled(n)).count();
        s.given < self.latest && (!self.gate || waits <= 1)
    }

    /// The lists node `n` may start by: each is one it hears, from a node of its group that looked,
    /// or, with those that have not, from more than half of its group; or, where it goes by the
    /// whole list, from more than half of that (`look_half`). None: it cannot look yet.
    fn looks(&self, s: &MoveState, n: usize) -> Vec<u8> {
        let list = self.list(s.ver[n]);
        let me = 1u8 << n;
        let heard = |of: u8| {
            members(of & s.up & !me)
                .map(|p| s.ver[p])
                .collect::<Vec<_>>()
        };
        // (whichever of them it hears, `v` the newest list any of those goes by)
        let by = |v: u8| {
            members(s.up)
                .filter(|&p| s.ver[p] <= v)
                .fold(0, |m, p| m | 1 << p)
        };
        let enough = |v: u8| {
            let of = self
                .list(if self.look_taken { v } else { s.ver[n] })
                .nodes();
            v >= s.ver[n] && 2 * (by(v) & of).count_ones() > of.count_ones()
        };
        let any = || match self.look_half {
            true => (members(s.up).map(|p| s.ver[p]).filter(|&v| enough(v))).collect(),
            false => heard(list.nodes()),
        };
        let group = list.of_group(list.group[n]);
        match list.group[n] == OUT || group == me {
            _ if !self.look_group => any(),
            true if self.look_alone => any(),
            true => vec![],
            false => {
                let mut from = heard(group & s.looked);
                if 2 * (group & s.up).count_ones() > group.count_ones() {
                    from.extend(heard(group).into_iter().max());
                }
                from
            }
        }
    }

    /// `SettlesApart`: from `s`, with `apart` down and the others up, their own steps settle
    /// every one of them under the newest list.
    fn settles_apart(&self, s: &MoveState, apart: usize) -> bool {
        let rest = self.nodes() & !(1 << apart);
        let mut s = *s;
        s.up = rest;
        s.looked |= rest;
        for n in members(rest) {
            let given = s.given;
            self.learn(&mut s, n, given);
        }
        // (repair brings the batch to the stream's nodes from any that is up)
        let its = self.list(s.given).stream;
        if s.has & rest != 0 {
            s.has |= its;
        }
        for n in members(rest & !its) {
            s.has &= !(1 << n);
        }
        members(rest).all(|n| s.since[n] == 0 || self.settles(&s, n))
    }
}

impl Model for GroupMove {
    type State = MoveState;

    fn init(&self) -> Vec<MoveState> {
        assert!(self.sound());
        // (a node of no list is not in the cluster)
        let all = self.nodes();
        vec![MoveState {
            given: 0,
            ver: [0; MOVE_NODES],
            since: [0; MOVE_NODES],
            has: 0,
            conf: 0,
            acked: false,
            up: all,
            looked: all,
        }]
    }

    fn next(&self, s: &MoveState, out: &mut Vec<MoveState>) {
        // Give: the operator's next list (`place`)
        if self.gives(s) {
            out.push(MoveState {
                given: s.given + 1,
                ..*s
            });
        }
        for n in members(self.nodes()) {
            let bit = 1u8 << n;
            if !has(s.up, n) {
                // Restart
                out.push(MoveState {
                    up: s.up | bit,
                    ..*s
                });
                continue;
            }
            // Crash
            out.push(MoveState {
                up: s.up & !bit,
                looked: s.looked & !bit,
                ..*s
            });
            // Store, and again for a batch it holds
            if s.conf & bit == 0 && self.by(s, n).any(|l| has(l.stream, n)) {
                out.push(MoveState {
                    has: s.has | bit,
                    conf: s.conf | bit,
                    ..*s
                });
            }
            if !s.acked && self.acks(s, n) {
                out.push(MoveState { acked: true, ..*s });
            }
            // Learn: from the operator's command, or a peer
            for v in s.ver[n] + 1..=s.given {
                let mut ns = *s;
                self.learn(&mut ns, n, v);
                out.push(ns);
            }
            // Look: one peer's list, of those it knows
            if s.looked & bit == 0 {
                for v in self.looks(s, n) {
                    let mut ns = *s;
                    self.learn(&mut ns, n, v);
                    ns.looked |= bit;
                    out.push(ns);
                }
            }
            // Release
            let its = self.list(s.ver[n]).stream;
            if has(s.has, n)
                && !has(its, n)
                && members(its).all(|m| has(s.up & s.has, m) && self.mine(s, m))
            {
                out.push(MoveState {
                    has: s.has & !bit,
                    ..*s
                });
            }
            // Settle
            if self.settles(s, n) {
                let mut ns = *s;
                ns.since[n] = 0;
                out.push(ns);
            }
        }
    }

    fn check_inv(&self, s: &MoveState, _has_next: bool) -> Result<(), &'static str> {
        if s.acked && s.has.count_ones() < COPIES {
            return Err("AckedDurable");
        }
        if s.acked {
            for p in members(s.up).map(|n| self.list(s.ver[n]).stream) {
                // (any `need` of them that answer make the reader caught up)
                let need = p.count_ones() - COPIES + 1;
                let lacks = members(p).filter(|&n| self.answer(s, n) == Some(false));
                if lacks.count() as u32 >= need {
                    return Err("EndCoversAcked");
                }
            }
        }
        let stuck = |n: usize| !has(s.looked, n) && self.looks(s, n).is_empty();
        if s.up == self.nodes() && members(s.up).any(stuck) {
            return Err("LooksAgain");
        }
        match self.apart {
            Some(a) if !self.settles_apart(s, a) => Err("SettlesApart"),
            _ => Ok(()),
        }
    }
}

// ---------------------------------------------------------------------------
// GroupReplace
// ---------------------------------------------------------------------------

const R_NODES: usize = 6;
const R_LISTS: usize = 4;

/// The controller of `Replace` (crates/models/src/mesh_b.rs) over two groups, each with a stream
/// on its two lowest-numbered nodes in the list and a batch of it: which nodes a replacement asks
/// about. Any node may decide, from what it hears, and commits a list later through the control
/// plane's log (`Command::Replace`); `deciders` may have decided at one time.
///
/// Invariants: `AckedKept` (an acknowledged batch is on a disk that is not lost), `FloorKept`
/// (each group keeps as many nodes as a stream has copies), `OneOfGroup` (no node sees two nodes
/// of its own group leave in one step, so no stream of it loses two), `NoReAdd` (no list has a node
/// back that the one before left out), and `Heals` (`<>[]Calm`: every group back to calm with no operator).
///
/// Faults: a node dies with its disk while its own group is calm, whatever the other group is at;
/// a node is cut off from the deciders.
///
/// Rules, a switch each (`replacement`, `settles`, to be made per group):
/// - `one`: exactly one node of the group is gone (`OneOfGroup`).
/// - `one_cluster`, as built: exactly one node of the cluster is. Two groups with a dead node
///   each then wait for each other for good (`Heals`).
/// - `settle`: every other node of the group answered, goes by the leader's list and has settled
///   under it, or waits only for the node gone (`OneOfGroup`).
/// - `floor`: the nodes left in the group are as many as a stream has copies. Off: the nodes
///   left in the cluster are (`FloorKept`).
/// - `waits`: a node that waits only for the one gone counts as settled. Off: a node that dies
///   before the others settled is never replaced, as they never settle (`Heals`).
/// - `commit`: the log refuses a list made from one older than its last. Off: the second of two
///   deciders has the node back that the first took out (`NoReAdd`).
struct GroupReplace {
    /// The nodes of each group.
    groups: [u8; 2],
    max_die: u8,
    max_cut: u8,
    /// Fault bound: a node dies only while its group has one more than a stream's copies (a
    /// second death in a group of three is one `floor` rightly leaves to an operator).
    spare: bool,
    one: bool,
    one_cluster: bool,
    settle: bool,
    floor: bool,
    waits: bool,
    commit: bool,
    /// Fault bound: the decisions that may be on their way to the log at one time.
    deciders: usize,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct ReplaceState {
    /// The nodes of each list the log took, and the newest.
    lists: [u8; R_LISTS],
    newest: u8,
    ver: [u8; R_NODES],
    since: [u8; R_NODES],
    /// The nodes that hold their group's batch, and the groups whose batch is acknowledged.
    has: u8,
    acked: u8,
    up: u8,
    cut: u8,
    died: u8,
    cuts: u8,
    /// Decisions not committed yet, sorted: the list each was made from and the nodes it takes
    /// out.
    want: [Option<(u8, u8)>; 2],
    skipped: bool,
    readded: bool,
}

impl GroupReplace {
    fn all(&self) -> u8 {
        self.groups[0] | self.groups[1]
    }

    fn mates(&self, n: usize) -> u8 {
        self.groups[usize::from(!has(self.groups[0], n))]
    }

    fn list(&self, s: &ReplaceState, n: usize) -> u8 {
        s.lists[s.ver[n] as usize]
    }

    /// The nodes of a group's stream by `list`.
    fn stream(list: u8, group: u8) -> u8 {
        (members(list & group).take(COPIES as usize)).fold(0, |m, n| m | 1 << n)
    }

    fn mine(&self, s: &ReplaceState, n: usize) -> bool {
        has(Self::stream(self.list(s, n), self.mates(n)), n)
    }

    /// Node `n` settles, but for the nodes `x`: it followed the nodes of its group by each list
    /// since it settled, each going by its list, and holds only what is its own.
    fn settles(&self, s: &ReplaceState, n: usize, x: u8) -> bool {
        let list = self.list(s, n);
        let by = members(s.since[n]).fold(list, |m, v| m | s.lists[v]);
        let others = by & self.mates(n) & !(1 << n) & !x;
        // (one the list leaves out that is down is settled without)
        let go_by =
            members(others).all(|m| (has(s.up, m) && s.ver[m] == s.ver[n]) || !has(s.up | list, m));
        go_by
            && match self.mine(s, n) {
                true => has(s.has, n) || s.has & s.up & others == 0,
                // (given up. One that waits for `x` alone to give up its copy is no case: a list
                // only takes nodes out, so a node it still has gains streams and loses none)
                false => !has(s.has, n),
            }
    }

    fn calm(&self, s: &ReplaceState, g: usize) -> bool {
        let of = s.lists[s.newest as usize] & self.groups[g];
        let its = Self::stream(of, self.groups[g]);
        of & !s.up == 0
            && s.cut & self.groups[g] == 0
            && (s.want.iter().flatten()).all(|(_, x)| x & self.groups[g] == 0)
            && members(of).all(|n| s.since[n] == 0 && self.list(s, n) & self.groups[g] == of)
            && (!has(s.acked, g) || s.has & its == its)
    }

    /// Whether a leader that goes by the newest list `l` takes the nodes `x` out of it.
    fn takes_out(&self, s: &ReplaceState, l: usize, x: u8) -> bool {
        let list = self.list(s, l);
        let group = self.mates(x.trailing_zeros() as usize);
        let gone = list & (!s.up | s.cut);
        let left = list & !x;
        let one = !self.one || gone & group == x && x.count_ones() == 1;
        let one_cluster = !self.one_cluster || gone == x;
        let settle = !self.settle
            || members(left & group).all(|m| {
                has(s.up & !s.cut, m)
                    && s.ver[m] == s.ver[l]
                    && (s.since[m] == 0 || self.waits && self.settles(s, m, x))
            });
        let floor = match self.floor {
            true => (left & group).count_ones() >= COPIES,
            false => left.count_ones() >= COPIES,
        };
        x & !group == 0 && one && one_cluster && settle && floor
    }

    /// The steps, each with the bit of its weakly fair action (0: a client's or a fault's).
    fn steps(&self, s: &ReplaceState, mut push: impl FnMut(ReplaceState, u64)) {
        // Publish
        for i in 0..s.want.len() {
            let Some((from, x)) = s.want[i] else { continue };
            let mut ns = *s;
            ns.want[i] = None;
            ns.want.sort();
            let takes = from == s.newest || !self.commit;
            if takes && (s.newest as usize) < R_LISTS - 1 {
                let last = s.lists[s.newest as usize];
                ns.newest += 1;
                ns.lists[ns.newest as usize] = s.lists[from as usize] & !x;
                ns.readded |= ns.lists[ns.newest as usize] & !last != 0;
            }
            push(ns, 1);
        }
        for n in members(self.all()) {
            let bit = 1u8 << n;
            let fair = |a: usize| 1u64 << (2 + 6 * n + a);
            let g = usize::from(!has(self.groups[0], n));
            if has(s.cut, n) {
                push(
                    ReplaceState {
                        cut: s.cut & !bit,
                        ..*s
                    },
                    fair(0),
                );
            }
            if !has(s.up, n) {
                continue;
            }
            // Store and Acknowledge: a client's
            if self.mine(s, n) && !has(s.acked, g) {
                let its = Self::stream(self.list(s, n), self.groups[g]);
                if !has(s.has, n) {
                    push(
                        ReplaceState {
                            has: s.has | bit,
                            ..*s
                        },
                        0,
                    );
                } else if s.has & its == its {
                    push(
                        ReplaceState {
                            acked: s.acked | 1 << g,
                            ..*s
                        },
                        0,
                    );
                }
            }
            // Fetch: repair
            if self.mine(s, n) && !has(s.has, n) && s.has & s.up & self.groups[g] != 0 {
                push(
                    ReplaceState {
                        has: s.has | bit,
                        ..*s
                    },
                    fair(1),
                );
            }
            // Release
            let its = Self::stream(self.list(s, n), self.groups[g]);
            if has(s.has, n)
                && !has(its, n)
                && members(its).all(|m| has(s.up & s.has, m) && self.mine(s, m))
            {
                push(
                    ReplaceState {
                        has: s.has & !bit,
                        ..*s
                    },
                    fair(2),
                );
            }
            // Settle
            if s.since[n] != 0 && self.settles(s, n, 0) {
                let mut ns = *s;
                ns.since[n] = 0;
                push(ns, fair(3));
            }
            // Learn
            for v in s.ver[n] + 1..=s.newest {
                let mut ns = *s;
                let gone = self.list(s, n) & !s.lists[v as usize] & self.groups[g];
                ns.skipped |= has(s.lists[v as usize], n) && gone.count_ones() > 1;
                ns.since[n] |= 1 << s.ver[n];
                ns.ver[n] = v;
                push(ns, fair(4));
            }
            // Look: the decider hears the others, and is itself of the list it goes by
            if s.want.iter().flatten().count() < self.deciders
                && !has(s.cut, n)
                && has(self.list(s, n), n)
                && s.ver[n] == s.newest
                && (s.newest as usize) < R_LISTS - 1
            {
                let gone = self.list(s, n) & (!s.up | s.cut) & !bit;
                for x in (1..=gone).filter(|x| x & !gone == 0 && self.takes_out(s, n, *x)) {
                    // (sorted: the first is a free one)
                    let mut ns = *s;
                    ns.want[0] = Some((s.ver[n], x));
                    ns.want.sort();
                    push(ns, 2);
                }
            }
            // Die, Cut
            let nodes = s.lists[s.newest as usize] & self.groups[g];
            if s.died < self.max_die
                && self.calm(s, g)
                && (!self.spare || nodes.count_ones() > COPIES)
            {
                push(
                    ReplaceState {
                        up: s.up & !bit,
                        has: s.has & !bit,
                        died: s.died + 1,
                        ..*s
                    },
                    0,
                );
            }
            if s.cuts < self.max_cut && !has(s.cut, n) {
                push(
                    ReplaceState {
                        cut: s.cut | bit,
                        cuts: s.cuts + 1,
                        ..*s
                    },
                    0,
                );
            }
        }
    }
}

impl Model for GroupReplace {
    type State = ReplaceState;

    fn init(&self) -> Vec<ReplaceState> {
        let mut lists = [0; R_LISTS];
        lists[0] = self.all();
        vec![ReplaceState {
            lists,
            newest: 0,
            ver: [0; R_NODES],
            since: [0; R_NODES],
            has: 0,
            acked: 0,
            up: self.all(),
            cut: 0,
            died: 0,
            cuts: 0,
            want: [None; 2],
            skipped: false,
            readded: false,
        }]
    }

    fn next(&self, s: &ReplaceState, out: &mut Vec<ReplaceState>) {
        self.steps(s, |ns, _| out.push(ns));
    }

    fn check_inv(&self, s: &ReplaceState, _has_next: bool) -> Result<(), &'static str> {
        for (g, &group) in self.groups.iter().enumerate() {
            if has(s.acked, g) && s.has & group == 0 {
                return Err("AckedKept");
            }
            if (s.lists[s.newest as usize] & group).count_ones() < COPIES {
                return Err("FloorKept");
            }
        }
        match (s.skipped, s.readded) {
            (true, _) => Err("OneOfGroup"),
            (_, true) => Err("NoReAdd"),
            _ => Ok(()),
        }
    }
}

impl FairModel for GroupReplace {
    fn property_name(&self) -> &'static str {
        "Heals"
    }

    fn num_fair_actions(&self) -> usize {
        2 + 6 * R_NODES
    }

    fn next_fair(&self, s: &ReplaceState, out: &mut Vec<(ReplaceState, u64)>) {
        self.steps(s, |ns, fair| out.push((ns, fair)));
    }

    fn goal(&self, s: &ReplaceState) -> bool {
        self.calm(s, 0) && self.calm(s, 1)
    }
}

// ---------------------------------------------------------------------------
// LeaderProbe
// ---------------------------------------------------------------------------

/// Probes a peer misses in a row before it is gone (`MISSES`), and the grace, in ticks.
const PROBES: u8 = 2;
const GRACE: u8 = 4;

/// Two nodes that lead in turn, and a peer that answers or not at each tick (`Node::probe`).
///
/// Invariant `NotEarly`: a leader takes the peer for gone (`replacement`'s `gone`: `PROBES`
/// missed in a row, and its last answer older than the grace) only if it was silent that long.
///
/// Rules:
/// - `every`, as built: every node probes, so each has heard the peer lately when it leads. Off:
///   the leader alone probes, O(n) probes a pass in the cluster and not O(n^2).
/// - `fresh`: a node that starts to lead forgets what it heard when it led before, and counts
///   from there. Off, with `every` off: the peer answered the other leader all along, and is gone
///   after `PROBES` missed ones, whatever the grace (`NotEarly`).
struct LeaderProbe {
    every: bool,
    fresh: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct ProbeState {
    leads: usize,
    /// Ticks since the peer last answered anything, as an onlooker sees it.
    silent: u8,
    /// Each node's: probes missed in a row, ticks since the last answer it heard.
    missed: [u8; 2],
    age: [u8; 2],
}

impl Model for LeaderProbe {
    type State = ProbeState;

    fn init(&self) -> Vec<ProbeState> {
        vec![ProbeState {
            leads: 0,
            silent: 0,
            missed: [0; 2],
            age: [0; 2],
        }]
    }

    fn next(&self, s: &ProbeState, out: &mut Vec<ProbeState>) {
        for answers in [true, false] {
            // Tick: the probers ask
            let mut ns = *s;
            let more = |t: u8| (t + 1).min(GRACE + 1);
            ns.silent = if answers { 0 } else { more(s.silent) };
            for n in 0..2 {
                ns.age[n] = more(s.age[n]);
                if self.every || n == s.leads {
                    match answers {
                        true => (ns.missed[n], ns.age[n]) = (0, 0),
                        false => ns.missed[n] = (s.missed[n] + 1).min(PROBES),
                    }
                }
            }
            out.push(ns);
        }
        // Lead: the other node is elected
        let mut ns = *s;
        ns.leads = 1 - s.leads;
        if self.fresh {
            (ns.missed[ns.leads], ns.age[ns.leads]) = (0, 0);
        }
        out.push(ns);
    }

    fn check_inv(&self, s: &ProbeState, _has_next: bool) -> Result<(), &'static str> {
        let gone = s.missed[s.leads] >= PROBES && s.age[s.leads] > GRACE;
        match gone && s.silent <= GRACE {
            true => Err("NotEarly"),
            false => Ok(()),
        }
    }
}

const THREES: [u8; 2] = [0b000111, 0b111000];
const FOUR_TWO: [u8; 2] = [0b001111, 0b110000];

fn replaces(groups: [u8; 2], max_die: u8, max_cut: u8) -> GroupReplace {
    GroupReplace {
        groups,
        max_die,
        max_cut,
        spare: false,
        one: true,
        one_cluster: false,
        settle: true,
        floor: true,
        waits: true,
        commit: true,
        deciders: 1,
    }
}

/// A death in each group, at one time or in turn.
fn heals() -> GroupReplace {
    GroupReplace {
        spare: true,
        ..replaces(THREES, 2, 0)
    }
}

const fn list(group: [u8; MOVE_NODES], weight: [u8; 3], rules: u8, stream: u8) -> List {
    List {
        group,
        weight,
        rules,
        stream,
    }
}

/// Nodes a, b, c in group 0 and e in group 2; the list leaves a out, and its streams stay in the
/// group: {a, b} becomes {b, c}.
const WITHIN: [List; 3] = [
    list([0, 0, 0, OUT, 2], [3, 0, 1], 0, 0b00011),
    list([OUT, 0, 0, OUT, 2], [3, 0, 1], 0, 0b00110),
    list([OUT, 0, 0, OUT, 2], [3, 0, 1], 0, 0b00110),
];

/// A group added: {a, b} of group 0 becomes {c, d} of group 1; e is in group 2, whose weight
/// stays and which the new group takes streams from too.
const ADDED: [List; 3] = [
    list([0, 0, OUT, OUT, 2], [2, 0, 1], 0, 0b00011),
    list([0, 0, 1, 1, 2], [2, 2, 1], 0, 0b01100),
    list([0, 0, 1, 1, 2], [2, 2, 1], 0, 0b01100),
];

/// Group 1's weight raised, then put back: the stream goes to it and comes back.
const BACK: [List; 3] = [
    list([0, 0, 1, 1, OUT], [2, 1, 0], 0, 0b00011),
    list([0, 0, 1, 1, OUT], [2, 2, 0], 0, 0b01100),
    list([0, 0, 1, 1, OUT], [2, 1, 0], 0, 0b00011),
];

/// The stream's class raised from two copies to three: {a, b} becomes {a, b, c}.
const RAISED: [List; 3] = [
    list([0, 0, 0, OUT, 2], [3, 0, 1], 0, 0b00011),
    list([0, 0, 0, OUT, 2], [3, 0, 1], 1, 0b00111),
    list([0, 0, 0, OUT, 2], [3, 0, 1], 1, 0b00111),
];

/// Nodes a, b, c in group 0: list 1 leaves a out, and list 2 has it back.
const READD: [List; 3] = [
    list([0, 0, 0, OUT, OUT], [3, 0, 0], 0, 0b00011),
    list([OUT, 0, 0, OUT, OUT], [3, 0, 0], 0, 0b00110),
    list([0, 0, 0, OUT, OUT], [3, 0, 0], 0, 0b00011),
];

/// Group 0 is a, d and e, and b is group 1: list 1 leaves a out, and list 2 has b in group 0.
const REGROUP: [List; 3] = [
    list([0, 1, OUT, 0, 0], [3, 1, 0], 0, 0b01001),
    list([OUT, 1, OUT, 0, 0], [3, 1, 0], 0, 0b11000),
    list([OUT, 0, OUT, 0, 0], [3, 0, 0], 0, 0b01010),
];

/// Two of a group of four left out at once: {a, b} becomes {c, d}.
const HALVED: [List; 3] = [
    list([0, 0, 0, 0, OUT], [4, 0, 0], 0, 0b00011),
    list([OUT, OUT, 0, 0, OUT], [4, 0, 0], 0, 0b01100),
    list([OUT, OUT, 0, 0, OUT], [4, 0, 0], 0, 0b01100),
];

/// One group, a cluster whose lists have none: list 1 leaves d out and list 2 leaves b out, and the
/// stream goes from {a, b} to {a, c}.
const DROPPED: [List; 3] = [
    list([0, 0, 0, 0, OUT], [4, 0, 0], 0, 0b00011),
    list([0, 0, 0, OUT, OUT], [4, 0, 0], 0, 0b00011),
    list([0, OUT, 0, OUT, OUT], [4, 0, 0], 0, 0b00101),
];

/// The same with a node added first: a, b and c, then d, then a is taken out, then b.
const GROWN: [List; LISTS] = [
    list([0, 0, 0, OUT, OUT], [4, 0, 0], 0, 0b00011),
    list([0, 0, 0, 0, OUT], [4, 0, 0], 0, 0b00011),
    list([OUT, 0, 0, 0, OUT], [4, 0, 0], 0, 0b00110),
    list([OUT, OUT, 0, 0, OUT], [4, 0, 0], 0, 0b01100),
];

/// As a node settles and looks today, by every node of its lists, with groups or none, while the
/// controller takes out one node after another.
fn plain<const N: usize>(lists: [List; N], latest: u8) -> GroupMove {
    GroupMove {
        scoped: false,
        controller: true,
        look_group: false,
        ..moves(lists, latest, None)
    }
}

fn moves<const N: usize>(lists: [List; N], latest: u8, apart: Option<usize>) -> GroupMove {
    GroupMove {
        lists: std::array::from_fn(|v| lists[v.min(N - 1)]),
        latest,
        apart,
        scoped: true,
        since_too: true,
        linked: true,
        rules_all: true,
        gate: true,
        controller: false,
        look_group: true,
        look_alone: true,
        look_half: true,
        look_taken: true,
    }
}

pub fn cases() -> Vec<Case> {
    let case = |name, spec, expect, run| Case {
        name,
        spec,
        source_file: file!(),
        expect,
        nightly: false,
        run,
    };
    let place = |name, expect, run| case(name, "GroupPlace", expect, run);
    let rep = |name, expect, run| case(name, "GroupReplace", expect, run);
    let probe = |name, expect, run| case(name, "LeaderProbe", expect, run);
    let mv = |name, expect, run| case(name, "GroupMove", expect, run);
    vec![
        place("groups/MC_group_place", None, || {
            check_safety(&GroupPlace {
                spans: true,
                per_domain: true,
            })
        }),
        place("groups/MC_group_place_narrow", Some("Placed"), || {
            check_safety(&GroupPlace {
                spans: false,
                per_domain: true,
            })
        }),
        place(
            "groups/MC_group_place_one_domain",
            Some("DomainLossKeeps"),
            || {
                check_safety(&GroupPlace {
                    spans: true,
                    per_domain: false,
                })
            },
        ),
        mv("groups/MC_group_move_within", None, || {
            check_safety(&moves(WITHIN, 1, Some(4)))
        }),
        mv("groups/MC_group_move_added", None, || {
            check_safety(&moves(ADDED, 1, None))
        }),
        mv("groups/MC_group_move_back", None, || {
            check_safety(&moves(BACK, 2, None))
        }),
        mv("groups/MC_group_move_raised", None, || {
            check_safety(&moves(RAISED, 1, None))
        }),
        mv(
            "groups/MC_group_move_all_wait",
            Some("SettlesApart"),
            || {
                check_safety(&GroupMove {
                    scoped: false,
                    ..moves(WITHIN, 1, Some(4))
                })
            },
        ),
        mv(
            "groups/MC_group_move_newest_scope",
            Some("EndCoversAcked"),
            || {
                check_safety(&GroupMove {
                    since_too: false,
                    ..moves(WITHIN, 1, None)
                })
            },
        ),
        mv(
            "groups/MC_group_move_unlinked",
            Some("EndCoversAcked"),
            || {
                check_safety(&GroupMove {
                    linked: false,
                    ..moves(ADDED, 1, None)
                })
            },
        ),
        mv(
            "groups/MC_group_move_raised_scoped",
            Some("EndCoversAcked"),
            || {
                check_safety(&GroupMove {
                    rules_all: false,
                    ..moves(RAISED, 1, None)
                })
            },
        ),
        mv("groups/MC_group_move_readd", None, || {
            check_safety(&moves(READD, 2, None))
        }),
        mv("groups/MC_group_move_regroup", None, || {
            check_safety(&moves(REGROUP, 2, None))
        }),
        mv("groups/MC_group_move_halved", None, || {
            check_safety(&moves(HALVED, 1, None))
        }),
        mv(
            "groups/MC_group_move_forced",
            Some("EndCoversAcked"),
            || {
                check_safety(&GroupMove {
                    gate: false,
                    ..moves(REGROUP, 2, None)
                })
            },
        ),
        mv(
            "groups/MC_group_move_look_alone",
            Some("LooksAgain"),
            || {
                check_safety(&GroupMove {
                    look_alone: false,
                    ..moves(WITHIN, 1, None)
                })
            },
        ),
        mv("groups/MC_move_look", None, || {
            check_safety(&plain(DROPPED, 2))
        }),
        mv("groups/MC_move_look_one", Some("EndCoversAcked"), || {
            check_safety(&GroupMove {
                look_half: false,
                ..plain(DROPPED, 2)
            })
        }),
        mv("groups/MC_move_look_grown", None, || {
            check_safety(&plain(GROWN, 3))
        }),
        mv("groups/MC_move_look_before", Some("EndCoversAcked"), || {
            check_safety(&GroupMove {
                look_taken: false,
                ..plain(GROWN, 3)
            })
        }),
        mv(
            "groups/MC_group_move_look_any",
            Some("EndCoversAcked"),
            || {
                check_safety(&GroupMove {
                    look_group: false,
                    look_half: false,
                    ..moves(WITHIN, 1, None)
                })
            },
        ),
        rep("groups/MC_group_replace", None, || {
            check_safety(&replaces(THREES, 2, 1))
        }),
        rep("groups/MC_group_replace_twice", None, || {
            check_safety(&replaces(FOUR_TWO, 2, 1))
        }),
        rep("groups/MC_group_replace_heals", None, || {
            check_liveness(&heals())
        }),
        rep("groups/MC_group_replace_one_cluster", Some("Heals"), || {
            check_liveness(&GroupReplace {
                one_cluster: true,
                ..heals()
            })
        }),
        // (and that is the second group's doing: one death heals)
        rep("groups/MC_group_replace_one_cluster_once", None, || {
            check_liveness(&GroupReplace {
                one_cluster: true,
                max_die: 1,
                ..heals()
            })
        }),
        rep(
            "groups/MC_group_replace_waits_for_all",
            Some("Heals"),
            || {
                check_liveness(&GroupReplace {
                    waits: false,
                    ..heals()
                })
            },
        ),
        rep("groups/MC_group_replace_deciders", None, || {
            check_safety(&GroupReplace {
                deciders: 2,
                ..replaces(THREES, 2, 0)
            })
        }),
        rep(
            "groups/MC_group_replace_stale_commit",
            Some("NoReAdd"),
            || {
                check_safety(&GroupReplace {
                    deciders: 2,
                    commit: false,
                    ..replaces(THREES, 2, 0)
                })
            },
        ),
        rep("groups/MC_group_replace_noone", Some("OneOfGroup"), || {
            check_safety(&GroupReplace {
                one: false,
                settle: false,
                ..replaces(FOUR_TWO, 1, 1)
            })
        }),
        rep(
            "groups/MC_group_replace_nosettle",
            Some("OneOfGroup"),
            || {
                check_safety(&GroupReplace {
                    settle: false,
                    ..replaces(FOUR_TWO, 1, 1)
                })
            },
        ),
        rep(
            "groups/MC_group_replace_floor_cluster",
            Some("FloorKept"),
            || {
                check_safety(&GroupReplace {
                    floor: false,
                    ..replaces(FOUR_TWO, 1, 0)
                })
            },
        ),
        probe("groups/MC_leader_probe", None, || {
            check_safety(&LeaderProbe {
                every: false,
                fresh: true,
            })
        }),
        probe("groups/MC_leader_probe_every", None, || {
            check_safety(&LeaderProbe {
                every: true,
                fresh: false,
            })
        }),
        probe("groups/MC_leader_probe_stale", Some("NotEarly"), || {
            check_safety(&LeaderProbe {
                every: false,
                fresh: false,
            })
        }),
        Case {
            nightly: true,
            ..rep("groups/Nightly_group_replace", None, || {
                check_safety(&replaces(THREES, 2, 2))
            })
        },
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    fn gives(names: &[(&str, usize)]) {
        for &(name, states) in names {
            let c = cases().into_iter().find(|c| c.name == name).unwrap();
            let r = (c.run)();
            assert_eq!(r.violated, c.expect, "{name}");
            if c.expect.is_none() {
                assert_eq!(r.distinct, states, "{name}");
            }
        }
    }

    /// Why: the `pr` run checks that each config gives its outcome; here a change to a rule of
    /// the model that turns one green or red, or reaches other states than spec/README says,
    /// fails a test too, which is what mutation testing runs.
    #[test]
    fn the_move_configs_give_their_outcomes() {
        gives(&[
            ("groups/MC_group_move_within", 36_531),
            ("groups/MC_group_move_added", 257_823),
            ("groups/MC_group_move_back", 248_103),
            ("groups/MC_group_move_raised", 24_219),
            ("groups/MC_group_move_all_wait", 0),
            ("groups/MC_group_move_newest_scope", 0),
            ("groups/MC_group_move_unlinked", 0),
            ("groups/MC_group_move_raised_scoped", 0),
            ("groups/MC_group_move_readd", 26_577),
            ("groups/MC_group_move_regroup", 406_161),
            ("groups/MC_group_move_halved", 53_856),
            ("groups/MC_group_move_forced", 0),
            ("groups/MC_group_move_look_alone", 0),
            ("groups/MC_group_move_look_any", 0),
            ("groups/MC_move_look", 346_743),
            ("groups/MC_move_look_one", 0),
            ("groups/MC_move_look_grown", 3_391_695),
            ("groups/MC_move_look_before", 0),
        ]);
    }

    /// Why: as above, of a layout, the controller and its probes (the two larger configs are the
    /// `pr` run's alone).
    #[test]
    fn the_place_replace_and_probe_configs_give_their_outcomes() {
        gives(&[
            ("groups/MC_group_place", 522_360),
            ("groups/MC_group_place_narrow", 0),
            ("groups/MC_group_place_one_domain", 0),
            ("groups/MC_group_replace_heals", 256_460),
            ("groups/MC_group_replace_one_cluster", 0),
            ("groups/MC_group_replace_one_cluster_once", 15_695),
            ("groups/MC_group_replace_waits_for_all", 0),
            ("groups/MC_group_replace_deciders", 868_157),
            ("groups/MC_group_replace_stale_commit", 0),
            ("groups/MC_group_replace_noone", 0),
            ("groups/MC_group_replace_nosettle", 0),
            ("groups/MC_group_replace_floor_cluster", 0),
            ("groups/MC_leader_probe", 186),
            ("groups/MC_leader_probe_every", 12),
            ("groups/MC_leader_probe_stale", 0),
        ]);
    }

    /// A state of `m` in which every node is up, looked and settled under the list `ver`.
    fn at(m: &GroupMove, ver: u8) -> MoveState {
        MoveState {
            given: ver,
            ver: [ver; MOVE_NODES],
            ..m.init()[0]
        }
    }

    /// Why: a node that starts hears more than half of its group, or one that looked. The lists
    /// checked have no group of two, where "more than half" is both: one of the two back alone
    /// would take its own word, the case `look_group` is for.
    #[test]
    fn a_node_that_starts_hears_its_group_not_itself() {
        let two = list([0, 0, 1, 1, 2], [2, 2, 1], 0, 0b00011);
        let m = moves([two; LISTS], 0, None);
        let mut s = at(&m, 0);
        (s.up, s.looked) = (0b11101, 0b11100);
        assert!(m.looks(&s, 0).is_empty(), "its groupmate is down");
        s.up |= 0b00010;
        assert_eq!(m.looks(&s, 0), [0], "both of two, neither has looked");
        // a group of five, none of which has looked: three are more than half, two are not
        let five = moves(
            [list([0; MOVE_NODES], [5, 0, 0], 0, 0b00011); LISTS],
            0,
            None,
        );
        let mut s5 = at(&five, 0);
        (s5.up, s5.looked) = (0b00111, 0);
        assert_eq!(five.looks(&s5, 0), [0]);
        s5.up = 0b00011;
        assert!(five.looks(&s5, 0).is_empty());
        // alone in its group: more than half of the list, and never itself alone
        s.up = 0b10001;
        assert!(m.looks(&s, 4).is_empty(), "it hears one of four others");
        s.up = 0b10011;
        assert_eq!(m.looks(&s, 4), [0; 3]);
    }

    /// Why: a node settles while the batch's nodes, another group's and on its list, are all down:
    /// they come back with it. The model must take that step, or it would not see what a scope
    /// too small loses there. Only a batch whose every node is down and off the list is lost.
    #[test]
    fn a_node_settles_while_another_group_s_holders_are_down() {
        let m = moves(WITHIN, 1, None);
        let mut s = at(&m, 1);
        s.since[4] = 1;
        (s.up, s.looked) = (0b10000, 0b10000);
        (s.acked, s.has) = (true, 0b00110);
        assert!(m.settles(&s, 4), "both are on its list");
        s.looked = 0;
        assert!(!m.settles(&s, 4), "it started and has heard no one");
        s.looked = s.up;
        s.has = 0b00001;
        assert!(!m.settles(&s, 4), "the list leaves it out");
    }

    /// Why: `LooksAgain` is of a node that has not looked and hears none it may start by. One
    /// that looked needs no one, the last of its group among them.
    #[test]
    fn only_a_node_that_has_not_looked_can_be_stuck() {
        let mut m = moves(WITHIN, 1, None);
        m.look_alone = false;
        let mut s = at(&m, 0);
        assert_eq!(m.check_inv(&s, true), Ok(()));
        s.looked &= 0b01111;
        assert_eq!(m.check_inv(&s, true), Err("LooksAgain"));
    }

    /// Why: `SettlesApart` is of the nodes that are up while one is down. It must see one of them
    /// that cannot settle, whatever the one that is down could do, and a batch that none of them
    /// holds is not one repair brings back.
    #[test]
    fn settling_apart_is_of_the_nodes_that_are_up() {
        // (the last of the group's three nodes leaves it)
        let mut lists = WITHIN;
        lists[0].stream = 0b00110;
        (lists[1].group, lists[1].stream) = ([0, 0, OUT, OUT, 2], 0b00011);
        let m = moves(lists, 1, Some(4));
        let mut s = at(&m, 1);
        s.ver = [0, 0, 0, 0, 1];
        assert!(m.settles_apart(&s, 4));
        // the batch was acknowledged and no node holds it: no node that has to settle may
        s.acked = true;
        assert!(!m.settles_apart(&s, 4));
        // a node that holds the batch and is not the stream's gives it up, and settles
        for n in 0..3 {
            s.has = 1 << n;
            assert!(m.settles_apart(&s, 4), "node {n} holds it");
        }
    }

    /// Why: the configs the `pr` run finds sound with a cut-off are too big for a test, and those
    /// here that have one expect a violation, which a rule broken elsewhere still gives. These
    /// reach every step a cut-off opens (heal, a removed node that is up and gives its copy up, a
    /// second node gone) in states few enough to count.
    #[test]
    fn a_cut_off_and_a_death_reach_the_states_they_did() {
        const THREE_TWO: [u8; 2] = [0b00111, 0b11000];
        for (groups, die, cut, states) in [
            (FOUR_TWO, 0, 1, 53_880),
            (THREE_TWO, 1, 1, 56_411),
            (THREE_TWO, 0, 2, 123_695),
        ] {
            let r = check_safety(&replaces(groups, die, cut));
            assert_eq!((r.violated, r.distinct), (None, states), "{groups:?}");
        }
    }

    /// A state of `m` before anything happened.
    fn start(m: &GroupReplace) -> ReplaceState {
        m.init()[0]
    }

    /// Why: a leader takes one node of a group out, and only once the nodes left are up and
    /// settled, or wait for that one alone. The configs of a test's size have too few nodes gone
    /// at one time to tell these rules apart, and two of them cover for each other.
    #[test]
    fn a_leader_takes_one_node_out_once_the_others_settled() {
        let m = replaces(FOUR_TWO, 2, 1);
        let mut s = start(&m);
        assert!(!m.takes_out(&s, 0, 0b1000), "it is up");
        s.up &= !0b1000;
        assert!(m.takes_out(&s, 0, 0b1000));
        // node 1 has a list to settle under: it lacks the batch its stream's other node holds
        (s.newest, s.lists[1], s.ver) = (1, m.all(), [1; R_NODES]);
        (s.since[1], s.has) = (1, 0b0001);
        assert!(!m.takes_out(&s, 0, 0b1000), "node 1 has not followed");
        s.has = 0b0011;
        assert!(m.takes_out(&s, 0, 0b1000), "node 1 waits for node 3 alone");
        // two of the group gone, by a death and a cut-off: neither, nor both at once
        s.cut = 0b0100;
        for x in [0b1000, 0b0100, 0b1100] {
            assert!(!m.takes_out(&s, 0, x), "{x:04b}");
        }
        // (and without the rule of one, the node cut off has still not answered)
        let any = GroupReplace { one: false, ..m };
        assert!(!any.takes_out(&s, 0, 0b1000));
        assert!(any.takes_out(&s, 0, 0b1100));
    }

    /// Why: a node taken out while it was cut off gives its copy up once the stream's new nodes
    /// hold it. The state after is one it also reaches never having held any, so no count of
    /// states says that the step is there.
    #[test]
    fn a_node_taken_out_gives_its_copy_up() {
        let m = replaces(THREES, 0, 1);
        let mut s = start(&m);
        (s.newest, s.lists[1], s.ver) = (1, m.all() & !1, [1; R_NODES]);
        let gives = |s: &ReplaceState| {
            let mut out = vec![];
            m.next(s, &mut out);
            out.iter().any(|n| n.has == s.has & !1)
        };
        s.has = 0b011;
        assert!(!gives(&s), "node 2 lacks it");
        s.has = 0b111;
        assert!(gives(&s));
    }

    /// Why: `Heals` holds only as far as each node's each step is weakly fair by itself. Two that
    /// shared a bit would count as one, and a run that starves one of them would not be seen.
    #[test]
    fn each_node_s_each_step_is_fair_by_itself() {
        let m = replaces(THREES, 0, 1);
        let mut s = start(&m);
        // node 1 is cut off and holds the batch, which node 0 lacks
        (s.cut, s.has) = (0b10, 0b10);
        let mut out = vec![];
        m.next_fair(&s, &mut out);
        let fair: Vec<u64> = out.iter().map(|o| o.1).filter(|f| *f > 2).collect();
        assert_eq!(fair.len(), 2, "node 1's heal and node 0's fetch");
        assert_ne!(fair[0], fair[1]);
        // and with no copy on a node that is up there is nothing to fetch, however long it waits
        (s.cut, s.up) = (0, s.up & !0b10);
        out.clear();
        m.next_fair(&s, &mut out);
        assert!(out.iter().all(|o| o.1 == 0 || o.0.has == s.has));
    }

    /// Why: no config breaks these two alone, so a check that says nothing would not be noticed.
    #[test]
    fn a_lost_batch_and_a_group_cut_too_small_are_seen() {
        let m = replaces(THREES, 0, 0);
        let s = start(&m);
        assert_eq!(m.check_inv(&s, true), Ok(()));
        for g in 0..2 {
            let mut lost = s;
            (lost.acked, lost.has) = (1 << g, THREES[1 - g]);
            assert_eq!(m.check_inv(&lost, true), Err("AckedKept"));
            let mut small = s;
            small.lists[0] = THREES[1 - g] | 1 << THREES[g].trailing_zeros();
            assert_eq!(m.check_inv(&small, true), Err("FloorKept"));
        }
        // one node of a group is too few with the other a node short, which that one may be
        for list in [0b011001, 0b001110] {
            let mut small = s;
            small.lists[0] = list;
            assert_eq!(m.check_inv(&small, true), Err("FloorKept"), "{list:06b}");
        }
    }

    /// Why: a peer is gone after the probes it missed in a row and the grace, both: one of them
    /// alone, or a peer silent past the grace, takes no node out early.
    #[test]
    fn a_peer_taken_for_gone_within_the_grace_is_early() {
        let m = LeaderProbe {
            every: false,
            fresh: true,
        };
        let early = |missed, age, silent| {
            let mut s = m.init()[0];
            (s.missed[0], s.age[0], s.silent) = (missed, age, silent);
            m.check_inv(&s, true) == Err("NotEarly")
        };
        assert!(early(PROBES, GRACE + 1, GRACE));
        assert!(!early(PROBES - 1, GRACE + 1, GRACE));
        assert!(!early(PROBES, GRACE, GRACE));
        assert!(!early(PROBES, GRACE + 1, GRACE + 1));
    }

    /// Why: a stream moves between groups only as a weight lets it. A config whose lists move one
    /// otherwise would check a move no placement makes.
    #[test]
    fn a_stream_moves_between_groups_only_as_the_weights_let_it() {
        assert!(moves(ADDED, 1, None).sound());
        let mut same = ADDED;
        same[1].weight = same[0].weight;
        assert!(!moves(same, 1, None).sound());
    }
}
