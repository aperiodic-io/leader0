//! How soon a cell has a leader again (docs/proposals/cell.md; the engine is `crates/cell`,
//! `Core::lost`, `Core::watch`, `Core::forget`). That no two leaders are of one term, and that
//! none loses what was acknowledged, holds whenever anybody asks for votes: `CellOrder` has it
//! (`cell_log.rs`), where any node may ask at any time and a voter goes by its log and its vote
//! alone. Here is the time: rounds of one tick a node, in any order, and every message is there
//! before the round ends (a tick is longer than a message and a sync take).
//!
//! Three nodes, node 0 leads. It dies and its links end, each noticed at any moment of the
//! round; or it hangs, and its links stay; or one link breaks for a moment; or whoever leads
//! stops for a few rounds now and then, as for want of a processor; or for so long that it is as good
//! as dead, and returns; or waits for its disk to sync,
//! for a few rounds or for good. Raft's own timer, which is later than
//! all of this and random, is left out: with it a cell that this leaves without a leader has one
//! in the end.
//!
//! `Bounded`: a dead or hung leader is replaced within `within` rounds, and no cell that runs is
//! without one for longer. `KeepsLeader`: a leader
//! that a majority hears stays. `Settles`: a cell whose leaders are slow changes them `changes`
//! times at most, and then waits for them. `OneLeader`: a term has one.
//!
//! - `link_end`: a follower whose link to its leader ended takes it for dead at once.
//! - `patience`: and a leader it has not heard for so long (off: Raft's timer alone).
//! - `lift`: a node that takes its leader for dead votes for another at once (off: only when
//!   Raft's lease ran out).
//! - `first`: of the nodes left, the lowest asks (off: all at once, and each votes for itself).
//! - `newer_asks`: and one with a newer log than who asks it, which cannot vote for that one, asks
//!   in its place.
//! - `again`: one that asked and was not heard asks again at its next tick: the other may
//!   have heard of the death a moment after the question.
//! - `stands_again`: and a candidate that has no majority after a while asks anew, the lowest or
//!   not: the leader was slow, and its word took the vote away.
//! - `pre_vote`: it asks whether it would be voted for before it raises the term.
//! - `one_vote`: it votes for one node a term (Raft's own rule).
//! - `lease`: a node that hears its leader answers nobody who asks for its vote.
//! - `grows`: a node that hears again of one it took for dead waits twice as long the next time,
//!   up to more than Raft's timer does (`cap`).
//! - `outlasts`: but not if it was silent for longer than anyone ever waits: that would have cost it
//!   its place whatever the patience, and all it would do is to make the next death a long one.
//! - `forgets`: and waits less again as time goes by without such a mistake (`CALM`): so many
//!   rounds less between two spells of a slow leader, or none. That time is one step here, of a
//!   cell that has a leader and nothing on its way.
//! - `tells`: a leader that finds that it leads no more tells all of them at its next tick
//!   (`Core::news`). Else who did not take its place hears of it by its next word, up to a tenth
//!   of a second later, and does not know whether it was away for as long. (Off: it never hears.)
//! - `at_disk`: a leader that waits for its disk says each tick that it leads (`Node::still`: another
//!   thread of it does, so a process that hangs says nothing). A sync of 65 ms, as any load meets
//!   now and then, is no death.
//!   (The log syncs beside its loop, which says so itself meanwhile: this is of what the loop waits for.)
//! - `says`: but only for so long: a disk that does not come back holds the cell up as a dead
//!   leader does. (So the loop too waits for a write of the log that takes as long: `Node::round`)
//! - `window`: a node has only so much with the leader that it has not seen applied (`Core::give`).
//!   What it says to the leader waits behind that, and a leader that hears no majority for `LEASE`
//!   leads no more. (Off: each new leader is sent all that waits, hears nobody, and is the next to go.)

use crate::checker::{Case, CheckResult, Model, check_safety};
use std::collections::BTreeSet;

const NODES: usize = 3;
/// Rounds of silence before a leader is taken for dead, at first (the engine's `PATIENCE`, 4),
/// and Raft's lease (`ELECTION_TICKS`, 15).
const PATIENCE: u8 = 3;
const LEASE: u8 = 8;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
enum Role {
    #[default]
    Follower,
    Asks,
    Candidate,
    Leader,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct Node {
    role: Role,
    term: u8,
    /// Whom it voted for in `term`, and who leads, from 1.
    vote: u8,
    leader: u8,
    /// Ticks since it heard its leader, or since it last did something about having none.
    quiet: u8,
    /// Whom it took for dead, till another leads, from 1.
    orphan: u8,
    /// Whom it took for dead, till it hears of it, from 1.
    doubts: u8,
    /// Its own ticks since it heard that one.
    silent: u8,
    patience: u8,
    ticked: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
enum What {
    Beat,
    /// A beat's answer.
    Heard,
    /// An older term's leader is told of a newer term.
    Stale,
    PreVote,
    PreOk,
    Vote,
    VoteOk,
    /// It is there, and leads no more.
    Said,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
struct Msg {
    from: u8,
    to: u8,
    what: What,
    term: u8,
}

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
struct State {
    nodes: [Node; NODES],
    net: BTreeSet<Msg>,
    /// Rounds each node stands still yet; `u8::MAX`: for good.
    stops: [u8; NODES],
    /// Rounds that whoever stands still says yet that it leads (rule `says`).
    says: u8,
    /// Nodes that have yet to hear that their link to node 0 ended, by bit.
    ends: u8,
    faults: u8,
    /// Of them, those that time has gone by since (rule `forgets`).
    calmed: u8,
    /// Rounds that no node leads, of those that run.
    without: u8,
    /// Leaders since the first.
    led: u8,
    /// Rounds till what each node says to its leader is there, behind what it gave it to write.
    behind: [u8; NODES],
    /// The leader's ticks since it heard one of the others, which makes a majority.
    unheard: u8,
    broke: Option<&'static str>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Fault {
    Dies,
    Hangs,
    /// Node 1's link to the leader breaks, and is made again.
    Blip,
    /// Whoever leads stands still for so many rounds.
    Slow(u8),
    /// And for so many that it is dead till it returns.
    Returns(u8),
    /// It waits so long for its disk.
    Disk(u8),
}

struct Failover {
    fault: Fault,
    faults: u8,
    /// How new each node's log is.
    logs: [u8; NODES],
    within: u8,
    changes: u8,
    link_end: bool,
    patience: bool,
    lift: bool,
    first: bool,
    newer_asks: bool,
    again: bool,
    stands_again: bool,
    pre_vote: bool,
    one_vote: bool,
    lease: bool,
    grows: bool,
    /// The longest silence that makes patient.
    outlasts: u8,
    /// By how much a node's patience falls between two faults.
    forgets: u8,
    tells: bool,
    /// Rounds that a leader says that it leads as it waits for its disk (0: it does not).
    says: u8,
    /// Rounds that what clients wait for takes to its leader (0: there is no such load), and at
    /// most so many of them at once.
    load: u8,
    window: u8,
    /// How long a node waits at first, and at most.
    waits: u8,
    cap: u8,
}

const DIES: Failover = Failover {
    fault: Fault::Dies,
    faults: 1,
    logs: [1; NODES],
    within: 1,
    changes: u8::MAX,
    link_end: true,
    patience: true,
    lift: true,
    first: true,
    newer_asks: true,
    again: true,
    stands_again: true,
    pre_vote: true,
    one_vote: true,
    lease: true,
    grows: true,
    outlasts: 2 * LEASE,
    forgets: 0,
    tells: true,
    says: LEASE,
    load: 0,
    window: 2,
    waits: PATIENCE,
    cap: 2 * LEASE,
};
/// (what node 2 has and node 1 lacks keeps node 1 from leading)
const DIES_UNEVEN: Failover = Failover {
    logs: [1, 0, 1],
    ..DIES
};
const HANGS: Failover = Failover {
    fault: Fault::Hangs,
    within: PATIENCE + 1,
    ..DIES
};
const BLIP: Failover = Failover {
    fault: Fault::Blip,
    faults: 2,
    ..DIES
};
const SLOW: Failover = Failover {
    fault: Fault::Slow(PATIENCE + 1),
    faults: 4,
    within: LEASE,
    changes: 3,
    ..DIES
};
/// (as long as Raft's own timer waits, and each node was wrong once before)
const SLOW_LONG: Failover = Failover {
    fault: Fault::Slow(LEASE + 1),
    faults: 3,
    changes: 2,
    waits: 2 * PATIENCE,
    ..SLOW
};
/// (and each was wrong so often that the next mistake takes it to the most it waits)
const SLOW_LONG_FORGETS: Failover = Failover {
    waits: LEASE,
    ..SLOW_LONG
};
/// (the others count up to a round less than it stands still)
const RETURNS: Failover = Failover {
    fault: Fault::Returns(2 * LEASE + 2),
    faults: 3,
    within: PATIENCE + 1,
    ..DIES
};

const DISK: Failover = Failover {
    fault: Fault::Disk(LEASE),
    faults: 2,
    changes: 0,
    ..DIES
};
const DISK_DIES: Failover = Failover {
    fault: Fault::Disk(u8::MAX),
    within: LEASE + PATIENCE + 1,
    ..DIES
};

/// (clients have more in flight than goes to a leader before it wants to hear a majority)
const LOAD: Failover = Failover {
    faults: 1,
    changes: 1,
    load: LEASE + 2,
    ..SLOW
};

impl Failover {
    fn send(&self, s: &mut State, from: usize, what: What, term: u8) {
        for to in (0..NODES).filter(|&to| to != from) {
            self.tell(s, from, to, what, term);
        }
    }

    fn tell(&self, s: &mut State, from: usize, to: usize, what: What, term: u8) {
        if s.stops[to] != u8::MAX {
            let (from, to) = (from as u8, to as u8);
            s.net.insert(Msg {
                from,
                to,
                what,
                term,
            });
        }
    }

    /// `Core::ask`.
    fn ask(&self, s: &mut State, n: usize) {
        let me = &mut s.nodes[n];
        (me.leader, me.quiet) = (0, 0);
        if self.pre_vote {
            me.role = Role::Asks;
            let term = me.term + 1;
            return self.send(s, n, What::PreVote, term);
        }
        self.stand(s, n);
    }

    fn stand(&self, s: &mut State, n: usize) {
        let me = &mut s.nodes[n];
        me.term += 1;
        (me.role, me.vote, me.leader, me.quiet) = (Role::Candidate, n as u8 + 1, 0, 0);
        let term = me.term;
        self.send(s, n, What::Vote, term);
    }

    /// Whether `n` is the one to ask, of the nodes left.
    fn first(&self, n: usize, dead: u8) -> bool {
        !self.first || (0..n).all(|o| o as u8 + 1 == dead)
    }

    /// `Core::forget`: `n` takes its leader for dead.
    fn forget(&self, s: &mut State, n: usize) {
        let me = &mut s.nodes[n];
        let dead = me.leader;
        (me.orphan, me.doubts, me.silent, me.quiet) = (dead, dead, me.quiet, 0);
        if self.lift {
            me.leader = 0;
        }
        if self.first(n, dead) {
            self.ask(s, n);
        }
    }

    /// `Core::watch`.
    fn tick(&self, s: &mut State, n: usize) {
        s.nodes[n].ticked = true;
        let me = &mut s.nodes[n];
        if me.doubts != 0 {
            me.silent = (me.silent + 1)
                .min(self.outlasts.saturating_add(1))
                .min(3 * LEASE);
        }
        if me.role == Role::Leader {
            let term = me.term;
            if self.load > 0 {
                s.unheard += 1;
                if s.unheard >= LEASE {
                    // (Raft's `check_quorum`)
                    (me.role, me.leader, me.quiet) = (Role::Follower, 0, 0);
                    return self.send(s, n, What::Said, term);
                }
            }
            return self.send(s, n, What::Beat, term);
        }
        me.quiet += 1;
        let Node { quiet, orphan, .. } = *me;
        if me.leader != 0 && orphan == 0 {
            if self.patience && quiet >= me.patience {
                self.forget(s, n);
            }
        } else if orphan != 0 && (me.role == Role::Candidate || self.first(n, orphan)) {
            let due = match me.role {
                Role::Asks => self.again,
                // (its votes may be on their way)
                Role::Candidate => self.stands_again && quiet >= 2 * PATIENCE,
                _ => true,
            };
            if due {
                self.ask(s, n);
            }
        }
    }

    /// `me` hears of `node`: if it took it for dead, it was wrong.
    fn lives(&self, me: &mut Node, node: u8) {
        if me.doubts == node {
            me.doubts = 0;
            let silent = std::mem::take(&mut me.silent);
            if self.grows && silent <= self.outlasts {
                me.patience = (2 * me.patience).min(self.cap);
            }
        }
    }

    /// `Core::heard`, and Raft's `step`.
    fn deliver(&self, s: &mut State, m: Msg) {
        s.net.remove(&m);
        let (from, to) = (m.from as usize, m.to as usize);
        let me = &mut s.nodes[to];
        self.lives(me, m.from + 1);
        let led = me.role == Role::Leader;
        let newer = self.logs[from] >= self.logs[to];
        let leased = self.lease && me.leader != 0 && me.quiet < LEASE;
        match m.what {
            What::Beat if m.term < me.term => {
                let term = me.term;
                self.tell(s, to, from, What::Stale, term);
            }
            What::Beat => {
                if self.load > 0 {
                    if me.leader != m.from + 1 {
                        s.behind[to] = self.load.min(self.window); // `Core::give`
                    }
                    if s.behind[to] == 0 {
                        s.net.insert(Msg {
                            from: m.to,
                            to: m.from,
                            what: What::Heard,
                            term: m.term,
                        });
                    }
                }
                let vote = if m.term > me.term { 0 } else { me.vote };
                (me.role, me.term, me.vote) = (Role::Follower, m.term, vote);
                (me.leader, me.quiet, me.orphan) = (m.from + 1, 0, 0);
            }
            What::Heard if led && m.term == me.term => s.unheard = 0,
            What::Stale if m.term > me.term => {
                (me.role, me.term, me.vote, me.leader) = (Role::Follower, m.term, 0, 0);
            }
            What::PreVote if !leased && m.term > me.term && newer => {
                self.tell(s, to, from, What::PreOk, m.term);
            }
            What::PreVote if !newer && self.newer_asks => {
                if me.orphan != 0 && me.role != Role::Candidate {
                    self.ask(s, to);
                }
            }
            What::PreOk if me.role == Role::Asks && m.term == me.term + 1 => self.stand(s, to),
            What::Vote if !leased && m.term >= me.term => {
                if m.term > me.term {
                    (me.role, me.term, me.vote) = (Role::Follower, m.term, 0);
                    (me.leader, me.quiet) = (0, 0);
                }
                let free = me.vote == 0 || me.vote == m.from + 1 || !self.one_vote;
                if newer && me.leader == 0 && free {
                    (me.vote, me.quiet) = (m.from + 1, 0);
                    self.tell(s, to, from, What::VoteOk, m.term);
                }
            }
            What::VoteOk if me.role == Role::Candidate && m.term == me.term => {
                (me.role, me.leader, me.orphan) = (Role::Leader, to as u8 + 1, 0);
                self.send(s, to, What::Beat, m.term);
                s.led += 1;
                s.unheard = 0;
                let leads = |n: &&Node| n.role == Role::Leader && n.term == m.term;
                if s.nodes.iter().filter(leads).count() > 1 {
                    s.broke = Some("OneLeader");
                }
            }
            _ => (),
        }
        if self.tells && led && s.nodes[to].role != Role::Leader {
            let term = s.nodes[to].term;
            self.send(s, to, What::Said, term);
        }
    }

    /// `n` stands still, and has nothing to say this round.
    fn mute(s: &State, n: usize) -> bool {
        s.stops[n] > 0 && (s.says == 0 || s.nodes[n].ticked)
    }

    fn fault(&self, s: &State, out: &mut Vec<State>) {
        let mut ns = s.clone();
        ns.faults += 1;
        match self.fault {
            Fault::Dies | Fault::Hangs => {
                // (what it sent is on its way still)
                ns.stops[0] = u8::MAX;
                ns.net.retain(|m| m.to != 0);
                ns.ends = if self.fault == Fault::Dies { 0b110 } else { 0 };
            }
            Fault::Blip => {
                ns.net.retain(|m| m.from + m.to != 1);
                ns.ends = 0b010;
            }
            Fault::Slow(rounds) | Fault::Returns(rounds) | Fault::Disk(rounds) => {
                let leads = |n: usize| s.nodes[n].role == Role::Leader && s.stops[n] == 0;
                let Some(l) = (0..NODES).find(|&n| leads(n)) else {
                    return;
                };
                if s.stops.iter().any(|&n| n > 0) {
                    return;
                }
                ns.stops[l] = rounds;
                if matches!(self.fault, Fault::Disk(_)) {
                    ns.says = self.says;
                }
            }
        }
        out.push(ns);
    }

    /// Time goes by: `Core::watch` lowers each node's patience.
    fn calm(&self, s: &State) -> Option<State> {
        let l = s.nodes.iter().position(|n| n.role == Role::Leader)? as u8 + 1;
        // (and it was heard since the last spell: that time is no part of the leader's silence)
        let hears = |n: &Node| n.role == Role::Leader || n.quiet <= 1;
        let well = |n: &Node| n.leader == l && n.doubts == 0 && !n.ticked && hears(n);
        if self.forgets == 0
            || s.calmed == s.faults
            || !s.net.is_empty()
            || s.stops != [0; NODES]
            || !s.nodes.iter().all(well)
        {
            return None;
        }
        let mut ns = s.clone();
        ns.calmed = s.faults;
        for n in &mut ns.nodes {
            n.patience = n.patience.saturating_sub(self.forgets).max(self.waits);
        }
        Some(ns)
    }

    /// Every node that runs had its tick, and heard what it was sent.
    fn end(&self, s: &State) -> Option<State> {
        let runs = |n: usize| s.stops[n] == 0;
        let done = (0..NODES).all(|n| Self::mute(s, n) || runs(n) && s.nodes[n].ticked);
        if !done || s.ends != 0 || s.net.iter().any(|m| runs(m.to as usize)) {
            return None;
        }
        let mut ns = s.clone();
        for n in 0..NODES {
            let me = &mut ns.nodes[n];
            me.ticked = false;
            ns.behind[n] = ns.behind[n].saturating_sub(1);
            if ns.stops[n] != u8::MAX {
                ns.stops[n] = ns.stops[n].saturating_sub(1);
            }
        }
        // (while one is slow, the wait for it is no fault of this)
        let slow = matches!(self.fault, Fault::Slow(_)) && s.stops == [0; NODES];
        let dead = s.stops[0] == u8::MAX || slow || matches!(self.fault, Fault::Returns(_));
        let leads = (0..NODES).any(|n| runs(n) && s.nodes[n].role == Role::Leader);
        ns.without = match dead && !leads {
            true => s.without.saturating_add(1),
            false => 0,
        };
        Some(ns)
    }
}

impl Model for Failover {
    type State = State;

    fn init(&self) -> Vec<State> {
        let mut nodes = [Node {
            term: 1,
            vote: 1,
            leader: 1,
            patience: self.waits,
            ..Node::default()
        }; NODES];
        nodes[0].role = Role::Leader;
        vec![State {
            nodes,
            net: BTreeSet::new(),
            stops: [0; NODES],
            says: 0,
            ends: 0,
            faults: 0,
            calmed: 0,
            without: 0,
            led: 0,
            behind: [self.load.min(self.window); NODES],
            unheard: 0,
            broke: None,
        }]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        // (far enough: what is to happen did, or never does)
        if s.without > self.within || s.nodes.iter().any(|n| n.term > 6) {
            return;
        }
        for &m in s.net.iter().filter(|m| s.stops[m.to as usize] == 0) {
            let mut ns = s.clone();
            self.deliver(&mut ns, m);
            out.push(ns);
        }
        for n in (0..NODES).filter(|&n| s.stops[n] > 0 && !Self::mute(s, n)) {
            let mut ns = s.clone();
            (ns.says, ns.nodes[n].ticked) = (s.says - 1, true);
            self.send(&mut ns, n, What::Beat, s.nodes[n].term);
            out.push(ns);
        }
        for n in (0..NODES).filter(|&n| s.stops[n] == 0) {
            if !s.nodes[n].ticked {
                let mut ns = s.clone();
                self.tick(&mut ns, n);
                out.push(ns);
            }
            if s.ends >> n & 1 == 1 {
                let mut ns = s.clone();
                ns.ends &= !(1 << n);
                // (nothing of the node at its other end comes after a link's end)
                ns.net.retain(|m| m.from != 0 || m.to != n as u8);
                if self.link_end && s.nodes[n].leader == 1 {
                    self.forget(&mut ns, n);
                }
                out.push(ns);
            }
        }
        if s.faults < self.faults {
            self.fault(s, out);
        }
        out.extend(self.end(s));
        out.extend(self.calm(s));
    }

    fn check_inv(&self, s: &State, _: bool) -> Result<(), &'static str> {
        if let Some(broke) = s.broke {
            return Err(broke);
        }
        if s.without > self.within {
            return Err("Bounded");
        }
        if self.fault == Fault::Blip && s.nodes[0].role != Role::Leader {
            return Err("KeepsLeader");
        }
        if s.led > self.changes {
            return Err("Settles");
        }
        Ok(())
    }
}

macro_rules! cases {
    ($($name:literal, $expect:expr, $nightly:literal, $model:expr;)*) => {
        vec![$(Case {
            name: concat!("failover/", $name),
            spec: "CellFailover",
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
        "MC_dies", None, false, DIES;
        "MC_dies_uneven", None, false, DIES_UNEVEN;
        "MC_hangs", None, false, HANGS;
        "MC_hangs_uneven", None, false, Failover { logs: [1, 0, 1], ..HANGS };
        "MC_blip", None, false, BLIP;
        "MC_slow", None, false, SLOW;
        "MC_slow_uneven", None, false, Failover { logs: [1, 0, 1], faults: 2, ..SLOW };
        "MC_slow_long", None, false, SLOW_LONG;
        "MC_returns", None, false, RETURNS;
        "MC_returns_uneven", None, false, Failover { logs: [1, 0, 1], faults: 2, ..RETURNS };
        "MC_disk", None, false, DISK;
        "MC_disk_dies", None, false, DISK_DIES;
        "MC_load", None, false, LOAD;
        "MC_load_uneven", None, false, Failover { logs: [1, 0, 1], ..LOAD };
        "MC_load_unbounded", Some("Settles"), false, Failover { window: u8::MAX, ..LOAD };
        "Nightly_slow", None, true, Failover { faults: 5, ..SLOW };
        "MC_dies_unnoticed", Some("Bounded"), false, Failover { link_end: false, ..DIES };
        "MC_hangs_unnoticed", Some("Bounded"), false, Failover { patience: false, ..HANGS };
        "MC_dies_leased", Some("Bounded"), false, Failover { lift: false, ..DIES };
        "MC_dies_all_ask", Some("Bounded"), false, Failover { first: false, ..DIES };
        "MC_dies_older_asks", Some("Bounded"), false, Failover { newer_asks: false, ..DIES_UNEVEN };
        "MC_dies_ask_once", Some("Bounded"), false, Failover { again: false, ..DIES };
        "MC_slow_stands_once", Some("Bounded"), false, Failover { stands_again: false, ..SLOW };
        "MC_blip_no_pre_vote", Some("KeepsLeader"), false, Failover { pre_vote: false, ..BLIP };
        // (both that are left ask at once, and have the time to)
        "MC_dies_votes_twice", Some("OneLeader"), false, Failover { one_vote: false, first: false, within: LEASE, ..DIES };
        "MC_blip_no_lease", Some("KeepsLeader"), false, Failover { lease: false, ..BLIP };
        "MC_slow_long_short_cap", Some("Settles"), false, Failover { cap: LEASE, ..SLOW_LONG };
        "MC_disk_silent", Some("Settles"), false, Failover { says: 0, ..DISK };
        "MC_disk_dies_says_on", Some("Bounded"), false, Failover { says: u8::MAX, ..DISK_DIES };
        "MC_slow_untold", Some("Settles"), false, Failover { tells: false, ..SLOW };
        "MC_slow_no_patience", Some("Settles"), false, Failover { grows: false, ..SLOW };
        "MC_returns_grows", Some("Bounded"), false, Failover { outlasts: u8::MAX, ..RETURNS };
        "MC_slow_long_outlasts", Some("Settles"), false, Failover { outlasts: LEASE, ..SLOW_LONG };
        // (forgetting faster is the same harm as a low `cap`, for spells that much closer together)
        "MC_slow_long_forgets", None, false, Failover { forgets: 2, ..SLOW_LONG_FORGETS };
        "MC_slow_long_forgets_fast", Some("Settles"), false, Failover { forgets: 3, ..SLOW_LONG_FORGETS };
    }
}
