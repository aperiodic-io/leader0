//! A node of a cell that starts on an older copy of its own disk: a volume's snapshot, or a copy of its
//! data directory, put back (`crates/cell`). It has the same Raft id, and has forgotten votes that it
//! cast and entries that it said it holds. Raft counts on both. A disk that takes the place of another
//! has an id of its own (`new_name` of `CellOrder`), and one that is put back in its old place has
//! forgotten nothing: that is `CellMembers`' `back`.
//!
//! Node 2's disk is copied at any time, and once the copy is put back. Any node may start again, and one
//! may be gone for good (`downs`). A message is read off its sender as it is, and what a node writes is
//! on its disk at once, but for a leader's own entries (`lazy`): those go to the others while its disk
//! has yet to have them. What else a crash takes is `CellOrder`'s.
//!
//! `OneOrder`: what a node takes as committed is what was acknowledged there. `OneLeader`: a term has one. `NoLostAck`: what was acknowledged is in the log of every later leader.
//! `ReadsAcked`: a leader that a majority still answers has applied all that was acknowledged: what a
//! barrier, and so a read lease, goes by. `EndsAcked`: a reader that two nodes told that they have all
//! there is, which asks no leader (`Core::may_end`), missed nothing acknowledged. `Serves`: of the nodes there are, some can be elected.
//!   - `hears`: a node that starts asks the others what they have. Till all of them said it, it neither
//!     votes, asks for votes nor counts as one that has an entry. (No copy tells by itself that it is old.)
//!   - `hears_all`: all of them (off: any one). Who gave the vote, or leads with the entry, may be the
//!     one that was not heard: no memory of the others' helps, if theirs is not asked.
//!   - `quiet`: till then it does not follow a leader either: one of an old term may ask first.
//!   - `takes_term`: it goes on in the newest term that they are in: nobody asked it for a vote in a newer.
//!   - `vote_spent`: and in that one it has voted, for all it knows.
//!   - `beats`: it takes no commit from a heartbeat while its log is older than what it heard of: the leader
//!     names one by what it counts as this node's, which the node may have forgotten and replaced.
//!   - `takes_end`: it votes for no log older than the newest it heard of, nor asks with one: who holds
//!     an entry with it has that in its log.
//!   - `tells_late`: nor does it tell a reader where the log ends till what it applied is as new as that.
//!   - `says_all`: what a leader says that it has is all of its log, on its disk yet or not: it may have
//!     an answer for that already, and acknowledge it once its own disk is done.
//!   - `lets_go`: but if that one says later that it has less, its own disk went back, and what was
//!     acknowledged is with the third (off: a cell may wait for ever for what nobody has).
//!   - `keeps_match`: a leader does not fill again a node whose log lacks what that leader counted
//!     as its and committed (`Core::keeps_match`): its next heartbeat names that, and the node ends
//!     (`Short`). `Loud`: no leader fills such a node, so a disk that lost what it synced says so
//!     while the leader that heard it leads (off: Raft's leader, out of touch with it, fills it
//!     from where its log ends, and it runs on).
//!   - `ends_first`: only where that heartbeat ends it, its log shorter than that. One whose log is
//!     other there instead (a copy put back, with an old term's entries) is filled as before.
//!     `Stalls`: a node that a leader neither fills nor ends (off: it waits for another leader).
//!     With both on, the model holds back exactly where the heartbeat ends the node, so `Loud`
//!     and `Stalls` restate the switches; what is checked is that the other invariants hold
//!     with the fills it skips. The model goes by the follower's real end, which the leader does
//!     not know: the code's test of the answer's hint, and its 5 ticks, are not modelled.
//!
//! What this costs: with one node gone, another that starts waits for it (`MC_rewind_one_down`). With
//! `goes_on`, it waits for a while alone, and then goes by those it hears. That is safe while the copy
//! put back is the only fault, and not with a node gone as well (`MC_rewind_two_faults`). A node that
//! is only down for less than that while (`stops`) is not gone:
//!   - `counts_away`: the while is one stretch in which that node is away (off: a node goes on without
//!     one that is away for a moment, once it has been up for so long itself).
//!   - `with_another`: and in which the third is there (off: one that is cut off from both, or up long
//!     before them, goes on without either, and learns nothing once they are there). It takes two to
//!     go on anyway.

use crate::checker::{Case, CheckResult, Model, check_safety};

const NODES: usize = 3;
const ALL: u8 = 0b111;
/// The node whose disk goes back.
const OLD: usize = 2;
const LOG: usize = 2;
const TERMS: usize = 3;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default)]
struct Disk {
    term: u8,
    /// Whom it voted for in `term`, from 1.
    vote: u8,
    /// Entries: `term << 2 | who led`.
    log: [u8; LOG],
    len: u8,
}

impl Disk {
    fn newness(&self) -> (u8, u8) {
        let last = self.len.checked_sub(1).map_or(0, |i| self.log[i as usize]);
        (last >> 2, self.len)
    }
    /// Without its last `n` entries.
    fn less(mut self, n: u8) -> Disk {
        self.len -= n;
        self.log[self.len as usize..].fill(0);
        self
    }
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default)]
enum Role {
    #[default]
    Follower,
    Candidate,
    Leader,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default)]
struct Node {
    disk: Disk,
    role: Role,
    commit: u8,
    votes: u8,
    /// How much of its log is not on its disk yet.
    unsynced: u8,
    /// A leader's: how much each node has of its log.
    matched: [u8; NODES],
    /// Whom it heard since it started, itself too, by bit.
    heard: u8,
    /// How new each one's log was then, if its own is older than the newest.
    floors: [(u8, u8); NODES],
}

impl State {
    /// Those that are not there, by bit.
    fn away(&self) -> u8 {
        self.gone | self.off
    }
}

impl Node {
    fn floor(&self) -> (u8, u8) {
        self.floors.into_iter().max().unwrap_or_default()
    }
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default)]
struct State {
    nodes: [Node; NODES],
    copy: Option<Disk>,
    rewound: bool,
    starts: u8,
    gone: u8,
    /// Down or cut off for a moment, and how often one was.
    off: u8,
    stops: u8,
    /// What was acknowledged at each place, and in which term.
    acked: [(u8, u8); LOG],
    /// Who led each term, from 1.
    led: [u8; TERMS + 1],
    broke: Option<&'static str>,
}

struct Rewind {
    terms: u8,
    entries: u8,
    rewinds: bool,
    starts: u8,
    downs: u8,
    stops: u8,
    /// The invariant asked for (every one with none).
    of: Option<&'static str>,
    serves: bool,
    hears: bool,
    hears_all: bool,
    quiet: bool,
    takes_term: bool,
    vote_spent: bool,
    takes_end: bool,
    beats: bool,
    tells_late: bool,
    lazy: bool,
    says_all: bool,
    lets_go: bool,
    keeps_match: bool,
    ends_first: bool,
    goes_on: bool,
    counts_away: bool,
    with_another: bool,
}

const REWIND: Rewind = Rewind {
    terms: 2,
    entries: 2,
    rewinds: true,
    starts: 0,
    downs: 0,
    stops: 0,
    of: None,
    serves: false,
    hears: true,
    hears_all: true,
    quiet: true,
    takes_term: true,
    vote_spent: true,
    takes_end: true,
    beats: true,
    tells_late: true,
    lazy: false,
    says_all: true,
    lets_go: true,
    keeps_match: true,
    ends_first: true,
    goes_on: false,
    counts_away: true,
    with_another: true,
};
/// As it was built first: a node that starts goes on from what its disk says.
const TRUSTS: Rewind = Rewind {
    hears: false,
    ..REWIND
};

fn majority(by: u8) -> bool {
    by.count_ones() as usize > NODES / 2
}

impl Rewind {
    fn ready(&self, n: &Node) -> bool {
        let all = n.heard == ALL || (!self.hears_all && majority(n.heard));
        !self.hears || all
    }

    fn begun(&self, disk: Disk, n: usize) -> Node {
        Node {
            disk,
            heard: 1 << n,
            ..Node::default()
        }
    }

    /// Whether `n` would ask for votes, or give one, for a log as new as `of`.
    fn may(&self, n: &Node, of: (u8, u8)) -> bool {
        self.ready(n) && of >= n.floor()
    }

    /// Whether a node tells a reader that what it applied is all there is.
    fn ends(&self, n: &Node) -> bool {
        let all = n.commit == n.disk.len - n.unsynced;
        all && (!self.tells_late || self.may(n, n.disk.newness()))
    }

    /// What a node says that it has.
    fn says(&self, n: &Node) -> Disk {
        n.disk.less(if self.says_all { 0 } else { n.unsynced })
    }

    /// `n`, just started, hears what `p` has.
    fn hear(&self, s: &State, n: usize, p: usize) -> State {
        let mut ns = *s;
        let (of, me) = (self.says(&s.nodes[p]), &mut ns.nodes[n]);
        me.heard |= 1 << p;
        let own = if self.vote_spent { n as u8 + 1 } else { 0 };
        if self.takes_term && of.term > me.disk.term {
            (me.disk.term, me.disk.vote) = (of.term, own);
        } else if of.term == me.disk.term && me.disk.vote == 0 {
            me.disk.vote = own;
        }
        if self.takes_end && of.newness() > me.disk.newness() {
            me.floors[p] = of.newness();
        }
        ns
    }

    fn elect(&self, s: &State, n: usize, out: &mut Vec<State>) {
        let me = &s.nodes[n];
        let new = me.disk.newness();
        if me.role != Role::Leader && me.disk.term < self.terms && self.may(me, new) {
            let mut ns = *s;
            let c = &mut ns.nodes[n];
            (c.disk.term, c.disk.vote) = (c.disk.term + 1, n as u8 + 1);
            (c.role, c.votes) = (Role::Candidate, 1 << n);
            out.push(ns);
        }
        if me.role != Role::Candidate {
            return;
        }
        for v in (0..NODES).filter(|&v| v != n && s.away() >> v & 1 == 0) {
            let to = &s.nodes[v];
            let (term, vote) = (to.disk.term, to.disk.vote);
            let free = term < me.disk.term || (term == me.disk.term && vote == 0);
            if free && new >= to.disk.newness() && self.may(to, new) {
                let mut ns = *s;
                let to = &mut ns.nodes[v];
                (to.disk.term, to.disk.vote) = (me.disk.term, n as u8 + 1);
                (to.role, to.votes, to.matched) = (Role::Follower, 0, [0; NODES]);
                ns.nodes[n].votes |= 1 << v;
                out.push(ns);
            }
        }
        if majority(me.votes) {
            let mut ns = *s;
            let l = &mut ns.nodes[n];
            (l.role, l.votes, l.matched) = (Role::Leader, 0, [0; NODES]);
            l.matched[n] = l.disk.len;
            l.unsynced = 0;
            let led = &mut ns.led[me.disk.term as usize];
            if *led != 0 && self.asks("OneLeader") {
                ns.broke = Some("OneLeader");
            }
            *led = n as u8 + 1;
            out.push(ns);
        }
    }

    fn lead(&self, s: &State, l: usize, out: &mut Vec<State>) {
        let me = &s.nodes[l];
        let of = me.disk;
        let hears = |f: usize| {
            let to = &s.nodes[f];
            let same = to.disk.term == of.term && to.role == Role::Leader;
            let quiet = self.quiet && !self.ready(to);
            s.away() >> f & 1 == 0 && to.disk.term <= of.term && !same && !quiet
        };
        let follows = (0..NODES).filter(|&f| f != l && hears(f));
        for f in follows.clone() {
            // (rule `keeps_match`: a node whose log lacks what this leader counted as its and
            // committed lost it from its disk. It is not filled again: the heartbeat ends it)
            if self.holds_back(me, &s.nodes[f], f) {
                continue;
            }
            if self.beats_end(me, &s.nodes[f], f) && self.asks("Loud") {
                out.push(State {
                    broke: Some("Loud"),
                    ..*s
                });
            }
            let mut ns = *s;
            let to = &mut ns.nodes[f];
            if to.disk.term < of.term {
                (to.disk.term, to.disk.vote) = (of.term, 0);
            }
            (to.role, to.votes, to.matched) = (Role::Follower, 0, [0; NODES]);
            to.unsynced = 0;
            // (what conflicts goes, and what may be this leader's stays)
            let n = of.len as usize;
            if to.disk.len < of.len || to.disk.log[..n] != of.log[..n] {
                (to.disk.log, to.disk.len) = (of.log, of.len);
            }
            to.commit = to.commit.max(me.commit);
            if to.disk.newness() >= to.floor() {
                to.floors = Default::default();
            }
            ns.nodes[l].matched[f] = of.len;
            out.push(ns);
        }
        // A heartbeat: a commit as far as the leader counts as `f`'s, with no look at `f`'s log
        // (`Core::heard`; one past the end of that log ends the node, `Short`)
        for f in follows.clone() {
            let to = &s.nodes[f];
            let commit = me.matched[f].min(me.commit);
            let late = self.beats && to.disk.newness() < to.floor();
            if commit > to.commit && commit <= to.disk.len && !late {
                let mut ns = *s;
                let to = &mut ns.nodes[f];
                if to.disk.term < of.term {
                    (to.disk.term, to.disk.vote) = (of.term, 0);
                }
                (to.role, to.commit) = (Role::Follower, commit);
                out.push(ns);
            }
        }
        if of.len < self.entries {
            let mut ns = *s;
            let to = &mut ns.nodes[l];
            to.disk.log[of.len as usize] = of.term << 2 | l as u8;
            to.disk.len += 1;
            match self.lazy {
                true => to.unsynced += 1,
                false => to.matched[l] = to.disk.len,
            }
            out.push(ns);
        }
        if me.unsynced > 0 {
            let mut ns = *s;
            (ns.nodes[l].unsynced, ns.nodes[l].matched[l]) = (0, of.len);
            out.push(ns);
        }
        // Commit, and acknowledge
        for to in me.commit + 1..=of.len {
            let has = (0..NODES).fold(0, |m, n| m | ((me.matched[n] >= to) as u8) << n);
            if of.log[to as usize - 1] >> 2 == of.term && majority(has) {
                let mut ns = *s;
                ns.nodes[l].commit = to;
                for i in 0..to as usize {
                    match ns.acked[i].0 {
                        0 => ns.acked[i] = (of.log[i], of.term),
                        was if was != of.log[i] && self.asks("NoLostAck") => {
                            ns.broke = Some("NoLostAck")
                        }
                        _ => {}
                    }
                }
                out.push(ns);
            }
        }
        // Barrier (`Core::barrier`): once it committed in its own term, and a majority answers
        let own = me.commit > 0 && of.log[me.commit as usize - 1] >> 2 == of.term;
        let answer = follows.fold(1 << l, |m, f| m | 1 << f);
        let behind = (0..LOG).any(|i| {
            let e = s.acked[i].0;
            e != 0 && (i >= me.commit as usize || of.log[i] != e)
        });
        if own && majority(answer) && behind && self.asks("ReadsAcked") {
            let broke = Some("ReadsAcked");
            out.push(State { broke, ..*s });
        }
    }

    /// Whether `to` lacks, of what leader `me` counts as `f`'s and committed, an entry.
    fn lost(&self, me: &Node, to: &Node, f: usize) -> bool {
        let c = me.matched[f].min(me.commit) as usize;
        to.disk.log[..c] != me.disk.log[..c]
    }

    /// Whether `me`'s next heartbeat ends `to`, having lost what it was counted on for: its commit
    /// is past the end of `to`'s log (`Short`).
    fn beats_end(&self, me: &Node, to: &Node, f: usize) -> bool {
        self.lost(me, to, f) && me.matched[f].min(me.commit) > to.disk.len
    }

    /// Whether `me` does not fill `to` again (rule `keeps_match`): only where its heartbeat ends it
    /// (`ends_first`; off: wherever it lost what it was counted on for).
    fn holds_back(&self, me: &Node, to: &Node, f: usize) -> bool {
        let lost = match self.ends_first {
            true => self.beats_end(me, to, f),
            false => self.lost(me, to, f),
        };
        self.keeps_match && lost
    }

    fn asks(&self, what: &str) -> bool {
        self.of.is_none_or(|of| of == what)
    }
}

impl Model for Rewind {
    type State = State;

    fn init(&self) -> Vec<State> {
        let mut s = State::default();
        s.nodes.iter_mut().for_each(|n| n.heard = ALL);
        vec![s]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        for n in (0..NODES).filter(|&n| s.off >> n & 1 == 1) {
            let off = s.off & !(1 << n);
            out.push(State { off, ..*s });
            if self.goes_on && !self.with_another {
                // (up, and heard by neither)
                let mut ns = *s;
                (ns.nodes[n].heard, ns.nodes[n].floors) = (ALL, Default::default());
                out.push(ns);
            }
        }
        for n in (0..NODES).filter(|&n| s.away() >> n & 1 == 0) {
            let me = &s.nodes[n];
            self.elect(s, n, out);
            if me.role == Role::Leader {
                self.lead(s, n, out);
            }
            for p in (0..NODES).filter(|&p| self.hears && p != n) {
                let (heard, off) = (me.heard >> p & 1 == 1, s.off >> p & 1 == 1);
                let gone = match off {
                    true => !self.counts_away,
                    false => s.gone >> p & 1 == 1,
                };
                let has = self.says(&s.nodes[p]).newness();
                let less = self.lets_go && has < me.floors[p];
                if off && !gone {
                    continue;
                }
                if !heard && !gone {
                    out.push(self.hear(s, n, p));
                } else if (gone && self.goes_on) || (!gone && less) {
                    let mut ns = *s;
                    let me = &mut ns.nodes[n];
                    me.heard |= 1 << p;
                    me.floors[p] = if gone { (0, 0) } else { has };
                    out.push(ns);
                }
            }
            if s.starts < self.starts {
                let mut ns = *s;
                ns.nodes[n] = self.begun(me.disk.less(me.unsynced), n);
                ns.starts += 1;
                out.push(ns);
            }
            if s.stops < self.stops {
                let mut ns = *s;
                ns.nodes[n] = self.begun(me.disk.less(me.unsynced), n);
                (ns.off, ns.stops) = (ns.off | 1 << n, ns.stops + 1);
                out.push(ns);
            }
            if s.gone.count_ones() < self.downs as u32 {
                let mut ns = *s;
                ns.gone |= 1 << n;
                out.push(ns);
            }
        }
        if self.rewinds && s.copy.is_none() && !s.rewound {
            let old = &s.nodes[OLD];
            let copy = Some(old.disk.less(old.unsynced));
            out.push(State { copy, ..*s });
        }
        if let Some(was) = s.copy {
            let mut ns = *s;
            ns.nodes[OLD] = self.begun(was, OLD);
            (ns.copy, ns.rewound) = (None, true);
            out.push(ns);
        }
    }

    /// Nodes 0 and 1 are alike.
    fn canonicalize(&self, s: State) -> State {
        let bits = |b: u8| b & !3 | (b & 1) << 1 | b >> 1 & 1;
        let id = |v: u8| [0, 2, 1, 3][v as usize];
        let entry = |e: u8| e & !3 | [1, 0, 2, 3][(e & 3) as usize];
        // (0 is none: an entry's term is 1 at least)
        let entry = |e: u8| if e == 0 { 0 } else { entry(e) };
        let disk = |d: Disk| Disk {
            vote: id(d.vote),
            log: d.log.map(entry),
            ..d
        };
        let node = |n: usize| {
            let n = s.nodes[n];
            let [a, b, c] = n.matched;
            Node {
                disk: disk(n.disk),
                votes: bits(n.votes),
                matched: [b, a, c],
                heard: bits(n.heard),
                floors: [n.floors[1], n.floors[0], n.floors[2]],
                ..n
            }
        };
        s.min(State {
            nodes: [node(1), node(0), node(2)],
            copy: s.copy.map(disk),
            gone: bits(s.gone),
            off: bits(s.off),
            acked: s.acked.map(|(e, t)| (entry(e), t)),
            led: s.led.map(id),
            ..s
        })
    }

    fn check_inv(&self, s: &State, _: bool) -> Result<(), &'static str> {
        if let Some(broke) = s.broke {
            return Err(broke);
        }
        let lacks = |n: &Node| {
            let mut acked = s.acked.iter().zip(n.disk.log);
            acked.any(|(&(e, term), has)| e != 0 && term < n.disk.term && has != e)
        };
        let other = |n: &Node| {
            let mut had = s.acked.iter().zip(n.disk.log).take(n.commit as usize);
            had.any(|(&(e, _), has)| e != 0 && has != e)
        };
        if self.asks("OneOrder") && s.nodes.iter().any(other) {
            return Err("OneOrder");
        }
        let mut nodes = s.nodes.iter();
        if self.asks("NoLostAck") && nodes.any(|n| n.role == Role::Leader && lacks(n)) {
            return Err("NoLostAck");
        }
        // A node that lost what its leader counted on, which that leader neither fills again nor
        // ends: its heartbeat's commit is within the node's log (rule `keeps_match`)
        for (l, me) in s
            .nodes
            .iter()
            .enumerate()
            .filter(|n| n.1.role == Role::Leader)
        {
            for (f, to) in s.nodes.iter().enumerate().filter(|&(f, _)| f != l) {
                let here = s.away() >> f & 1 == 0 && to.disk.term <= me.disk.term;
                let here = here && (!self.quiet || self.ready(to));
                let stuck = self.holds_back(me, to, f) && !self.beats_end(me, to, f);
                if here && stuck && self.asks("Stalls") {
                    return Err("Stalls");
                }
            }
        }
        // Two that say so (a node that is gone could have, before)
        let shows = |n: &Node, i: usize, e: u8| i < n.commit as usize && n.disk.log[i] == e;
        let short = |a: &Node, b: &Node| {
            let mut acked = s.acked.iter().map(|a| a.0).enumerate();
            acked.any(|(i, e)| e != 0 && !shows(a, i, e) && !shows(b, i, e))
        };
        let pairs = [(0, 1), (0, 2), (1, 2)].map(|(a, b)| (&s.nodes[a], &s.nodes[b]));
        let told = |(a, b): (&Node, &Node)| self.ends(a) && self.ends(b) && short(a, b);
        if self.asks("EndsAcked") && pairs.into_iter().any(told) {
            return Err("EndsAcked");
        }
        // (once each has heard all it can: who is still to be heard is gone)
        let here = |n: &usize| s.gone >> n & 1 == 0;
        let waits = |n: usize| s.nodes[n].heard | s.gone != ALL;
        let still = |n: usize| {
            let me = &s.nodes[n];
            let of = |p: usize| match s.gone >> p & 1 == 1 {
                true => self.goes_on && (me.heard >> p & 1 == 0 || me.floors[p] > (0, 0)),
                false => self.lets_go && self.says(&s.nodes[p]).newness() < me.floors[p],
            };
            (0..NODES).any(of)
        };
        if !self.serves || s.off != 0 || (0..NODES).filter(here).any(|n| waits(n) || still(n)) {
            return Ok(());
        }
        let elects = |n: usize| {
            let new = s.nodes[n].disk.newness();
            let gives = |v: &usize| {
                let to = &s.nodes[*v];
                self.may(to, new) && new >= to.disk.newness()
            };
            let by = (0..NODES).filter(here).filter(gives);
            by.clone().any(|v| v == n) && majority(by.fold(0, |m, v| m | 1 << v))
        };
        match (0..NODES).filter(here).any(elects) {
            true => Ok(()),
            false => Err("Serves"),
        }
    }
}

macro_rules! cases {
    ($($name:literal, $expect:expr, $nightly:literal, $model:expr;)*) => {
        vec![$(Case {
            name: concat!("cell_rewind/", $name),
            spec: "CellRewind",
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
        "MC_rewind", None, false, REWIND;
        "MC_rewind_restarts", None, false, Rewind { starts: 1, serves: true, ..REWIND };
        "MC_rewind_stops", None, false, Rewind { stops: 2, serves: true, goes_on: true, entries: 1, ..REWIND };
        "Nightly_rewind_stops", None, true, Rewind { stops: 2, goes_on: true, ..REWIND };
        "MC_rewind_away_a_moment", Some("NoLostAck"), false, Rewind { stops: 1, goes_on: true, counts_away: false, of: Some("NoLostAck"), ..REWIND };
        "MC_rewind_up_alone", Some("NoLostAck"), false, Rewind { stops: 2, goes_on: true, with_another: false, of: Some("NoLostAck"), ..REWIND };
        "MC_rewind_one_down_goes_on", None, false, Rewind { rewinds: false, starts: 1, downs: 1, serves: true, goes_on: true, ..REWIND };
        "MC_rewind_waits_for_ever", Some("Serves"), false, Rewind { starts: 1, serves: true, lets_go: false, ..REWIND };
        "MC_rewind_lazy", None, false, Rewind { lazy: true, ..REWIND };
        "Nightly_rewind_lazy", None, true, Rewind { lazy: true, starts: 1, serves: true, ..REWIND };
        "Nightly_rewind_terms", None, true, Rewind { terms: 3, starts: 1, ..REWIND };
        "MC_rewind_two_leaders", Some("OneLeader"), false, Rewind { of: Some("OneLeader"), ..TRUSTS };
        "MC_rewind_lost_ack", Some("NoLostAck"), false, Rewind { of: Some("NoLostAck"), ..TRUSTS };
        "MC_rewind_stale_read", Some("ReadsAcked"), false, Rewind { of: Some("ReadsAcked"), ..TRUSTS };
        "MC_rewind_short_end", Some("EndsAcked"), false, Rewind { of: Some("EndsAcked"), ..TRUSTS };
        "MC_rewind_hears_one", Some("OneLeader"), false, Rewind { hears_all: false, of: Some("OneLeader"), ..REWIND };
        "MC_rewind_follows_early", Some("NoLostAck"), false, Rewind { quiet: false, ..REWIND };
        "MC_rewind_old_term", Some("OneLeader"), false, Rewind { takes_term: false, ..REWIND };
        "MC_rewind_votes_again", Some("OneLeader"), false, Rewind { vote_spent: false, ..REWIND };
        "MC_rewind_beats", Some("OneOrder"), false, Rewind { beats: false, of: Some("OneOrder"), ..REWIND };
        "MC_rewind_any_log", Some("NoLostAck"), false, Rewind { takes_end: false, of: Some("NoLostAck"), ..REWIND };
        "MC_rewind_tells_early", Some("EndsAcked"), false, Rewind { tells_late: false, ..REWIND };
        "MC_rewind_says_synced", Some("NoLostAck"), false, Rewind { lazy: true, says_all: false, of: Some("NoLostAck"), ..REWIND };
        "MC_rewind_one_down", Some("Serves"), false, Rewind { rewinds: false, starts: 1, downs: 1, serves: true, ..REWIND };
        "MC_rewind_two_faults", Some("NoLostAck"), false, Rewind { downs: 1, goes_on: true, of: Some("NoLostAck"), ..REWIND };
        "MC_rewind_fills_lost", Some("Loud"), false, Rewind { keeps_match: false, of: Some("Loud"), ..REWIND };
        "MC_rewind_holds_back_all", Some("Stalls"), false, Rewind { ends_first: false, of: Some("Stalls"), ..REWIND };
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The verdicts of the configs of `keeps_match` and `ends_first`, and the states each went
    /// through to it: a step or an invariant changed changes one of them (cargo-mutants runs
    /// tests, not `pr`).
    #[test]
    fn a_lost_tail_is_held_back_only_where_a_heartbeat_ends_it() {
        let names = [
            "cell_rewind/MC_rewind",
            "cell_rewind/MC_rewind_lazy",
            "cell_rewind/MC_rewind_fills_lost",
            "cell_rewind/MC_rewind_holds_back_all",
        ];
        let got: Vec<_> = cases()
            .iter()
            .filter(|c| names.contains(&c.name))
            .map(|c| {
                let r = (c.run)();
                (c.name, r.violated, r.distinct)
            })
            .collect();
        assert_eq!(
            got,
            [
                ("cell_rewind/MC_rewind", None, 151_047),
                ("cell_rewind/MC_rewind_lazy", None, 276_024),
                ("cell_rewind/MC_rewind_fills_lost", Some("Loud"), 36_518),
                (
                    "cell_rewind/MC_rewind_holds_back_all",
                    Some("Stalls"),
                    114_545
                ),
            ]
        );
    }
}
