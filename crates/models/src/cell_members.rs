//! How a cell's members change as the engine does it with raft-rs (`Core::swap` in crates/cell): one
//! entry puts a new disk in a lost one's place, by a joint configuration that raft-rs leaves by itself,
//! and **a change holds from where it is applied**, not from where it is in the log. So what a node
//! goes by hangs on what it knows to be committed, after a crash too.
//!
//! `JOIN(in, out)` has the cell decided by a majority of the members before it and one of those
//! after it; `LEAVE`, which the leader puts in the log once it applied that, by the latter alone.
//! A request is read off the leader as it is, with its commit, and an answer counts for ever, as in
//! `CellOrder`; appends that come late or twice are `cell_raft.rs`'s.
//!
//! A disk is lost for good, or its node is only cut off and goes on by itself (`away`), while a
//! new disk has its place. That one may be put back later, in the new one's place (`MC_members_away`,
//! and through to the end in `Nightly_members_back`): it has its own id, and forgot nothing that it
//! said by it (one that did: `cell_rewind.rs`). The new one is blank, takes what a node has applied
//! for its log (`copy::receive`), and may be sent more before it is a member (`learner`). The new one
//! may be lost too.
//!
//! `OneLeader`: a term has one. `OneOrder`: no two nodes commit different entries at one place.
//! `LeaderHasAll`: a leader has every entry committed in an earlier term, so nothing acknowledged
//! is lost. `Stands`: some node can be elected by the disks there are, so the cell is not shut for good.
//!   - `joint`: both majorities decide till the change is left (off: the new one, once applied).
//!   - `settled`: a change waits till all of the log before it, of an earlier leader too, is applied
//!     (`has_pending_conf`, `become_leader` in raft-rs).
//!   - `applies_first`: a node asks for votes by the newest members it knows to be committed (`hup`
//!     in raft-rs: not while it has a change to apply).
//!   - `members_only`: votes and answers count of members alone: of no disk that has yet to join, nor
//!     of the leader's own once it is out.
//!   - `change_kept`: an applied change is known on the disk to be, with nothing else to write too
//!     (`Core::changed`). Off, a node that starts again waits for the votes of a disk that is gone.
//!   - `commit_with`: what is written of the log has with it how far that is committed (`Wal::write`).
//!     It alone may be off, with `change_kept` on; with neither, a leader lacks what was acknowledged.
//!   - `snap_members`: a snapshot has the members of its place, as the entries that made them go
//!     from the log (`Core::cut`; off: those that the cell was formed of).
//!   - `one_by_one`: the operator's: another node's disk is lost only once every node has applied the
//!     first one's replacement.
//!
//! A leader that takes itself out leads on in raft-rs, with no vote of its own (`post_conf_change`):
//! `MC_members_leader_out` has it, and it is safe. The engine never asks for it: a node has no link
//! to itself, so `swap` finds no new disk in its own place.

use crate::checker::{Case, CheckResult, Model, check_safety};

/// Disks: the three that the cell was formed of, and two new ones.
const IDS: usize = 5;
const FORMED: u8 = 0b00111;
const LOG: usize = 6;
const TERMS: usize = 3;
/// An entry: `term << 6 | what`.
const WRITE: u8 = 1;
const LEAVE: u8 = 2;
const JOIN: u8 = 32;

/// Members: those that decide, and, till a change is left, those before it.
type Conf = (u8, u8);

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default)]
struct Disk {
    term: u8,
    /// Whom it voted for in `term`, from 1.
    vote: u8,
    log: [u8; LOG],
    len: u8,
    /// How far it knows the log to be committed; in memory, applied.
    commit: u8,
    /// Its snapshot's place; in memory, that of the one it started from.
    snap: u8,
}

impl Disk {
    fn log(&self) -> &[u8] {
        &self.log[..self.len as usize]
    }
    fn push(&mut self, what: u8) {
        self.log[self.len as usize] = self.term << 6 | what;
        self.len += 1;
    }
    fn newness(&self) -> (u8, u8) {
        (self.log().last().map_or(0, |e| e >> 6), self.len)
    }
    fn starts(&self, of: &[u8]) -> bool {
        self.log().starts_with(of)
    }
    fn change(&self, i: u8) -> bool {
        self.log[i as usize] & 63 > WRITE
    }
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default)]
enum Is {
    /// Not there yet, or lost.
    #[default]
    Gone,
    /// New, with nothing on it.
    Blank,
    Runs,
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
    is: Is,
    mem: Disk,
    disk: Disk,
    role: Role,
    /// How far a candidate had applied the log as it asked.
    asked: u8,
    /// How much of its log it has from this term's leader.
    agreed: u8,
    votes: u8,
    /// A leader's: how much each disk answered for.
    matched: [u8; IDS],
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default)]
struct State {
    nodes: [Node; IDS],
    /// Whose place each new disk has: 0 to 2.
    place: [u8; IDS],
    chosen: [u8; LOG],
    chosen_len: u8,
    /// The term each was committed in.
    within: [u8; LOG],
    /// Who led each term, from 1.
    led: [u8; TERMS + 1],
    crashes: u8,
    /// How many of `losses` came, and which disks are lost for good.
    lost: u8,
    dead: u8,
    broke: Option<&'static str>,
}

struct Members {
    terms: u8,
    entries: u8,
    crashes: u8,
    /// A sync is a step of its own while there is a crash to come.
    lazy: bool,
    /// The disks to be replaced, in order.
    losses: &'static [usize],
    /// One that is replaced may still run.
    away: bool,
    /// A copied disk is sent the log before it is a member.
    learner: bool,
    /// A leader may put a new disk in its own place.
    leader_out: bool,
    snaps: bool,
    joint: bool,
    settled: bool,
    applies_first: bool,
    members_only: bool,
    commit_with: bool,
    change_kept: bool,
    snap_members: bool,
    one_by_one: bool,
}

const MEMBERS: Members = Members {
    terms: 2,
    entries: 4,
    crashes: 0,
    lazy: false,
    losses: &[2],
    away: false,
    learner: false,
    leader_out: false,
    snaps: false,
    joint: true,
    settled: true,
    applies_first: true,
    members_only: true,
    commit_with: true,
    change_kept: true,
    snap_members: true,
    one_by_one: true,
};

/// Whether `by` has a majority of `of`.
fn most(of: u8, by: u8) -> bool {
    (of & by).count_ones() * 2 > of.count_ones()
}

impl State {
    fn commit(&mut self, n: usize, to: u8, term: u8) {
        let d = &mut self.nodes[n].mem;
        d.commit = d.commit.max(to);
        let log = d.log;
        for (i, &e) in log.iter().enumerate().take(to as usize) {
            if i >= self.chosen_len as usize {
                (self.chosen[i], self.within[i]) = (e, term);
                self.chosen_len += 1;
            } else if self.chosen[i] != e {
                self.broke = Some("OneOrder");
            }
        }
    }

    /// The members' disks that run, or are blank, in the place of node `p`.
    fn at(&self, p: u8) -> u8 {
        (0..IDS).fold(0, |m, d| m | ((self.place[d] == p) as u8) << d)
    }
}

impl Members {
    /// The members as of entry `at`.
    fn conf(&self, d: &Disk, at: u8) -> Conf {
        let from = if self.snap_members { 0 } else { d.snap };
        let mut c = (FORMED, 0);
        for e in &d.log[from.min(at) as usize..at as usize] {
            match e & 63 {
                WRITE => {}
                LEAVE => c.1 = 0,
                what => {
                    let (new, old) = ((what - JOIN) / 5, (what - JOIN) % 5);
                    let to = c.0 & !(1 << old) | 1 << new;
                    c = (to, if self.joint { c.0 } else { 0 });
                }
            }
        }
        c
    }

    /// Whether disks `by` decide for a node that goes by the members `c`.
    fn decide(&self, c: Conf, by: u8) -> bool {
        if !self.members_only {
            // (as many as a majority has, whoever they are)
            return by.count_ones() * 2 > c.0.count_ones();
        }
        most(c.0, by) && (c.1 == 0 || most(c.1, by))
    }

    fn elect(&self, s: &State, n: usize, out: &mut Vec<State>) {
        let me = &s.nodes[n];
        if me.role != Role::Leader && me.mem.term < self.terms {
            let from = match self.applies_first {
                true => me.mem.commit,
                false => me.disk.snap,
            };
            for at in from..=me.mem.commit {
                if self.conf(&me.mem, at).0 >> n & 1 == 0 {
                    continue; // (`promotable`)
                }
                let mut ns = *s;
                let c = &mut ns.nodes[n];
                (c.mem.term, c.mem.vote) = (c.mem.term + 1, n as u8 + 1);
                (c.role, c.asked, c.agreed, c.votes) = (Role::Candidate, at, 0, 0);
                out.push(ns);
            }
        }
        if me.role != Role::Candidate || (me.disk.term, me.disk.vote) != (me.mem.term, me.mem.vote)
        {
            return;
        }
        let c = self.conf(&me.mem, me.asked);
        for v in (0..IDS).filter(|&v| v != n && s.nodes[v].is == Is::Runs) {
            let asked = (c.0 | c.1) >> v & 1 == 1 || !self.members_only;
            let to = &s.nodes[v].mem;
            let free = to.term < me.mem.term || (to.term == me.mem.term && to.vote == 0);
            if asked && free && me.mem.newness() >= to.newness() {
                let mut ns = *s;
                let to = &mut ns.nodes[v];
                (to.mem.term, to.mem.vote) = (me.mem.term, n as u8 + 1);
                follow(to);
                out.push(ns);
            }
        }
        if self.decide(c, me.votes) {
            let mut ns = *s;
            let l = &mut ns.nodes[n];
            (l.role, l.votes, l.asked, l.agreed) = (Role::Leader, 0, 0, l.mem.len);
            (l.matched, l.matched[n]) = ([0; IDS], l.mem.len);
            let term = me.mem.term;
            let had = |i: usize| s.within[i] >= term || me.mem.starts(&s.chosen[..=i]);
            if !(0..s.chosen_len as usize).all(had) {
                ns.broke = Some("LeaderHasAll");
            }
            if s.led[term as usize] != 0 {
                ns.broke = Some("OneLeader");
            }
            ns.led[term as usize] = n as u8 + 1;
            out.push(ns);
        }
    }

    /// What the leader has reaches a node, which keeps what does not conflict.
    fn replicate(&self, s: &State, l: usize, f: usize, out: &mut Vec<State>) {
        let (lead, to) = (&s.nodes[l].mem, &s.nodes[f]);
        if to.mem.term > lead.term || (to.mem.term == lead.term && to.role == Role::Leader) {
            return;
        }
        let mut ns = *s;
        let n = &mut ns.nodes[f];
        if n.mem.term < lead.term {
            (n.mem.term, n.mem.vote) = (lead.term, 0);
        }
        follow(n);
        if !n.mem.starts(lead.log()) {
            (n.mem.log, n.mem.len) = (lead.log, lead.len);
        }
        n.agreed = lead.len;
        ns.commit(f, lead.commit, lead.term);
        out.push(ns);
    }

    /// `Core::sync`: a round's writes, and then the answers it held back.
    fn sync(&self, s: &State, n: usize) -> State {
        let mut ns = *s;
        let me = &mut ns.nodes[n];
        let (was, mem) = (me.disk, me.mem);
        let wrote = (was.log, was.len) != (mem.log, mem.len);
        let voted = (was.term, was.vote) != (mem.term, mem.vote);
        let changed = (was.commit..mem.commit).any(|i| mem.change(i));
        let tells = self.commit_with && (wrote || voted) || self.change_kept && changed;
        me.disk = Disk {
            commit: if tells { mem.commit } else { was.commit },
            snap: was.snap,
            ..mem
        };
        let me = *me;
        for to in &mut ns.nodes {
            if to.mem.term == mem.term {
                match to.role {
                    Role::Candidate if to.mem.vote == mem.vote => to.votes |= 1 << n,
                    Role::Leader => to.matched[n] = to.matched[n].max(me.agreed),
                    _ => (),
                }
            }
        }
        ns
    }

    fn lead(&self, s: &State, l: usize, out: &mut Vec<State>) {
        let me = &s.nodes[l];
        let c = self.conf(&me.mem, me.mem.commit);
        for f in (0..IDS).filter(|&f| f != l && s.nodes[f].is == Is::Runs) {
            if self.learner || (c.0 | c.1) >> f & 1 == 1 {
                self.replicate(s, l, f, out);
            }
        }
        // Commit: by the members it applied, all of its term's that they have
        for to in me.mem.commit + 1..=me.mem.len {
            let has = (0..IDS).fold(0, |m, d| m | ((me.matched[d] >= to) as u8) << d);
            if me.mem.log[to as usize - 1] >> 6 == me.mem.term && self.decide(c, has) {
                let mut ns = *s;
                ns.commit(l, to, me.mem.term);
                out.push(ns);
            }
        }
        if me.mem.len == self.entries {
            return;
        }
        let mut whats = vec![WRITE];
        // (its own term's first entry is a write: raft-rs has none before it, `become_leader`)
        let own = me.mem.newness().0 == me.mem.term;
        let free = !(me.mem.commit..me.mem.len).any(|i| me.mem.change(i)) || !self.settled;
        if free && own {
            // Leave (raft-rs, by itself), Join (`Core::swap`)
            let newest = self.conf(&me.mem, me.mem.len);
            if c.1 != 0 || (!self.settled && newest.1 != 0) {
                whats.push(LEAVE);
            } else {
                for new in (0..IDS).filter(|&d| c.0 >> d & 1 == 0 && s.nodes[d].is == Is::Runs) {
                    let olds = c.0 & s.at(s.place[new]);
                    let old = olds.trailing_zeros() as usize;
                    if old < IDS && (old != l || self.leader_out) {
                        whats.push(JOIN + (new * 5 + old) as u8);
                    }
                }
            }
        }
        for what in whats {
            let mut ns = *s;
            let n = &mut ns.nodes[l];
            n.mem.push(what);
            n.agreed = n.mem.len;
            out.push(ns);
        }
    }

    /// The operator's part: the next of `losses` is lost, or cut off, and a new disk is there for it.
    fn replace(&self, s: &State, out: &mut Vec<State>) {
        let Some(&d) = self.losses.get(s.lost as usize) else {
            return;
        };
        let new = 3 + s.lost as usize;
        if s.nodes[d].is == Is::Gone {
            return;
        }
        // (another node's: every one there is goes by members that have no lost disk)
        let other = s.lost > 0 && s.place[d] != s.place[self.losses[0]];
        let runs = s.nodes.iter().filter(|n| n.is == Is::Runs);
        let applied = |n: &Node| {
            let c = self.conf(&n.mem, n.mem.commit);
            c.1 == 0 && c.0 & s.dead == 0
        };
        let blank = s.nodes.iter().any(|n| n.is == Is::Blank);
        if other && self.one_by_one && (blank || !runs.into_iter().all(applied)) {
            return;
        }
        for away in [false, true].into_iter().filter(|&a| !a || self.away) {
            let mut ns = *s;
            ns.lost += 1;
            ns.place[new] = s.place[d];
            ns.nodes[new].is = Is::Blank;
            if !away {
                ns.nodes[d] = Node::default();
                ns.dead |= 1 << d;
            }
            out.push(ns);
        }
    }
}

fn follow(n: &mut Node) {
    (n.role, n.asked, n.agreed) = (Role::Follower, 0, 0);
    (n.votes, n.matched) = (0, [0; IDS]);
}

impl Model for Members {
    type State = State;

    fn init(&self) -> Vec<State> {
        let mut s = State {
            place: [0, 1, 2, IDS as u8, IDS as u8],
            ..State::default()
        };
        s.nodes[..3].iter_mut().for_each(|n| n.is = Is::Runs);
        vec![s]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        for n in 0..IDS {
            let me = &s.nodes[n];
            // Copy(n, from): what another has applied, by its new name
            for from in (0..IDS).filter(|&f| me.is == Is::Blank && s.nodes[f].is == Is::Runs) {
                let of = s.nodes[from].mem;
                let mut d = Disk {
                    len: of.commit,
                    snap: s.nodes[from].disk.snap,
                    ..of
                };
                d.log[of.commit as usize..].fill(0);
                (d.term, d.vote) = (d.newness().0, 0);
                let mut ns = *s;
                ns.nodes[n] = Node {
                    is: Is::Runs,
                    mem: d,
                    disk: d,
                    ..Node::default()
                };
                out.push(ns);
            }
            if me.is != Is::Runs {
                continue;
            }
            self.elect(s, n, out);
            if me.mem != me.disk || me.agreed > 0 || me.role == Role::Candidate {
                out.push(self.sync(s, n));
            }
            if me.role == Role::Leader {
                self.lead(s, n, out);
            }
            // Snap(n): of all it has applied, once that is on its disk (`Core::cut`). After a change
            // alone: one of a later place has the same members
            let has = me.mem.commit.min(me.disk.len);
            let new = has > 0 && me.mem.change(has - 1);
            if self.snaps
                && new
                && me.disk.snap < has
                && me.disk.starts(&me.mem.log()[..has as usize])
            {
                let mut ns = *s;
                let to = &mut ns.nodes[n].disk;
                (to.snap, to.commit) = (has, to.commit.max(has));
                out.push(ns);
            }
            if s.crashes < self.crashes {
                let mut ns = *s;
                ns.nodes[n] = Node {
                    is: Is::Runs,
                    mem: me.disk,
                    disk: me.disk,
                    ..Node::default()
                };
                ns.crashes += 1;
                out.push(ns);
            }
        }
        self.replace(s, out);
        out.retain(|x| x != s);
    }

    fn canonicalize(&self, mut s: State) -> State {
        // (with no crash to come a sync only lets others do more: it is done at once. With one, what
        // a node had not synced is `CellOrder`'s to lose, but for `lazy`: here it forgets how far
        // the log is committed)
        let at_once = !self.lazy || s.crashes == self.crashes;
        for n in 0..IDS {
            if at_once && s.nodes[n].is == Is::Runs {
                s = self.sync(&s, n);
            }
        }
        // (nodes 0 and 1 are alike if neither is to be lost)
        if self.losses.iter().any(|&d| d < 2) {
            return s;
        }
        const TO: [usize; IDS] = [1, 0, 2, 3, 4];
        let bits = |b: u8| b & !3 | (b & 1) << 1 | (b >> 1 & 1);
        let id = |v: u8| v.checked_sub(1).map_or(0, |v| TO[v as usize] as u8 + 1);
        let entry = |e: u8| match (e & 63).checked_sub(JOIN) {
            Some(w) => e & !31 | (TO[w as usize / 5] * 5 + TO[w as usize % 5]) as u8,
            None => e,
        };
        let disk = |d: Disk| Disk {
            vote: id(d.vote),
            log: d.log.map(entry),
            ..d
        };
        let mut o = State {
            nodes: TO.map(|n| {
                let n = s.nodes[n];
                Node {
                    mem: disk(n.mem),
                    disk: disk(n.disk),
                    votes: bits(n.votes),
                    matched: TO.map(|o| n.matched[o]),
                    ..n
                }
            }),
            chosen: s.chosen.map(entry),
            led: s.led.map(id),
            ..s
        };
        // (whose place a new disk has: 2's here)
        o.place = s.place;
        s.min(o)
    }

    fn check_inv(&self, s: &State, _: bool) -> Result<(), &'static str> {
        if let Some(broke) = s.broke {
            return Err(broke);
        }
        // Whom the disks there are would elect, one that asks by what it knows now
        let elects = |n: &Node, id: usize| {
            let by = (0..IDS).filter(|&v| {
                let to = &s.nodes[v];
                to.is == Is::Runs && n.mem.newness() >= to.mem.newness()
            });
            let c = self.conf(&n.mem, n.mem.commit);
            c.0 >> id & 1 == 1 && self.decide(c, by.fold(0, |m, v| m | 1 << v))
        };
        let mut all = s.nodes.iter().enumerate();
        match all.any(|(id, n)| n.is == Is::Runs && elects(n, id)) {
            true => Ok(()),
            false => Err("Stands"),
        }
    }
}

macro_rules! cases {
    ($($name:literal, $expect:expr, $nightly:literal, $model:expr;)*) => {
        vec![$(Case {
            name: concat!("cell_members/", $name),
            spec: "CellMembers",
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
        "MC_members_swap", None, false, MEMBERS;
        "MC_members_away", None, false, Members { away: true, ..MEMBERS };
        "MC_members_crash", None, false, Members { crashes: 1, ..MEMBERS };
        "MC_members_snaps", None, false, Members { snaps: true, crashes: 1, entries: 3, away: true, ..MEMBERS };
        "MC_members_learner", None, false, Members { learner: true, ..MEMBERS };
        "MC_members_leader_out", None, false, Members { leader_out: true, away: true, ..MEMBERS };
        "MC_members_lost_twice", None, false, Members { losses: &[2, 3], ..MEMBERS };
        "MC_members_two_lost", None, false, Members { losses: &[2, 1], entries: 5, ..MEMBERS };
        "Nightly_members_back", None, true, Members { away: true, entries: 5, ..MEMBERS };
        "Nightly_members_lazy", None, true, Members { crashes: 1, lazy: true, entries: 3, ..MEMBERS };
        "Nightly_members_away_twice", None, true, Members { away: true, losses: &[2, 3], ..MEMBERS };
        "Nightly_members_terms", None, true, Members { away: true, terms: 3, entries: 3, ..MEMBERS };
        "Nightly_members_crash_away", None, true, Members { crashes: 1, away: true, ..MEMBERS };
        "MC_members_at_once", Some("LeaderHasAll"), false, Members { joint: false, away: true, ..MEMBERS };
        "MC_members_two_changes", Some("LeaderHasAll"), false, Members { settled: false, away: true, ..MEMBERS };
        "MC_members_asks_early", Some("LeaderHasAll"), false, Members { applies_first: false, away: true, ..MEMBERS };
        "MC_members_counts_any", Some("OneLeader"), false, Members { members_only: false, away: true, learner: true, ..MEMBERS };
        "MC_members_commit_forgotten", Some("LeaderHasAll"), false, Members { commit_with: false, change_kept: false, crashes: 1, away: true, ..MEMBERS };
        "MC_members_change_forgotten", Some("Stands"), false, Members { change_kept: false, crashes: 1, losses: &[2, 1], ..MEMBERS };
        "MC_members_snap_formed", Some("OneLeader"), false, Members { snap_members: false, snaps: true, crashes: 1, entries: 3, away: true, ..MEMBERS };
        "MC_members_second_early", Some("Stands"), false, Members { one_by_one: false, losses: &[2, 1], ..MEMBERS };
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The steps that only a large case takes, in ones that are small: what each finds, and over how
    /// many states.
    #[test]
    #[rustfmt::skip]
    fn each_kind_of_step_has_the_states_it_had() {
        const SMALL: Members = Members { entries: 3, terms: 1, ..MEMBERS };
        const DISKS: Members = Members { crashes: 1, snaps: true, ..SMALL };
        let all = [
            Members { away: true, ..SMALL },
            Members { learner: true, ..SMALL },
            Members { leader_out: true, ..SMALL },
            Members { losses: &[2, 3], entries: 4, ..SMALL },
            Members { losses: &[2, 1], entries: 5, ..SMALL },
            DISKS,
            Members { snap_members: false, ..DISKS },
            Members { change_kept: false, ..DISKS },
            Members { commit_with: false, ..DISKS },
            Members { lazy: true, ..DISKS },
            Members { terms: 2, ..DISKS },
        ];
        let got = all.map(|m| {
            let r = check_safety(&m);
            (r.violated, r.distinct)
        });
        let want = [
            54_944, 26_639, 15_230, 118_632, 394_345, 69_684, 69_684, 75_105, 34_277, 220_511, 837_121,
        ];
        assert_eq!(got, want.map(|n| (None, n)));
    }
}
