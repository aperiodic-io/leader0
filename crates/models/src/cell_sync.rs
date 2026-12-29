//! A leader that writes its log beside its loop (`crates/cell`, `Core::sync`): it goes on taking and
//! sending while its disk syncs, so an entry may be committed by the two followers before the leader's
//! own disk has it. `CellOrder` (`cell_log.rs`) has one sync as one step; here a write is handed off,
//! lands, and is told of, in steps of their own, with everything else a cell does between them.
//!
//! Three nodes, one writer that sends its second batch before the first is answered. A write is what
//! Raft's ready says has to be kept: the term, the vote, and the entries after those handed off
//! before. A crash at any step leaves the writes that landed, told of or not.
//!
//! `Durable`: a write that was acknowledged for `c` copies is on `c` disks, from then on. `Named`:
//! and on that of each node its answer names. `OneLeader`: no two nodes lead in one term. `OneOrder`:
//! nor commit different entries at one place. `InTurn`: a writer's second batch is in no log without the first before it.
//! `Held`: what a node applied is on its own disk (a snapshot of its table is made of that, and a
//! start refuses a log that ends before it). `ReadsAcked`: a barrier's reader sees every write that
//! was acknowledged before it, by whichever node.
//!
//! - `told`: a leader counts its own disk once it is told that a write is done (off: as it hands the
//!   write off).
//! - `covers`: and then for what that write has, no more (off: for all that its log has by then).
//! - `by_entry`: and only if its log still has that entry there, and has handed off all up to it (Raft's
//!   `maybe_persist`; off: by the place alone).
//! - `in_order`: writes land in the order they were handed off, and one that is done means that all
//!   before it are (one thread, one file; off: two at a time).
//! - `fail_stops`: a write that failed stops the node: none after it is told of (off: the next one is).
//! - `votes_held`: a vote, a candidate's own too, goes out once the write that has it is done.
//! - `appends_held`: and so a follower's answer to its leader.
//! - `applies_held`: a node applies, and so acknowledges, what is committed and on its own disk (off: what
//!   is committed. The two followers have it, and the leader not).
//! - `says_own`: a leader tells the others how far its own disk is, and a follower's answer names
//!   the leader by that (off: by how far it is committed).
//! - `barrier_applied`: a reader waits till the node it asks has applied all that was committed (off: a
//!   leader shows what it has: a follower may have acknowledged more).
//! - `takes_in_turn`: a leader logs what a writer sends in the order it came.
//!
//! Any node may have writes under way, a leader or not. That `by_entry` goes by the entry's term and
//! place is enough of three nodes: an entry that was replaced is never in that log again, for the two
//! that chose the leader who replaced it had it not. Of five it may be: then a node that does not lead
//! would have to wait for its writes before the next.
//!
//! Not here: a disk that never comes back, which is `CellFailover`'s `at_disk` and `says`; a disk that
//! is lost (`CellOrder`: a new disk begins with no write under way); a write of several groups, cut
//! between two of them (it leaves what a smaller write would).

use crate::checker::{Case, CheckResult, Model, check_safety};

const NODES: usize = 3;
const LOG: usize = 2;
const WRITES: usize = 2;
/// The most writes under way.
const QUEUE: usize = 3;

/// An entry is `term << 2 | write`, a write 1 or 2.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default)]
struct Raft {
    term: u8,
    /// Whom it voted for in `term`, from 1.
    vote: u8,
    log: [u8; LOG],
    len: u8,
}

impl Raft {
    fn log(&self) -> &[u8] {
        &self.log[..self.len as usize]
    }

    fn place(&self, w: usize) -> Option<u8> {
        let at = self.log().iter().position(|e| e & 3 == w as u8 + 1)?;
        Some(at as u8 + 1)
    }

    fn newness(&self) -> (u8, u8) {
        (self.log().last().map_or(0, |e| e >> 2), self.len)
    }

    /// The first `n` entries, and nothing after them.
    fn cut(&mut self, n: u8) {
        self.len = self.len.min(n);
        self.log[self.len as usize..].fill(0);
    }
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default)]
enum Role {
    #[default]
    Follower,
    Candidate,
    Leader,
}

/// A write handed off: what the node's log was then, of which it has the entries after `from`.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default)]
struct Write {
    raft: Raft,
    from: u8,
    /// How much of the log its answer to its leader is for.
    agreed: u8,
    landed: bool,
    told: bool,
}

impl Write {
    /// The disk after it. An entry past a hole is none that a start finds.
    fn onto(&self, disk: &mut Raft) {
        (disk.term, disk.vote) = (self.raft.term, self.raft.vote);
        if disk.len >= self.from {
            disk.cut(self.from);
            for i in self.from..self.raft.len {
                disk.log[i as usize] = self.raft.log[i as usize];
            }
            disk.len = self.raft.len;
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default)]
struct Node {
    mem: Raft,
    /// What is on its disk of the writes that are over.
    base: Raft,
    queue: [Write; QUEUE],
    under_way: u8,
    /// Something is to be handed off.
    dirty: bool,
    /// How much of its log was handed off, and how much it takes its disk to have.
    handed: u8,
    persisted: u8,
    commit: u8,
    role: Role,
    /// How much of its log it has from this term's leader.
    agreed: u8,
    votes: u8,
    /// A leader's: how much each node answered for.
    matched: [u8; NODES],
    /// A follower's: how much its leader's disk has, and every member's, as the leader told it.
    said: (u8, u8),
}

impl Node {
    fn queue(&self) -> &[Write] {
        &self.queue[..self.under_way as usize]
    }

    /// What a crash now would leave.
    fn disk(&self) -> Raft {
        let mut d = self.base;
        for w in self.queue().iter().take_while(|w| w.landed) {
            w.onto(&mut d);
        }
        d
    }

    /// Lets go of the writes that are over.
    fn over(&mut self) {
        while self.under_way > 0 && self.queue[0].landed && self.queue[0].told {
            let w = self.queue[0];
            w.onto(&mut self.base);
            self.drop_first();
        }
    }

    fn drop_first(&mut self) {
        self.queue.copy_within(1.., 0);
        self.queue[QUEUE - 1] = Write::default();
        self.under_way -= 1;
    }
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default)]
struct State {
    nodes: [Node; NODES],
    chosen: [u8; LOG],
    chosen_len: u8,
    /// The place each write was acknowledged at; 0 for not.
    acked: [u8; WRITES],
    crashes: u8,
    broke: Option<&'static str>,
}

struct Sync {
    terms: u8,
    entries: u8,
    crashes: u8,
    /// The copies a client asks for.
    copies: u8,
    /// The most writes under way at one node.
    queue: u8,
    told: bool,
    covers: bool,
    by_entry: bool,
    in_order: bool,
    fail_stops: bool,
    votes_held: bool,
    appends_held: bool,
    applies_held: bool,
    says_own: bool,
    barrier_applied: bool,
    takes_in_turn: bool,
    /// `Held` is asked for (off where a rule's harm to a client is to be seen).
    held: bool,
    /// Nodes answer clients (off where only a node's own disk is asked about).
    acks: bool,
    /// Any node may ask to lead (off: node `n` alone, and once, for term `n + 1`).
    any_leads: bool,
}

const SYNC: Sync = Sync {
    terms: 2,
    entries: 2,
    crashes: 1,
    copies: 2,
    queue: 2,
    told: true,
    covers: true,
    by_entry: true,
    in_order: true,
    fail_stops: true,
    votes_held: true,
    appends_held: true,
    applies_held: true,
    says_own: true,
    barrier_applied: true,
    takes_in_turn: true,
    held: true,
    acks: true,
    any_leads: true,
};

fn majority(of: impl Fn(usize) -> bool) -> bool {
    (0..NODES).filter(|&n| of(n)).count() > NODES / 2
}

impl State {
    fn commit(&mut self, n: usize, to: u8) {
        let me = &mut self.nodes[n];
        me.commit = me.commit.max(to);
        for i in 0..to as usize {
            let e = me.mem.log[i];
            if i >= self.chosen_len as usize {
                self.chosen[i] = e;
                self.chosen_len += 1;
            } else if self.chosen[i] != e {
                self.broke = Some("OneOrder");
            }
        }
    }

    /// What node `n` says once `of` is on its disk: to the one it voted for, and to its leader.
    fn answer(&mut self, n: usize, of: &Raft, agreed: u8, votes: bool, appends: bool) {
        for (o, to) in self.nodes.iter_mut().enumerate() {
            if to.mem.term != of.term {
                continue;
            }
            match to.role {
                Role::Candidate if votes && of.vote as usize == o + 1 => to.votes |= 1 << n,
                Role::Leader if appends && o != n => to.matched[n] = to.matched[n].max(agreed),
                _ => (),
            }
        }
    }

    fn permuted(&self, p: [usize; NODES]) -> State {
        let mut to = [0; NODES];
        for (new, &old) in p.iter().enumerate() {
            to[old] = new as u8;
        }
        let raft = |r: Raft| Raft {
            vote: r.vote.checked_sub(1).map_or(0, |v| to[v as usize] + 1),
            ..r
        };
        State {
            nodes: p.map(|old| {
                let n = self.nodes[old];
                Node {
                    mem: raft(n.mem),
                    base: raft(n.base),
                    queue: n.queue.map(|w| Write {
                        raft: raft(w.raft),
                        ..w
                    }),
                    votes: (0..NODES).fold(0, |m, i| m | (n.votes >> p[i] & 1) << i),
                    matched: p.map(|o| n.matched[o]),
                    ..n
                }
            }),
            ..*self
        }
    }
}

impl Sync {
    /// How much node `n` has applied (`RawNode::ready` gives no entry past what it was told is on disk).
    fn applied(&self, n: &Node) -> u8 {
        match self.applies_held {
            true => n.commit.min(n.persisted),
            false => n.commit,
        }
    }

    fn elect(&self, s: &State, n: usize, out: &mut Vec<State>) {
        let me = &s.nodes[n];
        let may = self.any_leads || me.mem.term as usize == n;
        if me.role != Role::Leader && me.mem.term < self.terms && may {
            let mut ns = *s;
            let c = &mut ns.nodes[n];
            (c.mem.term, c.mem.vote) = (c.mem.term + 1, n as u8 + 1);
            (c.role, c.agreed, c.votes, c.dirty) = (Role::Candidate, 0, 0, true);
            c.said = (0, 0);
            out.push(ns);
        }
        if me.role != Role::Candidate || me.votes >> n & 1 == 0 {
            return;
        }
        for v in (0..NODES).filter(|&v| v != n) {
            let voter = &s.nodes[v].mem;
            let free = voter.term < me.mem.term || (voter.term == me.mem.term && voter.vote == 0);
            if free && me.mem.newness() >= voter.newness() {
                let mut ns = *s;
                let to = &mut ns.nodes[v];
                (to.mem.term, to.mem.vote) = (me.mem.term, n as u8 + 1);
                (to.role, to.agreed, to.votes, to.dirty) = (Role::Follower, 0, 0, true);
                (to.matched, to.said) = ([0; NODES], (0, 0));
                out.push(ns);
            }
        }
        if majority(|v| me.votes >> v & 1 == 1) {
            let mut ns = *s;
            let l = &mut ns.nodes[n];
            (l.role, l.votes, l.agreed) = (Role::Leader, 0, 0);
            l.matched = [0; NODES];
            l.matched[n] = l.persisted;
            out.push(ns);
        }
    }

    /// What the leader has reaches a node, handed off or not.
    fn replicate(&self, s: &State, l: usize, f: usize, out: &mut Vec<State>) {
        let (lead, to) = (&s.nodes[l], &s.nodes[f]);
        if to.mem.term > lead.mem.term || (to.mem.term == lead.mem.term && to.role == Role::Leader)
        {
            return;
        }
        let mut ns = *s;
        let n = &mut ns.nodes[f];
        if n.mem.term < lead.mem.term {
            (n.mem.term, n.mem.vote) = (lead.mem.term, 0);
            n.dirty = true;
        }
        (n.role, n.votes, n.matched) = (Role::Follower, 0, [0; NODES]);
        let same = n.mem.log().iter().zip(lead.mem.log());
        let same = same.take_while(|(a, b)| a == b).count() as u8;
        if same < lead.mem.len {
            (n.mem.log, n.mem.len) = (lead.mem.log, lead.mem.len);
            n.handed = n.handed.min(same);
            n.persisted = n.persisted.min(same);
        }
        n.dirty |= n.agreed != lead.mem.len;
        n.agreed = lead.mem.len;
        let own = match self.says_own {
            true => lead.matched[l],
            false => lead.commit,
        };
        n.said = (own, lead.matched.into_iter().min().unwrap_or(0));
        ns.commit(f, lead.commit);
        out.push(ns);
    }

    /// The writes of node `n`: `Core::begin` hands off, the thread lands, the loop is told.
    fn writes(&self, s: &State, n: usize, out: &mut Vec<State>) {
        let me = &s.nodes[n];
        // HandOff
        if me.dirty && me.under_way < self.queue {
            let mut ns = *s;
            let to = &mut ns.nodes[n];
            to.queue[to.under_way as usize] = Write {
                raft: to.mem,
                from: to.handed,
                agreed: to.agreed,
                ..Write::default()
            };
            to.under_way += 1;
            (to.handed, to.dirty) = (to.mem.len, false);
            if !self.told && to.role == Role::Leader {
                (to.persisted, to.matched[n]) = (to.mem.len, to.mem.len);
            }
            ns.answer(n, &me.mem, me.agreed, !self.votes_held, !self.appends_held);
            out.push(ns);
        }
        for (i, w) in me.queue().iter().enumerate() {
            let before = &me.queue[..i];
            // Land
            if !w.landed && (!self.in_order || before.iter().all(|w| w.landed)) {
                let mut ns = *s;
                ns.nodes[n].queue[i].landed = true;
                ns.nodes[n].over();
                out.push(ns);
            }
            // Fail: (with the rule it is a crash)
            if !self.fail_stops && i == 0 && !w.landed && s.crashes < self.crashes {
                let mut ns = *s;
                ns.nodes[n].drop_first();
                ns.nodes[n].over();
                ns.crashes += 1;
                out.push(ns);
            }
            // Told
            if w.landed && !w.told && (!self.in_order || i == 0) {
                let mut ns = *s;
                let to = &mut ns.nodes[n];
                to.queue[i].told = true;
                let end = w.raft.len as usize;
                let is = end <= to.handed as usize
                    && (end == 0 || to.mem.log()[..end].last() == w.raft.log().last());
                if !self.covers {
                    to.persisted = to.mem.len;
                } else if is || !self.by_entry {
                    to.persisted = to.persisted.max(w.raft.len.min(to.mem.len));
                }
                if to.role == Role::Leader {
                    to.matched[n] = to.persisted;
                }
                to.over();
                let (of, agreed) = match self.covers {
                    true => (w.raft, w.agreed),
                    false => (me.mem, me.agreed),
                };
                ns.answer(n, &of, agreed, true, true);
                out.push(ns);
            }
        }
    }

    fn lead(&self, s: &State, l: usize, out: &mut Vec<State>) {
        let lead = &s.nodes[l];
        for f in (0..NODES).filter(|&f| f != l) {
            self.replicate(s, l, f, out);
        }
        // Propose
        for w in 0..WRITES {
            let first = w == 0 || lead.mem.place(w - 1).is_some() || !self.takes_in_turn;
            if lead.mem.len < self.entries && lead.mem.place(w).is_none() && first {
                let mut ns = *s;
                let n = &mut ns.nodes[l];
                n.mem.log[n.mem.len as usize] = n.mem.term << 2 | (w as u8 + 1);
                n.mem.len += 1;
                n.dirty = true;
                out.push(ns);
            }
        }
        // Commit: its own disk or not
        for to in lead.commit + 1..=lead.mem.len {
            let own = lead.mem.log[to as usize - 1] >> 2 == lead.mem.term;
            if own && majority(|n| lead.matched[n] >= to) {
                let mut ns = *s;
                ns.commit(l, to);
                out.push(ns);
            }
        }
        // Barrier
        let applied = self.applied(lead);
        let own = lead.commit > 0 && lead.mem.log[lead.commit as usize - 1] >> 2 == lead.mem.term;
        let current = own && majority(|n| s.nodes[n].mem.term <= lead.mem.term);
        let shows = !self.barrier_applied || applied == lead.commit;
        let lacks = |w: usize| s.acked[w] > 0 && lead.mem.place(w).is_none_or(|at| at > applied);
        if current && shows && (0..WRITES).any(lacks) {
            out.push(State {
                broke: Some("ReadsAcked"),
                ..*s
            });
        }
    }

    /// Node `n` answers its clients (`Core::copies`).
    fn ack(&self, s: &State, n: usize, out: &mut Vec<State>) {
        let me = &s.nodes[n];
        for w in (0..WRITES).filter(|&w| self.acks && s.acked[w] == 0) {
            let Some(at) = me.mem.place(w).filter(|&at| at <= self.applied(me)) else {
                continue;
            };
            let names = |o: usize| {
                o == n
                    || match me.role {
                        Role::Leader => me.matched[o] >= at,
                        _ if me.said.1 >= at => true,
                        _ => {
                            me.said.0 >= at && s.nodes[o].role == Role::Leader && {
                                s.nodes[o].mem.term == me.mem.term
                            }
                        }
                    }
            };
            if (0..NODES).filter(|&o| names(o)).count() < self.copies as usize {
                continue;
            }
            let mut ns = *s;
            ns.acked[w] = at;
            let e = me.mem.log[at as usize - 1];
            let has = |o: usize| s.nodes[o].disk().log().get(at as usize - 1) == Some(&e);
            if (0..NODES).filter(|&o| has(o)).count() < self.copies as usize {
                ns.broke = Some("Durable");
            } else if (0..NODES).any(|o| names(o) && !has(o)) {
                ns.broke = Some("Named");
            }
            out.push(ns);
        }
    }
}

impl Model for Sync {
    type State = State;

    fn init(&self) -> Vec<State> {
        vec![State::default()]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        for n in 0..NODES {
            let me = &s.nodes[n];
            self.elect(s, n, out);
            self.writes(s, n, out);
            if me.role == Role::Leader {
                self.lead(s, n, out);
            }
            self.ack(s, n, out);
            if s.crashes < self.crashes {
                let mut ns = *s;
                let disk = me.disk();
                ns.nodes[n] = Node {
                    mem: disk,
                    base: disk,
                    handed: disk.len,
                    persisted: disk.len,
                    ..Node::default()
                };
                ns.crashes += 1;
                out.push(ns);
            }
        }
    }

    fn canonicalize(&self, s: State) -> State {
        if !self.any_leads {
            return s;
        }
        const ALL: [[usize; NODES]; 5] = [[0, 2, 1], [1, 0, 2], [1, 2, 0], [2, 0, 1], [2, 1, 0]];
        ALL.iter().map(|&p| s.permuted(p)).fold(s, State::min)
    }

    fn check_inv(&self, s: &State, _: bool) -> Result<(), &'static str> {
        if let Some(broke) = s.broke {
            return Err(broke);
        }
        let leads = |t| move |n: &&Node| n.role == Role::Leader && n.mem.term == t;
        if (1..=self.terms).any(|t| s.nodes.iter().filter(leads(t)).count() > 1) {
            return Err("OneLeader");
        }
        let disks = s.nodes.map(|n| n.disk());
        for w in (0..WRITES).filter(|&w| s.acked[w] > 0) {
            let i = s.acked[w] as usize - 1;
            let is = |e: Option<&u8>| e.is_some_and(|e| e & 3 == w as u8 + 1);
            if disks.iter().filter(|d| is(d.log().get(i))).count() < self.copies as usize {
                return Err("Durable");
            }
        }
        for (n, d) in s.nodes.iter().zip(&disks) {
            for r in [&n.mem, d] {
                if r.place(1).is_some_and(|b| r.place(0).is_none_or(|a| a > b)) {
                    return Err("InTurn");
                }
            }
            let has = self.applied(n) as usize;
            if self.held && d.log().get(..has) != Some(&n.mem.log[..has]) {
                return Err("Held");
            }
        }
        Ok(())
    }
}

macro_rules! cases {
    ($($name:literal, $expect:expr, $nightly:literal, $model:expr;)*) => {
        vec![$(Case {
            name: concat!("cell_sync/", $name),
            spec: "CellSync",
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
        "MC_sync", None, false, SYNC;
        "MC_sync_one_entry", None, false, Sync { entries: 1, ..SYNC };
        "Nightly_sync_one_copy", None, true, Sync { copies: 1, ..SYNC };
        "Nightly_sync_copies", None, true, Sync { copies: 3, ..SYNC };
        "Nightly_sync_three_leaders", None, true, Sync { terms: 3, queue: 3, acks: false, any_leads: false, ..SYNC };
        "Nightly_sync_crashes", None, true, Sync { crashes: 2, ..SYNC };
        "Nightly_sync_terms", None, true, Sync { terms: 3, entries: 1, ..SYNC };
        "MC_sync_untold", Some("Durable"), false, Sync { told: false, held: false, ..SYNC };
        "MC_sync_covers_all", Some("Durable"), false, Sync { covers: false, held: false, ..SYNC };
        "MC_sync_by_place", Some("Held"), false, Sync { by_entry: false, entries: 1, ..SYNC };
        "MC_sync_two_at_once", Some("Durable"), false, Sync { in_order: false, held: false, ..SYNC };
        "MC_sync_goes_on", Some("Durable"), false, Sync { fail_stops: false, held: false, ..SYNC };
        "MC_sync_vote_early", Some("OneLeader"), false, Sync { votes_held: false, ..SYNC };
        "MC_sync_answer_early", Some("Durable"), false, Sync { appends_held: false, held: false, ..SYNC };
        "MC_sync_applies_early", Some("Held"), false, Sync { applies_held: false, ..SYNC };
        "MC_sync_acks_early", Some("Durable"), false, Sync { applies_held: false, held: false, copies: 3, ..SYNC };
        "MC_sync_says_commit", Some("Named"), false, Sync { says_own: false, ..SYNC };
        "MC_sync_barrier_early", Some("ReadsAcked"), false, Sync { barrier_applied: false, copies: 1, ..SYNC };
        "MC_sync_swapped", Some("InTurn"), false, Sync { takes_in_turn: false, ..SYNC };
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Why: no rule turned off breaks `OneOrder` alone, so nothing else would show that it can break.
    #[test]
    fn two_entries_committed_at_one_place_are_seen() {
        let (a, b) = (1 << 2 | 1, 2 << 2 | 2);
        let mut s = State::default();
        (s.nodes[0].mem.log[0], s.nodes[1].mem.log[0]) = (a, a);
        s.commit(0, 1);
        s.commit(1, 1);
        assert_eq!((s.chosen_len, s.chosen[0], s.broke), (1, a, None));
        s.nodes[2].mem.log[0] = b;
        s.commit(2, 1);
        assert_eq!(s.broke, Some("OneOrder"));
    }

    #[test]
    fn a_log_is_as_new_as_its_last_entry_s_term_and_its_length() {
        let mut r = Raft::default();
        (r.log[0], r.log[1], r.len) = (1 << 2 | 2, 3 << 2 | 1, 2);
        assert_eq!(r.newness(), (3, 2));
        assert_eq!(
            (r.place(0), r.place(1), r.place(2)),
            (Some(2), Some(1), None)
        );
        r.cut(1);
        assert_eq!((r.newness(), r.log[1]), ((1, 1), 0));
    }
}
