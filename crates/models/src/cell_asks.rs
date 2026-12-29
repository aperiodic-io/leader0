//! What a node asks before it tells a reader that this is all there is (`Core::barrier`, `Node::park`,
//! `Node::wake_parked` in crates/cell; Raft calls it a read index). `CellOrder`'s barrier is one step;
//! here the question, the leader's round to a majority and the answer are steps of their own, each
//! as late as it likes: a node that is paused, a leader too, goes on where it was, and first reads
//! what came meanwhile, of one peer or another.
//!
//! A question may be asked again before it is answered. The leader has them in a queue, and once a
//! majority said of one that it still leads, all before it in the queue are answered as well (as
//! raft-rs does, `ReadOnly::advance`).
//!
//! `ReadsAcked`: what a reader is shown has all that was acknowledged before the node asked for it.
//!   - `asks`: a node asks, though it leads (off: a leader shows what it has).
//!   - `own_term`: a leader takes a question once it has committed in its own term.
//!   - `quorum`: it answers once a majority said that it still leads.
//!   - `same_term`: and only what was said in its term counts, by a node that was in none after it.
//!   - `new_name`: no two questions have one name, nor has one that is asked again its old one. (Off:
//!     what was said of the first counts for the second, and so for one that came between them)
//!   - `waits`: the node shows what it has once that is as far as the answer.

use crate::checker::{Case, CheckResult, Model, check_safety};

const NODES: usize = 3;
const TERMS: usize = 4;
const LOG: usize = 4;
/// How often it is asked in all, and by how many questions.
const NAMES: usize = 3;
const QUESTIONS: usize = 2;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default)]
struct Node {
    term: u8,
    leads: bool,
    /// The term of each entry.
    log: [u8; LOG],
    len: u8,
    commit: u8,
    /// What it asked, and what was acknowledged then; and the answer.
    asked: Option<(u8, u8)>,
    met: Option<u8>,
}

/// What a leader has of a question: its name, how far the log was committed as it took it, and who
/// said since that it leads.
type Taken = (u8, u8, u8);

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default)]
struct State {
    nodes: [Node; NODES],
    acked: u8,
    /// The question of each name, and how many of each are on their way to a leader.
    names: [Option<u8>; NAMES],
    sent: [u8; NAMES],
    questions: u8,
    /// Of the leader of each term: its queue; by name, whether it asked the others if it leads, and
    /// who said yes and is not heard yet; by question, the answers it gave, a bit for each entry.
    queue: [[Option<Taken>; NAMES]; TERMS],
    beat: [[bool; NAMES]; TERMS],
    yes: [[u8; NAMES]; TERMS],
    answers: [[u8; QUESTIONS]; TERMS],
    broke: Option<&'static str>,
}

struct Asks {
    terms: u8,
    log: u8,
    questions: u8,
    names: u8,
    asks: bool,
    own_term: bool,
    quorum: bool,
    same_term: bool,
    new_name: bool,
    waits: bool,
}

const ASKS: Asks = Asks {
    terms: 3,
    log: 2,
    questions: 2,
    names: 3,
    asks: true,
    own_term: true,
    quorum: true,
    same_term: true,
    new_name: true,
    waits: true,
};

impl Node {
    fn last(&self) -> (u8, u8) {
        let at = |i: u8| self.log[i as usize - 1];
        (self.len.checked_sub(1).map_or(0, |i| at(i + 1)), self.len)
    }
    fn put(&mut self) {
        self.log[self.len as usize] = self.term;
        self.len += 1;
    }
}

impl State {
    /// Without what can do nothing any more: a leader's queue once all are in a later term, what is
    /// said of a name nobody takes again, and answers to who has one.
    fn tidy(mut self) -> State {
        let waits = |q: usize| {
            let is = |n: &Node| n.met.is_none() && n.asked.is_some_and(|a| a.0 as usize == q);
            self.nodes.iter().any(is)
        };
        let waits = [waits(0), waits(1)];
        for t in 0..TERMS {
            let leads = self.nodes.iter().any(|n| n.leads && n.term as usize == t);
            if !leads {
                self.queue[t] = Default::default();
            }
            for x in 0..NAMES {
                let queued = self.queue[t].iter().flatten().any(|a| a.0 == x as u8);
                if !leads || !queued && self.sent[x] == 0 {
                    (self.beat[t][x], self.yes[t][x]) = (false, 0);
                }
            }
            for (a, _) in self.answers[t].iter_mut().zip(waits).filter(|a| !a.1) {
                *a = 0;
            }
        }
        self
    }

    /// The leader of term `t` answers what is named `x`, and all before it in its queue.
    fn answer(&mut self, t: usize, x: usize) {
        let queue = &mut self.queue[t];
        let is = |a: &Option<Taken>| a.is_some_and(|a| a.0 == x as u8);
        let end = queue.iter().position(is).expect("it is there");
        for a in queue[..=end].iter_mut().filter_map(Option::take) {
            let q = self.names[a.0 as usize].expect("it was asked");
            self.answers[t][q as usize] |= 1 << a.1;
        }
        queue.rotate_left(end + 1);
    }
}

impl Model for Asks {
    type State = State;

    fn init(&self) -> Vec<State> {
        // (node 0 leads, all have its first entry: which one it is makes no other run)
        let mut s = State {
            acked: 1,
            ..State::default()
        };
        for n in &mut s.nodes {
            (n.term, n.log[0], n.len, n.commit) = (1, 1, 1, 1);
        }
        s.nodes[0].leads = true;
        vec![s]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        let from = out.len();
        for n in 0..NODES {
            let me = &s.nodes[n];
            for f in (0..NODES).filter(|&f| f != n) {
                let to = &s.nodes[f];
                // Lead(n, f): with the vote of `f`
                let term = me.term + 1;
                if term < self.terms
                    && to.term < term
                    && me.last() >= to.last()
                    && me.len < self.log
                {
                    let mut ns = *s;
                    for i in [n, f] {
                        (ns.nodes[i].term, ns.nodes[i].leads) = (term, i == n);
                    }
                    ns.nodes[n].put();
                    out.push(ns);
                }
                // Replicate(n, f): and it is told so, in one step, or that it leads no more
                if me.leads {
                    let mut ns = *s;
                    match to.term <= me.term {
                        true => {
                            let end = me.last();
                            let (l, t) = (me.len as usize, &mut ns.nodes[f]);
                            (t.term, t.leads) = (me.term, false);
                            (t.log, t.len) = (me.log, me.len);
                            // (a majority has it)
                            let commit = if end.0 == me.term { l as u8 } else { me.commit };
                            t.commit = t.commit.max(me.commit);
                            ns.nodes[n].commit = commit.max(me.commit);
                            // Ack: by who leads, which knows first
                            ns.acked = ns.acked.max(ns.nodes[n].commit);
                        }
                        false => {
                            (ns.nodes[n].term, ns.nodes[n].leads) = (to.term, false);
                        }
                    }
                    out.push(ns);
                }
            }
            // Write(n)
            if me.leads && me.len < self.log {
                let mut ns = *s;
                ns.nodes[n].put();
                out.push(ns);
            }
            // Ask(n), Again(n): a leader asks itself, which is no later than any other's
            let first = me.asked.is_none() && s.questions < self.questions;
            let again = me.asked.is_some() && me.met.is_none();
            if first || again {
                let q = me.asked.map_or(s.questions, |a| a.0);
                let old = s.names.iter().position(|&x| x == Some(q));
                let new = s.names[..self.names as usize]
                    .iter()
                    .position(Option::is_none);
                let name = if self.new_name { new } else { old.or(new) };
                if let Some(name) = name.filter(|&x| s.sent[x] == 0) {
                    let mut ns = *s;
                    ns.names[name] = Some(q);
                    ns.sent[name] = 1;
                    if first {
                        ns.questions += 1;
                        ns.nodes[n].asked = Some((q, s.acked));
                        if !self.asks && me.leads {
                            ns.nodes[n].met = Some(0);
                        }
                    }
                    out.push(ns);
                }
            }
            let t = me.term as usize;
            for x in 0..self.names as usize {
                // Take(n, x)
                let own = me.commit > 0 && me.log[me.commit as usize - 1] == me.term;
                if s.sent[x] > 0 && me.leads && (own || !self.own_term) {
                    let mut ns = *s;
                    ns.sent[x] -= 1;
                    let queue = &mut ns.queue[t];
                    if !queue.iter().flatten().any(|a| a.0 == x as u8) {
                        let end = queue.iter().position(Option::is_none).expect("a name each");
                        queue[end] = Some((x as u8, me.commit, 1 << n));
                    }
                    ns.beat[t][x] = true;
                    if !self.quorum {
                        ns.answer(t, x);
                    }
                    out.push(ns);
                }
                for of in 0..TERMS {
                    // Yes(n, x): the leader of term `of` still leads, says who follows it
                    let follows = me.term as usize <= of || !self.same_term;
                    let is = me.term as usize == of && me.leads;
                    if s.beat[of][x] && follows && !is && s.yes[of][x] >> n & 1 == 0 {
                        let mut ns = *s;
                        ns.yes[of][x] |= 1 << n;
                        if (me.term as usize) < of {
                            (ns.nodes[n].term, ns.nodes[n].leads) = (of as u8, false);
                        }
                        out.push(ns);
                    }
                    // Met(n, q): the answer comes
                    let Some((q, _)) = me.asked.filter(|_| me.met.is_none() && x == 0) else {
                        continue;
                    };
                    for idx in 0..=self.log {
                        if s.answers[of][q as usize] >> idx & 1 == 1 && me.term as usize <= of {
                            let mut ns = *s;
                            ns.nodes[n].met = Some(idx);
                            out.push(ns);
                        }
                    }
                }
                // Hear(n, x, f)
                for f in (0..NODES).filter(|&f| me.leads && s.yes[t][x] >> f & 1 == 1) {
                    let mut ns = *s;
                    ns.yes[t][x] &= !(1 << f);
                    let taken = ns.queue[t].iter_mut().flatten().find(|a| a.0 == x as u8);
                    if let Some(a) = taken {
                        a.2 |= 1 << f;
                        if a.2.count_ones() as usize > NODES / 2 {
                            ns.answer(t, x);
                        }
                    }
                    out.push(ns);
                }
            }
            // Show(n)
            if let (Some((_, had)), Some(idx)) = (me.asked, me.met)
                && (me.commit >= idx || !self.waits)
            {
                let mut ns = *s;
                (ns.nodes[n].asked, ns.nodes[n].met) = (None, None);
                if me.commit < had {
                    ns.broke = Some("ReadsAcked");
                }
                out.push(ns);
            }
        }
        for s in &mut out[from..] {
            *s = s.tidy();
        }
    }

    fn check_inv(&self, s: &State, _: bool) -> Result<(), &'static str> {
        s.broke.map_or(Ok(()), Err)
    }
}

macro_rules! cases {
    ($($name:literal, $expect:expr, $nightly:literal, $model:expr;)*) => {
        vec![$(Case {
            name: concat!("cell_asks/", $name),
            spec: "CellAsks",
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
        "MC_asks", None, false, ASKS;
        "MC_asks_once", None, false, Asks { log: 3, questions: 1, names: 1, ..ASKS };
        "Nightly_asks", None, true, Asks { log: 3, ..ASKS };
        "MC_asks_leader_alone", Some("ReadsAcked"), false, Asks { asks: false, ..ASKS };
        "MC_asks_early", Some("ReadsAcked"), false, Asks { log: 3, questions: 1, names: 1, own_term: false, ..ASKS };
        "MC_asks_no_quorum", Some("ReadsAcked"), false, Asks { quorum: false, ..ASKS };
        "MC_asks_any_term", Some("ReadsAcked"), false, Asks { same_term: false, ..ASKS };
        "MC_asks_one_name", Some("ReadsAcked"), false, Asks { new_name: false, ..ASKS };
        "MC_asks_shown_at_once", Some("ReadsAcked"), false, Asks { waits: false, ..ASKS };
    }
}
