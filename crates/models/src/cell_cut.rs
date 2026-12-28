//! `CellCut`: a delete that a node answers "it may be done or not" (`AckStatus::Unknown`'s words for it),
//! as nodes are cut off and come back, the leader too. Who asked goes on by that answer: what it writes
//! next is not the delete's to take.
//!
//! Three nodes and one log, as Raft has it but for its messages (`CellOrder` has those): an election and
//! a copy of the leader's log to a node are one step each. One node is asked for the delete (`Core::submit`); once
//! it was answered that nobody knows, a write goes to whoever leads, or thinks that it does. A cut takes one node
//! from the others while its links stay: what was sent over one comes once the cut is over, as TCP has it.
//!
//! A delete that is in some node's log as it is given up may be done later, for whoever leads next may have
//! it: `Never` would be too much to ask (`MC_cut_never`). It does no harm. Its place is before that of whatever
//! is written after the answer, or it has none: that is `NotLate`.
//!
//! - `soon`: a node that knows no leader and hears nobody answers after `SHORT`, not `LONG` (`Node::alone`,
//!   `ALONE_MS`). In the code not so for a delete or a command. The rules below hold either way
//!   (`MC_cut_delete`).
//! - `if_deaf`: not so one that hears a peer: it may know a leader in a moment, and an owner loses its
//!   stream by such an answer.
//! - `forgets`: at a node that knows no leader, what is given up goes from its queue too (`Core::expire`).
//! - `takes`: which of the ops that a peer sends does a leader take (`Core::heard`, `Peer::Ops`)? `Young`: those that
//!   are asked for less long ago than any waits, which `CellYoung`, below, is how it knows. With `Any`, one that
//!   a cut held up on its link comes after it, and takes what was written since. With `Term`, those sent in the term
//!   that it leads, it does too: the leader never knew of the cut.
//! - `given_waits`: what was given to a leader is not answered before that time, though another leads
//!   (`Core::give`), and `copied_waits`: nor as the node starts over on a peer's files (`Core::waits_on`). The one
//!   before may take it still, and lead again.
//!
//! Not in it: a delete sent twice (`CellDecide`'s `once`), the other kinds of op, all of which
//! may be done after such an answer; one that a leader only holds, till a majority has room, it lets go of as its time is over
//! (`Core::give`). Nor who stops waiting before the node answers: a
//! client whose connection ends, or whose own time is shorter, knows of no such bound.

use crate::checker::{Case, CheckResult, Model, check_safety};

const NODES: usize = 3;
/// In ticks of the node that was asked.
const SHORT: u8 = 1;
const LONG: u8 = 2;

const BLANK: u8 = 0;
const DELETE: u8 = 1;
const WRITE: u8 = 2;

/// Of each entry, its term and what it is.
type Log = Vec<(u8, u8)>;

#[derive(Clone, PartialEq, Eq, Hash, Debug, Default)]
struct Node {
    term: u8,
    log: Log,
    /// Who leads, as far as it knows: itself, if it does.
    leader: Option<usize>,
}

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
struct State {
    nodes: [Node; NODES],
    /// The one that is cut off, and how often one was.
    cut: Option<usize>,
    cuts: u8,
    committed: Log,
    /// The delete was asked of node `at`, which waits for so long, or answered (None).
    at: Option<usize>,
    waits: Option<u8>,
    /// How long ago it was asked, answered or not.
    age: u8,
    /// It is in that node's queue, and was given to a leader once.
    queued: bool,
    sent: bool,
    /// To whom what waits was given (`Core::given`).
    given: Option<(usize, u8)>,
    /// On its way to a leader, sent in a term.
    wire: Option<(usize, u8)>,
    /// The asked node's end of that link is closed; the leader may still read what is on it.
    ended: bool,
    /// Nobody knew whether it is done, and it was not. The write began.
    unknown: bool,
    written: bool,
    /// It went on waiting though it was cut off for long enough, or was answered too soon.
    held: bool,
    early: bool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Takes {
    Any,
    Term,
    Young,
}

struct Cut {
    terms: u8,
    cuts: u8,
    soon: bool,
    if_deaf: bool,
    forgets: bool,
    takes: Takes,
    given_waits: bool,
    copied_waits: bool,
    /// What a node sends a peer may come late; or else it comes at once or never.
    wire: bool,
    /// Whether what is given up is to be in no queue (`LetsGo`), or only not late.
    lets_go: bool,
    never: bool,
    /// Whether `Soon` is to hold.
    asks_soon: bool,
}

const CUT: Cut = Cut {
    terms: 3,
    cuts: 2,
    soon: true,
    if_deaf: true,
    forgets: true,
    takes: Takes::Young,
    given_waits: true,
    copied_waits: true,
    wire: true,
    lets_go: true,
    never: false,
    asks_soon: true,
};

impl State {
    fn hear(&self, a: usize, b: usize) -> bool {
        a == b || self.cut.is_none_or(|c| c != a && c != b)
    }

    fn leads(&self, n: usize) -> bool {
        self.nodes[n].leader == Some(n)
    }

    /// `Req::Delete`'s answer with no `Done`.
    fn give_up(&mut self) {
        self.waits = None;
        self.unknown = !self.committed.iter().any(|e| e.1 == DELETE);
    }

    fn put(&mut self, n: usize, what: u8) {
        let term = self.nodes[n].term;
        self.nodes[n].log.push((term, what));
    }
}

impl Cut {
    /// It hears no peer, and knows no leader.
    fn alone(&self, s: &State, n: usize) -> bool {
        let deaf = s.cut == Some(n) || !self.if_deaf;
        s.nodes[n].leader.is_none() && deaf
    }

    /// The least time that any op waits: until then the leader takes it (`CellYoung`).
    fn least(&self) -> u8 {
        if self.soon { SHORT } else { LONG }
    }

    fn patience(&self, s: &State, n: usize) -> u8 {
        match self.soon && self.alone(s, n) {
            true => SHORT,
            false => LONG,
        }
    }

    /// `Core::give`, at the node that was asked.
    fn give(&self, s: &State, at: usize) -> Option<State> {
        let term = s.nodes[at].term;
        let to = s.nodes[at].leader?;
        let mut ns = s.clone();
        if ns.given != Some((to, term)) {
            ns.given = Some((to, term));
            ns.queued = ns.waits.is_some() && !ns.sent;
            if ns.waits.is_some() && ns.sent && !self.given_waits {
                ns.give_up();
            }
        }
        if ns.queued {
            (ns.queued, ns.sent) = (false, true);
            match to == at {
                true => ns.put(at, DELETE),
                false if self.wire => (ns.wire, ns.ended) = (Some((to, term)), false),
                false if ns.hear(at, to) && ns.leads(to) => ns.put(to, DELETE),
                false => {}
            }
        }
        (ns != *s).then_some(ns)
    }
}

impl Model for Cut {
    type State = State;

    fn init(&self) -> Vec<State> {
        let node = Node {
            term: 1,
            log: vec![(1, BLANK)],
            leader: Some(0),
        };
        vec![State {
            nodes: [node.clone(), node.clone(), node],
            cut: None,
            cuts: 0,
            committed: vec![(1, BLANK)],
            at: None,
            waits: None,
            age: 0,
            queued: false,
            sent: false,
            given: None,
            wire: None,
            ended: false,
            unknown: false,
            written: false,
            held: false,
            early: false,
        }]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        // ---- the cut ----
        match s.cut {
            Some(_) => out.push(State {
                cut: None,
                ..s.clone()
            }),
            None if s.cuts < self.cuts => out.extend((0..NODES).map(|n| State {
                cut: Some(n),
                cuts: s.cuts + 1,
                ..s.clone()
            })),
            None => {}
        }
        // ---- Raft ----
        for n in 0..NODES {
            // one that hears its leader no more, or leads and hears nobody
            if let Some(l) = s.nodes[n].leader
                && (!s.hear(n, l) || l == n && s.cut == Some(n))
            {
                let mut ns = s.clone();
                ns.nodes[n].leader = None;
                out.push(ns);
            }
            // it is voted for
            let last = |n: usize| (s.nodes[n].log.last().map(|e| e.0), s.nodes[n].log.len());
            let votes = |&v: &usize| s.hear(n, v) && last(v) <= last(n);
            let voters: Vec<usize> = (0..NODES).filter(votes).collect();
            let term = voters.iter().map(|&v| s.nodes[v].term).max().unwrap_or(0) + 1;
            if voters.len() >= 2 && term <= self.terms && !s.leads(n) {
                let mut ns = s.clone();
                for v in voters {
                    (ns.nodes[v].term, ns.nodes[v].leader) = (term, None);
                }
                ns.nodes[n].leader = Some(n);
                ns.put(n, BLANK);
                out.push(ns);
            }
            if !s.leads(n) {
                continue;
            }
            // another has its log, or is told of a newer term
            for to in (0..NODES).filter(|&to| to != n && s.hear(n, to)) {
                let mut ns = s.clone();
                if s.nodes[to].term > s.nodes[n].term {
                    (ns.nodes[n].term, ns.nodes[n].leader) = (s.nodes[to].term, None);
                } else {
                    ns.nodes[to] = s.nodes[n].clone();
                    // (it is heard on another link, and as that was made it closed the one before)
                    if s.ended && s.at == Some(to) && s.wire.is_some_and(|w| w.0 == n) {
                        ns.wire = None;
                    }
                }
                out.push(ns);
            }
            // a majority has it
            let log = &s.nodes[n].log;
            let has = |v: &&Node| v.log.starts_with(log);
            let of_its_term = log.last().is_some_and(|e| e.0 == s.nodes[n].term);
            if of_its_term
                && s.committed.len() < log.len()
                && s.nodes.iter().filter(has).count() >= 2
            {
                let mut ns = s.clone();
                ns.committed.clone_from(log);
                // it applies it, and says so, if it is who was asked (the others' word is no matter here)
                if log.iter().any(|e| e.1 == DELETE) {
                    ns.waits = None;
                }
                out.push(ns);
            }
            // the write, after the answer
            if s.unknown && !s.written {
                let mut ns = s.clone();
                ns.written = true;
                ns.put(n, WRITE);
                out.push(ns);
            }
            // what a peer sent (one that does not lead drops it)
            if let Some((to, term)) = s.wire
                && to == n
                && s.hear(n, s.at.unwrap_or(n))
            {
                let mut ns = s.clone();
                ns.wire = None;
                let takes = match self.takes {
                    Takes::Any => true,
                    Takes::Term => term == s.nodes[n].term,
                    Takes::Young => s.age < self.least(),
                };
                if takes {
                    ns.put(n, DELETE);
                }
                out.push(ns);
            }
        }
        // ---- the node that is asked ----
        let Some(at) = s.at else {
            out.extend((0..NODES).map(|n| State {
                at: Some(n),
                waits: Some(0),
                queued: true,
                given: s.nodes[n].leader.map(|l| (l, s.nodes[n].term)),
                ..s.clone()
            }));
            return;
        };
        out.extend(self.give(s, at));
        // its link to the leader ends (`Core::lost`): what is on it is lost, or read later
        if let Some((to, _)) = s.wire
            && !s.ended
        {
            for lost in [true, false] {
                let mut ns = s.clone();
                ns.ended = true;
                if lost {
                    ns.wire = None;
                }
                if ns.given.is_some_and(|g| g.0 == to) {
                    ns.given = None;
                }
                if ns.nodes[at].leader == Some(to) {
                    ns.nodes[at].leader = None;
                }
                // it closed all of them, for it starts over on a peer's files (`Node::again`)
                let mut again = ns.clone();
                again.nodes[at].leader = None;
                again.queued = false;
                if !self.copied_waits && s.waits.is_some() {
                    again.give_up();
                }
                out.extend([ns, again]);
            }
        }
        // the time goes on for what was answered too
        if s.waits.is_none() && s.age < LONG {
            out.push(State {
                age: s.age + 1,
                ..s.clone()
            });
        }
        let Some(waits) = s.waits else { return };
        // (a turn of the node gives what waits to the leader it knows, before a tick looks at the time)
        if self.give(s, at).is_some() {
            return;
        }
        if waits >= self.patience(s, at) {
            // (`Core::expire`)
            let mut ns = s.clone();
            ns.early = s.nodes[at].leader.is_none() && s.cut != Some(at) && waits < LONG;
            ns.give_up();
            if self.forgets && s.nodes[at].leader.is_none() {
                (ns.queued, ns.given) = (false, None);
            }
            out.push(ns);
        } else {
            out.push(State {
                waits: Some(waits + 1),
                age: waits + 1,
                held: waits >= SHORT && s.cut == Some(at) && s.nodes[at].leader.is_none(),
                ..s.clone()
            });
        }
    }

    fn check_inv(&self, s: &State, _: bool) -> Result<(), &'static str> {
        let place = |what| s.committed.iter().position(|e| e.1 == what);
        if let (Some(w), Some(d)) = (place(WRITE), place(DELETE))
            && w < d
        {
            return Err("NotLate");
        }
        if self.never && s.unknown && place(DELETE).is_some() {
            return Err("Never");
        }
        if s.held && self.asks_soon {
            return Err("Soon");
        }
        if s.early {
            return Err("NotEarly");
        }
        let Some(at) = s.at else { return Ok(()) };
        if self.lets_go && s.waits.is_none() && s.nodes[at].leader.is_none() && s.queued {
            return Err("LetsGo");
        }
        Ok(())
    }
}

/// `CellYoung`: how a leader knows that who asked for an op waits for it still (`Takes::Young`), though no two
/// clocks agree. Each node says what its clock has (`Said::mono`); the other keeps by how much that is ahead of its
/// own as it hears it, which is that or less. With it, it says when it will give the op up, by the leader's
/// clock (`by` in crates/cell/src/core.rs), and the leader takes it before that alone. So the time that a word was on its way makes an op
/// seem older, never younger.
///
/// - `heard_fresh`: the clock is read as the word is heard, not as the turn began, and `takes_fresh`: as the op is.
/// - `by_link`: how far ahead a peer's clock is goes with the link: after it, that machine may have started
///   again, and its clock with it.
/// - `from_asked`: the time is counted from when the op came, not from when it was given to the leader.
///
/// Not in it: clocks that run at different rates (`Core::enqueue` leaves an eighth of the time for that).
#[derive(Clone, Copy)]
struct Young {
    heard_fresh: bool,
    takes_fresh: bool,
    by_link: bool,
    from_asked: bool,
    /// The invariant that the leader takes none, to see that it does.
    none: bool,
}

const YOUNG: Young = Young {
    heard_fresh: true,
    takes_fresh: true,
    by_link: true,
    from_asked: true,
    none: false,
};

/// How long the asked node waits, and when the model ends, in true time.
const WAITS: i8 = 3;
const END: i8 = 9;

#[derive(Clone, PartialEq, Eq, Hash, Debug, Default)]
struct Clocked {
    now: i8,
    /// The leader's machine started at: its clock counts from there.
    boot: i8,
    /// What each read as its turn began.
    leader: i8,
    asked: i8,
    /// On their way: a word, an op with its last time.
    word: Option<i8>,
    op: Option<i8>,
    ahead: Option<i8>,
    /// When the op came, by the node's clock; was given to the leader; was given up.
    at: Option<i8>,
    given: bool,
    up: bool,
    taken: bool,
    late: bool,
}

impl Model for Young {
    type State = Clocked;

    fn init(&self) -> Vec<Clocked> {
        vec![Clocked::default()]
    }

    fn next(&self, s: &Clocked, out: &mut Vec<Clocked>) {
        let mut step = |to: &dyn Fn(&mut Clocked)| {
            let mut ns = s.clone();
            to(&mut ns);
            if ns != *s {
                out.push(ns);
            }
        };
        if s.now < END {
            step(&|n| n.now += 1);
        }
        step(&|n| n.leader = n.now - n.boot);
        step(&|n| n.asked = n.now);
        // (the leader says what it read, which may be older than the word)
        if s.word.is_none() {
            step(&|n| n.word = Some(n.leader));
        }
        if let Some(w) = s.word {
            let here = if self.heard_fresh { s.now } else { s.asked };
            step(&|n| (n.word, n.ahead) = (None, Some(w - here)));
        }
        if s.at.is_none() {
            step(&|n| n.at = Some(n.asked));
        }
        if let (Some(at), Some(ahead), false, false) = (s.at, s.ahead, s.given, s.up) {
            let from = if self.from_asked { at } else { s.asked };
            step(&|n| (n.given, n.op) = (true, Some(from + WAITS + ahead)));
        }
        if s.at.is_some_and(|at| s.asked >= at + WAITS) {
            step(&|n| n.up = true);
        }
        if let Some(by) = s.op {
            let here = if self.takes_fresh {
                s.now - s.boot
            } else {
                s.leader
            };
            step(&|n| {
                n.op = None;
                n.taken = here < by;
                n.late = n.taken && n.up;
            });
        }
        // the leader's machine starts again, once: what was on the link is lost with it
        if s.boot == 0 && s.now > 0 {
            step(&|n| {
                (n.boot, n.leader, n.word, n.op) = (n.now, 0, None, None);
                if self.by_link {
                    n.ahead = None;
                }
            });
        }
    }

    fn check_inv(&self, s: &Clocked, _: bool) -> Result<(), &'static str> {
        match (s.late, self.none && s.taken) {
            (true, _) => Err("Young"),
            (_, true) => Err("None"),
            _ => Ok(()),
        }
    }
}

/// `CellInTurn`: a delete of a tenant's stream has a record in the log, and who asked for it sends a write
/// without waiting for the answer. The delete's place in the order is fixed as it is accepted: the write is
/// not its to take. And none is done whose record the log refuses, as it does when the audit log is full. (A
/// delete of a tenant that is gone by then is no one's to record, and is done: that is no refusal)
///
/// `Late`: the delete is logged once its record is applied. `Both`: right after it, whatever became of it.
/// `One`: an entry is both (`op::Kind::Recorded`), and the delete is done if the record is taken.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Logs {
    Late,
    Both,
    One,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Entry {
    Record,
    Delete,
    Recorded,
    Write,
    /// Others' records: the audit log has no room for one more.
    Full,
}

#[derive(Clone, PartialEq, Eq, Hash, Debug, Default)]
struct Turns {
    deletes: bool,
    writes: bool,
    full: bool,
    /// What a node took and has not logged, in order.
    queue: Vec<Entry>,
    log: Vec<Entry>,
    applied: usize,
    recorded: bool,
    written: bool,
    took: bool,
    bare: bool,
}

impl Turns {
    fn delete(&mut self) {
        self.took |= std::mem::take(&mut self.written);
        self.bare |= !self.recorded;
    }
}

impl Model for Logs {
    type State = Turns;

    fn init(&self) -> Vec<Turns> {
        vec![Turns::default()]
    }

    fn next(&self, s: &Turns, out: &mut Vec<Turns>) {
        let mut step = |to: &dyn Fn(&mut Turns)| {
            let mut ns = s.clone();
            to(&mut ns);
            out.push(ns);
        };
        if !s.deletes {
            step(&|n| {
                n.deletes = true;
                n.queue.extend(match self {
                    Logs::Late => &[Entry::Record][..],
                    Logs::Both => &[Entry::Record, Entry::Delete],
                    Logs::One => &[Entry::Recorded],
                });
            });
        }
        // (on the same connection, after it)
        if s.deletes && !s.writes {
            step(&|n| {
                n.writes = true;
                n.queue.push(Entry::Write);
            });
        }
        if !s.full {
            step(&|n| {
                n.full = true;
                n.log.push(Entry::Full);
            });
        }
        if !s.queue.is_empty() {
            step(&|n| {
                let e = n.queue.remove(0);
                n.log.push(e);
            });
        }
        if let Some(e) = s.log.get(s.applied) {
            let room = !s.log[..s.applied].contains(&Entry::Full);
            step(&|n| {
                n.applied += 1;
                match e {
                    Entry::Record => {
                        n.recorded = room;
                        if *self == Logs::Late && room {
                            n.queue.push(Entry::Delete);
                        }
                    }
                    Entry::Delete => n.delete(),
                    Entry::Recorded => {
                        n.recorded = room;
                        if room {
                            n.delete();
                        }
                    }
                    Entry::Write => n.written = true,
                    Entry::Full => {}
                }
            });
        }
    }

    fn check_inv(&self, s: &Turns, _: bool) -> Result<(), &'static str> {
        match (s.took, s.bare) {
            (true, _) => Err("InTurn"),
            (_, true) => Err("Recorded"),
            _ => Ok(()),
        }
    }
}

/// `CellGiven`: as `CellInTurn`, over a change of leader. A node that does not lead has a delete and then a
/// write of one client, and neither is answered. It gives both to its leader, and to each that leads after it the
/// write again and the delete not (`Core::give`). What it sent the first may still be on its way as that one leads
/// again: the write, stored by the one between, is not that delete's to take.
///
/// - `term`: a leader takes what was sent in the term that it leads, and nothing else (`Core::heard`, `Peer::Ops`).
/// - `closes`: once a node has a new link from another, it reads the one before no more (`Node::link`).
/// - `clears`: what a leader took and has not logged goes as it leads in another term (`Core::give`).
///
/// Time is not in it (`CellCut` has it): all of this may pass before the delete is too late to be taken. An
/// election is one step, and what no majority has is lost by it or not.
struct Given {
    term: bool,
    closes: bool,
    clears: bool,
}

/// Of each link's messages: the term it was sent in, the link's number, and what it is.
type Sent = (u8, u8, u8);

#[derive(Clone, PartialEq, Eq, Hash, Debug, Default)]
struct Links {
    /// How much the client asked: the delete, then the write.
    asked: u8,
    /// Who leads, 0 or 1, and its term.
    leader: usize,
    term: u8,
    /// What the node goes by, and whether it gave that one all.
    given: Option<(usize, u8)>,
    queue: Vec<u8>,
    sent: bool,
    /// To each that may lead, in the order that they are read there.
    links: [Vec<Sent>; 2],
    /// What each took as it led, and has not logged.
    takes: [Vec<u8>; 2],
    link: u8,
    log: Vec<u8>,
    committed: usize,
    written: bool,
    took: bool,
}

impl Model for Given {
    type State = Links;

    fn init(&self) -> Vec<Links> {
        vec![Links {
            term: 1,
            ..Links::default()
        }]
    }

    fn next(&self, s: &Links, out: &mut Vec<Links>) {
        let mut step = |to: &dyn Fn(&mut Links)| {
            let mut ns = s.clone();
            to(&mut ns);
            out.push(ns);
        };
        if s.asked < 2 {
            step(&|n| {
                n.asked += 1;
                n.queue.push([DELETE, WRITE][s.asked as usize]);
            });
        }
        if s.term < 3 {
            for (leader, keeps) in [(0, true), (0, false), (1, true), (1, false)] {
                step(&|n| {
                    (n.leader, n.term) = (leader, s.term + 1);
                    if self.clears {
                        n.takes = Default::default();
                    }
                    if !keeps {
                        n.log.truncate(s.committed);
                    }
                });
            }
        }
        // the node learns who leads, or its link to that one breaks and is made again
        let again = |n: &mut Links| {
            n.given = Some((s.leader, s.term));
            n.queue.clear();
            if s.asked > 0 && !s.sent {
                n.queue.push(DELETE);
            }
            if s.asked > 1 && !s.written {
                n.queue.push(WRITE);
            }
        };
        if s.given != Some((s.leader, s.term)) {
            step(&again);
        } else if s.link < 2 {
            step(&|n| {
                n.link += 1;
                if self.closes {
                    n.links[s.leader].clear();
                }
                again(n);
            });
        }
        if let (Some((to, term)), Some(&op)) = (s.given, s.queue.first()) {
            step(&|n| {
                n.queue.remove(0);
                n.sent |= op == DELETE;
                n.links[to].push((term, s.link, op));
            });
        }
        // a peer reads the next of each link: one that does not lead drops it
        for to in 0..2 {
            for link in 0..=s.link {
                let Some(i) = s.links[to].iter().position(|m| m.1 == link) else {
                    continue;
                };
                step(&|n| {
                    let (term, _, op) = n.links[to].remove(i);
                    if s.leader == to && (term == s.term || !self.term) {
                        n.takes[to].push(op);
                    }
                });
            }
        }
        if !s.takes[s.leader].is_empty() {
            step(&|n| {
                let op = n.takes[s.leader].remove(0);
                n.log.push(op);
            });
        }
        if let Some(&op) = s.log.get(s.committed) {
            step(&|n| {
                n.committed += 1;
                match op {
                    WRITE => n.written = true,
                    _ => n.took |= std::mem::take(&mut n.written),
                }
            });
        }
    }

    fn check_inv(&self, s: &Links, _: bool) -> Result<(), &'static str> {
        match s.took {
            true => Err("InTurn"),
            false => Ok(()),
        }
    }
}

pub fn cases() -> Vec<Case> {
    macro_rules! cases {
        ($($name:literal, $expect:expr, $nightly:literal, $model:expr;)*) => {
            vec![$(Case {
                name: concat!("cell_cut/", $name),
                spec: match $name {
                    n if n.starts_with("MC_young") => "CellYoung",
                    n if n.starts_with("MC_turn") => "CellInTurn",
                    n if n.starts_with("MC_given") => "CellGiven",
                    _ => "CellCut",
                },
                source_file: file!(),
                expect: $expect,
                nightly: $nightly,
                run: || -> CheckResult { check_safety(&$model) },
            }),*]
        };
    }
    cases![
        "MC_cut", None, false, CUT;
        "MC_cut_delete", None, false, Cut { soon: false, asks_soon: false, ..CUT };
        "MC_cut_waits", Some("Soon"), false, Cut { soon: false, ..CUT };
        "MC_cut_hears", Some("NotEarly"), false, Cut { if_deaf: false, ..CUT };
        "MC_cut_holds", Some("LetsGo"), false, Cut { forgets: false, ..CUT };
        "MC_cut_at_once", None, false, Cut { wire: false, takes: Takes::Any, ..CUT };
        "MC_cut_queue", Some("NotLate"), false,
            Cut { wire: false, takes: Takes::Any, forgets: false, lets_go: false, ..CUT };
        "MC_cut_given", Some("NotLate"), false, Cut { given_waits: false, ..CUT };
        "MC_cut_copied", Some("NotLate"), false, Cut { copied_waits: false, ..CUT };
        "MC_cut_takes_any", Some("NotLate"), false, Cut { takes: Takes::Any, ..CUT };
        "MC_cut_takes_term", Some("NotLate"), false, Cut { takes: Takes::Term, ..CUT };
        "MC_cut_never", Some("Never"), false, Cut { never: true, ..CUT };
        "MC_young", None, false, YOUNG;
        "MC_young_taken", Some("None"), false, Young { none: true, ..YOUNG };
        "MC_young_heard_at_turn", Some("Young"), false, Young { heard_fresh: false, ..YOUNG };
        "MC_young_taken_at_turn", Some("Young"), false, Young { takes_fresh: false, ..YOUNG };
        "MC_young_old_link", Some("Young"), false, Young { by_link: false, ..YOUNG };
        "MC_young_from_given", Some("Young"), false, Young { from_asked: false, ..YOUNG };
        "MC_turn", None, false, Logs::One;
        "MC_turn_late", Some("InTurn"), false, Logs::Late;
        "MC_turn_both", Some("Recorded"), false, Logs::Both;
        "MC_given", None, false, Given { term: true, closes: true, clears: true };
        "MC_given_any_term", Some("InTurn"), false, Given { term: false, closes: true, clears: true };
        "MC_given_kept", Some("InTurn"), false, Given { term: true, closes: true, clears: false };
        "MC_given_old_link", Some("InTurn"), false, Given { term: true, closes: false, clears: true };
    ]
}
