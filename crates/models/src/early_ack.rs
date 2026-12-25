//! EarlyAck: an append acknowledged once any `copies` of its stream's nodes hold it on stable
//! storage, the node that accepted it (the origin) one of them or not. Modelled before it is
//! built: the code acknowledges only with the origin's own copy durable (`Fanout::try_quorum`'s
//! `mine`, crates/cluster/src/node/replicate.rs), so a stalled disk at the origin stalls every
//! append it accepts though two peers hold them. This is the origin's side: what it owes for a
//! batch it acknowledged and has not written. The copies themselves, retries through other nodes,
//! dedup and contested identities are `Replication`'s (mesh_a.rs, `mesh/MC_any_*`); the lists of
//! nodes a copy counts by are `Placement`'s (mesh_b.rs, `mesh/MC_any_move*`).
//!
//! Node 0 is the origin, the others its peers. Each batch is a writer log of its own. The actions
//! and the code they are (what is not built yet is said by its rule):
//! - `Submit(b)`: a client's append, or its retry of the same bytes, at the origin
//!   (`Node::append_waiting`): one it does not hold is queued to its log (`begin_local`) and sent
//!   to every peer; one it holds durable is sent again.
//! - `Commit`: the origin's log writes the first batch queued and fsyncs it. A stalled disk is
//!   `Commit` not taken.
//! - `Fail`: that write fails (`Node::local_failed`).
//! - `Receive(b, p)`, `Drop(b, p)`: a peer stores the batch and records the origin as holding it
//!   (`Node::replicate`, `acked_by`: RepairSkip's `from_b`). `Answer(b, p)`: its answer arrives
//!   (one lost is one that never does), maybe after the peer lost its disk and came back.
//! - `Ack(b)`: `Fanout::try_quorum`.
//! - `Crash`, `Restart`: the origin, what it queued logged or not.
//! - `Lose(p)`: a peer's disk lost, the peer back empty.
//! - `Repair(p, b)`: the origin takes a batch from a peer that names it (`repair_peer`): not one
//!   the peer recorded the origin as holding. `RepairPeer(p, b)`: a peer takes one.
//! - `Hear(p)`: a restarted origin has followed the peer's log to its end. `Tell(p)`: a peer back
//!   empty tells the origin its new incarnation (`Node::asker`); `Follow(p, q)`: it followed the
//!   log of `q` to its end, one node after another in any order (`follow_peers`).
//! - `Move`, `Settle`: with `moves`, the list of nodes {0, 1, 2} becomes {0, 2, 3}, and the origin
//!   goes by the new one alone once node 3, which gained the stream, followed every other node
//!   since the change (Placement's `settle_waits`).
//! - `Read`: a read at the origin that says there is nothing more.
//!
//! The rules, each a switch, and a config that turns it off fails:
//! - `two_domains`: the copies counted are in `copies` failure domains (`domain_bits`).
//! - `fences`: a write that failed at the origin fences it, its batch acknowledged or not: it
//!   takes and logs nothing more till it restarts. Otherwise (`Fences::Never`, and
//!   `Fences::Unacked`: only for a batch not acknowledged yet) its peers, which recorded it as
//!   holding the batch, never name it to its repair (`Hidden`); and what it logs past the failed
//!   write is cut by its next recovery, though it was served and counted as a copy
//!   (`ServedStays`).
//! - `catch_up`: a restarted origin answers no read with nothing more till it followed the logs of
//!   `hears` of its peers, `nodes - copies`: any so many hold every batch it acknowledged without
//!   its own copy. With fewer, or none, a writer reads on it less than it was told is stored.
//! - `judge_waits`: nor does it take an append meanwhile. Otherwise a retry of an acknowledged
//!   batch is new there: its events are judged again by a dedup window that knows of no
//!   acknowledgement, and kept again where the batch its peers hold dropped them.
//! - `wiped_silent`: a peer back empty is none of `hears` till it followed every other node's log.
//! - `gained_silent`: nor is a node the list gained, till it did. (`hears` counts the nodes of the
//!   newest list: one of them that is not silent holds what was acknowledged by the list before.)
//! - `voids_confirms`: the origin counts no confirmation of an incarnation of a peer it knows is
//!   over. Otherwise a peer that lost its disk after it confirmed, and followed every log before
//!   the other peers' copies came, is counted, and heard after a restart as one that holds the
//!   batch.
//! - `by_incarnation`: nor one that arrives later: an answer counts by the incarnation it is of,
//!   and erasing what came before the origin was told is not enough.
//! - `tells_first`: a peer back empty tells every node its incarnation before it follows any.
//!   Otherwise (told as it follows the origin) it follows the others first, and what they store
//!   after that is acknowledged with its confirmation from before.
//! - `Read::Waits` or `Read::Memory`: a read at the origin that would say nothing more while a
//!   batch acknowledged here is not written waits for the write (refused if it does not come), or
//!   is served that batch from memory. `Read::Now` misses it. `Read::MemoryAny` serves what is queued and
//!   not acknowledged too, which a crash takes back.
//! - `bounded`: a batch is acknowledged ahead of the origin's write only with room for it among
//!   `room` such batches (the code's `tail`, `inflight_bytes`); without room the ack waits for the
//!   write, as every ack did. Otherwise a stalled disk grows what the origin holds without bound.
//!
//! Invariants: `AckedSurvive` (an acknowledged batch has a copy), `AckedInCopiesDomains` (with no
//! disk lost it has `copies`, in as many domains), `ReadsAcked` (a read at the origin that says
//! nothing more has every batch the origin acknowledged, before a restart or since),
//! `RetryKnown` (a retry of an acknowledged batch is not taken as new), `ServedStays` (what a
//! reader was served has a copy), `Hidden` (no batch the origin lacks is hidden from its repair for good),
//! `MemoryBounded` (at most `room` batches acknowledged and not written), `CatchesUp` (a restarted
//! origin has `hears` peers it can follow to their ends, whatever they recorded of it: it is not
//! held from answering for good while no peer is down; one back empty or gained follows the others
//! in the end).
//!
//! Left out: the origin's own disk lost (a node back empty is `Replication`'s and
//! `take_fences`'s), more than one origin, retention and deletes; two disks lost, of two copies;
//! the lists each other node goes by (`Placement`'s). A node with write caching keeps the own-copy
//! rule: this one is not for it.

use crate::checker::{Case, Model, check_safety};

const N: usize = 5;
const B: usize = 3;

/// The origin's copy of a batch.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Own {
    None,
    Queued,
    Durable,
    /// Its write failed: held by no one here, and no longer queued.
    Failed,
}

impl Own {
    /// Counts as a copy, and is read.
    fn held(self) -> bool {
        self == Own::Durable
    }
}

/// What a read at the origin does about a batch acknowledged and not written there.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Read {
    Now,
    Waits,
    Memory,
    MemoryAny,
}

/// When a write that failed at the origin fences it.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Fences {
    Always,
    /// Only if its batch is not acknowledged yet.
    Unacked,
    Never,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct State {
    own: [Own; B],
    /// Batches the origin logged past a write that failed: its recovery cuts them.
    past: u8,
    /// By peer: the batches it holds.
    synced: [u8; N],
    /// Bits `b * N + p`: replicates on the way, of this start of the origin and of those before.
    sent: u16,
    sent_before: u16,
    /// The same bits: answers on the way to this start of the origin, and those it has; of the
    /// peer's incarnation now, and of one that lost its disk since.
    answers: u16,
    confirmed: u16,
    answers_old: u16,
    confirmed_old: u16,
    /// The same bits: the peers that recorded the origin, as it started now, as holding it.
    recorded: u16,
    /// Appends a client waits for.
    open: u8,
    acked: u8,
    /// Acknowledged since the origin started: what it knows, in memory.
    acked_here: u8,
    up: bool,
    fenced: bool,
    /// The peers it followed since it started, and whether that is enough (`catch_up`).
    heard: u8,
    caught_up: bool,
    /// Peers back empty, or gained by the list, that did not follow every other node's log since;
    /// those whose incarnation the origin knows; and the nodes each followed.
    wiped: u8,
    told: u8,
    followed: [u8; N],
    /// 0: the list before; 1: the new one taken, both in force; 2: settled, the new one alone.
    list: u8,
    sends: [u8; B],
    crashes: u8,
    losses: u8,
    fails: u8,
    /// Ghosts: batches a reader at the origin was served; acknowledged ones it took as new.
    served: u8,
    retaken: u8,
}

#[derive(Clone, Copy)]
struct EarlyAck {
    nodes: usize,
    batches: usize,
    copies: u32,
    /// Each node's failure domain.
    domains: [u8; N],
    max_sends: u8,
    max_crashes: u8,
    max_losses: u8,
    max_fails: u8,
    /// The origin's own copy is one of the copies (the code before).
    own_copy: bool,
    two_domains: bool,
    fences: Fences,
    catch_up: bool,
    hears: u32,
    judge_waits: bool,
    wiped_silent: bool,
    gained_silent: bool,
    voids_confirms: bool,
    by_incarnation: bool,
    tells_first: bool,
    read: Read,
    bounded: bool,
    room: u32,
    /// The list changes ({0, 1, 2} to {0, 2, 3}).
    moves: bool,
    /// Check `Hidden`.
    hidden: bool,
}

/// Every rule on: three nodes, two copies, one peer's disk lost, one crash, one failed write.
const RULES: EarlyAck = EarlyAck {
    nodes: 3,
    batches: 2,
    copies: 2,
    domains: [0, 1, 2, 3, 4],
    max_sends: 1,
    max_crashes: 1,
    max_losses: 1,
    max_fails: 1,
    own_copy: false,
    two_domains: true,
    fences: Fences::Always,
    catch_up: true,
    hears: 1,
    judge_waits: true,
    wiped_silent: true,
    gained_silent: true,
    voids_confirms: true,
    by_incarnation: true,
    tells_first: true,
    read: Read::Waits,
    bounded: true,
    room: 1,
    moves: false,
    hidden: true,
};

fn at(b: usize, p: usize) -> u16 {
    1 << (b * N + p)
}

/// Peer `p`'s bits.
fn of(p: usize) -> u16 {
    (0..B).fold(0, |m, b| m | at(b, p))
}

/// The node the list gains, and the lists before and after.
const GAINED: usize = 3;
const LISTS: [u8; 2] = [0b0111, 0b1101];

impl EarlyAck {
    fn peers(&self) -> std::ops::Range<usize> {
        1..self.nodes
    }

    /// The lists in force at the origin, each as the nodes it names; the newest is the last.
    fn lists(&self, s: &State) -> &'static [u8] {
        match (self.moves, s.list) {
            (false, _) => &[0xff],
            (true, 0) => &LISTS[..1],
            (true, 1) => &LISTS,
            (true, _) => &LISTS[1..],
        }
    }

    /// Peer `p` says nothing a restarted origin may count.
    fn silent(&self, s: &State, p: usize) -> bool {
        let gained = self.moves && p == GAINED && s.losses == 0;
        let rule = match gained {
            true => self.gained_silent,
            false => self.wiped_silent,
        };
        rule && s.wiped & (1 << p) != 0
    }

    /// The origin learns that peer `p`'s incarnation before is over.
    fn tell(&self, ns: &mut State, p: usize) {
        ns.told |= 1 << p;
        if self.voids_confirms {
            ns.confirmed_old &= !of(p);
        }
    }

    fn ids(&self) -> std::ops::Range<usize> {
        0..self.batches
    }

    fn holds(s: &State, p: usize) -> u8 {
        s.synced[p]
    }

    /// The batches the origin holds in its log.
    fn own_held(&self, s: &State) -> u8 {
        self.ids()
            .filter(|&b| s.own[b].held())
            .fold(0, |m, b| m | 1 << b)
    }

    fn queued(&self, s: &State) -> u8 {
        self.ids()
            .filter(|&b| s.own[b] == Own::Queued)
            .fold(0, |m, b| m | 1 << b)
    }

    /// How many batches acknowledged here wait in memory for their write.
    fn ahead(&self, s: &State) -> u32 {
        (s.acked_here & self.queued(s)).count_ones()
    }

    /// Batches acknowledged here whose write is queued, or failed.
    fn owed(&self, s: &State) -> u8 {
        s.acked_here & !self.own_held(s)
    }

    /// The copies on `nodes`, by failure domain (`two_domains`) or by node.
    fn count(&self, nodes: impl Iterator<Item = usize>, by_domain: bool) -> u32 {
        nodes
            .map(|n| match by_domain {
                true => self.domains[n],
                false => n as u8,
            })
            .fold(0u8, |m, d| m | 1 << d)
            .count_ones()
    }

    /// `Fanout::try_quorum`, with room if the origin's own copy is not written yet.
    fn acks(&self, s: &State, b: usize) -> bool {
        let own = s.own[b].held();
        let ahead = !self.own_copy && (!self.bounded || self.ahead(s) < self.room);
        let got = s.confirmed | s.confirmed_old;
        let copies = |list: u8| {
            let peers = self.peers().filter(move |&p| got & at(b, p) != 0);
            let on = peers.chain(own.then_some(0));
            self.count(on.filter(move |&n| list & (1 << n) != 0), self.two_domains)
        };
        s.up && s.open & (1 << b) != 0
            && (own || ahead)
            && self.lists(s).iter().all(|&l| copies(l) >= self.copies)
    }

    /// The batches a read at the origin has, if it says there is nothing more after them.
    fn answers(&self, s: &State) -> Option<u8> {
        if !s.up || self.catch_up && !s.caught_up {
            return None;
        }
        let (held, owed, queued) = (self.own_held(s), self.owed(s), self.queued(s));
        match self.read {
            Read::Now => Some(held),
            Read::Waits => (owed == 0).then_some(held),
            // (one whose write failed is in memory no more: the node is fenced)
            Read::Memory => (owed & !queued == 0).then_some(held | owed),
            Read::MemoryAny => (owed & !queued == 0).then_some(held | queued),
        }
    }

    /// Peer `p` names batch `b` to the origin's repair (`Node::acked_whole`).
    fn names(s: &State, p: usize, b: usize) -> bool {
        Self::holds(s, p) & (1 << b) != 0 && s.recorded & at(b, p) == 0
    }

    /// The origin stops: `kept`, whether what it queued reached its log.
    fn crash(&self, s: &State, kept: bool) -> State {
        let mut ns = *s;
        for b in self.ids() {
            ns.own[b] = match s.own[b] {
                Own::Queued if kept && !s.fenced => Own::Durable,
                Own::Durable if s.past & (1 << b) == 0 => Own::Durable,
                _ => Own::None,
            };
        }
        (ns.past, ns.up, ns.fenced) = (0, false, false);
        (ns.open, ns.acked_here, ns.recorded) = (0, 0, 0);
        (ns.answers, ns.confirmed, ns.answers_old, ns.confirmed_old) = (0, 0, 0, 0);
        (ns.heard, ns.caught_up) = (0, false);
        ns.sent_before |= s.sent;
        ns.sent = 0;
        ns
    }

    fn origin_steps(&self, s: &State, out: &mut Vec<State>) {
        // (past a failed write, if the node went on: cut by its recovery)
        let log = |ns: &mut State, b: usize| {
            ns.own[b] = Own::Durable;
            if s.own.contains(&Own::Failed) {
                ns.past |= 1 << b;
            }
        };
        for b in self.ids() {
            let bit = 1u8 << b;
            // Submit(b): the batches first sent in order
            let judges = !self.judge_waits || !self.catch_up || s.caught_up;
            let first = b == 0 || s.sends[b - 1] > 0;
            if !s.fenced
                && s.sends[b] < self.max_sends
                && first
                && judges
                && s.own[b] != Own::Queued
            {
                let mut ns = *s;
                ns.sends[b] += 1;
                if !s.own[b].held() {
                    ns.own[b] = Own::Queued;
                    ns.retaken |= s.acked & bit;
                }
                ns.open |= bit;
                for p in self.peers() {
                    let sent_to = self.lists(s).iter().any(|l| l & (1 << p) != 0);
                    ns.sent |= if sent_to { at(b, p) } else { 0 };
                    // (an answer is to the append it was sent for)
                    ns.answers &= !at(b, p);
                    ns.confirmed &= !at(b, p);
                    ns.answers_old &= !at(b, p);
                    ns.confirmed_old &= !at(b, p);
                }
                out.push(ns);
            }
            // Ack(b)
            if self.acks(s, b) {
                let mut ns = *s;
                ns.open &= !bit;
                ns.acked |= bit;
                ns.acked_here |= bit;
                out.push(ns);
            }
            // Repair(p, b)
            for p in self.peers() {
                let lacks = matches!(s.own[b], Own::None | Own::Failed);
                if !s.fenced && lacks && Self::names(s, p, b) {
                    let mut ns = *s;
                    ns.own[b] = Own::None;
                    log(&mut ns, b);
                    out.push(ns);
                }
            }
        }
        // Commit and Fail, of the first batch queued
        let queued = self.ids().find(|&b| s.own[b] == Own::Queued);
        if let Some(b) = queued.filter(|_| !s.fenced) {
            let mut ns = *s;
            log(&mut ns, b);
            out.push(ns);
        }
        if let Some(b) = queued.filter(|_| s.fails < self.max_fails && !s.fenced) {
            let mut ns = *s;
            ns.fails += 1;
            ns.own[b] = Own::Failed;
            ns.fenced = match self.fences {
                Fences::Always => true,
                Fences::Unacked => s.acked_here & (1 << b) == 0,
                Fences::Never => false,
            };
            out.push(ns);
        }
        // Hear(p)
        for p in self.peers() {
            let newest = self.lists(s).last().is_some_and(|l| l & (1 << p) != 0);
            let counts = newest && !self.silent(s, p);
            let followed = Self::holds(s, p) & !self.own_held(s) == 0;
            if !s.caught_up && !s.fenced && counts && followed && s.heard & (1 << p) == 0 {
                let mut ns = *s;
                ns.heard |= 1 << p;
                ns.caught_up = ns.heard.count_ones() >= self.hears;
                if ns.caught_up {
                    ns.heard = 0; // (read no more)
                }
                out.push(ns);
            }
        }
        // Move, Settle
        if self.moves && (s.list == 0 || s.list == 1 && s.wiped & (1 << GAINED) == 0) {
            let mut ns = *s;
            ns.list += 1;
            // (whom it heard, it heard by the list before)
            ns.heard = 0;
            out.push(ns);
        }
        // Read
        if let Some(has) = self.answers(s) {
            let mut ns = *s;
            ns.served |= has;
            out.push(ns);
        }
        // Crash: a fenced node is restarted, whatever crashes are left
        if s.fenced || s.crashes < self.max_crashes {
            for kept in [false, true] {
                let mut ns = self.crash(s, kept);
                ns.crashes += u8::from(!s.fenced);
                out.push(ns);
            }
        }
    }

    fn peer_steps(&self, s: &State, p: usize, out: &mut Vec<State>) {
        for b in self.ids() {
            let (bit, m) = (1u8 << b, at(b, p));
            // Receive(b, p), and Drop(b, p)
            if s.sent & m != 0 {
                let mut ns = *s;
                ns.sent &= !m;
                out.push(ns);
                ns.synced[p] |= bit;
                ns.recorded |= m;
                ns.answers |= m;
                out.push(ns);
            }
            // Answer(b, p)
            if s.answers & m != 0 {
                let mut ns = *s;
                ns.answers &= !m;
                ns.confirmed |= m;
                out.push(ns);
            }
            if s.answers_old & m != 0 {
                let mut ns = *s;
                ns.answers_old &= !m;
                let over = s.told & (1 << p) != 0 && self.voids_confirms && self.by_incarnation;
                ns.confirmed_old |= if over { 0 } else { m };
                out.push(ns);
            }
            // (one of a start before: recorded as of that start, which says nothing of this)
            if s.sent_before & m != 0 {
                let mut ns = *s;
                ns.sent_before &= !m;
                out.push(ns);
                ns.synced[p] |= bit;
                out.push(ns);
            }
            // RepairPeer(p, b)
            let origin = s.up && s.own[b].held();
            let other = self.peers().any(|q| q != p && Self::holds(s, q) & bit != 0);
            let named = s.list > 0 || !self.moves || p != GAINED;
            if named && Self::holds(s, p) & bit == 0 && (origin || other) {
                let mut ns = *s;
                ns.synced[p] |= bit;
                out.push(ns);
            }
        }
        // Lose(p)
        if s.losses < self.max_losses {
            let mut ns = *s;
            ns.losses += 1;
            ns.synced[p] = 0;
            ns.wiped |= 1 << p;
            ns.told &= !(1 << p);
            ns.followed[p] = 0;
            ns.recorded &= !of(p);
            ns.answers_old |= s.answers & of(p);
            ns.confirmed_old |= s.confirmed & of(p);
            ns.answers &= !of(p);
            ns.confirmed &= !of(p);
            out.push(ns);
        }
        // Tell(p), Follow(p, q)
        let told = s.told & (1 << p) != 0;
        if s.wiped & (1 << p) != 0 && s.up && self.tells_first && !told {
            let mut ns = *s;
            self.tell(&mut ns, p);
            out.push(ns);
        }
        let begun = !self.moves || p != GAINED || s.list > 0;
        if s.wiped & (1 << p) != 0 && begun && (told || !self.tells_first) {
            for q in (0..self.nodes).filter(|&q| q != p && s.followed[p] & (1 << q) == 0) {
                let (up, holds) = match q {
                    0 => (s.up, self.own_held(s)),
                    q => (true, Self::holds(s, q)),
                };
                if up && holds & !Self::holds(s, p) == 0 {
                    let mut ns = *s;
                    ns.followed[p] |= 1 << q;
                    if q == 0 {
                        self.tell(&mut ns, p);
                    }
                    if ns.followed[p].count_ones() as usize == self.nodes - 1 {
                        ns.wiped &= !(1 << p);
                        ns.followed[p] = 0;
                    }
                    out.push(ns);
                }
            }
        }
    }

    fn copies_of(&self, s: &State, b: usize) -> u32 {
        let on = |n: &usize| match n {
            0 => s.own[b].held(),
            p => Self::holds(s, *p) & (1 << b) != 0,
        };
        self.count((0..self.nodes).filter(on), true)
    }
}

impl Model for EarlyAck {
    type State = State;

    fn init(&self) -> Vec<State> {
        vec![State {
            own: [Own::None; B],
            past: 0,
            synced: [0; N],
            sent: 0,
            sent_before: 0,
            answers: 0,
            confirmed: 0,
            answers_old: 0,
            confirmed_old: 0,
            recorded: 0,
            open: 0,
            acked: 0,
            acked_here: 0,
            up: true,
            fenced: false,
            heard: 0,
            caught_up: true,
            // (a node the list gains has confirmed nothing before)
            wiped: u8::from(self.moves) << GAINED,
            told: u8::from(self.moves) << GAINED,
            followed: [0; N],
            list: 0,
            sends: [0; B],
            crashes: 0,
            losses: 0,
            fails: 0,
            served: 0,
            retaken: 0,
        }]
    }

    /// Forgets what nothing reads: answers to an append its client has the ack of, and that a
    /// batch was served once it is acknowledged (`AckedSurvive` asks as much of it). With no disk
    /// left to lose, an answer on the way has arrived: only the ack reads it, a step of its own.
    fn canonicalize(&self, mut s: State) -> State {
        for b in self.ids().filter(|&b| s.open & (1 << b) == 0) {
            let row = !(((1 << N) - 1) << (b * N));
            s.answers &= row;
            s.confirmed &= row;
            s.answers_old &= row;
            s.confirmed_old &= row;
        }
        if s.losses >= self.max_losses {
            s.confirmed |= s.answers;
            s.answers = 0;
        }
        s.served &= !s.acked;
        s
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        match s.up {
            true => self.origin_steps(s, out),
            false => out.push(State { up: true, ..*s }), // Restart
        }
        for p in self.peers() {
            self.peer_steps(s, p, out);
        }
    }

    fn check_inv(&self, s: &State, _has_next: bool) -> Result<(), &'static str> {
        if self.ahead(s) > self.room {
            return Err("MemoryBounded");
        }
        if s.retaken != 0 {
            return Err("RetryKnown");
        }
        if self.answers(s).is_some_and(|has| s.acked & !has != 0) {
            return Err("ReadsAcked");
        }
        if s.up && !s.fenced && self.catch_up && !s.caught_up {
            let follows = |p: &usize| {
                let lacks = |b: &usize| Self::holds(s, *p) & (1 << b) != 0 && !s.own[*b].held();
                self.lists(s).last().is_some_and(|l| l & (1 << p) != 0)
                    && self.ids().filter(lacks).all(|b| {
                        s.own[b] == Own::Queued || self.peers().any(|q| Self::names(s, q, b))
                    })
            };
            if (self.peers().filter(follows).count() as u32) < self.hears {
                return Err("CatchesUp");
            }
        }
        for b in self.ids() {
            let (bit, copies) = (1u8 << b, self.copies_of(s, b));
            if s.acked & bit != 0 && copies == 0 {
                return Err("AckedSurvive");
            }
            if s.acked & bit != 0 && s.losses == 0 && copies < self.copies {
                return Err("AckedInCopiesDomains");
            }
            if s.served & bit != 0 && copies == 0 && s.losses == 0 {
                return Err("ServedStays");
            }
            // (held by a peer, each that holds it sure the origin does, and no retry left)
            let holders = || self.peers().filter(|&p| Self::holds(s, p) & bit != 0);
            let lacks = matches!(s.own[b], Own::None | Own::Failed);
            if self.hidden
                && s.up
                && !s.fenced
                && lacks
                && holders().count() == self.nodes - 1
                && !holders().any(|p| Self::names(s, p, b))
            {
                return Err("Hidden");
            }
        }
        Ok(())
    }
}

/// The code before: the origin's own copy one of the copies, and none of the rules the ack ahead
/// of it needs (what it acknowledged is on its disk, so a restart has nothing to catch up on).
const BEFORE: EarlyAck = EarlyAck {
    own_copy: true,
    catch_up: false,
    judge_waits: false,
    read: Read::Now,
    ..RULES
};

/// One batch sent up to three times, two crashes.
const RETRY: EarlyAck = EarlyAck {
    batches: 1,
    max_sends: 3,
    max_crashes: 2,
    ..RULES
};

/// The two peers in one failure domain.
const SHARED: EarlyAck = EarlyAck {
    domains: [0, 1, 1, 3, 4],
    ..RULES
};

/// Five nodes, two copies: three peers to hear.
const FIVE: EarlyAck = EarlyAck {
    nodes: 5,
    batches: 1,
    max_losses: 0,
    hears: 3,
    ..RULES
};

/// Four nodes, two peers of them in one failure domain: an ack ahead of the origin's write needs
/// the third.
const MIXED: EarlyAck = EarlyAck {
    nodes: 4,
    batches: 1,
    domains: [0, 1, 1, 2, 4],
    hears: 2,
    ..RULES
};

/// The list of nodes changes, the stream gained by node 3.
const MOVES: EarlyAck = EarlyAck {
    nodes: 4,
    batches: 1,
    moves: true,
    max_losses: 0,
    ..RULES
};

macro_rules! case {
    ($name:literal, $expect:expr, $nightly:literal, $base:ident { $($f:ident: $v:expr),* }) => {
        Case {
            name: concat!("early_ack/", $name),
            spec: "EarlyAck",
            source_file: file!(),
            expect: $expect,
            nightly: $nightly,
            #[allow(clippy::needless_update)]
            run: || check_safety(&EarlyAck { $($f: $v,)* ..$base }),
        }
    };
}

pub fn cases() -> Vec<Case> {
    let reads = Some("ReadsAcked");
    let domains = Some("AckedInCopiesDomains");
    vec![
        case!("MC_early", None, false, RULES {}),
        case!("MC_early_memory", None, false, RULES { read: Read::Memory }),
        case!("MC_early_retry", None, false, RETRY {}),
        case!("MC_early_shared_domain", None, false, SHARED {}),
        case!("MC_early_five", None, false, FIVE {}),
        case!("MC_early_own_copy", None, false, BEFORE {}),
        case!(
            "MC_early_one_domain",
            domains,
            false,
            SHARED { two_domains: false }
        ),
        case!(
            "MC_early_unfenced",
            Some("Hidden"),
            false,
            RULES {
                fences: Fences::Never
            }
        ),
        case!(
            "MC_early_unfenced_logs_on",
            Some("ServedStays"),
            false,
            RULES {
                fences: Fences::Never,
                hidden: false
            }
        ),
        case!(
            "MC_early_no_catch_up",
            reads,
            false,
            RULES { catch_up: false }
        ),
        case!(
            "MC_early_judges_first",
            Some("RetryKnown"),
            false,
            RETRY { judge_waits: false }
        ),
        case!(
            "MC_early_hears_wiped",
            reads,
            false,
            RULES {
                wiped_silent: false
            }
        ),
        case!(
            "MC_early_counts_stale",
            reads,
            false,
            RULES {
                voids_confirms: false
            }
        ),
        case!(
            "MC_early_unfenced_acked",
            Some("Hidden"),
            false,
            RULES {
                fences: Fences::Unacked
            }
        ),
        case!(
            "MC_early_voids_once",
            reads,
            false,
            RULES {
                by_incarnation: false
            }
        ),
        case!(
            "MC_early_tells_last",
            reads,
            false,
            RULES { tells_first: false }
        ),
        case!("MC_early_mixed_domains", None, false, MIXED {}),
        case!("MC_early_moves", None, false, MOVES {}),
        case!(
            "MC_early_moves_lost_disk",
            None,
            false,
            MOVES { max_losses: 1 }
        ),
        case!(
            "MC_early_hears_gained",
            reads,
            false,
            MOVES {
                gained_silent: false
            }
        ),
        case!("MC_early_five_short", reads, false, FIVE { hears: 2 }),
        case!(
            "MC_early_reads_now",
            reads,
            false,
            RULES { read: Read::Now }
        ),
        case!(
            "MC_early_reads_queued",
            Some("ServedStays"),
            false,
            RULES {
                read: Read::MemoryAny
            }
        ),
        case!(
            "MC_early_unbounded",
            Some("MemoryBounded"),
            false,
            RULES { bounded: false }
        ),
        case!("Nightly_early", None, true, RULES { max_sends: 2 }),
        case!(
            "Nightly_early_three",
            None,
            true,
            RULES {
                batches: 3,
                room: 2,
                max_losses: 0
            }
        ),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The state after the steps from `s` that each `want` picks, one by one.
    fn after(m: &EarlyAck, wants: &[fn(&State) -> bool]) -> State {
        wants.iter().fold(m.init()[0], |s, want| {
            let mut out = vec![];
            m.next(&s, &mut out);
            out.into_iter().find(want).expect("the step")
        })
    }

    /// Why: a model whose acks all wait for the origin's write would hold every invariant and say
    /// nothing. With the origin's write queued and both peers' copies confirmed, the ack is given
    /// with the rule, and not by the code before it; with one peer's, by neither.
    #[test]
    fn two_peers_acknowledge_a_batch_the_origin_has_not_written() {
        let one: &[fn(&State) -> bool] = &[
            |s| s.open == 1,
            |s| s.answers == at(0, 1),
            |s| s.confirmed == at(0, 1),
        ];
        let two: &[fn(&State) -> bool] = &[
            one[0],
            one[1],
            one[2],
            |s| s.answers == at(0, 2),
            |s| s.confirmed == at(0, 1) | at(0, 2),
        ];
        for (m, acks) in [(RULES, true), (BEFORE, false)] {
            assert!(!m.acks(&after(&m, one), 0));
            let s = after(&m, two);
            assert_eq!(s.own[0], Own::Queued);
            assert_eq!(m.acks(&s, 0), acks);
        }
        // (nor two in one domain)
        assert!(!SHARED.acks(&after(&SHARED, two), 0));
    }

    /// Why (the diff's mutants, caught only where the model's configs run): each config whose
    /// states a debug build searches in a moment holds or fails as it says.
    #[test]
    fn the_small_configs_hold_and_fail_as_each_says() {
        let small = |c: &&Case| {
            c.expect.is_some() || ["_five", "_retry"].iter().any(|n| c.name.ends_with(n))
        };
        let cases: Vec<Case> = cases().into_iter().filter(|c| small(&c)).collect();
        assert_eq!(cases.len(), 17);
        for c in &cases {
            assert_eq!((c.run)().violated, c.expect, "{}", c.name);
        }
    }

    /// Why (`wiped_silent`, `gained_silent`): each rule is of its own peers: the one gained by the
    /// list while no disk is lost, and any other that is back empty.
    #[test]
    fn a_peer_back_empty_is_silent_by_the_rule_of_its_kind() {
        let gains = EarlyAck {
            gained_silent: false,
            ..MOVES
        };
        let mut s = gains.init()[0];
        s.wiped = 0b1110;
        assert!(!gains.silent(&s, GAINED));
        assert!(gains.silent(&s, 2), "not the one gained");
        let still = EarlyAck {
            moves: false,
            ..gains
        };
        assert!(still.silent(&s, GAINED), "no list gains it");
        s.losses = 1;
        assert!(gains.silent(&s, GAINED), "it lost its disk");
        s.wiped = 0;
        assert!(!gains.silent(&s, 2));
    }

    /// Why (`Ack`, `Read`, `Fail`): an append nobody waits for is not acknowledged; a read from
    /// memory has what is queued, and nothing once its write failed; `Fences::Unacked` asks of
    /// the batch that failed, whichever it is.
    #[test]
    fn a_batch_queued_is_acknowledged_read_and_fails_as_each_rule_says() {
        let mut s = RULES.init()[0];
        s.own[1] = Own::Queued;
        s.confirmed = at(1, 1) | at(1, 2);
        assert!(!RULES.acks(&s, 1), "no client waits for it");
        s.open = 0b10;
        assert!(RULES.acks(&s, 1));
        // (a peer that confirmed it before it lost its disk, and again since, is one that did)
        s.confirmed_old = at(1, 1);
        assert!(RULES.acks(&s, 1));
        s.confirmed_old = 0;

        let any = EarlyAck {
            read: Read::MemoryAny,
            catch_up: false,
            ..RULES
        };
        assert_eq!(any.answers(&s), Some(0b10));
        s.acked_here = 0b10;
        assert_eq!(any.answers(&s), Some(0b10));
        let mut failed = s;
        failed.own[1] = Own::Failed;
        assert_eq!(any.answers(&failed), None);

        let unacked = EarlyAck {
            fences: Fences::Unacked,
            ..RULES
        };
        for (acked_here, fences) in [(0b10, false), (0b01, true)] {
            s.acked_here = acked_here;
            let mut out = Vec::new();
            unacked.origin_steps(&s, &mut out);
            let failed: Vec<bool> = out
                .iter()
                .filter(|n| n.own[1] == Own::Failed)
                .map(|n| n.fenced)
                .collect();
            assert_eq!(failed, [fences], "acknowledged: {acked_here:02b}");
        }
    }

    /// Why (`CatchesUp`): a restarted origin is held for good if fewer than `hears` peers of the
    /// newest list can be followed to their ends: no fewer, and none that the list does not name.
    #[test]
    fn an_origin_with_too_few_peers_to_follow_never_catches_up() {
        // (the peers in `on` hold batch `b`, and each is sure the origin does)
        let held = |m: &EarlyAck, b: usize, on: &[usize]| {
            let mut s = m.init()[0];
            (s.up, s.caught_up) = (true, false);
            for &p in on {
                s.synced[p] |= 1 << b;
                s.recorded |= at(b, p);
            }
            m.check_inv(&s, true)
        };
        assert_eq!(RULES.hears, 1);
        assert_eq!(held(&RULES, 1, &[]), Ok(()));
        assert_eq!(held(&RULES, 1, &[2]), Ok(()), "peer 1 is enough");
        assert_eq!(held(&RULES, 1, &[1, 2]), Err("CatchesUp"));
        // (node 3 could be followed, and the list does not name it yet)
        assert_eq!(held(&MOVES, 0, &[1, 2]), Err("CatchesUp"));
    }

    /// Why (the diff's mutants: one that reaches other states held, or failed, all the same): each
    /// config reaches as many states as it did, those that hold the ones spec/README states.
    #[test]
    fn every_config_reaches_the_states_it_did() {
        let pinned = [
            ("early_ack/MC_early", 627_380),
            ("early_ack/MC_early_memory", 627_920),
            ("early_ack/MC_early_retry", 125_346),
            ("early_ack/MC_early_shared_domain", 592_567),
            ("early_ack/MC_early_five", 31_294),
            ("early_ack/MC_early_own_copy", 879_471),
            ("early_ack/MC_early_one_domain", 9_804),
            ("early_ack/MC_early_unfenced", 1_048),
            ("early_ack/MC_early_unfenced_logs_on", 6_433),
            ("early_ack/MC_early_no_catch_up", 28_595),
            ("early_ack/MC_early_judges_first", 17_281),
            ("early_ack/MC_early_hears_wiped", 93_691),
            ("early_ack/MC_early_counts_stale", 347_129),
            ("early_ack/MC_early_unfenced_acked", 9_840),
            ("early_ack/MC_early_voids_once", 352_980),
            ("early_ack/MC_early_tells_last", 232_494),
            ("early_ack/MC_early_mixed_domains", 121_041),
            ("early_ack/MC_early_moves", 19_036),
            ("early_ack/MC_early_moves_lost_disk", 525_952),
            ("early_ack/MC_early_hears_gained", 7_827),
            ("early_ack/MC_early_five_short", 11_431),
            ("early_ack/MC_early_reads_now", 3_597),
            ("early_ack/MC_early_reads_queued", 53),
            ("early_ack/MC_early_unbounded", 83_804),
        ];
        let run: Vec<Case> = cases().into_iter().filter(|c| !c.nightly).collect();
        let got: Vec<(&str, usize)> = run.iter().map(|c| (c.name, (c.run)().distinct)).collect();
        assert_eq!(got, pinned);
    }
}
