//! Which owned copies a node takes as it settles under a new list, from which nodes and when
//! (`OwnedSettle`), as the cluster's code does it (`crates/cluster/src/node.rs`). `OwnedConfig`
//! (crates/models/src/owned_config.rs, `MC_owned_config_copies_unpulled`) shows that a node
//! that stays must take them; its settle is one step, at the right time and from every node.
//! Here the settle has the code's parts, and a claim that failed may have left its fence.
//!
//! Five nodes, a stream placed on `old` and then `new`. Every node of `old` holds an older
//! owner's log. The newest owner, which took the stream over by the old list, writes its log
//! and one entry X node by node. A node holds X's batch, its copy names the newest owner's log,
//! or both: only both hold X to a claim (`LocalNode::held_copy` counts the batches of the runs
//! the copy names).
//! - `Write(n)` (`Node::owned_control`, `Control::Own` with its batch): a node of the stream by
//!   its own list, not fenced above the owner, takes the log and X, and names its lists
//!   (`Node::owner_lists`: the old one too till it settled). `Ack` (`decide::enough`): the
//!   nodes that took it are a majority of the old list and of each list named.
//! - `Adopt(n)` (`Node::adopt_list`).
//! - `Early(n)` (only with `fresh_pull` off): the pull of a repair pass, before every node goes
//!   by the list (`Node::repair_pass`, as the code was).
//! - `Look(n)` (`Node::hand_off`: `peers_go_by`, then `pull_copies`): every node of the new list
//!   goes by it, and each node it leaves out goes by it or does not answer (`forget_dropped`).
//!   It asks any of them for their copies, and remembers the best.
//! - `Settle(n)` (`Node::hand_off`: `follow_all`, `take_copies`, `record_handed_off`): it takes
//!   X's batch from every node of the new list and those left out that it asked, as they are
//!   now; then the copy. The copy says how far its node held the log as it was asked, and what
//!   `n` lacks of that it takes for retention's (`Own`'s `gone`).
//! - `Mark(n)` (only with `ckpts`): X is a checkpoint, and once it is acknowledged the owner's
//!   next request tells node `n` so (`Own`'s `ckpt`).
//! - `Stray(n)`: node `n` promises a claim newer than the owner that then fails: the fence
//!   stays, and no log comes with it.
//! - `Dead(n)` (only with `dies`): that claim won first, and its log reached node `n`; it died
//!   before it brought `n` any batch or mark. `Trim(n)`: retention takes X at `n`, once
//!   acknowledged (with `dies` or `trims`, not with `ckpts`: retention keeps a checkpoint).
//! - `Promise(n)`, `Own`: the next claim, by `decide::claimed`: a majority of the new list and
//!   of each list named. A node new to the stream promises only once settled (`gained_refuses`).
//! - `GiveUp(n)` (`Node::hand_off_stream`): a node the list leaves out hands X's batch, then its
//!   copy, to each node of the new list, and forgets the stream.
//!
//! Invariants: `NoLostAck` (a claim that owns holds an acknowledged X), `AckHeld` (an
//! acknowledged X is held, batch and log, by some node) and `HeldStored` (no node takes X, which
//! retention did not take, for gone: it would say it holds X, ask no peer for it, and tell a
//! node that leaves it has it). With `ckpts`, `CkptKept`: a claim that owns is handed a checkpoint
//! as many nodes were told of as an acknowledgement needs. With `lost`, `Settles` (every node of the
//! list does, though a joiner's config names nodes that are gone), and with `late` (a node of the new
//! list loses its disk once it settled), `Serves`: the new list's nodes alone acknowledge an owner's
//! append once every other of them settled and those left out gave up what they held.
//!
//! Rules, a switch each, each off fails (`cases`):
//! - `pull_every`: every node of a stream whose nodes changed takes copies (`Node::moved`).
//!   Off, as the code was, a node new to the stream alone.
//! - `fresh_pull`: the copies are taken once every node goes by the list, not in a repair pass
//!   before: an owner may take the stream over by the old list in between.
//! - `under_fence`: a node takes a newer owner's log that a settle pulled or a hand-off handed
//!   it (`Control::Own`'s `handed`) though a claim fenced it since, and keeps the fence
//!   (`owned::decide::accept`). Off, as the code was, it refuses the log as a zombie owner's.
//!   No owner counts that answer, so nothing is acknowledged past the fence.
//! - `newest_wins`: it takes no log older than its own.
//! - `pull_meets`: the nodes heard, itself one of them, are half of the old list's or more:
//!   they meet every majority of it.
//! - `look_first`: the copies are asked for before the batches are followed. Off, a batch the
//!   owner writes between is in the copy and not in what was followed (`HeldStored`).
//! - `same_list`: the copies are taken only while the node goes by the list it asked under
//!   (`Node::take_copies`). Off, a newer list that takes the stream off the node leaves X out of
//!   what it follows, and it takes X for gone.
//! - `old_counts`: a node that joins knows no list the stream was placed by, only its config: it
//!   asks every node of the new list, and goes by the lists that those with an owner's log name
//!   (`to_meet`): one that settled names the new list alone, and has the newest log. Off, it goes
//!   by its config's, which names it in the place of a lost node, counts itself for that list and
//!   asks no other node (`Node::pull_copies`).
//! - `keeps_ckpt`: a copy handed off or pulled brings its checkpoint, and takes none from a node
//!   that holds it (`owned::decide::gone_of`). Off, how far the copy is held drops the
//!   checkpoint below it, as an owner's word of what retention took does.
//! - `asks_unheld`: a node that holds none of the stream's batches asks for its copies as one that
//!   does (`Node::pull_copies` walks its promises too, not its logs alone). Off, it settles
//!   without a word of the stream's earlier nodes.
//! - `forgot_most` (only with `away`: a node of `old` that was down as a majority made the older
//!   claims, so holds nothing of the stream and does not know it): it settles without the nodes
//!   its list leaves out that do not answer, and promises no claim while they are more than half
//!   of the stream's earlier ones (`Node::forgot_none_of`), till enough of them are back and
//!   handed off what they held. Off, it promises, and the claim misses what they acknowledged.
//! - `asks_owned` (only with `away` or `trims`): a node that settles asks each node it hears which
//!   owned streams it has an owner's log of (`Node::pull_copies`), and takes copies of those as of the
//!   ones it knows itself. Off, as the code was, it learns of a stream by following its batches alone:
//!   of one whose every batch retention took, a node that was away, or is new to the stream, takes no
//!   copy, and promises a claim that numbers over them. A majority of such claims a stream of an owned
//!   class (`classed`: no plain writer's batch is on a node alone, so a claim told of no log needs no
//!   other), and one handed an older owner's log after goes by that.
//! - `older_marks` (only with `dies`): a node whose copy names a newer log, one that goes on from
//!   the log it is handed or pulls, keeps its own and takes the other's marks: how far it is held,
//!   and its checkpoint. Off, as the code was, it refuses the older log and its marks with it: one
//!   that an owner reached and died, in its takeover, may stay alone, and knows nothing of what
//!   retention took. (`owned::decide::accept`)
//! - `emptied_waits` (only with `wipes`): a node that lost its disk and has not settled since is no
//!   witness of what the list's nodes held: half of them without it, or every one, answered.
//! - `emptied_looks` (only with `wipes`): it takes no owner's write before it goes by the newest
//!   list its peers do, as it takes no plain one (`Node::look`).
//! - `config_unnamed` (only with `lost`; `Settles`): a node names no list of its own config's to
//!   another that settles, but the cluster's before the first it was given (`Node::earlier`).
//! - `before_ends` (only with `late`): a node that came with nothing goes by the list before no more
//!   once as many of the stream's other nodes settled as are in every majority with it
//!   (`Node::before_ended`). Off, it names that list to owners, whose appends then need nodes that
//!   may be gone for good (`Serves`).
//! - `forgets_blank` (only with `away` and `wipes`): a node that settles without some of the old list
//!   counts with them those that lost their disks, till every one of the former is back (`Forgot`).
//!   Off, two that stay, one that never heard of the stream and one that lost it, settle as no node
//!   that answers names it, and own it beside what the silent one holds. So does one of two silent
//!   ones that comes back with its disk lost.
//! - `fresh_forgets` (only with `away`): so does a node that came with nothing, of the list before it
//!   came, unless every other settled already (`Node::settles_from`). Off, a joiner claims a stream most
//!   of whose nodes are silent.
//! - `takes_forgot` (only with `away`): and it takes what the others settled without for its own
//!   (`Forgot::take`). Off, as the last to settle records none, and another then loses its disk with
//!   its record, or joins, no node knows of the silent ones.
//! - `sources_go_by`: a copy is taken only of a node heard to go by the list: one still on the
//!   old list may take the owner's next write after.

use crate::checker::{Case, CheckResult, Model, check_safety};

const N: usize = 5;
const ABC: u8 = 0b00111;
const ABCDE: u8 = 0b11111;
const AB: u8 = 0b00011;
const A: u8 = 0b00001;
const BC: u8 = 0b00110;
const BCD: u8 = 0b01110;
const ABD: u8 = 0b01011;

fn majority(took: u8, of: u8) -> bool {
    (took & of).count_ones() * 2 > of.count_ones()
}

/// `heard` meets every majority of `of`.
fn meets(heard: u8, of: u8) -> bool {
    (heard & of).count_ones() * 2 >= of.count_ones()
}

fn nodes(mask: u8) -> impl Iterator<Item = usize> {
    (0..N).filter(move |&n| mask & 1 << n != 0)
}

#[derive(Clone, Copy)]
struct Rules {
    pull_every: bool,
    fresh_pull: bool,
    under_fence: bool,
    newest_wins: bool,
    pull_meets: bool,
    sources_go_by: bool,
    look_first: bool,
    same_list: bool,
    old_counts: bool,
    keeps_ckpt: bool,
    asks_unheld: bool,
    older_marks: bool,
    forgot_most: bool,
    asks_owned: bool,
    emptied_waits: bool,
    config_unnamed: bool,
    emptied_looks: bool,
    before_ends: bool,
    forgets_blank: bool,
    fresh_forgets: bool,
    takes_forgot: bool,
}

const ALL: Rules = Rules {
    pull_every: true,
    fresh_pull: true,
    under_fence: true,
    newest_wins: true,
    pull_meets: true,
    sources_go_by: true,
    look_first: true,
    same_list: true,
    old_counts: true,
    keeps_ckpt: true,
    asks_unheld: true,
    older_marks: true,
    forgot_most: true,
    asks_owned: true,
    emptied_waits: true,
    config_unnamed: true,
    emptied_looks: true,
    before_ends: true,
    forgets_blank: true,
    fresh_forgets: true,
    takes_forgot: true,
};

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default)]
struct Node {
    adopted: bool,
    settled: bool,
    /// X's batch, and whether the copy names the newest owner's log (else an older one).
    batch: bool,
    log: bool,
    /// A claim that failed left its fence, and the next claim's promise.
    stray: bool,
    promised: bool,
    /// It took the owner's write, and counts for it.
    took: bool,
    released: bool,
    /// It took copies in a repair pass (`fresh_pull` off).
    early: bool,
    /// It asked for the copies and has not settled: whether one it got names the newest log,
    /// holds X by it, and has the checkpoint; and whether one the list leaves out had X's batch
    /// (which node is not kept: one that goes by the list takes no write, and lets X go only once
    /// it handed it to every node of the new list).
    looked: bool,
    saw_log: bool,
    saw_held: bool,
    saw_ckpt: bool,
    saw_left: bool,
    /// It was told X is a checkpoint, by the owner or with a copy.
    ckpt: bool,
    /// The owner told it, and it counts for that.
    marked: bool,
    /// It took X for retention's.
    gone: bool,
    /// With `dies`: its copy names the log of the claim that died in its takeover, which goes on
    /// from the newest owner's; retention took X here, or a copy said so; and a copy it asked for
    /// names that log too, X held.
    dead: bool,
    went: bool,
    saw_dead: bool,
    /// With `away`: the nodes it settled without, and those it heard that came with nothing.
    forgot: u8,
    blanks: u8,
    /// With `away`: it lost its disk (`emptied`, and once it settled).
    lost_disk: bool,
    /// With `trims`: a node new to the stream was handed a log, whichever owner's.
    handed: bool,
    /// Its disk was lost, and it came back empty, on its config's list; till it settled.
    emptied: bool,
}

impl Node {
    fn holds_x(&self) -> bool {
        (self.batch || self.went) && self.log
    }

    fn fenced(&self) -> bool {
        self.stray || self.promised
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct State {
    nodes: [Node; N],
    /// The lists named to the owner, and to the claim (bit 0 the old, bit 1 the new).
    owner_heard: u8,
    claim_heard: u8,
    acked: bool,
    owns: bool,
    claim_has: bool,
    /// With `trims`: a promise named an owner's log, any. A claim told of none needs every
    /// node's (`decide::claim_need`, OwnedWriter rule `owned_log`).
    claim_log: bool,
    /// The checkpoint is on as many nodes as an acknowledgement needs, and the claim was told it.
    ckpt: bool,
    claim_ckpt: bool,
    /// With `dies`: the lists named to the claim that fails (`stray`), and whether it was told X.
    dead_heard: u8,
    dead_has: bool,
    /// Retention took X somewhere: a node that lacks it takes it for gone rightly.
    trimmed: bool,
    wiped: bool,
}

struct OwnedSettle {
    r: Rules,
    ckpts: bool,
    /// The claim that fails may win and die in its takeover, and retention may take X.
    dies: bool,
    /// One node of the old list may lose its disk (`Wipe`).
    wipes: bool,
    /// The node that loses its disk is one of the new list that settled.
    late: bool,
    /// Retention may take X, and a node follows no batch of a stream it took all of.
    trims: bool,
    /// The stream is of an owned class: a claim needs a majority, whatever it is told of
    /// (`Coordinator`'s `classed`).
    classed: bool,
    /// A joiner's config names nodes that are lost.
    lost: bool,
    old: u8,
    new: u8,
    /// The nodes of `old` that hold no older owner's log and promised nothing.
    away: u8,
}

impl OwnedSettle {
    fn mask(s: &State, f: impl Fn(&Node) -> bool) -> u8 {
        (0..N)
            .filter(|&n| f(&s.nodes[n]))
            .fold(0, |a, n| a | 1 << n)
    }

    /// Whether node `n` is one of the stream's by the list it goes by.
    fn serves(&self, s: &State, n: usize) -> bool {
        let list = match s.nodes[n].adopted {
            true => self.new,
            false => self.old,
        };
        list & 1 << n != 0
    }

    /// Whether node `n`'s copy names an owner's log: X's, or an older one, which every node of
    /// the old list had.
    fn names_log(&self, c: &Node, n: usize) -> bool {
        let older = self.old & !self.away & 1 << n != 0;
        let had = older && !c.released && !c.lost_disk;
        c.log || c.handed || had
    }

    /// Whether a node that came with nothing names the list before no more (`Node::before_ended`):
    /// as many of the stream's others settled under the new one as leave no majority of it without.
    fn ended(&self, s: &State, n: usize) -> bool {
        let others = Self::mask(s, |c| c.settled) & self.new & !(1 << n);
        let enough = others.count_ones() * 2 >= self.new.count_ones();
        self.late && self.r.before_ends && enough
    }

    /// The lists node `n` names (`Node::owner_lists`).
    fn named(&self, s: &State, n: usize) -> u8 {
        let c = &s.nodes[n];
        let config = self.lost && !self.r.config_unnamed && self.gained(n);
        match (c.adopted, c.settled) {
            (false, _) => 0b01,
            // (its config's list, of lost nodes)
            (true, false) if config => 0b110,
            (true, false) if (self.gained(n) || c.emptied) && self.ended(s, n) => 0b10,
            (true, false) => 0b11,
            (true, true) => 0b10,
        }
    }

    fn enough(&self, took: u8, heard: u8) -> bool {
        heard & 0b100 == 0
            && (heard & 0b01 == 0 || majority(took, self.old))
            && (heard & 0b10 == 0 || majority(took, self.new))
    }

    fn gained(&self, n: usize) -> bool {
        self.old & 1 << n == 0
    }

    /// Node `to` takes a copy, of the newest owner's log or (`newest` false) an older one.
    fn take(&self, to: &mut Node, newest: bool) {
        if to.log && newest || to.fenced() && !(self.r.under_fence && newest) {
            return;
        }
        to.log = newest || self.r.newest_wins && to.log;
    }

    /// What a copy of the newest owner's log says besides: that the dead claim's follows it
    /// (`dead`), and that X is held where it is from (`held`), so gone if `to` lacks it. One
    /// that names the dead claim's log itself takes that of an older only with `older_marks`.
    fn take_marks(&self, to: &mut Node, was: &Node, newest: bool, dead: bool, held: bool) {
        if (self.dies || self.trims) && newest && (dead || !was.dead || self.r.older_marks) {
            to.dead |= dead;
            to.went |= held && !to.batch;
        }
    }

    /// The checkpoint as `to` takes a copy (`take`), of the newest log with `ckpt` or without.
    fn take_ckpt(&self, to: &mut Node, newest: bool, ckpt: bool) {
        if newest && to.holds_x() {
            to.ckpt = self.r.keeps_ckpt && (to.ckpt || ckpt);
        }
    }

    /// Whether node `n` knows the stream: it promised it, or holds some of it.
    fn knows(&self, s: &State, n: usize) -> bool {
        let c = &s.nodes[n];
        let older = (self.old & !self.away) & 1 << n != 0 && !c.released && !c.lost_disk;
        older || c.batch || c.log || c.fenced()
    }

    /// Whether node `n` takes copies of the stream as it settles, having heard `from`: it knows it,
    /// follows a batch of it, or hears of it (`asks_owned`).
    fn learns(&self, s: &State, n: usize, from: u8) -> bool {
        let logged = |m: usize| self.names_log(&s.nodes[m], m);
        let hears = |m: usize| s.nodes[m].batch || self.r.asks_owned && logged(m);
        let has = self.away == 0 && !(self.trims && self.gained(n));
        has || self.knows(s, n) || nodes(from).any(hears)
    }

    /// Node `n` settled without more than half of the stream's earlier nodes, and they are not
    /// back (`Node::meet_forgotten`: a node that is has handed off what it held, or counts on as one
    /// that lost its disk).
    fn forgot_most(&self, s: &State, n: usize) -> bool {
        let c = &s.nodes[n];
        let silent = c.forgot & !Self::mask(s, |m| m.released);
        let back = match self.r.forgets_blank {
            true => c.forgot & Self::mask(s, |m| m.lost_disk),
            false => 0,
        };
        let gone = silent | back | c.blanks;
        silent != 0 && gone.count_ones() * 2 > self.old.count_ones()
    }

    /// The nodes node `n` takes for the stream's earlier ones, and those it asks.
    fn asks(&self, n: usize) -> (u8, u8) {
        let bit = 1u8 << n;
        if self.r.old_counts || !self.gained(n) {
            return (self.old, self.old | self.new);
        }
        // (its config names it in the place of the first)
        let of = self.old & (self.old - 1) | bit;
        (of, of)
    }

    /// Whether what `from` answered is enough for node `n` (`to_meet`). None it hears with a log:
    /// `Node::forgot_none_of` keeps claims off, which is not here (OwnedConfig `forget_refuses`).
    fn heard_enough(&self, s: &State, n: usize, from: u8, of: u8) -> bool {
        let bit = 1u8 << n;
        // (it asks no one for a stream it does not know: every node of its list goes by it. With
        // `trims` alone the model is stricter than the code: a node that hears no log never settles)
        if self.away != 0 && !self.learns(s, n, from) {
            return self.new & !bit & !from == 0;
        }
        if !self.r.asks_unheld && !self.gained(n) && !s.nodes[n].batch {
            return true;
        }
        let emptied = Self::mask(s, |c| c.emptied);
        let me = match self.r.emptied_waits {
            true => bit & !emptied,
            false => bit,
        };
        // half the list's nodes that lost no disk, or every node of it, answered
        let meets = |heard: u8, of: u8| match self.r.emptied_waits {
            true => meets(heard & !emptied, of) || of & !(heard | bit) == 0,
            false => meets(heard, of),
        };
        if self.r.old_counts && (self.gained(n) || s.nodes[n].emptied) {
            let has_log = |m: &usize| {
                let c = &s.nodes[*m];
                self.old & !self.away & 1 << m != 0 && !c.released && !c.emptied
                    || c.log
                    || c.settled
            };
            let logs = || nodes(from).filter(has_log);
            let lists = logs().map(|m| self.named(s, m));
            let took = s.nodes[n].log as u8;
            let own = self.named(s, n) & (0b100 * took);
            let lists = lists.fold(own, |a, l| a | l);
            if lists & 0b100 != 0 {
                return false;
            }
            let old_named = lists & 0b01 != 0;
            return self.new & !bit & !from == 0
                && logs().next().is_some()
                && (!old_named || !self.r.pull_meets || meets(from | me, of));
        }
        !self.r.pull_meets || meets(from | me, of)
    }

    /// Node `n` takes the best of the copies of `from`, the others that answered.
    fn pull(&self, s: &State, t: &mut State, n: usize, from: u8) {
        if self.r.pull_every || self.gained(n) {
            let newest = nodes(from).any(|m| s.nodes[m].log);
            self.take(&mut t.nodes[n], newest);
        }
    }
}

impl Model for OwnedSettle {
    type State = State;

    fn init(&self) -> Vec<State> {
        vec![State::default()]
    }

    /// The nodes of the same lists are alike: sorted by their state, and named so in `forgot`.
    fn canonicalize(&self, s: State) -> State {
        let on = |of: u8, n: usize| of & 1 << n != 0;
        let group = |n: usize| (on(self.old, n), on(self.new, n), on(self.away, n));
        let mut t = s;
        let mut now: [usize; N] = std::array::from_fn(|n| n);
        for g in (0..N).map(group).collect::<std::collections::BTreeSet<_>>() {
            let at: Vec<usize> = (0..N).filter(|&n| group(n) == g).collect();
            let mut of = at.clone();
            of.sort_by_key(|&n| s.nodes[n]);
            for (&to, &from) in at.iter().zip(&of) {
                t.nodes[to] = s.nodes[from];
                now[from] = to;
            }
        }
        if self.away != 0 {
            for c in &mut t.nodes {
                c.forgot = nodes(c.forgot).fold(0, |a, n| a | 1 << now[n]);
                c.blanks = nodes(c.blanks).fold(0, |a, n| a | 1 << now[n]);
            }
        }
        t
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        let adopted = Self::mask(s, |c| c.adopted);
        for n in nodes(self.old | self.new) {
            let (c, bit) = (s.nodes[n], 1u8 << n);
            // Adopt(n)
            if !c.adopted {
                let mut t = *s;
                t.nodes[n].adopted = true;
                out.push(t);
            }
            // Wipe(n): it comes back empty. (A pass that asked it, or this one's own, is over: it
            // does not answer. Not followed: an owner that counts what it answered before it lost
            // its disk toward an acknowledgement after. No settle can see that.)
            if self.wipes
                && !s.wiped
                && match self.late {
                    true => self.new & bit != 0 && c.settled,
                    false => self.old & bit != 0,
                }
                && !c.fenced()
                && !c.released
                && (!c.holds_x() || (0..N).any(|m| m != n && s.nodes[m].holds_x()))
            {
                let mut t = *s;
                t.wiped = true;
                t.nodes[n] = Node {
                    emptied: true,
                    lost_disk: self.away != 0,
                    adopted: c.adopted && self.r.emptied_looks,
                    took: c.took && s.acked,
                    ..Default::default()
                };
                for m in 0..N {
                    let d = &mut t.nodes[m];
                    (d.looked, d.saw_log, d.saw_held) = (false, false, false);
                    (d.saw_ckpt, d.saw_left, d.saw_dead) = (false, false, false);
                }
                out.push(t);
            }
            // Write(n) (a node new to the stream takes an owner's write as any)
            if self.serves(s, n) && !c.fenced() && !c.took && !s.acked {
                let mut t = *s;
                let d = &mut t.nodes[n];
                (d.took, d.batch, d.log) = (true, true, true);
                t.owner_heard |= self.named(s, n);
                out.push(t);
            }
            // Mark(n)
            if self.ckpts && s.acked && self.serves(s, n) && !c.fenced() && !c.marked && !s.ckpt {
                let mut t = *s;
                let d = &mut t.nodes[n];
                (d.took, d.batch, d.log) = (true, true, true);
                (d.marked, d.ckpt) = (true, true);
                t.owner_heard |= self.named(s, n);
                out.push(t);
            }
            let refuses = self.r.forgot_most && self.forgot_most(s, n);
            let promises = self.serves(s, n)
                && !c.promised
                && (!self.gained(n) && !c.emptied || c.settled)
                && !refuses;
            // Stray(n)
            if promises && !c.stray && !s.owns {
                let mut t = *s;
                t.nodes[n].stray = true;
                if self.dies {
                    t.dead_heard |= self.named(s, n);
                    t.dead_has |= c.holds_x();
                }
                out.push(t);
            }
            // Dead(n): the claim that failed won first, and its log reached node `n` before it
            // died: none of the batches or marks it goes on from (`Coordinator`'s adoption, its
            // catch-up a step after). (One that was told of no X keeps X from being acknowledged:
            // not followed.)
            let strays = Self::mask(s, |c| c.stray);
            let won = s.dead_has && self.enough(strays, s.dead_heard | 0b01);
            if self.dies && won && self.serves(s, n) && !c.promised && !c.dead && !s.owns {
                let mut t = *s;
                let d = &mut t.nodes[n];
                (d.stray, d.log, d.dead) = (true, true, true);
                out.push(t);
            }
            // Trim(n): retention takes X, acknowledged
            if (self.dies || self.trims)
                && !self.ckpts
                && s.acked
                && c.batch
                && c.log
                && !c.released
            {
                let mut t = *s;
                (t.nodes[n].batch, t.nodes[n].went, t.trimmed) = (false, true, true);
                out.push(t);
            }
            // Promise(n)
            if promises && !s.owns {
                let mut t = *s;
                t.nodes[n].promised = true;
                t.claim_heard |= self.named(s, n);
                t.claim_has |= c.holds_x();
                t.claim_log |= self.trims && self.names_log(&c, n);
                t.claim_ckpt |= c.ckpt;
                out.push(t);
            }
            if !c.adopted {
                continue;
            }
            if self.new & bit == 0 {
                // GiveUp(n)
                if !c.released {
                    let mut t = *s;
                    for m in nodes(self.new) {
                        t.nodes[m].batch |= c.batch;
                        t.nodes[m].handed |= self.trims && self.names_log(&c, n);
                        let was = t.nodes[m];
                        self.take(&mut t.nodes[m], c.log);
                        self.take_marks(&mut t.nodes[m], &was, c.log, c.dead, c.holds_x());
                        if c.dead || !was.dead || self.r.older_marks {
                            self.take_ckpt(&mut t.nodes[m], c.log, c.ckpt);
                        }
                    }
                    let d = &mut t.nodes[n];
                    (d.released, d.batch, d.log, d.ckpt) = (true, false, false, false);
                    (d.dead, d.went) = (false, false);
                    out.push(t);
                }
                continue;
            }
            if c.settled {
                continue;
            }
            // Early(n): from a majority of the old list, whatever list they go by
            if !self.r.fresh_pull && !c.early {
                for from in (0..=ABCDE).filter(|&f| f & !self.old == 0) {
                    if majority(from | bit, self.old) {
                        let mut t = *s;
                        t.nodes[n].early = true;
                        self.pull(s, &mut t, n, from & !bit);
                        out.push(t);
                    }
                }
            }
            if self.new & !adopted != 0 {
                continue;
            }
            // (with `fresh_pull` off: the copies taken, the batches alone are left)
            if !self.r.fresh_pull {
                if c.early {
                    for heard in (0..=ABCDE).filter(|&h| h & !(self.old & !self.new) == 0) {
                        let mut t = *s;
                        t.nodes[n].batch |= nodes(self.new | heard).any(|m| s.nodes[m].batch);
                        (t.nodes[n].settled, t.nodes[n].early) = (true, false);
                        out.push(t);
                    }
                }
                continue;
            }
            let from_new = nodes(self.new).any(|m| s.nodes[m].batch);
            if c.looked && self.r.look_first {
                // Settle(n) (with `same_list` off, a newer list may have taken the stream off it:
                // it follows no batch of it)
                for followed in [true, false] {
                    if self.r.same_list && !followed {
                        continue;
                    }
                    let mut t = *s;
                    let d = &mut t.nodes[n];
                    let left = nodes(self.old & !self.new).any(|m| s.nodes[m].batch);
                    let from_left = c.saw_left && left;
                    d.batch |= followed && (from_new || from_left);
                    if self.r.pull_every || self.gained(n) {
                        self.take(d, c.saw_log);
                        // (retention took it somewhere: what is not here now went with it)
                        d.gone = d.log && !d.batch && c.saw_held && !s.trimmed;
                        self.take_marks(d, &c, c.saw_log, c.saw_dead, c.saw_held);
                        if c.saw_dead || !c.dead || self.r.older_marks {
                            self.take_ckpt(d, c.saw_log, c.saw_ckpt);
                        }
                    }
                    (d.looked, d.saw_log, d.saw_held) = (false, false, false);
                    (d.saw_ckpt, d.saw_left, d.saw_dead) = (false, false, false);
                    (d.settled, d.emptied) = (true, false);
                    out.push(t);
                }
                continue;
            }
            // Look(n) (with `look_first` off, the follow, and then the look with the settle):
            // any nodes that answer
            let (of, asks) = self.asks(n);
            for from in (0..=ABCDE).filter(|&f| f & !asks == 0 && f & bit == 0) {
                if self.r.sources_go_by && from & !adopted != 0
                    || !self.heard_enough(s, n, from, of)
                {
                    continue;
                }
                let learns = self.learns(s, n, from);
                let has = |f: fn(&Node) -> bool| learns && nodes(from).any(|m| f(&s.nodes[m]));
                let mut t = *s;
                // (one that joins knows the list before by what it was given)
                let others = Self::mask(s, |c| c.settled) & self.new;
                let last = others != 0 && others | bit == self.new;
                let fresh = self.gained(n) || c.emptied;
                if self.away != 0 && (!fresh || self.r.fresh_forgets && !last) {
                    let d = &mut t.nodes[n];
                    d.forgot = self.old & !self.new & !from;
                    if self.r.forgets_blank && d.forgot != 0 {
                        d.blanks = self.old & (from | bit) & Self::mask(s, |c| c.lost_disk);
                    }
                }
                if self.away != 0 && fresh && self.r.takes_forgot {
                    let lost = Self::mask(s, |c| c.lost_disk) & (from | bit);
                    for m in nodes(from) {
                        let said = s.nodes[m].forgot;
                        let silent = said & !from & !bit;
                        if silent != 0 {
                            t.nodes[n].forgot |= silent;
                            t.nodes[n].blanks |= s.nodes[m].blanks;
                            if self.r.forgets_blank {
                                t.nodes[n].blanks |= said & lost;
                            }
                        }
                    }
                }
                if self.r.look_first {
                    let d = &mut t.nodes[n];
                    d.looked = true;
                    (d.saw_log, d.saw_held) = (has(|m| m.log), has(Node::holds_x));
                    let left = nodes(from & !self.new).any(|m| s.nodes[m].batch);
                    (d.saw_ckpt, d.saw_left) = (has(|m| m.ckpt), left);
                    // (one that holds no X answers with the runs below it: `runs_held`)
                    d.saw_dead = has(|m| m.dead && m.holds_x());
                } else if !c.looked {
                    t.nodes[n].looked = true;
                    t.nodes[n].batch |= from_new || nodes(from).any(|m| s.nodes[m].batch);
                } else {
                    self.pull(s, &mut t, n, from);
                    let d = &mut t.nodes[n];
                    d.gone = d.log && !d.batch && has(Node::holds_x);
                    (d.looked, d.settled) = (false, true);
                }
                out.push(t);
            }
        }
        // Ack
        let took = Self::mask(s, |c| c.took);
        if !s.acked && self.enough(took, s.owner_heard | 0b01) {
            let mut t = *s;
            t.acked = true;
            out.push(t);
        }
        // (the checkpoint's acknowledgement)
        let marked = Self::mask(s, |c| c.marked);
        if self.ckpts && !s.ckpt && self.enough(marked, s.owner_heard | 0b01) {
            let mut t = *s;
            t.ckpt = true;
            out.push(t);
        }
        // Own
        let promised = Self::mask(s, |c| c.promised);
        let told = !self.trims || self.classed || s.claim_log || self.new & !promised == 0;
        if !s.owns && told && self.enough(promised, s.claim_heard | 0b10) {
            let mut t = *s;
            t.owns = true;
            out.push(t);
        }
    }

    fn check_inv(&self, s: &State, has_next: bool) -> Result<(), &'static str> {
        if self.lost && !has_next && nodes(self.new).any(|n| !s.nodes[n].settled) {
            return Err("Settles");
        }
        // (with `late`: the nodes left out, which gave up all they held, may be gone for good)
        let on = |f: fn(&Node) -> bool, of: u8| nodes(of).all(|n| f(&s.nodes[n]));
        if s.wiped
            && self.late
            && on(|c| c.released, self.old & !self.new)
            && on(|c| c.settled || c.emptied, self.new)
            && !self.enough(
                self.new,
                nodes(self.new).fold(0, |a, n| a | self.named(s, n)),
            )
        {
            return Err("Serves");
        }
        if s.owns && s.acked && !s.claim_has {
            return Err("NoLostAck");
        }
        if s.acked && !s.nodes.iter().any(Node::holds_x) {
            return Err("AckHeld");
        }
        if s.nodes.iter().any(|c| c.gone) {
            return Err("HeldStored");
        }
        if s.owns && s.ckpt && !s.claim_ckpt {
            return Err("CkptKept");
        }
        Ok(())
    }
}

fn run(r: Rules, old: u8, new: u8) -> CheckResult {
    let (ckpts, dies) = (false, false);
    check_safety(&OwnedSettle {
        r,
        ckpts,
        dies,
        wipes: false,
        late: false,
        trims: false,
        classed: false,
        lost: false,
        old,
        new,
        away: 0,
    })
}

/// `run`, where X is a checkpoint.
fn ckpts(r: Rules, old: u8, new: u8) -> CheckResult {
    let (ckpts, dies) = (true, false);
    check_safety(&OwnedSettle {
        r,
        ckpts,
        dies,
        wipes: false,
        late: false,
        trims: false,
        classed: false,
        lost: false,
        old,
        new,
        away: 0,
    })
}

/// `run`, where the claim that fails may die in its takeover; X is a checkpoint, or retention's.
fn dies(r: Rules, ckpts: bool, old: u8, new: u8) -> CheckResult {
    let dies = true;
    check_safety(&OwnedSettle {
        r,
        ckpts,
        dies,
        wipes: false,
        late: false,
        trims: false,
        classed: false,
        lost: false,
        old,
        new,
        away: 0,
    })
}

/// `run`, where the nodes of `away` were down for the older claims.
fn away(r: Rules, old: u8, new: u8, away: u8) -> CheckResult {
    let (ckpts, dies) = (false, false);
    check_safety(&OwnedSettle {
        r,
        ckpts,
        dies,
        wipes: false,
        late: false,
        trims: false,
        classed: false,
        lost: false,
        old,
        new,
        away,
    })
}

/// `away`, where retention may take X.
fn away_trims(r: Rules, old: u8, new: u8, away: u8) -> CheckResult {
    let run = plain(r, old, new);
    check_safety(&OwnedSettle {
        trims: true,
        away,
        ..run
    })
}

/// `away`, where a node of the old list may lose its disk too.
fn away_wipes(r: Rules, old: u8, new: u8, away: u8) -> CheckResult {
    let run = plain(r, old, new);
    check_safety(&OwnedSettle {
        wipes: true,
        away,
        ..run
    })
}

/// A stream of one copy whose node A is silent, and one of the new list's may lose its disk once it
/// settled. (`away` is no node's of it: A held the older log.)
fn away_late(r: Rules, new: u8) -> CheckResult {
    let run = plain(r, A, new);
    check_safety(&OwnedSettle {
        wipes: true,
        late: true,
        away: ABCDE & !(A | new),
        ..run
    })
}

/// `run`, with none of the faults.
fn plain(r: Rules, old: u8, new: u8) -> OwnedSettle {
    OwnedSettle {
        r,
        ckpts: false,
        dies: false,
        wipes: false,
        late: false,
        trims: false,
        classed: false,
        lost: false,
        old,
        new,
        away: 0,
    }
}

/// `run`, where a node of the old list may lose its disk and come back empty.
fn wipes(r: Rules, old: u8, new: u8) -> CheckResult {
    let run = plain(r, old, new);
    check_safety(&OwnedSettle { wipes: true, ..run })
}

/// `run`, where a node that settled under the new list may lose its disk and come back empty.
fn late(r: Rules, old: u8, new: u8) -> CheckResult {
    let run = plain(r, old, new);
    check_safety(&OwnedSettle {
        wipes: true,
        late: true,
        ..run
    })
}

/// `run`, where a joiner's config names lost nodes.
fn lost_nodes(r: Rules, old: u8, new: u8) -> CheckResult {
    let run = plain(r, old, new);
    check_safety(&OwnedSettle { lost: true, ..run })
}

/// `run`, where retention may take X, and a node new to the stream then follows no batch of it.
fn trims(r: Rules, old: u8, new: u8) -> CheckResult {
    let run = plain(r, old, new);
    check_safety(&OwnedSettle { trims: true, ..run })
}

/// `trims`, the stream of an owned class.
fn classed(r: Rules, old: u8, new: u8) -> CheckResult {
    let run = plain(r, old, new);
    check_safety(&OwnedSettle {
        trims: true,
        classed: true,
        ..run
    })
}

fn off(f: fn(&mut Rules)) -> Rules {
    let mut r = ALL;
    f(&mut r);
    r
}

pub fn cases() -> Vec<Case> {
    type Run = fn() -> CheckResult;
    let case = |name, expect, run: Run| Case {
        name,
        spec: "OwnedSettle",
        source_file: file!(),
        expect,
        nightly: false,
        run,
    };
    let holds = |name, run| case(name, None, run);
    let lost = |name, run| case(name, Some("NoLostAck"), run);
    let gone = |name, run| case(name, Some("AckHeld"), run);
    vec![
        holds("owned_settle/MC_owned_settle_shrink", || {
            run(ALL, ABCDE, ABC)
        }),
        holds("owned_settle/MC_owned_settle_shrink_two", || {
            run(ALL, ABCDE, AB)
        }),
        holds("owned_settle/MC_owned_settle_shrink_single", || {
            run(ALL, ABC, A)
        }),
        holds("owned_settle/MC_owned_settle_raise", || {
            run(ALL, ABC, ABCDE)
        }),
        // (an even list: half of it meets every majority)
        holds("owned_settle/MC_owned_settle_shrink_even", || {
            run(ALL, 0b01111, AB)
        }),
        holds("owned_settle/MC_owned_settle_shrink_even_single", || {
            run(ALL, AB, A)
        }),
        // (one node replaced, and two of three)
        holds("owned_settle/MC_owned_settle_replace", || {
            run(ALL, ABC, 0b01011)
        }),
        holds("owned_settle/MC_owned_settle_replace_two", || {
            run(ALL, ABC, 0b11001)
        }),
        holds("owned_settle/MC_owned_settle_ckpt_shrink", || {
            ckpts(ALL, ABC, A)
        }),
        holds("owned_settle/MC_owned_settle_ckpt_replace", || {
            ckpts(ALL, ABC, 0b01011)
        }),
        // (a node joins, at bounds a test built without optimisation explores)
        holds("owned_settle/MC_owned_settle_raise_single", || {
            run(ALL, A, AB)
        }),
        holds("owned_settle/MC_owned_settle_replace_pair", || {
            run(ALL, AB, BC)
        }),
        holds("owned_settle/MC_owned_settle_replace_all", || {
            run(ALL, A, BC)
        }),
        holds("owned_settle/MC_owned_settle_ckpt_replace_all", || {
            ckpts(ALL, A, BC)
        }),
        // (an owner that died in its takeover left its log on a node, and nothing it goes on from)
        // (every node replaced: at bounds a test built without optimisation explores)
        holds("owned_settle/MC_owned_settle_dies_replace_all", || {
            dies(ALL, false, A, BC)
        }),
        holds("owned_settle/MC_owned_settle_dies_replace_all_ckpt", || {
            dies(ALL, true, A, BC)
        }),
        gone(
            "owned_settle/MC_owned_settle_dies_replace_all_refused",
            || dies(off(|r| r.older_marks = false), false, A, BC),
        ),
        case(
            "owned_settle/MC_owned_settle_dies_replace_all_refused_ckpt",
            Some("CkptKept"),
            || dies(off(|r| r.older_marks = false), true, A, BC),
        ),
        holds("owned_settle/MC_owned_settle_dies_trimmed", || {
            dies(ALL, false, ABC, A)
        }),
        holds("owned_settle/MC_owned_settle_dies_ckpt", || {
            dies(ALL, true, ABC, A)
        }),
        gone("owned_settle/MC_owned_settle_dies_older_refused", || {
            dies(off(|r| r.older_marks = false), false, ABC, A)
        }),
        case(
            "owned_settle/MC_owned_settle_dies_older_refused_ckpt",
            Some("CkptKept"),
            || dies(off(|r| r.older_marks = false), true, ABC, A),
        ),
        // (a node of the list loses its disk, and comes back empty)
        holds("owned_settle/MC_owned_settle_emptied_shrink", || {
            wipes(ALL, ABC, AB)
        }),
        holds("owned_settle/MC_owned_settle_emptied_shrink_single", || {
            wipes(ALL, ABC, A)
        }),
        holds("owned_settle/MC_owned_settle_emptied_replace_pair", || {
            wipes(ALL, AB, BC)
        }),
        holds("owned_settle/MC_owned_settle_emptied_raise", || {
            wipes(ALL, AB, ABC)
        }),
        Case {
            nightly: true,
            ..holds("owned_settle/MC_owned_settle_emptied_replace", || {
                wipes(ALL, ABC, ABD)
            })
        },
        lost("owned_settle/MC_owned_settle_emptied_counts", || {
            wipes(off(|r| r.emptied_waits = false), ABC, A)
        }),
        lost("owned_settle/MC_owned_settle_emptied_serves", || {
            wipes(off(|r| r.emptied_looks = false), ABC, A)
        }),
        // (one of the new list does, once it settled: the nodes left out may be gone for good. The
        // one node of a stream has no other to go by, and waits for them, or for empty ones)
        holds("owned_settle/MC_owned_settle_late_replace_all", || {
            late(ALL, A, BC)
        }),
        holds("owned_settle/MC_owned_settle_late_replace_pair", || {
            late(ALL, AB, BC)
        }),
        holds("owned_settle/MC_owned_settle_late_raise_pair", || {
            late(ALL, AB, BCD)
        }),
        Case {
            nightly: true,
            ..holds("owned_settle/MC_owned_settle_late_replace_two", || {
                late(ALL, ABC, 0b11001)
            })
        },
        case(
            "owned_settle/MC_owned_settle_late_before_named",
            Some("Serves"),
            || late(off(|r| r.before_ends = false), A, BC),
        ),
        case(
            "owned_settle/MC_owned_settle_late_single",
            Some("Serves"),
            || late(ALL, ABC, A),
        ),
        // (a node new to the stream has a config of nodes that are lost)
        holds("owned_settle/MC_owned_settle_lost_replace_all", || {
            lost_nodes(ALL, A, BC)
        }),
        holds("owned_settle/MC_owned_settle_lost_replace_pair", || {
            lost_nodes(ALL, AB, BC)
        }),
        holds("owned_settle/MC_owned_settle_lost_raise_pair", || {
            lost_nodes(ALL, AB, BCD)
        }),
        case(
            "owned_settle/MC_owned_settle_lost_config_named",
            Some("Settles"),
            || lost_nodes(off(|r| r.config_unnamed = false), A, BC),
        ),
        // (retention takes X as a list raises the stream's copies, or moves it)
        holds("owned_settle/MC_owned_settle_trims_raise_single", || {
            trims(ALL, A, AB)
        }),
        holds("owned_settle/MC_owned_settle_trims_raise", || {
            trims(ALL, A, ABC)
        }),
        holds("owned_settle/MC_owned_settle_trims_raise_pair", || {
            trims(ALL, AB, ABC)
        }),
        holds("owned_settle/MC_owned_settle_trims_replace_pair", || {
            trims(ALL, AB, BC)
        }),
        // (two of three nodes replaced)
        Case {
            nightly: true,
            ..holds("owned_settle/MC_owned_settle_trims_replace_two", || {
                trims(ALL, ABC, 0b11001)
            })
        },
        // (a node that leaves hands an older owner's log on)
        lost("owned_settle/MC_owned_settle_trims_older_handed", || {
            trims(off(|r| r.asks_owned = false), ABC, 0b11001)
        }),
        holds("owned_settle/MC_owned_settle_classed_replace_all", || {
            classed(ALL, A, BC)
        }),
        holds("owned_settle/MC_owned_settle_classed_raise", || {
            classed(ALL, A, ABC)
        }),
        holds("owned_settle/MC_owned_settle_classed_raise_pair", || {
            classed(ALL, AB, BCD)
        }),
        Case {
            nightly: true,
            ..holds("owned_settle/MC_owned_settle_classed_replace_two", || {
                classed(ALL, ABC, 0b11001)
            })
        },
        lost("owned_settle/MC_owned_settle_classed_unasked", || {
            classed(off(|r| r.asks_owned = false), A, BC)
        }),
        // (the code as it was: a node that stays pulls nothing)
        lost("owned_settle/MC_owned_settle_gained_only", || {
            run(off(|r| r.pull_every = false), ABCDE, ABC)
        }),
        lost("owned_settle/MC_owned_settle_gained_only_single", || {
            run(off(|r| r.pull_every = false), ABC, A)
        }),
        lost("owned_settle/MC_owned_settle_early_pull", || {
            run(off(|r| r.fresh_pull = false), ABC, A)
        }),
        lost("owned_settle/MC_owned_settle_early_pull_raise", || {
            run(off(|r| r.fresh_pull = false), ABC, ABCDE)
        }),
        lost("owned_settle/MC_owned_settle_fenced", || {
            run(off(|r| r.under_fence = false), ABCDE, ABC)
        }),
        // (the one node left refused the log, and the leavers released the last copies)
        gone("owned_settle/MC_owned_settle_fenced_single", || {
            run(off(|r| r.under_fence = false), ABC, A)
        }),
        gone("owned_settle/MC_owned_settle_older_log", || {
            run(off(|r| r.newest_wins = false), ABC, A)
        }),
        lost("owned_settle/MC_owned_settle_unheard", || {
            run(off(|r| r.pull_meets = false), ABC, A)
        }),
        lost("owned_settle/MC_owned_settle_old_list_source", || {
            run(off(|r| r.sources_go_by = false), ABC, A)
        }),
        case(
            "owned_settle/MC_owned_settle_follow_first",
            Some("HeldStored"),
            || run(off(|r| r.look_first = false), ABC, A),
        ),
        case(
            "owned_settle/MC_owned_settle_newer_list",
            Some("HeldStored"),
            || run(off(|r| r.same_list = false), ABC, A),
        ),
        // (D and E, by a config that names each with B and C, miss A, the one of ABC that stays)
        lost("owned_settle/MC_owned_settle_config_counts", || {
            run(off(|r| r.old_counts = false), ABC, 0b11001)
        }),
        lost("owned_settle/MC_owned_settle_config_counts_all", || {
            run(off(|r| r.old_counts = false), A, BC)
        }),
        lost("owned_settle/MC_owned_settle_early_pull_one_new", || {
            run(off(|r| r.fresh_pull = false), ABC, 0b01000)
        }),
        case(
            "owned_settle/MC_owned_settle_ckpt_dropped",
            Some("CkptKept"),
            || ckpts(off(|r| r.keeps_ckpt = false), ABC, A),
        ),
        lost("owned_settle/MC_owned_settle_unheld", || {
            run(off(|r| r.asks_unheld = false), ABC, A)
        }),
        // (A was down for the claim of the owner B and C took, and the list leaves them out)
        holds("owned_settle/MC_owned_settle_away_single", || {
            away(ALL, ABC, A, A)
        }),
        holds("owned_settle/MC_owned_settle_away_replace", || {
            away(ALL, ABC, 0b01001, A)
        }),
        // (B, C and D made it: half of the four, A one of them, meet that majority)
        holds("owned_settle/MC_owned_settle_away_even", || {
            away(ALL, 0b01111, A, A)
        }),
        lost("owned_settle/MC_owned_settle_away_forgot", || {
            away(off(|r| r.forgot_most = false), ABC, A, A)
        }),
        // (and retention took every batch of the owner's log on the node that stays: A hears of the
        // stream from no batch)
        holds("owned_settle/MC_owned_settle_away_trimmed", || {
            away_trims(ALL, ABC, A, A)
        }),
        holds("owned_settle/MC_owned_settle_away_trimmed_replace", || {
            away_trims(ALL, ABC, 0b01001, A)
        }),
        lost("owned_settle/MC_owned_settle_away_trimmed_unasked", || {
            away_trims(off(|r| r.asks_owned = false), ABC, A, A)
        }),
        // (one that joins alone, B and C silent)
        holds("owned_settle/MC_owned_settle_away_joiner", || {
            away(ALL, ABC, 0b01000, A)
        }),
        lost("owned_settle/MC_owned_settle_away_joiner_forgot", || {
            away(off(|r| r.fresh_forgets = false), ABC, 0b01000, A)
        }),
        // (the last to settle takes it from the others, whom a lost disk may take it from)
        holds("owned_settle/MC_owned_settle_away_late", || {
            away_late(ALL, BC)
        }),
        lost("owned_settle/MC_owned_settle_away_late_untaken", || {
            away_late(off(|r| r.takes_forgot = false), BC)
        }),
        // (or B comes back empty in its own place, and C, silent too, has what it lost)
        holds("owned_settle/MC_owned_settle_away_back_empty", || {
            away_wipes(ALL, ABC, A, A)
        }),
        lost("owned_settle/MC_owned_settle_away_back_uncounted", || {
            away_wipes(off(|r| r.forgets_blank = false), ABC, A, A)
        }),
        // (and B lost its disk since)
        holds("owned_settle/MC_owned_settle_away_emptied", || {
            away_wipes(ALL, ABC, AB, A)
        }),
        lost("owned_settle/MC_owned_settle_away_emptied_counts", || {
            away_wipes(off(|r| r.forgets_blank = false), ABC, AB, A)
        }),
        Case {
            nightly: true,
            ..holds("owned_settle/MC_owned_settle_away_emptied_replace", || {
                away_wipes(ALL, ABC, ABD, A)
            })
        },
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    fn model(r: Rules) -> OwnedSettle {
        OwnedSettle {
            r,
            ckpts: false,
            dies: false,
            wipes: false,
            late: false,
            trims: false,
            classed: false,
            lost: false,
            old: ABCDE,
            new: ABC,
            away: 0,
        }
    }

    /// Why (`under_fence`, `newest_wins`): what a node takes of a copy handed to it is the
    /// newest owner's log, under a fence too; an older log never replaces it.
    #[test]
    fn a_node_takes_only_a_newer_log_and_under_a_fence_too() {
        let took = |r, log, stray, newest| {
            let mut n = Node {
                log,
                stray,
                ..Default::default()
            };
            model(r).take(&mut n, newest);
            n.log
        };
        let refuses = off(|r| r.under_fence = false);
        let any = off(|r| r.newest_wins = false);
        assert!(took(ALL, false, false, true));
        assert!(took(ALL, false, true, true));
        assert!(!took(refuses, false, true, true));
        assert!(took(ALL, true, false, false));
        assert!(!took(any, true, false, false));
        assert!(!took(ALL, false, false, false));
    }

    /// Why: an owner needs a majority of the old list and of each list named, and a node names
    /// the old one till it settled (`Node::owner_lists`).
    #[test]
    fn an_ack_needs_a_majority_of_each_list_named() {
        let m = model(ALL);
        assert!(m.enough(0b11100, 0b01));
        assert!(!m.enough(0b11100, 0b11));
        assert!(m.enough(0b00111, 0b11));
        assert!(!m.enough(0b00011, 0b01));
        assert!(m.enough(0b00011, 0b10));
        let n = |adopted, settled| Node {
            adopted,
            settled,
            ..Default::default()
        };
        let named = [n(false, false), n(true, false), n(true, true)].map(|c| {
            let mut s = State::default();
            s.nodes[0] = c;
            m.named(&s, 0)
        });
        assert_eq!(named, [0b01, 0b11, 0b10]);
    }

    /// Why: a node joins if the old list does not name it, whatever else that list names; it asks
    /// every node of both lists, and by its config's list alone with `old_counts` off.
    #[test]
    fn a_joiner_is_one_the_old_list_leaves_out_and_asks_both_lists() {
        let to = |r, old, new| OwnedSettle {
            r,
            ckpts: false,
            dies: false,
            wipes: false,
            late: false,
            trims: false,
            classed: false,
            lost: false,
            old,
            new,
            away: 0,
        };
        let m = to(ALL, ABC, 0b11001);
        assert_eq!(
            [0, 2, 3, 4].map(|n| m.gained(n)),
            [false, false, true, true]
        );
        assert_eq!([0, 3].map(|n| m.asks(n)), [(ABC, 0b11111); 2]);
        assert_eq!(to(ALL, ABCDE, ABC).asks(2), (ABCDE, ABCDE));
        let config = to(off(|r| r.old_counts = false), ABC, 0b11001);
        assert_eq!(config.asks(3), (0b01110, 0b01110));
        assert_eq!(config.asks(0), (ABC, 0b11111));
    }

    /// Why (`emptied_waits`): a node that lost its disk says nothing of an older list. Without it,
    /// one that settles waits for half of that list's nodes, or every one of them, that one too.
    #[test]
    fn a_node_that_lost_its_disk_counts_only_once_every_node_answered() {
        let enough = |r, from| {
            let m = plain(r, ABCDE, ABCDE);
            let mut s = State::default();
            for n in [2, 3, 4] {
                s.nodes[n].emptied = true;
            }
            m.heard_enough(&s, 0, from, ABCDE)
        };
        let counts = off(|r| r.emptied_waits = false);
        assert!(!enough(ALL, 0b00110) && enough(counts, 0b00110));
        assert!(!enough(ALL, 0b01110) && enough(ALL, 0b11110));
    }

    /// Why (`asks_owned`): a node that was away hears of the stream from one with an owner's log
    /// of it, the older or the newest, and from one with its batch; not from one that was away
    /// too, nor one that gave the stream up. Off, from the batch alone.
    #[test]
    fn a_node_that_was_away_hears_of_the_stream_from_one_with_a_log_of_it() {
        let learns = |r, change: fn(&mut State), from| {
            let m = OwnedSettle {
                away: 0b00011,
                trims: true,
                ..plain(r, ABC, 0b11001)
            };
            let mut s = State::default();
            change(&mut s);
            m.learns(&s, 0, from)
        };
        let off = off(|r| r.asks_owned = false);
        let log = |s: &mut State| s.nodes[1].log = true;
        let batch = |s: &mut State| s.nodes[1].batch = true;
        assert!(learns(ALL, |_| {}, 0b00100) && !learns(off, |_| {}, 0b00100));
        assert!(!learns(ALL, |_| {}, 0b11010));
        assert!(!learns(ALL, |s| s.nodes[2].released = true, 0b11110));
        assert!(learns(ALL, log, 0b00010) && !learns(off, log, 0b00010));
        assert!(learns(ALL, batch, 0b00010) && learns(off, batch, 0b00010));
    }

    /// Why (`keeps_ckpt`): a copy brings its checkpoint, and one without drops none; off, it is
    /// dropped whatever either had.
    #[test]
    fn a_copy_brings_its_checkpoint_and_drops_none() {
        let after = |r, mine, theirs| {
            let mut n = Node {
                batch: true,
                log: true,
                ckpt: mine,
                ..Default::default()
            };
            model(r).take_ckpt(&mut n, true, theirs);
            n.ckpt
        };
        assert!(after(ALL, true, false) && after(ALL, false, true));
        assert!(!after(ALL, false, false));
        assert!(!after(off(|r| r.keeps_ckpt = false), true, true));
    }

    /// Why: a claim that dies in its takeover won first, and to win it needs a majority of the old
    /// list, whichever list its promises named: else its log is on nodes no claim could reach.
    #[test]
    fn a_claim_dies_in_its_takeover_only_after_a_majority_of_the_old_list() {
        let m = OwnedSettle {
            dies: true,
            ..model(ALL)
        };
        for (strays, won) in [(0b00001, false), (0b00011, false), (0b00111, true)] {
            for dead_heard in [0, 0b01] {
                let mut s = State {
                    dead_heard,
                    dead_has: true,
                    ..Default::default()
                };
                for n in nodes(strays) {
                    s.nodes[n].stray = true;
                }
                let mut out = vec![];
                m.next(&s, &mut out);
                let died = out.iter().any(|t| t.nodes.iter().any(|c| c.dead));
                assert_eq!(died, won, "promises of {strays:b}");
            }
        }
    }

    /// Why (symmetry): only nodes of the same lists are alike: sorted among themselves, and
    /// never exchanged with one of another group.
    #[test]
    fn only_nodes_of_the_same_lists_are_exchanged() {
        let m = OwnedSettle {
            r: ALL,
            ckpts: false,
            dies: false,
            wipes: false,
            late: false,
            trims: false,
            classed: false,
            lost: false,
            old: ABC,
            new: 0b11100,
            away: 0,
        };
        let on = |n: usize| {
            let mut s = State::default();
            s.nodes[n].batch = true;
            s
        };
        let to = [0, 1, 2, 3, 4].map(|n| m.canonicalize(on(n)));
        assert_eq!(to, [on(1), on(1), on(2), on(4), on(4)]);
    }

    /// The configs fast enough for a test built without optimisation (cargo-mutants'): the
    /// states each explores, or where it stops at the invariant it breaks.
    const FAST: [(&str, usize); 47] = [
        ("owned_settle/MC_owned_settle_away_trimmed_unasked", 62504),
        ("owned_settle/MC_owned_settle_late_replace_all", 9216),
        ("owned_settle/MC_owned_settle_late_replace_pair", 79028),
        ("owned_settle/MC_owned_settle_late_before_named", 1178),
        ("owned_settle/MC_owned_settle_late_single", 14587),
        ("owned_settle/MC_owned_settle_emptied_shrink_single", 72770),
        ("owned_settle/MC_owned_settle_emptied_replace_pair", 56726),
        ("owned_settle/MC_owned_settle_emptied_counts", 50046),
        ("owned_settle/MC_owned_settle_emptied_serves", 47886),
        ("owned_settle/MC_owned_settle_lost_replace_all", 3444),
        ("owned_settle/MC_owned_settle_lost_replace_pair", 33664),
        ("owned_settle/MC_owned_settle_lost_config_named", 197),
        ("owned_settle/MC_owned_settle_trims_raise_single", 3100),
        ("owned_settle/MC_owned_settle_trims_raise", 55596),
        ("owned_settle/MC_owned_settle_classed_replace_all", 7148),
        ("owned_settle/MC_owned_settle_classed_raise", 55694),
        ("owned_settle/MC_owned_settle_classed_unasked", 4945),
        ("owned_settle/MC_owned_settle_away_single", 73106),
        ("owned_settle/MC_owned_settle_away_forgot", 21149),
        ("owned_settle/MC_owned_settle_away_joiner_forgot", 31271),
        ("owned_settle/MC_owned_settle_away_joiner", 396276),
        ("owned_settle/MC_owned_settle_away_back_empty", 128430),
        ("owned_settle/MC_owned_settle_away_back_uncounted", 76827),
        ("owned_settle/MC_owned_settle_away_late", 28684),
        ("owned_settle/MC_owned_settle_away_late_untaken", 25519),
        ("owned_settle/MC_owned_settle_unheld", 16390),
        ("owned_settle/MC_owned_settle_dies_replace_all", 19934),
        ("owned_settle/MC_owned_settle_dies_replace_all_ckpt", 21802),
        (
            "owned_settle/MC_owned_settle_dies_replace_all_refused",
            3107,
        ),
        (
            "owned_settle/MC_owned_settle_dies_replace_all_refused_ckpt",
            21986,
        ),
        ("owned_settle/MC_owned_settle_raise_single", 1676),
        ("owned_settle/MC_owned_settle_replace_pair", 33664),
        ("owned_settle/MC_owned_settle_replace_all", 3444),
        ("owned_settle/MC_owned_settle_ckpt_replace_all", 7500),
        ("owned_settle/MC_owned_settle_config_counts_all", 2877),
        ("owned_settle/MC_owned_settle_early_pull_one_new", 14882),
        ("owned_settle/MC_owned_settle_newer_list", 2242),
        ("owned_settle/MC_owned_settle_ckpt_dropped", 83780),
        ("owned_settle/MC_owned_settle_shrink_even_single", 2896),
        ("owned_settle/MC_owned_settle_follow_first", 4540),
        ("owned_settle/MC_owned_settle_shrink_single", 43170),
        ("owned_settle/MC_owned_settle_gained_only_single", 21400),
        ("owned_settle/MC_owned_settle_early_pull", 18224),
        ("owned_settle/MC_owned_settle_fenced_single", 18597),
        ("owned_settle/MC_owned_settle_older_log", 12047),
        ("owned_settle/MC_owned_settle_unheard", 17027),
        ("owned_settle/MC_owned_settle_old_list_source", 18624),
    ];

    /// The others (CI's models job runs them, built with optimisation:
    /// `cargo test --release -p leader0-models -- --include-ignored`).
    const BIG: [(&str, usize); 30] = [
        ("owned_settle/MC_owned_settle_away_trimmed", 191840),
        ("owned_settle/MC_owned_settle_away_trimmed_replace", 6009306),
        ("owned_settle/MC_owned_settle_late_raise_pair", 1123842),
        ("owned_settle/MC_owned_settle_emptied_shrink", 151258),
        ("owned_settle/MC_owned_settle_emptied_raise", 84334),
        ("owned_settle/MC_owned_settle_lost_raise_pair", 382400),
        ("owned_settle/MC_owned_settle_trims_raise_pair", 101536),
        ("owned_settle/MC_owned_settle_trims_replace_pair", 73868),
        ("owned_settle/MC_owned_settle_trims_older_handed", 4323297),
        ("owned_settle/MC_owned_settle_classed_raise_pair", 1245372),
        ("owned_settle/MC_owned_settle_away_even", 845188),
        ("owned_settle/MC_owned_settle_away_emptied", 603220),
        ("owned_settle/MC_owned_settle_away_emptied_counts", 339762),
        ("owned_settle/MC_owned_settle_away_replace", 1721172),
        ("owned_settle/MC_owned_settle_dies_trimmed", 373127),
        ("owned_settle/MC_owned_settle_dies_ckpt", 440913),
        ("owned_settle/MC_owned_settle_dies_older_refused", 222492),
        (
            "owned_settle/MC_owned_settle_dies_older_refused_ckpt",
            394415,
        ),
        ("owned_settle/MC_owned_settle_ckpt_shrink", 138624),
        ("owned_settle/MC_owned_settle_ckpt_replace", 6791460),
        ("owned_settle/MC_owned_settle_config_counts", 832610),
        ("owned_settle/MC_owned_settle_shrink_even", 992681),
        ("owned_settle/MC_owned_settle_shrink", 19391734),
        ("owned_settle/MC_owned_settle_shrink_two", 8650794),
        ("owned_settle/MC_owned_settle_raise", 7102376),
        ("owned_settle/MC_owned_settle_replace", 1233896),
        ("owned_settle/MC_owned_settle_replace_two", 3617404),
        ("owned_settle/MC_owned_settle_gained_only", 4184438),
        ("owned_settle/MC_owned_settle_early_pull_raise", 2654018),
        ("owned_settle/MC_owned_settle_fenced", 11883238),
    ];

    /// Each config of `pinned` ends as `cases` says, in the states pinned.
    fn as_pinned(pinned: &[(&str, usize)]) {
        let all = cases();
        let mut got = vec![];
        for &(name, _) in pinned {
            let c = all.iter().find(|c| c.name == name).expect("a case");
            let r = (c.run)();
            assert_eq!(r.violated, c.expect, "{name}");
            got.push((name, r.distinct));
        }
        assert_eq!(got, pinned.to_vec());
    }

    /// Every config of the pull request's job is pinned in `FAST` or `BIG`, once.
    #[test]
    fn every_config_is_pinned_once() {
        let mut pinned: Vec<&str> = FAST.iter().chain(&BIG).map(|p| p.0).collect();
        pinned.sort();
        let mut all: Vec<&str> = (cases().iter().filter(|c| !c.nightly).map(|c| c.name)).collect();
        all.sort();
        assert_eq!(pinned, all);
    }

    /// The design holds and each rule's off config breaks the invariant it is for, in the
    /// states pinned (cargo-mutants runs tests, not `pr`).
    #[test]
    fn the_settle_holds_and_each_rule_is_needed() {
        as_pinned(&FAST);
    }

    /// `the_settle_holds_and_each_rule_is_needed` at the bigger bounds.
    #[test]
    #[ignore = "minutes unoptimised: CI's models job runs it with --include-ignored, in release"]
    fn the_settle_holds_and_each_rule_is_needed_at_the_bigger_bounds() {
        as_pinned(&BIG);
    }
}
