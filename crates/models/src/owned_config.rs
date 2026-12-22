//! An owned stream's configurations, one a claim (`OwnedConfig`): Matchmaker Paxos's per-round
//! configuration and its retirement rule, with Delos's reconfiguration by sealing, kept on the
//! stream's own nodes rather than in the control plane.
//!
//! Sources (spec/OWNED.md §11 cites them in full):
//! - Matchmaker Paxos (Whittaker et al., JSys 1(1), 2021; arXiv 2007.09468): the proposer of
//!   round `i` registers its configuration `C_i` and learns every earlier one not retired,
//!   `H_i` (§3.2, MatchA/MatchB); it runs phase 1 against a quorum of every configuration in
//!   `H_i`, then phase 2 in `C_i` alone (§3.2, proof §3.3); configurations below `i` may be
//!   retired once a value is chosen in round `i`, or round `i`'s phase 1 found none (§3.5,
//!   scenarios 1-3; proof in appendix A).
//! - Delos (Balakrishnan et al., OSDI 2020, §3.2): a reconfiguration seals the active segment
//!   and reads its tail; an append on a sealed segment fails. Its erratum (Geraghty,
//!   Balakrishnan, Mapara, Devecsery, 11 July 2025): a tail check must be linearized before its
//!   seal check, and an append before its seal check, or an acknowledged append can fall past
//!   the tail the reconfiguration read.
//!
//! Here a claim is a round: claim `c` runs at epoch `c + 1`, and its configuration `C_c` is the
//! stream's nodes by the list its node goes by (`view[c]`), chosen alongside the claim. The
//! matchmakers are the stream's nodes: a promise records `C_c` in the node's chain
//! (`register_at_promise`), so every later claim meets it (each claim's promises are a quorum of
//! every configuration it heard of). The seal is the promise's fence: a node fenced at a claim's
//! epoch refuses the older owner's appends. Configuration ids: 0 is the one an owner held the
//! stream under before (`lists[0]`, registered on each of its nodes), `c + 1` is `C_c`.
//!
//! Up to five nodes and the lists of a scenario (`Scenario`): raises, shrinks (to a minority of
//! the old list too) and a skipped list. Each node goes by the next list at its own time, and
//! settles under it at another. Three starts (`Start`): claim 0 established (each least promise
//! set and adoption majority an initial state); an owner before it and claim 0's promise round
//! to run, lists changing meanwhile; and an unclaimed stream, no configuration registered, a
//! plain writer acknowledging on one copy (`k = 1`, spec/OWNED.md §4). Claim 1 starts once
//! claim 0 is established (rival rounds are `OwnedStreams`'s subject).
//!
//! A node serves (`serves`: answers a claim's promises, takes the owner's appends and
//! adoption) while it holds the stream by its list, and, with `serve_until_retired`, while a
//! configuration naming it is not retired there.
//!
//! Actions:
//! - `Write(n, m)`: the plain writer's batch at a node that holds the stream by its list and has
//!   recorded no promise (`plain_write_refused`); with `joint_ack`, on one such node `m` of each
//!   list it went by since as well.
//! - `Adopt(n)` (`Node::adopt_list`): node `n` goes by the next list (a skipper, the one after
//!   it), and names the one it left in its promises till it settles (`since`).
//! - `Settle(n)` (`Node::hand_off`: `follow_peers`, `pull_copies`, `record_handed_off`): with
//!   `settle_waits`, once every node of each list it went by since goes by its list or a newer
//!   one, and (`wait_hand_off`) one its list drops has handed off; one down that its list drops
//!   passes (`forget_dropped`), and is recorded (`heeds_forgotten`). It takes the fences of
//!   every node of them it reaches (an owned copy comes with its fence), with `settle_pulls`
//!   their entries and the plain writer's batches of its own list's nodes, and with
//!   `pull_chain` their chains. A crash between adopting and settling is a state like any:
//!   both are durable.
//! - `HandOff(n)` (`Node::hand_off`, `hand_off_stream`): a node its list drops gives the nodes of
//!   that list its plain batches (with `settle_pulls`), and then answers that it settled.
//! - `Crash(n)`, `Restart(n)`: a node of `downs` goes down, keeping what it holds, and comes
//!   back; down, it takes no step and serves nothing.
//! - `Promise(c, n)`: a node that serves records claim `c`'s fence (the seal), registers `C_c`
//!   (`register_at_promise`), and hands over its chain (configurations not retired), the lists
//!   it goes by and went by since (`lists_in_replies`, `Node::owner_lists`), its entries and its
//!   owner's log. A node holding a writer's batch and no owner's log refuses, raising nothing,
//!   and so (`heeds_forgotten`) does one holding no owner's log while a node its settle passed
//!   down has not handed off. With `tail_after_seal` off the look (`Peek`) is a step before the
//!   record.
//! - `Own(c)`: claim `c`'s promises are a majority of every configuration it heard of (rule
//!   `phase1_all`; off, of its own alone) and of every list named, every node of each while no
//!   owner's log was handed over (the fence-set rule).
//! - `Adopt(0, n)`, and `Adopt(1, m)` (one step: a majority `m` of `C_1` that serves): the
//!   claim's log and chain taken, the claim established once a majority of its configuration
//!   took it.
//! - `Retire(c, n)` (Matchmaker GarbageA, node by node): node `n` forgets every configuration
//!   below `c + 1`; with `retire_after_adopt`, only once claim `c` is established.
//! - The first claim's append of X in `C_0`, at each node that serves: with
//!   `append_before_seal_check`, its store and fence check one step (the erratum's rule); off,
//!   the check (`Check(n)`) a step before the store (`Store(n)`). Acknowledged once a majority
//!   of `C_0` took it.
//! - `Append`: claim 1's entry Y at the first position, if its log lacks X.
//! - `Release(n)`: a node its list leaves out drops the stream; with `release_after_retire`, only
//!   once every configuration naming it is retired there.
//!
//! Invariants: `NoLostAck` (an established later claim holds an acknowledged X), `Agreement`
//! (X and Y are not both acknowledged at one position), `AckKept` (an acknowledged X is on a
//! majority of `C_0`, or of `C_1` once claim 1 took it: what a node that serves keeps, a claim
//! that must meet the configuration can find) and `ExclusiveMode` (an acknowledged plain batch
//! and a successful claim do not coexist). And a reachability check, not a safety property
//! (`goal`): `ClaimEstablished` once claim 1 is established after every node the last list
//! leaves out went by it first, which `MC_owned_config_shrink_half_live` must reach and, with
//! `serve_until_retired` off, `MC_owned_config_shrink_half_stuck` must not.
//!
//! Each rule is a switch, and each off config fails (see `cases`). At these bounds (two claims,
//! the second after the first is established) two things are not rules, as no config could
//! fail without them: a retirement carrying its configuration (Matchmaker Paxos's GarbageA
//! `(i, C_i)`; spec/OWNED.md §11.3 says what that does and does not show), and a released
//! node's silence (a released node has retired every configuration naming it, so it serves
//! none).
//!
//! What no action or invariant reads any more is cleared (`forget_dead`): each cleared field is
//! read only under a guard that no longer holds, or only to be copied into another cleared
//! alike. It merges states and takes no step away.

use crate::checker::{Case, CheckResult, Model, check_safety};

const N: usize = 5;
const ABC: u8 = 0b00111;
const ABCDE: u8 = 0b11111;
const CLAIMS: usize = 2;

fn majority(mask: u8) -> u32 {
    mask.count_ones() / 2 + 1
}

#[derive(Clone, Copy)]
struct Rules {
    phase1_all: bool,
    register_at_promise: bool,
    /// A settle takes the entries and writer evidence of every node of each list it went by
    /// since that it can reach: a plain batch of its own list's nodes by its follow
    /// (`Node::follow_peers`), one of a node its list drops by that node's own hand-off
    /// (`HandOff`, `Node::hand_off_stream`). Off, neither.
    settle_pulls: bool,
    /// A node settles only once every node of each list it went by since goes by its list or a
    /// newer one (`Node::peers_go_by`, Placement rule `settle_waits`): no node of the old list
    /// takes a plain write by it after the settle. Off, it settles at once.
    settle_waits: bool,
    /// The settle's pull takes the chains too (the configurations each node holds not retired),
    /// not only the entries and evidence. Off, a node learns a configuration only by its own
    /// promise or adoption.
    pull_chain: bool,
    /// A node not settled acknowledges a plain batch only once it is on `copies` nodes of each
    /// list it went by since as well (Placement rule `joint_ack`): a claim by a node still on
    /// that list meets it. Off, its own copy acknowledges it.
    joint_ack: bool,
    retire_after_adopt: bool,
    append_before_seal_check: bool,
    tail_after_seal: bool,
    lists_in_replies: bool,
    /// A node its list leaves out still serves claims and the owner's appends while a
    /// configuration naming it is not retired there (Matchmaker Paxos: a configuration's
    /// acceptors serve till it is retired). Off, it stops once its list leaves it out, and a
    /// shrink below a majority of the old configuration can establish no claim again.
    serve_until_retired: bool,
    /// A node its list leaves out releases the stream only once it has retired every
    /// configuration that names it: till then a later claim may need it, and it may hold the
    /// only copies of an acknowledged entry that a majority of a configuration still counts on
    /// (`Node::hand_off`). Off, it releases as soon as its list leaves it out.
    release_after_retire: bool,
    /// A settle waits for a node of a list since that its own list drops, and that answers, to
    /// have handed off what it held (the Placement answer's `settled`), not only to go by the
    /// list: a settle follows the peers of its own list alone (`Node::follow_peers`), so a
    /// dropped node's plain batch reaches the new nodes only by that node's own hand-off
    /// (`HandOff`). Off (the code before it), going by the list is enough.
    wait_hand_off: bool,
    /// A settle passes a node a list since names and its own list drops that is down (Placement
    /// rule `forget_dropped`, `Node::peers_go_by`): one removed for good holds no settle up.
    /// Off, it waits for it, as for any.
    forget_dropped: bool,
    /// A node whose settle passed a dropped node that was down records it (`forgot`), and
    /// promises no claim while it holds no owner's log and a node it forgot has not handed off
    /// (`Node::owned_control`): that node may hold a plain batch acknowledged on it alone,
    /// which no node of the new list holds. Off (the code before it), nothing is recorded.
    heeds_forgotten: bool,
}

const ALL: Rules = Rules {
    phase1_all: true,
    register_at_promise: true,
    settle_pulls: true,
    settle_waits: true,
    pull_chain: true,
    joint_ack: true,
    retire_after_adopt: true,
    append_before_seal_check: true,
    tail_after_seal: true,
    lists_in_replies: true,
    release_after_retire: true,
    wait_hand_off: true,
    forget_dropped: true,
    heeds_forgotten: true,
    serve_until_retired: true,
};

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct State {
    // per node, durable
    list: [u8; N],
    /// The lists the node went by since it last settled (bit `l`: `lists[l]`), which its
    /// promises name (`Node::owner_lists`) until it settles under its own.
    since: [u8; N],
    fence: [u8; N],
    /// Configuration ids registered at the node (bit 0: the stream's first; bit `c + 1`:
    /// claim `c`'s), and those it retired.
    chain: [u8; N],
    retired: [u8; N],
    x: u8,
    /// Nodes holding an owner's log (adopted a claim's, or pulled one).
    olog: u8,
    /// Nodes holding the plain writer's batch.
    wev: u8,
    released: u8,
    // claims
    promised: [u8; CLAIMS],
    /// Configurations each claim heard of, whether its promises handed over X and an owner's
    /// log, and, with `tail_after_seal` off, what each node's early look saw.
    heard: [u8; CLAIMS],
    /// The lists the promising nodes went by (`Node::owner_lists`), by index.
    lists_heard: [u8; CLAIMS],
    logx: [bool; CLAIMS],
    logged: [bool; CLAIMS],
    peeked: [u8; CLAIMS],
    peek_x: [u8; CLAIMS],
    owns: [bool; CLAIMS],
    adopted: [u8; CLAIMS],
    established: [bool; CLAIMS],
    // appends
    checked: u8,
    took_x: u8,
    x_acked: bool,
    y_acked: bool,
    w_acked: bool,
    /// Every node the last list leaves out went by it before claim 1 had a promise (read only
    /// by the reachability check, `goal`).
    left_first: bool,
    // faults
    /// Nodes down: they take no step, and keep what they hold.
    down: u8,
    /// Nodes its list drops that handed off what they held under it (`HandOff`).
    handed: u8,
    /// The nodes each node's settles passed down (`heeds_forgotten`).
    forgot: [u8; N],
}

struct OwnedConfig {
    r: Rules,
    lists: &'static [u8],
    /// The list each claim's node goes by.
    view: [u8; CLAIMS],
    /// Nodes that go from list 0 straight to list 2.
    skippers: u8,
    writer: bool,
    /// Groups of nodes alike in every list (symmetry reduction sorts each).
    groups: &'static [u8],
    /// Where the stream starts.
    start: Start,
    /// A reachability check (`ClaimEstablished`, violated once claim 1 is established after
    /// every node the last list leaves out went by it first): the design's progress, not a
    /// safety property.
    goal: bool,
    /// Nodes that may go down and come back (`Crash`, `Restart`).
    downs: u8,
}

/// The stream's state when the model starts.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Start {
    /// Claim 0 established on each least promise set and adoption majority.
    Claimed,
    /// An owner held it before (every node of `lists[0]` holds its log), and claim 0 runs its
    /// promise round, lists changing meanwhile.
    OwnedBefore,
    /// Unclaimed, a plain writer acknowledging on one node.
    Writer,
}

impl OwnedConfig {
    fn epoch(c: usize) -> u8 {
        c as u8 + 1
    }

    /// The nodes of configuration `id`.
    fn config(&self, id: usize) -> u8 {
        match id {
            0 => self.lists[0],
            _ => self.lists[self.view[id - 1] as usize],
        }
    }

    /// Whether claim `c`'s promises are what it needs.
    fn phase1(&self, s: &State, c: usize) -> bool {
        let p = s.promised[c];
        let ids = match self.r.phase1_all {
            true => s.heard[c] | 1 << (c + 1),
            false => 1 << (c + 1),
        };
        let lists = (0..self.lists.len())
            .filter(|&l| s.lists_heard[c] & 1 << l != 0)
            .map(|l| self.lists[l]);
        let configs = (0..=CLAIMS)
            .filter(|&id| ids & 1 << id != 0)
            .map(|id| self.config(id));
        configs.chain(lists).all(|of| {
            let need = match s.logged[c] {
                true => majority(of),
                false => of.count_ones(),
            };
            (p & of).count_ones() >= need
        })
    }

    /// Whether node `n` may release the stream: its list leaves it out. (Waiting until no
    /// configuration it has not retired names it is for liveness: a shrink below a majority
    /// of an old configuration needs the leaving nodes' promises until it is retired.)
    fn may_release(&self, s: &State, n: usize) -> bool {
        let bit = 1u8 << n;
        let out = self.lists[s.list[n] as usize] & bit == 0 && s.released & bit == 0;
        // (every configuration naming it retired here: `release_after_retire`)
        let mut named = (0..=CLAIMS).filter(|&id| self.config(id) & bit != 0);
        let retired = named.all(|id| s.retired[n] & 1 << id != 0);
        out && (!self.r.release_after_retire || retired)
    }

    /// Whether node `n` holds the stream by the list it goes by: only such a node answers an
    /// owner's request (`Node::owned_control`, "this node is not one of the stream's").
    /// The nodes of any list: the others take no step.
    fn members(&self) -> u8 {
        self.lists.iter().fold(0, |a, &l| a | l)
    }

    /// Whether node `n` serves the claims' promises and the owner's appends: it holds the
    /// stream by its list, or (`serve_until_retired`) a configuration naming it, claim 0's
    /// before an owner's or one a claim took, is not retired there. A node down serves nothing.
    fn serves(&self, s: &State, n: usize) -> bool {
        let bit = 1u8 << n;
        let named = |id: usize| {
            let exists = match id {
                0 => self.start != Start::Writer,
                _ => s.owns[id - 1],
            };
            exists && self.config(id) & bit != 0 && s.retired[n] & 1 << id == 0
        };
        (s.released | s.down) & bit == 0
            && (self.holds(s, n) || self.r.serve_until_retired && (0..=CLAIMS).any(named))
    }

    fn holds(&self, s: &State, n: usize) -> bool {
        self.lists[s.list[n] as usize] & 1 << n != 0
    }

    fn next_list(&self, s: &State, n: usize) -> Option<u8> {
        let at = s.list[n] as usize;
        if at + 1 >= self.lists.len() {
            return None;
        }
        let skip = self.skippers & 1 << n != 0 && at == 0 && self.lists.len() > 2;
        Some(if skip { 2 } else { at as u8 + 1 })
    }
}

impl OwnedConfig {
    /// What no action or invariant reads any more, cleared, so states alike in all that is
    /// read are one: each cleared field is read only under a guard that no longer holds, or
    /// (the chains and owner's logs once the last claim owns the stream) only to be copied
    /// into another field cleared alike.
    fn forget_dead(&self, mut s: State) -> State {
        for c in 0..CLAIMS {
            // (a claim's promise round, once it owns the stream: `Promise` and `Own` need
            // `!owns`; its `heard` stays, `Adopt` carries it)
            if s.owns[c] {
                (s.promised[c], s.lists_heard[c], s.logged[c]) = (0, 0, false);
                (s.peeked[c], s.peek_x[c]) = (0, 0);
            }
        }
        // (claim 1's adoption, once established: `Adopt(1, m)` needs `!established`)
        if s.established[1] {
            (s.adopted[1], s.heard[1]) = (0, 0);
        }
        // (once the last claim owns the stream no promise is left: the chains and the owner's
        // logs are read only by a promise, and by a settle that copies them into each other)
        if s.owns[CLAIMS - 1] {
            (s.chain, s.olog) = ([0; N], 0);
            // (and what the settles passed down: read only by a promise)
            s.forgot = [0; N];
        }
        // (the append's progress, once acknowledged: it needs `!x_acked`)
        if s.x_acked {
            (s.checked, s.took_x) = (0, 0);
        }
        // (a released node takes no step and is no source: its list, settling, fence and
        // retirement are read no more)
        for n in (0..N).filter(|&n| s.released & 1 << n != 0) {
            (s.list[n], s.since[n], s.fence[n], s.retired[n]) = (0, 0, 0, 0);
        }
        s
    }
}

impl Model for OwnedConfig {
    type State = State;

    fn init(&self) -> Vec<State> {
        let mut s = State::default();
        // (configuration 0, the one an owner held the stream under before, on each of its
        // nodes; a stream no owner has held has none registered anywhere)
        for n in 0..N {
            if self.lists[0] & 1 << n != 0 && self.start != Start::Writer {
                s.chain[n] = 1;
            }
        }
        match self.start {
            Start::Writer => return vec![s],
            Start::OwnedBefore => {
                s.olog = self.lists[0];
                return vec![s];
            }
            Start::Claimed => {}
        }
        // An owner held the stream before (every node of `lists[0]` holds its log), so claim 0
        // needed a majority of each configuration: its promises `p` (a least such set; its
        // configuration registered there), its log adopted on a majority `m` of `C_0`.
        let c0 = self.config(1);
        s.olog = self.lists[0];
        let enough = |p: u8| {
            [self.lists[0], c0]
                .iter()
                .all(|&of| (p & of).count_ones() >= majority(of))
        };
        let least = |p: u8| enough(p) && (0..N).all(|n| p & 1 << n == 0 || !enough(p & !(1 << n)));
        // (each of them a node that holds the stream by the first list, the one every node
        // goes by at the start)
        let holders = self.lists[0];
        let mut out = vec![];
        for p in (1..=ABCDE).filter(|&p| p & !holders == 0 && least(p)) {
            let of = c0 & holders;
            for m in (1..=ABCDE).filter(|&m| m & !of == 0 && m.count_ones() == majority(c0)) {
                let mut t = s;
                for n in (0..N).filter(|&n| p & 1 << n != 0) {
                    t.fence[n] = 1;
                    if self.r.register_at_promise {
                        t.chain[n] |= 0b10;
                    }
                }
                t.promised[0] = p;
                t.heard[0] = 1;
                t.logged[0] = true;
                (t.owns[0], t.established[0]) = (true, true);
                t.adopted[0] = m;
                t.olog |= m;
                for n in (0..N).filter(|&n| m & 1 << n != 0) {
                    t.fence[n] = 1;
                    t.chain[n] |= 0b11;
                }
                out.push(t);
            }
        }
        out
    }

    /// Nodes alike in a group are sorted by their state, and every mask and per-node field
    /// permuted to match.
    fn canonicalize(&self, s: State) -> State {
        let s = self.forget_dead(s);
        let key = |n: usize| {
            let b = |m: u8| m & 1 << n != 0;
            (
                (s.list[n], s.since[n], s.fence[n], s.chain[n], s.retired[n]),
                (b(s.x), b(s.olog), b(s.wev), b(s.released)),
                (
                    b(s.promised[0]),
                    b(s.promised[1]),
                    b(s.adopted[0]),
                    b(s.adopted[1]),
                ),
                (
                    b(s.peeked[1]),
                    b(s.peek_x[1]),
                    b(s.peeked[0]),
                    b(s.peek_x[0]),
                ),
                (b(s.checked), b(s.took_x), b(s.down), b(s.handed)),
                s.forgot[n],
            )
        };
        let mut order: [usize; N] = std::array::from_fn(|n| n);
        for &g in self.groups {
            let mut members: Vec<usize> = (0..N).filter(|&n| g & 1 << n != 0).collect();
            let slots = members.clone();
            members.sort_by_key(|&n| key(n));
            for (slot, n) in slots.into_iter().zip(members) {
                order[slot] = n;
            }
        }
        let p = |m: u8| {
            (0..N)
                .filter(|&j| m & 1 << order[j] != 0)
                .fold(0u8, |a, j| a | 1 << j)
        };
        let mut t = s;
        for (j, &i) in order.iter().enumerate() {
            (t.list[j], t.since[j], t.fence[j]) = (s.list[i], s.since[i], s.fence[i]);
            (t.chain[j], t.retired[j]) = (s.chain[i], s.retired[i]);
            t.forgot[j] = p(s.forgot[i]);
        }
        (t.x, t.olog, t.wev) = (p(s.x), p(s.olog), p(s.wev));
        t.released = p(s.released);
        (t.checked, t.took_x) = (p(s.checked), p(s.took_x));
        (t.down, t.handed) = (p(s.down), p(s.handed));
        for c in 0..CLAIMS {
            (t.promised[c], t.adopted[c]) = (p(s.promised[c]), p(s.adopted[c]));
            (t.peeked[c], t.peek_x[c]) = (p(s.peeked[c]), p(s.peek_x[c]));
        }
        t
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        // (the nodes that take a plain batch: up, and no promise recorded there,
        // `plain_write_refused`)
        let unfenced = (0..N)
            .filter(|&j| s.fence[j] == 0 && (s.released | s.down) & 1 << j == 0)
            .fold(0u8, |a, j| a | 1 << j);
        // Write(n, m): the plain writer's batch at one copy, at a node that holds the stream by
        // the list it goes by and has recorded no promise. With `joint_ack`, a node not settled
        // acknowledges it only once one node of each list it went by since holds it too
        // (`Node::joint`, `joint_met`): `m`, a least such set of nodes that take it.
        if self.writer {
            for n in 0..N {
                let bit = 1 << n;
                if !self.holds(s, n) || unfenced & bit == 0 || s.wev & bit != 0 {
                    continue;
                }
                let of: Vec<u8> = (0..self.lists.len())
                    .filter(|&l| self.r.joint_ack && s.since[n] & 1 << l != 0)
                    .map(|l| self.lists[l] & unfenced)
                    .collect();
                let met = |m: u8| of.iter().all(|&l| m & l != 0);
                let least =
                    |m: u8| met(m) && (0..N).all(|j| m & 1 << j == 0 || !met(m & !(1 << j)));
                for m in (0..=ABCDE).filter(|&m| least(m)) {
                    let mut t = *s;
                    t.wev |= bit | m;
                    t.w_acked = true;
                    out.push(t);
                }
            }
        }
        for n in 0..N {
            let bit = 1u8 << n;
            if s.released & bit != 0 {
                continue;
            }
            if self.members() & bit == 0 {
                continue;
            }
            // Crash(n), Restart(n): a node of `downs` goes down, keeping what it holds, and
            // comes back
            if self.downs & bit != 0 {
                let mut t = *s;
                t.down ^= bit;
                out.push(t);
            }
            if s.down & bit != 0 {
                continue;
            }
            // Adopt(n) (`Node::adopt_list`): the next list (a skipper, the one after it); the
            // one it left is named by its promises till it settles (`since`, a node it leaves
            // out answers no promise)
            if let Some(l) = self.next_list(s, n) {
                let mut t = *s;
                t.list[n] = l;
                t.handed &= !bit;
                if self.lists[l as usize] & bit != 0 {
                    t.since[n] |= 1 << s.list[n];
                }
                let last = self.lists.len() - 1;
                let leavers = self.members() & !self.lists[last];
                let left = (0..N).all(|j| leavers & 1 << j == 0 || t.list[j] as usize == last);
                if self.goal && left && s.promised[1] == 0 && !s.owns[1] {
                    t.left_first = true;
                }
                out.push(t);
            }
            // Settle(n) (`Node::pull_copies`, `hand_off`'s follow, then `record_handed_off`):
            // with `settle_pulls`, the chain, entries and writer evidence of every node of each
            // list it went by since (a crash before it is a state like any: the adopted list and
            // `since` are durable)
            // (a node down that its list drops passes, with `forget_dropped`; one up that it
            // drops, with `wait_hand_off`, once it handed off)
            let cur = self.lists[s.list[n] as usize];
            let waited = |all: u8| {
                (0..N).all(|j| {
                    let (b, dropped) = (1u8 << j, cur & 1 << j == 0);
                    if all & b == 0 || s.released & b != 0 {
                        return true;
                    }
                    if s.down & b != 0 {
                        return dropped && self.r.forget_dropped;
                    }
                    let handed = !dropped || !self.r.wait_hand_off || s.handed & b != 0;
                    s.list[j] >= s.list[n] && handed
                })
            };
            let since_nodes = (0..self.lists.len())
                .filter(|&l| s.since[n] & 1 << l != 0)
                .fold(0u8, |a, l| a | self.lists[l]);
            if s.since[n] != 0 && (!self.r.settle_waits || waited(since_nodes)) {
                let of: Vec<u8> = (0..self.lists.len())
                    .filter(|&l| s.since[n] & 1 << l != 0)
                    .map(|l| self.lists[l])
                    .collect();
                let all = of.iter().fold(0u8, |a, &l| a | l);
                // (every node of them it can reach: `follow_peers` follows each peer, and waits
                // for one it cannot reach, `MC_owned_writer_copies_shrink_stale`; the plain
                // writer's batches from the nodes of its own list alone, `follow_peers`: a
                // dropped node's come by its own hand-off)
                let reach = !s.released & !s.down & !bit;
                let (m, plain) = match self.r.settle_pulls {
                    true => (all & reach, cur & reach),
                    false => (0, 0),
                };
                {
                    let mut t = *s;
                    t.since[n] = 0;
                    if self.r.heeds_forgotten {
                        t.forgot[n] |= all & !cur & s.down;
                    }
                    for src in (0..N).filter(|&src| m & 1 << src != 0) {
                        if self.r.pull_chain {
                            t.chain[n] |= s.chain[src] & !s.retired[src];
                        }
                        // (an owned copy comes with its fence, `pull_copies`: a node new to the
                        // stream refuses a plain write as its sources do)
                        t.fence[n] = t.fence[n].max(s.fence[src]);
                    }
                    for (have, of, from) in [
                        (&mut t.x, s.x, m),
                        (&mut t.olog, s.olog, m),
                        (&mut t.wev, s.wev, plain),
                    ] {
                        if of & from != 0 {
                            *have |= bit;
                        }
                    }
                    out.push(t);
                }
            }
            // HandOff(n) (`Node::hand_off`'s `hand_off_stream`, then its settle): a node its
            // list drops gives the nodes of that list the plain batches it holds, once they are
            // up, and then says it settled
            let to = self.lists[s.list[n] as usize];
            let held = (0..=s.list[n] as usize).any(|l| self.lists[l] & bit != 0);
            if held && !self.holds(s, n) && s.handed & bit == 0 && to & s.down == 0 {
                let mut t = *s;
                t.handed |= bit;
                // (the other half of `settle_pulls`: what a settle takes of a dropped node)
                if self.r.settle_pulls && s.wev & bit != 0 {
                    t.wev |= to & !s.released;
                }
                out.push(t);
            }
            // Release(n)
            if self.may_release(s, n) {
                let mut t = *s;
                t.released |= bit;
                t.x &= !bit;
                t.olog &= !bit;
                t.wev &= !bit;
                t.chain[n] = 0;
                out.push(t);
            }
        }
        for c in 0..CLAIMS {
            let e = Self::epoch(c);
            // (claim 1 once claim 0 holds the stream: rival claims are `OwnedStreams`'s)
            if c > 0 && !s.established[0] {
                continue;
            }
            for n in 0..N {
                let bit = 1u8 << n;
                // (a released node answers no claim: it is not one of the stream's nodes,
                // `Node::owned_control`)
                if !self.serves(s, n) {
                    continue;
                }
                // Peek(c, n): with `tail_after_seal` off, the look before the record.
                if !self.r.tail_after_seal && s.peeked[c] & bit == 0 && s.fence[n] < e && !s.owns[c]
                {
                    let mut t = *s;
                    t.peeked[c] |= bit;
                    if s.x & bit != 0 {
                        t.peek_x[c] |= bit;
                    }
                    out.push(t);
                }
                // Promise(c, n)
                let looked = self.r.tail_after_seal || s.peeked[c] & bit != 0;
                if looked && !s.owns[c] && s.fence[n] < e && s.promised[c] & bit == 0 {
                    let mut t = *s;
                    let written = s.wev & bit != 0 && s.olog & bit == 0;
                    // (`heeds_forgotten`: no promise while a node its settle passed down has not
                    // handed off, unless it holds an owner's log)
                    let forgot =
                        self.r.heeds_forgotten && s.olog & bit == 0 && s.forgot[n] & !s.handed != 0;
                    if !written && !forgot {
                        t.fence[n] = e;
                        if self.r.register_at_promise {
                            t.chain[n] |= 1 << (c + 1);
                        }
                        t.promised[c] |= bit;
                        t.heard[c] |= t.chain[n] & !s.retired[n];
                        if self.r.lists_in_replies {
                            t.lists_heard[c] |= 1 << s.list[n] | s.since[n];
                        }
                        let holds = match self.r.tail_after_seal {
                            true => s.x & bit != 0,
                            false => s.peek_x[c] & bit != 0,
                        };
                        t.logx[c] |= holds;
                        t.logged[c] |= s.olog & bit != 0;
                    }
                    if t != *s {
                        out.push(t);
                    }
                }
                // Adopt(c, n): claim 0 (claim 1's adoption is one step, below)
                if c == 0
                    && s.owns[c]
                    && self.config(c + 1) & bit != 0
                    && s.adopted[c] & bit == 0
                    && s.fence[n] <= e
                {
                    let mut t = *s;
                    t.fence[n] = e;
                    t.adopted[c] |= bit;
                    t.olog |= bit;
                    t.chain[n] |= (s.heard[c] | 1 << (c + 1)) & !s.retired[n];
                    if s.logx[c] {
                        t.x |= bit;
                    }
                    if !t.established[c]
                        && (t.adopted[c] & self.config(c + 1)).count_ones()
                            >= majority(self.config(c + 1))
                    {
                        t.established[c] = true;
                    }
                    out.push(t);
                }
            }
            // Retire(c, n) (Matchmaker GarbageA, node by node: the command reaches each at its
            // own time): node `n` forgets the configurations below claim `c`'s. It need not
            // record `C_c` too (GarbageA's `(i, C_i)`): a node not settled names the lists it
            // went by, and one settled took every configuration a majority registered
            // (`settle_waits`; the review's counterexample, `MC_owned_config_settle_early_owned`)
            let ready = match self.r.retire_after_adopt {
                true => s.established[c],
                false => s.owns[c],
            };
            let below = (1u8 << (c + 1)) - 1;
            // (the last claim's retirement gates nothing but a release, no claim coming after
            // it: it is a step only at a node the last list leaves out)
            let last = self.lists[self.lists.len() - 1];
            let matters = |n: usize| c + 1 < CLAIMS || last & 1 << n == 0;
            if ready {
                for n in (0..N).filter(|&n| {
                    (s.released | s.down) & 1 << n == 0
                        && s.retired[n] & below != below
                        && matters(n)
                }) {
                    let mut t = *s;
                    t.retired[n] |= below;
                    out.push(t);
                }
            }
            // Adopt(1, m): claim 1's log taken by a majority `m` of `C_1` (its chain carried),
            // and the claim established
            if c == 1 && s.owns[c] && !s.established[c] {
                let of = self.config(c + 1);
                let can = (0..N)
                    .filter(|&n| s.fence[n] <= e && self.serves(s, n))
                    .fold(0u8, |a, n| a | 1 << n);
                for m in
                    (1..=ABCDE).filter(|&m| m & !(of & can) == 0 && m.count_ones() == majority(of))
                {
                    let mut t = *s;
                    t.adopted[c] = m;
                    t.olog |= m;
                    t.established[c] = true;
                    for n in (0..N).filter(|&n| m & 1 << n != 0) {
                        t.fence[n] = e;
                        t.chain[n] |= (s.heard[c] | 1 << (c + 1)) & !s.retired[n];
                    }
                    if s.logx[c] {
                        t.x |= m;
                    }
                    out.push(t);
                }
            }
            // Own(c)
            if !s.owns[c] && self.phase1(s, c) {
                let mut t = *s;
                t.owns[c] = true;
                out.push(t);
            }
        }
        // The first claim's append of X in C_0, node by node: with
        // `append_before_seal_check`, each node's store and fence check one step (`Take(n)`,
        // the append linearized before its seal check, the erratum's rule); off, the check
        // (`Check(n)`) a step before the store (`Store(n)`). Acknowledged once a majority of
        // `C_0` took it.
        let c0 = self.config(1);
        if s.established[0] && !s.x_acked {
            for n in 0..N {
                let bit = 1u8 << n;
                if c0 & bit == 0 || s.took_x & bit != 0 || (s.released | s.down) & bit != 0 {
                    continue;
                }
                let open = s.fence[n] <= Self::epoch(0) && self.serves(s, n);
                let checked = s.checked & bit != 0;
                let mut t = *s;
                match (self.r.append_before_seal_check, checked) {
                    (true, _) if open => (t.x, t.took_x) = (s.x | bit, s.took_x | bit),
                    (false, false) if open => t.checked |= bit,
                    (false, true) => (t.x, t.took_x) = (s.x | bit, s.took_x | bit),
                    _ => continue,
                }
                out.push(t);
            }
            if (s.took_x & c0).count_ones() >= majority(c0) {
                let mut t = *s;
                t.x_acked = true;
                out.push(t);
            }
        }
        // Claim 1's entry Y where its log lacks X.
        if s.established[1] && !s.logx[1] && !s.y_acked {
            let mut t = *s;
            t.y_acked = true;
            out.push(t);
        }
    }

    fn check_inv(&self, s: &State, _has_next: bool) -> Result<(), &'static str> {
        if self.goal && s.established[1] && s.left_first {
            return Err("ClaimEstablished");
        }
        if s.w_acked && s.owns.iter().any(|&o| o) {
            return Err("ExclusiveMode");
        }
        if s.x_acked && s.y_acked {
            return Err("Agreement");
        }
        if s.x_acked && s.established[1] && !s.logx[1] {
            return Err("NoLostAck");
        }
        // (an acknowledged X stays on a majority of a configuration a later claim must meet:
        // `C_0`'s, or an established claim's whose log took it)
        let kept = |id: usize| (s.x & self.config(id)).count_ones() >= majority(self.config(id));
        if s.x_acked && !kept(1) && !(s.established[1] && s.logx[1] && kept(2)) {
            return Err("AckKept");
        }
        Ok(())
    }
}

const RAISE: &[u8] = &[ABC, ABCDE];
const SHRINK: &[u8] = &[ABCDE, ABC];
const FIXED: &[u8] = &[ABC];

/// A scenario: `lists`, the claims' views, the skippers, the groups of alike nodes.
fn run(
    r: Rules,
    lists: &'static [u8],
    view: [u8; CLAIMS],
    skippers: u8,
    groups: &'static [u8],
    start: Start,
    downs: u8,
) -> CheckResult {
    check_safety(&OwnedConfig {
        r,
        lists,
        view,
        skippers,
        writer: start == Start::Writer,
        groups,
        start,
        goal: false,
        downs,
    })
}

const ABC_DE: &[u8] = &[ABC, 0b11000];
const ABCD: u8 = 0b01111;
const AB: u8 = 0b00011;
const ABC_D: &[u8] = &[ABC, 0b01000];
const AB_CD: &[u8] = &[AB, 0b01100];
const AB_C_D: &[u8] = &[AB, 0b00100, 0b01000];
const AB_C_DE: &[u8] = &[AB, 0b00100, 0b11000];
const SHRINK_ONE: &[u8] = &[ABCD, ABC];
const SHRINK_HALF: &[u8] = &[ABCD, AB];
const SHRINK_MINORITY: &[u8] = &[ABCDE, AB];
const SKIP_ONE: &[u8] = &[ABC, ABCD, ABC];
const RAISE_ONE: &[u8] = &[ABC, ABCD];
const SHRINK_THREE: &[u8] = &[ABC, AB];
const RAISE_THREE: &[u8] = &[AB, ABC];
const AB_C: &[u8] = &[AB, 0b00100];
const GROW: &[u8] = &[0b00001, ABC];
const A_BC: &[u8] = &[0b00001, 0b00110];

fn off(f: fn(&mut Rules)) -> Rules {
    let mut r = ALL;
    f(&mut r);
    r
}

/// The scenarios, by name: (lists, the claims' views, the skippers, the groups of alike nodes).
type Scenario = (&'static [u8], [u8; CLAIMS], u8, &'static [u8]);

/// ABC -> ABCDE: claim 0 under ABC, claim 1 under ABCDE.
const RAISE_S: Scenario = (RAISE, [0, 1], 0, ABC_DE);
/// Three nodes, small enough for a test built without optimisation: AB -> ABC, and ABC -> AB
/// with a plain writer and every claim from AB.
const RAISE_THREE_S: Scenario = (RAISE_THREE, [0, 1], 0, AB_C);
const SHRINK_THREE_NEW_S: Scenario = (SHRINK_THREE, [1, 1], 0, AB_C);
/// A -> ABC: the nodes that join are a majority of the new list.
const GROW_S: Scenario = (GROW, [0, 1], 0, A_BC);
/// ABCD -> ABC, every claim by a node already on ABC: a plain writer's batch on D, the node
/// leaving, is met only through the lists the claim's nodes name and what they settled.
const SHRINK_ONE_NEW_S: Scenario = (SHRINK_ONE, [1, 1], 0, ABC_D);
/// ABC -> ABCDE, claim 0 by a node on ABCDE and claim 1 by one still on ABC (the list's
/// skew): claim 1 meets claim 0's configuration only where it was registered.
const RAISE_BACK_S: Scenario = (RAISE, [1, 0], 0, ABC_DE);
/// ABC -> ABCD: one node joins.
const RAISE_ONE_S: Scenario = (RAISE_ONE, [0, 1], 0, ABC_D);
/// ABCD -> ABC: one node leaves.
const SHRINK_ONE_S: Scenario = (SHRINK_ONE, [0, 1], 0, ABC_D);
/// ABCD -> AB: the new list half the old one, no majority of it.
const SHRINK_HALF_S: Scenario = (SHRINK_HALF, [0, 1], 0, AB_CD);
/// ABCDE -> AB: the new list a minority of the old one.
const SHRINK_MINORITY_S: Scenario = (SHRINK_MINORITY, [0, 1], 0, AB_C_DE);
/// ABCDE -> ABC.
const SHRINK_S: Scenario = (SHRINK, [0, 1], 0, ABC_DE);
/// ABC -> ABCD -> ABC, A and B skipping ABCD: claim 0 under ABCD, claim 1 under the last ABC.
const SKIP_ONE_S: Scenario = (SKIP_ONE, [1, 2], AB, AB_C_D);
/// ABC alone.
const FIXED_S: Scenario = (FIXED, [0, 0], 0, ABC_DE);

fn go(r: Rules, scenario: Scenario, start: Start) -> CheckResult {
    go_down(r, scenario, start, 0)
}

/// `go`, the nodes of `downs` going down and coming back.
fn go_down(
    r: Rules,
    (lists, view, skippers, groups): Scenario,
    start: Start,
    downs: u8,
) -> CheckResult {
    run(r, lists, view, skippers, groups, start, downs)
}

/// D, the node `SHRINK_ONE` drops.
const D: u8 = 0b01000;

/// Whether claim 1 can be established (`ClaimEstablished` "violated": it can).
fn reach(r: Rules, (lists, view, skippers, groups): Scenario, start: Start) -> CheckResult {
    check_safety(&OwnedConfig {
        r,
        lists,
        view,
        skippers,
        writer: start == Start::Writer,
        groups,
        start,
        goal: true,
        downs: 0,
    })
}

pub fn cases() -> Vec<Case> {
    use Start::*;
    type Run = fn() -> CheckResult;
    let case = |name, expect, nightly, run: Run| Case {
        name,
        spec: "OwnedConfig",
        source_file: file!(),
        expect,
        nightly,
        run,
    };
    let holds = |name, nightly, run| case(name, None, nightly, run);
    let fails = |name, inv, run| case(name, Some(inv), false, run);
    let fails_nightly = |name, inv, run| case(name, Some(inv), true, run);
    vec![
        // (the design, all rules on: four nodes in `pr`, five in `nightly`)
        holds("owned_config/MC_owned_config_grow", false, || {
            go(ALL, GROW_S, Claimed)
        }),
        holds("owned_config/MC_owned_config_three_raise", false, || {
            go(ALL, RAISE_THREE_S, Claimed)
        }),
        holds(
            "owned_config/MC_owned_config_three_writer_shrink",
            false,
            || go(ALL, SHRINK_THREE_NEW_S, Writer),
        ),
        holds("owned_config/MC_owned_config_raise_one", false, || {
            go(ALL, RAISE_ONE_S, Claimed)
        }),
        holds("owned_config/MC_owned_config_shrink_one", false, || {
            go(ALL, SHRINK_ONE_S, Claimed)
        }),
        holds("owned_config/MC_owned_config_shrink_half", false, || {
            go(ALL, SHRINK_HALF_S, Claimed)
        }),
        holds(
            "owned_config/MC_owned_config_shrink_half_unclaimed",
            false,
            || go(ALL, SHRINK_HALF_S, OwnedBefore),
        ),
        holds("owned_config/MC_owned_config_writer", false, || {
            go(ALL, FIXED_S, Writer)
        }),
        holds("owned_config/MC_owned_config_writer_raise", false, || {
            go(ALL, RAISE_ONE_S, Writer)
        }),
        holds("owned_config/MC_owned_config_writer_shrink", false, || {
            go(ALL, SHRINK_ONE_NEW_S, Writer)
        }),
        // (the node the shrink drops down and back: a plain writer's batch on it alone)
        holds(
            "owned_config/MC_owned_config_writer_shrink_down",
            false,
            || go_down(ALL, SHRINK_ONE_NEW_S, Writer, D),
        ),
        // (the other fix: the settle waits for a dropped node down, which one removed for good
        // holds up for ever; safe, not live)
        holds(
            "owned_config/MC_owned_config_writer_shrink_down_waits",
            false,
            || {
                let r = off(|r| (r.forget_dropped, r.heeds_forgotten) = (false, false));
                go_down(r, SHRINK_ONE_NEW_S, Writer, D)
            },
        ),
        // (an owner's stream with the node the shrink drops down and back)
        holds("owned_config/MC_owned_config_shrink_one_down", true, || {
            go_down(ALL, SHRINK_ONE_S, Claimed, D)
        }),
        fails(
            "owned_config/MC_owned_config_forgot_dropped",
            "ExclusiveMode",
            || {
                go_down(
                    off(|r| r.heeds_forgotten = false),
                    SHRINK_ONE_NEW_S,
                    Writer,
                    D,
                )
            },
        ),
        fails(
            "owned_config/MC_owned_config_settle_before_hand_off",
            "ExclusiveMode",
            || go(off(|r| r.wait_hand_off = false), SHRINK_ONE_NEW_S, Writer),
        ),
        fails(
            "owned_config/MC_owned_config_settle_early",
            "ExclusiveMode",
            || go(off(|r| r.settle_waits = false), SHRINK_ONE_NEW_S, Writer),
        ),
        fails(
            "owned_config/MC_owned_config_single_ack",
            "ExclusiveMode",
            || go(off(|r| r.joint_ack = false), RAISE_ONE_S, Writer),
        ),
        holds("owned_config/MC_owned_config_raise_back", true, || {
            go(ALL, RAISE_BACK_S, OwnedBefore)
        }),
        holds("owned_config/MC_owned_config_raise_five", false, || {
            go(ALL, RAISE_S, Claimed)
        }),
        holds("owned_config/MC_owned_config_skip_one", false, || {
            go(ALL, SKIP_ONE_S, Claimed)
        }),
        holds("owned_config/MC_owned_config_shrink_five", true, || {
            go(ALL, SHRINK_S, Claimed)
        }),
        holds("owned_config/MC_owned_config_shrink_minority", true, || {
            go(ALL, SHRINK_MINORITY_S, Claimed)
        }),
        // (progress: on a shrink below a majority of the old list, a later claim can still be
        // established, and not without `serve_until_retired`)
        fails(
            "owned_config/MC_owned_config_shrink_half_live",
            "ClaimEstablished",
            || reach(ALL, SHRINK_HALF_S, Claimed),
        ),
        holds(
            "owned_config/MC_owned_config_shrink_half_stuck",
            false,
            || {
                reach(
                    off(|r| r.serve_until_retired = false),
                    SHRINK_HALF_S,
                    Claimed,
                )
            },
        ),
        // (each rule off, on a scenario that needs it)
        fails(
            "owned_config/MC_owned_config_chain_unpulled",
            "NoLostAck",
            || go(off(|r| r.pull_chain = false), GROW_S, Claimed),
        ),
        fails(
            "owned_config/MC_owned_config_phase1_view",
            "NoLostAck",
            || go(off(|r| r.phase1_all = false), GROW_S, Claimed),
        ),
        fails(
            "owned_config/MC_owned_config_unregistered",
            "NoLostAck",
            || {
                go(
                    off(|r| r.register_at_promise = false),
                    RAISE_BACK_S,
                    OwnedBefore,
                )
            },
        ),
        fails(
            "owned_config/MC_owned_config_no_pull",
            "ExclusiveMode",
            || go(off(|r| r.settle_pulls = false), SHRINK_ONE_NEW_S, Writer),
        ),
        fails(
            "owned_config/MC_owned_config_retire_early",
            "AckKept",
            || {
                go(
                    off(|r| r.retire_after_adopt = false),
                    SHRINK_HALF_S,
                    Claimed,
                )
            },
        ),
        fails_nightly(
            "owned_config/MC_owned_config_settle_early_owned",
            "NoLostAck",
            || go(off(|r| r.settle_waits = false), SHRINK_S, OwnedBefore),
        ),
        fails(
            "owned_config/MC_owned_config_seal_first",
            "NoLostAck",
            || {
                go(
                    off(|r| r.append_before_seal_check = false),
                    RAISE_ONE_S,
                    Claimed,
                )
            },
        ),
        fails(
            "owned_config/MC_owned_config_tail_first",
            "NoLostAck",
            || go(off(|r| r.tail_after_seal = false), RAISE_ONE_S, Claimed),
        ),
        fails(
            "owned_config/MC_owned_config_lists_unnamed",
            "ExclusiveMode",
            || {
                go(
                    off(|r| r.lists_in_replies = false),
                    SHRINK_ONE_NEW_S,
                    Writer,
                )
            },
        ),
        fails(
            "owned_config/MC_owned_config_release_unretired",
            "AckKept",
            || {
                go(
                    off(|r| r.release_after_retire = false),
                    SHRINK_HALF_S,
                    Claimed,
                )
            },
        ),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Why: the faults `downs` adds are only as good as the steps they forbid and the record a
    /// settle keeps. A node down takes no step and keeps what it holds (`Node` is not
    /// running): it takes no write, no claim's request, no retire. A settle waits for a node
    /// of its own list that is down (it must follow it), and passes one the list dropped only
    /// by recording it; a node promises no first claim while one it recorded has not handed
    /// off (`heeds_forgotten`). The configs that hold with a node down are minutes long; this
    /// walks the first states of `MC_owned_config_writer_shrink_down` and checks each step
    /// against those rules, and the same with C, a node the shrink keeps, down instead (no
    /// config takes one down), with a plain writer and with an owner's stream.
    #[test]
    fn a_node_down_takes_no_step_and_a_settle_records_the_dropped_nodes_it_passed() {
        let dropped = walk(SHRINK_ONE_NEW_S, Start::Writer, D, ALL);
        assert!(
            dropped.writes_while_down > 0 && dropped.passed > 0,
            "{dropped:?}"
        );
        assert!(dropped.promised_forgot > 0, "{dropped:?}");
        let kept = walk(SHRINK_ONE_NEW_S, Start::Writer, 0b00100, ALL);
        assert!(kept.held > 0 && kept.promised > 0, "{kept:?}");
        let owned = walk(SHRINK_ONE_S, Start::Claimed, 0b00100, ALL);
        assert!(owned.stayed_down > 0 && owned.promised > 0, "{owned:?}");
        // (and with the old owner's append checked a step before its store: a node checked,
        // then down, stores nothing)
        let late = off(|r| r.append_before_seal_check = false);
        let checked = walk(SHRINK_ONE_S, Start::Claimed, 0b00100, late);
        assert!(checked.checked_down > 0, "{checked:?}");
    }

    /// What `walk` saw: steps of others while a node stayed down (and had checked the old
    /// owner's append, not yet stored), writes taken while a node
    /// was down, settles a node of the settling node's own list down held up, settles that
    /// passed a dropped node down, promises, and promises by a node that recorded one.
    #[derive(Debug, Default)]
    struct Walked {
        stayed_down: usize,
        checked_down: usize,
        writes_while_down: usize,
        held: usize,
        passed: usize,
        promised: usize,
        promised_forgot: usize,
    }

    /// What node `j` holds, all of it a step of another node leaves alone.
    fn own(s: &State, j: usize) -> Vec<u8> {
        let b = |v: u8| v >> j & 1;
        let mut v = vec![s.list[j], s.since[j], s.fence[j], s.chain[j], s.retired[j]];
        v.extend([
            s.forgot[j],
            b(s.x),
            b(s.olog),
            b(s.wev),
            b(s.released),
            b(s.handed),
        ]);
        v.extend([b(s.checked), b(s.took_x)]);
        v.extend(s.promised.iter().chain(&s.adopted).map(|&p| b(p)));
        v
    }

    /// `a_node_down_takes_no_step_…`'s walk of the scenario with `downs` down, under `r`.
    fn walk(
        (lists, view, skippers, groups): Scenario,
        start: Start,
        downs: u8,
        r: Rules,
    ) -> Walked {
        let m = OwnedConfig {
            r,
            lists,
            view,
            skippers,
            writer: start == Start::Writer,
            groups,
            start,
            goal: false,
            downs,
        };
        let mut seen = std::collections::HashSet::new();
        let mut queue: std::collections::VecDeque<State> = m.init().into();
        let mut w = Walked::default();
        while let Some(s) = queue.pop_front() {
            if seen.len() > 60_000 {
                break;
            }
            let mut out = vec![];
            m.next(&s, &mut out);
            w.held += (0..N)
                .filter(|&n| s.down & 1 << n == 0 && s.since[n] != 0)
                .filter(|&n| m.lists[s.list[n] as usize] & s.down != 0)
                .count();
            for t in out {
                for j in (0..N).filter(|&j| s.down & t.down & 1 << j != 0) {
                    assert_eq!(own(&s, j), own(&t, j), "node {j} down took a step: {s:?}");
                    w.stayed_down += 1;
                    w.checked_down += usize::from(s.checked & !s.took_x & 1 << j != 0);
                }
                let wrote = t.wev & !s.wev;
                assert_eq!(wrote & s.down, 0, "a node down took a write: {s:?}");
                w.writes_while_down += usize::from(wrote != 0 && s.down != 0);
                for n in (0..N).filter(|&n| s.since[n] != 0 && t.since[n] == 0) {
                    let cur = m.lists[s.list[n] as usize];
                    let all = (0..m.lists.len())
                        .filter(|&l| s.since[n] & 1 << l != 0)
                        .fold(0u8, |a, l| a | m.lists[l]);
                    let gone = cur & s.down & !(1 << n);
                    assert_eq!(gone, 0, "settled past a node of its list down: {s:?}");
                    let dropped = all & !cur & s.down;
                    assert_eq!(t.forgot[n] & dropped, dropped, "passed unrecorded: {s:?}");
                    w.passed += usize::from(dropped != 0);
                }
                for c in 0..CLAIMS {
                    for n in (0..N).filter(|&n| t.promised[c] & !s.promised[c] & 1 << n != 0) {
                        let bit = 1 << n;
                        let waits = s.forgot[n] & !s.handed != 0 && s.olog & bit == 0;
                        assert!(!waits, "node {n} promised past a node passed down: {s:?}");
                        w.promised += 1;
                        w.promised_forgot += usize::from(s.forgot[n] != 0);
                    }
                }
                if seen.insert(m.canonicalize(t)) {
                    queue.push_back(t);
                }
            }
        }
        w
    }

    fn model((lists, view, skippers, groups): Scenario, start: Start, r: Rules) -> OwnedConfig {
        OwnedConfig {
            r,
            lists,
            view,
            skippers,
            writer: start == Start::Writer,
            groups,
            start,
            goal: false,
            downs: 0,
        }
    }

    fn succ(m: &OwnedConfig, s: &State) -> Vec<State> {
        let mut out = vec![];
        m.next(s, &mut out);
        out
    }

    /// Why: a claim's phase 1 is the rule: a majority of every configuration heard and every list
    /// named, all of each while no owner's log was handed over.
    #[test]
    fn a_claim_needs_a_majority_of_each_configuration_and_list_it_heard() {
        let m = OwnedConfig {
            r: ALL,
            lists: RAISE,
            view: [0, 1],
            skippers: 0,
            writer: false,
            groups: ABC_DE,
            start: Start::Claimed,
            goal: false,
            downs: 0,
        };
        let mut s = State::default();
        (s.heard[1], s.logged[1]) = (0b10, true);
        s.promised[1] = 0b00011 | 0b01000;
        assert!(m.phase1(&s, 1), "ABC (heard) and ABCDE (its own)");
        s.promised[1] = 0b11001;
        assert!(!m.phase1(&s, 1), "one of ABC");
        // (a shrink: claim 1's own configuration ABC, a promiser still on ABCDE names it)
        let shrunk = OwnedConfig { lists: SHRINK, ..m };
        let mut t = State::default();
        (t.logged[1], t.promised[1]) = (true, 0b00011);
        assert!(shrunk.phase1(&t, 1), "a majority of ABC");
        t.lists_heard[1] = 0b01;
        assert!(
            !shrunk.phase1(&t, 1),
            "and a majority of ABCDE, named by a list"
        );
        s.logged[1] = false;
        s.promised[1] = 0b01111;
        assert!(
            !m.phase1(&s, 1),
            "every node while no owner's log was handed over"
        );
        assert!(m.holds(&State::default(), 0) && !m.holds(&State::default(), 3));
    }

    /// Why: a skipper goes from the first list straight to the third, and only from the first;
    /// another node, and a scenario of two lists, take the next.
    #[test]
    fn a_skipper_skips_only_the_middle_list() {
        let m = model(SKIP_ONE_S, Start::Claimed, ALL);
        let mut s = State::default();
        assert_eq!((m.next_list(&s, 0), m.next_list(&s, 2)), (Some(2), Some(1)));
        s.list[2] = 1;
        assert_eq!(m.next_list(&s, 2), Some(2));
        s.list[2] = 2;
        assert_eq!(m.next_list(&s, 2), None);
        let two = OwnedConfig {
            skippers: 0b00001,
            ..model(RAISE_ONE_S, Start::Claimed, ALL)
        };
        assert_eq!(two.next_list(&State::default(), 0), Some(1));
    }

    /// Why (`serve_until_retired`, `release_after_retire`): a node its list left out serves
    /// while any configuration naming it is not retired there, claim 0's before an owner's or
    /// one a claim took, and releases only once all are; released, it serves nothing.
    #[test]
    fn a_node_left_out_serves_till_its_configurations_are_retired() {
        let m = model(SHRINK_HALF_S, Start::Claimed, ALL);
        let mut s = State::default();
        (s.owns[0], s.list[2]) = (true, 1);
        for (retired, serves, releases) in
            [(0, true, false), (0b001, true, false), (0b011, false, true)]
        {
            s.retired[2] = retired;
            assert_eq!(m.serves(&s, 2), serves, "retired {retired:b}");
            assert_eq!(m.may_release(&s, 2), releases, "retired {retired:b}");
        }
        assert!(m.serves(&s, 0), "A, on AB, holds it");
        s.released = 0b00001;
        assert!(!m.serves(&s, 0), "released");
        let off = model(
            SHRINK_HALF_S,
            Start::Claimed,
            off(|r| r.serve_until_retired = false),
        );
        s.retired[2] = 0;
        assert!(!off.serves(&s, 2));
    }

    /// Why: the established start is each least promise set of claim 0 and each adoption
    /// majority of its configuration, all on nodes of the first list, with the owner's log
    /// before it on every one of them.
    #[test]
    fn the_established_start_is_each_least_promise_and_adoption() {
        for (sc, n) in [(RAISE_S, 9), (SHRINK_HALF_S, 16), (RAISE_BACK_S, 1)] {
            let m = model(sc, Start::Claimed, ALL);
            let init = m.init();
            assert_eq!(init.len(), n);
            let first = sc.0[0];
            for s in &init {
                let (p, a) = (s.promised[0], s.adopted[0]);
                assert_eq!(s.olog, first, "{s:?}");
                assert_eq!((p | a) & !first, 0);
                assert_eq!(a.count_ones(), majority(m.config(1)));
                for n in 0..N {
                    let took = (p | a) & 1 << n != 0;
                    assert_eq!(s.fence[n] == 1, took);
                    assert_eq!(s.chain[n] & 0b10 != 0, took);
                }
            }
        }
    }

    /// Why (`joint_ack`, `plain_write_refused`): a node not settled takes a plain write only
    /// with one node of each list it went by since, a least such set, each without a promise.
    #[test]
    fn a_plain_write_at_a_node_not_settled_goes_to_the_old_list_too() {
        let wev_of = |m: &OwnedConfig, s: &State| {
            let mut v: Vec<u8> = (succ(m, s).into_iter())
                .filter(|t| t.w_acked && t.wev & 0b1000 != 0)
                .map(|t| t.wev)
                .collect();
            v.sort();
            v
        };
        let m = model(RAISE_ONE_S, Start::Writer, ALL);
        let mut s = State::default();
        (s.list[3], s.since[3]) = (1, 0b01);
        assert_eq!(wev_of(&m, &s), vec![0b1001, 0b1010, 0b1100]);
        s.fence[0] = 1;
        assert_eq!(wev_of(&m, &s), vec![0b1010, 0b1100]);
        let single = model(RAISE_ONE_S, Start::Writer, off(|r| r.joint_ack = false));
        assert_eq!(wev_of(&single, &s), vec![0b1000]);
    }

    /// Why: adopting names the list left in `since`, the middle one too; settling waits for
    /// every node of them to go by a list as new (and one its list drops to have handed off,
    /// `wait_hand_off`), and takes what each of them holds.
    #[test]
    fn a_settle_waits_for_and_takes_every_node_of_the_lists_it_went_by() {
        let m = model(SKIP_ONE_S, Start::Claimed, ALL);
        let mut s = State::default();
        (s.list[2], s.since[2]) = (1, 0b01);
        let adopted = succ(&m, &s).into_iter().find(|t| t.list[2] == 2).unwrap();
        assert_eq!(adopted.since[2], 0b11);
        // (C went by ABC, ABCD and ABC, not settled; A, B and D go by the last list, and D,
        // which it drops, has handed off)
        let mut s = State::default();
        (s.list, s.since[2]) = ([2, 2, 2, 2, 0], 0b11);
        let settled = |s: &State| succ(&m, s).into_iter().find(|t| t.since[2] == 0);
        assert!(settled(&s).is_none(), "settled before D handed off");
        s.handed = 0b01000;
        for (on, x) in [(0b01000, true), (0b00001, true), (0, false)] {
            s.x = on;
            let t = settled(&s).expect("settled");
            assert_eq!(t.x & 0b100 != 0, x, "x on {on:b}");
        }
        s.list[0] = 1;
        assert!(settled(&s).is_none(), "settled before A moved on");
    }

    /// Why: a release takes the node's own copies and nothing of another's.
    #[test]
    fn a_release_takes_only_its_own() {
        let m = model(SHRINK_HALF_S, Start::Claimed, ALL);
        let mut s = State::default();
        (s.owns[0], s.list[2], s.retired[2]) = (true, 1, 0b011);
        (s.wev, s.x, s.olog) = (0b0101, 0b0101, 0b0101);
        let t = succ(&m, &s).into_iter().find(|t| t.released != 0).unwrap();
        assert_eq!(
            (t.released, t.wev, t.x, t.olog),
            (0b100, 0b0001, 0b0001, 0b0001)
        );
    }

    /// Why (`tail_after_seal` off): the early look is a step of its own, once, and a promise
    /// waits for it.
    #[test]
    fn with_the_tail_read_first_a_promise_waits_for_its_look() {
        let m = model(
            RAISE_ONE_S,
            Start::Claimed,
            off(|r| r.tail_after_seal = false),
        );
        let s = m.init()[0];
        let mut a = s;
        a.peeked[1] |= 1;
        let promised = |t: &State| t.promised[1] & 1 != 0;
        let next = succ(&m, &s);
        assert!(next.iter().any(|t| t.peeked[1] & 1 != 0));
        assert!(!next.iter().any(promised), "a promise before its look");
        assert!(succ(&m, &a).iter().any(promised));
    }

    /// Why (`register_at_promise`): a promise records the claim's configuration, id `c + 1`.
    #[test]
    fn a_promise_registers_its_claim_s_configuration() {
        let m = model(RAISE_ONE_S, Start::OwnedBefore, ALL);
        let s = m.init()[0];
        let t = succ(&m, &s)
            .into_iter()
            .find(|t| t.promised[0] & 1 != 0)
            .unwrap();
        assert_eq!(t.chain[0] & 0b10, 0b10);
    }

    /// Why: an adoption takes the claim's chain and its own configuration, and the claim is
    /// established once a majority of its configuration took it, not of another list's.
    #[test]
    fn an_adoption_takes_the_chain_and_counts_the_claim_s_own_configuration() {
        let m = model(RAISE_BACK_S, Start::OwnedBefore, ALL);
        let mut s = State::default();
        (s.owns[0], s.heard[0], s.adopted[0]) = (true, 0b01, 0b00001);
        let t = succ(&m, &s)
            .into_iter()
            .find(|t| t.adopted[0] == 0b00011)
            .unwrap();
        assert_eq!(t.chain[1], 0b11);
        assert!(!t.established[0], "two of ABCDE");
        // claim 1's, one step: its log on a majority of its configuration
        let m = model(SHRINK_HALF_S, Start::Claimed, ALL);
        let mut s = State::default();
        (s.owns, s.established[0], s.heard[1], s.olog) = ([true; 2], true, 0b100, 0b0100);
        let t = succ(&m, &s).into_iter().find(|t| t.established[1]).unwrap();
        assert_eq!((t.adopted[1], t.olog), (0b0011, 0b0111));
        assert_eq!((t.chain[0] & 0b100, t.chain[1] & 0b100), (0b100, 0b100));
    }

    /// Why: retirement is a released node's no more, and the first owner's append goes to the
    /// nodes of its configuration that serve, one at a time, each keeping what it holds.
    #[test]
    fn retirement_and_the_append_take_only_the_nodes_they_are_for() {
        let m = model(SHRINK_HALF_S, Start::Claimed, ALL);
        let mut s = State::default();
        (s.owns[0], s.established[0], s.released) = (true, true, 0b0100);
        assert!(!succ(&m, &s).iter().any(|t| t.retired[2] != 0));
        let m = model(RAISE_ONE_S, Start::Claimed, ALL);
        let mut s = m.init()[0];
        s.x = 0b0001;
        let next = succ(&m, &s);
        assert!(
            !next.iter().any(|t| t.took_x & 0b1000 != 0),
            "D is no node of C_0"
        );
        let a = next.iter().find(|t| t.took_x == 0b0001).unwrap();
        assert_eq!(a.x, 0b0001);
        let m = model(
            RAISE_ONE_S,
            Start::Claimed,
            off(|r| r.append_before_seal_check = false),
        );
        let next = succ(&m, &s);
        assert!(next.iter().any(|t| t.checked == 0b0001 && t.took_x == 0));
        assert!(
            !next.iter().any(|t| t.took_x != 0),
            "stored before its check"
        );
    }

    /// Why (`AckKept`): an acknowledged X off a majority of `C_0` is kept only by claim 1
    /// established with it.
    #[test]
    fn an_ack_is_kept_by_c0_or_by_claim_1_established_with_it() {
        let m = model(SHRINK_HALF_S, Start::Claimed, ALL);
        let mut s = State::default();
        (s.x_acked, s.x, s.logx[1]) = (true, 0b0011, true);
        assert_eq!(m.check_inv(&s, true), Err("AckKept"));
        s.established[1] = true;
        assert_eq!(m.check_inv(&s, true), Ok(()));
        s.x = 0b0111;
        s.established[1] = false;
        assert_eq!(m.check_inv(&s, true), Ok(()));
    }

    /// The `pr` configs fast enough for a test built without optimisation (cargo-mutants'): the
    /// states each explores, or where it stops at the invariant it breaks.
    const FAST: [(&str, usize); 14] = [
        ("owned_config/MC_owned_config_grow", 48072),
        ("owned_config/MC_owned_config_three_raise", 61776),
        ("owned_config/MC_owned_config_three_writer_shrink", 44585),
        ("owned_config/MC_owned_config_writer", 5262),
        ("owned_config/MC_owned_config_settle_early", 6645),
        ("owned_config/MC_owned_config_single_ack", 518),
        ("owned_config/MC_owned_config_shrink_half_live", 282794),
        ("owned_config/MC_owned_config_chain_unpulled", 27359),
        ("owned_config/MC_owned_config_phase1_view", 36657),
        ("owned_config/MC_owned_config_no_pull", 15840),
        ("owned_config/MC_owned_config_lists_unnamed", 389),
        ("owned_config/MC_owned_config_release_unretired", 146669),
        ("owned_config/MC_owned_config_forgot_dropped", 12038),
        ("owned_config/MC_owned_config_settle_before_hand_off", 7436),
    ];

    /// The other `pr` configs: a million states and up (CI's models job runs them, built with
    /// optimisation: `cargo test --release -p leader0-models -- --include-ignored`).
    const BIG: [(&str, usize); 15] = [
        ("owned_config/MC_owned_config_writer_shrink", 744792),
        ("owned_config/MC_owned_config_raise_one", 1354276),
        ("owned_config/MC_owned_config_shrink_one", 2215368),
        ("owned_config/MC_owned_config_shrink_half", 3132625),
        (
            "owned_config/MC_owned_config_shrink_half_unclaimed",
            3133529,
        ),
        ("owned_config/MC_owned_config_writer_raise", 1245377),
        ("owned_config/MC_owned_config_raise_five", 5675276),
        ("owned_config/MC_owned_config_skip_one", 14216822),
        ("owned_config/MC_owned_config_shrink_half_stuck", 2729979),
        ("owned_config/MC_owned_config_unregistered", 2319333),
        ("owned_config/MC_owned_config_retire_early", 1705420),
        ("owned_config/MC_owned_config_seal_first", 655891),
        ("owned_config/MC_owned_config_tail_first", 1802283),
        ("owned_config/MC_owned_config_writer_shrink_down", 3587820),
        (
            "owned_config/MC_owned_config_writer_shrink_down_waits",
            1235416,
        ),
    ];

    /// Each config of `pinned` ends as `cases` says (holds, or breaks the invariant it is for)
    /// in the states pinned.
    fn as_pinned(pinned: &[(&str, usize)]) {
        let all = cases();
        let mut got = vec![];
        for &(name, _) in pinned {
            let c = all
                .iter()
                .find(|c| c.name == name)
                .expect("a case of that name");
            assert!(!c.nightly, "{name} is nightly");
            let r = (c.run)();
            assert_eq!(r.violated, c.expect, "{name}");
            got.push((name, r.distinct));
        }
        assert_eq!(got, pinned.to_vec());
    }

    /// Every `pr` config is pinned in `FAST` or `BIG`, once.
    #[test]
    fn every_pr_config_is_pinned_once() {
        let mut pinned: Vec<&str> = FAST.iter().chain(&BIG).map(|p| p.0).collect();
        pinned.sort();
        let mut pr: Vec<&str> = (cases().into_iter())
            .filter(|c| !c.nightly)
            .map(|c| c.name)
            .collect();
        pr.sort();
        assert_eq!(pinned, pr);
    }

    /// The design holds and each rule's off config breaks the invariant it is for, in the
    /// states pinned (cargo-mutants runs tests, not `pr`).
    #[test]
    fn the_design_holds_and_each_rule_is_needed() {
        as_pinned(&FAST);
    }

    /// `the_design_holds_and_each_rule_is_needed` at the bigger `pr` bounds.
    #[test]
    #[ignore = "minutes unoptimised: CI's models job runs it with --include-ignored, in release"]
    fn the_design_holds_and_each_rule_is_needed_at_the_bigger_bounds() {
        as_pinned(&BIG);
    }
}
