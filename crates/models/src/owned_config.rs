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
//! Here a claim at epoch `e` is round `e`: its configuration `C_e` is the stream's nodes by the
//! list its node goes by (`view`), chosen alongside the claim. The matchmakers are the stream's
//! nodes: a promise records `(e, C_e)` in the node's chain (`register_at_promise`), so every
//! later claim meets it (each claim's promises are a quorum of every configuration it heard of,
//! the first claim's all of them). The seal is the promise's fence: a node fenced at `e`
//! refuses the older owner's appends.
//!
//! Five nodes and the lists of a scenario (`lists`): a raise ABC -> ABCDE, a shrink ABCDE -> ABC,
//! and ABC -> ABCDE -> ABC with A and B skipping the middle list (§5.2). Each node goes by the
//! next list at its own time. Configuration 0 is the stream's first (`lists[0]`, every node of
//! it knows it); configuration `c + 1` is claim `c`'s, `lists[view[c]]`. The model starts with
//! claim 0 established (an owner held the stream before it, so it needed a majority of each
//! configuration; each least promise set and each adoption majority is an initial state); its
//! promise round is `OwnedStreams`'s subject. `MC_owned_config_writer` starts unclaimed on one
//! list instead, a plain writer acknowledging on one node (`k = 1`, spec/OWNED.md §4).
//!
//! Actions:
//! - `Write(n)`: the plain writer's batch on node `n` (before any promise).
//! - `Go(n, m)` (`Node::adopt_list`, then `Node::pull_copies` and settling, rule
//!   `settle_pulls`): node `n` goes by the next list (a skipper, the one after it) and takes the
//!   chain, entries and writer evidence of a majority `m` of the list it left, before it
//!   promises under the new one: every node whose list changed, a member of both too. One step
//!   (a crash before settling is `OwnedSkew`'s `MC_owned_skew_crash`).
//! - `Promise(c, n)`: a node that holds the stream by its list records claim `c`'s fence (the
//!   seal), registers `C_c` (`register_at_promise`), and hands over its chain (configurations
//!   not retired), the list it goes by (`lists_in_replies`, `Node::owner_lists`), its entries
//!   and its owner's log. A node holding a writer's batch and no owner's log refuses, raising
//!   nothing. With `tail_after_seal` off the look (`Peek`) is a step before the record.
//! - `Own(c)`: claim `c`'s promises are a majority of every configuration it heard of (rule
//!   `phase1_all`; off, of its own alone) and of every list named, every node of each while no
//!   owner's log was handed over (the fence-set rule).
//! - `Adopt(1, m)`: a majority `m` of `C_1` takes claim 1's log and the chain it heard, and the
//!   claim is established (one step).
//! - `Retire(c)` (Matchmaker GarbageA, at every node at once): every configuration below
//!   `c + 1` is forgotten; with `retire_after_adopt`, only once claim `c` is established.
//! - The first claim's append of X in `C_0`: with `append_before_seal_check`, taken by a
//!   majority of `C_0` whose fences let it, each store and fence check one step (the append
//!   linearized before its seal check, the erratum's rule) and acknowledged; off, each node's
//!   check (`Check(n)`) is a step before its store (`Store(n)`).
//! - `Append`: claim 1's entry Y at the first position, if its log lacks X.
//! - `Release(n)`: a node its list leaves out drops the stream. With `released_silent` it then
//!   answers no claim; off, it promises as the empty copy it is. (Waiting for retirement
//!   before releasing is a liveness rule: a shrink below a majority of an old configuration
//!   needs the leaving nodes' promises until it is retired.)
//!
//! Invariants: `NoLostAck` (an established later claim holds an acknowledged X), `Agreement`
//! (X and Y are not both acknowledged at one position), `SafeRetirement` (a claim retires the
//! configurations before its own only while an acknowledged X is on a majority of its own) and
//! `ExclusiveMode` (an acknowledged plain batch and a successful claim do not coexist).
//!
//! Each rule is a switch, and each off config fails (see `cases`).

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
    settle_pulls: bool,
    retire_after_adopt: bool,
    append_before_seal_check: bool,
    tail_after_seal: bool,
    released_silent: bool,
    lists_in_replies: bool,
}

const ALL: Rules = Rules {
    phase1_all: true,
    register_at_promise: true,
    settle_pulls: true,
    retire_after_adopt: true,
    append_before_seal_check: true,
    tail_after_seal: true,
    released_silent: true,
    lists_in_replies: true,
};

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct State {
    // per node, durable
    list: [u8; N],
    fence: [u8; N],
    /// Configuration ids registered at the node (bit 0: the stream's first; bit `c + 1`:
    /// claim `c`'s), and those it retired.
    chain: [u8; N],
    retired: [u8; N],
    x: u8,
    y: u8,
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
    retired_by: [bool; CLAIMS],
    // appends
    checked: u8,
    took_x: u8,
    x_acked: bool,
    y_acked: bool,
    w_acked: bool,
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
    /// Start with claim 0 established on each majority of `C_0` (its promise round is
    /// `OwnedStreams`'s subject); off, from an unclaimed stream.
    start_owned: bool,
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
        self.lists[s.list[n] as usize] & bit == 0 && s.released & bit == 0
    }

    /// Whether node `n` holds the stream by the list it goes by: only such a node answers an
    /// owner's request (`Node::owned_control`, "this node is not one of the stream's").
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

impl Model for OwnedConfig {
    type State = State;

    fn init(&self) -> Vec<State> {
        let mut s = State::default();
        for n in 0..N {
            if self.lists[0] & 1 << n != 0 {
                s.chain[n] = 1;
            }
        }
        if !self.start_owned {
            return vec![s];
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
        let mut out = vec![];
        for p in (1..=ABCDE).filter(|&p| least(p)) {
            for m in (1..=ABCDE).filter(|&m| m & !c0 == 0 && m.count_ones() == majority(c0)) {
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
        let key = |n: usize| {
            let b = |m: u8| m & 1 << n != 0;
            (
                (s.list[n], s.fence[n], s.chain[n], s.retired[n]),
                (b(s.x), b(s.y), b(s.olog), b(s.wev), b(s.released)),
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
                (b(s.checked), b(s.took_x)),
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
        for j in 0..N {
            let i = order[j];
            (t.list[j], t.fence[j], t.chain[j], t.retired[j]) =
                (s.list[i], s.fence[i], s.chain[i], s.retired[i]);
        }
        (t.x, t.y, t.olog, t.wev) = (p(s.x), p(s.y), p(s.olog), p(s.wev));
        t.released = p(s.released);
        (t.checked, t.took_x) = (p(s.checked), p(s.took_x));
        for c in 0..CLAIMS {
            (t.promised[c], t.adopted[c]) = (p(s.promised[c]), p(s.adopted[c]));
            (t.peeked[c], t.peek_x[c]) = (p(s.peeked[c]), p(s.peek_x[c]));
        }
        t
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        let any_fence = s.fence.iter().any(|&f| f != 0);
        // Write(n): the plain writer's batch, before any promise.
        if self.writer && !any_fence {
            for n in 0..N {
                let bit = 1 << n;
                if self.lists[0] & bit != 0 && s.wev & bit == 0 {
                    let mut t = *s;
                    t.wev |= bit;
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
            // Go(n): once claim 0 holds the stream (list changes under its claim are
            // `OwnedSkew`'s subject)
            if !s.established[0] {
                continue;
            }
            // Go(n, m): the next list, and (with `settle_pulls`) the copies of a majority `m`
            // of the list it left, taken before it promises under the new one: every node whose
            // list changed, a member of both too (one step: a crash before settling is
            // `OwnedSkew`'s `MC_owned_skew_crash`)
            if let Some(l) = self.next_list(s, n) {
                let left = self.lists[s.list[n] as usize];
                let now = self.lists[l as usize] & bit != 0;
                let sources: Vec<u8> = match now && self.r.settle_pulls {
                    true => (1..=ABCDE)
                        .filter(|&m| m & !left == 0 && m.count_ones() == majority(left))
                        .filter(|&m| m & s.released == 0)
                        .collect(),
                    false => vec![0],
                };
                for m in sources {
                    let mut t = *s;
                    t.list[n] = l;
                    for src in (0..N).filter(|&src| m & 1 << src != 0) {
                        t.chain[n] |= s.chain[src] & !s.retired[src];
                    }
                    for (have, of) in [(&mut t.x, s.x), (&mut t.olog, s.olog), (&mut t.wev, s.wev)]
                    {
                        if of & m != 0 {
                            *have |= bit;
                        }
                    }
                    out.push(t);
                }
            }
            // Release(n)
            if self.may_release(s, n) {
                let mut t = *s;
                t.released |= bit;
                t.x &= !bit;
                t.y &= !bit;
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
                // (a released node answers no claim, `released_silent`; off, it promises as
                // the empty copy it now is)
                let answers = match s.released & bit != 0 {
                    true => !self.r.released_silent,
                    false => self.holds(s, n),
                };
                if !answers {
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
                    if !written {
                        t.fence[n] = e;
                        if self.r.register_at_promise {
                            t.chain[n] |= 1 << (c + 1);
                        }
                        t.promised[c] |= bit;
                        t.heard[c] |= t.chain[n] & !s.retired[n];
                        if self.r.lists_in_replies {
                            t.lists_heard[c] |= 1 << s.list[n];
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
            // Retire(c) (Matchmaker GarbageA, at every node at once)
            let ready = match self.r.retire_after_adopt {
                true => s.established[c],
                false => s.owns[c],
            };
            let below = (1u8 << (c + 1)) - 1;
            if ready && !s.retired_by[c] {
                let mut t = *s;
                for n in (0..N).filter(|&n| s.released & 1 << n == 0) {
                    t.retired[n] |= below;
                }
                t.retired_by[c] = true;
                out.push(t);
            }
            // Adopt(1, m): claim 1's log taken by a majority `m` of `C_1` (its chain carried),
            // and the claim established
            if c == 1 && s.owns[c] && !s.established[c] {
                let of = self.config(c + 1);
                let can = (0..N)
                    .filter(|&n| s.fence[n] <= e && s.released & 1 << n == 0 && self.holds(s, n))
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
        // The first claim's append of X in C_0.
        let c0 = self.config(1);
        if s.established[0] && !s.x_acked {
            for n in 0..N {
                let bit = 1u8 << n;
                if c0 & bit == 0 || s.took_x & bit != 0 || s.released & bit != 0 {
                    continue;
                }
                if !self.holds(s, n) && !(s.checked & bit != 0 && !self.r.append_before_seal_check)
                {
                    continue;
                }
                let open = s.fence[n] <= Self::epoch(0);
                if self.r.append_before_seal_check {
                    // (one step below)
                } else if s.checked & bit == 0 {
                    if open {
                        let mut t = *s;
                        t.checked |= bit;
                        out.push(t);
                    }
                } else {
                    let mut t = *s;
                    t.x |= bit;
                    t.took_x |= bit;
                    out.push(t);
                }
            }
            if (s.took_x & c0).count_ones() >= majority(c0) {
                let mut t = *s;
                t.x_acked = true;
                out.push(t);
            }
            // With `append_before_seal_check`: the append taken by a majority `m` of `C_0`, each
            // node's store and fence check one step, and acknowledged (one step: which nodes
            // take it is what matters to a later claim, not their order)
            if self.r.append_before_seal_check {
                let open = (0..N)
                    .filter(|&n| {
                        s.fence[n] <= Self::epoch(0) && s.released & 1 << n == 0 && self.holds(s, n)
                    })
                    .fold(0u8, |a, n| a | 1 << n);
                for m in
                    (1..=ABCDE).filter(|&m| m & !(c0 & open) == 0 && m.count_ones() == majority(c0))
                {
                    let mut t = *s;
                    t.x |= m;
                    t.took_x |= m;
                    t.x_acked = true;
                    out.push(t);
                }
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
        if s.w_acked && s.owns.iter().any(|&o| o) {
            return Err("ExclusiveMode");
        }
        if s.x_acked && s.y_acked {
            return Err("Agreement");
        }
        if s.x_acked && s.established[1] && !s.logx[1] {
            return Err("NoLostAck");
        }
        if s.x_acked
            && s.retired_by[1]
            && (s.x & self.config(2)).count_ones() < majority(self.config(2))
        {
            return Err("SafeRetirement");
        }
        Ok(())
    }
}

const RAISE: &[u8] = &[ABC, ABCDE];
const SHRINK: &[u8] = &[ABCDE, ABC];
const SKIP: &[u8] = &[ABC, ABCDE, ABC];
const FIXED: &[u8] = &[ABC];

/// A scenario: `lists`, the claims' views, the skippers, the groups of alike nodes.
fn run(
    r: Rules,
    lists: &'static [u8],
    view: [u8; CLAIMS],
    skippers: u8,
    groups: &'static [u8],
    writer: bool,
) -> CheckResult {
    check_safety(&OwnedConfig {
        r,
        lists,
        view,
        skippers,
        writer,
        groups,
        start_owned: !writer,
    })
}

const ABC_DE: &[u8] = &[ABC, 0b11000];
const AB_C_DE: &[u8] = &[0b00011, 0b00100, 0b11000];

fn off(f: fn(&mut Rules)) -> Rules {
    let mut r = ALL;
    f(&mut r);
    r
}

fn raise(r: Rules) -> CheckResult {
    run(r, RAISE, [0, 1], 0, ABC_DE, false)
}

fn shrink(r: Rules) -> CheckResult {
    run(r, SHRINK, [0, 1], 0, ABC_DE, false)
}

/// ABC -> ABCDE -> ABC: claim 0 under ABCDE, claim 1 under the last ABC; A and B skip ABCDE.
fn skip(r: Rules) -> CheckResult {
    run(r, SKIP, [1, 2], 0b00011, AB_C_DE, false)
}

pub fn cases() -> Vec<Case> {
    let case = |name, expect, run| Case {
        name,
        spec: "OwnedConfig",
        source_file: file!(),
        expect,
        nightly: false,
        run,
    };
    vec![
        case("owned_config/MC_owned_config_raise", None, || raise(ALL)),
        case("owned_config/MC_owned_config_shrink", None, || shrink(ALL)),
        case("owned_config/MC_owned_config_writer", None, || {
            run(ALL, FIXED, [0, 0], 0, ABC_DE, true)
        }),
        case(
            "owned_config/MC_owned_config_phase1_view",
            Some("NoLostAck"),
            || raise(off(|r| r.phase1_all = false)),
        ),
        case(
            "owned_config/MC_owned_config_unregistered",
            Some("NoLostAck"),
            || skip(off(|r| r.register_at_promise = false)),
        ),
        case(
            "owned_config/MC_owned_config_no_pull",
            Some("NoLostAck"),
            || raise(off(|r| r.settle_pulls = false)),
        ),
        case(
            "owned_config/MC_owned_config_retire_early",
            Some("SafeRetirement"),
            || shrink(off(|r| r.retire_after_adopt = false)),
        ),
        case(
            "owned_config/MC_owned_config_seal_first",
            Some("NoLostAck"),
            || raise(off(|r| r.append_before_seal_check = false)),
        ),
        case(
            "owned_config/MC_owned_config_tail_first",
            Some("NoLostAck"),
            || raise(off(|r| r.tail_after_seal = false)),
        ),
        case(
            "owned_config/MC_owned_config_lists_unnamed",
            Some("NoLostAck"),
            || shrink(off(|r| r.lists_in_replies = false)),
        ),
        case(
            "owned_config/MC_owned_config_release_early",
            Some("NoLostAck"),
            || shrink(off(|r| r.released_silent = false)),
        ),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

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
            start_owned: true,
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
        assert!(!shrunk.phase1(&t, 1), "and a majority of ABCDE, named by a list");
        s.logged[1] = false;
        s.promised[1] = 0b01111;
        assert!(
            !m.phase1(&s, 1),
            "every node while no owner's log was handed over"
        );
        assert!(m.holds(&State::default(), 0) && !m.holds(&State::default(), 3));
    }

    const DISTINCT: [(&str, usize); 11] = [
        ("owned_config/MC_owned_config_raise", 855072),
        ("owned_config/MC_owned_config_shrink", 22035001),
        ("owned_config/MC_owned_config_writer", 2543),
        ("owned_config/MC_owned_config_phase1_view", 344943),
        ("owned_config/MC_owned_config_unregistered", 2664097),
        ("owned_config/MC_owned_config_no_pull", 82659),
        ("owned_config/MC_owned_config_retire_early", 768602),
        ("owned_config/MC_owned_config_seal_first", 3104595),
        ("owned_config/MC_owned_config_tail_first", 1597014),
        ("owned_config/MC_owned_config_lists_unnamed", 1276800),
        ("owned_config/MC_owned_config_release_early", 3887410),
    ];

    /// Every `pr` config: the design holds and each rule's off config violates the invariant it
    /// is for, in the states pinned (cargo-mutants runs tests, not `pr`).
    #[test]
    fn the_design_holds_and_each_rule_is_needed() {
        let cases: Vec<_> = cases().into_iter().filter(|c| !c.nightly).collect();
        assert_eq!(cases.len(), DISTINCT.len(), "a case not pinned");
        let mut got = vec![];
        for (c, (name, _)) in cases.iter().zip(DISTINCT) {
            assert_eq!(c.name, name);
            let r = (c.run)();
            assert_eq!(r.violated, c.expect, "{name}");
            got.push((name, r.distinct));
        }
        let want: Vec<_> = DISTINCT.iter().map(|&(n, d)| (n, d)).collect();
        assert_eq!(got, want);
    }
}
