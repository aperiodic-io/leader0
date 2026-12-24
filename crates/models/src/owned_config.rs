//! An owned stream's configurations, one a claim (`OwnedConfig`): Matchmaker Paxos's per-round
//! configuration and its retirement rule, with Delos's reconfiguration by sealing, kept on the
//! stream's own nodes rather than in the control plane.
//!
//! Sources (spec/OWNED-CONFIG.md §1 cites them in full):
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
//! A node may be down (`downs`, the nodes that may go; `Down(n)`, `Up(n)`): it takes no step, is
//! asked nothing and answers nothing, and keeps what it holds. A settle does not wait for one
//! its own list leaves out (`Node::peers_go_by`, Placement rule `forget_dropped`: a machine lost
//! for good would hold every settle up), so it cannot know what that node took:
//! `forget_refuses`.
//!
//! Actions:
//! - `Write(n, m)`: the plain writer's batch at a node that holds the stream by its list and has
//!   recorded no promise (`plain_write_refused`); with `joint_ack`, on one such node `m` of each
//!   list it went by since as well.
//! - `Adopt(n)` (`Node::adopt_list`): node `n` goes by the next list (a skipper, the one after
//!   it), and names the one it left in its promises till it settles (`since`).
//! - `Settle(n)` (`Node::hand_off`: `follow_peers`, `pull_copies`, `record_handed_off`): with
//!   `settle_waits`, once every node of each list it went by since goes by its list or a newer
//!   one; it takes the fences of every node of them (an owned copy comes with its fence), with
//!   `settle_pulls` their entries and writer evidence, and with `pull_chain` their chains.
//!   With `pull_copies` off, one that is not new to the stream (`gained`) takes the batches
//!   alone, no owner's log and no fence. It is one step here, from every node it may ask, at
//!   the right time: what the code asks, whom and when is `OwnedSettle`'s subject
//!   (crates/models/src/owned_settle.rs). A
//!   crash between adopting and settling is a state like any: both are durable. A node down that
//!   its own list leaves out is not waited for, but recorded (`forgot`, `Node::forgot`).
//! - `Meet(n, d)` (`Node::meet_forgotten`): node `n` strikes off a node `d` it forgot, once `d`
//!   answers going by `n`'s list or a newer one (`meet_waits`), having taken what `d` holds.
//! - `Promise(c, n)`: a node that serves records claim `c`'s fence (the seal), registers `C_c`
//!   (`register_at_promise`), and hands over its chain (configurations not retired), the lists
//!   it goes by and went by since (`lists_in_replies`, `Node::owner_lists`), its entries and its
//!   owner's log. A node holding a writer's batch and no owner's log refuses, raising nothing,
//!   and so does one with a node forgotten while no node that answers holds an owner's log
//!   (`forget_refuses`, `Node::forgot_none_of`).
//!   With `tail_after_seal` off the look (`Peek`) is a step before the record.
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
//! and a successful claim do not coexist) and, where the plain writer goes step by step
//! (`Plain::steps`), `StaysOpen` (a stream takes a plain write or a claim again) and `NeedlessFence` (a settle
//! raises a fence only of a claim that may own the stream). And a reachability check, not a safety property
//! (`goal`): `ClaimEstablished` once claim 1 is established after every node the last list
//! leaves out went by it first, which `MC_owned_config_shrink_half_live` must reach and, with
//! `serve_until_retired` off, `MC_owned_config_shrink_half_stuck` must not.
//!
//! `CODE` is the rules the code has (spec/OWNED-CONFIG.md §4): no configuration is kept
//! (`configs` off), a claim hears of the lists its promisers name alone.
//!
//! Each rule is a switch, and each off config fails (see `cases`). At these bounds (two claims,
//! the second after the first is established) two things are not rules, as no config could
//! fail without them: a retirement carrying its configuration (Matchmaker Paxos's GarbageA
//! `(i, C_i)`; spec/OWNED-CONFIG.md §3 says what that does and does not show), and a released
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
    settle_pulls: bool,
    /// The settle's pull takes the owned copies (the owner's log and its fence) at every node
    /// that settles (`Node::pull_copies`). Off, as the code was, only at a node new to the
    /// stream (`Node::gained`): one that stays takes the batches alone (`Node::follow_peers`),
    /// and its copy goes on naming an older owner's log, which holds none of a newer one's
    /// (`State::loose`).
    pull_copies: bool,
    /// The stream's configurations are kept at its nodes: registered, pulled, named by a
    /// promise and retired. Off, as in the code (spec/OWNED-CONFIG.md §4): a claim hears of
    /// the lists its promisers name alone.
    configs: bool,
    /// A node settles only once every node of each list it went by since goes by its list or a
    /// newer one (`Node::peers_go_by`, Placement rule `settle_waits`): no node of the old list
    /// takes a plain write by it after the settle. Off, it settles at once.
    settle_waits: bool,
    /// The settle's pull takes what the nodes its own list leaves out hold too
    /// (`Node::hand_off` follows them, `Node::dropped`). Off, only what its list's nodes hold
    /// (`Node::follow_peers`, as the code was): a batch on a node leaving, not handed off yet,
    /// is missed.
    follow_dropped: bool,
    /// A node that settled without hearing a node its list leaves out promises no claim of a
    /// stream that node may hold a plain batch of, while no node that answers holds an owner's log
    /// of it (`Node::forgot_none_of`; with an owner's log, every node promised a claim before, the
    /// silent one too, and refuses plain writes since: OwnedWriter's `owned_log`). Off, as the
    /// code was, it settles as if that node had nothing.
    forget_refuses: bool,
    /// A forgotten node is struck off only once it goes by the list or a newer one. Off, once
    /// it answers: by its old list it may take a plain write after.
    meet_waits: bool,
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
    /// A node new to the stream answers for no plain batch, even one repair brought it, until it
    /// settled, or a node of each list by which it was not one of the stream's says it promised
    /// no claim (`Ask`, `Node::hears_unclaimed`). Off, one that knows of no claim yet
    /// acknowledges a batch beside the owner. (Read with `Plain::steps` alone.)
    gained_waits: bool,
    /// The node that says so goes by the new node's list, or a newer one: what it promises from
    /// then on needs the new node's promise too. Off, one that has not adopted the list says so
    /// and promises a claim after, by its own list alone; or one that adopts it between its look
    /// at its fence and at its lists (`Node::owned_control`).
    ask_by_list: bool,
    /// One that holds no fence, and is itself new to the stream by a list since it settled, says
    /// nothing of the claims promised before it came (`Node::owned_control`, `Copy`'s `under`).
    /// Off, its silence is taken for "no claim", by the ask and by the settle.
    new_unsaid: bool,
    /// A settle takes the fences at a node its own list leaves out, too, if it was new to the
    /// stream by a list since (`Node::pull_copies`, `passed`). Off, it settles with none, and from
    /// then on its silence is taken for "no claim".
    left_pulls: bool,
    /// A settle takes its sources' fences even when no owner's log comes with them
    /// (`Node::pull_copies`, `fence_pulled`). Off, it finds streams by their logs alone.
    pull_fence: bool,
    /// It takes such a fence only if the claim may own the stream (`could_own`; the code's
    /// `fences::newest_claim`). Off, any: a claim that failed shuts plain writers out of one more node.
    fence_judged: bool,
    /// A node new to the stream promises nothing until it settled (`Node::owned_control`, through
    /// `Node::gained`): a rule of the code, which keeps no configurations.
    gained_refuses: bool,
    /// A node its list leaves out hands a plain batch to every node of its list before it lets the
    /// stream go (`Node::hand_off_stream`).
    release_hands: bool,
    /// A node settles only while each node it heard goes by its very list: one on a newer list
    /// tells it as the settle follows it, and it goes by that one (`Node::repair_peer`).
    settle_hears: bool,
    /// A node that takes an owner's append names the lists it goes by, and the append is
    /// acknowledged by a majority of each (`Node::owner_lists`, `owner::decide::enough`;
    /// `OwnedSkew` has this alone).
    append_lists: bool,
    /// A forgotten node still on the list is struck off only once it settled, and by a node on
    /// its very list: one on an older list goes by the newer as it follows it, and asks again
    /// (`Node::meet`, `Node::meet_forgotten`).
    meet_settled: bool,
    /// A node that goes from a list to one past the next counts the list it skipped among those it
    /// went by since it settled, so it asks that one's nodes too (`Node::adopt_after`). Off, as
    /// `Node::adopt_list` was, it knows the one it left alone. (`ALL` keeps configurations, by
    /// which it needs no such rule.)
    skip_learns: bool,
}

const ALL: Rules = Rules {
    phase1_all: true,
    register_at_promise: true,
    settle_pulls: true,
    pull_copies: true,
    configs: true,
    settle_waits: true,
    follow_dropped: true,
    forget_refuses: true,
    meet_waits: true,
    pull_chain: true,
    joint_ack: true,
    retire_after_adopt: true,
    append_before_seal_check: true,
    tail_after_seal: true,
    lists_in_replies: true,
    release_after_retire: true,
    serve_until_retired: true,
    gained_waits: true,
    ask_by_list: true,
    new_unsaid: true,
    left_pulls: true,
    pull_fence: true,
    fence_judged: true,
    gained_refuses: false,
    release_hands: false,
    settle_hears: false,
    append_lists: false,
    meet_settled: false,
    skip_learns: false,
};

/// What the code has of the rules (spec/OWNED-CONFIG.md §4): no configuration is kept, and a
/// node its list leaves out serves nothing. No configuration being retired, no node releases
/// the stream: the hand-off comes as late as it can (`Node::hand_off_stream`; when it comes is
/// `OwnedSettle`'s subject).
const CODE: Rules = Rules {
    configs: false,
    serve_until_retired: false,
    gained_refuses: true,
    release_hands: true,
    settle_hears: true,
    append_lists: true,
    meet_settled: true,
    skip_learns: true,
    ..ALL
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
    /// Nodes holding X on the log their copy names, and those holding its batch alone, their
    /// copy naming an older owner's log (`pull_copies` off): a promise hands X over only of
    /// the first (`LocalNode::held_copy` counts the batches of the copy's own runs).
    x: u8,
    loose: u8,
    /// Nodes holding an owner's log (adopted a claim's, or pulled one).
    olog: u8,
    /// Nodes holding the plain writer's batch.
    wev: u8,
    released: u8,
    /// Nodes down, and those each node's settle forgot and has not met since (durable:
    /// `PlacementFile::forgot`).
    down: u8,
    forgot: [u8; N],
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
    x_heard: u8,
    x_acked: bool,
    y_acked: bool,
    w_acked: bool,
    /// Every node the last list leaves out went by it before claim 1 had a promise (read only
    /// by the reachability check, `goal`).
    left_first: bool,
    /// The plain writer's sends (`Plain::steps`), by the list and `since` of the node sent to;
    /// the one followed, and the nodes that count for it.
    sent: u8,
    key: u8,
    counted: u8,
    /// The nodes new to the stream that heard, by the list each goes by, that no claim of it has
    /// it (`Node::hears_unclaimed`).
    asked: u8,
}

impl State {
    /// The nodes that say nothing of the stream: down, or they let it go.
    fn gone(&self) -> u8 {
        self.released | self.down
    }
}

struct OwnedConfig {
    r: Rules,
    lists: &'static [u8],
    /// The list each claim's node goes by.
    view: [u8; CLAIMS],
    /// Nodes that go from list 0 straight to list 2.
    skippers: u8,
    writer: bool,
    /// Nodes that may go down, and come back.
    downs: u8,
    /// Groups of nodes alike in every list (symmetry reduction sorts each).
    groups: &'static [u8],
    /// Where the stream starts.
    start: Start,
    /// A reachability check (`ClaimEstablished`, violated once claim 1 is established after
    /// every node the last list leaves out went by it first): the design's progress, not a
    /// safety property.
    goal: bool,
    plain: Plain,
}

/// How the plain writer's batch goes.
#[derive(Clone, Copy, Default)]
struct Plain {
    /// Send, take, repair and retry are steps of their own.
    steps: bool,
    /// Claim 1 does not wait for claim 0.
    rival: bool,
    /// Only `ExclusiveMode` is looked at: no owner's entry is appended.
    exclusive: bool,
    /// `StaysOpen` and `NeedlessFence` are looked at.
    open: bool,
    /// No list is given while two nodes have not settled under the one before (`given`).
    gated: bool,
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
        // (a plain batch it holds, handed first to every node of its list, each holding the stream
        // by its own: `Node::hand_off_stream`, `Control::Lacks`)
        let of = self.lists[s.list[n] as usize];
        let has = |j: usize| s.wev & 1 << j != 0 && self.holds(s, j);
        let handed = !(self.plain.steps || self.r.release_hands)
            || s.wev & bit == 0
            || (0..N).filter(|&j| of & 1 << j != 0).all(has);
        out && handed && (!self.r.release_after_retire || retired)
    }

    /// Whether node `n` holds the stream by the list it goes by: only such a node answers an
    /// owner's request (`Node::owned_control`, "this node is not one of the stream's").
    /// The nodes of any list: the others take no step.
    fn members(&self) -> u8 {
        self.lists.iter().fold(0, |a, &l| a | l)
    }

    /// Whether node `n` serves the claims' promises and the owner's appends: it holds the
    /// stream by its list, or (`serve_until_retired`) a configuration naming it, claim 0's
    /// before an owner's or one a claim took, is not retired there.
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

    /// Whether node `n` is new to the stream since it last settled (`Node::gained`).
    fn gained(&self, s: &State, n: usize) -> bool {
        (0..self.lists.len()).any(|l| s.since[n] & 1 << l != 0 && self.lists[l] & 1 << n == 0)
    }

    /// Node `n` takes what the nodes `from` hold: their entries, writer evidence and owner's
    /// logs, their fences and, with `pull_chain`, their chains. With `pull_copies` off, one
    /// not new to the stream takes no copy: neither a log nor a fence, and X's batch alone.
    fn pull(&self, s: &State, t: &mut State, n: usize, from: u8) {
        let bit = 1 << n;
        if !self.r.pull_copies && !self.gained(s, n) {
            if (s.x | s.loose) & from != 0 && s.x & bit == 0 {
                t.loose |= bit;
            }
            if s.wev & from != 0 {
                t.wev |= bit;
            }
            return;
        }
        for src in (0..N).filter(|&src| from & 1 << src != 0) {
            if self.r.pull_chain {
                t.chain[n] |= s.chain[src] & !s.retired[src];
            }
            // (an owned copy comes with its fence, `pull_copies`: a node new to the stream
            // refuses a plain write as its sources do)
            let fence = s.fence[src];
            let judged = !self.r.fence_judged || self.could_own(s, n, from, fence);
            // (a node that holds a plain batch and no owner's log takes no fence alone, as it
            // promises no claim: `decide::written`)
            let written = s.wev & (from | bit) != 0;
            let on = self.r.left_pulls || self.lists[t.list[n] as usize] & bit != 0;
            if on && (s.olog & 1 << src != 0 || self.r.pull_fence && judged && !written) {
                t.fence[n] = t.fence[n].max(s.fence[src]);
            }
        }
        if s.loose & from != 0 {
            t.loose |= bit;
        }
        for (have, of) in [(&mut t.x, s.x), (&mut t.olog, s.olog), (&mut t.wev, s.wev)] {
            if of & from != 0 {
                *have |= bit;
            }
        }
    }

    /// Whether node `j` has no word of the stream's claims: rule `new_unsaid`.
    fn unsaid(&self, s: &State, j: usize) -> bool {
        let new = |l: usize| s.since[j] & 1 << l != 0 && self.lists[l] & 1 << j == 0;
        self.r.new_unsaid && s.fence[j] == 0 && (0..self.lists.len()).any(new)
    }

    /// Whether the claim of epoch `e` could own the stream by a list node `n` went by since it
    /// settled, for all that `n` heard of the nodes `from`: it needs every node of the list, or a
    /// majority once one heard from holds an owner's log. One not heard from may have promised.
    fn could_own(&self, s: &State, n: usize, from: u8, e: u8) -> bool {
        let heard = from | 1 << n;
        let promised = (0..N)
            .filter(|&j| heard & 1 << j == 0 || s.fence[j] >= e || self.unsaid(s, j))
            .fold(0u8, |a, j| a | 1 << j);
        let owned = s.olog & heard != 0;
        (0..self.lists.len())
            .filter(|&l| s.since[n] & 1 << l != 0)
            .map(|l| self.lists[l])
            .any(|of| {
                let need = if owned { majority(of) } else { of.count_ones() };
                (promised & of).count_ones() >= need
            })
    }

    /// Whether the stream takes neither a plain write nor a claim again: every node of the last
    /// list settled under it and refuses plain writes, one holds a plain batch and no owner's log,
    /// so refuses each claim to come, and no claim made has the stream or can still have it.
    fn shut(&self, s: &State) -> bool {
        let last = self.lists.len() - 1;
        let of = self.lists[last];
        let on = |j: &usize| of & 1 << j != 0;
        let settled = |j: usize| s.list[j] as usize == last && s.since[j] == 0;
        let may = |c: usize| {
            let refused = |&j: &usize| {
                s.promised[c] & 1 << j == 0
                    && (s.fence[j] >= Self::epoch(c) || s.wev & !s.olog & 1 << j != 0)
            };
            let view = self.config(c + 1);
            s.owns[c] || !(0..N).any(|j| view & 1 << j != 0 && refused(&j))
        };
        (0..N).filter(on).all(|j| settled(j) && s.fence[j] != 0)
            && s.olog & of == 0
            && s.wev & of != 0
            && !(0..CLAIMS).any(may)
    }

    /// Each list a node may go by, with those it may have gone by since it settled.
    fn keys(&self) -> Vec<(u8, u8)> {
        let n = self.lists.len() as u8;
        (0..n)
            .flat_map(|l| (0..1u8 << l).map(move |since| (l, since)))
            .collect()
    }

    /// The nodes a node of `key` sends a plain batch on to.
    fn targets(&self, (l, since): (u8, u8)) -> u8 {
        (0..self.lists.len())
            .filter(|&i| i == l as usize || since & 1 << i != 0)
            .fold(0, |a, i| a | self.lists[i])
    }

    /// Whether the nodes `m` acknowledge a plain batch sent by a node of `key`: one copy on each
    /// list.
    fn acks(&self, m: u8, (l, since): (u8, u8)) -> bool {
        let joint = |i: usize| self.r.joint_ack && since & 1 << i != 0;
        (0..self.lists.len())
            .filter(|&i| i == l as usize || joint(i))
            .all(|i| m & self.lists[i] != 0)
    }

    /// The plain writer's batch, step by step (`Plain::steps`).
    fn plain_steps(&self, s: &State, out: &mut Vec<State>) {
        if s.w_acked {
            return;
        }
        let keys = self.keys();
        let up = self.members() & !s.gone();
        for n in (0..N).filter(|&n| up & 1 << n != 0) {
            let bit = 1u8 << n;
            let new = |l: usize| s.since[n] & 1 << l != 0 && self.lists[l] & bit == 0;
            let held = s.wev & bit != 0;
            // Repair(n) (`Node::follow_peers`): no promise refuses it, nor does a node new to the
            // stream: it settles by what it follows
            let from = (0..N).any(|j| {
                let by = self.lists[s.list[n] as usize] & 1 << j != 0;
                let off = !self.holds(s, j) && self.lists[s.list[j] as usize] & bit != 0;
                s.wev & up & 1 << j != 0 && (by || off)
            });
            if from && self.holds(s, n) && !held {
                let mut t = *s;
                t.wev |= bit;
                out.push(t);
            }
            // Ask(n) (`Node::hears_unclaimed`): of each list it is new by, one that answers
            if self.r.gained_waits && (0..self.lists.len()).any(new) && s.asked & bit == 0 {
                let tells = |l: usize| {
                    (0..N).any(|h| {
                        let hb = 1u8 << h;
                        self.lists[l] & up & hb != 0
                            && (s.list[h] >= s.list[n] || !self.r.ask_by_list)
                            && s.fence[h] == 0
                            && !self.unsaid(s, h)
                    })
                };
                if (0..self.lists.len()).filter(|&l| new(l)).all(tells) {
                    let mut t = *s;
                    t.asked |= bit;
                    out.push(t);
                }
                continue;
            }
            // Send(n) (`Node::append`): node `n` stores the batch, or holds it already
            let at = |&k: &(u8, u8)| k == (s.list[n], s.since[n]);
            let k = keys.iter().position(at).expect("a key");
            let open = s.fence[n] == 0 || held;
            if self.holds(s, n) && open && s.sent & 1 << k == 0 {
                let mut t = *s;
                t.sent |= 1 << k;
                t.wev |= bit;
                if k == s.key as usize {
                    t.counted |= bit;
                    t.w_acked = self.acks(t.counted, keys[k]);
                }
                out.push(t);
            }
            // Take(n, k): node `n` takes, or answers for, the batch a node of `k` sends on
            let takes = |k: usize| {
                let mine = 1u8 << s.list[n] | s.since[n];
                let on =
                    (0..self.lists.len()).any(|l| mine & 1 << l != 0 && self.lists[l] & bit != 0);
                // (left out by its list, it takes copies until it settles, `Node::takes`)
                let left = (0..s.list[n] as usize).any(|l| self.lists[l] & bit != 0);
                let on = on || !self.holds(s, n) && left;
                s.sent & 1 << k != 0 && self.targets(keys[k]) & bit != 0 && on
            };
            for k in (0..keys.len()).filter(|&k| takes(k)) {
                if !held && s.fence[n] != 0 {
                    continue;
                }
                let mut t = *s;
                t.wev |= bit;
                if k == s.key as usize {
                    t.counted |= bit;
                    t.w_acked = self.acks(t.counted, keys[k]);
                }
                if t != *s {
                    out.push(t);
                }
            }
        }
    }

    /// Whether the operator gave list `l` (`leader0-node place`, without `--force`): not while two
    /// nodes of the list before have not settled under it.
    fn given(&self, s: &State, l: usize) -> bool {
        let settled = |j: &usize| s.list[*j] as usize == l - 1 && s.since[*j] == 0;
        let on = |j: &usize| self.lists[l - 1] & 1 << j != 0;
        !self.plain.gated
            || s.list.iter().any(|&at| at as usize >= l)
            || (0..N).filter(on).filter(|j| !settled(j)).count() <= 1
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
        // (X on the copy's log: its batch is held too)
        s.loose &= !s.x;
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
        // (once the last claim owns the stream no promise is left: the chains, and the owner's
        // logs but where a settle counts those it hears of (`settle_hears`), are read only by a
        // promise, and by a settle that copies them into each other)
        if s.owns[CLAIMS - 1] {
            s.chain = [0; N];
            if !self.r.settle_hears {
                s.olog = 0;
            }
        }
        if s.w_acked {
            (s.sent, s.key, s.counted, s.asked) = (0, 0, 0, 0);
        }
        if s.owns.iter().any(|&o| o) && self.plain.exclusive {
            for c in 0..CLAIMS {
                (s.promised[c], s.lists_heard[c], s.logged[c]) = (0, 0, false);
                s.heard[c] = 0;
            }
            s.chain = [0; N];
        }
        // (the append's progress, once acknowledged: it needs `!x_acked`)
        if s.x_acked {
            (s.checked, s.took_x, s.x_heard) = (0, 0, 0);
        }
        // (a released node takes no step and is no source: its list, settling, fence and
        // retirement are read no more)
        for n in (0..N).filter(|&n| s.released & 1 << n != 0) {
            (s.list[n], s.since[n], s.fence[n], s.retired[n]) = (0, 0, 0, 0);
            (s.down, s.forgot[n]) = (s.down & !(1 << n), 0);
            s.asked &= !(1 << n);
        }
        s
    }
}

impl OwnedConfig {
    /// The initial states, each of a promise set and an adoption majority (`Start::Claimed`).
    fn starts(&self) -> Vec<State> {
        let mut s = State::default();
        // (configuration 0, the one an owner held the stream under before, on each of its
        // nodes; a stream no owner has held has none registered anywhere)
        for n in 0..N {
            if self.lists[0] & 1 << n != 0 && self.start != Start::Writer {
                s.chain[n] = 1;
            }
        }
        match self.start {
            Start::Writer if self.plain.steps => {
                let keyed = |key| State { key, ..s };
                return (0..self.keys().len() as u8).map(keyed).collect();
            }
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

    /// Rule `configs` off: no configuration is kept, at a node or by a claim.
    fn keep_configs(&self, s: &mut State) {
        if !self.r.configs {
            (s.chain, s.heard) = ([0; N], [0; CLAIMS]);
        }
    }

    /// `Model::next`, before what rule `configs` drops.
    fn steps(&self, s: &State, out: &mut Vec<State>) {
        // (the nodes that take a plain batch: no promise recorded there, `plain_write_refused`)
        let unfenced = (0..N)
            .filter(|&j| s.fence[j] == 0 && (s.released | s.down) & 1 << j == 0)
            .fold(0u8, |a, j| a | 1 << j);
        // Write(n, m): the plain writer's batch at one copy, at a node that holds the stream by
        // the list it goes by and has recorded no promise. With `joint_ack`, a node not settled
        // acknowledges it only once one node of each list it went by since holds it too
        // (`Node::joint`, `joint_met`): `m`, a least such set of nodes that take it.
        if self.writer && self.plain.steps {
            self.plain_steps(s, out);
        } else if self.writer {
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
            // Down(n), Up(n)
            if self.downs & bit != 0 {
                let mut t = *s;
                t.down ^= bit;
                out.push(t);
            }
            if s.down & bit != 0 {
                continue;
            }
            // Meet(n, d) (`Node::meet_forgotten`)
            for d in (0..N).filter(|&d| s.forgot[n] & 1 << d != 0 && s.down & 1 << d == 0) {
                let on = self.lists[s.list[d] as usize] & 1 << d != 0;
                let settled =
                    !self.r.meet_settled || on && s.since[d] == 0 && s.list[d] == s.list[n];
                let goes_by = settled && s.list[d] >= s.list[n];
                if s.released & 1 << d != 0 || goes_by || !self.r.meet_waits {
                    let mut t = *s;
                    t.forgot[n] &= !(1 << d);
                    self.pull(s, &mut t, n, 1 << d & !s.released);
                    out.push(t);
                }
            }
            // Adopt(n) (`Node::adopt_list`): the next list (a skipper, the one after it); the
            // one it left is named by its promises till it settles (`since`, a node it leaves
            // out answers no promise)
            if let Some(l) = self.next_list(s, n).filter(|&l| self.given(s, l as usize)) {
                let mut t = *s;
                t.list[n] = l;
                t.asked &= !(1 << n);
                if self.lists[l as usize] & bit != 0 {
                    t.since[n] |= match self.r.skip_learns {
                        true => (1 << l) - (1 << s.list[n]),
                        false => 1 << s.list[n],
                    };
                }
                let last = self.lists.len() - 1;
                let leavers = self.members() & !self.lists[last];
                let left = (0..N)
                    .all(|j| (leavers & !s.released) & 1 << j == 0 || t.list[j] as usize == last);
                if self.goal && left && s.promised[1] == 0 && !s.owns[1] {
                    t.left_first = true;
                }
                out.push(t);
            }
            // Settle(n) (`Node::pull_copies`, `hand_off`'s follow, then `record_handed_off`):
            // with `settle_pulls`, the chain, entries and writer evidence of every node of each
            // list it went by since (a crash before it is a state like any: the adopted list and
            // `since` are durable)
            let all = (0..self.lists.len())
                .filter(|&l| s.since[n] & 1 << l != 0)
                .fold(0u8, |a, l| a | self.lists[l]);
            let own = self.lists[s.list[n] as usize];
            // (down and on its own list: waited for; down and left out: forgotten)
            let silent = all & s.down & !own;
            let waited = (0..N).filter(|&j| all & !silent & 1 << j != 0).all(|j| {
                let up = s.down & 1 << j == 0;
                s.released & 1 << j != 0
                    || up && {
                        let (theirs, mine) = (s.list[j], s.list[n]);
                        theirs == mine || theirs > mine && !self.r.settle_hears
                    }
            });
            // (of a stream an owner wrote, it hears half of each of those lists, itself counted
            // where it holds the log: `unmet`, OwnedSettle rule `pull_meets`)
            let heard = all & !silent & !bit | bit & s.olog;
            let owned = s.olog & (heard | bit) & !s.released != 0;
            let meets = !self.r.settle_hears
                || !owned
                || (0..self.lists.len())
                    .filter(|&l| s.since[n] & 1 << l != 0)
                    .map(|l| self.lists[l])
                    .all(|of| (heard & of).count_ones() * 2 >= of.count_ones());
            if s.since[n] != 0 && meets && (!self.r.settle_waits || waited) {
                // (every node of them that answers: `hand_off` follows each, and waits for one
                // it cannot follow, `MC_owned_writer_copies_shrink_stale`)
                let followed = match self.r.follow_dropped {
                    true => all,
                    false => own,
                };
                let sources = match self.r.settle_pulls {
                    true => followed & all & !s.released & !s.down & !bit,
                    false => 0,
                };
                let mut t = *s;
                t.since[n] = 0;
                t.asked &= !(1 << n);
                t.forgot[n] |= silent;
                self.pull(s, &mut t, n, sources);
                out.push(t);
            }
            // Release(n)
            if self.may_release(s, n) {
                let mut t = *s;
                t.released |= bit;
                t.x &= !bit;
                t.loose &= !bit;
                t.olog &= !bit;
                t.wev &= !bit;
                t.chain[n] = 0;
                out.push(t);
            }
        }
        for c in 0..CLAIMS {
            let e = Self::epoch(c);
            // (claim 1 once claim 0 holds the stream: rival claims are `OwnedStreams`'s)
            if c > 0 && !s.established[0] && !self.plain.rival {
                continue;
            }
            let over = self.plain.exclusive && s.owns.iter().any(|&o| o);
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
                // (new to the stream and not settled, it promises nothing: `Node::owned_control`)
                let new = |l: usize| s.since[n] & 1 << l != 0 && self.lists[l] & bit == 0;
                let refuses = self.plain.steps || self.r.gained_refuses;
                let gained = refuses && (0..self.lists.len()).any(new);
                let looked = self.r.tail_after_seal || s.peeked[c] & bit != 0;
                if looked
                    && !over
                    && !gained
                    && !s.owns[c]
                    && s.fence[n] < e
                    && s.promised[c] & bit == 0
                {
                    let mut t = *s;
                    let forgot = self.r.forget_refuses && s.forgot[n] != 0;
                    // (an owner's log on any node of its list that answers says every node
                    // promised a claim: `forgot_none_of` asks them)
                    let mine = self.lists[s.list[n] as usize];
                    let live = s.olog & mine & !(s.down | s.released) != 0;
                    let refused = (s.wev & bit != 0 && s.olog & bit == 0) || (forgot && !live);
                    if !refused {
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
                    // (its log names X's run now: the batch it held is on it)
                    t.x |= s.loose & bit;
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
            if ready && self.r.configs {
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
        if s.established[0] && !s.x_acked && !self.plain.exclusive {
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
                if self.r.append_lists && t.took_x != s.took_x {
                    t.x_heard |= 1 << s.list[n] | s.since[n];
                }
                out.push(t);
            }
            let named = (0..self.lists.len())
                .filter(|&l| s.x_heard & 1 << l != 0)
                .map(|l| self.lists[l])
                .all(|of| (s.took_x & of).count_ones() >= majority(of));
            if named && (s.took_x & c0).count_ones() >= majority(c0) {
                let mut t = *s;
                t.x_acked = true;
                out.push(t);
            }
        }
        // Claim 1's entry Y where its log lacks X.
        if s.established[1] && !s.logx[1] && !s.y_acked && !self.plain.exclusive {
            let mut t = *s;
            t.y_acked = true;
            out.push(t);
        }
    }
}

impl Model for OwnedConfig {
    type State = State;

    fn init(&self) -> Vec<State> {
        let mut out = self.starts();
        out.iter_mut().for_each(|s| self.keep_configs(s));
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
                (b(s.x), b(s.loose), b(s.olog), b(s.wev), b(s.released)),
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
                (b(s.checked), b(s.took_x), b(s.down), s.forgot[n]),
                (b(s.counted), b(s.asked)),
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
        t.loose = p(s.loose);
        t.counted = p(s.counted);
        t.asked = p(s.asked);
        (t.released, t.down) = (p(s.released), p(s.down));
        (t.checked, t.took_x) = (p(s.checked), p(s.took_x));
        for c in 0..CLAIMS {
            (t.promised[c], t.adopted[c]) = (p(s.promised[c]), p(s.adopted[c]));
            (t.peeked[c], t.peek_x[c]) = (p(s.peeked[c]), p(s.peek_x[c]));
        }
        t
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        let from = out.len();
        self.steps(s, out);
        out[from..].iter_mut().for_each(|t| self.keep_configs(t));
    }

    fn check_inv(&self, s: &State, _has_next: bool) -> Result<(), &'static str> {
        if self.goal && s.established[1] && s.left_first {
            return Err("ClaimEstablished");
        }
        if s.w_acked && s.owns.iter().any(|&o| o) {
            return Err("ExclusiveMode");
        }
        if self.plain.open && self.shut(s) {
            return Err("StaysOpen");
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

    fn check_step(&self, s: &State, t: &State) -> Result<(), &'static str> {
        let settles = |n: &usize| s.since[*n] != 0 && t.since[*n] == 0;
        let Some(n) = (0..N).find(settles).filter(|_| self.plain.open) else {
            return Ok(());
        };
        let e = t.fence[n];
        let owned = s.owns.iter().any(|&o| o) || s.olog != 0;
        // (a node that let the stream go says nothing of what it promised, nor does a new one)
        let gone = |j: usize| s.gone() & 1 << j != 0;
        let may = |j: usize| gone(j) || s.fence[j] >= e || self.unsaid(s, j);
        let all = |l: usize| (0..N).all(|j| self.lists[l] & 1 << j == 0 || may(j));
        let by = (0..self.lists.len()).any(|l| s.since[n] & 1 << l != 0 && all(l));
        match e > s.fence[n] && !owned && !by {
            true => Err("NeedlessFence"),
            false => Ok(()),
        }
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
) -> CheckResult {
    check_safety(&OwnedConfig {
        r,
        lists,
        view,
        skippers,
        writer: start == Start::Writer,
        downs: 0,
        groups,
        start,
        goal: false,
        plain: Plain::default(),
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
const SHRINK_SINGLE: &[u8] = &[ABC, 0b00001];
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

fn code_off(f: fn(&mut Rules)) -> Rules {
    let mut r = CODE;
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
const SHRINK_THREE_S: Scenario = (SHRINK_THREE, [0, 1], 0, AB_C);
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
/// ABCDE -> ABC, every claim by a node already on ABC.
const SHRINK_NEW_S: Scenario = (SHRINK, [1, 1], 0, ABC_DE);
/// ABC -> A: the node that stays is a majority of the new list, and the two that leave one of
/// the old.
const SHRINK_SINGLE_S: Scenario = (SHRINK_SINGLE, [0, 1], 0, A_BC);
/// ABC -> ABCD -> ABC, A and B skipping ABCD: claim 0 under ABCD, claim 1 under the last ABC.
const SKIP_ONE_S: Scenario = (SKIP_ONE, [1, 2], AB, AB_C_D);
/// A -> B -> A, and AB -> BC -> AB, A skipping the one between: the claims under it and the last.
const SKIP_SINGLE_S: Scenario = (&[0b00001, 0b00010, 0b00001], [1, 2], 0b00001, &[]);
const SKIP_PAIR_S: Scenario = (&[AB, 0b00110, AB], [1, 2], 0b00001, &[]);
/// AB -> C -> A, and ABC -> DE -> A: A, which skips the one between, is then the stream's only node.
const SKIP_LOWERED_S: Scenario = (&[AB, 0b00100, 0b00001], [1, 2], 0b00001, &[]);
/// A -> C -> A: a plain batch of A's, and a claim C alone promised.
const HOLDERS_SILENT_S: Scenario = (&[0b00001, 0b00100, 0b00001], [1, 2], 0, &[]);
const SKIP_LOWERED_THREE_S: Scenario = (&[ABC, 0b11000, 0b00001], [1, 2], 0b00001, &[]);
/// ABC alone.
const FIXED_S: Scenario = (FIXED, [0, 0], 0, ABC_DE);

fn go(r: Rules, (lists, view, skippers, groups): Scenario, start: Start) -> CheckResult {
    run(r, lists, view, skippers, groups, start)
}

/// `go`, the nodes the last list leaves out may go down and come back.
fn go_down(r: Rules, (lists, view, skippers, groups): Scenario, start: Start) -> CheckResult {
    let every = lists.iter().fold(0, |a, &l| a | l);
    check_safety(&OwnedConfig {
        r,
        lists,
        view,
        skippers,
        writer: start == Start::Writer,
        downs: every & !lists[lists.len() - 1],
        groups,
        start,
        goal: false,
        plain: Plain::default(),
    })
}

/// `go`, the nodes that skip a list may be down meanwhile, as one that skips was.
fn go_silent(r: Rules, (lists, view, skippers, groups): Scenario, downs: u8) -> CheckResult {
    check_safety(&OwnedConfig {
        r,
        lists,
        view,
        skippers,
        writer: true,
        downs,
        groups,
        start: Start::Writer,
        goal: false,
        plain: Plain::default(),
    })
}

fn go_skip(r: Rules, (lists, view, skippers, groups): Scenario, start: Start) -> CheckResult {
    check_safety(&OwnedConfig {
        r,
        lists,
        view,
        skippers,
        writer: start == Start::Writer,
        downs: skippers,
        groups,
        start,
        goal: false,
        plain: Plain::default(),
    })
}

/// Whether claim 1 can be established (`ClaimEstablished` "violated": it can).
fn reach(r: Rules, (lists, view, skippers, groups): Scenario, start: Start) -> CheckResult {
    check_safety(&OwnedConfig {
        r,
        lists,
        view,
        skippers,
        writer: start == Start::Writer,
        downs: 0,
        groups,
        start,
        goal: true,
        plain: Plain::default(),
    })
}

/// Lists, the claims' views, and the nodes that may go down: a plain batch step by step against
/// two rival claims.
type Race = (&'static [u8], [u8; CLAIMS], u8);
const ABD: u8 = 0b01011;
const REPLACE_OLD: Race = (&[ABC, ABD], [0, 1], 0);
const REPLACE_NEW: Race = (&[ABC, ABD], [1, 1], 0);
const PLAIN_RAISE: Race = (&[ABC, ABCD], [0, 1], 0);
const PLAIN_SHRINK: Race = (SHRINK, [0, 1], 0);
/// A, then AB, then BC: C judges the claims A promised by what A and B say, and B may know none.
const PLAIN_TWICE: Race = (&[0b00001, AB, 0b00110], [0, 1], 0);
/// AB, then AC, then CD.
const PLAIN_TWICE_PAIR: Race = (&[AB, 0b00101, 0b01100], [0, 1], 0);
/// AB, then AC, then AD: C comes and goes, and D asks it.
const PLAIN_PASSED: Race = (&[AB, 0b00101, 0b01001], [0, 1], 0);

const PLAIN_BACK: Race = (&[ABC, ABD, ABC], [0, 2], 0);

fn race(r: Rules, of: Race) -> CheckResult {
    race_open(r, of, true)
}

fn race_open(r: Rules, (lists, view, downs): Race, open: bool) -> CheckResult {
    let alike = |a: usize, b: usize| {
        let same = |m: u8| m >> a & 1 == m >> b & 1;
        lists.iter().all(|&l| same(l)) && same(downs)
    };
    let every = lists.iter().fold(0, |a, &l| a | l);
    let mut left: Vec<usize> = (0..N).filter(|&n| every & 1 << n != 0).collect();
    let mut groups = vec![];
    while let Some(&a) = left.first() {
        let of = (left.iter().filter(|&&b| alike(a, b))).fold(0u8, |m, &b| m | 1 << b);
        left.retain(|&n| of & 1 << n == 0);
        groups.push(of);
    }
    check_safety(&OwnedConfig {
        r,
        lists,
        view,
        skippers: 0,
        writer: true,
        downs,
        groups: Box::leak(groups.into_boxed_slice()),
        start: Start::Writer,
        goal: false,
        plain: Plain {
            steps: true,
            rival: true,
            exclusive: true,
            open,
            gated: true,
        },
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
        // (the node the list leaves out may be down then, and come back: the settle does not
        // wait for it, `forget_dropped`)
        holds("owned_config/MC_owned_config_down_three", false, || {
            go_down(ALL, SHRINK_THREE_S, Claimed)
        }),
        holds("owned_config/MC_owned_config_down_shrink", true, || {
            go_down(ALL, SHRINK_ONE_S, Claimed)
        }),
        holds("owned_config/MC_owned_config_down_writer", false, || {
            go_down(ALL, SHRINK_ONE_NEW_S, Writer)
        }),
        // (the code as it was: settled without D, as if D had nothing)
        fails(
            "owned_config/MC_owned_config_down_forgotten",
            "ExclusiveMode",
            || go_down(off(|r| r.forget_refuses = false), SHRINK_ONE_NEW_S, Writer),
        ),
        fails(
            "owned_config/MC_owned_config_down_met_early",
            "ExclusiveMode",
            || go_down(off(|r| r.meet_waits = false), SHRINK_ONE_NEW_S, Writer),
        ),
        // (the code as it was, no node down: D's batch, not handed off yet, not followed)
        fails(
            "owned_config/MC_owned_config_dropped_unfollowed",
            "ExclusiveMode",
            || go(off(|r| r.follow_dropped = false), SHRINK_ONE_NEW_S, Writer),
        ),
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
        // (the code's rules: a claim hears of the lists its promisers name, of no
        // configuration. The owner's log, and X, on the nodes that leave and fewer than a
        // majority of those that stay)
        holds(
            "owned_config/MC_owned_config_code_shrink_single",
            false,
            || go(CODE, SHRINK_SINGLE_S, Claimed),
        ),
        holds(
            "owned_config/MC_owned_config_code_shrink_five",
            false,
            || go(CODE, SHRINK_S, Claimed),
        ),
        holds(
            "owned_config/MC_owned_config_code_shrink_five_writer",
            false,
            || go(CODE, SHRINK_NEW_S, Writer),
        ),
        holds(
            "owned_config/MC_owned_config_code_shrink_five_writer_old",
            false,
            || go(CODE, SHRINK_S, Writer),
        ),
        fails(
            "owned_config/MC_owned_config_copies_unpulled_single",
            "NoLostAck",
            || {
                go(
                    code_off(|r| r.pull_copies = false),
                    SHRINK_SINGLE_S,
                    Claimed,
                )
            },
        ),
        fails(
            "owned_config/MC_owned_config_copies_unpulled",
            "NoLostAck",
            || go(code_off(|r| r.pull_copies = false), SHRINK_S, Claimed),
        ),
        holds(
            "owned_config/MC_owned_config_copies_unpulled_writer",
            false,
            || go(code_off(|r| r.pull_copies = false), SHRINK_NEW_S, Writer),
        ),
        // (A was down while the stream went to other nodes and came back: it goes from the first
        // list to the third)
        holds(
            "owned_config/MC_owned_config_code_skip_single",
            false,
            || go_skip(CODE, SKIP_SINGLE_S, OwnedBefore),
        ),
        holds(
            "owned_config/MC_owned_config_code_skip_writer",
            false,
            || go_skip(CODE, SKIP_PAIR_S, Writer),
        ),
        holds(
            "owned_config/MC_owned_config_code_skip_lowered",
            false,
            || go_skip(CODE, SKIP_LOWERED_S, OwnedBefore),
        ),
        holds(
            "owned_config/MC_owned_config_code_skip_lowered_three",
            false,
            || go_skip(CODE, SKIP_LOWERED_THREE_S, OwnedBefore),
        ),
        fails(
            "owned_config/MC_owned_config_skip_unlearned",
            "NoLostAck",
            || {
                go_skip(
                    code_off(|r| r.skip_learns = false),
                    SKIP_LOWERED_S,
                    OwnedBefore,
                )
            },
        ),
        fails(
            "owned_config/MC_owned_config_skip_unlearned_three",
            "NoLostAck",
            || {
                go_skip(
                    code_off(|r| r.skip_learns = false),
                    SKIP_LOWERED_THREE_S,
                    OwnedBefore,
                )
            },
        ),
        fails(
            "owned_config/MC_owned_config_skip_settled_unheard",
            "ExclusiveMode",
            || {
                go(
                    code_off(|r| (r.settle_hears, r.skip_learns) = (false, false)),
                    SKIP_PAIR_S,
                    Writer,
                )
            },
        ),
        fails(
            "owned_config/MC_owned_config_skip_met_unsettled",
            "ExclusiveMode",
            || {
                go_skip(
                    code_off(|r| (r.meet_settled, r.skip_learns) = (false, false)),
                    SKIP_PAIR_S,
                    Writer,
                )
            },
        ),
        // (a known limit, spec/README.md: every node that held the stream under the list between is
        // silent as A settles without it, so nothing A hears says there was a claim)
        fails(
            "owned_config/MC_owned_config_holders_silent",
            "ExclusiveMode",
            || go_silent(CODE, HOLDERS_SILENT_S, 0b00100),
        ),
        // (a plain batch sent, passed on, repaired and sent again, beside two rival claims)
        holds("owned_config/MC_owned_config_plain_replace", false, || {
            race(ALL, REPLACE_OLD)
        }),
        holds(
            "owned_config/MC_owned_config_plain_replace_new_view",
            false,
            || race(ALL, REPLACE_NEW),
        ),
        holds("owned_config/MC_owned_config_plain_raise", false, || {
            race(ALL, PLAIN_RAISE)
        }),
        holds("owned_config/MC_owned_config_plain_back", true, || {
            race_open(ALL, PLAIN_BACK, false)
        }),
        // (two lists in a row, the second as one node of the first has not settled)
        holds("owned_config/MC_owned_config_plain_twice", false, || {
            race_open(ALL, PLAIN_TWICE, false)
        }),
        holds(
            "owned_config/MC_owned_config_plain_twice_pair",
            false,
            || race_open(ALL, PLAIN_TWICE_PAIR, false),
        ),
        fails(
            "owned_config/MC_owned_config_plain_new_silent",
            "ExclusiveMode",
            || race_open(off(|r| r.new_unsaid = false), PLAIN_TWICE, false),
        ),
        holds("owned_config/MC_owned_config_plain_passed", false, || {
            race_open(ALL, PLAIN_PASSED, false)
        }),
        fails(
            "owned_config/MC_owned_config_plain_passed_silent",
            "ExclusiveMode",
            || race_open(off(|r| r.left_pulls = false), PLAIN_PASSED, false),
        ),
        fails(
            "owned_config/MC_owned_config_plain_gained_takes",
            "ExclusiveMode",
            || race(off(|r| r.gained_waits = false), REPLACE_OLD),
        ),
        fails(
            "owned_config/MC_owned_config_plain_asks_any",
            "ExclusiveMode",
            || race(off(|r| r.ask_by_list = false), REPLACE_OLD),
        ),
        fails(
            "owned_config/MC_owned_config_plain_unfenced",
            "ExclusiveMode",
            || race(off(|r| r.pull_fence = false), REPLACE_OLD),
        ),
        fails(
            "owned_config/MC_owned_config_plain_unjudged",
            "NeedlessFence",
            || race(off(|r| r.fence_judged = false), REPLACE_OLD),
        ),
        // (a known limit, spec/OWNED-CONFIG.md: the one node that holds the batch and promised no
        // claim leaves, and the nodes that stay all promised one that failed)
        fails(
            "owned_config/MC_owned_config_plain_shrink_shut",
            "StaysOpen",
            || race(ALL, PLAIN_SHRINK),
        ),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    fn model((lists, view, skippers, groups): Scenario, start: Start, r: Rules) -> OwnedConfig {
        OwnedConfig {
            r,
            lists,
            view,
            skippers,
            writer: start == Start::Writer,
            downs: 0,
            groups,
            start,
            goal: false,
            plain: Plain::default(),
        }
    }

    fn succ(m: &OwnedConfig, s: &State) -> Vec<State> {
        let mut out = vec![];
        m.next(s, &mut out);
        out
    }

    /// Why: with `configs` off, as in the code, no node keeps a configuration and no claim hears
    /// of one: a rule of the steps, not of the key the checker matches states by. Kept by
    /// `canonicalize` alone, it held only of a search that goes on from the canonical state:
    /// one that goes on from the state as made heard of configurations the code does not keep,
    /// and found no fault in four configs that must fail.
    #[test]
    fn a_step_keeps_no_configuration_the_code_does_not() {
        let m = model(SHRINK_SINGLE_S, Start::Claimed, CODE);
        let mut at = m.init();
        for _ in 0..4 {
            for s in &at {
                assert_eq!((s.chain, s.heard), ([0; N], [0; CLAIMS]), "{s:?}");
            }
            at = at.iter().flat_map(|s| succ(&m, s)).collect();
        }
    }

    /// Why: `forget_dead` clears only what nothing reads any more. A settle by the code's rule
    /// (`settle_hears`) counts the owner's logs it hears of after the last claim owns the stream
    /// too: with them cleared, one that must wait would go.
    #[test]
    fn a_settle_still_waits_for_the_owner_s_logs_in_the_canonical_form() {
        let mut m = model(SHRINK_HALF_S, Start::Claimed, CODE);
        m.downs = 0b1100;
        let mut s = State::default();
        (s.list, s.down, s.olog) = ([1; N], 0b1100, 0b0010);
        (s.since[0], s.owns, s.established) = (1, [true; 2], [true; 2]);
        let settles = |s: &State| succ(&m, s).iter().any(|t| t.since == [0; N]);
        assert!(
            !settles(&s),
            "half of the list before, itself without the log"
        );
        assert!(!settles(&m.canonicalize(s)));
    }

    /// Why: a node released went by the last list, so it counts among those that left first
    /// (`goal`'s check) though its list is cleared in the canonical form.
    #[test]
    fn a_released_node_counts_as_one_that_left_first() {
        let mut m = model(SHRINK_HALF_S, Start::Claimed, ALL);
        m.goal = true;
        let mut s = State::default();
        (s.list, s.released) = ([1, 1, 0, 1, 0], 0b1000);
        for s in [s, m.canonicalize(s)] {
            assert!(succ(&m, &s).iter().any(|t| t.left_first), "{s:?}");
        }
    }

    /// Why: a node is new to the stream by a list it went by since it settled, not by one it did
    /// not, and by any of them, the first or a later.
    #[test]
    fn a_node_is_new_by_a_list_it_went_by_since_it_settled() {
        let m = OwnedConfig {
            lists: &[0b00111, 0b00011, 0b00111],
            ..model((RAISE, [0, 1], 0, ABC_DE), Start::Claimed, ALL)
        };
        let since = |lists| {
            let mut s = State::default();
            s.since[2] = lists;
            m.gained(&s, 2)
        };
        assert_eq!(
            [0b001, 0b010, 0b101, 0b111].map(since),
            [false, true, false, true]
        );
    }

    /// Why: a node that releases the stream lets go its own batch, and no other's.
    #[test]
    fn a_release_drops_the_batch_of_its_node_alone() {
        let m = model((SHRINK, [0, 1], 0, ABC_DE), Start::Claimed, ALL);
        let mut s = State::default();
        (s.list, s.loose) = ([1; N], 0b11001);
        s.retired = [!0; N];
        let released = succ(&m, &s).into_iter().find(|t| t.released == 0b10000);
        assert_eq!(released.expect("E may release").loose, 0b01001);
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
            downs: 0,
            groups: ABC_DE,
            start: Start::Claimed,
            goal: false,
            plain: Plain::default(),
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
        assert_eq!((m.next_list(&s, 0), m.next_list(&s, 1)), (Some(2), Some(2)));
        assert_eq!(m.next_list(&s, 2), Some(1));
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
        for (sc, n) in [
            (RAISE_S, 9),
            (SHRINK_HALF_S, 16),
            (RAISE_BACK_S, 1),
            (SHRINK_S, 100),
        ] {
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
        // (the middle list of three as well)
        let m = model(SKIP_ONE_S, Start::Writer, ALL);
        let mut s = State::default();
        (s.list[2], s.since[2]) = (2, 0b10);
        let mut c: Vec<u8> = (succ(&m, &s).into_iter())
            .filter(|t| t.wev & 0b0100 != 0)
            .map(|t| t.wev)
            .collect();
        c.sort();
        assert_eq!(c, vec![0b0100, 0b0101, 0b0110, 0b1100]);
    }

    /// Why: adopting names the list left in `since`, the middle one too; settling waits for
    /// every node of them to go by a list as new, and takes what each of them holds.
    #[test]
    fn a_settle_waits_for_and_takes_every_node_of_the_lists_it_went_by() {
        let m = model(SKIP_ONE_S, Start::Claimed, ALL);
        let mut s = State::default();
        (s.list[2], s.since[2]) = (1, 0b01);
        let adopted = succ(&m, &s).into_iter().find(|t| t.list[2] == 2).unwrap();
        assert_eq!(adopted.since[2], 0b11);
        // (C went by ABC, ABCD and ABC, not settled; A, B and D go by the last list)
        let mut s = State::default();
        (s.list, s.since[2]) = ([2, 2, 2, 2, 0], 0b11);
        let settled = |s: &State| succ(&m, s).into_iter().find(|t| t.since[2] == 0);
        for (on, x) in [(0b01000, true), (0b00001, true), (0, false)] {
            s.x = on;
            let t = settled(&s).expect("settled");
            assert_eq!(t.x & 0b100 != 0, x, "x on {on:b}");
        }
        s.list[0] = 1;
        assert!(settled(&s).is_none(), "settled before A moved on");
        (s.list[0], s.list[3]) = (2, 1);
        assert!(
            settled(&s).is_none(),
            "settled before D, of the middle list, moved on"
        );
    }

    /// Why (`forget_refuses`, `meet_waits`): a settle does not wait for a node its list leaves
    /// out that is down, and records it; it waits for one its list names. While it is recorded a
    /// node with no owner's log promises nothing, raising no fence, and one with a log does; it
    /// is struck off once it is back and goes by the list, with what it holds taken.
    #[test]
    fn a_settle_forgets_a_node_down_and_promises_nothing_till_it_met_it() {
        let m = OwnedConfig {
            downs: 0b1100,
            ..model(SHRINK_ONE_NEW_S, Start::Writer, ALL)
        };
        let mut s = State::default();
        (s.list, s.since[0]) = ([1, 1, 1, 0, 0], 0b01);
        (s.down, s.wev) = (0b1000, 0b1000);
        let settle = |s: &State| succ(&m, s).into_iter().find(|t| t.since[0] == 0);
        let t = settle(&s).expect("settled without D");
        assert_eq!((t.forgot[0], t.wev), (0b1000, 0b1000));
        let mut c = s;
        c.down = 0b1100;
        assert!(settle(&c).is_none(), "settled without C, on its list");
        let promised = |s: &State| (succ(&m, s).into_iter()).find(|n| n.promised[0] & 1 != 0);
        assert!(promised(&t).is_none());
        assert!(!succ(&m, &t).iter().any(|n| n.fence[0] != 0));
        let mut logged = t;
        for (olog, promises) in [(0b0001, true), (0b0010, true), (0b1000, false)] {
            logged.olog = olog;
            assert_eq!(promised(&logged).is_some(), promises, "log on {olog:b}");
        }
        (logged.olog, logged.down) = (0b0010, 0b1010);
        assert!(promised(&logged).is_none(), "the log on B alone, down");
        let met = |s: &State| (succ(&m, s).into_iter()).find(|n| n.forgot[0] == 0);
        assert!(met(&t).is_none(), "met, down");
        let mut up = t;
        up.down = 0;
        assert!(met(&up).is_none(), "met, going by the old list");
        let mut on = up;
        on.list[3] = 1;
        assert_eq!(met(&on).expect("met").wev, 0b1001);
        // (one that released the stream holds nothing: met, whatever its list, and not pulled)
        up.released = 0b1000;
        assert_eq!(met(&up).expect("met, released").wev, 0b1000);
    }

    /// Why (`release_hands`): the code's node, left out and holding a plain batch, releases the
    /// stream only once every node of its list holds that batch too, each by its own list.
    #[test]
    fn a_node_left_out_hands_its_batch_to_every_node_of_its_list_first() {
        let m = model(SHRINK_ONE_S, Start::Writer, CODE);
        let mut s = State::default();
        (s.list, s.retired) = ([1; N], [!0; N]);
        for (wev, releases) in [
            (0, true),
            (0b0111, true),
            (0b1000, false),
            (0b1011, false),
            (0b1111, true),
        ] {
            s.wev = wev;
            assert_eq!(m.may_release(&s, 3), releases, "batch on {wev:b}");
        }
    }

    /// Why (`meet_settled`): a node forgotten is met by the code only once it holds the stream by
    /// the same list and has settled: its own list may leave it out.
    #[test]
    fn a_node_forgotten_is_met_once_it_is_on_the_list_and_settled() {
        let m = model(SHRINK_ONE_S, Start::Writer, CODE);
        let met = |d: usize, since: u8| {
            let mut s = State::default();
            (s.list, s.forgot[0], s.since[d]) = ([1; N], 1 << d, since);
            succ(&m, &s).iter().any(|t| t.forgot[0] == 0)
        };
        assert!(met(2, 0));
        assert!(!met(2, 0b01), "met before it settled");
        assert!(!met(3, 0), "met, left out of its own list");
    }

    /// Why (`settle_hears`): of a stream an owner wrote, a node hears half of every list it went
    /// by before it settles, itself counted only where it holds the log; of another, it need not.
    #[test]
    fn a_settle_of_an_owned_stream_hears_half_of_each_list() {
        let settles = |lists, since, down, olog| {
            let m = OwnedConfig {
                lists,
                ..model(SHRINK_ONE_S, Start::Claimed, CODE)
            };
            let mut s = State::default();
            (s.list, s.since[0]) = ([lists.len() as u8 - 1; N], since);
            (s.down, s.olog) = (down, olog);
            succ(&m, &s).iter().any(|t| t.since[0] == 0)
        };
        // (ABCD, then AB: C and D down)
        for (olog, does) in [(0, true), (0b0001, true), (0b0010, false), (0b0100, true)] {
            let got = settles(SHRINK_HALF, 0b01, 0b1100, olog);
            assert_eq!(got, does, "log on {olog:b}");
        }
        // (ABC, then A: it alone has the log)
        assert!(!settles(SHRINK_SINGLE, 0b01, 0b0110, 0b0001));
        assert!(settles(SHRINK_SINGLE, 0b01, 0b0100, 0b0001));
        // (A, ABCD, A: the middle one counts as well)
        let lists: &[u8] = &[0b0001, 0b1111, 0b0001];
        assert!(settles(lists, 0b01, 0b1110, 0b0001));
        assert!(!settles(lists, 0b11, 0b1110, 0b0001));
    }

    /// Why (`append_lists`): an append is acknowledged by a majority of each list a node that took
    /// it named, a later one too.
    #[test]
    fn an_append_needs_a_majority_of_each_list_named() {
        let m = model(RAISE_S, Start::Claimed, CODE);
        let mut s = m.init()[0];
        s.took_x = 0b00011;
        for (heard, acks) in [(0, true), (0b01, true), (0b10, false)] {
            s.x_heard = heard;
            let got = succ(&m, &s).iter().any(|t| t.x_acked);
            assert_eq!(got, acks, "lists {heard:b}");
        }
    }

    /// Why (`follow_dropped`): the settle takes what a node its list leaves out holds too.
    #[test]
    fn a_settle_follows_a_node_its_list_leaves_out() {
        for (follow, wev) in [(true, 0b1001), (false, 0b1000)] {
            let mut r = ALL;
            r.follow_dropped = follow;
            let m = model(SHRINK_ONE_NEW_S, Start::Writer, r);
            let mut s = State::default();
            (s.list, s.since[0], s.wev) = ([1, 1, 1, 1, 0], 0b01, 0b1000);
            let t = succ(&m, &s).into_iter().find(|t| t.since[0] == 0).unwrap();
            assert_eq!(t.wev, wev);
        }
    }

    /// Why: a node down takes no step and is asked nothing.
    #[test]
    fn a_node_down_does_nothing_till_it_is_back() {
        let m = OwnedConfig {
            downs: 0b1000,
            ..model(SHRINK_ONE_S, Start::Claimed, ALL)
        };
        let mut s = m.init()[0];
        s.down = 0b1000;
        let of = |t: &State| {
            (
                t.list[3],
                t.fence[3],
                t.chain[3],
                t.retired[3],
                t.took_x & 0b1000,
            )
        };
        let next = succ(&m, &s);
        assert!(next.iter().all(|t| of(t) == of(&s) && t.x & 0b1000 == 0));
        assert!(next.iter().any(|t| t.down == 0));
        // (nor does it take claim 1's log, or store an append it checked before it went down)
        let m = model(SHRINK_HALF_S, Start::Claimed, ALL);
        let mut s = State::default();
        (s.owns, s.established[0]) = ([true; 2], true);
        let established = |s: &State| succ(&m, s).iter().any(|t| t.established[1]);
        assert!(established(&s));
        s.down = 0b0001;
        assert!(!established(&s), "established on A, down");
        let m = model(
            RAISE_ONE_S,
            Start::Claimed,
            off(|r| r.append_before_seal_check = false),
        );
        let mut s = m.init()[0];
        (s.checked, s.down) = (0b0001, 0b0001);
        assert!(!succ(&m, &s).iter().any(|t| t.took_x & 1 != 0), "stored");
    }

    /// Why: what is cleared of a released node is its own: another node down stays down.
    #[test]
    fn a_released_node_s_state_is_cleared_and_no_other_s() {
        let m = model(SHRINK_HALF_S, Start::Claimed, ALL);
        let mut s = State::default();
        (s.released, s.down, s.asked) = (0b1000, 0b1100, 0b1100);
        assert_eq!(m.forget_dead(s).down, 0b0100);
        assert_eq!(m.forget_dead(s).asked, 0b0100);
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
        // (a node fenced at the claim's epoch will not promise it: it does not look either)
        let mut f = s;
        f.fence[0] = 2;
        assert!(!succ(&m, &f).iter().any(|t| t.peeked[1] & 1 != 0));
    }

    /// Why (the erratum, `tail_after_seal` off): the early look sees what the node holds at the
    /// look, and the promise hands over that, not what the node holds when it records: an X
    /// stored between the two is the acknowledged append a claim misses.
    #[test]
    fn with_the_tail_read_first_a_promise_hands_over_what_its_look_saw() {
        let m = model(
            RAISE_ONE_S,
            Start::Claimed,
            off(|r| r.tail_after_seal = false),
        );
        let mut s = m.init()[0];
        s.x = 0b0001;
        let looked = |n: u8| {
            succ(&m, &s)
                .into_iter()
                .find(|t| t.peeked[1] & !s.peeked[1] == n)
        };
        assert_eq!(looked(0b0001).unwrap().peek_x[1], 0b0001, "saw A's X");
        assert_eq!(looked(0b0010).unwrap().peek_x[1], 0, "B holds no X");
        let mut early = s;
        early.peeked[1] = 0b0001;
        let t = succ(&m, &early)
            .into_iter()
            .find(|t| t.promised[1] & 1 != 0)
            .unwrap();
        assert!(!t.logx[1], "handed over X its look did not see");
        let mut seen = early;
        seen.peek_x[1] = 0b0001;
        let t = succ(&m, &seen)
            .into_iter()
            .find(|t| t.promised[1] & 1 != 0)
            .unwrap();
        assert!(t.logx[1]);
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
        (s.owns[0], s.heard[0], s.adopted[0]) = (true, 0b11, 0b00001);
        (s.logx[0], s.x) = (true, 0b10000);
        let adopt = |s: &State, a: u8| succ(&m, s).into_iter().find(|t| t.adopted[0] == a);
        let t = adopt(&s, 0b00011).unwrap();
        assert_eq!((t.chain[1], t.x), (0b11, 0b10010));
        assert!(!t.established[0], "two of ABCDE");
        // (three of ABCDE, one of them of ABC: established by its own configuration's count)
        s.adopted[0] = 0b01001;
        assert!(adopt(&s, 0b11001).unwrap().established[0], "three of ABCDE");
        // claim 1's, one step: its log and chain on a majority of its configuration
        let m = model(SHRINK_HALF_S, Start::Claimed, ALL);
        let mut s = State::default();
        (s.owns, s.established[0], s.heard[1], s.olog) = ([true; 2], true, 0b001, 0b0100);
        s.retired[0] = 0b001;
        let t = succ(&m, &s).into_iter().find(|t| t.established[1]).unwrap();
        assert_eq!((t.adopted[1], t.olog), (0b0011, 0b0111));
        assert_eq!((t.chain[0], t.chain[1]), (0b100, 0b101));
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
        // (checked, it stores, keeping what it and the others hold, fenced since or not; one
        // fenced before its check checks nothing)
        let mut c = s;
        (c.checked, c.x, c.took_x, c.fence[0]) = (0b0001, 0b0011, 0b0010, 2);
        let stored = succ(&m, &c)
            .into_iter()
            .find(|t| t.took_x & 1 != 0)
            .unwrap();
        assert_eq!((stored.x, stored.took_x), (0b0011, 0b0011));
        let mut f = s;
        f.fence[1] = 2;
        assert!(
            !succ(&m, &f).iter().any(|t| t.checked & 0b0010 != 0),
            "checked, fenced"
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

    /// Why (rule `pull_copies`): a node that stays and settles without the copies holds X's
    /// batch and no log that names it, so its promise hands no X over; one new to the stream
    /// takes the log and the fence either way; and the owner's own adoption makes the batch
    /// count.
    #[test]
    fn a_node_that_stays_takes_the_log_only_with_pull_copies() {
        let settled = |pull: bool, lists, n: usize| {
            let r = Rules {
                pull_copies: pull,
                ..CODE
            };
            let m = model(lists, Start::Claimed, r);
            let mut s = State::default();
            (s.list, s.since) = ([1; N], [0b01; N]);
            (s.x, s.olog, s.fence[1]) = (0b10, 0b10, 1);
            assert_eq!(m.gained(&s, n), n > 2);
            let mut t = s;
            m.pull(&s, &mut t, n, 0b10);
            let has = |mask: u8| mask & 1 << n != 0;
            (has(t.x), has(t.loose), has(t.olog), t.fence[n])
        };
        assert_eq!(settled(true, SHRINK_S, 0), (true, false, true, 1));
        assert_eq!(settled(false, SHRINK_S, 0), (false, true, false, 0));
        assert_eq!(settled(false, RAISE_S, 3), (true, false, true, 1));
        // (a source with the batch alone gives the batch alone)
        let m = model(SHRINK_S, Start::Claimed, CODE);
        let mut s = State::default();
        (s.since, s.loose) = ([0b01; N], 0b10);
        let mut t = s;
        m.pull(&s, &mut t, 0, 0b10);
        assert_eq!((t.x, t.loose, t.olog), (0, 0b11, 0));
        // (what is on the log is not loose too)
        (s.x, s.loose) = (0b01, 0b11);
        assert_eq!(m.forget_dead(s).loose, 0b10);
    }

    /// `StaysOpen`'s state: every node of the last list settled and fenced, and each claim
    /// refused by a node of its view.
    #[test]
    fn a_stream_is_shut_once_each_claim_is_refused_in_its_view() {
        let m = model((SHRINK, [1, 1], 0, &[]), Start::Writer, ALL);
        // ABC settled under the last list and fenced by claim 0; A holds the plain batch
        let mut shut = m.init()[0];
        (shut.list, shut.since) = ([1; N], [0; N]);
        shut.fence = [1, 1, 1, 0, 0];
        (shut.olog, shut.wev) = (0, 0b00001);
        (shut.promised, shut.owns) = ([0; CLAIMS], [false; CLAIMS]);
        assert!(m.shut(&shut));
        let with = |change: &dyn Fn(&mut State)| {
            let mut s = shut;
            change(&mut s);
            m.shut(&s)
        };
        assert!(with(&|s| s.promised[0] = 0b00001), "B's fence refuses it");
        let promised = |s: &mut State| (s.wev, s.promised[1]) = (0b00010, 0b00010);
        assert!(!with(&promised), "B alone could refuse claim 1");
        assert!(!with(&|s| s.owns[1] = true), "claim 1 has it");
        assert!(!with(&|s| s.fence[2] = 0), "C takes a plain write");
        assert!(!with(&|s| s.since[2] = 1), "C has not settled");
        assert!(!with(&|s| s.list[2] = 0), "C goes by the list before");
        // (D's fence would refuse claim 0, but D is not of its view)
        let outside = |s: &mut State| (s.fence[3], s.promised[0]) = (1, ABC);
        assert!(!with(&outside), "ABC promised claim 0");
    }

    /// `NeedlessFence`: D settles with a fence that no claim explains, unless every node of a list
    /// it went by may have promised it.
    #[test]
    fn a_fence_taken_at_settle_needs_a_claim_that_could_own_the_stream() {
        const LISTS: &[u8] = &[ABC, AB, ABCD];
        let mut m = model((LISTS, [0, 0], 0, &[]), Start::Writer, ALL);
        m.plain.open = true;
        let mut s = m.init()[0];
        (s.list, s.since) = ([2; N], [0, 0, 0, 1, 0]);
        s.fence = [2, 2, 0, 0, 0];
        (s.olog, s.owns) = (0, [false; CLAIMS]);
        let settle = |s: &State| {
            let mut t = *s;
            (t.since[3], t.fence[3]) = (0, 2);
            m.check_step(s, &t)
        };
        let needless = Err("NeedlessFence");
        assert_eq!(settle(&s), needless, "C, of ABC, promised nothing");
        let with = |change: &dyn Fn(&mut State)| {
            let mut s = s;
            change(&mut s);
            settle(&s)
        };
        assert_eq!(with(&|s| s.fence[1] = 0), needless, "nor did B");
        assert_eq!(with(&|s| s.since[3] = 0b010), Ok(()), "AB did");
        assert_eq!(with(&|s| s.fence[2] = 2), Ok(()), "C did");
        assert_eq!(with(&|s| s.down = 0b00100), Ok(()), "C is down");
        assert_eq!(with(&|s| s.released = 0b00100), Ok(()), "C let it go");
        assert_eq!(with(&|s| s.owns[0] = true), Ok(()), "claim 0 has it");
        assert_eq!(
            with(&|s| s.olog = 0b00001),
            Ok(()),
            "A holds an owner's log"
        );
        assert_eq!(with(&|s| s.fence[3] = 2), Ok(()), "D had the fence");
    }

    /// The nodes that say nothing are those down and those that let the stream go.
    #[test]
    fn a_node_down_or_released_is_gone() {
        let m = model((SHRINK, [1, 1], 0, &[]), Start::Writer, ALL);
        let mut s = m.init()[0];
        (s.released, s.down) = (0b00110, 0b01100);
        assert_eq!(s.gone(), 0b01110);
    }

    /// The `pr` configs fast enough for a test built without optimisation (cargo-mutants'): the
    /// states each explores, or where it stops at the invariant it breaks.
    const FAST: [(&str, usize); 41] = [
        ("owned_config/MC_owned_config_code_skip_single", 64),
        ("owned_config/MC_owned_config_code_skip_writer", 3266),
        ("owned_config/MC_owned_config_code_skip_lowered", 608),
        ("owned_config/MC_owned_config_code_skip_lowered_three", 9232),
        ("owned_config/MC_owned_config_skip_unlearned", 924),
        ("owned_config/MC_owned_config_skip_unlearned_three", 13613),
        ("owned_config/MC_owned_config_skip_settled_unheard", 1580),
        ("owned_config/MC_owned_config_skip_met_unsettled", 7003),
        ("owned_config/MC_owned_config_plain_replace", 154117),
        (
            "owned_config/MC_owned_config_plain_replace_new_view",
            143401,
        ),
        ("owned_config/MC_owned_config_plain_raise", 432199),
        ("owned_config/MC_owned_config_plain_twice", 177547),
        ("owned_config/MC_owned_config_plain_twice_pair", 1559429),
        ("owned_config/MC_owned_config_plain_new_silent", 103765),
        ("owned_config/MC_owned_config_plain_passed", 1723823),
        ("owned_config/MC_owned_config_plain_passed_silent", 1302478),
        ("owned_config/MC_owned_config_plain_gained_takes", 67243),
        ("owned_config/MC_owned_config_plain_asks_any", 96904),
        ("owned_config/MC_owned_config_plain_unfenced", 80548),
        ("owned_config/MC_owned_config_plain_unjudged", 2146),
        ("owned_config/MC_owned_config_plain_shrink_shut", 455858),
        ("owned_config/MC_owned_config_down_forgotten", 12677),
        ("owned_config/MC_owned_config_down_met_early", 163898),
        ("owned_config/MC_owned_config_dropped_unfollowed", 6421),
        ("owned_config/MC_owned_config_grow", 48072),
        ("owned_config/MC_owned_config_three_raise", 61776),
        ("owned_config/MC_owned_config_three_writer_shrink", 31449),
        ("owned_config/MC_owned_config_writer", 5262),
        ("owned_config/MC_owned_config_settle_early", 5383),
        ("owned_config/MC_owned_config_single_ack", 511),
        ("owned_config/MC_owned_config_shrink_half_live", 208218),
        ("owned_config/MC_owned_config_chain_unpulled", 27359),
        ("owned_config/MC_owned_config_phase1_view", 36657),
        ("owned_config/MC_owned_config_no_pull", 6195),
        ("owned_config/MC_owned_config_lists_unnamed", 310),
        ("owned_config/MC_owned_config_release_unretired", 115129),
        ("owned_config/MC_owned_config_code_shrink_single", 5641),
        (
            "owned_config/MC_owned_config_code_shrink_five_writer",
            33545,
        ),
        ("owned_config/MC_owned_config_copies_unpulled_writer", 31383),
        ("owned_config/MC_owned_config_copies_unpulled_single", 5705),
        ("owned_config/MC_owned_config_holders_silent", 234),
    ];

    /// The other `pr` configs: a million states and up (CI's models job runs them, built with
    /// optimisation: `cargo test --release -p leader0-models -- --include-ignored`).
    const BIG: [(&str, usize); 18] = [
        ("owned_config/MC_owned_config_down_three", 1649170),
        ("owned_config/MC_owned_config_down_writer", 3624222),
        ("owned_config/MC_owned_config_writer_shrink", 574466),
        ("owned_config/MC_owned_config_raise_one", 1362106),
        ("owned_config/MC_owned_config_shrink_one", 1739148),
        ("owned_config/MC_owned_config_shrink_half", 1585942),
        (
            "owned_config/MC_owned_config_shrink_half_unclaimed",
            1586409,
        ),
        ("owned_config/MC_owned_config_writer_raise", 1340920),
        ("owned_config/MC_owned_config_raise_five", 5772457),
        ("owned_config/MC_owned_config_skip_one", 10722654),
        ("owned_config/MC_owned_config_shrink_half_stuck", 1320704),
        ("owned_config/MC_owned_config_unregistered", 2319410),
        ("owned_config/MC_owned_config_retire_early", 1052017),
        ("owned_config/MC_owned_config_seal_first", 655952),
        ("owned_config/MC_owned_config_tail_first", 1802284),
        ("owned_config/MC_owned_config_code_shrink_five", 589682),
        (
            "owned_config/MC_owned_config_code_shrink_five_writer_old",
            372055,
        ),
        ("owned_config/MC_owned_config_copies_unpulled", 623882),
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
