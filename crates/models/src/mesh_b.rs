//! `Placement`, `End`, and `Replace`.

use crate::checker::{Case, CheckResult, FairModel, Model, check_liveness, check_safety};

// ---------------------------------------------------------------------------
// Placement + End
// ---------------------------------------------------------------------------

const MAX_P_NODES: usize = 5;
const MAX_P_BATCHES: usize = 2;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
struct PlacementState {
    has: [u8; MAX_P_NODES],
    pend: [u8; MAX_P_NODES],
    conf: [u8; MAX_P_BATCHES],
    acked: u8,
    up: u8,
    lost: u8,
    latest: u8,
    ver: [u8; MAX_P_NODES],
    vouched: [u8; MAX_P_NODES],
    /// The version each node last settled under (`Node::since` holds the lists after it): it
    /// is new to the stream (`Node::gained`) if one of them did not place it.
    base: [u8; MAX_P_NODES],
    /// The nodes an operator's list dropped while they were down: settles wait no more for
    /// them (`Node::peers_go_by`).
    forgot: u8,
    /// The nodes that asked their peers' lists since they started (`Node::looked`).
    looked: u8,
    /// The nodes cut off from the others (a partition): up, and answering readers on their side,
    /// but heard by no other node.
    cut: u8,
    /// The nodes that heard their config's list agree since they started (`Node::agreed`,
    /// rule `config_agree`): once a majority of that list went by it, the node is no joiner,
    /// and answers by it with its list's nodes down as it did before an earlier change. A restart forgets.
    agreed: u8,
    /// With `in_flight`: each batch's append in flight, as `Placement::fan_of` packs it (its
    /// node, and the lists it went by as the append began); 0: none.
    fan: [u8; MAX_P_BATCHES],
    /// The nodes that looked at what they hold since they took their list (`Node::look` off),
    /// and those a stream they leave is still on, as they know (`Node::leaving`). This and the
    /// next only where nodes are retired (`Placement::retire`).
    seen: u8,
    leaving: u8,
    /// Without `forgets_at_once`: the nodes that gave the stream up and have not taken it off yet.
    gave: u8,
}

/// How an append in flight is acknowledged, with `copies` of its nodes by the lists it began by.
#[derive(Clone, Copy)]
struct InFlight {
    /// Rule `list_at_ack`: and by those its node goes by as it acknowledges
    /// (`Node::by_lists_now`). Off: a reader by a list taken since misses the batch.
    list_at_ack: bool,
}

/// The rules of a node's look at what it holds, before it says it settled.
#[derive(Clone, Copy)]
struct LookRules {
    /// `whole_look`: a node says it settled only once it holds nothing of the streams it leaves
    /// (`Node::hand_off`, whose look at what it holds is an error where that does not read). Off:
    /// a look that could not be read passes for one that found nothing.
    whole: bool,
    /// `puts_back`: a node asks whether the stream is its own once a peer's copy is stored
    /// (`Node::still_takes`), and hands off one of a stream it is leaving. Off: it asked as it
    /// admitted the copy, by the list before.
    puts_back: bool,
    /// `refuses_settled`: a peer's copy stored once the node settled without the stream is
    /// confirmed to no one (`Leaving::settled`).
    refuses_settled: bool,
    /// `forgets_at_once`: a stream leaves the node's list of those it leaves in the step that
    /// gives it up (`Node::hand_off_stream`), so a batch stored right after puts it back. Off: it
    /// is taken off in a later one.
    forgets_at_once: bool,
}

const LOOK: LookRules = LookRules {
    whole: true,
    puts_back: true,
    refuses_settled: true,
    forgets_at_once: true,
};

#[derive(Clone, Copy)]
struct PlacementInvs {
    type_ok: bool,
    acked_on_its_nodes: bool,
    confined: bool,
    acked_durable: bool,
    settled: bool,
    end: Option<(u8, bool)>, // (Known mask, AskItsNodes)
    /// The two batches are two variants of one identity (a writer's reuse): a node takes
    /// neither while it holds or reserves the other (`LocalNode::begin_local`'s Conflict), and
    /// vouches by identity (`Control::Lacks` asks by batch id). Checks `NoConflictingAcks`:
    /// both are never acknowledged while no disk is lost.
    no_conflicting_acks: bool,
    /// A reader across a move (`Consumer::poll`'s caught-up rule): it asks the stream's nodes
    /// by the list some up node goes by, and any `n - copies + 1` of them that say they hold
    /// nothing more hold every acknowledged batch (`EndCoversAckedMoved`), while no disk is lost.
    end_moved: bool,
    /// While a move is under way (every node up and on the newest list, none settled under it,
    /// none cut off), a batch not yet acknowledged can be: some node that takes it gets it onto every
    /// node that takes it and acknowledges (`AcksDuringMove`), with no wait for a settle.
    acks_moving: bool,
}

struct Placement {
    n_nodes: usize,
    n_batches: usize,
    placed: [u8; 3],
    max_version: u8,
    copies: u8,
    max_lost: u8,
    confine: bool,
    vouch: bool,
    own_list: bool,
    recompare: bool,
    quiesce: bool,
    /// Rule `gained_unheard`: a node new to the stream since it last settled counts toward no
    /// reader's end (its read answer with nothing past the cursor is an error,
    /// `Node::unsettled`), till it settles (`Node::record_handed_off`).
    gained_unheard: bool,
    /// Rule `own_end`: a read a node passes on (it does not hold the stream by its own list)
    /// says nothing more for no node: an answer with nothing past the cursor is an error
    /// (`Node::serve`'s pass-on). Off: the node it passed to answers for it, and two addresses'
    /// "nothing more" can be one node's (as `MC_end_passed_on`).
    own_end: bool,
    /// Rule `joint_ack`: a node acknowledges at `copies` of the stream's nodes by its list and
    /// by each list since it last settled (`Node::append_waiting`). Off: a write quorum by the
    /// new list misses a reader's quorum by the old one.
    joint_ack: bool,
    /// The accepting node's own copy is one of the copies (`Fanout::try_quorum`'s `mine`). Off:
    /// any `copies` of the stream's nodes acknowledge, by its list and by each since it settled.
    /// Whichever node goes by those lists acknowledges then, one that took the batch or not:
    /// more than any append does.
    own_copy: bool,
    /// An append is two steps: it begins by the lists its node goes by (`Node::append_waiting`:
    /// its targets and `Fanout::joint`), and is acknowledged later, whatever list the node took
    /// meanwhile. None: both at once.
    in_flight: Option<InFlight>,
    /// Rule `settle_waits`: a node settles only once every node goes by its list or a newer
    /// one (`Node::record_handed_off`). Off: a node that settled acknowledges by its list alone
    /// while a reader goes by the old one.
    settle_waits: bool,
    /// Rule `by_rank`, of `settle_waits`: lists are compared by their `rank` (`Said::as_new_as`),
    /// which is how the model numbers them. Off: by the version an operator gave them, and lists 1
    /// and 2 were given one (`MC_move_end_one_version`).
    by_rank: bool,
    /// Rule `joint_fanout`: a node takes a batch of a stream that is its own by any list since
    /// it last settled, not only by its newest (`replicate`'s Confine; the taking node sends to
    /// the stream's nodes by each of its lists since it settled, `Node::targets`). A leaving
    /// node then takes the batches of what it hands off, and `joint_ack`'s count by the old list
    /// is met with no wait for a settle (`AcksDuringMove`). What it takes after its vouches it
    /// does not give up for them: `recompare`. Off: by its newest list only, and an append to a
    /// stream whose old and new nodes share fewer than `copies` waits for the settle. The
    /// receiver sends nothing on (a replicate never fans out further). What bounds the fan-out:
    /// the lists since a node settled, whose stream's nodes together are at most the cluster's;
    /// and `place` gives no new list while two nodes have not settled, so with one node down a
    /// stream's lists since are its last two.
    joint_fanout: bool,
    /// The nodes that start with a config list naming them, joining (`members_of`'s version 0).
    joiners: u8,
    /// Rule `config_unsettled`: a config list a node never settled under places nothing
    /// (`Listed::version` 0 in `Node::gained`). Off: a joiner that adopts the new list has gone
    /// by a list naming it, and counts toward a reader's end holding nothing.
    config_unsettled: bool,
    /// Rule `forget_dropped`: only a node the newest list leaves out is forgotten (`place`
    /// records a node it drops that is down). Off: a node still on a list is forgotten, and a
    /// node settles while it goes by an older list.
    forget_dropped: bool,
    /// Rule `restart_looks`: a node that started answers no read till it asked its peers'
    /// lists (`Node::looked`). Off: a forgotten node back on its old list answers by it.
    restart_looks: bool,
    /// Partitions: a node cut off (`Cut`) is up and answers readers on its side, unheard by the
    /// others, who take it for down.
    cuts: bool,
    /// An operator's list may forget a node it drops (`Forget`); off, no node is forgotten.
    forgets: bool,
    /// Rule `config_agree`: a node on a config list (version 0) says nothing more of a read
    /// unless it agrees with that list's nodes it hears (`Node::config_agrees`, from its
    /// probes; `Node::unsettled`). A joiner's config list names other nodes than the old
    /// nodes' own: off, joiners answer a reader of their list holding nothing
    /// (`MC_move_join_unagreed`, the known limit of an earlier change).
    config_agree: bool,
    /// Of `config_agree`: no node of its list it hears goes by another list. Off: two joiners
    /// that are a majority of their list agree though the old node they hear does not
    /// (`MC_move_join_two_agreed`).
    config_disagree: bool,
    /// Of `config_agree`: a majority of its list, itself among them, goes by the very same list.
    config_majority: bool,
    /// Nodes that never crash in this config (a fault-model bound: `MC_move_join_two` keeps the
    /// old node its joiners name up; `MC_move_join_two_down`, the known limit, lets it go).
    steady: u8,
    /// `Retire(n)`: a node the newest list leaves out that says it settled under it is taken
    /// away by an operator, disk and all. Some: by which rules a node looks at what it holds
    /// before it says so.
    retire: Option<LookRules>,
    invs: PlacementInvs,
    sym_perms: Vec<[u8; MAX_P_NODES]>,
}

impl Placement {
    fn placed_at(&self, v: u8) -> u8 {
        self.placed[(v as usize).min(2)]
    }

    /// The list node `n` goes by at version `v`: a joiner's version 0 is its own config's,
    /// which names it, where the others' names the stream's nodes before the move.
    fn list_of(&self, n: usize, v: u8) -> u8 {
        if v == 0 && self.joiners & (1 << n) != 0 {
            self.placed[1]
        } else {
            self.placed_at(v)
        }
    }

    fn mine(&self, s: &PlacementState, n: usize) -> bool {
        (self.list_of(n, s.ver[n]) & (1 << n)) != 0
    }

    /// New to the stream since it last settled (`Node::gained`): a list it went by since did
    /// not place it; rule `config_unsettled`: its config's list (version 0) places nothing.
    fn fresh(&self, s: &PlacementState, n: usize) -> bool {
        self.mine(s, n)
            && (s.base[n]..s.ver[n])
                .any(|v| (v == 0 && self.config_unsettled) || self.list_of(n, v) & (1 << n) == 0)
    }

    /// `AcksDuringMove`: in a state of a move under way (every node up and none cut off, no
    /// disk lost, every node on the newest list and none settled under it: the window the
    /// settle takes, not the learning of the list), each batch not yet
    /// acknowledged can be: every node that takes it stores it, every node looks, and some node
    /// then acknowledges it, no settle in between.
    fn acks_while_moving(&self, s: &PlacementState) -> bool {
        let all = (1u8 << self.n_nodes) - 1;
        let moving = s.up & all == all
            && s.cut == 0
            && s.lost == 0
            && (0..self.n_nodes).all(|n| s.ver[n] == s.latest && s.base[n] < s.latest);
        if !moving {
            return true;
        }
        (0..self.n_batches).all(|b| {
            if s.acked & (1 << b) != 0 {
                return true;
            }
            let mut t = *s;
            t.looked = all;
            for m in 0..self.n_nodes {
                // (variants: one holding the other refuses it, as Reserve)
                let other = (t.has[m] | t.pend[m]) & !(1 << b);
                if self.accepts(&t, m) && (!self.invs.no_conflicting_acks || other == 0) {
                    t.conf[b] |= 1 << m; // (`acks` reads no `has`)
                }
            }
            (0..self.n_nodes).any(|n| self.acks(&t, n, b))
        })
    }

    /// Whether the fault-free steps from `s` settle every up node under the newest list.
    /// Rule `config_agree`: node `n` on its config list agrees with the nodes of that list it
    /// hears: none goes by another list (`config_disagree`), and a majority of them, itself
    /// among them, goes by the very same one (`config_majority`).
    fn agrees(&self, s: &PlacementState, n: usize) -> bool {
        let its = self.list_of(n, 0);
        let hears = |m: usize| Self::is_up(s, m) && (s.cut & (1 << m) == 0 || m == n);
        let heard = (0..self.n_nodes).filter(|&m| its & (1 << m) != 0 && hears(m));
        let (same, other): (Vec<usize>, Vec<usize>) =
            heard.partition(|&m| s.ver[m] == 0 && self.list_of(m, 0) == its);
        (!self.config_disagree || other.is_empty())
            && (!self.config_majority || 2 * same.len() > its.count_ones() as usize)
    }

    fn quiesces(&self, s: &PlacementState) -> bool {
        let mut s = *s;
        s.cut = 0;
        for _ in 0..4 * self.n_nodes + 4 {
            // restart every node not forgotten; what it reserved may be durable
            for n in 0..self.n_nodes {
                if !Self::is_up(&s, n) && s.forgot & (1 << n) == 0 {
                    s.up |= 1 << n;
                    s.looked &= !(1 << n);
                }
                s.has[n] |= s.pend[n];
                for b in 0..self.n_batches {
                    if s.pend[n] & (1 << b) != 0 {
                        s.conf[b] |= 1 << n;
                    }
                }
                s.pend[n] = 0;
            }
            // looks, learning the newest list and settling, one step at a time
            for _ in 0..4 * self.n_nodes {
                let mut next = Vec::new();
                self.next(&s, &mut next);
                let step = next.into_iter().find(|t| {
                    let looked = t.looked != s.looked && t.up == s.up;
                    let learned =
                        t.ver != s.ver && t.up == s.up && t.has == s.has && t.looked == s.looked;
                    let settled = t.base != s.base;
                    looked || learned || settled
                });
                match step {
                    Some(t) => s = t,
                    None => break,
                }
            }
            let all = (0..self.n_nodes)
                .filter(|&k| Self::is_up(&s, k))
                .fold(0, |m, k| m | s.has[k]);
            let holders: Vec<usize> = (0..self.n_nodes)
                .filter(|&n| Self::is_up(&s, n) && self.holds(&s, n))
                .collect();
            for n in holders {
                s.has[n] |= all;
                for b in 0..self.n_batches {
                    if all & (1 << b) != 0 {
                        s.conf[b] |= 1 << n;
                    }
                }
            }
        }
        (0..self.n_nodes)
            .filter(|&n| Self::is_up(&s, n))
            .all(|n| s.ver[n] == s.latest && s.base[n] == s.ver[n])
    }

    /// A joiner on its config's list: no other node's list names it, so no client's append
    /// or peer's batch reaches it.
    fn unreached(&self, s: &PlacementState, n: usize) -> bool {
        s.ver[n] == 0 && self.joiners & (1 << n) != 0
    }

    fn holds(&self, s: &PlacementState, n: usize) -> bool {
        (!self.confine || self.mine(s, n)) && !self.unreached(s, n)
    }

    /// Whether node `n` takes a batch of the stream: by its own list (`holds`), or, rule
    /// `joint_fanout`, by a list since it last settled (`replicate`'s Confine).
    fn accepts(&self, s: &PlacementState, n: usize) -> bool {
        self.holds(s, n)
            || self.joint_fanout
                && !self.unreached(s, n)
                && (s.base[n]..s.ver[n]).any(|v| self.list_of(n, v) & (1 << n) != 0)
    }

    /// Whether node `n` acknowledges batch `b` in `s` (`Node::append_waiting`): it holds the
    /// stream, looked, and `b` is on `copies` of the stream's nodes by its list and, rule
    /// `joint_ack`, by each list since it last settled.
    fn acks(&self, s: &PlacementState, n: usize, b: usize) -> bool {
        let relevant = if self.confine {
            s.conf[b] & self.placed_at(s.ver[n])
        } else {
            s.conf[b]
        };
        let joint = !self.joint_ack
            || (s.base[n]..s.ver[n])
                .all(|v| (s.conf[b] & self.placed_at(v)).count_ones() as u8 >= self.copies);
        let looked = !self.restart_looks || s.looked & (1 << n) != 0;
        self.holds(s, n)
            && (!self.own_copy || s.conf[b] & (1 << n) != 0)
            && relevant.count_ones() as u8 >= self.copies
            && joint
            && looked
    }

    /// An append of node `n` begun now: `n` and the lists it goes by.
    fn fan_of(s: &PlacementState, n: usize) -> u8 {
        1 + n as u8 * 9 + s.ver[n] * 3 + s.base[n]
    }

    /// Whether the append of `b` in flight is acknowledged now.
    fn acks_in_flight(&self, s: &PlacementState, b: usize, rule: InFlight) -> bool {
        let Some(f) = s.fan[b].checked_sub(1) else {
            return false;
        };
        let (n, ver, base) = ((f / 9) as usize, f / 3 % 3, f % 3);
        let on = |v: u8| (s.conf[b] & self.placed_at(v)).count_ones() as u8 >= self.copies;
        let by = |ver: u8, base: u8| on(ver) && (!self.joint_ack || (base..ver).all(on));
        Self::is_up(s, n)
            && s.conf[b] & (1 << n) != 0
            && by(ver, base)
            && (!rule.list_at_ack || by(s.ver[n], s.base[n]))
    }

    /// Node `n` stops: its appends in flight are answered to no one.
    fn fans_end(s: &mut PlacementState, n: usize) {
        for f in &mut s.fan {
            if *f != 0 && (*f - 1) / 9 == n as u8 {
                *f = 0;
            }
        }
    }

    fn is_up(s: &PlacementState, n: usize) -> bool {
        (s.up & (1 << n)) != 0
    }

    fn permute_mask(mask: u8, perm: &[u8; MAX_P_NODES], n_nodes: usize) -> u8 {
        let mut out = 0u8;
        for (i, &dst) in perm.iter().enumerate().take(n_nodes) {
            if (mask & (1 << i)) != 0 {
                out |= 1 << dst;
            }
        }
        out
    }

    fn permute_state(&self, s: &PlacementState, perm: &[u8; MAX_P_NODES]) -> PlacementState {
        let mut ns = PlacementState {
            has: [0; MAX_P_NODES],
            pend: [0; MAX_P_NODES],
            conf: [0; MAX_P_BATCHES],
            acked: s.acked,
            up: Self::permute_mask(s.up, perm, self.n_nodes),
            lost: s.lost,
            latest: s.latest,
            ver: [0; MAX_P_NODES],
            vouched: [0; MAX_P_NODES],
            base: [0; MAX_P_NODES],
            forgot: Self::permute_mask(s.forgot, perm, self.n_nodes),
            looked: Self::permute_mask(s.looked, perm, self.n_nodes),
            cut: Self::permute_mask(s.cut, perm, self.n_nodes),
            agreed: Self::permute_mask(s.agreed, perm, self.n_nodes),
            fan: s.fan, // (no config has both `in_flight` and alike nodes)
            seen: Self::permute_mask(s.seen, perm, self.n_nodes),
            leaving: Self::permute_mask(s.leaving, perm, self.n_nodes),
            gave: Self::permute_mask(s.gave, perm, self.n_nodes),
        };
        for (i, &dst_u8) in perm.iter().enumerate().take(self.n_nodes) {
            let dst = dst_u8 as usize;
            ns.has[dst] = s.has[i];
            ns.pend[dst] = s.pend[i];
            ns.ver[dst] = s.ver[i];
            ns.vouched[dst] = Self::permute_mask(s.vouched[i], perm, self.n_nodes);
            ns.base[dst] = s.base[i];
        }
        for b in 0..self.n_batches {
            ns.conf[b] = Self::permute_mask(s.conf[b], perm, self.n_nodes);
        }
        ns
    }

    /// Generate `Alike`: all permutations that preserve each node's membership in `(P0, P1, P2)`.
    fn alike_perms(n_nodes: usize, placed: [u8; 3]) -> Vec<[u8; MAX_P_NODES]> {
        let mut classes: Vec<Vec<u8>> = Vec::new();
        let mut used = 0u8;
        for i in 0..n_nodes {
            if (used & (1 << i)) != 0 {
                continue;
            }
            let sig = |x: usize| {
                (
                    (placed[0] >> x) & 1,
                    (placed[1] >> x) & 1,
                    (placed[2] >> x) & 1,
                )
            };
            let s_i = sig(i);
            let mut cls = Vec::new();
            for j in i..n_nodes {
                if sig(j) == s_i {
                    cls.push(j as u8);
                    used |= 1 << j;
                }
            }
            classes.push(cls);
        }

        let mut perms: Vec<[u8; MAX_P_NODES]> = vec![[0, 1, 2, 3, 4]];
        for cls in classes {
            let mut cls_perms = Vec::new();
            let mut arr = cls.clone();
            heap_perms(arr.len(), &mut arr, &mut cls_perms);
            let mut next_perms = Vec::with_capacity(perms.len() * cls_perms.len());
            for base in &perms {
                for cp in &cls_perms {
                    let mut p = *base;
                    for (&src, &dst) in cls.iter().zip(cp.iter()) {
                        p[src as usize] = dst;
                    }
                    next_perms.push(p);
                }
            }
            perms = next_perms;
        }
        perms
    }
}

fn heap_perms(k: usize, a: &mut [u8], out: &mut Vec<Vec<u8>>) {
    if k == 1 {
        out.push(a.to_vec());
        return;
    }
    heap_perms(k - 1, a, out);
    for i in 0..(k - 1) {
        if k.is_multiple_of(2) {
            a.swap(i, k - 1);
        } else {
            a.swap(0, k - 1);
        }
        heap_perms(k - 1, a, out);
    }
}

impl Placement {
    /// The steps of a node's look at what it holds, once a list, and of what it leaves.
    fn look_steps(&self, s: &PlacementState, rules: LookRules, out: &mut Vec<PlacementState>) {
        for n in (0..self.n_nodes).filter(|&n| Self::is_up(s, n)) {
            let n_bit = 1u8 << n;
            // LookOver(n): `Node::hand_off`'s look, once a list
            if !self.mine(s, n) && s.base[n] < s.ver[n] && s.seen & n_bit == 0 {
                let mut ns = *s;
                ns.seen |= n_bit;
                if rules.whole && s.has[n] != 0 {
                    ns.leaving |= n_bit;
                }
                out.push(ns);
            }
            // Forget(n): without `forgets_at_once`, once it gave the stream up
            if s.gave & n_bit != 0 {
                let mut ns = *s;
                ns.gave &= !n_bit;
                ns.leaving &= !n_bit;
                out.push(ns);
            }
        }
    }
}

impl Model for Placement {
    type State = PlacementState;

    fn init(&self) -> Vec<PlacementState> {
        vec![PlacementState {
            has: [0; MAX_P_NODES],
            pend: [0; MAX_P_NODES],
            conf: [0; MAX_P_BATCHES],
            acked: 0,
            up: (1u8 << self.n_nodes) - 1,
            lost: 0,
            latest: 0,
            ver: [0; MAX_P_NODES],
            vouched: [0; MAX_P_NODES],
            base: [0; MAX_P_NODES],
            forgot: 0,
            looked: (1u8 << self.n_nodes) - 1,
            cut: 0,
            // (the cluster's nodes ran before: they heard their list agree; a joiner has not)
            agreed: ((1u8 << self.n_nodes) - 1) & !self.joiners,
            fan: [0; MAX_P_BATCHES],
            seen: 0,
            leaving: 0,
            gave: 0,
        }]
    }

    fn canonicalize(&self, state: PlacementState) -> PlacementState {
        if self.sym_perms.is_empty() {
            return state;
        }
        let mut best = state;
        for perm in &self.sym_perms {
            let cand = self.permute_state(&state, perm);
            if cand < best {
                best = cand;
            }
        }
        best
    }

    fn next(&self, s: &PlacementState, out: &mut Vec<PlacementState>) {
        // Reserve, Durable, Again, Ack
        for n in 0..self.n_nodes {
            let up_n = Self::is_up(s, n);
            if !up_n {
                continue;
            }
            let accepts_n = self.accepts(s, n);
            let n_bit = 1u8 << n;
            // (variants: holding either refuses the other)
            let taken = if self.invs.no_conflicting_acks {
                s.has[n] | s.pend[n]
            } else {
                0
            };
            for b in 0..self.n_batches {
                let b_bit = 1u8 << b;
                // Reserve(n, b)
                if accepts_n && ((s.has[n] | s.pend[n]) & b_bit) == 0 && taken == 0 {
                    let mut ns = *s;
                    ns.pend[n] |= b_bit;
                    if self.retire.is_some_and(|r| !r.puts_back) && !self.mine(s, n) {
                        ns.leaving |= n_bit;
                    }
                    out.push(ns);
                }
                // Durable(n, b)
                if (s.pend[n] & b_bit) != 0 {
                    let mut ns = *s;
                    ns.pend[n] &= !b_bit;
                    ns.has[n] |= b_bit;
                    // (the node's own append counts itself: `list_at_ack` answers for it)
                    let own = s.fan[b] != 0 && (s.fan[b] - 1) / 9 == n as u8;
                    let copy = self.retire.filter(|_| !own && !self.mine(s, n));
                    let settled = s.base[n] == s.ver[n];
                    if copy.is_some_and(|r| r.puts_back) && !settled {
                        ns.leaving |= n_bit;
                    }
                    if !(settled && copy.is_some_and(|r| r.refuses_settled)) {
                        ns.conf[b] |= n_bit;
                    }
                    if self.recompare {
                        ns.vouched[n] = 0;
                    }
                    out.push(ns);
                }
                // Again(n, b)
                if accepts_n && (s.has[n] & b_bit) != 0 && (s.conf[b] & n_bit) == 0 {
                    let mut ns = *s;
                    ns.conf[b] |= n_bit;
                    out.push(ns);
                }
                // Begin(n, b): node `n` accepts the batch from a client, by its lists now
                if self.in_flight.is_some()
                    && s.fan[b] == 0
                    && s.acked & b_bit == 0
                    && self.holds(s, n)
                    && (s.has[n] | s.pend[n]) & b_bit != 0
                    && (!self.restart_looks || s.looked & n_bit != 0)
                {
                    let mut ns = *s;
                    ns.fan[b] = Self::fan_of(s, n);
                    out.push(ns);
                }
                // Ack(n, b): `acks`, rules `joint_ack` and `restart_looks`; `acks_in_flight`,
                // of the append's own node
                let acks = match self.in_flight {
                    None => self.acks(s, n, b),
                    Some(rule) => self.acks_in_flight(s, b, rule),
                };
                if (s.acked & b_bit) == 0 && acks {
                    let mut ns = *s;
                    ns.acked |= b_bit;
                    ns.fan[b] = 0;
                    out.push(ns);
                }
            }
        }

        if let Some(rules) = self.retire {
            self.look_steps(s, rules, out);
        }

        // Crash(n, kept), Restart(n), Lose(n), Release(n)
        for n in 0..self.n_nodes {
            let n_bit = 1u8 << n;
            if Self::is_up(s, n) {
                // Crash(n, kept) for every kept \subseteq pend[n] (not a steady node's)
                let mut kept = s.pend[n];
                if self.steady & n_bit == 0 {
                    loop {
                        let mut ns = *s;
                        ns.up &= !n_bit;
                        ns.has[n] |= kept;
                        ns.pend[n] = 0;
                        ns.vouched[n] = 0;
                        ns.agreed &= !n_bit;
                        Self::fans_end(&mut ns, n);
                        // (one that had not settled looks again: `look` starts as not handed off)
                        ns.seen &= !n_bit;
                        ns.leaving &= !n_bit;
                        ns.gave &= !n_bit;
                        if self.invs.end_moved && self.restart_looks {
                            ns.looked &= !n_bit;
                        }
                        out.push(ns);
                        if kept == 0 {
                            break;
                        }
                        kept = (kept - 1) & s.pend[n];
                    }
                }

                // Release(n)
                if !self.mine(s, n)
                    && s.has[n] != 0
                    && (self.retire.is_none() || s.leaving & n_bit != 0)
                    && (!self.vouch || (self.placed_at(s.ver[n]) & !s.vouched[n]) == 0)
                    && (!self.quiesce || s.pend[n] == 0)
                {
                    let mut ns = *s;
                    ns.has[n] = 0;
                    ns.pend[n] = 0;
                    match self.retire.is_some_and(|r| !r.forgets_at_once) {
                        true => ns.gave |= n_bit,
                        false => ns.leaving &= !n_bit,
                    }
                    for b in 0..self.n_batches {
                        if (s.pend[n] & (1 << b)) != 0 {
                            ns.conf[b] |= n_bit;
                        }
                    }
                    ns.vouched[n] = 0;
                    out.push(ns);
                }
            } else {
                // Restart(n)
                let mut ns = *s;
                ns.up |= n_bit;
                out.push(ns);
            }

            // Lose(n)
            if s.lost < self.max_lost {
                let mut ns = *s;
                ns.lost += 1;
                ns.has[n] = 0;
                ns.pend[n] = 0;
                ns.up |= n_bit;
                ns.ver[n] = 0;
                ns.vouched[n] = 0;
                Self::fans_end(&mut ns, n);
                out.push(ns);
            }
        }

        // Issue
        if s.latest < self.max_version {
            let mut ns = *s;
            ns.latest += 1;
            out.push(ns);
        }

        // Learn(n, w)
        if self.max_version > 0 {
            for n in 0..self.n_nodes {
                if !Self::is_up(s, n) {
                    continue;
                }
                for w in (s.ver[n] + 1)..=s.latest {
                    let mut ns = *s;
                    ns.ver[n] = w;
                    ns.vouched[n] = 0;
                    // (`agreed` is of version 0's list, the config's)
                    ns.agreed &= !(1 << n);
                    ns.seen &= !(1 << n);
                    // (the lists since it last settled: kept where a reader's end is checked)
                    if !self.invs.end_moved && self.retire.is_none() {
                        ns.base[n] = w;
                    }
                    out.push(ns);
                }
            }
        }

        // Settle(n): every node up or forgotten, and it holds what each up node holds (a repair
        // pass that followed every peer, then `Node::record_handed_off`); rule `settle_waits`:
        // every node goes by its list or a newer one, but a forgotten one that is down
        // (`Node::peers_go_by`: one that answers is asked as any)
        let gone = |m: usize| s.forgot & (1 << m) != 0;
        let heard = |m: usize| Self::is_up(s, m) && s.cut & (1 << m) == 0;
        let given = |list: u8| match self.by_rank {
            true => list,
            false => list.div_ceil(2),
        };
        if (0..self.n_nodes).all(|m| heard(m) || gone(m)) {
            let all = (0..self.n_nodes)
                .filter(|&k| heard(k))
                .fold(0, |m, k| m | s.has[k]);
            for n in (0..self.n_nodes).filter(|&n| {
                heard(n)
                    && s.base[n] < s.ver[n]
                    && (!self.mine(s, n) || s.has[n] & all == all)
                    && (self.retire.is_none()
                        || self.mine(s, n)
                        || s.seen & !s.leaving & !s.gave & (1 << n) != 0)
                    && (!self.settle_waits
                        || (0..self.n_nodes)
                            .all(|m| (gone(m) && !heard(m)) || given(s.ver[m]) >= given(s.ver[n])))
            }) {
                let mut ns = *s;
                ns.base[n] = s.ver[n];
                out.push(ns);
            }
        }

        // Retire(n): a node the newest list leaves out, settled under it, is taken away for good
        if self.retire.is_some() {
            for n in (0..self.n_nodes).filter(|&n| {
                let settled = s.ver[n] == s.latest && s.base[n] == s.latest;
                heard(n) && !gone(n) && settled && !self.mine(s, n)
            }) {
                let mut ns = *s;
                (ns.has[n], ns.pend[n], ns.vouched[n]) = (0, 0, 0);
                for gone in [&mut ns.seen, &mut ns.leaving, &mut ns.gave] {
                    *gone &= !(1 << n);
                }
                ns.up &= !(1 << n);
                ns.forgot |= 1 << n;
                out.push(ns);
            }
        }

        // Cut(n), Heal(n): a partition cuts a node off from the others, and heals
        if self.cuts {
            for n in (0..self.n_nodes).filter(|&n| Self::is_up(s, n)) {
                let mut ns = *s;
                ns.cut ^= 1 << n;
                out.push(ns);
            }
        }

        // Look(n): a node that started asks its peers' lists, and goes by the newest of the up
        // nodes' (`Node::repair_peer` adopts it)
        // (a majority of its own list up: it hears them, and every up node it knows of,
        // `Node::looked`; all of them it needs not: one node down would hold every restart up)
        for n in (0..self.n_nodes).filter(|&n| {
            let its = self.list_of(n, s.ver[n]);
            // (a node cut off hears none; it hears the others not cut off)
            let hears = |m: usize| Self::is_up(s, m) && s.cut & (1 << m) == 0;
            let heard = (0..self.n_nodes)
                .filter(|&m| its & (1 << m) != 0 && hears(m))
                .count();
            hears(n) && s.looked & (1 << n) == 0 && 2 * heard > its.count_ones() as usize
        }) {
            let mut ns = *s;
            let newest = (0..self.n_nodes)
                .filter(|&m| Self::is_up(s, m) && s.cut & (1 << m) == 0)
                .map(|m| s.ver[m])
                .max()
                .unwrap_or(0);
            ns.ver[n] = s.ver[n].max(newest);
            if ns.ver[n] != s.ver[n] {
                ns.vouched[n] = 0;
                ns.agreed &= !(1 << n);
            }
            ns.looked |= 1 << n;
            out.push(ns);
        }

        // Agree(n): a node on its config's list hears that list agree (`Node::config_agrees`,
        // which then records `agreed`)
        if self.config_agree {
            for n in 0..self.n_nodes {
                let n_bit = 1u8 << n;
                if Self::is_up(s, n) && s.ver[n] == 0 && s.agreed & n_bit == 0 && self.agrees(s, n)
                {
                    let mut ns = *s;
                    ns.agreed |= n_bit;
                    out.push(ns);
                }
            }
        }

        // Forget(m): an operator's list that drops a node down at the time records it gone
        // (`place`, the control plane's Replace); rule `forget_dropped`: only a node the newest
        // list leaves out
        if (self.invs.end_moved || self.retire.is_some() && self.cuts) && self.forgets {
            for m in (0..self.n_nodes).filter(|&m| !heard(m) && !gone(m)) {
                if self.forget_dropped && self.placed_at(s.latest) & (1 << m) != 0 {
                    continue;
                }
                let mut ns = *s;
                ns.forgot |= 1 << m;
                out.push(ns);
            }
        }

        // VouchFor(n, m)
        for n in 0..self.n_nodes {
            if !Self::is_up(s, n) || self.mine(s, n) || s.has[n] == 0 {
                continue;
            }
            let p_n = self.placed_at(s.ver[n]);
            for m in 0..self.n_nodes {
                if m == n
                    || (s.vouched[n] & (1 << m)) != 0
                    || !Self::is_up(s, m)
                    || (p_n & (1 << m)) == 0
                    || (self.own_list && !self.mine(s, m))
                    || (s.has[n] & !s.has[m]) != 0
                        && !(self.invs.no_conflicting_acks && s.has[m] != 0)
                {
                    continue;
                }
                let mut ns = *s;
                ns.vouched[n] |= 1 << m;
                out.push(ns);
            }
        }
    }

    fn check_inv(&self, s: &PlacementState, _has_next: bool) -> Result<(), &'static str> {
        if self.invs.type_ok {
            let valid = s.lost <= self.max_lost
                && s.latest <= self.max_version
                && s.ver[..self.n_nodes].iter().all(|&v| v <= self.max_version);
            if !valid {
                return Err("TypeOK");
            }
        }

        let min_copies = (self.copies as i16) - (s.lost as i16);

        if self.invs.acked_on_its_nodes {
            let p0 = self.placed[0];
            for b in 0..self.n_batches {
                if (s.acked & (1 << b)) == 0 {
                    continue;
                }
                let cnt = (0..self.n_nodes)
                    .filter(|&n| (p0 & (1 << n)) != 0 && (s.has[n] & (1 << b)) != 0)
                    .count() as i16;
                if cnt < min_copies {
                    return Err("AckedOnItsNodes");
                }
            }
        }

        if self.invs.confined {
            let p0 = self.placed[0];
            for n in 0..self.n_nodes {
                if (p0 & (1 << n)) == 0 && (s.has[n] | s.pend[n]) != 0 {
                    return Err("Confined");
                }
            }
        }

        if self.invs.acked_durable {
            for b in 0..self.n_batches {
                if (s.acked & (1 << b)) == 0 {
                    continue;
                }
                let cnt = (0..self.n_nodes)
                    .filter(|&n| (s.has[n] & (1 << b)) != 0)
                    .count() as i16;
                if cnt < min_copies {
                    return Err("AckedDurable");
                }
            }
        }

        if self.invs.settled {
            let p_lat = self.placed_at(s.latest);
            let all_settled = (0..self.n_nodes)
                .all(|n| s.ver[n] == s.latest && ((p_lat & (1 << n)) != 0 || s.has[n] == 0));
            if all_settled {
                for b in 0..self.n_batches {
                    if (s.acked & (1 << b)) == 0 {
                        continue;
                    }
                    let cnt = (0..self.n_nodes)
                        .filter(|&n| (p_lat & (1 << n)) != 0 && (s.has[n] & (1 << b)) != 0)
                        .count() as i16;
                    if cnt < min_copies {
                        return Err("Settled");
                    }
                }
            }
        }

        if self.invs.no_conflicting_acks && s.lost == 0 && s.acked == 0b11 {
            return Err("NoConflictingAcks");
        }

        // QuiesceSettles: once faults stop (every node not forgotten restarts, and only repair,
        // learning, looking and settling run), every up node settles under the newest list: a
        // reader is never held "behind" for good (the liveness the rules must keep, on the
        // assumption that every node is eventually up or forgotten: spec/README)
        if self.invs.acks_moving && !self.acks_while_moving(s) {
            return Err("AcksDuringMove");
        }

        if self.invs.end_moved && s.lost == 0 && !self.quiesces(s) {
            return Err("QuiesceSettles");
        }

        if self.invs.end_moved && s.lost == 0 {
            // what each node's "nothing more" covers, if it gives one: its own copy; passed on,
            // the worst of its list's nodes that answer for themselves
            let unheard = |m: usize| self.gained_unheard && self.fresh(s, m);
            let own = |m: usize| {
                Self::is_up(s, m) && s.looked & (1 << m) != 0 && self.mine(s, m) && !unheard(m)
            };
            let answer = |n: usize| -> Option<u8> {
                let unagreed = self.config_agree && s.ver[n] == 0 && s.agreed & (1 << n) == 0;
                if !Self::is_up(s, n) || s.looked & (1 << n) == 0 || unagreed {
                    None
                } else if self.mine(s, n) {
                    (!unheard(n)).then_some(s.has[n])
                } else if self.own_end {
                    None
                } else {
                    let to = self.placed_at(s.ver[n]);
                    let mut held = (0..self.n_nodes).filter(|&m| to & (1 << m) != 0 && own(m));
                    let first = held.next()?;
                    Some(held.fold(s.has[first], |c, m| c & s.has[m]))
                }
            };
            // (a reader goes by the list of an up node it asked, a joiner's config list included)
            for p in (0..self.n_nodes)
                .filter(|&n| Self::is_up(s, n))
                .map(|n| self.list_of(n, s.ver[n]))
            {
                let need = (p.count_ones() as u8).saturating_sub(self.copies) + 1;
                let heard = (0..self.n_nodes)
                    .filter(|&n| p & (1 << n) != 0 && answer(n).is_some())
                    .fold(0u8, |m, n| m | 1 << n);
                let mut sub = heard;
                loop {
                    if sub.count_ones() as u8 == need {
                        let covers = (0..self.n_nodes)
                            .filter(|&n| sub & (1 << n) != 0)
                            .fold(0u8, |c, n| c | answer(n).unwrap_or(0));
                        if s.acked & !covers != 0 {
                            return Err("EndCoversAckedMoved");
                        }
                    }
                    if sub == 0 {
                        break;
                    }
                    sub = (sub - 1) & heard;
                }
            }
        }

        if let Some((known, ask_its_nodes)) = self.invs.end
            && s.lost == 0
            && s.acked != 0
        {
            let p0 = self.placed[0];
            let asked = if ask_its_nodes { p0 } else { known };
            let need = asked.count_ones() as u8 - self.copies + 1;
            let mut sub = asked;
            loop {
                if sub.count_ones() as u8 == need {
                    let in_p0 = sub & p0;
                    let not_in_p0 = sub & !p0;
                    for b in 0..self.n_batches {
                        if (s.acked & (1 << b)) == 0 {
                            continue;
                        }
                        let b_bit = 1u8 << b;
                        let covered_direct = (0..self.n_nodes)
                            .any(|n| (in_p0 & (1 << n)) != 0 && (s.has[n] & b_bit) != 0);
                        if covered_direct {
                            continue;
                        }
                        if not_in_p0 == 0 {
                            return Err("EndCoversAcked");
                        }
                        let all_p0_have = (0..self.n_nodes)
                            .all(|p| (p0 & (1 << p)) == 0 || (s.has[p] & b_bit) != 0);
                        if !all_p0_have {
                            return Err("EndCoversAcked");
                        }
                    }
                }
                if sub == 0 {
                    break;
                }
                sub = (sub - 1) & asked;
            }
        }

        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Replace
// ---------------------------------------------------------------------------

const MAX_R_NODES: usize = 5;
const MAX_R_BATCHES: usize = 2;

const BAD_ONE_AT_A_TIME: u8 = 1 << 0;
const BAD_NO_RE_ADD: u8 = 1 << 1;
const BAD_VERSION_UP: u8 = 1 << 2;
const BAD_GIVEN_SETTLED: u8 = 1 << 3;

#[inline]
const fn pack_cur(ver: u8, list: u8) -> u8 {
    (ver << 5) | (list & 0x1f)
}

#[inline]
const fn ver_of(cur: u8) -> u8 {
    cur >> 5
}

#[inline]
const fn list_of(cur: u8) -> u8 {
    cur & 0x1f
}

#[inline]
const fn pack_want(cur: u8, x: u8) -> u16 {
    ((cur as u16) << 5) | (x as u16 & 0x1f)
}

#[inline]
const fn unpack_want(w: u16) -> (u8, u8, u8) {
    let cur = (w >> 5) as u8;
    let x = (w & 0x1f) as u8;
    (ver_of(cur), list_of(cur), x)
}

#[inline]
fn lowest(mut mask: u8, k: u8) -> u8 {
    let mut res = 0u8;
    for _ in 0..k {
        if mask == 0 {
            break;
        }
        let bit = mask & mask.wrapping_neg();
        res |= bit;
        mask &= !bit;
    }
    res
}

/// Compact representation of `Replace`.
///
/// `steps` is a pure history variable read only by `OneAtATime`, `NoReAdd`, and `VersionUp`,
/// so we track violations of those three universal predicates in the latch `bad_steps`, and of
/// `GivenSettled` in its fourth bit.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct ReplaceState {
    cur: [u8; MAX_R_NODES],
    pub_v2: u32,
    pub_v3: u32,
    want: [u16; MAX_R_NODES],
    has: [u8; MAX_R_BATCHES],
    placed: u8,
    acked: u8,
    up: u8,
    dead: u8,
    cut: u8,
    settled: u8,
    /// Rule `clears_first` off: the nodes whose settled flag is of the list before theirs.
    stale: u8,
    /// Rule `waits_anew` off: whom each node waited for alone under the list before its own.
    waited: [u8; MAX_R_NODES],
    faults: u8, // bits 0..2: died, bit 2: downs, bits 3..5: cuts
    bad_steps: u8,
}

impl ReplaceState {
    #[inline]
    fn died(&self) -> u8 {
        self.faults & 0x03
    }
    #[inline]
    fn downs(&self) -> u8 {
        (self.faults >> 2) & 0x01
    }
    #[inline]
    fn cuts(&self) -> u8 {
        (self.faults >> 3) & 0x03
    }
    #[inline]
    fn inc_died(&mut self) {
        self.faults += 1;
    }
    #[inline]
    fn inc_downs(&mut self) {
        self.faults += 1 << 2;
    }
    #[inline]
    fn inc_cuts(&mut self) {
        self.faults += 1 << 3;
    }
    #[inline]
    fn add_pub(&mut self, ver: u8, list: u8) {
        match ver {
            2 => self.pub_v2 |= 1u32 << list,
            3 => self.pub_v3 |= 1u32 << list,
            _ => unreachable!("Replace only publishes versions 2..=3"),
        }
    }
}

#[derive(Clone, Copy)]
struct ReplaceInvs {
    type_ok: bool,
    acked_kept: bool,
    floor_kept: bool,
    one_at_a_time: bool,
    no_re_add: bool,
    version_up: bool,
    given_settled: bool,
    settled_handed_off: bool,
}

struct Replace {
    n_nodes: usize,
    copies: u8,
    ack: u8,
    n_batches: usize,
    max_version: u8,
    max_die: u8,
    max_down: u8,
    max_cut: u8,
    floor: bool,
    one: bool,
    settle: bool,
    /// Rule `waits` (Settle, `replacement`'s `ready`): an unsettled node whose settle waits
    /// only for the node replaced counts as settled. Off, a node that dies before the others
    /// settled under its list holds them unsettled for good (`MC_replace_dies_unsettled`).
    waits: bool,
    /// Rule `clears_first` (Learn, `Node::adopt_list`): a node clears its settled flag before it
    /// takes a new list. Off, it takes the list and clears the flag in a step of its own
    /// (`MC_replace_clears_after`).
    clears_first: bool,
    /// Rule `looks` (Settled, `Node::record_handed_off`): a node settles under a list only once it
    /// looked at what it holds, and handed off what the list takes from it. Off, it settles with
    /// that in hand (`MC_replace_unlooked`).
    looks: bool,
    /// Rule `waits_anew` (Learn, `Node::adopt_list`, `Node::waited`): what a node's settle waits
    /// for is of the list it goes by. Off, a node that takes a list waits, till a pass of it
    /// (`Heard`), for whom it waited under the one before (`MC_replace_waits_kept`).
    waits_anew: bool,
    /// The operator may give the newest list again, as a list of a version of its own
    /// (`place --force`, with a node of it down).
    again: bool,
    /// Fault: a node may die before the others settled under its list (a node killed during
    /// a hand-off or a repair), not only once all is calm; still one at a time (none of the
    /// newest list down: two down at once is no single node to replace, rule `one`).
    die_any: bool,
    commit: bool,
    invs: ReplaceInvs,
}

impl Replace {
    #[inline]
    fn all_nodes(&self) -> u8 {
        (1u8 << self.n_nodes) - 1
    }

    #[inline]
    fn newest(&self, s: &ReplaceState) -> u8 {
        if s.pub_v3 != 0 {
            pack_cur(3, (31 - s.pub_v3.leading_zeros()) as u8)
        } else if s.pub_v2 != 0 {
            pack_cur(2, (31 - s.pub_v2.leading_zeros()) as u8)
        } else {
            pack_cur(1, self.all_nodes())
        }
    }

    #[inline]
    fn mine(&self, s: &ReplaceState, n: usize) -> bool {
        (lowest(list_of(s.cur[n]), self.copies) & (1 << n)) != 0
    }

    #[inline]
    fn node_has_any(&self, s: &ReplaceState, n: usize) -> bool {
        let bit = 1u8 << n;
        (0..self.n_batches).any(|b| (s.has[b] & bit) != 0)
    }

    #[inline]
    fn node_has_subset(&self, s: &ReplaceState, src: usize, dst: usize) -> bool {
        let sb = 1u8 << src;
        let db = 1u8 << dst;
        (0..self.n_batches).all(|b| (s.has[b] & sb) == 0 || (s.has[b] & db) != 0)
    }

    /// Node `n` goes by a list it did not: it has not settled under it.
    fn unsettle(&self, s: &mut ReplaceState, n: usize, before: &ReplaceState) {
        let n_bit = 1 << n;
        if !self.waits_anew && s.settled & n_bit == 0 {
            // (one node alone, as `one` replaces)
            let alone = (0..self.n_nodes).map(|x| 1 << x);
            let mut alone = alone.filter(|x| before.up & x == 0);
            if let Some(x) = alone.find(|&x| self.waits_only(before, n, x)) {
                s.waited[n] = x;
            }
        }
        match self.clears_first {
            true => s.settled &= !n_bit,
            false => s.stale |= s.settled & n_bit,
        }
    }

    /// Whether node `m` settles but for the nodes `x` (`Settled(m)` with `x` taken out of its
    /// list): every other node of its list is up, and it holds what they hold (its own
    /// streams) or what it holds is on each other of the stream's nodes (one it hands off).
    /// The code: the peers a node's settle waits for (`Node::waits`, the Placement answer's
    /// `waits`) are a subset of the node replaced.
    fn waits_only(&self, s: &ReplaceState, m: usize, x: u8) -> bool {
        let list = list_of(s.cur[m]) & !x;
        if (s.up & list) != list {
            return false;
        }
        if self.mine(s, m) {
            return (0..self.n_nodes)
                .all(|k| (list & (1 << k)) == 0 || self.node_has_subset(s, k, m));
        }
        let pl = lowest(list_of(s.cur[m]), self.copies) & !x;
        (0..self.n_nodes)
            .all(|k| (pl & (1 << k)) == 0 || (self.mine(s, k) && self.node_has_subset(s, m, k)))
    }

    fn is_calm(&self, s: &ReplaceState) -> bool {
        if s.cut != 0 {
            return false;
        }
        let newest = self.newest(s);
        let nl = list_of(newest);
        if (s.up & nl) != nl || (s.settled & nl) != nl {
            return false;
        }
        for m in 0..self.n_nodes {
            if (nl & (1 << m)) != 0 && s.cur[m] != newest {
                return false;
            }
            if (s.up & (1 << m)) != 0 && s.want[m] != 0 {
                return false;
            }
        }
        if s.acked != 0 {
            let pl = lowest(nl, self.copies);
            for b in 0..self.n_batches {
                if (s.acked & (1 << b)) != 0 && (s.has[b] & pl) != pl {
                    return false;
                }
            }
        }
        true
    }

    #[inline]
    fn record_step(bad: &mut u8, old: u8, new: u8) {
        let old_l = list_of(old);
        let new_l = list_of(new);
        if (old_l & !new_l).count_ones() > 1 {
            *bad |= BAD_ONE_AT_A_TIME;
        }
        if (new_l & !old_l) != 0 {
            *bad |= BAD_NO_RE_ADD;
        }
        if ver_of(new) <= ver_of(old) {
            *bad |= BAD_VERSION_UP;
        }
    }

    /// Shared transition generator with weak-fairness action labels.
    fn gen_next(&self, s: &ReplaceState, mut push_fair: impl FnMut(ReplaceState, u64)) {
        let all = self.all_nodes();
        let unreach = (!s.up & all) | s.cut;
        let calm = self.is_calm(s);

        // Again (not fair): the operator gives the newest list once more
        let newest = self.newest(s);
        if self.again && s.placed < self.max_version && ver_of(newest) == s.placed {
            let mut ns = *s;
            ns.placed += 1;
            ns.add_pub(ns.placed, list_of(newest));
            push_fair(ns, 0);
        }

        // Write(n, b) and Acknowledge(n, b) (not fair)
        for n in 0..self.n_nodes {
            let n_bit = 1u8 << n;
            if (s.up & n_bit) == 0 || !self.mine(s, n) {
                continue;
            }
            let pl = lowest(list_of(s.cur[n]), self.copies);
            for b in 0..self.n_batches {
                let b_bit = 1u8 << b;
                if (s.has[b] & n_bit) == 0 {
                    let mut ns = *s;
                    ns.has[b] |= n_bit;
                    push_fair(ns, 0);
                } else if (s.has[b] & pl).count_ones() as u8 >= self.ack {
                    let mut ns = *s;
                    ns.acked |= b_bit;
                    push_fair(ns, 0);
                }
            }
        }

        // Per-node actions
        for n in 0..self.n_nodes {
            let n_bit = 1u8 << n;
            let base = 1 + 7 * n;
            let bit_publish = 1u64 << base;
            let bit_learn = 1u64 << (base + 1);
            let bit_fetch = 1u64 << (base + 2);
            let bit_settled = 1u64 << (base + 3);
            let bit_release = 1u64 << (base + 4);
            let bit_uncut = 1u64 << (base + 5);
            let bit_return = 1u64 << (base + 6);

            let up_n = (s.up & n_bit) != 0;

            if up_n {
                let mine_n = self.mine(s, n);

                // Fetch(n, m, b)
                if mine_n {
                    for b in 0..self.n_batches {
                        if (s.has[b] & n_bit) == 0 && (s.has[b] & s.up) != 0 {
                            let mut ns = *s;
                            ns.has[b] |= n_bit;
                            push_fair(ns, bit_fetch);
                        }
                    }
                }

                // Release(n)
                if !mine_n && self.node_has_any(s, n) {
                    let pl = lowest(list_of(s.cur[n]), self.copies);
                    let ok = (0..self.n_nodes).all(|k| {
                        (pl & (1 << k)) == 0
                            || ((s.up & (1 << k)) != 0
                                && self.mine(s, k)
                                && self.node_has_subset(s, n, k))
                    });
                    if ok {
                        let mut ns = *s;
                        for b in 0..self.n_batches {
                            ns.has[b] &= !n_bit;
                        }
                        push_fair(ns, bit_release);
                    }
                }

                // Clear(n) (rule `clears_first` off)
                if s.stale & n_bit != 0 {
                    let mut ns = *s;
                    ns.stale &= !n_bit;
                    ns.settled &= !n_bit;
                    push_fair(ns, bit_settled);
                }

                // Heard(n) (rule `waits_anew` off): a pass under the list it goes by
                if s.waited[n] != 0 {
                    let mut ns = *s;
                    ns.waited[n] = 0;
                    push_fair(ns, bit_settled);
                }

                // Settled(n)
                if (s.settled & n_bit) == 0 {
                    let list = list_of(s.cur[n]);
                    if (s.up & list) == list {
                        let ok = if mine_n {
                            (0..self.n_nodes)
                                .all(|m| (list & (1 << m)) == 0 || self.node_has_subset(s, m, n))
                        } else {
                            !self.looks || !self.node_has_any(s, n)
                        };
                        if ok {
                            let mut ns = *s;
                            ns.settled |= n_bit;
                            ns.waited[n] = 0;
                            push_fair(ns, bit_settled);
                        }
                    }
                }

                // Learn(n, p) for p \in pub
                let cur_n = s.cur[n];
                for (ver, mut bits) in [(2u8, s.pub_v2), (3u8, s.pub_v3)] {
                    while bits != 0 {
                        let list = bits.trailing_zeros() as u8;
                        bits &= bits - 1;
                        let p = pack_cur(ver, list);
                        if p > cur_n {
                            let mut ns = *s;
                            ns.cur[n] = p;
                            self.unsettle(&mut ns, n, s);
                            if (list & n_bit) != 0 {
                                Self::record_step(&mut ns.bad_steps, cur_n, p);
                            }
                            push_fair(ns, bit_learn);
                        }
                    }
                }

                // Look(n, X)
                let l_list = list_of(cur_n);
                if (s.cut & n_bit) == 0 && (l_list & n_bit) != 0 {
                    let cand = l_list & !n_bit & unreach;
                    let mut x = cand;
                    while x != 0 {
                        let rem = l_list & !x;
                        let one_ok = !self.one || x.count_ones() == 1;
                        let floor_ok = !self.floor || rem.count_ones() as u8 >= self.copies;
                        let settle_ok = !self.settle
                            || ((rem & unreach) == 0
                                && (0..self.n_nodes).all(|m| {
                                    (rem & (1 << m)) == 0
                                        || (s.cur[m] == cur_n
                                            && ((s.settled & (1 << m)) != 0
                                                || (self.waits
                                                    && (self.waits_only(s, m, x)
                                                        || s.waited[m] == x))))
                                }));
                        if one_ok && floor_ok && settle_ok {
                            let mut ns = *s;
                            ns.want[n] = pack_want(cur_n, x);
                            let unsettled = |m: usize| {
                                rem & (s.stale | !s.settled) & (1 << m) != 0
                                    && !self.waits_only(s, m, x)
                            };
                            if self.settle && (0..self.n_nodes).any(unsettled) {
                                ns.bad_steps |= BAD_GIVEN_SETTLED;
                            }
                            push_fair(ns, 1u64);
                        }
                        x = (x - 1) & cand;
                    }
                }

                // Publish(n)
                if s.want[n] != 0 {
                    let (v, wl, wx) = unpack_want(s.want[n]);
                    let ok = !self.commit || v >= s.placed;
                    if !ok || v < self.max_version {
                        let mut ns = *s;
                        ns.want[n] = 0;
                        if ok {
                            let new_v = v + 1;
                            let new_l = wl & !wx;
                            let p = pack_cur(new_v, new_l);
                            ns.placed = ns.placed.max(new_v);
                            ns.add_pub(new_v, new_l);
                            if p > s.cur[n] && (wl & n_bit) != 0 {
                                ns.cur[n] = p;
                                self.unsettle(&mut ns, n, s);
                                Self::record_step(&mut ns.bad_steps, s.cur[n], p);
                            }
                        }
                        push_fair(ns, bit_publish);
                    }
                }

                // Die(n) (not fair)
                if (calm || (self.die_any && list_of(self.newest(s)) & !s.up == 0))
                    && s.died() < self.max_die
                {
                    let mut ns = *s;
                    ns.up &= !n_bit;
                    ns.dead |= n_bit;
                    for b in 0..self.n_batches {
                        ns.has[b] &= !n_bit;
                    }
                    ns.inc_died();
                    push_fair(ns, 0);
                }

                // Down(n) (not fair)
                if calm && s.downs() < self.max_down {
                    let mut ns = *s;
                    ns.up &= !n_bit;
                    ns.inc_downs();
                    push_fair(ns, 0);
                }

                // Cut(n) (not fair)
                if (s.cut & n_bit) == 0 && s.cuts() < self.max_cut {
                    let mut ns = *s;
                    ns.cut |= n_bit;
                    ns.inc_cuts();
                    push_fair(ns, 0);
                }
            } else if (s.dead & n_bit) == 0 {
                // Return(n)
                let mut ns = *s;
                ns.up |= n_bit;
                push_fair(ns, bit_return);
            }

            // Uncut(n)
            if (s.cut & n_bit) != 0 {
                let mut ns = *s;
                ns.cut &= !n_bit;
                push_fair(ns, bit_uncut);
            }
        }
    }
}

impl Model for Replace {
    type State = ReplaceState;

    fn init(&self) -> Vec<ReplaceState> {
        let all = self.all_nodes();
        let mut cur = [0u8; MAX_R_NODES];
        for c in cur.iter_mut().take(self.n_nodes) {
            *c = pack_cur(1, all);
        }
        vec![ReplaceState {
            cur,
            pub_v2: 0,
            pub_v3: 0,
            want: [0; MAX_R_NODES],
            has: [0; MAX_R_BATCHES],
            placed: 0,
            acked: 0,
            up: all,
            dead: 0,
            cut: 0,
            settled: all,
            stale: 0,
            waited: [0; MAX_R_NODES],
            faults: 0,
            bad_steps: 0,
        }]
    }

    fn next(&self, s: &ReplaceState, out: &mut Vec<ReplaceState>) {
        self.gen_next(s, |ns, _| out.push(ns));
    }

    fn check_inv(&self, s: &ReplaceState, _has_next: bool) -> Result<(), &'static str> {
        if self.invs.type_ok && s.placed > self.max_version {
            return Err("TypeOK");
        }
        if self.invs.acked_kept {
            let alive = self.all_nodes() & !s.dead;
            for b in 0..self.n_batches {
                if (s.acked & (1 << b)) != 0 && (s.has[b] & alive) == 0 {
                    return Err("AckedKept");
                }
            }
        }
        if self.invs.floor_kept {
            if self.all_nodes().count_ones() < u32::from(self.copies) {
                return Err("FloorKept");
            }
            for mut bits in [s.pub_v2, s.pub_v3] {
                while bits != 0 {
                    let list = bits.trailing_zeros() as u8;
                    bits &= bits - 1;
                    if list.count_ones() < u32::from(self.copies) {
                        return Err("FloorKept");
                    }
                }
            }
        }
        if self.invs.one_at_a_time && (s.bad_steps & BAD_ONE_AT_A_TIME) != 0 {
            return Err("OneAtATime");
        }
        if self.invs.no_re_add && (s.bad_steps & BAD_NO_RE_ADD) != 0 {
            return Err("NoReAdd");
        }
        if self.invs.version_up && (s.bad_steps & BAD_VERSION_UP) != 0 {
            return Err("VersionUp");
        }
        if self.invs.given_settled && (s.bad_steps & BAD_GIVEN_SETTLED) != 0 {
            return Err("GivenSettled");
        }
        // (a node that settled holds nothing its list takes from it)
        if self.invs.settled_handed_off
            && (0..self.n_nodes).any(|n| {
                s.settled & s.up & (1 << n) != 0 && !self.mine(s, n) && self.node_has_any(s, n)
            })
        {
            return Err("SettledHandedOff");
        }
        Ok(())
    }
}

impl FairModel for Replace {
    fn property_name(&self) -> &'static str {
        "Heals"
    }

    fn num_fair_actions(&self) -> usize {
        1 + 7 * self.n_nodes
    }

    fn next_fair(&self, s: &ReplaceState, out: &mut Vec<(ReplaceState, u64)>) {
        self.gen_next(s, |ns, mask| out.push((ns, mask)));
    }

    fn goal(&self, s: &ReplaceState) -> bool {
        self.is_calm(s)
    }
}

// ---------------------------------------------------------------------------
// Config helpers & Case registration
// ---------------------------------------------------------------------------

const AB: u8 = 0b00011;
const CD: u8 = 0b01100;
const ABC: u8 = 0b00111;
const BCD: u8 = 0b01110;
const CDE: u8 = 0b11100;
const ADE: u8 = 0b11001;

const NO_P_INVS: PlacementInvs = PlacementInvs {
    type_ok: false,
    acked_on_its_nodes: false,
    confined: false,
    acked_durable: false,
    settled: false,
    end: None,
    end_moved: false,
    no_conflicting_acks: false,
    acks_moving: false,
};

const ALL_R_INVS: ReplaceInvs = ReplaceInvs {
    type_ok: true,
    acked_kept: true,
    floor_kept: true,
    one_at_a_time: true,
    no_re_add: true,
    version_up: true,
    given_settled: true,
    settled_handed_off: true,
};

const NO_R_INVS: ReplaceInvs = ReplaceInvs {
    type_ok: false,
    acked_kept: false,
    floor_kept: false,
    one_at_a_time: false,
    no_re_add: false,
    version_up: false,
    given_settled: false,
    settled_handed_off: false,
};

/// `MC_move_fanout` (rule `joint_fanout`): {a, b} becomes {c, d}, copies 2, crashes, no node
/// forgotten; with `n_batches` batches.
fn move_fanout(n_batches: usize) -> Placement {
    Placement {
        n_nodes: 4,
        n_batches,
        placed: [AB, CD, CD],
        max_version: 1,
        copies: 2,
        max_lost: 0,
        confine: true,
        vouch: true,
        own_list: true,
        recompare: true,
        quiesce: true,
        gained_unheard: true,
        own_end: true,
        joint_ack: true,
        own_copy: true,
        in_flight: None,
        joint_fanout: true,
        settle_waits: true,
        by_rank: true,
        joiners: 0,
        config_unsettled: true,
        forget_dropped: true,
        restart_looks: true,
        cuts: false,
        forgets: false,
        config_agree: true,
        config_disagree: true,
        config_majority: true,
        steady: 0,
        retire: None,
        invs: PlacementInvs {
            end_moved: true,
            acked_durable: true,
            settled: true,
            acks_moving: true,
            ..NO_P_INVS
        },
        sym_perms: Placement::alike_perms(4, [AB, CD, CD]),
    }
}

/// {a, b, c} becomes {b, c, d}, the reader's end checked (`MC_move_end`), the ack at any
/// copies.
fn any_move() -> Placement {
    Placement {
        placed: [ABC, BCD, BCD],
        joint_fanout: false,
        forgets: true,
        own_copy: false,
        invs: PlacementInvs {
            type_ok: true,
            acks_moving: false,
            ..move_fanout(1).invs
        },
        sym_perms: Vec::new(),
        ..move_fanout(1)
    }
}

/// `any_move`, the reader's end not checked.
fn any_move_held(n_batches: usize) -> Placement {
    Placement {
        n_batches,
        invs: PlacementInvs {
            type_ok: true,
            acked_durable: true,
            settled: true,
            ..NO_P_INVS
        },
        ..any_move()
    }
}

/// {a, b, c} becomes {b, c, d}, the reader's end checked, an append begun and acknowledged apart.
fn in_flight_move(list_at_ack: bool, forgets: bool) -> Placement {
    Placement {
        placed: [ABC, BCD, BCD],
        joint_fanout: false,
        forgets,
        in_flight: Some(InFlight { list_at_ack }),
        invs: PlacementInvs {
            type_ok: true,
            end_moved: true,
            ..NO_P_INVS
        },
        sym_perms: Vec::new(),
        ..move_fanout(1)
    }
}

fn run_placement(m: Placement) -> CheckResult {
    check_safety(&m)
}

fn run_replace(m: Replace) -> CheckResult {
    check_safety(&m)
}

fn run_replace_fair(m: Replace) -> CheckResult {
    check_liveness(&m)
}

pub fn cases() -> Vec<Case> {
    let mut out = placement_cases();
    out.extend(any_copies_cases());
    out
}

/// The ack at any `copies` of the stream's nodes, the accepting node's own copy one of them or
/// not, while the list of nodes changes (`own_copy` off; crates/models/src/early_ack.rs has the rest).
fn any_copies_cases() -> Vec<Case> {
    let case = |name, expect, nightly, run| Case {
        name,
        spec: "Placement",
        source_file: file!(),
        expect,
        nightly,
        run,
    };
    vec![
        case("mesh/MC_any_move", None, false, || {
            run_placement(any_move_held(2))
        }),
        case("mesh/MC_any_move_lostdisk", None, false, || {
            run_placement(Placement {
                max_lost: 1,
                invs: PlacementInvs {
                    settled: false,
                    ..any_move_held(1).invs
                },
                ..any_move_held(1)
            })
        }),
        case("mesh/MC_any_move_end", None, false, || {
            run_placement(any_move())
        }),
        case("mesh/MC_any_move_fanout", None, false, || {
            run_placement(Placement {
                own_copy: false,
                ..move_fanout(1)
            })
        }),
        // two copies by the newest list alone: a reader by the list before misses the batch
        case(
            "mesh/MC_any_move_single_ack",
            Some("EndCoversAckedMoved"),
            false,
            || {
                run_placement(Placement {
                    joint_ack: false,
                    ..any_move()
                })
            },
        ),
    ]
}

fn placement_cases() -> Vec<Case> {
    vec![
        // ---- Placement ----
        Case {
            name: "mesh/MC_placement",
            spec: "Placement",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                run_placement(Placement {
                    n_nodes: 5,
                    n_batches: 2,
                    placed: [ABC, ABC, ABC],
                    max_version: 0,
                    copies: 2,
                    max_lost: 1,
                    confine: true,
                    vouch: true,
                    own_list: true,
                    recompare: true,
                    quiesce: true,
                    gained_unheard: true,
                    own_end: true,
                    joint_ack: true,
                    own_copy: true,
                    in_flight: None,
                    joint_fanout: false,
                    settle_waits: true,
                    by_rank: true,
                    joiners: 0,
                    config_unsettled: true,
                    forget_dropped: true,
                    restart_looks: true,
                    cuts: false,
                    forgets: true,
                    config_agree: true,
                    config_disagree: true,
                    config_majority: true,
                    steady: 0,
                    retire: None,
                    invs: PlacementInvs {
                        type_ok: true,
                        acked_on_its_nodes: true,
                        confined: true,
                        ..NO_P_INVS
                    },
                    sym_perms: Vec::new(),
                })
            },
        },
        Case {
            name: "mesh/MC_placement_anywhere",
            spec: "Placement",
            source_file: file!(),
            expect: Some("AckedOnItsNodes"),
            nightly: false,
            run: || {
                run_placement(Placement {
                    n_nodes: 5,
                    n_batches: 1,
                    placed: [ABC, ABC, ABC],
                    max_version: 0,
                    copies: 2,
                    max_lost: 0,
                    confine: false,
                    vouch: true,
                    own_list: true,
                    recompare: true,
                    quiesce: true,
                    gained_unheard: true,
                    own_end: true,
                    joint_ack: true,
                    own_copy: true,
                    in_flight: None,
                    joint_fanout: false,
                    settle_waits: true,
                    by_rank: true,
                    joiners: 0,
                    config_unsettled: true,
                    forget_dropped: true,
                    restart_looks: true,
                    cuts: false,
                    forgets: true,
                    config_agree: true,
                    config_disagree: true,
                    config_majority: true,
                    steady: 0,
                    retire: None,
                    invs: PlacementInvs {
                        acked_on_its_nodes: true,
                        ..NO_P_INVS
                    },
                    sym_perms: Vec::new(),
                })
            },
        },
        Case {
            name: "mesh/MC_move",
            spec: "Placement",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                run_placement(Placement {
                    n_nodes: 4,
                    n_batches: 2,
                    placed: [ABC, BCD, BCD],
                    max_version: 1,
                    copies: 2,
                    max_lost: 0,
                    confine: true,
                    vouch: true,
                    own_list: true,
                    recompare: true,
                    quiesce: true,
                    gained_unheard: true,
                    own_end: true,
                    joint_ack: true,
                    own_copy: true,
                    in_flight: None,
                    joint_fanout: false,
                    settle_waits: true,
                    by_rank: true,
                    joiners: 0,
                    config_unsettled: true,
                    forget_dropped: true,
                    restart_looks: true,
                    cuts: false,
                    forgets: true,
                    config_agree: true,
                    config_disagree: true,
                    config_majority: true,
                    steady: 0,
                    retire: None,
                    invs: PlacementInvs {
                        type_ok: true,
                        acked_durable: true,
                        settled: true,
                        ..NO_P_INVS
                    },
                    sym_perms: Vec::new(),
                })
            },
        },
        Case {
            name: "mesh/MC_move_all",
            spec: "Placement",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                run_placement(Placement {
                    n_nodes: 4,
                    n_batches: 2,
                    placed: [AB, CD, CD],
                    max_version: 1,
                    copies: 2,
                    max_lost: 0,
                    confine: true,
                    vouch: true,
                    own_list: true,
                    recompare: true,
                    quiesce: true,
                    gained_unheard: true,
                    own_end: true,
                    joint_ack: true,
                    own_copy: true,
                    in_flight: None,
                    joint_fanout: false,
                    settle_waits: true,
                    by_rank: true,
                    joiners: 0,
                    config_unsettled: true,
                    forget_dropped: true,
                    restart_looks: true,
                    cuts: false,
                    forgets: true,
                    config_agree: true,
                    config_disagree: true,
                    config_majority: true,
                    steady: 0,
                    retire: None,
                    invs: PlacementInvs {
                        acked_durable: true,
                        settled: true,
                        ..NO_P_INVS
                    },
                    sym_perms: Vec::new(),
                })
            },
        },
        Case {
            name: "mesh/MC_move_back",
            spec: "Placement",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                run_placement(Placement {
                    n_nodes: 4,
                    n_batches: 1,
                    placed: [AB, CD, AB],
                    max_version: 2,
                    copies: 2,
                    max_lost: 0,
                    confine: true,
                    vouch: true,
                    own_list: true,
                    recompare: true,
                    quiesce: true,
                    gained_unheard: true,
                    own_end: true,
                    joint_ack: true,
                    own_copy: true,
                    in_flight: None,
                    joint_fanout: false,
                    settle_waits: true,
                    by_rank: true,
                    joiners: 0,
                    config_unsettled: true,
                    forget_dropped: true,
                    restart_looks: true,
                    cuts: false,
                    forgets: true,
                    config_agree: true,
                    config_disagree: true,
                    config_majority: true,
                    steady: 0,
                    retire: None,
                    invs: PlacementInvs {
                        acked_durable: true,
                        settled: true,
                        ..NO_P_INVS
                    },
                    sym_perms: Vec::new(),
                })
            },
        },
        Case {
            name: "mesh/MC_move_lostdisk",
            spec: "Placement",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                run_placement(Placement {
                    n_nodes: 4,
                    n_batches: 1,
                    placed: [ABC, BCD, BCD],
                    max_version: 1,
                    copies: 2,
                    max_lost: 1,
                    confine: true,
                    vouch: true,
                    own_list: true,
                    recompare: true,
                    quiesce: true,
                    gained_unheard: true,
                    own_end: true,
                    joint_ack: true,
                    own_copy: true,
                    in_flight: None,
                    joint_fanout: false,
                    settle_waits: true,
                    by_rank: true,
                    joiners: 0,
                    config_unsettled: true,
                    forget_dropped: true,
                    restart_looks: true,
                    cuts: false,
                    forgets: true,
                    config_agree: true,
                    config_disagree: true,
                    config_majority: true,
                    steady: 0,
                    retire: None,
                    invs: PlacementInvs {
                        acked_durable: true,
                        ..NO_P_INVS
                    },
                    sym_perms: Vec::new(),
                })
            },
        },
        Case {
            name: "mesh/MC_move_noquiesce",
            spec: "Placement",
            source_file: file!(),
            expect: Some("AckedDurable"),
            nightly: false,
            run: || {
                run_placement(Placement {
                    n_nodes: 4,
                    n_batches: 2,
                    placed: [AB, CD, CD],
                    max_version: 1,
                    copies: 2,
                    max_lost: 0,
                    confine: true,
                    vouch: true,
                    own_list: true,
                    recompare: true,
                    quiesce: false,
                    gained_unheard: true,
                    own_end: true,
                    joint_ack: true,
                    own_copy: true,
                    in_flight: None,
                    joint_fanout: false,
                    settle_waits: true,
                    by_rank: true,
                    joiners: 0,
                    config_unsettled: true,
                    forget_dropped: true,
                    restart_looks: true,
                    cuts: false,
                    forgets: true,
                    config_agree: true,
                    config_disagree: true,
                    config_majority: true,
                    steady: 0,
                    retire: None,
                    invs: PlacementInvs {
                        acked_durable: true,
                        ..NO_P_INVS
                    },
                    sym_perms: Vec::new(),
                })
            },
        },
        Case {
            name: "mesh/MC_move_norecompare",
            spec: "Placement",
            source_file: file!(),
            expect: Some("AckedDurable"),
            nightly: false,
            run: || {
                run_placement(Placement {
                    n_nodes: 4,
                    n_batches: 2,
                    placed: [AB, CD, CD],
                    max_version: 1,
                    copies: 2,
                    max_lost: 0,
                    confine: true,
                    vouch: true,
                    own_list: true,
                    recompare: false,
                    quiesce: true,
                    gained_unheard: true,
                    own_end: true,
                    joint_ack: true,
                    own_copy: true,
                    in_flight: None,
                    joint_fanout: false,
                    settle_waits: true,
                    by_rank: true,
                    joiners: 0,
                    config_unsettled: true,
                    forget_dropped: true,
                    restart_looks: true,
                    cuts: false,
                    forgets: true,
                    config_agree: true,
                    config_disagree: true,
                    config_majority: true,
                    steady: 0,
                    retire: None,
                    invs: PlacementInvs {
                        acked_durable: true,
                        ..NO_P_INVS
                    },
                    sym_perms: Vec::new(),
                })
            },
        },
        Case {
            name: "mesh/MC_move_notown",
            spec: "Placement",
            source_file: file!(),
            expect: Some("AckedDurable"),
            nightly: false,
            run: || {
                run_placement(Placement {
                    n_nodes: 4,
                    n_batches: 1,
                    placed: [AB, CD, AB],
                    max_version: 2,
                    copies: 2,
                    max_lost: 0,
                    confine: true,
                    vouch: true,
                    own_list: false,
                    recompare: true,
                    quiesce: true,
                    gained_unheard: true,
                    own_end: true,
                    joint_ack: true,
                    own_copy: true,
                    in_flight: None,
                    joint_fanout: false,
                    settle_waits: true,
                    by_rank: true,
                    joiners: 0,
                    config_unsettled: true,
                    forget_dropped: true,
                    restart_looks: true,
                    cuts: false,
                    forgets: true,
                    config_agree: true,
                    config_disagree: true,
                    config_majority: true,
                    steady: 0,
                    retire: None,
                    invs: PlacementInvs {
                        acked_durable: true,
                        ..NO_P_INVS
                    },
                    sym_perms: Vec::new(),
                })
            },
        },
        Case {
            name: "mesh/MC_move_novouch",
            spec: "Placement",
            source_file: file!(),
            expect: Some("AckedDurable"),
            nightly: false,
            run: || {
                run_placement(Placement {
                    n_nodes: 4,
                    n_batches: 1,
                    placed: [AB, CD, CD],
                    max_version: 1,
                    copies: 2,
                    max_lost: 0,
                    confine: true,
                    vouch: false,
                    own_list: true,
                    recompare: true,
                    quiesce: true,
                    gained_unheard: true,
                    own_end: true,
                    joint_ack: true,
                    own_copy: true,
                    in_flight: None,
                    joint_fanout: false,
                    settle_waits: true,
                    by_rank: true,
                    joiners: 0,
                    config_unsettled: true,
                    forget_dropped: true,
                    restart_looks: true,
                    cuts: false,
                    forgets: true,
                    config_agree: true,
                    config_disagree: true,
                    config_majority: true,
                    steady: 0,
                    retire: None,
                    invs: PlacementInvs {
                        acked_durable: true,
                        ..NO_P_INVS
                    },
                    sym_perms: Vec::new(),
                })
            },
        },
        // {a, b} becoming {c, d}, and a and b taken away once they say they settled
        Case {
            name: "mesh/MC_move_retire",
            spec: "Placement",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                run_placement(Placement {
                    n_nodes: 4,
                    n_batches: 1,
                    placed: [AB, CD, CD],
                    max_version: 1,
                    copies: 2,
                    max_lost: 0,
                    confine: true,
                    vouch: true,
                    own_list: true,
                    recompare: true,
                    quiesce: true,
                    gained_unheard: true,
                    own_end: true,
                    joint_ack: true,
                    own_copy: true,
                    in_flight: None,
                    joint_fanout: true,
                    settle_waits: true,
                    joiners: 0,
                    config_unsettled: true,
                    forget_dropped: true,
                    restart_looks: true,
                    cuts: false,
                    forgets: true,
                    config_agree: true,
                    config_disagree: true,
                    config_majority: true,
                    steady: 0,
                    by_rank: true,
                    retire: Some(LOOK),
                    invs: PlacementInvs {
                        acked_durable: true,
                        ..NO_P_INVS
                    },
                    sym_perms: Vec::new(),
                })
            },
        },
        // without `whole_look`: one that could not read what it holds says it settled, with it
        Case {
            name: "mesh/MC_move_retire_unread",
            spec: "Placement",
            source_file: file!(),
            expect: Some("AckedDurable"),
            nightly: false,
            run: || {
                run_placement(Placement {
                    n_nodes: 4,
                    n_batches: 1,
                    placed: [AB, CD, CD],
                    max_version: 1,
                    copies: 2,
                    max_lost: 0,
                    confine: true,
                    vouch: true,
                    own_list: true,
                    recompare: true,
                    quiesce: true,
                    gained_unheard: true,
                    own_end: true,
                    joint_ack: true,
                    own_copy: true,
                    in_flight: None,
                    joint_fanout: true,
                    settle_waits: true,
                    joiners: 0,
                    config_unsettled: true,
                    forget_dropped: true,
                    restart_looks: true,
                    cuts: false,
                    forgets: true,
                    config_agree: true,
                    config_disagree: true,
                    config_majority: true,
                    steady: 0,
                    by_rank: true,
                    retire: Some(LookRules {
                        whole: false,
                        ..LOOK
                    }),
                    invs: PlacementInvs {
                        acked_durable: true,
                        ..NO_P_INVS
                    },
                    sym_perms: Vec::new(),
                })
            },
        },
        // without `puts_back`: a copy stored after the look, admitted by the list before
        Case {
            name: "mesh/MC_move_write_as_admitted",
            spec: "Placement",
            source_file: file!(),
            expect: Some("AckedDurable"),
            nightly: false,
            run: || {
                run_placement(Placement {
                    n_nodes: 4,
                    n_batches: 1,
                    placed: [AB, CD, CD],
                    max_version: 1,
                    copies: 2,
                    max_lost: 0,
                    confine: true,
                    vouch: true,
                    own_list: true,
                    recompare: true,
                    quiesce: true,
                    gained_unheard: true,
                    own_end: true,
                    joint_ack: true,
                    own_copy: true,
                    in_flight: None,
                    joint_fanout: true,
                    settle_waits: true,
                    joiners: 0,
                    config_unsettled: true,
                    forget_dropped: true,
                    restart_looks: true,
                    cuts: false,
                    forgets: true,
                    config_agree: true,
                    config_disagree: true,
                    config_majority: true,
                    steady: 0,
                    by_rank: true,
                    retire: Some(LookRules {
                        puts_back: false,
                        ..LOOK
                    }),
                    invs: PlacementInvs {
                        acked_durable: true,
                        ..NO_P_INVS
                    },
                    sym_perms: Vec::new(),
                })
            },
        },
        // as MC_move_retire, and a node may be cut off, dropped from the list as gone, and still get
        // the answer of a peer that settled without it
        Case {
            name: "mesh/Nightly_move_retire_cut",
            spec: "Placement",
            source_file: file!(),
            expect: None,
            nightly: true,
            run: || {
                run_placement(Placement {
                    n_nodes: 4,
                    n_batches: 1,
                    placed: [AB, CD, CD],
                    max_version: 1,
                    copies: 2,
                    max_lost: 0,
                    confine: true,
                    vouch: true,
                    own_list: true,
                    recompare: true,
                    quiesce: true,
                    gained_unheard: true,
                    own_end: true,
                    joint_ack: true,
                    own_copy: true,
                    in_flight: None,
                    joint_fanout: true,
                    settle_waits: true,
                    joiners: 0,
                    config_unsettled: true,
                    forget_dropped: true,
                    restart_looks: true,
                    cuts: true,
                    forgets: true,
                    config_agree: true,
                    config_disagree: true,
                    config_majority: true,
                    steady: 0,
                    by_rank: true,
                    retire: Some(LOOK),
                    invs: PlacementInvs {
                        acked_durable: true,
                        ..NO_P_INVS
                    },
                    sym_perms: Vec::new(),
                })
            },
        },
        // without `refuses_settled`
        Case {
            name: "mesh/MC_move_write_settled",
            spec: "Placement",
            source_file: file!(),
            expect: Some("AckedDurable"),
            nightly: false,
            run: || {
                run_placement(Placement {
                    n_nodes: 4,
                    n_batches: 1,
                    placed: [AB, CD, CD],
                    max_version: 1,
                    copies: 2,
                    max_lost: 0,
                    confine: true,
                    vouch: true,
                    own_list: true,
                    recompare: true,
                    quiesce: true,
                    gained_unheard: true,
                    own_end: true,
                    joint_ack: true,
                    own_copy: true,
                    in_flight: None,
                    joint_fanout: true,
                    settle_waits: true,
                    joiners: 0,
                    config_unsettled: true,
                    forget_dropped: true,
                    restart_looks: true,
                    cuts: true,
                    forgets: true,
                    config_agree: true,
                    config_disagree: true,
                    config_majority: true,
                    steady: 0,
                    by_rank: true,
                    retire: Some(LookRules {
                        refuses_settled: false,
                        ..LOOK
                    }),
                    invs: PlacementInvs {
                        acked_durable: true,
                        ..NO_P_INVS
                    },
                    sym_perms: Vec::new(),
                })
            },
        },
        // as MC_move_retire, each batch an append in flight at one of the stream's nodes, whose own
        // copy no rule of `LookRules` asks of
        Case {
            name: "mesh/MC_move_retire_own",
            spec: "Placement",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                run_placement(Placement {
                    n_nodes: 4,
                    n_batches: 1,
                    placed: [AB, CD, CD],
                    max_version: 1,
                    copies: 2,
                    max_lost: 0,
                    confine: true,
                    vouch: true,
                    own_list: true,
                    recompare: true,
                    quiesce: true,
                    gained_unheard: true,
                    own_end: true,
                    joint_ack: true,
                    own_copy: true,
                    in_flight: Some(InFlight { list_at_ack: true }),
                    joint_fanout: true,
                    settle_waits: true,
                    joiners: 0,
                    config_unsettled: true,
                    forget_dropped: true,
                    restart_looks: true,
                    cuts: false,
                    forgets: true,
                    config_agree: true,
                    config_disagree: true,
                    config_majority: true,
                    steady: 0,
                    by_rank: true,
                    retire: Some(LOOK),
                    invs: PlacementInvs {
                        acked_durable: true,
                        ..NO_P_INVS
                    },
                    sym_perms: Vec::new(),
                })
            },
        },
        // without `list_at_ack`
        Case {
            name: "mesh/MC_move_retire_begun",
            spec: "Placement",
            source_file: file!(),
            expect: Some("AckedDurable"),
            nightly: false,
            run: || {
                run_placement(Placement {
                    n_nodes: 4,
                    n_batches: 1,
                    placed: [AB, CD, CD],
                    max_version: 1,
                    copies: 2,
                    max_lost: 0,
                    confine: true,
                    vouch: true,
                    own_list: true,
                    recompare: true,
                    quiesce: true,
                    gained_unheard: true,
                    own_end: true,
                    joint_ack: true,
                    own_copy: true,
                    in_flight: Some(InFlight { list_at_ack: false }),
                    joint_fanout: true,
                    settle_waits: true,
                    joiners: 0,
                    config_unsettled: true,
                    forget_dropped: true,
                    restart_looks: true,
                    cuts: false,
                    forgets: true,
                    config_agree: true,
                    config_disagree: true,
                    config_majority: true,
                    steady: 0,
                    by_rank: true,
                    retire: Some(LOOK),
                    invs: PlacementInvs {
                        acked_durable: true,
                        ..NO_P_INVS
                    },
                    sym_perms: Vec::new(),
                })
            },
        },
        // {a, b} becoming {b, c}, two batches: one stored as the stream is given up with the other
        Case {
            name: "mesh/MC_move_retire_two",
            spec: "Placement",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                run_placement(Placement {
                    n_nodes: 3,
                    n_batches: 2,
                    placed: [0b011, 0b110, 0b110],
                    max_version: 1,
                    copies: 2,
                    max_lost: 0,
                    confine: true,
                    vouch: true,
                    own_list: true,
                    recompare: true,
                    quiesce: true,
                    gained_unheard: true,
                    own_end: true,
                    joint_ack: true,
                    own_copy: true,
                    in_flight: None,
                    joint_fanout: true,
                    settle_waits: true,
                    joiners: 0,
                    config_unsettled: true,
                    forget_dropped: true,
                    restart_looks: true,
                    cuts: false,
                    forgets: true,
                    config_agree: true,
                    config_disagree: true,
                    config_majority: true,
                    steady: 0,
                    by_rank: true,
                    retire: Some(LOOK),
                    invs: PlacementInvs {
                        acked_durable: true,
                        ..NO_P_INVS
                    },
                    sym_perms: Vec::new(),
                })
            },
        },
        // without `forgets_at_once`
        Case {
            name: "mesh/MC_move_write_forgotten",
            spec: "Placement",
            source_file: file!(),
            expect: Some("AckedDurable"),
            nightly: false,
            run: || {
                run_placement(Placement {
                    n_nodes: 3,
                    n_batches: 2,
                    placed: [0b011, 0b110, 0b110],
                    max_version: 1,
                    copies: 2,
                    max_lost: 0,
                    confine: true,
                    vouch: true,
                    own_list: true,
                    recompare: true,
                    quiesce: true,
                    gained_unheard: true,
                    own_end: true,
                    joint_ack: true,
                    own_copy: true,
                    in_flight: None,
                    joint_fanout: true,
                    settle_waits: true,
                    joiners: 0,
                    config_unsettled: true,
                    forget_dropped: true,
                    restart_looks: true,
                    cuts: false,
                    forgets: true,
                    config_agree: true,
                    config_disagree: true,
                    config_majority: true,
                    steady: 0,
                    by_rank: true,
                    retire: Some(LookRules {
                        forgets_at_once: false,
                        ..LOOK
                    }),
                    invs: PlacementInvs {
                        acked_durable: true,
                        ..NO_P_INVS
                    },
                    sym_perms: Vec::new(),
                })
            },
        },
        // a reader across {a, b, c} becoming {b, c, d}: d, new to the stream, counts toward no
        // reader's end till it settles (rule `gained_unheard`)
        Case {
            name: "mesh/MC_move_end",
            spec: "Placement",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                run_placement(Placement {
                    n_nodes: 4,
                    n_batches: 1,
                    placed: [ABC, BCD, BCD],
                    max_version: 1,
                    copies: 2,
                    max_lost: 0,
                    confine: true,
                    vouch: true,
                    own_list: true,
                    recompare: true,
                    quiesce: true,
                    gained_unheard: true,
                    own_end: true,
                    joint_ack: true,
                    own_copy: true,
                    in_flight: None,
                    joint_fanout: false,
                    settle_waits: true,
                    by_rank: true,
                    joiners: 0,
                    config_unsettled: true,
                    forget_dropped: true,
                    restart_looks: true,
                    cuts: false,
                    forgets: true,
                    config_agree: true,
                    config_disagree: true,
                    config_majority: true,
                    steady: 0,
                    retire: None,
                    invs: PlacementInvs {
                        type_ok: true,
                        acked_durable: true,
                        settled: true,
                        end_moved: true,
                        ..NO_P_INVS
                    },
                    sym_perms: Vec::new(),
                })
            },
        },
        // partitions: a node dropped and forgotten while down comes back, looks before its peers
        // took the newest list, and is cut off on its old list, answering readers on its side by
        // it (Not verified, spec/README; with no node forgotten it holds, Nightly_move_end_cut_unforgotten)
        Case {
            name: "mesh/MC_move_end_cut",
            spec: "Placement",
            source_file: file!(),
            expect: Some("EndCoversAckedMoved"),
            nightly: false,
            run: || {
                run_placement(Placement {
                    n_nodes: 4,
                    n_batches: 1,
                    placed: [ABC, BCD, BCD],
                    max_version: 1,
                    copies: 2,
                    max_lost: 0,
                    confine: true,
                    vouch: true,
                    own_list: true,
                    recompare: true,
                    quiesce: true,
                    gained_unheard: true,
                    own_end: true,
                    joint_ack: true,
                    own_copy: true,
                    in_flight: None,
                    joint_fanout: false,
                    settle_waits: true,
                    by_rank: true,
                    joiners: 0,
                    config_unsettled: true,
                    forget_dropped: true,
                    restart_looks: true,
                    cuts: true,
                    forgets: true,
                    config_agree: true,
                    config_disagree: true,
                    config_majority: true,
                    steady: 0,
                    retire: None,
                    invs: PlacementInvs {
                        type_ok: true,
                        acked_durable: true,
                        settled: true,
                        end_moved: true,
                        ..NO_P_INVS
                    },
                    sym_perms: Vec::new(),
                })
            },
        },
        // without the rule: d new and empty and c not yet repaired
        // say they hold nothing more, and the batch acknowledged on {a, b} is missed (the Jepsen
        // suite's `dedup`, the local run that reported :lost [7376])
        Case {
            name: "mesh/MC_move_end_heard",
            spec: "Placement",
            source_file: file!(),
            expect: Some("EndCoversAckedMoved"),
            nightly: false,
            run: || {
                run_placement(Placement {
                    n_nodes: 4,
                    n_batches: 1,
                    placed: [ABC, BCD, BCD],
                    max_version: 1,
                    copies: 2,
                    max_lost: 0,
                    confine: true,
                    vouch: true,
                    own_list: true,
                    recompare: true,
                    quiesce: true,
                    gained_unheard: false,
                    own_end: true,
                    joint_ack: true,
                    own_copy: true,
                    in_flight: None,
                    joint_fanout: false,
                    settle_waits: true,
                    by_rank: true,
                    joiners: 0,
                    config_unsettled: true,
                    forget_dropped: true,
                    restart_looks: true,
                    cuts: false,
                    forgets: true,
                    config_agree: true,
                    config_disagree: true,
                    config_majority: true,
                    steady: 0,
                    retire: None,
                    invs: PlacementInvs {
                        end_moved: true,
                        ..NO_P_INVS
                    },
                    sym_perms: Vec::new(),
                })
            },
        },
        // without `own_end`: d, still on the list before, passes the read on to c, not yet
        // repaired, and c's "nothing more" is counted for both
        Case {
            name: "mesh/MC_move_end_passed_on",
            spec: "Placement",
            source_file: file!(),
            expect: Some("EndCoversAckedMoved"),
            nightly: false,
            run: || {
                run_placement(Placement {
                    n_nodes: 4,
                    n_batches: 1,
                    placed: [ABC, BCD, BCD],
                    max_version: 1,
                    copies: 2,
                    max_lost: 0,
                    confine: true,
                    vouch: true,
                    own_list: true,
                    recompare: true,
                    quiesce: true,
                    gained_unheard: true,
                    own_end: false,
                    joint_ack: true,
                    own_copy: true,
                    in_flight: None,
                    joint_fanout: false,
                    settle_waits: true,
                    by_rank: true,
                    joiners: 0,
                    config_unsettled: true,
                    forget_dropped: true,
                    restart_looks: true,
                    cuts: false,
                    forgets: true,
                    config_agree: false,
                    config_disagree: true,
                    config_majority: true,
                    steady: 0,
                    retire: None,
                    invs: PlacementInvs {
                        end_moved: true,
                        ..NO_P_INVS
                    },
                    sym_perms: Vec::new(),
                })
            },
        },
        // a stream moved wholly to new nodes ({a, b} becomes {c, d}): rule `joint_fanout`, a
        // leaving node takes the batches of what it hands off, and an append is acknowledged
        // while the move is under way (no node forgotten: the list drops a and b, which may
        // hold the only copies, and forgetting both is losing them)
        Case {
            name: "mesh/MC_move_fanout",
            spec: "Placement",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || run_placement(move_fanout(1)),
        },
        // `MC_move_fanout` with two batches (112,058,544 states, 31 min: the nightly's)
        Case {
            name: "mesh/Nightly_move_fanout",
            spec: "Placement",
            source_file: file!(),
            expect: None,
            nightly: true,
            run: || run_placement(move_fanout(2)),
        },
        // without `joint_fanout`: a and b take no batch by the newest list, and an append waits
        // for the settle (the code before it: `joint_ack` waits, Unknown sent again)
        Case {
            name: "mesh/MC_move_fanout_newest_only",
            spec: "Placement",
            source_file: file!(),
            expect: Some("AcksDuringMove"),
            nightly: false,
            run: || {
                run_placement(Placement {
                    n_nodes: 4,
                    n_batches: 1,
                    placed: [AB, CD, CD],
                    max_version: 1,
                    copies: 2,
                    max_lost: 0,
                    confine: true,
                    vouch: true,
                    own_list: true,
                    recompare: true,
                    quiesce: true,
                    gained_unheard: true,
                    own_end: true,
                    joint_ack: true,
                    own_copy: true,
                    in_flight: None,
                    joint_fanout: false,
                    settle_waits: true,
                    by_rank: true,
                    joiners: 0,
                    config_unsettled: true,
                    forget_dropped: true,
                    restart_looks: true,
                    cuts: false,
                    forgets: false,
                    config_agree: true,
                    config_disagree: true,
                    config_majority: true,
                    steady: 0,
                    retire: None,
                    invs: PlacementInvs {
                        end_moved: true,
                        acked_durable: true,
                        acks_moving: true,
                        ..NO_P_INVS
                    },
                    sym_perms: Vec::new(),
                })
            },
        },
        // without `recompare`: a leaving node gives up a batch fanned out to it after its vouches
        // (two batches: a node vouches only once it holds one, so the second is the one after)
        Case {
            name: "mesh/MC_move_fanout_norecompare",
            spec: "Placement",
            source_file: file!(),
            expect: Some("AckedDurable"),
            nightly: false,
            run: || {
                run_placement(Placement {
                    n_nodes: 4,
                    n_batches: 2,
                    placed: [AB, CD, CD],
                    max_version: 1,
                    copies: 2,
                    max_lost: 0,
                    confine: true,
                    vouch: true,
                    own_list: true,
                    recompare: false,
                    quiesce: true,
                    gained_unheard: true,
                    own_end: true,
                    joint_ack: true,
                    own_copy: true,
                    in_flight: None,
                    joint_fanout: true,
                    settle_waits: true,
                    by_rank: true,
                    joiners: 0,
                    config_unsettled: true,
                    forget_dropped: true,
                    restart_looks: true,
                    cuts: false,
                    forgets: false,
                    config_agree: true,
                    config_disagree: true,
                    config_majority: true,
                    steady: 0,
                    retire: None,
                    invs: PlacementInvs {
                        end_moved: true,
                        acked_durable: true,
                        acks_moving: false,
                        ..NO_P_INVS
                    },
                    sym_perms: Placement::alike_perms(4, [AB, CD, CD]),
                })
            },
        },
        // without `joint_ack`: d acknowledges on {b, d} by the new list, and a reader by the old
        // one asks {a, b, c}, of which {a, c} hold nothing
        Case {
            name: "mesh/MC_move_end_single_ack",
            spec: "Placement",
            source_file: file!(),
            expect: Some("EndCoversAckedMoved"),
            nightly: false,
            run: || {
                run_placement(Placement {
                    n_nodes: 4,
                    n_batches: 1,
                    placed: [ABC, BCD, BCD],
                    max_version: 1,
                    copies: 2,
                    max_lost: 0,
                    confine: true,
                    vouch: true,
                    own_list: true,
                    recompare: true,
                    quiesce: true,
                    gained_unheard: true,
                    own_end: true,
                    joint_ack: false,
                    own_copy: true,
                    in_flight: None,
                    joint_fanout: false,
                    settle_waits: true,
                    by_rank: true,
                    joiners: 0,
                    config_unsettled: true,
                    forget_dropped: true,
                    restart_looks: true,
                    cuts: false,
                    forgets: true,
                    config_agree: true,
                    config_disagree: true,
                    config_majority: true,
                    steady: 0,
                    retire: None,
                    invs: PlacementInvs {
                        end_moved: true,
                        ..NO_P_INVS
                    },
                    sym_perms: Vec::new(),
                })
            },
        },
        // an append in flight as its node takes the list: {a, b, c} becomes {b, c, d} with the
        // writes at a and b on their way, and c and d settle holding nothing
        Case {
            name: "mesh/MC_move_in_flight",
            spec: "Placement",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || run_placement(in_flight_move(true, false)),
        },
        // ...and with a node down that the list drops forgotten (`forgets`)
        Case {
            name: "mesh/Nightly_move_in_flight",
            spec: "Placement",
            source_file: file!(),
            expect: None,
            nightly: true,
            run: || run_placement(in_flight_move(true, true)),
        },
        // without `list_at_ack`: a acknowledges on {a, b} by the list it began with alone, and c
        // and d both tell a reader there is nothing more
        Case {
            name: "mesh/MC_move_in_flight_as_begun",
            spec: "Placement",
            source_file: file!(),
            expect: Some("EndCoversAckedMoved"),
            nightly: false,
            run: || run_placement(in_flight_move(false, false)),
        },
        // without `settle_waits`: d settles while a, b, c go by the old list, then acknowledges by
        // the new one alone
        Case {
            name: "mesh/MC_move_end_settle_early",
            spec: "Placement",
            source_file: file!(),
            expect: Some("EndCoversAckedMoved"),
            nightly: false,
            run: || {
                run_placement(Placement {
                    n_nodes: 4,
                    n_batches: 1,
                    placed: [ABC, BCD, BCD],
                    max_version: 1,
                    copies: 2,
                    max_lost: 0,
                    confine: true,
                    vouch: true,
                    own_list: true,
                    recompare: true,
                    quiesce: true,
                    gained_unheard: true,
                    own_end: true,
                    joint_ack: true,
                    own_copy: true,
                    in_flight: None,
                    joint_fanout: false,
                    settle_waits: false,
                    by_rank: true,
                    joiners: 0,
                    config_unsettled: true,
                    forget_dropped: true,
                    restart_looks: true,
                    cuts: false,
                    forgets: true,
                    config_agree: true,
                    config_disagree: true,
                    config_majority: true,
                    steady: 0,
                    retire: None,
                    invs: PlacementInvs {
                        end_moved: true,
                        ..NO_P_INVS
                    },
                    sym_perms: Vec::new(),
                })
            },
        },
        // lists 1 and 2 were given one version
        Case {
            name: "mesh/MC_move_end_one_version",
            spec: "Placement",
            source_file: file!(),
            expect: Some("EndCoversAckedMoved"),
            nightly: false,
            run: || {
                run_placement(Placement {
                    n_nodes: 4,
                    n_batches: 1,
                    placed: [ABC, ABC, BCD],
                    max_version: 2,
                    copies: 2,
                    max_lost: 0,
                    confine: true,
                    vouch: true,
                    own_list: true,
                    recompare: true,
                    quiesce: true,
                    gained_unheard: true,
                    own_end: true,
                    joint_ack: true,
                    own_copy: true,
                    in_flight: None,
                    joint_fanout: false,
                    settle_waits: true,
                    by_rank: false,
                    joiners: 0,
                    config_unsettled: true,
                    forget_dropped: true,
                    restart_looks: true,
                    cuts: false,
                    forgets: true,
                    config_agree: true,
                    config_disagree: true,
                    config_majority: true,
                    steady: 0,
                    retire: None,
                    invs: PlacementInvs {
                        end_moved: true,
                        ..NO_P_INVS
                    },
                    sym_perms: Vec::new(),
                })
            },
        },
        Case {
            name: "mesh/MC_move_end_one_version_ranked",
            spec: "Placement",
            source_file: file!(),
            expect: None,
            nightly: true,
            run: || {
                run_placement(Placement {
                    n_nodes: 4,
                    n_batches: 1,
                    placed: [ABC, ABC, BCD],
                    max_version: 2,
                    copies: 2,
                    max_lost: 0,
                    confine: true,
                    vouch: true,
                    own_list: true,
                    recompare: true,
                    quiesce: true,
                    gained_unheard: true,
                    own_end: true,
                    joint_ack: true,
                    own_copy: true,
                    in_flight: None,
                    joint_fanout: false,
                    settle_waits: true,
                    by_rank: true,
                    joiners: 0,
                    config_unsettled: true,
                    forget_dropped: true,
                    restart_looks: true,
                    cuts: false,
                    forgets: true,
                    config_agree: true,
                    config_disagree: true,
                    config_majority: true,
                    steady: 0,
                    retire: None,
                    invs: PlacementInvs {
                        end_moved: true,
                        ..NO_P_INVS
                    },
                    sym_perms: Vec::new(),
                })
            },
        },
        // d joins with a config list naming it (an operator's new node), then the list moves
        // the stream to {b, c, d}
        // without `forget_dropped`: a node still on a list, down, is forgotten, and another settles
        // while it goes by the list before
        Case {
            name: "mesh/MC_move_end_forget_any",
            spec: "Placement",
            source_file: file!(),
            expect: Some("EndCoversAckedMoved"),
            nightly: false,
            run: || {
                run_placement(Placement {
                    n_nodes: 4,
                    n_batches: 1,
                    placed: [ABC, BCD, BCD],
                    max_version: 1,
                    copies: 2,
                    max_lost: 0,
                    confine: true,
                    vouch: true,
                    own_list: true,
                    recompare: true,
                    quiesce: true,
                    gained_unheard: true,
                    own_end: true,
                    joint_ack: true,
                    own_copy: true,
                    in_flight: None,
                    joint_fanout: false,
                    settle_waits: true,
                    by_rank: true,
                    joiners: 0,
                    config_unsettled: true,
                    forget_dropped: false,
                    restart_looks: true,
                    cuts: false,
                    forgets: true,
                    config_agree: true,
                    config_disagree: true,
                    config_majority: true,
                    steady: 0,
                    retire: None,
                    invs: PlacementInvs {
                        end_moved: true,
                        ..NO_P_INVS
                    },
                    sym_perms: Vec::new(),
                })
            },
        },
        // d joins with a config list naming it (an operator's new node), then the list moves
        // the stream to {b, c, d}
        // without `restart_looks`: a node forgotten when dropped comes back on its old list and
        // answers by it
        Case {
            name: "mesh/MC_move_end_no_look",
            spec: "Placement",
            source_file: file!(),
            expect: Some("EndCoversAckedMoved"),
            nightly: false,
            run: || {
                run_placement(Placement {
                    n_nodes: 4,
                    n_batches: 1,
                    placed: [ABC, BCD, BCD],
                    max_version: 1,
                    copies: 2,
                    max_lost: 0,
                    confine: true,
                    vouch: true,
                    own_list: true,
                    recompare: true,
                    quiesce: true,
                    gained_unheard: true,
                    own_end: true,
                    joint_ack: true,
                    own_copy: true,
                    in_flight: None,
                    joint_fanout: false,
                    settle_waits: true,
                    by_rank: true,
                    joiners: 0,
                    config_unsettled: true,
                    forget_dropped: true,
                    restart_looks: false,
                    cuts: false,
                    forgets: true,
                    config_agree: true,
                    config_disagree: true,
                    config_majority: true,
                    steady: 0,
                    retire: None,
                    invs: PlacementInvs {
                        end_moved: true,
                        ..NO_P_INVS
                    },
                    sym_perms: Vec::new(),
                })
            },
        },
        // d joins with a config list naming it (an operator's new node), then the list moves
        // the stream to {b, c, d}
        Case {
            name: "mesh/MC_move_join",
            spec: "Placement",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                run_placement(Placement {
                    n_nodes: 4,
                    n_batches: 1,
                    placed: [ABC, BCD, BCD],
                    max_version: 1,
                    copies: 2,
                    max_lost: 0,
                    confine: true,
                    vouch: true,
                    own_list: true,
                    recompare: true,
                    quiesce: true,
                    gained_unheard: true,
                    own_end: true,
                    joint_ack: true,
                    own_copy: true,
                    in_flight: None,
                    joint_fanout: false,
                    settle_waits: true,
                    by_rank: true,
                    joiners: 1 << 3,
                    config_unsettled: true,
                    forget_dropped: true,
                    restart_looks: true,
                    cuts: false,
                    forgets: true,
                    config_agree: true,
                    config_disagree: true,
                    config_majority: true,
                    steady: 0,
                    retire: None,
                    invs: PlacementInvs {
                        type_ok: true,
                        acked_durable: true,
                        settled: true,
                        end_moved: true,
                        ..NO_P_INVS
                    },
                    sym_perms: Vec::new(),
                })
            },
        },
        // three copies: a reader needs one "nothing more", and a joiner that hears no node of its
        // list (b and c down) is one
        Case {
            name: "mesh/MC_move_join_three",
            spec: "Placement",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                run_placement(Placement {
                    n_nodes: 4,
                    n_batches: 1,
                    placed: [ABC, BCD, BCD],
                    max_version: 1,
                    copies: 3,
                    max_lost: 0,
                    confine: true,
                    vouch: true,
                    own_list: true,
                    recompare: true,
                    quiesce: true,
                    gained_unheard: true,
                    own_end: true,
                    joint_ack: true,
                    own_copy: true,
                    in_flight: None,
                    joint_fanout: false,
                    settle_waits: true,
                    by_rank: true,
                    joiners: 1 << 3,
                    config_unsettled: true,
                    forget_dropped: true,
                    restart_looks: true,
                    cuts: false,
                    forgets: false,
                    config_agree: true,
                    config_disagree: true,
                    config_majority: true,
                    steady: 0,
                    retire: None,
                    invs: PlacementInvs {
                        type_ok: true,
                        acked_durable: true,
                        settled: true,
                        end_moved: true,
                        ..NO_P_INVS
                    },
                    sym_perms: Vec::new(),
                })
            },
        },
        // without `config_majority`: d hears none of its list, so none goes by another, and it
        // answers alone
        Case {
            name: "mesh/MC_move_join_three_alone",
            spec: "Placement",
            source_file: file!(),
            expect: Some("EndCoversAckedMoved"),
            nightly: false,
            run: || {
                run_placement(Placement {
                    n_nodes: 4,
                    n_batches: 1,
                    placed: [ABC, BCD, BCD],
                    max_version: 1,
                    copies: 3,
                    max_lost: 0,
                    confine: true,
                    vouch: true,
                    own_list: true,
                    recompare: true,
                    quiesce: true,
                    gained_unheard: true,
                    own_end: true,
                    joint_ack: true,
                    own_copy: true,
                    in_flight: None,
                    joint_fanout: false,
                    settle_waits: true,
                    by_rank: true,
                    joiners: 1 << 3,
                    config_unsettled: true,
                    forget_dropped: true,
                    restart_looks: true,
                    cuts: false,
                    forgets: false,
                    config_agree: true,
                    config_disagree: true,
                    config_majority: false,
                    steady: 0,
                    retire: None,
                    invs: PlacementInvs {
                        type_ok: true,
                        acked_durable: true,
                        settled: true,
                        end_moved: true,
                        ..NO_P_INVS
                    },
                    sym_perms: Vec::new(),
                })
            },
        },
        // without `config_agree`: d, on its config's list, answers a reader of that list holding
        // nothing (the known limit of an earlier change)
        Case {
            name: "mesh/MC_move_join_unagreed",
            spec: "Placement",
            source_file: file!(),
            expect: Some("EndCoversAckedMoved"),
            nightly: false,
            run: || {
                run_placement(Placement {
                    n_nodes: 4,
                    n_batches: 1,
                    placed: [ABC, BCD, BCD],
                    max_version: 1,
                    copies: 2,
                    max_lost: 0,
                    confine: true,
                    vouch: true,
                    own_list: true,
                    recompare: true,
                    quiesce: true,
                    gained_unheard: true,
                    own_end: true,
                    joint_ack: true,
                    own_copy: true,
                    in_flight: None,
                    joint_fanout: false,
                    settle_waits: true,
                    by_rank: true,
                    joiners: 1 << 3,
                    config_unsettled: true,
                    forget_dropped: true,
                    restart_looks: true,
                    cuts: false,
                    forgets: true,
                    config_agree: false,
                    config_disagree: true,
                    config_majority: true,
                    steady: 0,
                    retire: None,
                    invs: PlacementInvs {
                        type_ok: true,
                        acked_durable: true,
                        settled: true,
                        end_moved: true,
                        ..NO_P_INVS
                    },
                    sym_perms: Vec::new(),
                })
            },
        },
        // two joiners, d and e, whose config list {c, d, e} names one old node, c: they are a
        // majority of it, and agree, but they hear c go by another list (no node forgotten: the
        // list drops a and b, which may hold the only copies)
        Case {
            name: "mesh/MC_move_join_two",
            spec: "Placement",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                run_placement(Placement {
                    n_nodes: 5,
                    n_batches: 1,
                    placed: [ABC, CDE, CDE],
                    max_version: 1,
                    copies: 2,
                    max_lost: 0,
                    confine: true,
                    vouch: true,
                    own_list: true,
                    recompare: true,
                    quiesce: true,
                    gained_unheard: true,
                    own_end: true,
                    joint_ack: true,
                    own_copy: true,
                    in_flight: None,
                    joint_fanout: false,
                    settle_waits: true,
                    by_rank: true,
                    joiners: 1 << 3 | 1 << 4,
                    config_unsettled: true,
                    forget_dropped: true,
                    restart_looks: true,
                    cuts: false,
                    forgets: false,
                    config_agree: true,
                    config_disagree: true,
                    config_majority: true,
                    steady: 1 << 2,
                    retire: None,
                    invs: PlacementInvs {
                        type_ok: true,
                        acked_durable: true,
                        settled: true,
                        end_moved: true,
                        ..NO_P_INVS
                    },
                    sym_perms: Vec::new(),
                })
            },
        },
        // without `config_disagree`: d and e, a majority of their list, agree with each other
        Case {
            name: "mesh/MC_move_join_two_agreed",
            spec: "Placement",
            source_file: file!(),
            expect: Some("EndCoversAckedMoved"),
            nightly: false,
            run: || {
                run_placement(Placement {
                    n_nodes: 5,
                    n_batches: 1,
                    placed: [ABC, CDE, CDE],
                    max_version: 1,
                    copies: 2,
                    max_lost: 0,
                    confine: true,
                    vouch: true,
                    own_list: true,
                    recompare: true,
                    quiesce: true,
                    gained_unheard: true,
                    own_end: true,
                    joint_ack: true,
                    own_copy: true,
                    in_flight: None,
                    joint_fanout: false,
                    settle_waits: true,
                    by_rank: true,
                    joiners: 1 << 3 | 1 << 4,
                    config_unsettled: true,
                    forget_dropped: true,
                    restart_looks: true,
                    cuts: false,
                    forgets: false,
                    config_agree: true,
                    config_disagree: false,
                    config_majority: true,
                    steady: 1 << 2,
                    retire: None,
                    invs: PlacementInvs {
                        type_ok: true,
                        acked_durable: true,
                        settled: true,
                        end_moved: true,
                        ..NO_P_INVS
                    },
                    sym_perms: Vec::new(),
                })
            },
        },
        // c down: d and e hear only each other, and cannot tell they are joiners (a fresh node on
        // a config list is one of a new cluster as well): the known limit, spec/README
        Case {
            name: "mesh/MC_move_join_two_down",
            spec: "Placement",
            source_file: file!(),
            expect: Some("EndCoversAckedMoved"),
            nightly: false,
            run: || {
                run_placement(Placement {
                    n_nodes: 5,
                    n_batches: 1,
                    placed: [ABC, CDE, CDE],
                    max_version: 1,
                    copies: 2,
                    max_lost: 0,
                    confine: true,
                    vouch: true,
                    own_list: true,
                    recompare: true,
                    quiesce: true,
                    gained_unheard: true,
                    own_end: true,
                    joint_ack: true,
                    own_copy: true,
                    in_flight: None,
                    joint_fanout: false,
                    settle_waits: true,
                    by_rank: true,
                    joiners: 1 << 3 | 1 << 4,
                    config_unsettled: true,
                    forget_dropped: true,
                    restart_looks: true,
                    cuts: false,
                    forgets: false,
                    config_agree: true,
                    config_disagree: true,
                    config_majority: true,
                    steady: 0,
                    retire: None,
                    invs: PlacementInvs {
                        type_ok: true,
                        acked_durable: true,
                        settled: true,
                        end_moved: true,
                        ..NO_P_INVS
                    },
                    sym_perms: Vec::new(),
                })
            },
        },
        // without `config_unsettled`: d went by its config's list, which names it, and its
        // "nothing more" counts holding nothing
        Case {
            name: "mesh/MC_move_join_config_settled",
            spec: "Placement",
            source_file: file!(),
            expect: Some("EndCoversAckedMoved"),
            nightly: false,
            run: || {
                run_placement(Placement {
                    n_nodes: 4,
                    n_batches: 1,
                    placed: [ABC, BCD, BCD],
                    max_version: 1,
                    copies: 2,
                    max_lost: 0,
                    confine: true,
                    vouch: true,
                    own_list: true,
                    recompare: true,
                    quiesce: true,
                    gained_unheard: true,
                    own_end: true,
                    joint_ack: true,
                    own_copy: true,
                    in_flight: None,
                    joint_fanout: false,
                    settle_waits: true,
                    by_rank: true,
                    joiners: 1 << 3,
                    config_unsettled: false,
                    forget_dropped: true,
                    restart_looks: true,
                    cuts: false,
                    forgets: true,
                    config_agree: true,
                    config_disagree: true,
                    config_majority: true,
                    steady: 0,
                    retire: None,
                    invs: PlacementInvs {
                        type_ok: true,
                        acked_durable: true,
                        settled: true,
                        end_moved: true,
                        ..NO_P_INVS
                    },
                    sym_perms: Vec::new(),
                })
            },
        },
        // partitions with no node forgotten: the end holds (13,719,776 states); the one hole a
        // partition leaves is a forgotten node back on its old list, MC_move_end_cut
        Case {
            name: "mesh/Nightly_move_end_cut_unforgotten",
            spec: "Placement",
            source_file: file!(),
            expect: None,
            nightly: true,
            run: || {
                run_placement(Placement {
                    n_nodes: 4,
                    n_batches: 1,
                    placed: [ABC, BCD, BCD],
                    max_version: 1,
                    copies: 2,
                    max_lost: 0,
                    confine: true,
                    vouch: true,
                    own_list: true,
                    recompare: true,
                    quiesce: true,
                    gained_unheard: true,
                    own_end: true,
                    joint_ack: true,
                    own_copy: true,
                    in_flight: None,
                    joint_fanout: false,
                    settle_waits: true,
                    by_rank: true,
                    joiners: 0,
                    config_unsettled: true,
                    forget_dropped: true,
                    restart_looks: true,
                    cuts: true,
                    forgets: false,
                    config_agree: true,
                    config_disagree: true,
                    config_majority: true,
                    steady: 0,
                    retire: None,
                    invs: PlacementInvs {
                        type_ok: true,
                        acked_durable: true,
                        settled: true,
                        end_moved: true,
                        ..NO_P_INVS
                    },
                    sym_perms: Vec::new(),
                })
            },
        },
        // (two variants of one identity on {a, b, c}: two ack sets of 2 share a node, which refuses the second)
        Case {
            name: "mesh/MC_conflict_unmoved",
            spec: "Placement",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                run_placement(Placement {
                    n_nodes: 4,
                    n_batches: 2,
                    placed: [ABC, BCD, BCD],
                    max_version: 0,
                    copies: 2,
                    max_lost: 0,
                    confine: true,
                    vouch: true,
                    own_list: true,
                    recompare: true,
                    quiesce: true,
                    gained_unheard: true,
                    own_end: true,
                    joint_ack: true,
                    own_copy: true,
                    in_flight: None,
                    joint_fanout: false,
                    settle_waits: true,
                    by_rank: true,
                    joiners: 0,
                    config_unsettled: true,
                    forget_dropped: true,
                    restart_looks: true,
                    cuts: false,
                    forgets: true,
                    config_agree: true,
                    config_disagree: true,
                    config_majority: true,
                    steady: 0,
                    retire: None,
                    invs: PlacementInvs {
                        no_conflicting_acks: true,
                        ..NO_P_INVS
                    },
                    sym_perms: Vec::new(),
                })
            },
        },
        // (the same across {a, b, c} becoming {b, c, d}: variant 0 acknowledged on {a, b}, variant 1 on {c, d}, d new and empty and c not yet repaired. Found by the Jepsen suite's `dedup` under a membership nemesis, run 48494078260: a known limit, spec/README "A stream's nodes")
        Case {
            name: "mesh/MC_move_conflict",
            spec: "Placement",
            source_file: file!(),
            expect: Some("NoConflictingAcks"),
            nightly: false,
            run: || {
                run_placement(Placement {
                    n_nodes: 4,
                    n_batches: 2,
                    placed: [ABC, BCD, BCD],
                    max_version: 1,
                    copies: 2,
                    max_lost: 0,
                    confine: true,
                    vouch: true,
                    own_list: true,
                    recompare: true,
                    quiesce: true,
                    gained_unheard: true,
                    own_end: true,
                    joint_ack: true,
                    own_copy: true,
                    in_flight: None,
                    joint_fanout: false,
                    settle_waits: true,
                    by_rank: true,
                    joiners: 0,
                    config_unsettled: true,
                    forget_dropped: true,
                    restart_looks: true,
                    cuts: false,
                    forgets: true,
                    config_agree: true,
                    config_disagree: true,
                    config_majority: true,
                    steady: 0,
                    retire: None,
                    invs: PlacementInvs {
                        no_conflicting_acks: true,
                        ..NO_P_INVS
                    },
                    sym_perms: Vec::new(),
                })
            },
        },
        Case {
            name: "mesh/Nightly_move",
            spec: "Placement",
            source_file: file!(),
            expect: None,
            nightly: true,
            run: || {
                let placed = [ABC, CDE, CDE];
                run_placement(Placement {
                    n_nodes: 5,
                    n_batches: 2,
                    placed,
                    max_version: 1,
                    copies: 2,
                    max_lost: 0,
                    confine: true,
                    vouch: true,
                    own_list: true,
                    recompare: true,
                    quiesce: true,
                    gained_unheard: true,
                    own_end: true,
                    joint_ack: true,
                    own_copy: true,
                    in_flight: None,
                    joint_fanout: false,
                    settle_waits: true,
                    by_rank: true,
                    joiners: 0,
                    config_unsettled: true,
                    forget_dropped: true,
                    restart_looks: true,
                    cuts: false,
                    forgets: true,
                    config_agree: true,
                    config_disagree: true,
                    config_majority: true,
                    steady: 0,
                    retire: None,
                    invs: PlacementInvs {
                        acked_durable: true,
                        settled: true,
                        ..NO_P_INVS
                    },
                    sym_perms: Placement::alike_perms(5, placed),
                })
            },
        },
        // ---- End ----
        Case {
            name: "mesh/MC_end_its_nodes",
            spec: "End",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                run_placement(Placement {
                    n_nodes: 5,
                    n_batches: 2,
                    placed: [ABC, ABC, ABC],
                    max_version: 0,
                    copies: 2,
                    max_lost: 0,
                    confine: true,
                    vouch: true,
                    own_list: true,
                    recompare: true,
                    quiesce: true,
                    gained_unheard: true,
                    own_end: true,
                    joint_ack: true,
                    own_copy: true,
                    in_flight: None,
                    joint_fanout: false,
                    settle_waits: true,
                    by_rank: true,
                    joiners: 0,
                    config_unsettled: true,
                    forget_dropped: true,
                    restart_looks: true,
                    cuts: false,
                    forgets: true,
                    config_agree: true,
                    config_disagree: true,
                    config_majority: true,
                    steady: 0,
                    retire: None,
                    invs: PlacementInvs {
                        type_ok: true,
                        end: Some((ADE, true)),
                        ..NO_P_INVS
                    },
                    sym_perms: Vec::new(),
                })
            },
        },
        Case {
            name: "mesh/MC_end_passed_on",
            spec: "End",
            source_file: file!(),
            expect: Some("EndCoversAcked"),
            nightly: false,
            run: || {
                run_placement(Placement {
                    n_nodes: 5,
                    n_batches: 2,
                    placed: [ABC, ABC, ABC],
                    max_version: 0,
                    copies: 2,
                    max_lost: 0,
                    confine: true,
                    vouch: true,
                    own_list: true,
                    recompare: true,
                    quiesce: true,
                    gained_unheard: true,
                    own_end: true,
                    joint_ack: true,
                    own_copy: true,
                    in_flight: None,
                    joint_fanout: false,
                    settle_waits: true,
                    by_rank: true,
                    joiners: 0,
                    config_unsettled: true,
                    forget_dropped: true,
                    restart_looks: true,
                    cuts: false,
                    forgets: true,
                    config_agree: true,
                    config_disagree: true,
                    config_majority: true,
                    steady: 0,
                    retire: None,
                    invs: PlacementInvs {
                        end: Some((ADE, false)),
                        ..NO_P_INVS
                    },
                    sym_perms: Vec::new(),
                })
            },
        },
        // ---- Replace ----
        Case {
            name: "mesh/MC_replace",
            spec: "Replace",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                run_replace(Replace {
                    n_nodes: 4,
                    copies: 3,
                    ack: 2,
                    n_batches: 1,
                    max_version: 3,
                    max_die: 1,
                    max_down: 1,
                    max_cut: 1,
                    floor: true,
                    one: true,
                    settle: true,
                    waits: true,
                    clears_first: true,
                    looks: true,
                    waits_anew: true,
                    again: false,
                    die_any: false,
                    commit: true,
                    invs: ALL_R_INVS,
                })
            },
        },
        Case {
            name: "mesh/MC_replace_heals",
            spec: "Replace",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                run_replace_fair(Replace {
                    n_nodes: 4,
                    copies: 3,
                    ack: 2,
                    n_batches: 1,
                    max_version: 3,
                    max_die: 1,
                    max_down: 0,
                    max_cut: 0,
                    floor: true,
                    one: true,
                    settle: true,
                    waits: true,
                    clears_first: true,
                    looks: true,
                    waits_anew: true,
                    again: false,
                    die_any: false,
                    commit: true,
                    invs: NO_R_INVS,
                })
            },
        },
        Case {
            name: "mesh/MC_replace_nocommit",
            spec: "Replace",
            source_file: file!(),
            expect: Some("VersionUp"),
            nightly: false,
            run: || {
                run_replace(Replace {
                    n_nodes: 4,
                    copies: 3,
                    ack: 2,
                    n_batches: 1,
                    max_version: 2,
                    max_die: 0,
                    max_down: 0,
                    max_cut: 2,
                    floor: true,
                    one: true,
                    settle: true,
                    waits: true,
                    clears_first: true,
                    looks: true,
                    waits_anew: true,
                    again: false,
                    die_any: false,
                    commit: false,
                    invs: ReplaceInvs {
                        version_up: true,
                        ..NO_R_INVS
                    },
                })
            },
        },
        Case {
            name: "mesh/MC_replace_nofloor",
            spec: "Replace",
            source_file: file!(),
            expect: Some("FloorKept"),
            nightly: false,
            run: || {
                run_replace(Replace {
                    n_nodes: 3,
                    copies: 3,
                    ack: 2,
                    n_batches: 1,
                    max_version: 3,
                    max_die: 1,
                    max_down: 0,
                    max_cut: 0,
                    floor: false,
                    one: true,
                    settle: true,
                    waits: true,
                    clears_first: true,
                    looks: true,
                    waits_anew: true,
                    again: false,
                    die_any: false,
                    commit: true,
                    invs: ReplaceInvs {
                        floor_kept: true,
                        ..NO_R_INVS
                    },
                })
            },
        },
        Case {
            name: "mesh/MC_replace_nofloor_lost",
            spec: "Replace",
            source_file: file!(),
            expect: Some("AckedKept"),
            nightly: false,
            run: || {
                run_replace(Replace {
                    n_nodes: 3,
                    copies: 3,
                    ack: 2,
                    n_batches: 1,
                    max_version: 3,
                    max_die: 3,
                    max_down: 0,
                    max_cut: 0,
                    floor: false,
                    one: true,
                    settle: true,
                    waits: true,
                    clears_first: true,
                    looks: true,
                    waits_anew: true,
                    again: false,
                    die_any: false,
                    commit: true,
                    invs: ReplaceInvs {
                        acked_kept: true,
                        ..NO_R_INVS
                    },
                })
            },
        },
        Case {
            name: "mesh/MC_replace_noone",
            spec: "Replace",
            source_file: file!(),
            expect: Some("OneAtATime"),
            nightly: false,
            run: || {
                run_replace(Replace {
                    n_nodes: 5,
                    copies: 3,
                    ack: 2,
                    n_batches: 1,
                    max_version: 2,
                    max_die: 1,
                    max_down: 0,
                    max_cut: 1,
                    floor: true,
                    one: false,
                    settle: false,
                    waits: true,
                    clears_first: true,
                    looks: true,
                    waits_anew: true,
                    again: false,
                    die_any: false,
                    commit: true,
                    invs: ReplaceInvs {
                        one_at_a_time: true,
                        ..NO_R_INVS
                    },
                })
            },
        },
        Case {
            name: "mesh/MC_replace_nosettle",
            spec: "Replace",
            source_file: file!(),
            expect: Some("OneAtATime"),
            nightly: false,
            run: || {
                run_replace(Replace {
                    n_nodes: 5,
                    copies: 3,
                    ack: 2,
                    n_batches: 1,
                    max_version: 3,
                    max_die: 1,
                    max_down: 0,
                    max_cut: 1,
                    floor: true,
                    one: true,
                    settle: false,
                    waits: true,
                    clears_first: true,
                    looks: true,
                    waits_anew: true,
                    again: false,
                    die_any: false,
                    commit: true,
                    invs: ReplaceInvs {
                        one_at_a_time: true,
                        ..NO_R_INVS
                    },
                })
            },
        },
        Case {
            name: "mesh/MC_replace_twice",
            spec: "Replace",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                run_replace(Replace {
                    n_nodes: 5,
                    copies: 3,
                    ack: 2,
                    n_batches: 1,
                    max_version: 3,
                    max_die: 2,
                    max_down: 0,
                    max_cut: 1,
                    floor: true,
                    one: true,
                    settle: true,
                    waits: true,
                    clears_first: true,
                    looks: true,
                    waits_anew: true,
                    again: false,
                    die_any: false,
                    commit: true,
                    invs: ALL_R_INVS,
                })
            },
        },
        // a node killed before the others settled under its list (one taken out while down,
        // then another dies): they wait for it, so none settles, so none is replaced, unless
        // rule `waits`
        Case {
            name: "mesh/MC_replace_dies_unsettled",
            spec: "Replace",
            source_file: file!(),
            expect: Some("Heals"),
            nightly: false,
            run: || {
                run_replace_fair(Replace {
                    n_nodes: 4,
                    copies: 2,
                    ack: 2,
                    n_batches: 1,
                    max_version: 3,
                    max_die: 1,
                    max_down: 1,
                    max_cut: 0,
                    floor: true,
                    one: true,
                    settle: true,
                    waits: false,
                    clears_first: true,
                    looks: true,
                    waits_anew: true,
                    again: false,
                    die_any: true,
                    commit: true,
                    invs: NO_R_INVS,
                })
            },
        },
        Case {
            name: "mesh/MC_replace_heals_unsettled",
            spec: "Replace",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                run_replace_fair(Replace {
                    n_nodes: 4,
                    copies: 2,
                    ack: 2,
                    n_batches: 1,
                    max_version: 3,
                    max_die: 1,
                    max_down: 1,
                    max_cut: 0,
                    floor: true,
                    one: true,
                    settle: true,
                    waits: true,
                    clears_first: true,
                    looks: true,
                    waits_anew: true,
                    again: false,
                    die_any: true,
                    commit: true,
                    invs: NO_R_INVS,
                })
            },
        },
        // and a node replaced while the others waited for it loses no acknowledged batch
        Case {
            name: "mesh/MC_replace_unsettled",
            spec: "Replace",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                run_replace(Replace {
                    n_nodes: 4,
                    copies: 2,
                    ack: 2,
                    n_batches: 1,
                    max_version: 3,
                    max_die: 1,
                    max_down: 1,
                    max_cut: 1,
                    floor: true,
                    one: true,
                    settle: true,
                    waits: true,
                    clears_first: true,
                    looks: true,
                    waits_anew: true,
                    again: false,
                    die_any: true,
                    commit: true,
                    invs: ALL_R_INVS,
                })
            },
        },
        Case {
            name: "mesh/MC_replace_clears_after",
            spec: "Replace",
            source_file: file!(),
            expect: Some("GivenSettled"),
            nightly: false,
            run: || {
                run_replace(Replace {
                    n_nodes: 4,
                    copies: 2,
                    ack: 2,
                    n_batches: 1,
                    max_version: 3,
                    max_die: 1,
                    max_down: 1,
                    max_cut: 1,
                    floor: true,
                    one: true,
                    settle: true,
                    waits: true,
                    clears_first: false,
                    looks: true,
                    waits_anew: true,
                    again: false,
                    die_any: true,
                    commit: true,
                    invs: ReplaceInvs {
                        given_settled: true,
                        ..NO_R_INVS
                    },
                })
            },
        },
        Case {
            name: "mesh/MC_replace_waits_kept",
            spec: "Replace",
            source_file: file!(),
            expect: Some("GivenSettled"),
            nightly: false,
            run: || {
                run_replace(Replace {
                    n_nodes: 4,
                    copies: 2,
                    ack: 2,
                    n_batches: 1,
                    max_version: 3,
                    max_die: 1,
                    max_down: 1,
                    max_cut: 1,
                    floor: true,
                    one: true,
                    settle: true,
                    waits: true,
                    clears_first: true,
                    looks: true,
                    waits_anew: false,
                    again: true,
                    die_any: true,
                    commit: true,
                    invs: ReplaceInvs {
                        given_settled: true,
                        ..NO_R_INVS
                    },
                })
            },
        },
        Case {
            name: "mesh/MC_replace_given_again",
            spec: "Replace",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                run_replace(Replace {
                    n_nodes: 4,
                    copies: 2,
                    ack: 2,
                    n_batches: 1,
                    max_version: 3,
                    max_die: 1,
                    max_down: 1,
                    max_cut: 0,
                    floor: true,
                    one: true,
                    settle: true,
                    waits: true,
                    clears_first: true,
                    looks: true,
                    waits_anew: true,
                    again: true,
                    die_any: true,
                    commit: true,
                    invs: ALL_R_INVS,
                })
            },
        },
        Case {
            name: "mesh/MC_replace_unlooked",
            spec: "Replace",
            source_file: file!(),
            expect: Some("SettledHandedOff"),
            nightly: false,
            run: || {
                run_replace(Replace {
                    n_nodes: 4,
                    copies: 2,
                    ack: 2,
                    n_batches: 1,
                    max_version: 3,
                    max_die: 1,
                    max_down: 1,
                    max_cut: 1,
                    floor: true,
                    one: true,
                    settle: true,
                    waits: true,
                    clears_first: true,
                    looks: false,
                    waits_anew: true,
                    again: false,
                    die_any: true,
                    commit: true,
                    invs: ReplaceInvs {
                        settled_handed_off: true,
                        ..NO_R_INVS
                    },
                })
            },
        },
        Case {
            name: "mesh/Nightly_replace",
            spec: "Replace",
            source_file: file!(),
            expect: None,
            nightly: true,
            run: || {
                run_replace(Replace {
                    n_nodes: 4,
                    copies: 3,
                    ack: 2,
                    n_batches: 2,
                    max_version: 3,
                    max_die: 1,
                    max_down: 1,
                    max_cut: 1,
                    floor: true,
                    one: true,
                    settle: true,
                    waits: true,
                    clears_first: true,
                    looks: true,
                    waits_anew: true,
                    again: false,
                    die_any: false,
                    commit: true,
                    invs: ALL_R_INVS,
                })
            },
        },
        Case {
            name: "mesh/Nightly_replace_heals",
            spec: "Replace",
            source_file: file!(),
            expect: None,
            nightly: true,
            run: || {
                run_replace_fair(Replace {
                    n_nodes: 5,
                    copies: 3,
                    ack: 2,
                    n_batches: 1,
                    max_version: 3,
                    max_die: 1,
                    max_down: 1,
                    max_cut: 0,
                    floor: true,
                    one: true,
                    settle: true,
                    waits: true,
                    clears_first: true,
                    looks: true,
                    waits_anew: true,
                    again: false,
                    die_any: false,
                    commit: true,
                    invs: NO_R_INVS,
                })
            },
        },
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Why: the configs of a writer's reused identity across a move give their outcomes, over
    /// the spaces spec/README states (the `pr` run checks every config; here a change to the
    /// model's reserve or vouch rules that turns one green or red, or reaches other states,
    /// fails a test too, as the mutants of an earlier change found nothing else did). And a config without
    /// the invariant keeps its space: the reserve rule's old guard is still its own.
    #[test]
    fn the_conflict_configs_give_their_outcomes() {
        let pinned = [
            ("mesh/MC_conflict_unmoved", 23_331),
            ("mesh/MC_move_conflict", 363_792),
            ("mesh/MC_move_back", 483_251),
        ];
        for (name, states) in pinned {
            let c = cases().into_iter().find(|c| c.name == name).unwrap();
            let r = (c.run)();
            assert_eq!((r.violated, r.distinct), (c.expect, states), "{name}");
        }
    }

    /// Why (Placement rule `list_at_ack`): an append acknowledged by the lists its node goes by
    /// at the ack holds, over the space spec/README states, and by those it began with alone
    /// fails (the `pr` run checks the same; here a mutant of the append in flight fails a test too).
    #[test]
    fn the_in_flight_configs_give_their_outcomes() {
        let run = |name: &str| {
            let c = cases().into_iter().find(|c| c.name == name).unwrap();
            ((c.run)(), c.expect)
        };
        let (on, want) = run("mesh/MC_move_in_flight");
        assert_eq!((on.violated, on.distinct, want), (None, 3_083_000, None));
        let (off, want) = run("mesh/MC_move_in_flight_as_begun");
        let fails = Some("EndCoversAckedMoved");
        assert_eq!((off.violated, want), (fails, fails));
    }

    /// Why (Placement rule `config_agree`): a joiner on its config's list holds, over
    /// the space spec/README states, while each rule's switch turned off fails
    /// `EndCoversAckedMoved` (the `pr` run checks the same; here a mutant of `agrees`, which
    /// the mutants of an earlier change found no test ran, fails a test too).
    #[test]
    fn the_join_configs_give_their_outcomes() {
        let run = |name: &str| {
            let c = cases().into_iter().find(|c| c.name == name).unwrap();
            ((c.run)(), c.expect)
        };
        let (on, want) = run("mesh/MC_move_join_three");
        assert_eq!((on.violated, on.distinct, want), (None, 1_010_814, None));
        for off in [
            "mesh/MC_move_join_three_alone",
            "mesh/MC_move_join_unagreed",
            "mesh/MC_move_join_two_agreed",
        ] {
            let (r, want) = run(off);
            let fails = Some("EndCoversAckedMoved");
            assert_eq!((r.violated, want), (fails, fails), "{off}");
        }
    }

    /// Why: what a node heard its config's list agree on (`agreed`) is of that list alone, and a
    /// node that takes another drops it in that step, by itself (Learn) or from its peers (Look):
    /// else one that loses its disk, back on its config's list, would have it still, in a search
    /// that goes on from the state as made.
    #[test]
    fn a_node_that_takes_a_list_drops_what_it_heard_agree_on_its_config_s() {
        let m = move_fanout(1);
        let mut s = m.init()[0];
        s.latest = 1;
        s.ver[0] = 1;
        s.agreed = 0b1110;
        s.looked = 0b1101; // (b has not looked since it started)
        let mut out = Vec::new();
        m.next(&s, &mut out);
        let took = |t: &&PlacementState| t.ver[1] == 1;
        assert!(out.iter().filter(took).count() == 2, "Learn and Look");
        for t in out.iter().filter(took) {
            assert_eq!(t.agreed, 0b1100, "{t:?}");
        }
    }

    /// Why: a node acknowledges a batch (`Placement::acks`, `Node::append_waiting`'s count) only
    /// with its own copy among `copies` of the stream's nodes by its list, by each list since it
    /// settled too (`joint_ack`), and once it looked (`restart_looks`). The configs that turn
    /// each off reach states these rules alone tell apart; here each is a state of its own.
    #[test]
    fn a_node_acknowledges_only_by_every_rule_of_acks() {
        let m = move_fanout(1);
        let mut s = m.init()[0];
        // a, on {a, b}: a and b hold it
        s.conf[0] = AB;
        assert!(m.acks(&s, 0, 0));
        let mut t = s;
        t.looked &= !1; // (not looked since it started)
        assert!(!m.acks(&t, 0, 0));
        // (on a list of three, two copies without a's own: not acknowledged by a)
        let mut three = move_fanout(1);
        three.placed = [ABC, CD, CD];
        let mut t = s;
        t.conf[0] = 0b110;
        assert!(!three.acks(&t, 0, 0));
        t.conf[0] = 0b011;
        assert!(three.acks(&t, 0, 0));
        // c, on {c, d} since {a, b}: by its list, and by the one before too
        s.latest = 1;
        s.ver[2] = 1;
        s.conf[0] = CD;
        assert!(!m.acks(&s, 2, 0), "none of {{a, b}} holds it");
        s.conf[0] = CD | AB;
        assert!(m.acks(&s, 2, 0));
    }

    /// Why (`fan_of`): an append in flight counts by the lists its node went by as it began,
    /// whichever node, list and lists before it: by others the configs hold, or fail, all the same.
    #[test]
    fn an_append_in_flight_counts_by_the_lists_it_began_with() {
        let mut m = in_flight_move(false, false);
        m.placed = [AB, CD, 0b0110];
        for n in 0..4 {
            for (base, ver) in (0..3u8).flat_map(|v| (0..=v).map(move |b| (b, v))) {
                let mut s = m.init()[0];
                (s.base[n], s.ver[n]) = (base, ver);
                s.fan[0] = Placement::fan_of(&s, n);
                // (it ends with its own node, and with no other)
                for stops in 0..4 {
                    let mut t = s;
                    Placement::fans_end(&mut t, stops);
                    assert_eq!(t.fan[0] == 0, stops == n, "node {n}, lists {base}..={ver}");
                }
                // (its node goes by others since)
                (s.base[n], s.ver[n]) = (2 - base, 2 - ver);
                for conf in 0..16u8 {
                    s.conf[0] = conf;
                    let on = |v: u8| (conf & m.placed[v as usize]).count_ones() >= 2;
                    let want = conf & (1 << n) != 0 && (base..=ver).all(on);
                    let rule = InFlight { list_at_ack: false };
                    let got = m.acks_in_flight(&s, 0, rule);
                    assert_eq!(got, want, "node {n}, lists {base}..={ver}, on {conf:04b}");
                }
            }
        }
    }

    /// Why (`AcksDuringMove`, rule `joint_fanout`): the check says a move under way stalls
    /// only when no node could acknowledge, and is silent outside a move; a node takes a batch
    /// by a list since it settled only when such a list places it.
    #[test]
    fn a_move_under_way_is_checked_to_take_each_batch() {
        let on = move_fanout(2);
        let mut off = move_fanout(2);
        off.joint_fanout = false;
        let mut s = on.init()[0];
        s.latest = 1;
        s.ver = [1; MAX_P_NODES];
        // (a and b by the list before, c and d by theirs)
        assert!(on.accepts(&s, 0) && on.accepts(&s, 2) && !off.accepts(&s, 0));
        let mut gone = s;
        (gone.base[0], gone.ver[0]) = (1, 2); // (no list since 1 places a)
        assert!(!on.accepts(&gone, 0));
        assert!(on.acks_while_moving(&s));
        assert!(!off.acks_while_moving(&s), "{{a, b}} never take it");
        let mut t = s;
        t.acked = 0b11;
        assert!(off.acks_while_moving(&t), "each batch acknowledged");
        t.acked = 0b01;
        assert!(!off.acks_while_moving(&t), "batch 1 is not");
        // (no move under way: nothing to check)
        for f in [
            |t: &mut PlacementState| t.up &= !1,
            |t: &mut PlacementState| t.cut = 1,
            |t: &mut PlacementState| t.lost = 1,
            |t: &mut PlacementState| t.ver[3] = 0,
            |t: &mut PlacementState| t.base[0] = 1,
        ] {
            let mut t = s;
            f(&mut t);
            assert!(off.acks_while_moving(&t));
        }
        // (variants: a node holding one takes not the other)
        let mut v = move_fanout(2);
        v.invs.no_conflicting_acks = true;
        assert!(v.acks_while_moving(&s));
        let mut t = s;
        (t.has, t.acked) = ([0b10; MAX_P_NODES], 0b10);
        assert!(!v.acks_while_moving(&t), "every node holds batch 1");
        let mut t = s;
        t.acked = 0b01;
        (t.has[0], t.has[1]) = (0b10, 0b10); // (unvouched: a recompare)
        assert!(v.acks_while_moving(&t), "a and b vouch for batch 1 again");
    }

    /// Why (Placement's Again): a node that holds a batch vouches for it once more after a
    /// recompare dropped its vouch, and only one that holds it does.
    #[test]
    fn a_node_vouches_again_only_for_a_batch_it_holds() {
        let m = move_fanout(1);
        let mut s = m.init()[0];
        s.has[0] = 1;
        let again = |s: &PlacementState, n: usize| {
            let mut out = Vec::new();
            m.next(s, &mut out);
            let mut t = *s;
            t.conf[0] |= 1 << n;
            t != *s && out.contains(&t)
        };
        assert!(again(&s, 0));
        assert!(!again(&s, 1), "b holds nothing");
        s.conf[0] = 1;
        let mut out = Vec::new();
        m.next(&s, &mut out);
        assert!(!out.contains(&s), "a vouches already");
    }

    /// Why (Placement rule `joint_fanout`): a stream moved wholly to new nodes takes writes
    /// throughout the move, over the space spec/README states, and each rule a node
    /// acknowledges by (`Placement::acks`) fails its config turned off. The `pr` run checks the
    /// same; here a mutant of `acks`, `accepts` or `AcksDuringMove`, which the joint fan-out's
    /// mutants found no test ran, fails a test too.
    #[test]
    fn the_fanout_configs_give_their_outcomes() {
        let run = |name: &str| {
            let c = cases().into_iter().find(|c| c.name == name).unwrap();
            ((c.run)(), c.expect)
        };
        let (on, want) = run("mesh/MC_move_fanout");
        assert_eq!((on.violated, on.distinct, want), (None, 321_643, None));
        // (what it holds is checked: a config that checks nothing holds too)
        for m in [move_fanout(1), move_fanout(2)] {
            let i = m.invs;
            assert!(i.end_moved && i.acked_durable && i.settled && i.acks_moving);
        }
        for off in [
            "mesh/MC_move_fanout_newest_only",
            "mesh/MC_move_end_single_ack",
            "mesh/MC_move_end_no_look",
        ] {
            let (r, want) = run(off);
            assert!(r.violated.is_some() && r.violated == want, "{off}: {r:?}");
        }
    }

    /// Why (Replace rule `waits`): with it off, a node that dies before the others settled
    /// holds them unsettled and nothing heals; with it on, the cluster heals, over the space
    /// spec/README states (a change to `waits_only` or to when a node may die changes it).
    /// The `pr` run checks the same; here a mutant of the rule fails a test too.
    #[test]
    fn the_unsettled_replace_configs_give_their_outcomes() {
        let run = |name: &str| {
            let c = cases().into_iter().find(|c| c.name == name).unwrap();
            ((c.run)(), c.expect)
        };
        let (off, want) = run("mesh/MC_replace_dies_unsettled");
        assert_eq!((off.violated, want), (Some("Heals"), Some("Heals")));
        let (on, want) = run("mesh/MC_replace_heals_unsettled");
        assert_eq!((on.violated, want), (None, None));
        assert_eq!(on.distinct, 357_358);
    }

    /// Why (Replace rule `clears_first`): with it off, a list is given though a node that stays
    /// has not settled.
    #[test]
    fn a_settled_flag_cleared_after_the_list_gives_its_outcome() {
        let name = "mesh/MC_replace_clears_after";
        let c = cases().into_iter().find(|c| c.name == name).unwrap();
        let r = (c.run)();
        assert_eq!(
            (r.violated, c.expect),
            (Some("GivenSettled"), Some("GivenSettled"))
        );
        assert_eq!(r.distinct, 55_897);
    }

    /// Why (Replace, `SettledHandedOff`): whichever node it is that settled with what is not its
    /// own in hand, the check says so.
    #[test]
    fn any_node_that_settled_with_what_is_not_its_own_is_seen() {
        let m = Replace {
            n_nodes: 4,
            copies: 2,
            ack: 2,
            n_batches: 1,
            max_version: 3,
            max_die: 0,
            max_down: 0,
            max_cut: 0,
            floor: true,
            one: true,
            settle: true,
            waits: true,
            clears_first: true,
            looks: true,
            waits_anew: true,
            again: false,
            die_any: false,
            commit: true,
            invs: ALL_R_INVS,
        };
        for n in 0..4 {
            let mut s = m.init().remove(0);
            // (n goes by a list that leaves it out)
            s.cur[n] = pack_cur(2, 0b1111 & !(1 << n));
            assert_eq!(m.check_inv(&s, true), Ok(()), "node {n} holds nothing");
            s.has[0] = 1 << n;
            assert_eq!(m.check_inv(&s, true), Err("SettledHandedOff"), "node {n}");
            s.settled &= !(1 << n);
            assert_eq!(m.check_inv(&s, true), Ok(()), "node {n} has not settled");
        }
    }

    /// Why (Replace rule `waits_anew`, Placement rule `by_rank`): with either off, a list is given,
    /// or a node settles, by what was said of another list.
    #[test]
    fn what_is_said_of_another_list_gives_its_outcome() {
        for (name, fails, states) in [
            ("mesh/MC_replace_waits_kept", "GivenSettled", 927_920),
            (
                "mesh/MC_move_end_one_version",
                "EndCoversAckedMoved",
                2_287_046,
            ),
        ] {
            let c = cases().into_iter().find(|c| c.name == name).unwrap();
            let r = (c.run)();
            assert_eq!((r.violated, c.expect), (Some(fails), Some(fails)), "{name}");
            assert_eq!(r.distinct, states, "{name}");
        }
    }

    /// Why (Replace rule `looks`): with it off, a node settles with what its list takes from it
    /// still in hand.
    #[test]
    fn a_node_that_settles_unlooked_gives_its_outcome() {
        let name = "mesh/MC_replace_unlooked";
        let c = cases().into_iter().find(|c| c.name == name).unwrap();
        let r = (c.run)();
        assert_eq!(
            (r.violated, c.expect),
            (Some("SettledHandedOff"), Some("SettledHandedOff"))
        );
        assert_eq!(r.distinct, 18_796);
    }

    /// Why (`own_copy` off, `joint_ack`): an acknowledgement at any `copies` of the nodes holds over the spaces
    /// spec/README states, and fails where a config says so (the `pr` run checks the same; here a
    /// mutant of the model fails a test too).
    #[test]
    fn the_any_copies_configs_give_their_outcomes() {
        assert_eq!(any_copies_cases().len(), 5);
        for (name, states) in [
            ("mesh/MC_any_move_lostdisk", 756_436),
            ("mesh/MC_any_move_end", 5_433_148),
            ("mesh/MC_any_move_fanout", 321_643),
            ("mesh/MC_any_move_single_ack", 0),
        ] {
            let c = cases().into_iter().find(|c| c.name == name).unwrap();
            let r = (c.run)();
            assert_eq!(r.violated, c.expect, "{name}");
            if c.expect.is_none() {
                assert_eq!(r.distinct, states, "{name}");
            }
        }
    }

    /// Why (Placement rule `whole_look`): with it off, a node taken away once it says it settled
    /// takes the only copy of an acknowledged batch with it; with it on, every node that settles
    /// has given what it leaves, over the space spec/README states. The `pr` run checks the
    /// same; here a mutant of the rule or of `Retire` fails a test too.
    #[test]
    fn a_node_retired_once_settled_gives_its_outcome() {
        let run = |name: &str| {
            let c = cases().into_iter().find(|c| c.name == name).unwrap();
            ((c.run)(), c.expect)
        };
        let (off, want) = run("mesh/MC_move_retire_unread");
        assert_eq!(
            (off.violated, want),
            (Some("AckedDurable"), Some("AckedDurable"))
        );
        let (on, want) = run("mesh/MC_move_retire");
        assert_eq!((on.violated, on.distinct, want), (None, 2_203_163, None));
    }

    /// Why: the steps of a node that leaves a stream, one by one. The configs say what the rules
    /// are for; a step that does a little less than its rule leaves some of their outcomes as
    /// they are (a copy of the node's own append taken for a peer's, a crash that keeps a mark).
    #[test]
    fn a_leaving_nodes_steps_each_follow_their_rule() {
        let model = |rules: LookRules| Placement {
            n_batches: 2,
            placed: [AB, CD, CD],
            quiesce: false,
            vouch: false,
            joint_fanout: true,
            in_flight: Some(InFlight { list_at_ack: true }),
            retire: Some(rules),
            invs: NO_P_INVS,
            sym_perms: Vec::new(),
            ..move_fanout(1)
        };
        let step = |m: &Placement, s: &PlacementState, is: &dyn Fn(&PlacementState) -> bool| {
            let mut out = Vec::new();
            m.next(s, &mut out);
            let mut found = out.into_iter().filter(is);
            let one = found.next();
            assert!(found.next().is_none(), "one step at most");
            one
        };
        let on = model(LOOK);
        // node 0 took the list that leaves the stream to others
        let mut left = on.init()[0];
        (left.latest, left.ver[0]) = (1, 1);

        // Reserve: only without `puts_back` is the stream noted here, and at no node it is on
        let as_admitted = model(LookRules {
            puts_back: false,
            ..LOOK
        });
        for (m, n, leaving) in [(&on, 0, 0), (&as_admitted, 0, 1), (&as_admitted, 1, 0)] {
            let s = step(m, &left, &|s| s.pend[n] == 1).unwrap();
            assert_eq!(s.leaving, leaving, "node {n}");
        }

        // Durable: a peer's copy is put back, or, once settled, confirmed to no one; the copy of
        // an append of the node's own (`fan` 1 to 9 is node 0's) is neither
        for fan in 0..=36 {
            let own = (1..=9).contains(&fan);
            for settled in [false, true] {
                let mut s = left;
                (s.pend[0], s.fan[0], s.base[0]) = (1, fan, u8::from(settled));
                let s = step(&on, &s, &|s| s.up & 1 != 0 && s.has[0] == 1).unwrap();
                let want = (u8::from(!own && !settled), u8::from(own || !settled));
                assert_eq!((s.leaving, s.conf[0]), want, "fan {fan}, settled {settled}");
            }
        }

        // Release: of a stream the node knows it leaves, off that list before or after
        let mut holds = left;
        holds.has[0] = 1;
        let released = |s: &PlacementState| s.up & 1 != 0 && s.has[0] == 0;
        assert!(step(&on, &holds, &released).is_none());
        holds.leaving = 0b01;
        let s = step(&on, &holds, &released).unwrap();
        assert_eq!((s.leaving, s.gave), (0, 0));
        let forgets_after = model(LookRules {
            forgets_at_once: false,
            ..LOOK
        });
        let s = step(&forgets_after, &holds, &released).unwrap();
        assert_eq!((s.leaving, s.gave), (0b01, 0b01));

        // Crash and Learn: the node's marks go, the others' stay
        let mut marked = left;
        (marked.seen, marked.leaving, marked.gave) = (0b11, 0b11, 0b11);
        let s = step(&on, &marked, &|s| s.up & 1 == 0).unwrap();
        assert_eq!((s.seen, s.leaving, s.gave), (0b10, 0b10, 0b10));
        let s = step(&on, &marked, &|s| s.ver[1] == 1).unwrap();
        assert_eq!(s.seen, 0b01);
    }

    /// Why (Placement rules `puts_back`, `refuses_settled`, `list_at_ack`, `forgets_at_once`):
    /// `mesh/MC_move_retire` and, with two batches, `mesh/MC_move_retire_two` hold by them; without
    /// any one they do not.
    #[test]
    fn a_write_a_settle_does_not_wait_for_gives_its_outcome() {
        for name in [
            "mesh/MC_move_write_as_admitted",
            "mesh/MC_move_write_settled",
            "mesh/MC_move_retire_begun",
            "mesh/MC_move_write_forgotten",
        ] {
            let c = cases().into_iter().find(|c| c.name == name).unwrap();
            let r = (c.run)();
            let want = Some("AckedDurable");
            assert_eq!((r.violated, c.expect), (want, want), "{name}");
        }
    }
}
