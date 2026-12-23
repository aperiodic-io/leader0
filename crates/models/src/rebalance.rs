//! Streams that move several at once, within a budget (`Rebalance`), and a node replaced empty
//! that fetches disjoint parts of its streams from its peers at once (`Rebuild`). Modelled before
//! the code: as built, `Node::hand_off` moves one stream at a time and `Node::follow_peers`
//! follows one peer after another, a log a request.

use crate::checker::{Case, FairModel, Model, check_liveness, check_safety};

fn has(set: u8, i: usize) -> bool {
    set & (1 << i) != 0
}

// ---------------------------------------------------------------------------
// Rebalance
// ---------------------------------------------------------------------------

const STREAMS: usize = 3;
/// The newest list: 0 has every stream on the giver, 1 moves them all off it, 2 gives stream 0
/// back.
const NEWEST: u8 = 2;
/// Hand-offs that fail, at most.
const FAILS: u8 = 2;

/// One node (the giver) that a list takes three streams from, each to a node of its own (its
/// taker); each stream's other node keeps it throughout and is not modelled. A stream has two
/// batches: the first is there from the start, the second a client's, taken while the stream moves.
///
/// Each node learns a list in its own time: the giver, and each taker (`Learn`).
///
/// `Start(s)` is `hand_off_stream`'s look at what the giver holds; `Hand(s)` its `Lacks`, the
/// batches and the taker's vouch; `Release(s)` its end under the lock no list is adopted under;
/// `Fail(s)` a peer that did not answer; `Checkpoint` and `Settle` are `Node::hand_off`'s
/// checkpoint and `Node::record_handed_off` after it; `Crash` drops what is in flight, and what
/// was given up since the checkpoint is back.
///
/// `Back` and `Return` are the taker's own hand-off of the stream a list gave back: the giver
/// vouches, and the taker gives it up.
///
/// Invariants: `StreamKept` (a batch the giver took is on the giver or the taker),
/// `WithinBudget` (no more streams move at once than the budget), `SettledHandedOff` (a giver
/// that settled holds nothing of a stream not its own), and `Moves` (`<>[]` settled under the
/// newest list).
///
/// Rules, a switch each:
/// - `under_list`: a stream is given up only under the list its hand-off began under
///   (`StreamKept`: a list gave the stream back meanwhile, and the giver and the taker each give
///   it up for the other's copy).
/// - `as_found`: and only if the giver holds what it held as the hand-off began (`StreamKept`).
/// - `budgeted`: a hand-off starts only while fewer than the budget run (`WithinBudget`).
/// - `returns`: one that fails, or whose stream the list gave back, returns its room. Off: the room leaks and the move
///   stops (`Moves`).
/// - `all_gone`: the giver settles once it holds nothing that is not its own. Off: whatever it
///   still holds (`SettledHandedOff`).
/// - `own_list`: a node vouches only for a stream its own list gives it (`Control::Lacks`
///   refuses the others). Off: a giver not yet told that a stream is its own again vouches for
///   it, and gives it up by the list it still goes by (`StreamKept`).
/// - `checkpointed`: the giver settles once a checkpoint covers what it gave up. Off: a crash
///   after brings a stream back on a node that will not look for it (`SettledHandedOff`).
/// - `drained`: and once each batch it let in of a stream not its own is stored (`Admit`, then `Store`: `replicate` and an
///   append look whether the stream is the node's, and then write). Off: a batch let in by a list
///   before is stored on a node that settled (`SettledHandedOff`).
/// - `closes`: and once it took no more of them (`Close`: `Node::close`), till it settles, or a
///   hand-off fails or a list comes and it takes them again. Off: with writes that keep coming
///   (`repeats`: a batch of a stream given up is followed by another), each puts a stream back in
///   hand before the settle, for good (`Moves`).
struct Rebalance {
    budget: u8,
    under_list: bool,
    as_found: bool,
    budgeted: bool,
    returns: bool,
    all_gone: bool,
    own_list: bool,
    checkpointed: bool,
    drained: bool,
    closes: bool,
    /// The clients of stream 1 write on: once the giver gave it up, another batch comes.
    repeats: bool,
}

/// The bit of the weakly fair action `kind` of stream, or peer, `i`: three of each at most.
fn fair(kind: usize, i: usize) -> u64 {
    1 << (3 * kind + i)
}

/// A stream's hand-off: the list it began under, what the giver held (a bit per batch), and
/// whether the taker vouched for that.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct Move {
    under: u8,
    found: u8,
    vouched: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct RebalanceState {
    /// The list the giver goes by, and each stream's taker.
    list: u8,
    told: [u8; STREAMS],
    settled: bool,
    /// The giver takes no batch by a list before its own (`Node::settling`).
    closed: bool,
    /// The batches of each stream on the giver, on its taker, and taken by the giver at all.
    giver: [u8; STREAMS],
    taker: [u8; STREAMS],
    took: [u8; STREAMS],
    /// The streams the giver let a client's batch in of, and has not stored it yet (a bit each).
    arriving: u8,
    /// What the giver gave up of each stream since its last checkpoint.
    since: [u8; STREAMS],
    moving: [Option<Move>; STREAMS],
    /// The giver vouched for all the taker holds of stream 0, given back.
    back: bool,
    /// Hand-offs whose room is taken, those that failed and never returned it included.
    room: u8,
    crashes: u8,
    fails: u8,
}

/// Whether list `list` has stream `s` on the giver, and not on its taker.
fn mine(list: u8, s: usize) -> bool {
    list == 0 || list == 2 && s == 0
}

impl Rebalance {
    /// The steps, each with the bit of its weakly fair action.
    fn steps(&self, s: &RebalanceState, mut push: impl FnMut(RebalanceState, u64)) {
        // List: the next one is adopted
        if s.list < NEWEST {
            let mut ns = *s;
            ns.list += 1;
            (ns.settled, ns.closed) = (false, false);
            push(ns, fair(0, 0));
        }
        // Crash
        if s.crashes == 0 {
            push(
                RebalanceState {
                    giver: std::array::from_fn(|i| s.giver[i] | s.since[i]),
                    since: [0; STREAMS],
                    moving: [None; STREAMS],
                    arriving: 0,
                    closed: false,
                    room: 0,
                    crashes: 1,
                    ..*s
                },
                0,
            );
        }
        // Checkpoint
        if s.since != [0; STREAMS] {
            let since = [0; STREAMS];
            push(RebalanceState { since, ..*s }, fair(6, 0));
        }
        for i in 0..STREAMS {
            // Learn: a taker, before the giver or after it (list 2 says of the other streams what
            // list 1 does: their takers are done with 1)
            if s.told[i] < if i == 0 { NEWEST } else { 1 } {
                let mut ns = *s;
                ns.told[i] += 1;
                push(ns, fair(3, i));
            }
            let end = |ns: &mut RebalanceState, back: bool| {
                ns.moving[i] = None;
                ns.room -= back as u8;
            };
            // Admit: a client's batch, while the giver is one of the stream's nodes by its list,
            // or by one since it settled (`Node::takes`)
            if (!s.settled && !s.closed || mine(s.list, i))
                && !has(s.took[i], 1)
                && !has(s.arriving, i)
            {
                let mut ns = *s;
                ns.arriving |= 1 << i;
                push(ns, 0);
            }
            // Store: that batch, whatever list the giver goes by now
            if has(s.arriving, i) {
                let mut ns = *s;
                ns.arriving &= !(1 << i);
                ns.giver[i] |= 2;
                ns.took[i] |= 2;
                push(ns, fair(7, i));
            }
            match s.moving[i] {
                // Start
                None if !mine(s.list, i) && s.giver[i] != 0 => {
                    if self.budgeted && s.room >= self.budget {
                        continue;
                    }
                    let mut ns = *s;
                    ns.moving[i] = Some(Move {
                        under: s.list,
                        found: s.giver[i],
                        vouched: false,
                    });
                    ns.room += 1;
                    push(ns, fair(1, i));
                }
                None => {}
                Some(m) => {
                    let mut ns = *s;
                    if !m.vouched {
                        // Hand
                        if mine(s.list, i) {
                            end(&mut ns, self.returns);
                        } else if !self.own_list || !mine(s.told[i], i) {
                            ns.taker[i] |= m.found;
                            ns.moving[i] = Some(Move { vouched: true, ..m });
                        }
                    } else {
                        // Release
                        let gives = (!self.under_list || m.under == s.list && !mine(s.list, i))
                            && (!self.as_found || m.found == s.giver[i]);
                        if gives {
                            ns.since[i] |= s.giver[i];
                            ns.giver[i] = 0;
                            if self.repeats && i == 1 {
                                (ns.took[i], ns.taker[i]) = (1, ns.taker[i] & 1);
                            }
                        }
                        end(&mut ns, true);
                    }
                    if ns != *s {
                        push(ns, fair(2, i));
                    }
                    // Fail
                    if s.fails < FAILS {
                        let mut ns = *s;
                        end(&mut ns, self.returns);
                        ns.closed = false;
                        ns.fails += 1;
                        push(ns, 0);
                    }
                }
            }
        }
        // Back (repair, then the giver's vouch), Return
        let vouches = !self.own_list || mine(s.list, 0);
        if s.told[0] == NEWEST && s.taker[0] != 0 && (vouches || s.back) {
            let mut ns = *s;
            if !s.back {
                ns.giver[0] |= s.taker[0];
                ns.back = true;
            } else {
                ns.taker[0] = 0;
                ns.back = false;
            }
            push(ns, fair(5, 0));
        }
        // Close
        if self.closes && !s.settled && !s.closed {
            push(RebalanceState { closed: true, ..*s }, fair(8, 0));
        }
        // Settle
        let gone = !self.all_gone || (0..STREAMS).all(|i| mine(s.list, i) || s.giver[i] == 0);
        let covered = !self.checkpointed || s.since == [0; STREAMS];
        let stored = !self.drained || (0..STREAMS).all(|i| mine(s.list, i) || !has(s.arriving, i));
        if !s.settled
            && gone
            && covered
            && stored
            && (s.closed || !self.closes)
            && s.moving.iter().all(Option::is_none)
        {
            push(
                RebalanceState {
                    settled: true,
                    closed: false,
                    ..*s
                },
                fair(4, 0),
            );
        }
    }
}

impl Model for Rebalance {
    type State = RebalanceState;

    fn init(&self) -> Vec<RebalanceState> {
        vec![RebalanceState {
            list: 0,
            told: [0; STREAMS],
            settled: true,
            closed: false,
            giver: [1; STREAMS],
            taker: [0; STREAMS],
            took: [1; STREAMS],
            arriving: 0,
            since: [0; STREAMS],
            moving: [None; STREAMS],
            back: false,
            room: 0,
            crashes: 0,
            fails: 0,
        }]
    }

    fn next(&self, s: &RebalanceState, out: &mut Vec<RebalanceState>) {
        self.steps(s, |ns, _| out.push(ns));
    }

    fn check_inv(&self, s: &RebalanceState, _has_next: bool) -> Result<(), &'static str> {
        for i in 0..STREAMS {
            if s.took[i] & !(s.giver[i] | s.taker[i]) != 0 {
                return Err("StreamKept");
            }
            if s.settled && !mine(s.list, i) && s.giver[i] != 0 {
                return Err("SettledHandedOff");
            }
        }
        let running = s.moving.iter().flatten().count();
        match running > self.budget as usize {
            true => Err("WithinBudget"),
            false => Ok(()),
        }
    }
}

impl FairModel for Rebalance {
    fn property_name(&self) -> &'static str {
        "Moves"
    }

    fn num_fair_actions(&self) -> usize {
        fair(9, 0).trailing_zeros() as usize
    }

    fn next_fair(&self, s: &RebalanceState, out: &mut Vec<(RebalanceState, u64)>) {
        self.steps(s, |ns, fair| out.push((ns, fair)));
    }

    fn goal(&self, s: &RebalanceState) -> bool {
        s.settled && s.list == NEWEST
    }
}

// ---------------------------------------------------------------------------
// Rebuild
// ---------------------------------------------------------------------------

const LOGS: usize = 2;
const PEERS: usize = 2;
/// The batches a log grows to.
const LONG: u8 = 2;

/// A node replaced empty, and two peers that hold the same two logs, each up to its own end; the
/// batches of a log are numbered from 0, and an answer holds one.
///
/// `Ask(p)` is `Control::Inventory`: the peer names its logs and how far it holds each.
/// `Request(p)` is a part of a log asked of peer `p` (`Control::FetchLogs`, to build): the first
/// batch the node lacks that `p` named and no request under way is for (a claim). `Answer(p)`
/// is what `p` holds of it then, perhaps nothing; `Lost(p)` a peer that is down. Parts come in
/// any order, so the node may hold a batch and lack the one before. `Sync` is the group commit of
/// what was fetched; `Follow(p)` is `save_cursor`: the node will not ask `p` about what it named
/// again. Of the faults each happens once at most: a peer dies for good (`Die`); a peer
/// restarts without its unsynced tail (`Cut`, write caching: `Node::repair_peer`); the node
/// crashes and loses what no commit covered (`Crash`; one that loses its positions as well adds
/// no state).
///
/// Invariants: `FollowedHeld` (every batch a peer named to a node that followed it is on the
/// node's disk), and `Rebuilt` (`<>[]` every peer that is up is followed).
///
/// Rules, a switch each:
/// - `by_held`: a peer is followed once the node holds all it named, whichever peer each batch
///   came from. Off: once a part of every log it named was answered, by any peer
///   (`FollowedHeld`: the part was not the whole).
/// - `no_hole`: every batch it named, and not the last of each log (`FollowedHeld`: parts come in
///   any order).
/// - `durable_first`: and holds them on disk (`FollowedHeld`: a crash then loses them, and nothing
///   asks for them again).
/// - `reassign`: a batch goes to any peer that named it, so another takes over one whose peer
///   died. Off: the lower peer serves what it named, up or not (`Rebuilt`).
/// - `released`: a request whose peer is down gives its claim up (`Rebuilt`).
/// - `reincarnated`: a peer that restarts is asked again from the start: what it named under its
///   last incarnation says nothing. Off: the node waits for a batch no node has (`Rebuilt`).
struct Rebuild {
    by_held: bool,
    no_hole: bool,
    durable_first: bool,
    reassign: bool,
    released: bool,
    reincarnated: bool,
}

/// How far a peer holds each log.
type Ends = [u8; LOGS];

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct RebuildState {
    /// How far each peer holds each log, and how far it said it does (None: not asked).
    peer: [Ends; PEERS],
    named: [Option<Ends>; PEERS],
    /// The batches the node holds, and those on its disk (a bit each, `batch`).
    held: u8,
    disk: u8,
    /// The batch each peer was asked for, and the logs a peer answered a part of since the last
    /// peer named its logs (a bit per log).
    asked: [Option<u8>; PEERS],
    answered: u8,
    followed: [Option<Ends>; PEERS],
    up: u8,
    /// The faults that happened: Die, Cut, Crash (a bit each).
    faults: u8,
}

fn batch(log: usize, seq: u8) -> usize {
    log * LONG as usize + seq as usize
}

/// The batches of logs that go as far as `ends`.
fn all_of(ends: &Ends) -> u8 {
    (0..LOGS).fold(0, |m, l| m | ((1 << ends[l]) - 1) << batch(l, 0))
}

/// The last batch of each log that goes as far as `ends`.
fn last_of(ends: &Ends) -> u8 {
    (0..LOGS)
        .filter(|&l| ends[l] > 0)
        .fold(0, |m, l| m | 1 << batch(l, ends[l] - 1))
}

impl Rebuild {
    /// Peer `p` may be asked for batch `b` now.
    fn may_ask(&self, s: &RebuildState, p: usize, b: usize) -> bool {
        let named = |q: usize| s.named[q].is_some_and(|n| has(all_of(&n), b));
        let claimed = s.asked.iter().flatten().any(|&a| a as usize == b);
        let free = has(s.up, p) && s.asked[p].is_none() && !claimed;
        free && named(p) && !has(s.held, b) && (self.reassign || !(0..p).any(named))
    }

    fn follows(&self, s: &RebuildState, n: &Ends) -> bool {
        let on = if self.durable_first { s.disk } else { s.held };
        if !self.by_held {
            // (what was answered is on disk: the gap is that a part is not the whole)
            return (0..LOGS).all(|l| n[l] == 0 || has(s.answered, l)) && s.disk == s.held;
        }
        let need = if self.no_hole { all_of(n) } else { last_of(n) };
        need & !on == 0
    }

    fn steps(&self, s: &RebuildState, mut push: impl FnMut(RebuildState, u64)) {
        let fault = |f: usize| !has(s.faults, f);
        for p in 0..PEERS {
            // Ask, while there is something it did not name
            if has(s.up, p) && s.named[p].is_none() && s.followed[p] != Some(s.peer[p]) {
                let mut ns = *s;
                ns.named[p] = Some(s.peer[p]);
                ns.answered = 0;
                push(ns, fair(0, p));
            }
            // Request
            let next = |l| {
                (0..LONG)
                    .map(move |i| batch(l, i))
                    .find(|&b| self.may_ask(s, p, b))
            };
            for b in (0..LOGS).filter_map(next) {
                let mut ns = *s;
                ns.asked[p] = Some(b as u8);
                push(ns, fair(1, p));
            }
            if let Some(b) = s.asked[p] {
                let mut ns = *s;
                ns.asked[p] = None;
                if has(s.up, p) {
                    // Answer
                    ns.held |= 1 << b & all_of(&s.peer[p]);
                    ns.answered |= 1 << (b / LONG);
                    push(ns, fair(2, p));
                } else if self.released {
                    // Lost
                    push(ns, fair(2, p));
                }
            }
            // Follow
            if let Some(n) = s.named[p].filter(|n| self.follows(s, n)) {
                let mut ns = *s;
                ns.followed[p] = Some(n);
                ns.named[p] = None;
                push(ns, fair(3, p));
            }
            // Die: what it named is asked of no one
            if fault(0) {
                let mut ns = *s;
                ns.up &= !(1 << p);
                ns.faults |= 1;
                push(ns, 0);
            }
            // Cut
            for l in (0..LOGS).filter(|&l| fault(1) && has(s.up, p) && s.peer[p][l] > 0) {
                let mut ns = *s;
                ns.peer[p][l] -= 1;
                ns.faults |= 2;
                if self.reincarnated {
                    (ns.named[p], ns.followed[p]) = (None, None);
                }
                push(ns, 0);
            }
        }
        if s.disk != s.held {
            push(RebuildState { disk: s.held, ..*s }, fair(4, 0));
        }
        // Crash
        if fault(2) {
            push(
                RebuildState {
                    held: s.disk,
                    named: [None; PEERS],
                    asked: [None; PEERS],
                    answered: 0,
                    faults: s.faults | 4,
                    ..*s
                },
                0,
            );
        }
    }
}

impl Model for Rebuild {
    type State = RebuildState;

    fn init(&self) -> Vec<RebuildState> {
        let ends = |code: usize| [(code % 3) as u8, (code / 3) as u8];
        (0..9)
            .flat_map(|a| (0..9).map(move |b| [ends(a), ends(b)]))
            .map(|peer| RebuildState {
                peer,
                named: [None; PEERS],
                held: 0,
                disk: 0,
                asked: [None; PEERS],
                answered: 0,
                followed: [None; PEERS],
                up: (1 << PEERS) - 1,
                faults: 0,
            })
            .collect()
    }

    fn next(&self, s: &RebuildState, out: &mut Vec<RebuildState>) {
        self.steps(s, |ns, _| out.push(ns));
    }

    fn check_inv(&self, s: &RebuildState, _has_next: bool) -> Result<(), &'static str> {
        let followed = s.followed.iter().flatten();
        match followed.fold(0, |m, n| m | all_of(n)) & !s.disk {
            0 => Ok(()),
            _ => Err("FollowedHeld"),
        }
    }
}

impl FairModel for Rebuild {
    fn property_name(&self) -> &'static str {
        "Rebuilt"
    }

    fn num_fair_actions(&self) -> usize {
        fair(5, 0).trailing_zeros() as usize
    }

    fn next_fair(&self, s: &RebuildState, out: &mut Vec<(RebuildState, u64)>) {
        self.steps(s, |ns, fair| out.push((ns, fair)));
    }

    fn goal(&self, s: &RebuildState) -> bool {
        (0..PEERS).all(|p| !has(s.up, p) || s.followed[p] == Some(s.peer[p]))
    }
}

const BUDGETED: Rebalance = Rebalance {
    budget: 2,
    under_list: true,
    as_found: true,
    budgeted: true,
    returns: true,
    all_gone: true,
    own_list: true,
    checkpointed: true,
    drained: true,
    closes: true,
    repeats: false,
};

const SPLIT: Rebuild = Rebuild {
    by_held: true,
    no_hole: true,
    durable_first: true,
    reassign: true,
    released: true,
    reincarnated: true,
};

pub fn cases() -> Vec<Case> {
    let case = |name, spec, expect, run| Case {
        name,
        spec,
        source_file: file!(),
        expect,
        nightly: false,
        run,
    };
    let bal = |name, expect, run| case(name, "Rebalance", expect, run);
    let reb = |name, expect, run| case(name, "Rebuild", expect, run);
    vec![
        // (the liveness check goes through every state, and checks the invariants of each)
        bal("rebalance/MC_rebalance", None, || check_liveness(&BUDGETED)),
        bal(
            "rebalance/MC_rebalance_any_list",
            Some("StreamKept"),
            || {
                check_safety(&Rebalance {
                    under_list: false,
                    ..BUDGETED
                })
            },
        ),
        bal(
            "rebalance/MC_rebalance_not_as_found",
            Some("StreamKept"),
            || {
                check_safety(&Rebalance {
                    as_found: false,
                    ..BUDGETED
                })
            },
        ),
        bal(
            "rebalance/MC_rebalance_unbudgeted",
            Some("WithinBudget"),
            || {
                check_safety(&Rebalance {
                    budgeted: false,
                    ..BUDGETED
                })
            },
        ),
        bal("rebalance/MC_rebalance_room_kept", Some("Moves"), || {
            check_liveness(&Rebalance {
                returns: false,
                ..BUDGETED
            })
        }),
        bal(
            "rebalance/MC_rebalance_settles_early",
            Some("SettledHandedOff"),
            || {
                check_safety(&Rebalance {
                    all_gone: false,
                    ..BUDGETED
                })
            },
        ),
        bal(
            "rebalance/MC_rebalance_vouches_early",
            Some("StreamKept"),
            || {
                check_safety(&Rebalance {
                    own_list: false,
                    ..BUDGETED
                })
            },
        ),
        bal(
            "rebalance/MC_rebalance_uncheckpointed",
            Some("SettledHandedOff"),
            || {
                check_safety(&Rebalance {
                    checkpointed: false,
                    ..BUDGETED
                })
            },
        ),
        bal(
            "rebalance/MC_rebalance_undrained",
            Some("SettledHandedOff"),
            || {
                check_safety(&Rebalance {
                    drained: false,
                    ..BUDGETED
                })
            },
        ),
        bal("rebalance/MC_rebalance_writes_on", None, || {
            check_liveness(&Rebalance {
                repeats: true,
                ..BUDGETED
            })
        }),
        bal("rebalance/MC_rebalance_open", Some("Moves"), || {
            check_liveness(&Rebalance {
                closes: false,
                repeats: true,
                ..BUDGETED
            })
        }),
        reb("rebalance/MC_rebuild", None, || check_liveness(&SPLIT)),
        reb(
            "rebalance/MC_rebuild_by_answer",
            Some("FollowedHeld"),
            || {
                check_safety(&Rebuild {
                    by_held: false,
                    ..SPLIT
                })
            },
        ),
        reb(
            "rebalance/MC_rebuild_before_disk",
            Some("FollowedHeld"),
            || {
                check_safety(&Rebuild {
                    durable_first: false,
                    ..SPLIT
                })
            },
        ),
        reb("rebalance/MC_rebuild_hole", Some("FollowedHeld"), || {
            check_safety(&Rebuild {
                no_hole: false,
                ..SPLIT
            })
        }),
        reb("rebalance/MC_rebuild_claim_kept", Some("Rebuilt"), || {
            check_liveness(&Rebuild {
                released: false,
                ..SPLIT
            })
        }),
        reb(
            "rebalance/MC_rebuild_same_incarnation",
            Some("Rebuilt"),
            || {
                check_liveness(&Rebuild {
                    reincarnated: false,
                    ..SPLIT
                })
            },
        ),
        reb("rebalance/MC_rebuild_one_source", Some("Rebuilt"), || {
            check_liveness(&Rebuild {
                reassign: false,
                ..SPLIT
            })
        }),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Why: the `pr` run checks that each config gives its outcome; here a change to a rule of
    /// the models that turns one green or red, or reaches other states than spec/README says,
    /// fails a test too, which is what mutation testing runs.
    #[test]
    fn the_configs_give_their_outcomes() {
        let states = [
            ("rebalance/MC_rebalance", 5_816_644),
            ("rebalance/MC_rebalance_writes_on", 8_539_334),
            ("rebalance/MC_rebuild", 799_243),
        ];
        for c in cases() {
            let r = (c.run)();
            assert_eq!(r.violated, c.expect, "{}", c.name);
            if let Some((_, n)) = states.iter().find(|s| s.0 == c.name) {
                assert_eq!(r.distinct, *n, "{}", c.name);
            }
        }
    }

    /// Why: `Moves` and `Rebuilt` hold only as far as each step is weakly fair by itself. Two that
    /// shared a bit would count as one, and a run that starves one of them would not be seen.
    #[test]
    fn each_action_has_a_fairness_bit_of_its_own() {
        let bits: Vec<u64> = (0..9)
            .flat_map(|kind| (0..STREAMS.max(PEERS)).map(move |i| fair(kind, i)))
            .collect();
        assert_eq!(bits.iter().fold(0, |m, b| m | b), (1 << bits.len()) - 1);
        assert_eq!(BUDGETED.num_fair_actions(), bits.len());
        // (the last kind each model uses has a bit it counts)
        assert!(1 << SPLIT.num_fair_actions() > fair(4, 0));
    }

    /// A node that holds what `held` says, on disk too, which each peer named `named` to.
    fn asks(named: [Option<Ends>; PEERS], held: u8) -> RebuildState {
        RebuildState {
            peer: [[LONG; LOGS]; PEERS],
            named,
            held,
            disk: held,
            ..SPLIT.init()[0]
        }
    }

    /// Why: a config with a rule off expects a violation, and gets one from a rule broken in some
    /// other way too. What each does with its rule off is what the spec says it does.
    #[test]
    fn a_rule_switched_off_leaves_what_the_spec_says_it_leaves() {
        // `closes`: only writes that keep coming hold the settle up (`MC_rebalance_open`)
        let open = Rebalance {
            closes: false,
            ..BUDGETED
        };
        assert_eq!(check_liveness(&open).violated, None);
        // `no_hole`: the last batch of each log that has one
        let hole = Rebuild {
            no_hole: false,
            ..SPLIT
        };
        for (ends, last) in [([2, 2], 0b1010), ([2, 1], 0b0110), ([0, 2], 0b1000)] {
            for held in 0..16 {
                let holds = held & last == last;
                assert_eq!(
                    hole.follows(&asks([None; 2], held), &ends),
                    holds,
                    "{ends:?}"
                );
            }
        }
        // `by_held`: a part of each log it named was answered, and what was fetched is on disk
        let part = Rebuild {
            by_held: false,
            ..SPLIT
        };
        let mut s = asks([None; 2], 0b0101);
        for (answered, ends, follows) in [
            (0b11, [2, 2], true),
            (0b01, [2, 2], false),
            (0b10, [2, 2], false),
            (0b01, [2, 0], true),
            (0b10, [2, 0], false),
        ] {
            s.answered = answered;
            assert_eq!(part.follows(&s, &ends), follows, "{answered:02b} {ends:?}");
        }
        (s.answered, s.disk) = (0b11, 0b0001);
        assert!(!part.follows(&s, &[2, 2]), "a part of it is not on disk");
        // `reassign`: a batch both peers named is the lower one's, one it did not name is not
        let one = Rebuild {
            reassign: false,
            ..SPLIT
        };
        let both = asks([Some([1, 0]), Some([1, 1])], 0);
        let may = |m: &Rebuild| [(0, 0), (1, 0), (1, 2)].map(|(p, b)| m.may_ask(&both, p, b));
        assert_eq!(may(&one), [true, false, true]);
        assert_eq!(may(&SPLIT), [true, true, true]);
    }
}
