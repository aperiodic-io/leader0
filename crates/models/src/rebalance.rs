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
/// `Start(s)` is `hand_off_stream`'s look at what the giver holds; `Hand(s)` its `Lacks`, the
/// batches and the taker's vouch; `Release(s)` its end under the lock no list is adopted under;
/// `Fail(s)` a peer that did not answer; `Settle` is `Node::record_handed_off`; `Crash` drops
/// what is in flight and keeps the disk.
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
/// - `all_gone`: the giver settles once it holds nothing that is not its own, not once the
///   streams a pass started are done (`SettledHandedOff`).
struct Rebalance {
    budget: u8,
    under_list: bool,
    as_found: bool,
    budgeted: bool,
    returns: bool,
    all_gone: bool,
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
    list: u8,
    settled: bool,
    /// The batches of each stream on the giver, on its taker, and taken by the giver at all.
    giver: [u8; STREAMS],
    taker: [u8; STREAMS],
    took: [u8; STREAMS],
    moving: [Option<Move>; STREAMS],
    /// The giver vouched for all the taker holds of stream 0, given back.
    back: bool,
    /// Hand-offs whose room is taken, those that failed and never returned it included.
    room: u8,
    crashes: u8,
    fails: u8,
}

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
            ns.settled = false;
            push(ns, 1);
        }
        // Crash
        if s.crashes == 0 {
            push(
                RebalanceState {
                    moving: [None; STREAMS],
                    room: 0,
                    crashes: 1,
                    ..*s
                },
                0,
            );
        }
        for i in 0..STREAMS {
            let end = |ns: &mut RebalanceState, back: bool| {
                ns.moving[i] = None;
                ns.room -= back as u8;
            };
            // Write: a client's batch, while the giver is one of the stream's nodes by a list
            // since it settled (`Node::takes`)
            if !s.settled && !has(s.took[i], 1) {
                let mut ns = *s;
                ns.giver[i] |= 2;
                ns.took[i] |= 2;
                push(ns, 0);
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
                    push(ns, 1 << (1 + i));
                }
                None => {}
                Some(m) => {
                    let mut ns = *s;
                    if !m.vouched {
                        // Hand (a taker vouches only for a stream its own list gives it)
                        if mine(s.list, i) {
                            end(&mut ns, self.returns);
                        } else {
                            ns.taker[i] |= m.found;
                            ns.moving[i] = Some(Move { vouched: true, ..m });
                        }
                    } else {
                        // Release
                        let gives = (!self.under_list || m.under == s.list && !mine(s.list, i))
                            && (!self.as_found || m.found == s.giver[i]);
                        if gives {
                            ns.giver[i] = 0;
                        }
                        end(&mut ns, true);
                    }
                    push(ns, 1 << (1 + STREAMS + i));
                    // Fail
                    if s.fails < FAILS {
                        let mut ns = *s;
                        end(&mut ns, self.returns);
                        ns.fails += 1;
                        push(ns, 0);
                    }
                }
            }
        }
        // Back (repair, then the giver's vouch), Return
        if mine(s.list, 0) && s.taker[0] != 0 {
            let mut ns = *s;
            if !s.back {
                ns.giver[0] |= s.taker[0];
                ns.back = true;
            } else {
                ns.taker[0] = 0;
                ns.back = false;
            }
            push(ns, 1 << (2 + 2 * STREAMS));
        }
        // Settle
        let gone = match self.all_gone {
            true => (0..STREAMS).all(|i| mine(s.list, i) || s.giver[i] == 0),
            false => (0..STREAMS).any(|i| !mine(s.list, i) && s.giver[i] == 0),
        };
        if !s.settled && s.list > 0 && gone && s.moving.iter().all(Option::is_none) {
            push(
                RebalanceState {
                    settled: true,
                    ..*s
                },
                1 << (1 + 2 * STREAMS),
            );
        }
    }
}

impl Model for Rebalance {
    type State = RebalanceState;

    fn init(&self) -> Vec<RebalanceState> {
        vec![RebalanceState {
            list: 0,
            settled: true,
            giver: [1; STREAMS],
            taker: [0; STREAMS],
            took: [1; STREAMS],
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
        3 + 2 * STREAMS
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
/// The batches a log grows to, and those one answer holds at most.
const LONG: u8 = 2;
const PAGE: u8 = 1;

/// A node replaced empty, two peers that hold the same two logs, each up to its own end, and the
/// batches of each log numbered from 0.
///
/// `Ask(p)` is `Control::Inventory`: the peer names its logs and how far it holds each.
/// `Fetch(p, l)` is one log's part of `Control::FetchLogs` (to build): the answer is cut at
/// `PAGE` batches. `Sync` is the group commit of what was fetched; `Follow(p)` is `save_cursor`:
/// the node will not ask about what the peer named again. A peer can die for good, and the node
/// can crash, losing what no commit covered.
///
/// Invariants: `FollowedHeld` (what a peer named to a node that followed it is on the node's
/// disk), and `Rebuilt` (`<>[]` every peer that is up is followed).
///
/// Rules, a switch each:
/// - `by_held`: a peer is followed once the node holds all it named, whichever peer each log came
///   from. Off: once every log named was fetched from the peer it was given to; that one may hold
///   less, or its answer have been cut (`FollowedHeld`).
/// - `durable_first`: and holds it on disk (`FollowedHeld`, a crash after).
/// - `reassign`: a log goes to any peer that named it, so another takes over one whose peer died.
///   Off: the lower peer serves every log it named, up or not (`Rebuilt`).
struct Rebuild {
    by_held: bool,
    durable_first: bool,
    reassign: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct RebuildState {
    /// How far each peer holds each log, and how far it said it does (None: not asked).
    peer: [[u8; LOGS]; PEERS],
    named: [Option<[u8; LOGS]>; PEERS],
    /// How far the node holds each log, and how far on disk.
    held: [u8; LOGS],
    disk: [u8; LOGS],
    /// The logs a fetch was answered for since they were named (a bit per log).
    answered: u8,
    followed: [Option<[u8; LOGS]>; PEERS],
    up: u8,
    crashed: bool,
}

impl Rebuild {
    fn steps(&self, s: &RebuildState, mut push: impl FnMut(RebuildState, u64)) {
        for p in 0..PEERS {
            // Grow: the peer takes a batch of a client's
            for l in (0..LOGS).filter(|&l| has(s.up, p) && s.peer[p][l] < LONG) {
                let mut ns = *s;
                ns.peer[p][l] += 1;
                push(ns, 0);
            }
            // Ask, while there is something it did not name
            if has(s.up, p) && s.named[p].is_none() && s.followed[p] != Some(s.peer[p]) {
                let mut ns = *s;
                ns.named[p] = Some(s.peer[p]);
                ns.answered = 0;
                push(ns, 1 << p);
            }
            // Fetch
            for l in 0..LOGS {
                let lower = (0..p).any(|q| s.named[q].is_some_and(|n| n[l] > s.held[l]));
                let its = s.named[p].is_some_and(|n| n[l] > s.held[l]);
                if has(s.up, p) && its && (self.reassign || !lower) {
                    let mut ns = *s;
                    ns.held[l] = (s.held[l] + PAGE).min(s.peer[p][l]).max(s.held[l]);
                    ns.answered |= 1 << l;
                    push(ns, 1 << (PEERS + l));
                }
            }
            // Follow
            if let Some(n) = s.named[p] {
                let on = if self.durable_first { s.disk } else { s.held };
                let all = (0..LOGS).all(|l| match self.by_held {
                    true => on[l] >= n[l],
                    false => n[l] == 0 || has(s.answered, l),
                });
                if all {
                    let mut ns = *s;
                    ns.followed[p] = Some(n);
                    ns.named[p] = None;
                    push(ns, 1 << (PEERS + LOGS + p));
                }
            }
            // Die: one of the peers, for good; what it named is asked of no one
            if s.up.count_ones() as usize == PEERS {
                push(
                    RebuildState {
                        up: s.up & !(1 << p),
                        ..*s
                    },
                    0,
                );
            }
        }
        if s.disk != s.held {
            push(RebuildState { disk: s.held, ..*s }, 1 << (2 * PEERS + LOGS));
        }
        // Crash: the positions are the checkpoint's, the logs the disk's
        if !s.crashed {
            push(
                RebuildState {
                    held: s.disk,
                    named: [None; PEERS],
                    answered: 0,
                    crashed: true,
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
                held: [0; LOGS],
                disk: [0; LOGS],
                answered: 0,
                followed: [None; PEERS],
                up: (1 << PEERS) - 1,
                crashed: false,
            })
            .collect()
    }

    fn next(&self, s: &RebuildState, out: &mut Vec<RebuildState>) {
        self.steps(s, |ns, _| out.push(ns));
    }

    fn check_inv(&self, s: &RebuildState, _has_next: bool) -> Result<(), &'static str> {
        let on_disk = |n: &[u8; LOGS]| (0..LOGS).all(|l| s.disk[l] >= n[l]);
        match s.followed.iter().flatten().all(on_disk) {
            true => Ok(()),
            false => Err("FollowedHeld"),
        }
    }
}

impl FairModel for Rebuild {
    fn property_name(&self) -> &'static str {
        "Rebuilt"
    }

    fn num_fair_actions(&self) -> usize {
        2 * PEERS + LOGS + 1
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
};

const SPLIT: Rebuild = Rebuild {
    by_held: true,
    durable_first: true,
    reassign: true,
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
            ("rebalance/MC_rebalance", 208_745),
            ("rebalance/MC_rebuild", 1_961_745),
        ];
        for c in cases() {
            let r = (c.run)();
            assert_eq!(r.violated, c.expect, "{}", c.name);
            if let Some((_, n)) = states.iter().find(|s| s.0 == c.name) {
                assert_eq!(r.distinct, *n, "{}", c.name);
            }
        }
    }
}
