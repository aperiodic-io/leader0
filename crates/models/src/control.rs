//! The control plane's models: `WipedVoter`, and `Propose`, how a node asks the leader to
//! commit a command and what it tells the asker (spec/README.md). The tenancy's `Audit` and
//! `KeyLease` are control_tenants.rs.

use crate::checker::{Case, Model, check_safety};

// ============================================================================
// WipedVoter
// ============================================================================

const WV_NODES: u8 = 3;

/// How a node that starts with an empty control-plane directory tells a first start of the
/// cluster from its own directory lost (`Consensus::settle`, its probe).
#[derive(Clone, Copy, PartialEq, Eq)]
enum Tell {
    /// It does not: an empty node is a first start, a voter at once (the code before the rule).
    Empty,
    /// A first start if a majority (itself among them) never heard from a leader.
    Majority,
    /// A first start only if every other node never heard from a leader (the rule).
    Every,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct WvState {
    /// Who holds the entry.
    has: u8,
    committed: bool,
    /// The wiped node, while it is gated (`Gate::Shut` or `Gate::Floor`).
    wiped: u8,
    /// The wiped node, while the membership has it a learner (`Consensus::rejoin_local`).
    learner: u8,
    /// A leader saw the learner hold its log (the replication wait in `rejoin_local`).
    caught: bool,
    /// The learner was promoted and told so (`rejoin_local`'s answer).
    promoted: bool,
    /// Who has heard from a leader (`Probe`'s answer: an entry past the first in its log).
    knows: u8,
    leader: u8,
}

struct WipedVoter {
    tell: Tell,
    /// A gated node neither votes nor stands (`Consensus::receive`: `Msg::Vote` and
    /// `Msg::Transfer` refused; `enable_elect`).
    gate: bool,
    /// The learner is promoted only once a leader saw it hold the leader's log.
    catch_up: bool,
    /// The operator's procedure (docs/ARCHITECTURE.md): wipe only once every other node has
    /// the leader's log.
    careful: bool,
    /// What tells that a node heard from a leader is durable: its log (an entry past the
    /// first). Off: its vote, committed until the node stands for election (Stand).
    durable_knows: bool,
    /// The node that starts on an empty directory never held or heard anything: a node of
    /// the cluster's first start whose probe ends after the others formed (`settle` takes it
    /// for a wiped one, as it must: the two look the same).
    late: bool,
    /// Check `Electable`: with the leader out of reach, the others can still elect one. A
    /// liveness bound, not a safety one: what a gated node costs.
    check_electable: bool,
    /// A node answers a probe with what its directory holds from the moment it is open
    /// (`Consensus::open` waits for the library to have read the store). Off: a node opened
    /// again while the wiped one probes answers as an empty one, from the library's metrics
    /// before its core read the store (the code before the rule; the history test found it).
    loaded: bool,
}

impl WipedVoter {
    fn member(s: &WvState, n: u8) -> bool {
        (s.learner & (1 << n)) == 0
    }

    fn voters(s: &WvState) -> u8 {
        ((1u8 << WV_NODES) - 1) & !s.learner
    }

    fn majority_of(mask: u8, of: u8) -> bool {
        (mask & of).count_ones() * 2 > of.count_ones()
    }

    fn gated(&self, s: &WvState, n: u8) -> bool {
        self.gate && (s.wiped & (1 << n)) != 0
    }
}

impl Model for WipedVoter {
    type State = WvState;

    fn init(&self) -> Vec<WvState> {
        // A leader elected by a majority, which heard from it.
        let all = (1u8 << WV_NODES) - 1;
        let mut out = Vec::new();
        for leader in 0..WV_NODES {
            for knows in 0..=all {
                if (knows & (1 << leader)) != 0 && Self::majority_of(knows, all) {
                    out.push(WvState {
                        has: 0,
                        committed: false,
                        wiped: 0,
                        learner: 0,
                        caught: false,
                        promoted: false,
                        knows,
                        leader,
                    });
                }
            }
        }
        out
    }

    fn next(&self, s: &WvState, out: &mut Vec<WvState>) {
        let leader_has = (s.has & (1 << s.leader)) != 0;
        let voters = Self::voters(s);

        // Append
        if !leader_has {
            let mut ns = *s;
            ns.has |= 1 << s.leader;
            out.push(ns);
        }

        // Commit: a majority of the membership's voters hold it (a gated voter's answers
        // count: what it answered for it holds on disk).
        if leader_has && Self::majority_of(s.has, voters) {
            let mut ns = *s;
            ns.committed = true;
            out.push(ns);
        }

        for n in 0..WV_NODES {
            let bit = 1u8 << n;
            if n == s.leader {
                continue;
            }
            // Replicate(n): the leader's log, gated or not.
            let mut ns = *s;
            if leader_has {
                ns.has |= bit;
            } else {
                ns.has &= !bit;
            }
            ns.knows |= bit;
            out.push(ns);

            // Wipe(n): once. Whether it is gated is decided with the least it can learn:
            // what the others know only grows after the wipe, and more knowledge only gates.
            let pristine = (s.has & bit) == 0 && (s.knows & bit) == 0;
            if s.wiped == 0 && s.learner == 0 && !s.promoted && (!self.late || pristine) {
                let careful_ok = !self.careful
                    || (0..WV_NODES).all(|m| m == n || (((s.has & (1 << m)) != 0) == leader_has));
                if careful_ok {
                    let mut wiped = *s;
                    wiped.has &= !bit;
                    wiped.knows &= !bit;
                    // what the probe is told: all of it, or less of the nodes opened again
                    // while it asks (`loaded` off), which answer as empty ones
                    let others = ((1u8 << WV_NODES) - 1) & !bit;
                    for opening in 0..=others {
                        if (opening & !others) != 0 || (self.loaded && opening != 0) {
                            continue;
                        }
                        let told = wiped.knows & !opening;
                        let unknowing = !told & ((1u8 << WV_NODES) - 1);
                        let first = match self.tell {
                            Tell::Empty => true,
                            Tell::Majority => unknowing.count_ones() * 2 > u32::from(WV_NODES),
                            Tell::Every => told == 0,
                        };
                        let mut ns = wiped;
                        if !first {
                            ns.wiped |= bit;
                        }
                        out.push(ns);
                    }
                }
            }
        }

        if s.wiped != 0 {
            let w = s.wiped;
            // Demote: the leader makes the gated node a learner (again, if its answer was lost).
            if s.learner == 0 && !s.promoted {
                let mut ns = *s;
                ns.learner = w;
                ns.caught = false;
                out.push(ns);
            }
            // Check: the leader sees the learner hold its log.
            if s.learner != 0 && (((s.has & w) != 0) == leader_has) && !s.caught {
                let mut ns = *s;
                ns.caught = true;
                out.push(ns);
            }
            // Promote: by whoever leads now, on a check a former leader may have made.
            if s.learner != 0 && (s.caught || !self.catch_up) {
                let mut ns = *s;
                ns.learner = 0;
                ns.promoted = true;
                out.push(ns);
            }
            // Ungate: the node heard the answer.
            if s.promoted {
                let mut ns = *s;
                ns.wiped = 0;
                ns.promoted = false;
                ns.caught = false;
                out.push(ns);
            }
        }

        // Stand(n): a node stands for election; its vote is no longer a leader's.
        if !self.durable_knows {
            for n in 0..WV_NODES {
                if (s.knows & (1 << n)) != 0 {
                    let mut ns = *s;
                    ns.knows &= !(1 << n);
                    out.push(ns);
                }
            }
        }

        // Elect(c, Q): a majority of the membership's voters, each holding no more than c.
        for c in 0..WV_NODES {
            let c_bit = 1u8 << c;
            if !Self::member(s, c) || self.gated(s, c) {
                continue;
            }
            let c_has = (s.has & c_bit) != 0;
            for q in 0u8..(1 << WV_NODES) {
                if (q & c_bit) == 0 || (q & !voters) != 0 || !Self::majority_of(q, voters) {
                    continue;
                }
                let ok = (0..WV_NODES).all(|v| {
                    if (q & (1 << v)) == 0 {
                        return true;
                    }
                    let v_has = (s.has & (1 << v)) != 0;
                    !self.gated(s, v) && (!v_has || c_has)
                });
                if ok {
                    let mut ns = *s;
                    ns.leader = c;
                    ns.knows |= c_bit;
                    out.push(ns);
                }
            }
        }
    }

    fn check_inv(&self, s: &WvState, _has_next: bool) -> Result<(), &'static str> {
        if s.committed && (s.has & (1 << s.leader)) == 0 {
            return Err("Durable");
        }
        if self.check_electable && !self.electable(s) {
            return Err("Electable");
        }
        Ok(())
    }
}

impl WipedVoter {
    /// Elect(c, Q) without the leader: some node and a majority of the voters, neither
    /// gated, none holding more than it.
    fn electable(&self, s: &WvState) -> bool {
        let voters = Self::voters(s) & !(1 << s.leader);
        (0..WV_NODES).any(|c| {
            let c_has = (s.has & (1 << c)) != 0;
            (0..1u8 << WV_NODES).any(|q| {
                (q & (1 << c)) != 0
                    && (q & !voters) == 0
                    && Self::majority_of(q, Self::voters(s))
                    && (0..WV_NODES).all(|v| {
                        (q & (1 << v)) == 0
                            || (!self.gated(s, v) && ((s.has & (1 << v)) == 0 || c_has))
                    })
            })
        })
    }
}

// ============================================================================
// Propose: `Consensus::propose`, `ask` and `write_local` (crates/cluster/src/consensus.rs)
// ============================================================================

const PROPOSE_MAX_ASKS: u8 = 3;

/// What the asker is told: the command done, refused (here only as done before: it is
/// proposed once, and nothing else does it), or an outcome unknown (`Err`).
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Told {
    Waiting,
    Done,
    Refused,
    Unknown,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct ProposeState {
    asks: u8,
    /// The entry of the ask the node waits on is in the leader's log, its answer to come.
    appended: bool,
    /// Entries of asks the node waits on no more, which a later leader may yet commit.
    orphans: u8,
    /// Times the command was applied: the first does it, the later ones are refused.
    applied: u8,
    /// Asks whose entry was discarded: what a later ask is answered may be of their doing.
    discards: u8,
    timed_out: bool,
    told: Told,
}

/// What `write_local` does with an entry the library discarded.
#[derive(Clone, Copy, PartialEq, Eq)]
enum OnDiscard {
    /// The rule: asked again, once; done is done, a refusal is an outcome unknown.
    AskAgain,
    /// The code before: asked again, and the answer taken as it is (`led`'s None).
    AskAgainTrusting,
    /// an earlier change's first version: an outcome unknown at once.
    Unknown,
}

/// One command, proposed once through one node. Raft is abstracted to what an ask can come
/// to: refused before an append (`ForwardToLeader`: nothing done, `ask` asks again), applied
/// (its answer), discarded (`LogEntryDiscarded`: another leader's log took its place here,
/// and the entry may be on a node that commits it later), or no answer in time (`PATIENCE`).
struct Propose {
    on_discard: OnDiscard,
}

impl Model for Propose {
    type State = ProposeState;

    fn init(&self) -> Vec<ProposeState> {
        vec![ProposeState {
            asks: 0,
            appended: false,
            orphans: 0,
            applied: 0,
            discards: 0,
            timed_out: false,
            told: Told::Waiting,
        }]
    }

    fn next(&self, s: &ProposeState, out: &mut Vec<ProposeState>) {
        if s.told == Told::Waiting {
            // Ask: `ask`'s loop, `write_local` on the leader
            if !s.appended && s.asks < PROPOSE_MAX_ASKS {
                // refused before an append (`led`: None)
                out.push(ProposeState {
                    asks: s.asks + 1,
                    ..*s
                });
                out.push(ProposeState {
                    asks: s.asks + 1,
                    appended: true,
                    ..*s
                });
            }
            if s.appended {
                // Apply: `State::apply`'s answer; after a discard, a refusal is not trusted
                let told = match (s.applied, s.discards, self.on_discard) {
                    (0, ..) => Told::Done,
                    (_, 1.., OnDiscard::AskAgain) => Told::Unknown,
                    _ => Told::Refused,
                };
                out.push(ProposeState {
                    appended: false,
                    applied: s.applied + 1,
                    told,
                    ..*s
                });
                // Discard: `write_local`'s `DISCARDED`, which `propose` asks again on once
                out.push(ProposeState {
                    appended: false,
                    orphans: s.orphans + 1,
                    discards: s.discards + 1,
                    told: match (self.on_discard, s.discards) {
                        (OnDiscard::Unknown, _) | (OnDiscard::AskAgain, 1..) => Told::Unknown,
                        _ => Told::Waiting,
                    },
                    ..*s
                });
            }
            // Timeout: `PATIENCE`
            out.push(ProposeState {
                appended: false,
                orphans: s.orphans + u8::from(s.appended),
                timed_out: true,
                told: Told::Unknown,
                ..*s
            });
        }
        if s.orphans > 0 {
            // a later leader commits an orphan, or its log drops it everywhere
            for applied in [s.applied + 1, s.applied] {
                out.push(ProposeState {
                    orphans: s.orphans - 1,
                    applied,
                    ..*s
                });
            }
        }
    }

    fn check_inv(&self, s: &ProposeState, _has_next: bool) -> Result<(), &'static str> {
        // the asker is never told its command was refused for what it did itself
        if s.told == Told::Refused {
            return Err("NoFalseRefusal");
        }
        if s.told == Told::Done && s.applied == 0 {
            return Err("DoneIsDone");
        }
        // an outcome unknown only where it is: no answer in time, a refusal of what may be the
        // asker's own doing, or a second discard (`propose` asks again once: its ceiling); a
        // command through a follower across a change of leader is answered
        // (props_control::a_command_through_a_follower_waits_for_a_slow_commit)
        if s.told == Told::Unknown && !s.timed_out && s.applied < 2 && s.discards < 2 {
            return Err("AnsweredWhenKnown");
        }
        Ok(())
    }
}

// ============================================================================
// Reconcile: `Consensus::reconcile` (crates/cluster/src/consensus.rs)
// ============================================================================

/// Three nodes, each on the config it started with (list 0) until it learns an operator's list:
/// 1, which names a node more, or 2 after it, which leaves that one out again. Whoever leads
/// makes the log's learners its own list's.
struct Reconcile {
    /// Only a leader on an operator's list removes a learner its list leaves out. Off: any does.
    listed: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct RcState {
    /// The list each node goes by.
    list: [u8; 3],
    leader: u8,
    /// Whether the log has the added node as a learner.
    has: bool,
    /// Whether it ever did.
    had: bool,
}

impl Model for Reconcile {
    type State = RcState;

    fn init(&self) -> Vec<RcState> {
        vec![RcState {
            list: [0; 3],
            leader: 0,
            has: false,
            had: false,
        }]
    }

    fn next(&self, s: &RcState, out: &mut Vec<RcState>) {
        for n in 0..3 {
            // Learn(n): a newer list. Elect(n).
            for newer in s.list[n] + 1..=2 {
                let mut ns = *s;
                ns.list[n] = newer;
                out.push(ns);
            }
            out.push(RcState {
                leader: n as u8,
                ..*s
            });
        }
        // Reconcile, by the leader
        let list = s.list[s.leader as usize];
        if list == 1 {
            out.push(RcState {
                has: true,
                had: true,
                ..*s
            });
        } else if s.has && (list > 0 || !self.listed) {
            out.push(RcState { has: false, ..*s });
        }
    }

    fn check_inv(&self, s: &RcState, _has_next: bool) -> Result<(), &'static str> {
        // a learner an operator's list added stays while no node knows of a list that leaves it out
        if s.had && !s.has && !s.list.contains(&2) {
            return Err("AddedStays");
        }
        Ok(())
    }
}

// ============================================================================
// Cases
// ============================================================================

pub fn cases() -> Vec<Case> {
    vec![
        // Reconcile
        Case {
            name: "control/MC_reconcile",
            spec: "Reconcile",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || check_safety(&Reconcile { listed: true }),
        },
        Case {
            name: "control/MC_reconcile_by_config",
            spec: "Reconcile",
            source_file: file!(),
            expect: Some("AddedStays"),
            nightly: false,
            run: || check_safety(&Reconcile { listed: false }),
        },
        // Propose
        Case {
            name: "control/MC_propose",
            spec: "Propose",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                check_safety(&Propose {
                    on_discard: OnDiscard::AskAgain,
                })
            },
        },
        Case {
            name: "control/MC_propose_reask",
            spec: "Propose",
            source_file: file!(),
            expect: Some("NoFalseRefusal"),
            nightly: false,
            run: || {
                check_safety(&Propose {
                    on_discard: OnDiscard::AskAgainTrusting,
                })
            },
        },
        Case {
            name: "control/MC_propose_unknown",
            spec: "Propose",
            source_file: file!(),
            expect: Some("AnsweredWhenKnown"),
            nightly: false,
            run: || {
                check_safety(&Propose {
                    on_discard: OnDiscard::Unknown,
                })
            },
        },
        // WipedVoter
        Case {
            name: "control/MC_wiped_careful",
            spec: "WipedVoter",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                check_safety(&WipedVoter {
                    tell: Tell::Empty,
                    gate: true,
                    catch_up: true,
                    careful: true,
                    durable_knows: true,
                    late: false,
                    check_electable: false,
                    loaded: true,
                })
            },
        },
        Case {
            name: "control/MC_wiped_first_by_majority",
            spec: "WipedVoter",
            source_file: file!(),
            expect: Some("Durable"),
            nightly: false,
            run: || {
                check_safety(&WipedVoter {
                    tell: Tell::Majority,
                    gate: true,
                    catch_up: true,
                    careful: false,
                    durable_knows: true,
                    late: false,
                    check_electable: false,
                    loaded: true,
                })
            },
        },
        Case {
            name: "control/MC_wiped_known_by_vote",
            spec: "WipedVoter",
            source_file: file!(),
            expect: Some("Durable"),
            nightly: false,
            run: || {
                check_safety(&WipedVoter {
                    tell: Tell::Every,
                    gate: true,
                    catch_up: true,
                    careful: false,
                    durable_knows: false,
                    late: false,
                    check_electable: false,
                    loaded: true,
                })
            },
        },
        Case {
            name: "control/MC_wiped_late",
            spec: "WipedVoter",
            source_file: file!(),
            expect: Some("Electable"),
            nightly: false,
            run: || {
                check_safety(&WipedVoter {
                    tell: Tell::Every,
                    gate: true,
                    catch_up: true,
                    careful: false,
                    durable_knows: true,
                    late: true,
                    check_electable: true,
                    loaded: true,
                })
            },
        },
        Case {
            name: "control/MC_wiped_late_durable",
            spec: "WipedVoter",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                check_safety(&WipedVoter {
                    tell: Tell::Every,
                    gate: true,
                    catch_up: true,
                    careful: false,
                    durable_knows: true,
                    late: true,
                    check_electable: false,
                    loaded: true,
                })
            },
        },
        Case {
            name: "control/MC_wiped_learner",
            spec: "WipedVoter",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                check_safety(&WipedVoter {
                    tell: Tell::Every,
                    gate: true,
                    catch_up: true,
                    careful: false,
                    durable_knows: true,
                    late: false,
                    check_electable: false,
                    loaded: true,
                })
            },
        },
        Case {
            name: "control/MC_wiped_probe_unloaded",
            spec: "WipedVoter",
            source_file: file!(),
            expect: Some("Durable"),
            nightly: false,
            run: || {
                check_safety(&WipedVoter {
                    tell: Tell::Every,
                    gate: true,
                    catch_up: true,
                    careful: false,
                    durable_knows: true,
                    late: false,
                    check_electable: false,
                    loaded: false,
                })
            },
        },
        Case {
            name: "control/MC_wiped_promoted_early",
            spec: "WipedVoter",
            source_file: file!(),
            expect: Some("Durable"),
            nightly: false,
            run: || {
                check_safety(&WipedVoter {
                    tell: Tell::Every,
                    gate: true,
                    catch_up: false,
                    careful: false,
                    durable_knows: true,
                    late: false,
                    check_electable: false,
                    loaded: true,
                })
            },
        },
        Case {
            name: "control/MC_wiped_voter",
            spec: "WipedVoter",
            source_file: file!(),
            expect: Some("Durable"),
            nightly: false,
            run: || {
                check_safety(&WipedVoter {
                    tell: Tell::Empty,
                    gate: true,
                    catch_up: true,
                    careful: false,
                    durable_knows: true,
                    late: false,
                    check_electable: false,
                    loaded: true,
                })
            },
        },
        Case {
            name: "control/MC_wiped_votes_before_demoted",
            spec: "WipedVoter",
            source_file: file!(),
            expect: Some("Durable"),
            nightly: false,
            run: || {
                check_safety(&WipedVoter {
                    tell: Tell::Every,
                    gate: false,
                    catch_up: true,
                    careful: false,
                    durable_knows: true,
                    late: false,
                    check_electable: false,
                    loaded: true,
                })
            },
        },
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Why: a rule that lets no learner go would keep `AddedStays` too. With the rule a learner
    /// the newest list leaves out is removed, by a leader on that list.
    #[test]
    fn a_learner_left_out_by_the_newest_list_goes() {
        let m = Reconcile { listed: true };
        let s = RcState {
            list: [2, 1, 0],
            leader: 0,
            has: true,
            had: true,
        };
        let mut out = Vec::new();
        m.next(&s, &mut out);
        assert!(out.iter().any(|n| !n.has));
        out.clear();
        m.next(&RcState { leader: 2, ..s }, &mut out);
        assert!(out.iter().all(|n| n.has), "removed by a config's list");
        assert_eq!(check_safety(&m).distinct, 216);
        let by_config = check_safety(&Reconcile { listed: false });
        assert_eq!(by_config.violated, Some("AddedStays"));
    }
}
