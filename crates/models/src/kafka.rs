//! The experimental Kafka listener's two protocols (crates/kafka; from darkfiber#954, by
//! almostintuitive): an idempotent producer's retries on one partition (`KafkaProducer`), and a
//! classic consumer group's commits (`KafkaGroup`). Each rule of the design is a switch, and a
//! config turns each off and must fail (AGENTS.md, Formal verification 5). The listener's own
//! model tests check the code against these rules: `producer::model_producer` and
//! `group::model_group` in leader0-kafka.
//!
//! `KafkaProducer`: one nontransactional producer id and one partition. Each append under the
//! partition's lock is one owned append (`OwnerRpc`'s commit, which also fences an older
//! claim), or no change, including when its answer is lost. A crash, an eviction or a new claim
//! forgets what the listener decided (`ProducerIndex`); a takeover sees the durable log. Two
//! sequence numbers, two payloads, any retries and any crashes.
//! - `Forget` (a restart, `Owners::make_room`, a takeover): the cache is gone.
//! - `Send(seq, value)` (`Tenant::commit_round` with one batch): the cache is read from the log if
//!   it is gone (`ProducerIndex::catch_up`: rule `replay`), the batch decided
//!   (`ProducerIndex::decide`) and, if new, appended in the same owned append as its identity
//!   (`batch::mark`).
//! - `Round((seq, value), (seq, value))` (`Tenant::commit_round`, a group commit): two batches
//!   queued behind an append in flight are decided one after the other in queue order
//!   (`commit::plan`) and appended as one owned append, or none.
//!
//! Rules: `replay` (a claim reads every identity the log holds before it decides),
//! `contiguous` (a batch is stored only at the sequence after the last stored), `compare` (a
//! retry under a stored sequence is answered as stored only if it is the same bytes),
//! `in_round` (a batch of a round is decided against the batches before it in the round, not
//! against the log as the round found it).
//! Invariants: `OnceInOrder` (the log holds sequences 0, 1, ... once each) and `SameBytes` (no
//! batch is answered as stored when other bytes are stored under its sequence).
//!
//! `KafkaGroup`: classic dynamic membership, two members and three generations. A join, an
//! expiry and a restart start a new generation with no assignment (`Group::rebalance`); a sync
//! installs one assignment (`Group::sync`); a heartbeat or an OffsetCommit names a member and a
//! generation, possibly a stale one's, delayed (`Group::check`, `Group::commit_code`).
//! Rules: `fence` (a request of a generation not the current one is refused), `expire` (one of a
//! member no longer in the group is refused) and `immutable` (an installed assignment is never
//! replaced within its generation). Invariants: `CurrentGeneration`, `LiveMember`,
//! `StableAssignment`.
//!
//! Bounds and what is not modelled: spec/README.md, "The Kafka listener".
use crate::checker::{Case, Model, check_safety};

#[derive(Clone, Debug, Hash, PartialEq, Eq, Default)]
struct State {
    /// The partition's log: (sequence, payload) in offset order.
    log: Vec<(u8, u8)>,
    /// What the listener holds of the log's identities (`ProducerIndex`): None once forgotten.
    cache: Option<Vec<(u8, u8)>>,
    /// A batch was answered as stored when other bytes were.
    wrong_reply: bool,
}

struct Producer {
    replay: bool,
    contiguous: bool,
    compare: bool,
    in_round: bool,
}

impl Model for Producer {
    type State = State;
    fn init(&self) -> Vec<State> {
        vec![State::default()]
    }
    fn next(&self, s: &State, out: &mut Vec<State>) {
        // Forget: a crash or another claim discards what the listener decided
        out.push(State {
            cache: None,
            ..s.clone()
        });
        for seq in 0..2 {
            for value in 0..2 {
                let mut next = s.clone();
                // ProducerIndex::catch_up: the identities stored with the data, read back
                let seen = (next.cache)
                    .get_or_insert_with(|| if self.replay { s.log.clone() } else { vec![] });
                // ProducerIndex::decide, before Owner::append
                if let Some((_, old)) = seen.get(seq as usize) {
                    if *old != value && !self.compare {
                        next.wrong_reply = true;
                    }
                } else if (seq as usize == seen.len() || !self.contiguous) && s.log.len() < 4 {
                    // (four entries at most: with a rule off, a log that forgets its cache
                    // grows without end, and a search must end with or without a violation)
                    next.log.push((seq, value));
                    seen.push((seq, value));
                }
                out.push(next);
            }
        }
        // Round: a group commit of two batches, decided in queue order, appended as one
        for first in 0..4u8 {
            for second in 0..4u8 {
                let mut next = s.clone();
                let seen = (next.cache)
                    .get_or_insert_with(|| if self.replay { s.log.clone() } else { vec![] });
                // (what the round decides against: with `in_round`, the batches before it too)
                let mut view = seen.clone();
                let mut stored = vec![];
                for (seq, value) in [(first / 2, first % 2), (second / 2, second % 2)] {
                    if let Some((_, old)) = view.get(seq as usize) {
                        if *old != value && !self.compare {
                            next.wrong_reply = true;
                        }
                    } else if seq as usize == view.len() || !self.contiguous {
                        stored.push((seq, value));
                        if self.in_round {
                            view.push((seq, value));
                        }
                    }
                }
                if s.log.len() + stored.len() > 4 {
                    // (as above: a search must end)
                    continue;
                }
                next.log.extend(&stored);
                // (the index remembers what the round stored)
                let cache = next.cache.as_mut().expect("read above");
                cache.extend(&stored);
                out.push(next);
            }
        }
    }
    fn check_inv(&self, s: &State, _: bool) -> Result<(), &'static str> {
        if s.wrong_reply {
            return Err("SameBytes");
        }
        let in_order = s
            .log
            .iter()
            .enumerate()
            .all(|(i, (seq, _))| i == *seq as usize);
        if !in_order {
            return Err("OnceInOrder");
        }
        Ok(())
    }
}

/// A group as the model holds it: which of two members are in it (a bit each), the
/// generation, the installed assignment (0: none) and the invariant a step broke.
#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq, Default)]
struct Members {
    members: u8,
    generation: u8,
    assignment: u8,
    violation: Option<&'static str>,
}

struct Coordinator {
    fence: bool,
    expire: bool,
    immutable: bool,
}

impl Model for Coordinator {
    type State = Members;
    fn init(&self) -> Vec<Members> {
        vec![Members::default()]
    }
    fn next(&self, s: &Members, out: &mut Vec<Members>) {
        // Group::join, Group::expire, a restart: a new generation of any members, no assignment
        if s.generation < 3 {
            for members in 0..4 {
                out.push(Members {
                    members,
                    generation: s.generation + 1,
                    ..Members::default()
                });
            }
        }
        if s.members == 0 {
            return;
        }
        // Group::sync: the leader installs an assignment (a retry gives it again)
        for assignment in 1..=2 {
            if s.assignment == 0 || !self.immutable {
                let replaced = s.assignment != 0 && s.assignment != assignment;
                let violation = replaced.then_some("StableAssignment");
                out.push(Members {
                    assignment,
                    violation,
                    ..*s
                });
            }
        }
        if s.assignment == 0 {
            return;
        }
        // Group::heartbeat, Group::commit_code: a member at a generation, delayed or not, taken
        for member in [1, 2] {
            for generation in 1..=s.generation {
                if self.expire && member & s.members == 0 {
                    continue;
                }
                if self.fence && generation != s.generation {
                    continue;
                }
                let violation = if generation != s.generation {
                    Some("CurrentGeneration")
                } else if member & s.members == 0 {
                    Some("LiveMember")
                } else {
                    None
                };
                out.push(Members { violation, ..*s });
            }
        }
    }
    fn check_inv(&self, s: &Members, _: bool) -> Result<(), &'static str> {
        s.violation.map_or(Ok(()), Err)
    }
}

const PRODUCER: Producer = Producer {
    replay: true,
    contiguous: true,
    compare: true,
    in_round: true,
};

const GROUP: Coordinator = Coordinator {
    fence: true,
    expire: true,
    immutable: true,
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
    let (p, g) = ("KafkaProducer", "KafkaGroup");
    vec![
        case("kafka/MC_producer", p, None, || check_safety(&PRODUCER)),
        case(
            "kafka/MC_producer_no_replay",
            p,
            Some("OnceInOrder"),
            || {
                check_safety(&Producer {
                    replay: false,
                    ..PRODUCER
                })
            },
        ),
        case("kafka/MC_producer_gap", p, Some("OnceInOrder"), || {
            check_safety(&Producer {
                contiguous: false,
                ..PRODUCER
            })
        }),
        case(
            "kafka/MC_producer_no_in_round",
            p,
            Some("OnceInOrder"),
            || {
                check_safety(&Producer {
                    in_round: false,
                    ..PRODUCER
                })
            },
        ),
        case("kafka/MC_producer_no_compare", p, Some("SameBytes"), || {
            check_safety(&Producer {
                compare: false,
                ..PRODUCER
            })
        }),
        case("kafka/MC_group", g, None, || check_safety(&GROUP)),
        case(
            "kafka/MC_group_no_fence",
            g,
            Some("CurrentGeneration"),
            || {
                check_safety(&Coordinator {
                    fence: false,
                    ..GROUP
                })
            },
        ),
        case("kafka/MC_group_no_expire", g, Some("LiveMember"), || {
            check_safety(&Coordinator {
                expire: false,
                ..GROUP
            })
        }),
        case(
            "kafka/MC_group_mutable",
            g,
            Some("StableAssignment"),
            || {
                check_safety(&Coordinator {
                    immutable: false,
                    ..GROUP
                })
            },
        ),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Why: each rule is needed: with every rule on both models keep their invariants, and with
    /// any one off the config fails, at the invariant it names.
    #[test]
    fn each_rule_is_needed() {
        for c in cases() {
            let r = (c.run)();
            assert_eq!(r.violated, c.expect, "{}", c.name);
            assert!(r.distinct > 1, "{}", c.name);
        }
    }

    /// Why: a rule turned off fails by what it lets through, never by a step that is right
    /// with every rule: a retry of the stored bytes, the leader's retry of the installed
    /// assignment, a heartbeat with no assignment installed (nothing to fence yet).
    #[test]
    fn a_right_step_is_never_a_violation() {
        let stored = State {
            log: vec![(0, 0)],
            cache: Some(vec![(0, 0)]),
            wrong_reply: false,
        };
        let mut out = vec![];
        let no_compare = Producer {
            compare: false,
            ..PRODUCER
        };
        no_compare.next(&stored, &mut out);
        assert!(out.contains(&stored), "the same bytes again");
        assert!(out.iter().any(|n| n.wrong_reply), "other bytes");
        let installed = Members {
            members: 1,
            generation: 2,
            assignment: 1,
            violation: None,
        };
        let mut out = vec![];
        let loose = Coordinator {
            immutable: false,
            fence: false,
            ..GROUP
        };
        loose.next(&installed, &mut out);
        let again = |n: &&Members| n.assignment == 1 && n.violation == Some("StableAssignment");
        assert!(!out.iter().any(|n| again(&n)), "the installed one again");
        assert!(out.iter().any(|n| n.violation == Some("StableAssignment")));
        assert!(out.iter().any(|n| n.violation == Some("CurrentGeneration")));
        let none = Members {
            assignment: 0,
            ..installed
        };
        let mut out = vec![];
        loose.next(&none, &mut out);
        assert!(!out.contains(&none), "no heartbeat before an assignment");
    }
}
