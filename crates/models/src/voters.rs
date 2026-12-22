//! `Voters`: the control plane's fixed voter set and the changes an operator makes to it
//! (`crates/cluster/src/consensus.rs`: `Consensus::change`, `change_local`, `rejoin_at`; docs/ARCHITECTURE.md,
//! "The control plane's voters"). Raft's log with a voter set in its entries: a node in no
//! voter set is a learner, which holds the log and counts for nothing; a change adds or
//! removes one voter, and the nodes use the newest set in their logs, committed or not.
//!
//! One rule a switch each, and a config that turns it off and must fail (spec/README.md):
//! - `learners_uncounted`: a learner's acknowledgement is no part of a quorum, an election's
//!   or a commit's (`LearnerCounted`). Code: only the voters of the membership are asked, and
//!   counted, by the library; `Consensus::open` gives learners no vote to cast.
//! - `one_at_a_time`: a leader appends a change only once its newest one is committed
//!   (`Consensus::change_local` commits each step before the next, and a leader that
//!   finds one pending does not add another: the library refuses it, `InProgress`). Two
//!   changes at once are two voters apart from the committed set, whose majorities need not meet.
//! - `own_term`: a leader appends a change only once an entry of its own term is committed
//!   (the library's leader appends a blank entry at the start of its term and `change_local`
//!   asks for the leader's commit, `Raft::ensure_linearizable`, first). Without it a leader that
//!   was elected on a set a change in flight has since altered may commit a change the next
//!   election cannot see: the known single-server bug (Ongaro, 2015).
//!
//! Invariants: one leader a term (`OneLeaderPerTerm`), and a leader's log holds every entry
//! committed before its term (`NoCommittedLost`), and every commit agrees with the ones before
//! it (`CommittedAgree`).
//!
//! Bounds: five nodes, the first three the voters (the default), the others learners a change may add; three
//! terms; four entries a log (a leader's blank entry at the start of its term, and at most two changes in all: a change, a leader change, and a second change by the new leader, as a `--replace` split across a leader change makes), states one under which of the first three nodes and of the last two is which (`canonicalize`). The atomic steps
//! (an election's votes, an append's prefix) stand for messages, and a vote or an append not
//! sent is a step not taken: loss, and a crash, which drops a leader's role and keeps its term
//! and log (`Crash`).

use crate::checker::{Case, Model, check_safety};

const N: usize = 5;
const L: usize = 4;
const T: u8 = 3;
/// The voters before any change: nodes 0 to 2, the default of three.
const THREE: u8 = 0b00111;
/// Four voters: the single-server bug needs an even set to start from (with three, the
/// majorities of any two sets one step from it meet).
const FOUR: u8 = 0b01111;

/// One entry: its term, and the voter set it makes (a bit a node), 0 for a client's.
type Entry = (u8, u8);

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
struct VState {
    term: [u8; N],
    len: [u8; N],
    log: [[Entry; L]; N],
    /// The nodes that lead the term they are in.
    leader: u8,
    // (what follows is the checker's, not any node's)
    /// How many entries are committed, and which: the log every leader must hold.
    commit: u8,
    committed: [Entry; L],
    /// Who won each term, plus one.
    won: [u8; T as usize + 1],
    changes: u8,
    /// The first invariant a step broke.
    bad: &'static str,
}

struct Voters {
    /// The voters of the log's first entry (`Consensus::open`, `voter_set`).
    init: u8,
    learners_uncounted: bool,
    one_at_a_time: bool,
    own_term: bool,
    /// The orders of the nodes that keep the voters the voters and the learners the learners
    /// (`canonicalize`).
    perms: Vec<[usize; N]>,
    /// The bounds: terms (at most `T`) and changes in all (`pr`'s: 3 and 2).
    terms: u8,
    changes: u8,
}

/// The voters a log makes: its newest change's set, committed or not, else the first.
fn voters_of(log: &[Entry], len: u8, init: u8) -> u8 {
    log[..len as usize]
        .iter()
        .rev()
        .find(|e| e.1 != 0)
        .map_or(init, |e| e.1)
}

fn last_term(log: &[Entry], len: u8) -> u8 {
    len.checked_sub(1).map_or(0, |i| log[i as usize].0)
}

impl Voters {
    fn new(init: u8, learners_uncounted: bool, one_at_a_time: bool, own_term: bool) -> Voters {
        let all = (0..N.pow(N as u32)).map(|mut k| {
            let mut p = [0; N];
            for x in &mut p {
                *x = k % N;
                k /= N;
            }
            p
        });
        let perms = all.filter(|p| {
            (0..N).all(|i| (0..i).all(|j| p[i] != p[j]))
                && (0..N).all(|i| (init >> i & 1) == (init >> p[i] & 1))
        });
        Voters {
            init,
            learners_uncounted,
            one_at_a_time,
            own_term,
            perms: perms.collect(),
            terms: T,
            changes: 2,
        }
    }

    /// Whether `set` carries the vote or the commit of `voters`, and a step that only a learner
    /// carried is the `LearnerCounted` one.
    fn quorum(&self, set: u8, voters: u8) -> (bool, bool) {
        let by_voters = (set & voters).count_ones() * 2 > voters.count_ones();
        if self.learners_uncounted {
            (by_voters, false)
        } else {
            let all = set.count_ones() * 2 > voters.count_ones();
            (all, all && !by_voters)
        }
    }

    fn voters(&self, s: &VState, n: usize) -> u8 {
        voters_of(&s.log[n], s.len[n], self.init)
    }

    /// The leader has committed an entry of its own term.
    fn own_term_committed(&self, s: &VState, l: usize) -> bool {
        (0..s.commit as usize)
            .any(|j| s.committed[j].0 == s.term[l] && s.log[l][j] == s.committed[j])
    }

    /// The newest change in the leader's log is committed (or there is none).
    fn change_settled(&self, s: &VState, l: usize) -> bool {
        match (0..s.len[l] as usize).rev().find(|&j| s.log[l][j].1 != 0) {
            None => true,
            Some(j) => j < s.commit as usize && s.committed[j] == s.log[l][j],
        }
    }
}

impl Model for Voters {
    type State = VState;

    fn init(&self) -> Vec<VState> {
        vec![VState {
            term: [0; N],
            len: [0; N],
            log: [[(0, 0); L]; N],
            leader: 0,
            commit: 0,
            committed: [(0, 0); L],
            won: [0; T as usize + 1],
            changes: 0,
            bad: "",
        }]
    }

    fn next(&self, s: &VState, out: &mut Vec<VState>) {
        for n in 0..N {
            // Crash(n): a leader's role is lost; its term and log are on disk.
            if s.leader & (1 << n) != 0 {
                let mut ns = s.clone();
                ns.leader &= !(1 << n);
                out.push(ns);
            }
        }

        // Elect(c, Q)
        for c in 0..N {
            let own = self.voters(s, c);
            // (a node outside its own voters stands for nothing: a learner never does)
            if own & (1 << c) == 0 || s.term[c] >= self.terms {
                continue;
            }
            let t = s.term[c] + 1;
            for q in 0u8..(1 << N) {
                if q & (1 << c) == 0 {
                    continue;
                }
                let grants = (0..N).filter(|&v| q & (1 << v) != 0).all(|v| {
                    s.term[v] < t
                        && (last_term(&s.log[c], s.len[c]), s.len[c])
                            >= (last_term(&s.log[v], s.len[v]), s.len[v])
                });
                if !grants {
                    continue;
                }
                let (won, by_learner) = self.quorum(q, own);
                if !won {
                    continue;
                }
                let mut ns = s.clone();
                for v in (0..N).filter(|&v| q & (1 << v) != 0) {
                    ns.term[v] = t;
                    ns.leader &= !(1 << v);
                }
                ns.leader |= 1 << c;
                if by_learner {
                    ns.bad = "LearnerCounted";
                }
                let led = &mut ns.won[t as usize];
                if *led != 0 && *led != c as u8 + 1 && ns.bad.is_empty() {
                    ns.bad = "OneLeaderPerTerm";
                }
                *led = c as u8 + 1;
                // (the library's leader appends a blank entry of its term at once)
                if (s.len[c] as usize) < L {
                    ns.log[c][s.len[c] as usize] = (t, 0);
                    ns.len[c] += 1;
                }
                let held = (0..s.commit as usize).all(|j| s.log[c][j] == s.committed[j]);
                if (s.len[c] < s.commit || !held) && ns.bad.is_empty() {
                    ns.bad = "NoCommittedLost";
                }
                out.push(ns);
            }
        }

        for l in (0..N).filter(|&l| s.leader & (1 << l) != 0) {
            // Change(l, x): one voter added or removed.
            let ready = (!self.one_at_a_time || self.change_settled(s, l))
                && (!self.own_term || self.own_term_committed(s, l));
            if ready && s.changes < self.changes && (s.len[l] as usize) < L {
                let v = self.voters(s, l);
                for x in 0..N {
                    let next = v ^ (1 << x);
                    if next == 0 {
                        continue;
                    }
                    let mut ns = s.clone();
                    ns.log[l][s.len[l] as usize] = (s.term[l], next);
                    ns.len[l] += 1;
                    ns.changes += 1;
                    out.push(ns);
                }
            }

            // Replicate(l, f, k): the first k entries of the leader's log, to any node.
            for f in (0..N).filter(|&f| f != l && s.term[f] <= s.term[l]) {
                for k in 1..=s.len[l] {
                    let ku = k as usize;
                    let agrees = (0..ku.min(s.len[f] as usize)).all(|j| s.log[f][j] == s.log[l][j]);
                    let mut ns = s.clone();
                    if ns.term[f] != s.term[l] {
                        ns.leader &= !(1 << f);
                    }
                    ns.term[f] = s.term[l];
                    if !agrees || s.len[f] < k {
                        ns.log[f] = [(0, 0); L];
                        ns.log[f][..ku].copy_from_slice(&s.log[l][..ku]);
                        ns.len[f] = k;
                    }
                    if ns != *s {
                        out.push(ns);
                    }
                }
            }

            // Commit(l, i): an entry of the leader's term, held by a quorum of its voters.
            let own = self.voters(s, l);
            for i in 1..=s.len[l] as usize {
                if s.log[l][i - 1].0 != s.term[l] || i <= s.commit as usize {
                    continue;
                }
                let held: u8 = (0..N)
                    .filter(|&n| s.len[n] as usize >= i && s.log[n][..i] == s.log[l][..i])
                    .fold(0, |m, n| m | 1 << n);
                let (done, by_learner) = self.quorum(held, own);
                if !done {
                    continue;
                }
                let mut ns = s.clone();
                if by_learner {
                    ns.bad = "LearnerCounted";
                }
                for j in 0..i {
                    if j < s.commit as usize {
                        if s.committed[j] != s.log[l][j] && ns.bad.is_empty() {
                            ns.bad = "CommittedAgree";
                        }
                    } else {
                        ns.committed[j] = s.log[l][j];
                    }
                }
                ns.commit = i as u8;
                out.push(ns);
            }
        }
    }

    /// The nodes of each group (the voters before any change, the learners) are alike.
    fn canonicalize(&self, s: VState) -> VState {
        let mask = |m: u8, p: &[usize; N]| {
            (0..N)
                .filter(|&i| m & (1 << i) != 0)
                .fold(0, |a, i| a | 1 << p[i])
        };
        let mut best = s.clone();
        for p in &self.perms {
            {
                let e = |e: Entry| (e.0, mask(e.1, p));
                let mut ns = s.clone();
                for (i, &to) in p.iter().enumerate() {
                    ns.term[to] = s.term[i];
                    ns.len[to] = s.len[i];
                    ns.log[to] = s.log[i].map(e);
                }
                ns.leader = mask(s.leader, p);
                ns.committed = s.committed.map(e);
                ns.won = s.won.map(|w| {
                    if w == 0 {
                        0
                    } else {
                        p[w as usize - 1] as u8 + 1
                    }
                });
                if ns < best {
                    best = ns;
                }
            }
        }
        best
    }

    fn check_inv(&self, s: &VState, _has_next: bool) -> Result<(), &'static str> {
        if s.bad.is_empty() { Ok(()) } else { Err(s.bad) }
    }
}

pub fn cases() -> Vec<Case> {
    // (name, what it must break, the voters it starts from, and the rules:
    // learners_uncounted, one_at_a_time, own_term)
    type Rules = (u8, bool, bool, bool);
    const CASES: [(&str, Option<&str>, Rules); 6] = [
        ("voters/MC_voters", None, (THREE, true, true, true)),
        ("voters/MC_voters_four", None, (FOUR, true, true, true)),
        (
            "voters/MC_voters_learner_counted",
            Some("LearnerCounted"),
            (THREE, false, true, true),
        ),
        (
            "voters/MC_voters_two_at_once",
            Some("OneLeaderPerTerm"),
            (THREE, true, false, true),
        ),
        (
            "voters/MC_voters_no_own_term",
            Some("OneLeaderPerTerm"),
            (FOUR, true, true, false),
        ),
        // (from three the bug is out of reach: a config of the rules, not of a counterexample)
        (
            "voters/MC_voters_no_own_term_three",
            None,
            (THREE, true, true, false),
        ),
    ];
    fn run<const K: usize>() -> crate::checker::CheckResult {
        let (init, a, b, c) = CASES[K].2;
        check_safety(&Voters::new(init, a, b, c))
    }
    let runs: [fn() -> crate::checker::CheckResult; 6] =
        [run::<0>, run::<1>, run::<2>, run::<3>, run::<4>, run::<5>];
    (CASES.iter().zip(runs))
        .map(|(&(name, expect, _), run)| Case {
            name,
            spec: "Voters",
            source_file: file!(),
            expect,
            nightly: false,
            run,
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Each rule off breaks the model. (`own_term`'s counterexample needs `pr`'s bounds, minutes
    /// in a debug build: `MC_voters_no_own_term` there; at small bounds its rule's absence
    /// changes the count below.)
    #[test]
    fn each_rule_off_fails() {
        // (and the states the search took to the counterexample: a step of the rule off
        // changed, or an invariant's check, changes them)
        let off = |v: Voters| {
            let r = check_safety(&v);
            (r.violated, r.distinct)
        };
        let learner = off(Voters::new(THREE, false, true, true));
        assert_eq!(learner, (Some("LearnerCounted"), 37));
        let two = off(Voters::new(THREE, true, false, true));
        assert_eq!(two, (Some("OneLeaderPerTerm"), 144_605));
    }

    /// The rules hold at smaller bounds too (two terms, one change), and the states reached
    /// are as many as the model's steps make: a step changed, or a state told apart from one
    /// it equals (`canonicalize`), changes the count (the mutants of the model are killed
    /// here, not in `pr` alone).
    #[test]
    fn every_rule_holds_at_small_bounds_over_so_many_states() {
        let small = |init, terms, changes| {
            let mut v = Voters::new(init, true, true, true);
            (v.terms, v.changes) = (terms, changes);
            check_safety(&v)
        };
        let counts = [small(THREE, 2, 1), small(FOUR, 2, 1), small(FOUR, 2, 2)];
        assert!(counts.iter().all(|c| c.violated.is_none()), "{counts:?}");
        let distinct: Vec<usize> = counts.iter().map(|c| c.distinct).collect();
        assert_eq!(distinct, vec![40_071, 30_583, 278_257]);
    }
}
