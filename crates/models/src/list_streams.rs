//! A list of the streams (`Control::Streams`; `NodeOf::streams_of_all`, crates/cluster/src/node.rs)
//! while the list of nodes changes. The node that is asked merges what every node says it holds.
//! A stream acknowledged on two nodes must be named, or the answer be an error: a short list
//! reads as "that session does not exist".
//!
//! One stream, acknowledged on both its nodes of the first list, and lists that place it on
//! others. A node goes by a newer list at its own time (Adopt), takes the stream if its list
//! gives it (Copy: a hand-off's or repair's), gives it up once each node its list places it on
//! holds it (Release, `hand_off_stream`), and settles, forgetting its lists before (Settle,
//! `NodeOf::hand_off`). Beside them one node lists: it asks each node once a round, all it knows of
//! at once (`Listing::to_ask`) and then those their answers named. They answer in any order, and any
//! of them may not (the others' steps go on between two answers).
//!
//! Invariant `Whole`: a list that is no error names the stream, unless a node settled without the
//! nodes that alone held it (`leader0_settled_without`), or two nodes were silent in a
//! round, one of them of no list that counts: a machine lost for good, or switched off once it was
//! taken out, must not end every list. `MC_list_streams_window` checks those rounds too and fails:
//! the limit docs/ARCHITECTURE.md states (Listing streams).
//!
//! Invariant `Named`, of a stream acknowledged on one node alone (`copies` 1; `one_copy`): a list
//! without it, that is no error, names a node that did not answer and held it at some time
//! while the others were asked (it moves meanwhile), but for a stream the nodes settled without, as above. So does a short list of those two silent nodes
//! (`MC_list_streams_window_named`). Its lists still place the stream on two nodes.
//!
//! Its rules, and one of the lists', a switch each:
//! - `earlier`: the nodes of the lists a node went by since it last settled are asked too, and
//!   not those of its list alone. Off, as before it: a node dropped from the list holds the
//!   stream and is not asked.
//! - `named`: each answer names the lists its node goes by, and all of them count. Off: those
//!   the asked node went by alone, which forgets them once it settled, before others have.
//! - `rounds`: the nodes are asked as many times as lists were heard of. Off: once. A node asked
//!   before it takes the stream and another asked once it gave it up both hold nothing. A stream
//!   moves at most once for each list after the first, and each move hides it from one round.
//! - `before`: once more than one list was heard of, a node asked after that also names the list it
//!   last settled from. Off: a list all but one node settled from is not known of, if that one
//!   passed over it and the others are settled or silent; and it holds the stream on nodes it alone
//!   names. Those are asked, but their silence is no error: they may have been switched off since,
//!   and would end every list while the next node joins.
//! - `each_list`: the silent nodes are counted against each list. Off: against the asked node's
//!   alone, and both nodes of an earlier list go unheard.
//! - `says_silent`: the answer names each node asked that did not answer in a round, whichever list
//!   named it. Off, as before it: the list is short and says nothing.
//!
//! The lists that count are those a node goes by, of the newest heard of and the one before it: all
//! nodes but one have settled from an older one, and a node that was away or wiped may name it, and
//! with it nodes taken out long since.
//!
//! A list is given once at most one node has not settled under the one before (`leader0-node
//! place`, Replace rule Settle): `gated`. Off, as `place --force`, the scenes of four nodes hold
//! too (`MC_list_streams_forced`); more nodes, and more lists forced, are not checked.
//!
//! Abstracted: a stream has two nodes by every list, so a list needs all but one of each list's
//! nodes. No node restarts: one that does names the list before its own from its disk
//! (`Members::before`), but neither a config's nor, before it settles, one older.

use crate::checker::{Case, CheckResult, Model, check_safety};

const NODES: usize = 6;
const LISTS: usize = 3;
/// No list.
const NONE: u8 = LISTS as u8;
/// Nodes an acknowledged stream is sure to be on.
const ON: usize = 2;

/// A list: its nodes, and those it places the stream on.
type Listed = (&'static [usize], [usize; 2]);

/// The lists the cluster goes by in turn, and the node that is asked.
struct Scene {
    lists: &'static [Listed],
    asked: usize,
}

const ALL: &[usize] = &[0, 1, 2, 3];

const SCENES: [Scene; 6] = [
    // one of the stream's nodes is dropped; the node asked is none of them
    Scene {
        lists: &[(ALL, [0, 1]), (&[0, 2, 3], [0, 2])],
        asked: 3,
    },
    // both are, for two others
    Scene {
        lists: &[(ALL, [0, 1]), (&[2, 3], [2, 3])],
        asked: 2,
    },
    // it moves between nodes that stay
    Scene {
        lists: &[(ALL, [0, 1]), (ALL, [2, 3])],
        asked: 3,
    },
    // the node asked is dropped
    Scene {
        lists: &[(ALL, [0, 1]), (&[0, 1, 2], [1, 2])],
        asked: 3,
    },
    // it moves twice: there and back
    Scene {
        lists: &[(ALL, [0, 1]), (ALL, [2, 3]), (ALL, [0, 1])],
        asked: 3,
    },
    // and a node dropped by each list
    Scene {
        lists: &[(ALL, [0, 1]), (&[1, 2, 3], [1, 2]), (&[2, 3], [2, 3])],
        asked: 3,
    },
];

/// A node a list drops comes back by the next, straight from the first: it never went by the one
/// between, by which the stream moved while it was away. The stream moves on, to nodes of all
/// three lists but the one that was away. Six nodes: many states, so these have cases of their own.
const BACK: [Scene; 1] = [Scene {
    lists: &[
        (&[0, 1, 2, 3, 4, 5], [0, 1]),
        (&[0, 1, 2, 3, 5], [2, 3]),
        (&[0, 1, 2, 3, 4, 5], [4, 5]),
    ],
    asked: 2,
}];

/// As `BACK`, and the nodes the stream moved to are of the list between alone.
const PASSED: [Scene; 1] = [Scene {
    lists: &[
        (&[0, 1, 4, 5], [0, 1]),
        (&[0, 1, 2, 3, 5], [2, 3]),
        (&[0, 1, 4, 5], [4, 5]),
    ],
    asked: 4,
}];

/// The stream keeps a node, and the other it goes to joins by the last list.
const KEEPS: [Scene; 1] = [Scene {
    lists: &[
        (&[0, 1, 4], [0, 1]),
        (&[0, 1, 2, 3], [2, 3]),
        (&[0, 1, 2, 4], [2, 4]),
    ],
    asked: 0,
}];

#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Debug)]
struct Node {
    /// The list it goes by, and those it went by since it last settled.
    by: u8,
    since: [bool; LISTS],
    /// The list before it as it last settled (`NONE`: it never did).
    before: u8,
    holds: bool,
}

/// What the answers said of a list: nothing, that a node settled from it (its nodes are asked, and
/// their silence is no error), or that a node goes by it.
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Debug)]
enum Heard {
    Not,
    Before,
    By,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Debug)]
struct State {
    scene: u8,
    /// The newest list given.
    given: u8,
    nodes: [Node; NODES],
    /// A node settled without the nodes that alone held the stream.
    forgot: bool,
    /// This round's nodes asked, whether each answered.
    asked: [Option<bool>; NODES],
    /// The nodes asked at once whose answers are to come, and whether they were told that the list
    /// changes (rule `before`).
    out: [bool; NODES],
    told: bool,
    /// The lists heard of, the rounds done.
    heard: [Heard; LISTS],
    rounds: u8,
    /// The list was given without the stream.
    short: bool,
    /// The nodes the answer will name, as they did not answer (rule `says_silent`), and those that
    /// held the stream at some time since the list was asked for (both followed for `Named` alone).
    named: [bool; NODES],
    held: [bool; NODES],
}

struct ListStreams {
    scenes: &'static [Scene],
    earlier: bool,
    named: bool,
    rounds: bool,
    before: bool,
    each_list: bool,
    gated: bool,
    window: bool,
    /// `Named` is checked, and not `Whole`; and whether the stream was acknowledged on one node.
    named_silent: bool,
    one_copy: bool,
    says_silent: bool,
}

impl ListStreams {
    /// The node's own list places the stream on it.
    fn its_own(&self, s: &State, n: usize) -> bool {
        self.scenes[s.scene as usize].lists[s.nodes[n].by as usize]
            .1
            .contains(&n)
    }

    /// The nodes to ask next, all at once: those left of the lists heard of.
    fn to_ask(&self, s: &State) -> Vec<usize> {
        let scene = &self.scenes[s.scene as usize];
        let of = |n: &usize| {
            let lists = scene.lists.iter().zip(s.heard);
            *n == scene.asked
                || lists
                    .into_iter()
                    .any(|(l, h)| h != Heard::Not && l.0.contains(n))
        };
        let left = (0..NODES).filter(|n| s.asked[*n].is_none());
        left.filter(of).collect()
    }

    /// Node `n` answers: what it holds, and the lists it goes by.
    fn hears(&self, s: &mut State, n: usize) {
        let me = n == self.scenes[s.scene as usize].asked;
        s.asked[n] = Some(true);
        if me || self.named {
            let Node {
                by, since, before, ..
            } = s.nodes[n];
            let changing = s.told;
            s.heard[by as usize] = Heard::By;
            if self.before && changing && before != NONE {
                let h = &mut s.heard[before as usize];
                *h = Heard::Before.max(*h);
            }
            for l in (0..LISTS).filter(|l| self.earlier && since[*l]) {
                s.heard[l] = Heard::By;
            }
        }
    }

    /// Those left are asked at once, told what was heard till now.
    fn asks(&self, mut s: State) -> State {
        let left = self.to_ask(&s);
        s.out = std::array::from_fn(|n| left.contains(&n));
        s.told = s.heard.iter().filter(|h| **h != Heard::Not).count() > 1;
        s
    }

    /// Every node of the lists heard of was asked, and none named the stream: the state after,
    /// with the list short or another round to come. None: an error.
    fn round_ends(&self, mut s: State) -> Option<State> {
        let scene = &self.scenes[s.scene as usize];
        let silent = |l: &Listed| l.0.iter().filter(|n| s.asked[**n] == Some(false)).count();
        let own = s.nodes[scene.asked].by as usize;
        let newest = (0..LISTS).rev().find(|i| s.heard[*i] != Heard::Not);
        let counts = |i: usize| {
            let late = Some(i + 1) >= newest;
            s.heard[i] == Heard::By && late && (self.each_list || i == own)
        };
        let mut lists = scene.lists.iter().enumerate();
        if lists.any(|(i, l)| counts(i) && silent(l) >= ON) {
            return None;
        }
        // (the limit: one of the silent is of no list that counts, so it may be gone for good;
        // `window` checks those rounds too)
        let mut silent = (0..NODES).filter(|n| s.asked[*n] == Some(false));
        let known =
            |n: usize| (0..scene.lists.len()).any(|i| counts(i) && scene.lists[i].0.contains(&n));
        if self.each_list
            && !self.window
            && silent.clone().count() >= ON
            && silent.any(|n| !known(n))
        {
            return None;
        }
        s.asked = [None; NODES];
        s.rounds += 1;
        let lists = s.heard.iter().filter(|h| **h != Heard::Not).count();
        s.short = !self.rounds || s.rounds as usize >= lists;
        Some(self.asks(s))
    }
}

impl Model for ListStreams {
    type State = State;

    fn init(&self) -> Vec<State> {
        let node = |n: usize| Node {
            by: 0,
            since: [false; LISTS],
            before: NONE,
            holds: n < if self.one_copy { 1 } else { ON },
        };
        let of = |scene| State {
            scene,
            given: 0,
            nodes: std::array::from_fn(node),
            forgot: false,
            asked: [None; NODES],
            out: std::array::from_fn(|n| n == self.scenes[scene as usize].asked),
            told: false,
            heard: [Heard::Not; LISTS],
            rounds: 0,
            short: false,
            named: [false; NODES],
            held: std::array::from_fn(|n| self.named_silent && node(n).holds),
        };
        (0..self.scenes.len() as u8).map(of).collect()
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        // (nothing to check after: the list was given, or its stream may be missing)
        if s.short || s.forgot {
            return;
        }
        let scene = &self.scenes[s.scene as usize];
        // Give
        let settled =
            |n: &&usize| s.nodes[**n].by >= s.given && s.nodes[**n].since == [false; LISTS];
        let on = scene.lists[s.given as usize].0;
        let unsettled = on.len() - on.iter().filter(settled).count();
        if (s.given as usize) + 1 < scene.lists.len() && (!self.gated || unsettled <= 1) {
            let mut ns = *s;
            ns.given += 1;
            out.push(ns);
        }
        // (a node of no list is none)
        for n in (0..NODES).filter(|n| scene.lists.iter().any(|l| l.0.contains(n))) {
            let me = s.nodes[n];
            // Adopt
            for l in me.by + 1..=s.given {
                let mut ns = *s;
                ns.nodes[n].since[me.by as usize] = true;
                ns.nodes[n].by = l;
                out.push(ns);
            }
            // Copy
            if self.its_own(s, n) && !me.holds && s.nodes.iter().any(|p| p.holds) {
                let mut ns = *s;
                ns.nodes[n].holds = true;
                ns.held[n] |= self.named_silent;
                out.push(ns);
            }
            // Release (a node vouches for a stream only while it is its own by its own list)
            let (members, places) = scene.lists[me.by as usize];
            let vouches = |p: &usize| s.nodes[*p].holds && self.its_own(s, *p);
            if me.holds && !self.its_own(s, n) && places.iter().all(vouches) {
                let mut ns = *s;
                ns.nodes[n].holds = false;
                out.push(ns);
            }
            // Settle: every node of its list goes by it or a newer one, and each node an earlier
            // list alone names does, or does not answer (`peers_go_by`); it holds what they hold
            // of its own (`follow_all`)
            let goes = |p: &usize| s.nodes[*p].by >= me.by;
            let handed_off = self.its_own(s, n) || !me.holds;
            if me.since != [false; LISTS] && handed_off && members.iter().all(goes) {
                let dropped: Vec<usize> = (0..NODES)
                    .filter(|p| *p != n && !members.contains(p))
                    .filter(|p| (0..LISTS).any(|l| me.since[l] && scene.lists[l].0.contains(p)))
                    .collect();
                let holds = |p: &usize| s.nodes[*p].holds;
                // (which of them answer: all that can, or none)
                for up in [true, false] {
                    let hears = dropped.iter().filter(|_| up);
                    if !hears.clone().all(goes) {
                        continue;
                    }
                    let mut ns = *s;
                    let lacks = self.its_own(s, n) && !me.holds;
                    if lacks && (members.iter().chain(hears)).any(holds) {
                        ns.nodes[n].holds = true;
                        ns.held[n] |= self.named_silent;
                    } else if lacks {
                        ns.forgot = true;
                    }
                    ns.nodes[n].before = me.since.iter().rposition(|l| *l).unwrap() as u8;
                    let left = (0..NODES).filter(|p| s.nodes[*p].holds && !dropped.contains(p));
                    ns.forgot |= !up && left.count() == 0;
                    ns.nodes[n].since = [false; LISTS];
                    out.push(ns);
                }
            }
        }
        // Hear one of the nodes asked, or not; those left are asked once all were, and the round
        // ends with none left
        for n in (0..NODES).filter(|n| s.out[*n]) {
            // (one that holds the stream names it: the list is whole or an error, whatever is
            // heard after)
            let hear = (!s.nodes[n].holds).then(|| {
                let mut hear = *s;
                self.hears(&mut hear, n);
                hear
            });
            let silent = (n != scene.asked).then(|| {
                let mut silent = *s;
                silent.asked[n] = Some(false);
                silent.named[n] |= self.named_silent && self.says_silent;
                silent
            });
            for mut ns in [hear, silent].into_iter().flatten() {
                ns.out[n] = false;
                match ns.out.contains(&true) {
                    true => out.push(ns),
                    false if self.to_ask(&ns).is_empty() => out.extend(self.round_ends(ns)),
                    false => out.push(self.asks(ns)),
                }
            }
        }
    }

    fn check_inv(&self, s: &State, _has_next: bool) -> Result<(), &'static str> {
        if s.short && !s.forgot && !self.named_silent {
            return Err("Whole");
        }
        let says = (0..NODES).any(|n| s.named[n] && s.held[n]);
        if s.short && !s.forgot && !says {
            return Err("Named");
        }
        Ok(())
    }
}

fn run(scenes: &'static [Scene], rules: [bool; 6]) -> CheckResult {
    checks(scenes, rules, false)
}

/// `rules`: `earlier`, `named`, `rounds`, `before`, `each_list`, `gated`.
fn checks(scenes: &'static [Scene], rules: [bool; 6], window: bool) -> CheckResult {
    let [earlier, named, rounds, before, each_list, gated] = rules;
    check_safety(&ListStreams {
        scenes,
        earlier,
        named,
        rounds,
        before,
        each_list,
        gated,
        window,
        named_silent: false,
        one_copy: false,
        says_silent: true,
    })
}

/// `Named`, every other rule on.
fn names(scenes: &'static [Scene], one_copy: bool, says_silent: bool) -> CheckResult {
    check_safety(&ListStreams {
        scenes,
        earlier: true,
        named: true,
        rounds: true,
        before: true,
        each_list: true,
        gated: true,
        window: true,
        named_silent: true,
        one_copy,
        says_silent,
    })
}

pub fn cases() -> Vec<Case> {
    let case = |name, expect, run| Case {
        name,
        spec: "ListStreams",
        source_file: file!(),
        expect,
        nightly: false,
        run,
    };
    let whole = Some("Whole");
    let mut all = vec![
        case("list_streams/MC_list_streams", None, || {
            run(&SCENES, [true; 6])
        }),
        case("list_streams/MC_list_streams_newest", whole, || {
            run(&SCENES, [false, true, true, true, true, true])
        }),
        case("list_streams/MC_list_streams_own", whole, || {
            run(&SCENES, [true, false, true, true, true, true])
        }),
        case("list_streams/MC_list_streams_once", whole, || {
            run(&SCENES, [true, true, false, true, true, true])
        }),
        case("list_streams/MC_list_streams_one_count", whole, || {
            run(&SCENES, [true, true, true, true, false, true])
        }),
        case("list_streams/MC_list_streams_unnamed", whole, || {
            run(&PASSED, [true, true, true, false, true, true])
        }),
        case("list_streams/MC_list_streams_forced", None, || {
            run(&SCENES, [true, true, true, true, true, false])
        }),
        case("list_streams/MC_list_streams_keeps", None, || {
            run(&KEEPS, [true; 6])
        }),
        // (the limit, pinned: two nodes silent, one that only a list settled from names)
        case("list_streams/MC_list_streams_window", whole, || {
            checks(&KEEPS, [true; 6], true)
        }),
        case("list_streams/MC_list_streams_one_copy", None, || {
            names(&SCENES, true, true)
        }),
        case(
            "list_streams/MC_list_streams_one_copy_unsaid",
            Some("Named"),
            || names(&SCENES, true, false),
        ),
        case("list_streams/MC_list_streams_window_named", None, || {
            names(&KEEPS, false, true)
        }),
        case("list_streams/Nightly_list_streams_back", None, || {
            run(&BACK, [true; 6])
        }),
        case("list_streams/Nightly_list_streams_passed", None, || {
            run(&PASSED, [true; 6])
        }),
    ];
    for c in &mut all {
        c.nightly = c.name.contains("/Nightly_");
    }
    all
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_case_ends_as_it_should_over_so_many_states() {
        let of = |c: Case| {
            let r = (c.run)();
            assert_eq!(r.violated, c.expect, "{}", c.name);
            r.distinct
        };
        // (those of `BACK` and `PASSED` are millions of states: the checker's own runs')
        let distinct: Vec<usize> = cases().into_iter().take(5).map(of).collect();
        assert_eq!(distinct, [122_271, 631, 4_281, 6_325, 2_188]);
        let named = |c: &Case| c.name.ends_with("_unsaid") || c.name.ends_with("_window_named");
        assert_eq!(cases().into_iter().filter(named).map(of).count(), 2);
    }
}
