//! What a reader is told while the list of nodes changes how many nodes a stream is on, or takes
//! out more than one of them (`ListChange`): the counterpart of `Placement`
//! (crates/models/src/mesh_b.rs), which has one count of copies and no gate on the lists.

use crate::checker::{Case, CheckResult, Model, check_safety};

const NODES: usize = 5;
const LISTS: usize = 3;
/// How many of the stream's nodes acknowledge a batch: the SDKs' producers' copies.
const COPIES: u32 = 2;

fn has(set: u8, i: usize) -> bool {
    set & (1 << i) != 0
}

fn members(set: u8) -> impl Iterator<Item = usize> {
    (0..8).filter(move |&i| has(set, i))
}

/// How many of a stream's nodes `of` an acknowledged batch may miss: a reader needs one more
/// "nothing more" than that (`Consumer::poll_batches`' `need`, in every SDK).
fn slack(of: u8) -> u32 {
    of.count_ones().saturating_sub(COPIES)
}

/// A list as a node reads it: the cluster's nodes, and the stream's by its rules.
#[derive(Clone, Copy)]
struct List {
    nodes: u8,
    stream: u8,
}

/// One stream and one batch while the list of nodes changes, each node learning of it in its own
/// time. `Give` is `leader0-node place`; `Store(n)` a client's, a peer's or repair's batch taken
/// durably (`Node::takes`); `Acknowledge(n)` counts the stream's nodes by the list and by each
/// list since the node settled (`Node::joint`); `Release(n)` is `Node::hand_off_stream`, every
/// vouch in one step; `Settle(n)` is `Node::peers_go_by`, the follow after it and
/// `Node::record_handed_off`; `Look(n)` is `Node::look`, here of one peer (the code: `heard_half`). Nodes crash and
/// start again.
///
/// Invariants: `EndCoversAcked` (a reader asks any node that is up which nodes the stream is on,
/// and is told "nothing more" by as many of those as make it caught up: one of them has every
/// acknowledged batch) and `SettlesAgain` (once every node is up, their own steps settle them
/// all, so the next list is given and a reader is told the end).
///
/// Fault bound: of the nodes the newest list takes out, no two that went down after it was given
/// are down at once. Two that acknowledged a batch and both stop before either handed it off
/// leave no node that knows of it (spec/README.md, Not verified).
///
/// Rules, a switch each:
/// - `gate`: `place` gives no list while more than one node has not settled under the newest
///   (`cli::unsettled`).
/// - `one_out`: a list that takes out a node that does not answer takes out no other
///   (`cli::silent_out`). Off: the other may hold the only copy left up of what the two had, and
///   nothing waits for it once it is down too.
/// - `fewer_silent`: a node that has not settled since a list by which the stream was on more
///   nodes says nothing more of none (`Node::fewer`, `Ext::unsettled`). Off: one that
///   lacks the batch answers a reader that needs one answer.
/// - `fewer_names`: and names the stream's nodes by those lists too (`Node::named`). Off: the
///   reader needs one answer, and has it from a node still on the list before.
/// - `look_names`: a node that has not looked since it started names no stream's nodes
///   (`Control::Nodes`). Off: one a list took out while it was down names the fewer nodes of the
///   list it was on, and one of those lacks the batch.
/// - `out_names`: nor does one its own list leaves out (`Members::member`); in the code it asks a
///   node of its list, whose answer is among those checked. Off: up and settled
///   on the list that took it out, it is told of no later one, and names the nodes by its own.
/// - `asks_again`: a reader told "nothing more" by nodes it was told of before asks which they are
///   now before it is caught up (`Consumer::poll_batches`, in every SDK). Off: copies raised since,
///   it needs one answer by the nodes it kept (`State::kept`), and has it from one that lacks the
///   batch.
/// - `checks_first`: a node's "nothing more" is of a read begun once it had settled
///   under the list it goes by (`LocalNode::serve_control`, `ReadCursor`). Off: it finds nothing (`State::found`), is repaired
///   and settles, and answers what it found.
/// - `still_on`: a node says "nothing more" only of a stream that is its own by the list it goes by
///   when it answers (`LocalNode::has_all`). Off: it takes a list that drops it while it serves the
///   read, hands the batch off and lets it go, and its answer is all a reader needs that a node
///   on the list before told of it.
struct ListChange {
    lists: [List; LISTS],
    latest: u8,
    rules: Rules,
}

#[derive(Clone, Copy)]
struct Rules {
    gate: bool,
    one_out: bool,
    fewer_silent: bool,
    fewer_names: bool,
    look_names: bool,
    out_names: bool,
    asks_again: bool,
    checks_first: bool,
    still_on: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct State {
    /// The newest list given, the list each node goes by, and those it went by since it settled
    /// (`Node::since`: a bit per list).
    given: u8,
    ver: [u8; NODES],
    since: [u8; NODES],
    /// The nodes that hold the batch, those an accepting node heard say so, and whether it is
    /// acknowledged.
    has: u8,
    conf: u8,
    acked: bool,
    up: u8,
    looked: u8,
    /// The nodes the newest list took out that went down since it was given, and are down.
    fell: u8,
    /// The nodes a reader was told of and goes by still; 0: none (always, by rule `asks_again`).
    kept: u8,
    /// The nodes that found nothing for a reader since the batch was acknowledged, and have not
    /// answered; 0 by rule `checks_first`: one that has settled finds what it then answers.
    found: u8,
}

impl ListChange {
    fn nodes(&self) -> u8 {
        self.lists.iter().fold(0, |m, l| m | l.nodes)
    }

    fn list(&self, v: u8) -> List {
        self.lists[v as usize]
    }

    fn stream(&self, s: &State, n: usize) -> u8 {
        self.list(s.ver[n]).stream
    }

    fn since(&self, s: &State, n: usize) -> impl Iterator<Item = List> {
        members(s.since[n]).map(|v| self.lists[v])
    }

    /// The stream's nodes by the lists since `n` settled by which a batch may miss more of them
    /// (`Node::fewer`).
    fn fewer(&self, s: &State, n: usize) -> u8 {
        let its = slack(self.stream(s, n));
        (self.since(s, n))
            .filter(|l| slack(l.stream) > its)
            .fold(0, |m, l| m | l.stream)
    }

    /// The nodes `n` tells a reader the stream is on (`Control::Nodes`).
    fn named(&self, s: &State, n: usize) -> Option<u8> {
        let more = match self.rules.fewer_names {
            true => self.fewer(s, n),
            false => 0,
        };
        let says = has(s.up, n)
            && (has(s.looked, n) || !self.rules.look_names)
            && (has(self.list(s.ver[n]).nodes, n) || !self.rules.out_names);
        says.then_some(self.stream(s, n) | more)
    }

    /// Whether `n` tells a reader "nothing more", holding no batch or before it did: it is up,
    /// looked, holds the stream, and is not new to it (`Ext::unsettled`).
    fn ends(&self, s: &State, n: usize) -> bool {
        // (by rule `still_on` off, one a list before its own placed the stream on too: the others
        // pass the read on)
        let was_on = |n| (0..=s.ver[n]).any(|v| has(self.list(v).stream, n));
        has(s.up & s.looked & (!s.has | s.found), n)
            && (has(self.stream(s, n), n) || !self.rules.still_on && was_on(n))
            && self.since(s, n).all(|l| has(l.stream, n))
            && (!self.rules.fewer_silent || self.fewer(s, n) == 0)
    }

    fn keeps(&self, s: &State) -> bool {
        !self.rules.asks_again && s.kept == 0
    }

    fn acks(&self, s: &State, n: usize) -> bool {
        let on = |of: u8| (s.conf & of).count_ones() >= COPIES;
        has(s.up & s.looked & s.conf & self.stream(s, n), n)
            && on(self.stream(s, n))
            && self.since(s, n).all(|l| on(l.stream))
    }

    fn learn(s: &mut State, n: usize, v: u8) {
        if v > s.ver[n] {
            s.since[n] |= 1 << s.ver[n];
            s.ver[n] = v;
        }
    }

    fn settles(&self, s: &State, n: usize) -> bool {
        let list = self.list(s.ver[n]);
        let others = self.since(s, n).fold(list.nodes, |m, l| m | l.nodes) & !(1 << n);
        let go_by = members(others).all(|m| match has(s.up, m) {
            true => s.ver[m] >= s.ver[n],
            false => !has(list.nodes, m), // (settled without: `silent_of`)
        });
        let done = match has(list.stream, n) {
            true => s.has & s.up & others == 0 || has(s.has, n), // followed
            false => !has(s.has, n),                             // handed off
        };
        has(s.up & s.looked, n) && s.since[n] != 0 && go_by && done
    }

    /// The nodes list `v` takes out.
    fn out(&self, v: u8) -> u8 {
        match v {
            0 => 0,
            v => self.list(v - 1).nodes & !self.list(v).nodes,
        }
    }

    /// Whether `place` gives the next list.
    fn gives(&self, s: &State) -> bool {
        if s.given >= self.latest {
            return false;
        }
        let settled = |n: usize| has(s.up, n) && s.ver[n] == s.given && s.since[n] == 0;
        let stand = members(self.nodes())
            .filter(|&n| !settled(n))
            .fold(0u8, |m, n| m | 1 << n);
        let out = self.out(s.given + 1);
        (!self.rules.gate || stand.count_ones() <= 1)
            && (!self.rules.one_out || out & !s.up == 0 || out.count_ones() == 1)
    }

    fn releases(&self, s: &State, n: usize) -> bool {
        let its = self.stream(s, n);
        has(s.up & s.has & !its, n)
            && members(its).all(|m| has(s.up & s.has, m) && has(self.stream(s, m), m))
    }

    /// `SettlesAgain`: with every node up, looking, learning, repair, hand-off and settling
    /// alone settle them all.
    fn settles_again(&self, s: &State) -> bool {
        let mut s = *s;
        s.up = self.nodes();
        s.looked = s.up;
        let given = s.given;
        for n in members(s.up) {
            Self::learn(&mut s, n, given);
        }
        if s.has != 0 {
            s.has |= self.list(s.given).stream;
        }
        for n in members(s.up) {
            if self.releases(&s, n) {
                s.has &= !(1 << n);
            }
        }
        members(s.up).all(|n| s.since[n] == 0 || self.settles(&s, n))
    }
}

impl Model for ListChange {
    type State = State;

    fn init(&self) -> Vec<State> {
        vec![State {
            given: 0,
            ver: [0; NODES],
            since: [0; NODES],
            has: 0,
            conf: 0,
            acked: false,
            up: self.nodes(),
            looked: self.nodes(),
            fell: 0,
            kept: 0,
            found: 0,
        }]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        // Give
        if self.gives(s) {
            out.push(State {
                given: s.given + 1,
                fell: 0,
                ..*s
            });
        }
        for n in members(self.nodes()) {
            let bit = 1u8 << n;
            if !has(s.up, n) {
                // Restart
                out.push(State {
                    up: s.up | bit,
                    fell: s.fell & !bit,
                    ..*s
                });
                continue;
            }
            // Crash
            let fell = self.out(s.given) & bit;
            if fell == 0 || s.fell == 0 {
                out.push(State {
                    up: s.up & !bit,
                    looked: s.looked & !bit,
                    fell: s.fell | fell,
                    found: s.found & !bit,
                    ..*s
                });
            }
            // Store, and again for a batch it holds
            let takes = has(self.stream(s, n), n) || self.since(s, n).any(|l| has(l.stream, n));
            if !has(s.conf, n) && takes {
                out.push(State {
                    has: s.has | bit,
                    conf: s.conf | bit,
                    ..*s
                });
            }
            // Acknowledge
            if !s.acked && self.acks(s, n) {
                out.push(State { acked: true, ..*s });
            }
            // Learn: from the operator's command, or a peer
            for v in s.ver[n] + 1..=s.given {
                let mut ns = *s;
                Self::learn(&mut ns, n, v);
                out.push(ns);
            }
            // Keep: a reader is told
            if let Some(named) = self.named(s, n).filter(|_| self.keeps(s)) {
                out.push(State { kept: named, ..*s });
            }
            // Find: a read finds nothing
            if !self.rules.checks_first && s.acked && !has(s.has | s.found, n) {
                out.push(State {
                    found: s.found | bit,
                    ..*s
                });
            }
            // Look: one peer's list, of those it knows
            if !has(s.looked, n) {
                for p in members(self.list(s.ver[n]).nodes & s.up & !bit) {
                    let mut ns = *s;
                    Self::learn(&mut ns, n, s.ver[p]);
                    ns.looked |= bit;
                    out.push(ns);
                }
            }
            // Release
            if self.releases(s, n) {
                out.push(State {
                    has: s.has & !bit,
                    ..*s
                });
            }
            // Settle
            if self.settles(s, n) {
                let mut ns = *s;
                ns.since[n] = 0;
                out.push(ns);
            }
        }
    }

    fn check_inv(&self, s: &State, _has_next: bool) -> Result<(), &'static str> {
        if s.acked {
            let kept = Some(s.kept).filter(|&k| k != 0);
            for named in (members(self.nodes()).filter_map(|n| self.named(s, n))).chain(kept) {
                // (any so many of them that answer make the reader caught up)
                let lack = members(named).filter(|&n| self.ends(s, n)).count();
                if lack as u32 > slack(named) {
                    return Err("EndCoversAcked");
                }
            }
        }
        match self.settles_again(s) {
            true => Ok(()),
            false => Err("SettlesAgain"),
        }
    }
}

const fn list(nodes: u8, stream: u8) -> List {
    List { nodes, stream }
}

const A: u8 = 1;
const B: u8 = 1 << 1;
const C: u8 = 1 << 2;
const D: u8 = 1 << 3;
const E: u8 = 1 << 4;

/// Copies lowered from three to two: {a, b, c} becomes {a, b}, d on the list and not the
/// stream's.
const LOWERED: [List; LISTS] = [
    list(A | B | C | D, A | B | C),
    list(A | B | C | D, A | B),
    list(A | B | C | D, A | B),
];
/// Lowered by a list that takes out b, one of the stream's: {a, b, c} becomes {a, d}.
const LOWERED_OUT: [List; LISTS] = [
    list(A | B | C | D, A | B | C),
    list(A | C | D, A | D),
    list(A | C | D, A | D),
];
/// Lowered, then raised again: {a, b, c}, {a, b}, {a, b, d}.
const LOWERED_RAISED: [List; LISTS] = [
    list(A | B | C | D, A | B | C),
    list(A | B | C | D, A | B),
    list(A | B | C | D, A | B | D),
];
/// Copies raised from two to three by the list that takes out d, no node of the stream's:
/// {a, b} becomes {a, b, c}.
const RAISED: [List; LISTS] = [
    list(A | B | C | D, A | B),
    list(A | B | C, A | B | C),
    list(A | B | C, A | B | C),
];
/// d taken out, then copies raised.
const OUT_THEN_RAISED: [List; LISTS] = [
    list(A | B | C | D, A | B),
    list(A | B | C, A | B),
    list(A | B | C, A | B | C),
];
/// e, a holder, taken out, then a and b: {a, e} becomes {a, b}, then {c, d}.
const HOLDERS: [List; LISTS] = [
    list(A | B | C | D | E, A | E),
    list(A | B | C | D, A | B),
    list(C | D, C | D),
];

/// a, one of the two the stream is on, taken out: {a, b} becomes {b, c}.
const ONE_OUT: [List; LISTS] = [
    list(A | B | C, A | B),
    list(B | C, B | C),
    list(B | C, B | C),
];
/// Both of the stream's nodes taken out: {a, b} becomes {c, d}.
const BOTH: [List; LISTS] = [
    list(A | B | C | D, A | B),
    list(C | D, C | D),
    list(C | D, C | D),
];

const ALL: Rules = Rules {
    gate: true,
    one_out: true,
    fewer_silent: true,
    fewer_names: true,
    look_names: true,
    out_names: true,
    asks_again: true,
    checks_first: true,
    still_on: true,
};

fn go(lists: [List; LISTS], latest: u8, rules: Rules) -> CheckResult {
    check_safety(&ListChange {
        lists,
        latest,
        rules,
    })
}

pub fn cases() -> Vec<Case> {
    type Run = fn() -> CheckResult;
    let case = |name, expect, run: Run| Case {
        name,
        spec: "ListChange",
        source_file: file!(),
        expect,
        nightly: false,
        run,
    };
    let holds = |name, run| case(name, None, run);
    let fails = |name, run| case(name, Some("EndCoversAcked"), run);
    vec![
        holds("lists/MC_lists_lowered", || go(LOWERED, 1, ALL)),
        holds("lists/MC_lists_lowered_out", || go(LOWERED_OUT, 1, ALL)),
        holds("lists/MC_lists_lowered_raised", || {
            go(LOWERED_RAISED, 2, ALL)
        }),
        holds("lists/MC_lists_raised", || go(RAISED, 1, ALL)),
        holds("lists/MC_lists_out_then_raised", || {
            go(OUT_THEN_RAISED, 2, ALL)
        }),
        holds("lists/MC_lists_both", || go(BOTH, 1, ALL)),
        holds("lists/MC_lists_holders", || go(HOLDERS, 2, ALL)),
        // (each rule off)
        fails("lists/MC_lists_lowered_unnamed", || {
            go(
                LOWERED,
                1,
                Rules {
                    fewer_names: false,
                    ..ALL
                },
            )
        }),
        fails("lists/MC_lists_lowered_unsettled", || {
            go(
                LOWERED,
                1,
                Rules {
                    fewer_silent: false,
                    ..ALL
                },
            )
        }),
        fails("lists/MC_lists_lowered_settled_since", || {
            go(
                LOWERED,
                1,
                Rules {
                    checks_first: false,
                    ..ALL
                },
            )
        }),
        holds("lists/MC_lists_one_out", || go(ONE_OUT, 1, ALL)),
        fails("lists/MC_lists_one_out_answers", || {
            go(
                ONE_OUT,
                1,
                Rules {
                    still_on: false,
                    ..ALL
                },
            )
        }),
        fails("lists/MC_lists_raised_unlooked", || {
            go(
                RAISED,
                1,
                Rules {
                    look_names: false,
                    ..ALL
                },
            )
        }),
        fails("lists/MC_lists_out_named", || {
            go(
                OUT_THEN_RAISED,
                2,
                Rules {
                    out_names: false,
                    ..ALL
                },
            )
        }),
        fails("lists/MC_lists_raised_kept", || {
            go(
                RAISED,
                1,
                Rules {
                    asks_again: false,
                    ..ALL
                },
            )
        }),
        fails("lists/MC_lists_both_out", || {
            go(
                BOTH,
                1,
                Rules {
                    one_out: false,
                    ..ALL
                },
            )
        }),
        fails("lists/MC_lists_holders_out", || {
            go(
                HOLDERS,
                2,
                Rules {
                    one_out: false,
                    ..ALL
                },
            )
        }),
        fails("lists/MC_lists_ungated", || {
            go(LOWERED_RAISED, 2, Rules { gate: false, ..ALL })
        }),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Why: a change to the model that turns a config green or red, or reaches other states,
    /// fails a test and not the `pr` run alone; and each switch is a rule only if the model
    /// fails without it.
    #[test]
    fn the_configs_give_their_outcomes() {
        for c in cases()
            .iter()
            .filter(|c| c.name != "lists/MC_lists_holders")
        {
            assert_eq!((c.run)().violated, c.expect, "{}", c.name);
        }
        let space = |lists, latest| go(lists, latest, ALL).distinct;
        assert_eq!(space(LOWERED, 1), 29_646);
        assert_eq!(space(RAISED, 1), 32_481);
        assert_eq!(space(BOTH, 1), 45_171);
    }

    /// Why: a config whose list lacks a node can give the same outcome, and checks less than its
    /// name says.
    #[test]
    fn each_config_s_lists_have_as_many_nodes_as_it_says() {
        let n = |l: [List; LISTS]| l.map(|l| (l.nodes.count_ones(), l.stream.count_ones()));
        assert_eq!(n(LOWERED), [(4, 3), (4, 2), (4, 2)]);
        assert_eq!(n(LOWERED_OUT), [(4, 3), (3, 2), (3, 2)]);
        assert_eq!(n(LOWERED_RAISED), [(4, 3), (4, 2), (4, 3)]);
        assert_eq!(n(RAISED), [(4, 2), (3, 3), (3, 3)]);
        assert_eq!(n(OUT_THEN_RAISED), [(4, 2), (3, 2), (3, 3)]);
        assert_eq!(n(HOLDERS), [(5, 2), (4, 2), (2, 2)]);
        assert_eq!(n(BOTH), [(4, 2), (2, 2), (2, 2)]);
    }

    /// Why: the outcomes above hold with some steps of the model wrong, as another order of steps
    /// reaches the same states. Each is held here by what it is of the code: a node looks once it
    /// is back, and settles only after; a new list has no node down of an older one's; and a list
    /// of as many copies is none a reader must wait for.
    #[test]
    fn each_step_is_the_one_the_code_takes() {
        let model = |lists| ListChange {
            lists,
            latest: 2,
            rules: ALL,
        };
        let next = |m: &ListChange, s: &State| {
            let mut out = vec![];
            m.next(s, &mut out);
            out
        };
        let m = model(LOWERED);
        let start = m.init()[0];
        let back = State {
            looked: start.up & !A,
            ..start
        };
        assert!(
            next(&m, &back).contains(&start),
            "looks, and the others stay looked"
        );

        let learned = State {
            given: 1,
            ver: [1; NODES],
            since: [1; NODES],
            ..start
        };
        assert!(m.settles(&learned, 0));
        assert!(!m.settles(
            &State {
                looked: start.up & !A,
                ..learned
            },
            0
        ));

        let m = model(HOLDERS);
        let down = State {
            given: 1,
            ver: [1; NODES],
            fell: 1 << 4,
            ..start
        };
        let down = State {
            up: m.nodes() & !(1 << 4),
            looked: m.nodes() & !(1 << 4),
            ..down
        };
        assert!(next(&m, &down).iter().any(|s| s.given == 2 && s.fell == 0));

        // (two larger lists that share nodes, and one as large)
        let abc = list(15, A | B | C);
        let on = |lists, since| {
            let s = State {
                given: 2,
                ver: [2; NODES],
                since: [since; NODES],
                ..start
            };
            model(lists).fewer(&s, 0)
        };
        assert_eq!(on([abc, abc, list(15, A | B)], 0b11), A | B | C);
        assert_eq!(on([list(15, A | C), abc, list(15, A | B)], 0b01), 0);
    }

    /// Why: `MC_lists_lowered_settled_since` fails with its find step wrong too. A node finds
    /// nothing once, only of an acknowledged batch it lacks, and only without rule `checks_first`;
    /// it answers so with the batch since, and a crash loses its own answer and no other's.
    #[test]
    fn a_node_that_found_nothing_answers_so_till_it_stops() {
        let m = |checks_first| ListChange {
            lists: LOWERED,
            latest: 1,
            rules: Rules {
                checks_first,
                ..ALL
            },
        };
        let finds = |checks_first, s: &State| -> Vec<u8> {
            let mut out = vec![];
            m(checks_first).next(s, &mut out);
            (out.iter().filter(|t| t.found & !s.found != 0))
                .map(|t| t.found)
                .collect()
        };
        let start = m(false).init()[0];
        assert!(finds(false, &start).is_empty(), "nothing is acknowledged");
        let acked = State {
            acked: true,
            has: A,
            found: B,
            ..start
        };
        let lacks = start.up & !(A | B);
        let each: Vec<u8> = members(lacks).map(|n| B | 1 << n).collect();
        assert_eq!(finds(false, &acked), each);
        assert!(finds(true, &acked).is_empty());
        // (one that has the batch since finds no more, and still answers what it found)
        let both = State {
            has: A | B,
            ..acked
        };
        assert_eq!(finds(false, &both), each);
        let b = B.trailing_zeros() as usize;
        assert!(m(false).ends(&acked, b) && m(false).ends(&both, b));
        assert!(!m(false).ends(&State { found: 0, ..both }, b));
        // (a crash of `b`, and of `a`)
        let mut out = vec![];
        m(false).next(&both, &mut out);
        assert!(!out.contains(&both), "it finds nothing once");
        let down = |bit: u8| out.iter().find(|t| t.up == both.up & !bit).unwrap().found;
        assert_eq!((down(B), down(A)), (0, B));
    }

    /// Why: `SettlesAgain` is an invariant only if a state that never settles breaks it.
    #[test]
    fn a_state_whose_nodes_cannot_settle_is_no_state_that_settles_again() {
        let m = ListChange {
            lists: LOWERED,
            latest: 1,
            rules: ALL,
        };
        let start = m.init()[0];
        assert!(m.settles_again(&start));
        // (a node on a list never given: no peer goes by it)
        let mut ahead = start;
        (ahead.ver[0], ahead.since[0]) = (1, 1);
        assert!(!m.settles_again(&ahead));
    }
}
