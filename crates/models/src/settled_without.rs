//! Whom the nodes of a stream settled without, over every sequence of lists of nodes
//! (`SettledWithout`): what each keeps of it, and takes of the others.

use crate::checker::{Case, CheckResult, Model, check_safety};

const NODES: usize = 4;

fn has(set: u8, i: usize) -> bool {
    set & (1 << i) != 0
}

fn members(set: u8) -> impl Iterator<Item = usize> {
    (0..8).filter(move |&i| has(set, i))
}

/// A list of nodes, and the one of them its rules place the stream on.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
struct List {
    nodes: u8,
    stream: u8,
}

/// Whose record of the silent a node takes as it settles.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Takes {
    /// None's.
    None,
    /// The others', if no list it settles from names it.
    New,
    /// The others', if a list it settles from does not name it.
    Missed,
    /// The others' (`Node::record_handed_off`, `Forgot::take`).
    Every,
}

/// One owned stream on one node of each list, and one event its owner is acknowledged, while the
/// lists change and each node learns of them in its own time. `Give` is `leader0-node place`;
/// `Write(n)` an owner's event at the stream's node, on a claim that node promised; `Learn(n)` is
/// `Node::adopt_after`; `Settle(n)` is `Node::peers_go_by`, `Node::pull_copies` and
/// `Node::record_handed_off`; `Meet(n, d)` is `Node::meet`; `Release(n)` is
/// `Node::hand_off_stream`; `Look(n)` is `Node::look`. Nodes crash and start again, with their data
/// (a lost disk is `OwnedSettle`'s subject: crates/models/src/owned_settle.rs).
///
/// Invariant: `NoLostAck`. A node that would promise a claim (`promises`) has the event, if it is
/// acknowledged.
///
/// A node keeps, of each list, whether the stream's node by it was silent as it settled
/// (`Node::forgot`), and promises no claim while it was and is not met.
///
/// Rules, a switch each:
/// - `takes`: above. One node heard the lost one before it was lost, another did not and says so; the
///   first is given the stream by the next list. With less than `Every` it numbers over the event.
/// - `meets_takes`: a node takes the record of one it meets, too. Off, one that settled without the
///   only node that knew of the lost one meets it and promises.
/// - `gate`: `place` gives no list while more than one node, up or not, has not settled
///   (`cli::unsettled`). Off (`--force`, or a lost node taken out of the operator's file at once),
///   a node settles before the one that would have found another silent.
///
/// And two of the code's that lose nothing here: a node on no list, nor on one it settles from, keeps
/// no record; and none settles from a list whose next, by those it knows, left it out (`from`), as
/// that one's nodes did, or a node long away would have every claim wait for machines retired since.
struct SettledWithout<'a> {
    lists: &'a [List],
    takes: Takes,
    meets_takes: bool,
    gate: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct State {
    /// The newest list given, the list each node goes by, and those since it settled (a bit per list).
    given: u8,
    ver: [u8; NODES],
    since: [u8; NODES],
    /// The lists whose stream's node each node settled without and has not met.
    forgot: [u8; NODES],
    /// The nodes that hold the event, and whether it is acknowledged.
    has: u8,
    acked: bool,
    up: u8,
    looked: u8,
}

impl SettledWithout<'_> {
    fn nodes(&self) -> u8 {
        self.lists.iter().fold(0, |m, l| m | l.nodes)
    }

    fn list(&self, s: &State, n: usize) -> List {
        self.lists[s.ver[n] as usize]
    }

    /// The lists of `of` whose stream is on none of the nodes `met`.
    fn without(&self, of: u8, met: u8) -> u8 {
        let gone = members(of).filter(|&v| self.lists[v].stream & met == 0);
        gone.fold(0, |m, v| m | 1 << v)
    }

    /// The lists `n` settles from (`Node::settles_from`).
    fn from(&self, s: &State, n: usize) -> u8 {
        let named = |&v: &usize| {
            let next = members(s.since[n]).find(|&w| w > v);
            next.is_none_or(|w| has(self.lists[w].nodes, n))
        };
        let own = members(s.since[n]).filter(named);
        own.fold(0, |m, v| m | 1 << v)
    }

    /// The nodes a settle of `n` asks: its list's, and those of the lists since.
    fn asks(&self, s: &State, n: usize) -> u8 {
        let all = members(s.since[n]).fold(self.list(s, n).nodes, |m, v| m | self.lists[v].nodes);
        all & !(1 << n)
    }

    fn go_by(&self, s: &State, n: usize) -> bool {
        members(self.asks(s, n)).all(|p| match has(s.up, p) {
            true => s.ver[p] >= s.ver[n],
            false => !has(self.list(s, n).nodes, p),
        })
    }

    fn settle(&self, s: &State, n: usize) -> State {
        let (mut ns, bit, list) = (*s, 1u8 << n, self.list(s, n));
        let heard = self.asks(s, n) & s.up;
        let from = self.from(s, n);
        if list.stream == bit && s.has & heard != 0 {
            ns.has |= bit;
        }
        let member = has(list.nodes, n);
        let names = |v: usize| has(self.lists[v].nodes, n);
        if member || members(from).any(names) {
            ns.forgot[n] |= self.without(from, heard | bit);
        }
        let takes = match self.takes {
            Takes::None => false,
            Takes::New => !members(from).any(names),
            Takes::Missed => !members(from).all(names),
            Takes::Every => true,
        };
        if member && takes {
            let said = members(heard).fold(0, |m, p| m | s.forgot[p]);
            ns.forgot[n] |= self.without(said, heard | bit);
        }
        ns.since[n] = 0;
        ns
    }

    /// Whether `n` promises a claim of the stream.
    fn promises(&self, s: &State, n: usize) -> bool {
        let bit = 1 << n;
        let on = has(s.up & s.looked, n) && self.list(s, n).stream == bit;
        on && s.since[n] == 0 && s.forgot[n] == 0
    }

    /// Whether `place` gives the next list.
    fn gives(&self, s: &State) -> bool {
        let settled = |n: &usize| has(s.up, *n) && s.ver[*n] == s.given && s.since[*n] == 0;
        let stand = members(self.nodes()).filter(|n| !settled(n)).count();
        (s.given as usize) < self.lists.len() - 1 && (!self.gate || stand <= 1)
    }

    fn learn(&self, s: &mut State, n: usize, v: u8) {
        if v > s.ver[n] {
            s.since[n] |= 1 << s.ver[n] | 1 << (v - 1);
            s.ver[n] = v;
        }
    }
}

impl Model for SettledWithout<'_> {
    type State = State;

    fn init(&self) -> Vec<State> {
        vec![State {
            given: 0,
            ver: [0; NODES],
            since: [0; NODES],
            forgot: [0; NODES],
            has: 0,
            acked: false,
            up: self.nodes(),
            looked: self.nodes(),
        }]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        // Give
        if self.gives(s) {
            out.push(State {
                given: s.given + 1,
                ..*s
            });
        }
        for n in members(self.nodes()) {
            let bit = 1u8 << n;
            if !has(s.up, n) {
                // Restart
                out.push(State {
                    up: s.up | bit,
                    ..*s
                });
                continue;
            }
            // Crash
            out.push(State {
                up: s.up & !bit,
                looked: s.looked & !bit,
                ..*s
            });
            // Write
            if !s.acked && self.promises(s, n) {
                out.push(State {
                    has: s.has | bit,
                    acked: true,
                    ..*s
                });
            }
            // Learn: from the operator's command, or a peer
            for v in s.ver[n] + 1..=s.given {
                let mut ns = *s;
                self.learn(&mut ns, n, v);
                out.push(ns);
            }
            // Look: more than half of its list's nodes heard, and the newest of theirs
            let list = self.list(s, n).nodes;
            let heard = (list | bit) & s.up;
            if !has(s.looked, n) && heard.count_ones() * 2 > (list | bit).count_ones() {
                let mut ns = *s;
                let newest = members(heard).map(|p| s.ver[p]).max().unwrap_or(0);
                self.learn(&mut ns, n, newest);
                ns.looked |= bit;
                out.push(ns);
            }
            // Release
            let its = self.list(s, n).stream;
            let took = |m: usize| self.list(s, m).stream == its && s.ver[m] >= s.ver[n];
            if has(s.has & !its, n) && members(its & s.up & s.has).any(took) {
                out.push(State {
                    has: s.has & !bit,
                    ..*s
                });
            }
            // (a node that holds what is another's has yet to hand it off)
            if has(s.looked & !(s.has & !its), n) && s.since[n] != 0 && self.go_by(s, n) {
                out.push(self.settle(s, n)); // Settle
            }
            // Meet
            let lost = members(s.forgot[n]).fold(0, |m, v| m | self.lists[v].stream);
            for d in members(lost & s.up & s.looked) {
                if s.since[d] != 0 || s.ver[d] < s.ver[n] {
                    continue;
                }
                let mut ns = *s;
                if its == bit && has(s.has, d) {
                    ns.has |= bit;
                }
                ns.forgot[n] = self.without(s.forgot[n], 1 << d);
                if self.meets_takes && has(list, n) {
                    ns.forgot[n] |= self.without(s.forgot[d], 1 << d | bit);
                }
                out.push(ns);
            }
        }
    }

    fn check_inv(&self, s: &State, _has_next: bool) -> Result<(), &'static str> {
        // (at the newest list: a claim by an older one is `OwnedSkew`'s subject)
        let newest = |n: usize| s.ver[n] == s.given && self.promises(s, n) && !has(s.has, n);
        match s.acked && members(self.nodes()).any(newest) {
            true => Err("NoLostAck"),
            false => Ok(()),
        }
    }
}

const CODE: SettledWithout<'static> = SettledWithout {
    lists: &[],
    takes: Takes::Every,
    meets_takes: true,
    gate: true,
};

const fn list(nodes: u8, on: usize) -> List {
    List {
        nodes,
        stream: 1 << on,
    }
}

/// a leaves, whom c finds silent and b does not: the stream goes from a to c to b.
const PASSED: &[List] = &[list(0b011, 0), list(0b110, 2), list(0b010, 1)];
/// The same, b on no list beside c.
const APART: &[List] = &[list(0b011, 0), list(0b100, 2), list(0b010, 1)];

/// Every sequence of `K` lists of one to three of the first `n` nodes, the stream on one of each: the
/// least of those that are one another's by the nodes' names. The first that fails, or all.
fn every<const K: usize>(n: usize) -> CheckResult {
    let on = |nodes: u8| members(nodes).map(move |i| (nodes, i));
    let few = |nodes: &u8| nodes.count_ones() < 4;
    let one: Vec<(u8, usize)> = (1..1u8 << n).filter(few).flat_map(on).collect();
    let perms: Vec<[usize; NODES]> = (0..256usize)
        .map(|k| [k & 3, k >> 2 & 3, k >> 4 & 3, k >> 6])
        .filter(|p| p.iter().fold(0, |m, i| m | 1 << i) == 15)
        .collect();
    let named = |p: &[usize; NODES], (nodes, i): (u8, usize)| {
        list(members(nodes).fold(0, |m, j| m | 1 << p[j]), p[i])
    };
    let mut distinct = 0;
    for k in 0..one.len().pow(K as u32) {
        let at = |j: usize| one[k / one.len().pow(j as u32) % one.len()];
        let as_ = |p: &[usize; NODES]| std::array::from_fn::<List, K, _>(|j| named(p, at(j)));
        let lists = as_(&[0, 1, 2, 3]);
        if perms.iter().any(|p| as_(p) < lists) {
            continue;
        }
        let r = check_safety(&SettledWithout {
            lists: &lists,
            ..CODE
        });
        distinct += r.distinct;
        if r.violated.is_some() {
            return CheckResult { distinct, ..r };
        }
    }
    CheckResult {
        distinct,
        violated: None,
    }
}

pub fn cases() -> Vec<Case> {
    type Run = fn() -> CheckResult;
    let case = |name, expect, nightly, run: Run| Case {
        name,
        spec: "SettledWithout",
        source_file: file!(),
        expect,
        nightly,
        run,
    };
    let holds = |name, nightly, run| case(name, None, nightly, run);
    let fails = |name, run| case(name, Some("NoLostAck"), false, run);
    vec![
        holds("settled_without/MC_settled_without_three", false, || {
            every::<3>(3)
        }),
        holds("settled_without/MC_settled_without_four", true, || {
            every::<3>(4)
        }),
        holds("settled_without/MC_settled_without_lists", true, || {
            every::<4>(3)
        }),
        fails("settled_without/MC_settled_without_untaken", || {
            check_safety(&SettledWithout {
                lists: PASSED,
                takes: Takes::None,
                ..CODE
            })
        }),
        fails("settled_without/MC_settled_without_new", || {
            check_safety(&SettledWithout {
                lists: PASSED,
                takes: Takes::New,
                ..CODE
            })
        }),
        fails("settled_without/MC_settled_without_missed", || {
            check_safety(&SettledWithout {
                lists: PASSED,
                takes: Takes::Missed,
                ..CODE
            })
        }),
        fails("settled_without/MC_settled_without_met_untaken", || {
            check_safety(&SettledWithout {
                lists: APART,
                meets_takes: false,
                ..CODE
            })
        }),
        fails("settled_without/MC_settled_without_ungated", || {
            check_safety(&SettledWithout {
                lists: APART,
                gate: false,
                ..CODE
            })
        }),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Why: a change to the model that turns a config green or red, or reaches other states,
    /// fails a test and not the `pr` run alone; and each switch is a rule only if the model
    /// fails without it. (The nightly ones, 70,634,937 and 79,017,933 states: spec/OWNED-CONFIG.md §4.)
    #[test]
    fn the_configs_give_their_outcomes() {
        let states = [1_731_342, 4_621, 4_621, 4_621, 13_186, 1_767];
        let fast: Vec<Case> = cases().into_iter().filter(|c| !c.nightly).collect();
        assert_eq!(fast.len(), states.len());
        for (c, states) in fast.iter().zip(states) {
            let r = (c.run)();
            assert_eq!((r.violated, r.distinct), (c.expect, states), "{}", c.name);
        }
    }
}
