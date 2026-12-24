//! What a reader is told by a node that was down while lists of nodes came and went
//! (`SkippedLists`), over every sequence of four lists of three nodes: a list carries the one
//! before it alone, and that is as good as carrying them all.

use crate::checker::{Case, CheckResult, Model, check_safety};

const NODES: usize = 3;
const LISTS: usize = 4;

fn has(set: u8, i: usize) -> bool {
    set & (1 << i) != 0
}

fn members(set: u8) -> impl Iterator<Item = usize> {
    (0..8).filter(move |&i| has(set, i))
}

/// A list of nodes, and the two of them its rules place the stream on.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct List {
    nodes: u8,
    stream: u8,
}

/// Which of the lists it skipped a node learns as it adopts a newer one.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Learns {
    /// None: the code before `Control::Place` had `before`.
    None,
    /// The one before the newer (`Node::adopt_after`).
    Before,
    /// All of them: what `Before` is held against.
    Every,
}

/// One plain stream on two nodes and one batch acknowledged by both, while the lists change and
/// each node learns of them in its own time. `Give` is `leader0-node place`; `Store(n)` a client's,
/// a peer's or repair's batch taken durably (`Node::takes`); `Acknowledge(n)` counts the stream's
/// nodes by the list and by each since the node settled (`Node::joint`); `Learn(n)` is
/// `Node::adopt_after`; `Release(n)` is `Node::hand_off_stream`; `Settle(n)` is
/// `Node::peers_go_by`, the follow after it and `Node::record_handed_off`; `Look(n)` is
/// `Node::look`, here of one peer (the code: `heard_half`). Nodes crash and start again.
///
/// Invariant: `EndCoversAcked`. Once the batch is acknowledged, none of the stream's nodes, as any
/// node that is up names them, says "nothing more" without it: a batch is on every node of a stream
/// of as many as its copies, so a reader takes one's word (`Consumer::poll_batches`' `need`, in every
/// SDK).
///
/// Rules, a switch each:
/// - `learns`: above. `None`: a node taken out by a list it never saw, and put back, holds itself
///   for one of the stream's all along, and says "nothing more" with its old log.
/// - `gate`: `place` gives no list while more than one node has not settled under the newest
///   (`cli::unsettled`). This is why one list is enough: the others settle under a list only once
///   each of its nodes goes by it (`Settle`), so the next is given only if the one a node skipped
///   left it out, and any list that did says all that the others it skipped would. Off
///   (`--force`), a list that names the node can come between.
/// - `log_says`: the control plane's log gives the newest list with the one before it
///   (`Command::Replace`'s `before`), so going by it (`Node::go_by_log`) is a `Learn` as any. Off, a
///   node back goes by the newest list and does not know it skipped one, and the peer it hears
///   first may not have the newest yet.
///
/// Fault bound: of the nodes the newest list takes out, no two that went down after it was given
/// are down at once (spec/README.md, Not verified).
struct SkippedLists {
    lists: [List; LISTS],
    learns: Learns,
    gate: bool,
    log_says: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct State {
    /// The newest list given, the list each node goes by, and those it went by, or learnt it
    /// skipped, since it settled (`Node::since`: a bit per list).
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
}

impl SkippedLists {
    fn nodes(&self) -> u8 {
        self.lists.iter().fold(0, |m, l| m | l.nodes)
    }

    fn list(&self, s: &State, n: usize) -> List {
        self.lists[s.ver[n] as usize]
    }

    fn since(&self, s: &State, n: usize) -> impl Iterator<Item = List> {
        members(s.since[n]).map(|v| self.lists[v])
    }

    /// Whether `n` tells a reader "nothing more" without the batch: it is up, looked, holds the
    /// stream, and is not new to it (`Node::unsettled`, `Node::gained`).
    fn ends(&self, s: &State, n: usize) -> bool {
        has(s.up & s.looked & !s.has & self.list(s, n).stream, n)
            && self.since(s, n).all(|l| has(l.stream, n))
    }

    fn learn(&self, s: &mut State, n: usize, v: u8) {
        let at = s.ver[n];
        if v > at {
            s.since[n] |= match self.learns {
                Learns::None => 1 << at,
                Learns::Before => 1 << at | 1 << (v - 1),
                Learns::Every => (1 << v) - (1 << at),
            };
            s.ver[n] = v;
        }
    }

    fn settles(&self, s: &State, n: usize) -> bool {
        let list = self.list(s, n);
        let others = self.since(s, n).fold(list.nodes, |m, l| m | l.nodes) & !(1 << n);
        let go_by = members(others).all(|m| match has(s.up, m) {
            true => s.ver[m] >= s.ver[n],
            false => !has(list.nodes, m), // (settled without: `Node::forgot`)
        });
        let done = match has(list.stream, n) {
            true => s.has & s.up & others == 0 || has(s.has, n), // followed
            false => !has(s.has, n),                             // handed off
        };
        has(s.up & s.looked, n) && s.since[n] != 0 && go_by && done
    }

    /// The nodes the newest list takes out.
    fn out(&self, s: &State) -> u8 {
        match s.given as usize {
            0 => 0,
            v => self.lists[v - 1].nodes & !self.lists[v].nodes,
        }
    }

    /// Whether `place` gives the next list.
    fn gives(&self, s: &State) -> bool {
        let settled = |n: usize| has(s.up, n) && s.ver[n] == s.given && s.since[n] == 0;
        let stand = members(self.nodes()).filter(|&n| !settled(n)).count();
        (s.given as usize) < LISTS - 1 && (!self.gate || stand <= 1)
    }

    fn releases(&self, s: &State, n: usize) -> bool {
        let its = self.list(s, n).stream;
        let took = |m| has(s.up & s.has, m) && has(self.list(s, m).stream, m);
        has(s.up & s.has & !its, n) && members(its).all(took)
    }
}

impl Model for SkippedLists {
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
            let fell = self.out(s) & bit;
            if fell == 0 || s.fell == 0 {
                out.push(State {
                    up: s.up & !bit,
                    looked: s.looked & !bit,
                    fell: s.fell | fell,
                    ..*s
                });
            }
            // Store, and again for a batch it holds
            let its = self.list(s, n).stream;
            if !has(s.conf, n) && (has(its, n) || self.since(s, n).any(|l| has(l.stream, n))) {
                out.push(State {
                    has: s.has | bit,
                    conf: s.conf | bit,
                    ..*s
                });
            }
            // Acknowledge
            let on = |of: u8| s.conf & of == of;
            let counts = has(s.looked & its, n) && on(its);
            if !s.acked && counts && self.since(s, n).all(|l| on(l.stream)) {
                out.push(State { acked: true, ..*s });
            }
            // Learn: from the operator's command, or a peer
            for v in s.ver[n] + 1..=s.given {
                let mut ns = *s;
                self.learn(&mut ns, n, v);
                out.push(ns);
            }
            // Learn, from a log that does not say which list was before
            if !self.log_says && s.given > s.ver[n] {
                let mut ns = *s;
                ns.since[n] |= 1 << s.ver[n];
                ns.ver[n] = s.given;
                out.push(ns);
            }
            // Look: one peer's list, of those it knows; one on the node's own list says the one
            // before (`Node::learn_before`)
            if !has(s.looked, n) {
                for p in members(self.list(s, n).nodes & s.up & !bit) {
                    let mut ns = *s;
                    self.learn(&mut ns, n, s.ver[p]);
                    if !self.log_says && s.ver[p] == s.ver[n] && s.since[n] != 0 {
                        ns.since[n] |= 1 << s.ver[n] >> 1;
                    }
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
        let names = |n: &usize| has(s.up, *n);
        let told = |n: usize| members(self.list(s, n).stream).any(|m| self.ends(s, m));
        match s.acked && members(self.nodes()).filter(names).any(told) {
            true => Err("EndCoversAcked"),
            false => Ok(()),
        }
    }
}

const fn list(nodes: u8, stream: u8) -> List {
    List { nodes, stream }
}

const AB: u8 = 0b011;
const AC: u8 = 0b101;
const BC: u8 = 0b110;
const ABC: u8 = 0b111;

/// a taken out by one list, and put back.
const ONE: [List; LISTS] = [list(ABC, AB), list(BC, BC), list(ABC, AB), list(ABC, AB)];
/// a taken out by two lists, and put back.
const TWO: [List; LISTS] = [list(ABC, AB), list(BC, BC), list(BC, BC), list(ABC, AB)];
/// a taken out, back beside b, then beside c: the last list but one names a.
const BACK: [List; LISTS] = [list(AB, AB), list(ABC, BC), list(ABC, AB), list(ABC, AC)];

fn go(lists: [List; LISTS], learns: Learns, gate: bool) -> CheckResult {
    check_safety(&SkippedLists {
        lists,
        learns,
        gate,
        log_says: true,
    })
}

/// `ONE`, by a log that gives the newest list alone.
fn log_says_nothing() -> CheckResult {
    check_safety(&SkippedLists {
        lists: ONE,
        learns: Learns::Before,
        gate: true,
        log_says: false,
    })
}

/// Every sequence of four lists of two or three of the nodes, the stream on two of each: the least
/// of those that are one another's by the nodes' names. The first that fails, or all.
fn every(learns: Learns) -> CheckResult {
    let of = |nodes: u8| {
        let on = move |&s: &u8| s & !nodes == 0;
        [AB, AC, BC].into_iter().filter(on).map(move |s| (nodes, s))
    };
    let one: Vec<(u8, u8)> = [AB, AC, BC, ABC].into_iter().flat_map(of).collect();
    let named = |p: [usize; NODES], m: u8| members(m).fold(0u8, |a, i| a | 1 << p[i]);
    let perms = [
        [0, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ];
    let mut distinct = 0;
    for i in 0..one.len().pow(LISTS as u32) {
        let at = |j: usize| one[i / one.len().pow(j as u32) % one.len()];
        let as_ = |p| std::array::from_fn(|j| list(named(p, at(j).0), named(p, at(j).1)));
        let lists: [List; LISTS] = as_(perms[0]);
        if perms.iter().any(|&p| as_(p) < lists) {
            continue;
        }
        let r = go(lists, learns, true);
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
    let case = |name, expect, run: Run| Case {
        name,
        spec: "SkippedLists",
        source_file: file!(),
        expect,
        nightly: false,
        run,
    };
    let holds = |name, run| case(name, None, run);
    let fails = |name, run| case(name, Some("EndCoversAcked"), run);
    vec![
        holds("skips/MC_skips_every", || every(Learns::Before)),
        holds("skips/MC_skips_every_all", || every(Learns::Every)),
        holds("skips/MC_skips_two", || go(TWO, Learns::Before, true)),
        fails("skips/MC_skips_one_unlearned", || {
            go(ONE, Learns::None, true)
        }),
        fails("skips/MC_skips_two_unlearned", || {
            go(TWO, Learns::None, true)
        }),
        // (`place --force`: the list before names the node, and one between did not)
        holds("skips/MC_skips_back", || go(BACK, Learns::Before, true)),
        fails("skips/MC_skips_back_ungated", || {
            go(BACK, Learns::Before, false)
        }),
        fails("skips/MC_skips_log_says_nothing", log_says_nothing),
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
        let states = [
            8_898_885, 8_863_110, 45_756, 9_344, 27_128, 39_987, 43_476, 9_294,
        ];
        assert_eq!(cases().len(), states.len());
        for (c, states) in cases().iter().zip(states) {
            let r = (c.run)();
            assert_eq!((r.violated, r.distinct), (c.expect, states), "{}", c.name);
        }
    }

    /// Why: `--force` is weaker with the one list than with all of them, so a list that carried
    /// every one would be worth its size if the gate went.
    #[test]
    fn ungated_every_list_says_more_than_the_one_before() {
        assert_eq!(go(BACK, Learns::Every, false).violated, None);
    }

    /// Why: a node that a log without the list before took to its newest list hears that list
    /// from a peer on it (`Node::learn_before`): without the step the model would call the log's
    /// word needed for a list any peer gives.
    #[test]
    fn a_look_at_a_peer_on_the_same_list_says_the_one_before() {
        for (log_says, before) in [(false, 0b11), (true, 0b01)] {
            let model = SkippedLists {
                lists: BACK,
                learns: Learns::Before,
                gate: false,
                log_says,
            };
            let mut s = model.init()[0];
            (s.given, s.ver, s.since[0]) = (2, [2; NODES], 0b01);
            s.looked &= !1;
            let mut out = vec![];
            model.next(&s, &mut out);
            let looked: Vec<u8> = (out.iter().filter(|o| has(o.looked, 0)))
                .map(|o| o.since[0])
                .collect();
            assert!(!looked.is_empty());
            assert!(looked.iter().all(|&l| l == before), "{looked:?}");
        }
    }
}
