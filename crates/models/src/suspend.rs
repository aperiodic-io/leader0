//! Suspending a prefix's writes (modelled before it is built): an operator suspends the writes
//! to every stream of a prefix, learns when each write admitted before is answered, and lifts
//! the suspension later. In between, what the streams hold does not change under whoever copies
//! or compares them.
//!
//! An operator's run has a token, higher than any run's before it, and sends its commands under
//! it. A run can die with a command on its way, which commits late. The next one suspends the prefix
//! under its own token, or takes it over as it is: suspended, or lifted by the run that died.
//!
//! Actions: `Commit` (the control plane's log takes a command: `control::StateOf::apply`),
//! `Confirm` (a node confirms its copy with the leader: `Consensus::confirm`), `Say` (a node tells
//! the operator that it goes by the run's suspension and has answered what it admitted before),
//! `Fetch` (a node takes the log's next entry to disk, its copy not confirmed yet), `Count`,
//! `Check`, `Store` (a client's write: `LocalNode::serve`), `Crash`, `Wipe` (the node
//! comes back with an empty disk) and `Die` (the operator's run ends, and another begins).
//!
//! Invariants: `Quiet`, that once every node has said so to a run, no write is stored until that run
//! lifts the suspension; and `Lifted`, that a prefix taken over is not suspended by that where it had
//! been lifted (its clients may be back).
//!
//! Its rules, a switch each:
//! - `token`: a command of a lower token than the state has seen is refused. Off: a dead run's
//!   lift arrives late, and ends the suspension of the run after it.
//! - `by_token`: a node says that it goes by this run's suspension, and not by some run's. Off:
//!   the run is told of the one before it, which a late lift may still end.
//! - `every`: the operator waits for every node. Off: a node with an older copy admits a write.
//! - `drained`: a node says so once it has answered what it admitted. Off: a write admitted
//!   before the suspension is stored after.
//! - `count_first`: a write is counted, then checked. Off: a node finds no write under way while
//!   one that was checked is not counted yet.
//! - `durable`: what a node goes by is in its log on disk first (`Log::append`, before the entry
//!   is applied). Off: started again, it knows of no suspension.
//! - `disk`: a node that has confirmed no copy since it started refuses the writes of a prefix
//!   its own log ever suspended. Off: it admits them until it has a copy.
//! - `wiped`: one whose log was found empty admits none until it has a copy. Off: as `disk`.
//! - `until_copy`: it is taken for empty until then, started again or not, and not until it has
//!   some of the log back. Off: what it has back may end before the suspension it had said it
//!   goes by.
//! - `as_it_is`: taken over, a prefix keeps what is suspended of it as the log takes the command.
//!   Off: it is suspended, as the run that asked saw it.
//!
//! Abstracted: the control plane's log is one committed list (its elections are the control
//! model's); a run's token is given; one prefix, and one write at a time on each node.

use crate::checker::{Case, CheckResult, Model, check_safety};

const NODES: usize = 2;
/// (an entry of something else, then two commands of each run)
const LOG: usize = 5;
/// No copy confirmed since the node started.
const NONE: u8 = u8::MAX;

/// A write on a node: none, counted, admitted (and counted), admitted and not counted.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Write {
    None,
    Counted,
    Admitted,
    Uncounted,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum What {
    Lift,
    Suspend,
    Take,
}
use What::*;

/// A command: the run's token, and what it does.
type Command = (u8, What);

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct State {
    /// Sent and not committed: a bit for each command (`bit`).
    sent: u8,
    /// The committed log.
    log: [Command; LOG],
    len: u8,
    /// Each node: how much of the log it goes by, and has on disk; whether its disk was found
    /// empty; its write.
    copy: [u8; NODES],
    disk: [u8; NODES],
    empty: [bool; NODES],
    write: [Write; NODES],
    /// The operator's run (its token), who told it, and whether it has lifted its suspension.
    run: u8,
    told: u8,
    lifted: bool,
    /// Faults left.
    crashes: u8,
    /// A write was stored while the run took the prefix for quiet.
    late: bool,
}

#[derive(Clone, Copy)]
struct Suspended {
    token: bool,
    by_token: bool,
    every: bool,
    drained: bool,
    count_first: bool,
    durable: bool,
    disk: bool,
    wiped: bool,
    until_copy: bool,
    as_it_is: bool,
}

const ON: Suspended = Suspended {
    token: true,
    by_token: true,
    every: true,
    drained: true,
    count_first: true,
    durable: true,
    disk: true,
    wiped: true,
    until_copy: true,
    as_it_is: true,
};

fn bit((token, what): Command) -> u8 {
    1 << (3 * (token - 1) + what as u8)
}

impl Suspended {
    /// The suspension the first `len` entries make, by its token, if they leave one.
    fn holds(&self, s: &State, len: u8) -> Option<u8> {
        let (mut seen, mut held) = (0, None);
        for &(token, what) in &s.log[..len as usize] {
            if self.token && token < seen {
                continue;
            }
            seen = seen.max(token);
            held = match what {
                Lift => None,
                Take if self.as_it_is => held.map(|_| token),
                Suspend | Take => Some(token),
            };
        }
        held
    }

    /// Whether node `i` refuses a write now.
    fn refuses(&self, s: &State, i: usize) -> bool {
        match s.copy[i] {
            NONE => {
                let ever = s.log[..s.disk[i] as usize].iter().any(|c| c.1 != Lift);
                (self.disk && ever) || (self.wiped && s.empty[i])
            }
            len => self.holds(s, len).is_some(),
        }
    }

    fn quiet(&self, s: &State) -> bool {
        let all = (1 << NODES) - 1;
        !s.lifted && (s.told == all || (!self.every && s.told != 0))
    }
}

impl Model for Suspended {
    type State = State;

    fn init(&self) -> Vec<State> {
        vec![State {
            sent: bit((1, Suspend)),
            log: [(0, Lift); LOG],
            len: 1,
            copy: [0; NODES],
            disk: [0; NODES],
            empty: [false; NODES],
            write: [Write::None; NODES],
            run: 1,
            told: 0,
            lifted: false,
            crashes: 1,
            late: false,
        }]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        // Commit
        for c in [(1, Suspend), (1, Lift), (2, Suspend), (2, Take), (2, Lift)] {
            if s.sent & bit(c) != 0 {
                let mut ns = *s;
                ns.sent &= !bit(c);
                ns.log[s.len as usize] = c;
                ns.len += 1;
                out.push(ns);
            }
        }
        // the run lifts its suspension, having done what it wanted quiet for
        if self.quiet(s) {
            let mut ns = *s;
            ns.lifted = true;
            ns.sent |= bit((s.run, Lift));
            out.push(ns);
        }
        // Die: the next run suspends again, under its own token, or takes over what there is
        for what in [Suspend, Take] {
            if s.run == 1 {
                let mut ns = *s;
                (ns.run, ns.told, ns.lifted) = (2, 0, false);
                ns.sent |= bit((2, what));
                out.push(ns);
            }
        }
        for i in 0..NODES {
            // Confirm
            if s.copy[i] != s.len {
                let mut ns = *s;
                ns.copy[i] = s.len;
                if self.durable {
                    (ns.disk[i], ns.empty[i]) = (s.len, false);
                }
                out.push(ns);
            }
            // Fetch
            if s.copy[i] == NONE && s.disk[i] < s.len && self.durable {
                let mut ns = *s;
                ns.disk[i] += 1;
                ns.empty[i] &= self.until_copy;
                out.push(ns);
            }
            // Say
            let goes = (s.copy[i] != NONE)
                .then(|| self.holds(s, s.copy[i]))
                .flatten()
                .is_some_and(|t| !self.by_token || t == s.run);
            let under_way = matches!(s.write[i], Write::Counted | Write::Admitted);
            if goes && s.told & (1 << i) == 0 && !(self.drained && under_way) {
                let mut ns = *s;
                ns.told |= 1 << i;
                out.push(ns);
            }
            // Count, Check, Store
            let mut to = |w: Write| {
                let mut ns = *s;
                ns.write[i] = w;
                ns.late |= matches!(s.write[i], Write::Admitted) && self.quiet(s);
                out.push(ns);
            };
            match s.write[i] {
                Write::None if self.count_first => to(Write::Counted),
                Write::None if !self.refuses(s, i) => to(Write::Uncounted),
                Write::None => {}
                Write::Counted if self.refuses(s, i) => to(Write::None),
                Write::Counted | Write::Uncounted => to(Write::Admitted),
                Write::Admitted => to(Write::None),
            }
            // Crash, Wipe
            if s.crashes > 0 {
                let mut ns = *s;
                ns.crashes -= 1;
                (ns.copy[i], ns.write[i]) = (NONE, Write::None);
                out.push(ns);
                (ns.disk[i], ns.empty[i]) = (0, true);
                out.push(ns);
            }
        }
    }

    fn check_inv(&self, s: &State, _has_next: bool) -> Result<(), &'static str> {
        let undoes = |i| {
            s.log[i as usize].1 == Take
                && self.holds(s, i).is_none()
                && self.holds(s, i + 1).is_some()
        };
        match s.late {
            true => Err("Quiet"),
            false if (0..s.len).any(undoes) => Err("Lifted"),
            false => Ok(()),
        }
    }
}

fn run(m: Suspended) -> CheckResult {
    check_safety(&m)
}

pub fn cases() -> Vec<Case> {
    let case = |name, expect, run| Case {
        name,
        spec: "Suspend",
        source_file: file!(),
        expect,
        nightly: false,
        run,
    };
    let off = Some("Quiet");
    vec![
        case("suspend/MC_suspend", None, || run(ON)),
        case("suspend/MC_suspend_late_lift", off, || {
            run(Suspended { token: false, ..ON })
        }),
        case("suspend/MC_suspend_other_run", off, || {
            run(Suspended {
                by_token: false,
                ..ON
            })
        }),
        case("suspend/MC_suspend_one_node", off, || {
            run(Suspended { every: false, ..ON })
        }),
        case("suspend/MC_suspend_undrained", off, || {
            run(Suspended {
                drained: false,
                ..ON
            })
        }),
        case("suspend/MC_suspend_uncounted", off, || {
            run(Suspended {
                count_first: false,
                ..ON
            })
        }),
        case("suspend/MC_suspend_in_memory", off, || {
            run(Suspended {
                durable: false,
                ..ON
            })
        }),
        case("suspend/MC_suspend_restarted", off, || {
            run(Suspended { disk: false, ..ON })
        }),
        case("suspend/MC_suspend_wiped", off, || {
            run(Suspended { wiped: false, ..ON })
        }),
        case("suspend/MC_suspend_rejoined", off, || {
            run(Suspended {
                until_copy: false,
                ..ON
            })
        }),
        case("suspend/MC_suspend_taken_anew", Some("Lifted"), || {
            run(Suspended {
                as_it_is: false,
                ..ON
            })
        }),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Each case pinned to the states it reaches too: a step the model stops taking, or takes where
    /// it could not, may break no invariant.
    #[test]
    fn the_design_holds_and_each_rule_is_needed() {
        let reached = [
            16156, 14554, 19761, 3861, 6880, 5825, 6699, 7917, 8534, 7490, 155,
        ];
        let mut got = vec![];
        for c in cases() {
            let r = (c.run)();
            assert_eq!(r.violated, c.expect, "{}", c.name);
            got.push(r.distinct);
        }
        assert_eq!(got, reached);
    }
}
