//! A tenant whose streams are suspended stands still, its keys and class too (modelled before it
//! is built): an operator suspends the prefix `<tenant>/` (the Suspend model), reads what the
//! control plane holds of the tenant, takes it elsewhere or puts it there from elsewhere, and
//! lifts the suspension.
//!
//! The runs are the Suspend model's: each has a token, higher than any before it, and one can die
//! with a command on its way.
//!
//! Actions: `Suspend` and `Lift` (the control plane's log takes the run's command), `Read` (the run
//! reads the tenant), `Ask` (somebody's command about the tenant is sent: `Command::IssueKey` and
//! the like), `Give` (the run sends one of its own, `Command::Under`), `Apply` (the log takes one:
//! `control::StateOf::apply`) and `Die` (the run ends, and another begins).
//!
//! Invariants:
//! - `Still`: from when a run reads the tenant until it lifts the suspension, nobody else changes it.
//! - `Own`: a run's command changes the tenant under that run's suspension only. (Later the tenant
//!   is in use, or another run's.)
//!
//! Its rules, a switch each:
//! - `frozen`: a command about a tenant whose prefix is suspended is refused. Off: a key revoked
//!   after the run read them is good where the run takes them.
//! - `applied`: that is decided as the log takes it, and not as it is sent. Off: one sent before
//!   the suspension is taken after.
//! - `under`: a run's command is taken while the prefix is suspended only. Off: a dead run's
//!   arrives once the tenant is in use.
//! - `by_token`: by the run whose command it is. Off: a dead run's arrives under the next one's.
//!
//! Abstracted: what a command changes (each changes something); the streams (the Suspend model);
//! nodes' copies of the state (a run reads what the log has taken: the KeyLease model's question).

use crate::checker::{Case, CheckResult, Model, check_safety};

const RUNS: u8 = 2;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct State {
    /// The highest token the log has seen for the prefix, and whether it is suspended.
    token: u8,
    on: bool,
    /// The operator's run: whether it has read the tenant, and lifted its suspension.
    run: u8,
    read: bool,
    lifted: bool,
    /// Commands on their way: somebody's, and each run's (a bit each).
    asked: bool,
    given: u8,
    /// Commands left to send.
    left: u8,
    broken: Option<&'static str>,
}

#[derive(Clone, Copy)]
struct Frozen {
    frozen: bool,
    applied: bool,
    under: bool,
    by_token: bool,
}

const ON: Frozen = Frozen {
    frozen: true,
    applied: true,
    under: true,
    by_token: true,
};

impl Model for Frozen {
    type State = State;

    fn init(&self) -> Vec<State> {
        vec![State {
            token: 0,
            on: false,
            run: 1,
            read: false,
            lifted: false,
            asked: false,
            given: 0,
            left: 3,
            broken: None,
        }]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        let mine = s.on && s.token == s.run;
        // Suspend, Lift (once its own commands are answered)
        if s.token < s.run {
            let (token, on) = (s.run, true);
            out.push(State { token, on, ..*s });
        }
        if mine && s.given & (1 << s.run) == 0 {
            let (on, lifted) = (false, true);
            out.push(State { on, lifted, ..*s });
        }
        // Read
        if mine && !s.read {
            out.push(State { read: true, ..*s });
        }
        // Ask, Give
        if s.left > 0 {
            let left = s.left - 1;
            if !s.asked && !(self.frozen && !self.applied && s.on) {
                let asked = true;
                out.push(State { asked, left, ..*s });
            }
            if mine && s.given & (1 << s.run) == 0 {
                let given = s.given | 1 << s.run;
                out.push(State { given, left, ..*s });
            }
        }
        // Apply
        if s.asked {
            let refused = self.frozen && self.applied && s.on;
            let still = s.read && !s.lifted;
            let broken = (!refused && still).then_some("Still").or(s.broken);
            let asked = false;
            out.push(State {
                asked,
                broken,
                ..*s
            });
        }
        for run in (1..=RUNS).filter(|r| s.given & (1 << r) != 0) {
            let refused = self.under && !(s.on && (s.token == run || !self.by_token));
            let own = s.on && s.token == run;
            let broken = (!refused && !own).then_some("Own").or(s.broken);
            let given = s.given & !(1 << run);
            out.push(State {
                given,
                broken,
                ..*s
            });
        }
        // Die
        if s.run < RUNS {
            out.push(State {
                run: s.run + 1,
                read: false,
                lifted: false,
                ..*s
            });
        }
    }

    fn check_inv(&self, s: &State, _has_next: bool) -> Result<(), &'static str> {
        s.broken.map_or(Ok(()), Err)
    }
}

fn run(m: Frozen) -> CheckResult {
    check_safety(&m)
}

pub fn cases() -> Vec<Case> {
    let case = |name, expect, run| Case {
        name,
        spec: "Frozen",
        source_file: file!(),
        expect,
        nightly: false,
        run,
    };
    vec![
        case("frozen/MC_frozen", None, || run(ON)),
        case("frozen/MC_frozen_streams_only", Some("Still"), || {
            run(Frozen {
                frozen: false,
                ..ON
            })
        }),
        case("frozen/MC_frozen_as_sent", Some("Still"), || {
            run(Frozen {
                applied: false,
                ..ON
            })
        }),
        case("frozen/MC_frozen_in_use", Some("Own"), || {
            run(Frozen { under: false, ..ON })
        }),
        case("frozen/MC_frozen_any_run", Some("Own"), || {
            run(Frozen {
                by_token: false,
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
        let reached = [135, 51, 57, 86, 85];
        let mut got = vec![];
        for c in cases() {
            let r = (c.run)();
            assert_eq!(r.violated, c.expect, "{}", c.name);
            got.push(r.distinct);
        }
        assert_eq!(got, reached);
    }
}
