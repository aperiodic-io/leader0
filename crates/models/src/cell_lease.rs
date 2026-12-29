//! A node that is cut off from its cell, and clients read it: what the others deleted since it still
//! has. The code is `Core::fresh` in crates/cell. A node asks again and again how far the log is
//! committed (`Core::barrier`, whose own rules are `CellAsks`'s: a majority still followed the leader
//! after it was asked), and reads are answered only a while after it last asked and was answered.
//!
//! One node, one stream that is deleted once, and time in steps. The node's clock may stand still for
//! some of them, at most `drift` in the life of a question and the lease it gives: a clock that is slow
//! within the bound that the lease is said for. (One that is fast ends a lease early, which shows
//! nothing.) The node may stop between any two of its steps, for any time.
//!
//! `ShowsNothingOld`: what is shown was not deleted `lease + drift` steps or more ago.
//!
//! - `lease`: a node that heard nothing for so long answers no read (off: it answers for ever).
//! - `from_ask`: that is counted from when it asked (off: from the answer, which may take long).
//! - `applied_first`: and begins only once it applied all that the answer named.
//! - `majority`: who answers is followed by a majority (off: a leader that was replaced and does not know
//!   answers, itself too).
//! - `at_answer`: it is looked at when the answer to a read is sent, not only when the read began: the
//!   node may have stood still between.
//! - `its_own`: and it is the lease that the read began under, or the newest if the node applied no delete
//!   since (off: always the newest: a read that takes long shows what was there before the delete that the node
//!   had to apply for that lease. The model found it. A long read is still answered where nothing is deleted).
//! - `feeds`: what a feed is sent is a read.
//! - `none_at_start`: a node that starts has none (its clock may be another).
//! - `monotonic`: the clock is one that nobody sets back.
//! - `within`: the clock is no slower than the bound says. No rule of the code: what is assumed.

use crate::checker::{Case, CheckResult, Model, check_safety};

/// By the node's clock, how long ago; and how many steps the clock missed since.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct Age {
    is: u8,
    slow: u8,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct State {
    /// How long ago the delete was acknowledged, in steps, and whether the node applied it.
    deleted: Option<u8>,
    applied: bool,
    /// A question on its way, and whether the delete was acknowledged when it was asked.
    asked: Option<(Age, bool)>,
    /// Its answer, and whether that names the delete.
    answer: Option<(Age, bool)>,
    lease: Option<Age>,
    /// A read under way, and a feed's: whether the stream was there when it looked, and the lease then.
    read: Option<(Age, bool)>,
    feed: Option<(Age, bool)>,
    broke: bool,
}

struct Lease {
    lease: u8,
    drift: u8,
    rule: bool,
    from_ask: bool,
    applied_first: bool,
    majority: bool,
    at_answer: bool,
    its_own: bool,
    feeds: bool,
    none_at_start: bool,
    monotonic: bool,
    within: bool,
}

const LEASE: Lease = Lease {
    lease: 3,
    drift: 1,
    rule: true,
    from_ask: true,
    applied_first: true,
    majority: true,
    at_answer: true,
    its_own: true,
    feeds: true,
    none_at_start: true,
    monotonic: true,
    within: true,
};

impl Lease {
    fn fresh(&self, lease: Option<Age>) -> bool {
        !self.rule || lease.is_some_and(|a| a.is < self.lease)
    }

    fn shows(&self, s: &State, (began, there): (Age, bool), checks: bool) -> Option<State> {
        let old = s.deleted.is_some_and(|d| d >= self.lease + self.drift);
        // (nothing was deleted here since: what it saw is what is there)
        let same = there != s.applied;
        let by = if self.its_own && !same {
            Some(began)
        } else {
            s.lease
        };
        (!checks || self.fresh(by)).then_some(State {
            broke: there && old,
            ..*s
        })
    }

    /// A step of time, in which the node's clock goes on, or not.
    fn time(&self, s: &State, slow: bool) -> Option<State> {
        let most = if self.within { self.drift } else { u8::MAX };
        let on = |a: Age| match slow {
            // (over, whatever the clock does)
            _ if a.is >= self.lease => Some(a),
            true if a.slow >= most => None,
            true => Some(Age {
                slow: (a.slow + 1).min(self.drift + 1),
                ..a
            }),
            false => Some(Age {
                is: (a.is + 1).min(self.lease),
                ..a
            }),
        };
        let of = |x: Option<(Age, bool)>| match x {
            Some((a, b)) => on(a).map(|a| Some((a, b))),
            None => Some(None),
        };
        Some(State {
            deleted: s.deleted.map(|d| (d + 1).min(self.lease + self.drift)),
            asked: of(s.asked)?,
            answer: of(s.answer)?,
            read: of(s.read)?,
            feed: of(s.feed)?,
            lease: match s.lease {
                Some(a) => Some(on(a)?),
                None => None,
            },
            ..*s
        })
    }
}

impl Model for Lease {
    type State = State;

    fn init(&self) -> Vec<State> {
        vec![State::default()]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        out.extend([false, true].into_iter().filter_map(|b| self.time(s, b)));
        // Delete, somewhere else in the cell; and the node comes to it in its log
        if s.deleted.is_none() {
            out.push(State {
                deleted: Some(0),
                ..*s
            });
        }
        if s.deleted.is_some() {
            out.push(State {
                applied: true,
                ..*s
            });
        }
        // Ask (`Core::tick`), once the last question was answered or given up
        out.push(State {
            asked: Some((Age::default(), s.deleted.is_some())),
            answer: None,
            ..*s
        });
        // Answer: a delete that was acknowledged by then is named, and one since may be
        if let Some((age, by_then)) = s.asked {
            for names in [false, true] {
                if (names && s.deleted.is_none()) || (!names && by_then && self.majority) {
                    continue;
                }
                out.push(State {
                    asked: None,
                    answer: Some((age, names)),
                    ..*s
                });
            }
        }
        // Begin of the lease (`Core::named`)
        if let Some((age, names)) = s.answer
            && (s.applied || !names || !self.applied_first)
        {
            let age = if self.from_ask { age } else { Age::default() };
            out.push(State {
                answer: None,
                lease: Some(age),
                ..*s
            });
        }
        // Read, and its answer; and a feed's
        let there = Some((s.lease.unwrap_or_default(), !s.applied));
        if s.read.is_none() && self.fresh(s.lease) {
            out.push(State { read: there, ..*s });
        }
        if s.feed.is_none() && self.fresh(s.lease) {
            out.push(State { feed: there, ..*s });
        }
        if let Some(there) = s.read {
            out.push(State { read: None, ..*s });
            out.extend(self.shows(&State { read: None, ..*s }, there, self.at_answer));
        }
        if let Some(there) = s.feed {
            out.push(State { feed: None, ..*s });
            out.extend(self.shows(&State { feed: None, ..*s }, there, self.feeds));
        }
        // Start again, with what its disk has
        let lease = s.lease.filter(|_| !self.none_at_start);
        out.push(State {
            asked: None,
            answer: None,
            read: None,
            feed: None,
            lease: lease.map(|_| Age::default()),
            ..*s
        });
        // Somebody sets its clock back
        if !self.monotonic {
            out.push(State {
                lease: s.lease.map(|_| Age::default()),
                ..*s
            });
        }
    }

    fn check_inv(&self, s: &State, _: bool) -> Result<(), &'static str> {
        if s.broke {
            Err("ShowsNothingOld")
        } else {
            Ok(())
        }
    }
}

macro_rules! cases {
    ($($name:literal, $expect:expr, $nightly:literal, $model:expr;)*) => {
        vec![$(Case {
            name: concat!("cell_lease/", $name),
            spec: "CellLease",
            source_file: file!(),
            expect: $expect,
            nightly: $nightly,
            run: || -> CheckResult { check_safety(&$model) },
        }),*]
    };
}

#[rustfmt::skip]
pub fn cases() -> Vec<Case> {
    const OLD: Option<&str> = Some("ShowsNothingOld");
    cases! {
        "MC_lease", None, false, LEASE;
        "Nightly_lease", None, true, Lease { lease: 8, drift: 3, ..LEASE };
        "MC_lease_none", OLD, false, Lease { rule: false, ..LEASE };
        "MC_lease_from_answer", OLD, false, Lease { from_ask: false, ..LEASE };
        "MC_lease_not_applied", OLD, false, Lease { applied_first: false, ..LEASE };
        "MC_lease_any_leader", OLD, false, Lease { majority: false, ..LEASE };
        "MC_lease_at_begin", OLD, false, Lease { at_answer: false, ..LEASE };
        "MC_lease_newest", OLD, false, Lease { its_own: false, ..LEASE };
        "MC_lease_feeds", OLD, false, Lease { feeds: false, ..LEASE };
        "MC_lease_kept_over_a_start", OLD, false, Lease { none_at_start: false, ..LEASE };
        "MC_lease_clock_set_back", OLD, false, Lease { monotonic: false, ..LEASE };
        "MC_lease_slower_clock", OLD, false, Lease { within: false, ..LEASE };
    }
}
