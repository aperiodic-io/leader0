//! When a delete is answered, against a member that is heard but does not apply it (its disk is full,
//! it catches up a long log): it holds the answer up only while it may show a reader what it has. The
//! code is `Core::shows` and `Core::asks` (what a member says with each message, `Peer::Raft`), and
//! `Core::done_by_all` (the leader's count of it), in crates/cell; `CellDeleteAck` (`cell_delete_ack.rs`)
//! is the rest of it: the members the leader hears nothing of, and the answer that waits for no word.
//!
//! One leader, which applies the delete as it is committed and answers it, and a follower. The follower
//! asks the leader how far the log is committed (Raft's ReadIndex, `Core::barrier`); the leader names
//! what it had committed when the question came, and that answer, once the follower applied what it
//! names, is a lease, counted from when it asked (`Core::named`, `Core::fresh`). An answer that names
//! less than the delete begins one before the follower applied the delete. The follower says to the
//! leader what it may show (`shows`) and which of its questions are over (`seen`: answered, or asked a
//! lease ago); the leader keeps each question it was asked whose answer names less than the delete
//! (`Core::asked_of`) until the follower says it is over. What the follower says may take its time on
//! the way; each way may lose all it carries, from any step on, and carry again.
//!
//! `Unseen`: the follower shows no reader the stream once the delete was answered.
//! `Prompt`: once the follower said it may show nothing older than the delete, and every question
//! that may begin a lease older than it is over, the leader may answer.
//!
//! - `quiet`: the leader counts what the follower says it may show (off: only that it applied the
//!   delete, as `CellDeleteAck`'s `every` alone: a member whose disk is full holds every delete a lease
//!   and more).
//! - `shows`: the follower says it may show what it has while it holds a lease (off: it says nothing
//!   of its lease, and is counted once heard).
//! - `pending`: and once an answer came that names less than the delete, and it did not yet apply what
//!   that names (off: from when it did).
//! - `covers`: the leader counts the questions it answered with less than the delete till the
//!   follower says each is over (off: what the follower says alone: an answer on its way begins a
//!   lease after it).
//! - `by_seq`: what the follower says is over is the questions it asked before it said it, by number
//!   (off: what it says ends all that the leader keeps: a question that came after it, while it was on
//!   its way, is let go).

use crate::checker::{Case, CheckResult, Model, check_safety};

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct State {
    committed: bool,
    applied: bool,
    /// The follower's lease, by age; an answer that came and waits for it to apply what it names, by
    /// the age of its question; its question, by age, and once the leader heard it, whether the
    /// answer names less than the delete.
    lease: Option<u8>,
    got: Option<u8>,
    ask: Option<(u8, Option<bool>)>,
    /// What it says on its way to the leader: what it may show (none older than the delete), and that
    /// it applied it.
    says: Option<(bool, bool)>,
    /// What the leader heard: that it may show none older; that it applied it; a question that may
    /// begin an older lease, and whether what is on its way says it is over.
    quiet: bool,
    said: bool,
    rec: Option<bool>,
    lost_in: bool,
    lost_out: bool,
    acked: bool,
    broke: Option<&'static str>,
}

struct DeleteQuiet {
    lease: u8,
    quiet: bool,
    shows: bool,
    pending: bool,
    covers: bool,
    by_seq: bool,
}

const QUIET: DeleteQuiet = DeleteQuiet {
    lease: 3,
    quiet: true,
    shows: true,
    pending: true,
    covers: true,
    by_seq: true,
};

impl DeleteQuiet {
    fn fresh(&self, s: &State) -> bool {
        s.lease.is_some_and(|a| a < self.lease)
    }

    /// Whether the leader may answer (`Core::done_by_all`).
    fn may(&self, s: &State) -> bool {
        s.committed && (s.said || self.quiet && s.quiet && s.rec.is_none())
    }

    /// What the follower says it may show: none older than the delete (`Core::shows`).
    fn says_quiet(&self, s: &State) -> bool {
        let shows = self.shows && self.fresh(s) && !s.applied;
        let pending = self.pending && s.got.is_some() && !s.applied;
        !shows && !pending
    }
}

impl Model for DeleteQuiet {
    type State = State;

    fn init(&self) -> Vec<State> {
        vec![State::default()]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        if s.broke.is_some() {
            return;
        }
        let mut push = |t: State| out.push(t);
        if !s.committed {
            push(State {
                committed: true,
                ..*s
            });
        }
        if !s.acked && self.may(s) {
            push(State { acked: true, ..*s });
        }
        if !s.acked && s.committed && s.quiet && s.rec.is_none() && !self.may(s) {
            push(State {
                broke: Some("Prompt"),
                ..*s
            });
        }
        if s.acked && self.fresh(s) && !s.applied {
            push(State {
                broke: Some("Unseen"),
                ..*s
            });
        }
        // A step of time: a lease ages, a question a lease old is over (`Core::asks`)
        let mut t = *s;
        t.lease = s.lease.map(|a| (a + 1).min(self.lease));
        t.got = s.got.map(|a| (a + 1).min(self.lease));
        t.ask = s
            .ask
            .and_then(|(a, h)| (a + 1 < self.lease).then_some((a + 1, h)));
        if t != *s {
            push(t);
        }
        if s.committed && !s.applied {
            push(State {
                applied: true,
                ..*s
            });
        }
        // It asks (`Core::barrier`); the leader hears it and keeps it if its answer names less
        // (`Core::heard`)
        if s.ask.is_none() {
            push(State {
                ask: Some((0, None)),
                ..*s
            });
        }
        if let Some((a, None)) = s.ask
            && !s.lost_out
        {
            let below = !s.committed;
            let rec = match below && self.covers {
                true => Some(false),
                false => s.rec,
            };
            push(State {
                ask: Some((a, Some(below))),
                rec,
                ..*s
            });
        }
        // The answer comes (`Core::named`): a lease once it applied what it names
        if let Some((a, Some(below))) = s.ask
            && !s.lost_in
        {
            // (one that names the delete or more begins none before it applied the delete: what it shows
            // then is no reader's concern here)
            let t = State { ask: None, ..*s };
            push(match (below, s.applied) {
                (true, false) => State { got: Some(a), ..t },
                (false, false) => t,
                (_, true) => State {
                    lease: Some(a),
                    ..t
                },
            });
        }
        if let Some(a) = s.got {
            push(State {
                got: None,
                lease: Some(a),
                ..*s
            });
        }
        // It says what it may show and what it applied (`Core::post`): every question it asked before
        // is over but the one it waits for
        if s.says.is_none() {
            let rec = s.rec.map(|_| !matches!(s.ask, Some((_, Some(true)))));
            push(State {
                says: Some((self.says_quiet(s), s.applied)),
                rec,
                ..*s
            });
        }
        if let Some((quiet, applied)) = s.says {
            if !s.lost_out {
                let rec = match self.by_seq {
                    true => s.rec.filter(|over| !over),
                    false => None,
                };
                push(State {
                    says: None,
                    quiet,
                    said: s.said || applied,
                    rec,
                    ..*s
                });
            } else {
                push(State { says: None, ..*s });
            }
        }
        push(State {
            lost_in: !s.lost_in,
            ..*s
        });
        push(State {
            lost_out: !s.lost_out,
            ..*s
        });
    }

    fn check_inv(&self, s: &State, _: bool) -> Result<(), &'static str> {
        match s.broke {
            Some(why) => Err(why),
            None => Ok(()),
        }
    }
}

macro_rules! cases {
    ($($name:literal, $expect:expr, $nightly:literal, $model:expr;)*) => {
        vec![$(Case {
            name: concat!("cell_delete_quiet/", $name),
            spec: "CellDeleteQuiet",
            source_file: file!(),
            expect: $expect,
            nightly: $nightly,
            run: || -> CheckResult { check_safety(&$model) },
        }),*]
    };
}

#[rustfmt::skip]
pub fn cases() -> Vec<Case> {
    const SEEN: Option<&str> = Some("Unseen");
    cases! {
        "MC_delete_quiet", None, false, QUIET;
        "Nightly_delete_quiet", None, true, DeleteQuiet { lease: 8, ..QUIET };
        "MC_delete_quiet_held", Some("Prompt"), false, DeleteQuiet { quiet: false, ..QUIET };
        "MC_delete_quiet_of_no_lease", SEEN, false, DeleteQuiet { shows: false, ..QUIET };
        "MC_delete_quiet_once_begun", SEEN, false, DeleteQuiet { pending: false, ..QUIET };
        "MC_delete_quiet_by_word", SEEN, false, DeleteQuiet { covers: false, ..QUIET };
        "MC_delete_quiet_ends_all", SEEN, false, DeleteQuiet { by_seq: false, ..QUIET };
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Each config's verdict, and the states it went through to it.
    #[test]
    fn each_config_finds_what_it_found() {
        let got: Vec<_> = (cases().iter().filter(|c| !c.nightly))
            .map(|c| {
                let r = (c.run)();
                (c.name, r.violated, r.distinct)
            })
            .collect();
        let seen = Some("Unseen");
        assert_eq!(
            got,
            [
                ("cell_delete_quiet/MC_delete_quiet", None, 25_448),
                (
                    "cell_delete_quiet/MC_delete_quiet_held",
                    Some("Prompt"),
                    165
                ),
                ("cell_delete_quiet/MC_delete_quiet_of_no_lease", seen, 4_443),
                ("cell_delete_quiet/MC_delete_quiet_once_begun", seen, 4_419),
                ("cell_delete_quiet/MC_delete_quiet_by_word", seen, 3_249),
                ("cell_delete_quiet/MC_delete_quiet_ends_all", seen, 4_867),
            ]
        );
    }
}
