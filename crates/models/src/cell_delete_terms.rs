//! When a delete is answered, across a change of leader: the word of every member (`Shows`,
//! `Core::done_by_all`) is of a term, and a leader's alone. `CellDeleteAck` and `CellDeleteQuiet` have
//! one leader; here an old one (term 1) and a new one (term 2). The code is `Core::post` (what a node
//! says, and `Shows::all`, a leader's word, only while it leads) and `Core::heard` (a follower takes
//! `all` of its leader in its own term; a leader takes what a member may show from a message of its
//! own term that is no pre-vote's), in crates/cell.
//!
//! The delete is committed and applied by the old leader and by the node that answers it, a follower of
//! the old leader; a third node, the member, did not apply it, and the answer the old leader gave its
//! question before the commit is on its way to it: a lease once it comes, while the member is in term
//! 1 (Raft drops a message of an older term). The old leader says to the node that answers what every
//! member applied, while it leads; once it stepped down, how far it applied. The member may ask for a
//! pre-vote (a message of term 2 while it is in term 1), and says with it, as with all it sends, that it
//! shows nothing now. The new leader may take the lead, and answers once the member's word, in its term,
//! says it shows nothing older than the delete.
//!
//! `Unseen`: the member shows no reader the stream once the delete was answered.
//!
//! - `leader_word`: what a node says every member applied is its word only while it leads (off: a node
//!   that stepped down says how far it applied, and the follower takes that for the leader's word).
//! - `terms`: a leader counts what a member says only of a message of the member's own term (off: a
//!   pre-vote's term, which the member is not in yet).

use crate::checker::{Case, CheckResult, Model, check_safety};

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct State {
    /// The old leader stepped down; the new one leads.
    down: bool,
    leads: bool,
    /// The member: in term 2; applied the delete; asked for a pre-vote; its lease from the old
    /// answer, which came; that answer still on its way.
    in_two: bool,
    applied: bool,
    pre_voted: bool,
    fresh: bool,
    gone: bool,
    /// What the old leader said on its way to the node that answers: every member applied it (its
    /// word), or how far it applied (once it stepped down).
    word: Option<bool>,
    /// The node that answers was told that every member applied it; the new leader heard the member
    /// say, in its term, that it shows nothing.
    told: bool,
    quiet: bool,
    acked: bool,
    broke: Option<&'static str>,
}

struct DeleteTerms {
    leader_word: bool,
    terms: bool,
}

const TERMS: DeleteTerms = DeleteTerms {
    leader_word: true,
    terms: true,
};

impl Model for DeleteTerms {
    type State = State;

    fn init(&self) -> Vec<State> {
        vec![State::default()]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        if s.broke.is_some() {
            return;
        }
        let mut push = |t: State| out.push(t);
        if s.acked && s.fresh && !s.applied {
            push(State {
                broke: Some("Unseen"),
                ..*s
            });
        }
        // The answer (`Node::answer_deletes`): by the old leader's word, or the new leader's count
        if !s.acked && (s.told || s.leads && (s.quiet || s.applied)) {
            push(State { acked: true, ..*s });
        }
        // A new leader is chosen, and the old one hears of it
        if !s.leads {
            push(State { leads: true, ..*s });
        }
        if s.leads && !s.down {
            push(State { down: true, ..*s });
        }
        // The old leader says what it says (`Core::post`): every member applied it, as its records
        // say, while it leads; how far it applied once it stepped down
        if s.word.is_none() {
            let all = match s.down {
                false => s.applied,
                true => !self.leader_word,
            };
            push(State {
                word: Some(all),
                ..*s
            });
        }
        if let Some(all) = s.word {
            push(State {
                word: None,
                told: s.told || all,
                ..*s
            });
        }
        // The member asks for a pre-vote, saying that it shows nothing (`Core::heard` at the new leader)
        if !s.pre_voted && !s.in_two {
            let quiet = s.quiet || (s.leads && !self.terms && !s.fresh);
            push(State {
                pre_voted: true,
                quiet,
                ..*s
            });
        }
        // It joins term 2, and says so in it
        if s.leads && !s.in_two {
            push(State {
                in_two: true,
                quiet: s.quiet || !s.fresh,
                ..*s
            });
        }
        if s.leads && s.in_two {
            push(State {
                quiet: !s.fresh || s.applied,
                ..*s
            });
        }
        // The old answer comes: a lease, in term 1
        if !s.gone {
            push(State {
                gone: true,
                fresh: s.fresh || (!s.in_two && !s.applied),
                ..*s
            });
        }
        if !s.applied {
            push(State {
                applied: true,
                ..*s
            });
        }
        // Its lease ends
        if s.fresh {
            push(State { fresh: false, ..*s });
        }
    }

    fn check_inv(&self, s: &State, _: bool) -> Result<(), &'static str> {
        match s.broke {
            Some(why) => Err(why),
            None => Ok(()),
        }
    }
}

macro_rules! cases {
    ($($name:literal, $expect:expr, $model:expr;)*) => {
        vec![$(Case {
            name: concat!("cell_delete_terms/", $name),
            spec: "CellDeleteTerms",
            source_file: file!(),
            expect: $expect,
            nightly: false,
            run: || -> CheckResult { check_safety(&$model) },
        }),*]
    };
}

#[rustfmt::skip]
pub fn cases() -> Vec<Case> {
    const SEEN: Option<&str> = Some("Unseen");
    cases! {
        "MC_delete_terms", None, TERMS;
        "MC_delete_terms_deposed_word", SEEN, DeleteTerms { leader_word: false, ..TERMS };
        "MC_delete_terms_pre_vote", SEEN, DeleteTerms { terms: false, ..TERMS };
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_config_finds_what_it_found() {
        let got: Vec<_> = (cases().iter())
            .map(|c| {
                let r = (c.run)();
                (c.name, r.violated, r.distinct)
            })
            .collect();
        let seen = Some("Unseen");
        assert_eq!(
            got,
            [
                ("cell_delete_terms/MC_delete_terms", None, 478),
                ("cell_delete_terms/MC_delete_terms_deposed_word", seen, 428),
                ("cell_delete_terms/MC_delete_terms_pre_vote", seen, 293),
            ]
        );
    }
}
