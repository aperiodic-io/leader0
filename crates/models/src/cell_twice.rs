//! A batch that the leader has in its log and has not applied is not logged a second time
//! (`twice::Twice` in crates/cell). A copy of its identity `(stream, writer, epoch, first)` that
//! comes meanwhile, a client's resend after a timeout or a follower's that gives what waits to the
//! leader again (`Peer::Ops`), goes in the log as `Kind::Same`: the identity and the ident of the
//! copy's bytes, not the bytes. It is answered as its entry is applied, by the node it came to, as
//! any op is (`Core::apply`).
//!
//! One identity. Requests of it come to the nodes, with the first's bytes or others, and each node
//! gives what waits to who leads. The log is the leader's: another leads and writes over what was
//! not committed, from any place on, and every node gives what waits to it again. A newer epoch of
//! the writer may come between (`Fence`), and the first copy is refused.
//!
//! `OnceLogged`: the log past what is applied has one copy of the identity at most (the goal).
//! `Answered`: a request given to the leader has an entry in its log past what is applied, or was
//! answered: none waits on an entry that is gone. `AliasHasFirst`: an alias is logged only after a
//! copy that is to be applied before it, by which it is answered (one applied already may be gone
//! from the table since, by retention or a delete, and its aliases told unknown each time they come).
//! `AckedStored`: a request told stored (ok, duplicate) has its bytes in the table, which took them
//! once; one told it conflicts has other bytes there; one refused, the newer epoch.
//!   - `aliases`: the leader logs an alias for an identity that its log has past what is applied
//!     (`Twice::admit`; off: a copy, as it did before).
//!   - `at_apply`: an alias is decided as it is applied, by what the table has then and the alias's
//!     own ident, and stores nothing: it is told unknown where a copy would be stored, and is sent
//!     again (`Table::same`; off: it is told what the first was, stored).
//!   - `reads_tail`: a leader of a new term begins with the copies its log has past what is applied
//!     (`Twice::begin`; off: with none).
//!   - `per_term`: and with nothing that it knew in a term before (off: an identity whose copy another
//!     leader wrote over).
//!   - `till_applied`: an identity goes once its copy's entry is applied (`Twice::applied`).
//!   - `gives_again`: a node gives what waits to each new leader (`Core::give`; off: a request given
//!     to one whose entry was written over waits for ever).

use crate::checker::{Case, CheckResult, Model, check_safety};

const LONG: usize = 5;
const REQS: usize = 3;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
enum Entry {
    #[default]
    None,
    /// Request `req`'s, with bytes `bytes`.
    Copy { req: u8, bytes: u8 },
    /// Its alias, which has the ident of those bytes.
    Same { req: u8, bytes: u8 },
    /// A newer epoch of the writer.
    Fence,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Told {
    Ok,
    Duplicate,
    Conflict,
    Refused,
    Unknown,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
enum Req {
    #[default]
    None,
    Waits {
        bytes: u8,
        given: bool,
    },
    Told {
        bytes: u8,
        told: Told,
    },
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct State {
    log: [Entry; LONG],
    len: u8,
    commit: u8,
    applied: u8,
    reqs: [Req; REQS],
    terms: u8,
    fences: u8,
    /// The leader's: where the copy is in its log (`Twice::at`).
    first: Option<u8>,
    /// The table's: the bytes stored, how often, and whether the newer epoch is there.
    stored: Option<u8>,
    stores: u8,
    fenced: bool,
}

struct Twice {
    terms: u8,
    aliases: bool,
    at_apply: bool,
    reads_tail: bool,
    per_term: bool,
    till_applied: bool,
    gives_again: bool,
}

const TWICE: Twice = Twice {
    terms: 2,
    aliases: true,
    at_apply: true,
    reads_tail: true,
    per_term: true,
    till_applied: true,
    gives_again: true,
};

impl State {
    /// The copies in the log past what is applied, by place.
    fn copies(&self) -> impl Iterator<Item = usize> + '_ {
        let tail = self.applied as usize..self.len as usize;
        tail.filter(|&i| matches!(self.log[i], Entry::Copy { .. }))
    }

    /// Whether request `r` has an entry past what is applied.
    fn logged(&self, r: u8) -> bool {
        let of =
            |e: &Entry| matches!(*e, Entry::Copy { req, .. } | Entry::Same { req, .. } if req == r);
        self.log[self.applied as usize..self.len as usize]
            .iter()
            .any(of)
    }
}

impl Twice {
    /// `Table::apply` of entry `e`: what its request is told.
    fn apply(&self, s: &mut State, e: Entry) -> Option<(u8, Told)> {
        let (req, bytes, copy) = match e {
            Entry::Fence => {
                s.fenced = true;
                return None;
            }
            Entry::None => return None,
            Entry::Copy { req, bytes } => (req, bytes, true),
            Entry::Same { req, bytes } => (req, bytes, false),
        };
        if !copy && !self.at_apply {
            return Some((req, Told::Ok));
        }
        let told = match s.stored {
            _ if s.fenced => Told::Refused,
            Some(b) if b == bytes => Told::Duplicate,
            Some(_) => Told::Conflict,
            None if copy => {
                (s.stored, s.stores) = (Some(bytes), s.stores + 1);
                Told::Ok
            }
            // (`Done::Unknown`: a copy would be stored, so the first was not)
            None => Told::Unknown,
        };
        Some((req, told))
    }
}

impl Model for Twice {
    type State = State;

    fn init(&self) -> Vec<State> {
        vec![State::default()]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        let made = s.reqs.iter().filter(|r| **r != Req::None).count();
        // A request comes, the first with its bytes, again with these or others
        if made < REQS {
            for bytes in 0..1 + (made > 0) as u8 {
                let mut ns = *s;
                ns.reqs[made] = Req::Waits {
                    bytes,
                    given: false,
                };
                out.push(ns);
            }
        }
        if (s.len as usize) < LONG {
            // Its node gives it to the leader (`Core::give`), which logs it (`Twice::admit`)
            for r in 0..REQS {
                let Req::Waits {
                    bytes,
                    given: false,
                } = s.reqs[r]
                else {
                    continue;
                };
                let mut ns = *s;
                let req = r as u8;
                ns.log[s.len as usize] = match s.first {
                    Some(_) if self.aliases => Entry::Same { req, bytes },
                    _ => {
                        ns.first = s.first.or(Some(s.len));
                        Entry::Copy { req, bytes }
                    }
                };
                ns.len += 1;
                ns.reqs[r] = Req::Waits { bytes, given: true };
                out.push(ns);
            }
            // The writer goes on in a newer epoch
            if s.fences < 1 {
                let mut ns = *s;
                ns.log[s.len as usize] = Entry::Fence;
                (ns.len, ns.fences) = (s.len + 1, 1);
                out.push(ns);
            }
        }
        // Commit
        if s.commit < s.len {
            let mut ns = *s;
            ns.commit += 1;
            out.push(ns);
        }
        // Apply (`Core::apply`): the node that the request came to answers it
        if s.applied < s.commit {
            let mut ns = *s;
            let at = s.applied;
            if let Some((r, told)) = self.apply(&mut ns, s.log[at as usize])
                && let Req::Waits { bytes, .. } = s.reqs[r as usize]
            {
                ns.reqs[r as usize] = Req::Told { bytes, told };
            }
            if self.till_applied && s.first == Some(at) {
                ns.first = None;
            }
            ns.applied += 1;
            out.push(ns);
        }
        // Another leads, whose log has less than was not committed (`Core::give`, `Twice::begin`)
        if s.terms < self.terms {
            for len in s.commit..=s.len {
                let mut ns = *s;
                ns.log[len as usize..].fill(Entry::None);
                (ns.len, ns.terms) = (len, s.terms + 1);
                if self.per_term {
                    ns.first = None;
                }
                if self.reads_tail {
                    let tail = ns.copies().next().map(|i| i as u8);
                    ns.first = ns.first.or(tail);
                }
                if self.gives_again {
                    for r in &mut ns.reqs {
                        if let Req::Waits { given, .. } = r {
                            *given = false;
                        }
                    }
                }
                out.push(ns);
            }
        }
    }

    fn check_inv(&self, s: &State, _: bool) -> Result<(), &'static str> {
        if s.copies().count() > 1 {
            return Err("OnceLogged");
        }
        for (r, req) in s.reqs.iter().enumerate() {
            match *req {
                Req::Waits { given: true, .. } if !s.logged(r as u8) => return Err("Answered"),
                Req::Told { bytes, told } => {
                    let right = match told {
                        Told::Ok | Told::Duplicate => s.stored == Some(bytes),
                        Told::Conflict => s.stored.is_some_and(|b| b != bytes),
                        Told::Refused => s.fenced,
                        Told::Unknown => true,
                    };
                    if !right {
                        return Err("AckedStored");
                    }
                }
                _ => {}
            }
        }
        match s.stores > 1 {
            true => Err("AckedStored"),
            false => Ok(()),
        }
    }

    fn check_step(&self, prev: &State, next: &State) -> Result<(), &'static str> {
        let logged = next.len == prev.len + 1 && next.terms == prev.terms;
        let alias = logged && matches!(next.log[prev.len as usize], Entry::Same { .. });
        match alias && prev.copies().next().is_none() {
            true => Err("AliasHasFirst"),
            false => Ok(()),
        }
    }
}

macro_rules! cases {
    ($($name:literal, $expect:expr, $nightly:literal, $model:expr;)*) => {
        vec![$(Case {
            name: concat!("cell_twice/", $name),
            spec: "CellTwice",
            source_file: file!(),
            expect: $expect,
            nightly: $nightly,
            run: || -> CheckResult { check_safety(&$model) },
        }),*]
    };
}

#[rustfmt::skip]
pub fn cases() -> Vec<Case> {
    cases! {
        "MC_twice", None, false, TWICE;
        "Nightly_twice", None, true, Twice { terms: 3, ..TWICE };
        "MC_twice_logged_again", Some("OnceLogged"), false, Twice { aliases: false, ..TWICE };
        "MC_twice_told_as_the_first", Some("AckedStored"), false, Twice { at_apply: false, ..TWICE };
        "MC_twice_tail_unread", Some("OnceLogged"), false, Twice { reads_tail: false, ..TWICE };
        "MC_twice_of_a_term_before", Some("AliasHasFirst"), false, Twice { per_term: false, ..TWICE };
        "MC_twice_kept_past_apply", Some("AliasHasFirst"), false, Twice { till_applied: false, ..TWICE };
        "MC_twice_not_given_again", Some("Answered"), false, Twice { gives_again: false, ..TWICE };
    }
}

#[cfg(test)]
mod model {
    use super::*;

    /// Why: an alias stores nothing, and is told what a copy would be but for where a copy would be
    /// stored: then its first was not, and it is sent again.
    #[test]
    fn an_alias_is_told_as_a_copy_but_never_stores() {
        let mut s = State::default();
        let same = |bytes| Entry::Same { req: 0, bytes };
        assert_eq!(TWICE.apply(&mut s, same(0)), Some((0, Told::Unknown)));
        assert_eq!(s.stored, None);
        let copy = Entry::Copy { req: 1, bytes: 0 };
        assert_eq!(TWICE.apply(&mut s, copy), Some((1, Told::Ok)));
        assert_eq!(TWICE.apply(&mut s, same(0)), Some((0, Told::Duplicate)));
        assert_eq!(TWICE.apply(&mut s, same(1)), Some((0, Told::Conflict)));
        TWICE.apply(&mut s, Entry::Fence);
        assert_eq!(TWICE.apply(&mut s, same(0)), Some((0, Told::Refused)));
        assert_eq!(s.stores, 1);
    }
}
