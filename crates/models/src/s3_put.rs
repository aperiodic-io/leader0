//! What a create-only PUT of the S3 store (`crates/object/src/s3.rs`, `put`) says of the
//! object: two nodes that PUT one name learn which of them wrote it from the answer, and one
//! told "already there" leaves the name to the other.
//!
//! One name, this writer's PUT of it and another writer's, against a store whose answer may be
//! lost and a front end before it that may answer by itself.
//!
//! Actions: `Send` (one attempt, `put`), answered by the store: stored, the name is taken
//! (412), another PUT of the name is under way (409), slow down (503 `SlowDown`, nothing done);
//! or not by it: the answer is lost or says the server failed (500, 502, a bare 503, a cut),
//! whether or not the object was stored; or a front end answers 2xx with no ETag and stores
//! nothing. `Theirs`: the other writer's PUT begins, and stores or gives up.
//!
//! Invariants: `AnsweredIsStored`: a PUT answered "stored" stored this writer's object.
//! `TakenIsTheirs`: a PUT answered "already there" met an object that is not this writer's.
//!
//! Its rules, a switch each:
//! - `once`: a conditional PUT whose outcome is not known is not sent again (`retry`). Off: the
//!   second attempt meets the first's object and says it is another's.
//! - `slow_down`: a 503 is sent again only if its code is `SlowDown`. Off: a bare 503 may
//!   follow a stored object.
//! - `conflict`: a 409 is sent again and is never "already there". Off: the other PUT may give
//!   up, and no object is there.
//! - `etag`: only a 200 with an ETag says stored. Off: a front end's 2xx is taken for one.
//! - `read_back`: a PUT sent again after a busy answer (429, 503 `SlowDown`), which a store may
//!   give after it stored the object (older MinIO releases), reads the object back before it
//!   says "already there" (`put_now`'s `ours`). Off: it says so of its own object.
//! - `unsure`: a read back that fails says the outcome is not known (`put_now`, where `ours`
//!   is an error). Off: it says "already there", of what may be its own object.
//!
//! Not modelled: an overwrite, which is the same however often it is done except for a first
//! attempt that lands after a later writer's, as with any client that retries it (a delete
//! too); a PUT over an `ETag`, which follows the create's retry rule and read back. A read back
//! that finds the object's bytes its own takes them for stored, whoever wrote them: the same
//! bytes are the same object.

use crate::checker::{Case, CheckResult, Model, check_safety};

/// The attempts of one PUT.
const TRIES: u8 = 3;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Object {
    None,
    Ours,
    Theirs,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Other {
    Idle,
    UnderWay,
    Done,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Answer {
    Waiting,
    Stored,
    Taken,
    /// An error: the caller knows nothing, or that nothing was done.
    Failed,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct State {
    object: Object,
    other: Other,
    tries: u8,
    answer: Answer,
    /// An attempt before was answered busy, and may have stored the object.
    busy: bool,
}

struct S3Put {
    once: bool,
    slow_down: bool,
    conflict: bool,
    etag: bool,
    read_back: bool,
    unsure: bool,
}

/// `s` after an attempt that is made again while any are left.
fn again(mut s: State) -> State {
    if s.tries == TRIES {
        s.answer = Answer::Failed;
    }
    s
}

fn answered(mut s: State, answer: Answer) -> State {
    s.answer = answer;
    s
}

impl S3Put {
    fn send(&self, s: &State, out: &mut Vec<State>) {
        let mut s = *s;
        s.tries += 1;
        // nothing done, and the answer says so
        out.push(again(s));
        match s.object {
            Object::None if s.other == Other::UnderWay => {
                // 409
                out.push(match self.conflict {
                    true => again(s),
                    false => answered(s, Answer::Taken),
                });
            }
            Object::None => {
                let mut stored = s;
                stored.object = Object::Ours;
                out.push(answered(stored, Answer::Stored));
                // stored, and the answer lost or a failure's
                out.push(self.unknown(stored));
                // ... or a bare 503
                out.push(self.busy(stored));
                // ... or a busy one, sent again
                out.push(again(State {
                    busy: true,
                    ..stored
                }));
            }
            // 412
            _ if self.read_back && s.busy => {
                // read back: its bytes are ours or another's ...
                out.push(answered(
                    s,
                    match s.object {
                        Object::Ours => Answer::Stored,
                        _ => Answer::Taken,
                    },
                ));
                // ... or the read fails
                out.push(answered(
                    s,
                    match self.unsure {
                        true => Answer::Failed,
                        false => Answer::Taken,
                    },
                ));
            }
            _ => out.push(answered(s, Answer::Taken)),
        }
        // not stored, and the outcome not known to the client
        out.push(self.unknown(s));
        out.push(self.busy(s));
        // a front end's 2xx: nothing stored
        out.push(answered(
            s,
            match self.etag {
                true => Answer::Failed,
                false => Answer::Stored,
            },
        ));
    }

    fn unknown(&self, s: State) -> State {
        match self.once {
            true => answered(s, Answer::Failed),
            false => again(s),
        }
    }

    /// A 503 whose code is not `SlowDown`.
    fn busy(&self, s: State) -> State {
        match self.slow_down {
            true => answered(s, Answer::Failed),
            false => again(s),
        }
    }
}

impl Model for S3Put {
    type State = State;

    fn init(&self) -> Vec<State> {
        vec![State {
            object: Object::None,
            other: Other::Idle,
            tries: 0,
            answer: Answer::Waiting,
            busy: false,
        }]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        if s.answer == Answer::Waiting {
            self.send(s, out);
        }
        match s.other {
            Other::Idle => {
                let mut ns = *s;
                ns.other = Other::UnderWay;
                out.push(ns);
            }
            Other::UnderWay => {
                let mut ns = *s;
                ns.other = Other::Done;
                // it gives up
                out.push(ns);
                if ns.object == Object::None {
                    ns.object = Object::Theirs;
                    out.push(ns);
                }
            }
            Other::Done => {}
        }
    }

    fn check_inv(&self, s: &State, _has_next: bool) -> Result<(), &'static str> {
        match s.answer {
            Answer::Stored if s.object != Object::Ours => Err("AnsweredIsStored"),
            Answer::Taken if s.object != Object::Theirs => Err("TakenIsTheirs"),
            _ => Ok(()),
        }
    }
}

fn run(
    once: bool,
    slow_down: bool,
    conflict: bool,
    etag: bool,
    read_back: bool,
    unsure: bool,
) -> CheckResult {
    check_safety(&S3Put {
        once,
        slow_down,
        conflict,
        etag,
        read_back,
        unsure,
    })
}

pub fn cases() -> Vec<Case> {
    let case = |name, expect, run| Case {
        name,
        spec: "S3Put",
        source_file: file!(),
        expect,
        nightly: false,
        run,
    };
    let theirs = Some("TakenIsTheirs");
    vec![
        case("s3_put/MC_s3_put", None, || {
            run(true, true, true, true, true, true)
        }),
        case("s3_put/MC_s3_put_sent_again", theirs, || {
            run(false, true, true, true, true, true)
        }),
        case("s3_put/MC_s3_put_bare_503", theirs, || {
            run(true, false, true, true, true, true)
        }),
        case("s3_put/MC_s3_put_conflict_taken", theirs, || {
            run(true, true, false, true, true, true)
        }),
        case("s3_put/MC_s3_put_any_2xx", Some("AnsweredIsStored"), || {
            run(true, true, true, false, true, true)
        }),
        case("s3_put/MC_s3_put_busy_after_done", theirs, || {
            run(true, true, true, true, false, true)
        }),
        case("s3_put/MC_s3_put_read_back_fails", theirs, || {
            run(true, true, true, true, true, false)
        }),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_design_holds_and_each_rule_is_needed() {
        for c in cases().into_iter().filter(|c| !c.nightly) {
            let r = (c.run)();
            assert_eq!(r.violated, c.expect, "{}", c.name);
            // the design's state graph, pinned: a model's step changed changes it
            if c.name == "s3_put/MC_s3_put" {
                assert_eq!(r.distinct, 63, "{}", c.name);
            }
        }
    }
}
