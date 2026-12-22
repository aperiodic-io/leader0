//! An exporter's retries of a span through the OTLP door (`POST /v1/traces`,
//! `crates/otlp/src/lib.rs`), against the door's memory of the spans
//! it stored and is storing (`otlp::Seen`).
//!
//! An exporter sends a request, and sends it again when told 429 or 503, when its answer is
//! lost, or when it gives up waiting (its connection closes under the door). The door appends
//! each span once (`Http::append_as`); the cluster's own retries of a batch are the batch's
//! identity's (`Replication`), below this model: an append here is stored, refused (none of
//! it), or, as a tolerance, of unknown outcome.
//!
//! Invariants: `StoredOnce` (the stream holds the span at most once) and `AckedIsStored` (an
//! exporter told 200 has its span stored). Rules, a switch each:
//! - `remember`: a span stored is remembered, and a try of it is answered 200 and appends
//!   nothing (`Seen::begin` → `Begin::Stored` in `otlp::store`). Off: a retry after a lost
//!   answer stores it again.
//! - `block`: a try of a span another try is storing is told 503 (`Begin::Storing`). Off: two
//!   tries append it side by side.
//! - `detached`: a request's spans are stored by a task of their own (`tokio::spawn` in
//!   `otlp::traces`), which an exporter that gives up does not cut off. Off: the request's
//!   future is dropped mid-append, its guard (`Storing::drop`) forgets the span as storing
//!   while the append may still land, and the retry appends it again.
//!
//! Tolerances, which must fail (`spec/README.md`, OTLP): `restart` (a gateway restarted, or
//! another gateway, forgets what it stored: `Seen` is in memory), `evict` (the token's
//! window, `SEEN` spans, passes the span by before its retry: its own newer spans push it
//! out, another token's do not, `Spans`) and `unknown` (an append whose outcome is not
//! known is answered 503, and the retry may store a second copy).

use crate::checker::{Case, CheckResult, Model, check_safety};

const TRIES: usize = 3;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Try {
    Unsent,
    /// At the door, not yet looked up in `Seen`.
    Sent,
    /// Appending, its request waiting for it.
    Appending,
    /// Appending in its own task (`detached`), the exporter gone: its answer is heard by none.
    Abandoned,
    /// The door's answer on its way: 200, or one to retry.
    Answer(bool),
    /// Heard, lost, or given up on: the exporter is done with it.
    Done,
    /// Given up on while appending, not detached: the append lands or not, unowned.
    Orphan,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct State {
    tries: [Try; TRIES],
    /// Copies of the span in the stream.
    stored: u8,
    seen_stored: bool,
    seen_storing: bool,
    acked: bool,
    faults: u8,
}

struct Otlp {
    remember: bool,
    block: bool,
    detached: bool,
    restart: bool,
    evict: bool,
    unknown: bool,
    max_faults: u8,
}

impl Otlp {
    /// The exporter's latest try, if it may send another: every try is done and none heard 200.
    fn may_send(&self, s: &State) -> Option<usize> {
        let next = s.tries.iter().position(|t| *t == Try::Unsent)?;
        let quiet =
            (s.tries[..next].iter()).all(|t| matches!(t, Try::Done | Try::Orphan | Try::Abandoned));
        (quiet && !s.acked).then_some(next)
    }
}

impl Model for Otlp {
    type State = State;

    fn init(&self) -> Vec<State> {
        vec![State {
            tries: [Try::Unsent; TRIES],
            stored: 0,
            seen_stored: false,
            seen_storing: false,
            acked: false,
            faults: 0,
        }]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        // Send: the exporter's next try
        if let Some(i) = self.may_send(s) {
            let mut ns = *s;
            ns.tries[i] = Try::Sent;
            out.push(ns);
        }
        let fault = s.faults < self.max_faults;
        for i in 0..TRIES {
            match s.tries[i] {
                // Begin (`Seen::begin`)
                Try::Sent => {
                    let mut ns = *s;
                    if self.remember && s.seen_stored {
                        ns.tries[i] = Try::Answer(true);
                    } else if self.block && s.seen_storing {
                        ns.tries[i] = Try::Answer(false);
                    } else {
                        ns.seen_storing = true;
                        ns.tries[i] = Try::Appending;
                    }
                    out.push(ns);
                }
                // Append (`Http::append_as`), then end (`Seen::end`): stored, refused, or
                // (`unknown`) stored or not and answered 503
                Try::Appending | Try::Abandoned => {
                    let outcomes: &[(u8, bool)] = match self.unknown {
                        false => &[(1, true), (0, false)],
                        true => &[(1, true), (0, false), (1, false)],
                    };
                    for &(copies, ok) in outcomes {
                        let mut ns = *s;
                        ns.stored += copies;
                        ns.seen_storing = false;
                        ns.seen_stored |= ok;
                        ns.tries[i] = match s.tries[i] {
                            Try::Abandoned => Try::Done,
                            _ => Try::Answer(ok),
                        };
                        out.push(ns);
                    }
                }
                // Hear the answer
                Try::Answer(ok) => {
                    let mut ns = *s;
                    ns.acked |= ok;
                    ns.tries[i] = Try::Done;
                    out.push(ns);
                }
                // An orphaned append lands, or not (the guard forgot it when it was dropped)
                Try::Orphan => {
                    for copies in [0, 1] {
                        let mut ns = *s;
                        ns.stored += copies;
                        ns.tries[i] = Try::Done;
                        out.push(ns);
                    }
                }
                Try::Unsent | Try::Done => {}
            }
            if !fault {
                continue;
            }
            // Lose the answer, or give up waiting: the exporter is done with the try
            let mut ns = *s;
            ns.faults += 1;
            match s.tries[i] {
                Try::Answer(_) | Try::Sent => ns.tries[i] = Try::Done,
                // (the task goes on, and its answer is heard by none)
                Try::Appending if self.detached => ns.tries[i] = Try::Abandoned,
                Try::Appending => {
                    ns.seen_storing = false; // (`Storing::drop`)
                    ns.tries[i] = Try::Orphan;
                }
                _ => continue,
            }
            out.push(ns);
        }
        // Evict: the token's window passes the span by (`Seen::end` drops the oldest)
        if self.evict && s.faults < self.max_faults && s.seen_stored {
            let mut ns = *s;
            ns.faults += 1;
            ns.seen_stored = false;
            out.push(ns);
        }
        // Restart: the door forgets what it stored and is storing; its appends land or not
        if self.restart && s.faults < self.max_faults && s.seen_stored {
            let mut ns = *s;
            ns.faults += 1;
            (ns.seen_stored, ns.seen_storing) = (false, false);
            out.push(ns);
        }
    }

    fn check_inv(&self, s: &State, _has_next: bool) -> Result<(), &'static str> {
        if s.stored > 1 {
            return Err("StoredOnce");
        }
        if s.acked && s.stored == 0 {
            return Err("AckedIsStored");
        }
        Ok(())
    }
}

struct Faults {
    restart: bool,
    evict: bool,
    unknown: bool,
}

const NONE: Faults = Faults {
    restart: false,
    evict: false,
    unknown: false,
};

fn run(remember: bool, block: bool, detached: bool, f: Faults) -> CheckResult {
    check_safety(&Otlp {
        remember,
        block,
        detached,
        restart: f.restart,
        evict: f.evict,
        unknown: f.unknown,
        max_faults: 2,
    })
}

pub fn cases() -> Vec<Case> {
    let case = |name, expect, run| Case {
        name,
        spec: "OtlpRetry",
        source_file: file!(),
        expect,
        nightly: false,
        run,
    };
    vec![
        case("otlp/MC_otlp", None, || run(true, true, true, NONE)),
        case("otlp/MC_otlp_forgets", Some("StoredOnce"), || {
            run(false, true, true, NONE)
        }),
        case("otlp/MC_otlp_side_by_side", Some("StoredOnce"), || {
            run(true, false, true, NONE)
        }),
        case("otlp/MC_otlp_cut_off", Some("StoredOnce"), || {
            run(true, true, false, NONE)
        }),
        // the tolerances: memory per gateway process, a window per token, and an outcome
        // the door does not know
        case("otlp/MC_otlp_restart", Some("StoredOnce"), || {
            let restart = Faults {
                restart: true,
                ..NONE
            };
            run(true, true, true, restart)
        }),
        case("otlp/MC_otlp_evicted", Some("StoredOnce"), || {
            let evict = Faults {
                evict: true,
                ..NONE
            };
            run(true, true, true, evict)
        }),
        case("otlp/MC_otlp_unknown", Some("StoredOnce"), || {
            let unknown = Faults {
                unknown: true,
                ..NONE
            };
            run(true, true, true, unknown)
        }),
    ]
}
