//! The agent trace router (docs/TRACE-ROUTER.md): the OTLP door's tee of each span to
//! the tenant's route stream (`_route/{tenant}/{shard}`), and a worker per destination that
//! reads the route stream from its reader group's committed position, sends, and commits.
//! One shard, `SPANS` spans, `DESTS`
//! destinations, `WORKERS` gateways that may each work any destination's group.
//!
//! The code each action is:
//! - Send, Session, Route, Answer: the OTLP door's tee (`crates/otlp`): a span appended to its
//!   session stream and to the route stream, each once by its dedup key (`otlp.rs`'s model is
//!   that one's), the exporter answered 200.
//! - Look, Take, Lost: `router::Lease::take` and `held` (the owned stream
//!   `_route/{tenant}/lease/...`, an epoch a take): a worker looks (the fence, and that no
//!   heartbeat comes) and claims later, others stepping between; Lapse is time passing with
//!   no renewal.
//! - Resume, Notice, Expire, Read: `router::Worker::resume` (the group's `Control::Position`)
//!   and `Worker::step`'s read of the route stream from its cursor.
//! - Reply: the destination's answer to a send (2xx; 5xx, 429 or a timeout to retry, the cursor
//!   held; 4xx dead-lettered); a timeout's send may have landed.
//! - DeadLetter: `Worker::dead_letter` (an append to `_route/{tenant}/dead/{destination}`).
//! - Commit: `Control::Commit` of the destination's group, `route:{destination}`, with the
//!   generation it resumed at; a commit of an older one is refused (the Resume model's rule A).
//!   Its answer may be lost, whether it landed or not. The span is counted (`Metrics`, the
//!   tenant's ledger) once it is answered.
//! - Crash: a gateway dies, its sends in flight land or not; it keeps its lease record until it
//!   lapses or it takes it again when it restarts.
//! - Trim: the route class's retention cuts the stream under a lagging cursor.
//! - Rewind: an operator's commit of the next generation to the stream's start (not built: the
//!   model says what one must keep).
//!
//! Invariants: `CommitNeverPassesUndelivered` (a destination's committed position passes only
//! spans delivered to it, dead-lettered for it or counted expired for it), `AckedIsDelivered`
//! (once nothing is left to do, every span the door acknowledged is one of these for every
//! destination), `RewindResends` (after a rewind, no span the rewind owes is passed unsent), and
//! `NoDuplicateWithoutFault` (a destination gets a span twice only after a fault: a crash, a
//! lapsed lease, a timeout or a rewind), and `DeliveredIsCounted` (once nothing is left to do,
//! a span that a destination has is counted for it, unless a gateway crashed, a lease lapsed or
//! a worker gave up a commit refused too often: the count is the worker's own, and goes with
//! it). Delivery is at-least-once by design:
//! `MC_router_at_most_once` keeps the counterexample of a span sent twice across a takeover
//! (`AtMostOnceSend`).
//!
//! Rules, a switch each, each with a config that turns it off and must fail:
//! - `ack_after_both`: the door answers 200 only once the route stream holds the span too. Off:
//!   it answers after the session stream's append, the route stream's in the background, which a
//!   crash of the gateway loses (`AckedIsDelivered`).
//! - `lease`: one worker a destination, by lease; a worker checks it before each send and stops
//!   when it lost it. Off: two gateways send the same span with no fault
//!   (`NoDuplicateWithoutFault`).
//! - `claim_once`: a claim is of the epoch above the fence the worker looked at, so it is
//!   refused, fencing no one, if another claimed since. Off: the claim is unconditional, and
//!   two workers that looked together both take the lease, the second while the first sends
//!   (`NoDuplicateWithoutFault`; found by a flake of the router's test: the model's take was
//!   one step).
//! - `own_group`: each destination its own group (`route:{destination}`). Off: one group, and one
//!   destination's commit passes a span another has not had (`CommitNeverPassesUndelivered`).
//! - `commit_after`: commit only after the answer (or the dead letter). Off: commit at the read
//!   (`CommitNeverPassesUndelivered`).
//! - `hold`: a 5xx, 429 or timeout holds the cursor and retries until `MAX_ATTEMPTS`, then
//!   dead-letters. Off: the batch is passed over (`CommitNeverPassesUndelivered`).
//! - `dead_letter_first`: the dead letter is appended before the commit. Off: committed first,
//!   then appended, which a crash between loses (`CommitNeverPassesUndelivered`).
//! - `generation`: a commit carries the generation the worker resumed at, and one of an older
//!   generation is refused. Off: a worker mid-send across a rewind commits past what the rewind
//!   owes (`RewindResends`).
//! - `ask_again`: a commit whose answer is lost is asked for again, till it is answered, the
//!   lease is another's or it was refused too often (`REFUSALS`). Off: the worker starts again
//!   from the group's position, which may be past a span that it delivered and never counted
//!   (`DeliveredIsCounted`).
//! - `count_expired`: spans retention cut under a cursor are counted expired for the
//!   destination. Off: skipped silently (`CommitNeverPassesUndelivered`).

use crate::checker::{Case, CheckResult, Model, check_safety};

const SPANS: usize = 2;
const DESTS: usize = 2;
const WORKERS: usize = 2;
/// Sends of a batch before it is dead-lettered (`retry.max_attempts`).
const MAX_ATTEMPTS: u8 = 2;
const NOBODY: u8 = u8::MAX;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct Door {
    /// The exporter's request is at the door.
    inflight: bool,
    session: bool,
    /// On the route stream.
    routed: bool,
    /// The route stream's append left to a background task (`ack_after_both` off).
    pending: bool,
    acked: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
enum Phase {
    #[default]
    Idle,
    /// Looked at a free lease, its claim to come.
    Claim,
    Ready,
    /// The span at the cursor sent, its answer awaited.
    Sending,
    /// To be dead-lettered, then committed.
    Dead,
    /// Committed past, its dead letter still to append (`dead_letter_first` off).
    AppendDead,
    /// To commit this position.
    Commit(u8),
    /// The same, asked for before with no answer.
    Again(u8),
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct Slot {
    phase: Phase,
    cursor: u8,
    /// The group's generation it resumed at.
    gen_: u8,
    /// The lease's epoch it holds.
    epoch: u8,
    attempts: u8,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct Dest {
    delivered: u8,
    dead: u8,
    expired: u8,
    /// Counted as delivered, by any worker.
    counted: u8,
    /// Spans a rewind owes: to be sent (or dead-lettered, or expired) again.
    owed: u8,
    dup: bool,
    holder: u8,
    epoch: u8,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct State {
    door: [Door; SPANS],
    /// The route stream: span ids by position, `len` of them, the first `low` cut by retention.
    route: [u8; SPANS],
    len: u8,
    low: u8,
    /// Each group's committed position and generation (`own_group` off: group 0 alone).
    commit: [(u8, u8); DESTS],
    dest: [Dest; DESTS],
    slot: [[Slot; DESTS]; WORKERS],
    faults: u8,
    /// A fault that excuses a duplicate has happened.
    excuse: bool,
    /// A worker that may have had a span to count is gone, lost its lease or gave up.
    gone: bool,
}

struct Router {
    ack_after_both: bool,
    lease: bool,
    claim_once: bool,
    own_group: bool,
    commit_after: bool,
    hold: bool,
    dead_letter_first: bool,
    generation: bool,
    count_expired: bool,
    ask_again: bool,
    /// Check `AtMostOnceSend` (the evidence that delivery is at-least-once).
    at_most_once: bool,
    /// Check `NeverAcked`: the evidence that the door does acknowledge spans, so
    /// `AckedIsDelivered` is not kept by none being acknowledged.
    never_acked: bool,
    max_faults: u8,
}

fn bit(span: u8) -> u8 {
    1 << span
}

impl Router {
    fn group(&self, d: usize) -> usize {
        if self.own_group { d } else { 0 }
    }

    /// The spans at positions `from..to`.
    fn spans(s: &State, from: u8, to: u8) -> u8 {
        (from..to).fold(0, |m, p| m | bit(s.route[p as usize]))
    }

    fn done(s: &State, d: usize) -> u8 {
        s.dest[d].delivered | s.dest[d].dead | s.dest[d].expired
    }

    fn holds(&self, s: &State, w: usize, d: usize) -> bool {
        !self.lease || (s.dest[d].holder == w as u8 && s.dest[d].epoch == s.slot[w][d].epoch)
    }

    /// `Control::Commit`: refused if the worker resumed at an older generation (`generation`).
    fn commit(&self, ns: &mut State, w: usize, d: usize, to: u8) {
        let g = self.group(d);
        let sl = &mut ns.slot[w][d];
        if self.generation && sl.gen_ != ns.commit[g].1 {
            (sl.cursor, sl.gen_) = ns.commit[g];
        } else {
            ns.commit[g].0 = to;
            sl.cursor = to;
        }
        sl.attempts = 0;
    }

    fn deliver(ns: &mut State, d: usize, span: u8) {
        let dd = &mut ns.dest[d];
        dd.dup |= dd.delivered & bit(span) != 0;
        dd.delivered |= bit(span);
        dd.owed &= !bit(span);
    }

    fn dead_letter(ns: &mut State, d: usize, span: u8) {
        ns.dest[d].dead |= bit(span);
        ns.dest[d].owed &= !bit(span);
    }

    /// A send that failed to retry (5xx, 429, timeout): held, or (`hold` off) passed over.
    fn retry(&self, sl: &mut Slot) {
        if !self.hold {
            sl.phase = Phase::Commit(sl.cursor + 1);
        } else if sl.attempts + 1 >= MAX_ATTEMPTS {
            sl.phase = Phase::Dead;
        } else {
            sl.attempts += 1;
            sl.phase = Phase::Ready;
        }
    }

    fn door(&self, s: &State, out: &mut Vec<State>) {
        for i in 0..SPANS {
            let dr = s.door[i];
            // Answer 200: both appends acked, or (`ack_after_both` off) the session's alone (a
            // step of its own: after the appends' steps' `continue`, it was never taken with
            // both done)
            if dr.inflight && dr.session && (dr.routed || !self.ack_after_both) {
                let mut ns = *s;
                let n = &mut ns.door[i];
                (n.acked, n.inflight, n.pending) = (true, false, !dr.routed);
                out.push(ns);
            }
            let mut ns = *s;
            let n = &mut ns.door[i];
            if !dr.acked && !dr.inflight {
                n.inflight = true;
            } else if dr.inflight && !dr.session {
                n.session = true;
            } else if (dr.inflight || dr.pending) && !dr.routed {
                // (stored once by its dedup key: an exporter's retry finds it routed)
                n.routed = true;
                n.pending = false;
                ns.route[ns.len as usize] = i as u8;
                ns.len += 1;
            } else {
                continue;
            }
            out.push(ns);
        }
        // Crash of the gateway's door: requests in flight dropped (the exporter retries those
        // not acked), background appends lost
        if s.faults < self.max_faults && s.door.iter().any(|d| d.inflight || d.pending) {
            let mut ns = *s;
            ns.faults += 1;
            for d in &mut ns.door {
                (d.inflight, d.pending) = (false, false);
            }
            out.push(ns);
        }
    }

    fn worker(&self, s: &State, w: usize, d: usize, out: &mut Vec<State>) {
        let g = self.group(d);
        let sl = s.slot[w][d];
        let fault = s.faults < self.max_faults;
        match sl.phase {
            // Look: the lease free, or its own record after a restart
            Phase::Idle => {
                let dd = s.dest[d];
                if self.lease && dd.holder != NOBODY && dd.holder != w as u8 {
                    return;
                }
                let mut ns = *s;
                ns.slot[w][d].phase = Phase::Claim;
                out.push(ns);
            }
            // Take the lease, resume at the commit
            Phase::Claim => {
                let mut ns = *s;
                if self.lease {
                    ns.dest[d].holder = w as u8;
                    ns.dest[d].epoch += 1;
                }
                // (`claim_once`: the others' claims, of the epoch now taken, are refused:
                // stepped here, as a refusal changes nothing else)
                for other in &mut ns.slot {
                    if self.claim_once && other[d].phase == Phase::Claim {
                        other[d] = Slot::default();
                    }
                }
                let (cursor, gen_) = s.commit[g];
                ns.slot[w][d] = Slot {
                    phase: Phase::Ready,
                    cursor,
                    gen_,
                    epoch: ns.dest[d].epoch,
                    attempts: 0,
                };
                out.push(ns);
            }
            Phase::Ready => {
                let mut ns = *s;
                let n = &mut ns.slot[w][d];
                if !self.holds(s, w, d) {
                    // Lost: it stops before its next send
                    n.phase = Phase::Idle;
                } else if sl.gen_ != s.commit[g].1 {
                    // Notice a rewind (the position's generation moved on)
                    (n.cursor, n.gen_) = s.commit[g];
                } else if sl.cursor < s.low {
                    // Expire what retention cut under the cursor
                    if self.count_expired {
                        let cut = Self::spans(s, sl.cursor, s.low);
                        ns.dest[d].expired |= cut;
                        ns.dest[d].owed &= !cut;
                    }
                    ns.slot[w][d].cursor = s.low;
                } else if sl.cursor < s.len {
                    // Read the span at the cursor and send it
                    n.phase = Phase::Sending;
                    if !self.commit_after {
                        self.commit(&mut ns, w, d, sl.cursor + 1);
                        (ns.slot[w][d].cursor, ns.slot[w][d].phase) = (sl.cursor, Phase::Sending);
                    }
                } else {
                    return;
                }
                out.push(ns);
            }
            Phase::Sending => {
                let span = s.route[sl.cursor as usize];
                // 2xx
                let mut ns = *s;
                Self::deliver(&mut ns, d, span);
                ns.slot[w][d].phase = Phase::Commit(sl.cursor + 1);
                out.push(ns);
                if !fault {
                    return;
                }
                // 5xx or 429: not taken, retried
                let mut ns = *s;
                ns.faults += 1;
                self.retry(&mut ns.slot[w][d]);
                out.push(ns);
                // A timeout: taken or not, retried
                let mut ns = *s;
                ns.faults += 1;
                ns.excuse = true;
                Self::deliver(&mut ns, d, span);
                self.retry(&mut ns.slot[w][d]);
                out.push(ns);
                // 4xx: dead-lettered
                let mut ns = *s;
                ns.faults += 1;
                ns.slot[w][d].phase = Phase::Dead;
                out.push(ns);
            }
            Phase::Dead => {
                let span = s.route[sl.cursor as usize];
                let mut ns = *s;
                if self.dead_letter_first {
                    Self::dead_letter(&mut ns, d, span);
                    self.commit(&mut ns, w, d, sl.cursor + 1);
                    ns.slot[w][d].phase = Phase::Ready;
                } else {
                    self.commit(&mut ns, w, d, sl.cursor + 1);
                    // (refused or not, its append is still to come)
                    ns.slot[w][d].cursor = sl.cursor;
                    ns.slot[w][d].phase = Phase::AppendDead;
                }
                out.push(ns);
            }
            Phase::AppendDead => {
                let mut ns = *s;
                Self::dead_letter(&mut ns, d, s.route[sl.cursor as usize]);
                ns.slot[w][d].cursor = sl.cursor + 1;
                ns.slot[w][d].phase = Phase::Ready;
                out.push(ns);
            }
            // The lease is another's: that one resumes at whatever this one committed
            Phase::Again(_) if !self.holds(s, w, d) => {
                let mut ns = *s;
                ns.slot[w][d].phase = Phase::Idle;
                out.push(ns);
            }
            Phase::Commit(to) | Phase::Again(to) => {
                // Refused too often (`REFUSALS`): it gives up, and starts again
                if fault && matches!(sl.phase, Phase::Again(_)) {
                    let mut ns = *s;
                    ns.faults += 1;
                    ns.excuse = true;
                    ns.gone = true;
                    ns.slot[w][d].phase = Phase::Idle;
                    out.push(ns);
                }
                let mut ns = *s;
                self.commit(&mut ns, w, d, to);
                ns.dest[d].counted |= bit(s.route[to as usize - 1]);
                ns.slot[w][d].phase = Phase::Ready;
                out.push(ns);
                if !fault {
                    return;
                }
                // Its answer is lost: it landed or not
                for landed in [false, true] {
                    let mut ns = *s;
                    ns.faults += 1;
                    // (asked again, it is sent no second time)
                    ns.excuse |= !self.ask_again;
                    if landed {
                        self.commit(&mut ns, w, d, to);
                    }
                    ns.slot[w][d] = Slot {
                        phase: match self.ask_again {
                            true => Phase::Again(to),
                            false => Phase::Idle,
                        },
                        ..sl
                    };
                    out.push(ns);
                }
            }
        }
    }

    fn faults(&self, s: &State, out: &mut Vec<State>) {
        if s.faults >= self.max_faults {
            return;
        }
        let mut base = *s;
        base.faults += 1;
        base.excuse = true;
        // Crash of a gateway's router: its sends in flight land or not
        for w in 0..WORKERS {
            if s.slot[w].iter().all(|sl| sl.phase == Phase::Idle) {
                continue;
            }
            let sending: Vec<usize> = (0..DESTS)
                .filter(|&d| s.slot[w][d].phase == Phase::Sending)
                .collect();
            for landed in 0..1u8 << sending.len() {
                let mut ns = base;
                for (k, &d) in sending.iter().enumerate() {
                    if landed & (1 << k) != 0 {
                        Self::deliver(&mut ns, d, s.route[s.slot[w][d].cursor as usize]);
                    }
                }
                ns.slot[w] = [Slot::default(); DESTS];
                ns.gone = true;
                out.push(ns);
            }
        }
        for d in 0..DESTS {
            // A lease lapses (its holder not renewing in time)
            if self.lease && s.dest[d].holder != NOBODY {
                let mut ns = base;
                ns.dest[d].holder = NOBODY;
                ns.gone = true;
                out.push(ns);
            }
            // Rewind to the stream's start: a commit of the next generation
            let g = self.group(d);
            if s.commit[g].0 > s.low {
                let mut ns = base;
                ns.dest[d].owed |= Self::spans(s, s.low, s.commit[g].0);
                ns.commit[g] = (s.low, s.commit[g].1 + 1);
                out.push(ns);
            }
        }
        // Retention cuts the oldest span
        if s.low < s.len {
            let mut ns = base;
            ns.excuse = s.excuse;
            ns.low += 1;
            out.push(ns);
        }
    }
}

impl Model for Router {
    type State = State;

    fn init(&self) -> Vec<State> {
        let dest = Dest {
            delivered: 0,
            dead: 0,
            expired: 0,
            counted: 0,
            owed: 0,
            dup: false,
            holder: NOBODY,
            epoch: 0,
        };
        vec![State {
            door: [Door::default(); SPANS],
            route: [0; SPANS],
            len: 0,
            low: 0,
            commit: [(0, 0); DESTS],
            dest: [dest; DESTS],
            slot: [[Slot::default(); DESTS]; WORKERS],
            faults: 0,
            excuse: false,
            gone: false,
        }]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        self.door(s, out);
        for w in 0..WORKERS {
            for d in 0..DESTS {
                self.worker(s, w, d, out);
            }
        }
        self.faults(s, out);
    }

    fn check_inv(&self, s: &State, has_next: bool) -> Result<(), &'static str> {
        for d in 0..DESTS {
            let at = s.commit[self.group(d)].0;
            if Self::spans(s, 0, at) & !Self::done(s, d) != 0 {
                return Err("CommitNeverPassesUndelivered");
            }
            if Self::spans(s, 0, at) & s.dest[d].owed != 0 {
                return Err("RewindResends");
            }
            if self.never_acked && s.door.iter().any(|d| d.acked) {
                return Err("NeverAcked");
            }
            if self.at_most_once && s.dest[d].dup {
                return Err("AtMostOnceSend");
            }
            if s.dest[d].dup && !s.excuse {
                return Err("NoDuplicateWithoutFault");
            }
            if !has_next {
                let acked = (0..SPANS).filter(|&i| s.door[i].acked);
                if acked.fold(0, |m, i| m | bit(i as u8)) & !Self::done(s, d) != 0 {
                    return Err("AckedIsDelivered");
                }
                if s.dest[d].owed != 0 {
                    return Err("RewindResends");
                }
                let dd = s.dest[d];
                if !s.gone && dd.delivered & !(dd.counted | dd.dead | dd.expired) != 0 {
                    return Err("DeliveredIsCounted");
                }
            }
        }
        Ok(())
    }
}

const ALL: Router = Router {
    ack_after_both: true,
    lease: true,
    claim_once: true,
    own_group: true,
    commit_after: true,
    hold: true,
    dead_letter_first: true,
    generation: true,
    count_expired: true,
    ask_again: true,
    at_most_once: false,
    never_acked: false,
    max_faults: 2,
};

fn run(r: Router) -> CheckResult {
    check_safety(&r)
}

pub fn cases() -> Vec<Case> {
    let case = |name, expect, run| Case {
        name,
        spec: "TraceRouter",
        source_file: file!(),
        expect,
        nightly: false,
        run,
    };
    vec![
        case("router/MC_router", None, || run(ALL)),
        Case {
            nightly: true,
            ..case("router/Nightly_router", None, || {
                run(Router {
                    max_faults: 3,
                    ..ALL
                })
            })
        },
        case(
            "router/MC_router_ack_before_route",
            Some("AckedIsDelivered"),
            || {
                run(Router {
                    ack_after_both: false,
                    ..ALL
                })
            },
        ),
        case(
            "router/MC_router_no_lease",
            Some("NoDuplicateWithoutFault"),
            || {
                run(Router {
                    lease: false,
                    ..ALL
                })
            },
        ),
        case(
            "router/MC_router_unconditional_claim",
            Some("NoDuplicateWithoutFault"),
            || {
                run(Router {
                    claim_once: false,
                    ..ALL
                })
            },
        ),
        case(
            "router/MC_router_shared_group",
            Some("CommitNeverPassesUndelivered"),
            || {
                run(Router {
                    own_group: false,
                    ..ALL
                })
            },
        ),
        case(
            "router/MC_router_commit_at_read",
            Some("CommitNeverPassesUndelivered"),
            || {
                run(Router {
                    commit_after: false,
                    ..ALL
                })
            },
        ),
        case(
            "router/MC_router_skip_on_5xx",
            Some("CommitNeverPassesUndelivered"),
            || run(Router { hold: false, ..ALL }),
        ),
        case(
            "router/MC_router_commit_before_dead_letter",
            Some("CommitNeverPassesUndelivered"),
            || {
                run(Router {
                    dead_letter_first: false,
                    ..ALL
                })
            },
        ),
        case(
            "router/MC_router_no_generation",
            Some("RewindResends"),
            || {
                run(Router {
                    generation: false,
                    ..ALL
                })
            },
        ),
        case(
            "router/MC_router_expired_uncounted",
            Some("CommitNeverPassesUndelivered"),
            || {
                run(Router {
                    count_expired: false,
                    ..ALL
                })
            },
        ),
        case(
            "router/MC_router_commit_asked_once",
            Some("DeliveredIsCounted"),
            || {
                run(Router {
                    ask_again: false,
                    ..ALL
                })
            },
        ),
        // spans are acknowledged (the base config's `AckedIsDelivered` is about some)
        case("router/MC_router_acks", Some("NeverAcked"), || {
            run(Router {
                never_acked: true,
                ..ALL
            })
        }),
        // At-least-once, by design: a takeover while the old holder is mid-send sends twice
        case(
            "router/MC_router_at_most_once",
            Some("AtMostOnceSend"),
            || {
                run(Router {
                    at_most_once: true,
                    ..ALL
                })
            },
        ),
    ]
}

#[cfg(test)]
mod tests {
    /// Why: `leader0-models pr` runs the configs and `cargo test` does not: these take
    /// seconds, so a mutant of the model that changes what a config finds, or the states it
    /// reaches, fails a test.
    #[test]
    fn the_router_cases_find_what_they_expect() {
        for c in super::cases().into_iter().filter(|c| !c.nightly) {
            let r = (c.run)();
            assert_eq!(r.violated, c.expect, "{}", c.name);
            if c.name == "router/MC_router" {
                assert_eq!(r.distinct, 4341382, "{}: the states it reaches", c.name);
            }
        }
    }
}
