//! An append that waits in the leader's queue past the time its client is told that nobody knows
//! what became of it (`Core::expire`, after `waits_ms`: the client's own timeout). Told so, the client
//! sends it again; the copy that waited is then logged after its answer, beside the new one, and under
//! load the log fills with batches whose clients were told nothing of them (a 4 MiB round an fsync,
//! and what waits for it, past the client's second, is sent again: what was offered once is logged
//! twice and more). The code is crates/cell's `Core::enqueue` (each group's time, `sooner`),
//! `Core::round` (a late group's ops left out, `without`, before it is proposed) and `Node::expired`.
//!
//! A leader and a follower, whose clocks the leader knows to within a tick (`Core::ahead`). A client
//! asks either; the follower sends what it is asked to the leader (`Peer::Ops`, its time by the
//! leader's clock). A round takes what is queued at the leader, any part of it from the front (a
//! round takes so much: `a_round`), and proposes it; what is proposed is applied, in order, and a
//! copy applied acknowledges its client if it still waits (a second copy of a batch applied is a
//! duplicate, `Table`). A client that waited `WAIT` ticks is told that nothing is known, and may send
//! its batch again.
//!
//! `NotAfterUnknown`: nothing is proposed after its client was told that nothing is known of it.
//! `NoLostAck`: what was acknowledged is in the log. `OnceUnlessResent`: a batch sent once is in the
//! log once at most. `KeptOnceProposed`: what was proposed stays in the log (nothing is taken out of a
//! round once it took it: the round decides, `Core::round`, and nothing else takes from the queue).
//!   - `late_appends`: an append's group goes by its time too, as a delete's and a command's do
//!     (`sooner` in `Core::enqueue`; off: only theirs, and an append's waits for ever).
//!   - `margin`: its time is the client's less an eighth, for clocks that do not run alike (off: the
//!     client's own, and a leader whose clock is behind the follower's proposes it after the answer).
//!   - `at_leader`: the round leaves out what is late by the leader's clock (`without` in
//!     `Core::round`), the queue there holds it; (off: the node the client asked takes it out of its own
//!     queue as it answers, `Core::expire`, and one it sent the leader is out of its reach).

use crate::checker::{Case, CheckResult, Model, check_safety};

/// Batches, and copies of each (the first and those sent again).
const BATCHES: usize = 2;
const COPIES: usize = 2;
/// The client's wait, in ticks, and the last tick there is.
const WAIT: u8 = 3;
const TICKS: u8 = 7;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default)]
enum Copy {
    #[default]
    Unsent,
    /// Its client waits: asked node 0 (the leader) or 1, at that tick.
    Waits {
        at: u8,
        by_follower: bool,
    },
    Acked,
    /// Its client was told that nothing is known, at that tick.
    Unknown(u8),
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default)]
struct Op {
    batch: u8,
    copy: u8,
    /// The leader's time for it (`by`): late from then on, by its clock.
    by: u8,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default)]
struct State {
    t: u8,
    /// How far off the leader is, by a tick at most, in reading a time of the follower's by its own
    /// clock (`Core::ahead`): -1, 0 or 1.
    skew: i8,
    copies: [[Copy; COPIES]; BATCHES],
    /// The follower's queue, the leader's, and the log (with how much of it is applied).
    sent: [Option<Op>; 2],
    queue: [Option<Op>; 4],
    log: [Option<Op>; 4],
    applied: u8,
    /// A copy proposed after its client was told nothing is known of it.
    late: bool,
}

struct Late {
    late_appends: bool,
    margin: bool,
    at_leader: bool,
}

const LATE: Late = Late {
    late_appends: true,
    margin: true,
    at_leader: true,
};

fn push<const N: usize>(v: &mut [Option<Op>; N], o: Op) -> bool {
    match v.iter_mut().find(|x| x.is_none()) {
        Some(x) => {
            *x = Some(o);
            true
        }
        None => false,
    }
}

fn shift<const N: usize>(v: &mut [Option<Op>; N]) {
    let mut w = [None; N];
    for (i, o) in v.iter().flatten().enumerate() {
        w[i] = Some(*o);
    }
    *v = w;
}

impl Late {
    /// The op's time by the clock of the node that queued it (`sooner`, in `Core::enqueue`).
    fn by(&self, at: u8) -> u8 {
        match (self.late_appends, self.margin) {
            (false, _) => u8::MAX,
            (true, true) => at + WAIT - 1,
            (true, false) => at + WAIT,
        }
    }
}

impl Model for Late {
    type State = State;

    fn init(&self) -> Vec<State> {
        (-1..=1)
            .map(|skew| State {
                skew,
                ..State::default()
            })
            .collect()
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        // Tick
        if s.t < TICKS {
            out.push(State { t: s.t + 1, ..*s });
        }
        for b in 0..BATCHES {
            for c in 0..COPIES {
                let copy = s.copies[b][c];
                // Send: the first copy, or the next once the one before was told that nothing is known
                let may = match c {
                    0 => copy == Copy::Unsent,
                    _ => copy == Copy::Unsent && matches!(s.copies[b][c - 1], Copy::Unknown(_)),
                };
                if may {
                    for by_follower in [false, true] {
                        let mut ns = *s;
                        ns.copies[b][c] = Copy::Waits {
                            at: s.t,
                            by_follower,
                        };
                        // (by the clock of the node asked: the follower's is read by the leader's once
                        // it comes, `Peer::Ops`)
                        let o = Op {
                            batch: b as u8,
                            copy: c as u8,
                            by: self.by(s.t),
                        };
                        let room = match by_follower {
                            true => push(&mut ns.sent, o),
                            false => push(&mut ns.queue, o),
                        };
                        if room {
                            out.push(ns);
                        }
                    }
                }
                // Expire: its client waited its time (`Core::expire`, `Node::expired`)
                if let Copy::Waits { at, by_follower } = copy
                    && s.t >= at + WAIT
                {
                    let mut ns = *s;
                    ns.copies[b][c] = Copy::Unknown(s.t);
                    if !self.at_leader {
                        // (the node asked takes it out of its own queue)
                        let mine = |o: &Option<Op>| {
                            o.is_some_and(|o| o.batch == b as u8 && o.copy == c as u8)
                        };
                        match by_follower {
                            true => ns
                                .sent
                                .iter_mut()
                                .filter(|o| mine(o))
                                .for_each(|o| *o = None),
                            false => ns
                                .queue
                                .iter_mut()
                                .filter(|o| mine(o))
                                .for_each(|o| *o = None),
                        }
                        shift(&mut ns.sent);
                        shift(&mut ns.queue);
                    }
                    out.push(ns);
                }
            }
        }
        // Forward: the follower's first op goes to the leader, its time by the leader's clock
        if let Some(o) = s.sent[0] {
            let mut ns = *s;
            ns.sent[0] = None;
            shift(&mut ns.sent);
            let by = (o.by as i16 + s.skew as i16).clamp(0, u8::MAX as i16) as u8;
            let by = if o.by == u8::MAX { o.by } else { by };
            if push(&mut ns.queue, Op { by, ..o }) {
                out.push(ns);
            }
        }
        // Round(k): the first k queued (`Core::round`): a late one is left out, the others proposed
        let n = s.queue.iter().flatten().count();
        for k in 1..=n {
            let mut ns = *s;
            for o in s.queue[..k].iter().flatten() {
                if self.at_leader && s.t >= o.by {
                    continue; // (`without`)
                }
                if matches!(
                    s.copies[o.batch as usize][o.copy as usize],
                    Copy::Unknown(_)
                ) {
                    ns.late = true;
                }
                if !push(&mut ns.log, *o) {
                    return;
                }
            }
            ns.queue[..k].iter_mut().for_each(|o| *o = None);
            shift(&mut ns.queue);
            out.push(ns);
        }
        // Apply: the next entry; its copy's client, if it waits, is acknowledged (a batch's second
        // copy is a duplicate, and acknowledges too)
        if let Some(o) = s.log.get(s.applied as usize).copied().flatten() {
            let mut ns = *s;
            ns.applied += 1;
            let copy = &mut ns.copies[o.batch as usize][o.copy as usize];
            if matches!(copy, Copy::Waits { .. }) {
                *copy = Copy::Acked;
            }
            out.push(ns);
        }
    }

    fn check_inv(&self, s: &State, _: bool) -> Result<(), &'static str> {
        if s.late {
            return Err("NotAfterUnknown");
        }
        for b in 0..BATCHES {
            let logged = |c: usize| {
                s.log
                    .iter()
                    .flatten()
                    .filter(|o| o.batch == b as u8 && o.copy == c as u8)
                    .count()
            };
            for c in 0..COPIES {
                if s.copies[b][c] == Copy::Acked && logged(c) == 0 {
                    return Err("NoLostAck");
                }
            }
            let resent = s.copies[b][1] != Copy::Unsent;
            let all: usize = (0..COPIES).map(logged).sum();
            if !resent && all > 1 {
                return Err("OnceUnlessResent");
            }
        }
        Ok(())
    }

    fn check_step(&self, prev: &State, next: &State) -> Result<(), &'static str> {
        // (what was proposed stays, in its place)
        let kept = prev
            .log
            .iter()
            .zip(next.log.iter())
            .all(|(p, n)| p.is_none() || p == n);
        match kept {
            true => Ok(()),
            false => Err("KeptOnceProposed"),
        }
    }
}

macro_rules! cases {
    ($($name:literal, $expect:expr, $nightly:literal, $model:expr;)*) => {
        vec![$(Case {
            name: concat!("cell_late/", $name),
            spec: "CellLate",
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
        "MC_late", None, false, LATE;
        "MC_late_appends_wait", Some("NotAfterUnknown"), false, Late { late_appends: false, ..LATE };
        "MC_late_no_margin", Some("NotAfterUnknown"), false, Late { margin: false, ..LATE };
        "MC_late_asked_node", Some("NotAfterUnknown"), false, Late { at_leader: false, ..LATE };
    }
}
