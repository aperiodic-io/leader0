//! The batches queued for peers (`LocalNode::serve`, `crates/node/src/node/rpc.rs`). Each
//! connection has a bound on what is queued for it (`CONN_OUT_BYTES`), so what a node holds for
//! its peers grew with their number. A peer's request for batches also takes its answer's bytes
//! of one budget for all of them (`PeerAnswers`, `crates/node/src/node/peer_answers.rs`), given
//! back once the answer is written.
//!
//! One peer may take nothing for as long as it likes (frozen, or cut off), and what was queued
//! for it stays held. The others must be served beside it, and must get their acks, which take
//! their connection's room and none of the budget. A peer may hold several connections: one it
//! redialled stands beside the one before until that is found dead.
//!
//! A request takes, in this order and waiting for each: its peer's share (as much as a
//! connection may queue), the budget, its connection's room. So it waits for the budget holding
//! none of its connection's room, and for its connection's room holding no more of the budget than
//! its peer's share. None takes a room to try another and gives it back: requests that did so, more
//! of them than fit, could hand the rooms to each other for ever.
//!
//! Invariants:
//! - `Bound`: what is queued for all peers is within the budget.
//! - `OneTakesAll`: a peer holds no more of the budget than its share, so one that takes nothing
//!   leaves the rest to the others.
//! - `AcksWaitForOwn`: a connection's room is held by answers queued on it alone, so an ack waits
//!   for nothing but its own peer to read.
//! - `Stuck`: while each peer reads what it is sent, a request that waits is answered: some step
//!   is left, and each takes its request nearer to its answer.
//!
//! Its rules, a switch each:
//! - `all`: the budget is taken. Off, as before it: `Bound`.
//! - `share`: a peer's share is taken first. Off: a frozen peer's requests hold the budget while
//!   they wait for its connection (`OneTakesAll`).
//! - `by_peer`: the share is the peer's, not its connection's. Off: `OneTakesAll`, by a peer that
//!   redials.
//! - `room_last`: a connection's room is taken after the budget. Off: a healthy peer's requests
//!   hold its connection while frozen peers hold the budget (`AcksWaitForOwn`).
//! - `back`: what an answer holds of its peer's share and of the budget is given back once it is
//!   written (`Roomy`, dropped with the answer's last copy). Off: `Stuck`, once written answers
//!   hold the budget.
//!
//! Abstracted: an answer is one unit, and its bytes are what it asked for (the code gives the
//! rest back once it is built).

use crate::checker::{Case, CheckResult, Model, check_safety};

const PEERS: usize = 3;
const LINKS: usize = 2;
/// Requests a connection may have in flight, what its room, a peer's share and the budget hold.
const REQUESTS: u8 = 2;
const ROOM: u8 = 1;
const SHARE: u8 = 1;
const BUDGET: u8 = 2;

/// A connection's requests, by how many rooms each has taken: those of three are answers queued.
/// The last are answers written that gave nothing back (rule `back` off).
type Link = [u8; 5];
type Peer = [Link; LINKS];

struct PeerAnswers {
    all: bool,
    share: bool,
    by_peer: bool,
    room_last: bool,
    back: bool,
}

/// A connection's requests that have taken `n` rooms or more.
fn past(l: &Link, n: usize) -> u8 {
    l[n..4].iter().sum()
}

impl PeerAnswers {
    /// After how many steps a request has its connection's room, and the budget.
    fn order(&self) -> (usize, usize) {
        if self.room_last { (3, 2) } else { (2, 3) }
    }

    /// What a peer holds of the budget (off, what it would: it is queued all the same).
    fn of_all(&self, p: &Peer) -> u8 {
        p.iter().map(|l| past(l, self.order().1) + l[4]).sum()
    }

    /// Whether the request of peer `p`, link `l`, that has taken `n` rooms can take the next.
    fn takes(&self, s: &[Peer; PEERS], p: usize, l: usize, n: usize) -> bool {
        let (room, all) = self.order();
        if n + 1 == room {
            return past(&s[p][l], room) < ROOM;
        }
        if n + 1 == all {
            return !self.all || s.iter().map(|p| self.of_all(p)).sum::<u8>() < BUDGET;
        }
        let held = match self.by_peer {
            true => s[p].iter().map(|l| past(l, 1) + l[4]).sum(),
            false => past(&s[p][l], 1) + s[p][l][4],
        };
        !self.share || held < SHARE
    }
}

impl Model for PeerAnswers {
    type State = [Peer; PEERS];

    fn init(&self) -> Vec<Self::State> {
        vec![[[[0; 5]; LINKS]; PEERS]]
    }

    fn next(&self, s: &Self::State, out: &mut Vec<Self::State>) {
        for p in 0..PEERS {
            for l in 0..LINKS {
                let mut step = |from: Option<usize>, to: Option<usize>| {
                    let mut ns = *s;
                    if let Some(f) = from {
                        ns[p][l][f] -= 1;
                    }
                    if let Some(t) = to {
                        ns[p][l][t] += 1;
                    }
                    out.push(ns);
                };
                // Ask
                if past(&s[p][l], 0) < REQUESTS {
                    step(None, Some(0));
                }
                // Take(n)
                for n in 0..3 {
                    if s[p][l][n] > 0 && self.takes(s, p, l, n) {
                        step(Some(n), Some(n + 1));
                    }
                }
                // Written: at any time or never, which is the peer's to say
                if s[p][l][3] > 0 {
                    step(Some(3), (!self.back).then_some(4));
                }
            }
        }
    }

    /// (the peers are alike, and a peer's connections)
    fn canonicalize(&self, mut s: Self::State) -> Self::State {
        s.iter_mut().for_each(|p| p.sort_unstable());
        s.sort_unstable();
        s
    }

    fn check_inv(&self, s: &Self::State, _has_next: bool) -> Result<(), &'static str> {
        if s.iter().map(|p| self.of_all(p)).sum::<u8>() > BUDGET {
            return Err("Bound");
        }
        if s.iter().any(|p| self.of_all(p) > SHARE) {
            return Err("OneTakesAll");
        }
        let (room, _) = self.order();
        if s.iter().flatten().any(|l| past(l, room) > l[3]) {
            return Err("AcksWaitForOwn");
        }
        // (Take and Written move a request on and never back, so while one is enabled in every
        // state with a request, they end with all of them answered)
        let on = |p: usize, l: usize| {
            let l_of = &s[p][l];
            l_of[3] > 0 || (0..3).any(|n| l_of[n] > 0 && self.takes(s, p, l, n))
        };
        let waits = s.iter().flatten().any(|l| past(l, 0) > 0);
        if waits && !(0..PEERS).any(|p| (0..LINKS).any(|l| on(p, l))) {
            return Err("Stuck");
        }
        Ok(())
    }
}

/// `rules`: `all`, `share`, `by_peer`, `room_last`, `back`.
fn run(rules: [bool; 5]) -> CheckResult {
    let [all, share, by_peer, room_last, back] = rules;
    check_safety(&PeerAnswers {
        all,
        share,
        by_peer,
        room_last,
        back,
    })
}

pub fn cases() -> Vec<Case> {
    let case = |name, expect, run| Case {
        name,
        spec: "PeerAnswers",
        source_file: file!(),
        expect,
        nightly: false,
        run,
    };
    vec![
        case("peer_answers/MC_peer_answers", None, || run([true; 5])),
        case("peer_answers/MC_peer_answers_each", Some("Bound"), || {
            run([false, true, true, true, true])
        }),
        case(
            "peer_answers/MC_peer_answers_no_share",
            Some("OneTakesAll"),
            || run([true, false, true, true, true]),
        ),
        case(
            "peer_answers/MC_peer_answers_redialled",
            Some("OneTakesAll"),
            || run([true, true, false, true, true]),
        ),
        case(
            "peer_answers/MC_peer_answers_room_first",
            Some("AcksWaitForOwn"),
            || run([true, true, true, false, true]),
        ),
        case("peer_answers/MC_peer_answers_kept", Some("Stuck"), || {
            run([true, true, true, true, false])
        }),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The design holds and each rule is needed, each over as many states as its steps make: a
    /// step or an invariant that changes changes a count.
    #[test]
    fn every_case_ends_as_it_should_over_so_many_states() {
        let of = |c: &Case| {
            let r = (c.run)();
            assert_eq!(r.violated, c.expect, "{}", c.name);
            r.distinct
        };
        let distinct: Vec<usize> = cases().iter().filter(|c| !c.nightly).map(of).collect();
        assert_eq!(distinct, [2_236, 853, 311, 270, 32, 242]);
    }

    /// Steps no case's outcome or count shows: a connection's room holds `ROOM` answers, and an
    /// answer queued may be written.
    #[test]
    fn the_steps_the_cases_do_not_count() {
        let m = PeerAnswers {
            all: true,
            share: false,
            by_peer: true,
            room_last: true,
            back: true,
        };
        let empty = [[[0; 5]; LINKS]; PEERS];
        let mut s = empty;
        s[0][0] = [0, 0, 1, 1, 0];
        assert!(
            !m.takes(&s, 0, 0, 2),
            "a second answer on a full connection"
        );
        s[0][0] = [0, 0, 0, 1, 0];
        let mut out = vec![];
        m.next(&s, &mut out);
        assert!(out.contains(&empty), "never written");
    }
}
