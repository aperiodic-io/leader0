//! A repair pass that follows several peers at once (`Node::follow_peers`, `repair_peer`,
//! `fetch_missing`, `crates/cluster/src/node.rs` and `node/follow.rs`). Each follow reads a page of its peer's log,
//! fetches of each writer log named in it what this node lacks, and then moves its position in
//! that peer's log past the page. A cluster's peers hold the same logs, so two follows meet at
//! one: a log is fetched by one follow at a time, and the other goes on with its page's other
//! logs and comes back to it (`NodeOf::claim`). One request names several logs
//! (`Control::FetchLogs`), and its answer is cut where it is full: it says nothing of the logs
//! past its last batch.
//!
//! Invariants:
//! - `Skipped`: this node's position in a peer's log is past a batch it lacks. No later pass
//!   reads that record again.
//! - `Settled`: a pass ended with no error, and the node lacks a batch a peer held as it began.
//!   A node that settles on such a pass gives its word, and streams, on the strength of it.
//! - `Leaked`: a log is held for a follow that does not fetch it, so no other ever does.
//! - `HeldUp`: a follow whose peer answers can do nothing till another's does.
//!
//! Its rules, a switch each:
//! - `wait`: a follow that meets a log another is fetching waits for it, and then fetches what is
//!   still missing. Off (it takes the log for done): the other's peer fails, and the batch is
//!   `Skipped`.
//! - `after`: the position moves once the page is stored. Off (as the page is read): `Skipped`.
//! - `every`: the pass ends when every follow has. Off (when one has): `Settled`.
//! - `release`: a follow that fails lets go of the log it was fetching. Off: `Leaked`.
//! - `patience`: a follow waits for another only so long, and then fetches the log too. Off: a
//!   peer that hangs in a fetch holds up every follow that has the log: `HeldUp`.
//! - `reached`: only the logs an answer got past are done, and the others are asked for again.
//!   Off (all it asked for are): `Skipped`.
//!
//! A fetch the peer answers with an error does not end the code's follow: it goes on with the
//! other logs and the later pages, moves no position, and its pass ends with the error. Here a
//! failed fetch ends the follow, which holds less with the same position (RepairSkip has the
//! step, rule `keeps_place`).
//!
//! Abstracted: which list a node goes by (Placement, crates/models/src/mesh_b.rs), a peer's
//! restart (RepairSkip), how long a wait is, and this node's own crash, which ends every follow and leaves each
//! position where the last page stored left it.

use crate::checker::{Case, CheckResult, Model, check_safety};

const PEERS: usize = 2;
/// Two writer logs of two batches each: batch `b` is of log `b / 2`, a bit each.
const LOGS: usize = 2;
const BATCHES: usize = 4;
const FAILS: u8 = 2;

const fn of(log: usize) -> u8 {
    0b11 << (2 * log)
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Follow {
    /// Not begun in this pass.
    Todo,
    /// Its page: the peer's batches in it, and its logs not done yet (a bit each).
    Page(u8, u8),
    /// Fetching some logs of the page in one request (a bit each).
    Fetch(u8, u8, u8),
    Done,
    Failed,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct State {
    /// What each peer's log has, and what this node has (a bit per batch).
    peer: [u8; PEERS],
    held: u8,
    /// This node's position in each peer's log: the batches passed.
    pos: [u8; PEERS],
    follow: [Follow; PEERS],
    /// Which follow each log is held for.
    fetching: [Option<u8>; LOGS],
    /// What the peers held as the pass began, passes ended, follows failed.
    start: u8,
    passes: u8,
    fails: u8,
}

struct ParallelRepair {
    wait: bool,
    after: bool,
    every: bool,
    release: bool,
    patience: bool,
    reached: bool,
    passes: u8,
}

/// `f` lets go of the logs it holds in `logs`.
fn let_go(fetching: &mut [Option<u8>; LOGS], logs: u8, f: usize) {
    for (l, by) in fetching.iter_mut().enumerate() {
        let _ = by.take_if(|by| logs & (1 << l) != 0 && *by == f as u8);
    }
}

impl ParallelRepair {
    fn over(&self, s: &State) -> bool {
        let over = |f: &Follow| matches!(f, Follow::Done | Follow::Failed);
        match self.every {
            true => s.follow.iter().all(over),
            false => s.follow.iter().any(over),
        }
    }
}

impl Model for ParallelRepair {
    type State = State;

    fn init(&self) -> Vec<State> {
        // each peer with any of the batches
        let all = 0..1u8 << BATCHES;
        all.clone()
            .flat_map(|a| all.clone().map(move |b| [a, b]))
            .map(|peer| State {
                peer,
                held: 0,
                pos: [0; PEERS],
                follow: [Follow::Todo; PEERS],
                fetching: [None; LOGS],
                start: peer[0] | peer[1],
                passes: 0,
                fails: 0,
            })
            .collect()
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        if s.passes == self.passes {
            return;
        }
        for p in 0..PEERS {
            // Append(p, b): the peer logs a batch meanwhile
            for b in (0..BATCHES).filter(|b| s.peer[p] & (1 << b) == 0) {
                let mut ns = *s;
                ns.peer[p] |= 1 << b;
                out.push(ns);
            }
            let mut ns = *s;
            match s.follow[p] {
                // Read(p): `Control::Inventory`, from the position
                Follow::Todo => {
                    let page = s.peer[p] & !s.pos[p];
                    let logs = (0..LOGS).filter(|&l| page & of(l) != 0);
                    ns.follow[p] = Follow::Page(page, logs.fold(0, |m, l| m | 1 << l));
                    if !self.after {
                        ns.pos[p] |= page;
                    }
                    out.push(ns);
                }
                // Move(p): `save_cursor`
                Follow::Page(page, 0) => {
                    ns.follow[p] = Follow::Done;
                    ns.pos[p] |= page;
                    out.push(ns);
                }
                Follow::Page(page, left) => {
                    for logs in (1..1 << LOGS).filter(|logs| logs & !left == 0) {
                        let mut ns = *s;
                        let held = |l: &usize| logs & (1 << l) != 0 && s.fetching[*l].is_some();
                        match (0..LOGS).any(|l| held(&l)) {
                            // Pass(p, logs): the other follow's to fetch
                            true if !self.wait => {
                                ns.follow[p] = Follow::Page(page, left & !logs);
                            }
                            // (it has not waited long enough)
                            true if !self.patience => continue,
                            // Claim(p, logs): `NodeOf::claim`; with `patience`, one held too long
                            _ => {
                                for l in (0..LOGS).filter(|l| logs & (1 << l) != 0) {
                                    ns.fetching[l] = Some(p as u8);
                                }
                                ns.follow[p] = Follow::Fetch(page, left, logs);
                            }
                        }
                        out.push(ns);
                    }
                }
                // Store(p, n): an answer of the first n batches asked for, in the order of the
                // logs, stored in one group commit
                Follow::Fetch(page, left, logs) => {
                    let asked = |b: &usize| page & (1 << b) != 0 && logs & (1 << (b / 2)) != 0;
                    let asked: Vec<usize> = (0..BATCHES).filter(asked).collect();
                    for n in 1..=asked.len() {
                        let mut ns = *s;
                        ns.held |= asked[..n].iter().fold(0, |m, b| m | 1 << b);
                        let_go(&mut ns.fetching, logs, p);
                        let more = asked[n..].iter().fold(0, |m, b| m | 1 << (b / 2));
                        let done = if self.reached { logs & !more } else { logs };
                        ns.follow[p] = Follow::Page(page, left & !done);
                        out.push(ns);
                    }
                }
                Follow::Done | Follow::Failed => {}
            }
            // Fail(p): the peer does not answer in time, or the store refuses
            let on = !matches!(s.follow[p], Follow::Done | Follow::Failed);
            if on && s.fails < FAILS {
                let mut ns = *s;
                ns.follow[p] = Follow::Failed;
                ns.fails += 1;
                if let (Follow::Fetch(_, _, logs), true) = (s.follow[p], self.release) {
                    let_go(&mut ns.fetching, logs, p);
                }
                out.push(ns);
            }
        }
        // End: the pass is over, and the next begins
        if self.over(s) {
            out.push(State {
                follow: [Follow::Todo; PEERS],
                fetching: [None; LOGS],
                start: s.peer[0] | s.peer[1],
                passes: s.passes + 1,
                ..*s
            });
        }
    }

    fn check_inv(&self, s: &State, _has_next: bool) -> Result<(), &'static str> {
        // (while its own follow fetches what the position passed, it is lost only if it fails:
        // the follow over is when the position's word is taken)
        for p in 0..PEERS {
            let over = matches!(s.follow[p], Follow::Done | Follow::Failed);
            if over && s.pos[p] & !s.held != 0 {
                return Err("Skipped");
            }
        }
        for f in &s.follow {
            let free = |l: usize| s.fetching[l].is_none() || self.patience || !self.wait;
            if let Follow::Page(_, left) = *f
                && left != 0
                && !(0..LOGS).any(|l| left & (1 << l) != 0 && free(l))
            {
                return Err("HeldUp");
            }
        }
        for (l, by) in s.fetching.iter().enumerate() {
            let by_it =
                |p: u8| matches!(s.follow[p as usize], Follow::Fetch(_, _, f) if f & (1 << l) != 0);
            if by.is_some_and(|p| !by_it(p)) {
                return Err("Leaked");
            }
        }
        Ok(())
    }

    fn check_step(&self, s: &State, next: &State) -> Result<(), &'static str> {
        let ended = next.passes > s.passes && !s.follow.contains(&Follow::Failed);
        match ended && s.start & !s.held != 0 {
            true => Err("Settled"),
            false => Ok(()),
        }
    }
}

/// `rules`: `wait`, `after`, `every`, `release`, `patience`, `reached`.
fn run(rules: [bool; 6], passes: u8) -> CheckResult {
    let [wait, after, every, release, patience, reached] = rules;
    check_safety(&ParallelRepair {
        wait,
        after,
        every,
        release,
        patience,
        reached,
        passes,
    })
}

pub fn cases() -> Vec<Case> {
    let case = |name, expect, run| Case {
        name,
        spec: "ParallelRepair",
        source_file: file!(),
        expect,
        nightly: false,
        run,
    };
    vec![
        case("parallel_repair/MC_parallel_repair", None, || {
            run([true; 6], 1)
        }),
        Case {
            nightly: true,
            ..case(
                "parallel_repair/MC_parallel_repair_two_passes",
                None,
                || run([true; 6], 2),
            )
        },
        case(
            "parallel_repair/MC_parallel_repair_pass_over",
            Some("Skipped"),
            || run([false, true, true, true, true, true], 1),
        ),
        case(
            "parallel_repair/MC_parallel_repair_position_first",
            Some("Skipped"),
            || run([true, false, true, true, true, true], 1),
        ),
        case(
            "parallel_repair/MC_parallel_repair_first_ends_it",
            Some("Settled"),
            || run([true, true, false, true, true, true], 1),
        ),
        case(
            "parallel_repair/MC_parallel_repair_held_for_good",
            Some("Leaked"),
            || run([true, true, true, false, true, true], 1),
        ),
        case(
            "parallel_repair/MC_parallel_repair_waits_for_good",
            Some("HeldUp"),
            || run([true, true, true, true, false, true], 1),
        ),
        case(
            "parallel_repair/MC_parallel_repair_cut_answer",
            Some("Skipped"),
            || run([true, true, true, true, true, false], 1),
        ),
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
        assert_eq!(
            distinct,
            [4_628_317, 212_177, 8_623, 8_324, 28_056, 32_170, 79_962]
        );
    }

    /// Steps no case's outcome or count shows: what a second pass is held to, how many follows
    /// may fail, and that with `patience` off no follow takes a held log.
    #[test]
    fn the_steps_the_cases_do_not_count() {
        let model = |patience| ParallelRepair {
            wait: true,
            after: true,
            every: true,
            release: true,
            patience,
            reached: true,
            passes: 2,
        };
        let steps = |patience, s: State| {
            let mut out = vec![];
            model(patience).next(&s, &mut out);
            out
        };
        let init = State {
            peer: [0b0011, 0b0110],
            held: 0,
            pos: [0; PEERS],
            follow: [Follow::Done; PEERS],
            fetching: [None; LOGS],
            start: 0,
            passes: 0,
            fails: 0,
        };
        // the next pass is held to what either peer has as it begins
        let ended = steps(true, init).into_iter().find(|n| n.passes == 1);
        assert_eq!(ended.map(|n| n.start), Some(0b0111));
        // no follow fails past `FAILS`
        let spent = State {
            follow: [Follow::Todo; PEERS],
            fails: FAILS,
            ..init
        };
        let failed = |n: &State| n.follow.contains(&Follow::Failed);
        assert!(!steps(true, spent).iter().any(failed));
        // follow 1 meets log 0, held by follow 0: only with `patience` does it fetch it too
        let met = State {
            follow: [Follow::Fetch(1, 1, 1), Follow::Page(0b0001, 1)],
            fetching: [Some(0), None],
            ..init
        };
        let takes = |n: &State| matches!(n.follow[1], Follow::Fetch(..));
        assert!(steps(true, met).iter().any(takes));
        assert!(!steps(false, met).iter().any(takes));
        // a follow lets go of the logs it fetched that are still its own, and of no other
        let mut held = [Some(0), Some(1)];
        let_go(&mut held, 0b0011, 0);
        assert_eq!(held, [None, Some(1)]);
        let_go(&mut held, 0b0001, 1);
        assert_eq!(held, [None, Some(1)]);
    }
}
