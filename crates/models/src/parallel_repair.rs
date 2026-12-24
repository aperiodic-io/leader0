//! A repair pass that follows several peers at once (`Node::follow_peers`, `repair_peer`,
//! `fetch_missing`, `crates/cluster/src/node.rs` and `node/follow.rs`). Each follow reads a page of its peer's log,
//! fetches of each writer log named in it what this node lacks, and then moves its position in
//! that peer's log past the page. It asks for several logs of the page that no other follow is
//! fetching at once (`fetch_logs`), and the answer may hold less than was asked for: it is cut at its bytes, and
//! leaves out a log that does not read. A cluster's peers hold the same logs, so two follows meet at
//! one: a log is fetched by one follow at a time, and the other goes on with its page's other
//! logs and comes back to it (`NodeOf::fetching`).
//!
//! Invariants:
//! - `Skipped`: this node's position in a peer's log is past a batch it lacks. No later pass
//!   reads that record again.
//! - `Settled`: a pass ended with no error, and the node lacks a batch a peer held as it began.
//!   A node that settles on such a pass gives its word, and streams, on the strength of it.
//! - `Leaked`: a log is held for a follow that has ended, so no follow ever fetches it.
//! - `HeldUp`: a follow whose peer answers can do nothing till another's does.
//!
//! Its rules, a switch each:
//! - `wait`: a follow that meets a log another is fetching waits for it, and then fetches what is
//!   still missing. Off (it takes the log for done): the other's peer fails, and the batch is
//!   `Skipped`.
//! - `after`: the position moves once the page is stored. Off (as the page is read): `Skipped`.
//! - `every`: the pass ends when every follow has. Off (when one has): `Settled`.
//! - `release`: a follow that fails lets go of the log it was fetching. Off: `Leaked`.
//! - `rest`: a log the answer held less of than was asked is asked for again. Off (each log asked
//!   for is done with): `Skipped`.
//! - `patience`: a follow waits for another only so long, and then fetches the log too. Off: a
//!   peer that hangs in a fetch holds up every follow that has the log: `HeldUp`.
//!
//! A fetch the peer answers with an error does not end the code's follow: it goes on with the
//! other logs and the later pages, moves no position, and its pass ends with the error. Here a
//! failed fetch ends the follow, which holds less with the same position (RepairSkip has the
//! step, rule `keeps_place`).
//!
//! Abstracted: which list a node goes by (Placement, crates/models/src/mesh_b.rs), a peer's
//! restart (RepairSkip), how long a wait is, and this node's own crash, which ends every follow and leaves each
//! position where the last page stored left it. An answer may hold nothing for as long as it is asked:
//! the code asks for each log alone after one that brought nothing new.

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
    /// Fetching logs of the page, a bit each, in one ask.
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
    rest: bool,
    passes: u8,
}

/// The logs of `set`, a bit each.
fn each(set: u8) -> impl Iterator<Item = usize> {
    (0..LOGS).filter(move |l| set & (1 << l) != 0)
}

/// The batches of the logs of `set`.
fn batches(set: u8) -> u8 {
    each(set).fold(0, |m, l| m | of(l))
}

/// `s` with no log held for follow `p`.
fn let_go(s: &mut State, p: usize) {
    for by in &mut s.fetching {
        let _ = by.take_if(|by| *by == p as u8);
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
                    let all = |set: u8, free| each(set).all(|l| s.fetching[l].is_none() == free);
                    for set in (1..1u8 << LOGS).filter(|x| x & !left == 0) {
                        let mut ns = *s;
                        // Take(p, set): of the logs free, those it finds so (another may take one
                        // between two looks)
                        if all(set, true) {
                            each(set).for_each(|l| ns.fetching[l] = Some(p as u8));
                            ns.follow[p] = Follow::Fetch(page, left, set);
                        // Pass(p, set): the other follow's to fetch
                        } else if all(set, false) && !self.wait {
                            ns.follow[p] = Follow::Page(page, left & !set);
                        // Over(p, set): it waited long enough
                        } else if all(set, false) && self.patience {
                            ns.follow[p] = Follow::Fetch(page, left, set);
                        } else {
                            continue;
                        }
                        out.push(ns);
                    }
                }
                // Store(p, got): of the page's batches of the logs asked for, those the answer
                // holds (any part of what was asked), durable; and it lets go of the logs
                Follow::Fetch(page, left, set) => {
                    let asked = page & batches(set);
                    for got in (0..=asked).filter(|got| got & !asked == 0) {
                        let whole = |&l: &usize| asked & of(l) & !got == 0;
                        let done = match self.rest {
                            true => each(set).filter(whole).fold(0, |m, l| m | 1 << l),
                            false => set,
                        };
                        let mut ns = *s;
                        ns.held |= got;
                        let_go(&mut ns, p);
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
                if self.release {
                    let_go(&mut ns, p);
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
            let by_it = |p: u8| matches!(s.follow[p as usize], Follow::Fetch(_, _, set) if set & (1 << l) != 0);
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

/// `rules`: `wait`, `after`, `every`, `release`, `patience`, `rest`.
fn run(rules: [bool; 6], passes: u8) -> CheckResult {
    let [wait, after, every, release, patience, rest] = rules;
    check_safety(&ParallelRepair {
        wait,
        after,
        every,
        release,
        patience,
        rest,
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
            [7_371_749, 237_642, 8_623, 8_324, 28_729, 33_046, 95_014]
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
            rest: true,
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
    }
}
