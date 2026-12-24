//! What a node with write caching (`flush_delay_ms > 0`) says of a stream once it is back from a
//! power loss, which takes what it had not fsynced, batches it had confirmed among them. A reader is
//! told it has all of a stream once all but `copies - 1` of its nodes say so (`Client::end`, which at
//! three copies asks for one more), so one node that says so and lacks an acknowledged batch is
//! enough to hide it from a reader that does not hear the others.
//!
//! The code, by action:
//!   Begin      `Node::append_waiting`: a batch sent to every node of the stream
//!   Store      `begin_local` at its origin, `Node::replicate` at a peer, which confirms it: written
//!   Flush      the deferred fsync (`Log::flush`)
//!   Ack        `Fanout::try_quorum`: written here, and confirmed by enough
//!   Power, Back  a power loss, and the start after it
//!   Tell       the first ask for a peer's log since the start, which names it (`Control::Inventory`'s
//!              `asker`)
//!   Follow     `Node::repair_peer`, a peer's log followed to its end
//!   Fetch      repair at any other time
//!
//! Rules, each with a config that fails without it:
//! - `follows`: a node back from a run with write caching does not say that it has all of a stream
//!   until it followed the log of every other node of it (`Node::unsettled`).
//! - `every`: of every other one, not of all but one: which of them holds a batch it lost it
//!   cannot tell.
//! - `by_start`: a peer's confirmation counts only while its node goes by the start of the peer that
//!   gave it (`Node::asker_of`). Otherwise a peer may confirm, lose the batch and follow the
//!   origin before the origin's own write is done, which then acknowledges with a copy too few.
//! - `tells_first`: a follow counts only once every other node heard of this node's start.
//!   Otherwise, of three copies, it may follow a peer before that one stores a batch, the origin
//!   then count what this node confirmed and lost, and lose its own copy before it is followed.

use leader0_models::checker::{Case, Model, check_safety};

const N: usize = 4;
const B: usize = 2;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct State {
    up: u8,
    /// By node: the batches it holds fsynced, and those only written.
    synced: [u8; N],
    written: [u8; N],
    /// By batch: one more than its origin while its append is in flight, the nodes it is still on
    /// the way to, and those that confirmed it.
    origin: [u8; B],
    sent: [u8; B],
    conf: [u8; B],
    begun: u8,
    acked: u8,
    /// By acknowledged batch: the nodes its ack names that hold it without a break since. None
    /// left, each of them lost it: what write caching rests on its replicas not to do (`gone`),
    /// whether or not repair or a replicate still on its way has it on another.
    kept: [u8; B],
    gone: u8,
    /// By node: the peers it is yet to follow since it started.
    behind: [u8; N],
    /// By node: the peers that have not heard of its start.
    untold: [u8; N],
    cuts: u8,
}

#[derive(Clone, Copy)]
struct Caching {
    nodes: usize,
    batches: usize,
    copies: u32,
    max_cuts: u8,
    follows: bool,
    every: bool,
    by_start: bool,
    tells_first: bool,
}

const CACHING: Caching = Caching {
    nodes: 3,
    batches: 1,
    copies: 2,
    max_cuts: 2,
    follows: true,
    every: true,
    by_start: true,
    tells_first: true,
};

impl Caching {
    fn all(&self) -> u8 {
        (1 << self.nodes) - 1
    }

    fn holds(s: &State, n: usize) -> u8 {
        s.synced[n] | s.written[n]
    }

    /// Node `n` says it has all of the stream (`Node::unsettled` is false).
    fn says(&self, s: &State, n: usize) -> bool {
        let left = s.behind[n].count_ones();
        s.up >> n & 1 != 0 && (!self.follows || left == 0 || (!self.every && left == 1))
    }
}

impl Model for Caching {
    type State = State;

    fn init(&self) -> Vec<State> {
        vec![State {
            up: self.all(),
            synced: [0; N],
            written: [0; N],
            origin: [0; B],
            sent: [0; B],
            conf: [0; B],
            begun: 0,
            acked: 0,
            kept: [0; B],
            gone: 0,
            behind: [0; N],
            untold: [0; N],
            cuts: 0,
        }]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        for n in 0..self.nodes {
            let me = 1u8 << n;
            if s.up & me == 0 {
                // Back
                let mut t = *s;
                t.up |= me;
                t.behind[n] = self.all() & !me;
                t.untold[n] = self.all() & !me;
                out.push(t);
                continue;
            }
            for b in 0..self.batches {
                let bit = 1u8 << b;
                // Begin
                if s.begun & bit == 0 {
                    let mut t = *s;
                    t.begun |= bit;
                    t.origin[b] = n as u8 + 1;
                    t.sent[b] = self.all();
                    out.push(t);
                }
                // Store (one lost is one never taken)
                if s.sent[b] & me != 0 {
                    let mut t = *s;
                    t.sent[b] &= !me;
                    t.written[n] |= bit & !s.synced[n];
                    t.conf[b] |= me;
                    out.push(t);
                }
                // Ack
                let here = s.origin[b] == n as u8 + 1 && s.conf[b] & me != 0;
                if here && s.conf[b].count_ones() >= self.copies {
                    let mut t = *s;
                    t.acked |= bit;
                    let holds = |p: &usize| Self::holds(s, *p) & bit != 0;
                    let on = (0..self.nodes).filter(holds).fold(0, |m, p| m | 1 << p);
                    t.kept[b] = s.conf[b] & on;
                    (t.origin[b], t.conf[b]) = (0, 0);
                    out.push(t);
                }
            }
            // Flush
            if s.written[n] != 0 {
                let mut t = *s;
                t.synced[n] |= s.written[n];
                t.written[n] = 0;
                out.push(t);
            }
            // Power
            if s.cuts < self.max_cuts {
                let mut t = *s;
                t.up &= !me;
                t.cuts += 1;
                t.written[n] = 0;
                for b in 0..self.batches {
                    // (its appends in flight are answered to no one)
                    if s.origin[b] == n as u8 + 1 {
                        (t.origin[b], t.conf[b]) = (0, 0);
                    }
                    if t.kept[b] == me && t.synced[n] >> b & 1 == 0 {
                        t.gone |= 1 << b;
                    }
                    if t.synced[n] >> b & 1 == 0 {
                        t.kept[b] &= !me;
                    }
                }
                out.push(t);
            }
            for p in (0..self.nodes).filter(|&p| p != n && s.up >> p & 1 != 0) {
                let lacks = Self::holds(s, p) & !Self::holds(s, n);
                // Tell: node `p` counts what node `n` confirmed before this start no more
                if s.untold[n] >> p & 1 != 0 {
                    let mut t = *s;
                    t.untold[n] &= !(1 << p);
                    for b in (0..self.batches).filter(|_| self.by_start) {
                        if s.origin[b] == p as u8 + 1 {
                            t.conf[b] &= !me;
                        }
                    }
                    out.push(t);
                }
                // Follow
                let told = match self.tells_first {
                    true => s.untold[n] == 0,
                    false => s.untold[n] >> p & 1 == 0,
                };
                if s.behind[n] >> p & 1 != 0 && told {
                    let mut t = *s;
                    t.behind[n] &= !(1 << p);
                    t.written[n] |= lacks;
                    out.push(t);
                }
                // Fetch
                for b in (0..self.batches).filter(|b| lacks >> b & 1 != 0) {
                    let mut t = *s;
                    t.written[n] |= 1 << b;
                    out.push(t);
                }
            }
        }
    }

    fn check_inv(&self, s: &State, _: bool) -> Result<(), &'static str> {
        for b in (0..self.batches).filter(|b| (s.acked & !s.gone) >> b & 1 != 0) {
            let lacks = |n: &usize| Self::holds(s, *n) >> b & 1 == 0 && self.says(s, *n);
            let say = (0..self.nodes).filter(lacks).count() as u32;
            if say > self.nodes as u32 - self.copies {
                return Err("EndCoversAcked");
            }
        }
        Ok(())
    }
}

pub fn cases() -> Vec<Case> {
    macro_rules! case {
        ($name:literal, $expect:expr, $nightly:expr, { $($f:ident: $v:expr),* }) => {
            Case {
                name: concat!("caching_restart/", $name),
                spec: "Caching",
                source_file: file!(),
                expect: $expect,
                nightly: $nightly,
                run: || check_safety(&Caching { $($f: $v,)* ..CACHING }),
            }
        };
    }
    let end = Some("EndCoversAcked");
    vec![
        case!("MC_caching_restart", None, false, {}),
        case!("MC_caching_restart_four", None, false, { nodes: 4, copies: 3 }),
        case!("Nightly_caching_restart", None, true, { batches: 2, max_cuts: 1 }),
        // (every node the ack names may lose it)
        case!("MC_caching_restart_three_cuts", None, false, { max_cuts: 3 }),
        case!("Nightly_caching_restart_all_three", None, true, { copies: 3, max_cuts: 4 }),
        case!("MC_caching_restart_unfollowed", end, false, { follows: false }),
        case!("MC_caching_restart_short", end, false, { every: false }),
        case!("MC_caching_restart_any_start", end, false, { by_start: false }),
        case!("MC_caching_restart_untold", end, false, { nodes: 4, copies: 3, tells_first: false }),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Why: the rules hold over the space spec/README states, and each turned off fails (the `pr`
    /// run checks every config; here a mutant of the model fails a test too).
    #[test]
    fn the_configs_give_their_outcomes() {
        let all = cases();
        assert_eq!((all[0].run)().distinct, 238_117);
        for c in all.iter().filter(|c| c.expect.is_some()) {
            assert_eq!((c.run)().violated, c.expect, "{}", c.name);
        }
    }

    /// Why: the configs of `pr` have one batch, and two of three nodes are as many as half and one.
    /// Small spaces with a second batch, every node a copy, and a follow before its node told the
    /// others: over as many states as they had.
    #[test]
    fn two_batches_on_two_nodes_and_a_follow_untold_reach_the_states_they_did() {
        let two = Caching {
            nodes: 2,
            batches: 2,
            ..CACHING
        };
        let untold = Caching {
            tells_first: false,
            max_cuts: 1,
            ..CACHING
        };
        for (name, m, states) in [("two batches", two, 296_269), ("untold", untold, 24_329)] {
            let r = check_safety(&m);
            assert_eq!((r.violated, r.distinct), (None, states), "{name}");
        }
    }

    /// Why (`EndCoversAcked`, `every`): more nodes than a reader can do without say that they have
    /// all of the stream, each lacking an acknowledged batch: the reader is told an end too soon.
    /// Without the rule a node says so with one peer left to follow, and no more.
    #[test]
    fn an_end_told_by_nodes_that_lack_a_batch_is_too_soon() {
        for (nodes, copies) in [(2, 2), (3, 1), (3, 2), (4, 3)] {
            let m = Caching {
                nodes,
                copies,
                batches: 2,
                ..CACHING
            };
            for lack in 0..=nodes {
                let mut s = m.init()[0];
                s.acked = 0b10;
                (lack..nodes).for_each(|n| s.synced[n] = 0b10);
                let want = match lack > nodes - copies as usize {
                    true => Err("EndCoversAcked"),
                    false => Ok(()),
                };
                assert_eq!(m.check_inv(&s, true), want, "{lack} of {nodes}, {copies}");
            }
        }
        let short = Caching {
            every: false,
            ..CACHING
        };
        for (behind, every, one_short) in
            [(0, true, true), (0b10, false, true), (0b110, false, false)]
        {
            let mut s = CACHING.init()[0];
            s.behind[0] = behind;
            assert_eq!(CACHING.says(&s, 0), every, "{behind:03b}");
            assert_eq!(short.says(&s, 0), one_short, "{behind:03b}");
        }
    }
}
