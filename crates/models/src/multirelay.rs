//! MultiRelay: a feed of a set of streams on a node that holds some of them, the others
//! carried for it by their nodes. Modelled before it is built, as AGENTS.md asks: each rule of
//! the design has a switch, and a config that turns it off must fail.
//!
//! The node is `LocalNode::many_feed`; the members it does not hold go to `Node::relay_many`
//! (crates/cluster/src/node.rs). A member's add goes to one of its stream's nodes, over a feed of
//! a set of streams this node opens there (a pipe, one per peer). What that feed sends back, its
//! answers and its pushes, is passed on to the reader as it is: each peer is a `MultiFeed` whose
//! rules hold (multifeed.rs), and a peer is modelled as one, answering each change at once.
//!
//! The rules, and what each is for:
//! - `route_kept`: a stream's changes go to the pipe its first add went to, for as long as that
//!   pipe lives. Otherwise an add after a remove can go to another of its nodes, whose pushes
//!   reach the reader ahead of what the first pipe still sends of the old membership.
//! - `removed_from_peer`: the reader is told of a remove when the peer's answer to it is passed
//!   on, not when the relay forwards it. Otherwise what the pipe sent of the stream before its
//!   answer reaches the reader after the reader was told.
//! - `end_on_peer_end`: when a pipe ends (its node gone), the relay ends the reader's feed, which
//!   asks again (as `Node::relay_feed` does for one stream). Otherwise the members on that pipe
//!   are members the reader waits on that nothing will ever send.
//!
//! Invariants, from the reader's side:
//! - `InOrder`, `NoneAfterRemove`: as MultiFeed's (and a batch the reader gets was written).
//! - `Delivered`: once all is quiet (nothing in flight, nothing more written), the reader has
//!   every batch of each member it was told it has.

use crate::checker::{Case, Model, check_safety};

const STREAMS: usize = 2;
const PEERS: usize = 2;
const WIRE: usize = 3;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Msg {
    /// A batch of stream `.0` with sequence `.1`.
    Push(u8, u8),
    /// Stream `.0` is a member from sequence `.1` on.
    Added(u8, u8),
    /// Stream `.0` is a member no more.
    Removed(u8),
    /// The feed ended.
    End,
}

type Wire = [Option<Msg>; WIRE];

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct St {
    /// Readable batches of each stream: sequences `0..end`.
    end: [u8; STREAMS],
    /// Each peer's feed: its members' next sequence to send.
    pos: [[Option<u8>; STREAMS]; PEERS],
    /// What each peer's feed has sent the relay, not yet passed on.
    pipe: [Wire; PEERS],
    /// Whether each peer is still up.
    up: [bool; PEERS],
    /// The relay's routes: each stream's pipe.
    route: [Option<u8>; STREAMS],
    /// The reader's set, by its own changes.
    asked: [bool; STREAMS],
    /// What the relay sent the reader, not yet read.
    out: Wire,
    /// The reader's view: each stream's next expected sequence while it is a member.
    expect: [Option<u8>; STREAMS],
    /// Changes made so far (bounded by `ops`); peers gone (bounded by `faults`).
    ops: u8,
    faults: u8,
    /// The reader's feed ended.
    ended: bool,
    bad: u8,
}

const BAD_ORDER: u8 = 1;
const BAD_REMOVED: u8 = 2;

struct MultiRelay {
    max_seq: u8,
    ops: u8,
    faults: u8,
    route_kept: bool,
    removed_from_peer: bool,
    end_on_peer_end: bool,
}

impl MultiRelay {
    fn base() -> Self {
        Self {
            max_seq: 1,
            ops: 3,
            faults: 1,
            route_kept: true,
            removed_from_peer: true,
            end_on_peer_end: true,
        }
    }
}

fn len(w: &Wire) -> usize {
    w.iter().take_while(|m| m.is_some()).count()
}

fn push(w: &mut Wire, m: Msg) {
    let n = len(w);
    w[n] = Some(m);
}

fn pop(w: &mut Wire) -> Msg {
    let m = w[0].expect("a message");
    w.copy_within(1.., 0);
    w[WIRE - 1] = None;
    m
}

impl Model for MultiRelay {
    type State = St;

    fn init(&self) -> Vec<St> {
        vec![St {
            end: [0; STREAMS],
            pos: [[None; STREAMS]; PEERS],
            pipe: [[None; WIRE]; PEERS],
            up: [true; PEERS],
            route: [None; STREAMS],
            asked: [false; STREAMS],
            out: [None; WIRE],
            expect: [None; STREAMS],
            ops: 0,
            faults: 0,
            ended: false,
            bad: 0,
        }]
    }

    fn next(&self, s: &St, out: &mut Vec<St>) {
        for i in 0..STREAMS {
            // Append: the stream's next batch becomes readable on its nodes
            if s.end[i] <= self.max_seq {
                let mut ns = *s;
                ns.end[i] += 1;
                out.push(ns);
            }
            if s.ended || s.ops >= self.ops {
                continue;
            }
            // The reader's add or remove, which the relay forwards on the stream's route (an
            // add with none, or without `route_kept`, to any of its nodes that is up: the first
            // a dial reaches) and the peer applies and answers on its pipe
            let peers: Vec<usize> = match s.route[i] {
                Some(k) if self.route_kept || s.asked[i] => vec![k as usize],
                _ => (0..PEERS).filter(|&k| s.up[k]).collect(),
            };
            for k in peers {
                let mut ns = *s;
                ns.ops += 1;
                ns.asked[i] = !s.asked[i];
                ns.route[i] = Some(k as u8);
                if !ns.asked[i] && !self.removed_from_peer {
                    if len(&s.out) == WIRE {
                        continue;
                    }
                    push(&mut ns.out, Msg::Removed(i as u8));
                }
                if s.up[k] {
                    if len(&s.pipe[k]) == WIRE {
                        continue;
                    }
                    let m = if ns.asked[i] {
                        ns.pos[k][i] = Some(s.end[i]);
                        Msg::Added(i as u8, s.end[i])
                    } else {
                        ns.pos[k][i] = None;
                        Msg::Removed(i as u8)
                    };
                    push(&mut ns.pipe[k], m);
                }
                out.push(ns);
            }
        }

        for k in 0..PEERS {
            // A peer's feed sends a member's next batch (MultiFeed's loop)
            if s.up[k] && len(&s.pipe[k]) < WIRE {
                for i in 0..STREAMS {
                    if let Some(p) = s.pos[k][i].filter(|&p| p < s.end[i]) {
                        let mut ns = *s;
                        ns.pos[k][i] = Some(p + 1);
                        push(&mut ns.pipe[k], Msg::Push(i as u8, p));
                        out.push(ns);
                    }
                }
            }
            // A peer goes down: its pipe ends after what it sent
            if s.up[k] && s.faults < self.faults && len(&s.pipe[k]) < WIRE {
                let mut ns = *s;
                ns.up[k] = false;
                ns.faults += 1;
                ns.pos[k] = [None; STREAMS];
                push(&mut ns.pipe[k], Msg::End);
                out.push(ns);
            }
            // The relay passes the pipe's first message on (`relay_many`'s loop)
            if s.pipe[k][0].is_some() && len(&s.out) < WIRE {
                let mut ns = *s;
                let m = pop(&mut ns.pipe[k]);
                match m {
                    _ if s.ended => {}
                    Msg::End if self.end_on_peer_end => {
                        push(&mut ns.out, Msg::End);
                        ns.ended = true;
                    }
                    Msg::End => {}
                    Msg::Removed(_) if !self.removed_from_peer => {}
                    _ => push(&mut ns.out, m),
                }
                out.push(ns);
            }
        }

        // The reader reads
        if s.out[0].is_some() {
            let mut ns = *s;
            match pop(&mut ns.out) {
                Msg::Added(i, start) => ns.expect[i as usize] = Some(start),
                Msg::Removed(i) => ns.expect[i as usize] = None,
                Msg::End => ns.expect = [None; STREAMS],
                Msg::Push(i, seq) => match s.expect[i as usize] {
                    None => ns.bad |= BAD_REMOVED,
                    Some(e) if e != seq || seq >= s.end[i as usize] => ns.bad |= BAD_ORDER,
                    Some(e) => ns.expect[i as usize] = Some(e + 1),
                },
            }
            out.push(ns);
        }
    }

    fn check_inv(&self, s: &St, _has_next: bool) -> Result<(), &'static str> {
        if s.bad & BAD_ORDER != 0 {
            return Err("InOrder");
        }
        if s.bad & BAD_REMOVED != 0 {
            return Err("NoneAfterRemove");
        }
        // quiet: nothing on a wire, nothing more written, nothing a peer has to send (a peer
        // that may still go down, and changes the reader may still make, keep it quiet)
        let quiet = s.out[0].is_none()
            && s.pipe.iter().all(|w| w[0].is_none())
            && s.end.iter().all(|&e| e > self.max_seq)
            && (0..PEERS).all(|k| (0..STREAMS).all(|i| s.pos[k][i].is_none_or(|p| p >= s.end[i])));
        if quiet {
            for i in 0..STREAMS {
                if s.expect[i].is_some_and(|e| e < s.end[i]) {
                    return Err("Delivered");
                }
            }
        }
        Ok(())
    }
}

pub fn cases() -> Vec<Case> {
    let case = |name, expect, nightly, run: fn() -> crate::checker::CheckResult| Case {
        name,
        spec: "MultiRelay",
        source_file: file!(),
        expect,
        nightly,
        run,
    };
    vec![
        case("multirelay/MC_multirelay", None, false, || {
            check_safety(&MultiRelay::base())
        }),
        case(
            "multirelay/MC_multirelay_route_per_add",
            Some("InOrder"),
            false,
            || {
                check_safety(&MultiRelay {
                    route_kept: false,
                    ..MultiRelay::base()
                })
            },
        ),
        case(
            "multirelay/MC_multirelay_removed_at_relay",
            Some("NoneAfterRemove"),
            false,
            || {
                check_safety(&MultiRelay {
                    removed_from_peer: false,
                    ..MultiRelay::base()
                })
            },
        ),
        case(
            "multirelay/MC_multirelay_peer_end_unsaid",
            Some("Delivered"),
            false,
            || {
                check_safety(&MultiRelay {
                    end_on_peer_end: false,
                    ..MultiRelay::base()
                })
            },
        ),
        case("multirelay/Nightly_multirelay", None, true, || {
            check_safety(&MultiRelay {
                max_seq: 2,
                ops: 5,
                ..MultiRelay::base()
            })
        }),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_design_holds_and_each_rule_is_needed() {
        let base = check_safety(&MultiRelay::base());
        assert_eq!(base.violated, None);
        for c in cases().into_iter().filter(|c| !c.nightly) {
            assert_eq!((c.run)().violated, c.expect, "{}", c.name);
        }
    }
}
