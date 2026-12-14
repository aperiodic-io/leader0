//! ReplicateMany (the design notes, item 4): every replicate waiting for a peer goes
//! in one frame, and the peer's answer carries one ack per batch, in order. Modelled before it
//! is built, as AGENTS.md asks: each rule of the design has a switch, and a config that turns it
//! off must fail.
//!
//! One origin and one peer. The origin's own copy is durable before it counts (the WAL's group
//! commit, `finish_local`), so a batch is acknowledged to its client once the peer's ack for it
//! is credited (2 copies). The origin's coalescer is `Node::send_frame` (crates/cluster/src/
//! node/peer.rs): what waits for the peer when a frame may go goes in one frame, with at most
//! `window` frames unanswered (`replicate_frames_in_flight`), sent by the replicate that found
//! nothing out to the peer (`replicate_to`), otherwise and then by a task (`send_waiting`). A frame unanswered within the timeout fails at the origin, though
//! the peer may still store it; the client then retries the batch, byte-identical, and a client
//! that hedges sends a copy while the first is in flight (the client's failover): two copies of a
//! batch can meet in one frame. The peer is the `Kind::ReplicateMany` arm of `serve_write`
//! (crates/node/src/node.rs), each batch through `replicate` as a `Replicate` of it would go.
//! Faults: the peer refuses one batch of a frame (a store error, a closed writer epoch), the
//! peer crashes (what it had not fsynced is gone, with every frame on the link and every answer),
//! and a frame times out at the origin.
//!
//! The rules, and what each is for:
//! - `ack_per_batch`: batch i is credited from ack i alone, and only if that ack confirms it
//!   (`Ack::confirms` in the fan-out, which each batch's own replicate future runs). Otherwise an
//!   answer whose first ack confirms credits a batch of the frame the peer refused.
//! - `answer_when_durable`: the peer answers a frame once every batch of it has its outcome
//!   (`join_all` of each batch's `replicate`, each of which returns after its group commit).
//!   Otherwise an ack goes before the fsync, and a crash loses what the origin was told is held.
//! - `dup_waits`: a copy of a batch the peer holds but has not fsynced waits for that write and
//!   is a duplicate once it is durable (`store_unexpired`, `Reserve::Duplicate`). Otherwise the
//!   retry of a timed-out frame is acked off a write a crash then loses.
//! - `reserve_in_order`: the peer reserves a frame's batches one after another, in the frame's
//!   order (each `replicate` reserves before its first await, and `join_all` polls in order), so
//!   a second copy in one frame finds the first's reservation. Otherwise both are taken as new,
//!   and the second is a conflict with the first: a byte-identical retry answered as a conflict.
//! - `hand_on_frame`: a frame is sent by the replicate that found nothing out to the peer, from
//!   its caller's future (`replicate_to`), and that caller can be dropped mid-frame (its
//!   request given up). The frame then goes on in a task (`Inline`'s drop) and its other
//!   batches are answered as if nothing happened. Otherwise the frame is dropped with its
//!   caller, and the replicates of other appends that waited in it fail with it (on a
//!   multi-thread runtime a replicate can join the frame between its sender's push and take).
//!   While a frame of appends is polled under the WAL's hold (`Wal::is_held`), the frame always
//!   goes from the task, one sender at a time, so the replicates of one client frame leave as
//!   one: a frame of whatever waits, the grouping this model already takes any of.
//!
//! Invariants:
//! - `NoLostAck`: a batch whose peer ack the origin credited is durable on the peer.
//! - `DuplicateNotConflict`: the peer never answers a conflict (every copy here is the same
//!   bytes: batch identity, AGENTS.md).
//! - `NoSpuriousFail`: a replicate fails only by a fault of its own frame (a timeout, a peer's
//!   crash or refusal) or its own caller's cancel, never by another caller's.

use crate::checker::{Case, Model, check_safety};

const BATCHES: usize = 2;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Held {
    No,
    /// Written, not yet fsynced: in the WAL's open group.
    Pending,
    Durable,
}

/// A batch's outcome at the peer, while its frame is served.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Out {
    /// Its write (or the write it is a copy of) is not yet durable; `true`: a duplicate.
    Wait(bool),
    Duplicate,
    Refused,
    Conflict,
}

/// The acks of an answer, one per batch.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum AckSt {
    Ok,
    Duplicate,
    Refused,
    Conflict,
}

impl AckSt {
    fn success(self) -> bool {
        matches!(self, AckSt::Ok | AckSt::Duplicate)
    }
}

type Frame = Vec<u8>;

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
struct St {
    /// Origin: copies waiting for the coalescer, in order.
    queue: Vec<u8>,
    /// Origin: frames sent and not answered.
    inflight: Vec<Frame>,
    /// Origin: batches whose peer ack was credited (acknowledged to the client).
    credited: [bool; BATCHES],
    /// Copies enqueued so far: each batch once, then retries and hedges.
    sends: u8,
    /// The link: frames to the peer, answers to the origin (an answer names its frame, as its
    /// req_id does).
    to_peer: Vec<Frame>,
    to_origin: Vec<(Frame, Vec<AckSt>)>,
    /// Peer: what it holds of each batch.
    held: [Held; BATCHES],
    /// Peer: frames being served, each batch's outcome so far.
    serving: Vec<(Frame, Vec<Out>)>,
    faults: u8,
    conflict: bool,
    /// A batch's replicate failed because another append's caller was dropped.
    spurious: bool,
}

struct ReplicateMany {
    window: usize,
    /// Copies beyond the first of each batch: retries and hedges.
    retries: u8,
    faults: u8,
    ack_per_batch: bool,
    answer_when_durable: bool,
    dup_waits: bool,
    reserve_in_order: bool,
    hand_on_frame: bool,
}

impl ReplicateMany {
    fn base() -> Self {
        Self {
            window: 1,
            retries: 2,
            faults: 2,
            ack_per_batch: true,
            answer_when_durable: true,
            dup_waits: true,
            reserve_in_order: true,
            hand_on_frame: true,
        }
    }

    /// The peer takes a frame (`serve_write`), `refuse` naming a batch it refuses.
    fn receive(&self, s: &St, frame: &Frame, refuse: Option<usize>) -> St {
        let mut ns = s.clone();
        let before = s.held;
        let mut outs = Vec::with_capacity(frame.len());
        for (i, &b) in frame.iter().enumerate() {
            let b = b as usize;
            let seen = if self.reserve_in_order {
                ns.held[b]
            } else {
                before[b] // every batch checked against what was held before the frame
            };
            let o = if refuse == Some(i) {
                Out::Refused
            } else if !self.reserve_in_order && frame[..i].contains(&(b as u8)) && seen == Held::No
            {
                Out::Conflict // written twice: the second overlaps the first
            } else {
                match seen {
                    Held::No => {
                        ns.held[b] = Held::Pending;
                        Out::Wait(false)
                    }
                    Held::Pending if self.dup_waits => Out::Wait(true),
                    Held::Pending | Held::Durable => Out::Duplicate,
                }
            };
            ns.conflict |= o == Out::Conflict;
            outs.push(o);
        }
        if self.answer_when_durable {
            ns.serving.push((frame.clone(), outs));
        } else {
            ns.to_origin.push((frame.clone(), acks(&outs)));
        }
        ns
    }
}

fn acks(outs: &[Out]) -> Vec<AckSt> {
    outs.iter()
        .map(|o| match o {
            Out::Wait(false) => AckSt::Ok,
            Out::Wait(true) | Out::Duplicate => AckSt::Duplicate,
            Out::Refused => AckSt::Refused,
            Out::Conflict => AckSt::Conflict,
        })
        .collect()
}

impl Model for ReplicateMany {
    type State = St;

    fn init(&self) -> Vec<St> {
        vec![St {
            queue: vec![],
            inflight: vec![],
            credited: [false; BATCHES],
            sends: 0,
            to_peer: vec![],
            to_origin: vec![],
            held: [Held::No; BATCHES],
            serving: vec![],
            faults: 0,
            conflict: false,
            spurious: false,
        }]
    }

    fn next(&self, s: &St, out: &mut Vec<St>) {
        // A copy of a batch reaches the coalescer: its first, then (bounded) a retry or a hedge
        // of one not yet acknowledged, while or after its earlier copy is out
        if (s.sends as usize) < BATCHES + self.retries as usize {
            for b in 0..BATCHES {
                let first_of = s.sends as usize >= BATCHES || b == s.sends as usize;
                if !s.credited[b] && first_of {
                    let mut ns = s.clone();
                    ns.sends += 1;
                    ns.queue.push(b as u8);
                    out.push(ns);
                }
            }
        }
        // The coalescer sends all that waits in one frame, within the window
        if !s.queue.is_empty() && s.inflight.len() < self.window {
            let mut ns = s.clone();
            let f = std::mem::take(&mut ns.queue);
            ns.inflight.push(f.clone());
            ns.to_peer.push(f);
            out.push(ns);
        }
        // A frame times out at the origin: its batches are not credited, each retried alone by
        // its client. The peer may still take it.
        if s.faults < self.faults {
            for i in 0..s.inflight.len() {
                let mut ns = s.clone();
                ns.inflight.remove(i);
                ns.faults += 1;
                out.push(ns);
            }
        }
        // The caller of batch `k` of a frame out, its sender, is dropped (its request given up).
        // Handed on, the frame goes on in a task: nothing changes but that caller's client may
        // retry, as a copy above. Dropped with it, the frame's other batches fail.
        if s.faults < self.faults {
            for (i, f) in s.inflight.iter().enumerate() {
                for k in 0..f.len() {
                    let mut ns = s.clone();
                    ns.faults += 1;
                    if !self.hand_on_frame {
                        ns.inflight.remove(i);
                        ns.spurious |= f.iter().any(|&b| b != f[k]);
                    }
                    out.push(ns);
                }
            }
        }
        // The peer takes a frame on the link, maybe refusing one batch of it. Any of them: the
        // link delivers them in order, but the peer serves each in a task of its own, and with
        // several frames out (`window`) their reservations interleave in any order
        for (k, f) in s.to_peer.iter().enumerate() {
            let mut base = s.clone();
            base.to_peer.remove(k);
            out.push(self.receive(&base, f, None));
            if s.faults < self.faults {
                for i in 0..f.len() {
                    let mut ns = self.receive(&base, f, Some(i));
                    ns.faults += 1;
                    out.push(ns);
                }
            }
        }
        // The peer's group commit: what it wrote is durable
        if s.held.contains(&Held::Pending) {
            let mut ns = s.clone();
            for h in &mut ns.held {
                if *h == Held::Pending {
                    *h = Held::Durable;
                }
            }
            out.push(ns);
        }
        // The peer answers a frame once every batch of it has its outcome
        for (i, (f, outs)) in s.serving.iter().enumerate() {
            let done =
                |o: &Out, b: u8| !matches!(o, Out::Wait(_)) || s.held[b as usize] == Held::Durable;
            if outs.iter().zip(f).all(|(o, &b)| done(o, b)) {
                let mut ns = s.clone();
                ns.serving.remove(i);
                ns.to_origin.push((f.clone(), acks(outs)));
                out.push(ns);
            }
        }
        // The peer crashes and restarts: its unsynced writes are gone, and the link with every
        // frame and answer on it; the origin's unanswered frames fail
        if s.faults < self.faults {
            let mut ns = s.clone();
            ns.faults += 1;
            for h in &mut ns.held {
                if *h == Held::Pending {
                    *h = Held::No;
                }
            }
            ns.serving.clear();
            ns.to_peer.clear();
            ns.to_origin.clear();
            ns.inflight.clear();
            out.push(ns);
        }
        // The origin reads the first answer: of a frame it no longer waits for (timed out), it
        // is dropped (`RpcClient`'s req_id)
        if let Some((f, acks)) = s.to_origin.first() {
            let mut ns = s.clone();
            ns.to_origin.remove(0);
            if let Some(i) = ns.inflight.iter().position(|x| x == f) {
                ns.inflight.remove(i);
                for (k, &b) in f.iter().enumerate() {
                    let ok = match self.ack_per_batch {
                        true => acks[k].success(),
                        false => acks[0].success(),
                    };
                    ns.credited[b as usize] |= ok;
                }
            }
            out.push(ns);
        }
    }

    fn check_inv(&self, s: &St, _has_next: bool) -> Result<(), &'static str> {
        if (0..BATCHES).any(|b| s.credited[b] && s.held[b] != Held::Durable) {
            return Err("NoLostAck");
        }
        if s.conflict {
            return Err("DuplicateNotConflict");
        }
        if s.spurious {
            return Err("NoSpuriousFail");
        }
        Ok(())
    }
}

pub fn cases() -> Vec<Case> {
    let case = |name, expect, nightly, run: fn() -> crate::checker::CheckResult| Case {
        name,
        spec: "ReplicateMany",
        source_file: file!(),
        expect,
        nightly,
        run,
    };
    vec![
        case("replicate_many/MC_replicate_many", None, false, || {
            check_safety(&ReplicateMany::base())
        }),
        case(
            "replicate_many/MC_replicate_many_first_ack_for_all",
            Some("NoLostAck"),
            false,
            || {
                check_safety(&ReplicateMany {
                    ack_per_batch: false,
                    ..ReplicateMany::base()
                })
            },
        ),
        case(
            "replicate_many/MC_replicate_many_answer_on_receipt",
            Some("NoLostAck"),
            false,
            || {
                check_safety(&ReplicateMany {
                    answer_when_durable: false,
                    ..ReplicateMany::base()
                })
            },
        ),
        case(
            "replicate_many/MC_replicate_many_dup_of_unsynced",
            Some("NoLostAck"),
            false,
            || {
                check_safety(&ReplicateMany {
                    dup_waits: false,
                    ..ReplicateMany::base()
                })
            },
        ),
        case(
            "replicate_many/MC_replicate_many_reserved_together",
            Some("DuplicateNotConflict"),
            false,
            || {
                check_safety(&ReplicateMany {
                    reserve_in_order: false,
                    ..ReplicateMany::base()
                })
            },
        ),
        case(
            "replicate_many/MC_replicate_many_dropped_caller_drops_its_frame",
            Some("NoSpuriousFail"),
            false,
            || {
                check_safety(&ReplicateMany {
                    hand_on_frame: false,
                    ..ReplicateMany::base()
                })
            },
        ),
        // several frames out per peer (`replicate_frames_in_flight`): each served in a
        // task of its own, in any order
        case(
            "replicate_many/MC_replicate_many_frames_in_flight",
            None,
            false,
            || {
                check_safety(&ReplicateMany {
                    window: 3,
                    ..ReplicateMany::base()
                })
            },
        ),
        case(
            "replicate_many/MC_replicate_many_frames_in_flight_dup_of_unsynced",
            Some("NoLostAck"),
            false,
            || {
                check_safety(&ReplicateMany {
                    window: 3,
                    dup_waits: false,
                    ..ReplicateMany::base()
                })
            },
        ),
        case("replicate_many/Nightly_replicate_many", None, true, || {
            check_safety(&ReplicateMany {
                window: 4,
                retries: 3,
                faults: 3,
                ..ReplicateMany::base()
            })
        }),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Why: the dropped sender's action is what `NoSpuriousFail` judges. A sender dropped with
    /// its frame fails another replicate only when the frame held one (not when it held the
    /// sender's alone), never when the frame is handed on, costs one fault, and none past
    /// the bound.
    #[test]
    fn a_dropped_sender_fails_only_its_frame_s_other_replicates_and_costs_a_fault() {
        let at = |frame: Vec<u8>, faults: u8, hand_on_frame: bool| {
            let m = ReplicateMany {
                hand_on_frame,
                ..ReplicateMany::base()
            };
            let mut s = m.init().remove(0);
            (s.inflight, s.faults, s.sends) = (vec![frame], faults, BATCHES as u8 + m.retries);
            let mut out = vec![];
            m.next(&s, &mut out);
            out
        };
        let spurious = |out: &[St]| out.iter().any(|n| n.spurious);
        assert!(!spurious(&at(vec![0], 0, false)), "the sender's own frame");
        assert!(
            spurious(&at(vec![0, 1], 0, false)),
            "another's replicate in it"
        );
        assert!(!spurious(&at(vec![0, 1], 0, true)), "handed on");
        assert!(
            at(vec![0, 1], 0, false)
                .iter()
                .any(|n| n.spurious && n.faults == 1)
        );
        assert!(!spurious(&at(vec![0, 1], 2, false)), "past the bound");
    }

    #[test]
    fn the_design_holds_and_each_rule_is_needed() {
        for c in cases().into_iter().filter(|c| !c.nightly) {
            assert_eq!((c.run)().violated, c.expect, "{}", c.name);
        }
    }
}
