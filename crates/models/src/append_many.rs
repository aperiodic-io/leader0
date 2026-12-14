//! AppendMany (the design notes, item 5): the client puts every append waiting for a
//! node in one frame, and the node serves each as its own `Append` and answers the frame with one
//! ack per append, in order. Modelled before it is built, as AGENTS.md asks: each rule of the
//! design has a switch, and a config that turns it off must fail.
//!
//! One client and two nodes. A node's write of a batch is `Pending` until it is durable at the
//! batch's target copies (the WAL's group commit and the peers' acks, `LocalNode::append`; the
//! copies themselves are ReplicateMany's and the mesh models'), then `Durable`. The client's
//! coalescer is `Link::send_waiting` (crates/wire/src/client.rs; the Go SDK's `link.flush`): what
//! waits for a node when a frame may go goes in one frame, with at most `window` frames
//! unanswered. Each append is retried on its own (`MeshClient::append`): after its frame failed or
//! its ack said `Unknown`, and hedged to the other node while its first copy is still out,
//! so the same append can be in frames to both nodes, or twice in one frame (a retry that joins a
//! node's queue where its hedge still waits). The node is the `Kind::AppendMany` arm of
//! `LocalNode::serve_write` (crates/node/src/node.rs), each append served by its `Append` arm, as
//! an `Append` of it would be. Faults: one append of a frame errs (a stream's node not reached, over the rate:
//! `Unknown`), a node crashes (its writes not yet durable are gone, with its frames and answers on
//! the link), the connection drops mid-frame (a partial frame: never served, as the transport reads
//! a frame whole; the node's writes go on, their answer lost), and a frame times out at the client.
//!
//! The rules, and what each is for:
//! - `ack_per_batch`: append i is settled by ack i alone, and only if that ack is a success (the
//!   waiter of each append gets its own ack, `Link::send_waiting`). Otherwise an answer whose first
//!   ack is a success acknowledges an append of the frame that erred.
//! - `answer_every_batch`: an append that errs is answered `Unknown` in its place, never left out
//!   (`serve_write`'s AppendMany arm). Otherwise the acks after it move up one place, and the
//!   answer has fewer acks than the frame has appends: the client cannot tell which is whose.
//! - `answer_when_durable`: the frame is answered once every append of it has its outcome
//!   (`join_all` of each append's `Append` arm, each of which returns once its batch is durable at
//!   its copies). Otherwise an ack goes before the write is durable, and a crash loses an append the
//!   client was told is stored.
//! - `dup_waits`: a copy of an append some node holds but has not made durable waits for that write
//!   and is a duplicate once it is (`Reserve::Duplicate`, `store_unexpired`). Otherwise a hedged or
//!   retried copy is acked off a write a crash then loses.
//! - `each_as_append`: each append of a frame is reserved as its own `Append` would be, the second
//!   copy of an append in one frame finding the first's reservation. Otherwise the frame is checked
//!   against what was held before it, both copies are taken as new, and the second is a conflict
//!   with the first: a byte-identical retry answered as a conflict.
//!
//! Invariants:
//! - `NoLostAck`: an append the client was acknowledged is durable.
//! - `DuplicateNotConflict`: a node never answers a conflict (every copy here is the same bytes:
//!   batch identity, AGENTS.md).
//! - `AnswerPerAppend`: every answer has one ack per append of its frame, ack i for append i.
//!
//! Not modelled: version negotiation (a node whose hello answer says an older protocol is
//! refused at the hello: `client::model_append_many`), and the per-append checks
//! (token, quota, rate), which are the `Append` arm's for an `Append` and an AppendMany alike.

use crate::checker::{Case, Model, check_safety};

const BATCHES: usize = 2;
const NODES: usize = 2;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Held {
    No,
    /// Written by this node, not yet durable at its copies.
    Pending(u8),
    Durable,
}

/// An append's outcome at a node, while its frame is served.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Out {
    /// Its write (or the write it is a copy of) is not yet durable; `true`: a duplicate.
    Wait(bool),
    Duplicate,
    Unknown,
    Conflict,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum AckSt {
    Ok,
    Duplicate,
    Unknown,
    Conflict,
}

impl AckSt {
    fn success(self) -> bool {
        matches!(self, AckSt::Ok | AckSt::Duplicate)
    }
}

type Frame = Vec<u8>;
/// An answer: each ack with the append it was made for (the ack's crc names its batch).
type Answer = Vec<(u8, AckSt)>;

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
struct St {
    /// Client: appends waiting for each node's coalescer, in order.
    queue: [Vec<u8>; NODES],
    /// Client: frames sent to each node and not answered.
    inflight: [Vec<Frame>; NODES],
    /// Client: appends acknowledged.
    acked: [bool; BATCHES],
    /// Copies enqueued so far: each append once, then retries and hedges.
    sends: u8,
    /// The links: frames to each node, answers from it (an answer names its frame, as its
    /// req_id does).
    to_node: [Vec<Frame>; NODES],
    to_client: [Vec<(Frame, Answer)>; NODES],
    /// What the cluster holds of each append.
    held: [Held; BATCHES],
    /// Each node's frames being served, each append's outcome so far.
    serving: [Vec<(Frame, Vec<Out>)>; NODES],
    faults: u8,
    conflict: bool,
    misanswered: bool,
}

struct AppendMany {
    window: usize,
    /// Copies beyond the first of each append: retries and hedges.
    retries: u8,
    faults: u8,
    ack_per_batch: bool,
    answer_every_batch: bool,
    answer_when_durable: bool,
    dup_waits: bool,
    each_as_append: bool,
}

impl AppendMany {
    fn base() -> Self {
        Self {
            window: 1,
            retries: 2,
            faults: 2,
            ack_per_batch: true,
            answer_every_batch: true,
            answer_when_durable: true,
            dup_waits: true,
            each_as_append: true,
        }
    }

    /// Node `n` takes a frame (`serve`'s AppendMany arm), `errs` naming an append that errs.
    fn receive(&self, s: &St, n: usize, frame: &Frame, errs: Option<usize>) -> St {
        let mut ns = s.clone();
        let before = s.held;
        let mut outs = Vec::with_capacity(frame.len());
        for (i, &b) in frame.iter().enumerate() {
            let b = b as usize;
            let seen = match self.each_as_append {
                true => ns.held[b],
                false => before[b], // the whole frame checked against what was held before it
            };
            let o = if errs == Some(i) {
                Out::Unknown
            } else if !self.each_as_append && frame[..i].contains(&(b as u8)) && seen == Held::No {
                Out::Conflict // written twice: the second overlaps the first
            } else {
                match seen {
                    Held::No => {
                        ns.held[b] = Held::Pending(n as u8);
                        Out::Wait(false)
                    }
                    Held::Pending(_) if self.dup_waits => Out::Wait(true),
                    Held::Pending(_) | Held::Durable => Out::Duplicate,
                }
            };
            ns.conflict |= o == Out::Conflict;
            outs.push(o);
        }
        if self.answer_when_durable {
            ns.serving[n].push((frame.clone(), outs));
        } else {
            self.answer(&mut ns, n, frame, &outs);
        }
        ns
    }

    fn answer(&self, s: &mut St, n: usize, frame: &Frame, outs: &[Out]) {
        let acks: Answer = (frame.iter().zip(outs))
            .filter(|(_, o)| self.answer_every_batch || **o != Out::Unknown)
            .map(|(&b, o)| {
                let st = match o {
                    Out::Wait(false) => AckSt::Ok,
                    Out::Wait(true) | Out::Duplicate => AckSt::Duplicate,
                    Out::Unknown => AckSt::Unknown,
                    Out::Conflict => AckSt::Conflict,
                };
                (b, st)
            })
            .collect();
        s.misanswered |=
            acks.len() != frame.len() || acks.iter().zip(frame).any(|(a, b)| a.0 != *b);
        s.to_client[n].push((frame.clone(), acks));
    }

    /// A node's frames and answers on the link are gone, and the client's frames to it fail.
    fn drop_link(s: &mut St, n: usize) {
        s.faults += 1;
        s.to_node[n].clear();
        s.to_client[n].clear();
        s.inflight[n].clear();
        s.serving[n].clear();
    }
}

impl Model for AppendMany {
    type State = St;

    fn init(&self) -> Vec<St> {
        vec![St {
            queue: Default::default(),
            inflight: Default::default(),
            acked: [false; BATCHES],
            sends: 0,
            to_node: Default::default(),
            to_client: Default::default(),
            held: [Held::No; BATCHES],
            serving: Default::default(),
            faults: 0,
            conflict: false,
            misanswered: false,
        }]
    }

    fn next(&self, s: &St, out: &mut Vec<St>) {
        // A copy of an append joins a node's queue: its first, then (bounded) a retry or a hedge
        // of one not yet acknowledged, while or after an earlier copy is out
        if (s.sends as usize) < BATCHES + self.retries as usize {
            for b in 0..BATCHES {
                let first_of = s.sends as usize >= BATCHES || b == s.sends as usize;
                if s.acked[b] || !first_of {
                    continue;
                }
                for n in 0..NODES {
                    let mut ns = s.clone();
                    ns.sends += 1;
                    ns.queue[n].push(b as u8);
                    out.push(ns);
                }
            }
        }
        for n in 0..NODES {
            // The coalescer sends all that waits for the node in one frame, within the window
            if !s.queue[n].is_empty() && s.inflight[n].len() < self.window {
                let mut ns = s.clone();
                let f = std::mem::take(&mut ns.queue[n]);
                ns.inflight[n].push(f.clone());
                ns.to_node[n].push(f);
                out.push(ns);
            }
            // A frame times out at the client: each of its appends is retried on its own. The
            // node may still take it.
            if s.faults < self.faults {
                for i in 0..s.inflight[n].len() {
                    let mut ns = s.clone();
                    ns.inflight[n].remove(i);
                    ns.faults += 1;
                    out.push(ns);
                }
            }
            // The node takes the first frame on the link, maybe with one append that errs
            if let Some(f) = s.to_node[n].first() {
                let mut base = s.clone();
                base.to_node[n].remove(0);
                out.push(self.receive(&base, n, f, None));
                if s.faults < self.faults {
                    for i in 0..f.len() {
                        let mut ns = self.receive(&base, n, f, Some(i));
                        ns.faults += 1;
                        out.push(ns);
                    }
                }
            }
            // The node's writes are durable at their copies
            if s.held.contains(&Held::Pending(n as u8)) {
                let mut ns = s.clone();
                for h in &mut ns.held {
                    if *h == Held::Pending(n as u8) {
                        *h = Held::Durable;
                    }
                }
                out.push(ns);
            }
            // The node answers a frame once every append of it has its outcome
            for (i, (f, outs)) in s.serving[n].iter().enumerate() {
                let done = |o: &Out, b: u8| {
                    !matches!(o, Out::Wait(_)) || s.held[b as usize] == Held::Durable
                };
                if outs.iter().zip(f).all(|(o, &b)| done(o, b)) {
                    let mut ns = s.clone();
                    ns.serving[n].remove(i);
                    self.answer(&mut ns, n, f, outs);
                    out.push(ns);
                }
            }
            if s.faults < self.faults {
                // The connection drops mid-frame: what was on it is gone, the node's writes go on
                let mut ns = s.clone();
                Self::drop_link(&mut ns, n);
                out.push(ns);
                // The node crashes and restarts: its writes not yet durable are gone too
                let mut ns = s.clone();
                Self::drop_link(&mut ns, n);
                for h in &mut ns.held {
                    if *h == Held::Pending(n as u8) {
                        *h = Held::No;
                    }
                }
                out.push(ns);
            }
            // The client reads the node's first answer: of a frame it no longer waits for (timed
            // out), it is dropped (`RpcClient`'s req_id); one of another count of acks than the
            // frame's appends fails the frame (`decode_acks`)
            if let Some((f, acks)) = s.to_client[n].first() {
                let mut ns = s.clone();
                ns.to_client[n].remove(0);
                if let Some(i) = ns.inflight[n].iter().position(|x| x == f) {
                    ns.inflight[n].remove(i);
                    if acks.len() == f.len() {
                        for (k, &b) in f.iter().enumerate() {
                            let ok = match self.ack_per_batch {
                                true => acks[k].1.success(),
                                false => acks[0].1.success(),
                            };
                            ns.acked[b as usize] |= ok;
                        }
                    }
                }
                out.push(ns);
            }
        }
    }

    fn check_inv(&self, s: &St, _has_next: bool) -> Result<(), &'static str> {
        if (0..BATCHES).any(|b| s.acked[b] && s.held[b] != Held::Durable) {
            return Err("NoLostAck");
        }
        if s.conflict {
            return Err("DuplicateNotConflict");
        }
        if s.misanswered {
            return Err("AnswerPerAppend");
        }
        Ok(())
    }
}

pub fn cases() -> Vec<Case> {
    let case = |name, expect, nightly, run: fn() -> crate::checker::CheckResult| Case {
        name,
        spec: "AppendMany",
        source_file: file!(),
        expect,
        nightly,
        run,
    };
    vec![
        case("append_many/MC_append_many", None, false, || {
            check_safety(&AppendMany::base())
        }),
        case(
            "append_many/MC_append_many_first_ack_for_all",
            Some("NoLostAck"),
            false,
            || {
                check_safety(&AppendMany {
                    ack_per_batch: false,
                    ..AppendMany::base()
                })
            },
        ),
        case(
            "append_many/MC_append_many_error_left_out",
            Some("AnswerPerAppend"),
            false,
            || {
                check_safety(&AppendMany {
                    answer_every_batch: false,
                    ..AppendMany::base()
                })
            },
        ),
        case(
            "append_many/MC_append_many_answer_on_receipt",
            Some("NoLostAck"),
            false,
            || {
                check_safety(&AppendMany {
                    answer_when_durable: false,
                    ..AppendMany::base()
                })
            },
        ),
        case(
            "append_many/MC_append_many_dup_of_unsynced",
            Some("NoLostAck"),
            false,
            || {
                check_safety(&AppendMany {
                    dup_waits: false,
                    ..AppendMany::base()
                })
            },
        ),
        case(
            "append_many/MC_append_many_frame_checked_whole",
            Some("DuplicateNotConflict"),
            false,
            || {
                check_safety(&AppendMany {
                    each_as_append: false,
                    ..AppendMany::base()
                })
            },
        ),
        case("append_many/Nightly_append_many", None, true, || {
            check_safety(&AppendMany {
                window: 2,
                retries: 3,
                faults: 3,
                ..AppendMany::base()
            })
        }),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_design_holds_and_each_rule_is_needed() {
        for c in cases().into_iter().filter(|c| !c.nightly) {
            assert_eq!((c.run)().violated, c.expect, "{}", c.name);
        }
    }
}
