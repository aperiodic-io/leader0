//! Differential check of the owned coordinator (spec/OWNED.md §10): the same random schedules
//! of client requests, faults and timing replayed against the owner before its coordinator was
//! a state machine (`reference`, the old inline path, which shares no quorum or ranking helper
//! with the engine: `owner::decide::model_decide`'s copies) and the new host and engine
//! (`crate::owner::serve_`, `Owner`, `Coordinator::step`). Both run on a paused clock against
//! simulated nodes of their own, which answer as a replica does and whose faults are drawn
//! per node and per call: a request not sent (`NotSent`), lost before or after the node took
//! it, taken twice, taken late (after the next request), a call that never answers (its
//! operation cancelled: the request's future dropped, as a client gone does), a refusal of the
//! request itself (`forbidden`); and between requests, nodes down and up, a newer owner's
//! fence, a delete's floor, lists that change, the coordinator's node restarting (its owners
//! forgotten), and time passing for the background tells.
//!
//! After every step it compares the client-visible answer (`OwnerResp` and its tail) and each
//! node's state (fence, runs, held, acknowledged mark, checkpoint, gone point, floor), and at
//! the end every request each node was sent, in order: the permitted effects.
//!
//! `engine` below checks the engine alone under a host that feeds a round's answers in any
//! order, duplicates them, and feeds stale answers of earlier operations: the outcome is that
//! of answers fed in order, and a stale answer changes nothing.

use super::*;
use crate::control::Edition;
use crate::owner::{self, Mesh, Net, Owners};
use leader0_wire::proto::{Frame, Kind, Member, OwnerReq, OwnerResp, decode_owner};
use proptest::prelude::*;
use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

#[cfg(test)]
mod reference;

const STREAM: &str = "s";

// ---------------------------------------------------------------------------------------------
// Simulated nodes.
// ---------------------------------------------------------------------------------------------

/// A node's copy of the stream, as `owned::Copy` and its store answer an owner.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct SimNode {
    fence: u64,
    log: Vec<(u64, u64)>,
    /// The owner batches it stores, by first sequence number.
    /// (its owner epoch, its end, its bytes)
    batches: BTreeMap<u64, (u64, u64, Bytes)>,
    gone: u64,
    acked: u64,
    ckpt: Option<u64>,
    floor: u64,
    lists: Vec<Vec<u32>>,
    down: bool,
    /// Not one of the stream's nodes: it refuses an owner's request.
    stranger: bool,
    /// It holds a plain writer's batch of the stream: with no owner's log it refuses a
    /// claim, storing nothing (`decide::written`).
    written: bool,
}

fn epoch_at(log: &[(u64, u64)], seq: u64) -> Option<u64> {
    log.iter().rev().find(|r| r.1 <= seq).map(|r| r.0)
}

impl SimNode {
    /// How far it holds the log without a gap: from its gone point, the batches of the log.
    fn held(&self) -> u64 {
        let mut at = self.gone;
        for (&s, &(epoch, end, _)) in &self.batches {
            if end <= at {
                continue;
            }
            if s > at || epoch_at(&self.log, s) != Some(epoch) {
                break;
            }
            at = end;
        }
        at
    }

    fn copy(&self, refused: Option<Refused>, whole: bool) -> ControlResp {
        let held = self.held();
        let log = match whole {
            true => self.log.clone(),
            false => self.log.iter().copied().filter(|r| r.1 <= held).collect(),
        };
        ControlResp::Copy {
            fence: self.fence,
            log,
            held,
            refused,
            ckpt: self.ckpt,
            acked: self.acked,
            lists: self.lists.clone(),
            floor: self.floor,
            versions: vec![],
            blank: 0,
        }
    }

    /// Drops the batches its new runs do not hold (`truncate_losers`).
    fn adopt(&mut self, log: Vec<(u64, u64)>) {
        let cut = (self.batches.iter())
            .find(|(s, (e, _, _))| epoch_at(&log, **s) != Some(*e))
            .map(|(s, _)| *s);
        if let Some(cut) = cut {
            self.batches.split_off(&cut);
        }
        self.log = log;
    }

    fn answer(&mut self, c: &Control) -> anyhow::Result<Frame> {
        anyhow::ensure!(!self.stranger, "not one of the stream's nodes");
        let resp = match c {
            // (two more by an earlier list: they count toward no majority, `nodes_now`)
            Control::Nodes { .. } => ControlResp::Nodes {
                nodes: (0..5)
                    .map(|id| Member {
                        id,
                        domain: String::new(),
                        addr: String::new(),
                        group: None,
                    })
                    .collect(),
                dedup: None,
                earlier: 2,
            },
            Control::Promise { epoch, .. } => {
                // (`decide::live`: a copy whose log names a deleted owner hands nothing)
                let names_deleted = self.log.iter().any(|r| r.0 < self.floor);
                let unowned = self.log.is_empty() || names_deleted;
                let refused = if *epoch < self.floor {
                    Some(Refused::Deleted(self.floor))
                } else if *epoch == self.fence && self.written && unowned {
                    // (`decide::written_since`)
                    Some(Refused::Written)
                } else if *epoch <= self.fence {
                    Some(Refused::Fenced(self.fence))
                } else if self.written && unowned {
                    Some(Refused::Written)
                } else {
                    self.fence = *epoch;
                    None
                };
                let deleted = refused.is_none() && names_deleted;
                match deleted {
                    true => {
                        let blank = SimNode {
                            fence: self.fence,
                            floor: self.floor,
                            lists: self.lists.clone(),
                            ..SimNode::default()
                        };
                        blank.copy(None, false)
                    }
                    false => self.copy(refused, false),
                }
            }
            Control::Own {
                epoch,
                log,
                batch,
                gone,
                acked,
                ckpt,
                ..
            } => {
                let rising = log.windows(2).all(|w| w[0].0 < w[1].0 && w[0].1 < w[1].1);
                let formed = log.first().is_some_and(|r| r.1 == 0)
                    && rising
                    && log.last().is_some_and(|r| r.0 == *epoch);
                // (`decide::go`: a gone point past the log's last run and the mark is no
                // number of it)
                let bound = log.last().map_or(0, |r| r.1).max(self.acked).max(*acked);
                let refused = if !formed || *gone == u64::MAX || *gone > bound {
                    Some(Refused::Malformed)
                } else if log.iter().any(|r| r.0 < self.floor) {
                    Some(Refused::Deleted(self.floor))
                } else if *epoch < self.fence {
                    Some(Refused::Fenced(self.fence))
                } else {
                    None
                };
                if refused.is_none() {
                    self.fence = *epoch;
                    if self.log != *log {
                        self.adopt(log.clone());
                    }
                    let held = self.held();
                    match batch {
                        Some(bytes) => {
                            let b = Batch::parse(Bytes::from(bytes.clone()))?;
                            // (`decide::batch_fits`: of the run that holds its number, within
                            // it; one past a gap is stored too, the gap filled later)
                            let (first, end) = (b.id.first_seq, b.end_seq());
                            let run_end =
                                log.iter().find(|r| r.1 > first).map_or(u64::MAX, |r| r.1);
                            if epoch_at(log, first) == Some(b.id.log.epoch) && end <= run_end {
                                // (those it overlaps go: from the one that may hold `first`)
                                let from = (self.batches.range(..first).next_back())
                                    .map_or(first, |(&s, _)| s);
                                let gone: Vec<u64> = (self.batches.range(from..end))
                                    .filter(|&(&s, &(_, e, _))| e > first && s < end)
                                    .map(|(&s, _)| s)
                                    .collect();
                                for s in gone {
                                    self.batches.remove(&s);
                                }
                                self.batches.insert(first, (b.id.log.epoch, end, b.bytes));
                            }
                        }
                        None if *gone > held => {
                            self.gone = *gone;
                            self.batches = self.batches.split_off(gone);
                        }
                        None => {}
                    }
                    self.acked = self.acked.max(*acked);
                    if ckpt.is_some_and(|k| k < self.held()) && *ckpt > self.ckpt {
                        self.ckpt = *ckpt;
                    }
                }
                self.copy(refused, true)
            }
            Control::Owned { .. } => self.copy(None, false),
            Control::Floor { .. } => ControlResp::Deleted { epoch: self.floor },
            Control::FetchLog {
                log,
                from_seq,
                max_bytes,
                end,
                ..
            } => {
                let mut body = vec![];
                let mut size = 0usize;
                let from = (self.batches.range(..=*from_seq).next_back()).map_or(0, |(&s, _)| s);
                for (&first, (e, last, b)) in self.batches.range(from..) {
                    let past = end.is_some_and(|end| first >= end);
                    if *e != log.epoch || *last <= *from_seq || past {
                        continue;
                    }
                    if size > 0 && size + b.len() > *max_bytes as usize {
                        break;
                    }
                    body.extend_from_slice(&(b.len() as u32).to_le_bytes());
                    body.extend_from_slice(b);
                    size += b.len();
                }
                return Ok(Frame::new(Kind::Batches, 0, body.into()));
            }
            c => anyhow::bail!("unexpected {c:?}"),
        };
        Ok(Frame::new(
            Kind::ControlResp,
            0,
            serde_json::to_vec(&resp)?.into(),
        ))
    }
}

fn resp(r: &ControlResp) -> Frame {
    Frame::new(
        Kind::ControlResp,
        0,
        serde_json::to_vec(r).expect("encodes").into(),
    )
}

/// What happens to one call.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fault {
    Ok,
    NotSent,
    LostBefore,
    LostAfter,
    Dup,
    Late,
    Hang,
    Forbidden,
    /// An answer of the wrong frame kind (batches to a control request, a control answer to
    /// a fetch), or of another `ControlResp` than the request's.
    Kind,
    Odd,
    /// It takes the request and answers, then a newer owner's promise lands.
    Rival,
    /// It answers as it is, taking nothing of the request.
    Drop,
}

/// One side's nodes: their copies, each node's calls so far (its faults are drawn by the
/// call's number at that node), the requests each was sent, and those that land late.
struct Sim {
    seed: u64,
    flaky: u64,
    nodes: Mutex<Vec<SimNode>>,
    calls: Mutex<Vec<u64>>,
    sent: Mutex<Vec<Vec<String>>>,
    late: Mutex<Vec<(usize, Control)>>,
    /// Keep no log of the requests (a measure's: its cost is the coordinator's alone).
    quiet: std::sync::atomic::AtomicBool,
}

impl Sim {
    fn new(seed: u64, flaky: u64, n: usize) -> Arc<Sim> {
        Arc::new(Sim {
            seed,
            flaky,
            nodes: Mutex::new(vec![SimNode::default(); n]),
            calls: Mutex::new(vec![0; n]),
            sent: Mutex::new(vec![vec![]; n]),
            late: Mutex::new(vec![]),
            quiet: Default::default(),
        })
    }

    fn fault(&self, node: usize, k: u64) -> Fault {
        let mut h = self.seed ^ (node as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15);
        h ^= k.wrapping_mul(0xbf58_476d_1ce4_e5b9);
        h = (h ^ (h >> 31)).wrapping_mul(0x94d0_49bb_1331_11eb);
        h ^= h >> 29;
        let x = h % 1000;
        // (`flaky` 0: healthy; each level more of each fault)
        let f = self.flaky * 10;
        match x {
            x if x < f => Fault::NotSent,
            x if x < 2 * f => Fault::LostBefore,
            x if x < 3 * f => Fault::LostAfter,
            x if x < 4 * f => Fault::Dup,
            x if x < 5 * f => Fault::Late,
            x if x < 5 * f + self.flaky * 2 => Fault::Hang,
            x if x < 5 * f + self.flaky * 3 => Fault::Forbidden,
            x if x < 5 * f + self.flaky * 6 => Fault::Kind,
            x if x < 5 * f + self.flaky * 9 => Fault::Odd,
            x if x < 5 * f + self.flaky * 12 => Fault::Rival,
            x if x < 5 * f + self.flaky * 18 => Fault::Drop,
            _ => Fault::Ok,
        }
    }

    /// The requests that land late, landed (their answers go nowhere).
    fn land_late(&self) {
        let late = std::mem::take(&mut *self.late.lock().unwrap());
        let mut nodes = self.nodes.lock().unwrap();
        for (n, c) in late {
            let _ = nodes[n].answer(&c);
        }
    }

    fn state(&self) -> Vec<String> {
        let nodes = self.nodes.lock().unwrap();
        (nodes.iter())
            .map(|n| {
                format!(
                    "fence {} log {:?} held {} acked {} ckpt {:?} gone {} floor {}",
                    n.fence,
                    n.log,
                    n.held(),
                    n.acked,
                    n.ckpt,
                    n.gone,
                    n.floor
                )
            })
            .collect()
    }
}

impl Net for Sim {
    fn call(
        &self,
        id: u32,
        c: Control,
    ) -> Pin<Box<dyn Future<Output = anyhow::Result<Frame>> + Send>> {
        let n = id as usize;
        let k = {
            let mut calls = self.calls.lock().unwrap();
            calls[n] += 1;
            calls[n]
        };
        let fault = match self.nodes.lock().unwrap()[n].down {
            true => Fault::NotSent,
            false => self.fault(n, k),
        };
        if !self.quiet.load(std::sync::atomic::Ordering::Relaxed) {
            let json = serde_json::to_string(&c).expect("a request encodes");
            self.sent.lock().unwrap()[n].push(format!("{fault:?} {json}"));
        }
        let lost = || Err(anyhow::anyhow!("node {id}: the answer was lost"));
        let out = match fault {
            Fault::NotSent => Err(NotSent(anyhow::anyhow!("node {id} is down")).into()),
            Fault::Forbidden => Err(anyhow::anyhow!("node {id}: forbidden")),
            Fault::LostBefore => lost(),
            Fault::Late => {
                self.late.lock().unwrap().push((n, c));
                lost()
            }
            Fault::Hang => {
                let _ = self.nodes.lock().unwrap()[n].answer(&c);
                return Box::pin(std::future::pending());
            }
            Fault::LostAfter => {
                let _ = self.nodes.lock().unwrap()[n].answer(&c);
                lost()
            }
            Fault::Dup => {
                let mut nodes = self.nodes.lock().unwrap();
                let _ = nodes[n].answer(&c);
                nodes[n].answer(&c)
            }
            Fault::Kind => Ok(match &c {
                Control::FetchLog { .. } => resp(&ControlResp::Deleted { epoch: 0 }),
                _ => Frame::new(Kind::Batches, 0, Bytes::new()),
            }),
            Fault::Odd => Ok(match &c {
                Control::Floor { .. } => resp(&ControlResp::Nodes {
                    nodes: vec![],
                    dedup: None,
                    earlier: 0,
                }),
                _ => resp(&ControlResp::Deleted { epoch: 0 }),
            }),
            Fault::Rival => {
                let mut nodes = self.nodes.lock().unwrap();
                let out = nodes[n].answer(&c);
                nodes[n].fence += 1;
                out
            }
            Fault::Drop => {
                let mut copy = self.nodes.lock().unwrap()[n].clone();
                copy.answer(&c)
            }
            Fault::Ok => self.nodes.lock().unwrap()[n].answer(&c),
        };
        // (an answer some calls later: answers complete out of order across nodes)
        let later = match self.flaky {
            0 => 0,
            _ => self.fault(n, k ^ 0x5bd1_e995) as usize % 3,
        };
        Box::pin(async move {
            for _ in 0..later {
                tokio::task::yield_now().await;
            }
            out
        })
    }
}

// ---------------------------------------------------------------------------------------------
// Schedules.
// ---------------------------------------------------------------------------------------------

/// A step of a schedule: a client's request (its fields picked from what the client knows
/// when it is made), or something that happens to the nodes or the coordinator's node.
#[derive(Clone, Debug)]
enum Step {
    /// A claim at the client's next epoch plus `up` (0: the same as its last claim's).
    Claim {
        up: u64,
    },
    /// An append of `events` events (one a checkpoint if `ckpt`, the last a handoff if
    /// `handoff`): at the claim's epoch (or `older` below it), at the number the client
    /// expects (or `wrong`, or none), told or not.
    Append {
        events: usize,
        ckpt: bool,
        handoff: bool,
        older: bool,
        expect: u8,
        told: bool,
    },
    Read {
        from: u64,
        max_bytes: u32,
    },
    Current {
        told: bool,
    },
    Control,
    /// The coordinator's node restarts: it holds no owner.
    Restart,
    Down(usize),
    Up(usize),
    /// A newer owner's promise at node `n`, at the client's epoch plus `up`.
    Fence(usize, u64),
    /// The stream deleted at the nodes of `mask`, its floor the client's epoch plus `up`.
    Delete(u8, u64),
    /// Node `n` names the lists `lists`.
    Lists(usize, Vec<Vec<u32>>),
    /// Node `n`'s retention takes what it holds: its batches go, its gone point is where it
    /// held the log.
    Trim(usize),
    /// Node `n` takes the stream afresh from the next node's copy (`Node::pull_copies`): its
    /// runs, and the log gone as far as that copy was told acknowledged.
    Fresh(usize),
    /// A plain writer's batch lands on node `n` (before a claim it holds back, or by repair).
    Written(usize),
    /// Time passes: the background tells run.
    Wait(u64),
}

fn steps() -> impl Strategy<Value = Step> {
    prop_oneof![
        5 => (0u64..3).prop_map(|up| Step::Claim { up }),
        8 => (1usize..4, any::<bool>(), any::<bool>(), prop::bool::weighted(0.1), 0u8..10, any::<bool>())
            .prop_map(|(events, ckpt, handoff, older, expect, told)| Step::Append {
                events, ckpt, handoff, older, expect, told
            }),
        2 => (0u64..8, prop_oneof![Just(1u32), Just(64), Just(1 << 20)])
            .prop_map(|(from, max_bytes)| Step::Read { from, max_bytes }),
        1 => any::<bool>().prop_map(|told| Step::Current { told }),
        1 => Just(Step::Control),
        1 => prop::bool::weighted(0.5).prop_map(|_| Step::Restart),
        1 => (0usize..3).prop_map(Step::Down),
        2 => (0usize..3).prop_map(Step::Up),
        1 => (0usize..3, 0u64..3).prop_map(|(n, up)| Step::Fence(n, up)),
        1 => (1u8..8, prop_oneof![4 => Just(0u64), 1 => 1u64..3]).prop_map(|(m, up)| Step::Delete(m, up)),
        1 => (0usize..3, prop_oneof![
            3 => Just(vec![]), 1 => Just(vec![vec![0, 1, 2]]), 1 => Just(vec![vec![0, 1]]),
            1 => Just(vec![vec![1, 2], vec![0, 1, 2]]), 1 => Just(vec![vec![0, 1, 32]]),
        ]).prop_map(|(n, l)| Step::Lists(n, l)),
        2 => (1u64..3000).prop_map(Step::Wait),
        1 => (0usize..3).prop_map(Step::Trim),
        1 => (0usize..3).prop_map(Step::Fresh),
        1 => (0usize..3).prop_map(Step::Written),
    ]
}

/// What the client knows: its claim's epoch and the next sequence number it expects.
#[derive(Default)]
struct Client {
    epoch: u64,
    len: u64,
}

fn owner_batch(epoch: u64, seq: u64, events: &[Vec<u8>]) -> Bytes {
    let log = LogId {
        stream: STREAM.into(),
        writer: OWNER.into(),
        epoch,
    };
    let ev: Vec<(u64, &[u8])> = events.iter().map(|e| (seq, &e[..])).collect();
    Batch::encode(&log, seq, &ev).expect("a batch")
}

/// The request `step` is, given what the client knows.
fn request(step: &Step, c: &mut Client, k: usize) -> (OwnerReq, Bytes) {
    let none = Bytes::new();
    match *step {
        Step::Claim { up } => {
            c.epoch += up;
            let r = OwnerReq::Claim {
                stream: STREAM.into(),
                epoch: c.epoch,
            };
            (r, none)
        }
        Step::Append {
            events,
            ckpt,
            handoff,
            older,
            expect,
            told,
        } => {
            let epoch = c.epoch.saturating_sub(older as u64);
            let mut evs: Vec<Vec<u8>> = (0..events).map(|i| format!("e{k}.{i}").into()).collect();
            if ckpt {
                let state = serde_json::json!({ "k": k });
                evs[0] = ControlEvent::Checkpoint { state }.encode();
            }
            if handoff {
                let h = ControlEvent::Handoff {
                    from: c.len,
                    to: "n".into(),
                    note: format!("{k}"),
                };
                *evs.last_mut().expect("an event") = h.encode();
            }
            let garbled = expect == 9;
            let (expect, first) = match expect {
                0 => (None, c.len),
                1 | 9 => (Some(c.len + 1), c.len),
                2 => (Some(c.len), c.len + 1),
                _ => (Some(c.len), c.len),
            };
            let r = OwnerReq::Append {
                stream: STREAM.into(),
                epoch,
                expect,
                ckpt: ckpt && events == 1,
                told,
            };
            // (9: not a batch at all, at a number not the next)
            let tail = match garbled {
                true => Bytes::from_static(b"not a batch"),
                false => owner_batch(epoch, first, &evs),
            };
            (r, tail)
        }
        Step::Read { from, max_bytes } => {
            let r = OwnerReq::Read {
                stream: STREAM.into(),
                epoch: c.epoch,
                from,
                max_bytes,
            };
            (r, none)
        }
        Step::Current { told } => {
            let r = OwnerReq::Current {
                stream: STREAM.into(),
                epoch: c.epoch,
                told,
            };
            (r, none)
        }
        _ => {
            let r = OwnerReq::Control {
                stream: STREAM.into(),
                epoch: c.epoch,
            };
            (r, none)
        }
    }
}

/// The answers to a schedule and the nodes' states after each step, and what each node was
/// sent: `new` runs the host and engine, else the reference.
fn replay(schedule: &[Step], seed: u64, flaky: u64, new: bool) -> (Vec<String>, Vec<Vec<String>>) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .expect("a runtime");
    rt.block_on(async move {
        let sim = Sim::new(seed, flaky, 3);
        let net: Arc<dyn Net> = sim.clone();
        let mesh = Mesh::<Edition>::sim(vec![0, 1, 2], net);
        let mesh = move || mesh.clone();
        let (mut owners, mut old) = (Owners::<Edition>::default(), reference::Owners::default());
        let mut client = Client { epoch: 1, len: 0 };
        let mut out = vec![];
        for (k, step) in schedule.iter().enumerate() {
            sim.land_late();
            let said = match step {
                Step::Restart => {
                    (owners, old) = (Owners::default(), reference::Owners::default());
                    "restart".into()
                }
                Step::Down(n) | Step::Up(n) => {
                    sim.nodes.lock().unwrap()[*n].down = matches!(step, Step::Down(_));
                    format!("{step:?}")
                }
                Step::Fence(n, up) => {
                    let f = &mut sim.nodes.lock().unwrap()[*n].fence;
                    *f = (*f).max(client.epoch + up);
                    format!("{step:?}")
                }
                Step::Delete(mask, up) => {
                    for (i, n) in sim.nodes.lock().unwrap().iter_mut().enumerate() {
                        if mask & (1 << i) != 0 {
                            n.floor = n.floor.max(client.epoch + up);
                        }
                    }
                    format!("{step:?}")
                }
                Step::Lists(n, lists) => {
                    sim.nodes.lock().unwrap()[*n].lists = lists.clone();
                    format!("{step:?}")
                }
                Step::Trim(n) => {
                    let node = &mut sim.nodes.lock().unwrap()[*n];
                    node.gone = node.held();
                    node.batches.clear();
                    format!("{step:?}")
                }
                Step::Fresh(n) => {
                    let mut nodes = sim.nodes.lock().unwrap();
                    let from = nodes[(n + 1) % 3].clone();
                    let node = &mut nodes[*n];
                    (node.log, node.gone, node.acked) = (from.log, from.acked, from.acked);
                    node.ckpt = from.ckpt.filter(|&k| k < from.acked);
                    node.batches.clear();
                    format!("{step:?}")
                }
                Step::Written(n) => {
                    sim.nodes.lock().unwrap()[*n].written = true;
                    format!("{step:?}")
                }
                Step::Wait(ms) => {
                    tokio::time::sleep(std::time::Duration::from_millis(*ms)).await;
                    format!("{step:?}")
                }
                _ => {
                    let (req, tail) = request(step, &mut client, k);
                    let asked = format!("{req:?}");
                    let answer = async {
                        match new {
                            true => owner::serve_with(&owners, &mesh, req, tail).await,
                            false => reference::serve(&old, &mesh, req, tail).await,
                        }
                    };
                    // (a call that never answers: the request's future dropped, as a client
                    // gone does; the tells in the background go on)
                    let wait = std::time::Duration::from_secs(120);
                    match tokio::time::timeout(wait, answer).await {
                        Err(_) => format!("{asked} -> cancelled"),
                        Ok(body) => {
                            let (resp, tail) = decode_owner::<OwnerResp>(&body).expect("an answer");
                            match &resp {
                                OwnerResp::Claimed { epoch, len, .. } => {
                                    (client.epoch, client.len) = (*epoch, *len)
                                }
                                OwnerResp::Stored { seq } => {
                                    let Step::Append { events, .. } = step else {
                                        unreachable!()
                                    };
                                    client.len = seq + *events as u64;
                                }
                                _ => {}
                            }
                            format!("{asked} -> {resp:?} {tail:?}")
                        }
                    }
                }
            };
            // (the tells it started run to their next wait before the next step, as between a
            // client's requests: when a background tell lands among the next request's calls
            // is the runtime's, and either host may be anywhere in it)
            for _ in 0..500 {
                tokio::task::yield_now().await;
            }
            out.push(format!("{said}\n  nodes {:?}", sim.state()));
        }
        // (the tells left run out)
        tokio::time::sleep(std::time::Duration::from_secs(120)).await;
        out.push(format!("end\n  nodes {:?}", sim.state()));
        let sent = sim.sent.lock().unwrap().clone();
        (out, sent)
    })
}

fn same(schedule: &[Step], seed: u64, flaky: u64) -> Result<(), TestCaseError> {
    let (old, old_sent) = replay(schedule, seed, flaky, false);
    let (new, new_sent) = replay(schedule, seed, flaky, true);
    for (k, (o, n)) in old.iter().zip(&new).enumerate() {
        prop_assert_eq!(o, n, "step {} of {:?}", k, schedule);
    }
    for (i, (o, n)) in old_sent.iter().zip(&new_sent).enumerate() {
        prop_assert_eq!(o, n, "node {}'s requests", i);
    }
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 400, ..ProptestConfig::default() })]

    /// Why (stage 3's exit criterion): the coordinator moved behind a state machine must
    /// answer every client and leave every node as the owner before it did, step for step,
    /// whatever is lost, late, doubled, cancelled or restarted (spec/OWNED.md §10).
    #[test]
    fn the_engine_answers_and_sends_as_the_old_owner(
        schedule in prop::collection::vec(steps(), 1..40),
        seed in any::<u64>(),
        flaky in 0u64..4,
    ) {
        same(&schedule, seed, flaky)?;
    }
}

/// Why: a healthy run (no faults) of claims, appends, reads, a checkpoint and a handoff
/// reaches every operation's success path, which the faults above may skip.
#[test]
fn a_healthy_schedule_answers_as_the_old_owner() {
    let append = |ckpt, handoff, told| Step::Append {
        events: 1,
        ckpt,
        handoff,
        older: false,
        expect: 5,
        told,
    };
    let schedule = vec![
        Step::Claim { up: 1 },
        append(false, false, true),
        append(true, false, false),
        append(false, true, true),
        Step::Read {
            from: 0,
            max_bytes: 1 << 20,
        },
        Step::Read {
            from: 1,
            max_bytes: 1,
        },
        Step::Control,
        Step::Current { told: true },
        Step::Down(2),
        append(false, false, false),
        Step::Up(2),
        Step::Wait(100),
        Step::Claim { up: 1 },
        Step::Control,
        Step::Restart,
        append(false, false, true),
        Step::Claim { up: 1 },
        Step::Delete(0b111, 3),
        Step::Claim { up: 0 },
        Step::Claim { up: 4 },
    ];
    same(&schedule, 7, 0).unwrap();
}

/// Why: a schedule generator that never reaches an answer checks nothing of it: 150 random
/// schedules reach each kind of answer the coordinator gives, a request cancelled among them.
#[test]
fn the_schedules_reach_every_answer() {
    use proptest::strategy::ValueTree;
    let mut runner = proptest::test_runner::TestRunner::deterministic();
    let mut seen: BTreeMap<String, usize> = BTreeMap::new();
    for _ in 0..150 {
        let strategy = (prop::collection::vec(steps(), 1..40), any::<u64>(), 0u64..4);
        let (schedule, seed, flaky) = strategy.new_tree(&mut runner).unwrap().current();
        for o in replay(&schedule, seed, flaky, true).0 {
            let first = o.lines().next().unwrap_or_default();
            let Some(answer) = first.split(" -> ").nth(1) else {
                continue;
            };
            let kind = answer.split([' ', '{']).next().unwrap_or_default();
            let code = answer.split("code: ").nth(1).map(|c| c.split(',').next());
            let k = format!("{kind}{}", code.flatten().unwrap_or_default());
            *seen.entry(k).or_default() += 1;
        }
    }
    for k in [
        "Claimed",
        "Stored",
        "Events",
        "Control",
        "Current",
        "cancelled",
        "RefusedFenced",
        "RefusedDeleted",
        "RefusedMalformed",
        "RefusedReclaim",
        "RefusedSeqMismatch",
        "RefusedUnknown",
    ] {
        assert!(seen.get(k).is_some_and(|&n| n > 0), "{k}: {seen:?}");
    }
}

// ---------------------------------------------------------------------------------------------
// The engine alone: answers in any order, doubled, stale.
// ---------------------------------------------------------------------------------------------

mod engine {
    use super::*;

    /// A host that runs `co`'s operation from `acts` against `sim` synchronously: each send
    /// answered at once (a hung one never), the answers fed in the order `pick` chooses among
    /// those waiting, each fed answer followed by a copy of it (`dup`), and, before the first,
    /// each answer of `stale` (another operation's). Every doubled and stale answer must
    /// return nothing. The outcome, and the tells' copies it started.
    fn run(
        sim: &Sim,
        co: &mut Coordinator,
        acts: Acts,
        pick: &mut dyn FnMut(usize) -> usize,
        dup: bool,
        stale: &[Call],
        yes_at: usize,
    ) -> (String, Vec<Coordinator>) {
        let mut asked = 0;
        let feed_stale = |co: &mut Coordinator| {
            for &call in stale {
                let reply = Err(anyhow::anyhow!("stale"));
                let e = Event::Answered { call, reply };
                assert!(co.step(e).is_empty(), "stale {call:?}");
            }
            // (and the events of no operation in flight)
            let op = co.op() + 1;
            for e in [
                Event::Woke { op },
                Event::TimedOut { op },
                Event::Superseded { op, yes: true },
            ] {
                assert!(co.step(e).is_empty());
            }
        };
        feed_stale(co);
        let (mut queue, mut waiting, mut timers): (VecDeque<Action>, Vec<Event>, Vec<Event>) =
            (acts.into_iter().collect(), vec![], vec![]);
        let mut tells = vec![];
        loop {
            while let Some(a) = queue.pop_front() {
                match a {
                    Action::Send { call, node, req } => {
                        let c = match &req {
                            Request::Control(c) | Request::Fetch(c) => c.clone(),
                        };
                        let fut = sim.call(node as u32, c);
                        let waker = std::task::Waker::noop();
                        let mut cx = std::task::Context::from_waker(waker);
                        let mut fut = fut;
                        // (an answer a few yields later is polled to it; a hung one never is)
                        let polled = (0..4).find_map(|_| match fut.as_mut().poll(&mut cx) {
                            std::task::Poll::Ready(r) => Some(r),
                            std::task::Poll::Pending => None,
                        });
                        if let Some(r) = polled {
                            // (an answer of the wrong kind is fed as it is: the host's own
                            // `Mesh::exec` would make it an error)
                            let reply = r.and_then(|f| match f.kind {
                                Kind::Batches => Ok(Answer::Batches(owner::batches(&f)?)),
                                _ => Ok(Answer::Resp(serde_json::from_slice(&f.body)?)),
                            });
                            waiting.push(Event::Answered { call, reply });
                        }
                    }
                    Action::Superseded { op } => {
                        // (superseded at its `yes_at`th ask, the same in either order)
                        asked += 1;
                        if dup {
                            feed_stale(co);
                        }
                        let yes = asked == yes_at;
                        queue.extend(co.step(Event::Superseded { op, yes }))
                    }
                    Action::Sleep { op, .. } => timers.push(Event::Woke { op }),
                    Action::Deadline { op, .. } => timers.push(Event::TimedOut { op }),
                    Action::Tell => tells.push(co.tell_copy()),
                    Action::Done(d) => return (format!("{d:?}"), tells),
                }
            }
            let e = match (waiting.len(), timers.is_empty()) {
                (0, true) => return ("hung".into(), tells),
                (0, false) => timers.remove(0),
                (n, _) => waiting.remove(pick(n) % n),
            };
            if dup {
                feed_stale(co);
            }
            let again = match &e {
                Event::Answered { call, .. } if dup => Some(*call),
                _ => None,
            };
            queue.extend(co.step(e));
            if let Some(call) = again {
                let reply = Err(anyhow::anyhow!("again"));
                assert!(
                    co.step(Event::Answered { call, reply }).is_empty(),
                    "again {call:?}"
                );
            }
        }
    }

    /// The operations of `ops` (0 claim, 1 append, 2 read, 3 current, 4 checkpoint, 5 handoff,
    /// 6 telling, 7 lookup; 8 a node's retention takes what it holds, 9 a node takes the
    /// stream afresh, 10 a node goes down or comes back) on one coordinator, each tell run out after its operation: their
    /// outcomes, and the nodes' states.
    fn ops(seed: u64, flaky: u64, ops: &[u8], order: &[usize], dup: bool) -> Vec<String> {
        let sim = Sim::new(seed, flaky, 3);
        let mut k = 0;
        let mut pick = move |n: usize| {
            k += 1;
            order.get(k % order.len().max(1)).copied().unwrap_or(0) % n
        };
        let yes_at = 1 + (seed % 9) as usize;
        let (mut co, acts) = Coordinator::takeover(STREAM, 2, vec![0, 1, 2]);
        let (mut out, mut tells) = {
            let (d, t) = run(&sim, &mut co, acts, &mut pick, dup, &[], 0);
            (vec![d], t)
        };
        let call = |co: &Coordinator, op, slot| Call {
            epoch: co.epoch(),
            op,
            slot,
        };
        let mut last: Vec<Call> = vec![call(&co, co.op(), 0), call(&co, co.op(), 1)];
        for (i, &op) in ops.iter().enumerate() {
            for mut t in tells.drain(..) {
                // (numbered as the host numbers a tell: it asks whether it is superseded)
                t.set_tell(1);
                let acts = t.tell();
                out.push(run(&sim, &mut t, acts, &mut pick, dup, &[], yes_at).0);
            }
            sim.land_late();
            let acts = match op % 11 {
                0 => {
                    let (c, acts) = Coordinator::takeover(STREAM, 3 + i as u64, vec![0, 1, 2]);
                    co = c;
                    acts
                }
                1 => co.append(
                    &owner_batch(co.epoch(), co.len(), &[b"x".to_vec()]),
                    i % 3 == 0,
                ),
                2 => co.read(0, 1 << 20),
                3 => co.current(),
                4 => co.read_checkpoint(),
                5 => co.last_handoff(),
                6 => {
                    let (mut t, acts) = co.telling();
                    out.push(run(&sim, &mut t, acts, &mut pick, dup, &[], 0).0);
                    continue;
                }
                7 => {
                    let (mut l, acts) = Coordinator::lookup(STREAM, vec![0, 1, 2]);
                    out.push(run(&sim, &mut l, acts, &mut pick, dup, &[], 0).0);
                    continue;
                }
                8 => {
                    let node = &mut sim.nodes.lock().unwrap()[i % 3];
                    node.gone = node.held();
                    node.batches.clear();
                    continue;
                }
                9 => {
                    let mut nodes = sim.nodes.lock().unwrap();
                    let from = nodes[(i + 1) % 3].clone();
                    let node = &mut nodes[i % 3];
                    (node.log, node.gone, node.acked) = (from.log, from.acked, from.acked);
                    node.batches.clear();
                    continue;
                }
                _ => {
                    let node = &mut sim.nodes.lock().unwrap()[i % 3];
                    node.down = !node.down;
                    continue;
                }
            };
            let (d, t) = run(&sim, &mut co, acts, &mut pick, dup, &last, 0);
            out.push(d);
            tells = t;
            // (the next operation's stale answers: this one's, and the one before's)
            last = (0..4)
                .flat_map(|slot| [call(&co, co.op(), slot), call(&co, co.op() - 1, slot)])
                .collect();
        }
        out.push(format!("{:?}", sim.state()));
        out
    }

    proptest! {
        /// Why: the host feeds a round's answers as they come, in any order, and an answer
        /// may come twice or after its operation was dropped (model rules `match_call`,
        /// `join_round`): the outcome is that of the answers fed in order, and a doubled or
        /// stale answer changes nothing.
        #[test]
        fn answers_in_any_order_doubled_or_stale_change_nothing(
            seed in any::<u64>(),
            flaky in 0u64..3,
            script in prop::collection::vec(0u8..11, 0..24),
            order in prop::collection::vec(0usize..8, 1..8),
        ) {
            let in_order = ops(seed, flaky, &script, &[0], false);
            let any_order = ops(seed, flaky, &script, &order, true);
            prop_assert_eq!(in_order, any_order);
        }
    }

    /// Why: an outcome of another operation is not taken as this one's (`Done`'s accessors):
    /// it is an error that says what it was, and a lookup that failed is no answer.
    #[test]
    fn an_outcome_of_another_operation_is_an_error() {
        let e = Done::Ended.stored().unwrap_err();
        assert!(format!("{e:#}").contains("unexpected Ended"), "{e:#}");
        assert!(Done::Stored(1).claimed().is_err());
        assert!(Done::Ended.events().is_err());
        assert!(Done::Ended.current().is_err());
        assert!(Done::Ended.checkpoint().is_err());
        assert!(Done::Ended.handoff().is_err());
        assert_eq!(Done::Ended.newer(), None);
        assert_eq!(Done::Newer(Some((1, 2))).newer(), Some((1, 2)));
    }

    /// Why (OwnedWriter rule `class_settled`): a stream of an owned class every one of its nodes
    /// goes by takes no plain writer's batch anywhere, so its first claim needs a majority, not
    /// every node: with one down it is claimed. Not of one, the same claim needs every node.
    #[test]
    fn a_stream_of_an_owned_class_is_claimed_by_a_majority_with_a_node_down() {
        for classed in [true, false] {
            let sim = Sim::new(0, 0, 3);
            sim.nodes.lock().unwrap()[2].down = true;
            let (mut co, acts) = Coordinator::takeover(STREAM, 1, vec![0, 1, 2]);
            co.set_classed(classed);
            let mut first = |_: usize| 0;
            let (said, _) = run(&sim, &mut co, acts, &mut first, false, &[], 0);
            assert_eq!(said.contains("Claimed"), classed, "{said}");
            // (a tell copy keeps what the owner knows)
            assert_eq!(co.tell_copy().classed, classed);
        }
    }

    /// Why (review of the fence-set rule; OwnedWriter rule `live_log`): a node that missed a
    /// stream's delete still hands over the deleted generation's owner's log. Taken for a sign
    /// the recreated stream was claimed, it let a majority claim a stream a plain writer wrote
    /// on one node. Each promise names the node's delete floor, and a log below the highest one
    /// is no such sign: the claim needs every node, and the writer's node refuses it.
    #[test]
    fn an_owner_s_log_from_before_a_delete_does_not_let_a_majority_claim() {
        let sim = Sim::new(0, 0, 3);
        {
            let mut nodes = sim.nodes.lock().unwrap();
            // (node 0 took a plain writer's batch of the recreated stream; node 1 is blank above
            // the floor; node 2 missed the delete and still holds the old owner's log)
            (nodes[0].floor, nodes[0].fence, nodes[0].written) = (10, 0, true);
            (nodes[1].floor, nodes[1].fence) = (10, 0);
            (nodes[2].fence, nodes[2].log) = (1, vec![(1, 0)]);
        }
        let (mut co, acts) = Coordinator::takeover(STREAM, 11, vec![0, 1, 2]);
        let mut first = |_: usize| 0;
        let (said, _) = run(&sim, &mut co, acts, &mut first, false, &[], 0);
        assert!(said.contains("no owner has held the stream"), "{said}");
        assert!(
            sim.nodes.lock().unwrap()[0].log.is_empty(),
            "the writer's node took a log"
        );
    }

    /// Why (review of the fence-set rule; rule `live_log`): the log a claim adopts is the best
    /// above the highest delete floor its promises named, from the first adopt: a node that
    /// missed the delete hands the deleted generation's owner's log, and a claim by the class
    /// (a majority, the node with the floor among it) sent it on as the stream's.
    #[test]
    fn a_claim_adopts_no_log_below_a_floor_a_promise_named() {
        let sim = Sim::new(0, 0, 3);
        {
            let mut nodes = sim.nodes.lock().unwrap();
            nodes[0].down = true;
            nodes[1].floor = 10;
            // (two events of the deleted generation)
            (nodes[2].fence, nodes[2].log) = (1, vec![(1, 0)]);
            let b = owner_batch(1, 0, &[b"a".to_vec(), b"b".to_vec()]);
            nodes[2].batches.insert(0, (1, 2, b));
        }
        let (mut co, acts) = Coordinator::takeover(STREAM, 11, vec![0, 1, 2]);
        co.set_classed(true);
        let mut first = |_: usize| 0;
        let (said, _) = run(&sim, &mut co, acts, &mut first, false, &[], 0);
        assert!(said.contains("Claimed"), "{said}");
        let sent = sim.sent.lock().unwrap().concat();
        let stale = sent.iter().filter(|r| r.contains("\"log\":[[1,"));
        assert_eq!(stale.count(), 0, "{sent:#?}");
    }

    /// Why (review of the fence-set rule; rules `owned_log`, `live_log`): a claim by an owner's
    /// log handed over needs a majority only while that log is the stream's. A delete that lands
    /// during the claim (a sync answered with a floor above the log) makes it a deleted
    /// generation's: the claim adopted again above the floor needs every node, as one no owner
    /// has held, and with a node down fails.
    #[test]
    fn a_delete_during_a_claim_takes_the_owner_s_log_s_majority_away() {
        let sim = Sim::new(0, 0, 3);
        {
            let mut nodes = sim.nodes.lock().unwrap();
            nodes[0].down = true;
            for n in &mut nodes[1..] {
                (n.fence, n.log) = (5, vec![(5, 0)]);
            }
        }
        // (once both promised, the stream is deleted on them: floor 8)
        let mut pick = |_: usize| {
            let promised = sim.sent.lock().unwrap()[1..]
                .iter()
                .all(|s| s.iter().any(|r| r.contains("\"op\":\"promise\"")));
            if promised {
                for n in &mut sim.nodes.lock().unwrap()[1..] {
                    n.floor = n.floor.max(8);
                }
            }
            0
        };
        let (mut co, acts) = Coordinator::takeover(STREAM, 11, vec![0, 1, 2]);
        let (said, _) = run(&sim, &mut co, acts, &mut pick, false, &[], 0);
        assert!(!said.contains("Claimed"), "{said}");
    }

    /// What happens to node 2 between its promise and the second time a claim asks for it.
    fn claim_with(between: fn(&mut SimNode)) -> (String, Vec<SimNode>) {
        let sim = Sim::new(0, 0, 3);
        let mut done = false;
        let mut pick = |_: usize| {
            let promised = (sim.sent.lock().unwrap().iter())
                .all(|s| s.iter().any(|r| r.contains("\"op\":\"promise\"")));
            if promised && !done {
                between(&mut sim.nodes.lock().unwrap()[2]);
                done = true;
            }
            0
        };
        let (mut co, acts) = Coordinator::takeover(STREAM, 1, vec![0, 1, 2]);
        let (said, _) = run(&sim, &mut co, acts, &mut pick, false, &[], 0);
        assert!(done);
        let nodes = sim.nodes.lock().unwrap().clone();
        (said, nodes)
    }

    /// Why (OwnedWriter rule `asks_twice`, `MC_owned_writer_wiped_promised_once`): a node that
    /// promised, lost its disk and came back before the claim's last promise holds no fence, and
    /// took a plain writer's batch no other node knew to refuse; so did one that repair brought
    /// a batch acknowledged on a node wiped since. The claim owned the stream beside it. It asks
    /// each node for its promise again: the batch refuses it, and no node took the owner's log,
    /// which would let the next claim do with a majority. One wiped that took none promises anew.
    #[test]
    fn a_claim_owns_only_by_promises_that_stand_once_every_node_gave_one() {
        let no_log = |nodes: &[SimNode]| nodes.iter().all(|n| n.log.is_empty());
        for refuses in [
            (|n| (n.fence, n.written) = (0, true)) as fn(&mut SimNode),
            |n| n.written = true,
            |n| n.fence = 2,
            |n| n.down = true,
        ] {
            let (said, nodes) = claim_with(refuses);
            assert!(said.contains("did not stand"), "{said}");
            assert!(no_log(&nodes), "{nodes:?}");
        }
        for stands in [(|_| ()) as fn(&mut SimNode), |n| n.fence = 0] {
            let (said, nodes) = claim_with(stands);
            assert!(said.contains("Claimed"), "{said}");
            assert!(nodes.iter().all(|n| n.fence == 1), "{nodes:?}");
        }
    }

    /// Why (rule `delete_refuses`): a delete that lands once every node promised makes the log the
    /// claim adopted a deleted generation's, and each node refuses it (`Refused::Deleted`). The
    /// claim adopts again above that floor: it holds the stream, empty, rather than fail or take
    /// a deleted event.
    #[test]
    fn a_claim_whose_log_is_deleted_under_it_starts_the_stream_again() {
        let sim = Sim::new(0, 0, 3);
        for n in &mut *sim.nodes.lock().unwrap() {
            (n.fence, n.log) = (5, vec![(5, 0)]);
            let b = owner_batch(5, 0, &[b"deleted".to_vec()]);
            n.batches.insert(0, (5, 1, b));
        }
        // (once all promised, the stream is deleted on them: floor 8)
        let mut pick = |_: usize| {
            let promised = (sim.sent.lock().unwrap().iter())
                .all(|s| s.iter().any(|r| r.contains("\"op\":\"promise\"")));
            if promised {
                for n in &mut *sim.nodes.lock().unwrap() {
                    n.floor = 8;
                }
            }
            0
        };
        let (mut co, acts) = Coordinator::takeover(STREAM, 11, vec![0, 1, 2]);
        let (said, _) = run(&sim, &mut co, acts, &mut pick, false, &[], 0);
        assert!(said.contains("Claimed"), "{said}");
        assert_eq!(co.len(), 0);
        for n in &*sim.nodes.lock().unwrap() {
            assert_eq!(n.log, [(11, 0)]);
        }
    }

    /// Why (rule: a majority of each list a node names): an owner asks its nodes whether it is
    /// still the stream's while the placement grows to five. Two answers are a majority of the
    /// three it claimed on, not of the five they name: a newer owner may hold the other three,
    /// so the ask fails rather than say it is current.
    #[test]
    fn an_owner_is_current_only_by_a_majority_of_each_list_its_nodes_name() {
        let (three, five) = (vec![0, 1, 2], vec![0, 1, 2, 32, 33]);
        for (lists, current) in [(vec![three.clone()], true), (vec![three, five], false)] {
            let sim = Sim::new(0, 0, 3);
            let (mut co, acts) = Coordinator::takeover(STREAM, 1, vec![0, 1, 2]);
            let mut first = |_: usize| 0;
            let (said, _) = run(&sim, &mut co, acts, &mut first, false, &[], 0);
            assert!(said.contains("Claimed"), "{said}");
            {
                let mut nodes = sim.nodes.lock().unwrap();
                nodes[2].down = true;
                (nodes[0].lists, nodes[1].lists) = (lists.clone(), lists);
            }
            let acts = co.current();
            let (said, _) = run(&sim, &mut co, acts, &mut first, false, &[], 0);
            assert_eq!(said.contains("Current(true)"), current, "{said}");
            assert_eq!(said.contains("nodes needed answered"), !current, "{said}");
        }
    }

    /// Why: `Owner::append` is public (an addon's fork appends through it): bytes that are no
    /// batch fail the append before anything is sent, and a telling of no nodes ends at once.
    #[test]
    fn an_append_of_no_batch_fails_and_a_telling_of_no_nodes_ends() {
        let (mut co, _) = Coordinator::takeover(STREAM, 1, vec![]);
        let acts = co.append(&Bytes::from_static(b"no batch"), false);
        assert!(
            matches!(&acts[..], [Action::Done(Done::Failed(_))]),
            "{acts:?}"
        );
        let (_, acts) = co.telling();
        assert!(
            matches!(
                &acts[..],
                [Action::Deadline { .. }, Action::Done(Done::Ended)]
            ),
            "{acts:?}"
        );
    }

    /// Why: an owner whose log starts past a number (none does that a node took: a log's
    /// first run starts at 0) refuses a read, a handoff's look and a catch-up below it as an
    /// error (`decide::fetch_bound`), never a panic in `run_of`.
    #[test]
    fn below_the_log_s_start_is_an_error() {
        let sim = Sim::new(0, 0, 3);
        let mut pick = |_: usize| 0;
        let (mut co, _) = Coordinator::takeover(STREAM, 2, vec![0, 1, 2]);
        co.set(vec![(2, 2)], 2, 2, vec![(0, 2), (1, 2), (2, 0)]);
        for acts in [co.read(0, 1 << 20), co.last_handoff()] {
            let (d, _) = run(&sim, &mut co, acts, &mut pick, false, &[], 0);
            assert!(d.contains("below the log"), "{d}");
        }
        // (a node that took the runs, holding nothing: no node does, they refuse such runs)
        let acts = co.sync_alone(2, 0);
        let [Action::Send { call, .. }] = &acts[..] else {
            panic!("{acts:?}")
        };
        let copy = ControlResp::Copy {
            fence: 2,
            log: vec![(2, 2)],
            held: 0,
            refused: None,
            ckpt: None,
            acked: 0,
            lists: vec![],
            floor: 0,
            versions: vec![],
            blank: 0,
        };
        let reply = Ok(Answer::Resp(copy));
        let acts = co.step(Event::Answered { call: *call, reply });
        let [Action::Done(Done::Failed(e))] = &acts[..] else {
            panic!("{acts:?}")
        };
        assert!(format!("{e:#}").contains("below the log"), "{e:#}");
    }

    /// Why: a node that answers a catch-up's batch holding less than its end (it took nothing
    /// of it) fails that node's catch-up, as the owner before the engine did, rather than ask
    /// again for ever.
    #[test]
    fn a_node_that_takes_nothing_it_is_sent_fails_its_catch_up() {
        let (mut co, _) = Coordinator::takeover(STREAM, 2, vec![0, 1, 2]);
        co.set(vec![(2, 0)], 1, 1, vec![(0, 1), (1, 1), (2, 0)]);
        let copy = |held| {
            Ok(Answer::Resp(ControlResp::Copy {
                fence: 2,
                log: vec![(2, 0)],
                held,
                refused: None,
                ckpt: None,
                acked: 0,
                lists: vec![],
                floor: 0,
                versions: vec![],
                blank: 0,
            }))
        };
        let call = |acts: &[Action]| match acts {
            [Action::Send { call, .. }] => *call,
            a => panic!("{a:?}"),
        };
        let acts = co.sync_alone(2, 0);
        let acts = co.step(Event::Answered {
            call: call(&acts),
            reply: copy(0),
        });
        let batch = Batch::parse(owner_batch(2, 0, &[b"x".to_vec()])).unwrap();
        let reply = Ok(Answer::Batches(vec![batch]));
        let acts = co.step(Event::Answered {
            call: call(&acts),
            reply,
        });
        let acts = co.step(Event::Answered {
            call: call(&acts),
            reply: copy(0),
        });
        let [Action::Done(Done::Failed(e))] = &acts[..] else {
            panic!("{acts:?}")
        };
        assert!(format!("{e:#}").contains("took nothing"), "{e:#}");
    }

    /// Why: the answers a catch-up and a read can get, each fed by hand: a source with
    /// nothing from where the node holds is asked again (`Probe`, a stale event there changes
    /// nothing) and its call's failure fails the catch-up; a batch the node refuses fails it;
    /// a fetch answered with no batches is an error; and with no node holding the log, a
    /// handoff's look is one.
    #[test]
    fn a_catch_up_and_a_read_fail_on_what_they_cannot_use() {
        let copy = |held, refused| {
            Ok(Answer::Resp(ControlResp::Copy {
                fence: 2,
                log: vec![(2, 0)],
                held,
                refused,
                ckpt: None,
                acked: 0,
                lists: vec![],
                floor: 0,
                versions: vec![],
                blank: 0,
            }))
        };
        let call = |acts: &[Action]| match acts {
            [Action::Send { call, .. }] => *call,
            a => panic!("{a:?}"),
        };
        let failed = |acts: &[Action], what: &str| match acts {
            [Action::Done(Done::Failed(e))] => {
                assert!(format!("{e:#}").contains(what), "{e:#}")
            }
            a => panic!("{a:?}"),
        };
        let fresh = || {
            let (mut co, _) = Coordinator::takeover(STREAM, 2, vec![0, 1, 2]);
            co.set(vec![(2, 0)], 1, 1, vec![(0, 1), (1, 1), (2, 0)]);
            co
        };
        // (the source has nothing from 0; a stale event while it is asked again; its call fails)
        let mut co = fresh();
        let acts = co.sync_alone(2, 0);
        let acts = co.step(Event::Answered {
            call: call(&acts),
            reply: copy(0, None),
        });
        let reply = Ok(Answer::Batches(vec![]));
        let acts = co.step(Event::Answered {
            call: call(&acts),
            reply,
        });
        let probe = call(&acts);
        assert!(co.step(Event::Woke { op: probe.op }).is_empty());
        let reply = Err(anyhow::anyhow!("the source went"));
        failed(
            &co.step(Event::Answered { call: probe, reply }),
            "the source went",
        );
        // (the node refuses the batch it is sent)
        let mut co = fresh();
        let acts = co.sync_alone(2, 0);
        let acts = co.step(Event::Answered {
            call: call(&acts),
            reply: copy(0, None),
        });
        let batch = Batch::parse(owner_batch(2, 0, &[b"x".to_vec()])).unwrap();
        let reply = Ok(Answer::Batches(vec![batch]));
        let acts = co.step(Event::Answered {
            call: call(&acts),
            reply,
        });
        let reply = copy(0, Some(Refused::Fenced(3)));
        failed(
            &co.step(Event::Answered {
                call: call(&acts),
                reply,
            }),
            "fenced",
        );
        // (a read's fetch answered with a node's copy, not batches)
        let mut co = fresh();
        let acts = co.read(0, 1 << 20);
        let reply = copy(1, None);
        failed(
            &co.step(Event::Answered {
                call: call(&acts),
                reply,
            }),
            "unexpected",
        );
        // (no node holds the log)
        let mut co = fresh();
        co.set(vec![(2, 0)], 1, 1, vec![(0, 0), (1, 0), (2, 0)]);
        failed(&co.last_handoff(), "no node holds the log");
        co.set_ckpt(Some(0), None);
        failed(&co.read_checkpoint(), "no node holds the log");
        // (a tell superseded between a catch-up's fetch and its batch: that node is left)
        let mut t = fresh();
        t.set_tell(1);
        let acts = t.tell();
        let [Action::Superseded { op }] = acts[..] else {
            panic!("{acts:?}")
        };
        let mut acts = t.step(Event::Superseded { op, yes: false });
        while let [Action::Send { call, .. }] = acts[..] {
            // (nodes 0 and 1 hold the log; node 2, last, holds nothing)
            let reply = match call.slot {
                0 | 1 => copy(1, None),
                2 => copy(0, None),
                _ => {
                    let batch = Batch::parse(owner_batch(2, 0, &[b"x".to_vec()])).unwrap();
                    Ok(Answer::Batches(vec![batch]))
                }
            };
            acts = t.step(Event::Answered { call, reply });
            if let [Action::Superseded { op }] = acts[..] {
                // (between nodes: not yet; before node 2's batch: superseded)
                let yes = call.slot >= 3;
                acts = t.step(Event::Superseded { op, yes });
            }
        }
        assert!(matches!(acts[..], [Action::Sleep { .. }]), "{acts:?}");
    }

    /// Why: an event for an operation that is not in flight returns nothing, and a
    /// coordinator with no nodes to ask fails its takeover rather than wait.
    #[test]
    fn an_idle_coordinator_takes_no_event() {
        let (mut co, acts) = Coordinator::takeover(STREAM, 1, vec![]);
        assert!(
            matches!(&acts[..], [Action::Done(Done::Failed(_))]),
            "{acts:?}"
        );
        assert!(co.step(Event::Woke { op: 1 }).is_empty());
        let (mut l, acts) = Coordinator::lookup(STREAM, vec![]);
        assert!(
            matches!(&acts[..], [Action::Done(Done::Newer(None))]),
            "{acts:?}"
        );
        assert!(l.step(Event::TimedOut { op: 1 }).is_empty());
    }

    /// Why: every step returns its actions by value, and the host moves each one: an action
    /// that held a coordinator (a tell's copy, 824 bytes) made each step's return a copy of
    /// 1.6 KB, 13% of the coordinator's instructions per append.
    #[test]
    fn an_action_is_small() {
        let n = std::mem::size_of::<Action>();
        assert!(n <= 256, "an action is {n} bytes");
    }

    /// Why: a fetch's answer is kept from the batch that holds `seq` (a read: none that ends
    /// at it) or from the first that starts there (a catch-up), and never past `end`: a peer
    /// that answers more than it was asked for is not believed past it.
    #[test]
    fn a_fetch_keeps_the_batches_from_seq_below_end() {
        let one = |seq| Batch::parse(owner_batch(2, seq, &[b"x".to_vec()])).unwrap();
        let two = |seq| Batch::parse(owner_batch(2, seq, &[b"x".to_vec(), b"y".to_vec()]));
        let firsts = |got: anyhow::Result<Vec<Batch>>| -> Vec<u64> {
            got.unwrap().iter().map(|x| x.id.first_seq).collect()
        };
        let ones = || Ok(Answer::Batches((0..4).map(one).collect()));
        assert_eq!(firsts(Coordinator::fetched(ones(), 1, 3, true)), [1, 2]);
        assert_eq!(firsts(Coordinator::fetched(ones(), 1, 3, false)), [1, 2]);
        let twos = || Ok(Answer::Batches(vec![two(0).unwrap(), two(2).unwrap()]));
        assert_eq!(firsts(Coordinator::fetched(twos(), 1, 4, true)), [0, 2]);
        assert_eq!(firsts(Coordinator::fetched(twos(), 1, 4, false)), [2]);
        assert_eq!(firsts(Coordinator::fetched(twos(), 1, 3, true)), [0]);
    }

    /// Why: a read answers what one wire batch carries (`overfull`): stored batches whole,
    /// until the next would pass its bytes (each event its payload and 14 bytes) or its
    /// count of events, each stored batch counted by its events.
    #[test]
    fn a_read_takes_what_one_wire_batch_carries() {
        let read = |stored: Vec<Bytes>, len| {
            let (mut co, _) = Coordinator::takeover(STREAM, 2, vec![0, 1, 2]);
            co.set(vec![(2, 0)], len, len, vec![(0, len), (1, len), (2, len)]);
            let mut acts = co.read(0, u32::MAX);
            loop {
                let call = match &acts[..] {
                    [Action::Send { call, .. }] => *call,
                    [Action::Done(Done::Events(v))] => return v.len(),
                    a => panic!("{a:?}"),
                };
                let got = stored.iter().map(|b| Batch::parse(b.clone()).unwrap());
                let reply = Ok(Answer::Batches(got.collect()));
                acts = co.step(Event::Answered { call, reply });
            }
        };
        // (four events of 2 MiB: three fit in 8 MiB less 4 KiB, the fourth does not)
        let big = vec![0u8; 2 << 20];
        let stored = (0..4)
            .map(|k| owner_batch(2, k, std::slice::from_ref(&big)))
            .collect();
        assert_eq!(read(stored, 4), 3);
        // (one event, then a batch of the rest of `MAX_EVENTS_PER_BATCH`: one wire batch;
        // one more is past it)
        let max = u64::from(leader0_wire::proto::MAX_EVENTS_PER_BATCH);
        let rest = vec![vec![]; max as usize - 1];
        let stored = vec![
            owner_batch(2, 0, &[vec![]]),
            owner_batch(2, 1, &rest),
            owner_batch(2, max, &[vec![]]),
        ];
        assert_eq!(read(stored, max + 1), max as usize);
    }

    /// Why: a tell's copy asks whether it is superseded before each batch it sends (the
    /// owner itself never asks), and one superseded stops there: a newer tell, or the
    /// owner's drop, is what catches the node up now.
    #[test]
    fn a_tell_asks_before_each_batch_and_a_newer_one_stops_it() {
        let copy = |held| {
            Ok(Answer::Resp(ControlResp::Copy {
                fence: 2,
                log: vec![(2, 0)],
                held,
                refused: None,
                ckpt: None,
                acked: 0,
                lists: vec![],
                floor: 0,
                versions: vec![],
                blank: 0,
            }))
        };
        let call = |acts: &[Action]| match acts {
            [Action::Send { call, .. }] => *call,
            a => panic!("{a:?}"),
        };
        let (mut co, _) = Coordinator::takeover(STREAM, 2, vec![0, 1, 2]);
        co.set(vec![(2, 0)], 1, 1, vec![(0, 1), (1, 1), (2, 0)]);
        let mut tell = co.tell_copy();
        tell.set_tell(1);
        for (c, asks) in [(&mut co, false), (&mut tell, true)] {
            let acts = c.sync_alone(2, 0);
            let reply = copy(0);
            let acts = c.step(Event::Answered {
                call: call(&acts),
                reply,
            });
            let batch = Batch::parse(owner_batch(2, 0, &[b"x".to_vec()])).unwrap();
            let reply = Ok(Answer::Batches(vec![batch]));
            let acts = c.step(Event::Answered {
                call: call(&acts),
                reply,
            });
            if !asks {
                call(&acts);
                continue;
            }
            let [Action::Superseded { op }] = &acts[..] else {
                panic!("{acts:?}")
            };
            let acts = c.step(Event::Superseded { op: *op, yes: true });
            let [Action::Done(Done::Failed(e))] = &acts[..] else {
                panic!("{acts:?}")
            };
            assert!(format!("{e:#}").contains("a newer tell"), "{e:#}");
        }
    }
}

/// Measures (run by hand, `--ignored`): the old owner's cost against the new host's and
/// engine's over the same simulated nodes, no faults. `BENCH_SIDE` old or new (default new),
/// `BENCH_N` the appends (default 3,000), `BENCH_BEHIND`: node 2 is down for the appends and
/// back for a claim, which catches it up (the claim's time is printed).
#[test]
#[ignore]
fn bench_the_coordinator() {
    let new = std::env::var("BENCH_SIDE").map_or(true, |s| s != "old");
    let n: u64 = std::env::var("BENCH_N").map_or(3000, |s| s.parse().unwrap());
    let behind = std::env::var("BENCH_BEHIND").is_ok();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    rt.block_on(async move {
        let sim = Sim::new(0, 0, 3);
        sim.quiet.store(true, std::sync::atomic::Ordering::Relaxed);
        let net: Arc<dyn Net> = sim.clone();
        let mesh = Mesh::<Edition>::sim(vec![0, 1, 2], net);
        let mesh = move || mesh.clone();
        let (owners, old) = (Owners::<Edition>::default(), reference::Owners::default());
        let ask = |req: OwnerReq, tail: Bytes| async {
            let body = match new {
                true => owner::serve_with(&owners, &mesh, req, tail).await,
                false => reference::serve(&old, &mesh, req, tail).await,
            };
            decode_owner::<OwnerResp>(&body).unwrap().0
        };
        let claim = |epoch| OwnerReq::Claim {
            stream: STREAM.into(),
            epoch,
        };
        ask(claim(1), Bytes::new()).await;
        if behind {
            sim.nodes.lock().unwrap()[2].down = true;
        }
        let started = crate::clock::now();
        for seq in 0..n {
            let req = OwnerReq::Append {
                stream: STREAM.into(),
                epoch: 1,
                expect: Some(seq),
                ckpt: false,
                told: false,
            };
            let r = ask(req, owner_batch(1, seq, &[vec![7u8; 100]])).await;
            assert!(matches!(r, OwnerResp::Stored { .. }), "{r:?}");
            // (the tell after it runs out, as between a client's appends)
            tokio::task::yield_now().await;
        }
        println!("appends {n}: {:?}", crate::clock::now() - started);
        if behind {
            sim.nodes.lock().unwrap()[2].down = false;
            let started = crate::clock::now();
            let r = ask(claim(2), Bytes::new()).await;
            assert!(matches!(r, OwnerResp::Claimed { .. }), "{r:?}");
            println!("claim catching up {n}: {:?}", crate::clock::now() - started);
            assert!(
                sim.state()[2].contains(&format!("held {n}")),
                "{:?}",
                sim.state()[2]
            );
        }
    });
}

/// The allocations of `n` serial appends (after a warm-up) and of the claim that then catches
/// up a node that missed them, by the old owner (`new` false) or the host and engine, over the
/// same simulated nodes, with no faults and no request log.
fn allocations(new: bool, n: u64) -> (u64, u64) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    rt.block_on(async move {
        let sim = Sim::new(0, 0, 3);
        sim.quiet.store(true, std::sync::atomic::Ordering::Relaxed);
        let net: Arc<dyn Net> = sim.clone();
        let mesh = Mesh::<Edition>::sim(vec![0, 1, 2], net);
        let mesh = move || mesh.clone();
        let (owners, old) = (Owners::<Edition>::default(), reference::Owners::default());
        let ask = |req: OwnerReq, tail: Bytes| async {
            let body = match new {
                true => owner::serve_with(&owners, &mesh, req, tail).await,
                false => reference::serve(&old, &mesh, req, tail).await,
            };
            decode_owner::<OwnerResp>(&body).unwrap().0
        };
        let claim = |epoch| OwnerReq::Claim {
            stream: STREAM.into(),
            epoch,
        };
        let append = |seq| {
            let req = OwnerReq::Append {
                stream: STREAM.into(),
                epoch: 1,
                expect: Some(seq),
                ckpt: false,
                told: false,
            };
            (req, owner_batch(1, seq, &[vec![7u8; 100]]))
        };
        let count = std::sync::atomic::AtomicU64::new(0);
        let counted = |c: u64| count.fetch_add(c, std::sync::atomic::Ordering::Relaxed);
        ask(claim(1), Bytes::new()).await;
        for seq in 0..5 {
            let (req, tail) = append(seq);
            ask(req, tail).await;
            tokio::task::yield_now().await;
        }
        sim.nodes.lock().unwrap()[2].down = true;
        for seq in 5..5 + n {
            let (req, tail) = append(seq);
            let before = crate::allocs::count();
            let r = ask(req, tail).await;
            // (the tell after it runs out, as between a client's appends)
            for _ in 0..20 {
                tokio::task::yield_now().await;
            }
            counted(crate::allocs::count() - before);
            assert!(matches!(r, OwnerResp::Stored { .. }), "{r:?}");
        }
        let appends = count.swap(0, std::sync::atomic::Ordering::Relaxed);
        sim.nodes.lock().unwrap()[2].down = false;
        let before = crate::allocs::count();
        let r = ask(claim(2), Bytes::new()).await;
        let claim = crate::allocs::count() - before;
        assert!(matches!(r, OwnerResp::Claimed { .. }), "{r:?}");
        (appends, claim)
    })
}

/// Why (review): the engine's actions and the host's loop allocated on every step, about a
/// fifth more per healthy append than the owner before them (24,266 against 20,066 over 200
/// appends here, the simulated nodes' own included): an append, its tell and a catch-up
/// allocate no more than they did.
#[test]
fn an_append_and_a_catch_up_allocate_no_more_than_before() {
    let (old, new) = (allocations(false, 200), allocations(true, 200));
    assert!(new.0 <= old.0, "appends: {} against {}", new.0, old.0);
    assert!(new.1 <= old.1, "catch-up: {} against {}", new.1, old.1);
}
