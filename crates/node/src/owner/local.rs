//! An owned stream's owner on one node alone (crates/models/src/owned_local.rs, `OwnedLocal`):
//! the node's own copy (`owned::Copy`, through `LocalNode::owned_control`) is the whole of the
//! stream's ownership, and the owner asks it directly, with no coordinator, no other node and
//! no majority. A node of a cluster serves its owners the way its cluster's layer supplies
//! (`Ext::owner`); a node with none, the one-node binary, serves them here.
//!
//! The model's actions, and the code each is:
//! - `Promise(e, r)`: `Local::promise` (`Control::Promise`: `Copy::promise`, durable before it
//!   answers, model rule `fence_durable`; refused at or below the fence, rule
//!   `refuse_at_fence`, and below the delete floor, rule `delete_floor`) and `Local::adopt`
//!   (the copy's runs cut where it holds them, then this owner's, taken by a `Control::Own`).
//! - `Answer(e, r)`: `Local::serve_` answering the claim `Claimed`.
//! - `Store(e, r, skip)`: `Claim::append`: at the claim's length alone (rule `dense`:
//!   `decide::expect_matches`, `decide::owner_batch_matches`), then a `Control::Own` with the
//!   batch, which the copy refuses below its fence or floor (`Copy::accept`).
//! - `Ack(e, r)`: `Claim::append`'s answer, after a `Control::Own` that tells the copy the
//!   batch is acknowledged (its readers read it).
//! - `Crash`: the node restarts: `Local`'s claims are in RAM alone (rule `no_resume` of
//!   `OwnerRpc`: a request of a claim it holds no more is answered `reclaim` or `fenced`).
//! - `Delete`: `LocalNode::delete_stream` (`Store::floor`).
//!
//! Its model test against a reference that takes the same steps: `model_local` below.

use super::answer_of;
use crate::addon::Addon;
use crate::node::LocalNode;
use crate::owned::decide;
use crate::owner::Copy as Snapshot;
use anyhow::{Result, bail};
use bytes::Bytes;
use leader0_wire::owned::ControlEvent;
use leader0_wire::proto::{
    Batch, Control, ControlResp, Frame, LogId, OWNER, OwnerCode, OwnerReq, OwnerResp, encode_owner,
};
use std::collections::HashMap;
use std::sync::Arc;

/// The claims this node holds, by stream and epoch (a superseded one too: it reads its log,
/// and the copy refuses its appends). Limitation: `MOST` of them, the idle ones past it
/// forgotten (their clients claim again), as `Owners` holds a cluster node's.
pub struct Local {
    held: parking_lot::Mutex<HashMap<(String, u64), Pen>>,
    most: usize,
    forks: super::Copying,
}

type Pen = Arc<tokio::sync::Mutex<Claim>>;

/// Claims a node holds at most before it forgets idle ones.
const MOST: usize = 4096;

impl Default for Local {
    fn default() -> Local {
        Local {
            held: Default::default(),
            most: MOST,
            forks: Default::default(),
        }
    }
}

/// One claim of a stream: its epoch, its log (runs of (owner epoch, first sequence number):
/// the copy's cut where it held it, then this owner's), the number its next event takes, and
/// the stream's latest checkpoint it knows.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Claim {
    pub(crate) stream: String,
    pub(crate) epoch: u64,
    pub(crate) log: Vec<(u64, u64)>,
    pub(crate) len: u64,
    pub(crate) ckpt: Option<u64>,
    /// An append's outcome is not known: the claim takes no other (its client claims again).
    pub(crate) poisoned: bool,
}

fn refusal(code: OwnerCode, at: u64, why: impl Into<String>) -> OwnerResp {
    OwnerResp::Refused {
        code,
        at,
        why: why.into(),
    }
}

/// The copy's answer to an owner's request: how far it holds the log, its runs, checkpoint
/// and delete floor.
struct Answered {
    held: u64,
    log: Vec<(u64, u64)>,
    ckpt: Option<u64>,
    floor: u64,
}

/// The fence and delete floor a copy's answer names (one that promises nothing).
fn fence_floor(r: ControlResp) -> Result<(u64, u64)> {
    match r {
        ControlResp::Copy { fence, floor, .. } => Ok((fence, floor)),
        r => bail!("unexpected {r:?}"),
    }
}

/// The copy's answer to an owner's request, its refusal as an error (`Refused`).
fn copy_of(r: ControlResp) -> Result<Answered> {
    match r {
        ControlResp::Copy {
            held,
            log,
            refused: None,
            ckpt,
            floor,
            ..
        } => Ok(Answered {
            held,
            log,
            ckpt,
            floor,
        }),
        ControlResp::Copy {
            refused: Some(r), ..
        } => Err(r.into()),
        r => bail!("unexpected {r:?}"),
    }
}

impl Local {
    /// Answers an owned stream's request on this node (`Kind::Owner`): its answer, then the
    /// tail (a read's batch). `tail`: an append's batch.
    pub async fn serve<A: Addon>(node: &Arc<LocalNode<A>>, req: OwnerReq, tail: Bytes) -> Bytes {
        let (head, tail) = match node.owner_local.serve_(node, req, tail).await {
            Ok(r) => r,
            Err(e) => (answer_of::<A>(&e), Bytes::new()),
        };
        encode_owner(&head, &tail)
    }

    fn get(&self, stream: &str, epoch: u64) -> Option<Pen> {
        self.held.lock().get(&(stream.into(), epoch)).cloned()
    }

    /// Holds `claim`; past `most`, the claims no request holds are forgotten.
    fn claimed(&self, claim: Claim) {
        let mut held = self.held.lock();
        if held.len() >= self.most {
            held.retain(|_, c| Arc::strong_count(c) > 1);
        }
        let key = (claim.stream.clone(), claim.epoch);
        held.insert(key, Arc::new(tokio::sync::Mutex::new(claim)));
    }

    /// The claim of `stream` at `epoch` failed (refused, or its outcome unknown): its client
    /// claims again.
    fn failed(&self, stream: &str, epoch: u64) {
        self.held.lock().remove(&(stream.into(), epoch));
    }

    /// The copy's promise to the owner of `epoch` (the model's `Promise`): durable before it
    /// answers, refused at or below its fence or below its delete floor. The claim it makes,
    /// not yet the copy's log (`adopt`).
    pub(crate) async fn promise<A: Addon>(
        node: &Arc<LocalNode<A>>,
        stream: &str,
        epoch: u64,
    ) -> Result<Claim> {
        let promise = Control::Promise {
            stream: stream.into(),
            epoch,
        };
        // (a copy's runs are a log from 0: `Copy::decode`, `is_log`)
        let a = copy_of(node.owned_control(promise).await?)?;
        let copy = Snapshot {
            node: 0,
            log: a.log,
            held: a.held,
            ckpt: a.ckpt,
        };
        // (the copy's runs above the floor, cut where it holds them, then this owner's)
        let adopted = decide::adopt(&[copy], a.floor, epoch);
        Ok(Claim {
            stream: stream.into(),
            epoch,
            log: adopted.log,
            len: adopted.len,
            ckpt: adopted.ckpt,
            poisoned: false,
        })
    }

    /// The copy takes the claim's log as its own, all of it acknowledged: then the claim is
    /// answered.
    pub(crate) async fn adopt<A: Addon>(node: &Arc<LocalNode<A>>, claim: &Claim) -> Result<()> {
        let held = claim.own(node, None).await?;
        anyhow::ensure!(
            held >= claim.len,
            "the copy holds the log to {held}, not to {}",
            claim.len
        );
        Ok(())
    }

    /// A claim of `stream` at `epoch`: `promise`, then `adopt`.
    pub(crate) async fn claim<A: Addon>(
        node: &Arc<LocalNode<A>>,
        stream: &str,
        epoch: u64,
    ) -> Result<Claim> {
        let c = Local::promise(node, stream, epoch).await?;
        Local::adopt(node, &c).await?;
        Ok(c)
    }

    /// The copy's fence and delete floor (`Control::Owned`, which promises nothing).
    async fn newest<A: Addon>(node: &Arc<LocalNode<A>>, stream: &str) -> Result<(u64, u64)> {
        let owned = Control::Owned {
            stream: stream.into(),
        };
        fence_floor(node.owned_control(owned).await?)
    }

    async fn serve_<A: Addon>(
        &self,
        node: &Arc<LocalNode<A>>,
        req: OwnerReq,
        tail: Bytes,
    ) -> Result<(OwnerResp, Bytes)> {
        let (stream, epoch) = match &req {
            OwnerReq::Claim { stream, epoch } => {
                let c = Local::claim(node, stream, *epoch).await?;
                let at = OwnerResp::Claimed {
                    epoch: *epoch,
                    len: c.len,
                    ckpt: c.ckpt,
                };
                self.claimed(c);
                return Ok((at, Bytes::new()));
            }
            OwnerReq::Peer { .. } => {
                bail!("a peer's request is a node's (`LocalNode::serve_write`)")
            }
            OwnerReq::Fork {
                from,
                at,
                to,
                epoch,
            } => {
                let host = Alone(node.clone());
                let (at, c) = (self.forks)
                    .fork::<A, _>(&host, (from, *at), (to, *epoch))
                    .await?;
                if let Some(c) = c {
                    self.claimed(c);
                }
                return Ok((at, Bytes::new()));
            }
            OwnerReq::Append { stream, epoch, .. }
            | OwnerReq::Read { stream, epoch, .. }
            | OwnerReq::Control { stream, epoch }
            | OwnerReq::Current { stream, epoch, .. } => (stream.clone(), *epoch),
        };
        // (held by none here, a restart since among the reasons: fenced if the copy promised a
        // newer owner, deleted if the stream is deleted above it, else claim again; never
        // rebuilt, OwnerRpc rule `no_resume`)
        let Some(pen) = self.get(&stream, epoch) else {
            let newest = Local::newest(node, &stream).await.ok();
            let (code, at, why) = match decide::missing_owner(epoch, newest) {
                decide::MissingOwner::Deleted(f) => (
                    OwnerCode::Deleted,
                    f,
                    "the stream is deleted above the claim",
                ),
                decide::MissingOwner::Fenced(f) => {
                    (OwnerCode::Fenced, f, "a newer claim took the stream over")
                }
                decide::MissingOwner::Reclaim => (
                    OwnerCode::Reclaim,
                    0,
                    "this node holds no owner of the claim's epoch: claim again",
                ),
            };
            return Ok((refusal(code, at, why), Bytes::new()));
        };
        let mut c = pen.lock().await;
        // (a claim a delete ended reads nothing of the stream named again: refused as its next
        // append is, model rule `delete_floor`)
        let floor = node.store.floor(&stream);
        if floor > epoch && matches!(req, OwnerReq::Read { .. } | OwnerReq::Control { .. }) {
            let why = "the stream is deleted above the claim";
            return Ok((refusal(OwnerCode::Deleted, floor, why), Bytes::new()));
        }
        match req {
            OwnerReq::Append {
                expect, ckpt, told, ..
            } => {
                // (rule `dense`: at the claim's length, the number its client expects)
                if !decide::expect_matches(expect, c.len) {
                    let why = format!("the owner's next sequence number is {}", c.len);
                    return Ok((refusal(OwnerCode::SeqMismatch, c.len, why), Bytes::new()));
                }
                let b = Batch::parse(tail.clone())?;
                let (log, first) = (&b.id.log, b.id.first_seq);
                if !decide::owner_batch_matches(&c.stream, c.epoch, c.len, log, first) {
                    let why = format!("not a batch of this owner's log at {}", c.len);
                    return Ok((refusal(OwnerCode::Malformed, 0, why), Bytes::new()));
                }
                match c.append(node, &tail, b.end_seq(), (ckpt, told)).await {
                    Ok(seq) => Ok((OwnerResp::Stored { seq }, Bytes::new())),
                    Err(e) => {
                        drop(c);
                        self.failed(&stream, epoch);
                        Err(e)
                    }
                }
            }
            OwnerReq::Read {
                from, max_bytes, ..
            } => {
                let events = c.read(node, from, max_bytes).await?;
                let log = LogId {
                    stream: stream.clone(),
                    writer: OWNER.into(),
                    epoch,
                };
                let tail = match events.first() {
                    None => Bytes::new(),
                    Some(e) => {
                        let ev: Vec<(u64, &[u8])> = events.iter().map(|e| (0, &e.1[..])).collect();
                        Batch::encode(&log, e.0, &ev)?
                    }
                };
                Ok((OwnerResp::Events, tail))
            }
            OwnerReq::Current { told, .. } => {
                // (`told`: what the claim acknowledged is told the copy before the answer, a
                // mark an append left to the background among it: a reader that asks next
                // reads it, F1-1. What the telling comes to is not the look's)
                if told {
                    c.telling(node).await;
                }
                let (fence, floor) = Local::newest(node, &stream).await?;
                let owns = !c.poisoned && decide::current(epoch, &[(0, fence, floor)]);
                Ok((OwnerResp::Current { owns }, Bytes::new()))
            }
            // (`Control`: a claim, a fork and a peer's are answered above)
            _ => {
                let ckpt = c.read_checkpoint(node).await?;
                let handoff = c.last_handoff(node).await?;
                Ok((OwnerResp::Control { ckpt, handoff }, Bytes::new()))
            }
        }
    }
}

/// The batches of owner log `epoch` of `stream` the node holds from the one that holds `seq`,
/// through `end` at most (`Control::FetchLog`).
async fn fetch<A: Addon>(
    node: &Arc<LocalNode<A>>,
    stream: &str,
    (epoch, seq, end): (u64, u64, u64),
    max_bytes: u32,
) -> Result<Vec<Batch>> {
    let c = Control::FetchLog {
        log: LogId {
            stream: stream.into(),
            writer: OWNER.into(),
            epoch,
        },
        from_seq: seq,
        max_bytes,
        times: false,
        end: Some(end),
    };
    // (`batches`: its refusal in its own words, if not batches)
    let got = super::batches(&node.owner_call(node.cfg.id, c).await?)?;
    Ok(got
        .into_iter()
        .filter(|x| x.end_seq() > seq && x.end_seq() <= end)
        .collect())
}

/// The owners of a node alone, as a fork's copier asks them: its own copy, and its claims.
pub struct Alone<A: Addon>(pub(crate) Arc<LocalNode<A>>);

impl<A: Addon> super::ForkHost for Alone<A> {
    type Owner = Claim;
    async fn copies(&self, stream: &str) -> Result<Vec<Snapshot>> {
        let owned = Control::Owned {
            stream: stream.into(),
        };
        let a = copy_of(self.0.owned_control(owned).await?)?;
        Ok(vec![Snapshot {
            node: 0,
            log: a.log,
            held: a.held,
            ckpt: a.ckpt,
        }])
    }
    async fn fetch_log(
        &self,
        _: usize,
        stream: &str,
        run: (u64, u64, u64),
        max_bytes: u32,
    ) -> Result<Vec<Batch>> {
        // (from the first batch that starts at `seq` or past it: `owner::fetch_log`)
        let got = fetch(&self.0, stream, run, max_bytes).await?;
        Ok((got.into_iter())
            .filter(|x| x.id.first_seq >= run.1)
            .collect())
    }
    async fn read(&self, c: &Control) -> Result<Frame> {
        self.0.owner_read(c.clone()).await
    }
    async fn takeover(&self, stream: &str, epoch: u64) -> Result<Claim> {
        Local::claim(&self.0, stream, epoch).await
    }
    async fn append(&self, c: &mut Claim, events: &[(u64, &[u8])]) -> Result<u64> {
        let log = LogId {
            stream: c.stream.clone(),
            writer: OWNER.into(),
            epoch: c.epoch,
        };
        let b = Batch::encode(&log, c.len, events)?;
        let end = c.len + events.len() as u64;
        c.append(&self.0, &b, end, (false, false)).await
    }
    fn next_seq(&self, c: &Claim) -> u64 {
        c.len
    }
}

impl Claim {
    /// The claim's log told the copy (`Control::Own`), with `batch` if one, its mark at the
    /// claim's length: how far the copy then holds the log. A refusal is `Refused`.
    async fn own<A: Addon>(&self, node: &Arc<LocalNode<A>>, batch: Option<Vec<u8>>) -> Result<u64> {
        Ok(copy_of(node.owned_control(self.own_req(batch)).await?)?.held)
    }

    /// The copy told what the claim knows acknowledged (`Control::Own` with no batch): a
    /// future that holds nothing of the claim, so it runs in the background or before an
    /// answer. What it comes to is logged, not answered: no answer waits on it.
    fn telling<A: Addon>(&self, node: &Arc<LocalNode<A>>) -> impl Future<Output = ()> + use<A> {
        let (tell, node) = (self.own_req(None), node.clone());
        async move {
            if let Err(e) = node.owned_control(tell).await.and_then(copy_of) {
                tracing::debug!("an owner's mark not told: {e:#}");
            }
        }
    }

    /// The claim's `Control::Own`, with `batch` if one.
    fn own_req(&self, batch: Option<Vec<u8>>) -> Control {
        Control::Own {
            stream: self.stream.clone(),
            epoch: self.epoch,
            log: self.log.clone(),
            batch,
            gone: 0,
            acked: self.len,
            ckpt: self.ckpt,
        }
    }

    /// Appends `b`, a batch of this claim's log at its length through `end` (`serve_` checks
    /// it is): stored once the copy holds the log through it. Refused (`Refused`) if the copy
    /// refused it: a newer claim, or a delete. Any other failure is an outcome not known: the
    /// claim takes no other append. Then the copy is told the batch is acknowledged (its
    /// readers read it, F1-1): before the answer if `told`, else in the background, as the
    /// coordinator tells its nodes (one durable write before the answer, not two); the next
    /// request carries the mark too. What the telling comes to is not the append's: the
    /// batch is durable, and on the log of a claim that came between (OwnedLocal's `Ack` after
    /// a newer `Answer`).
    pub(crate) async fn append<A: Addon>(
        &mut self,
        node: &Arc<LocalNode<A>>,
        b: &Bytes,
        end: u64,
        (ckpt, told): (bool, bool),
    ) -> Result<u64> {
        self.append_with(node, b, end, (ckpt, told), async {}).await
    }

    /// `append`, with `between` run once the batch is stored and before its mark is told (a
    /// test's newer claim).
    async fn append_with<A: Addon>(
        &mut self,
        node: &Arc<LocalNode<A>>,
        b: &Bytes,
        end: u64,
        (ckpt, told): (bool, bool),
        between: impl std::future::Future<Output = ()>,
    ) -> Result<u64> {
        if self.poisoned {
            bail!("an earlier append's outcome is unknown: take over again");
        }
        let seq = self.len;
        self.poisoned = true;
        let held = self.own(node, Some(b.to_vec())).await?;
        anyhow::ensure!(held >= end, "the copy took nothing at {seq}");
        (self.len, self.poisoned) = (end, false);
        if ckpt {
            self.ckpt = Some(seq);
        }
        between.await;
        let telling = self.telling(node);
        match told {
            true => telling.await,
            false => drop(tokio::spawn(telling)),
        }
        Ok(seq)
    }

    /// The log's events from sequence number `from`, at most about `max_bytes` of them and
    /// what one wire batch carries (`decide::overfull`), as (sequence number, payload).
    pub(crate) async fn read<A: Addon>(
        &self,
        node: &Arc<LocalNode<A>>,
        from: u64,
        max_bytes: u32,
    ) -> Result<Vec<(u64, Bytes)>> {
        let (mut out, mut bytes, mut count, mut seq) = (vec![], 0u64, 0u64, from);
        while seq < self.len {
            let (epoch, end) = decide::fetch_bound(&self.log, self.len, seq)?;
            let got = fetch(node, &self.stream, (epoch, seq, end), max_bytes).await?;
            anyhow::ensure!(!got.is_empty(), "the node holds nothing at {seq}");
            let mut full = false;
            for b in got {
                // (as the answer carries it: a format-3 batch's cost, a stored batch whole)
                let cost: u64 = b.events().map(|e| e.payload.len() as u64 + 14).sum();
                let n = b.end_seq() - b.id.first_seq;
                if decide::overfull(bytes, count, cost, n) {
                    full = true;
                    break;
                }
                (bytes, count) = (bytes + cost, count + n);
                for (k, e) in b.events().enumerate() {
                    let at = b.id.first_seq + k as u64;
                    if at >= from {
                        out.push((at, e.payload));
                    }
                }
                seq = b.end_seq();
            }
            if full || bytes >= u64::from(max_bytes) {
                break;
            }
        }
        Ok(out)
    }

    /// The stream's latest checkpoint the claim knows, read: (sequence number, its state).
    async fn read_checkpoint<A: Addon>(
        &self,
        node: &Arc<LocalNode<A>>,
    ) -> Result<Option<(u64, serde_json::Value)>> {
        let Some(k) = self.ckpt else {
            return Ok(None);
        };
        let got = self.read(node, k, 1).await?;
        match got.first().and_then(|e| ControlEvent::parse(&e.1)) {
            Some(ControlEvent::Checkpoint { state }) => Ok(Some((k, state))),
            _ => bail!("no checkpoint at {k}"),
        }
    }

    /// The stream's last event if it is a handoff: (sequence number, from, to, note).
    async fn last_handoff<A: Addon>(
        &self,
        node: &Arc<LocalNode<A>>,
    ) -> Result<Option<(u64, u64, String, String)>> {
        let Some(last) = self.len.checked_sub(1) else {
            return Ok(None);
        };
        // (retention may have taken it: then no handoff is the last word)
        let (epoch, end) = decide::fetch_bound(&self.log, self.len, last)?;
        let got = fetch(node, &self.stream, (epoch, last, end), 1).await?;
        let e = (got.iter())
            .flat_map(|b| (b.id.first_seq..).zip(b.events()))
            .find(|e| e.0 == last);
        Ok(match e.and_then(|e| ControlEvent::parse(&e.1.payload)) {
            Some(ControlEvent::Handoff { from, to, note }) => Some((last, from, to, note)),
            _ => None,
        })
    }
}

#[cfg(test)]
mod model_local;
