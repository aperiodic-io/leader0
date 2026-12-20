//! Owned streams (Enterprise): one owner per stream gives its events dense sequence numbers,
//! and an owner that takes over fences the one it supersedes, which stops at its next batch.
//!
//! The owner runs on a node (complexity audit S5): `Owner` asks one node of the cluster for
//! each operation (`Kind::Owner`), and that node runs the owned protocol with the stream's
//! nodes for it (`leader0_node::owner`; crates/models/src/owner_rpc.rs). The node holds the
//! owner under its claim's epoch: one that restarted, or another node, holds none, and answers
//! `reclaim`: the caller takes over again (`Client::own`), which fences the old claim.

use crate::Error;
use crate::mesh::{MeshClient, NotSent};
use crate::proto::{
    Batch, Kind, LogId, OWNER, OwnerCode, OwnerReq, OwnerResp, Refused, decode_owner, encode_owner,
};
use anyhow::{Context, Result, bail};
use bytes::Bytes;
use std::future::Future;
use std::sync::Arc;

pub use leader0_wire::owned::ControlEvent;

/// The longest `Owner::told` waits for the nodes to answer (the node waits it).
pub const TOLD_WAIT: std::time::Duration = std::time::Duration::from_millis(500);

/// The stream's owner, at one epoch, on the node `node` runs it.
pub struct Owner {
    mc: Arc<MeshClient>,
    node: usize,
    stream: String,
    epoch: u64,
    len: u64,
    ckpt: Option<u64>,
    /// An append's outcome is unknown: the owner takes no other until it takes over again.
    poisoned: bool,
}

/// The coordinator's answer to `req` (with `tail`, an append's batch), on node `node`: its
/// head and tail, or its refusal as an error (`Refused` for a node's refusal at a majority,
/// `OwnerAnswer` for any other).
async fn ask(
    mc: &MeshClient,
    node: usize,
    req: &OwnerReq,
    tail: &[u8],
) -> Result<(OwnerResp, Bytes)> {
    let body = encode_owner(req, tail);
    let f = match mc.call(node, Kind::Owner, body.clone()).await {
        // (its node down: the next that takes the dial holds no owner of the claim, and says
        // whether a newer claim fenced it, or to claim again; nothing is stored)
        Err(e) if e.downcast_ref::<NotSent>().is_some() => {
            let next = (node + 1) % mc.node_count();
            crate::rpc::RpcClient::answer(mc.once(next, Kind::Owner, body).await?.1)?
        }
        f => f?,
    };
    anyhow::ensure!(f.kind == Kind::Owner, "unexpected {:?}", f.kind);
    let (head, tail) = decode_owner(&f.body)?;
    Ok((refusal(head)?, tail))
}

/// `Client::own`: a takeover at the clock's epoch through node `start`. A claim no node
/// answered (its node gone mid-claim) is claimed again, newer: a newer claim fences whatever
/// the lost one did (crates/models/src/owner_rpc.rs, `Claim`); a node's answer is the answer.
pub(crate) async fn own(mc: Arc<MeshClient>, start: usize, stream: &str) -> Result<Owner> {
    let mut tries = mc.node_count();
    let mut fenced = false;
    let mut epoch = crate::clock::epoch_nanos();
    loop {
        match Owner::takeover_(mc.clone(), start, stream, epoch).await {
            Err(e) if tries > 1 && !answered(&e) => {
                tries -= 1;
                epoch = crate::clock::epoch_nanos().max(epoch + 1);
            }
            // Refused Fenced(f): a node refuses a claim exactly when its epoch is at or below
            // the fence, so `f` is at or above the epoch claimed. An owner whose clock ran ahead
            // fenced the nodes past what this clock reads, or one claimed at about the same
            // moment: the later claim takes the stream over whatever the clocks say, as any
            // takeover does. Once, past the fence (the OwnedClockAhead model in crates/models/
            // src/owned.rs, `past_fence`); a second refusal is the answer. (An answer naming a
            // fence below the epoch claimed, which a node does not say, is not claimed past.)
            Err(e) if !fenced && fenced_above(&e, epoch).is_some() => {
                fenced = true;
                let at = fenced_above(&e, epoch).unwrap_or_default();
                epoch = next_claim(crate::clock::epoch_nanos(), at);
            }
            r => return r,
        }
    }
}

/// The fence `e` names, if it is a `Refused::Fenced` above `epoch`, the epoch claimed.
fn fenced_above(e: &anyhow::Error, epoch: u64) -> Option<u64> {
    match e.downcast_ref::<Refused>() {
        Some(Refused::Fenced(f)) if *f >= epoch => Some(*f),
        _ => None,
    }
}

/// The epoch of a claim after a refusal naming `fence`: above it, and at least the clock's.
fn next_claim(now: u64, fence: u64) -> u64 {
    now.max(fence.saturating_add(1))
}

/// `e` is a node's answer (a refusal, or the coordinator's), not a request no node answered.
fn answered(e: &anyhow::Error) -> bool {
    e.downcast_ref::<Refused>().is_some() || e.downcast_ref::<OwnerAnswer>().is_some()
}

/// A coordinator's answer that is not a node's refusal: `reclaim` (claim
/// again), `seq_mismatch` (the owner's next number, `at`), `unknown` (the outcome is not
/// known).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OwnerAnswer(pub OwnerCode, pub u64);

impl std::fmt::Display for OwnerAnswer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:?} ({})", self.0, self.1)
    }
}

impl std::error::Error for OwnerAnswer {}

/// An append's answer: the sequence number it was stored at, or why not and whether its
/// outcome is not known (sent and not answered, or answered unknown:
/// `Error::outcome_unknown`). A refusal stored nothing: the claim is over, its owner refused
/// or gone.
fn stored(r: Result<(OwnerResp, Bytes)>) -> std::result::Result<u64, (anyhow::Error, bool)> {
    match r {
        Ok((OwnerResp::Stored { seq }, _)) => Ok(seq),
        // (an answer of another kind: its outcome is not known, said as it is)
        Ok((r, _)) => Err((anyhow::anyhow!("unexpected {r:?}"), true)),
        Err(e) => {
            let code = e.downcast_ref::<OwnerAnswer>().map(|a| a.0);
            let unknown = code.is_none_or(|c| c == OwnerCode::Unknown);
            let unknown = unknown && e.downcast_ref::<Refused>().is_none();
            Err(match unknown {
                true => (crate::OutcomeUnknown::append(format!("{e:#}")).into(), true),
                false => (e, false),
            })
        }
    }
}

impl Owner {
    /// Takes the stream over at `epoch`, above every owner before it (a clock in nanoseconds
    /// is: `Client::own`), on the first node from `node` that takes the dial: a majority of
    /// the stream's nodes must promise, and hold the owner's log before it returns. Refused
    /// (`Refused::Fenced`) if a majority promised a newer owner, and `Refused::Deleted` if the
    /// stream is deleted below `epoch`.
    #[cfg(feature = "wire")]
    pub async fn takeover(mc: Arc<MeshClient>, stream: &str, epoch: u64) -> crate::Result<Owner> {
        let node =
            (xxhash_rust::xxh3::xxh3_64(stream.as_bytes()) % mc.node_count() as u64) as usize;
        Self::takeover_(mc, node, stream, epoch)
            .await
            .map_err(Error)
    }

    /// `takeover`, run by node `node` (the first from it that takes the dial): a test's,
    /// which picks the node it keeps up.
    #[cfg(feature = "wire")]
    #[doc(hidden)]
    pub async fn takeover_on(
        mc: Arc<MeshClient>,
        node: usize,
        stream: &str,
        epoch: u64,
    ) -> crate::Result<Owner> {
        Self::takeover_(mc, node, stream, epoch)
            .await
            .map_err(Error)
    }

    pub(crate) async fn takeover_(
        mc: Arc<MeshClient>,
        node: usize,
        stream: &str,
        epoch: u64,
    ) -> Result<Owner> {
        let req = OwnerReq::Claim {
            stream: stream.into(),
            epoch,
        };
        let (node, f) = mc.once(node, Kind::Owner, encode_owner(&req, &[])).await?;
        let f = crate::rpc::RpcClient::answer(f)?;
        anyhow::ensure!(f.kind == Kind::Owner, "unexpected {:?}", f.kind);
        let (head, _): (OwnerResp, Bytes) = decode_owner(&f.body)?;
        let (len, ckpt) = match refusal(head)? {
            OwnerResp::Claimed { len, ckpt, .. } => (len, ckpt),
            r => bail!("unexpected {r:?}"),
        };
        Ok(Owner::held(mc, node, stream, epoch, len, ckpt))
    }

    /// The owner node `node` holds of `stream` at `epoch`, `len` events long, with its last
    /// checkpoint `ckpt` (a crate built on this one makes one from its own request's answer).
    #[doc(hidden)]
    pub fn held(
        mc: Arc<MeshClient>,
        node: usize,
        stream: &str,
        epoch: u64,
        len: u64,
        ckpt: Option<u64>,
    ) -> Owner {
        Owner {
            mc,
            node,
            stream: stream.into(),
            epoch,
            len,
            ckpt,
            poisoned: false,
        }
    }

    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    /// Whether this owner still holds the stream, as its nodes answer a read that promises
    /// nothing: a majority answers, none promised a newer owner, and none deleted the stream
    /// above this owner. Asking writes nothing and fences no one.
    pub async fn current(&self) -> crate::Result<bool> {
        self.current_(false).await.map_err(Error)
    }

    async fn current_(&self, told: bool) -> Result<bool> {
        let req = OwnerReq::Current {
            stream: self.stream.clone(),
            epoch: self.epoch,
            told,
        };
        match ask(&self.mc, self.node, &req, &[]).await {
            Ok((OwnerResp::Current { owns }, _)) => Ok(owns),
            Ok((r, _)) => bail!("unexpected {r:?}"),
            // (a newer claim, or a delete above this owner: it holds the stream no more)
            Err(e) if e.downcast_ref::<Refused>().is_some() => Ok(false),
            Err(e) => Err(e),
        }
    }

    /// The sequence number the next event takes: every one below it is acknowledged, or sent
    /// with `pipe` and its outcome not taken yet.
    pub fn len(&self) -> u64 {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// An append's outcome is not known (it failed, or was dropped mid-flight): the owner
    /// appends nothing more, and its caller takes over again.
    pub fn is_poisoned(&self) -> bool {
        self.poisoned
    }

    /// Appends `events` (time in µs, payload) at the next sequence numbers: the first of them
    /// once a majority of the stream's nodes hold the log through it. A refused append
    /// (`Refused`: a newer owner, a delete) stores nothing a reader will read. Any other
    /// failure (the node lost, an outcome it does not know) is an outcome not known
    /// (`Error::outcome_unknown`): the owner takes no other append and its caller takes over
    /// again (a new `Owner`), and reads.
    pub async fn append(&mut self, events: &[(u64, &[u8])]) -> crate::Result<u64> {
        self.append_as(events, false, false).await.map_err(Error)
    }

    /// Appends a checkpoint (`ControlEvent::Checkpoint`) of `state` at time `time` (µs), as
    /// `append` does: once acknowledged it is the stream's latest, which a claim is handed
    /// (`read_checkpoint`), and retention keeps the stream from it. Its sequence number.
    pub async fn checkpoint(&mut self, time: u64, state: serde_json::Value) -> crate::Result<u64> {
        self.append_control(time, &ControlEvent::Checkpoint { state })
            .await
    }

    /// Appends a handoff (`ControlEvent::Handoff`) from this owner to `to`, with `note`, at
    /// time `time` (µs), as `append` does: advisory (decision 6), fencing no one; the next
    /// claim reads it (`last_handoff`) while it is the stream's last event. Its sequence
    /// number.
    pub async fn handoff(&mut self, time: u64, to: &str, note: &str) -> crate::Result<u64> {
        let e = ControlEvent::Handoff {
            from: self.epoch,
            to: to.into(),
            note: note.into(),
        };
        self.append_control(time, &e).await
    }

    /// Appends control event `e` at time `time` (µs), as `append` does; a checkpoint is then
    /// the stream's latest (`checkpoint`). Its sequence number.
    pub async fn append_control(&mut self, time: u64, e: &ControlEvent) -> crate::Result<u64> {
        let ckpt = matches!(e, ControlEvent::Checkpoint { .. });
        self.append_as(&[(time, &e.encode())], ckpt, false)
            .await
            .map_err(Error)
    }

    async fn append_as(&mut self, events: &[(u64, &[u8])], ckpt: bool, told: bool) -> Result<u64> {
        if self.poisoned {
            let why = "an earlier append's outcome is unknown: take over again";
            return Err(crate::OutcomeUnknown::append(why).into());
        }
        let log = LogId {
            stream: self.stream.clone(),
            writer: OWNER.into(),
            epoch: self.epoch,
        };
        let b = Batch::encode(&log, self.len, events)?;
        // (the number it expects: a batch sent again after a lost answer is stored there or
        // not at all, crates/models/src/owner_rpc.rs rule `expect_seq`)
        let req = OwnerReq::Append {
            stream: self.stream.clone(),
            epoch: self.epoch,
            expect: Some(self.len),
            ckpt,
            told,
        };
        // (until the outcome is known)
        self.poisoned = true;
        let seq = match stored(ask(&self.mc, self.node, &req, &b).await) {
            Ok(seq) => seq,
            Err((e, unknown)) => {
                self.poisoned = unknown;
                return Err(e);
            }
        };
        (self.len, self.poisoned) = (seq + events.len() as u64, false);
        if ckpt {
            self.ckpt = Some(seq);
        }
        Ok(seq)
    }

    /// Sends `events` (time in µs, payload) at the next sequence numbers without waiting for
    /// the appends before it: the future of its outcome, as `append`'s. The node keeps a few
    /// of an owner's appends in flight at once and answers them in their order; once one
    /// fails, every one after it fails too (its outcome not known), and the owner is of no
    /// more use: its caller takes over again (a new `Owner`). Its outcome is the caller's to
    /// wait for; dropped, it is not known.
    pub fn pipe(
        &mut self,
        events: &[(u64, &[u8])],
    ) -> crate::Result<impl Future<Output = crate::Result<u64>> + Send + 'static + use<>> {
        if self.poisoned {
            let why = "an earlier append's outcome is unknown: take over again";
            return Err(Error(crate::OutcomeUnknown::append(why).into()));
        }
        let log = LogId {
            stream: self.stream.clone(),
            writer: OWNER.into(),
            epoch: self.epoch,
        };
        let b = Batch::encode(&log, self.len, events).map_err(Error)?;
        let req = OwnerReq::Append {
            stream: self.stream.clone(),
            epoch: self.epoch,
            expect: Some(self.len),
            ckpt: false,
            told: false,
        };
        self.len += events.len() as u64;
        let (mc, node) = (self.mc.clone(), self.node);
        Ok(async move {
            let r = ask(&mc, node, &req, &b).await;
            stored(r).map_err(|(e, _)| Error(e))
        })
    }

    /// The stream's latest checkpoint the owner knows: its sequence number.
    pub fn checkpoint_seq(&self) -> Option<u64> {
        self.ckpt
    }

    async fn control(&self) -> Result<ControlParts> {
        let req = OwnerReq::Control {
            stream: self.stream.clone(),
            epoch: self.epoch,
        };
        match ask(&self.mc, self.node, &req, &[]).await? {
            (OwnerResp::Control { ckpt, handoff }, _) => Ok((ckpt, handoff)),
            (r, _) => bail!("unexpected {r:?}"),
        }
    }

    /// The stream's latest checkpoint the owner knows, read: (sequence number, its state).
    pub async fn read_checkpoint(&self) -> crate::Result<Option<(u64, serde_json::Value)>> {
        Ok(self.control().await.map_err(Error)?.0)
    }

    /// The stream's last event if it is a handoff and retention left it: (sequence number,
    /// from, to, note). A handoff followed by any event is no longer the last word.
    pub async fn last_handoff(&self) -> crate::Result<Option<(u64, u64, String, String)>> {
        Ok(self.control().await.map_err(Error)?.1)
    }

    /// The log's events from sequence number `from`, at most about `max_bytes` of them, as
    /// (sequence number, payload).
    pub async fn read(&self, from: u64, max_bytes: u32) -> crate::Result<Vec<(u64, Bytes)>> {
        self.read_(from, max_bytes).await.map_err(Error)
    }

    async fn read_(&self, from: u64, max_bytes: u32) -> Result<Vec<(u64, Bytes)>> {
        let req = OwnerReq::Read {
            stream: self.stream.clone(),
            epoch: self.epoch,
            from,
            max_bytes,
        };
        let tail = match ask(&self.mc, self.node, &req, &[]).await? {
            (OwnerResp::Events, tail) => tail,
            (r, _) => bail!("unexpected {r:?}"),
        };
        if tail.is_empty() {
            return Ok(vec![]);
        }
        let b = Batch::parse(tail).context("an owner's read")?;
        Ok((b.id.first_seq..)
            .zip(b.events().map(|e| e.payload))
            .collect())
    }

    /// Tells every node what the owner knows acknowledged, and waits for them to answer
    /// (best effort: `TOLD_WAIT` at most): once it returns, a reader of each node that
    /// answered reads through the owner's last append.
    pub async fn told(&self) {
        self.telling().await
    }

    /// `told`, as a future of its own that holds nothing of the owner: a caller that holds the
    /// owner behind a lock lets go of it before it waits.
    pub fn telling(&self) -> impl std::future::Future<Output = ()> + Send + 'static {
        let (mc, node) = (self.mc.clone(), self.node);
        let req = OwnerReq::Current {
            stream: self.stream.clone(),
            epoch: self.epoch,
            told: true,
        };
        async move {
            let _ = ask(&mc, node, &req, &[]).await;
        }
    }
}

/// What `OwnerReq::Control` answers: the latest checkpoint, and the last event if a handoff.
type ControlParts = (
    Option<(u64, serde_json::Value)>,
    Option<(u64, u64, String, String)>,
);

/// A coordinator's answer, or its refusal as an error: `Refused` for a node's refusal at a
/// majority, `OwnerAnswer` for any other (a crate built on this one reads its own codes first).
#[doc(hidden)]
pub fn refusal(r: OwnerResp) -> Result<OwnerResp> {
    let OwnerResp::Refused { code, at, why } = r else {
        return Ok(r);
    };
    let e = match code {
        OwnerCode::Fenced => anyhow::Error::new(Refused::Fenced(at)),
        OwnerCode::Deleted => anyhow::Error::new(Refused::Deleted(at)),
        OwnerCode::Malformed => anyhow::Error::new(Refused::Malformed),
        _ => anyhow::Error::new(OwnerAnswer(code, at)),
    };
    Err(e.context(why))
}

#[cfg(test)]
mod props {
    use super::*;
    use crate::proto::Frame;

    /// Why: a second append is sent while the first is unanswered (`Owner::pipe`): the node
    /// here answers no append until it holds two, each at the number its `expect` says, the
    /// second's the first's next.
    #[tokio::test]
    async fn a_piped_append_goes_out_before_the_one_before_it_is_answered() {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("tcp://{}", l.local_addr().unwrap());
        tokio::spawn(async move {
            while let Ok((mut c, _)) = l.accept().await {
                tokio::spawn(async move {
                    use tokio::io::AsyncWriteExt;
                    let mut buf = bytes::BytesMut::new();
                    let mut held = vec![];
                    while let Ok(Some(f)) = crate::rpc::read_frame(&mut c, &mut buf).await {
                        let outs = match f.kind {
                            Kind::Hello => {
                                let v = crate::proto::PEER_PROTOCOL.to_le_bytes().to_vec();
                                vec![Frame::new(Kind::Ack, f.req_id, v.into())]
                            }
                            _ => match decode_owner(&f.body).unwrap().0 {
                                OwnerReq::Claim { epoch, .. } => {
                                    let h = OwnerResp::Claimed {
                                        epoch,
                                        len: 0,
                                        ckpt: None,
                                    };
                                    vec![Frame::new(Kind::Owner, f.req_id, encode_owner(&h, &[]))]
                                }
                                OwnerReq::Append { expect, .. } => {
                                    held.push((f.req_id, expect.unwrap()));
                                    match held.len() {
                                        2 => std::mem::take(&mut held)
                                            .into_iter()
                                            .map(|(id, seq)| {
                                                let h = OwnerResp::Stored { seq };
                                                Frame::new(Kind::Owner, id, encode_owner(&h, &[]))
                                            })
                                            .collect(),
                                        _ => vec![],
                                    }
                                }
                                r => panic!("{r:?}"),
                            },
                        };
                        let mut b = bytes::BytesMut::new();
                        for out in outs {
                            out.encode_into(&mut b);
                        }
                        if c.write_all(&b).await.is_err() {
                            return;
                        }
                    }
                });
            }
        });
        let mc = MeshClient::new(vec![addr.parse().unwrap()], "t".into()).unwrap();
        let mut o = own(mc, 0, "s").await.unwrap();
        let first = o.pipe(&[(1, b"a"), (1, b"b")]).unwrap();
        let second = o.pipe(&[(2, b"c")]).unwrap();
        assert_eq!(o.len(), 3, "the next number past both");
        let wait = std::time::Duration::from_secs(10);
        let (a, b) = tokio::time::timeout(wait, async { tokio::join!(first, second) })
            .await
            .expect("both answered: the second went out before the first was");
        assert_eq!((a.unwrap(), b.unwrap()), (0, 2));
    }

    /// Why: a claim whose node went away before it answered (a restart, a connection
    /// closed) is claimed again, newer, through the node that answers; a node's refusal is
    /// the answer, never claimed past.
    #[tokio::test]
    async fn a_claim_no_node_answered_is_claimed_again_newer() {
        use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
        let claims = Arc::new(AtomicUsize::new(0));
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("tcp://{}", l.local_addr().unwrap());
        let seen = claims.clone();
        tokio::spawn(async move {
            while let Ok((mut c, _)) = l.accept().await {
                let seen = seen.clone();
                tokio::spawn(async move {
                    use tokio::io::AsyncWriteExt;
                    let mut buf = bytes::BytesMut::new();
                    while let Ok(Some(f)) = crate::rpc::read_frame(&mut c, &mut buf).await {
                        let head = match f.kind {
                            Kind::Hello => None,
                            _ => {
                                match (decode_owner(&f.body).unwrap().0, seen.fetch_add(1, SeqCst))
                                {
                                    // the first claim: the node goes away unanswering
                                    (_, 0) => return,
                                    (OwnerReq::Claim { epoch, stream }, _) if stream == "s" => {
                                        Some(OwnerResp::Claimed {
                                            epoch,
                                            len: 4,
                                            ckpt: None,
                                        })
                                    }
                                    _ => Some(OwnerResp::Refused {
                                        code: OwnerCode::Fenced,
                                        at: 9,
                                        why: "w".into(),
                                    }),
                                }
                            }
                        };
                        let out = match head {
                            None => Frame::new(
                                Kind::Ack,
                                f.req_id,
                                crate::proto::PEER_PROTOCOL.to_le_bytes().to_vec().into(),
                            ),
                            Some(h) => Frame::new(Kind::Owner, f.req_id, encode_owner(&h, &[])),
                        };
                        let mut b = bytes::BytesMut::new();
                        out.encode_into(&mut b);
                        if c.write_all(&b).await.is_err() {
                            return;
                        }
                    }
                });
            }
        });
        let mc = MeshClient::new(
            vec![addr.parse().unwrap(), addr.parse().unwrap()],
            "t".into(),
        );
        let mc = mc.unwrap();
        let before = crate::clock::epoch_nanos();
        let o = own(mc.clone(), 0, "s").await.unwrap();
        assert_eq!(claims.load(SeqCst), 2, "claimed again after the lost claim");
        assert!(o.epoch > before && o.len == 4, "{} {}", o.epoch, o.len);
        let e = own(mc, 0, "t").await.err().expect("refused");
        assert_eq!(e.downcast_ref::<Refused>(), Some(&Refused::Fenced(9)));
        assert_eq!(claims.load(SeqCst), 3, "a refusal is not claimed past");
    }

    /// Why: the claim past the fence is taken by the nodes and its answer is lost (a node dies
    /// mid-claim): the claim again must be newer than it, or it is refused by the fence the
    /// lost claim itself set, and no owner exists to be fenced by (`own`'s claim again after
    /// an unanswered claim is `max(clock, epoch + 1)`, crates/models/src/owner_rpc.rs `Claim`).
    #[tokio::test]
    async fn a_claim_past_the_fence_whose_answer_is_lost_is_claimed_again_newer() {
        let ahead = u64::MAX / 2;
        let (addr, epochs) = fencing_node(ahead, false, true).await;
        let mc = MeshClient::new(
            vec![addr.parse().unwrap(), addr.parse().unwrap()],
            "t".into(),
        )
        .unwrap();
        let o = own(mc, 0, "s").await.unwrap();
        let e = epochs.lock().clone();
        assert_eq!(e.len(), 3, "{e:?}");
        assert!(
            e[0] < ahead && e[1] == ahead + 1 && e[2] > ahead + 1,
            "{e:?}"
        );
        assert_eq!(o.epoch, e[2]);
    }

    /// Why: a claim no node answered is claimed again, newer, once for each node of the
    /// client and no more (each claim's epoch above the one before: a newer claim fences what
    /// the lost one did); then the failure is the answer.
    #[tokio::test]
    async fn a_claim_no_node_answers_is_claimed_again_once_a_node_and_no_more() {
        use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
        let claims = Arc::new(AtomicUsize::new(0));
        let epochs = Arc::new(parking_lot::Mutex::new(vec![]));
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("tcp://{}", l.local_addr().unwrap());
        let (seen, claimed) = (claims.clone(), epochs.clone());
        tokio::spawn(async move {
            while let Ok((mut c, _)) = l.accept().await {
                let (seen, claimed) = (seen.clone(), claimed.clone());
                tokio::spawn(async move {
                    use tokio::io::AsyncWriteExt;
                    let mut buf = bytes::BytesMut::new();
                    while let Ok(Some(f)) = crate::rpc::read_frame(&mut c, &mut buf).await {
                        if f.kind != Kind::Hello {
                            // (a claim: counted, and never answered: the node goes away)
                            if let (OwnerReq::Claim { epoch, .. }, _) =
                                decode_owner(&f.body).unwrap()
                            {
                                claimed.lock().push(epoch);
                            }
                            seen.fetch_add(1, SeqCst);
                            return;
                        }
                        let out = Frame::new(
                            Kind::Ack,
                            f.req_id,
                            crate::proto::PEER_PROTOCOL.to_le_bytes().to_vec().into(),
                        );
                        let mut b = bytes::BytesMut::new();
                        out.encode_into(&mut b);
                        if c.write_all(&b).await.is_err() {
                            return;
                        }
                    }
                });
            }
        });
        let mc = MeshClient::new(vec![addr.parse().unwrap(); 3], "t".into()).unwrap();
        assert!(own(mc, 0, "s").await.is_err());
        assert_eq!(claims.load(SeqCst), 3, "a claim a node of the client");
        let e = epochs.lock().clone();
        assert!(e.windows(2).all(|w| w[1] > w[0]), "each newer: {e:?}");
    }

    proptest::proptest! {
        /// Why: a claim after a refusal is above the fence the refusal named and at least the
        /// clock (`next_claim`, the OwnedClockAhead model's `past_fence`): below the fence it
        /// is refused again, below the clock it is behind a claim this clock already made.
        #[test]
        fn a_claim_after_a_refusal_is_past_its_fence_and_the_clock(
            now in proptest::prelude::any::<u64>(), fence in proptest::prelude::any::<u64>(),
        ) {
            let e = next_claim(now, fence);
            proptest::prop_assert!(e >= now);
            proptest::prop_assert!(e > fence || fence == u64::MAX);
            proptest::prop_assert!(e == now || e == fence.saturating_add(1));
        }
    }

    /// A node over TCP that fences every claim at or below its fence, `ahead` and then the
    /// newest epoch it took (`Copy::promise`: `Refused::Fenced`), or every claim (`always`),
    /// and takes any above it otherwise; with `lose_one`, the answer to the first claim it takes at
    /// or above `ahead` is lost (the node goes away). The epochs claimed, in order.
    async fn fencing_node(
        ahead: u64,
        always: bool,
        lose_one: bool,
    ) -> (String, Arc<parking_lot::Mutex<Vec<u64>>>) {
        let fence = Arc::new(std::sync::atomic::AtomicU64::new(ahead));
        let lose = Arc::new(std::sync::atomic::AtomicBool::new(lose_one));
        let epochs = Arc::new(parking_lot::Mutex::new(vec![]));
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("tcp://{}", l.local_addr().unwrap());
        let seen = epochs.clone();
        tokio::spawn(async move {
            while let Ok((mut c, _)) = l.accept().await {
                let (seen, fence, lose) = (seen.clone(), fence.clone(), lose.clone());
                tokio::spawn(async move {
                    use std::sync::atomic::Ordering::SeqCst;
                    use tokio::io::AsyncWriteExt;
                    let mut buf = bytes::BytesMut::new();
                    while let Ok(Some(f)) = crate::rpc::read_frame(&mut c, &mut buf).await {
                        let out = match f.kind {
                            Kind::Hello => Frame::new(
                                Kind::Ack,
                                f.req_id,
                                crate::proto::PEER_PROTOCOL.to_le_bytes().to_vec().into(),
                            ),
                            _ => {
                                let OwnerReq::Claim { epoch, .. } =
                                    decode_owner(&f.body).unwrap().0
                                else {
                                    panic!("a claim")
                                };
                                seen.lock().push(epoch);
                                let taken = !always && epoch > fence.load(SeqCst);
                                if taken {
                                    fence.store(epoch, SeqCst);
                                    // (the claim taken, its answer lost: the node goes away)
                                    if epoch >= ahead && lose.swap(false, SeqCst) {
                                        return;
                                    }
                                }
                                let h = match !taken {
                                    true => OwnerResp::Refused {
                                        code: OwnerCode::Fenced,
                                        at: ahead,
                                        why: "w".into(),
                                    },
                                    false => OwnerResp::Claimed {
                                        epoch,
                                        len: 0,
                                        ckpt: None,
                                    },
                                };
                                Frame::new(Kind::Owner, f.req_id, encode_owner(&h, &[]))
                            }
                        };
                        let mut b = bytes::BytesMut::new();
                        out.encode_into(&mut b);
                        if c.write_all(&b).await.is_err() {
                            return;
                        }
                    }
                });
            }
        });
        (addr, epochs)
    }

    /// Why: a claim is refused at or below a node's fence, and an owner whose clock ran ahead
    /// fenced the nodes at an epoch the clock of the owner after it did not reach: every claim
    /// of the later owner was refused until its clock caught up. Refused `Fenced(f)`, `own`
    /// claims again, once, at `max(clock, f + 1)` (the OwnedClockAhead model in
    /// crates/models/src/owned.rs, `past_fence`), whoever the fence is of: the later claim
    /// takes the stream over. A second refusal is the answer, and so is an answer naming a
    /// fence below the epoch claimed (a node does not say it).
    #[tokio::test]
    async fn an_owner_fenced_above_its_clock_claims_again_past_the_fence() {
        let ahead = u64::MAX / 2;
        let (addr, epochs) = fencing_node(ahead, false, false).await;
        let mc = MeshClient::new(vec![addr.parse().unwrap()], "t".into()).unwrap();
        let o = own(mc.clone(), 0, "s").await.unwrap();
        assert_eq!(o.epoch, ahead + 1);
        let e = epochs.lock().clone();
        assert_eq!((e.len(), e[1]), (2, ahead + 1), "{e:?}");
        assert!(e[0] < ahead, "the first claim was the clock's");
        // a node that fences the second claim too (a newer owner is there): refused, not
        // claimed again
        let (addr, epochs) = fencing_node(u64::MAX, true, false).await;
        let mc = MeshClient::new(vec![addr.parse().unwrap()], "t".into()).unwrap();
        let e = own(mc, 0, "s").await.err().expect("refused");
        assert_eq!(
            e.downcast_ref::<Refused>(),
            Some(&Refused::Fenced(u64::MAX))
        );
        assert_eq!(epochs.lock().len(), 2, "claimed again once");
    }

    /// Why: the SDK says what the node that runs the owner answered: a refusal at a majority
    /// as `Refused`, any other as `OwnerAnswer` (whose words name
    /// its code); a claim, an append and a read given an answer of another request's kind
    /// are errors, never taken for their own.
    #[tokio::test]
    async fn an_owner_s_answers_read_as_the_node_says_them() {
        let refused = |code, at| OwnerResp::Refused {
            code,
            at,
            why: "w".into(),
        };
        let r = refusal(refused(OwnerCode::Malformed, 0)).unwrap_err();
        assert_eq!(r.downcast_ref::<Refused>(), Some(&Refused::Malformed));
        let r = refusal(refused(OwnerCode::SeqMismatch, 3)).unwrap_err();
        let a = *r.downcast_ref::<OwnerAnswer>().unwrap();
        assert_eq!(a, OwnerAnswer(OwnerCode::SeqMismatch, 3));
        assert_eq!(a.to_string(), "SeqMismatch (3)");
        // a node that answers every request with another's kind
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("tcp://{}", l.local_addr().unwrap());
        tokio::spawn(async move {
            while let Ok((mut c, _)) = l.accept().await {
                tokio::spawn(async move {
                    use tokio::io::AsyncWriteExt;
                    let mut buf = bytes::BytesMut::new();
                    while let Ok(Some(f)) = crate::rpc::read_frame(&mut c, &mut buf).await {
                        let out = match f.kind {
                            Kind::Hello => Frame::new(
                                Kind::Ack,
                                f.req_id,
                                crate::proto::PEER_PROTOCOL.to_le_bytes().to_vec().into(),
                            ),
                            _ => {
                                let (req, _): (OwnerReq, Bytes) = decode_owner(&f.body).unwrap();
                                let head = match req {
                                    OwnerReq::Claim { epoch: 1, .. } => OwnerResp::Claimed {
                                        epoch: 1,
                                        len: 0,
                                        ckpt: None,
                                    },
                                    // (a second append: answered as a claim)
                                    OwnerReq::Append {
                                        expect: Some(1), ..
                                    } => OwnerResp::Claimed {
                                        epoch: 1,
                                        len: 1,
                                        ckpt: None,
                                    },
                                    _ => OwnerResp::Stored { seq: 0 },
                                };
                                Frame::new(Kind::Owner, f.req_id, encode_owner(&head, &[]))
                            }
                        };
                        let mut b = bytes::BytesMut::new();
                        out.encode_into(&mut b);
                        if c.write_all(&b).await.is_err() {
                            return;
                        }
                    }
                });
            }
        });
        let mc = MeshClient::new(vec![addr.parse().unwrap()], "t".into()).unwrap();
        let mut o = Owner::takeover_(mc.clone(), 0, "s", 1).await.unwrap();
        assert!(o.current().await.is_err());
        assert!(o.read(0, 1).await.is_err());
        assert!(o.read_checkpoint().await.is_err());
        // (an append answered as stored where it was sent)
        assert_eq!(o.append(&[(0, b"x")]).await.unwrap(), 0);
        assert!(o.append(&[(0, b"y")]).await.is_err());
        assert!(Owner::takeover_(mc.clone(), 0, "s", 2).await.is_err());
        let o = Owner::held(mc, 0, "b", 3, 1, None);
        assert_eq!((o.stream.as_str(), o.epoch, o.len), ("b", 3, 1));
    }

    /// Why: an append sent to the owner's node, whose connection then closed unanswered (the
    /// node killed), may be stored: the caller is told `outcome_unknown`, as `append`'s doc
    /// says, and so is the next append it tries; neither is a bare "connection closed"
    /// (an earlier change's walk).
    #[tokio::test]
    async fn an_append_its_node_closed_on_unanswered_is_an_outcome_unknown() {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("tcp://{}", l.local_addr().unwrap());
        tokio::spawn(async move {
            while let Ok((mut c, _)) = l.accept().await {
                tokio::spawn(async move {
                    use tokio::io::AsyncWriteExt;
                    let mut buf = bytes::BytesMut::new();
                    while let Ok(Some(f)) = crate::rpc::read_frame(&mut c, &mut buf).await {
                        let out = match f.kind {
                            Kind::Hello => Frame::new(
                                Kind::Ack,
                                f.req_id,
                                crate::proto::PEER_PROTOCOL.to_le_bytes().to_vec().into(),
                            ),
                            _ => match decode_owner(&f.body).unwrap().0 {
                                OwnerReq::Claim { epoch, .. } => {
                                    let h = OwnerResp::Claimed {
                                        epoch,
                                        len: 0,
                                        ckpt: None,
                                    };
                                    Frame::new(Kind::Owner, f.req_id, encode_owner(&h, &[]))
                                }
                                // (stream "r": the node holds no owner of the claim)
                                OwnerReq::Append { stream, .. } if stream == "r" => {
                                    let h = OwnerResp::Refused {
                                        code: OwnerCode::Reclaim,
                                        at: 0,
                                        why: "restarted".into(),
                                    };
                                    Frame::new(Kind::Owner, f.req_id, encode_owner(&h, &[]))
                                }
                                // the append: taken, and the node goes away unanswering
                                _ => return,
                            },
                        };
                        let mut b = bytes::BytesMut::new();
                        out.encode_into(&mut b);
                        if c.write_all(&b).await.is_err() {
                            return;
                        }
                    }
                });
            }
        });
        let mc = MeshClient::new(vec![addr.parse().unwrap()], "t".into()).unwrap();
        // (a reclaim is an answer: nothing stored, the owner not poisoned)
        let mut r = Owner::takeover_(mc.clone(), 0, "r", 1).await.unwrap();
        let e = r.append(&[(0, b"x")]).await.unwrap_err();
        assert!(
            e.reclaim() && !e.outcome_unknown() && !r.is_poisoned(),
            "{e:#}"
        );
        let mut o = Owner::takeover_(mc, 0, "s", 1).await.unwrap();
        let e = o.append(&[(0, b"x")]).await.unwrap_err();
        assert!(e.outcome_unknown() && !e.reclaim(), "{e:#}");
        assert!(o.is_poisoned());
        let e = o.append(&[(0, b"y")]).await.unwrap_err();
        assert!(e.outcome_unknown(), "{e:#}");
    }
}
