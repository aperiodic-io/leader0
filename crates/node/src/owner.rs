//! An owned stream's owner on a node (complexity audit S5; crates/models/src/owner_rpc.rs,
//! `OwnerRpc`): an SDK asks any node (`Kind::Owner`, `OwnerReq`) and the node runs the owner
//! for it, one call an operation (`serve`, the model's `Serve`). The owner is the one the SDKs
//! ran (`Owner::takeover` is the owned protocol's `Promise` and `Own` actions, `Owner::append`
//! its `Append` and `Adopt`: crates/models/src/owned.rs, `OwnedStreams`; each node's side is
//! `owned::Copy`), moved here: it talks to each of the stream's nodes itself (`Mesh`), this
//! one among them.
//!
//! Its log is runs of (owner epoch, first sequence number): the log of the copy it took over,
//! cut where that copy held it, then its own epoch's. A batch is acknowledged once a majority
//! of the stream's nodes hold the log through it.

use crate::addon::{Addon, NoAddon};
use crate::node::LocalNode;
use crate::owned::decide;
use anyhow::{Context, Result, bail};
use bytes::Bytes;
use leader0_wire::client::NotSent;
use leader0_wire::owned::ControlEvent;
use leader0_wire::proto::{
    Batch, Control, ControlResp, Kind, LogId, MAX_BATCH_BYTES, MAX_EVENTS_PER_BATCH, OWNER,
    OwnerCode, OwnerReq, OwnerResp, Refused, encode_owner,
};
use std::collections::HashMap;
use std::sync::{Arc, Weak};

/// The nodes an owner on this node asks (`Owner::takeover`'s, by index): every node of the
/// cluster as this one lists them, itself among them; a node that is not one of the stream's
/// refuses an owner's request (`Node::owned_control`), and is passed over.
pub struct Mesh<A: Addon = NoAddon> {
    node: Weak<LocalNode<A>>,
    ids: Vec<u32>,
}

impl<A: Addon> Mesh<A> {
    pub fn of(node: &Arc<LocalNode<A>>) -> Arc<Mesh<A>> {
        Arc::new(Mesh {
            node: Arc::downgrade(node),
            ids: node.members(),
        })
    }

    /// The node's count of its owners' catch-ups running (`Owners::catch_ups`).
    #[doc(hidden)] // (an addon's tests)
    pub fn live(&self) -> Arc<std::sync::atomic::AtomicUsize> {
        self.node
            .upgrade()
            .map(|n| n.owners.live.clone())
            .unwrap_or_default()
    }

    fn node_count(&self) -> usize {
        self.ids.len()
    }

    /// Node `i`'s answer to `c`: this node's own, or a peer's (an error that is `NotSent`: it
    /// could not be dialled, and was sent nothing).
    async fn call(&self, i: usize, c: &Control) -> Result<leader0_wire::proto::Frame> {
        let node = self.node.upgrade().context("the node stopped")?;
        node.owner_call(self.ids[i], c.clone()).await
    }

    /// What a reader of this node reads (`c`, a read: of a stream it does not hold, one of
    /// the stream's nodes answers).
    pub async fn read(&self, c: &Control) -> Result<leader0_wire::proto::Frame> {
        let node = self.node.upgrade().context("the node stopped")?;
        node.owner_read(c.clone()).await
    }

    async fn control(&self, i: usize, c: &Control) -> Result<ControlResp> {
        let f = self.call(i, c).await?;
        anyhow::ensure!(
            f.kind == Kind::ControlResp,
            "{}",
            String::from_utf8_lossy(&f.body)
        );
        Ok(serde_json::from_slice(&f.body)?)
    }
}

/// A node's copy as it answered: its index, its runs, how far it holds them, its checkpoint.
#[derive(Clone, Debug)]
#[doc(hidden)] // (an addon's fork: `addon::Addon::fork`)
pub struct Copy {
    pub node: usize,
    pub log: Vec<(u64, u64)>,
    pub held: u64,
    pub ckpt: Option<u64>,
}

/// The stream's owner, at one epoch.
pub struct Owner<A: Addon = NoAddon> {
    mc: Arc<Mesh<A>>,
    stream: String,
    epoch: u64,
    log: Vec<(u64, u64)>,
    len: u64,
    /// The stream's nodes (indices of the client's), how far each holds the log, and how
    /// many make a majority of them.
    held: Vec<(usize, u64)>,
    need: usize,
    /// The lists the nodes that answered this request named (`ControlResp::Copy`'s `lists`,
    /// masks of node ids): the request is taken by a majority of each (`enough`).
    heard: std::sync::Mutex<Vec<u32>>,
    /// An append's outcome is unknown: the owner takes no other until it takes over again.
    poisoned: bool,
    /// How much of its log the owner knows acknowledged, which it tells the nodes with every
    /// request (`Control::Own`'s `acked`): they serve readers that far (F1-1, model rule
    /// `reads_committed`). Below `len` only while a takeover is not yet held by a majority.
    acked: u64,
    /// The stream's latest checkpoint the owner knows acknowledged (F1-4): the latest a copy
    /// handed it at its takeover, or its own (`checkpoint`), told with every request
    /// (`Control::Own`'s `ckpt`, model rule `ckpt_acked`); and the node that handed it, which
    /// keeps it (None: the owner's own, which every node of its log holds).
    ckpt: Option<u64>,
    ckpt_node: Option<usize>,
    /// How many tells this owner started (`tell`): a background catch-up stops once a newer
    /// one covers it.
    tells: Arc<std::sync::atomic::AtomicU64>,
    /// How many of its tells run in the background (`catch_ups`).
    live: Arc<std::sync::atomic::AtomicUsize>,
    /// A tell's copy of the owner: which of `tells` it is (0: the owner itself), and stops
    /// once a newer one, or the owner's drop, supersedes it (`superseded`).
    this: u64,
}

impl<A: Addon> Drop for Owner<A> {
    /// (the owner's background tells stop at their next request: none outlives it)
    fn drop(&mut self) {
        if self.this == 0 {
            self.tells.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
    }
}

/// How many rounds a tell asks a node that did not take the log and the mark (`Owner::tell`):
/// about half a minute, with waits doubling to a second.
const TELL_TRIES: u32 = 36;

/// The longest `Owner::told` waits for the nodes to answer.
pub const TOLD_WAIT: std::time::Duration = std::time::Duration::from_millis(500);

/// The copy an owner takes over from: the one whose log is of the newest owner, then the one
/// that holds it furthest (model rule `stamp_epoch`: by the epoch of the log a copy took, not
/// by its last entry's writer). The log's epoch is that of its last run starting at or below
/// what the copy holds (rule `rank_held`): a copy that took a newer owner's runs and holds
/// less than their inherited prefix (a catch-up whose source went) ranks by the run it holds
/// to, never above an older copy holding an acknowledged entry. (A node of this release hands
/// a promise's runs cut there already; one before it, whole.)
#[doc(hidden)] // (an addon's fork: `addon::Addon::fork`)
pub fn best(copies: &[Copy]) -> Option<&Copy> {
    decide::best(copies)
}

/// The node a tell's round `round` catches nodes up from (`Owner::tell`): the next, round by
/// round, of those `held` says hold the log through `len` (one that held it may have gone);
/// None if none does: a node never catches up from itself.
fn source(held: &[(usize, u64)], len: u64, round: usize) -> Option<usize> {
    decide::source(held, len, round)
}

/// Whether a copy's runs are a log of the owner's: none, or the first from 0 (else `run_of`
/// finds no run below it). One that is not is passed over as malformed, never taken over.
#[doc(hidden)] // (an addon's fork: `addon::Addon::fork`)
pub fn from_zero(log: &[(u64, u64)]) -> bool {
    decide::from_zero(log)
}

/// The epoch of the run that holds `seq`, and where that run ends.
#[doc(hidden)] // (an addon's fork: `addon::Addon::fork`)
pub fn run_of(log: &[(u64, u64)], seq: u64) -> (u64, u64) {
    decide::run_of(log, seq)
}

/// The owner log that holds `seq`, and where a fetch of it from there ends: its run's end, and
/// no further than `len`, what the owner knows acknowledged (past it: an append that failed).
/// A seq below the log (one taken over from a copy of no runs starts where it held) is an
/// error: `run_of` has no run for it.
/// Whether adding a batch (`cost` bytes, `n` events) to a read of `bytes` and `count` would pass
/// what one wire batch carries; the first batch is always taken whole.
fn overfull(bytes: u64, count: u64, cost: u64, n: u64) -> bool {
    count > 0
        && (bytes + cost > MAX_BATCH_BYTES as u64 - 4096
            || count + n > u64::from(MAX_EVENTS_PER_BATCH))
}

fn fetch_bound(log: &[(u64, u64)], len: u64, seq: u64) -> Result<(u64, u64)> {
    decide::fetch_bound(log, len, seq)
}

/// An append fewer than `need` of the stream's `nodes` took: refused only when every node
/// refused it or was sent nothing (down: `NotSent`), and one refused, for then none holds it
/// and no takeover can keep it. A node that took it, or was sent it and did not answer, may
/// hold it, and a newer owner's takeover may take that copy as the best and acknowledge it:
/// the outcome is unknown (RefusedNotAcked, crates/models/src/owned.rs, rule `refuse_unheld`;
/// found by the Jepsen suite).
fn not_taken(
    why: Vec<Refused>,
    unsent: usize,
    nodes: usize,
    got: usize,
    need: usize,
) -> anyhow::Error {
    decide::not_taken(why, unsent, nodes, got, need)
}

impl<A: Addon> Owner<A> {
    /// Takes the stream over at `epoch`, above every owner before it (a clock in nanoseconds
    /// is: `Client::own`). A majority of the stream's nodes must promise (model rule
    /// `majority_tail`): the owner takes the best of their copies, and makes a majority hold
    /// it as its own log before it returns. Refused (`Refused::Fenced`) if a majority promised
    /// a newer owner, and `Refused::Deleted` if the stream is deleted below `epoch`.
    pub async fn takeover(mc: Arc<Mesh<A>>, stream: &str, epoch: u64) -> Result<Owner<A>> {
        let promise = Control::Promise {
            stream: stream.into(),
            epoch,
        };
        let (nodes, answers) = ask_all(&mc, stream, &promise).await?;
        let need = nodes / 2 + 1;
        let mut copies = vec![];
        let mut why = vec![];
        let mut heard = vec![];
        for (node, a) in answers {
            if let Some(a) = &a {
                heard.extend(&a.4);
            }
            let answer = a.map(|(log, held, refused, ckpt, _)| (log, held, refused, ckpt));
            match decide::promise_answer(node, answer) {
                decide::PromiseAnswer::Copy(copy) => copies.push(copy),
                decide::PromiseAnswer::Refused(r) => why.push(r),
                decide::PromiseAnswer::None => {}
            }
        }
        let promised: Vec<usize> = copies.iter().map(|c| c.node).collect();
        if !enough(&mc.ids, &promised, need, &heard) {
            return Err(not_promised(why, &mc.ids, &heard, promised.len(), need));
        }
        let (mc_nodes, live) = (mc.node_count(), mc.live());
        let mut o = Owner {
            mc,
            stream: stream.into(),
            epoch,
            log: vec![],
            len: 0,
            // (every node: one down now takes the log when it is back)
            held: (0..mc_nodes).map(|n| (n, 0)).collect(),
            need,
            heard: std::sync::Mutex::new(heard),
            poisoned: false,
            acked: 0,
            ckpt: None,
            ckpt_node: None,
            tells: Default::default(),
            live,
            this: 0,
        };
        // the copy taken is now the owner's log: a majority takes it, with what it lacks of
        // it. A node that missed a delete hands over what the delete forgot, which the nodes
        // that have it refuse: the copies that name a log below the floor they refuse by are
        // passed over, and the best of the others taken (model rule `delete_refuses`)
        let mut floor = 0;
        loop {
            // the best copy past `floor`, its runs cut where it holds them, and the latest
            // checkpoint a copy handed over with its node (the model's `Promise`: a node's is
            // acknowledged, so the owner's log holds it)
            let adopted = decide::adopt(&copies, floor, epoch);
            let b = adopted.source;
            (o.log, o.len) = (adopted.log, adopted.len);
            (o.ckpt, o.ckpt_node) = (adopted.ckpt, adopted.ckpt_node);
            let (mut synced, mut deleted) = (vec![], floor);
            for i in 0..o.held.len() {
                match o.sync(i, b.node).await {
                    // (`sync` answers once the node holds the log through `o.len`)
                    Ok(_) => synced.push(i),
                    Err(e) => {
                        if let Some(Refused::Deleted(f)) = e.downcast_ref::<Refused>() {
                            deleted = deleted.max(*f);
                        }
                    }
                }
            }
            // (a majority of each list the syncs' answers named too: one the copies changed to
            // since the promises names nodes that promised nothing, and an older owner that
            // never heard of it may take them, OwnedCopies `MC_owned_copies` before the rule)
            let took = synced.len();
            if o.enough(&synced) && o.enough(&promised) {
                o.acked = o.len;
                o.tell();
                return Ok(o);
            }
            anyhow::ensure!(
                deleted > floor,
                "{took} of the {need} nodes needed took the log, or the stream's nodes changed under the takeover"
            );
            floor = deleted;
        }
    }

    /// Whether this owner still holds the stream, as its nodes answer a read that promises
    /// nothing (`Control::Owned`, `Control::Floor`): a majority answers, none promised a newer
    /// owner, and none deleted the stream above this owner. Then no other owner appended and
    /// no delete took the log, and what this owner knows of the log is all of it. Asking
    /// writes nothing and fences no one (a reader may ask: `Need::Read`).
    pub async fn current(&self) -> Result<bool> {
        let owned = Control::Owned {
            stream: self.stream.clone(),
        };
        let floor = Control::Floor {
            stream: self.stream.clone(),
        };
        self.heard.lock().expect("unpoisoned").clear();
        let asks = self.held.iter().map(|&(n, _)| {
            let (owned, floor) = (&owned, &floor);
            async move {
                let fence = match self.mc.control(n, owned).await {
                    Ok(ControlResp::Copy { fence, lists, .. }) => {
                        self.heard.lock().expect("unpoisoned").extend(lists);
                        fence
                    }
                    _ => return None,
                };
                let deleted = self.mc.control(n, floor).await.ok()?.deleted()?;
                Some((n, fence, deleted))
            }
        });
        let said: Vec<(usize, u64, u64)> = futures_lite(asks).await.into_iter().flatten().collect();
        let nodes: Vec<usize> = said.iter().map(|s| s.0).collect();
        anyhow::ensure!(
            self.enough(&nodes),
            "{} of the {} nodes needed answered",
            said.len(),
            self.need
        );
        // (deleted below `deleted`: an owner under it is deleted)
        Ok(decide::current(self.epoch, &said))
    }

    /// The sequence number the next event takes: every one below it is acknowledged.
    #[allow(clippy::len_without_is_empty)] // (a length, never asked if empty)
    pub fn len(&self) -> u64 {
        self.len
    }

    /// The stream's latest checkpoint the owner knows, read: (sequence number, its state),
    /// from the node that handed it over at the takeover, which keeps it (retention takes
    /// no other node's checkpoint either, but one with none may have taken it), or for the
    /// owner's own from any node of its log.
    pub async fn read_checkpoint(&self) -> Result<Option<(u64, serde_json::Value)>> {
        let Some(k) = self.ckpt else {
            return Ok(None);
        };
        let got = match self.ckpt_node {
            Some(n) => self.read_from(n, k, 1).await?,
            None => self.read(k, 1).await?,
        };
        // (the first event read is `k`'s: `fetch_log` keeps the batch that holds it, no later)
        match got.first().and_then(|e| ControlEvent::parse(&e.1)) {
            Some(ControlEvent::Checkpoint { state }) => Ok(Some((k, state))),
            _ => bail!("no checkpoint at {k}"),
        }
    }

    /// The stream's last event if it is a handoff and retention left it: (sequence number,
    /// from, to, note). A handoff followed by any event is no longer the last word.
    pub async fn last_handoff(&self) -> Result<Option<(u64, u64, String, String)>> {
        let Some(last) = self.len.checked_sub(1) else {
            return Ok(None);
        };
        let node = (self.held.iter().find(|h| h.1 >= self.len)).context("no node holds the log")?;
        let (epoch, end) = fetch_bound(&self.log, self.len, last)?;
        let got = fetch_log(&self.mc, node.0, &self.stream, (epoch, last, end), 1, true).await?;
        let e = (got.iter())
            .flat_map(|b| (b.id.first_seq..).zip(b.events()))
            .find(|e| e.0 == last);
        Ok(match e.and_then(|e| ControlEvent::parse(&e.1.payload)) {
            Some(ControlEvent::Handoff { from, to, note }) => Some((last, from, to, note)),
            _ => None,
        })
    }

    /// Appends `events` (time in µs, payload) as `append` does.
    pub async fn append_as(&mut self, events: &[(u64, &[u8])], ckpt: bool) -> Result<u64> {
        let log = LogId {
            stream: self.stream.clone(),
            writer: OWNER.into(),
            epoch: self.epoch,
        };
        let b = Batch::encode(&log, self.len, events)?;
        self.append(&b, ckpt).await
    }

    /// Appends `b`, a batch of this owner's log at its next sequence number (`serve` checks
    /// it is), the first of its events once a majority of the stream's nodes hold the log
    /// through it; `ckpt`: it is a checkpoint (`ControlEvent::Checkpoint`), which once
    /// acknowledged is the stream's latest, told the nodes with the owner's next request
    /// (model rule `ckpt_acked`): each keeps the log from it (`keep_checkpoint`), and a claim
    /// is handed it (`read_checkpoint`). An append every node refused or could not be dialled
    /// for (a newer owner promised them, or the stream was deleted, or a copy was malformed;
    /// a node down) is refused (`Refused`) and stores nothing a reader will read. Any other
    /// failure, one node's refusal among them while another took the batch or was sent it and
    /// did not answer, is an outcome not known: the owner takes no other append, and its
    /// client claims again (crates/models/src/owner_rpc.rs, rule `unknown_not_refused`).
    pub async fn append(&mut self, b: &Bytes, ckpt: bool) -> Result<u64> {
        anyhow::ensure!(
            !self.poisoned,
            "an earlier append's outcome is unknown: take over again"
        );
        let seq = self.len;
        let end = Batch::parse(b.clone())?.end_seq();
        let own = self.own(Some(b.to_vec()), 0);
        // (until the outcome is known: an append dropped mid-flight may be on some nodes, and
        // other bytes at its number would be a second log of the epoch)
        self.poisoned = true;
        self.heard.lock().expect("unpoisoned").clear();
        let answers = futures_lite(self.held.iter().map(|&(n, _)| self.ask(n, &own))).await;
        let (mut got, mut why, mut unsent) = (vec![], vec![], 0);
        for (i, a) in answers.into_iter().enumerate() {
            match a {
                Ok((_, held, None)) => {
                    self.held[i].1 = held;
                    if decide::took(held, end) {
                        got.push(i);
                    }
                }
                Ok((_, _, Some(r))) => why.push(r),
                Err(e) => unsent += e.downcast_ref::<NotSent>().is_some() as usize,
            }
        }
        // a node behind (down for a while) takes what it lacks from one that holds it
        if decide::append_needs_catch_up(self.enough(&got)) {
            let from = decide::source_index(&self.held, end);
            for i in 0..self.held.len() {
                if let Some(f) = from.filter(|_| self.held[i].1 < end) {
                    let f = self.held[f].0;
                    if self.sync(i, f).await.is_ok_and(|h| h >= end) {
                        got.push(i);
                    }
                }
            }
        }
        // a node that answered fenced promised a newer owner: this one steps down whatever
        // the others took (the outcome not known, as any refusal beside a node that took it)
        let fenced = decide::fenced(&why);
        if fenced || !self.enough(&got) {
            let e = not_taken(why, unsent, self.held.len(), got.len(), self.need);
            let heard = self.heard.lock().expect("unpoisoned").clone();
            return Err(with_unknown(e, &self.mc.ids, &heard));
        }
        (self.len, self.poisoned) = (end, false);
        self.acked = end;
        if ckpt {
            (self.ckpt, self.ckpt_node) = (Some(seq), None);
        }
        self.tell();
        Ok(seq)
    }

    /// The log's events from sequence number `from`, at most about `max_bytes` of them, as
    /// (sequence number, payload): from a node that holds the log through its end.
    pub async fn read(&self, from: u64, max_bytes: u32) -> Result<Vec<(u64, Bytes)>> {
        let node = (self.held.iter().find(|h| h.1 >= self.len)).context("no node holds the log")?;
        self.read_from(node.0, from, max_bytes).await
    }

    /// `read`, from node `node`.
    async fn read_from(&self, node: usize, from: u64, max_bytes: u32) -> Result<Vec<(u64, Bytes)>> {
        let (mut out, mut bytes, mut count) = (vec![], 0u64, 0u64);
        let mut seq = from;
        while seq < self.len {
            // (from the batch that holds `seq`: `from` may be inside one, and its events before
            // `from` are let go)
            let (epoch, end) = fetch_bound(&self.log, self.len, seq)?;
            let run = (epoch, seq, end);
            let got = fetch_log(&self.mc, node, &self.stream, run, max_bytes, true).await?;
            if got.is_empty() {
                bail!("node {node} holds nothing at {seq}");
            }
            let mut full = false;
            for b in got {
                // (the answer is one wire batch of these events, as a format-3 batch carries
                // them: what it holds is what it costs there, not the stored batch's bytes, and
                // at most `MAX_EVENTS_PER_BATCH` of them. Past that, the reader asks again from
                // `seq`; a stored batch is never split)
                let cost: u64 = b.events().map(|e| e.payload.len() as u64 + 14).sum();
                let n = b.end_seq() - b.id.first_seq;
                if overfull(bytes, count, cost, n) {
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
            if full || bytes >= max_bytes as u64 {
                break;
            }
        }
        Ok(out)
    }

    /// Tells every node what the owner knows acknowledged, in the background: the next
    /// request carries it too, but an owner that goes idle would otherwise leave its last
    /// append unread.
    /// A node behind (it missed an append: down, or its request failed) is brought up too,
    /// from a node that holds the log (`sync`), and a node that does not answer is asked again,
    /// until each holds the log and the mark, refuses (a newer owner, a delete), a newer tell
    /// covers this one, or `TELL_TRIES` pass (model rule `catch_up_idle`: else nothing brings
    /// it up while the owner is idle, and its readers read short for good).
    /// Limitation: a node down past `TELL_TRIES` waits for the owner's next request.
    fn tell(&self) {
        use std::sync::atomic::Ordering::SeqCst;
        // (a copy of what the owner knows, to catch up from: it appends nothing of its own)
        let this = self.tells.fetch_add(1, SeqCst) + 1;
        let mut o = Owner {
            this,
            mc: self.mc.clone(),
            stream: self.stream.clone(),
            log: self.log.clone(),
            held: self.held.clone(),
            tells: self.tells.clone(),
            live: self.live.clone(),
            ckpt_node: self.ckpt_node,
            heard: Default::default(),
            ..*self
        };
        o.live.fetch_add(1, SeqCst);
        tokio::spawn(async move {
            // (counted until it ends, however it ends)
            struct Live(Arc<std::sync::atomic::AtomicUsize>);
            impl Drop for Live {
                fn drop(&mut self) {
                    self.0.fetch_sub(1, SeqCst);
                }
            }
            let _live = Live(o.live.clone());
            let mut left: Vec<usize> = (0..o.held.len()).collect();
            let mut wait = std::time::Duration::from_millis(50);
            let mut round = 0;
            while let Some(from) =
                source(&o.held, o.len, round).filter(|_| round < TELL_TRIES as usize)
            {
                round += 1;
                let mut behind = vec![];
                for i in left {
                    if o.superseded() {
                        return;
                    }
                    match o.sync(i, from).await {
                        Ok(h) if h >= o.len => {}
                        Err(e) if e.downcast_ref::<Refused>().is_some() => {}
                        _ => behind.push(i),
                    }
                }
                if behind.is_empty() {
                    return;
                }
                left = behind;
                tokio::time::sleep(wait).await;
                wait = (wait * 2).min(std::time::Duration::from_secs(1));
            }
        });
    }

    /// `told`, as a future of its own that holds nothing of the owner: a caller that holds the
    /// owner behind a lock lets go of it before it waits.
    pub fn telling(&self) -> impl std::future::Future<Output = ()> + Send + 'static {
        let (mc, own) = (self.mc.clone(), self.own(None, 0));
        let nodes: Vec<usize> = self.held.iter().map(|h| h.0).collect();
        async move {
            let asked = futures_lite(nodes.iter().map(|&n| mc.control(n, &own)));
            let _ = tokio::time::timeout(TOLD_WAIT, asked).await;
        }
    }

    fn own(&self, batch: Option<Vec<u8>>, gone: u64) -> Control {
        Control::Own {
            stream: self.stream.clone(),
            epoch: self.epoch,
            log: self.log.clone(),
            batch,
            gone,
            acked: self.acked,
            ckpt: self.ckpt,
        }
    }

    async fn ask(
        &self,
        node: usize,
        c: &Control,
    ) -> Result<(Vec<(u64, u64)>, u64, Option<Refused>)> {
        match self.mc.control(node, c).await? {
            ControlResp::Copy {
                log,
                held,
                refused,
                lists,
                ..
            } => {
                self.heard.lock().expect("unpoisoned").extend(lists);
                Ok((log, held, refused))
            }
            r => bail!("unexpected {r:?}"),
        }
    }

    /// The nodes `took` (indices of the client's) are what a request of this owner needs:
    /// `enough` of them by the lists its answers named.
    fn enough(&self, took: &[usize]) -> bool {
        let heard = self.heard.lock().expect("unpoisoned");
        enough(&self.mc.ids, took, self.need, &heard)
    }

    /// The batches of the log from `seq` that node `from` holds, up to their run's end and no
    /// further than the owner's length (`fetch_bound`).
    async fn fetch(&self, from: usize, seq: u64, max_bytes: u32) -> Result<Vec<Batch>> {
        let (epoch, end) = fetch_bound(&self.log, self.len, seq)?;
        fetch_log(
            &self.mc,
            from,
            &self.stream,
            (epoch, seq, end),
            max_bytes,
            false,
        )
        .await
    }

    /// A tell's copy that a newer tell, or the owner's drop, superseded (never the owner).
    fn superseded(&self) -> bool {
        self.this != 0 && self.tells.load(std::sync::atomic::Ordering::SeqCst) != self.this
    }

    /// Node `self.held[i]` takes the owner's log (model `Adopt`), and each batch it lacks of
    /// it, from node `from`: how far it then holds the log. A superseded tell's copy stops
    /// before its next fetch (review of an earlier change: else as many catch-ups of a node ran at once as
    /// appends came).
    async fn sync(&mut self, i: usize, from: usize) -> Result<u64> {
        let node = self.held[i].0;
        let (_, mut held, r) = self.ask(node, &self.own(None, 0)).await?;
        if let Some(r) = r {
            return Err(r.into());
        }
        while held < self.len {
            let got = self.fetch(from, held, 1 << 20).await?;
            // (nothing from `held` on: gone with its retention only if it still holds the log
            // past it; one that gave the stream up since answers a peer's fetch with nothing,
            // as it holds nothing, and is no source)
            if got.is_empty() {
                let (_, h, _) = self.ask(from, &self.own(None, 0)).await?;
                anyhow::ensure!(h >= self.len, "node {from} no longer holds the log");
            }
            // what node `from` lacks from `held` on (of the run, or up to the first batch it
            // has) went with its retention, as it holds the log past it: gone at the node
            // too (model `skip_trimmed`; else a node down while the others' retention ran is
            // never brought up)
            let first = decide::sync_first(&self.log, held, got.first().map(|b| b.id.first_seq));
            // (each request with the end the node then holds the log to)
            let gone = decide::sync_gone(first, self.len);
            let sends: Vec<(Control, u64)> = match decide::sync_takes_gone(first, held) {
                true => vec![(self.own(None, gone), gone)],
                false => (got.iter())
                    .map(|b| (self.own(Some(b.bytes.to_vec()), 0), b.end_seq()))
                    .collect(),
            };
            for (c, end) in sends {
                // (one it holds past a gap: the append that found it behind sent it)
                if end <= held {
                    continue;
                }
                anyhow::ensure!(!self.superseded(), "a newer tell catches node {node} up");
                let (_, h, r) = self.ask(node, &c).await?;
                if let Some(r) = r {
                    return Err(r.into());
                }
                anyhow::ensure!(h >= end, "node {node} took nothing at {held}");
                held = h;
            }
        }
        self.held[i].1 = held;
        Ok(held)
    }
}

/// The batches of owner log `epoch` of `stream` that node `from` holds from `seq`, below
/// `end` (`Control::FetchLog`: what a node holds, read or not).
#[doc(hidden)] // (an addon's fork: `addon::Addon::fork`)
pub async fn fetch_log<A: Addon>(
    mc: &Mesh<A>,
    from: usize,
    stream: &str,
    (epoch, seq, end): (u64, u64, u64),
    max_bytes: u32,
    holding: bool,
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
        // (the end of what `sync` takes what the node lacks below as gone)
        end: Some(end),
    };
    let mut out = vec![];
    for x in batches(&mc.call(from, &c).await?)? {
        // (the node answers from the batch that holds `seq`: kept if `holding`, else from the
        // first batch that starts at `seq` or past it)
        let from = match holding {
            true => x.end_seq() > seq,
            false => x.id.first_seq >= seq,
        };
        if from && x.end_seq() <= end {
            out.push(x);
        }
    }
    Ok(out)
}

/// A node's answer of batches (`Kind::Batches`: `u32` length, batch, each whole), or its
/// refusal in its own words.
#[doc(hidden)] // (an addon's fork: `addon::Addon::fork`)
pub fn batches(f: &leader0_wire::proto::Frame) -> Result<Vec<Batch>> {
    let body = &f.body;
    anyhow::ensure!(f.kind == Kind::Batches, "{}", String::from_utf8_lossy(body));
    let (mut out, mut at) = (vec![], 0);
    while at < body.len() {
        let n = body.get(at..at + 4).context("batches cut short")?;
        let n = u32::from_le_bytes(n.try_into().expect("4 bytes")) as usize;
        let end = (at + 4).checked_add(n).filter(|&e| e <= body.len());
        out.push(Batch::parse(
            body.slice(at + 4..end.context("batches cut short")?),
        )?);
        at = end.expect("checked");
    }
    Ok(out)
}

/// Whether the nodes `took` (indices of `ids`, the client's node ids) are what an owner needs:
/// `need` of them (a majority of the stream's nodes as one node said at the takeover), and a
/// majority of each list of `lists` (masks of node ids) that the nodes that answered named
/// (crates/models/src/owned.rs, OwnedCopies rule `joint`: as the copies change, a majority of
/// the old number and one of the new may share no node, and two owners each acknowledge).
fn enough(ids: &[u32], took: &[usize], need: usize, lists: &[u32]) -> bool {
    decide::enough(ids, took, need, lists)
}

/// A takeover `promised` nodes promised, not what it needs (`enough`): refused as `refused`
/// says when fewer than `need` promised. Enough of them but not a majority of each list their
/// nodes named is no refusal (a minority's fence was the takeover's to outbid): the stream's
/// nodes changed under it, and a claim again reads them afresh.
fn not_promised(
    why: Vec<Refused>,
    ids: &[u32],
    lists: &[u32],
    promised: usize,
    need: usize,
) -> anyhow::Error {
    decide::not_promised(why, ids, lists, promised, need)
}

/// `e`, told to take over again if a list of `lists` names a node not among `ids` (the
/// cluster's nodes as the owner's mesh knew them at its takeover, `Mesh::of`): a node added
/// since, which this owner never asks, so no request of it is ever taken.
fn with_unknown(e: anyhow::Error, ids: &[u32], lists: &[u32]) -> anyhow::Error {
    decide::with_unknown(e, ids, lists)
}

/// The stream's nodes the client reaches, each asked `c` at once: how many nodes the stream
/// has, and each one's copy as it answered, with the lists it named (None: not one of the
/// stream's, or no answer).
#[doc(hidden)] // (an addon's fork: `addon::Addon::fork`)
pub async fn ask_all<A: Addon>(
    mc: &Mesh<A>,
    stream: &str,
    c: &Control,
) -> Result<(
    usize,
    Vec<(
        usize,
        Option<(Vec<(u64, u64)>, u64, Option<Refused>, Option<u64>, Vec<u32>)>,
    )>,
)> {
    let ask_nodes = Control::Nodes {
        stream: stream.into(),
    };
    let mut nodes = None;
    for n in 0..mc.node_count() {
        if let Ok(ControlResp::Nodes { nodes: v, .. }) = mc.control(n, &ask_nodes).await {
            nodes = Some(v.len());
            break;
        }
    }
    let nodes = nodes.context("no node said which nodes the stream has")?;
    let asks = (0..mc.node_count()).map(|n| async move {
        match mc.control(n, c).await {
            Ok(ControlResp::Copy {
                log,
                held,
                refused,
                ckpt,
                lists,
                ..
            }) => Ok((n, Some((log, held, refused, ckpt, lists)))),
            // the request itself refused (a door's, a token's: the gateway serves no owner),
            // said as it is, not as a node that did not answer
            Err(e) if format!("{e:#}").contains("forbidden") => Err(e),
            _ => Ok((n, None)),
        }
    });
    let answers = futures_lite(asks)
        .await
        .into_iter()
        .collect::<Result<_>>()?;
    Ok((nodes, answers))
}

/// Every future at once, their outputs in order. Limitation: the SDK has no futures crate; a
/// join of tasks would need `'static` futures.
async fn futures_lite<F: std::future::Future>(fs: impl Iterator<Item = F>) -> Vec<F::Output> {
    let mut fs: Vec<_> = fs.map(Box::pin).collect();
    let mut out: Vec<Option<F::Output>> = fs.iter().map(|_| None).collect();
    std::future::poll_fn(|cx| {
        let mut done = true;
        for (f, o) in fs.iter_mut().zip(out.iter_mut()) {
            if o.is_none() {
                match f.as_mut().poll(cx) {
                    std::task::Poll::Ready(v) => *o = Some(v),
                    std::task::Poll::Pending => done = false,
                }
            }
        }
        if done {
            std::task::Poll::Ready(())
        } else {
            std::task::Poll::Pending
        }
    })
    .await;
    out.into_iter()
        .map(|o| o.expect("polled to the end"))
        .collect()
}

/// The owners this node runs (`Kind::Owner`), by stream: its newest claim's epoch here, and
/// its owner (None: it failed, or its outcome is unknown: its client claims again). A request
/// of another epoch is never served by it (crates/models/src/owner_rpc.rs, rule `epoch_key`):
/// of an older one it is `fenced`, else `reclaim` (rule `no_resume`, decision O2).
/// Limitation: `MOST` streams, the idle ones past it forgotten (their clients claim again); an
/// order by last use if claims churn at the limit.
pub struct Owners<A: Addon = NoAddon> {
    held: parking_lot::Mutex<HashMap<(String, u64), Pen<A>>>,
    /// How many of its owners' tells run in the background, catching nodes up (`Owner::tell`).
    live: Arc<std::sync::atomic::AtomicUsize>,
    /// Owners it holds at most before it forgets idle ones (`MOST`).
    most: usize,
    /// The streams a fork copies into on this node, each locked while it does: a fork asked
    /// again (its client gave up; the node goes on) waits for the one running.
    forks: parking_lot::Mutex<HashMap<String, std::sync::Weak<tokio::sync::Mutex<()>>>>,
}

impl<A: Addon> Default for Owners<A> {
    fn default() -> Owners<A> {
        Owners {
            held: Default::default(),
            live: Default::default(),
            most: MOST,
            forks: Default::default(),
        }
    }
}

/// An owner a request holds while it uses it.
type Pen<A> = Arc<tokio::sync::Mutex<Owner<A>>>;

/// Owners a node holds at most before it forgets idle ones.
const MOST: usize = 4096;

impl<A: Addon> Owners<A> {
    /// How many of this node's owners' tells run in the background, catching nodes up.
    pub fn catch_ups(&self) -> usize {
        self.live.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// The owner of the claim of `stream` at `epoch`, if this node holds it (a superseded
    /// one too: it reads its log, and the nodes refuse its appends).
    fn get(&self, stream: &str, epoch: u64) -> Option<Pen<A>> {
        self.held.lock().get(&(stream.into(), epoch)).cloned()
    }

    /// Holds `owner`, of the claim of `stream` at `epoch`; past `most`, the owners no request
    /// holds are forgotten (their clients claim again).
    fn claimed(&self, stream: &str, epoch: u64, owner: Owner<A>) {
        let mut held = self.held.lock();
        if held.len() >= self.most {
            held.retain(|_, o| Arc::strong_count(o) > 1);
        }
        let pen = Arc::new(tokio::sync::Mutex::new(owner));
        held.insert((stream.into(), epoch), pen);
    }

    /// The owner of `stream` at `epoch` failed (refused, or its outcome unknown): its client
    /// claims again.
    fn failed(&self, stream: &str, epoch: u64) {
        self.held.lock().remove(&(stream.into(), epoch));
    }
}

/// The newest fence and delete floor of the stream's nodes (`Control::Owned`, `Control::Floor`),
/// if a majority of the nodes this one asks answers.
async fn newer_of<A: Addon>(mc: &Mesh<A>, stream: &str) -> Option<(u64, u64)> {
    let (owned, floor) = (
        Control::Owned {
            stream: stream.into(),
        },
        Control::Floor {
            stream: stream.into(),
        },
    );
    let asks = (0..mc.node_count()).map(|n| {
        let (owned, floor) = (&owned, &floor);
        async move {
            let fence = match mc.control(n, owned).await {
                Ok(ControlResp::Copy { fence, .. }) => fence,
                _ => return None,
            };
            Some((fence, mc.control(n, floor).await.ok()?.deleted()?))
        }
    });
    let said: Vec<(u64, u64)> = futures_lite(asks).await.into_iter().flatten().collect();
    decide::newer_of_answers(&said, mc.node_count())
}

fn refusal(code: OwnerCode, at: u64, why: impl Into<String>) -> OwnerResp {
    OwnerResp::Refused {
        code,
        at,
        why: why.into(),
    }
}

/// What an owner's error `e` answers: a node's refusal at a majority (`Refused`) or a fork's
/// (`addon::Addon::fork_refused`) by its code; any other is an outcome not known.
fn answer_of<A: Addon>(e: &anyhow::Error) -> OwnerResp {
    let why = format!("{e:#}");
    if let Some((code, at)) = A::fork_refused(e) {
        return refusal(code, at, why);
    }
    match e.downcast_ref::<Refused>() {
        Some(Refused::Fenced(f)) => refusal(OwnerCode::Fenced, *f, why),
        Some(Refused::Deleted(f)) => refusal(OwnerCode::Deleted, *f, why),
        Some(Refused::Malformed) => refusal(OwnerCode::Malformed, 0, why),
        None => refusal(OwnerCode::Unknown, 0, why),
    }
}

/// Answers an owned stream's request on this node (`Kind::Owner`; the model's `Serve`): its
/// owner's answer, then the tail (a read's batch). `tail`: an append's batch.
pub async fn serve<A: Addon>(node: &Arc<LocalNode<A>>, req: OwnerReq, tail: Bytes) -> Bytes {
    let (head, tail) = match serve_(node, req, tail).await {
        Ok(r) => r,
        Err(e) => (answer_of::<A>(&e), Bytes::new()),
    };
    encode_owner(&head, &tail)
}

async fn serve_<A: Addon>(
    node: &Arc<LocalNode<A>>,
    req: OwnerReq,
    tail: Bytes,
) -> Result<(OwnerResp, Bytes)> {
    let owners = &node.owners;
    let (stream, epoch) = match &req {
        OwnerReq::Claim { stream, epoch } => {
            let o = Owner::takeover(Mesh::of(node), stream, *epoch).await?;
            let (len, ckpt) = (o.len, o.ckpt);
            owners.claimed(stream, *epoch, o);
            let at = OwnerResp::Claimed {
                epoch: *epoch,
                len,
                ckpt,
            };
            return Ok((at, Bytes::new()));
        }
        OwnerReq::Fork {
            from,
            at,
            to,
            epoch,
        } => {
            let lock = {
                let mut forks = owners.forks.lock();
                forks.retain(|_, l| l.strong_count() > 0);
                let l = forks.get(to).and_then(std::sync::Weak::upgrade);
                l.unwrap_or_else(|| {
                    let l = Arc::new(tokio::sync::Mutex::new(()));
                    forks.insert(to.clone(), Arc::downgrade(&l));
                    l
                })
            };
            let _copying = lock.lock().await;
            let at = match A::fork(&Mesh::of(node), from, *at, to, *epoch).await? {
                (Some(o), bytes) => {
                    let len = o.len;
                    owners.claimed(to, *epoch, o);
                    OwnerResp::Forked {
                        whole: false,
                        epoch: *epoch,
                        len,
                        bytes,
                    }
                }
                (None, _) => OwnerResp::Forked {
                    whole: true,
                    epoch: 0,
                    len: at + 1,
                    bytes: 0,
                },
            };
            return Ok((at, Bytes::new()));
        }
        OwnerReq::Peer { .. } => bail!("a peer's request is a node's (`LocalNode::serve_write`)"),
        OwnerReq::Append { stream, epoch, .. }
        | OwnerReq::Read { stream, epoch, .. }
        | OwnerReq::Control { stream, epoch }
        | OwnerReq::Current { stream, epoch, .. } => (stream, *epoch),
    };
    // (held by none here: fenced if a node promised a newer owner, never served, rule
    // `no_resume`)
    let Some(pen) = owners.get(stream, epoch) else {
        let a = match decide::missing_owner(epoch, newer_of(&Mesh::of(node), stream).await) {
            decide::MissingOwner::Deleted(floor) => refusal(
                OwnerCode::Deleted,
                floor,
                "the stream is deleted above the claim",
            ),
            decide::MissingOwner::Fenced(fence) => refusal(
                OwnerCode::Fenced,
                fence,
                "a newer claim took the stream over",
            ),
            decide::MissingOwner::Reclaim => refusal(
                OwnerCode::Reclaim,
                0,
                "this node holds no owner of the claim's epoch: claim again",
            ),
        };
        return Ok((a, Bytes::new()));
    };
    let mut o = pen.lock().await;
    match req {
        OwnerReq::Append {
            expect, ckpt, told, ..
        } => {
            if !decide::expect_matches(expect, o.len) {
                let why = format!("the owner's next sequence number is {}", o.len);
                return Ok((refusal(OwnerCode::SeqMismatch, o.len, why), Bytes::new()));
            }
            // (the client's batch: of this owner's log at its next number, rule `expect_seq`)
            let b = Batch::parse(tail.clone())?;
            let log = &b.id.log;
            if !decide::owner_batch_matches(stream, epoch, o.len, log, b.id.first_seq) {
                let why = format!("not a batch of this owner's log at {}", o.len);
                return Ok((refusal(OwnerCode::Malformed, 0, why), Bytes::new()));
            }
            match o.append(&tail, ckpt).await {
                Ok(seq) => {
                    let telling = o.telling();
                    drop(o);
                    if told {
                        telling.await;
                    }
                    Ok((OwnerResp::Stored { seq }, Bytes::new()))
                }
                Err(e) => {
                    drop(o);
                    owners.failed(stream, epoch);
                    Err(e)
                }
            }
        }
        OwnerReq::Read {
            from, max_bytes, ..
        } => {
            let events = o.read(from, max_bytes).await?;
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
            if told {
                o.telling().await;
            }
            Ok((
                OwnerResp::Current {
                    owns: o.current().await?,
                },
                Bytes::new(),
            ))
        }
        // (`Control`: a claim, a fork and a peer's are answered above)
        _ => {
            let ckpt = o.read_checkpoint().await?;
            let handoff = o.last_handoff().await?;
            Ok((OwnerResp::Control { ckpt, handoff }, Bytes::new()))
        }
    }
}

#[cfg(test)]
mod props_need {
    use super::*;

    /// Why (review of the lists' majority): a takeover a majority of the count promised but not
    /// a majority of each list its nodes named is no refusal, whatever a node of the minority
    /// answered (a fence it holds was the takeover's to outbid): it is refused only when too
    /// few promised. Its error says what happened, not "3 of the 2 nodes needed answered".
    #[test]
    fn a_takeover_short_of_a_list_s_majority_is_not_refused_by_a_minority_s_fence() {
        let ids = [0, 1, 2, 3, 4];
        let (three, five) = (0b00111, 0b11111);
        let e = not_promised(vec![Refused::Fenced(9)], &ids, &[three, five], 2, 2);
        assert!(e.downcast_ref::<Refused>().is_none(), "{e:#}");
        assert!(format!("{e:#}").contains("each list"), "{e:#}");
        // (too few promised: refused as before, by the worst refusal)
        let e = not_promised(vec![Refused::Fenced(9)], &ids, &[three, five], 1, 2);
        assert_eq!(e.downcast_ref::<Refused>(), Some(&Refused::Fenced(9)));
    }

    /// Why (review): the owner knows the cluster's nodes as they were at its takeover
    /// (`Mesh::of`); a list that names a node added since needs one it never asks, and every
    /// request fails until a new takeover. The error says so: take over again.
    #[test]
    fn a_list_naming_a_node_the_owner_does_not_know_says_take_over_again() {
        let ids = [0, 1, 2];
        let e = not_promised(vec![], &ids, &[0b11001], 3, 2);
        assert!(format!("{e:#}").contains("take over again"), "{e:#}");
        let e = not_promised(vec![], &ids, &[0b00111], 3, 2);
        assert!(!format!("{e:#}").contains("take over again"), "{e:#}");
    }
}

#[cfg(test)]
mod props {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        /// Why (review of an earlier change): a tell catches a node up only from one that holds the log
        /// (from itself, it would take what it lacks as gone, and its readers skip acknowledged
        /// events), and a source gone mid-tell is not asked every round: its rounds go to each
        /// holder in turn, and with none it catches nothing up.
        #[test]
        fn a_tell_catches_up_from_each_holder_in_turn(held in prop::collection::vec(0u64..4, 0..5), len in 0u64..4) {
            let held: Vec<(usize, u64)> = held.into_iter().enumerate().collect();
            let holders: Vec<usize> = (0..held.len()).filter(|&i| held[i].1 >= len).collect();
            let picked: Vec<Option<usize>> = (0..holders.len().max(1)).map(|r| source(&held, len, r)).collect();
            if holders.is_empty() {
                prop_assert_eq!(picked, vec![None]);
            } else {
                prop_assert_eq!(picked, holders.into_iter().map(Some).collect::<Vec<_>>());
            }
        }
    }

    /// Why: a promise's returned runs must start at zero to be a log an owner can rank
    /// (`Owner::takeover`, model `Promise`): a malformed copy is passed over, never adopted.
    #[test]
    fn a_copy_s_runs_start_at_zero_or_are_malformed() {
        assert!(from_zero(&[]));
        assert!(from_zero(&[(1, 0), (2, 3)]));
        assert!(!from_zero(&[(1, 2)]));
    }

    fn copy(node: usize, log: &[(u64, u64)], held: u64) -> Copy {
        Copy {
            node,
            log: log.to_vec(),
            held,
            ckpt: None,
        }
    }

    /// Why: figure 8 (the model's `MC_owned_last_entry_rank`): a copy that took a newer
    /// owner's log outranks one whose last entry is of a middle owner, whatever their
    /// lengths; between copies of one owner's log, the longer wins.
    #[test]
    fn the_best_copy_is_of_the_newest_owner_then_the_longest() {
        let a = copy(0, &[(1, 0), (3, 1)], 1);
        let b = copy(1, &[(2, 0)], 2);
        assert_eq!(best(&[a.clone(), b.clone()]).unwrap().node, 0);
        let c = copy(2, &[(1, 0), (3, 1)], 3);
        assert_eq!(best(&[a, b, c]).unwrap().node, 2);
    }

    /// Why: the model's `MC_owned_split_unheld_rank` (rule `rank_held`): a copy that took a
    /// newer owner's runs and holds less than their inherited prefix (a catch-up whose source
    /// went) ranks by the run it holds to, below an older copy holding an acknowledged entry
    /// of that prefix (as a node before this release hands it, its runs whole); once it holds
    /// to the newer run's start, it ranks by it.
    #[test]
    fn a_copy_short_of_its_newer_run_ranks_by_the_run_it_holds_to() {
        let short = copy(0, &[(1, 0), (2, 2)], 1);
        let older = copy(1, &[(1, 0)], 2);
        assert_eq!(best(&[short.clone(), older.clone()]).unwrap().node, 1);
        let filled = copy(2, &[(1, 0), (2, 2)], 2);
        assert_eq!(best(&[short, older, filled]).unwrap().node, 2);
    }

    /// Why (the model's `MC_owned_checkpoint_deleted_handed`): a node that missed a delete
    /// hands over the deleted log's checkpoint at 0, where the stream created again holds
    /// another owner's event; the claim takes it, and reads no checkpoint there, or the
    /// deleted stream's. A checkpoint counts only where its copy's log is the owner's.
    #[test]
    fn a_takeover_takes_no_checkpoint_off_its_log() {
        let ck = |mut c: Copy, k| {
            c.ckpt = Some(k);
            c
        };
        let missed = ck(copy(2, &[(1, 0), (4, 1)], 1), 0);
        let new = copy(1, &[(5, 0)], 1);
        let log = decide::runs(&new, 7);
        assert!(decide::handed(&[new.clone(), missed.clone()], &log, 1).is_none());
        // (one on the log, the latest of those below its length)
        let on = ck(copy(0, &[(5, 0)], 2), 1);
        let log = decide::runs(&on, 7);
        let got = decide::handed(&[missed, ck(new, 0), on.clone()], &log, 2).unwrap();
        assert_eq!((got.node, got.ckpt), (0, Some(1)));
        // (none at the log's length: past what the owner knows acknowledged)
        let past = ck(copy(1, &[(5, 0), (7, 2)], 3), 2);
        assert_eq!(decide::handed(&[on, past], &log, 2).unwrap().node, 0);
    }

    /// Why: what the owner fetches of its log, to read it or to catch a node up, ends where
    /// the log is acknowledged (`len`): its own run has no end, and a batch past `len` is one
    /// an append that failed left on a node, which `read` returned as the log's (the Go
    /// owner's review). Older runs end where the next starts.
    #[test]
    fn a_fetch_ends_where_the_log_is_acknowledged() {
        let log = [(1, 0), (2, 4), (5, 6)];
        assert_eq!(fetch_bound(&log, 9, 7).unwrap(), (5, 9));
        assert_eq!(fetch_bound(&log, 9, 4).unwrap(), (2, 6));
        assert_eq!(fetch_bound(&log, 5, 4).unwrap(), (2, 5));
    }

    /// Why: the owner's log is the copy's as far as the copy holds it, then its own: a run
    /// past where the copy holds is a loser's, and would put its entries on the log.
    #[test]
    fn the_log_taken_is_cut_where_the_copy_holds_it() {
        assert_eq!(
            decide::runs(&copy(0, &[(1, 0), (2, 4)], 3), 5),
            vec![(1, 0), (5, 3)]
        );
        assert_eq!(
            decide::runs(&copy(0, &[(1, 0), (2, 4)], 6), 5),
            vec![(1, 0), (2, 4), (5, 6)]
        );
        assert_eq!(decide::runs(&copy(0, &[], 0), 5), vec![(5, 0)]);
        assert_eq!(run_of(&[(1, 0), (2, 4), (5, 6)], 4), (2, 6));
        assert_eq!(run_of(&[(1, 0), (2, 4), (5, 6)], 9), (5, u64::MAX));
    }
}

/// The owner's answers on one node (a Community node, a majority of one), request by request.
#[cfg(test)]
mod props_serve {
    use super::*;

    #[test]
    fn a_read_is_cut_exactly_at_the_wire_batch_limits() {
        let room = MAX_BATCH_BYTES as u64 - 4096;
        let ev = u64::from(MAX_EVENTS_PER_BATCH);
        // the first batch is taken whole, however large
        assert!(!overfull(0, 0, room * 3, ev * 3));
        // bytes: the last that fits, one past it
        assert!(!overfull(room - 10, 1, 10, 1));
        assert!(overfull(room - 10, 1, 11, 1));
        // events: the last that fits, one past it
        assert!(!overfull(1, ev - 1, 1, 1));
        assert!(overfull(1, ev - 1, 1, 2));
        // sums, not products
        assert!(overfull(room / 2 + 1, 1, room / 2, 1));
        assert!(!overfull(3, ev / 2, 3, ev / 2));
    }

    use crate::node::{LocalNode, NodeConfig};
    use leader0_wire::proto::Frame;

    async fn node(d: &std::path::Path) -> Arc<LocalNode> {
        let mut c = NodeConfig::single(1, "a", d.into(), "tok".into());
        c.target_copies = 1;
        LocalNode::open(c).await.unwrap()
    }

    async fn ask(node: &Arc<LocalNode>, req: OwnerReq, tail: &[u8]) -> (OwnerResp, Bytes) {
        let body = serve(node, req, Bytes::copy_from_slice(tail)).await;
        leader0_wire::proto::decode_owner(&body).unwrap()
    }

    fn batch(stream: &str, epoch: u64, seq: u64, p: &[u8]) -> Bytes {
        let log = LogId {
            stream: stream.into(),
            writer: OWNER.into(),
            epoch,
        };
        Batch::encode(&log, seq, &[(seq, p)]).unwrap()
    }

    fn code(r: &OwnerResp) -> Option<(OwnerCode, u64)> {
        match r {
            OwnerResp::Refused { code, at, .. } => Some((*code, *at)),
            _ => None,
        }
    }

    /// Why: the node's owner is the SDKs' one call an operation (crates/models/src/
    /// owner_rpc.rs): an append is stored only at the number its client expects (rule
    /// `expect_seq`) and only as a batch of the claim's own log; a request of an epoch the node
    /// holds no owner of is answered `reclaim`, of an older one `fenced`, never served (rules
    /// `epoch_key`, `no_resume`); and what it stored reads back.
    #[tokio::test]
    async fn an_owner_on_a_node_answers_as_the_model_s_coordinator() {
        let d = tempfile::tempdir().unwrap();
        let n = node(d.path()).await;
        let s = "acme/s";
        let claim = |epoch| OwnerReq::Claim {
            stream: s.into(),
            epoch,
        };
        let append = |epoch, expect| OwnerReq::Append {
            stream: s.into(),
            epoch,
            expect,
            ckpt: false,
            told: true,
        };
        let (r, _) = ask(&n, claim(2), &[]).await;
        assert!(
            matches!(
                r,
                OwnerResp::Claimed {
                    epoch: 2,
                    len: 0,
                    ckpt: None
                }
            ),
            "{r:?}"
        );
        let (r, _) = ask(&n, append(2, Some(1)), &batch(s, 2, 0, b"x")).await;
        assert_eq!(code(&r), Some((OwnerCode::SeqMismatch, 0)));
        for bad in [
            batch(s, 1, 0, b"x"),
            batch(s, 2, 1, b"x"),
            batch("acme/t", 2, 0, b"x"),
        ] {
            let (r, _) = ask(&n, append(2, Some(0)), &bad).await;
            assert_eq!(code(&r).map(|c| c.0), Some(OwnerCode::Malformed), "{r:?}");
        }
        let (r, _) = ask(&n, append(2, Some(0)), &batch(s, 2, 0, b"x")).await;
        assert!(matches!(r, OwnerResp::Stored { seq: 0 }), "{r:?}");
        let read = OwnerReq::Read {
            stream: s.into(),
            epoch: 2,
            from: 0,
            max_bytes: 1 << 20,
        };
        let (r, tail) = ask(&n, read, &[]).await;
        assert!(matches!(r, OwnerResp::Events), "{r:?}");
        let b = Batch::parse(tail).unwrap();
        assert_eq!(
            b.events().map(|e| e.payload).collect::<Vec<_>>(),
            [Bytes::from("x")]
        );
        let ctl = OwnerReq::Control {
            stream: s.into(),
            epoch: 2,
        };
        let (r, _) = ask(&n, ctl, &[]).await;
        assert!(
            matches!(
                r,
                OwnerResp::Control {
                    ckpt: None,
                    handoff: None
                }
            ),
            "{r:?}"
        );
        let current = |epoch| OwnerReq::Current {
            stream: s.into(),
            epoch,
            told: true,
        };
        assert!(matches!(
            ask(&n, current(2), &[]).await.0,
            OwnerResp::Current { owns: true }
        ));
        // another epoch: none held below the node's fence is reclaimed, a newer claim fences
        let (r, _) = ask(&n, append(3, Some(1)), &batch(s, 3, 1, b"y")).await;
        assert_eq!(code(&r).map(|c| c.0), Some(OwnerCode::Reclaim), "{r:?}");
        assert!(matches!(
            ask(&n, claim(4), &[]).await.0,
            OwnerResp::Claimed { len: 1, .. }
        ));
        let (r, _) = ask(&n, append(2, Some(1)), &batch(s, 2, 1, b"z")).await;
        assert_eq!(code(&r), Some((OwnerCode::Fenced, 4)));
        // a claim below the fence is refused by the node itself, as a takeover is
        let (r, _) = ask(&n, claim(3), &[]).await;
        assert_eq!(code(&r).map(|c| c.0), Some(OwnerCode::Fenced), "{r:?}");
        // and a peer's request is a node's, never served as a client's
        let own = Control::Owned { stream: s.into() };
        let (r, _) = ask(&n, OwnerReq::Peer { own }, &[]).await;
        assert_eq!(code(&r).map(|c| c.0), Some(OwnerCode::Unknown), "{r:?}");
    }

    /// Why: a read of a backlog with `max_bytes` at the wire's batch limit (a Kafka consumer's
    /// 8 MiB partition fetch) took the batches until it had `max_bytes` and one batch past it,
    /// and its answer, one batch of all their events, was over `MAX_BATCH_BYTES`: it failed for
    /// good, whatever the reader tried again. A read carries what one wire batch carries, at
    /// least one stored batch, and the reader asks again from where it ended.
    #[tokio::test]
    async fn a_read_is_cut_at_what_one_wire_batch_carries() {
        let d = tempfile::tempdir().unwrap();
        let n = node(d.path()).await;
        let s = "acme/big";
        let (r, _) = ask(
            &n,
            OwnerReq::Claim {
                stream: s.into(),
                epoch: 1,
            },
            &[],
        )
        .await;
        assert!(matches!(r, OwnerResp::Claimed { .. }), "{r:?}");
        let payload = vec![7u8; 3 << 20];
        for seq in 0..4u64 {
            let append = OwnerReq::Append {
                stream: s.into(),
                epoch: 1,
                expect: Some(seq),
                ckpt: false,
                told: true,
            };
            let (r, _) = ask(&n, append, &batch(s, 1, seq, &payload)).await;
            assert!(matches!(r, OwnerResp::Stored { .. }), "{r:?}");
        }
        for max_bytes in [MAX_BATCH_BYTES as u32, u32::MAX] {
            let mut from = 0u64;
            while from < 4 {
                let read = OwnerReq::Read {
                    stream: s.into(),
                    epoch: 1,
                    from,
                    max_bytes,
                };
                let (r, tail) = ask(&n, read, &[]).await;
                assert!(
                    matches!(r, OwnerResp::Events),
                    "{max_bytes} at {from}: {r:?}"
                );
                let b = Batch::parse(tail).unwrap();
                assert_eq!(b.id.first_seq, from);
                let got = b.events().count() as u64;
                assert!((1..=2).contains(&got), "{got} events of 3 MiB in one batch");
                from += got;
            }
        }
    }

    /// Why (review): the cut counted the stored batches' own bytes, but the answer is one new
    /// format-3 batch of all their events, and an event costs 2 bytes more there than in format 1
    /// (and a compressed batch is larger decompressed): 9 stored batches of 65,536 one-byte
    /// events (7.5 MiB) were one answer of 8.4 MiB, past `MAX_BATCH_BYTES`, and the read failed
    /// on every try. The cut counts what the answer will carry.
    #[tokio::test]
    async fn a_read_is_cut_at_the_size_it_is_answered_in() {
        let d = tempfile::tempdir().unwrap();
        let n = node(d.path()).await;
        let s = "acme/old";
        let (r, _) = ask(
            &n,
            OwnerReq::Claim {
                stream: s.into(),
                epoch: 1,
            },
            &[],
        )
        .await;
        assert!(matches!(r, OwnerResp::Claimed { .. }), "{r:?}");
        let log = LogId {
            stream: s.into(),
            writer: OWNER.into(),
            epoch: 1,
        };
        let per = 65_536u64;
        let events: Vec<(u64, &[u8])> = (0..per).map(|_| (0, &b"x"[..])).collect();
        for k in 0..9u64 {
            let b = Batch::encode_v1(&log, k * per, &events).unwrap();
            let append = OwnerReq::Append {
                stream: s.into(),
                epoch: 1,
                expect: Some(k * per),
                ckpt: false,
                told: true,
            };
            let (r, _) = ask(&n, append, &b).await;
            assert!(matches!(r, OwnerResp::Stored { .. }), "{r:?}");
        }
        let mut from = 0;
        while from < 9 * per {
            let read = OwnerReq::Read {
                stream: s.into(),
                epoch: 1,
                from,
                max_bytes: u32::MAX,
            };
            let (r, tail) = ask(&n, read, &[]).await;
            assert!(matches!(r, OwnerResp::Events), "at {from}: {r:?}");
            let b = Batch::parse(tail).unwrap();
            from += b.events().count() as u64;
        }
    }

    /// Why: a node holds owners for every stream claimed through it; past its bound it forgets
    /// the idle ones (their clients claim again: `reclaim`), never one a request holds.
    #[tokio::test]
    async fn past_its_bound_a_node_forgets_its_idle_owners_only() {
        let d = tempfile::tempdir().unwrap();
        let n = node(d.path()).await;
        let owners = Owners {
            most: 2,
            ..Owners::default()
        };
        let mesh = Mesh::of(&n);
        for (k, s) in ["a", "b", "c"].into_iter().enumerate() {
            let o = Owner::takeover(mesh.clone(), s, 1).await.unwrap();
            owners.claimed(s, 1, o);
            if k == 0 {
                // (a request holds "a")
                std::mem::forget(owners.get("a", 1).expect("a held"));
            }
        }
        assert!(owners.get("a", 1).is_some(), "a held by a request");
        assert!(owners.get("b", 1).is_none(), "b idle, forgotten");
        assert!(owners.get("c", 1).is_some());
        // a failed owner is let go of: its client claims again
        owners.failed("c", 1);
        assert!(owners.get("c", 1).is_none());
    }

    /// Why: an append stored at a majority returns its first sequence number; one every node
    /// refused or was sent nothing (down) is refused, its outcome known (rule
    /// `unknown_not_refused`): the down node counts with the refusals.
    #[tokio::test]
    async fn an_append_refused_by_the_nodes_up_is_refused() {
        let d = tempfile::tempdir().unwrap();
        let n = node(d.path()).await;
        // nodes 0 and 1 are this node (one copy, answering twice), 2 is down
        let mc = Arc::new(Mesh {
            node: Arc::downgrade(&n),
            ids: vec![1, 1, 2],
        });
        let mut o = Owner::takeover(mc.clone(), "s", 1).await.unwrap();
        assert_eq!(o.append(&batch("s", 1, 0, b"x"), false).await.unwrap(), 0);
        assert_eq!(o.append(&batch("s", 1, 1, b"y"), false).await.unwrap(), 1);
        Owner::takeover(mc, "s", 2).await.unwrap();
        let e = o.append(&batch("s", 1, 2, b"z"), false).await.unwrap_err();
        assert_eq!(
            e.downcast_ref::<Refused>(),
            Some(&Refused::Fenced(2)),
            "{e:#}"
        );
        // the down node is caught up in the background, counted (it is tried for ~35 s)
        assert!(n.owners.catch_ups() > 0);
    }

    /// Why: a node asked for an owner it does not hold answers by the stream's newest fence
    /// and floor, but only those of a majority of the stream's nodes (`newer_of`): a minority
    /// may not have heard of a newer claim.
    #[tokio::test]
    async fn a_node_holding_no_owner_answers_by_a_majority_s_fence() {
        let d = tempfile::tempdir().unwrap();
        let n = node(d.path()).await;
        let mesh = |ids: Vec<u32>| Mesh {
            node: Arc::downgrade(&n),
            ids,
        };
        Owner::takeover(Arc::new(mesh(vec![1])), "s", 5)
            .await
            .unwrap();
        // two of three (this node twice) answer; one of three (two down) is no majority
        assert_eq!(newer_of(&mesh(vec![1, 1, 2]), "s").await, Some((5, 0)));
        assert_eq!(newer_of(&mesh(vec![1, 2, 3]), "s").await, None);
        assert_eq!(newer_of(&mesh(vec![1]), "s").await, Some((5, 0)));
        assert_eq!(n.members(), vec![1]);
        let d = tempfile::tempdir().unwrap();
        let c = NodeConfig::single(3, "a", d.path().into(), "tok".into());
        assert_eq!(LocalNode::open(c).await.unwrap().members(), vec![3]);
    }

    /// Why: the claim a node forgot (restarted, evicted) is answered `reclaim` while no newer
    /// claim fenced it, `fenced` once one did, `deleted` once the stream was deleted above
    /// it: the claim's own fence or floor is no newer one (rule `no_resume`).
    #[tokio::test]
    async fn a_forgotten_claim_is_reclaimed_fenced_or_deleted() {
        let d = tempfile::tempdir().unwrap();
        let n = node(d.path()).await;
        let s = "acme/s";
        let append = |epoch| OwnerReq::Append {
            stream: s.into(),
            epoch,
            expect: Some(0),
            ckpt: false,
            told: true,
        };
        let claim = OwnerReq::Claim {
            stream: s.into(),
            epoch: 4,
        };
        assert!(matches!(
            ask(&n, claim, &[]).await.0,
            OwnerResp::Claimed { .. }
        ));
        n.owners.failed(s, 4);
        let (r, _) = ask(&n, append(4), &batch(s, 4, 0, b"x")).await;
        assert_eq!(code(&r).map(|c| c.0), Some(OwnerCode::Reclaim), "{r:?}");
        let (r, _) = ask(&n, append(3), &batch(s, 3, 0, b"x")).await;
        assert_eq!(code(&r), Some((OwnerCode::Fenced, 4)), "{r:?}");
        let del = Control::DeleteOwned {
            stream: s.into(),
            epoch: 4,
        };
        n.owner_call(1, del).await.unwrap();
        let floor = match newer_of(&Mesh::of(&n), s).await {
            Some((_, floor)) => floor,
            None => panic!("no floor"),
        };
        assert!(floor > 0);
        let (r, _) = ask(&n, append(floor - 1), &batch(s, floor - 1, 0, b"x")).await;
        assert_eq!(code(&r), Some((OwnerCode::Deleted, floor)), "{r:?}");
        let (r, _) = ask(&n, append(floor), &batch(s, floor, 0, b"x")).await;
        assert_ne!(code(&r).map(|c| c.0), Some(OwnerCode::Deleted), "{r:?}");
    }

    /// Why: a client's fork through the node's door is answered as an owner's request: refused
    /// for a stream not owned where forks are built, and said not to be in a build without them.
    #[tokio::test]
    async fn a_fork_through_the_door_is_answered_by_the_build() {
        let d = tempfile::tempdir().unwrap();
        let n = node(d.path()).await;
        let req = OwnerReq::Fork {
            from: "a".into(),
            at: 0,
            to: "b".into(),
            epoch: 1,
        };
        let f = Frame::new(Kind::Owner, 1, encode_owner(&req, &[]));
        let f = n.handle(f, crate::node::Ident::Client).await.unwrap();
        assert_eq!(f.kind, Kind::Owner);
        let (r, _) = leader0_wire::proto::decode_owner(&f.body).unwrap();
        assert!(
            matches!(&r, OwnerResp::Refused { why, .. } if why.contains("not in this build")),
            "{r:?}"
        );
    }

    /// Why: a source that answers a catch-up's fetch with nothing because it no longer holds
    /// the log (it gave the stream up when a list moved it away; a peer's fetch is served what
    /// is here, not passed on) is no source: the node behind is not told the log is gone
    /// there (found under load: a node then said it held 18 of a log it held 3 of).
    #[tokio::test]
    async fn a_source_that_no_longer_holds_the_log_marks_nothing_gone() {
        let (d, e) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let n = node(d.path()).await;
        let mut o = Owner::takeover(Mesh::of(&n), "s", 1).await.unwrap();
        for k in 0..3 {
            o.append(&batch("s", 1, k, b"e"), false).await.unwrap();
        }
        // (the same owner, its log of 3 held, asking a node that holds none of it)
        let empty = node(e.path()).await;
        o.mc = Mesh::of(&empty);
        assert!(o.sync(0, 0).await.is_err());
        let (_, held, _) = o.ask(0, &o.own(None, 0)).await.unwrap();
        assert_eq!(held, 0, "nothing marked gone");
    }

    /// Why: an owner catching up a behind node decides the first missing batch, its gone
    /// point and whether to send gone or batches (`decide::sync_*`; model `CatchUp`,
    /// `skip_trimmed`). A node with a gap below batches the source still holds is brought up
    /// through both steps.
    #[tokio::test]
    async fn a_behind_node_is_caught_up_with_gone_and_batches() {
        let d = tempfile::tempdir().unwrap();
        let n = node(d.path()).await;
        let mut o = Owner::takeover(Mesh::of(&n), "s", 1).await.unwrap();
        // (the store holds only seq 1: seq 0 was never written on this node)
        let b = Batch::parse(batch("s", 1, 1, b"y")).unwrap();
        n.store_local(&b, false).await.unwrap();
        // (the owner's log is two entries long, with the node still believing it holds none)
        o.log = vec![(1, 0)];
        o.len = 2;
        o.acked = 2;
        o.held = vec![(0, 0)];
        assert_eq!(o.sync(0, 0).await.unwrap(), 2);
    }

    /// Why: `Owner::current` asks the nodes whether any promised a newer owner or deleted the
    /// stream above it (model `Read`; rules `fence`, `delete_refuses`): a superseded owner is
    /// not current, the newest one is.
    #[tokio::test]
    async fn a_superseded_owner_is_not_current() {
        let d = tempfile::tempdir().unwrap();
        let n = node(d.path()).await;
        let old = Owner::takeover(Mesh::of(&n), "s", 1).await.unwrap();
        let new = Owner::takeover(Mesh::of(&n), "s", 2).await.unwrap();
        assert!(!old.current().await.unwrap());
        assert!(new.current().await.unwrap());
    }

    /// Why: a checkpoint appended is the stream's latest, read back with its state.
    #[tokio::test]
    async fn a_checkpoint_appended_reads_back() {
        let d = tempfile::tempdir().unwrap();
        let n = node(d.path()).await;
        let mut o = Owner::takeover(Mesh::of(&n), "s", 1).await.unwrap();
        assert_eq!(o.read_checkpoint().await.unwrap(), None);
        o.append(&batch("s", 1, 0, b"x"), false).await.unwrap();
        let state = serde_json::json!({"k": 1});
        let ev = ControlEvent::Checkpoint {
            state: state.clone(),
        }
        .encode();
        o.append(&batch("s", 1, 1, &ev), true).await.unwrap();
        assert_eq!(o.read_checkpoint().await.unwrap(), Some((1, state)));
    }
}

#[cfg(test)]
mod props_batches {
    use super::*;
    use leader0_wire::proto::Frame;
    use proptest::prelude::*;

    proptest! {
        /// Why: an owner reads a peer's batches (a fetch of its log, a fork's read): each whole
        /// with its length before it, and a body cut anywhere, or of another kind (the peer's
        /// refusal), is an error, never a panic or a batch read short.
        #[test]
        fn a_node_s_batches_read_back_and_a_cut_body_is_refused(
            n in 0usize..4, cut in any::<prop::sample::Index>(),
        ) {
            let log = LogId { stream: "s".into(), writer: OWNER.into(), epoch: 1 };
            let (mut body, mut want, mut ends) = (vec![], vec![], vec![0]);
            for k in 0..n as u64 {
                let b = Batch::encode(&log, k, &[(k, b"x")]).unwrap();
                body.extend_from_slice(&(b.len() as u32).to_le_bytes());
                body.extend_from_slice(&b);
                want.push(k);
                ends.push(body.len());
            }
            let f = |b: &[u8], kind| Frame::new(kind, 1, Bytes::copy_from_slice(b));
            let got = batches(&f(&body, Kind::Batches)).unwrap();
            prop_assert_eq!(got.iter().map(|b| b.id.first_seq).collect::<Vec<_>>(), want);
            // (cut at a batch's end: the whole ones before it; anywhere else: refused)
            let k = cut.index(body.len() + 1);
            let got = batches(&f(&body[..k], Kind::Batches));
            match ends.iter().position(|&e| e == k) {
                Some(i) => prop_assert_eq!(got.unwrap().len(), i),
                None => prop_assert!(got.is_err()),
            }
            // (a length that frames bytes that are no batch)
            prop_assert!(batches(&f(&[3, 0, 0, 0, 1, 2, 3], Kind::Batches)).is_err());
            let e = batches(&f(b"refused", Kind::Error)).unwrap_err();
            prop_assert!(e.to_string().contains("refused"));
        }
    }

    /// Why: what an owner's error answers its client: a node's refusal at a majority by its
    /// code (the SDKs say `Refused` of it), anything else an outcome not known.
    #[test]
    fn an_owner_s_error_answers_its_code() {
        let code = |e: anyhow::Error| match answer_of::<crate::addon::NoAddon>(&e) {
            OwnerResp::Refused { code, at, .. } => (code, at),
            r => panic!("{r:?}"),
        };
        assert_eq!(code(Refused::Fenced(4).into()), (OwnerCode::Fenced, 4));
        assert_eq!(code(Refused::Deleted(5).into()), (OwnerCode::Deleted, 5));
        assert_eq!(code(Refused::Malformed.into()), (OwnerCode::Malformed, 0));
        assert_eq!(code(anyhow::anyhow!("lost")), (OwnerCode::Unknown, 0));
    }

    /// Why: a coordinator's `Own` with its batch in binary is a node's request: from a client
    /// it is refused (it would write past the owner), and only a `Control::Own` is one.
    #[tokio::test]
    async fn an_owner_s_batch_to_a_peer_is_a_peer_s_alone() {
        let d = tempfile::tempdir().unwrap();
        let mut c = crate::node::NodeConfig::single(1, "a", d.path().into(), "tok".into());
        c.target_copies = 1;
        let n = LocalNode::open(c).await.unwrap();
        let own = Control::Own {
            stream: "s".into(),
            epoch: 1,
            log: vec![(1, 0)],
            batch: None,
            gone: 0,
            acked: 0,
            ckpt: None,
        };
        let frame = |own| Frame::new(Kind::Owner, 1, encode_owner(&OwnerReq::Peer { own }, b""));
        let peer = crate::node::Ident::Peer(2, 0);
        let e = n
            .handle(frame(own.clone()), crate::node::Ident::Client)
            .await
            .unwrap_err();
        assert!(e.to_string().contains("non-peer"), "{e:#}");
        let e = n.handle(frame(Control::Status), peer).await.unwrap_err();
        assert!(e.to_string().contains("Control::Own"), "{e:#}");
    }
}
