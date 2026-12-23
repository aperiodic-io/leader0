//! The owner before its coordinator was a state machine (`crate::owner` as it was before
//! spec/OWNED.md §10): the reference `model_coordinator` replays schedules against. Its quorum,
//! ranking and refusal decisions are `owner::decide::model_decide`'s independent copies of the
//! old inline logic, and its inline checks are as they were before stage 1 (`decide::took`,
//! `fenced`, `source_index`, `sync_*`, `expect_matches`, `owner_batch_matches` inline): it
//! shares no decision helper with the engine. Its transport is the host's `Mesh` (a test's
//! nodes, `Mesh::sim`), and its owners a map of its own.
#![allow(dead_code)]

use crate::control::{Edition, Tenancy};
use crate::owner::Mesh;
use crate::owner::decide::MissingOwner;
use crate::owner::decide::model_decide::{
    OldAnswer, old_adopt, old_best, old_current, old_enough, old_fetch_bound, old_from_zero,
    old_missing_owner, old_newer_of_answers, old_not_promised, old_not_taken, old_promise_answer,
    old_run_of, old_source, old_with_unknown,
};
use anyhow::{Context, Result, bail};
use bytes::Bytes;
use leader0_node::addon::Addon;
use leader0_node::owner::Copy;
use leader0_wire::client::NotSent;
use leader0_wire::owned::ControlEvent;
use leader0_wire::proto::{
    Batch, Control, ControlResp, Kind, LogId, MAX_BATCH_BYTES, MAX_EVENTS_PER_BATCH, OWNER,
    OwnerCode, OwnerReq, OwnerResp, Refused, encode_owner,
};
use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

/// The stream's owner, at one epoch.
pub struct Owner<T: Tenancy = Edition> {
    mc: Arc<Mesh<T>>,
    stream: String,
    epoch: u64,
    log: Vec<(u64, u64)>,
    len: u64,
    /// The stream's nodes (indices of the client's), how far each holds the log, and how
    /// many make a majority of them.
    held: Vec<(usize, u64)>,
    need: usize,
    /// The lists the nodes that answered this request named (`ControlResp::Copy`'s `lists`,
    /// node ids): the request is taken by a majority of each (`enough`).
    heard: std::sync::Mutex<Vec<Vec<u32>>>,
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
    /// The highest delete floor the nodes' copies named since the promises: a claim by an
    /// owner's log holds only above it (the engine's `floor_seen`).
    floor_seen: std::sync::Mutex<u64>,
}

impl<T: Tenancy> Drop for Owner<T> {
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
    old_best(copies)
}

/// The node a tell's round `round` catches nodes up from (`Owner::tell`): the next, round by
/// round, of those `held` says hold the log through `len` (one that held it may have gone);
/// None if none does: a node never catches up from itself.
fn source(held: &[(usize, u64)], len: u64, round: usize) -> Option<usize> {
    old_source(held, len, round)
}

/// Whether a copy's runs are a log of the owner's: none, or the first from 0 (else `run_of`
/// finds no run below it). One that is not is passed over as malformed, never taken over.
#[doc(hidden)] // (an addon's fork: `addon::Addon::fork`)
pub fn from_zero(log: &[(u64, u64)]) -> bool {
    old_from_zero(log)
}

/// The epoch of the run that holds `seq`, and where that run ends.
#[doc(hidden)] // (an addon's fork: `addon::Addon::fork`)
pub fn run_of(log: &[(u64, u64)], seq: u64) -> (u64, u64) {
    old_run_of(log, seq)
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
    old_fetch_bound(log, len, seq)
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
    old_not_taken(&why, unsent, nodes, got, need)
}

impl<T: Tenancy> Owner<T> {
    /// Takes the stream over at `epoch`, above every owner before it (a clock in nanoseconds
    /// is: `Client::own`). A majority of the stream's nodes must promise (model rule
    /// `majority_tail`): the owner takes the best of their copies, and makes a majority hold
    /// it as its own log before it returns. Refused (`Refused::Fenced`) if a majority promised
    /// a newer owner, and `Refused::Deleted` if the stream is deleted below `epoch`.
    pub async fn takeover(mc: Arc<Mesh<T>>, stream: &str, epoch: u64) -> Result<Owner<T>> {
        let promise = Control::Promise {
            stream: stream.into(),
            epoch,
        };
        let (nodes, answers) = ask_all(&mc, stream, &promise).await?;
        let need = nodes / 2 + 1;
        let mut copies = vec![];
        let mut why = vec![];
        let mut heard = vec![];
        let mut top = 0;
        for (node, a) in answers {
            if let Some(a) = &a {
                heard.extend(a.4.iter().cloned());
                top = top.max(a.5);
            }
            let answer = a.map(|(log, held, refused, ckpt, _, _)| (log, held, refused, ckpt));
            match old_promise_answer(node, answer) {
                OldAnswer::Copy(copy) => copies.push(copy),
                OldAnswer::Refused(r) => why.push(r),
                OldAnswer::None => {}
            }
        }
        let promised: Vec<usize> = copies.iter().map(|c| c.node).collect();
        // (the fence-set rule, OwnedWriter `fence_set`/`owned_log`: with no owner's log handed
        // over, every node of the stream and of each list named; else a majority)
        // (an owner's log of this generation: every run at or above the highest floor named)
        let owner_held =
            (copies.iter()).any(|c| !c.log.is_empty() && c.log.iter().all(|r| r.0 >= top));
        let of = (promised.iter())
            .filter_map(|&i| mc.ids.get(i).copied())
            .collect::<Vec<_>>();
        let claimed = match owner_held {
            true => enough(&mc.ids, &promised, need, &heard),
            false => promised.len() >= nodes && heard.iter().flatten().all(|id| of.contains(id)),
        };
        if !claimed {
            let want = if owner_held { need } else { nodes.max(need) };
            let e = not_promised(why, &mc.ids, &heard, promised.len(), want);
            return Err(match owner_held || nodes <= 2 {
                true => e,
                false => e.context(format!(
                    "no owner has held the stream: a claim needs all {nodes} of its nodes' \
                     promises, as a plain writer's batch may be on one node alone"
                )),
            });
        }
        // (each promise asked again, before any node takes the log: OwnedWriter `asks_twice`)
        if !owner_held {
            let asks = (0..mc.node_count()).map(|n| mc.control(n, promise.clone()));
            let (mut why, mut of, mut stood) = (vec![], BTreeSet::new(), 0);
            for (n, a) in futures::future::join_all(asks)
                .await
                .into_iter()
                .enumerate()
            {
                let Ok(ControlResp::Copy {
                    refused,
                    lists,
                    floor,
                    ..
                }) = a
                else {
                    continue;
                };
                heard.extend(lists);
                top = top.max(floor);
                match refused.filter(|r| *r != Refused::Fenced(epoch)) {
                    Some(r) => why.push(r),
                    None => {
                        stood += 1;
                        of.extend(mc.ids.get(n).copied());
                    }
                }
            }
            if stood < nodes || heard.iter().flatten().any(|id| !of.contains(id)) {
                let e = not_promised(why, &mc.ids, &heard, stood, nodes.max(need));
                return Err(e.context("a node's promise did not stand when asked again"));
            }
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
            floor_seen: std::sync::Mutex::new(top),
        };
        // the copy taken is now the owner's log: a majority takes it, with what it lacks of
        // it. A node that missed a delete hands over what the delete forgot, which the nodes
        // that have it refuse: the copies that name a log below the floor they refuse by are
        // passed over, and the best of the others taken (model rule `delete_refuses`)
        // (from the highest floor a promise named: rule `live_log`)
        let mut floor = top;
        loop {
            // the best copy past `floor`, its runs cut where it holds them, and the latest
            // checkpoint a copy handed over with its node (the model's `Promise`: a node's is
            // acknowledged, so the owner's log holds it)
            let adopted = old_adopt(&copies, floor, epoch);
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
            // (and still claimed at that floor: a delete since makes the owner's log handed
            // over a deleted generation's, rules `owned_log`, `live_log`)
            let at = floor.max(*o.floor_seen.lock().expect("unpoisoned"));
            let owner_held =
                (copies.iter()).any(|c| !c.log.is_empty() && c.log.iter().all(|r| r.0 >= at));
            let heard = o.heard.lock().expect("unpoisoned").clone();
            let claimed = match owner_held {
                true => enough(&o.mc.ids, &promised, need, &heard),
                false => {
                    promised.len() >= nodes && heard.iter().flatten().all(|id| of.contains(id))
                }
            };
            if !claimed {
                let want = if owner_held { need } else { nodes.max(need) };
                let e = not_promised(vec![], &o.mc.ids, &heard, promised.len(), want);
                return Err(match owner_held || nodes <= 2 {
                    true => e,
                    false => e.context(format!(
                        "no owner has held the stream: a claim needs all {nodes} of its nodes' \
                         promises, as a plain writer's batch may be on one node alone"
                    )),
                });
            }
            if o.enough(&synced) {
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
                let fence = match self.mc.control(n, owned.clone()).await {
                    Ok(ControlResp::Copy { fence, lists, .. }) => {
                        self.heard.lock().expect("unpoisoned").extend(lists);
                        fence
                    }
                    _ => return None,
                };
                let deleted = self.mc.control(n, floor.clone()).await.ok()?.deleted()?;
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
        Ok(old_current(self.epoch, &said))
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
                    if held >= end {
                        got.push(i);
                    }
                }
                Ok((_, _, Some(r))) => why.push(r),
                Err(e) => unsent += e.downcast_ref::<NotSent>().is_some() as usize,
            }
        }
        // a node behind (down for a while) takes what it lacks from one that holds it
        if !self.enough(&got) {
            let from = self.held.iter().position(|h| h.1 >= end);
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
        let fenced = why.iter().any(|r| matches!(r, Refused::Fenced(_)));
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
            floor_seen: std::sync::Mutex::new(*self.floor_seen.lock().expect("unpoisoned")),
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
            let asked = futures_lite(nodes.iter().map(|&n| mc.control(n, own.clone())));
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
            handed: false,
        }
    }

    async fn ask(
        &self,
        node: usize,
        c: &Control,
    ) -> Result<(Vec<(u64, u64)>, u64, Option<Refused>)> {
        match self.mc.control(node, c.clone()).await? {
            ControlResp::Copy {
                log,
                held,
                refused,
                lists,
                floor,
                ..
            } => {
                self.heard.lock().expect("unpoisoned").extend(lists);
                let mut seen = self.floor_seen.lock().expect("unpoisoned");
                *seen = (*seen).max(floor);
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
            let first = got
                .first()
                .map_or(run_of(&self.log, held).1, |b| b.id.first_seq);
            // (each request with the end the node then holds the log to)
            let gone = first.min(self.len);
            let sends: Vec<(Control, u64)> = match first > held {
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
pub async fn fetch_log<T: Tenancy>(
    mc: &Mesh<T>,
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
    for x in batches(&mc.call(from, c).await?)? {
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
/// majority of each list of `lists` (node ids) that the nodes that answered named
/// (crates/models/src/owned.rs, OwnedCopies rule `joint`: as the copies change, a majority of
/// the old number and one of the new may share no node, and two owners each acknowledge).
fn enough(ids: &[u32], took: &[usize], need: usize, lists: &[Vec<u32>]) -> bool {
    old_enough(ids, took, need, lists)
}

/// A takeover `promised` nodes promised, not what it needs (`enough`): refused as `refused`
/// says when fewer than `need` promised. Enough of them but not a majority of each list their
/// nodes named is no refusal (a minority's fence was the takeover's to outbid): the stream's
/// nodes changed under it, and a claim again reads them afresh.
fn not_promised(
    why: Vec<Refused>,
    ids: &[u32],
    lists: &[Vec<u32>],
    promised: usize,
    need: usize,
) -> anyhow::Error {
    old_not_promised(&why, ids, lists, promised, need)
}

/// `e`, told to take over again if a list of `lists` names a node not among `ids` (the
/// cluster's nodes as the owner's mesh knew them at its takeover, `Mesh::of`): a node added
/// since, which this owner never asks, so no request of it is ever taken.
fn with_unknown(e: anyhow::Error, ids: &[u32], lists: &[Vec<u32>]) -> anyhow::Error {
    old_with_unknown(e, ids, lists)
}

/// The stream's nodes the client reaches, each asked `c` at once: how many nodes the stream
/// has, and each one's copy as it answered, with the lists it named (None: not one of the
/// stream's, or no answer).
#[doc(hidden)] // (an addon's fork: `addon::Addon::fork`)
pub async fn ask_all<T: Tenancy>(
    mc: &Mesh<T>,
    stream: &str,
    c: &Control,
) -> Result<(
    usize,
    Vec<(
        usize,
        Option<(
            Vec<(u64, u64)>,
            u64,
            Option<Refused>,
            Option<u64>,
            Vec<Vec<u32>>,
            u64,
        )>,
    )>,
)> {
    let ask_nodes = Control::Nodes {
        stream: stream.into(),
    };
    let mut nodes = None;
    for n in 0..mc.node_count() {
        let said = mc.control(n, ask_nodes.clone()).await;
        nodes = said.ok().and_then(|r| r.nodes_now());
        if nodes.is_some() {
            break;
        }
    }
    let nodes = nodes.context("no node said which nodes the stream has")?;
    let asks = (0..mc.node_count()).map(|n| async move {
        match mc.control(n, c.clone()).await {
            Ok(ControlResp::Copy {
                log,
                held,
                refused,
                ckpt,
                lists,
                floor,
                ..
            }) => Ok((n, Some((log, held, refused, ckpt, lists, floor)))),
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
pub struct Owners<T: Tenancy = Edition> {
    held: parking_lot::Mutex<HashMap<(String, u64), Pen<T>>>,
    /// How many of its owners' tells run in the background, catching nodes up (`Owner::tell`).
    live: Arc<std::sync::atomic::AtomicUsize>,
    /// Owners it holds at most before it forgets idle ones (`MOST`).
    most: usize,
    /// The streams a fork copies into on this node, each locked while it does: a fork asked
    /// again (its client gave up; the node goes on) waits for the one running.
    forks: parking_lot::Mutex<HashMap<String, std::sync::Weak<tokio::sync::Mutex<()>>>>,
}

impl<T: Tenancy> Default for Owners<T> {
    fn default() -> Owners<T> {
        Owners {
            held: Default::default(),
            live: Default::default(),
            most: MOST,
            forks: Default::default(),
        }
    }
}

/// An owner a request holds while it uses it.
type Pen<T> = Arc<tokio::sync::Mutex<Owner<T>>>;

/// Owners a node holds at most before it forgets idle ones.
const MOST: usize = 4096;

impl<T: Tenancy> Owners<T> {
    /// How many of this node's owners' tells run in the background, catching nodes up.
    pub fn catch_ups(&self) -> usize {
        self.live.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// The owner of the claim of `stream` at `epoch`, if this node holds it (a superseded
    /// one too: it reads its log, and the nodes refuse its appends).
    fn get(&self, stream: &str, epoch: u64) -> Option<Pen<T>> {
        self.held.lock().get(&(stream.into(), epoch)).cloned()
    }

    /// Holds `owner`, of the claim of `stream` at `epoch`; past `most`, the owners no request
    /// holds are forgotten (their clients claim again).
    fn claimed(&self, stream: &str, epoch: u64, owner: Owner<T>) {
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
async fn newer_of<T: Tenancy>(mc: &Mesh<T>, stream: &str) -> Option<(u64, u64)> {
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
            let fence = match mc.control(n, owned.clone()).await {
                Ok(ControlResp::Copy { fence, .. }) => fence,
                _ => return None,
            };
            Some((fence, mc.control(n, floor.clone()).await.ok()?.deleted()?))
        }
    });
    let said: Vec<(u64, u64)> = futures_lite(asks).await.into_iter().flatten().collect();
    old_newer_of_answers(&said, mc.node_count())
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
fn answer_of<T: Tenancy>(e: &anyhow::Error) -> OwnerResp {
    let why = format!("{e:#}");
    if let Some((code, at)) = <T::Addon as Addon>::fork_refused(e) {
        return refusal(code, at, why);
    }
    match e.downcast_ref::<Refused>() {
        Some(Refused::Fenced(f)) => refusal(OwnerCode::Fenced, *f, why),
        Some(Refused::Deleted(f)) => refusal(OwnerCode::Deleted, *f, why),
        Some(Refused::Malformed) => refusal(OwnerCode::Malformed, 0, why),
        Some(Refused::Written) => refusal(OwnerCode::Exists, 0, why),
        None => refusal(OwnerCode::Unknown, 0, why),
    }
}

/// Answers an owned stream's request on this node (`Kind::Owner`; the model's `Serve`): its
/// owner's answer, then the tail (a read's batch). `tail`: an append's batch.
pub async fn serve<T: Tenancy>(
    owners: &Owners<T>,
    mesh: &(dyn Fn() -> Arc<Mesh<T>> + Send + Sync),
    req: OwnerReq,
    tail: Bytes,
) -> Bytes {
    let (head, tail) = match serve_(owners, mesh, req, tail).await {
        Ok(r) => r,
        Err(e) => (answer_of::<T>(&e), Bytes::new()),
    };
    encode_owner(&head, &tail)
}

async fn serve_<T: Tenancy>(
    owners: &Owners<T>,
    mesh: &(dyn Fn() -> Arc<Mesh<T>> + Send + Sync),
    req: OwnerReq,
    tail: Bytes,
) -> Result<(OwnerResp, Bytes)> {
    let (stream, epoch) = match &req {
        OwnerReq::Claim { stream, epoch } => {
            let o = Owner::takeover(mesh(), stream, *epoch).await?;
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
            // (a fork's owner is the host's: the schedules ask none, and no build here has one)
            let _ = <T::Addon as Addon>::fork(&crate::owner::Forks(mesh()), from, *at, to, *epoch)
                .await?;
            bail!("a fork's owner is the new host's");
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
        let a = match old_missing_owner(epoch, newer_of(&mesh(), stream).await) {
            MissingOwner::Deleted(floor) => refusal(
                OwnerCode::Deleted,
                floor,
                "the stream is deleted above the claim",
            ),
            MissingOwner::Fenced(fence) => refusal(
                OwnerCode::Fenced,
                fence,
                "a newer claim took the stream over",
            ),
            MissingOwner::Reclaim => refusal(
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
            if expect.is_some_and(|x| x != o.len) {
                let why = format!("the owner's next sequence number is {}", o.len);
                return Ok((refusal(OwnerCode::SeqMismatch, o.len, why), Bytes::new()));
            }
            // (the client's batch: of this owner's log at its next number, rule `expect_seq`)
            let b = Batch::parse(tail.clone())?;
            let log = &b.id.log;
            if log.stream != *stream
                || log.writer != OWNER
                || log.epoch != epoch
                || b.id.first_seq != o.len
            {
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
