//! An owned stream's owner on a node (complexity audit S5; crates/models/src/owner_rpc.rs,
//! `OwnerRpc`): an SDK asks any node (`Kind::Owner`, `OwnerReq`) and the node runs the owner
//! for it, one call an operation (`serve`, the model's `Serve`). The owner is the one the SDKs
//! ran (`Owner::takeover` is the owned protocol's `Promise` and `Own` actions, `Owner::append`
//! its `Append` and `Adopt`: crates/models/src/owned.rs, `OwnedStreams`; each node's side is
//! `owned::Copy`), moved here: it talks to each of the stream's nodes itself (`Mesh`), this
//! one among them.
//!
//! Its decisions are a state machine's (`owned::coordinator::Coordinator`, spec/OWNED.md §10):
//! this module is its host. It sends what the coordinator returns to the nodes, feeds their
//! answers back as they come (`drive`), waits and times out where it asks, starts the
//! background tells it returns, and keeps the owners by claim (`Owners`). It holds no
//! per-stream task, timer or heartbeat: a tell runs only while it brings nodes up.
//!
//! Its log is runs of (owner epoch, first sequence number): the log of the copy it took over,
//! cut where that copy held it, then its own epoch's. A batch is acknowledged once a majority
//! of the stream's nodes hold the log through it.

use crate::addon::{Addon, NoAddon};
use crate::node::LocalNode;
use crate::owned::coordinator::{
    Action, Acts, Answer, Coordinator, DEPTH, Done, Event, Reply, Request, missing,
};
use crate::owned::decide;
use anyhow::{Context, Result, bail};
use bytes::Bytes;
use leader0_wire::proto::{
    Batch, Control, ControlResp, Kind, LogId, OWNER, OwnerCode, OwnerReq, OwnerResp, Refused,
    encode_owner,
};
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Weak};

pub use crate::owned::coordinator::TOLD_WAIT;

/// The nodes an owner on this node asks (`Owner::takeover`'s, by index): every node of the
/// cluster as this one lists them, itself among them; a node that is not one of the stream's
/// refuses an owner's request (`Node::owned_control`), and is passed over.
pub struct Mesh<A: Addon = NoAddon> {
    node: Weak<LocalNode<A>>,
    pub(crate) ids: Vec<u32>,
    /// The nodes a differential test answers for (`owned::coordinator::model_coordinator`).
    #[cfg(test)]
    net: Option<Arc<dyn Net>>,
}

/// A test's nodes: node `id`'s answer to `c`, as `LocalNode::owner_call` gives it.
#[cfg(test)]
pub(crate) trait Net: Send + Sync {
    fn call(
        &self,
        id: u32,
        c: Control,
    ) -> Pin<Box<dyn Future<Output = Result<leader0_wire::proto::Frame>> + Send>>;
}

impl<A: Addon> Mesh<A> {
    pub fn of(node: &Arc<LocalNode<A>>) -> Arc<Mesh<A>> {
        Arc::new(Mesh {
            node: Arc::downgrade(node),
            ids: node.members(),
            #[cfg(test)]
            net: None,
        })
    }

    /// The nodes `ids` as `node` reaches them (a test's: one listed twice answers twice).
    #[cfg(test)]
    pub(crate) fn with(node: &Arc<LocalNode<A>>, ids: Vec<u32>) -> Arc<Mesh<A>> {
        Arc::new(Mesh {
            node: Arc::downgrade(node),
            ids,
            net: None,
        })
    }

    /// The nodes `ids`, answered by `net`.
    #[cfg(test)]
    pub(crate) fn sim(ids: Vec<u32>, net: Arc<dyn Net>) -> Arc<Mesh<A>> {
        Arc::new(Mesh {
            node: Weak::new(),
            ids,
            net: Some(net),
        })
    }

    /// The node's count of its owners' catch-ups running (`Owners::catch_ups`).
    #[doc(hidden)] // (an addon's tests)
    pub fn live(&self) -> Arc<AtomicUsize> {
        self.node
            .upgrade()
            .map(|n| n.owners.live.clone())
            .unwrap_or_default()
    }

    pub(crate) fn node_count(&self) -> usize {
        self.ids.len()
    }

    /// Node `i`'s answer to `c`: this node's own, or a peer's (an error that is `NotSent`: it
    /// could not be dialled, and was sent nothing).
    pub(crate) async fn call(&self, i: usize, c: Control) -> Result<leader0_wire::proto::Frame> {
        #[cfg(test)]
        if let Some(net) = &self.net {
            return net.call(self.ids[i], c).await;
        }
        let node = self.node.upgrade().context("the node stopped")?;
        node.owner_call(self.ids[i], c).await
    }

    /// What a reader of this node reads (`c`, a read: of a stream it does not hold, one of
    /// the stream's nodes answers).
    pub async fn read(&self, c: &Control) -> Result<leader0_wire::proto::Frame> {
        let node = self.node.upgrade().context("the node stopped")?;
        node.owner_read(c.clone()).await
    }

    pub(crate) async fn control(&self, i: usize, c: Control) -> Result<ControlResp> {
        let f = self.call(i, c).await?;
        anyhow::ensure!(
            f.kind == Kind::ControlResp,
            "{}",
            String::from_utf8_lossy(&f.body)
        );
        Ok(serde_json::from_slice(&f.body)?)
    }

    /// A coordinator's send to node `i` (`Action::Send`), and its answer.
    async fn exec(&self, i: usize, req: Request) -> Reply {
        match req {
            Request::Control(c) => Ok(Answer::Resp(self.control(i, c).await?)),
            Request::Fetch(c) => Ok(Answer::Batches(batches(&self.call(i, c).await?)?)),
        }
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

/// The stream's owner, at one epoch: its coordinator (`owned::coordinator`), the nodes it
/// asks, and its count of the tells it started (`Owner::tell`'s copies: a background
/// catch-up stops once a newer one covers it, or the owner is dropped).
pub struct Owner<A: Addon = NoAddon> {
    mc: Arc<Mesh<A>>,
    co: Coordinator,
    tells: Arc<AtomicU64>,
    /// How many of the node's owners' tells run in the background (`catch_ups`).
    live: Arc<AtomicUsize>,
    /// The appends `serve` has in flight (`Coordinator::pipe`), and who drives them.
    lane: Arc<Lane>,
}

impl<A: Addon> Drop for Owner<A> {
    /// (the owner's background tells stop at their next request: none outlives it)
    fn drop(&mut self) {
        self.tells.fetch_add(1, SeqCst);
    }
}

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

/// The tells an operation started (at most one: its outcome's).
type Tells = smallvec::SmallVec<[Coordinator; 1]>;

/// A send of a coordinator in flight, or its wait: the event it ends in.
type Flying = Pin<Box<dyn Future<Output = Event> + Send>>;

/// The sends and waits in flight, in the order made: an answered one leaves (a catch-up of N
/// batches, one send at a time, holds one, not N). Each pass polls every one, as the joins
/// before the engine did, so a send ready at once holds no later one back; what a pass finds
/// ready is given in the order made.
#[derive(Default)]
struct Flight {
    flying: smallvec::SmallVec<[Flying; 3]>,
    ready: smallvec::SmallVec<[Event; 3]>,
}

impl Flight {
    fn push(&mut self, f: Flying) {
        self.flying.push(f);
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.flying.len() + self.ready.len()
    }

    fn is_empty(&self) -> bool {
        self.flying.is_empty() && self.ready.is_empty()
    }

    /// The next event; None with nothing in flight.
    async fn next(&mut self) -> Option<Event> {
        if self.ready.is_empty() && !self.flying.is_empty() {
            let (flying, ready) = (&mut self.flying, &mut self.ready);
            std::future::poll_fn(|cx| {
                flying.retain_mut(|f| match f.as_mut().poll(cx) {
                    std::task::Poll::Ready(e) => {
                        ready.push(e);
                        false
                    }
                    std::task::Poll::Pending => true,
                });
                match ready.is_empty() {
                    true => std::task::Poll::Pending,
                    false => std::task::Poll::Ready(()),
                }
            })
            .await;
        }
        (!self.ready.is_empty()).then(|| self.ready.remove(0))
    }
}

/// Runs coordinator `co`'s operation from its first actions `acts` to its outcome: each send
/// at once, each answer fed back as it comes, in the order the sends were made when several
/// are ready (`Owner`'s old joins: a round is decided once all of it answered, which the
/// coordinator waits for). A tell it returns is pushed to `tells_out` for the caller to start;
/// `tells` is the owner's count, which supersedes a tell's copy. Dropping the future drops
/// the sends in flight: the coordinator then holds the operation it was in, whose answers
/// are stale to the next (model rule `match_call`).
async fn drive<A: Addon>(
    mc: &Arc<Mesh<A>>,
    co: &mut Coordinator,
    acts: Acts,
    tells: &AtomicU64,
    tells_out: &mut Tells,
) -> Done {
    let mut flying = Flight::default();
    let mut batch = acts;
    loop {
        // (the actions in order; what a step returns comes after those before it)
        while !batch.is_empty() {
            let mut next = Acts::new();
            for a in batch.drain(..) {
                match a {
                    Action::Send { call, node, req } => {
                        let mc = mc.clone();
                        flying.push(Box::pin(async move {
                            let reply = mc.exec(node, req).await;
                            Event::Answered { call, reply }
                        }));
                    }
                    Action::Superseded { op } => {
                        let yes = tells.load(SeqCst) != co.this();
                        next.extend(co.step(Event::Superseded { op, yes }));
                    }
                    Action::Sleep { op, wait } => flying.push(Box::pin(async move {
                        tokio::time::sleep(wait).await;
                        Event::Woke { op }
                    })),
                    Action::Deadline { op, wait } => flying.push(Box::pin(async move {
                        tokio::time::sleep(wait).await;
                        Event::TimedOut { op }
                    })),
                    Action::Tell => tells_out.push(co.tell_copy()),
                    Action::Done(d) => return d,
                }
            }
            batch = next;
        }
        let Some(e) = flying.next().await else {
            // (nothing in flight and no outcome: the coordinator waits for nothing)
            return Done::Failed(anyhow::anyhow!("the coordinator stopped"));
        };
        batch = co.step(e);
    }
}

/// Starts each tell's copy in `copies` in the background (`Coordinator::tell`), numbered by
/// the owner's count `tells` (a newer one, or the owner's drop, supersedes it), counted in
/// `live` until it ends, however it ends.
fn start_tells<A: Addon>(
    mc: &Arc<Mesh<A>>,
    copies: Tells,
    tells: &Arc<AtomicU64>,
    live: &Arc<AtomicUsize>,
) {
    for mut copy in copies {
        let this = tells.fetch_add(1, SeqCst) + 1;
        copy.set_tell(this);
        live.fetch_add(1, SeqCst);
        let (mc, tells, live) = (mc.clone(), tells.clone(), live.clone());
        tokio::spawn(async move {
            struct Live(Arc<AtomicUsize>);
            impl Drop for Live {
                fn drop(&mut self) {
                    self.0.fetch_sub(1, SeqCst);
                }
            }
            let _live = Live(live);
            let acts = copy.tell();
            drive(&mc, &mut copy, acts, &tells, &mut Tells::new()).await;
        });
    }
}

/// How long an append waits to be admitted (`serve`): for the appends before it, requested
/// first but not arrived yet (its `expect` past the owner's next number: requests sent
/// together, a fraction of a millisecond apart), or for one of the `DEPTH` in flight to
/// settle. Then it is answered as it is (`SeqMismatch`, or refused). With none in flight it
/// waits for nothing. Limitation: two appends sent together to an owner with none in flight
/// may arrive apart, and the later is then refused `SeqMismatch`, as before pipelining.
const ADMIT_WAIT: std::time::Duration = std::time::Duration::from_millis(50);

/// The appends of an owner `serve` has in flight (`Coordinator::pipe`, model `OwnerPipeline`),
/// without a task of their own: the sends in flight are parked here, and a request that
/// waits for its outcome takes them and drives them (feeding each answer to the coordinator
/// under the owner's lock, settling every request's outcome), and parks them again once its
/// own is settled; another waiting takes them up. A request dropped before its outcome
/// (its caller gone) parks them too, and the owner then takes no other append
/// (`Coordinator::abandon`: its outcome is not known, as before pipelining).
#[derive(Default)]
struct Lane {
    st: parking_lot::Mutex<LaneState>,
    wake: tokio::sync::Notify,
}

#[derive(Default)]
struct LaneState {
    /// The sends in flight; None while a request drives them.
    flight: Option<Flight>,
    /// The actions of appends admitted since the driver last looked, for it to start.
    inbox: Vec<Action>,
    /// The appends in flight whose requests wait, by number, in order.
    waiting: std::collections::VecDeque<u64>,
    /// The outcomes settled, for their requests to take.
    settled: Vec<(u64, Result<u64>)>,
    /// A request was dropped before its append's outcome.
    abandoned: bool,
}

impl Lane {
    /// Admits append `seq`, its first actions `acts`, for a request to wait for.
    fn admit(&self, seq: u64, acts: Acts) {
        let mut st = self.st.lock();
        if st.flight.is_none() && st.inbox.is_empty() && st.waiting.is_empty() {
            st.flight = Some(Flight::default());
        }
        st.inbox.extend(acts);
        st.waiting.push_back(seq);
        drop(st);
        self.wake.notify_waiters();
    }

    /// Whether a request was dropped before its append's outcome (and forgets it).
    fn take_abandoned(&self) -> bool {
        std::mem::take(&mut self.st.lock().abandoned)
    }

    /// The outcome of a step, `d`: append `seq` stored settles it; a failure is the first in
    /// flight's, and every one after it fails too (`poison_later`), its outcome not known.
    fn settle(st: &mut LaneState, d: Done) {
        match d {
            Done::Stored(seq) => {
                if let Some(k) = st.waiting.iter().position(|&s| s == seq) {
                    st.waiting.remove(k);
                    st.settled.push((seq, Ok(seq)));
                }
            }
            d => {
                let mut e = Some(d.other());
                for seq in std::mem::take(&mut st.waiting) {
                    let e = e.take().unwrap_or_else(|| {
                        anyhow::anyhow!("an earlier append's outcome is unknown: take over again")
                    });
                    st.settled.push((seq, Err(e)));
                }
            }
        }
    }
}

/// A request waiting for its append's outcome (`Lane`): the sends while it drives them, put
/// back however it ends; dropped before its outcome, the owner takes no other append.
struct Waiter<'a> {
    lane: &'a Lane,
    seq: u64,
    flight: Option<Flight>,
    done: bool,
}

impl Waiter<'_> {
    fn park(&mut self) {
        if let Some(f) = self.flight.take() {
            self.lane.st.lock().flight = Some(f);
            self.lane.wake.notify_waiters();
        }
    }
}

impl Drop for Waiter<'_> {
    fn drop(&mut self) {
        self.park();
        if !self.done {
            let mut st = self.lane.st.lock();
            st.waiting.retain(|&s| s != self.seq);
            st.abandoned = true;
            drop(st);
            self.lane.wake.notify_waiters();
        }
    }
}

/// Append `seq`'s outcome (`serve`), driving the owner's sends in flight while no other
/// request does.
async fn piped<A: Addon>(pen: &Pen<A>, lane: &Lane, seq: u64) -> Result<u64> {
    let mut me = Waiter {
        lane,
        seq,
        flight: None,
        done: false,
    };
    loop {
        let wake = lane.wake.notified();
        tokio::pin!(wake);
        wake.as_mut().enable();
        {
            let mut st = lane.st.lock();
            if let Some(k) = st.settled.iter().position(|x| x.0 == seq) {
                me.done = true;
                return st.settled.swap_remove(k).1;
            }
            me.flight = st.flight.take();
        }
        match me.flight.is_some() {
            true => drive_lane(pen, &mut me).await,
            false => wake.await,
        }
        me.park();
    }
}

/// Drives the lane's sends until `me`'s append is settled: the actions of appends admitted
/// meanwhile started, each answer fed to the coordinator, its outcomes settled.
async fn drive_lane<A: Addon>(pen: &Pen<A>, me: &mut Waiter<'_>) {
    let lane = me.lane;
    loop {
        let wake = lane.wake.notified();
        tokio::pin!(wake);
        wake.as_mut().enable();
        let inbox = {
            let st = &mut *lane.st.lock();
            if st.settled.iter().any(|x| x.0 == me.seq) {
                return;
            }
            std::mem::take(&mut st.inbox)
        };
        let flight = me.flight.as_mut().expect("driving");
        if !inbox.is_empty() {
            let o = pen.lock().await;
            start(&o.mc, flight, inbox);
            continue;
        }
        if flight.is_empty() {
            wake.await;
            continue;
        }
        let e = tokio::select! {
            e = flight.next() => e,
            () = &mut wake => continue,
        };
        let Some(e) = e else { continue };
        let mut o = pen.lock().await;
        let mut batch = o.co.step(e);
        let mut tells = Tells::new();
        while !batch.is_empty() {
            let mut next = Acts::new();
            for a in batch.drain(..) {
                match a {
                    Action::Tell => tells.push(o.co.tell_copy()),
                    Action::Done(d) => Lane::settle(&mut lane.st.lock(), d),
                    Action::Superseded { op } => {
                        let yes = o.tells.load(SeqCst) != o.co.this();
                        next.extend(o.co.step(Event::Superseded { op, yes }));
                    }
                    a => start(&o.mc, flight, [a].into_iter().collect()),
                }
            }
            batch = next;
        }
        let o = &*o;
        start_tells(&o.mc, tells, &o.tells, &o.live);
        lane.wake.notify_waiters();
    }
}

/// Starts each send and wait of `acts` in `flight` (`drive`'s).
fn start<A: Addon>(mc: &Arc<Mesh<A>>, flight: &mut Flight, acts: Vec<Action>) {
    for a in acts {
        match a {
            Action::Send { call, node, req } => {
                let mc = mc.clone();
                flight.push(Box::pin(async move {
                    let reply = mc.exec(node, req).await;
                    Event::Answered { call, reply }
                }));
            }
            Action::Sleep { op, wait } => flight.push(Box::pin(async move {
                tokio::time::sleep(wait).await;
                Event::Woke { op }
            })),
            Action::Deadline { op, wait } => flight.push(Box::pin(async move {
                tokio::time::sleep(wait).await;
                Event::TimedOut { op }
            })),
            a => unreachable!("an append's first actions are its sends: {a:?}"),
        }
    }
}

impl<A: Addon> Owner<A> {
    /// Takes the stream over at `epoch`, above every owner before it (a clock in nanoseconds
    /// is: `Client::own`). A majority of the stream's nodes must promise (model rule
    /// `majority_tail`): the owner takes the best of their copies, and makes a majority hold
    /// it as its own log before it returns. Refused (`Refused::Fenced`) if a majority promised
    /// a newer owner, and `Refused::Deleted` if the stream is deleted below `epoch`.
    pub async fn takeover(mc: Arc<Mesh<A>>, stream: &str, epoch: u64) -> Result<Owner<A>> {
        let live = mc.live();
        let (co, acts) = Coordinator::takeover(stream, epoch, mc.ids.clone());
        let mut o = Owner {
            mc,
            co,
            tells: Default::default(),
            live,
            lane: Default::default(),
        };
        o.run(acts).await?.claimed()?;
        Ok(o)
    }

    /// A look's outcome, run on the owner's copy `co` (it starts no tell).
    async fn look(&self, mut co: Coordinator, acts: Acts) -> Done {
        drive(&self.mc, &mut co, acts, &self.tells, &mut Tells::new()).await
    }

    /// The coordinator's operation from `acts` to its outcome, its tells started.
    async fn run(&mut self, acts: Acts) -> Result<Done> {
        let mut tells = Tells::new();
        let done = drive(&self.mc, &mut self.co, acts, &self.tells, &mut tells).await;
        start_tells(&self.mc, tells, &self.tells, &self.live);
        Ok(done)
    }

    /// Whether this owner still holds the stream, as its nodes answer a read that promises
    /// nothing (`Control::Owned`, `Control::Floor`): a majority answers, none promised a newer
    /// owner, and none deleted the stream above this owner. Then no other owner appended and
    /// no delete took the log, and what this owner knows of the log is all of it. Asking
    /// writes nothing and fences no one (a reader may ask: `Need::Read`).
    pub async fn current(&self) -> Result<bool> {
        let mut co = self.co.scratch();
        let acts = co.current();
        self.look(co, acts).await.current()
    }

    /// The sequence number the next event takes: every one below it is acknowledged.
    #[allow(clippy::len_without_is_empty)] // (a length, never asked if empty)
    pub fn len(&self) -> u64 {
        self.co.len()
    }

    /// The stream's latest checkpoint the owner knows, read: (sequence number, its state),
    /// from the node that handed it over at the takeover, which keeps it (retention takes
    /// no other node's checkpoint either, but one with none may have taken it), or for the
    /// owner's own from any node of its log.
    pub async fn read_checkpoint(&self) -> Result<Option<(u64, serde_json::Value)>> {
        let mut co = self.co.scratch();
        let acts = co.read_checkpoint();
        self.look(co, acts).await.checkpoint()
    }

    /// The stream's last event if it is a handoff and retention left it: (sequence number,
    /// from, to, note). A handoff followed by any event is no longer the last word.
    pub async fn last_handoff(&self) -> Result<Option<(u64, u64, String, String)>> {
        let mut co = self.co.scratch();
        let acts = co.last_handoff();
        self.look(co, acts).await.handoff()
    }

    /// Appends `events` (time in µs, payload) as `append` does.
    pub async fn append_as(&mut self, events: &[(u64, &[u8])], ckpt: bool) -> Result<u64> {
        let log = LogId {
            stream: self.co.stream().into(),
            writer: OWNER.into(),
            epoch: self.co.epoch(),
        };
        let b = Batch::encode(&log, self.co.len(), events)?;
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
        let acts = self.co.append(b, ckpt);
        self.run(acts).await?.stored()
    }

    /// The log's events from sequence number `from`, at most about `max_bytes` of them, as
    /// (sequence number, payload): from a node that holds the log through its end.
    pub async fn read(&self, from: u64, max_bytes: u32) -> Result<Vec<(u64, Bytes)>> {
        let mut co = self.co.scratch();
        let acts = co.read(from, max_bytes);
        self.look(co, acts).await.events()
    }

    /// Node `held[i]` caught up from node `from` alone: how far it then holds the log.
    #[cfg(test)]
    async fn sync(&mut self, i: usize, from: usize) -> Result<u64> {
        let acts = self.co.sync_alone(i, from);
        self.run(acts).await?.stored()
    }

    /// Tells every node what the owner knows acknowledged, as its next request would, at most
    /// `TOLD_WAIT`: a future of its own that holds nothing of the owner, so a caller that
    /// holds the owner behind a lock lets go of it before it waits.
    pub fn telling(&self) -> impl Future<Output = ()> + Send + 'static {
        let (mc, tells) = (self.mc.clone(), self.tells.clone());
        let (mut co, acts) = self.co.telling();
        async move {
            drive(&mc, &mut co, acts, &tells, &mut Tells::new()).await;
        }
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
        if let Ok(ControlResp::Nodes { nodes: v, .. }) = mc.control(n, ask_nodes.clone()).await {
            nodes = Some(v.len());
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
/// if a majority of the nodes this one asks answers (`Coordinator::lookup`).
async fn newer_of<A: Addon>(mc: &Arc<Mesh<A>>, stream: &str) -> Option<(u64, u64)> {
    let (mut co, acts) = Coordinator::lookup(stream, mc.ids.clone());
    drive(mc, &mut co, acts, &AtomicU64::new(0), &mut Tells::new())
        .await
        .newer()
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
    let mesh = || Mesh::of(node);
    let (head, tail) = match serve_(&node.owners, &mesh, req, tail).await {
        Ok(r) => r,
        Err(e) => (answer_of::<A>(&e), Bytes::new()),
    };
    encode_owner(&head, &tail)
}

/// `serve` of the owners `owners` holds, whose nodes `mesh` gives (a test's nodes).
#[cfg(test)]
pub(crate) async fn serve_with<A: Addon>(
    owners: &Owners<A>,
    mesh: &(dyn Fn() -> Arc<Mesh<A>> + Send + Sync),
    req: OwnerReq,
    tail: Bytes,
) -> Bytes {
    let (head, tail) = match serve_(owners, mesh, req, tail).await {
        Ok(r) => r,
        Err(e) => (answer_of::<A>(&e), Bytes::new()),
    };
    encode_owner(&head, &tail)
}

/// `serve`'s answer, from the owners `owners` holds, whose nodes `mesh` gives.
async fn serve_<A: Addon>(
    owners: &Owners<A>,
    mesh: &(dyn Fn() -> Arc<Mesh<A>> + Send + Sync),
    req: OwnerReq,
    tail: Bytes,
) -> Result<(OwnerResp, Bytes)> {
    let (stream, epoch) = match &req {
        OwnerReq::Claim { stream, epoch } => {
            let o = Owner::takeover(mesh(), stream, *epoch).await?;
            let (len, ckpt) = (o.len(), o.co.ckpt());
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
            let at = match A::fork(&mesh(), from, *at, to, *epoch).await? {
                (Some(o), bytes) => {
                    let len = o.len();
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
        let (code, at, why) = missing(epoch, newer_of(&mesh(), stream).await);
        return Ok((refusal(code, at, why), Bytes::new()));
    };
    let mut o = pen.lock().await;
    match req {
        OwnerReq::Append {
            expect, ckpt, told, ..
        } => {
            let lane = o.lane.clone();
            // (admitted once the appends before it are, and one of `DEPTH` in flight is free:
            // waiting for them a while, as requests sent together may come apart)
            let admit_by = tokio::time::sleep(ADMIT_WAIT);
            tokio::pin!(admit_by);
            let mut late = false;
            loop {
                if lane.take_abandoned() {
                    o.co.abandon();
                }
                // (with none in flight there is none to wait for: answered at once, as before)
                let flying = o.co.in_flight();
                let ahead = flying > 0 && expect.is_some_and(|x| x > o.co.next());
                if late || !(ahead || flying >= DEPTH) {
                    break;
                }
                let wake = lane.wake.notified();
                tokio::pin!(wake);
                wake.as_mut().enable();
                drop(o);
                tokio::select! {
                    () = wake => {}
                    () = &mut admit_by => late = true,
                }
                o = pen.lock().await;
            }
            if let Some((code, at, why)) = o.co.expects(expect) {
                return Ok((refusal(code, at, why), Bytes::new()));
            }
            // (the client's batch: of this owner's log at its next number, rule `expect_seq`)
            let b = Batch::parse(tail.clone())?;
            if let Some((code, at, why)) = o.co.admit(&b) {
                return Ok((refusal(code, at, why), Bytes::new()));
            }
            let seq = o.co.next();
            let acts = o.co.pipe(&tail, ckpt);
            if matches!(acts.last(), Some(Action::Done(_))) {
                // (refused at once, sending nothing: poisoned, or `DEPTH` in flight)
                let Some(Action::Done(d)) = acts.into_iter().last() else {
                    unreachable!("an outcome last")
                };
                drop(o);
                owners.failed(stream, epoch);
                return Err(d.other());
            }
            lane.admit(seq, acts);
            drop(o);
            match piped(&pen, &lane, seq).await {
                Ok(seq) => {
                    if told {
                        let telling = pen.lock().await.telling();
                        telling.await;
                    }
                    Ok((OwnerResp::Stored { seq }, Bytes::new()))
                }
                Err(e) => {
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
        let e = decide::not_promised(vec![Refused::Fenced(9)], &ids, &[three, five], 2, 2);
        assert!(e.downcast_ref::<Refused>().is_none(), "{e:#}");
        assert!(format!("{e:#}").contains("each list"), "{e:#}");
        // (too few promised: refused as before, by the worst refusal)
        let e = decide::not_promised(vec![Refused::Fenced(9)], &ids, &[three, five], 1, 2);
        assert_eq!(e.downcast_ref::<Refused>(), Some(&Refused::Fenced(9)));
    }

    /// Why (review): the owner knows the cluster's nodes as they were at its takeover
    /// (`Mesh::of`); a list that names a node added since needs one it never asks, and every
    /// request fails until a new takeover. The error says so: take over again.
    #[test]
    fn a_list_naming_a_node_the_owner_does_not_know_says_take_over_again() {
        let ids = [0, 1, 2];
        let e = decide::not_promised(vec![], &ids, &[0b11001], 3, 2);
        assert!(format!("{e:#}").contains("take over again"), "{e:#}");
        let e = decide::not_promised(vec![], &ids, &[0b00111], 3, 2);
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
            let picked: Vec<Option<usize>> = (0..holders.len().max(1)).map(|r| decide::source(&held, len, r)).collect();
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
        assert_eq!(decide::fetch_bound(&log, 9, 7).unwrap(), (5, 9));
        assert_eq!(decide::fetch_bound(&log, 9, 4).unwrap(), (2, 6));
        assert_eq!(decide::fetch_bound(&log, 5, 4).unwrap(), (2, 5));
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
    use crate::owned::coordinator::overfull;
    use leader0_wire::owned::ControlEvent;
    use leader0_wire::proto::{MAX_BATCH_BYTES, MAX_EVENTS_PER_BATCH};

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
        let mc = Mesh::with(&n, vec![1, 1, 2]);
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
        let mesh = |ids: Vec<u32>| Mesh::with(&n, ids);
        Owner::takeover(mesh(vec![1]), "s", 5).await.unwrap();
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
        let held = match o.mc.control(0, o.co.own_req()).await.unwrap() {
            ControlResp::Copy { held, .. } => held,
            r => panic!("{r:?}"),
        };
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
        o.co.set(vec![(1, 0)], 2, 2, vec![(0, 0)]);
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

    /// Why: the host returns an outcome however the coordinator ends: one that sends nothing
    /// and decides nothing fails its operation rather than wait for an answer that never
    /// comes.
    #[tokio::test]
    async fn a_coordinator_that_waits_for_nothing_fails_its_operation() {
        let d = tempfile::tempdir().unwrap();
        let n = node(d.path()).await;
        let (mut co, _) = Coordinator::takeover("s", 1, vec![]);
        let done = drive(
            &Mesh::of(&n),
            &mut co,
            Acts::new(),
            &AtomicU64::new(0),
            &mut Tells::new(),
        )
        .await;
        let e = done.stored().unwrap_err();
        assert!(format!("{e:#}").contains("stopped"), "{e:#}");
    }

    /// Why: a telling waits for the nodes at most `TOLD_WAIT` (it holds an append's caller,
    /// and a `Current { told }`'s lock): a node that never answers lets it go then.
    #[tokio::test(start_paused = true)]
    async fn a_telling_lets_go_of_a_node_that_never_answers() {
        struct Silent;
        impl Net for Silent {
            fn call(
                &self,
                _: u32,
                _: Control,
            ) -> Pin<Box<dyn Future<Output = Result<leader0_wire::proto::Frame>> + Send>>
            {
                Box::pin(std::future::pending())
            }
        }
        let mc = Mesh::<NoAddon>::sim(vec![0, 1, 2], Arc::new(Silent));
        let (mut co, _) = Coordinator::takeover("s", 1, vec![0, 1, 2]);
        co.set(vec![(1, 0)], 0, 0, vec![(0, 0), (1, 0), (2, 0)]);
        let o = Owner {
            mc,
            co,
            tells: Default::default(),
            live: Default::default(),
            lane: Default::default(),
        };
        let ms = std::time::Duration::from_millis(1);
        let early = tokio::time::timeout(TOLD_WAIT - ms, o.telling()).await;
        assert!(early.is_err(), "it waits for the nodes");
        let done = tokio::time::timeout(TOLD_WAIT + ms, o.telling()).await;
        assert!(done.is_ok(), "and lets go of them at TOLD_WAIT");
    }

    /// Why (review): the old joins polled every send of a round before the first answer was
    /// handled, so a node whose answer is ready at once (this node's own, the no-write `Own`)
    /// did not hold the others' sends back: one pass starts every send in flight.
    #[tokio::test]
    async fn one_pass_starts_every_send_in_flight() {
        let polled = Arc::new(AtomicUsize::new(0));
        let mut f = Flight::default();
        for k in 0..3u64 {
            let polled = polled.clone();
            f.push(Box::pin(async move {
                polled.fetch_add(1, SeqCst);
                Event::Woke { op: k }
            }));
        }
        assert!(matches!(f.next().await, Some(Event::Woke { op: 0 })));
        assert_eq!(polled.load(SeqCst), 3, "every send started");
        assert!(matches!(f.next().await, Some(Event::Woke { op: 1 })));
        assert!(matches!(f.next().await, Some(Event::Woke { op: 2 })));
        assert!(f.next().await.is_none());
    }

    /// Why (review): the owner answers an append whose expected number is not its next one
    /// `seq_mismatch` before it looks at the batch, whatever the tail holds: the client then
    /// reads the claim's number, rather than claim again on an outcome it was told unknown.
    #[tokio::test]
    async fn a_wrong_expect_is_answered_before_the_batch_is_read() {
        let d = tempfile::tempdir().unwrap();
        let n = node(d.path()).await;
        let claim = OwnerReq::Claim {
            stream: "s".into(),
            epoch: 1,
        };
        assert!(matches!(
            ask(&n, claim, &[]).await.0,
            OwnerResp::Claimed { .. }
        ));
        let append = OwnerReq::Append {
            stream: "s".into(),
            epoch: 1,
            expect: Some(1),
            ckpt: false,
            told: false,
        };
        let (r, _) = ask(&n, append, b"not a batch").await;
        assert_eq!(code(&r), Some((OwnerCode::SeqMismatch, 0)), "{r:?}");
    }

    /// Why (review of the engine's host): `drive` kept every answered send's slot, so a
    /// catch-up of N batches, one send at a time, scanned N slots for each answer (O(N^2)). The
    /// set holds only what is in flight, and gives what a pass finds ready in the order made.
    #[tokio::test]
    async fn the_sends_in_flight_are_only_those_unanswered() {
        let mut f = Flight::default();
        for k in 0..1000u64 {
            f.push(Box::pin(async move { Event::Woke { op: k } }));
            assert!(matches!(f.next().await, Some(Event::Woke { op }) if op == k));
            assert_eq!(f.len(), 0);
        }
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        f.push(Box::pin(async move {
            let _ = rx.await;
            Event::Woke { op: 0 }
        }));
        for k in 1..=2 {
            f.push(Box::pin(async move { Event::Woke { op: k } }));
        }
        // (one pass finds 1 and 2 ready, in the order made; 0 once it is)
        assert!(matches!(f.next().await, Some(Event::Woke { op: 1 })));
        tx.send(()).unwrap();
        assert!(matches!(f.next().await, Some(Event::Woke { op: 2 })));
        assert!(matches!(f.next().await, Some(Event::Woke { op: 0 })));
        assert!(f.next().await.is_none());
    }

    /// Why: an addon's fork asks the stream's nodes and fetches its log with `ask_all` and
    /// `fetch_log` (`addon::Addon::fork`): each node's copy, and the batches it holds.
    #[tokio::test]
    async fn an_addon_asks_the_nodes_and_fetches_the_log() {
        let d = tempfile::tempdir().unwrap();
        let n = node(d.path()).await;
        let mc = Mesh::of(&n);
        let mut o = Owner::takeover(mc.clone(), "s", 1).await.unwrap();
        o.append(&batch("s", 1, 0, b"x"), false).await.unwrap();
        let owned = Control::Owned { stream: "s".into() };
        let ev = ControlEvent::Checkpoint {
            state: serde_json::json!({"k": 1}),
        }
        .encode();
        o.append(&batch("s", 1, 1, &ev), true).await.unwrap();
        o.append(&batch("s", 1, 2, b"y"), false).await.unwrap();
        let (nodes, answers) = ask_all(&mc, "s", &owned).await.unwrap();
        assert_eq!(nodes, 1);
        // (the copy as the node holds it: the owner's run from 0, three events, the
        // checkpoint at 1, no list named)
        let want = (vec![(1, 0)], 3, None, Some(1), vec![]);
        assert_eq!(answers, vec![(0, Some(want))]);
        // (a node of the mesh that is not the stream's, or does not answer: None)
        let (_, answers) = ask_all(&Mesh::with(&n, vec![1, 2]), "s", &owned)
            .await
            .unwrap();
        assert!(
            matches!(&answers[..], [(0, Some(_)), (1, None)]),
            "{answers:?}"
        );
        let got = fetch_log(&mc, 0, "s", (1, 0, 3), 1 << 20, true)
            .await
            .unwrap();
        assert_eq!(got.len(), 3);
    }

    /// Why: `append_as` writes the owner's own batch (its stream, its epoch, the owner's
    /// writer) at the log's next sequence number, and answers it.
    #[tokio::test]
    async fn append_as_writes_the_owner_s_batch_at_the_next_sequence_number() {
        let d = tempfile::tempdir().unwrap();
        let n = node(d.path()).await;
        let mc = Mesh::of(&n);
        let mut o = Owner::takeover(mc.clone(), "s", 7).await.unwrap();
        assert_eq!(o.append_as(&[(5, b"x")], false).await.unwrap(), 0);
        assert_eq!(
            o.append_as(&[(6, b"y"), (6, b"z")], false).await.unwrap(),
            1
        );
        let got = fetch_log(&mc, 0, "s", (7, 0, 3), 1 << 20, true)
            .await
            .unwrap();
        let ids: Vec<_> = got.iter().map(|b| (b.id.clone(), b.end_seq())).collect();
        let log = LogId {
            stream: "s".into(),
            writer: OWNER.into(),
            epoch: 7,
        };
        let id = |first_seq| crate::proto::BatchId {
            log: log.clone(),
            first_seq,
        };
        assert_eq!(ids, vec![(id(0), 1), (id(1), 3)]);
    }

    /// Why: a background tell is counted while it runs (`Owners::catch_ups`), and no longer
    /// once it ends: a count that only grows would read as catch-ups that never finish.
    #[tokio::test]
    async fn a_tell_that_ends_is_no_longer_counted() {
        let d = tempfile::tempdir().unwrap();
        let n = node(d.path()).await;
        let mut o = Owner::takeover(Mesh::of(&n), "s", 1).await.unwrap();
        o.append(&batch("s", 1, 0, b"x"), false).await.unwrap();
        assert!(n.owners.catch_ups() > 0);
        let end = crate::clock::now() + std::time::Duration::from_secs(5);
        while n.owners.catch_ups() > 0 {
            assert!(crate::clock::now() < end, "{}", n.owners.catch_ups());
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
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
