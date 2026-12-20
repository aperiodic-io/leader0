//! An owned stream's coordinator as a deterministic state machine (spec/OWNED.md §10).
//!
//! `Coordinator::step` takes a node's answer (or a host observation) and returns the actions
//! the host performs: the requests to send to the stream's nodes, the observations it asks
//! for, the waits, a background tell to start, and the operation's outcome. It reads no clock,
//! starts no task, takes no lock and does no I/O: every decision is in `owned::decide`, and
//! the host (`crate::owner`: `Owner`, `Owners`, `serve`) owns the mesh, the tasks, the timers
//! and the owners' map. The model is `crates/models/src/owned_coordinator.rs`
//! (`OwnedCoordinator`): `poison_first` (an append's owner is poisoned as its sends are
//! returned, so a dropped append leaves it taking no other), `match_call` (an answer is taken
//! only for the operation and send of its `Call`), `join_round` (an append decides once every
//! node of its round answered, as the joined futures did).
//!
//! The operations are those of the owner before this engine, step for step and in the same
//! per-node order of requests: `takeover` (`Control::Nodes` to each node in turn, a
//! `Control::Promise` round, then each node `sync`ed in turn from the best copy, again above a
//! delete floor), `append` (a `Control::Own` round with the batch, then each node behind
//! `sync`ed from a node that holds it), `tell` (a background copy that `sync`s each node, round
//! after round, until each holds the log or refuses, `TELL_TRIES` at most), `telling` (an
//! `Own` round bounded by `TOLD_WAIT`), `current` (`Control::Owned` then `Control::Floor` of
//! each node), `read`, `read_checkpoint`, `last_handoff` (`Control::FetchLog`s), and `lookup`
//! (the newest fence and floor a majority answers, for a request whose owner this node does
//! not hold).

use crate::owned::decide;
use crate::owner::Copy as Snapshot;
use anyhow::{Context, anyhow};
use bytes::Bytes;
use leader0_wire::client::NotSent;
use leader0_wire::owned::ControlEvent;
use leader0_wire::proto::{
    Batch, Control, ControlResp, LogId, MAX_BATCH_BYTES, MAX_EVENTS_PER_BATCH, OWNER, OwnerCode,
    Refused,
};
use smallvec::{SmallVec, smallvec};
use std::collections::VecDeque;
use std::time::Duration;

#[cfg(test)]
mod model_coordinator;
#[cfg(test)]
mod model_pipe;

/// How many rounds a tell asks a node that did not take the log and the mark (`Tell`): about
/// half a minute, with waits doubling to a second.
pub const TELL_TRIES: u32 = 36;

/// The longest a `telling` waits for the nodes to answer.
pub const TOLD_WAIT: Duration = Duration::from_millis(500);

/// A tell's first wait between rounds, and its longest.
/// The most appends an owner keeps in flight at once (`Coordinator::append`, model
/// `OwnerPipeline`'s `DEPTH`): one past it is refused at once.
pub const DEPTH: usize = 4;

const TELL_WAIT: Duration = Duration::from_millis(50);
const TELL_WAIT_MAX: Duration = Duration::from_secs(1);

/// A send's correlation id: the owner's epoch, the operation that sent it (each operation of
/// a coordinator its own, counted) and its place among that operation's sends. An answer of
/// another owner, another operation (one dropped mid-flight) or another send is stale, and
/// changes nothing (model rule `match_call`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Call {
    pub epoch: u64,
    pub op: u64,
    pub slot: u32,
}

/// What the host sends a node: a control request answered by a `ControlResp`
/// (`Mesh::control`), or a `Control::FetchLog` answered by batches (`Mesh::call`, `batches`).
#[derive(Clone, Debug)]
pub enum Request {
    Control(Control),
    Fetch(Control),
}

/// A node's answer as the host got it (an error: the call failed, `NotSent` among them).
pub type Reply = anyhow::Result<Answer>;

/// What a node answered: a `ControlResp`, or the batches of a fetch.
#[derive(Debug)]
pub enum Answer {
    Resp(ControlResp),
    Batches(Vec<Batch>),
}

/// A step's actions: most are one or two, kept off the heap.
pub type Acts = SmallVec<[Action; 2]>;

/// An event the host feeds the coordinator.
#[derive(Debug)]
pub enum Event {
    /// The answer to `Action::Send` with this call.
    Answered { call: Call, reply: Reply },
    /// The answer to `Action::Superseded`: whether a newer tell, or the owner's drop,
    /// superseded this tell's copy.
    Superseded { op: u64, yes: bool },
    /// `Action::Sleep` passed.
    Woke { op: u64 },
    /// `Action::Deadline` passed before the operation ended.
    TimedOut { op: u64 },
}

/// What the host does, in the order returned.
#[derive(Debug)]
pub enum Action {
    /// Send `req` to node `node` (an index of the coordinator's `ids`), and feed its answer
    /// with `call`. Sends returned together go at once.
    Send {
        call: Call,
        node: usize,
        req: Request,
    },
    /// Ask whether this tell's copy is superseded (`Owner`'s count of tells), and feed
    /// `Event::Superseded`.
    Superseded { op: u64 },
    /// Wait `wait`, then feed `Event::Woke`.
    Sleep { op: u64, wait: Duration },
    /// Feed `Event::TimedOut` after `wait`, unless the operation ended first.
    Deadline { op: u64, wait: Duration },
    /// Start a background tell from a copy of the coordinator as it is now
    /// (`Coordinator::tell_copy`, then `Coordinator::tell`), numbered by the host: the host
    /// takes the copy, so an action is small and a step's actions are not copied with it,
    /// and none is allocated (`an_append_and_a_catch_up_allocate_no_more_than_before`).
    Tell,
    /// The operation's outcome: nothing more is sent for it.
    Done(Done),
}

/// An operation's outcome.
#[derive(Debug)]
pub enum Done {
    /// The takeover holds: `Coordinator::len` and `ckpt` say what the claim answers.
    Claimed,
    /// The append is acknowledged at this sequence number.
    Stored(u64),
    /// A read's events: (sequence number, payload).
    Events(Vec<(u64, Bytes)>),
    /// Whether the owner still holds the stream.
    Current(bool),
    /// The stream's latest checkpoint the owner knows, read.
    Checkpoint(Option<(u64, serde_json::Value)>),
    /// The stream's last event if it is a handoff: (sequence number, from, to, note).
    Handoff(Option<(u64, u64, String, String)>),
    /// The newest fence and delete floor a majority of the nodes answered (`lookup`).
    Newer(Option<(u64, u64)>),
    /// A tell or a telling ended.
    Ended,
    /// The operation failed: a node's refusal at a majority (`Refused`), or any other
    /// error, an outcome not known.
    Failed(anyhow::Error),
}

impl Done {
    /// A takeover's outcome.
    pub fn claimed(self) -> anyhow::Result<()> {
        match self {
            Done::Claimed => Ok(()),
            d => Err(d.other()),
        }
    }

    pub fn stored(self) -> anyhow::Result<u64> {
        match self {
            Done::Stored(seq) => Ok(seq),
            d => Err(d.other()),
        }
    }

    pub fn events(self) -> anyhow::Result<Vec<(u64, Bytes)>> {
        match self {
            Done::Events(e) => Ok(e),
            d => Err(d.other()),
        }
    }

    pub fn current(self) -> anyhow::Result<bool> {
        match self {
            Done::Current(c) => Ok(c),
            d => Err(d.other()),
        }
    }

    pub fn checkpoint(self) -> anyhow::Result<Option<(u64, serde_json::Value)>> {
        match self {
            Done::Checkpoint(c) => Ok(c),
            d => Err(d.other()),
        }
    }

    pub fn handoff(self) -> anyhow::Result<Option<(u64, u64, String, String)>> {
        match self {
            Done::Handoff(h) => Ok(h),
            d => Err(d.other()),
        }
    }

    /// A lookup's newest fence and floor (None: no majority answered, or it failed).
    pub fn newer(self) -> Option<(u64, u64)> {
        match self {
            Done::Newer(n) => n,
            _ => None,
        }
    }

    /// The error of an outcome that is not the operation's: its failure, or another's.
    pub fn other(self) -> anyhow::Error {
        match self {
            Done::Failed(e) => e,
            d => anyhow!("unexpected {d:?}"),
        }
    }
}

/// Whether adding a batch (`cost` bytes, `n` events) to a read of `bytes` and `count` would
/// pass what one wire batch carries; the first batch is always taken whole.
pub(crate) fn overfull(bytes: u64, count: u64, cost: u64, n: u64) -> bool {
    count > 0
        && (bytes + cost > MAX_BATCH_BYTES as u64 - 4096
            || count + n > u64::from(MAX_EVENTS_PER_BATCH))
}

/// The stream's owner at one epoch, as values: its log (runs of (owner epoch, first sequence
/// number): the log of the copy it took over, cut where that copy held it, then its own
/// epoch's), how far each node holds it, what it knows acknowledged, and the operation in
/// flight.
#[derive(Debug)]
pub struct Coordinator {
    stream: String,
    epoch: u64,
    /// The cluster's nodes as the mesh lists them at the takeover (`Mesh::of`), by index.
    ids: Vec<u32>,
    log: Vec<(u64, u64)>,
    len: u64,
    /// The nodes (indices of `ids`), how far each holds the log, and how many make a
    /// majority of the stream's.
    held: Vec<(usize, u64)>,
    need: usize,
    /// The lists the nodes that answered this operation named (`ControlResp::Copy`'s
    /// `lists`): an operation is taken by a majority of each (`enough`).
    heard: Vec<u32>,
    /// An append's outcome is unknown: the owner takes no other until it takes over again.
    poisoned: bool,
    /// How much of its log the owner knows acknowledged (`Control::Own`'s `acked`).
    acked: u64,
    /// The latest checkpoint the owner knows acknowledged, and the node that handed it (None:
    /// the owner's own).
    ckpt: Option<u64>,
    ckpt_node: Option<usize>,
    /// A tell's copy: which tell it is (0: the owner itself), which the host compares with its
    /// count of tells (`Action::Superseded`).
    this: u64,
    /// Operations started (the one in flight is `ops`), and its sends so far.
    ops: u64,
    slots: u32,
    op: Option<Op>,
}

/// A step of a sub-operation: an action to take (its answer comes back to it), or its result.
#[allow(clippy::large_enum_variant)] // (inline: boxed, a tell's copy or a step's action was an allocation per append, `an_append_and_a_catch_up_allocate_no_more_than_before`)
enum Step<T> {
    Act(Action),
    Done(T),
}

/// `sync`: node `held[i]` takes the owner's log, and each batch it lacks of it from node
/// `from`.
#[derive(Debug)]
struct Sync {
    i: usize,
    node: usize,
    from: usize,
    held: u64,
    at: SyncAt,
}

#[derive(Debug)]
enum SyncAt {
    /// The node's answer to the owner's runs.
    First(Call),
    /// The source's batches from `held`, below the end.
    Fetch(Call, u64),
    /// The source's answer after it had nothing from `held`.
    Probe(Call),
    /// Whether the tell is superseded, before the next send.
    Check(VecDeque<(Control, u64)>),
    /// The node's answer to a send that ends at `end`.
    Send(Call, u64, VecDeque<(Control, u64)>),
}

/// A round of sends of one request: their answers by slot, all of them before it decides.
#[derive(Debug)]
struct Round {
    first: u32,
    /// (inline for a cluster's few nodes: a healthy append's round allocates none)
    replies: SmallVec<[Option<Reply>; 3]>,
}

impl Round {
    /// Takes `reply` if `call` is one of the round's (of operation `at` of owner `epoch`),
    /// unanswered. Whether it was.
    /// Whether `call` is one of this round's sends (answered yet or not).
    fn owns(&self, (epoch, at): (u64, u64), call: Call) -> bool {
        let k = call.slot.wrapping_sub(self.first) as usize;
        call.epoch == epoch && call.op == at && k < self.replies.len()
    }

    fn take(&mut self, (epoch, at): (u64, u64), call: Call, reply: Reply) -> bool {
        let k = call.slot.wrapping_sub(self.first) as usize;
        let ours = call.epoch == epoch && call.op == at;
        match ours.then(|| self.replies.get_mut(k)).flatten() {
            Some(r @ None) => {
                *r = Some(reply);
                true
            }
            _ => false,
        }
    }

    fn complete(&self) -> bool {
        self.replies.iter().all(Option::is_some)
    }

    /// The round's replies, by slot (each answered: `complete`).
    fn replies(&mut self) -> impl Iterator<Item = Reply> + use<> {
        std::mem::take(&mut self.replies).into_iter().flatten()
    }
}

#[derive(Debug)]
enum Op {
    Takeover(Takeover),
    Append(Pipe),
    Tell(Tell),
    Current(Chains),
    Lookup(Chains),
    Read(Read),
    Handoff(Call, u64),
    Telling(Round),
    /// One node's catch-up alone (a test's: `Coordinator::sync_alone`).
    #[cfg(test)]
    Sync(Sync),
}

#[derive(Debug)]
struct Takeover {
    nodes: usize,
    at: TakeoverAt,
    copies: Vec<Snapshot>,
    promised: Vec<usize>,
    floor: u64,
    source: usize,
    synced: Vec<usize>,
    deleted: u64,
    i: usize,
}

#[allow(clippy::large_enum_variant)]
// (inline: boxed, a tell's copy or a step's action was an allocation per append, `an_append_and_a_catch_up_allocate_no_more_than_before`)
#[derive(Debug)]
enum TakeoverAt {
    /// Node `n`'s answer to `Control::Nodes`.
    Nodes(usize, Call),
    Promise(Round),
    Sync(Sync),
}

/// The appends in flight, in their order: the first is decided first (rule `in_order`), and
/// its failure fails every one after it (rule `poison_later`). One op id for them all, each
/// append's sends its own slots.
#[derive(Debug)]
struct Pipe {
    q: VecDeque<Append>,
    /// Started by `pipe`: its host drives each append to its outcome, however its request
    /// ends, so another may follow it. One `append` started is not one: dropped mid-flight,
    /// its outcome is not known and the owner takes no other (`poison_first`).
    piped: bool,
}

#[derive(Debug)]
struct Append {
    seq: u64,
    end: u64,
    ckpt: bool,
    /// The batch, sent again to a node that answered short of it (`behind`).
    batch: Bytes,
    /// Sent while an append before it was in flight: a node that took its request before
    /// the other's answers short, and is sent it again, once (model `Resend`).
    behind: bool,
    /// Sent again to the nodes short of it (`behind`): no more.
    resent: bool,
    /// The nodes that answered short of it holding none of it (`behind`).
    short: SmallVec<[usize; 3]>,
    got: Vec<usize>,
    why: Vec<Refused>,
    unsent: usize,
    from: Option<usize>,
    i: usize,
    at: AppendAt,
}

#[allow(clippy::large_enum_variant)] // (a round's replies inline: a healthy append's round allocates none)
#[derive(Debug)]
enum AppendAt {
    Round(Round),
    /// The batch sent again to the nodes that answered short of it: each call, its node,
    /// and the calls not answered yet.
    Resend(SmallVec<[(Call, usize); 3]>, usize),
    CatchUp(Sync),
}

#[derive(Debug)]
struct Tell {
    left: Vec<usize>,
    behind: Vec<usize>,
    k: usize,
    round: usize,
    from: usize,
    wait: Duration,
    at: TellAt,
}

impl Append {
    fn new(seq: u64, end: u64, ckpt: bool, batch: &Bytes, behind: bool, round: Round) -> Append {
        Append {
            seq,
            end,
            ckpt,
            batch: batch.clone(),
            behind,
            resent: false,
            short: SmallVec::new(),
            got: vec![],
            why: vec![],
            unsent: 0,
            from: None,
            i: 0,
            at: AppendAt::Round(round),
        }
    }
}

#[derive(Debug)]
enum TellAt {
    Check,
    Sync(Sync),
    Sleep,
}

/// Each node's `Control::Owned`, then its `Control::Floor` if it answered a copy: `current`'s
/// and `lookup`'s. By node: the call it waits for, its fence once it answered, and what it
/// said (None: nothing, or not yet).
#[derive(Debug)]
struct Chains {
    nodes: Vec<usize>,
    calls: Vec<Option<Call>>,
    fences: Vec<u64>,
    said: Vec<Option<(usize, u64, u64)>>,
}

#[derive(Debug)]
struct Read {
    node: usize,
    from: u64,
    max_bytes: u32,
    out: Vec<(u64, Bytes)>,
    bytes: u64,
    count: u64,
    seq: u64,
    end: u64,
    call: Call,
    then: Then,
}

/// What a read is for.
#[derive(Debug, Clone, Copy)]
enum Then {
    Events,
    Checkpoint(u64),
}

/// A copy's answer: its runs, how far it holds them, its refusal.
type Asked = (Vec<(u64, u64)>, u64, Option<Refused>);

impl Coordinator {
    /// Takes the stream over at `epoch`, through the nodes `ids` (`Owner::takeover`): the
    /// coordinator and the actions of its first step.
    pub fn takeover(stream: &str, epoch: u64, ids: Vec<u32>) -> (Coordinator, Acts) {
        let mut c = Coordinator::blank(stream.into(), epoch, ids);
        // (every node: one down now takes the log when it is back)
        c.held = (0..c.ids.len()).map(|n| (n, 0)).collect();
        let op = c.start();
        let t = Takeover {
            nodes: 0,
            at: TakeoverAt::Nodes(0, Call { epoch, op, slot: 0 }),
            copies: vec![],
            promised: vec![],
            floor: 0,
            source: 0,
            synced: vec![],
            deleted: 0,
            i: 0,
        };
        if c.ids.is_empty() {
            return (c, smallvec![Action::Done(Done::Failed(no_nodes()))]);
        }
        let (_, a) = c.send(0, Request::Control(c.nodes_req()));
        c.op = Some(Op::Takeover(t));
        (c, smallvec![a])
    }

    /// The newest fence and delete floor of the stream's nodes, if a majority of `ids`
    /// answers (`decide::newer_of_answers`): a request of an owner this node does not hold.
    pub fn lookup(stream: &str, ids: Vec<u32>) -> (Coordinator, Acts) {
        let mut c = Coordinator::blank(stream.into(), 0, ids);
        c.start();
        let nodes = (0..c.ids.len()).collect();
        let acts = c.chains(nodes, true);
        (c, acts)
    }

    fn blank(stream: String, epoch: u64, ids: Vec<u32>) -> Coordinator {
        Coordinator {
            stream,
            epoch,
            ids,
            log: vec![],
            len: 0,
            held: vec![],
            need: 0,
            heard: vec![],
            poisoned: false,
            acked: 0,
            ckpt: None,
            ckpt_node: None,
            this: 0,
            ops: 0,
            slots: 0,
            op: None,
        }
    }

    /// The sequence number the next event takes: every one below it is acknowledged.
    #[allow(clippy::len_without_is_empty)] // (a length, never asked if empty)
    pub fn len(&self) -> u64 {
        self.len
    }

    /// The latest checkpoint the owner knows acknowledged.
    pub fn ckpt(&self) -> Option<u64> {
        self.ckpt
    }

    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    pub fn stream(&self) -> &str {
        &self.stream
    }

    /// This tell's number (`Action::Tell`): the host numbers each copy it starts.
    pub fn set_tell(&mut self, this: u64) {
        self.this = this;
    }

    /// Whether a client's append that expects `expect` is refused before its batch is read
    /// (`serve`; model `Serve`, rule `expect_seq`): another next sequence number.
    pub fn expects(&self, expect: Option<u64>) -> Option<(OwnerCode, u64, String)> {
        let next = self.next();
        if !decide::expect_matches(expect, next) {
            let why = format!("the owner's next sequence number is {next}");
            return Some((OwnerCode::SeqMismatch, next, why));
        }
        None
    }

    /// The log's next sequence number: its length past every append in flight (model
    /// `OwnerPipeline`'s `Send`: each at the number after the one before it).
    pub fn next(&self) -> u64 {
        match &self.op {
            Some(Op::Append(p)) if p.piped => p.q.back().map_or(self.len, |a| a.end),
            _ => self.len,
        }
    }

    /// How many appends `pipe` has in flight (at most `DEPTH`).
    pub fn in_flight(&self) -> usize {
        match &self.op {
            Some(Op::Append(p)) if p.piped => p.q.len(),
            _ => 0,
        }
    }

    /// Whether a client's batch `b` is refused before it is sent (`serve`; rule
    /// `expect_seq`): not a batch of this owner's log at its next number.
    pub fn admit(&self, b: &Batch) -> Option<(OwnerCode, u64, String)> {
        let (log, first) = (&b.id.log, b.id.first_seq);
        let next = self.next();
        if !decide::owner_batch_matches(&self.stream, self.epoch, next, log, first) {
            let why = format!("not a batch of this owner's log at {next}");
            return Some((OwnerCode::Malformed, 0, why));
        }
        None
    }

    /// This copy's tell number (0: the owner itself).
    pub fn this(&self) -> u64 {
        self.this
    }

    /// The operation in flight's id (an answer of another is stale).
    #[cfg(test)]
    pub fn op(&self) -> u64 {
        self.ops
    }

    /// Starts an operation (any in flight is dropped: its answers are stale).
    fn start(&mut self) -> u64 {
        self.ops += 1;
        self.slots = 0;
        self.op = None;
        self.ops
    }

    fn next_call(&mut self) -> Call {
        let call = Call {
            epoch: self.epoch,
            op: self.ops,
            slot: self.slots,
        };
        self.slots += 1;
        call
    }

    fn send(&mut self, node: usize, req: Request) -> (Call, Action) {
        let call = self.next_call();
        (call, Action::Send { call, node, req })
    }

    /// A round of `req` to each of the first `nodes` nodes: one send each, at once.
    fn round(&mut self, nodes: usize, req: Control) -> (Round, Acts) {
        let first = self.slots;
        let mut acts = Acts::with_capacity(nodes);
        for n in 0..nodes.saturating_sub(1) {
            acts.push(self.send(n, Request::Control(req.clone())).1);
        }
        if nodes > 0 {
            acts.push(self.send(nodes - 1, Request::Control(req)).1);
        }
        let replies = (0..nodes).map(|_| None).collect();
        (Round { first, replies }, acts)
    }

    fn nodes_req(&self) -> Control {
        Control::Nodes {
            stream: self.stream.clone(),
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

    fn fetch_req(&self, epoch: u64, seq: u64, end: u64, max_bytes: u32) -> Request {
        Request::Fetch(Control::FetchLog {
            log: LogId {
                stream: self.stream.clone(),
                writer: OWNER.into(),
                epoch,
            },
            from_seq: seq,
            max_bytes,
            times: false,
            // (the end of what `sync` takes what the node lacks below as gone)
            end: Some(end),
        })
    }

    /// The nodes `took` are what an operation of this owner needs (`decide::enough`).
    fn enough(&self, took: &[usize]) -> bool {
        decide::enough(&self.ids, took, self.need, &self.heard)
    }

    /// A tell's copy that a newer tell, or the owner's drop, may have superseded: it asks
    /// before each catch-up and each batch (the owner itself never is).
    fn asks_superseded(&self) -> bool {
        self.this != 0
    }

    /// A copy's answer to the owner's runs (`Owner::ask`): the lists it named are heard.
    fn asked(&mut self, reply: Reply) -> anyhow::Result<Asked> {
        match reply {
            Ok(Answer::Resp(ControlResp::Copy {
                log,
                held,
                refused,
                lists,
                ..
            })) => {
                self.heard.extend(lists);
                Ok((log, held, refused))
            }
            Ok(Answer::Resp(r)) => Err(anyhow!("unexpected {r:?}")),
            Ok(a) => Err(anyhow!("unexpected {a:?}")),
            Err(e) => Err(e),
        }
    }

    /// The batches of a fetch's answer from `seq` below `end` (`fetch_log`): from the batch
    /// that holds `seq` if `holding`, else from the first that starts at `seq` or past it.
    fn fetched(reply: Reply, seq: u64, end: u64, holding: bool) -> anyhow::Result<Vec<Batch>> {
        let got = match reply? {
            Answer::Batches(got) => got,
            a => return Err(anyhow!("unexpected {a:?}")),
        };
        Ok(got
            .into_iter()
            .filter(|x| {
                let from = match holding {
                    true => x.end_seq() > seq,
                    false => x.id.first_seq >= seq,
                };
                from && x.end_seq() <= end
            })
            .collect())
    }

    /// A copy to run a look of its own on (`current`, a read, the checkpoint, the handoff):
    /// what the owner knows, no operation, so the owner itself is not changed by it (`Owner`'s
    /// looks take it shared, as before the engine).
    pub fn scratch(&self) -> Coordinator {
        let mut c = self.tell_copy();
        c.ids.clone_from(&self.ids);
        c
    }

    /// The copy a tell runs from (`Owner::tell`): what the owner knows, no operation (and no
    /// node ids: a tell counts no majority).
    pub fn tell_copy(&self) -> Coordinator {
        Coordinator {
            stream: self.stream.clone(),
            epoch: self.epoch,
            ids: vec![],
            log: self.log.clone(),
            len: self.len,
            held: self.held.clone(),
            need: self.need,
            heard: vec![],
            poisoned: self.poisoned,
            acked: self.acked,
            ckpt: self.ckpt,
            ckpt_node: self.ckpt_node,
            this: 0,
            ops: 0,
            slots: 0,
            op: None,
        }
    }

    /// Feeds the coordinator an event: the actions it then needs. A stale one (another
    /// operation's, or a send not awaited) returns none and changes nothing.
    pub fn step(&mut self, e: Event) -> Acts {
        let Some(mut op) = self.op.take() else {
            return Acts::new();
        };
        let acts = match &mut op {
            Op::Takeover(t) => self.step_takeover(t, e),
            Op::Append(p) => self.step_pipe(p, e),
            Op::Tell(t) => self.step_tell(t, e),
            Op::Current(c) => self.step_chains(c, e, false),
            Op::Lookup(c) => self.step_chains(c, e, true),
            Op::Read(r) => self.step_read(r, e),
            Op::Handoff(call, last) => self.step_handoff(*call, *last, e),
            Op::Telling(r) => self.step_telling(r, e),
            #[cfg(test)]
            Op::Sync(s) => self.sync_step(s, e).map(|step| match step {
                Step::Act(a) => smallvec![a],
                Step::Done(Ok(h)) => smallvec![Action::Done(Done::Stored(h))],
                Step::Done(Err(e)) => smallvec![Action::Done(Done::Failed(e))],
            }),
        };
        match acts {
            Some(acts) => {
                let keep = match &op {
                    Op::Append(p) => !p.q.is_empty(),
                    _ => !acts.iter().any(|a| matches!(a, Action::Done(_))),
                };
                if keep {
                    self.op = Some(op);
                }
                acts
            }
            None => {
                self.op = Some(op);
                Acts::new()
            }
        }
    }

    // --- sync ------------------------------------------------------------------------------

    fn sync_start(&mut self, i: usize, from: usize) -> (Sync, Action) {
        let node = self.held[i].0;
        let (call, a) = self.send(node, Request::Control(self.own(None, 0)));
        let s = Sync {
            i,
            node,
            from,
            held: 0,
            at: SyncAt::First(call),
        };
        (s, a)
    }

    /// Sync `s` fed `e`: None if it is not what it waits for (stale: nothing changes).
    fn sync_step(&mut self, s: &mut Sync, e: Event) -> Option<Step<anyhow::Result<u64>>> {
        let at = std::mem::replace(&mut s.at, SyncAt::Check(VecDeque::new()));
        Some(match at {
            SyncAt::Check(mut sends) => match e {
                Event::Superseded { op, yes } if op == self.ops => match yes {
                    true => Step::Done(Err(anyhow!("a newer tell catches node {} up", s.node))),
                    false => {
                        let (c, end) = sends.pop_front().expect("a send checked");
                        let (call, a) = self.send(s.node, Request::Control(c));
                        s.at = SyncAt::Send(call, end, sends);
                        Step::Act(a)
                    }
                },
                _ => {
                    s.at = SyncAt::Check(sends);
                    return None;
                }
            },
            SyncAt::First(c) => match answer(e, c) {
                None => {
                    s.at = SyncAt::First(c);
                    return None;
                }
                Some(r) => match self.asked(r) {
                    Err(e) => Step::Done(Err(e)),
                    Ok((_, _, Some(r))) => Step::Done(Err(r.into())),
                    Ok((_, held, None)) => {
                        s.held = held;
                        self.sync_loop(s)
                    }
                },
            },
            SyncAt::Fetch(c, end) => match answer(e, c) {
                None => {
                    s.at = SyncAt::Fetch(c, end);
                    return None;
                }
                Some(r) => match Self::fetched(r, s.held, end, false) {
                    Err(e) => Step::Done(Err(e)),
                    Ok(got) if got.is_empty() => {
                        // (nothing from `held` on: gone with its retention only if it still
                        // holds the log past it; one that gave the stream up since answers a
                        // peer's fetch with nothing, as it holds nothing, and is no source)
                        let (call, a) = self.send(s.from, Request::Control(self.own(None, 0)));
                        s.at = SyncAt::Probe(call);
                        Step::Act(a)
                    }
                    Ok(got) => self.sync_sends(s, got),
                },
            },
            SyncAt::Probe(c) => match answer(e, c) {
                None => {
                    s.at = SyncAt::Probe(c);
                    return None;
                }
                Some(r) => match self.asked(r) {
                    Err(e) => Step::Done(Err(e)),
                    Ok((_, h, _)) if h < self.len => {
                        Step::Done(Err(anyhow!("node {} no longer holds the log", s.from)))
                    }
                    Ok(_) => self.sync_sends(s, vec![]),
                },
            },
            SyncAt::Send(c, end, sends) => match answer(e, c) {
                None => {
                    s.at = SyncAt::Send(c, end, sends);
                    return None;
                }
                Some(r) => match self.asked(r) {
                    Err(e) => Step::Done(Err(e)),
                    Ok((_, _, Some(r))) => Step::Done(Err(r.into())),
                    Ok((_, h, None)) if h < end => {
                        Step::Done(Err(anyhow!("node {} took nothing at {}", s.node, s.held)))
                    }
                    Ok((_, h, None)) => {
                        s.held = h;
                        self.sync_next(s, sends)
                    }
                },
            },
        })
    }

    /// While the node holds less than the log: the source's batches from where it holds.
    fn sync_loop(&mut self, s: &mut Sync) -> Step<anyhow::Result<u64>> {
        if s.held >= self.len {
            self.held[s.i].1 = s.held;
            return Step::Done(Ok(s.held));
        }
        let (epoch, end) = match decide::fetch_bound(&self.log, self.len, s.held) {
            Ok(b) => b,
            Err(e) => return Step::Done(Err(e)),
        };
        let (call, a) = self.send(s.from, self.fetch_req(epoch, s.held, end, 1 << 20));
        s.at = SyncAt::Fetch(call, end);
        Step::Act(a)
    }

    /// The node's sends of what the source has (`got`), or of the gone point past what it
    /// lacks (model `skip_trimmed`).
    fn sync_sends(&mut self, s: &mut Sync, got: Vec<Batch>) -> Step<anyhow::Result<u64>> {
        let first = decide::sync_first(&self.log, s.held, got.first().map(|b| b.id.first_seq));
        let gone = decide::sync_gone(first, self.len);
        let sends: VecDeque<(Control, u64)> = match decide::sync_takes_gone(first, s.held) {
            true => [(self.own(None, gone), gone)].into(),
            false => (got.iter())
                .map(|b| (self.own(Some(b.bytes.to_vec()), 0), b.end_seq()))
                .collect(),
        };
        self.sync_next(s, sends)
    }

    fn sync_next(
        &mut self,
        s: &mut Sync,
        mut sends: VecDeque<(Control, u64)>,
    ) -> Step<anyhow::Result<u64>> {
        // (one it holds past a gap: the append that found it behind sent it)
        while sends.front().is_some_and(|x| x.1 <= s.held) {
            sends.pop_front();
        }
        let Some((c, end)) = sends.pop_front() else {
            return self.sync_loop(s);
        };
        if self.asks_superseded() {
            sends.push_front((c, end));
            s.at = SyncAt::Check(sends);
            return Step::Act(Action::Superseded { op: self.ops });
        }
        let (call, a) = self.send(s.node, Request::Control(c));
        s.at = SyncAt::Send(call, end, sends);
        Step::Act(a)
    }

    // --- takeover --------------------------------------------------------------------------

    fn step_takeover(&mut self, t: &mut Takeover, e: Event) -> Option<Acts> {
        match &mut t.at {
            TakeoverAt::Nodes(n, call) => {
                let n = *n;
                let Event::Answered { call: c, reply } = e else {
                    return None;
                };
                if c != *call {
                    return None;
                }
                if let Ok(Answer::Resp(ControlResp::Nodes { nodes, .. })) = reply {
                    t.nodes = nodes.len();
                    let promise = Control::Promise {
                        stream: self.stream.clone(),
                        epoch: self.epoch,
                    };
                    let (round, acts) = self.round(self.ids.len(), promise);
                    t.at = TakeoverAt::Promise(round);
                    return Some(acts);
                }
                if n + 1 == self.ids.len() {
                    return Some(smallvec![Action::Done(Done::Failed(no_nodes()))]);
                }
                let (c, a) = self.send(n + 1, Request::Control(self.nodes_req()));
                t.at = TakeoverAt::Nodes(n + 1, c);
                Some(smallvec![a])
            }
            TakeoverAt::Promise(round) => {
                let Event::Answered { call, reply } = e else {
                    return None;
                };
                if !round.take((self.epoch, self.ops), call, reply) {
                    return None;
                }
                if !round.complete() {
                    return Some(Acts::new());
                }
                let replies = round.replies();
                Some(self.promised(t, replies))
            }
            TakeoverAt::Sync(s) => match self.sync_step(s, e)? {
                Step::Act(a) => Some(smallvec![a]),
                Step::Done(r) => {
                    match r {
                        Ok(_) => t.synced.push(t.i),
                        Err(e) => {
                            if let Some(Refused::Deleted(f)) = e.downcast_ref::<Refused>() {
                                t.deleted = t.deleted.max(*f);
                            }
                        }
                    }
                    t.i += 1;
                    Some(self.takeover_next(t))
                }
            },
        }
    }

    /// The promises answered: the copies, refusals and lists, then the first adoption.
    fn promised(&mut self, t: &mut Takeover, replies: impl Iterator<Item = Reply>) -> Acts {
        let mut answers = Vec::with_capacity(self.ids.len());
        for (n, r) in replies.enumerate() {
            match r {
                Ok(Answer::Resp(ControlResp::Copy {
                    log,
                    held,
                    refused,
                    ckpt,
                    lists,
                    ..
                })) => answers.push((n, Some((log, held, refused, ckpt, lists)))),
                // the request itself refused (a door's, a token's: the gateway serves no
                // owner), said as it is, not as a node that did not answer
                Err(e) if format!("{e:#}").contains("forbidden") => {
                    return smallvec![Action::Done(Done::Failed(e))];
                }
                _ => answers.push((n, None)),
            }
        }
        let need = t.nodes / 2 + 1;
        let (mut why, mut heard) = (vec![], vec![]);
        for (node, a) in answers {
            if let Some(a) = &a {
                heard.extend(&a.4);
            }
            let answer = a.map(|(log, held, refused, ckpt, _)| (log, held, refused, ckpt));
            match decide::promise_answer(node, answer) {
                decide::PromiseAnswer::Copy(copy) => t.copies.push(copy),
                decide::PromiseAnswer::Refused(r) => why.push(r),
                decide::PromiseAnswer::None => {}
            }
        }
        t.promised = t.copies.iter().map(|c| c.node).collect();
        if !decide::enough(&self.ids, &t.promised, need, &heard) {
            let e = decide::not_promised(why, &self.ids, &heard, t.promised.len(), need);
            return smallvec![Action::Done(Done::Failed(e))];
        }
        (self.need, self.heard) = (need, heard);
        self.adopt(t)
    }

    /// The best copy past `floor` is the owner's log: each node takes it in turn (model rule
    /// `delete_refuses` for the floor).
    fn adopt(&mut self, t: &mut Takeover) -> Acts {
        let adopted = decide::adopt(&t.copies, t.floor, self.epoch);
        t.source = adopted.source.node;
        (self.log, self.len) = (adopted.log, adopted.len);
        (self.ckpt, self.ckpt_node) = (adopted.ckpt, adopted.ckpt_node);
        (t.synced, t.deleted, t.i) = (vec![], t.floor, 0);
        self.takeover_next(t)
    }

    fn takeover_next(&mut self, t: &mut Takeover) -> Acts {
        if t.i < self.held.len() {
            let (s, a) = self.sync_start(t.i, t.source);
            t.at = TakeoverAt::Sync(s);
            return smallvec![a];
        }
        // (a majority of each list the syncs' answers named too, OwnedCopies `MC_owned_copies`)
        let took = t.synced.len();
        if self.enough(&t.synced) && self.enough(&t.promised) {
            self.acked = self.len;
            return smallvec![Action::Tell, Action::Done(Done::Claimed)];
        }
        if t.deleted <= t.floor {
            let need = self.need;
            let e = anyhow!(
                "{took} of the {need} nodes needed took the log, or the stream's nodes changed under the takeover"
            );
            return smallvec![Action::Done(Done::Failed(e))];
        }
        t.floor = t.deleted;
        self.adopt(t)
    }

    // --- append ----------------------------------------------------------------------------

    /// Appends `b`, a batch of this owner's log at its next sequence number (`Owner::append`).
    pub fn append(&mut self, b: &Bytes, ckpt: bool) -> Acts {
        self.start();
        if self.poisoned {
            let e = anyhow!("an earlier append's outcome is unknown: take over again");
            return smallvec![Action::Done(Done::Failed(e))];
        }
        let seq = self.len;
        let end = match Batch::parse(b.clone()) {
            Ok(b) => b.end_seq(),
            Err(e) => return smallvec![Action::Done(Done::Failed(e))],
        };
        let own = self.own(Some(b.to_vec()), 0);
        // (until the outcome is known: an append dropped mid-flight may be on some nodes, and
        // other bytes at its number would be a second log of the epoch; model rule
        // `poison_first`)
        self.poisoned = true;
        self.heard.clear();
        // (every node, in `held`'s order: `held[i].0` is `i`)
        let (round, acts) = self.round(self.held.len(), own);
        let a = Append::new(seq, end, ckpt, b, false, round);
        let q = [a].into();
        self.op = Some(Op::Append(Pipe { q, piped: false }));
        acts
    }

    /// `append`, for a host that drives each append to its outcome however its request ends
    /// (`serve`): with appends in flight, this one at the number after the last, its round at
    /// once (model `OwnerPipeline`'s `Send`). An outcome `pipe` returns is this append's own;
    /// one `step` returns is the first in flight's, and its failure fails every one after it.
    pub fn pipe(&mut self, b: &Bytes, ckpt: bool) -> Acts {
        match self.op.take() {
            Some(Op::Append(mut p)) if p.piped => {
                let acts = self.pipe_append(&mut p, b, ckpt);
                self.op = Some(Op::Append(p));
                acts
            }
            op => {
                self.op = op;
                let acts = self.append(b, ckpt);
                if let Some(Op::Append(p)) = &mut self.op {
                    p.piped = true;
                }
                acts
            }
        }
    }

    /// The pipeline's host lost one of its requests before its append's outcome (dropped):
    /// no other append follows those in flight, and as with an append `append` started, the
    /// owner takes no other (its outcome not known: `poison_first`).
    pub fn abandon(&mut self) {
        if let Some(Op::Append(p)) = &mut self.op {
            p.piped = false;
        }
    }

    /// An append while others are in flight (`append`): at the number after the last, its
    /// round at once; refused at once, sending nothing, past `DEPTH` (an outcome `append`
    /// returns is that append's own; one `step` returns is the first in flight's).
    fn pipe_append(&mut self, p: &mut Pipe, b: &Bytes, ckpt: bool) -> Acts {
        if p.q.len() >= DEPTH {
            let e = anyhow!("{DEPTH} appends of this owner are in flight already");
            return smallvec![Action::Done(Done::Failed(e))];
        }
        let seq = p.q.back().map_or(self.len, |a| a.end);
        let end = match Batch::parse(b.clone()) {
            Ok(b) => b.end_seq(),
            Err(e) => return smallvec![Action::Done(Done::Failed(e))],
        };
        let own = self.own(Some(b.to_vec()), 0);
        let (round, acts) = self.round(self.held.len(), own);
        p.q.push_back(Append::new(seq, end, ckpt, b, true, round));
        acts
    }

    /// The pipeline fed `e`: an answer of a later append's round is kept until it is first;
    /// the first's step, then each next one whose round is complete, in order (`in_order`);
    /// a failure fails every append after it (`poison_later`).
    fn step_pipe(&mut self, p: &mut Pipe, e: Event) -> Option<Acts> {
        let at = (self.epoch, self.ops);
        let e = match e {
            Event::Answered { call, reply } => {
                for a in p.q.iter_mut().skip(1) {
                    if let AppendAt::Round(r) = &mut a.at
                        && r.owns(at, call)
                    {
                        return r.take(at, call, reply).then(Acts::new);
                    }
                }
                Event::Answered { call, reply }
            }
            e => e,
        };
        let mut acts = self.step_append(p.q.front_mut()?, e)?;
        loop {
            match acts.last() {
                Some(Action::Done(Done::Stored(_))) => {
                    p.q.pop_front();
                }
                Some(Action::Done(_)) => {
                    p.q.clear();
                    return Some(acts);
                }
                _ => return Some(acts),
            }
            let Some(a) = p.q.front_mut() else {
                return Some(acts);
            };
            // (appends still in flight: an outcome of theirs is not known yet)
            self.poisoned = true;
            let AppendAt::Round(r) = &a.at else {
                return Some(acts);
            };
            if !r.complete() {
                return Some(acts);
            }
            let next = self.round_done(a);
            acts.extend(next);
        }
    }

    fn step_append(&mut self, a: &mut Append, e: Event) -> Option<Acts> {
        match &mut a.at {
            AppendAt::Round(round) => {
                let Event::Answered { call, reply } = e else {
                    return None;
                };
                if !round.take((self.epoch, self.ops), call, reply) {
                    return None;
                }
                // (every node's answer first, model rule `join_round`)
                if !round.complete() {
                    return Some(Acts::new());
                }
                Some(self.round_done(a))
            }
            AppendAt::Resend(..) => self.step_resend(a, e),
            AppendAt::CatchUp(s) => match self.sync_step(s, e)? {
                Step::Act(act) => Some(smallvec![act]),
                Step::Done(r) => {
                    if r.is_ok_and(|h| h >= a.end) {
                        a.got.push(a.i);
                    }
                    a.i += 1;
                    Some(self.catch_up_next(a))
                }
            },
        }
    }

    /// The batch sent again fed `e`: once each node it went to answered, the outcome.
    fn step_resend(&mut self, a: &mut Append, e: Event) -> Option<Acts> {
        let Event::Answered { call, reply } = e else {
            return None;
        };
        let AppendAt::Resend(calls, left) = &mut a.at else {
            return None;
        };
        let k = calls.iter().position(|c| c.0 == call)?;
        let (_, i) = calls.swap_remove(k);
        *left -= 1;
        let more = *left > 0;
        match self.asked(reply) {
            // (a node that refuses it again may hold it from its first request, past a gap
            // then: not a refusal of the append, whose outcome is then not known)
            Ok((_, _, Some(_))) => {}
            r => self.holds(a, i, r.map(|(log, held, _)| (log, held))),
        }
        match more {
            true => Some(Acts::new()),
            false => Some(self.decide_append(a)),
        }
    }

    /// An append's round, every node answered: what each holds, then its outcome (or the
    /// nodes short of it sent it again, `behind`).
    fn round_done(&mut self, a: &mut Append) -> Acts {
        let AppendAt::Round(round) = &mut a.at else {
            unreachable!("a round's decision of an append at its round")
        };
        let replies: SmallVec<[Reply; 3]> = round.replies().collect();
        for (i, r) in replies.into_iter().enumerate() {
            self.answered(a, i, r);
        }
        // (a node that took a later append's request before an earlier one's held none of it:
        // once it holds the one before, it is sent it again; model `Resend`)
        let again: SmallVec<[usize; 3]> = (a.short.iter().copied())
            .filter(|&i| a.behind && !a.resent && self.held[i].1 >= a.seq)
            .collect();
        if !again.is_empty() {
            let own = self.own(Some(a.batch.to_vec()), 0);
            let mut calls = SmallVec::new();
            let mut acts = Acts::new();
            for &i in &again {
                let (call, act) = self.send(self.held[i].0, Request::Control(own.clone()));
                calls.push((call, i));
                acts.push(act);
            }
            (a.resent, a.at) = (true, AppendAt::Resend(calls, again.len()));
            return acts;
        }
        self.decide_append(a)
    }

    /// Node `i`'s answer to an append: what it holds (no less than it was known to, for a
    /// later append's: the answer may be older than an earlier one's), or why not.
    fn answered(&mut self, a: &mut Append, i: usize, r: Reply) {
        match self.asked(r) {
            Ok((_, _, Some(r))) => a.why.push(r),
            r => self.holds(a, i, r.map(|(log, held, _)| (log, held))),
        }
    }

    /// Node `i`'s answer that refused nothing: a later append's by the most the node is known
    /// to hold, as its answer to the one before may be newer (it took this one's request
    /// first, past a gap, and holds it once the gap is filled).
    fn holds(&mut self, a: &mut Append, i: usize, r: anyhow::Result<(Vec<(u64, u64)>, u64)>) {
        match r {
            Ok((_, held)) => {
                let held = match a.behind {
                    true => self.held[i].1.max(held),
                    false => held,
                };
                self.held[i].1 = held;
                match decide::took(held, a.end) {
                    true => a.got.push(i),
                    false => a.short.push(i),
                }
            }
            Err(e) => a.unsent += e.downcast_ref::<NotSent>().is_some() as usize,
        }
    }

    /// An append's outcome once its nodes answered: a node behind (down for a while) takes
    /// what it lacks from one that holds it first.
    fn decide_append(&mut self, a: &mut Append) -> Acts {
        if decide::append_needs_catch_up(self.enough(&a.got)) {
            a.from = decide::source_index(&self.held, a.end);
            return self.catch_up_next(a);
        }
        self.appended(a)
    }

    fn catch_up_next(&mut self, a: &mut Append) -> Acts {
        while a.i < self.held.len() {
            if let Some(f) = a.from.filter(|_| self.held[a.i].1 < a.end) {
                let f = self.held[f].0;
                let (s, act) = self.sync_start(a.i, f);
                a.at = AppendAt::CatchUp(s);
                return smallvec![act];
            }
            a.i += 1;
        }
        self.appended(a)
    }

    /// The append's outcome: stored once a majority holds the log through it and no node
    /// answered fenced (a node that answered fenced promised a newer owner: this one steps
    /// down whatever the others took, the outcome not known).
    fn appended(&mut self, a: &mut Append) -> Acts {
        let fenced = decide::fenced(&a.why);
        if fenced || !self.enough(&a.got) {
            let why = std::mem::take(&mut a.why);
            let e = decide::not_taken(why, a.unsent, self.held.len(), a.got.len(), self.need);
            let e = decide::with_unknown(e, &self.ids, &self.heard);
            return smallvec![Action::Done(Done::Failed(e))];
        }
        (self.len, self.poisoned) = (a.end, false);
        self.acked = a.end;
        if a.ckpt {
            (self.ckpt, self.ckpt_node) = (Some(a.seq), None);
        }
        smallvec![Action::Tell, Action::Done(Done::Stored(a.seq))]
    }

    // --- tell ------------------------------------------------------------------------------

    /// Starts this tell's copy (`Action::Tell`, numbered with `set_tell`): it tells every node
    /// what the owner knows acknowledged, and brings a node behind up from a node that holds
    /// the log, round after round, until each holds it or refuses, a newer tell supersedes
    /// it, or `TELL_TRIES` pass (model rule `catch_up_idle`). Limitation: a node down past
    /// `TELL_TRIES` waits for the owner's next request.
    pub fn tell(&mut self) -> Acts {
        self.start();
        let mut t = Tell {
            left: (0..self.held.len()).collect(),
            behind: vec![],
            k: 0,
            round: 0,
            from: 0,
            wait: TELL_WAIT,
            at: TellAt::Check,
        };
        let acts = self.tell_round(&mut t);
        if !acts.iter().any(|a| matches!(a, Action::Done(_))) {
            self.op = Some(Op::Tell(t));
        }
        acts
    }

    fn tell_round(&mut self, t: &mut Tell) -> Acts {
        let from =
            decide::source(&self.held, self.len, t.round).filter(|_| t.round < TELL_TRIES as usize);
        let Some(from) = from else {
            return smallvec![Action::Done(Done::Ended)];
        };
        (t.round, t.from, t.k) = (t.round + 1, from, 0);
        t.behind = vec![];
        self.tell_next(t)
    }

    fn tell_next(&mut self, t: &mut Tell) -> Acts {
        if t.k < t.left.len() {
            t.at = TellAt::Check;
            return smallvec![Action::Superseded { op: self.ops }];
        }
        if t.behind.is_empty() {
            return smallvec![Action::Done(Done::Ended)];
        }
        t.left = std::mem::take(&mut t.behind);
        t.at = TellAt::Sleep;
        let (op, wait) = (self.ops, t.wait);
        smallvec![Action::Sleep { op, wait }]
    }

    fn step_tell(&mut self, t: &mut Tell, e: Event) -> Option<Acts> {
        match &mut t.at {
            TellAt::Check => match e {
                Event::Superseded { op, yes } if op == self.ops => match yes {
                    true => Some(smallvec![Action::Done(Done::Ended)]),
                    false => {
                        let (s, a) = self.sync_start(t.left[t.k], t.from);
                        t.at = TellAt::Sync(s);
                        Some(smallvec![a])
                    }
                },
                _ => None,
            },
            TellAt::Sync(s) => match self.sync_step(s, e)? {
                Step::Act(a) => Some(smallvec![a]),
                Step::Done(r) => {
                    let len = self.len;
                    match r {
                        Ok(h) if h >= len => {}
                        Err(e) if e.downcast_ref::<Refused>().is_some() => {}
                        _ => t.behind.push(t.left[t.k]),
                    }
                    t.k += 1;
                    Some(self.tell_next(t))
                }
            },
            TellAt::Sleep => match e {
                Event::Woke { op } if op == self.ops => {
                    t.wait = (t.wait * 2).min(TELL_WAIT_MAX);
                    Some(self.tell_round(t))
                }
                _ => None,
            },
        }
    }

    /// Tells every node what the owner knows, bounded by `TOLD_WAIT`, as a coordinator of its
    /// own that holds nothing of this one (`Owner::telling`: a caller that holds the owner
    /// behind a lock lets go of it before it waits).
    pub fn telling(&self) -> (Coordinator, Acts) {
        let mut c = Coordinator::blank(String::new(), self.epoch, vec![]);
        let op = c.start();
        let (round, mut acts) = c.round(self.held.len(), self.own(None, 0));
        acts.insert(
            0,
            Action::Deadline {
                op,
                wait: TOLD_WAIT,
            },
        );
        if round.replies.is_empty() {
            acts.push(Action::Done(Done::Ended));
        } else {
            c.op = Some(Op::Telling(round));
        }
        (c, acts)
    }

    fn step_telling(&mut self, round: &mut Round, e: Event) -> Option<Acts> {
        match e {
            Event::Answered { call, reply } => {
                if !round.take((self.epoch, self.ops), call, reply) {
                    return None;
                }
                Some(match round.complete() {
                    true => smallvec![Action::Done(Done::Ended)],
                    false => Acts::new(),
                })
            }
            Event::TimedOut { op } if op == self.ops => Some(smallvec![Action::Done(Done::Ended)]),
            _ => None,
        }
    }

    // --- current and lookup ----------------------------------------------------------------

    /// Whether this owner still holds the stream, as its nodes answer a read that promises
    /// nothing (`Owner::current`; `decide::current`).
    pub fn current(&mut self) -> Acts {
        self.start();
        self.heard.clear();
        let nodes: Vec<usize> = self.held.iter().map(|h| h.0).collect();
        self.chains(nodes, false)
    }

    /// Each of `nodes` asked `Control::Owned` (of an operation just started).
    fn chains(&mut self, nodes: Vec<usize>, lookup: bool) -> Acts {
        let owned = Control::Owned {
            stream: self.stream.clone(),
        };
        let mut acts = Acts::with_capacity(nodes.len());
        let mut calls = Vec::with_capacity(nodes.len());
        for &n in &nodes {
            let (call, a) = self.send(n, Request::Control(owned.clone()));
            calls.push(Some(call));
            acts.push(a);
        }
        let k = nodes.len();
        let c = Chains {
            nodes,
            calls,
            fences: vec![0; k],
            said: vec![None; k],
        };
        let mut c = c;
        match (k, lookup) {
            (0, _) => acts.extend(self.chains_done(&mut c, lookup)),
            (_, true) => self.op = Some(Op::Lookup(c)),
            (_, false) => self.op = Some(Op::Current(c)),
        }
        acts
    }

    fn step_chains(&mut self, c: &mut Chains, e: Event, lookup: bool) -> Option<Acts> {
        let Event::Answered { call, reply } = e else {
            return None;
        };
        let k = c.calls.iter().position(|x| *x == Some(call))?;
        c.calls[k] = None;
        let n = c.nodes[k];
        let first = call.slot < c.nodes.len() as u32;
        let mut acts = Acts::new();
        match (first, reply) {
            (true, Ok(Answer::Resp(ControlResp::Copy { fence, lists, .. }))) => {
                if !lookup {
                    self.heard.extend(lists);
                }
                c.fences[k] = fence;
                let floor = Control::Floor {
                    stream: self.stream.clone(),
                };
                let (call, a) = self.send(n, Request::Control(floor));
                c.calls[k] = Some(call);
                acts.push(a);
            }
            (false, Ok(Answer::Resp(r))) => {
                if let Some(deleted) = r.deleted() {
                    c.said[k] = Some((n, c.fences[k], deleted));
                }
            }
            _ => {}
        }
        if c.calls.iter().all(Option::is_none) {
            acts.extend(self.chains_done(c, lookup));
        }
        Some(acts)
    }

    fn chains_done(&mut self, c: &mut Chains, lookup: bool) -> Acts {
        let said: Vec<(usize, u64, u64)> = c.said.iter().flatten().copied().collect();
        if lookup {
            let said: Vec<(u64, u64)> = said.iter().map(|s| (s.1, s.2)).collect();
            let newest = decide::newer_of_answers(&said, self.ids.len());
            return smallvec![Action::Done(Done::Newer(newest))];
        }
        let nodes: Vec<usize> = said.iter().map(|s| s.0).collect();
        if !self.enough(&nodes) {
            let e = anyhow!("{} of the {} nodes needed answered", said.len(), self.need);
            return smallvec![Action::Done(Done::Failed(e))];
        }
        // (deleted below `deleted`: an owner under it is deleted)
        let current = decide::current(self.epoch, &said);
        smallvec![Action::Done(Done::Current(current))]
    }

    // --- reads -----------------------------------------------------------------------------

    /// The log's events from sequence number `from`, at most about `max_bytes` of them, from
    /// a node that holds the log through its end (`Owner::read`).
    pub fn read(&mut self, from: u64, max_bytes: u32) -> Acts {
        self.start();
        match self.holder() {
            Ok(node) => self.read_from(node, from, max_bytes, Then::Events),
            Err(e) => smallvec![Action::Done(Done::Failed(e))],
        }
    }

    /// The stream's latest checkpoint the owner knows, read (`Owner::read_checkpoint`): from
    /// the node that handed it over at the takeover, or for the owner's own from any node of
    /// its log.
    pub fn read_checkpoint(&mut self) -> Acts {
        self.start();
        let Some(k) = self.ckpt else {
            return smallvec![Action::Done(Done::Checkpoint(None))];
        };
        let node = match self.ckpt_node {
            Some(n) => n,
            None => match self.holder() {
                Ok(n) => n,
                Err(e) => return smallvec![Action::Done(Done::Failed(e))],
            },
        };
        self.read_from(node, k, 1, Then::Checkpoint(k))
    }

    /// The stream's last event if it is a handoff and retention left it
    /// (`Owner::last_handoff`).
    pub fn last_handoff(&mut self) -> Acts {
        self.start();
        let Some(last) = self.len.checked_sub(1) else {
            return smallvec![Action::Done(Done::Handoff(None))];
        };
        let node = match self.holder() {
            Ok(n) => n,
            Err(e) => return smallvec![Action::Done(Done::Failed(e))],
        };
        let (epoch, end) = match decide::fetch_bound(&self.log, self.len, last) {
            Ok(b) => b,
            Err(e) => return smallvec![Action::Done(Done::Failed(e))],
        };
        let (call, a) = self.send(node, self.fetch_req(epoch, last, end, 1));
        self.op = Some(Op::Handoff(call, end));
        smallvec![a]
    }

    fn holder(&self) -> anyhow::Result<usize> {
        let node = self.held.iter().find(|h| h.1 >= self.len);
        Ok(node.context("no node holds the log")?.0)
    }

    fn read_from(&mut self, node: usize, from: u64, max_bytes: u32, then: Then) -> Acts {
        let mut r = Read {
            node,
            from,
            max_bytes,
            out: vec![],
            bytes: 0,
            count: 0,
            seq: from,
            end: 0,
            call: Call {
                epoch: 0,
                op: 0,
                slot: 0,
            },
            then,
        };
        let acts = self.read_next(&mut r);
        if !acts.iter().any(|a| matches!(a, Action::Done(_))) {
            self.op = Some(Op::Read(r));
        }
        acts
    }

    fn read_next(&mut self, r: &mut Read) -> Acts {
        if r.seq >= self.len {
            return self.read_done(r);
        }
        // (from the batch that holds `seq`: `from` may be inside one, and its events before
        // `from` are let go)
        let (epoch, end) = match decide::fetch_bound(&self.log, self.len, r.seq) {
            Ok(b) => b,
            Err(e) => return smallvec![Action::Done(Done::Failed(e))],
        };
        let (call, a) = self.send(r.node, self.fetch_req(epoch, r.seq, end, r.max_bytes));
        (r.call, r.end) = (call, end);
        smallvec![a]
    }

    fn step_read(&mut self, r: &mut Read, e: Event) -> Option<Acts> {
        let Event::Answered { call, reply } = e else {
            return None;
        };
        if call != r.call {
            return None;
        }
        let got = match Self::fetched(reply, r.seq, r.end, true) {
            Ok(got) => got,
            Err(e) => return Some(smallvec![Action::Done(Done::Failed(e))]),
        };
        if got.is_empty() {
            let e = anyhow!("node {} holds nothing at {}", r.node, r.seq);
            return Some(smallvec![Action::Done(Done::Failed(e))]);
        }
        let mut full = false;
        for b in got {
            // (the answer is one wire batch of these events, as a format-3 batch carries them:
            // what it holds is what it costs there, not the stored batch's bytes, and at most
            // `MAX_EVENTS_PER_BATCH` of them. Past that, the reader asks again from `seq`; a
            // stored batch is never split)
            let cost: u64 = b.events().map(|e| e.payload.len() as u64 + 14).sum();
            let n = b.end_seq() - b.id.first_seq;
            if overfull(r.bytes, r.count, cost, n) {
                full = true;
                break;
            }
            (r.bytes, r.count) = (r.bytes + cost, r.count + n);
            for (k, e) in b.events().enumerate() {
                let at = b.id.first_seq + k as u64;
                if at >= r.from {
                    r.out.push((at, e.payload));
                }
            }
            r.seq = b.end_seq();
        }
        if full || r.bytes >= r.max_bytes as u64 {
            return Some(self.read_done(r));
        }
        Some(self.read_next(r))
    }

    fn read_done(&mut self, r: &mut Read) -> Acts {
        let out = std::mem::take(&mut r.out);
        let done = match r.then {
            Then::Events => Done::Events(out),
            // (the first event read is `k`'s: `fetch_log` keeps the batch that holds it, no
            // later)
            Then::Checkpoint(k) => match out.first().and_then(|e| ControlEvent::parse(&e.1)) {
                Some(ControlEvent::Checkpoint { state }) => Done::Checkpoint(Some((k, state))),
                _ => Done::Failed(anyhow!("no checkpoint at {k}")),
            },
        };
        smallvec![Action::Done(done)]
    }

    fn step_handoff(&mut self, at: Call, end: u64, e: Event) -> Option<Acts> {
        let Event::Answered { call, reply } = e else {
            return None;
        };
        if call != at {
            return None;
        }
        let last = self.len - 1;
        let got = match Self::fetched(reply, last, end, true) {
            Ok(got) => got,
            Err(e) => return Some(smallvec![Action::Done(Done::Failed(e))]),
        };
        let e = (got.iter())
            .flat_map(|b| (b.id.first_seq..).zip(b.events()))
            .find(|e| e.0 == last);
        let h = match e.and_then(|e| ControlEvent::parse(&e.1.payload)) {
            Some(ControlEvent::Handoff { from, to, note }) => Some((last, from, to, note)),
            _ => None,
        };
        Some(smallvec![Action::Done(Done::Handoff(h))])
    }
}

#[cfg(test)]
impl Coordinator {
    /// Node `held[i]` caught up from node `from` alone, its outcome how far it then holds the
    /// log (`Done::Stored`).
    pub(crate) fn sync_alone(&mut self, i: usize, from: usize) -> Acts {
        self.start();
        let (s, a) = self.sync_start(i, from);
        self.op = Some(Op::Sync(s));
        smallvec![a]
    }

    /// The owner's runs and marks, as a request with no batch carries them.
    pub(crate) fn own_req(&self) -> Control {
        self.own(None, 0)
    }

    /// The owner's checkpoint, and the node that handed it, as a test sets them.
    pub(crate) fn set_ckpt(&mut self, ckpt: Option<u64>, node: Option<usize>) {
        (self.ckpt, self.ckpt_node) = (ckpt, node);
    }

    /// The owner as a test sets it: its log, length, mark and the nodes' held.
    pub(crate) fn set(
        &mut self,
        log: Vec<(u64, u64)>,
        len: u64,
        acked: u64,
        held: Vec<(usize, u64)>,
    ) {
        (self.log, self.len, self.acked, self.held) = (log, len, acked, held);
    }
}

/// Why a node holding no owner of a request's epoch refuses it (`Owners`, model `Serve`;
/// rules `no_resume`, `epoch_key`, `fence`, `delete_refuses`): the newest fence and floor a
/// majority answered (`Coordinator::lookup`), as the refusal's code, number and words.
pub fn missing(epoch: u64, newest: Option<(u64, u64)>) -> (OwnerCode, u64, &'static str) {
    match decide::missing_owner(epoch, newest) {
        decide::MissingOwner::Deleted(floor) => (
            OwnerCode::Deleted,
            floor,
            "the stream is deleted above the claim",
        ),
        decide::MissingOwner::Fenced(fence) => (
            OwnerCode::Fenced,
            fence,
            "a newer claim took the stream over",
        ),
        decide::MissingOwner::Reclaim => (
            OwnerCode::Reclaim,
            0,
            "this node holds no owner of the claim's epoch: claim again",
        ),
    }
}

/// The reply of `e` if it answers `call`.
fn answer(e: Event, call: Call) -> Option<Reply> {
    match e {
        Event::Answered { call: c, reply } if c == call => Some(reply),
        _ => None,
    }
}

fn no_nodes() -> anyhow::Error {
    anyhow!("no node said which nodes the stream has")
}
