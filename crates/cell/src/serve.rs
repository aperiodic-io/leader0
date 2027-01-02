//! What clients ask of a node, in today's wire protocol: appends, reads, feeds, positions,
//! deletes, and owned streams' owners. A write is an op of the log and answered once this node
//! applied it; a read is of what it applied.
use crate::core::Core;
use crate::moves::Said;
use crate::node::{By, CONN_OUT, Conn, End, Node, Payer, Run, say};
use crate::op::{Head, Kind as Op};
use crate::peer::{Peer, Rate};
use crate::read::{self, Cold, Place, View, batches};
use crate::scrub::Found;
use crate::seg::Segs;
use crate::table::{Done, Log, MOST_HELD, Rec, Refusal, Stream};
use crate::wal::Store;
use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use leader0_export::config::NOT_IN_BUILD;
use leader0_wire::control::{Command, Scope};
use leader0_wire::cursor::{Cursor, cursor_from_wire, position};
use leader0_wire::keys::Presented;
use leader0_wire::owned::ControlEvent;
use leader0_wire::proto::*;
use leader0_wire::serve::{Need, key_allows, names_its_writers, need, rate_key};
use rustc_hash::FxHashMap;
use std::collections::{BTreeMap, BinaryHeap, HashMap, HashSet};
use std::sync::Arc;
use std::time::Instant;

pub(crate) mod fork;
pub use fork::Forks;

/// Queued to a client's socket: past it its feeds read from the log what they have not sent.
pub(crate) const FEED_OUT: usize = 8 << 20;
/// Read for a feed at once.
pub(crate) const FEED_READ: usize = 1 << 20;
/// Batches in one answer.
const FETCH_MOST: usize = MAX_FRAME_BYTES - (1 << 20);
pub const FEEDS_PER_CONN: usize = 1024;
/// The streams that a connection's feeds are of and the logs that their cursors name, together: up to
/// 50 MiB of them.
pub const NAMES_PER_CONN: usize = 64 << 10;
/// What a client is told of a stream whose tenant is on its way to another cell, or there.
/// Why an append to an extents class that was a class of another kind when its stream was first written, is refused.
pub const WHOLE: &str =
    "holds batches that were not kept whole: an extents class is to be set before its first write";
pub const MOVING: &str = "the stream is being moved to another cell, or was: try again";

/// A connection and the request on it.
pub type To = (usize, u64);

/// A write that passed its checks: under its token's rate, till it is its turn.
pub struct Rated {
    kind: Op,
    head: Vec<u8>,
    body: Bytes,
    req: Req,
    pub payer: Payer,
    /// Bytes a second, and the key that is held to it, if it is one's.
    rate: u64,
    by: Option<Presented>,
    since: std::time::Instant,
}

/// The rate, in bytes a second, of a token that may only read and has none: what it logs are its
/// groups' positions, and the log is every tenant's.
const READERS: u64 = 256 << 10;

/// Who pays for a write: its payer and rate, and the key it is held to.
pub type Pays = ((Payer, Option<u64>), Option<Presented>);

/// A write that waits for its entry.
pub enum Req {
    /// Append `at` of `frames[frame]`.
    Append {
        frame: u64,
        at: usize,
        copies: u8,
        batch: Bytes,
    },
    /// (these of so many bytes in the log)
    Delete(To, usize),
    Commit(To, usize),
    Claim(To, u64, usize),
    /// (and its batch: a retry of it is told that it is stored)
    Own(To, usize, Bytes),
    /// A step of a tenant's move, or batches of it, of so many bytes.
    Move(To, usize),
    /// A command of the edition's.
    Command(To),
    /// As `Command`, one that suspends: answered as that is asked.
    Suspend(To),
    /// An op of fork `.0`'s (`fork::Fork`), of so many bytes.
    Fork(u64, usize),
}

impl Req {
    /// What it adds to `inflight`, and is charged under its token's rate.
    pub(crate) fn len(&self) -> usize {
        match self {
            Req::Append { batch, .. } => logged(&[], batch),
            Req::Delete(_, n)
            | Req::Commit(_, n)
            | Req::Claim(_, _, n)
            | Req::Own(_, n, _)
            | Req::Move(_, n)
            | Req::Fork(_, n) => *n,
            Req::Command(_) | Req::Suspend(_) => 0,
        }
    }
}

/// The bytes that an op is in the log.
fn logged(head: &[u8], body: &[u8]) -> usize {
    crate::op::OP_HEAD + head.len() + body.len()
}

/// A frame of appends, answered at once when each has its ack.
pub struct Frame1 {
    pub to: To,
    pub many: bool,
    pub left: usize,
    pub acks: Vec<Ack>,
    /// Who paid, as the connection's token when the frame came: what the traffic counters count under.
    pub payer: Payer,
    /// Each append's batch bytes, counted when it is acknowledged.
    pub sizes: Vec<u64>,
    /// When it came: each ack's time is `leader0_append_seconds`.
    pub since: Instant,
    /// How many of them wait at a gap. Once all the others have their ack the frame has its answer:
    /// they are other writers' as well, or the very one that is waited for.
    pub waits: usize,
}

/// The batches of a frame that are not taken yet.
pub struct Rest {
    pub frame: u64,
    pub bodies: std::iter::Enumerate<std::vec::IntoIter<Bytes>>,
}

/// Decompressed in a turn of the loop, and a batch more: some tens of milliseconds.
// ponytail: on the loop; a thread that does if clients send much of it
pub const INFLATE: usize = 16 << 20;

/// How many looks at what is stored may be under way for one more to begin for a batch that its tenant's share
/// has no room for: nothing else counts it, and its client could ask for any number.
pub const LOOKS: usize = 64;

/// An ack of a batch refused before it is stored.
fn none(crc: u32) -> Ack {
    Ack {
        status: AckStatus::Rejected,
        copies: 0,
        nodes: vec![],
        crc,
    }
}

/// An append's answer, as today's node labels its time.
pub const OUTCOMES: [&str; 4] = ["ok", "duplicate", "rejected", "error"];

/// The batch that an append waits for: its stream, writer, epoch and first number; and how many batches
/// had been forgotten by then, in which run of the core. Since another was, its place may be another's.
struct Wait((Box<str>, Box<str>, u64, u64), (u64, u64));

/// An append applied at `idx`, till readers see it and enough disks have it.
pub struct Pend {
    idx: u64,
    /// The batch, while it waits at a gap (rule `at_shown` of `CellHole`).
    waits: Option<Wait>,
    frame: u64,
    at: usize,
    status: AckStatus,
    copies: u8,
    crc: u32,
    until: Instant,
}

/// A delete applied at `idx`, whose answer waits till no member shows the stream (`Node::answer_deletes`).
pub struct Deleting {
    pub to: To,
    pub idx: u64,
    pub answer: Got,
    pub until: Instant,
}

/// A request that waits for this node to have applied entry `at` (None: the leader is asked).
pub struct Parked {
    pub at: Option<u64>,
    /// `at` was this log's end.
    pub own: bool,
    pub until: Instant,
    pub ask: Ask,
    /// The bytes that its client's `asks` has of it.
    pub held: usize,
    pub to: To,
}

/// Why a node shows nothing (`Core::fresh`).
pub const CUT: &str = "a majority of the cell did not answer: this node cannot say";

/// What a turn of the loop has of an answer that it encodes itself, for each of its bytes: JSON takes as many times
/// as long to make as bytes to pass on, near enough.
pub const JSON: usize = 16;
/// What a request takes that waits, past its own bytes and its view's.
pub const HELD: usize = 512;

impl Parked {
    /// It waits for a barrier, or did.
    pub fn asks(&self) -> bool {
        !self.own && !matches!(self.ask, Ask::Early(_) | Ask::Nodes(_))
    }
}

impl Got {
    pub fn len(&self) -> usize {
        match self {
            Got::Frame(_, b) | Got::Feed(b, ..) => b.iter().map(Bytes::len).sum(),
            _ => 0,
        }
    }
}

/// Whether `f` is answered from what this node has applied (rule `first_barrier`): not so are what
/// writes, what an operator asks of the node itself, and what waits for a barrier anyway.
/// A commit is: a scoped token's is checked against the logs there are.
fn early(f: &Frame) -> bool {
    use Control::*;
    match f.kind {
        Kind::Subscribe | Kind::SubscribeMany => true,
        Kind::Control => serde_json::from_slice(&f.body).is_ok_and(|c| {
            !matches!(
                c,
                Status | Nodes { .. } | Repair | Scrub | Delete { .. } | DeleteOwned { .. }
            )
        }),
        _ => false,
    }
}

pub enum Ask {
    Control(Control),
    Owner(OwnerReq),
    /// Nothing but to know that this node is `caught`; it is never too late for that.
    Start,
    /// What came before it was: it is taken then, in the order it came.
    Early(Frame),
    Repair,
    Mover(crate::moves::Ask),
    /// Whether the edition has the key that a connection's hello gave.
    Key(Presented),
    /// Which nodes there are, held till this node knows the cell (`knows_cell`).
    Nodes(Control),
}

/// What a key opened: which, once what entry was applied, at what time.
pub type Opened = ((Presented, u64, u64), Option<Scope>);

/// Whom a read is for.
pub enum Who {
    /// A client's read, and the streams that its answer is of.
    Client(To, Vec<String>),
    Feed(u64),
    /// An append whose range is taken: whether by the same batch.
    Same {
        frame: u64,
        at: usize,
        copies: u8,
        idx: u64,
        crc: u32,
    },
    /// A fork's (`fork::Fork`), for the request on its connection.
    Fork(u64, usize),
}

pub enum Got {
    Frame(Kind, Vec<Bytes>),
    Same(Option<bool>),
    /// Not all of it is here: asked again once this node applied all it has.
    Again(Control),
    /// Batches, and whether they are all that was wanted.
    Feed(Vec<Bytes>, bool, Vec<(String, u64, u64)>),
    Fork(fork::Seen),
}

/// Each log's next number, and whether a thread reads from there.
type Behind = Option<(HashMap<(String, u64), u64>, bool)>;

pub struct Feed {
    pub to: To,
    pub row: u32,
    /// The last entry applied when it was opened.
    since: u64,
    /// The stay of the stream's tenant that it began in (`Marks::stay`).
    pub stay: u64,
    /// What it counts for in `Conn::names`.
    names: usize,
    /// What it has not sent, read from the log: each log's next number, and whether a thread is
    /// at it. None: it sends as entries are applied.
    pub(crate) behind: Behind,
    /// What the table has not reached yet of the cursor it began with (`ahead`): what is before
    /// it is no news, whenever this node comes to apply it.
    past: Cursor,
}

/// Leaves of `past` what `s` may yet have batches before: not a log it has all of that, nor one of
/// an epoch that takes no more, for its writer has a newer one or a delete is past it.
fn ahead(past: &mut Cursor, s: &Stream) {
    if past.is_empty() {
        return;
    }
    let mut newest = HashMap::<&str, (u64, u64)>::new();
    for l in &s.logs {
        let x = newest.entry(&l.writer).or_default();
        *x = (*x).max((l.epoch, l.next));
    }
    past.retain(|l, n| {
        l.epoch >= s.floor && (newest.get(&l.writer[..])).is_none_or(|x| *x < (l.epoch, *n))
    });
}

/// Batches as `Kind::Batches` has them: each after its length.
fn framed(got: &[(Bytes, u64)]) -> Vec<u8> {
    let mut body = Vec::with_capacity(got.iter().map(|b| b.0.len() + 4).sum());
    for (b, _) in got {
        body.extend((b.len() as u32).to_le_bytes());
        body.extend_from_slice(b);
    }
    body
}

fn place<'a>(v: &'a View, segs: &'a Segs, store: &'a Store) -> Place<'a> {
    let stream = &v.stream;
    Place {
        stream,
        segs,
        store,
    }
}

/// The first `most` of `all` by their keys, in their order.
fn first_of<K: Ord + Copy, V>(mut all: Vec<(K, V)>, most: usize) -> Vec<(K, V)> {
    if all.len() > most {
        all.select_nth_unstable_by_key(most, |l| l.0);
        all.truncate(most);
    }
    all.sort_unstable_by_key(|l| l.0);
    all
}

fn json(r: &ControlResp) -> Got {
    let failed = |e: serde_json::Error| (Kind::Error, e.to_string().into_bytes());
    let (mut kind, mut b) = r.encode().map_or_else(failed, |b| (Kind::ControlResp, b));
    // (a frame's header is 9 bytes of it)
    if b.len() + 9 > MAX_FRAME_BYTES {
        (kind, b) = (
            Kind::Error,
            b"the answer is too large for one frame".to_vec(),
        );
    }
    Got::Frame(kind, vec![b.into()])
}

fn owner(head: &OwnerResp, tail: &[u8]) -> Got {
    Got::Frame(Kind::Owner, vec![encode_owner(head, tail)])
}

fn refused(code: OwnerCode, at: u64, why: impl std::fmt::Display) -> Got {
    let why = why.to_string();
    owner(&OwnerResp::Refused { code, at, why }, &[])
}

fn log_id(stream: &str, writer: &str, epoch: u64) -> LogId {
    LogId {
        stream: stream.into(),
        writer: writer.into(),
        epoch,
    }
}

/// Every record of the stream.
fn all(l: &Log) -> (u64, u64) {
    (l.start, l.next)
}

pub fn names(what: &str, s: &str) -> Result<()> {
    ensure!(
        !s.is_empty() && s.len() <= MAX_NAME && !s.contains('\0'),
        "a {what}'s name is 1 to {MAX_NAME} bytes"
    );
    Ok(())
}

/// An owner's request refused by the log's rules, in the words of today's node.
fn ruled(r: Refusal) -> Got {
    if let Refusal::Edition(no) = r {
        return Got::Frame(Kind::Error, vec![no.why.into()]);
    }
    let (code, at) = refusal(r);
    match code {
        OwnerCode::Fenced => refused(code, at, Refused::Fenced(at)),
        OwnerCode::Deleted => refused(code, at, Refused::Deleted(at)),
        OwnerCode::Exists => refused(code, at, Refused::Written),
        OwnerCode::Reclaim => refused(code, at, "no owner of the epoch: claim again"),
        OwnerCode::SeqMismatch => refused(code, at, format!("the stream's next is {at}")),
        OwnerCode::Unknown => refused(code, at, MOVING),
        _ => refused(code, at, Refused::Malformed),
    }
}

/// A cursor names as many logs as today's node takes in one.
fn few(cursor: &WireCursor) -> Result<()> {
    ensure!(
        cursor.len() <= MAX_CURSOR_LOGS,
        "a cursor names at most {MAX_CURSOR_LOGS} writer logs"
    );
    Ok(())
}

fn refusal(r: Refusal) -> (OwnerCode, u64) {
    match r {
        Refusal::Deleted(f) => (OwnerCode::Deleted, f),
        // (never claimed, as far as the log had it: it restarted from nothing, or is another's)
        Refusal::Fenced(0) => (OwnerCode::Reclaim, 0),
        Refusal::Fenced(e) => (OwnerCode::Fenced, e),
        Refusal::NotNext(n) => (OwnerCode::SeqMismatch, n),
        Refusal::Other => (OwnerCode::Exists, 0),
        // (it claims again, and reads: by then of the cell that has the stream)
        Refusal::Moving | Refusal::Share(_) => (OwnerCode::Unknown, 0),
        Refusal::Malformed
        | Refusal::Logs
        | Refusal::Far
        | Refusal::Lost(_)
        | Refusal::Edition(_)
        | Refusal::Groups { .. }
        | Refusal::Whole
        | Refusal::Positions => (OwnerCode::Malformed, 0),
    }
}

impl Node {
    pub fn may(&self, t: usize, need: Need) -> bool {
        match self.conns.get(&t).map(|c| &c.end) {
            Some(End::Client) => true,
            Some(End::Scoped(i)) => self.cfg.tokens[*i].allows(need),
            // (rule `every_request`: a key that was taken back stops here, on a connection of before)
            Some(End::Key(k)) => self.opened(k).is_some_and(|s| key_allows(&s, need)),
            _ => false,
        }
    }

    /// What key `k` opens now.
    fn opened(&self, k: &Presented) -> Option<std::cell::Ref<'_, Scope>> {
        // (a frame of appends, or all the feeds of a connection, ask it by the thousand)
        let at = (*k, self.core.applied, self.times().1);
        if !matches!(&*self.scope.borrow(), Some(o) if o.0 == at) {
            let now = self.core.table.edition.opens(k, at.2);
            *self.scope.borrow_mut() = Some((at, now));
        }
        let of = std::cell::Ref::filter_map(self.scope.borrow(), |o| o.as_ref()?.1.as_ref());
        of.ok()
    }

    /// Why nobody reads any of `streams` here.
    fn hides(&self, streams: &[String]) -> Option<&'static str> {
        streams.iter().find_map(|s| self.hidden(s))
    }

    /// Whether the key that opened connection `t`, if one did, opens anything still.
    fn still(&self, t: usize) -> bool {
        let of = self.conns.get(&t).map(|c| &c.end);
        let Some(End::Key(k)) = of else { return true };
        self.opened(k).is_some()
    }

    /// Why nobody reads `stream` here, as far as this node has applied: its tenant is in another cell,
    /// or the edition hides it.
    pub fn hidden(&self, stream: &str) -> Option<&'static str> {
        let t = &self.core.table;
        match t.marks.reads(stream) {
            true => t.edition.hides(stream),
            false => Some(MOVING),
        }
    }

    pub fn frame(&mut self, t: usize, f: Frame) {
        let to = (t, f.req_id);
        self.size = f.body.len();
        // (rule `lease`: a majority may answer yet. Nor before those that it sent earlier and that wait still)
        let before = self.conns.get(&t).is_some_and(|c| c.early > 0);
        if (!(self.caught && self.core.fresh()) || before) && early(&f) {
            self.park(None, Ask::Early(f), to);
        } else {
            self.serve(to, f);
        }
        self.size = 0;
    }

    fn serve(&mut self, to: To, f: Frame) {
        let t = to.0;
        let r = match f.kind {
            Kind::Append => {
                self.appends(to, false, vec![f.body]);
                Ok(())
            }
            Kind::AppendMany => decode_append_many(f.body).map(|a| self.appends(to, true, a)),
            Kind::Control => match serde_json::from_slice(&f.body) {
                Ok(c) if !self.may(t, need(&c)) => Err(anyhow::anyhow!("forbidden")),
                Ok(c) => self.control(to, c, false),
                Err(e) => Err(e.into()),
            },
            Kind::Owner => self.own(to, &f.body),
            Kind::Subscribe | Kind::SubscribeMany => {
                let r = match f.kind {
                    Kind::Subscribe => {
                        Subscribe::decode(&f.body).and_then(|s| self.subscribe(to, s))
                    }
                    _ => self.subscribe_many(to, &f.body),
                };
                self.count.subscribed[r.is_err() as usize] += 1;
                // (who hears an error takes its feed for ended)
                if let Err(e) = r {
                    self.end_feed(to, format!("{e:#}"));
                }
                Ok(())
            }
            Kind::Raft => self.mover(to, f.body),
            k => Err(anyhow::anyhow!("a client sends no {k:?}")),
        };
        if let Err(e) = r {
            self.error(to, format!("{e:#}"));
        }
    }

    // ---- appends ----

    fn appends(&mut self, to: To, many: bool, bodies: Vec<Bytes>) {
        self.count.frames[0] += 1;
        let frame = self.next_id;
        self.next_id += 1;
        let payer = self.conns.get(&to.0).map_or(Payer::Cell, |c| c.end.pays());
        let f = Frame1 {
            to,
            many,
            left: bodies.len(),
            acks: vec![none(0); bodies.len()],
            payer,
            sizes: vec![0; bodies.len()],
            since: crate::node::now(),
            waits: 0,
        };
        self.frames.insert(frame, f);
        let bodies = bodies.into_iter().enumerate();
        self.take_appends(to.0, Rest { frame, bodies });
    }

    /// Takes the batches of a frame of `t`'s, but for those that are more to decompress than a turn
    /// has room for: a next turn goes on with them, before anything else of `t`'s.
    pub fn take_appends(&mut self, t: usize, mut rest: Rest) {
        let frame = rest.frame;
        loop {
            let later = self.inflated > INFLATE && rest.bodies.len() > 0;
            if let Some(c) = self.conns.get_mut(&t).filter(|_| later) {
                c.rest = Some(rest);
                self.ready.push(t);
                return;
            }
            let Some((at, b)) = rest.bodies.next() else {
                return;
            };
            let decoded = decode_append(b);
            if let Ok((_, batch)) = &decoded
                && let Some(f) = self.frames.get_mut(&frame)
            {
                f.sizes[at] = batch.len() as u64;
            }
            let checked = decoded.map(|(copies, batch)| {
                if let Some(b) = cfg!(any(test, feature = "test-util"))
                    .then(|| Batch::parse(batch.clone()).ok())
                    .flatten()
                {
                    crate::panics::fault(|| format!("append {}", b.id.log.stream));
                }
                let crc = ack_crc(batch_ident(&batch));
                (copies, self.checked(t, &batch).err(), batch, crc)
            });
            match checked {
                Ok((copies, _, _, crc)) if copies as usize > self.core.cfg.nodes.len() => {
                    // (an ack has no room for why)
                    let nodes = self.core.cfg.nodes.len();
                    if self
                        .many_at
                        .is_none_or(|at| self.now - at > std::time::Duration::from_secs(60))
                    {
                        self.many_at = Some(self.now);
                        say(format_args!(
                            "an append asks for {copies} copies and the cell has {nodes} node(s): refused (said once a minute)"
                        ));
                    }
                    self.ack(frame, at, none(crc));
                }
                Ok((copies, None, batch, crc)) if self.holds(&batch) => {
                    self.waits(frame, at, &batch, copies.max(1), crc);
                }
                Ok((.., None, _, crc)) if self.shut().is_err() => {
                    // (stored nowhere: its client asks again, here or at another node)
                    self.refused[self.no_room as usize] += 1;
                    let status = AckStatus::Unknown;
                    self.ack(
                        frame,
                        at,
                        Ack {
                            status,
                            ..none(crc)
                        },
                    );
                }
                Ok((copies, None, batch, _)) => {
                    let req = Req::Append {
                        frame,
                        at,
                        copies: copies.max(1),
                        batch: batch.clone(),
                    };
                    self.put(t, Op::Append, vec![], batch, req);
                }
                Ok((copies, _, batch, crc)) if self.may_be_held(t, &batch) => {
                    // (a delete may be what it has not applied: its client asks again)
                    if !(self.caught && self.core.fresh()) {
                        let status = AckStatus::Unknown;
                        self.ack(
                            frame,
                            at,
                            Ack {
                                status,
                                ..none(crc)
                            },
                        );
                        continue;
                    }
                    let idx = self.core.applied;
                    let who = Who::Same {
                        frame,
                        at,
                        copies: copies.max(1),
                        idx,
                        crc,
                    };
                    self.same(who, &batch, batch_ident(&batch));
                }
                Ok((.., crc)) => self.ack(frame, at, none(crc)),
                Err(_) => self.ack(frame, at, none(0)),
            }
        }
    }

    /// Has what `t` writes logged: every op of a scoped token's or a key's comes by here, so that each is counted
    /// in what is in hand, and in its token's rate, in the order that `t` sent them. (A mover's and an
    /// operator's commands do not come by here: they have the cell's own token.)
    fn put(&mut self, t: usize, kind: Op, head: Vec<u8>, body: Bytes, req: Req) {
        let pays = self.pays(t);
        self.put_as(t, pays, kind, head, body, req)
    }

    /// Who pays for what `t` writes: its rate, and the key it is held to.
    fn pays(&self, t: usize) -> Pays {
        let by = match self.conns.get(&t).map(|c| &c.end) {
            Some(End::Key(k)) => Some(*k),
            _ => None,
        };
        (self.rate(t), by)
    }

    /// `put`, paid for by `pays` (a fork's, as its connection had it: the connection may be gone).
    fn put_as(&mut self, t: usize, pays: Pays, kind: Op, head: Vec<u8>, body: Bytes, req: Req) {
        self.inflight += req.len();
        // (stored nowhere: the leader would refuse it too)
        if let Some((n, why)) = self.short_of(t, kind, &head, &body) {
            // (but it may be one that is stored, whose answer was lost)
            if let Some(a) = self.retried(kind, &body) {
                return self.said_of(a(req), "");
            }
            self.say_full(n, &why);
            return self.undone(req, &why);
        }
        let ((payer, rate), by) = pays;
        let r = Rated {
            kind,
            head,
            body,
            req,
            payer,
            rate: rate.unwrap_or(0),
            by,
            since: self.now,
        };
        match rate {
            Some(_) => self.rated(r),
            // (its class had one, and what came before this may wait under it)
            None if self.turns.contains_key(&r.payer) => {
                self.unanswered(r.payer, u64::MAX);
                self.admitted(r, Some(0));
            }
            None => self.log(r),
        }
    }

    /// The answer to a write of batch `b` that is stored already.
    fn retried(
        &self,
        kind: Op,
        b: &Bytes,
    ) -> Option<impl FnOnce(Req) -> crate::core::Answer<Req> + use<>> {
        let done = self.core.table.retried(kind, b)?;
        // (past that nobody knows, and it is asked again)
        if matches!(done, Done::Taken) && Arc::strong_count(&self.looks) > LOOKS {
            return None;
        }
        // (what showed it may have come after)
        let (idx, ident) = (self.core.applied, crate::op::ident(b));
        Some(move |req| crate::core::Answer {
            req,
            idx,
            ident,
            done: Some(done),
        })
    }

    /// Why the share of its tenant has no room for a write of `t`'s, and the number that this is said by.
    fn short_of(&self, t: usize, kind: Op, head: &[u8], body: &[u8]) -> Option<(u64, String)> {
        let (count, shares) = (&self.core.count, &self.core.cfg.shares);
        // (the config's tokens have one each, `Shares::of`: a tenant may be made later than that)
        let payer = self.conns.get(&t).map(|c| c.end.pays());
        if let Some(prefix) = payer.and_then(|p| p.prefix())
            && count.whose(kind, body) == Some("")
        {
            let why = format!("tenant {prefix} has no share of the log: log_shares gives it one");
            return Some((
                crate::share::Shares::number(&format!("no share: {prefix}")),
                why,
            ));
        }
        let n = count.over(kind, head, body)?;
        Some((n, shares.refused(n)))
    }

    /// Says `why` writes are refused, at most once a minute for each `n`. (An append's answer has no room for it.)
    fn say_full(&mut self, n: u64, why: &str) {
        let minute = std::time::Duration::from_secs(60);
        let f = self.full.entry(n).or_insert((0, self.now - minute));
        f.0 += 1;
        if self.now - f.1 >= minute {
            f.1 = self.now;
            say(format_args!(
                "{why}: its writes are refused (said once a minute)"
            ));
        }
    }

    fn log(&mut self, r: Rated) {
        // (its client counts from when it asked: `Core::expire`, and by when a delete is in the log)
        let ago = self.now.saturating_duration_since(r.since).as_millis() as u64;
        let at = self.mono.saturating_sub(ago);
        // (kept whole, and tiered, are said by the node whose client wrote, by its class: the log has them
        // from there, and the append that opens the stream makes them its own)
        let class = (r.kind == Op::Append)
            .then(|| Head::of(&r.body).and_then(|h| self.cfg.stream(h.stream)))
            .flatten();
        match class {
            Some(c) => {
                (self.core).submit_opening(r.head, r.body, r.req, at, (c.1.extents, c.1.tier))
            }
            None => (self.core).submit(r.kind, r.head, r.body, r.req, at),
        }
    }

    /// The rate that `t` writes by, and who else is under it.
    fn rate(&self, t: usize) -> (Payer, Option<u64>) {
        let end = self.conns.get(&t).map(|c| &c.end);
        let payer = end.map_or(Payer::Cell, End::pays);
        let (rate, write) = match end {
            Some(End::Scoped(i)) => {
                let t = &self.cfg.tokens[*i];
                (t.append_bytes_per_s, t.write)
            }
            Some(End::Key(k)) if let Some(s) = self.opened(k) => {
                (s.class.append_bytes_per_s, s.write)
            }
            _ => (None, true),
        };
        match (payer, rate) {
            // (not with the tenant's writers, who have none and would wait behind these)
            (Payer::Tenant(id), None) if !write => (Payer::Readers(id), Some(READERS)),
            _ => (payer, rate.or((!write).then_some(READERS))),
        }
    }

    /// What rate `payer` is counted under in the cell.
    fn rate_key(&self, payer: Payer) -> String {
        match payer {
            Payer::Token(i) => rate_key(&self.cfg.tokens[i].token),
            Payer::Readers(_) => format!("readers/{}", payer.prefix().unwrap_or_default()),
            of => format!("tenant/{}", of.prefix().unwrap_or_default()),
        }
    }

    /// A write under its token's rate waits its turn, or is refused before anything is stored.
    /// The leader counts the rate for the cell, whichever node the writes come by (rule
    /// `forward`); this node does while it knows of none.
    /// So a leader lost starts another count, with one more burst.
    fn rated(&mut self, r: Rated) {
        let (key, rate) = (self.rate_key(r.payer), r.rate);
        let bytes = r.req.len() as u64;
        self.turns.entry(r.payer).or_insert(self.now);
        let leader = self.core.leader().filter(|_| !self.core.leads());
        let Some(n) = leader.filter(|n| self.links.contains_key(n)) else {
            self.unanswered(r.payer, u64::MAX);
            let wait = self.count_rate(&key, rate, bytes);
            return self.admitted(r, wait);
        };
        let tag = self.next_id;
        self.next_id += 1;
        self.asked.insert(tag, r);
        let q = Rate {
            tag,
            key,
            rate,
            bytes,
        };
        self.tell(n, &Peer::Rate(q));
    }

    /// Counts here what a leader was asked before `tag` and did not answer: it answers in turn, so its
    /// link is gone, or it leads no more.
    pub fn unanswered(&mut self, payer: Payer, tag: u64) {
        let old = self.asked.range(..tag).filter(|a| a.1.payer == payer);
        for tag in old.map(|a| *a.0).collect::<Vec<_>>() {
            if let Some(r) = self.asked.remove(&tag) {
                let key = self.rate_key(payer);
                let wait = self.count_rate(&key, r.rate, r.req.len() as u64);
                self.admitted(r, wait);
            }
        }
    }

    /// The leader that was asked leads no more: what it did not answer is counted here.
    pub fn unled(&mut self) {
        while let Some(r) = self.asked.values().next() {
            self.unanswered(r.payer, u64::MAX);
        }
    }

    /// The leader's answer to `tag`.
    pub fn answered(&mut self, tag: u64, wait: Option<u64>) {
        if let Some(r) = self.asked.remove(&tag) {
            self.unanswered(r.payer, tag);
            self.admitted(r, wait);
        }
    }

    fn admitted(&mut self, r: Rated, wait: Option<u64>) {
        let count = self.count.rated.entry(r.payer).or_default();
        let Some(ns) = wait else {
            count[1] += 1;
            return self.undone(r.req, "over the rate of its token or tenant: ask again");
        };
        count[0] += ns / 1000;
        // (not before one that came before it, which an owner's appends must follow)
        let at = self.now + std::time::Duration::from_nanos(ns);
        let turn = self.turns.entry(r.payer).or_insert(at);
        *turn = at.max(*turn);
        self.waits.insert((*turn, self.next_id), r);
        self.next_id += 1;
        self.ripe();
    }

    /// The writes whose turn came.
    fn ripe(&mut self) {
        while let Some(w) = self.waits.first_entry().filter(|w| w.key().0 <= self.now) {
            let r = w.remove();
            // (rule `every_request`: its key may have been taken back while it waited)
            match r.by.is_some_and(|k| self.opened(&k).is_none()) {
                true => self.undone(r.req, "forbidden"),
                false => self.log(r),
            }
        }
    }

    /// `ripe`, and those of a leader that does not answer.
    pub fn due(&mut self) {
        self.ripe();
        let late = std::time::Duration::from_millis(self.cfg.rpc_timeout_ms / 2);
        let late = |r: &Rated| self.now - r.since > late;
        let late: Vec<_> = (self.asked.iter().filter(|a| late(a.1)))
            .map(|a| (a.1.payer, *a.0))
            .collect();
        for (payer, tag) in late {
            self.unanswered(payer, tag + 1);
        }
    }

    /// Whether a client's write is refused for want of room, on the disks or in the log's manifest.
    pub fn shut(&self) -> Result<()> {
        ensure!(!self.no_room, "the log is full");
        ensure!(
            self.core.takes(),
            "the disks of this cell, or of this node, are nearly full"
        );
        Ok(())
    }

    /// `shut`, and counted.
    fn room_for(&mut self) -> Result<()> {
        let shut = self.shut();
        self.refused[self.no_room as usize] += shut.is_err() as u64;
        shut
    }

    /// What is refused before the log has it.
    fn checked(&mut self, t: usize, batch: &Bytes) -> Result<()> {
        let b = Batch::parse(batch.clone())?;
        ensure!(b.id.log.epoch != u64::MAX, "the last epoch is no writer's");
        ensure!(!b.names_another(), "an event names another log");
        let s = &b.id.log.stream;
        ensure!(!s.starts_with("__"), "a stream of the node's");
        let class = self.cfg.stream(s);
        ensure!(class.is_none_or(|c| !c.1.owned), "of an owned class");
        // (an event the broker took for one it had dropped would leave a hole in a chain)
        ensure!(
            class.is_none_or(|c| !c.1.extents) || b.keys().all(|k| k.is_none_or(|k| k.is_empty())),
            "a dedup id on an extents stream"
        );
        ensure!(
            batch.len() <= self.core.batch_most(),
            "larger than a segment"
        );
        ensure!(self.may(t, Need::Write(s)), "forbidden");
        // (last: nothing is decompressed for one that may not have it stored)
        self.inflated += Batch::raw_len_of(batch);
        b.readable()
    }

    /// Whether `batch`, larger than a segment takes now, may be in the log from a run with larger
    /// ones: then it is not logged, and what is there says whether it is a duplicate of it.
    fn may_be_held(&self, t: usize, batch: &Bytes) -> bool {
        let held = |h: Head| {
            let log = self.core.table.get(h.stream)?.log_of(h.writer, h.epoch)?;
            Some(log.next >= h.end() && self.may(t, Need::Write(h.stream)))
        };
        batch.len() > self.core.batch_most() && Head::of(batch).and_then(held) == Some(true)
    }

    pub fn ack(&mut self, frame: u64, at: usize, ack: Ack) {
        let Some(f) = self.frames.get_mut(&frame) else {
            return;
        };
        self.count.ok[0] += ack.is_success() as u64;
        // (an acknowledged append counts under who paid, by its token's prefixes at a scrape: never
        // the token; one refused, whatever the leader says, is not acknowledged and counts nowhere here)
        if ack.is_success() {
            let taken = self.count.traffic.entry(f.payer).or_default();
            taken[0] += 1;
            taken[1] += f.sizes[at];
        }
        let outcome = match ack.status {
            AckStatus::Ok => 0,
            AckStatus::Duplicate => 1,
            AckStatus::Rejected | AckStatus::Conflict => 2,
            AckStatus::Unknown => 3,
        };
        self.times.append[outcome].observe_since(f.since);
        f.acks[at] = ack;
        f.left -= 1;
        if f.left == 0 {
            self.answer(frame);
        }
    }

    pub fn answer(&mut self, frame: u64) {
        let Some(f) = self.frames.remove(&frame) else {
            return;
        };
        let body = match f.many {
            true => encode_acks(&f.acks),
            false => f.acks[0].encode(),
        };
        let (t, id) = f.to;
        let a = Frame::new(Kind::Ack, id, body);
        self.send(t, a.kind, id, &[a.body]);
    }

    /// The answer of append `at` of `frame`, applied at `idx`, once `copies` disks have it.
    fn stored(&mut self, frame: u64, at: usize, status: AckStatus, copies: u8, idx: u64, crc: u32) {
        let until = self.now + std::time::Duration::from_millis(self.cfg.rpc_timeout_ms);
        self.pend.push(Pend {
            idx,
            waits: None,
            frame,
            at,
            status,
            copies,
            crc,
            until,
        });
    }

    /// The same of one that waits at a gap: `Ok` once readers see it, sent again or not.
    fn waits(&mut self, frame: u64, at: usize, batch: &Bytes, copies: u8, crc: u32) {
        let Some(h) = Head::of(batch) else { return };
        self.stored(frame, at, AckStatus::Ok, copies, 0, crc);
        if let (Some(p), Some(f)) = (self.pend.last_mut(), self.frames.get_mut(&frame)) {
            let name = (h.stream.into(), h.writer.into(), h.epoch, h.first);
            p.waits = Some(Wait(name, (self.run, self.core.table.forgot)));
            f.waits += 1;
        }
    }

    /// Whether `batch` waits at a gap here, so that it need not be in the log again.
    fn holds(&self, batch: &Bytes) -> bool {
        let t = &self.core.table;
        let is = |h: Head| {
            let r = *t
                .get(h.stream)?
                .log_of(h.writer, h.epoch)?
                .held
                .get(&h.first)?;
            Some((r.end(), r.ident) == (h.end(), batch_ident(batch)))
        };
        !t.gapped.is_empty() && Head::of(batch).and_then(is) == Some(true)
    }

    /// Answers the deletes that every member applied, as far as the leader said, or that this node
    /// applied a lease and more ago: by then a member that did not has no lease it began before them,
    /// and begins none before it applies them (rules `every`, `lease_over` of `CellDeleteAck`).
    fn wait_unseen(&mut self, to: To, idx: u64, answer: Got) {
        let wait = std::time::Duration::from_millis(crate::core::SILENT);
        // (from now, not the turn's start: one that stood still before it read the commit would cut it short)
        let until = crate::node::now() + wait;
        self.deleting.push(Deleting {
            to,
            idx,
            answer,
            until,
        });
        self.answer_deletes();
    }

    pub fn answer_deletes(&mut self) {
        if self.deleting.is_empty() {
            return;
        }
        let all = self.core.done_by_all();
        for d in std::mem::take(&mut self.deleting) {
            if d.idx <= all || d.until <= self.now {
                self.told(d.to, d.answer);
            } else {
                self.deleting.push(d);
            }
        }
    }

    /// Answers the appends that readers see and enough disks have.
    // Limitation: each that waits at a gap is looked for in every turn; wake them by their log if
    // there are ever a great many
    pub fn settle(&mut self) {
        let mut known: (u64, Vec<u32>) = (0, vec![]);
        for mut p in std::mem::take(&mut self.pend) {
            if let Some(Wait((stream, writer, epoch, first), forgot)) = &p.waits {
                // (None: it is forgotten, or its log is gone)
                let log = self.core.table.get(stream);
                let log = log.and_then(|s| s.log_of(writer, *epoch));
                let shown = log.and_then(|l| l.shows(*first));
                let f = self.frames.get_mut(&p.frame);
                let stays = f
                    .as_ref()
                    .is_some_and(|f| f.waits < f.left || f.left == f.acks.len());
                if shown == Some(false) && p.until > self.now && stays {
                    self.pend.push(p);
                    continue;
                }
                let same = *forgot == (self.run, self.core.table.forgot);
                p.waits = None;
                if let Some(f) = f {
                    f.waits -= 1;
                }
                if shown != Some(true) || !same {
                    // (sent again, it is told what became of it)
                    let ack = Ack {
                        status: AckStatus::Unknown,
                        copies: 0,
                        nodes: vec![],
                        crc: p.crc,
                    };
                    self.ack(p.frame, p.at, ack);
                    continue;
                }
                // (the disks that have the entry that showed it too)
                p.idx = self.core.applied;
            }
            if known.0 != p.idx {
                known = (p.idx, self.core.copies(p.idx));
            }
            let n = known.1.len() as u8;
            if n < p.copies && p.until > self.now {
                self.pend.push(p);
                continue;
            }
            let status = match n < p.copies {
                true => AckStatus::Unknown,
                false => p.status,
            };
            let ack = Ack {
                status,
                copies: n,
                nodes: known.1.clone(),
                crc: p.crc,
            };
            self.ack(p.frame, p.at, ack);
        }
    }

    // ---- writes, applied ----

    pub fn done(&mut self, a: crate::core::Answer<Req>) {
        if let Some(Done::Refused(Refusal::Share(n))) = a.done {
            let retried = match &a.req {
                Req::Append { batch, .. } => self.retried(Op::Append, batch),
                Req::Own(.., batch) => self.retried(Op::Own, batch),
                _ => None,
            };
            if let Some(again) = retried {
                return self.said_of(again(a.req), "");
            }
            let why = self.core.cfg.shares.refused(n);
            self.say_full(n, &why);
            return self.undone(a.req, &why);
        }
        if let (Some(Done::Refused(Refusal::Logs)), Req::Append { batch, .. }) = (&a.done, &a.req) {
            let of = Head::of(batch).map_or("", |h| h.stream);
            let cap = self.core.table.most_logs();
            let held = self.core.table.get(of).map_or(0, |s| s.logs.len());
            let why = format!(
                "append refused: stream {of:?} would open a writer log past max_writer_logs_per_stream \
                 ({cap}); it holds {held}"
            );
            // (no share's number)
            self.say_full(u64::MAX - 1, &why);
        }
        if let (Some(Done::Refused(Refusal::Whole)), Req::Append { batch, .. }) = (&a.done, &a.req)
        {
            let of = Head::of(batch).map_or("", |h| h.stream);
            // (no share's number)
            self.say_full(
                u64::MAX - 1,
                &format!("append refused: stream {of:?} {WHOLE}"),
            );
        }
        self.said_of(a, "no majority answered in time: it may be done or not");
    }

    /// `unknown` is why it is not known to be done, if it is not.
    fn said_of(&mut self, a: crate::core::Answer<Req>, unknown: &str) {
        self.inflight -= a.req.len();
        let committed = |d: &Option<Done>| match d {
            None => Err(unknown.to_string()),
            Some(Done::Refused(Refusal::Fenced(e))) => Err(Refused::Fenced(*e).to_string()),
            Some(Done::Refused(Refusal::Moving)) => Err(MOVING.into()),
            Some(Done::Refused(Refusal::Edition(no))) => Err(no.why.into()),
            Some(Done::Refused(Refusal::Groups { held, max })) => Err(format!(
                "the tenant holds {held} of {max} reader groups: commit under one of them"
            )),
            Some(Done::Refused(Refusal::Positions)) => Err(format!(
                "the positions of these streams' reader groups take the {} MiB that they may, or twice that with the logs \
                 that groups add: use a group that is there, for the logs it has",
                MOST_HELD >> 20
            )),
            Some(Done::Refused(r)) => Err(format!("refused: {r:?}")),
            Some(Done::Ruled(Err(e))) => Err(format!("the delete is not recorded: {e}")),
            Some(Done::Deleted(epoch)) => Ok(ControlResp::Deleted { epoch: *epoch }),
            Some(_) => Ok(ControlResp::Committed),
        };
        match a.req {
            Req::Append {
                frame,
                at,
                copies,
                batch,
            } => {
                let crc = ack_crc(a.ident);
                let mut plain = |status| {
                    let ack = Ack {
                        status,
                        copies: 0,
                        nodes: vec![],
                        crc: ack_crc(batch_ident(&batch)),
                    };
                    self.ack(frame, at, ack);
                };
                match a.done {
                    None | Some(Done::Refused(Refusal::Far | Refusal::Moving)) => {
                        plain(AckStatus::Unknown)
                    }
                    Some(Done::Refused(Refusal::Edition(no))) if no.again => {
                        plain(AckStatus::Unknown)
                    }
                    Some(Done::Stored(_)) => {
                        self.stored(frame, at, AckStatus::Ok, copies, a.idx, crc);
                    }
                    Some(Done::Waits) => self.waits(frame, at, &batch, copies, crc),
                    Some(Done::Duplicate) => {
                        self.stored(frame, at, AckStatus::Duplicate, copies, a.idx, crc);
                    }
                    Some(Done::Taken) => {
                        let who = Who::Same {
                            frame,
                            at,
                            copies,
                            // (what showed it may have come after)
                            idx: self.core.applied,
                            crc,
                        };
                        self.same(who, &batch, a.ident);
                    }
                    Some(d) => {
                        plain(AckStatus::Rejected);
                        // (each SDK's producer says so to its caller, and goes on in a new epoch)
                        let lost = matches!(d, Done::Refused(Refusal::Lost(_)));
                        self.count.lost += lost as u64;
                    }
                }
            }
            Req::Delete(to, _) | Req::Commit(to, _) => match committed(&a.done) {
                // (rule `every` of `CellDeleteAck`: a reader takes what any node it asks has. One that
                // deleted nothing waits too: it may be sent again, of a delete some node does not show yet)
                Ok(r @ ControlResp::Deleted { .. }) => self.wait_unseen(to, a.idx, json(&r)),
                Ok(r) => self.told(to, json(&r)),
                Err(e) => self.error(to, e),
            },
            Req::Claim(to, epoch, _) => {
                let got = match a.done {
                    Some(Done::Claimed { len, ckpt }) => {
                        owner(&OwnerResp::Claimed { epoch, len, ckpt }, &[])
                    }
                    Some(Done::Refused(r)) => ruled(r),
                    _ => refused(OwnerCode::Unknown, 0, unknown),
                };
                self.told(to, got);
            }
            Req::Own(to, ..) => {
                let got = match a.done {
                    Some(Done::Stored(seq)) => owner(&OwnerResp::Stored { seq }, &[]),
                    Some(Done::Refused(r)) => ruled(r),
                    _ => refused(OwnerCode::Unknown, 0, unknown),
                };
                self.told(to, got);
            }
            Req::Move(to, _) => match a.done {
                Some(Done::Moved(mark)) => self.told(to, Said::Step(mark.map(|m| *m)).frame()),
                _ => self.error(to, unknown),
            },
            Req::Suspend(to) => match a.done {
                Some(Done::Ruled(r)) => {
                    let refused = r.err();
                    self.told(to, json(&ControlResp::Suspended { refused }))
                }
                _ => self.error(to, unknown),
            },
            Req::Command(to) => match a.done {
                Some(Done::Ruled(r)) => {
                    self.told(to, json(&ControlResp::Tenant { refused: r.err() }))
                }
                _ => self.error(to, unknown),
            },
            Req::Fork(id, _) => self.fork_done(id, a.done, unknown),
        }
    }

    /// `r` was not applied in time.
    pub fn expired(&mut self, req: Req) {
        self.undone(req, "no majority answered in time: it may be done or not");
    }

    fn undone(&mut self, req: Req, why: &str) {
        let none = crate::core::Answer {
            req,
            idx: 0,
            ident: 0,
            done: None,
        };
        self.said_of(none, why);
    }

    fn same(&mut self, mut who: Who, batch: &Bytes, ident: u64) {
        let Some(h) = Head::of(batch) else { return };
        let (at, writer, epoch) = ((h.first, h.end()), h.writer, h.epoch);
        let of = |l: &Log| match *l.writer == *writer && l.epoch == epoch {
            true => at,
            false => (0, 0),
        };
        let Some(v) = View::of(&self.core.table, h.stream, of) else {
            return self.got(who, self.by(), Ok(Got::Same(None)));
        };
        // (a batch that waits at a gap is in no view of readers')
        let l = self.core.table.get(h.stream);
        let l = l.and_then(|s| s.log_of(writer, epoch));
        let held: Vec<Rec> = l.map_or(vec![], |l| l.held.values().copied().collect());
        match (read::same(&held, at, ident), who) {
            // (rule `again_too`)
            (
                Some(true),
                Who::Same {
                    frame,
                    at,
                    copies,
                    crc,
                    ..
                },
            ) => {
                return self.waits(frame, at, batch, copies, crc);
            }
            (Some(same), who) => return self.got(who, self.by(), Ok(Got::Same(Some(same)))),
            // (what had its place was forgotten since: it is to be sent again)
            (None, who) if l.is_some_and(|l| at.0 >= l.next) => {
                return self.got(who, self.by(), Err(anyhow::anyhow!("forgotten")));
            }
            (None, w) => who = w,
        }
        let looks = self.looks.clone();
        self.job(
            who,
            0,
            Box::new(move |segs, _| {
                let _one = &looks;
                let (recs, _) = v.clone().records(segs)?;
                Ok(Got::Same(read::same(&recs, at, ident)))
            }),
        );
    }

    /// An answer of the log's, or of the node itself: it shows nothing that may be deleted since.
    fn told(&mut self, (t, id): To, g: Got) {
        if let Got::Frame(kind, parts) = g {
            self.count.asked[(kind == Kind::Error) as usize] += 1;
            self.send(t, kind, id, &parts);
        }
    }

    /// One that the loop encodes: its bytes are counted once more as it is sent.
    fn encoded(&mut self, r: &ControlResp) -> Got {
        let g = json(r);
        self.made += (JSON - 1) * g.len();
        g
    }

    /// An answer from what this node has now, or that `got` found to be as good.
    pub fn reply(&mut self, to: To, g: Got) {
        if let Got::Frame(kind, parts) = g {
            self.count.asked[(kind == Kind::Error) as usize] += 1;
            self.show_to(to, kind, &parts);
        }
    }

    pub fn got(&mut self, who: Who, by: By, got: Result<Got>) {
        let late = !self.shows(by);
        match (who, got) {
            // (rule `once_more`: its key may have been taken back while a thread read)
            (Who::Client(to, _), Ok(_)) if !self.still(to.0) => self.error(to, "forbidden"),
            // (rule `hides_later`: and so may what it read)
            (Who::Client(to, of), Ok(g)) if let Some(why) = self.hides(&of) => match g {
                Got::Frame(Kind::Owner, _) if why == MOVING => {
                    self.reply(to, refused(OwnerCode::Unknown, 0, MOVING))
                }
                _ => self.error(to, why),
            },
            // (rule `its_own`. A feed reads it again: it goes on only while this node is fresh)
            (Who::Client(to, _), Ok(_)) if late => match self.core.fresh() {
                true => self.error(to, "something was deleted while this was read: ask again"),
                false => self.error(to, CUT),
            },
            (Who::Feed(f), Ok(_)) if late => {
                if let Some((_, reading)) = self.feeds.get_mut(&f).and_then(|f| f.behind.as_mut()) {
                    *reading = false;
                }
            }
            (Who::Client(to, _), Ok(Got::Again(c))) => {
                self.park(Some(self.core.last()), Ask::Control(c), to);
            }
            (Who::Client(to, _), Ok(g)) => self.reply(to, g),
            (Who::Client(to, _), Err(e)) => self.error(to, format!("{e:#}")),
            (
                Who::Same {
                    frame,
                    at,
                    copies,
                    idx,
                    crc,
                },
                got,
            ) => {
                let status = match got {
                    Ok(Got::Same(Some(true))) => {
                        return self.stored(frame, at, AckStatus::Duplicate, copies, idx, crc);
                    }
                    Ok(Got::Same(Some(false))) => AckStatus::Conflict,
                    Ok(_) => AckStatus::Rejected,
                    Err(_) => AckStatus::Unknown,
                };
                let ack = Ack {
                    status,
                    copies: 0,
                    nodes: vec![],
                    crc,
                };
                self.ack(frame, at, ack);
            }
            (Who::Feed(f), got) => self.fed(f, got),
            (Who::Fork(id, _), got) => self.fork_read(id, late, got),
        }
    }

    // ---- requests ----

    /// Whether what waited can be answered now: its client reads, and this turn made no more than it
    /// may.
    fn has_room(&self, p: &Parked) -> bool {
        self.made <= CONN_OUT && !self.conns.get(&p.to.0).is_some_and(Conn::full)
    }

    fn unpark(&mut self, p: &Parked) {
        self.let_go(p.to.0, p.held);
        if let Some(c) = self.conns.get_mut(&p.to.0) {
            c.early -= matches!(p.ask, Ask::Early(_)) as usize;
        }
    }

    /// Runs what waited for entries this node has applied now, and refuses what waited too long.
    pub fn wake_parked(&mut self) -> Result<()> {
        if self.parked.is_empty() {
            return Ok(());
        }
        // (what a new leader cut off the log's end was never committed: nobody waits for it)
        let last = self.core.last();
        for p in self.parked.values_mut().filter(|p| p.own) {
            p.at = p.at.map(|at| at.min(last));
        }
        let due = |c: &Core<Req>, p: &Parked| p.at.is_some_and(|at| c.may_end(at));
        // (it passed a barrier then, and one is enough for all that came before)
        let fresh = self.core.fresh();
        self.caught |= fresh;
        if fresh {
            // (each may park: before the look at who waits)
            let is = |p: &Parked| matches!(p.ask, Ask::Early(_));
            let early: Vec<u64> = (self.parked.iter())
                .filter_map(|(&id, p)| is(p).then_some(id))
                .collect();
            for id in early {
                if !self.has_room(&self.parked[&id]) {
                    continue;
                }
                let p = self.parked.remove(&id).context("just seen")?;
                self.unpark(&p);
                if let Ask::Early(f) = p.ask {
                    self.size = f.body.len();
                    self.serve(p.to, f);
                    self.size = 0;
                }
            }
        }
        let late = |p: &Parked| p.until <= self.now && !matches!(p.ask, Ask::Start);
        let ready = |p: &Parked| match p.ask {
            Ask::Nodes(_) => self.knows_cell(),
            _ => fresh && due(&self.core, p),
        };
        let ids: Vec<u64> = (self.parked.iter())
            .filter(|(_, p)| ready(p) || late(p))
            .map(|x| *x.0)
            .collect();
        for id in ids {
            let p = self.parked.get(&id).context("just seen")?;
            let ok = fresh && p.at.is_some_and(|at| self.core.may_end(at));
            // (its answer is made once the client has read some of those before, however late)
            let made =
                ok || fresh && matches!(p.ask, Ask::Control(Control::Fetch { .. }) | Ask::Early(_));
            if made && !self.has_room(p) {
                continue;
            }
            // (a fork of a stream that one runs into waits for it: the old engine's lock of `to`)
            if let Ask::Owner(OwnerReq::Fork { to, .. }) = &p.ask
                && ok
                && self.forks.busy(to)
            {
                // (and once its time is up it is told so, as what waited too long for its barrier)
                if p.until > self.now {
                    continue;
                }
                let p = self.parked.remove(&id).context("just seen")?;
                self.unpark(&p);
                self.told(p.to, refused(OwnerCode::Unknown, 0, CUT));
                continue;
            }
            let p = self.parked.remove(&id).context("just seen")?;
            self.unpark(&p);
            let late = CUT;
            self.size = p.held.saturating_sub(HELD);
            // (its key may have been taken back by what it waited for)
            let may = match &p.ask {
                Ask::Control(c) | Ask::Nodes(c) => self.may(p.to.0, need(c)),
                Ask::Owner(r) => self.may(p.to.0, Need::Write(r.stream())),
                _ => true,
            };
            if !may {
                self.error(p.to, "forbidden");
                self.size = 0;
                continue;
            }
            match p.ask {
                Ask::Start => {}
                // (answered, or refused in the words a client reads)
                Ask::Nodes(c) => {
                    if let Err(e) = self.control(p.to, c, true) {
                        self.error(p.to, format!("{e:#}"));
                    }
                }
                // (what it has it gives, if it may show it: not so in the middle of a copy's log)
                Ask::Control(c) if ok || fresh && matches!(c, Control::Fetch { .. }) => {
                    if let Err(e) = self.control(p.to, c, true) {
                        self.error(p.to, format!("{e:#}"));
                    }
                }
                Ask::Owner(OwnerReq::Fork {
                    from,
                    at,
                    to: into,
                    epoch,
                }) if ok => self.fork(p.to, (from, at, into, epoch)),
                Ask::Owner(r) if ok => self.owner_read(p.to, r),
                Ask::Mover(r) if ok => self.mover_read(p.to, r),
                Ask::Key(k) => self.keyed(p.to, k, ok),
                Ask::Owner(_) => self.told(p.to, refused(OwnerCode::Unknown, 0, late)),
                Ask::Control(_) | Ask::Early(_) | Ask::Mover(_) => self.error(p.to, late),
                Ask::Repair => {
                    let errors = match ok {
                        true => vec![],
                        false => vec![late.into()],
                    };
                    let r = ControlResp::Repair { fetched: 0, errors };
                    self.told(p.to, json(&r));
                }
            }
        }
        self.size = 0;
        Ok(())
    }

    pub fn scrubbed(&mut self, to: To, got: Result<Found>) {
        let f = match got {
            Ok(f) => f,
            Err(e) => return self.error(to, format!("{e:#}")),
        };
        let mut errors = f.errors;
        if f.restored < f.damaged {
            let away = self.peers.keys().filter(|n| !self.links.contains_key(n));
            errors.extend(away.map(|n| format!("node {n} was not asked: it is not connected")));
        }
        let (checked, damaged, restored) = (f.checked, f.damaged, f.restored);
        let r = ControlResp::Scrub {
            checked,
            damaged,
            restored,
            errors,
        };
        self.told(to, json(&r));
    }

    /// Whether this node can say which nodes there are: it is of a formed cell and heard a
    /// peer since it started, or leads (one that leads knows of no other: its cell was made
    /// again from its disk).
    fn knows_cell(&self) -> bool {
        self.core.formed() && (self.looked || self.core.leads())
    }

    /// The nodes of this one's config, itself first.
    fn members(&self) -> Vec<Member> {
        let peers = self.cfg.peers.iter().map(|p| Member {
            group: None,
            id: p.id,
            domain: p.domain.clone(),
            addr: p.addr.clone(),
        });
        let own = Member {
            group: None,
            id: self.cfg.id,
            domain: self.cfg.domain.clone(),
            addr: String::new(),
        };
        [own].into_iter().chain(peers).collect()
    }

    /// `waited`: this node applied all its log had when it was asked, so what it does not have
    /// is not there (rule `whole_tail`).
    pub fn control(&mut self, to: To, c: Control, waited: bool) -> Result<()> {
        let t = &self.core.table;
        let known = |s: &Stream| !s.logs.is_empty() || s.own.is_some();
        let reads = |s: &str| t.marks.reads(s);
        // (as it is begun, and again once it waited; a commit's answer is its entry's; and what the
        // edition hides has a name still, for the operator to delete)
        let asked: Vec<String> = match (need(&c), &c) {
            (_, Control::Commit { .. }) => vec![],
            (Need::Read(s), _) => vec![s.into()],
            (_, Control::FetchLog { log, .. } | Control::ReadEvent { log, .. }) => {
                vec![log.stream.clone()]
            }
            (_, Control::Fetch { ids }) => ids.iter().map(|id| id.log.stream.clone()).collect(),
            _ => vec![],
        };
        let moved = matches!(need(&c), Need::List(s) if !reads(s)).then_some(MOVING);
        if let Some(why) = moved.or_else(|| self.hides(&asked)) {
            anyhow::bail!(why);
        }
        match c {
            Control::Status => {
                let peers = self.core.peers.values();
                let cell = self.core.formed() || peers.clone().any(|p| !p.formed.is_empty());
                ensure!(cell, "this node waits for its peers, to form their cell");
                let s = self.status();
                let g = self.encoded(&ControlResp::Status(s));
                self.told(to, g);
                return Ok(());
            }
            Control::Repair => {
                self.park(None, Ask::Repair, to);
                return Ok(());
            }
            Control::Scrub => return self.scrub(to),
            Control::Tenant { command } if crate::edition::is_set() => {
                ensure!(command.from_clients(), "not a command about a tenant");
                let now = self.times().1;
                let command = t.edition.takes(command, &self.cfg, now);
                let b = match command.and_then(|c| self.local.logs(&c, now)) {
                    Ok(b) => b,
                    Err(e) => {
                        let refused = Some(format!("{e:#}"));
                        self.reply(to, json(&ControlResp::Tenant { refused }));
                        return Ok(());
                    }
                };
                ensure!(b.len() <= self.core.most(), "a command too large");
                let req = Req::Command(to);
                (self.core).submit(Op::Command, vec![], b.into(), req, self.mono);
                return Ok(());
            }
            // (no courtesy to take it by: the state rules on the whole of it as it is applied)
            Control::Suspend {
                prefixes,
                level,
                token,
                take,
            } => {
                let command = Command::Suspend {
                    prefixes,
                    level,
                    token,
                    take,
                };
                let b = serde_json::to_vec(&command).context("a command")?;
                ensure!(b.len() <= self.core.most(), "a command too large");
                let req = Req::Suspend(to);
                (self.core).submit(Op::Command, vec![], b.into(), req, self.mono);
                return Ok(());
            }
            Control::Delete { stream } => return self.delete(to, stream, u64::MAX),
            Control::DeleteOwned { stream, epoch } => return self.delete(to, stream, epoch),
            Control::Commit {
                group,
                stream,
                mut cursor,
                generation,
                // ponytail: not kept yet, as before the pin, so a group's next reader is told of
                // none
                missed: _,
            } => {
                names("group", &group)?;
                names("stream", &stream)?;
                few(&cursor)?;
                let end = self.conns.get(&to.0).map(|c| &c.end);
                if let Some(End::Scoped(_) | End::Key(_)) = end {
                    // (a reader goes on naming a log that went, which has nothing more to read)
                    let of = t.get(&stream);
                    let went = |w: &str, e| {
                        of.is_some_and(|s| {
                            s.log_of(w, e).is_none()
                                && (s.forgot || s.logs.newest(w).is_some_and(|n| n > e))
                        })
                    };
                    cursor.retain(|(w, e, _)| !went(w, *e));
                    let logs = of.into_iter().flat_map(|s| &s.logs);
                    let has: HashSet<_> = logs.map(|l| (l.writer.to_string(), l.epoch)).collect();
                    names_its_writers(&stream, &cursor, &has)?;
                }
                self.room_for()?;
                // (of a log named twice the first counts, `join_positions`: once is enough in the
                // log, which the names of one position can otherwise fill. A second that says `FOLDED`
                // is lost: more is read again, and nothing skipped)
                let mut seen = HashSet::new();
                cursor.retain(|(w, e, _)| seen.insert((w.clone(), *e)));
                let b = serde_json::to_vec(&(group, stream, generation, cursor))?;
                ensure!(b.len() <= self.core.most(), "a position too large");
                let req = Req::Commit(to, logged(&[], &b));
                self.put(to.0, Op::Commit, vec![], b.into(), req);
                return Ok(());
            }
            Control::ReadCursor {
                ref stream,
                ref cursor,
                max_bytes,
                times,
            } => {
                few(cursor)?;
                let from = cursor_from_wire(cursor.clone(), stream);
                let most = (max_bytes as usize).min(MAX_FRAME_BYTES - (1 << 20));
                // (a cursor far behind would have every record past it held, for one page)
                let range = |l: &Log| {
                    let at = position(&from, &log_id(stream, &l.writer, l.epoch));
                    (at.unwrap_or(0).min(l.next), l.next)
                };
                let v = View::paged(t, stream, range, most);
                let held = v.as_ref().map_or(0, View::held);
                let more = |v: &View| v.logs.iter().any(|w| w.from < w.to);
                // (of a tiered stream, what is below the disk's is the archive's: `CellTier`)
                let at = |w: &str, e: u64| position(&from, &log_id(stream, w, e));
                let archived = (self.packs.as_ref()).and_then(|p| Cold::of(t, stream, at, p));
                let v = v.filter(more);
                if v.is_some() || archived.is_some() {
                    let cold = v.as_ref().is_none_or(View::on_disk) || archived.is_some();
                    let again = c.clone();
                    let run: Run = Box::new(move |segs, store| {
                        // (none of the disk's: a tiered stream whose logs all went, its index left)
                        let hot = |v: &View| {
                            let (recs, _) = v.clone().records(segs)?;
                            batches(place(v, segs, store), &recs, most)
                        };
                        let got = v.as_ref().map(hot).transpose()?.unwrap_or_default();
                        let had = archived.as_ref().map(|a| a.read(&got, most)).transpose()?;
                        let got = had.flatten().unwrap_or(got);
                        if got.is_empty() && !waited {
                            // (retention took it all: that is the end, and it is waited for)
                            return Ok(Got::Again(again.clone()));
                        }
                        let body = framed(&got);
                        let ms: Vec<u64> = got.iter().map(|b| b.1).collect();
                        Ok(match times {
                            true => Got::Frame(
                                Kind::TimedBatches,
                                vec![encode_timed_batches(&ms, &body)],
                            ),
                            false => Got::Frame(Kind::Batches, vec![body.into()]),
                        })
                    });
                    // (of the segment in memory: its entries are in the page cache, as good as)
                    if !cold && let Ok(g) = run(&self.core.segs, &self.core.wal.store) {
                        self.made += held;
                        self.got(Who::Client(to, asked), self.by(), Ok(g));
                        return Ok(());
                    }
                    self.job(Who::Client(to, asked), held, run);
                    return Ok(());
                }
                // (none to read, and it was looked for all the same)
                self.made += held;
            }
            // (what this node holds. It may hold one that it does not know to be committed yet, so
            // it waits before it says one is not here; and with no majority by then, says what is)
            Control::Fetch { ids } => {
                let mut of = BTreeMap::<LogId, Vec<u64>>::new();
                for id in &ids {
                    of.entry(id.log.clone()).or_default().push(id.first_seq);
                }
                // (each log's view names all the logs of its stream)
                let (mut views, mut held) = (vec![], 0);
                for (log, mut seqs) in of {
                    seqs.sort_unstable();
                    let (from, end) = (seqs[0], seqs[seqs.len() - 1].saturating_add(1));
                    let Some((v, waits)) = self.batches_of(&log, from, end) else {
                        continue;
                    };
                    held += v.held();
                    views.push((v, waits, seqs));
                    if held > CONN_OUT {
                        self.made += held;
                        anyhow::bail!("batches of too many logs in one request");
                    }
                }
                let run = move |segs: &_, store: &_| {
                    let (mut got, mut found, mut room) = (vec![], 0, FETCH_MOST);
                    for (v, held, seqs) in &views {
                        let mut r = v.clone().records(segs)?.0;
                        r.extend(held);
                        r.retain(|r| seqs.binary_search(&r.first).is_ok());
                        found += r.len();
                        // (what does not fit is asked for again: only the first may be over)
                        if !got.is_empty() && r.first().is_some_and(|r| r.len as usize > room) {
                            room = 0;
                            break;
                        }
                        let more = batches(place(v, segs, store), &r, room)?;
                        room = room.saturating_sub(more.iter().map(|b| b.0.len()).sum());
                        got.extend(more);
                    }
                    if !waited && found < ids.len() && room > 0 {
                        return Ok(Got::Again(Control::Fetch { ids: ids.clone() }));
                    }
                    let got = framed(&got);
                    Ok(Got::Frame(Kind::Batches, vec![got.into()]))
                };
                self.job(Who::Client(to, asked), held, Box::new(run));
                return Ok(());
            }
            // (of the config, so at once: one that is left alone answers it too)
            Control::Nodes { .. } => {
                // (an SDK asks as soon as the cell listens, and not again once refused)
                if !waited && !self.knows_cell() {
                    self.park(None, Ask::Nodes(c), to);
                    return Ok(());
                }
                ensure!(
                    self.knows_cell(),
                    "this node heard none of its cell since it started, and may lack what the \
                     others acknowledged: it waits for them"
                );
                let lead = self.core.leader();
                let mut nodes = self.members();
                // (a client tries them in turn: those that this node hears nothing of last)
                let away = |id| id != self.cfg.id && !self.hears(id);
                nodes.sort_by_key(|m| (away(m.id), Some(m.id) != lead, m.id));
                // (every one of them, silent or not: an SDK counts them to know how many must
                // have answered a read)
                let r = ControlResp::Nodes {
                    nodes,
                    dedup: (self.core.cfg.dedup).map(|w| (w.ms, w.each as u64)),
                    earlier: 0,
                    follows: Some(self.follows()),
                };
                self.told(to, json(&r));
                return Ok(());
            }
            // (the operator's `suspend` asks each node which there are, to hold what it was given against that)
            Control::Placement { .. } => {
                let nodes = self.members();
                let rules = serde_json::json!({"scheme": 0, "target_copies": nodes.len()});
                let rules = serde_json::from_value(rules).context("the rules")?;
                let r = ControlResp::Placement {
                    version: 0,
                    nodes,
                    rules,
                    settled: true,
                    waits: vec![],
                    logged: None,
                    before: None,
                };
                self.told(to, json(&r));
                return Ok(());
            }
            _ => {}
        }
        if !waited {
            // (a list is of the whole cell, and no reader asks a second node for it: this node's own
            // log may end before what was acknowledged, rule `barrier_quorum`. Nor does a node that
            // never heard of what it is asked for know that nobody did: a tenant may have been
            // moved here since, `asks_if_none` of `CellMove`)
            let here = |s: &str| t.get(s).is_some_and(|s| known(s) || s.floor > 0);
            let sure = match (&c, need(&c)) {
                (Control::Streams { local, .. }, _) => *local,
                // (one node answers these, for a client that has no other: always asked)
                (Control::Position { .. } | Control::Floor { .. }, _) => false,
                (Control::FetchLog { log, .. } | Control::ReadEvent { log, .. }, _) => {
                    here(&log.stream)
                }
                (Control::Tenants | Control::Scope { .. } | Control::ScopeOf { .. }, _) => false,
                (_, Need::Read(s)) => here(s),
                _ => true,
            };
            let at = sure.then(|| self.core.last());
            self.park(at, Ask::Control(c), to);
            return Ok(()); // (`wake_parked` is the end of this turn)
        }
        let r = match c {
            Control::ReadCursor { .. } => {
                self.reply(to, Got::Frame(Kind::Batches, vec![]));
                return Ok(());
            }
            Control::FetchLog {
                log,
                from_seq,
                max_bytes,
                times,
                end,
            } => {
                let v = self.batches_of(&log, from_seq, end.unwrap_or(u64::MAX));
                let held = v.as_ref().map_or(0, |v| v.0.held());
                let run = move |segs: &_, store: &_| {
                    let got = match &v {
                        Some((v, _)) => {
                            let recs = v.clone().records(segs)?.0;
                            let most = FETCH_MOST.min(max_bytes as usize);
                            batches(place(v, segs, store), &recs, most)?
                        }
                        None => vec![],
                    };
                    let ms: Vec<u64> = got.iter().map(|b| b.1).collect();
                    Ok(match times {
                        true => {
                            let body = encode_timed_batches(&ms, &framed(&got));
                            Got::Frame(Kind::TimedBatches, vec![body])
                        }
                        false => Got::Frame(Kind::Batches, vec![framed(&got).into()]),
                    })
                };
                self.job(Who::Client(to, asked), held, Box::new(run));
                return Ok(());
            }
            // (nothing of an extents stream is trimmed: no event is gone, one is missing or not yet here)
            Control::ReadEvent { log, seq } => {
                let v = self.batches_of(&log, 0, u64::MAX);
                let held = v.as_ref().map_or(0, |v| v.0.held());
                let run = move |segs: &_, store: &_| {
                    let got = match &v {
                        Some((v, _)) => {
                            let recs = v.clone().records(segs)?.0;
                            read::event(place(v, segs, store), &recs, seq)?
                        }
                        None => None,
                    };
                    Ok(match got {
                        Some(e) => Got::Frame(Kind::Batches, vec![e.into()]),
                        None => json(&ControlResp::Event { gone: false }),
                    })
                };
                self.job(Who::Client(to, asked), held, Box::new(run));
                return Ok(());
            }
            Control::Read {
                stream,
                from_time_us,
                limit,
            } => {
                let of = |l: &Log| Frontier {
                    log: log_id(&stream, &l.writer, l.epoch),
                    contiguous: l.next,
                    high: l.high(),
                };
                let coverage: Vec<_> = (t.get(&stream).iter())
                    .flat_map(|s| s.logs.iter().map(of))
                    .collect();
                let v = View::of(t, &stream, all);
                let held = v.as_ref().map_or(0, View::held);
                let run = move |segs: &_, store: &_| {
                    crate::panics::fault(|| format!("read {stream}"));
                    let recs = match &v {
                        Some(v) => v.clone().records(segs)?.0,
                        None => vec![],
                    };
                    let at = Place {
                        stream: &stream,
                        segs,
                        store,
                    };
                    Ok(json(&ControlResp::Read {
                        events: read::by_time(at, &recs, from_time_us, limit as usize)?,
                        coverage: coverage.clone(),
                    }))
                };
                self.job(Who::Client(to, asked), held, Box::new(run));
                return Ok(());
            }
            Control::Latest { stream } => {
                let floor = t.get(&stream).map_or(0, |s| s.floor);
                let v = View::of(t, &stream, all);
                let held = v.as_ref().map_or(0, View::held);
                let run = move |segs: &_, store: &_| {
                    let recs = match &v {
                        Some(v) => v.clone().records(segs)?.0,
                        None => vec![],
                    };
                    let at = Place {
                        stream: &stream,
                        segs,
                        store,
                    };
                    let (entries, order) = read::latest(at, &recs, MAX_FRAME_BYTES - (1 << 20))?;
                    Ok(json(&ControlResp::Latest {
                        entries,
                        order,
                        floor,
                    }))
                };
                self.job(Who::Client(to, asked), held, Box::new(run));
                return Ok(());
            }
            Control::Ends { stream } => {
                let mut newest = BTreeMap::new();
                for l in t.get(&stream).iter().flat_map(|s| &s.logs) {
                    let e = newest.entry(l.writer.to_string()).or_insert(l.epoch);
                    *e = l.epoch.max(*e);
                }
                let newest: Vec<_> = newest.into_iter().collect();
                let v = View::of(t, &stream, all);
                let held = v.as_ref().map_or(0, View::held);
                let run = move |segs: &_, _: &_| {
                    let ends = match &v {
                        Some(v) => {
                            let (recs, logs) = v.clone().records(segs)?;
                            read::trimmed(&recs, &logs)
                        }
                        None => vec![],
                    };
                    let newest = newest.clone();
                    Ok(json(&ControlResp::Ends { ends, newest }))
                };
                self.job(Who::Client(to, asked), held, Box::new(run));
                return Ok(());
            }
            Control::CursorAt {
                stream, time_ms, ..
            } => {
                let whole = |cursor| ControlResp::Cursor {
                    missed: vec![],
                    taken: vec![],
                    cursor: Some(cursor),
                    order: vec![],
                    generation: 0,
                    gaps: vec![],
                };
                match View::of(t, &stream, all) {
                    None => whole(vec![]),
                    Some(v) if time_ms == u64::MAX => whole(
                        (v.logs.iter())
                            .map(|l| (l.writer.to_string(), l.epoch, l.to))
                            .collect(),
                    ),
                    Some(v) => {
                        let held = v.held();
                        let run = move |segs: &_, _: &_| {
                            let (recs, logs) = v.clone().records(segs)?;
                            Ok(json(&whole(read::at_time(&recs, &logs, time_ms))))
                        };
                        self.job(Who::Client(to, asked), held, Box::new(run));
                        return Ok(());
                    }
                }
            }
            Control::Stored { prefix } => {
                // ponytail: looks at every record of every such stream; bytes kept in the rows
                // if the usage meter asks often of many
                let all = |t: &crate::table::Table, s: &Stream| {
                    let held = s.logs.iter().flat_map(|l| l.held.values());
                    let held = held.fold((0, 0), |n, r| (n.0 + 1, n.1 + r.len as u64));
                    // (what is in memory is counted here, and let go of: a view of each stream waits,
                    // that names its logs alone)
                    let mut v = View::of(t, &s.name, |l| (l.start, l.next))?;
                    let (n, bytes) = v.tally();
                    Some((v.on_disk().then_some(v), (held.0 + n, held.1 + bytes)))
                };
                let size = self.size + HELD;
                self.waits_for(to.0, size);
                let begins = move |n: &mut Node, one: Arc<()>| {
                    let (mut at, mut views, mut one) = (0, vec![], Some(one));
                    let by = n.by();
                    n.walks.push_back(Box::new(move |n| {
                        if !n.conns.contains_key(&to.0) {
                            return true;
                        }
                        let t = &n.core.table;
                        let piece = t.streams.iter().skip(at).take(crate::node::PIECE);
                        // (one on its way between two cells is paid for in the one that it is read in)
                        let its =
                            |s: &&Stream| s.name.starts_with(&*prefix) && t.marks.reads(&s.name);
                        let its = piece.filter(its);
                        views.extend(its.filter_map(|s| all(t, s)));
                        at += crate::node::PIECE;
                        if at < t.streams.len() {
                            return false;
                        }
                        let views = std::mem::take(&mut views);
                        let one = one.take();
                        let run = move |segs: &_, _: &_| {
                            let (_one, mut streams, mut bytes) = (&one, 0, 0);
                            for (v, held) in &views {
                                let recs =
                                    v.as_ref().map(|v| v.clone().records(segs)).transpose()?;
                                let recs = recs.map_or(vec![], |r| r.0);
                                streams += (recs.len() as u64 + held.0 > 0) as u64;
                                bytes += held.1 + recs.iter().map(|r| r.len as u64).sum::<u64>();
                            }
                            Ok(json(&ControlResp::Stored { streams, bytes }))
                        };
                        n.let_go(to.0, size);
                        n.small_job(by, Who::Client(to, vec![]), Box::new(run));
                        true
                    }));
                };
                self.stores.push_back(Box::new(begins));
                return Ok(());
            }
            Control::Position { group, stream } => {
                let p = t.position(&(group, stream));
                ControlResp::Cursor {
                    taken: vec![],
                    cursor: p.map(|(p, ..)| p.1.wire()),
                    order: p
                        .map(|(p, idx, _)| (p.0, String::new(), 0, *idx))
                        .into_iter()
                        .collect(),
                    generation: p.map_or(0, |(p, ..)| p.0),
                    gaps: vec![],
                    missed: vec![],
                }
            }
            // (`owner` asks each node)
            Control::Owned { stream } => {
                let s = t.get(&stream);
                let own = s.and_then(|s| s.own.as_deref());
                ControlResp::Copy {
                    fence: own.map_or(0, |o| o.epoch),
                    log: own.map_or(vec![], |o| o.runs.clone()),
                    held: own.map_or(0, |o| o.len),
                    refused: None,
                    ckpt: own.and_then(|o| o.ckpt),
                    acked: 0,
                    lists: vec![],
                    floor: s.map_or(0, |s| s.floor),
                }
            }
            Control::Floor { stream } => {
                let epoch = t.get(&stream).map_or(0, |s| s.floor);
                // (a floor says that a delete took effect: as its answer, once no node shows the stream,
                // rule `every` of `CellDeleteAck`. By the newest delete it applied: no write after holds it up)
                if epoch > 0 {
                    let answer = self.encoded(&ControlResp::Deleted { epoch });
                    self.wait_unseen(to, self.core.deleted, answer);
                    return Ok(());
                }
                ControlResp::Deleted { epoch }
            }
            Control::Streams {
                prefix,
                after,
                limit,
                ..
            } => {
                // ponytail: a look at every stream a page, one list after another; a sorted set of names
                // if lists of many streams are asked for often
                let most = (limit as usize).clamp(1, 10_000);
                let size = self.size + HELD;
                self.waits_for(to.0, size);
                let begins = move |n: &mut Node, one: Arc<()>| {
                    // (the first of them so far, and one more)
                    let (mut at, mut names, one) = (0, BinaryHeap::new(), one);
                    // (as a read: its key may be taken back, or the table changed under it)
                    let (by, run) = (n.by(), n.run);
                    n.walks.push_back(Box::new(move |n| {
                        let _one = &one;
                        if !n.conns.contains_key(&to.0) {
                            return true;
                        }
                        // (another table, of a peer's files, has its streams in another order: some would be
                        // left out, or named twice)
                        if n.run != run {
                            n.let_go(to.0, size);
                            n.error(
                                to,
                                "this node took a peer's files as this was listed: ask again",
                            );
                            return true;
                        }
                        let t = &n.core.table;
                        for s in t.streams.iter().skip(at).take(crate::node::PIECE) {
                            let its = s.name.starts_with(&*prefix) && *s.name > *after;
                            let first =
                                names.len() <= most || names.peek().is_some_and(|l| s.name < *l);
                            if its && first && t.marks.reads(&s.name) && t.holds(s) {
                                names.push(s.name.clone());
                                if names.len() > most + 1 {
                                    names.pop();
                                }
                            }
                        }
                        at += crate::node::PIECE;
                        if at < t.streams.len() {
                            return false;
                        }
                        let mut all = std::mem::take(&mut names).into_sorted_vec();
                        // (a row given to a stream of the same name as it went: the next page is empty)
                        let more = all.len() > most;
                        all.dedup();
                        let r = ControlResp::Streams {
                            more,
                            names: all.iter().take(most).map(|n| n.to_string()).collect(),
                            of: None,
                        };
                        n.let_go(to.0, size);
                        let g = n.encoded(&r);
                        // (what the edition hides is listed still: the operator deletes it by its name)
                        n.got(Who::Client(to, vec![]), by, Ok(g));
                        true
                    }));
                };
                self.lists.push_back((to.0, size, Box::new(begins)));
                return Ok(());
            }
            // (none of what it asks is said again: it may hold a key)
            c @ (Control::Tenants | Control::Scope { .. } | Control::ScopeOf { .. }) => {
                (t.edition.answer(&c, self.times().1))
                    .context("this node does not serve that of tenants")?
            }
            // (writes are ordered by the log: a node that has applied it takes none from before it, and
            // answers each it did before this)
            Control::Suspension { prefix, token } => {
                let now = t.edition.suspension(&prefix);
                let quiet = now.is_some_and(|s| s.token == token && s.level.is_some());
                let node = self.cfg.id;
                ControlResp::Suspension { node, now, quiet }
            }
            c => anyhow::bail!("this node does not serve {c:?}"),
        };
        let g = self.encoded(&r);
        self.reply(to, g);
        Ok(())
    }

    /// One log's batches from `from` to `end` as readers see them, and those that wait at a gap.
    fn batches_of(&self, log: &LogId, from: u64, end: u64) -> Option<(View, Vec<Rec>)> {
        let t = &self.core.table;
        let v = View::of(t, &log.stream, |l| {
            match *l.writer == *log.writer && l.epoch == log.epoch {
                true => (from.min(l.next), end.min(l.next)),
                false => (0, 0),
            }
        })?;
        let l = t.get(&log.stream)?.log_of(&log.writer, log.epoch)?;
        Some((v, l.held.values().copied().collect()))
    }

    fn delete(&mut self, to: To, stream: String, epoch: u64) -> Result<()> {
        names("stream", &stream)?;
        ensure!(!self.no_room, "the log is full");
        let t = &self.core.table;
        // (one that would be refused is not recorded, as far as this node knows)
        let taken =
            t.marks.writes(&stream) && t.edition.refuses(&stream, Op::Delete, false).is_none();
        let taken = taken
            && self
                .short_of(to.0, Op::Delete, &epoch.to_le_bytes(), stream.as_bytes())
                .is_none();
        let first = t.edition.before(&stream, &self.cfg, self.times().1);
        let mut head = epoch.to_le_bytes().to_vec();
        let mut kind = Op::Delete;
        if let Some(c) = first.filter(|_| taken) {
            // (in one op: what `to` sends next is after both)
            let record = serde_json::to_vec(&c)?;
            head = [&(record.len() as u32).to_le_bytes()[..], &record, &head].concat();
            kind = Op::Recorded;
        }
        let len = head.len() + stream.len();
        ensure!(len <= self.core.most(), "a command too large");
        let req = Req::Delete(to, logged(&head, stream.as_bytes()));
        self.put(to.0, kind, head, stream.into(), req);
        Ok(())
    }

    pub(crate) fn status(&self) -> Status {
        let t = &self.core.table;
        let mut held = self.core.segs.held();
        for r in &t.fill.recs {
            held = (held.0 + 1, held.1 + r.count as u64, held.2 + r.len as u64);
        }
        // (the first of all in their order, which is not the table's: they are chosen, and those sorted)
        // ponytail: a reference a log, on the loop; a heap of `STATUS_LOGS` if a node has millions
        let logs = t.streams.iter();
        let logs: Vec<_> = logs
            .flat_map(|s| {
                s.logs
                    .iter()
                    .map(move |l| ((&*s.name, &*l.writer, l.epoch), l))
            })
            .collect();
        let logs_total = logs.len() as u64;
        let first = first_of(logs, STATUS_LOGS)
            .into_iter()
            .map(|((stream, writer, epoch), l)| Frontier {
                log: log_id(stream, writer, epoch),
                contiguous: l.next,
                high: l.high(),
            });
        let sealed = self.core.wal.sealed();
        let keys = self.core.keys.as_ref();
        let hot = t.streams.iter().filter(|s| s.tail.0 == t.fill.seg).count() as u64;
        Status {
            node_id: self.cfg.id,
            domain: self.cfg.domain.clone(),
            batches: held.0,
            events: held.1,
            bytes: held.2,
            wal_bytes: self.core.wal.stats().log_bytes,
            fsyncs: self.count.fsyncs,
            segments: sealed.len() as u64 + 1,
            recovery_scanned_bytes: self.core.scanned,
            logs: first.collect(),
            logs_total,
            streams_hot: hot,
            streams_dormant: t.named() as u64 - hot,
            dedup_dropped: keys.map_or(0, |k| k.dropped),
            dedup_entries: keys.map_or(0, |k| k.len as u64),
            dedup_window_s: keys.map_or(0, |k| k.window_s(self.times().1 / 1000)),
            ..Status::default()
        }
    }

    // ---- owned streams ----

    fn own(&mut self, to: To, body: &Bytes) -> Result<()> {
        let (r, tail): (OwnerReq, _) = decode_owner(body)?;
        // (it names no stream of its own: refused before a stream is looked for)
        if matches!(r, OwnerReq::Peer { .. }) {
            anyhow::bail!("a peer's owner request is {NOT_IN_BUILD}");
        }
        ensure!(self.may(to.0, Need::Write(r.stream())), "forbidden");
        names("stream", r.stream())?;
        ensure!(!r.stream().starts_with("__"), "a stream of the node's");
        match r {
            OwnerReq::Claim { stream, epoch } => {
                ensure!(epoch > 0 && epoch < u64::MAX, "no owner's epoch");
                self.room_for()?;
                let head = epoch.to_le_bytes().to_vec();
                let req = Req::Claim(to, epoch, logged(&head, stream.as_bytes()));
                self.put(to.0, Op::Claim, head, stream.into(), req);
            }
            OwnerReq::Append {
                stream,
                epoch,
                expect,
                ckpt,
                ..
            } => {
                let its = |b: &Batch| b.id.log == log_id(&stream, OWNER, epoch);
                let b = Batch::parse(tail.clone()).ok();
                let b = b.filter(|b| its(b) && tail.len() <= self.core.batch_most());
                // (last: nothing is decompressed for one that is not to be stored)
                self.inflated += b.as_ref().map_or(0, |_| Batch::raw_len_of(&tail));
                if !b.is_some_and(|b| !b.names_another() && b.readable().is_ok()) {
                    self.told(to, refused(OwnerCode::Malformed, 0, Refused::Malformed));
                    return Ok(());
                }
                if let Err(e) = self.room_for() {
                    self.told(to, refused(OwnerCode::Unknown, 0, e.to_string()));
                    return Ok(());
                }
                let mut head = expect.unwrap_or(u64::MAX).to_le_bytes().to_vec();
                head.push(ckpt as u8);
                let req = Req::Own(to, logged(&head, &tail), tail.clone());
                self.put(to.0, Op::Own, head, tail, req);
            }
            // (crates/node/src/node/rpc.rs: read on the stream forked from, as write on the one
            // forked to above; then the write gate, before anything is read: `serve::fork`)
            OwnerReq::Fork { ref from, .. } => {
                ensure!(self.may(to.0, Need::Read(from)), "forbidden");
                names("stream", from)?;
                if let Err(e) = self.room_for() {
                    self.told(to, refused(OwnerCode::Unknown, 0, e.to_string()));
                    return Ok(());
                }
                self.park(None, Ask::Owner(r), to);
            }
            r => self.park(None, Ask::Owner(r), to),
        }
        Ok(())
    }

    /// A read of the owner of an epoch, of all that was acknowledged when it was asked.
    fn owner_read(&mut self, to: To, r: OwnerReq) {
        let (stream, epoch) = match &r {
            OwnerReq::Read { stream, epoch, .. }
            | OwnerReq::Control { stream, epoch }
            | OwnerReq::Current { stream, epoch, .. } => (stream.clone(), *epoch),
            _ => return,
        };
        match self.hidden(&stream) {
            Some(MOVING) => return self.reply(to, refused(OwnerCode::Unknown, 0, MOVING)),
            Some(why) => return self.error(to, why),
            None => {}
        }
        let s = self.core.table.get(&stream);
        let own = s.and_then(|s| s.own.as_deref());
        let owns = own.is_some_and(|o| o.epoch == epoch);
        if let OwnerReq::Current { .. } = r {
            return self.reply(to, owner(&OwnerResp::Current { owns }, &[]));
        }
        let Some(own) = own.filter(|_| owns) else {
            let got = match (s.map_or(0, |s| s.floor), own.map_or(0, |o| o.epoch)) {
                (f, _) if epoch < f => refused(OwnerCode::Deleted, f, Refused::Deleted(f)),
                (_, e) if epoch < e => refused(OwnerCode::Fenced, e, Refused::Fenced(e)),
                _ => refused(OwnerCode::Reclaim, 0, "no owner of the epoch"),
            };
            return self.reply(to, got);
        };
        let (len, ckpt) = (own.len, own.ckpt);
        let view = |t: &Self, from: u64, end: u64| {
            View::of(&t.core.table, &stream, |l| {
                (from.clamp(l.start, l.next.max(l.start)), end.min(l.next))
            })
        };
        match r {
            OwnerReq::Read {
                from, max_bytes, ..
            } => {
                let most = (max_bytes as usize).clamp(1, MAX_BATCH_BYTES / 2);
                let v = View::paged(
                    &self.core.table,
                    &stream,
                    |l| (from.clamp(l.start, l.next.max(l.start)), len.min(l.next)),
                    most,
                );
                let held = v.as_ref().map_or(0, View::held);
                let run = move |segs: &_, store: &_| {
                    let v = v.as_ref().context("the owner's stream has no row")?;
                    let (recs, _) = v.clone().records(segs)?;
                    let (mut events, mut bytes) = (vec![], 0);
                    for (b, _) in batches(place(v, segs, store), &recs, most)? {
                        for e in Batch::parse(b)?.try_events()? {
                            let room = bytes < most && events.len() < MAX_EVENTS_PER_BATCH as usize;
                            if e.seq >= from && room {
                                bytes += e.payload.len();
                                events.push(e);
                            }
                        }
                    }
                    let Some(first) = events.first().map(|e| e.seq) else {
                        return Ok(owner(&OwnerResp::Events, &[]));
                    };
                    let refs: Vec<(u64, &[u8])> =
                        events.iter().map(|e| (0, &e.payload[..])).collect();
                    let b = Batch::encode(&log_id(&v.stream, OWNER, epoch), first, &refs)?;
                    Ok(owner(&OwnerResp::Events, &b))
                };
                self.job(Who::Client(to, vec![stream]), held, Box::new(run));
            }
            _ => {
                let one = |s: &Self, at: Option<u64>| at.and_then(|at| view(s, at, at + 1));
                let (c, last) = (one(self, ckpt), one(self, len.checked_sub(1)));
                let held = [&c, &last].into_iter().flatten().map(View::held).sum();
                let run = move |segs: &_, store: &_| {
                    let event = |v: &Option<View>, at: u64| -> Result<Option<ControlEvent>> {
                        let Some(v) = v else { return Ok(None) };
                        let (recs, _) = v.clone().records(segs)?;
                        // (at most the one batch that has it. None: retention took it)
                        let mut got = None;
                        for (b, _) in batches(place(v, segs, store), &recs, 1)? {
                            let e = Batch::parse(b)?.try_events()?;
                            got = e.into_iter().find(|e| e.seq == at);
                        }
                        Ok(got.and_then(|e| ControlEvent::parse(&e.payload)))
                    };
                    let at = ckpt.unwrap_or(0);
                    let ckpt = match event(&c, at)? {
                        Some(ControlEvent::Checkpoint { state }) => Some((at, state)),
                        _ => None,
                    };
                    let at = len.saturating_sub(1);
                    let handoff = match event(&last, at)? {
                        Some(ControlEvent::Handoff { from, to, note }) => {
                            Some((at, from, to, note))
                        }
                        _ => None,
                    };
                    Ok(owner(&OwnerResp::Control { ckpt, handoff }, &[]))
                };
                self.job(Who::Client(to, vec![stream]), held, Box::new(run));
            }
        }
    }

    // ---- feeds ----
    // (modelled by `cell_feed`, crates/models/src/cell_feed.rs, its rules named where each is kept)

    /// From `past` on; none: from now on.
    fn feed(&mut self, to: To, stream: &str, past: Option<Cursor>) {
        let row = self.core.table.row(stream);
        let id = self.next_id;
        self.next_id += 1;
        if past.is_some() {
            self.behind.push(id);
        }
        // (whoever calls this looked whether it is read here)
        let stay = self.core.table.marks.stay(stream).unwrap_or(0);
        let names = 1 + past.as_ref().map_or(0, Cursor::len);
        let f = Feed {
            to,
            names,
            row,
            since: self.core.applied,
            stay,
            behind: past.is_some().then(Default::default),
            past: past.unwrap_or_default(),
        };
        self.feeds.insert(id, f);
        self.by_row.entry(row).or_default().insert(id);
        self.core.watched.insert(row);
        if let Some(c) = self.conns.get_mut(&to.0) {
            c.subs += !c.has_feed(to.1) as usize;
            c.feeds.insert((to.1, row, id));
            c.names += names;
        }
    }

    /// The feeds of a row.
    fn feeds_of(&self, row: u32) -> Vec<u64> {
        self.by_row
            .get(&row)
            .into_iter()
            .flatten()
            .copied()
            .collect()
    }

    pub fn unfeed(&mut self, id: u64) {
        let Some(f) = self.feeds.remove(&id) else {
            return;
        };
        if let Some(c) = self.conns.get_mut(&f.to.0) {
            c.names -= f.names;
            c.feeds.remove(&(f.to.1, f.row, id));
            c.subs -= !c.has_feed(f.to.1) as usize;
        }
        if let Some(of) = self.by_row.get_mut(&f.row) {
            of.remove(&id);
            if of.is_empty() {
                self.by_row.remove(&f.row);
                self.core.watched.remove(&f.row);
                self.core.table.unname(f.row);
            }
        }
    }

    pub fn subscribe(&mut self, to: To, s: Subscribe) -> Result<()> {
        names("stream", &s.stream)?;
        ensure!(self.may(to.0, Need::Read(&s.stream)), "forbidden");
        if let Some(why) = self.hidden(&s.stream) {
            anyhow::bail!(why);
        }
        self.room_of_feeds(to)?;
        few(&s.cursor)?;
        self.room_of_names(to.0, 1 + s.cursor.len())?;
        let from = cursor_from_wire(s.cursor, &s.stream);
        self.send(to.0, Kind::Push, to.1, &[]);
        self.feed(to, &s.stream, Some(from));
        Ok(())
    }

    /// Whether its connection may have one more feed, if `to` is none yet: a batch is sent to each.
    fn room_of_feeds(&self, to: To) -> Result<()> {
        let room = |c: &Conn| c.subs < FEEDS_PER_CONN || c.has_feed(to.1);
        ensure!(
            self.conns.get(&to.0).is_none_or(room),
            "a connection has {FEEDS_PER_CONN} feeds at most"
        );
        Ok(())
    }

    /// Whether the feeds of `t` may name `more`.
    fn room_of_names(&self, t: usize, more: usize) -> Result<()> {
        let n = self.conns.get(&t).map_or(0, |c| c.names);
        ensure!(
            n + more <= NAMES_PER_CONN,
            "a connection's feeds name {NAMES_PER_CONN} streams and logs at most"
        );
        Ok(())
    }

    fn subscribe_many(&mut self, to: To, body: &[u8]) -> Result<()> {
        let few = |n: usize| {
            ensure!(
                n <= NAMES_PER_CONN,
                "a request names {NAMES_PER_CONN} streams at most"
            );
            Ok(())
        };
        // (counted before the body is parsed: each name is in two quotes, and so are `add` and `remove`)
        few((body.iter().filter(|&&b| b == b'"').count() / 2).saturating_sub(2))?;
        let s: SubscribeMany = serde_json::from_slice(body)?;
        few(s.add.len() + s.remove.len())?;
        self.room_of_feeds(to)?;
        let mut r = FeedChanged::default();
        let mine = |n: &Self, name: &str| -> Option<u64> {
            let row = n.core.table.find(name)?;
            let its = (to.1, row, 0)..=(to.1, row, u64::MAX);
            Some(n.conns.get(&to.0)?.feeds.range(its).next()?.2)
        };
        for name in s.remove {
            if let Some(id) = mine(self, &name) {
                self.unfeed(id);
            }
            r.removed.push(name);
        }
        for name in s.add {
            let bad = match names("stream", &name) {
                Err(e) => Some(e.to_string()),
                Ok(()) if !self.may(to.0, Need::Read(&name)) => Some("forbidden".into()),
                Ok(()) => self.hidden(&name).map(String::from),
            };
            match bad {
                Some(why) => r.refused.push((name, why)),
                None if mine(self, &name).is_some() => r.added.push(name),
                None => match self.room_of_names(to.0, 1) {
                    Err(e) => r.refused.push((name, e.to_string())),
                    Ok(()) => {
                        self.feed(to, &name, None);
                        r.added.push(name);
                    }
                },
            }
        }
        let r = serde_json::to_vec(&r)?;
        // (a refusal says more than the name that it is of)
        ensure!(r.len() < MAX_FRAME_BYTES, "too many names at once");
        self.send(to.0, Kind::ControlResp, to.1, &[r.into()]);
        Ok(())
    }

    /// The first of `rest` is of `row`, and does not read: its feeds go on from the log, which has
    /// it put back or says why not, and from what is not shown yet of the row's other logs.
    /// (Rule `unread_behind`)
    pub fn unread(&mut self, row: u32, rest: &[(u32, Rec, Option<Bytes>)]) {
        let at = self.from(row, rest);
        for id in self.feeds_of(row) {
            if let Some(f) = self.feeds.get_mut(&id).filter(|f| f.behind.is_none()) {
                f.behind = Some((at.clone(), false));
                self.behind.push(id);
            }
        }
    }

    /// The feeds of who may not read them any more, by the edition, end and say why; the
    /// connection's others go on.
    pub fn end_feeds(&mut self) {
        let why = |f: &Feed| {
            let s = &self.core.table.streams[f.row as usize].name;
            match self.may(f.to.0, Need::Read(s)) {
                true => self.core.table.edition.hides(s),
                false => Some("forbidden"),
            }
        };
        let over = self.feeds.values().filter_map(|f| Some((f.to, why(f)?)));
        // (one that is of many streams ends whole: it is one request, with one end)
        let over: BTreeMap<To, _> = over.collect();
        over.into_iter()
            .for_each(|(to, why)| self.end_feed(to, why.into()));
    }

    /// Where each log of `row` is for who was shown what is before `rest`, the group's batches from one of it
    /// (rule `from_rest`).
    fn from(&self, row: u32, rest: &[(u32, Rec, Option<Bytes>)]) -> HashMap<(String, u64), u64> {
        // ponytail: a look through the rest of the group for each batch that a feed falls behind at; once
        // for all its feeds, and each feed falls once
        let logs = &self.core.table.streams[row as usize].logs;
        let at = logs.iter().map(|l| {
            let mine = rest.iter().filter(|x| (x.0, x.1.lid) == (row, l.lid));
            let first = mine.map(|x| x.1.first).min().unwrap_or(l.next);
            ((l.writer.to_string(), l.epoch), first)
        });
        at.collect()
    }

    /// The first of `rest`, `b` of `row`, is a batch readers see now.
    pub fn show(&mut self, row: u32, b: &Bytes, rest: &[(u32, Rec, Option<Bytes>)]) {
        let mut head = None;
        let mut read = |past: &Cursor| {
            let head = head.get_or_insert_with(|| {
                Head::of(b).map(|h| (log_id(h.stream, h.writer, h.epoch), h.end()))
            });
            (head.as_ref()).is_some_and(|(log, end)| position(past, log) >= Some(*end))
        };
        let mut at = None;
        for id in self.feeds_of(row) {
            let Some(to) = (self.feeds.get(&id))
                // (rules `skips_behind` and `skips_past`)
                .filter(|f| f.behind.is_none() && (f.past.is_empty() || !read(&f.past)))
                .map(|f| f.to)
            else {
                continue;
            };
            // (its client has its fill queued: it goes on from the log, from this batch. Else a group's bytes
            // were queued for each feed)
            if self
                .conns
                .get(&to.0)
                .is_some_and(|c| c.wire.queued > FEED_OUT)
            {
                let at = at.get_or_insert_with(|| self.from(row, rest)).clone();
                if let Some(f) = self.feeds.get_mut(&id) {
                    f.behind = Some((at, false));
                    self.behind.push(id);
                }
                continue;
            }
            self.show_to(to, Kind::Push, std::slice::from_ref(b));
        }
    }

    /// Feeds whose socket is slower than their stream read on from the log, and the ones that
    /// read all there is send as it comes. Between groups: nothing applied is unsent.
    pub fn catch_up(&mut self) {
        self.cut_off();
        let full = |n: &Self, t: usize| n.conns.get(&t).is_some_and(|c| c.wire.queued > FEED_OUT);
        for (t, c) in &self.conns {
            if c.feeds.is_empty() || !full(self, *t) {
                continue;
            }
            for (.., id) in &c.feeds {
                let Some(f) = self.feeds.get_mut(id).filter(|f| f.behind.is_none()) else {
                    continue;
                };
                let logs = &self.core.table.streams[f.row as usize].logs;
                let at = (logs.iter()).map(|l| ((l.writer.to_string(), l.epoch), l.next));
                f.behind = Some((at.collect(), false));
                self.behind.push(*id);
            }
        }
        // (a read that a connection's feed is at counts as a page queued to it: its feeds read no more
        // at once than it may have queued)
        let mut reads = FxHashMap::<usize, usize>::default();
        for f in self
            .feeds
            .values()
            .filter(|f| matches!(f.behind, Some((_, true))))
        {
            *reads.entry(f.to.0).or_default() += 1;
        }
        for id in std::mem::take(&mut self.behind) {
            let Some(f) = self.feeds.get(&id) else {
                continue;
            };
            let Some((at, reading)) = &f.behind else {
                continue;
            };
            let (to, at_once) = (f.to.0, reads.get(&f.to.0).copied().unwrap_or(0));
            let room = |c: &Conn| c.wire.queued + (at_once + 1) * FEED_READ <= FEED_OUT;
            // (rule `one_read`)
            if *reading || !self.conns.get(&to).is_some_and(room) {
                self.behind.push(id);
                continue;
            }
            let name = &self.core.table.streams[f.row as usize].name;
            let range = |l: &Log| {
                let from = at.get(&(l.writer.to_string(), l.epoch)).copied();
                let past = position(&f.past, &log_id(name, &l.writer, l.epoch));
                (from.max(past).unwrap_or(0), l.next)
            };
            let v = View::paged(&self.core.table, name, range, FEED_READ);
            let v = v.filter(|v| v.logs.iter().any(|w| w.from < w.to));
            // (of a tiered stream, what is below the disk's is the archive's, as for a cursor: `CellTier`)
            let at = |w: &str, e: u64| {
                let from = at.get(&(w.to_string(), e)).copied();
                from.max(position(&f.past, &log_id(name, w, e)))
            };
            let t = &self.core.table;
            let archived = (self.packs.as_ref()).and_then(|p| Cold::of(t, name, at, p));
            if v.is_none() && archived.is_none() {
                let s = &self.core.table.streams[f.row as usize];
                let f = self.feeds.get_mut(&id).expect("just seen");
                // (rules `rechecks` and `keeps_past`)
                f.behind = None;
                ahead(&mut f.past, s);
                continue;
            }
            if let Some(b) = self.feeds.get_mut(&id).and_then(|f| f.behind.as_mut()) {
                b.1 = true;
            }
            *reads.entry(to).or_default() += 1;
            self.behind.push(id);
            let run = move |segs: &_, store: &_| {
                let (mut got, mut all, mut to) = (vec![], true, vec![]);
                if let Some(v) = &v {
                    let (recs, logs, cut) = v.clone().records_cut(segs)?;
                    let place = Place {
                        stream: &v.stream,
                        segs,
                        store,
                    };
                    let (page, whole) = read::page(place, &recs, FEED_READ)?;
                    (got, all) = (page, whole && !cut);
                    to = logs
                        .iter()
                        .map(|l| (l.writer.to_string(), l.epoch, l.to))
                        .collect();
                } else if let Some(a) = &archived {
                    // (with none of the disk's, where the archive's end: all that is past the feed, if what is
                    // there is past the floor, so that it goes past it and does not look again)
                    let ends = a
                        .chunks
                        .iter()
                        .map(|c| (c.0.writer.to_string(), c.0.epoch, c.0.to));
                    to = ends.collect();
                }
                // (the archive's come first, and the feed is behind still)
                let cold = archived.as_ref().map(|a| a.read(&got, FEED_READ));
                if let Some(cold) = cold.transpose()?.flatten() {
                    (got, all) = (cold, false);
                }
                Ok(Got::Feed(got.into_iter().map(|b| b.0).collect(), all, to))
            };
            self.job(Who::Feed(id), 0, Box::new(run));
        }
    }

    pub fn fed(&mut self, id: u64, got: Result<Got>) {
        let Some(f) = self.feeds.get_mut(&id) else {
            return;
        };
        let to = f.to;
        let Some((at, reading)) = &mut f.behind else {
            return;
        };
        *reading = false;
        match got {
            Ok(Got::Feed(got, all, ends)) => {
                for b in &got {
                    if let Some(h) = Head::of(b) {
                        at.insert((h.writer.into(), h.epoch), h.end());
                    }
                }
                // (rule `ends_all`)
                if all {
                    at.extend(ends.into_iter().map(|(w, e, n)| ((w, e), n)));
                }
                if let Some(c) = self.conns.get_mut(&to.0) {
                    c.own += got.iter().map(Bytes::len).sum::<usize>();
                }
                for b in got {
                    self.show_to(to, Kind::Push, &[b]);
                }
            }
            Ok(_) => {}
            Err(e) => self.end_feed(to, format!("{e:#}")),
        }
    }

    /// Ends the feed that request `to` opened, of all its streams, and says why.
    pub fn end_feed(&mut self, to: To, why: String) {
        self.error(to, why);
        let Some(c) = self.conns.get(&to.0) else {
            return;
        };
        let its: Vec<u64> = c.feeds_of(to.1).collect();
        its.into_iter().for_each(|id| self.unfeed(id));
    }

    /// Ends each feed whose streams had more batches come behind gaps since it was opened than
    /// `max_held_batches_per_feed`, as today's node does, which holds them for it. (Here the table
    /// has them, a feed none, and a log no more than `HELD_MAX`.)
    pub fn end_held(&mut self) {
        let mut held = HashMap::<To, (usize, u32)>::new();
        for l in self.core.table.gapped() {
            if !self.by_row.contains_key(&l.0) {
                continue;
            }
            // (looked through once, and not again for each of many feeds)
            let mut idx: Vec<_> = l.1.held.values().map(|r| r.idx).collect();
            idx.sort_unstable();
            let of = self.by_row.get(&l.0).into_iter().flatten();
            for f in of.filter_map(|id| self.feeds.get(id)) {
                let new = idx.len() - idx.partition_point(|&i| i <= f.since);
                held.entry(f.to).or_insert((0, l.0)).0 += new;
            }
        }
        let max = self.cfg.max_held_batches_per_feed;
        for (to, (n, row)) in held {
            if n as u64 > max {
                let name = &self.core.table.streams[row as usize].name;
                let why = format!(
                    "a feed of {name:?} holds more than max_held_batches_per_feed ({max}) batches \
                     behind gaps in its writer logs; open it again"
                );
                say(format_args!("{why}"));
                self.end_feed(to, why);
            }
        }
    }
}

#[cfg(test)]
mod model {
    use super::*;
    use crate::node::model_node::lone;
    use std::time::Duration;

    /// Why: an append under a rate that is counted as in hand for ever, or waits for ever for a leader
    /// that does not answer, stops its client, and in the end all of the node's.
    #[test]
    fn an_append_waits_as_long_as_it_was_told_and_no_longer_for_who_says_nothing() {
        let (_dir, mut n, ..) = lone(|c| {
            c.rpc_timeout_ms = 1000;
            c.tokens = vec![leader0_wire::serve::TokenConfig {
                token: "t".into(),
                prefixes: vec!["a".into()],
                read: true,
                write: true,
                append_bytes_per_s: Some(100),
            }];
        });
        let one = |n: &Node, ago| Rated {
            kind: Op::Append,
            head: vec![],
            body: Bytes::from_static(&[0; 400]),
            req: Req::Append {
                frame: 99,
                at: 0,
                copies: 1,
                batch: Bytes::from_static(&[0; 400]),
            },
            payer: Payer::Token(0),
            rate: 100,
            by: None,
            since: n.now - ago,
        };
        n.inflight = 10_000;
        n.admitted(one(&n, Duration::ZERO), None);
        assert_eq!(
            (n.inflight, n.count.rated[&Payer::Token(0)]),
            (9600 - crate::op::OP_HEAD, [0, 1])
        );
        n.admitted(one(&n, Duration::ZERO), Some(5_000_000));
        // (two may be due at the very same time)
        n.admitted(one(&n, Duration::ZERO), Some(7_000_000));
        n.admitted(one(&n, Duration::ZERO), Some(7_000_000));
        assert_eq!(
            (n.waits.len(), n.count.rated[&Payer::Token(0)]),
            (3, [19_000, 1])
        );
        let begun = n.now;
        for (ms, left) in [(4, 3), (5, 2), (6, 2), (7, 0)] {
            n.now = begun + Duration::from_millis(ms);
            n.due();
            assert_eq!(n.waits.len(), left, "after {ms} ms");
        }

        // (after those before it, which the leader did not answer either)
        for (tag, ago) in [(3, 499), (4, 499), (5, 501), (6, 500), (7, 499)] {
            let mut r = one(&n, Duration::from_millis(ago));
            r.payer = Payer::Token((tag == 4) as usize);
            n.asked.insert(tag, r);
        }
        n.due();
        let left: Vec<_> = n.asked.keys().copied().collect();
        assert_eq!(left, [4, 6, 7]);
        assert_eq!(n.rates.len(), 1, "this node counted it");

        // (and so with a leader that is linked, and says nothing: it is asked once)
        n.core.follows(1);
        n.links.insert(1, *n.conns.keys().next().unwrap());
        n.asked.clear();
        n.rated(one(&n, Duration::ZERO));
        assert_eq!(n.asked.len(), 1);
        n.now += Duration::from_millis(501);
        n.due();
        assert_eq!(n.asked.len(), 0);

        // (what a client waits for is counted from when it asked: its delete is put in the log no later
        // than the client's own time for it)
        n.waits.clear();
        n.admitted(one(&n, Duration::from_millis(5000)), Some(0));
        assert_eq!(n.core.oldest_wait(), Some(n.mono - 5000));
    }

    /// Why: a delete's answer that waits for no word of the members waits a lease and more from when it
    /// applied it (rule `lapsed` of `CellDeleteAck`): counted from the start of a turn that stood still
    /// before it read the commit, a lagging member's lease could outlive it.
    #[test]
    fn a_delete_s_answer_waits_from_when_it_was_applied_not_from_the_turn_s_start() {
        let (_dir, mut n, _to, t) = lone(|_| {});
        let ago = Duration::from_millis(crate::core::SILENT);
        n.now = crate::node::now().checked_sub(ago).unwrap();
        let before = crate::node::now();
        n.wait_unseen((t, 1), u64::MAX, Got::Frame(Kind::Batches, vec![]));
        let d = n.deleting.pop().unwrap();
        assert!(d.until >= before + ago, "{:?} < {ago:?}", d.until - before);
    }

    /// Why: an owner's append before its last is refused, and the owner has to claim its stream again.
    /// So one that need not wait is not logged before one that does, nor before one that a leader
    /// was asked about and never answered.
    #[test]
    fn a_token_s_writes_are_logged_in_the_order_they_came() {
        for how in ["waits", "here", "unrated", "answered"] {
            let (_dir, mut n, mut to, t) = lone(|c| {
                c.tokens = vec![leader0_wire::serve::TokenConfig {
                    token: "t".into(),
                    prefixes: vec!["a".into()],
                    read: true,
                    write: true,
                    append_bytes_per_s: Some(1 << 20),
                }];
            });
            n.conns.get_mut(&t).unwrap().end = End::Scoped(0);
            let one = |n: &Node, id: u64| Rated {
                kind: Op::Delete,
                head: 0u64.to_le_bytes().to_vec(),
                body: Bytes::from_static(b"a"),
                req: Req::Delete((t, id), 10),
                payer: Payer::Token(0),
                rate: 1 << 20,
                by: None,
                since: n.now,
            };
            n.inflight = 10;
            let a = one(&n, 1);
            // (a leader was asked of the first, but for "waits")
            let puts = |n: &mut Node, id| {
                let r = one(n, id);
                n.put(t, r.kind, r.head, r.body, r.req);
            };
            match how {
                "waits" => n.admitted(a, Some(2_000_000)),
                _ => _ = n.asked.insert(1, a),
            }
            n.now += Duration::from_millis(1);
            match how {
                // (told of a wait that ends before the first one's)
                "waits" | "here" => puts(&mut n, 2),
                // (its rate is taken off)
                "unrated" => {
                    n.turns.insert(Payer::Token(0), n.now);
                    std::sync::Arc::make_mut(&mut n.cfg).tokens[0].append_bytes_per_s = None;
                    puts(&mut n, 2);
                }
                _ => {
                    n.inflight += 10;
                    let b = one(&n, 2);
                    n.asked.insert(2, b);
                    n.answered(2, Some(0));
                }
            }
            n.now += Duration::from_millis(3);
            puts(&mut n, 3);
            assert!(n.waits.is_empty() && n.asked.is_empty());
            let ids: Vec<u64> = std::iter::from_fn(|| {
                while n.count.asked[0] < 3 {
                    n.turn().unwrap();
                }
                to.frame().ok().map(|f| f.req_id)
            })
            .take(3)
            .collect();
            assert_eq!(ids, [1, 2, 3], "{how}");
            assert_eq!(n.inflight, 0);
        }
    }

    /// Why: a leader that died answers nothing, and the next one is there in a moment: what the first was asked
    /// of is not to wait half of a request's time.
    #[test]
    fn what_a_leader_was_asked_goes_on_once_another_leads() {
        let (_dir, mut n, mut to, t) = lone(|c| {
            c.tokens = vec![leader0_wire::serve::TokenConfig {
                token: "t".into(),
                prefixes: vec!["a".into()],
                read: true,
                write: true,
                append_bytes_per_s: Some(1 << 20),
            }];
        });
        while !n.core.leads() {
            n.turn().unwrap();
        }
        n.conns.get_mut(&t).unwrap().end = End::Scoped(0);
        let r = Rated {
            kind: Op::Delete,
            head: 0u64.to_le_bytes().to_vec(),
            body: Bytes::from_static(b"a"),
            req: Req::Delete((t, 1), 10),
            payer: Payer::Token(0),
            rate: 1 << 20,
            by: None,
            // (`due` leaves it for good)
            since: n.now + Duration::from_secs(600),
        };
        n.inflight = 10;
        n.asked.insert(1, r);
        n.turn().unwrap();
        assert_eq!(n.asked.len(), 1);
        n.led = (Some(1), 0);
        n.turn().unwrap();
        assert!(n.asked.is_empty());
        while n.inflight > 0 {
            n.turn().unwrap();
        }
        assert_eq!(to.frame().unwrap().req_id, 1);
    }

    /// Why: what waits for its turn was taken: a node that stops answers it, and until then it is in
    /// hand, or a client could have it hold any number.
    #[test]
    fn what_waits_for_its_turn_is_in_hand_and_answered_by_a_node_that_stops() {
        for of in ["waits", "asked"] {
            let (_dir, mut n, mut to, t) = lone(|c| {
                c.rpc_timeout_ms = 200;
                c.tokens = vec![leader0_wire::serve::TokenConfig {
                    token: "t".into(),
                    prefixes: vec!["a".into()],
                    read: true,
                    write: true,
                    append_bytes_per_s: Some(1 << 20),
                }];
            });
            let r = |n: &Node| Rated {
                kind: Op::Delete,
                head: 0u64.to_le_bytes().to_vec(),
                body: Bytes::from_static(b"a"),
                req: Req::Delete((t, 5), 10),
                payer: Payer::Token(0),
                rate: 1 << 20,
                by: None,
                since: n.now,
            };
            n.inflight = 10;
            let r = r(&n);
            match of {
                "waits" => n.admitted(r, Some(100_000_000)),
                _ => drop(n.asked.insert(1, r)),
            }
            n.leaving = true;
            assert!(!n.left() && n.conns[&t].ended.is_none(), "{of}");
            while n.count.asked[0] == 0 {
                n.turn().unwrap();
            }
            assert_eq!(to.frame().unwrap().req_id, 5);
            assert_eq!(n.inflight, 0);
            // (each kind from when it is taken, waiting or not)
            n.leaving = false;
            let to = (t, 6);
            for req in [
                Req::Delete(to, 10),
                Req::Claim(to, 1, 10),
                Req::Own(to, 10, Bytes::new()),
            ] {
                n.put(t, Op::Delete, 0u64.to_le_bytes().to_vec(), "a".into(), req);
            }
            assert_eq!(n.inflight, 30);
        }
    }
}

#[cfg(test)]
mod props {
    use super::*;
    use leader0_wire::cursor::FOLDED;
    use proptest::prelude::*;

    /// Why: an answer that a frame does not hold is a frame of its own error, which a client
    /// reads, not one that its reader refuses whole and drops the connection for.
    #[test]
    fn an_answer_too_large_for_a_frame_is_an_error() {
        let of = |n: usize| ControlResp::Repair {
            fetched: 0,
            errors: vec!["x".repeat(n)],
        };
        let most = MAX_FRAME_BYTES - 9 - of(0).encode().unwrap().len();
        for (n, fits) in [(0, true), (most, true), (most + 1, false)] {
            let Got::Frame(kind, b) = json(&of(n)) else {
                panic!("not a frame")
            };
            let want = if fits { Kind::ControlResp } else { Kind::Error };
            assert_eq!(kind, want, "{n}");
            assert!(fits || b[0].starts_with(b"the answer is too large"));
        }
    }

    proptest! {
        /// Why: a status names the first logs of a node in their order (an operator looks for a
        /// writer by its place), and no more than a frame holds, however many the node has.
        #[test]
        fn a_status_names_the_first_logs_in_their_order(
            keys in prop::collection::btree_set(0..64u32, 0..24), most in 0..12usize, seed: u64,
        ) {
            let mut all: Vec<(u32, ())> = keys.iter().map(|&k| (k, ())).collect();
            let mut rng = <rand::rngs::StdRng as rand::SeedableRng>::seed_from_u64(seed);
            rand::seq::SliceRandom::shuffle(&mut all[..], &mut rng);
            let want: Vec<u32> = keys.iter().copied().take(most).collect();
            let got: Vec<u32> = first_of(all, most).into_iter().map(|l| l.0).collect();
            prop_assert_eq!(got, want);
        }

        /// Why: what a feed forgets of its cursor too early it sends twice, and what it never
        /// forgets it looks at for every batch.
        #[test]
        fn a_cursor_is_kept_where_the_table_may_yet_be_before_it(
            past in prop::collection::btree_map((0..3u8, 1..5u64), prop_oneof![4 => 0..6u64, 1 => Just(FOLDED)], 0..8),
            logs in prop::collection::btree_map((0..3u8, 1..5u64), 0..6u64, 0..8), floor in 0..4u64,
        ) {
            let log = |((w, epoch), next): (&(u8, u64), &u64)| Log {
                lid: 0, writer: w.to_string().into(), epoch: *epoch, start: 0, next: *next,
                last: (0, 0, 0), newest: Default::default(), held: BTreeMap::new(),
            };
            let s = Stream {
                whole: false,
                tier: false,
                name: "s".into(), floor, tail: (0, 0), next_lid: 0,
                logs: logs.iter().map(log).collect::<Vec<_>>().into(), forgot: false, looked: 0, own: None, bytes: 0, from: (0, 0),
            };
            let mut got: Cursor = past.iter()
                .map(|((w, e), n)| (log_id("s", &w.to_string(), *e), *n)).collect();
            ahead(&mut got, &s);
            for ((w, e), n) in &past {
                let over = logs.keys().any(|(x, y)| (x, y > e) == (w, true));
                let there = logs.get(&(*w, *e)).is_some_and(|x| x >= n);
                let keeps = got.contains_key(&log_id("s", &w.to_string(), *e));
                prop_assert_eq!(keeps, *e >= floor && !over && !there);
            }
        }
    }
}
