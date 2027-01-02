//! The node: one thread that reads the sockets, runs the cell's log and answers. Whatever came
//! in while the last group was written is the next group: one frame a peer, one `fdatasync`.
//! Other threads only read (`readers`), write indexes (`seal`) and carry copies.
use crate::archive::Archive;
use crate::clock::Clocks;
use crate::copy;
use crate::core::{Config, Core, Heir, LIST, LOG, Out, Short};
use crate::dedup::Window;
use crate::jobs::{Jobs, READERS};
use crate::net::Wire;
use crate::op;
use crate::peer::Peer;
use crate::read::Damaged;
use crate::scrub::{Found, Scrub};
use crate::seg::{self, Segs, SnapHead};
use crate::serve::{
    Ask, CUT, Feed, Frame1, Got, HELD, INFLATE, Opened, Parked, Pend, Rated, Req, Rest, Who,
};
use crate::share::Shares;
use crate::table::{Log, Table};
use crate::tls::{self, Tls};
use crate::wal::{Store, Writer};
use anyhow::{Context, Result, bail, ensure};
use bytes::Bytes;
use leader0_export::config::{NodeConfig, StreamConfig, cgroup_limit};
use leader0_export::metrics::{Histogram, SECONDS};
use leader0_export::recovery::Recovering;
use leader0_export::recovery::Recovery;
use leader0_wire::keys::constant_time_eq;
use leader0_wire::keys::{Presented, digest};
use leader0_wire::proto::*;
use leader0_wire::serve::{Limiter, TokenConfig};
use mio::net::{TcpListener, TcpStream};
use mio::{Events, Interest, Poll, Token, Waker};
use rustc_hash::FxHashMap;
use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::fs::File;
use std::io::{self, Write};
use std::net::{IpAddr, ToSocketAddrs};
use std::ops::Bound::{Excluded, Unbounded};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed};
use std::sync::mpsc::RecvTimeoutError;
use std::sync::mpsc::{Receiver, Sender, channel};
use std::time::{Duration, Instant};

const TICK: Duration = Duration::from_millis(crate::core::TICK_MS);
/// A peer that said nothing for this long is named to clients last: each says something ten
/// times a second.
pub const QUIET: Duration = Duration::from_millis(500);
/// Read of one connection before the others have their turn.
const TURN: usize = 256 << 10;
/// Queued to a peer: past it, Raft's messages to it are dropped, and sent again when it drains.
const PEER_OUT: usize = 64 << 20;
/// Made for a client that it has not read, or held of requests of its that wait: past it its next
/// request is not taken, and none that waits is answered. And the answers made in a turn, for whoever.
pub const CONN_OUT: usize = 64 << 20;
/// Requests of a client that wait, or are being read for: past it its next is not taken.
const CONN_WAITS: usize = 1024;
/// Held for all clients: past it, who has the most is closed, till it is less.
// ponytail: the same on every machine; the memory's share once the node has a bound of its own
const ALL_OUT: usize = if cfg!(test) { 128 << 20 } else { 1 << 30 };

/// What the node holds for all clients at the most, given the memory its cgroup allows (`None`: no
/// limit): an eighth of it, and no less than two frames of the most that a client may send, or one
/// such frame would be shed; and `ALL_OUT` at the most. The frames that clients have begun and not
/// finished are held too, and each of many connections may claim one the size of a frame.
fn budget(limit: Option<u64>) -> usize {
    match limit {
        Some(l) => usize::try_from(l / 8)
            .unwrap_or(ALL_OUT)
            .clamp(2 * MAX_FRAME_BYTES, ALL_OUT),
        None => ALL_OUT,
    }
}
const MAX_HELLO: usize = 64 << 10;
/// A frame that a client begun is due this long after it is let in, and `FRAME_RATE` more bytes a
/// second: one that takes longer is closed, however it trickles.
const FRAME_FLOOR: Duration = if cfg!(test) {
    Duration::from_secs(1)
} else {
    Duration::from_secs(10)
};
const FRAME_RATE: usize = 256 << 10;
/// Connections that have yet to say who they are, apart from the clients' `max_conns` and the peers': as many
/// again, and no fewer than this.
const STRANGERS: usize = 256;
/// Connections accepted in a turn of the loop.
const ACCEPTS: usize = 64;
const MAX_HTTP: usize = 64;
/// Clients' TLS handshakes a turn of the loop: each costs a signature, and the cell's
/// groups go on between them.
// ponytail: the loop signs, 0.1 ms with an EC key and 1 ms with RSA's; a thread that does if
// thousands of clients come back at once
const SHAKES: usize = 4;
/// How long a client has to close its end once a node that stops closed its own.
const LINGER: Duration = Duration::from_secs(1);

/// The clock, read here alone (clippy.toml).
#[allow(clippy::disallowed_methods)]
pub fn now() -> Instant {
    Instant::now()
}

/// The wall clock, which may step either way.
pub(crate) fn wall() -> u64 {
    let ms = leader0_wire::cursor::now_ms();
    #[cfg(test)]
    let ms = ms.saturating_add_signed(model_node::STEP.get());
    ms
}

// Limitation: looking a late retry up walks its stream back to it, on one thread; look its writer up by
// sequence in the index if retries wait too long
/// `Hello::incarnation` of a connection that asks a peer for a copy of its files.
const COPY: u64 = 1;
const LISTEN: Token = Token(0);
const METRICS: Token = Token(1);
const WAKE: Token = Token(2);

/// Who is at the other end of a connection.
#[derive(Clone, Debug)]
pub enum End {
    New(Instant),
    /// The cell's own token.
    Client,
    /// `cfg.tokens[_]`.
    Scoped(usize),
    /// A key of the edition's, which says at every request what it opens.
    Key(Presented),
    /// It gave such a key, and this node asks whether it knows of all that was done with it: since
    /// when, and what is `parked` for it.
    Asked(Instant, u64),
    /// Dialled, its answer to the hello not come yet.
    Dialled(u32, Instant),
    Peer(u32),
    Http,
}

/// One that has limits of its own, whatever others do: a token of the config, or a tenant of the edition, by
/// its id, with all its keys together.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Payer {
    /// (the unscoped token, and the cell itself: it has none)
    Cell,
    Token(usize),
    Tenant(([u8; 32], u8)),
    /// Those of a tenant's keys that may only read, where its class has no rate and they have (`serve::READERS`).
    Readers(([u8; 32], u8)),
}

impl Payer {
    /// The prefix of a tenant's streams.
    pub fn prefix(&self) -> Option<String> {
        let (Payer::Tenant((id, n)) | Payer::Readers((id, n))) = self else {
            return None;
        };
        let id = std::str::from_utf8(&id[..*n as usize]).ok()?;
        Some(format!("{id}/"))
    }
}

impl End {
    fn is_client(&self) -> bool {
        matches!(self, End::Client | End::Scoped(_) | End::Key(_))
    }

    pub fn pays(&self) -> Payer {
        match self {
            End::Scoped(i) => Payer::Token(*i),
            End::Key(k) => Payer::Tenant(k.tenant),
            _ => Payer::Cell,
        }
    }
}

pub struct Conn {
    pub wire: Wire,
    pub end: End,
    /// Each by its request, its row and its id: what asks for one of them does not look at them all.
    pub feeds: BTreeSet<(u64, u32, u64)>,
    /// The requests that they are of: `FEEDS_PER_CONN` at the most.
    pub subs: usize,
    /// The feeds, and the logs that their cursors named.
    pub names: usize,
    /// Of its last frame of appends: nothing after it is taken before.
    pub rest: Option<Rest>,
    /// Its requests that wait, or are being read for, and the bytes held of them (`Parked::held`,
    /// `Job::held`). And those of them that came before this node had caught up.
    pub waits: usize,
    pub asks: usize,
    pub early: usize,
    room: Arc<ConnRoom>,
    /// What a thread was to read for it, had there been room.
    later: Vec<Job>,
    /// Of what is `queued`, made for it alone, at the most: a push is one copy for all its feeds.
    pub own: usize,
    /// It may have whole frames in hand: they wait for it to read its answers, or for its turn.
    held: bool,
    heard: Instant,
    /// What of the node's bound a frame of it that is begun holds (`Node::reserve`), and when that
    /// frame is due; or that it waits for its turn, and is not read till then.
    reserved: usize,
    due: Option<Instant>,
    waiting: bool,
    /// Since when its socket took nothing of what is queued.
    stuck: Option<Instant>,
    dirty: bool,
    /// It was given something that this node has, in this turn: till when that may be shown.
    shown: Option<u64>,
    closing: bool,
    /// Asked for the metrics.
    scraped: bool,
    /// When it was told that no more comes (`Node::left`).
    pub ended: Option<Instant>,
}

/// What a connection's client has not read, for the threads that read for it to look at.
#[derive(Default)]
pub struct ConnRoom {
    /// As `Wire::queued`, and (once it is closed) more than there is room for.
    queued: AtomicUsize,
    /// What threads made that is not queued yet.
    made: AtomicUsize,
}

impl ConnRoom {
    fn full(&self) -> bool {
        self.queued
            .load(Relaxed)
            .saturating_add(self.made.load(Relaxed))
            > CONN_OUT
    }
}

impl Conn {
    /// The feeds of its request `req`, by their ids.
    pub fn feeds_of(&self, req: u64) -> impl Iterator<Item = u64> {
        let its = self.feeds.range((req, 0, 0)..=(req, u32::MAX, u64::MAX));
        its.map(|f| f.2)
    }

    pub fn has_feed(&self, req: u64) -> bool {
        self.feeds_of(req).next().is_some()
    }

    /// No request more is taken from it: it does not read its answers, or asks for more than the
    /// node gets to.
    fn stopped(&self) -> bool {
        let waits = self.asks > CONN_OUT || self.waits > CONN_WAITS;
        self.of_client() && (self.full() || waits)
    }

    /// Nor is one answered that waited: it is to read some first.
    pub fn full(&self) -> bool {
        self.room.full()
    }

    /// What it has the node hold.
    fn holds(&self) -> usize {
        self.own.min(self.wire.queued)
            + self.room.made.load(Relaxed)
            + self.asks
            // (the parts of a frame; a page's request is `MAX_HELLO` at the most, and is what asks for this)
            + (!matches!(self.end, End::Http) as usize) * self.wire.text().len()
    }

    /// What it has the node hold of answers it did not read and requests that wait: `holds`, but for
    /// the parts of a frame, which `Node::read` bounds and `FRAME_FLOOR` ends.
    fn unread(&self) -> usize {
        self.holds() - (!matches!(self.end, End::Http) as usize) * self.wire.text().len()
    }

    fn of_client(&self) -> bool {
        !matches!(self.end, End::Peer(_) | End::Dialled(..))
    }
}

/// Has a request begin that is answered one at a time: its turn is while it holds what it is given.
pub type Begins = Box<dyn FnOnce(&mut Node, Arc<()>)>;
/// Looks through the table a piece a turn, for the cell does not wait for it: whether it is done.
pub type Walk = Box<dyn FnMut(&mut Node) -> bool>;
/// Rows that a walk looks at in a turn: some tenths of a millisecond.
pub const PIECE: usize = 1000;

/// Readers' positions, and the events past them, as a scrape counts them: a class's streams
/// together, however many, and each other stream by its group.
#[derive(Default)]
struct Lags {
    next: Option<(String, String)>,
    classes: BTreeMap<String, [u64; 2]>,
    groups: Vec<(String, [u64; 2])>,
}

impl Lags {
    fn new(cfg: &NodeConfig) -> Lags {
        let classes = cfg.streams.keys().filter(|k| k.ends_with('*'));
        Lags {
            classes: classes.map(|k| (k.clone(), [0; 2])).collect(),
            ..Lags::default()
        }
    }

    /// On by about `rows` positions and logs: whether that was all.
    fn step(&mut self, t: &Table, cfg: &NodeConfig, now_ms: u64, rows: usize) -> bool {
        let from = self.next.take();
        let mut left = rows;
        for (k, (p, idx, ms)) in t.positions(from.as_ref()) {
            let (group, stream) = k;
            let logs = t.get(stream).map_or(&[][..], |s| &s.logs);
            let read: HashMap<_, _> = p.1.iter().map(|p| ((p.0, p.1), p.2)).collect();
            let at = |l: &Log| read.get(&(&*l.writer, l.epoch)).copied().unwrap_or(0);
            let lag = (logs.iter()).map(|l| l.next.saturating_sub(at(l).max(l.start)));
            let lag: u64 = lag.sum();
            // (what the config says of a stream goes before its tenant's class)
            let class = match cfg.stream(stream) {
                Some((k, _)) => k.ends_with('*').then(|| k.to_string()),
                None => t.edition.tenant(stream).map(|t| format!("{t}/*")),
            };
            if let Some(k) = class {
                let c = self.classes.entry(k).or_default();
                *c = [c[0] + 1, c[1] + lag];
            } else {
                let of = format!(
                    "{{group=\"{}\",stream=\"{}\"}}",
                    label(group),
                    label(stream)
                );
                (self.groups).push((
                    of,
                    [lag, now_ms.saturating_sub(t.counted(*idx, *ms)) / 1000],
                ));
            }
            left = left.saturating_sub(1 + logs.len() + read.len());
            if left == 0 {
                self.next = Some(k.clone());
                return false;
            }
        }
        true
    }
}

/// The links of a leader that waits for its disk, lent to the thread that says meanwhile that it
/// leads (rule `at_disk`): a process that hangs has none that does.
struct Still {
    since: Instant,
    links: Vec<(usize, Conn, Peer)>,
}

impl Still {
    /// How long it says so: a disk that does not come back is as bad as a dead leader (rule `says`).
    const MOST: Duration = TICK.saturating_mul(crate::core::ELECTION_TICKS as u32);

    fn say(&mut self, now: Instant) {
        if now.saturating_duration_since(self.since) >= Self::MOST {
            return;
        }
        for (_, c, p) in &mut self.links {
            // (the rest of a group goes on its way too. An end that shows here is the loop's to see)
            c.wire.writable = true;
            if c.wire.queued == 0 {
                c.wire.send(Kind::Raft, 0, &p.encode());
            }
            let _ = c.wire.flush();
        }
    }
}

type Lent = parking_lot::Mutex<Option<Still>>;

/// A read for another thread. (`Fn`: run again once a damaged entry is put back)
pub type Run = Box<dyn Fn(&Segs, &Store) -> Result<Got> + Send>;
pub struct Job {
    pub who: Who,
    /// The bytes that its client's `asks` has of it: a view, and the request.
    held: usize,
    /// Of those, the request's.
    size: usize,
    /// `Node::run`, as it was asked: its place in the files is of that run's.
    of: u64,
    pub run: Run,
    /// Its client's, for it is not to be read for one that does not read.
    room: Option<Arc<ConnRoom>>,
    pub by: By,
}

/// By what this node shows something: the lease it had when it looked, and what was deleted by then
/// (rule `its_own` of `CellLease`).
#[derive(Clone, Copy, Debug, Default)]
pub struct By {
    until: u64,
    /// The run of the node's core, the streams emptied, and the tenants that moved.
    seen: (u64, u64, u64),
}

enum Back {
    /// Not read: its client is to read some of its answers first.
    Later(Job),
    Read(Job, Result<Got>),
    Sealed(
        u64,
        Box<SnapHead>,
        Result<(seg::Index, Option<crate::old::Old>)>,
    ),
    Copied(u64, Result<u64>),
    /// A peer's name, looked up.
    Found(u32, Result<std::net::SocketAddr>),
    /// A group is on the disk, or no more will be.
    Wrote,
    /// The first entry of what the archive was given, and the last that it has.
    Stored(u64, Result<crate::archive::Put>),
    /// A scrub came upon it, or is done: who asked for it.
    Rotten(u64, Damaged),
    Scrubbed(u64, (usize, u64), Result<Found>),
    /// What the export asks of the loop.
    Ask(crate::export::Ask),
}

/// A scrub's thread, which ends soon after this goes: it holds the log.
struct Scrubs(Arc<AtomicBool>, Option<std::thread::JoinHandle<()>>);

impl Drop for Scrubs {
    fn drop(&mut self) {
        self.0.store(true, Relaxed);
        // (it writes in files by their names, which may be another node's copies next)
        if let Some(t) = self.1.take() {
            let _ = t.join();
        }
    }
}

/// How long appends and syncs take, in today's node's buckets.
pub struct Times {
    /// By `serve::OUTCOMES`.
    pub append: [Histogram; 4],
    pub fsync: Histogram,
    /// A turn of the loop, less its wait for something to do.
    pub step: Histogram,
}

/// What a turn of the loop does, in order.
const PARTS: [&str; 5] = ["reads", "round", "answers", "disk", "rest"];

/// The longest turn of the last second, by those parts, for the node's log: while a turn lasts the node
/// hears nobody, and if it leads it is heard only as its disk is waited for (rule `at_disk`).
#[derive(Default)]
struct Longest {
    parts: [Duration; PARTS.len()],
    said: Option<Instant>,
}

impl Longest {
    /// A leader that is silent for longer is replaced.
    const LEAST: Duration = TICK.saturating_mul(crate::core::PATIENCE as u32);

    /// A turn is over: what to say of the longest, once a second.
    fn turn(&mut self, now: Instant, parts: [Duration; PARTS.len()]) -> Option<String> {
        let of = |p: &[Duration]| p.iter().sum::<Duration>();
        if of(&parts) > of(&self.parts) {
            self.parts = parts;
        }
        if now - *self.said.get_or_insert(now) < Duration::from_secs(1) {
            return None;
        }
        self.said = Some(now);
        let parts = std::mem::take(&mut self.parts);
        (of(&parts) >= Self::LEAST).then(|| {
            let ms = |d: Duration| d.as_millis();
            let each = PARTS
                .iter()
                .zip(parts)
                .map(|(n, d)| format!("{n} {}", ms(d)));
            let each = each.collect::<Vec<_>>().join(", ");
            format!("a turn of the loop took {} ms: {each}", ms(of(&parts)))
        })
    }
}

impl Default for Times {
    fn default() -> Times {
        let new = || Histogram::new(SECONDS);
        Times {
            append: std::array::from_fn(|_| new()),
            fsync: new(),
            step: new(),
        }
    }
}

#[derive(Default)]
pub struct Count {
    /// append, replicate.
    pub ok: [u64; 2],
    pub frames: [u64; 2],
    /// Requests that are no appends, answered and refused.
    pub asked: [u64; 2],
    /// Feeds opened and refused (`Kind::Subscribe`, `SubscribeMany`).
    pub subscribed: [u64; 2],
    /// Batches refused for what the cell lost (`Refusal::Lost`).
    pub lost: u64,
    pub forwarded: u64,
    pub retentions: u64,
    /// Tries of the archive that failed.
    pub unstored: u64,
    /// Chunks of batches that this node put in the archive.
    pub chunks: u64,
    pub segments: u64,
    pub fsyncs: u64,
    /// By token, as `cfg.tokens`: the us its appends waited for its rate, and those refused.
    pub rated: FxHashMap<Payer, [u64; 2]>,
    /// By who paid, as `rated`: the appends acknowledged and their bytes (`serve`'s `ack`).
    pub traffic: FxHashMap<Payer, [u64; 2]>,
}

/// The node's core, held as an `Option` so a reopen (`Node::again`) drops the old one before
/// opening the new on the same directory: the old holds its lock, which the new takes. (Deref to
/// the core, which is there but across the reopen itself.)
pub struct CoreCell(pub Option<Core<Req>>);

impl std::ops::Deref for CoreCell {
    type Target = Core<Req>;
    fn deref(&self) -> &Core<Req> {
        self.0
            .as_ref()
            .expect("the core is there but across a reopen")
    }
}

impl std::ops::DerefMut for CoreCell {
    fn deref_mut(&mut self) -> &mut Core<Req> {
        self.0
            .as_mut()
            .expect("the core is there but across a reopen")
    }
}

pub struct Node {
    pub cfg: Arc<NodeConfig>,
    /// What it alone has for the edition.
    pub local: Box<dyn crate::edition::Local>,
    tls: Option<Arc<Tls>>,
    core_cfg: Config,
    pub core: CoreCell,
    out: Out<Req>,
    poll: Poll,
    back: (Sender<Back>, Receiver<Back>),
    waker: Arc<Waker>,
    /// Reads, and retries to be told from other batches: a node that was cut off comes back to
    /// hundreds of those, and no reader waits behind them.
    jobs: [Jobs<(Job, Segs, Store)>; 2],
    /// To the thread that writes the log; and since when the disk owes the oldest write, or the last group
    /// it gave.
    writer: Sender<Arc<Writer>>,
    writes: Instant,
    /// None once it is to stop.
    listen: Option<TcpListener>,
    still: Arc<Lent>,
    metrics: Option<TcpListener>,
    pub conns: FxHashMap<usize, Conn>,
    /// Those of `conns` that are metrics'.
    https: usize,
    sealing: Option<std::thread::JoinHandle<()>>,
    /// The archive, and whether a thread is at it.
    pub(crate) archive: Option<Archive>,
    storing: bool,
    /// The archive's packs, which a cold read of a tiered stream is served from (`read::Cold`).
    pub(crate) packs: Option<crate::bucket::Packs>,
    scrubs: Option<Scrubs>,
    next: usize,
    /// Those with bytes to read, or that may have.
    pub ready: Vec<usize>,
    dirty: Vec<usize>,
    pub peers: BTreeMap<u32, String>,
    pub links: BTreeMap<u32, usize>,
    /// The peers whose names are being looked up.
    looking: std::collections::BTreeSet<u32>,
    scratch: Vec<u8>,
    pub frames: FxHashMap<u64, Frame1>,
    /// The bytes decompressed in this turn.
    pub inflated: usize,
    /// Those with no hello yet, and where they are from, the oldest first.
    strangers: Strangers,
    /// What it holds for all clients at the most (`budget`).
    all_out: usize,
    /// Of it, what the frames that clients have begun hold (`reserve`), and who waits for room, in order.
    reserved: usize,
    waiters: VecDeque<usize>,
    /// When the frames' due times were last moved for what the node did not read (`defer_frames`).
    deferred_at: Instant,
    /// More may have come than was accepted: to the listener, and to the metrics'.
    comes: [bool; 2],
    /// Appends applied, and not on all the disks their clients asked for.
    pub pend: Vec<Pend>,
    /// Deletes applied here, and their answers, till every member that may show the stream applied them
    /// too (`answer_deletes`).
    pub deleting: Vec<crate::serve::Deleting>,
    pub parked: BTreeMap<u64, Parked>,
    /// The forks it runs, and those that wait for one.
    pub forks: crate::serve::Forks,
    /// Some of those wait for a barrier that is to be asked (`ask`).
    asks: bool,
    /// The bytes of answers made in this turn: past `CONN_OUT` the rest wait for the next, for it is
    /// between turns that a client reads, or is seen not to (`shed`).
    pub made: usize,
    /// The bytes of the client's request that is being served: what waits of it takes as much.
    pub size: usize,
    /// It applied all that was committed when it asked the leader, once since it started: what it
    /// showed before then it shows again (rule `first_barrier`).
    pub caught: bool,
    /// None once the start applied what was committed when it began.
    replay: Option<Replay>,
    pub feeds: FxHashMap<u64, Feed>,
    /// What a key opens, as it was last looked up: at which entry applied, and when.
    pub scope: std::cell::RefCell<Option<Opened>>,
    pub by_row: FxHashMap<u32, BTreeSet<u64>>,
    /// Feeds that read what they have not sent from the log.
    pub behind: Vec<u64>,
    /// Jobs whose entry did not read, till a peer's is put in its place.
    damaged: Vec<(Job, Damaged, Instant)>,
    pub next_id: u64,
    /// The rates counted here, by `rate_key` (`rated`).
    pub rates: FxHashMap<String, Limiter>,
    /// Appends whose token's rate the leader was asked about, by tag, and those that wait for
    /// their turn.
    pub asked: BTreeMap<u64, Rated>,
    pub waits: BTreeMap<(Instant, u64), Rated>,
    /// By token, when the last of those has its turn.
    pub turns: FxHashMap<Payer, Instant>,
    /// Looks through the table that go on, the first of them in this turn.
    pub walks: VecDeque<Walk>,
    /// Shared with the one `Control::Stored` that is being answered, and those that wait for it.
    pub stored: Arc<()>,
    /// And with each look at whether a batch is the one that is stored in its place.
    pub looks: Arc<()>,
    pub stores: VecDeque<Begins>,
    /// So of the one list of streams, and of those that wait: whose, and what is held of each.
    pub listed: Arc<()>,
    pub lists: VecDeque<(usize, usize, Begins)>,
    /// Each of the first of those waits for its client to read: looked at again after a tick.
    pub halted: bool,
    /// When it was last said of a node that is away why it is not reached.
    why: HashMap<u32, Instant>,
    started: Instant,
    pub inflight: usize,
    pub now_ms: u64,
    /// `clock::mono`, by which a request's time runs out: the wall clock may step.
    pub mono: u64,
    /// When this node last knew who leads, or started.
    knew: u64,
    clocks: Clocks,
    pub now: Instant,
    pub count: Count,
    pub times: Times,
    longest: Longest,
    /// This turn's parts so far, and when the last of them ended.
    parts: ([Duration; PARTS.len()], Instant),
    /// The clients that were read.
    read_last: Round,
    /// (tests: who was closed, and why, for the test that finds a connection gone to say so)
    #[cfg(test)]
    pub(crate) closed: Vec<(usize, String)>,
    pub looked: bool,
    /// When this node knew of a leader last.
    pub led_at: Instant,
    /// The log has room for few segments more: clients' writes are refused, and what the cell
    /// writes itself (a new leader's entry, retention) still goes in.
    pub no_room: bool,
    /// The bytes free on the data directory's volume, if that says.
    room_of: Room,
    free: Option<u64>,
    /// Whether clients' writes were taken when it last said so, and how many were refused: for want of a
    /// disk's room, and of the log's.
    taking: bool,
    pub refused: [u64; 2],
    /// `Marks::changes` as the feeds were last looked at.
    pub marks: u64,
    /// When it last said that an append asks for more copies than there are.
    pub many_at: Option<Instant>,
    /// By the number of a share: how often a write was refused as past it, and when that was last said.
    pub full: BTreeMap<u64, (u64, Instant)>,
    gone: u64,
    /// Which run of the core this is: what other threads did for one before is none of its.
    pub run: u64,
    copying: bool,
    /// What it said last that the others are told at once (`Core::news`).
    said: [bool; 5],
    /// It said that a copy of a peer's files does not fit.
    cramped: bool,
    /// Who led last, and in which term.
    pub led: (Option<u32>, u64),
    /// The table export, on a thread of its own.
    export: Option<crate::export::Export>,
    /// Jobs that other threads have.
    away: usize,
    /// It stops once it answered what it took.
    pub leaving: bool,
}

/// What a frame claims, of the bytes `text` it has begun with, if it is more than a page's request:
/// what is reserved of the node's bound, whole, before the rest of it is read.
fn big_claim(text: &[u8]) -> Option<usize> {
    let claim = (text.first_chunk::<4>()).map(|b| u32::from_le_bytes(*b) as usize);
    // (one past what a frame may be is refused when it is taken, and holds nothing)
    claim.filter(|&n| (MAX_HELLO + 1..=MAX_FRAME_BYTES).contains(&n))
}

/// Whether a frame of `want` bytes fits where `reserved` is held of `out`: one that is alone always does,
/// for a frame the most it may be is no more than the bound.
fn fits(reserved: usize, want: usize, out: usize) -> bool {
    reserved == 0 || reserved + want <= out
}

/// When a frame of `claim` bytes, let in at `now`, is due.
fn due_at(now: Instant, claim: usize) -> Instant {
    now + FRAME_FLOOR + Duration::from_secs((claim / FRAME_RATE) as u64)
}

/// Whether a connection that is `end`, last heard at `heard`, whose frame is `due`, is to be closed.
fn silent(end: &End, heard: Instant, due: Option<Instant>, now: Instant) -> bool {
    match end {
        End::New(at) | End::Asked(at, _) | End::Dialled(_, at) => {
            now - *at > Duration::from_secs(5)
        }
        End::Http => now - heard > Duration::from_secs(5),
        End::Peer(_) => now - heard > Duration::from_secs(3),
        _ => due.is_some_and(|at| now > at),
    }
}

pub fn say(what: std::fmt::Arguments) {
    eprintln!("{} {what}", leader0_wire::cursor::now_ms());
}
macro_rules! say { ($($t:tt)*) => { say(format_args!($($t)*)) } }

/// A name that a test's name server never answers for, soon.
#[cfg(test)]
const NEVER: &str = "never.test";
/// (tests: what the nodes closed or stopped taking, by the address they serve, for a test whose client
/// was reset to say by what: `model_node`'s `To::greeted`)
#[cfg(test)]
pub(crate) static CLOSES: std::sync::Mutex<Vec<(Option<std::net::SocketAddr>, String)>> =
    std::sync::Mutex::new(Vec::new());

/// How often it was asked for.
#[cfg(test)]
static ASKED: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

/// Starts the node's thread `name`: every thread a node starts goes through here, so that a test
/// can have the system refuse one (`REFUSED`), as one that ran out of threads does.
fn spawn_named<T: Send + 'static>(
    name: &str,
    f: impl FnOnce() -> T + Send + 'static,
) -> io::Result<std::thread::JoinHandle<T>> {
    #[cfg(test)]
    if REFUSED.with(|r| {
        r.borrow()
            .as_ref()
            .is_some_and(|r| r.lock().contains(&name))
    }) {
        return Err(io::Error::other(format!(
            "no thread {name:?}: a test refuses it"
        )));
    }
    std::thread::Builder::new().name(name.into()).spawn(f)
}

#[cfg(test)]
thread_local! {
    /// The names of the threads that `spawn_named` refuses to the node whose loop is on this
    /// thread, as its test sets them while it runs.
    pub static REFUSED: std::cell::RefCell<Option<Arc<parking_lot::Mutex<Vec<&'static str>>>>> =
        const { std::cell::RefCell::new(None) };
}

fn resolve(addr: &str) -> Result<std::net::SocketAddr> {
    let a = addr.split_once("://").map_or(addr, |x| x.1);
    #[cfg(test)]
    if a.starts_with(NEVER) {
        ASKED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        std::thread::sleep(Duration::from_secs(8));
    }
    a.to_socket_addrs()?
        .next()
        .with_context(|| format!("{addr} is no address"))
}

/// Whether to accept again after `e`.
fn goes_on(e: &io::Error) -> bool {
    if !matches!(
        e.kind(),
        io::ErrorKind::Interrupted | io::ErrorKind::WouldBlock
    ) {
        say!("accept: {e}");
    }
    e.kind() == io::ErrorKind::Interrupted
}

fn hello(cfg: &NodeConfig, incarnation: Option<u64>) -> Bytes {
    let h = Hello {
        token: cfg.peer_token.clone().unwrap_or(cfg.token.clone()),
        node_id: Some(cfg.id),
        incarnation,
        protocol: Some(PEER_PROTOCOL),
    };
    serde_json::to_vec(&h).expect("JSON").into()
}

/// Holds the node's directory, once whoever held it (its own run before) lets go.
fn hold(dir: &Path, patience: Duration) -> Result<File> {
    let until = now() + patience;
    loop {
        match crate::core::lock(dir) {
            Err(e) if matches!(e.downcast_ref(), Some(leader0_storage::Error::Locked(_))) => {
                if now() >= until {
                    bail!("another node holds this data directory: {e:#}");
                }
                std::thread::sleep(Duration::from_millis(20));
            }
            r => return r,
        }
    }
}

/// Opens the node's files (`hold`).
fn open(cfg: &Config, patience: Duration) -> Result<Core<Req>> {
    let held = hold(&cfg.dir, patience)?;
    Core::open_held(cfg.clone(), rand::random(), held, &Recovery::default())
}

/// The log's entries that a start applies again, past its snapshot: what `/health` and the log
/// say of them till they are.
struct Replay {
    from: u64,
    to: u64,
    rec: Arc<Recovery>,
    /// Its drop ends the thread that says how far it is.
    _ticks: Sender<()>,
}

/// Says every `every` how far `rec` is, till the sender is dropped.
fn report(rec: Arc<Recovery>, every: Duration) -> Sender<()> {
    let (stop, ticks) = channel::<()>();
    std::thread::spawn(move || {
        let mut last = None;
        while !every.is_zero() && ticks.recv_timeout(every) == Err(RecvTimeoutError::Timeout) {
            rec.log(&mut last);
        }
    });
    stop
}

/// As the metrics' format has a label's value.
fn label(s: &str) -> String {
    let s = s.replace('\\', "\\\\").replace('"', "\\\"");
    s.replace('\n', "\\n")
}

/// What each stream, or class of them, keeps: its newest bytes, and none past its age or the
/// node's. One that says neither has what the log has, whatever its class does. An extents class
/// keeps all of it, for ever: its events are each stored as what it adds to those before it, so
/// no part of a stream is of use without the rest (docs/ARCHITECTURE.md, "Not built yet").
fn keeps(cfg: &NodeConfig) -> BTreeMap<String, Option<(u64, Option<u64>)>> {
    let cap = cfg.retention_bytes.unwrap_or(u64::MAX);
    let keep = |s: &StreamConfig| {
        if s.extents {
            return Some((u64::MAX, None));
        }
        let ages = [s.retention_ms, cfg.retention_ms];
        let says = s.retention_bytes.is_some() || s.retention_ms.is_some();
        let most = s.retention_bytes.unwrap_or(cap);
        says.then(|| (most, ages.into_iter().flatten().min()))
    };
    let all = cfg.streams.iter().map(|(k, s)| (k.clone(), keep(s)));
    let all: BTreeMap<_, _> = all.collect();
    match all.values().all(Option::is_none) {
        true => BTreeMap::new(),
        false => all,
    }
}

/// What the archive keeps of each tiered class, or stream, for how long (`remote_retention_ms`): one that
/// does not say is kept there for good.
fn remotes(cfg: &NodeConfig) -> BTreeMap<String, u64> {
    let ms = |(k, s): (&String, &StreamConfig)| Some((k.clone(), s.remote_retention_ms?));
    cfg.streams
        .iter()
        .filter(|s| s.1.tier)
        .filter_map(ms)
        .collect()
}

/// What this build has none of, refused before anything is written.
fn check(cfg: &NodeConfig) -> Result<()> {
    tls::check(cfg)?;
    crate::export::check(cfg)?;
    ensure!(cfg.peers.len() <= 2, "a cell is of three nodes at most");
    let least = crate::edition::LEAST_SEGMENT;
    ensure!(
        cfg.segment_size >= least || !crate::edition::is_set(),
        "segment_size is under {least} bytes"
    );
    // (what is refused by name is the config file's, `config::CellConfig`: here, what it cannot say)
    let mut domains: Vec<&String> = (cfg.peers.iter().map(|p| &p.domain))
        .chain([&cfg.domain])
        .collect();
    domains.sort_unstable();
    ensure!(
        domains.windows(2).all(|w| w[0] != w[1]),
        "two nodes of the cell share a failure domain (domain)"
    );
    let edition = crate::edition::is_set();
    ensure!(
        !cfg.audit || edition,
        "audit: an edition's, and this build has none"
    );
    ensure!(
        cfg.entitlement.is_none() || edition,
        "entitlement: an edition's, and this build has none"
    );
    // (a class's own age is a shorter one: `keeps`)
    ensure!(
        (cfg.retention_ms).is_some_and(|ms| (1..=36_500 * 86_400_000).contains(&ms)),
        "every stream has an age limit: say it in retention_ms, in milliseconds (7 days are \
         604800000, and 36500 days the most). `streams` gives some of them a shorter one"
    );
    if let Some((k, _)) = (cfg.streams.iter()).find(|(_, s)| s.retention_ms == Some(0)) {
        bail!(
            "streams.{k}.retention_ms is 0, which keeps nothing: leave it out for the node's age"
        );
    }
    for (k, s) in cfg.streams.iter().filter(|(_, s)| s.extents) {
        let kept = "an extents class is kept whole, till it is deleted";
        ensure!(
            s.retention_ms.is_none(),
            "streams.{k}.retention_ms: {kept}, never trimmed: leave it out"
        );
        ensure!(
            s.retention_bytes.is_none(),
            "streams.{k}.retention_bytes: {kept}, never trimmed: leave it out"
        );
        ensure!(
            !s.owned,
            "streams.{k}.owned: an extents class takes no owner"
        );
        ensure!(
            cfg.retention_bytes.is_none(),
            "retention_bytes: the node's cap would cut streams.{k}, an extents class, which is \
             kept whole; leave it out"
        );
    }
    // (issue #497, T: a tiered class is kept in the archive past its age on the disk)
    for (k, s) in cfg.streams.iter().filter(|(_, s)| s.tier) {
        ensure!(
            !s.extents,
            "streams.{k}: an extents class is kept whole on the disk, and not tiered"
        );
        ensure!(
            !s.owned,
            "streams.{k}.owned: a tiered class takes no owner (its checkpoint is to stay on the disk)"
        );
        ensure!(
            cfg.object_store.is_some(),
            "streams.{k}.tier: a tiered class is kept in the object store past its age on the \
             disk, and the node has no object_store"
        );
    }
    if let Some((k, _)) =
        (cfg.streams.iter()).find(|(_, s)| s.remote_retention_ms.is_some() && !s.tier)
    {
        bail!(
            "streams.{k}.remote_retention_ms is how long the object store keeps a tiered class: \
             say tier: true, or leave it out"
        );
    }
    say!(
        "a deleted stream's bytes leave the disk as the log's oldest segments do, not within \
         delete_within_ms"
    );
    // (no segment is filled to its end, and the list stops writes before it is full: rule `listed`)
    let more = NodeConfig {
        retention_bytes: cfg.retention_bytes.map(|c| c.saturating_add(c / 8)),
        ..cfg.clone()
    };
    if let Some(w) = more.segments_warning() {
        say!("with an eighth more for what segments leave unused, {w}");
    }
    if cfg.require_encrypted_volume {
        // (where the directory will be, before anything is written there)
        let at = cfg.data_dir.ancestors().find(|p| p.exists());
        let at = at.context("no data_dir")?;
        ensure!(
            leader0_export::disk::encrypted_volume(Path::new("/sys"), at)?,
            "data_dir {} is not on an encrypted volume (no dm-crypt device below it), and \
             require_encrypted_volume is set",
            cfg.data_dir.display()
        );
    }
    // a config that would not confine a token fails closed, as today's node has it
    ensure!(!cfg.token.is_empty(), "the token is empty");
    let peers = cfg.peer_token.as_ref();
    ensure!(
        peers.is_none_or(|p| !p.is_empty() && *p != cfg.token),
        "the peers' token is empty or the clients' token"
    );
    ensure!(
        cfg.peers.is_empty() || peers.is_some(),
        "a cell of several needs a peers' token (peer_token): the clients' token would make a peer, \
         which is given the whole log"
    );
    ensure!(
        cfg.tokens.is_empty() || peers.is_some(),
        "scoped tokens need a peers' token (peer_token): the unscoped token would make a peer"
    );
    let mut all: Vec<&String> = peers.into_iter().chain([&cfg.token]).collect();
    for t in &cfg.tokens {
        ensure!(!t.token.is_empty(), "a scoped token is empty");
        ensure!(!all.contains(&&t.token), "a scoped token is given twice");
        ensure!(
            !t.prefixes.iter().any(|p| p.is_empty()),
            "a scoped token's prefix is empty: that is every stream (the unscoped token's)"
        );
        ensure!(
            !(t.prefixes.iter()).any(|p| leader0_wire::keys::reaches_ledger(p)),
            "a scoped token's prefix reaches the usage ledgers ({})",
            leader0_wire::keys::LEDGER
        );
        ensure!(
            t.append_bytes_per_s != Some(0),
            "a scoped token's append rate is 0: a token that may not write has `write` false"
        );
        all.push(&t.token);
    }
    let nodes = cfg.peers.len() + 1;
    ensure!(
        cfg.target_copies as usize <= nodes,
        "target_copies {} of {nodes} nodes",
        cfg.target_copies
    );
    Ok(())
}

/// How long a batch or a position waits at a node that is `alone`: an election and one more. Not less, for a
/// client counts its attempts.
const ALONE_MS: u64 = 2 * crate::core::ELECTION_TICKS as u64 * crate::core::TICK_MS;

/// As much as the leader has in hand before clients wait (`full`).
const IN_HAND: usize = 64 << 20;

/// The most of `tail_cache_bytes` that is taken, in bytes of entries: what holds them takes as much
/// again, or several times that for small ones. An entry is read back once a majority has it, to be
/// applied: with less than what is in hand kept, that read is of the files, with a CRC and a copy.
const TAIL: usize = IN_HAND;

fn core_cfg(cfg: &NodeConfig, shares: Shares) -> Result<Config> {
    let mut nodes: Vec<u32> = cfg.peers.iter().map(|p| p.id).chain([cfg.id]).collect();
    nodes.sort_unstable();
    nodes.dedup();
    ensure!(nodes.len() == cfg.peers.len() + 1, "two nodes of one id");
    Ok(Config {
        node: cfg.id,
        nodes,
        dir: cfg.data_dir.clone(),
        log: leader0_storage::Config {
            segment_size: cfg.segment_size,
            dir: cfg.data_dir.join(LOG),
            tail_cache_bytes: cfg.tail_cache_bytes.min(TAIL),
            // (zeros make each sync cheaper, and are all that is written once more. But they are written ahead at
            // 64 MiB/s at the most: a cell that takes more has the thread of its log write whole segments)
            fallocate_spares: cfg.fallocate_spares.unwrap_or(true),
            ..cfg.storage()
        },
        segment: (1 << 19, cfg.segment_size),
        retention_bytes: cfg.retention_bytes,
        retention_ms: cfg.retention_ms,
        keeps: keeps(cfg),
        remotes: remotes(cfg),
        archive: None,
        shares: Arc::new(shares),
        retention_interval_ms: cfg.retention_interval_ms,
        waits_ms: cfg.rpc_timeout_ms,
        dedup: cfg.dedup_window_ms.map(|ms| Window {
            ms,
            each: cfg.dedup_max_entries,
            all: cfg.dedup_max_total_entries,
        }),
        max_writer_logs_per_stream: cfg.max_writer_logs_per_stream,
    })
}

/// Makes the stopped node of `cfg` a cell's one member (`core::form_alone`), and returns the end
/// of its log.
pub fn form(cfg: NodeConfig, shares: Shares) -> Result<u64> {
    check(&cfg)?;
    // (rule `asks_first`: with one more disk the cell has its majority. A blank one says so too:
    // it is started after)
    for p in &cfg.peers {
        let Ok(at) = resolve(&p.addr) else {
            say!("node {} has no address any more: {}", p.id, p.addr);
            continue;
        };
        let there = std::net::TcpStream::connect_timeout(&at, Duration::from_secs(2));
        ensure!(
            there.is_err(),
            "node {} answers at {at}: stop every other node of the cell first, and give this \
             command only if their disks are lost",
            p.id
        );
    }
    leader0_wire::serve::private_dir(&cfg.data_dir)?;
    // (a writer's epoch is its clock when it began, in ns, which may be ahead by some)
    let epoch = (wall() + 24 * 3_600_000).saturating_mul(1_000_000);
    crate::core::form_alone(&core_cfg(&cfg, shares)?, rand::random(), epoch)
}

/// Opens the stopped node's files as a start would, and serves nothing: what an operator asks a
/// new build of its own release (`leader0-node check`) before it stops the old one. Returns the
/// entry of the snapshot and the last of the log. (It does not apply the entries past the
/// snapshot: a change of what one means has another `SPEAKS` or file magic, and one in how
/// `apply` treats it, with no number, is not detected.)
pub fn verify(cfg: NodeConfig, shares: Shares) -> Result<(u64, u64)> {
    check(&cfg)?;
    cfg.tls.as_ref().map(Tls::open).transpose()?;
    ensure!(
        cfg.data_dir.join("cell.json").exists(),
        "{} holds no node of a cell",
        cfg.data_dir.display()
    );
    let c = open(&core_cfg(&cfg, shares)?, Duration::ZERO)?;
    Ok((c.applied, c.wal.store.last()))
}

/// The bytes free where a node's files are, if that is known.
pub type Room = Arc<dyn Fn() -> Option<u64> + Send + Sync>;

/// Whether a node is to stop.
#[derive(Clone, Copy, PartialEq)]
pub enum Stop {
    No,
    /// Once it answered what it took (`Node::leave`).
    Drained,
    #[cfg(test)]
    Now,
}

/// How old a segment gets with an archive, in ms, and the archive.
pub type Archived = Option<(u64, Archive)>;

/// Runs a node till its storage fails, and returns how (nothing acknowledged is lost: it starts
/// again, and recovers); or till `stop` says so.
pub fn run(
    cfg: NodeConfig,
    shares: Shares,
    mut stop: impl FnMut() -> Stop,
    room: Room,
    archive: Archived,
) -> Result<Option<anyhow::Error>> {
    check(&cfg)?;
    let mut n = Node::new(cfg, shares, room, archive)?;
    // (a test's node has no limit of its own: the bound its scenarios know)
    n.size_to(cgroup_limit().filter(|_| !cfg!(test)));
    let failed = loop {
        match stop() {
            Stop::No => {}
            // (it goes on as it was while a new disk is taken in, which may copy this one's files)
            Stop::Drained if n.leaving || !n.core.changing() => n.leave(),
            Stop::Drained => {}
            #[cfg(test)]
            Stop::Now => break None,
        }
        if n.leaving && n.left() {
            say!("drained: it stops");
            break None;
        }
        if let Err(e) = n.turn() {
            break Some(e);
        }
    };
    if let Some(t) = n.sealing.take() {
        let _ = t.join();
    }
    Ok(failed)
}

/// Where `ip` is, as one that floods is counted: a machine has a whole /64 of IPv6.
fn net(ip: IpAddr) -> IpAddr {
    match ip.to_canonical() {
        IpAddr::V6(a) => IpAddr::V6((a.to_bits() >> 64 << 64).into()),
        a => a,
    }
}

/// Those that have yet to say who they are, and where each is from (`net`).
#[derive(Default)]
struct Strangers {
    /// The oldest first.
    all: VecDeque<(usize, IpAddr)>,
    of: FxHashMap<IpAddr, usize>,
    /// From where the last was that had a signature.
    signed: Option<IpAddr>,
}

impl Strangers {
    fn come(&mut self, t: usize, from: IpAddr) {
        self.all.push_back((t, from));
        *self.of.entry(from).or_default() += 1;
    }

    fn leave(&mut self, t: usize) {
        let at = self.all.binary_search_by_key(&t, |s| s.0);
        let Some((_, from)) = at.ok().and_then(|at| self.all.remove(at)) else {
            return;
        };
        if let Some(n) = self.of.get_mut(&from) {
            *n -= 1;
            if *n == 0 {
                self.of.remove(&from);
            }
        }
    }

    /// Of `ready`, the oldest first, those that go on in this turn: from each address in turn, so that who has
    /// many keeps no other waiting.
    fn signs(&mut self, ready: impl Iterator<Item = usize>) -> Vec<usize> {
        let mut of = BTreeMap::<IpAddr, VecDeque<usize>>::new();
        for t in ready {
            if let Ok(at) = self.all.binary_search_by_key(&t, |s| s.0) {
                of.entry(self.all[at].1).or_default().push_back(t);
            }
        }
        let mut signs = vec![];
        while signs.len() < SHAKES {
            let next = |last| of.range((Excluded(last), Unbounded)).next();
            let next = self.signed.and_then(next).or(of.first_key_value());
            let Some(from) = next.map(|n| *n.0) else {
                break;
            };
            self.signed = Some(from);
            match of.get_mut(&from).and_then(|all| all.pop_front()) {
                Some(t) => signs.push(t),
                None => _ = of.remove(&from),
            }
        }
        signs
    }

    /// Of more than `most`, the one to close: the oldest from where most are from, so that one address keeps out
    /// nobody but itself, and many of them keep no one out who says who it is at once.
    fn crowding(&self, most: usize) -> Option<usize> {
        let of = self.of.values().max().filter(|_| self.all.len() > most)?;
        self.all.iter().find(|s| self.of[&s.1] == *of).map(|s| s.0)
    }
}

/// Whose turn it is of some that share what a turn of the loop has.
#[derive(Default)]
struct Round {
    last: usize,
    /// The last of this round: those that come meanwhile are of the next, or ever new ones would keep the others
    /// waiting.
    to: usize,
}

impl Round {
    /// Puts those `ready`, in order, in the order of their turns.
    fn next(&mut self, ready: &mut [usize]) {
        if self.last >= self.to {
            (self.last, self.to) = (0, ready.last().copied().unwrap_or(0));
        }
        let next = ready.partition_point(|&t| t <= self.last);
        ready.rotate_left(next);
    }
}

/// What a thread does for the loop, which waits to hear of it: a panic is its error.
fn caught<T>(f: impl FnOnce() -> Result<T>) -> Result<T> {
    let got = std::panic::catch_unwind(std::panic::AssertUnwindSafe(f));
    got.unwrap_or_else(|_| Err(anyhow::anyhow!("it panicked: the node's log says where")))
}

/// What a lookup of peer `n`'s name says: a panic in it is a lookup that failed, for the loop
/// waits for the peer's answer (`dial`) and dials it again once it has one.
fn looked_up(n: u32, f: impl FnOnce() -> Result<std::net::SocketAddr>) -> Back {
    Back::Found(n, caught(f))
}

/// The answer of what was asked of the files before (`Node::again`).
fn over() -> anyhow::Error {
    anyhow::anyhow!("this node starts over: ask again")
}

impl Node {
    /// It takes no connection and no request more, and hands the lead over: at once, for a client
    /// that does not read its answers may hold up this node, and not the cell's writes.
    fn leave(&mut self) {
        if std::mem::replace(&mut self.leaving, true) {
            return;
        }
        say!("it is to stop: it answers what it took, and takes no more");
        #[cfg(test)]
        CLOSES
            .lock()
            .unwrap()
            .push((self.cfg.listen_tcp, "it takes no connection more".into()));
        // (closed: who connects now is refused at once, and goes to another node)
        (self.listen, self.metrics) = (None, None);
        for f in self.feeds.keys().copied().collect::<Vec<_>>() {
            self.unfeed(f);
        }
    }

    /// Whether all it took is answered, and another leads if one can. Once nothing is asked still, the
    /// clients that have their answers are told that it is the end, and it waits for theirs: a
    /// connection closed with something unread takes back what was sent and is on its way.
    pub fn left(&mut self) -> bool {
        let leads = self.core.hand_over();
        // (nor does it leave a write to the end of its process)
        if leads || self.asked_still() + self.core.waits().0 > 0 || self.core.syncing() {
            return false;
        }
        let client = |c: &Conn| !matches!(c.end, End::Peer(_) | End::Dialled(..));
        let (mut left, mut ended) = (true, vec![]);
        for (&t, c) in self.conns.iter_mut().filter(|c| client(c.1)) {
            left = false;
            if c.wire.queued == 0 && c.ended.is_none() {
                c.wire.end();
                c.ended = Some(self.now);
            }
            if let Some(at) = c.ended
                && (c.wire.gone(&mut self.scratch) || self.now - at > LINGER)
            {
                ended.push(t);
            }
        }
        ended.into_iter().for_each(|t| self.close(t, "it stops"));
        left
    }

    /// What clients asked that is not answered yet, and that a node which stops waits for.
    fn asked_still(&self) -> usize {
        let asked = self.away + self.damaged.len() + self.frames.len();
        // (this node's own question to the leader is no client's, and has no end where none leads. Who
        // reads nothing is not waited for, before the others are let go)
        let full = |p: &Parked| self.conns.get(&p.to.0).is_some_and(Conn::full);
        let theirs = |p: &&Parked| !matches!(p.ask, Ask::Start) && !full(p);
        asked
            + self.parked.values().filter(theirs).count()
            + self.walks.len()
            + self.stores.len()
            + self.lists.len()
            + self.asked.len()
            + self.waits.len()
            + self.deleting.len()
    }

    /// Has the node hold at most what `budget` says of the memory it may use.
    fn size_to(&mut self, limit: Option<u64>) {
        self.all_out = budget(limit);
    }

    fn new(cfg: NodeConfig, shares: Shares, room_of: Room, archive: Archived) -> Result<Node> {
        // (`object_store` is a field of the cell's config: the node reads the archive's settings
        // from it, and the caller does not take it out. A test gives the archive itself. What the
        // config asks for that this build has not is refused before anything is written.)
        let archive = match (archive, &cfg.object_store) {
            (some @ Some(_), _) => some,
            (None, Some(s)) => Some((s.interval_ms, crate::bucket::archive(s)?)),
            (None, None) => None,
        };
        let packs = cfg.object_store.as_ref().map(crate::bucket::packs_of);
        let packs = packs.transpose()?;
        let tls = cfg.tls.as_ref().map(Tls::open).transpose()?.map(Arc::new);
        let local = crate::edition::open(&cfg)?;
        leader0_wire::serve::private_dir(&cfg.data_dir)?;
        let mut core_cfg = core_cfg(&cfg, shares)?;
        core_cfg.archive = archive.as_ref().map(|a| a.0);
        // (the directory is held from here on, and no port before it is)
        let held = hold(&core_cfg.dir, Duration::from_secs(1))?;
        let rec = Arc::<Recovery>::default();
        let ticks = report(rec.clone(), Duration::from_millis(cfg.recovery_progress_ms));
        // (the metrics port answers from here on: a node that recovers is alive, and not ready)
        let early = cfg
            .listen_metrics
            .map(|a| Recovering::listen(a, rec.clone()));
        let early = early.transpose()?;
        let core = Core::open_held(core_cfg.clone(), rand::random(), held, &rec)?;
        let committed = raft::Storage::initial_state(&core.wal.store)?
            .hard_state
            .commit;
        rec.phase(
            "log replay",
            "entries",
            committed.saturating_sub(core.applied),
        );
        let replay = Some(Replay {
            from: core.applied,
            to: committed,
            rec,
            _ticks: ticks,
        });
        let export = crate::export::open(&cfg)?;
        let cut = core.wal.stats();
        if cut.recovery_truncated_bytes > 0 {
            say!(
                "recovery truncated the end of the log: {} bytes",
                cut.recovery_truncated_bytes
            );
        }
        if room_of().is_none() {
            say!(
                "the data directory's volume says no size: its size is not known, so no write is refused when it is nearly full"
            );
        }
        let poll = Poll::new()?;
        let addr = cfg.listen_tcp.context("no listen_tcp")?;
        let mut listen = TcpListener::bind(addr).with_context(|| format!("listen on {addr}"))?;
        (poll.registry()).register(&mut listen, LISTEN, Interest::READABLE)?;
        let mut metrics = early.map(|e| TcpListener::from_std(e.stop()));
        if let Some(l) = &mut metrics {
            poll.registry().register(l, METRICS, Interest::READABLE)?;
        }
        let waker = Arc::new(Waker::new(poll.registry(), WAKE)?);
        let back = channel();
        let jobs = [Jobs::<(Job, Segs, Store)>::new(), Jobs::new()];
        let mut threads = vec![("same", jobs[1].taker())];
        threads.extend((0..READERS).map(|_| ("read", jobs[0].taker())));
        for (name, take) in threads {
            let (tx, waker) = (back.0.clone(), waker.clone());
            spawn_named(name, move || {
                let run = |(job, segs, store): (Job, Segs, Store)| {
                    let back = match &job.room {
                        Some(r) if r.full() => Back::Later(job),
                        r => {
                            let got = caught(|| (job.run)(&segs, &store));
                            if let (Some(r), Ok(g)) = (r, &got) {
                                r.made.fetch_add(g.len(), Relaxed);
                            }
                            Back::Read(job, got)
                        }
                    };
                    let _ = tx.send(back);
                    let _ = waker.wake();
                };
                while take.take(run) {}
            })?;
        }
        let (writer, take) = channel::<Arc<Writer>>();
        let (tx, wakes) = (back.0.clone(), waker.clone());
        spawn_named("log", move || {
            for w in take {
                while {
                    crate::panics::fault(|| "wal".into());
                    w.write()
                } {
                    let _ = tx.send(Back::Wrote);
                    let _ = wakes.wake();
                }
                // (one that failed is the loop's to hear of)
                let _ = wakes.wake();
            }
        })?;
        let still = Arc::new(Lent::default());
        let lent = Arc::downgrade(&still);
        spawn_named("still", move || {
            while let Some(l) = lent.upgrade() {
                l.lock().iter_mut().for_each(|s| s.say(now()));
                drop(l);
                std::thread::sleep(TICK);
            }
        })?;
        say!("node {} serves on {addr}", cfg.id);
        for t in cfg.tokens.iter().filter(|t| t.write) {
            if t.append_bytes_per_s.is_none() {
                say!(
                    "the token of {:?} has no append_bytes_per_s: what it writes can fill the log, \
                     and have the oldest data of every stream dropped",
                    t.prefixes
                );
            }
        }
        let cfg = Arc::new(cfg);
        let export = export
            .map(|x| {
                let (tx, waker) = (back.0.clone(), waker.clone());
                let post = move |a| tx.send(Back::Ask(a)).is_ok() && waker.wake().is_ok();
                crate::export::Export::start(x, cfg.clone(), Box::new(post), local.tables())
            })
            .transpose()?;
        Ok(Node {
            export,
            local,
            peers: (cfg.peers.iter()).map(|p| (p.id, p.addr.clone())).collect(),
            led_at: now(),
            looked: cfg.peers.is_empty(),
            cfg,
            tls,
            core_cfg,
            core: CoreCell(Some(core)),
            out: Out::default(),
            poll,
            back,
            waker,
            jobs,
            writer,
            writes: now(),
            listen: Some(listen),
            still,
            metrics,
            conns: FxHashMap::default(),
            https: 0,
            sealing: None,
            archive: archive.map(|a| a.1),
            storing: false,
            packs,
            scrubs: None,
            next: 16,
            ready: vec![],
            dirty: vec![],
            links: BTreeMap::new(),
            looking: Default::default(),
            scratch: vec![0; 1 << 20],
            frames: FxHashMap::default(),
            inflated: 0,
            strangers: Strangers::default(),
            all_out: ALL_OUT,
            reserved: 0,
            waiters: VecDeque::new(),
            deferred_at: now(),
            comes: [false; 2],
            pend: vec![],
            deleting: vec![],
            parked: BTreeMap::new(),
            forks: Default::default(),
            asks: false,
            made: 0,
            size: 0,
            caught: false,
            replay,
            feeds: FxHashMap::default(),
            scope: Default::default(),
            by_row: FxHashMap::default(),
            behind: vec![],
            damaged: vec![],
            next_id: 1,
            rates: FxHashMap::default(),
            asked: BTreeMap::new(),
            turns: FxHashMap::default(),
            waits: BTreeMap::new(),
            walks: VecDeque::new(),
            stored: Arc::new(()),
            looks: Arc::default(),
            stores: VecDeque::new(),
            listed: Arc::default(),
            lists: VecDeque::new(),
            halted: false,
            why: HashMap::new(),
            started: now(),
            inflight: 0,
            marks: 0,
            now_ms: wall(),
            mono: crate::clock::mono(),
            knew: crate::clock::mono(),
            now: now(),
            times: Times::default(),
            longest: Longest::default(),
            parts: (Default::default(), now()),
            read_last: Round::default(),
            #[cfg(test)]
            closed: Vec::new(),
            clocks: Clocks::default(),
            count: Count::default(),
            gone: 0,
            run: 0,
            copying: false,
            said: [true, true, false, false, false],
            cramped: false,
            led: (None, 0),
            away: 0,
            leaving: false,
            no_room: false,
            many_at: None,
            full: BTreeMap::new(),
            room_of,
            free: None,
            taking: true,
            refused: [0; 2],
        })
    }

    /// One turn of the loop.
    pub fn turn(&mut self) -> Result<()> {
        thread_local! {
            static AT: std::cell::RefCell<(Events, Instant, u64)> =
                std::cell::RefCell::new((Events::with_capacity(1024), now(), 0));
        }
        AT.with_borrow_mut(|(events, tick, ticks)| {
            let wait = match self.goes_on() || self.core.due() && !self.copying {
                true => Duration::ZERO,
                false => tick.saturating_duration_since(now()),
            };
            // (interrupted, it brought no events: a turn as at its end)
            let woken = |e: &io::Error| e.kind() == io::ErrorKind::Interrupted;
            let polled = self.poll.poll(events, Some(wait));
            polled.or_else(|e| woken(&e).then_some(()).ok_or(e))?;
            self.inflated = 0;
            self.made = 0;
            self.now = now();
            self.parts = (Default::default(), self.now);
            self.now_ms = wall();
            self.mono = crate::clock::mono();
            self.core.mono = self.mono;
            for e in events.iter() {
                match e.token() {
                    LISTEN => self.comes[0] = true,
                    METRICS => self.comes[1] = true,
                    WAKE => {}
                    Token(t) => {
                        // (closed earlier in this turn)
                        let c = self.conns.get_mut(&t);
                        let Some(c) = c else { continue };
                        if e.is_writable() {
                            c.wire.writable = true;
                            self.dirt(t);
                        }
                        if e.is_readable() || e.is_read_closed() || e.is_error() {
                            let c = self.conns.get_mut(&t).expect("just seen");
                            c.wire.came(e.is_read_closed() || e.is_error());
                            self.ready.push(t);
                        }
                    }
                }
            }
            for http in [false, true] {
                if self.comes[http as usize] {
                    self.accept(http);
                }
            }
            while let Ok(b) = self.back.1.try_recv() {
                self.came(b)?;
            }
            self.read()?;
            self.replayed();
            if self.now >= *tick {
                // (stopped for a while itself, it does not take its peers for dead)
                let late = (self.now - *tick).as_nanos() / TICK.as_nanos();
                for _ in 0..(1 + late).min(2) {
                    *ticks += 1;
                    self.tick(*ticks)?;
                }
                *tick = self.now + TICK;
            }
            self.lap(0);
            if !self.copying {
                self.ask();
                self.round()?;
            }
            // (the disk may have taken long; and by now it has what came of the leader meanwhile)
            self.core.mono = crate::clock::mono();
            self.stale();
            // (what waited has its share, however much was made for what just came)
            self.made = 0;
            self.wake_parked()?;
            if self.core.leader().is_some() {
                self.led_at = self.now;
            }
            // (one at a time, for its views, and the threads that others' reads wait for)
            if !self.storing()
                && let Some(begins) = self.stores.pop_front()
            {
                let one = self.stored.clone();
                begins(self, one);
            }
            self.list();
            // (they take turns, so that many lists hold up no scrape)
            if let Some(mut w) = self.walks.pop_front()
                && !w(self)
            {
                self.walks.push_back(w);
            }
            self.settle();
            self.answer_deletes();
            self.catch_up();
            self.flush();
            self.lap(4);
            let (parts, at) = self.parts;
            self.times
                .step
                .observe(parts.iter().sum::<Duration>().as_nanos() as u64);
            if let Some(s) = self.longest.turn(at, parts) {
                say!("{s}");
            }
            Ok(())
        })
    }

    /// `PARTS[part]` of this turn ends here.
    fn lap(&mut self, part: usize) {
        let was = std::mem::replace(&mut self.parts.1, now());
        self.parts.0[part] += self.parts.1 - was;
    }

    /// Ends every feed of a node that is cut off: what it would be sent may be deleted, and it hears
    /// more of another (rule `feeds`).
    fn stale(&mut self) {
        if self.feeds.is_empty() || self.core.fresh() {
            return;
        }
        let of: Vec<usize> = self
            .conns
            .iter()
            .filter(|c| !c.1.feeds.is_empty())
            .map(|c| *c.0)
            .collect();
        say!("{CUT}: {} readers are to go on at another", of.len());
        of.into_iter().for_each(|t| self.close(t, CUT));
    }

    /// There is more to do that no event will tell of: the next turn waits for none.
    fn goes_on(&self) -> bool {
        let reads = !self.ready.is_empty() && !self.full();
        let stores = !self.stores.is_empty() && !self.storing();
        let lists = !self.lists.is_empty() && !self.listing() && !self.halted;
        reads || !self.walks.is_empty() || stores || lists || self.comes != [false; 2]
    }

    /// One barrier for all that wait for one: each came before it is asked, and may go by it.
    fn ask(&mut self) {
        let last = |s: &Self| Some(*s.parked.iter().rfind(|p| p.1.asks() && p.1.at.is_none())?.0);
        if let Some(id) = std::mem::take(&mut self.asks).then(|| last(self)).flatten() {
            self.core.barrier(id);
        }
    }

    /// What all that is stored of some streams is, is being read: a view of each takes megabytes.
    pub fn storing(&self) -> bool {
        Arc::strong_count(&self.stored) > 1
    }

    fn listing(&self) -> bool {
        Arc::strong_count(&self.listed) > 1
    }

    /// Begins the next list of streams, one at a time for its names: the first whose client reads.
    fn list(&mut self) {
        self.halted = false;
        if self.listing() {
            return;
        }
        // (so many a turn, that none is long)
        let mut left = self.lists.len().min(16 * PIECE);
        while left > 0
            && let Some((t, size, begins)) = self.lists.pop_front()
        {
            left -= 1;
            match self.conns.get(&t).map(Conn::full) {
                None => {}
                Some(true) if self.leaving => self.let_go(t, size),
                Some(true) => self.lists.push_back((t, size, begins)),
                Some(false) => {
                    let one = self.listed.clone();
                    return begins(self, one);
                }
            }
        }
        self.halted = true;
    }

    /// As much was decompressed, or made, in this turn as is in one: the clients' next is of the turns after.
    fn over(&self) -> bool {
        self.inflated > INFLATE || self.made > CONN_OUT
    }

    /// While this node holds more than it takes, clients are not read: that is no fault of a client's, and
    /// the frame it began is due `by` later for each stretch of it.
    fn defer_frames(&mut self, by: Duration) {
        // (the loop itself stopped for longer than its tick, or this node holds more than it takes)
        let stalled = by > Duration::from_secs(1) || self.full();
        (self.conns.values_mut().filter(|c| stalled || c.stopped()))
            .for_each(|c| c.due = c.due.map(|d| d + by));
    }

    /// As much is in hand as is taken: clients wait.
    fn full(&self) -> bool {
        self.inflight > IN_HAND
    }

    // ---- the cell ----

    /// A group: decided, sent to the peers, and synced meanwhile.
    fn round(&mut self) -> Result<()> {
        let mut out = std::mem::take(&mut self.out);
        // (a disk that does not come back is as bad as a dead node: it says nothing till then, and leads no
        // more. Rule `says` of `CellFailover`)
        if self.core.syncing() && self.now.saturating_duration_since(self.writes) >= Still::MOST {
            self.at_disk(|c| c.wait(&mut out))?;
            self.lap(3);
        }
        let now_ms = self.times().1;
        // (the turn may have stood still since it began: `Core::give` lets go of what is late by this)
        self.core.mono = crate::clock::mono();
        let begun = match self.core.sheds() || self.core.ends(now_ms) {
            true => self.at_disk(|c| c.begin(now_ms, &mut out))?,
            false => self.core.begin(now_ms, &mut out)?,
        };
        self.lap(1);
        // (begun below, with the vote of this round on disk: the copy is given it)
        let copy = out.copy.take();
        self.deliver(&mut out)?;
        if begun {
            // (on its way before the disk is waited for)
            for t in self.links.values().copied().collect::<Vec<_>>() {
                self.write(t);
            }
            self.lap(2);
            if !self.core.syncing() {
                self.writes = now();
            }
            match self.core.in_line() {
                true => self.at_disk(|c| c.sync(&mut out))?,
                false => self.core.hand(&mut out)?,
            }
            if self.core.syncing() {
                // (no thread to take it: nothing is synced from here on, and none is told so)
                if self.writer.send(self.core.wal.writer.clone()).is_err() {
                    return Err(
                        leader0_storage::Error::Fatal("the log's thread is gone".into()).into(),
                    );
                }
            }
            self.lap(3);
            self.deliver(&mut out)?;
        }
        if let Some(from) = copy {
            let fits = self.core.may_copy(from);
            if fits {
                // (it is given the vote, and says where this log ends)
                self.at_disk(|c| c.wait(&mut out))?;
                self.deliver(&mut out)?;
                self.copy(from)?;
            } else if !self.cramped {
                say!(
                    "this node is behind what the log still has, and its disk has no room for a \
                     copy of node {from}'s files beside its own: free some, or replace the disk"
                );
            }
            self.cramped = !fits;
        }
        for t in self.core.wal.took() {
            self.times.fsync.observe(t.as_nanos() as u64);
            self.count.fsyncs += 1;
        }
        if self.out.send.is_empty() {
            self.out = out;
        }
        let led = (self.core.leader(), self.core.term());
        if led != self.led {
            self.led = led;
            self.unled();
            match led {
                (Some(n), t) => say!("node {n} leads, in term {t}"),
                (None, t) => say!("no node leads, in term {t}"),
            }
        }
        Ok(())
    }

    /// What the core does that waits for the disk: its links are lent meanwhile.
    fn at_disk<T>(&mut self, f: impl FnOnce(&mut Core<Req>) -> Result<T>) -> Result<T> {
        // (what is under way it waits for too)
        let since = match self.core.syncing() {
            true => self.writes,
            false => now(),
        };
        let of = |(n, p)| {
            let t = *self.links.get(&n)?;
            Some((t, self.conns.remove(&t)?, p))
        };
        let links: Vec<_> = self.core.still().into_iter().filter_map(of).collect();
        *self.still.lock() = Some(Still { since, links });
        let got = f(&mut self.core);
        let back = self.still.lock().take();
        self.conns.extend(
            back.into_iter()
                .flat_map(|s| s.links)
                .map(|(t, c, _)| (t, c)),
        );
        got
    }

    fn deliver(&mut self, out: &mut Out<Req>) -> Result<()> {
        for (to, p) in out.send.drain(..) {
            if matches!(p, Peer::Ops(..)) {
                self.count.forwarded += 1;
            }
            self.tell(to, &p);
        }
        // (before any of the group is shown)
        self.cut_off();
        // (a reader hears of a batch with its writer, not after all of the group's)
        for i in 0..out.shown.len() {
            match &out.shown[i] {
                (row, _, Some(b)) => self.show(*row, b, &out.shown[i..]),
                (row, ..) => self.unread(*row, &out.shown[i..]),
            }
        }
        out.shown.clear();
        for a in out.done.drain(..) {
            self.done(a);
        }
        for (id, idx) in out.met.drain(..) {
            // (and of all that waited when it was asked)
            for p in self.parked.range_mut(..=id).map(|p| p.1) {
                p.at = p.at.or_else(|| p.asks().then_some(idx));
            }
        }
        if let Some(h) = out.seal.take() {
            self.seal(h)?;
        }
        Ok(())
    }

    fn seal(&mut self, h: SnapHead) -> Result<()> {
        let (dir, store) = (self.core_cfg.dir.clone(), self.core.wal.store.clone());
        let segs = self.core.segs.clone();
        let (free, beside) = (self.room_of.clone(), self.core.beside());
        let (tx, waker, run) = (self.back.0.clone(), self.waker.clone(), self.run);
        let t = spawn_named("seal", move || {
            let room = |n| free().is_none_or(|f| f >= beside + n);
            // (none is cut meanwhile: a seal that never came back would end them for good)
            let i = caught(|| seg::seal(&dir, (&store, &segs), &h, &room));
            drop(store);
            let _ = tx.send(Back::Sealed(run, h.into(), i));
            let _ = waker.wake();
        })?;
        self.sealing = Some(t);
        Ok(())
    }

    /// Takes `from`'s files in place of its own: until they came whole, the node says nothing in
    /// the cell (rule `taker_still`: its vote stays the one the copy is given, and its log ends where it did).
    fn copy(&mut self, from: u32) -> Result<()> {
        let Some(addr) = self.peers.get(&from).cloned().filter(|_| !self.copying) else {
            return Ok(());
        };
        say!("this node is behind what the log still has: it copies node {from}'s files");
        self.copying = true;
        let (cfg, c) = (self.cfg.clone(), self.core_cfg.clone());
        let (hard, disk) = (self.core.hard(), self.core.disk());
        let mine = self.core.newest();
        let (tx, waker, run) = (self.back.0.clone(), self.waker.clone(), self.run);
        let (tls, wait) = (self.tls.clone(), Duration::from_secs(10));
        let (free, keep) = (self.room_of.clone(), self.core.a_step());
        spawn_named("copy", move || {
            let got = caught(|| {
                let s = std::net::TcpStream::connect_timeout(&resolve(&addr)?, wait)?;
                s.set_read_timeout(Some(wait))?;
                let mut s = tls::blocking(s, tls.map(|t| t.dials(&addr)).transpose()?);
                let h = hello(&cfg, Some(COPY));
                let mut b = (h.len() as u32 + 9).to_le_bytes().to_vec();
                b.push(Kind::Hello as u8);
                b.extend([0; 8]);
                b.extend_from_slice(&h);
                s.write_all(&b)?;
                let mut r = io::BufReader::with_capacity(1 << 20, s);
                let room = |n| free().is_none_or(|f| f >= n + keep);
                copy::receive(&mut r, &c.dir, &c.log, &hard, mine, disk, &room)
            });
            let _ = tx.send(Back::Copied(run, got));
            let _ = waker.wake();
        })?;
        Ok(())
    }

    /// `t` asks for a copy: a thread of its own sends it.
    fn send_copy(&mut self, t: usize) -> Result<()> {
        let Some(mut c) = self.conns.remove(&t) else {
            return Ok(());
        };
        self.strangers.leave(t);
        self.poll.registry().deregister(&mut c.wire.sock)?;
        let s: std::net::TcpStream = c.wire.sock.into();
        s.set_nonblocking(false)?;
        s.set_write_timeout(Some(Duration::from_secs(10)))?;
        let s = tls::blocking(s, c.wire.tls.take());
        let (dir, store) = (self.core_cfg.dir.clone(), self.core.wal.store.clone());
        let (upto, cell) = (self.core.applied, self.core.say());
        spawn_named("send-copy", move || {
            let mut w = io::BufWriter::with_capacity(1 << 20, s);
            let sent = copy::send(&dir, &store, upto, &cell, &mut w);
            if let Err(e) = sent.and_then(|()| Ok(w.flush()?)) {
                say!("a copy for a peer was cut short: {e:#}");
            }
        })?;
        Ok(())
    }

    fn came(&mut self, b: Back) -> Result<()> {
        let b = match b {
            Back::Later(job) if job.of != self.run => Back::Read(job, Err(over())),
            Back::Read(job, Err(_)) if job.of != self.run => Back::Read(job, Err(over())),
            b => b,
        };
        match b {
            Back::Ask(f) => f(self),
            Back::Found(n, at) => self.found(n, at),
            Back::Wrote => self.writes = self.now,
            Back::Read(job, Err(e)) if e.is::<Damaged>() => {
                self.away -= 1;
                say!("{e}: a peer is asked for it");
                let d: Damaged = e.downcast()?;
                self.core.restore(&d, &mut self.out);
                self.damaged.push((job, d, self.now));
            }
            Back::Read(job, got) => {
                self.away -= 1;
                self.read_for(&job);
                let made = got.as_ref().map_or(0, Got::len);
                self.size = job.size;
                self.got(job.who, job.by, got);
                self.size = 0;
                // (queued by now: at no time is it in neither)
                if let Some(r) = &job.room {
                    r.made.fetch_sub(made, Relaxed);
                }
            }
            Back::Later(job) => {
                self.away -= 1;
                if let Who::Client((t, _), _) = job.who
                    && let Some(c) = self.conns.get_mut(&t)
                {
                    match c.full() {
                        // (`write` has it go on)
                        true => c.later.push(job),
                        false => self.send_job(job),
                    }
                }
            }
            Back::Sealed(run, h, i) if run == self.run => {
                self.core.sealed(*h, i)?;
                self.count.segments += 1;
            }
            Back::Copied(run, got) if run == self.run => {
                self.copying = false;
                match got {
                    Err(e) => say!("a copy was cut short: {e:#}"),
                    Ok(upto) => {
                        say!("copied a peer's files, to entry {upto}");
                        self.again()?;
                    }
                }
            }
            // (of the run before a copy came, too: they are the same entries)
            Back::Stored(first, got) => {
                self.storing = false;
                match got {
                    Ok(put) => {
                        self.count.chunks += put.chunks;
                        self.core.indexed(first, put.last, &put.index)
                    }
                    Err(e) => {
                        say!(
                            "the archive has not what follows entry {}: {e:#}",
                            first - 1
                        );
                        self.count.unstored += 1;
                        if let Some(d) = e.downcast_ref() {
                            self.core.restore(d, &mut self.out);
                        }
                    }
                }
            }
            Back::Rotten(run, d) if run == self.run => self.core.rotten(&d, &mut self.out)?,
            Back::Scrubbed(run, to, got) => {
                if run == self.run {
                    self.scrubs = None;
                }
                self.scrubbed(to, got);
            }
            _ => {}
        }
        Ok(())
    }

    /// Has a thread read all that is on the disk, for `to`.
    pub fn scrub(&mut self, to: (usize, u64)) -> Result<()> {
        ensure!(self.scrubs.is_none(), "a scrub of this node is under way");
        let stop = Arc::new(AtomicBool::new(false));
        let s = Scrub {
            dir: self.core_cfg.dir.clone(),
            store: self.core.wal.store.clone(),
            segs: self.core.segs.clone(),
            upto: self.core.applied,
            wait: match self.peers.len() {
                0 => Duration::ZERO,
                _ => Duration::from_millis(self.cfg.rpc_timeout_ms),
            },
            stop: stop.clone(),
        };
        let (tx, waker, run) = (self.back.0.clone(), self.waker.clone(), self.run);
        let t = spawn_named("scrub", move || {
            let say = |b| {
                let _ = tx.send(b);
                let _ = waker.wake();
            };
            let got = caught(|| s.run(&|d| say(Back::Rotten(run, d))));
            say(Back::Scrubbed(run, to, got));
        })?;
        self.scrubs = Some(Scrubs(stop, Some(t)));
        Ok(())
    }

    /// The term in which this node is the one to export, if it is (`export`).
    pub(crate) fn exports_in(&self) -> Option<u64> {
        let leads = self.core.leads() && self.core.fresh() && !self.copying;
        leads.then(|| self.core.term())
    }

    /// Has a thread put what the archive has not yet in it.
    fn store(&mut self) -> Result<()> {
        let Some(a) = self.archive.clone().filter(|_| !self.storing) else {
            return Ok(());
        };
        let Some(s) = self.core.to_store() else {
            return Ok(());
        };
        self.storing = true;
        let (tx, waker) = (self.back.0.clone(), self.waker.clone());
        spawn_named("archive", move || {
            // (one that dies says so too: nothing is dropped till it has it all)
            let got = caught(|| a(&s));
            let _ = tx.send(Back::Stored(s.first, got));
            let _ = waker.wake();
        })?;
        Ok(())
    }

    /// Starts over on the files that were copied. Feeds are at places of the table before, and
    /// come again; what else clients asked is asked of the new one, or its outcome is not known.
    fn again(&mut self) -> Result<()> {
        let ends =
            |c: &Conn| !c.feeds.is_empty() || matches!(c.end, End::Peer(_) | End::Dialled(..));
        let ends: Vec<usize> = (self.conns.iter().filter(|x| ends(x.1)))
            .map(|x| *x.0)
            .collect();
        ends.into_iter().for_each(|t| self.close(t, "copied"));
        let mut jobs = std::mem::take(&mut self.damaged);
        let mut jobs: Vec<Job> = jobs.drain(..).map(|d| d.0).collect();
        for c in self.conns.values_mut() {
            jobs.append(&mut c.later);
        }
        for job in jobs {
            self.read_for(&job);
            self.got(job.who, job.by, Err(over()));
        }
        // (but for deletes and commands, which go on waiting: `Core::waits_on`)
        let (gone, left) = self.core.starts_over();
        for r in gone {
            self.expired(r);
        }
        self.scrubs = None;
        self.out = Out::default();
        self.run += 1;
        // (a segment's files still being written would land among the copy's)
        if let Some(t) = self.sealing.take() {
            let _ = t.join();
        }
        // (the old core lets go of the log and the directory's lock, which the new one takes)
        drop(self.core.0.take());
        self.core.0 = Some(open(&self.core_cfg, Duration::from_secs(20))?);
        self.core.mono = self.mono;
        self.core.waits_on(left);
        self.caught = false;
        let last = self.core.last();
        for p in self.parked.values_mut() {
            p.at = p.own.then_some(last);
        }
        self.asks = true;
        Ok(())
    }

    fn tick(&mut self, n: u64) -> Result<()> {
        // (a listener that failed, for want of files say, tells nobody that it could go on)
        for http in [false, true] {
            if !self.comes[http as usize] {
                self.accept(http);
            }
        }
        if !self.copying {
            let times = self.times();
            self.core.tick(times.0);
        }
        let failed = |e: &crate::export::Export| e.fatal.load(Relaxed);
        if self.export.as_ref().is_some_and(failed) {
            return Err(leader0_storage::Error::Fatal("the export's ids".into()).into());
        }
        let room = self.core.wal.stats().room;
        self.room(room);
        self.due();
        self.free = (self.room_of)();
        let reserve = self.cfg.disk_reserve();
        let was = self.said;
        self.core.copying = self.copying;
        self.shed();
        self.core.has(self.free, room, reserve);
        let said = self.core.say();
        self.said = self.core.news(&said);
        if was != self.said {
            let said = Peer::Said(said);
            for n in self.links.keys().copied().collect::<Vec<_>>() {
                self.tell(n, &said);
            }
        }
        if self.core.takes() != std::mem::replace(&mut self.taking, self.core.takes()) {
            let free = self.free.unwrap_or(u64::MAX);
            match self.taking {
                true => say!("there is room on the disks: writes are taken again"),
                false => say!(
                    "clients' writes are refused till there is room: this node's disk has {free} \
                     bytes free and keeps {} for what frees some, its log can list {room} \
                     segments more and keeps {LIST}, and a majority of the cell is to have both",
                    self.core.keep(reserve)
                ),
            }
        }
        let every = |ms: u64| n.is_multiple_of((ms / 10).max(1));
        if every(1000) {
            // (a key's time may be over)
            if crate::edition::is_set() {
                self.end_feeds();
            }
            self.store()?;
            (self.core.tells_why().into_iter()).for_each(|why| say!("{why}"));
        }
        if self.core.leader().is_some() {
            self.knew = self.mono;
        }
        if every(50) {
            let most = self.cfg.rpc_timeout_ms;
            let soon = if self.alone() { ALONE_MS } else { most };
            let [before, soon] = [most, most.min(soon)].map(|ms| self.mono.saturating_sub(ms));
            for r in self.core.expire(before, soon) {
                self.expired(r);
            }
            for (job, d, since) in std::mem::take(&mut self.damaged) {
                if self.core.restore(&d, &mut self.out) {
                    self.send_job(job);
                } else if (self.now - since).as_millis() as u64 > self.cfg.rpc_timeout_ms {
                    self.read_for(&job);
                    self.got(job.who, job.by, Err(d.into()));
                } else {
                    self.damaged.push((job, d, since));
                }
            }
        }
        if every(20) {
            self.drop_stuck();
        }
        if every(100) {
            self.end_held();
            self.core.table.sweep(PIECE);
            self.dial();
            let said = self.word();
            for n in self.links.keys().copied().collect::<Vec<_>>() {
                self.tell(n, &said);
            }
        }
        if every(20) {
            // (from its start on, asked or not: it may have no majority by the time it is)
            let started = self.parked.values().any(|p| matches!(p.ask, Ask::Start));
            if !self.caught && !started && !self.copying {
                self.park(None, Ask::Start, (0, 0));
            }
            // (a leader drops those asked before an entry of its term is committed, as all do
            // while there is none)
            // (a copy is taken with the loop's rounds stopped: what is asked then would pile up)
            self.asks = true;
        }
        if every(500) {
            let by = self.now - std::mem::replace(&mut self.deferred_at, self.now);
            self.defer_frames(by);
            let dead = |c: &Conn| silent(&c.end, c.heard, c.due, self.now);
            let dead: Vec<_> = (self.conns.iter().filter(|c| dead(c.1)))
                .map(|c| *c.0)
                .collect();
            dead.into_iter().for_each(|t| self.close(t, "silent"));
        }
        if every(self.cfg.retention_interval_ms) && self.core.retained(self.times().0) {
            self.count.retentions += 1;
        }
        Ok(())
    }

    /// Counts `bytes` of the rate `key` names: how long they wait, none if longer than they may.
    pub fn count_rate(&mut self, key: &str, rate: u64, bytes: u64) -> Option<u64> {
        let now = (self.now - self.started).as_nanos() as u64;
        let l = self.rates.entry(key.into());
        l.or_insert_with(|| Limiter::new(rate))
            .admit_at(bytes, now, rate)
    }

    fn room(&mut self, segments: u64) {
        let none = segments <= LIST;
        if none && !self.no_room {
            say!("the log is full: writes are refused till retention drops a segment");
        }
        self.no_room = none;
    }

    // ---- connections ----

    /// Takes in some of those that came: the next turn goes on, or a flood of them would stop the cell.
    fn accept(&mut self, http: bool) {
        self.comes[http as usize] = false;
        for _ in 0..ACCEPTS {
            let l = match http {
                true => &self.metrics,
                false => &self.listen,
            };
            let Some(l) = l else { return };
            match l.accept() {
                Ok((s, from)) => {
                    if http && self.https >= MAX_HTTP {
                        continue; // (dropped)
                    }
                    let (end, tls) = match http {
                        true => (End::Http, Ok(None)),
                        false => (
                            End::New(self.now),
                            self.tls.as_ref().map(|t| t.serves()).transpose(),
                        ),
                    };
                    let t = match tls {
                        Ok(tls) => self.add(s, end, tls),
                        Err(e) => {
                            say!("a connection: {e:#}");
                            continue;
                        }
                    };
                    let here = self.conns.contains_key(&t);
                    self.https += (http && here) as usize;
                    if !http && here {
                        self.strangers.come(t, net(from.ip()));
                    }
                    // (as many as may be clients: after a restart all of them come at once)
                    let most = self.cfg.max_conns.max(STRANGERS);
                    if let Some(t) = self.strangers.crowding(most) {
                        self.close(t, "too many that say nothing");
                    }
                }
                Err(e) if goes_on(&e) => {}
                Err(_) => return,
            }
        }
        self.comes[http as usize] = true;
    }

    fn add(&mut self, mut s: TcpStream, end: End, tls: Option<Box<rustls::Connection>>) -> usize {
        let t = self.next;
        self.next += 1;
        let both = Interest::READABLE | Interest::WRITABLE;
        if let Err(e) = self.poll.registry().register(&mut s, Token(t), both) {
            say!("a connection: {e}");
            return t;
        }
        let conn = Conn {
            wire: Wire::new(s, tls),
            end,
            feeds: BTreeSet::new(),
            subs: 0,
            names: 0,
            rest: None,
            waits: 0,
            asks: 0,
            early: 0,
            room: Arc::default(),
            later: vec![],
            own: 0,
            held: false,
            heard: self.now,
            reserved: 0,
            due: None,
            waiting: false,
            stuck: None,
            dirty: false,
            shown: None,
            closing: false,
            scraped: false,
            ended: None,
        };
        self.conns.insert(t, conn);
        t
    }

    pub fn close(&mut self, t: usize, why: &str) {
        self.strangers.leave(t);
        let Some(mut c) = self.conns.remove(&t) else {
            return;
        };
        #[cfg(test)]
        {
            self.closed.push((t, why.to_string()));
            CLOSES
                .lock()
                .unwrap()
                .push((self.cfg.listen_tcp, format!("conn {t}: {why}")));
        }
        self.reserved -= c.reserved;
        if c.waiting {
            self.waiters.retain(|&w| w != t);
        }
        self.admit();
        let _ = self.poll.registry().deregister(&mut c.wire.sock);
        // (what is asked for it still is not read for, and goes)
        c.room.queued.store(usize::MAX, Relaxed);
        if c.waits > 0 {
            self.parked.retain(|_, p| p.to.0 != t);
        }
        self.https -= matches!(c.end, End::Http) as usize;
        for (.., f) in c.feeds {
            self.unfeed(f);
        }
        // (nobody waits for it any more, and it would be asked about till its time is over)
        if let End::Asked(_, id) = c.end {
            self.parked.remove(&id);
        }
        if let Some(r) = c.rest {
            self.frames.remove(&r.frame);
        }
        if let End::Peer(n) | End::Dialled(n, _) = c.end
            && self.links.get(&n).is_none_or(|&x| x == t)
        {
            if self.links.remove(&n).is_some() {
                say!("node {n} is away: {why}");
            } else {
                self.unlinked(n, why);
            }
            self.core.lost(n);
        }
    }

    /// A dial of node `n` came to nothing: said once a minute, for it is dialled ten times a second.
    fn unlinked(&mut self, n: u32, why: &str) {
        let said = self.why.get(&n);
        if said.is_none_or(|&at| self.now - at > Duration::from_secs(60)) {
            say!("node {n} is not reached: {why}");
            self.why.insert(n, self.now);
        }
    }

    /// The lower id of two dials the higher. Its name is looked up on a thread of its own: a name
    /// server that hangs holds up that peer, and nothing else.
    fn dial(&mut self) {
        let dialled = |c: &Conn, n| matches!(c.end, End::Dialled(x, _) if x == n);
        let higher = self.peers.range(self.cfg.id + 1..);
        let to: Vec<(u32, String)> = higher
            .filter(|(n, _)| !self.links.contains_key(n) && !self.looking.contains(n))
            .filter(|(n, _)| !self.conns.values().any(|c| dialled(c, **n)))
            .map(|(n, a)| (*n, a.clone()))
            .collect();
        // (every one of them: one that is dead keeps none from the others)
        for (n, addr) in to {
            let (tx, waker) = (self.back.0.clone(), self.waker.clone());
            let look = move || {
                let found = looked_up(n, || {
                    crate::panics::fault(|| format!("name {n}"));
                    resolve(&addr)
                });
                let _ = tx.send(found);
                let _ = waker.wake();
            };
            match spawn_named("name", look) {
                Ok(_) => drop(self.looking.insert(n)),
                Err(e) => self.unlinked(n, &e.to_string()),
            }
        }
    }

    /// Dials peer `n`, at what its name stood for.
    fn found(&mut self, n: u32, at: Result<std::net::SocketAddr>) {
        self.looking.remove(&n);
        let Some(addr) = self.peers.get(&n).filter(|_| !self.links.contains_key(&n)) else {
            return;
        };
        let tls = self.tls.as_ref().map(|t| t.dials(addr)).transpose();
        let s = at.and_then(|a| Ok(TcpStream::connect(a)?));
        let (s, tls) = match (s, tls) {
            (Ok(s), Ok(tls)) => (s, tls),
            (Err(e), _) | (_, Err(e)) => return self.unlinked(n, &format!("{e:#}")),
        };
        let h = hello(&self.cfg, None);
        let t = self.add(s, End::Dialled(n, self.now), tls);
        self.send(t, Kind::Hello, 0, &[h]);
    }

    fn link(&mut self, t: usize, n: u32) {
        if let Some(old) = self.links.insert(n, t).filter(|&o| o != t) {
            // (what was given over it may be lost, and goes again)
            self.core.lost(n);
            self.close(old, "linked again");
        }
        self.looked = true;
        self.why.remove(&n);
        if let Some(c) = self.conns.get_mut(&t) {
            c.end = End::Peer(n);
        }
        let said = self.word();
        self.tell(n, &said);
    }

    /// What it tells its peers of itself, and what time its clock has.
    fn word(&self) -> Peer {
        let clock = self.now_ms;
        Peer::Said(crate::peer::Said {
            clock,
            ..self.core.say()
        })
    }

    /// The time for the leader to drop by, and to stamp by (`Clocks::now`).
    pub fn times(&self) -> (u64, u64) {
        let n = self.cfg.peers.len() + 1;
        let (drop, stamp) = self.clocks.now(n, self.now_ms, self.mono);
        // (rule `asks_most`: with less than most of the clocks heard, none says that the last was wrong)
        match self.clocks.most(n, self.mono) {
            true => (drop, stamp),
            false => (drop, stamp.max(self.core.table.left.ms)),
        }
    }

    pub fn tell(&mut self, n: u32, p: &Peer) {
        let Some((&t, c)) = (self.links.get(&n)).and_then(|t| Some((t, self.conns.get(t)?))) else {
            return;
        };
        if c.wire.queued > PEER_OUT && matches!(p, Peer::Raft(..)) {
            return self.core.stuck(n);
        }
        self.send(t, Kind::Raft, 0, &p.encode());
    }

    pub fn send(&mut self, t: usize, kind: Kind, id: u64, parts: &[Bytes]) {
        if let Some(c) = self.conns.get_mut(&t) {
            let had = c.wire.queued;
            c.wire.send(kind, id, parts);
            c.room.queued.store(c.wire.queued, Relaxed);
            if c.of_client() && kind != Kind::Push {
                let n = c.wire.queued - had;
                c.own += n;
                self.made += n;
            }
            self.dirt(t);
        }
    }

    /// As `send`, of what this node has: it goes only while that may be shown (`flush`).
    pub fn show_to(&mut self, (t, id): (usize, u64), kind: Kind, parts: &[Bytes]) {
        let until = self.core.until();
        if let Some(c) = self.conns.get_mut(&t) {
            c.shown = Some(c.shown.map_or(until, |was| was.min(until)));
        }
        self.send(t, kind, id, parts);
    }

    pub fn error(&mut self, (t, id): (usize, u64), why: impl std::fmt::Display) {
        self.count.asked[1] += 1;
        self.send(t, Kind::Error, id, &[why.to_string().into()]);
    }

    fn dirt(&mut self, t: usize) {
        if let Some(c) = self.conns.get_mut(&t).filter(|c| !c.dirty) {
            c.dirty = true;
            self.dirty.push(t);
        }
    }

    /// Closes the clients that took nothing of their answers for `write_timeout_ms`: what those
    /// hold is given back, and a node that stops waits for them no longer.
    fn drop_stuck(&mut self) {
        let most = Duration::from_millis(self.cfg.write_timeout_ms);
        let stuck = |c: &Conn| c.stuck.is_some_and(|at| self.now - at >= most);
        let all = self.conns.iter().filter(|(_, c)| c.of_client() && stuck(c));
        for t in all.map(|(&t, _)| t).collect::<Vec<_>>() {
            self.close(t, "it took none of its answers for write_timeout_ms");
        }
    }

    fn write(&mut self, t: usize) {
        let Some(c) = self.conns.get_mut(&t) else {
            return;
        };
        let queued = c.wire.queued;
        let flushed = c.wire.flush();
        if c.wire.queued == 0 {
            c.stuck = None;
        } else if c.wire.queued < queued || c.stuck.is_none() {
            c.stuck = Some(self.now);
        }
        match flushed {
            Err(e) => self.close(t, &e.to_string()),
            Ok(()) if c.closing && c.wire.queued == 0 => self.close(t, "done"),
            Ok(()) => {
                c.room.queued.store(c.wire.queued, Relaxed);
                c.own = c.own.min(c.wire.queued);
                let later = match c.full() {
                    true => vec![],
                    false => std::mem::take(&mut c.later),
                };
                // (what it asked while it was not reading)
                if (c.wire.readable || c.held) && !c.stopped() {
                    self.ready.push(t);
                }
                later.into_iter().for_each(|j| self.send_job(j));
            }
        }
    }

    fn replayed(&mut self) {
        let Some(r) = &self.replay else { return };
        r.rec.at(self.core.applied.min(r.to).saturating_sub(r.from));
        if self.core.applied >= r.to {
            r.rec.done();
            self.replay = None;
        }
    }

    fn flush(&mut self) {
        // (it may have stood still in this turn: rule `at_answer`)
        self.core.mono = crate::clock::mono();
        for t in std::mem::take(&mut self.dirty) {
            let Some(c) = self.conns.get_mut(&t) else {
                continue;
            };
            c.dirty = false;
            match c.shown.take() {
                Some(until) if self.core.mono >= until => self.close(t, CUT),
                _ => self.write(t),
            }
        }
    }

    /// Reads who has something, peers whatever is in hand and clients while there is room.
    fn read(&mut self) -> Result<()> {
        let mut ready = std::mem::take(&mut self.ready);
        ready.sort_unstable();
        ready.dedup();
        let signs = |t: &usize| self.conns.get(t).is_some_and(|c| c.wire.signs());
        let signs = self.strangers.signs(ready.iter().copied().filter(signs));
        // (in turn: once as much is in hand as is taken, or decompressed or made as is in a turn, the first alone would
        // be read, and always)
        self.read_last.next(&mut ready);
        for t in ready {
            let (full, over) = (self.full(), self.over());
            let c = self.conns.get_mut(&t);
            let Some(c) = c else { continue };
            let client = c.end.is_client();
            if c.waiting {
                // (not read, nor asked for again, till its turn: and who has gone is let go)
                if c.wire.ended {
                    self.close(t, "it closed");
                }
                continue;
            }
            // (who has yet to say that it is a peer has nothing decompressed)
            let full = full || over && client;
            let peer = matches!(c.end, End::Peer(_) | End::Dialled(..));
            if c.rest.is_some() {
                if c.wire.ended {
                    self.close(t, "it closed");
                    continue;
                }
                if full {
                    self.ready.push(t);
                    continue;
                }
                // (a node that stops answers what it took, so this too)
                self.read_last.last = t;
                c.held = true;
                if let Some(r) = c.rest.take() {
                    self.take_appends(t, r);
                }
            }
            let c = self.conns.get_mut(&t);
            let Some(c) = c.filter(|c| c.rest.is_none()) else {
                continue;
            };
            if !peer && self.leaving || matches!(c.end, End::Asked(..)) {
                continue;
            }
            if c.stopped() {
                c.held = true;
                continue; // (it is ready again once it reads, `write`)
            }
            if !peer && full {
                self.ready.push(t);
                continue;
            }
            if !peer && c.wire.signs() && !signs.contains(&t) {
                self.ready.push(t);
                continue;
            }
            if client {
                self.read_last.last = t;
            }
            // (first what is in hand, or that grows by what is not decompressed yet)
            let open = match std::mem::take(&mut c.held) {
                true => Ok(true),
                // (who has yet to say who it is has no more read than a hello: there may be many)
                false if matches!(c.end, End::New(_)) => {
                    c.wire.fill(&mut self.scratch[..MAX_HELLO], 1)
                }
                // (while a big frame is in, one that holds no room reads no more than a head and a page)
                false if client && c.reserved == 0 && self.reserved > 0 => {
                    c.wire.fill(&mut self.scratch[..MAX_HELLO], 1)
                }
                false => c.wire.fill(&mut self.scratch, TURN),
            };
            let owes = c.wire.owes();
            if peer {
                c.heard = self.now;
            }
            if matches!(c.end, End::Http) {
                self.http(t);
            } else if let Err(e) = self.take(t) {
                // (a frame that is none: a fault of this node's own storage is no peer's)
                if e.is::<leader0_storage::Error>() || e.is::<Heir>() || e.is::<Short>() {
                    return Err(e);
                }
                self.close(t, &format!("{e:#}"));
            }
            if owes {
                self.dirt(t);
            }
            if client {
                self.reserve(t);
            }
            match open {
                Ok(true) => {}
                // (what it has not been answered may be done or not, so also what is in hand still)
                Ok(false) => self.close(t, "it closed"),
                Err(e) => self.close(t, &e.to_string()),
            }
            // (one that waits is not asked for again: it is let in, or let go)
            if (self.conns.get(&t)).is_some_and(|c| c.wire.readable && !c.waiting) {
                self.ready.push(t);
            }
        }
        Ok(())
    }

    /// Holds of the node's bound, for client `t`, what the frame it has begun claims, whole, before the
    /// rest of it is read: one that does not fit waits its turn (first come, first served) and is not
    /// read, so that what is let in can always be finished and let go. A page's request is none.
    fn reserve(&mut self, t: usize) {
        // (it may be gone: what it sent was refused)
        if let Some(c) = self.conns.get_mut(&t) {
            let want = big_claim(c.wire.text()).filter(|_| c.end.is_client());
            // (one that holds or waits for a frame has it till it is whole: `take`)
            if want.is_some() && c.reserved == 0 && !c.waiting {
                c.waiting = true;
                self.waiters.push_back(t);
            }
            self.admit();
        }
    }

    /// Lets in those that wait, in order, while their frames fit, and no payer has more than half the bound.
    /// Known limits: several payers that fill the bound with claims they do not send can delay others for
    /// rounds of a frame's due time, and the due time of a client that is not read (`stopped`) is moved
    /// for as long as it is so, which only `shed` ends.
    fn admit(&mut self) {
        if self.waiters.is_empty() {
            return;
        }
        let mut held = FxHashMap::<Payer, usize>::default();
        (self.conns.values().filter(|c| c.reserved > 0))
            .for_each(|c| *held.entry(c.end.pays()).or_default() += c.reserved);
        let cap = self.all_out / 2;
        let mut i = 0;
        while let Some(&t) = self.waiters.get(i) {
            // (`close` takes who goes out of the line)
            let c = (self.conns.get_mut(&t)).expect("one that waits is a connection");
            let (want, payer) = (big_claim(c.wire.text()).unwrap_or(0), c.end.pays());
            // (one that pays has no more than a half of the bound: the others pass it, in their order)
            if !fits(held.get(&payer).copied().unwrap_or(0), want, cap) {
                i += 1;
                continue;
            }
            // (and what does not fit the room that is left is waited for, by all behind it)
            if !fits(self.reserved, want, self.all_out) {
                break;
            }
            self.waiters.remove(i);
            self.reserved += want;
            *held.entry(payer).or_default() += want;
            (c.waiting, c.reserved, c.due) = (false, want, Some(due_at(self.now, want)));
            c.wire.room(4 + want);
            c.wire.came(false);
            self.ready.push(t);
        }
    }

    /// The frames that `t` has whole.
    fn take(&mut self, t: usize) -> Result<()> {
        // (nothing that one sent is looked at before it is let in)
        let takes = |c: &&mut Conn| c.rest.is_none() && !matches!(c.end, End::Asked(..));
        loop {
            let over = self.over();
            let Some(c) = self.conns.get_mut(&t).filter(takes) else {
                break;
            };
            c.held = c.stopped() || over && c.end.is_client();
            if c.held {
                if !c.stopped() {
                    self.ready.push(t);
                }
                return Ok(()); // (else `write` has it go on)
            }
            let most = match c.end {
                End::New(_) => MAX_HELLO,
                // (a group and its head)
                End::Peer(_) => 4 * MAX_FRAME_BYTES,
                _ => MAX_FRAME_BYTES,
            };
            let Some(f) = c.wire.frame(most)? else {
                return Ok(());
            };
            // (a frame that is whole holds nothing: what follows it is begun again)
            self.reserved -= std::mem::take(&mut c.reserved);
            c.due = None;
            match c.end.clone() {
                End::New(_) => self.greet(t, f)?,
                End::Dialled(n, _) => {
                    ensure!(f.kind == Kind::Ack, "node {n} did not answer the hello");
                    peer_protocol(&f.body)?;
                    self.link(t, n);
                }
                End::Peer(n) => {
                    ensure!(f.kind == Kind::Raft, "a frame {:?} of a peer", f.kind);
                    let p = Peer::decode(&f.body)?;
                    if let Peer::Raft(m, ..) = &p
                        && !m.entries.is_empty()
                    {
                        // (each op that came with an entry is a batch replicated, near enough)
                        let ops = m
                            .entries
                            .iter()
                            .filter_map(|e| op::ops(&e.data, op::GROUP_HEAD));
                        self.count.frames[1] += 1;
                        self.count.ok[1] += ops.map(|o| o.len() as u64).sum::<u64>();
                    }
                    if let Peer::Said(s) = &p
                        && s.clock > 0
                    {
                        self.clocks.heard(n, s.clock, crate::clock::mono());
                    }
                    match p {
                        // (one that leads no more says nothing: the asker counts it itself)
                        Peer::Rate(r) if self.core.leads() => {
                            let wait = self.count_rate(&r.key, r.rate, r.bytes);
                            self.tell(n, &Peer::Rated(r.tag, wait));
                        }
                        Peer::Rated(tag, wait) => {
                            self.answered(tag, wait);
                        }
                        p if !self.copying || matches!(p, Peer::Said(_)) => {
                            // (now, not as the turn began: rules `heard_fresh`, `takes_fresh`)
                            self.core.mono = crate::clock::mono();
                            self.core.heard(n, p, &mut self.out)?;
                        }
                        _ => {}
                    }
                }
                // (`http` takes what a metrics' connection sends)
                End::Client | End::Scoped(_) | End::Key(_) | End::Asked(..) | End::Http => {
                    self.frame(t, f)
                }
            }
        }
        Ok(())
    }

    fn greet(&mut self, t: usize, f: Frame) -> Result<()> {
        ensure!(f.kind == Kind::Hello, "no hello");
        let h: Hello = serde_json::from_slice(&f.body)?;
        let is = |t: &str| constant_time_eq(t.as_bytes(), h.token.as_bytes());
        let (own, peer) = (
            is(&self.cfg.token),
            self.cfg.peer_token.as_deref().map(is).unwrap_or(false),
        );
        // (every one is compared: how long it takes says nothing of which)
        let scoped = |s: Option<usize>, (i, t): (usize, &TokenConfig)| match is(&t.token) {
            true => Some(i),
            false => s,
        };
        let scoped = self.cfg.tokens.iter().enumerate().fold(None, scoped);
        // (one of before batch format 4 is refused by name, as Core's node refuses it)
        hello_protocol(&f.body)?;
        let end = match (h.node_id, scoped) {
            (Some(n), _) if peer || (own && self.cfg.peer_token.is_none()) => {
                ensure!(
                    self.peers.contains_key(&n),
                    "node {n} is none of the cell's"
                );
                if h.incarnation == Some(COPY) {
                    return self.send_copy(t);
                }
                End::Peer(n)
            }
            // (a client's token makes no peer, and one that says it is none is no client)
            (Some(n), _) => bail!("a token that does not make a peer of node {n}"),
            _ if own => End::Client,
            (_, Some(i)) => End::Scoped(i),
            _ => match Presented::parse(&h.token, digest) {
                // (anyone may give what looks like a key: one more of the `strangers` till it is known, so
                // that those who do keep no client out)
                Some(k) if crate::edition::is_set() => {
                    let end = End::Asked(self.now, self.next_id);
                    self.park(None, Ask::Key(k), (t, f.req_id));
                    let c = self.conns.get_mut(&t).context("gone")?;
                    c.end = end;
                    return Ok(());
                }
                _ => bail!("a token that opens nothing"),
            },
        };
        self.welcome((t, f.req_id), end)
    }

    /// `to`'s hello gave key `k`: it is let in if the edition has it. `sure`: this node applied all that
    /// was committed when it asked, so a key that was taken back before is not taken here.
    pub fn keyed(&mut self, to: (usize, u64), k: Presented, sure: bool) {
        if !sure || self.core.table.edition.opens(&k, self.times().1).is_none() {
            let why = match sure {
                true => "forbidden: a key that opens nothing",
                false => "this node cannot say what the key opens: ask another",
            };
            self.error(to, why);
            if let Some(c) = self.conns.get_mut(&to.0) {
                c.closing = true;
            }
            return;
        }
        // (what it sent since was not read)
        self.ready.push(to.0);
        let let_in = self.welcome(to, End::Key(k));
        if let Err(e) = let_in.and_then(|()| self.take(to.0)) {
            self.close(to.0, &format!("{e:#}"));
        }
    }

    // Limitation: every connection is looked at for each new client; count them if thousands
    // connect at once
    fn clients(&self) -> usize {
        self.conns.values().filter(|c| c.end.is_client()).count()
    }

    fn welcome(&mut self, (t, id): (usize, u64), end: End) -> Result<()> {
        self.strangers.leave(t);
        let v = PEER_PROTOCOL.to_le_bytes().to_vec();
        self.send(t, Kind::Ack, id, &[v.into()]);
        let mine = end.pays();
        let its = |c: &&Conn| c.end.pays() == mine;
        // (`Readers` is a rate's, never a connection's: `End::pays`)
        let others = match mine {
            Payer::Cell => false,
            Payer::Token(_) => self.cfg.tokens.len() > 1 || crate::edition::is_set(),
            Payer::Tenant(_) | Payer::Readers(_) => true,
        };
        // (an operator gets in though the others have all that they may)
        let most = self.cfg.max_conns;
        let all = match mine {
            Payer::Cell => most,
            _ => most - most / 32,
        };
        match end {
            End::Peer(n) => self.link(t, n),
            _ if self.clients() >= all => bail!("too many connections"),
            // (else one that opens them all leaves the others none)
            _ if others && self.conns.values().filter(its).count() >= most.div_ceil(2) => {
                bail!("too many connections of one token or tenant: it may have half of max_conns")
            }
            end => self.conns.get_mut(&t).context("gone")?.end = end,
        }
        Ok(())
    }

    /// By what this node would show what it has now.
    pub fn by(&self) -> By {
        let t = &self.core.table;
        By {
            until: self.core.until(),
            seen: (self.run, t.gone, t.marks.changes),
        }
    }

    /// Whether what was looked at by `by` may be shown now.
    pub fn shows(&self, by: By) -> bool {
        self.core.mono < by.until || self.core.fresh() && by.seen == self.by().seen
    }

    /// A request of `t`'s waits, and holds so much.
    pub fn waits_for(&mut self, t: usize, held: usize) {
        if let Some(c) = self.conns.get_mut(&t) {
            c.asks += held;
            c.waits += 1;
        }
    }

    /// And no more.
    pub fn let_go(&mut self, t: usize, held: usize) {
        if let Some(c) = self.conns.get_mut(&t) {
            c.asks -= held;
            c.waits -= 1;
        }
    }

    fn read_for(&mut self, job: &Job) {
        if let Who::Client((t, _), _) = job.who {
            self.let_go(t, job.held);
        }
    }

    /// Held for all clients, but for the parts of frames.
    fn unread_all(&self) -> usize {
        let clients = self.conns.values().filter(|c| c.of_client());
        clients.map(Conn::unread).sum()
    }

    /// Held for all clients.
    fn unsent(&self) -> usize {
        let clients = self.conns.values().filter(|c| c.of_client());
        clients.map(Conn::holds).sum()
    }

    /// Closes clients of whoever has the node hold the most, while it is too much together: by who pays, or many
    /// connections of one that read nothing would have another closed for one large answer.
    fn shed(&mut self) {
        let mut sum = self.unread_all();
        let most = self.all_out;
        if sum <= most {
            return;
        }
        let mut of = FxHashMap::<Payer, usize>::default();
        let clients = || self.conns.iter().filter(|(_, c)| c.of_client());
        clients().for_each(|(_, c)| *of.entry(c.end.pays()).or_default() += c.unread());
        // (who holds nothing is not closed for it, whoever it pays with)
        let mut all: Vec<_> = clients()
            .filter(|(_, c)| c.unread() > 0)
            .map(|(&t, c)| (of[&c.end.pays()], c.unread(), t))
            .collect();
        all.sort_unstable();
        while let Some((_, n, t)) = all.pop().filter(|_| sum > most) {
            say!(
                "a client is closed: {n} bytes of answers it did not read, and requests that wait, are held for it, and {sum} for all"
            );
            self.close(t, "it reads too little");
            sum -= n;
        }
    }

    /// Has a thread read for `who`, by what holds `held` bytes.
    pub fn job(&mut self, who: Who, held: usize, run: Run) {
        let room = match who {
            Who::Client((t, _), _) => self.conns.get(&t).map(|c| c.room.clone()),
            _ => None,
        };
        // (a view was made on the loop)
        self.made += held;
        self.job_in(room, self.by(), who, held, run);
    }

    /// And with no look at whether its client reads: the answer is small, and others wait for it.
    /// `by`: as what `run` has was taken from the table.
    pub fn small_job(&mut self, by: By, who: Who, run: Run) {
        self.job_in(None, by, who, 0, run);
    }

    fn job_in(&mut self, room: Option<Arc<ConnRoom>>, by: By, who: Who, held: usize, run: Run) {
        let (size, of) = (self.size, self.run);
        let held = held + size + HELD;
        if let Who::Client((t, _), _) = who {
            self.waits_for(t, held);
        }
        self.send_job(Job {
            who,
            held,
            size,
            of,
            run,
            room,
            by,
        });
    }

    fn send_job(&mut self, job: Job) {
        self.away += 1;
        let same = matches!(job.who, Who::Same { .. }) as usize;
        // (the files as they are now, not as when it was asked)
        let (segs, store) = (self.core.segs.clone(), self.core.wal.store.clone());
        let of = match job.who {
            Who::Client((t, _), _) => Some(t),
            Who::Feed(id) => self.feeds.get(&id).map(|f| f.to.0),
            Who::Fork(_, t) => Some(t),
            Who::Same { .. } => None,
        };
        let lane = of.and_then(|t| self.conns.get(&t));
        let lane = lane.map_or(Payer::Cell, |c| c.end.pays());
        self.jobs[same].send(lane, (job, segs, store));
    }

    pub fn park(&mut self, at: Option<u64>, ask: Ask, to: (usize, u64)) {
        let id = self.next_id;
        self.next_id += 1;
        let until = self.now + Duration::from_millis(self.cfg.rpc_timeout_ms);
        let own = at.is_some();
        let early = matches!(ask, Ask::Early(_));
        let held = HELD + self.size;
        self.waits_for(to.0, held);
        if let Some(c) = self.conns.get_mut(&to.0) {
            c.early += early as usize;
        }
        let p = Parked {
            at,
            own,
            until,
            ask,
            held,
            to,
        };
        self.asks |= at.is_none() && p.asks();
        self.parked.insert(id, p);
    }

    // ---- metrics ----

    /// Why `/ready` says no, if it does.
    fn unready(&self) -> Option<Cow<'static, str>> {
        if let Some(at) = self.replay.as_ref().and_then(|r| r.rec.status()) {
            return Some(format!("recovering: {at}").into());
        }
        if self.core.leader().is_none() {
            return Some("no leader".into());
        }
        // (`caught` once since it started, or since it took a peer's files: not "nothing behind",
        // which is never so for long under load)
        (!self.caught || self.copying || !self.core.fresh()).then_some("behind".into())
    }

    /// The leader that a client may go to by this node's word, and the term it is in: none while this node is
    /// behind, unless it leads (rules `level` and `leads` of `CellTold`,
    /// crates/models/src/cell_told.rs).
    pub fn follows(&self) -> Follows {
        let says = self.core.leads() || self.unready().is_none();
        Follows {
            leader: self.core.leader().filter(|_| says),
            term: self.core.term(),
        }
    }

    /// Whether it is cut off: it knows of no leader, nor hears any peer. The others have a leader soon, and
    /// who asked goes to them. (One that hears a peer may have a leader in a moment)
    fn alone(&self) -> bool {
        let hears = |p: &leader0_export::config::PeerConfig| self.hears(p.id);
        self.core.leader().is_none() && !self.cfg.peers.iter().any(hears)
    }

    /// Whether peer `n` is linked and said something lately.
    pub fn hears(&self, n: u32) -> bool {
        let conn = self.links.get(&n).and_then(|t| self.conns.get(t));
        conn.is_some_and(|c| self.now - c.heard < QUIET)
    }

    fn http(&mut self, t: usize) {
        let Some(c) = self.conns.get_mut(&t) else {
            return;
        };
        let text = String::from_utf8_lossy(c.wire.text()).into_owned();
        if c.closing || !text.contains("\r\n\r\n") {
            if text.len() > MAX_HELLO {
                self.close(t, "no request");
            }
            return;
        }
        let path = text.split(' ').nth(1).unwrap_or("");
        let (code, body) = match path {
            "/metrics" if std::mem::replace(&mut c.scraped, true) => return,
            "/metrics" => {
                let mut lags = Lags::new(&self.cfg);
                self.walks.push_back(Box::new(move |n| {
                    let all = lags.step(&n.core.table, &n.cfg, n.now_ms, PIECE);
                    if all {
                        let page = n.scrape(&lags);
                        n.page(t, "200 OK", &page);
                    }
                    all
                }));
                return;
            }
            "/live" => ("200 OK", "ok\n".into()),
            // (`/health`: what leader0's testkits and probes ask)
            "/ready" | "/health" => match self.unready() {
                None => ("200 OK", "ok\n".into()),
                Some(why) => ("503 Service Unavailable", format!("{why}\n")),
            },
            _ => ("404 Not Found", String::new()),
        };
        self.page(t, code, &body);
    }

    fn page(&mut self, t: usize, code: &str, body: &str) {
        let Some(c) = self.conns.get_mut(&t) else {
            return;
        };
        let head = format!(
            "HTTP/1.1 {code}\r\ncontent-type: text/plain; version=0.0.4\r\ncontent-length: {}\r\n\
             connection: close\r\n\r\n",
            body.len()
        );
        c.wire.raw(head.as_bytes());
        c.wire.raw(body.as_bytes());
        c.closing = true;
        self.dirt(t);
    }

    fn scrape(&mut self, lags: &Lags) -> String {
        let s = self.core.wal.stats();
        // (by what batches are stamped with)
        let held = self.times().1.saturating_sub(self.cfg.gap_held_ms);
        let segments = self.core.wal.sealed().len() as u64;
        self.gone = self.gone.max(self.core.table.left.oldest);
        let n = &self.count;
        let (mut o, mut last) = (String::new(), String::new());
        let mut put = |name: &str, v: u64| {
            let bare = name.split('{').next().unwrap_or(name);
            let kind = match bare.ends_with("_total") || bare.ends_with("_count") {
                true => "counter",
                false => "gauge",
            };
            if std::mem::replace(&mut last, bare.into()) != bare {
                o += &format!("# TYPE {bare} {kind}\n");
            }
            o += &format!("{name} {v}\n");
        };
        let commit = label(option_env!("LEADER0_COMMIT").unwrap_or("unknown"));
        let version = env!("CARGO_PKG_VERSION");
        put(
            &format!(
                "leader0_build_info{{edition=\"cell\",version=\"{version}\",commit=\"{commit}\"}}"
            ),
            1,
        );
        if let Some((free, capacity)) = leader0_export::disk::volume(&self.cfg.data_dir) {
            put("leader0_data_dir_free_bytes", free);
            put("leader0_data_dir_capacity_bytes", capacity);
        }
        put(
            "leader0_requests_total{kind=\"append\",outcome=\"ok\"}",
            n.ok[0],
        );
        put(
            "leader0_requests_total{kind=\"replicate\",outcome=\"ok\"}",
            n.ok[1],
        );
        // (reads are control's too: no client sends today's frame for a read)
        for (kind, of) in [
            ("read", [0; 2]),
            ("control", n.asked),
            ("subscribe", n.subscribed),
        ] {
            for (outcome, n) in ["ok", "error"].iter().zip(of) {
                let l = format!("{{kind=\"{kind}\",outcome=\"{outcome}\"}}");
                put(&format!("leader0_requests_total{l}"), n);
            }
        }
        put("leader0_append_frames_total", n.frames[0]);
        put("leader0_replicate_frames_total", n.frames[1]);
        put("leader0_forwarded_total", n.forwarded);
        put("leader0_refused_past_a_loss_total", n.lost);
        put("leader0_fsyncs_total", n.fsyncs);
        put("leader0_retention_seconds_count", n.retentions);
        put("leader0_retention_oldest_entry", self.gone);
        put(
            "leader0_recovery_truncated_bytes",
            s.recovery_truncated_bytes,
        );
        put(
            "leader0_recovery_truncated_records",
            s.recovery_truncated_records,
        );
        put("leader0_spares_zeroed_total", s.spares_zeroed);
        put("leader0_wal_bytes", s.log_bytes);
        put(
            "leader0_logs_held_at_gap",
            self.core.table.gaps(held) as u64,
        );
        put(
            "leader0_batches_forgotten_at_gap_total",
            self.core.table.forgot,
        );
        put("leader0_under_replicated_batches", self.core.behind());
        put("leader0_segments", segments);
        put("leader0_streams", self.core.table.named() as u64);
        put("leader0_unsent_bytes", self.unsent() as u64);
        put("leader0_streams_leaving", 0);
        if let Some(cap) = self.cfg.retention_bytes {
            put("leader0_retention_bytes_limit", cap);
        }
        put("leader0_copy_no_room", self.cramped as u64);
        let waits = self.core.waits_for_peers();
        put("leader0_waits_for_peers", waits as u64);
        put("leader0_starts_without_a_peer_total", self.core.went_on);
        for (file, i, ends) in self.tls.iter().flat_map(|t| t.expiries()) {
            let left = u64::try_from(ends - (wall() / 1000) as i64).unwrap_or(0);
            let of = format!("{{file=\"{file}\",index=\"{i}\"}}");
            put(
                &format!("leader0_tls_certificate_expires_seconds{of}"),
                left,
            );
        }
        put("leader0_commit_delay_waits_total", 0);
        put("leader0_looked", (self.looked && self.core.formed()) as u64);
        for n in self.peers.keys() {
            let up = self.links.contains_key(n) as u64;
            put(&format!("leader0_peer_up{{peer=\"{n}\"}}"), up);
        }
        let disk = |name: &str| format!("leader0_write_gate_{name}{{resource=\"disk\"}}");
        let log = |name: &str| format!("leader0_write_gate_{name}{{resource=\"log\"}}");
        put(&disk("closed"), !self.core.takes() as u64);
        put(&log("closed"), self.no_room as u64);
        put(&disk("unknown"), self.free.is_none() as u64);
        put(&disk("refused_total"), self.refused[0]);
        put(&log("refused_total"), self.refused[1]);
        if let Some(k) = &self.core.keys {
            put(
                "leader0_dedup_window_seconds",
                k.window_s(self.times().1 / 1000),
            );
            put("leader0_dedup_entries{state=\"indexed\"}", k.len as u64);
            put("leader0_dedup_entries{state=\"pending\"}", 0);
            put("leader0_dedup_memory_bytes", k.bytes());
            let capped = |of: &str| format!("leader0_dedup_capped_ids_total{{dropped=\"{of}\"}}");
            put(&capped("window"), k.capped - k.capped_now);
            put(&capped("second"), k.capped_now);
        }
        for (who, most) in self.core.cfg.shares.all() {
            let of = format!("{{prefix=\"{}\"}}", label(who));
            put(&format!("leader0_share_bytes{of}"), self.core.count.of(who));
            put(&format!("leader0_share_bytes_limit{of}"), most);
            let n = self.full.get(&Shares::number(who)).map_or(0, |f| f.0);
            put(&format!("leader0_share_refused_total{of}"), n);
        }
        put("leader0_leads", self.core.leads() as u64);
        put("leader0_term", self.core.term());
        put("leader0_applied_entry", self.core.applied);
        let m = self.core.members();
        put("leader0_voters", m.voters.len() as u64);
        put("leader0_voters_changing", self.core.changing() as u64);
        // (by the names that today's runbooks and alerts have: the cell's one log is its control plane.
        // Limitation: a node confirms its copy as long as it knows of a leader; by the lease, once
        // there is one)
        put(
            "leader0_control_leader_known",
            self.core.leader().is_some() as u64,
        );
        put("leader0_control_leader", self.core.leads() as u64);
        let me = self.core.me;
        put("leader0_control_rejoining", !m.voters.contains(&me) as u64);
        put(
            "leader0_control_confirm_age_seconds",
            self.now.saturating_duration_since(self.led_at).as_secs(),
        );
        // (what comes while no leader is known is let go of soon, and none of it is written)
        let since = self.core.oldest_wait().unwrap_or(self.mono);
        let since = since.min(self.knew);
        put(
            "leader0_control_commit_wait_seconds",
            self.mono.saturating_sub(since) / 1000,
        );
        put("leader0_control_terms_led_total", self.core.led.0);
        if crate::edition::is_set() {
            put(
                "leader0_audit_pending",
                self.core.table.edition.owes() as u64,
            );
            put("leader0_audit_records_total", self.core.noted);
        }
        if self.archive.is_some() {
            // (rounded up, and from the oldest owed entry to the newest applied: neither is 0 while
            // a client's entry is not in the archive, however new it is)
            let (late, owed) = match self.core.unstored() {
                Some((at, since)) => (
                    self.now_ms.saturating_sub(since).max(1).div_ceil(1000),
                    (self.core.applied + 1).saturating_sub(at),
                ),
                None => (0, 0),
            };
            put("leader0_archived_entry", self.core.table.left.stored);
            // (by the names, and the label, that the mesh has: a cell has one destination)
            let of = |name: &str| format!("leader0_archive_{name}{{destination=\"default\"}}");
            put(&of("lag_seconds"), late);
            put(&of("owed_entries"), owed);
            put(&of("failures_total"), n.unstored);
            put(&of("chunks_total"), n.chunks);
        }
        // (by the token's prefixes, never the token: a secret; tokens with the same prefixes count
        // together, and the unscoped token is `*`)
        let by_prefix = |of: &FxHashMap<Payer, [u64; 2]>| {
            let first = of.get(&Payer::Cell).copied().unwrap_or_default();
            let mut by = BTreeMap::from([("*".to_string(), first)]);
            for (i, t) in self.cfg.tokens.iter().enumerate() {
                let sum = by.entry(t.prefixes.join(",")).or_default();
                let of = of.get(&Payer::Token(i)).copied().unwrap_or_default();
                (sum[0], sum[1]) = (sum[0] + of[0], sum[1] + of[1]);
            }
            // (a tenant whose keys were counted, by the prefix that they all have)
            for (p, of) in of {
                let Some(p) = p.prefix() else { continue };
                let sum = by.entry(p).or_default();
                (sum[0], sum[1]) = (sum[0] + of[0], sum[1] + of[1]);
            }
            by
        };
        for (of, names) in [
            (&n.rated, ["rate_wait_microseconds", "over_rate"]),
            (&n.traffic, ["appends", "append_bytes"]),
        ] {
            let by = by_prefix(of);
            for (i, what) in names.iter().enumerate() {
                for (name, n) in &by {
                    let name = label(name);
                    put(
                        &format!("leader0_token_{what}_total{{token=\"{name}\"}}"),
                        n[i],
                    );
                }
            }
        }
        for (i, what) in ["lag_events", "commit_age_seconds"].iter().enumerate() {
            for (of, n) in &lags.groups {
                put(&format!("leader0_group_{what}{of}"), n[i]);
            }
        }
        for (i, what) in ["positions", "lag_events"].iter().enumerate() {
            for (k, n) in &lags.classes {
                let k = label(k);
                put(&format!("leader0_class_{what}{{stream=\"{k}\"}}"), n[i]);
            }
        }
        o += &self.local.metrics(self.times().1);
        if let Some(e) = &self.export {
            e.x.metrics(&mut o);
        }
        o += "# TYPE leader0_append_seconds histogram\n";
        for (h, is) in self.times.append.iter().zip(crate::serve::OUTCOMES) {
            h.render(
                &mut o,
                "leader0_append_seconds",
                &format!("outcome=\"{is}\""),
                1e9,
            );
        }
        o += "# TYPE leader0_loop_turn_seconds histogram\n";
        (self.times.step).render(&mut o, "leader0_loop_turn_seconds", "", 1e9);
        o += "# TYPE leader0_fsync_seconds histogram\n";
        (self.times.fsync).render(&mut o, "leader0_fsync_seconds", "", 1e9);
        o
    }
}

#[cfg(test)]
pub mod model_node;
