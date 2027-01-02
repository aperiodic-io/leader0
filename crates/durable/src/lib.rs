//! The Durable Streams protocol (https://github.com/durable-streams/durable-streams,
//! PROTOCOL.md "DRAFT v1.0") at `/v1/stream/{name}` on the HTTP door: PUT, POST, GET, HEAD
//! and DELETE.
//!
//! - **A name is the tenant's**: `/v1/stream/{name}` is the stream `{name}` under the tenant's
//!   first prefix (`acme/` + `chat-1`), so two tenants' `chat-1` are two streams.
//! - **Every stream here is an owned stream** whose owner this gateway holds (`Http::claim`'s
//!   `Owner`). The offset is the event's dense sequence number, zero-padded (`offset`), so
//!   offsets sort as the stream does.
//! - **Each event is tagged** (`Item`): `d` and a message's bytes, or `c` and a control event
//!   (JSON, `Control`). Sequence number 0 is the stream's config (content type, TTL, expiry).
//!   A batch that says more than its messages (a producer's identity, a `Stream-Seq`, a close)
//!   starts with a control event in the same owner append, so it is stored or not with them
//!   (model rule `stamp_in_batch`, crates/models/src/durable.rs).
//! - **Producers** (`Producer-Id`, `-Epoch`, `-Seq`) are batch identity (writer, epoch,
//!   first seq): the table (`Producers`) is built from the log when the gateway takes
//!   the stream over (model rule `rescan`), and an append refused because another gateway took
//!   over takes it over again and decides again (rule `redecide`). A retry of a stored batch
//!   with other bytes is a conflict, not a duplicate (rule `compare_bytes`).
//! - **Any gateway serves a stream**: writes through any are right (each takeover fences the
//!   last), and a read says `Stream-Up-To-Date` only if its gateway's owner is proven to hold
//!   the stream since the read began (`proven`, model rule `prove_tail`). One that lost it
//!   takes the stream over again to answer, once a `REFRESH` a gateway, whoever reads: the read
//!   waits for that. Where the nodes do not say, a read gives what it has, not marked, or 503.
//!   Limitation: gateways that serve one stream take it over from each other, a read of its
//!   log each time (a writer's append is refused, 503, if other gateways' readers take
//!   the stream again while its own loads: the more gateways and the longer the log, the
//!   likelier), and HEAD, and a read-only token's offset past the tail, are
//!   answered by what the gateway last knew: route a stream's requests to one gateway (by
//!   name) where it can be done; a read of the nodes that proves the tail with no claim if
//!   several must serve one stream's readers often.
//! - **A takeover starts from a checkpoint** (`Snapshot`), which the door puts in a stream's
//!   log every so many bytes, so a long stream is not read whole (`load`; its rules are in
//!   crates/models/src/stream_state.rs).
//!
//! Beyond the protocol, for a client that asks (one that does not sees no change):
//! - `Stream-Expected-Offset: <offset>` on POST: stored only if the stream ends there, else 409
//!   with where it ends (`Stream-Next-Offset`), which is not a closed stream's 409
//!   (`Stream-Closed`).
//! - `?message=<n>` and `?last=<n>` on GET, in place of `offset`: from the `n`th message (the
//!   first is 0), or the last `n`. The answer says its first message's number
//!   (`Stream-Message`), and HEAD how many there are (`Stream-Messages`).
//! - **Forks** (`Stream-Forked-From`) are by copy (`fork`, over `leader0_client_agents::fork`): a source
//!   deleted is gone, not kept for its forks. The subscription APIs (`__ds`) are not served
//!   (spec/README.md).
#![forbid(unsafe_code)]

use bytes::Bytes;
use std::collections::HashMap;

/// The offset of sequence number `seq`: 20 digits, so that offsets sort as the stream does.
pub fn offset(seq: u64) -> String {
    format!("{seq:020}")
}

/// Where a read starts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum At {
    /// `-1`, or no offset: the stream's start.
    Start,
    /// `now`: its tail.
    Now,
    Seq(u64),
    /// The message of this number, from 0.
    Message(u64),
    /// The last so many messages.
    Last(u64),
}

/// An offset a client sent: `-1`, `now`, or one `offset` gave. None: not an offset.
pub fn parse_offset(s: &str) -> Option<At> {
    match s {
        "-1" => Some(At::Start),
        "now" => Some(At::Now),
        _ if s.len() == 20 && s.bytes().all(|b| b.is_ascii_digit()) => s.parse().ok().map(At::Seq),
        // (the start as the reference server writes it, which its conformance suite sends)
        "0000000000000000_0000000000000000" => Some(At::Seq(0)),
        _ => None,
    }
}

/// `Stream-Cursor` (PROTOCOL.md 10.1): the 20-second interval since 2024-10-09 that `now_ms`
/// is in; strictly past `given` (the client's) if that is not behind it, by `jitter_s`
/// (1 to 3600 seconds) in intervals.
pub fn cursor(now_ms: u64, given: Option<u64>, jitter_s: u64) -> u64 {
    /// 2024-10-09T00:00:00Z in ms, and the interval.
    const EPOCH_MS: u64 = 1_728_432_000_000;
    const INTERVAL_MS: u64 = 20_000;
    let now = now_ms.saturating_sub(EPOCH_MS) / INTERVAL_MS;
    match given {
        Some(g) if g >= now => g + jitter_s.div_ceil(INTERVAL_MS / 1000).max(1),
        _ => now,
    }
}

/// `Stream-TTL`: a non-negative decimal integer with no sign, point or leading zero.
pub fn ttl(s: &str) -> Option<u64> {
    let digits = !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    (digits && (s == "0" || !s.starts_with('0'))).then(|| s.parse().ok())?
}

/// A `Stream-Closed` header says closed only as `true`, in any case.
pub fn says_true(v: Option<&str>) -> bool {
    v.is_some_and(|v| v.eq_ignore_ascii_case("true"))
}

/// The messages of a body: the body itself, or in JSON mode each element of a top-level array
/// (one level), else the value. Err: not JSON, or an empty array where one is refused.
pub fn messages(json: bool, body: &[u8], empty_ok: bool) -> Result<Vec<Bytes>, &'static str> {
    use serde_json::value::RawValue;
    if !json {
        return Ok(vec![Bytes::copy_from_slice(body)]);
    }
    let v: &RawValue = serde_json::from_slice(body).map_err(|_| "the body is not JSON")?;
    let raw = |v: &RawValue| Bytes::copy_from_slice(v.get().as_bytes());
    if !v.get().starts_with('[') {
        return Ok(vec![raw(v)]);
    }
    let all: Vec<&RawValue> = serde_json::from_str(v.get()).map_err(|_| "the body is not JSON")?;
    match all.is_empty() && !empty_ok {
        true => Err("an empty JSON array appends nothing"),
        false => Ok(all.into_iter().map(raw).collect()),
    }
}

/// A stream's config, at sequence number 0.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Config {
    pub content_type: String,
    pub ttl_s: Option<u64>,
    /// Stream-Expires-At, in ms since the Unix epoch.
    pub expires_ms: Option<u64>,
    /// This incarnation of the name (a delete and a create make another): ETags name it.
    pub id: u64,
    /// When it was created, in ms since the Unix epoch (`Stream-TTL` counts from the last
    /// write: this, or a batch's `at_ms`).
    #[serde(default)]
    pub created_ms: u64,
    /// A fork's: the stream forked from, the sequence number it was forked at, and the bytes
    /// of the message there it took (a binary sub-offset).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fork: Option<(String, u64, u64)>,
}

/// A control event.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum Control {
    Config(Config),
    /// What a batch says beside its messages.
    Batch {
        producer: Option<(String, u64, u64, u64)>,
        stream_seq: Option<String>,
        closed: bool,
        /// When it was stored, in ms since the Unix epoch.
        #[serde(default)]
        at_ms: u64,
    },
}

/// A stored event.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Item {
    Data(Bytes),
    Control(Control),
    /// A fork's event (`leader0_client_agents::fork_event`), as `leader0_client_agents::fork` wrote it.
    Fork(Bytes),
}

impl Item {
    pub fn encode(&self) -> Vec<u8> {
        match self {
            Item::Data(b) => [&b"d"[..], b].concat(),
            Item::Control(c) => [&b"c"[..], &serde_json::to_vec(c).expect("JSON")].concat(),
            Item::Fork(b) => b.to_vec(),
        }
    }

    /// None: not an event of a Durable Streams stream.
    pub fn decode(b: &[u8]) -> Option<Item> {
        match b.split_first()? {
            (b'd', rest) => Some(Item::Data(Bytes::copy_from_slice(rest))),
            (b'c', rest) => serde_json::from_slice(rest).ok().map(Item::Control),
            (b'{', _) => serde_json::from_slice::<serde_json::Value>(b)
                .ok()
                .filter(|v| v["type"] == "fork")
                .map(|_| Item::Fork(Bytes::copy_from_slice(b))),
            _ => None,
        }
    }
}

/// What a producer's request is answered with (PROTOCOL.md 5.2.1, with batch identity).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Decision {
    /// Store it (200).
    Append,
    /// Stored already, with these bytes (204); the producer's highest seq.
    Duplicate(u64),
    /// Its identity names other bytes (409).
    Conflict,
    /// 403: the producer's epoch now.
    Stale(u64),
    /// 409: the seq expected.
    Gap(u64),
    /// 400: a new epoch starts at seq 0.
    NewEpochNotAtZero,
    /// Stored, before the checkpoint this table came from says with which bytes: the whole log
    /// does (`whole`).
    Older,
}

/// A producer's epoch, and the hash of each of its batches of that epoch, by seq from `base`
/// (a checkpoint holds its last ones alone).
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Producer {
    pub epoch: u64,
    pub base: u64,
    pub hashes: Vec<u64>,
}

/// Every producer's state, as the log says it.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Producers(pub HashMap<String, Producer>);

impl Producers {
    pub fn decide(&self, id: &str, epoch: u64, seq: u64, hash: u64) -> Decision {
        let fresh = || match seq {
            0 => Decision::Append,
            _ => Decision::NewEpochNotAtZero,
        };
        let Some(p) = self.0.get(id) else {
            return fresh();
        };
        let next = p.base + p.hashes.len() as u64;
        let held = seq.checked_sub(p.base).map(|i| p.hashes.get(i as usize));
        match (epoch.cmp(&p.epoch), held.flatten()) {
            (std::cmp::Ordering::Less, _) => Decision::Stale(p.epoch),
            (std::cmp::Ordering::Greater, _) => fresh(),
            _ if held.is_none() => Decision::Older,
            (_, Some(&h)) if h == hash => Decision::Duplicate(next - 1),
            (_, Some(_)) => Decision::Conflict,
            _ if seq == next => Decision::Append,
            _ => Decision::Gap(next),
        }
    }

    /// The batch is stored (it was decided `Append`, here or by the gateway that wrote it).
    pub fn stored(&mut self, id: &str, epoch: u64, seq: u64, hash: u64) {
        let p = self.0.entry(id.into()).or_default();
        if epoch != p.epoch {
            *p = Producer {
                epoch,
                ..Producer::default()
            };
        }
        if seq == p.base + p.hashes.len() as u64 {
            p.hashes.push(hash);
        }
    }

    /// The same with each producer's last `most` batches alone: what a checkpoint holds.
    pub fn recent(&self, most: usize) -> Producers {
        let last = |p: &Producer| {
            let cut = p.hashes.len().saturating_sub(most);
            Producer {
                epoch: p.epoch,
                base: p.base + cut as u64,
                hashes: p.hashes[cut..].to_vec(),
            }
        };
        Producers(self.0.iter().map(|(id, p)| (id.clone(), last(p))).collect())
    }
}

/// Where a stream's messages are among its events, some of which are the door's own.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Numbers {
    /// How many messages the stream holds.
    pub messages: u64,
    /// For each event that is no message, in order, how many messages are before it.
    others: Vec<u64>,
    /// How many such events are before those of `others`, and the first message past them
    /// (0 of either: `others` has them all; a checkpoint holds the last ones alone).
    before: u64,
    from: u64,
}

impl Numbers {
    /// The log's next event: a message or not.
    pub fn next(&mut self, message: bool) {
        match message {
            true => self.messages += 1,
            false => self.others.push(self.messages),
        }
    }

    /// The sequence number of message `n`, or of the first event past the last message if there
    /// are `n` in all. None: from before the checkpoint this came from (`whole` knows).
    pub fn seq(&self, n: u64) -> Option<u64> {
        let others = self.others.partition_point(|&m| m <= n) as u64;
        (n >= self.from).then_some(n + self.before + others)
    }

    /// The same with the last `most` of `others` alone: what a checkpoint holds.
    pub fn recent(&self, most: usize) -> Numbers {
        let cut = self.others.len().saturating_sub(most);
        Numbers {
            messages: self.messages,
            others: self.others[cut..].to_vec(),
            before: self.before + cut as u64,
            from: self.others[..cut].last().map_or(self.from, |&m| m),
        }
    }
}

/// The format `Snapshot::durable_streams` says. A takeover reads the whole log past one it does
/// not know.
const SNAPSHOT: u32 = 1;
/// Of each producer's batches, and of the events that are no messages, a checkpoint holds the
/// last so many: a retry, or a read by number, from before them reads the whole log.
const RECENT: usize = 1024;

/// What the log says before a checkpoint, which is this (`ControlEvent::Checkpoint`'s state).
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
struct Snapshot {
    /// `SNAPSHOT`.
    durable_streams: u32,
    config: Config,
    closed: bool,
    closed_by: Option<(String, u64, u64)>,
    producers: Producers,
    stream_seq: Option<String>,
    numbers: Numbers,
}

impl Snapshot {
    /// A checkpoint's state, if it is one of the door's that it knows.
    fn of(state: serde_json::Value) -> Option<Snapshot> {
        let s: Snapshot = serde_json::from_value(state).ok()?;
        (s.durable_streams == SNAPSHOT).then_some(s)
    }

    /// The same of an event's bytes.
    fn decode(b: &[u8]) -> Option<Snapshot> {
        let ControlEvent::Checkpoint { state } = ControlEvent::parse(b)? else {
            return None;
        };
        Snapshot::of(state)
    }
}

// The door: the requests, served by an owner this gateway holds.

use base64::Engine;
use http_body_util::{BodyExt, Full, StreamBody};
use hyper::body::{Frame, Incoming};
use hyper::header::{CONTENT_LENGTH, CONTENT_TYPE, ETAG, IF_NONE_MATCH, LOCATION};
use hyper::{Method, Request, Response, StatusCode};
use leader0_client::Client;
use leader0_client::owned::{ControlEvent, Owner};
use leader0_client_agents::ForkRefused;
use leader0_gateway::admit::Use;
use leader0_gateway::http::{
    Body, CLAIM_BYTES, Http, Refusal, Tenant, named, params, percent_decode, refusal_body,
};
use leader0_wire::proto::{MAX_EVENTS_PER_BATCH, OwnerCode, Refused as OwnerRefused};
use std::convert::Infallible;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Where the protocol's streams are: `/v1/stream/{name}`, the conformance suite's layout.
pub const PATH: &str = "/v1/stream/";
/// How long a long poll waits for an append before it answers 204.
/// (Under the conformance suite's 5 s for a long poll on an empty stream.)
pub const LONG_POLL: Duration = Duration::from_secs(3);
/// An SSE response ends after this (PROTOCOL.md 5.8: about every 60 s), and its reader
/// comes back from the last `streamNextOffset`.
pub const SSE_FOR: Duration = Duration::from_secs(60);
/// Bytes of messages a read gathers before it answers (and says it is not up to date).
const READ_BYTES: u32 = 1 << 20;
/// A read takes a stream over again to answer at most this often (`Held::may_refresh`).
const REFRESH: Duration = Duration::from_secs(1);
/// The most bytes of a body over the limit read before it is refused (`body`).
const DRAIN: usize = 16 << 20;
/// The door checkpoints a stream once it stored this many bytes since the last, and
/// `CHECKPOINT_RATIO` times the last one's own: about what a takeover reads at most.
const CHECKPOINT_EVERY: u64 = 1 << 20;
const CHECKPOINT_RATIO: u64 = 4;
/// Producer-Epoch and Producer-Seq are at most this (JavaScript's safe integers).
const MAX_SAFE: u64 = (1 << 53) - 1;

/// The streams this door serves: each one's state, behind its own lock, and its length for
/// the readers waiting on it.
#[derive(Default)]
pub struct Streams {
    held: parking_lot::Mutex<leader0_gateway::lru::Lru<String, Arc<Held>>>,
}

struct Held {
    /// None: not loaded (never, or since a delete or a failed append). Reads of a stream
    /// loaded share it; loading, appending and deleting have it alone.
    ds: tokio::sync::RwLock<Option<Ds>>,
    /// The log's length, sent after each append (and a delete): what live reads wait on.
    tail: tokio::sync::watch::Sender<u64>,
    /// When a read last took the stream over to answer (`may_refresh`).
    refreshed: parking_lot::Mutex<Option<Instant>>,
    /// When a read last took it over again as another gateway had it (`retake_in`).
    retaken: parking_lot::Mutex<Option<Instant>>,
    /// The last look at whether an owner held here still holds the stream (`proven`).
    looked: tokio::sync::Mutex<Option<Look>>,
}

/// A look at the nodes: the owner's epoch, when it began, and what they said (None: no answer).
type Look = (u64, Instant, Option<bool>);

impl Held {
    /// Whether a read may take the stream over to answer now: not within `REFRESH` of the
    /// last that did (a reader that asks in a loop takes it over once a `REFRESH` at most).
    fn may_refresh(&self) -> bool {
        let mut last = self.refreshed.lock();
        let may = last.is_none_or(|t| leader0_gateway::clock::elapsed(t) >= REFRESH);
        if may {
            *last = Some(leader0_gateway::clock::now());
        }
        may
    }

    /// None: a read may take the stream over again now, from the gateway that took it. Else how
    /// long until one may: `REFRESH` after the last that did.
    fn retake_in(&self) -> Option<Duration> {
        let mut last = self.retaken.lock();
        let left = last.and_then(|t| REFRESH.checked_sub(leader0_gateway::clock::elapsed(t)));
        let left = left.filter(|l| !l.is_zero());
        if left.is_none() {
            *last = Some(leader0_gateway::clock::now());
        }
        left
    }
}

/// A stream as this gateway holds it: its owner, and what its log says.
struct Ds {
    owner: Owner,
    /// When its claim began: every write acknowledged before is in the log it read.
    since: Instant,
    /// None: the stream does not exist (its log is empty).
    config: Option<Config>,
    /// Its log does not start with a config: an owned stream of another door's.
    foreign: bool,
    /// What the log holds begins past its start and no config is in it: retention took what says what
    /// the stream is, and it was not checkpointed.
    cut: bool,
    /// Closed, and by which producer's batch if by one.
    closed: Option<Option<(String, u64, u64)>>,
    producers: Producers,
    stream_seq: Option<String>,
    numbers: Numbers,
    /// It is from the whole log, or what retention left of it: there is no more to know.
    whole: bool,
    /// The bytes stored since the last checkpoint, and at how many the next one is due.
    grown: u64,
    due: u64,
    /// When this gateway last saw the log's end stand still, by its own monotonic clock
    /// (model rule `own_clock`): set at `load` and at each append and read (`touch`), and
    /// read by `expired`. Never compared with a timestamp another gateway stamped (`at_ms`),
    /// whose clock may be skewed; a fresh load starts it at load time, not at 0, so a
    /// load never shortens a stream's life.
    idle_since: parking_lot::Mutex<Instant>,
}

impl Ds {
    /// The log's event `seq` (`load`, and each append): the stream's state as it says.
    fn apply(&mut self, seq: u64, item: Option<Item>) {
        self.cut |= seq > 0 && self.config.is_none();
        self.numbers.next(matches!(item, Some(Item::Data(_))));
        match item {
            // (a config begins the stream: a fork's, past what it copied, begins it open, with
            // none of its source's producers)
            Some(Item::Control(Control::Config(c))) => {
                self.config = Some(c);
                (self.closed, self.stream_seq) = (None, None);
                self.producers = Producers::default();
            }
            Some(Item::Fork(_)) => {}
            _ if seq == 0 => self.foreign = true,
            // (retention took its config, and no checkpoint says it: `restore` if one does)
            Some(Item::Control(_)) if self.config.is_none() => self.foreign = true,
            Some(Item::Control(Control::Batch {
                producer,
                stream_seq,
                closed,
                at_ms: _,
            })) => {
                if let Some((id, e, s, h)) = &producer {
                    self.producers.stored(id, *e, *s, *h);
                }
                if stream_seq.is_some() {
                    self.stream_seq = stream_seq;
                }
                if closed {
                    self.closed = Some(producer.map(|(id, e, s, _)| (id, e, s)));
                }
            }
            _ => {}
        }
    }

    fn exists(&self) -> bool {
        self.config.is_some() && !self.foreign
    }

    /// Of a stream that does not exist: retention took it, not that it was never written.
    fn trimmed(&self) -> bool {
        self.config.is_none() && self.cut
    }

    /// Reads the log from `from` on, which the state says up to there.
    async fn read_on(&mut self, mut from: u64) -> anyhow::Result<()> {
        while from < self.owner.len() {
            let got = self.owner.read(from, READ_BYTES).await?;
            anyhow::ensure!(!got.is_empty(), "the stream's log read short at {from}");
            for (seq, b) in got {
                self.grown += b.len() as u64;
                if self.config.is_none()
                    && let Some(s) = Snapshot::decode(&b)
                {
                    self.restore(s);
                }
                self.apply(seq, Item::decode(&b));
                from = seq + 1;
            }
        }
        Ok(())
    }

    /// The state a checkpoint holds: the log's before it.
    fn restore(&mut self, s: Snapshot) {
        (self.config, self.foreign) = (Some(s.config), false);
        self.closed = s.closed.then_some(s.closed_by);
        (self.producers, self.stream_seq, self.numbers) = (s.producers, s.stream_seq, s.numbers);
    }

    /// The state from the log's latest checkpoint, if it is one of the door's, and the events
    /// after it (model rule `ckpt_tail`); else from the whole log.
    async fn load(&mut self) -> anyhow::Result<()> {
        let last = match self.owner.checkpoint_seq() {
            Some(_) => self.owner.read_checkpoint().await?,
            None => None,
        };
        let Some((k, s)) = last.and_then(|(k, state)| Some((k, Snapshot::of(state)?))) else {
            self.whole = true;
            return self.read_on(0).await;
        };
        self.restore(s);
        // (the checkpoint itself: an event that says nothing more)
        self.apply(k, None);
        self.read_on(k + 1).await
    }

    /// The checkpoint's bytes to put in front of a batch of `batch` bytes, if one is due and
    /// both fit an append of `most`: the state as it is, which is the log before it.
    /// Limitation: a stream of so many producers that their table does not fit, or of batches
    /// that leave no room for it, holds no newer checkpoint, and a takeover reads from its last;
    /// producers let go by age if that is met.
    fn checkpoint(&mut self, batch: usize, most: usize, recent: usize) -> Option<Vec<u8>> {
        let config = self.config.as_ref().filter(|_| self.grown >= self.due)?;
        let state = Snapshot {
            durable_streams: SNAPSHOT,
            config: config.clone(),
            closed: self.closed.is_some(),
            closed_by: self.closed.clone().flatten(),
            producers: self.producers.recent(recent),
            stream_seq: self.stream_seq.clone(),
            numbers: self.numbers.recent(recent),
        };
        let state = serde_json::to_value(state).expect("JSON");
        let bytes = ControlEvent::Checkpoint { state }.encode();
        let len = bytes.len() as u64;
        let due = self.due.max(CHECKPOINT_RATIO * len);
        if self.grown >= due && batch + bytes.len() <= most {
            return Some(bytes);
        }
        // (not made again for each append until then)
        self.due = due.max(self.grown + len);
        None
    }

    /// The sequence number a read at `at` starts at, past the end if there is no such message.
    /// None: `whole` knows.
    fn at(&self, at: At) -> Option<u64> {
        match at {
            At::Start => Some(0),
            At::Now => Some(self.owner.len()),
            At::Seq(seq) => Some(seq),
            At::Message(n) if n > self.numbers.messages => Some(u64::MAX),
            At::Message(n) => self.numbers.seq(n),
            At::Last(n) => self.numbers.seq(self.numbers.messages.saturating_sub(n)),
        }
    }

    fn json(&self) -> bool {
        self.config
            .as_ref()
            .is_some_and(|c| is_json(&c.content_type))
    }

    /// Its expiry has passed (`Stream-Expires-At`, an absolute wall-clock time the client
    /// set, compared with the wall clock as the protocol says), or its TTL since this gateway
    /// last saw the log's end stand still, by its own monotonic clock (model rule `own_clock`:
    /// never compared with a timestamp the writing gateway stamped, whose clock may be
    /// skewed). `at` is when the request came, which the TTL is judged at, however long
    /// its looks take (`a_request_judges_a_stream_s_ttl_as_of_when_it_came`); `ready` makes
    /// the log's before it deletes.
    /// Limitation: reads through another gateway do not count, and a load (a restart, the
    /// stream's state let go from `open_streams`, another gateway's first look) starts the
    /// TTL again, so an idle stream lives a TTL past the load that looks at it (and one
    /// whose state is let go faster than its TTL is never deleted); a touch in the log if
    /// streams only read must outlive their TTL, or idle ones must go by it.
    fn expired(&self, at: Instant, now_ms: u64) -> bool {
        let Some(c) = &self.config else {
            return false;
        };
        if c.expires_ms.is_some_and(|e| now_ms >= e) {
            return true;
        }
        let Some(ttl) = c.ttl_s else {
            return false;
        };
        let idle = self.idle_since.lock();
        at.saturating_duration_since(*idle) >= Duration::from_secs(ttl)
    }

    /// Read or written here now: the idle timer starts again, by this gateway's own clock.
    fn touch(&self) {
        *self.idle_since.lock() = leader0_gateway::clock::now();
    }

    /// The messages from sequence number `from`, up to about `READ_BYTES` of them, and the
    /// sequence numbers of the first event read (past `from` where retention let it go) and
    /// after the last.
    async fn read(&self, from: u64) -> anyhow::Result<(Vec<Bytes>, u64, u64)> {
        let (mut out, mut first, mut at, mut bytes) = (vec![], None, from, 0);
        while at < self.owner.len() && bytes < READ_BYTES as usize {
            let got = self.owner.read(at, READ_BYTES).await?;
            anyhow::ensure!(!got.is_empty(), "the stream's log read short at {at}");
            for (seq, b) in got {
                first.get_or_insert(seq);
                if let Some(Item::Data(d)) = Item::decode(&b) {
                    bytes += d.len();
                    out.push(d);
                }
                at = seq + 1;
            }
        }
        Ok((out, first.unwrap_or(from), at))
    }
}

/// The state from the whole log, for what a checkpoint does not hold (model rule
/// `older_from_log`). It is out of `g` while it is read (rule `whole_or_none`): cut short (the client went away) or
/// failed, there is no state, and the stream is taken over again.
/// Limitation: a producer that retries a batch older than its last `RECENT`, or a reader of
/// messages from before the last `RECENT` batches, has the whole log read once a takeover, and
/// the stream's other requests wait for it; a chain of checkpoints if long streams are read by
/// number from their middle.
async fn whole(g: &mut Option<Ds>) -> anyhow::Result<()> {
    let mut ds = g.take().expect("a stream's state");
    (ds.config, ds.closed, ds.stream_seq) = (None, None, None);
    (ds.producers, ds.numbers) = Default::default();
    (ds.grown, ds.whole) = (0, true);
    ds.read_on(0).await?;
    *g = Some(ds);
    Ok(())
}

/// JSON mode: the media type is `application/json`.
fn is_json(content_type: &str) -> bool {
    content_type.split(';').next().unwrap_or("").trim() == "application/json"
}

/// A content type as compared: lower case, without spaces.
fn normal(ct: &str) -> String {
    ct.to_ascii_lowercase().replace(' ', "")
}

/// Takes the stream over and builds its state from its log (model rule `rescan`).
async fn load(http: &Http, nodes: &Client, stream: &str) -> anyhow::Result<Ds> {
    let since = leader0_gateway::clock::now();
    let owner = nodes.own(stream).await?;
    let mut ds = Ds {
        owner,
        since,
        config: None,
        foreign: false,
        cut: false,
        closed: None,
        producers: Producers::default(),
        stream_seq: None,
        numbers: Numbers::default(),
        whole: false,
        grown: 0,
        due: http.part::<Durable>().checkpoint_every,
        // (model rule `timer_at_load`: a fresh load starts the idle timer at load time, by
        // this gateway's own monotonic clock, so a load never shortens a stream's life)
        idle_since: parking_lot::Mutex::new(leader0_gateway::clock::now()),
    };
    ds.load().await?;
    Ok(ds)
}

/// What a stream's log says it is, looked at with no claim (`ours`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Whose {
    /// Never written, or deleted.
    Nothing,
    /// One of this door's streams, or a fork of one: its first event but a fork's own is a
    /// config, or, where retention took that, a batch's or a checkpoint of the door's.
    Ours,
    /// Another door's, or an agent's.
    Another,
    /// Written, and retention took all of it, or what would say whose it is.
    Taken,
}

/// What `stream` is. Read as any reader reads, with no claim, which would fence the owner of a
/// stream that is another door's or an agent's.
async fn ours(nodes: &Client, stream: &str) -> anyhow::Result<Whose> {
    let mut log = nodes.consumer_at(stream, Default::default());
    let (mut waits, mut given) = (0..UNREAD_WAITS, false);
    loop {
        let events = log.poll(1).await?;
        if events.is_empty() {
            // (a reader is given an owner's events once the owner told the nodes they are
            // acknowledged, just after its answer; one that died before that never does, and
            // only a claim reads them)
            let (names, _) = nodes.streams_page(stream, "", 1).await?;
            let listed = names.first().is_some_and(|n| n == stream);
            // (a stream retention took whole is listed no more, but its log has its end still)
            if !listed {
                let end = nodes.end(stream).await?;
                // (and so may a deleted one's: of the epochs below its delete's)
                let floor = match end.is_empty() {
                    true => 0,
                    false => nodes.deleted_below(stream).await?,
                };
                if !end.iter().any(|(log, &n)| n > 0 && log.epoch >= floor) {
                    return Ok(Whose::Nothing);
                }
            } else if held(nodes, stream).await? == 0 {
                // (a cell lists a stream that is claimed and holds nothing, since its owner is about
                // to write it: its owner's copy says whether there is an event, told or not yet.
                // Nothing: it is no door's, and a claim of it here would fence its owner)
                return Ok(Whose::Nothing);
            }
            if waits.next().is_none() {
                return Ok(unread(listed, given));
            }
            tokio::time::sleep(UNREAD_WAIT).await;
        }
        for e in events {
            match first_look(e.seq, &e.payload) {
                First::Given => given = true,
                First::Is(whose) => return Ok(whose),
            }
        }
    }
}

/// What the first event a reader is given of a stream says of it (`ours`).
#[derive(Debug, PartialEq, Eq)]
enum First {
    /// A fork's record: the stream is given, and what follows says whose it is.
    Given,
    Is(Whose),
}

/// `ours`' look at the event `payload` at `seq`.
fn first_look(seq: u64, payload: &[u8]) -> First {
    First::Is(match Item::decode(payload) {
        Some(Item::Fork(_)) => return First::Given,
        Some(Item::Control(_)) => Whose::Ours,
        // (a copied fork's batches may begin with a message)
        Some(Item::Data(_)) if seq > 0 => Whose::Taken,
        _ => match Snapshot::decode(payload) {
            Some(_) => Whose::Ours,
            None => Whose::Another,
        },
    })
}

/// What `ours` says of a stream no reader is given an event of, in the end: `listed` is that
/// the nodes list it. One that retention took whole is listed no more; one listed whose events
/// no reader is given yet is its owner's, who died before it told the nodes, unless a fork's
/// record was given (and nothing after it).
fn unread(listed: bool, given: bool) -> Whose {
    match (listed, given) {
        (false, _) => Whose::Taken,
        (true, false) => Whose::Ours,
        (true, true) => Whose::Nothing,
    }
}

/// How many events the owner of `stream` has written, as the first node that holds one says
/// (`Control::Owned`), asked in turn: one may be down, or behind the others. 0 if each that
/// answered holds none; an error if none answered.
async fn held(nodes: &Client, stream: &str) -> anyhow::Result<u64> {
    use leader0_wire::proto::{Control, ControlResp, Kind};
    use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
    let c = Control::Owned {
        stream: stream.into(),
    };
    let body = serde_json::to_vec(&c)?.into();
    let none = AtomicBool::new(false);
    let asked = nodes.mesh().ask_in_turn(0, Kind::Control, body, true, |f| {
        anyhow::ensure!(f.kind == Kind::ControlResp, "unexpected {:?}", f.kind);
        // (any other answer says none: the stream is not taken for the door's)
        match ControlResp::decode(&f.body)? {
            ControlResp::Copy { held, .. } if held > 0 => Ok(held),
            _ => {
                none.store(true, Relaxed);
                anyhow::bail!("the node holds no event of the stream")
            }
        }
    });
    match asked.await {
        Ok((_, held)) => Ok(held),
        Err(_) if none.load(Relaxed) => Ok(0),
        Err(e) => Err(e),
    }
}

/// How long `ours` waits between two reads of a log whose events no reader is given yet, and
/// how often.
const UNREAD_WAIT: Duration = Duration::from_millis(50);
const UNREAD_WAITS: usize = 10;

/// A stream this gateway holds no state of, or a state that says there is none, is looked at
/// before it is claimed (`ours`): 404 if it is not this door's, 410 if retention took it.
async fn known(nodes: &Client, stream: &str, g: &mut Option<Ds>) -> Result<(), Response<Body>> {
    match look(nodes, stream, g).await? {
        Whose::Ours => Ok(()),
        Whose::Taken => Err(taken()),
        Whose::Nothing | Whose::Another => Err(not_found()),
    }
}

/// The same look, for a request that may create the stream: 409 if it is another's, or if
/// retention took it (created again, it would hide the loss: a delete says it is known).
async fn creatable(nodes: &Client, stream: &str, g: &mut Option<Ds>) -> Result<(), Response<Body>> {
    match look(nodes, stream, g).await? {
        Whose::Another => Err(another_s()),
        Whose::Taken => Err(refused(StatusCode::CONFLICT, TAKEN, &[])),
        Whose::Ours | Whose::Nothing => Ok(()),
    }
}

/// `ours`, unless the state held says it is.
async fn look(nodes: &Client, stream: &str, g: &mut Option<Ds>) -> Result<Whose, Response<Body>> {
    if g.as_ref().is_some_and(Ds::exists) {
        return Ok(Whose::Ours);
    }
    *g = None;
    ours(nodes, stream).await.map_err(|e| failed(&e))
}

/// 409: the name is taken by a stream of another door's, or an agent's.
fn another_s() -> Response<Body> {
    let why = "an owned stream that is not a Durable Streams stream";
    refused(StatusCode::CONFLICT, why, &[])
}

/// When a request came: this gateway's monotonic clock (the TTL is judged at, model rule
/// `own_clock`) and the wall clock (`Stream-Expires-At` is judged at).
#[derive(Clone, Copy)]
struct RequestTime {
    at: Instant,
    now_ms: u64,
}

fn request_time() -> RequestTime {
    RequestTime {
        at: leader0_gateway::clock::now(),
        now_ms: leader0_client::now_ms(),
    }
}

/// The stream's state, loaded if it is not, and whether it was loaded now (`fresh`). One whose
/// TTL or expiry has passed is deleted first (and so does not exist), but only as the log
/// says it, taken over again: by its cached state another gateway's writes, or another
/// incarnation of the name, are not seen (model rule `recheck_expiry`).
/// Limitation: the delete is not one step with the takeover before it: a gateway that takes
/// the stream over and appends in between loses that append; a delete below an epoch on the
/// wire if streams expire while written.
/// `t`: when the request came, which the TTL (by this gateway's monotonic clock) and
/// `Stream-Expires-At` (by the wall clock) are judged at, however long its looks take
/// (`a_request_judges_a_stream_s_ttl_as_of_when_it_came`).
async fn ready<'a>(
    http: &Http,
    nodes: &Client,
    held: &Held,
    stream: &str,
    g: &'a mut Option<Ds>,
    t: RequestTime,
) -> Result<(&'a mut Ds, bool), Response<Body>> {
    let mut fresh = g.is_none();
    if fresh {
        *g = Some(load(http, nodes, stream).await.map_err(|e| failed(&e))?);
    }
    let expired = |g: &Option<Ds>| g.as_ref().is_some_and(|ds| ds.expired(t.at, t.now_ms));
    if expired(g) && !fresh {
        // (model rule `fenced_delete`: decided on the log as it is, by its owner)
        // (model rule `same_end`: the reload carries the idle timer across only where the
        // stream is the same incarnation of the name — its `Config::id`, which a delete and a
        // create make another, as the model's `generation` — and the log's end has not moved;
        // a name created again as long as the old one is not the old one, and its timer would
        // delete what a client was just acknowledged. Where the end moved, the fresh load
        // started it again at the load's own clock)
        let (old_idle, old) = {
            let ds = g.as_ref().expect("loaded");
            let incarnation = ds.config.as_ref().map(|c| c.id);
            (*ds.idle_since.lock(), (ds.owner.len(), incarnation))
        };
        let ds = load(http, nodes, stream).await.map_err(|e| failed(&e))?;
        if (ds.owner.len(), ds.config.as_ref().map(|c| c.id)) == old {
            *ds.idle_since.lock() = old_idle;
        }
        (*g, fresh) = (Some(ds), true);
    }
    if let Some(ds) = g.as_ref().filter(|ds| ds.expired(t.at, t.now_ms)) {
        // (as the owner it just took over as: refused once another gateway took the stream
        // over since, which keeps what that one was acknowledged; model rule `fenced_delete`)
        let epoch = ds.owner.epoch();
        *g = None;
        (nodes.delete_owned(stream, epoch).await).map_err(|e| failed(&e))?;
        held.tail.send_replace(0);
        *g = Some(load(http, nodes, stream).await.map_err(|e| failed(&e))?);
    }
    Ok((g.as_mut().expect("loaded"), fresh))
}

/// The stream's state as `ready` gives it, made the log's for an answer `stale` says the
/// cached state would get wrong (model rule `fresh_answers`): if it was not loaded for this
/// request, the nodes are asked whether another owner or a delete came since (a read that
/// promises nothing: `Owner::current`), and only if one did, and `take_over` allows (a
/// writer's request, not a reader's), is the stream taken over again. A reader's answer, or
/// one within `REFRESH` of the stream's last, is the cached state's.
#[allow(clippy::too_many_arguments)] // (`ready`'s, and the two rules)
async fn ready_unless<'a>(
    http: &Http,
    nodes: &Client,
    held: &Held,
    stream: &str,
    g: &'a mut Option<Ds>,
    stale: impl Fn(&Ds) -> bool,
    take_over: impl FnOnce() -> bool,
    t: RequestTime,
) -> Result<&'a mut Ds, Response<Body>> {
    let (ds, fresh) = ready(http, nodes, held, stream, g, t).await?;
    if !fresh && stale(ds) && !ds.owner.current().await.unwrap_or(false) && take_over() {
        *g = None;
    }
    Ok(ready(http, nodes, held, stream, g, t).await?.0)
}

/// A response, with the headers every one of the protocol's carries.
fn reply(status: StatusCode, body: impl Into<Bytes>, headers: &[(&str, String)]) -> Response<Body> {
    let mut r = Response::new(Full::new(body.into()).boxed());
    *r.status_mut() = status;
    let h = r.headers_mut();
    h.insert(
        "x-content-type-options",
        "nosniff".parse().expect("a header"),
    );
    h.insert(
        "cross-origin-resource-policy",
        "cross-origin".parse().expect("a header"),
    );
    for (k, v) in headers {
        if let Ok(v) = v.parse() {
            h.insert(
                hyper::header::HeaderName::from_bytes(k.as_bytes()).expect("a name"),
                v,
            );
        }
    }
    r
}

/// A refusal: the door's error body (`{"error", "code"}`), and `headers`.
fn refused(status: StatusCode, why: &str, headers: &[(&str, String)]) -> Response<Body> {
    let mut all = vec![(CONTENT_TYPE.as_str(), "application/json".to_string())];
    all.extend(headers.iter().cloned());
    reply(status, refusal_body(status, why).to_string(), &all)
}

fn from_refusal(Refusal(status, body): Refusal) -> Response<Body> {
    let ct = (CONTENT_TYPE.as_str(), "application/json".to_string());
    reply(status, body.to_string(), &[ct])
}

/// A fault of the nodes': 503 (the owner's refusals are answered by what they are).
fn failed(e: &dyn std::fmt::Display) -> Response<Body> {
    refused(StatusCode::SERVICE_UNAVAILABLE, &format!("{e:#}"), &[])
}

fn not_found() -> Response<Body> {
    refused(StatusCode::NOT_FOUND, "no such stream", &[])
}

/// 410: what was asked for is from before what retention kept of the stream.
fn gone() -> Response<Body> {
    let why = "that part of the stream is gone: its retention let it go";
    refused(StatusCode::GONE, why, &[])
}

/// Why a stream is gone that was written, and not deleted.
const TAKEN: &str = "the stream's start was let go by retention before it had a checkpoint: what \
                     it was is not known; delete it to begin it again";

fn taken() -> Response<Body> {
    refused(StatusCode::GONE, TAKEN, &[])
}

/// What a stream that is not there answers: 410 if retention took it (what it held may have been
/// written, and is not known), else 404, never written.
fn missing(ds: &Ds) -> Response<Body> {
    match ds.trimmed() {
        true => taken(),
        false => not_found(),
    }
}

fn bad(why: &str) -> Response<Body> {
    refused(StatusCode::BAD_REQUEST, why, &[])
}

impl Streams {
    /// The stream's state, held for a request: past `most` streams, the one used longest ago
    /// that no request holds is let go (its next request takes its stream over again).
    fn held(&self, stream: &str, most: usize) -> Arc<Held> {
        let mut held = self.held.lock();
        if let Some(h) = held.get(stream) {
            return h.clone();
        }
        if held.len() >= most {
            held.put_out(|h| Arc::strong_count(h) == 1);
        }
        let h = Arc::new(Held {
            ds: tokio::sync::RwLock::new(None),
            tail: tokio::sync::watch::channel(0).0,
            refreshed: Default::default(),
            retaken: Default::default(),
            looked: Default::default(),
        });
        held.insert(stream.into(), h.clone());
        h
    }
}

/// Durable Streams (`PATH`) as a product of the door: the streams it serves, how long a long
/// poll waits and an SSE response lasts (fields for tests).
pub struct Durable {
    pub(crate) streams: Streams,
    pub long_poll: Duration,
    pub sse_for: Duration,
    /// Bytes stored between two of a stream's checkpoints, at least.
    pub checkpoint_every: u64,
    /// How much of the stream's past a checkpoint holds (`RECENT`).
    pub recent: usize,
}

impl Default for Durable {
    fn default() -> Self {
        let (long_poll, sse_for) = (LONG_POLL, SSE_FOR);
        let streams = Streams::default();
        Durable {
            streams,
            long_poll,
            sse_for,
            checkpoint_every: CHECKPOINT_EVERY,
            recent: RECENT,
        }
    }
}

impl leader0_gateway::http::Adapter for Durable {
    fn take(
        &self,
        door: &Arc<Http>,
        req: Request<Incoming>,
    ) -> Result<leader0_gateway::http::Answer, Request<Incoming>> {
        let Some(name) = req.uri().path().strip_prefix(PATH).map(str::to_string) else {
            return Err(req);
        };
        let door = door.clone();
        Ok(Box::pin(async move {
            let tenant = door.tenant(&req).await?;
            serve(&door, &tenant, &name, req).await
        }))
    }
}

/// A request at `PATH` + `name`.
pub(crate) async fn serve(
    http: &Arc<Http>,
    tenant: &Arc<Tenant>,
    name: &str,
    req: Request<Incoming>,
) -> Result<Response<Body>, Refusal> {
    // (a page of an allowed origin reads the protocol's headers: the origin and Vary are the
    // door's own, `Http::handle`, as is the preflight, `Http::preflight`)
    let cors = http.origin(&req).is_some();
    let mut r = answer(http, tenant, name, req).await;
    if cors {
        let exposed = EXPOSED.parse().expect("a header");
        r.headers_mut()
            .insert("access-control-expose-headers", exposed);
    }
    Ok(r)
}

/// The headers a browser's page may read of the protocol's answers.
const EXPOSED: &str = "content-type, etag, location, stream-next-offset, stream-cursor, \
    stream-up-to-date, stream-closed, stream-ttl, stream-expires-at, stream-sse-data-encoding, \
    producer-epoch, producer-seq, producer-expected-seq, producer-received-seq, stream-message, \
    stream-messages";

async fn answer(
    http: &Arc<Http>,
    tenant: &Arc<Tenant>,
    name: &str,
    req: Request<Incoming>,
) -> Response<Body> {
    // (a name is the tenant's: under its first prefix)
    let prefix = tenant.cfg.prefixes.first().map_or("", String::as_str);
    let Some(name) = percent_decode(name).filter(|n| !n.is_empty()) else {
        return not_found();
    };
    if name.split('/').any(|s| s == "__ds") {
        let why = "the subscription APIs (__ds) are not served";
        return refused(StatusCode::NOT_IMPLEMENTED, why, &[]);
    }
    let Some(stream) = named(format!("{prefix}{name}")) else {
        return not_found();
    };
    let write = matches!(*req.method(), Method::PUT | Method::POST | Method::DELETE);
    let allowed = match write {
        true => tenant.cfg.writes(&stream),
        false => tenant.cfg.reads(&stream),
    };
    if !allowed {
        return refused(StatusCode::FORBIDDEN, &format!("forbidden: {stream}"), &[]);
    }
    let held = http
        .part::<Durable>()
        .streams
        .held(&stream, http.open_streams);
    match req.method().clone() {
        Method::PUT => put(http, tenant, &held, &stream, &name, req).await,
        Method::POST => post(http, tenant, &held, &stream, req).await,
        Method::GET => get(http, tenant, held, &stream, req).await,
        Method::HEAD => head(http, http.client_for(tenant, &stream), &held, &stream).await,
        Method::DELETE => delete(http, http.client_for(tenant, &stream), &held, &stream)
            .await
            .unwrap_or_else(|r| r),
        _ => refused(
            StatusCode::METHOD_NOT_ALLOWED,
            "PUT, POST, GET, HEAD or DELETE",
            &[],
        ),
    }
}

/// A request's header as text.
fn header<'a>(req: &'a Request<Incoming>, name: &str) -> Option<&'a str> {
    req.headers().get(name).and_then(|v| v.to_str().ok())
}

/// The body, within the most an owner's batch holds, and the tenant's quotas and rate, which
/// count it and `claim` at once (a `PUT`'s `CLAIM_BYTES`, as any claim of a stream is charged):
/// one after the other, a slow tenant's second waited for its first, and was always refused.
async fn body(
    http: &Http,
    tenant: &Tenant,
    stream: &str,
    req: Request<Incoming>,
    claim: u64,
) -> Result<(Bytes, Room), Response<Body>> {
    // (what the batch says beside its messages, and each event's tag byte, are `store`'s)
    let most = leader0_gateway::http::most_owned(stream);
    let too_large = || {
        let why = format!("a request's body is at most {most} bytes");
        refused(StatusCode::PAYLOAD_TOO_LARGE, &why, &[])
    };
    // (a body of no stated length, chunked, is given room for the most it may be; a request
    // that says neither has none)
    let len = match hyper::body::Body::is_end_stream(req.body()) {
        true => Some(0),
        false => header(&req, CONTENT_LENGTH.as_str()).and_then(|l| l.parse().ok()),
    };
    if len.is_some_and(|l| l > most) {
        // (read and let go of a body up to `DRAIN` first: a client still sending it when the
        // door closes may never read the 413)
        // Limitation: DRAIN bytes a request at most, within body_timeout; a 413 that closes at
        // once past it
        if let Some(l) = len.filter(|&l| l <= DRAIN) {
            // (the bytes read are the tenant's, rated and refused as any)
            http.admit(tenant, stream, claim + l as u64)
                .await
                .map_err(from_refusal)?;
            let mut body = req.into_body();
            let drain = async { while let Some(Ok(_)) = body.frame().await {} };
            let _ = tokio::time::timeout(http.body_timeout, drain).await;
        }
        return Err(too_large());
    }
    let len = len.unwrap_or(most);
    let cost = claim + len as u64;
    if cost > 0 {
        http.admit(tenant, stream, cost)
            .await
            .map_err(from_refusal)?;
    }
    // (room for it once its body begins, `Http::body`: taken at the head, a client that said
    // a length and sent nothing held it for `body_timeout`, `MC_door_room_room_for_length`)
    match http.body(req, len, 0).await {
        Ok(got) => Ok(got),
        Err(Refusal(StatusCode::PAYLOAD_TOO_LARGE, _)) => Err(too_large()),
        Err(Refusal(StatusCode::REQUEST_TIMEOUT, _)) => {
            let why = "the body did not come";
            Err(refused(StatusCode::REQUEST_TIMEOUT, why, &[]))
        }
        Err(r) => Err(from_refusal(r)),
    }
}

/// What a store answers, and what it stores: the plan of a request against a stream's state,
/// made again after a takeover (model rule `redecide`).
enum Plan {
    Answer(Response<Body>),
    Store(Vec<Item>),
    /// The state does not say: from the whole log it does (`whole`), and plans again.
    Whole,
}

/// Stores the batch `plan` makes against the stream's state, as one owner append (model rule
/// `stamp_in_batch`): refused because another gateway took the stream over, it takes it over
/// again and plans again from what the log then says (rule `redecide`); any other failure
/// lets the state go (an outcome not known: the next request takes the stream over again).
/// A stream it holds no state of is looked at before it is claimed: one that is not there, or
/// another's, is refused, unless `create` (then another's alone).
/// The stream's length after the batch.
async fn store(
    http: &Http,
    nodes: &Client,
    held: &Held,
    stream: &str,
    g: &mut Option<Ds>,
    create: bool,
    mut plan: impl FnMut(&Ds) -> Plan,
) -> Result<u64, Response<Body>> {
    let (mut again, mut plain, t) = (false, false, request_time());
    // (a stream held under another's client, a reader's or another token's, is taken over
    // again as the writer's: its appends reach the nodes with the writer's token, which they
    // count and limit, under `forward_tokens`)
    if g.as_ref().is_some_and(|ds| !ds.owner.is_of(nodes)) {
        *g = None;
    }
    loop {
        match create {
            true => creatable(nodes, stream, g).await?,
            false => known(nodes, stream, g).await?,
        }
        let (ds, fresh) = ready(http, nodes, held, stream, g, t).await?;
        let items = match plan(ds) {
            Plan::Whole if ds.whole => return Err(gone()),
            Plan::Whole => {
                if let Err(e) = whole(g).await {
                    if !reclaims(&e) || again {
                        return Err(failed(&e));
                    }
                    again = true;
                }
                continue;
            }
            // (model rule `fresh_answers`: a cached state's answer is made again from the log)
            Plan::Answer(_) if !fresh && !ds.owner.current().await.unwrap_or(false) => {
                *g = None;
                continue;
            }
            Plan::Answer(r) => return Err(r),
            Plan::Store(items) => items,
        };
        let now_us = leader0_client::now_ms() * 1000;
        let bytes: Vec<Vec<u8>> = items.iter().map(Item::encode).collect();
        // (a batch is one owner append: a body at the most and its control event are not)
        let most = leader0_gateway::http::most_owned(stream);
        let size = bytes.iter().map(Vec::len).sum::<usize>();
        if size > most {
            let why =
                format!("a batch is at most {most} bytes with what it says beside its messages");
            return Err(refused(StatusCode::PAYLOAD_TOO_LARGE, &why, &[]));
        }
        let door = http.part::<Durable>();
        let room = !plain && bytes.len() < MAX_EVENTS_PER_BATCH as usize;
        let ckpt = (room.then(|| ds.checkpoint(size, most, door.recent))).flatten();
        let events: Vec<(u64, &[u8])> = (ckpt.iter().chain(&bytes))
            .map(|b| (now_us, &b[..]))
            .collect();
        let stored = match ckpt {
            Some(_) => ds.owner.append_from_checkpoint(&events).await,
            None => ds.owner.append(&events).await,
        };
        match stored {
            Ok(first) => {
                if ckpt.is_some() {
                    (ds.grown, ds.due) = (0, door.checkpoint_every);
                }
                ds.grown += size as u64;
                let items = (ckpt.iter().map(|_| None)).chain(items.into_iter().map(Some));
                for (i, item) in items.enumerate() {
                    ds.apply(first + i as u64, item);
                }
                ds.touch();
                let len = ds.owner.len();
                held.tail.send_replace(len);
                return Ok(len);
            }
            Err(e) => {
                *g = None;
                // (a node's segment is too small for both, and nothing was stored: the batch is
                // no more than it was without the checkpoint)
                if ckpt.is_some() && matches!(e.downcast_ref(), Some(OwnerRefused::Malformed)) {
                    plain = true;
                    continue;
                }
                // (refused for another gateway's takeover or delete, or the owner's node
                // restarted or is down: nothing was stored, and the stream is claimed again
                // from its log)
                let over = matches!(
                    e.downcast_ref(),
                    Some(OwnerRefused::Fenced(_) | OwnerRefused::Deleted(_))
                );
                if !(over || e.reclaim() || e.not_sent()) || again {
                    return Err(failed(&e));
                }
                again = true;
            }
        }
    }
}

async fn delete(
    http: &Http,
    nodes: &Client,
    held: &Held,
    stream: &str,
) -> Result<Response<Body>, Response<Body>> {
    let mut g = held.ds.write().await;
    // (one that retention took is deleted as any: its name is to be of use again)
    let there = match look(nodes, stream, &mut g).await? {
        Whose::Taken => true,
        Whose::Ours => {
            let (ds, _) = ready(http, nodes, held, stream, &mut g, request_time()).await?;
            ds.exists() || ds.trimmed()
        }
        Whose::Nothing | Whose::Another => false,
    };
    if !there {
        return Err(not_found());
    }
    *g = None;
    nodes.delete(stream).await.map_err(|e| failed(&e))?;
    held.tail.send_replace(0);
    Ok(reply(StatusCode::NO_CONTENT, Bytes::new(), &[]))
}

async fn put(
    http: &Http,
    tenant: &Tenant,
    held: &Held,
    stream: &str,
    name: &str,
    req: Request<Incoming>,
) -> Response<Body> {
    let nodes = http.client_for(tenant, stream);
    // (the stream's absolute URL, as the client reached this door)
    let scheme = if http.tls.is_some() { "https" } else { "http" };
    let host = header(&req, "host").unwrap_or("localhost");
    let location = format!(
        "{scheme}://{host}{PATH}{}",
        leader0_gateway::http::percent_encode(name)
    );
    if let Some(from) = header(&req, "stream-forked-from") {
        let from = from.to_string();
        let forked = fork(http, tenant, held, stream, location, req, &from).await;
        return forked.unwrap_or_else(|r| r);
    }
    if req.headers().contains_key("stream-fork-sub-offset") {
        return bad("Stream-Fork-Sub-Offset is a fork's: with Stream-Forked-From");
    }
    let ct = normal(header(&req, "content-type").unwrap_or("application/octet-stream"));
    let close = says_true(header(&req, "stream-closed"));
    let (ttl_s, expires_ms) = match lifetime(&req) {
        Ok(l) => l,
        Err(why) => return bad(why),
    };
    let (body, _room) = match body(http, tenant, stream, req, CLAIM_BYTES).await {
        Ok(b) => b,
        Err(r) => return r,
    };
    let msgs = match body.is_empty() {
        true => vec![],
        false => match messages(is_json(&ct), &body, true) {
            Ok(m) => m,
            Err(why) => return bad(why),
        },
    };
    let mut g = held.ds.write().await;
    let config = Config {
        content_type: ct.clone(),
        ttl_s,
        expires_ms,
        id: rand::random(),
        created_ms: leader0_client::now_ms(),
        fork: None,
    };
    let plan = |ds: &Ds| {
        if ds.foreign {
            return Plan::Answer(another_s());
        }
        let Some(c) = &ds.config else {
            let mut items = vec![Item::Control(Control::Config(config.clone()))];
            if close {
                items.push(Item::Control(Control::Batch {
                    producer: None,
                    stream_seq: None,
                    closed: true,
                    at_ms: config.created_ms,
                }));
            }
            items.extend(msgs.iter().cloned().map(Item::Data));
            return Plan::Store(items);
        };
        let same = (&c.content_type, c.ttl_s, c.expires_ms) == (&ct, ttl_s, expires_ms);
        match same && ds.closed.is_some() == close {
            true => Plan::Answer(reply(StatusCode::OK, Bytes::new(), &meta(ds))),
            false => {
                let why = "the stream exists with another config";
                Plan::Answer(refused(StatusCode::CONFLICT, why, &[]))
            }
        }
    };
    match store(http, nodes, held, stream, &mut g, true, plan).await {
        Err(r) => r,
        Ok(_) => {
            let ds = g.as_ref().expect("stored");
            metered(tenant, &msgs);
            let mut h = meta(ds);
            h.push((LOCATION.as_str(), location));
            reply(StatusCode::CREATED, Bytes::new(), &h)
        }
    }
}

/// `Stream-TTL` and `Stream-Expires-At`: at most one. Err: why not.
fn lifetime(req: &Request<Incoming>) -> Result<(Option<u64>, Option<u64>), &'static str> {
    let ttl_s = match header(req, "stream-ttl").map(ttl) {
        Some(None) => return Err("Stream-TTL is a whole number of seconds"),
        t => t.flatten(),
    };
    let expires_ms = match header(req, "stream-expires-at").map(expires) {
        Some(None) => return Err("Stream-Expires-At is an RFC 3339 time"),
        e => e.flatten(),
    };
    if ttl_s.is_some() && expires_ms.is_some() {
        return Err("Stream-TTL or Stream-Expires-At, not both");
    }
    Ok((ttl_s, expires_ms))
}

/// The stream `Stream-Forked-From` names: a path of this door's, or a name, the tenant's as
/// a request's own is.
fn source(tenant: &Tenant, from: &str) -> Option<String> {
    let prefix = tenant.cfg.prefixes.first().map_or("", String::as_str);
    let name = percent_decode(from.strip_prefix(PATH).unwrap_or(from)).filter(|n| !n.is_empty())?;
    named(format!("{prefix}{name}"))
}

/// Where a fork at sub-offset `n` (above 0) from sequence number `at` ends, and the bytes of
/// the message it takes: in JSON, past the first `n` messages from `at`; else the first `n`
/// bytes of the message at `at`. None: past them, or no message there.
/// Limitation: a JSON sub-offset counts the messages from `at` to the stream's end, not its
/// batch's (a plain batch leaves no mark where it ends); a mark if clients cut past batches.
async fn cut(ds: &Ds, at: u64, n: u64) -> anyhow::Result<Option<(u64, Option<Bytes>)>> {
    let json = ds.json();
    let (mut k, mut from) = (0, at);
    while from < ds.owner.len() {
        let got = ds.owner.read(from, READ_BYTES).await?;
        anyhow::ensure!(!got.is_empty(), "the stream's log read short at {from}");
        for (seq, b) in got {
            from = seq + 1;
            let Some(Item::Data(d)) = Item::decode(&b) else {
                continue;
            };
            if !json {
                return Ok((n <= d.len() as u64).then(|| (seq, Some(d.slice(..n as usize)))));
            }
            if k == n {
                return Ok(Some((seq, None)));
            }
            k += 1;
        }
    }
    Ok((json && k == n).then_some((from, None)))
}

/// PUT with `Stream-Forked-From`: `leader0_client_agents::fork` copies the source's events before the fork's
/// offset (and sub-offset) into the stream, at their sequence numbers, and the fork's config
/// is stored after them, with the part of a message a binary sub-offset takes and the body
/// (`Ds::apply` begins the stream again there). The fork takes the source's content type
/// and lifetime unless it says its own; asked again, it goes on, or is the same.
/// Limitation: a fork by copy: a source deleted is gone for its name (404, and its name starts
/// again), not kept for its forks (410); forks that share their source's bytes if
/// clients need that.
async fn fork(
    http: &Http,
    tenant: &Tenant,
    held: &Held,
    stream: &str,
    location: String,
    req: Request<Incoming>,
    from: &str,
) -> Result<Response<Body>, Response<Body>> {
    let src = source(tenant, from).ok_or_else(not_found)?;
    if !tenant.cfg.reads(&src) {
        return Err(refused(
            StatusCode::FORBIDDEN,
            &format!("forbidden: {src}"),
            &[],
        ));
    }
    let off = match header(&req, "stream-fork-offset").map(parse_offset) {
        Some(None) => return Err(bad("Stream-Fork-Offset is an offset")),
        o => o.flatten(),
    };
    let whole = |v: &str| {
        v.bytes()
            .all(|b| b.is_ascii_digit())
            .then(|| v.parse().ok())
    };
    let sub: u64 = match header(&req, "stream-fork-sub-offset").map(whole) {
        None => 0,
        Some(Some(Some(n))) => n,
        Some(_) => return Err(bad("Stream-Fork-Sub-Offset is a whole number")),
    };
    let ct = header(&req, "content-type").map(normal);
    let close = says_true(header(&req, "stream-closed"));
    let (ttl_s, expires_ms) = lifetime(&req).map_err(bad)?;
    let (body, room) = body(http, tenant, stream, req, CLAIM_BYTES).await?;
    // (its room given back: the body is in memory, and the copy's batches each take room,
    // which held it would wait for, `MC_door_room_per_part`; taken again for the fork's own
    // append once the copy is done)
    // Limitation: the body's bytes go uncounted while the copy runs; charge the batches
    // against its room if bodies of forks crowd the door
    drop(room);
    // the source, as its log says: its config, and where the fork ends
    let from_held = http.part::<Durable>().streams.held(&src, http.open_streams);
    // (the source's, read as its owner, and the fork's, by the clients of each: `client_for`)
    let (src_nodes, nodes) = (
        http.client_for(tenant, &src),
        http.client_for(tenant, stream),
    );
    let (source, at, part, telling) = {
        let mut g = from_held.ds.write().await;
        let mut again = false;
        loop {
            // (a state let go of below is looked at again)
            known(src_nodes, &src, &mut g).await?;
            let (ds, fresh) =
                ready(http, src_nodes, &from_held, &src, &mut g, request_time()).await?;
            // (model rule `fresh_answers`: what another gateway stored since is forked too)
            // Limitation: a fork takes a source another gateway writes from it, a reader's too
            // (that one takes it over again for its next append); ask the nodes for the
            // source's end with no claim if streams are forked often while written
            if !fresh && !ds.owner.current().await.unwrap_or(false) {
                *g = None;
                continue;
            }
            if !ds.exists() {
                return Err(missing(ds));
            }
            let len = ds.owner.len();
            let at = off.and_then(|at| ds.at(at)).unwrap_or(len);
            if at > len {
                return Err(bad("Stream-Fork-Offset is past the stream's end"));
            }
            if ds.json() && sub > len - at {
                return Err(bad("Stream-Fork-Sub-Offset is past what the stream holds"));
            }
            let (at, part) = match sub {
                0 => (at, None),
                n => match cut(ds, at, n).await {
                    Err(e) if reclaims(&e) && !again => {
                        (*g, again) = (None, true);
                        continue;
                    }
                    r => r
                        .map_err(|e| failed(&e))?
                        .ok_or_else(|| bad("Stream-Fork-Sub-Offset is past the message there"))?,
                },
            };
            let config = ds.config.clone().expect("it exists");
            break (config, at, part, ds.owner.telling());
        }
    };
    // (the nodes take a fork up to what they heard is acknowledged, which the source's owner
    // tells them just after an append's answer; waited for holding neither stream)
    telling.await;
    let content_type = match ct {
        Some(c) if c != source.content_type => {
            let why = "a fork has its source's content type";
            return Err(refused(StatusCode::CONFLICT, why, &[]));
        }
        _ => source.content_type.clone(),
    };
    let msgs = match body.is_empty() {
        true => vec![],
        false => messages(is_json(&content_type), &body, true).map_err(bad)?,
    };
    let (ttl_s, expires_ms) = match (ttl_s, expires_ms) {
        (None, None) => (source.ttl_s, source.expires_ms),
        l => l,
    };
    let taken = part.as_ref().map_or(0, |p| p.len() as u64);
    let config = Config {
        content_type,
        ttl_s,
        expires_ms,
        id: rand::random(),
        created_ms: leader0_client::now_ms(),
        fork: Some((src.clone(), at, taken)),
    };
    // the stream: another's (or another fork) refused, this fork's the same; a copy not
    // finished, or not begun, goes on (its config, if any, is its source's)
    let mut g = held.ds.write().await;
    creatable(nodes, stream, &mut g).await?;
    let (ds, _) = ready(http, nodes, held, stream, &mut g, request_time()).await?;
    if ds.foreign {
        return Err(another_s());
    }
    if let Some(c) = ds.config.as_ref().filter(|c| c.id != source.id) {
        // (a fork at the head asked again is the one forked at the head it was asked at)
        let forked = match off {
            None => c.fork.as_ref().is_some_and(|f| f.0 == src),
            Some(_) => c.fork == config.fork,
        };
        let same = forked
            && (&c.content_type, c.ttl_s, c.expires_ms)
                == (&config.content_type, ttl_s, expires_ms);
        return match same {
            true => Ok(reply(StatusCode::OK, Bytes::new(), &meta(ds))),
            false => {
                let why = "the stream exists, as another fork or stream";
                Err(refused(StatusCode::CONFLICT, why, &[]))
            }
        };
    }
    *g = None;
    let epoch = leader0_client::epoch_nanos();
    let (owner, bytes) = (leader0_client_agents::fork(nodes, &src, at, stream, epoch))
        .await
        .map_err(fork_refused)?;
    // what it copied metered as an append (as `Http::fork_as` meters it)
    if let Some(o) = &owner {
        tenant.meter(Use::AppendedEvents, o.len());
        tenant.meter(Use::AppendedBytes, bytes);
        tenant.meter(Use::AppendedWireBytes, bytes);
    }
    // (room for its own append, as any append's: nothing is held now, so none waits holding)
    let _room = http.room(body.len()).await.map_err(from_refusal)?;
    let mut items = vec![Item::Control(Control::Config(config.clone()))];
    if close {
        items.push(Item::Control(Control::Batch {
            producer: None,
            stream_seq: None,
            closed: true,
            at_ms: config.created_ms,
        }));
    }
    items.extend(part.into_iter().chain(msgs.iter().cloned()).map(Item::Data));
    // Limitation: two PUTs of one fork at once, through two gateways, both store their config
    // after the copy, and the later one's is the fork's; compare in `store`'s plan if forks
    // are created that way with other lifetimes
    store(http, nodes, held, stream, &mut g, true, |_| {
        Plan::Store(items.clone())
    })
    .await?;
    let ds = g.as_ref().expect("stored");
    metered(tenant, &msgs);
    let mut h = meta(ds);
    h.push((LOCATION.as_str(), location));
    Ok(reply(StatusCode::CREATED, Bytes::new(), &h))
}

/// What a fork `leader0_client_agents::fork` refused is answered: the door's refusal (quota, rate,
/// room) as it is, a source its node holds less of than its owner 503 (`fork` checked the
/// offset: the node is behind), a source not owned 404, a stream in the way 409, anything else a
/// failure.
fn fork_refused(e: leader0_client::Error) -> Response<Body> {
    let e = match e.downcast::<Refusal>() {
        Ok(r) => return from_refusal(r),
        Err(e) => e,
    };
    match e.downcast_ref::<ForkRefused>() {
        Some(ForkRefused::BeyondEnd(_)) => failed(&e),
        Some(ForkRefused::NotOwned) => not_found(),
        Some(_) => refused(StatusCode::CONFLICT, &format!("{e:#}"), &[]),
        None => failed(&e),
    }
}

/// `Stream-Expires-At` as ms since the Unix epoch.
fn expires(s: &str) -> Option<u64> {
    let t = chrono::DateTime::parse_from_rfc3339(s).ok()?;
    u64::try_from(t.timestamp_millis()).ok()
}

/// What HEAD says of a stream (and PUT): its content type, tail, TTL or expiry, closure.
fn meta(ds: &Ds) -> Vec<(&'static str, String)> {
    let c = ds.config.as_ref().expect("a stream");
    let mut h = vec![
        ("content-type", c.content_type.clone()),
        ("stream-next-offset", offset(ds.owner.len())),
    ];
    if let Some(t) = c.ttl_s {
        h.push(("stream-ttl", t.to_string()));
    }
    if let Some(ms) = c
        .expires_ms
        .and_then(|ms| chrono::DateTime::from_timestamp_millis(ms as i64))
    {
        h.push((
            "stream-expires-at",
            ms.to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
        ));
    }
    if ds.closed.is_some() {
        h.push(("stream-closed", "true".into()));
    }
    h
}

/// The room a request's body holds among those in flight, until it is answered.
type Room = Option<tokio::sync::OwnedSemaphorePermit>;

/// Each message stored metered as the tenant's appended event (`http::metered`).
fn metered<'a>(tenant: &Tenant, msgs: impl IntoIterator<Item = &'a Bytes>) {
    for m in msgs {
        leader0_gateway::http::metered(tenant, m.len(), m.len());
    }
}

/// A producer's headers: none, all three, or why not.
fn producer(req: &Request<Incoming>) -> Result<Option<(String, u64, u64)>, &'static str> {
    let (id, e, s) = (
        header(req, "producer-id"),
        header(req, "producer-epoch"),
        header(req, "producer-seq"),
    );
    let number = |v: &str| {
        let ok = v.bytes().all(|b| b.is_ascii_digit());
        ok.then(|| v.parse().ok())
            .flatten()
            .filter(|&n| n <= MAX_SAFE)
    };
    match (id, e, s) {
        (None, None, None) => Ok(None),
        (Some(id), Some(e), Some(s)) if !id.is_empty() => match (number(e), number(s)) {
            (Some(e), Some(s)) => Ok(Some((id.into(), e, s))),
            _ => Err("Producer-Epoch and Producer-Seq are integers up to 2^53-1"),
        },
        _ => Err("Producer-Id (not empty), Producer-Epoch and Producer-Seq go together"),
    }
}

async fn post(
    http: &Http,
    tenant: &Tenant,
    held: &Held,
    stream: &str,
    req: Request<Incoming>,
) -> Response<Body> {
    let nodes = http.client_for(tenant, stream);
    let ct = header(&req, "content-type").map(normal);
    let close = says_true(header(&req, "stream-closed"));
    let stream_seq = header(&req, "stream-seq").map(String::from);
    let expected = match req.headers().get("stream-expected-offset") {
        None => None,
        Some(v) => match v.to_str().ok().and_then(parse_offset) {
            Some(At::Seq(n)) => Some(n),
            _ => return bad("Stream-Expected-Offset is an offset this stream gave"),
        },
    };
    let producer = match producer(&req) {
        Ok(p) => p,
        Err(why) => return bad(why),
    };
    let (body, _room) = match body(http, tenant, stream, req, 0).await {
        Ok(b) => b,
        Err(r) => return r,
    };
    // (the batch's identity is its bytes and whether it closes: model rule `compare_bytes`)
    let hash = xxhash_rust::xxh3::xxh3_64_with_seed(&body, close as u64);
    let mut g = held.ds.write().await;
    let mut stored = vec![];
    let plan = |ds: &Ds| {
        let Some(c) = ds.config.as_ref().filter(|_| !ds.foreign) else {
            return Plan::Answer(missing(ds));
        };
        let tail = || ("stream-next-offset", offset(ds.owner.len()));
        let closed = || ("stream-closed", "true".to_string());
        let mine = |p: &(String, u64, u64)| {
            vec![
                ("producer-epoch", p.1.to_string()),
                ("producer-seq", p.2.to_string()),
            ]
        };
        if let Some(by) = &ds.closed {
            let again = producer.is_some() && by.as_ref() == producer.as_ref();
            let there = expected.is_none_or(|n| n == ds.owner.len());
            if again || (close && body.is_empty() && there) {
                let mut h = vec![tail(), closed()];
                h.extend(producer.iter().flat_map(mine));
                return Plan::Answer(reply(StatusCode::NO_CONTENT, Bytes::new(), &h));
            }
            let why = "the stream is closed";
            return Plan::Answer(refused(StatusCode::CONFLICT, why, &[tail(), closed()]));
        }
        if body.is_empty() && !close {
            return Plan::Answer(bad("an append has a body, or closes the stream"));
        }
        if !body.is_empty() {
            match &ct {
                None => return Plan::Answer(bad("an append says its Content-Type")),
                Some(ct) if *ct != c.content_type => {
                    let why = format!("the stream's content type is {}", c.content_type);
                    return Plan::Answer(refused(StatusCode::CONFLICT, &why, &[]));
                }
                _ => {}
            }
        }
        let msgs = match body.is_empty() {
            true => vec![],
            false => match messages(ds.json(), &body, false) {
                Ok(m) => m,
                Err(why) => return Plan::Answer(bad(why)),
            },
        };
        if let Some((id, e, s)) = &producer {
            let answer =
                |status, why: &str, h: Vec<(&str, String)>| Plan::Answer(refused(status, why, &h));
            match ds.producers.decide(id, *e, *s, hash) {
                Decision::Append => {}
                Decision::Older => return Plan::Whole,
                Decision::Duplicate(last) => {
                    let mut h = vec![tail(), ("producer-epoch", e.to_string())];
                    h.push(("producer-seq", last.to_string()));
                    return Plan::Answer(reply(StatusCode::NO_CONTENT, Bytes::new(), &h));
                }
                Decision::Conflict => {
                    let why = "the producer's batch is stored with other bytes";
                    return answer(StatusCode::CONFLICT, why, vec![]);
                }
                Decision::Stale(now) => {
                    let h = vec![("producer-epoch", now.to_string())];
                    return answer(StatusCode::FORBIDDEN, "a newer producer epoch is in use", h);
                }
                Decision::Gap(want) => {
                    let h = vec![
                        ("producer-expected-seq", want.to_string()),
                        ("producer-received-seq", s.to_string()),
                    ];
                    return answer(StatusCode::CONFLICT, "a gap in the producer's batches", h);
                }
                Decision::NewEpochNotAtZero => {
                    return Plan::Answer(bad("a producer's new epoch starts at Producer-Seq 0"));
                }
            }
        }
        // (a producer's retry is judged by its identity first: its own first copy moved the
        // stream's end, and its Stream-Seq is its own; model rules `compare`, `producer_first`)
        if let Some(n) = expected.filter(|&n| n != ds.owner.len()) {
            let why = format!("the stream does not end at {}", offset(n));
            return Plan::Answer(refused(StatusCode::CONFLICT, &why, &[tail()]));
        }
        if let (Some(s), Some(last)) = (&stream_seq, &ds.stream_seq)
            && s.as_bytes() <= last.as_bytes()
        {
            let why = format!("Stream-Seq {s:?} is not past {last:?}");
            return Plan::Answer(refused(StatusCode::CONFLICT, &why, &[]));
        }
        // (every batch says when it was stored: `Stream-TTL` counts from the last)
        let mut items = vec![Item::Control(Control::Batch {
            producer: producer.clone().map(|(id, e, s)| (id, e, s, hash)),
            stream_seq: stream_seq.clone(),
            closed: close,
            at_ms: leader0_client::now_ms(),
        })];
        items.extend(msgs.into_iter().map(Item::Data));
        Plan::Store(items)
    };
    match store(http, nodes, held, stream, &mut g, false, |ds| {
        let p = plan(ds);
        if let Plan::Store(items) = &p {
            stored = (items.iter())
                .filter_map(|i| match i {
                    Item::Data(m) => Some(m.clone()),
                    Item::Control(_) | Item::Fork(_) => None,
                })
                .collect();
        }
        p
    })
    .await
    {
        Err(r) => r,
        Ok(len) => {
            metered(tenant, &stored);
            let mut h = vec![("stream-next-offset", offset(len))];
            if close {
                h.push(("stream-closed", "true".into()));
            }
            let status = match &producer {
                Some((_, e, s)) => {
                    h.push(("producer-epoch", e.to_string()));
                    h.push(("producer-seq", s.to_string()));
                    StatusCode::OK
                }
                None => StatusCode::NO_CONTENT,
            };
            // (a close with no body is 204, a producer's too: PROTOCOL.md 5.3)
            let status = match body.is_empty() {
                true => StatusCode::NO_CONTENT,
                false => status,
            };
            reply(status, Bytes::new(), &h)
        }
    }
}

async fn head(http: &Http, nodes: &Client, held: &Held, stream: &str) -> Response<Body> {
    let mut g = held.ds.write().await;
    if let Err(r) = known(nodes, stream, &mut g).await {
        return r;
    }
    match ready(http, nodes, held, stream, &mut g, request_time()).await {
        Err(r) => r,
        Ok((ds, _)) if !ds.exists() => missing(ds),
        Ok((ds, _)) => {
            let mut h = meta(ds);
            h.push(("cache-control", "no-store".into()));
            h.push(("stream-messages", ds.numbers.messages.to_string()));
            reply(StatusCode::OK, Bytes::new(), &h)
        }
    }
}

/// A read's body: the messages as one JSON array in JSON mode, else their bytes one after
/// another.
fn joined(json: bool, msgs: &[Bytes]) -> Bytes {
    if !json {
        return msgs.concat().into();
    }
    let mut out = vec![b'['];
    for (i, m) in msgs.iter().enumerate() {
        if i > 0 {
            out.push(b',');
        }
        out.extend_from_slice(m);
    }
    out.push(b']');
    out.into()
}

/// What a read found: its messages, the sequence number after them, and the stream's length
/// and closure then, as this gateway knew them.
struct Found {
    msgs: Vec<Bytes>,
    /// It was asked for events that retention let go.
    trimmed: bool,
    /// Where it started, and its first message's number if it was asked by number.
    start: u64,
    number: Option<u64>,
    next: u64,
    len: u64,
    /// It read to `len`, and that was the stream's length: every write acknowledged before the
    /// read began is below `next` (`Stream-Up-To-Date`).
    up: bool,
    closed: bool,
    json: bool,
    content_type: String,
    id: u64,
}

impl Found {
    /// It has nothing to give, and the nodes did not say whether that is the stream's end: 503,
    /// asked again (200 with nothing in it would be asked again at once).
    fn untold(&self) -> Option<Response<Body>> {
        (self.msgs.is_empty() && self.next >= self.len && !self.up)
            .then(|| failed(&"the nodes did not say whether the stream goes on"))
    }

    /// The header that says its first message's number, if it was asked by number.
    fn numbered(&self) -> Option<(&'static str, String)> {
        self.number.map(|n| ("stream-message", n.to_string()))
    }
}

/// Whether the owner of `epoch`, claimed at `since`, held the stream at some time after `at`,
/// when a read began: then the log it knows has every write acknowledged before the read
/// (model rule `prove_tail`). By its claim, or by a look at the nodes (`owns`) begun since
/// (rule `look_after`), one for all the reads that began before it. None: the nodes did not say.
async fn proven(
    held: &Held,
    (epoch, since): (u64, Instant),
    owns: impl Future<Output = leader0_client::Result<bool>>,
    at: Instant,
) -> Option<bool> {
    if since >= at {
        return Some(true);
    }
    let mut looked = held.looked.lock().await;
    if let Some((_, _, said)) = looked.filter(|l| l.0 == epoch && l.1 >= at) {
        return said;
    }
    let began = leader0_gateway::clock::now();
    let said = match owns.await {
        Ok(owns) => Some(owns),
        Err(e) => {
            // (its node holds no owner of the claim: it restarted. A node not reached,
            // `Error::not_sent`, says nothing of who holds the stream)
            let said = e.downcast_ref::<leader0_client::owned::OwnerAnswer>();
            (said.is_some_and(|a| a.0 == OwnerCode::Reclaim)).then_some(false)
        }
    };
    *looked = Some((epoch, began, said));
    said
}

/// Reads from `at`, touching the stream. A stream loaded, not expired and
/// holding `at` is read under a shared lock (readers do not hold appends up); any other is
/// loaded, again if a cached state says no such stream or an offset past its tail (model rule
/// `fresh_answers`), or if a read reached the end of what an owner knew that lost the stream
/// (`proven`), once a `REFRESH` at most.
async fn found(
    http: &Http,
    nodes: &Client,
    held: &Held,
    stream: &str,
    at: At,
    writer: bool,
) -> Result<Found, Response<Body>> {
    let t = request_time();
    let from = |ds: &Ds| ds.at(at).filter(|&f| f <= ds.owner.len());
    let holds = |ds: &Ds| ds.exists() && !ds.expired(t.at, t.now_ms);
    // (the epoch of the owner that lost the stream)
    let lost = loop {
        let mut tail = held.tail.subscribe();
        let (mut f, claim, owns) = {
            let g = held.ds.read().await;
            let Some((ds, from)) = g
                .as_ref()
                .filter(|ds| holds(ds))
                .and_then(|ds| Some((ds, from(ds)?)))
            else {
                break None;
            };
            match read_from(ds, at, from).await {
                Err(e) if reclaims(&e) => break None,
                r => {
                    let f = r.map_err(|e| failed(&e))?;
                    if f.trimmed {
                        return Err(gone());
                    }
                    (f, (ds.owner.epoch(), ds.since), ds.owner.looking())
                }
            }
        };
        if f.next < f.len {
            return Ok(f);
        }
        // (with no lock held: a slow node holds no append up)
        let said = proven(held, claim, owns, t.at).await;
        if said != Some(false) {
            f.up = said.is_some();
            return Ok(f);
        }
        match held.retake_in() {
            None => break Some(claim.0),
            // (whoever takes it over first in the meantime does it for this read too, and says
            // so to `tail`)
            Some(wait) => {
                let _ = tokio::time::timeout(wait, tail.changed()).await;
            }
        }
    };
    let mut g = held.ds.write().await;
    // (unless a request here took it over again since)
    if g.as_ref().is_some_and(|ds| Some(ds.owner.epoch()) == lost) {
        *g = None;
    }
    known(nodes, stream, &mut g).await?;
    let past = |ds: &Ds| ds.at(at).is_some_and(|f| f > ds.owner.len());
    let take_over = || writer && held.may_refresh();
    let mut again = false;
    loop {
        let ds = ready_unless(http, nodes, held, stream, &mut g, past, take_over, t).await?;
        if !ds.exists() {
            return Err(missing(ds));
        }
        // (a takeover, and what it brought, are there for the reads waiting here)
        let len = ds.owner.len();
        held.tail.send_if_modified(|was| {
            let was = std::mem::replace(was, len);
            lost.is_some() || was != len
        });
        if past(ds) {
            return Err(bad("past the stream's tail"));
        }
        let Some(first) = from(ds) else {
            // (a message from before the checkpoint the state came from)
            if ds.whole {
                return Err(gone());
            }
            match whole(&mut g).await {
                Ok(()) => {}
                Err(e) if reclaims(&e) && !again => {
                    again = true;
                    known(nodes, stream, &mut g).await?;
                }
                Err(e) => return Err(failed(&e)),
            }
            continue;
        };
        match read_from(ds, at, first).await {
            Err(e) if reclaims(&e) && !again => {
                (*g, again) = (None, true);
                known(nodes, stream, &mut g).await?;
            }
            r => {
                let mut f = r.map_err(|e| failed(&e))?;
                if f.trimmed {
                    return Err(gone());
                }
                let claim = (ds.owner.epoch(), ds.since);
                f.up = f.next >= f.len
                    && proven(held, claim, ds.owner.looking(), t.at).await == Some(true);
                return Ok(f);
            }
        }
    }
}

/// Whether a read failed as the owner held is one no more (its node restarted; since, another
/// gateway may have taken the stream over, or deleted it): the stream is looked at again
/// (`known`) and claimed from its log, once, whoever reads: nothing else reads it here.
/// Limitation: it fences the gateway that took it over, which claims it back at its next write,
/// and this gateway's owner then reads on: once a restart of the node.
fn reclaims(e: &anyhow::Error) -> bool {
    e.downcast_ref::<leader0_client::Error>()
        .is_some_and(|e| e.reclaim() || e.not_sent() || e.refused().is_some())
}

/// `found`'s read, of a stream that holds `from`, which is where `at` is; `found` says whether
/// it is `up`.
async fn read_from(ds: &Ds, at: At, from: u64) -> anyhow::Result<Found> {
    ds.touch();
    let len = ds.owner.len();
    let (msgs, first, next) = ds.read(from).await?;
    let c = ds.config.as_ref().expect("a stream");
    Ok(Found {
        msgs,
        trimmed: from > 0 && first > from,
        start: from,
        number: match at {
            At::Message(n) => Some(n),
            At::Last(n) => Some(ds.numbers.messages.saturating_sub(n)),
            At::Start | At::Now | At::Seq(_) => None,
        },
        next,
        len,
        up: false,
        closed: ds.closed.is_some(),
        json: ds.json(),
        content_type: c.content_type.clone(),
        id: c.id,
    })
}

async fn get(
    http: &Arc<Http>,
    tenant: &Arc<Tenant>,
    held: Arc<Held>,
    stream: &str,
    req: Request<Incoming>,
) -> Response<Body> {
    let nodes = http.client_for(tenant, stream);
    let Some(q) = params(req.uri().query().unwrap_or("")) else {
        return bad("the query does not decode");
    };
    let live = q.get("live").map(String::as_str);
    let number = |name| q.get(name).map(|v| v.parse::<u64>()).transpose();
    let (Ok(message), Ok(last)) = (number("message"), number("last")) else {
        return bad("message and last are whole numbers");
    };
    let at = match (q.get("offset").map(|o| parse_offset(o)), message, last) {
        (None, None, None) if live.is_some() => return bad("a live read says its offset"),
        (None, None, None) => At::Start,
        (Some(None), ..) => return bad("not an offset this stream gave"),
        (Some(Some(at)), None, None) => at,
        (None, Some(n), None) => At::Message(n),
        (None, None, Some(n)) => At::Last(n),
        _ => return bad("a read says one of offset, message and last"),
    };
    let given = q.get("cursor").and_then(|c| c.parse().ok());
    let cursor = || {
        cursor(
            leader0_client::now_ms(),
            given,
            rand::random_range(1..=3600),
        )
        .to_string()
    };
    // a live read holds a place among the tenant's tails and the door's, as a tail does
    let places = match live {
        None => None,
        Some(_) => match (
            tenant.tails.clone().try_acquire_owned(),
            http.tails.clone().try_acquire_owned(),
        ) {
            (Ok(mine), Ok(all)) => Some((mine, all)),
            _ => return refused(StatusCode::SERVICE_UNAVAILABLE, "too many tails open", &[]),
        },
    };
    // (the same request is another read later: no cache keeps its answer)
    let moves = matches!(at, At::Now | At::Last(_));
    let rx = held.tail.subscribe();
    let writer = tenant.cfg.writes(stream);
    let f = match found(http, nodes, &held, stream, at, writer).await {
        Ok(f) => f,
        Err(r) => return r,
    };
    tenant.meter(Use::ReadBytes, f.msgs.iter().map(|m| m.len() as u64).sum());
    if let Some(r) = f.untold() {
        return r;
    }
    match live {
        None => {
            let up = f.up;
            let mut h = vec![
                ("content-type", f.content_type.clone()),
                ("stream-next-offset", offset(f.next)),
            ];
            if up {
                h.push(("stream-up-to-date", "true".into()));
            }
            if up && f.closed {
                h.push(("stream-closed", "true".into()));
            }
            h.extend(f.numbered());
            // (not known to be up to date, it is not kept: a client asks on from it at once)
            if moves || (f.next >= f.len && !up) {
                h.push(("cache-control", "no-store".into()));
            } else {
                h.push((
                    "cache-control",
                    "private, max-age=60, stale-while-revalidate=300".into(),
                ));
            }
            if !moves {
                let start = f.start;
                // (what the answer says of the tail is the tag's too: a kept answer that said
                // it is up to date is modified once that is not so, or not known)
                let said = match (up, f.closed) {
                    (true, true) => ":c",
                    (true, false) => "",
                    (false, _) => ":p",
                };
                let tag = format!("\"{:x}:{start}:{}{said}\"", f.id, f.next);
                if header(&req, IF_NONE_MATCH.as_str()) == Some(&tag) {
                    return reply(
                        StatusCode::NOT_MODIFIED,
                        Bytes::new(),
                        &[(ETAG.as_str(), tag)],
                    );
                }
                h.push((ETAG.as_str(), tag));
            }
            reply(StatusCode::OK, joined(f.json, &f.msgs), &h)
        }
        Some("long-poll") => {
            let _places = places;
            let mut r = long_poll(http, tenant, &held, stream, f, rx, cursor).await;
            if moves {
                let kept = "no-store".parse().expect("a header");
                r.headers_mut().insert("cache-control", kept);
            }
            r
        }
        Some("sse") => {
            let numbered = f.numbered();
            let base64 = !(f.content_type.starts_with("text/") || f.json);
            let sse = Sse {
                http: http.clone(),
                held,
                stream: stream.into(),
                tenant: tenant.clone(),
                from: f.next,
                id: f.id,
                first: Some(f),
                up: false,
                json: false,
                base64,
                given,
                started: leader0_gateway::clock::now(),
                done: false,
                _places: places,
            };
            let frames = futures_util::stream::unfold(sse, |mut s| async move {
                let chunk = s.next().await?;
                Some((Ok::<_, Infallible>(Frame::data(Bytes::from(chunk))), s))
            });
            let mut r = Response::new(BodyExt::boxed(StreamBody::new(frames)));
            let h = r.headers_mut();
            h.insert(CONTENT_TYPE, "text/event-stream".parse().expect("a header"));
            h.insert("cache-control", "no-cache".parse().expect("a header"));
            h.insert(
                "x-content-type-options",
                "nosniff".parse().expect("a header"),
            );
            h.insert(
                "cross-origin-resource-policy",
                "cross-origin".parse().expect("a header"),
            );
            if let Some((name, n)) = numbered {
                h.insert(name, n.parse().expect("a header"));
            }
            if base64 {
                h.insert(
                    "stream-sse-data-encoding",
                    "base64".parse().expect("a header"),
                );
            }
            r
        }
        Some(_) => bad("live is long-poll or sse"),
    }
}

/// A long poll: what is there, or the first append within `Durable::long_poll`, or 204.
async fn long_poll(
    http: &Http,
    tenant: &Tenant,
    held: &Held,
    stream: &str,
    mut f: Found,
    mut rx: tokio::sync::watch::Receiver<u64>,
    cursor: impl Fn() -> String,
) -> Response<Body> {
    let deadline = leader0_gateway::clock::tokio_now() + http.part::<Durable>().long_poll;
    let (start, numbered) = (f.start, f.numbered());
    while f.msgs.is_empty() && f.up && !f.closed {
        if tokio::time::timeout_at(deadline, rx.changed())
            .await
            .is_err()
        {
            break;
        }
        if let Err(r) = http.still(tenant).await {
            return from_refusal(r);
        }
        f = match found(
            http,
            http.client_for(tenant, stream),
            held,
            stream,
            At::Seq(f.next),
            tenant.cfg.writes(stream),
        )
        .await
        {
            Ok(got) if got.id == f.id => got,
            // (the stream it read is gone, and another created under its name)
            Ok(_) => return not_found(),
            Err(r) => return r,
        };
        tenant.meter(Use::ReadBytes, f.msgs.iter().map(|m| m.len() as u64).sum());
    }
    if let Some(r) = f.untold() {
        return r;
    }
    let up = f.up;
    let mut h = vec![("stream-next-offset", offset(f.next))];
    h.extend(numbered);
    if up {
        h.push(("stream-up-to-date", "true".into()));
    }
    if up && f.closed {
        h.push(("stream-closed", "true".into()));
    } else {
        h.push(("stream-cursor", cursor()));
    }
    if f.msgs.is_empty() {
        return reply(StatusCode::NO_CONTENT, Bytes::new(), &h);
    }
    h.push(("content-type", f.content_type.clone()));
    h.push((ETAG.as_str(), format!("\"{:x}:{start}:{}\"", f.id, f.next)));
    h.push((
        "cache-control",
        "private, max-age=60, stale-while-revalidate=300".into(),
    ));
    reply(StatusCode::OK, joined(f.json, &f.msgs), &h)
}

/// The lines of `text` as SSE has them: each ends at `\r\n`, `\n` or a lone `\r`, so that no
/// line end in a message is a line end of the event stream the reader sees.
pub fn lines(text: &str) -> impl Iterator<Item = &str> {
    text.split("\r\n").flat_map(|l| l.split(['\r', '\n']))
}

/// One SSE field line: `name:` and the value, with a space between only when the value
/// starts with one (a reader takes one space off what follows the colon).
pub fn field(name: &str, value: &str) -> String {
    match value.starts_with(' ') {
        true => format!("{name}: {value}\n"),
        false => format!("{name}:{value}\n"),
    }
}

/// An SSE read: each batch of messages as a `data` event and a `control` event after it.
struct Sse {
    http: Arc<Http>,
    held: Arc<Held>,
    stream: String,
    /// Whose it is: asked about before every read after the first (`Http::still`).
    tenant: Arc<Tenant>,
    /// The first read's, made before the response.
    first: Option<Found>,
    from: u64,
    /// The stream's incarnation (`Config::id`).
    id: u64,
    /// The last `control` event said it is up to date.
    up: bool,
    json: bool,
    base64: bool,
    given: Option<u64>,
    started: Instant,
    done: bool,
    /// Its place among the tenant's and the door's tails.
    _places: Option<(
        tokio::sync::OwnedSemaphorePermit,
        tokio::sync::OwnedSemaphorePermit,
    )>,
}

impl Sse {
    /// The next bytes of the event stream; None: it ends (closed and read to its end, a read
    /// failed, its tenant reads no more, or `Durable::sse_for` passed).
    async fn next(&mut self) -> Option<String> {
        if self.done {
            return None;
        }
        let mut sent = self.first.is_none();
        loop {
            let rx = self.held.tail.subscribe();
            let f = match self.first.take() {
                Some(f) => f,
                None => {
                    self.http.still(&self.tenant).await.ok()?;
                    found(
                        &self.http,
                        self.http.client_for(&self.tenant, &self.stream),
                        &self.held,
                        &self.stream,
                        At::Seq(self.from),
                        false,
                    )
                    .await
                    .ok()?
                }
            };
            // (created again under its name: another stream, which its reader begins)
            if f.id != self.id {
                return None;
            }
            let counted = f.msgs.iter().map(|m| m.len() as u64).sum();
            self.tenant.meter(Use::ReadBytes, counted);
            self.json = f.json;
            let up = f.up;
            // (a reader that was not told it is up to date is, once this gateway can tell)
            if !f.msgs.is_empty() || !sent || (up && (f.closed || !self.up)) {
                (self.from, self.up) = (f.next, up);
                let mut out = String::new();
                if !f.msgs.is_empty() {
                    out += &self.data(&f.msgs);
                }
                let mut ctl = serde_json::json!({ "streamNextOffset": offset(f.next) });
                if up && f.closed {
                    (ctl["streamClosed"], ctl["upToDate"]) = (true.into(), true.into());
                    self.done = true;
                } else {
                    let c = cursor(
                        leader0_client::now_ms(),
                        self.given,
                        rand::random_range(1..=3600),
                    );
                    (self.given, ctl["streamCursor"]) = (Some(c), c.to_string().into());
                    if up {
                        ctl["upToDate"] = true.into();
                    }
                }
                out += &format!("event: control\n{}\n", field("data", &ctl.to_string()));
                return Some(out);
            }
            sent = true;
            if leader0_gateway::clock::elapsed(self.started) >= self.http.part::<Durable>().sse_for
            {
                return None;
            }
            let mut rx = rx;
            match tokio::time::timeout(self.http.keep_alive, rx.changed()).await {
                Ok(_) => {}
                Err(_) => return Some(": keep-alive\n\n".into()),
            }
        }
    }

    /// A `data` event of `msgs`: text (a JSON array in JSON mode) a line each, or base64.
    fn data(&self, msgs: &[Bytes]) -> String {
        let body = joined(self.json, msgs);
        let text = match self.base64 {
            true => base64::engine::general_purpose::STANDARD.encode(&body),
            false => String::from_utf8_lossy(&body).into_owned(),
        };
        let mut out = String::from("event: data\n");
        for line in lines(&text) {
            out += &field("data", line);
        }
        out + "\n"
    }
}

#[cfg(test)]
mod props {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        /// Why: what a reader first reads of a stream says whose it is: a door's own record is
        /// ours, a message past the start is of a stream retention took the start of (never
        /// another's), one at the start is another's unless a checkpoint, and a fork's record
        /// says only that the stream is given. A `first_look` that mistook a trimmed stream for
        /// another's would answer 404 of what was written.
        #[test]
        fn a_first_event_says_whose_stream_it_is(
            seq in 0u64..3,
            body in prop::collection::vec(any::<u8>(), 0..8),
            kind in 0u8..4,
        ) {
            let payload = match kind {
                0 => Item::Data(body.clone().into()).encode(),
                1 => Item::Control(Control::Batch {
                    producer: None, stream_seq: None, closed: false, at_ms: 0,
                }).encode(),
                2 => b"{\"type\":\"fork\"}".to_vec(),
                _ => body.clone(),
            };
            let look = first_look(seq, &payload);
            match (Item::decode(&payload), seq) {
                (Some(Item::Fork(_)), _) => prop_assert_eq!(look, First::Given),
                (Some(Item::Control(_)), _) => prop_assert_eq!(look, First::Is(Whose::Ours)),
                (Some(Item::Data(_)), 1..) => prop_assert_eq!(look, First::Is(Whose::Taken)),
                _ => prop_assert!(matches!(look, First::Is(Whose::Ours | Whose::Another))),
            }
        }

        /// Why: a stream listed whose events no reader is given is its owner's until a fork's
        /// record was given; one not listed is taken by retention, whatever was given.
        #[test]
        fn a_stream_no_reader_is_given_is_taken_when_not_listed_else_ours_or_nothing(
            listed in any::<bool>(), given in any::<bool>(),
        ) {
            let want = match (listed, given) {
                (false, _) => Whose::Taken,
                (true, false) => Whose::Ours,
                (true, true) => Whose::Nothing,
            };
            prop_assert_eq!(unread(listed, given), want);
        }
    }

    /// Why: what a fork refused is answered with tells the client what to do: the door's own
    /// refusal as it is (429, and wait), a source gone 404, a stream in the way 409, and
    /// anything else 503 (ask again), a node that is behind the source's owner included.
    #[test]
    fn a_fork_s_refusals_are_answered_as_they_mean() {
        use leader0_client::Error;
        let of = |e: Error| fork_refused(e).status().as_u16();
        let rate = Refusal(StatusCode::TOO_MANY_REQUESTS, serde_json::json!({}));
        assert_eq!(of(Error::new(rate)), 429);
        assert_eq!(of(Error::new(ForkRefused::BeyondEnd(3))), 503);
        assert_eq!(of(Error::new(ForkRefused::NotOwned)), 404);
        assert_eq!(of(Error::new(ForkRefused::Conflict)), 409);
        assert_eq!(of(Error::new(ForkRefused::Exists)), 409);
        let other = std::io::Error::other("the nodes did not answer");
        assert_eq!(of(Error::new(other)), 503);
    }

    /// Why: a client may name the start of a stream as the reference server writes it (all
    /// zeros, with an underscore); and a fork's event, in a stream forked, is its own item.
    #[test]
    fn a_zero_offset_of_another_server_and_a_fork_s_event_are_read() {
        assert_eq!(
            parse_offset("0000000000000000_0000000000000000"),
            Some(At::Seq(0))
        );
        assert_eq!(parse_offset("0000000000000000_0000000000000001"), None);
        for junk in ["_", "0_", "__", "0000000000000000_000000000000000"] {
            assert_eq!(parse_offset(junk), None, "{junk}");
        }
        let ev = leader0_client_agents::fork_event("acme/a", 3);
        let item = Item::decode(&ev).expect("a fork's event");
        assert!(matches!(item, Item::Fork(_)), "{item:?}");
        assert_eq!(item.encode(), ev);
        assert_eq!(Item::decode(b"{\"type\":\"other\"}"), None);
    }

    /// Why: the protocol's readers compare offsets as strings to order positions, and send
    /// them back to resume. An offset must sort as its sequence number does and come back as
    /// it; the sentinels are no offset this door gives.
    #[test]
    fn the_sentinels_and_junk_are_not_offsets_given() {
        assert_eq!(parse_offset("-1"), Some(At::Start));
        assert_eq!(parse_offset("now"), Some(At::Now));
        for junk in [
            "",
            "1",
            "-2",
            "0000000000000000000a",
            "1,2",
            &"9".repeat(21),
        ] {
            assert_eq!(parse_offset(junk), None, "{junk}");
        }
        assert_eq!(offset(0), "00000000000000000000");
        assert_eq!(offset(u64::MAX).len(), 20);
    }

    /// Why: a header is a client's; only `true` closes, and anything else is as if absent.
    #[test]
    fn only_true_closes() {
        for yes in ["true", "TRUE", "True"] {
            assert!(says_true(Some(yes)), "{yes}");
        }
        for no in ["false", "yes", "1", "", " true"] {
            assert!(!says_true(Some(no)), "{no}");
        }
        assert!(!says_true(None));
    }

    /// Why: TTL is strict decimal (PROTOCOL.md 5.1): a lenient parse would take what the
    /// conformance suite says must be refused.
    #[test]
    fn a_ttl_is_strict_decimal() {
        assert_eq!(ttl("0"), Some(0));
        assert_eq!(ttl("3600"), Some(3600));
        for bad in [
            "",
            "+3600",
            "03600",
            "3600.0",
            "3.6e3",
            "-1",
            " 1",
            "99999999999999999999",
        ] {
            assert_eq!(ttl(bad), None, "{bad}");
        }
    }

    /// Why: JSON mode flattens one level of an array, and refuses an empty one on append
    /// and what is not JSON (PROTOCOL.md 9.1).
    #[test]
    fn json_mode_flattens_one_level() {
        let m = |b: &str| messages(true, b.as_bytes(), false);
        let s = |v: Vec<Bytes>| {
            v.iter()
                .map(|b| String::from_utf8(b.to_vec()).unwrap())
                .collect::<Vec<_>>()
        };
        assert_eq!(s(m(r#"{"a":1}"#).unwrap()), [r#"{"a":1}"#]);
        assert_eq!(
            s(m(r#"[{"a":1}, {"b":2}]"#).unwrap()),
            [r#"{"a":1}"#, r#"{"b":2}"#]
        );
        assert_eq!(s(m("[[1,2],[3,4]]").unwrap()), ["[1,2]", "[3,4]"]);
        assert_eq!(s(m("[[[1,2,3]]]").unwrap()), ["[[1,2,3]]"]);
        assert!(m("[]").is_err() && m("{").is_err() && m("").is_err());
        assert_eq!(messages(true, b"[]", true).unwrap().len(), 0);
        assert_eq!(s(messages(false, b"[]", false).unwrap()), ["[]"]);
    }

    /// The reference table of PROTOCOL.md 5.2.1 with batch identity: what a producer's
    /// request is answered, from the batches the producer has stored (epoch, seq, hash), in
    /// order.
    fn reference(stored: &[(u64, u64, u64)], epoch: u64, seq: u64, hash: u64) -> Decision {
        let Some(&(e, _, _)) = stored.last() else {
            return match seq {
                0 => Decision::Append,
                _ => Decision::NewEpochNotAtZero,
            };
        };
        let mine: Vec<_> = stored.iter().filter(|b| b.0 == e).collect();
        let last = mine.len() as u64 - 1;
        if epoch < e {
            Decision::Stale(e)
        } else if epoch > e {
            match seq {
                0 => Decision::Append,
                _ => Decision::NewEpochNotAtZero,
            }
        } else if seq <= last {
            match mine[seq as usize].2 == hash {
                true => Decision::Duplicate(last),
                false => Decision::Conflict,
            }
        } else if seq == last + 1 {
            Decision::Append
        } else {
            Decision::Gap(last + 1)
        }
    }

    /// Why: the door holds a stream's state for as long as a request holds it: past `most`
    /// streams, the one used longest ago that none holds is let go (taken over again at its
    /// next request), one a request holds is kept, and so is one used since: a busy door
    /// does not take every stream it serves over again at once.
    #[test]
    fn streams_no_request_holds_are_let_go_past_the_most() {
        let s = Streams::default();
        let a = s.held("a", 2);
        let _b = s.held("b", 2);
        assert_eq!(s.held.lock().len(), 2);
        drop(a);
        let _c = s.held("c", 2);
        let has = |n: &str| s.held.lock().contains(n);
        assert!(!has("a") && has("b") && has("c"));
        drop((_b, _c));
        drop(s.held("b", 2));
        drop(s.held("d", 2));
        assert!(
            has("b") && !has("c") && has("d"),
            "the one used longest ago goes"
        );
    }

    /// Why: a writer's read takes a stream over to answer, but not in a loop: once a
    /// `REFRESH` at most, whatever asks.
    #[test]
    fn a_read_takes_a_stream_over_once_a_refresh_at_most() {
        let held = Streams::default().held("s", 1);
        assert!(held.may_refresh());
        assert!(!held.may_refresh() && !held.may_refresh());
        std::thread::sleep(REFRESH);
        assert!(held.may_refresh());
        assert!(!held.may_refresh());
    }

    proptest! {
        /// Why: a checkpoint holds the last of a stream's state alone, and what it leaves out
        /// must be said not known (then the whole log is read), never answered wrongly: a
        /// message's place, and what a producer's request is answered, are those of the whole
        /// log or none, and the last ones, and every one after the checkpoint, are known.
        #[test]
        fn a_checkpoint_s_state_says_what_the_whole_log_says_or_that_it_does_not_know(
            events in proptest::collection::vec((any::<bool>(), 0u64..3), 0..40),
            cut in any::<prop::sample::Index>(),
            most in 0usize..6,
        ) {
            let cut = cut.index(events.len() + 1);
            let (mut all, mut some) = (Numbers::default(), Numbers::default());
            let (mut table, mut last) = (Producers::default(), Producers::default());
            let mut places = vec![];
            for (seq, &(message, epoch)) in events.iter().enumerate() {
                if seq == cut {
                    (some, last) = (all.recent(most), table.recent(most));
                    let json = serde_json::to_string(&(&some, &last)).unwrap();
                    let back: (Numbers, Producers) = serde_json::from_str(&json).unwrap();
                    prop_assert_eq!(&back, &(some.clone(), last.clone()));
                }
                if message {
                    places.push(seq as u64);
                }
                let next = table.0.get("p").filter(|p| p.epoch == epoch).map_or(0, |p| p.hashes.len() as u64);
                for (n, t) in [(&mut all, &mut table), (&mut some, &mut last)] {
                    n.next(message);
                    if t.decide("p", epoch, next, seq as u64) == Decision::Append {
                        t.stored("p", epoch, next, seq as u64);
                    }
                }
            }
            if cut == events.len() {
                (some, last) = (all.recent(most), table.recent(most));
            }
            prop_assert_eq!((all.messages, some.messages), (places.len() as u64, places.len() as u64));
            for (n, &seq) in places.iter().enumerate() {
                prop_assert_eq!(all.seq(n as u64), Some(seq));
                let got = some.seq(n as u64);
                prop_assert!(got == Some(seq) || (got.is_none() && (seq as usize) < cut), "{n} {got:?}");
            }
            prop_assert_eq!(all.seq(all.messages), some.seq(all.messages));
            let held = table.0.get("p").map_or(0, |p| p.hashes.len() as u64);
            for epoch in 0..3 {
                for seq in 0..held + 2 {
                    for hash in 0..events.len() as u64 + 1 {
                        let want = table.decide("p", epoch, seq, hash);
                        let got = last.decide("p", epoch, seq, hash);
                        let stored = matches!(want, Decision::Duplicate(_) | Decision::Conflict);
                        prop_assert!(got == want || (stored && got == Decision::Older), "{got:?} {want:?}");
                    }
                    prop_assert!(table.decide("p", epoch, seq, 0) != Decision::Older);
                }
            }
            if most > 0 && held > 0 {
                let p = &table.0["p"];
                let of = last.decide("p", p.epoch, held - 1, p.hashes[held as usize - 1]);
                prop_assert_eq!(of, Decision::Duplicate(held - 1));
            }
        }

        #[test]
        fn an_offset_sorts_as_its_sequence_number_and_comes_back_as_it(a: u64, b: u64) {
            prop_assert_eq!(parse_offset(&offset(a)), Some(At::Seq(a)));
            prop_assert_eq!(offset(a).cmp(&offset(b)), a.cmp(&b));
            prop_assert!(offset(a).bytes().all(|c| c.is_ascii_digit()));
        }

        /// Why: any string a client sends is an offset, a sentinel or refused, never a panic,
        /// and an offset parsed is the one it names.
        #[test]
        fn any_string_is_an_offset_it_names_or_none(s in ".{0,24}") {
            if let Some(At::Seq(n)) = parse_offset(&s) {
                prop_assert_eq!(offset(n), s);
            }
        }

        /// Why: a cursor never goes back, and is past the client's when the client's is not
        /// behind (PROTOCOL.md 10.1), by at most an hour of intervals.
        #[test]
        fn a_cursor_never_goes_back(now_ms in 1_728_432_000_000u64..2_000_000_000_000, given in proptest::option::of(0u64..2_000_000), jitter in 1u64..=3600) {
            let interval = (now_ms - 1_728_432_000_000) / 20_000;
            let c = cursor(now_ms, given, jitter);
            match given {
                Some(g) if g >= interval => prop_assert_eq!(c, g + jitter.div_ceil(20)),
                _ => prop_assert_eq!(c, interval),
            }
        }

        /// Why: an event's tag and control JSON are what the log is rebuilt from after a
        /// takeover: whatever they hold, they come back as they were, and any bytes decode
        /// to an item or none.
        #[test]
        fn an_item_comes_back_as_it_was(data in proptest::collection::vec(any::<u8>(), 0..40), id in ".{0,8}", e: u64, s: u64, h: u64, seq in proptest::option::of(".{0,8}"), closed: bool, junk in proptest::collection::vec(any::<u8>(), 0..40), id_f in ".{0,8}") {
            let items = [
                Item::Data(data.into()),
                Item::Control(Control::Batch { producer: Some((id, e, s, h)), stream_seq: seq, closed, at_ms: s }),
                Item::Control(Control::Config(Config { content_type: "text/plain".into(), ttl_s: Some(e), expires_ms: None, id: h, created_ms: s, fork: None })),
                Item::Control(Control::Config(Config { content_type: "text/plain".into(), ttl_s: None, expires_ms: Some(e), id: h, created_ms: s, fork: Some((id_f.clone(), e, s)) })),
            ];
            // (a control event of before `at_ms` and `created_ms` reads with them 0)
            let old = br#"c{"Batch":{"producer":null,"stream_seq":null,"closed":true}}"#;
            prop_assert_eq!(Item::decode(old), Some(Item::Control(Control::Batch { producer: None, stream_seq: None, closed: true, at_ms: 0 })));
            for i in items {
                prop_assert_eq!(Item::decode(&i.encode()), Some(i));
            }
            let _ = Item::decode(&junk);
        }

        /// Why: the producer table is what a retry is judged by (model rule `compare_bytes`).
        /// After any batches stored, each request is answered as the reference table says.
        #[test]
        fn a_producer_s_request_is_answered_as_the_table_says(
            steps in proptest::collection::vec((0u64..3, 0u64..4, 0u64..2), 0..12),
            ask in (0u64..3, 0u64..5, 0u64..2),
        ) {
            let (mut p, mut stored) = (Producers::default(), vec![]);
            for (e, s, h) in steps {
                let d = p.decide("p", e, s, h);
                prop_assert_eq!(&d, &reference(&stored, e, s, h));
                if d == Decision::Append {
                    p.stored("p", e, s, h);
                    stored.push((e, s, h));
                }
            }
            prop_assert_eq!(p.decide("p", ask.0, ask.1, ask.2), reference(&stored, ask.0, ask.1, ask.2));
            prop_assert_eq!(p.decide("other", 0, 0, 0), Decision::Append);
        }
    }
}

/// The door on one node over loopback (as `http::model`): the protocol as a client meets it.
#[cfg(test)]
mod model {
    use super::*;

    /// The door's products in these tests: Durable Streams alone.
    const PRODUCTS: leader0_gateway::http::Products = |_| Ok(vec![Arc::new(Durable::default())]);
    use leader0_gateway::testkit::{Node, one_node};
    use proptest::prelude::*;
    use std::net::SocketAddr;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    /// A node alone, and where it listens.
    async fn node() -> (SocketAddr, Node) {
        node_of(8 << 20).await
    }

    /// As `node`, with segments of `segment` bytes (a batch at the door's most needs 4 MiB).
    async fn node_of(segment: u64) -> (SocketAddr, Node) {
        let n = one_node().set("segment_size", segment).start().await;
        (n.addr(), n)
    }

    /// A gateway's door to the node at `node`, changed by `change`, and where it listens.
    async fn door(node: SocketAddr, change: impl FnOnce(&mut Http)) -> (Arc<Http>, SocketAddr) {
        let (http, at, _) = door_counted(node, change).await;
        (http, at)
    }

    /// As `door`, with its tenancy, which counts what each tenant used.
    async fn door_counted(
        node: SocketAddr,
        change: impl FnOnce(&mut Http),
    ) -> (
        Arc<Http>,
        SocketAddr,
        Arc<leader0_gateway::admit::testing::Counted>,
    ) {
        let config = format!(
            r#"{{"nodes": ["tcp://{node}"], "node_token": "tok",
                "tokens": [{{"token": "acme", "prefixes": ["acme/"]}}, {{"token": "bolt", "prefixes": ["bolt/"]}},
                           {{"token": "slow", "prefixes": ["slow/"], "append_bytes_per_s": 100}},
                           {{"token": "reader", "prefixes": ["acme/"], "write": false}},
                           {{"token": "writer", "prefixes": ["acme/"], "read": false}},
                           {{"token": "slow-unrated", "prefixes": ["slow/"]}},
                           {{"token": "claims", "prefixes": ["claims/"], "append_bytes_per_s": 1048576}},
                           {{"token": "fast", "prefixes": ["fast/"], "append_bytes_per_s": 1073741824}}]}}"#
        );
        let cfg = serde_json::from_str(&config).unwrap();
        let (mut http, counted) = leader0_gateway::testkit::open_counted(&cfg, PRODUCTS).unwrap();
        change(Arc::get_mut(&mut http).unwrap());
        let at = http.spawn_listener("127.0.0.1:0".parse().unwrap()).await;
        (http, at.unwrap(), counted)
    }

    /// An answer: its status, headers (names in lower case) and body.
    #[derive(Debug)]
    struct Got {
        status: u16,
        headers: HashMap<String, String>,
        body: String,
    }

    impl Got {
        fn h(&self, name: &str) -> Option<&str> {
            self.headers.get(name).map(String::as_str)
        }
    }

    /// One request as tenant `acme`, with more head lines (`name: value\r\n` each).
    async fn ask(at: SocketAddr, method: &str, path: &str, more: &str, body: &str) -> Got {
        ask_as(at, "acme", method, path, more, body).await
    }

    /// Whether the door's node did not answer in time (503: "0 of the 1 nodes needed
    /// answered", or the node's "rpc timeout"): the outcome is not known, and a client asks
    /// again.
    fn unanswered(g: &Got) -> bool {
        g.status == 503
            && (g.body.contains("nodes needed answered") || g.body.contains("rpc timeout"))
    }

    /// `ask_as`, asked again while the door's node does not answer in time (`unanswered`), at
    /// most 20 times; and whether it was. A runner that froze held the node's answer past the
    /// door's `rpc_timeout` (the proptest beside it took 44.8 s for 5).
    async fn ask_as_until_answered(
        at: SocketAddr,
        token: &str,
        method: &str,
        path: &str,
        more: &str,
        body: &str,
    ) -> (Got, bool) {
        let mut got = ask_as(at, token, method, path, more, body).await;
        let mut again = false;
        for _ in 0..20 {
            if !unanswered(&got) {
                break;
            }
            again = true;
            tokio::time::sleep(Duration::from_millis(50)).await;
            got = ask_as(at, token, method, path, more, body).await;
        }
        (got, again)
    }

    /// `ask_as_until_answered` as tenant `acme`.
    async fn ask_until_answered(
        at: SocketAddr,
        method: &str,
        path: &str,
        more: &str,
        body: &str,
    ) -> (Got, bool) {
        ask_as_until_answered(at, "acme", method, path, more, body).await
    }

    /// A create asked until answered: 201, or 200 if it was asked again (the first made it).
    async fn made(at: SocketAddr, token: &str, path: &str, more: &str, body: &str) {
        let (got, again) = ask_as_until_answered(at, token, "PUT", path, more, body).await;
        let made = got.status == 201 || (again && got.status == 200);
        assert!(made, "{} {}", got.status, got.body);
    }

    async fn ask_as(
        at: SocketAddr,
        token: &str,
        method: &str,
        path: &str,
        more: &str,
        body: &str,
    ) -> Got {
        let mut s = TcpStream::connect(at).await.unwrap();
        let head = format!(
            "{method} {path} HTTP/1.1\r\nhost: x\r\nauthorization: Bearer {token}\r\nconnection: close\r\n{more}content-length: {}\r\n\r\n",
            body.len()
        );
        // (a door that answers before it reads the body may close before it is all sent)
        let _ = (s.write_all(&[head.as_bytes(), body.as_bytes()].concat())).await;
        let mut got = vec![];
        let _ = s.read_to_end(&mut got).await;
        parse(&String::from_utf8_lossy(&got))
    }

    fn parse(got: &str) -> Got {
        let (head, body) = got.split_once("\r\n\r\n").unwrap_or((got, ""));
        let mut lines = head.split("\r\n");
        let status = lines
            .next()
            .unwrap()
            .split(' ')
            .nth(1)
            .unwrap()
            .parse()
            .unwrap();
        let headers = lines
            .filter_map(|l| l.split_once(": "))
            .map(|(k, v)| (k.to_ascii_lowercase(), v.to_string()))
            .collect();
        Got {
            status,
            headers,
            body: body.into(),
        }
    }

    /// The headers of a producer's batch.
    fn producing(id: &str, epoch: u64, seq: u64) -> String {
        format!(
            "content-type: text/plain\r\nproducer-id: {id}\r\nproducer-epoch: {epoch}\r\nproducer-seq: {seq}\r\n"
        )
    }

    const TEXT: &str = "content-type: text/plain\r\n";

    /// Why (`DoorRoom` in crates/models, rule `FirstPart`): a client that sends an append's head
    /// and no body holds no room, so an append that is ready is answered while that client still
    /// waits for its 408. This route's own reader took room at the head, for the length said,
    /// and held all of it for `body_timeout`, and the ready append waited as long for room and
    /// was told to come back. Through `Http::body` now.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_head_with_no_body_holds_no_room_a_ready_append_needs() {
        let (node, _n) = node().await;
        let (http, at) = door(node, |h| {
            h.admitted = leader0_wire::rpc::Meter::new(1 << 20);
            h.body_timeout = std::time::Duration::from_secs(20);
        })
        .await;
        let s = "/v1/stream/r";
        assert_eq!(ask(at, "PUT", s, TEXT, "").await.status, 201);
        let mut idle = TcpStream::connect(at).await.unwrap();
        let head = format!(
            "POST {s} HTTP/1.1\r\nauthorization: Bearer acme\r\n{TEXT}content-length: 1048576\r\n\r\n"
        );
        idle.write_all(head.as_bytes()).await.unwrap();
        // (time for the door to read the head: on a runner slower than this the test only
        // passes more easily, never fails)
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        assert_eq!(http.admitted.held(), 0, "room held for a head with no body");
        let got = ask(at, "POST", s, TEXT, "ready").await;
        assert!(got.status < 300, "{got:?}");
        let mut said = [0u8; 64];
        let early = tokio::time::timeout(std::time::Duration::from_millis(1), idle.read(&mut said));
        assert!(early.await.is_err(), "the idle client was answered first");
    }

    /// Why: an append whose body ends short of the length its head said is refused as the
    /// door's other routes refuse it (400, `Http::body`), and nothing of it is stored.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_append_whose_body_ends_short_of_its_length_is_refused() {
        let (node, _n) = node().await;
        let (_h, at) = door(node, |_| {}).await;
        let s = "/v1/stream/r";
        assert_eq!(ask(at, "PUT", s, TEXT, "").await.status, 201);
        let before = ask(at, "HEAD", s, "", "").await;
        let mut short = TcpStream::connect(at).await.unwrap();
        let req = format!(
            "POST {s} HTTP/1.1\r\nauthorization: Bearer acme\r\n{TEXT}content-length: 10\r\n\r\nhello"
        );
        short.write_all(req.as_bytes()).await.unwrap();
        short.shutdown().await.unwrap();
        let mut said = String::new();
        short.read_to_string(&mut said).await.unwrap();
        assert!(said.starts_with("HTTP/1.1 400"), "{said}");
        let tail = ask(at, "HEAD", s, "", "").await;
        let offset = |g: &Got| g.h("stream-next-offset").map(str::to_string);
        assert_eq!(offset(&tail), offset(&before), "{tail:?}");
    }

    /// Why: the life of a stream as a client meets it (PROTOCOL.md 5.1 to 5.6): a create is
    /// idempotent with its config and refused with another, appends read back in order from
    /// any offset given, HEAD says the tail, and a delete removes it (its name starts again).
    #[tokio::test]
    async fn a_stream_is_created_appended_read_and_deleted() {
        let (node, _n) = node().await;
        let (_h, at) = door(node, |_| {}).await;
        let s = "/v1/stream/life";
        assert_eq!(ask(at, "GET", s, "", "").await.status, 404);
        assert_eq!(ask(at, "HEAD", s, "", "").await.status, 404);
        let made = ask(at, "PUT", s, TEXT, "hello").await;
        assert_eq!(made.status, 201, "{made:?}");
        assert_eq!(made.h("location"), Some(&*format!("http://x{s}")));
        assert_eq!(ask(at, "PUT", s, TEXT, "").await.status, 200);
        assert_eq!(
            ask(at, "PUT", s, "content-type: application/json\r\n", "")
                .await
                .status,
            409
        );
        assert_eq!(
            ask(
                at,
                "PUT",
                s,
                "content-type: TEXT/PLAIN\r\nstream-ttl: 60\r\n",
                ""
            )
            .await
            .status,
            409
        );
        let a = ask(at, "POST", s, TEXT, " world").await;
        assert_eq!(a.status, 204, "{a:?}");
        let mid = a.h("stream-next-offset").unwrap().to_string();
        assert_eq!(
            ask(at, "POST", s, "content-type: TEXT/plain\r\n", "!")
                .await
                .status,
            204
        );
        assert_eq!(
            ask(at, "POST", s, "content-type: application/json\r\n", "1")
                .await
                .status,
            409
        );
        assert_eq!(ask(at, "POST", s, TEXT, "").await.status, 400);
        assert_eq!(ask(at, "POST", s, "", "x").await.status, 400);
        let all = ask(at, "GET", s, "", "").await;
        assert_eq!((all.status, all.body.as_str()), (200, "hello world!"));
        assert_eq!(all.h("stream-up-to-date"), Some("true"));
        assert_eq!(all.h("content-type"), Some("text/plain"));
        assert_eq!(all.h("stream-closed"), None);
        let tail = all.h("stream-next-offset").unwrap().to_string();
        assert!(mid < tail);
        assert_eq!(
            ask(at, "GET", &format!("{s}?offset=-1"), "", "").await.body,
            "hello world!"
        );
        assert_eq!(
            ask(at, "GET", &format!("{s}?offset={mid}"), "", "")
                .await
                .body,
            "!"
        );
        let end = ask(at, "GET", &format!("{s}?offset={tail}"), "", "").await;
        assert_eq!(
            (end.status, end.body.as_str(), end.h("stream-next-offset")),
            (200, "", Some(&*tail))
        );
        let now = ask(at, "GET", &format!("{s}?offset=now"), "", "").await;
        assert_eq!(
            (now.body.as_str(), now.h("stream-next-offset")),
            ("", Some(&*tail))
        );
        assert_eq!(now.h("etag"), None);
        // (a read at an offset is kept, up to date or not; one of the tail is another each time)
        assert_eq!(now.h("cache-control"), Some("no-store"));
        assert!(end.h("cache-control").unwrap().contains("max-age"));
        for bad in ["abc", "1", "99999999999999999999"] {
            assert_eq!(
                ask(at, "GET", &format!("{s}?offset={bad}"), "", "")
                    .await
                    .status,
                400,
                "{bad}"
            );
        }
        assert_eq!(
            ask(at, "GET", &format!("{s}?live=long-poll"), "", "")
                .await
                .status,
            400
        );
        assert_eq!(
            ask(at, "GET", &format!("{s}?offset=-1&live=x"), "", "")
                .await
                .status,
            400
        );
        let head = ask(at, "HEAD", s, "", "").await;
        assert_eq!(
            (head.status, head.h("stream-next-offset")),
            (200, Some(&*tail))
        );
        assert_eq!(head.h("cache-control"), Some("no-store"));
        assert_eq!(head.h("x-content-type-options"), Some("nosniff"));
        assert_eq!(ask(at, "DELETE", s, "", "").await.status, 204);
        assert_eq!(ask(at, "DELETE", s, "", "").await.status, 404);
        assert_eq!(ask(at, "GET", s, "", "").await.status, 404);
        assert_eq!(ask(at, "POST", s, TEXT, "x").await.status, 404);
        assert_eq!(ask(at, "PUT", s, TEXT, "again").await.status, 201);
        assert_eq!(ask(at, "GET", s, "", "").await.body, "again");
    }

    /// Why: a client may send any offset, one inside a batch too (a PUT's config and body are
    /// one): it was answered 503 ("holds nothing at"), as a fetch of the owner's log answered
    /// only the batches from it on. A read from inside a batch reads from that offset.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_read_from_an_offset_inside_a_batch_reads_from_there() {
        let (node, _n) = node().await;
        let (_h, at) = door(node, |_| {}).await;
        let json = "content-type: application/json\r\n";
        let s = "/v1/stream/inside";
        assert_eq!(ask(at, "PUT", s, json, "[1,2,3]").await.status, 201);
        for (from, want) in [(1, "[1,2,3]"), (2, "[2,3]"), (3, "[3]")] {
            let got = ask(at, "GET", &format!("{s}?offset={}", offset(from)), "", "").await;
            assert_eq!(
                (got.status, got.body.as_str()),
                (200, want),
                "{from}: {got:?}"
            );
        }
    }

    /// Why: a fork's body is read, with room for its bytes, before its copy, whose batches
    /// each take room as an append's (`charge`). A fork that held its body's room through the
    /// copy waited for room it held itself, as bodies taken part by part did
    /// (`MC_door_room_per_part`), and one whose body and a batch of its source fit the room
    /// one at a time, not together, was told to come back (503). The body's room is given
    /// back before the copy: the body is in memory by then.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_fork_whose_body_and_copy_fit_one_at_a_time_is_created() {
        let (node, _n) = node().await;
        let (_h, at) = door(node, |h| {
            h.admitted = leader0_wire::rpc::Meter::new(1 << 20);
            h.body_timeout = std::time::Duration::from_secs(1);
        })
        .await;
        let big = "x".repeat(600 << 10);
        assert_eq!(
            ask(at, "PUT", "/v1/stream/src", TEXT, &big).await.status,
            201
        );
        let from = format!("stream-forked-from: /v1/stream/src\r\n{TEXT}");
        let f = ask(at, "PUT", "/v1/stream/fork", &from, &big).await;
        assert_eq!(f.status, 201, "{f:?}");
        let got = ask(at, "GET", "/v1/stream/fork?offset=-1", "", "").await;
        assert_eq!(got.body.len(), 2 * big.len());
    }

    /// Waits until the node heard what the door's owner of `acme/{name}` stored last, its
    /// checkpoint included: it is told just after the append's answer, and a claim or a fork
    /// asked before then does not know of it.
    async fn told(h: &Http, name: &str) {
        let held = h.part::<Durable>().streams.held(&format!("acme/{name}"), 1);
        held.ds.read().await.as_ref().unwrap().owner.told().await;
    }

    /// A relay to `node`, which hears an owner's append is acknowledged as late as it may:
    /// only once it answered an owner that asks that it is told, a while after, or `never` (the
    /// node tells it on its own just after the append's answer, which a test cannot hold back).
    /// A fork before then is refused as the node refuses one.
    async fn told_late(node: SocketAddr, never: bool) -> SocketAddr {
        use leader0_wire::proto::{Frame, Kind, OwnerCode, OwnerReq, OwnerResp};
        use leader0_wire::proto::{decode_owner, encode_owner};
        use std::sync::atomic::Ordering::Relaxed;
        let bytes = |f: &Frame| {
            let mut b = Default::default();
            f.encode_into(&mut b);
            b
        };
        let relay = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let via = relay.local_addr().unwrap();
        let untold = Arc::new(std::sync::atomic::AtomicBool::new(false));
        tokio::spawn(async move {
            while let Ok((from, _)) = relay.accept().await {
                let to = TcpStream::connect(node).await.unwrap();
                let ((mut fr, fw), (mut tr, mut tw)) = (from.into_split(), to.into_split());
                let fw = Arc::new(tokio::sync::Mutex::new(fw));
                let (untold, answers) = (untold.clone(), fw.clone());
                let telling = Arc::new(parking_lot::Mutex::new(None));
                let (asked, heard) = (telling.clone(), untold.clone());
                tokio::spawn(async move {
                    let mut buf = Default::default();
                    while let Ok(Some(f)) = leader0_wire::rpc::read_frame(&mut tr, &mut buf).await {
                        if *telling.lock() == Some(f.req_id) {
                            tokio::time::sleep(Duration::from_millis(50)).await;
                            heard.store(never, Relaxed);
                        }
                        let _ = fw.lock().await.write_all(&bytes(&f)).await;
                    }
                });
                tokio::spawn(async move {
                    let mut buf = Default::default();
                    while let Ok(Some(f)) = leader0_wire::rpc::read_frame(&mut fr, &mut buf).await {
                        let req = (f.kind == Kind::Owner)
                            .then(|| decode_owner::<OwnerReq>(&f.body).unwrap().0);
                        match req {
                            Some(OwnerReq::Append { .. }) => untold.store(true, Relaxed),
                            Some(OwnerReq::Current { told: true, .. }) => {
                                *asked.lock() = Some(f.req_id)
                            }
                            Some(OwnerReq::Fork { .. }) if untold.load(Relaxed) => {
                                let (code, why) = (OwnerCode::BeyondEnd, "not told yet".into());
                                let no = OwnerResp::Refused { code, at: 0, why };
                                let no = Frame::new(Kind::Owner, f.req_id, encode_owner(&no, &[]));
                                let _ = answers.lock().await.write_all(&bytes(&no)).await;
                                continue;
                            }
                            _ => {}
                        }
                        let _ = tw.write_all(&bytes(&f)).await;
                    }
                });
            }
        });
        via
    }

    /// Why: a stream may be forked at its end as soon as its append is answered. A node takes a
    /// fork up to what the source's owner told it is acknowledged, which it is told just after
    /// the answer: asked before, it said an acknowledged end is past the stream's (400).
    #[tokio::test]
    async fn a_stream_is_forked_as_soon_as_its_append_is_answered() {
        let (node, _n) = node().await;
        let (h, at) = door(told_late(node, false).await, |_| {}).await;
        assert_eq!(
            ask(at, "PUT", "/v1/stream/src", TEXT, "a").await.status,
            201
        );
        let epoch = async || {
            let held = h.part::<Durable>().streams.held("acme/src", 1);
            let g = held.ds.read().await;
            g.as_ref().unwrap().owner.epoch()
        };
        let owner = epoch().await;
        let from = "stream-forked-from: /v1/stream/src\r\n";
        let f = ask(at, "PUT", "/v1/stream/fork", from, "").await;
        assert_eq!(f.status, 201, "{f:?}");
        assert_eq!(ask(at, "GET", "/v1/stream/fork", "", "").await.body, "a");
        // (nor is the source taken over again for it, while no other owner came)
        assert_eq!(epoch().await, owner);
    }

    /// Why: a node that is behind takes the fork once it caught up: the client is told to come
    /// back (503), not that an acknowledged end is not one (400).
    #[tokio::test]
    async fn a_fork_no_node_can_take_yet_is_asked_again() {
        let (node, _n) = node().await;
        let (_h, at) = door(told_late(node, true).await, |_| {}).await;
        let made = ask(at, "PUT", "/v1/stream/src", TEXT, "a").await;
        assert_eq!(made.status, 201);
        let from = "stream-forked-from: /v1/stream/src\r\n";
        let f = ask(at, "PUT", "/v1/stream/fork", from, "").await;
        assert_eq!(f.status, 503, "{f:?}");
    }

    /// Why: a fork is of its source as it is, whichever gateway wrote it last: one that still
    /// held the source from before forked it without what another was acknowledged since, and
    /// refused the offset that one had answered.
    #[tokio::test]
    async fn a_source_written_through_another_gateway_is_forked_whole() {
        let (node, _n) = node().await;
        let ((_a, a), (_b, b)) = (door(node, |_| {}).await, door(node, |_| {}).await);
        assert_eq!(ask(a, "PUT", "/v1/stream/src", TEXT, "a").await.status, 201);
        let from = "stream-forked-from: /v1/stream/src\r\n";
        for (fork, says) in [("end", false), ("offset", true)] {
            // (the other gateway's append, while this one holds the stream)
            assert_eq!(
                ask(a, "POST", "/v1/stream/src", TEXT, "b").await.status,
                204
            );
            let last = ask(b, "POST", "/v1/stream/src", TEXT, "c").await;
            assert_eq!(last.status, 204);
            let end = last.h("stream-next-offset").unwrap();
            let from = match says {
                true => format!("{from}stream-fork-offset: {end}\r\n"),
                false => from.to_string(),
            };
            let fork = format!("/v1/stream/{fork}");
            let f = ask(a, "PUT", &fork, &from, "").await;
            assert_eq!(f.status, 201, "{f:?}");
            let source = ask(b, "GET", "/v1/stream/src", "", "").await.body;
            assert_eq!(ask(a, "GET", &fork, "", "").await.body, source);
        }
    }

    /// Why: a fork's own last append (its config and its body's messages, `store`) is bytes
    /// in flight as any append's, and takes room among them (with its
    /// body's room given back before the copy, it took none). Taken again once the copy is
    /// done, when the fork holds nothing: it waits behind a door that is full then, and is
    /// stored once there is room.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_fork_s_own_append_waits_for_room_in_a_full_door() {
        let (node, _n) = node().await;
        let budget = 1 << 20;
        let (http, at) = door(node, |h| {
            h.admitted = leader0_wire::rpc::Meter::new(budget);
            h.body_timeout = std::time::Duration::from_secs(20);
        })
        .await;
        assert_eq!(ask(at, "PUT", "/v1/stream/src", TEXT, "").await.status, 201);
        let mut fork = TcpStream::connect(at).await.unwrap();
        let head = format!(
            "PUT /v1/stream/fork HTTP/1.1\r\nauthorization: Bearer acme\r\n{TEXT}\
             stream-forked-from: /v1/stream/src\r\ncontent-length: 65536\r\n\r\na"
        );
        fork.write_all(head.as_bytes()).await.unwrap();
        while http.admitted.held() == 0 {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        // the door but 4 KiB, asked for while the fork's body holds its room: given it the
        // moment the body's room is given back (first come first served), before the fork's
        // own append asks; the copy's last charge, its fork event, fits in what is left
        let full = {
            let meter = http.admitted.clone();
            tokio::spawn(async move { meter.admit(budget - (4 << 10)).await })
        };
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        let rest = "b".repeat((64 << 10) - 1);
        fork.write_all(rest.as_bytes()).await.unwrap();
        let mut said = vec![0u8; 4096];
        let early =
            tokio::time::timeout(std::time::Duration::from_millis(300), fork.read(&mut said));
        assert!(
            early.await.is_err(),
            "the fork was stored with the door full"
        );
        drop(full.await.unwrap());
        let n = fork.read(&mut said).await.unwrap();
        let got = String::from_utf8_lossy(&said[..n]);
        assert!(got.starts_with("HTTP/1.1 201"), "{got}");
        let read = ask(at, "GET", "/v1/stream/fork?offset=-1", "", "").await;
        assert_eq!(read.body, format!("a{rest}"));
    }

    /// Why: a fork (`Stream-Forked-From`) reads its source's messages before its offset (its
    /// head by default), then its own, while the source goes on alone; it takes the source's
    /// content type and TTL unless it says its own, starts open, and knows none of the
    /// source's producers. It is refused for another content type, a source that is not, an
    /// offset past the source's end, and a name in use with another fork; asked again, it is
    /// the same. A fork of a fork reads all three.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_fork_reads_its_source_s_prefix_then_its_own() {
        let (node, _n) = node().await;
        let (_h, at) = door(node, |_| {}).await;
        let (a, b, c, d) = (
            "/v1/stream/a",
            "/v1/stream/b",
            "/v1/stream/c",
            "/v1/stream/d",
        );
        let made = ask(at, "PUT", a, &format!("{TEXT}stream-ttl: 600\r\n"), "one").await;
        assert_eq!(made.status, 201);
        let mid = made.h("stream-next-offset").unwrap().to_string();
        assert_eq!(
            ask(at, "POST", a, &producing("p", 0, 0), "two")
                .await
                .status,
            200
        );
        let closing = format!("{TEXT}stream-closed: true\r\n");
        assert!(ask(at, "POST", a, &closing, "").await.status < 300);
        let from = |s: &str, more: &str| format!("stream-forked-from: {s}\r\n{more}");
        let f = ask(at, "PUT", b, &from(a, ""), "").await;
        assert_eq!(f.status, 201, "{f:?}");
        let got = ask(at, "GET", &format!("{b}?offset=-1"), "", "").await;
        assert_eq!((got.status, got.body.as_str()), (200, "onetwo"), "{got:?}");
        assert_eq!(got.h("content-type"), Some("text/plain"));
        let h = ask(at, "HEAD", b, "", "").await;
        assert_eq!(
            (h.h("stream-ttl"), h.h("stream-closed")),
            (Some("600"), None)
        );
        // (p's seq 0 here is p's first: other bytes are stored, not a conflict)
        assert_eq!(
            ask(at, "POST", b, &producing("p", 0, 0), "three")
                .await
                .status,
            200
        );
        let got = ask(at, "GET", &format!("{b}?offset=-1"), "", "").await;
        assert_eq!(got.body, "onetwothree");
        // (the source goes on alone, closed)
        let got = ask(at, "GET", &format!("{a}?offset=-1"), "", "").await;
        assert_eq!(
            (got.body.as_str(), got.h("stream-closed")),
            ("onetwo", Some("true"))
        );
        // at the head, asked again once the source has grown: the same fork (the head it
        // was asked at, not the source's now)
        assert_eq!(ask(at, "PUT", "/v1/stream/r", TEXT, "").await.status, 201);
        let r_fork = ask(at, "PUT", "/v1/stream/rf", &from("/v1/stream/r", ""), "").await;
        assert_eq!(r_fork.status, 201);
        assert_eq!(
            ask(at, "POST", "/v1/stream/r", TEXT, "later").await.status,
            204
        );
        let again = ask(at, "PUT", "/v1/stream/rf", &from("/v1/stream/r", ""), "").await;
        assert_eq!(again.status, 200, "{again:?}");
        assert_eq!(
            again.h("stream-next-offset"),
            r_fork.h("stream-next-offset")
        );
        // at an offset; and asked again, the same
        // (its source's content type, said)
        let at_mid = from(a, &format!("{TEXT}stream-fork-offset: {mid}\r\n"));
        assert_eq!(ask(at, "PUT", c, &at_mid, "").await.status, 201);
        assert_eq!(ask(at, "PUT", c, &at_mid, "").await.status, 200);
        // (no offset named: the fork it is; another offset named: another fork)
        assert_eq!(ask(at, "PUT", c, &from(a, ""), "").await.status, 200);
        let at_0 = from(a, &format!("stream-fork-offset: {}\r\n", offset(0)));
        assert_eq!(ask(at, "PUT", c, &at_0, "").await.status, 409);
        assert_eq!(
            ask(at, "GET", &format!("{c}?offset=-1"), "", "").await.body,
            "one"
        );
        // a fork of a fork
        assert_eq!(ask(at, "PUT", d, &from(b, ""), "four").await.status, 201);
        let got = ask(at, "GET", &format!("{d}?offset=-1"), "", "").await;
        assert_eq!(got.body, "onetwothreefour");
        // refused
        let json = "content-type: application/json\r\n";
        let e = "/v1/stream/e";
        assert_eq!(ask(at, "PUT", e, &from(a, json), "").await.status, 409);
        assert_eq!(
            ask(at, "PUT", e, &from("/v1/stream/no", ""), "")
                .await
                .status,
            404
        );
        let past = from(a, &format!("stream-fork-offset: {}\r\n", offset(1 << 40)));
        assert_eq!(ask(at, "PUT", e, &past, "").await.status, 400);
        assert_eq!(ask(at, "GET", e, "", "").await.status, 404);
    }

    /// Why: a gateway that dies between a fork's copy and its config leaves the copy with its
    /// source's config (closed, as the source was); the fork asked again finishes it: its own
    /// config, open; and another fork to that name is refused once it has.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_fork_cut_short_before_its_config_is_finished_when_asked_again() {
        let (node, _n) = node().await;
        let (h, at) = door(node, |_| {}).await;
        let (a, f) = ("/v1/stream/a", "/v1/stream/f");
        let closed = format!("{TEXT}stream-closed: true\r\n");
        let made = ask(at, "PUT", a, &closed, "x").await;
        let len = parse_offset(made.h("stream-next-offset").unwrap());
        let Some(At::Seq(len)) = len else {
            panic!("{made:?}")
        };
        // (the copy, and no config: as `fork` leaves it when the gateway dies there)
        told(&h, "a").await;
        let epoch = leader0_client::epoch_nanos();
        let o = leader0_client_agents::fork(&h.client, "acme/a", len, "acme/f", epoch);
        drop(o.await.unwrap());
        let half = ask(at, "HEAD", f, "", "").await;
        assert_eq!(half.h("stream-closed"), Some("true"), "{half:?}");
        let fork = "stream-forked-from: /v1/stream/a\r\n";
        // (a fork at another offset over that copy: in its way)
        let other = format!("{fork}stream-fork-offset: {}\r\n", offset(1));
        assert_eq!(ask(at, "PUT", f, &other, "").await.status, 409);
        assert_eq!(ask(at, "PUT", f, fork, "").await.status, 201);
        let done = ask(at, "HEAD", f, "", "").await;
        assert_eq!((done.status, done.h("stream-closed")), (200, None));
        assert_eq!(
            ask(at, "GET", &format!("{f}?offset=-1"), "", "").await.body,
            "x"
        );
        assert_eq!(ask(at, "PUT", f, fork, "").await.status, 200);
        let at_0 = format!("{fork}stream-fork-offset: {}\r\n", offset(0));
        assert_eq!(ask(at, "PUT", f, &at_0, "").await.status, 409);
    }

    /// Why: what a fork is refused before it copies anything, and what it takes from the
    /// request: a source no name, one the token may not read, an offset or a lifetime that is
    /// none, a body that is not JSON for a JSON source, a stream in the way that is not a
    /// Durable Streams stream; a fork at `-1` takes nothing, one created closed is closed,
    /// and its own TTL is its.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_fork_takes_what_its_request_says_and_refuses_what_is_none() {
        let (node, _n) = node().await;
        let (_h, at) = door(node, |_| {}).await;
        let json = "content-type: application/json\r\n";
        assert_eq!(ask(at, "PUT", "/v1/stream/a", TEXT, "x").await.status, 201);
        assert_eq!(
            ask(at, "PUT", "/v1/stream/j", json, "[1]").await.status,
            201
        );
        let from = |s: &str, more: &str| format!("stream-forked-from: {s}\r\n{more}");
        let e = "/v1/stream/e";
        let a = "/v1/stream/a";
        assert_eq!(
            ask(at, "PUT", e, &from("/v1/stream/", ""), "").await.status,
            404
        );
        let w = ask_as(at, "writer", "PUT", e, &from(a, ""), "").await;
        assert_eq!(w.status, 403);
        for more in [
            "stream-fork-offset: soon\r\n",
            "stream-fork-offset: 00000000000000000000\r\nstream-fork-sub-offset: 99999999999999999999\r\n",
            "stream-ttl: x\r\n",
        ] {
            assert_eq!(
                ask(at, "PUT", e, &from(a, more), "").await.status,
                400,
                "{more}"
            );
        }
        let jf = ask(at, "PUT", e, &from("/v1/stream/j", ""), "not json").await;
        assert_eq!(jf.status, 400);
        // a stream in the way that is no Durable Streams stream (the owner routes')
        let claim = ask(at, "POST", "/v1/streams/acme/o/claim", "", "").await;
        assert_eq!(claim.status, 200, "{claim:?}");
        let epoch = claim.body.split("\"epoch\":").nth(1).unwrap();
        let epoch: String = epoch.chars().take_while(char::is_ascii_digit).collect();
        let own = format!("leader0-owner-epoch: {epoch}\r\n");
        let x = ask(at, "POST", "/v1/streams/acme/o/events", &own, "x").await;
        assert_eq!(x.status, 200);
        assert_eq!(
            ask(at, "PUT", "/v1/stream/o", &from(a, ""), "")
                .await
                .status,
            409
        );
        // at -1, closed, with its own TTL
        let mine = from(
            a,
            "stream-fork-offset: -1\r\nstream-closed: true\r\nstream-ttl: 9\r\n",
        );
        assert_eq!(ask(at, "PUT", "/v1/stream/b", &mine, "").await.status, 201);
        let b = ask(at, "GET", "/v1/stream/b?offset=-1", "", "").await;
        assert_eq!((b.body.as_str(), b.h("stream-closed")), ("", Some("true")));
        let h = ask(at, "HEAD", "/v1/stream/b", "", "").await;
        assert_eq!(h.h("stream-ttl"), Some("9"));
    }

    /// Why: a fork at a sub-offset (`Stream-Fork-Sub-Offset`) takes the first bytes of the
    /// message at its offset (or, in JSON, the first messages of its batch), and no more;
    /// one past the message, apart from an offset or a fork, or not a number, is refused.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_fork_at_a_sub_offset_takes_part_of_a_message() {
        let (node, _n) = node().await;
        let (_h, at) = door(node, |_| {}).await;
        let (a, j) = ("/v1/stream/a", "/v1/stream/j");
        assert_eq!(ask(at, "PUT", a, TEXT, "hello").await.status, 201);
        let json = "content-type: application/json\r\n";
        assert_eq!(
            ask(at, "PUT", j, json, r#"[{"a":1},{"b":2},{"c":3}]"#)
                .await
                .status,
            201
        );
        let fork = |from: &str, sub: &str| {
            format!(
                "stream-forked-from: {from}\r\nstream-fork-offset: {}\r\nstream-fork-sub-offset: {sub}\r\n",
                offset(0)
            )
        };
        assert_eq!(
            ask(at, "PUT", "/v1/stream/b", &fork(a, "3"), "")
                .await
                .status,
            201
        );
        let got = ask(at, "GET", "/v1/stream/b?offset=-1", "", "").await;
        assert_eq!(got.body, "hel");
        assert_eq!(
            ask(at, "PUT", "/v1/stream/k", &fork(j, "2"), "")
                .await
                .status,
            201
        );
        let got = ask(at, "GET", "/v1/stream/k?offset=-1", "", "").await;
        assert_eq!(got.body, r#"[{"a":1},{"b":2}]"#);
        // (a JSON sub-offset past what the stream can hold is refused before it is read)
        let huge = ask(
            at,
            "PUT",
            "/v1/stream/e",
            &fork(j, "18446744073709551615"),
            "",
        )
        .await;
        assert_eq!(huge.status, 400);
        assert!(huge.body.contains("holds"), "{huge:?}");
        // (from a batch of three, after the control event a batch begins with: three are its,
        // four past its messages, five past what the stream holds)
        assert_eq!(ask(at, "PUT", "/v1/stream/j3", json, "").await.status, 201);
        let three = r#"[{"a":1},{"b":2},{"c":3}]"#;
        let batch = ask(at, "POST", "/v1/stream/j3", json, three).await;
        assert_eq!(batch.status, 204);
        let from_batch = |sub: &str| {
            format!(
                "stream-forked-from: /v1/stream/j3\r\nstream-fork-offset: {}\r\nstream-fork-sub-offset: {sub}\r\n",
                offset(1)
            )
        };
        let made = ask(at, "PUT", "/v1/stream/all", &from_batch("3"), "").await;
        assert_eq!(made.status, 201, "{made:?}");
        let all = ask(at, "GET", "/v1/stream/all?offset=-1", "", "").await;
        assert_eq!(all.body, three);
        let four = ask(at, "PUT", "/v1/stream/e", &from_batch("4"), "").await;
        assert!(
            four.status == 400 && four.body.contains("message"),
            "{four:?}"
        );
        let five = ask(at, "PUT", "/v1/stream/e", &from_batch("5"), "").await;
        assert!(
            five.status == 400 && five.body.contains("holds"),
            "{five:?}"
        );
        for (sub, from) in [("6", a), ("4", j), ("x", a), ("-1", a)] {
            let e = ask(at, "PUT", "/v1/stream/e", &fork(from, sub), "").await;
            assert_eq!(e.status, 400, "{sub}: {e:?}");
        }
        let apart = format!("stream-forked-from: {a}\r\nstream-fork-sub-offset: 2\r\n");
        assert_eq!(ask(at, "PUT", "/v1/stream/e", &apart, "").await.status, 400);
        let alone = "stream-fork-sub-offset: 0\r\n";
        assert_eq!(ask(at, "PUT", "/v1/stream/e", alone, "").await.status, 400);
    }

    /// Why: what the door refuses before it touches a stream: another tenant's or a reader's
    /// write, a fork of a stream that is not, the subscription APIs, a name the nodes
    /// cannot store, both TTL and expiry, a bad TTL or time, and producer headers apart.
    #[tokio::test]
    async fn what_the_door_refuses() {
        let (node, _n) = node().await;
        let (_h, at) = door(node, |_| {}).await;
        let s = "/v1/stream/r";
        assert_eq!(ask_as(at, "reader", "PUT", s, TEXT, "").await.status, 403);
        assert_eq!(ask_as(at, "nobody", "GET", s, "", "").await.status, 401);
        assert_eq!(
            ask(
                at,
                "PUT",
                "/v1/stream/f",
                "stream-forked-from: /v1/stream/r\r\n",
                ""
            )
            .await
            .status,
            404
        );
        assert_eq!(
            ask(at, "PUT", "/v1/stream/__ds/subscriptions/1", "", "")
                .await
                .status,
            501
        );
        assert_eq!(ask(at, "GET", "/v1/stream/", "", "").await.status, 404);
        assert_eq!(ask(at, "PUT", "/v1/stream/%zz", "", "").await.status, 404);
        assert_eq!(ask(at, "PATCH", s, "", "").await.status, 405);
        let both = "stream-ttl: 5\r\nstream-expires-at: 2099-01-01T00:00:00Z\r\n";
        assert_eq!(ask(at, "PUT", s, both, "").await.status, 400);
        assert_eq!(
            ask(at, "PUT", s, "stream-ttl: 05\r\n", "").await.status,
            400
        );
        assert_eq!(
            ask(at, "PUT", s, "stream-expires-at: soon\r\n", "")
                .await
                .status,
            400
        );
        assert_eq!(ask(at, "PUT", s, TEXT, "mine").await.status, 201);
        assert_eq!(ask_as(at, "reader", "GET", s, "", "").await.body, "mine");
        // (another tenant's name is its own stream)
        assert_eq!(ask_as(at, "bolt", "GET", s, "", "").await.status, 404);
        assert_eq!(
            ask_as(at, "bolt", "PUT", s, TEXT, "theirs").await.status,
            201
        );
        assert_eq!(ask(at, "GET", s, "", "").await.body, "mine");
        assert_eq!(ask_as(at, "reader", "POST", s, TEXT, "x").await.status, 403);
        for partial in [
            "producer-id: p\r\n",
            "producer-id: p\r\nproducer-epoch: 0\r\n",
            "producer-id: \r\nproducer-epoch: 0\r\nproducer-seq: 0\r\n",
            "producer-id: p\r\nproducer-epoch: -1\r\nproducer-seq: 0\r\n",
            "producer-id: p\r\nproducer-epoch: 0\r\nproducer-seq: 9007199254740992\r\n",
            "producer-id: p\r\nproducer-epoch: 9007199254740992\r\nproducer-seq: 0\r\n",
        ] {
            let got = ask(at, "POST", s, &format!("{TEXT}{partial}"), "x").await;
            assert_eq!(got.status, 400, "{partial}");
        }
        let most = "producer-id: p\r\nproducer-epoch: 9007199254740991\r\nproducer-seq: 0\r\n";
        let most = ask(at, "POST", s, &format!("{TEXT}{most}"), "x").await;
        assert_eq!(most.status, 200);
        assert_eq!(
            ask(at, "GET", &format!("{s}?offset=%zz"), "", "")
                .await
                .status,
            400
        );
        // an owned stream of the owner routes' is no Durable Streams stream
        let claim = ask(at, "POST", "/v1/streams/acme/o/claim", "", "").await;
        let epoch = claim
            .body
            .split("\"epoch\":")
            .nth(1)
            .unwrap()
            .split(|c: char| !c.is_ascii_digit())
            .next()
            .unwrap()
            .to_string();
        let own = format!("leader0-owner-epoch: {epoch}\r\n");
        assert_eq!(
            ask(at, "POST", "/v1/streams/acme/o/events", &own, "x")
                .await
                .status,
            200
        );
        assert_eq!(ask(at, "PUT", "/v1/stream/o", TEXT, "").await.status, 409);
        assert_eq!(ask(at, "GET", "/v1/stream/o", "", "").await.status, 404);
    }

    /// Why: an idempotent producer's batches are its batch identity (PROTOCOL.md 5.2.1): the
    /// next is stored (200), a retry of a stored one is a duplicate (204, with the highest
    /// seq) if its bytes are the same and a conflict if not, an older epoch is fenced (403,
    /// with the epoch now), a gap says the seq it expects, and a new epoch starts at 0. Each
    /// is the same from a gateway started since, which rebuilt the table from the log (model
    /// rule `rescan`), and nothing is stored twice.
    #[tokio::test]
    async fn a_producer_s_batches_are_stored_once_through_a_gateway_s_restart() {
        let (node, _n) = node().await;
        let (h, at) = door(node, |_| {}).await;
        let s = "/v1/stream/p";
        assert_eq!(ask(at, "PUT", s, TEXT, "").await.status, 201);
        let first = ask(at, "POST", s, &producing("p", 0, 0), "a").await;
        assert_eq!(
            (
                first.status,
                first.h("producer-epoch"),
                first.h("producer-seq")
            ),
            (200, Some("0"), Some("0"))
        );
        assert_eq!(
            ask(at, "POST", s, &producing("p", 0, 1), "b").await.status,
            200
        );
        drop(h);
        for (h, at) in [door(node, |_| {}).await, door(node, |_| {}).await] {
            let dup = ask(at, "POST", s, &producing("p", 0, 0), "a").await;
            assert_eq!(
                (dup.status, dup.h("producer-seq")),
                (204, Some("1")),
                "{dup:?}"
            );
            assert_eq!(
                ask(at, "POST", s, &producing("p", 0, 1), "B").await.status,
                409
            );
            let gap = ask(at, "POST", s, &producing("p", 0, 3), "d").await;
            assert_eq!(
                (
                    gap.status,
                    gap.h("producer-expected-seq"),
                    gap.h("producer-received-seq")
                ),
                (409, Some("2"), Some("3"))
            );
            assert_eq!(
                ask(at, "POST", s, &producing("q", 0, 1), "x").await.status,
                400
            );
            drop(h);
        }
        let (_h, at) = door(node, |_| {}).await;
        assert_eq!(
            ask(at, "POST", s, &producing("p", 1, 1), "x").await.status,
            400
        );
        assert_eq!(
            ask(at, "POST", s, &producing("p", 1, 0), "c").await.status,
            200
        );
        let stale = ask(at, "POST", s, &producing("p", 0, 2), "z").await;
        assert_eq!((stale.status, stale.h("producer-epoch")), (403, Some("1")));
        assert_eq!(ask(at, "GET", s, "", "").await.body, "abc");
    }

    /// Why: two gateways serve one stream, each taking it over from the other. A gateway whose
    /// table is stale (the other stored the producer's batch) must not store the retry again:
    /// its append is refused, and it takes the stream over and decides again (model rule
    /// `redecide`, `MC_durable_no_redecide` without it).
    #[tokio::test]
    async fn a_retry_through_a_gateway_that_was_taken_over_is_a_duplicate() {
        let (node, _n) = node().await;
        let ((_a, a), (_b, b)) = (door(node, |_| {}).await, door(node, |_| {}).await);
        let s = "/v1/stream/two";
        assert_eq!(ask(a, "PUT", s, TEXT, "").await.status, 201);
        assert_eq!(
            ask(b, "POST", s, &producing("p", 0, 0), "x").await.status,
            200
        );
        let retry = ask(a, "POST", s, &producing("p", 0, 0), "x").await;
        assert_eq!(retry.status, 204, "{retry:?}");
        assert_eq!(
            ask(b, "POST", s, &producing("p", 0, 1), "y").await.status,
            200
        );
        assert_eq!(ask(a, "POST", s, TEXT, "z").await.status, 204);
        assert_eq!(ask(a, "GET", s, "", "").await.body, "xyz");
    }

    /// Why: JSON mode keeps message boundaries (PROTOCOL.md 9.1): an array is flattened one
    /// level, a read is one array, an empty array or what is not JSON is refused on append,
    /// and an empty array creates an empty stream.
    #[tokio::test]
    async fn json_mode_reads_back_an_array_of_the_messages() {
        let (node, _n) = node().await;
        let (_h, at, counted) = door_counted(node, |_| {}).await;
        let (s, json) = ("/v1/stream/j", "content-type: application/json\r\n");
        assert_eq!(ask(at, "PUT", s, json, "[]").await.status, 201);
        assert_eq!(ask(at, "GET", s, "", "").await.body, "[]");
        assert_eq!(ask(at, "POST", s, json, r#"{"a":1}"#).await.status, 204);
        assert_eq!(
            ask(at, "POST", s, json, r#"[{"b":2},[3]]"#).await.status,
            204
        );
        assert_eq!(ask(at, "POST", s, json, "[]").await.status, 400);
        assert_eq!(ask(at, "POST", s, json, "{").await.status, 400);
        let got = ask(at, "GET", s, "", "").await;
        assert_eq!(
            (got.body.as_str(), got.h("content-type")),
            (r#"[{"a":1},{"b":2},[3]]"#, Some("application/json"))
        );
        assert_eq!(
            ask(at, "GET", &format!("{s}?offset=now"), "", "")
                .await
                .body,
            "[]"
        );
        // (each message stored is the tenant's appended event, metered as the door's appends)
        let used = |what| counted.used("acme/", what);
        let (events, bytes) = (
            leader0_gateway::admit::Use::AppendedEvents,
            leader0_gateway::admit::Use::AppendedBytes,
        );
        assert_eq!((used(events), used(bytes)), (3, 17));
    }

    /// Why: closure is EOF (PROTOCOL.md 4.1): appends after it are refused saying so, a close
    /// again is idempotent, a read at the tail says closed, a long poll there answers at once,
    /// the producer's closing batch retried is a duplicate, and a stream may be created closed.
    #[tokio::test]
    async fn a_closed_stream_says_so_and_takes_no_more() {
        let (node, _n) = node().await;
        let (_h, at) = door(node, |h| {
            h.part_mut::<Durable>().long_poll = Duration::from_secs(30)
        })
        .await;
        let s = "/v1/stream/c";
        assert_eq!(ask(at, "PUT", s, TEXT, "a").await.status, 201);
        let close = format!("{}stream-closed: true\r\n", producing("p", 0, 0));
        let closed = ask(at, "POST", s, &close, "b").await;
        assert_eq!(
            (closed.status, closed.h("stream-closed")),
            (200, Some("true"))
        );
        let again = ask(at, "POST", s, &close, "b").await;
        assert_eq!(
            (again.status, again.h("stream-closed")),
            (204, Some("true"))
        );
        assert_eq!(
            ask(at, "POST", s, "stream-closed: true\r\n", "")
                .await
                .status,
            204
        );
        let refused = ask(at, "POST", s, TEXT, "c").await;
        assert_eq!(
            (refused.status, refused.h("stream-closed")),
            (409, Some("true"))
        );
        let tail = refused.h("stream-next-offset").unwrap().to_string();
        // (one that closes it only where it read the end: another closed it further on)
        for (end, status) in [(&offset(1), 409), (&tail, 204)] {
            let close = format!("stream-closed: true\r\nstream-expected-offset: {end}\r\n");
            let got = ask(at, "POST", s, &close, "").await;
            assert_eq!((got.status, got.h("stream-closed")), (status, Some("true")));
            assert_eq!(got.h("stream-next-offset"), Some(&tail[..]));
        }
        let got = ask(at, "GET", s, "", "").await;
        assert_eq!(
            (got.body.as_str(), got.h("stream-closed")),
            ("ab", Some("true"))
        );
        assert!(got.h("etag").unwrap().ends_with(":c\""));
        let started = leader0_gateway::clock::now();
        let poll = ask(
            at,
            "GET",
            &format!("{s}?offset={tail}&live=long-poll"),
            "",
            "",
        )
        .await;
        assert_eq!((poll.status, poll.h("stream-closed")), (204, Some("true")));
        assert!(leader0_gateway::clock::elapsed(started) < Duration::from_secs(5));
        assert_eq!(ask(at, "PUT", s, TEXT, "").await.status, 409);
        assert_eq!(
            ask(
                at,
                "PUT",
                s,
                "content-type: text/plain\r\nstream-closed: true\r\n",
                ""
            )
            .await
            .status,
            200
        );
        let made = ask(
            at,
            "PUT",
            "/v1/stream/c2",
            "content-type: text/plain\r\nstream-closed: true\r\n",
            "all",
        )
        .await;
        assert_eq!((made.status, made.h("stream-closed")), (201, Some("true")));
        assert_eq!(
            ask(at, "HEAD", "/v1/stream/c2", "", "")
                .await
                .h("stream-closed"),
            Some("true")
        );
        let sse = ask(at, "GET", "/v1/stream/c2?offset=-1&live=sse", "", "").await;
        assert!(
            sse.body.contains("data:all") && sse.body.contains("\"streamClosed\":true"),
            "{sse:?}"
        );
    }

    /// Why: a long poll waits for the next append and answers with it, or 204 with the tail
    /// and a cursor when none comes; a cursor sent back that is not behind comes back later.
    #[tokio::test]
    async fn a_long_poll_is_woken_by_an_append_or_answers_204() {
        let (node, _n) = node().await;
        let (_h, at) = door(node, |h| {
            h.part_mut::<Durable>().long_poll = Duration::from_millis(500)
        })
        .await;
        let s = "/v1/stream/lp";
        let made = ask(at, "PUT", s, TEXT, "").await;
        let tail = made.h("stream-next-offset").unwrap().to_string();
        let timed = ask(
            at,
            "GET",
            &format!("{s}?offset={tail}&live=long-poll"),
            "",
            "",
        )
        .await;
        assert_eq!(
            (timed.status, timed.h("stream-up-to-date")),
            (204, Some("true"))
        );
        let cursor: u64 = timed.h("stream-cursor").unwrap().parse().unwrap();
        let later = ask(
            at,
            "GET",
            &format!("{s}?offset={tail}&live=long-poll&cursor={cursor}"),
            "",
            "",
        )
        .await;
        assert!(later.h("stream-cursor").unwrap().parse::<u64>().unwrap() > cursor);
        let (_h2, at2) = door(node, |h| {
            h.part_mut::<Durable>().long_poll = Duration::from_secs(30)
        })
        .await;
        let poll = tokio::spawn({
            let path = format!("{s}?offset=now&live=long-poll");
            async move { ask(at2, "GET", &path, "", "").await }
        });
        tokio::time::sleep(Duration::from_millis(300)).await;
        let _ = ask(at2, "POST", s, TEXT, "woke").await;
        let got = poll.await.unwrap();
        assert_eq!((got.status, got.body.as_str()), (200, "woke"));
        assert!(got.h("stream-cursor").is_some());
    }

    /// Why: an SSE read sends what is there as a `data` event and a `control` event with the
    /// offset after it, then each append as it comes; binary streams' data is base64.
    #[tokio::test]
    async fn an_sse_read_sends_data_and_control_events_as_they_come() {
        let (node, _n) = node().await;
        let (_h, at) = door(node, |h| h.keep_alive = Duration::from_millis(200)).await;
        let s = "/v1/stream/sse";
        assert_eq!(ask(at, "PUT", s, TEXT, "one\ntwo").await.status, 201);
        let mut c = TcpStream::connect(at).await.unwrap();
        let head =
            format!("GET {s}?offset=-1&live=sse HTTP/1.1\r\nauthorization: Bearer acme\r\n\r\n");
        c.write_all(head.as_bytes()).await.unwrap();
        let mut seen = String::new();
        until(&mut c, &mut seen, "\"upToDate\":true").await;
        until(&mut c, &mut seen, ": keep-alive").await;
        let _ = ask(at, "POST", s, TEXT, "three").await;
        until(&mut c, &mut seen, "data:three").await;
        assert!(
            seen.contains(
                "event: data\ndata:one\ndata:two\n\nevent: control\ndata:{\"streamCursor\""
            ),
            "{seen}"
        );
        assert!(seen.contains("text/event-stream"));
        // (closed with nothing appended, by when the reader knows it is up to date)
        let close = format!("{TEXT}stream-closed: true\r\n");
        assert_eq!(ask(at, "POST", s, &close, "").await.status, 204);
        until(&mut c, &mut seen, "\"streamClosed\":true").await;
        let b = "/v1/stream/bin";
        assert_eq!(
            ask(
                at,
                "PUT",
                b,
                "content-type: application/octet-stream\r\nstream-closed: true\r\n",
                "\u{1}\u{2}"
            )
            .await
            .status,
            201
        );
        let bin = ask(at, "GET", &format!("{b}?offset=-1&live=sse"), "", "").await;
        assert_eq!(bin.h("stream-sse-data-encoding"), Some("base64"));
        assert!(bin.body.contains("data:AQI="), "{bin:?}");
    }

    /// Reads from `c` into `seen` until it holds `want`.
    async fn until(c: &mut TcpStream, seen: &mut String, want: &str) {
        while !seen.contains(want) {
            let mut b = [0; 4096];
            let read = tokio::time::timeout(Duration::from_secs(10), c.read(&mut b)).await;
            let n = read.unwrap().unwrap();
            assert!(n > 0, "ended: {seen}");
            seen.push_str(&String::from_utf8_lossy(&b[..n]));
        }
    }

    /// Why: a stream past its TTL (idle) or its expiry is gone (PROTOCOL.md 5.1): its next
    /// request finds no stream, and the name can be created again.
    #[tokio::test]
    async fn a_stream_past_its_ttl_or_expiry_is_deleted() {
        let (node, _n) = node().await;
        let (_h, at) = door(node, |_| {}).await;
        let (t, e) = ("/v1/stream/ttl", "/v1/stream/exp");
        let made = ask(
            at,
            "PUT",
            t,
            "content-type: text/plain\r\nstream-ttl: 1\r\n",
            "x",
        )
        .await;
        assert_eq!(made.status, 201);
        assert_eq!(ask(at, "HEAD", t, "", "").await.h("stream-ttl"), Some("1"));
        let soon = chrono::DateTime::from_timestamp_millis(leader0_client::now_ms() as i64 + 1000)
            .unwrap();
        let at_ms = format!("stream-expires-at: {}\r\n", soon.to_rfc3339());
        assert_eq!(ask(at, "PUT", e, &at_ms, "").await.status, 201);
        assert!(
            ask(at, "HEAD", e, "", "")
                .await
                .h("stream-expires-at")
                .is_some()
        );
        tokio::time::sleep(Duration::from_millis(1300)).await;
        assert_eq!(ask(at, "GET", t, "", "").await.status, 404);
        assert_eq!(ask(at, "HEAD", e, "", "").await.status, 404);
        assert_eq!(ask(at, "PUT", t, TEXT, "y").await.status, 201);
        assert_eq!(ask(at, "GET", t, "", "").await.body, "y");
    }

    /// Why: a catch-up read is cacheable by its ETag (PROTOCOL.md 10.1): the same read with
    /// it is 304, and the tag changes when the stream grows or closes.
    #[tokio::test]
    async fn a_read_with_its_etag_is_not_modified_until_the_stream_changes() {
        let (node, _n) = node().await;
        let (_h, at) = door(node, |_| {}).await;
        let s = "/v1/stream/etag";
        assert_eq!(ask(at, "PUT", s, TEXT, "a").await.status, 201);
        let tag = ask(at, "GET", s, "", "")
            .await
            .h("etag")
            .unwrap()
            .to_string();
        let same = ask(at, "GET", s, &format!("if-none-match: {tag}\r\n"), "").await;
        assert_eq!((same.status, same.body.as_str()), (304, ""));
        assert_eq!(ask(at, "POST", s, TEXT, "b").await.status, 204);
        let grown = ask(at, "GET", s, &format!("if-none-match: {tag}\r\n"), "").await;
        assert_eq!((grown.status, grown.body.as_str()), (200, "ab"));
        assert_ne!(grown.h("etag"), Some(&*tag));
        // (closed with nothing appended, the tag changes too, so a 304 never hides the close)
        let open = grown.h("etag").unwrap().to_string();
        assert!(!open.ends_with(":c\""), "{open}");
        assert_eq!(
            ask(at, "POST", s, "stream-closed: true\r\n", "")
                .await
                .status,
            204
        );
        let closed = ask(at, "GET", s, &format!("if-none-match: {open}\r\n"), "").await;
        assert_eq!(
            (closed.status, closed.h("stream-closed")),
            (200, Some("true"))
        );
        assert!(closed.h("etag").unwrap().ends_with(":c\""));
    }

    /// Why: `Stream-Seq` orders a writer's appends across its restarts (PROTOCOL.md 5.2): one
    /// not past the last is refused, and the last is the log's, so a gateway started since
    /// refuses it too.
    #[tokio::test]
    async fn a_stream_seq_that_does_not_grow_is_refused() {
        let (node, _n) = node().await;
        let (h, at) = door(node, |_| {}).await;
        let s = "/v1/stream/seq";
        let seq = |v: &str| format!("{TEXT}stream-seq: {v}\r\n");
        assert_eq!(ask(at, "PUT", s, TEXT, "").await.status, 201);
        assert_eq!(ask(at, "POST", s, &seq("b"), "1").await.status, 204);
        assert_eq!(ask(at, "POST", s, &seq("a"), "x").await.status, 409);
        assert_eq!(ask(at, "POST", s, &seq("b"), "x").await.status, 409);
        assert_eq!(ask(at, "POST", s, TEXT, "2").await.status, 204);
        assert_eq!(ask(at, "POST", s, &seq("c"), "3").await.status, 204);
        drop(h);
        let (_h, at) = door(node, |_| {}).await;
        assert_eq!(ask(at, "POST", s, &seq("c"), "x").await.status, 409);
        assert_eq!(ask(at, "POST", s, &seq("d"), "4").await.status, 204);
        assert_eq!(ask(at, "GET", s, "", "").await.body, "1234");
    }

    /// Why: a `PUT` claims its stream, a record on every node of it, with a body or none: it
    /// counts against its tenant's rate as every other claim of a stream does, a fork's too, so
    /// no key keeps the nodes busy with empty ones. It counts for that and its body alone: one
    /// that says no length and has none (`curl -X PUT`) is not charged the most a body may be.
    /// Both at once: charged for its claim and then for its body, a slow tenant's `PUT` of a
    /// body waited for its own claim, longer than any request waits, however often it was sent.
    #[tokio::test]
    async fn a_put_counts_against_the_tenant_s_rate_as_a_claim() {
        let (node, _n) = node_of(8 << 20).await;
        let (_h, at) = door(node, |_| {}).await;
        let put = async |name: &str, more: &str| {
            let path = format!("/v1/stream/{name}");
            ask_as(at, "slow", "PUT", &path, more, "text").await.status
        };
        // (one that is refused for what it says costs nothing; the first that claims goes on
        // the burst, whatever its node answers)
        assert_eq!(put("a", "stream-ttl: soon\r\n").await, 400);
        assert_ne!(put("a", TEXT).await, 429);
        assert_eq!(put("b", TEXT).await, 429);
        made(at, "slow-unrated", "/v1/stream/src", TEXT, "").await;
        let from = "stream-forked-from: /v1/stream/src\r\n";
        assert_eq!(put("c", from).await, 429);
        // (a request that brings no byte and claims nothing costs nothing, the rate spent)
        let empty = ask_as(at, "slow", "POST", "/v1/stream/src", TEXT, "").await;
        assert_eq!(empty.status, 400, "{}", empty.body);
        // (one too large is charged its claim and what is read of it, no more: the next is not
        // held up by it)
        let over = "x".repeat(leader0_gateway::http::most_owned("fast/big") + 1);
        for _ in 0..2 {
            let got = ask_as(at, "fast", "PUT", "/v1/stream/big", TEXT, &over).await;
            assert_eq!(got.status, 413, "{}", got.body);
        }

        for name in ["a", "b", "c"] {
            let mut s = TcpStream::connect(at).await.unwrap();
            let head = format!(
                "PUT /v1/stream/{name} HTTP/1.1\r\nhost: x\r\nauthorization: Bearer claims\r\nconnection: close\r\n{TEXT}\r\n"
            );
            s.write_all(head.as_bytes()).await.unwrap();
            let mut got = vec![];
            let _ = s.read_to_end(&mut got).await;
            let got = parse(&String::from_utf8_lossy(&got));
            assert_ne!(got.status, 429, "{name}: {}", got.body);
        }
    }

    /// Why: what a request costs is the tenant's, as at the door's other routes: its rate
    /// (429), the most an owner's batch holds (413), and a body that does not come (408).
    #[tokio::test]
    async fn a_request_is_held_to_the_tenant_s_rate_and_the_door_s_limits() {
        let (node, _n) = node_of(8 << 20).await;
        let (_h, at) = door(node, |h| h.body_timeout = Duration::from_millis(300)).await;
        let big = "x".repeat(1000);
        // (the first goes on the burst; the next waits past the longest wait. A request whose
        // node did not answer in time is asked again, but for the one on the burst: asked
        // again it is charged again. Its bytes were charged as it was sent, stored or not)
        // (made by a key with no rate: a `PUT` costs a claim)
        made(at, "slow-unrated", "/v1/stream/r", TEXT, "").await;
        let first = ask_as(at, "slow", "POST", "/v1/stream/r", TEXT, &big).await;
        let unknown = unanswered(&first);
        assert!(first.status == 204 || unknown, "{first:?}");
        assert_eq!(
            ask_as(at, "slow", "POST", "/v1/stream/r", TEXT, &big)
                .await
                .status,
            429
        );
        let (read, _) = ask_as_until_answered(at, "slow", "GET", "/v1/stream/r", "", "").await;
        assert!(
            read.body == big || (unknown && read.body.is_empty()),
            "{read:?}"
        );
        // (and a body over the most is rated as the tenant's before it is read and refused)
        let over = "x".repeat(leader0_gateway::http::most_owned("slow/r") + 1);
        assert_eq!(
            ask_as(at, "slow", "POST", "/v1/stream/r", TEXT, &over)
                .await
                .status,
            429
        );
        let s = "/v1/stream/limits";
        let huge = "x".repeat(leader0_gateway::http::most_owned("acme/limits") + 1);
        assert_eq!(ask(at, "PUT", s, TEXT, &huge).await.status, 413);
        made(at, "acme", s, TEXT, "").await;
        assert_eq!(ask(at, "POST", s, TEXT, &huge).await.status, 413);
        // (a body far over it, as a client sends it whole before it reads: its 413 is read)
        let ten = "x".repeat(10 << 20);
        for _ in 0..3 {
            assert_eq!(ask(at, "POST", s, TEXT, &ten).await.status, 413);
        }
        // (a body of exactly the most is taken; and a read stops at about 1 MiB, saying it is
        // not up to date: a message of exactly that, then one more, is two reads)
        assert_eq!(ask(at, "POST", s, TEXT, &huge[1..]).await.status, 413);
        // (a batch is its body and a control event of about 80 bytes, more with a producer)
        // (asked again if the node did not answer in time: stored twice then, on a stream
        // nothing here reads)
        let (at_most, _) = ask_until_answered(at, "POST", s, TEXT, &huge[200..]).await;
        assert_eq!(at_most.status, 204, "{}", at_most.body);
        let p = format!(
            "{TEXT}producer-id: a-long-producer-id\r\nproducer-epoch: 0\r\nproducer-seq: 0\r\n"
        );
        assert_eq!(ask(at, "POST", s, &p, &huge[100..]).await.status, 413);
        // (asked again after an outcome not known, the producer's batch is a duplicate if the
        // first was stored: 204, as `a_retry_through_a_gateway_that_was_taken_over_is_a_duplicate`)
        let (taken, again) = ask_until_answered(at, "POST", s, &p, &huge[400..]).await;
        let stored = taken.status == 200 || (again && taken.status == 204);
        assert!(stored, "{} {}", taken.status, taken.body);
        let page = "/v1/stream/page";
        let mib = "m".repeat(READ_BYTES as usize);
        made(at, "acme", page, TEXT, &mib).await;
        // (a producer's: asked again after an outcome not known it is a duplicate, not a second
        // "next" in the read below)
        let one = format!("{TEXT}producer-id: pg\r\nproducer-epoch: 0\r\nproducer-seq: 0\r\n");
        let (next, again) = ask_until_answered(at, "POST", page, &one, "next").await;
        assert!(
            next.status == 200 || (again && next.status == 204),
            "{next:?}"
        );
        let (first, _) = ask_until_answered(at, "GET", page, "", "").await;
        assert_eq!(
            (first.body.len(), first.h("stream-up-to-date")),
            (mib.len(), None)
        );
        let rest = format!("{page}?offset={}", first.h("stream-next-offset").unwrap());
        let (second, _) = ask_until_answered(at, "GET", &rest, "", "").await;
        assert_eq!(
            (second.body.as_str(), second.h("stream-up-to-date")),
            ("next", Some("true"))
        );
        // (and one of no stated length, chunked, as its bytes pass the most)
        let mut c = TcpStream::connect(at).await.unwrap();
        let head = format!(
            "POST {s} HTTP/1.1\r\nauthorization: Bearer acme\r\n{TEXT}transfer-encoding: chunked\r\n\r\n{:x}\r\n{huge}\r\n0\r\n\r\n",
            huge.len()
        );
        let _ = c.write_all(head.as_bytes()).await;
        let mut got = vec![];
        let _ = c.read_to_end(&mut got).await;
        assert_eq!(parse(&String::from_utf8_lossy(&got)).status, 413);
        let mut c = TcpStream::connect(at).await.unwrap();
        let head = format!(
            "POST {s} HTTP/1.1\r\nauthorization: Bearer acme\r\n{TEXT}content-length: 10\r\n\r\n"
        );
        c.write_all(head.as_bytes()).await.unwrap();
        let mut got = vec![0; 1024];
        let n = c.read(&mut got).await.unwrap();
        assert_eq!(parse(&String::from_utf8_lossy(&got[..n])).status, 408);
        assert_eq!(
            ask(
                at,
                "PUT",
                "/v1/stream/j",
                "content-type: application/json\r\n",
                "{"
            )
            .await
            .status,
            400
        );
        let long = format!("/v1/stream/{}", "n".repeat(leader0_wire::proto::MAX_NAME));
        assert_eq!(
            ask_until_answered(at, "GET", &long, "", "").await.0.status,
            404
        );
    }

    /// Why: a node that does not answer is a fault, not a stream gone: every request is 503
    /// (the client tries again), and nothing the gateway held is served past it.
    #[tokio::test]
    async fn a_node_down_is_answered_503() {
        let (node, mut n) = node().await;
        let (_h, at) = door(node, |_| {}).await;
        let s = "/v1/stream/down";
        assert_eq!(ask(at, "PUT", s, TEXT, "a").await.status, 201);
        n.stop().await;
        assert_eq!(ask(at, "POST", s, TEXT, "b").await.status, 503);
        for method in ["HEAD", "GET", "DELETE", "PUT"] {
            assert_eq!(ask(at, method, s, TEXT, "").await.status, 503, "{method}");
        }
    }

    /// Why: the node that runs a stream's owner restarted: a read it answers `reclaim` is of an
    /// owner no node holds, and answered 503 at every read until a write claimed the stream
    /// again. The door claims it again for the read, whoever asks, and for a fork's source.
    #[tokio::test]
    async fn a_read_after_the_owner_s_node_restarted_is_served() {
        let (node, mut n) = node().await;
        let (_h, at) = door(node, |_| {}).await;
        let s = "/v1/stream/again";
        assert_eq!(ask(at, "PUT", s, TEXT, "a").await.status, 201);
        assert_eq!(ask(at, "POST", s, TEXT, "b").await.status, 204);
        n.restart().await;
        let got = ask_as(at, "reader", "GET", s, "", "").await;
        assert_eq!((got.status, &got.body[..]), (200, "ab"));
        n.restart().await;
        let cut = format!(
            "{TEXT}stream-forked-from: {s}\r\nstream-fork-offset: {}\r\nstream-fork-sub-offset: 1\r\n",
            offset(1)
        );
        let forked = ask(at, "PUT", "/v1/stream/cut", &cut, "").await;
        assert_eq!(forked.status, 201, "{}", forked.body);
        assert_eq!(ask(at, "GET", "/v1/stream/cut", "", "").await.body, "a");
    }

    /// Why: a stream another door took over, whose node then restarted, or one another door
    /// deleted: the owner this door holds is refused `fenced` or `deleted`, and every read
    /// answered 503 until a write here claimed the stream. It is looked at again instead.
    #[tokio::test]
    async fn a_read_after_another_door_s_takeover_or_delete_is_served() {
        let (node, mut n) = node().await;
        let ((_a, a), (_b, b)) = (door(node, |_| {}).await, door(node, |_| {}).await);
        let s = "/v1/stream/taken";
        assert_eq!(ask(a, "PUT", s, TEXT, "a").await.status, 201);
        assert_eq!(ask(b, "POST", s, TEXT, "b").await.status, 204);
        n.restart().await;
        let got = ask_as(a, "reader", "GET", s, "", "").await;
        assert_eq!((got.status, &got.body[..]), (200, "ab"));
        assert_eq!(ask(b, "DELETE", s, "", "").await.status, 204);
        let got = ask_as(a, "reader", "GET", s, "", "").await;
        assert_eq!(got.status, 404, "{}", got.body);
        // (no other failure is a reason to take a stream over for a read)
        assert!(!reclaims(&anyhow::anyhow!("the stream's log read short")));
    }

    /// `events` in `stream`'s owned log at node `n`, which no owner told it are acknowledged.
    async fn untold(n: &Node, stream: &str, events: &[Vec<u8>]) {
        let events: Vec<(u64, &[u8])> = events.iter().map(|e| (0, &e[..])).collect();
        let mut owner = n.client().own(stream).await.unwrap();
        owner.append(&events).await.unwrap();
    }

    /// Why: a door that died between its append's answer and telling the node it is
    /// acknowledged left a stream no reader is given: after a wait it is claimed, which is all
    /// that reads it. It was read as no stream for good.
    #[tokio::test]
    async fn a_stream_whose_door_died_before_it_told_the_node_is_read() {
        let (node, n) = node().await;
        let (_h, at) = door(node, |_| {}).await;
        let config = Config {
            content_type: "text/plain".into(),
            ttl_s: None,
            expires_ms: None,
            id: 1,
            created_ms: 0,
            fork: None,
        };
        let events = [
            Item::Control(Control::Config(config)).encode(),
            Item::Data(Bytes::from_static(b"said")).encode(),
        ];
        untold(&n, "acme/untold", &events).await;
        let got = ask_as(at, "reader", "GET", "/v1/stream/untold", "", "").await;
        assert_eq!((got.status, &got.body[..]), (200, "said"));
        // (an agent's so left is claimed too, all that can tell whose it is: no stream to make)
        assert_eq!(
            ask(at, "PUT", "/v1/stream/mine", TEXT, "x").await.status,
            201
        );
        let of = format!("{TEXT}stream-forked-from: /v1/stream/mine\r\n");
        for (name, head) in [("agent", TEXT), ("agent2", &of)] {
            untold(&n, &format!("acme/{name}"), &[b"step 1".to_vec()]).await;
            let got = ask(at, "PUT", &format!("/v1/stream/{name}"), head, "").await;
            assert_eq!(got.status, 409, "{}", got.body);
        }
    }

    /// Why: a source past its TTL is no stream to fork, though this door still holds it; and a
    /// HEAD of a stream that needs the node, which is gone, is the node's fault.
    #[tokio::test]
    async fn an_expired_source_is_no_stream_and_a_head_with_no_node_is_unavailable() {
        let (node, mut n) = node().await;
        let (_h, at) = door(node, |_| {}).await;
        let ttl = "content-type: text/plain\r\nstream-ttl: 1\r\n";
        for s in [
            "/v1/stream/src",
            "/v1/stream/headed",
            "/v1/stream/post",
            "/v1/stream/del",
        ] {
            assert_eq!(ask(at, "PUT", s, ttl, "a").await.status, 201);
        }
        tokio::time::sleep(Duration::from_millis(1200)).await;
        let from = format!("{TEXT}stream-forked-from: /v1/stream/src\r\n");
        assert_eq!(ask(at, "PUT", "/v1/stream/to", &from, "").await.status, 404);
        assert_eq!(
            ask(at, "POST", "/v1/stream/post", TEXT, "b").await.status,
            404
        );
        assert_eq!(
            ask(at, "DELETE", "/v1/stream/del", "", "").await.status,
            404
        );
        n.stop().await;
        let head = ask(at, "HEAD", "/v1/stream/headed", "", "").await;
        assert_eq!(head.status, 503);
    }

    /// Why: the node that runs a stream's owner restarted (it forgets its owners): an append
    /// it answers `reclaim` stored nothing, so the door claims the stream again, from its log,
    /// and stores the append once (as after another gateway's takeover, model rule `redecide`).
    #[tokio::test]
    async fn an_append_after_the_owner_s_node_restarted_is_stored_once() {
        let (node, mut n) = node().await;
        let (_h, at) = door(node, |_| {}).await;
        let s = "/v1/stream/restarted";
        assert_eq!(ask(at, "PUT", s, TEXT, "a").await.status, 201);
        assert_eq!(ask(at, "POST", s, TEXT, "b").await.status, 204);
        n.restart().await;
        assert_eq!(ask(at, "POST", s, TEXT, "c").await.status, 204);
        assert_eq!(ask(at, "GET", s, "", "").await.body, "abc");
    }

    /// A relay to `node` that drops the first reply from the node after `drop` is set (and
    /// closes that connection): the request is done at the node, and its outcome lost.
    async fn lossy(node: SocketAddr, drop: Arc<std::sync::atomic::AtomicBool>) -> SocketAddr {
        let relay = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let via = relay.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((from, _)) = relay.accept().await {
                let to = TcpStream::connect(node).await.unwrap();
                let ((mut fr, mut fw), (mut tr, mut tw)) = (from.into_split(), to.into_split());
                tokio::spawn(async move { tokio::io::copy(&mut fr, &mut tw).await });
                let drop = drop.clone();
                tokio::spawn(async move {
                    let mut b = vec![0; 1 << 16];
                    while let Ok(n @ 1..) = tr.read(&mut b).await {
                        if drop.swap(false, std::sync::atomic::Ordering::SeqCst) {
                            return;
                        }
                        if fw.write_all(&b[..n]).await.is_err() {
                            return;
                        }
                    }
                });
            }
        });
        via
    }

    /// Why: an append whose outcome is not known may be stored, so it is never sent again
    /// (only one refused by another gateway's takeover is: model rule `redecide`). Sent
    /// again by a new owner it would be a second event: the client is told 503, and the
    /// stream holds the event once.
    #[tokio::test]
    async fn an_append_whose_outcome_is_lost_is_not_sent_again() {
        // (a checkpoint goes with the second: it is no more sent again without it)
        for every in [CHECKPOINT_EVERY, 1] {
            let (node, _n) = node().await;
            let drop = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let via = lossy(node, drop.clone()).await;
            let (h, at) = door(via, |h| h.part_mut::<Durable>().checkpoint_every = every).await;
            let s = "/v1/stream/lost";
            let first = "a".repeat(4000);
            assert_eq!(ask(at, "PUT", s, TEXT, &first).await.status, 201);
            tokio::time::sleep(Duration::from_millis(300)).await;
            drop.store(true, std::sync::atomic::Ordering::SeqCst);
            assert_eq!(ask(at, "POST", s, TEXT, "b").await.status, 503);
            assert_eq!(ask(at, "GET", s, "", "").await.body, first + "b");
            // (looked for in the log: the claim the read made may have come before the node was
            // told of it, and then no later claim is handed it)
            let owner = h.client.own("acme/lost").await.unwrap();
            let log = owner.read(0, 1 << 20).await.unwrap();
            let made = log.iter().any(|e| Snapshot::decode(&e.1).is_some());
            assert_eq!(made, every == 1);
        }
    }

    /// Why: a close with no body closes an open stream; a read past the tail is refused; a
    /// long poll on a stream deleted while it waits is told so; an SSE response ends after
    /// `sse_for`; and the door lets go of streams no request holds past `open_streams`,
    /// each served again from its log.
    #[tokio::test]
    async fn a_stream_closes_with_no_body_and_live_reads_end() {
        let (node, _n) = node().await;
        let (_h, at) = door(node, |h| {
            (h.keep_alive, h.open_streams) = (Duration::from_millis(100), 1);
            h.part_mut::<Durable>().sse_for = Duration::from_millis(400);
        })
        .await;
        let s = "/v1/stream/end";
        let made = ask(at, "PUT", s, TEXT, "a").await;
        let tail: u64 = made.h("stream-next-offset").unwrap().parse().unwrap();
        assert_eq!(
            ask(
                at,
                "GET",
                &format!("{s}?offset={}", offset(tail + 1)),
                "",
                ""
            )
            .await
            .status,
            400
        );
        let sse = ask(at, "GET", &format!("{s}?offset=now&live=sse"), "", "").await;
        assert!(
            sse.body.contains("\"upToDate\":true") && !sse.body.contains("streamClosed"),
            "{sse:?}"
        );
        let closed = ask(at, "POST", s, "stream-closed: true\r\n", "").await;
        assert_eq!(
            (closed.status, closed.h("stream-closed")),
            (204, Some("true"))
        );
        // (closed by no producer: a plain append, a producer's batch and a close with a body
        // are all refused)
        assert_eq!(ask(at, "POST", s, TEXT, "b").await.status, 409);
        assert_eq!(
            ask(at, "POST", s, &producing("q", 0, 0), "b").await.status,
            409
        );
        let closing = format!("{TEXT}stream-closed: true\r\n");
        assert_eq!(ask(at, "POST", s, &closing, "b").await.status, 409);
        assert_eq!(ask(at, "GET", "/v1/stream/other", "", "").await.status, 404);
        assert_eq!(ask(at, "GET", s, "", "").await.body, "a");
        let w = "/v1/stream/waited";
        let made = ask(at, "PUT", w, TEXT, "").await;
        let path = format!(
            "{w}?offset={}&live=long-poll",
            made.h("stream-next-offset").unwrap()
        );
        let poll = tokio::spawn(async move { ask(at, "GET", &path, "", "").await });
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(ask(at, "DELETE", w, "", "").await.status, 204);
        assert_eq!(poll.await.unwrap().status, 404);
    }

    /// The owner epoch node 0 is fenced at for `stream` (`Control::Owned`).
    async fn fence(h: &Http, stream: &str) -> u64 {
        let c = leader0_wire::proto::Control::Owned {
            stream: stream.into(),
        };
        match h.client.mesh().control(0, &c).await.unwrap() {
            leader0_wire::proto::ControlResp::Copy { fence, .. } => fence,
            r => panic!("{r:?}"),
        }
    }

    /// Why: a reader must not take a stream over from its writer: each takeover is a promise
    /// written on every node and a read of the whole log, and fences the writing gateway
    /// (a read-only client looping on an offset past the tail made a
    /// writer's appends fail). An answer that would be stale is checked with a read of the
    /// nodes' fences first, and a read-only token never takes the stream over for it.
    #[tokio::test]
    async fn a_reader_s_answers_do_not_take_the_stream_over_from_its_writer() {
        let (node, _n) = node().await;
        let ((a_http, a), (_b, b)) = (door(node, |_| {}).await, door(node, |_| {}).await);
        let s = "/v1/stream/watched";
        assert_eq!(ask(a, "PUT", s, TEXT, "a").await.status, 201);
        // (a gateway's first read of a stream takes it over: its reads are an owner's)
        assert_eq!(ask_as(b, "reader", "GET", s, "", "").await.body, "a");
        let tail = ask(a, "POST", s, TEXT, "b").await;
        let writer = fence(&a_http, "acme/watched").await;
        let tail: u64 = tail.h("stream-next-offset").unwrap().parse().unwrap();
        let past = format!("{s}?offset={}", offset(tail + 3));
        for _ in 0..5 {
            assert_eq!(ask_as(b, "reader", "GET", &past, "", "").await.status, 400);
            assert_eq!(ask(a, "POST", s, TEXT, "c").await.status, 204);
        }
        assert_eq!(fence(&a_http, "acme/watched").await, writer);
        let missing = "/v1/stream/missing";
        assert_eq!(
            ask_as(b, "reader", "GET", missing, "", "").await.status,
            404
        );
        let once = fence(&a_http, "acme/missing").await;
        for _ in 0..5 {
            assert_eq!(
                ask_as(b, "reader", "HEAD", missing, "", "").await.status,
                404
            );
        }
        assert_eq!(fence(&a_http, "acme/missing").await, once);
        // (created through the writer's gateway since: nothing of a missing name is held, so the
        // reader finds it, as a gateway's first read of it, and the writer writes on)
        assert_eq!(ask(a, "PUT", missing, TEXT, "x").await.status, 201);
        assert_eq!(ask_as(b, "reader", "GET", missing, "", "").await.body, "x");
        assert_eq!(ask(a, "POST", missing, TEXT, "y").await.status, 204);
    }

    /// A relay to `node` that answers a question of what an owner holds (`Control::Owned`) with
    /// `says`, or with an error where there is none, and passes all else on.
    async fn no_copy_of_owners(
        node: SocketAddr,
        says: Option<leader0_wire::proto::ControlResp>,
    ) -> SocketAddr {
        use leader0_wire::proto::{Control, Frame, Kind};
        let bytes = |f: &Frame| {
            let mut b = Default::default();
            f.encode_into(&mut b);
            b
        };
        let relay = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let via = relay.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((from, _)) = relay.accept().await {
                let to = TcpStream::connect(node).await.unwrap();
                let ((mut fr, fw), (mut tr, mut tw)) = (from.into_split(), to.into_split());
                let fw = Arc::new(tokio::sync::Mutex::new(fw));
                let (answers, says) = (fw.clone(), says.clone());
                tokio::spawn(async move {
                    let mut buf = Default::default();
                    while let Ok(Some(f)) = leader0_wire::rpc::read_frame(&mut tr, &mut buf).await {
                        let _ = fw.lock().await.write_all(&bytes(&f)).await;
                    }
                });
                tokio::spawn(async move {
                    let mut buf = Default::default();
                    while let Ok(Some(f)) = leader0_wire::rpc::read_frame(&mut fr, &mut buf).await {
                        let owned = f.kind == Kind::Control
                            && matches!(serde_json::from_slice(&f.body), Ok(Control::Owned { .. }));
                        if owned {
                            let no = match &says {
                                Some(r) => Frame::new(
                                    Kind::ControlResp,
                                    f.req_id,
                                    r.encode().unwrap().into(),
                                ),
                                None => Frame::new(Kind::Error, f.req_id, "no answer".into()),
                            };
                            let _ = answers.lock().await.write_all(&bytes(&no)).await;
                            continue;
                        }
                        let _ = tw.write_all(&bytes(&f)).await;
                    }
                });
            }
        });
        via
    }

    /// Why: a door that cannot learn what the owner's copy holds (each node asked fails) does not
    /// guess: the request is answered as a node's failure, not as "not this door's", and nothing is
    /// claimed, so the agent that claimed the stream is not fenced and its next append is taken.
    #[tokio::test]
    async fn a_door_that_cannot_ask_what_an_owner_holds_claims_nothing() {
        let (node, _n) = node().await;
        let (http, at) = door(no_copy_of_owners(node, None).await, |_| {}).await;
        let mut agent = http.client.own("acme/claimed").await.unwrap();
        let got = ask(at, "GET", "/v1/stream/claimed", "", "").await;
        assert!(got.status >= 500, "{} {}", got.status, got.body);
        let got = ask(at, "PUT", "/v1/stream/claimed", TEXT, "x").await;
        assert!(got.status >= 500, "{} {}", got.status, got.body);
        agent.append(&[(0, &b"step 1"[..])]).await.unwrap();
    }

    /// Why: a cell serves with one node of three down, so a door's look at a stream claimed and
    /// not written yet must too, whichever node is down.
    #[tokio::test]
    async fn a_node_that_is_down_is_not_asked_alone_what_an_owner_holds() {
        let (node, _n) = node().await;
        let gone = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let down = gone.local_addr().unwrap();
        drop(gone);
        let nodes = [format!("tcp://{down}"), format!("tcp://{node}")];
        let c = Client::connect(&nodes, "tok").unwrap();
        let mut agent = c.own("acme/claimed").await.unwrap();
        assert_eq!(held(&c, "acme/claimed").await.unwrap(), 0);
        agent.append(&[(0, &b"step 1"[..])]).await.unwrap();
        assert_eq!(held(&c, "acme/claimed").await.unwrap(), 1);
    }

    /// Why: the door takes a stream for its own only on what the owner's copy says it holds. A node
    /// that answers the question with no copy (a node of another edition, a deleted stream) leaves
    /// the stream of an agent that claimed it, and wrote nothing yet, alone: the door claims nothing,
    /// so the agent is not fenced and its next append is taken.
    #[tokio::test]
    async fn a_node_that_says_no_copy_leaves_a_claimed_stream_to_its_owner() {
        let (node, _n) = node().await;
        let (http, at) = door(
            no_copy_of_owners(
                node,
                Some(leader0_wire::proto::ControlResp::Deleted { epoch: 0 }),
            )
            .await,
            |_| {},
        )
        .await;
        let mut agent = http.client.own("acme/claimed").await.unwrap();
        let got = ask(at, "GET", "/v1/stream/claimed", "", "").await;
        assert_eq!(got.status, 404, "{}", got.body);
        agent.append(&[(0, &b"step 1"[..])]).await.unwrap();
    }

    /// Why: this door's layout names every stream under the tenant's prefix, an agent's owned
    /// ones too. A read of one that is not this door's must not claim it, which fenced the
    /// agent: its next append was refused, by a reader's GET. Nor does a read of a name with no
    /// stream leave a claim behind, or a fork from either.
    #[tokio::test]
    async fn a_read_of_a_stream_that_is_not_this_door_s_does_not_fence_its_owner() {
        let (node, _n) = node().await;
        let (http, at) = door(node, |_| {}).await;
        let mut mine = 201;
        // (an agent's stream, one forked at its start, which holds the fork event first, and
        // one claimed and not written yet)
        // (one forked at its start and not written since: the fork event is all it holds)
        let fork = || leader0_client_agents::fork_event("acme/agent", 0);
        let (from, to, note) = (1, "b".into(), String::new());
        let handoff = ControlEvent::Handoff { from, to, note }.encode();
        let state = serde_json::json!({"step": 1});
        for (name, events) in [
            ("agent", vec![b"step 1".to_vec(), b"step 2".to_vec()]),
            ("forked", vec![fork(), b"step 2".to_vec()]),
            ("begun", vec![fork()]),
            ("handed", vec![handoff]),
            ("saved", vec![ControlEvent::Checkpoint { state }.encode()]),
            ("claimed", vec![]),
        ] {
            let stream = format!("acme/{name}");
            let mut agent = http.client.own(&stream).await.unwrap();
            for e in &events {
                agent.append(&[(0, &e[..])]).await.unwrap();
            }
            let held = fence(&http, &stream).await;
            let path = format!("/v1/stream/{name}");
            // (a write refused is no claim either: what it looked at is another's still)
            for method in ["GET", "HEAD", "POST", "DELETE"] {
                let got = ask(at, method, &path, TEXT, "x").await;
                assert_eq!(got.status, 404, "{method} {name}: {}", got.body);
            }
            if events.len() == 2 {
                let of = "stream-forked-from: /v1/stream/mine\r\n";
                assert_eq!(
                    ask(at, "PUT", "/v1/stream/mine", TEXT, "x").await.status,
                    mine
                );
                for more in ["", of] {
                    let got = ask(at, "PUT", &path, &format!("{TEXT}{more}"), "").await;
                    assert_eq!(got.status, 409, "PUT {name}: {}", got.body);
                }
                mine = 200;
            }
            let from = format!("{TEXT}stream-forked-from: {path}\r\n");
            let got = ask(at, "PUT", &format!("/v1/stream/of-{name}"), &from, "").await;
            assert_eq!(got.status, 404, "{name}: {}", got.body);
            assert_eq!(fence(&http, &stream).await, held, "{name}");
            agent.append(&[(0, b"step 3")]).await.unwrap();
        }
        let none = fence(&http, "acme/none").await;
        for method in ["GET", "HEAD"] {
            let got = ask_as(at, "reader", method, "/v1/stream/none", "", "").await;
            assert_eq!(got.status, 404, "{}", got.body);
        }
        assert_eq!(fence(&http, "acme/none").await, none);
    }

    /// Why: a stream's TTL slides with its reads too (PROTOCOL.md 5.1): read through a
    /// gateway more often than its TTL, it is kept though nothing is written.
    #[tokio::test]
    async fn a_stream_read_more_often_than_its_ttl_is_kept() {
        let (node, _n) = node().await;
        let (_h, at) = door(node, |_| {}).await;
        let s = "/v1/stream/read";
        let ttl = "content-type: text/plain\r\nstream-ttl: 1\r\n";
        assert_eq!(ask(at, "PUT", s, ttl, "a").await.status, 201);
        for _ in 0..6 {
            tokio::time::sleep(Duration::from_millis(300)).await;
            assert_eq!(ask(at, "GET", s, "", "").await.body, "a");
        }
    }

    /// Why: a stream's TTL counts from its last write, whichever gateway wrote it. A gateway
    /// that was taken over goes by its own cache, and deleted a stream another kept writing,
    /// with its acknowledged events (model rule `recheck_expiry`).
    /// (A TTL of 2 s, written every 300 ms for 3 s. A write is stamped as its request comes,
    /// so with 1 s a request that took 700 ms left the stream unwritten past its TTL on a
    /// crowded runner, and it was rightly deleted.)
    #[tokio::test]
    async fn a_stream_written_through_another_gateway_is_not_expired() {
        let (node, _n) = node().await;
        let ((_a, a), (_b, b)) = (door(node, |_| {}).await, door(node, |_| {}).await);
        let s = "/v1/stream/kept";
        let ttl = "content-type: text/plain\r\nstream-ttl: 2\r\n";
        assert_eq!(ask(a, "PUT", s, ttl, "a").await.status, 201);
        for _ in 0..10 {
            tokio::time::sleep(Duration::from_millis(300)).await;
            assert_eq!(ask(b, "POST", s, TEXT, "b").await.status, 204);
        }
        let head = ask(a, "HEAD", s, "", "").await;
        assert_eq!(head.status, 200, "{head:?}");
        assert_eq!(ask(a, "GET", s, "", "").await.body, "abbbbbbbbbb");
    }

    /// Why: a stream's TTL is judged as of when the request came. A request whose cached state
    /// is behind reloads the stream and asks again (`ready_unless`), and the second look read
    /// the clock anew: on a loaded machine that look came 1.4 s later and deleted a stream
    /// written 4 ms before the request came, within its TTL then. Here the
    /// wait between the looks is the request's own (`stale`), past the TTL.
    #[tokio::test]
    async fn a_request_judges_a_stream_s_ttl_as_of_when_it_came() {
        let (node, _n) = node().await;
        let (http, a) = door(node, |_| {}).await;
        let ttl = "content-type: text/plain\r\nstream-ttl: 1\r\n";
        assert_eq!(ask(a, "PUT", "/v1/stream/kept", ttl, "a").await.status, 201);
        let held = Held {
            ds: Default::default(),
            tail: tokio::sync::watch::channel(0).0,
            refreshed: Default::default(),
            retaken: Default::default(),
            looked: Default::default(),
        };
        let mut g = Some(load(&http, &http.client, "acme/kept").await.unwrap());
        let slow = |_: &Ds| {
            std::thread::sleep(Duration::from_millis(1_200));
            false
        };
        let now = leader0_client::now_ms();
        let ds = ready_unless(
            &http,
            &http.client,
            &held,
            "acme/kept",
            &mut g,
            slow,
            || false,
            RequestTime {
                at: leader0_gateway::clock::now(),
                now_ms: now,
            },
        )
        .await;
        let ds = ds.unwrap_or_else(|r| panic!("{}", r.status()));
        assert!(ds.exists(), "deleted by the request's second look");
    }

    /// Why: a gateway judges a stream's TTL by its own clock alone, never by
    /// comparing its wall clock with the writing gateway's `at_ms` stamp. Here a second
    /// gateway loads the stream and judges it at a `now` two minutes ahead of the writer's
    /// clock (its own clock runs ahead): the old code compared the two, read the stream as
    /// past its TTL of 60 s and deleted it with its acknowledged messages; the fix starts the
    /// idle timer at the load, by this gateway's own monotonic clock, and the stream survives
    /// (model rule `own_clock`, `MC_durable_skewed_clock`).
    #[tokio::test]
    async fn a_stream_within_its_ttl_survives_a_gateway_whose_clock_runs_ahead() {
        let (node, _n) = node().await;
        let (http, a) = door(node, |_| {}).await;
        let ttl = "content-type: text/plain\r\nstream-ttl: 60\r\n";
        assert_eq!(ask(a, "PUT", "/v1/stream/skew", ttl, "a").await.status, 201);
        // (a second gateway's fresh load, judged at its own `now` two minutes ahead of the
        // writing gateway's stamp: the stream was written seconds ago, within its TTL. The
        // monotonic `at` is this process's own clock, as it would be at the second gateway:
        // the fix judges the TTL by it, never by the wall clock another gateway stamped)
        let held = Held {
            ds: Default::default(),
            tail: tokio::sync::watch::channel(0).0,
            refreshed: Default::default(),
            retaken: Default::default(),
            looked: Default::default(),
        };
        let mut g = None;
        let result = ready(
            &http,
            &http.client,
            &held,
            "acme/skew",
            &mut g,
            RequestTime {
                at: leader0_gateway::clock::now(),
                now_ms: leader0_client::now_ms() + 120_000,
            },
        )
        .await;
        assert!(
            result.is_ok(),
            "the gateway whose clock runs ahead deleted the stream: {:?}",
            result.err().map(|r| r.status())
        );
        assert_eq!(
            ask(a, "GET", "/v1/stream/skew", "", "").await.status,
            200,
            "the stream was deleted by the gateway whose clock runs ahead"
        );
        assert_eq!(ask(a, "GET", "/v1/stream/skew", "", "").await.body, "a");
    }

    /// Why: a stream past its expiry is deleted, and its name may be created again through
    /// another gateway. The gateway that held the old one must not delete the new one on its
    /// cached config.
    #[tokio::test]
    async fn a_stream_created_again_after_its_expiry_is_not_deleted_by_the_old_one_s_gateway() {
        let (node, _n) = node().await;
        let ((_a, a), (_b, b)) = (door(node, |_| {}).await, door(node, |_| {}).await);
        let s = "/v1/stream/again";
        let soon = chrono::DateTime::from_timestamp_millis(leader0_client::now_ms() as i64 + 800);
        let at = format!(
            "{TEXT}stream-expires-at: {}\r\n",
            soon.unwrap().to_rfc3339()
        );
        assert_eq!(ask(a, "PUT", s, &at, "old").await.status, 201);
        assert_eq!(ask(a, "GET", s, "", "").await.body, "old");
        tokio::time::sleep(Duration::from_millis(1000)).await;
        assert_eq!(ask(b, "PUT", s, TEXT, "new").await.status, 201);
        let got = ask(a, "GET", s, "", "").await;
        assert_eq!((got.status, got.body.as_str()), (200, "new"));
        assert_eq!(ask(b, "GET", s, "", "").await.body, "new");
    }

    /// Why: the idle timer `ready` carries across its reload is the stream's own incarnation's.
    /// A stream deleted and created again through another gateway, with as many events as the
    /// old one had, is not the old one: the gateway that held the old must not judge the new
    /// by the old's timer and delete it with its acknowledged messages (model rule `same_end`, whose `take_over` carries the timer across only where its
    /// `generation` — a delete and a create make another — and the log's length both stand).
    #[tokio::test]
    async fn a_stream_created_again_with_as_many_events_is_not_expired_by_the_old_one_s_timer() {
        let (node, _n) = node().await;
        let ((_a, a), (_b, b)) = (door(node, |_| {}).await, door(node, |_| {}).await);
        let s = "/v1/stream/again-kept";
        let ttl = "content-type: text/plain\r\nstream-ttl: 1\r\n";
        // (its config and its message: two events, as the one created again has)
        assert_eq!(ask(a, "PUT", s, ttl, "old").await.status, 201);
        tokio::time::sleep(Duration::from_millis(1_200)).await;
        assert_eq!(ask(b, "DELETE", s, "", "").await.status, 204);
        assert_eq!(ask(b, "PUT", s, ttl, "new").await.status, 201);
        // (this gateway's cached state is past its TTL: it reloads the name and judges it)
        let got = ask(a, "GET", s, "", "").await;
        assert_eq!(
            (got.status, got.body.as_str()),
            (200, "new"),
            "the new stream was deleted by the old one's idle timer"
        );
    }

    /// Why: an answer that stores nothing is the stream's as it is, not as a gateway last saw
    /// it (model rule `fresh_answers`): a producer's next batch after another gateway stored
    /// its first is no gap, an offset that gateway gave is no offset past the tail, and a
    /// stream deleted and created again elsewhere has another config.
    #[tokio::test]
    async fn an_answer_that_stores_nothing_is_made_from_the_stream_as_it_is() {
        let (node, _n) = node().await;
        let ((_a, a), (_b, b)) = (door(node, |_| {}).await, door(node, |_| {}).await);
        let s = "/v1/stream/fresh";
        assert_eq!(ask(a, "PUT", s, TEXT, "").await.status, 201);
        assert_eq!(ask(a, "GET", s, "", "").await.status, 200);
        let first = ask(b, "POST", s, &producing("p", 0, 0), "x").await;
        assert_eq!(first.status, 200);
        let next = ask(a, "POST", s, &producing("p", 0, 1), "y").await;
        assert_eq!(next.status, 200, "{next:?}");
        let tail = ask(a, "POST", s, TEXT, "z").await;
        let tail = tail.h("stream-next-offset").unwrap().to_string();
        let more = ask(b, "POST", s, TEXT, "w").await;
        let past = more.h("stream-next-offset").unwrap().to_string();
        assert!(tail < past);
        let got = ask(a, "GET", &format!("{s}?offset={past}"), "", "").await;
        assert_eq!(got.status, 200, "{got:?}");
        assert_eq!(ask(b, "DELETE", s, "", "").await.status, 204);
        let json = "content-type: application/json\r\n";
        assert_eq!(ask(b, "PUT", s, json, "").await.status, 201);
        assert_eq!(ask(a, "PUT", s, TEXT, "").await.status, 409);
        assert_eq!(ask(a, "PUT", s, json, "").await.status, 200);
        let gone = "/v1/stream/gone";
        assert_eq!(ask(a, "GET", gone, "", "").await.status, 404);
        assert_eq!(ask(b, "PUT", gone, TEXT, "here").await.status, 201);
        assert_eq!(ask(a, "GET", gone, "", "").await.body, "here");
        // (and so do HEAD and DELETE through a gateway that last saw no such stream)
        for (method, want) in [("HEAD", 200), ("DELETE", 204)] {
            let late = format!("/v1/stream/late-{method}");
            assert_eq!(ask(a, "HEAD", &late, "", "").await.status, 404);
            assert_eq!(ask(b, "PUT", &late, TEXT, "x").await.status, 201);
            assert_eq!(ask(a, method, &late, "", "").await.status, want, "{method}");
        }
    }

    /// Why: `Stream-Up-To-Date` tells a client it has read every write acknowledged before it
    /// asked. A gateway another one took the stream over from answered its own old tail and
    /// said so (model rule `prove_tail`): any reader, a catch-up read, one of the tail and
    /// a long poll alike.
    #[tokio::test]
    async fn a_read_up_to_date_holds_what_another_gateway_was_acknowledged() {
        let (node, _n) = node().await;
        for (i, (token, query)) in [
            ("acme", "?offset=-1"),
            ("reader", "?offset=-1"),
            ("reader", "?offset=now"),
            ("reader", "?offset=-1&live=long-poll"),
        ]
        .into_iter()
        .enumerate()
        {
            let ((_a, a), (_b, b)) = (door(node, |_| {}).await, door(node, |_| {}).await);
            let s = format!("/v1/stream/over-{i}");
            assert_eq!(ask(a, "PUT", &s, TEXT, "a").await.status, 201);
            let q = format!("{s}{query}");
            let got = ask_as(a, token, "GET", &q, "", "").await;
            assert_eq!(got.h("stream-up-to-date"), Some("true"), "{got:?}");
            let more = ask(b, "POST", &s, TEXT, "b").await;
            assert_eq!(more.status, 204);
            let got = ask_as(a, token, "GET", &q, "", "").await;
            assert_eq!(
                (got.h("stream-next-offset"), got.h("stream-up-to-date")),
                (more.h("stream-next-offset"), Some("true")),
                "{q}: {got:?}"
            );
            // (deleted through the other: not read from what this one holds)
            assert_eq!(ask(b, "DELETE", &s, "", "").await.status, 204);
            assert_eq!(ask_as(a, token, "GET", &q, "", "").await.status, 404);
        }
    }

    /// Why: a reader that stays is not left at a tail another gateway moved: it reads on by its
    /// next keep-alive, or once another read here takes the stream over again.
    #[tokio::test]
    async fn a_live_reader_reads_on_past_another_gateway_s_takeover() {
        let (node, _n) = node().await;
        let (a_http, a) = door(node, |h| {
            h.keep_alive = Duration::from_millis(100);
            h.part_mut::<Durable>().long_poll = Duration::from_millis(100);
        })
        .await;
        let (_b, b) = door(node, |_| {}).await;
        let s = "/v1/stream/stays";
        assert_eq!(ask(a, "PUT", s, TEXT, "one").await.status, 201);
        let sse = async |seen: &mut String, want: &str| {
            let mut c = TcpStream::connect(a).await.unwrap();
            let head = format!(
                "GET {s}?offset=-1&live=sse HTTP/1.1\r\nauthorization: Bearer reader\r\n\r\n"
            );
            c.write_all(head.as_bytes()).await.unwrap();
            until(&mut c, seen, want).await;
            c
        };
        let mut seen = String::new();
        let mut c = sse(&mut seen, "\"upToDate\":true").await;
        assert_eq!(ask(b, "POST", s, TEXT, "two").await.status, 204);
        until(&mut c, &mut seen, "data:two").await;
        // (taken over again: this gateway may not do so yet, for as long as the last time it did
        // is held at the hour to come)
        let mine = a_http.part::<Durable>().streams.held("acme/stays", 9);
        let hour = Duration::from_secs(3600);
        let mut quick = false;
        for n in 0..5 {
            *mine.retaken.lock() = Some(leader0_gateway::clock::now() + hour);
            assert_eq!(ask(b, "POST", s, TEXT, "more").await.status, 204);
            let now = format!("{s}?offset=now");
            let read = tokio::spawn(async move { ask_as(a, "reader", "GET", &now, "", "").await });
            tokio::time::sleep(Duration::from_millis(200)).await;
            assert!(!read.is_finished(), "it waits until it can tell");
            // (a write here takes the stream over, and the read need not wait on; asked more
            // than once, as a runner that stalls is no quick one)
            let mine = format!("mine-{n}");
            let more = ask(a, "POST", s, TEXT, &mine).await;
            let began = leader0_gateway::clock::now();
            let got = read.await.unwrap();
            quick |= leader0_gateway::clock::elapsed(began) < REFRESH / 4;
            assert_eq!(
                (got.h("stream-next-offset"), got.h("stream-up-to-date")),
                (more.h("stream-next-offset"), Some("true"))
            );
            until(&mut c, &mut seen, &mine).await;
        }
        assert!(
            quick,
            "a read waits on after the stream is this gateway's again"
        );
        // (and a live reader reads what another read's takeover brought)
        assert_eq!(ask(b, "POST", s, TEXT, "last").await.status, 204);
        *mine.retaken.lock() = None;
        let got = ask_as(a, "reader", "GET", s, "", "").await;
        assert!(got.body.ends_with("last"), "{got:?}");
        until(&mut c, &mut seen, "data:last").await;
    }

    /// Why: a name deleted and created again is another stream: a live reader of the first is
    /// not read on in the second from where it was, past events it was never given.
    #[tokio::test]
    async fn a_live_read_ends_with_its_stream() {
        let (node, _n) = node().await;
        let (http, a) = door(node, |h| h.keep_alive = Duration::from_millis(100)).await;
        let (_b, b) = door(node, |_| {}).await;
        let s = "/v1/stream/again";
        assert_eq!(ask(a, "PUT", s, TEXT, "old").await.status, 201);
        let mine = http.part::<Durable>().streams.held("acme/again", 9);
        let hour = Duration::from_secs(3600);
        *mine.retaken.lock() = Some(leader0_gateway::clock::now() + hour);
        let live = ["sse", "long-poll"].map(|live| {
            let q = format!("{s}?offset=now&live={live}");
            tokio::spawn(async move { ask(a, "GET", &q, "", "").await })
        });
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(ask(b, "DELETE", s, "", "").await.status, 204);
        assert_eq!(ask(b, "PUT", s, TEXT, "new-1").await.status, 201);
        for m in ["new-2", "new-3", "new-4"] {
            assert_eq!(ask(b, "POST", s, TEXT, m).await.status, 204);
        }
        *mine.retaken.lock() = None;
        assert_eq!(ask(a, "GET", s, "", "").await.status, 200);
        let [sse, poll] = live;
        let (sse, poll) = (sse.await.unwrap(), poll.await.unwrap());
        assert!(!sse.body.contains("new-"), "{sse:?}");
        assert_eq!(poll.status, 404, "{poll:?}");
    }

    /// Why: nodes that do not say whether this gateway still holds a stream prove nothing: a
    /// read gives what it has, not marked nor kept, one with nothing to give is asked again
    /// (503) and not told of an end, and the gateway does not let the stream go for it. An SSE
    /// read is told it is up to date once they say.
    #[tokio::test]
    async fn a_read_the_nodes_do_not_vouch_for_is_not_marked() {
        let (node, _n) = node().await;
        let (http, at) = door(node, |h| h.keep_alive = Duration::from_millis(100)).await;
        let s = "/v1/stream/unsaid";
        let close = "content-type: text/plain\r\nstream-closed: true\r\n";
        assert_eq!(ask(at, "PUT", s, close, "a").await.status, 201);
        let held = http.part::<Durable>().streams.held("acme/unsaid", 9);
        let epoch = async || held.ds.read().await.as_ref().unwrap().owner.epoch();
        let mine = epoch().await;
        let hour = Duration::from_secs(3600);
        let unsaid = (mine, leader0_gateway::clock::now() + hour, None);
        *held.looked.lock().await = Some(unsaid);
        let got = ask(at, "GET", s, "", "").await;
        assert_eq!((got.status, &got.body[..]), (200, "a"));
        assert_eq!(got.h("stream-up-to-date"), None);
        assert_eq!(got.h("stream-closed"), None);
        assert_eq!(got.h("cache-control"), Some("no-store"));
        let poll = ask(at, "GET", &format!("{s}?offset=-1&live=long-poll"), "", "").await;
        assert_eq!((poll.status, poll.h("stream-up-to-date")), (200, None));
        for q in [
            "?offset=now",
            "?offset=now&live=long-poll",
            "?offset=now&live=sse",
        ] {
            let got = ask(at, "GET", &format!("{s}{q}"), "", "").await;
            assert_eq!(got.status, 503, "{got:?}");
        }
        let mut c = TcpStream::connect(at).await.unwrap();
        let head =
            format!("GET {s}?offset=-1&live=sse HTTP/1.1\r\nauthorization: Bearer acme\r\n\r\n");
        c.write_all(head.as_bytes()).await.unwrap();
        let mut seen = String::new();
        until(&mut c, &mut seen, ": keep-alive").await;
        assert!(
            seen.contains("data:a") && !seen.contains("upToDate"),
            "{seen}"
        );
        *held.looked.lock().await = None;
        until(&mut c, &mut seen, "\"streamClosed\":true").await;
        let tag = format!("if-none-match: {}\r\n", got.h("etag").unwrap());
        let told = ask(at, "GET", s, &tag, "").await;
        assert_eq!(
            (told.status, told.h("stream-up-to-date")),
            (200, Some("true"))
        );
        assert_eq!(epoch().await, mine);
    }

    /// Why: a long poll that wakes at the tail while the nodes do not say who holds the stream
    /// has nothing to give: 503, and its client asks again. A 204 would say, with its offset,
    /// that nothing came.
    #[tokio::test]
    async fn a_long_poll_the_nodes_stop_vouching_for_is_refused() {
        let (node, _n) = node().await;
        let (http, at) = door(node, |_| {}).await;
        let s = "/v1/stream/hushed";
        assert_eq!(ask(at, "PUT", s, TEXT, "a").await.status, 201);
        let held = http.part::<Durable>().streams.held("acme/hushed", 9);
        let path = format!("{s}?offset=now&live=long-poll");
        let poll = tokio::spawn(async move { ask(at, "GET", &path, "", "").await });
        // (it waits once a look has said the stream is this gateway's)
        while !matches!(*held.looked.lock().await, Some((_, _, Some(true)))) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let epoch = held.ds.read().await.as_ref().unwrap().owner.epoch();
        let later = leader0_gateway::clock::now() + Duration::from_secs(3600);
        *held.looked.lock().await = Some((epoch, later, None));
        held.tail.send_modify(|_| {});
        let got = poll.await.unwrap();
        assert_eq!(got.status, 503, "{got:?}");
    }

    /// Why: a read that stops short of the tail (`READ_BYTES`) says nothing of it, and one that
    /// had to load the stream first knows who holds it, which is not the same.
    #[tokio::test]
    async fn a_first_read_that_stops_short_of_the_tail_is_not_up_to_date() {
        let (node, _n) = node().await;
        let ((_a, a), (_b, b)) = (door(node, |_| {}).await, door(node, |_| {}).await);
        let s = "/v1/stream/long";
        let part = "x".repeat(600 << 10);
        assert_eq!(ask(a, "PUT", s, TEXT, &part).await.status, 201);
        for _ in 0..2 {
            assert_eq!(ask(a, "POST", s, TEXT, &part).await.status, 204);
        }
        let got = ask(b, "GET", s, "", "").await;
        assert_eq!((got.status, got.body.len()), (200, 2 * part.len()));
        assert_eq!(got.h("stream-up-to-date"), None);
        assert!(got.h("cache-control").unwrap().contains("max-age"));
        let next = got.h("stream-next-offset").unwrap();
        let rest = ask(b, "GET", &format!("{s}?offset={next}"), "", "").await;
        assert_eq!(rest.body.len(), part.len());
        assert_eq!(rest.h("stream-up-to-date"), Some("true"));
    }

    /// Why: a long poll waits for `tail`, not for the nodes: what a request here brings of
    /// another gateway's appends (a writer's read at an offset this gateway did not know)
    /// answers it then, not at its end with nothing.
    #[tokio::test]
    async fn a_long_poll_is_answered_by_what_another_read_loads() {
        let (node, _n) = node().await;
        let poll_for = Duration::from_secs(30);
        let (a_http, a) = door(node, |h| h.part_mut::<Durable>().long_poll = poll_for).await;
        let (_b, b) = door(node, |_| {}).await;
        let s = "/v1/stream/brought";
        assert_eq!(ask(a, "PUT", s, TEXT, "a").await.status, 201);
        let held = a_http.part::<Durable>().streams.held("acme/brought", 9);
        let path = format!("{s}?offset=now&live=long-poll");
        let poll = tokio::spawn(async move { ask(a, "GET", &path, "", "").await });
        while !matches!(*held.looked.lock().await, Some((_, _, Some(true)))) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let began = leader0_gateway::clock::now();
        let more = ask(b, "POST", s, TEXT, "b").await;
        let past = format!("{s}?offset={}", more.h("stream-next-offset").unwrap());
        assert_eq!(ask(a, "GET", &past, "", "").await.status, 200);
        let got = poll.await.unwrap();
        assert_eq!((got.status, got.body.as_str()), (200, "b"));
        assert!(leader0_gateway::clock::elapsed(began) < poll_for / 2);
    }

    /// Why: a look at the nodes proves a read's end only if it began after the read did (model
    /// rule `look_after`), and of the owner it asked about; one serves every read that waited
    /// for it, whatever it said: each asking its own, a stream's live readers would queue its
    /// appends behind them.
    #[tokio::test]
    async fn one_look_serves_the_reads_that_began_before_it() {
        let held = Streams::default().held("s", 1);
        let asked = std::cell::Cell::new(0);
        let look = |says: Option<bool>| {
            let asked = &asked;
            async move {
                asked.set(asked.get() + 1);
                says.ok_or_else(|| anyhow::anyhow!("no answer").into())
            }
        };
        let now = leader0_gateway::clock::now;
        let old = now();
        tokio::time::sleep(Duration::from_millis(2)).await;
        let t = now();
        assert_eq!(proven(&held, (1, t), look(None), t).await, Some(true));
        assert_eq!(asked.get(), 0, "claimed since it began");
        for says in [Some(true), Some(false), None] {
            let (n, t) = (asked.get(), now());
            assert_eq!(proven(&held, (1, old), look(says), t).await, says);
            assert_eq!(proven(&held, (1, old), look(Some(true)), t).await, says);
            assert_eq!(asked.get(), n + 1, "one look for both");
            assert_eq!(
                proven(&held, (2, old), look(Some(true)), t).await,
                Some(true)
            );
            assert_eq!(asked.get(), n + 2, "another owner's look");
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        // (the owner's node holds no such owner: it is lost. No node reached: none said so)
        let t = now();
        let gone = leader0_client::owned::OwnerAnswer(OwnerCode::Reclaim, 0);
        let gone = async { Err(anyhow::Error::new(gone).into()) };
        assert_eq!(proven(&held, (3, old), gone, t).await, Some(false));
        let mesh = leader0_client::Client::connect(&["tcp://127.0.0.1:1"], "t");
        let mesh = mesh.unwrap();
        let unreached = mesh.own("s").await.err().unwrap();
        assert!(unreached.not_sent(), "{unreached:#}");
        // (a read that reached no node claims the stream again: its owner's may be down for good)
        assert!(reclaims(&mesh.own("s").await.err().unwrap().into()));
        assert_eq!(
            proven(&held, (4, old), async { Err(unreached) }, t).await,
            None
        );
    }

    /// Why: a reader's request takes a lost stream over once a `REFRESH`, and says how long
    /// the next waits.
    #[test]
    fn a_lost_stream_is_retaken_once_a_refresh() {
        let held = Streams::default().held("s", 1);
        assert_eq!(held.retake_in(), None);
        let wait = held.retake_in().unwrap();
        assert!(wait <= REFRESH && wait > REFRESH / 2, "{wait:?}");
        let ago = leader0_gateway::clock::now().checked_sub(REFRESH).unwrap();
        *held.retaken.lock() = Some(ago);
        assert_eq!(held.retake_in(), None);
    }

    /// Why: a producer's retry is judged by its identity first (PROTOCOL.md 5.2.1): a
    /// duplicate carrying the Stream-Seq it was first sent with is 204, not a regression;
    /// and a close with no body is 204 with producer headers too, and so is its retry.
    #[tokio::test]
    async fn a_producer_s_retry_is_judged_before_its_stream_seq_and_a_close_is_204() {
        let (node, _n) = node().await;
        let (_h, at) = door(node, |_| {}).await;
        let s = "/v1/stream/retry";
        assert_eq!(ask(at, "PUT", s, TEXT, "").await.status, 201);
        let seq = format!("{}stream-seq: a\r\n", producing("p", 0, 0));
        assert_eq!(ask(at, "POST", s, &seq, "x").await.status, 200);
        assert_eq!(ask(at, "POST", s, &seq, "x").await.status, 204);
        let close = format!("{}stream-closed: true\r\n", producing("p", 0, 1));
        let closed = ask(at, "POST", s, &close, "").await;
        assert_eq!((closed.status, closed.h("producer-seq")), (204, Some("1")));
        assert_eq!(ask(at, "POST", s, &close, "").await.status, 204);
        assert_eq!(ask(at, "GET", s, "", "").await.body, "x");
    }

    /// Why: SSE frames are lines, and a line ends at `\r\n`, `\n` or a lone `\r` (the SSE
    /// spec): a message's lone `\r` split on `\n` alone let a stranger's text start a forged
    /// event. Data lines are `data:` and the line, with a space only
    /// before a line that starts with one (a reader takes one space off); SSE is not cached.
    #[tokio::test]
    async fn an_sse_message_s_lines_end_at_any_line_end_and_keep_their_spaces() {
        let (node, _n) = node().await;
        let (_h, at) = door(node, |_| {}).await;
        let s = "/v1/stream/frames";
        let text = "a\rb\r\nc\n d\revent: forged";
        let close = "content-type: text/plain\r\nstream-closed: true\r\n";
        assert_eq!(ask(at, "PUT", s, close, text).await.status, 201);
        let sse = ask(at, "GET", &format!("{s}?offset=-1&live=sse"), "", "").await;
        assert_eq!(sse.h("cache-control"), Some("no-cache"));
        // (the body less its chunks' framing: the only CRLFs are the chunks')
        let frames: String = (sse.body.split("\r\n"))
            .filter(|l| !l.chars().all(|c| c.is_ascii_hexdigit()))
            .collect();
        assert!(!frames.contains('\r'), "{frames:?}");
        let want = "event: data\ndata:a\ndata:b\ndata:c\ndata:  d\ndata:event: forged\n\n";
        assert!(frames.contains(want), "{frames:?}");
        assert!(frames.contains("event: control\ndata:{"), "{frames:?}");
    }

    /// Why: what the suite and browsers need of the answers: an absolute `Location` on 201,
    /// an ETag on a long poll's data, and CORS for the origins the config names (a preflight
    /// answered with no token, and the headers a reader reads let through).
    #[tokio::test]
    async fn answers_carry_an_absolute_location_an_etag_and_cors() {
        let (node, _n) = node().await;
        let (_h, at) = door(node, |h| h.cors_origins = vec!["*".into()]).await;
        let (s, app) = ("/v1/stream/cors", "origin: https://app.example\r\n");
        let made = ask(at, "PUT", s, &format!("{TEXT}{app}"), "a").await;
        assert_eq!(made.h("location"), Some(&*format!("http://x{s}")));
        // (the door's CORS, `share::allowed`: `*` for a door of any origin, never the page's
        // given back, and the protocol's headers)
        assert_eq!(made.h("access-control-allow-origin"), Some("*"));
        let exposed = made.h("access-control-expose-headers").unwrap();
        assert!(
            exposed.contains("stream-next-offset") && exposed.contains("etag"),
            "{exposed}"
        );
        let plain = ask(at, "GET", s, "", "").await;
        assert_eq!(plain.h("access-control-expose-headers"), None);
        let poll = ask(at, "GET", &format!("{s}?offset=-1&live=long-poll"), "", "").await;
        assert_eq!(poll.status, 200);
        assert!(poll.h("etag").is_some(), "{poll:?}");
        let ask_pre = format!("{app}access-control-request-method: PUT\r\n");
        let pre = ask_as(at, "", "OPTIONS", s, &ask_pre, "").await;
        assert_eq!(pre.status, 204, "{pre:?}");
        assert_eq!(pre.h("access-control-allow-origin"), Some("*"));
        let allowed = pre.h("access-control-allow-headers").unwrap();
        assert!(
            allowed.contains("if-none-match") && allowed.contains("producer-id"),
            "{allowed}"
        );
        assert!(
            pre.h("access-control-allow-methods")
                .unwrap()
                .contains("PUT")
        );
        // (an origin the config does not name: refused, and told nothing)
        let (_h3, named) = door(node, |h| {
            h.cors_origins = vec!["https://app.example".into()]
        })
        .await;
        let other = "origin: https://else.example\r\n";
        let refused = ask_as(named, "", "OPTIONS", s, other, "").await;
        assert_eq!((refused.status, refused.h("vary")), (403, Some("origin")));
        let got = ask(named, "GET", s, other, "").await;
        assert_eq!(got.h("access-control-allow-origin"), None);
        assert_eq!(got.h("access-control-expose-headers"), None);
        let (_h2, closed) = door(node, |_| {}).await;
        assert_eq!(ask_as(closed, "", "OPTIONS", s, app, "").await.status, 403);
    }

    /// Why: a revoked key went on reading a stream live: an SSE response sent
    /// each append for `sse_for` (60 s), and a long poll answered the append it woke for.
    /// Each asks about the key before every read after the one it opened with: revoked, the
    /// SSE response ends and the long poll is refused (401), the append sent to neither.
    #[tokio::test]
    async fn a_revoked_key_reads_live_no_more() {
        let (node, _n) = node().await;
        let (_h, at) = door(node, |h| leader0_gateway::testkit::revoke(h, 3)).await;
        let s = "/v1/stream/revoked";
        assert_eq!(ask(at, "PUT", s, TEXT, "").await.status, 201);
        let mut c = TcpStream::connect(at).await.unwrap();
        let head = format!(
            "GET {s}?offset=now&live=sse HTTP/1.1\r\nauthorization: Bearer reader\r\nconnection: close\r\n\r\n"
        );
        c.write_all(head.as_bytes()).await.unwrap();
        let mut seen = String::new();
        until(&mut c, &mut seen, "upToDate").await;
        assert!(ask(at, "POST", s, TEXT, "after").await.status < 300);
        let mut rest = vec![];
        let read = tokio::time::timeout(Duration::from_secs(10), c.read_to_end(&mut rest));
        read.await.expect("the SSE response ends").unwrap();
        assert!(!String::from_utf8_lossy(&rest).contains("after"), "{seen}");
        let path = format!("{s}?offset=now&live=long-poll");
        let poll = tokio::spawn(async move { ask_as(at, "reader", "GET", &path, "", "").await });
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(ask(at, "POST", s, TEXT, "again").await.status < 300);
        let poll = poll.await.unwrap();
        assert_eq!(poll.status, 401, "{poll:?}");
        assert!(!poll.body.contains("again"), "{poll:?}");
    }

    /// Why: a live read holds its stream's arena-free place among the tenant's and the door's
    /// tails, as the tail route does: past them it is refused (503), not served.
    #[tokio::test]
    async fn live_reads_take_a_place_among_the_tails() {
        let (node, _n) = node().await;
        let (_h, at) = door(node, |h| h.tails = Arc::new(tokio::sync::Semaphore::new(1))).await;
        let s = "/v1/stream/places";
        assert_eq!(ask(at, "PUT", s, TEXT, "a").await.status, 201);
        let mut c = TcpStream::connect(at).await.unwrap();
        let head =
            format!("GET {s}?offset=-1&live=sse HTTP/1.1\r\nauthorization: Bearer acme\r\n\r\n");
        c.write_all(head.as_bytes()).await.unwrap();
        let mut seen = String::new();
        until(&mut c, &mut seen, "upToDate").await;
        let second = ask(at, "GET", &format!("{s}?offset=-1&live=long-poll"), "", "").await;
        assert_eq!(second.status, 503, "{second:?}");
        drop(c);
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(
            ask(at, "GET", &format!("{s}?offset=-1&live=long-poll"), "", "")
                .await
                .status,
            200
        );
    }

    /// Why: two writers that read the same end must not both append there (model
    /// `StreamState`, rule `compare`), whichever gateway each asks: the second is told where
    /// the stream ends now. A producer's retry is judged by its identity first (rule
    /// `producer_first`): its own first copy moved the end it expected.
    #[tokio::test]
    async fn an_append_that_expects_an_end_is_stored_only_there() {
        let (node, _n) = node().await;
        let ((_a, a), (_b, b)) = (door(node, |_| {}).await, door(node, |_| {}).await);
        let s = "/v1/stream/expected";
        let end = |g: &Got| g.h("stream-next-offset").unwrap().to_string();
        let expecting = |more: &str, end: &str| format!("{more}stream-expected-offset: {end}\r\n");
        let start = end(&ask(a, "PUT", s, TEXT, "").await);
        // (both gateways hold the stream's state as it is now)
        assert_eq!(ask(b, "GET", s, "", "").await.status, 200);
        let first = expecting(&producing("p", 0, 0), &start);
        let got = ask(a, "POST", s, &first, "a").await;
        assert_eq!(got.status, 200, "{got:?}");
        let after = end(&got);
        for at in [a, b] {
            let got = ask(at, "POST", s, &expecting(TEXT, &start), "b").await;
            assert_eq!((got.status, end(&got)), (409, after.clone()), "{got:?}");
            assert_eq!(got.h("stream-closed"), None);
            let again = ask(at, "POST", s, &first, "a").await;
            assert_eq!((again.status, end(&again)), (204, after.clone()));
        }
        let got = ask(b, "POST", s, &expecting(TEXT, &after), "b").await;
        assert_eq!(got.status, 204, "{got:?}");
        for junk in ["now", "-1", "1", "", "x"] {
            let got = ask(a, "POST", s, &expecting(TEXT, junk), "c").await;
            assert_eq!(got.status, 400, "{junk:?} {got:?}");
        }
        assert_eq!(ask(b, "GET", s, "", "").await.body, "ab");
    }

    /// Why: a gateway that holds a stream another one deleted (and made again) was refused its
    /// append as `Deleted`, which stored nothing, and said 503: the append is decided again
    /// from the log, as one refused by a takeover is.
    #[tokio::test]
    async fn an_append_after_another_gateway_s_delete_is_decided_from_the_log() {
        let (node, _n) = node().await;
        let ((_a, a), (_b, b)) = (door(node, |_| {}).await, door(node, |_| {}).await);
        for (s, again, want) in [
            ("/v1/stream/made", true, 204),
            ("/v1/stream/gone", false, 404),
        ] {
            assert_eq!(ask(a, "PUT", s, TEXT, "old").await.status, 201);
            assert_eq!(ask(b, "DELETE", s, "", "").await.status, 204);
            if again {
                assert_eq!(ask(b, "PUT", s, TEXT, "new").await.status, 201);
            }
            let got = ask(a, "POST", s, TEXT, "!").await;
            assert_eq!(got.status, want, "{s} {got:?}");
        }
        assert_eq!(ask(a, "GET", "/v1/stream/made", "", "").await.body, "new!");
        // (a name taken by an agent's stream since is not claimed for it)
        let s = "/v1/stream/theirs";
        assert_eq!(ask(a, "PUT", s, TEXT, "old").await.status, 201);
        assert_eq!(ask(b, "DELETE", s, "", "").await.status, 204);
        let mut agent = _b.client.own("acme/theirs").await.unwrap();
        agent.append(&[(1, b"step 1")]).await.unwrap();
        agent.told().await;
        let got = ask(a, "POST", s, TEXT, "!").await;
        assert_eq!(got.status, 404, "{got:?}");
        agent.append(&[(2, b"step 2")]).await.unwrap();
    }

    /// Why: a client of numbered chunks resumes from a message's number, or wants the last
    /// few, and offsets also count the door's own events: both are answered as the messages
    /// count, with the first one's number, live reads too, and a HEAD says how many there are.
    #[tokio::test]
    async fn messages_are_read_by_number_and_the_last_n() {
        let (node, _n) = node().await;
        let (_h, at) = door(node, |_| {}).await;
        let (s, json) = ("/v1/stream/numbered", "content-type: application/json\r\n");
        assert_eq!(ask(at, "PUT", s, json, "[0]").await.status, 201);
        for body in ["[1,2]", "3", "[4,5,6]"] {
            assert_eq!(ask(at, "POST", s, json, body).await.status, 204);
        }
        let head = ask(at, "HEAD", s, "", "").await;
        assert_eq!(head.h("stream-messages"), Some("7"), "{head:?}");
        for (q, first, body) in [
            ("message=0", "0", "[0,1,2,3,4,5,6]"),
            ("message=2", "2", "[2,3,4,5,6]"),
            ("message=5", "5", "[5,6]"),
            ("message=7", "7", "[]"),
            ("last=0", "7", "[]"),
            ("last=1", "6", "[6]"),
            ("last=4", "3", "[3,4,5,6]"),
            ("last=99", "0", "[0,1,2,3,4,5,6]"),
            ("message=6&live=long-poll", "6", "[6]"),
        ] {
            let got = ask(at, "GET", &format!("{s}?{q}"), "", "").await;
            let said = (got.status, got.h("stream-message"), &got.body[..]);
            assert_eq!(said, (200, Some(first), body), "{q}");
            assert_eq!(got.h("stream-next-offset"), head.h("stream-next-offset"));
            assert_eq!(got.h("stream-up-to-date"), Some("true"));
        }
        // (the last ones are others once another is appended: no cache keeps them)
        let last = ask(at, "GET", &format!("{s}?last=1"), "", "").await;
        assert_eq!(last.h("cache-control"), Some("no-store"));
        let polled = "/v1/stream/polled";
        assert_eq!(ask(at, "PUT", polled, json, "0").await.status, 201);
        for q in ["last=1", "offset=now"] {
            let q = format!("{polled}?{q}&live=long-poll");
            let (got, _) = tokio::join!(ask(at, "GET", &q, "", ""), async {
                tokio::time::sleep(Duration::from_millis(300)).await;
                ask(at, "POST", polled, json, "7").await
            });
            assert_eq!(got.h("cache-control"), Some("no-store"), "{q} {got:?}");
        }
        let mut c = TcpStream::connect(at).await.unwrap();
        let req = format!("GET {s}?last=2&live=sse HTTP/1.1\r\nauthorization: Bearer acme\r\n\r\n");
        c.write_all(req.as_bytes()).await.unwrap();
        let mut seen = String::new();
        until(&mut c, &mut seen, "data:[5,6]").await;
        assert!(seen.contains("stream-message: 5\r\n"), "{seen}");
        for q in [
            "offset=x",
            "message=8",
            "message=18446744073709551615",
            "message=-1",
            "message=x",
            "last=-1",
            "last=",
            "message=1&last=1",
            "message=1&offset=-1",
            "last=1&offset=now",
        ] {
            let got = ask(at, "GET", &format!("{s}?{q}"), "", "").await;
            assert_eq!(got.status, 400, "{q} {got:?}");
            // (one that is no offset is said to be, not to be two of them)
            let why = got.body.contains("not an offset");
            assert_eq!(why, q == "offset=x", "{q} {got:?}");
        }
    }

    /// Why: a gateway that takes a long stream over must not read all of it. A stream past
    /// `checkpoint_every` holds a checkpoint of the door's, which no reader sees.
    #[tokio::test]
    async fn a_long_stream_holds_a_checkpoint_its_readers_do_not_see() {
        let (node, _n) = node_of(8 << 20).await;
        let (h, at) = door(node, |_| {}).await;
        let s = "/v1/stream/long";
        assert_eq!(ask(at, "PUT", s, TEXT, "").await.status, 201);
        let body = "x".repeat(400 << 10);
        for seq in 0..4 {
            let got = ask(at, "POST", s, &producing("p", 0, seq), &body).await;
            assert_eq!(got.status, 200, "{got:?}");
            // (none before there is 1 MiB for a takeover to read)
            let held = h.part::<Durable>().streams.held("acme/long", 1);
            let made = held
                .ds
                .read()
                .await
                .as_ref()
                .unwrap()
                .owner
                .checkpoint_seq();
            assert_eq!(made.is_some(), seq == 3, "{seq}");
        }
        told(&h, "long").await;
        let mut owner = h.client.own("acme/long").await.unwrap();
        assert!(owner.checkpoint_seq().is_some(), "no checkpoint");
        // (what a gateway that takes the stream over reads of it, and says of it)
        let looked = || async {
            let (h, at) = door(node, |_| {}).await;
            let got = ask(at, "HEAD", s, "", "").await;
            assert_eq!(got.h("stream-messages"), Some("4"));
            let held = h.part::<Durable>().streams.held("acme/long", 1);
            let read = held.ds.read().await.as_ref().unwrap().grown;
            (at, read)
        };
        let (at, read) = looked().await;
        assert!(read < 2 * body.len() as u64, "{read}");
        let last = ask(at, "GET", &format!("{s}?message=3"), "", "").await;
        assert_eq!(last.body.len(), body.len());
        // (a checkpoint of another's, or of a format this door does not know, says nothing)
        for state in [
            serde_json::json!({"durable_streams": 2}),
            serde_json::json!(7),
        ] {
            owner = h.client.own("acme/long").await.unwrap();
            owner.checkpoint(1, state).await.unwrap();
            owner.told().await;
            let (at, read) = looked().await;
            assert!(read > 4 * body.len() as u64, "{read}");
            let got = ask(at, "POST", s, &producing("p", 0, 0), &body).await;
            assert_eq!(got.status, 204, "{got:?}");
        }
    }

    /// Why: what a checkpoint left out is read from the whole log, by an owner that may be one
    /// no more: the node restarted, so the stream is claimed again and read again, once, for a
    /// read and for a retry. With no node to ask, both are 503, and neither says that the
    /// stream is gone or stores the batch a second time.
    #[tokio::test]
    async fn what_a_checkpoint_left_out_is_read_after_the_owner_s_node_restarted() {
        let (node, mut n) = node().await;
        let small = |h: &mut Http| {
            let d = h.part_mut::<Durable>();
            (d.checkpoint_every, d.recent) = (1, 0);
        };
        let (_w, at) = door(node, small).await;
        let s = "/v1/stream/left-out";
        assert_eq!(ask(at, "PUT", s, TEXT, "").await.status, 201);
        let body = "x".repeat(4 << 10);
        for seq in 0..4 {
            let got = ask(at, "POST", s, &producing("p", 0, seq), &body).await;
            assert_eq!(got.status, 200, "{got:?}");
        }
        let (first, retry) = (format!("{s}?message=0"), producing("p", 0, 0));
        // (a gateway that took the stream over from its checkpoint, whose node then went)
        let taken = async |via| {
            let (h, at) = door(via, small).await;
            assert_eq!(
                ask(at, "HEAD", s, "", "").await.h("stream-messages"),
                Some("4")
            );
            (h, at)
        };
        let (_a, a) = taken(node).await;
        n.restart().await;
        let got = ask(a, "GET", &first, "", "").await;
        assert_eq!((got.status, got.body.len()), (200, 4 * body.len()));
        let (_b, b) = taken(node).await;
        n.restart().await;
        assert_eq!(ask(b, "POST", s, &retry, &body).await.status, 204);
        // (an answer lost says nothing of the owner: 503, and asked again it is read)
        let drop_next = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let via = lossy(node, drop_next.clone()).await;
        let (_a, a) = taken(via).await;
        drop_next.store(true, std::sync::atomic::Ordering::SeqCst);
        assert_eq!(ask(a, "GET", &first, "", "").await.status, 503);
        assert_eq!(ask(a, "GET", &first, "", "").await.status, 200);
        let (_b, b) = taken(via).await;
        drop_next.store(true, std::sync::atomic::Ordering::SeqCst);
        assert_eq!(ask(b, "POST", s, &retry, &body).await.status, 503);
        assert_eq!(ask(b, "POST", s, &retry, &body).await.status, 204);
        let ((_a, a), (_b, b)) = (taken(node).await, taken(node).await);
        n.stop().await;
        assert_eq!(ask(a, "GET", &first, "", "").await.status, 503);
        assert_eq!(ask(b, "POST", s, &retry, &body).await.status, 503);
    }

    /// Why: a client may go away while its request reads the whole log, and the request ends
    /// there, wherever it is. What it had read by then is not the stream's state: served as it,
    /// a closed stream took an append and a producer's batch was stored twice.
    #[tokio::test]
    async fn a_read_of_the_whole_log_cut_short_leaves_no_half_of_the_state() {
        let (node, _n) = node_of(8 << 20).await;
        let small = |h: &mut Http| {
            let d = h.part_mut::<Durable>();
            (d.checkpoint_every, d.recent) = (1, 0);
        };
        let (_w, at) = door(node, small).await;
        let s = "/v1/stream/cut";
        assert_eq!(ask(at, "PUT", s, TEXT, "").await.status, 201);
        let body = "x".repeat(READ_BYTES as usize * 2 / 5);
        for seq in 0..4 {
            let got = ask(at, "POST", s, &producing("p", 0, seq), &body).await;
            assert_eq!(got.status, 200, "{got:?}");
        }
        let close = ask(at, "POST", s, "stream-closed: true\r\n", "").await;
        assert_eq!(close.status, 204, "{close:?}");
        let (h, at) = door(node, small).await;
        let (mut most, mut cut) = (0, 0);
        loop {
            // (from the stream's checkpoint again, as a gateway that takes it over)
            let held = h.part::<Durable>().streams.held("acme/cut", 1);
            *held.ds.write().await = None;
            assert_eq!(ask(at, "HEAD", s, "", "").await.status, 200);
            let mut left = most;
            let mut read = Box::pin(found(
                &h,
                &h.client,
                &held,
                "acme/cut",
                At::Message(0),
                true,
            ));
            let ended = std::future::poll_fn(|cx| match read.as_mut().poll(cx) {
                std::task::Poll::Ready(r) => std::task::Poll::Ready(Some(r)),
                std::task::Poll::Pending if left == 0 => std::task::Poll::Ready(None),
                std::task::Poll::Pending => {
                    left -= 1;
                    std::task::Poll::Pending
                }
            })
            .await;
            drop(read);
            let head = ask(at, "HEAD", s, "", "").await;
            assert_eq!(head.h("stream-messages"), Some("4"), "cut at {most}");
            assert_eq!(head.h("stream-closed"), Some("true"), "cut at {most}");
            assert_eq!(ask(at, "POST", s, TEXT, "late").await.status, 409);
            if let Some(got) = ended {
                assert_eq!(got.ok().unwrap().start, 2);
                break;
            }
            (most, cut) = (most + 1, cut + 1);
        }
        assert!(cut > 2, "cut {cut} times");
    }

    /// The payload of `stream`'s first event that the node keeps.
    async fn first(node: leader0_client::Client, stream: &str) -> Vec<u8> {
        let mut log = node.consumer_at(stream, Default::default());
        let got = log.poll(1).await.unwrap();
        got.first().map(|e| e.payload.to_vec()).unwrap_or_default()
    }

    /// Why: retention keeps a stream from its last checkpoint on. What it kept is still the
    /// door's stream, read, appended to and deleted; what it took is said to be gone, not
    /// skipped in silence nor given another message's number.
    #[tokio::test]
    async fn a_stream_that_retention_trimmed_is_served_from_what_is_kept() {
        let n = (one_node().set("retention_bytes", 1 << 20))
            .set("segment_size", 1 << 20)
            .set("retention_interval_ms", 50)
            .start()
            .await;
        let node = n.addr();
        let every = |bytes, recent| {
            move |h: &mut Http| {
                let d = h.part_mut::<Durable>();
                (d.checkpoint_every, d.recent) = (bytes, recent);
            }
        };
        let json = "content-type: application/json\r\n";
        let fill = "x".repeat(300 << 10);
        let (s, plain) = ("/v1/stream/kept", "/v1/stream/unmarked");
        let (_h, at) = door(node, every(1, 1)).await;
        let (_g, no) = door(node, every(u64::MAX, 1)).await;
        assert_eq!(ask(no, "PUT", plain, json, "[0]").await.status, 201);
        assert_eq!(ask(no, "POST", plain, json, "[1]").await.status, 204);
        assert_eq!(ask(at, "PUT", s, json, "[0]").await.status, 201);
        let by = |seq| format!("{json}{}", &producing("p", 0, seq)[TEXT.len()..]);
        for seq in 0..8 {
            let body = format!("[{}, \"{fill}\"]", seq + 1);
            assert_eq!(ask(at, "POST", s, &by(seq), &body).await.status, 200);
        }
        assert_eq!(ask(no, "POST", plain, json, "[2]").await.status, 204);
        // (the node applies it on its own time: until both lost their first events)
        let trimmed = async {
            for stream in ["acme/kept", "acme/unmarked"] {
                while first(n.client(), stream).await.starts_with(b"c{\"Config") {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            }
        };
        tokio::time::timeout(Duration::from_secs(30), trimmed)
            .await
            .expect("nothing was trimmed");
        let (h, at) = door(node, every(1, 1)).await;
        let head = ask(at, "HEAD", s, "", "").await;
        let said = (head.status, head.h("stream-messages"));
        assert_eq!(said, (200, Some("17")), "{head:?}");
        let got = ask(at, "GET", &format!("{s}?last=1"), "", "").await;
        assert_eq!((got.status, got.h("stream-message")), (200, Some("16")));
        // (from the start is from what is kept)
        let got = ask(at, "GET", s, "", "").await;
        assert_eq!(got.status, 200);
        assert!(!got.body.starts_with("[0"), "nothing was trimmed");
        for q in ["message=0", "last=17", &format!("offset={}", offset(1))] {
            // (of a gateway that holds the stream, and of one that takes it over)
            let (_h, new) = door(node, every(1, 1)).await;
            for at in [new, at] {
                let got = ask(at, "GET", &format!("{s}?{q}"), "", "").await;
                assert_eq!(got.status, 410, "{q} {got:?}");
            }
        }
        // (a batch from before: whether it was stored is not known any more)
        let body = format!("[1, \"{fill}\"]");
        assert_eq!(ask(at, "POST", s, &by(0), &body).await.status, 410);
        assert_eq!(ask(at, "POST", s, &by(8), "[17]").await.status, 200);
        assert_eq!(ask(at, "PUT", s, json, "").await.status, 200);
        assert_eq!(ask(at, "DELETE", s, "", "").await.status, 204);
        assert_eq!(ask(at, "PUT", s, json, "").await.status, 201);
        // (one with no checkpoint lost what says what it is)
        let mut log = h.client.consumer_at("acme/unmarked", Default::default());
        if let Some(e) = log.poll(1).await.unwrap().first() {
            assert!(!e.payload.starts_with(b"c{\"Config"), "nothing was trimmed");
            // (said gone, not 404: a reader that takes the stream for never written starts from
            // nothing, and what it wrote is lost to it)
            assert_eq!(ask(at, "GET", plain, "", "").await.status, 410);
            assert_eq!(ask(at, "HEAD", plain, "", "").await.status, 410);
            assert_eq!(ask(at, "PUT", plain, json, "").await.status, 409);
        }
    }

    /// Why: the same on a cell, where retention takes all that an idle stream holds, and not only
    /// its start: a stream it took is gone, whole or in part, and one never written is not.
    /// Nothing but a delete lets the name begin again.
    #[tokio::test]
    async fn a_stream_that_a_cell_s_retention_took_is_gone_until_it_is_deleted() {
        use leader0_client::testkit::{Cluster, Options};
        let o = (Options::nodes(1).set("segment_size", (1 << 20).into()))
            .set("retention_bytes", (2 << 20).into())
            .set("retention_interval_ms", 50.into());
        let o = Options {
            token: "tok".into(),
            ..o
        };
        let c = tokio::task::spawn_blocking(move || Cluster::new(o).unwrap());
        let c = c.await.unwrap();
        let node = c.nodes[0].strip_prefix("tcp://").unwrap().parse().unwrap();
        let never = |h: &mut Http| h.part_mut::<Durable>().checkpoint_every = u64::MAX;
        let (h, by) = door(node, never).await;
        let json = "content-type: application/json\r\n";
        let (idle, part) = ("/v1/stream/idle", "/v1/stream/part");
        for s in [idle, part] {
            assert_eq!(ask(by, "PUT", s, json, "[0]").await.status, 201);
        }
        let fill = format!("[\"{}\"]", "x".repeat(300 << 10));
        let taken = async {
            for stream in ["acme/idle", "acme/part"] {
                while first(h.client.clone(), stream)
                    .await
                    .starts_with(b"c{\"Config")
                {
                    assert_eq!(ask(by, "POST", part, json, &fill).await.status, 204);
                }
            }
        };
        (tokio::time::timeout(Duration::from_secs(60), taken).await).expect("nothing was trimmed");
        for s in [idle, part] {
            // (of a gateway that holds no state of it)
            let (_h, at) = door(node, never).await;
            for (m, body) in [("GET", ""), ("HEAD", ""), ("POST", "[1]")] {
                assert_eq!(ask(at, m, s, json, body).await.status, 410, "{m} {s}");
            }
            assert_eq!(ask(at, "PUT", s, json, "").await.status, 409, "{s}");
            assert_eq!(ask(at, "GET", s, "", "").await.status, 410, "{s}");
            assert_eq!(ask(at, "DELETE", s, "", "").await.status, 204, "{s}");
            assert_eq!(ask(at, "GET", s, "", "").await.status, 404, "{s}");
            assert_eq!(ask(at, "DELETE", s, "", "").await.status, 404, "{s}");
            assert_eq!(ask(at, "PUT", s, json, "[2]").await.status, 201, "{s}");
            assert_eq!(ask(at, "GET", s, "", "").await.body, "[2]", "{s}");
        }
        for m in ["GET", "HEAD", "DELETE"] {
            let got = ask(by, m, "/v1/stream/never", "", "").await;
            assert_eq!(got.status, 404, "{m}");
        }
    }

    /// Why: a checkpoint is the door's own, and an append that is stored without it is not
    /// refused for it: neither one of as many messages as an append has events, nor one that
    /// fills the node's segment.
    #[tokio::test]
    async fn an_append_a_checkpoint_does_not_fit_is_stored_without_it() {
        let json = "content-type: application/json\r\n";
        let most = leader0_wire::proto::MAX_EVENTS_PER_BATCH - 1;
        let many = format!("[{}1]", "1,".repeat(most as usize - 1));
        // (its producers' table: 60 KB in a checkpoint)
        let full = format!("[\"{}\"]", "x".repeat((1 << 20) - (20 << 10)));
        for (i, (segment, body)) in [(4 << 20, many), (2 << 20, full)].iter().enumerate() {
            let (node, _n) = node_of(*segment).await;
            let (h, at) = door(node, |h| h.part_mut::<Durable>().checkpoint_every = 1).await;
            let s = &format!("/v1/stream/full-{i}");
            assert_eq!(ask(at, "PUT", s, json, "").await.status, 201);
            for p in 0..60 {
                let by = producing(&format!("{p}{}", "p".repeat(1000)), 0, 0);
                let by = format!("{json}{}", &by[TEXT.len()..]);
                assert_eq!(ask(at, "POST", s, &by, "[0]").await.status, 200);
            }
            // (none for less than some times what it takes: its cost is bounded by the appends')
            let last = h.client.own(&format!("acme/full-{i}")).await.unwrap();
            let last = last.checkpoint_seq();
            let some = format!("[\"{}\"]", "x".repeat(100 << 10));
            for body in [&*some, "[0]"] {
                assert_eq!(ask(at, "POST", s, json, body).await.status, 204);
            }
            let now = h.client.own(&format!("acme/full-{i}")).await.unwrap();
            assert_eq!(now.checkpoint_seq(), last, "a checkpoint too soon");
            // (as many bytes stored as make a checkpoint of that table due with the next)
            let fill = format!("[\"{}\"]", "x".repeat(230 << 10));
            assert_eq!(ask(at, "POST", s, json, &fill).await.status, 204);
            let due = async || {
                let held = h
                    .part::<Durable>()
                    .streams
                    .held(&format!("acme/full-{i}"), 1);
                let g = held.ds.read().await;
                let ds = g.as_ref().unwrap();
                (ds.grown >= ds.due, ds.owner.checkpoint_seq())
            };
            let (is_due, last) = due().await;
            assert!(is_due, "no checkpoint is due");
            let got = ask(at, "POST", s, json, body).await;
            assert_eq!(got.status, 204, "{i} {got:?}");
            assert_eq!(due().await.1, last, "stored with a checkpoint");
        }
    }

    /// Why: a batch may be as large as the refusal of a larger one says, with what it says
    /// beside its message.
    #[tokio::test]
    async fn a_batch_of_exactly_the_most_is_stored() {
        let (node, _n) = node_of(8 << 20).await;
        let (h, at) = door(node, |_| {}).await;
        let s = "/v1/stream/most";
        assert_eq!(ask(at, "PUT", s, TEXT, "").await.status, 201);
        let grown = async || {
            let held = h.part::<Durable>().streams.held("acme/most", 1);
            held.ds.read().await.as_ref().unwrap().grown as usize
        };
        let before = grown().await;
        assert_eq!(ask(at, "POST", s, TEXT, "x").await.status, 204);
        let beside = grown().await - before - 1;
        let most = leader0_gateway::http::most_owned("acme/most") - beside;
        for (len, status) in [(most + 1, 413), (most, 204)] {
            let got = ask(at, "POST", s, TEXT, &"x".repeat(len)).await;
            assert_eq!(got.status, status, "{len} {got:?}");
        }
    }

    /// Why: only an append that had a checkpoint beside it is tried again without one. One that
    /// fits no segment of the nodes' would be sent for ever.
    #[tokio::test]
    async fn an_append_no_segment_holds_is_refused() {
        let (node, _n) = node_of(1 << 20).await;
        let (_h, at) = door(node, |_| {}).await;
        let s = "/v1/stream/big";
        assert_eq!(ask(at, "PUT", s, TEXT, "").await.status, 201);
        let body = "x".repeat(1200 << 10);
        let sent = ask(at, "POST", s, TEXT, &body);
        let got = tokio::time::timeout(Duration::from_secs(20), sent).await;
        assert_eq!(got.expect("an answer").status, 503);
        assert_eq!(ask(at, "GET", s, "", "").await.body, "");
    }

    /// A step of `a_stream_s_state_is_the_reference_s_whatever_was_checkpointed`.
    #[derive(Clone, Debug)]
    enum Step {
        /// Producer `p`'s next batch of so many messages, expecting the end or one before it.
        Append(usize, u8, bool),
        /// Its batch of so many back, sent again as it was or with other bytes.
        Again(usize, usize, bool),
        Message(prop::sample::Index),
        Last(u64),
        /// The other gateway serves the next steps; restarted first or not.
        Other(bool),
    }

    fn step() -> impl Strategy<Value = Step> {
        prop_oneof![
            5 => (0usize..2, 1u8..4, prop::bool::weighted(0.8)).prop_map(|(p, n, end)| Step::Append(p, n, end)),
            2 => (0usize..2, 0usize..8, any::<bool>()).prop_map(|(p, back, same)| Step::Again(p, back, same)),
            2 => any::<prop::sample::Index>().prop_map(Step::Message),
            1 => (0u64..12).prop_map(Step::Last),
            2 => any::<bool>().prop_map(Step::Other),
        ]
    }

    proptest! {
        #![proptest_config(ProptestConfig { cases: 24, ..ProptestConfig::default() })]

        /// Why (model `StreamState`): whatever a checkpoint left out of a stream's state, and
        /// whichever gateway took the stream over from it, an append is stored where it
        /// expected the end or refused with where that is, a retry of any batch is answered as
        /// the whole log says, and a message's number is its place among all of them.
        #[test]
        fn a_stream_s_state_is_the_reference_s_whatever_was_checkpointed(
            steps in proptest::collection::vec(step(), 1..24),
            recent in 0usize..3,
        ) {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async {
                let (node, _n) = node().await;
                let open = || door(node, |h| {
                    let d = h.part_mut::<Durable>();
                    (d.checkpoint_every, d.recent) = (200, recent);
                });
                let mut gw = [open().await, open().await];
                let (s, json) = ("/v1/stream/state", "content-type: application/json\r\n");
                let made = ask(gw[0].1, "PUT", s, json, "").await;
                let mut ends = vec![made.h("stream-next-offset").unwrap().to_string()];
                // (long enough that a checkpoint is due every few appends)
                let mut msgs: Vec<String> = vec![];
                let mut batches: [Vec<(String, String)>; 2] = Default::default();
                let head = |p: usize, seq: usize| format!(
                    "{json}producer-id: p{p}\r\nproducer-epoch: 0\r\nproducer-seq: {seq}\r\n"
                );
                for step in steps {
                    let at = gw[0].1;
                    match step {
                        Step::Append(p, n, last) => {
                            let first = msgs.len();
                            let new: Vec<_> = (first..first + n as usize).map(|m| format!("{m:0900}")).collect();
                            let body = serde_json::to_string(&new).unwrap();
                            let end = ends.last().unwrap().clone();
                            let old = ends[ends.len().saturating_sub(2)].clone();
                            let expected = if last { &end } else { &old };
                            let head = format!("{}stream-expected-offset: {expected}\r\n", head(p, batches[p].len()));
                            let got = ask(at, "POST", s, &head, &body).await;
                            let next = got.h("stream-next-offset").unwrap().to_string();
                            if *expected == end {
                                assert_eq!(got.status, 200, "{got:?}");
                                msgs.extend(new);
                                ends.push(next);
                                batches[p].push((head, body));
                            } else {
                                assert_eq!((got.status, next), (409, end), "{got:?}");
                            }
                        }
                        Step::Again(p, back, same) => {
                            let Some(i) = batches[p].len().checked_sub(back + 1) else { continue };
                            let (head, body) = &batches[p][i];
                            let (body, want) = match same {
                                true => (body.clone(), 204),
                                false => ("[\"other\"]".into(), 409),
                            };
                            let got = ask(at, "POST", s, head, &body).await;
                            assert_eq!(got.status, want, "{got:?}");
                        }
                        Step::Message(i) => {
                            let i = i.index(msgs.len() + 1);
                            let got = ask(at, "GET", &format!("{s}?message={i}"), "", "").await;
                            assert_eq!(got.body, serde_json::to_string(&msgs[i..]).unwrap());
                        }
                        Step::Last(n) => {
                            let i = msgs.len().saturating_sub(n as usize);
                            let got = ask(at, "GET", &format!("{s}?last={n}"), "", "").await;
                            assert_eq!(got.h("stream-message"), Some(&i.to_string()[..]), "{got:?}");
                            assert_eq!(got.body, serde_json::to_string(&msgs[i..]).unwrap());
                        }
                        // (its append is refused, and takes the stream over here)
                        Step::Other(restart) => {
                            gw.swap(0, 1);
                            if restart {
                                gw[0] = open().await;
                            }
                            let at = ask(gw[0].1, "POST", s, &format!("{json}stream-expected-offset: {}\r\n", offset(0)), "[0]").await;
                            assert_eq!(at.h("stream-next-offset"), Some(&ends.last().unwrap()[..]), "{at:?}");
                        }
                    }
                }
                let got = ask(gw[0].1, "GET", s, "", "").await;
                assert_eq!(got.body, serde_json::to_string(&msgs).unwrap());
            });
        }
    }

    /// The reference of a producer's batches under the batch-identity rule: what the stream
    /// holds (identity and bytes, in order), and what each request must be answered.
    #[derive(Default)]
    struct Reference {
        stored: Vec<(u64, u64, String)>,
    }

    impl Reference {
        fn answer(&mut self, epoch: u64, seq: u64, bytes: &str) -> u16 {
            let last = self.stored.last().map(|b| b.0);
            let mine: Vec<_> = self
                .stored
                .iter()
                .filter(|b| Some(b.0) == last)
                .cloned()
                .collect();
            let append = |r: &mut Reference| {
                r.stored.push((epoch, seq, bytes.into()));
                200
            };
            match last {
                Some(e) if epoch < e => 403,
                Some(e) if epoch == e => match mine.iter().find(|b| b.1 == seq) {
                    Some(b) if b.2 == bytes => 204,
                    Some(_) => 409,
                    None if seq == mine.len() as u64 => append(self),
                    None => 409,
                },
                _ if seq == 0 => append(self),
                _ => 400,
            }
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig { cases: 12, ..ProptestConfig::default() })]

        /// Why: producer dedup is batch identity (model `DurableProducers`): whatever a
        /// producer sends (retries of any batch, other bytes under a stored identity, an older
        /// or a newer epoch) through gateways restarted between requests, each request is
        /// answered as the reference says, and the stream holds exactly the reference's
        /// batches, each once, in order.
        #[test]
        fn producer_dedup_follows_the_batch_identity_rule(
            steps in proptest::collection::vec((0u64..2, 0u64..4, 0usize..2, any::<bool>()), 1..14),
        ) {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async {
                let (node, _n) = node().await;
                let mut gw = door(node, |_| {}).await;
                let s = "/v1/stream/model";
                assert_eq!(ask(gw.1, "PUT", s, TEXT, "").await.status, 201);
                let mut r = Reference::default();
                for (epoch, seq, bytes, restart) in steps {
                    if restart {
                        gw = door(node, |_| {}).await;
                    }
                    let body = ["x", "y"][bytes];
                    let want = r.answer(epoch, seq, body);
                    let got = ask(gw.1, "POST", s, &producing("p", epoch, seq), body).await;
                    assert_eq!(got.status, want, "{epoch}:{seq} {body} {got:?}");
                }
                let all: String = r.stored.iter().map(|b| b.2.as_str()).collect();
                assert_eq!(ask(gw.1, "GET", s, "", "").await.body, all);
            });
        }

        /// Why: the promise of `Stream-Up-To-Date` (model invariant `FreshTail`), whichever of
        /// two gateways each request goes through: a read that says it, or a kept answer that
        /// said it and is not modified (304), holds every write acknowledged before it, of the
        /// name's incarnation there is.
        #[test]
        fn a_read_that_says_up_to_date_is(
            steps in proptest::collection::vec((0usize..2, 0u8..8), 1..24),
        ) {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async {
                let (node, _n) = node().await;
                let ((a, a_at), (b, b_at)) = (door(node, |_| {}).await, door(node, |_| {}).await);
                let gws = [a_at, b_at];
                let held = [a, b].map(|h| h.part::<Durable>().streams.held("acme/fresh", 9));
                let s = "/v1/stream/fresh";
                let tail = |g: &Got| g.h("stream-next-offset").unwrap().to_string();
                let mut end = tail(&ask(gws[0], "PUT", s, TEXT, "").await);
                let (mut all, mut kept) = (String::new(), [None::<Got>, None]);
                for (i, (g, step)) in steps.into_iter().enumerate() {
                    match step {
                        0..=2 => {
                            let m = (b'a' + i as u8) as char;
                            let got = ask(gws[g], "POST", s, TEXT, &m.to_string()).await;
                            assert_eq!(got.status, 204, "{got:?}");
                            end = tail(&got);
                            all.push(m);
                        }
                        3 => {
                            assert_eq!(ask(gws[g], "DELETE", s, "", "").await.status, 204);
                            let made = ask(gws[g], "PUT", s, TEXT, "").await;
                            assert_eq!(made.status, 201, "{made:?}");
                            (end, all) = (tail(&made), String::new());
                        }
                        _ => {
                            // (each may take the stream over: no `REFRESH` to wait out)
                            *held[g].retaken.lock() = None;
                            let tag = kept[g].as_ref().and_then(|k| k.h("etag"));
                            let more = tag.map(|t| format!("if-none-match: {t}\r\n"));
                            let got = ask_as(gws[g], "reader", "GET", s, &more.unwrap_or_default(), "").await;
                            if got.status != 304 {
                                kept[g] = Some(got);
                            }
                            let got = kept[g].as_ref().unwrap();
                            assert_eq!(got.status, 200, "{got:?}");
                            assert_eq!(got.h("stream-up-to-date"), Some("true"));
                            assert_eq!((&tail(got), &got.body), (&end, &all));
                        }
                    }
                }
            });
        }
    }

    /// Why: with `forward_tokens` a Durable Streams request reaches the nodes with the token its
    /// client presented, so the nodes hold the tenant to their own scope of it (hostile: a token
    /// the nodes scope tighter than the gateway does creates nothing outside it), and a reader's
    /// request, which may take the stream over to answer, is the door's own.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_forwarded_token_creates_appends_reads_and_deletes_only_where_the_nodes_let_it() {
        let tokens = serde_json::json!([{"token": "acme", "prefixes": ["acme/a/"]}]);
        let node = one_node()
            .set("tokens", tokens)
            .set("peer_token", "peers")
            .start()
            .await;
        let (nodes, seen) = leader0_gateway::testkit::seen_by(node.addr()).await;
        let cfg = serde_json::json!({
            "nodes": [nodes], "node_token": "tok", "forward_tokens": true,
            "tokens": [{"token": "acme", "prefixes": ["acme/"]},
                       {"token": "reader", "prefixes": ["acme/"], "write": false}],
        });
        let cfg = serde_json::from_value(cfg).unwrap();
        let open = async || {
            let (http, _) = leader0_gateway::testkit::open_counted(&cfg, PRODUCTS).unwrap();
            let at = http.spawn_listener("127.0.0.1:0".parse().unwrap()).await;
            (http, at.unwrap())
        };
        let ((_http, at), (_other, fresh)) = (open().await, open().await);
        let text = "content-type: text/plain\r\n";
        let ok = |g: &Got| g.status / 100 == 2;
        let put = ask(at, "PUT", "/v1/stream/a/x", text, "").await;
        assert!(ok(&put), "{put:?}");
        let post = ask(at, "POST", "/v1/stream/a/x", text, "one").await;
        assert!(ok(&post), "{post:?}");
        // (a door that holds nothing of the stream takes it over to answer: as itself, the
        // reader's token being none of the nodes')
        let read = ask_as(fresh, "reader", "GET", "/v1/stream/a/x?offset=-1", "", "").await;
        assert_eq!((read.status, &*read.body), (200, "one"));
        let delete = ask(at, "DELETE", "/v1/stream/a/x", "", "").await;
        assert!(ok(&delete), "{delete:?}");
        let other = ask(at, "PUT", "/v1/stream/b/x", text, "").await;
        assert!(
            !ok(&other),
            "a stream outside the nodes' scope of the token: {other:?}"
        );
        assert_eq!(
            *seen.lock().unwrap(),
            ["acme", "tok"].map(String::from).into_iter().collect()
        );
    }

    /// Why: a stream a reader's request took over, as the door's own, is the door's until a
    /// writer's: with `forward_tokens` a tenant's appends to it reach the nodes with the
    /// tenant's token, so the nodes count and limit the tenant whoever came first, and never
    /// the door for it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_writer_after_a_reader_reaches_the_nodes_with_its_own_token() {
        let tokens = serde_json::json!([{"token": "acme", "prefixes": ["acme/"]}]);
        let node = one_node()
            .set("tokens", tokens)
            .set("peer_token", "peers")
            .start()
            .await;
        let (nodes, _, sent) = leader0_gateway::testkit::sent_by(node.addr()).await;
        let cfg = serde_json::json!({
            "nodes": [nodes], "node_token": "tok", "forward_tokens": true,
            "tokens": [{"token": "acme", "prefixes": ["acme/"]},
                       {"token": "reader", "prefixes": ["acme/"], "write": false}],
        });
        let cfg = serde_json::from_value(cfg).unwrap();
        let open = async || {
            let (http, _) = leader0_gateway::testkit::open_counted(&cfg, PRODUCTS).unwrap();
            let at = http.spawn_listener("127.0.0.1:0".parse().unwrap()).await;
            (http, at.unwrap())
        };
        let ((_http, at), (_other, fresh)) = (open().await, open().await);
        let text = "content-type: text/plain\r\n";
        let put = ask(at, "PUT", "/v1/stream/x", text, "").await;
        assert_eq!(put.status / 100, 2, "{put:?}");
        let read = ask_as(fresh, "reader", "GET", "/v1/stream/x?offset=-1", "", "").await;
        assert_eq!(read.status, 200, "{read:?}");
        let of = |t: &str| sent.lock().unwrap().get(t).copied().unwrap_or(0);
        let before = (of("acme"), of("tok"));
        // (bytes that do not compress, as the client may before it sends them)
        let body: String = (0..1024)
            .map(|_| format!("{:016x}", rand::random::<u64>()))
            .collect();
        let post = ask(fresh, "POST", "/v1/stream/x", text, &body).await;
        assert_eq!(post.status / 100, 2, "{post:?}");
        let (acme, tok) = (of("acme") - before.0, of("tok") - before.1);
        assert!(
            acme > 16 << 10 && tok < 16 << 10,
            "acme sent {acme}, the door {tok}"
        );
        let read = ask_as(fresh, "reader", "GET", "/v1/stream/x?offset=-1", "", "").await;
        assert_eq!((read.status, read.body.len()), (200, body.len()));
    }
}
