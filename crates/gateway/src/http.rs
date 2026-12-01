//! The HTTP door (see the crate's header for the requests).
//!
//! - **The gateway is the writer** of a stream appended to over HTTP: one `Producer` a stream
//!   (`Http::writer`), context extents on, a writer log named after this gateway process. A
//!   stream's appends through one gateway go one at a time, in the order they arrive; through
//!   two gateways they are two writer logs, each with its own arena.
//! - **An append is stored at least once.** The client has no identity to retry under: one
//!   whose answer was lost and who sends the event again stores it twice. The SDK's producer
//!   is the exactly-once path.
//! - **Unless the client encoded it.** A client with the codec (`Content-Type: EXTENTS`) is
//!   its own writer log's encoder, and names each event's batch in its `Idempotency-Key`
//!   (`<writer>:<epoch>:<seq>`). The door checks the bytes (`extents::check`) and sends them
//!   as that batch, a function of the request alone: a retry through any gateway, a
//!   restarted one too, is a duplicate (spec/client/Door.tla). The answer's `next_seq` is
//!   the key of the log's next event. A 409 says the key names other bytes: nothing of the
//!   request is stored, and the event goes again in a new writer log, from a reset.
//! - **A position is a page's.** A read answers with the position after the events it gave,
//!   and a tail sends each read as one message whose id is that position, so a client that
//!   reconnects with `Last-Event-ID` gets the next message and none again.
//! - **Or the client owns the stream** (`Http::claim`, `Http::owned_append`): the door takes
//!   it over on the client's behalf and holds the owner under its epoch (`Owners`); an append
//!   of an epoch it does not hold is refused, never served by an owner rebuilt
//!   (docs/OWNED-AND-FORKS.md, O2).
//! - **Every stream here is an extents stream.** A reader gets an error for a stream that was
//!   written without the mode (by an SDK that did not set it).
use crate::Config;
use crate::frames::Shared;
use crate::usage::{Counts, LEDGER, Record, Stored, Usage, ledger};
use anyhow::Result;
use base64::Engine;
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use bytes::Bytes;
use http_body_util::combinators::BoxBody;
use http_body_util::{BodyExt, Full, StreamBody};
use hyper::body::{Frame, Incoming};
use hyper::header::{AUTHORIZATION, CONTENT_LENGTH, CONTENT_TYPE};
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::{TokioIo, TokioTimer};
use precog_client::owned::Owner;
use precog_client::{Client, Consumer, Cursor, Event, Producer};
use precog_node::client::Refused;
use precog_node::node::{TokenConfig, constant_time_eq};
use precog_node::proto::{OWNER, Refused as OwnerRefused, WireCursor};
use precog_node::rpc::Meter;
use precog_node::store::{cursor_from_wire, cursor_to_wire};
use std::collections::HashMap;
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::sync::Semaphore;

type Body = BoxBody<Bytes, Infallible>;

/// Most bytes of one event appended over HTTP. A larger one is the SDK's (it sends an event
/// in chunks as it reads it; here the whole body is held while it is encoded).
pub const MAX_EVENT: usize = 64 << 20;
/// The content type of an append whose body is an event the client encoded
/// (`precog_client::extents::Encoder::encode`), sent with its `Idempotency-Key`.
pub const EXTENTS: &str = "application/x-precog-extents";
/// Bytes of stored batches a read looks at by default, and at most. What a page holds is
/// bounded apart from it: the events of a read rebuild to about
/// `precog_client::POLL_REBUILT_BYTES` at most (and one event whatever its size), and the
/// page's position is after the last of them.
const READ_BYTES: u32 = 1 << 20;
const MAX_READ_BYTES: u32 = 8 << 20;
/// Most bytes of a stream's name: what the nodes store (a longer one could be routed and
/// never appended to).
const MAX_NAME: usize = precog_node::proto::MAX_NAME;
/// Tails open at once: each holds its stream's arena while it follows it. (Eight tenants at
/// `TENANT_TAILS` fill the door.)
const MAX_TAILS: usize = 1024;
/// Tails a tenant's token has open at once: no tenant holds all of the door's.
pub const TENANT_TAILS: usize = 128;
/// A tail with nothing to send says so this often, so that a dead connection is noticed.
const KEEP_ALIVE: Duration = Duration::from_secs(15);

/// What a request asks for.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Route {
    List,
    Usage,
    Append(String),
    Read(String),
    Tail(String),
    Delete(String),
    /// `POST /v1/streams/<s>/claim`: the gateway takes the stream over as its owner.
    Claim(String),
}

/// `%XX` decoded; None if it is not UTF-8 or a `%` is not followed by two hex digits.
pub fn percent_decode(s: &str) -> Option<String> {
    let (b, mut out, mut i) = (s.as_bytes(), Vec::with_capacity(s.len()), 0);
    while i < b.len() {
        if b[i] == b'%' {
            let hex = std::str::from_utf8(b.get(i + 1..i + 3)?).ok()?;
            out.push(u8::from_str_radix(hex, 16).ok()?);
            i += 3;
        } else {
            out.push(b[i]);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
}

/// A stream's name as it goes into a path: `/` stays, since a name is a path under its
/// tenant's prefix.
pub fn percent_encode(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for &b in s.as_bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' | b'/' => {
                out.push(b as char)
            }
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

/// A name a stream may have here: 1 to `MAX_NAME` bytes, none of them NUL, and not one of
/// the nodes' own.
fn named(stream: String) -> Option<String> {
    let ok = !stream.is_empty() && stream.len() <= MAX_NAME && !stream.contains('\0');
    (ok && !stream.starts_with("__") && !stream.starts_with(LEDGER)).then_some(stream)
}

/// The route of a method and a path (no query), for every request that needs a tenant's
/// token (`/health` does not, and is answered before). A stream's name is everything between
/// `/v1/streams/` and the last segment, which says what is asked of it; a name that ends in
/// `/events`, `/tail` or `/claim` cannot be deleted through this door.
pub fn route(method: &Method, path: &str) -> Option<Route> {
    if path == "/v1/streams" {
        return (method == Method::GET).then_some(Route::List);
    }
    if path == "/v1/usage" {
        return (method == Method::GET).then_some(Route::Usage);
    }
    let rest = path.strip_prefix("/v1/streams/")?;
    let stream = |suffix: &str| named(percent_decode(rest.strip_suffix(suffix)?)?);
    match *method {
        Method::POST => {
            (stream("/events").map(Route::Append)).or(stream("/claim").map(Route::Claim))
        }
        Method::GET => (stream("/events").map(Route::Read)).or(stream("/tail").map(Route::Tail)),
        Method::DELETE => named(percent_decode(rest)?).map(Route::Delete),
        _ => None,
    }
}

/// An idempotency key, `<writer>:<epoch>:<seq>`: the batch identity of an event a client
/// encoded (its writer log and the event's first sequence number). None: not one.
pub fn idempotency_key(key: &str) -> Option<(String, u64, u64)> {
    let mut parts = key.rsplitn(3, ':');
    let (seq, epoch) = (parts.next()?.parse().ok()?, parts.next()?.parse().ok()?);
    let writer = parts
        .next()
        .filter(|w| !w.is_empty() && w.len() <= MAX_NAME)?;
    Some((writer.into(), epoch, seq))
}

/// A query string's parameters; None if one does not decode.
pub fn params(query: &str) -> Option<HashMap<String, String>> {
    let mut out = HashMap::new();
    for pair in query.split('&').filter(|p| !p.is_empty()) {
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        out.insert(percent_decode(k)?, percent_decode(&v.replace('+', " "))?);
    }
    Some(out)
}

/// A position as a client holds it: opaque to it, and safe in a URL and in an SSE id.
pub fn cursor_token(cursor: &Cursor, stream: &str) -> String {
    let wire = cursor_to_wire(cursor, stream);
    URL_SAFE_NO_PAD.encode(serde_json::to_vec(&wire).expect("a cursor is JSON"))
}

/// The longest position token taken: a cursor of `MAX_CURSOR_LOGS` writer logs of names of
/// about 30 bytes (each log about 60 bytes of token), and within what a request's line or
/// header may hold (hyper's buffer, about 400 KiB).
pub const MAX_CURSOR_BYTES: usize = 256 << 10;

/// The position a token stands for (empty: the stream's start), or why it is none: not a
/// token this door gave, or over what a node takes (`MAX_CURSOR_LOGS` logs) or this door
/// does (`MAX_CURSOR_BYTES`). Refused here, nothing is sent to the nodes for it.
pub fn parse_cursor(token: &str, stream: &str) -> Result<Cursor, String> {
    use precog_node::proto::MAX_CURSOR_LOGS;
    if token.is_empty() {
        return Ok(Cursor::new());
    }
    if token.len() > MAX_CURSOR_BYTES {
        return Err(format!("a position is at most {MAX_CURSOR_BYTES} bytes"));
    }
    let not = || "not a position this service gave".to_string();
    let raw = URL_SAFE_NO_PAD.decode(token).map_err(|_| not())?;
    let wire: WireCursor = serde_json::from_slice(&raw).map_err(|_| not())?;
    if wire.len() > MAX_CURSOR_LOGS {
        return Err(format!(
            "a position names at most {MAX_CURSOR_LOGS} writer logs, this one {}: read on \
             from a position given since",
            wire.len()
        ));
    }
    Ok(cursor_from_wire(wire, stream))
}

/// An event as JSON: its body as `text` when it is UTF-8 (a model request is: escaping it
/// costs a few percent where base64 costs a third), else as `base64`.
pub fn event_json(e: &Event) -> serde_json::Value {
    let mut v = serde_json::json!({
        "writer": e.writer, "epoch": e.epoch, "seq": e.seq, "time_us": e.event_time_us,
    });
    match std::str::from_utf8(&e.payload) {
        Ok(text) => v["text"] = text.into(),
        Err(_) => v["base64"] = STANDARD.encode(&e.payload).into(),
    }
    v
}

/// The body of an event as `event_json` wrote it.
pub fn event_body(v: &serde_json::Value) -> Option<Vec<u8>> {
    match v.get("text").and_then(|t| t.as_str()) {
        Some(text) => Some(text.as_bytes().to_vec()),
        None => STANDARD.decode(v.get("base64")?.as_str()?).ok(),
    }
}

/// A request refused: the status and the body, `{"error", "code", ...}` (`refusal_body`, or
/// a code of its own where a status has several: 409 is `conflict`, `fenced`, `reclaim` or
/// `seq_mismatch`).
#[derive(Debug)]
struct Refusal(StatusCode, serde_json::Value);

fn refuse<T>(status: StatusCode, why: impl Into<String>) -> Result<T, Refusal> {
    Err(Refusal(status, refusal_body(status, &why.into())))
}

/// A refusal with its own code, and what else its body says (an object, or null).
fn refuse_as(
    status: StatusCode,
    code: &'static str,
    why: impl Into<String>,
    more: serde_json::Value,
) -> Refusal {
    let mut body = serde_json::json!({ "error": why.into(), "code": code });
    if let serde_json::Value::Object(more) = more {
        body.as_object_mut().expect("an object").extend(more);
    }
    Refusal(status, body)
}

/// The machine-readable `code` of an error body, beside its `error` text (which is for
/// people and may change): a client branches on the code.
pub mod code {
    pub const BAD_REQUEST: &str = "bad_request";
    pub const UNAUTHORIZED: &str = "unauthorized";
    pub const FORBIDDEN: &str = "forbidden";
    pub const NOT_FOUND: &str = "not_found";
    pub const TIMEOUT: &str = "timeout";
    /// An `Idempotency-Key` that names other bytes, or a log the stream takes no more of.
    pub const CONFLICT: &str = "conflict";
    pub const LENGTH_REQUIRED: &str = "length_required";
    pub const TOO_LARGE: &str = "too_large";
    pub const RATE_LIMITED: &str = "rate_limited";
    pub const BAD_GATEWAY: &str = "bad_gateway";
    pub const UNAVAILABLE: &str = "unavailable";
    /// 507: the tenant is at its quota of bytes or streams.
    pub const QUOTA: &str = "quota";
    /// A status this door does not answer with.
    pub const ERROR: &str = "error";
    // The owner routes' (docs/OWNED-AND-FORKS.md, decision 1):
    /// 409: an owner's epoch below the stream's fence (beside `epoch`, the newer owner's).
    pub const FENCED: &str = "fenced";
    /// 404: the stream was deleted (beside `deleted_below`).
    pub const DELETED: &str = "deleted";
    /// 409: this gateway holds no owner of the epoch; claim again.
    pub const RECLAIM: &str = "reclaim";
    /// 409: a `Precog-Expect-Seq` that is not the stream's next sequence number (beside
    /// `next_seq`).
    pub const SEQ_MISMATCH: &str = "seq_mismatch";
}

/// The code of a refusal with `status`: each status this door answers with is one rule.
fn code_of(status: StatusCode) -> &'static str {
    match status {
        StatusCode::BAD_REQUEST => code::BAD_REQUEST,
        StatusCode::UNAUTHORIZED => code::UNAUTHORIZED,
        StatusCode::FORBIDDEN => code::FORBIDDEN,
        StatusCode::NOT_FOUND => code::NOT_FOUND,
        StatusCode::REQUEST_TIMEOUT => code::TIMEOUT,
        StatusCode::CONFLICT => code::CONFLICT,
        StatusCode::LENGTH_REQUIRED => code::LENGTH_REQUIRED,
        StatusCode::PAYLOAD_TOO_LARGE => code::TOO_LARGE,
        StatusCode::TOO_MANY_REQUESTS => code::RATE_LIMITED,
        StatusCode::BAD_GATEWAY => code::BAD_GATEWAY,
        StatusCode::SERVICE_UNAVAILABLE => code::UNAVAILABLE,
        StatusCode::INSUFFICIENT_STORAGE => code::QUOTA,
        _ => code::ERROR,
    }
}

/// What a refusal answers with: `{"error": why, "code": ...}`.
fn refusal_body(status: StatusCode, why: &str) -> serde_json::Value {
    serde_json::json!({ "error": why, "code": code_of(status) })
}

fn json(status: StatusCode, v: serde_json::Value) -> Response<Body> {
    let body = Full::new(Bytes::from(v.to_string())).boxed();
    let mut r = Response::new(body);
    *r.status_mut() = status;
    (r.headers_mut()).insert(CONTENT_TYPE, "application/json".parse().expect("a header"));
    r
}

/// 409 `fenced`: an owner of epoch `newer` took the stream over.
fn fenced(newer: u64) -> Refusal {
    let why = format!("fenced: an owner of epoch {newer} took the stream over");
    refuse_as(
        StatusCode::CONFLICT,
        code::FENCED,
        why,
        serde_json::json!({ "epoch": newer }),
    )
}

/// What a claim counts as of its tenant's append rate: a promise and an owner's log on
/// every node of the stream, and a durable copy record.
/// ponytail: a fixed price; the nodes' own cost of a takeover if tenants claim at a rate.
const CLAIM_BYTES: u64 = 64 << 10;

/// 409 `reclaim`: this door holds no owner of the epoch that can append; claim again.
fn reclaim() -> Refusal {
    let why = "this gateway holds no owner of the stream at that epoch: claim it again";
    refuse_as(
        StatusCode::CONFLICT,
        code::RECLAIM,
        why,
        serde_json::Value::Null,
    )
}

/// What an owner's refusal answers with (`Owner::takeover`, `Owner::append`): a newer owner's
/// fence 409 `fenced`, a delete 404 `deleted`, anything else 503.
fn owner_refusal(e: &anyhow::Error) -> Refusal {
    match e.downcast_ref::<OwnerRefused>() {
        Some(OwnerRefused::Fenced(newer)) => fenced(*newer),
        Some(OwnerRefused::Deleted(floor)) => refuse_as(
            StatusCode::NOT_FOUND,
            code::DELETED,
            format!("{e:#}"),
            serde_json::json!({ "deleted_below": floor }),
        ),
        _ => Refusal(
            StatusCode::SERVICE_UNAVAILABLE,
            refusal_body(StatusCode::SERVICE_UNAVAILABLE, &format!("{e:#}")),
        ),
    }
}

/// The owners this door holds (docs/OWNED-AND-FORKS.md, decision 3 and O2): a stream's, of
/// its newest claim through this door, under that claim's epoch. A request of another epoch
/// is never served by it (model rule `epoch_key`, `MC_owned_gateway_stream_key`), nor by an
/// owner rebuilt at its epoch (O2, `MC_owned_resume`): below the epoch held it is `fenced`,
/// else `reclaim` (`MC_owned_reclaim`).
struct Owners<T> {
    held: HashMap<String, Entry<T>>,
    uses: u64,
    /// The owners a tenant holds at most (`Config::open_streams`); with the streams whose
    /// newest epoch it keeps with no owner, twice that.
    most: usize,
}

/// A stream's newest epoch here, the tenant that claimed it, its owner (None: it failed or
/// was put out, and its client claims again), and when it was last used (a count of uses).
struct Entry<T> {
    tenant: String,
    epoch: u64,
    owner: Option<Pen<T>>,
    used: u64,
}

/// An owner a request holds while it appends.
type Pen<T> = Arc<tokio::sync::Mutex<T>>;

/// What an owned request finds (`Owners::get`).
enum Found<T> {
    Held(Pen<T>),
    /// A newer epoch's.
    Fenced(u64),
    Reclaim,
}

impl<T> Owners<T> {
    fn new(most: usize) -> Owners<T> {
        Owners {
            held: HashMap::new(),
            uses: 0,
            most,
        }
    }

    /// The stream of `tenant`'s used longest ago that `pick` takes, if any.
    fn oldest(&self, tenant: &str, pick: impl Fn(&Entry<T>) -> bool) -> Option<String> {
        (self.held.iter())
            .filter(|(_, e)| e.tenant == tenant && pick(e))
            .min_by_key(|(_, e)| e.used)
            .map(|(s, _)| s.clone())
    }

    /// Holds `owner`, of `tenant`'s claim of `stream` at `epoch`; Err: a newer epoch's is
    /// known (the claim is superseded). Past `most` owners of the tenant's, its one used
    /// longest ago that no request holds is put out (its client claims again), and its epoch
    /// kept, so that a client it superseded is still fenced; past `2 * most` streams of the
    /// tenant's, the epoch with no owner used longest ago is forgotten. One tenant's claims put out none of another's.
    /// ponytail: looks at every stream for the one to put out; an order by last use per
    /// tenant if claims churn at the limit.
    fn claimed(&mut self, tenant: &str, stream: &str, epoch: u64, owner: T) -> Result<(), u64> {
        if let Some(e) = self.held.get(stream).filter(|e| e.epoch > epoch) {
            return Err(e.epoch);
        }
        self.uses += 1;
        let other = |e: &Entry<T>| e.owner.is_some();
        let live = (self.held.iter())
            .filter(|(s, e)| e.tenant == tenant && other(e) && *s != stream)
            .count();
        if live >= self.most {
            let idle = |e: &Entry<T>| e.owner.as_ref().is_some_and(|o| Arc::strong_count(o) == 1);
            if let Some(s) = self.oldest(tenant, idle).filter(|s| s != stream) {
                self.held.get_mut(&s).expect("held").owner = None;
            }
        }
        let all = (self.held.iter())
            .filter(|(s, e)| e.tenant == tenant && *s != stream)
            .count();
        if all >= 2 * self.most
            && let Some(s) = self.oldest(tenant, |e| e.owner.is_none())
        {
            self.held.remove(&s);
        }
        let entry = Entry {
            tenant: tenant.into(),
            epoch,
            owner: Some(Arc::new(tokio::sync::Mutex::new(owner))),
            used: self.uses,
        };
        self.held.insert(stream.into(), entry);
        Ok(())
    }

    fn get(&mut self, stream: &str, epoch: u64) -> Found<T> {
        self.uses += 1;
        match self.held.get_mut(stream) {
            Some(e) if e.epoch > epoch => Found::Fenced(e.epoch),
            Some(e) if e.epoch == epoch && e.owner.is_some() => {
                e.used = self.uses;
                Found::Held(e.owner.clone().expect("an owner"))
            }
            _ => Found::Reclaim,
        }
    }

    /// The owner of `stream` at `epoch` failed: its client claims again. `fence`: the epoch
    /// the nodes said fences it (its own if they did not), which the epochs below are fenced by.
    fn failed(&mut self, stream: &str, epoch: u64, fence: u64) {
        if let Some(e) = self.held.get_mut(stream).filter(|e| e.epoch == epoch) {
            (e.epoch, e.owner) = (fence.max(epoch), None);
        }
    }
}

/// The most bytes of one owner's event to `stream`: one batch, in a `Control::Own` a node
/// takes (one frame, `MAX_FRAME_BYTES`), where a batch is JSON numbers, up to four bytes a
/// byte, and a MiB is left for the rest of the request (its runs).
/// ponytail: about 3.75 MiB; a binary frame for an owner's batch (`Control::Own`) if larger
/// events are wanted.
fn most_owned(stream: &str) -> usize {
    use precog_node::proto::MAX_FRAME_BYTES;
    (MAX_FRAME_BYTES - (1 << 20)) / 4 - 44 - stream.len() - OWNER.len()
}

/// An owner this door holds, and the sequence number its epoch's log starts at.
struct Held {
    owner: Owner,
    start: u64,
}

struct Writer {
    producer: Producer,
    /// On tokio's clock, as the door's look at idle writers (`spawn_listener`) is.
    used: tokio::time::Instant,
    /// What the producer held when it was last counted (`Producer::extent_bytes`), and the
    /// door's total it is counted in (`Http::held`): taken off when the writer goes.
    bytes: usize,
    held: Arc<AtomicUsize>,
}

impl Writer {
    /// Counts what the producer holds now in the door's total.
    fn count(&mut self) {
        let now = self.producer.extent_bytes();
        self.held.fetch_add(now, Ordering::Relaxed);
        self.held.fetch_sub(self.bytes, Ordering::Relaxed);
        self.bytes = now;
    }
}

impl Drop for Writer {
    fn drop(&mut self) {
        self.held.fetch_sub(self.bytes, Ordering::Relaxed);
    }
}

/// Who a request is from: the holder of one of the config's tokens, or of a key the control
/// plane issued, as the nodes say it is now (`Http::tenant`).
struct Tenant {
    cfg: TokenConfig,
    limit: Option<Arc<crate::frames::Rated>>,
    /// Its ledger's (`Http::ledger`).
    counts: Arc<Counts>,
    /// Its key, if it came with one: a tail asks about it again as it goes.
    key: Option<String>,
    /// What it may store (a key's class says; a config's token has none).
    quota: crate::frames::Quota,
    /// `TENANT_TAILS`: a token's own, or the one of a key's tenant (its ledger's).
    tails: Arc<Semaphore>,
}

/// A tenant's usage on its way to its ledger: the tenant is its token's first prefix, and
/// the tokens that share it are one tenant.
struct Ledger {
    prefix: String,
    counts: Arc<Counts>,
    /// The tails of the tenant's keys (`TENANT_TAILS` over all of them).
    tails: Arc<Semaphore>,
    /// The ledger's writer (None: its next record starts a new writer log), and the end of
    /// the last interval recorded or lost.
    writer: tokio::sync::Mutex<(Option<Producer>, u64)>,
}

pub struct Http {
    client: Client,
    tenants: Vec<Arc<Tenant>>,
    /// The keys and the tokens' limiters, as the frames door holds them too.
    pub shared: Shared,
    /// The bytes of requests held (the frames door holds its own: `Shared`).
    admitted: Meter,
    /// A ledger a tenant seen here: the config's from the start, a key's when it first comes.
    ledgers: parking_lot::Mutex<Vec<Arc<Ledger>>>,
    /// The owners of the streams claimed through this door.
    owners: parking_lot::Mutex<Owners<Held>>,
    /// The sessions this door writes: a producer each, with the stream's arena.
    writers: parking_lot::Mutex<HashMap<String, Arc<tokio::sync::Mutex<Writer>>>>,
    open_streams: usize,
    /// The bytes the writers hold together, and the most they may (`Config::writers_bytes`).
    held: Arc<AtomicUsize>,
    writers_bytes: usize,
    /// `Config::writer_idle_ms`.
    writer_idle: Duration,
    /// This process as a writer: two gateways are two writers of a stream.
    writer: String,
    /// `Config::body_timeout_ms`.
    body_timeout: Duration,
    tails: Arc<Semaphore>,
    conns: Arc<Semaphore>,
    tls: Option<precog_node::node::TlsConfig>,
    /// `KEEP_ALIVE` (a field for its test, which does not wait that long).
    pub keep_alive: Duration,
}

/// The frames door meters to the same ledgers (`Gateway::open_with`): one a tenant.
impl crate::frames::Ledgers for Http {
    fn metered(&self, prefix: &str) -> Arc<Counts> {
        self.ledger(prefix).0
    }
}

impl Http {
    pub fn open(cfg: &Config) -> Result<Arc<Http>> {
        let timeout = Duration::from_millis(cfg.rpc_timeout_ms);
        let mut client = Client::connect_with_timeout(&cfg.nodes, &cfg.node_token, timeout)?;
        client.set_append_deadline(Duration::from_millis(cfg.append_deadline_ms))?;
        // (a gateway's own writer: no two gateways, and no two starts of one, share it)
        let nonce: u64 = rand::random();
        let mut door = Http {
            shared: Shared::new(client.mesh().clone(), &cfg.tokens),
            admitted: Meter::new(cfg.inflight_bytes),
            client,
            tenants: vec![],
            ledgers: Default::default(),
            writers: Default::default(),
            owners: parking_lot::Mutex::new(Owners::new(cfg.open_streams.max(1))),
            open_streams: cfg.open_streams.max(1),
            held: Default::default(),
            writers_bytes: cfg.writers_bytes,
            writer_idle: Duration::from_millis(cfg.writer_idle_ms.max(1)),
            writer: format!("http-{nonce:016x}"),
            body_timeout: Duration::from_millis(cfg.body_timeout_ms.max(1)),
            tails: Arc::new(Semaphore::new(MAX_TAILS)),
            conns: Arc::new(Semaphore::new(crate::frames::MAX_CONNS)),
            tls: cfg.tls.clone(),
            keep_alive: KEEP_ALIVE,
        };
        for (t, limit) in cfg.tokens.iter().zip(door.shared.limits.clone()) {
            let tenant = Tenant {
                cfg: t.clone(),
                limit,
                counts: door.ledger(t.prefixes.first().map_or("", String::as_str)).0,
                key: None,
                quota: Default::default(),
                tails: Arc::new(Semaphore::new(TENANT_TAILS)),
            };
            door.tenants.push(Arc::new(tenant));
        }
        Ok(Arc::new(door))
    }

    /// The counts of the ledger of the tenant under `prefix`, and the tails of its keys: a
    /// new ledger the first time.
    fn ledger(&self, prefix: &str) -> (Arc<Counts>, Arc<Semaphore>) {
        let mut ledgers = self.ledgers.lock();
        if let Some(l) = ledgers.iter().find(|l| l.prefix == prefix) {
            return (l.counts.clone(), l.tails.clone());
        }
        let new = Ledger {
            prefix: prefix.into(),
            counts: Arc::default(),
            tails: Arc::new(Semaphore::new(TENANT_TAILS)),
            writer: tokio::sync::Mutex::new((None, precog_client::now_ms())),
        };
        ledgers.push(Arc::new(new));
        let l = &ledgers[ledgers.len() - 1];
        (l.counts.clone(), l.tails.clone())
    }

    /// Listens at `at`, and returns where (the config may ask for port 0).
    pub async fn spawn_listener(self: &Arc<Self>, at: SocketAddr) -> Result<SocketAddr> {
        let l = tokio::net::TcpListener::bind(at).await?;
        let at = l.local_addr()?;
        let tls = match &self.tls {
            Some(t) => Some(precog_node::transport::acceptor(&t.cert, &t.key)?),
            None => None,
        };
        tracing::info!("gateway's HTTP door listening on {at}");
        // writers idle past `writer_idle` let go of their arenas
        let door = Arc::downgrade(self);
        let every = self.writer_idle / 2;
        tokio::spawn(async move {
            while let Some(door) = door.upgrade() {
                door.park_idle();
                drop(door);
                tokio::time::sleep(every.max(Duration::from_millis(10))).await;
            }
        });
        let door = self.clone();
        tokio::spawn(async move {
            // (past the limit a connection waits to be accepted, and holds nothing here)
            while let Ok(permit) = door.conns.clone().acquire_owned().await {
                let s = crate::frames::accepted(&l).await;
                let _ = s.set_nodelay(true);
                let (door, tls) = (door.clone(), tls.clone());
                tokio::spawn(async move {
                    let svc = hyper::service::service_fn(move |req| {
                        let door = door.clone();
                        async move { Ok::<_, Infallible>(door.handle(req).await) }
                    });
                    let mut http = hyper::server::conn::http1::Builder::new();
                    // (a client that never sends its request does not keep the task)
                    http.timer(TokioTimer::new())
                        .header_read_timeout(Duration::from_secs(10));
                    let served = match tls {
                        None => http.serve_connection(TokioIo::new(s), svc).await,
                        Some(tls) => {
                            let hello = tokio::time::timeout(Duration::from_secs(5), tls.accept(s));
                            let Ok(Ok(s)) = hello.await else { return };
                            http.serve_connection(TokioIo::new(s), svc).await
                        }
                    };
                    if let Err(e) = served {
                        tracing::debug!("http connection: {e}");
                    }
                    drop(permit);
                });
            }
        });
        Ok(at)
    }

    /// The tenant a request's bearer token names: every token of the config is compared,
    /// each to its end; a token that is none of them and is shaped as a key is its tenant's
    /// if the nodes take the key now (`Keys`: asked again every `KEY_TTL`). 401: no tenant's.
    /// 503: a key, and no node to say whether it is good.
    async fn tenant(&self, req: &Request<Incoming>) -> Result<Arc<Tenant>, Refusal> {
        let given = req.headers().get(AUTHORIZATION);
        let bearer = given.and_then(|g| g.to_str().ok()?.strip_prefix("Bearer "));
        let unknown = || {
            refuse(
                StatusCode::UNAUTHORIZED,
                "a tenant's token: Authorization: Bearer",
            )
        };
        let Some(token) = bearer else {
            return unknown();
        };
        let mut found = None;
        for t in &self.tenants {
            if constant_time_eq(token.as_bytes(), t.cfg.token.as_bytes()) {
                found = Some(t.clone());
            }
        }
        if let Some(t) = found {
            return Ok(t);
        }
        match self.shared.keys.tenant(token).await {
            Ok(Some((cfg, limit, quota))) => {
                let ((counts, tails), key) = (self.ledger(&cfg.prefixes[0]), Some(token.into()));
                Ok(Arc::new(Tenant {
                    cfg,
                    limit,
                    counts,
                    key,
                    quota,
                    tails,
                }))
            }
            Ok(None) => unknown(),
            Err(e) => refuse(StatusCode::SERVICE_UNAVAILABLE, format!("{e:#}")),
        }
    }

    async fn handle(self: Arc<Self>, req: Request<Incoming>) -> Response<Body> {
        match self.serve(req).await {
            Ok(r) => r,
            Err(Refusal(status, body)) => json(status, body),
        }
    }

    async fn serve(self: &Arc<Self>, req: Request<Incoming>) -> Result<Response<Body>, Refusal> {
        if req.method() == Method::GET && req.uri().path() == "/health" {
            return Ok(json(StatusCode::OK, serde_json::json!({ "ok": true })));
        }
        let Some(route) = route(req.method(), req.uri().path()) else {
            return refuse(StatusCode::NOT_FOUND, "no such request");
        };
        let tenant = &*self.tenant(&req).await?;
        let Some(q) = params(req.uri().query().unwrap_or("")) else {
            return refuse(StatusCode::BAD_REQUEST, "the query does not decode");
        };
        tenant.counts.requests.fetch_add(1, Ordering::Relaxed);
        let forbidden = |what: &str| refuse(StatusCode::FORBIDDEN, format!("forbidden: {what}"));
        match route {
            Route::Append(stream) => match tenant.cfg.writes(&stream) {
                true => self.append(tenant, &stream, req).await,
                false => forbidden(&stream),
            },
            Route::Claim(stream) => match tenant.cfg.writes(&stream) {
                true => self.claim(tenant, &stream).await,
                false => forbidden(&stream),
            },
            Route::Delete(stream) => {
                if !tenant.cfg.writes(&stream) {
                    return forbidden(&stream);
                }
                // (its writer's arena is of the deleted stream: the next append starts anew)
                self.writers.lock().remove(&stream);
                match self.client.delete(&stream).await {
                    Ok(epoch) => Ok(json(
                        StatusCode::OK,
                        serde_json::json!({ "deleted_below": epoch }),
                    )),
                    Err(e) => refuse(StatusCode::SERVICE_UNAVAILABLE, format!("{e:#}")),
                }
            }
            Route::Read(stream) | Route::Tail(stream) if !tenant.cfg.reads(&stream) => {
                forbidden(&stream)
            }
            Route::Read(stream) => {
                let mut c = self.reader(&stream, q.get("cursor").map_or("", String::as_str))?;
                let max = q.get("max_bytes").and_then(|m| m.parse().ok());
                let max = max.unwrap_or(READ_BYTES).clamp(1, MAX_READ_BYTES);
                match c.poll(max).await {
                    Ok(events) => {
                        crate::usage::read(&tenant.counts, &events);
                        Ok(json(StatusCode::OK, page(&events, &c, &stream)))
                    }
                    Err(e) => refuse(StatusCode::BAD_GATEWAY, format!("{e:#}")),
                }
            }
            Route::Tail(stream) => {
                // a client that reconnects says where it was in a header
                let last = req
                    .headers()
                    .get("last-event-id")
                    .and_then(|v| v.to_str().ok());
                let from = last.or(q.get("cursor").map(String::as_str)).unwrap_or("");
                let consumer = self.reader(&stream, from)?;
                // a place among the tenant's tails, and one among the door's
                let places = (
                    tenant.tails.clone().try_acquire_owned(),
                    self.tails.clone().try_acquire_owned(),
                );
                let (Ok(mine), Ok(all)) = places else {
                    return refuse(StatusCode::SERVICE_UNAVAILABLE, "too many tails open");
                };
                let permit = (mine, all);
                let tail = Tailing {
                    counts: tenant.counts.clone(),
                    key: tenant.key.clone(),
                    door: self.clone(),
                    consumer,
                    stream,
                    woke: false,
                    ended: false,
                    _permit: permit,
                };
                let frames = futures_util::stream::unfold(tail, |mut t| async move {
                    let chunk = t.next().await?;
                    Some((Ok::<_, Infallible>(Frame::data(Bytes::from(chunk))), t))
                });
                let mut r = Response::new(BodyExt::boxed(StreamBody::new(frames)));
                let h = r.headers_mut();
                h.insert(CONTENT_TYPE, "text/event-stream".parse().expect("a header"));
                h.insert("cache-control", "no-store".parse().expect("a header"));
                Ok(r)
            }
            Route::Usage => {
                // every record whose interval ends in [from_ms, to_ms)
                let at = |name: &str, or: u64| q.get(name).map_or(Some(or), |v| v.parse().ok());
                let (Some(from), Some(to)) = (at("from_ms", 0), at("to_ms", u64::MAX)) else {
                    return refuse(
                        StatusCode::BAD_REQUEST,
                        "from_ms and to_ms are milliseconds",
                    );
                };
                let prefix = tenant.cfg.prefixes.first().map_or("", String::as_str);
                match self.usage(prefix, from, to).await {
                    Ok(u) => Ok(json(StatusCode::OK, serde_json::json!(u))),
                    Err(e) => refuse(StatusCode::BAD_GATEWAY, format!("{e:#}")),
                }
            }
            Route::List => {
                // (a tenant of one prefix need not say it)
                let prefix = match (q.get("prefix"), &tenant.cfg.prefixes[..]) {
                    (Some(p), _) => p.clone(),
                    (None, [only]) => only.clone(),
                    (None, _) => return refuse(StatusCode::BAD_REQUEST, "which prefix"),
                };
                if !tenant.cfg.reads(&prefix) {
                    return forbidden(&prefix);
                }
                let after = q.get("after").map_or("", String::as_str);
                let limit = q.get("limit").and_then(|l| l.parse().ok()).unwrap_or(100);
                match self.client.streams_page(&prefix, after, limit).await {
                    Ok((streams, more)) => Ok(json(
                        StatusCode::OK,
                        serde_json::json!({ "streams": streams, "more": more }),
                    )),
                    Err(e) => refuse(StatusCode::SERVICE_UNAVAILABLE, format!("{e:#}")),
                }
            }
        }
    }

    /// Writes each tenant's usage since its last record to its ledger, as of `now_ms`; with
    /// `sample`, what the nodes say it stores too (`usage`). A record that could not be
    /// stored is not sent again: its interval is lost, which is in the tenant's favour, where
    /// a second record of it could be a second charge.
    pub async fn meter_once(&self, now_ms: u64, sample: bool) {
        let ledgers = self.ledgers.lock().clone();
        for l in &ledgers {
            let stored = match sample {
                true => Some(self.stored(&l.prefix).await),
                false => None,
            };
            let mut g = l.writer.lock().await;
            let from = std::mem::replace(&mut g.1, now_ms);
            let Some(record) = Record::take(&l.counts, from, now_ms, stored) else {
                continue;
            };
            let stream = ledger(&l.prefix);
            let p = (g.0).get_or_insert_with(|| self.client.producer(&stream, &self.writer));
            let json = serde_json::to_vec(&record).expect("a record is JSON");
            // (a record says its interval itself: its event time is not used)
            p.send(0, &[], &json);
            if let Err(e) = p.sync().await {
                tracing::warn!(
                    "usage of {:?} from {from} to {now_ms} is lost: {e:#}",
                    l.prefix
                );
                g.0 = None;
            }
        }
    }

    /// What the nodes say the streams under `prefix` hold, summed.
    async fn stored(&self, prefix: &str) -> Stored {
        let said = self.client.stored(prefix).await;
        let mut s = Stored {
            of: said.len() as u32,
            ..Default::default()
        };
        for (streams, bytes) in said.into_iter().flatten() {
            s.nodes += 1;
            s.bytes += bytes;
            // (a stream is on several nodes: the most that one node names)
            s.streams = s.streams.max(streams);
        }
        s
    }

    /// `meter_once` every `every`, with a sample of what is stored every `sample`.
    pub fn spawn_meter(self: &Arc<Self>, every: Duration, sample: Duration) {
        let door = self.clone();
        tokio::spawn(async move {
            let mut sampled = crate::clock::now();
            loop {
                tokio::time::sleep(every).await;
                let due = crate::clock::elapsed(sampled) >= sample;
                if due {
                    sampled = crate::clock::now();
                }
                door.meter_once(precog_client::now_ms(), due).await;
            }
        });
    }

    /// What the tenant under `prefix` used: its ledger's records whose interval ends in
    /// `[from_ms, to_ms)`, summed (`Usage::add`), a page at a time: what it holds is a page
    /// of the ledger, not all of it.
    /// ponytail: reads the whole ledger each time (a record a gateway a minute, a few hundred
    /// bytes); an aggregator that keeps a period's totals from a committed position when an
    /// invoice's read shows.
    async fn usage(&self, prefix: &str, from_ms: u64, to_ms: u64) -> Result<Usage> {
        let mut c = (self.client).consumer_at(&ledger(prefix), Cursor::new());
        let mut used = Usage::default();
        loop {
            let events = c.poll(READ_BYTES).await?;
            if events.is_empty() {
                return Ok(used);
            }
            for e in events {
                used.add_bytes(&e.payload, from_ms, to_ms)?;
            }
        }
    }

    /// A reader of `stream` from a position a client gave, that yields events whole.
    fn reader(&self, stream: &str, token: &str) -> Result<Consumer, Refusal> {
        let cursor = match parse_cursor(token, stream) {
            Ok(cursor) => cursor,
            Err(why) => return refuse(StatusCode::BAD_REQUEST, why),
        };
        let mut c = self.client.consumer_at(stream, cursor);
        c.set_extents(true);
        Ok(c)
    }

    /// Puts out the writer idle longest (one that no request holds): its stream's next
    /// append starts a new arena. False: there is none to put out.
    /// ponytail: looks at every writer; an order by last use if sessions churn at a limit.
    fn put_out(writers: &mut HashMap<String, Arc<tokio::sync::Mutex<Writer>>>) -> bool {
        let idle = |(name, w): (&String, &Arc<tokio::sync::Mutex<Writer>>)| {
            Some((w.try_lock().ok()?.used, name.clone()))
        };
        let Some((_, name)) = writers.iter().filter_map(idle).min() else {
            return false;
        };
        writers.remove(&name).is_some()
    }

    /// Holds the writers to `writers_bytes` together: while they hold more, the one idle
    /// longest goes (the one just used last). Called after an append has grown an arena.
    fn shed(&self) {
        let mut writers = self.writers.lock();
        while self.held.load(Ordering::Relaxed) > self.writers_bytes && Self::put_out(&mut writers)
        {
        }
    }

    /// Writers idle past `writer_idle` let go of their arenas (`Producer::park`): a session
    /// that went quiet holds nothing here, and stores its context again if it goes on.
    fn park_idle(&self) {
        let writers = self.writers.lock();
        for w in writers.values() {
            if let Ok(mut w) = w.try_lock()
                && w.bytes > 0
                && crate::clock::tokio_now() - w.used >= self.writer_idle
            {
                w.producer.park();
                w.count();
            }
        }
    }

    /// The stream's writer: the one it has, or a new one. Past `open_streams` the writer idle
    /// longest goes (`put_out`); none if every one is busy: the map holds `open_streams`
    /// writers, not one more for each stream appended to at once (precog#206).
    fn writer(&self, stream: &str) -> Option<Arc<tokio::sync::Mutex<Writer>>> {
        let mut writers = self.writers.lock();
        if let Some(w) = writers.get(stream) {
            return Some(w.clone());
        }
        if writers.len() >= self.open_streams && !Self::put_out(&mut writers) {
            return None;
        }
        let mut producer = self.client.producer(stream, &self.writer);
        producer.set_extents(Some(Default::default()));
        let w = Writer {
            producer,
            used: crate::clock::tokio_now(),
            bytes: 0,
            held: self.held.clone(),
        };
        let w = Arc::new(tokio::sync::Mutex::new(w));
        writers.insert(stream.into(), w.clone());
        Some(w)
    }

    /// The stream's writer, once there is room for it: a request to one more stream than
    /// `open_streams` while every writer is busy waits for one to come free, and is not refused.
    // ponytail: polls every 5 ms; a `Notify` on a writer's release if many requests wait at once
    async fn free_writer(&self, stream: &str) -> Arc<tokio::sync::Mutex<Writer>> {
        loop {
            if let Some(w) = self.writer(stream) {
                return w;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    async fn append(
        &self,
        tenant: &Tenant,
        stream: &str,
        req: Request<Incoming>,
    ) -> Result<Response<Body>, Refusal> {
        // the body's length before any of it is read: room for it, and the tenant's rate
        let len = req
            .headers()
            .get(CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok());
        let Some(len) = len.and_then(|v| v.parse::<usize>().ok()) else {
            return refuse(StatusCode::LENGTH_REQUIRED, "Content-Length");
        };
        // an event the client encoded comes with its key, and its time (the batch is the
        // request's alone: spec/client/Door.tla, SameBytes)
        let header = |name: &str| req.headers().get(name).and_then(|v| v.to_str().ok());
        // an owner's append says its claim's epoch, and the sequence number it expects if any
        let number = |name: &str| header(name).map(str::parse::<u64>).transpose();
        let numbers = (
            number("precog-owner-epoch"),
            number("precog-expect-seq"),
            number("precog-time-us"),
        );
        let owned = match numbers {
            (Ok(None), _, _) => None,
            (Ok(Some(epoch)), Ok(expect), Ok(time)) => Some((epoch, expect, time)),
            _ => {
                return refuse(
                    StatusCode::BAD_REQUEST,
                    "Precog-Owner-Epoch, Precog-Expect-Seq and Precog-Time-Us are numbers",
                );
            }
        };
        let extents = header(CONTENT_TYPE.as_str()) == Some(EXTENTS);
        let encoded = match extents && owned.is_none() {
            false => None,
            true => {
                let key = header("idempotency-key").and_then(idempotency_key);
                let time = header("precog-time-us").map_or(Some(0), |t| t.parse().ok());
                let (Some(key), Some(time)) = (key, time) else {
                    return refuse(
                        StatusCode::BAD_REQUEST,
                        "an encoded event takes an Idempotency-Key <writer>:<epoch>:<seq>, \
                         and a Precog-Time-Us of microseconds if any",
                    );
                };
                Some((key, time))
            }
        };
        if len > MAX_EVENT {
            let why = format!(
                "an event over HTTP is at most {MAX_EVENT} bytes: larger ones are the SDK's"
            );
            return refuse(StatusCode::PAYLOAD_TOO_LARGE, why);
        }
        self.admit(tenant, stream, len as u64).await?;
        // room for the body, and then the body, each within `body_timeout`: an append behind
        // a door full of others is told to come back, and a client that said a length and
        // sends nothing gives its room back (it would hold every tenant's appends up)
        let Ok(_room) = tokio::time::timeout(self.body_timeout, self.admitted.admit(len)).await
        else {
            return refuse(
                StatusCode::SERVICE_UNAVAILABLE,
                "no room for the request among those in flight: try again",
            );
        };
        let body = http_body_util::Limited::new(req.into_body(), len).collect();
        let body = match tokio::time::timeout(self.body_timeout, body).await {
            Ok(Ok(b)) => b.to_bytes(),
            Ok(Err(_)) => {
                return refuse(
                    StatusCode::BAD_REQUEST,
                    "the body is not as long as it said",
                );
            }
            Err(_) => return refuse(StatusCode::REQUEST_TIMEOUT, "the body did not come"),
        };
        if let Some((epoch, expect, time)) = owned {
            let time_us = time.unwrap_or(precog_client::now_ms() * 1000);
            let at = (self.owned_append(stream, epoch, expect, extents, time_us, &body)).await?;
            return Ok(appended(tenant, at, body.len()));
        }
        // (what the event holds, as a reader gets it back: metered as the tenant's appended
        // bytes, whichever way it was sent; the body is what it sent for it)
        let mut logical = body.len();
        let stored = match encoded {
            Some(((writer, epoch, seq), time_us)) => {
                // (an event this door would not take whole it does not take encoded: every
                // reader rebuilds it)
                match precog_client::extents::check(&body, seq) {
                    Err(why) => {
                        let why = format!("not an encoded event: {why}");
                        return refuse(StatusCode::BAD_REQUEST, why);
                    }
                    Ok(len) if len > MAX_EVENT => {
                        let why = format!("an event of {len} bytes: at most {MAX_EVENT}");
                        return refuse(StatusCode::PAYLOAD_TOO_LARGE, why);
                    }
                    Ok(len) => logical = len,
                }
                // ponytail: the batch's lz4 block is `lz4_flex`'s, one version in the
                // lockfile; a bump that compressed differently would make a retry across the
                // upgrade a conflict (409, sent again in a new log): compression off here if
                // a bump ever does
                let mut p = self.client.producer_at(stream, &writer, epoch, seq);
                p.set_chunked(true);
                p.send(time_us, &[], &body);
                let at = serde_json::json!({
                    "writer": writer, "epoch": epoch, "seq": seq, "next_seq": p.position().1,
                });
                match p.sync().await {
                    Err(e) if e.downcast_ref::<Refused>().is_some() => {
                        let why = format!(
                            "{e:#}: the key names other bytes, or a log the stream takes no \
                             more of; nothing of this request is stored: send the event in a \
                             new writer log, from a reset"
                        );
                        return refuse(StatusCode::CONFLICT, why);
                    }
                    r => r.map(|()| at),
                }
            }
            None => {
                // once more, by a new writer (a new log, a new arena), if the cluster refused
                // it: a node closes a writer log gone idle (`StreamConfig::extents`), and a
                // stream deleted under its writer takes nothing of it. Never after an outcome
                // that is not known: the event may be stored, and a new writer's copy of it
                // would be a second event.
                let now_us = precog_client::now_ms() * 1000;
                let mut stored = self.store(stream, now_us, &body).await;
                if matches!(&stored, Err(e) if e.downcast_ref::<Refused>().is_some()) {
                    stored = self.store(stream, now_us, &body).await;
                }
                stored
            }
        };
        match stored {
            Ok(at) => Ok(appended(tenant, (at, logical), body.len())),
            Err(e) => refuse(StatusCode::SERVICE_UNAVAILABLE, format!("{e:#}")),
        }
    }

    /// Whether `tenant` may store `bytes` more to `stream`: within its quotas (a tenant at
    /// one stores no more, and reads and deletes as before), and its rate (it waits its turn,
    /// or is refused past the longest wait).
    async fn admit(&self, tenant: &Tenant, stream: &str, bytes: u64) -> Result<(), Refusal> {
        let (keys, prefix) = (&self.shared.keys, &tenant.cfg.prefixes[0]);
        if let Some(quota) = tenant.quota.bytes
            && let Some(stored) = keys.over(prefix, quota).await
        {
            let why = format!("the tenant stores {stored} of {quota} bytes: delete streams");
            return refuse(StatusCode::INSUFFICIENT_STORAGE, why);
        }
        if let Some(quota) = tenant.quota.streams
            && let Some(held) = keys.streams_over(prefix, quota, stream).await
        {
            let why = format!("the tenant holds {held} of {quota} streams: delete one");
            return refuse(StatusCode::INSUFFICIENT_STORAGE, why);
        }
        if let Some(l) = &tenant.limit {
            let Some(wait) = self.shared.keys.admit(l, bytes).await else {
                return refuse(
                    StatusCode::TOO_MANY_REQUESTS,
                    "over the append rate: try again",
                );
            };
            tokio::time::sleep(Duration::from_nanos(wait)).await;
        }
        Ok(())
    }

    /// Takes `stream` over at a new epoch, as its owner on the client's behalf, and holds the
    /// owner for the client's appends (`owned_append`), within the tenant's quotas and rate
    /// (`CLAIM_BYTES` of it) and its share of the door's owners (`Owners`).
    async fn claim(&self, tenant: &Tenant, stream: &str) -> Result<Response<Body>, Refusal> {
        self.admit(tenant, stream, CLAIM_BYTES).await?;
        let owner = self
            .client
            .own(stream)
            .await
            .map_err(|e| owner_refusal(&e))?;
        let (epoch, next_seq) = (owner.epoch(), owner.len());
        let held = Held {
            owner,
            start: next_seq,
        };
        // (two claims at once: the older one is superseded)
        let tenant = &tenant.cfg.prefixes[0];
        let claimed = self.owners.lock().claimed(tenant, stream, epoch, held);
        claimed.map_err(fenced)?;
        let at = serde_json::json!({ "epoch": epoch, "next_seq": next_seq });
        Ok(json(StatusCode::OK, at))
    }

    /// An owner's append (`Precog-Owner-Epoch`), by the owner this door holds for the claim
    /// of that epoch (`Owners`). The body is one event: as it came, or with `encoded` one the
    /// client encoded for its claim's owner log, checked as an encoded append's is. Where it
    /// was stored, and the event's length as a reader gets it back.
    async fn owned_append(
        &self,
        stream: &str,
        epoch: u64,
        expect: Option<u64>,
        encoded: bool,
        time_us: u64,
        body: &[u8],
    ) -> Result<(serde_json::Value, usize), Refusal> {
        let held = match self.owners.lock().get(stream, epoch) {
            Found::Held(h) => h,
            Found::Fenced(newer) => return Err(fenced(newer)),
            Found::Reclaim => return Err(reclaim()),
        };
        let mut h = held.lock().await;
        // (behind an append whose outcome is not known: its owner appends nothing more)
        if h.owner.is_poisoned() {
            drop(h);
            self.owners.lock().failed(stream, epoch, epoch);
            return Err(reclaim());
        }
        let seq = h.owner.len();
        if let Some(x) = expect.filter(|&x| x != seq) {
            return Err(refuse_as(
                StatusCode::CONFLICT,
                code::SEQ_MISMATCH,
                format!("the stream's next sequence number is {seq}, not {x}"),
                serde_json::json!({ "next_seq": seq }),
            ));
        }
        if body.len() > most_owned(stream) {
            let most = most_owned(stream);
            let why = format!("an owner's event is at most {most} bytes");
            return refuse(StatusCode::PAYLOAD_TOO_LARGE, why);
        }
        let mut logical = body.len();
        if encoded {
            match precog_client::extents::check(body, seq - h.start) {
                Ok(len) => logical = len,
                Err(why) => {
                    return refuse(
                        StatusCode::BAD_REQUEST,
                        format!("not an encoded event: {why}"),
                    );
                }
            }
        }
        match h.owner.append(&[(time_us, body)]).await {
            Ok(seq) => {
                let at = serde_json::json!({ "epoch": epoch, "seq": seq, "next_seq": seq + 1 });
                Ok((at, logical))
            }
            Err(e) => {
                // (refused, or not known: the client claims again)
                let fence = match e.downcast_ref::<OwnerRefused>() {
                    Some(OwnerRefused::Fenced(newer)) => *newer,
                    _ => epoch,
                };
                drop(h);
                self.owners.lock().failed(stream, epoch, fence);
                Err(owner_refusal(&e))
            }
        }
    }

    /// Sends one event by the stream's writer: where it is stored. A writer whose append
    /// failed is dropped (an extents producer sends nothing after one).
    async fn store(&self, stream: &str, now_us: u64, body: &[u8]) -> Result<serde_json::Value> {
        let w = self.free_writer(stream).await;
        let mut g = w.lock().await;
        g.used = crate::clock::tokio_now();
        let (log, seq) = g.producer.position();
        let at = serde_json::json!({ "writer": log.writer, "epoch": log.epoch, "seq": seq });
        g.producer.send(now_us, &[], body);
        let sent = g.producer.sync().await;
        (g.used, _) = (crate::clock::tokio_now(), g.count());
        drop(g);
        self.shed();
        if sent.is_err() {
            let mut writers = self.writers.lock();
            if writers.get(stream).is_some_and(|x| Arc::ptr_eq(x, &w)) {
                writers.remove(stream);
            }
        }
        sent.map(|()| at)
    }
}

/// An append's answer, `at` (where it was stored, and the event's length as a reader gets it
/// back), metered as the tenant's: `wire` is the body's bytes.
fn appended(
    tenant: &Tenant,
    (at, logical): (serde_json::Value, usize),
    wire: usize,
) -> Response<Body> {
    let counts = &tenant.counts;
    counts.appended_events.fetch_add(1, Ordering::Relaxed);
    (counts.appended_bytes).fetch_add(logical as u64, Ordering::Relaxed);
    (counts.appended_wire_bytes).fetch_add(wire as u64, Ordering::Relaxed);
    json(StatusCode::OK, at)
}

/// What a read answers with, and what a tail sends as one message.
fn page(events: &[Event], c: &Consumer, stream: &str) -> serde_json::Value {
    serde_json::json!({
        "events": events.iter().map(event_json).collect::<Vec<_>>(),
        "cursor": cursor_token(c.cursor(), stream),
    })
}

struct Tailing {
    counts: Arc<Counts>,
    /// The key the tail was opened with, if it was with one.
    key: Option<String>,
    door: Arc<Http>,
    consumer: Consumer,
    stream: String,
    /// The last wait ended with a batch, and the read after it has not found an event yet.
    woke: bool,
    ended: bool,
    _permit: (
        tokio::sync::OwnedSemaphorePermit,
        tokio::sync::OwnedSemaphorePermit,
    ),
}

impl Tailing {
    /// The next bytes of the event stream: a message (the events of one read, its id the
    /// position after them), or a comment when there has been nothing for a while. None:
    /// the stream ended (a read failed; the client was told).
    async fn next(&mut self) -> Option<String> {
        if self.ended {
            return None;
        }
        loop {
            // a key is asked about before every read (the nodes, every `KEY_TTL`): revoked,
            // or with no node to say, the tail ends, and its client is told
            let read = match &self.key {
                Some(k) if !matches!(self.door.shared.keys.tenant(k).await, Ok(Some(_))) => {
                    Err(anyhow::anyhow!("the key is not taken"))
                }
                _ => self.consumer.poll(READ_BYTES).await,
            };
            match read {
                Err(e) => {
                    self.ended = true;
                    let why = serde_json::json!({ "error": format!("{e:#}") });
                    return Some(format!("event: error\ndata: {why}\n\n"));
                }
                Ok(events) if !events.is_empty() => {
                    self.woke = false;
                    crate::usage::read(&self.counts, &events);
                    let page = page(&events, &self.consumer, &self.stream);
                    return Some(format!(
                        "id: {}\ndata: {page}\n\n",
                        page["cursor"].as_str()?
                    ));
                }
                Ok(_) => {}
            }
            // (woken by a batch that completed no event, a chunk of one still on its way: the
            // feed would give the same batch again at once)
            if std::mem::take(&mut self.woke) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            // nothing to read: wait for the stream's next batch, from where the reader's
            // reads stand (not its position, which stays at the start of an event it holds
            // chunks of: a feed from there gives the same batch at once, for as long as the
            // event is not whole, which may be for ever)
            // ponytail: a feed a wait, each a connection to its node (`MeshClient::tail`); a
            // feed kept from wait to wait if tails of busy streams cost
            let wait = async {
                let from = self.consumer.read_position();
                let mut feed = self.door.client.tail(&self.stream, from).await.ok()?;
                feed.next().await?.ok()
            };
            match tokio::time::timeout(self.door.keep_alive, wait).await {
                Ok(Some(_)) => self.woke = true,
                // (no node took the feed, or it ended: not a loop without a pause)
                Ok(None) => tokio::time::sleep(Duration::from_secs(1)).await,
                Err(_) => return Some(": nothing new\n\n".into()),
            }
        }
    }
}

#[cfg(test)]
mod props {
    use super::*;
    use precog_node::proto::LogId;
    use proptest::prelude::*;

    /// Why: a name the nodes cannot store (over `proto::MAX_NAME` bytes) was routed here
    /// up to 512 bytes: its append failed in the writer's flush and was answered 503, "try
    /// again", for something that can never work. It is no stream at this door (404).
    #[test]
    fn a_name_longer_than_the_nodes_store_is_no_stream_here() {
        let path = |n: usize| format!("/v1/streams/{}/events", "a".repeat(n));
        let most = precog_node::proto::MAX_NAME;
        assert_eq!(route(&Method::POST, &path(most + 1)), None);
        assert_eq!(
            route(&Method::POST, &path(most)),
            Some(Route::Append("a".repeat(most)))
        );
    }

    /// Why: a position names a log per writer start the reader has read, and a node takes
    /// a cursor of at most `MAX_CURSOR_LOGS` of them. One over it was sent on to the nodes
    /// to be refused there; and the token was cut at 64 KiB, about 1,400 logs of short
    /// names, so a position the readers' fold had not yet folded (it folds from a quarter
    /// of the cap) was refused as "not a position" (precog#133's follow-ups). A position
    /// is refused here, saying why, past either cap; one at it is taken.
    #[test]
    fn a_position_is_taken_up_to_what_a_node_takes_and_refused_past_it_saying_so() {
        for short in 0..3 {
            use precog_node::proto::{MAX_CURSOR_LOGS, MAX_NAME};
            let token = |logs: &[(String, u64)]| {
                let wire: WireCursor = logs.iter().map(|(w, e)| (w.clone(), *e, 0)).collect();
                URL_SAFE_NO_PAD.encode(serde_json::to_vec(&wire).unwrap())
            };
            let named = |n: usize| {
                (0..n as u64)
                    .map(|e| ("w".repeat(1 + short), e))
                    .collect::<Vec<_>>()
            };
            let at = parse_cursor(&token(&named(MAX_CURSOR_LOGS)), "s");
            assert_eq!(at.map(|c| c.len()), Ok(MAX_CURSOR_LOGS));
            let over = parse_cursor(&token(&named(MAX_CURSOR_LOGS + 1)), "s").unwrap_err();
            assert!(
                over.contains(&format!("at most {MAX_CURSOR_LOGS} writer logs")),
                "{}",
                over
            );
            // a token of exactly the byte cap (long names: fewer logs than the cap), and one more
            let json = MAX_CURSOR_BYTES / 4 * 3;
            let mut logs = vec![];
            let size = |logs: &[(String, u64)]| {
                serde_json::to_vec(&logs.iter().map(|(w, e)| (w, e, 0)).collect::<Vec<_>>())
                    .unwrap()
                    .len()
            };
            while json - size(&logs) > 2 * MAX_NAME {
                logs.push(("x".repeat(200 + short), logs.len() as u64));
            }
            let e = logs.len() as u64;
            logs.push((String::new(), e));
            let left = json - size(&logs);
            logs.last_mut().unwrap().0 = "y".repeat(left);
            let exact = token(&logs);
            assert_eq!(exact.len(), MAX_CURSOR_BYTES);
            assert_eq!(parse_cursor(&exact, "s").map(|c| c.len()), Ok(logs.len()));
            let over = parse_cursor(&format!("{exact}A"), "s").unwrap_err();
            assert!(
                over.contains(&format!("at most {MAX_CURSOR_BYTES} bytes")),
                "{}",
                over
            );
        }
    }

    /// Why: a client branches on what the door refused, and two refusals can share a status
    /// (an idempotency-key conflict and a fenced owner are both 409; a typo and a deleted
    /// stream both 404). Each status the door answers with names its own `code`, and the
    /// reserved owner codes are none of them (docs/OWNED-AND-FORKS.md, decision 1).
    #[test]
    fn each_refusal_s_status_names_its_code() {
        let table = [
            (StatusCode::BAD_REQUEST, "bad_request"),
            (StatusCode::UNAUTHORIZED, "unauthorized"),
            (StatusCode::FORBIDDEN, "forbidden"),
            (StatusCode::NOT_FOUND, "not_found"),
            (StatusCode::REQUEST_TIMEOUT, "timeout"),
            (StatusCode::CONFLICT, "conflict"),
            (StatusCode::LENGTH_REQUIRED, "length_required"),
            (StatusCode::PAYLOAD_TOO_LARGE, "too_large"),
            (StatusCode::TOO_MANY_REQUESTS, "rate_limited"),
            (StatusCode::BAD_GATEWAY, "bad_gateway"),
            (StatusCode::SERVICE_UNAVAILABLE, "unavailable"),
            (StatusCode::INSUFFICIENT_STORAGE, "quota"),
        ];
        for (status, want) in table {
            assert_eq!(code_of(status), want, "{status}");
        }
        assert_eq!(code_of(StatusCode::IM_A_TEAPOT), code::ERROR);
        let named: std::collections::HashSet<_> = table.iter().map(|(_, c)| *c).collect();
        let owner = [
            code::FENCED,
            code::DELETED,
            code::RECLAIM,
            code::SEQ_MISMATCH,
        ];
        for reserved in owner {
            assert!(!named.contains(reserved), "{reserved}");
        }
        assert_eq!(owner, ["fenced", "deleted", "reclaim", "seq_mismatch"]);
    }

    proptest! {
        /// Why: a stream's name is a tenant's to choose, and it travels in a path. Whatever
        /// the name, the path made of it must come back as that stream and that request,
        /// and never as another's.
        #[test]
        fn a_stream_s_path_comes_back_as_that_stream_and_that_request(name in "[^\\x00]{1,40}") {
            prop_assume!(!name.starts_with("__"));
            let path = format!("/v1/streams/{}", percent_encode(&name));
            prop_assert_eq!(percent_decode(&percent_encode(&name)), Some(name.clone()));
            let events = format!("{path}/events");
            let tail = format!("{path}/tail");
            prop_assert_eq!(route(&Method::POST, &events), Some(Route::Append(name.clone())));
            prop_assert_eq!(route(&Method::GET, &events), Some(Route::Read(name.clone())));
            prop_assert_eq!(route(&Method::GET, &tail), Some(Route::Tail(name.clone())));
            prop_assert_eq!(route(&Method::DELETE, &path), Some(Route::Delete(name.clone())));
            prop_assert_eq!(route(&Method::PUT, &events), None);
            let claim = format!("{path}/claim");
            prop_assert_eq!(route(&Method::POST, &claim), Some(Route::Claim(name.clone())));
            prop_assert_eq!(route(&Method::GET, &claim), None);
        }

        /// Why: an owner's refusal is what its client branches on: a newer owner (stop, or
        /// claim again), a delete (the session is gone), or a fault (try again). Whatever the
        /// epochs, a fence is 409 `fenced` with the newer epoch, a delete 404 `deleted` with
        /// its floor, through the context the owner adds, and anything else 503.
        #[test]
        fn an_owner_s_refusal_says_its_code_and_epoch(e in any::<u64>(), ctx in ".{0,20}") {
            let says = |r: OwnerRefused| owner_refusal(&anyhow::Error::new(r).context(ctx.clone()));
            let Refusal(status, body) = says(OwnerRefused::Fenced(e));
            prop_assert_eq!(status, StatusCode::CONFLICT);
            prop_assert_eq!(body["code"].as_str(), Some(code::FENCED));
            prop_assert_eq!(body["epoch"].as_u64(), Some(e));
            let Refusal(status, body) = says(OwnerRefused::Deleted(e));
            prop_assert_eq!(status, StatusCode::NOT_FOUND);
            prop_assert_eq!(body["code"].as_str(), Some(code::DELETED));
            prop_assert_eq!(body["deleted_below"].as_u64(), Some(e));
            for other in [anyhow::Error::new(OwnerRefused::Malformed), anyhow::anyhow!("{ctx}")] {
                let Refusal(status, body) = owner_refusal(&other);
                prop_assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
                prop_assert_eq!(body["code"].as_str(), Some(code::UNAVAILABLE));
            }
        }

        /// Why: a path is a stranger's bytes. Any path is a request this door knows or none:
        /// never a panic, never a stream with no name, a NUL or the nodes' own prefix.
        #[test]
        fn any_path_is_a_request_of_a_nameable_stream_or_none(path in ".{0,60}", m in 0usize..4) {
            let method = [Method::GET, Method::POST, Method::DELETE, Method::PUT][m].clone();
            match route(&method, &path) {
                Some(Route::Append(s) | Route::Read(s) | Route::Tail(s) | Route::Delete(s) | Route::Claim(s)) => {
                    prop_assert!(!s.is_empty() && s.len() <= MAX_NAME);
                    prop_assert!(!s.contains('\0') && !s.starts_with("__"));
                }
                Some(Route::List) => prop_assert_eq!(path, "/v1/streams"),
                Some(Route::Usage) => prop_assert_eq!(path, "/v1/usage"),
                None => {}
            }
        }

        /// Why: a position leaves the service in a URL or an SSE id and comes back from a
        /// stranger. What comes back as given must be the position it was; anything else is
        /// refused or is some position of this stream, never a panic.
        #[test]
        fn a_position_s_token_comes_back_as_the_position_and_any_other_string_as_one_or_none(
            logs in prop::collection::btree_map(("[a-z]{1,6}", 0u64..5), 0u64..1000, 0..5),
            junk in ".{0,80}",
        ) {
            let cursor: Cursor = (logs.into_iter())
                .map(|((writer, epoch), next)| (LogId { stream: "s".into(), writer, epoch }, next))
                .collect();
            let token = cursor_token(&cursor, "s");
            prop_assert!(token.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_'));
            prop_assert_eq!(parse_cursor(&token, "s"), Ok(cursor));
            if let Ok(c) = parse_cursor(&junk, "s") {
                prop_assert!(c.keys().all(|l| l.stream == "s"));
            }
            prop_assert_eq!(parse_cursor("", "s"), Ok(Cursor::new()));
        }

        /// Why: an event's body is any bytes, and JSON holds text. Whatever the bytes, the
        /// reader must get them back exactly; and text must travel as text, since base64
        /// would add a third to every model request sent back.
        #[test]
        fn an_event_s_body_comes_back_from_its_json_whatever_its_bytes(
            body in prop::collection::vec(any::<u8>(), 0..200),
            text in ".{0,100}",
        ) {
            let event = |payload: Vec<u8>| Event {
                stream: "s".into(),
                writer: "w".into(),
                epoch: 1,
                seq: 2,
                event_time_us: 3,
                payload: payload.into(),
            };
            let v = event_json(&event(body.clone()));
            prop_assert_eq!(event_body(&v), Some(body.clone()));
            prop_assert_eq!(v.get("text").is_some(), std::str::from_utf8(&body).is_ok());
            // through its text, as a client reads it
            let v: serde_json::Value = serde_json::from_str(&event_json(&event(text.clone().into_bytes())).to_string()).unwrap();
            prop_assert_eq!(v["text"].as_str(), Some(text.as_str()));
            prop_assert_eq!((v["writer"].as_str(), v["epoch"].as_u64(), v["seq"].as_u64()), (Some("w"), Some(1), Some(2)));
        }

        /// Why: the key is the batch an encoded event is stored as. A writer of any name
        /// (colons too) and any epoch and sequence must come back as they were; any other
        /// string is a key of a nameable writer or none, and never a panic.
        #[test]
        fn an_idempotency_key_comes_back_as_its_batch_and_any_other_string_as_one_or_none(
            writer in "[^\\x00]{1,40}", epoch: u64, seq: u64, any in ".{0,60}",
        ) {
            let key = format!("{writer}:{epoch}:{seq}");
            prop_assert_eq!(idempotency_key(&key), Some((writer.clone(), epoch, seq)));
            if let Some((w, _, _)) = idempotency_key(&any) {
                prop_assert!(!w.is_empty() && w.len() <= MAX_NAME && any.starts_with(&w));
            }
            let most = "w".repeat(MAX_NAME);
            let key = format!("{most}:{epoch}:{seq}");
            prop_assert_eq!(idempotency_key(&key), Some((most.clone(), epoch, seq)));
            prop_assert_eq!(idempotency_key(&format!("w{key}")), None);
            for bad in [format!(":{epoch}:{seq}"), format!("w:{seq}"), format!("{writer}:x:{seq}")] {
                prop_assert_eq!(idempotency_key(&bad), None, "{}", bad);
            }
        }

        /// Why: the `code` is added to bodies clients already parse. Whatever the status and
        /// the words, the body keeps `error` as the door said it, and says the status's code.
        #[test]
        fn a_refusal_s_body_keeps_its_words_and_says_its_code(status in 400u16..600, why in ".{0,60}") {
            let status = StatusCode::from_u16(status).unwrap();
            let body = refusal_body(status, &why);
            prop_assert_eq!(body["error"].as_str(), Some(why.as_str()));
            prop_assert_eq!(body["code"].as_str(), Some(code_of(status)));
            prop_assert_eq!(body.as_object().map(|o| o.len()), Some(2));
        }

        /// Why: a query is a stranger's bytes too: its parameters decode or the request is
        /// refused, and a `+` is a space as a form sends it.
        #[test]
        fn a_query_s_parameters_decode_or_it_is_refused(k in "[a-z]{1,5}", v in "[^\\x00]{0,20}") {
            let q = format!("{k}={}&other=1+2", percent_encode(&v).replace('/', "%2F"));
            let got = params(&q).unwrap();
            prop_assert_eq!(got.get(&k), Some(&v));
            prop_assert_eq!(got.get("other").map(String::as_str), Some("1 2"));
            prop_assert_eq!(params("a=%zz"), None);
            prop_assert_eq!(params("a=%f"), None);
            prop_assert_eq!(params("").map(|p| p.len()), Some(0));
        }
    }
}

/// The door on one node over loopback, where a test needs a limit of its own (the tests of
/// the door as a tenant meets it are `tests/model.rs`).
#[cfg(test)]
mod model {
    use super::*;
    use precog_node::node::{LocalNode as Node, NodeConfig};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    /// A node alone, with the default settings but small segments. The default's 1 GiB is
    /// zero-filled at open and again by the spare preallocator: 2 GiB of writes per test, and
    /// on a disk shared with the other tests' nodes this node's appends and commits wait
    /// behind theirs, past an append's deadline (30 s seen in CI).
    fn one_node(dir: &std::path::Path) -> NodeConfig {
        let mut node = NodeConfig::single(0, "d0", dir.into(), "tok".into());
        node.segment_size = 1 << 20;
        node
    }

    /// A door to a cluster of one node, changed by `change` before it listens.
    async fn door(change: impl FnOnce(&mut Http)) -> (SocketAddr, Arc<Node>, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let (_held, at) = precog_node::test_util::reserve();
        let mut node = one_node(dir.path());
        node.listen_tcp = Some(at);
        let node = Node::open(node).await.unwrap();
        node.spawn_listeners().await.unwrap();
        let (http, at) = door_to(at, change).await;
        drop(http);
        (at, node, dir)
    }

    /// A door to the node at `node`: a gateway of its cluster, and where it listens.
    async fn door_to(node: SocketAddr, change: impl FnOnce(&mut Http)) -> (Arc<Http>, SocketAddr) {
        let config = format!(
            r#"{{"nodes": ["tcp://{node}"], "node_token": "tok",
                "tokens": [{{"token": "acme", "prefixes": ["acme/"]}},
                           {{"token": "acme-reads", "prefixes": ["acme/"], "write": false}},
                           {{"token": "bolt", "prefixes": ["bolt/"]}}]}}"#
        );
        let mut http = Http::open(&serde_json::from_str(&config).unwrap()).unwrap();
        change(Arc::get_mut(&mut http).unwrap());
        let at = http.spawn_listener("127.0.0.1:0".parse().unwrap()).await;
        (http, at.unwrap())
    }

    /// One request and its answer: the status, and the body as JSON.
    async fn ask(
        at: SocketAddr,
        method: &str,
        path: &str,
        token: &str,
        body: &[u8],
    ) -> (u16, serde_json::Value) {
        ask_with(at, method, path, token, "", body).await
    }

    /// As `ask`, with more of the head (`name: value\r\n` each).
    async fn ask_with(
        at: SocketAddr,
        method: &str,
        path: &str,
        token: &str,
        more: &str,
        body: &[u8],
    ) -> (u16, serde_json::Value) {
        let mut s = TcpStream::connect(at).await.unwrap();
        let head = format!(
            "{method} {path} HTTP/1.1\r\nauthorization: Bearer {token}\r\nconnection: close\r\n{more}content-length: {}\r\n\r\n",
            body.len()
        );
        s.write_all(&[head.as_bytes(), body].concat())
            .await
            .unwrap();
        let mut got = vec![];
        s.read_to_end(&mut got).await.unwrap();
        let got = String::from_utf8(got).unwrap();
        let (head, body) = got.split_once("\r\n\r\n").unwrap();
        let status = head.split(' ').nth(1).unwrap().parse().unwrap();
        (status, serde_json::from_str(body).unwrap_or_default())
    }

    /// Why: a writer holds its session's arena. One in use keeps it; one idle `writer_idle`
    /// lets go of it within half that again (the door looks every half of it). And the
    /// writers are held to `open_streams` and `writers_bytes`: at a limit they all stay,
    /// past it the one idle longest goes. On the runtime's paused clock, the door's.
    #[tokio::test(start_paused = true)]
    async fn a_writer_lets_go_when_idle_and_the_writers_are_held_to_their_limits() {
        let idle = Duration::from_millis(1000);
        let (door, _) = door_to("127.0.0.1:1".parse().unwrap(), |h| {
            (h.writer_idle, h.open_streams, h.writers_bytes) = (idle, 2, 10);
        })
        .await;
        // a writer that holds `bytes`, as an append leaves it
        let holds = |name: &str, bytes: usize| {
            let w = door.writer(name).unwrap();
            let mut g = w.try_lock().unwrap();
            g.held.fetch_add(bytes, Ordering::Relaxed);
            g.bytes += bytes;
        };
        let bytes = |name: &str| door.writers.lock()[name].try_lock().unwrap().bytes;
        holds("acme/a", 4);
        tokio::time::sleep(idle - Duration::from_millis(1)).await;
        assert_eq!(bytes("acme/a"), 4, "in use");
        tokio::time::sleep(idle / 2).await;
        assert_eq!(bytes("acme/a"), 0, "idle");
        // at `open_streams` both stay; one more puts the one idle longest out
        holds("acme/b", 0);
        assert_eq!(door.writers.lock().len(), 2);
        holds("acme/c", 0);
        assert!(!door.writers.lock().contains_key("acme/a"));
        // every writer busy: no third, and none put out (precog#206: one more a stream)
        let (b, c) = (
            door.writer("acme/b").unwrap(),
            door.writer("acme/c").unwrap(),
        );
        let busy = (b.try_lock().unwrap(), c.try_lock().unwrap());
        assert!(door.writer("acme/d").is_none());
        assert_eq!(door.writers.lock().len(), 2);
        // a request for one more waits for a writer to come free, and is not refused
        let wait = Duration::from_secs(5);
        assert!(
            tokio::time::timeout(wait, door.free_writer("acme/d"))
                .await
                .is_err()
        );
        let d = tokio::spawn({
            let door = door.clone();
            async move { door.free_writer("acme/d").await }
        });
        tokio::time::sleep(wait).await;
        drop(busy);
        drop(tokio::time::timeout(wait, d).await.unwrap().unwrap());
        drop((b, c)); // (a writer put out lets go of its bytes once none holds it)
        // at `writers_bytes` both stay; a byte more puts one out
        holds("acme/c", 10);
        door.shed();
        assert_eq!(door.writers.lock().len(), 2);
        holds("acme/c", 1);
        door.shed();
        assert!(door.held.load(Ordering::Relaxed) <= 10);
    }

    /// Why: a tenant is billed from its ledger. What it says must be what the door
    /// acknowledged and sent, no more: counted once however many tokens the tenant has, kept
    /// through a restart of the gateway (the ledger is in the cluster, not in the process),
    /// the same whenever it is asked, and split between two periods that meet with nothing
    /// in both. Another tenant's usage is not in it, and no request reaches a ledger.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_tenant_s_usage_is_what_was_acknowledged_and_sent_through_a_gateway_s_restart() {
        let dir = tempfile::tempdir().unwrap();
        let (_held, node_at) = precog_node::test_util::reserve();
        let mut node = one_node(dir.path());
        node.listen_tcp = Some(node_at);
        let node = Node::open(node).await.unwrap();
        node.spawn_listeners().await.unwrap();
        let (door, at) = door_to(node_at, |_| {}).await;
        let events = "/v1/streams/acme/session-1/events";
        for body in [&[1u8; 10][..], &[2u8; 20], &[3u8; 30]] {
            assert_eq!(ask(at, "POST", events, "acme", body).await.0, 200);
        }
        assert_eq!(ask(at, "POST", events, "acme-reads", b"no").await.0, 403);
        assert_eq!(
            ask(at, "POST", "/v1/streams/bolt/1/events", "bolt", b"theirs")
                .await
                .0,
            200
        );
        let (status, page) = ask(at, "GET", events, "acme-reads", b"").await;
        assert_eq!((status, page["events"].as_array().unwrap().len()), (200, 3));
        let used = |at, token: &'static str, query: &'static str| async move {
            let (status, u) = ask(at, "GET", &format!("/v1/usage{query}"), token, b"").await;
            assert_eq!(status, 200, "{u}");
            let n = |name: &str| u[name].as_u64().unwrap();
            (
                [
                    n("requests"),
                    n("appended_events"),
                    n("appended_bytes"),
                    n("read_bytes"),
                ],
                u,
            )
        };
        assert_eq!(
            used(at, "acme", "").await.0,
            [0; 4],
            "nothing is recorded yet"
        );
        door.meter_once(1000, true).await;
        // 3 appends, one refused, one read and the look at the usage above
        let (first, u) = used(at, "acme", "").await;
        assert_eq!(first, [6, 3, 60, 60], "{u}");
        let held = node.store.stream_bytes("acme/session-1");
        assert_eq!(
            u["stored"],
            serde_json::json!({ "bytes": held, "streams": 1, "nodes": 1, "of": 1 })
        );
        assert_eq!(u["stored_at_ms"], 1000);
        assert_eq!(
            used(at, "acme-reads", "").await.0,
            first,
            "one tenant, two tokens"
        );
        assert_eq!(used(at, "bolt", "").await.0[1..], [1, 6, 0]);
        // nothing in an interval: no record. A gateway that starts later reads the same
        // ledger and writes on in it
        drop(door);
        let (door, at) = door_to(node_at, |_| {}).await;
        assert_eq!(used(at, "acme", "").await.0, first);
        assert_eq!(ask(at, "POST", events, "acme", &[4u8; 40]).await.0, 200);
        door.meter_once(2000, false).await;
        let (all, u) = used(at, "acme", "").await;
        assert_eq!(all[1..], [4, 100, 60], "{u}");
        assert_eq!(u["stored_at_ms"], 1000, "the last sample");
        let before = used(at, "acme", "?to_ms=2000").await.0;
        let after = used(at, "acme", "?from_ms=2000").await.0;
        assert_eq!(
            (before[1..].to_vec(), after[1..].to_vec()),
            (vec![3, 60, 60], vec![1, 40, 0])
        );
        assert_eq!(
            ask(at, "GET", "/v1/usage?from_ms=soon", "acme", b"")
                .await
                .0,
            400
        );
        assert_eq!(ask(at, "POST", "/v1/usage", "acme", b"").await.0, 404);
        // a ledger is no stream of this door
        for (method, path) in [
            ("GET", "/v1/streams/_usage/acme//events"),
            ("POST", "/v1/streams/_usage/acme//events"),
            ("DELETE", "/v1/streams/_usage/acme/"),
        ] {
            assert_eq!(
                ask(at, method, path, "acme", b"x").await.0,
                404,
                "{method} {path}"
            );
        }
    }

    /// Why: the meter runs for as long as the gateway does, with no one to step it: every
    /// interval it must record what changed, with a sample of what is stored when one is
    /// due. And a ledger that does not read (a record that is not one) must be an error to
    /// the tenant that asks, not a smaller total.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_meter_records_every_interval_and_a_ledger_that_does_not_read_is_an_error() {
        let (_at, node, _dir) = door(|_| {}).await;
        let (door, at) = door_to(node.cfg.listen_tcp.unwrap(), |_| {}).await;
        door.spawn_meter(Duration::from_millis(30), Duration::ZERO);
        let events = "/v1/streams/acme/session-1/events";
        assert_eq!(ask(at, "POST", events, "acme", &[1u8; 10]).await.0, 200);
        let end = crate::clock::now() + Duration::from_secs(10);
        loop {
            let (status, u) = ask(at, "GET", "/v1/usage", "acme", b"").await;
            assert_eq!(status, 200, "{u}");
            if u["appended_bytes"] == 10 && u["stored"]["nodes"] == 1 {
                break;
            }
            assert!(crate::clock::now() < end, "{u}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let mut p = door.client.producer(&ledger("bolt/"), "not-a-gateway");
        p.send(0, &[], b"not a record");
        p.sync().await.unwrap();
        let (status, why) = ask(at, "GET", "/v1/usage", "bolt", b"").await;
        assert_eq!(status, 502, "{why}");
    }

    /// Why: a record that may or may not be stored must not be written again as another
    /// record: both could be there, and the tenant would pay twice for an interval. An
    /// interval whose record failed is lost (the tenant's gain), and the ledger goes on with
    /// the next. The ledger is deleted under its writer here, so the next record is refused.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_interval_whose_record_is_not_stored_is_lost_and_the_next_is_recorded() {
        let (at, node, _dir) = door(|_| {}).await;
        let node_at = node.cfg.listen_tcp.unwrap();
        let (door, at2) = door_to(node_at, |_| {}).await;
        let _ = at;
        let events = "/v1/streams/acme/session-1/events";
        assert_eq!(ask(at2, "POST", events, "acme", &[1u8; 10]).await.0, 200);
        door.meter_once(1000, false).await;
        assert!(door.client.delete(&ledger("acme/")).await.unwrap() > 0);
        assert_eq!(ask(at2, "POST", events, "acme", &[2u8; 20]).await.0, 200);
        door.meter_once(2000, false).await;
        assert_eq!(ask(at2, "POST", events, "acme", &[3u8; 30]).await.0, 200);
        door.meter_once(3000, false).await;
        let (status, u) = ask(at2, "GET", "/v1/usage", "acme", b"").await;
        assert_eq!(status, 200);
        assert_eq!(
            (u["appended_events"].as_u64(), u["appended_bytes"].as_u64()),
            (Some(1), Some(30))
        );
    }

    /// A relay to the node at `node`: where it listens, and its task. The task aborted, the
    /// relay and every connection through it end (the node is gone to whoever used it).
    /// Why: a tenant over HTTP owns a stream through the door (docs/OWNED-AND-FORKS.md, F1-5):
    /// its claim takes the stream over at a new epoch, its appends under that epoch take the
    /// next sequence numbers, a newer claim fences it (409 `fenced`, with the newer epoch), a
    /// door that does not hold its owner (restarted, or another) answers 409 `reclaim` and
    /// never appends at that epoch, a claim again holds every event acknowledged, an expected
    /// sequence number that is not the next is 409 `seq_mismatch`, and a deleted stream 404
    /// `deleted`. An encoded event is checked as an encoded append's is.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_tenant_owns_a_stream_through_the_door() {
        let dir = tempfile::tempdir().unwrap();
        let (_held, node_at) = precog_node::test_util::reserve();
        let mut node = one_node(dir.path());
        node.listen_tcp = Some(node_at);
        // (segments that take the largest owner's event: a node takes no batch past its own)
        node.segment_size = 16 << 20;
        let node = Node::open(node).await.unwrap();
        node.spawn_listeners().await.unwrap();
        let (door, at) = door_to(node_at, |_| {}).await;
        let s = "/v1/streams/acme/s";
        let claim = |at| async move { ask(at, "POST", &format!("{s}/claim"), "acme", b"").await };
        let append = |at, more: String, body: &'static [u8]| async move {
            ask_with(at, "POST", &format!("{s}/events"), "acme", &more, body).await
        };
        let epoch = |e: u64| format!("precog-owner-epoch: {e}\r\n");
        let (status, c1) = claim(at).await;
        assert_eq!(status, 200, "{c1}");
        let (e1, next) = (c1["epoch"].as_u64().unwrap(), c1["next_seq"].as_u64());
        assert_eq!(next, Some(0));
        for seq in 0..3u64 {
            let (status, a) = append(at, epoch(e1), b"event").await;
            assert_eq!(
                (status, a["seq"].as_u64(), a["epoch"].as_u64()),
                (200, Some(seq), Some(e1)),
                "{a}"
            );
            assert_eq!(a["next_seq"].as_u64(), Some(seq + 1));
        }
        // the sequence number expected, and one that is not the next
        let (status, a) = append(at, epoch(e1) + "precog-expect-seq: 3\r\n", b"event").await;
        assert_eq!((status, a["seq"].as_u64()), (200, Some(3)), "{a}");
        let (status, a) = append(at, epoch(e1) + "precog-expect-seq: 3\r\n", b"event").await;
        assert_eq!(
            (status, a["code"].as_str(), a["next_seq"].as_u64()),
            (409, Some("seq_mismatch"), Some(4)),
            "{a}"
        );
        // an encoded event, for the claim's own log: its arena starts in it
        let mut enc = precog_client::extents::Encoder::new(Default::default());
        let encoded: &'static [u8] = enc.encode(0, b"encoded").unwrap().leak();
        let ct = format!("content-type: {EXTENTS}\r\n");
        let (status, a) = append(at, epoch(e1) + &ct, encoded).await;
        assert_eq!((status, a["seq"].as_u64()), (200, Some(4)), "{a}");
        let (status, a) = append(at, epoch(e1) + &ct, b"not encoded").await;
        assert_eq!(
            (status, a["code"].as_str()),
            (400, Some("bad_request")),
            "{a}"
        );
        let (status, a) = append(at, "precog-owner-epoch: x\r\n".into(), b"event").await;
        assert_eq!(status, 400, "{a}");
        // not the tenant's: no claim
        let (status, _) = ask(at, "POST", "/v1/streams/bolt/s/claim", "acme", b"").await;
        assert_eq!(status, 403);
        // a newer claim fences the first: here, the door knows; through another door, the
        // nodes say it
        let (status, c2) = claim(at).await;
        let e2 = c2["epoch"].as_u64().unwrap();
        assert_eq!((status, c2["next_seq"].as_u64()), (200, Some(5)), "{c2}");
        let (status, a) = append(at, epoch(e1), b"late").await;
        assert_eq!(
            (status, a["code"].as_str(), a["epoch"].as_u64()),
            (409, Some("fenced"), Some(e2)),
            "{a}"
        );
        let (other, other_at) = door_to(node_at, |_| {}).await;
        let (status, c3) = claim(other_at).await;
        let e3 = c3["epoch"].as_u64().unwrap();
        assert_eq!((status, c3["next_seq"].as_u64()), (200, Some(5)), "{c3}");
        let (status, a) = append(at, epoch(e2), b"late").await;
        assert_eq!(
            (status, a["code"].as_str(), a["epoch"].as_u64()),
            (409, Some("fenced"), Some(e3)),
            "{a}"
        );
        // and once refused, it stays fenced
        let (status, a) = append(at, epoch(e2), b"late").await;
        assert_eq!((status, a["code"].as_str()), (409, Some("fenced")), "{a}");
        // a door that does not hold the owner of an epoch reclaims, whatever the epoch: the
        // first door holds none of e3's, the second none of e1's
        let (status, a) = append(at, epoch(e3), b"elsewhere").await;
        assert_eq!((status, a["code"].as_str()), (409, Some("reclaim")), "{a}");
        drop((door, other));
        let (_door, at) = door_to(node_at, |_| {}).await;
        let (status, a) = append(at, epoch(e3), b"restarted").await;
        assert_eq!((status, a["code"].as_str()), (409, Some("reclaim")), "{a}");
        // the client claims again, and holds every event acknowledged
        let (status, c4) = claim(at).await;
        let e4 = c4["epoch"].as_u64().unwrap();
        assert_eq!((status, c4["next_seq"].as_u64()), (200, Some(5)), "{c4}");
        let (status, a) = append(at, epoch(e4), b"event").await;
        assert_eq!((status, a["seq"].as_u64()), (200, Some(5)), "{a}");
        // an encoded event whose arena starts before the claim's log: refused (its log
        // starts at the claim's next sequence number, 5, and this one goes back 7 from 6)
        let mut enc = precog_client::extents::Encoder::new(Default::default());
        enc.encode(0, b"reset").unwrap();
        let back: &'static [u8] = enc.encode(7, b"reset, and on").unwrap().leak();
        let (status, a) = append(at, epoch(e4) + &ct, back).await;
        assert_eq!(
            (status, a["code"].as_str()),
            (400, Some("bad_request")),
            "{a}"
        );
        // the most an owner's event holds (bytes that take the most JSON in its request), and
        // one byte more
        let most = most_owned("acme/s");
        assert_eq!(most, (16 << 20) / 4 - (1 << 18) - 44 - 6 - 7);
        let full: &'static [u8] = vec![255u8; most].leak();
        let (status, a) = append(at, epoch(e4), full).await;
        assert_eq!((status, a["seq"].as_u64()), (200, Some(6)), "{a}");
        let over: &'static [u8] = vec![255u8; most + 1].leak();
        let (status, a) = append(at, epoch(e4), over).await;
        assert_eq!(
            (status, a["code"].as_str()),
            (413, Some("too_large")),
            "{a}"
        );
        // deleted: its owner is told, and the name claimed again starts anew
        let (status, d) = ask(at, "DELETE", s, "acme", b"").await;
        assert_eq!(status, 200, "{d}");
        let (status, a) = append(at, epoch(e4), b"gone").await;
        assert_eq!((status, a["code"].as_str()), (404, Some("deleted")), "{a}");
        assert!(a["deleted_below"].as_u64().unwrap() > e4, "{a}");
        let (status, c5) = claim(at).await;
        assert_eq!((status, c5["next_seq"].as_u64()), (200, Some(0)), "{c5}");
        drop(node);
    }

    /// Why: an append whose future is dropped mid-flight (a client gone, a timeout) may have
    /// reached some nodes. An owner that then appended other bytes at the same sequence
    /// number would put two logs at one epoch, which a later takeover can resolve against
    /// the acknowledged one (the model's `MC_owned_resume`). A cancelled append leaves the
    /// owner to take over again: its next append is refused, never acknowledged.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_append_cancelled_mid_flight_leaves_the_owner_to_take_over_again() {
        let dir = tempfile::tempdir().unwrap();
        let (_held, node_at) = precog_node::test_util::reserve();
        let mut node = one_node(dir.path());
        node.listen_tcp = Some(node_at);
        let node = Node::open(node).await.unwrap();
        node.spawn_listeners().await.unwrap();
        let client = Client::connect(&[format!("tcp://{node_at}")], "tok").unwrap();
        let mut owner = client.own("acme/c").await.unwrap();
        // (polled once and dropped: whether the node got it is not known to the owner)
        use futures::FutureExt;
        let cancelled = owner.append(&[(1, b"x")]).now_or_never();
        assert!(cancelled.is_none(), "the append did not wait on the node");
        let after = owner.append(&[(2, b"other bytes")]).await;
        assert!(
            after.is_err(),
            "{after:?}: acknowledged after a cancelled append"
        );
        drop(node);
    }

    /// Why: a request behind an append whose outcome is not known (one that failed, or whose
    /// client went away mid-flight) finds its owner unable to append. Its client must claim
    /// again, and is told so: 409 `reclaim`, not a 503 that says to try the same again.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_request_behind_an_unknown_outcome_is_told_to_reclaim() {
        use futures::FutureExt;
        let dir = tempfile::tempdir().unwrap();
        let (_held, node_at) = precog_node::test_util::reserve();
        let mut node = one_node(dir.path());
        node.listen_tcp = Some(node_at);
        let node = Node::open(node).await.unwrap();
        node.spawn_listeners().await.unwrap();
        let (door, at) = door_to(node_at, |_| {}).await;
        let (status, c) = ask(at, "POST", "/v1/streams/acme/q/claim", "acme", b"").await;
        assert_eq!(status, 200, "{c}");
        let epoch = c["epoch"].as_u64().unwrap();
        // the append of a request whose client went away: polled once, and dropped
        let Found::Held(held) = door.owners.lock().get("acme/q", epoch) else {
            panic!("held")
        };
        let mut h = held.try_lock().unwrap();
        assert!(h.owner.append(&[(1, b"x")]).now_or_never().is_none());
        drop(h);
        let more = format!("precog-owner-epoch: {epoch}\r\n");
        for _ in 0..2 {
            let (status, a) =
                ask_with(at, "POST", "/v1/streams/acme/q/events", "acme", &more, b"y").await;
            assert_eq!((status, a["code"].as_str()), (409, Some("reclaim")), "{a}");
        }
        drop(node);
    }

    /// Why: a claim costs every node of the stream a promise, an owner's log and a durable
    /// copy record. A tenant's claims count against its rate as its appends do (and its
    /// quotas, `Http::admit`): at a claim a second, the next claim at once is refused (429: it
    /// would wait longer than a request may).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_tenant_s_claims_count_against_its_rate() {
        let dir = tempfile::tempdir().unwrap();
        let (_held, node_at) = precog_node::test_util::reserve();
        let mut node = one_node(dir.path());
        node.listen_tcp = Some(node_at);
        let node = Node::open(node).await.unwrap();
        node.spawn_listeners().await.unwrap();
        let config = format!(
            r#"{{"nodes": ["tcp://{node_at}"], "node_token": "tok",
                "tokens": [{{"token": "slow", "prefixes": ["slow/"], "append_bytes_per_s": {}}}]}}"#,
            CLAIM_BYTES
        );
        let http = Http::open(&serde_json::from_str(&config).unwrap()).unwrap();
        let at = http
            .spawn_listener("127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let mut said = vec![];
        for i in 0..8 {
            let path = format!("/v1/streams/slow/s{i}/claim");
            said.push(ask(at, "POST", &path, "slow", b"").await.0);
        }
        assert_eq!(said[0], 200, "{said:?}");
        assert!(said.contains(&429), "{said:?}");
        drop(node);
    }

    /// Why: a claim stores a copy record of a stream on every node of it. A tenant at its
    /// quota of streams claims no new one, and one at its quota of bytes claims nothing
    /// (507, as its appends are refused), and both the claim and the append ask the same
    /// rule (`Http::admit`).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_tenant_at_its_quota_claims_no_more() {
        let dir = tempfile::tempdir().unwrap();
        let (_held, node_at) = precog_node::test_util::reserve();
        let mut node = one_node(dir.path());
        node.listen_tcp = Some(node_at);
        let node = Node::open(node).await.unwrap();
        node.spawn_listeners().await.unwrap();
        let (door, _) = door_to(node_at, |_| {}).await;
        let tenant = |quota| Tenant {
            cfg: door.tenants[0].cfg.clone(),
            limit: None,
            counts: Arc::default(),
            key: None,
            quota,
            tails: Arc::new(Semaphore::new(1)),
        };
        let quota = |bytes, streams| crate::frames::Quota { bytes, streams };
        let one = tenant(quota(None, Some(1)));
        assert!(door.claim(&one, "acme/a").await.is_ok());
        let Err(Refusal(status, body)) = door.claim(&one, "acme/b").await else {
            panic!("a second stream claimed past a quota of one")
        };
        assert_eq!(
            (status, body["code"].as_str()),
            (StatusCode::INSUFFICIENT_STORAGE, Some("quota")),
            "{body}"
        );
        // (the stream it holds it may claim again)
        assert!(door.claim(&one, "acme/a").await.is_ok());
        let full = tenant(quota(Some(0), None));
        let Err(Refusal(status, body)) = door.claim(&full, "acme/c").await else {
            panic!("claimed at a quota of bytes")
        };
        assert_eq!(status, StatusCode::INSUFFICIENT_STORAGE, "{body}");
        drop(node);
    }

    async fn relay(node: SocketAddr) -> (SocketAddr, tokio::task::JoinHandle<()>) {
        let relay = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let via = relay.local_addr().unwrap();
        let task = tokio::spawn(async move {
            let mut conns = tokio::task::JoinSet::new();
            while let Ok((mut from, _)) = relay.accept().await {
                let mut to = TcpStream::connect(node).await.unwrap();
                conns.spawn(async move {
                    let _ = tokio::io::copy_bidirectional(&mut from, &mut to).await;
                });
            }
        });
        (via, task)
    }

    /// Asks for a tail of a stream, and returns the connection and what came until `until`
    /// was in it `times` times.
    async fn tail(at: SocketAddr, until: &str, times: usize) -> (TcpStream, String) {
        let mut s = TcpStream::connect(at).await.unwrap();
        let ask = "GET /v1/streams/acme/quiet/tail HTTP/1.1\r\nauthorization: Bearer acme\r\n\r\n";
        s.write_all(ask.as_bytes()).await.unwrap();
        let (mut got, mut buf) = (String::new(), [0u8; 1024]);
        while got.matches(until).count() < times {
            let read = tokio::time::timeout(Duration::from_secs(10), s.read(&mut buf));
            let n = read
                .await
                .unwrap_or_else(|_| panic!("no {until:?} in {got:?}"));
            got.push_str(std::str::from_utf8(&buf[..n.unwrap()]).unwrap());
        }
        (s, got)
    }

    /// Why: a tail of a quiet session sends nothing for hours, and a proxy or a browser
    /// closes a connection that says nothing. The tail must say that there is nothing new,
    /// again and again, as a comment a client's parser passes over.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_tail_with_nothing_to_send_says_so_as_often_as_its_keep_alive() {
        let (at, _node, _dir) = door(|d| d.keep_alive = Duration::from_millis(50)).await;
        let (_s, got) = tail(at, ": nothing new\n\n", 3).await;
        assert!(got.starts_with("HTTP/1.1 200"), "{got}");
        assert!(got.contains("content-type: text/event-stream"), "{got}");
        assert!(!got.contains("data:"), "{got}");
    }

    /// Why: an event whose last chunks never came (an append that failed between batches,
    /// a writer killed inside an event) leaves its first chunks in the stream for good. A
    /// tail's reader stands at the start of that event, so a feed opened from there gave
    /// the same batch at once, the read after it found no whole event, and the tail dialled
    /// its node again a hundred times a second, never saying "nothing new". A tail waits
    /// from where its reads stand: for the batch after the chunks it holds. Each feed is a
    /// wait, and each wait ends in "nothing new": the feeds are counted against what the
    /// tail said once it has ended (its node gone), not against what the test read by
    /// then, which a busy machine lets the door run ahead of.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_tail_behind_an_event_that_never_completes_waits_and_says_nothing_is_new() {
        let (_at, node, _dir) = door(|_| {}).await;
        let (via, relay) = relay(node.cfg.listen_tcp.unwrap()).await;
        let (_door, at) = door_to(via, |d| d.keep_alive = Duration::from_millis(100)).await;
        let log = precog_node::proto::LogId {
            stream: "acme/quiet".into(),
            writer: "cut".into(),
            epoch: 1,
        };
        let first = precog_node::chunks::chunks(&[7u8; 100], 60).next().unwrap();
        let b = precog_node::proto::Batch::encode(&log, 0, &[(0, &first[..])]).unwrap();
        assert!(node.append(1, b).await.is_success());
        let (mut s, mut got) = tail(at, ": nothing new\n\n", 5).await;
        // the node goes: the tail's next read fails, it says so and ends, and opens no feed
        relay.abort();
        let mut buf = [0u8; 1024];
        while !got.contains("event: error") {
            let read = tokio::time::timeout(Duration::from_secs(10), s.read(&mut buf));
            let n = read.await.expect("the tail went on").unwrap();
            assert!(n > 0, "closed after {got:?}");
            got.push_str(std::str::from_utf8(&buf[..n]).unwrap());
        }
        let (waits, events) = (
            got.matches(": nothing new\n\n").count(),
            got.matches("data:"),
        );
        assert_eq!(events.count(), 1, "the error alone: {got}");
        let feeds = node.metrics();
        let feeds = feeds
            .lines()
            .find(|l| l.starts_with("precog_requests_total{kind=\"subscribe\",outcome=\"ok\"}"));
        let feeds: u64 = feeds.unwrap().rsplit(' ').next().unwrap().parse().unwrap();
        assert!(
            feeds <= waits as u64 + 3,
            "{feeds} feeds opened for {waits} waits"
        );
    }

    /// Why: each tail holds its stream's arena and a feed from a node, so the tails open at
    /// once are bounded. One past the bound must be told to come back (503), not queued; and
    /// a tail whose client has gone must give its place to the next.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_tail_past_the_door_s_bound_is_refused_until_one_closes() {
        let (at, _node, _dir) = door(|d| {
            d.tails = Arc::new(Semaphore::new(1));
            d.keep_alive = Duration::from_millis(50);
        })
        .await;
        let (first, _) = tail(at, ": nothing new\n\n", 1).await;
        let (_, refused) = tail(at, "}", 1).await;
        assert!(refused.starts_with("HTTP/1.1 503"), "{refused}");
        assert!(
            refused.ends_with(r#"{"code":"unavailable","error":"too many tails open"}"#),
            "{refused}"
        );
        drop(first);
        // (the door learns that the first has gone when it next writes to it)
        let mut got = String::new();
        for _ in 0..100 {
            if got.starts_with("HTTP/1.1 200") {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
            got = tail(at, "\r\n\r\n", 1).await.1;
        }
        assert!(got.starts_with("HTTP/1.1 200"), "{got}");
    }
}

/// The door's owners (`Owners`) against a reference that takes the same steps: the model's
/// rules `epoch_key` and reclaim (`crates/models/src/owned.rs`, F1-5).
#[cfg(test)]
mod model_owners {
    use super::*;
    use proptest::prelude::*;

    #[derive(Clone, Debug)]
    enum Step {
        Claim(usize, u64),
        Get(usize, u64),
        Fail(usize, u64, u64),
    }

    fn step() -> impl Strategy<Value = Step> {
        let (s, e) = (0..5usize, 1..12u64);
        prop_oneof![
            (s.clone(), e.clone()).prop_map(|(s, e)| Step::Claim(s, e)),
            (s.clone(), e.clone()).prop_map(|(s, e)| Step::Get(s, e)),
            (s, e.clone(), e).prop_map(|(s, e, f)| Step::Fail(s, e, f)),
        ]
    }

    /// What `Owners::get` found, its owner as its epoch.
    fn found(f: Found<u64>) -> (&'static str, u64) {
        match f {
            Found::Held(o) => ("held", *o.try_lock().unwrap()),
            Found::Fenced(e) => ("fenced", e),
            Found::Reclaim => ("reclaim", 0),
        }
    }

    /// Stream `s` and its tenant: two tenants, the streams split between them.
    fn name(s: usize) -> String {
        format!("t{}/{s}", s % 2)
    }

    fn tenant(s: usize) -> String {
        format!("t{}", s % 2)
    }

    proptest! {
        /// Why: an owned append must be served by the owner of its own claim's epoch and no
        /// other: an owner of a newer claim would acknowledge a client it fenced (the model's
        /// `MC_owned_gateway_stream_key`), and one rebuilt at the epoch after its owner was
        /// lost can lose acknowledged events (`MC_owned_resume`). Along any claims of two
        /// tenants (in any order of epochs, as claims at once finish), requests and failures,
        /// the door finds what the reference does: the owner claimed at that very epoch while
        /// it has not failed or been put out, `fenced` below the newest epoch it knows, and
        /// `reclaim` otherwise. A tenant's owners are held to `most` (its streams with
        /// the epochs it keeps without one, to twice that); a claim puts out only its own tenant's, and an owner put out keeps
        /// its epoch, so a client it superseded is still fenced.
        #[test]
        fn an_owned_request_is_served_by_its_own_claim_s_owner_or_refused(
            steps in proptest::collection::vec(step(), 1..80),
            most in 1..4usize,
        ) {
            let mut door = Owners::new(most);
            // per stream: the newest epoch, and whether its owner is held
            let mut want: HashMap<usize, (u64, bool)> = HashMap::new();
            for st in steps {
                match st {
                    Step::Claim(s, e) => {
                        let newest = want.get(&s).map_or(0, |w| w.0);
                        let got = door.claimed(&tenant(s), &name(s), e, e);
                        if newest > e {
                            prop_assert_eq!(got, Err(newest));
                        } else {
                            prop_assert_eq!(got, Ok(()));
                            want.insert(s, (e, true));
                        }
                        // an owner put out, or an epoch forgotten: the claiming tenant's alone
                        for (o, w) in want.iter_mut() {
                            match door.held.get(&name(*o)) {
                                Some(d) if d.owner.is_some() => {}
                                Some(d) => {
                                    prop_assert_eq!(d.epoch, w.0, "an epoch put out is kept");
                                    prop_assert!(!w.1 || o % 2 == s % 2, "{} put out by {}", o, s);
                                    w.1 = false;
                                }
                                None => prop_assert_eq!(o % 2, s % 2, "{} forgotten by {}", o, s),
                            }
                        }
                        want.retain(|o, _| door.held.contains_key(&name(*o)));
                    }
                    Step::Get(s, e) => {
                        let want = match want.get(&s) {
                            Some(&(n, _)) if n > e => ("fenced", n),
                            Some(&(n, true)) if n == e => ("held", e),
                            _ => ("reclaim", 0),
                        };
                        prop_assert_eq!(found(door.get(&name(s), e)), want);
                    }
                    Step::Fail(s, e, f) => {
                        door.failed(&name(s), e, f);
                        if let Some(w) = want.get_mut(&s).filter(|w| w.0 == e) {
                            *w = (f.max(e), false);
                        }
                    }
                }
                for t in ["t0", "t1"] {
                    let of = |live: bool| (door.held.values())
                        .filter(|d| d.tenant == t && d.owner.is_some() == live)
                        .count();
                    prop_assert!(of(true) <= most && of(true) + of(false) <= 2 * most, "{}: {} {}", t, of(true), of(false));
                }
            }
        }
    }

    /// Why: an owner a request holds is in the middle of an append: putting it out would
    /// leave that append's client to claim again while it is acknowledged. At the limit, the
    /// tenant's one used longest ago that no request holds goes, and keeps its epoch (its
    /// superseded clients are still fenced); with every one held, none goes. Another
    /// tenant's claims put out none of them.
    #[test]
    fn an_owner_a_request_holds_is_not_put_out() {
        let live = |door: &Owners<u64>, s: &str| door.held[s].owner.is_some();
        // (none held: the one used longest ago goes, a claim and a request each a use; over
        // fresh maps, whose order of iteration differs, so no tie is broken by it)
        for _ in 0..16 {
            let mut door = Owners::new(2);
            door.claimed("t", "a", 1, 1).unwrap();
            door.claimed("t", "b", 1, 1).unwrap();
            assert!(matches!(door.get("a", 1), Found::Held(_)));
            door.claimed("t", "c", 1, 1).unwrap();
            assert!(live(&door, "a") && !live(&door, "b"));
            door.claimed("t", "d", 1, 1).unwrap();
            assert!(
                live(&door, "c") && !live(&door, "a"),
                "claims alone order them"
            );
        }
        // a tenant below its share keeps its owners and epochs, whatever another holds
        let mut door = Owners::new(2);
        door.claimed("t", "a", 1, 1).unwrap();
        door.claimed("t", "b", 1, 1).unwrap();
        door.claimed("t", "c", 1, 1).unwrap();
        door.claimed("u", "x", 1, 1).unwrap();
        door.claimed("u", "y", 1, 1).unwrap();
        assert!(
            live(&door, "x") && live(&door, "y"),
            "u's own owners, at its share"
        );
        door.claimed("t", "d", 1, 1).unwrap();
        assert!(
            matches!(door.get("a", 0), Found::Fenced(1)),
            "t's epochs, below twice its share"
        );
        let mut door = Owners::new(2);
        door.claimed("t", "a", 1, 1).unwrap();
        door.claimed("t", "b", 1, 1).unwrap();
        assert!(matches!(door.get("a", 1), Found::Held(_)));
        door.claimed("t", "c", 1, 1).unwrap();
        assert!(live(&door, "a") && !live(&door, "b"));
        assert!(matches!(door.get("b", 0), Found::Fenced(1)));
        assert!(matches!(door.get("b", 1), Found::Reclaim));
        door.claimed("t", "a", 2, 2).unwrap();
        door.claimed("t", "d", 1, 1).unwrap();
        assert!(live(&door, "a") && !live(&door, "c") && live(&door, "d"));
        // another tenant's claims: t's owners stay
        for s in ["x", "y", "z"] {
            door.claimed("u", s, 1, 1).unwrap();
        }
        assert!(live(&door, "a") && live(&door, "d"));
        // past `2 * most` streams of the tenant's, the epoch without an owner used longest
        // ago is forgotten
        door.claimed("t", "e", 1, 1).unwrap();
        assert!(!door.held.contains_key("b") && !live(&door, "c") && !live(&door, "a"));
        assert!(live(&door, "d") && live(&door, "e"));

        let mut door = Owners::new(2);
        door.claimed("t", "a", 1, 1).unwrap();
        door.claimed("t", "b", 1, 1).unwrap();
        let Found::Held(a) = door.get("a", 1) else {
            panic!("a")
        };
        door.claimed("t", "c", 1, 1).unwrap();
        assert!(live(&door, "a") && !live(&door, "b"));
        let Found::Held(c) = door.get("c", 1) else {
            panic!("c")
        };
        door.claimed("t", "d", 1, 1).unwrap();
        let held = door.held.values().filter(|d| d.owner.is_some()).count();
        assert_eq!(held, 3, "every owner held: none put out");
        drop((a, c));
    }
}
