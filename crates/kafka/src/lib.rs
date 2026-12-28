//! An experimental Kafka wire-protocol listener over Leader0's owned streams, off unless
//! an operator runs `leader0-kafka`.
//!
//! Each `(topic, partition)` of a prefix is the owned stream `{prefix}kafka/{topic}/{partition}`
//! (`leader0_client::owned::Owner`): its sequence numbers are the partition's offsets, dense from
//! 0, and a record is acknowledged once a majority of the stream's nodes hold it. The topic
//! catalog, the committed offsets and the producer ids are owned streams too (`tenant`).
//!
//! A client signs in with SASL/PLAIN (`SaslHandshake` v1, `SaslAuthenticate`), its password a
//! token the edition's `admit::Admission` takes (Core's: the operator's one token), and sees only
//! the topics under that token's prefix. Before that the listener serves `ApiVersions` and SASL
//! alone, and closes the connection on anything else. Before each request of a signed-in
//! connection the token is checked again (`Admission::recheck`). What the listener serves and
//! refuses, at which versions, and why, and what keeps it experimental:
//! docs/KAFKA-COMPATIBILITY.md.

pub mod admit;
pub mod batch;
mod clock;
pub mod codec;
mod commit;
pub mod group;
pub mod producer;
pub mod tenant;

pub use batch::{
    BatchDecodeError, Compression, KafkaRecord, MAX_RECORDS_BYTES, decode_envelope,
    decode_record_batches, encode_envelope, encode_record_batch, encode_record_batch_with_codec,
};

use admit::{Admission, Grant, Refused, Use};
use anyhow::{Context, Result, ensure};
use bytes::{BufMut, Bytes, BytesMut};
use codec::*;
use futures::stream::{FuturesOrdered, StreamExt};
use leader0_wire::serve::TlsConfig;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, UNIX_EPOCH};
use tenant::{OffsetCommitEntry, Position, Tenant};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::{Mutex, Notify, OwnedSemaphorePermit, Semaphore, mpsc, oneshot};

/// The largest request the listener reads (Kafka's `socket.request.max.bytes`, 100 MiB): a
/// longer one's connection is closed before its bytes are read. A Produce of 16 partitions of
/// 1 MiB is over 8 MiB, and a client whose connection closes retries the same request.
pub const MAX_REQUEST_BYTES: usize = 100 << 20;
/// The largest request of a client that has not signed in (ApiVersions, SASL: Kafka's 512 KiB):
/// it holds room in the request budget for its body before it has proved who it is.
pub const MAX_UNSIGNED_BYTES: usize = 512 << 10;
/// The most partitions one Fetch names: each is a read and an answer outside the request budget.
const MAX_FETCH_PARTITIONS: usize = 10_000;
/// The longest a Fetch waits for records, whatever it asks.
const MAX_FETCH_WAIT: Duration = Duration::from_secs(5);
/// The most a Fetch answers, whatever it asks.
const MAX_FETCH_BYTES: usize = 8 << 20;
/// How long a failed SASL authentication waits before its answer (Kafka's
/// `connection.failed.authentication.delay.ms`): a guess costs a connection and this.
const AUTH_FAILURE_DELAY: Duration = Duration::from_millis(100);

/// A signed-in token's grant, of admission `A`.
pub type Granted<A> = Grant<<A as Admission>::Tenant>;

/// The listener's settings, as `leader0-kafka`'s config file holds them (JSON).
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// Where Kafka clients connect.
    pub listen: SocketAddr,
    /// The `host:port` the listener tells its clients to connect to (`Metadata`,
    /// `FindCoordinator`): a load balancer's or a DNS name's. Unset: the address it listens on.
    #[serde(default)]
    pub advertised_addr: Option<String>,
    /// Where the listener serves Prometheus text (`GET /metrics`, docs/METRICS.md). Unset:
    /// nowhere.
    #[serde(default)]
    pub listen_metrics: Option<SocketAddr>,
    /// The listener's certificate and key. Without them it listens in the clear, which is for
    /// loopback and for a TLS terminator in front of it.
    #[serde(default)]
    pub tls: Option<TlsConfig>,
    /// The cluster's nodes, and the token the listener is to them: one that reaches `prefix`.
    pub nodes: Vec<String>,
    pub node_token: String,
    /// Core's admission (`admit::Operator`): the one token Kafka clients sign in with (their
    /// SASL/PLAIN password), and the stream prefix their topics are under.
    pub token: String,
    pub prefix: String,
    /// Bytes of requests the listener holds at once: a request's length is reserved before its
    /// body is read, and one over it closes its connection.
    #[serde(default = "inflight_bytes")]
    pub inflight_bytes: usize,
    /// How long the listener waits for a node's answer.
    #[serde(default = "rpc_timeout_ms")]
    pub rpc_timeout_ms: u64,
    /// Connections served at once: past it a connection waits to be accepted.
    #[serde(default = "max_conns")]
    pub max_conns: usize,
    /// How long a connection that has not signed in, or is part way through a request, has
    /// for its next bytes.
    #[serde(default = "body_timeout_ms")]
    pub body_timeout_ms: u64,
    /// How long the listener waits for a client to take any of an answer's bytes before it
    /// drops the connection.
    #[serde(default = "write_timeout_ms")]
    pub write_timeout_ms: u64,
    /// Idle partition claims (owners) the listener keeps: past it the one idle longest goes,
    /// and its partition's next request takes the stream over again.
    #[serde(default = "open_streams")]
    pub open_streams: usize,
}

fn inflight_bytes() -> usize {
    256 << 20
}
fn rpc_timeout_ms() -> u64 {
    1500
}
fn max_conns() -> usize {
    1024
}
fn body_timeout_ms() -> u64 {
    30_000
}
fn write_timeout_ms() -> u64 {
    30_000
}
fn open_streams() -> usize {
    10_000
}

impl Config {
    /// Why the listener refuses `self`, if it does: a token or prefix that would not confine
    /// its clients, or the nodes' own token given to them.
    pub fn check(&self) -> Result<()> {
        ensure!(!self.nodes.is_empty(), "no nodes");
        ensure!(!self.token.is_empty(), "an empty token");
        ensure!(
            self.prefix.ends_with(['/', '.']),
            "prefix {:?} must end in / or . (it would reach other prefixes' streams)",
            self.prefix
        );
        ensure!(
            self.token != self.node_token,
            "the clients' token is the nodes' token: give them one of their own"
        );
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// What the listener counts (`/metrics`, docs/METRICS.md "The Kafka listener")

/// The listener's counters, which its `/metrics` shows (`render`).
pub struct Counts {
    open: AtomicU64,
    connections: AtomicU64,
    received: AtomicU64,
    sent: AtomicU64,
    /// Requests by API key (`0..64`; others count at 63, `other`).
    requests: [AtomicU64; 64],
    /// Error codes answered, by API key and code.
    errors: parking_lot::Mutex<BTreeMap<(i16, i16), u64>>,
    /// Connections the listener closed, by why.
    closed: parking_lot::Mutex<BTreeMap<&'static str, u64>>,
}

impl Default for Counts {
    fn default() -> Self {
        Counts {
            open: AtomicU64::new(0),
            connections: AtomicU64::new(0),
            received: AtomicU64::new(0),
            sent: AtomicU64::new(0),
            requests: std::array::from_fn(|_| AtomicU64::new(0)),
            errors: Default::default(),
            closed: Default::default(),
        }
    }
}

impl Counts {
    fn request(&self, key: i16) {
        let i = usize::try_from(key).unwrap_or(63).min(63);
        self.requests[i].fetch_add(1, Ordering::Relaxed);
    }

    fn errors(&self, key: i16, codes: &[i16]) {
        let mut e = self.errors.lock();
        for &c in codes {
            *e.entry((key, c)).or_default() += 1;
        }
    }

    fn closed(&self, why: &'static str) {
        *self.closed.lock().entry(why).or_default() += 1;
    }

    /// The counters as Prometheus text.
    pub fn render(&self, out: &mut String) {
        use std::fmt::Write;
        let load = |a: &AtomicU64| a.load(Ordering::Relaxed);
        let mut line = |name: &str, kind: &str, rows: Vec<(String, u64)>| {
            let _ = writeln!(out, "# TYPE {name} {kind}");
            for (labels, v) in rows {
                let _ = writeln!(out, "{name}{labels} {v}");
            }
        };
        let one = |a: &AtomicU64| vec![(String::new(), load(a))];
        line("leader0_kafka_connections", "gauge", one(&self.open));
        let total = one(&self.connections);
        line("leader0_kafka_connections_total", "counter", total);
        let received = one(&self.received);
        line("leader0_kafka_received_bytes_total", "counter", received);
        line("leader0_kafka_sent_bytes_total", "counter", one(&self.sent));
        let mut by_kind = BTreeMap::<&str, u64>::new();
        for (k, a) in self.requests.iter().enumerate() {
            if load(a) > 0 {
                *by_kind.entry(api_name(k as i16)).or_default() += load(a);
            }
        }
        let rows = by_kind.into_iter();
        let rows = rows.map(|(k, n)| (format!("{{kind=\"{k}\"}}"), n));
        line("leader0_kafka_requests_total", "counter", rows.collect());
        let mut errs = BTreeMap::<(&str, &str), u64>::new();
        for (&(k, c), &n) in self.errors.lock().iter() {
            *errs.entry((api_name(k), error_name(c))).or_default() += n;
        }
        let rows = errs.into_iter();
        let rows = rows.map(|((k, o), n)| (format!("{{kind=\"{k}\",outcome=\"{o}\"}}"), n));
        line("leader0_kafka_errors_total", "counter", rows.collect());
        let closed = self.closed.lock();
        let rows = closed
            .iter()
            .map(|(o, &n)| (format!("{{outcome=\"{o}\"}}"), n));
        line("leader0_kafka_closed_total", "counter", rows.collect());
    }
}

// ---------------------------------------------------------------------------
// The listener

pub struct Door<A: Admission> {
    cfg: Config,
    admit: A,
    client: leader0_client::Client,
    epochs: Arc<AtomicU64>,
    /// Each prefix's state, by the token its requests reach the nodes with (`Grant::token`).
    // Limitation: a prefix's state is a token's: two of its tokens or keys at once are two
    // writers of its streams, as two listeners are (their owners fence each other's, and neither
    // sees the other's catalog or groups); one state a prefix if a tenant's clients share one
    tenants: Mutex<HashMap<Held, Arc<Tenant>>>,
    conns: Arc<Semaphore>,
    admitted: leader0_wire::rpc::Meter,
    pub counts: Counts,
}

/// How long a request's body has to arrive: `wait`, and a second for each MiB (a link of 1 MiB/s
/// at least gets a request of any size through).
fn body_wait(wait: Duration, len: usize) -> Duration {
    wait + Duration::from_millis((len >> 10) as u64)
}

/// A connection's sign-in.
#[derive(Default, Clone)]
struct Session {
    /// A `SaslHandshake` for PLAIN came, and its `SaslAuthenticate` not yet.
    handshake: bool,
    token: Option<String>,
}

/// A request read, with its room in the listener's request budget (held until it is answered).
struct Frame {
    body: Vec<u8>,
    room: OwnedSemaphorePermit,
}

/// The most requests of a connection read ahead of the one being answered, and served together.
const PIPELINE: usize = 16;

/// Whether a request frame is a Produce (its header starts with its API key).
fn is_produce(frame: &[u8]) -> bool {
    frame.len() >= 2 && i16::from_be_bytes([frame[0], frame[1]]) == PRODUCE
}

/// A Produce's place among its connection's: its partitions are queued for their appends once
/// the Produce before it on the connection has queued its own, so that the log takes a client's
/// batches in the order it sent them (a producer's sequence numbers meet the index in that
/// order; `commit`). The request before it that ends in any way, its answer an error or not,
/// lets the next go.
struct Gate {
    prev: Option<oneshot::Receiver<()>>,
    next: Option<oneshot::Sender<()>>,
}

impl Gate {
    fn none() -> Self {
        Gate {
            prev: None,
            next: None,
        }
    }

    /// Waits for the request before.
    async fn enter(&mut self) {
        if let Some(prev) = self.prev.take() {
            // (a dropped sender is as good: that request is over)
            let _ = prev.await;
        }
    }

    /// Lets the request after go.
    fn leave(&mut self) {
        if let Some(next) = self.next.take() {
            let _ = next.send(());
        }
    }
}

/// A request that ends before it queued its partitions (a refused header, a parse error)
/// lets the next go only once the one before it has: else the next would be queued ahead of
/// a request that came first.
impl Drop for Gate {
    fn drop(&mut self) {
        let Some(next) = self.next.take() else { return };
        match (self.prev.take(), tokio::runtime::Handle::try_current()) {
            (Some(prev), Ok(rt)) => {
                // (a dropped one is as good as a sent one: that request is over)
                rt.spawn(async move { drop((prev.await, next.send(()))) });
            }
            _ => {
                let _ = next.send(());
            }
        }
    }
}

/// What a request comes to: an answer, none (`acks = 0`), or the connection closed, with an
/// answer first or not, and why (`leader0_kafka_closed_total{outcome}`).
enum Step {
    Answer(Bytes),
    Silent,
    Close(Option<Bytes>, &'static str),
}

/// What follows a handler's answer: none (`acks = 0`), or the connection closed.
enum After {
    Silent,
    CloseAfter(&'static str),
}
use After::*;

/// Where the listener says it is (`Metadata`, `FindCoordinator`).
struct Advertised {
    host: String,
    port: i32,
}

/// A prefix's state's key: the prefix, and the token it reaches the nodes with.
type Held = (String, Option<String>);

/// The listener's and its metrics' addresses, as bound.
pub struct Bound {
    pub kafka: SocketAddr,
    pub metrics: Option<SocketAddr>,
}

impl<A: Admission> Door<A> {
    /// The listener of `cfg`, with `admit` deciding who signs in, connected to `cfg.nodes`.
    pub fn open(cfg: Config, admit: A) -> Result<Arc<Self>> {
        let timeout = Duration::from_millis(cfg.rpc_timeout_ms);
        let client =
            leader0_client::Client::connect_with_timeout(&cfg.nodes, &cfg.node_token, timeout)
                .context("nodes")?;
        // (epochs from the wall clock in ns: a restarted listener's are above its last run's)
        let epoch = crate::clock::system_now().duration_since(UNIX_EPOCH);
        let epoch = epoch.map_or(1, |d| d.as_nanos() as u64).max(1);
        Ok(Arc::new(Self {
            admitted: leader0_wire::rpc::Meter::new(cfg.inflight_bytes),
            conns: Arc::new(Semaphore::new(cfg.max_conns.max(1))),
            cfg,
            admit,
            client,
            epochs: Arc::new(AtomicU64::new(epoch)),
            tenants: Mutex::new(HashMap::new()),
            counts: Counts::default(),
        }))
    }

    /// Binds the listener (and its metrics, if configured) and serves them on tasks of their
    /// own.
    pub async fn spawn(self: &Arc<Self>) -> Result<Bound> {
        let l = TcpListener::bind(self.cfg.listen).await;
        let l = l.with_context(|| format!("bind kafka {}", self.cfg.listen))?;
        let bound = l.local_addr()?;
        let advertised = self.cfg.advertised_addr.clone();
        let adv = Arc::new(split_host_port(&advertised.unwrap_or_default(), bound));
        let tls = match &self.cfg.tls {
            Some(t) => Some(leader0_wire::transport::acceptor(&t.cert, &t.key)?),
            None => None,
        };
        tracing::warn!(
            "kafka listener (experimental: docs/KAFKA-COMPATIBILITY.md) on {bound}, advertising \
             {}:{}",
            adv.host,
            adv.port
        );
        let stall = Duration::from_millis(self.cfg.write_timeout_ms.max(1));
        let door = Arc::clone(self);
        tokio::spawn(async move {
            // (past `max_conns` a connection waits to be accepted, and holds nothing here)
            while let Ok(place) = door.conns.clone().acquire_owned().await {
                let (s, peer) = accepted(&l).await;
                let _ = s.set_nodelay(true);
                // (a client that takes none of its answers is dropped: `write_timeout_ms`)
                let s = leader0_wire::serve::Stalled::new(s, stall);
                let (door, tls, adv) = (Arc::clone(&door), tls.clone(), Arc::clone(&adv));
                tokio::spawn(async move {
                    let _place = place;
                    door.counts.connections.fetch_add(1, Ordering::Relaxed);
                    door.counts.open.fetch_add(1, Ordering::Relaxed);
                    let peer = peer.to_string();
                    let served = match tls {
                        None => door.serve_conn(s, &peer, &adv).await,
                        Some(tls) => {
                            let hs = tokio::time::timeout(Duration::from_secs(5), tls.accept(s));
                            match hs.await {
                                Ok(Ok(s)) => door.serve_conn(s, &peer, &adv).await,
                                _ => Err(anyhow::anyhow!("no TLS handshake")),
                            }
                        }
                    };
                    if let Err(e) = served {
                        tracing::debug!("kafka: connection from {peer}: {e:#}");
                    }
                    door.counts.open.fetch_sub(1, Ordering::Relaxed);
                });
            }
        });
        let metrics = match self.cfg.listen_metrics {
            Some(at) => Some(self.spawn_metrics(at).await?),
            None => None,
        };
        Ok(Bound {
            kafka: bound,
            metrics,
        })
    }

    /// Serves `GET /metrics` (any request, in fact) on `at`: the counters as Prometheus text.
    async fn spawn_metrics(self: &Arc<Self>, at: SocketAddr) -> Result<SocketAddr> {
        let l = TcpListener::bind(at).await;
        let l = l.with_context(|| format!("bind metrics {at}"))?;
        let bound = l.local_addr()?;
        let door = Arc::clone(self);
        tokio::spawn(async move {
            while let Ok((mut s, _)) = l.accept().await {
                let door = Arc::clone(&door);
                tokio::spawn(async move {
                    // (the request's head, whatever it is: one read, 5 s at most)
                    let mut head = [0u8; 1024];
                    let read = s.read(&mut head);
                    let _ = tokio::time::timeout(Duration::from_secs(5), read).await;
                    let mut body = String::new();
                    door.counts.render(&mut body);
                    let answer = format!(
                        "HTTP/1.0 200 OK\r\ncontent-type: text/plain; version=0.0.4\r\n\
                         content-length: {}\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = s.write_all(answer.as_bytes()).await;
                    let _ = s.shutdown().await;
                });
            }
        });
        Ok(bound)
    }

    /// The state of `prefix` as `token` (`Grant::token`) reaches the nodes, read back from its
    /// streams on first use.
    async fn tenant(&self, prefix: &str, token: &Option<String>) -> Result<Arc<Tenant>> {
        let mut tenants = self.tenants.lock().await;
        let key = (prefix.to_string(), token.clone());
        let st = match tenants.get(&key) {
            Some(st) => Arc::clone(st),
            None => {
                let mc = match token {
                    None => Arc::clone(self.client.mesh()),
                    Some(t) => {
                        let timeout = Duration::from_millis(self.cfg.rpc_timeout_ms);
                        let c = leader0_client::Client::connect_with_timeout(
                            &self.cfg.nodes,
                            t,
                            timeout,
                        );
                        Arc::clone(c.context("nodes")?.mesh())
                    }
                };
                let st = Tenant::new(
                    mc,
                    key.0.clone(),
                    Arc::clone(&self.epochs),
                    self.cfg.open_streams,
                );
                Arc::clone(tenants.entry(key).or_insert(Arc::new(st)))
            }
        };
        drop(tenants);
        st.hydrate().await?;
        Ok(st)
    }

    async fn serve_conn<S: AsyncRead + AsyncWrite + Unpin>(
        &self,
        sock: S,
        peer: &str,
        adv: &Advertised,
    ) -> Result<()> {
        // (one future reads the next requests while another answers the ones read: a client
        // pipelines up to 5 a connection, and a Produce is answered once its records are stored,
        // not before the next is read)
        let (rd, wr) = tokio::io::split(sock);
        let signed = AtomicBool::new(false);
        let settled = Notify::new();
        let (tx, rx) = mpsc::channel(PIPELINE);
        let reader = self.read_frames(rd, tx, peer, &signed, &settled);
        let answers = self.answer_frames(wr, rx, peer, adv, &signed, &settled);
        tokio::pin!(reader, answers);
        let mut reading = true;
        loop {
            tokio::select! {
                // (the reader ends on its own at the client's end or a request it closes on:
                // what it handed over is answered first)
                _ = &mut reader, if reading => reading = false,
                r = &mut answers => return r,
            }
        }
    }

    /// Reads a connection's requests, each admitted before its body is read, and hands them
    /// over, until the connection ends or a request closes it.
    async fn read_frames<R: AsyncRead + Unpin>(
        &self,
        mut sock: R,
        tx: mpsc::Sender<Frame>,
        peer: &str,
        signed: &AtomicBool,
        settled: &Notify,
    ) -> Option<()> {
        // (a client that has not signed in, or is part way through a request, has this long
        // for its next bytes: it holds no connection longer)
        let wait = Duration::from_millis(self.cfg.body_timeout_ms.max(1));
        loop {
            let mut len = [0u8; 4];
            let read = sock.read_exact(&mut len);
            let read = match signed.load(Ordering::Acquire) {
                true => read.await,
                false => match tokio::time::timeout(wait, read).await {
                    Ok(r) => r,
                    Err(_) => {
                        self.counts.closed("idle_unauthenticated");
                        return None;
                    }
                },
            };
            if read.is_err() {
                return None;
            }
            let len = i32::from_be_bytes(len);
            let most = match signed.load(Ordering::Acquire) {
                true => MAX_REQUEST_BYTES,
                false => MAX_UNSIGNED_BYTES,
            };
            let limit = most.min(self.admitted.limit());
            if len <= 0 || len as usize > limit {
                self.counts.closed("oversized");
                tracing::warn!(
                    "kafka: a request of {len} bytes from {peer} is over the listener's limit of \
                     {limit} bytes: connection closed"
                );
                return None;
            }
            // (room is reserved before the body is allocated, and the wait for it is within
            // the body's deadline)
            let deadline = crate::clock::now() + body_wait(wait, len as usize);
            let room = tokio::time::timeout_at(deadline, self.admitted.admit(len as usize));
            let Ok(Some(room)) = room.await else {
                self.counts.closed("overloaded");
                return None;
            };
            let mut body = vec![0u8; len as usize];
            match tokio::time::timeout_at(deadline, sock.read_exact(&mut body)).await {
                Ok(Ok(_)) => {}
                Ok(Err(_)) => return None,
                Err(_) => {
                    self.counts.closed("slow_request");
                    return None;
                }
            }
            let received = 4 + len as u64;
            self.counts.received.fetch_add(received, Ordering::Relaxed);
            let unsigned = !signed.load(Ordering::Acquire);
            tx.send(Frame { body, room }).await.ok()?;
            // (what a client that has not signed in sends may sign it in: the next request is
            // read, and its limits chosen, once that one is answered)
            if unsigned {
                settled.notified().await;
            }
        }
    }

    /// Answers a connection's requests in the order they came. A Produce of a signed-in client
    /// is served while the ones after it are read and served too (at most `PIPELINE`), and
    /// answered in order; its partitions are queued in the order the requests came
    /// (`Gate`). Any other request waits for those before it, and is served alone, as a
    /// request was before any ran together.
    async fn answer_frames<W: AsyncWrite + Unpin>(
        &self,
        mut sock: W,
        mut rx: mpsc::Receiver<Frame>,
        peer: &str,
        adv: &Advertised,
        signed: &AtomicBool,
        settled: &Notify,
    ) -> Result<()> {
        let mut session = Session::default();
        let mut flight = FuturesOrdered::new();
        let mut last: Option<oneshot::Receiver<()>> = None;
        let mut reading = true;
        // (a request that is not one to run with others, held until those before it are answered)
        let mut barrier: Option<Frame> = None;
        loop {
            tokio::select! {
                Some(step) = flight.next(), if !flight.is_empty() => {
                    if self.finish(&mut sock, step).await? {
                        return Ok(());
                    }
                }
                frame = rx.recv(), if reading && barrier.is_none() && flight.len() < PIPELINE => {
                    let Some(frame) = frame else {
                        reading = false;
                        continue;
                    };
                    if session.token.is_some() && is_produce(&frame.body) {
                        let Frame { body, room } = frame;
                        let (next, after) = oneshot::channel();
                        let gate = Gate { prev: last.replace(after), next: Some(next) };
                        let mut snapshot = session.clone();
                        flight.push_back(async move {
                            let _room = room;
                            self.dispatch(&body, &mut snapshot, peer, adv, gate).await
                        });
                    } else {
                        barrier = Some(frame);
                    }
                }
                // (those before it are answered: it is served alone)
                _ = std::future::ready(()), if barrier.is_some() && flight.is_empty() => {
                    let Some(Frame { body, room }) = barrier.take() else { continue };
                    last = None;
                    let step = self.dispatch(&body, &mut session, peer, adv, Gate::none()).await;
                    drop(room);
                    signed.store(session.token.is_some(), Ordering::Release);
                    settled.notify_one();
                    if self.finish(&mut sock, step).await? {
                        return Ok(());
                    }
                }
                // (the client's end, and nothing left to answer)
                else => return Ok(()),
            }
        }
    }

    /// Writes a request's answer. Whether the connection is closed now.
    async fn finish<W: AsyncWrite + Unpin>(&self, sock: &mut W, step: Step) -> Result<bool> {
        let (answer, why) = match step {
            Step::Answer(b) => (Some(b), None),
            Step::Silent => (None, None),
            Step::Close(b, why) => (b, Some(why)),
        };
        if let Some(body) = answer {
            let mut out = BytesMut::with_capacity(4 + body.len());
            out.put_i32(body.len() as i32);
            out.put_slice(&body);
            self.counts
                .sent
                .fetch_add(out.len() as u64, Ordering::Relaxed);
            sock.write_all(&out).await?;
        }
        if let Some(why) = why {
            self.counts.closed(why);
            let _ = sock.shutdown().await;
            return Ok(true);
        }
        Ok(false)
    }

    async fn dispatch(
        &self,
        frame: &[u8],
        session: &mut Session,
        peer: &str,
        adv: &Advertised,
        gate: Gate,
    ) -> Step {
        let mut cur = frame;
        let Ok(h) = parse_request_header(&mut cur) else {
            tracing::warn!("kafka: a request from {peer} with no header that parses: closed");
            return Step::Close(None, "malformed");
        };
        self.counts.request(h.api_key);
        let client = h.client_id.as_deref().unwrap_or("-");
        if h.api_key == API_VERSIONS {
            return Step::Answer(self.answer(&h, api_versions(h.api_version)));
        }
        let Some(flex) = served(h.api_key, h.api_version) else {
            tracing::warn!(
                "kafka: {client} from {peer} asked for {} v{}, which this listener does not \
                 serve: connection closed (docs/KAFKA-COMPATIBILITY.md)",
                api_name(h.api_key),
                h.api_version
            );
            return Step::Close(None, "unsupported");
        };
        let mut r = Rd::new(cur, flex);
        let mut w = Wr::new(flex);
        let done = match h.api_key {
            SASL_HANDSHAKE => sasl_handshake(&mut r, &mut w, session).map(|()| None),
            SASL_AUTHENTICATE => {
                self.sasl_authenticate(h.api_version, &mut r, &mut w, session, peer, client)
                    .await
            }
            _ => {
                // (the token again, before each request: a revoked one's connection does not
                // outlast it, nor does a changed grant's)
                let current = match session.token.as_deref() {
                    Some(token) => self.admit.recheck(token).await,
                    None => None,
                };
                let Some(grant) = current else {
                    tracing::warn!(
                        "kafka: unauthenticated {} from {client} at {peer}: connection closed \
                         (sign in with SASL/PLAIN first)",
                        api_name(h.api_key)
                    );
                    return Step::Close(None, "unauthenticated");
                };
                self.serve(&h, &mut r, &mut w, &grant, adv, gate).await
            }
        };
        match done {
            Err(e) => {
                tracing::warn!(
                    "kafka: {} v{} from {client} at {peer} refused: {e:#}: connection closed",
                    api_name(h.api_key),
                    h.api_version
                );
                self.counts.errors(h.api_key, &w.errs);
                Step::Close(None, "malformed")
            }
            Ok(Some(Silent)) => {
                self.counts.errors(h.api_key, &w.errs);
                Step::Silent
            }
            Ok(Some(CloseAfter(why))) => Step::Close(Some(self.answer(&h, w)), why),
            Ok(None) => Step::Answer(self.answer(&h, w)),
        }
    }

    /// The answer to `h` of body `w`, its errors counted.
    fn answer(&self, h: &RequestHeader, w: Wr) -> Bytes {
        self.counts.errors(h.api_key, &w.errs);
        let mut out = BytesMut::with_capacity(5 + w.b.len());
        out.put_i32(h.correlation_id);
        if flexible_response_header(h.api_key, w.flex) {
            out.put_u8(0);
        }
        out.put_slice(&w.b);
        out.freeze()
    }

    async fn sasl_authenticate(
        &self,
        version: i16,
        r: &mut Rd<'_>,
        w: &mut Wr,
        session: &mut Session,
        peer: &str,
        client: &str,
    ) -> Result<Option<After>> {
        let auth = r.bytes()?;
        r.tags()?;
        let handshake = std::mem::take(&mut session.handshake);
        let token = match (handshake, parse_sasl_plain(auth)) {
            (true, Some((_user, token))) => {
                (self.admit.sign_in(token).await).map(|_| token.to_owned())
            }
            _ => None,
        };
        let code = match (&token, handshake) {
            (Some(_), _) => 0,
            (None, false) => ILLEGAL_SASL_STATE,
            (None, true) => SASL_AUTHENTICATION_FAILED,
        };
        if code != 0 {
            tracing::warn!(
                "kafka: {client} at {peer} failed to sign in ({}): connection closed",
                error_name(code)
            );
            tokio::time::sleep(AUTH_FAILURE_DELAY).await;
        }
        w.err(code);
        let why = "Authentication failed: invalid credentials or SASL state";
        w.nstring((code != 0).then_some(why));
        w.nbytes(Some(&[]));
        if version >= 1 {
            w.i64(0); // session_lifetime_ms: no re-authentication asked
        }
        w.tags();
        Ok(match token {
            Some(t) => {
                session.token = Some(t);
                None
            }
            None => Some(CloseAfter("auth_failed")),
        })
    }

    /// A signed-in client's request.
    async fn serve(
        &self,
        h: &RequestHeader,
        r: &mut Rd<'_>,
        w: &mut Wr,
        grant: &Granted<A>,
        adv: &Advertised,
        gate: Gate,
    ) -> Result<Option<After>> {
        let state = self.tenant(&grant.prefix, &grant.token).await?;
        self.admit.used(&grant.tenant, Use::Requests, 1);
        let (v, a) = (h.api_version, &self.admit);
        match h.api_key {
            JOIN_GROUP | SYNC_GROUP | HEARTBEAT | LEAVE_GROUP => {
                state.membership(h.api_key, v, r, w, grant.read).await?
            }
            INIT_PRODUCER_ID => state.init_producer(r, w, a, grant).await?,
            METADATA => metadata(v, r, w, &state, adv)?,
            CREATE_TOPICS => create_topics(v, r, w, &state, a, grant).await?,
            DELETE_TOPICS => delete_topics(v, r, w, grant)?,
            PRODUCE => return produce(v, r, w, &state, a, grant, gate).await,
            FETCH => fetch(v, r, w, &state, a, grant).await?,
            LIST_OFFSETS => list_offsets(v, r, w, &state, a, grant).await?,
            FIND_COORDINATOR => find_coordinator(v, r, w, adv)?,
            OFFSET_COMMIT => offset_commit(v, r, w, &state, a, grant).await?,
            // (OFFSET_FETCH: every other key served has its arm above, or is answered before
            // a sign-in: `codec::APIS`)
            _ => offset_fetch(v, r, w, &state, grant)?,
        }
        Ok(None)
    }
}

/// The next connection `l` accepts: one that fails (the process out of descriptors, a client
/// gone before it was accepted) is not one.
async fn accepted(l: &TcpListener) -> (tokio::net::TcpStream, SocketAddr) {
    loop {
        if let Ok(a) = l.accept().await {
            return a;
        }
    }
}

/// `host:port` as advertised: the address bound, if `addr` is not one.
fn split_host_port(addr: &str, fallback: SocketAddr) -> Advertised {
    match addr.rsplit_once(':').map(|(h, p)| (h, p.parse::<i32>())) {
        Some((h, Ok(port))) => Advertised {
            host: h.trim_start_matches('[').trim_end_matches(']').to_string(),
            port,
        },
        _ => Advertised {
            host: fallback.ip().to_string(),
            port: fallback.port() as i32,
        },
    }
}

// ---------------------------------------------------------------------------
// The handlers. Each reads its request in the version's encoding (`Rd`) and writes its answer
// (`Wr`); a request that does not parse is an `Err`, which closes the connection.

fn api_versions(version: i16) -> Wr {
    // (a version past ours: v0's answer with UNSUPPORTED_VERSION and what we serve, KIP-511)
    let known = (0..=3).contains(&version);
    let mut w = Wr::new(known && version >= 3);
    w.err(if known { 0 } else { UNSUPPORTED_VERSION });
    w.array(APIS.len());
    for &(key, min, max, _) in APIS {
        w.i16(key);
        w.i16(min);
        w.i16(max);
        w.tags();
    }
    if known && version >= 1 {
        w.i32(0); // throttle_time_ms
    }
    w.tags();
    w
}

fn sasl_handshake(r: &mut Rd, w: &mut Wr, session: &mut Session) -> Result<()> {
    let mech = r.string()?;
    let code = match (session.token.is_some(), mech == "PLAIN") {
        (true, _) => ILLEGAL_SASL_STATE,
        (false, true) => 0,
        (false, false) => UNSUPPORTED_SASL_MECHANISM,
    };
    session.handshake = code == 0;
    w.err(code);
    w.array(1);
    w.string("PLAIN");
    Ok(())
}

fn metadata(v: i16, r: &mut Rd<'_>, w: &mut Wr, state: &Tenant, adv: &Advertised) -> Result<()> {
    // (v0: an empty list is every topic; v1 on: null is every topic, empty is none)
    let n = match v >= 1 {
        true => r.narray(2)?,
        false => Some(r.array(2)?),
    };
    let mut asked: Option<Vec<Option<String>>> = None;
    if let Some(n) = n.filter(|&n| v >= 1 || n > 0) {
        let mut names = Vec::with_capacity(n);
        for _ in 0..n {
            if v >= 10 {
                r.uuid()?;
            }
            names.push(match v >= 12 {
                true => r.nstring()?,
                false => Some(r.string()?),
            });
            r.tags()?;
        }
        asked = Some(names);
    }
    if v >= 4 {
        let _allow_auto_topic_creation = r.bool()?; // (topics come from CreateTopics alone)
    }
    if (8..=10).contains(&v) {
        let _include_cluster_authorized_operations = r.bool()?;
    }
    if v >= 8 {
        let _include_topic_authorized_operations = r.bool()?;
    }
    r.tags()?;

    let topics: Vec<(Option<String>, i32)> = {
        let known = state.topics.read();
        match asked {
            None => known.iter().map(|(t, &n)| (Some(t.clone()), n)).collect(),
            Some(names) => (names.into_iter())
                .map(|t| {
                    let n = t.as_ref().and_then(|t| known.get(t)).copied();
                    (t, n.unwrap_or(0))
                })
                .collect(),
        }
    };
    if v >= 3 {
        w.i32(0); // throttle_time_ms
    }
    w.array(1); // one broker: this listener, node 0
    w.i32(0);
    w.string(&adv.host);
    w.i32(adv.port);
    if v >= 1 {
        w.nstring(None); // rack
    }
    w.tags();
    if v >= 2 {
        w.nstring(Some("leader0")); // cluster_id
    }
    if v >= 1 {
        w.i32(0); // controller_id
    }
    w.array(topics.len());
    for (name, parts) in topics {
        w.err(match (&name, parts) {
            (None, _) => UNKNOWN_TOPIC_ID,
            (_, 0) => UNKNOWN_TOPIC_OR_PARTITION,
            _ => 0,
        });
        match v >= 12 {
            true => w.nstring(name.as_deref()),
            false => w.string(name.as_deref().unwrap_or("")),
        }
        if v >= 10 {
            w.b.put_slice(&[0; 16]); // topic_id: none (topics are named; Fetch v13 is not served)
        }
        if v >= 1 {
            w.bool(false); // is_internal
        }
        w.array(parts as usize);
        for p in 0..parts {
            w.err(0);
            w.i32(p);
            w.i32(0); // leader_id
            if v >= 7 {
                w.i32(0); // leader_epoch
            }
            // (replicas: the listener is the one broker a client sees; the copies are the nodes')
            w.array(1);
            w.i32(0);
            w.array(1);
            w.i32(0);
            if v >= 5 {
                w.array(0); // offline_replicas
            }
            w.tags();
        }
        if v >= 8 {
            w.i32(i32::MIN); // topic_authorized_operations: not asked for
        }
        w.tags();
    }
    if (8..=10).contains(&v) {
        w.i32(i32::MIN);
    }
    w.tags();
    Ok(())
}

/// The code a request admission refuses is answered: at a quota the tenant stores no more
/// (`POLICY_VIOLATION`); over its rate past the longest wait it is told to try again
/// (`REQUEST_TIMED_OUT`).
pub(crate) fn refused_code(r: &Refused) -> i16 {
    match r {
        Refused::Quota(_) => POLICY_VIOLATION,
        Refused::Rate => REQUEST_TIMED_OUT,
    }
}

/// The bytes of a topic's catalog record (`Tenant::set_topic`'s).
fn topic_record_len(topic: &str, partitions: i32) -> u64 {
    let entry = tenant::TopicMetaEntry {
        topic: topic.to_string(),
        partitions,
    };
    serde_json::to_vec(&entry).map_or(0, |b| b.len() as u64)
}

async fn create_topics<A: Admission>(
    v: i16,
    r: &mut Rd<'_>,
    w: &mut Wr,
    state: &Tenant,
    admit: &A,
    grant: &Granted<A>,
) -> Result<()> {
    let n = r.array(9)?;
    let mut asked = Vec::with_capacity(n);
    for _ in 0..n {
        let name = r.string()?;
        let parts = r.i32()?;
        let replication_factor = r.i16()?;
        let assignments = r.array(5)?;
        for _ in 0..assignments {
            let _partition = r.i32()?;
            for _ in 0..r.array(4)? {
                r.i32()?;
            }
            r.tags()?;
        }
        let configs = r.array(3)?;
        for _ in 0..configs {
            r.string()?;
            r.nstring()?;
            r.tags()?;
        }
        r.tags()?;
        let parts = if parts == -1 { 1 } else { parts };
        asked.push((name, parts, replication_factor, assignments, configs));
    }
    let _timeout_ms = r.i32()?;
    let validate_only = v >= 1 && r.bool()?;
    r.tags()?;

    if v >= 2 {
        w.i32(0); // throttle_time_ms
    }
    w.array(asked.len());
    for (name, parts, replication_factor, assignments, configs) in asked {
        let (code, why) = if !grant.write {
            (TOPIC_AUTHORIZATION_FAILED, "the token does not write")
        } else if !valid_topic_name(&state.prefix, &name) {
            (
                INVALID_TOPIC_EXCEPTION,
                "not a topic name this listener takes",
            )
        } else if !(1..=MAX_PARTITIONS).contains(&parts) {
            (INVALID_PARTITIONS, "1 to 1024 partitions")
        } else if assignments != 0 {
            (
                INVALID_REPLICA_ASSIGNMENT,
                "manual placement is unavailable",
            )
        } else if !matches!(replication_factor, -1 | 1) {
            (INVALID_REPLICATION_FACTOR, "one virtual broker")
        } else if configs != 0 {
            (INVALID_CONFIG, "topic settings are unavailable")
        } else if validate_only {
            match state.topics.read().contains_key(&name) {
                true => (TOPIC_ALREADY_EXISTS, "the topic exists"),
                false => (0, ""),
            }
        } else if state.topics.read().contains_key(&name) {
            // (nothing to write, so nothing to admit: a tool that makes its topics at start
            // takes this as done, at a quota too)
            (TOPIC_ALREADY_EXISTS, "the topic exists")
        } else if let Err(r) = admit
            // (the catalog's record, an append to the prefix's catalog stream)
            .admit(
                &grant.tenant,
                &state.meta_stream(),
                topic_record_len(&name, parts),
            )
            .await
        {
            (refused_code(&r), "refused by the tenant's quota or rate")
        } else {
            match state.set_topic(&name, parts).await {
                Ok(0) => (0, ""),
                Ok(c) => (c, "the topic exists"),
                Err(e) => {
                    tracing::warn!("kafka: {}: topic {name} not created: {e:#}", state.prefix);
                    (KAFKA_STORAGE_ERROR, "the catalog could not be written")
                }
            }
        };
        w.string(&name);
        w.err(code);
        if v >= 1 {
            w.nstring((code != 0).then_some(why));
        }
        if v >= 5 {
            w.i32(if code == 0 { parts } else { -1 });
            w.i16(if code == 0 { 1 } else { -1 });
            w.narray((code == 0).then_some(0)); // configs
        }
        w.tags();
    }
    w.tags();
    Ok(())
}

fn delete_topics<T>(v: i16, r: &mut Rd<'_>, w: &mut Wr, grant: &Grant<T>) -> Result<()> {
    let n = r.array(1)?;
    let mut names = Vec::with_capacity(n);
    for _ in 0..n {
        names.push(r.string()?);
    }
    let _timeout_ms = r.i32()?;
    r.tags()?;
    if v >= 1 {
        w.i32(0);
    }
    w.array(names.len());
    for name in names {
        let code = match grant.write {
            false => TOPIC_AUTHORIZATION_FAILED,
            // (a catalog tombstone alone would let a topic made again show the old records and
            // offsets)
            true => TOPIC_DELETION_DISABLED,
        };
        w.string(&name);
        w.err(code);
        if v >= 5 {
            w.nstring(None);
        }
        w.tags();
    }
    w.tags();
    Ok(())
}

/// One partition's Produce, checked, admitted and enveloped, ready to be queued for its append.
struct Prepared {
    stream: String,
    /// (time in µs, envelope), one a record.
    events: Vec<(u64, Bytes)>,
    identity: Option<producer::Identity>,
    /// The record set's bytes as they came, and its records.
    wire: u64,
    records: u64,
}

/// One partition's Produce up to its append: the error code it is answered if it is refused.
async fn prepare_partition<A: Admission>(
    state: &Tenant,
    admit: &A,
    grant: &Granted<A>,
    txn: bool,
    topic: &str,
    p: i32,
    records: Option<&[u8]>,
) -> std::result::Result<Prepared, i16> {
    if !grant.write {
        return Err(TOPIC_AUTHORIZATION_FAILED);
    }
    if txn {
        return Err(UNSUPPORTED_VERSION);
    }
    if !state.partition_exists(topic, p) {
        return Err(UNKNOWN_TOPIC_OR_PARTITION);
    }
    let raw = records.ok_or(CORRUPT_MESSAGE)?;
    let (recs, identity) = batch::decode_produce(raw).map_err(|e| match e {
        BatchDecodeError::Corrupt(_) => CORRUPT_MESSAGE,
        BatchDecodeError::UnsupportedCompression(_) => UNSUPPORTED_COMPRESSION_TYPE,
        BatchDecodeError::TooLarge => MESSAGE_TOO_LARGE,
        BatchDecodeError::Unsupported(_) => UNSUPPORTED_VERSION,
    })?;
    let stream = state.part_stream(topic, p);
    match admit.admit(&grant.tenant, &stream, raw.len() as u64).await {
        Ok(()) => {}
        // (at a quota the tenant stores no more; over its rate past the longest wait the
        // client is told to try again)
        Err(r) => return Err(refused_code(&r)),
    }
    let mut events: Vec<(u64, Bytes)> = (recs.iter())
        .map(|r| (r.timestamp_ms.max(0) as u64).saturating_mul(1000))
        .zip(recs.iter().map(encode_envelope))
        .collect();
    if let Some(id) = identity {
        // (a batch with an identity has records: `decode_one` refuses a count of 0)
        events[0].1 = batch::mark(&events[0].1, id);
        state.check_producer(id).await?;
    }
    Ok(Prepared {
        stream,
        events,
        identity,
        wire: raw.len() as u64,
        records: recs.len() as u64,
    })
}

async fn produce<A: Admission>(
    v: i16,
    r: &mut Rd<'_>,
    w: &mut Wr,
    state: &Arc<Tenant>,
    admit: &A,
    grant: &Granted<A>,
    mut gate: Gate,
) -> Result<Option<After>> {
    let txn = r.nstring()?.is_some();
    let acks = r.i16()?;
    let _timeout_ms = r.i32()?;
    let mut topics = Vec::new();
    for _ in 0..r.array(3)? {
        let topic = r.string()?;
        let mut parts = Vec::new();
        for _ in 0..r.array(5)? {
            let p = r.i32()?;
            let records = r.nbytes()?;
            r.tags()?;
            parts.push((p, records));
        }
        r.tags()?;
        topics.push((topic, parts));
    }
    r.tags()?;
    // (the whole frame is read before the first append: one cut short stores nothing; a frame
    // that reads still has an error a partition)
    ensure!(r.buf.is_empty(), "trailing bytes in Produce");
    // (the partitions are prepared together, queued in the order the request names them and
    // after the request before it on the connection, and stored together)
    let prepared = futures::future::join_all(topics.iter().flat_map(|(topic, parts)| {
        parts.iter().map(move |&(p, records)| async move {
            match acks {
                -1..=1 => prepare_partition(state, admit, grant, txn, topic, p, records).await,
                _ => Err(INVALID_REQUIRED_ACKS),
            }
        })
    }))
    .await;
    gate.enter().await;
    let queued: Vec<_> = (prepared.into_iter())
        .map(|p| {
            p.map(|p| {
                let rx = state.submit(&p.stream, p.events, p.identity);
                (rx, p.wire, p.records)
            })
        })
        .collect();
    gate.leave();
    let stored = futures::future::join_all(queued.into_iter().map(|q| async move {
        let (rx, wire, records) = q?;
        // (the task that stores it gone is a storage error)
        match rx.await.unwrap_or(Err(KAFKA_STORAGE_ERROR)) {
            Ok((at, stored)) => {
                if stored {
                    admit.used(&grant.tenant, Use::AppendedEvents, records);
                    admit.used(&grant.tenant, Use::AppendedWireBytes, wire);
                }
                Ok(at as i64)
            }
            Err(code) => Err(code),
        }
    }))
    .await;
    let mut stored = stored.into_iter();
    w.array(topics.len());
    for (topic, parts) in topics {
        w.string(&topic);
        w.array(parts.len());
        for (p, _) in parts {
            let res = stored.next().expect("an answer a partition");
            w.i32(p);
            w.err(res.err().unwrap_or(0));
            w.i64(res.unwrap_or(-1));
            w.i64(-1); // log_append_time_ms: CreateTime
            if v >= 5 {
                w.i64(0); // log_start_offset
            }
            if v >= 8 {
                w.array(0); // record_errors
                w.nstring(None);
            }
            w.tags();
        }
        w.tags();
    }
    w.i32(0); // throttle_time_ms
    w.tags();
    // (acks = 0: the client reads no answer; the errors still count)
    Ok((acks == 0).then_some(Silent))
}

/// One partition of a Fetch, as asked.
struct FetchPart {
    topic: usize,
    p: i32,
    offset: i64,
    max: usize,
}

/// One partition of a Fetch, as answered.
struct Fetched {
    code: i16,
    hwm: i64,
    records: Bytes,
}

async fn fetch_partition<A: Admission>(
    state: &Tenant,
    admit: &A,
    grant: &Granted<A>,
    topic: &str,
    f: &FetchPart,
    budget: usize,
) -> Fetched {
    let fail = |code, hwm| Fetched {
        code,
        hwm,
        records: Bytes::new(),
    };
    if !grant.read {
        return fail(TOPIC_AUTHORIZATION_FAILED, -1);
    }
    if !state.partition_exists(topic, f.p) {
        return fail(UNKNOWN_TOPIC_OR_PARTITION, -1);
    }
    let stream = state.part_stream(topic, f.p);
    let o = match state.owner_for(&stream).await {
        Ok(o) => o,
        Err(e) => {
            tracing::warn!("kafka: {stream} not read: {e:#}");
            return fail(KAFKA_STORAGE_ERROR, -1);
        }
    };
    let mut o = o.lock().await;
    let hwm = o.len() as i64;
    if f.offset < 0 || f.offset > hwm {
        return fail(OFFSET_OUT_OF_RANGE, hwm);
    }
    if f.offset == hwm || budget == 0 {
        return fail(0, hwm);
    }
    let max = f.max.min(budget) as u32;
    let rows = match state.read(&stream, &mut o, f.offset as u64, max).await {
        Ok(rows) => rows,
        Err(e) => {
            tracing::warn!("kafka: {stream} not read: {e:#}");
            return fail(KAFKA_STORAGE_ERROR, hwm);
        }
    };
    let hwm = o.len() as i64;
    drop(o);
    let mut recs = Vec::with_capacity(rows.len());
    for (seq, payload) in &rows {
        match decode_envelope(payload) {
            Ok(mut r) => {
                r.offset = *seq as i64;
                recs.push(r);
            }
            Err(e) => {
                tracing::error!("kafka: {stream}: the event at {seq} is not a Kafka record: {e:#}");
                return fail(CORRUPT_MESSAGE, hwm);
            }
        }
    }
    // (a read of at least one event: `Owner::read` gives one past its `max_bytes`, as Kafka
    // gives a batch past a partition's, KIP-74)
    let base = recs.first().map_or(0, |r| r.offset);
    let records = encode_record_batch(base, &recs).unwrap_or_default();
    admit.used(&grant.tenant, Use::ReadBytes, records.len() as u64);
    Fetched {
        code: 0,
        hwm,
        records,
    }
}

async fn fetch<A: Admission>(
    v: i16,
    r: &mut Rd<'_>,
    w: &mut Wr,
    state: &Tenant,
    admit: &A,
    grant: &Granted<A>,
) -> Result<()> {
    let _replica_id = r.i32()?;
    let max_wait = Duration::from_millis(r.i32()?.max(0) as u64).min(MAX_FETCH_WAIT);
    let min_bytes = r.i32()?.max(1) as usize;
    // (v4 at least: `codec::APIS`)
    let max_bytes = (r.i32()?.max(0) as usize).min(MAX_FETCH_BYTES);
    let _isolation_level = r.i8()?; // (no transactions: all is committed)
    if v >= 7 {
        // (no fetch sessions, KIP-227: session 0 answers every partition every time)
        let _session_id = r.i32()?;
        let _session_epoch = r.i32()?;
    }
    let (mut names, mut parts) = (Vec::new(), Vec::new());
    for t in 0..r.array(3)? {
        names.push(r.string()?);
        for _ in 0..r.array(16)? {
            let p = r.i32()?;
            if v >= 9 {
                let _current_leader_epoch = r.i32()?;
            }
            let offset = r.i64()?;
            if v >= 12 {
                let _last_fetched_epoch = r.i32()?;
            }
            if v >= 5 {
                let _log_start_offset = r.i64()?;
            }
            let max = r.i32()?.max(0) as usize;
            r.tags()?;
            let topic = t;
            parts.push(FetchPart {
                topic,
                p,
                offset,
                max,
            });
            ensure!(
                parts.len() <= MAX_FETCH_PARTITIONS,
                "too many partitions in Fetch"
            );
        }
        r.tags()?;
    }
    if v >= 7 {
        for _ in 0..r.array(3)? {
            let _topic = r.string()?;
            for _ in 0..r.array(4)? {
                r.i32()?;
            }
            r.tags()?;
        }
    }
    if v >= 11 {
        let _rack_id = r.string()?;
    }
    r.tags()?;

    // Every partition read; with fewer than `min_bytes` and no error, wait for an append to the
    // prefix (or the deadline) and read again.
    let deadline = crate::clock::now() + max_wait;
    let answers = loop {
        let appended = state.appended.notified();
        tokio::pin!(appended);
        appended.as_mut().enable();
        let (mut out, mut budget) = (Vec::with_capacity(parts.len()), max_bytes);
        for f in &parts {
            let got = fetch_partition(state, admit, grant, &names[f.topic], f, budget).await;
            budget = budget.saturating_sub(got.records.len());
            out.push(got);
        }
        let bytes = max_bytes - budget;
        let errored = out.iter().any(|f| f.code != 0);
        if bytes >= min_bytes || errored || parts.is_empty() {
            break out;
        }
        if tokio::time::timeout_at(deadline, appended).await.is_err() {
            break out;
        }
    };

    w.i32(0); // throttle_time_ms
    if v >= 7 {
        w.err(0);
        w.i32(0); // session_id
    }
    w.array(names.len());
    let mut answers = answers.into_iter();
    for (t, name) in names.iter().enumerate() {
        w.string(name);
        let mine: Vec<&FetchPart> = parts.iter().filter(|f| f.topic == t).collect();
        w.array(mine.len());
        for f in mine {
            let a = answers.next().context("an answer per partition")?;
            w.i32(f.p);
            w.err(a.code);
            w.i64(a.hwm);
            w.i64(a.hwm); // last_stable_offset
            if v >= 5 {
                w.i64(0); // log_start_offset
            }
            w.narray(Some(0)); // aborted_transactions
            if v >= 11 {
                w.i32(-1); // preferred_read_replica
            }
            w.nbytes(Some(&a.records));
            w.tags();
        }
        w.tags();
    }
    w.tags();
    Ok(())
}

async fn list_offsets<A: Admission>(
    v: i16,
    r: &mut Rd<'_>,
    w: &mut Wr,
    state: &Tenant,
    admit: &A,
    grant: &Granted<A>,
) -> Result<()> {
    let _replica_id = r.i32()?;
    if v >= 2 {
        let _isolation_level = r.i8()?;
    }
    let mut topics = Vec::new();
    for _ in 0..r.array(3)? {
        let topic = r.string()?;
        let mut parts = Vec::new();
        for _ in 0..r.array(12)? {
            let p = r.i32()?;
            if v >= 4 {
                let _current_leader_epoch = r.i32()?;
            }
            let ts = r.i64()?;
            r.tags()?;
            parts.push((p, ts));
        }
        r.tags()?;
        topics.push((topic, parts));
    }
    r.tags()?;
    if v >= 2 {
        w.i32(0);
    }
    w.array(topics.len());
    for (topic, parts) in topics {
        w.string(&topic);
        w.array(parts.len());
        for (p, ts) in parts {
            let stream = state.part_stream(&topic, p);
            // (timestamp, offset), or the code
            let res: std::result::Result<(i64, i64), i16> = if !grant.read {
                Err(TOPIC_AUTHORIZATION_FAILED)
            } else if !state.partition_exists(&topic, p) {
                Err(UNKNOWN_TOPIC_OR_PARTITION)
            } else {
                match ts {
                    -2 => Ok((-1, 0)),
                    -1 => match state.owner_for(&stream).await {
                        Ok(o) => Ok((-1, o.lock().await.len() as i64)),
                        Err(_) => Err(KAFKA_STORAGE_ERROR),
                    },
                    // (-3, the largest timestamp, is v7's: not served)
                    ..-2 => Err(UNSUPPORTED_VERSION),
                    // (a scan from the start, asked of admission holding nothing: before it, what
                    // the tenant owes is waited for; after it, what it read is charged)
                    ts => match admit.seek(&grant.tenant, 0).await {
                        Err(r) => Err(refused_code(&r)),
                        Ok(()) => match state.offset_for_timestamp(&stream, ts).await {
                            Ok((found, read)) => {
                                // (the scan is done: its answer is the client's, whatever
                                // admission makes of the charge)
                                let _ = admit.seek(&grant.tenant, read).await;
                                Ok(found.map_or((-1, -1), |(off, at)| (at, off)))
                            }
                            Err(_) => Err(KAFKA_STORAGE_ERROR),
                        },
                    },
                }
            };
            w.i32(p);
            w.err(res.err().unwrap_or(0));
            let (at, off) = res.unwrap_or((-1, -1));
            w.i64(at);
            w.i64(off);
            if v >= 4 {
                w.i32(0); // leader_epoch
            }
            w.tags();
        }
        w.tags();
    }
    w.tags();
    Ok(())
}

fn find_coordinator(v: i16, r: &mut Rd<'_>, w: &mut Wr, adv: &Advertised) -> Result<()> {
    let _key = r.string()?;
    let key_type = if v >= 1 { r.i8()? } else { 0 };
    // (a transaction coordinator, key type 1: transactions are not served)
    let ok = key_type == 0;
    if v >= 1 {
        w.i32(0);
    }
    w.err(if ok { 0 } else { UNSUPPORTED_VERSION });
    if v >= 1 {
        w.nstring((!ok).then_some("transactions are not served"));
    }
    w.i32(if ok { 0 } else { -1 });
    w.string(if ok { &adv.host } else { "" });
    w.i32(if ok { adv.port } else { -1 });
    Ok(())
}

async fn offset_commit<A: Admission>(
    v: i16,
    r: &mut Rd<'_>,
    w: &mut Wr,
    state: &Tenant,
    admit: &A,
    grant: &Granted<A>,
) -> Result<()> {
    let group = r.string()?;
    let generation = r.i32()?;
    let member = r.string()?;
    if v >= 7 {
        let _group_instance_id = r.nstring()?;
    }
    if (2..=4).contains(&v) {
        let _retention_time_ms = r.i64()?;
    }
    let mut asked = Vec::new();
    for _ in 0..r.array(3)? {
        let topic = r.string()?;
        let mut parts = Vec::new();
        for _ in 0..r.array(14)? {
            let p = r.i32()?;
            let offset = r.i64()?;
            let leader_epoch = if v >= 6 { Some(r.i32()?) } else { None };
            let metadata = r.nstring()?;
            let position = Position {
                offset,
                leader_epoch,
                metadata,
                version: Some(2),
            };
            parts.push(OffsetCommitEntry {
                group: group.clone(),
                topic: topic.clone(),
                partition: p,
                position,
            });
        }
        asked.push((topic, parts));
    }
    ensure!(r.buf.is_empty(), "trailing OffsetCommit bytes");
    // (the entries are appends to the prefix's offsets stream, their metadata the client's to
    // size: admitted as any append is, before the group is taken, so that a wait for the
    // tenant's rate holds up none of its members)
    let bytes = (asked.iter().flat_map(|a| &a.1))
        .map(|e| serde_json::to_vec(e).map_or(0, |b| b.len() as u64))
        .sum();
    let admitted = match grant.write && asked.iter().any(|a| !a.1.is_empty()) {
        true => (admit
            .admit(&grant.tenant, &state.offsets_stream(), bytes)
            .await)
            .map_err(|r| refused_code(&r)),
        false => Ok(()),
    };
    // (the group is held across the commit's append: no new generation overtakes the check)
    let mut membership = state.group(&group).await?;
    let refused = match grant.write {
        true => membership.commit_code(&member, generation, crate::clock::now()),
        false => GROUP_AUTHORIZATION_FAILED,
    };
    let mut topics = Vec::new();
    let mut entries = Vec::new();
    for (topic, parts) in asked {
        let mut codes = Vec::new();
        for e in parts {
            let p = e.partition;
            let code = match refused {
                0 if !state.partition_exists(&topic, p) => UNKNOWN_TOPIC_OR_PARTITION,
                0 => {
                    entries.push(e);
                    0
                }
                c => c,
            };
            codes.push((p, code));
        }
        topics.push((topic, codes));
    }
    let stored = match (entries.is_empty(), admitted) {
        (true, _) => 0,
        (false, Err(code)) => code,
        (false, Ok(())) => match state.commit(&entries).await {
            Ok(()) => 0,
            Err(e) => {
                let prefix = &state.prefix;
                tracing::warn!("kafka: {prefix}: group {group}'s offsets not committed: {e:#}");
                REQUEST_TIMED_OUT
            }
        },
    };
    drop(membership);
    if v >= 3 {
        w.i32(0);
    }
    w.array(topics.len());
    for (topic, parts) in topics {
        w.string(&topic);
        w.array(parts.len());
        for (p, code) in parts {
            w.i32(p);
            w.err(if code == 0 { stored } else { code });
        }
    }
    Ok(())
}

fn offset_fetch<T>(
    v: i16,
    r: &mut Rd<'_>,
    w: &mut Wr,
    state: &Tenant,
    grant: &Grant<T>,
) -> Result<()> {
    let group = r.string()?;
    let mut asked: Option<Vec<(String, Vec<i32>)>> = None;
    if let Some(n) = r.narray(3)? {
        let mut topics = Vec::with_capacity(n);
        for _ in 0..n {
            let topic = r.string()?;
            let mut ps = Vec::new();
            for _ in 0..r.array(4)? {
                ps.push(r.i32()?);
            }
            topics.push((topic, ps));
        }
        asked = Some(topics);
    }
    let allowed = grant.read || grant.write;
    let code = if allowed {
        0
    } else {
        GROUP_AUTHORIZATION_FAILED
    };
    let map = state.offsets.read();
    // (null, v2 on: every partition the group committed)
    let topics = asked.unwrap_or_else(|| {
        let mut all = BTreeMap::<String, Vec<i32>>::new();
        for (g, t, p) in map.keys() {
            if *g == group && allowed {
                all.entry(t.clone()).or_default().push(*p);
            }
        }
        all.into_iter().collect()
    });
    if v >= 3 {
        w.i32(0);
    }
    w.array(topics.len());
    for (topic, ps) in topics {
        w.string(&topic);
        w.array(ps.len());
        for p in ps {
            let key = (group.clone(), topic.clone(), p);
            let position = map.get(&key).filter(|_| allowed);
            w.i32(p);
            w.i64(position.map_or(-1, |p| p.offset));
            if v >= 5 {
                w.i32(position.and_then(|p| p.leader_epoch).unwrap_or(-1));
            }
            w.nstring(position.and_then(|p| p.metadata.as_deref()));
            w.err(code);
        }
    }
    if v >= 2 {
        w.err(code);
    }
    Ok(())
}

#[cfg(test)]
mod model_door;

#[cfg(test)]
mod model_gate {
    use super::*;

    #[test]
    fn only_a_produce_frame_is_one() {
        assert!(is_produce(&PRODUCE.to_be_bytes()));
        assert!(is_produce(&[0, 0, 0, 3, 9, 9]));
        assert!(!is_produce(&[]));
        assert!(!is_produce(&[0]));
        assert!(!is_produce(&FETCH.to_be_bytes()));
        assert!(!is_produce(&[1, 0]));
    }

    /// A request enters when the one before it has left, or has gone; leaving lets the next in.
    #[tokio::test]
    async fn a_request_enters_after_the_one_before_leaves() {
        let (tx, rx) = oneshot::channel();
        let mut first = Gate {
            prev: None,
            next: Some(tx),
        };
        let mut second = Gate {
            prev: Some(rx),
            next: None,
        };
        first.enter().await;
        let waiting = tokio::time::timeout(Duration::from_millis(50), second.enter()).await;
        assert!(waiting.is_err(), "held while the first has not left");
        let (tx, rx) = oneshot::channel();
        let mut first = Gate {
            prev: None,
            next: Some(tx),
        };
        let mut second = Gate {
            prev: Some(rx),
            next: None,
        };
        first.leave();
        tokio::time::timeout(Duration::from_secs(5), second.enter())
            .await
            .expect("released by leave");
        // a request that ends before it entered passes on the wait of the one before it
        let (tx1, rx1) = oneshot::channel();
        let mut a = Gate {
            prev: None,
            next: Some(tx1),
        };
        let (tx2, rx2) = oneshot::channel();
        let b = Gate {
            prev: Some(rx1),
            next: Some(tx2),
        };
        let mut c = Gate {
            prev: Some(rx2),
            next: None,
        };
        drop(b);
        let held = tokio::time::timeout(Duration::from_millis(100), c.enter()).await;
        assert!(held.is_err(), "the third waits for the first");
        a.leave();
        tokio::time::timeout(Duration::from_secs(5), c.enter())
            .await
            .expect("and goes when the first has left");
        // one with nothing before it lets the next go when dropped
        let (tx, rx) = oneshot::channel();
        drop(Gate {
            prev: None,
            next: Some(tx),
        });
        rx.await.expect("sent");
        // a dropped one lets the next go too
        let (tx, rx) = oneshot::channel::<()>();
        drop(tx);
        let mut third = Gate {
            prev: Some(rx),
            next: None,
        };
        tokio::time::timeout(Duration::from_secs(5), third.enter())
            .await
            .expect("released by a drop");
    }
}
