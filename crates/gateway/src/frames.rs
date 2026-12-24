//! The gateway: the one door a tenant reaches.
//!
//! It speaks the nodes' own frames (`rpc`, `proto`), so the SDK
//! (`leader0-client`) works through it unchanged. It holds no stream and no state a restart loses: a tenant's request is checked against the
//! tenant's token, then sent as it is to a node under the gateway's own token, and the node's
//! answer goes back as it came. What it adds is the checking:
//!
//! - **Who.** A connection's hello names a tenant by its token (`Config::tokens`), or
//!   by a key its tenancy takes (`admit::Admit`), asked again as the connection is used, so a
//!   key revoked while its connection is open stops here too. The nodes' token is
//!   not a tenant's, and a tenant's token is no node's.
//! - **What.** One rule, the node's (`node::need`, `TokenConfig::allows`): a request about a
//!   stream under one of the tenant's prefixes, to read or write as the token may. A request
//!   that is not about one stream (status, repair, placement, a feed of every stream) and a
//!   replicate are refused: no tenant's token has them. So is an owner's (`Promise`, `Own`, and
//!   `FetchLog` of an owner log): it counts a majority of the stream's nodes, and this door is
//!   one to them all.
//! - **How much.** A tenant's `append_bytes_per_s` is its tenancy's to count (`Admit`); the
//!   requests in flight are held to `inflight_bytes`, a connection's answers to
//!   `CONN_OUT_BYTES` and its feeds to `MAX_FEEDS_PER_CONN`, as on a node; the gateway's
//!   connections to `max_conns` and a tenant's feeds over all of its to `tenant_feeds`. Room for an
//!   answer is taken from the connection before a node is asked for it (`answer_bound`), so
//!   a tenant that does not read its socket has no answer fetched that it has no room for.
//!   A feed is not held that way: each holds the frames its own connection to its node has
//!   read ahead (`MeshClient::feed`: four, and the one waiting for room), outside the
//!   connection's meter (`Limitation:` at `feed`).
//!
//! An append keeps its bytes, so its identity and the nodes' rule for retries hold through
//! the gateway: an append the gateway could not get acknowledged is answered `Unknown`, the
//! SDK sends the same bytes again, here or through another gateway, and the nodes store them
//! once.
use crate::Config;
use crate::admit::{Admit, Held, Refused, Use};
use anyhow::{Context, Result, bail};
use bytes::{Bytes, BytesMut};
use leader0_node::keys::parse_key;
use leader0_node::node::{
    CONN_OUT_BYTES, MAX_FEEDS_PER_CONN, MAX_HELLO_BYTES, Need, TokenConfig, answer_bound,
    constant_time_eq, names_its_writers, need,
};
use leader0_wire::client::MeshClient;
use leader0_wire::cursor::cursor_to_wire;
use leader0_wire::proto::*;
use leader0_wire::rpc::{
    BoxRead, BoxWrite, Meter, Out, RpcClient, read_frame_admitted, read_frame_max,
    write_loop_metered,
};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::sync::{Semaphore, mpsc};

/// Connections the frames door serves at once, unless its config says (`Config::max_conns`):
/// as the HTTP door.
pub const MAX_CONNS: usize = 16_384;
/// Live feeds a tenant's token has open at once, unless the config says
/// (`Config::tenant_feeds`): four connections' worth (`MAX_FEEDS_PER_CONN` each). A feed dials
/// a node, so without it a tenant's connections times their feeds are that many sockets on the
/// nodes.
pub const TENANT_FEEDS: usize = 4 * MAX_FEEDS_PER_CONN;

/// What a tenant's requests did, since the gateway started.
#[derive(Default)]
pub struct Counts {
    pub appends: AtomicU64,
    pub append_bytes: AtomicU64,
    pub requests: AtomicU64,
    pub refused: AtomicU64,
    pub over_rate: AtomicU64,
}

/// An event's logical bytes, as a reader gets it back: one of the codec's (a chunk tag, whole
/// or first, then what `leader0_wire_agents::extents::check` takes at its sequence) is its rebuilt length,
/// as the HTTP door counts an encoded event; any other is its payload. (A rebuilt event holds
/// what readers see of the bytes a log adds: a literal no event copies is in none.)
pub fn logical_bytes(e: &Event) -> u64 {
    let tagged = e
        .payload
        .split_first()
        .filter(|(tag, _)| **tag <= leader0_wire::chunks::FIRST);
    let rebuilt =
        tagged.and_then(|(_, rest)| leader0_wire_agents::extents::check(rest, e.seq).ok());
    rebuilt.unwrap_or(e.payload.len()) as u64
}

/// The events of a batch and their logical bytes (none for one that does not parse).
fn logical(batch: Bytes) -> (u64, u64) {
    let Ok(b) = Batch::parse(batch) else {
        return (0, 0);
    };
    b.events()
        .fold((0, 0), |(n, bytes), e| (n + 1, bytes + logical_bytes(&e)))
}

/// The logical bytes of an answer of batches (`Kind::Batches`: repeated `u32 len | batch`).
fn logical_of_batches(body: &Bytes) -> u64 {
    let (mut at, mut bytes) = (0, 0);
    while let Some(len) = body.get(at..at + 4) {
        let len = u32::from_le_bytes(len.try_into().expect("four bytes")) as usize;
        let Some(batch) = body.get(at + 4..at + 4 + len) else {
            break;
        };
        bytes += logical(body.slice_ref(batch)).1;
        at += 4 + len;
    }
    bytes
}

/// The logical bytes of the events of a snapshot read's answer (`ControlResp::Read`; none of
/// any other answer).
fn logical_of_read(body: &[u8]) -> u64 {
    let Ok(ControlResp::Read { events, .. }) = serde_json::from_slice(body) else {
        return 0;
    };
    events.iter().map(logical_bytes).sum()
}

struct Tenant {
    cfg: TokenConfig,
    counts: Arc<Counts>,
    /// Its rate, quotas and ledger (`Admit::held`).
    held: Arc<dyn Held>,
    /// `Config::tenant_feeds`: a token's own, or the one of a key's tenant.
    feeds: Arc<Semaphore>,
}

impl Tenant {
    /// Adds `n` to what the tenant used (`Held::meter`).
    fn meter(&self, what: Use, n: u64) {
        self.held.meter(what, n);
    }

    /// Adds what `n` works out, if the tenancy counts it (`Held::meters`: a Community
    /// gateway's does not, and no batch is parsed for it).
    fn meter_with(&self, what: Use, n: impl FnOnce() -> u64) {
        if self.held.meters() {
            self.held.meter(what, n());
        }
    }
}

/// How long a gateway goes by what a node said of a key before it asks again. A revoked key
/// therefore stops at a gateway within the nodes' lease (`control::LEASE_MS`, after which no
/// node says it is good) plus this.
pub const KEY_TTL: Duration = Duration::from_secs(1);

/// What the two doors of one gateway hold together (`leader0_gateway::open`): the nodes'
/// client, the gateway's tenancy (`Admit`), and the config's tokens, checked, each with its
/// own tenancy. A tenant through both doors has one rate and one ledger, whichever doors
/// listen, and a key is asked about once. Each door holds
/// its own bytes of requests: the HTTP door holds a body's room up to its body timeout, and
/// this door's frames, which wait for room with no time limit, must not wait behind it.
#[derive(Clone)]
pub struct Shared {
    pub client: leader0_client::Client,
    pub admit: Arc<dyn Admit>,
    pub tenants: Vec<(TokenConfig, Arc<dyn Held>)>,
}

impl Shared {
    /// The nodes of `cfg` as its `node_token`, and its tokens (`new`), with the tenancy
    /// `admit` makes of the nodes' client.
    pub fn open(
        cfg: &Config,
        admit: impl FnOnce(&leader0_client::Client) -> Arc<dyn Admit>,
    ) -> Result<Shared> {
        let timeout = Duration::from_millis(cfg.rpc_timeout_ms);
        let mut client =
            leader0_client::Client::connect_with_timeout(&cfg.nodes, &cfg.node_token, timeout)
                .context("nodes")?;
        client.set_append_deadline(Duration::from_millis(cfg.append_deadline_ms))?;
        let admit = admit(&client);
        admit.check(cfg)?;
        Shared::new(client, &cfg.node_token, &cfg.tokens, admit)
    }

    /// The tenants' `tokens`, each with its tenancy (`Admit::held`: its limiter). Tokens that
    /// would not confine a tenant are refused, as a node refuses them: an empty token or
    /// prefix, a token given twice, a tenant's token that is the nodes'.
    pub fn new(
        client: leader0_client::Client,
        node_token: &str,
        tokens: &[TokenConfig],
        admit: Arc<dyn Admit>,
    ) -> Result<Shared> {
        anyhow::ensure!(!node_token.is_empty(), "the nodes' token is empty");
        for (i, t) in tokens.iter().enumerate() {
            anyhow::ensure!(!t.token.is_empty(), "a tenant's token is empty");
            anyhow::ensure!(
                t.token != node_token,
                "a tenant's token is the nodes' token"
            );
            anyhow::ensure!(
                tokens[..i].iter().all(|o| o.token != t.token),
                "a tenant's token is given twice"
            );
            anyhow::ensure!(
                !t.prefixes.is_empty() && t.prefixes.iter().all(|p| !p.is_empty()),
                "a tenant's token needs prefixes, none of them empty"
            );
            anyhow::ensure!(
                !t.prefixes
                    .iter()
                    .any(|p| leader0_node::keys::reaches_ledger(p)),
                "a tenant's prefix reaches the usage ledgers ({})",
                leader0_node::keys::LEDGER
            );
            anyhow::ensure!(
                t.append_bytes_per_s != Some(0),
                "a tenant's rate is 0: leave it out for no limit"
            );
        }
        let held = |t: &TokenConfig| {
            let rate = (t.append_bytes_per_s).map(|r| (leader0_node::node::rate_key(&t.token), r));
            admit.held(&t.prefixes[0], rate)
        };
        Ok(Shared {
            tenants: tokens.iter().map(|t| (t.clone(), held(t))).collect(),
            admit,
            client,
        })
    }
}

/// Who a connection is: the holder of `Config::tokens[i]`, or of a key, which is
/// asked about again at every request.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Who {
    Token(usize),
    Key(Arc<str>),
}

/// What lasts of a tenant that comes with keys: its counts, and its `Tenant::feeds`.
type KeyHeld = (Arc<Counts>, Arc<Semaphore>);

pub struct Gateway {
    cfg: Config,
    tenants: Vec<Arc<Tenant>>,
    admit: Arc<dyn Admit>,
    /// The counts of the tenants that came with a key, by prefix, and each one's feeds.
    key_counts: parking_lot::Mutex<HashMap<String, KeyHeld>>,
    mc: Arc<MeshClient>,
    /// The nodes' SDK, for what a tenant asks of the stream's nodes together (`Latest`).
    client: leader0_client::Client,
    admitted: Meter,
    /// `Config::max_conns`.
    conns: Arc<Semaphore>,
}

/// Room taken from a connection's `CONN_OUT_BYTES` for an answer (`Out::room`).
type Room = Option<tokio::sync::OwnedSemaphorePermit>;

/// The node a request for `stream` is sent to first: every gateway picks the same one, so a
/// stream's appends meet one node's dedup index, as the SDK's own producers do. (A node that
/// does not hold the stream passes the request to one that does.)
pub fn preferred(stream: &str, nodes: usize) -> usize {
    (xxhash_rust::xxh3::xxh3_64(stream.as_bytes()) % nodes as u64) as usize
}

/// Whether a node's answer to a read past a cursor holds no batch; None: it is no such answer (a
/// refusal, or times that do not read).
fn says_nothing_more(f: &Frame) -> Option<bool> {
    match f.kind {
        Kind::Batches => Some(f.body.is_empty()),
        Kind::TimedBatches => {
            let (_, batches) = decode_timed_batches(f.body.clone()).ok()?;
            Some(batches.is_empty())
        }
        _ => None,
    }
}

/// The longest merged answer to `Control::Ends`: a frame's body, its kind and request id beside it.
const MAX_ENDS_BYTES: usize = MAX_FRAME_BYTES - 1024;
const _: () = assert!(MAX_ENDS_BYTES + 1 + 8 <= MAX_FRAME_BYTES);

/// The frame of a merged answer to `Control::Ends`. One longer than `most` bytes says a node's is
/// missing, with the newest epochs: they are the nodes' own, which each fitted.
fn ends_frame(r: ControlResp, id: u64, most: usize) -> Result<Frame> {
    let mut body = serde_json::to_vec(&r)?;
    if body.len() > most {
        let (of, ends, fences, newest) = (0, vec![], vec![], r.newest());
        body = serde_json::to_vec(&ControlResp::EndsOf {
            of,
            ends,
            fences,
            newest,
        })?;
    }
    Ok(Frame::new(Kind::ControlResp, id, body.into()))
}

/// The next connection: a failed accept (out of descriptors, a connection reset before it
/// was taken) is tried again, after a pause (`retried`).
pub async fn accepted(l: &tokio::net::TcpListener) -> tokio::net::TcpStream {
    retried(|| l.accept()).await.0
}

#[cfg(test)]
use leader0_node::node::ACCEPT_PAUSE;
use leader0_node::node::retried;

/// The stream a control request is about, if it is about one.
fn stream_of(c: &Control) -> Option<&str> {
    match need(c) {
        Need::Read(s) | Need::Write(s) | Need::Reach(s) | Need::List(s) => Some(s),
        Need::All => None,
    }
}

impl Gateway {
    /// A gateway for `cfg` (`Shared::open` checks its tokens), with this crate's tenancy
    /// (`DEFAULT_ADMIT`).
    pub fn open(cfg: Config) -> Result<Arc<Gateway>> {
        let shared = Shared::open(&cfg, crate::DEFAULT_ADMIT)?;
        Ok(Gateway::open_with(cfg, shared))
    }

    /// `open`, held with the HTTP door to what they `share`: its tenants, rates and ledgers.
    pub fn open_with(cfg: Config, share: Shared) -> Arc<Gateway> {
        let tenant = |(t, held): &(TokenConfig, Arc<dyn Held>)| Tenant {
            cfg: t.clone(),
            counts: Arc::default(),
            held: held.clone(),
            feeds: Arc::new(Semaphore::new(cfg.tenant_feeds.max(1))),
        };
        let tenants = share.tenants.iter().map(tenant).map(Arc::new).collect();
        Arc::new(Gateway {
            admitted: Meter::new(cfg.inflight_bytes),
            conns: Arc::new(Semaphore::new(cfg.max_conns.max(1))),
            tenants,
            admit: share.admit,
            key_counts: Default::default(),
            mc: share.client.mesh().clone(),
            client: share.client,
            cfg,
        })
    }

    /// A tenant's counts, by its prefixes (the token is a secret).
    pub fn counts(&self, prefix: &str) -> Option<Arc<Counts>> {
        let t = (self.tenants.iter()).find(|t| t.cfg.prefixes.iter().any(|p| p == prefix));
        let of_key = || Some(self.key_counts.lock().get(prefix)?.0.clone());
        t.map(|t| t.counts.clone()).or_else(of_key)
    }

    /// Listens for tenants at `at`, and returns where (`at` may ask for port 0).
    pub async fn spawn_listener(self: &Arc<Self>, at: SocketAddr) -> Result<SocketAddr> {
        Ok(self.listen(self.bind(at).await?))
    }

    /// The socket at `at` and the TLS of the door, no task spawned: an error later in startup
    /// drops the socket with it (`crate::open_with`).
    pub(crate) async fn bind(&self, at: SocketAddr) -> Result<crate::Bound> {
        let l = (tokio::net::TcpListener::bind(at).await).with_context(|| format!("bind {at}"))?;
        let tls = match &self.cfg.tls {
            Some(t) => Some(leader0_wire::transport::acceptor(&t.cert, &t.key)?),
            None => None,
        };
        Ok(crate::Bound {
            at: l.local_addr()?,
            l,
            tls,
        })
    }

    /// Listens for tenants on what `bind` bound, and says where.
    pub(crate) fn listen(self: &Arc<Self>, b: crate::Bound) -> SocketAddr {
        let crate::Bound { l, at, tls } = b;
        tracing::info!("gateway listening on {at}");
        let gw = self.clone();
        tokio::spawn(async move {
            // (past the limit a connection waits to be accepted, and holds nothing here)
            while let Ok(place) = gw.conns.clone().acquire_owned().await {
                let s = accepted(&l).await;
                let _ = s.set_nodelay(true);
                let (gw, tls) = (gw.clone(), tls.clone());
                tokio::spawn(async move {
                    let _place = place;
                    let Some(tls) = tls else {
                        let (r, w) = s.into_split();
                        return gw.serve_conn(Box::new(r), Box::new(w)).await;
                    };
                    // (as a node: a client that never finishes its handshake does not keep
                    // the task)
                    let hello = tokio::time::timeout(Duration::from_secs(5), tls.accept(s));
                    if let Ok(Ok(s)) = hello.await {
                        let (r, w) = tokio::io::split(s);
                        gw.serve_conn(Box::new(r), Box::new(w)).await
                    }
                });
            }
        });
        at
    }

    /// Who a hello's token names. Every tenant's token is compared, each without stopping
    /// at the first byte that differs, so a miss takes as long as a hit. A token that is
    /// none of them and is shaped as a key is a key's holder, if the nodes say so
    /// (`tenant`). A hello that claims to be a node is no tenant's.
    fn authenticate(&self, body: &[u8]) -> Result<Who> {
        let h: Hello = serde_json::from_slice(body)?;
        anyhow::ensure!(h.node_id.is_none(), "a node does not connect to a gateway");
        let mut found = None;
        for (i, t) in self.tenants.iter().enumerate() {
            if constant_time_eq(h.token.as_bytes(), t.cfg.token.as_bytes()) {
                found = Some(Who::Token(i));
            }
        }
        let key = || parse_key(&h.token).map(|_| Who::Key(h.token.as_str().into()));
        found.or_else(key).context("bad token")
    }

    /// The tenant a connection is now. Ok(None): its key is not taken (any more). Err: no
    /// node could say, and nothing is allowed on a guess.
    async fn tenant(&self, who: &Who) -> Result<Option<Arc<Tenant>>> {
        let token = match who {
            Who::Token(i) => return Ok(Some(self.tenants[*i].clone())),
            Who::Key(token) => token,
        };
        let Some((cfg, held)) = self.admit.key(token).await? else {
            return Ok(None);
        };
        let new = || {
            let feeds = Semaphore::new(self.cfg.tenant_feeds.max(1));
            (Arc::default(), Arc::new(feeds))
        };
        let mut places = self.key_counts.lock();
        let place = places.entry(cfg.prefixes[0].clone()).or_insert_with(new);
        let (counts, feeds) = place.clone();
        Ok(Some(Arc::new(Tenant {
            cfg,
            counts,
            held,
            feeds,
        })))
    }

    /// The tenant, for a request that is answered with an error when there is none.
    async fn taken(&self, who: &Who) -> Result<Arc<Tenant>> {
        self.tenant(who)
            .await?
            .context("forbidden: the key is not taken")
    }

    async fn serve_conn(self: Arc<Self>, mut r: BoxRead, w: BoxWrite) {
        let mut buf = BytesMut::new();
        let first = read_frame_max(&mut r, &mut buf, MAX_HELLO_BYTES);
        // a first frame that is no hello, none within 5 s, or a token that is no tenant's:
        // the connection ends with no answer
        let hello = tokio::time::timeout(Duration::from_secs(5), first).await;
        let hello = hello.ok().and_then(|f| f.ok().flatten());
        let hello = hello.filter(|f| f.kind == Kind::Hello);
        let known = |f: Frame| Some((self.authenticate(&f.body).ok()?, f));
        let Some((who, hello)) = hello.and_then(known) else {
            return;
        };
        // (its acks are of the protocol its hello says, as a node's: `acks_for`)
        let speaks = hello_protocol(&hello.body);
        let (tx, rx) = mpsc::channel::<Frame>(4096);
        let meter = Meter::new(CONN_OUT_BYTES);
        let tx = Out::metered(tx, meter.clone());
        tokio::spawn(async move {
            let _ = write_loop_metered(w, rx, Some(meter)).await;
        });
        // a key no node takes is a bad token; one that no node could be asked about is told
        // so, and may come again
        let first = match (self.tenant(&who).await, &speaks) {
            (Ok(None), _) => return,
            (Ok(_), Err(old)) => Frame::new(Kind::Error, hello.req_id, old.to_string().into()),
            // (the protocol the door speaks to a tenant's SDK: it takes `AppendMany`)
            (Ok(Some(_)), Ok(_)) => Frame::new(
                Kind::Ack,
                hello.req_id,
                PEER_PROTOCOL.to_le_bytes().to_vec().into(),
            ),
            (Err(e), _) => Frame::new(Kind::Error, hello.req_id, Bytes::from(format!("{e:#}"))),
        };
        let greeted = first.kind == Kind::Ack;
        let _ = tx.send(first, &mut None).await;
        let Some(speaks) = speaks.ok().filter(|_| greeted) else {
            return;
        };
        let per_conn = Arc::new(Semaphore::new(4096));
        // a feed ends with its connection: its task is stopped when this returns, and the
        // feed's own connection to its node closes with it
        let mut feeds = leader0_node::node::Feeds::new(MAX_FEEDS_PER_CONN);
        loop {
            // (room for a frame's bytes before they are read: its sender waits for it, and the
            // next frame is not read until then)
            let (f, room) = match read_frame_admitted(&mut r, &mut buf, &self.admitted).await {
                Ok(Some(f)) => f,
                _ => break,
            };
            // (a feed's request is parsed and let go: its room with it)
            let room = room.filter(|_| !matches!(f.kind, Kind::Subscribe | Kind::SubscribeMany));
            // a change of an open feed's set goes to it; a feed's request starts one, or is
            // refused at the connection's limit (`Feeds`, as a node's)
            let Some(f) = feeds.change(f).await else {
                continue;
            };
            if matches!(f.kind, Kind::Subscribe | Kind::SubscribeMany) {
                let (gw, out, who) = (self.clone(), tx.clone(), who.clone());
                let id = f.req_id;
                feeds
                    .start(f, &tx, |f, changes| async move {
                        let fed = match f.kind {
                            Kind::Subscribe => gw.feed(f, &who, &out).await,
                            _ => gw.feed_many(f, &who, &out, changes).await,
                        };
                        if let Err(e) = fed {
                            let e = Frame::new(Kind::Error, id, Bytes::from(e.to_string()));
                            let _ = out.send(e, &mut None).await;
                        }
                    })
                    .await;
                continue;
            }
            let permit = per_conn.clone().acquire_owned().await;
            let permit = permit.expect("the semaphore is never closed");
            let (gw, tx, who) = (self.clone(), tx.clone(), who.clone());
            tokio::spawn(async move {
                let id = f.req_id;
                let (resp, mut out) = match gw.answer(f, &who, &tx).await {
                    Ok(r) => r,
                    Err(e) => (
                        Frame::new(Kind::Error, id, Bytes::from(e.to_string())),
                        None,
                    ),
                };
                drop(room);
                let _ = tx.send(acks_for(resp, speaks), &mut out).await;
                drop(permit);
            });
        }
    }

    /// Whether the tenant's token reaches what the request needs; a refusal is counted.
    fn allow(&self, t: &Tenant, need: Need<'_>) -> Result<()> {
        if !t.cfg.allows(need) {
            t.counts.refused.fetch_add(1, Ordering::Relaxed);
            bail!("forbidden: {need:?}");
        }
        Ok(())
    }

    /// One request of a tenant: checked, sent to a node, and the node's answer, with the
    /// room it was fetched into: taken from the tenant's connection before a node is asked
    /// (`answer_bound`, as a node takes it before it builds an answer).
    async fn answer(&self, f: Frame, who: &Who, tx: &Out) -> Result<(Frame, Room)> {
        let id = f.req_id;
        if f.kind == Kind::Append {
            let ack = Frame::new(Kind::Ack, id, self.append(f.body, who).await);
            return Ok((ack, None));
        }
        // each append as an `Append` of it, every check its own, one ack each in order
        // (crates/models/src/append_many.rs). Limitation: each goes on to a node alone; a frame
        // to each node too, if the door's appends to its nodes show in their CPU
        if f.kind == Kind::AppendMany {
            let acks = decode_append_many(f.body)?
                .into_iter()
                .map(|a| self.append(a, who));
            let acks = futures_util::future::join_all(acks).await.concat();
            return Ok((Frame::new(Kind::Ack, id, acks.into()), None));
        }
        let t = self.taken(who).await?;
        match f.kind {
            Kind::Control => {
                let c: Control = serde_json::from_slice(&f.body)?;
                t.counts.requests.fetch_add(1, Ordering::Relaxed);
                t.meter(Use::Requests, 1);
                self.allow(&t, need(&c))?;
                // what only a node asks a node
                if matches!(
                    c,
                    Control::Streams { local: true, .. } | Control::Stored { .. }
                ) {
                    t.counts.refused.fetch_add(1, Ordering::Relaxed);
                    bail!("forbidden: a node's own answer");
                }
                // an owner counts a majority of the stream's nodes, and this door is one to them all: it would count one node's
                // promise as a majority's. An owner log by its sequence is an owner's read, past
                // what readers read (`node::need`)
                let owner_log = matches!(&c, Control::FetchLog { log, .. } if log.writer == OWNER);
                if owner_log
                    || matches!(
                        c,
                        Control::Promise { .. } | Control::Own { .. } | Control::DeleteOwned { .. }
                    )
                {
                    t.counts.refused.fetch_add(1, Ordering::Relaxed);
                    bail!("forbidden: an owned stream, through the gateway");
                }
                // the tenant's SDK asks where a stream is so as to send to its nodes itself:
                // to a tenant every stream is here (an empty address: the one it asked)
                // (and its nodes' dedup window, which its consumers keep the ids they delivered
                // for; one that cannot be asked says none)
                if let Control::Nodes { stream } = &c {
                    let here = Member {
                        id: 0,
                        domain: String::new(),
                        addr: String::new(),
                        group: None,
                    };
                    let first = preferred(stream, self.mc.node_count());
                    let body = Bytes::from(serde_json::to_vec(&c)?);
                    let asked = self.forward(first, body, id, true).await;
                    let dedup = match asked.and_then(RpcClient::answer) {
                        Ok(f) => match serde_json::from_slice(&f.body) {
                            Ok(ControlResp::Nodes { dedup, .. }) => dedup,
                            _ => None,
                        },
                        Err(_) => None,
                    };
                    let nodes = ControlResp::Nodes {
                        nodes: vec![here],
                        dedup,
                        earlier: 0,
                    };
                    let body = Bytes::from(serde_json::to_vec(&nodes)?);
                    return Ok((Frame::new(Kind::ControlResp, id, body), None));
                }
                // (a request a tenant may send is about a stream, or a prefix of streams)
                let about = stream_of(&c).context("forbidden: not about a stream")?;
                let first = preferred(about, self.mc.node_count());
                // a tenant's position names only writer logs its stream has, as a node holds a
                // scoped token's to: sent under the nodes' token, a node would take any
                if let Control::Commit { stream, cursor, .. } = &c {
                    // (of enough of them: a reader's start names what one node may lack)
                    let has = (self.client.end_unsettled(stream).await?.into_keys())
                        .map(|l| (l.writer, l.epoch))
                        .collect();
                    if let Err(e) = names_its_writers(stream, cursor, &has) {
                        t.counts.refused.fetch_add(1, Ordering::Relaxed);
                        return Err(e);
                    }
                    // (a commit is a record on every node of the stream: admitted as a claim,
                    // as the HTTP door admits it)
                    let admitted = t.held.admit(stream, crate::http::CLAIM_BYTES).await;
                    if let Err(r) = admitted {
                        t.counts.refused.fetch_add(1, Ordering::Relaxed);
                        match r {
                            Refused::Quota(why) => bail!("{why}"),
                            Refused::Rate => bail!("over the append rate: try again"),
                        }
                    }
                }
                let room = tx.room(answer_bound(&c)).await;
                let answer = match c {
                    // the tenant asks one node, this door: the newest values of as many of the
                    // stream's nodes as meet every two that acknowledged a put
                    // (crates/models/src/latest.rs; one node's answer missed one)
                    Control::Latest { ref stream } => {
                        let (entries, order, floor) = self.client.latest_ordered(stream).await?;
                        let r = ControlResp::Latest {
                            entries,
                            order,
                            floor,
                        };
                        Frame::new(Kind::ControlResp, id, serde_json::to_vec(&r)?.into())
                    }
                    // (and its group's position, of as many nodes as meet every two copies of a
                    // commit: the Resume model in crates/models/src/consumers.rs)
                    Control::Position {
                        ref group,
                        ref stream,
                    } => {
                        let (cursor, order, generation, missed) =
                            self.client.position(group, stream).await?;
                        let r = ControlResp::Cursor {
                            taken: vec![],
                            cursor,
                            order,
                            generation,
                            gaps: vec![],
                            missed: missed.to_wire(),
                        };
                        Frame::new(Kind::ControlResp, id, serde_json::to_vec(&r)?.into())
                    }
                    // (and where a reader starts, or the end every acknowledged batch is before, of
                    // the stream's nodes: the one asked first may hold none of it, or not have
                    // settled. The StartTime model in crates/models/src/start_time.rs)
                    Control::CursorAt {
                        ref stream,
                        time_ms,
                        settled,
                    } => {
                        let start = self.client.cursor_at(stream, time_ms, settled).await?;
                        let r = ControlResp::Cursor {
                            taken: vec![],
                            cursor: Some(cursor_to_wire(&start, stream)),
                            order: vec![],
                            generation: 0,
                            gaps: vec![],
                            missed: vec![],
                        };
                        Frame::new(Kind::ControlResp, id, serde_json::to_vec(&r)?.into())
                    }
                    // (and what a reader has not read: nothing only by as many of the stream's
                    // nodes as a caught-up reader needs)
                    Control::ReadCursor { ref stream, .. } => {
                        self.poll(stream, first, f.body, id).await?
                    }
                    // (and what a reader folds its cursor by: every node's, or it folds nothing)
                    Control::Ends { ref stream } => {
                        let r = self.ends(stream, first, &c).await?;
                        ends_frame(r, id, MAX_ENDS_BYTES)?
                    }
                    // applied again, a delete forgets a writer that started in between: sent
                    // to one node at most
                    Control::Delete { .. } => {
                        let (_, mut a) = self.mc.once(first, Kind::Control, f.body).await?;
                        a.req_id = id;
                        a
                    }
                    // (one node's answer is of its own copy: another may hold the event)
                    Control::ReadEvent { .. } => {
                        let mut a = self
                            .mc
                            .read_event(first, f.body, self.mc.rpc_timeout * 2 / 3)
                            .await?;
                        a.req_id = id;
                        a
                    }
                    _ => {
                        let commit = matches!(c, Control::Commit { .. });
                        let read = matches!(need(&c), Need::Read(_) | Need::List(_)) && !commit;
                        self.forward(first, f.body, id, read).await?
                    }
                };
                // what a reader got: the events of the batches, as it rebuilds them (an event
                // it asks for whole, `ReadEvent`, it read in a batch already)
                // (a refusal's body is no batch, and counts nothing)
                t.meter_with(Use::ReadBytes, || match &c {
                    // (a read that asked for times: its batches after them)
                    Control::ReadCursor { .. } if answer.kind == Kind::TimedBatches => {
                        decode_timed_batches(answer.body.clone())
                            .map_or(0, |(_, b)| logical_of_batches(&b))
                    }
                    Control::ReadCursor { .. }
                    | Control::Fetch { .. }
                    | Control::FetchLog { .. } => logical_of_batches(&answer.body),
                    Control::Read { .. } => logical_of_read(&answer.body),
                    _ => 0,
                });
                Ok((answer, room))
            }
            // an owner's request to the node that runs it: the door serves no owner (its HTTP
            // claim does)
            Kind::Owner => {
                t.counts.refused.fetch_add(1, Ordering::Relaxed);
                bail!("forbidden: an owned stream, through the gateway")
            }
            // a hello again, a replicate, anything a node says to a node
            k => {
                t.counts.refused.fetch_add(1, Ordering::Relaxed);
                bail!("forbidden: {k:?}")
            }
        }
    }

    /// Sends a request to node `first`, then to the others in turn until one answers
    /// (`MeshClient::ask_in_turn`), and gives its answer the tenant's request id. A node's
    /// refusal is an answer; a node that cannot be reached is not. A read is asked of the next
    /// node early (`repeat`); any other request (a commit) once the one before failed, and one
    /// whose answer was lost is then sent again, which a commit may be. A delete may not, and
    /// goes through `MeshClient::once`.
    async fn forward(&self, first: usize, body: Bytes, id: u64, repeat: bool) -> Result<Frame> {
        let answer = self.mc.ask_in_turn(first, Kind::Control, body, repeat, Ok);
        let (_, mut f) = answer.await?;
        f.req_id = id;
        Ok(f)
    }

    /// A read past a cursor (`Control::ReadCursor`). A node with nothing more may have missed an
    /// acknowledged batch, or be passing on another's answer, and the tenant's reader takes this
    /// door for all of the stream's nodes: the answer is batches if a node asked has any, else
    /// nothing once `n - copies + 1` of the stream's nodes say so (`EndCoversAcked`,
    /// crates/models/src/mesh_b.rs), as `Consumer::poll` counts them. Else a node's refusal, or
    /// an error. The nodes are asked where the stream is at each such read, before they are read
    /// (rule `asks_again`, crates/models/src/lists.rs), of the node that answered first (a frozen
    /// one before it is waited for once), and all read at once. Too few answers in time: said
    /// before the tenant's SDK, which waits for this door as the door does for a node, gives up.
    // Limitation: an empty read asks every node of the stream; keep the nodes for a while, as the
    // SDKs do, if tailing tenants' empty reads cost too much
    async fn poll(&self, stream: &str, first: usize, body: Bytes, id: u64) -> Result<Frame> {
        let (began, within) = (crate::clock::now(), self.mc.rpc_timeout * 5 / 6);
        let one = self
            .mc
            .ask_in_turn(first, Kind::Control, body.clone(), true, Ok);
        let (node, mut one) = one.await?;
        if says_nothing_more(&one) == Some(false) {
            one.req_id = id;
            return Ok(one);
        }
        let its = self.mc.nodes_of(stream, node).await?;
        let need = its.len() - its.len().min(2) + 1; // the producers' copies: 2, or one node's
        // (a task each, which goes on when this returns: a node that never answers is found so)
        let mut asking = futures_util::stream::FuturesUnordered::new();
        for (node, _) in its {
            let (mc, body) = (self.mc.clone(), body.clone());
            asking.push(tokio::spawn(async move {
                mc.raw(node, Kind::Control, body).await
            }));
        }
        let (mut answered, mut refused) = (0, None);
        while let Ok(Some(r)) = tokio::time::timeout_at(
            (began + within).into(),
            futures_util::StreamExt::next(&mut asking),
        )
        .await
        {
            let Ok(mut f) = r.context("a read")? else {
                continue;
            };
            f.req_id = id;
            match says_nothing_more(&f) {
                Some(false) => return Ok(f),
                Some(true) if answered + 1 == need => return Ok(f),
                Some(true) => answered += 1,
                None => refused = Some(f),
            }
        }
        refused.with_context(|| {
            format!("a read of {stream} needs {need} nodes, {answered} answered: try again")
        })
    }

    /// What the nodes of the stream say they hold (`Control::Ends`), for a tenant's reader to fold
    /// by: every node's, or it folds nothing (`ControlResp::ends_of`). A node that has not answered
    /// within five sixths of an `rpc_timeout` is one that did not: a tenant's SDK that waits one for
    /// this door hears so. Its request goes on, by which a node that never answers is found so.
    async fn ends(&self, stream: &str, first: usize, ask: &Control) -> Result<ControlResp> {
        let by = (crate::clock::now() + self.mc.rpc_timeout * 5 / 6).into();
        let its = self.mc.nodes_of(stream, first).await?;
        let nodes = its.len();
        let asked = its.into_iter().map(|(node, _)| {
            let (mc, ask) = (self.mc.clone(), ask.clone());
            let r = tokio::spawn(async move { mc.control(node, &ask).await });
            async move {
                match tokio::time::timeout_at(by, r).await.ok()?.ok()?.ok()? {
                    ControlResp::Ends { ends, newest } => Some((ends, newest)),
                    _ => None, // (`EndsOf` too: a node's own answer is of one)
                }
            }
        });
        let said = futures_util::future::join_all(asked).await;
        Ok(ControlResp::ends_of(
            said.into_iter().flatten().collect(),
            nodes,
        ))
    }

    /// An append: the ack the tenant gets. Refused before any side effect when the token
    /// does not write the batch's stream or its key is not taken (`Rejected`: the SDK does
    /// not retry it), or the tenant is over its rate past what an append may wait or no node
    /// could say whether its key is good (`Unknown`: it does).
    async fn append(&self, body: Bytes, who: &Who) -> Bytes {
        let ack = |status, crc| {
            Ack {
                status,
                copies: 0,
                nodes: vec![],
                crc,
            }
            .encode()
        };
        let batch = decode_append(body).ok();
        let crc = ack_crc(batch.as_ref().map_or(0, |(_, b)| batch_ident(b)));
        let t = match self.tenant(who).await {
            Ok(Some(t)) => t,
            Ok(None) => return ack(AckStatus::Rejected, crc),
            Err(_) => return ack(AckStatus::Unknown, crc),
        };
        t.meter(Use::Requests, 1);
        let Some((copies, batch)) = batch else {
            t.counts.refused.fetch_add(1, Ordering::Relaxed);
            return ack(AckStatus::Rejected, 0);
        };
        let stream = Batch::stream_of(&batch).and_then(|s| std::str::from_utf8(s).ok());
        let Some(stream) = stream.filter(|s| self.allow(&t, Need::Write(s)).is_ok()) else {
            return ack(AckStatus::Rejected, crc);
        };
        // a tenant at its quota stores no more and starts no stream (and reads and deletes
        // as before); one over its rate waits its turn, or is told the outcome is unknown
        match t.held.admit(stream, batch.len() as u64).await {
            Ok(()) => {}
            Err(Refused::Quota(_)) => {
                t.counts.refused.fetch_add(1, Ordering::Relaxed);
                return ack(AckStatus::Rejected, crc);
            }
            Err(Refused::Rate) => {
                t.counts.over_rate.fetch_add(1, Ordering::Relaxed);
                return ack(AckStatus::Unknown, crc);
            }
        }
        // the node's ack as it is: it names the copies and the nodes that hold them. A node
        // that cannot say the batch is stored (`Unknown`), or does not answer: the next, within
        // the wait the tenant's SDK gives this door
        let first = preferred(stream, self.mc.node_count());
        let (r, stored) = self.mc.append_round(first, &batch, copies).await;
        if t.held.meters() {
            // (what this append stored: a `Duplicate` was stored by one before it, metered then,
            // unless this one's `Ok` is still to come from a slower node: `Use::AppendedEvents`)
            let (t, batch) = (t.clone(), batch.clone());
            let meter = async move {
                if stored.await {
                    let wire = batch.len() as u64;
                    let (events, bytes) = logical(batch);
                    t.meter(Use::AppendedEvents, events);
                    t.meter(Use::AppendedBytes, bytes);
                    t.meter(Use::AppendedWireBytes, wire);
                }
            };
            match &r {
                Ok(r) if r.ack.status == AckStatus::Ok => meter.await, // (before its answer)
                _ => drop(tokio::spawn(meter)),
            }
        }
        match r {
            Ok(r) => {
                t.counts.appends.fetch_add(1, Ordering::Relaxed);
                (t.counts.append_bytes).fetch_add(batch.len() as u64, Ordering::Relaxed);
                r.ack.encode()
            }
            Err(e) => match e.downcast::<leader0_wire::client::Refused>() {
                Ok(refused) => refused.0.encode(),
                Err(_) => ack(AckStatus::Unknown, crc),
            },
        }
    }

    /// A live feed of one of the tenant's streams: the feed of a node, frame for frame, over
    /// a connection of its own, which ends the node's feed when the tenant's ends (a feed
    /// ends with its connection). Limitation: a connection to a node per feed; a frame that
    /// ends one feed, and feeds sharing a connection, when tenants park many tails.
    /// Limitation: a feed whose tenant does not read holds up to five of its node's frames
    /// (the four its connection read ahead and the one waiting for the meter), which the
    /// connection's `CONN_OUT_BYTES` does not count. Room cannot be taken before the frame
    /// is awaited: an idle feed would hold it, and seven idle feeds would starve a
    /// connection's eighth. A feed that pulls from its node only when it holds room (a
    /// credit frame, or a socket it waits on to be readable) when parked tails of large
    /// batches show in a gateway's memory.
    async fn feed(&self, f: Frame, who: &Who, tx: &Out) -> Result<()> {
        let sub = Subscribe::decode(&f.body)?;
        let t = self.taken(who).await?;
        self.allow(&t, Need::Read(&sub.stream))?;
        t.meter(Use::Requests, 1);
        // a place among the tenant's feeds (the connection's is its caller's)
        let place = t.feeds.clone().try_acquire_owned();
        let _place = place.ok().with_context(|| {
            format!(
                "more than {} live feeds of a tenant's",
                self.cfg.tenant_feeds
            )
        })?;
        // (a feed is one request that lasts: its key is asked about as often as a request's)
        let mut again = tokio::time::interval(KEY_TTL);
        let stream = sub.stream.as_str();
        // (as this version writes it, which a node of the protocol before takes too)
        let body = Bytes::from(serde_json::to_vec(&sub)?);
        let first = preferred(stream, self.mc.node_count());
        let opened = self.mc.feed_in_turn(first, Kind::Subscribe, body, 4);
        let (_conn, _, mut rx) = opened.await.context("no node took the feed")?;
        loop {
            tokio::select! {
                got = rx.recv() => {
                    // (the node ended it: the tenant is told, and opens it again)
                    let Some(mut push) = got else { bail!("the feed's node ended it") };
                    push.req_id = f.req_id;
                    t.meter_with(Use::ReadBytes, || logical(push.body.clone()).1);
                    anyhow::ensure!(tx.send(push, &mut None).await, "the tenant went");
                }
                () = tx.closed() => return Ok(()),
                _ = again.tick() => drop(self.taken(who).await?),
            }
        }
    }
}

impl Gateway {
    /// A tenant's feed of several streams: one of its places among its feeds, opened
    /// on a node, which carries the members it does not hold (`Node::relay_many`). The nodes
    /// see the gateway, so the tenant is kept to its prefixes here: a member outside them is
    /// refused with why in the gateway's own answer, and never reaches a node. What the node
    /// answers and pushes is passed on, its pushes metered as the tenant's reads, and the
    /// tenant's key is asked about as often as a request's.
    async fn feed_many(
        &self,
        first: Frame,
        who: &Who,
        tx: &Out,
        mut changes: mpsc::Receiver<Frame>,
    ) -> Result<()> {
        let t = self.taken(who).await?;
        t.meter(Use::Requests, 1);
        let place = t.feeds.clone().try_acquire_owned();
        let _place = place.ok().with_context(|| {
            format!(
                "more than {} live feeds of a tenant's",
                self.cfg.tenant_feeds
            )
        })?;
        let mut again = tokio::time::interval(KEY_TTL);
        // a change, its members outside the tenant's prefixes answered here
        let kept = async |f: &Frame| -> Result<SubscribeMany> {
            let mut c: SubscribeMany = serde_json::from_slice(&f.body)?;
            let mut done = FeedChanged::default();
            c.add.retain(|s| match self.allow(&t, Need::Read(s)) {
                Ok(()) => true,
                Err(e) => {
                    done.refused.push((s.clone(), e.to_string()));
                    false
                }
            });
            if done != FeedChanged::default() {
                let body = serde_json::to_vec(&done).expect("json");
                let f = Frame::new(Kind::ControlResp, f.req_id, body.into());
                anyhow::ensure!(tx.send(f, &mut None).await, "the tenant went");
            }
            Ok(c)
        };
        let c = kept(&first).await?;
        let n = self.mc.node_count();
        let at = c.add.first().map_or(0, |s| preferred(s, n));
        let body = Bytes::from(serde_json::to_vec(&c)?);
        let opened = (self.mc).feed_in_turn(at, Kind::SubscribeMany, body, 1024);
        let (conn, id, mut rx) = opened.await.context("no node took the feed")?;
        loop {
            tokio::select! {
                got = rx.recv() => {
                    // (the node ended it: the tenant is told, and opens it again)
                    let Some(mut f) = got else { bail!("the feed's node ended it") };
                    f.req_id = first.req_id;
                    if f.kind == Kind::Push {
                        t.meter_with(Use::ReadBytes, || logical(f.body.clone()).1);
                    }
                    anyhow::ensure!(tx.send(f, &mut None).await, "the tenant went");
                }
                f = changes.recv() => {
                    // (its connection ended)
                    let Some(f) = f else { return Ok(()) };
                    let c = serde_json::to_vec(&kept(&f).await?).expect("json");
                    conn.again(Frame::new(Kind::SubscribeMany, id, c.into())).await?;
                }
                () = tx.closed() => return Ok(()),
                _ = again.tick() => drop(self.taken(who).await?),
            }
        }
    }
}

/// The frames door of `cfg`, with a tenancy for tests (`admit::testing::Counted`).
#[cfg(test)]
fn open_gw(cfg: Config) -> Result<Arc<Gateway>> {
    let counted =
        |_: &leader0_client::Client| crate::admit::testing::Counted::new() as Arc<dyn Admit>;
    Ok(Gateway::open_with(
        cfg.clone(),
        Shared::open(&cfg, counted)?,
    ))
}

#[cfg(test)]
mod props {
    use super::*;
    use crate::admit::testing::Counted;
    use proptest::prelude::*;

    proptest::proptest! {
        /// Why: a tenant is billed the same for an event whichever door it came by, and the
        /// HTTP door counts an encoded event at its rebuilt length. Through this door the
        /// codec's events (a whole-event tag, then the recipe) count their rebuilt length;
        /// any other its payload; an answer of batches the sum of its batches' events, and
        /// one cut short only what it holds whole.
        #[test]
        fn an_event_counts_its_logical_bytes_whole_or_encoded(
            events in proptest::collection::vec(proptest::collection::vec(proptest::prelude::any::<u8>(), 1..300), 1..6),
            cut in 0usize..4000,
        ) {
            let log = LogId { stream: "s".into(), writer: "w".into(), epoch: 1 };
            let mut enc = leader0_wire_agents::extents::Encoder::new(Default::default());
            let (mut coded, mut raw) = (vec![], vec![]);
            for (seq, ev) in events.iter().enumerate() {
                let recipe = enc.encode(seq as u64, ev).unwrap();
                coded.push([&[leader0_wire::chunks::WHOLE][..], &recipe].concat());
                // (a first byte that is no chunk tag: an event as it is)
                raw.push([&[9u8][..], ev].concat());
            }
            let batch = |evs: &[Vec<u8>]| {
                let evs: Vec<(u64, &[u8])> = evs.iter().map(|e| (0, &e[..])).collect();
                Batch::encode(&log, 0, &evs).unwrap()
            };
            let logical_sum: u64 = events.iter().map(|e| e.len() as u64).sum();
            let (coded, raw) = (batch(&coded), batch(&raw));
            proptest::prop_assert_eq!(logical(coded.clone()), (events.len() as u64, logical_sum));
            proptest::prop_assert_eq!(logical(raw.clone()).1, logical_sum + events.len() as u64);
            let mut body = BytesMut::new();
            for b in [&coded, &raw] {
                body.extend_from_slice(&(b.len() as u32).to_le_bytes());
                body.extend_from_slice(b);
            }
            let body = body.freeze();
            let whole = logical_of_batches(&body);
            proptest::prop_assert_eq!(whole, 2 * logical_sum + events.len() as u64);
            // cut short anywhere: the batches it holds whole, and nothing of a damaged one
            let short = body.slice(..cut.min(body.len()));
            let first = 4 + coded.len();
            let want = if short.len() == body.len() { whole } else if short.len() >= first { logical_sum } else { 0 };
            proptest::prop_assert_eq!(logical_of_batches(&short), want);
            proptest::prop_assert_eq!(logical(Bytes::from_static(b"not a batch")), (0, 0));
            // a snapshot read's events (text: what its answer carries as it is), and nothing
            // of another answer
            let text: Vec<Event> = (events.iter().enumerate())
                .map(|(seq, e)| Event {
                    stream: "s".into(),
                    writer: "w".into(),
                    epoch: 1,
                    seq: seq as u64,
                    event_time_us: 0,
                    payload: Bytes::from(vec![b'x'; e.len()]),
                })
                .collect();
            let read = ControlResp::Read { events: text, coverage: vec![] };
            let read = serde_json::to_vec(&read).unwrap();
            proptest::prop_assert_eq!(logical_of_read(&read), logical_sum);
            proptest::prop_assert_eq!(logical_of_read(b"{\"op\":\"committed\"}"), 0);
        }
    }

    /// Why: out of descriptors an accept fails at once, every time, until one is free. A
    /// listener that tried again without a pause took a core for as long as that lasted; it
    /// must wait between tries, and still take the connection once it can.
    #[tokio::test]
    async fn a_failed_accept_is_tried_again_after_a_pause() {
        let tries = std::cell::Cell::new(0u32);
        let t = crate::clock::now();
        let got = retried(|| {
            tries.set(tries.get() + 1);
            let r = match tries.get() {
                1..=3 => Err(std::io::Error::other("too many open files")),
                n => Ok(n),
            };
            async move { r }
        });
        assert_eq!(got.await, 4);
        let waited = crate::clock::elapsed(t);
        assert!(waited >= 3 * ACCEPT_PAUSE, "{waited:?}");
    }

    fn token(token: &str, prefixes: &[&str]) -> TokenConfig {
        TokenConfig {
            token: token.into(),
            prefixes: prefixes.iter().map(|p| p.to_string()).collect(),
            read: true,
            write: true,
            append_bytes_per_s: None,
        }
    }

    fn config(tokens: Vec<TokenConfig>) -> Config {
        let at = serde_json::json!({"nodes": ["tcp://127.0.0.1:1"], "node_token": "nodes",
            "tokens": tokens, "inflight_bytes": 1 << 20, "rpc_timeout_ms": 100});
        serde_json::from_value(at).unwrap()
    }

    /// Why: a tenant through both doors has one ledger and one rate, and a key is asked
    /// about once: the doors `leader0_gateway::open` builds take one `Shared` (one tenancy, and
    /// one for each token), not one each (nothing else would notice a door that built its
    /// own: the nodes count a rate for the cluster while they answer). The HTTP door is built
    /// only to listen.
    #[tokio::test]
    async fn the_doors_hold_one_tenancy_and_one_rate_a_tenant() {
        let mut cfg = config(vec![token("a", &["acme/"]), token("b", &["bolt/"])]);
        cfg.tokens[0].append_bytes_per_s = Some(1000);
        cfg.listen_tcp = Some("127.0.0.1:0".parse().unwrap());
        let counted: crate::MakeAdmit = |_| Counted::new();
        let (none, ..) = crate::doors(&cfg, counted, crate::NO_PRODUCTS).unwrap();
        assert!(none.is_none(), "no HTTP door that does not listen");
        cfg.listen_http = Some("127.0.0.1:0".parse().unwrap());
        let (http, gw, shared) = crate::doors(&cfg, counted, crate::NO_PRODUCTS).unwrap();
        let (http, gw) = (http.unwrap(), gw.unwrap());
        assert!(Arc::ptr_eq(&http.shared.admit, &shared.admit));
        assert!(Arc::ptr_eq(&gw.admit, &shared.admit));
        for (i, t) in gw.tenants.iter().enumerate() {
            assert!(Arc::ptr_eq(&t.held, &shared.tenants[i].1), "{i}");
            assert!(Arc::ptr_eq(&t.held, &http.shared.tenants[i].1), "{i}");
            assert!(Arc::ptr_eq(
                &t.held,
                &crate::http::model::tenant_of(&http, i).held
            ));
        }
    }

    /// Why: a tenant's rate is its own token's: a share whose tokens come in another order
    /// than the config's must not give one tenant another's limiter (the join was by
    /// position, checked by length alone).
    #[test]
    fn each_tenant_takes_its_own_limiter_whatever_the_order_of_the_share() {
        let mut a = token("a", &["acme/"]);
        a.append_bytes_per_s = Some(1000);
        let mut b = token("b", &["bolt/"]);
        b.append_bytes_per_s = Some(5000);
        let client = leader0_client::Client::connect(&["tcp://127.0.0.1:1"], "nodes").unwrap();
        let counted = Counted::new();
        let share = Shared::new(client, "nodes", &[b.clone(), a.clone()], counted.clone());
        let gw = Gateway::open_with(config(vec![a, b]), share.unwrap());
        for t in &gw.tenants {
            let key = counted.rate_of(&t.held).expect("a rate");
            assert_eq!(key, leader0_node::node::rate_key(&t.cfg.token));
        }
    }

    fn hello(token: &str, node_id: Option<u32>) -> Vec<u8> {
        let h = Hello {
            token: token.into(),
            node_id,
            incarnation: None,
            protocol: None,
        };
        serde_json::to_vec(&h).unwrap()
    }

    /// Why: the door's budget (`inflight_bytes`) bounds what its tenants' requests hold while
    /// a node is asked: a request holds its bytes of it until it is answered, so
    /// requests to a node that is slow to answer wait for room instead of piling up.
    #[tokio::test]
    async fn a_request_holds_its_bytes_of_the_budget_until_it_is_answered() {
        // a node that takes the connection and never answers
        let silent = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let node = silent.local_addr().unwrap();
        tokio::spawn(async move {
            let mut held = vec![];
            while let Ok((c, _)) = silent.accept().await {
                held.push(c);
            }
        });
        let mut cfg = config(vec![token("a", &["acme/"])]);
        (cfg.nodes, cfg.rpc_timeout_ms) = (vec![format!("tcp://{node}")], 10_000);
        let gw = open_gw(cfg).unwrap();
        let (client, server) = tokio::io::duplex(1 << 20);
        let (sr, sw) = tokio::io::split(server);
        tokio::spawn(gw.clone().serve_conn(Box::new(sr), Box::new(sw)));
        let log = LogId {
            stream: "acme/s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let batch = Batch::encode(&log, 0, &[(0, &[7u8; 100_000][..])]).unwrap();
        let mut out = BytesMut::new();
        Frame::new(Kind::Hello, 1, hello("a", None).into()).encode_into(&mut out);
        Frame::new(Kind::Append, 2, encode_append(1, &batch)).encode_into(&mut out);
        let (_cr, mut cw) = tokio::io::split(client);
        tokio::io::AsyncWriteExt::write_all(&mut cw, &out)
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(gw.admitted.held() > 100_000, "{} held", gw.admitted.held());
    }

    /// Why: an owner counts a majority of the stream's nodes, and the gateway is one door to them all: it would count one node's
    /// promise as a majority's, and an owner that took over through it lost the events
    /// acknowledged to the one before when that one node froze. The owner's requests are
    /// refused, before any node is asked (its one node here takes no connection).
    #[tokio::test]
    async fn an_owner_s_requests_are_refused_before_any_node_is_asked() {
        let gw = open_gw(config(vec![token("a", &["acme/"])])).unwrap();
        let (client, server) = tokio::io::duplex(1 << 20);
        let (sr, sw) = tokio::io::split(server);
        tokio::spawn(gw.clone().serve_conn(Box::new(sr), Box::new(sw)));
        let stream = "acme/s".to_string();
        let asks = [
            Control::Promise {
                stream: stream.clone(),
                epoch: 1,
            },
            Control::Own {
                stream: stream.clone(),
                epoch: 1,
                log: vec![(1, 0)],
                batch: None,
                gone: 0,
                acked: 0,
                ckpt: None,
                handed: false,
            },
            // (a delete fenced at an owner's epoch: the owner's, past this door's count)
            Control::DeleteOwned {
                stream: stream.clone(),
                epoch: 1,
            },
            // (an owner log by its sequence: what readers do not read yet)
            Control::FetchLog {
                log: LogId {
                    stream,
                    writer: OWNER.into(),
                    epoch: 1,
                },
                from_seq: 0,
                max_bytes: 1 << 20,
                times: false,
                end: None,
            },
        ];
        let mut out = BytesMut::new();
        Frame::new(Kind::Hello, 1, hello("a", None).into()).encode_into(&mut out);
        for (id, c) in (2..).zip(&asks) {
            let body = serde_json::to_vec(c).unwrap();
            Frame::new(Kind::Control, id, body.into()).encode_into(&mut out);
        }
        // (and an SDK's claim of the owner a node runs: `Kind::Owner`)
        let claim = leader0_wire::proto::OwnerReq::Claim {
            stream: "acme/s".into(),
            epoch: 1,
        };
        let body = leader0_wire::proto::encode_owner(&claim, &[]);
        Frame::new(Kind::Owner, 6, body).encode_into(&mut out);
        let (mut cr, mut cw) = tokio::io::split(client);
        tokio::io::AsyncWriteExt::write_all(&mut cw, &out)
            .await
            .unwrap();
        let mut buf = BytesMut::new();
        let mut ids = vec![];
        for i in 0..=asks.len() + 1 {
            let f = read_frame_max(&mut cr, &mut buf, 1 << 20)
                .await
                .unwrap()
                .unwrap();
            if i == 0 {
                assert_eq!(f.kind, Kind::Ack, "the hello's answer");
                continue;
            }
            let why = String::from_utf8_lossy(&f.body).to_string();
            assert_eq!(f.kind, Kind::Error, "{why}");
            assert!(why.contains("forbidden") && why.contains("owned"), "{why}");
            ids.push(f.req_id);
        }
        ids.sort();
        assert_eq!(ids, [2, 3, 4, 5, 6]);
        let refused = gw.counts("acme/").unwrap().refused.load(Ordering::Relaxed);
        assert_eq!(refused, 5);
    }

    /// Why: a config that does not confine a tenant must not start a gateway: an empty token
    /// is anyone's, an empty prefix is every stream, a token given twice is two tenants in
    /// one, and a tenant holding the nodes' token is a tenant the nodes obey.
    #[test]
    fn a_config_that_would_not_confine_a_tenant_is_refused_at_the_open() {
        let open = |tokens| {
            open_gw(config(tokens))
                .map(|_| ())
                .map_err(|e| e.to_string())
        };
        assert!(open(vec![token("a", &["acme/"]), token("b", &["bolt/"])]).is_ok());
        for (bad, why) in [
            (vec![token("", &["acme/"])], "empty"),
            (vec![token("nodes", &["acme/"])], "the nodes' token"),
            (
                vec![token("a", &["acme/"]), token("a", &["bolt/"])],
                "twice",
            ),
            (vec![token("a", &[])], "prefixes"),
            (vec![token("a", &["acme/", ""])], "prefixes"),
            // (the usage ledgers: every tenant's meter)
            (vec![token("a", &["_"])], "usage ledgers"),
            (
                vec![token("a", &["acme/", "_usage/acme/"])],
                "usage ledgers",
            ),
        ] {
            let e = open(bad).unwrap_err();
            assert!(e.contains(why), "{e}");
        }
        let mut zero = token("a", &["acme/"]);
        zero.append_bytes_per_s = Some(0);
        assert!(open(vec![zero]).unwrap_err().contains("rate"));
        let mut c = config(vec![]);
        c.node_token = String::new();
        assert!(open_gw(c).is_err());
        let mut c = config(vec![]);
        c.nodes = vec!["not an address".into()];
        assert!(open_gw(c).is_err());
    }

    proptest! {
        /// Why: a connection is its token's tenant and no other's. Any string that is not
        /// exactly a tenant's token is no one: not the nodes' token (the gateway's own
        /// identity), not a prefix or an extension of a token, and never a hello that claims
        /// to be a node.
        #[test]
        fn a_hello_is_a_tenant_exactly_when_it_carries_that_tenant_s_token(
            tokens in prop::collection::btree_set("[ab]{1,4}", 1..4),
            tried in "[ab]{0,5}",
            node_id in prop::option::of(0u32..3),
        ) {
            let tokens: Vec<String> = tokens.into_iter().collect();
            let cfg = config(tokens.iter().map(|t| token(t, &["acme/"])).collect());
            let gw = open_gw(cfg).unwrap();
            let want = tokens.iter().position(|t| *t == tried).filter(|_| node_id.is_none());
            prop_assert_eq!(gw.authenticate(&hello(&tried, node_id)).ok(), want.map(Who::Token));
            // a key is one only as a client's token that is no tenant's; whether it is taken
            // is the nodes' to say
            let key = format!("pk_acme_k1_{tried}x");
            let who = gw.authenticate(&hello(&key, node_id)).ok();
            prop_assert_eq!(who, node_id.is_none().then(|| Who::Key(key.as_str().into())));
            prop_assert!(gw.authenticate(&hello("nodes", None)).is_err());
            prop_assert!(gw.authenticate(b"not json").is_err());
        }

        /// Why: every gateway must send a stream's requests to the same node first, or a
        /// stream's producers behind two gateways meet two dedup indexes; and the node must
        /// be one of the cluster's.
        #[test]
        fn a_stream_s_first_node_is_one_of_the_nodes_and_the_same_every_time(
            stream in ".{0,20}",
            nodes in 1usize..32,
        ) {
            let at = preferred(&stream, nodes);
            prop_assert!(at < nodes);
            prop_assert_eq!(at, preferred(&stream, nodes));
            // and the node the SDK's own producers start at (`leader0_client`: a hash of the
            // name), so that a stream written through a gateway and by a node's own client
            // meets one dedup index
            let hashed = xxhash_rust::xxh3::xxh3_64(stream.as_bytes()) % nodes as u64;
            prop_assert_eq!(at as u64, hashed);
        }
    }

    /// A node over TCP that takes a hello and answers every other request with `answer`'s
    /// frame (for its req_id); and how many it was asked.
    pub(super) async fn fake_node(
        answer: fn(u64) -> Frame,
    ) -> (
        leader0_wire::transport::Addr,
        Arc<std::sync::atomic::AtomicUsize>,
    ) {
        use tokio::io::AsyncWriteExt;
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("tcp://{}", l.local_addr().unwrap())
            .parse()
            .unwrap();
        let asked = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let count = asked.clone();
        tokio::spawn(async move {
            while let Ok((c, _)) = l.accept().await {
                let count = count.clone();
                tokio::spawn(async move {
                    let (mut r, mut w) = c.into_split();
                    let mut buf = bytes::BytesMut::new();
                    while let Ok(Some(f)) = leader0_wire::rpc::read_frame(&mut r, &mut buf).await {
                        let out = match f.kind {
                            Kind::Hello => {
                                let speaks = Bytes::copy_from_slice(&PEER_PROTOCOL.to_le_bytes());
                                Frame::new(Kind::Ack, f.req_id, speaks)
                            }
                            _ => {
                                count.fetch_add(1, Ordering::Relaxed);
                                answer(f.req_id)
                            }
                        };
                        let mut bytes = bytes::BytesMut::new();
                        out.encode_into(&mut bytes);
                        if w.write_all(&bytes).await.is_err() {
                            return;
                        }
                    }
                });
            }
        });
        (addr, asked)
    }

    /// Why: an operator writes the gateway's config by hand. What it leaves out must take
    /// the documented value, and a field it misspells must stop the gateway, not be ignored
    /// (a misspelt `tokens` would be a gateway that knows no tenant).
    #[test]
    fn a_config_takes_its_defaults_and_refuses_a_field_it_does_not_know() {
        let minimal = r#"{"listen_tcp": "127.0.0.1:7100", "nodes": ["tcp://127.0.0.1:7000"],
            "node_token": "nodes", "tokens": [{"token": "a", "prefixes": ["acme/"]}]}"#;
        let c: Config = serde_json::from_str(minimal).unwrap();
        assert_eq!((c.inflight_bytes, c.rpc_timeout_ms), (256 << 20, 1500));
        assert_eq!((c.max_conns, c.tenant_feeds), (16_384, 4096));
        assert!(c.tls.is_none() && c.tokens[0].read && c.tokens[0].write);
        assert!(open_gw(c).is_ok());
        let misspelt = minimal.replace("node_token", "nodes_token");
        assert!(serde_json::from_str::<Config>(&misspelt).is_err());
    }

    /// Why: where a request goes is by its stream, and a request about no stream has none:
    /// the rule must be the node's own (`need`), so that a request the node treats as a
    /// stream's is sent to that stream's node and checked against that stream.
    #[test]
    fn a_request_s_stream_is_the_one_its_need_names() {
        let s = || "acme/1".to_string();
        let read = Control::ReadCursor {
            stream: s(),
            cursor: vec![],
            max_bytes: 1,
            times: false,
        };
        assert_eq!(stream_of(&read), Some("acme/1"));
        assert_eq!(stream_of(&Control::Delete { stream: s() }), Some("acme/1"));
        assert_eq!(stream_of(&Control::Nodes { stream: s() }), Some("acme/1"));
        assert_eq!(stream_of(&Control::Status), None);
    }
}

/// The frames door's side of `Kind::AppendMany` (crates/models/src/append_many.rs), on a node
/// alone over loopback, against a reference door sent each append alone.
#[cfg(test)]
mod model_latest {
    use super::*;
    use crate::admit::testing::Counted;
    use bytes::{BufMut, BytesMut};

    /// A stand-in node: `answer` to `Latest`, `Position` and `ReadEvent`, a refusal to anything
    /// else.
    async fn node(answer: ControlResp) -> String {
        node_among(answer, Default::default()).await
    }

    /// `node`, one of `nodes`: it says so (`Control::Nodes`) once they are there.
    async fn node_among(
        answer: ControlResp,
        nodes: Arc<parking_lot::Mutex<Vec<String>>>,
    ) -> String {
        node_that(move |c| match c {
            Control::Latest { .. }
            | Control::Position { .. }
            | Control::ReadEvent { .. }
            | Control::CursorAt { .. } => Some(answer.clone()),
            Control::Nodes { .. } if !nodes.lock().is_empty() => {
                let nodes = (0..).zip(nodes.lock().clone());
                let nodes = nodes.map(|(id, addr)| Member {
                    group: None,
                    id,
                    domain: format!("d{id}"),
                    addr,
                });
                Some(ControlResp::Nodes {
                    nodes: nodes.collect(),
                    dedup: None,
                    earlier: 0,
                })
            }
            _ => None,
        })
        .await
    }

    /// A stand-in node: what `answer` says to a request, a refusal where it says none.
    async fn node_that(
        answer: impl Fn(Control) -> Option<ControlResp> + Send + Sync + 'static,
    ) -> String {
        let json = |r| (Kind::ControlResp, serde_json::to_vec(&r).unwrap().into());
        node_of_frames(move |c| answer(c).map(json)).await
    }

    /// `node_that`, of answers of any kind.
    async fn node_of_frames(
        answer: impl Fn(Control) -> Option<(Kind, Bytes)> + Send + Sync + 'static,
    ) -> String {
        use tokio::io::AsyncWriteExt;
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("tcp://{}", l.local_addr().unwrap());
        let answer = Arc::new(answer);
        tokio::spawn(async move {
            while let Ok((mut c, _)) = l.accept().await {
                let answer = answer.clone();
                tokio::spawn(async move {
                    let mut buf = bytes::BytesMut::new();
                    while let Ok(Some(f)) = leader0_wire::rpc::read_frame(&mut c, &mut buf).await {
                        let out = match f.kind {
                            Kind::Hello => {
                                let p = PEER_PROTOCOL.to_le_bytes().to_vec();
                                Frame::new(Kind::Ack, f.req_id, p.into())
                            }
                            _ => match serde_json::from_slice(&f.body).ok().and_then(|c| answer(c))
                            {
                                Some((kind, body)) => Frame::new(kind, f.req_id, body),
                                None => {
                                    Frame::new(Kind::Error, f.req_id, Bytes::from_static(b"no"))
                                }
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
        addr
    }

    /// Why: a tenant's SDK asks the gateway as one node, and the gateway asked one node of the
    /// stream for its newest values, which can be one a put acknowledged on the other two has
    /// not reached: the gateway merges as many as meet every two, each
    /// key's newest by its order (crates/models/src/latest.rs), wherever the node behind is.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_newest_values_through_the_door_hold_a_put_one_node_missed() {
        let behind = node(ControlResp::Latest {
            entries: vec![(vec![1], vec![1])],
            order: vec![(1, "w".into(), 1, 0)],
            floor: 0,
        })
        .await;
        let held = || ControlResp::Latest {
            entries: vec![(vec![1], vec![2]), (vec![2], vec![9])],
            order: vec![(2, "w".into(), 1, 1), (0, "w".into(), 1, 2)],
            floor: 0,
        };
        let (a, b) = (node(held()).await, node(held()).await);
        for nodes in [[&behind, &a, &b], [&a, &behind, &b], [&a, &b, &behind]] {
            let config = format!(
                r#"{{"nodes": {}, "node_token": "tok",
                    "tokens": [{{"token": "acme", "prefixes": ["acme/"]}}]}}"#,
                serde_json::to_string(&nodes).unwrap()
            );
            let cfg: Config = serde_json::from_str(&config).unwrap();
            let admit = Counted::new();
            let shared = Shared::open(&cfg, move |_| admit as Arc<dyn Admit>).unwrap();
            let gw = Gateway::open_with(cfg, shared);
            let at = gw
                .spawn_listener("127.0.0.1:0".parse().unwrap())
                .await
                .unwrap();
            let sdk = leader0_client::Client::connect(&[format!("tcp://{at}")], "acme").unwrap();
            let got = sdk.latest("acme/s").await.unwrap();
            let want = vec![
                (vec![1], Bytes::from_static(&[2])),
                (vec![2], Bytes::from_static(&[9])),
            ];
            let at = nodes.iter().position(|n| *n == &behind);
            assert_eq!(got, want, "the node behind at {at:?}");
        }
    }

    /// Why: a tenant's SDK asks the gateway as one node where a stream ends, and the gateway asked
    /// the one node it sends the stream's requests to first: one that does not hold it, or has
    /// not settled, gives no end as its own, and the SDK had none however many others could say.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_end_through_the_door_is_the_stream_s_nodes_whichever_is_asked_first() {
        let its = Arc::new(std::sync::OnceLock::<Vec<Member>>::new());
        let asked = Arc::new(parking_lot::Mutex::new(vec![]));
        let node = |end: Option<u64>| {
            let (its, asked) = (its.clone(), asked.clone());
            node_that(move |c| match c {
                Control::Nodes { .. } => Some(ControlResp::Nodes {
                    nodes: its.get()?.clone(),
                    dedup: None,
                    earlier: 0,
                }),
                Control::CursorAt { settled: true, .. } => Some(ControlResp::Cursor {
                    taken: vec![],
                    cursor: Some(vec![("w".into(), 1, end?)]),
                    order: vec![],
                    generation: 0,
                    gaps: vec![],
                    missed: vec![],
                }),
                Control::CursorAt { settled, .. } => {
                    asked.lock().push(settled);
                    Some(ControlResp::Cursor {
                        taken: vec![],
                        cursor: Some(vec![]),
                        order: vec![],
                        generation: 0,
                        gaps: vec![],
                        missed: vec![],
                    })
                }
                _ => None,
            })
        };
        // one that holds none of it, one not settled, one behind, one with every batch
        let (none, unsettled) = (node(None).await, node(None).await);
        let (behind, whole) = (node(Some(1)).await, node(Some(2)).await);
        let on = [&unsettled, &behind, &whole].into_iter().zip(1..);
        let member = |(addr, id): (&String, u32)| Member {
            group: None,
            id,
            domain: String::new(),
            addr: addr.clone(),
        };
        its.set(on.map(member).collect()).unwrap();
        let mut nodes = [&none, &unsettled, &behind, &whole];
        for _ in 0..4 {
            nodes.rotate_left(1);
            let config = format!(
                r#"{{"nodes": {}, "node_token": "tok",
                    "tokens": [{{"token": "acme", "prefixes": ["acme/"]}}]}}"#,
                serde_json::to_string(&nodes).unwrap()
            );
            let cfg: Config = serde_json::from_str(&config).unwrap();
            let admit = Counted::new();
            let shared = Shared::open(&cfg, move |_| admit as Arc<dyn Admit>).unwrap();
            let gw = Gateway::open_with(cfg, shared);
            let door = gw
                .spawn_listener("127.0.0.1:0".parse().unwrap())
                .await
                .unwrap();
            let sdk = leader0_client::Client::connect(&[format!("tcp://{door}")], "acme").unwrap();
            let end = sdk.end("acme/s").await.unwrap();
            assert_eq!(end.values().copied().collect::<Vec<_>>(), [2], "{nodes:?}");
            // (a start is of nodes settled or not: one too early delivers more, and an error while
            // a list moves the stream would keep its readers out)
            assert!(
                asked.lock().is_empty(),
                "the end was asked of nodes not settled"
            );
            sdk.cursor_at("acme/s", 5, false).await.unwrap();
            assert!(std::mem::take(&mut *asked.lock()).len() >= 2, "a start");
        }
    }

    /// Why (`EndCoversAcked`: crates/models/src/mesh_b.rs): a tenant's SDK reads the gateway as one
    /// node, so an empty answer tells it that it is caught up. The gateway passed on the one of the
    /// node it asked first, which may have missed an acknowledged batch, or not have settled. Each
    /// of the nodes has the batch, has nothing more, says nothing yet or is down; whichever is asked
    /// first, a poll gives the batch if a node asked has it, is empty only by enough nodes, and else
    /// is an error.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_poll_through_the_door_is_empty_only_by_enough_of_the_stream_s_nodes() {
        #[derive(Clone, Copy, Debug, PartialEq)]
        enum Is {
            Whole,
            Behind,
            Unsettled,
            Down,
        }
        use Is::*;
        let log = LogId {
            stream: "acme/s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let batch = Batch::encode(&log, 0, &[(0, &b"x"[..])]).unwrap();
        let cases = [
            (&[Behind, Whole, Whole][..], Some(1)),
            (&[Behind, Whole, Down], Some(1)),
            (&[Unsettled, Behind, Whole], Some(1)),
            (&[Down, Unsettled, Whole], Some(1)),
            (&[Behind, Behind, Unsettled], Some(0)),
            (&[Behind, Down, Behind], Some(0)),
            (&[Behind, Unsettled, Unsettled], None),
            (&[Behind, Down, Unsettled], None),
            (&[Behind, Down, Down], None),
            // (four of five meet every two copies, three do not)
            (&[Behind, Behind, Unsettled, Behind, Behind], Some(0)),
            (&[Behind, Unsettled, Behind, Down, Behind], None),
            (&[Behind], Some(0)),
        ];
        for (are, want) in cases {
            for turn in 0..are.len() {
                for times in [false, true] {
                    let its = Arc::new(std::sync::OnceLock::<Vec<Member>>::new());
                    let mut nodes = vec![];
                    for i in 0..are.len() {
                        let (is, its) = (are[(i + turn) % are.len()], its.clone());
                        if is == Down {
                            let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
                            nodes.push(format!("tcp://{}", l.local_addr().unwrap()));
                            continue;
                        }
                        let mut held = BytesMut::new();
                        if is == Whole {
                            held.put_u32_le(batch.len() as u32);
                            held.put_slice(&batch);
                        }
                        let held = held.freeze();
                        let at = node_of_frames(move |c| match c {
                            Control::Nodes { .. } => {
                                let r = ControlResp::Nodes {
                                    nodes: its.get()?.clone(),
                                    dedup: None,
                                    earlier: 0,
                                };
                                let r = serde_json::to_vec(&r).unwrap();
                                Some((Kind::ControlResp, r.into()))
                            }
                            Control::ReadCursor { .. } if is == Unsettled => None,
                            Control::ReadCursor { times: true, .. } => {
                                let at: &[u64] = if is == Whole { &[7] } else { &[] };
                                Some((Kind::TimedBatches, encode_timed_batches(at, &held)))
                            }
                            Control::ReadCursor { .. } => Some((Kind::Batches, held.clone())),
                            _ => None,
                        });
                        nodes.push(at.await);
                    }
                    let member = |(addr, id): (&String, u32)| Member {
                        id,
                        domain: String::new(),
                        addr: addr.clone(),
                        group: None,
                    };
                    its.set(nodes.iter().zip(0..).map(member).collect())
                        .unwrap();
                    let config = serde_json::json!({"nodes": nodes, "node_token": "tok",
                        "tokens": [{"token": "acme", "prefixes": ["acme/"]}]});
                    let gw = open_gw(serde_json::from_value(config).unwrap()).unwrap();
                    let door = gw.spawn_listener("127.0.0.1:0".parse().unwrap()).await;
                    let sdk = MeshClient::new(
                        vec![format!("tcp://{}", door.unwrap()).parse().unwrap()],
                        "acme".into(),
                    );
                    let read = Control::ReadCursor {
                        stream: "acme/s".into(),
                        cursor: vec![],
                        max_bytes: 1 << 20,
                        times,
                    };
                    let body = Bytes::from(serde_json::to_vec(&read).unwrap());
                    let got = sdk.unwrap().call(0, Kind::Control, body).await;
                    let got = got.ok().map(|f| match times {
                        true => decode_timed_batches(f.body).unwrap().1,
                        false => f.body,
                    });
                    let got = got.map(|b| usize::from(!b.is_empty()));
                    assert_eq!(got, want, "{are:?} from {turn}, times: {times}");
                }
            }
        }
    }

    /// A door on `nodes`, and a tenant's SDK of it.
    async fn sdk_of(nodes: &[String]) -> leader0_client::Client {
        let config = serde_json::json!({"nodes": nodes, "node_token": "tok",
            "tokens": [{"token": "acme", "prefixes": ["acme/"]}]});
        let gw = open_gw(serde_json::from_value(config).unwrap()).unwrap();
        let door = gw.spawn_listener("127.0.0.1:0".parse().unwrap()).await;
        let door = format!("tcp://{}", door.unwrap());
        leader0_client::Client::connect(&[door], "acme").unwrap()
    }

    /// Why: the door asks for the stream's nodes when the first node read has nothing more, and
    /// asked them of the frozen nodes it had just waited for once more: a caught-up tenant's poll
    /// took longer than its SDK waits. The two nodes asked first are frozen, and the stream is on
    /// the other three.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_poll_waits_for_a_frozen_node_once() {
        // (never accepted: a frozen node's kernel completes the handshake)
        let frozen: [_; 2] =
            std::array::from_fn(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap());
        let its = Arc::new(std::sync::OnceLock::<Vec<Member>>::new());
        let mut nodes: Vec<_> = (frozen.iter())
            .map(|l| format!("tcp://{}", l.local_addr().unwrap()))
            .collect();
        for _ in 0..3 {
            let its = its.clone();
            let node = node_of_frames(move |c| match c {
                Control::Nodes { .. } => {
                    let nodes = its.get()?.clone();
                    let (dedup, earlier) = (None, 0);
                    let r = ControlResp::Nodes {
                        nodes,
                        dedup,
                        earlier,
                    };
                    Some((Kind::ControlResp, serde_json::to_vec(&r).unwrap().into()))
                }
                Control::ReadCursor { .. } => Some((Kind::Batches, Bytes::new())),
                _ => None,
            });
            nodes.push(node.await);
        }
        let member = |(addr, id): (&String, u32)| Member {
            id,
            domain: String::new(),
            addr: addr.clone(),
            group: None,
        };
        its.set(nodes[2..].iter().zip(2..).map(member).collect())
            .unwrap();
        nodes.rotate_right(preferred("acme/s", 5));
        let sdk = sdk_of(&nodes).await;
        let mut c = sdk.consumer_at("acme/s", Default::default());
        let got = c.poll(1 << 20).await;
        assert!(got.as_ref().is_ok_and(|e| e.is_empty()), "{got:?}");
    }

    /// Why: the nodes' answers in one hold each writer's name once more than a node's own, and the
    /// logs only one of them has: past what a frame takes, the door's connection to the tenant
    /// ended, and every request on it with it. The reader is told that a node's is missing, and a
    /// refused producer still the newest epochs.
    #[test]
    fn ends_past_a_frame_are_said_missing_with_the_newest_epochs() {
        let said = || (vec![("w".into(), 1, 0, 5)], vec![("w".into(), 1)]);
        let whole = || ControlResp::ends_of(vec![said(), said()], 2);
        let len = serde_json::to_vec(&whole()).unwrap().len();
        for (most, of) in [(len, Some(2)), (len - 1, None)] {
            let f = ends_frame(whole(), 7, most).unwrap();
            assert!(f.req_id == 7 && f.body.len() <= most);
            let r: ControlResp = serde_json::from_slice(&f.body).unwrap();
            assert_eq!(r.clone().ends().map(|e| e.len()), of);
            assert_eq!(r.newest(), [("w".to_string(), 1)]);
        }
    }

    /// Why: a poll returns once enough nodes answered, or its time is up, and gave up on the others'
    /// requests with it: a node whose host vanished was never found dead, and each poll left a
    /// request on its dead connection. The third node takes a connection and answers nothing on it:
    /// the door gives the connection up and dials the node again. As for what a reader folds by.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_node_silent_to_polls_is_dialled_again() {
        for ends in [false, true] {
            a_silent_node_is_dialled_again(ends).await;
        }
    }

    async fn a_silent_node_is_dialled_again(ends: bool) {
        use tokio::io::AsyncWriteExt;
        let its = Arc::new(std::sync::OnceLock::<Vec<Member>>::new());
        let mut nodes = vec![];
        for _ in 0..2 {
            let its = its.clone();
            let node = node_of_frames(move |c| match c {
                Control::Nodes { .. } => {
                    let nodes = its.get()?.clone();
                    let (dedup, earlier) = (None, 0);
                    let r = ControlResp::Nodes {
                        nodes,
                        dedup,
                        earlier,
                    };
                    Some((Kind::ControlResp, serde_json::to_vec(&r).unwrap().into()))
                }
                Control::ReadCursor { .. } => Some((Kind::Batches, Bytes::new())),
                Control::Ends { .. } => {
                    let (ends, newest) = (vec![], vec![]);
                    let r = ControlResp::Ends { ends, newest };
                    Some((Kind::ControlResp, serde_json::to_vec(&r).unwrap().into()))
                }
                _ => None,
            });
            nodes.push(node.await);
        }
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        nodes.push(format!("tcp://{}", l.local_addr().unwrap()));
        let dials = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let dialled = dials.clone();
        tokio::spawn(async move {
            let mut open = vec![];
            while let Ok((mut c, _)) = l.accept().await {
                let hello = leader0_wire::rpc::read_frame(&mut c, &mut BytesMut::new()).await;
                let id = hello.unwrap().unwrap().req_id;
                let mut b = BytesMut::new();
                Frame::new(Kind::Ack, id, PEER_PROTOCOL.to_le_bytes().to_vec().into())
                    .encode_into(&mut b);
                c.write_all(&b).await.unwrap();
                dialled.fetch_add(1, Ordering::Relaxed);
                open.push(c);
            }
        });
        let member = |(addr, id): (&String, u32)| Member {
            id,
            domain: String::new(),
            addr: addr.clone(),
            group: None,
        };
        its.set(nodes.iter().zip(0..).map(member).collect())
            .unwrap();
        nodes.rotate_right(preferred("acme/s", 3));
        let sdk = sdk_of(&nodes).await;
        let mut c = sdk.consumer_at("acme/s", Default::default());
        let until = crate::clock::now() + Duration::from_secs(10);
        while dials.load(Ordering::Relaxed) < 2 {
            assert!(
                crate::clock::now() < until,
                "never dialled again, ends: {ends}"
            );
            if ends {
                let stream = "acme/s".into();
                let r = sdk.mesh().control(0, &Control::Ends { stream }).await;
                assert!(r.unwrap().ends().is_none(), "a node did not answer");
            } else {
                assert!(c.poll(1 << 20).await.unwrap().is_empty());
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Why: one node has nothing more, one has not settled and one is frozen: too few can say, and
    /// the door waited for the frozen one as long as the tenant's SDK waits for the door. The
    /// tenant is told what the node that has not settled says, not that the door timed out.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_poll_too_few_nodes_answer_says_why_before_the_tenant_gives_up() {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let its = Arc::new(std::sync::OnceLock::<Vec<Member>>::new());
        let mut nodes = vec![];
        for settled in [true, false] {
            let its = its.clone();
            let node = node_of_frames(move |c| match c {
                Control::Nodes { .. } => {
                    let nodes = its.get()?.clone();
                    let (dedup, earlier) = (None, 0);
                    let r = ControlResp::Nodes {
                        nodes,
                        dedup,
                        earlier,
                    };
                    Some((Kind::ControlResp, serde_json::to_vec(&r).unwrap().into()))
                }
                Control::ReadCursor { .. } if settled => Some((Kind::Batches, Bytes::new())),
                _ => None,
            });
            nodes.push(node.await);
        }
        nodes.push(format!("tcp://{}", l.local_addr().unwrap()));
        let member = |(addr, id): (&String, u32)| Member {
            id,
            domain: String::new(),
            addr: addr.clone(),
            group: None,
        };
        its.set(nodes.iter().zip(0..).map(member).collect())
            .unwrap();
        nodes.rotate_right(preferred("acme/s", 3));
        let sdk = sdk_of(&nodes).await;
        let read = Control::ReadCursor {
            stream: "acme/s".into(),
            cursor: vec![],
            max_bytes: 1 << 20,
            times: false,
        };
        let body = Bytes::from(serde_json::to_vec(&read).unwrap());
        let e = sdk.mesh().call(0, Kind::Control, body).await.unwrap_err();
        assert_eq!(format!("{e:#}"), "remote error: no");
    }

    /// Why (the CursorBound model, crates/models/src/cursor.rs, Whole): a reader folds a long
    /// cursor by what every node of the stream says it holds, and the door gave it one node's
    /// answer for all of them: past the end of a writer's old epoch there, the reader dropped it,
    /// with a batch the other nodes hold still to read. The node that missed the batch is each in
    /// turn; with another that refuses or is frozen, nothing is folded, and the batch is read all the
    /// same.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_reader_through_the_door_folds_by_every_node_s_ends() {
        const OTHERS: u64 = 1100; // (past where a reader folds)
        let log = |writer: String, epoch| LogId {
            stream: "acme/s".into(),
            writer,
            epoch,
        };
        let missed = Batch::encode(&log("w".into(), 1), 5, &[(0, &b"acked"[..])]).unwrap();
        let frozen = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        for down in [None, Some(false), Some(true)] {
            for behind in 0..3 {
                let its = Arc::new(std::sync::OnceLock::<Vec<Member>>::new());
                let mut nodes = vec![];
                for i in 0..3 {
                    let (its, missed) = (its.clone(), missed.clone());
                    let node = node_of_frames(move |c| {
                        let json = |r: ControlResp| {
                            Some((Kind::ControlResp, serde_json::to_vec(&r).unwrap().into()))
                        };
                        match c {
                            Control::Nodes { .. } => json(ControlResp::Nodes {
                                nodes: its.get()?.clone(),
                                dedup: None,
                                earlier: 0,
                            }),
                            Control::Ends { .. } if down.is_some() && i == (behind + 1) % 3 => None,
                            Control::Ends { .. } => {
                                // (one slow to answer, within the time the door has, is waited for)
                                if down.is_none() && i == (behind + 1) % 3 {
                                    std::thread::sleep(Duration::from_millis(200));
                                }
                                let end = if i == behind { 5 } else { 6 };
                                let mut ends = vec![("w".into(), 1, 0, end), ("w".into(), 2, 0, 1)];
                                ends.extend((0..OTHERS).map(|k| (format!("f{k}"), 1, 0, 1)));
                                let newest = vec![("w".into(), 2)];
                                json(ControlResp::Ends { ends, newest })
                            }
                            Control::ReadCursor { cursor, stream, .. } => {
                                let c = leader0_wire::cursor::cursor_from_wire(cursor, &stream);
                                let log = LogId {
                                    stream,
                                    writer: "w".into(),
                                    epoch: 1,
                                };
                                let at = leader0_wire::cursor::position(&c, &log).unwrap_or(0);
                                let mut b = BytesMut::new();
                                if i != behind && at <= 5 {
                                    b.put_u32_le(missed.len() as u32);
                                    b.put_slice(&missed);
                                }
                                Some((Kind::Batches, b.freeze()))
                            }
                            _ => None,
                        }
                    });
                    let node = node.await;
                    nodes.push(match down {
                        // (never accepted: a frozen node)
                        Some(true) if i == (behind + 1) % 3 => {
                            format!("tcp://{}", frozen.local_addr().unwrap())
                        }
                        _ => node,
                    });
                }
                let member = |(addr, id): (&String, u32)| Member {
                    id,
                    domain: String::new(),
                    addr: addr.clone(),
                    group: None,
                };
                its.set(nodes.iter().zip(0..).map(member).collect())
                    .unwrap();
                let sdk = sdk_of(&nodes).await;
                let mut at = leader0_client::Cursor::new();
                at.insert(log("w".into(), 1), 5);
                at.insert(log("w".into(), 2), 1);
                at.extend((0..OTHERS).map(|k| (log(format!("f{k}"), 1), 1)));
                let mut c = sdk.consumer_at("acme/s", at.clone());
                at.insert(log("w".into(), 1), 6);
                let got = c.poll(1 << 20).await.unwrap();
                let got: Vec<_> = got.iter().map(|e| &e.payload[..]).collect();
                let case = format!("node {behind} behind, one not answering, frozen: {down:?}");
                assert_eq!(got, [b"acked"], "{case}");
                // (all of `w`'s first epoch read, it is folded, or not)
                let mut c = sdk.consumer_at("acme/s", at);
                assert!(c.poll(1 << 20).await.unwrap().is_empty(), "{case}");
                let folded = c.cursor()[&log("w".into(), 1)] == leader0_wire::cursor::FOLDED;
                assert_eq!(folded, down.is_none(), "{case}");
                // (a producer refused goes past the newest epoch of the nodes that answer)
                let ends = Control::Ends {
                    stream: "acme/s".into(),
                };
                let said = sdk.mesh().control(0, &ends).await.unwrap();
                assert_eq!(said.newest(), [("w".to_string(), 2)], "{case}");
            }
        }
    }

    /// Why: a commit names only writer logs its stream has, and the door asked one node which
    /// those are: a tenant that read a batch that node missed was refused the commit of it, until
    /// repair. The node behind is each in turn; a log no node has is refused still.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_position_past_a_batch_one_node_missed_is_committed_through_the_door() {
        for behind in 0..3 {
            let its = Arc::new(std::sync::OnceLock::<Vec<Member>>::new());
            let mut nodes = vec![];
            for i in 0..3 {
                let its = its.clone();
                let node = node_that(move |c| match c {
                    Control::Nodes { .. } => Some(ControlResp::Nodes {
                        nodes: its.get()?.clone(),
                        dedup: None,
                        earlier: 0,
                    }),
                    Control::CursorAt { .. } => Some(ControlResp::Cursor {
                        cursor: Some(match i == behind {
                            true => vec![],
                            false => vec![("w".into(), 1, 1)],
                        }),
                        order: vec![],
                        generation: 0,
                        gaps: vec![],
                        taken: vec![],
                        missed: vec![],
                    }),
                    Control::Commit { .. } => Some(ControlResp::Committed),
                    _ => None,
                });
                nodes.push(node.await);
            }
            let member = |(addr, id): (&String, u32)| Member {
                id,
                domain: String::new(),
                addr: addr.clone(),
                group: None,
            };
            its.set(nodes.iter().zip(0..).map(member).collect())
                .unwrap();
            let sdk = sdk_of(&nodes).await;
            for (writer, taken) in [("w", true), ("other", false)] {
                let commit = Control::Commit {
                    group: "g".into(),
                    stream: "acme/s".into(),
                    cursor: vec![(writer.into(), 1, 1)],
                    generation: 0,
                    missed: vec![],
                };
                let got = sdk.mesh().control(0, &commit).await;
                assert_eq!(
                    got.is_ok(),
                    taken,
                    "node {behind} behind, {writer}: {got:?}"
                );
            }
        }
    }

    /// Why: as an append and a read (`model_append_many`): a tenant's SDK gives the door the
    /// `rpc_timeout` the door gives a node, and what the door asks of several nodes (a stream's
    /// newest values, a group's position, which every reopened consumer asks, a stream's end, a
    /// start at a time, one event) waited all of it
    /// for a frozen one before it asked another. Three nodes, any one of them frozen, two that
    /// answer: enough of them, and each request is answered within the SDK's timeout.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn what_several_nodes_answer_comes_within_the_tenant_s_timeout_with_one_frozen() {
        let latest = ControlResp::Latest {
            entries: vec![],
            order: vec![],
            floor: 0,
        };
        let cursor = ControlResp::Cursor {
            taken: vec![],
            cursor: None,
            order: vec![],
            generation: 0,
            gaps: vec![],
            missed: vec![],
        };
        let end = ControlResp::Cursor {
            taken: vec![],
            cursor: Some(vec![("w".into(), 1, 1)]),
            order: vec![],
            generation: 0,
            gaps: vec![],
            missed: vec![],
        };
        let stream = "acme/s".to_string();
        // (an event no node gives: one trimmed it, or both that answer lack it)
        let log = LogId {
            stream: stream.clone(),
            writer: "w".into(),
            epoch: 1,
        };
        let event = |gone| {
            (
                ControlResp::Event { gone },
                Control::ReadEvent {
                    log: log.clone(),
                    seq: 0,
                },
            )
        };
        let asks = [
            event(true),
            event(false),
            (
                latest,
                Control::Latest {
                    stream: stream.clone(),
                },
            ),
            (
                cursor,
                Control::Position {
                    group: "g".into(),
                    stream: stream.clone(),
                },
            ),
            (
                end.clone(),
                Control::CursorAt {
                    stream: stream.clone(),
                    time_ms: u64::MAX,
                    settled: true,
                },
            ),
            (
                end,
                Control::CursorAt {
                    stream,
                    time_ms: 5,
                    settled: false,
                },
            ),
        ];
        // (never accepted: a frozen node's kernel completes the handshake)
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let frozen = format!("tcp://{}", l.local_addr().unwrap());
        for (answer, ask) in asks {
            for at in 0..3 {
                let said = Arc::<parking_lot::Mutex<_>>::default();
                let mut nodes = vec![];
                for _ in 0..2 {
                    nodes.push(node_among(answer.clone(), said.clone()).await);
                }
                nodes.insert(at, frozen.clone());
                *said.lock() = nodes.clone();
                let config = serde_json::json!({"nodes": nodes, "node_token": "tok",
                    "tokens": [{"token": "acme", "prefixes": ["acme/"]}]});
                let gw = open_gw(serde_json::from_value(config).unwrap()).unwrap();
                let door = gw.spawn_listener("127.0.0.1:0".parse().unwrap()).await;
                let door = format!("tcp://{}", door.unwrap());
                let sdk = leader0_client::Client::connect(&[door], "acme").unwrap();
                let got = sdk.mesh().control(0, &ask).await;
                assert!(got.is_ok(), "node {at} frozen, {ask:?}: {got:?}");
            }
        }
    }

    /// Why: a tenant's SDK that starts at a time, or at the stream's end, asks the gateway as one
    /// node, and the gateway asked one node: one behind answered a start before events logged
    /// long before that time (crates/models/src/start_time.rs, rule `quorum`). The gateway asks
    /// enough of the stream's nodes and answers with the start they give, wherever the node
    /// behind is; and a position the reader commits from it names a log that node lacks, which
    /// the gateway lets through as the stream's.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_reader_starts_through_the_door_past_what_a_node_behind_missed() {
        let at = |logs: &[(&str, u64)]| ControlResp::Cursor {
            taken: vec![],
            cursor: Some(logs.iter().map(|&(w, seq)| (w.into(), 1, seq)).collect()),
            order: vec![],
            generation: 0,
            gaps: vec![],
            missed: vec![],
        };
        for behind in 0..3 {
            let said = Arc::<parking_lot::Mutex<_>>::default();
            let mut nodes = vec![];
            for i in 0..3 {
                let logs: &[_] = if i == behind { &[] } else { &[("w", 18)] };
                nodes.push(node_among(at(logs), said.clone()).await);
            }
            *said.lock() = nodes.clone();
            let config = serde_json::json!({"nodes": nodes, "node_token": "tok",
                "tokens": [{"token": "acme", "prefixes": ["acme/"]}]});
            let gw = open_gw(serde_json::from_value(config).unwrap()).unwrap();
            let door = gw.spawn_listener("127.0.0.1:0".parse().unwrap()).await;
            let door = format!("tcp://{}", door.unwrap());
            let sdk = leader0_client::Client::connect(&[door], "acme").unwrap();
            for start in [leader0_client::Start::Time(5), leader0_client::Start::End] {
                let c = sdk.consumer("acme/s", "g", start).await.unwrap();
                let got: Vec<u64> = c.cursor().values().copied().collect();
                assert_eq!(got, [18], "the node behind at {behind}");
                // (these nodes take no commit: one the gateway passed on to them)
                let e = format!("{:#}", c.commit().await.unwrap_err());
                assert!(!e.contains("names only writer logs"), "{e}");
            }
        }
    }

    /// Why: a tenant's SDK reopens its group through the gateway as through one node, and the
    /// gateway asked one node, which can be one that missed the commit (the one-node read
    /// Jepsen's cursor workload caught; a late commit is the ordering rule's,
    /// `MC_resume_node_time`): it reads as many as meet every two copies of a commit and
    /// answers the newest by its order (the Resume model in crates/models/src/consumers.rs),
    /// wherever the node behind is.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_group_reopens_through_the_door_at_a_commit_one_node_missed() {
        let at = |seq, time| ControlResp::Cursor {
            taken: vec![],
            cursor: Some(vec![("w".into(), 1, seq)]),
            order: vec![(time, "w".into(), 1, 0)],
            generation: 0,
            gaps: vec![],
            missed: vec![],
        };
        let behind = node(at(15, 1)).await;
        let (a, b) = (node(at(18, 2)).await, node(at(18, 2)).await);
        for nodes in [[&behind, &a, &b], [&a, &behind, &b], [&a, &b, &behind]] {
            let config = format!(
                r#"{{"nodes": {}, "node_token": "tok",
                    "tokens": [{{"token": "acme", "prefixes": ["acme/"]}}]}}"#,
                serde_json::to_string(&nodes).unwrap()
            );
            let cfg: Config = serde_json::from_str(&config).unwrap();
            let admit = Counted::new();
            let shared = Shared::open(&cfg, move |_| admit as Arc<dyn Admit>).unwrap();
            let gw = Gateway::open_with(cfg, shared);
            let door = gw
                .spawn_listener("127.0.0.1:0".parse().unwrap())
                .await
                .unwrap();
            let sdk = leader0_client::Client::connect(&[format!("tcp://{door}")], "acme").unwrap();
            let start = leader0_client::Start::Committed {
                or: Box::new(leader0_client::Start::Beginning),
            };
            let c = sdk.consumer("acme/s", "g", start).await.unwrap();
            let got: Vec<u64> = c.cursor().values().copied().collect();
            let at = nodes.iter().position(|n| *n == &behind);
            assert_eq!(got, [18], "the node behind at {at:?}");
        }
    }
}

#[cfg(test)]
mod model_append_many {
    use super::*;
    use leader0_node::node::NodeConfig;
    use leader0_node_agents::Node;
    use leader0_wire::rpc::RpcClient;
    use leader0_wire::transport::Addr;
    use proptest::prelude::*;

    /// A door to a node alone, for tenant `acme` (`acme/`), and a tenant's connection to it,
    /// past its hello, with the protocol the hello's answer said.
    async fn door(dir: &std::path::Path) -> (Arc<Node>, RpcClient, u32) {
        let (_held, at) = leader0_node::test_util::reserve();
        let mut node = NodeConfig::single(0, "d0", dir.into(), "tok".into());
        (node.segment_size, node.listen_tcp) = (1 << 20, Some(at));
        let node = Node::open_as(node).await.unwrap();
        node.spawn_listeners().await.unwrap();
        let (c, speaks) = open_door(&format!("tcp://{at}")).await;
        (node, c, speaks)
    }

    /// A tenant's connection to a gateway in front of the node at `nodes`, and the protocol
    /// the door speaks.
    async fn open_door(nodes: &str) -> (RpcClient, u32) {
        open_door_as(nodes, None).await
    }

    /// `open_door`, by a client whose hello says `protocol`.
    async fn open_door_as(nodes: &str, protocol: Option<u32>) -> (RpcClient, u32) {
        let config = format!(
            r#"{{"nodes": ["{nodes}"], "node_token": "tok",
                "tokens": [{{"token": "acme", "prefixes": ["acme/"]}}]}}"#
        );
        let gw = open_gw(serde_json::from_str(&config).unwrap()).unwrap();
        let door = gw
            .spawn_listener("127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let addr: Addr = format!("tcp://{door}").parse().unwrap();
        let c = leader0_wire::transport::connect(&addr, Duration::from_secs(5))
            .await
            .unwrap();
        let hello = Hello {
            token: "acme".into(),
            node_id: None,
            incarnation: None,
            protocol,
        };
        let hello = Bytes::from(serde_json::to_vec(&hello).unwrap());
        let speaks = c
            .call(Kind::Hello, hello, Duration::from_secs(5))
            .await
            .unwrap();
        (c, peer_protocol(&speaks.body).unwrap())
    }

    /// Why: a tenant's SDK upgrades on its own, after the door or before it. The door answers
    /// each in the acks its hello says it reads, as a node does: one that says no protocol
    /// takes an ack of 10 bytes alone, and sends a batch it is told of otherwise again for good.
    /// One that says a protocol older than the door takes is refused naming both, as a node
    /// refuses it: none of its batches would be taken.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_door_acks_in_the_layout_the_client_s_hello_reads() {
        let dir = tempfile::tempdir().unwrap();
        let (_held, at) = leader0_node::test_util::reserve();
        let mut node = NodeConfig::single(3, "d0", dir.path().into(), "tok".into());
        (node.segment_size, node.listen_tcp) = (1 << 20, Some(at));
        let node = Node::open_as(node).await.unwrap();
        node.spawn_listeners().await.unwrap();
        let t = Duration::from_secs(5);
        let parts = [append(0, 0, false, false), append(2, 0, false, false)];
        for (protocol, len) in [(None, 10), (Some(PEER_PROTOCOL), 12)] {
            let (c, _) = open_door_as(&format!("tcp://{at}"), protocol).await;
            let one = c.call(Kind::Append, parts[0].clone(), t).await.unwrap();
            assert_eq!(one.body.len(), len, "{protocol:?}");
            assert_eq!(Ack::decode(one.body).unwrap().nodes, [3]);
            let many = encode_append_many(&parts);
            let many = c.call(Kind::AppendMany, many, t).await.unwrap();
            let acks = decode_acks(many.body, 2).unwrap();
            assert_eq!(acks[0].nodes, [3], "{protocol:?}");
            assert_eq!(
                (acks[1].status, &acks[1].nodes[..]),
                (AckStatus::Rejected, &[][..])
            );
        }
        let cfg = serde_json::json!({"nodes": [format!("tcp://{at}")], "node_token": "tok",
            "tokens": [{"token": "acme", "prefixes": ["acme/"]}]});
        let gw = open_gw(serde_json::from_value(cfg).unwrap()).unwrap();
        for protocol in 0..leader0_wire::proto::OLDEST_PEER_PROTOCOL {
            let (client, server) = tokio::io::duplex(1 << 16);
            let (sr, sw) = tokio::io::split(server);
            tokio::spawn(gw.clone().serve_conn(Box::new(sr), Box::new(sw)));
            let (mut cr, mut cw) = tokio::io::split(client);
            let hello = Hello {
                token: "acme".into(),
                node_id: None,
                incarnation: None,
                protocol: Some(protocol),
            };
            let mut out = BytesMut::new();
            let hello = serde_json::to_vec(&hello).unwrap();
            Frame::new(Kind::Hello, 1, hello.into()).encode_into(&mut out);
            tokio::io::AsyncWriteExt::write_all(&mut cw, &out)
                .await
                .unwrap();
            let mut buf = BytesMut::new();
            let f = leader0_wire::rpc::read_frame(&mut cr, &mut buf).await;
            let f = f.unwrap().expect("an answer");
            let said = String::from_utf8_lossy(&f.body).to_string();
            assert_eq!(f.kind, Kind::Error, "{protocol}: {said}");
            assert!(
                said.contains(&format!("peer protocol {protocol}: ")),
                "{said}"
            );
            let next = leader0_wire::rpc::read_frame(&mut cr, &mut buf).await;
            assert!(matches!(next, Ok(None) | Err(_)), "{protocol}: still open");
        }
    }

    /// What the door answers a tenant who asks where `acme/0` is.
    async fn nodes_said(c: &RpcClient) -> ControlResp {
        let q = Control::Nodes {
            stream: "acme/0".into(),
        };
        let body = Bytes::from(serde_json::to_vec(&q).unwrap());
        let f = c
            .call(Kind::Control, body, Duration::from_secs(5))
            .await
            .unwrap();
        serde_json::from_slice(&f.body).unwrap()
    }

    /// Why: a tenant's SDK consumer keeps the ids it delivered for its nodes' dedup
    /// window, which it learns from where its stream is; to a tenant every stream is "here",
    /// so the door says its nodes' window. One its node does not say (a node of a version
    /// before it, or an answer that is not where the stream is) it says none of.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_door_says_its_nodes_dedup_window_where_a_stream_is() {
        let dir = tempfile::tempdir().unwrap();
        let (_held, at) = leader0_node::test_util::reserve();
        let mut node = NodeConfig::single(0, "d0", dir.path().into(), "tok".into());
        (node.segment_size, node.listen_tcp) = (1 << 20, Some(at));
        (node.dedup_window_ms, node.dedup_max_entries) = (Some(60_000), 7);
        let node = Node::open_as(node).await.unwrap();
        node.spawn_listeners().await.unwrap();
        let (c, _) = open_door(&format!("tcp://{at}")).await;
        let ControlResp::Nodes { nodes, dedup, .. } = nodes_said(&c).await else {
            panic!("not where the stream is");
        };
        assert_eq!((nodes.len(), dedup), (1, Some((60_000, 7))));
        // a node that answers otherwise
        let other = |id| {
            let no = serde_json::to_vec(&ControlResp::Scope { scope: None }).unwrap();
            Frame::new(Kind::ControlResp, id, Bytes::from(no))
        };
        let (addr, _) = props::fake_node(other).await;
        // and one that does not answer at all
        for nodes in [addr.to_string(), "tcp://127.0.0.1:1".into()] {
            let (c, _) = open_door(&nodes).await;
            let ControlResp::Nodes { nodes, dedup, .. } = nodes_said(&c).await else {
                panic!("not where the stream is");
            };
            assert_eq!((nodes.len(), dedup), (1, None));
        }
    }

    /// Why: a node speaks only for its own copy of an event, and a tenant asks one node, the
    /// door: it gets the event if any node holds it, whichever the door asks first, else the
    /// answer that says most (a refusal, that it is gone, that a node lacks it).
    #[tokio::test]
    async fn a_door_answers_an_event_from_any_node_that_holds_it() {
        fn event(id: u64, gone: bool) -> Frame {
            let said = serde_json::to_vec(&ControlResp::Event { gone }).unwrap();
            Frame::new(Kind::ControlResp, id, said.into())
        }
        let (lacks, gone) = (|id| event(id, false), |id| event(id, true));
        let refuses = |id| Frame::new(Kind::Error, id, "damaged".into());
        let holds = |id| Frame::new(Kind::Batches, id, "the event".into());
        // (by how much they say)
        let nodes: [fn(u64) -> Frame; 4] = [lacks, gone, refuses, holds];
        let log = LogId {
            stream: "acme/s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let ask = Bytes::from(serde_json::to_vec(&Control::ReadEvent { log, seq: 0 }).unwrap());
        for (a, b) in (0..4).flat_map(|a| (0..4).map(move |b| (a, b))) {
            let ((x, _), (y, _)) = (
                props::fake_node(nodes[a]).await,
                props::fake_node(nodes[b]).await,
            );
            let (c, _) = open_door(&format!("{x}\", \"{y}")).await;
            let t = Duration::from_secs(10);
            let got = c.raw(Kind::Control, ask.clone(), t).await.unwrap();
            let want = nodes[a.max(b)](0);
            assert_eq!((got.kind, &got.body), (want.kind, &want.body), "{a}, {b}");
        }
    }

    /// Why: a large event takes a node a while to give. The door, whose tenant waits 1.5 s, waits
    /// two thirds of that for it past another node's "gone".
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_door_waits_for_a_node_that_takes_a_while_to_give_an_event() {
        let (gone, _) = props::fake_node(|id| {
            let said = serde_json::to_vec(&ControlResp::Event { gone: true }).unwrap();
            Frame::new(Kind::ControlResp, id, said.into())
        })
        .await;
        let (holds, _) = props::fake_node(|id| {
            tokio::task::block_in_place(|| std::thread::sleep(Duration::from_millis(600)));
            Frame::new(Kind::Batches, id, "the event".into())
        })
        .await;
        let log = LogId {
            stream: "acme/s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let ask = serde_json::to_vec(&Control::ReadEvent { log, seq: 0 }).unwrap();
        let (c, _) = open_door(&format!("{gone}\", \"{holds}")).await;
        let t = Duration::from_secs(10);
        let got = c.raw(Kind::Control, ask.into(), t).await.unwrap();
        assert_eq!(got.kind, Kind::Batches, "{:?}", got.body);
    }

    /// Why: a tenant's SDK waits for the door as long as the door waited for a node
    /// (`rpc_timeout`, 1.5 s for both), and gives up on it before the door reached a second one:
    /// with the node the door asks first frozen (it takes a dial and answers nothing), no append
    /// or read of the streams it is first for was ever answered, for as long as it stayed
    /// frozen, though the other nodes serve them. Each is answered within the SDK's timeout, the
    /// first one too, and so are a delete (sent to no node but the one that took the dial) and
    /// the opening of a feed.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_tenant_is_answered_within_its_timeout_while_the_node_asked_first_is_frozen() {
        let dir = tempfile::tempdir().unwrap();
        let (_held, at) = leader0_node::test_util::reserve();
        let mut node = NodeConfig::single(0, "d0", dir.path().into(), "tok".into());
        (node.segment_size, node.listen_tcp) = (1 << 20, Some(at));
        let node = Node::open_as(node).await.unwrap();
        node.spawn_listeners().await.unwrap();
        // (never accepted: the backlog completes the handshakes, as a frozen node's kernel does)
        let frozen = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let nodes = format!("tcp://{}\", \"tcp://{at}", frozen.local_addr().unwrap());
        let t = Duration::from_millis(1500); // (the SDK's own)
        for ask in ["append", "read", "commit", "delete", "feed", "feeds"] {
            // (a door that has not met the frozen node)
            let (c, _) = open_door(&nodes).await;
            let mut streams = (0..).map(|i| format!("acme/{ask}-{i}"));
            let stream = streams.find(|s| preferred(s, 2) == 0).unwrap();
            let log = LogId {
                stream: stream.clone(),
                writer: "w".into(),
                epoch: 1,
            };
            let batch = Batch::encode(&log, 0, &[(0, &b"x"[..])]).unwrap();
            if ask != "append" {
                let held = node.clone().append(1, batch.clone()).await;
                assert!(held.is_success(), "{held:?}");
            }
            match ask {
                "append" => {
                    let a = c.call(Kind::Append, encode_append(1, &batch), t).await;
                    let a = Ack::decode(a.expect("the append").body).unwrap();
                    assert!(a.is_success(), "{a:?}");
                }
                "feed" | "feeds" => {
                    let (kind, sub) = match ask {
                        "feed" => {
                            let cursor = vec![];
                            let sub = serde_json::to_vec(&Subscribe { stream, cursor });
                            (Kind::Subscribe, sub)
                        }
                        _ => {
                            let (add, remove) = (vec![stream], vec![]);
                            let sub = serde_json::to_vec(&SubscribeMany { add, remove });
                            (Kind::SubscribeMany, sub)
                        }
                    };
                    let mut rx = c.subscribe(kind, sub.unwrap().into(), 4).await.unwrap();
                    let said = tokio::time::timeout(t, rx.recv()).await.expect(ask);
                    assert!(
                        said.as_ref().is_some_and(|f| f.kind != Kind::Error),
                        "{said:?}"
                    );
                }
                _ => {
                    let q = match ask {
                        "delete" => Control::Delete { stream },
                        "read" => Control::CursorAt {
                            stream,
                            time_ms: u64::MAX,
                            settled: false,
                        },
                        _ => Control::Commit {
                            group: "g".into(),
                            stream,
                            cursor: vec![("w".into(), 1, 1)],
                            generation: 0,
                            missed: vec![],
                        },
                    };
                    let q = Bytes::from(serde_json::to_vec(&q).unwrap());
                    let r = c.call(Kind::Control, q, t).await.expect(ask);
                    assert_eq!(r.kind, Kind::ControlResp);
                }
            }
        }
    }

    /// Why: a tenant's client goes by the door's ack: refused, its batch is stored nowhere and it
    /// may give it up; unknown, it sends the same batch again. A node's refusal is passed on as
    /// it is, but after a node that took the batch and never answered (it may store it yet) the
    /// outcome is unknown, and so it is with no node up. A read is answered by the next node
    /// meanwhile; a commit is at no other node until the first one's time is over, and a delete
    /// that node took is sent to no other at all.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_append_the_nodes_refuse_or_do_not_answer_is_said_so() {
        let dir = tempfile::tempdir().unwrap();
        let (_held, at) = leader0_node::test_util::reserve();
        let mut node = NodeConfig::single(0, "d0", dir.path().into(), "tok".into());
        (node.segment_size, node.listen_tcp) = (1 << 20, Some(at));
        let node = Node::open_as(node).await.unwrap();
        node.spawn_listeners().await.unwrap();
        // (a node that says hello and then nothing: a request to it is taken)
        let silent = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let silent_at = silent.local_addr().unwrap();
        tokio::spawn(async move {
            use tokio::io::AsyncWriteExt;
            let mut held = vec![];
            while let Ok((mut c, _)) = silent.accept().await {
                let mut buf = bytes::BytesMut::new();
                if let Ok(Some(f)) = leader0_wire::rpc::read_frame(&mut c, &mut buf).await {
                    let v = leader0_wire::proto::PEER_PROTOCOL.to_le_bytes().to_vec();
                    let mut out = bytes::BytesMut::new();
                    Frame::new(Kind::Hello, f.req_id, v.into()).encode_into(&mut out);
                    c.write_all(&out).await.unwrap();
                }
                held.push(c);
            }
        });
        let (_free, none) = leader0_node::test_util::reserve();
        let stream = (0..).map(|i| format!("acme/{i}"));
        let stream = stream.into_iter().find(|s| preferred(s, 2) == 0).unwrap();
        let log = LogId {
            stream,
            writer: "w".into(),
            epoch: 1,
        };
        let batch = |payload| Batch::encode(&log, 0, &[(0, payload)]).unwrap();
        let held = node.clone().append(1, batch(&b"held"[..])).await;
        assert!(held.is_success(), "{held:?}");
        for (nodes, want) in [
            (format!("tcp://{at}"), AckStatus::Conflict),
            (
                format!("tcp://{silent_at}\", \"tcp://{at}"),
                AckStatus::Unknown,
            ),
            (format!("tcp://{none}"), AckStatus::Unknown),
        ] {
            let (c, _) = open_door(&nodes).await;
            let body = encode_append(1, &batch(&b"other"[..]));
            let a = c.call(Kind::Append, body, Duration::from_secs(10)).await;
            let a = Ack::decode(a.unwrap().body).unwrap();
            assert_eq!(a.status, want, "{nodes}: {a:?}");
        }
        let nodes = format!("tcp://{silent_at}\", \"tcp://{at}");
        let read = || Control::CursorAt {
            stream: log.stream.clone(),
            time_ms: u64::MAX,
            settled: false,
        };
        let commit = Control::Commit {
            group: "g".into(),
            stream: log.stream.clone(),
            cursor: vec![("w".into(), 1, 1)],
            generation: 0,
            missed: vec![],
        };
        let delete = Control::Delete {
            stream: log.stream.clone(),
        };
        let t = Duration::from_millis(1500); // (the door's for a node)
        for (q, waits, want) in [
            (read(), false, Kind::ControlResp),
            (commit, true, Kind::ControlResp),
            (delete, true, Kind::Error),
        ] {
            let (c, _) = open_door(&nodes).await;
            let body = Bytes::from(serde_json::to_vec(&q).unwrap());
            let from = crate::clock::now();
            let r = c.raw(Kind::Control, body, Duration::from_secs(10)).await;
            let (r, took) = (r.unwrap(), crate::clock::now() - from);
            assert_eq!((r.kind, took >= t), (want, waits), "{q:?} took {took:?}");
        }
        let (c, _) = open_door(&format!("tcp://{at}")).await;
        let body = Bytes::from(serde_json::to_vec(&read()).unwrap());
        let end = c.call(Kind::Control, body, t).await.unwrap();
        let end = ControlResp::decode(&end.body).unwrap().cursor();
        assert_eq!(end, Some(vec![("w".into(), 1, 1)]), "the delete went on");
    }

    /// Why: `Control::ScopeOf` says what any tenant's key opens, from a digest: the nodes
    /// answer it to the cluster's token alone, and the gateway asks it under that token. A
    /// tenant's connection to the door that sends it is refused, and nothing is asked of a
    /// node for it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_tenant_s_scope_of_is_refused_at_the_door() {
        let dir = tempfile::tempdir().unwrap();
        let (_node, c, _) = door(dir.path()).await;
        let q = Control::ScopeOf {
            tenant: "acme".into(),
            key: "k1".into(),
            digest: [1; 32],
        };
        let body = Bytes::from(serde_json::to_vec(&q).unwrap());
        let said = c.call(Kind::Control, body, Duration::from_secs(5)).await;
        let said = said.map(|f| (f.kind, String::from_utf8_lossy(&f.body).to_string()));
        let refused = match &said {
            Err(e) => e.to_string().contains("forbidden"),
            Ok((kind, body)) => *kind == Kind::Error && body.contains("forbidden"),
        };
        assert!(refused, "{said:?}");
    }

    /// An append's body: `0`, `1` the tenant's streams, `2` another tenant's; `other`: other
    /// bytes under the same identity; `junk`: no batch at all.
    fn append(stream: u8, seq: u8, other: bool, junk: bool) -> Bytes {
        if junk {
            return Bytes::from_static(&[1]);
        }
        let log = LogId {
            stream: ["acme/0", "acme/1", "bolt/0"][stream as usize].into(),
            writer: "w".into(),
            epoch: 1,
        };
        let payload: &[u8] = if other { b"y" } else { b"x" };
        encode_append(
            1,
            &Batch::encode(&log, seq as u64, &[(0, payload)]).unwrap(),
        )
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(8))]

        /// Why: a tenant's SDK sends the door every append waiting in one frame, and the door
        /// must hold each to the tenant's checks (its prefixes, its quota and rate) as it holds
        /// an `Append`: a frame let past a check one of its appends would not pass alone writes
        /// where the tenant may not. The door's hello says the protocol; each ack of a frame is
        /// the status the reference door gives the same append alone, in its place; a frame that
        /// does not parse is refused whole; and the node holds what the reference's holds.
        #[test]
        fn each_append_of_a_tenant_s_frame_meets_the_checks_of_an_append(
            frames in prop::collection::vec(
                prop::collection::vec(
                    (0u8..3, 0u8..3, prop::bool::weighted(0.15), prop::bool::weighted(0.1)),
                    1..6,
                ),
                1..4,
            ),
        ) {
            let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
            rt.block_on(async {
                let (d, e) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
                let ((many, mc, protocol), (one, oc, _)) = (door(d.path()).await, door(e.path()).await);
                prop_assert_eq!(protocol, PEER_PROTOCOL);
                let t = Duration::from_secs(10);
                for f in &frames {
                    // (one batch of a stream in a frame, maybe twice: two of one writer's, side by
                    // side, reach its node in either order, as two appends from two connections
                    // do, and the one ahead of its turn waits for a retry)
                    let first = |s: u8| f.iter().find(|x| x.0 == s).unwrap();
                    let parts: Vec<Bytes> = (f.iter())
                        .map(|&(s, _, _, j)| append(s, first(s).1, first(s).2, j))
                        .collect();
                    let body = encode_append_many(&parts);
                    let cut = mc.raw(Kind::AppendMany, body.slice(..body.len() - 1), t).await.unwrap();
                    prop_assert_eq!(cut.kind, Kind::Error);
                    let answer = mc.call(Kind::AppendMany, body, t).await.unwrap();
                    let acks = decode_acks(answer.body, parts.len()).unwrap();
                    for (p, a) in parts.iter().zip(&acks) {
                        let alone = Ack::decode(oc.call(Kind::Append, p.clone(), t).await.unwrap().body).unwrap();
                        // (`Ok` or `Duplicate` as the copies of an append in a frame reach the
                        // node: the door sends them on side by side)
                        let status = |a: &Ack| if a.is_success() { AckStatus::Ok } else { a.status };
                        prop_assert_eq!(status(a), status(&alone), "{:?}", p);
                    }
                }
                for s in ["acme/0", "acme/1", "bolt/0"] {
                    let held = |n: &Node| n.store.read_cursor(s, &Default::default(), 1 << 20).unwrap().0;
                    prop_assert_eq!(held(&many), held(&one), "{}", s);
                }
                Ok(())
            })?;
        }
    }
}

/// What the frames door asks of its tenancy (`admit::Admit`), on a node alone over loopback.
#[cfg(test)]
mod model_admit {
    use super::*;
    use crate::admit::testing::{Counted, Room};
    use leader0_node::node::NodeConfig;
    use leader0_node_agents::Node;
    use leader0_wire::client::Fed;
    use leader0_wire::transport::Addr;

    fn batch(stream: &str, payload: &[u8]) -> Bytes {
        let log = LogId {
            stream: stream.into(),
            writer: "w".into(),
            epoch: 1,
        };
        Batch::encode(&log, 0, &[(0, payload)]).unwrap()
    }

    /// A door over one node, its tenancy one that counts: `acme` a token for `acme/`. The
    /// directory and the port are the node's, held as long as the door is used.
    async fn door() -> (Arc<Gateway>, Arc<Counted>, Addr, impl Sized) {
        door_by(async |node| vec![node]).await
    }

    /// `door`, its nodes the ways to that one node that `ways` gives.
    async fn door_by(
        ways: impl AsyncFnOnce(SocketAddr) -> Vec<SocketAddr>,
    ) -> (Arc<Gateway>, Arc<Counted>, Addr, impl Sized) {
        let dir = tempfile::tempdir().unwrap();
        let (held, node_at) = leader0_node::test_util::reserve();
        let mut node = NodeConfig::single(0, "d0", dir.path().into(), "tok".into());
        (node.segment_size, node.listen_tcp) = (1 << 20, Some(node_at));
        let node = Node::open_as(node).await.unwrap();
        node.spawn_listeners().await.unwrap();
        let ways = ways(node_at).await;
        let nodes: Vec<_> = ways.iter().map(|at| format!("tcp://{at}")).collect();
        let cfg: Config = serde_json::from_value(serde_json::json!({
            "nodes": nodes, "node_token": "tok",
            "tokens": [{"token": "acme", "prefixes": ["acme/"]}],
        }))
        .unwrap();
        let counted = Counted::new();
        let admit = counted.clone();
        let shared = Shared::open(&cfg, move |_| admit as Arc<dyn Admit>).unwrap();
        let gw = Gateway::open_with(cfg, shared);
        let at = gw.spawn_listener("127.0.0.1:0".parse().unwrap()).await;
        let addr: Addr = format!("tcp://{}", at.unwrap()).parse().unwrap();
        (gw, counted, addr, (dir, held, node))
    }

    /// Why: a client whose ack was lost or late sends its batch again, and the node, which
    /// holds it, stores nothing: the tenant is charged for the batch once, however often it is
    /// sent, alone or in a frame of several, and for each request.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_batch_sent_again_is_metered_once() {
        let (_gw, counted, addr, _node) = door().await;
        let acme = MeshClient::new(vec![addr], "acme".into()).unwrap();
        let used = |u| counted.used("acme/", u);
        let (one, two) = (batch("acme/s", b"hello"), batch("acme/t", b"hi"));
        let stored = (2, 7, (one.len() + two.len()) as u64);
        let first = acme.append(0, &one, 1).await.unwrap();
        assert_eq!(first.ack.status, AckStatus::Ok);
        let again = acme.append(0, &one, 1).await.unwrap();
        assert_eq!(again.ack.status, AckStatus::Duplicate);
        // (a frame of both: one is stored already, the other is not)
        for _ in 0..2 {
            let parts = [encode_append(1, &one), encode_append(1, &two)];
            let body = encode_append_many(&parts);
            let got = acme.call(0, Kind::AppendMany, body).await.unwrap();
            let acks = decode_acks(got.body, 2).unwrap();
            assert!(acks.iter().all(|a| a.is_success()));
        }
        let got = (
            used(Use::AppendedEvents),
            used(Use::AppendedBytes),
            used(Use::AppendedWireBytes),
        );
        assert_eq!(got, stored);
        assert_eq!(used(Use::Requests), 6, "each time it is sent is a request");
    }

    /// Why: what a tenant is told is stored is in what it used by then: a gateway that stops
    /// once it answered lost no count, and a tenant that reads its usage finds its append there.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_append_is_metered_before_it_is_answered() {
        let (_gw, counted, addr, _node) = door().await;
        let acme = MeshClient::new(vec![addr], "acme".into()).unwrap();
        counted.slow();
        let b = batch("acme/s", b"hello");
        let ack = acme.append(0, &b, 1).await.unwrap().ack;
        assert_eq!(ack.status, AckStatus::Ok);
        // (the last of what an append counts)
        assert_eq!(
            counted.used("acme/", Use::AppendedWireBytes),
            b.len() as u64
        );
    }

    /// A way to `node` whose every answer comes `late`.
    async fn slowly(node: SocketAddr, late: Duration) -> SocketAddr {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let at = l.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((c, _)) = l.accept().await {
                let n = tokio::net::TcpStream::connect(node).await.unwrap();
                let ((mut from, mut to), (mut back, mut on)) = (c.into_split(), n.into_split());
                tokio::spawn(async move { tokio::io::copy(&mut from, &mut on).await });
                tokio::spawn(async move {
                    let mut said = vec![0; 1 << 16];
                    while let Ok(n @ 1..) = back.read(&mut said).await {
                        tokio::time::sleep(late).await;
                        if to.write_all(&said[..n]).await.is_err() {
                            return;
                        }
                    }
                });
            }
        });
        at
    }

    /// Why: an append sent to a second node while the first is slow may be answered
    /// `Duplicate` by the second before the first says `Ok`. The tenant is answered at once, and
    /// the append, which stored the batch, is metered once all the same: when the `Ok` comes.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_append_whose_second_node_answers_duplicate_first_is_metered_once() {
        let late = Duration::from_millis(800);
        let ways = async |node| vec![slowly(node, late).await, node];
        let (_gw, counted, addr, _node) = door_by(ways).await;
        let acme = MeshClient::new(vec![addr], "acme".into()).unwrap();
        // (both asked of the slow way first)
        let mut streams = (0..).map(|i| format!("acme/{i}"));
        let mut slow_first = || streams.find(|s| preferred(s, 2) == 0).unwrap();
        // the door's connection to the slow way opens, and its answers are in
        let warm = batch(&slow_first(), b"warm");
        assert!(acme.append(0, &warm, 1).await.unwrap().ack.is_success());
        tokio::time::sleep(3 * late).await;
        let events = || counted.used("acme/", Use::AppendedEvents);
        assert_eq!(events(), 1);
        let b = batch(&slow_first(), b"hello");
        let ack = acme.append(0, &b, 1).await.unwrap().ack;
        assert_eq!((ack.status, events()), (AckStatus::Duplicate, 1));
        tokio::time::sleep(2 * late).await;
        assert_eq!(events(), 2);
        // sent again, it is held at both: metered no more
        acme.append(0, &b, 1).await.unwrap();
        tokio::time::sleep(2 * late).await;
        assert_eq!(events(), 2);
    }

    /// Why: a tenant through the frames door is admitted and metered by its tenancy whatever
    /// it asks: an append's events, a read's and a feed's events as the reader rebuilds them,
    /// and a feed as a request. A key's tenant is whoever the tenancy says (`Admit::key`): it
    /// writes under its own prefix and is held to its quota (refused, and counted refused).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn each_request_through_the_door_is_admitted_and_metered_by_its_tenancy() {
        let (gw, counted, addr, node) = door().await;
        counted.grant("pk_kilo_k1_s3cret", "kilo/", Room::None);
        counted.grant("pk_lima_k1_s3cret", "lima/", Room::Full);
        let through = |token: &str| MeshClient::new(vec![addr.clone()], token.into()).unwrap();
        let (acme, used) = (through("acme"), |p: &str, u| counted.used(p, u));
        // an append, metered as its events
        acme.append(0, &batch("acme/s", b"hello"), 1).await.unwrap();
        assert_eq!(used("acme/", Use::AppendedEvents), 1);
        assert_eq!(used("acme/", Use::AppendedBytes), 5);
        // a read: its events as the reader gets them
        let read = Control::ReadCursor {
            stream: "acme/s".into(),
            cursor: vec![],
            max_bytes: 1 << 20,
            times: false,
        };
        let body = Bytes::from(serde_json::to_vec(&read).unwrap());
        let got = acme.call(0, Kind::Control, body).await.unwrap();
        assert_eq!(got.kind, Kind::Batches);
        assert_eq!(used("acme/", Use::ReadBytes), 5);
        // (and one that asks for its batches' node times: the same events, metered the same)
        let timed = Control::ReadCursor {
            stream: "acme/s".into(),
            cursor: vec![],
            max_bytes: 1 << 20,
            times: true,
        };
        let body = Bytes::from(serde_json::to_vec(&timed).unwrap());
        let got = acme.call(0, Kind::Control, body).await.unwrap();
        assert_eq!(got.kind, Kind::TimedBatches);
        assert_eq!(used("acme/", Use::ReadBytes), 10);
        // a feed of one stream and of several: each a request, its events read
        let requests = used("acme/", Use::Requests);
        let mut tail = acme.tail(0, "acme/s", vec![]).await.unwrap();
        let mut many = acme.subscribe_many(0, &["acme/s".into()]).await.unwrap();
        // (each from now, once it has joined: the append after them is what they read)
        let joined = tokio::time::timeout(Duration::from_secs(10), many.next()).await;
        assert!(matches!(joined.unwrap(), Some(Ok(Fed::Changed(_)))));
        let mut log = LogId {
            stream: "acme/s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        log.epoch = 2;
        let next = Batch::encode(&log, 0, &[(0, &b"again"[..])]).unwrap();
        acme.append(0, &next, 1).await.unwrap();
        let wait = Duration::from_secs(10);
        let bytes = |b: &Batch| b.events().map(|e| e.payload.len()).sum::<usize>() as u64;
        let again = |b: &Batch| b.events().any(|e| &e.payload[..] == b"again");
        let mut sent = 0;
        // (each feed sends from where it stands, up to the append)
        let tailed = async {
            loop {
                let b = tail.next().await.unwrap().unwrap();
                sent += bytes(&b);
                if again(&b) {
                    return;
                }
            }
        };
        tokio::time::timeout(wait, tailed).await.unwrap();
        let fed = async {
            loop {
                if let Some(Ok(Fed::Batch(b))) = many.next().await {
                    sent += bytes(&b);
                    if again(&b) {
                        return;
                    }
                }
            }
        };
        tokio::time::timeout(wait, fed).await.unwrap();
        assert_eq!(
            used("acme/", Use::Requests) - requests,
            3,
            "two feeds, an append"
        );
        assert_eq!(used("acme/", Use::ReadBytes), 10 + sent);
        // a key's tenant: its own prefix, its quota
        let kilo = through("pk_kilo_k1_s3cret");
        kilo.append(0, &batch("kilo/s", b"k"), 1).await.unwrap();
        assert!(kilo.append(0, &batch("acme/k", b"k"), 1).await.is_err());
        assert_eq!(used("kilo/", Use::AppendedEvents), 1);
        let lima = through("pk_lima_k1_s3cret");
        assert!(lima.append(0, &batch("lima/s", b"l"), 1).await.is_err());
        let refused = gw.counts("lima/").unwrap().refused.load(Ordering::Relaxed);
        // a tenancy that counts no bytes (a Community gateway's): its requests are served, and
        // what they carry is not worked out for it
        counted.grant("pk_mike_k1_s3cret", "mike/", Room::None);
        counted.unmetered("mike/");
        let mike = through("pk_mike_k1_s3cret");
        mike.append(0, &batch("mike/s", b"mute"), 1).await.unwrap();
        let read = Control::ReadCursor {
            stream: "mike/s".into(),
            cursor: vec![],
            max_bytes: 1 << 20,
            times: false,
        };
        let body = Bytes::from(serde_json::to_vec(&read).unwrap());
        let got = mike.call(0, Kind::Control, body).await.unwrap();
        assert_eq!(got.kind, Kind::Batches);
        for u in [
            Use::AppendedEvents,
            Use::AppendedBytes,
            Use::AppendedWireBytes,
            Use::ReadBytes,
        ] {
            assert_eq!(used("mike/", u), 0, "{u:?}");
        }
        assert_eq!(refused, 1);
        // a commit is a record on every node of the stream: admitted as an append is (as the
        // HTTP door admits it), so a tenant at its quota commits nothing
        let commit = |stream: &str| Control::Commit {
            group: "g".into(),
            stream: stream.into(),
            cursor: vec![],
            generation: 0,
            missed: vec![],
        };
        let body = |c: &Control| Bytes::from(serde_json::to_vec(c).unwrap());
        counted.grant("pk_kilo_k2_s3cret", "kilo/", Room::Full);
        let committed = kilo.call(0, Kind::Control, body(&commit("kilo/s"))).await;
        assert_eq!(committed.unwrap().kind, Kind::ControlResp);
        let full = through("pk_kilo_k2_s3cret");
        let at_quota = full.call(0, Kind::Control, body(&commit("kilo/s"))).await;
        let e = format!("{:#}", at_quota.unwrap_err());
        assert!(e.contains("quota"), "{e}");
        drop(node);
    }

    /// Why: a commit is a record on every node of the stream: through the frames door, as
    /// through HTTP, a tenant's commits count against its rate, and past the longest wait one
    /// is refused, saying so, before it reaches a node.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_tenant_s_commits_through_the_door_count_against_its_rate() {
        let dir = tempfile::tempdir().unwrap();
        let (_held, node_at) = leader0_node::test_util::reserve();
        let mut node = NodeConfig::single(0, "d0", dir.path().into(), "tok".into());
        (node.segment_size, node.listen_tcp) = (1 << 20, Some(node_at));
        let node = Node::open_as(node).await.unwrap();
        node.spawn_listeners().await.unwrap();
        let rate = crate::http::CLAIM_BYTES;
        let config = format!(
            r#"{{"nodes": ["tcp://{node_at}"], "node_token": "tok",
                "tokens": [{{"token": "slow", "prefixes": ["slow/"], "append_bytes_per_s": {rate}}}]}}"#
        );
        let cfg: Config = serde_json::from_str(&config).unwrap();
        let shared = Shared::open(&cfg, |_| Counted::new() as Arc<dyn Admit>).unwrap();
        let gw = Gateway::open_with(cfg, shared);
        let at = gw.spawn_listener("127.0.0.1:0".parse().unwrap()).await;
        let addr: Addr = format!("tcp://{}", at.unwrap()).parse().unwrap();
        let slow = MeshClient::new(vec![addr], "slow".into()).unwrap();
        slow.append(0, &batch("slow/s", b"x"), 1).await.unwrap();
        let mut said = vec![];
        for i in 0..8 {
            let commit = Control::Commit {
                group: format!("g{i}"),
                stream: "slow/s".into(),
                cursor: vec![],
                generation: 0,
                missed: vec![],
            };
            let body = Bytes::from(serde_json::to_vec(&commit).unwrap());
            let got = slow.call(0, Kind::Control, body).await;
            said.push(got.map(|f| f.kind).map_err(|e| format!("{e:#}")));
        }
        assert_eq!(said[0], Ok(Kind::ControlResp), "{said:?}");
        let refused = |r: &Result<Kind, String>| r.as_ref().is_err_and(|e| e.contains("rate"));
        assert!(said.iter().any(refused), "{said:?}");
        drop(node);
    }

    /// Why: the frames door this crate opens is the Community gateway's (`admit::Operator`):
    /// its operator's tokens open it, and a token's rate refuses it, naming a gateway
    /// with its own admission.
    #[test]
    fn the_frames_door_this_crate_opens_serves_the_operator_s_tokens_alone() {
        let cfg = |rate: Option<u64>| {
            serde_json::from_value(serde_json::json!({
                "nodes": ["tcp://127.0.0.1:1"], "node_token": "tok",
                "tokens": [{"token": "acme", "prefixes": ["acme/"], "append_bytes_per_s": rate}],
            }))
            .unwrap()
        };
        assert!(Gateway::open(cfg(None)).is_ok());
        let e = Gateway::open(cfg(Some(1000))).map(|_| ()).unwrap_err();
        assert!(format!("{e:#}").contains("own admission"), "{e:#}");
    }
}
