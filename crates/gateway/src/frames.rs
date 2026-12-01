//! The gateway: the one door a tenant reaches (docs/SERVICE-PLAN.md, D2; stage 4).
//!
//! It speaks the nodes' own frames (`rpc`, `proto`), which `results/protocol.md` measured as
//! the fastest of eight candidates, so the SDK (`precog-client`) works through it unchanged. It
//! holds no stream and no state a restart loses: a tenant's request is checked against the
//! tenant's token, then sent as it is to a node under the gateway's own token, and the node's
//! answer goes back as it came. What it adds is the checking:
//!
//! - **Who.** A connection's hello names a tenant by its token (`Config::tokens`), or
//!   by a key the control plane issued (`control`, `Keys`): the gateway asks a node what the
//!   key opens, goes by the answer for `KEY_TTL`, and asks again at the next request after
//!   that, so a key revoked while its connection is open stops here too. The nodes' token is
//!   not a tenant's, and a tenant's token is no node's.
//! - **What.** One rule, the node's (`node::need`, `TokenConfig::allows`): a request about a
//!   stream under one of the tenant's prefixes, to read or write as the token may. A request
//!   that is not about one stream (status, repair, placement, a feed of every stream) and a
//!   replicate are refused: no tenant's token has them. So is an owner's (`Promise`, `Own`):
//!   it counts a majority of the stream's nodes, and this door is one to them all.
//! - **How much.** A tenant's `append_bytes_per_s` is one rate for the cluster, counted by one
//!   node however many gateways it comes through (`Keys::admit`, `Node::admit_rate`); the
//!   requests in flight are held to `inflight_bytes`, a connection's answers to
//!   `CONN_OUT_BYTES` and its feeds to `MAX_FEEDS_PER_CONN`, as on a node; the gateway's
//!   connections to `max_conns` and a tenant's feeds over all of its to `tenant_feeds`. Room for an
//!   answer is taken from the connection before a node is asked for it (`answer_bound`), so
//!   a tenant that does not read its socket has no answer fetched that it has no room for.
//!   A feed is not held that way: each holds the frames its own connection to its node has
//!   read ahead (`MeshClient::feed`: four, and the one waiting for room), outside the
//!   connection's meter (`ponytail:` at `feed`).
//!
//! An append keeps its bytes, so its identity and the nodes' rule for retries hold through
//! the gateway: an append the gateway could not get acknowledged is answered `Unknown`, the
//! SDK sends the same bytes again, here or through another gateway, and the nodes store them
//! once.
use crate::Config;
use anyhow::{Context, Result, bail};
use bytes::{Bytes, BytesMut};
use precog_node::client::MeshClient;
use precog_node::keys::parse_key;
use precog_node::node::{
    CONN_OUT_BYTES, Limiter, MAX_FEEDS_PER_CONN, MAX_HELLO_BYTES, Need, TokenConfig, answer_bound,
    constant_time_eq, names_its_writers, need,
};
use precog_node::proto::*;
use precog_node::rpc::{
    BoxRead, BoxWrite, Meter, Out, RpcClient, read_frame_admitted, read_frame_max,
    write_loop_metered,
};
use precog_node::transport::Addr;
use precog_wire::control::Scope;
use std::collections::{BTreeSet, HashMap};
use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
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

/// What a tenant used through the gateway's doors since its ledger's last record (the
/// gateway's `usage::Counts`, docs/ARCHITECTURE.md, "Usage"): the HTTP door and this one add
/// to the one of the tenant's first prefix, once per request whichever door it came by.
#[derive(Default)]
pub struct Metered {
    pub requests: AtomicU64,
    /// Events acknowledged as stored, and their bytes as a reader gets them back
    /// (`logical_bytes`).
    pub appended_events: AtomicU64,
    pub appended_bytes: AtomicU64,
    /// What the appends carried: an HTTP request's body, a frame's batch.
    pub appended_wire_bytes: AtomicU64,
    /// The logical bytes of the events sent to readers and feeds.
    pub read_bytes: AtomicU64,
}

/// The tenants' ledgers, by a tenant's first prefix (the gateway's HTTP door keeps them and
/// writes their records): this door meters to them too (`Gateway::open_with`).
pub trait Ledgers: Send + Sync {
    fn metered(&self, prefix: &str) -> Arc<Metered>;
}

/// An event's logical bytes, as a reader gets it back: one of the codec's (a chunk tag, whole
/// or first, then what `precog_node::extents::check` takes at its sequence) is its rebuilt length,
/// as the HTTP door counts an encoded event; any other is its payload. (A rebuilt event holds
/// what readers see of the bytes a log adds: a literal no event copies is in none.)
pub fn logical_bytes(e: &Event) -> u64 {
    let tagged = e
        .payload
        .split_first()
        .filter(|(tag, _)| **tag <= precog_node::chunks::FIRST);
    let rebuilt = tagged.and_then(|(_, rest)| precog_node::extents::check(rest, e.seq).ok());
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
    limit: Option<Arc<Rated>>,
    counts: Arc<Counts>,
    /// Its ledger's (`Ledgers`), if the gateway meters.
    metered: Option<Arc<Metered>>,
    /// What it may store (a key's class says; a config's token has none).
    quota: Quota,
    /// `Config::tenant_feeds`: a token's own, or the one of a key's tenant.
    feeds: Arc<Semaphore>,
}

impl Tenant {
    /// Adds `n` to the counter `of` picks of the tenant's ledger, if it has one.
    fn meter(&self, of: impl Fn(&Metered) -> &AtomicU64, n: u64) {
        if let Some(m) = &self.metered {
            of(m).fetch_add(n, Ordering::Relaxed);
        }
    }
}

/// How long a gateway goes by what a node said of a key before it asks again. A revoked key
/// therefore stops at a gateway within the nodes' lease (`control::LEASE_MS`, after which no
/// node says it is good) plus this.
pub const KEY_TTL: Duration = Duration::from_secs(1);
/// The keys a gateway remembers an answer for.
const KEYS_HELD: usize = 10_000;
/// The questions about keys that a gateway has with the nodes at once.
const ASKS: usize = 256;

/// What was said of the keys presented lately, each under a digest of its token (the token
/// is a secret, and is not kept), with when it was asked.
struct Cache<A> {
    most: usize,
    held: HashMap<[u8; 32], (u64, A)>,
}

impl<A: Clone> Cache<A> {
    fn new(most: usize) -> Cache<A> {
        let held = HashMap::new();
        Cache { most, held }
    }

    /// The answer for `key`, if one was asked for less than `ttl` before `now_ns`.
    fn get(&self, key: &[u8; 32], now_ns: u64, ttl: Duration) -> Option<A> {
        let fresh = |(asked, _): &&(u64, A)| now_ns < asked + ttl.as_nanos() as u64;
        self.held.get(key).filter(fresh).map(|(_, a)| a.clone())
    }

    /// The answer held for `key`, however old, and whether the caller is to ask again: no
    /// answer is held, or the one held is `ttl` old. The answer held then counts as asked for
    /// now, so that of the requests that find it old one asks and the rest go by it meanwhile.
    fn claim(&mut self, key: &[u8; 32], now_ns: u64, ttl: Duration) -> (Option<A>, bool) {
        match self.held.get_mut(key) {
            Some((asked, a)) if now_ns < *asked + ttl.as_nanos() as u64 => (Some(a.clone()), false),
            Some((asked, a)) => {
                *asked = now_ns;
                (Some(a.clone()), true)
            }
            None => (None, true),
        }
    }

    /// Keeps the answer to a question asked at `asked_ns`, unless a later question's answer
    /// is held. Past `most` keys, the one asked about longest ago goes.
    /// ponytail: looks at every key then; an order by time if gateways see more than `most`
    /// keys a second.
    fn put(&mut self, key: [u8; 32], asked_ns: u64, answer: A) {
        if self.held.get(&key).is_some_and(|(at, _)| *at > asked_ns) {
            return;
        }
        if self.held.len() >= self.most && !self.held.contains_key(&key) {
            let oldest = self
                .held
                .iter()
                .min_by_key(|(_, (at, _))| *at)
                .map(|(k, _)| *k);
            oldest.map(|k| self.held.remove(&k));
        }
        self.held.insert(key, (asked_ns, answer));
    }
}

/// What was said of the keys, and the gates their questions are asked through.
struct Asked<A> {
    cache: parking_lot::Mutex<Cache<A>>,
    /// A question is asked holding the gate its key's digest picks: one question is in
    /// flight for a key, and `ASKS` over all keys.
    gates: [tokio::sync::Mutex<()>; ASKS],
}

impl<A: Clone> Asked<A> {
    fn new(most: usize) -> Asked<A> {
        let held = HashMap::new();
        Asked {
            cache: parking_lot::Mutex::new(Cache { most, held }),
            gates: std::array::from_fn(|_| Default::default()),
        }
    }

    /// The answer held for `key` at `now()`, or else `ask`'s, which is then held from the
    /// time `ask` gives with it (when the question it answers was put). A question waits
    /// for the one before it at its gate, and is not asked if that one was about its key:
    /// requests that come with one key together ask once, and requests with many keys
    /// `ASKS` questions at a time.
    /// ponytail: keys that share a gate wait for each other's questions, each as long as
    /// the nodes take (a node that does not answer: its timeout). A gate per key in flight,
    /// under one count of them all, when a gateway sees more live keys than gates.
    async fn get<F: Future<Output = (u64, A)>>(
        &self,
        key: [u8; 32],
        now: impl Fn() -> u64,
        ask: impl FnOnce() -> F,
    ) -> A {
        let held = self.cache.lock().get(&key, now(), KEY_TTL);
        if let Some(answer) = held {
            return answer;
        }
        let _one = self.gates[key[1] as usize].lock().await;
        let held = self.cache.lock().get(&key, now(), KEY_TTL);
        if let Some(answer) = held {
            return answer;
        }
        let (at, answer) = ask().await;
        self.cache.lock().put(key, at, answer.clone());
        answer
    }
}

/// What the nodes said of a key: what it opens (None: no node takes it), or that no node
/// could say.
type Said = Result<Option<Scope>, String>;

/// The control plane's keys at a gateway: what each opens, asked of the nodes and remembered
/// for `KEY_TTL`, and a rate per tenant. Both doors share one (`Shared`).
pub struct Keys {
    mc: Arc<MeshClient>,
    started: Instant,
    asked: Asked<Said>,
    /// A tenant's append rate at this gateway, by its prefix: the class's, and its limiter.
    rates: parking_lot::Mutex<HashMap<String, Arc<Rated>>>,
    /// What the nodes said a tenant stores, under a digest of its prefix, and when.
    stored: parking_lot::Mutex<Cache<u64>>,
    /// The streams the nodes listed for a tenant, and those this gateway let it start since.
    listed: parking_lot::Mutex<Cache<Arc<BTreeSet<String>>>>,
    /// How long that is believed: a tenant is over its quota by at most what it appends
    /// in this long.
    pub quota_ttl: Duration,
}

impl Keys {
    /// `mc`: the cluster's nodes, as the gateway's own token (which must be the cluster's:
    /// a node tells no other what a key opens).
    pub fn new(mc: Arc<MeshClient>) -> Keys {
        Keys {
            mc,
            started: crate::clock::now(),
            asked: Asked::new(KEYS_HELD),
            rates: Default::default(),
            stored: parking_lot::Mutex::new(Cache::new(KEYS_HELD)),
            listed: parking_lot::Mutex::new(Cache::new(KEYS_HELD)),
            quota_ttl: Duration::from_secs(10),
        }
    }

    /// The tenant a key names, as a token of its prefix, with its rate's limiter and its
    /// quota (`Class::stored_bytes`). Ok(None):
    /// not a key, or a key no node takes. Err: no node could be asked, and nothing is known.
    pub async fn tenant(&self, token: &str) -> Result<Option<KeyTenant>> {
        if parse_key(token).is_none() {
            return Ok(None);
        }
        let digest = precog_node::keys::digest(token.as_bytes());
        let ask = || self.ask(token, digest[0] as usize);
        let said = self.asked.get(digest, || self.now(), ask).await;
        let scope = said.map_err(anyhow::Error::msg)?;
        Ok(scope.map(|s| self.as_token(s)))
    }

    /// The clock the gateway's limiters go by (`Limiter::admit`).
    pub fn now(&self) -> u64 {
        crate::clock::elapsed(self.started).as_nanos() as u64
    }

    /// Asks the nodes in turn, from node `first`. A node that takes the key is believed at
    /// once (it answers only on a copy confirmed within the lease), and so is one that says
    /// there is no such key (it says so only from a copy confirmed after it was asked). A
    /// node that does not answer is passed over, and so is one that
    /// answers that it cannot say (its copy is not confirmed within the lease, or would say
    /// no and cannot be confirmed now: KeyLease.tla, CheckNo). With the answer, the time it
    /// holds from: a yes from when the node that gave it was asked
    /// (KeyLease.tla, GwAsk: not from when the first node was, which may have taken its
    /// whole timeout not to answer), anything else from now (it opens nothing).
    async fn ask(&self, token: &str, first: usize) -> (u64, Said) {
        let (n, token) = (self.mc.node_count(), token.to_string());
        let q = Control::Scope { token };
        for node in turns(first, n) {
            let asked = self.now();
            match self.mc.control(node, &q).await {
                Ok(ControlResp::Scope { scope: Some(s) }) => return (asked, Ok(Some(s))),
                // (a no is said only from a copy confirmed after the question came: no other
                // node can say otherwise. KeyLease.tla, CheckNo)
                Ok(ControlResp::Scope { scope: None }) => return (self.now(), Ok(None)),
                _ => {}
            }
        }
        let none = "no node could say whether the key is good";
        (self.now(), Err(none.into()))
    }

    fn as_token(&self, s: Scope) -> KeyTenant {
        // (a class may say 0, which a config may not: nothing is appended at that rate)
        let rate = s.class.append_bytes_per_s.map(|r| r.max(1));
        let mut rates = self.rates.lock();
        let limit = rate.map(|r| {
            let new = || Rated::new(format!("tenant/{}", s.prefix), r);
            let held = rates.entry(s.prefix.clone()).or_insert_with(new);
            // (a rate changed is counted on: rate.rs, keep_on_rate)
            held.rate.store(r, Ordering::Relaxed);
            held.clone()
        });
        let token = TokenConfig {
            token: String::new(),
            prefixes: vec![s.prefix],
            read: s.read,
            write: s.write,
            append_bytes_per_s: rate,
        };
        let quota = Quota {
            bytes: s.class.stored_bytes,
            streams: s.class.streams,
        };
        (token, limit, quota)
    }

    /// What the tenant of `prefix` stores, if that is its `quota` or more: the sum of what
    /// each node says its streams hold (every copy counts), asked every `quota_ttl` by one
    /// request (the others go by the last sum meanwhile). Nodes that do not answer count
    /// nothing: a quota bounds disks, and is not worth refusing a tenant for on no evidence.
    /// If none answers, the last sum stands, and is asked for again a `quota_ttl` later.
    pub async fn over(&self, prefix: &str, quota: u64) -> Option<u64> {
        let now = self.now();
        let key = precog_node::keys::digest(prefix.as_bytes());
        let (held, ask) = self.stored.lock().claim(&key, now, self.quota_ttl);
        let said = match ask {
            true => self.mc.stored(prefix).await,
            false => vec![],
        };
        let bytes = match summed(&said) {
            Some(bytes) => {
                self.stored.lock().put(key, now, bytes);
                bytes
            }
            None => held.unwrap_or(0),
        };
        (bytes >= quota).then_some(bytes)
    }

    /// How many streams the tenant of `prefix` holds, if an append to `stream` would start
    /// one past its `quota`. The nodes list its streams (`MeshClient::streams`) every
    /// `quota_ttl`, asked by one request; a stream this gateway lets start counts from then.
    /// A tenant passes its quota by at most the streams it starts through other gateways in
    /// that long. If no node lists them the last list stands, and with none nothing is
    /// refused, as for `over`.
    pub async fn streams_over(&self, prefix: &str, quota: u64, stream: &str) -> Option<u64> {
        let now = self.now();
        let key = precog_node::keys::digest(prefix.as_bytes());
        let (_, ask) = self.listed.lock().claim(&key, now, self.quota_ttl);
        let listed = match ask {
            true => self.mc.streams(prefix, key[0] as usize).await.ok(),
            false => None,
        };
        let mut cache = self.listed.lock();
        if let Some(names) = listed {
            cache.put(key, now, Arc::new(names.into_iter().collect()));
        }
        let names = cache.held.get_mut(&key).map(|(_, n)| n);
        let held = names.as_ref().map_or(0, |n| n.len() as u64);
        if names.as_ref().is_some_and(|n| n.contains(stream)) {
            return None;
        }
        if held >= quota {
            return Some(held);
        }
        if let Some(n) = names {
            Arc::make_mut(n).insert(stream.into());
        }
        None
    }
}

impl Keys {
    /// Admits `bytes` of `r`'s rate, counted for the cluster (crates/models/src/rate.rs): by
    /// the node the nodes pick (`Node::admit_rate`), asked of each in turn from the one the
    /// key picks. If none answers (none is up, or none knows `Control::Admit` yet: upgrade
    /// the nodes first), this gateway counts alone, as it did before. How long the append
    /// waits; None: longer than it may.
    pub async fn admit(&self, r: &Rated, bytes: u64) -> Option<u64> {
        let rate = r.rate.load(Ordering::Relaxed);
        let q = Control::Admit {
            key: r.key.clone(),
            rate,
            bytes,
            local: false,
        };
        let first = precog_node::keys::digest(r.key.as_bytes())[0] as usize;
        for node in turns(first, self.mc.node_count()) {
            if let Ok(ControlResp::Admit { wait_ns }) = self.mc.control(node, &q).await {
                return wait_ns;
            }
        }
        r.here.admit_at(bytes, self.now(), rate)
    }
}

/// A tenant's rate at a gateway: counted for the cluster under `key` (`Keys::admit`), and by
/// `here` while no node answers.
pub struct Rated {
    pub key: String,
    pub rate: AtomicU64,
    here: Limiter,
}

impl Rated {
    pub fn new(key: String, rate: u64) -> Arc<Rated> {
        Arc::new(Rated {
            key,
            rate: AtomicU64::new(rate),
            here: Limiter::new(rate),
        })
    }
}

/// What the nodes that answered say a tenant stores (streams, bytes each); None: none did.
fn summed(said: &[Option<(u64, u64)>]) -> Option<u64> {
    (said.iter().any(Option::is_some)).then(|| said.iter().flatten().map(|s| s.1).sum())
}

/// A key's tenant: its token, its rate, and its quotas.
pub type KeyTenant = (TokenConfig, Option<Arc<Rated>>, Quota);

/// What a tenant may hold (`Class::stored_bytes`, `Class::streams`): a config's token, no
/// bound.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Quota {
    pub bytes: Option<u64>,
    pub streams: Option<u64>,
}

/// What the two doors of one gateway hold together (`precog_gateway::open`): the nodes'
/// client, the keys and the config's tokens' limiters (in `Config::tokens`' order). A
/// tenant through both doors has one rate, and a key is asked about once. Each door holds
/// its own bytes of requests: the HTTP door holds a body's room up to its body timeout, and
/// this door's frames, which wait for room with no time limit, must not wait behind it.
#[derive(Clone)]
pub struct Shared {
    pub mc: Arc<MeshClient>,
    pub keys: Arc<Keys>,
    pub limits: Vec<Option<Arc<Rated>>>,
}

impl Shared {
    pub fn new(mc: Arc<MeshClient>, tokens: &[TokenConfig]) -> Shared {
        let limit = |t: &TokenConfig| {
            (t.append_bytes_per_s).map(|r| Rated::new(precog_node::node::rate_key(&t.token), r))
        };
        Shared {
            keys: Arc::new(Keys::new(mc.clone())),
            limits: tokens.iter().map(limit).collect(),
            mc,
        }
    }
}

/// Every one of `n` nodes once, from node `first % n` on: the order a key's question goes
/// round in, so that the keys' questions are spread over the nodes.
fn turns(first: usize, n: usize) -> impl Iterator<Item = usize> {
    (0..n).map(move |i| (first + i) % n)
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
    ledgers: Option<Arc<dyn Ledgers>>,
    keys: Arc<Keys>,
    /// The counts of the tenants that came with a key, by prefix, and each one's feeds.
    key_counts: parking_lot::Mutex<HashMap<String, KeyHeld>>,
    mc: Arc<MeshClient>,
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

/// The next connection: a failed accept (out of descriptors, a connection reset before it
/// was taken) is tried again, after a pause (`retried`).
pub async fn accepted(l: &tokio::net::TcpListener) -> tokio::net::TcpStream {
    retried(|| l.accept()).await.0
}

#[cfg(test)]
use precog_node::node::ACCEPT_PAUSE;
use precog_node::node::retried;

/// The stream a control request is about, if it is about one.
fn stream_of(c: &Control) -> Option<&str> {
    match need(c) {
        Need::Read(s) | Need::Write(s) | Need::Reach(s) => Some(s),
        Need::All => None,
    }
}

impl Gateway {
    /// A gateway for `cfg`. A config that would not confine a tenant is refused, as a node
    /// refuses one: an empty token or prefix, a token given twice, a tenant's token that is
    /// the nodes'.
    pub fn open(cfg: Config) -> Result<Arc<Gateway>> {
        let addrs: Vec<Addr> = (cfg.nodes.iter())
            .map(|a| a.parse())
            .collect::<Result<_>>()
            .context("nodes")?;
        let mut mc = MeshClient::new(addrs, cfg.node_token.clone())?;
        let m = Arc::get_mut(&mut mc).expect("just made");
        m.rpc_timeout = Duration::from_millis(cfg.rpc_timeout_ms);
        let shared = Shared::new(mc, &cfg.tokens);
        Gateway::open_with(cfg, None, shared)
    }

    /// `open`, its tenants metered to `ledgers` (the HTTP door's: one ledger a tenant), and
    /// held with the HTTP door to what they `share`.
    pub fn open_with(
        cfg: Config,
        ledgers: Option<Arc<dyn Ledgers>>,
        share: Shared,
    ) -> Result<Arc<Gateway>> {
        anyhow::ensure!(!cfg.node_token.is_empty(), "the nodes' token is empty");
        for (i, t) in cfg.tokens.iter().enumerate() {
            anyhow::ensure!(!t.token.is_empty(), "a tenant's token is empty");
            anyhow::ensure!(
                t.token != cfg.node_token,
                "a tenant's token is the nodes' token"
            );
            anyhow::ensure!(
                cfg.tokens[..i].iter().all(|o| o.token != t.token),
                "a tenant's token is given twice"
            );
            anyhow::ensure!(
                !t.prefixes.is_empty() && t.prefixes.iter().all(|p| !p.is_empty()),
                "a tenant's token needs prefixes, none of them empty"
            );
            anyhow::ensure!(
                !t.prefixes
                    .iter()
                    .any(|p| precog_node::keys::reaches_ledger(p)),
                "a tenant's prefix reaches the usage ledgers ({})",
                precog_node::keys::LEDGER
            );
            anyhow::ensure!(
                t.append_bytes_per_s != Some(0),
                "a tenant's rate is 0: leave it out for no limit"
            );
        }
        anyhow::ensure!(
            share.limits.len() == cfg.tokens.len(),
            "the shared limiters are {}, the tokens {}",
            share.limits.len(),
            cfg.tokens.len()
        );
        let tenant = |(t, limit): (&TokenConfig, &Option<Arc<Rated>>)| Tenant {
            cfg: t.clone(),
            limit: limit.clone(),
            counts: Arc::default(),
            metered: (ledgers.as_ref()).map(|l| l.metered(&t.prefixes[0])),
            quota: Quota::default(),
            feeds: Arc::new(Semaphore::new(cfg.tenant_feeds.max(1))),
        };
        let tenants = (cfg.tokens.iter().zip(&share.limits))
            .map(tenant)
            .map(Arc::new)
            .collect();
        Ok(Arc::new(Gateway {
            admitted: Meter::new(cfg.inflight_bytes),
            conns: Arc::new(Semaphore::new(cfg.max_conns.max(1))),
            tenants,
            ledgers,
            keys: share.keys,
            key_counts: Default::default(),
            mc: share.mc,
            cfg,
        }))
    }

    /// A tenant's counts, by its prefixes (the token is a secret).
    pub fn counts(&self, prefix: &str) -> Option<Arc<Counts>> {
        let t = (self.tenants.iter()).find(|t| t.cfg.prefixes.iter().any(|p| p == prefix));
        let of_key = || Some(self.key_counts.lock().get(prefix)?.0.clone());
        t.map(|t| t.counts.clone()).or_else(of_key)
    }

    /// Listens for tenants at `at`, and returns where (`at` may ask for port 0).
    pub async fn spawn_listener(self: &Arc<Self>, at: SocketAddr) -> Result<SocketAddr> {
        let l = (tokio::net::TcpListener::bind(at).await).with_context(|| format!("bind {at}"))?;
        let at = l.local_addr()?;
        let tls = match &self.cfg.tls {
            Some(t) => Some(precog_node::transport::acceptor(&t.cert, &t.key)?),
            None => None,
        };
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
        Ok(at)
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
        let Some((cfg, limit, quota)) = self.keys.tenant(token).await? else {
            return Ok(None);
        };
        let new = || {
            let feeds = Semaphore::new(self.cfg.tenant_feeds.max(1));
            (Arc::default(), Arc::new(feeds))
        };
        let mut held = self.key_counts.lock();
        let held = held.entry(cfg.prefixes[0].clone()).or_insert_with(new);
        let (counts, feeds) = held.clone();
        let metered = (self.ledgers.as_ref()).map(|l| l.metered(&cfg.prefixes[0]));
        Ok(Some(Arc::new(Tenant {
            cfg,
            limit,
            counts,
            metered,
            feeds,
            quota,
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
        let (tx, rx) = mpsc::channel::<Frame>(4096);
        let meter = Meter::new(CONN_OUT_BYTES);
        let tx = Out::metered(tx, meter.clone());
        tokio::spawn(async move {
            let _ = write_loop_metered(w, rx, Some(meter)).await;
        });
        // a key no node takes is a bad token; one that no node could be asked about is told
        // so, and may come again
        let first = match self.tenant(&who).await {
            // (the protocol the door speaks to a tenant's SDK: it takes `AppendMany`)
            Ok(Some(_)) => Frame::new(
                Kind::Ack,
                hello.req_id,
                PEER_PROTOCOL.to_le_bytes().to_vec().into(),
            ),
            Ok(None) => return,
            Err(e) => Frame::new(Kind::Error, hello.req_id, Bytes::from(format!("{e:#}"))),
        };
        let greeted = first.kind == Kind::Ack;
        let _ = tx.send(first, &mut None).await;
        if !greeted {
            return;
        }
        let per_conn = Arc::new(Semaphore::new(4096));
        let feeds = Arc::new(Semaphore::new(MAX_FEEDS_PER_CONN));
        // a feed ends with its connection: its task is stopped when this returns, and the
        // feed's own connection to its node closes with it
        let mut feeding = tokio::task::JoinSet::new();
        // the open feeds of several streams, by req_id: a frame on one is a change of it
        let mut many: HashMap<u64, mpsc::Sender<Frame>> = HashMap::new();
        loop {
            // (room for a frame's bytes before they are read: its sender waits for it, and the
            // next frame is not read until then)
            let (f, room) = match read_frame_admitted(&mut r, &mut buf, &self.admitted).await {
                Ok(Some(f)) => f,
                _ => break,
            };
            // (a feed's request is parsed and let go: its room with it)
            let room = room.filter(|_| !matches!(f.kind, Kind::Subscribe | Kind::SubscribeMany));
            if f.kind == Kind::SubscribeMany
                && let Some(c) = many.get(&f.req_id).filter(|c| !c.is_closed())
            {
                // (its reader waits for room: the next frame is not read until then)
                let _ = c.send(f).await;
                continue;
            }
            if matches!(f.kind, Kind::Subscribe | Kind::SubscribeMany) {
                let (gw, tx, id, who) = (self.clone(), tx.clone(), f.req_id, who.clone());
                match feeds.clone().try_acquire_owned() {
                    Ok(permit) => {
                        many.retain(|_, c| !c.is_closed());
                        let (to, changes) = mpsc::channel(4);
                        if f.kind == Kind::SubscribeMany {
                            many.insert(id, to);
                        }
                        while feeding.try_join_next().is_some() {}
                        feeding.spawn(async move {
                            let fed = match f.kind {
                                Kind::Subscribe => gw.feed(f, &who, &tx).await,
                                _ => gw.feed_many(f, &who, &tx, changes).await,
                            };
                            if let Err(e) = fed {
                                let e = Frame::new(Kind::Error, id, Bytes::from(e.to_string()));
                                let _ = tx.send(e, &mut None).await;
                            }
                            drop(permit);
                        });
                    }
                    Err(_) => {
                        let e =
                            format!("more than {MAX_FEEDS_PER_CONN} live feeds on a connection");
                        let e = Frame::new(Kind::Error, id, Bytes::from(e));
                        let _ = tx.send(e, &mut None).await;
                    }
                }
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
                let _ = tx.send(resp, &mut out).await;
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
        // (crates/models/src/append_many.rs). ponytail: each goes on to a node alone; a frame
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
                t.meter(|m| &m.requests, 1);
                self.allow(&t, need(&c))?;
                // what only a node asks a node
                if matches!(
                    c,
                    Control::Streams { local: true, .. } | Control::Stored { .. }
                ) {
                    t.counts.refused.fetch_add(1, Ordering::Relaxed);
                    bail!("forbidden: a node's own answer");
                }
                // an owner counts a majority of the stream's nodes (crates/models/src/owned.rs,
                // `majority_tail`), and this door is one to them all: it would count one node's
                // promise as a majority's
                if matches!(c, Control::Promise { .. } | Control::Own { .. }) {
                    t.counts.refused.fetch_add(1, Ordering::Relaxed);
                    bail!("forbidden: an owned stream, through the gateway");
                }
                // the tenant's SDK asks where a stream is so as to send to its nodes itself:
                // to a tenant every stream is here (an empty address: the one it asked)
                if matches!(c, Control::Nodes { .. }) {
                    let here = Member {
                        id: 0,
                        domain: String::new(),
                        addr: String::new(),
                    };
                    let nodes = ControlResp::Nodes { nodes: vec![here] };
                    let body = Bytes::from(serde_json::to_vec(&nodes)?);
                    return Ok((Frame::new(Kind::ControlResp, id, body), None));
                }
                // (a request a tenant may send is about a stream, or a prefix of streams)
                let about = stream_of(&c).context("forbidden: not about a stream")?;
                let first = preferred(about, self.mc.node_count());
                // a tenant's position names only writer logs its stream has, as a node holds a
                // scoped token's to: sent under the nodes' token, a node would take any
                // (precog#206)
                if let Control::Commit { stream, cursor, .. } = &c {
                    let end = Control::CursorAt {
                        stream: stream.clone(),
                        time_ms: u64::MAX,
                    };
                    let body = Bytes::from(serde_json::to_vec(&end)?);
                    let f = self.forward(first, Kind::Control, body, id).await?;
                    let f = RpcClient::answer(f)?;
                    let end: ControlResp = serde_json::from_slice(&f.body)?;
                    let has = (end.cursor().unwrap_or_default().into_iter())
                        .map(|(w, e, _)| (w, e))
                        .collect();
                    if let Err(e) = names_its_writers(stream, cursor, &has) {
                        t.counts.refused.fetch_add(1, Ordering::Relaxed);
                        return Err(e);
                    }
                }
                let room = tx.room(answer_bound(&c)).await;
                let answer = match c {
                    // applied again, a delete forgets a writer that started in between: sent
                    // to one node at most (precog#206)
                    Control::Delete { .. } => {
                        let (_, mut a) = self.mc.once(first, Kind::Control, f.body).await?;
                        a.req_id = id;
                        a
                    }
                    _ => self.forward(first, Kind::Control, f.body, id).await?,
                };
                // what a reader got: the events of the batches, as it rebuilds them (an event
                // it asks for whole, `ReadEvent`, it read in a batch already)
                // (a refusal's body is no batch, and counts nothing)
                let read = match &c {
                    Control::ReadCursor { .. }
                    | Control::Fetch { .. }
                    | Control::FetchLog { .. } => logical_of_batches(&answer.body),
                    Control::Read { .. } => logical_of_read(&answer.body),
                    _ => 0,
                };
                t.meter(|m| &m.read_bytes, read);
                Ok((answer, room))
            }
            // a hello again, a replicate, anything a node says to a node
            k => {
                t.counts.refused.fetch_add(1, Ordering::Relaxed);
                bail!("forbidden: {k:?}")
            }
        }
    }

    /// Sends a request to node `first`, then to each other node in turn until one answers,
    /// and gives its answer the tenant's request id. A node's refusal is an answer; a node
    /// that cannot be reached is not. (A request that reached a node and whose answer was
    /// lost is sent again: the requests a tenant may send are safe to repeat, but for a
    /// delete, which goes through `MeshClient::once`.)
    async fn forward(&self, first: usize, kind: Kind, body: Bytes, id: u64) -> Result<Frame> {
        let n = self.mc.node_count();
        let mut last = None;
        for i in 0..n {
            match self.mc.raw((first + i) % n, kind, body.clone()).await {
                Ok(mut f) => {
                    f.req_id = id;
                    return Ok(f);
                }
                Err(e) => last = Some(e),
            }
        }
        Err(last.expect("at least one node").context("no node answered"))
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
                nodes: 0,
                crc,
            }
            .encode()
        };
        let batch = decode_append(body.clone()).ok().map(|(_, batch)| batch);
        let crc = batch.as_ref().map_or(0, batch_crc);
        let t = match self.tenant(who).await {
            Ok(Some(t)) => t,
            Ok(None) => return ack(AckStatus::Rejected, crc),
            Err(_) => return ack(AckStatus::Unknown, crc),
        };
        t.meter(|m| &m.requests, 1);
        let Some(batch) = batch else {
            t.counts.refused.fetch_add(1, Ordering::Relaxed);
            return ack(AckStatus::Rejected, 0);
        };
        let stream = Batch::stream_of(&batch).and_then(|s| std::str::from_utf8(s).ok());
        let Some(stream) = stream.filter(|s| self.allow(&t, Need::Write(s)).is_ok()) else {
            return ack(AckStatus::Rejected, crc);
        };
        // a tenant at its quota stores no more and starts no stream (and reads and deletes
        // as before)
        let prefix = &t.cfg.prefixes[0];
        let over = match t.quota {
            Quota { bytes: Some(q), .. } if self.keys.over(prefix, q).await.is_some() => true,
            Quota {
                streams: Some(q), ..
            } => self.keys.streams_over(prefix, q, stream).await.is_some(),
            _ => false,
        };
        if over {
            t.counts.refused.fetch_add(1, Ordering::Relaxed);
            return ack(AckStatus::Rejected, crc);
        }
        if let Some(l) = &t.limit {
            let Some(wait) = self.keys.admit(l, batch.len() as u64).await else {
                t.counts.over_rate.fetch_add(1, Ordering::Relaxed);
                return ack(AckStatus::Unknown, crc);
            };
            tokio::time::sleep(Duration::from_nanos(wait)).await;
        }
        // the node's ack as it is: it names the copies and the nodes that hold them. A node
        // that cannot say the batch is stored (`Unknown`), or cannot be reached: the next.
        let n = self.mc.node_count();
        let first = preferred(stream, n);
        let mut last = ack(AckStatus::Unknown, crc);
        for i in 0..n {
            let f = self.mc.raw((first + i) % n, Kind::Append, body.clone());
            let Ok(a) = f.await.and_then(|f| precog_node::node::parse_frame_ack(&f)) else {
                continue;
            };
            last = a.encode();
            if a.status != AckStatus::Unknown {
                if a.is_success() {
                    t.counts.appends.fetch_add(1, Ordering::Relaxed);
                    (t.counts.append_bytes).fetch_add(batch.len() as u64, Ordering::Relaxed);
                    let (events, bytes) = logical(batch.clone());
                    t.meter(|m| &m.appended_events, events);
                    t.meter(|m| &m.appended_bytes, bytes);
                    t.meter(|m| &m.appended_wire_bytes, batch.len() as u64);
                }
                break;
            }
        }
        last
    }

    /// A live feed of one of the tenant's streams: the feed of a node, frame for frame, over
    /// a connection of its own, which ends the node's feed when the tenant's ends (a feed
    /// ends with its connection). ponytail: a connection to a node per feed; a frame that
    /// ends one feed, and feeds sharing a connection, when tenants park many tails.
    /// ponytail: a feed whose tenant does not read holds up to five of its node's frames
    /// (the four its connection read ahead and the one waiting for the meter), which the
    /// connection's `CONN_OUT_BYTES` does not count. Room cannot be taken before the frame
    /// is awaited: an idle feed would hold it, and seven idle feeds would starve a
    /// connection's eighth. A feed that pulls from its node only when it holds room (a
    /// credit frame, or a socket it waits on to be readable) when parked tails of large
    /// batches show in a gateway's memory.
    async fn feed(&self, f: Frame, who: &Who, tx: &Out) -> Result<()> {
        let sub: Subscribe = serde_json::from_slice(&f.body)?;
        let need = sub.stream.as_deref().map_or(Need::All, Need::Read);
        let t = self.taken(who).await?;
        self.allow(&t, need)?;
        t.meter(|m| &m.requests, 1);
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
        let stream = sub
            .stream
            .as_deref()
            .expect("a tenant's feed names a stream");
        let n = self.mc.node_count();
        let first = preferred(stream, n);
        let mut last = anyhow::anyhow!("no nodes");
        for i in 0..n {
            let opened = self.mc.feed((first + i) % n, f.body.clone()).await;
            let (_conn, mut rx) = match opened {
                Ok(x) => x,
                Err(e) => {
                    last = e;
                    continue;
                }
            };
            loop {
                tokio::select! {
                    got = rx.recv() => {
                        // (the node ended it: the tenant is told, and opens it again)
                        let Some(mut push) = got else { bail!("the feed's node ended it") };
                        push.req_id = f.req_id;
                        t.meter(|m| &m.read_bytes, logical(push.body.clone()).1);
                        anyhow::ensure!(tx.send(push, &mut None).await, "the tenant went");
                    }
                    () = tx.closed() => return Ok(()),
                    _ = again.tick() => drop(self.taken(who).await?),
                }
            }
        }
        Err(last.context("no node took the feed"))
    }
}

impl Gateway {
    /// A tenant's feed of several streams (#273): one of its places among its feeds, opened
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
        t.meter(|m| &m.requests, 1);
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
        let mut last = anyhow::anyhow!("no nodes");
        for i in 0..n {
            let opened = self.mc.subscribe_many_raw((at + i) % n, &c).await;
            let (conn, id, mut rx) = match opened {
                Ok(x) => x,
                Err(e) => {
                    last = e;
                    continue;
                }
            };
            loop {
                tokio::select! {
                    got = rx.recv() => {
                        // (the node ended it: the tenant is told, and opens it again)
                        let Some(mut f) = got else { bail!("the feed's node ended it") };
                        f.req_id = first.req_id;
                        if f.kind == Kind::Push {
                            t.meter(|m| &m.read_bytes, logical(f.body.clone()).1);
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
        Err(last.context("no node took the feed"))
    }
}

#[cfg(test)]
mod props {
    use super::*;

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
            let mut enc = precog_node::extents::Encoder::new(Default::default());
            let (mut coded, mut raw) = (vec![], vec![]);
            for (seq, ev) in events.iter().enumerate() {
                let recipe = enc.encode(seq as u64, ev).unwrap();
                coded.push([&[precog_node::chunks::WHOLE][..], &recipe].concat());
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

    /// Why: a key's question starts at a node its digest picks, so that the keys' questions
    /// are spread, and must still reach every node (the one picked may be down or cut off).
    #[test]
    fn a_question_goes_to_every_node_once_from_the_one_its_key_picks() {
        assert_eq!(turns(0, 3).collect::<Vec<_>>(), [0, 1, 2]);
        assert_eq!(turns(5, 3).collect::<Vec<_>>(), [2, 0, 1]);
        assert_eq!(turns(255, 1).collect::<Vec<_>>(), [0]);
        assert_eq!(turns(7, 0).count(), 0);
    }
    use proptest::prelude::*;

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

    fn hello(token: &str, node_id: Option<u32>) -> Vec<u8> {
        let h = Hello {
            token: token.into(),
            node_id,
        };
        serde_json::to_vec(&h).unwrap()
    }

    /// Why: the door's budget (`inflight_bytes`) bounds what its tenants' requests hold while
    /// a node is asked (precog#206): a request holds its bytes of it until it is answered, so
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
        let gw = Gateway::open(cfg).unwrap();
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

    /// Why: an owner counts a majority of the stream's nodes (crates/models/src/owned.rs,
    /// `majority_tail`), and the gateway is one door to them all: it would count one node's
    /// promise as a majority's, and an owner that took over through it lost the events
    /// acknowledged to the one before when that one node froze. The owner's requests are
    /// refused, before any node is asked (its one node here takes no connection).
    #[tokio::test]
    async fn an_owner_s_requests_are_refused_before_any_node_is_asked() {
        let gw = Gateway::open(config(vec![token("a", &["acme/"])])).unwrap();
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
                stream,
                epoch: 1,
                log: vec![(1, 0)],
                batch: None,
            },
        ];
        let mut out = BytesMut::new();
        Frame::new(Kind::Hello, 1, hello("a", None).into()).encode_into(&mut out);
        for (id, c) in (2..).zip(&asks) {
            let body = serde_json::to_vec(c).unwrap();
            Frame::new(Kind::Control, id, body.into()).encode_into(&mut out);
        }
        let (mut cr, mut cw) = tokio::io::split(client);
        tokio::io::AsyncWriteExt::write_all(&mut cw, &out)
            .await
            .unwrap();
        let mut buf = BytesMut::new();
        let mut ids = vec![];
        for i in 0..=asks.len() {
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
        assert_eq!(ids, [2, 3]);
        let refused = gw.counts("acme/").unwrap().refused.load(Ordering::Relaxed);
        assert_eq!(refused, 2);
    }

    /// Why: the doors' tenants take the shared limiters by position in the config's tokens;
    /// a share made for other tokens would give a tenant another's rate, or none.
    #[test]
    fn a_share_made_for_other_tokens_is_refused_at_the_open() {
        let tokens = vec![token("a", &["acme/"]), token("b", &["bolt/"])];
        let open = |made: &[TokenConfig]| {
            let mc = MeshClient::new(vec!["tcp://127.0.0.1:1".parse().unwrap()], "nodes".into());
            let share = Shared::new(mc.unwrap(), made);
            Gateway::open_with(config(tokens.clone()), None, share).map(|_| ())
        };
        assert!(open(&tokens).is_ok());
        let e = open(&tokens[..1]).unwrap_err().to_string();
        assert!(e.contains("tokens"), "{e}");
    }

    /// Why: a config that does not confine a tenant must not start a gateway: an empty token
    /// is anyone's, an empty prefix is every stream, a token given twice is two tenants in
    /// one, and a tenant holding the nodes' token is a tenant the nodes obey.
    #[test]
    fn a_config_that_would_not_confine_a_tenant_is_refused_at_the_open() {
        let open = |tokens| {
            Gateway::open(config(tokens))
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
            // (the usage ledgers: every tenant's meter, precog#206)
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
        assert!(Gateway::open(c).is_err());
        let mut c = config(vec![]);
        c.nodes = vec!["not an address".into()];
        assert!(Gateway::open(c).is_err());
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
            let gw = Gateway::open(cfg).unwrap();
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
            // and the node the SDK's own producers start at (`precog_client`: a hash of the
            // name), so that a stream written through a gateway and by a node's own client
            // meets one dedup index
            let hashed = xxhash_rust::xxh3::xxh3_64(stream.as_bytes()) % nodes as u64;
            prop_assert_eq!(at as u64, hashed);
        }
    }

    proptest! {
        /// Why: this is what stands between a revoked key and a tenant's streams at a
        /// gateway, and what a stranger can fill with keys that are none. An answer must not
        /// be served a `KEY_TTL` after it was asked for; of two answers about a key the one
        /// asked for later must be the one served, whichever arrived first; and however many
        /// keys are presented, the gateway holds `most`, letting go of the one asked about
        /// longest ago.
        #[test]
        fn a_key_s_answer_is_served_for_its_ttl_and_the_newest_and_the_cache_is_bounded(
            // (times a tenth of a second apart, so that two answers are often asked for at
            // the same instant: the one that arrives last is then the one served)
            puts in prop::collection::vec((0u8..6, (0u64..50).prop_map(|t| t * 100), any::<u8>()), 0..40),
            now in 0u64..7_000,
            most in 1usize..5,
        ) {
            let ms = |t: u64| t * 1_000_000;
            let ttl = KEY_TTL.as_millis() as u64;
            // room for every key: what is served is the answer asked for last, while fresh
            let mut all = Cache { most: 6, held: HashMap::new() };
            let mut small = Cache { most, held: HashMap::new() };
            let mut newest: HashMap<u8, (u64, u8)> = HashMap::new();
            for &(key, asked, answer) in &puts {
                let before: Vec<([u8; 32], u64)> = small.held.iter().map(|(k, v)| (*k, v.0)).collect();
                all.put([key; 32], ms(asked), answer);
                small.put([key; 32], ms(asked), answer);
                if newest.get(&key).is_none_or(|(at, _)| *at <= asked) {
                    newest.insert(key, (asked, answer));
                }
                prop_assert!(small.held.len() <= most);
                // the key that went, if one did, was asked about before every key that stayed
                let gone: Vec<_> = before.iter().filter(|(k, _)| !small.held.contains_key(k)).collect();
                prop_assert!(gone.len() <= 1);
                for (_, at) in gone {
                    prop_assert!(before.iter().all(|(_, other)| at <= other));
                }
            }
            for key in 0u8..6 {
                let want = newest.get(&key).filter(|(asked, _)| now < asked + ttl).map(|(_, a)| *a);
                prop_assert_eq!(all.get(&[key; 32], ms(now), KEY_TTL), want);
                // (the small one may have let the key go, and never serves an answer past its time)
                let served = small.held.get(&[key; 32]).filter(|(at, _)| ms(now) < at + ms(ttl));
                prop_assert_eq!(small.get(&[key; 32], ms(now), KEY_TTL), served.map(|(_, a)| *a));
            }
        }
    }

    proptest! {
        /// Why: a tenant's quota is checked at every append, and the sum behind it is a
        /// request to every node. When the sum held grows old, one request must ask again and
        /// the others go by it meanwhile (or every append in flight asks every node at once);
        /// and nodes that say nothing must not be taken for a tenant that stores nothing (or
        /// a tenant over its quota appends for as long as the nodes are out of reach).
        #[test]
        fn of_the_requests_that_find_a_sum_old_one_asks_and_silence_is_no_sum(
            asked in 0u64..5_000,
            later in 0u64..20_000,
            held in any::<u8>(),
            said in prop::collection::vec(prop::option::of((0u64..9, 0u64..1_000)), 0..4),
        ) {
            let ms = |t: u64| t * 1_000_000;
            let ttl = Duration::from_millis(10_000);
            let mut c = Cache { most: 4, held: HashMap::new() };
            prop_assert_eq!(c.claim(&[1; 32], ms(asked), ttl), (None, true), "nothing held");
            c.put([1; 32], ms(asked), held);
            let now = asked + later;
            let old = later >= 10_000;
            prop_assert_eq!(c.claim(&[1; 32], ms(now), ttl), (Some(held), old));
            // whoever comes next, at once or within the time, goes by the sum held
            prop_assert_eq!(c.claim(&[1; 32], ms(now), ttl), (Some(held), false));
            let stamp = if old { now } else { asked };
            prop_assert_eq!(c.claim(&[1; 32], ms(stamp + 9_999), ttl), (Some(held), false));
            prop_assert_eq!(c.claim(&[1; 32], ms(stamp + 10_000), ttl), (Some(held), true));
            let sum = said.iter().flatten().map(|s| s.1).sum::<u64>();
            prop_assert_eq!(summed(&said), said.iter().any(|s| s.is_some()).then_some(sum));
        }
    }

    /// Why: every request with a key the gateway holds no answer for asks the nodes. With
    /// no bound, a burst of requests with one key (a busy tenant's, every `KEY_TTL`), or
    /// with strings shaped as keys that nobody issued, was as many questions at once to the
    /// control plane's nodes. One question is in flight for a key, its other requests wait
    /// for that answer, and `ASKS` are in flight over all keys.
    #[tokio::test]
    async fn a_key_is_asked_about_once_at_a_time_and_all_keys_a_bounded_number_at_once() {
        use std::cell::Cell;
        let asked = Asked::new(KEYS_HELD);
        let (asks, flying, most) = (Cell::new(0), Cell::new(0), Cell::new(0));
        let ask = |answer: u32, at: u64| {
            let (asks, flying, most) = (&asks, &flying, &most);
            async move {
                asks.set(asks.get() + 1);
                flying.set(flying.get() + 1);
                most.set(most.get().max(flying.get()));
                // (the nodes take a while: every other request comes meanwhile)
                for _ in 0..3 {
                    tokio::task::yield_now().await;
                }
                flying.set(flying.get() - 1);
                (at, answer)
            }
        };
        let one = (0..50).map(|_| asked.get([7; 32], || 0, || ask(1, 0)));
        assert_eq!(futures::future::join_all(one).await, [1; 50]);
        assert_eq!((asks.get(), most.get()), (1, 1), "one key, 50 requests");
        // eight keys at each gate: each is asked about, a gate's one after the other
        let key = |i: u32| {
            let mut key = [0u8; 32];
            (key[0], key[1], key[2]) = ((i / 256) as u8, (i % 256) as u8, 1);
            key
        };
        let many = (0..2048).map(|i| asked.get(key(i), || 0, move || ask(i, 0)));
        let got = futures::future::join_all(many).await;
        assert_eq!(got, (0..2048).collect::<Vec<_>>());
        assert_eq!((asks.get(), most.get()), (1 + 2048, ASKS));
        // an answer is held from the time its question was put, not from when it came: one
        // that took a `KEY_TTL` to come is asked for again
        let ttl = KEY_TTL.as_nanos() as u64;
        assert_eq!(asked.get([9; 32], || ttl, || ask(5, 0)).await, 5);
        assert_eq!(asked.get([9; 32], || ttl, || ask(6, 1)).await, 6);
        assert_eq!(asked.get([9; 32], || ttl, || ask(7, 1)).await, 6);
        assert_eq!(asks.get(), 1 + 2048 + 2);
    }

    /// Why: a tenant's counter must last while it appends: a new one at every request
    /// forgets what the tenant sent, and limits nothing; and one made again when its rate
    /// changes grants a fresh burst at each change (crates/models/src/rate.rs, `keep_on_rate`).
    #[test]
    fn a_tenant_s_counter_is_kept_and_its_rate_follows_the_class() {
        let node = "tcp://127.0.0.1:1".parse().unwrap();
        let keys = Keys::new(MeshClient::new(vec![node], "nodes".into()).unwrap());
        let of = |prefix: &str, append_bytes_per_s| {
            let class = precog_wire::control::Class {
                append_bytes_per_s,
                ..Default::default()
            };
            let scope = Scope {
                prefix: prefix.into(),
                read: true,
                write: true,
                class,
            };
            keys.as_token(scope)
        };
        let admit = |r: &Rated, bytes| r.here.admit_at(bytes, 0, r.rate.load(Ordering::Relaxed));
        // 1000 bytes a second: 500 bytes at once, 500 more that wait half a second, no more
        let (token, limit, _) = of("acme/", Some(1000));
        assert_eq!(token.append_bytes_per_s, Some(1000));
        let limit = limit.unwrap();
        assert_eq!(limit.key, "tenant/acme/");
        assert_eq!(admit(&limit, 500), Some(0));
        let again = of("acme/", Some(1000)).1.unwrap();
        assert!(Arc::ptr_eq(&limit, &again), "the same rate, a new counter");
        assert_eq!(admit(&again, 500), Some(500_000_000));
        assert_eq!(admit(&again, 1), None);
        // another tenant's is its own
        assert_eq!(admit(&of("bolt/", Some(1000)).1.unwrap(), 500), Some(0));
        // the rate raised: the same counter, what it counted owed at the new rate
        let (token, raised, _) = of("acme/", Some(2000));
        assert_eq!(token.append_bytes_per_s, Some(2000));
        let raised = raised.unwrap();
        assert!(Arc::ptr_eq(&limit, &raised));
        // (a second owed at 1000 a second is half a second at 2000; a fresh counter would
        // take it at once)
        assert_eq!(admit(&raised, 1), Some(500_000_000));
        assert!(of("acme/", None).1.is_none());
    }

    /// Why: the nodes of a cluster that has not been upgraded do not know `Control::Admit`, and
    /// a cluster that is all down answers nothing: a gateway that was to wait on them would
    /// admit no append. With no node answering it counts the rate itself, as it did before
    /// the nodes did (and holds the tenant to it: crates/models/src/rate.rs, `partition`).
    #[tokio::test]
    async fn a_gateway_no_node_answers_counts_the_rate_alone() {
        let node = "tcp://127.0.0.1:1".parse().unwrap();
        let keys = Keys::new(MeshClient::new(vec![node], "nodes".into()).unwrap());
        let rated = Rated::new("tenant/acme/".into(), 1000);
        // 500 bytes at once, 500 more that wait half a second, and no more
        assert_eq!(keys.admit(&rated, 500).await, Some(0));
        let wait = keys.admit(&rated, 500).await.unwrap();
        assert!((400_000_000..=500_000_000).contains(&wait), "{wait}");
        assert_eq!(keys.admit(&rated, 500).await, None);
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
        assert!(Gateway::open(c).is_ok());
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
mod model_append_many {
    use super::*;
    use precog_node::node::{LocalNode as Node, NodeConfig};
    use precog_node::rpc::RpcClient;
    use proptest::prelude::*;

    /// A door to a node alone, for tenant `acme` (`acme/`), and a tenant's connection to it,
    /// past its hello, with the protocol the hello's answer said.
    async fn door(dir: &std::path::Path) -> (Arc<Node>, RpcClient, u32) {
        let (_held, at) = precog_node::test_util::reserve();
        let mut node = NodeConfig::single(0, "d0", dir.into(), "tok".into());
        (node.segment_size, node.listen_tcp) = (1 << 20, Some(at));
        let node = Node::open(node).await.unwrap();
        node.spawn_listeners().await.unwrap();
        let config = format!(
            r#"{{"nodes": ["tcp://{at}"], "node_token": "tok",
                "tokens": [{{"token": "acme", "prefixes": ["acme/"]}}]}}"#
        );
        let gw = Gateway::open(serde_json::from_str(&config).unwrap()).unwrap();
        let door = gw
            .spawn_listener("127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let addr: Addr = format!("tcp://{door}").parse().unwrap();
        let c = precog_node::transport::connect(&addr, Duration::from_secs(5))
            .await
            .unwrap();
        let hello = Hello {
            token: "acme".into(),
            node_id: None,
        };
        let hello = Bytes::from(serde_json::to_vec(&hello).unwrap());
        let speaks = c
            .call(Kind::Hello, hello, Duration::from_secs(5))
            .await
            .unwrap();
        (node, c, peer_protocol(&speaks.body).unwrap())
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
