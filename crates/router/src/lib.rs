//! The agent trace router (docs/TRACE-ROUTER.md): each routed tenant's route streams
//! (`_route/<prefix>/<shard>`, which the OTLP door fills: `leader0_otlp::Route`) delivered to
//! its OTLP/HTTP destinations. A gateway's tenancy
//! starts it (`admit::Admit::spawn`), one worker for each tenant, destination and shard.
//!
//! The protocol is `TraceRouter` (crates/models/src/router.rs); each rule it names is
//! kept here, where the comment says:
//! - `own_group`: a destination's position is its own reader group, `route:<destination>`.
//! - `lease`: one worker a destination and shard, by a lease (`Lease`): an owned stream it
//!   holds, `_route/<prefix>/lease/<destination>/<shard>`, renewed by a heartbeat, taken by
//!   another only once no heartbeat came for `Timing::lease_ttl`; the worker asks whether it
//!   still holds it before each send, and stops when it does not.
//! - `commit_after`: the group is committed past a batch only once the destination took it,
//!   or it was dead-lettered.
//! - `hold`: a 429, a 5xx, a timeout or no answer is sent again, with backoff, the position
//!   held, until `retry.max_attempts`; then it is dead-lettered.
//! - `dead_letter_first`: a batch a destination refused (any other 4xx, or past its attempts)
//!   is appended to `_route/<prefix>/dead/<destination>` with the answer, and only then
//!   committed past. So is an event that does not decode, alone: the others of its batch are
//!   sent.
//! - `look_past_delete` and `probe_deleted_only` (`RouterLease`, crates/models/src/
//!   router_lease.rs): a lease whose stream was deleted once is looked at past the delete.
//! - `generation` and `count_expired`: Core's (a commit of an older generation is ignored; a
//!   read from a position retention cut resumes at the stream's start). The router
//!   has no rewind and does not count what expired (docs/TRACE-ROUTER.md).
//!
//! Delivery is at least once: a batch whose answer is lost, or that a worker sends while its
//! lease is taken over, is sent again (`MC_router_at_most_once`). Each send carries
//! `Idempotency-Key`, the same for a batch whoever sends it.
#![forbid(unsafe_code)]

pub mod transform;

use anyhow::{Context, Result, bail, ensure};
use leader0_client::{Client, Refused, Start};
use leader0_client_agents::{ExtentsReader, ExtentsWriter};
use reqwest::header::HeaderValue;
use serde::Deserialize;
use std::collections::BTreeMap;
use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

/// The router's section of the gateway's config (`router`, docs/TRACE-ROUTER.md).
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// The OTLP door's (`leader0_otlp::Route`).
    #[serde(default = "shards")]
    pub shards: u32,
    /// A JSON object of secrets, by `<prefix>/<name>`: what a destination's headers name as
    /// `${secret:<prefix>/<name>}`. Read at each send: a changed file needs no restart.
    #[serde(default)]
    pub secrets_file: Option<PathBuf>,
    /// Destinations on private, loopback or link-local addresses, and over plain HTTP (an
    /// operator's own collector, tests). Off: a tenant names the URL (SSRF).
    #[serde(default)]
    pub allow_private: bool,
    /// Where `/metrics` is served (none: not served).
    #[serde(default)]
    pub listen_metrics: Option<SocketAddr>,
    /// Whose spans are delivered, and where: by a tenant's first prefix less its `/` (`acme`
    /// for `acme/`).
    #[serde(default)]
    pub prefixes: BTreeMap<String, Prefix>,
}

fn shards() -> u32 {
    leader0_otlp::SHARDS
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Prefix {
    #[serde(default)]
    pub destinations: BTreeMap<String, Destination>,
    /// What goes where, redacted how (`transform`); none: every span to every destination
    /// as it was sent.
    #[serde(default)]
    pub routes: Vec<transform::Route>,
}

#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Destination {
    /// Where spans are sent: an OTLP/HTTP traces endpoint (`.../v1/traces`).
    pub otlp_http: String,
    /// Sent with each request; a value may name secrets (`${secret:<prefix>/<name>}`), never
    /// hold one.
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    #[serde(default)]
    pub batch: Batch,
    #[serde(default)]
    pub retry: Retry,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Batch {
    /// The route stream's bytes a send takes at most (a span over it is sent alone).
    #[serde(default = "max_bytes")]
    pub max_bytes: u32,
}

impl Default for Batch {
    fn default() -> Batch {
        Batch {
            max_bytes: max_bytes(),
        }
    }
}

fn max_bytes() -> u32 {
    1 << 20
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Retry {
    /// Sends of a batch before it is dead-lettered.
    #[serde(default = "max_attempts")]
    pub max_attempts: u32,
    /// The longest wait between two sends of a batch.
    #[serde(default = "max_backoff_ms")]
    pub max_backoff_ms: u64,
    /// How long a send waits for its answer.
    #[serde(default = "timeout_ms")]
    pub timeout_ms: u64,
}

impl Default for Retry {
    fn default() -> Retry {
        Retry {
            max_attempts: max_attempts(),
            max_backoff_ms: max_backoff_ms(),
            timeout_ms: timeout_ms(),
        }
    }
}

/// 20 sends: with `max_backoff_ms` its default, at least five minutes of waits, about ten at
/// most (a destination that is deployed again is down for minutes).
fn max_attempts() -> u32 {
    20
}

fn max_backoff_ms() -> u64 {
    60_000
}

fn timeout_ms() -> u64 {
    10_000
}

impl Config {
    /// The section as the gateway's config holds it, checked: what does not hold stops the
    /// gateway at its start, not at a send.
    pub fn of(router: &serde_json::Value) -> Result<Config> {
        leader0_otlp::Route::of(router)?;
        let cfg: Config = serde_json::from_value(router.clone()).context("router")?;
        for (prefix, t) in &cfg.prefixes {
            ensure!(
                leader0_wire::keys::is_id(prefix),
                "router.prefixes: {prefix:?} is no prefix's name: 1 to 32 of a-z, 0-9 and -"
            );
            transform::check(prefix, &t.routes, &t.destinations.keys().collect())?;
            for (name, d) in &t.destinations {
                let at = format!("router.prefixes.{prefix}.destinations.{name}");
                ensure!(
                    leader0_wire::keys::is_id(name),
                    "{at}: a name of 1 to 32 of a-z, 0-9 and -"
                );
                ensure!(
                    d.retry.max_attempts >= 1,
                    "{at}.retry.max_attempts: at least 1"
                );
                ensure!(d.batch.max_bytes >= 1, "{at}.batch.max_bytes: at least 1");
                url_allowed(&d.otlp_http, cfg.allow_private).with_context(|| at.clone())?;
                for (h, v) in &d.headers {
                    reqwest::header::HeaderName::try_from(h.as_str())
                        .with_context(|| format!("{at}.headers: {h:?}"))?;
                    for name in secrets_named(v)? {
                        ensure!(
                            name.strip_prefix(prefix)
                                .is_some_and(|n| n.starts_with('/')),
                            "{at}.headers.{h}: secret {name:?} is not this prefix's"
                        );
                    }
                }
            }
        }
        Ok(cfg)
    }
}

// ---- where a destination may be: SSRF (docs/TRACE-ROUTER.md) ----

/// Whether a destination may be reached at `ip`: a public address, or any with `allow_private`.
pub fn addr_allowed(ip: IpAddr, allow_private: bool) -> bool {
    if allow_private {
        return true;
    }
    // (an IPv6 address that reaches an IPv4 one is that one's: mapped, NAT64's well-known
    // prefix, 6to4)
    let ip = match ip {
        IpAddr::V6(v6) => {
            let v4 = |hi: u16, lo: u16| {
                let [a, b] = hi.to_be_bytes();
                let [c, d] = lo.to_be_bytes();
                IpAddr::V4(std::net::Ipv4Addr::new(a, b, c, d))
            };
            match v6.segments() {
                [0x64, 0xff9b, 0, 0, 0, 0, hi, lo] => v4(hi, lo),
                [0x2002, hi, lo, ..] => v4(hi, lo),
                _ => v6.to_ipv4_mapped().map_or(ip, IpAddr::V4),
            }
        }
        v4 => v4,
    };
    match ip {
        IpAddr::V4(a) => {
            let [x, y, z, _] = a.octets();
            !(a.is_private()
                || a.is_loopback()
                || a.is_link_local()
                || a.is_multicast()
                || a.is_documentation()
                || x == 0
                || (x == 100 && (64..128).contains(&y)) // shared address space (CGNAT)
                || (x == 198 && (18..20).contains(&y)) // benchmarking
                || [x, y, z] == [192, 0, 0] // IETF protocols, and a cloud's metadata
                || [x, y, z] == [192, 88, 99] // 6to4 relays
                || a.octets() == [168, 63, 129, 16] // a cloud's services to its machines
                || x >= 240)
        }
        IpAddr::V6(a) => {
            // (global unicast alone: every internal range, and the forms not named here, is
            // outside it)
            let [s, t, ..] = a.segments();
            s >> 13 == 1
                && !(s == 0x2001 && (t < 0x200 || t == 0xdb8)) // IETF protocols (Teredo), documentation
                && !(s == 0x3fff && t < 0x1000) // documentation
        }
    }
}

/// Whether `url` may be a destination: `https` (or `http` with `allow_private`), and a host
/// that is a name, or an address `addr_allowed`. A name is checked where it is resolved, at
/// each connection (`Guard`).
pub fn url_allowed(url: &str, allow_private: bool) -> Result<()> {
    let u = reqwest::Url::parse(url).context("otlp_http: a URL")?;
    match u.scheme() {
        "https" => {}
        "http" if allow_private => {}
        s => bail!("otlp_http: https only (not {s}), unless router.allow_private"),
    }
    ensure!(
        u.username().is_empty() && u.password().is_none(),
        "otlp_http: no credentials in the URL: a header"
    );
    // (an http(s) URL has a host: the URL parser refuses one without)
    let ip = match u.host() {
        Some(url::Host::Ipv4(a)) => IpAddr::V4(a),
        Some(url::Host::Ipv6(a)) => IpAddr::V6(a),
        _ => return Ok(()),
    };
    ensure!(
        addr_allowed(ip, allow_private),
        "otlp_http: {ip} is private, unless router.allow_private"
    );
    Ok(())
}

/// The resolver of destinations' names: only the addresses `addr_allowed` takes, so a name
/// that resolves (or later resolves again) to an internal address is not reached.
struct Guard {
    allow_private: bool,
}

impl reqwest::dns::Resolve for Guard {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        let allow = self.allow_private;
        Box::pin(async move {
            let found = tokio::net::lookup_host((name.as_str(), 0)).await?;
            let ok: Vec<SocketAddr> = found.filter(|a| addr_allowed(a.ip(), allow)).collect();
            if ok.is_empty() {
                let why = format!("{} resolves to no public address", name.as_str());
                return Err(why.into());
            }
            Ok(Box::new(ok.into_iter()) as reqwest::dns::Addrs)
        })
    }
}

// ---- secrets ----

/// The secrets a header's value names (`${secret:<name>}`), in order.
pub fn secrets_named(value: &str) -> Result<Vec<&str>> {
    let mut out = vec![];
    let mut rest = value;
    while let Some(i) = rest.find("${secret:") {
        let after = &rest[i + "${secret:".len()..];
        let end = after.find('}').context("a ${secret: with no }")?;
        out.push(&after[..end]);
        rest = &after[end + 1..];
    }
    Ok(out)
}

/// `value` with each secret it names put in, from `secrets` (the secrets file's object).
pub fn with_secrets(value: &str, secrets: &serde_json::Value) -> Result<String> {
    let mut out = value.to_string();
    for name in secrets_named(value)? {
        let s = (secrets.get(name).and_then(|s| s.as_str()))
            .with_context(|| format!("secret {name:?} is not in the secrets file"))?;
        out = out.replace(&format!("${{secret:{name}}}"), s);
    }
    Ok(out)
}

// ---- what a destination's answer makes the worker do (`TraceRouter`'s Reply) ----

/// A send's outcome: the destination's status, or none (no connection, no answer in time).
pub type Answer = Option<u16>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Step {
    /// Taken: commit past the batch.
    Commit,
    /// Send it again after this wait, the position held (`hold`).
    Retry(Duration),
    /// Refused, or past its attempts: dead-letter it, then commit (`dead_letter_first`).
    DeadLetter(String),
}

/// What to do after the `attempt`th send of a batch (from 1) was answered `answer`, with
/// `jitter` in [0, 1) (a 4xx is the data's fault, anything else the destination's).
pub fn step(answer: Answer, attempt: u32, retry: &Retry, jitter: f64) -> Step {
    match answer {
        Some(200..=299) => return Step::Commit,
        Some(s @ 400..=499) if s != 408 && s != 429 => {
            return Step::DeadLetter(format!("refused: {s}"));
        }
        _ => {}
    }
    if attempt >= retry.max_attempts {
        let last = answer.map_or("no answer".to_string(), |s| s.to_string());
        return Step::DeadLetter(format!("{attempt} sends, the last answered {last}"));
    }
    Step::Retry(backoff(attempt, retry.max_backoff_ms, jitter))
}

/// The wait after the `attempt`th failed send: 100 ms doubling, at most `max_ms`, the upper
/// half of it chosen by `jitter`.
pub fn backoff(attempt: u32, max_ms: u64, jitter: f64) -> Duration {
    let full = (100u64 << attempt.saturating_sub(1).min(20)).min(max_ms);
    Duration::from_millis(full / 2 + (full as f64 / 2.0 * jitter) as u64)
}

// ---- the streams a worker reads and writes ----

/// The stream of a tenant's destination's lease for `shard`, and its dead letters'.
pub fn lease_stream(prefix: &str, dest: &str, shard: u32) -> String {
    format!("{}{prefix}/lease/{dest}/{shard}", leader0_otlp::ROUTE)
}

pub fn dead_stream(prefix: &str, dest: &str) -> String {
    format!("{}{prefix}/dead/{dest}", leader0_otlp::ROUTE)
}

pub fn route_stream(prefix: &str, shard: u32) -> String {
    format!("{}{prefix}/{shard}", leader0_otlp::ROUTE)
}

/// A batch's `Idempotency-Key`: its tenant, group and shard, and its first and last events'
/// identities, so a batch sent again is the same key and one of another range another.
pub fn idempotency_key(
    prefix: &str,
    group: &str,
    shard: u32,
    events: &[leader0_client::Event],
) -> String {
    let id = |e: Option<&leader0_client::Event>| {
        e.map_or(String::new(), |e| {
            format!("{}.{}.{}", e.writer, e.epoch, e.seq)
        })
    };
    format!(
        "{prefix}:{group}:{shard}:{}-{}",
        id(events.first()),
        id(events.last())
    )
}

/// A destination's reader group (`own_group`).
pub fn group(dest: &str) -> String {
    format!("route:{dest}")
}

/// How long a lease lasts unrenewed, how often its holder renews it, and how long a worker
/// that caught up waits before it reads again.
#[derive(Clone, Copy, Debug)]
pub struct Timing {
    pub lease_ttl: Duration,
    pub renew: Duration,
    pub idle: Duration,
}

pub const TIMING: Timing = Timing {
    lease_ttl: Duration::from_secs(10),
    renew: Duration::from_secs(2),
    idle: Duration::from_millis(200),
};

/// Refusals of one commit after which its worker starts again: some five minutes of them.
const REFUSALS: u32 = 150;

/// A worker's lease (`lease`): it owns the lease stream, and a task of its own appends a
/// heartbeat every `renew` for as long as it is held, whatever the worker waits on (a slow
/// destination, a backoff, a lease renewed between sends lapsed under them).
// Limitation: a heartbeat an event, kept as long as the route class keeps `_route/`; a
// compacted lease stream if that grows
struct Lease {
    /// The owner, and whether its heartbeats go on.
    owner: Arc<tokio::sync::Mutex<(leader0_client::owned::Owner, bool)>>,
    renewing: tokio::task::JoinHandle<()>,
}

impl Drop for Lease {
    fn drop(&mut self) {
        self.renewing.abort();
    }
}

impl Lease {
    /// Waits until the lease stream's end stood still for `lease_ttl` (no heartbeat came:
    /// told by this gateway's clock alone, never another's), then takes the
    /// lease: a claim fences whoever held it. The claim is of the epoch above the one the
    /// stream was fenced at before the wait (`claim_once`), so of the workers that find it
    /// free together one takes it, and the others are refused and fence no one.
    async fn take(client: &Client, stream: &str, t: &Timing) -> Result<Lease> {
        let mut fence = 0;
        loop {
            fence = fence.max(look(client, stream).await?);
            // (only whether it moved: a node that has not settled can say, `Client::end_unsettled`)
            let before = client.end_unsettled(stream).await?;
            tokio::time::sleep(t.lease_ttl).await;
            if client.end_unsettled(stream).await? != before {
                continue;
            }
            let mut owner = match claim(client, stream, fence + 1).await? {
                Claimed::Owner(owner) => *owner,
                Claimed::Fenced(at) | Claimed::Deleted(at) => {
                    fence = fence.max(at);
                    // (claims that split the nodes' promises refuse every claimer: apart
                    // next time, not in step)
                    tokio::time::sleep(t.renew.mul_f64(rand::random())).await;
                    continue;
                }
            };
            owner
                .append(&[(leader0_client::now_ms() * 1000, b"")])
                .await?;
            let owner = Arc::new(tokio::sync::Mutex::new((owner, true)));
            // (a heartbeat refused or not answered ends the task: the lease then lapses, and
            // `held` says so)
            let (o, renew) = (owner.clone(), t.renew);
            let renewing = tokio::spawn(async move {
                loop {
                    tokio::time::sleep(renew).await;
                    let now = leader0_client::now_ms() * 1000;
                    let mut o = o.lock().await;
                    if o.0.append(&[(now, b"")]).await.is_err() {
                        o.1 = false;
                        return;
                    }
                }
            });
            return Ok(Lease { owner, renewing });
        }
    }

    /// Whether another worker is known to have taken it: not if no node says.
    async fn lost(&self) -> bool {
        matches!(self.owner.lock().await.0.current().await, Ok(false))
    }

    /// An error if another worker took it: its holder stops before its next send. And if its
    /// heartbeats ended (one was not answered): another takes it soon, maybe in mid-send.
    async fn held(&self) -> Result<()> {
        // (one on its way holds the lock: its answer is waited for)
        let owner = self.owner.lock().await;
        ensure!(owner.1, "the lease is not renewed");
        ensure!(owner.0.current().await?, "the lease was taken over");
        Ok(())
    }
}

/// What a claim came to.
enum Claimed {
    Owner(Box<leader0_client::owned::Owner>),
    /// Refused: an owner of this epoch, at or above the claim's, took over.
    Fenced(u64),
    /// Refused: the stream is deleted below this epoch, above the claim's.
    Deleted(u64),
}

/// The epoch `stream` is fenced at, fencing no one who holds it: a claim at 1 is refused and
/// says it; of a stream never claimed it is taken, and there is no one to fence. Of a stream
/// deleted once it says the delete's epoch alone, below which any claim is refused, and not
/// whether another claimed since: it is asked again at that epoch, under which no owner is
/// left to fence (`look_past_delete`: the fence unsaid, the claim after a whole `lease_ttl` was
/// refused, and another `lease_ttl` watched). Never past a fence (`probe_deleted_only`):
/// that claim would take the lease from its holder.
async fn look(client: &Client, stream: &str) -> Result<u64> {
    let mut at = 1;
    loop {
        match claim(client, stream, at).await? {
            Claimed::Owner(_) => return Ok(at),
            Claimed::Fenced(fence) => return Ok(fence),
            Claimed::Deleted(floor) => at = floor,
        }
    }
}

/// A claim of `stream` at `epoch`: an error if no node said.
async fn claim(client: &Client, stream: &str, epoch: u64) -> Result<Claimed> {
    match leader0_client::owned::Owner::takeover(client.mesh().clone(), stream, epoch).await {
        Ok(owner) => Ok(Claimed::Owner(Box::new(owner))),
        Err(e) => match e.refused() {
            Some(Refused::Fenced(at)) => Ok(Claimed::Fenced(*at)),
            Some(Refused::Deleted(at)) => Ok(Claimed::Deleted(*at)),
            _ => Err(e.into()),
        },
    }
}

/// One worker: a tenant's destination's shard.
pub struct Worker {
    pub client: Client,
    pub http: reqwest::Client,
    pub prefix: String,
    pub dest: String,
    pub cfg: Destination,
    pub shard: u32,
    pub secrets: Option<PathBuf>,
    /// The tenant's routes.
    pub routes: Arc<Vec<transform::Route>>,
    /// This gateway's counts (`/metrics`).
    pub metrics: Arc<Metrics>,
    /// The tenant's ledger: spans delivered, and the bytes of the requests that carried them.
    pub delivered: Delivered,
    pub timing: Timing,
}

/// The HTTP client of the router's sends: names resolved by `Guard`, no redirects (a
/// destination would choose where its spans go next).
pub fn http(allow_private: bool) -> Result<reqwest::Client> {
    // (TLS by rustls, ring's crypto: as the proxy's)
    let _ = tokio_rustls::rustls::crypto::ring::default_provider().install_default();
    let c = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        // (a proxy from the environment would connect to the name `Guard` never resolved)
        .no_proxy()
        .dns_resolver(Arc::new(Guard { allow_private }))
        .connect_timeout(Duration::from_secs(10))
        .build()?;
    Ok(c)
}

impl Worker {
    /// Runs until the process ends: takes the lease, delivers, and on any failure (the lease
    /// lost, a node's) starts again from the group's committed position; a commit not answered
    /// is asked for again first.
    pub async fn run(self) {
        loop {
            if let Err(e) = self.deliver().await {
                let (prefix, dest, shard) = (&self.prefix, &self.dest, self.shard);
                tracing::warn!("router: {prefix}/{dest}/{shard} starts again: {e:#}");
                tokio::time::sleep(self.timing.renew).await;
            }
        }
    }

    /// `Worker::resume` and `Worker::step` of the model, until an error.
    async fn deliver(&self) -> Result<()> {
        let t = &self.timing;
        let lease = lease_stream(&self.prefix, &self.dest, self.shard);
        let lease = Lease::take(&self.client, &lease, t).await?;
        let (stream, group) = (route_stream(&self.prefix, self.shard), group(&self.dest));
        // a destination new to the stream starts at its start, what retention keeps of it
        // (the model's first position): one at the end would pass by every span acknowledged
        // before its worker first resumed (`AckedIsDelivered`)
        let start = Start::Committed {
            or: Box::new(Start::Beginning),
        };
        let mut c = (self.client.consumer(&stream, &group, start).await?)
            .with_hook(ExtentsReader::new(true));
        let mut dead: Option<leader0_client::Producer<ExtentsWriter>> = None;
        let held = Held::new(&self.metrics, &self.prefix, &self.dest, self.shard);
        loop {
            lease.held().await?;
            let events = c.poll(self.cfg.batch.max_bytes).await?;
            let Some(first) = events.first() else {
                held.lag(0);
                tokio::time::sleep(t.idle).await;
                continue;
            };
            // (the oldest span not yet delivered: its batch's first, as it waits now)
            let oldest = first.event_time_us;
            held.behind(oldest);
            let key = |events: &[_]| idempotency_key(&self.prefix, &group, self.shard, events);
            let all = events.len() as u64;
            let Batched { body, sent, bad } = self.body(&events)?;
            // what is to be dead-lettered: its key, why, and the request
            let mut letters: Vec<_> = (bad.iter())
                .map(|(i, why)| {
                    let e = &events[*i..=*i];
                    (key(e), why.clone(), &e[0].payload[..])
                })
                .collect();
            // (none of the batch is this destination's, or none decodes: passed, as a send that
            // was taken)
            let refused = match sent {
                0 => None,
                _ => {
                    let key = key(&events);
                    let why = self
                        .send(&lease, &key, &body, || held.behind(oldest))
                        .await?;
                    why.map(|why| (key, why, &body[..]))
                }
            };
            let taken = refused.is_none();
            letters.extend(refused);
            for (key, why, request) in &letters {
                // (`dead_letter_first`)
                let stream = dead_stream(&self.prefix, &self.dest);
                let writer = format!("router-{}-{}", self.dest, self.shard);
                // (encoded as the door writes a stream's events, so its reads give them back)
                let p = dead.get_or_insert_with(|| {
                    let p = self.client.producer(&stream, &writer);
                    p.with_hook(ExtentsWriter::new(Some(Default::default())))
                });
                p.send(0, &[], &dead_letter(&self.dest, key, why, request));
                // (an error drops the producer with the worker's state: a new one next time)
                p.sync().await.context("a dead letter")?;
            }
            // (`commit_after`)
            // (`ask_again`: one whose answer is lost may have landed, and a worker that started
            // again would pass by a batch it never counted. The same commit again changes nothing)
            let mut refused = 0;
            while let Err(e) = c.commit().await {
                // (a node's answer may be so for good, whatever is asked. Not silence, nor one that
                // does not know: its peers are down, and the commit may have landed)
                refused += (e.downcast_ref::<leader0_wire::rpc::Remote>())
                    .is_some_and(|e| !e.0.contains("status: Unknown"))
                    as u32;
                if refused >= REFUSALS {
                    return Err(e.into());
                }
                let (prefix, dest, shard) = (&self.prefix, &self.dest, self.shard);
                tracing::warn!("router: {prefix}/{dest}/{shard} commits again: {e:#}");
                held.behind(oldest);
                tokio::time::sleep(t.renew).await;
                ensure!(!lease.lost().await, "the lease was taken over");
            }
            // (counted once committed past: a batch sent again after a crash before its commit
            // is counted again, as it was delivered again. Not counted: one whose commit landed
            // and whose worker was gone, lost its lease or gave up before a node said so)
            let bad = bad.len() as u64;
            let count = |outcome, n| self.metrics.count(&self.prefix, &self.dest, outcome, n);
            count("filtered", all.saturating_sub(bad + sent));
            match taken {
                true if sent > 0 => {
                    count("delivered", sent);
                    (self.delivered)(&self.prefix, sent, body.len() as u64);
                    count("dead_lettered", bad);
                }
                true => count("dead_lettered", bad),
                false => count("dead_lettered", bad + sent),
            }
        }
    }

    /// Sends `body` until a step says commit (None) or dead-letter (why), checking the lease
    /// before each send (`lease`), and `again` after each that failed.
    async fn send(
        &self,
        lease: &Lease,
        key: &str,
        body: &[u8],
        again: impl Fn(),
    ) -> Result<Option<String>> {
        let mut attempt = 0;
        loop {
            attempt += 1;
            lease.held().await?;
            // (a secret missing from the file is the operator's to fix: the batch held, no
            // send spent on it, nothing dead-lettered)
            let headers = self.headers()?;
            let answer = self.post(key, body, headers).await;
            self.metrics.answered(&self.prefix, &self.dest, answer);
            match step(answer, attempt, &self.cfg.retry, rand::random()) {
                Step::Commit => return Ok(None),
                Step::DeadLetter(why) => return Ok(Some(why)),
                Step::Retry(wait) => {
                    // (a wait is up to a minute: the lag goes on through it)
                    let mut left = wait;
                    while !left.is_zero() {
                        again();
                        let some = left.min(self.timing.renew);
                        tokio::time::sleep(some).await;
                        left -= some;
                    }
                }
            }
        }
    }

    /// One send: the destination's status, or none.
    async fn post(&self, key: &str, body: &[u8], headers: Vec<(String, HeaderValue)>) -> Answer {
        let mut req = (self.http.post(&self.cfg.otlp_http))
            .timeout(Duration::from_millis(self.cfg.retry.timeout_ms))
            .header("content-type", "application/x-protobuf")
            .header("idempotency-key", key)
            .body(body.to_vec());
        for (k, v) in headers {
            req = req.header(k, v);
        }
        let mut r = req.send().await.ok()?;
        let status = r.status().as_u16();
        // (the answer read, so the connection is kept, and none of it held; a long one is let go
        // with its connection)
        let mut read = 0;
        while read < 64 << 10
            && let Ok(Some(part)) = r.chunk().await
        {
            read += part.len();
        }
        Some(status)
    }

    /// The destination's headers with their secrets put in. An error if a value is none a header
    /// carries (never with the value, which holds a secret).
    fn headers(&self) -> Result<Vec<(String, HeaderValue)>> {
        let secrets = self.secrets()?;
        (self.cfg.headers.iter())
            .map(|(k, v)| {
                let v = HeaderValue::try_from(with_secrets(v, &secrets)?);
                Ok((k.clone(), v.with_context(|| format!("header {k:?}"))?))
            })
            .collect()
    }
}

/// A batch as a destination is sent it: the body, the spans in it (each one event's: the door
/// writes a span an event), and the events that do not decode, by their place in the batch,
/// with why.
#[derive(Default)]
struct Batched {
    body: Vec<u8>,
    sent: u64,
    bad: Vec<(usize, String)>,
}

impl Worker {
    /// The secrets file's object (none: null).
    fn secrets(&self) -> Result<serde_json::Value> {
        Ok(match &self.secrets {
            None => serde_json::Value::Null,
            Some(f) => serde_json::from_slice(&std::fs::read(f).context("router.secrets_file")?)?,
        })
    }

    /// What this destination is sent of `events` (the route stream's, each a request of a
    /// span: `leader0_otlp::encode_spans`): with no routes, them joined as they are; else each
    /// span its routes send here, redacted as they say (`transform`), empty if none. An event
    /// that does not decode is in neither (`Batched::bad`): it is a dead letter, and joined to
    /// the others it would have the destination refuse them all. An error (a hash's key
    /// missing from the secrets file) holds the batch.
    fn body(&self, events: &[leader0_client::Event]) -> Result<Batched> {
        let mut secrets: Option<serde_json::Value> = None;
        let mut out = Batched::default();
        for (i, e) in events.iter().enumerate() {
            let spans = match leader0_otlp::decode_protobuf::<leader0_otlp::Span>(&e.payload) {
                Ok(d) if d.bad_ids == 0 => d.records,
                bad => {
                    let why = bad.err().unwrap_or(leader0_otlp::BAD_ID);
                    let why = format!("an event that does not decode: {why}");
                    out.bad.push((i, why));
                    continue;
                }
            };
            if self.routes.is_empty() {
                out.body.extend_from_slice(&e.payload);
                out.sent += 1;
                continue;
            }
            for span in spans {
                let Some(plan) = transform::plan(&self.routes, &self.dest, &span) else {
                    continue;
                };
                let key = match &plan.hash_key {
                    None => None,
                    Some(name) => {
                        let all = match &mut secrets {
                            Some(all) => all,
                            none => none.insert(self.secrets()?),
                        };
                        let k = all.get(name).and_then(|k| k.as_str());
                        Some(k.with_context(|| {
                            format!("secret {name:?} is not in the secrets file")
                        })?)
                    }
                };
                let span = transform::apply(&plan, key.map(str::as_bytes), span);
                (out.body).extend(leader0_otlp::encode_spans(std::slice::from_ref(&span)));
                out.sent += 1;
            }
        }
        Ok(out)
    }
}

/// Counts a tenant's delivered spans and their requests' bytes into its usage ledger
/// (docs/TRACE-ROUTER.md: billed per delivered span), by the tenant's name.
pub type Delivered = Arc<dyn Fn(&str, u64, u64) + Send + Sync>;

/// What a gateway's router counts, a tenant's destination a row (bounded labels: a
/// tenant's and a destination's names, ids of `[a-z0-9-]`, need no escaping).
#[derive(Default)]
pub struct Metrics {
    rows: std::sync::Mutex<BTreeMap<(String, String), Row>>,
}

#[derive(Default)]
struct Row {
    /// Spans by outcome: `delivered`, `filtered` (no route sends them here, or sampled out),
    /// `dead_lettered`.
    spans: BTreeMap<&'static str, u64>,
    /// Sends by class of answer: `2xx`, `4xx`, `429`, `5xx`, `none` (no answer in time).
    requests: BTreeMap<&'static str, u64>,
    /// Each shard this gateway holds the lease of: the age of its oldest undelivered span, ms.
    lag_ms: BTreeMap<u32, u64>,
}

impl Metrics {
    fn row<T>(&self, prefix: &str, dest: &str, f: impl FnOnce(&mut Row) -> T) -> T {
        let mut rows = self
            .rows
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        f(rows.entry((prefix.into(), dest.into())).or_default())
    }

    fn count(&self, prefix: &str, dest: &str, outcome: &'static str, n: u64) {
        self.row(prefix, dest, |r| *r.spans.entry(outcome).or_default() += n);
    }

    fn answered(&self, prefix: &str, dest: &str, answer: Answer) {
        let code = match answer {
            Some(200..=299) => "2xx",
            Some(429) => "429",
            Some(400..=499) => "4xx",
            Some(_) => "5xx",
            None => "none",
        };
        self.row(prefix, dest, |r| *r.requests.entry(code).or_default() += 1);
    }

    /// The metrics in Prometheus' text format.
    pub fn render(&self) -> String {
        use std::fmt::Write;
        let rows = self
            .rows
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut out = String::new();
        let mut family =
            |name: &str, kind: &str, help: &str, each: &dyn Fn(&str, &Row, &mut String)| {
                let _ = writeln!(out, "# HELP {name} {help}\n# TYPE {name} {kind}");
                for ((t, d), r) in rows.iter() {
                    each(
                        &format!("{name}{{prefix=\"{t}\",destination=\"{d}\""),
                        r,
                        &mut out,
                    );
                }
            };
        family(
            "leader0_router_spans_total",
            "counter",
            "Spans by outcome",
            &|l, r, o| {
                for (k, n) in &r.spans {
                    let _ = writeln!(o, "{l},outcome=\"{k}\"}} {n}");
                }
            },
        );
        family(
            "leader0_router_requests_total",
            "counter",
            "Sends by class of answer",
            &|l, r, o| {
                for (k, n) in &r.requests {
                    let _ = writeln!(o, "{l},code=\"{k}\"}} {n}");
                }
            },
        );
        family(
            "leader0_router_lag_seconds",
            "gauge",
            "Age of the oldest span not yet delivered and committed, of the shards this gateway holds",
            &|l, r, o| {
                let ms = r.lag_ms.values().max().copied().unwrap_or(0);
                let _ = writeln!(o, "{l}}} {}", ms as f64 / 1000.0);
            },
        );
        family(
            "leader0_router_leases",
            "gauge",
            "Shards whose lease this gateway holds",
            &|l, r, o| {
                let _ = writeln!(o, "{l}}} {}", r.lag_ms.len());
            },
        );
        out
    }
}

/// A worker's lease, counted in `Metrics` while it holds it.
struct Held<'a> {
    metrics: &'a Metrics,
    prefix: &'a str,
    dest: &'a str,
    shard: u32,
}

impl<'a> Held<'a> {
    fn new(metrics: &'a Metrics, prefix: &'a str, dest: &'a str, shard: u32) -> Held<'a> {
        let held = Held {
            metrics,
            prefix,
            dest,
            shard,
        };
        held.lag(0);
        held
    }

    /// The lag of a worker whose oldest span not delivered is of the time `oldest_us`.
    fn behind(&self, oldest_us: u64) {
        let now_us = leader0_client::now_ms() * 1000;
        self.lag(now_us.saturating_sub(oldest_us) / 1000);
    }

    fn lag(&self, ms: u64) {
        self.metrics
            .row(self.prefix, self.dest, |r| r.lag_ms.insert(self.shard, ms));
    }
}

impl Drop for Held<'_> {
    fn drop(&mut self) {
        self.metrics
            .row(self.prefix, self.dest, |r| r.lag_ms.remove(&self.shard));
    }
}

/// Serves `metrics` at `GET /metrics` on `listener` (`router.listen_metrics`).
pub async fn serve_metrics(listener: tokio::net::TcpListener, metrics: Arc<Metrics>) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    loop {
        let (mut s, _) = leader0_wire::serve::retried(|| listener.accept()).await;
        let metrics = metrics.clone();
        tokio::spawn(async move {
            let mut head = vec![0; 1024];
            let asked = tokio::time::timeout(Duration::from_secs(10), s.read(&mut head));
            let Ok(Ok(n)) = asked.await else { return };
            let get = head[..n].starts_with(b"GET /metrics ");
            let (status, body) = match get {
                true => ("200 OK", metrics.render()),
                false => ("404 Not Found", String::new()),
            };
            let answer = format!(
                "HTTP/1.1 {status}\r\ncontent-type: text/plain; version=0.0.4\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = s.write_all(answer.as_bytes()).await;
        });
    }
}

/// A dead letter: the destination, the batch's key, why, and the request as it was sent.
pub fn dead_letter(dest: &str, key: &str, why: &str, body: &[u8]) -> Vec<u8> {
    use base64::Engine;
    let request = base64::engine::general_purpose::STANDARD.encode(body);
    let j = serde_json::json!({"destination": dest, "key": key, "why": why, "request": request});
    serde_json::to_vec(&j).expect("JSON")
}

/// Starts a worker for each tenant's destination and shard of `router`, the gateway's
/// section, whose nodes `client` reaches.
pub fn spawn(client: &Client, router: &serde_json::Value, delivered: Delivered) -> Result<()> {
    let cfg = Config::of(router)?;
    let http = http(cfg.allow_private)?;
    let metrics = Arc::new(Metrics::default());
    if let Some(at) = cfg.listen_metrics {
        let l = std::net::TcpListener::bind(at)
            .with_context(|| format!("router.listen_metrics {at}"))?;
        l.set_nonblocking(true)?;
        tokio::spawn(serve_metrics(
            tokio::net::TcpListener::from_std(l)?,
            metrics.clone(),
        ));
    }
    for (prefix, t) in &cfg.prefixes {
        for (dest, d) in &t.destinations {
            for shard in 0..cfg.shards {
                let w = Worker {
                    client: client.clone(),
                    http: http.clone(),
                    prefix: prefix.clone(),
                    dest: dest.clone(),
                    cfg: d.clone(),
                    shard,
                    secrets: cfg.secrets_file.clone(),
                    routes: Arc::new(t.routes.clone()),
                    metrics: metrics.clone(),
                    delivered: delivered.clone(),
                    timing: TIMING,
                };
                tokio::spawn(w.run());
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod props {
    use super::*;
    use proptest::prelude::*;

    fn acme(dest: serde_json::Value) -> serde_json::Value {
        serde_json::json!({"prefixes": {"acme": {"destinations": {"d": dest}}}})
    }

    /// Why: an operator's section is refused at the gateway's start for what
    /// would fail or leak later: a name no stream can carry, a destination a tenant could aim
    /// at the gateway's own network, credentials in a URL (logged), another tenant's secret.
    #[test]
    fn the_section_takes_destinations_and_refuses_what_would_not_hold() {
        let ok = serde_json::json!({
            "shards": 2, "secrets_file": "/etc/s.json",
            "prefixes": {"acme": {"destinations": {"honeycomb": {
                "otlp_http": "https://api.honeycomb.io/v1/traces",
                "headers": {"x-honeycomb-team": "${secret:acme/honeycomb}"},
                "batch": {"max_bytes": 1000}, "retry": {"max_attempts": 3}}}}}});
        let cfg = Config::of(&ok).unwrap();
        let d = &cfg.prefixes["acme"].destinations["honeycomb"];
        assert_eq!(
            (cfg.shards, d.batch.max_bytes, d.retry.max_attempts),
            (2, 1000, 3)
        );
        assert_eq!(d.retry.max_backoff_ms, 60_000);
        assert_eq!(Config::of(&serde_json::json!({})).unwrap().shards, 4);
        let url = |u: &str| serde_json::json!({"otlp_http": u});
        for bad in [
            acme(url("http://collector.example/v1/traces")),
            acme(url("https://10.0.0.1/v1/traces")),
            acme(url("https://[::1]/v1/traces")),
            acme(url("https://u:p@collector.example/v1/traces")),
            acme(url("ftp://collector.example/")),
            acme(url("not a url")),
            acme(
                serde_json::json!({"otlp_http": "https://c.example/", "headers": {"a": "${secret:bolt/x}"}}),
            ),
            acme(
                serde_json::json!({"otlp_http": "https://c.example/", "headers": {"a": "${secret:acme-2/x}"}}),
            ),
            acme(
                serde_json::json!({"otlp_http": "https://c.example/", "headers": {"a": "${secret:acme/x"}}),
            ),
            acme(
                serde_json::json!({"otlp_http": "https://c.example/", "headers": {"bad header": "x"}}),
            ),
            acme(
                serde_json::json!({"otlp_http": "https://c.example/", "retry": {"max_attempts": 0}}),
            ),
            acme(serde_json::json!({"otlp_http": "https://c.example/", "batch": {"max_bytes": 0}})),
            acme(serde_json::json!({"otlp_http": "https://c.example/", "typo": 1})),
            serde_json::json!({"prefixes": {"acme": {"destinations": {"Bad_Name": url("https://c.example/")}}}}),
            serde_json::json!({"prefixes": {"a/b": {}}}),
            serde_json::json!({"shards": 0}),
        ] {
            assert!(Config::of(&bad).is_err(), "{bad}");
        }
        // (an operator's own collector: plain HTTP on a private address, allowed)
        let mut own = acme(url("http://127.0.0.1:4318/v1/traces"));
        own["allow_private"] = true.into();
        assert!(Config::of(&own).is_ok());
    }

    /// Why: an operator writes the keys that docs/TRACE-ROUTER.md names, and a config with a key
    /// that is not known stops the start.
    #[test]
    fn a_destination_s_documented_keys_are_read() {
        let cfg = Config::of(&acme(serde_json::json!({
            "otlp_http": "https://c.example/", "headers": {"a": "b"}, "batch": {"max_bytes": 6},
            "retry": {"max_attempts": 3, "max_backoff_ms": 4, "timeout_ms": 5},
        })));
        let d = &cfg.unwrap().prefixes["acme"].destinations["d"];
        let retry = Retry {
            max_attempts: 3,
            max_backoff_ms: 4,
            timeout_ms: 5,
        };
        assert_eq!((d.retry, d.batch.max_bytes), (retry, 6));
    }

    /// Why: what an operator leaves out of a destination is what the doc says
    /// (`max_bytes` 1 MiB, 20 attempts, a minute's longest wait, 10 s for an answer); the
    /// streams are named as the door writes them and an operator reads them; a header's
    /// secrets are named in order; the backoff doubles from 50 to 100 ms, capped.
    #[test]
    fn defaults_names_secrets_and_backoff_are_as_documented() {
        let cfg = Config::of(&acme(
            serde_json::json!({"otlp_http": "https://c.example/"}),
        ))
        .unwrap();
        let d = &cfg.prefixes["acme"].destinations["d"];
        assert_eq!(d.batch.max_bytes, 1 << 20);
        assert_eq!(
            (
                d.retry.max_attempts,
                d.retry.max_backoff_ms,
                d.retry.timeout_ms
            ),
            (20, 60_000, 10_000)
        );
        assert_eq!(d.retry, Retry::default());
        assert_eq!(d.batch, Batch::default());
        assert_eq!(route_stream("acme", 3), "_route/acme/3");
        let tee = leader0_otlp::Route::of(&serde_json::json!({"prefixes": {"acme": {}}})).unwrap();
        let trace = [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 3];
        assert_eq!(
            tee.stream("acme/", trace).unwrap(),
            route_stream("acme", 3),
            "the door's"
        );
        assert_eq!(dead_stream("acme", "d"), "_route/acme/dead/d");
        assert_eq!(lease_stream("acme", "d", 1), "_route/acme/lease/d/1");
        assert_eq!(group("d"), "route:d");
        assert_eq!(
            secrets_named("Bearer ${secret:a} x ${secret:b}").unwrap(),
            ["a", "b"]
        );
        assert_eq!(
            secrets_named("${secret:a}${secret:bc}").unwrap(),
            ["a", "bc"]
        );
        assert_eq!(backoff(1, 60_000, 0.0), Duration::from_millis(50));
        assert_eq!(backoff(1, 60_000, 0.999), Duration::from_millis(99));
        assert_eq!(backoff(3, 60_000, 0.0), Duration::from_millis(200));
        assert_eq!(backoff(3, 300, 0.0), Duration::from_millis(150));
        // (SSRF: the cloud's metadata address, and one of each reserved range)
        for ip in [
            "169.254.169.254",
            "10.0.0.1",
            "100.64.0.1",
            "127.0.0.1",
            "192.168.1.1",
            "172.16.0.1",
            "0.0.0.0",
            "255.255.255.255",
            "224.0.0.1",
            "fe80::1",
            "fd00::1",
            "::1",
            "192.0.0.192",        // a cloud's metadata address, in 192.0.0.0/24
            "168.63.129.16",      // a cloud's own services to its machines, at a public address
            "192.88.99.1",        // 6to4 relays
            "fec0::1",            // site-local
            "2001:0:808:808::1",  // Teredo
            "2001:1ff::1",        // the last of the IETF protocols' 2001::/23
            "2001:db8::1",        // documentation
            "3fff::1",            // documentation
            "64:ff9b:1::1",       // NAT64's local-use prefix
            "::ffff:0:127.0.0.1", // IPv4-translated
            "::8.8.8.8",          // IPv4-compatible
            "100::1",             // discard
        ] {
            assert!(!addr_allowed(ip.parse().unwrap(), false), "{ip}");
        }
        for ip in [
            "8.8.8.8",
            "168.63.129.15",
            "192.0.1.1",
            "2606:4700:4700::1111",
            "2001:200::1",
            "2001:4860:4860::8888",
            "3fff:1000::1",
        ] {
            assert!(addr_allowed(ip.parse().unwrap(), false), "{ip}");
        }
    }

    /// Why: a destination that restarts, or is deployed again, answers nothing for minutes, not
    /// seconds: with what a destination's `retry` is by default, a batch is sent for at least
    /// five minutes (each wait its shortest, no send taking any time) before it is
    /// dead-lettered, and for no more than half an hour of waits.
    #[test]
    fn a_batch_is_retried_for_minutes_by_default() {
        let retry = Retry::default();
        let waits = |jitter: f64| -> Duration {
            (1..)
                .map_while(|n| match step(Some(503), n, &retry, jitter) {
                    Step::Retry(wait) => Some(wait),
                    _ => None,
                })
                .sum()
        };
        assert!(waits(0.0) >= Duration::from_secs(300), "{:?}", waits(0.0));
        assert!(waits(1.0) <= Duration::from_secs(1800), "{:?}", waits(1.0));
    }

    /// A reference of the address ranges a destination may not be at, by prefix.
    fn private_v4(a: std::net::Ipv4Addr) -> bool {
        let n = u32::from(a);
        let nets: [(u32, u32); 17] = [
            (0x0000_0000, 8),
            (0x0a00_0000, 8),
            (0x6440_0000, 10),
            (0x7f00_0000, 8),
            (0xa9fe_0000, 16),
            (0xac10_0000, 12),
            (0xc000_0000, 24),
            (0xc000_0200, 24),
            (0xc058_6300, 24),
            (0xa83f_8110, 32),
            (0xc0a8_0000, 16),
            (0xc612_0000, 15),
            (0xc633_6400, 24),
            (0xcb00_7100, 24),
            (0xe000_0000, 4),
            (0xf000_0000, 4),
            (0xffff_ffff, 32),
        ];
        nets.iter()
            .any(|&(net, len)| n >> (32 - len) == net >> (32 - len))
    }

    /// Why: an operator reads a destination's sends by class of answer, each class
    /// its own: taken, refused, throttled, failed, and none (no answer in time).
    #[test]
    fn each_class_of_answer_is_counted_apart() {
        let m = Metrics::default();
        for a in [
            Some(200),
            Some(204),
            Some(400),
            Some(429),
            Some(503),
            None,
            None,
        ] {
            m.answered("acme", "d", a);
        }
        let text = m.render();
        for (code, n) in [("2xx", 2), ("4xx", 1), ("429", 1), ("5xx", 1), ("none", 2)] {
            let line = format!(
                r#"leader0_router_requests_total{{prefix="acme",destination="d",code="{code}"}} {n}"#
            );
            assert!(text.lines().any(|l| l == line), "{line} in\n{text}");
        }
    }

    proptest! {
        /// Why: a destination that honours `Idempotency-Key` drops a
        /// request whose key it saw. A batch sent again after a crash may hold more events
        /// than the first try (what a poll returns depends on when): its key must differ, or
        /// the events the first try did not hold are dropped as a replay and committed past.
        /// The same range is the same key, whoever sends it.
        #[test]
        fn a_batch_s_key_names_its_whole_range(
            first in (any::<u64>(), 0u64..100), last in (any::<u64>(), 0u64..100), other in 0u64..100,
        ) {
            let ev = |epoch: u64, seq: u64| leader0_client::Event {
                stream: "s".into(), writer: "door".into(), epoch, seq,
                event_time_us: 0, payload: Default::default(),
            };
            let (a, b) = (ev(first.0, first.1), ev(last.0, last.1));
            let key = idempotency_key("acme", "route:d", 1, &[a.clone(), b.clone()]);
            prop_assert_eq!(&key, &idempotency_key("acme", "route:d", 1, &[a.clone(), b.clone()]));
            if other != last.1 {
                let longer = idempotency_key("acme", "route:d", 1, &[a.clone(), ev(last.0, other)]);
                prop_assert_ne!(&key, &longer);
            }
            prop_assert_ne!(&key, &idempotency_key("acme", "route:e", 1, &[a, b]));
        }

        /// Why (SSRF): a tenant names its destination's URL; a name that resolves to
        /// the gateway's own network (a node, the cloud's metadata address) must not be
        /// reached, an IPv4 address mapped into IPv6 neither, and any address is reached when
        /// the operator allows it.
        #[test]
        fn a_destination_s_address_is_public_unless_the_operator_allows_any(a: u32, b: u128) {
            let v4 = std::net::Ipv4Addr::from(a);
            prop_assert_eq!(addr_allowed(IpAddr::V4(v4), false), !private_v4(v4));
            prop_assert_eq!(addr_allowed(IpAddr::V6(v4.to_ipv6_mapped()), false), !private_v4(v4));
            prop_assert!(addr_allowed(IpAddr::V4(v4), true));
            // (the IPv6 forms that reach an IPv4 address, each the address's
            // answer: NAT64's well-known prefix, 6to4)
            let [a0, a1, a2, a3] = v4.octets();
            let (hi, lo) = (u16::from_be_bytes([a0, a1]), u16::from_be_bytes([a2, a3]));
            for (form, v6) in [
                ("nat64", std::net::Ipv6Addr::new(0x64, 0xff9b, 0, 0, 0, 0, hi, lo)),
                ("6to4", std::net::Ipv6Addr::new(0x2002, hi, lo, 0, 0, 0, 0, 1)),
            ] {
                prop_assert_eq!(addr_allowed(IpAddr::V6(v6), false), !private_v4(v4), "{} {}", form, v6);
            }
            // (any other address: global unicast alone, 2000::/3, less what it reserves; half
            // of them drawn near a reserved one's first two segments)
            let near: [u128; 5] = [0x2001_0000, 0x2001_0200, 0x2001_0db8, 0x3fff_0000, 0x3fff_1000];
            let b = match b as usize % 10 {
                i @ 0..5 => (near[i] << 96) | (b >> 32),
                _ => b,
            };
            let v6 = std::net::Ipv6Addr::from(b);
            let embeds = v6.to_ipv4_mapped().is_some() || v6.segments()[..2] == [0x64, 0xff9b]
                || v6.segments()[0] == 0x2002;
            if !embeds {
                let reserved = b >> 105 == 0x2001_0000 >> 9 || b >> 96 == 0x2001_0db8
                    || b >> 108 == 0x3fff_0000 >> 12;
                prop_assert_eq!(addr_allowed(IpAddr::V6(v6), false), b >> 125 == 1 && !reserved);
            }
        }

        /// Why: a header names its secrets and the router puts each in at a send, from
        /// the operator's file, the rest of the value as written; a secret not in the file is
        /// an error, never an empty header.
        #[test]
        fn a_header_s_secrets_are_put_in_from_the_file(
            parts in proptest::collection::vec(("[a-z ]{0,4}", "acme/[a-z]{1,6}", "[A-Za-z0-9]{0,12}"), 0..4),
        ) {
            let mut value = String::new();
            let mut file = serde_json::Map::new();
            for (text, name, secret) in &parts {
                value += &format!("{text}${{secret:{name}}}");
                file.insert(name.clone(), secret.clone().into());
            }
            // (a name given twice: the file's one value)
            let file = serde_json::Value::Object(file);
            let mut want = String::new();
            for (text, name, _) in &parts {
                want += text;
                want += file[name].as_str().unwrap();
            }
            let names: Vec<&str> = parts.iter().map(|p| p.1.as_str()).collect();
            prop_assert_eq!(secrets_named(&value).unwrap(), names);
            prop_assert_eq!(with_secrets(&value, &file).unwrap(), want);
            if !parts.is_empty() {
                let none = serde_json::Value::Object(Default::default());
                prop_assert!(with_secrets(&value, &none).is_err());
            }
        }

        /// Why (`TraceRouter`'s `hold` and its 4xx): a batch is committed only once taken,
        /// dead-lettered once refused for its data (a 4xx but 408 and 429) or once
        /// `max_attempts` sends failed, and sent again otherwise, never more than
        /// `max_attempts` times, after a wait that grows to at most `max_backoff_ms`.
        #[test]
        fn a_batch_is_committed_taken_dead_lettered_refused_or_spent_and_else_sent_again(
            answers in proptest::collection::vec(proptest::option::of(100u16..600), 1..12),
            max_attempts in 1u32..6,
            max_backoff_ms in 1u64..5000,
            jitter in 0.0f64..1.0,
        ) {
            let retry = Retry { max_attempts, max_backoff_ms, timeout_ms: 1 };
            let mut sends = 0;
            let mut last_wait = Duration::ZERO;
            for (i, &a) in answers.iter().enumerate() {
                let attempt = i as u32 + 1;
                sends += 1;
                let taken = matches!(a, Some(200..=299));
                let refused = matches!(a, Some(400..=499)) && a != Some(408) && a != Some(429);
                match step(a, attempt, &retry, jitter) {
                    Step::Commit => {
                        prop_assert!(taken);
                        break;
                    }
                    Step::DeadLetter(_) => {
                        prop_assert!(!taken && (refused || attempt == max_attempts));
                        break;
                    }
                    Step::Retry(wait) => {
                        prop_assert!(!taken && !refused && attempt < max_attempts);
                        prop_assert!(wait <= Duration::from_millis(max_backoff_ms));
                        let floor = backoff(attempt, max_backoff_ms, 0.0);
                        prop_assert!(wait >= floor && floor >= last_wait / 2);
                        last_wait = wait;
                    }
                }
            }
            prop_assert!(sends <= max_attempts);
        }
    }
}

/// The router against one node over loopback and a destination that answers as a test says,
/// checked after each run against `TraceRouter`'s invariants (crates/models/src/
/// router.rs): its reference is what the destination took, what was dead-lettered, and what
/// the group's position passes.
#[cfg(test)]
mod model {
    use super::*;
    use leader0_gateway::testkit::{Node, one_node};
    use leader0_otlp::Span;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// What a destination does: answers each request with the next status of `script` (200
    /// once it is spent), holding it first while `stall` is set; what it took (2xx), with
    /// each request's headers; how many it serves at once at most.
    #[derive(Default)]
    struct Dest {
        script: Mutex<std::collections::VecDeque<u16>>,
        stall: std::sync::atomic::AtomicBool,
        took: Mutex<Vec<(Vec<Span>, hyper::HeaderMap)>>,
        requests: AtomicUsize,
        now: AtomicUsize,
        most: AtomicUsize,
    }

    impl Dest {
        fn spans(&self) -> Vec<[u8; 8]> {
            let took = self.took.lock().unwrap();
            took.iter()
                .flat_map(|(s, _)| s.iter().map(|s| s.span_id))
                .collect()
        }
    }

    async fn destination(script: &[u16]) -> (Arc<Dest>, String) {
        use http_body_util::BodyExt;
        let d = Arc::new(Dest::default());
        d.script.lock().unwrap().extend(script);
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/v1/traces", l.local_addr().unwrap());
        let dest = d.clone();
        tokio::spawn(async move {
            loop {
                let (s, _) = l.accept().await.unwrap();
                let d = dest.clone();
                let serve = hyper::service::service_fn(
                    move |req: hyper::Request<hyper::body::Incoming>| {
                        let d = d.clone();
                        async move {
                            let at = d.now.fetch_add(1, Ordering::SeqCst) + 1;
                            d.most.fetch_max(at, Ordering::SeqCst);
                            d.requests.fetch_add(1, Ordering::SeqCst);
                            let headers = req.headers().clone();
                            let body = req.into_body().collect().await.unwrap().to_bytes();
                            while d.stall.load(Ordering::SeqCst) {
                                tokio::time::sleep(Duration::from_millis(10)).await;
                            }
                            let status = d.script.lock().unwrap().pop_front().unwrap_or(200);
                            if (200..300).contains(&status) {
                                let spans = leader0_otlp::decode_protobuf(&body).unwrap().records;
                                d.took.lock().unwrap().push((spans, headers));
                            }
                            d.now.fetch_sub(1, Ordering::SeqCst);
                            let mut r =
                                hyper::Response::new(http_body_util::Full::new(bytes_of(b"")));
                            *r.status_mut() = hyper::StatusCode::from_u16(status).unwrap();
                            Ok::<_, std::convert::Infallible>(r)
                        }
                    },
                );
                let io = hyper_util::rt::TokioIo::new(s);
                tokio::spawn(
                    hyper::server::conn::http1::Builder::new().serve_connection(io, serve),
                );
            }
        });
        (d, url)
    }

    fn bytes_of(b: &[u8]) -> bytes::Bytes {
        bytes::Bytes::copy_from_slice(b)
    }

    fn span(id: u8) -> Span {
        Span {
            trace_id: [1; 16],
            span_id: [id; 8],
            name: "chat".into(),
            ..Span::default()
        }
    }

    const FAST: Timing = Timing {
        lease_ttl: Duration::from_millis(600),
        renew: Duration::from_millis(100),
        idle: Duration::from_millis(20),
    };

    async fn node(dir: &std::path::Path) -> (Arc<Node>, Client) {
        let (_held, at) = leader0_node::test_util::reserve();
        let mut cfg = one_node(dir);
        cfg.listen_tcp = Some(at);
        let node = Node::open_as(cfg).await.unwrap();
        node.spawn_listeners().await.unwrap();
        let client = Client::connect(&[format!("tcp://{at}")], "tok").unwrap();
        (node, client)
    }

    fn worker(client: &Client, dest: &str, url: &str, retry: Retry) -> Worker {
        let cfg = Destination {
            otlp_http: url.into(),
            headers: Default::default(),
            batch: Batch { max_bytes: 1 << 20 },
            retry,
        };
        Worker {
            client: client.clone(),
            http: http(true).unwrap(),
            prefix: "acme".into(),
            dest: dest.into(),
            cfg,
            shard: 0,
            secrets: None,
            routes: Default::default(),
            metrics: Default::default(),
            delivered: Arc::new(|_, _, _| {}),
            timing: FAST,
        }
    }

    /// Appends `spans` to acme's route stream of shard 0, one event each, as the door does.
    async fn ingest(client: &Client, spans: &[Span]) {
        let p = client.producer(&route_stream("acme", 0), "door");
        let mut p = p.with_hook(ExtentsWriter::new(Some(Default::default())));
        for s in spans {
            p.send(0, &[], &leader0_otlp::encode_spans(std::slice::from_ref(s)));
        }
        p.sync().await.unwrap();
    }

    /// Waits for `done`, 60 s at most (a loaded machine: the mutants' coverage run).
    async fn until(what: &str, done: impl Fn() -> bool) {
        let end = leader0_client::now_ms() + 60_000;
        while !done() {
            assert!(leader0_client::now_ms() < end, "{what}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// The dead letters of `dest`: why, and the spans of the request.
    async fn dead(client: &Client, dest: &str) -> Vec<(String, Vec<Span>)> {
        use base64::Engine;
        let c = client.consumer_at(&dead_stream("acme", dest), Default::default());
        let mut c = c.with_hook(ExtentsReader::new(true));
        let mut out = vec![];
        for e in c.poll(1 << 20).await.unwrap() {
            let j: serde_json::Value = serde_json::from_slice(&e.payload).unwrap();
            let b64 = base64::engine::general_purpose::STANDARD;
            let req = b64.decode(j["request"].as_str().unwrap()).unwrap();
            let spans = leader0_otlp::decode_protobuf(&req).unwrap().records;
            out.push((j["why"].as_str().unwrap().to_string(), spans));
        }
        out
    }

    /// `CommitNeverPassesUndelivered`: the group's position is past `n` events of the route
    /// stream once, and only once, each was taken or dead-lettered.
    async fn committed_past(client: &Client, dest: &str) -> usize {
        let start = Start::Committed {
            or: Box::new(Start::Beginning),
        };
        let (stream, group) = (route_stream("acme", 0), group(dest));
        let c = client.consumer(&stream, &group, start).await.unwrap();
        let mut c = c.with_hook(ExtentsReader::new(true));
        let c0 = client.consumer_at(&route_stream("acme", 0), Default::default());
        let mut c0 = c0.with_hook(ExtentsReader::new(true));
        let all = c0.poll(1 << 20).await.unwrap().len();
        all - c.poll(1 << 20).await.unwrap().len()
    }

    fn ids(n: std::ops::RangeInclusive<u8>) -> Vec<[u8; 8]> {
        n.map(|i| [i; 8]).collect()
    }

    /// Why (`TraceRouter`'s `own_group`, `hold`, `AckedIsDelivered`): each destination is
    /// sent every span its route stream holds, once with no fault, in order; one answering
    /// 503 holds its own position and sends again, and the other goes on. The secrets file
    /// is read at the send.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn each_destination_gets_every_span_and_a_failing_one_holds_only_itself() {
        let dir = tempfile::tempdir().unwrap();
        let (_node, client) = node(dir.path()).await;
        let (a, url_a) = destination(&[503, 503]).await;
        let (b, url_b) = destination(&[]).await;
        let secrets = dir.path().join("secrets.json");
        std::fs::write(&secrets, br#"{"acme/key": "s3cret"}"#).unwrap();
        let retry = Retry {
            max_attempts: 5,
            max_backoff_ms: 50,
            timeout_ms: 2000,
        };
        let mut wa = worker(&client, "a", &url_a, retry);
        let mut wb = worker(&client, "b", &url_b, retry);
        // (one gateway's counts, and its tenants' ledgers)
        let metrics = Arc::new(Metrics::default());
        let ledger = Arc::new(Mutex::new((0u64, 0u64)));
        let to_ledger = ledger.clone();
        let delivered: Delivered = Arc::new(move |prefix, spans, bytes| {
            assert_eq!(prefix, "acme");
            let mut l = to_ledger.lock().unwrap();
            (l.0, l.1) = (l.0 + spans, l.1 + bytes);
        });
        for w in [&mut wa, &mut wb] {
            (w.metrics, w.delivered) = (metrics.clone(), delivered.clone());
        }
        let header = || [("authorization".into(), "Bearer ${secret:acme/key}".into())].into();
        (wa.cfg.headers, wb.cfg.headers) = (header(), header());
        (wa.secrets, wb.secrets) = (Some(secrets.clone()), Some(secrets.clone()));
        ingest(&client, &[span(1)]).await; // (before the router: a new destination starts at the start)
        let (ta, tb) = (tokio::spawn(wa.run()), tokio::spawn(wb.run()));
        ingest(&client, &[span(2), span(3)]).await;
        ingest(&client, &[span(4)]).await;
        until("a took all", || a.spans().len() >= 4).await;
        until("b took all", || b.spans().len() >= 4).await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(a.spans(), ids(1..=4), "in order, each once, after two 503s");
        assert_eq!(b.spans(), ids(1..=4));
        assert_eq!(
            a.requests.load(Ordering::SeqCst) - a.took.lock().unwrap().len(),
            2
        );
        let took: Vec<hyper::HeaderMap> = (b.took.lock().unwrap().iter())
            .map(|(_, h)| h.clone())
            .collect();
        assert!(took.iter().all(|h| h["authorization"] == "Bearer s3cret"));
        assert!(took.iter().all(|h| {
            h["idempotency-key"]
                .to_str()
                .unwrap()
                .starts_with("acme:route:b:0:")
        }));
        assert_eq!(committed_past(&client, "a").await, 4);
        assert_eq!(committed_past(&client, "b").await, 4);
        // (what an operator reads, and what the tenant is billed)
        let text = metrics.render();
        for line in [
            r#"leader0_router_spans_total{prefix="acme",destination="a",outcome="delivered"} 4"#,
            r#"leader0_router_spans_total{prefix="acme",destination="b",outcome="delivered"} 4"#,
            r#"leader0_router_requests_total{prefix="acme",destination="a",code="5xx"} 2"#,
            r#"leader0_router_leases{prefix="acme",destination="a"} 1"#,
            r#"leader0_router_lag_seconds{prefix="acme",destination="a"} 0"#,
        ] {
            assert!(text.lines().any(|l| l == line), "{line} in\n{text}");
        }
        let sent: usize = (a.took.lock().unwrap().iter())
            .chain(b.took.lock().unwrap().iter())
            .map(|(s, _)| leader0_otlp::encode_spans(s).len())
            .sum();
        assert_eq!(
            *ledger.lock().unwrap(),
            (8, sent as u64),
            "4 spans to each, their bytes"
        );
        // a secret missing from the file: the batch is held, no send spent, nothing
        // dead-lettered, until the file has it
        std::fs::write(&secrets, b"{}").unwrap();
        let sent = b.requests.load(Ordering::SeqCst);
        ingest(&client, &[span(5)]).await;
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(b.requests.load(Ordering::SeqCst), sent);
        assert_eq!(committed_past(&client, "b").await, 4);
        std::fs::write(&secrets, br#"{"acme/key": "s3cret"}"#).unwrap();
        until("b took it", || b.spans().len() == 5).await;
        assert_eq!(b.spans(), ids(1..=5));
        assert!(dead(&client, "b").await.is_empty());
        ta.abort();
        tb.abort();
    }

    /// Why: a tenant's routes send each destination the spans they match,
    /// redacted as they say, and another destination the same spans as they were sent (the
    /// route stream keeps the original); a batch of nothing a destination's routes send is
    /// passed, its position committed, nothing sent.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn routes_send_each_destination_its_spans_redacted_as_they_say() {
        let dir = tempfile::tempdir().unwrap();
        let (_node, client) = node(dir.path()).await;
        let (a, url_a) = destination(&[]).await;
        let (b, url_b) = destination(&[]).await;
        let routes: Vec<transform::Route> = serde_json::from_value(serde_json::json!([
            {"match": {"gen_ai.operation.name": "chat"}, "to": ["a"],
             "redact": {"content": "drop", "patterns": ["email"]}},
            {"to": ["b"]},
        ]))
        .unwrap();
        let mut wa = worker(&client, "a", &url_a, Retry::default());
        let mut wb = worker(&client, "b", &url_b, Retry::default());
        (wa.routes, wb.routes) = (Arc::new(routes.clone()), Arc::new(routes));
        let metrics_a = wa.metrics.clone();
        let billed = Arc::new(Mutex::new(vec![]));
        let bill = billed.clone();
        wa.delivered = Arc::new(move |_, spans, _| bill.lock().unwrap().push(spans));
        let kv = |k: &str, v: &str| (k.to_string(), leader0_otlp::Value::Str(v.into()));
        let chat = Span {
            attributes: vec![
                kv("gen_ai.operation.name", "chat"),
                kv("gen_ai.input.messages", "hi from a@b.io"),
                kv("note", "mail a@b.io"),
            ],
            ..span(1)
        };
        let tool = Span {
            attributes: vec![kv("gen_ai.operation.name", "execute_tool")],
            ..span(2)
        };
        // (one batch each: the tool span's sends `a` nothing, and is passed)
        let (ta, tb) = (tokio::spawn(wa.run()), tokio::spawn(wb.run()));
        ingest(&client, std::slice::from_ref(&tool)).await;
        until("b took the tool span", || b.spans().len() == 1).await;
        tokio::time::sleep(Duration::from_millis(300)).await;
        ingest(&client, std::slice::from_ref(&chat)).await;
        until("a took chat", || a.spans().len() == 1).await;
        until("b took both", || b.spans().len() == 2).await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        let got_a = a.took.lock().unwrap()[0].0.clone();
        let want_a = Span {
            attributes: vec![
                kv("gen_ai.operation.name", "chat"),
                kv("note", "mail [REDACTED]"),
            ],
            ..chat.clone()
        };
        assert_eq!(got_a, [want_a]);
        let got_b: Vec<Span> = b
            .took
            .lock()
            .unwrap()
            .iter()
            .flat_map(|t| t.0.clone())
            .collect();
        assert_eq!(got_b, [tool, chat]);
        assert_eq!(
            a.requests.load(Ordering::SeqCst),
            1,
            "the tool span's batch: nothing sent"
        );
        let filtered =
            r#"leader0_router_spans_total{prefix="acme",destination="a",outcome="filtered"} 1"#;
        assert!(
            metrics_a.render().lines().any(|l| l == filtered),
            "{}",
            metrics_a.render()
        );
        assert_eq!(
            *billed.lock().unwrap(),
            [1],
            "a batch that sent nothing billed nothing"
        );
        assert_eq!(committed_past(&client, "a").await, 2);
        ta.abort();
        tb.abort();
    }

    /// Why: the router a gateway starts from its config delivers a routed
    /// tenant's spans, serves what it counts at `GET /metrics` (and nothing else there), and
    /// bills each delivered span to the tenant's ledger.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_gateway_s_router_serves_its_metrics_and_bills_what_it_delivers() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let dir = tempfile::tempdir().unwrap();
        let (_node, client) = node(dir.path()).await;
        let (d, url) = destination(&[]).await;
        let (_held, at) = leader0_node::test_util::reserve();
        let router = serde_json::json!({"shards": 1, "allow_private": true,
            "listen_metrics": at.to_string(),
            "prefixes": {"acme": {"destinations": {"d": {"otlp_http": url}}}}});
        let billed = Arc::new(AtomicUsize::new(0));
        let bill = billed.clone();
        let delivered: Delivered = Arc::new(move |_, spans, _| {
            bill.fetch_add(spans as usize, Ordering::SeqCst);
        });
        drop(_held);
        spawn(&client, &router, delivered).unwrap();
        ingest(&client, &[span(1), span(2)]).await;
        until("delivered", || d.spans().len() == 2).await;
        until("billed", || billed.load(Ordering::SeqCst) == 2).await;
        let get = |path: &'static str| async move {
            let mut s = tokio::net::TcpStream::connect(at).await.unwrap();
            s.write_all(format!("GET {path} HTTP/1.1\r\n\r\n").as_bytes())
                .await
                .unwrap();
            let mut got = String::new();
            s.read_to_string(&mut got).await.unwrap();
            got
        };
        let text = get("/metrics").await;
        assert!(text.starts_with("HTTP/1.1 200"), "{text}");
        let line =
            r#"leader0_router_spans_total{prefix="acme",destination="d",outcome="delivered"} 2"#;
        assert!(text.lines().any(|l| l == line), "{text}");
        assert!(
            text.contains("# TYPE leader0_router_lag_seconds gauge"),
            "{text}"
        );
        assert!(get("/").await.starts_with("HTTP/1.1 404"));
        // (a section that does not hold is refused, nothing started)
        let bad = serde_json::json!({"prefixes": {"acme": {"destinations": {"d": {"otlp_http": "http://x"}}}}});
        assert!(spawn(&client, &bad, Arc::new(|_, _, _| {})).is_err());
    }

    /// Why: an operator reads a destination's lag as the age, in seconds, of its
    /// oldest span not yet delivered (0 once caught up), and the leases this gateway holds,
    /// which a worker that stops holds no more.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn lag_is_the_oldest_undelivered_span_s_age_and_a_stopped_worker_holds_no_lease() {
        let dir = tempfile::tempdir().unwrap();
        let (_node, client) = node(dir.path()).await;
        let (d, url) = destination(&[]).await;
        let w = worker(&client, "d", &url, Retry::default());
        let metrics = w.metrics.clone();
        let t = tokio::spawn(w.run());
        d.stall.store(true, Ordering::SeqCst);
        let p = client.producer(&route_stream("acme", 0), "door");
        let mut p = p.with_hook(ExtentsWriter::new(Some(Default::default())));
        let five_ago = (leader0_client::now_ms() - 5_000) * 1000;
        p.send(five_ago, &[], &leader0_otlp::encode_spans(&[span(1)]));
        p.sync().await.unwrap();
        until("in flight", || d.now.load(Ordering::SeqCst) == 1).await;
        let gauge = |name: &str| -> f64 {
            let line = format!(r#"{name}{{prefix="acme",destination="d"}} "#);
            let text = metrics.render();
            let v = text
                .lines()
                .find_map(|l| l.strip_prefix(&line))
                .unwrap_or_else(|| panic!("{text}"));
            v.parse().unwrap()
        };
        let lag = gauge("leader0_router_lag_seconds");
        assert!((4.5..60.0).contains(&lag), "{lag}");
        assert_eq!(gauge("leader0_router_leases"), 1.0);
        d.stall.store(false, Ordering::SeqCst);
        until("sent", || d.spans().len() == 1).await;
        until("caught up", || gauge("leader0_router_lag_seconds") == 0.0).await;
        t.abort();
        until("no lease", || gauge("leader0_router_leases") == 0.0).await;
    }

    /// Why: a batch is retried for minutes, and the lag stood still at what it was before its
    /// first send: a destination down for ten minutes showed as fresh.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_lag_grows_while_a_batch_is_retried() {
        let dir = tempfile::tempdir().unwrap();
        let (_node, client) = node(dir.path()).await;
        let (_d, url) = destination(&[500; 1000]).await;
        let retry = Retry {
            max_attempts: 1000,
            max_backoff_ms: 50,
            ..Retry::default()
        };
        let w = worker(&client, "d", &url, retry);
        let metrics = w.metrics.clone();
        let t = tokio::spawn(w.run());
        let p = client.producer(&route_stream("acme", 0), "door");
        let mut p = p.with_hook(ExtentsWriter::new(Some(Default::default())));
        let now_us = leader0_client::now_ms() * 1000;
        p.send(now_us, &[], &leader0_otlp::encode_spans(&[span(1)]));
        p.sync().await.unwrap();
        let lag = |least: u64| {
            let mut lag = 0;
            metrics.row("acme", "d", |r| {
                lag = r.lag_ms.get(&0).copied().unwrap_or(0)
            });
            lag >= least
        };
        until("two seconds behind", || lag(2000)).await;
        t.abort();
    }

    /// Why (SSRF): a destination's name is checked where it is resolved, at each
    /// connection: one that resolves to a private address only is not reached (an `https` URL
    /// of a public-looking name can point anywhere), and reached when the operator allows it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_name_that_resolves_to_a_private_address_is_not_reached() {
        let (d, url) = destination(&[]).await;
        let by_name = url.replace("127.0.0.1", "localhost");
        let refused = http(false)
            .unwrap()
            .post(&by_name)
            .send()
            .await
            .unwrap_err();
        let why = format!("{:?}", anyhow::Error::from(refused));
        assert!(why.contains("resolves to no public address"), "{why}");
        assert_eq!(d.requests.load(Ordering::SeqCst), 0);
        let body = leader0_otlp::encode_spans(&[span(1)]);
        let taken = http(true)
            .unwrap()
            .post(&by_name)
            .body(body)
            .send()
            .await
            .unwrap();
        assert_eq!(taken.status(), 200);
        assert_eq!(d.spans(), ids(1..=1));
    }

    /// What becomes of a request on its way (`by_way_of`).
    enum Way {
        Answered,
        /// It lands, and its answer is lost.
        Unanswered,
        Lost,
        Refused(String),
    }

    /// A client of the node that `direct` reaches, by way of one that asks `way` of each request.
    async fn by_way_of(
        direct: &Client,
        way: impl Fn(&leader0_node::proto::Frame) -> Way + Send + Sync + 'static,
    ) -> Client {
        use leader0_node::proto::{Frame, Kind, PEER_PROTOCOL};
        use tokio::io::AsyncWriteExt;
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let at = format!("tcp://{}", l.local_addr().unwrap());
        let (mc, way) = (direct.mesh().clone(), Arc::new(way));
        tokio::spawn(async move {
            while let Ok((mut c, _)) = l.accept().await {
                let (mc, way) = (mc.clone(), way.clone());
                tokio::spawn(async move {
                    let mut buf = bytes::BytesMut::new();
                    while let Ok(Some(f)) = leader0_node::rpc::read_frame(&mut c, &mut buf).await {
                        let (way, id) = (way(&f), f.req_id);
                        let ack = PEER_PROTOCOL.to_le_bytes().to_vec();
                        let mut out = match (f.kind, &way) {
                            (_, Way::Lost) => continue,
                            (_, Way::Refused(why)) => {
                                Frame::new(Kind::Error, 0, why.clone().into())
                            }
                            (Kind::Hello, _) => Frame::new(Kind::Ack, 0, ack.into()),
                            (k, _) => mc.raw(0, k, f.body).await.unwrap(),
                        };
                        if matches!(way, Way::Unanswered) {
                            continue;
                        }
                        out.req_id = id;
                        let mut b = bytes::BytesMut::new();
                        out.encode_into(&mut b);
                        c.write_all(&b).await.unwrap();
                    }
                });
            }
        });
        Client::connect(&[at], "tok").unwrap()
    }

    fn is_commit(f: &leader0_node::proto::Frame) -> bool {
        use leader0_node::proto::Control;
        matches!(serde_json::from_slice(&f.body), Ok(Control::Commit { .. }))
    }

    /// Why (`ask_again`): a commit whose answer is lost may have landed. A worker that started again
    /// then went on past the batch, and what it had delivered was in no count and no ledger.
    /// It is counted once, whether each lost commit landed or not, and sent once. The lease's
    /// heartbeats end in such an outage: the worker then takes it anew, or another would take it
    /// and send what this one sends.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_batch_whose_commit_s_answer_is_lost_is_counted_once() {
        for landed in [vec![true], vec![false], vec![false, true, false]] {
            let dir = tempfile::tempdir().unwrap();
            let (_node, direct) = node(dir.path()).await;
            let lost = Arc::new(Mutex::new(landed.clone().into_iter()));
            // (an outage: from the first commit to the last lost, nothing the lease asks is
            // answered either)
            let (left, all) = (lost.clone(), landed.len());
            let client = by_way_of(&direct, move |f| {
                let mut left = left.lock().unwrap();
                match f.kind {
                    _ if is_commit(f) => match left.next() {
                        Some(true) => Way::Unanswered,
                        Some(false) => Way::Lost,
                        None => Way::Answered,
                    },
                    leader0_node::proto::Kind::Owner if (1..all).contains(&left.len()) => Way::Lost,
                    _ => Way::Answered,
                }
            })
            .await;
            let (d, url) = destination(&[]).await;
            let mut w = worker(&client, "d", &url, Retry::default());
            let billed = Arc::new(Mutex::new(vec![]));
            let bill = billed.clone();
            w.delivered = Arc::new(move |_, spans, _| bill.lock().unwrap().push(spans));
            ingest(&direct, &[span(1), span(2)]).await;
            let run = tokio::spawn(w.run());
            until("the answers lost", || lost.lock().unwrap().len() == 0).await;
            // (a batch after it: all that is to come of the first has)
            ingest(&direct, &[span(3)]).await;
            until("billed", || billed.lock().unwrap().last() == Some(&1)).await;
            assert_eq!(*billed.lock().unwrap(), [2, 1], "{landed:?}");
            assert_eq!(d.spans().len(), 3, "{landed:?}");
            let lease = lease_stream("acme", "d", 0);
            let before = direct.end_unsettled(&lease).await.unwrap();
            tokio::time::sleep(FAST.lease_ttl * 5).await;
            let after = direct.end_unsettled(&lease).await.unwrap();
            assert_ne!(after, before, "{landed:?}: a lease with no heartbeat");
            run.abort();
        }
    }

    /// Why (`ask_again`): a node short of its peers may have stored the commit, and says that it does
    /// not know. That is an outage, not a refusal, however long: a worker that gave up in it would
    /// start again past the batch, in no count.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_worker_whose_commit_is_of_unknown_outcome_asks_on() {
        use leader0_node::proto::{Ack, AckStatus};
        let dir = tempfile::tempdir().unwrap();
        let (_node, direct) = node(dir.path()).await;
        let asked = Arc::new(std::sync::atomic::AtomicU32::new(0));
        let n = asked.clone();
        let ack = Ack {
            status: AckStatus::Unknown,
            copies: 1,
            nodes: vec![0],
            crc: 0,
        };
        // (as `Node::commit_ranked` says it)
        let unknown = format!("position commit not acknowledged: {ack:?}");
        let client = by_way_of(&direct, move |f| {
            match is_commit(f) && n.fetch_add(1, Ordering::SeqCst) < REFUSALS + 5 {
                true => Way::Refused(unknown.clone()),
                false => Way::Answered,
            }
        })
        .await;
        let (d, url) = destination(&[]).await;
        let mut w = worker(&client, "d", &url, Retry::default());
        let billed = Arc::new(AtomicUsize::new(0));
        let bill = billed.clone();
        w.delivered = Arc::new(move |_, spans, _| {
            bill.fetch_add(spans as usize, Ordering::SeqCst);
        });
        ingest(&direct, &[span(1)]).await;
        let run = tokio::spawn(w.run());
        let all_asked = async {
            while billed.load(Ordering::SeqCst) == 0 {
                tokio::time::sleep(FAST.renew).await;
            }
        };
        let end = tokio::time::timeout(Duration::from_secs(300), all_asked).await;
        end.expect("it is not counted");
        assert!(asked.load(Ordering::SeqCst) > REFUSALS + 5);
        assert_eq!(d.spans(), ids(1..=1), "sent once");
        run.abort();
    }

    /// Why (`lease`): a worker that looks at its lease while a heartbeat is on its way waits for
    /// it, and one that is not answered is the last: the lease lapses under a send begun then.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_lease_whose_heartbeat_is_lost_is_not_held() {
        use leader0_node::proto::{OwnerReq, decode_owner};
        let dir = tempfile::tempdir().unwrap();
        let (_node, direct) = node(dir.path()).await;
        let appends = Arc::new(AtomicUsize::new(0));
        let n = appends.clone();
        // (the first is the lease's own, as it is taken)
        let client = by_way_of(&direct, move |f| match decode_owner::<OwnerReq>(&f.body) {
            Ok((OwnerReq::Append { .. }, _)) if n.fetch_add(1, Ordering::SeqCst) > 0 => Way::Lost,
            _ => Way::Answered,
        })
        .await;
        let stream = lease_stream("acme", "d", 0);
        let lease = Lease::take(&client, &stream, &FAST).await.unwrap();
        until("a heartbeat lost", || appends.load(Ordering::SeqCst) > 1).await;
        assert!(!lease.renewing.is_finished(), "no longer on its way");
        let e = lease.held().await.unwrap_err();
        assert!(e.to_string().contains("not renewed"), "{e:#}");
    }

    /// Why (`ask_again`): the worker that has the lease now sends the batch again if the commit did
    /// not land, and counts it. The one before stops asking, and counts nothing.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_worker_whose_commit_is_not_answered_stops_once_its_lease_is_taken() {
        let dir = tempfile::tempdir().unwrap();
        let (_node, direct) = node(dir.path()).await;
        let asked = Arc::new(AtomicUsize::new(0));
        let n = asked.clone();
        let client = by_way_of(&direct, move |f| match is_commit(f) {
            true => {
                n.fetch_add(1, Ordering::SeqCst);
                Way::Lost
            }
            false => Way::Answered,
        })
        .await;
        let (d, url) = destination(&[]).await;
        let mut w = worker(&client, "d", &url, Retry::default());
        w.delivered = Arc::new(|_, _, _| panic!("counted"));
        let metrics = w.metrics.clone();
        ingest(&direct, &[span(1)]).await;
        let run = tokio::spawn(async move { w.deliver().await });
        until("asked again", || asked.load(Ordering::SeqCst) >= 2).await;
        // (what waits behind the batch is seen to: its lag goes on)
        let lag = || metrics.row("acme", "d", |r| r.lag_ms.get(&0).copied());
        let was = lag();
        until("the lag goes on", || lag() > was).await;
        let lease = lease_stream("acme", "d", 0);
        let at = look(&direct, &lease).await.unwrap() + 1;
        let taken = claim(&direct, &lease, at).await.unwrap();
        assert!(matches!(taken, Claimed::Owner(_)));
        let end = tokio::time::timeout(Duration::from_secs(60), run).await;
        let e = end.expect("it asks on").unwrap().unwrap_err();
        assert!(e.to_string().contains("taken over"), "{e:#}");
        assert_eq!(d.spans().len(), 1);
    }

    /// Why: a commit that the nodes refuse is refused for good (a cursor of too many writer logs),
    /// and a worker that asked for it for ever would deliver nothing more, and keep the lease. It
    /// starts again after a while: from what is committed, with a cursor made anew.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_worker_whose_commit_is_refused_for_good_starts_again() {
        let dir = tempfile::tempdir().unwrap();
        let (_node, direct) = node(dir.path()).await;
        let client = by_way_of(&direct, |f| match is_commit(f) {
            true => Way::Refused("refused".into()),
            false => Way::Answered,
        })
        .await;
        let (_d, url) = destination(&[]).await;
        let mut w = worker(&client, "d", &url, Retry::default());
        w.delivered = Arc::new(|_, _, _| panic!("counted"));
        ingest(&direct, &[span(1)]).await;
        let end = tokio::time::timeout(Duration::from_secs(300), w.deliver()).await;
        let e = end.expect("it asks on").unwrap_err();
        assert!(format!("{e:#}").contains("refused"), "{e:#}");
    }

    /// Why (`lease`): the end tells a holder's heartbeats, and a claim fences: neither needs every
    /// acknowledged batch. A worker that waited for nodes that have not settled under a new list
    /// (`Client::end`) took no lease, and delivered nothing, for as long as one of them was down.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_lease_is_taken_from_nodes_that_have_not_settled() {
        use leader0_wire::proto::{Control, Frame, Kind, PEER_PROTOCOL};
        use tokio::io::AsyncWriteExt;
        let dir = tempfile::tempdir().unwrap();
        let (_node, client) = node(dir.path()).await;
        // before the node, one that answers for it, but for a settled end
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let at = format!("tcp://{}", l.local_addr().unwrap());
        let mc = client.mesh().clone();
        tokio::spawn(async move {
            while let Ok((mut c, _)) = l.accept().await {
                let mc = mc.clone();
                tokio::spawn(async move {
                    let mut buf = bytes::BytesMut::new();
                    while let Ok(Some(f)) = leader0_wire::rpc::read_frame(&mut c, &mut buf).await {
                        let settled = matches!(
                            serde_json::from_slice(&f.body),
                            Ok(Control::CursorAt { settled: true, .. })
                        );
                        let mut out = match f.kind {
                            Kind::Hello => Frame::new(
                                Kind::Ack,
                                0,
                                PEER_PROTOCOL.to_le_bytes().to_vec().into(),
                            ),
                            _ if settled => Frame::new(Kind::Error, 0, "not settled".into()),
                            k => mc.raw(0, k, f.body).await.unwrap(),
                        };
                        out.req_id = f.req_id;
                        let mut b = bytes::BytesMut::new();
                        out.encode_into(&mut b);
                        c.write_all(&b).await.unwrap();
                    }
                });
            }
        });
        let client = Client::connect(&[at], "tok").unwrap();
        let stream = lease_stream("acme", "d", 0);
        assert!(client.end(&stream).await.is_err());
        let lease = Lease::take(&client, &stream, &FAST).await.unwrap();
        lease.held().await.unwrap();
    }

    /// Why (`lease`): a lease another took is held no more: its heartbeats are refused and
    /// stop, and its holder is told so before its next send.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_lease_another_took_stops_its_heartbeats_and_is_not_held() {
        let dir = tempfile::tempdir().unwrap();
        let (_node, client) = node(dir.path()).await;
        let stream = lease_stream("acme", "d", 0);
        let lease = Lease::take(&client, &stream, &FAST).await.unwrap();
        lease.held().await.unwrap();
        let _other = client.own(&stream).await.unwrap();
        until("heartbeats stopped", || lease.renewing.is_finished()).await;
        assert!(lease.held().await.is_err());
    }

    /// Why (`lease`): a worker whose lease another took (its heartbeat refused) sends nothing
    /// more until it takes the lease again, once the other's heartbeats stop for `lease_ttl`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_worker_whose_lease_was_taken_sends_nothing_until_it_takes_it_again() {
        let dir = tempfile::tempdir().unwrap();
        let (_node, client) = node(dir.path()).await;
        let (d, url) = destination(&[]).await;
        let t = tokio::spawn(worker(&client, "d", &url, Retry::default()).run());
        ingest(&client, &[span(1)]).await;
        until("the first", || d.spans().len() == 1).await;
        // another holder, heartbeating
        let mut other = client.own(&lease_stream("acme", "d", 0)).await.unwrap();
        let now = || leader0_client::now_ms() * 1000;
        other.append(&[(now(), b"")]).await.unwrap();
        ingest(&client, &[span(2)]).await;
        for _ in 0..10 {
            tokio::time::sleep(FAST.renew).await;
            other.append(&[(now(), b"")]).await.unwrap();
        }
        assert_eq!(d.spans(), ids(1..=1), "nothing sent under another's lease");
        drop(other);
        until("taken again, and sent", || d.spans().len() == 2).await;
        assert_eq!(d.spans(), ids(1..=2));
        t.abort();
    }

    /// Why (`dead_letter_first`): an event of the route stream that does not decode (the door
    /// wrote none, but a stream can be written around it) is dead-lettered as it is, with
    /// why, and the rest go on: it never holds its destination back for good.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_event_that_does_not_decode_is_dead_lettered_and_the_next_goes_on() {
        let dir = tempfile::tempdir().unwrap();
        let (_node, client) = node(dir.path()).await;
        let (d, url) = destination(&[]).await;
        let mut w = worker(&client, "d", &url, Retry::default());
        w.routes = Arc::new(serde_json::from_value(serde_json::json!([{"to": ["d"]}])).unwrap());
        let t = tokio::spawn(w.run());
        let p = client.producer(&route_stream("acme", 0), "other");
        let mut p = p.with_hook(ExtentsWriter::new(Some(Default::default())));
        p.send(0, &[], b"\x0a\x05ab");
        p.sync().await.unwrap();
        let start = leader0_client::now_ms();
        while dead_raw(&client, "d").await.is_empty() {
            assert!(leader0_client::now_ms() - start < 20_000, "no dead letter");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        ingest(&client, &[span(1)]).await;
        until("the next", || d.spans().len() == 1).await;
        let dead = dead_raw(&client, "d").await;
        assert!(
            dead[0].0.starts_with("an event that does not decode"),
            "{dead:?}"
        );
        assert_eq!(dead[0].1, b"\x0a\x05ab");
        t.abort();
    }

    /// Why (`dead_letter_first`): what does not decode is one event's fault, and the spans read
    /// beside it are good: each event that does not decode is a dead letter of its own, with its
    /// own key, and the others of its batch are delivered, in order; each is counted once. With
    /// routes and with none.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn only_the_event_that_does_not_decode_is_dead_lettered_of_its_batch() {
        for routes in [serde_json::json!([]), serde_json::json!([{"to": ["d"]}])] {
            let dir = tempfile::tempdir().unwrap();
            let (_node, client) = node(dir.path()).await;
            let (d, url) = destination(&[]).await;
            // (one batch: all of it stored before the worker first reads)
            let good = |i: u8| leader0_otlp::encode_spans(std::slice::from_ref(&span(i)));
            // (cut short; and a span of ids of the wrong length)
            let bad: [&[u8]; 2] = [b"\x0a\x05ab", b"\x0a\x07\x12\x05\x12\x03\x0a\x01x"];
            let p = client.producer(&route_stream("acme", 0), "other");
            let mut p = p.with_hook(ExtentsWriter::new(Some(Default::default())));
            for e in [&good(1), bad[0], &good(2), bad[1], &good(3)] {
                p.send(0, &[], e);
            }
            p.sync().await.unwrap();
            let mut w = worker(&client, "d", &url, Retry::default());
            w.routes = Arc::new(serde_json::from_value(routes.clone()).unwrap());
            let metrics = w.metrics.clone();
            let t = tokio::spawn(w.run());
            let count = |outcome: &str, n: u64| {
                let line = format!(
                    r#"leader0_router_spans_total{{prefix="acme",destination="d",outcome="{outcome}"}} {n}"#
                );
                metrics.render().lines().any(|l| l == line)
            };
            until("the batch passed", || count("dead_lettered", 2)).await;
            until("its good spans", || count("delivered", 3)).await;
            assert_eq!(d.spans(), ids(1..=3), "{routes}");
            assert_eq!(d.requests.load(Ordering::SeqCst), 1, "{routes}");
            let dead = dead_raw(&client, "d").await;
            let requests: Vec<&[u8]> = dead.iter().map(|(_, r)| &r[..]).collect();
            assert_eq!(requests, bad, "{routes}");
            for (why, _) in &dead {
                assert!(why.starts_with("an event that does not decode"), "{why}");
            }
            assert!(count("filtered", 0), "{}", metrics.render());
            assert_eq!(committed_past(&client, "d").await, 5, "{routes}");
            t.abort();
        }
    }

    /// The dead letters of `dest`: why, and the request's bytes.
    async fn dead_raw(client: &Client, dest: &str) -> Vec<(String, Vec<u8>)> {
        use base64::Engine;
        let c = client.consumer_at(&dead_stream("acme", dest), Default::default());
        let mut c = c.with_hook(ExtentsReader::new(true));
        let b64 = base64::engine::general_purpose::STANDARD;
        (c.poll(1 << 20).await.unwrap().iter())
            .map(|e| {
                let j: serde_json::Value = serde_json::from_slice(&e.payload).unwrap();
                let req = b64.decode(j["request"].as_str().unwrap()).unwrap();
                (j["why"].as_str().unwrap().to_string(), req)
            })
            .collect()
    }

    /// Why: a route that hashes what its patterns match does so under the
    /// tenant's secret, read from the secrets file at the send; one missing from it holds the
    /// batch (no send spent), as a header's missing secret does.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_hash_s_key_is_the_prefix_s_secret_and_a_missing_one_holds() {
        let dir = tempfile::tempdir().unwrap();
        let (_node, client) = node(dir.path()).await;
        let (d, url) = destination(&[]).await;
        let secrets = dir.path().join("secrets.json");
        std::fs::write(&secrets, b"{}").unwrap();
        let mut w = worker(&client, "d", &url, Retry::default());
        w.secrets = Some(secrets.clone());
        w.routes = Arc::new(
            serde_json::from_value(serde_json::json!([{"to": ["d"],
            "redact": {"patterns": ["email"], "with": "hash", "key": "acme/h"}}]))
            .unwrap(),
        );
        let t = tokio::spawn(w.run());
        let kv = |v: &str| ("note".to_string(), leader0_otlp::Value::Str(v.into()));
        ingest(
            &client,
            &[Span {
                attributes: vec![kv("to a@b.io")],
                ..span(1)
            }],
        )
        .await;
        // (past the worker's first take of its lease, `lease_ttl`, and a send's time)
        tokio::time::sleep(FAST.lease_ttl * 3).await;
        assert_eq!(d.requests.load(Ordering::SeqCst), 0, "held");
        std::fs::write(&secrets, br#"{"acme/h": "k1"}"#).unwrap();
        until("sent", || d.spans().len() == 1).await;
        // (a batch of two: the secrets file read once for both)
        let two = [2, 3].map(|i| Span {
            attributes: vec![kv("to a@b.io")],
            ..span(i)
        });
        ingest(&client, &two).await;
        until("both", || d.spans().len() == 3).await;
        let got = d.took.lock().unwrap()[0].0[0].attributes[0].1.clone();
        let want = transform::apply(
            &transform::Plan {
                patterns: ["email".to_string()].into(),
                hash_key: Some("acme/h".into()),
                ..Default::default()
            },
            Some(b"k1"),
            Span {
                attributes: vec![kv("to a@b.io")],
                ..span(1)
            },
        );
        assert_eq!(got, want.attributes[0].1);
        assert!(
            matches!(&got, leader0_otlp::Value::Str(s) if s.starts_with("to [hash:")),
            "{got:?}"
        );
        t.abort();
    }

    /// Why (`hold`): a secret no header can carry (its file ends in a newline) is the operator's
    /// to fix, as a missing one is: no send went, and each batch was dead-lettered as though its
    /// destination had not answered. It holds the batch until the file is right.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_secret_no_header_carries_holds_the_batch_until_it_is_right() {
        let dir = tempfile::tempdir().unwrap();
        let (_node, client) = node(dir.path()).await;
        let (d, url) = destination(&[]).await;
        let secrets = dir.path().join("secrets.json");
        std::fs::write(&secrets, br#"{"acme/k": "key\n"}"#).unwrap();
        let retry = Retry {
            max_attempts: 1,
            ..Retry::default()
        };
        let mut w = worker(&client, "d", &url, retry);
        w.secrets = Some(secrets.clone());
        let team = ("x-team".to_string(), "${secret:acme/k}".to_string());
        w.cfg.headers = [team].into();
        let t = tokio::spawn(w.run());
        ingest(&client, &[span(1)]).await;
        tokio::time::sleep(FAST.lease_ttl * 3).await;
        assert!(dead_raw(&client, "d").await.is_empty(), "dead-lettered");
        std::fs::write(&secrets, br#"{"acme/k": "key"}"#).unwrap();
        until("sent", || d.spans().len() == 1).await;
        assert_eq!(d.took.lock().unwrap()[0].1["x-team"], "key");
        t.abort();
    }

    /// Why: a destination's answer is read so its connection is kept, and none of it is used. One
    /// that never ends must not be gathered in memory until the send's timeout: its status is
    /// the answer.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_answer_that_does_not_end_is_let_go_and_its_status_counts() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/v1/traces", l.local_addr().unwrap());
        let sent = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let count = sent.clone();
        tokio::spawn(async move {
            let (mut s, _) = l.accept().await.unwrap();
            let _ = s.read(&mut [0; 4096]).await.unwrap();
            let head = b"HTTP/1.1 200 OK\r\ncontent-length: 1000000000000\r\n\r\n";
            s.write_all(head).await.unwrap();
            while s.write_all(&[b'x'; 64 << 10]).await.is_ok() {
                count.fetch_add(64 << 10, Ordering::SeqCst);
            }
        });
        let dir = tempfile::tempdir().unwrap();
        let (_node, client) = node(dir.path()).await;
        let w = worker(&client, "d", &url, Retry::default());
        let t = leader0_client::now_ms();
        assert_eq!(w.post("k", b"", vec![]).await, Some(200));
        assert!(leader0_client::now_ms() - t < 5000);
        // (what the sockets' buffers took besides)
        let sent = sent.load(Ordering::SeqCst);
        assert!(sent < 32 << 20, "{sent} bytes of an answer read");
    }

    /// Why: whoever reaches the metrics' port and says nothing must not hold a connection of
    /// the gateway's for good.
    #[tokio::test(start_paused = true)]
    async fn a_metrics_connection_that_asks_nothing_is_closed() {
        use tokio::io::AsyncReadExt;
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let at = l.local_addr().unwrap();
        tokio::spawn(serve_metrics(l, Default::default()));
        let mut s = tokio::net::TcpStream::connect(at).await.unwrap();
        let ended = tokio::time::timeout(Duration::from_secs(60), s.read(&mut [0; 1024])).await;
        ended.expect("closed").unwrap();
    }

    /// Why (`lease`, `hold`, `NoDuplicateWithoutFault`): a destination slower
    /// than the lease's TTL (a request held past it, then 503s with backoff past it) is no
    /// fault of the worker's: its lease holds, so a second gateway's worker does not take the
    /// batch over and send it again from its first attempt (which kept the batch from ever
    /// reaching `max_attempts`); it is sent `max_attempts` times, once each, and dead-lettered.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_destination_slower_than_the_lease_does_not_lose_it() {
        let dir = tempfile::tempdir().unwrap();
        let (_node, client) = node(dir.path()).await;
        let (d, url) = destination(&[503, 503, 503, 503]).await;
        let retry = Retry {
            max_attempts: 4,
            max_backoff_ms: 900,
            timeout_ms: 5000,
        };
        let one = tokio::spawn(worker(&client, "d", &url, retry).run());
        let two = tokio::spawn(worker(&client, "d", &url, retry).run());
        d.stall.store(true, Ordering::SeqCst);
        ingest(&client, &[span(1)]).await;
        until("sent", || d.now.load(Ordering::SeqCst) == 1).await;
        tokio::time::sleep(FAST.lease_ttl * 2).await;
        d.stall.store(false, Ordering::SeqCst);
        until("each 503 sent", || d.script.lock().unwrap().is_empty()).await;
        let start = leader0_client::now_ms();
        while dead(&client, "d").await.is_empty() {
            assert!(leader0_client::now_ms() - start < 20_000, "no dead letter");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        ingest(&client, &[span(2)]).await;
        until("the next", || d.spans().len() == 1).await;
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(
            d.requests.load(Ordering::SeqCst),
            5,
            "4 sends of the first, 1 of the next"
        );
        assert_eq!(d.most.load(Ordering::SeqCst), 1, "one at a time");
        assert_eq!(dead(&client, "d").await.len(), 1);
        one.abort();
        two.abort();
    }

    /// Why (`lease`, `claim_once`, `NoDuplicateWithoutFault`): workers that find a lease free
    /// at the same moment (two gateways starting together) must not both take it: the second
    /// claim would fence the first mid-send, and both send the batch with no fault.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn workers_that_find_a_lease_free_together_do_not_both_take_it() {
        let dir = tempfile::tempdir().unwrap();
        let (_node, client) = node(dir.path()).await;
        // (a ttl no stalled heartbeat of a loaded runner outlasts: a lapse is another story)
        const SLOW: Timing = Timing {
            lease_ttl: Duration::from_secs(3),
            ..FAST
        };
        let take = |stream: String| {
            let client = client.clone();
            // (a claim no node answered in time ends a take: tried again, as `Worker::run`
            // does, so what finishes is a lease)
            tokio::spawn(async move {
                loop {
                    match Lease::take(&client, &stream, &SLOW).await {
                        Ok(lease) => return lease,
                        Err(_) => tokio::time::sleep(SLOW.renew).await,
                    }
                }
            })
        };
        let pairs: Vec<_> = (0..40)
            .map(|i| {
                let stream = lease_stream("acme", &format!("d{i}"), 0);
                [take(stream.clone()), take(stream)]
            })
            .collect();
        // (long enough for every take to see the holder's heartbeats and wait on)
        tokio::time::sleep(SLOW.lease_ttl * 3).await;
        for (i, pair) in pairs.into_iter().enumerate() {
            let (took, waits): (Vec<_>, Vec<_>) = pair.into_iter().partition(|t| t.is_finished());
            assert_eq!(took.len(), 1, "of stream {i}");
            waits.iter().for_each(|t| t.abort());
            // (and the other's claim, refused, fenced no one)
            for t in took {
                t.await.unwrap().held().await.unwrap();
            }
        }
    }

    /// Why (`look_past_delete` of `RouterLease`): a lease stream deleted once (a destination
    /// removed and named again) says only its delete to a look at epoch 1, not the fence above
    /// it: a worker that then watched a whole `lease_ttl` had its claim refused, and watched
    /// another. It looks again at the delete's epoch, and takes the lease after one; whoever
    /// holds it since the delete, looked at so, is not fenced.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_lease_whose_stream_was_deleted_is_taken_after_one_ttl() {
        let dir = tempfile::tempdir().unwrap();
        let (_node, client) = node(dir.path()).await;
        // (long, against a loaded machine: one is told from two by a whole ttl)
        const SLOW: Timing = Timing {
            lease_ttl: Duration::from_secs(4),
            ..FAST
        };
        let stream = lease_stream("acme", "d", 0);
        let mut old = client.own(&stream).await.unwrap();
        old.append(&[(1, b"")]).await.unwrap();
        client.delete_owned(&stream, old.epoch()).await.unwrap();
        // free since the delete; then lapsed under a holder above it
        for case in ["deleted", "held since"] {
            let start = leader0_gateway::clock::now();
            let lease = Lease::take(&client, &stream, &SLOW).await.unwrap();
            let took = leader0_gateway::clock::now() - start;
            assert!(took >= SLOW.lease_ttl, "{case}: {took:?}");
            assert!(took < SLOW.lease_ttl * 2, "{case}: {took:?}");
            lease.held().await.unwrap();
            // (another's look, while it is held, does not take it)
            let other = Lease::take(&client, &stream, &SLOW);
            assert!(tokio::time::timeout(SLOW.renew * 5, other).await.is_err());
            lease.held().await.unwrap();
        }
    }

    /// Why (`claim_once`): a claim no node answers says no fence, so it is the take's error
    /// (the worker starts again) and never an epoch to claim above.
    #[tokio::test]
    async fn a_claim_no_node_answers_is_an_error_not_a_fence() {
        let (_held, at) = leader0_node::test_util::reserve();
        let client = Client::connect(&[format!("tcp://{at}")], "tok").unwrap();
        let claimed = claim(&client, &lease_stream("acme", "d", 0), 1).await;
        assert!(claimed.is_err());
        assert!(look(&client, &lease_stream("acme", "d", 0)).await.is_err());
    }

    /// Why (`dead_letter_first`): a batch the destination refuses for its data (400) is
    /// dead-lettered with why, its request whole, and the next goes on; one it never takes is
    /// dead-lettered after `max_attempts` sends. Nothing is committed past before its dead
    /// letter is stored.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_refused_or_spent_batch_is_dead_lettered_and_the_next_goes_on() {
        let dir = tempfile::tempdir().unwrap();
        let (_node, client) = node(dir.path()).await;
        let (d, url) = destination(&[400, 500, 500, 200]).await;
        let retry = Retry {
            max_attempts: 2,
            max_backoff_ms: 20,
            timeout_ms: 2000,
        };
        let w = worker(&client, "d", &url, retry);
        let metrics = w.metrics.clone();
        let t = tokio::spawn(w.run());
        for i in 1..=3 {
            ingest(&client, &[span(i)]).await;
            let want = i as usize;
            until("each sent", || {
                d.requests.load(Ordering::SeqCst) >= [1, 3, 4][want - 1]
            })
            .await;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(d.spans(), ids(3..=3));
        let dead = dead(&client, "d").await;
        let why: Vec<&str> = dead.iter().map(|(w, _)| w.as_str()).collect();
        assert_eq!(why, ["refused: 400", "2 sends, the last answered 500"]);
        assert_eq!(dead[0].1, [span(1)]);
        assert_eq!(dead[1].1, [span(2)]);
        assert_eq!(committed_past(&client, "d").await, 3);
        let dead = r#"leader0_router_spans_total{prefix="acme",destination="d",outcome="dead_lettered"} 2"#;
        assert!(
            metrics.render().lines().any(|l| l == dead),
            "{}",
            metrics.render()
        );
        t.abort();
    }

    /// Why (`lease`, `NoDuplicateWithoutFault`, and the at-least-once of
    /// `MC_router_at_most_once`): two gateways' workers of one destination send one at a time
    /// and each span once; the one sending killed mid-send, the other takes its lease once it
    /// lapses and sends from the commit, so the span in flight is sent again (a fault's
    /// duplicate) and none is lost.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_worker_killed_mid_send_is_followed_by_another_from_the_commit() {
        let dir = tempfile::tempdir().unwrap();
        let (_node, client) = node(dir.path()).await;
        let (d, url) = destination(&[]).await;
        let retry = Retry::default();
        let one = tokio::spawn(worker(&client, "d", &url, retry).run());
        let two = tokio::spawn(worker(&client, "d", &url, retry).run());
        ingest(&client, &[span(1), span(2)]).await;
        until("taken", || d.spans().len() >= 2).await;
        assert_eq!(d.spans(), ids(1..=2), "each once: one worker sends");
        assert_eq!(d.most.load(Ordering::SeqCst), 1, "one send at a time");
        // one batch in flight, held; whichever worker sends it is killed (both, then the
        // other started again: a gateway restarted)
        d.stall.store(true, Ordering::SeqCst);
        ingest(&client, &[span(3)]).await;
        until("in flight", || d.now.load(Ordering::SeqCst) == 1).await;
        one.abort();
        two.abort();
        let three = tokio::spawn(worker(&client, "d", &url, retry).run());
        d.stall.store(false, Ordering::SeqCst);
        until("sent again", || d.spans().contains(&[3; 8])).await;
        ingest(&client, &[span(4)]).await;
        until("and on", || d.spans().contains(&[4; 8])).await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        // (the killed send's span once more if its request landed after its worker went)
        let threes = d.spans().iter().filter(|s| **s == [3; 8]).count();
        assert!((1..=2).contains(&threes), "{threes}");
        let mut got = d.spans();
        got.dedup();
        assert_eq!(got, ids(1..=4), "in order, no other span twice");
        assert_eq!(committed_past(&client, "d").await, 4);
        three.abort();
    }
}
