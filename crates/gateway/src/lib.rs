//! The service's gateway: the one door a tenant reaches, in two forms from one config.
//!
//! - **Frames** (`listen_tcp`): the nodes' own protocol, for the SDK (`frames`).
//! - **Kafka** (`listen_kafka`, off unless given): Kafka clients, signed in over SASL/PLAIN
//!   with a tenant's token or key, each topic partition an owned stream under the tenant's
//!   first prefix (`kafka`: Core's experimental listener, `leader0_kafka`).
//! - **HTTP** (`listen_http`): for a client with no SDK (`curl`, a script, a page). A page
//!   of another origin calls it when `cors_origins` lists it (the door answers its preflight),
//!   and one with no token reads a stream through a share link (`share`), as `?share=`:
//!   `EventSource` sets no `Authorization`.
//!
//! The HTTP door is where the codec runs at the server. A client with no SDK sends each
//! request of its session whole; the gateway is the session's writer and stores what the
//! request adds (context extents, `leader0_client::Producer::set_extents`); a reader asks for
//! events and gets them whole again (`Consumer::set_extents`). The stored bytes are the same
//! as when the SDK encodes; what a client with no SDK does not get is the smaller upload.
//!
//! | Request | Does |
//! |---|---|
//! | `POST /v1/streams/{stream}/events` | Appends the body as one event; answers once it is stored. With `Content-Type: application/x-leader0-extents` and an `Idempotency-Key`, the body is an event the client encoded, stored once however often it is sent (`http`) |
//! | `POST /v1/streams/{stream}/claim` | Takes the stream over as its owner at a new epoch: `{epoch, next_seq, checkpoint, last_handoff}`; an append with `Leader0-Owner-Epoch` (and `Leader0-Expect-Seq`) is then that owner's (`http`, docs/FORKS.md) |
//! | `POST /v1/streams/{stream}/checkpoint`, `/handoff` | An owner's control event, as its append (`Leader0-Owner-Epoch`): its state (JSON), or `{to, note}`; the next claim is told the latest checkpoint, and a handoff left last (advisory) |
//! | `GET /v1/streams/{stream}/events?cursor=&max_bytes=` | The events after a position, whole, and the position after them. `from_time=` (microseconds since 1970) in place of `cursor`: from the first batch logged at or after it, as the SDKs' `Start::Time` |
//! | `GET /v1/streams/{stream}/tail?cursor=` | The same as server-sent events, then each new event as it is stored; `Last-Event-ID` is a position, and wins over `cursor` and `from_time=` |
//! | `GET`, `POST /v1/streams/{stream}/cursor?group=` | A reader group's committed position (`{cursor}`), and a commit of one: an agent's mailbox (`leader0_client_agents::agent`). Streams under `<tenant>/agents/` are raw, as the Rust SDK writes them (`http::raw_stream`; don't put encoded data there); `Leader0-Dedup-Id` on an append there is the event's dedup id |
//! | `GET /v1/streams/{stream}/digest` | The stream's history as a digest: `{digest, logs: [{writer, epoch, events, head}], cursor}`, a SHA-256 chain a writer log (`chain`, docs/DIGEST.md); `leader0 verify` checks one |
//! | `GET /v1/streams/{stream}/export?format=&from_ms=&to_ms=&cursor=` | The stream as rows for eval tools, JSON Lines, streamed: a row an event (`jsonl`) or a model call the proxy recorded (`calls`), to where the stream ended when the export began; `leader0 export` prints it (`export`) |
//! | `DELETE /v1/streams/{stream}` | Deletes the stream |
//! | `PUT`, `POST`, `GET`, `HEAD`, `DELETE /v1/stream/{name}` | The Durable Streams protocol, `{name}` under the tenant's first prefix (`durable`) |
//! | `GET /v1/streams?prefix=&after=&limit=` | The names of the streams under a prefix that hold something |
//! | `POST /v1/streams/{stream}/share?ttl_s=` | A read-only link to the stream, for a week at most: `{share, expires_s}`; `?share=` then reads, tails and digests exactly that stream with no token (`share`) |
//! | `GET /ui` | The viewer: one page that lists a tenant's streams, follows one live, and shares it; with no token |
//! | `OPTIONS` any path | A browser's preflight: 204 for a page of a `cors_origins` origin, with no token |
//! | `POST /v1/traces` | OTLP/HTTP spans (protobuf or JSON, gzip or not): each to its conversation's stream, or its trace's, under the tenant's first prefix, once however often it is sent, with every attribute, its events and links, and its messages; a prefix `router.prefixes` names, each also to its route stream `_route/<prefix><shard>` (`otlp`, docs/TRACE-ROUTER.md) |
//! | `POST /v1/logs` | OTLP/HTTP log records (protobuf or JSON, gzip or not): each in its conversation's stream if it names one, else its trace's, else its service's, with the trace and span ids that join it to its span, once however often it is sent (`otlp`, docs/OTLP.md) |
//! | `/v1/proxy/{upstream}/...` | Forwards the request to a model provider (`proxy_upstreams`) and streams its answer back, recording both in the stream `Leader0-Session` names; with `Leader0-Replay`, answers from a recording (`http::proxy`, docs/PROXY.md) |
//! | `POST /mcp` | The streams as MCP tools for agents, both the 2026-07-28 revision (stateless) and 2025-11-25 (`mcp`); `GET` and `DELETE` are 405 |
//! | `GET /health` | 200, with no token |
//!
//! `leader0` (`cli`) is the tenant's command for these requests.
//!
//! Every request but `/health` and the proxy's (whose `Authorization` is the provider's, and
//! which carry `Leader0-Key`) carries `Authorization: Bearer <token>`: a tenant's token,
//! checked with the nodes' own rule (`TokenConfig::reads`, `writes`).

#![forbid(unsafe_code)]
pub mod admit;
pub mod agui;
pub mod chain;
pub use leader0_wire::clock;
pub mod conn;
pub mod export;
pub mod frames;
pub mod http;
pub mod kafka;
pub mod lru;
#[cfg(test)]
mod model_tokens;
pub mod share;
#[cfg(any(test, feature = "testkit"))]
pub mod testkit;

use std::sync::Arc;

use anyhow::{Context, Result};
use frames::Gateway;
use leader0_wire::serve::{TlsConfig, TokenConfig};
use serde::{Deserialize, Serialize};
use std::net::SocketAddr;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// Where the SDK connects (the nodes' frames). At least one of the two doors.
    #[serde(default)]
    pub listen_tcp: Option<SocketAddr>,
    /// Where clients with no SDK connect (HTTP/1.1).
    #[serde(default)]
    pub listen_http: Option<SocketAddr>,
    /// Where Kafka clients connect (`kafka`): experimental, off unless given. A client signs in
    /// over SASL/PLAIN with a tenant's token or key as its password, and is asked again before
    /// each request: a revoked key's connection closes at its next.
    #[serde(default)]
    pub listen_kafka: Option<SocketAddr>,
    /// The `host:port` the Kafka door tells its clients to connect to: a load balancer's or a
    /// DNS name's. None: the address it listens on.
    #[serde(default)]
    pub kafka_advertised_addr: Option<String>,
    /// The gateway's certificate and key, for both doors; `ca`: the CAs the nodes'
    /// certificates are checked against. Without it the doors listen in the clear, which is
    /// for tests and for a TLS terminator in front of them.
    #[serde(default)]
    pub tls: Option<TlsConfig>,
    /// The cluster's nodes, and the token the gateway is to them: a client token that reaches
    /// every tenant's streams (the nodes' unscoped token, or a scoped one over the tenants'
    /// prefixes).
    pub nodes: Vec<String>,
    pub node_token: String,
    /// Each tenant's requests reach the nodes with the token or key the tenant presented, not
    /// `node_token`: the nodes then check, count and limit each tenant themselves (its token's
    /// prefixes and `append_bytes_per_s` in the nodes' config), one count however many
    /// gateways it comes through. The gateway's own writes (the usage ledger, a stream it
    /// writes for a tenant outside its prefixes) stay on `node_token`, and so does a product's
    /// request sent with the door's own client (`http::Http::client`) rather than on a tenant's
    /// behalf (`Http::read_as`, `append_as`, `claim_as`, ...). Not with `listen_kafka`, whose
    /// door reaches the nodes with `node_token` alone. Off by default.
    #[serde(default)]
    pub forward_tokens: bool,
    /// The tokens the gateway's own jobs reach the nodes with, each `node_token` unless given:
    /// one scoped on the nodes to what its job needs.
    #[serde(default)]
    pub node_tokens: NodeTokens,
    /// The tenants: a token each, the stream prefixes it reaches, to read, write or both.
    pub tokens: Vec<TokenConfig>,
    /// Bytes of requests each door holds at once.
    #[serde(default = "inflight_bytes")]
    pub inflight_bytes: usize,
    /// How long the gateway waits for a node's answer, and a request's bytes at 4 MB/s on top
    /// (`rpc::deadline`).
    #[serde(default = "rpc_timeout_ms")]
    pub rpc_timeout_ms: u64,
    /// Connections the frames door serves at once (`frames::MAX_CONNS`): past it a connection
    /// waits to be accepted.
    #[serde(default = "max_conns")]
    pub max_conns: usize,
    /// Live feeds a tenant's token has open at once at the frames door, over all its
    /// connections (`frames::TENANT_FEEDS`): each is a connection of the gateway's to a node.
    #[serde(default = "tenant_feeds")]
    pub tenant_feeds: usize,
    /// How long the HTTP door tries an append on the nodes before it answers 503 with the
    /// outcome unknown.
    #[serde(default = "append_deadline_ms")]
    pub append_deadline_ms: u64,
    /// How long the HTTP door waits for an append's body once it has its head, and for room
    /// for it among the requests it holds (`inflight_bytes`), before it answers 408 or 503:
    /// a client that says a length and sends nothing holds that room no longer.
    #[serde(default = "body_timeout_ms")]
    pub body_timeout_ms: u64,
    /// How long an HTTP tail lasts before it ends, whole: its client comes back with its last
    /// id (`Last-Event-ID`; an `EventSource` does by itself) and goes on from there. A tail
    /// that is held, read or not, gives its place back at the latest then. 0: tails last.
    #[serde(default = "tail_max_ms")]
    pub tail_max_ms: u64,
    /// How long the HTTP door waits for a client to take any of an answer's bytes (a tail, an
    /// export, an SSE feed, a proxied answer, any) before it drops the connection: a client
    /// that reads nothing gives back its connection and its tail's place.
    #[serde(default = "write_timeout_ms")]
    pub write_timeout_ms: u64,
    /// How often the gateway writes each tenant's usage to its ledger, and how
    /// often it samples what the tenant stores from the nodes.
    #[serde(default = "usage_interval_ms")]
    pub usage_interval_ms: u64,
    #[serde(default = "stored_interval_ms")]
    pub stored_interval_ms: u64,
    /// Sessions the HTTP door keeps a writer for at once (each holds its stream's arena:
    /// about its distinct bytes); the one idle longest goes first.
    #[serde(default = "open_streams")]
    pub open_streams: usize,
    /// Bytes the HTTP door's writers hold together (their arenas and last events, up to
    /// about 100 MiB for one session of large incompressible requests): past it the writers
    /// idle longest go, as past `open_streams`. A session whose writer went stores its
    /// context again with its next request.
    #[serde(default = "writers_bytes")]
    pub writers_bytes: usize,
    /// A writer idle this long lets go of its arena (`Producer::park`): its session's next
    /// request stores its context again.
    #[serde(default = "writer_idle_ms")]
    pub writer_idle_ms: u64,
    /// The key the HTTP door signs share links with (`share`), at least 32 bytes. None: it
    /// gives none and takes none. A new one revokes every link given. Every gateway behind
    /// one load balancer needs the same one: a link one gave is checked by any.
    #[serde(default)]
    pub share_secret: Option<String>,
    /// The model providers the HTTP door's proxy forwards to (`/v1/proxy/{name}/...`), by
    /// name: their base URLs. By default Anthropic's and OpenAI's.
    #[serde(default = "proxy_upstreams")]
    pub proxy_upstreams: std::collections::BTreeMap<String, String>,
    /// The origins a browser's page may call the HTTP door from (CORS: its preflight is
    /// answered, its answers carry the origin), or `*` among them for any page (the viewer).
    /// Empty: no page of another origin. `leader0-gateway-community dev` sets `*` on a loopback
    /// address alone.
    /// `POST /mcp` serves a request that says an `Origin` only if it is one of these by
    /// name (`mcp`): `*` does not admit one there, where a page that reached a local door by
    /// DNS rebinding would call an agent's tools. An agent sends none.
    #[serde(default)]
    pub cors_origins: Vec<String>,
    /// The URL clients reach the HTTP door at (`https://gateway.example.com`), as A2A agent
    /// cards name it. None: a card names the request's Host (a host and a port alone), with
    /// the scheme the door listens with; a gateway behind a TLS terminator or a proxy that
    /// rewrites the Host is given this.
    #[serde(default)]
    pub public_url: Option<String>,
    /// The agent trace router (docs/TRACE-ROUTER.md): its section as the router reads it. The
    /// OTLP door tees each span under a prefix it names to that prefix's route streams
    /// (`leader0_otlp::Route`).
    #[serde(default)]
    pub router: Option<serde_json::Value>,
}

/// `Config::node_tokens`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NodeTokens {
    /// The client a gateway gives the agent trace router (`frames::Shared::router`): it reads
    /// the route streams and writes its own.
    #[serde(default)]
    pub router: Option<String>,
    /// Share links' reads (`share`): a link presents no token of its own.
    #[serde(default)]
    pub shares: Option<String>,
    /// The client a gateway gives the MCP tasks' re-driver (`frames::Shared::redrive`): it
    /// claims and drives again a task whose driver went.
    #[serde(default)]
    pub redrive: Option<String>,
}

fn proxy_upstreams() -> std::collections::BTreeMap<String, String> {
    [
        ("anthropic", "https://api.anthropic.com"),
        ("openai", "https://api.openai.com"),
    ]
    .map(|(k, v)| (k.to_string(), v.to_string()))
    .into()
}

fn max_conns() -> usize {
    frames::MAX_CONNS
}

fn tenant_feeds() -> usize {
    frames::TENANT_FEEDS
}

fn inflight_bytes() -> usize {
    256 << 20
}

pub(crate) fn usage_interval_ms() -> u64 {
    60_000
}

pub(crate) fn stored_interval_ms() -> u64 {
    3_600_000
}

fn append_deadline_ms() -> u64 {
    30_000
}

fn body_timeout_ms() -> u64 {
    30_000
}

fn tail_max_ms() -> u64 {
    3_600_000
}

fn write_timeout_ms() -> u64 {
    30_000
}

fn rpc_timeout_ms() -> u64 {
    1500
}

fn open_streams() -> usize {
    10_000
}

fn writers_bytes() -> usize {
    1 << 30
}

fn writer_idle_ms() -> u64 {
    300_000
}

/// The doors `cfg` opens, and where each listens.
pub struct Doors {
    pub frames: Option<SocketAddr>,
    pub http: Option<SocketAddr>,
    pub kafka: Option<SocketAddr>,
}

/// The HTTP door, the frames door and what they share (`doors`).
pub type Opened = (
    Option<Arc<http::Http>>,
    Option<Arc<Gateway>>,
    frames::Shared,
);

/// What makes a gateway's tenancy (`admit::Admit`) of the nodes' client.
pub type MakeAdmit = fn(&leader0_client::Client) -> Arc<dyn admit::Admit>;

/// A door that serves no product above its own routes (its own tests'; a gateway's binary
/// gives its products, leader0-gateway-community's `PRODUCTS`).
pub const NO_PRODUCTS: http::Products = |_| Ok(vec![]);

/// The tenancy of a gateway this crate opens: the operator's tokens alone (`admit::Operator`;
/// a gateway with its own admission makes its own).
pub const DEFAULT_ADMIT: MakeAdmit = |_| Arc::new(admit::Operator);

/// The doors of `cfg` that listen and what they share (`frames::Shared`, which checks the
/// config's tokens), with the tenancy `make` makes, not yet listening.
pub fn doors(cfg: &Config, make: MakeAdmit, products: http::Products) -> Result<Opened> {
    anyhow::ensure!(
        cfg.listen_tcp.is_some() || cfg.listen_http.is_some() || cfg.listen_kafka.is_some(),
        "the gateway listens nowhere: give listen_tcp, listen_http, listen_kafka or more"
    );
    if let Some(ca) = cfg.tls.as_ref().and_then(|t| t.ca.as_ref()) {
        leader0_wire::transport::trust(ca)?;
    }
    anyhow::ensure!(
        !(cfg.forward_tokens && cfg.listen_kafka.is_some()),
        "forward_tokens: the Kafka door reaches the nodes with node_token alone: \
         give listen_kafka or forward_tokens, not both"
    );
    leader0_wire::serve::warn_unbounded(&cfg.tokens);
    // a tenant's ledger, its rate and the keys are the gateway's, one each whichever doors
    // listen (`Shared`)
    let shared = frames::Shared::open(cfg, make).context("config")?;
    let door = (cfg.listen_http.is_some())
        .then(|| http::Http::open_with(cfg, shared.clone(), products))
        .transpose()?;
    let gw = (cfg.listen_tcp.is_some()).then(|| Gateway::open_with(cfg.clone(), shared.clone()));
    Ok((door, gw, shared))
}

/// Opens the doors `cfg` names, with this crate's tenancy (`DEFAULT_ADMIT`).
pub async fn open(cfg: Config, products: http::Products) -> Result<Doors> {
    open_with(cfg, DEFAULT_ADMIT, products).await
}

/// A door's socket, bound, and its TLS prepared, not yet served (`Gateway::bind`, `Http::bind`).
pub(crate) struct Bound {
    l: tokio::net::TcpListener,
    at: SocketAddr,
    tls: Option<tokio_rustls::TlsAcceptor>,
}

/// Opens the doors `cfg` names, with the tenancy `make` makes. Every socket is bound and every
/// TLS prepared before a task is spawned (a door's, the tenancy's meter): an error drops what
/// was bound, and starts nothing.
pub async fn open_with(cfg: Config, make: MakeAdmit, products: http::Products) -> Result<Doors> {
    let (door, gw, shared) = doors(&cfg, make, products)?;
    let frames = match (cfg.listen_tcp, &gw) {
        (Some(at), Some(gw)) => Some(gw.bind(at).await?),
        _ => None,
    };
    let http = match (cfg.listen_http, &door) {
        (Some(at), Some(door)) => Some(door.bind(at).await?),
        _ => None,
    };
    // (the Kafka listener binds and serves at once: last, so an error before it starts nothing)
    let kafka = match cfg.listen_kafka {
        Some(at) => Some(kafka_door(&cfg, at, shared.clone()).await?),
        None => None,
    };
    shared.admit.spawn(&cfg);
    Ok(Doors {
        frames: gw.zip(frames).map(|(gw, b)| gw.listen(b)),
        http: door.zip(http).map(|(door, b)| door.listen(b)),
        kafka,
    })
}

/// The Kafka door at `at`, listening, with the gateway's tenancy (`kafka::TenantAdmission`).
async fn kafka_door(cfg: &Config, at: SocketAddr, shared: frames::Shared) -> Result<SocketAddr> {
    // (Core's config, the gateway's settings in it; its `token` and `prefix` are Core's own
    // admission's, which this one is in place of)
    let k = serde_json::json!({
        "listen": at, "advertised_addr": cfg.kafka_advertised_addr, "tls": cfg.tls,
        "nodes": cfg.nodes, "node_token": cfg.node_token, "token": "", "prefix": "",
        "inflight_bytes": cfg.inflight_bytes, "rpc_timeout_ms": cfg.rpc_timeout_ms,
    });
    let k: leader0_kafka::Config = serde_json::from_value(k)?;
    let door = leader0_kafka::Door::open(k, kafka::TenantAdmission { shared })?;
    Ok(door.spawn().await?.kafka)
}

#[cfg(test)]
mod model {
    /// Why: a gateway listens on the doors its config names and on no other, each where it
    /// is told (port 0: one of the system's).
    #[tokio::test]
    async fn a_gateway_opens_the_doors_its_config_names_and_no_other() {
        let at = || serde_json::json!("127.0.0.1:0");
        let doors = [
            (true, false, false),
            (false, true, false),
            (true, true, false),
        ];
        for (tcp, http, kafka) in doors.into_iter().chain([(false, false, true)]) {
            let cfg = serde_json::json!({
                "listen_tcp": tcp.then(at), "listen_http": http.then(at),
                "listen_kafka": kafka.then(at),
                "nodes": ["tcp://127.0.0.1:1"], "node_token": "tok",
                "tokens": [{"token": "acme", "prefixes": ["acme/"]}],
            });
            let doors = super::open(serde_json::from_value(cfg).unwrap(), super::NO_PRODUCTS)
                .await
                .unwrap();
            let open = |d: Option<std::net::SocketAddr>| d.is_some_and(|a| a.port() != 0);
            let got = (open(doors.frames), open(doors.http), open(doors.kafka));
            assert_eq!(got, (tcp, http, kafka));
            if let Some(at) = doors.kafka {
                use tokio::io::{AsyncReadExt, AsyncWriteExt};
                // the Kafka door answers a client's first request (ApiVersions v0, id 7)
                let mut s = tokio::net::TcpStream::connect(at).await.unwrap();
                let req = [0, 18, 0, 0, 0, 0, 0, 7, 0xff, 0xff];
                s.write_all(&[&10i32.to_be_bytes()[..], &req].concat())
                    .await
                    .unwrap();
                let mut head = [0u8; 8];
                s.read_exact(&mut head).await.unwrap();
                assert_eq!(head[4..], 7i32.to_be_bytes(), "the answer's correlation id");
            }
        }
    }

    /// Why: a gateway that fails to start left its first door's listener task holding its socket,
    /// so an in-process retry met `AddrInUse` on the address that was free, even after the
    /// operator freed the one that was not. The sockets are bound before any task is spawned, so an error drops them.
    #[tokio::test]
    async fn a_gateway_whose_startup_fails_gives_back_the_address_it_bound() {
        let free = || {
            let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            l.local_addr().unwrap()
        };
        let frames = free();
        let taken = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let cfg = serde_json::json!({
            "listen_tcp": frames, "listen_http": taken.local_addr().unwrap(),
            "nodes": ["tcp://127.0.0.1:1"], "node_token": "tok",
            "tokens": [{"token": "acme", "prefixes": ["acme/"]}],
        });
        let cfg: super::Config = serde_json::from_value(cfg).unwrap();
        assert!(super::open(cfg, super::NO_PRODUCTS).await.is_err());
        // (the listener task, were there one, gets to run)
        tokio::task::yield_now().await;
        tokio::net::TcpListener::bind(frames)
            .await
            .expect("the frames door's address is free again");
    }

    /// Why: the gateway this crate opens is the Community one (`admit::Operator`): a token's
    /// rate refuses it, naming a gateway with its own admission, and its usage route says the ledger is
    /// that gateway's, not an empty usage.
    #[tokio::test]
    async fn the_gateway_this_crate_opens_is_the_operator_s() {
        let cfg = |token: serde_json::Value| {
            serde_json::from_value(serde_json::json!({
                "listen_http": "127.0.0.1:0", "nodes": ["tcp://127.0.0.1:1"],
                "node_token": "tok", "tokens": [token],
            }))
            .unwrap()
        };
        let rated = serde_json::json!({"token": "acme", "prefixes": ["acme/"],
            "append_bytes_per_s": 1000});
        let e = super::open(cfg(rated), super::NO_PRODUCTS)
            .await
            .map(|_| ())
            .unwrap_err();
        assert!(format!("{e:#}").contains("own admission"), "{e:#}");
        let token = serde_json::json!({"token": "acme", "prefixes": ["acme/"]});
        let at = super::open(cfg(token), super::NO_PRODUCTS)
            .await
            .unwrap()
            .http
            .unwrap();
        let mut s = tokio::net::TcpStream::connect(at).await.unwrap();
        let ask =
            "GET /v1/usage HTTP/1.1\r\nauthorization: Bearer acme\r\nconnection: close\r\n\r\n";
        tokio::io::AsyncWriteExt::write_all(&mut s, ask.as_bytes())
            .await
            .unwrap();
        let mut got = String::new();
        tokio::io::AsyncReadExt::read_to_string(&mut s, &mut got)
            .await
            .unwrap();
        assert!(
            got.starts_with("HTTP/1.1 404") && got.contains("own admission"),
            "{got}"
        );
    }

    /// Why: a client that takes nothing is dropped after `write_timeout_ms`, 30 s unless the
    /// config says otherwise: long for a reader on a slow link, short enough that one that
    /// reads nothing gives its place back.
    #[test]
    fn a_config_that_names_no_write_timeout_drops_a_stalled_client_after_30_s() {
        let cfg = serde_json::json!({"nodes": [], "node_token": "t", "tokens": []});
        let cfg: super::Config = serde_json::from_value(cfg).unwrap();
        assert_eq!(cfg.write_timeout_ms, 30_000);
    }

    /// Why: an HTTP-only gateway builds no frames door it would not listen with, and still
    /// refuses a config that would not confine a tenant: the tokens are checked once, for
    /// both doors (`frames::Shared::open`).
    #[test]
    fn an_http_only_gateway_checks_its_tokens_without_a_frames_door() {
        let cfg = |tokens| {
            let cfg = serde_json::json!({
                "listen_http": "127.0.0.1:0", "nodes": ["tcp://127.0.0.1:1"],
                "node_token": "tok", "tokens": tokens,
            });
            serde_json::from_value(cfg).unwrap()
        };
        let one = serde_json::json!([{"token": "acme", "prefixes": ["acme/"]}]);
        let (http, frames, _) =
            super::doors(&cfg(one), super::DEFAULT_ADMIT, super::NO_PRODUCTS).unwrap();
        assert!(http.is_some() && frames.is_none(), "no frames door");
        let twice = serde_json::json!([{"token": "acme", "prefixes": ["acme/"]},
                                       {"token": "acme", "prefixes": ["bolt/"]}]);
        let e = super::doors(&cfg(twice), super::DEFAULT_ADMIT, super::NO_PRODUCTS)
            .map(|_| ())
            .unwrap_err();
        assert!(format!("{e:#}").contains("given twice"), "{e:#}");
    }
}
