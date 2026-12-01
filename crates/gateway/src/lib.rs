//! The service's gateway (docs/SERVICE-PLAN.md, D2; stages 4 and 5): the one door a tenant
//! reaches, in two forms from one config.
//!
//! - **Frames** (`listen_tcp`): the nodes' own protocol, for the SDK (`frames`).
//! - **HTTP** (`listen_http`): for a client with no SDK (`curl`, a script). This crate.
//!   Not a browser's page as it is: the token is read from `Authorization` alone, which
//!   `EventSource` cannot set, and the door answers no CORS preflight.
//!
//! The HTTP door is where the codec runs at the server. A client with no SDK sends each
//! request of its session whole; the gateway is the session's writer and stores what the
//! request adds (context extents, `precog_client::Producer::set_extents`); a reader asks for
//! events and gets them whole again (`Consumer::set_extents`). The stored bytes are the same
//! as when the SDK encodes; what a client with no SDK does not get is the smaller upload.
//!
//! | Request | Does |
//! |---|---|
//! | `POST /v1/streams/{stream}/events` | Appends the body as one event; answers once it is on two nodes. With `Content-Type: application/x-precog-extents` and an `Idempotency-Key`, the body is an event the client encoded, stored once however often it is sent (`http`) |
//! | `POST /v1/streams/{stream}/claim` | Takes the stream over as its owner at a new epoch: `{epoch, next_seq}`; an append with `Precog-Owner-Epoch` (and `Precog-Expect-Seq`) is then that owner's (`http`, docs/OWNED-AND-FORKS.md) |
//! | `GET /v1/streams/{stream}/events?cursor=&max_bytes=` | The events after a position, whole, and the position after them |
//! | `GET /v1/streams/{stream}/tail?cursor=` | The same as server-sent events, then each new event as it is stored; `Last-Event-ID` is a position |
//! | `DELETE /v1/streams/{stream}` | Deletes the stream |
//! | `GET /v1/streams?prefix=&after=&limit=` | The names of the streams under a prefix that hold something |
//! | `GET /health` | 200, with no token |
//!
//! `precog` (`cli`) is the tenant's command for these requests.
//!
//! Every request but `/health` carries `Authorization: Bearer <token>`: a tenant's token,
//! checked with the nodes' own rule (`TokenConfig::reads`, `writes`).

#![forbid(unsafe_code)]
pub mod cli;
mod clock;
pub mod frames;
pub mod http;
pub mod usage;

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use frames::Gateway;
use precog_node::node::{TlsConfig, TokenConfig};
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
    /// How often the HTTP door writes each tenant's usage to its ledger (`usage`), and how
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

fn usage_interval_ms() -> u64 {
    60_000
}

fn stored_interval_ms() -> u64 {
    3_600_000
}

fn append_deadline_ms() -> u64 {
    30_000
}

fn body_timeout_ms() -> u64 {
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
}

/// Opens the doors `cfg` names. The config is checked once, by the frames door's rule
/// (`Gateway::open`), whichever doors are open.
pub async fn open(cfg: Config) -> Result<Doors> {
    anyhow::ensure!(
        cfg.listen_tcp.is_some() || cfg.listen_http.is_some(),
        "the gateway listens nowhere: give listen_tcp, listen_http or both"
    );
    if let Some(ca) = cfg.tls.as_ref().and_then(|t| t.ca.as_ref()) {
        precog_node::transport::trust(ca)?;
    }
    // the usage of both doors goes to the ledgers the HTTP door keeps and writes, one a
    // tenant, whichever doors listen; and a tenant's rate and the keys are the HTTP door's
    // too (`Shared`)
    let door = http::Http::open(&cfg)?;
    let ledgers: Arc<dyn frames::Ledgers> = door.clone();
    let gw =
        Gateway::open_with(cfg.clone(), Some(ledgers), door.shared.clone()).context("config")?;
    door.spawn_meter(
        Duration::from_millis(cfg.usage_interval_ms.max(1)),
        Duration::from_millis(cfg.stored_interval_ms),
    );
    let frames = match cfg.listen_tcp {
        Some(at) => Some(gw.spawn_listener(at).await?),
        None => None,
    };
    let http = match cfg.listen_http {
        Some(at) => Some(door.spawn_listener(at).await?),
        None => None,
    };
    Ok(Doors { frames, http })
}
