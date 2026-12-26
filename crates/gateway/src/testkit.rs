//! What the door's tests, and its products' in their own crates, build doors with: a node
//! alone, a door to it serving given products with a tenancy that counts what each tenant
//! used (`admit::testing::Counted`), and requests to it.
#![allow(clippy::unwrap_used)]

use crate::Config;
use crate::admit::{self, testing::Counted};
use crate::frames::Shared;
use crate::http::{Http, Key, Products, Tenant};
use anyhow::Result;
pub use leader0_testkit::{Node, node as one_node};
use leader0_wire::proto::{
    ControlResp, Hello, Kind, PEER_PROTOCOL, encode_append, parse_frame_ack,
};
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

/// A door to one node, changed by `change` before it listens.
pub async fn door(products: Products, change: impl FnOnce(&mut Http)) -> (SocketAddr, Node) {
    let node = one_node().start().await;
    let (http, at) = door_to(node.addr(), products, change).await;
    drop(http);
    (at, node)
}

/// What `node` answers another node of its cluster that asks it `q`: what only a peer may.
pub async fn as_peer(node: &Node, q: &leader0_wire::proto::Control) -> ControlResp {
    let t = std::time::Duration::from_secs(10);
    let peer = leader0_wire::transport::connect(&node.url().parse().unwrap(), t).await;
    let (peer, hello) = (
        peer.unwrap(),
        Hello {
            token: leader0_testkit::TOKEN.into(),
            node_id: Some(1),
            incarnation: None,
            protocol: Some(PEER_PROTOCOL),
        },
    );
    let hello = serde_json::to_vec(&hello).unwrap().into();
    peer.call(Kind::Hello, hello, t).await.unwrap();
    let q = serde_json::to_vec(q).unwrap().into();
    let said = peer.call(Kind::Control, q, t).await.unwrap();
    ControlResp::decode(&said.body).unwrap()
}

/// Has `node` store `batch` as it is, past any door: what a door's own client would not send.
pub async fn store(node: &Node, batch: &bytes::Bytes) {
    let (mesh, append) = (node.client(), encode_append(1, batch));
    let said = mesh.mesh().raw(0, Kind::Append, append).await.unwrap();
    let ack = parse_frame_ack(&said).unwrap();
    assert!(ack.is_success(), "{ack:?}");
}

/// The door's `i`th tenant of its config.
pub fn tenant_of(door: &Http, i: usize) -> Arc<Tenant> {
    door.tenants[i].clone()
}

/// The door's `i`th tenant, held to `held` instead (`Counted::quota`).
pub fn tenant_held(door: &Http, i: usize, held: Arc<dyn admit::Held>) -> Tenant {
    let t = &door.tenants[i];
    Tenant {
        cfg: t.cfg.clone(),
        held,
        key: None,
        expires_s: None,
        tails: t.tails.clone(),
    }
}

/// The door's `i`th tenant with a key no node takes (these nodes keep no control plane):
/// a revoked key's, from its next question on.
pub fn revoked(door: &Http, i: usize) -> Arc<Tenant> {
    let t = &door.tenants[i];
    Arc::new(Tenant {
        cfg: t.cfg.clone(),
        held: t.held.clone(),
        key: Some(Key::Token("pk_acme_k1_s3cret".into())),
        expires_s: None,
        tails: t.tails.clone(),
    })
}

/// The door's `i`th token from now on the tenant `revoked` says.
pub fn revoke(door: &mut Http, i: usize) {
    door.tenants[i] = revoked(door, i);
}

pub async fn door_to(
    node: SocketAddr,
    products: Products,
    change: impl FnOnce(&mut Http),
) -> (Arc<Http>, SocketAddr) {
    let (http, at, _) = door_counted(node, products, change).await;
    (http, at)
}

/// The door of `cfg`, with a tenancy for tests that counts what each tenant used
/// (`admit::testing::Counted`).
pub fn open_counted(cfg: &Config, products: Products) -> Result<(Arc<Http>, Arc<Counted>)> {
    let counted = Counted::new();
    let admit = counted.clone();
    let shared = Shared::open(cfg, move |_| admit as Arc<dyn admit::Admit>)?;
    Ok((Http::open_with(cfg, shared, products)?, counted))
}

/// As `door_to`, with the door's tenancy, which counts what each tenant used. Its node is given
/// 30 s to answer, not a gateway's 1.5 s: a slow runner's took longer, and what a test asked was
/// answered 503. A test of a node that does not answer gives its door a client of its own.
pub async fn door_counted(
    node: SocketAddr,
    products: Products,
    change: impl FnOnce(&mut Http),
) -> (Arc<Http>, SocketAddr, Arc<Counted>) {
    let config = format!(
        r#"{{"nodes": ["tcp://{node}"], "node_token": "tok", "inflight_bytes": 4294967295,
                "rpc_timeout_ms": 30000,
                "tokens": [{{"token": "acme", "prefixes": ["acme/"]}},
                           {{"token": "acme-reads", "prefixes": ["acme/"], "write": false}},
                           {{"token": "acme-team", "prefixes": ["acme/team/"]}},
                           {{"token": "bolt", "prefixes": ["bolt/"]}},
                           {{"token": "acme-client", "prefixes": ["acme/echo/tasks/"]}}]}}"#
    );
    let (mut http, counted) =
        open_counted(&serde_json::from_str(&config).unwrap(), products).unwrap();
    change(Arc::get_mut(&mut http).unwrap());
    let at = http.spawn_listener("127.0.0.1:0".parse().unwrap()).await;
    (http, at.unwrap(), counted)
}

/// As `ask`, with more of the head (`name: value\r\n` each).
pub async fn ask_with(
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

pub async fn relay(node: SocketAddr) -> (SocketAddr, tokio::task::JoinHandle<()>) {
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

/// A relay to `node` that keeps what it answers while `true` is sent on the channel: a node
/// that is slow to answer, for as long as a test looks at what waits for it.
pub async fn stalling(node: SocketAddr) -> (SocketAddr, tokio::sync::watch::Sender<bool>) {
    let relay = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let via = relay.local_addr().unwrap();
    let (stall, stalled) = tokio::sync::watch::channel(false);
    tokio::spawn(async move {
        while let Ok((from, _)) = relay.accept().await {
            let (mut asks, mut answers) = from.into_split();
            let (mut said, mut to) = TcpStream::connect(node).await.unwrap().into_split();
            tokio::spawn(async move { tokio::io::copy(&mut asks, &mut to).await });
            let mut stalled = stalled.clone();
            tokio::spawn(async move {
                let mut buf = vec![0; 64 << 10];
                while let Ok(n @ 1..) = said.read(&mut buf).await
                    && stalled.wait_for(|s| !s).await.is_ok()
                    && answers.write_all(&buf[..n]).await.is_ok()
                {}
            });
        }
    });
    (via, stall)
}

/// The bytes `meter` holds once they are `want`, or what it holds after 60 s (a slow runner's
/// node takes seconds to store what a request holds its room for).
pub async fn holds(meter: &leader0_wire::rpc::Meter, want: usize) -> usize {
    let end = crate::clock::now() + std::time::Duration::from_secs(60);
    while meter.held() != want && crate::clock::now() < end {
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    meter.held()
}

/// Why: the products' tests of what a request holds are only as good as this: it says what the
/// meter holds, once that is what the test waits for.
#[cfg(test)]
#[tokio::test]
async fn holds_waits_for_what_the_meter_holds() {
    let meter = leader0_wire::rpc::Meter::new(10);
    let held = meter.admit(4).await.unwrap();
    let from = crate::clock::now();
    assert_eq!(holds(&meter, 4).await, 4);
    let took = crate::clock::now() - from;
    assert!(took.as_secs() < 4, "at once");
    let later = tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        drop(held);
    });
    assert_eq!(holds(&meter, 0).await, 0);
    later.await.unwrap();
}
