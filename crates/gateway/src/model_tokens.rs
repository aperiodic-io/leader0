//! What the nodes see of a gateway's requests: the token each connection presents
//! (`Config::forward_tokens`, `Config::node_tokens`), against a real node behind a relay that
//! keeps the token of each connection's hello.
#![allow(clippy::unwrap_used)]

use crate::testkit::{ask_with, one_node};
use crate::{Config, DEFAULT_ADMIT, NO_PRODUCTS};
use bytes::BytesMut;
use leader0_wire::proto::Hello;
use parking_lot::Mutex;
use serde_json::{Value, json};
use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};

/// The tokens the node behind the relay was presented, one a connection.
type Seen = Arc<Mutex<BTreeSet<String>>>;

/// A relay to `node`, as a gateway's `nodes` names it, and the tokens its connections' hellos
/// presented.
async fn seen_by(node: SocketAddr) -> (String, Seen) {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let at = format!("tcp://{}", l.local_addr().unwrap());
    let seen = Seen::default();
    let keep = seen.clone();
    tokio::spawn(async move {
        while let Ok((mut from, _)) = l.accept().await {
            let seen = keep.clone();
            tokio::spawn(async move {
                let mut buf = BytesMut::new();
                let read = leader0_wire::rpc::read_frame(&mut from, &mut buf).await;
                let Ok(Some(hello)) = read else { return };
                let h: Hello = serde_json::from_slice(&hello.body).unwrap();
                seen.lock().insert(h.token);
                let mut to = TcpStream::connect(node).await.unwrap();
                let mut out = BytesMut::new();
                hello.encode_into(&mut out);
                out.extend_from_slice(&buf);
                to.write_all(&out).await.unwrap();
                let _ = tokio::io::copy_bidirectional(&mut from, &mut to).await;
            });
        }
    });
    (at, seen)
}

fn set(tokens: &[&str]) -> BTreeSet<String> {
    tokens.iter().map(|t| t.to_string()).collect()
}

/// A gateway's config of both doors, to `nodes`, its tenants `acme` and `bolt`, and `more`.
fn config(nodes: &str, more: Value) -> Config {
    let mut cfg = json!({
        "listen_tcp": "127.0.0.1:0", "listen_http": "127.0.0.1:0",
        "nodes": [nodes], "node_token": "tok",
        "share_secret": "s".repeat(crate::http::MIN_SHARE_SECRET),
        "tokens": [{"token": "acme", "prefixes": ["acme/"]},
                   {"token": "bolt", "prefixes": ["bolt/"]}],
    });
    for (k, v) in more.as_object().unwrap() {
        cfg[k] = v.clone();
    }
    serde_json::from_value(cfg).unwrap()
}

/// A node of its own token (`tok`, every stream), the tenants' (`acme`'s to `acme`), and the
/// jobs'.
async fn node(acme: &str) -> crate::testkit::Node {
    let tokens = json!([{"token": "acme", "prefixes": [acme]},
           {"token": "bolt", "prefixes": ["bolt/"]},
           {"token": "shares", "prefixes": ["acme/public/"], "write": false},
           {"token": "router", "prefixes": ["_route/"]},
           {"token": "redrive", "prefixes": ["acme/"]}]);
    let node = one_node().set("tokens", tokens).set("peer_token", "peers");
    node.start().await
}

/// One event appended over HTTP as `token`: the status.
async fn post(at: SocketAddr, token: &str, stream: &str) -> u16 {
    let path = format!("/v1/streams/{stream}/events");
    ask_with(at, "POST", &path, token, "", b"one").await.0
}

/// Why: with `forward_tokens` the nodes see each tenant's own token, through either door,
/// so they check, count and limit each tenant themselves; without it they see the gateway's
/// alone, as before.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn with_forward_tokens_the_nodes_see_each_tenant_s_own_token_and_without_the_gateway_s() {
    for forward in [false, true] {
        let node = node("acme/").await;
        let (nodes, seen) = seen_by(node.addr()).await;
        let cfg = config(&nodes, json!({"forward_tokens": forward}));
        let doors = crate::open(cfg, NO_PRODUCTS).await.unwrap();
        let http = doors.http.unwrap();
        assert_eq!(post(http, "acme", "acme/s").await, 200);
        assert_eq!(post(http, "bolt", "bolt/s").await, 200);
        let (status, read) =
            ask_with(http, "GET", "/v1/streams/acme/s/events", "acme", "", b"").await;
        assert_eq!(
            (status, read["events"].as_array().map(Vec::len)),
            (200, Some(1))
        );
        // the SDK through the frames door
        let frames = format!("tcp://{}", doors.frames.unwrap());
        let sdk = leader0_client::Client::connect(&[frames], "acme").unwrap();
        let mut p = sdk.producer("acme/f", "w");
        p.send(0, b"", b"two");
        p.sync().await.unwrap();
        assert_eq!(sdk.streams("acme/").await.unwrap(), ["acme/f", "acme/s"]);
        let want = match forward {
            true => set(&["acme", "bolt"]),
            false => set(&["tok"]),
        };
        assert_eq!(*seen.lock(), want, "forward_tokens {forward}");
    }
}

/// Why (hostile): a tenant whose token the nodes scope tighter than the gateway does is
/// held to the nodes' scope once the gateway forwards its token: the nodes, not the
/// gateway alone, keep it to its streams.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_forwarded_token_reaches_only_what_the_nodes_let_it() {
    for forward in [false, true] {
        let node = node("acme/a/").await;
        let cfg = config(&node.url(), json!({"forward_tokens": forward}));
        let http = crate::open(cfg, NO_PRODUCTS).await.unwrap().http.unwrap();
        assert_eq!(post(http, "acme", "acme/a/s").await, 200);
        let other = post(http, "acme", "acme/b/s").await;
        assert_eq!(other == 200, !forward, "acme/b/s: {other}");
    }
}

/// Why: each of the gateway's jobs reaches the nodes with its own token (`node_tokens`), so
/// an operator scopes each on the nodes to what the job needs; one the config leaves out is
/// `node_token`. Hostile: the share links' token, scoped to the streams tenants share, reads
/// nothing else through any link, and writes nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn each_job_reaches_the_nodes_with_its_own_token() {
    let node = node("acme/").await;
    let (nodes, seen) = seen_by(node.addr()).await;
    let jobs = json!({"router": "router", "shares": "shares", "redrive": "redrive"});
    let cfg = config(&nodes, json!({"node_tokens": jobs}));
    let (http, _, shared) = crate::doors(&cfg, DEFAULT_ADMIT, NO_PRODUCTS).unwrap();
    let at = http
        .unwrap()
        .spawn_listener(cfg.listen_http.unwrap())
        .await
        .unwrap();
    assert_eq!(post(at, "acme", "acme/public/p").await, 200);
    assert_eq!(post(at, "acme", "acme/q").await, 200);
    let link = async |stream: &str| {
        let path = format!("/v1/streams/{stream}/share");
        let (status, said) = ask_with(at, "POST", &path, "acme", "", b"").await;
        assert_eq!(status, 200, "{said}");
        let path = format!(
            "/v1/streams/{stream}/events?share={}",
            said["share"].as_str().unwrap()
        );
        ask_with(at, "GET", &path, "", "", b"").await
    };
    let (status, read) = link("acme/public/p").await;
    assert_eq!(
        (status, read["events"].as_array().map(Vec::len)),
        (200, Some(1))
    );
    let (status, said) = link("acme/q").await;
    assert_eq!(
        status, 502,
        "a link outside the share token's scope: {said}"
    );
    let mut p = shared.shares.producer("acme/public/p", "w");
    p.send(0, b"", b"written");
    assert!(p.sync().await.is_err(), "the share links' token wrote");
    assert_eq!(
        shared.router.streams("_route/").await.unwrap(),
        Vec::<String>::new()
    );
    let mut acme = shared.redrive.streams("acme/").await.unwrap();
    acme.sort();
    assert_eq!(acme, ["acme/public/p", "acme/q"]);
    assert!(
        shared.redrive.streams("bolt/").await.is_err(),
        "the re-driver's token listed bolt/"
    );
    assert_eq!(*seen.lock(), set(&["router", "shares", "redrive", "tok"]));
}

/// Why: a token of `node_tokens` is held to `node_token`'s rules: none is empty, and none is
/// a tenant's (a tenant presenting it would be the job). And the Kafka door, which reaches the
/// nodes with `node_token` alone, is refused beside `forward_tokens` rather than let its
/// tenants past the nodes' count.
#[test]
fn a_config_whose_node_tokens_would_not_confine_a_job_is_refused() {
    let refused = |more: Value, why: &str| {
        let cfg = config("tcp://127.0.0.1:1", more);
        let e = crate::doors(&cfg, DEFAULT_ADMIT, NO_PRODUCTS)
            .map(|_| ())
            .unwrap_err();
        assert!(format!("{e:#}").contains(why), "{e:#}");
    };
    for job in ["router", "shares", "redrive"] {
        refused(
            json!({"node_tokens": {job: ""}}),
            "a token of node_tokens is empty",
        );
        refused(
            json!({"node_tokens": {job: "bolt"}}),
            "a tenant's token is a token of node_tokens",
        );
    }
    let kafka = json!({"forward_tokens": true, "listen_kafka": "127.0.0.1:0"});
    refused(kafka, "forward_tokens");
    let cfg = config("tcp://127.0.0.1:1", json!({"node_tokens": {"shares": "s"}}));
    assert!(crate::doors(&cfg, DEFAULT_ADMIT, NO_PRODUCTS).is_ok());
}

/// Why: a gateway that forwards tokens holds a client a token, the same one for each of its
/// requests, and `FORWARDED` of them at most: a client of the one used longest ago goes, and
/// is opened again at its next. Without forwarding, every tenant's is the gateway's own.
#[test]
fn a_gateway_holds_one_client_a_forwarded_token_and_a_bounded_number_of_them() {
    let same =
        |a: &leader0_client::Client, b: &leader0_client::Client| Arc::ptr_eq(a.mesh(), b.mesh());
    for forward in [false, true] {
        let cfg = config("tcp://127.0.0.1:1", json!({"forward_tokens": forward}));
        let (_, _, shared) = crate::doors(&cfg, DEFAULT_ADMIT, NO_PRODUCTS).unwrap();
        let first = shared.client_of("pk_acme_k1_a");
        assert!(same(&first, &shared.client_of("pk_acme_k1_a")));
        assert_eq!(same(&first, &shared.client), !forward);
        assert_eq!(same(&first, &shared.client_of("pk_acme_k1_b")), !forward);
        for i in 0..crate::frames::FORWARDED {
            shared.client_of(&format!("pk_acme_k{i}_c"));
        }
        assert_eq!(same(&first, &shared.client_of("pk_acme_k1_a")), !forward);
    }
}
