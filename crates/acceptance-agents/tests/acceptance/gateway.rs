//! The gateway as an operator starts it (`leader0-gateway-community`, both doors) and a client
//! with no SDK at its HTTP door, with `curl`.

use super::*;
use leader0_acceptance::export::{export, rows};

/// The session as a client with the codec sent it: each request's key and encoded body.
#[derive(Default)]
pub struct Encoded(pub Vec<(String, Vec<u8>)>);

#[given(
    regex = r#"^the service's gateway where tenant "(\w+)" holds a token for "([\w/]+)"(, holding 1 MiB of requests and waiting 2 s for a body|, ending tails at 3 s|, reached at "[^"]+"|, dropping a client that takes nothing for 2 s)?$"#
)]
pub async fn service_gateway(w: &mut Mesh, tenant: String, prefix: String, how: String) {
    let tokens = serde_json::json!([{"token": format!("tok-{tenant}"), "prefixes": [prefix]}]);
    service_gateway_of(w, tokens, &how).await;
}

#[given(
    regex = r#"^the service's gateway where tenants "(\w+)" and "(\w+)" hold tokens for "([\w/]+)" and "([\w/]+)"$"#
)]
pub async fn service_gateway_two(w: &mut Mesh, t1: String, t2: String, p1: String, p2: String) {
    let tokens = serde_json::json!([
        {"token": format!("tok-{t1}"), "prefixes": [p1]},
        {"token": format!("tok-{t2}"), "prefixes": [p2]},
    ]);
    service_gateway_of(w, tokens, "").await;
}

/// The gateway (both doors) as an operator starts it, with these tokens in its config.
pub async fn service_gateway_of(w: &mut Mesh, tokens: serde_json::Value, how: &str) {
    w.gateway_port = NEXT_PORT.fetch_add(2, Ordering::Relaxed);
    w.http_port = Some(w.gateway_port + 1);
    let mut cfg = serde_json::json!({
        "listen_tcp": format!("127.0.0.1:{}", w.gateway_port),
        "listen_http": format!("127.0.0.1:{}", w.gateway_port + 1),
        "nodes": w.addrs.iter().map(|a| a.to_string()).collect::<Vec<_>>(),
        "node_token": w.token,
        "tokens": tokens,
    });
    if let Some(port) = w.ext.peek::<kafka::KafkaDoor>().and_then(|d| d.0) {
        cfg["listen_kafka"] = format!("127.0.0.1:{port}").into();
    }
    if let Some(up) = proxy::upstreams(w) {
        cfg["proxy_upstreams"] = up;
    }
    if how.contains("ending tails") {
        cfg["tail_max_ms"] = 3000.into();
    } else if let Some(url) = how.strip_prefix(", reached at \"") {
        cfg["public_url"] = url.trim_end_matches('"').into();
    } else if how.contains("dropping") {
        cfg["write_timeout_ms"] = 2000.into();
    } else if !how.is_empty() {
        (cfg["inflight_bytes"], cfg["body_timeout_ms"]) = ((1 << 20).into(), 2000.into());
    }
    let file = w.root().join("gateway.json");
    std::fs::write(file, serde_json::to_vec_pretty(&cfg).unwrap()).unwrap();
    w.start_gateway().await;
}

/// A token the operator adds to every node's config, read-only and scoped to `prefix` alone:
/// the nodes are restarted to take it, as an operator restarts them.
#[given(regex = r#"^the nodes also take token "([\w-]+)", which reads "([\w/]+)" alone$"#)]
pub async fn nodes_take_token(w: &mut Mesh, token: String, prefix: String) {
    for i in 0..w.n {
        let p = w.root().join(format!("node-{i}.json"));
        let mut v: serde_json::Value = serde_json::from_slice(&std::fs::read(&p).unwrap()).unwrap();
        let t = serde_json::json!({"token": token, "prefixes": [prefix], "write": false});
        match v["tokens"].as_array_mut() {
            Some(tokens) => tokens.push(t),
            None => v["tokens"] = serde_json::json!([t]),
        }
        // (a node of scoped tokens has a peers' token of its own)
        if v["peer_token"].is_null() {
            v["peer_token"] = "peers-only".into();
        }
        std::fs::write(&p, serde_json::to_vec_pretty(&v).unwrap()).unwrap();
        w.kill(i);
        w.start(i);
        w.wait_ready(i).await;
    }
}

#[when(
    regex = r#"^a client with no SDK posts a session of (\d+) requests to stream "([\w/-]+)" as tenant "(\w+)"$"#
)]
pub async fn http_posts(w: &mut Mesh, calls: usize, stream: String, tenant: String) {
    w.session = text_session(calls);
    let file = w.root().join("request.json");
    for (i, body) in w.session.iter().enumerate() {
        std::fs::write(&file, body).unwrap();
        let data = format!("@{}", file.display());
        let args = [
            "-X",
            "POST",
            "-H",
            "Content-Type: application/json",
            "--data-binary",
            &data,
        ];
        let (status, said) = curl(w, &tenant, &args, &format!("/v1/streams/{stream}/events"));
        assert_eq!(status, 200, "request {i}: {said}");
    }
}

/// Posts each of the session's encoded requests with its key, as a client with the codec
/// does: every one must be stored (a retry finds it stored).
pub fn post_encoded(w: &Mesh, stream: &str, tenant: &str) {
    let file = w.root().join("request.bin");
    for (key, body) in w.ext.peek::<Encoded>().iter().flat_map(|e| &e.0) {
        std::fs::write(&file, body).unwrap();
        let (data, key) = (
            format!("@{}", file.display()),
            format!("Idempotency-Key: {key}"),
        );
        let args = [
            "-X",
            "POST",
            "-H",
            "Content-Type: application/x-leader0-extents",
            "-H",
            &key,
            "--data-binary",
            &data,
        ];
        let (status, said) = curl(w, tenant, &args, &format!("/v1/streams/{stream}/events"));
        assert_eq!(status, 200, "{key}: {said}");
    }
}

#[when(
    regex = r#"^a client with the codec posts a session of (\d+) requests to stream "([\w/-]+)" as tenant "(\w+)", each twice with its key$"#
)]
pub async fn http_posts_encoded(w: &mut Mesh, calls: usize, stream: String, tenant: String) {
    w.session = text_session(calls);
    let mut enc = leader0_wire_agents::extents::Encoder::new(Default::default());
    // (one writer log of the client's; an event this small is one chunk, one sequence)
    w.ext.get::<Encoded>().0 = (w.session.iter().enumerate())
        .map(|(seq, e)| {
            (
                format!("agent-1:1:{seq}"),
                enc.encode(seq as u64, e).unwrap(),
            )
        })
        .collect();
    post_encoded(w, &stream, &tenant);
    post_encoded(w, &stream, &tenant);
}

#[when(
    regex = r#"^the client with the codec posts the session's requests to stream "([\w/-]+)" as tenant "(\w+)" again with their keys$"#
)]
pub async fn http_posts_encoded_again(w: &mut Mesh, stream: String, tenant: String) {
    post_encoded(w, &stream, &tenant);
}

#[then(
    regex = r#"^the HTTP door answers (\d+) to a (read|append|conflicting append) of stream "([\w/-]+)"(?: from time "([^"]*)")? (?:as tenant "(\w+)"|with no token)(?:, saying code "(\w+)")?$"#
)]
pub async fn http_refuses(
    w: &mut Mesh,
    status: u16,
    what: String,
    stream: String,
    time: String,
    tenant: String,
    code: String,
) {
    let path = match time.is_empty() {
        true => format!("/v1/streams/{stream}/events"),
        false => format!("/v1/streams/{stream}/events?from_time={time}"),
    };
    let file = w.root().join("conflict.bin");
    let (data, key) = (
        format!("@{}", file.display()),
        "Idempotency-Key: conflict-1:1:0",
    );
    let encoded = [
        "-X",
        "POST",
        "-H",
        "Content-Type: application/x-leader0-extents",
        "-H",
        key,
        "--data-binary",
        &data,
    ];
    let args: &[&str] = match what.as_str() {
        "append" => &["-X", "POST", "--data-binary", "x"],
        // one key, first with one event's bytes and then with another's
        "conflicting append" => {
            let mut enc = leader0_wire_agents::extents::Encoder::new(Default::default());
            std::fs::write(&file, enc.encode(0, b"first").unwrap()).unwrap();
            let (got, said) = curl(w, &tenant, &encoded, &path);
            assert_eq!(got, 200, "{said}");
            let mut enc = leader0_wire_agents::extents::Encoder::new(Default::default());
            std::fs::write(&file, enc.encode(0, b"other").unwrap()).unwrap();
            &encoded
        }
        _ => &[],
    };
    let (got, said) = curl(w, &tenant, args, &path);
    assert_eq!(got, status, "{said}");
    if !code.is_empty() {
        let body: serde_json::Value = serde_json::from_str(&said).expect("a JSON body");
        assert_eq!(body["code"].as_str(), Some(code.as_str()), "{said}");
        assert!(
            !body["error"].as_str().unwrap_or_default().is_empty(),
            "{said}"
        );
    }
}

/// A node the gateway does not ask first: it is one the node that takes a request asks.
#[when(regex = r#"^a node the gateway does not ask first about stream "([\w/-]+)" is frozen$"#)]
pub async fn freeze_another(w: &mut Mesh, stream: String) {
    let first = leader0_gateway::frames::preferred(&stream, w.n);
    signal(w, (first + 1) % w.n, "STOP");
}

/// Sent once: `the tenant deletes` sends it again until it is answered.
#[when(regex = r#"^the tenant "(\w+)" deletes stream "([\w/-]+)" with one request$"#)]
pub async fn delete_once(w: &mut Mesh, tenant: String, stream: String) {
    let c = Control::Delete { stream };
    let r = w.tenants[&tenant].control(0, &c).await;
    assert!(r.expect("the delete's answer").deleted().is_some());
}

/// The answer of the tenant's append, sent again.
#[derive(Default)]
pub struct Again(pub Option<leader0_wire::proto::AckStatus>);

/// The gateway stored the batch, and its answer is never read: the connection ends once the
/// batch is there to read.
#[when(
    regex = r#"^the tenant "(\w+)" appends a batch of (\d+) bytes to stream "([\w/-]+)" and loses its answer$"#
)]
pub async fn loses_answer(w: &mut Mesh, tenant: String, size: usize, stream: String) {
    use leader0_wire::proto::{Frame, Kind, encode_append};
    use tokio::io::AsyncWriteExt;
    let mut c = tokio::net::TcpStream::connect(("127.0.0.1", w.gateway_port))
        .await
        .unwrap();
    let batch = tenant_batch(&stream, 0, size);
    let mut out = bytes::BytesMut::new();
    let hello = serde_json::json!({"token": format!("tok-{tenant}")});
    let hello = Bytes::from(serde_json::to_vec(&hello).unwrap());
    Frame::new(Kind::Hello, 1, hello).encode_into(&mut out);
    let append = encode_append(w.n.min(2) as u8, &batch);
    Frame::new(Kind::Append, 2, append).encode_into(&mut out);
    c.write_all(&out).await.unwrap();
    // (asked of each node, past the gateway: whichever takes the batch again held it)
    for i in 0..w.n {
        comes_to_hold(w, stream.clone(), 1, i).await;
    }
}

#[when(
    regex = r#"^the tenant "(\w+)" sends that batch of (\d+) bytes to stream "([\w/-]+)" again$"#
)]
pub async fn sends_again(w: &mut Mesh, tenant: String, size: usize, stream: String) {
    let batch = tenant_batch(&stream, 0, size);
    let mc = w.tenants[&tenant].clone();
    let r = mc.append(0, &batch, w.n.min(2) as u8).await.unwrap();
    w.ext.get::<Again>().0 = Some(r.ack.status);
}

/// `Duplicate`: stored, as durably as `Ok`, and not by this append, so whoever counts what a
/// tenant stored counts the batch once.
#[then(regex = r"^the tenant is told the batch is stored, and was before it was sent again$")]
pub async fn told_stored(w: &mut Mesh) {
    use leader0_wire::proto::AckStatus;
    assert_eq!(w.ext.get::<Again>().0, Some(AckStatus::Duplicate));
}

#[when(regex = r#"^the node the gateway asks first about stream "([\w/-]+)" is frozen$"#)]
pub async fn freeze_gateway_first(w: &mut Mesh, stream: String) {
    signal(w, leader0_gateway::frames::preferred(&stream, w.n), "STOP");
}

#[when(
    regex = r#"^node (\d+), the one the gateway asks first about stream "([\w/-]+)", is stopped$"#
)]
pub async fn stop_gateway_first(w: &mut Mesh, i: usize, stream: String) {
    assert_eq!(i, leader0_gateway::frames::preferred(&stream, w.n));
    w.kill(i);
}

#[then(
    regex = r#"^every node but the one the gateway asks first about stream "([\w/-]+)" still serves its (\d+) batches$"#
)]
pub async fn others_still_serve(w: &mut Mesh, stream: String, n: usize) {
    let first = leader0_gateway::frames::preferred(&stream, w.n);
    for i in (0..w.n).filter(|&i| i != first) {
        let held = tenant_read(&w.client(), i, &stream).await.unwrap();
        assert_eq!(held.len(), n, "node {i}");
    }
}

#[when(regex = r"^the node the tenant's feed is on is killed$")]
pub async fn kill_follow_node(w: &mut Mesh) {
    let (_, _, streams) = w.follow.as_ref().unwrap();
    // (the gateway opens it on its first stream's preferred node: `frames::preferred`)
    let i = leader0_gateway::frames::preferred(&streams[0].0, w.n);
    w.kill(i);
    w.killed = Some(i);
}

#[then(
    regex = r#"^tenant "(\w+)" exporting stream "([\w/-]+)" as calls with the CLI gets a row a call, each with its request's messages and its answer's text$"#
)]
pub async fn exports_calls(w: &mut Mesh, tenant: String, stream: String) {
    let (ok, out, err) = export(w, &tenant, &[&stream, "--format", "calls"]);
    assert!(ok, "{err}");
    let got = rows(&out);
    assert_eq!(
        got.len(),
        w.ext.get::<crate::proxy::Proxy>().recorded.len(),
        "{out}"
    );
    let events = w.ext.get::<crate::proxy::Proxy>().provider.events;
    for (n, r) in got.iter().enumerate() {
        let sent: serde_json::Value =
            serde_json::from_slice(&w.ext.get::<crate::proxy::Proxy>().recorded[n].0).unwrap();
        assert_eq!(r["request"]["messages"], sent["messages"], "call {n}");
        let said: String = (1..events - 1)
            .map(|i| format!("call {n} word {i}"))
            .collect();
        assert_eq!(
            (&r["answer"], &r["status"], &r["done"]),
            (&said.into(), &200.into(), &true.into())
        );
    }
}

/// A tenant's key, by the name the tenant's clients know it by: a token of the operator's config.
#[given(
    regex = r#"^the service's gateway where key "(\w+)" of tenant "(\w+)" is a token for "([\w/]+)"$"#
)]
pub async fn service_gateway_keyed(w: &mut Mesh, key: String, tenant: String, prefix: String) {
    w.keys.insert(key, format!("tok-{tenant}"));
    service_gateway(w, tenant, prefix, String::new()).await;
}

#[when(
    regex = r#"^the operator starts the service's gateway with a router section for tenant "(\w+)"$"#
)]
pub async fn gateway_with_router(w: &mut Mesh, tenant: String) {
    let port = NEXT_PORT.fetch_add(1, Ordering::Relaxed);
    w.http_port = Some(port);
    let cfg = serde_json::json!({
        "listen_http": format!("127.0.0.1:{port}"),
        "nodes": w.addrs.iter().map(|a| a.to_string()).collect::<Vec<_>>(),
        "node_token": w.token,
        "tokens": [{"token": format!("tok-{tenant}"), "prefixes": [format!("{tenant}/")]}],
        "router": {"prefixes": {tenant: {}}},
    });
    proxy::start_with(w, &cfg);
}

/// A stand-in at a node's address, until it is dropped.
#[derive(Default)]
pub struct StandIn(Option<tokio::task::JoinHandle<()>>);

impl Drop for StandIn {
    fn drop(&mut self) {
        self.0.iter().for_each(|t| t.abort());
    }
}

/// A node of a release before: it answers a hello with its protocol, and nothing else.
#[when(regex = r"^a node that says peer protocol (\d+) takes the place of node (\d+)$")]
pub async fn old_node(w: &mut Mesh, protocol: u32, i: usize) {
    use leader0_wire::proto::{Frame, Kind};
    use tokio::io::AsyncWriteExt;
    w.kill(i);
    let at = w.addrs[i].to_string();
    let at: std::net::SocketAddr = at.strip_prefix("tcp://").unwrap().parse().unwrap();
    let socket = tokio::net::TcpSocket::new_v4().unwrap();
    socket.set_reuseaddr(true).unwrap();
    socket.bind(at).unwrap();
    let l = socket.listen(64).unwrap();
    let node = tokio::spawn(async move {
        let mut open = tokio::task::JoinSet::new();
        while let Ok((mut c, _)) = l.accept().await {
            open.spawn(async move {
                let mut buf = bytes::BytesMut::new();
                while let Ok(Some(f)) = leader0_wire::rpc::read_frame(&mut c, &mut buf).await {
                    if f.kind == Kind::Hello {
                        let says = protocol.to_le_bytes().to_vec();
                        let mut out = bytes::BytesMut::new();
                        Frame::new(Kind::Hello, f.req_id, says.into()).encode_into(&mut out);
                        c.write_all(&out).await.unwrap();
                    }
                }
            });
        }
    });
    w.ext.get::<StandIn>().0 = Some(node);
}

#[when(regex = r"^node (\d+) is back in its place$")]
pub async fn node_back(w: &mut Mesh, i: usize) {
    let old = w.ext.get::<StandIn>().0.take().unwrap();
    old.abort();
    let _ = old.await;
    w.start(i);
    w.wait_ready(i).await;
}

#[then(regex = r#"^an event of tenant "(\w+)" for stream "([\w/-]+)" is answered (\d+)$"#)]
pub async fn event_answered(w: &mut Mesh, tenant: String, stream: String, status: u16) {
    let path = format!("/v1/streams/{stream}/events");
    let (got, said) = curl(w, &tenant, &["-X", "POST", "--data-binary", "x"], &path);
    assert_eq!(got, status, "{said}");
}
