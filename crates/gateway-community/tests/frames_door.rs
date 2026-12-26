//! The frames door (`leader0_gateway::frames`) in front of an in-process node over real loopback
//! TCP sockets.
// (it runs on the real clock: the seam is the crate's own code)
#![allow(clippy::disallowed_methods)]

use bytes::Bytes;
use leader0_client_agents::{ConsumerExt as _, ProducerExt as _};
use leader0_gateway::Config;
use leader0_node::client::MeshClient;
use leader0_node::node::NodeConfig;
use leader0_node::proto::*;
use leader0_node::transport::Addr;
use leader0_node_agents::Node;
use leader0_wire::serve::TokenConfig;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;
use tokio::io::AsyncWriteExt;

/// A node alone, not started.
struct Alone {
    cfg: NodeConfig,
    addrs: Vec<Addr>,
    /// The node's port, held until the node listens on it: bound, not listening, so a node not
    /// started refuses connections.
    _reserved: tokio::net::TcpSocket,
    _dir: tempfile::TempDir,
}

fn alone() -> Alone {
    let dir = tempfile::tempdir().unwrap();
    let (reserved, at) = leader0_node::test_util::reserve();
    let mut cfg =
        leader0_node::test_util::single(0, "a", dir.path().join("n0"), "secret-token".into());
    cfg.listen_tcp = Some(at);
    cfg.segment_size = 1 << 20;
    Alone {
        cfg,
        addrs: vec![format!("tcp://{at}").parse().unwrap()],
        _reserved: reserved,
        _dir: dir,
    }
}

async fn start(c: &Alone) -> Arc<Node> {
    let node = Node::open_as(c.cfg.clone()).await.unwrap();
    node.spawn_listeners().await.unwrap();
    node
}

async fn client(c: &Alone) -> Arc<MeshClient> {
    let mut mc = MeshClient::new(c.addrs.clone(), "secret-token".into()).unwrap();
    // keep failing tests fast
    let m = Arc::get_mut(&mut mc).unwrap();
    m.rpc_timeout = Duration::from_millis(2000);
    m.append_deadline = Duration::from_secs(3);
    mc
}

/// A frames-only gateway's config in front of the nodes at `nodes`: `tokens` its tenants, and
/// a node's answer waited for `rpc_timeout_ms`.
fn config(nodes: &[Addr], tokens: Vec<TokenConfig>, rpc_timeout_ms: u64) -> Config {
    let nodes: Vec<String> = nodes.iter().map(|a| a.to_string()).collect();
    let cfg = serde_json::json!({"listen_tcp": any(), "nodes": nodes,
        "node_token": "secret-token", "tokens": tokens, "inflight_bytes": 64 << 20,
        "rpc_timeout_ms": rpc_timeout_ms});
    serde_json::from_value(cfg).unwrap()
}

/// Any free port on the loopback.
fn any() -> SocketAddr {
    "127.0.0.1:0".parse().unwrap()
}

mod props_gateway {
    use super::*;
    use leader0_gateway::admit::testing::{Counted, Room};
    use leader0_gateway::admit::{Admit, Use};
    use leader0_gateway::frames::Gateway;
    use leader0_gateway::frames::Shared;

    fn batch(stream: &str, seq: u64) -> Bytes {
        let log = LogId {
            stream: stream.into(),
            writer: "w".into(),
            epoch: 1,
        };
        Batch::encode(&log, seq, &[(seq, &[7u8; 100])]).unwrap()
    }

    fn tenant(token: &str, prefix: &str, write: bool) -> TokenConfig {
        TokenConfig {
            token: token.into(),
            prefixes: vec![prefix.into()],
            read: true,
            write,
            append_bytes_per_s: None,
        }
    }

    /// The address of a node that is down: a port held, and nothing listening on it.
    fn down() -> (tokio::net::TcpSocket, Addr) {
        let (held, at) = leader0_node::test_util::reserve();
        (held, format!("tcp://{at}").parse().unwrap())
    }

    /// A gateway in front of `c`, and its address.
    async fn gateway(c: &Alone, tokens: Vec<TokenConfig>) -> (Arc<Gateway>, Addr) {
        let gw = open_gw(config(&c.addrs, tokens, 500)).unwrap();
        let at = gw.spawn_listener(any()).await.unwrap();
        (gw, format!("tcp://{at}").parse().unwrap())
    }

    fn through(gw: &Addr, token: &str) -> Arc<MeshClient> {
        let mut mc = MeshClient::new(vec![gw.clone()], token.into()).unwrap();
        let m = Arc::get_mut(&mut mc).unwrap();
        m.rpc_timeout = Duration::from_millis(2000);
        m.append_deadline = Duration::from_secs(3);
        mc
    }

    /// Why: a tenant that asks and does not read its socket must cost the gateway what a
    /// connection may queue (`CONN_OUT_BYTES`), as it costs a node: not every answer it
    /// asked for. The gateway asked the nodes for all of them and held each answer while it
    /// waited to queue it (40 reads of 6 MiB: 240 MiB for one connection). It takes room
    /// for an answer before it asks a node, so the reads it has not room for wait unasked.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_tenant_that_does_not_read_its_socket_has_few_answers_fetched_for_it() {
        let c = alone();
        let node = start(&c).await;
        let mc = client(&c).await;
        let log = LogId {
            stream: "acme/big".into(),
            writer: "w".into(),
            epoch: 1,
        };
        for seq in 0..48 {
            let b = Batch::encode(&log, seq, &[(seq, &vec![7u8; 128 << 10][..])]).unwrap();
            mc.append(0, &b, 1).await.unwrap();
        }
        let (_gw, at) = gateway(&c, vec![tenant("acme", "acme/", true)]).await;
        let at = at.to_string();
        let at = at.strip_prefix("tcp://").unwrap();
        let mut s = tokio::net::TcpStream::connect(at).await.unwrap();
        let hello = Hello {
            token: "acme".into(),
            node_id: None,
            incarnation: None,
            protocol: None,
        };
        let read = Control::ReadCursor {
            stream: "acme/big".into(),
            cursor: vec![],
            max_bytes: u32::MAX,
            times: false,
        };
        let mut out = bytes::BytesMut::new();
        Frame::new(Kind::Hello, 1, serde_json::to_vec(&hello).unwrap().into())
            .encode_into(&mut out);
        for id in 0..40 {
            let body = serde_json::to_vec(&read).unwrap();
            Frame::new(Kind::Control, 2 + id, body.into()).encode_into(&mut out);
        }
        s.write_all(&out).await.unwrap();
        // (never read) the reads the node has answered, once their number stands still
        let answered = || {
            let read = |n: &Arc<Node>| -> f64 {
                let m = n.metrics();
                let line = m
                    .lines()
                    .find(|l| l.starts_with("leader0_read_bytes_total{"));
                line.map_or(0.0, |l| l.rsplit(' ').next().unwrap().parse().unwrap())
            };
            (read(&node) / (6 << 20) as f64) as u64
        };
        let mut seen = answered();
        loop {
            tokio::time::sleep(Duration::from_millis(1500)).await;
            let now = answered();
            if now == seen {
                break;
            }
            seen = now;
        }
        // 64 MiB a connection: about ten answers of 6 MiB queued, and what the socket took
        assert!((1..=16).contains(&seen), "{seen} of 40 reads were fetched");
        drop(s);
    }

    async fn ack(mc: &MeshClient, body: Bytes) -> Ack {
        Ack::decode(mc.call(0, Kind::Append, body).await.unwrap().body).unwrap()
    }

    /// The first sequences a cursor read of `stream` gives through node `node` of `mc`.
    async fn read(mc: &MeshClient, node: usize, stream: &str) -> anyhow::Result<Vec<u64>> {
        let q = Control::ReadCursor {
            stream: stream.into(),
            cursor: vec![],
            max_bytes: 1 << 20,
            times: false,
        };
        let f = mc
            .call(node, Kind::Control, Bytes::from(serde_json::to_vec(&q)?))
            .await?;
        anyhow::ensure!(f.kind == Kind::Batches, "{:?}", f.kind);
        let (mut b, mut seqs) = (&f.body[..], vec![]);
        while b.len() >= 4 {
            let n = u32::from_le_bytes(b[..4].try_into().unwrap()) as usize;
            seqs.push(Batch::parse(f.body.slice_ref(&b[4..4 + n]))?.id.first_seq);
            b = &b[4 + n..];
        }
        Ok(seqs)
    }

    /// Why: the gateway is the only thing between a stranger and the node. What a tenant
    /// sends through it must be stored as the node stores anything (acknowledged, read back from
    /// the node, a retry stored once, whichever gateway it comes through), and everything outside the tenant's prefix, everything that is not about
    /// one stream and everything a node says to a node must stop at the gateway.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_tenant_s_requests_reach_its_streams_through_the_gateway_and_nothing_else_does() {
        let c = alone();
        let node = start(&c).await;
        let direct = client(&c).await;
        let tenants = vec![
            tenant("acme", "acme/", true),
            tenant("acme-reads", "acme/", false),
            tenant("bolt", "bolt/", true),
        ];
        let (gw, at) = gateway(&c, tenants.clone()).await;
        let (acme, bolt) = (through(&at, "acme"), through(&at, "bolt"));
        // an append is acknowledged as a node acknowledges it, and is on the nodes
        for seq in 0..5 {
            let r = acme
                .append(0, &batch("acme/session-1", seq), 1)
                .await
                .unwrap();
            assert_eq!(r.ack.copies, 1, "{:?}", r.ack);
        }
        bolt.append(0, &batch("bolt/session-1", 0), 1)
            .await
            .unwrap();
        assert_eq!(
            read(&direct, 0, "acme/session-1").await.unwrap(),
            [0, 1, 2, 3, 4]
        );
        // read back through the gateway as from a node
        assert_eq!(
            read(&acme, 0, "acme/session-1").await.unwrap(),
            [0, 1, 2, 3, 4]
        );
        // a retry through another gateway is the same batch: stored once
        let (_gw2, at2) = gateway(&c, tenants).await;
        let again = ack(
            &through(&at2, "acme"),
            encode_append(1, &batch("acme/session-1", 4)),
        )
        .await;
        assert!(again.is_success(), "{again:?}");
        assert_eq!(read(&direct, 0, "acme/session-1").await.unwrap().len(), 5);
        // a list, a position, a tail and where the stream is: all through the gateway
        assert_eq!(acme.streams("acme/", 0).await.unwrap(), ["acme/session-1"]);
        let commit = Control::Commit {
            group: "g".into(),
            stream: "acme/session-1".into(),
            cursor: vec![("w".into(), 1, 3)],
            generation: 0,
            missed: vec![],
        };
        acme.control(0, &commit).await.unwrap();
        // a position names only writer logs its stream has, whoever commits it: one that may
        // only read cannot make durable state of its own
        let reads = through(&at, "acme-reads");
        reads.control(0, &commit).await.unwrap();
        let refused_before = gw.counts("acme/").unwrap().refused.load(Ordering::Relaxed);
        for (why, stream, cursor) in [
            (
                "a writer the stream does not have",
                "acme/session-1",
                ("nobody", 1),
            ),
            ("another epoch of its writer", "acme/session-1", ("w", 2)),
            ("a stream nobody wrote", "acme/none", ("w", 1)),
        ] {
            for tenant in [&acme, &reads] {
                let c = Control::Commit {
                    group: "g2".into(),
                    stream: stream.into(),
                    cursor: vec![(cursor.0.into(), cursor.1, 1)],
                    generation: 0,
                    missed: vec![],
                };
                let e = tenant.control(0, &c).await.unwrap_err();
                assert!(
                    format!("{e:#}").contains("names only writer logs"),
                    "{why}: {e:#}"
                );
            }
        }
        // (counted as refusals: three of the tenant `counts` names, the other's its own)
        assert_eq!(
            gw.counts("acme/").unwrap().refused.load(Ordering::Relaxed),
            refused_before + 3
        );
        let position = Control::Position {
            group: "g".into(),
            stream: "acme/session-1".into(),
        };
        let at_3 = Some(vec![("w".to_string(), 1, 3)]);
        assert_eq!(acme.control(0, &position).await.unwrap().cursor(), at_3);
        assert_eq!(
            acme.nodes_of("acme/session-1", 0).await.unwrap(),
            [(0, 0)],
            "the gateway"
        );
        let mut tail = acme
            .tail(0, "acme/session-1", vec![("w".into(), 1, 4)])
            .await
            .unwrap();
        let next = tokio::time::timeout(Duration::from_secs(5), tail.next()).await;
        assert_eq!(next.unwrap().unwrap().unwrap().id.first_seq, 4);
        acme.append(0, &batch("acme/session-1", 5), 1)
            .await
            .unwrap();
        let next = tokio::time::timeout(Duration::from_secs(5), tail.next()).await;
        assert_eq!(next.unwrap().unwrap().unwrap().id.first_seq, 5);
        assert_eq!(
            gw.counts("acme/").unwrap().appends.load(Ordering::Relaxed),
            6
        );
        assert_eq!(
            gw.counts("bolt/").unwrap().appends.load(Ordering::Relaxed),
            1
        );

        // outside the prefix: an append is rejected and nothing is stored
        let refused = ack(&acme, encode_append(1, &batch("bolt/session-1", 1))).await;
        assert_eq!(refused.status, AckStatus::Rejected);
        assert_eq!(read(&direct, 0, "bolt/session-1").await.unwrap(), [0]);
        // a token that only reads does not append or delete
        let reads = through(&at, "acme-reads");
        let refused = ack(&reads, encode_append(1, &batch("acme/session-1", 6))).await;
        assert_eq!(refused.status, AckStatus::Rejected);
        assert_eq!(read(&reads, 0, "acme/session-1").await.unwrap().len(), 6);
        // bytes that are no batch
        assert_eq!(
            ack(&acme, Bytes::from_static(b"\x02nonsense")).await.status,
            AckStatus::Rejected
        );
        assert_eq!(ack(&acme, Bytes::new()).await.status, AckStatus::Rejected);
        let forbidden = |r: anyhow::Result<Frame>| {
            let e = r.unwrap_err().to_string();
            assert!(e.contains("forbidden"), "{e}");
        };
        let ctl = |c: Control| Bytes::from(serde_json::to_vec(&c).unwrap());
        for mc in [&acme, &reads] {
            // another tenant's stream, by every kind of request about a stream
            let other = || "bolt/session-1".to_string();
            forbidden(
                mc.call(
                    0,
                    Kind::Control,
                    ctl(Control::ReadCursor {
                        stream: other(),
                        cursor: vec![],
                        max_bytes: 1,
                        times: false,
                    }),
                )
                .await,
            );
            forbidden(
                mc.call(0, Kind::Control, ctl(Control::Delete { stream: other() }))
                    .await,
            );
            forbidden(
                mc.call(0, Kind::Control, ctl(Control::Nodes { stream: other() }))
                    .await,
            );
            forbidden(
                mc.call(
                    0,
                    Kind::Control,
                    ctl(Control::Streams {
                        prefix: "".into(),
                        after: "".into(),
                        limit: 10,
                        local: false,
                        have: None,
                    }),
                )
                .await,
            );
            // what is not about one stream, and what a node says to a node
            forbidden(mc.call(0, Kind::Control, ctl(Control::Status)).await);
            forbidden(mc.call(0, Kind::Control, ctl(Control::Repair)).await);
            forbidden(
                mc.call(
                    0,
                    Kind::Control,
                    ctl(Control::Placement {
                        have: None,
                        last: None,
                    }),
                )
                .await,
            );
            forbidden(
                mc.call(
                    0,
                    Kind::Control,
                    ctl(Control::Streams {
                        prefix: "acme/".into(),
                        after: "".into(),
                        limit: 10,
                        local: true,
                        have: None,
                    }),
                )
                .await,
            );
            let stored = Control::Stored {
                prefix: "acme/".into(),
            };
            forbidden(mc.call(0, Kind::Control, ctl(stored)).await);
            forbidden(
                mc.call(
                    0,
                    Kind::Replicate,
                    encode_replicate(1, &batch("acme/session-1", 9)),
                )
                .await,
            );
            // a feed of every stream is no feed: refused before anything is asked of a node
            for every in [
                &br#"{"stream":null,"from_start":true}"#[..],
                br#"{"stream":null,"cursor":[]}"#,
            ] {
                let (_conn, mut rx) = mc.feed(0, Bytes::from_static(every)).await.unwrap();
                let f = rx.recv().await.unwrap();
                let e = String::from_utf8_lossy(&f.body);
                assert!(
                    f.kind == Kind::Error && e.contains("a feed is of one stream from a cursor"),
                    "{e}"
                );
            }
            let theirs = Subscribe {
                stream: other(),
                cursor: vec![],
            };
            let f = mc
                .subscribe_raw(0, &theirs)
                .await
                .unwrap()
                .recv()
                .await
                .unwrap();
            assert!(
                f.kind == Kind::Error && String::from_utf8_lossy(&f.body).contains("forbidden")
            );
        }
        forbidden(
            reads
                .call(
                    0,
                    Kind::Control,
                    ctl(Control::Delete {
                        stream: "acme/session-1".into(),
                    }),
                )
                .await,
        );
        assert!(gw.counts("acme/").unwrap().refused.load(Ordering::Relaxed) >= 10);
        // a request that is not JSON is an error, not a dropped connection
        assert!(
            acme.call(0, Kind::Control, Bytes::from_static(b"{"))
                .await
                .is_err()
        );
        assert_eq!(read(&acme, 0, "acme/session-1").await.unwrap().len(), 6);
        // the nodes' token is not a tenant's, and a tenant's token is no node's
        assert!(
            through(&at, "secret-token")
                .control(0, &position)
                .await
                .is_err()
        );
        let at_node = MeshClient::new(c.addrs.clone(), "acme".into()).unwrap();
        assert!(at_node.control(0, &position).await.is_err());
        // a delete through the gateway deletes on the nodes
        acme.control(
            0,
            &Control::Delete {
                stream: "acme/session-1".into(),
            },
        )
        .await
        .unwrap();
        assert!(read(&direct, 0, "acme/session-1").await.unwrap().is_empty());
        drop(node);
    }

    /// Why: a tenant opens a feed of several streams through the gateway as it would
    /// on a node. The gateway reaches the nodes under its own name, so it keeps the tenant to
    /// its prefix itself: a member outside it is refused with why and never reaches a node,
    /// what the tenant's members push is metered as its reads, and changes go on as a node's.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_tenant_s_feed_of_several_streams_through_the_gateway_reads_only_its_prefix() {
        let c = alone();
        let _node = start(&c).await;
        let direct = client(&c).await;
        let tenants = vec![tenant("acme", "acme/", true), tenant("bolt", "bolt/", true)];
        // (its reads counted by the tests' tenancy)
        let cfg = config(&c.addrs, tenants, 500);
        let counted = Counted::new();
        let admit = counted.clone();
        let shared = leader0_gateway::frames::Shared::open(&cfg, move |_| admit as _);
        let gw = Gateway::open_with(cfg, shared.unwrap());
        let at = gw.spawn_listener(any()).await.unwrap();
        let at: Addr = format!("tcp://{at}").parse().unwrap();
        let acme = through(&at, "acme");
        let (s1, s2, theirs) = ("acme/session-1", "acme/session-2", "bolt/session-1");
        let many = |add: &[&str], remove: &[&str]| SubscribeMany {
            add: add.iter().map(|s| s.to_string()).collect(),
            remove: remove.iter().map(|s| s.to_string()).collect(),
        };
        let (conn, id, mut rx) = acme
            .subscribe_many_raw(0, &many(&[s1, s2, theirs], &[]))
            .await
            .unwrap();
        async fn next(rx: &mut tokio::sync::mpsc::Receiver<Frame>) -> Frame {
            let f = tokio::time::timeout(Duration::from_secs(5), rx.recv());
            f.await
                .expect("the feed is late")
                .expect("the feed is open")
        }
        // (answered in parts: the gateway's refusals, then the nodes')
        let (mut added, mut refused) = (vec![], vec![]);
        while added.len() < 2 || refused.is_empty() {
            let f = next(&mut rx).await;
            assert_eq!(f.kind, Kind::ControlResp, "{f:?}");
            let done: FeedChanged = serde_json::from_slice(&f.body).unwrap();
            added.extend(done.added);
            refused.extend(done.refused);
        }
        added.sort();
        assert_eq!(added, [s1, s2]);
        assert_eq!(refused.len(), 1, "{refused:?}");
        assert_eq!(refused[0].0, theirs);
        assert!(refused[0].1.starts_with("forbidden"), "{refused:?}");
        let read = counted.used("acme/", Use::ReadBytes);
        direct.append(0, &batch(theirs, 0), 1).await.unwrap();
        direct.append(0, &batch(s1, 0), 1).await.unwrap();
        direct.append(0, &batch(s2, 0), 1).await.unwrap();
        let mut got = vec![];
        for _ in 0..2 {
            let f = next(&mut rx).await;
            assert_eq!(f.kind, Kind::Push, "{f:?}");
            got.push(Batch::parse(f.body).unwrap().id.log.stream);
        }
        got.sort();
        assert_eq!(got, [s1, s2], "nothing of another tenant's");
        let now = counted.used("acme/", Use::ReadBytes);
        assert_eq!(now - read, 200, "its members' events, metered");
        // a change goes on: removed, nothing more of it
        let body = serde_json::to_vec(&many(&[], &[s1])).unwrap();
        conn.again(Frame::new(Kind::SubscribeMany, id, body.into()))
            .await
            .unwrap();
        let f = next(&mut rx).await;
        let done: FeedChanged = serde_json::from_slice(&f.body).unwrap();
        assert_eq!(done.removed, [s1]);
        direct.append(0, &batch(s1, 1), 1).await.unwrap();
        direct.append(0, &batch(s2, 1), 1).await.unwrap();
        let f = next(&mut rx).await;
        assert_eq!(Batch::parse(f.body).unwrap().id.log.stream, s2);
    }

    /// Why: the edges of a tenant's feed of several streams through the gateway: it
    /// takes one of the tenant's places among its feeds, a change that is no change ends it
    /// with why and gives the place back, the node it would open on down it opens on the next,
    /// and its tenant gone it ends and gives its place back.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn the_edges_of_a_tenant_s_feed_of_several_streams_through_the_gateway() {
        let c = alone();
        let _node = start(&c).await;
        // (a second address, first in the list: a node that is down)
        let (_held, dead) = down();
        let mut cfg = config(
            &[dead, c.addrs[0].clone()],
            vec![tenant("acme", "acme/", true)],
            500,
        );
        cfg.tenant_feeds = 1;
        let gw = open_gw(cfg).unwrap();
        let at = gw.spawn_listener(any()).await.unwrap();
        let at: Addr = format!("tcp://{at}").parse().unwrap();
        let acme = through(&at, "acme");
        // the node a stream's feed would open on down: one opens on the next
        let s = (0..64)
            .map(|i| format!("acme/session-{i}"))
            .find(|s| leader0_gateway::frames::preferred(s, 2) == 0)
            .unwrap();
        let many = SubscribeMany {
            add: vec![s.clone()],
            remove: vec![],
        };
        let (conn, id, mut rx) = acme.subscribe_many_raw(0, &many).await.unwrap();
        async fn next(rx: &mut tokio::sync::mpsc::Receiver<Frame>) -> Frame {
            let f = tokio::time::timeout(Duration::from_secs(10), rx.recv());
            f.await
                .expect("the feed is late")
                .expect("the feed is open")
        }
        let f = next(&mut rx).await;
        let done: FeedChanged = serde_json::from_slice(&f.body).unwrap();
        assert_eq!(done.added, std::slice::from_ref(&s));
        // one place among the tenant's feeds: a second feed is refused
        let (_c2, _, mut second) = acme.subscribe_many_raw(0, &many).await.unwrap();
        let f = next(&mut second).await;
        assert_eq!(f.kind, Kind::Error);
        assert!(String::from_utf8_lossy(&f.body).contains("live feeds of a tenant's"));
        // a change that is no change ends it with why, and gives its place back
        conn.again(Frame::new(
            Kind::SubscribeMany,
            id,
            Bytes::from_static(b"{"),
        ))
        .await
        .unwrap();
        let f = next(&mut rx).await;
        assert_eq!(f.kind, Kind::Error, "{f:?}");
        let mut fresh = None;
        for _ in 0..50 {
            let (c3, id3, mut rx3) = acme.subscribe_many_raw(0, &many).await.unwrap();
            let f = next(&mut rx3).await;
            if f.kind == Kind::ControlResp {
                fresh = Some((c3, id3, rx3));
                break;
            }
            // (the ended feed's place not given back yet)
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let (c3, _, _rx3) = fresh.expect("the place given back");
        // its tenant gone: the feed ends, and its place is given back
        drop(c3);
        drop(_rx3);
        for _ in 0..50 {
            let (_c, _, mut rx4) = acme.subscribe_many_raw(0, &many).await.unwrap();
            if next(&mut rx4).await.kind == Kind::ControlResp {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("the gone tenant's feed kept its place");
    }

    /// Why: the frames door goes by what its tenancy says of a key at each request, not at the
    /// hello alone. A key it does not take opens nothing; one revoked while its connection is
    /// open writes no more, and one no node can speak for is told the outcome is unknown, never
    /// that its batch was refused or stored. A tenant past its rate is told so too, and what a
    /// tenant reads back is metered as its events' length.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_key_is_asked_about_at_each_request_and_a_rate_and_a_read_are_counted() {
        let c = alone();
        let _node = start(&c).await;
        let (_held, dead) = down();
        let slow = TokenConfig {
            append_bytes_per_s: Some(1),
            ..tenant("slow", "slow/", true)
        };
        let door = async |nodes: &[Addr], counted: &Arc<Counted>| {
            let cfg = config(nodes, vec![slow.clone()], 500);
            let admit = |_: &leader0_client::Client| counted.clone() as Arc<dyn Admit>;
            let gw = Gateway::open_with(cfg.clone(), Shared::open(&cfg, admit).unwrap());
            let at = gw.spawn_listener(any()).await.unwrap();
            format!("tcp://{at}").parse::<Addr>().unwrap()
        };
        let counted = Counted::new();
        let at = door(&c.addrs, &counted).await;
        let key = "pk_acme_k1_secret";
        let send = async |mc: &MeshClient, stream: &str, seq: u64| {
            ack(mc, encode_append(1, &batch(stream, seq))).await.status
        };
        // (a hello with a key not taken: no answer, and the connection closed)
        assert!(through(&at, key).streams("acme/", 0).await.is_err());
        counted.grant(key, "acme/", Room::None);
        let acme = through(&at, key);
        assert_eq!(send(&acme, "acme/s", 0).await, AckStatus::Ok);
        let q = Control::Read {
            stream: "acme/s".into(),
            from_time_us: 0,
            limit: 10,
        };
        acme.control(0, &q).await.unwrap();
        assert_eq!(counted.used("acme/", Use::ReadBytes), 100);
        // over its rate: the burst goes at once, and what would wait too long is not sent
        let slow = through(&at, "slow");
        let mut told = vec![];
        for seq in 0..3 {
            told.push(send(&slow, "slow/s", seq).await);
        }
        assert!(told.contains(&AckStatus::Unknown), "{told:?}");
        // revoked with its connection open, then one no node can speak for
        counted.revoke(key);
        assert_eq!(send(&acme, "acme/s", 1).await, AckStatus::Rejected);
        counted.silence();
        assert_eq!(send(&acme, "acme/s", 1).await, AckStatus::Unknown);
        let why = through(&at, key).streams("acme/", 0).await.unwrap_err();
        assert!(format!("{why:#}").contains("no node could say"), "{why:#}");
        // a feed of many streams with no node up says so
        let counted = Counted::new();
        counted.grant(key, "acme/", Room::None);
        let at = door(&[dead], &counted).await;
        let many = SubscribeMany {
            add: vec!["acme/s".into()],
            remove: vec![],
        };
        let acme = through(&at, key);
        let (_conn, _, mut rx) = acme.subscribe_many_raw(0, &many).await.unwrap();
        let f = tokio::time::timeout(Duration::from_secs(10), rx.recv()).await;
        let f = f.expect("the feed is late").expect("an answer");
        assert_eq!(f.kind, Kind::Error);
        let why = String::from_utf8_lossy(&f.body).into_owned();
        assert!(why.contains("no node took the feed"), "{why}");
    }

    /// Why: a node down must not be the tenant's problem: the gateway asks the next node, and
    /// what was acknowledged is read back; and with no node up the tenant gets an answer it
    /// retries, not a hang.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn with_a_node_down_the_gateway_asks_the_next_and_with_none_up_it_says_so() {
        let c = alone();
        let _node = start(&c).await;
        // the stream's first node is the one that is down, which a request that asked it
        // whatever came of it would ask again and again
        let (_held, dead) = down();
        let nodes = vec![dead.clone(), c.addrs[0].clone()];
        let stream = first_at_0(2);
        let stream = stream.as_str();
        let at = gateway_to(nodes, vec![tenant("acme", "acme/", true)]).await;
        let acme = through(&at, "acme");
        for seq in 0..5 {
            let r = acme.append(0, &batch(stream, seq), 1).await.unwrap();
            assert_eq!(r.ack.copies, 1, "{:?}", r.ack);
        }
        assert_eq!(read(&acme, 0, stream).await.unwrap(), [0, 1, 2, 3, 4]);
        assert_eq!(acme.streams("acme/", 0).await.unwrap(), [stream]);
        let mut tail = acme.tail(0, stream, vec![]).await.unwrap();
        let next = tokio::time::timeout(Duration::from_secs(5), tail.next()).await;
        assert_eq!(next.unwrap().unwrap().unwrap().id.first_seq, 0);
        // no node at all
        let at = gateway_to(vec![dead], vec![tenant("acme", "acme/", true)]).await;
        let acme = through(&at, "acme");
        assert_eq!(
            ack(&acme, encode_append(1, &batch(stream, 0))).await.status,
            AckStatus::Unknown
        );
        let e = read(&acme, 0, stream).await.unwrap_err().to_string();
        assert!(e.contains("no node answered"), "{e}");
        let e = acme
            .tail(0, stream, vec![])
            .await
            .err()
            .unwrap()
            .to_string();
        assert!(e.contains("no node took the feed"), "{e}");
    }

    /// A gateway in front of the nodes at `nodes`, whose answers it waits 400 ms for.
    async fn gateway_to(nodes: Vec<Addr>, tokens: Vec<TokenConfig>) -> Addr {
        let gw = open_gw(config(&nodes, tokens, 400)).unwrap();
        let at = gw.spawn_listener(any()).await.unwrap();
        format!("tcp://{at}").parse().unwrap()
    }

    /// Something that takes a connection's hello as a node does and then answers no request
    /// (a node that hangs); `feeds`: it confirms a feed, then drops the connection (a node
    /// that dies under a feed).
    async fn stand_in(feeds: bool) -> Addr {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let at = l.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((s, _)) = l.accept().await {
                tokio::spawn(async move {
                    let (mut r, mut w) = s.into_split();
                    let mut buf = bytes::BytesMut::new();
                    while let Ok(Some(f)) = leader0_node::rpc::read_frame(&mut r, &mut buf).await {
                        let answer = match f.kind {
                            Kind::Hello => Kind::Ack,
                            Kind::Subscribe if feeds => Kind::Push,
                            _ => continue,
                        };
                        let mut out = bytes::BytesMut::new();
                        // (a hello is answered with the protocol: one below it is refused)
                        let body = match answer {
                            Kind::Ack => Bytes::copy_from_slice(
                                &leader0_node::proto::PEER_PROTOCOL.to_le_bytes(),
                            ),
                            _ => Bytes::new(),
                        };
                        Frame::new(answer, f.req_id, body).encode_into(&mut out);
                        w.write_all(&out).await.unwrap();
                        if answer == Kind::Push {
                            return;
                        }
                    }
                });
            }
        });
        format!("tcp://{at}").parse().unwrap()
    }

    /// A stream under `acme/` whose first node of `n` is node 0.
    fn first_at_0(n: u64) -> String {
        let at = |s: &String| xxhash_rust::xxh3::xxh3_64(s.as_bytes()) % n;
        let mut names = (0..).map(|i| format!("acme/session-{i}"));
        names.find(|s| at(s) == 0).unwrap()
    }

    /// Why: a node that takes connections and answers nothing is the failure a tenant must
    /// never see as a hang of its own: the gateway asks the next node before its timeout for
    /// that one is over (the tenant's own wait is no longer), and lets go of the connection (a
    /// hung one is not asked again as if it were fine). And a feed whose node dies under it must end with an error the reader sees, so
    /// that it opens another: a feed that just went quiet would look like an idle session.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_node_that_hangs_costs_less_than_a_timeout_and_a_feed_whose_node_dies_says_so() {
        let c = alone();
        let _node = start(&c).await;
        let tenants = || vec![tenant("acme", "acme/", true)];
        // the stream's first node hangs
        let mut nodes = vec![stand_in(false).await];
        nodes.extend(c.addrs.iter().cloned());
        let acme = through(&gateway_to(nodes, tenants()).await, "acme");
        let stream = first_at_0(2);
        let t = std::time::Instant::now();
        let r = acme.append(0, &batch(&stream, 0), 1).await.unwrap();
        assert!(r.ack.copies == 1, "{:?}", r.ack);
        assert!(
            t.elapsed() < Duration::from_millis(350),
            "the hung node held the append: {:?}",
            t.elapsed()
        );
        assert_eq!(read(&acme, 0, &stream).await.unwrap(), [0]);
        // a delete the hung node was sent is of unknown outcome, and no other node is asked:
        // applied again, it would delete a writer that started in between
        let delete = Control::Delete {
            stream: stream.clone(),
        };
        let e = acme.control(0, &delete).await.unwrap_err();
        assert!(format!("{e:#}").contains("outcome unknown"), "{e:#}");
        assert_eq!(read(&acme, 0, &stream).await.unwrap(), [0]);
        // the stream's first node confirms a feed and dies
        let mut nodes = vec![stand_in(true).await];
        nodes.extend(c.addrs.iter().cloned());
        let acme = through(&gateway_to(nodes, tenants()).await, "acme");
        let mut tail = acme.tail(0, &stream, vec![]).await.unwrap();
        let ended = tokio::time::timeout(Duration::from_secs(5), tail.next()).await;
        let e = ended.unwrap().unwrap().unwrap_err().to_string();
        assert!(
            e.contains("feed ended") && e.contains("node ended it"),
            "{e}"
        );
    }

    /// Raises this process's soft limit of open files to its hard limit, and says so if that
    /// holds fewer than `need`: a test that holds a connection per feed needs more than the
    /// 1,024 a runner or a shell starts a process with (feed 503, then 633 on CI, was refused
    /// for want of a descriptor, not by the bound it tests).
    fn open_files(need: u64) {
        let mut l = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        // SAFETY: getrlimit and setrlimit read and write the local struct only
        #[allow(unsafe_code)]
        let got = unsafe {
            if libc::getrlimit(libc::RLIMIT_NOFILE, &mut l) == 0 && l.rlim_cur < l.rlim_max {
                l.rlim_cur = l.rlim_max;
                libc::setrlimit(libc::RLIMIT_NOFILE, &l);
            }
            libc::getrlimit(libc::RLIMIT_NOFILE, &mut l) == 0
        };
        assert!(
            got && l.rlim_cur >= need,
            "{} open files at most, of {need} this test holds (`ulimit -Hn`)",
            l.rlim_cur
        );
    }

    /// Why: a connection is no tenant's until its hello says whose. Anything else first, and
    /// a hello with a token that is no tenant's, must get nothing, not even an error to
    /// probe with. And a tenant's connection carries a bounded number of feeds, each of
    /// which holds a connection to a node: the next is refused, not queued.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_connection_without_a_tenant_s_hello_gets_nothing_and_one_with_it_a_bounded_number_of_feeds()
     {
        use tokio::io::AsyncReadExt;
        // (each feed is a connection of the gateway's to the node, both ends in this process)
        open_files(4 * leader0_wire::serve::MAX_FEEDS_PER_CONN as u64);
        let c = alone();
        let _node = start(&c).await;
        let at = gateway_to(c.addrs.clone(), vec![tenant("acme", "acme/", true)]).await;
        let status = serde_json::to_vec(&Control::Status).unwrap();
        let hello = |token: &str| {
            let h = Hello {
                token: token.into(),
                node_id: None,
                incarnation: None,
                protocol: None,
            };
            Frame::new(Kind::Hello, 1, serde_json::to_vec(&h).unwrap().into())
        };
        for first in [Frame::new(Kind::Control, 1, status.into()), hello("nobody")] {
            let mut s = tokio::net::TcpStream::connect(at.to_string().trim_start_matches("tcp://"))
                .await
                .unwrap();
            let mut out = bytes::BytesMut::new();
            first.encode_into(&mut out);
            s.write_all(&out).await.unwrap();
            let mut answer = vec![];
            let n = tokio::time::timeout(Duration::from_secs(5), s.read_to_end(&mut answer)).await;
            assert_eq!(
                (n.unwrap().unwrap(), answer.len()),
                (0, 0),
                "closed, with no answer"
            );
        }
        // a tenant's connection: as many feeds as a node gives a connection, and no more
        let t = Duration::from_secs(5);
        let conn = leader0_node::transport::connect(&at, t).await.unwrap();
        conn.call(Kind::Hello, hello("acme").body, t).await.unwrap();
        let sub = serde_json::to_vec(&Subscribe {
            stream: "acme/session-1".into(),
            cursor: vec![],
        })
        .unwrap();
        let mut feeds = vec![];
        for i in 0..=leader0_wire::serve::MAX_FEEDS_PER_CONN {
            let mut rx = conn
                .subscribe(Kind::Subscribe, sub.clone().into(), 8)
                .await
                .unwrap();
            let first = tokio::time::timeout(t, rx.recv()).await;
            let first = first
                .unwrap_or_else(|_| panic!("feed {i} got no answer"))
                .unwrap();
            let want = match i < leader0_wire::serve::MAX_FEEDS_PER_CONN {
                true => Kind::Push,
                false => Kind::Error,
            };
            assert_eq!(first.kind, want, "feed {i}");
            feeds.push(rx);
        }
    }

    /// Why: each connection may open 1,024 feeds and each feed is a connection of the
    /// gateway's to a node: with neither the connections nor a tenant's feeds bounded, 64
    /// connections were 65,000 sockets on one node, which then cannot accept its peers. A
    /// gateway serves `max_conns` connections (the next waits, as at the HTTP door), and a
    /// tenant's token holds `tenant_feeds` feeds over all its connections (the next is
    /// refused); another tenant's are its own.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_gateway_bounds_its_connections_and_a_tenant_s_feeds_over_all_of_them() {
        let c = alone();
        let _node = start(&c).await;
        let mc = client(&c).await;
        mc.append(0, &batch("acme/s", 0), 1).await.unwrap();
        mc.append(0, &batch("bolt/s", 0), 1).await.unwrap();
        let tokens = vec![tenant("acme", "acme/", true), tenant("bolt", "bolt/", true)];
        let cfg = Config {
            max_conns: 2,
            tenant_feeds: 3,
            ..config(&c.addrs, tokens, 500)
        };
        let at = open_gw(cfg).unwrap().spawn_listener(any()).await.unwrap();
        let at: Addr = format!("tcp://{at}").parse().unwrap();
        let t = Duration::from_secs(5);
        let hello = |token: &str| {
            let h = Hello {
                token: token.into(),
                node_id: None,
                incarnation: None,
                protocol: None,
            };
            Bytes::from(serde_json::to_vec(&h).unwrap())
        };
        let sub = |stream: &str| {
            let sub = Subscribe {
                stream: stream.into(),
                cursor: vec![],
            };
            Bytes::from(serde_json::to_vec(&sub).unwrap())
        };
        let acme = leader0_node::transport::connect(&at, t).await.unwrap();
        acme.call(Kind::Hello, hello("acme"), t).await.unwrap();
        let bolt = leader0_node::transport::connect(&at, t).await.unwrap();
        bolt.call(Kind::Hello, hello("bolt"), t).await.unwrap();
        // a third connection waits for a place
        let third = leader0_node::transport::connect(&at, t).await.unwrap();
        let short = Duration::from_millis(500);
        let waits = third.call(Kind::Hello, hello("acme"), short).await;
        assert!(waits.is_err(), "a third connection of two was served");
        // the tenant's feeds: three, and its fourth is refused; the other tenant's is not
        let mut feeds = vec![];
        for i in 0..4 {
            let mut rx = acme
                .subscribe(Kind::Subscribe, sub("acme/s"), 8)
                .await
                .unwrap();
            let first = tokio::time::timeout(t, rx.recv()).await.unwrap().unwrap();
            let want = if i < 3 { Kind::Push } else { Kind::Error };
            assert_eq!(
                first.kind,
                want,
                "feed {i}: {:?}",
                String::from_utf8_lossy(&first.body)
            );
            feeds.push(rx);
        }
        let mut theirs = bolt
            .subscribe(Kind::Subscribe, sub("bolt/s"), 8)
            .await
            .unwrap();
        let first = tokio::time::timeout(t, theirs.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(first.kind, Kind::Push);
        // a connection that ends gives its place, and its feeds' places, back: the third
        // is served now (its hello was read when it was accepted), and has the tenant's feeds
        drop((feeds, acme));
        // (the feeds of a connection that went end a moment after it)
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            let mut rx = third
                .subscribe(Kind::Subscribe, sub("acme/s"), 8)
                .await
                .unwrap();
            let first = tokio::time::timeout(t, rx.recv()).await;
            let first = first.expect("no place after one was given back").unwrap();
            if first.kind == Kind::Push {
                break;
            }
            let why = String::from_utf8_lossy(&first.body).to_string();
            assert!(std::time::Instant::now() < deadline, "{why}");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Why: the SDK is what tenants run. A session written and read back with the SDK
    /// through the gateway, context extents on, must come back byte for byte, with nothing
    /// in the SDK that knows a gateway from a node.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn the_sdk_writes_and_reads_a_session_through_the_gateway() {
        let c = alone();
        let _node = start(&c).await;
        let (_gw, at) = gateway(&c, vec![tenant("acme", "acme/", true)]).await;
        let client = leader0_client::Client::connect(&[at.to_string()], "acme").unwrap();
        let mut p = client
            .producer("acme/session-1", "agent")
            .with_hook(leader0_client_agents::ExtentsWriter::default());
        p.set_extents(Some(Default::default()));
        let mut context = b"system prompt and tool schemas. ".repeat(200);
        let mut sent = vec![];
        for turn in 0..12u8 {
            context.extend(
                format!("turn {turn}: a message of this turn. ")
                    .repeat(20)
                    .as_bytes(),
            );
            p.send(turn as u64, &[], &context);
            p.sync().await.unwrap();
            sent.push(context.clone());
        }
        let mut r = client
            .consumer_at("acme/session-1", Default::default())
            .with_hook(leader0_client_agents::ExtentsReader::default());
        r.set_extents(true);
        let mut got = vec![];
        while got.len() < sent.len() {
            for e in r.poll(1 << 20).await.unwrap() {
                got.push(e.payload.to_vec());
            }
        }
        assert_eq!(got, sent);
        assert_eq!(client.streams("acme/").await.unwrap(), ["acme/session-1"]);
        assert!(client.delete("acme/session-1").await.unwrap() > 0);
        assert!(client.streams("acme/").await.unwrap().is_empty());
    }
}

mod props_tls {
    use super::*;
    use leader0_wire::serve::TlsConfig;

    /// A CA and a way to issue a node certificate for 127.0.0.1 and localhost under it: PEMs.
    struct Pki {
        ca: rcgen::Certificate,
        key: rcgen::KeyPair,
    }

    impl Pki {
        fn new(name: &str) -> Pki {
            let mut p = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
            p.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
            p.distinguished_name.push(rcgen::DnType::CommonName, name);
            let key = rcgen::KeyPair::generate().unwrap();
            Pki {
                ca: p.self_signed(&key).unwrap(),
                key,
            }
        }

        /// (certificate, key), as PEM.
        fn issue(&self) -> (String, String) {
            let names = vec!["localhost".to_string(), "127.0.0.1".to_string()];
            let p = rcgen::CertificateParams::new(names).unwrap();
            let key = rcgen::KeyPair::generate().unwrap();
            let cert = p.signed_by(&key, &self.ca, &self.key).unwrap();
            (cert.pem(), key.serialize_pem())
        }
    }

    /// The one CA of these tests: a process trusts one set of CAs (`transport::trust`), and
    /// under `cargo test` the tests share a process.
    static PKI: std::sync::LazyLock<Pki> = std::sync::LazyLock::new(|| Pki::new("the node's"));

    /// A node that serves and is dialed over TLS, its certificate in its directory.
    fn tls_node(pki: &Pki) -> (Alone, TlsConfig) {
        let mut c = alone();
        let dir = c._dir.path().to_path_buf();
        let (cert, key) = pki.issue();
        std::fs::write(dir.join("ca.pem"), pki.ca.pem()).unwrap();
        std::fs::write(dir.join("node.pem"), cert).unwrap();
        std::fs::write(dir.join("node.key"), key).unwrap();
        let tls = TlsConfig {
            cert: dir.join("node.pem"),
            key: dir.join("node.key"),
            ca: Some(dir.join("ca.pem")),
        };
        c.cfg.tls = Some(tls.clone());
        let secure = c.addrs[0].to_string().replace("tcp://", "tls://");
        c.addrs = vec![secure.parse().unwrap()];
        (c, tls)
    }

    /// Why: a tenant's token and its events cross the internet to the gateway. With `tls`
    /// the gateway's door must speak TLS with its certificate: a tenant that trusts the CA
    /// is served, and a client that does not speak TLS gets nothing.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_gateway_with_a_certificate_serves_tls_and_no_plain_client() {
        let (c, tls) = tls_node(&PKI);
        leader0_node::transport::trust(tls.ca.as_ref().unwrap()).unwrap();
        let _node = start(&c).await;
        let tokens = vec![TokenConfig {
            token: "acme".into(),
            prefixes: vec!["acme/".into()],
            read: true,
            write: true,
            append_bytes_per_s: None,
        }];
        let cfg = Config {
            tls: Some(tls),
            ..config(&c.addrs, tokens, 1000)
        };
        let at = open_gw(cfg).unwrap().spawn_listener(any()).await.unwrap();
        let log = LogId {
            stream: "acme/session-1".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let b = Batch::encode(&log, 0, &[(0, b"x")]).unwrap();
        let secure: Addr = format!("tls://127.0.0.1:{}", at.port()).parse().unwrap();
        let acme = MeshClient::new(vec![secure], "acme".into()).unwrap();
        assert!(acme.append(0, &b, 1).await.unwrap().ack.copies == 1);
        assert_eq!(acme.streams("acme/", 0).await.unwrap(), ["acme/session-1"]);
        let plain: Addr = format!("tcp://127.0.0.1:{}", at.port()).parse().unwrap();
        let plain = MeshClient::new(vec![plain], "acme".into()).unwrap();
        assert!(plain.streams("acme/", 0).await.is_err());
    }
}

/// The frames door of `cfg` with the operator's tokens.
fn open_gw(
    cfg: leader0_gateway::Config,
) -> anyhow::Result<std::sync::Arc<leader0_gateway::frames::Gateway>> {
    leader0_gateway::frames::Gateway::open(cfg)
}
