//! One node over TCP, on its own: what its clients see of its frames, its feeds, its limits, its
//! TLS and its lists.
// (it runs on the real clock: the seam is the crate's own code)
#![allow(clippy::disallowed_methods)]

use bytes::Bytes;
use leader0_node::client::MeshClient;
use leader0_node::node::{LocalNode, NodeConfig};
use leader0_node::proto::*;
use leader0_node::transport::Addr;
use std::sync::Arc;
use std::time::Duration;

struct Cluster {
    cfgs: Vec<NodeConfig>,
    addrs: Vec<Addr>,
    /// Each node's port, held for as long as the cluster is, so no other test takes it before
    /// the node listens on it or while it is stopped: bound with SO_REUSEADDR (as the node
    /// binds) but not listening, so a node not started, or stopped, refuses connections.
    _reserved: Vec<tokio::net::TcpSocket>,
    _dir: tempfile::TempDir,
}

/// The longest a test that asks what a step does, not how soon, waits for it: a peer's answer
/// (its fdatasync included, which a loaded runner took longer than the suite's 500 ms), a
/// client's request, an append's attempts. A step that stalls still fails, at this.
const PATIENCE: Duration = Duration::from_secs(120);

/// A node on its own, on a port of its own.
fn alone() -> Cluster {
    let dir = tempfile::tempdir().unwrap();
    let s = tokio::net::TcpSocket::new_v4().unwrap();
    s.set_reuseaddr(true).unwrap();
    s.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let at = s.local_addr().unwrap();
    let mut c =
        leader0_node::test_util::single(0, "a", dir.path().join("n0"), "secret-token".into());
    c.dedup_window_ms = Some(300_000); // (off unless configured: these drop duplicates)
    c.listen_tcp = Some(at);
    c.rpc_timeout_ms = 500;
    c.segment_size = 1 << 20;
    Cluster {
        cfgs: vec![c],
        addrs: vec![format!("tcp://{at}").parse().unwrap()],
        _reserved: vec![s],
        _dir: dir,
    }
}

async fn start(c: &Cluster, i: usize) -> Arc<LocalNode> {
    let node = LocalNode::open(c.cfgs[i].clone()).await.unwrap();
    node.spawn_listeners().await.unwrap();
    node
}

async fn client(c: &Cluster) -> Arc<MeshClient> {
    let mc = MeshClient::new(c.addrs.clone(), "secret-token".into()).unwrap();
    // keep failing tests fast
    let mc = Arc::into_inner(mc).unwrap();
    let mut mc = mc;
    mc.rpc_timeout = Duration::from_millis(2000);
    mc.append_deadline = Duration::from_secs(3);
    // the tests name the node that answers: no twin sent to the next (`hedge_after`)
    mc.hedge_after = mc.rpc_timeout;
    Arc::new(mc)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn clients_cannot_replicate_and_bad_tokens_are_refused() {
    let c = alone();
    start(&c, 0).await;
    let mc = client(&c).await;
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    let b = Batch::encode(&log, 0, &[(1, b"x")]).unwrap();
    let e = mc
        .call(0, Kind::Replicate, encode_replicate(0, &b))
        .await
        .unwrap_err()
        .to_string();
    assert!(e.contains("this binary runs one node"), "{e}");
    let bad = MeshClient::new(c.addrs.clone(), "wrong".into()).unwrap();
    assert!(bad.control(0, &Control::Status).await.is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restart_recovers_from_wal() {
    let c = alone();
    let cfg = c.cfgs[0].clone();
    {
        let node = LocalNode::open(cfg.clone()).await.unwrap();
        for i in 0..5u64 {
            let log = LogId {
                stream: "s".into(),
                writer: "w".into(),
                epoch: 1,
            };
            let a = node
                .append(1, Batch::encode(&log, i, &[(i, b"p")]).unwrap())
                .await;
            assert!(a.is_success());
        }
        drop(node);
    }
    tokio::time::sleep(Duration::from_millis(100)).await; // WAL thread releases lock
    let node = LocalNode::open(cfg).await.unwrap();
    assert_eq!(node.store.totals().1, 5);
    assert_eq!(node.store.frontiers(None)[0].contiguous, 5);
}

/// A live feed starts when `subscribe` returns, not whenever the node gets round to it: the
/// node confirms the feed's starting point, so a batch written right after subscribing is never
/// taken for history and skipped.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_node_confirms_a_feed_before_it_carries_anything() {
    let c = alone();
    start(&c, 0).await;
    let t = Duration::from_secs(2);
    let conn = leader0_node::transport::connect(&c.addrs[0], t)
        .await
        .unwrap();
    let hello = Hello {
        token: "secret-token".into(),
        node_id: None,
        incarnation: None,
        protocol: None,
    };
    conn.call(Kind::Hello, serde_json::to_vec(&hello).unwrap().into(), t)
        .await
        .unwrap();
    for cursor in [vec![], vec![("w".to_string(), 1, 0)]] {
        let sub = Subscribe {
            stream: "s".into(),
            cursor,
        };
        let mut rx = conn
            .subscribe(Kind::Subscribe, serde_json::to_vec(&sub).unwrap().into(), 8)
            .await
            .unwrap();
        let f = tokio::time::timeout(t, rx.recv())
            .await
            .expect("no confirmation with nothing written")
            .unwrap();
        assert!(f.body.is_empty(), "a start marker, not a batch");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cursor_read_over_rpc_answers_in_frames_that_fit() {
    // a reader asking for "everything" over a backlog larger than a frame gets it in steps:
    // one oversized answer would be refused by its own transport, and the reader would stall
    let mut c = alone();
    c.cfgs[0].segment_size = 64 << 20;
    let _node = start(&c, 0).await;
    let mc = client(&c).await;
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    let big = vec![7u8; 1 << 20];
    for seq in 0..20 {
        let b = Batch::encode(&log, seq, &[(seq, &big[..])]).unwrap();
        mc.append(0, &b, 1).await.unwrap();
    }
    let ControlResp::Cursor {
        cursor: Some(start),
        ..
    } = mc
        .control(
            0,
            &Control::CursorAt {
                stream: "s".into(),
                time_ms: 0,
            },
        )
        .await
        .unwrap()
    else {
        panic!("no cursor")
    };
    assert_eq!(start, [("w".to_string(), 1, 0)], "the stream's start");
    let read = Control::ReadCursor {
        stream: "s".into(),
        cursor: start,
        max_bytes: u32::MAX,
        times: false,
    };
    let f = mc
        .call(
            0,
            Kind::Control,
            Bytes::from(serde_json::to_vec(&read).unwrap()),
        )
        .await
        .unwrap();
    assert_eq!(f.kind, Kind::Batches);
    let mut body = &f.body[..];
    let mut n = 0;
    while !body.is_empty() {
        let len = u32::from_le_bytes(body[..4].try_into().unwrap()) as usize;
        body = &body[4 + len..];
        n += 1;
    }
    assert!((1..20).contains(&n), "{n} of 20 batches in one answer");
    assert!(
        f.body.len() <= MAX_FRAME_BYTES / 2 + (1 << 21),
        "{}",
        f.body.len()
    );
    // a reader's cursor is honoured: from seq 19 only the last batch comes back
    let read = Control::ReadCursor {
        stream: "s".into(),
        cursor: vec![("w".to_string(), 1, 19)],
        max_bytes: u32::MAX,
        times: false,
    };
    let f = mc
        .call(
            0,
            Kind::Control,
            Bytes::from(serde_json::to_vec(&read).unwrap()),
        )
        .await
        .unwrap();
    let len = u32::from_le_bytes(f.body[..4].try_into().unwrap()) as usize;
    assert_eq!(f.body.len(), 4 + len, "one batch");
    assert_eq!(Batch::parse(f.body.slice(4..)).unwrap().id.first_seq, 19);
    // repair's FetchLog answers within a frame the same way
    let fetch = Control::FetchLog {
        log,
        from_seq: 0,
        max_bytes: u32::MAX,
        times: false,
        end: None,
    };
    let f = mc
        .call(
            0,
            Kind::Control,
            Bytes::from(serde_json::to_vec(&fetch).unwrap()),
        )
        .await
        .unwrap();
    assert_eq!(f.kind, Kind::Batches);
    assert!(
        (1..=MAX_FRAME_BYTES / 2 + (1 << 21)).contains(&f.body.len()),
        "{}",
        f.body.len()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_live_subscriber_gets_a_logs_batches_that_land_out_of_order() {
    // A replica can store a log's seq 1 before seq 0 (its replicate requests run
    // concurrently). A subscriber that was already listening must still get seq 0: the feed
    // joins a log that is new to it at its start, not at the first batch that happens to land.
    let c = alone();
    let n = start(&c, 0).await;
    let mc = client(&c).await;
    let mut live = live_from_now(&mc, 0, "s").await;
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    for seq in [1, 0, 2] {
        let b = Batch::encode(&log, seq, &[(seq, b"x")]).unwrap();
        assert!(n.append(1, b).await.is_success());
    }
    let mut got = vec![];
    for _ in 0..3 {
        got.push(pushed(&mut live, Duration::from_secs(5)).await.id.first_seq);
    }
    assert_eq!(got, [0, 1, 2]);
}

/// A live feed of `stream` from now on node `node` (a feed of several streams, of one): it
/// joins each writer log at its live start (`Node::many_feed`, `in_log_order`).
async fn live_from_now(mc: &MeshClient, node: usize, stream: &str) -> leader0_node::client::Many {
    let mut feed = mc.subscribe_many(node, &[stream.into()]).await.unwrap();
    match feed.next().await {
        Some(Ok(leader0_node::client::Fed::Changed(c))) => assert_eq!(c.added, [stream]),
        other => panic!("not the feed's answer: {other:?}"),
    }
    feed
}

/// The next batch a live feed pushes, within `t`.
async fn pushed(feed: &mut leader0_node::client::Many, t: Duration) -> Batch {
    match tokio::time::timeout(t, feed.next()).await {
        Ok(Some(Ok(leader0_node::client::Fed::Batch(b)))) => b,
        other => panic!(
            "the feed stalled or ended: {:?}",
            other.map(|o| o.map(|r| r.is_ok()))
        ),
    }
}

/// A live feed that joins a log behind a gap (a node made its batches durable out of order, as
/// pipelined appends and repair do) must carry the batches past the gap once it fills: the
/// client joins the log at the first batch it sees and waits for each next one in sequence.
/// The feed used to skip batches durable before it started, so the client held everything
/// after them for good. Found by crates/models/src/livefeed.rs (MC_livefeed_skip).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_live_feed_that_joins_behind_a_gap_delivers_everything_after_it() {
    let c = alone();
    let node = start(&c, 0).await;
    let mc = client(&c).await;
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    let b = |seq: u64| Batch::encode(&log, seq, &[(seq, b"x")]).unwrap();
    for seq in [0, 1, 3] {
        assert!(node.append(1, b(seq)).await.is_success());
    }
    let mut sub = live_from_now(&mc, 0, "s").await;
    for seq in [2, 4] {
        assert!(node.append(1, b(seq)).await.is_success());
    }
    let mut got = vec![];
    while got.len() < 3 {
        got.push(pushed(&mut sub, Duration::from_secs(2)).await.id.first_seq);
    }
    assert_eq!(got, vec![2, 3, 4]);
}

mod props_tokens {
    use super::*;

    /// Why: a live feed is not a request that ends: it is a task that walks the node's log for
    /// as long as its connection lives. A connection that could open them without bound could
    /// take a node's CPU for one tenant's streams; it carries a bounded number, and the next is
    /// refused, not queued.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_connection_carries_a_bounded_number_of_live_feeds() {
        let c = alone();
        start(&c, 0).await;
        let t = Duration::from_secs(5);
        let conn = leader0_node::transport::connect(&c.addrs[0], t)
            .await
            .unwrap();
        let hello = Hello {
            token: "secret-token".into(),
            node_id: None,
            incarnation: None,
            protocol: None,
        };
        conn.call(Kind::Hello, serde_json::to_vec(&hello).unwrap().into(), t)
            .await
            .unwrap();
        let sub = serde_json::to_vec(&Subscribe {
            stream: "s".into(),
            cursor: vec![],
        })
        .unwrap();
        let mut feeds = vec![];
        for i in 0..=leader0_node::node::MAX_FEEDS_PER_CONN {
            let mut rx = conn
                .subscribe(Kind::Subscribe, sub.clone().into(), 8)
                .await
                .unwrap();
            let first = tokio::time::timeout(t, rx.recv()).await;
            let first = first
                .unwrap_or_else(|_| panic!("feed {i} got no answer"))
                .unwrap();
            let want = if i < leader0_node::node::MAX_FEEDS_PER_CONN {
                Kind::Push
            } else {
                Kind::Error
            };
            assert_eq!(first.kind, want, "feed {i}");
            feeds.push(rx);
        }
    }
}

mod props_tls {
    use super::*;
    use leader0_node::node::TlsConfig;
    use tokio_rustls::rustls;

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
    static PKI: std::sync::LazyLock<Pki> = std::sync::LazyLock::new(|| Pki::new("the cluster's"));

    type Change = Box<dyn Fn(&mut NodeConfig)>;

    /// A cluster of `n` nodes that serve and dial TLS, its certificates in its directory.
    fn tls_alone(pki: &Pki) -> (Cluster, TlsConfig) {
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
        let secure = |a: &str| a.replace("tcp://", "tls://");
        for cfg in &mut c.cfgs {
            cfg.tls = Some(tls.clone());
        }
        c.addrs = (c.addrs.iter())
            .map(|a| secure(&a.to_string()).parse().unwrap())
            .collect();
        (c, tls)
    }

    /// A TLS handshake with the node at `addr` as `name`, trusting `ca` (PEM): the certificate
    /// it served (DER), or why the handshake failed.
    async fn handshake(addr: &Addr, name: &str, ca: &str) -> Result<Vec<u8>, String> {
        use rustls::pki_types::{CertificateDer, ServerName, pem::PemObject};
        let mut roots = rustls::RootCertStore::empty();
        for c in CertificateDer::pem_slice_iter(ca.as_bytes()) {
            roots.add(c.unwrap()).unwrap();
        }
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let cfg = rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
        let port = addr.to_string().rsplit_once(':').unwrap().1.to_string();
        let s = tokio::net::TcpStream::connect(format!("127.0.0.1:{port}"))
            .await
            .unwrap();
        let name = ServerName::try_from(name.to_string()).unwrap();
        let c = tokio_rustls::TlsConnector::from(Arc::new(cfg));
        let s = c.connect(name, s).await.map_err(|e| e.to_string())?;
        Ok(s.get_ref().1.peer_certificates().unwrap()[0].to_vec())
    }

    fn der(pem: &str) -> Vec<u8> {
        use rustls::pki_types::{CertificateDer, pem::PemObject};
        CertificateDer::from_pem_slice(pem.as_bytes())
            .unwrap()
            .to_vec()
    }

    /// Why: certificates expire, and a node restart to take a new one is an outage of that
    /// node. A certificate and key replaced on disk are served to the next connection; one
    /// half-replaced or damaged leaves the node serving the pair it has, not refusing everyone.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_certificate_replaced_on_disk_is_served_and_a_broken_one_is_not() {
        let pki = &*PKI;
        let (c, tls) = tls_alone(pki);
        let _n = start(&c, 0).await;
        let ca = pki.ca.pem();
        let served = || handshake(&c.addrs[0], "localhost", &ca);
        let first = std::fs::read_to_string(&tls.cert).unwrap();
        assert_eq!(served().await.unwrap(), der(&first));
        // the next one: its certificate first (the key on disk is still the old one's)
        let (cert, key) = pki.issue();
        tokio::time::sleep(Duration::from_millis(20)).await; // (a later modification time)
        std::fs::write(&tls.cert, &cert).unwrap();
        assert_eq!(served().await.unwrap(), der(&first), "not half a pair");
        std::fs::write(&tls.key, &key).unwrap();
        assert_eq!(served().await.unwrap(), der(&cert));
        // damaged: the pair it has goes on serving
        tokio::time::sleep(Duration::from_millis(20)).await;
        std::fs::write(&tls.cert, "not a certificate").unwrap();
        assert_eq!(served().await.unwrap(), der(&cert));
        std::fs::remove_file(&tls.key).unwrap();
        assert_eq!(served().await.unwrap(), der(&cert));
    }

    /// Why: a config that cannot work must not start: a certificate that does not read is said
    /// at the start.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_tls_config_that_cannot_hold_is_refused_at_the_open() {
        let pki = &*PKI;
        let (c, _) = tls_alone(pki);
        let cases: Vec<(&str, Change)> = vec![
            (
                "a certificate that is not there",
                Box::new(|c| c.tls.as_mut().unwrap().cert = "/nowhere/node.pem".into()),
            ),
            (
                "a key that is the certificate",
                Box::new(|c| {
                    let t = c.tls.as_mut().unwrap();
                    t.key = t.cert.clone();
                }),
            ),
        ];
        for (why, change) in cases {
            let mut cfg = c.cfgs[0].clone();
            change(&mut cfg);
            let r = async {
                let node = LocalNode::open(cfg).await?;
                node.spawn_listeners().await
            };
            assert!(r.await.is_err(), "{why}");
        }
        // (a node alone, with no CA: it serves TLS and dials no one)
        let (one, _) = tls_alone(pki);
        let mut cfg = one.cfgs[0].clone();
        cfg.tls.as_mut().unwrap().ca = None;
        let node = LocalNode::open(cfg).await.unwrap();
        node.spawn_listeners().await.unwrap();
    }
}

mod model_metrics {
    use super::*;
    use std::collections::BTreeMap;

    /// A metric's series, by their labels (or `""` unlabelled).
    fn series(m: &str, name: &str) -> BTreeMap<String, f64> {
        (m.lines())
            .filter_map(|l| {
                let rest = l.strip_prefix(name)?;
                let (labels, v) = match rest.strip_prefix('{') {
                    Some(r) => r.rsplit_once("} ")?,
                    None => ("", rest.strip_prefix(' ')?),
                };
                Some((labels.to_string(), v.parse().ok()?))
            })
            .collect()
    }

    fn one(m: &str, name: &str, labels: &str) -> f64 {
        series(m, name)[labels]
    }

    fn batch(stream: &str, seq: u64) -> Bytes {
        let log = LogId {
            stream: stream.into(),
            writer: "w".into(),
            epoch: 1,
        };
        // (two events, sequences 2 seq and 2 seq + 1: a count of events is not one of batches)
        let e = format!("event {seq}");
        Batch::encode(
            &log,
            2 * seq,
            &[(seq, e.as_bytes()), (seq, b"and one more")],
        )
        .unwrap()
    }

    /// Why: who is connected and what they ask, and how it goes: a token that does not
    /// authenticate was invisible (a client misconfigured after a rotation), and what readers
    /// fetch per stream replaces Redpanda's consume bytes once the archivers read Leader0.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn requests_connections_and_what_readers_fetched_are_counted() {
        let c = alone();
        let n0 = start(&c, 0).await;
        let mc = client(&c).await;
        let mut sub = mc.tail(0, "s", vec![]).await.unwrap();
        let mut sent = 0.0;
        for seq in 0..3 {
            let b = batch("s", seq);
            sent += b.len() as f64;
            assert!(mc.append(0, &b, 1).await.unwrap().ack.is_success());
        }
        for _ in 0..3 {
            sub.next().await.unwrap().unwrap();
        }
        let fetched = |n: &LocalNode| one(&n.metrics(), "leader0_read_bytes_total", "stream=\"*\"");
        assert_eq!(fetched(&n0), sent, "a feed's batches");
        let cursor = Control::ReadCursor {
            stream: "s".into(),
            cursor: vec![],
            max_bytes: 1 << 20,
            times: false,
        };
        let f = mc
            .call(
                0,
                Kind::Control,
                Bytes::from(serde_json::to_vec(&cursor).unwrap()),
            )
            .await
            .unwrap();
        assert_eq!(f.body.len() as f64, sent + 3.0 * 4.0);
        assert_eq!(fetched(&n0), 2.0 * sent + 12.0, "and a cursor read's frame");
        let read = Control::Read {
            stream: "s".into(),
            from_time_us: 0,
            limit: 10,
        };
        let ControlResp::Read { events, .. } = mc.control(0, &read).await.unwrap() else {
            panic!()
        };
        assert_eq!(events.len(), 6);
        assert!(mc.control(0, &Control::Status).await.is_ok());
        let bad = MeshClient::new(c.addrs.clone(), "wrong".into()).unwrap();
        assert!(bad.control(0, &Control::Status).await.is_err());
        let m = n0.metrics();
        let req = |kind: &str, outcome: &str| {
            one(
                &m,
                "leader0_requests_total",
                &format!("kind=\"{kind}\",outcome=\"{outcome}\""),
            )
        };
        assert_eq!(req("append", "ok"), 3.0, "{m}");
        assert_eq!(req("subscribe", "ok"), 1.0, "{m}");
        assert_eq!(req("read", "ok"), 2.0, "{m}");
        assert_eq!(req("control", "ok"), 1.0, "{m}");
        assert_eq!(req("hello", "unauthenticated"), 1.0, "{m}");
        assert!(req("hello", "ok") >= 1.0, "{m}");
        // (every kind by every outcome: hello, append, replicate, read, commit, control,
        // subscribe, hash_only)
        assert_eq!(series(&m, "leader0_requests_total").len(), 8 * 4);
        let read = one(&m, "leader0_read_bytes_total", "stream=\"*\"") - 2.0 * sent - 12.0;
        assert!(read > 3.0 * 7.0, "and a read's answer (its events): {m}");
        assert!(
            one(&m, "leader0_connections", "role=\"client\"") >= 1.0,
            "{m}"
        );
        assert_eq!(one(&m, "leader0_connections", "role=\"peer\""), 0.0, "{m}");
        drop((sub, mc, bad));
        let t = std::time::Instant::now();
        while one(&n0.metrics(), "leader0_connections", "role=\"client\"") > 0.0 {
            assert!(
                t.elapsed() < Duration::from_secs(10),
                "a closed connection is not counted"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

mod props_memory {
    use super::*;
    use leader0_node::rpc::RpcClient;

    async fn connect(c: &Cluster, i: usize) -> RpcClient {
        let t = Duration::from_secs(5);
        let conn = leader0_node::transport::connect(&c.addrs[i], t)
            .await
            .unwrap();
        let hello = Hello {
            token: "secret-token".into(),
            node_id: None,
            incarnation: None,
            protocol: None,
        };
        conn.call(Kind::Hello, serde_json::to_vec(&hello).unwrap().into(), t)
            .await
            .unwrap();
        conn
    }

    fn batch(stream: &str, writer: &str, seq: u64, size: usize) -> Bytes {
        let log = LogId {
            stream: stream.into(),
            writer: writer.into(),
            epoch: 1,
        };
        Batch::encode(&log, seq, &[(seq, &vec![seq as u8; size][..])]).unwrap()
    }

    /// Why: an answer is one frame. A fetch of more batches than a frame holds answers with
    /// those that fit, and a frame that is no request is an error, not a node that guesses.
    #[tokio::test]
    async fn a_fetch_answers_within_a_frame_and_a_frame_that_is_no_request_is_refused() {
        let mut c = alone();
        (c.cfgs[0].target_copies, c.cfgs[0].segment_size) = (1, 32 << 20);
        start(&c, 0).await;
        let conn = connect(&c, 0).await;
        let t = Duration::from_secs(30);
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        for seq in 0..3 {
            let body = encode_append(1, &batch("s", "w", seq, 6 << 20));
            let ack = Ack::decode(conn.call(Kind::Append, body, t).await.unwrap().body).unwrap();
            assert!(ack.is_success());
        }
        let ids = (0..3)
            .map(|first_seq| BatchId {
                log: log.clone(),
                first_seq,
            })
            .collect();
        let ask = Bytes::from(serde_json::to_vec(&Control::Fetch { ids }).unwrap());
        let f = conn.call(Kind::Control, ask, t).await.unwrap();
        assert!(
            f.body.len() <= MAX_FRAME_BYTES && f.body.len() > 12 << 20,
            "{}",
            f.body.len()
        );
        // two batches that together are a few hundred bytes under a frame: with the answer's
        // own header they are over it, so the answer is the first
        let big = (8 << 20) - 400;
        let log = LogId {
            stream: "t".into(),
            ..log
        };
        for seq in 0..2 {
            let body = encode_append(1, &batch("t", "w", seq, big));
            let ack = Ack::decode(conn.call(Kind::Append, body, t).await.unwrap().body).unwrap();
            assert!(ack.is_success());
        }
        let ids = (0..2)
            .map(|first_seq| BatchId {
                log: log.clone(),
                first_seq,
            })
            .collect();
        let ask = Bytes::from(serde_json::to_vec(&Control::Fetch { ids }).unwrap());
        let f = conn.call(Kind::Control, ask, t).await.unwrap();
        assert!(
            f.body.len() > big && f.body.len() <= MAX_FRAME_BYTES - 1024,
            "{}",
            f.body.len()
        );
        // and two that with their lengths are exactly what an answer may hold: both
        let over = batch("u", "w", 0, 0).len();
        let first = (8 << 20) - 600;
        let second = MAX_FRAME_BYTES - 1024 - 4 - (first + over) - over;
        let log = LogId {
            stream: "u".into(),
            ..log
        };
        for (seq, size) in [(0, first), (1, second)] {
            let body = encode_append(1, &batch("u", "w", seq, size));
            let ack = Ack::decode(conn.call(Kind::Append, body, t).await.unwrap().body).unwrap();
            assert!(ack.is_success());
        }
        let ids = (0..2)
            .map(|first_seq| BatchId {
                log: log.clone(),
                first_seq,
            })
            .collect();
        let ask = Bytes::from(serde_json::to_vec(&Control::Fetch { ids }).unwrap());
        let f = conn.call(Kind::Control, ask, t).await.unwrap();
        assert_eq!(f.body.len(), MAX_FRAME_BYTES - 1020);
        let e = conn.call(Kind::Ack, Bytes::new(), t).await.unwrap_err();
        assert!(e.to_string().contains("unexpected frame"), "{e}");
    }

    /// Why: until its hello is read a connection is anyone's. A first frame may claim no more
    /// than a hello needs: before, anyone who could reach the port could have the node hold
    /// 16 MiB per connection for as long as a hello may take.
    #[tokio::test]
    async fn a_first_frame_larger_than_a_hello_closes_the_connection() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let c = alone();
        start(&c, 0).await;
        let at = c.addrs[0].to_string();
        let mut s = tokio::net::TcpStream::connect(at.trim_start_matches("tcp://"))
            .await
            .unwrap();
        let claim = (leader0_node::node::MAX_HELLO_BYTES + 1) as u32;
        s.write_all(&claim.to_le_bytes()).await.unwrap();
        // closed on the length alone: nothing of the frame was sent
        let mut b = [0u8; 1];
        let end = tokio::time::timeout(Duration::from_secs(2), s.read(&mut b)).await;
        assert!(matches!(end, Ok(Ok(0)) | Ok(Err(_))), "{end:?}");
        // and a hello still gets in
        connect(&c, 0).await;
    }

    /// Why: a reader that stops reading must cost the node what its connection may queue, and
    /// nobody else anything: other connections are served meanwhile, and when the reader
    /// reads again its feeds and answers all arrive (a meter that leaked would stall them).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_reader_that_stops_reading_stalls_only_itself_and_loses_nothing() {
        let mut c = alone();
        c.cfgs[0].target_copies = 1;
        c.cfgs[0].segment_size = 8 << 20;
        start(&c, 0).await;
        let mc = client(&c).await;
        let (n, size) = (40u64, 1 << 20);
        for seq in 0..n {
            let r = mc.append(0, &batch("s", "w", seq, size), 1).await.unwrap();
            assert!(r.ack.is_success());
        }
        // 40 MiB of batches, wanted by 8 feeds and 8 reads at once on a connection that takes
        // none of it: more than a connection may queue (`CONN_OUT_BYTES`), several times over
        let stalled = connect(&c, 0).await;
        let sub = Subscribe {
            stream: "s".into(),
            cursor: vec![],
        };
        let sub = Bytes::from(serde_json::to_vec(&sub).unwrap());
        let mut feeds = vec![];
        for _ in 0..8 {
            feeds.push(
                stalled
                    .subscribe(Kind::Subscribe, sub.clone(), 1)
                    .await
                    .unwrap(),
            );
        }
        let read = Control::ReadCursor {
            stream: "s".into(),
            cursor: vec![],
            max_bytes: 8 << 20,
            times: false,
        };
        let read = Bytes::from(serde_json::to_vec(&read).unwrap());
        let reads: Vec<_> = (0..8)
            .map(|_| stalled.call(Kind::Control, read.clone(), Duration::from_secs(60)))
            .collect();
        tokio::time::sleep(Duration::from_millis(300)).await;
        // another connection is served
        let r = mc.append(0, &batch("s", "w", n, 100), 1).await.unwrap();
        assert!(r.ack.is_success());
        assert!(matches!(
            mc.control(0, &Control::Status).await.unwrap(),
            ControlResp::Status(_)
        ));
        // the reader reads again: every feed carries every batch, and every read is answered
        let all = feeds.into_iter().map(|mut rx| async move {
            let mut got = 0;
            while got < n + 1 {
                let f = tokio::time::timeout(Duration::from_secs(30), rx.recv()).await;
                let f = f.expect("a feed stalled").expect("a feed ended");
                got += !f.body.is_empty() as u64;
            }
        });
        let (_, answers) = tokio::join!(
            futures::future::join_all(all),
            futures::future::join_all(reads)
        );
        for a in answers {
            assert_eq!(a.unwrap().kind, Kind::Batches);
        }
    }

    /// Why: `hot_streams_bytes` is what the streams in RAM may cost, and it held only at the
    /// end of a retention pass: between passes every stream written or read stayed. The node
    /// now looks every `RELIEF_MS`: with no pass at all, the streams in RAM come back under
    /// the budget (plus those of the active segment, which cannot leave), and each still reads.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn streams_leave_ram_between_passes_once_they_cost_more_than_the_budget() {
        let mut c = alone();
        c.cfgs[0].target_copies = 1;
        // 32 streams' worth; a 1 MiB segment holds 15 batches of 64 KiB
        c.cfgs[0].hot_streams_bytes = 32 * (1024 + 512);
        let node = start(&c, 0).await;
        let mc = client(&c).await;
        let (n, size) = (300u64, 64 << 10);
        let settled = |node: Arc<LocalNode>| async move {
            let deadline = std::time::Instant::now() + Duration::from_secs(10);
            loop {
                let hot = node.store.hot_stats().hot;
                // the budget, an eighth over it before the node looks, the active segment's
                if hot <= 32 + 4 + 16 {
                    return;
                }
                assert!(std::time::Instant::now() < deadline, "{hot} streams in RAM");
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        };
        for j in 0..n {
            let r = mc
                .append(0, &batch(&format!("s{j}"), "w", 0, size), 1)
                .await
                .unwrap();
            assert!(r.ack.is_success());
        }
        settled(node.clone()).await;
        // read back, every one from disk: they do not pile up in RAM either
        for j in 0..n {
            let stream = format!("s{j}");
            let (got, _) = node
                .store
                .read_cursor(&stream, &Default::default(), 1 << 20)
                .unwrap();
            assert_eq!(got.len(), 1, "{stream}");
        }
        settled(node).await;
    }

    /// Why: a node decompresses a client's lz4 block before it acknowledges it (to refuse
    /// one that does not decompress), and a block of zeros a thousandth of its length
    /// would make each request in flight hold its whole raw length while its frame paid a
    /// kilobyte: 32 MiB a request, whatever `inflight_bytes` says. A compressed append is
    /// charged its raw length too, so the budget bounds what the node decompresses at once.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn compressed_appends_in_flight_are_charged_their_raw_length() {
        let mut c = alone();
        let (budget, raw) = (3 << 20, 1 << 20);
        c.cfgs[0].target_copies = 1;
        c.cfgs[0].inflight_bytes = budget;
        // the appends wait for their fsync while the test holds it: they stay in flight
        let hold = Arc::new(std::sync::Mutex::new(()));
        c.cfgs[0].storage_failpoints.hold_data_sync = Some(hold.clone());
        let nodes = [start(&c, 0).await];
        // (the syncs held on a thread of their own until the test lets go)
        let (go, gone) = std::sync::mpsc::channel::<()>();
        let (held, holding) = std::sync::mpsc::channel();
        let holder = std::thread::spawn(move || {
            let _g = hold.lock().unwrap();
            held.send(()).unwrap();
            let _ = gone.recv();
        });
        holding.recv().unwrap();
        let zeros = vec![0u8; raw];
        let mut tasks = vec![];
        for k in 0..8 {
            let conn = connect(&c, 0).await;
            let log = LogId {
                stream: "s".into(),
                writer: format!("w{k}"),
                epoch: 1,
            };
            let z = Batch::encode_compressed(&log, 0, &[(0, b"", &zeros[..])]).unwrap();
            assert!(z.len() < raw / 100, "{} bytes", z.len());
            tasks.push(tokio::spawn(async move {
                conn.call(Kind::Append, encode_append(1, &z), PATIENCE)
                    .await
                    .unwrap()
            }));
        }
        let t = std::time::Instant::now();
        while nodes[0].admitted_bytes().0 < 2 * raw {
            assert!(
                t.elapsed() < Duration::from_secs(20),
                "{} bytes charged for the appends in flight",
                nodes[0].admitted_bytes().0
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
        let held = nodes[0].admitted_bytes().0;
        assert!(held <= budget, "{held} bytes in flight over {budget}");
        go.send(()).unwrap();
        holder.join().unwrap();
        for t in tasks {
            let ack = Ack::decode(t.await.unwrap().body).unwrap();
            assert!(ack.status == AckStatus::Ok, "{ack:?}");
        }
        assert_eq!(nodes[0].admitted_bytes(), (0, 0), "all of it is given back");
    }
}

mod props_list {
    use super::*;
    use leader0_node::node::StreamConfig;

    fn batch(stream: &str, seq: u64) -> Bytes {
        let log = LogId {
            stream: stream.into(),
            writer: "w".into(),
            epoch: 1,
        };
        Batch::encode(&log, seq, &[(seq, b"x")]).unwrap()
    }

    /// Why: a tenant's finished sessions are idle on disk, each a summary, and past their
    /// age limit until something reads them. A list loaded every one of them into RAM to
    /// trim it before it named the next: one request did as many index reads as the tenant
    /// has expired sessions, whatever `hot_streams_bytes`, and its peers' did the same and
    /// timed out. Whether an idle stream is past its limit is in its summary: the list
    /// passes over it there, and loads nothing.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_list_passes_over_expired_idle_streams_without_loading_them() {
        // The age limit is wall-clock time from each append: the steps up to the first list
        // must take less than it, whatever the machine's load. A run whose steps took longer
        // proves nothing, and starts again with twice the limit.
        let mut age = Duration::from_millis(300);
        let (node, appended, _d) = loop {
            let d = tempfile::tempdir().unwrap();
            let mut c =
                leader0_node::test_util::single(0, "a", d.path().to_path_buf(), "tok".into());
            (c.segment_size, c.target_copies, c.dormant_after_ms) = (16 << 10, 1, 0);
            let short = StreamConfig {
                retention_ms: Some(age.as_millis() as u64),
                ..Default::default()
            };
            c.streams.insert("short/*".into(), short);
            let node = LocalNode::open(c).await.unwrap();
            let first = std::time::Instant::now();
            for i in 0..20 {
                let b = batch(&format!("short/{i:02}"), 0);
                assert!(node.append(1, b).await.is_success());
            }
            let appended = std::time::Instant::now();
            assert!(node.append(1, batch("long/1", 0)).await.is_success());
            // another stream's appends seal their segments, and a pass puts them out of RAM
            for seq in 0..3 {
                let b = Batch::encode(
                    &LogId {
                        stream: "filler".into(),
                        writer: "f".into(),
                        epoch: 1,
                    },
                    seq,
                    &[(seq, &[0u8; 9000][..])],
                );
                assert!(node.append(1, b.unwrap()).await.is_success());
            }
            node.apply_retention().await.unwrap();
            assert!(idle(&node), "{:?}", node.store.streams_in_ram());
            let listed = node.streams("short/", "", 5, true).await.unwrap();
            if first.elapsed() < age {
                assert_eq!(
                    (listed.0.len(), listed.1),
                    (5, true),
                    "within their age limit"
                );
                break (node, appended, d);
            }
            node.shutdown().await;
            age *= 2;
            assert!(
                age < Duration::from_secs(120),
                "the steps never took less than {age:?}"
            );
        };
        let loads = node.store.hot_stats().loads;
        // past it, by the node's clock in whole milliseconds
        let past = age + Duration::from_millis(2);
        tokio::time::sleep(past.saturating_sub(appended.elapsed())).await;
        let listed = node.streams("short/", "", 10, true).await.unwrap();
        assert_eq!(listed, (vec![], false));
        let listed = node.streams("", "", 10, true).await.unwrap();
        assert_eq!(listed, (names_of(&["filler", "long/1"]), false));
        assert_eq!(
            node.store.hot_stats().loads,
            loads,
            "streams loaded by a list"
        );
        assert!(idle(&node), "{:?}", node.store.streams_in_ram());
    }

    fn idle(n: &LocalNode) -> bool {
        n.store.streams_in_ram().iter().all(|s| s == "filler")
    }

    /// Why: a list trims the streams in RAM that it is about to name, as a read of them
    /// would. A stream it is not asked about (another prefix, or at or before the page's
    /// start) is not its to touch: a list of one tenant must not cost every other tenant's
    /// streams a trim.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_list_trims_only_the_streams_in_ram_it_is_asked_about() {
        let d = tempfile::tempdir().unwrap();
        let mut c = leader0_node::test_util::single(0, "a", d.path().to_path_buf(), "tok".into());
        c.target_copies = 1;
        let short = StreamConfig {
            retention_ms: Some(300),
            ..Default::default()
        };
        c.streams.insert("short/*".into(), short);
        let node = LocalNode::open(c).await.unwrap();
        for name in ["short/a", "short/b"] {
            assert!(node.append(1, batch(name, 0)).await.is_success());
        }
        tokio::time::sleep(Duration::from_millis(400)).await;
        let trimmed = |n: &LocalNode| {
            let m = n.metrics();
            let line = m
                .lines()
                .find(|l| l.starts_with("leader0_retention_trimmed_batches_total{"));
            line.map_or(0, |l| l.rsplit_once(' ').unwrap().1.parse::<u64>().unwrap())
        };
        let listed = node.streams("other/", "", 10, true).await.unwrap();
        assert_eq!(
            (listed, trimmed(&node)),
            ((vec![], false), 0),
            "another prefix"
        );
        let listed = node.streams("short/", "short/b", 10, true).await.unwrap();
        assert_eq!(
            (listed, trimmed(&node)),
            ((vec![], false), 0),
            "before the page"
        );
        let listed = node.streams("short/", "short/a", 10, true).await.unwrap();
        assert_eq!(
            (listed, trimmed(&node)),
            ((vec![], false), 1),
            "the one after"
        );
    }

    fn names_of(names: &[&str]) -> Vec<String> {
        names.iter().map(|n| n.to_string()).collect()
    }
}

mod model_accept {
    use super::*;

    /// Why: a node whose log a version before this segment format started (its empty
    /// active segment of format 2, the one before) keeps every batch through retention and a
    /// restart. Rolled from at the start, that empty segment was sealed with no time of its
    /// own, and retention then forgot a stopped writer's batches.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_log_begun_in_the_format_before_keeps_every_batch_through_retention_and_a_restart() {
        let c = alone();
        start(&c, 0).await.shutdown().await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        // (its empty active segment, as a version of format 2 wrote it)
        let dir = c.cfgs[0].data_dir.join("log");
        let seg = dir.join("seg-0000000000000001.log");
        let mut b = std::fs::read(&seg).unwrap();
        b[4..8].copy_from_slice(&2u32.to_le_bytes());
        let crc = crc32c::crc32c(&b[..32]);
        b[32..36].copy_from_slice(&crc.to_le_bytes());
        std::fs::write(&seg, &b).unwrap();
        let n = start(&c, 0).await;
        let p = vec![7u8; 1000];
        let log = |w: &str| LogId {
            stream: "s".into(),
            writer: w.into(),
            epoch: 1,
        };
        for (w, k) in [("writer-0", 40u64), ("writer-1", 1200)] {
            for seq in 0..k {
                let b = Batch::encode(&log(w), seq, &[(seq, &p[..])]).unwrap();
                assert!(n.append(1, b).await.is_success());
            }
        }
        let held = |n: &LocalNode| {
            n.store
                .log_batches(&log("writer-0"), 0, 1 << 30)
                .unwrap()
                .len()
        };
        n.apply_retention().await.unwrap();
        assert_eq!(held(&n), 40, "after retention");
        n.shutdown().await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        let n = start(&c, 0).await;
        assert_eq!(held(&n), 40, "after a restart");
    }
}
