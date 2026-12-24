//! On three nodes of the agents' build: the extents
//! class on in-process nodes (`NodeOf<NoTenants<Agents>>`) over real loopback TCP sockets.
// (it runs on the real clock: the seam is the crate's own code)
#![allow(clippy::disallowed_methods)]

use bytes::Bytes;
use leader0_cluster::client::MeshClient;
use leader0_cluster::control::NoTenants;
use leader0_cluster::node::{NodeConfig, NodeOf, PeerConfig};
use leader0_cluster::proto::*;
use leader0_cluster::transport::Addr;
use leader0_node_agents::Agents;
use std::sync::Arc;
use std::time::Duration;

/// The agents' build's cluster node.
type Node = NodeOf<NoTenants<Agents>>;

struct Cluster {
    cfgs: Vec<NodeConfig>,
    addrs: Vec<Addr>,
    /// Each node's port, held for as long as the cluster is, so no other test takes it before
    /// the node listens on it or while it is stopped: bound with SO_REUSEADDR (as the node
    /// binds) but not listening, so a node not started, or stopped, refuses connections.
    _reserved: Vec<tokio::net::TcpSocket>,
    _dir: tempfile::TempDir,
}

fn cluster(n: u32, domains: &[&str]) -> Cluster {
    let dir = tempfile::tempdir().unwrap();
    let mut addrs = Vec::new();
    let mut socks = Vec::new();
    let mut sockets = Vec::new();
    for _ in 0..n {
        let s = tokio::net::TcpSocket::new_v4().unwrap();
        s.set_reuseaddr(true).unwrap();
        s.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let port = s.local_addr().unwrap().port();
        sockets.push(s);
        socks.push(format!("127.0.0.1:{port}").parse().unwrap());
        addrs.push(format!("tcp://127.0.0.1:{port}"));
    }
    let cfgs = (0..n)
        .map(|i| {
            let mut c = leader0_node::test_util::single(
                i,
                domains[i as usize],
                dir.path().join(format!("n{i}")),
                "secret-token".into(),
            );
            c.dedup_window_ms = Some(300_000); // (off unless configured: these drop duplicates)
            c.listen_tcp = Some(socks[i as usize]);
            c.peers = (0..n)
                .filter(|&j| j != i)
                .map(|j| PeerConfig {
                    id: j,
                    domain: domains[j as usize].into(),
                    addr: addrs[j as usize].clone(),
                    group: None,
                })
                .collect();
            c.rpc_timeout_ms = 500;
            c.repair_interval_ms = 1_000_000; // tests trigger repair explicitly
            c.segment_size = 1 << 20;
            c
        })
        .collect();
    Cluster {
        cfgs,
        addrs: addrs.iter().map(|a| a.parse().unwrap()).collect(),
        _reserved: sockets,
        _dir: dir,
    }
}

async fn start(c: &Cluster, i: usize) -> Arc<Node> {
    let node = Node::open(c.cfgs[i].clone()).await.unwrap();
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

async fn start_all(c: &Cluster) -> Vec<Arc<Node>> {
    let mut v = Vec::new();
    for i in 0..3 {
        v.push(start(c, i).await);
    }
    v
}

/// A stream class of context extents (`StreamConfig::extents`; the ExtentsTrim model in crates/models/src/extents.rs).
mod props_extents_class {
    use super::*;
    use leader0_client_agents::{ConsumerExt, ExtentsReader, ExtentsWriter, ProducerExt};
    use leader0_cluster::node::StreamConfig;

    /// A cluster whose streams under `acme/` are extents streams kept `age_ms`.
    fn class_cluster(n: u32, age_ms: u64) -> Cluster {
        let mut c = cluster(n, &["a", "b", "c"][..n as usize]);
        for cfg in &mut c.cfgs {
            let class = StreamConfig {
                retention_ms: Some(age_ms),
                extents: true,
                ..Default::default()
            };
            cfg.streams.insert("acme/*".into(), class);
            cfg.retention_interval_ms = 100;
        }
        c
    }

    fn log(stream: &str, epoch: u64) -> LogId {
        LogId {
            stream: stream.into(),
            writer: "agent".into(),
            epoch,
        }
    }

    /// One stored event of an extents producer, as far as the node reads it: whole, its
    /// arena `back` events back.
    fn event(back: u8) -> Vec<u8> {
        vec![0, leader0_wire_agents::extents::VERSION, back, 0, 0]
    }

    fn batch(log: &LogId, seq: u64, back: u8) -> Bytes {
        Batch::encode(log, seq, &[(seq, &event(back)[..])]).unwrap()
    }

    async fn refused(mc: &MeshClient, b: &Bytes) -> bool {
        match mc.append(0, b, 2).await {
            Ok(_) => false,
            Err(e) => {
                assert!(e.to_string().contains("Rejected"), "{e}");
                true
            }
        }
    }

    /// Why: a producer that comes back to its session after the session's events expired
    /// would store an event against an arena some node has already trimmed: an event no
    /// reader can rebuild. A writer log idle to within the margin of its age limit takes no
    /// more; its writer starts a new log, which every node takes. Nothing else is closed: a
    /// log in use, a log the node has not seen, a stream that is not of the class. And an
    /// event with a dedup id is refused on the class, since the broker would drop it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_writer_log_gone_idle_is_closed_and_a_new_log_is_taken() {
        // kept 2 s: closed after 1 s idle (half the limit)
        let c = class_cluster(3, 2000);
        let _nodes = start_all(&c).await;
        let mc = client(&c).await;
        let (session, plain) = (log("acme/session-1", 1), log("plain/session-1", 1));
        for seq in 0..3 {
            assert!(
                !refused(&mc, &batch(&session, seq, seq as u8)).await,
                "in use"
            );
            assert!(!refused(&mc, &batch(&plain, seq, seq as u8)).await);
        }
        tokio::time::sleep(Duration::from_millis(1200)).await;
        assert!(
            refused(&mc, &batch(&session, 3, 3)).await,
            "idle past the margin"
        );
        assert!(
            !refused(&mc, &batch(&plain, 3, 3)).await,
            "not of the class"
        );
        // a node that lacks the batch before this one cannot call the log idle: what it
        // misses is newer than what it holds
        assert!(!refused(&mc, &batch(&session, 4, 4)).await, "past a gap");
        // the writer's new log, and a log the nodes have not seen that starts anywhere
        assert!(!refused(&mc, &batch(&log("acme/session-1", 2), 0, 0)).await);
        assert!(!refused(&mc, &batch(&log("acme/session-1", 3), 7, 0)).await);
        // a dedup id on the class; an empty one is none
        let keyed = |key: &'static [u8]| {
            let l = log("acme/session-2", 1);
            Batch::encode_keyed(
                &l,
                if key.is_empty() { 0 } else { 1 },
                &[(0, key, &event(0)[..])],
            )
            .unwrap()
        };
        assert!(!refused(&mc, &keyed(b"")).await);
        assert!(refused(&mc, &keyed(b"an id")).await);
    }

    /// Why: a node's RAM holds a log's batches of the active segment only: a session idle
    /// for long is on disk alone. Whether its log has gone idle is then read from its
    /// segments' indexes: an idle log is closed all the same, and one just written is not.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_writer_log_whose_batches_left_ram_is_closed_when_idle_and_taken_when_not() {
        // (acme's limit of 2 s is idle past a margin of 1 s; slow's of an hour past one of two
        // passes and 10 s, 130 s at these passes: the seal below, which a loaded runner took
        // over a second for, is well within it. The test runs its passes itself)
        let mut c = class_cluster(3, 2000);
        for cfg in &mut c.cfgs {
            cfg.segment_size = 64 << 10;
            cfg.retention_interval_ms = 60_000;
            let slow = StreamConfig {
                retention_ms: Some(3_600_000),
                extents: true,
                ..Default::default()
            };
            cfg.streams.insert("slow/*".into(), slow);
        }
        let nodes = start_all(&c).await;
        let mc = client(&c).await;
        let (session, fresh) = (log("acme/session-1", 1), log("slow/session-1", 1));
        let filler = log("plain/filler", 1);
        // another stream's appends seal the segment the sessions' batches are in, and a pass
        // takes a sealed segment's batches out of RAM
        mc.append(0, &batch(&session, 0, 0), 3).await.unwrap();
        mc.append(0, &batch(&fresh, 0, 0), 3).await.unwrap();
        for seq in 0..4 {
            let b = Batch::encode(&filler, seq, &[(seq, &[0u8; 30_000][..])]).unwrap();
            mc.append(0, &b, 3).await.unwrap();
        }
        for n in &nodes {
            n.local
                .apply_retention_at(leader0_cluster::store::now_ms())
                .await
                .unwrap();
            for l in [&session, &fresh] {
                assert_eq!(n.local.store.log_newest_ms(l), None, "out of RAM");
            }
        }
        assert!(!refused(&mc, &batch(&fresh, 1, 1)).await, "just written");
        tokio::time::sleep(Duration::from_millis(1200)).await;
        assert!(
            refused(&mc, &batch(&session, 1, 1)).await,
            "idle past the margin"
        );
    }

    /// Why: retention on a class of sessions runs for as long as the service does. Where the
    /// age limit falls inside an arena, the events after it must still be read whole: a
    /// reader with the SDK passes over none, on every node, and what each node holds of the
    /// log starts where an arena starts.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn retention_on_the_class_leaves_every_kept_event_readable_on_every_node() {
        let age = 3_600_000;
        let c = class_cluster(3, age);
        let nodes = start_all(&c).await;
        let addrs: Vec<String> = c.addrs.iter().map(|a| a.to_string()).collect();
        let client = leader0_client::Client::connect(&addrs, "secret-token").unwrap();
        let mut p = client
            .producer("acme/session-1", "agent")
            .with_hook(ExtentsWriter::default());
        p.set_extents(Some(leader0_client_agents::Extents {
            reset_events: 5,
            ..Default::default()
        }));
        // 28 requests, a reset every 5; the clock is read after the 13th is acknowledged
        let mut context = b"system prompt and tools. ".repeat(40);
        let (mut sent, mut after_13) = (vec![], 0);
        for turn in 0..28u64 {
            context.extend(
                format!("turn {turn}: what this turn adds to the conversation. ").as_bytes(),
            );
            p.send(turn, &[], &context);
            p.sync().await.unwrap();
            sent.push(context.clone());
            if turn == 12 {
                tokio::time::sleep(Duration::from_millis(5)).await;
                after_13 = leader0_cluster::store::now_ms();
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
        // a pass on every node as of the moment the first 13 are past the age limit: the
        // limit falls inside the arena of requests 10 to 14
        for n in &nodes {
            n.local
                .apply_retention_at(after_13 + age + 1)
                .await
                .unwrap();
        }
        let mut r = client
            .consumer_at("acme/session-1", Default::default())
            .with_hook(ExtentsReader::default());
        r.set_extents(true);
        let mut got = vec![];
        loop {
            let evs = r.poll(1 << 20).await.unwrap();
            if evs.is_empty() {
                break;
            }
            got.extend(evs.into_iter().map(|e| e.payload.to_vec()));
        }
        assert_eq!(r.passed_over(), 0, "an event without its arena");
        // the newest requests, whole: those within the limit, and at most an arena more
        let first = sent.len() - got.len();
        assert!(got == sent[first..], "the newest {}, whole", got.len());
        assert_eq!(
            got.len(),
            18,
            "requests 10 to 27: the arena the limit falls in, and on"
        );
        assert!(first > 0, "retention cut nothing: the test tests nothing");
    }

    /// Why: an extents stream is kept by age and never compacted (an event the broker drops
    /// takes with it bytes that later events name). A config that says otherwise must not
    /// start a node.
    /// Why: the idle rule goes by when a node's own copy of a log's newest batch landed,
    /// and repair stamps the copies it brings as they land: a node that was away holds a
    /// log hours younger than its peers, which have trimmed it. A producer that resumes
    /// through that node would have an event acknowledged that the other nodes cannot
    /// rebuild, and that is unreadable everywhere once the node is lost. A node takes no
    /// event whose arena start it has trimmed, from a client, a peer or repair, and does
    /// not count as a copy of it (the ExtentsTrim model in crates/models/src/extents.rs, HoldArena).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_event_whose_arena_a_node_has_trimmed_is_not_taken_there_nor_acknowledged() {
        const HOUR: u64 = 3_600_000;
        let c = class_cluster(3, HOUR);
        let nodes = start_all(&c).await;
        let mc = client(&c).await;
        let session = log("acme/session-1", 1);
        for seq in 0..3 {
            mc.append(0, &batch(&session, seq, seq as u8), 3)
                .await
                .unwrap();
        }
        // nodes 0 and 2 are an age limit ahead of node 1 (its copies landed later: repair)
        let later = leader0_cluster::store::now_ms() + HOUR + 1;
        let held = |i: usize| nodes[i].local.store.ids(&session, 0, 100).unwrap().len();
        for i in [0, 2] {
            nodes[i].local.apply_retention_at(later).await.unwrap();
            assert_eq!(held(i), 0, "node {i} trimmed the arena");
        }
        // the producer goes on in its arena through node 1, where the log is in use
        let on = mc.append(1, &batch(&session, 3, 3), 2).await;
        assert!(on.is_err(), "acknowledged: {on:?}");
        assert_eq!((held(0), held(2)), (0, 0), "an event without its arena");
        // nor does repair bring it from the node that took it
        for i in [0, 2] {
            nodes[i].repair_pass().await;
            assert_eq!(held(i), 0, "node {i} repaired an event without its arena");
        }
        // the writer's new log is a new arena, taken by every node
        let anew = log("acme/session-1", 2);
        mc.append(1, &batch(&anew, 0, 0), 3).await.unwrap();
    }

    /// Why: the same fact where the client's append lands. A log in use (the idle rule
    /// passes) whose older arena retention took: an event that names that arena is
    /// refused there, and one of the arena the node holds is taken.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_append_to_an_arena_the_node_has_trimmed_is_refused_where_it_lands() {
        // (the nodes' log, shown with a failure only: an append of the second arena timed out
        // on every node for 14 s on CI; RUST_LOG for more)
        let _ = tracing_subscriber::fmt()
            .with_env_filter(
                tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| {
                    tracing_subscriber::EnvFilter::new("leader0_cluster=debug")
                }),
            )
            .with_test_writer()
            .try_init();
        const HOUR: u64 = 3_600_000;
        let c = class_cluster(3, HOUR);
        let nodes = start_all(&c).await;
        let mc = client(&c).await;
        let session = log("acme/session-1", 1);
        for seq in 0..3 {
            mc.append(0, &batch(&session, seq, seq as u8), 3)
                .await
                .unwrap();
        }
        tokio::time::sleep(Duration::from_millis(60)).await;
        let between = leader0_cluster::store::now_ms();
        tokio::time::sleep(Duration::from_millis(60)).await;
        // a second arena, from sequence 3
        for seq in 3..5 {
            mc.append(0, &batch(&session, seq, seq as u8 - 3), 3)
                .await
                .unwrap();
        }
        // the first arena is past the age limit and the second is not
        for n in &nodes {
            n.local.apply_retention_at(between + HOUR).await.unwrap();
            let held = n.local.store.ids(&session, 0, 100).unwrap();
            assert_eq!(held.first().map(|x| x.0), Some(3), "{held:?}");
        }
        assert!(
            refused(&mc, &batch(&session, 5, 5)).await,
            "of the arena that is gone"
        );
        assert!(
            !refused(&mc, &batch(&session, 5, 2)).await,
            "of the arena held"
        );
    }

    /// Why: the class's check of an append looks at the stream it names, which loads an
    /// idle one into RAM. Run before the token's check, a tenant's token that does not
    /// write the stream could load another tenant's idle sessions at will. A token that
    /// may not write a stream is refused before the node looks at the stream.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_append_a_token_may_not_make_loads_no_stream_of_the_class() {
        let mut cl = cluster(1, &["a"]);
        let c = &mut cl.cfgs[0];
        (c.segment_size, c.target_copies, c.dormant_after_ms) = (16 << 10, 1, 0);
        let class = StreamConfig {
            retention_ms: Some(3_600_000),
            extents: true,
            ..Default::default()
        };
        c.streams.insert("acme/*".into(), class);
        c.tokens.push(leader0_cluster::node::TokenConfig {
            token: "bolt".into(),
            prefixes: vec!["bolt/".into()],
            read: true,
            write: true,
            append_bytes_per_s: None,
        });
        c.peer_token = Some("peers".into());
        let node = start(&cl, 0).await;
        let session = log("acme/session-1", 1);
        assert!(node.append(1, batch(&session, 0, 0)).await.is_success());
        // another stream's appends seal its segment, and a pass puts it out of RAM
        for seq in 0..3 {
            let b = Batch::encode(&log("filler", 1), seq, &[(seq, &[0u8; 9000][..])]).unwrap();
            assert!(node.append(1, b).await.is_success());
        }
        node.local.apply_retention().await.unwrap();
        assert!(
            !node
                .local
                .store
                .streams_in_ram()
                .contains(&"acme/session-1".to_string())
        );
        let loads = node.local.store.hot_stats().loads;
        let bolt = MeshClient::new(cl.addrs.clone(), "bolt".into()).unwrap();
        assert!(refused(&bolt, &batch(&session, 1, 1)).await);
        assert_eq!(
            node.local.store.hot_stats().loads,
            loads,
            "the stream was loaded"
        );
    }

    #[tokio::test]
    async fn an_extents_class_that_is_compacted_or_kept_by_bytes_is_refused_at_the_open() {
        for bad in [
            StreamConfig {
                extents: true,
                compacted: true,
                ..Default::default()
            },
            StreamConfig {
                extents: true,
                retention_bytes: Some(1 << 20),
                ..Default::default()
            },
        ] {
            let mut c = cluster(1, &["a"]);
            c.cfgs[0].streams.insert("acme/session".into(), bad);
            let e = Node::open(c.cfgs[0].clone())
                .await
                .err()
                .unwrap()
                .to_string();
            assert!(e.contains("kept by age"), "{e}");
        }
    }
}
