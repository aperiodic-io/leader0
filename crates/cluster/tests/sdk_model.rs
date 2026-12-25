//! Model-based test of the whole path (SDK, mesh client, RPC, node, store, WAL) on an in-process
//! 3-node cluster over loopback TCP: two producer replicas send the same events with dedup ids,
//! a compacted stream takes puts, and readers read from the beginning, resume from a committed
//! position, start at the end and ask for the latest values, against a model of what was acked,
//! with one node down from the start until it joins and repairs.
// (it runs on the real clock: the seam is the crate's own code)
#![allow(clippy::disallowed_methods)]

mod model {
    use leader0_client::{Client, Event, Start};
    use leader0_cluster::node::{Node, NodeConfig, PeerConfig, StreamConfig};
    use proptest::prelude::*;
    use std::collections::{BTreeMap, BTreeSet};
    use std::sync::Arc;
    use std::time::Duration;

    /// The longest a step of these tests waits for what it means: a node's replicate to its
    /// peers, the client's answer, an append tried again (`Ack { status: Unknown }` is an
    /// answer under load, and a byte-identical batch sent again is stored once), a commit, a
    /// delete, a feed's next batch. A loaded runner takes seconds for one fsync: these tests
    /// are about what is delivered, not how soon, and a bound shorter than the machine's
    /// slowest step was a failure of the machine, not of the cluster.
    const PATIENCE: Duration = Duration::from_secs(120);

    /// A client of the cluster that waits `PATIENCE` for an answer, and tries an append for
    /// as long.
    fn client(addrs: &[String]) -> Client {
        let mut c = Client::connect_with_timeout(addrs, "tok", PATIENCE).unwrap();
        c.set_append_deadline(PATIENCE).unwrap();
        c
    }

    /// `f` asked again until it is answered Ok, for `PATIENCE`: a replicate can take longer
    /// than one ask's answer on a busy machine, and these asks may be made again.
    async fn again<T, E: std::fmt::Debug, F: std::future::Future<Output = Result<T, E>>>(
        mut f: impl FnMut() -> F,
    ) -> T {
        let end = tokio::time::Instant::now() + PATIENCE;
        loop {
            match f().await {
                Ok(v) => return v,
                Err(e) if tokio::time::Instant::now() >= end => panic!("for {PATIENCE:?}: {e:?}"),
                Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
            }
        }
    }

    /// A test's directory, on /dev/shm while it has room, as `scripts/tmpdir.sh` puts the
    /// acceptance jobs' (else the system's temp directory). These tests check what the SDK and
    /// the nodes do, not the disk: on CI's shared runners an fsync took seconds, and appends
    /// timed out on that (`Ack { status: Unknown }` after the replicas' 300 ms). What the suite
    /// writes peaks at ~104 MiB; it takes /dev/shm with 512 MiB free and 2 GiB of memory more.
    fn tempdir() -> tempfile::TempDir {
        const NEED: u64 = 512 << 20;
        let shm = std::path::Path::new("/dev/shm");
        let avail = std::fs::read_to_string("/proc/meminfo").ok().and_then(|m| {
            let l = m.lines().find(|l| l.starts_with("MemAvailable:"))?;
            Some(l.split_whitespace().nth(1)?.parse::<u64>().ok()? << 10)
        });
        let room = leader0_node::node::volume(shm).map(|(free, _)| free);
        match (room, avail) {
            (Some(free), Some(mem)) if free >= NEED && mem >= NEED + (2 << 30) => {
                tempfile::tempdir_in(shm).unwrap()
            }
            _ => tempfile::tempdir().unwrap(),
        }
    }

    #[derive(Clone, Debug)]
    enum Op {
        /// producer replica 0 or 1 sends these dedup ids (flushed, not awaited)
        Send(u8, Vec<u8>),
        /// a compacted stream's key gets a value
        Put(u8, u8),
        ReadAll,
        /// read part, commit, and resume from the committed position on a new consumer
        Resume(u32),
        End,
        Latest,
        /// the node that was down starts and repairs from its peers
        Join,
    }

    fn ops() -> impl Strategy<Value = Vec<Op>> {
        prop::collection::vec(
            prop_oneof![
                6 => (0u8..2, prop::collection::vec(0u8..24, 1..6)).prop_map(|(p, ids)| Op::Send(p, ids)),
                2 => (0u8..4, any::<u8>()).prop_map(|(k, v)| Op::Put(k, v)),
                1 => Just(Op::ReadAll),
                1 => (64u32..512).prop_map(Op::Resume),
                1 => Just(Op::End),
                1 => Just(Op::Latest),
                1 => Just(Op::Join),
            ],
            1..24,
        )
    }

    /// Three nodes on loopback; `down` is not started (its port is held, so it refuses
    /// connections) until `Op::Join`.
    struct Cluster {
        addrs: Vec<String>,
        cfgs: Vec<NodeConfig>,
        held: Vec<Option<tokio::net::TcpSocket>>,
        nodes: Vec<Arc<Node>>,
    }

    impl Cluster {
        async fn new(dir: &std::path::Path, down: Option<usize>) -> Cluster {
            let held: Vec<Option<tokio::net::TcpSocket>> =
                (0..3).map(|_| Some(reserve())).collect();
            let ports: Vec<u16> = held
                .iter()
                .map(|s| s.as_ref().unwrap().local_addr().unwrap().port())
                .collect();
            let addrs: Vec<String> = ports
                .iter()
                .map(|p| format!("tcp://127.0.0.1:{p}"))
                .collect();
            let cfgs = (0..3u32)
                .map(|i| {
                    let mut c = leader0_node::test_util::single(
                        i,
                        &format!("d{i}"),
                        dir.join(format!("n{i}")),
                        "tok".into(),
                    );
                    c.dedup_window_ms = Some(300_000); // (off unless configured)
                    c.listen_tcp =
                        Some(format!("127.0.0.1:{}", ports[i as usize]).parse().unwrap());
                    c.peers = (0..3u32)
                        .filter(|&j| j != i)
                        .map(|j| PeerConfig {
                            id: j,
                            domain: format!("d{j}"),
                            addr: addrs[j as usize].clone(),
                            group: None,
                        })
                        .collect();
                    c.rpc_timeout_ms = PATIENCE.as_millis() as u64;
                    c.repair_interval_ms = 1_000_000; // Op::Join repairs explicitly
                    c.segment_size = 1 << 20;
                    // a class whose streams keep 150 KB
                    c.streams.insert(
                        "short/*".into(),
                        StreamConfig {
                            retention_bytes: Some(150_000),
                            ..Default::default()
                        },
                    );
                    c.streams.insert(
                        "state".into(),
                        StreamConfig {
                            compacted: true,
                            ..Default::default()
                        },
                    );
                    c
                })
                .collect();
            let mut c = Cluster {
                addrs,
                cfgs,
                held,
                nodes: vec![],
            };
            for i in (0..3).filter(|&i| Some(i) != down) {
                c.start(i).await;
            }
            c
        }

        async fn start(&mut self, i: usize) -> Arc<Node> {
            let n = Node::open(self.cfgs[i].clone()).await.unwrap();
            self.held[i] = None; // (let go just before the node binds it: `reserve`)
            n.spawn_listeners().await.unwrap();
            self.nodes.push(n.clone());
            n
        }
    }

    /// A port of loopback for a node, held (bound, not listening: a connection to it is
    /// refused) until the node binds it. Bound plainly: a reservation bound with
    /// `SO_REUSEADDR` holds nothing against another socket that sets it (any listener tokio
    /// binds), which the kernel may give the same port on a crowded machine and which then
    /// listens first (CI: "bind 127.0.0.1:34171: Address already in use" as the node started).
    fn reserve() -> tokio::net::TcpSocket {
        let s = tokio::net::TcpSocket::new_v4().unwrap();
        s.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        s
    }

    /// Why: a node's port is the test's alone from the reservation on (`reserve`): another
    /// socket, one with `SO_REUSEADDR` as every listener tokio binds, cannot take it.
    #[test]
    fn a_reserved_port_is_the_test_s_alone() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let held = reserve();
            let other = tokio::net::TcpSocket::new_v4().unwrap();
            other.set_reuseaddr(true).unwrap();
            assert!(other.bind(held.local_addr().unwrap()).is_err(), "taken");
        });
    }

    /// A commit, asked again until it is acknowledged, as a caller does (committing the same
    /// position again is the same commit).
    async fn commit(c: &leader0_client::Consumer) {
        again(|| c.commit()).await
    }

    async fn drain(c: &mut leader0_client::Consumer) -> Vec<Event> {
        let mut out = vec![];
        let end = tokio::time::Instant::now() + PATIENCE;
        loop {
            // (a consumer resumed past a batch only a node that is down holds waits for its
            // repair before it reads back its dedup window, an earlier change's rule `whole`: asked again, as
            // a caller does)
            let evs = match c.poll(4096).await {
                Err(e) if e.to_string().contains("waits") && tokio::time::Instant::now() < end => {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    continue;
                }
                got => got.unwrap(),
            };
            if evs.is_empty() {
                return out;
            }
            out.extend(evs);
        }
    }

    fn ids(evs: &[Event]) -> Vec<String> {
        evs.iter()
            .map(|e| String::from_utf8(e.payload.to_vec()).unwrap())
            .collect()
    }

    /// Each acked id once, nothing that was never sent, each writer's events in sequence.
    fn exactly_once(evs: &[Event], acked: &BTreeSet<String>) -> Result<(), TestCaseError> {
        let got = ids(evs);
        let set: BTreeSet<String> = got.iter().cloned().collect();
        prop_assert_eq!(got.len(), set.len(), "an id read twice: {:?}", got);
        prop_assert_eq!(&set, acked);
        for w in ["a", "b"] {
            let seqs: Vec<u64> = evs
                .iter()
                .filter(|e| e.writer == w)
                .map(|e| e.seq)
                .collect();
            prop_assert!(
                seqs.windows(2).all(|p| p[0] < p[1]),
                "writer {} out of order: {:?}",
                w,
                seqs
            );
        }
        Ok(())
    }

    async fn run(mut down: Option<usize>, ops: Vec<Op>) -> Result<(), TestCaseError> {
        let dir = tempdir();
        let mut cluster = Cluster::new(dir.path(), down).await;
        let client = client(&cluster.addrs);
        let mut ps = [client.producer("raw", "a"), client.producer("raw", "b")];
        let mut state = client.producer("state", "s");
        let mut acked: BTreeSet<String> = BTreeSet::new();
        let mut latest: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
        let (mut t, mut resumes) = (1u64, 0);
        for op in ops {
            match op {
                Op::Send(p, evs) => {
                    for id in evs {
                        t += 1;
                        let id = format!("e{id}");
                        ps[p as usize].send(t, id.as_bytes(), id.as_bytes());
                        acked.insert(id);
                    }
                    ps[p as usize].flush().await.unwrap();
                    continue;
                }
                Op::Put(k, v) => {
                    t += 1;
                    state.put(t, &[k], &[v]);
                    state.sync().await.unwrap();
                    latest.insert(vec![k], vec![v]);
                    continue;
                }
                _ => {}
            }
            for p in &mut ps {
                p.sync().await.unwrap();
            }
            match op {
                Op::ReadAll => {
                    let mut c = client
                        .consumer("raw", "all", Start::Beginning)
                        .await
                        .unwrap();
                    exactly_once(&drain(&mut c).await, &acked)?;
                }
                Op::Resume(max) => {
                    // (a group of its own: a group started again from its beginning commits
                    // behind what it committed, which moves it nowhere back without a rewind,
                    // the Resume model's rule A)
                    resumes += 1;
                    let g = format!("g{t}-{resumes}");
                    let mut c = client.consumer("raw", &g, Start::Beginning).await.unwrap();
                    let mut got = c.poll(max).await.unwrap();
                    commit(&c).await;
                    let mut r = client
                        .consumer(
                            "raw",
                            &g,
                            Start::Committed {
                                or: Box::new(Start::End),
                            },
                        )
                        .await
                        .unwrap();
                    got.extend(drain(&mut r).await);
                    exactly_once(&got, &acked)?;
                }
                Op::End => {
                    let mut c = client.consumer("raw", "end", Start::End).await.unwrap();
                    prop_assert!(drain(&mut c).await.is_empty(), "events past the end");
                }
                Op::Join => {
                    if let Some(i) = down.take() {
                        let n = cluster.start(i).await;
                        let (_, errors) = n.repair_pass().await;
                        prop_assert!(errors.is_empty(), "repair: {:?}", errors);
                    }
                }
                Op::Latest => {
                    let got: BTreeMap<Vec<u8>, Vec<u8>> = client
                        .latest("state")
                        .await
                        .unwrap()
                        .into_iter()
                        .map(|(k, v)| (k, v.to_vec()))
                        .collect();
                    prop_assert_eq!(&got, &latest);
                }
                Op::Send(..) | Op::Put(..) => unreachable!(),
            }
        }
        Ok(())
    }

    /// Why: a deleted stream must read as empty through the SDK on a cluster, with a node down
    /// or not, while the name stays usable: what a producer created after the delete sends is
    /// read, what one that wrote before it sends is refused.
    async fn delete(down: Option<usize>, before: u8, after: u8) -> Result<(), TestCaseError> {
        let dir = tempdir();
        let c = Cluster::new(dir.path(), down).await;
        let client = client(&c.addrs);
        let mut old = client.producer("sessions/1", "w");
        let mut kept = client.producer("sessions/2", "w");
        for i in 0..before {
            old.send(i as u64, &[], &[i]);
            kept.send(i as u64, &[], &[i]);
        }
        old.sync().await.unwrap();
        kept.sync().await.unwrap();
        // (asked again until acknowledged: a replica can be slower than one ask)
        let floor = again(|| client.delete("sessions/1")).await;
        let all = |stream: &'static str| {
            let client = client.clone();
            async move { drain(&mut client.consumer_at(stream, Default::default())).await }
        };
        prop_assert_eq!(all("sessions/1").await.len(), 0);
        prop_assert_eq!(all("sessions/2").await.len(), before as usize);
        // the list names what holds something: not the deleted stream
        let kept: Vec<String> = (before > 0)
            .then(|| "sessions/2".into())
            .into_iter()
            .collect();
        prop_assert_eq!(client.streams("sessions/").await.unwrap(), kept.clone());
        // the producer from before the delete is refused, if the stream held anything of it
        // (a writer no node had seen yet writes the new stream); one created now is not
        old.send(99, &[], b"late");
        prop_assert_eq!(old.sync().await.is_err(), before > 0);
        prop_assert_eq!(floor > 0, before > 0);
        let mut new = client.producer("sessions/1", "w");
        for i in 0..after {
            new.send(i as u64, &[], &[i]);
        }
        new.sync().await.unwrap();
        let got = all("sessions/1").await;
        prop_assert_eq!(got.len(), after as usize + (before == 0) as usize);
        prop_assert!(got.iter().all(|e| e.epoch >= floor));
        let mut listed: Vec<String> = (!got.is_empty())
            .then(|| "sessions/1".into())
            .into_iter()
            .collect();
        listed.extend(kept);
        prop_assert_eq!(client.streams("sessions/").await.unwrap(), listed);
        Ok(())
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(8))]

        #[test]
        fn a_deleted_stream_reads_as_empty_and_its_name_works_for_new_producers(
            down in prop::option::of(0usize..3), before in 0u8..6, after in 0u8..6,
        ) {
            let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(4).enable_all().build().unwrap();
            rt.block_on(delete(down, before, after))?;
        }
    }

    proptest! {

        #[test]
        fn a_cluster_delivers_every_acked_event_once_and_the_newest_values(
            down in prop::option::of(0usize..3), ops in ops(),
        ) {
            let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(4).enable_all().build().unwrap();
            rt.block_on(run(down, ops))?;
        }
    }
    /// Why: a node back from being down misses the batch sent just after (the others pass it
    /// over a moment longer) and takes the next: its log's end is past a batch it does not hold,
    /// till repair. A reader that starts at the end reads back its dedup window from a node that
    /// does hold it all: it took the first whose end was far enough, which this one was, and
    /// waited for the repair with two whole nodes beside it.
    #[test]
    fn a_reader_reads_back_its_window_past_a_node_that_misses_a_batch() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .unwrap();
        for down in 0..3 {
            let send = |id| Op::Send(0, vec![id]);
            let ops = vec![send(0), Op::Join, send(1), Op::ReadAll, send(2), Op::End];
            rt.block_on(run(Some(down), ops)).unwrap();
        }
    }

    /// Why (rule `named` of crates/models/src/dedup_read.rs): a node that joins misses the first
    /// batch sent just after and takes the next. An event is sent again, and a consumer that
    /// delivered the first copy resumes: it reads its window back from a node that holds that
    /// copy, not from the one whose log starts past it, and skips the second.
    #[test]
    fn a_resumed_consumer_skips_a_copy_of_an_event_a_joining_node_misses() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .unwrap();
        let s = |p, id| Op::Send(p, vec![id]);
        for down in 0..3 {
            let ops = vec![
                Op::ReadAll,
                Op::Join,
                s(1, 6),
                Op::End,
                s(1, 6),
                Op::Resume(65),
            ];
            rt.block_on(run(Some(down), ops)).unwrap();
            // (two producers, and the consumer read the first copies before it resumed)
            let mut ops = vec![
                Op::ReadAll,
                Op::Join,
                s(0, 17),
                s(0, 0),
                s(1, 0),
                Op::ReadAll,
            ];
            ops.extend([s(0, 17), s(0, 0), Op::Resume(64), Op::ReadAll]);
            rt.block_on(run(Some(down), ops)).unwrap();
            // (the later copy is the other producer's)
            let mut ops = vec![Op::ReadAll, Op::Join, Op::Send(1, vec![19, 1])];
            ops.extend([Op::Send(0, vec![14, 4]), Op::Send(0, vec![22, 21]), Op::End]);
            ops.extend([
                s(0, 6),
                Op::Send(1, vec![7, 23, 21, 3, 11]),
                Op::Resume(351),
            ]);
            rt.block_on(run(Some(down), ops)).unwrap();
            // (the batch the node misses is the first of the writer's log)
            let mut ops = vec![Op::ReadAll, Op::Join, Op::Send(0, vec![0, 0, 0, 1])];
            ops.extend([s(1, 0), Op::ReadAll, s(0, 6), Op::Send(1, vec![1, 16, 12])]);
            ops.push(Op::Resume(230));
            rt.block_on(run(Some(down), ops)).unwrap();
        }
    }

    /// An event's bytes: its own, so that no mix of two events equals a third.
    fn large_payload(i: usize, n: usize) -> Vec<u8> {
        (0..n).map(|j| (i * 31 + j / 7) as u8).collect()
    }

    /// Why: a session's events run to megabytes, and the broker takes a batch of at
    /// most 8 MiB. Through the SDK on a cluster, with a node down or not, events of any size
    /// come back whole, once and in order: across batches, when the same event is sent twice
    /// (its dedup id), and for a reader that stops anywhere, commits and resumes (it restarts
    /// the event it was inside from its first chunk). A reader that is not chunked sees the
    /// chunks as they are stored.
    async fn large(
        down: Option<usize>,
        sizes: Vec<usize>,
        polls: usize,
    ) -> Result<(), TestCaseError> {
        let dir = tempdir();
        let c = Cluster::new(dir.path(), down).await;
        let client = client(&c.addrs);
        let mut p = client.producer("big", "w");
        p.set_chunked(true);
        for (i, &n) in sizes.iter().enumerate() {
            p.send(i as u64, format!("id{i}").as_bytes(), &large_payload(i, n));
        }
        // the first event again, as a retry of the application sends it
        p.send(0, b"id0", &large_payload(0, sizes[0]));
        p.sync().await.unwrap();
        let want: Vec<Vec<u8>> = (sizes.iter().enumerate())
            .map(|(i, &n)| large_payload(i, n))
            .collect();
        let payloads = |evs: Vec<Event>| {
            evs.into_iter()
                .map(|e| e.payload.to_vec())
                .collect::<Vec<_>>()
        };
        let mut all = client.consumer("big", "g", Start::Beginning).await.unwrap();
        all.set_chunked(true);
        let got = payloads(drain(&mut all).await);
        // caught up, the reads stand where the reader would resume: at the stream's end
        prop_assert!(!all.cursor().is_empty() && all.read_position() == all.cursor());
        prop_assert_eq!(got.len(), want.len());
        prop_assert!(got == want, "not the events sent");
        // a reader that stops after a few small polls, commits, and another that resumes
        let mut a = client.consumer("big", "h", Start::Beginning).await.unwrap();
        a.set_chunked(true);
        let mut first = vec![];
        for _ in 0..polls {
            first.extend(a.poll(1).await.unwrap());
        }
        // the reads stand past the chunks held of an event not yet whole, never behind it
        let read = a.read_position();
        prop_assert!(
            a.cursor()
                .iter()
                .all(|(l, at)| read.get(l).is_some_and(|r| r >= at))
        );
        commit(&a).await;
        let or = Box::new(Start::End);
        let mut b = client
            .consumer("big", "h", Start::Committed { or })
            .await
            .unwrap();
        b.set_chunked(true);
        let both = payloads([first, drain(&mut b).await].concat());
        prop_assert!(
            both == want,
            "{} events over the two readers, {} sent",
            both.len(),
            want.len()
        );
        // not chunked: the stored events, each with its tag
        let raw = drain(&mut client.consumer_at("big", Default::default())).await;
        let cut = sizes.iter().any(|&n| n > leader0_client::CHUNK_BYTES);
        prop_assert_eq!(raw.len() > sizes.len(), cut);
        prop_assert!(raw.iter().all(|e| e.payload[0] <= 3));
        Ok(())
    }

    /// Why: an acknowledged event is readable whole. A producer replica may stop anywhere in an
    /// event, and another sends the event under the same id: what the second was acknowledged,
    /// a reader gets, once.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_event_a_second_producer_is_acknowledged_is_read_whole() {
        let dir = tempdir();
        let c = Cluster::new(dir.path(), None).await;
        let client = client(&c.addrs);
        let event = large_payload(0, 3 << 20);
        let mut a = client.producer("big", "a");
        let first = [&[1u8][..], &event[..leader0_client::CHUNK_BYTES]].concat();
        a.send(0, b"id0", &first);
        a.sync().await.unwrap();
        drop(a);
        let mut b = client.producer("big", "b");
        b.set_chunked(true);
        b.send(0, b"id0", &event);
        b.sync().await.unwrap();
        let mut r = client.consumer("big", "g", Start::Beginning).await.unwrap();
        r.set_chunked(true);
        let got = drain(&mut r).await;
        assert_eq!(got.len(), 1, "the acknowledged event, once");
        assert!(got[0].payload[..] == event[..], "not the event sent");
    }

    /// Why: a node that was down when an event was stored does not know its dedup id, and stores
    /// the copy a retry sends it: every node then holds the event twice, and a reader delivers it
    /// once, in one chunk or several.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_chunked_event_two_nodes_stored_is_read_once() {
        for size in [1_000, 3 << 20] {
            let dir = tempdir();
            // (node 2: the one a client asks first for this stream)
            let mut c = Cluster::new(dir.path(), Some(2)).await;
            let event = large_payload(0, size);
            let addrs = c.addrs.clone();
            let send = async |writer| {
                let mut p = client(&addrs).producer("big", writer);
                p.set_chunked(true);
                p.send(0, b"id0", &event);
                p.sync().await.unwrap();
            };
            send("a").await;
            let back = c.start(2).await;
            send("b").await;
            assert_eq!(back.repair_pass().await.1, Vec::<String>::new());
            let client = client(&c.addrs);
            let mut r = client.consumer("big", "g", Start::Beginning).await.unwrap();
            r.set_chunked(true);
            let got = drain(&mut r).await;
            assert_eq!((got.len(), r.duplicates_skipped()), (1, 1), "{size} bytes");
            assert!(got[0].payload[..] == event[..], "not the event sent");
        }
    }

    /// Why (rule `missed`, crates/models/src/chunked_read.rs): a group whose consumer began inside
    /// an event did not have it, though its position is past the event's end. A consumer that
    /// goes on from that position, and can read all of that copy back, delivers the other copy;
    /// one that goes on after that does not.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_event_a_group_began_inside_is_delivered_from_its_other_copy_after_a_restart() {
        let dir = tempdir();
        // (node 2: the one a client asks first for this stream)
        let mut c = Cluster::new(dir.path(), Some(2)).await;
        let event = large_payload(0, 3 << 20);
        let addrs = c.addrs.clone();
        let send = async |writer| {
            let mut p = client(&addrs).producer("big", writer);
            p.set_chunked(true);
            p.send(0, b"id0", &event);
            p.sync().await.unwrap();
            p.position().0.clone()
        };
        let resumed = async || {
            let or = Box::new(Start::Beginning);
            let mut r = (client(&addrs)
                .consumer("big", "g", Start::Committed { or })
                .await)
                .unwrap();
            r.set_chunked(true);
            let got = drain(&mut r).await;
            r.commit().await.unwrap();
            got.len()
        };
        let inside = [(send("a").await, 1)].into();
        client(&addrs).commit("g", "big", &inside).await.unwrap();
        assert_eq!(resumed().await, 0, "no whole event yet");
        let back = c.start(2).await;
        send("b").await;
        assert_eq!(back.repair_pass().await.1, Vec::<String>::new());
        assert_eq!(resumed().await, 1, "the copy the group has yet to read");
        assert_eq!(resumed().await, 0, "delivered before");
    }

    /// Why: a position of a format before this release's does not say what the group's readers
    /// missed. A group told it had none would start over, or at the stream's end and lose what is
    /// before it: its start is refused, naming the format.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_group_of_an_older_position_is_refused_naming_its_format() {
        let dir = tempdir();
        let c = Cluster::new(dir.path(), None).await;
        let client = client(&c.addrs);
        let old = serde_json::json!({"v": 1, "generation": 3, "cursor": [["a", 1, 0]]});
        let log = leader0_client::LogId {
            stream: "__positions".into(),
            writer: "node-9".into(),
            epoch: 1,
        };
        let old = serde_json::to_vec(&old).unwrap();
        let old =
            leader0_cluster::proto::Batch::encode_keyed(&log, 0, &[(1, b"g\0s", &old)]).unwrap();
        for n in &c.nodes {
            assert!(n.append(1, old.clone()).await.is_success());
        }
        let or = Box::new(Start::End);
        let resumed = client.consumer("s", "g", Start::Committed { or }).await;
        let e = resumed.err().expect("an older position");
        assert!(format!("{e:#}").contains("a position of format 1"), "{e:#}");
    }

    /// Why: a compacted stream's keys are no dedup ids: every put of one is an event, and a
    /// consumer that took a key's newest for a copy of the one before would never deliver it,
    /// a chunked one no less.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_consumer_of_a_compacted_stream_reads_every_put_of_a_key() {
        for chunked in [false, true] {
            let dir = tempdir();
            let c = Cluster::new(dir.path(), None).await;
            let client = client(&c.addrs);
            let mut p = client.producer("state", "a");
            p.set_chunked(chunked);
            for v in [b"v1", b"v2"] {
                p.put(0, b"k", v);
                p.sync().await.unwrap();
            }
            let mut r = client.consumer_at("state", Default::default());
            r.set_chunked(chunked);
            let got = drain(&mut r).await;
            let got: Vec<_> = got.iter().map(|e| &e.payload[..]).collect();
            assert_eq!(got, [b"v1", b"v2"], "chunked: {chunked}");
        }
    }

    /// Why: a node keeps the copy of a dedup id that reaches it first, and batches in flight
    /// reach it in any order, so a retry sent beside its first copy could be the one kept and
    /// the event read out of order (the Retry model in crates/models/src/client.rs). A batch that repeats an id of one
    /// in flight is sent only once nothing is; one that repeats none, or carries a
    /// compaction key (`put`), goes beside the others as before.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_retry_of_an_event_in_flight_waits_for_its_first_copy() {
        let dir = tempdir();
        let c = Cluster::new(dir.path(), None).await;
        let client = client(&c.addrs);
        let mut p = client.producer("retry", "w");
        p.send(0, b"a", b"first");
        p.flush().await.unwrap();
        p.send(1, b"b", b"another");
        p.flush().await.unwrap();
        assert_eq!(p.in_flight(), 2, "no id repeated: both in flight");
        p.send(2, b"a", b"again");
        p.flush().await.unwrap();
        assert_eq!(
            p.in_flight(),
            1,
            "the retry went once nothing was in flight"
        );
        p.send(3, b"c", b"new");
        p.flush().await.unwrap();
        assert_eq!(p.in_flight(), 2, "what was acknowledged holds nothing back");
        p.sync().await.unwrap();
        let mut k = client.producer("keys", "w");
        for _ in 0..2 {
            k.put(0, b"8 bytes.", b"v");
            k.flush().await.unwrap();
        }
        assert_eq!(k.in_flight(), 2, "a compaction key is not a dedup id");
        k.sync().await.unwrap();
    }

    /// Why: a chunked reader pointed at a stream that is not chunked, or at an event it cannot
    /// hold, must say so and go on: the events it can read still come, the error is the next
    /// poll's (the events of this one are not lost to it), and it is reported once. A `put`
    /// on a chunked producer is a whole event, tagged like any other.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_chunked_reader_reports_what_it_passes_over_once_and_reads_on() {
        let dir = tempdir();
        let c = Cluster::new(dir.path(), None).await;
        let client = client(&c.addrs);
        // an event with no tag at all, from a producer that is not chunked
        let mut plain = client.producer("mixed", "plain");
        plain.send(0, &[], &[]);
        plain.sync().await.unwrap();
        let mut chunked = client.producer("mixed", "chunked");
        chunked.set_chunked(true);
        chunked.set_compression(false); // (as sent: the chunks are the same events either way)
        chunked.put(1, b"key", b"a value");
        chunked.send(2, &[], b"an event");
        chunked.sync().await.unwrap();
        let mut r = client.consumer_at("mixed", Default::default());
        r.set_chunked(true);
        let mut got: Vec<Vec<u8>> = vec![];
        let mut errors = 0;
        for _ in 0..6 {
            match r.poll(1 << 20).await {
                Ok(evs) => got.extend(evs.into_iter().map(|e| e.payload.to_vec())),
                Err(e) => {
                    assert!(e.to_string().contains("without a chunk tag"), "{e}");
                    errors += 1;
                }
            }
        }
        got.sort();
        assert_eq!(got, [b"a value".to_vec(), b"an event".to_vec()]);
        assert_eq!(errors, 1, "reported once");
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(6))]

        #[test]
        fn events_larger_than_a_batch_come_back_whole_once_and_in_order(
            down in prop::option::of(0usize..3),
            sizes in prop::collection::vec(prop_oneof![0usize..2_000, 400_000usize..3_500_000], 1..5),
            polls in 0usize..4,
        ) {
            let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(4).enable_all().build().unwrap();
            rt.block_on(large(down, sizes, polls))?;
        }
    }

    /// Why: the SDK talks to nodes it does not run: one of another version, one that hangs.
    /// A node that answers a list with something else, or takes no feed, must be an error
    /// the caller reads, within the client's timeout: not a panic, and not a wait for ever.
    #[tokio::test]
    async fn a_node_that_answers_a_list_with_something_else_or_takes_no_feed_is_an_error() {
        use leader0_cluster::proto::{ControlResp, Frame, Kind};
        use tokio::io::AsyncWriteExt;
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let at = format!("tcp://{}", l.local_addr().unwrap());
        // it takes a hello, answers every control request as it would a delete, and says
        // nothing to a subscription
        tokio::spawn(async move {
            while let Ok((s, _)) = l.accept().await {
                tokio::spawn(async move {
                    let (mut r, mut w) = s.into_split();
                    let mut buf = bytes::BytesMut::new();
                    while let Ok(Some(f)) = leader0_cluster::rpc::read_frame(&mut r, &mut buf).await
                    {
                        let deleted = ControlResp::Deleted { epoch: 7 };
                        let (kind, body) = match f.kind {
                            Kind::Hello => (
                                Kind::Ack,
                                leader0_cluster::proto::PEER_PROTOCOL.to_le_bytes().to_vec(),
                            ),
                            Kind::Control => {
                                (Kind::ControlResp, serde_json::to_vec(&deleted).unwrap())
                            }
                            _ => continue,
                        };
                        let mut out = bytes::BytesMut::new();
                        Frame::new(kind, f.req_id, body.into()).encode_into(&mut out);
                        w.write_all(&out).await.unwrap();
                    }
                });
            }
        });
        let timeout = std::time::Duration::from_millis(200);
        let client = Client::connect_with_timeout(&[at], "tok", timeout).unwrap();
        let e = client.streams_page("acme/", "", 10).await.unwrap_err();
        assert!(format!("{e:#}").contains("unexpected Deleted"), "{e:#}");
        let Err(e) = client.tail("acme/s", &Default::default()).await else {
            panic!("a feed no node confirmed")
        };
        let e = format!("{e:#}");
        assert!(
            e.starts_with("no node took the feed: ") && e.contains("did not confirm"),
            "{e}"
        );
    }

    /// Every start of a producer is a new writer log. Starts at one event each, `n` of them,
    /// with `read` polling the stream every 64; the ids sent, in order.
    async fn starts(client: &Client, n: usize, read: &mut leader0_client::Consumer) -> Vec<String> {
        let (mut sent, mut got) = (vec![], vec![]);
        for i in 0..n {
            let mut p = client.producer("churn", "crash-looping");
            let id = format!("{i}");
            p.send(i as u64, b"", id.as_bytes());
            p.sync().await.unwrap();
            sent.push(id);
            if i % 64 == 63 {
                got.extend(ids(&drain(read).await));
            }
        }
        got.extend(ids(&drain(read).await));
        got.sort();
        sent.sort();
        assert_eq!(got, sent, "each start's event once");
        sent
    }

    /// Why: a reader's cursor named every writer log it read, and every producer start is a
    /// new one: past `MAX_CURSOR_LOGS` starts every node refused it, and the group took the
    /// commit of it, so a reader resumed from there was refused too, for good.
    /// The epochs of a writer that a reader has read to their end fold into one entry of
    /// its cursor (the CursorBound model in crates/models/src/cursor.rs): it reads on past any number of starts, and
    /// so do a reader resumed from its commit and one from a cursor kept from before, longer
    /// than a node takes.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_reader_reads_on_past_more_writer_starts_than_a_cursor_names() {
        use leader0_cluster::proto::MAX_CURSOR_LOGS;
        let dir = tempdir();
        let c = Cluster::new(dir.path(), None).await;
        let client = client(&c.addrs);
        let mut reader = (client.consumer("churn", "g", Start::Beginning).await).unwrap();
        starts(&client, MAX_CURSOR_LOGS + 100, &mut reader).await;
        // (folded once it names a quarter of what a node takes)
        let logs = reader.cursor().len();
        assert!(logs <= MAX_CURSOR_LOGS / 2, "{logs} logs");
        commit(&reader).await;
        let mut p = client.producer("churn", "crash-looping");
        p.send(0, b"", b"after");
        p.sync().await.unwrap();
        assert_eq!(ids(&drain(&mut reader).await), ["after"]);
        let or = Box::new(Start::End);
        let mut resumed = client.consumer("churn", "g", Start::Committed { or }).await;
        assert_eq!(ids(&drain(resumed.as_mut().unwrap()).await), ["after"]);
        // a cursor that names every log at its end, as one kept before the fold did
        let kept = client.end("churn").await.unwrap();
        assert!(kept.len() > MAX_CURSOR_LOGS);
        let mut old = client.consumer_at("churn", kept);
        p.send(1, b"", b"later");
        p.sync().await.unwrap();
        assert_eq!(ids(&drain(&mut old).await), ["later"]);
        assert!(old.cursor().len() < 8, "{} logs", old.cursor().len());
    }

    /// Why: a live feed's position (`Tail::cursor`) names a log per writer start it has
    /// seen, and a feed opened again from it (its connection or its node went) was refused
    /// past `MAX_CURSOR_LOGS` starts, by every node, for good: the SDK's polls fold their
    /// cursor, its feeds did not. A feed is opened from a folded cursor: it goes
    /// on past any number of starts, and gives nothing of the folded epochs again.
    ///
    /// The feed reads the starts as one backlog: its position is the same as a feed's that
    /// saw each start as it came, and a node's cursor read walks every log of the stream
    /// (`Store::read_cursor`), so a wake per start made this test quadratic and starved the
    /// appends on a loaded runner.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_feed_goes_on_past_more_writer_starts_than_a_cursor_names() {
        use leader0_cluster::proto::MAX_CURSOR_LOGS;
        let dir = tempdir();
        let c = Cluster::new(dir.path(), None).await;
        let client = client(&c.addrs);
        let n = MAX_CURSOR_LOGS + 100;
        async fn next(feed: &mut leader0_cluster::client::Tail) -> leader0_cluster::proto::Batch {
            let wait = tokio::time::timeout(PATIENCE, feed.next());
            wait.await.expect("a batch").expect("the feed").unwrap()
        }
        for i in 0..n {
            let mut p = client.producer("churn", "crash-looping");
            p.send(i as u64, b"", format!("{i}").as_bytes());
            p.sync().await.unwrap();
        }
        let mut feed = client.tail("churn", &Default::default()).await.unwrap();
        let mut got = vec![];
        while got.len() < n {
            got.extend(ids(&next(&mut feed).await.try_events().unwrap()));
        }
        got.sort();
        got.dedup();
        assert_eq!(got.len(), n, "each start's event once");
        let stood = feed.cursor();
        assert!(stood.len() > MAX_CURSOR_LOGS, "{} logs", stood.len());
        drop(feed);
        // opened again from where it stood
        let at = leader0_cluster::store::cursor_from_wire(stood, "churn");
        let mut again = client.tail("churn", &at).await.unwrap();
        let mut p = client.producer("churn", "crash-looping");
        p.send(0, b"", b"after");
        p.sync().await.unwrap();
        assert_eq!(
            ids(&next(&mut again).await.try_events().unwrap()),
            ["after"]
        );
        assert!(again.cursor().len() < 8, "{} logs", again.cursor().len());
    }

    /// Why: a fold names, at the reader's position, every log at or below its mark it is not
    /// past the end of. One retention took all of reads nothing, so named at 0 it stayed for
    /// good, and a reader from the start of a stream whose early starts retention took passed
    /// the cap again (TrimDone in the CursorBound model in crates/models/src/cursor.rs). What retention took on every
    /// node is past its end.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_reader_from_the_start_folds_away_what_retention_took() {
        use leader0_cluster::proto::MAX_CURSOR_LOGS;
        let dir = tempdir();
        let c = Cluster::new(dir.path(), None).await;
        let client = client(&c.addrs);
        // ("short/*" keeps 150 KB: the large ones go, all but the last few)
        let (mut x, mut kept) = (1u64, vec![]);
        for (n, size) in [(MAX_CURSOR_LOGS - 500, 1000), (1200, 8)] {
            for i in 0..n {
                let mut p = client.producer("short/churn", "crash-looping");
                let body: Vec<u8> = (0..size)
                    .map(|_| {
                        x = x
                            .wrapping_mul(6364136223846793005)
                            .wrapping_add(1442695040888963407);
                        (x >> 56) as u8
                    })
                    .collect();
                p.send(i as u64, b"", &body);
                p.sync().await.unwrap();
                if size == 8 {
                    kept.push(body);
                }
            }
            for n in &c.nodes {
                n.local.apply_retention().await.unwrap();
            }
        }
        let mut r = client.consumer_at("short/churn", Default::default());
        let got: Vec<Vec<u8>> = drain(&mut r)
            .await
            .into_iter()
            .map(|e| e.payload.to_vec())
            .collect();
        let mut small: Vec<Vec<u8>> = got.into_iter().filter(|b| b.len() == 8).collect();
        small.sort();
        kept.sort();
        assert_eq!(small, kept, "the starts retention kept, each once");
        let logs = r.cursor().len();
        assert!(logs <= MAX_CURSOR_LOGS / 2, "{logs} logs");
    }

    /// Why: a writer that never comes back (a deployment that names it after its pod, so every
    /// rollout is a new one) is never fenced, so its log stayed in a reader's cursor for good,
    /// even once retention took all of it: past `MAX_CURSOR_LOGS` writers every poll was
    /// refused. A log retention took on every node, past where the reader stands,
    /// is forgotten (`Forget` in crates/models' cursor.rs): a reader reads on past any number
    /// of writers, and a feed opened from a position that names them all does too.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_reader_and_a_feed_go_on_past_more_writers_than_a_cursor_names_once_retention_took_them()
     {
        use leader0_cluster::proto::MAX_CURSOR_LOGS;
        let dir = tempdir();
        let c = Cluster::new(dir.path(), None).await;
        let client = client(&c.addrs);
        // ("short/*" keeps 150 KB: each pod's 1000 bytes go, all but the last few)
        let mut x = 1u64;
        let mut r = client.consumer_at("short/pods", Default::default());
        for i in 0..MAX_CURSOR_LOGS + 300 {
            let mut p = client.producer("short/pods", &format!("pod-{i}"));
            let body: Vec<u8> = (0..1000)
                .map(|_| {
                    x = x
                        .wrapping_mul(6364136223846793005)
                        .wrapping_add(1442695040888963407);
                    (x >> 56) as u8
                })
                .collect();
            p.send(0, b"", &body);
            p.sync().await.unwrap();
            if i % 64 == 63 {
                drain(&mut r).await;
                for n in &c.nodes {
                    n.local.apply_retention().await.unwrap();
                }
            }
        }
        drain(&mut r).await;
        let logs = r.cursor().len();
        assert!(logs <= MAX_CURSOR_LOGS / 2, "{logs} logs");
        // a feed from every log's end: over the cap, until what retention took is forgotten
        let at = client.end("short/pods").await.unwrap();
        assert!(at.len() > MAX_CURSOR_LOGS, "{} logs", at.len());
        let mut feed = client.tail("short/pods", &at).await.unwrap();
        let mut p = client.producer("short/pods", "pod-after");
        p.send(0, b"", b"after");
        p.sync().await.unwrap();
        let wait = tokio::time::timeout(PATIENCE, feed.next());
        let b = wait.await.expect("a batch").expect("the feed").unwrap();
        assert_eq!(ids(&b.try_events().unwrap()), ["after"]);
    }
}
