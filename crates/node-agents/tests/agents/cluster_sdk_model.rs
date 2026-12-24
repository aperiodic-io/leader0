//! On three nodes of the agents' build: the SDK's
//! agent features (`leader0-client-agents`: mailboxes, context extents, a node's read of one
//! event) through the whole path (SDK, mesh client, RPC, node, store, WAL) on an in-process
//! 3-node cluster over loopback TCP whose nodes are `NodeOf<NoTenants<Agents>>`.
// (it runs on the real clock: the seam is the crate's own code)
#![allow(clippy::disallowed_methods)]

mod model {
    use leader0_client::{Client, Event, Rebuild, Start};
    use leader0_client_agents::{
        ClientExt, ConsumerExt, ExtentsReader, ExtentsWriter, ProducerExt,
    };
    use leader0_cluster::control::NoTenants;
    use leader0_cluster::node::{NodeConfig, NodeOf, PeerConfig, StreamConfig};
    use leader0_node_agents::Agents;
    use proptest::prelude::*;
    use std::sync::Arc;
    use std::time::Duration;

    /// The agents' build's cluster node.
    type Node = NodeOf<NoTenants<Agents>>;

    /// The longest a step of these tests waits for what it means: a node's replicate to its
    /// peers, the client's answer, an append tried again (`Ack { status: Unknown }` is an
    /// answer under load, and a byte-identical batch sent again is stored once), a commit, a
    /// delete, a feed's next batch. A loaded runner takes seconds for one fsync: these tests
    /// are about what is delivered, not how soon, and a bound shorter than the machine's
    /// slowest step was a failure of the machine, not of the cluster.
    const PATIENCE: Duration = Duration::from_secs(120);

    /// How long an `aged/*` stream keeps an event.
    const AGED_MS: u64 = 3_600_000;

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
                    // a class whose streams keep an hour
                    c.streams.insert(
                        "aged/*".into(),
                        StreamConfig {
                            retention_ms: Some(AGED_MS),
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

    /// A commit, asked again until it is acknowledged, as a caller does (committing the same
    /// position again is the same commit).
    async fn commit<R: Rebuild>(c: &leader0_client::Consumer<R>) {
        again(|| c.commit()).await
    }

    async fn drain<R: Rebuild>(c: &mut leader0_client::Consumer<R>) -> Vec<Event> {
        let mut out = vec![];
        let end = tokio::time::Instant::now() + PATIENCE;
        loop {
            // (a consumer resumed past a batch only a node that is down holds waits for its
            // repair before it reads back its dedup window (the rule `whole`): asked again, as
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

    /// An event's bytes: its own, so that no mix of two events equals a third.
    fn large_payload(i: usize, n: usize) -> Vec<u8> {
        (0..n).map(|j| (i * 31 + j / 7) as u8).collect()
    }

    /// Why: the agent conventions (`leader0_client_agents::agent`) against nodes, step by step against
    /// what was sent: a mailbox read through the agent's group goes on after its commit, with
    /// what was sent while it was away; a requester takes the reply with its id among others;
    /// a restart reads its own key's newest checkpoint and goes on from its cursor.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_agent_s_mailbox_replies_and_checkpoints_go_on_from_where_they_were() {
        use leader0_client_agents::agent::{Checkpoint, Mailboxes, Message, Messages, Replies};
        let dir = tempdir();
        let c = Cluster::new(dir.path(), None).await;
        let client = client(&c.addrs);
        let msg = |id: &str, to: &str| Message {
            id: id.into(),
            reply_to: to.into(),
            body: bytes::Bytes::copy_from_slice(id.as_bytes()),
        };
        let inbox = leader0_client_agents::agent::inbox("acme", "a1");
        let send = async |stream: &str, ms: &[Message]| {
            let mut p = client.producer(stream, "w");
            ms.iter().for_each(|m| p.message(m));
            p.sync().await.unwrap();
        };
        let taken = |evs: Vec<Event>| -> Vec<String> {
            (evs.iter())
                .map(|e| Message::decode(&e.payload).unwrap().id)
                .collect()
        };
        send(&inbox, &[msg("m0", "acme/r"), msg("m1", "acme/r")]).await;
        let mut a = client.mailbox("acme", "a1").await.unwrap();
        assert_eq!(taken(drain(&mut a).await), ["m0", "m1"]);
        commit(&a).await;
        send(&inbox, &[msg("m2", "acme/r")]).await;
        let mut a = client.mailbox("acme", "a1").await.unwrap();
        assert_eq!(taken(drain(&mut a).await), ["m2"]);

        // replies: the one with the requester's id, past another's, waited for until it comes
        send("acme/r", &[msg("m0", "").reply("a0")]).await;
        let mut r = client.consumer_at("acme/r", Default::default());
        let later = async {
            tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            send("acme/r", &[msg("m2", "").reply("a2")]).await;
        };
        let (got, ()) = tokio::join!(r.reply("m2"), later);
        let got = got.unwrap();
        assert_eq!((got.id.as_str(), &got.body[..]), ("m2", &b"a2"[..]));

        // checkpoints: the newest under each key, and none under a key never put
        assert_eq!(client.restore("state", "a1").await.unwrap(), None);
        let cp = |state: &'static [u8]| Checkpoint {
            stream: inbox.clone(),
            cursor: a.cursor().clone(),
            missed: a.missed().clone(),
            state: bytes::Bytes::from_static(state),
        };
        let mut p = client.producer("state", "agent");
        p.checkpoint("a1", &cp(b"old"));
        p.checkpoint("other", &cp(b"another's"));
        p.checkpoint("a1", &cp(b"new"));
        p.sync().await.unwrap();
        let back = client.restore("state", "a1").await.unwrap().unwrap();
        assert_eq!(back, cp(b"new"));
        send(&inbox, &[msg("m3", "")]).await;
        let mut again = client.consumer_at(&back.stream, back.cursor);
        assert_eq!(taken(drain(&mut again).await), ["m3"]);
    }

    /// The requests of an agent's session, from `steps` of (kind, new bytes): each request is
    /// the conversation so far and a new message; now and then the oldest message is dropped,
    /// or the request is another one altogether.
    fn session(steps: &[(u8, usize)]) -> Vec<Vec<u8>> {
        let mut x = 0x2545_F491_4F6C_DD1Du64;
        let mut msgs: Vec<Vec<u8>> = vec![];
        (steps.iter().enumerate())
            .map(|(i, &(kind, n))| {
                let mut msg = vec![0u8; n];
                for b in &mut msg {
                    x ^= x << 13;
                    x ^= x >> 7;
                    x ^= x << 17;
                    *b = x as u8;
                }
                match kind {
                    0 => return msg,
                    1 if !msgs.is_empty() => drop(msgs.remove(0)),
                    _ => {}
                }
                msgs.push(msg);
                let head = format!("{{\"call\":{i},\"system\":\"you are an agent\",\"messages\":[");
                [head.as_bytes(), &msgs.concat(), b"]}"].concat()
            })
            .collect()
    }

    fn payloads(evs: Vec<Event>) -> Vec<Vec<u8>> {
        evs.into_iter().map(|e| e.payload.to_vec()).collect()
    }

    /// Why: an agent's requests repeat the conversation so far, and with extents on the stream
    /// holds what each adds. Through the SDK on a cluster, with a node down or not, whatever
    /// the session does and wherever the producer's limits start a new arena, a reader gets
    /// every request back whole, once and in order: from the beginning, from a position it
    /// committed anywhere (it goes back to its arena's start by itself), and from the end
    /// while the session goes on. A reader without the mode sees what is stored.
    async fn extents(
        down: Option<usize>,
        steps: Vec<(u8, usize)>,
        limits: (u32, usize),
        polls: usize,
        later: usize,
    ) -> Result<(), TestCaseError> {
        let dir = tempdir();
        let c = Cluster::new(dir.path(), down).await;
        let client = client(&c.addrs);
        let want = session(&steps);
        let later = later.min(want.len());
        let mut p = client
            .producer("acme/session", "agent")
            .with_hook(ExtentsWriter::default());
        p.set_extents(Some(leader0_client_agents::Extents {
            reset_events: limits.0,
            arena_bytes: limits.1,
        }));
        for (i, e) in want[..want.len() - later].iter().enumerate() {
            p.send(i as u64, &[], e);
            if i % 3 == 2 {
                p.flush().await.unwrap(); // several batches in flight
            }
        }
        p.sync().await.unwrap();
        prop_assert!(
            p.extent_bytes()
                <= 3 * (limits.1 + want.iter().map(|e| e.len()).max().unwrap_or(0)) + 4096
        );
        let mut tail = client
            .consumer("acme/session", "tail", Start::End)
            .await
            .unwrap()
            .with_hook(ExtentsReader::default());
        tail.set_extents(true);
        prop_assert!(drain(&mut tail).await.is_empty(), "events past the end");
        for (i, e) in want.iter().enumerate().skip(want.len() - later) {
            p.send(i as u64, &[], e);
        }
        p.sync().await.unwrap();
        let got = payloads(drain(&mut tail).await);
        prop_assert!(
            got == want[want.len() - later..],
            "{} events after the end",
            got.len()
        );

        let mut all = client
            .consumer("acme/session", "g", Start::Beginning)
            .await
            .unwrap()
            .with_hook(ExtentsReader::default());
        all.set_extents(true);
        let events = drain(&mut all).await;
        // one event alone, rebuilt by a node, for a reader that holds nothing
        for e in events.iter().rev().step_by(4) {
            let one = client
                .event("acme/session", &e.writer, e.epoch, e.seq)
                .await
                .unwrap();
            prop_assert!(one.as_ref() == Some(&e.payload), "event {} alone", e.seq);
        }
        let got = payloads(events);
        prop_assert!(got == want, "{} events of {}", got.len(), want.len());
        prop_assert_eq!(all.passed_over(), 0);
        // a reader that stops after a few batches, commits, and another that resumes
        let mut a = client
            .consumer("acme/session", "h", Start::Beginning)
            .await
            .unwrap()
            .with_hook(ExtentsReader::default());
        a.set_extents(true);
        let mut first = vec![];
        for _ in 0..polls {
            first.extend(a.poll(1).await.unwrap());
        }
        commit(&a).await;
        let or = Box::new(Start::End);
        let mut b = client
            .consumer("acme/session", "h", Start::Committed { or })
            .await
            .unwrap()
            .with_hook(ExtentsReader::default());
        b.set_extents(true);
        let both = payloads([first, drain(&mut b).await].concat());
        prop_assert!(
            both == want,
            "{} events over the two readers, {} sent",
            both.len(),
            want.len()
        );
        // without the mode: the stored events, each a chunk tag and a version
        let raw = drain(&mut client.consumer_at("acme/session", Default::default())).await;
        prop_assert!(raw.len() >= want.len());
        prop_assert!(raw.iter().all(|e| e.payload[0] <= 3));
        Ok(())
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(12))]

        #[test]
        fn an_extents_stream_reads_back_every_request_whole_from_anywhere(
            down in prop::option::of(0usize..3),
            steps in prop::collection::vec((prop_oneof![1 => Just(0u8), 2 => Just(1u8), 7 => Just(2u8)], 0usize..3_000), 1..30),
            limits in (1u32..9, prop_oneof![0usize..40_000, Just(32 << 20)]),
            polls in 0usize..6, later in 0usize..8,
        ) {
            let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(4).enable_all().build().unwrap();
            rt.block_on(extents(down, steps, limits, polls, later))?;
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_extents_stream_stores_a_session_s_context_once() {
        // Why: this is what the mode is for. 60 requests of a conversation that grows by 2 KB
        // hold 3.6 MB; the stream holds what each adds, and the conversation again where the
        // producer let go of its arena (`park`, for a session gone idle).
        let dir = tempdir();
        let c = Cluster::new(dir.path(), None).await;
        let client = client(&c.addrs);
        let sent = session(&[(2, 2000); 60]);
        let logical: usize = sent.iter().map(|e| e.len()).sum();
        let mut p = client
            .producer("acme/session-1", "agent")
            .with_hook(ExtentsWriter::default());
        p.set_extents(Some(Default::default()));
        for (i, e) in sent.iter().enumerate() {
            if i == 40 {
                assert!(p.extent_bytes() > 80_000, "the arena and the last request");
                p.park();
                assert_eq!(p.extent_bytes(), 0);
            }
            p.send(i as u64, b"", e);
            p.sync().await.unwrap();
        }
        let mut r = client
            .consumer_at("acme/session-1", Default::default())
            .with_hook(ExtentsReader::default());
        r.set_extents(true);
        let got = drain(&mut r).await;
        assert!(got.windows(2).all(|w| w[0].seq < w[1].seq));
        assert_eq!(
            got.last().unwrap().event_time_us,
            59,
            "an event keeps its time"
        );
        assert!(payloads(got) == sent);
        // a reader that starts inside an arena, with the rest of the session in its first
        // read: it goes back for the arena, and what else that read held of the log is read
        // again after it
        let mut some = client
            .consumer_at("acme/session-1", Default::default())
            .with_hook(ExtentsReader::default());
        some.set_extents(true);
        let n = some.poll(1).await.unwrap().len();
        assert!((1..39).contains(&n), "{n}");
        let mut late = client
            .consumer_at("acme/session-1", some.cursor().clone())
            .with_hook(ExtentsReader::default());
        late.set_extents(true);
        assert!(payloads(late.poll(4 << 20).await.unwrap()) == sent[n..]);
        let mut plain = client.consumer_at("acme/session-1", Default::default());
        let stored: usize = drain(&mut plain)
            .await
            .iter()
            .map(|e| e.payload.len())
            .sum();
        assert!(
            logical > 3_600_000 && stored * 15 < logical,
            "{stored} of {logical}"
        );
        // a producer that is not of the mode holds nothing, and its `park` is nothing
        let mut plain = client
            .producer("acme/plain", "agent")
            .with_hook(ExtentsWriter::default());
        plain.park();
        assert_eq!(plain.extent_bytes(), 0);
        assert_eq!(
            r.passed_over()
                + client
                    .consumer_at("x", Default::default())
                    .with_hook(ExtentsReader::default())
                    .passed_over(),
            0
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_read_rebuilds_about_a_budget_of_bytes_and_the_next_goes_on_from_its_cursor() {
        // Why: `max_bytes` bounds the stored bytes a read looks at, and an event stored as a
        // recipe of a few bytes rebuilds to megabytes: twelve sends of one 3 MB body are a few
        // KB stored after the first, and a read that rebuilt them all would hold 36 MB (a
        // tenant can make that gigabytes in a gateway). A read stops once it has rebuilt
        // `POLL_REBUILT_BYTES`, and its cursor is right there: a reader that resumes from it
        // gets the next event, none again and none passed over.
        let dir = tempdir();
        let c = Cluster::new(dir.path(), None).await;
        let client = client(&c.addrs);
        let body = large_payload(1, 3 << 20);
        let mut p = client
            .producer("acme/big", "agent")
            .with_hook(ExtentsWriter::default());
        p.set_extents(Some(Default::default()));
        for i in 0..12 {
            p.send(i, b"", &body);
            p.sync().await.unwrap();
        }
        let (mut times, mut pages) = (vec![], 0);
        let mut r = client
            .consumer_at("acme/big", Default::default())
            .with_hook(ExtentsReader::default());
        loop {
            r.set_extents(true);
            let page = r.poll(8 << 20).await.unwrap();
            if page.is_empty() {
                break;
            }
            let rebuilt: usize = page.iter().map(|e| e.payload.len()).sum();
            assert!(
                rebuilt < leader0_client_agents::POLL_REBUILT_BYTES + body.len(),
                "a read rebuilt {rebuilt} bytes"
            );
            assert!(page.iter().all(|e| e.payload[..] == body[..]));
            times.extend(page.iter().map(|e| e.event_time_us));
            pages += 1;
            // (a new reader at the cut: it goes back for the arena, and yields from the cut)
            r = client
                .consumer_at("acme/big", r.cursor().clone())
                .with_hook(ExtentsReader::default());
        }
        assert_eq!(times, (0..12).collect::<Vec<u64>>());
        assert!(pages >= 2, "{pages}");
        // and a reader that keeps going sees the same, page after page
        let mut r = client
            .consumer_at("acme/big", Default::default())
            .with_hook(ExtentsReader::default());
        r.set_extents(true);
        let all = drain(&mut r).await;
        assert_eq!(all.len(), 12);
        assert!(all.windows(2).all(|w| w[0].seq < w[1].seq));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_extents_producer_refuses_dedup_ids_and_puts_and_stops_after_a_failed_append() {
        // Why: an event the broker drops (a dedup id seen before, a compacted key written again)
        // takes with it bytes that later events name, so both are refused where they are sent.
        // And after an append failed the producer has encoded events against bytes the stream
        // may not hold, and the broker serves nothing of a writer log past a missing batch: the
        // producer must stop, loudly (the Extents model in crates/models/src/client_agents.rs), and a new producer's events
        // must be readable.
        let dir = tempdir();
        let c = Cluster::new(dir.path(), None).await;
        let client = client(&c.addrs);
        let sent = session(&[(2, 2000); 12]);
        let mut p = client
            .producer("acme/session-2", "agent")
            .with_hook(ExtentsWriter::default());
        p.set_extents(Some(Default::default()));
        p.send(0, b"", &sent[0]);
        p.send(1, b"an-id", &sent[1]);
        let e = p.flush().await.unwrap_err().to_string();
        assert!(
            e.contains("acme/session-2/agent") && e.contains("no dedup ids"),
            "{e}"
        );
        p.put(1, b"key", &sent[1]);
        let e = p.sync().await.unwrap_err().to_string();
        assert!(e.contains("not compacted"), "{e}");
        p.send(1, b"", &vec![0; leader0_client::MAX_EVENT_BYTES + 1]);
        let e = p.sync().await.unwrap_err().to_string();
        assert!(e.contains("is over"), "{e}");
        for e in &sent[1..4] {
            p.send(1, b"", e);
        }
        p.sync().await.unwrap(); // the refused events were not sent; the others are

        // the stream is deleted under the producer: its next append is refused
        assert!(client.delete("acme/session-2").await.unwrap() > 0);
        p.send(4, b"", &sent[4]);
        p.send(4, b"", &sent[5]);
        let e = p.sync().await.unwrap_err().to_string();
        assert!(
            !e.contains("sends nothing more"),
            "the append's own error: {e}"
        );
        p.send(5, b"", &sent[5]);
        let e = p.sync().await.unwrap_err().to_string();
        assert!(
            e.contains("an append failed") && e.contains("sends nothing more"),
            "{e}"
        );
        assert!(p.flush().await.is_err(), "and again");
        assert!(!p.is_full(), "what it had buffered is gone");

        // a new producer is a new writer log with its own arena
        let mut p = client
            .producer("acme/session-2", "agent")
            .with_hook(ExtentsWriter::default());
        p.set_extents(Some(Default::default()));
        for e in &sent[4..] {
            p.send(9, b"", e);
        }
        p.sync().await.unwrap();
        let mut r = client
            .consumer_at("acme/session-2", Default::default())
            .with_hook(ExtentsReader::default());
        r.set_extents(true);
        assert!(payloads(drain(&mut r).await) == sent[4..]);

        // a reader of the mode on a stream that is not of it says so, once, and reads on
        let mut plain = client.producer("acme/plain", "agent");
        plain.send(0, b"", b"\x09not an extents event");
        plain.sync().await.unwrap();
        let mut r = client
            .consumer_at("acme/plain", Default::default())
            .with_hook(ExtentsReader::default());
        r.set_extents(true);
        assert!(r.poll(1 << 20).await.unwrap().is_empty());
        let e = r.poll(1 << 20).await.unwrap_err().to_string();
        assert!(e.contains("chunk tag 9"), "{e}");
        assert!(r.poll(1 << 20).await.unwrap().is_empty(), "reported once");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_node_rebuilds_one_event_and_says_what_retention_took() {
        // Why: a reader without the stream's arena (a debugger opening one request) asks a
        // node for one event. It gets the event's bytes; `None` for an event retention took
        // or took the arena's start of, for good, on a stream whose class keeps 150 KB; and an
        // error, not an event, for what is not one: a sequence number inside an event, an
        // event of another mode, an event larger than a frame. A node that is down is passed
        // over (the ExtentsRead model in crates/models/src/extents.rs).
        for down in [None, Some(0), Some(1), Some(2)] {
            let dir = tempdir();
            let c = Cluster::new(dir.path(), down).await;
            let client = client(&c.addrs);
            // 40 requests of a conversation's last 5 messages of 8 KB, a new arena every 8:
            // an arena is about 100 KB, the stream keeps 150 KB (a stream that keeps less than
            // an arena keeps nothing a reader can rebuild)
            let steps: Vec<(u8, usize)> = (0..40).map(|i| (1 + (i < 5) as u8, 8000)).collect();
            let sent = session(&steps);
            let mut p = client
                .producer("short/session", "agent")
                .with_hook(ExtentsWriter::default());
            p.set_extents(Some(leader0_client_agents::Extents {
                reset_events: 8,
                ..Default::default()
            }));
            for (i, e) in sent.iter().enumerate() {
                p.send(i as u64, b"", e);
                p.sync().await.unwrap();
            }
            let mut r = client
                .consumer_at("short/session", Default::default())
                .with_hook(ExtentsReader::default());
            r.set_extents(true);
            let kept = drain(&mut r).await;
            let first = sent.len() - kept.len();
            assert!(
                first >= 8 && kept.len() >= 8,
                "{first} trimmed, {} kept",
                kept.len()
            );
            assert_eq!(first % 8, 0, "a reader starts at a reset");
            assert!(payloads(kept.clone()) == sent[first..]);
            let (writer, epoch) = (kept[0].writer.clone(), kept[0].epoch);
            let event = |seq: u64| client.event("short/session", &writer, epoch, seq);
            // what a consumer yields, a node rebuilds; what retention took is gone
            assert_eq!(
                event(kept[5].seq).await.unwrap(),
                Some(kept[5].payload.clone())
            );
            assert_eq!(event(0).await.unwrap(), None, "trimmed");
            // an event the stream still holds whose arena's start is trimmed: gone as well
            // (the consumer passed these over)
            if r.passed_over() > 0 {
                assert_eq!(event(kept[0].seq - 1).await.unwrap(), None, "an orphan");
            }
            // whichever node a stream's readers ask first, and whichever is down: every node
            // is asked before the reader gives up (eight streams: every first node)
            for i in 0..8 {
                let name = format!("acme/one-{i}");
                let mut p = client
                    .producer(&name, "agent")
                    .with_hook(ExtentsWriter::default());
                p.set_extents(Some(Default::default()));
                p.send(0, b"", name.as_bytes());
                p.sync().await.unwrap();
                let e = drain(&mut client.consumer_at(&name, Default::default())).await;
                let one = client.event(&name, "agent", e[0].epoch, 0).await.unwrap();
                assert_eq!(
                    one.as_deref(),
                    Some(name.as_bytes()),
                    "{name}, down: {down:?}"
                );
            }
            // past the log's end: no node holds it
            let e = event(10_000).await.unwrap_err();
            assert!(
                format!("{e:#}").contains("short/session/agent seq 10000"),
                "{e:#}"
            );
        }
        let dir = tempdir();
        let c = Cluster::new(dir.path(), None).await;
        let client = client(&c.addrs);
        // a 17 MiB event: several stored events, and more than a frame holds (bytes that do not
        // compress, so that it is stored at about its size)
        let mut x = 0x9E37_79B9_7F4A_7C15u64;
        let large: Vec<u8> = (0..17usize << 20)
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                x as u8
            })
            .collect();
        let mut p = client
            .producer("acme/large", "agent")
            .with_hook(ExtentsWriter::default());
        p.set_extents(Some(Default::default()));
        p.send(0, b"", &large);
        p.send(1, b"", b"a small one after it");
        p.sync().await.unwrap();
        let mut r = client
            .consumer_at("acme/large", Default::default())
            .with_hook(ExtentsReader::default());
        r.set_extents(true);
        let got = drain(&mut r).await;
        assert!(got.len() == 2 && got[0].payload[..] == large[..]);
        let event = |seq: u64| client.event("acme/large", "agent", got[0].epoch, seq);
        let e = format!("{:#}", event(0).await.unwrap_err());
        assert!(e.contains("larger than a frame"), "{e}");
        let e = format!("{:#}", event(1).await.unwrap_err());
        assert!(e.contains("not the start of an event"), "{e}");
        assert_eq!(
            event(got[1].seq).await.unwrap().unwrap(),
            "a small one after it"
        );
        // an event of a stream that is not of the mode
        let mut plain = client.producer("acme/plain", "agent");
        plain.set_chunked(true);
        plain.send(0, b"", b"\x09a chunked event, no extents");
        plain.sync().await.unwrap();
        let e = client.event("acme/plain", "agent", 0, 0).await.unwrap_err();
        assert!(format!("{e:#}").contains("acme/plain/agent seq 0"), "{e:#}");
    }

    /// Why: each node trims by its own clock and its own bytes, so one may be past an event its
    /// peers still hold. Whichever node a reader asks first, it gets the event while any node
    /// that answers holds it, and is told it is gone once none does, a node down or not.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_event_one_node_trimmed_is_read_from_another() {
        for down in [None, Some(0), Some(1), Some(2)] {
            let dir = tempdir();
            let c = Cluster::new(dir.path(), down).await;
            let client = client(&c.addrs);
            // (eight streams: every node is the first asked of some)
            let mut logs = vec![];
            for i in 0..8 {
                let name = format!("aged/{i}");
                let mut p = client
                    .producer(&name, "agent")
                    .with_hook(ExtentsWriter::default());
                p.set_extents(Some(Default::default()));
                p.send(0, b"", name.as_bytes());
                p.sync().await.unwrap();
                logs.push(p.position().0.clone());
            }
            // (every node holds them: the third copy may land after the ack)
            for (node, log) in c
                .nodes
                .iter()
                .flat_map(|n| logs.iter().map(move |l| (n, l)))
            {
                again(|| async {
                    let held = node.local.store.ids(log, 0, 1).map_err(|e| e.to_string())?;
                    (!held.is_empty())
                        .then_some(())
                        .ok_or("not here yet".to_string())
                })
                .await;
            }
            for (n, node) in c.nodes.iter().enumerate() {
                let ahead = leader0_node::store::now_ms() + 2 * AGED_MS;
                node.local.apply_retention_at(ahead).await.unwrap();
                for log in &logs {
                    assert!(node.local.store.trimmed(log, 0), "{log:?} on {n}");
                    let got = client.event(&log.stream, &log.writer, log.epoch, 0).await;
                    let want = (n + 1 < c.nodes.len()).then_some(log.stream.as_bytes());
                    let got = got.unwrap();
                    assert_eq!(got.as_deref(), want, "{log:?}, {n} trimmed, down: {down:?}");
                }
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn retention_inside_an_arena_is_passed_over_and_a_large_request_takes_several_batches() {
        // Why: the broker trims an extents stream as any stream. A trim inside an arena
        // leaves events whose arena's start is gone: a consumer must pass those over, count
        // them, and yield the rest whole from the next reset (here a class that keeps
        // 150 KB, arenas of about 100 KB). And a request over a batch must go as several
        // batches, as a chunked producer's does: the mode includes chunking.
        let dir = tempdir();
        let c = Cluster::new(dir.path(), None).await;
        let client = client(&c.addrs);
        let steps: Vec<(u8, usize)> = (0..40).map(|i| (1 + (i < 5) as u8, 8000)).collect();
        let sent = session(&steps);
        let mut p = client
            .producer("short/session", "agent")
            .with_hook(ExtentsWriter::default());
        p.set_extents(Some(leader0_client_agents::Extents {
            reset_events: 8,
            ..Default::default()
        }));
        for (i, e) in sent.iter().enumerate() {
            p.send(i as u64, b"", e);
            p.sync().await.unwrap();
        }
        let mut r = client
            .consumer_at("short/session", Default::default())
            .with_hook(ExtentsReader::default());
        r.set_extents(true);
        let kept = payloads(drain(&mut r).await);
        let first = sent.len() - kept.len();
        assert!(
            first >= 8 && kept.len() >= 8,
            "{first} trimmed, {} kept",
            kept.len()
        );
        assert_eq!(first % 8, 0, "a reader starts at a reset");
        assert!(kept == sent[first..]);
        assert!(
            (1..8).contains(&r.passed_over()),
            "{} passed over",
            r.passed_over()
        );

        // 9 MiB that lz4 cannot shrink: more than the broker takes in one batch
        let mut x = 7u64;
        let large: Vec<u8> = (0..9usize << 20)
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                x as u8
            })
            .collect();
        let mut p = client
            .producer("acme/large", "agent")
            .with_hook(ExtentsWriter::default());
        p.set_extents(Some(Default::default()));
        p.send(0, b"", &large);
        p.sync().await.unwrap();
        let mut r = client
            .consumer_at("acme/large", Default::default())
            .with_hook(ExtentsReader::default());
        r.set_extents(true);
        let got = drain(&mut r).await;
        assert!(got.len() == 1 && got[0].payload[..] == large[..]);

        // a reader that stops with chunks of a request in hand: its position is the
        // request's start, not how far it has read, so the reader that resumes gets it whole
        let mut p = client
            .producer("acme/resume", "agent")
            .with_hook(ExtentsWriter::default());
        p.set_extents(Some(Default::default()));
        p.send(0, b"", b"a small request");
        p.send(1, b"", &large[..3 << 20]);
        p.sync().await.unwrap();
        let mut a = client
            .consumer_at("acme/resume", Default::default())
            .with_hook(ExtentsReader::default());
        a.set_extents(true);
        let first = a.poll(1).await.unwrap();
        assert_eq!(
            first.len(),
            1,
            "the small one; the large one's first chunk came with it"
        );
        let at = a.cursor().clone();
        assert_eq!(
            at.values().copied().collect::<Vec<_>>(),
            [1],
            "at the large one's start"
        );
        let mut b = client
            .consumer_at("acme/resume", at)
            .with_hook(ExtentsReader::default());
        b.set_extents(true);
        let rest = drain(&mut b).await;
        assert!(rest.len() == 1 && rest[0].payload[..] == large[..3 << 20]);
    }
}
