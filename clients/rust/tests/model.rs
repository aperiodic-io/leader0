//! Model-based test of the whole path (SDK, mesh client, RPC, node, store, WAL) on a 3-node
//! cluster of the `leader0-node` binary built from this tree (`testkit`). Ported from leader0's
//! `crates/client/tests/model.rs`, the same models: two producer replicas send the same events
//! with dedup ids, and readers read from the beginning, resume from a committed position, and
//! start at the end, against a model of what was acked, with one node down from the start until
//! it joins.

mod model {
    use leader0_client::testkit;
    use leader0_client::{Client, Event, Start};
    use proptest::prelude::*;
    use serde_json::json;
    use std::collections::BTreeSet;

    #[derive(Clone, Debug)]
    enum Op {
        /// producer replica 0 or 1 sends these dedup ids (flushed, not awaited)
        Send(u8, Vec<u8>),
        ReadAll,
        /// read part, commit, and resume from the committed position on a new consumer
        Resume(u32),
        End,
        /// the node that was down starts
        Join,
    }

    fn ops() -> impl Strategy<Value = Vec<Op>> {
        prop::collection::vec(
            prop_oneof![
                6 => (0u8..2, prop::collection::vec(0u8..24, 1..6)).prop_map(|(p, ids)| Op::Send(p, ids)),
                1 => Just(Op::ReadAll),
                1 => (64u32..512).prop_map(Op::Resume),
                1 => Just(Op::End),
                1 => Just(Op::Join),
            ],
            1..24,
        )
    }

    /// Three nodes; `down` is not started (it refuses connections) until `Op::Join`.
    struct Cluster {
        addrs: Vec<String>,
        c: testkit::Cluster,
    }

    impl Cluster {
        async fn new(down: Option<usize>) -> Cluster {
            let mut o = testkit::Options::nodes(3)
                .up(&(0..3).filter(|&i| Some(i) != down).collect::<Vec<_>>())
                .set("rpc_timeout_ms", json!(1000))
                .set("segment_size", json!(1 << 20));
            o.token = "tok".into();
            let c = tokio::task::spawn_blocking(move || testkit::Cluster::new(o))
                .await
                .unwrap()
                .unwrap();
            Cluster {
                addrs: c.nodes.clone(),
                c,
            }
        }

        /// Starts node `i`.
        async fn start(&mut self, i: usize) {
            tokio::task::block_in_place(|| self.c.start(i)).unwrap();
        }
    }

    /// A commit, asked again until it is acknowledged, as a caller does: the test's peers
    /// time out after 300 ms, and on a busy machine a replicate of the position can take
    /// longer (the commit is then not acknowledged; committing the same position again is).
    async fn commit(c: &leader0_client::Consumer) {
        let mut r = c.commit().await;
        for _ in 0..50 {
            if r.is_ok() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            r = c.commit().await;
        }
        r.unwrap();
    }

    async fn drain(c: &mut leader0_client::Consumer) -> Vec<Event> {
        let mut out = vec![];
        loop {
            let evs = c.poll(4096).await.unwrap();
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
        let mut cluster = Cluster::new(down).await;
        let client = Client::connect(&cluster.addrs, "tok").unwrap();
        let mut ps = [client.producer("raw", "a"), client.producer("raw", "b")];
        let mut acked: BTreeSet<String> = BTreeSet::new();
        let (mut t, mut resumes) = (1u64, 0u32);
        for op in ops {
            if let Op::Send(p, evs) = op {
                for id in evs {
                    t += 1;
                    let id = format!("e{id}");
                    ps[p as usize].send(t, id.as_bytes(), id.as_bytes());
                    acked.insert(id);
                }
                ps[p as usize].flush().await.unwrap();
                continue;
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
                    // a group of its own: one read again from its beginning commits behind
                    // itself, which moves nothing (rule A: a rewind takes a group back)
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
                        cluster.start(i).await;
                    }
                }
                Op::Send(..) => unreachable!(),
            }
        }
        Ok(())
    }

    /// Why: a deleted stream must read as empty through the SDK on a cluster, with a node down
    /// or not, while the name stays usable: what a producer created after the delete sends is
    /// read, what one that wrote before it sends is refused.
    async fn delete(down: Option<usize>, before: u8, after: u8) -> Result<(), TestCaseError> {
        let c = Cluster::new(down).await;
        let client = Client::connect(&c.addrs, "tok").unwrap();
        let mut old = client.producer("sessions/1", "w");
        let mut kept = client.producer("sessions/2", "w");
        for i in 0..before {
            old.send(i as u64, &[], &[i]);
            kept.send(i as u64, &[], &[i]);
        }
        old.sync().await.unwrap();
        kept.sync().await.unwrap();
        // (asked again until acknowledged: a replica can be slower than the RPC timeout)
        let mut floor = client.delete("sessions/1").await;
        for _ in 0..50 {
            if floor.is_ok() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            floor = client.delete("sessions/1").await;
        }
        let floor = floor.unwrap();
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
        fn a_cluster_delivers_every_acked_event_once(
            down in prop::option::of(0usize..3), ops in ops(),
        ) {
            let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(4).enable_all().build().unwrap();
            rt.block_on(run(down, ops))?;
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
        let c = Cluster::new(down).await;
        let client = Client::connect(&c.addrs, "tok").unwrap();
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

    /// Why: a node keeps the copy of a dedup id that reaches it first, and batches in flight
    /// reach it in any order, so a retry sent beside its first copy could be the one kept and
    /// the event read out of order (the Retry model in crates/models/src/client.rs). A batch that repeats an id of one
    /// in flight is sent only once nothing is; one that repeats none, or carries a
    /// compaction key (`put`), goes beside the others as before.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_retry_of_an_event_in_flight_waits_for_its_first_copy() {
        let c = Cluster::new(None).await;
        let client = Client::connect(&c.addrs, "tok").unwrap();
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
        let c = Cluster::new(None).await;
        let client = Client::connect(&c.addrs, "tok").unwrap();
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
        use leader0_wire::proto::{Control, ControlResp, Frame, Kind};
        use tokio::io::AsyncWriteExt;
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let at = format!("tcp://{}", l.local_addr().unwrap());
        // it takes a hello, answers every control request but a list under `its/` as it would a
        // delete, and says nothing to a subscription
        tokio::spawn(async move {
            while let Ok((s, _)) = l.accept().await {
                tokio::spawn(async move {
                    let (mut r, mut w) = s.into_split();
                    let mut buf = bytes::BytesMut::new();
                    while let Ok(Some(f)) = leader0_wire::rpc::read_frame(&mut r, &mut buf).await {
                        let answer = match serde_json::from_slice(&f.body) {
                            Ok(Control::Streams { prefix, .. }) if prefix == "its/" => {
                                ControlResp::Streams {
                                    names: vec!["its/1".into()],
                                    more: true,
                                    of: None,
                                }
                            }
                            _ => ControlResp::Deleted { epoch: 7 },
                        };
                        let (kind, body) = match f.kind {
                            Kind::Hello => (
                                Kind::Ack,
                                leader0_wire::proto::PEER_PROTOCOL.to_le_bytes().to_vec(),
                            ),
                            Kind::Control => {
                                (Kind::ControlResp, serde_json::to_vec(&answer).unwrap())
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
        let page = client.streams_page("its/", "", 1).await.unwrap();
        assert_eq!(page, (vec!["its/1".to_string()], true));
        let e = client.streams_page("acme/", "", 10).await.unwrap_err();
        assert!(format!("{e:#}").contains("unexpected Deleted"), "{e:#}");
        #[cfg(feature = "wire")]
        let Err(e) = client.tail("acme/s", &Default::default()).await else {
            panic!("a feed no node confirmed")
        };
        #[cfg(feature = "wire")]
        assert!(
            format!("{e:#}").starts_with("no node took the feed: ")
                && format!("{e:#}").contains("did not confirm"),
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
        use leader0_wire::proto::MAX_CURSOR_LOGS;
        let c = Cluster::new(None).await;
        let client = Client::connect(&c.addrs, "tok").unwrap();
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
}
