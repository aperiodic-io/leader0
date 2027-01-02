//! The SDK against real nodes: clusters of the `leader0-node` binary built from this tree
//! (`testkit`), 1 to 3 nodes, some started late. Ported from leader0's
//! `crates/client/tests/sdk.rs`, the same tests, the nodes as processes instead of in the test's
//! process.

// (it runs on the real clock: the seam is the crate's own code)
#![allow(clippy::disallowed_methods)]
use leader0_client::testkit::{Cluster, Options};
use leader0_client::{Client, Event, Start};
use serde_json::json;
use std::collections::BTreeSet;

/// Nodes `up` of three are started; the others start later (`start`).
async fn cluster(up: &[u32]) -> Cluster {
    cluster_of(3, up).await
}

/// Nodes `up` of `n`, each in its own failure domain. A node started later (`start`)
/// has what it held when the cell formed, and catches up.
async fn cluster_of(n: usize, up: &[u32]) -> Cluster {
    try_cluster(n, up).await
}

/// A cluster for a test of what holds on any cluster, one node or three.
async fn any_cluster() -> Cluster {
    try_cluster(3, &[0, 1, 2]).await
}

/// A cluster of `n` nodes, those in `up` started.
async fn try_cluster(n: usize, up: &[u32]) -> Cluster {
    let mut o = Options::nodes(n)
        .up(&up.iter().map(|&i| i as usize).collect::<Vec<_>>())
        .set("rpc_timeout_ms", json!(1000))
        .set("segment_size", json!(1 << 20));
    o.token = "tok".into();
    tokio::task::spawn_blocking(move || Cluster::new(o))
        .await
        .unwrap()
        .unwrap()
}

/// Starts node `i`, which was not started with the cluster.
async fn start(c: &mut Cluster, i: u32) {
    tokio::task::block_in_place(|| c.start(i as usize)).unwrap();
}

fn names(evs: &[Event]) -> Vec<String> {
    evs.iter()
        .map(|e| String::from_utf8(e.payload.to_vec()).unwrap())
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replicas_publish_the_same_events_and_a_reader_sees_each_once_in_writer_order() {
    let c = any_cluster().await;
    let client = Client::connect(&c.nodes, "tok").unwrap();
    let mut a = client.producer("raw.trades.x", "producer-a");
    let mut b = client.producer("raw.trades.x", "producer-b");
    for i in 0..50u64 {
        let id = format!("trade-{i}");
        a.send(i, id.as_bytes(), format!("t{i}").as_bytes());
        b.send(i, id.as_bytes(), format!("t{i}").as_bytes());
        if i % 10 == 9 {
            a.sync().await.unwrap();
            b.sync().await.unwrap();
        }
    }
    let mut r = client
        .consumer("raw.trades.x", "archiver", Start::Beginning)
        .await
        .unwrap();
    let mut got = vec![];
    loop {
        let evs = r.poll(4096).await.unwrap();
        if evs.is_empty() {
            break;
        }
        got.extend(evs);
    }
    let set: BTreeSet<String> = names(&got).into_iter().collect();
    assert_eq!(set.len(), 50, "every event once");
    assert_eq!(got.len(), 50, "no duplicate of a replica's event");
    for w in ["producer-a", "producer-b"] {
        let seqs: Vec<u64> = got
            .iter()
            .filter(|e| e.writer == w)
            .map(|e| e.seq)
            .collect();
        assert!(
            seqs.windows(2).all(|p| p[0] < p[1]),
            "{w} in order: {seqs:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_producer_at_a_log_it_names_continues_it_and_its_retry_is_a_duplicate() {
    // a caller that keeps a writer log's identity itself (leader0's HTTP door, under a
    // client's key) sends the log's next events from another process
    let c = any_cluster().await;
    let client = Client::connect(&c.nodes, "tok").unwrap();
    let mut a = client.producer_at("s", "w", 7, 0);
    a.send(1, b"id0", b"t0");
    a.send(2, b"id1", b"t1");
    a.sync().await.unwrap();
    // the same events at the same place: a retry, stored once
    let mut retry = client.producer_at("s", "w", 7, 0);
    retry.send(1, b"id0", b"t0");
    retry.send(2, b"id1", b"t1");
    retry.sync().await.unwrap();
    let mut next = client.producer_at("s", "w", 7, 2);
    assert_eq!(next.position().1, 2);
    next.send(3, b"id2", b"t2");
    next.sync().await.unwrap();
    let mut r = client.consumer("s", "g", Start::Beginning).await.unwrap();
    let mut got = vec![];
    loop {
        let evs = r.poll(1 << 20).await.unwrap();
        if evs.is_empty() {
            break;
        }
        got.extend(evs);
    }
    assert_eq!(names(&got), ["t0", "t1", "t2"]);
    let logs: Vec<(u64, u64)> = got.iter().map(|e| (e.epoch, e.seq)).collect();
    assert_eq!(logs, [(7, 0), (7, 1), (7, 2)]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_poll_is_empty_only_when_caught_up_even_past_a_batch_dedup_emptied() {
    // replica b's copy of a's event is a batch with every event dropped by dedup; a reader in
    // small steps reaches it, and an empty poll there would read as "caught up" before b's next
    let c = any_cluster().await;
    let client = Client::connect(&c.nodes, "tok").unwrap();
    let (mut a, mut b) = (client.producer("s", "a"), client.producer("s", "b"));
    a.send(1, b"id0", b"t0");
    a.sync().await.unwrap();
    b.send(2, b"id0", b"t0");
    b.sync().await.unwrap();
    b.send(3, b"id1", b"t1");
    b.sync().await.unwrap();
    let mut r = client.consumer("s", "g", Start::Beginning).await.unwrap();
    let mut got = vec![];
    loop {
        let evs = r.poll(1).await.unwrap();
        if evs.is_empty() {
            break;
        }
        got.extend(evs);
    }
    assert_eq!(names(&got), ["t0", "t1"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_committed_position_resumes_on_another_node_losing_and_repeating_nothing() {
    let c = cluster(&[1, 2]).await; // node 0 is down: every client fails over
    let client = Client::connect(&c.nodes, "tok").unwrap();
    let mut p = client.producer("raw.trades.x", "producer-a");
    for i in 0..40u64 {
        p.send(i, format!("id{i}").as_bytes(), format!("t{i}").as_bytes());
        if i % 5 == 4 {
            p.sync().await.unwrap(); // batches of 5: the read unit
        }
    }
    let mut r = client
        .consumer("raw.trades.x", "archiver", Start::Beginning)
        .await
        .unwrap();
    let first = r.poll(300).await.unwrap();
    assert!(!first.is_empty() && first.len() < 40, "{}", first.len());
    r.commit().await.unwrap();
    // a new archiver pod: resumes at the commit through whichever node answers
    let mut r2 = client
        .consumer(
            "raw.trades.x",
            "archiver",
            Start::Committed {
                or: Box::new(Start::Beginning),
            },
        )
        .await
        .unwrap();
    let mut rest = vec![];
    loop {
        let evs = r2.poll(1 << 20).await.unwrap();
        if evs.is_empty() {
            break;
        }
        rest.extend(evs);
    }
    let all: Vec<String> = names(&first).into_iter().chain(names(&rest)).collect();
    assert_eq!(all, (0..40).map(|i| format!("t{i}")).collect::<Vec<_>>());
    // an archiver keeps its own cursor in its checkpoint and resumes from it
    let mut r3 = client.consumer_at("raw.trades.x", r.cursor().clone());
    assert_eq!(names(&r3.poll(1 << 20).await.unwrap()), names(&rest));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_client_commits_the_cursor_it_kept_not_how_far_its_reader_got() {
    // The archiver reads ahead of its uploads: it may commit only what is durable in the object
    // store, so it keeps that cursor itself and commits it, while its consumer is further on.
    let c = any_cluster().await;
    let client = Client::connect(&c.nodes, "tok").unwrap();
    let mut p = client.producer("raw.trades.x", "producer-a");
    for i in 0..20u64 {
        p.send(i, format!("id{i}").as_bytes(), format!("t{i}").as_bytes());
    }
    p.sync().await.unwrap();
    let mut r = client
        .consumer("raw.trades.x", "archiver", Start::Beginning)
        .await
        .unwrap();
    let read = r.poll(1 << 20).await.unwrap();
    assert_eq!(read.len(), 20);
    let mut uploaded = leader0_client::Cursor::new();
    let log = r.cursor().keys().next().unwrap().clone();
    uploaded.insert(log.clone(), 10); // t0..t9 are durable; t10.. only read
    client
        .commit("archiver", "raw.trades.x", &uploaded)
        .await
        .unwrap();
    let mut resumed = client
        .consumer(
            "raw.trades.x",
            "archiver",
            Start::Committed {
                or: Box::new(Start::End),
            },
        )
        .await
        .unwrap();
    assert_eq!(resumed.cursor().get(&log), Some(&10));
    assert_eq!(
        names(&resumed.poll(1 << 20).await.unwrap()),
        (10..20).map(|i| format!("t{i}")).collect::<Vec<_>>()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_new_group_can_start_at_a_time() {
    let c = any_cluster().await;
    let client = Client::connect(&c.nodes, "tok").unwrap();
    let mut p = client.producer("raw.trades.x", "producer-a");
    p.send(1, b"old", b"old");
    p.sync().await.unwrap();
    // (a margin either side of `since`: a start at a time reads what the cell stamped at or after
    // it, and the cell's time, the middle of its nodes' clocks, may trail this one's by a little:
    // R20 in clients/ARCHITECTURE.md, issue 347)
    tokio::time::sleep(std::time::Duration::from_millis(30)).await;
    let since = leader0_client::now_ms();
    tokio::time::sleep(std::time::Duration::from_millis(30)).await;
    p.send(2, b"new", b"new");
    p.sync().await.unwrap();
    let mut r = client
        .consumer(
            "raw.trades.x",
            "seeded",
            Start::Committed {
                or: Box::new(Start::Time(since)),
            },
        )
        .await
        .unwrap();
    assert_eq!(names(&r.poll(1 << 20).await.unwrap()), ["new"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_producer_keeps_several_batches_in_flight_and_sync_waits_for_all() {
    let c = any_cluster().await;
    let client = Client::connect(&c.nodes, "tok").unwrap();
    let mut p = client.producer("raw.trades.x", "producer-a");
    for i in 0..200u64 {
        p.send(i, format!("id{i}").as_bytes(), format!("t{i}").as_bytes());
        if i % 10 == 9 {
            p.flush().await.unwrap(); // queues the batch; at most the window waits for acks
            assert!(p.in_flight() <= leader0_client::MAX_IN_FLIGHT);
        }
    }
    p.sync().await.unwrap();
    assert_eq!(p.in_flight(), 0);
    let mut r = client.consumer_at("raw.trades.x", Default::default());
    let mut got = vec![];
    loop {
        let evs = r.poll(1 << 20).await.unwrap();
        if evs.is_empty() {
            break;
        }
        got.extend(evs);
    }
    assert_eq!(
        names(&got),
        (0..200).map(|i| format!("t{i}")).collect::<Vec<_>>()
    );
}

/// A dedup id travels as itself up to 1 KiB (the nodes hash it by their own secrets);
/// a longer one as its 16-byte xxh3; none, never deduplicated.
#[test]
fn dedup_ids_travel_as_themselves_and_long_ones_as_16_bytes() {
    let id = b"binance-futures-p3-123456";
    assert_eq!(leader0_client::dedup_key(id), id.to_vec());
    let most = vec![7u8; 1024];
    assert_eq!(leader0_client::dedup_key(&most), most);
    let long = vec![7u8; 1025];
    assert_eq!(leader0_client::dedup_key(&long).len(), 16);
    assert_eq!(
        leader0_client::dedup_key(&long),
        leader0_client::dedup_key(&long)
    );
    assert_ne!(
        leader0_client::dedup_key(&long),
        leader0_client::dedup_key(&[8u8; 1025])
    );
    assert!(
        leader0_client::dedup_key(b"").is_empty(),
        "no id: never deduplicated"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn producers_compress_by_default_and_readers_decompress() {
    let c = any_cluster().await;
    let client = Client::connect(&c.nodes, "tok").unwrap();
    let mut p = client.producer("raw.trades.x", "producer-a");
    let mut plain = client.producer("raw.trades.x", "producer-b");
    plain.set_compression(false);
    for i in 0..100u64 {
        let payload =
            format!(r#"{{"exchange":"binance","symbol":"BTCUSDT","trade_id":{i},"side":"buy"}}"#);
        p.send(i, format!("a{i}").as_bytes(), payload.as_bytes());
        plain.send(i, format!("b{i}").as_bytes(), payload.as_bytes());
    }
    p.sync().await.unwrap();
    plain.sync().await.unwrap();
    // (an acknowledged batch is on two nodes of the three, and on the third a moment later:
    // the node a poll reads may be that one, and an empty poll is its end, not the stream's)
    let mut r = client.consumer_at("raw.trades.x", Default::default());
    let mut evs = vec![];
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while evs.len() < 200 && std::time::Instant::now() < deadline {
        evs.extend(r.poll(1 << 20).await.unwrap());
        if evs.len() < 200 {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    }
    assert_eq!(evs.len(), 200);
    assert_eq!(
        evs.iter()
            .filter(|e| e.payload.starts_with(b"{\"exchange\""))
            .count(),
        200
    );
    // the compressed writer's batch is the smaller of the two: what a node that holds both stores
    let a: u64 = evs
        .iter()
        .filter(|e| e.writer == "producer-a")
        .map(|e| e.payload.len() as u64)
        .sum();
    use leader0_wire::proto::{Control, ControlResp};
    let addrs = c.nodes.iter().map(|n| n.parse().unwrap()).collect();
    let mc = leader0_wire::client::MeshClient::new(addrs, "tok".into()).unwrap();
    let mut held = None;
    for i in 0..c.nodes.len() {
        match mc.control(i, &Control::Status).await.unwrap() {
            ControlResp::Status(s) if s.events == 200 => held = Some(s.bytes),
            ControlResp::Status(_) => {}
            r => panic!("{r:?}"),
        }
    }
    let bytes = held.expect("an acknowledged batch is on two nodes: one holds both");
    assert!(
        bytes < 2 * a,
        "stored {bytes} bytes for {a} + {a} payload bytes"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_end_of_a_stream_is_every_acked_event_even_when_one_node_is_behind() {
    // Why: an acked batch is on 2 of 3 nodes, not on all 3. A reader that takes one node's end
    // as the stream's end (an archiver's replay, a new group at Start::End) would stop short, or skip
    // events, whenever that node is behind: just restarted, or repairing.
    let mut c = cluster(&[1, 2]).await;
    let client = Client::connect(&c.nodes, "tok").unwrap();
    // a stream whose clients ask node 0 first: the node that will be behind
    let stream = (0..)
        .map(|i| format!("raw.trades.{i}"))
        .find(|s| xxhash_rust::xxh3::xxh3_64(s.as_bytes()).is_multiple_of(3))
        .unwrap();
    let mut p = client.producer(&stream, "w");
    for i in 0..40u64 {
        p.send(i, format!("id{i}").as_bytes(), b"x");
        if i % 10 == 9 {
            p.flush().await.unwrap();
        }
    }
    p.sync().await.unwrap();
    start(&mut c, 0).await; // behind: it catches up from its peers

    let end = client.end(&stream).await.unwrap();
    assert_eq!(end.values().sum::<u64>(), 40, "every acked event: {end:?}");
    let at_end = client.consumer(&stream, "g", Start::End).await.unwrap();
    assert_eq!(
        at_end.cursor(),
        &end,
        "a new group at the end skips nothing it should not"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reader_is_caught_up_only_when_no_node_holds_more_even_when_its_node_is_behind() {
    // Why: an acked batch is on 2 of 3 nodes. A reader whose node is behind (its producer failed
    // over past it, it restarted, it repairs) got an empty poll there and took it for the end:
    // acked events missing from a full read (the client model test found it under load).
    let mut c = cluster(&[1, 2]).await;
    let client = Client::connect(&c.nodes, "tok").unwrap();
    // a stream whose clients ask node 0 first: the node that will be behind
    let stream = (0..)
        .map(|i| format!("raw.trades.{i}"))
        .find(|s| xxhash_rust::xxh3::xxh3_64(s.as_bytes()).is_multiple_of(3))
        .unwrap();
    let mut p = client.producer(&stream, "w");
    for i in 0..40u64 {
        p.send(i, format!("id{i}").as_bytes(), format!("e{i}").as_bytes());
    }
    p.sync().await.unwrap();
    start(&mut c, 0).await; // behind: it catches up from its peers
    let mut r = client
        .consumer(&stream, "all", Start::Beginning)
        .await
        .unwrap();
    let mut got = vec![];
    loop {
        let evs = r.poll(1 << 20).await.unwrap();
        if evs.is_empty() {
            break;
        }
        got.extend(evs);
    }
    assert_eq!(got.len(), 40, "every acked event: {:?}", names(&got));
}

/// The tail's next `n` events, each within 10 s: a lost one fails the test, and does not hang it.
#[cfg(feature = "wire")]
async fn take(tl: &mut leader0_wire::client::Tail, n: usize) -> Vec<String> {
    let mut got = vec![];
    while got.len() < n {
        let next = tokio::time::timeout(std::time::Duration::from_secs(10), tl.next());
        let batch = match next.await {
            Ok(Some(batch)) => batch.unwrap(),
            Ok(None) => panic!("the tail ended after {got:?}"),
            Err(_) => panic!("nothing more within 10 s of {got:?}"),
        };
        got.extend(names(&batch.events().collect::<Vec<_>>()));
    }
    got
}

#[cfg(feature = "wire")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tail_reopened_from_its_cursor_loses_and_repeats_nothing() {
    // R13 (clients/ARCHITECTURE.md): a tail's feed ends when its node goes; one opened again
    // from its cursor, on whichever node takes it, goes on past exactly what it read. Go's
    // TestATailResumesFromItsPositionThroughAnotherNode, conformance C18.
    let mut c = cluster(&[0, 1, 2]).await;
    let client = Client::connect(&c.nodes, "tok").unwrap();
    let stream = "tail.resume";
    let mut p = client.producer(stream, "w");
    for i in 0..3 {
        p.send(1, b"", format!("e{i}").as_bytes());
        p.sync().await.unwrap();
    }
    let mut tl = client.tail(stream, &Default::default()).await.unwrap();
    assert_eq!(take(&mut tl, 3).await, ["e0", "e1", "e2"]);
    // (the node that serves the tail: `tail` asks the node that answered the client last)
    tokio::task::block_in_place(|| c.kill(client.first_node())).unwrap();
    let end = tokio::time::timeout(std::time::Duration::from_secs(10), tl.next()).await;
    let end = end.expect("the tail did not end within 10 s of its node's kill");
    assert!(
        !matches!(end, Some(Ok(_))),
        "the tail went on past its node"
    );
    for i in 3..5 {
        p.send(1, b"", format!("e{i}").as_bytes());
        p.sync().await.unwrap();
    }
    let log = |writer, epoch| leader0_client::LogId {
        stream: stream.into(),
        writer,
        epoch,
    };
    let cursor = (tl.cursor().into_iter())
        .map(|(writer, epoch, next)| (log(writer, epoch), next))
        .collect();
    let mut tl = client.tail(stream, &cursor).await.unwrap();
    assert_eq!(take(&mut tl, 2).await, ["e3", "e4"]);
    let more = tokio::time::timeout(std::time::Duration::from_secs(1), tl.next()).await;
    assert!(more.is_err(), "the reopened tail gave more than was left");
}

/// Conformance C22 (rules R5, R9): a producer with a token the node refuses is StillInFlight at
/// its deadline, as any producer's batch no node took: it is kept and sent again, and the resend
/// could be stored, so it is not NotSent. The message names the refusal, and nothing is read.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_producer_with_a_refused_token_is_still_in_flight_naming_the_refusal() {
    let c = try_cluster(1, &[0]).await;
    let mut bad = Client::connect_with_timeout(
        &c.nodes,
        "not-the-token",
        std::time::Duration::from_millis(500),
    )
    .unwrap();
    bad.set_append_deadline(std::time::Duration::from_millis(1500))
        .unwrap();
    let mut p = bad.producer("auth.p", "w");
    p.send(1, b"", b"x");
    let e = p.sync().await.unwrap_err();
    let said = format!("{e:#}");
    assert!(e.still_in_flight() && !e.outcome_unknown(), "{said}");
    assert!(said.contains("token") || said.contains("refused"), "{said}");
    let client = Client::connect(&c.nodes, "tok").unwrap();
    let mut r = client
        .consumer("auth.p", "g", Start::Beginning)
        .await
        .unwrap();
    assert!(r.poll(1 << 20).await.unwrap().is_empty());
}

/// Why: a client sends every request to one node and no other while it answers (no stream is
/// routed by a hash of its name any more): a write acknowledged through any node of a cell is
/// what a read through any other sees at once. An event, a commit and a delete, each through
/// node `w`, read through node `r` by a client given that node alone: the events are all there
/// and a poll is empty only past them, the end is past them, the position is the last one
/// committed, and the floor is the delete's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_through_any_node_is_read_through_every_node() {
    let c = any_cluster().await;
    let through = |i: usize| Client::connect(&[c.nodes[i].as_str()], "tok").unwrap();
    let mut written = vec![];
    for w in 0..3 {
        let writer = through(w);
        let mut p = writer.producer("any", &format!("w{w}"));
        for i in 0..3u64 {
            let name = format!("e{w}-{i}");
            p.send(i, name.as_bytes(), name.as_bytes());
            written.push(name);
        }
        p.sync().await.unwrap();
        let mut at = writer.consumer("any", "g", Start::Beginning).await.unwrap();
        while !at.poll(1 << 20).await.unwrap().is_empty() {}
        at.commit().await.unwrap();
        for r in 0..3 {
            let reader = through(r);
            let mut cr = reader.consumer("any", "x", Start::Beginning).await.unwrap();
            let mut got = vec![];
            loop {
                let evs = cr.poll(1 << 20).await.unwrap();
                if evs.is_empty() {
                    break;
                }
                got.extend(names(&evs));
            }
            let (mut got, mut want) = (got, written.clone());
            got.sort();
            want.sort();
            assert_eq!(got, want, "written through {w}, read through {r}");
            let end = reader.end("any").await.unwrap();
            assert_eq!(&end, cr.read_position(), "the end, through {r}");
            let (committed, ..) = reader.position("g", "any").await.unwrap();
            let committed = committed.map(|c| {
                leader0_client::Cursor::from_iter(c.into_iter().map(|(writer, epoch, seq)| {
                    let log = leader0_client::LogId {
                        stream: "any".into(),
                        writer,
                        epoch,
                    };
                    (log, seq)
                }))
            });
            assert_eq!(
                committed.as_ref(),
                Some(at.cursor()),
                "the position, through {r}"
            );
        }
    }
    for w in 0..3 {
        let s = format!("gone{w}");
        let writer = through(w);
        let mut p = writer.producer(&s, "w");
        p.send(0, b"", b"x");
        p.sync().await.unwrap();
        let below = writer.delete(&s).await.unwrap();
        assert!(below > 0);
        for r in 0..3 {
            let floor = through(r).deleted_below(&s).await.unwrap();
            assert_eq!(floor, below, "deleted through {w}, asked through {r}");
        }
    }
}
