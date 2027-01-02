// Most of these tests are of the Enterprise edition; its helpers go unused without it.

use super::*;

use proptest::prelude::*;

proptest! {
    /// Why: a delete deletes the writer logs below its floor, so the floor must be above
    /// every one the nodes asked hold (or an acknowledged batch survives its delete), and
    /// no lower than the floor the stream has here (a second delete never returns less
    /// than the first deleted). The lowest such, and no clock: a writer's epoch is its
    /// own choice (a clock in seconds, a counter), and a floor at the node's clock in
    /// nanoseconds would shut every such writer out of the name for good.
    #[test]
    fn a_delete_s_floor_is_just_above_every_writer_log_and_never_below_the_last(
        held in prop_oneof![Just(0), any::<u64>()],
        epochs in prop::collection::vec(prop_oneof![0u64..9, any::<u64>()], 0..5),
        last: bool,
    ) {
        let epochs: Vec<u64> = epochs.into_iter().chain(last.then_some(u64::MAX)).collect();
        match delete_floor(held, &epochs) {
            Ok(f) => {
                prop_assert!(!last && f >= held && epochs.iter().all(|&e| e < f));
                prop_assert!(f == held || epochs.contains(&(f - 1)), "the lowest such");
            }
            Err(_) => prop_assert!(epochs.contains(&u64::MAX)),
        }
    }
}

fn batch(stream: &str, epoch: u64, seq: u64) -> Bytes {
    let log = LogId {
        stream: stream.into(),
        writer: "w".into(),
        epoch,
    };
    Batch::encode(&log, seq, &[(seq, b"x")]).unwrap()
}

fn seqs(node: &Node, stream: &str) -> Vec<(u64, u64)> {
    let (bs, _) = node
        .store
        .read_cursor(stream, &Cursor::new(), 1 << 20)
        .unwrap();
    (bs.into_iter().map(|b| Batch::parse(b).unwrap().id))
        .map(|id| (id.log.epoch, id.first_seq))
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_client_appends_to_the_node_s_own_streams() {
    // Why: the floors' stream and the readers' positions are the node's own records, and
    // a delete applies when its record is durable, whoever wrote it. A client that could
    // append there (the unscoped token could) deleted any stream below any epoch, the
    // last one included (a name no writer can use again), thousands a batch, past every
    // check `Control::Delete` makes. Only the node writes them.
    let d = tempfile::tempdir().unwrap();
    let mut c = NodeConfig::single(0, "a", d.path().into(), "tok".into());
    c.segment_size = 1 << 20;
    let node = Node::open(c).await.unwrap();
    assert!(node.append(1, batch("s", 1, 0)).await.is_success());
    let floors = LogId {
        stream: FLOORS.into(),
        writer: "x".into(),
        epoch: 1,
    };
    let forged = Batch::encode(&floors, 0, &[(0, &encode_floor("s", u64::MAX)[..])]).unwrap();
    for b in [forged, batch(POSITIONS, 1, 0), batch("__anything", 1, 0)] {
        for ident in [Ident::Client, Ident::Peer(1, 0)] {
            let f = Frame::new(Kind::Append, 1, encode_append(1, &b));
            let ack = parse_frame_ack(&node.handle(f, ident).await.unwrap()).unwrap();
            assert_eq!(ack.status, AckStatus::Rejected, "{ident:?}");
        }
    }
    assert_eq!((node.store.floor("s"), seqs(&node, "s")), (0, vec![(1, 0)]));
    assert!(
        node.store.lsns(FLOORS).unwrap().is_empty()
            && node.store.lsns("__anything").unwrap().is_empty()
    );
    // a name that only looks alike is a stream as any other, and a batch too short to
    // name one is refused as ever
    let f = Frame::new(Kind::Append, 1, encode_append(1, &batch("_s", 1, 0)));
    let ack = parse_frame_ack(&node.handle(f, Ident::Client).await.unwrap()).unwrap();
    assert!(ack.is_success());
    for short in [&b"PCB4"[..], b"PCB4\x09", b"PCB4\x02\x00_"] {
        let f = Frame::new(
            Kind::Append,
            1,
            encode_append(1, &Bytes::from_static(short)),
        );
        let ack = parse_frame_ack(&node.handle(f, Ident::Client).await.unwrap()).unwrap();
        assert_eq!(ack.status, AckStatus::Rejected);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_delete_takes_a_compacted_stream_s_values_and_the_stream_s_dedup_ids() {
    // Why: what the node keeps of a stream outside its log is deleted with it. A compacted
    // stream's newest values were still served (`latest`), from RAM and after a restart
    // from the snapshot, and a deleted value with a later event time hid the new
    // writer's. The stream's dedup ids were kept, so an event written again to the new
    // stream of the name within the window was acknowledged and dropped; a restart
    // rebuilt them from the deleted records still in the log.
    let d = tempfile::tempdir().unwrap();
    let mut c = NodeConfig::single(0, "a", d.path().into(), "tok".into());
    c.segment_size = 1 << 20;
    c.dedup_window_ms = Some(300_000); // (off unless configured: the stream's ids go too)
    c.alone = true; // (the one-node binary: its rebuilt window drops, `NodeConfig::alone`)
    let compacted = StreamConfig {
        compacted: true,
        ..Default::default()
    };
    c.streams.insert("kv".into(), compacted);
    let keyed = |stream: &str, epoch, seq, time, v: &[u8]| {
        let log = LogId {
            stream: stream.into(),
            writer: "w".into(),
            epoch,
        };
        Batch::encode_keyed(&log, seq, &[(time, b"k", v)]).unwrap()
    };
    let dropped = |node: &Node| node.dedup_dropped.load(Ordering::Relaxed);
    let node = Node::open(c.clone()).await.unwrap();
    for stream in ["kv", "ev", "ev2"] {
        assert!(
            node.append(1, keyed(stream, 1, 0, 900, b"old"))
                .await
                .is_success()
        );
    }
    // (its ids are known: the same event again is dropped)
    node.append(1, keyed("ev", 1, 1, 900, b"old")).await;
    assert_eq!(dropped(&node), 1);
    node.apply_retention().await.unwrap(); // the snapshot holds the value
    for stream in ["kv", "ev", "ev2"] {
        assert_eq!(node.delete_stream(stream).await.unwrap(), 2);
    }
    assert_eq!(node.latest("kv"), vec![]);
    // new writers: an earlier event time than the deleted value's, and the same id
    assert!(
        node.append(1, keyed("kv", 5, 0, 1, b"new"))
            .await
            .is_success()
    );
    let new = vec![(b"k".to_vec(), Bytes::from_static(b"new"))];
    assert_eq!(node.latest("kv"), new);
    // (a writer at the floor's own epoch is the new stream's)
    assert!(
        node.append(1, keyed("ev", 2, 0, 1, b"new"))
            .await
            .is_success()
    );
    assert_eq!((seqs(&node, "ev"), dropped(&node)), (vec![(2, 0)], 1));
    // a batch of the deleted writer, durable after the delete, changes no value
    node.compacted_durable(&Batch::parse(keyed("kv", 1, 1, 950, b"late")).unwrap(), 0);
    assert_eq!(node.latest("kv"), new);
    // across a restart, with the snapshot from before the delete and the deleted records
    // still in the log
    drop(node);
    tokio::time::sleep(Duration::from_millis(300)).await; // the WAL thread releases its lock
    let node = Node::open(c).await.unwrap();
    assert_eq!(node.latest("kv"), new);
    assert!(
        node.append(1, keyed("ev2", 5, 0, 1, b"new"))
            .await
            .is_success()
    );
    assert_eq!((seqs(&node, "ev2"), dropped(&node)), (vec![(5, 0)], 0));
    // and the new stream's ids are known again: its event sent twice is dropped
    node.append(1, keyed("ev", 2, 1, 1, b"new")).await;
    assert_eq!(dropped(&node), 1);
}

/// Why (review): a value of a deleted writer that lands just after the delete's sweep stays until a
/// restart, and hides a new writer's of an earlier event time. A batch durable while a walk holds
/// the stream's values waits for it, and goes by the floor there is once it has them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_put_that_waits_out_a_delete_brings_no_deleted_value_back() {
    let d = tempfile::tempdir().unwrap();
    let mut c = NodeConfig::single(0, "a", d.path().into(), "tok".into());
    c.target_copies = 1;
    let compacted = StreamConfig {
        compacted: true,
        ..Default::default()
    };
    c.streams.insert("kv".into(), compacted);
    let node = Node::open(c).await.unwrap();
    let log = LogId {
        stream: "kv".into(),
        writer: "w".into(),
        epoch: 1,
    };
    let old = Batch::parse(Batch::encode_keyed(&log, 0, &[(9, b"k", b"old")]).unwrap()).unwrap();
    let mut walk = node.compact["kv"].lock();
    std::thread::scope(|s| {
        let put = s.spawn(|| node.compacted_durable(&old, 0));
        std::thread::sleep(Duration::from_millis(100)); // it waits for the walk
        // the delete: its floor, then its sweep of the values, before the put has them
        node.store.set_floor("kv", 2);
        walk.retain(|_, _| false);
        drop(walk);
        put.join().unwrap();
    });
    assert_eq!(node.latest("kv"), vec![]);
}

/// Why: a delete's bound counts from its time on every node, one that learns of it late by
/// repair too, which reads it from the record's event (the Followed model in
/// crates/models/src/deletes.rs, ByDeleteTime): the event's time is the delete's, in
/// microseconds.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_delete_s_record_carries_its_time() {
    let d = tempfile::tempdir().unwrap();
    let c = NodeConfig::single(0, "a", d.path().into(), "tok".into());
    let node = Node::open(c).await.unwrap();
    let (epoch, at, b) = node.delete_record("acme/s", &[4]).unwrap().unwrap();
    assert_eq!(epoch, 5);
    let p = Batch::parse(b).unwrap();
    let times: Vec<u64> = p.events().map(|e| e.event_time_us).collect();
    assert_eq!(times, vec![at * 1000]);
}
