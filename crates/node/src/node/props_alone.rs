use super::*;

fn config(d: &std::path::Path) -> NodeConfig {
    let mut c = NodeConfig::single(3, "z", d.into(), "tok".into());
    c.target_copies = 1;
    c
}

fn batch(epoch: u64, seq: u64) -> Bytes {
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch,
    };
    Batch::encode(&log, seq, &[(seq, b"x")]).unwrap()
}

/// Why: a client asks a node which nodes hold a stream, and a gateway what a key opens. A
/// node alone holds every stream and keeps no control plane: it names itself, and takes
/// no key, rather than refuse either. It says its dedup window too, by which a consumer
/// skips a later copy of an id.
#[tokio::test]
async fn a_node_alone_names_itself_for_every_stream_and_takes_no_key() {
    let d = tempfile::tempdir().unwrap();
    let mut c = config(d.path());
    (c.dedup_window_ms, c.dedup_max_entries) = (Some(60_000), 7);
    let compacted = StreamConfig {
        compacted: true,
        ..Default::default()
    };
    c.streams.insert("state".into(), compacted);
    let node = Node::open(c).await.unwrap();
    let scope = Control::Scope { token: "k".into() };
    let said = node.control(scope, Ident::Client).await.unwrap();
    assert!(
        matches!(said, ControlResp::Scope { scope: None }),
        "{said:?}"
    );
    let nodes = Control::Nodes { stream: "s".into() };
    let ControlResp::Nodes { nodes, dedup, .. } = node.control(nodes, Ident::Client).await.unwrap()
    else {
        panic!("not a list of nodes");
    };
    let me = Member {
        id: 3,
        domain: "z".into(),
        addr: String::new(),
        group: None,
    };
    assert_eq!((nodes, dedup), (vec![me], Some((60_000, 7))));
    // (a compacted stream's keys are no dedup ids: a consumer skips none of their puts)
    let nodes = Control::Nodes {
        stream: "state".into(),
    };
    let said = node.control(nodes, Ident::Client).await.unwrap();
    assert!(
        matches!(said, ControlResp::Nodes { dedup: None, .. }),
        "{said:?}"
    );
}

/// Why: a client whose answer was lost sends its batch again, and a gateway in between counts
/// what its tenant stored by the answers: the batch the node held is answered `Duplicate`, as
/// durable as `Ok`, and only the one stored now is `Ok`. After a restart too.
#[tokio::test]
async fn a_batch_the_node_held_is_answered_as_a_duplicate() {
    let d = tempfile::tempdir().unwrap();
    let node = Node::open(config(d.path())).await.unwrap();
    let first = node.append(1, batch(1, 0)).await;
    let again = node.append(1, batch(1, 0)).await;
    assert_eq!((first.status, first.copies), (AckStatus::Ok, 1));
    let duplicate = Ack {
        status: AckStatus::Duplicate,
        ..first
    };
    assert_eq!(again, duplicate);
    assert_eq!(node.append(1, batch(1, 1)).await.status, AckStatus::Ok);
    drop(node);
    let node = Node::open(config(d.path())).await.unwrap();
    assert_eq!(node.append(1, batch(1, 0)).await, duplicate);
}

/// Why: a client told "rejected" gives up and one told "unknown" retries. A node alone
/// rejects what its copy can never take (too short to carry a CRC, or of a writer's epoch
/// it has closed), and answers "unknown" when its log failed to sync the batch.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_append_alone_is_rejected_or_unknown_by_what_its_copy_says() {
    let d = tempfile::tempdir().unwrap();
    let node = Node::open(config(d.path())).await.unwrap();
    let short = node.append(1, Bytes::from_static(b"ab")).await;
    assert_eq!((short.status, short.crc), (AckStatus::Rejected, 0));
    assert!(node.append(1, batch(2, 0)).await.is_success());
    let closed = node.append(1, batch(1, 0)).await;
    assert_eq!(
        closed.status,
        AckStatus::Rejected,
        "epoch 1 of the writer is closed"
    );
    let d = tempfile::tempdir().unwrap();
    let mut c = config(d.path());
    c.storage_failpoints.fail_data_sync_after = Some(0);
    let node = Node::open(c).await.unwrap();
    assert_eq!(node.append(1, batch(1, 0)).await.status, AckStatus::Unknown);
}

/// Why: a retry that finds its batch's first write pending waits for that write (batch
/// identity: a byte-identical retry is a duplicate). If the write fails, nothing holds the
/// batch: the retry writes it itself, never acknowledged as a duplicate of bytes no log has
/// (ack means durable), and on a log that can no longer sync it is refused as well.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_retry_waiting_on_a_write_that_fails_is_not_a_duplicate() {
    for sync_fails in [false, true] {
        let d = tempfile::tempdir().unwrap();
        let mut c = config(d.path());
        if sync_fails {
            c.storage_failpoints.fail_data_sync_after = Some(0);
        }
        let node = Node::open(c).await.unwrap();
        let b = Batch::parse(batch(1, 0)).unwrap();
        // the first attempt's write, out
        assert!(matches!(node.store.reserve(&b), Reserve::New));
        let mut retry = Box::pin(node.store_local(&b, true));
        let waits = tokio::time::timeout(Duration::ZERO, &mut retry).await;
        assert!(waits.is_err(), "the retry waits on the pending write");
        node.store.mark_failed(&b.id);
        match retry.await {
            Ok(Local::Stored) => assert!(!sync_fails, "stored on a log that cannot sync"),
            Err(_) => assert!(sync_fails, "refused on a log that syncs"),
            Ok(_) => panic!("a duplicate or a refusal: not written by the retry"),
        }
        assert_eq!(node.store.has(&b.id, b.ident()), !sync_fails);
    }
}

/// Why: a node that replaces its batch with other bytes under its identity (`replace_with`:
/// the majority's, or a restore's) no longer holds the events the loser kept. Its claims of
/// their dedup ids stayed in the window, confirmed, and a later event with one of them was
/// dropped against an event the node no longer held. The loser's ids leave the window, and
/// the winner's are recorded (a replica's record: unconfirmed, it drops nothing, rule
/// `drop_acked_only`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_replaced_batch_s_ids_leave_the_window_and_the_winner_s_are_recorded() {
    let d = tempfile::tempdir().unwrap();
    let mut c = config(d.path());
    c.dedup_window_ms = Some(60_000);
    let node = Node::open(c).await.unwrap();
    let log = |w: &str| LogId {
        stream: "s".into(),
        writer: w.into(),
        epoch: 1,
    };
    let keyed = |w: &str, k: &[u8]| Batch::encode_keyed(&log(w), 0, &[(0, k, b"v")]).unwrap();
    let kept = |w: &str| -> u64 {
        let stored = node.store.log_batches(&log(w), 0, 1 << 20).unwrap();
        stored
            .into_iter()
            .map(|b| Batch::parse(b).unwrap().kept())
            .sum()
    };
    assert!(node.append(1, keyed("w", b"lost")).await.is_success());
    assert!(node.append(1, keyed("x", b"lost")).await.is_success());
    assert_eq!(kept("x"), 0, "a copy of an acknowledged claim is dropped");
    let winner = Batch::parse(keyed("w", b"won")).unwrap();
    node.replace_with(&winner).await.unwrap();
    assert!(node.append(1, keyed("y", b"lost")).await.is_success());
    assert_eq!(kept("y"), 1, "the loser's id left the window");
    let entries = node.dedup.as_ref().map(|d| d.lock().len());
    assert!(
        entries.is_some_and(|n| n >= 2),
        "the winner's id recorded: {entries:?}"
    );
}

/// Why: whoever walks the readers' positions (a scrape, a snapshot) held up every append, for the
/// answer to whether its stream is compacted, which the config gives. An append to a stream that
/// is not waits for no compacted stream's lock, and without a dedup window for none of those.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_append_waits_for_no_walk_of_the_positions() {
    let d = tempfile::tempdir().unwrap();
    let node = Node::open(config(d.path())).await.unwrap();
    let (held, is_held) = std::sync::mpsc::channel();
    let (let_go, until) = std::sync::mpsc::channel::<()>();
    let walk = std::thread::spawn({
        let node = node.clone();
        move || {
            let _positions = node.compact[POSITIONS].lock();
            held.send(()).unwrap();
            let _ = until.recv_timeout(Duration::from_secs(20));
        }
    });
    is_held.recv().unwrap();
    let append = tokio::spawn({
        let node = node.clone();
        async move { node.append(1, batch(1, 0)).await }
    });
    let acked = tokio::time::timeout(Duration::from_secs(5), append).await;
    drop(let_go);
    walk.join().unwrap();
    assert!(acked.expect("held up by the walk").unwrap().is_success());
    assert!(node.dedup.is_none());
}

/// Why: a restart rebuilds the dedup window from the log. The one-node binary acknowledged
/// every batch there at its one copy, so its window counts as acknowledged and a duplicate
/// across its restart is dropped (`NodeConfig::alone`). Any other node cannot know which
/// batches were acknowledged (a cluster's node learns its peers after it opens, from its
/// placement, not its config): its rebuilt ids drop nothing (`drop_acked_only`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn only_a_node_alone_for_good_rebuilds_its_window_acknowledged() {
    let d = tempfile::tempdir().unwrap();
    let log = |w: &str| LogId {
        stream: "s".into(),
        writer: w.into(),
        epoch: 1,
    };
    let keyed = |w: &str| Batch::encode_keyed(&log(w), 0, &[(0, b"k", b"v")]).unwrap();
    let open = |alone: bool| {
        let mut c = config(d.path());
        (c.dedup_window_ms, c.alone) = (Some(60_000), alone);
        Node::open(c)
    };
    let kept = |node: &Node, w: &str| -> u64 {
        let stored = node.store.log_batches(&log(w), 0, 1 << 20).unwrap();
        stored
            .into_iter()
            .map(|b| Batch::parse(b).unwrap().kept())
            .sum()
    };
    let node = open(false).await.unwrap();
    assert!(node.append(1, keyed("a")).await.is_success());
    drop(node);
    let node = open(false).await.unwrap();
    assert!(node.append(1, keyed("b")).await.is_success());
    assert_eq!(
        kept(&node, "b"),
        1,
        "rebuilt by a node that may have peers: kept"
    );
    drop(node);
    let node = open(true).await.unwrap();
    assert!(node.append(1, keyed("c")).await.is_success());
    assert_eq!(
        kept(&node, "c"),
        0,
        "rebuilt by a node alone for good: dropped"
    );
}

/// Why: a write that fails after its batch took dedup ids leaves them claimed in the window,
/// so the node fences and recovers its index from the log (`finish_local`). A batch that took
/// none has nothing to recover: a failed write of it fences nothing (`begin_local`'s `claimed`
/// is the batch's own claims, not any batch's).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn only_a_failed_write_of_a_batch_that_took_ids_fences_the_node() {
    let log = |w: &str| LogId {
        stream: "s".into(),
        writer: w.into(),
        epoch: 1,
    };
    let failed = |batch: Bytes| async move {
        let d = tempfile::tempdir().unwrap();
        let mut c = config(d.path());
        c.dedup_window_ms = Some(60_000);
        let once = Arc::new(std::sync::atomic::AtomicBool::new(false));
        c.storage_failpoints.append_error_once = Some(once.clone());
        let node = Node::open(c).await.unwrap();
        once.store(true, std::sync::atomic::Ordering::Release);
        let ack = node.append(1, batch).await;
        assert!(!ack.is_success(), "the write failed");
        assert!(
            !once.load(std::sync::atomic::Ordering::Acquire),
            "the fault fired"
        );
        node.is_fatal()
    };
    let keyed = Batch::encode_keyed(&log("a"), 0, &[(0, b"k", b"v")]).unwrap();
    let plain = Batch::encode(&log("b"), 0, &[(0, b"v")]).unwrap();
    assert!(failed(keyed).await, "its ids stay claimed: fenced");
    assert!(!failed(plain).await, "it took none: nothing to recover");
}
