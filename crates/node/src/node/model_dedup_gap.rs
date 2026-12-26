use super::*;

fn config(dir: &std::path::Path) -> NodeConfig {
    let mut c = NodeConfig::single(0, "a", dir.into(), "tok".into());
    c.target_copies = 1;
    c.dedup_window_ms = Some(300_000);
    c.alone = true; // (the one-node binary: its rebuilt window drops, `NodeConfig::alone`)
    c
}

fn keyed(w: &str, epoch: u64, seq: u64, key: &[u8]) -> Bytes {
    let log = LogId {
        stream: "s".into(),
        writer: w.into(),
        epoch,
    };
    Batch::encode_keyed(&log, seq, &[(seq, key, &b"v"[..])]).unwrap()
}

/// The keys a reader reads, sorted.
fn read(node: &Node) -> Vec<Vec<u8>> {
    let (bs, _) = node
        .store
        .read_cursor("s", &Cursor::new(), 1 << 20)
        .unwrap();
    let mut ks: Vec<Vec<u8>> = (bs.iter().map(|b| Batch::parse(b.clone()).unwrap()))
        .flat_map(|b| b.keys().flatten().map(<[u8]>::to_vec).collect::<Vec<_>>())
        .collect();
    ks.sort();
    ks
}

async fn append(node: &Arc<Node>, b: Bytes) {
    assert!(node.append(1, b).await.is_success());
}

/// Why: an event acked and never read is lost. `p`'s `y`, stored past a gap, held its id
/// in the window, so `p`'s resend of it in a newer epoch was dropped as its duplicate and
/// acked. A writer's newer epoch releases the ids of its older epochs' batches past
/// their gaps (the model's `release`): the resend is read, and a later copy is still
/// dropped. Until then the stranded copy keeps its id (its gap may yet fill).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_event_stranded_past_a_gap_is_read_once_its_writer_resends_it_in_a_newer_epoch() {
    let d = tempfile::tempdir().unwrap();
    let node = Node::open(config(d.path())).await.unwrap();
    append(&node, keyed("p", 1, 1, b"y")).await;
    append(&node, keyed("q", 1, 0, b"y")).await;
    assert_eq!(
        read(&node),
        Vec::<Vec<u8>>::new(),
        "y past p's gap, q's y dropped"
    );
    append(&node, keyed("p", 2, 0, b"x")).await;
    append(&node, keyed("p", 2, 1, b"y")).await;
    assert_eq!(read(&node), [b"x".to_vec(), b"y".to_vec()]);
    append(&node, keyed("q", 1, 1, b"y")).await;
    assert_eq!(
        read(&node),
        [b"x".to_vec(), b"y".to_vec()],
        "a later copy is dropped"
    );
}

/// Where a client that asks for `time_ms` starts in `s`: the writers' positions, and the gaps
/// named before them.
async fn starts(node: &Arc<Node>, time_ms: u64) -> (WireCursor, WireCursor) {
    let stream = "s".into();
    let at = Control::CursorAt {
        stream,
        time_ms,
        settled: false,
    };
    match node.control(at, Ident::Client).await.unwrap() {
        ControlResp::Cursor { cursor, gaps, .. } => (cursor.unwrap(), gaps),
        r => panic!("{r:?}"),
    }
}

/// Why (rule `named` of crates/models/src/dedup_read.rs): a node back from being down lacks the
/// first batch of a window and holds the next, and answers a time with the position of the one it
/// holds. It names the gap before it, by which a reader that rebuilds its dedup window takes
/// another node; not one past the position, nor once the batch came. The position is as it was:
/// a log whose start retention took everywhere is read from what the node holds.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_names_the_gap_before_the_position_it_answers_a_time_with() {
    let d = tempfile::tempdir().unwrap();
    let node = Node::open(config(d.path())).await.unwrap();
    let at = |w: &str, seq| (w.to_string(), 1, seq);
    append(&node, keyed("p", 1, 0, b"old")).await;
    append(&node, keyed("q", 1, 0, b"older")).await;
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    let from = crate::store::now_ms();
    append(&node, keyed("p", 1, 2, b"z")).await;
    append(&node, keyed("q", 1, 1, b"w")).await;
    append(&node, keyed("r", 1, 50, b"v")).await;
    let (pos, gaps) = starts(&node, from).await;
    assert_eq!(pos, [at("p", 2), at("q", 1), at("r", 50)]);
    assert_eq!(gaps, [at("p", 1), at("r", 0)]);
    let (pos, gaps) = starts(&node, 0).await;
    assert_eq!(pos, [at("p", 0), at("q", 0), at("r", 50)]);
    assert_eq!(gaps, [at("r", 0)], "p's gap is past its position");
    let (pos, gaps) = starts(&node, u64::MAX).await;
    assert_eq!(pos, [at("p", 3), at("q", 2), at("r", 51)]);
    assert_eq!(gaps, [], "the end is polled often: not looked at");
    append(&node, keyed("p", 1, 1, b"y")).await;
    let (pos, gaps) = starts(&node, from).await;
    assert_eq!((pos[0].clone(), gaps), (at("p", 1), vec![at("r", 0)]));
    // (r's gap ends well before the position now: it is none of a window that starts there, and
    // a node that never held a log's start would name it for good)
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    let from = crate::store::now_ms();
    append(&node, keyed("r", 1, 51, b"u")).await;
    let (pos, gaps) = starts(&node, from).await;
    assert_eq!((pos[2].clone(), gaps), (at("r", 51), vec![]));
}

/// Why (rule `taken` of crates/models/src/start_time.rs): a node's position for a time tells a
/// reader that what is before it was logged before then, and the reader starts there though
/// another node answers less. Retention took p's first two batches here, whenever they were
/// logged: another node may hold them still. The node says so of `p`, not of `q`; nor of the end,
/// which is past every batch.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_names_the_logs_whose_batches_before_a_time_s_position_retention_took() {
    let d = tempfile::tempdir().unwrap();
    let node = Node::open(config(d.path())).await.unwrap();
    append(&node, keyed("p", 1, 0, b"a")).await;
    append(&node, keyed("p", 1, 1, b"b")).await;
    let floor = node.store.durable_len();
    append(&node, keyed("p", 1, 2, b"c")).await;
    append(&node, keyed("q", 1, 0, b"d")).await;
    let ask = async |time_ms| {
        let stream = "s".into();
        let at = Control::CursorAt {
            stream,
            time_ms,
            settled: false,
        };
        match node.control(at, Ident::Client).await.unwrap() {
            ControlResp::Cursor { cursor, taken, .. } => (cursor.unwrap(), taken),
            r => panic!("{r:?}"),
        }
    };
    let at = |w: &str, seq| (w.to_string(), 1, seq);
    assert_eq!(ask(0).await, (vec![at("p", 0), at("q", 0)], vec![]));
    node.store.trim(floor);
    let start = vec![at("p", 2), at("q", 0)];
    assert_eq!(ask(0).await, (start, vec![at("p", 2)]));
    assert_eq!(ask(u64::MAX).await.1, []);
    // (nor once retention took all of both logs: the end is where they end, whoever took what)
    node.store.trim(node.store.durable_len());
    assert_eq!(ask(u64::MAX).await, (vec![at("p", 3), at("q", 1)], vec![]));
}

/// Why: the writer's newest epoch here counts only durable batches, so each batch of the
/// newer epoch arriving before the first is durable released again, taking the id its own
/// readable resend had just claimed: a third copy then got in (an earlier change's review). Once per
/// epoch; and not a log whose gap batch is still on its way (it may yet fill the gap).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_newer_epoch_releases_once_and_never_a_gap_still_filling() {
    let d = tempfile::tempdir().unwrap();
    let node = Node::open(config(d.path())).await.unwrap();
    append(&node, keyed("p", 1, 1, b"y")).await;
    let log = |w: &str, epoch| LogId {
        stream: "s".into(),
        writer: w.into(),
        epoch,
    };
    assert_eq!(node.store.stranded_by(&log("p", 2)).len(), 1);
    assert_eq!(
        node.store.stranded_by(&log("p", 2)),
        vec![],
        "released once"
    );
    // q's gap batch reserved, not yet durable
    let gap = Batch::parse(keyed("q", 1, 0, b"x")).unwrap();
    assert!(matches!(node.store.reserve(&gap), Reserve::New));
    append(&node, keyed("q", 1, 1, b"z")).await;
    assert_eq!(
        node.store.stranded_by(&log("q", 2)),
        vec![],
        "its gap may fill"
    );
}

/// Why: a restart rebuilds the window from the log, the stranded batch included. Once the
/// writer's newer epoch is stored, the rebuild leaves the stranded batch's ids out, or the
/// resend after the restart is dropped as before.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restart_keeps_a_stranded_event_s_id_released() {
    let d = tempfile::tempdir().unwrap();
    let node = Node::open(config(d.path())).await.unwrap();
    append(&node, keyed("p", 1, 1, b"y")).await;
    append(&node, keyed("p", 2, 0, b"x")).await;
    node.shutdown().await;
    drop(node);
    let node = Node::open(config(d.path())).await.unwrap();
    append(&node, keyed("p", 2, 1, b"y")).await;
    assert_eq!(read(&node), [b"x".to_vec(), b"y".to_vec()]);
    // a later epoch releases nothing of the resend's, read where it is
    node.shutdown().await;
    drop(node);
    let node = Node::open(config(d.path())).await.unwrap();
    append(&node, keyed("p", 3, 0, b"w")).await;
    append(&node, keyed("q", 1, 0, b"y")).await;
    let want: Vec<Vec<u8>> = vec![b"w".to_vec(), b"x".to_vec(), b"y".to_vec()];
    assert_eq!(read(&node), want);
}

/// Appends `b` in the two steps a client's batch takes: queued to the log, its ids claimed;
/// then stored and acknowledged, its claims confirmed.
fn queue(node: &Node, b: Bytes) -> (Batch, Option<Queued>) {
    node.begin_local(Batch::parse(b).unwrap()).unwrap()
}

async fn acknowledge(node: &Node, (batch, queued): (Batch, Option<Queued>)) {
    let claims = queued.as_ref().unwrap().claims.clone();
    node.finish_local(&batch, queued).await.unwrap();
    node.confirm(&batch.id, &claims);
}

/// Why: a refused batch's follower keeps its dedup ids until it is settled (the model's
/// `claim_left`): here `y` is written across `p`'s new epoch.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_follower_written_across_a_new_epoch() {
    let d = tempfile::tempdir().unwrap();
    let node = Node::open(config(d.path())).await.unwrap();
    let y = queue(&node, keyed("p", 1, 1, b"y"));
    append(&node, keyed("p", 2, 0, b"x")).await;
    acknowledge(&node, y).await;
    append(&node, keyed("p", 2, 1, b"y")).await;
    assert_eq!(read(&node), [b"x".to_vec(), b"y".to_vec()]);
    append(&node, keyed("q", 1, 0, b"y")).await;
    assert_eq!(
        read(&node).len(),
        2,
        "the resend's claim drops a later copy"
    );
}

/// Why: as above, where `y` arrives after the new epoch's first batch.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_follower_arriving_after_a_new_epoch() {
    let d = tempfile::tempdir().unwrap();
    let node = Node::open(config(d.path())).await.unwrap();
    let x = queue(&node, keyed("p", 2, 0, b"x"));
    let y = queue(&node, keyed("p", 1, 1, b"y"));
    // (y before x: the new epoch has arrived and is not stored yet)
    acknowledge(&node, y).await;
    acknowledge(&node, x).await;
    append(&node, keyed("p", 2, 1, b"y")).await;
    assert_eq!(read(&node), [b"x".to_vec(), b"y".to_vec()]);
}

/// Why: a batch stored with no `begin_local` (a replica's copy, repair's) releases as one a
/// client appended, or the resend meets ids no reader reads still held.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_new_epoch_stored_as_a_copy_releases_as_one_appended() {
    let d = tempfile::tempdir().unwrap();
    let node = Node::open(config(d.path())).await.unwrap();
    append(&node, keyed("p", 1, 1, b"y")).await;
    let x = Batch::parse(keyed("p", 2, 0, b"x")).unwrap();
    node.store_local(&x, false).await.unwrap();
    append(&node, keyed("p", 2, 1, b"y")).await;
    assert_eq!(read(&node), [b"x".to_vec(), b"y".to_vec()]);
}

/// Why: a refused batch's follower keeps its dedup ids until it is settled (the model's
/// `past_pending`): here the batch before the refused one is still being written as `p`'s new
/// epoch arrives.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_follower_behind_a_batch_still_being_written_is_settled() {
    let d = tempfile::tempdir().unwrap();
    let node = Node::open(config(d.path())).await.unwrap();
    append(&node, keyed("p", 1, 2, b"y")).await;
    let first = queue(&node, keyed("p", 1, 0, b"w"));
    append(&node, keyed("p", 2, 0, b"x")).await;
    acknowledge(&node, first).await;
    append(&node, keyed("p", 2, 1, b"y")).await;
    assert_eq!(read(&node), [b"w".to_vec(), b"x".to_vec(), b"y".to_vec()]);
}

/// Why: nothing is missing behind a batch still being written, wherever the batch after it
/// lies (here in a sealed segment's index): its ids are kept, or a second feed's copy of an
/// event a reader reads is stored too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_sealed_batch_behind_one_still_being_written_keeps_its_ids() {
    let d = tempfile::tempdir().unwrap();
    let node = Node::open(config(d.path())).await.unwrap();
    append(&node, keyed("p", 1, 1, b"y")).await;
    node.wal.seal_when_ready().await.unwrap();
    node.store.absorb();
    let first = queue(&node, keyed("p", 1, 0, b"w"));
    append(&node, keyed("p", 2, 0, b"x")).await;
    acknowledge(&node, first).await;
    append(&node, keyed("q", 1, 0, b"y")).await;
    // (`y`, stored before `w`, is read by the cursor's next page)
    let (mut at, mut ys) = (Cursor::new(), 0);
    loop {
        let (bs, next) = node.store.read_cursor("s", &at, 1 << 20).unwrap();
        if bs.is_empty() {
            break;
        }
        for b in bs {
            let b = Batch::parse(b).unwrap();
            ys += b.keys().flatten().filter(|&k| k == b"y").count();
        }
        at = next;
    }
    assert_eq!(ys, 1);
}
