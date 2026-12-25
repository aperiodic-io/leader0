use super::*;
use futures::FutureExt;
use proptest::prelude::*;

/// The writers of the model's one stream, and how each one's batches reach the log.
const PATHS: [Path; 4] = [Path::Append, Path::Store, Path::Owner, Path::Take];

#[derive(Clone, Copy, Debug, PartialEq)]
enum Path {
    /// A client's append (`LocalNode::append`).
    Append,
    /// A plain writer's copy (`store_local`, fenced).
    Store,
    /// An owner's batch (`own_batch`'s `store_local`).
    Owner,
    /// A restore's (`LocalNode::take`).
    Take,
}

/// When the caller of a write stops waiting for it.
#[derive(Clone, Copy, Debug)]
enum Fate {
    /// Before its first poll: nothing of it is begun.
    Unpolled,
    /// After its first poll, its write queued (the log's commit is held).
    Queued,
    /// This many microseconds after its commit is let go.
    After(u64),
    /// Never: it is acknowledged.
    Kept,
}

fn batch(path: Path, seq: u64) -> Batch {
    let writer = match path {
        Path::Append => "append",
        Path::Store => "store",
        Path::Owner => OWNER,
        Path::Take => "take",
    };
    let log = LogId {
        stream: "s".into(),
        writer: writer.into(),
        epoch: 1,
    };
    let b = Batch::encode(&log, seq, &[(seq, &seq.to_le_bytes()[..])]).unwrap();
    Batch::parse(b).unwrap()
}

fn config(d: &std::path::Path) -> NodeConfig {
    let mut c = NodeConfig::single(0, "a", d.into(), "tok".into());
    c.segment_size = 1 << 20;
    c
}

/// `b` written the way of `path`: whether the node acknowledged it.
fn write(node: &Arc<Node>, path: Path, b: Batch) -> BoxFuture<'static, bool> {
    let node = node.clone();
    let held = |l| matches!(l, Local::Stored | Local::Duplicate);
    match path {
        Path::Append => async move { node.append(1, b.bytes).await.is_success() }.boxed(),
        Path::Store => async move { node.store_local(&b, true).await.is_ok_and(held) }.boxed(),
        Path::Owner => async move { node.store_local(&b, false).await.is_ok_and(held) }.boxed(),
        Path::Take => async move {
            let took = node.take(&[b]).await;
            took.is_ok_and(|v| v[0] == Ok(true))
        }
        .boxed(),
    }
}

/// The sequence numbers a cursor read of the stream returns of `path`'s writer log.
fn read(node: &Node, path: Path) -> Vec<u64> {
    let (bs, _) = (node.store)
        .read_cursor("s", &Cursor::new(), 1 << 20)
        .unwrap();
    let log = batch(path, 0).id.log;
    (bs.into_iter().map(|b| Batch::parse(b).unwrap().id))
        .filter(|id| id.log == log)
        .map(|id| id.first_seq)
        .collect()
}

/// Waits until `ok`, at most 5 s: what a dropped write left is finished off its caller.
async fn soon(mut ok: impl FnMut() -> bool) -> bool {
    for _ in 0..1000 {
        if ok() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    ok()
}

/// Why: an append's batch is reserved and queued to the log before the append waits for its
/// fsync, and was counted as durable by the append itself, after. One dropped between the two
/// left a record in the log that the store never heard of: readers stop at the first of those,
/// so everything the node acknowledged after it was held and read by no one until a restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(clippy::await_holding_lock)]
async fn what_is_acknowledged_after_a_dropped_append_is_read() {
    for dropped in PATHS {
        let d = tempfile::tempdir().unwrap();
        let node = Node::open(config(d.path())).await.unwrap();
        let commit = node.wal.stats.commit.lock();
        let mut f = write(&node, dropped, batch(dropped, 0));
        assert!((&mut f).now_or_never().is_none(), "its commit is held");
        drop(f);
        drop(commit);
        let later = PATHS[(dropped as usize + 1) % PATHS.len()];
        for seq in 0..3 {
            assert!(write(&node, later, batch(later, seq)).await);
        }
        assert!(
            soon(|| read(&node, later) == [0, 1, 2]).await,
            "{dropped:?} dropped: {:?} of what {later:?} acknowledged is read",
            read(&node, later)
        );
        // (the dropped one was written: its caller's retry is a duplicate, and it is read)
        assert!(write(&node, dropped, batch(dropped, 0)).await);
        assert_eq!(read(&node, dropped), [0]);
    }
}

/// Why: a plain writer's batch holds its stream's gate until it is durable, so that an owner's
/// promise looks at the stream after it (OwnedWriter, rule `look_after`). An append dropped with
/// its write queued let the gate go, and the promise went by a look at a batch still on its way.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(clippy::await_holding_lock)]
async fn a_promise_waits_for_a_dropped_append() {
    for path in [Path::Append, Path::Store] {
        let d = tempfile::tempdir().unwrap();
        let node = Node::open(config(d.path())).await.unwrap();
        let commit = node.wal.stats.commit.lock();
        let mut f = write(&node, path, batch(path, 0));
        assert!((&mut f).now_or_never().is_none(), "its commit is held");
        drop(f);
        let promise = Control::Promise {
            stream: "s".into(),
            epoch: 7,
        };
        let mut promise = Box::pin(node.owned_control(promise));
        let early = tokio::time::timeout(Duration::from_millis(200), &mut promise).await;
        assert!(early.is_err(), "{path:?}: answered before the batch landed");
        drop(commit);
        let _ = promise.await;
        assert_eq!(read(&node, path), [0], "durable before the answer");
    }
}

/// Why: a claim takes what a majority of the copies hold, and goes on from there. A node that
/// handed its copy to a claim holds no more of the older owner's log as far as that claim knows,
/// so it says so to the older owner: an outcome not known, whose batch the claim may have or not.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(clippy::await_holding_lock)]
async fn a_batch_stored_after_a_newer_promise_is_not_said_held() {
    let d = tempfile::tempdir().unwrap();
    let node = Node::open(config(d.path())).await.unwrap();
    let promise = |epoch| Control::Promise {
        stream: "s".into(),
        epoch,
    };
    let own = |seq| Control::Own {
        stream: "s".into(),
        epoch: 1,
        log: vec![(1, 0)],
        batch: Some(batch(Path::Owner, seq).bytes.to_vec()),
        gone: 0,
        acked: seq,
        ckpt: None,
        handed: false,
    };
    node.owned_control(promise(1)).await.unwrap();
    let r = node.owned_control(own(0)).await.unwrap();
    assert!(
        matches!(
            r,
            ControlResp::Copy {
                held: 1,
                refused: None,
                ..
            }
        ),
        "{r:?}"
    );
    let commit = node.wal.stats.commit.lock();
    let mut older = Box::pin(node.owned_control(own(1)));
    assert!((&mut older).now_or_never().is_none(), "its commit is held");
    let r = node.owned_control(promise(2)).await.unwrap();
    let ControlResp::Copy {
        held,
        refused: None,
        ..
    } = r
    else {
        panic!("{r:?}")
    };
    assert_eq!(held, 1, "the claim is handed the copy without the batch");
    drop(commit);
    let r = older.await;
    let e = format!("{:#}", r.map(|r| format!("{r:?}")).unwrap_err());
    assert!(e.contains("owner 2 was promised"), "{e}");
}

/// Why: a replacement (a repair's, a restore's) takes its place in the log and then the
/// store's word for it, as an append does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(clippy::await_holding_lock)]
async fn what_is_acknowledged_after_a_dropped_replacement_is_read() {
    for restore in [false, true] {
        let d = tempfile::tempdir().unwrap();
        let node = Node::open(config(d.path())).await.unwrap();
        let ours = batch(Path::Append, 0);
        assert!(write(&node, Path::Append, ours.clone()).await);
        let theirs = Batch::encode(&ours.id.log, 0, &[(0, &b"theirs"[..])]).unwrap();
        let theirs = Batch::parse(theirs).unwrap();
        if restore {
            node.wal.seal_when_ready().await.unwrap();
        }
        let commit = node.wal.stats.commit.lock();
        let mut f = match restore {
            true => async { node.restore_with(0, ours.clone()).await.map(drop) }.boxed(),
            false => node.replace_with(&theirs).boxed(),
        };
        assert!((&mut f).now_or_never().is_none(), "its commit is held");
        drop(f);
        drop(commit);
        for seq in 0..3 {
            assert!(write(&node, Path::Store, batch(Path::Store, seq)).await);
        }
        assert!(
            soon(|| read(&node, Path::Store) == [0, 1, 2]).await,
            "restore {restore}: {:?}",
            read(&node, Path::Store)
        );
        let held = node.store.get(&ours.id).unwrap();
        let want = if restore { &ours } else { &theirs };
        assert_eq!(held.bytes, want.bytes, "the replacement stands");
    }
}

/// Why: a retention pass logs what a stream keeps again, a group at a time, and then the store
/// takes each copy's new place: a pass dropped between the two left a group of records the store
/// never heard of, at which every reader stopped.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(clippy::await_holding_lock)]
async fn what_is_acknowledged_after_a_dropped_copy_forward_is_read() {
    let d = tempfile::tempdir().unwrap();
    let node = Node::open(config(d.path())).await.unwrap();
    assert!(write(&node, Path::Append, batch(Path::Append, 0)).await);
    node.wal.seal_when_ready().await.unwrap();
    node.absorb().await.unwrap();
    let keep = node.store.retained(&[0], &["s"], 0);
    assert_eq!(keep["s"].len(), 1);
    let step = node.wal.stats.step.lock();
    let copy = node.copy_forward(keep, false);
    let early = tokio::time::timeout(Duration::from_millis(300), copy).await;
    assert!(early.is_err(), "its step is held");
    drop(step);
    for seq in 0..3 {
        assert!(write(&node, Path::Store, batch(Path::Store, seq)).await);
    }
    assert!(
        soon(|| read(&node, Path::Store) == [0, 1, 2]).await,
        "{:?}",
        read(&node, Path::Store)
    );
    assert_eq!(read(&node, Path::Append), [0], "read once, where it is now");
    assert!(soon(|| node.copied_batches.load(Ordering::Relaxed) == 1).await);
}

/// Why: a client's writes are bounded by the bytes its requests hold (`inflight_bytes`) and by
/// the write gate's pending bytes (WriteGate, `count_pending`). A frame dropped with its appends'
/// writes queued gave both back while the batches were still in memory and on their way to the
/// disk: frame after frame of them could pass either bound.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(clippy::await_holding_lock)]
async fn a_dropped_frame_s_appends_hold_their_room_until_they_are_written() {
    let d = tempfile::tempdir().unwrap();
    let mut c = config(d.path());
    c.disk_reserve_bytes = Some(2048);
    let node = Node::open(c).await.unwrap();
    node.free_seen.store(2048 + 10, Ordering::Relaxed);
    node.look(None);
    let commit = node.wal.stats.commit.lock();
    let append = encode_append(1, &batch(Path::Append, 0).bytes);
    let frame = Frame::new(Kind::AppendMany, 1, encode_append_many(&[append]));
    let room = node.admitted[0].admit(100).await;
    let (tx, _rx) = mpsc::channel(1);
    let out: Out = tx.into();
    let mut answer = Box::pin(node.answer(frame, Ident::Client, room, &out));
    assert!((&mut answer).now_or_never().is_none(), "its commit is held");
    drop(answer);
    // (a look counts what was written before it as in the volume's free bytes)
    node.look(None);
    assert_eq!(node.gate.closed(), Some(crate::gate::DISK), "still pending");
    assert_eq!(node.admitted_bytes(), (100, 0), "still in memory");
    drop(commit);
    assert!(soon(|| node.admitted_bytes() == (0, 0)).await);
    node.look(None);
    assert_eq!(node.gate.closed(), None, "written: its room given back");
    assert_eq!(read(&node, Path::Append), [0]);
}

fn fate() -> impl Strategy<Value = Fate> {
    prop_oneof![
        1 => Just(Fate::Unpolled),
        2 => Just(Fate::Queued),
        2 => (0u64..2000).prop_map(Fate::After),
        3 => Just(Fate::Kept),
    ]
}

proptest! {
    // (a failing case waits `soon` out: a few steps of shrinking, not a thousand)
    #![proptest_config(ProptestConfig { cases: 24, max_shrink_iters: 8, ..Default::default() })]

    /// Why: whoever waits for a write may stop (a timeout, a `select!`, an append beside it in
    /// its frame that panics), at any point of it. Rounds of writes side by side, by every path a
    /// batch reaches the log, each dropped or not. After each round every batch acknowledged is
    /// read, once and in its log's order. One polled is written whether or not it was waited
    /// for, so its writer goes on after it, and one never polled is not begun: the log is the
    /// reference's, before a restart and after it.
    #[test]
    fn model_every_acknowledged_batch_is_read_whatever_writes_are_dropped(
        rounds in prop::collection::vec(
            prop::collection::vec((0usize..PATHS.len(), fate()), 1..6),
            1..6,
        ),
    ) {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2).enable_all().build().unwrap();
        rt.block_on(async {
            let d = tempfile::tempdir().unwrap();
            let node = Node::open(config(d.path())).await.unwrap();
            // the reference: how many batches of each path's log are begun
            let mut next = [0u64; PATHS.len()];
            for round in rounds {
                let mut kept = vec![];
                let mut late = vec![];
                {
                    let _commit = node.wal.stats.commit.lock();
                    for (p, fate) in round {
                        let mut f = write(&node, PATHS[p], batch(PATHS[p], next[p]));
                        if let Fate::Unpolled = fate {
                            continue;
                        }
                        prop_assert!((&mut f).now_or_never().is_none(), "the commit is held");
                        next[p] += 1;
                        match fate {
                            Fate::After(us) => late.push((us, f)),
                            Fate::Kept => kept.push(f),
                            Fate::Queued | Fate::Unpolled => {}
                        }
                    }
                }
                let late = late.into_iter().map(|(us, f)| {
                    tokio::time::timeout(Duration::from_micros(us), f)
                });
                let (_, acked) = futures::join!(
                    futures::future::join_all(late),
                    futures::future::join_all(kept),
                );
                prop_assert!(acked.iter().all(|a| *a), "a write kept is acknowledged");
                let all = |node: &Node| PATHS.map(|p| read(node, p));
                let want = next.map(|n| (0..n).collect::<Vec<_>>());
                prop_assert!(soon(|| all(&node) == want).await, "{:?} read of {:?}", all(&node), want);
            }
            let want = next.map(|n| (0..n).collect::<Vec<_>>());
            node.shutdown().await;
            drop(node);
            let node = Node::open(config(d.path())).await.unwrap();
            prop_assert_eq!(PATHS.map(|p| read(&node, p)), want, "after a restart");
            Ok(())
        })?;
    }
}
