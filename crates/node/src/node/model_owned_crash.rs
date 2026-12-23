//! A node-level crash of an owned stream: the node's `streams.redb` is closed and reopened
//! over the same directory, and the restarted node keeps its fence and ignores a completion
//! of an earlier incarnation (the replica engine's correlation id carries the boot).

use super::*;

fn community(d: &std::path::Path) -> NodeConfig {
    let mut c = NodeConfig::single(0, "a", d.join("n"), "tok".into());
    c.target_copies = 1;
    c
}

#[tokio::test]
async fn a_reopened_node_keeps_its_fence_and_its_engine_ignores_a_stale_completion() {
    let d = tempfile::tempdir().unwrap();
    let mut c = community(d.path());
    c.segment_size = 1 << 20;
    let old_inc = {
        let node = LocalNode::start(c.clone()).await.unwrap();
        let r = node
            .owned_control(Control::Promise {
                stream: "s".into(),
                epoch: 3,
            })
            .await
            .unwrap();
        assert!(matches!(r, ControlResp::Copy { fence: 3, .. }));
        let inc = node.incarnation;
        node.shutdown().await;
        drop(node);
        tokio::time::sleep(Duration::from_millis(50)).await;
        inc
    };
    let node = LocalNode::start(c).await.unwrap();
    assert_eq!(node.owned.get("s").unwrap().fence, 3);
    let mut engine =
        crate::owned::replica::Replica::new(node.incarnation, node.owned.get("s").unwrap());
    let old = crate::owned::replica::Id::new(old_inc, 0);
    assert!(
        engine
            .step(crate::owned::replica::Event::Persisted { id: old })
            .is_empty()
    );
    let own = node
        .owned_control(Control::Own {
            stream: "s".into(),
            epoch: 2,
            log: vec![(2, 0)],
            batch: None,
            gone: 0,
            acked: 0,
            ckpt: None,
            handed: false,
        })
        .await
        .unwrap();
    assert!(matches!(
        own,
        ControlResp::Copy {
            fence: 3,
            refused: Some(Refused::Fenced(3)),
            ..
        }
    ));
    node.shutdown().await;
}

fn owner(stream: &str) -> LogId {
    LogId {
        stream: stream.into(),
        writer: OWNER.into(),
        epoch: 1,
    }
}

fn own(
    stream: &str,
    log: Vec<(u64, u64)>,
    batch: Option<Vec<u8>>,
    acked: u64,
    ckpt: Option<u64>,
) -> Control {
    Control::Own {
        stream: stream.into(),
        epoch: 1,
        log,
        batch,
        gone: 0,
        acked,
        ckpt,
        handed: false,
    }
}

#[tokio::test]
async fn a_released_stream_keeps_its_fence_and_clears_its_caches() {
    let d = tempfile::tempdir().unwrap();
    let mut c = community(d.path());
    c.segment_size = 1 << 20;
    let node = LocalNode::start(c).await.unwrap();
    node.owned_control(Control::Promise {
        stream: "s".into(),
        epoch: 1,
    })
    .await
    .unwrap();
    let b = Batch::encode(&owner("s"), 0, &[(0, &b"x"[..])]).unwrap();
    node.owned_control(own("s", vec![(1, 0)], Some(b.to_vec()), 1, None))
        .await
        .unwrap();
    // what was handed off is another log (an owner's next one was stored since): it is kept
    for other in [vec![], vec![(1, 0), (2, 1)]] {
        assert!(!node.released("s", other).await.unwrap());
        assert_eq!(node.owned.get("s").unwrap().log, [(1, 0)]);
        assert!(node.handed_copy("s").unwrap().is_some());
    }
    // the stream has a log: release writes the fence-only copy through the blocking path
    assert!(node.released("s", vec![(1, 0)]).await.unwrap());
    assert_eq!(
        node.owned.get("s").unwrap(),
        crate::owned::Copy {
            fence: 1,
            ..Default::default()
        }
    );
    assert!(node.committed.lock().get("s").is_none());
    assert_eq!(node.store.kept("s"), None);
    // already fence-only: the quick path answers without a write
    assert!(node.released("s", vec![]).await.unwrap());
    // release while another write holds the copies lock: probe is busy, then waits
    let (owned, (tx, rx)) = (node.owned.clone(), std::sync::mpsc::channel());
    let slow = std::thread::spawn(move || {
        let _w = owned.writes.lock();
        tx.send(()).unwrap();
        std::thread::sleep(Duration::from_millis(150));
    });
    rx.recv().unwrap();
    assert!(node.released("s", vec![]).await.unwrap());
    slow.join().unwrap();
    node.shutdown().await;
}

#[tokio::test]
async fn an_owned_control_covers_the_write_keep_probe_and_lock_wait_paths() {
    let d = tempfile::tempdir().unwrap();
    let mut c = community(d.path());
    c.segment_size = 1 << 20;
    let node = LocalNode::start(c).await.unwrap();
    node.owned_control(Control::Promise {
        stream: "s".into(),
        epoch: 1,
    })
    .await
    .unwrap();
    // 1) a first Own (new log, batch stores seq 0) takes the blocking write path
    let b0 = Batch::encode(&owner("s"), 0, &[(0, &b"a"[..])]).unwrap();
    let r = node
        .owned_control(own("s", vec![(1, 0)], Some(b0.to_vec()), 0, None))
        .await
        .unwrap();
    assert!(matches!(r, ControlResp::Copy { held: 1, .. }));
    // 2) a tell with a checkpoint candidate whose pin is false has no write (batch Some,
    //    write_mark false) but runs the probe's Keep closure
    let b1 = Batch::encode(&owner("s"), 1, &[(1, &b"b"[..])]).unwrap();
    let r = node
        .owned_control(own("s", vec![(1, 0)], Some(b1.to_vec()), 2, Some(1)))
        .await
        .unwrap();
    assert!(matches!(r, ControlResp::Copy { refused: None, .. }));
    // 3) a tell with a checkpoint candidate whose pin is true writes and runs the blocking
    //    Keep closure under the lock
    let r = node
        .owned_control(own("s", vec![(1, 0)], None, 3, Some(0)))
        .await
        .unwrap();
    assert!(matches!(r, ControlResp::Copy { refused: None, .. }));
    // 4) lock contention with a checkpoint candidate: the probe is busy, then the blocking
    //    path fresh-runs the Pin closure and commits
    let (owned, (tx, rx)) = (node.owned.clone(), std::sync::mpsc::channel());
    let slow = std::thread::spawn(move || {
        let _w = owned.writes.lock();
        tx.send(()).unwrap();
        std::thread::sleep(Duration::from_millis(200));
    });
    rx.recv().unwrap();
    let r = node
        .owned_control(own("s", vec![(1, 0)], None, 4, Some(0)))
        .await
        .unwrap();
    slow.join().unwrap();
    assert!(matches!(r, ControlResp::Copy { refused: None, .. }));
    // 5) a probe no-write Keep action: a log taken with no batch held yet, then a batch
    //    request whose told checkpoint's pin is false (no write, Keep still run)
    node.owned_control(Control::Promise {
        stream: "probe".into(),
        epoch: 1,
    })
    .await
    .unwrap();
    let probe_owner = LogId {
        stream: "probe".into(),
        writer: OWNER.into(),
        epoch: 1,
    };
    node.owned_control(own("probe", vec![(1, 0)], None, 0, None))
        .await
        .unwrap();
    let bp = Batch::encode(&probe_owner, 0, &[(0, &b"p"[..])]).unwrap();
    let r = node
        .owned_control(own("probe", vec![(1, 0)], Some(bp.to_vec()), 2, Some(1)))
        .await
        .unwrap();
    assert!(matches!(r, ControlResp::Copy { refused: None, .. }));
    node.shutdown().await;
}

#[tokio::test]
async fn execute_replica_covers_its_refusals_and_fence() {
    let d = tempfile::tempdir().unwrap();
    let mut c = community(d.path());
    c.segment_size = 1 << 20;
    let node = LocalNode::start(c).await.unwrap();
    let inc = node.incarnation;
    let base = |answers: Vec<crate::owned::replica::Action>| {
        (
            crate::owned::replica::Replica::new(inc, crate::owned::Copy::default()),
            answers,
        )
    };
    let (engine, actions) = base(vec![]);
    assert!(
        node.execute_replica("s", engine, actions, false)
            .await
            .is_err()
    );
    let (engine, actions) = base(vec![crate::owned::replica::Action::Persist {
        id: crate::owned::replica::Id::new(inc, 0),
        record: crate::owned::Copy::default(),
    }]);
    assert!(
        node.execute_replica("s", engine, actions, false)
            .await
            .is_err()
    );
    let (engine, actions) = base(vec![crate::owned::replica::Action::Reply {
        id: crate::owned::replica::Id::new(inc.wrapping_add(1), 0),
        answer: crate::owned::replica::Answer::Released,
    }]);
    assert!(
        node.execute_replica("s", engine, actions, false)
            .await
            .is_err()
    );
    let (engine, actions) = base(vec![crate::owned::replica::Action::FenceNode]);
    assert!(
        node.execute_replica("s", engine, actions, false)
            .await
            .is_err()
    );
    assert!(node.is_fatal());
    node.shutdown().await;
}

/// Why: how far a node says it holds the log is counted off the copies' lock, batch or none in
/// the request. The owner counts the node by that word, so one a newer owner was promised to
/// since gives none; a look, which no owner counts, is answered.
#[tokio::test]
async fn an_owner_superseded_before_its_answer_is_told_nothing_held() {
    use crate::owned::replica::{Action, Answer, Replica};
    let d = tempfile::tempdir().unwrap();
    let node = LocalNode::start(community(d.path())).await.unwrap();
    let promise = Control::Promise {
        stream: "s".into(),
        epoch: 5,
    };
    node.owned_control(promise).await.unwrap();
    for (fence, own, answered) in [(4, true, false), (5, true, true), (4, false, true)] {
        let answer = Answer::Copy {
            fence,
            log: vec![(fence, 0)],
            held: 1,
            acked: 0,
            refused: None,
            ckpt: None,
            gone: 0,
        };
        let engine = Replica::new(node.incarnation, crate::owned::Copy::default());
        let id = node.owned.next_id();
        let reply = vec![Action::Reply { id, answer }];
        let r = node.execute_replica("s", engine, reply, own).await;
        assert_eq!(r.is_ok(), answered, "fence {fence}, own {own}: {r:?}");
    }
    node.shutdown().await;
}

/// Why: a node that settles asks its peers for their copies, the whole log, and settles by a
/// majority's. No owner counts such an answer, so a claim promised as it is given is no reason to
/// refuse it.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_settling_node_s_look_is_answered_while_claims_are_promised() {
    let d = tempfile::tempdir().unwrap();
    let node = LocalNode::start(community(d.path())).await.unwrap();
    let stream = || "s".to_string();
    let n = node.clone();
    let claims = tokio::spawn(async move {
        for epoch in 1..=200 {
            let stream = stream();
            n.owned_control(Control::Promise { stream, epoch })
                .await
                .unwrap();
        }
    });
    while !claims.is_finished() {
        let look = Control::Owned { stream: stream() };
        node.owned_asked(look, true).await.unwrap();
    }
    claims.await.unwrap();
    node.shutdown().await;
}

#[tokio::test]
async fn a_refused_reply_reads_the_copy_as_it_is_now() {
    let d = tempfile::tempdir().unwrap();
    let mut c = community(d.path());
    c.segment_size = 1 << 20;
    let node = LocalNode::start(c).await.unwrap();
    node.owned_control(Control::Promise {
        stream: "s".into(),
        epoch: 5,
    })
    .await
    .unwrap();
    let answer = node
        .execute_replica(
            "s",
            crate::owned::replica::Replica::new(node.incarnation, crate::owned::Copy::default()),
            vec![crate::owned::replica::Action::Reply {
                id: node.owned.next_id(),
                answer: crate::owned::replica::Answer::Copy {
                    fence: 1,
                    log: vec![(1, 0)],
                    held: 0,
                    acked: 0,
                    refused: Some(Refused::Malformed),
                    ckpt: None,
                    gone: 0,
                },
            }],
            true,
        )
        .await
        .unwrap();
    assert!(matches!(
        answer,
        crate::owned::replica::Answer::Copy {
            fence: 5,
            log,
            refused: Some(Refused::Malformed),
            ..
        } if log.is_empty()
    ));
    node.shutdown().await;
}

/// A cluster's node of `d` that caches its writes, none synced till something asks.
async fn caching(d: &std::path::Path, once: Option<Arc<AtomicBool>>) -> Arc<LocalNode> {
    let mut c = NodeConfig::single(0, "a", d.join("n"), "tok".into());
    (c.segment_size, c.flush_delay_ms, c.flush_bytes) = (1 << 20, 60_000, 1 << 30);
    c.storage_failpoints.data_sync_error_once = once;
    LocalNode::open_with(c, Arc::default(), true).await.unwrap()
}

/// The owner's batches of one event each, stored as a peer's copies are; then the copy handed
/// over with them, which says they are held.
async fn handed_over(node: &LocalNode, n: u64) -> Result<ControlResp> {
    for seq in 0..n {
        let b = Batch::encode(&owner("s"), seq, &[(0, &b"x"[..])]).unwrap();
        let stored = node.store_local(&Batch::parse(b).unwrap(), false).await;
        assert!(matches!(stored, Ok(Local::Stored)));
    }
    node.owned_control(Control::Own {
        stream: "s".into(),
        epoch: 1,
        log: vec![(1, 0)],
        batch: None,
        gone: n,
        acked: n,
        ckpt: None,
        handed: true,
    })
    .await
}

/// Why (ack means durable; model rule `sync_before_gone`): a copy handed over says how far its
/// log is held, and that is on disk before the node answers. Under write caching the batches it
/// counts are on disk first: a power cut that takes back what was not fsynced leaves the node
/// saying it holds only what it does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_power_cut_leaves_a_node_saying_it_holds_only_what_it_does() {
    let d = tempfile::tempdir().unwrap();
    let (log, disk) = (d.path().join("n/log"), d.path().join("synced"));
    // (what a power cut leaves of the log: its files as the last fsync left them)
    let copy = |from: &std::path::Path, to: &std::path::Path| {
        let _ = std::fs::remove_dir_all(to);
        std::fs::create_dir(to).unwrap();
        for f in std::fs::read_dir(from).unwrap() {
            let f = f.unwrap();
            // (a segment made ready ahead holds no record, and is renamed as it is)
            if f.file_name().to_string_lossy().starts_with("spare-") {
                continue;
            }
            std::fs::copy(f.path(), to.join(f.file_name())).unwrap();
        }
    };
    let node = caching(d.path(), None).await;
    node.wal.sync().await.unwrap();
    copy(&log, &disk);
    let syncs = node.counters().fsyncs;
    handed_over(&node, 3).await.unwrap();
    if node.counters().fsyncs > syncs {
        copy(&log, &disk);
    }
    node.wal.close();
    drop(node);
    copy(&disk, &log);
    let node = caching(d.path(), None).await;
    let look = Control::Owned { stream: "s".into() };
    let ControlResp::Copy { held, .. } = node.owned_control(look).await.unwrap() else {
        panic!("not a copy");
    };
    let holds = node.store.ids(&owner("s"), 0, 9).unwrap().len();
    assert_eq!(
        held, holds as u64,
        "it says it holds {held}, and has {holds}"
    );
}

/// Why (the same rule; an fsync error is fatal): the batches a handed copy counts did not reach
/// the disk: the copy is refused, none of it is stored, and the node is fenced.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_handed_copy_whose_batches_do_not_sync_is_not_taken() {
    let d = tempfile::tempdir().unwrap();
    let fails = Arc::new(AtomicBool::new(false));
    let node = caching(d.path(), Some(fails.clone())).await;
    fails.store(true, Ordering::Release);
    assert!(handed_over(&node, 1).await.is_err());
    assert!(node.is_fatal());
    assert_eq!(node.owned.get("s").unwrap(), crate::owned::Copy::default());
}

/// Why (the same rule): a request that says nothing gone waits for no fsync: an owner's batch and
/// its word of what is acknowledged are as cheap under write caching as any append.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_owners_request_with_nothing_gone_syncs_nothing() {
    let d = tempfile::tempdir().unwrap();
    // (the next fsync of the log fails, and fences the node)
    let fails = Arc::new(AtomicBool::new(false));
    let node = caching(d.path(), Some(fails.clone())).await;
    fails.store(true, Ordering::Release);
    let b = Batch::encode(&owner("s"), 0, &[(0, &b"x"[..])]).unwrap();
    for (batch, acked) in [(Some(b.to_vec()), 0), (None, 1)] {
        let own = own("s", vec![(1, 0)], batch, acked, None);
        let ControlResp::Copy { held, refused, .. } = node.owned_control(own).await.unwrap() else {
            panic!("not a copy");
        };
        assert_eq!((held, refused), (1, None));
    }
    assert!(!node.is_fatal() && fails.load(Ordering::Acquire));
}

/// Why (OwnedSettle rule `keeps_ckpt`): a node may be told a mark and a checkpoint before it holds
/// the log to them. What it says of its copy names whose log they are of: a settling node keeps
/// them on that log, and puts them on no older owner's, whose events there were never acknowledged.
#[tokio::test]
async fn a_node_told_more_than_it_holds_says_whose_log_that_is() {
    let d = tempfile::tempdir().unwrap();
    let node = LocalNode::start(community(d.path())).await.unwrap();
    let log = vec![(1, 0), (2, 5)];
    // (events 0 to 2 of owner 1's and 6 of owner 2's: 3 to 5 are not here yet)
    for (epoch, seq) in [(1, 0), (1, 1), (1, 2), (2, 6)] {
        let id = LogId {
            stream: "s".into(),
            writer: OWNER.into(),
            epoch,
        };
        let batch = Batch::encode(&id, seq, &[(seq, b"x")]).unwrap().to_vec();
        let own = |batch, acked, ckpt| Control::Own {
            stream: "s".into(),
            epoch: 2,
            log: log.clone(),
            batch,
            gone: 0,
            acked,
            ckpt,
            handed: false,
        };
        node.owned_control(own(Some(batch), 0, None)).await.unwrap();
        if seq == 6 {
            node.owned_control(own(None, 8, Some(6))).await.unwrap();
        }
    }
    let look = Control::Owned { stream: "s".into() };
    let told = match node.owned_asked(look, true).await.unwrap() {
        ControlResp::Copy {
            log,
            held: 3,
            acked,
            ckpt,
            ..
        } => crate::owned::decide::Looked {
            log,
            held: 3,
            acked,
            ckpt,
        },
        r => panic!("{r:?}"),
    };
    let holds = crate::owned::decide::Looked {
        log: log.clone(),
        held: 8,
        acked: 0,
        ckpt: None,
    };
    let alone = crate::owned::decide::pulled(std::slice::from_ref(&told)).unwrap();
    assert_eq!(
        (alone.log, alone.acked, alone.ckpt),
        (vec![(1, 0)], 0, None)
    );
    let both = crate::owned::decide::pulled(&[told, holds]).unwrap();
    assert_eq!((both.log, both.acked, both.ckpt), (log, 8, Some(6)));
    node.shutdown().await;
}
