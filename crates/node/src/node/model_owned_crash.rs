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
    // the stream has a log: release writes the fence-only copy through the blocking path
    node.released("s").await.unwrap();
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
    node.released("s").await.unwrap();
    // release while another write holds the copies lock: probe is busy, then waits
    let (owned, (tx, rx)) = (node.owned.clone(), std::sync::mpsc::channel());
    let slow = std::thread::spawn(move || {
        let _w = owned.writes.lock();
        tx.send(()).unwrap();
        std::thread::sleep(Duration::from_millis(150));
    });
    rx.recv().unwrap();
    node.released("s").await.unwrap();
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
