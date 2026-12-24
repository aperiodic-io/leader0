use super::*;

/// Why: what replicas recorded is indexed in slices between appends, the lock let go between
/// them: a node holding several slices of recorded ids indexes them all in one call, leaving
/// none pending, and its count is what it recorded.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_indexes_every_slice_of_what_replicas_recorded_and_no_more() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = NodeConfig::single(0, "a", dir.path().into(), "tok".into());
    c.target_copies = 1;
    c.dedup_window_ms = Some(300_000);
    let node = Node::open(c).await.unwrap();
    let n = 3 * DEDUP_SLICE + 5;
    let ids: Vec<u64> = (0..n as u64).collect();
    node.dedup
        .as_ref()
        .unwrap()
        .lock()
        .record("s", &ids, dedup_now_s());
    assert_eq!(node.index_dedup().await, n);
    assert_eq!(node.dedup.as_ref().unwrap().lock().entries(), (n as u64, 0));
    assert_eq!(node.index_dedup().await, 0, "nothing left to index");
}

/// Why (review): one call of the tick's step is bounded by what was recorded when it began,
/// so ids that keep arriving never hold the tick from the memory relief behind it.
#[tokio::test(flavor = "current_thread")]
async fn a_call_indexes_no_more_than_was_recorded_when_it_began() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = NodeConfig::single(0, "a", dir.path().into(), "tok".into());
    c.target_copies = 1;
    c.dedup_window_ms = Some(300_000);
    let node = Node::open(c).await.unwrap();
    let ids: Vec<u64> = (0..2 * DEDUP_SLICE as u64).collect();
    node.dedup
        .as_ref()
        .unwrap()
        .lock()
        .record("s", &ids, dedup_now_s());
    let more = node.clone();
    // ids recorded while the call yields wait for the next
    let writer = tokio::spawn(async move {
        for k in 0..50u64 {
            let ids: Vec<u64> = (0..DEDUP_SLICE as u64)
                .map(|i| 1 << 40 | k << 20 | i)
                .collect();
            more.dedup
                .as_ref()
                .unwrap()
                .lock()
                .record("s", &ids, dedup_now_s());
            tokio::task::yield_now().await;
        }
    });
    let n = node.index_dedup().await;
    assert!(
        n <= 2 * DEDUP_SLICE + DEDUP_SLICE,
        "{n} indexed in one call"
    );
    writer.await.unwrap();
}

/// Why: the listeners' tick (`RELIEF_MS`) indexes on a runtime worker, and the dedup lock is
/// held by appends, statuses and a scrape's walk on other threads. A tick that waited for it
/// blocked the worker, and what that worker held with it: on two workers, a scrape cut short
/// never was (`model_conns::a_scrape_cut_short_holds_its_place_until_its_walk_ends` ran out
/// CI's hour). A tick that finds the lock held indexes nothing now and returns: the next takes
/// what is left.
#[test]
fn a_tick_that_finds_the_dedup_lock_held_returns_without_waiting_for_it() {
    let dir = tempfile::tempdir().unwrap();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let node = rt.block_on(async {
        let mut c = NodeConfig::single(0, "a", dir.path().into(), "tok".into());
        c.target_copies = 1;
        c.dedup_window_ms = Some(300_000);
        Node::open(c).await.unwrap()
    });
    let ids: Vec<u64> = (0..2 * DEDUP_SLICE as u64).collect();
    let mut held = node.dedup.as_ref().unwrap().lock();
    held.record("s", &ids, dedup_now_s());
    let (done, told) = std::sync::mpsc::channel();
    let tick = {
        let node = node.clone();
        std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .build()
                .unwrap();
            let _ = done.send(rt.block_on(node.index_dedup()));
        })
    };
    let answered = told.recv_timeout(std::time::Duration::from_secs(5));
    drop(held);
    tick.join().unwrap();
    assert_eq!(answered, Ok(0), "the tick waited for the dedup lock");
    // (and once the lock is free, the next tick indexes what was recorded)
    assert_eq!(rt.block_on(node.index_dedup()), 2 * DEDUP_SLICE);
}
