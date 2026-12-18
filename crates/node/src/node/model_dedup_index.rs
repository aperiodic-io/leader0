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
        .lock()
        .as_mut()
        .unwrap()
        .record("s", &ids, dedup_now_s());
    assert_eq!(node.index_dedup().await, n);
    assert_eq!(node.dedup.lock().as_ref().unwrap().entries(), (n as u64, 0));
    assert_eq!(node.index_dedup().await, 0, "nothing left to index");
}

/// Why (review): one call of the tick's step is bounded by what was recorded when it began,
/// so ids that keep arriving never hold the tick from the memory relief behind it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_call_indexes_no_more_than_was_recorded_when_it_began() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = NodeConfig::single(0, "a", dir.path().into(), "tok".into());
    c.target_copies = 1;
    c.dedup_window_ms = Some(300_000);
    let node = Node::open(c).await.unwrap();
    let ids: Vec<u64> = (0..2 * DEDUP_SLICE as u64).collect();
    node.dedup
        .lock()
        .as_mut()
        .unwrap()
        .record("s", &ids, dedup_now_s());
    let more = node.clone();
    // ids recorded while the call yields wait for the next
    let writer = tokio::spawn(async move {
        for k in 0..50u64 {
            let ids: Vec<u64> = (0..DEDUP_SLICE as u64)
                .map(|i| 1 << 40 | k << 20 | i)
                .collect();
            more.dedup
                .lock()
                .as_mut()
                .unwrap()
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
