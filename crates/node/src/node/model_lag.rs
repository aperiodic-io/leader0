//! The scrape's counts of positions and lag (`crate::lag`), kept on a whole node, against the
//! walk they stand in for: every position the node holds, compared with its stream's logs.

use super::*;
use proptest::prelude::*;

const STREAMS: [&str; 4] = ["s/1", "s/2", "own", "free/1"];

fn config(dir: &std::path::Path) -> NodeConfig {
    let mut c = NodeConfig::single(0, "a", dir.into(), "tok".into());
    c.segment_size = 16 << 10;
    // (every pass puts every stream it can out of RAM)
    (c.dormant_after_ms, c.hot_streams_bytes) = (0, 0);
    let age = |ms| StreamConfig {
        retention_ms: ms,
        ..Default::default()
    };
    c.streams.insert("s/*".into(), age(Some(3_600_000)));
    c.streams.insert("own".into(), age(None));
    c
}

fn log(stream: &str, epoch: u64) -> LogId {
    LogId {
        stream: stream.into(),
        writer: "w".into(),
        epoch,
    }
}

/// A sequence number, or a fold's mark.
fn read() -> impl Strategy<Value = u64> {
    prop_oneof![7 => 0u64..8, 1 => Just(leader0_wire::cursor::FOLDED)]
}

#[derive(Clone, Debug)]
enum Op {
    /// (stream, epoch): its writer's next batch, of 1 to 3 events
    Append(usize, u64, u64),
    /// (group, stream, what it has read of each epoch: ahead of the node's logs too)
    Commit(usize, usize, [u64; 2]),
    Pass,
    /// Every position of a class's stream older than its age limit
    Expire,
    Delete(usize),
    GiveUp(usize),
    /// Retention elsewhere took this much more of the log past what the node holds
    Gone(usize, u64, u64),
    Restart,
}

type Counts = (
    BTreeMap<String, crate::lag::Count>,
    Vec<crate::lag::Named>,
    crate::lag::Count,
);

/// What a scrape did before the counts were kept: a look at every position and its stream.
fn walk(node: &Node) -> Counts {
    let held: Vec<(Vec<u8>, Bytes)> = (node.compact[POSITIONS].lock().iter())
        .map(|(k, (.., p))| (k.clone(), p.clone()))
        .collect();
    let (mut classes, mut named) = (BTreeMap::<_, crate::lag::Count>::new(), vec![]);
    for (key, p) in held {
        let (group, stream) = position_of(&key).unwrap();
        let (_, at) = decode_position(&p).unwrap();
        let at = leader0_wire::cursor::cursor_from_wire(at, stream);
        let of = |l: &LogId| leader0_wire::cursor::position(&at, l).unwrap_or(0);
        // (a log retention took whole and a checkpoint retired holds nothing to read: no lag)
        let mut ends = node.store.frontiers(Some(stream));
        ends.retain(|f| !node.store.is_retired(&f.log, f.high));
        let lag = ends.iter().map(|f| f.high.saturating_sub(of(&f.log))).sum();
        if stream.starts_with("s/") {
            let c = classes.entry("s/*".to_string()).or_default();
            (c.positions, c.lag) = (c.positions + 1, c.lag + lag);
        } else {
            named.push((group.to_string(), stream.to_string(), lag));
        }
    }
    named.sort_by_key(|(g, s, _)| (s != "own", s.clone(), g.clone()));
    (classes, named, Default::default())
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(24))]

    /// Why: a scrape reads counts kept as positions are committed and batches land, and an
    /// alert on a reader's lag goes by them: a step that moves a log's end or a position and
    /// not the count is wrong until the node restarts. After every step they are the walk's,
    /// streams in RAM or not, and reading them wakes none.
    #[test]
    fn the_scrape_s_counts_are_a_walk_s_through_every_step_of_a_node(
        ops in prop::collection::vec(prop_oneof![
            6 => (0usize..4, 1u64..3, 1u64..4).prop_map(|(s, e, n)| Op::Append(s, e, n)),
            5 => (0usize..2, 0usize..4, [read(), read()]).prop_map(|(g, s, at)| Op::Commit(g, s, at)),
            2 => Just(Op::Pass),
            1 => Just(Op::Expire),
            1 => (0usize..4).prop_map(Op::Delete),
            1 => (0usize..4).prop_map(Op::GiveUp),
            1 => (0usize..4, 1u64..3, 1u64..4).prop_map(|(s, e, n)| Op::Gone(s, e, n)),
            1 => Just(Op::Restart),
        ], 1..24),
    ) {
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
        let d = tempfile::tempdir().unwrap();
        rt.block_on(async {
            let mut node = Node::open(config(d.path())).await.unwrap();
            let mut filler = 0;
            // each writer's own next number: a stream given up does not turn it back
            let mut next = HashMap::new();
            for op in ops {
                match op.clone() {
                    Op::Append(s, e, n) => {
                        let l = log(STREAMS[s], e);
                        let seq = next.get(&(s, e)).copied().unwrap_or(0);
                        let seq = node.store.frontier(&l).high.max(seq);
                        let events: Vec<_> = (0..n).map(|i| (seq + i, &b"x"[..])).collect();
                        // (refused, below a delete's floor: nothing lands)
                        let b = Batch::encode(&l, seq, &events).unwrap();
                        if node.append(1, b).await.is_success() {
                            next.insert((s, e), seq + n);
                        }
                    }
                    Op::Commit(g, s, at) => {
                        let at = (1..3).map(|e| (log(STREAMS[s], e), at[e as usize - 1]));
                        let at: Cursor = at.collect();
                        node.commit_position(&format!("g{g}"), STREAMS[s], &at).await.unwrap();
                    }
                    Op::Pass => {
                        for _ in 0..4 {
                            let b = Batch::encode(&log("filler", 1), filler, &[(0, &[0u8; 5_000][..])]);
                            assert!(node.append(1, b.unwrap()).await.is_success());
                            filler += 1;
                        }
                        node.apply_retention().await.unwrap();
                    }
                    Op::Expire => node.expire_positions(crate::store::now_ms() + 7_200_000),
                    Op::Delete(s) => _ = node.delete_stream(STREAMS[s]).await.unwrap(),
                    Op::GiveUp(s) => {
                        if let Some(held) = node.store.held(STREAMS[s]) {
                            node.store.release(STREAMS[s], held);
                        }
                    }
                    Op::Gone(s, e, n) => {
                        let l = log(STREAMS[s], e);
                        let end = node.store.frontier(&l).high;
                        node.store.gone_between(&l, end, end + n);
                    }
                    Op::Restart => {
                        drop(node);
                        tokio::time::sleep(Duration::from_millis(300)).await; // the WAL thread releases its lock
                        node = Node::open(config(d.path())).await.unwrap();
                    }
                }
                let loads = node.store.hot_stats().loads;
                let got = node.store.lag_counts(1_000, &[]);
                assert_eq!(node.store.hot_stats().loads, loads, "no stream loaded");
                assert_eq!(got, walk(&node), "after {op:?}");
            }
        });
    }
}

/// Why: a producer that starts again takes a new epoch, a log of its own; those retention took
/// whole leave RAM for a record each. Their readers have nothing left to read there: the counts
/// keep none of them (one a restart would grow a node without bound), and a stream handed off
/// after it leaves no lag behind (it stayed until the node's restart).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_log_retention_took_whole_counts_for_nothing_and_neither_does_a_stream_given_up() {
    let d = tempfile::tempdir().unwrap();
    let node = Node::open(config(d.path())).await.unwrap();
    let mut filler = 0;
    let first: Cursor = [(log("own", 1), 1)].into();
    for e in 1..=20 {
        let b = Batch::encode(&log("own", e), 0, &[(0, &b"x"[..]), (1, b"y")]).unwrap();
        assert!(node.append(1, b).await.is_success());
        if e == 1 {
            node.commit_position("g", "own", &first).await.unwrap();
        }
        for _ in 0..4 {
            let b = Batch::encode(&log("filler", 1), filler, &[(0, &[0u8; 5_000][..])]).unwrap();
            assert!(node.append(1, b).await.is_success());
            filler += 1;
        }
        // (its age limit's trim, the position kept)
        let later = crate::store::now_ms() + 10_000;
        node.store.trim_stream("own", None, Some(1), later);
        node.apply_retention().await.unwrap();
    }
    node.apply_retention().await.unwrap();
    assert_eq!(node.store.lag_counts(9, &[]), walk(&node));
    let retired = (1..=20)
        .filter(|&e| node.store.is_retired(&log("own", e), 2))
        .count();
    assert!(retired >= 15, "{retired} retired");
    let logs = node.store.lag_logs();
    assert!(
        logs <= 1 + 20 - retired,
        "{logs} logs kept, {retired} of 20 retired"
    );
    // a retired log named again is back in RAM, and still nothing to a stream's first reader
    node.store.unread("g", "own");
    assert_eq!(node.store.frontier(&log("own", 3)).high, 2);
    // but one that went on since is not retired, nor one that never held a batch here
    node.store.gone_between(&log("own", 4), 2, 5);
    node.store.gone_between(&log("own", 30), 0, 3);
    let more: Cursor = [(log("own", 1), 1), (log("own", 2), 1)].into();
    node.commit_position("g", "own", &more).await.unwrap();
    let counts = node.store.lag_counts(9, &[]);
    assert!(counts.1[0].2 >= 5 + 3, "{counts:?}");
    assert_eq!(counts, walk(&node));
    let held = node.store.held("own").unwrap();
    assert!(node.store.release("own", held));
    let (_, named, _) = node.store.lag_counts(9, &[]);
    assert_eq!(named, [("g".to_string(), "own".to_string(), 0)]);
}

/// Why: a disk that does not give a summary back is the operator's to see in the node's log; a
/// reader's commit, or the node's start, does not fail for a count. The lag is none until the
/// summaries are read again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_summary_that_does_not_read_counts_for_no_lag() {
    let d = tempfile::tempdir().unwrap();
    let node = Node::open(config(d.path())).await.unwrap();
    let b = Batch::encode(&log("own", 1), 0, &[(0, &b"x"[..]), (1, b"y")]).unwrap();
    assert!(node.append(1, b).await.is_success());
    for seq in 0..8 {
        let b = Batch::encode(&log("filler", 1), seq, &[(0, &[0u8; 5_000][..])]).unwrap();
        assert!(node.append(1, b).await.is_success());
    }
    node.apply_retention().await.unwrap();
    assert!(!node.store.streams_in_ram().iter().any(|s| s == "own"));
    let lag = || node.store.lag_counts(9, &[]).1;
    let of = |lag| vec![("g".to_string(), "own".to_string(), lag)];
    let under = || crate::lag::Under::Own;
    let all = || (node.store).read_all(|s| (s == "own").then(under));
    let read = || {
        node.store
            .read_to(("g", "own"), under, &[("w".into(), 1, 1)])
    };
    node.store.db().set_failpoint(Some("summary:read"));
    all();
    read();
    assert_eq!(lag(), of(0));
    node.store.db().set_failpoint(None);
    node.store.unread("g", "own");
    all();
    // (the walk read it: its position needs no read of its own)
    node.store.db().set_failpoint(Some("summary:read"));
    read();
    assert_eq!(lag(), of(1));
}
