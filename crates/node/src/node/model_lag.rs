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
        let of = |l: &LogId| {
            let at = at.iter().find(|(w, e, _)| (w, *e) == (&l.writer, l.epoch));
            at.map_or(0, |x| x.2)
        };
        let ends = node.store.frontiers(Some(stream));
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
            5 => (0usize..2, 0usize..4, [0u64..8, 0u64..8]).prop_map(|(g, s, at)| Op::Commit(g, s, at)),
            2 => Just(Op::Pass),
            1 => Just(Op::Expire),
            1 => (0usize..4).prop_map(Op::Delete),
            1 => (0usize..4).prop_map(Op::GiveUp),
            1 => Just(Op::Restart),
        ], 1..24),
    ) {
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
        let d = tempfile::tempdir().unwrap();
        rt.block_on(async {
            let mut node = Node::open(config(d.path())).await.unwrap();
            let mut filler = 0;
            for op in ops {
                match op.clone() {
                    Op::Append(s, e, n) => {
                        let l = log(STREAMS[s], e);
                        let seq = node.store.frontier(&l).high;
                        let events: Vec<_> = (0..n).map(|i| (seq + i, &b"x"[..])).collect();
                        // (refused, below a delete's floor: nothing lands)
                        node.append(1, Batch::encode(&l, seq, &events).unwrap()).await;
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
                    Op::Restart => {
                        drop(node);
                        tokio::time::sleep(Duration::from_millis(300)).await; // the WAL thread releases its lock
                        node = Node::open(config(d.path())).await.unwrap();
                    }
                }
                let loads = node.store.hot_stats().loads;
                let got = node.store.lag_counts(1_000, |_| false);
                assert_eq!(node.store.hot_stats().loads, loads, "no stream loaded");
                assert_eq!(got, walk(&node), "after {op:?}");
            }
        });
    }
}
