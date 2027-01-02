// Most of these tests are of the Enterprise edition; its helpers go unused without it.

use super::*;

use proptest::prelude::*;

proptest! {
    /// Why: the node never exceeds its cap because of copying, so what it reserves for a
    /// copy must cover what the copy adds: its records and a segment header for each group
    /// (each may roll the log). Records of just over half a group are the worst case.
    #[test]
    fn what_a_copy_reserves_covers_its_records_and_a_header_per_group(
        costs in prop::collection::vec(1u64..3000, 0..40), limit in 1000u64..4000,
    ) {
        let kept: Vec<Kept> = costs.iter().zip(0..).map(|(&cost, lsn)| Kept { lsn, time: 0, cost }).collect();
        let gs = groups(&kept, limit);
        prop_assert_eq!(gs.concat(), (0..kept.len() as u64).collect::<Vec<_>>(), "all, in order");
        let size = |g: &Vec<u64>| g.iter().map(|&l| costs[l as usize]).sum::<u64>();
        for g in &gs {
            prop_assert!(g.len() == 1 || size(g) <= limit, "a group holds at most `limit`");
        }
        for w in gs.windows(2) {
            let next = costs[w[1][0] as usize];
            prop_assert!(size(&w[0]) + next > limit, "as few groups as fit: the next did not");
        }
        let cost: u64 = costs.iter().sum();
        prop_assert!(copy_bytes(cost, limit) >= cost + leader0_storage::SEG_HEADER * gs.len() as u64);
    }
}

/// Why: before the cap drops segments the pass checkpoints (a restart never needs what they
/// held), and every pass checkpoints at its end. At 50,000 streams each is ~1.1 s of a
/// node's CPU, and a pass that dropped took both. The second covers only what the drop and
/// the moments since changed, which the next pass's checkpoint covers too: a crash before
/// it restarts from the first, as a crash between the drop and the second did
/// (`store::model_dormant`, `Retain` then `Crash`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pass_checkpoints_once_whether_or_not_the_cap_drops() {
    let d = tempfile::tempdir().unwrap();
    let mut c = NodeConfig::single(0, "a", d.path().into(), "tok".into());
    c.segment_size = 64 << 10;
    c.retention_bytes = Some(4 * (64 << 10));
    let node = Node::open(c).await.unwrap();
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    let segments = |node: &Node| {
        let m = node.metrics();
        let l = m
            .lines()
            .find(|l| l.starts_with("leader0_segments "))
            .unwrap();
        l.split(' ').nth(1).unwrap().parse::<u64>().unwrap()
    };
    let mut seq = 0..;
    for (n, drops) in [(50, false), (400, true)] {
        for _ in 0..n {
            let q = seq.next().unwrap();
            let b = Batch::encode(&log, q, &[(q, &[1u8; 1000][..])]).unwrap();
            assert!(node.append(1, b).await.is_success());
        }
        let (was, before) = (segments(&node), node.checkpoints.load(Ordering::Relaxed));
        node.apply_retention().await.unwrap();
        assert_eq!(segments(&node) < was, drops, "the cap drops: {drops}");
        let took = node.checkpoints.load(Ordering::Relaxed) - before;
        assert_eq!(took, 1, "checkpoints of a pass that drops: {drops}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restart_does_not_bring_back_what_a_stream_s_retention_forgot() {
    // Why: a copy forward puts a stream's older batches in a newer segment than its next
    // ones. When its own retention then forgets both and the cap drops the older segment,
    // only the copies are left on disk. Unless the stream's retention floor survives a
    // restart, they come back below a hole, and a reader from the stream's start stops there.
    let d = tempfile::tempdir().unwrap();
    let mut c = NodeConfig::single(0, "a", d.path().into(), "tok".into());
    c.segment_size = 64 << 10;
    c.retention_bytes = Some(4 * (64 << 10));
    let at = |stream: &str, seq: u64| {
        let log = LogId {
            stream: stream.into(),
            writer: "w".into(),
            epoch: 1,
        };
        Batch::encode(&log, seq, &[(seq, &[1u8; 1000][..])]).unwrap()
    };
    let one = at("low", 0).len() as u64;
    c.streams.insert(
        "low".into(),
        StreamConfig {
            retention_bytes: Some(10 * one),
            ..Default::default()
        },
    );
    let node = Node::open(c.clone()).await.unwrap();
    let mut hs = 0..;
    let mut low = 0..;
    let mut write = async |stream: &str, n: usize| {
        for _ in 0..n {
            let seq = if stream == "low" {
                low.next()
            } else {
                hs.next()
            }
            .unwrap();
            assert!(node.append(1, at(stream, seq)).await.is_success());
        }
    };
    write("low", 5).await;
    write("high", 70).await; // low 0..5 in the oldest segment
    write("low", 5).await;
    write("high", 150).await;
    node.apply_retention().await.unwrap(); // copies low 0..5 forward, past low 5..10
    write("low", 8).await;
    for _ in 0..2 {
        write("high", 60).await;
        // low forgets 0..8; the cap drops the segment of 5..10 (copying 8 and 9)
        node.apply_retention().await.unwrap();
    }
    let read = |node: &Node| {
        let (mut c, mut seqs) = (node.store.cursor_at("low", 0).unwrap(), vec![]);
        loop {
            let (bs, next) = node.store.read_cursor("low", &c, 1 << 20).unwrap();
            if bs.is_empty() {
                return seqs;
            }
            seqs.extend(
                bs.into_iter()
                    .map(|b| Batch::parse(b).unwrap().id.first_seq),
            );
            c = next;
        }
    };
    assert_eq!(read(&node), (8..18).collect::<Vec<_>>());
    drop(node);
    let node = Node::open(c).await.unwrap();
    assert_eq!(read(&node), (8..18).collect::<Vec<_>>(), "after a restart");
}

/// A node whose stream "low" (5 batches) a pass copied forward and never vacated (an
/// error after some copies, a crash after a checkpoint inside them), behind 100 batches
/// of "high"; and the batch of "high" to append next.
async fn copied_and_not_vacated(c: &NodeConfig) -> Arc<Node> {
    let node = Node::open(c.clone()).await.unwrap();
    for seq in 0..5 {
        assert!(
            node.append(1, unvacated_batch("low", seq))
                .await
                .is_success()
        );
    }
    for seq in 0..100 {
        assert!(
            node.append(1, unvacated_batch("high", seq))
                .await
                .is_success()
        );
    }
    node.store.absorb();
    let base = node.wal.retirable(None, None).0[0].base;
    let keep = node.store.retained(&[base], &["low"], 0);
    assert_eq!(keep["low"].len(), 5);
    node.copy_forward(keep, false).await.unwrap();
    node
}

fn unvacated_batch(stream: &str, seq: u64) -> Bytes {
    let log = LogId {
        stream: stream.into(),
        writer: "w".into(),
        epoch: 1,
    };
    Batch::encode(&log, seq, &[(seq, &[1u8; 1000][..])]).unwrap()
}

fn unvacated_config(d: &tempfile::TempDir) -> NodeConfig {
    let mut c = NodeConfig::single(0, "a", d.path().into(), "tok".into());
    c.segment_size = 64 << 10;
    c.retention_bytes = Some(4 * (64 << 10));
    c.hot_streams_bytes = 0; // every stream that can leaves RAM, in a pass too
    c.streams.insert(
        "low".into(),
        StreamConfig {
            retention_bytes: Some(1 << 20),
            ..Default::default()
        },
    );
    c
}

/// The next pass, past the cap by less than a segment: it drops the old segment only, not
/// the copies' (at 105..110). Then what a cursor from the start reads of "low".
async fn drop_and_read_low(node: &Arc<Node>) -> Vec<u64> {
    for seq in 100..270 {
        assert!(
            node.append(1, unvacated_batch("high", seq))
                .await
                .is_success()
        );
    }
    node.store.absorb();
    node.checkpoint().await.unwrap();
    node.store.evict(
        crate::store::Dormancy {
            idle_ms: 0,
            budget: 0,
        },
        0,
    );
    assert!(!node.store.in_ram("low"));
    node.apply_retention().await.unwrap();
    let first = node.wal.reader.first_lsn();
    assert!(
        first > 0 && first <= 105,
        "the old segment dropped, not the copies': {first}"
    );
    let (mut cursor, mut seqs) = (Cursor::new(), vec![]);
    loop {
        let (bs, next) = node.store.read_cursor("low", &cursor, 1 << 20).unwrap();
        if bs.is_empty() {
            return seqs;
        }
        seqs.extend(
            bs.into_iter()
                .map(|b| Batch::parse(b).unwrap().id.first_seq),
        );
        cursor = next;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pass_that_vacates_the_cleaner_s_copies_keeps_their_streams_out_of_ram() {
    // Why: the cleaner copies forward what a class's streams retain, and each stream
    // it copied is woken to vacate the segment it leaves (`Store::vacate`). Woken all in
    // one call, a node with 200,000 such streams held every one in RAM until the pass
    // ended (+250 MiB a peer). The pass relieves them as it goes, as the copies do.
    let d = tempfile::tempdir().unwrap();
    let mut c = unvacated_config(&d);
    // (the copies small beside the cap: no stream is cut to fit them, `fit`)
    c.retention_bytes = Some(4 << 20);
    c.streams.insert(
        "m/*".into(),
        StreamConfig {
            retention_bytes: Some(1 << 20),
            ..Default::default()
        },
    );
    let node = Node::open(c).await.unwrap();
    let n = 3000;
    let small = |i: u64| {
        let log = LogId {
            stream: format!("m/{i:05}"),
            writer: "w".into(),
            epoch: 1,
        };
        Batch::encode(&log, 0, &[(0, &[1u8; 100][..])]).unwrap()
    };
    for i in 0..n {
        assert!(node.append(1, small(i)).await.is_success());
    }
    for seq in 0..4800 {
        assert!(
            node.append(1, unvacated_batch("high", seq))
                .await
                .is_success()
        );
    }
    node.store.absorb();
    node.checkpoint().await.unwrap();
    let none = crate::store::Dormancy {
        idle_ms: 0,
        budget: 0,
    };
    node.store.evict(none, 0);
    // the most streams in RAM at once while the pass runs
    let (peak, done) = (
        Arc::new(AtomicU64::new(0)),
        Arc::new(AtomicBool::new(false)),
    );
    let watch = {
        let (node, peak, done) = (node.clone(), peak.clone(), done.clone());
        std::thread::spawn(move || {
            while !done.load(Ordering::Relaxed) {
                peak.fetch_max(node.store.hot_stats().hot, Ordering::Relaxed);
                std::thread::sleep(Duration::from_micros(200));
            }
        })
    };
    node.apply_retention().await.unwrap();
    done.store(true, Ordering::Relaxed);
    watch.join().unwrap();
    assert!(node.wal.reader.first_lsn() > 0, "the cap dropped segments");
    let peak = peak.load(Ordering::Relaxed);
    assert!(peak < n / 2, "{peak} of {n} streams in RAM at once");
    // and each still holds its batch
    let first = |i: u64| node.store.cursor_at(&format!("m/{i:05}"), 0).unwrap();
    for i in [0, n / 2, n - 1] {
        let (bs, _) = (node
            .store
            .read_cursor(&format!("m/{i:05}"), &first(i), 1 << 20))
        .unwrap();
        assert_eq!(bs.len(), 1, "m/{i:05}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn copies_an_earlier_pass_left_unvacated_keep_their_place_when_their_stream_sleeps() {
    // Why: the next pass finds nothing of that stream to copy (its old records are dead),
    // and the stream is out of RAM when the segment drops: if `vacate` did not look at it,
    // its log's floor would rise past the copies, and no cursor would read them.
    let d = tempfile::tempdir().unwrap();
    let node = copied_and_not_vacated(&unvacated_config(&d)).await;
    assert_eq!(drop_and_read_low(&node).await, (0..5).collect::<Vec<_>>());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_summary_that_does_not_read_holds_the_cap_a_few_passes_and_no_more() {
    // Why: `vacate` must read the summary of a stream out of RAM with copies in the segment
    // to drop. One that does not read (a transient error) waits a pass rather than raise the
    // stream's floor past its copies; one that never reads again (damage) must not stop the
    // cap for good, or the disk fills: after a few passes the cap drops all the same, and
    // the rest of each pass (checkpoint, eviction) goes on. An operator sees it counted.
    let d = tempfile::tempdir().unwrap();
    let node = copied_and_not_vacated(&unvacated_config(&d)).await;
    for seq in 100..270 {
        assert!(
            node.append(1, unvacated_batch("high", seq))
                .await
                .is_success()
        );
    }
    node.store.absorb();
    node.checkpoint().await.unwrap();
    node.store.evict(
        crate::store::Dormancy {
            idle_ms: 0,
            budget: 0,
        },
        0,
    );
    node.store.set_failpoint(Some("summary:read"));
    let errors = |n: &Node| {
        let m = n.metrics();
        let name = "leader0_retention_vacate_errors_total ";
        m.lines()
            .find_map(|l| l.strip_prefix(name)?.parse::<f64>().ok())
    };
    for pass in 1..VACATE_TRIES {
        node.apply_retention().await.unwrap();
        assert_eq!(
            node.wal.reader.first_lsn(),
            0,
            "pass {pass}: nothing dropped"
        );
        assert_eq!(errors(&node), Some(pass as f64));
    }
    node.apply_retention().await.unwrap();
    assert!(
        node.wal.reader.first_lsn() > 0,
        "the cap drops all the same"
    );
    assert_eq!(errors(&node), Some(VACATE_TRIES as f64));
    node.store.set_failpoint(None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn copies_keep_their_place_after_the_streams_retention_is_removed() {
    // Why: as above, with the node restarted without the stream's retention in between (or
    // its class changed, or not known yet): the pass asks the stream nothing, and its
    // copies must stay readable all the same.
    let d = tempfile::tempdir().unwrap();
    let mut c = unvacated_config(&d);
    let node = copied_and_not_vacated(&c).await;
    node.checkpoint().await.unwrap();
    drop(node);
    c.streams.clear();
    let node = Node::open(c).await.unwrap();
    assert_eq!(drop_and_read_low(&node).await, (0..5).collect::<Vec<_>>());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_segment_waiting_to_be_absorbed_does_not_force_a_cut() {
    // Why: the cleaner drops only absorbed segments; a sealed one holding a batch not marked
    // durable yet waits a pass. Its bytes are not what streams retain: counting them against
    // the copies' room cut a stream within its retention, the loss the cleaner prevents.
    let d = tempfile::tempdir().unwrap();
    let mut c = NodeConfig::single(0, "a", d.path().into(), "tok".into());
    c.segment_size = 64 << 10;
    let cap = 4 * (64 << 10);
    c.retention_bytes = Some(cap);
    c.streams.insert(
        "low".into(),
        StreamConfig {
            retention_bytes: Some(1 << 20),
            ..Default::default()
        },
    );
    let node = Node::open(c).await.unwrap();
    let at = |stream: &str, seq: u64| {
        let log = LogId {
            stream: stream.into(),
            writer: "w".into(),
            epoch: 1,
        };
        Batch::encode(&log, seq, &[(seq, &[1u8; 1000][..])]).unwrap()
    };
    for seq in 0..20 {
        assert!(node.append(1, at("low", seq)).await.is_success());
    }
    for seq in 0..150 {
        assert!(node.append(1, at("high", seq)).await.is_success());
    }
    // written to the log, not marked durable yet: absorption waits for it
    let slow = Batch::parse(at("slow", 0)).unwrap();
    assert!(matches!(node.store.reserve(&slow), Reserve::New));
    let lsn = node.wal.append(slow.clone()).await.unwrap();
    for seq in 150..450 {
        assert!(node.append(1, at("high", seq)).await.is_success());
    }
    node.apply_retention().await.unwrap();
    assert!(node.forced.lock().is_empty(), "{:?}", node.forced.lock());
    node.store.mark_durable(&slow, lsn);
    node.apply_retention().await.unwrap();
    assert!(node.forced.lock().is_empty(), "{:?}", node.forced.lock());
    assert!(node.wal.stats.log_bytes.load(Ordering::Relaxed) <= cap);
    for seq in 0..20 {
        let id = BatchId {
            log: LogId {
                stream: "low".into(),
                writer: "w".into(),
                epoch: 1,
            },
            first_seq: seq,
        };
        assert!(node.store.get(&id).is_some(), "low {seq}");
    }
}

#[test]
fn copies_of_just_over_half_a_group_each_take_a_group_and_the_reserve_holds() {
    let kept: Vec<Kept> = (0..10)
        .map(|lsn| Kept {
            lsn,
            time: 0,
            cost: 501,
        })
        .collect();
    assert_eq!(groups(&kept, 1000).len(), 10);
    assert_eq!(
        copy_bytes(5010, 1000),
        5010 + leader0_storage::SEG_HEADER * 11
    );
    assert_eq!(copy_bytes(0, 1000), 0, "nothing to copy reserves nothing");
    assert_eq!(copy_bytes(1, 1000), 1 + leader0_storage::SEG_HEADER);
    // a copy fits exactly when the room is what it reserves
    assert!(fits(1, 1000, 1 + leader0_storage::SEG_HEADER));
    assert!(!fits(1, 1000, leader0_storage::SEG_HEADER));
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    #[test]
    fn the_cap_holds_whatever_damage_sealed_segments_take(ops in prop::collection::vec(
        prop_oneof![
            // mostly streams the cleaner copies: damage then hits what it reads
            3 => (0usize..2, 1usize..40).prop_map(|(s, n)| Hurt::Write(s, n)),
            1 => (1usize..40).prop_map(|n| Hurt::Write(2, n)),
            2 => (any::<bool>(), any::<prop::sample::Index>(), any::<prop::sample::Index>())
                .prop_map(|(i, f, a)| Hurt::Damage(i, f, a)),
            3 => Just(Hurt::Retain),
        ],
        1..24,
    )) {
        hurt(ops)?;
    }
}

#[derive(Clone, Debug)]
enum Hurt {
    /// batches of 1000 bytes appended to a stream
    Write(usize, usize),
    /// a sealed segment's index file cut short, or one byte of its records flipped
    Damage(bool, prop::sample::Index, prop::sample::Index),
    Retain,
}

/// Why: the cap protects the disk. Damage to sealed segments (a bad sector, a stray write)
/// makes reads of them fail; that must not stop the cap: every pass succeeds, the log stays
/// within the cap, and readers get errors or less, never a panic.
fn hurt(ops: Vec<Hurt>) -> Result<(), TestCaseError> {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let d = tempfile::tempdir().unwrap();
    let mut c = NodeConfig::single(0, "a", d.path().into(), "tok".into());
    c.segment_size = 16 << 10;
    c.tail_cache_bytes = 0; // reads go to the disk
    let cap = 6 * (16 << 10);
    c.retention_bytes = Some(cap);
    // (the second has its retention from a class: the cleaner then reads each segment's
    // index for the class's streams too)
    for (key, m) in [("low", 20_000u64), ("mi*", 50_000)] {
        c.streams.insert(
            key.into(),
            StreamConfig {
                retention_bytes: Some(m),
                ..Default::default()
            },
        );
    }
    rt.block_on(async {
        let node = Node::open(c.clone()).await.unwrap();
        let mut next = [0u64; 4];
        let mut damaged: Vec<PathBuf> = vec![];
        for op in ops {
            match op {
                Hurt::Write(s, n) => {
                    for _ in 0..n {
                        let seq = next[s];
                        next[s] += 1;
                        let b = Batch::encode(&log(s, 0), seq, &[(seq, &[7u8; 1000][..])]).unwrap();
                        let ack = node.append(1, b).await;
                        prop_assert!(ack.is_success(), "{:?} fatal {}", ack, node.is_fatal());
                    }
                }
                Hurt::Damage(index, file, at) => {
                    let ext = if index { "idx" } else { "log" };
                    let mut fs: Vec<_> = std::fs::read_dir(d.path().join("log"))
                        .unwrap()
                        .map(|e| e.unwrap().path())
                        .filter(|p| p.extension().is_some_and(|x| x == ext))
                        .collect();
                    fs.sort();
                    if !index {
                        fs.pop(); // the active segment's: appends go on there
                    }
                    if fs.is_empty() {
                        continue;
                    }
                    let p = &fs[file.index(fs.len())];
                    damaged.push(p.clone());
                    let f = std::fs::OpenOptions::new()
                        .read(true)
                        .write(true)
                        .open(p)
                        .unwrap();
                    let len = f.metadata().unwrap().len();
                    if len == 0 {
                        continue;
                    }
                    let off = at.index(len as usize) as u64;
                    if index && off.is_multiple_of(2) {
                        // cut short: its reads fail; a byte of it flipped fails them too
                        f.set_len(off).unwrap();
                    } else {
                        use std::os::unix::fs::FileExt;
                        let mut b = [0u8];
                        f.read_exact_at(&mut b, off).unwrap();
                        f.write_all_at(&[!b[0]], off).unwrap();
                    }
                }
                Hurt::Retain => {
                    let r = node.apply_retention().await;
                    prop_assert!(r.is_ok(), "a pass fails: {:?}", r);
                    // a damaged segment can keep the cap from cutting what it holds until it
                    // goes itself (the oldest go first): then the next pass is within it
                    damaged.retain(|p| p.exists());
                    if damaged.is_empty() {
                        prop_assert!(node.apply_retention().await.is_ok());
                        let bytes = node.wal.stats.log_bytes.load(Ordering::Relaxed);
                        prop_assert!(bytes <= cap, "log {} over the cap {}", bytes, cap);
                    }
                }
            }
            for s in STREAMS {
                // (each an error only while something damaged is there: never a short list)
                let (at, lsns) = (node.store.cursor_at(s, 0), node.store.lsns(s));
                prop_assert!(!damaged.is_empty() || at.is_ok() && lsns.is_ok());
                let mut cur = at.unwrap_or_default();
                // (a read stops at what does not read, and says so: `Store::read_batch`)
                for _ in 0..64 {
                    let Ok((bs, n)) = node.store.read_cursor(s, &cur, 16 << 10) else {
                        break;
                    };
                    if bs.is_empty() {
                        break;
                    }
                    cur = n;
                }
                let _ = node.store.tail(0, Some(s), 1 << 20);
                let _ = node.store.read(s, 0, 1 << 20);
            }
        }
        Ok(())
    })
}

const STREAMS: [&str; 4] = ["low", "mid", "high", "bare"];

fn log(stream: usize, writer: usize) -> LogId {
    log_of(STREAMS, stream, writer)
}

fn log_of(names: [&str; 4], stream: usize, writer: usize) -> LogId {
    LogId {
        stream: names[stream].into(),
        writer: ["w1", "w2"][writer].into(),
        epoch: 1,
    }
}
