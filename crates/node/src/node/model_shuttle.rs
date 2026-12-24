//! `begin_local` by two threads at once, on the real node under shuttle (`--cfg shuttle`, ci.yml's
//! `shuttle` job): random and PCT schedules of the dedup, the store's and the log's locks.

use super::*;
use shuttle::future::block_on;

fn batch(stream: &str, writer: &str, seq: u64, keyed: bool) -> Batch {
    let log = LogId {
        stream: stream.into(),
        writer: writer.into(),
        epoch: 1,
    };
    let key = format!("k{seq}");
    let bytes = match keyed {
        true => Batch::encode_keyed(&log, seq, &[(seq, key.as_bytes(), &b"v"[..])]),
        false => Batch::encode(&log, seq, &[(seq, &b"v"[..])]),
    };
    Batch::parse(bytes.unwrap()).unwrap()
}

/// Two threads that each append two batches to a stream of `streams` as a writer of `writers`:
/// what each stream's log then holds, as "writer/sequence events", and of those the ones begun
/// after another writer's append of the same events was acknowledged.
fn run(
    dedup: bool,
    streams: [&'static str; 2],
    writers: [&'static str; 2],
) -> (Vec<Vec<String>>, Vec<String>) {
    let dir = tempfile::tempdir().unwrap();
    let mut c = NodeConfig::single(0, "a", dir.path().into(), "tok".into());
    (c.target_copies, c.alone) = (1, true);
    (c.segment_size, c.fallocate_spares) = (1 << 20, Some(true)); // (a node opens in each schedule)
    c.dedup_window_ms = dedup.then_some(300_000);
    let node = block_on(Node::open(c)).unwrap();
    let acked: Arc<[AtomicBool; 2]> = Arc::default();
    let threads: Vec<_> = (0..2)
        .map(|t| {
            let (node, acked) = (node.clone(), acked.clone());
            shuttle::thread::spawn(move || {
                let mut late = vec![];
                // both in flight together, as a connection pipelines them
                let queued: Vec<_> = (0..2)
                    .map(|seq| {
                        if acked[seq as usize].load(Ordering::SeqCst) {
                            late.push(format!("{}/{seq} k{seq}", writers[t]));
                        }
                        let b = batch(streams[t], writers[t], seq, dedup);
                        node.begin_local(b).unwrap()
                    })
                    .collect();
                for (b, q) in queued {
                    let claims = q.as_ref().map_or(vec![], |q| q.claims.clone());
                    let done = block_on(node.finish_local(&b, q)).unwrap();
                    assert!(matches!(done, Local::Stored | Local::Duplicate));
                    node.confirm(streams[t], &claims);
                    if !claims.is_empty() {
                        acked[b.id.first_seq as usize].store(true, Ordering::SeqCst);
                    }
                }
                late
            })
        })
        .collect();
    let late = threads.into_iter().flat_map(|t| t.join().unwrap());
    let late = late.collect();
    let r = &node.wal.reader;
    let held = |stream: &str| {
        let mut held: Vec<String> = (r.first_lsn()..r.next_lsn())
            .filter_map(|lsn| Batch::parse(r.read(lsn).unwrap()?.payload).ok())
            .filter(|b| b.id.log.stream == stream)
            .map(|b| {
                let keys = b.keys().flatten().map(String::from_utf8_lossy);
                let keys = keys.collect::<Vec<_>>().join(",");
                format!("{}/{} {keys}", b.id.log.writer, b.id.first_seq)
            })
            .collect();
        held.sort();
        held
    };
    (streams.iter().map(|s| held(s)).collect(), late)
}

fn check(f: impl Fn() + Send + Sync + 'static) {
    use shuttle::scheduler::{PctScheduler, RandomScheduler};
    let n: usize = std::env::var("SHUTTLE_ITERATIONS").map_or(1000, |v| v.parse().unwrap());
    let n = n.div_ceil(5); // (a node opens in each, a tenth of a second)
    // (the node's steps take more stack than shuttle's default 60 KiB)
    let config = || {
        let mut c = shuttle::Config::new();
        c.stack_size = 8 << 20;
        c
    };
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .build()
        .unwrap();
    let _in = rt.enter();
    let f = Arc::new(f);
    let g = f.clone();
    shuttle::Runner::new(RandomScheduler::new(n), config()).run(move || g());
    shuttle::Runner::new(PctScheduler::new(3, n), config()).run(move || f());
}

/// Why: with no `dedup_window_ms` an append takes no lock around the look at its batch and the
/// write, so the store alone keeps a batch's identity: a batch sent on two connections at once is
/// logged once, whichever is first, and both are acknowledged.
#[test]
fn with_dedup_off_a_batch_sent_twice_at_once_is_logged_once() {
    check(|| {
        let (held, _) = run(false, ["s", "s"], ["w", "w"]);
        assert_eq!(held[0], ["w/0 ", "w/1 "]);
    });
}

/// Why: with a window, the look at an event's id, its claim and the queueing are under one lock:
/// a copy that begins after another writer's was acknowledged is dropped and its batch stored
/// empty, and an event is never dropped of both, whoever is first.
#[test]
fn with_a_window_an_acknowledged_event_is_stored_once_and_none_is_lost() {
    let dropped = Arc::new(AtomicUsize::new(0));
    let some = dropped.clone();
    check(move || {
        let (held, late) = run(true, ["s", "s"], ["v", "w"]);
        assert_eq!(held[0].len(), 4, "{held:?}");
        for key in ["k0", "k1"] {
            assert!(held[0].iter().any(|b| b.ends_with(key)), "{key}: {held:?}");
        }
        for b in late {
            assert!(!held[0].contains(&b), "{b} is a copy: {held:?}");
            some.fetch_add(1, Ordering::SeqCst);
        }
    });
    assert!(
        dropped.load(Ordering::SeqCst) > 0,
        "no schedule had a late copy"
    );
}

/// Why: ids are a stream's own: the same events of two streams are both stored.
#[test]
fn with_a_window_two_streams_drop_nothing_of_each_other() {
    check(|| {
        let (held, _) = run(true, ["a", "b"], ["w", "w"]);
        assert_eq!(held, [["w/0 k0", "w/1 k1"], ["w/0 k0", "w/1 k1"]]);
    });
}
