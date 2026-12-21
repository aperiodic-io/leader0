//! RAM of a node at its cap. Once the log has reached `retention_bytes`, every pass
//! drops the oldest segment and copies forward what streams still retain in it, and producers
//! that restart begin new writer logs (a new epoch each). What the node retains is then flat.
//! This runs such passes with writers replaced every few of them and counts the live heap and
//! the index's entries early and late in the run: the entries per segment do not grow, nor do the
//! writer logs in RAM (one that holds nothing retires to a record on disk: docs/MEMORY.md,
//! finding 8), and the heap grows by no more than a writer log's budget for each log begun in
//! between.
//!
//! The knobs (`LEADER0_SOAK_*`) scale it for a soak: docs/MEMORY.md has the runs.
// (it runs on the real clock: the seam is the crate's own code)
#![allow(clippy::disallowed_methods)]

use leader0_node::node::{LocalNode, NodeConfig};
use leader0_node::proto::{Batch, LogId};
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::Arc;
use std::sync::atomic::{AtomicIsize, Ordering};

struct Counting;
static LIVE: AtomicIsize = AtomicIsize::new(0);

// SAFETY: each call is the system allocator's, with the caller's own arguments; only a
// counter is added
#[allow(unsafe_code)]
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        LIVE.fetch_add(l.size() as isize, Ordering::Relaxed);
        unsafe { System.alloc(l) }
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        LIVE.fetch_sub(l.size() as isize, Ordering::Relaxed);
        unsafe { System.dealloc(p, l) }
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, new: usize) -> *mut u8 {
        LIVE.fetch_add(new as isize - l.size() as isize, Ordering::Relaxed);
        unsafe { System.realloc(p, l, new) }
    }
}

#[global_allocator]
static A: Counting = Counting;

const FAST: usize = 3;
const SLOW: usize = 3;
const WRITERS: usize = 4;

fn env(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

/// Resident memory of this process (bytes): what the kernel counts, the allocator's free lists
/// included.
fn rss() -> u64 {
    let s = std::fs::read_to_string("/proc/self/statm").unwrap_or_default();
    s.split(' ')
        .nth(1)
        .and_then(|p| p.parse().ok())
        .unwrap_or(0)
        * 4096
}

/// One pass's worth of appends: each writer, a task of its own, fills its share of a segment on
/// the fast streams and adds small batches to each slow one.
async fn round(node: &Arc<LocalNode>, epoch: u64, seq: u64) {
    let per = env("LEADER0_SOAK_SLOW_BATCHES", 1);
    let fast = env("LEADER0_SOAK_FAST_BATCHES", 1);
    let fast_bytes = env("LEADER0_SOAK_FAST_BYTES", 5_000) as usize;
    let mut tasks = tokio::task::JoinSet::new();
    for w in 0..WRITERS {
        let node = node.clone();
        tasks.spawn(async move {
            let log = |stream: String| LogId {
                stream,
                writer: format!("feed-producers-binance-futures-{w:04x}"),
                epoch,
            };
            for s in 0..FAST {
                let l = log(format!("trade_size.v1.binance-futures.{s}"));
                for i in 0..fast {
                    let at = seq * fast + i;
                    let b = Batch::encode(&l, at, &[(at, &vec![1u8; fast_bytes][..])]).unwrap();
                    assert!(node.append(1, b).await.is_success());
                }
            }
            for s in 0..SLOW {
                let l = log(format!("slow.v1.binance-futures.{s}"));
                for i in 0..per {
                    let at = seq * per + i;
                    let b = Batch::encode(&l, at, &[(at, &[2u8; 100][..])]).unwrap();
                    assert!(node.append(1, b).await.is_success());
                }
            }
        });
    }
    while let Some(r) = tasks.join_next().await {
        r.unwrap();
    }
}

/// Heap bytes per writer log that holds nothing any more (requested sizes): its two names,
/// twice (the log and the index of logs by name), its frontier, and its share of the maps'
/// spare capacity. 830 to 970 B measured; 1,501 B while such a log kept the room of the ranges
/// it once had in 32 segments (at 74 segments: 3 KB more). A retained batch costs nothing here.
const BUDGET: f64 = 1024.0;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_capped_log_under_writer_churn_holds_its_writer_logs_and_index_flat() {
    let dir = tempfile::tempdir().unwrap();
    let passes = env("LEADER0_SOAK_PASSES", 480);
    // a writer restarts (a new epoch: new writer logs on every stream) every so many passes:
    // a pass fills about a segment, so a log's batches are in that many segments by then
    let restart = env("LEADER0_SOAK_RESTART", 32);
    let keep = env("LEADER0_SOAK_SLOW_BYTES", 64 << 10);
    let segment = env("LEADER0_SOAK_SEGMENT", 64 << 10);
    let slow: serde_json::Map<String, serde_json::Value> = (0..SLOW)
        .map(|s| {
            // a retention of its own, kept through the node cap: the cleaner copies it forward
            let c = serde_json::json!({"retention_bytes": keep});
            (format!("slow.v1.binance-futures.{s}"), c)
        })
        .collect();
    let cfg: NodeConfig = serde_json::from_value(serde_json::json!({
        "id": 0,
        "domain": "a",
        "data_dir": dir.path(),
        "token": "tok",
        "listen_tcp": null,
        "peers": [],
        "target_copies": 1,
        "segment_size": segment,
        "retention_bytes": env("LEADER0_SOAK_CAP_SEGMENTS", 64) * segment,
        "retention_interval_ms": 3_600_000,
        "dedup_window_ms": 1000,
        "tail_cache_bytes": 0,
        "summary_cache_bytes": 1 << 16,
        "streams": slow,
    }))
    .unwrap();
    let node = LocalNode::open(cfg).await.unwrap();
    let mut samples = vec![];
    let (trim, mut trim_ns) = (env("LEADER0_SOAK_TRIM", 0) == 1, 0u128);
    for pass in 0..passes {
        let (epoch, seq) = match restart {
            0 => (1_700_000_000_000, pass),
            n => (1_700_000_000_000 + pass / n, pass % n),
        };
        round(&node, epoch, seq).await;
        node.apply_retention().await.unwrap();
        if trim {
            let t = std::time::Instant::now();
            // SAFETY: glibc's own call; it takes each arena's lock itself
            #[allow(unsafe_code)]
            unsafe {
                libc::malloc_trim(0)
            };
            trim_ns += t.elapsed().as_nanos();
        }
        if (pass + 1) % (passes / 6).max(1) == 0 {
            let (live, st) = (LIVE.load(Ordering::Relaxed), node.store.index_stats());
            let (batches, _, bytes) = node.store.totals();
            eprintln!(
                "pass {:5}: heap {:8} B, rss {:4} MiB, retained {batches} batches {bytes} B, {st:?}",
                pass + 1,
                live,
                rss() >> 20
            );
            if trim {
                eprintln!(
                    "  malloc_trim: {} us a pass",
                    trim_ns / 1000 / (pass as u128 + 1)
                );
            }
            samples.push((live, st));
        }
    }
    // the log was at its cap from the second sample on: what it retains is the same since
    let (early, late) = (samples[1], samples[samples.len() - 1]);
    let per_segment = |s: &leader0_node::store::IndexStats| s.log_segments + s.stream_segments;
    assert!(
        per_segment(&late.1) <= 2 * per_segment(&early.1),
        "the entries per segment grew with history: {:?}, then {:?}",
        early.1,
        late.1
    );
    assert_eq!(late.1.dead, 0, "what the log dropped is still listed");
    // (the logs begun since the second sample: each restart begins one per writer and stream)
    let at = |i: usize| (i as u64 + 1) * (passes / 6).max(1);
    let restarts = match restart {
        0 => 0,
        n => at(samples.len() - 1) / n - at(1) / n,
    };
    let logs = (restarts * (WRITERS * (FAST + SLOW)) as u64).max(1);
    // (those of the last few starts still hold batches: a fast stream's span the cap's segments)
    assert!(
        restart == 0 || late.1.logs <= 4 * (WRITERS * (FAST + SLOW)) as u64,
        "writer logs in RAM grew with the producers' restarts: {} early, {} late, {logs} begun",
        early.1.logs,
        late.1.logs
    );
    let per = (late.0 - early.0) as f64 / logs as f64;
    eprintln!("heap per writer log begun: {per:.0} B over {logs} logs");
    assert!(
        per <= BUDGET,
        "{per:.0} B of heap for each of {logs} writer logs begun, over the {BUDGET} B budget"
    );
}
