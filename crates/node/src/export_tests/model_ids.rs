use crate::export_host::short_logs;
use crate::node::{LocalNode, NodeConfig, StreamConfig};
use crate::proto::{Batch, LogId};
use crate::summary::Db;
use crate::test_util::Buf;
use leader0_export::export::ids::*;
use leader0_export::export::*;
use proptest::prelude::*;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;
use std::time::Duration;

fn log(writer: &str) -> LogId {
    LogId {
        stream: "s".into(),
        writer: writer.into(),
        epoch: 1,
    }
}

fn cfg(data: &std::path::Path, table: &std::path::Path, format: &str) -> NodeConfig {
    let mut c = NodeConfig::single(0, "a", data.into(), "tok".into());
    c.tail_cache_bytes = 0; // (every read is the disk's)
    let x = serde_json::json!({
        "url": format!("file://{}", table.display()),
        "format": format,
        "max_delay_ms": 0,
        "dedup_window_ms": 60_000,
    });
    c.export = Some(serde_json::from_value(x).unwrap());
    let class = StreamConfig {
        export: true,
        ..Default::default()
    };
    c.streams.insert("s".into(), class);
    c
}

async fn append(node: &Arc<LocalNode>, writer: &str, key: &[u8]) {
    let b = Batch::encode_keyed(&log(writer), 0, &[(1, key, b"{}")]).unwrap();
    assert!(node.append(1, b).await.is_success());
}

fn no_data(dir: &std::path::Path) -> usize {
    let mut n = 0;
    for e in std::fs::read_dir(dir).unwrap() {
        let p = e.unwrap().path();
        if p.is_dir() {
            n += no_data(&p);
        } else if p.extension().is_some_and(|x| x == "parquet") {
            std::fs::remove_file(p).unwrap();
            n += 1;
        }
    }
    n
}

/// Why: a restarted node holds the ids it exported from its own disk: with the table's data
/// files gone from the store, the restart exports on and still skips the copy of an id
/// (rebuilt from the files, each pass failed on the first it could not read).
async fn no_file_is_read(format: &str) {
    let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let c = cfg(data.path(), table.path(), format);
    let node = LocalNode::open(c.clone()).await.unwrap();
    append(&node, "a", b"k").await;
    node.export_pass_at(crate::store::now_ms()).await.unwrap();
    node.shutdown().await;
    drop(node);
    assert_eq!(no_data(table.path()), 1);
    let node = LocalNode::open(c).await.unwrap();
    append(&node, "b", b"k").await;
    append(&node, "c", b"new").await;
    node.export_pass_at(crate::store::now_ms()).await.unwrap();
    let x = node.exporter.as_ref().unwrap();
    assert_eq!(x.stats.late_copies.load(Relaxed), 1);
    assert_eq!(x.stats.rows.load(Relaxed), 1);
}

async fn copies(node: &LocalNode, want: u64) {
    node.export_pass_at(crate::store::now_ms()).await.unwrap();
    let x = node.exporter.as_ref().unwrap();
    assert_eq!(x.stats.late_copies.load(Relaxed), want);
}

/// Why: the list lost with the disk, or never written (a table of a release before it), the
/// ids are the node's log's, which its peers fill again; and what the log gave is on the
/// list then (the model's `ids_whole`: the next start no longer reads it there).
#[tokio::test]
async fn the_list_lost_the_ids_are_the_logs_and_listed_again() {
    let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let c = cfg(data.path(), table.path(), "delta");
    let node = LocalNode::open(c.clone()).await.unwrap();
    append(&node, "a", b"k").await;
    append(&node, "n", b"").await;
    copies(&node, 0).await;
    let was = node.store.db().export_ids("_").unwrap();
    assert_eq!(
        (was.0.len(), was.1.len()),
        (1, 2),
        "a keyless event has no id"
    );
    node.shutdown().await;
    forget(node.store.db());
    drop(node);
    let node = LocalNode::open(c).await.unwrap();
    append(&node, "b", b"k").await;
    let (said, _on) = logs();
    copies(&node, 1).await;
    let said = said.text();
    assert!(!said.contains(GONE) && !said.contains(BEGINS), "{said}");
    let (ids, marks) = node.store.db().export_ids("_").unwrap();
    assert_eq!(ids, was.0);
    assert_eq!(marks.get(&log("a")), Some(&1));
}

fn forget(db: &Db) {
    let tx = db.write().unwrap();
    tx.open_table(IDS).unwrap().retain(|_, _| false).unwrap();
    tx.open_table(MARKS).unwrap().retain(|_, _| false).unwrap();
    tx.commit().unwrap();
}

/// Why (the model's `wait_fill`): a cluster's node whose disk was wiped exports nothing
/// until its peers filled its logs, or it would take a copy of what the table holds for new.
#[tokio::test]
async fn a_wiped_node_waits_for_its_logs() {
    let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let node = LocalNode::open(cfg(data.path(), table.path(), "delta"));
    let node = node.await.unwrap();
    append(&node, "a", b"k").await;
    copies(&node, 0).await;
    node.shutdown().await;
    let wiped = tempfile::tempdir().unwrap();
    let node = LocalNode::open(cfg(wiped.path(), table.path(), "delta"));
    let node = node.await.unwrap();
    let x = node.exporter.as_ref().unwrap();
    let full = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let f = full.clone();
    _ = x.filled.set(Box::new(move || f.load(Relaxed)));
    append(&node, "b", b"k").await;
    copies(&node, 0).await;
    assert_eq!(x.stats.rows.load(Relaxed), 0, "it waits");
    // (its peers have not filled log a: the list says so, not that it is whole)
    assert_eq!(
        node.store.db().export_ids("_").unwrap().1.get(&log("a")),
        None
    );
    // (a peer's repair: the log it holds)
    append(&node, "a", b"k").await;
    full.store(true, Relaxed);
    copies(&node, 1).await;
    assert_eq!(x.stats.rows.load(Relaxed), 0);
}

/// Why: a compacted stream has no dedup window, so none of its puts waits for the ids of a
/// log its node does not hold yet.
#[tokio::test]
async fn a_wiped_node_waits_for_no_log_of_a_compacted_stream() {
    let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let wiped = tempfile::tempdir().unwrap();
    for (dir, writer) in [(&data, "a"), (&wiped, "b")] {
        let mut c = cfg(dir.path(), table.path(), "delta");
        c.streams.get_mut("s").unwrap().compacted = true;
        let node = LocalNode::open(c).await.unwrap();
        let x = node.exporter.as_ref().unwrap();
        _ = x.filled.set(Box::new(|| false));
        append(&node, writer, b"k").await;
        copies(&node, 0).await;
        assert_eq!(x.stats.rows.load(Relaxed), 1, "{writer}");
        node.shutdown().await;
    }
}

/// What this thread's node logs from here on.
fn logs() -> (Buf, tracing::subscriber::DefaultGuard) {
    let buf = Buf::default();
    let sub = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(buf.clone());
    (buf, tracing::subscriber::set_default(sub.finish()))
}
const GONE: &str = "logs in the table that no node holds";
const BEGINS: &str = "within the dedup window";

fn state_known(x: &Exporter, id: &LogId) -> impl Future<Output = Option<u64>> {
    let id = app_id(id);
    async move { x.state.lock().await["_"].known.get(&id).copied() }
}

/// Why (review of this change): a node with the table loaded reads a stream on from another
/// node's watermark (a takeover): the ids below it are its logs' to give, before it reads,
/// and its list is whole then, so a later start holds them too.
#[tokio::test]
async fn a_loaded_table_takes_over_a_stream_with_its_ids() {
    let table = tempfile::tempdir().unwrap();
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let a = LocalNode::open(cfg(da.path(), table.path(), "delta"));
    let a = a.await.unwrap();
    let c = cfg(db.path(), table.path(), "delta");
    let b = LocalNode::open(c.clone()).await.unwrap();
    // (b loads the table; then a exports its log, which b holds as a replica would)
    copies(&b, 0).await;
    append(&a, "a", b"k").await;
    copies(&a, 0).await;
    {
        let x = b.exporter.as_ref().unwrap();
        let mut states = x.state.lock().await;
        x.catch_up(states.get_mut("_").unwrap(), true)
            .await
            .unwrap();
    }
    append(&b, "a", b"k").await;
    append(&b, "b", b"k").await;
    copies(&b, 1).await;
    assert_eq!(
        state_known(b.exporter.as_ref().unwrap(), &log("a")).await,
        Some(1)
    );
    b.shutdown().await;
    drop(b);
    let b = LocalNode::open(c).await.unwrap();
    append(&b, "c", b"k").await;
    // (the pass before wrote no row, so no commit: log b's copy is read again)
    copies(&b, 2).await;
}

/// Why (review of this change): a log this node does not hold, and no peer will bring, does
/// not stop its stream, now or at a later start with a peer down: there is nothing more of
/// it to hold, and the list says so.
#[tokio::test]
async fn a_log_no_node_holds_is_given_up_once() {
    let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let node = LocalNode::open(cfg(data.path(), table.path(), "delta"));
    let node = node.await.unwrap();
    append(&node, "a", b"k").await;
    copies(&node, 0).await;
    node.shutdown().await;
    let wiped = tempfile::tempdir().unwrap();
    let node = LocalNode::open(cfg(wiped.path(), table.path(), "delta"));
    let node = node.await.unwrap();
    append(&node, "b", b"new").await;
    let (said, _on) = logs();
    copies(&node, 0).await;
    assert!(said.text().contains(&format!("has 1 {GONE}")));
    let x = node.exporter.as_ref().unwrap();
    assert_eq!(x.stats.rows.load(Relaxed), 1);
    let (_, marks) = node.store.db().export_ids("_").unwrap();
    assert_eq!(
        (marks.get(&log("a")), marks.get(&log("b"))),
        (Some(&1), Some(&1))
    );
}

/// Why: a log lost whose events are all a window old costs no id: the operator is not told
/// of copies that cannot come.
#[tokio::test]
async fn a_lost_log_older_than_the_window_is_not_said() {
    let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let node = LocalNode::open(cfg(data.path(), table.path(), "delta"));
    let node = node.await.unwrap();
    append(&node, "a", b"k").await;
    copies(&node, 0).await;
    let accept = node.store.db().export_ids("_").unwrap().0[0].accept;
    node.shutdown().await;
    for (later, told) in [(59_999, true), (60_000, false), (90_000, false)] {
        let wiped = tempfile::tempdir().unwrap();
        let node = LocalNode::open(cfg(wiped.path(), table.path(), "delta"));
        let node = node.await.unwrap();
        append(&node, "a2", b"").await;
        let (said, _on) = logs();
        // (its rows wait: the table's newest stays log a's)
        node.exporter.as_ref().unwrap().faults.lock().fail_commit = true;
        _ = node.export_pass_at(accept + later).await;
        assert_eq!(said.text().contains(GONE), told, "{later}");
        node.shutdown().await;
    }
}

/// A node on an empty disk, over the table that `log` a's events `from` and on are in, its
/// peers having filled it with what they hold: the log from there.
async fn replaced(from: u64) -> (Vec<tempfile::TempDir>, Arc<LocalNode>) {
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let node = LocalNode::open(cfg(dirs[0].path(), dirs[2].path(), "delta"));
    let node = node.await.unwrap();
    let held = Batch::encode_keyed(&log("a"), from, &[(1, b"k", b"{}")]).unwrap();
    for seq in 0..from {
        let b = Batch::encode_keyed(&log("a"), seq, &[(1, b"", b"{}")]).unwrap();
        assert!(node.append(1, b).await.is_success());
    }
    assert!(node.append(1, held.clone()).await.is_success());
    copies(&node, 0).await;
    node.shutdown().await;
    let node = LocalNode::open(cfg(dirs[1].path(), dirs[2].path(), "delta"));
    let node = node.await.unwrap();
    assert!(node.append(1, held).await.is_success());
    (dirs, node)
}

/// Why (third review): a stream given up after `FILL_WAIT` stays so when a pass fails and
/// the table is read again: a store that fails now and then does not stop it for good. It
/// is waited for however long the passes are apart.
#[tokio::test]
async fn a_stream_given_up_is_not_waited_for_after_a_failed_pass() {
    let (_dirs, node) = replaced(1).await;
    let x = node.exporter.as_ref().unwrap();
    _ = x.filled.set(Box::new(|| false));
    let rows = || x.stats.rows.load(Relaxed);
    append(&node, "b", b"one").await;
    copies(&node, 0).await;
    assert_eq!(rows(), 0, "it waits");
    // (a pass 11 minutes later is the next)
    let ago = crate::clock::now() - FILL_WAIT - Duration::from_secs(60);
    *x.waiting.lock().get_mut("s").unwrap() = ago;
    x.faults.lock().fail_commit = true;
    assert!(node.export_pass_at(crate::store::now_ms()).await.is_err());
    copies(&node, 0).await;
    append(&node, "c", b"two").await;
    copies(&node, 0).await;
    assert!(x.waiting.lock().is_empty() && !x.lost.lock().is_empty());
    assert_eq!(
        x.state.lock().await["_"].table.as_ref().unwrap().txns.len(),
        3
    );
}

/// Why (fourth review): a stream is given up because of what its peers may still hold, not of
/// what this node does: every id on its disk is held then, past a hole or a start not known
/// to be gone; and the list does not say the log is whole.
#[tokio::test]
async fn a_stream_given_up_has_every_id_held_here() {
    // (given up at the first pass that sees it: an earlier one's reading does not help)
    for (from, hole) in [(5, false), (3, true)] {
        let (_dirs, node) = replaced(from).await;
        let x = node.exporter.as_ref().unwrap();
        _ = x.filled.set(Box::new(move || hole));
        if hole {
            append(&node, "a", b"").await; // (0 of it, and 3: a hole between)
        }
        append(&node, "b", b"k").await;
        let ago = crate::clock::now() - FILL_WAIT;
        x.waiting.lock().insert("s".into(), ago);
        copies(&node, 1).await;
        assert_eq!(x.stats.rows.load(Relaxed), 0);
        let (_, marks) = node.store.db().export_ids("_").unwrap();
        assert!(marks.get(&log("a")).is_none_or(|&m| m <= 1), "{marks:?}");
    }
}

async fn append_at(node: &Arc<LocalNode>, writer: &str, seq: u64, key: &[u8]) {
    let b = Batch::encode_keyed(&log(writer), seq, &[(1, key, b"{}")]).unwrap();
    assert!(node.append(1, b).await.is_success());
}

/// Exports log a's events of `keys`; then a node on an empty disk, which its peers filled
/// with those of `held`, in that order.
async fn refilled(keys: &[&[u8]], held: &[u64]) -> (Vec<tempfile::TempDir>, Arc<LocalNode>) {
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let node = LocalNode::open(cfg(dirs[0].path(), dirs[2].path(), "delta"));
    let node = node.await.unwrap();
    for (seq, key) in keys.iter().enumerate() {
        append_at(&node, "a", seq as u64, key).await;
    }
    copies(&node, 0).await;
    node.shutdown().await;
    let node = LocalNode::open(cfg(dirs[1].path(), dirs[2].path(), "delta"));
    let node = node.await.unwrap();
    for &seq in held {
        append_at(&node, "a", seq, keys[seq as usize]).await;
        // (a millisecond each: of two of the same one, retention takes the lower first)
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    (dirs, node)
}

/// Why: a log longer than one read is read to its end, and past a hole only once its stream
/// is given up: then to its end too.
#[tokio::test]
async fn a_log_longer_than_one_read_is_read_to_its_end() {
    let keys: [&[u8]; 5] = [b"k0", b"k1", b"k2", b"k3", b"k4"];
    let (_dirs, node) = refilled(&keys, &[0, 1, 2, 3, 4]).await;
    let x = node.exporter.as_ref().unwrap();
    _ = x.filled.set(Box::new(|| true));
    append(&node, "b", b"k4").await;
    copies(&node, 1).await;
    assert_eq!(state_known(x, &log("a")).await, Some(5));

    let (_dirs, node) = refilled(&keys, &[0, 1, 3, 4]).await;
    let x = node.exporter.as_ref().unwrap();
    _ = x.filled.set(Box::new(|| true));
    append(&node, "b", b"k4").await;
    copies(&node, 0).await;
    assert_eq!(x.stats.rows.load(Relaxed), 0, "it waits");
    let ago = crate::clock::now() - FILL_WAIT;
    x.waiting.lock().insert("s".into(), ago);
    copies(&node, 1).await;
    assert_eq!(x.stats.rows.load(Relaxed), 0);
    assert_eq!(state_known(x, &log("a")).await, Some(2), "to the hole");
}

/// Why: a range retention took between batches this node holds (a peer brought them out of
/// their order) is no hole: no peer is waited for to bring it.
#[tokio::test]
async fn a_range_retention_took_is_no_hole() {
    let (_dirs, node) = refilled(&[b"k0", b"k1", b"k2"], &[1, 0, 2]).await;
    let x = node.exporter.as_ref().unwrap();
    _ = x.filled.set(Box::new(|| true));
    let now = crate::store::now_ms();
    let trim = |max: u64| node.store.trim_stream("s", Some(max), None, now);
    assert_eq!((0..5000).rev().map(trim).find(|&n| n > 0), Some(1));
    assert_eq!(node.store.past_gone(&log("a"), 1), 2);
    append(&node, "b", b"k2").await;
    copies(&node, 1).await;
    assert_eq!(state_known(x, &log("a")).await, Some(3));
}

/// Why: what a log lacks is waited for only where a peer may hold it.
#[test]
fn a_log_is_short_of_what_a_peer_may_bring() {
    let all = [None, Some(false), Some(true)];
    // (known, first, contiguous; when it is short)
    for (known, first, contiguous, want) in [
        // its start is not here: retention's, once every peer was followed
        (0, 5, 0, [false, true, false]),
        // a hole after the start this node holds
        (0, 5, 1, [true; 3]),
        (0, 5, 4, [true; 3]),
        // nothing is missing below the first
        (0, 5, 5, [false; 3]),
        (0, 5, 9, [false; 3]),
        (0, 0, 0, [false; 3]),
        // the ids of what is missing are held
        (5, 5, 0, [false; 3]),
        (5, 5, 1, [false; 3]),
        (6, 5, 1, [false; 3]),
    ] {
        let got = all.map(|f| short(known, first, contiguous, f));
        assert_eq!(got, want, "{known} {first} {contiguous}");
    }
}

/// Why: only the logs of the streams asked for, past the ids held of them and not given up,
/// are filled.
#[test]
fn a_log_is_behind_only_past_its_ids() {
    let mut st = State::<crate::export::NoExt>::default();
    let mut t = crate::export::Table::default();
    let other = LogId {
        stream: "r".into(),
        ..log("a")
    };
    for (l, mark, known) in [
        (log("whole"), 5, Some(5)),
        (log("ahead"), 5, Some(4)),
        (log("new"), 5, None),
        (log("empty"), 0, None),
        (log("lost"), 5, None),
        (other, 5, None),
    ] {
        t.txns.insert(app_id(&l), mark);
        known.map(|k| st.known.insert(app_id(&l), k));
    }
    st.table = Some(t);
    let lost = |id: &str| id == app_id(&log("lost"));
    let mut got = st.behind(&["s".to_string()].into(), lost);
    got.values_mut().for_each(|v| v.sort());
    let want = vec![(log("ahead"), 5), (log("new"), 5)];
    assert_eq!(got, [("s".to_string(), want)].into());
}

/// Why: a stream's wait is counted from when it began to wait: over passes that do not read
/// it too, and anew once its logs were whole.
#[tokio::test]
async fn a_wait_ends_when_its_logs_are_whole() {
    let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let node = LocalNode::open(cfg(data.path(), table.path(), "delta"));
    let node = node.await.unwrap();
    let x = node.exporter.as_ref().unwrap();
    for s in ["s", "r"] {
        x.waiting.lock().insert(s.into(), crate::clock::now());
    }
    append(&node, "a", b"k").await;
    copies(&node, 0).await;
    assert_eq!(x.waiting.lock().keys().collect::<Vec<_>>(), ["r"]);
}

/// Why: a stream deleted and written again is listed as any: its new log is at the floor.
#[tokio::test]
async fn a_stream_written_again_after_its_delete_is_listed() {
    let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let node = LocalNode::open(cfg(data.path(), table.path(), "delta"));
    let node = node.await.unwrap();
    append(&node, "a", b"k").await;
    copies(&node, 0).await;
    node.delete_stream("s").await.unwrap();
    let again = LogId {
        epoch: node.store.floor("s"),
        ..log("a")
    };
    assert!(again.epoch > 1);
    let b = Batch::encode_keyed(&again, 0, &[(1, b"k", b"{}")]).unwrap();
    assert!(node.append(1, b).await.is_success());
    copies(&node, 0).await;
    let (ids, marks) = node.store.db().export_ids("_").unwrap();
    assert_eq!(ids.iter().map(|i| &i.log).collect::<Vec<_>>(), [&again]);
    assert_eq!(marks, [(again.clone(), 1)].into());
    // (the next look for deleted logs, after a delete or a start, leaves it there)
    let x = node.exporter.as_ref().unwrap();
    x.purge.store(true, Relaxed);
    copies(&node, 0).await;
    assert!(!x.purge.load(Relaxed));
    let (ids, marks) = node.store.db().export_ids("_").unwrap();
    assert_eq!(ids.len(), 1);
    assert_eq!(marks, [(again, 1)].into());
}

/// Why: a restart takes the ids from the node's list: with its disk whole, a log that
/// retention took within the window costs no copy.
#[tokio::test]
async fn a_restart_holds_the_ids_of_a_log_that_is_gone() {
    let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let c = cfg(data.path(), table.path(), "delta");
    let node = LocalNode::open(c.clone()).await.unwrap();
    append(&node, "a", b"k").await;
    copies(&node, 0).await;
    node.shutdown().await;
    drop(node);
    let node = LocalNode::open(c).await.unwrap();
    let now = crate::store::now_ms();
    assert_eq!(node.store.trim_stream("s", Some(0), None, now), 1);
    append(&node, "b", b"k").await;
    copies(&node, 1).await;
}

/// Why: the list holds a window, no more: an id a window before a sweep goes with the next
/// commit, one a millisecond newer stays.
#[tokio::test]
async fn an_id_leaves_the_list_a_window_after_it() {
    for (later, held) in [(59_999, true), (60_000, false)] {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let node = LocalNode::open(cfg(data.path(), table.path(), "delta"));
        let node = node.await.unwrap();
        append(&node, "a", b"k").await;
        copies(&node, 0).await;
        let list = || node.store.db().export_ids("_").unwrap().0;
        let at = list()[0].accept + later;
        for w in ["b", "c"] {
            append(&node, w, w.as_bytes()).await;
            node.export_pass_at(at).await.unwrap();
        }
        assert_eq!(list().iter().any(|i| i.key == b"k"), held, "{later}");
    }
}

/// Why: a node alone has no peer to bring what it lost: it reads on at once, and says once
/// that the ids are gone. The ids of many streams are listed in more than one commit.
#[tokio::test]
async fn a_node_alone_reads_on_without_what_it_lost() {
    let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let mut c = cfg(data.path(), table.path(), "delta");
    c.streams.insert("r".into(), c.streams["s"].clone());
    let node = LocalNode::open(c.clone()).await.unwrap();
    let keys: Vec<Vec<u8>> = (0..CHUNK as u8).map(|k| vec![k]).collect();
    let many: Vec<_> = keys.iter().map(|k| (1, &k[..], &b"{}"[..])).collect();
    let from = |stream: &str| LogId {
        stream: stream.into(),
        ..log("a")
    };
    let batches = ["r", "s"].map(|s| Batch::encode_keyed(&from(s), 0, &many).unwrap());
    let tail = Batch::encode_keyed(&log("a"), CHUNK as u64, &[(1, b"tail", b"{}")]).unwrap();
    for b in batches.iter().chain([&tail]) {
        assert!(node.append(1, b.clone()).await.is_success());
    }
    copies(&node, 0).await;
    node.shutdown().await;
    let wiped = tempfile::tempdir().unwrap();
    c.data_dir = wiped.path().into();
    let node = LocalNode::open(c).await.unwrap();
    for b in &batches {
        assert!(node.append(1, b.clone()).await.is_success());
    }
    append(&node, "b", &keys[0]).await;
    put(&node, "r", "b", &keys[1]).await;
    let (said, _on) = logs();
    copies(&node, 2).await;
    assert!(said.text().contains(&format!("has 1 {GONE}")));
    let (ids, marks) = node.store.db().export_ids("_").unwrap();
    assert_eq!(ids.len(), 2 * CHUNK);
    assert_eq!(marks.get(&log("a")), Some(&(CHUNK as u64 + 1)), "for good");
}

/// Why: a record damaged on the disk below the watermark does not stop a node alone, which
/// has no peer to repair it from; the log is not said to be whole, and is looked at again.
#[tokio::test]
async fn a_batch_that_does_not_read_is_not_said_whole() {
    use std::os::unix::fs::FileExt;
    let (dirs, node) = replaced(0).await;
    let held = Batch::encode_keyed(&log("a"), 0, &[(1, b"k", b"{}")]).unwrap();
    let hit = (std::fs::read_dir(dirs[1].path().join("log")).unwrap())
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|x| x == "log"))
        .find_map(|p| {
            let b = std::fs::read(&p).unwrap();
            let at = b.windows(held.len()).position(|w| w == &held[..])?;
            Some((p, (at + held.len() - 1) as u64, b[at + held.len() - 1]))
        });
    let (p, at, was) = hit.expect("the batch on the disk");
    let f = std::fs::File::options().write(true).open(p).unwrap();
    f.write_all_at(&[was ^ 0x20], at).unwrap();
    append(&node, "b", b"new").await;
    copies(&node, 0).await;
    let x = node.exporter.as_ref().unwrap();
    assert_eq!(x.stats.rows.load(Relaxed), 1);
    assert!(x.lost.lock().contains_key(&app_id(&log("a"))));
    let (_, marks) = node.store.db().export_ids("_").unwrap();
    assert_eq!(marks.get(&log("a")).copied().unwrap_or(0), 0);
}

/// Why (fourth review): a log given up is looked at again: once its peers brought it, the
/// ids of it are held, and the list says it is whole.
#[tokio::test]
async fn a_log_given_up_is_looked_at_again() {
    let (dirs, node) = replaced(1).await;
    node.shutdown().await;
    drop(node);
    let dir = tempfile::tempdir().unwrap();
    let node = LocalNode::open(cfg(dir.path(), dirs[2].path(), "delta"));
    let node = node.await.unwrap();
    let x = node.exporter.as_ref().unwrap();
    _ = x.filled.set(Box::new(|| false));
    append(&node, "b", b"new").await;
    copies(&node, 0).await;
    let ago = crate::clock::now() - FILL_WAIT;
    *x.waiting.lock().get_mut("s").unwrap() = ago;
    copies(&node, 0).await;
    assert_eq!(x.stats.rows.load(Relaxed), 1, "it is given up");
    append(&node, "e", b"early").await;
    copies(&node, 0).await;
    let a = app_id(&log("a"));
    assert_eq!(x.lost.lock()[&a].1, FILL_WAIT, "not looked at before");
    // (looked at again, and not there yet: twice as long till the next)
    let again = |x: &Exporter| {
        for at in x.lost.lock().values_mut() {
            at.0 -= at.1;
        }
    };
    again(x);
    append(&node, "d", b"more").await;
    copies(&node, 0).await;
    assert_eq!(x.lost.lock()[&app_id(&log("a"))].1, FILL_WAIT * 2);
    // (its peer is back)
    append(&node, "a", b"").await;
    let held = Batch::encode_keyed(&log("a"), 1, &[(1, b"k", b"{}")]).unwrap();
    assert!(node.append(1, held).await.is_success());
    again(x);
    append(&node, "c", b"k").await;
    copies(&node, 1).await;
    assert!(x.lost.lock().is_empty());
    let (_, marks) = node.store.db().export_ids("_").unwrap();
    assert_eq!(marks.get(&log("a")), Some(&2));
}

/// Why (third review): a long-lived writer's log begins past 0 on every node, retention
/// having taken its start: a replaced node holds it from there, a gap below for good, and
/// reads its ids all the same; while its peers may still bring the start, it waits.
#[tokio::test]
async fn a_replaced_node_reads_a_log_whose_start_is_gone() {
    let (_dirs, node) = replaced(5).await;
    let x = node.exporter.as_ref().unwrap();
    let full = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let f = full.clone();
    _ = x.filled.set(Box::new(move || f.load(Relaxed)));
    append(&node, "b", b"k").await;
    copies(&node, 0).await;
    assert_eq!(x.stats.rows.load(Relaxed), 0, "it waits");
    full.store(true, Relaxed);
    let (said, _on) = logs();
    copies(&node, 1).await;
    assert!(said.text().contains(BEGINS), "{}", said.text());
    assert_eq!(x.stats.rows.load(Relaxed), 0);
    let (_, marks) = node.store.db().export_ids("_").unwrap();
    assert_eq!(marks.get(&log("a")), Some(&6));
}

/// Why (second review): a takeover may be ahead of this replica's repair: a log short of the
/// table's watermark waits for the rest though every peer was followed once.
#[tokio::test]
async fn a_replica_short_of_the_watermark_waits_for_the_rest() {
    let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let node = LocalNode::open(cfg(data.path(), table.path(), "delta"));
    let node = node.await.unwrap();
    let next = Batch::encode_keyed(&log("a"), 1, &[(1, b"k", b"{}")]).unwrap();
    append(&node, "a", b"first").await;
    assert!(node.append(1, next.clone()).await.is_success());
    copies(&node, 0).await;
    node.shutdown().await;
    let wiped = tempfile::tempdir().unwrap();
    let node = LocalNode::open(cfg(wiped.path(), table.path(), "delta"));
    let node = node.await.unwrap();
    let x = node.exporter.as_ref().unwrap();
    _ = x.filled.set(Box::new(|| true));
    append(&node, "a", b"first").await;
    append(&node, "b", b"k").await;
    copies(&node, 0).await;
    assert_eq!(x.stats.rows.load(Relaxed), 0, "it waits");
    assert!(node.append(1, next).await.is_success());
    copies(&node, 1).await;
    assert_eq!(x.stats.rows.load(Relaxed), 0);
}

/// Why (review of this change): a deleted stream's keys and names leave the node's database
/// with the next pass, though nothing more is exported.
#[tokio::test]
async fn a_deleted_stream_leaves_the_list_of_a_delta_table() {
    a_deleted_stream_leaves_the_list("delta").await;
}
#[tokio::test]
async fn a_deleted_stream_leaves_the_list_of_an_iceberg_table() {
    a_deleted_stream_leaves_the_list("iceberg").await;
}
async fn a_deleted_stream_leaves_the_list(format: &str) {
    let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let node = LocalNode::open(cfg(data.path(), table.path(), format));
    let node = node.await.unwrap();
    append(&node, "a", b"k").await;
    copies(&node, 0).await;
    assert_eq!(node.store.db().export_ids("_").unwrap().0.len(), 1);
    let x = node.exporter.as_ref().unwrap();
    let route = |_: &str| Some(("_".to_string(), false));
    assert!(x.route.set(Box::new(route)).is_ok());
    node.delete_stream("s").await.unwrap();
    copies(&node, 0).await;
    let (ids, marks) = node.store.db().export_ids("_").unwrap();
    assert!(ids.is_empty() && marks.is_empty(), "{ids:?} {marks:?}");
    // (its files went: a scope deleted with no delete here is looked for at the next pass)
    assert!(x.purge.load(Relaxed));
}

/// A copy of `id`'s log on `node`, as a peer's repair brings it.
async fn put(node: &Arc<LocalNode>, stream: &str, writer: &str, key: &[u8]) {
    let id = LogId {
        stream: stream.into(),
        ..log(writer)
    };
    let b = Batch::encode_keyed(&id, 0, &[(1, key, b"{}")]).unwrap();
    assert!(node.append(1, b).await.is_success());
}

/// Why (second review): while a stream waits for one of its logs, the ids of the others are
/// held, however long it waits: nothing of it is read, so an unread copy may be as old.
#[tokio::test]
async fn a_waiting_stream_s_ids_are_not_swept() {
    let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let node = LocalNode::open(cfg(data.path(), table.path(), "delta"));
    let node = node.await.unwrap();
    append(&node, "a", b"k").await;
    append(&node, "b", b"other").await;
    copies(&node, 0).await;
    node.shutdown().await;
    let wiped = tempfile::tempdir().unwrap();
    let node = LocalNode::open(cfg(wiped.path(), table.path(), "delta"));
    let node = node.await.unwrap();
    let x = node.exporter.as_ref().unwrap();
    let full = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let f = full.clone();
    _ = x.filled.set(Box::new(move || f.load(Relaxed)));
    append(&node, "a", b"k").await;
    append(&node, "c", b"k").await;
    let later = crate::store::now_ms() + 120_000;
    node.export_pass_at(later).await.unwrap();
    append(&node, "b", b"other").await;
    full.store(true, Relaxed);
    copies(&node, 1).await;
    assert_eq!(x.stats.rows.load(Relaxed), 0);
}

/// Why (second review): a commit in the middle of a pass may learn of another node's (the
/// one that died): the streams read after it are filled again first.
async fn a_commit_in_a_pass_learns_of_a_gap(format: &str) {
    let table = tempfile::tempdir().unwrap();
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let conf = |d: &tempfile::TempDir| {
        let mut c = cfg(d.path(), table.path(), format);
        c.export.as_mut().unwrap().target_file_bytes = 1;
        c.streams.insert("r".into(), c.streams["s"].clone());
        c
    };
    let a = LocalNode::open(conf(&da)).await.unwrap();
    let b = LocalNode::open(conf(&db)).await.unwrap();
    copies(&b, 0).await;
    append(&a, "a", b"k").await;
    copies(&a, 0).await;
    put(&b, "r", "w", b"backlog").await;
    append(&b, "a", b"k").await;
    append(&b, "b", b"k").await;
    copies(&b, 1).await;
    let x = b.exporter.as_ref().unwrap();
    assert_eq!(x.stats.rows.load(Relaxed), 1);
}
#[tokio::test]
async fn a_commit_in_a_pass_learns_of_a_gap_in_delta() {
    a_commit_in_a_pass_learns_of_a_gap("delta").await;
}
#[tokio::test]
async fn a_commit_in_a_pass_learns_of_a_gap_in_iceberg() {
    a_commit_in_a_pass_learns_of_a_gap("iceberg").await;
}

/// Why (second review, N2's other shape): a stream another node exported for a while, and
/// read nothing of, comes back with an unread copy of an id this node swept meanwhile.
#[tokio::test]
async fn a_stream_back_from_another_node_has_its_ids() {
    let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let node = LocalNode::open(cfg(data.path(), table.path(), "delta"));
    let node = node.await.unwrap();
    let x = node.exporter.as_ref().unwrap();
    let ours = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let o = ours.clone();
    let route = move |_: &str| o.load(Relaxed).then(|| ("_".to_string(), false));
    assert!(x.route.set(Box::new(route)).is_ok());
    append(&node, "a", b"k").await;
    copies(&node, 0).await;
    ours.store(false, Relaxed);
    append(&node, "b", b"k").await;
    let later = crate::store::now_ms() + 120_000;
    node.export_pass_at(later).await.unwrap();
    ours.store(true, Relaxed);
    copies(&node, 1).await;
    assert_eq!(x.stats.rows.load(Relaxed), 1);
}

/// Why (second review): the rows of a stream deleted while they waited go with a commit,
/// which writes nothing of the stream's names back to the list.
#[tokio::test]
async fn a_stream_deleted_with_rows_waiting_leaves_the_list() {
    let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let mut c = cfg(data.path(), table.path(), "delta");
    c.export.as_mut().unwrap().max_delay_ms = 60_000;
    c.streams.insert("r".into(), c.streams["s"].clone());
    let node = LocalNode::open(c).await.unwrap();
    append(&node, "a", b"k").await;
    put(&node, "r", "w", b"k").await;
    copies(&node, 0).await;
    node.delete_stream("s").await.unwrap();
    let later = crate::store::now_ms() + 61_000;
    node.export_pass_at(later).await.unwrap();
    let (ids, marks) = node.store.db().export_ids("_").unwrap();
    assert_eq!((ids.len(), marks.len()), (1, 1), "{ids:?} {marks:?}");
    assert!(ids[0].log.stream == "r" && marks.keys().all(|l| l.stream == "r"));
}

/// Why (second review): a gap is read from a window before the newest row of its stream: a
/// row of another stream, exported while this one waited, says nothing of it.
#[test]
fn the_newest_row_is_the_stream_s_own() {
    let file = |topic: &str, at| crate::export::File {
        topic: topic.into(),
        size: 1,
        max_accept_ms: at,
        max_epoch: 1,
        min_epoch: 1,
    };
    let mut st = State::<crate::export::NoExt>::default();
    let mut t = crate::export::Table::default();
    for (i, (s, at)) in [("s", 5), ("s", 7), ("r", 900)].into_iter().enumerate() {
        t.files.insert(i.to_string(), file(s, at));
    }
    st.table = Some(t);
    let got = st.newest();
    assert_eq!(
        (got.get("s"), got.get("r"), got.get("x")),
        (Some(&7), Some(&900), None)
    );
}

/// Why: a list longer than one commit takes is whole, and so is what it lets go of.
#[test]
fn a_long_list_is_written_in_commits_and_read_back() {
    let db = Db::memory();
    let ids: Vec<Id> = (0..CHUNK as u64 * 2 + 1)
        .map(|seq| Id {
            accept: seq,
            log: log("a"),
            seq,
            key: vec![1],
        })
        .collect();
    db.set_export_ids("_", &ids, &[(log("a"), 7)], 0).unwrap();
    let got = db.export_ids("_").unwrap();
    assert_eq!((got.0, got.1.get(&log("a"))), (ids, Some(&7)));
    assert_eq!(db.export_logs().unwrap(), [log("a")].into());
    db.forget_export_ids(&[log("b")].into()).unwrap();
    assert_eq!(db.export_ids("_").unwrap().1.len(), 1);
    db.forget_export_ids(&[log("a")].into()).unwrap();
    assert_eq!(db.export_ids("_").unwrap(), (vec![], HashMap::new()));
}

/// Why: only a log kept for less than the window can lose an id's first copy, and the
/// operator is told of its stream, whichever limit is the shorter; the node still starts.
#[tokio::test]
async fn a_log_shorter_than_the_window_is_said() {
    let dir = std::path::Path::new("/d");
    let mut c = cfg(dir, dir, "delta");
    assert_eq!(short_logs(&c), None);
    c.streams.get_mut("s").unwrap().retention_ms = Some(60_000);
    assert_eq!(short_logs(&c), None);
    c.streams.get_mut("s").unwrap().retention_ms = Some(59_999);
    assert!(short_logs(&c).unwrap().contains("[\"s\"]"));
    c.streams.get_mut("s").unwrap().retention_ms = None;
    c.retention_ms = Some(1);
    assert!(short_logs(&c).is_some());
    c.streams.get_mut("s").unwrap().export = false;
    assert_eq!(short_logs(&c), None);
    c.streams.get_mut("s").unwrap().export = true;
    c.streams.get_mut("s").unwrap().compacted = true;
    assert_eq!(short_logs(&c), None, "no window, no copy");
    c.streams.get_mut("s").unwrap().compacted = false;
    c.export.as_mut().unwrap().dedup_window_ms = None;
    assert_eq!(short_logs(&c), None);
    c.dedup_window_ms = Some(2);
    assert!(short_logs(&c).is_some());
    let dir = tempfile::tempdir().unwrap();
    c.data_dir = dir.path().into();
    LocalNode::open(c).await.unwrap().shutdown().await;
}

proptest! {
    /// Why: a stream waits only for ids that may still come, and never past `FILL_WAIT`.
    #[test]
    fn a_stream_waits_only_for_ids_that_may_come(missing: bool, may: bool, s in prop_oneof![Just(600), 0..1200u64]) {
        let want = match (missing, may && s < 600) {
            (false, _) => Gap::None,
            (true, true) => Gap::Waits,
            (true, false) => Gap::Lost,
        };
        prop_assert_eq!(gap(missing, may, Duration::from_secs(s)), want);
    }

    /// Why: a table's watermark is matched to its log by its name alone, whatever `:` is in
    /// it; one another program wrote is no log's.
    #[test]
    fn an_app_id_names_its_log(stream in "[a:é1]{0,6}", writer in "[b:2]{0,6}", epoch: u64, other in "[leadr0:13]{0,16}") {
        let log = LogId { stream, writer, epoch };
        prop_assert_eq!(log_of(&app_id(&log)), Some(log));
        if let Some(l) = log_of(&other) {
            prop_assert_eq!(l.stream.len(), split_id(&other).unwrap().0.len());
        }
    }

    /// Why: the list is what was written to it, by table: each id once, none accepted before
    /// the last bound, and no log's mark ever back.
    #[test]
    fn the_list_is_a_reference_s(steps in proptest::collection::vec(
        (0..2usize, proptest::collection::vec((0..50u64, 0..2u8, 0..5u64), 0..4), 0..9u64, 0..40u64),
        1..12,
    )) {
        let db = Db::memory();
        let mut want = [(); 2].map(|_| (std::collections::BTreeSet::new(), HashMap::new()));
        for (scope, ids, mark, before) in steps {
            let ids: Vec<Id> = (ids.into_iter())
                .map(|(accept, w, seq)| Id {
                    accept,
                    log: log(&w.to_string()),
                    seq,
                    key: vec![w, seq as u8],
                })
                .collect();
            db.set_export_ids(["_", "t"][scope], &ids, &[(log("0"), mark)], before).unwrap();
            let (held, marks) = &mut want[scope];
            held.retain(|i: &Id| i.accept >= before);
            held.extend(ids);
            let m: &mut u64 = marks.entry(log("0")).or_default();
            *m = mark.max(*m);
            for (scope, (held, marks)) in ["_", "t"].iter().zip(&want) {
                let mut got = db.export_ids(scope).unwrap();
                got.0.sort();
                prop_assert_eq!(&got.0, &held.iter().cloned().collect::<Vec<_>>());
                prop_assert_eq!(&got.1, marks);
            }
        }
    }
}

#[tokio::test]
async fn a_restart_reads_no_file_of_a_delta_table() {
    no_file_is_read("delta").await;
}

#[tokio::test]
async fn a_restart_reads_no_file_of_an_iceberg_table() {
    no_file_is_read("iceberg").await;
}
