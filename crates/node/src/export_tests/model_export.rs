//! Model-based test of the export (the Export model in crates/models/src/export.rs) against a
//! reference that takes the same steps: a real node alone, appending to an export class keyed
//! events whose ids repeat within the window (the write path's dedup off, so the log holds
//! both), deleting the stream, an exporter whose commit fails after its files were put (the
//! model's Crash of the exporter: the files are orphans), the node restarted (its unsynced
//! tail and the exporter's memory gone) and passes. After every pass the table holds no row
//! twice, no id twice, no row of a deleted log, and only rows the reference holds; after a
//! last pass, exactly what the reference holds: every event not deleted, each id's first copy
//! once (the model's `Once`, `DedupOnce`, `DeletesPropagate`, `NoLoss`).

use crate::node::{LocalNode, NodeConfig, StreamConfig};
use crate::proto::{Batch, LogId};
use bytes::Bytes;
use leader0_export::export::*;
use object_store::path::Path;
use proptest::prelude::*;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;
use std::time::Duration;

#[derive(Clone, Debug)]
enum Step {
    /// an event with key `k` (none: 0), `n` of them in a batch
    Append(u8, u8),
    Pass,
    Delete,
    FailCommit,
    Restart,
    /// a delete of the writers before one whose event is in the table, merged with theirs:
    /// its record came after that writer's event
    LateDelete,
    /// E5: a pass whose compaction stops after its merged file is put (a crash
    /// mid-compaction), and the log's commits behind its checkpoint deleted
    FailCompact,
    Clean,
    /// a pass whose compaction a delete overtakes (`Faults::overtaken`): dropped
    Overtaken,
}

/// Two nodes that export to one table, each its own writer's log: `a` read it, then `b`
/// committed on, and the log was cleaned up to `b`'s checkpoint, the last commit `a` read
/// left there if `kept` (its delete failed, or is yet to come). With what was appended.
async fn cleaned_up(kept: bool) -> (Vec<tempfile::TempDir>, Arc<LocalNode>, Vec<Event>) {
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let open = |i: usize| {
        let mut c = config(dirs[i].path(), dirs[2].path());
        c.export.as_mut().unwrap().compact_files = 0;
        LocalNode::open(c)
    };
    let (a, b) = (open(0).await.unwrap(), open(1).await.unwrap());
    let mut sent = vec![];
    for seq in 0..2 {
        sent.push(export_of(&a, 1, seq).await);
    }
    for seq in 0..5 {
        sent.push(export_of(&b, 2, seq).await);
    }
    let last = dirs[2]
        .path()
        .join("_delta_log")
        .join(format!("{:020}.json", 2));
    let bytes = std::fs::read(&last).unwrap();
    clean_log(dirs[2].path());
    assert!(!last.exists());
    if kept {
        std::fs::write(&last, bytes).unwrap();
    }
    (dirs, a, sent)
}

/// Appends the event `seq` of the writer's log of `epoch`, and passes.
async fn export_of(node: &Arc<LocalNode>, epoch: u64, seq: u64) -> Event {
    let log = LogId {
        stream: "s".into(),
        writer: format!("w{epoch}"),
        epoch,
    };
    let n = format!("{{\"n\":{seq}}}").into_bytes();
    let at = 1_796_428_800_000_000 + seq;
    let b = Batch::encode_keyed(&log, seq, &[(at, b"", &n)]).unwrap();
    assert!(node.append(1, b).await.is_success());
    node.export_pass_at(crate::store::now_ms()).await.unwrap();
    (epoch, seq, vec![], n)
}

/// Why (the ExportShared model's `look`): Delta's log cleanup deletes the commits that a
/// checkpoint covers. A node that slept through it finds the version after its last free,
/// and what it commits there no reader finds.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_commit_after_the_log_was_cleaned_up_is_in_the_table() {
    for kept in [false, true] {
        let (dirs, a, mut sent) = cleaned_up(kept).await;
        for seq in 2..4 {
            sent.push(export_of(&a, 1, seq).await);
        }
        sent.sort();
        assert_eq!(table(dirs[2].path()).await, sent, "{kept}");
        let x = a.exporter.as_ref().unwrap();
        assert_eq!(x.stats.failures.load(Relaxed), 0);
    }
}

/// A node that exports in `format`, merging a partition's files once it holds `compact`.
async fn open_merging(dirs: &[tempfile::TempDir; 2], format: &str, compact: u64) -> Arc<LocalNode> {
    let mut c = config(dirs[0].path(), dirs[1].path());
    let mut x = serde_json::to_value(c.export.as_ref().unwrap()).unwrap();
    x["format"] = format.into();
    x["compact_files"] = compact.into();
    c.export = Some(serde_json::from_value(x).unwrap());
    LocalNode::open(c).await.unwrap()
}

/// The table's rows' epochs.
async fn epochs(dir: &std::path::Path, format: &str) -> Vec<u64> {
    let url = format!("file://{}", dir.display());
    let rows = match format {
        "delta" => scan(&url).await.unwrap(),
        _ => iceberg::scan_iceberg(&url).await.unwrap(),
    };
    let mut out: Vec<u64> = rows.iter().map(|r| r.1.epoch).collect();
    out.sort();
    out
}

/// Why (the ExportCompactor model's `repair`): a node may learn of a delete after it wrote
/// the stream's rows in a file with a later writer's, a commit's own or a merge's. `follow`
/// removes no file whose newest row is live: the deleted ones go too, whether the node merges
/// files or not, once, and what is live stays.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deleted_rows_in_a_file_with_newer_ones_leave_the_table() {
    for (format, compact) in [("delta", 2), ("iceberg", 2), ("delta", 0), ("iceberg", 0)] {
        let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
        let node = open_merging(&dirs, format, compact).await;
        for epoch in [1, 4, 5] {
            let log = LogId {
                stream: "s".into(),
                writer: format!("w{epoch}"),
                epoch,
            };
            let b = Batch::encode_keyed(&log, 0, &[(1_796_428_800_000_000, b"", b"{}")]);
            assert!(node.append(1, b.unwrap()).await.is_success());
            if compact > 0 {
                node.export_pass_at(crate::store::now_ms()).await.unwrap();
            }
        }
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
        let dir = dirs[1].path();
        assert_eq!(epochs(dir, format).await, [1, 4, 5], "{format} {compact}");
        let x = node.exporter.as_ref().unwrap();
        // (a floor at the oldest row's epoch deletes nothing)
        let before = x.stats.compactions.load(Relaxed);
        node.deleted("s", 1, crate::store::now_ms());
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
        assert_eq!(x.stats.compactions.load(Relaxed), before);
        // (at the newest's, all but it)
        for (floor, want) in [(4, vec![4, 5]), (5, vec![5])] {
            node.deleted("s", floor, crate::store::now_ms());
            node.export_pass_at(crate::store::now_ms()).await.unwrap();
            assert_eq!(epochs(dir, format).await, want, "{format} {compact}");
        }
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
        assert_eq!(x.stats.compactions.load(Relaxed), before + 2, "each once");
    }
}

/// Why: a file that holds deleted rows and does not read (damaged, longer than its table
/// says, gone) is left, and holds up nothing else: no pass fails, which would read every
/// waiting row again, the other files' deleted rows go, and other rows are exported.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_file_with_deleted_rows_that_does_not_read_is_left() {
    // (and where the node merges files too, once the partition holds enough)
    for (format, how, compact) in ["delta", "iceberg"]
        .into_iter()
        .flat_map(|f| (0..3).flat_map(move |how| [(f, how, 0), (f, how, 3)]))
    {
        let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
        let node = open_merging(&dirs, format, compact).await;
        // (two days: a file each, of both epochs)
        let append = async |epoch: u64, seq: u64| {
            let log = LogId {
                stream: "s".into(),
                writer: format!("w{epoch}"),
                epoch,
            };
            let at = 1_796_428_800_000_000;
            let days: [(u64, &[u8], &[u8]); 2] =
                [(at, b"", b"{}"), (at + 86_400_000_000, b"", b"{}")];
            let b = Batch::encode_keyed(&log, seq, &days).unwrap();
            assert!(node.append(1, b).await.is_success());
        };
        append(1, 0).await;
        append(5, 0).await;
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
        let dir = dirs[1].path();
        let of_table = |p: &String| p.ends_with(".parquet") && !p.contains("_delta_log");
        let files: Vec<String> = walk(dir).into_iter().filter(of_table).collect();
        assert_eq!(files.len(), 2, "{format}");
        let bad = files[0].clone();
        let whole = std::fs::read(&bad).unwrap();
        match how {
            0 => std::fs::write(&bad, b"no Parquet").unwrap(),
            1 => std::fs::write(&bad, [&whole[..], b"longer"].concat()).unwrap(),
            _ => std::fs::remove_file(&bad).unwrap(),
        }
        node.deleted("s", 5, crate::store::now_ms());
        for seq in [2, 4, 6, 8] {
            append(5, seq).await;
            node.export_pass_at(crate::store::now_ms()).await.unwrap();
        }
        let x = node.exporter.as_ref().unwrap();
        assert_eq!(x.unread.lock().len(), 1, "{format} {how} {compact}");
        std::fs::write(&bad, whole).unwrap();
        let want = [vec![1], vec![5; 10]].concat();
        assert_eq!(epochs(dir, format).await, want, "{format} {how} {compact}");
    }
}

/// Why: a file another node wrote again, and deleted since, is none that does not read: a node
/// whose table is older reads what it missed, and leaves nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_file_another_node_wrote_again_is_not_left() {
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let open = |i: usize| LocalNode::open(config(dirs[i].path(), dirs[2].path()));
    let nodes = [open(0).await.unwrap(), open(1).await.unwrap()];
    for node in &nodes {
        for epoch in [1, 5] {
            let log = LogId {
                stream: "s".into(),
                writer: format!("w{epoch}"),
                epoch,
            };
            let b = Batch::encode_keyed(&log, 0, &[(1_796_428_800_000_000, b"", b"{}")]);
            assert!(node.append(1, b.unwrap()).await.is_success());
        }
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
    }
    assert_eq!(epochs(dirs[2].path(), "delta").await, [1, 5]);
    // (each says the floor or reads it, and its rewrite is dropped)
    for node in &nodes {
        node.deleted("s", 5, crate::store::now_ms());
        node.exporter.as_ref().unwrap().faults.lock().overtaken = 1;
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
    }
    assert_eq!(epochs(dirs[2].path(), "delta").await, [1, 5]);
    // (the first writes it again, then deletes it)
    for node in [&nodes[0], &nodes[0], &nodes[1]] {
        tokio::time::sleep(Duration::from_millis(2)).await;
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
        let x = node.exporter.as_ref().unwrap();
        assert!(x.unread.lock().is_empty());
    }
    assert_eq!(epochs(dirs[2].path(), "delta").await, [5]);
}

/// Why: what a store fails to answer may be there at the next pass, and a file is left only
/// for what is wrong with the file itself.
#[test]
fn a_store_s_failure_leaves_no_file() {
    let x = Exporter::open(&config("/d".as_ref(), "/t".as_ref()).export.unwrap()).unwrap();
    let store = object_store::Error::Generic {
        store: "test",
        source: "down".into(),
    };
    let e = anyhow::Error::from(store).context("a read");
    assert!(of_the_file::<()>(Err(anyhow::anyhow!("cut"))).is_ok_and(|r| r.is_err()));
    let e = of_the_file::<()>(Err(e)).unwrap_err();
    assert!(x.read_alone("a", Err(e)).is_err());
    assert!(x.or_left("a", Err(anyhow::anyhow!("down"))).is_err());
    assert!(x.read_alone("b", Err(anyhow::anyhow!("cut"))).is_err());
    assert!(x.or_left("b", Err(anyhow::anyhow!("cut"))).is_ok());
    assert_eq!(x.unread.lock().len(), 1);
}

/// Why: a stream's files are written again by the node that exports it alone. Another that
/// holds the delete too does not see what that node is about to commit.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_writes_no_other_node_s_stream_again() {
    let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
    let node = open_merging(&dirs, "delta", 0).await;
    let mine = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let m = mine.clone();
    let route = move |_: &str| m.load(Relaxed).then(|| ("_".to_string(), false));
    let x = node.exporter.as_ref().unwrap();
    assert!(x.route.set(Box::new(route)).is_ok());
    node.deleted("s", 5, crate::store::now_ms());
    assert_eq!(x.own_floor(&node, "s"), 5);
    mine.store(false, Relaxed);
    assert_eq!((x.own_floor(&node, "s"), x.floor(&node, "s")), (0, 5));
}

/// Why (the ExportShared model's `rebase`): the look before a commit does not hold the
/// version. Another writer that takes it in between refuses the commit, which goes at the
/// next; a store's failure is an error, never a commit said to be there or refused.
#[tokio::test]
async fn a_version_taken_after_the_look_refuses_the_commit() {
    use super::model_iceberg::{Fault, ScriptStore};
    let cfg = config("/d".as_ref(), "/t".as_ref()).export.unwrap();
    let (mut x, store) = (Exporter::open(&cfg).unwrap(), ScriptStore::new());
    x.store = Arc::new(store.clone());
    let at = Path::from("t");
    let mut t = (x.replay(&at, cfg.schema_string(), cfg.layout()))
        .await
        .unwrap();
    assert_eq!(t.next, 1);
    let bytes = encode(&[Action {
        txn: Some(Txn {
            app_id: "a".into(),
            version: 1,
            last_updated: None,
        }),
        ..Default::default()
    }]);
    store.put_fault("_delta_log", Fault::Fail);
    assert!(x.land(&at, &t, &bytes).await.is_err());
    assert_eq!(x.read_log_table(&at).await.unwrap().next, 1);
    store.put_fault("_delta_log", Fault::Taken);
    assert!(!x.land(&at, &t, &bytes).await.unwrap());
    x.missed(&at, &mut t, true).await.unwrap();
    assert_eq!(t.next, 2);
    assert!(x.land(&at, &t, &bytes).await.unwrap());
    assert_eq!(x.read_log_table(&at).await.unwrap().next, 3);
}

/// Why: a merge is a commit too, and the files it removes are deleted after.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_merge_after_the_log_was_cleaned_up_is_in_the_table() {
    let (dirs, a, mut sent) = cleaned_up(false).await;
    let x = a.exporter.as_ref().unwrap();
    {
        let mut states = x.state.lock().await;
        let st = states.get_mut("_").unwrap();
        let picked: Vec<_> = st.table.clone().unwrap().files.into_iter().collect();
        assert_eq!(picked.len(), 2);
        let dir = picked[0].0.rsplit_once('/').unwrap().0.to_string();
        let now = crate::store::now_ms();
        x.merge(&a, st, &dir, picked, now).await.unwrap();
        let now = crate::store::now_ms();
        x.purge(&x.prefix, st.table.as_mut(), now).await.unwrap();
    }
    sent.sort();
    assert_eq!(table(dirs[2].path()).await, sent);
    assert_eq!(x.read_log_table(&x.prefix).await.unwrap().files.len(), 6);
}

fn step() -> impl Strategy<Value = Step> {
    prop_oneof![
        4 => (0u8..4, 1u8..3).prop_map(|(k, n)| Step::Append(k, n)),
        3 => Just(Step::Pass),
        1 => Just(Step::Delete),
        1 => Just(Step::LateDelete),
        1 => Just(Step::FailCommit),
        1 => Just(Step::Restart),
        1 => Just(Step::FailCompact),
        1 => Just(Step::Clean),
        1 => Just(Step::Overtaken),
    ]
}

fn config(data: &std::path::Path, table: &std::path::Path) -> NodeConfig {
    let mut c = NodeConfig::single(0, "a", data.into(), "tok".into());
    c.segment_size = 16 << 10;
    let x = serde_json::json!({
        "url": format!("file://{}", table.display()),
        // (what the model checks is what a pass writes, not its deadline: under `cargo
        // test` the binary's tests share `obj::BACKGROUND`, whose wait counts toward it, and
        // a loaded runner held a pass past 10 s, an earlier change/#854; only a hang lasts two minutes)
        "timeout_ms": 120_000,
        "max_delay_ms": 0,
        "dedup_window_ms": 3_600_000,
        "compact_grace_ms": 0,
        "key": { "name": "k", "from": "dedup_key" },
        "columns": [{ "name": "n", "from": { "json": "/n" }, "type": "long" }],
        "max_open_partitions": 1,
        "compact_files": 2,
        "checkpoint_interval": 2,
    });
    c.export = Some(serde_json::from_value(x).unwrap());
    let class = StreamConfig {
        export: true,
        ..Default::default()
    };
    c.streams.insert("s".into(), class);
    c
}

/// The table's live files, a partition's directory each (E5: what compaction leaves).
async fn files_by_partition(dir: &std::path::Path) -> BTreeMap<String, usize> {
    let x = Exporter::open(
        &serde_json::from_value(serde_json::json!({ "url": format!("file://{}", dir.display()) }))
            .unwrap(),
    )
    .unwrap();
    let mut out = BTreeMap::new();
    for p in x.read_log_table(&x.prefix).await.unwrap().files.keys() {
        *out.entry(p.rsplit_once('/').unwrap().0.to_string())
            .or_default() += 1;
    }
    out
}

/// The Delta log's commits at or below its last checkpoint deleted, as Delta's log
/// cleanup does: a reader must start from the checkpoint (E5).
fn clean_log(dir: &std::path::Path) {
    let log = dir.join("_delta_log");
    let Ok(last) = std::fs::read(log.join("_last_checkpoint")) else {
        return;
    };
    let v = serde_json::from_slice::<serde_json::Value>(&last).unwrap()["version"]
        .as_u64()
        .unwrap();
    for e in std::fs::read_dir(&log).unwrap() {
        let name = e.unwrap().file_name().into_string().unwrap();
        if version_of(&name).is_some_and(|n| n <= v) {
            std::fs::remove_file(log.join(name)).unwrap();
        }
    }
}

/// The reference: each event appended, by epoch, sequence, key and payload.
type Event = (u64, u64, Vec<u8>, Vec<u8>);

fn want(sent: &[Event], floor: u64) -> Vec<Event> {
    let mut ids = std::collections::HashSet::new();
    let live = sent.iter().filter(|e| e.0 >= floor);
    let mut out: Vec<Event> = live
        .filter(|e| e.2.is_empty() || ids.insert(e.2.clone()))
        .cloned()
        .collect();
    out.sort();
    out
}

async fn table(dir: &std::path::Path) -> Vec<Event> {
    let rows = scan(&format!("file://{}", dir.display())).await.unwrap();
    // (E2: each row's column is its payload's `n`, and its partition its key's value (null
    // for none), or the overflow's past one key partition a commit)
    for (p, r) in &rows {
        let doc: serde_json::Value = serde_json::from_slice(&r.payload).unwrap();
        assert_eq!(r.cols, vec![doc["n"].as_i64().map(Val::Long)]);
        let v = p.key.as_ref().unwrap().1.clone();
        let own = (!r.key.is_empty()).then(|| key_value(&String::from_utf8_lossy(&r.key)));
        // (null is a partition too: past the cap, a row with no key goes to the overflow)
        let over = v.as_deref() == Some(OTHER);
        assert!(v == own || over, "{p:?} {r:?}");
    }
    let mut got: Vec<Event> = rows
        .into_iter()
        .map(|(_, r)| (r.epoch, r.seq, r.key, r.payload))
        .collect();
    got.sort();
    got
}

/// Why: a compacted stream's keys are no dedup ids: a table that took a key's newer value for
/// a copy of the one before would never hold it.
#[tokio::test]
async fn every_put_of_a_compacted_stream_s_key_is_a_row() {
    let (data, dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let mut c = config(data.path(), dir.path());
    let class = c.streams["s"].clone();
    c.streams.get_mut("s").unwrap().compacted = true;
    // (the readers' positions are one the node keeps itself)
    c.streams.insert(crate::node::POSITIONS.into(), class);
    let node = LocalNode::open(c).await.unwrap();
    for stream in ["s", crate::node::POSITIONS] {
        let log = LogId {
            stream: stream.into(),
            writer: "w".into(),
            epoch: 1,
        };
        for (seq, v) in [(0, b"{\"n\":1}"), (1, b"{\"n\":2}")] {
            let b = Batch::encode_keyed(&log, seq, &[(1, b"k1", v)]).unwrap();
            assert!(node.append(1, b).await.is_success());
        }
    }
    node.export_pass_at(crate::store::now_ms()).await.unwrap();
    assert_eq!(table(dir.path()).await.len(), 4);
}

async fn run(steps: Vec<Step>) {
    let (data, dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let mut node = LocalNode::open(config(data.path(), dir.path()))
        .await
        .unwrap();
    let (mut sent, mut epoch, mut seq, mut floor, mut n) = (vec![], 1u64, 0u64, 0u64, 0u32);
    let now = || crate::store::now_ms();
    for s in steps {
        match s {
            Step::Append(k, count) => {
                let log = LogId {
                    stream: "s".into(),
                    writer: "w".into(),
                    epoch,
                };
                let events: Vec<(u64, Vec<u8>, Vec<u8>)> = (0..count)
                    .map(|_| {
                        n += 1;
                        let key = if k == 0 { vec![] } else { vec![b'k', b'0' + k] };
                        (
                            1_796_428_800_000_000 + n as u64,
                            key,
                            format!("{{\"n\":{n}}}").into_bytes(),
                        )
                    })
                    .collect();
                let refs: Vec<(u64, &[u8], &[u8])> =
                    events.iter().map(|e| (e.0, &e.1[..], &e.2[..])).collect();
                let b = Batch::encode_keyed(&log, seq, &refs).unwrap();
                assert!(node.append(1, b).await.is_success());
                for (i, e) in events.into_iter().enumerate() {
                    sent.push((epoch, seq + i as u64, e.1, e.2));
                }
                seq += count as u64;
            }
            Step::Pass => {
                node.export_pass_at(now()).await.unwrap();
                let got = table(dir.path()).await;
                let want = want(&sent, floor);
                let mut ids = std::collections::HashSet::new();
                for e in &got {
                    assert!(want.contains(e), "{e:?} not of {want:?}");
                    assert!(e.2.is_empty() || ids.insert(e.2.clone()), "{e:?} twice");
                }
                assert!(got.windows(2).all(|w| w[0] != w[1]), "a row twice");
                // (E5: a partition's small files merged, the pass's own among them)
                let files = files_by_partition(dir.path()).await;
                assert!(files.values().all(|&n| n <= 1), "{files:?}");
            }
            Step::FailCompact => {
                let x = node.exporter.as_ref().unwrap();
                x.faults.lock().fail_compact = true;
                let _ = node.export_pass_at(now()).await;
                x.faults.lock().fail_compact = false;
            }
            Step::Clean => clean_log(dir.path()),
            Step::Overtaken => {
                let x = node.exporter.as_ref().unwrap();
                x.faults.lock().overtaken = 1;
                node.export_pass_at(now()).await.unwrap();
                x.faults.lock().overtaken = 0;
            }
            Step::Delete => {
                let f = node.delete_stream("s").await.unwrap();
                if f > 0 {
                    (floor, epoch, seq) = (f, f, 0);
                }
            }
            Step::LateDelete => {
                let (old, n0) = (epoch, n + 1);
                (epoch, seq, n) = (epoch + 1, 1, n0);
                let log = LogId {
                    stream: "s".into(),
                    writer: "w".into(),
                    epoch,
                };
                let e = format!("{{\"n\":{n}}}").into_bytes();
                let at = 1_796_428_800_000_000 + n as u64;
                let b = Batch::encode_keyed(&log, 0, &[(at, b"", &e)]).unwrap();
                assert!(node.append(1, b).await.is_success());
                sent.push((epoch, 0, vec![], e));
                node.export_pass_at(now()).await.unwrap();
                let (f, at, b) = node.delete_record("s", &[old]).unwrap().unwrap();
                assert!(node.append(1, b).await.is_success());
                node.deleted("s", f, at);
                assert_eq!(f, epoch);
                floor = f;
            }
            Step::FailCommit => {
                let x = node.exporter.as_ref().unwrap();
                x.faults.lock().fail_commit = true;
                let _ = node.export_pass_at(now()).await;
                x.faults.lock().fail_commit = false;
            }
            Step::Restart => {
                drop(node);
                node = LocalNode::open(config(data.path(), dir.path()))
                    .await
                    .unwrap();
            }
        }
    }
    node.export_pass_at(now()).await.unwrap();
    assert_eq!(table(dir.path()).await, want(&sent, floor));
    // a deleted stream's files leave the store too (their grace is 0 here)
    node.export_pass_at(now()).await.unwrap();
    let files = walk(dir.path());
    let mut live = 0;
    let t = Exporter::open(&config(data.path(), dir.path()).export.unwrap()).unwrap();
    for p in t.read_log_table(&t.prefix).await.unwrap().files.keys() {
        assert!(
            files.iter().any(|f| f.ends_with(p.as_str())),
            "{p} not in the store"
        );
        live += 1;
    }
    let parquet = files
        .iter()
        .filter(|f| f.ends_with(".parquet") && !f.contains("_delta_log"))
        .count();
    assert!(parquet >= live);
    // (E5: a checkpoint every 2 commits, and the last named)
    let t = t.read_log_table(&t.prefix).await.unwrap();
    let last = std::fs::read(dir.path().join("_delta_log/_last_checkpoint"));
    assert_eq!(last.is_ok(), t.next > 2, "version {}", t.next - 1);
    // (each checkpoint at a multiple of 2, and the last named with its actions' count)
    let log = dir.path().join("_delta_log");
    for e in std::fs::read_dir(&log).unwrap() {
        let name = e.unwrap().file_name().into_string().unwrap();
        if let Some(v) = name.strip_suffix(".checkpoint.parquet") {
            assert_eq!(v.parse::<u64>().unwrap() % 2, 0, "{name}");
        }
    }
    if let Ok(last) = last {
        use parquet::file::reader::{FileReader, SerializedFileReader};
        let last: serde_json::Value = serde_json::from_slice(&last).unwrap();
        let v = last["version"].as_u64().unwrap();
        let cp = std::fs::read(log.join(format!("{v:020}.checkpoint.parquet"))).unwrap();
        let rows = SerializedFileReader::new(Bytes::from(cp.clone()))
            .unwrap()
            .metadata()
            .file_metadata()
            .num_rows();
        assert_eq!(last["size"].as_i64(), Some(rows));
        // (review of an earlier change: no tombstone past its grace, 0 here, in a checkpoint)
        let at = Table::of_checkpoint(Bytes::from(cp), v).unwrap();
        assert!(at.removed.is_empty(), "{v}: {:?}", at.removed);
    }
    // (and none held once its file is deleted: the table's tombstones stay bounded)
    let x = node.exporter.as_ref().unwrap();
    assert!(x.root().await.table.as_ref().unwrap().removed.is_empty());
    // (review of an earlier change: a _last_checkpoint that names a checkpoint not there, as a writer of
    // an older version leaves it, is passed over for the newest there)
    std::fs::write(log.join("_last_checkpoint"), br#"{"version":1,"size":2}"#).unwrap();
    let again = Exporter::open(&config(data.path(), dir.path()).export.unwrap()).unwrap();
    assert_eq!(again.read_log_table(&again.prefix).await.unwrap(), t);
}

/// Why (audit §7.2; the diff's mutants): the export's PUTs are the node's background
/// uploads too, and wait their turn under the object store's upload limit with the packs'
/// (`obj::Uploads`, one a node): a large export cannot take ingest's network either.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_export_s_puts_go_through_the_node_s_upload_limit() {
    let (data, table, store) = (
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
    );
    let mut c = NodeConfig::single(0, "a", data.path().into(), "tok".into());
    c.segment_size = 64 << 10;
    let o = serde_json::json!({
        "url": format!("file://{}", store.path().display()),
        "upload_bytes_per_sec": 1_000_000_000u64,
    });
    c.object_store = Some(serde_json::from_value(o).unwrap());
    let x = serde_json::json!({
        "url": format!("file://{}", table.path().display()),
        "max_delay_ms": 0, "interval_ms": 60_000,
    });
    c.export = Some(serde_json::from_value(x).unwrap());
    let class = StreamConfig {
        export: true,
        ..Default::default()
    };
    c.streams.insert("s".into(), class);
    let node = LocalNode::open(c).await.unwrap();
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    let b = Batch::encode(&log, 0, &[(1, &b"e"[..])]).unwrap();
    assert!(node.append(1, b).await.is_success());
    let u = node
        .uploader
        .as_ref()
        .unwrap()
        .packer
        .uploads
        .clone()
        .unwrap();
    assert_eq!(u.bytes.load(Relaxed), 0);
    // (an export pass alone: no pack is put)
    node.export_pass_at(crate::store::now_ms()).await.unwrap();
    assert!(u.bytes.load(Relaxed) > 0, "the export's PUTs counted");
}

/// Why (E5, mutants): compaction merges a partition's small files only up to
/// `target_file_bytes` of them (eight files of a kilobyte's event each are not one file at a
/// target of 6000 bytes, and none grows past it), and keeps the rows of a class with remote
/// retention that are within it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_merge_stops_at_the_target_size_and_keeps_rows_within_retention() {
    let (data, table, store) = (
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
    );
    let class = StreamConfig {
        export: true,
        tier: true,
        retention_ms: Some(3_600_000),
        remote_retention_ms: Some(3_600_000),
        ..Default::default()
    };
    let more =
        serde_json::json!({ "compact_files": 2, "compact_grace_ms": 0, "target_file_bytes": 6000 });
    let node = open_with(
        data.path(),
        table.path(),
        Some(store.path()),
        &[("s", class)],
        more,
    )
    .await;
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    let url = format!("file://{}", table.path().display());
    for seq in 0..8u64 {
        let e: Vec<u8> = (0..1000).map(|_| rand::random::<u8>()).collect();
        let b = Batch::encode(&log, seq, &[(seq + 1, &e[..])]).unwrap();
        assert!(node.append(1, b).await.is_success());
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
    }
    let x = Exporter::open(&serde_json::from_value(serde_json::json!({ "url": url })).unwrap())
        .unwrap();
    let t = x.read_log_table(&x.prefix).await.unwrap();
    let sizes: Vec<u64> = t.files.values().map(|f| f.size).collect();
    // (a file of one event is 2,588 bytes: two merge, a third would pass the target)
    assert!(
        t.files.len() > 1 && t.files.len() < 8,
        "merged up to the target: {sizes:?}"
    );
    assert!(
        sizes.iter().all(|&s| s <= 6000),
        "no merge past the target: {sizes:?}"
    );
    let mut seqs: Vec<u64> = scan(&url).await.unwrap().iter().map(|r| r.1.seq).collect();
    seqs.sort();
    assert_eq!(
        seqs,
        (0..8).collect::<Vec<_>>(),
        "each row once, none expired"
    );
    // (deleted, then compacted before a commit removes the files: the merge drops every
    // row, its removes a change of the data)
    node.deleted("s", 2, crate::store::now_ms());
    {
        let x = node.exporter.as_ref().unwrap();
        let mut states = x.state.lock().await;
        let st = states.get_mut("_").unwrap();
        let picked: Vec<(String, File)> = (st.table.as_ref().unwrap().files.iter())
            .take(2)
            .map(|(p, f)| (p.clone(), f.clone()))
            .collect();
        let dir = picked[0].0.rsplit_once('/').unwrap().0.to_string();
        x.merge(&node, st, &dir, picked, crate::store::now_ms())
            .await
            .unwrap();
    }
    assert!(
        scan(&url).await.unwrap().len() < 8,
        "a merge dropped deleted rows"
    );
}

/// A node of `classes` exporting to `table` (and with an object store at `store`).
async fn open_with(
    data: &std::path::Path,
    table: &std::path::Path,
    store: Option<&std::path::Path>,
    classes: &[(&str, StreamConfig)],
    more: serde_json::Value,
) -> Arc<LocalNode> {
    let mut c = NodeConfig::single(0, "a", data.into(), "tok".into());
    c.segment_size = 64 << 10;
    if let Some(store) = store {
        let o = serde_json::json!({ "url": format!("file://{}", store.display()) });
        c.object_store = Some(serde_json::from_value(o).unwrap());
    }
    let mut x = serde_json::json!({
        "url": format!("file://{}", table.display()),
        "max_delay_ms": 0,
        "interval_ms": 60_000,
    });
    for (k, v) in more.as_object().into_iter().flatten() {
        x[k] = v.clone();
    }
    c.export = Some(serde_json::from_value(x).unwrap());
    for (k, class) in classes {
        c.streams.insert(k.to_string(), class.clone());
    }
    LocalNode::open(c).await.unwrap()
}

/// Why: one stream whose summary never reads again must not keep the others' events out of
/// the table; the pass says what it lacks.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stream_that_never_reads_again_keeps_no_other_out_of_the_table() {
    use crate::test_util::{put, unreadable};
    let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let class = StreamConfig {
        export: true,
        ..Default::default()
    };
    let classes = [("bad", class.clone()), ("good", class)];
    let more = serde_json::json!({});
    let node = open_with(data.path(), table.path(), None, &classes, more).await;
    for stream in ["bad", "good"] {
        put(&node, stream, 0).await;
    }
    unreadable(&node, "bad").await;
    let e = (node.export_pass_at(crate::store::now_ms()).await).unwrap_err();
    assert!(format!("{e:#}").contains("\"bad\""), "{e:#}");
    let url = format!("file://{}", table.path().display());
    assert_eq!(scan(&url).await.unwrap().len(), 1, "good's event");
}

/// Why (the ExportShared model, `note_held`): a pass that fails forgets what it had read and
/// not committed, and those logs are noted no more. The next looks at everything the node
/// holds, or their events are in no table until a restart. One whose table is loaded does
/// not: a look walks every stream.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_a_failed_pass_had_read_is_read_again_and_no_other_pass_looks_at_everything() {
    let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let class = StreamConfig {
        export: true,
        ..Default::default()
    };
    let more = serde_json::json!({ "max_delay_ms": 10_000 });
    let node = open_with(data.path(), table.path(), None, &[("s", class)], more).await;
    crate::test_util::put(&node, "s", 0).await;
    let x = node.exporter.as_ref().unwrap();
    let url = format!("file://{}", table.path().display());
    // read, and too little waits for a commit
    let now = crate::store::now_ms();
    node.export_pass_at(now).await.unwrap();
    assert!(x.dirty.noted().1.is_empty());
    // (a look would find that every stream reads)
    let hour = std::time::Duration::from_secs(3600);
    *x.looked.lock().await = crate::store::Unread::until(crate::clock::now() + hour);
    node.export_pass_at(now).await.unwrap();
    assert!(x.looked.lock().await.waits(), "a look, of a loaded table");
    *x.looked.lock().await = Default::default();
    x.faults.lock().fail_commit = true;
    assert!(node.export_pass_at(now + 20_000).await.is_err());
    for i in 0..2 {
        node.export_pass_at(now + 20_000 * (i + 2)).await.unwrap();
    }
    assert_eq!(scan(&url).await.unwrap().len(), 1);
}

const AGE: u64 = 60_000;

/// Why: a `tier: false` class's sequences that local retention took before the export read
/// them are not in the table, and are counted (the model's `count_skipped`), and what
/// follows them is exported.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_class_trimmed_before_it_exports_counts_what_it_skipped() {
    let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let class = StreamConfig {
        retention_ms: Some(AGE),
        export: true,
        ..Default::default()
    };
    let node = open_with(
        data.path(),
        table.path(),
        None,
        &[("s", class)],
        serde_json::json!({}),
    )
    .await;
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    // (the first exported, its watermark 1: what retention takes past it is skipped)
    for seq in 0..4u64 {
        let b = Batch::encode(&log, seq, &[(seq, b"x")]).unwrap();
        assert!(node.append(1, b).await.is_success());
        if seq == 0 {
            node.export_pass_at(crate::store::now_ms()).await.unwrap();
        }
    }
    node.apply_retention_at(crate::store::now_ms() + 2 * AGE)
        .await
        .unwrap();
    let trimmed = (1..4).filter(|&s| node.store.trimmed(&log, s)).count() as u64;
    assert!(trimmed > 0, "retention took some of it");
    let b = Batch::encode(&log, 4, &[(4, b"y")]).unwrap();
    assert!(node.append(1, b).await.is_success());
    node.export_pass_at(crate::store::now_ms()).await.unwrap();
    let x = node.exporter.as_ref().unwrap();
    assert_eq!(x.stats.skipped.load(Relaxed), trimmed);
    let rows = scan(&format!("file://{}", table.path().display()))
        .await
        .unwrap();
    let seqs: Vec<u64> = rows.iter().map(|r| r.1.seq).collect();
    assert!(
        seqs.contains(&0) && seqs.contains(&4) && seqs.len() as u64 == 5 - trimmed,
        "{seqs:?}"
    );
}

/// Why: a node exports by passes of its own (`until_fault`), says so in `/metrics`, and a
/// commit whose version another writer took (the model's `create`) reads the other's commit
/// and commits at the next version (ExportShared's `rebase`); one that moved a log this
/// node read is refused (`txn_check`), and the next pass reads the table again. A
/// class to export on a node with no export is refused at the start; a node with none
/// exports nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_exports_by_itself_and_a_version_taken_is_read_again() {
    let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let class = StreamConfig {
        export: true,
        ..Default::default()
    };
    let node = open_with(
        data.path(),
        table.path(),
        None,
        &[("s", class.clone())],
        serde_json::json!({ "interval_ms": 10 }),
    )
    .await;
    let runs = node.clone();
    let task = tokio::spawn(async move { runs.until_fault().await });
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    let b = Batch::encode(&log, 0, &[(0, b"a")]).unwrap();
    assert!(node.append(1, b).await.is_success());
    let url = format!("file://{}", table.path().display());
    let deadline = crate::clock::now() + Duration::from_secs(20);
    while scan(&url).await.map_or(0, |r| r.len()) < 1 {
        assert!(crate::clock::now() < deadline, "no pass exported it");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let m = node.metrics();
    for series in [
        "leader0_export_rows_total 1",
        "leader0_export_commits_total",
        "leader0_export_lag_seconds",
        "leader0_export_skipped_total 0",
    ] {
        assert!(m.contains(series), "{series} in {m}");
    }
    // a pass of its own that fails is said, and the next goes on (`until_fault`)
    let x = node.exporter.as_ref().unwrap();
    x.faults.lock().fail_commit = true;
    let b = Batch::encode(&log, 1, &[(1, b"b")]).unwrap();
    assert!(node.append(1, b).await.is_success());
    while x.stats.failures.load(Relaxed) == 0 {
        assert!(crate::clock::now() < deadline, "no pass failed");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    while scan(&url).await.map_or(0, |r| r.len()) < 2 {
        assert!(
            crate::clock::now() < deadline,
            "no pass after it exported it"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    task.abort();
    let _ = task.await;
    // (another node, whose passes are the test's alone: `until_fault`'s run on)
    let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let url = format!("file://{}", table.path().display());
    let node = open_with(
        data.path(),
        table.path(),
        None,
        &[("s", class.clone())],
        serde_json::json!({}),
    )
    .await;
    let b = Batch::encode(&log, 0, &[(0, b"a")]).unwrap();
    assert!(node.append(1, b).await.is_success());
    // another writer takes the next version
    let x = node.exporter.as_ref().unwrap();
    node.export_pass_at(crate::store::now_ms()).await.unwrap();
    let next = x.root().await.table.as_ref().unwrap().next;
    let theirs = encode(&[Action {
        txn: Some(Txn {
            app_id: "theirs".into(),
            version: 7,
            last_updated: None,
        }),
        ..Default::default()
    }]);
    std::fs::write(
        table.path().join(format!("_delta_log/{next:020}.json")),
        &theirs,
    )
    .unwrap();
    let b = Batch::encode(&log, 1, &[(1, b"b")]).unwrap();
    assert!(node.append(1, b).await.is_success());
    // (a batch waits for a pass: the lag says how long)
    tokio::time::sleep(Duration::from_millis(5)).await;
    let m = node.metrics();
    let lag = m
        .lines()
        .find(|l| l.starts_with("leader0_export_lag_seconds "));
    let lag: f64 = lag.unwrap().split(' ').nth(1).unwrap().parse().unwrap();
    assert!(lag > 0.0, "{m}");
    // (caught up: the version after theirs, and no pass failed)
    node.export_pass_at(crate::store::now_ms()).await.unwrap();
    let rows = scan(&url).await.unwrap();
    let mut seqs: Vec<u64> = rows.iter().map(|r| r.1.seq).collect();
    seqs.sort();
    assert_eq!(seqs, [0, 1]);
    assert_eq!(
        x.root().await.table.as_ref().unwrap().txns.get("theirs"),
        Some(&7)
    );
    assert_eq!(x.stats.failures.load(Relaxed), 0);
    // a version that moved the watermark of a log this node read (another node exported
    // it meanwhile): what it read goes, and the table is read again
    let b = Batch::encode(&log, 2, &[(2, b"c")]).unwrap();
    assert!(node.append(1, b).await.is_success());
    let next = x.root().await.table.as_ref().unwrap().next;
    let moved = encode(&[Action {
        txn: Some(Txn {
            app_id: app_id(&log),
            version: 3,
            last_updated: None,
        }),
        ..Default::default()
    }]);
    let at = table.path().join(format!("_delta_log/{next:020}.json"));
    std::fs::write(at, &moved).unwrap();
    let e = node
        .export_pass_at(crate::store::now_ms())
        .await
        .unwrap_err();
    assert!(format!("{e:#}").contains("another node"), "{e:#}");
    node.export_pass_at(crate::store::now_ms()).await.unwrap();
    assert_eq!(scan(&url).await.unwrap().len(), 2, "seq 2 is the other's");
    assert_eq!(x.stats.failures.load(Relaxed), 1);
    drop(node);
    // refusals, and a node with none
    let other = tempfile::tempdir().unwrap();
    let mut c = NodeConfig::single(0, "a", other.path().into(), "tok".into());
    c.streams.insert("s".into(), class);
    let e = LocalNode::open(c.clone()).await.err().unwrap();
    assert!(format!("{e:#}").contains("export"), "{e:#}");
    c.streams.clear();
    let plain = LocalNode::open(c).await.unwrap();
    plain.export_pass_at(crate::store::now_ms()).await.unwrap();
    assert!(!plain.metrics().contains("leader0_export_"));
}

/// Why: with `remote_retention_ms`, a file goes from the table once its newest row is past
/// it (the model's `expire`, `file_level`), and no row already past it is written.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_file_past_remote_retention_leaves_the_table_whole() {
    let (data, table, store) = (
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
    );
    // (half the minute the next pass is on by: the appends are neither past it at the first
    // pass nor within it at the next, on a machine that takes seconds over them)
    const KEPT: u64 = 30_000;
    let class = StreamConfig {
        retention_ms: Some(AGE),
        tier: true,
        remote_retention_ms: Some(KEPT),
        export: true,
        ..Default::default()
    };
    let node = open_with(
        data.path(),
        table.path(),
        Some(store.path()),
        &[("s", class)],
        serde_json::json!({}),
    )
    .await;
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    let url = format!("file://{}", table.path().display());
    for seq in 0..2u64 {
        let b = Batch::encode(&log, seq, &[(seq + 1, b"x")]).unwrap();
        assert!(node.append(1, b).await.is_success());
    }
    let now = crate::store::now_ms();
    node.export_pass_at(now).await.unwrap();
    assert_eq!(scan(&url).await.unwrap().len(), 2);
    let x = node.exporter.as_ref().unwrap();
    {
        let st = x.root().await;
        let t = st.table.as_ref().unwrap();
        let edge = t.files.values().map(|f| f.max_accept_ms).max().unwrap() + KEPT;
        assert!(
            x.follow(&node, t, edge).is_empty(),
            "at its retention, kept"
        );
        assert_eq!(x.follow(&node, t, edge + 1).len(), 1);
    }
    let b = Batch::encode(&log, 2, &[(3, b"x")]).unwrap();
    assert!(node.append(1, b).await.is_success());
    // (a minute on: the file's newest row is past retention, and so is the new row)
    node.export_pass_at(now + 60_000).await.unwrap();
    assert!(scan(&url).await.unwrap().is_empty());
    let files = || {
        let all = walk(table.path());
        all.into_iter().filter(|f| f.ends_with(".parquet")).count()
    };
    assert_eq!(files(), 1, "removed, kept for compact_grace_ms");
    node.export_pass_at(now + 120_000).await.unwrap();
    assert_eq!(files(), 0, "then deleted");
    assert_eq!(x.stats.removed.load(Relaxed), 1);
    let st = x.root().await;
    let wm = st.table.as_ref().unwrap().txns.get(&app_id(&log)).copied();
    assert_eq!(wm, Some(3), "the watermark past it");
}

/// Why: a commit the store refuses (not a version taken: its own error) fails the pass,
/// which forgets what it read; once the store takes commits again, the table holds every
/// row once (the file put before the refusal an orphan).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_commit_the_store_refuses_is_made_again_once_it_takes_it() {
    let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let class = StreamConfig {
        export: true,
        ..Default::default()
    };
    let node = open_with(
        data.path(),
        table.path(),
        None,
        &[("s", class)],
        serde_json::json!({}),
    )
    .await;
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    let b = Batch::encode(&log, 0, &[(0, b"a")]).unwrap();
    assert!(node.append(1, b).await.is_success());
    node.export_pass_at(crate::store::now_ms()).await.unwrap();
    // (the log's directory a file: a commit's PUT fails, as a store that refuses it)
    let (dir, aside) = (table.path().join("_delta_log"), table.path().join("aside"));
    std::fs::rename(&dir, &aside).unwrap();
    std::fs::write(&dir, b"not a directory").unwrap();
    let b = Batch::encode(&log, 1, &[(1, b"b")]).unwrap();
    assert!(node.append(1, b).await.is_success());
    let e = node
        .export_pass_at(crate::store::now_ms())
        .await
        .unwrap_err();
    assert!(!format!("{e:#}").contains("taken"), "{e:#}");
    let files = || -> std::collections::BTreeMap<String, Vec<u8>> {
        let all = walk(table.path())
            .into_iter()
            .filter(|f| f.ends_with(".parquet"));
        all.map(|f| (f.clone(), std::fs::read(f).unwrap()))
            .collect()
    };
    let orphaned = files();
    std::fs::remove_file(&dir).unwrap();
    std::fs::rename(&aside, &dir).unwrap();
    // (an event of the same time: the file's times are the orphan's)
    let b = Batch::encode(&log, 2, &[(1, b"c")]).unwrap();
    assert!(node.append(1, b).await.is_success());
    node.export_pass_at(crate::store::now_ms()).await.unwrap();
    let rows = scan(&format!("file://{}", table.path().display()))
        .await
        .unwrap();
    let mut seqs: Vec<u64> = rows.iter().map(|r| r.1.seq).collect();
    seqs.sort();
    assert_eq!(seqs, [0, 1, 2]);
    // (the commit made again, at the same version, a superset, puts a file of its own: the
    // orphan, which a late commit of the first attempt may still name, is as it was put)
    let now = files();
    assert!(
        orphaned.iter().all(|(f, b)| now.get(f) == Some(b)),
        "an orphan rewritten"
    );
    assert_eq!(now.len(), orphaned.len() + 1);
}

/// Why: a tier log that left the disk, and whose chunks remote retention took from the
/// store before it was exported, has nothing to read anywhere: the pass ends there,
/// exports nothing of it and fails nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_tier_log_gone_from_disk_and_store_exports_nothing_and_fails_nothing() {
    let (data, table, store) = (
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
    );
    let class = StreamConfig {
        retention_ms: Some(AGE),
        tier: true,
        remote_retention_ms: Some(1000),
        export: true,
        ..Default::default()
    };
    let classes = [("s", class)];
    let open = || {
        open_with(
            data.path(),
            table.path(),
            Some(store.path()),
            &classes,
            serde_json::json!({}),
        )
    };
    let node = open().await;
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    for seq in 0..2u64 {
        let b = Batch::encode(&log, seq, &[(seq + 1, b"x")]).unwrap();
        assert!(node.append(1, b).await.is_success());
    }
    let now = crate::store::now_ms();
    node.upload_pass_at(now).await.unwrap();
    node.apply_retention_at(now + 2 * AGE).await.unwrap();
    node.upload_pass_at(now + 2 * AGE).await.unwrap();
    assert!(node.store.trimmed(&log, 1), "off the disk");
    drop(node);
    let node = open().await;
    node.export_pass_at(now + 2 * AGE).await.unwrap();
    let rows = scan(&format!("file://{}", table.path().display()))
        .await
        .unwrap();
    assert!(rows.is_empty());
    // (its start unknown after the restart: nothing counted as skipped either)
    assert_eq!(
        node.exporter.as_ref().unwrap().stats.skipped.load(Relaxed),
        0
    );
}

/// Why (code review of this change): a txn's version is a Delta long. A writer's
/// watermark past `i64::MAX` was committed, a version every later replay refused
/// (`delta_long`); refused at the commit instead, it failed every pass after its files were
/// put, every other stream's export stopped and orphans piled up. The log is held where its
/// watermark still is a long, and the rest of the table goes on: no file is put that no
/// commit names, and the table reads.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_log_past_a_delta_long_is_held_and_the_rest_of_the_table_goes_on() {
    let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let class = StreamConfig {
        export: true,
        ..Default::default()
    };
    let node = open_with(
        data.path(),
        table.path(),
        None,
        &[("s", class.clone()), ("t", class)],
        serde_json::json!({}),
    )
    .await;
    let log = |stream: &str| LogId {
        stream: stream.into(),
        writer: "w".into(),
        epoch: 1,
    };
    let edge = i64::MAX as u64 - 1;
    let b = Batch::encode(&log("s"), edge, &[(1, b"x")]).unwrap();
    assert!(node.append(1, b).await.is_success());
    let b = Batch::encode(&log("s"), edge + 1, &[(2, b"y")]).unwrap();
    assert!(node.append(1, b).await.is_success());
    for pass in 0..3u64 {
        let b = Batch::encode(&log("t"), pass, &[(3, b"z")]).unwrap();
        assert!(node.append(1, b).await.is_success());
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
    }
    let x = node.exporter.as_ref().unwrap();
    let t = x.read_log_table(&x.prefix).await.unwrap();
    assert_eq!(t.txns.get(&app_id(&log("s"))), Some(&(i64::MAX as u64)));
    assert_eq!(t.txns.get(&app_id(&log("t"))), Some(&3));
    let rows: Vec<_> = scan(&format!("file://{}", table.path().display()))
        .await
        .unwrap()
        .into_iter()
        .map(|(_, r)| (r.stream, r.seq))
        .collect();
    assert_eq!(rows.iter().filter(|(s, _)| s == "t").count(), 3);
    assert_eq!(rows.iter().filter(|(s, _)| s == "s").count(), 1);
    let put = parquet_files(table.path());
    assert_eq!(put, t.files.len(), "no file put that no commit names");
}

/// The Parquet files under `dir`, those no commit names too.
fn parquet_files(dir: &std::path::Path) -> usize {
    let mut put = 0;
    let mut todo = vec![dir.to_path_buf()];
    while let Some(d) = todo.pop() {
        for e in std::fs::read_dir(d).unwrap().flatten() {
            match e.path().is_dir() {
                true => todo.push(e.path()),
                false => put += e.path().extension().is_some_and(|x| x == "parquet") as usize,
            }
        }
    }
    put
}

/// Why (post-merge review of #79): retention that trims a log past `i64::MAX` moved its
/// watermark to where the log then begins, past a Delta long, by the skip that has no batch
/// to hold at: every pass failed at the commit after its files were put, the other streams'
/// watermarks frozen and orphans piling up. The skip holds at the long too, whether the log
/// was exported up to it (`exported`) or nothing of it was, and counts as skipped what it
/// moved over, once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_log_retention_trims_past_a_delta_long_is_held_and_the_rest_goes_on() {
    for exported in [true, false] {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let class = StreamConfig {
            retention_ms: Some(AGE),
            export: true,
            ..Default::default()
        };
        let node = open_with(
            data.path(),
            table.path(),
            None,
            &[("s", class.clone()), ("t", class)],
            serde_json::json!({}),
        )
        .await;
        let log = |stream: &str| LogId {
            stream: stream.into(),
            writer: "w".into(),
            epoch: 1,
        };
        let long = i64::MAX as u64;
        for (stream, seq) in [("s", long - 1), ("s", long), ("t", 0)] {
            let b = Batch::encode(&log(stream), seq, &[(1, b"x")]).unwrap();
            assert!(node.append(1, b).await.is_success());
        }
        if exported {
            node.export_pass_at(crate::store::now_ms()).await.unwrap();
        }
        node.apply_retention_at(crate::store::now_ms() + 2 * AGE)
            .await
            .unwrap();
        let b = Batch::encode(&log("s"), long + 1, &[(2, b"y")]).unwrap();
        assert!(node.append(1, b).await.is_success());
        assert_eq!(
            node.store.begins(&log("s")).unwrap().0,
            long + 1,
            "trimmed past it"
        );
        let x = node.exporter.as_ref().unwrap();
        for pass in 1..4u64 {
            let b = Batch::encode(&log("t"), pass, &[(3, b"z")]).unwrap();
            assert!(node.append(1, b).await.is_success());
            node.export_pass_at(crate::store::now_ms()).await.unwrap();
            let t = x.read_log_table(&x.prefix).await.unwrap();
            assert_eq!(t.txns.get(&app_id(&log("t"))), Some(&(pass + 1)));
            assert_eq!(t.txns.get(&app_id(&log("s"))), Some(&long));
            let put = parquet_files(table.path());
            assert_eq!(put, t.files.len(), "no file put that no commit names");
        }
        // (of `t`, its first event where no pass read it before retention did)
        let skipped = if exported { 0 } else { long + 1 };
        assert_eq!(x.stats.skipped.load(Relaxed), skipped);
    }
}

/// Why: a commit with nothing to say (no file, no remove, no watermark moved) writes no
/// version: an empty commit is no Delta commit, and the replay would refuse it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_commit_with_nothing_to_say_writes_no_version() {
    let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let class = StreamConfig {
        export: true,
        ..Default::default()
    };
    let node = open_with(
        data.path(),
        table.path(),
        None,
        &[("s", class)],
        serde_json::json!({}),
    )
    .await;
    node.export_pass_at(crate::store::now_ms()).await.unwrap();
    let x = node.exporter.as_ref().unwrap();
    let mut st = x.root().await;
    let next = st.table.as_ref().unwrap().next;
    x.commit(&node, &mut st, vec![], crate::store::now_ms())
        .await
        .unwrap();
    assert_eq!(st.table.as_ref().unwrap().next, next);
    let commits = std::fs::read_dir(table.path().join("_delta_log"))
        .unwrap()
        .count() as u64;
    assert_eq!(commits, next);
    drop(st);
    // (a log waiting 5 s is 5 s of lag)
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    x.dirty.note_at(&log, crate::store::now_ms() - 5000);
    let mut m = String::new();
    x.metrics(&mut m);
    let lag: f64 = (m.lines())
        .find_map(|l| l.strip_prefix("leader0_export_lag_seconds "))
        .unwrap()
        .parse()
        .unwrap();
    assert!((5.0..60.0).contains(&lag), "{lag}");
}

/// Why: a row waits in its partition (its key's value, its event time's day, its accept
/// time's where it has none) with its promoted columns, and past `max_open_partitions` a
/// commit's new key partitions are `_other` (the model's `cap` and `overflow`); what waits
/// is counted to `target_file_bytes`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_waits_in_its_partition_and_past_the_cap_in_other() {
    let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let more = serde_json::json!({
        "key": { "name": "sym", "from": { "json": "/s" } },
        "columns": [{ "name": "p", "from": { "json": "/p" }, "type": "double" }],
        "max_open_partitions": 1,
    });
    let node = open_with(data.path(), table.path(), None, &[], more).await;
    let x = node.exporter.as_ref().unwrap();
    let day = 86_400_000_000;
    let row = |s: &str, event_time_us: u64, accept_ms: u64| Row {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
        seq: 0,
        event_time_us,
        accept_ms,
        key: b"k".to_vec(),
        payload: format!(r#"{{"s":"{s}","p":1.5}}"#).into_bytes(),
        cols: vec![],
        messages: vec![],
    };
    let rows = vec![
        row("A", 2 * day, 9),
        row("A", 2 * day + 1, 9),
        row("B", 2 * day, 9),
        row("A", 0, 3 * day / 1000),
    ];
    let mut st = State::default();
    x.hold(rows, 7, &mut st);
    let got: Vec<(String, String, usize)> = (st.rows.iter())
        .map(|(p, r)| (p.key.clone().unwrap().1.unwrap(), p.dt.clone(), r.len()))
        .collect();
    let at = |k: &str, d: &str, n| (k.to_string(), d.to_string(), n);
    // (past the cap, the overflow's partition of the day it was accepted)
    let want = [
        at("A", "1970-01-03", 2),
        at(OTHER, "1970-01-01", 1),
        at(OTHER, "1970-01-04", 1),
    ];
    assert_eq!(got, want);
    assert!(
        st.rows
            .values()
            .flatten()
            .all(|r| r.cols == [Some(Val::Double(1.5))])
    );
    assert_eq!(
        (st.open, st.since, st.bytes),
        (1, Some(7), 4 * (17 + 1 + 64))
    );
}

/// Why (review of an earlier change): a day partition comes from a client's event time, so days count
/// against `max_open_partitions` as key values do: events of 10,000 days are not 10,000
/// PUTs a commit; past the cap they go to the day they were accepted.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn event_times_of_many_days_open_no_more_partitions_than_the_cap() {
    let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let more = serde_json::json!({ "max_open_partitions": 2 });
    let node = open_with(data.path(), table.path(), None, &[], more).await;
    let x = node.exporter.as_ref().unwrap();
    let day = 86_400_000_000;
    let rows = (1..=6).map(|d| Row {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
        seq: d,
        event_time_us: d * day,
        accept_ms: 9 * day / 1000,
        key: vec![],
        payload: vec![],
        cols: vec![],
        messages: vec![],
    });
    let mut st = State::default();
    x.hold(rows.collect(), 7, &mut st);
    let got: Vec<(&str, usize)> = (st.rows.iter())
        .map(|(p, r)| (&p.dt[..], r.len()))
        .collect();
    assert_eq!(
        got,
        [("1970-01-02", 1), ("1970-01-03", 1), ("1970-01-10", 4)]
    );
}

/// Why: what waits is committed once it reaches `target_file_bytes` or waited
/// `max_delay_ms`, and not before.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_commit_waits_for_its_size_or_its_delay() {
    let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let class = StreamConfig {
        export: true,
        ..Default::default()
    };
    let more = serde_json::json!({ "max_delay_ms": 60_000, "target_file_bytes": 200 });
    let node = open_with(data.path(), table.path(), None, &[("s", class)], more).await;
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    let url = format!("file://{}", table.path().display());
    let now = crate::store::now_ms();
    let mut rows = vec![];
    for seq in 0..3u64 {
        let b = Batch::encode(&log, seq, &[(seq + 1, &[b'x'; 100][..])]).unwrap();
        assert!(node.append(1, b).await.is_success());
        node.export_pass_at(now).await.unwrap();
        rows.push(scan(&url).await.unwrap().len());
    }
    node.export_pass_at(now + 60_000).await.unwrap();
    rows.push(scan(&url).await.unwrap().len());
    assert_eq!(
        rows,
        [0, 2, 2, 3],
        "164 bytes wait, 328 go, then the third by its delay"
    );
}

/// Why: a batch with no accept time on record (a `PCAP` chunk from before the node kept
/// them) is taken as accepted at its newest event, not at the epoch: it is neither under
/// `dt=1970-01-01` nor past remote retention for that alone, and it is counted.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_batch_with_no_accept_time_is_taken_at_its_newest_event_and_counted() {
    let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let node = open_with(data.path(), table.path(), None, &[], serde_json::json!({})).await;
    let x = node.exporter.as_ref().unwrap();
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    let day = 86_400_000_000;
    let b = Batch::parse(Batch::encode(&log, 0, &[(day, b"a"), (2 * day, b"b")]).unwrap()).unwrap();
    assert_eq!(b.accept_ms, None);
    assert_eq!(x.accept_of(&b, Some(5)), 5);
    assert_eq!(x.stats.untimed.load(Relaxed), 0);
    assert_eq!(x.accept_of(&b, None), 2 * day / 1000);
    assert_eq!(x.stats.untimed.load(Relaxed), 1);
    let mut m = String::new();
    x.metrics(&mut m);
    assert!(m.contains("leader0_export_untimed_total 1"), "{m}");
}

/// Why (review of an earlier change; the ExportWindow model's `at_end` and `all_times`): a pass reads a
/// stream's writer logs one after another, so it reads an event of one log accepted after
/// another log's it reads later. A copy in the later log, within the window of the first
/// log's event, is skipped although the first log's newer events were read before it, and
/// although that id was exported again a window later: the window lets go of nothing while
/// it reads, and holds every accept time of an id.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_in_a_log_read_later_is_skipped_whatever_an_earlier_log_read() {
    let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let class = StreamConfig {
        export: true,
        ..Default::default()
    };
    let more = serde_json::json!({ "dedup_window_ms": 1000 });
    let classes = [("s", class.clone()), ("t", class)];
    let node = open_with(data.path(), table.path(), None, &classes, more).await;
    let mut seqs = std::collections::HashMap::new();
    let mut append = async |stream: &str, writer: &str, key: &[u8]| {
        let log = LogId {
            stream: stream.into(),
            writer: writer.into(),
            epoch: 1,
        };
        let seq = seqs.entry(log.clone()).or_insert(0u64);
        let b = Batch::encode_keyed(&log, *seq, &[(1, key, b"{}")]).unwrap();
        assert!(node.append(1, b).await.is_success());
        *seq += 1;
    };
    // (s: writer a's x, b's copy of it, a's y a window on; t: a's z, b's copy, a's z a
    // window on: z twice, b's copy within the first's window)
    append("s", "a", b"x").await;
    append("s", "b", b"x").await;
    append("t", "a", b"z").await;
    append("t", "b", b"z").await;
    tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
    append("s", "a", b"y").await;
    append("t", "a", b"z").await;
    node.export_pass_at(crate::store::now_ms()).await.unwrap();
    let rows = scan(&format!("file://{}", table.path().display()))
        .await
        .unwrap();
    let mut got: Vec<(String, String, Vec<u8>)> = (rows.into_iter())
        .map(|(_, r)| (r.stream, r.writer, r.key))
        .collect();
    got.sort();
    let row = |s: &str, w: &str, k: &[u8]| (s.to_string(), w.to_string(), k.to_vec());
    let want = [
        row("s", "a", b"x"),
        row("s", "a", b"y"),
        row("t", "a", b"z"),
        row("t", "a", b"z"),
    ];
    assert_eq!(got, want);
}

/// Why (review of an earlier change): a backlog (`export: true` turned on over old data, a history read
/// back from `PCAP`) is never in memory whole: a pass that has read `target_file_bytes`
/// commits it and reads on from there, so no file, and nothing waiting, holds more than
/// that and one batch.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_backlog_is_committed_as_it_is_read_never_held_whole() {
    let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let class = StreamConfig {
        export: true,
        ..Default::default()
    };
    let more = serde_json::json!({ "target_file_bytes": 1000, "max_delay_ms": 60_000 });
    let node = open_with(data.path(), table.path(), None, &[("s", class)], more).await;
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    for seq in 0..50u64 {
        let b = Batch::encode(&log, seq, &[(seq + 1, &[b'x'; 100][..])]).unwrap();
        assert!(node.append(1, b).await.is_success());
    }
    let now = crate::store::now_ms();
    node.export_pass_at(now).await.unwrap();
    let url = format!("file://{}", table.path().display());
    // (164 bytes a row as counted: the seventh reaches 1000, and its file is put; the
    // fiftieth, alone, waits for its delay)
    assert_eq!(
        scan(&url).await.unwrap().len(),
        49,
        "seven files in one pass"
    );
    node.export_pass_at(now + 60_000).await.unwrap();
    assert_eq!(scan(&url).await.unwrap().len(), 50);
    let files: Vec<usize> = (walk(table.path()).into_iter())
        .filter(|f| f.ends_with(".parquet"))
        .map(|f| rows_of(std::fs::read(f).unwrap().into()).unwrap().len())
        .collect();
    assert!(
        files.len() == 8 && files.iter().all(|&n| n <= 7),
        "{files:?}"
    );
    let st = node.exporter.as_ref().unwrap().root().await;
    assert!(st.rows.is_empty() && st.bytes == 0);
}

/// Why (E3, the ExportTakeover model's `lease` off): two nodes hold one log, as a stream's
/// replicas do, and both export it to one table whoever owns it, an old owner still in
/// its pass after the lease moved: PutMode::Create of the version after the one read,
/// and a pass that is refused reads the table again, keep each event in the table once.
#[test]
fn two_nodes_exporting_one_log_keep_each_event_once() {
    let steps = prop::collection::vec((0u8..3, 1u32..3), 1..16);
    proptest!(ProptestConfig { cases: 12, ..ProptestConfig::default() }, |(steps in steps)| {
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
        rt.block_on(async {
            let (a, b, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
            let classes = [("s", StreamConfig { export: true, ..Default::default() })];
            let more = || serde_json::json!({});
            let nodes = [
                open_with(a.path(), table.path(), None, &classes, more()).await,
                open_with(b.path(), table.path(), None, &classes, more()).await,
            ];
            let log = LogId { stream: "s".into(), writer: "w".into(), epoch: 1 };
            let url = format!("file://{}", table.path().display());
            let mut seq = 0u64;
            for (what, n) in steps {
                match what {
                    // (the same batch on both, as replicas hold it)
                    0 => {
                        for _ in 0..n {
                            let b = Batch::encode(&log, seq, &[(seq + 1, b"e")]).unwrap();
                            for node in &nodes {
                                assert!(node.append(1, b.clone()).await.is_success());
                            }
                            seq += 1;
                        }
                    }
                    i => _ = nodes[i as usize - 1].export_pass_at(crate::store::now_ms()).await,
                }
                let mut got: Vec<u64> = scan(&url).await.unwrap().iter().map(|r| r.1.seq).collect();
                got.sort();
                assert!(got.windows(2).all(|w| w[0] != w[1]), "an event twice: {got:?}");
                assert!(got.iter().all(|&s| s < seq));
            }
            // (each passes until the table holds what it read, a refused pass again)
            for _ in 0..4 {
                for node in &nodes {
                    let _ = node.export_pass_at(crate::store::now_ms()).await;
                }
            }
            let mut got: Vec<u64> = scan(&url).await.unwrap().iter().map(|r| r.1.seq).collect();
            got.sort();
            assert_eq!(got, (0..seq).collect::<Vec<_>>());
        });
    });
}

/// Why (E3): a node exports a stream only while its cluster says it does (`route`: the
/// archive's first fresh node), to its tenant's table; until then the stream's logs wait
/// noted, its lag not this node's, and once it does (a takeover) they are read from the
/// table's watermark.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stream_another_node_exports_waits_and_is_read_once_this_node_does() {
    let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let class = StreamConfig {
        export: true,
        ..Default::default()
    };
    let node = open_with(
        data.path(),
        table.path(),
        None,
        &[("t1/*", class)],
        serde_json::json!({}),
    )
    .await;
    let x = node.exporter.as_ref().unwrap();
    let mine = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let m = mine.clone();
    let route = move |s: &str| {
        m.load(Relaxed)
            .then(|| (s.split('/').next().unwrap().to_string(), false))
    };
    assert!(x.route.set(Box::new(route)).is_ok());
    let log = LogId {
        stream: "t1/s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    for seq in 0..3u64 {
        let b = Batch::encode(&log, seq, &[(seq + 1, b"x")]).unwrap();
        assert!(node.append(1, b).await.is_success());
    }
    let tenant = format!("file://{}/t1", table.path().display());
    node.export_pass_at(crate::store::now_ms()).await.unwrap();
    assert!(!table.path().join("t1").exists(), "another node's");
    let lag = |x: &Exporter| {
        let mut m = String::new();
        x.metrics(&mut m);
        m.contains("leader0_export_lag_seconds 0\n")
    };
    assert!(lag(x), "no lag of a stream another node exports");
    mine.store(true, Relaxed);
    assert!(!lag(x), "this node's now, waiting");
    node.export_pass_at(crate::store::now_ms()).await.unwrap();
    let rows = scan(&tenant).await.unwrap();
    assert_eq!(
        rows.len(),
        3,
        "read once this node exports it, to its tenant's table"
    );
}

/// A route of a test: stream `mine` to its tenant's table (the part before its `/`), the
/// others to none, as a cluster says where this node is the archiver of `mine` alone.
fn route_of(mine: &'static str) -> Route {
    Box::new(move |s: &str| (s == mine).then(|| (s.split('/').next().unwrap().to_string(), false)))
}

/// Why (E3, review of an earlier change; the ExportShared model's `rebase`): a tenant's table has a
/// writer a stream, its archiver, so two nodes commit to it by design. A commit whose version
/// the other writer took reads what it missed and commits at the next: no pass fails, and
/// each event is in the table once (the reference), however the passes interleave.
#[test]
fn two_writers_of_one_table_commit_their_own_logs_and_no_pass_fails() {
    let steps = prop::collection::vec(0u8..4, 1..16);
    proptest!(ProptestConfig { cases: 12, ..ProptestConfig::default() }, |(steps in steps)| {
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
        rt.block_on(async {
            let (a, b, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
            let classes = [("t1/*", StreamConfig { export: true, ..Default::default() })];
            let more = || serde_json::json!({});
            let nodes = [
                open_with(a.path(), table.path(), None, &classes, more()).await,
                open_with(b.path(), table.path(), None, &classes, more()).await,
            ];
            let names = ["t1/a", "t1/b"];
            for (node, name) in nodes.iter().zip(names) {
                assert!(node.exporter.as_ref().unwrap().route.set(route_of(name)).is_ok());
            }
            let url = format!("file://{}/t1", table.path().display());
            let mut seqs = [0u64; 2];
            let mut steps = steps;
            // (each passes at the end, twice: the table holds every event)
            steps.extend([2, 3, 2, 3]);
            for what in steps {
                match what {
                    // (the same batch on both, as replicas hold it)
                    0 | 1 => {
                        let l = what as usize;
                        let log = LogId { stream: names[l].into(), writer: "w".into(), epoch: 1 };
                        let b = Batch::encode(&log, seqs[l], &[(seqs[l] + 1, b"e")]).unwrap();
                        for node in &nodes {
                            assert!(node.append(1, b.clone()).await.is_success());
                        }
                        seqs[l] += 1;
                    }
                    i => nodes[i as usize - 2].export_pass_at(crate::store::now_ms()).await.unwrap(),
                }
                let rows = if table.path().join("t1").exists() { scan(&url).await.unwrap() } else { vec![] };
                let mut got: Vec<(String, u64)> = rows.iter().map(|r| (r.1.stream.clone(), r.1.seq)).collect();
                got.sort();
                assert!(got.windows(2).all(|w| w[0] != w[1]), "an event twice: {got:?}");
            }
            let mut got: Vec<(String, u64)> = scan(&url).await.unwrap().iter().map(|r| (r.1.stream.clone(), r.1.seq)).collect();
            got.sort();
            let want: Vec<(String, u64)> = (0..2).flat_map(|l| (0..seqs[l]).map(move |s| (names[l].to_string(), s))).collect();
            assert_eq!(got, want);
        });
    });
}

/// Why (E3, review of an earlier change; the ExportShared model's `note_held`): a node restarted while
/// another node exports a stream it holds knows nothing noted; once it takes the stream
/// over, the stream's tail is read from the table's watermark, though nothing is appended
/// to it again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_restarted_takes_over_a_stream_s_tail_with_no_append_after() {
    let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let classes = [(
        "t1/*",
        StreamConfig {
            export: true,
            ..Default::default()
        },
    )];
    let node = open_with(
        data.path(),
        table.path(),
        None,
        &classes,
        serde_json::json!({}),
    )
    .await;
    let log = LogId {
        stream: "t1/s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    for seq in 0..3u64 {
        let b = Batch::encode(&log, seq, &[(seq + 1, b"x")]).unwrap();
        assert!(node.append(1, b).await.is_success());
    }
    drop(node);
    let node = open_with(
        data.path(),
        table.path(),
        None,
        &classes,
        serde_json::json!({}),
    )
    .await;
    let x = node.exporter.as_ref().unwrap();
    let mine = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let m = mine.clone();
    let route = move |s: &str| m.load(Relaxed).then(|| (s[..2].to_string(), false));
    assert!(x.route.set(Box::new(route)).is_ok());
    node.export_pass_at(crate::store::now_ms()).await.unwrap();
    mine.store(true, Relaxed);
    node.export_pass_at(crate::store::now_ms()).await.unwrap();
    let tenant = format!("file://{}/t1", table.path().display());
    assert_eq!(scan(&tenant).await.unwrap().len(), 3, "the tail taken over");
}

/// Why: every append is noted for the export (`LocalNode::durable`), the logs of streams no
/// export class names among them; a pass settles those at once, so none waits for ever.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_log_of_no_export_class_waits_no_pass() {
    let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let class = StreamConfig {
        export: true,
        ..Default::default()
    };
    let node = open_with(
        data.path(),
        table.path(),
        None,
        &[("s", class)],
        serde_json::json!({}),
    )
    .await;
    let log = LogId {
        stream: "other".into(),
        writer: "w".into(),
        epoch: 1,
    };
    let b = Batch::encode(&log, 0, &[(1, b"x")]).unwrap();
    assert!(node.append(1, b).await.is_success());
    let x = node.exporter.as_ref().unwrap();
    assert!(!x.dirty.all().is_empty(), "noted");
    node.export_pass_at(crate::store::now_ms()).await.unwrap();
    assert!(x.dirty.all().is_empty(), "settled");
}

/// Why (E3, review of an earlier change): a pass that fails settles none of the logs of its table, so
/// the export's lag goes on growing while the store is down; and it is counted.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_pass_leaves_its_logs_waiting_and_its_lag_growing() {
    let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let class = StreamConfig {
        export: true,
        ..Default::default()
    };
    let node = open_with(
        data.path(),
        table.path(),
        None,
        &[("s", class)],
        serde_json::json!({}),
    )
    .await;
    let x = node.exporter.as_ref().unwrap();
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    let b = Batch::encode(&log, 0, &[(1, b"x")]).unwrap();
    assert!(node.append(1, b).await.is_success());
    x.dirty.note_at(&log, crate::store::now_ms() - 5000);
    x.faults.lock().fail_commit = true;
    assert!(node.export_pass_at(crate::store::now_ms()).await.is_err());
    assert_eq!(x.stats.failures.load(Relaxed), 1);
    let mut m = String::new();
    x.metrics(&mut m);
    let lag = m
        .lines()
        .find_map(|l| l.strip_prefix("leader0_export_lag_seconds "));
    let lag: f64 = lag.unwrap().parse().unwrap();
    assert!(lag >= 5.0, "the log still waits: {m}");
}

/// Why (E3, review of an earlier change): on a cluster every table is under the export's url, each in
/// a directory of its own (`_`: the streams of no tenant), so none nests inside another (a
/// VACUUM of one would take the others' files), and a table no stream goes to is not made.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cluster_s_tables_sit_side_by_side_and_one_no_stream_goes_to_is_not_made() {
    let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let class = StreamConfig {
        export: true,
        ..Default::default()
    };
    let node = open_with(
        data.path(),
        table.path(),
        None,
        &[("*", class)],
        serde_json::json!({}),
    )
    .await;
    let x = node.exporter.as_ref().unwrap();
    let mine = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let m = mine.clone();
    let route = move |s: &str| {
        m.load(Relaxed)
            .then(|| (s.split_once('/').map_or("_", |t| t.0).to_string(), false))
    };
    assert!(x.route.set(Box::new(route)).is_ok());
    for stream in ["s", "t1/s"] {
        let log = LogId {
            stream: stream.into(),
            writer: "w".into(),
            epoch: 1,
        };
        let b = Batch::encode(&log, 0, &[(1, b"x")]).unwrap();
        assert!(node.append(1, b).await.is_success());
    }
    node.export_pass_at(crate::store::now_ms()).await.unwrap();
    assert_eq!(walk(table.path()), Vec::<String>::new(), "no table");
    mine.store(true, Relaxed);
    node.export_pass_at(crate::store::now_ms()).await.unwrap();
    assert!(
        !table.path().join("_delta_log").exists(),
        "no table at the url"
    );
    for t in ["_", "t1"] {
        let url = format!("file://{}/{t}", table.path().display());
        assert_eq!(scan(&url).await.unwrap().len(), 1, "{t}");
    }
}

/// Why (E3, review of an earlier change): a deleted tenant's table is emptied by its streams' exporter
/// (each file removed, then deleted from the store), what its streams held since is not
/// written, and their logs wait no more.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_deleted_tenant_s_table_is_emptied_and_its_logs_settled() {
    let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let class = StreamConfig {
        export: true,
        ..Default::default()
    };
    let more = serde_json::json!({ "compact_grace_ms": 0 });
    let node = open_with(data.path(), table.path(), None, &[("t1/*", class)], more).await;
    let x = node.exporter.as_ref().unwrap();
    let gone = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let g = gone.clone();
    let route = move |_: &str| Some(("t1".to_string(), g.load(Relaxed)));
    assert!(x.route.set(Box::new(route)).is_ok());
    let log = LogId {
        stream: "t1/s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    let append = |seq: u64| {
        let node = node.clone();
        let log = log.clone();
        async move {
            let b = Batch::encode(&log, seq, &[(seq + 1, b"x")]).unwrap();
            assert!(node.append(1, b).await.is_success());
        }
    };
    append(0).await;
    node.export_pass_at(crate::store::now_ms()).await.unwrap();
    let tenant = format!("file://{}/t1", table.path().display());
    assert_eq!(scan(&tenant).await.unwrap().len(), 1);
    gone.store(true, Relaxed);
    append(1).await;
    node.export_pass_at(crate::store::now_ms()).await.unwrap();
    node.export_pass_at(crate::store::now_ms()).await.unwrap();
    assert_eq!(scan(&tenant).await.unwrap().len(), 0, "emptied");
    let parquet = walk(table.path())
        .into_iter()
        .filter(|f| f.ends_with(".parquet"));
    assert_eq!(parquet.count(), 0, "its files deleted from the store");
    assert!(x.dirty.all().is_empty(), "its logs wait no more");
}

fn walk(d: &std::path::Path) -> Vec<String> {
    let mut out = vec![];
    for e in std::fs::read_dir(d).unwrap().flatten() {
        let p = e.path();
        if p.is_dir() {
            out.extend(walk(&p));
        } else {
            out.push(p.display().to_string());
        }
    }
    out
}

/// Why: a pass that loaded its table notes no log again. `State::loaded` was set by the
/// Iceberg pass alone, so a Delta export noted every held log on every pass.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_delta_pass_that_loaded_its_table_is_loaded() {
    let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let node = open_with(
        data.path(),
        table.path(),
        None,
        &[(
            "s",
            StreamConfig {
                export: true,
                ..Default::default()
            },
        )],
        serde_json::json!({}),
    )
    .await;
    node.export_pass_at(crate::store::now_ms()).await.unwrap();
    let x = node.exporter.as_ref().unwrap();
    let states = x.state.lock().await;
    assert!(!states.is_empty() && states.values().all(|s| s.loaded));
}

/// Why (mutants of an earlier change): what waits is counted with its messages, each its content and
/// 64 bytes, as its payload and key are: what triggers a commit at `target_file_bytes`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_waits_is_counted_with_its_messages() {
    let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let node = open_with(
        data.path(),
        table.path(),
        None,
        &[(
            "s",
            StreamConfig {
                export: true,
                ..Default::default()
            },
        )],
        serde_json::json!({}),
    )
    .await;
    let x = node.exporter.as_ref().unwrap();
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    let mut r = row(&log, 0, 1, 1, b"key".to_vec(), b"payload".to_vec());
    r.messages = vec![
        Message {
            hash: 1,
            role: None,
            content: "abcd".into(),
            first_seen_ns: 0,
            conversation_id: None
        };
        2
    ];
    let mut st = State::default();
    x.hold(vec![r], 7, &mut st);
    assert_eq!(st.bytes, (7 + 3 + 64) + 2 * (4 + 64));
}

/// Why (E5, the ExportCompact model's `live_check`, on every build): a compaction refused
/// because another node committed meanwhile reads the versions it missed, and finding a
/// file it merges no longer live (the other node merged it) drops its own merge.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_merge_of_files_another_node_merged_is_dropped() {
    let (a, b, table) = (
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
    );
    let classes = [(
        "s",
        StreamConfig {
            export: true,
            ..Default::default()
        },
    )];
    let more =
        |files: u64| serde_json::json!({ "compact_files": files, "compact_grace_ms": 60_000 });
    let na = open_with(a.path(), table.path(), None, &classes, more(0)).await;
    let nb = open_with(b.path(), table.path(), None, &classes, more(3)).await;
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    for seq in 0..3u64 {
        let b = Batch::encode(&log, seq, &[(seq + 1, b"e")]).unwrap();
        for node in [&na, &nb] {
            assert!(node.append(1, b.clone()).await.is_success());
        }
        // (A commits the first two; B the third, then merges all three)
        let node = if seq < 2 { &na } else { &nb };
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
    }
    let url = format!("file://{}", table.path().display());
    assert_eq!(live_files(&url).await.unwrap().len(), 1, "B merged");
    let x = na.exporter.as_ref().unwrap();
    let mut states = x.state.lock().await;
    let st = states.get_mut("_").unwrap();
    let picked: Vec<(String, File)> = (st.table.as_ref().unwrap().files.iter())
        .map(|(p, f)| (p.clone(), f.clone()))
        .collect();
    assert_eq!(picked.len(), 2, "A's view, before B's merge");
    let dir = picked[0].0.rsplit_once('/').unwrap().0.to_string();
    // (first overtaken by a delete: dropped before its commit, the table as it was)
    x.faults.lock().overtaken = 1;
    let now = crate::store::now_ms();
    x.merge(&na, st, &dir, picked.clone(), now).await.unwrap();
    assert_eq!(st.table.as_ref().unwrap().files.len(), 2, "no commit");
    x.merge(&na, st, &dir, picked, crate::store::now_ms())
        .await
        .unwrap();
    drop(states);
    assert_eq!(live_files(&url).await.unwrap().len(), 1);
    let mut seqs: Vec<u64> = scan(&url).await.unwrap().iter().map(|r| r.1.seq).collect();
    seqs.sort();
    assert_eq!(seqs, [0, 1, 2], "each event once");
}

/// Why (mutants of an earlier change's review): a checkpoint keeps the tombstones of files removed
/// within `compact_grace_ms`, as a reader of the version before still reads them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_checkpoint_keeps_the_tombstones_within_their_grace() {
    let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let classes = [(
        "s",
        StreamConfig {
            export: true,
            ..Default::default()
        },
    )];
    let more = serde_json::json!({ "compact_files": 2, "checkpoint_interval": 1, "compact_grace_ms": 60_000 });
    let node = open_with(data.path(), table.path(), None, &classes, more).await;
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    for seq in 0..2u64 {
        let b = Batch::encode(&log, seq, &[(seq + 1, b"e")]).unwrap();
        assert!(node.append(1, b).await.is_success());
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
    }
    let dir = table.path().join("_delta_log");
    let newest = (std::fs::read_dir(&dir).unwrap())
        .filter_map(|e| {
            let n = e.unwrap().file_name().into_string().unwrap();
            n.strip_suffix(".checkpoint.parquet")?.parse::<u64>().ok()
        })
        .max()
        .unwrap();
    let cp = std::fs::read(dir.join(format!("{newest:020}.checkpoint.parquet"))).unwrap();
    let t = Table::of_checkpoint(Bytes::from(cp), newest).unwrap();
    assert_eq!(
        (t.files.len(), t.removed.len()),
        (1, 2),
        "the merge's two, within grace"
    );
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 24, ..ProptestConfig::default() })]
    #[test]
    fn the_export_takes_the_reference_s_steps(steps in prop::collection::vec(step(), 1..14)) {
        tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap().block_on(run(steps));
    }
}
