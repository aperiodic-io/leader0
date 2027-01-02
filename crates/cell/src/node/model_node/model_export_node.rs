//! The export's tables against nodes that write them, ported from
//! `crates/node/src/export_tests/model_export.rs` to a cell's node (#383). A cell's delete floors
//! a stream above every epoch it holds, so a delete learnt late is a second node (its own
//! cell, told of nothing) that writes the next epoch.

use super::rig::Rig;
use super::*;
use crate::export::Cell;
use leader0_export::export::*;
use std::collections::BTreeMap;
use std::sync::atomic::Ordering::Relaxed;

/// The export's config of the old tests, but its table's url and format.
fn extra() -> serde_json::Value {
    serde_json::json!({
        "timeout_ms": 120_000,
        "max_delay_ms": 0,
        "dedup_window_ms": 3_600_000,
        "compact_grace_ms": 0,
        "key": { "name": "k", "from": "dedup_key" },
        "columns": [{ "name": "n", "from": { "json": "/n" }, "type": "long" }],
        "max_open_partitions": 1,
        "compact_files": 2,
        "checkpoint_interval": 2,
    })
}

/// `extra`'s fields over the config above.
fn config(more: serde_json::Value) -> serde_json::Value {
    let mut x = extra();
    for (k, v) in more.as_object().into_iter().flatten() {
        x[k] = v.clone();
    }
    x
}

fn node(table: Option<&std::path::Path>, more: serde_json::Value) -> Rig<Cell> {
    Rig::open("delta", config(more), &["s"], table)
}

/// The reference: each event appended, by epoch, sequence, key and payload.
type Event = (u64, u64, Vec<u8>, Vec<u8>);

/// Appends the event `seq` of the writer's log of `epoch`, and passes.
fn export_of(n: &mut Rig<Cell>, epoch: u64, seq: u64) -> Event {
    let id = LogId {
        stream: "s".into(),
        writer: format!("w{epoch}"),
        epoch,
    };
    let payload = format!("{{\"n\":{seq}}}").into_bytes();
    let at = 1_796_428_800_000_000 + seq;
    let b = Batch::encode_keyed(&id, seq, &[(at, b"", &payload)]).unwrap();
    n.put_on(&id, &b, seq, 1);
    n.pass();
    (epoch, seq, vec![], payload)
}

fn table(n: &Rig<Cell>) -> Vec<Event> {
    let rows =
        n.rt.block_on(scan(&format!("file://{}", n.table.display())))
            .unwrap();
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

/// The Delta log's commits at or below its last checkpoint deleted, as Delta's log
/// cleanup does: a reader must start from the checkpoint.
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

/// Two nodes that export to one table, each its own writer's log: `a` read it, then `b`
/// committed on, and the log was cleaned up to `b`'s checkpoint, the last commit `a` read
/// left there if `kept` (its delete failed, or is yet to come). With what was appended.
fn cleaned_up(kept: bool) -> (Rig<Cell>, Rig<Cell>, Vec<Event>) {
    let more = serde_json::json!({ "compact_files": 0 });
    let mut a = node(None, more.clone());
    let mut b = node(Some(&a.table.clone()), more);
    let mut sent = vec![];
    for seq in 0..2 {
        sent.push(export_of(&mut a, 1, seq));
    }
    for seq in 0..5 {
        sent.push(export_of(&mut b, 2, seq));
    }
    let last = a.table.join("_delta_log").join(format!("{:020}.json", 2));
    let bytes = std::fs::read(&last).unwrap();
    clean_log(&a.table);
    assert!(!last.exists());
    if kept {
        std::fs::write(&last, bytes).unwrap();
    }
    (a, b, sent)
}

/// Why (the ExportShared model's `look`): Delta's log cleanup deletes the commits that a
/// checkpoint covers. A node that slept through it finds the version after its last free,
/// and what it commits there no reader finds.
#[test]
fn a_commit_after_the_log_was_cleaned_up_is_in_the_table() {
    for kept in [false, true] {
        let (mut a, _b, mut sent) = cleaned_up(kept);
        for seq in 2..4 {
            sent.push(export_of(&mut a, 1, seq));
        }
        sent.sort();
        assert_eq!(table(&a), sent, "{kept}");
        assert_eq!(a.x.stats.failures.load(Relaxed), 0);
    }
}

/// Why: a merge is a commit too, and the files it removes are deleted after.
#[test]
fn a_merge_after_the_log_was_cleaned_up_is_in_the_table() {
    let (mut a, _b, mut sent) = cleaned_up(false);
    a.serve(|rt, x, host| {
        rt.block_on(async {
            let mut states = x.state.lock().await;
            let st = states.get_mut("_").unwrap();
            let picked: Vec<_> = st.table.clone().unwrap().files.into_iter().collect();
            assert_eq!(picked.len(), 2);
            let dir = picked[0].0.rsplit_once('/').unwrap().0.to_string();
            let now = leader0_wire::cursor::now_ms();
            x.merge(host, st, &dir, picked, now).await.unwrap();
            let now = leader0_wire::cursor::now_ms();
            x.purge(&x.prefix, st.table.as_mut(), now).await.unwrap();
        })
    });
    sent.sort();
    assert_eq!(table(&a), sent);
    let x = &a.x;
    assert_eq!(
        a.rt.block_on(x.read_log_table(&x.prefix))
            .unwrap()
            .files
            .len(),
        6
    );
}

/// Why: what a store fails to answer may be there at the next pass, and a file is left only
/// for what is wrong with the file itself.
#[test]
fn a_store_s_failure_leaves_no_file() {
    let cfg = serde_json::from_value(config(serde_json::json!({ "url": "file:///t" }))).unwrap();
    let x = Exporter::open(&cfg).unwrap();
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
#[test]
fn a_node_writes_no_other_node_s_stream_again() {
    let mut n = node(None, serde_json::json!({ "compact_files": 0 }));
    let mine = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true));
    let m = mine.clone();
    let route = move |_: &str| m.load(Relaxed).then(|| ("_".to_string(), false));
    assert!(n.x.route.set(Box::new(route)).is_ok());
    export_of(&mut n, 1, 0);
    let floor = n.delete("s");
    n.pass();
    assert_eq!(n.serve(|_, x, host| x.own_floor(host, "s")), floor);
    mine.store(false, Relaxed);
    let got = n.serve(|_, x, host| (x.own_floor(host, "s"), x.floor(host, "s")));
    assert_eq!(got, (0, floor));
}

/// Why (the ExportShared model's `rebase`): the look before a commit does not hold the
/// version. Another writer that takes it in between refuses the commit, which goes at the
/// next; a store's failure is an error, never a commit said to be there or refused.
#[test]
fn a_version_taken_after_the_look_refuses_the_commit() {
    use super::model_iceberg::{Fault, ScriptStore};
    use object_store::path::Path;
    let rt = tokio::runtime::Runtime::new().unwrap();
    let cfg: ExportConfig =
        serde_json::from_value(config(serde_json::json!({ "url": "file:///t" }))).unwrap();
    let (mut x, store) = (Exporter::open(&cfg).unwrap(), ScriptStore::new());
    x.store = std::sync::Arc::new(store.clone());
    let at = Path::from("t");
    rt.block_on(async {
        let mut t = x
            .replay(&at, cfg.schema_string(), cfg.layout())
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
    });
}

fn node_in(format: &str, table: Option<&std::path::Path>, compact: u64) -> Rig<Cell> {
    let more = config(serde_json::json!({ "compact_files": compact }));
    Rig::open(format, more, &["s"], table)
}

/// The table's rows' epochs.
fn epochs(n: &Rig<Cell>) -> Vec<u64> {
    let url = format!("file://{}", n.table.display());
    let rows = match n.format.as_str() {
        "delta" => n.rt.block_on(scan(&url)).unwrap(),
        _ => n.rt.block_on(scan_iceberg(&url)).unwrap(),
    };
    let mut out: Vec<u64> = rows.iter().map(|r| r.1.epoch).collect();
    out.sort();
    out
}

/// Event `seq` of the writer's log of `epoch`, given to the node and not yet passed.
fn put_of(n: &mut Rig<Cell>, epoch: u64, seq: u64) {
    let id = LogId {
        stream: "s".into(),
        writer: format!("w{epoch}"),
        epoch,
    };
    let b = Batch::encode_keyed(&id, seq, &[(1_796_428_800_000_000, b"", b"{}")]).unwrap();
    n.put_on(&id, &b, seq, 1);
}

/// Why (the ExportCompactor model's `repair`): a node may learn of a delete after it wrote
/// the stream's rows in a file with a later writer's, a commit's own or a merge's. `follow`
/// removes no file whose newest row is live: the deleted ones go too, whether the node merges
/// files or not, once, and what is live stays. (A cell's delete floors the stream above every
/// epoch it holds, so the node that writes the later epochs is another, told of nothing.)
#[test]
fn deleted_rows_in_a_file_with_newer_ones_leave_the_table() {
    for (format, compact) in [("delta", 2), ("iceberg", 2), ("delta", 0), ("iceberg", 0)] {
        let mut a = node_in(format, None, compact);
        let mut b = node_in(format, Some(&a.table.clone()), compact);
        // (b writes the epochs 1 to 3, a file of all three, unless it merges)
        for epoch in [1, 2, 3] {
            put_of(&mut b, epoch, 0);
            if compact > 0 {
                b.pass();
            }
        }
        b.pass();
        assert_eq!(epochs(&b), [1, 2, 3], "{format} {compact}");
        let before = a.x.stats.compactions.load(Relaxed);
        // (a holds the epoch 1, and deletes: the floor is 2)
        put_of(&mut a, 1, 0);
        assert_eq!(a.delete("s"), 2);
        a.pass();
        a.pass();
        assert_eq!(epochs(&a), [2, 3], "{format} {compact}");
        // (and the epoch 2: the floor is 3)
        put_of(&mut a, 2, 0);
        assert_eq!(a.delete("s"), 3);
        a.pass();
        a.pass();
        assert_eq!(epochs(&a), [3], "{format} {compact}");
        let after = a.x.stats.compactions.load(Relaxed);
        assert_eq!(after, before + 2, "each once: {format} {compact}");
    }
}

fn walk(d: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut out = vec![];
    for e in std::fs::read_dir(d).unwrap() {
        let p = e.unwrap().path();
        if p.is_dir() {
            out.extend(walk(&p));
        } else {
            out.push(p);
        }
    }
    out
}

/// Why: a file that holds deleted rows and does not read (damaged, longer than its table
/// says, gone) is left, and holds up nothing else: no pass fails, which would read every
/// waiting row again, the other files' deleted rows go, and other rows are exported.
#[test]
fn a_file_with_deleted_rows_that_does_not_read_is_left() {
    // (and where the node merges files too, once the partition holds enough)
    for (format, how, compact) in ["delta", "iceberg"]
        .into_iter()
        .flat_map(|f| (0..3).flat_map(move |how| [(f, how, 0), (f, how, 3)]))
    {
        let mut b = node_in(format, None, compact);
        let mut a = node_in(format, Some(&b.table.clone()), compact);
        // (two days: a file each, of both epochs)
        let append = |b: &mut Rig<Cell>, epoch: u64, seq: u64| {
            let id = LogId {
                stream: "s".into(),
                writer: format!("w{epoch}"),
                epoch,
            };
            let at = 1_796_428_800_000_000;
            let days: [(u64, &[u8], &[u8]); 2] =
                [(at, b"", b"{}"), (at + 86_400_000_000, b"", b"{}")];
            let batch = Batch::encode_keyed(&id, seq, &days).unwrap();
            b.put_on(&id, &batch, seq, 2);
        };
        append(&mut b, 1, 0);
        append(&mut b, 5, 0);
        b.pass();
        let dir = b.table.clone();
        let of_table = |p: &&std::path::PathBuf| {
            let p = p.to_string_lossy();
            p.ends_with(".parquet") && !p.contains("_delta_log")
        };
        let all = walk(&dir);
        let files: Vec<_> = all.iter().filter(of_table).collect();
        assert_eq!(files.len(), 2, "{format}");
        let bad = files[0].clone();
        let whole = std::fs::read(&bad).unwrap();
        match how {
            0 => std::fs::write(&bad, b"no Parquet").unwrap(),
            1 => std::fs::write(&bad, [&whole[..], b"longer"].concat()).unwrap(),
            _ => std::fs::remove_file(&bad).unwrap(),
        }
        // (a holds the epoch 4: its delete says the floor, 5)
        put_of(&mut a, 4, 0);
        assert_eq!(a.delete("s"), 5);
        a.pass();
        for seq in [2, 4, 6, 8] {
            append(&mut b, 5, seq);
            b.pass();
            a.pass();
        }
        assert_eq!(a.x.unread.lock().len(), 1, "{format} {how} {compact}");
        std::fs::write(&bad, whole).unwrap();
        let want = [vec![1], vec![5; 10]].concat();
        assert_eq!(epochs(&a), want, "{format} {how} {compact}");
    }
}

/// Why: a file another node wrote again, and deleted since, is none that does not read: a node
/// whose table is older reads what it missed, and leaves nothing.
#[test]
fn a_file_another_node_wrote_again_is_not_left() {
    // (`w` writes the epochs 1 and 5; `a` and `b` hold the epoch 4, and delete: the floor is 5)
    let mut w = node(None, serde_json::json!({}));
    let table = w.table.clone();
    let mut nodes = [
        node(Some(&table), serde_json::json!({})),
        node(Some(&table), serde_json::json!({})),
    ];
    for epoch in [1, 5] {
        put_of(&mut w, epoch, 0);
    }
    w.pass();
    assert_eq!(epochs(&w), [1, 5]);
    // (each says the floor or reads it, and its rewrite is dropped)
    for n in &mut nodes {
        put_of(n, 4, 0);
        assert_eq!(n.delete("s"), 5);
        n.x.faults.lock().overtaken = 1;
        n.pass();
    }
    assert_eq!(epochs(&w), [1, 5]);
    // (the first writes it again, then deletes it)
    for i in [0, 0, 1] {
        std::thread::sleep(Duration::from_millis(2));
        nodes[i].pass();
        assert!(nodes[i].x.unread.lock().is_empty());
    }
    assert_eq!(epochs(&w), [5]);
}
