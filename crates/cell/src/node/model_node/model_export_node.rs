//! The export's tables against nodes that write them, ported from
//! `crates/node/src/export_tests/model_export.rs` to a cell's node (#383). A cell's delete floors
//! a stream above every epoch it holds, so a delete learnt late is a second node (its own
//! cell, told of nothing) that writes the next epoch.

use super::rig::Rig;
use super::*;
use crate::export::Cell;
use leader0_export::export::*;
use leader0_export::export::{File, Table};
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

/// Why: a commit whose version another writer took (the model's `create`) reads the other's
/// commit and commits at the next version (ExportShared's `rebase`); one that moved a log this
/// node read is refused (`txn_check`), and the next pass reads the table again. (What a cell
/// adds, the export thread's own passes and the config refusals, is in `model_export.rs`.)
#[test]
fn a_version_taken_is_read_again() {
    let mut n = Rig::with("delta", serde_json::json!({}));
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    let put = |n: &mut Rig<Cell>, seq: u64, body: &[u8]| {
        let b = Batch::encode(&log, seq, &[(seq, body)]).unwrap();
        n.put_on(&log, &b, seq, 1);
    };
    let next = |n: &Rig<Cell>| {
        n.rt.block_on(async { n.x.state.lock().await["_"].table.as_ref().unwrap().next })
    };
    let wrote = |n: &Rig<Cell>, app: &str, version: u64| {
        let theirs = encode(&[Action {
            txn: Some(Txn {
                app_id: app.into(),
                version,
                last_updated: None,
            }),
            ..Default::default()
        }]);
        let at = n.table.join(format!("_delta_log/{:020}.json", next(n)));
        std::fs::write(at, theirs).unwrap();
    };
    let url = format!("file://{}", n.table.display());
    put(&mut n, 0, b"a");
    n.pass();
    // another writer takes the next version
    wrote(&n, "theirs", 7);
    put(&mut n, 1, b"b");
    // (a batch waits for a pass: the lag says how long; the node's note of it is the test's)
    n.x.dirty.note_at(&log, leader0_wire::cursor::now_ms() - 5);
    let mut m = String::new();
    n.x.metrics(&mut m);
    let lag = m
        .lines()
        .find(|l| l.starts_with("leader0_export_lag_seconds "));
    let lag: f64 = lag.unwrap().split(' ').nth(1).unwrap().parse().unwrap();
    assert!(lag > 0.0, "{m}");
    // (caught up: the version after theirs, and no pass failed)
    n.pass();
    let mut seqs: Vec<u64> = (n.rt.block_on(scan(&url)).unwrap().iter())
        .map(|r| r.1.seq)
        .collect();
    seqs.sort();
    assert_eq!(seqs, [0, 1]);
    let theirs =
        n.rt.block_on(async { n.x.state.lock().await["_"].table.clone().unwrap().txns });
    assert_eq!(theirs.get("theirs"), Some(&7));
    assert_eq!(n.x.stats.failures.load(Relaxed), 0);
    // a version that moved the watermark of a log this node read (another node exported
    // it meanwhile): what it read goes, and the table is read again
    put(&mut n, 2, b"c");
    wrote(&n, &app_id(&log), 3);
    let e = n.try_pass_at(leader0_wire::cursor::now_ms()).unwrap_err();
    assert!(format!("{e:#}").contains("another node"), "{e:#}");
    n.pass();
    assert_eq!(
        n.rt.block_on(scan(&url)).unwrap().len(),
        2,
        "seq 2 is the other's"
    );
    assert_eq!(n.x.stats.failures.load(Relaxed), 1);
}

fn w_log(stream: &str, writer: &str) -> LogId {
    LogId {
        stream: stream.into(),
        writer: writer.into(),
        epoch: 1,
    }
}

fn seqs(n: &Rig<Cell>) -> Vec<u64> {
    let url = format!("file://{}", n.table.display());
    let mut got: Vec<u64> = (n.rt.block_on(scan(&url)).unwrap().iter())
        .map(|r| r.1.seq)
        .collect();
    got.sort();
    got
}

/// Why: a commit the store refuses (not a version taken: its own error) fails the pass,
/// which forgets what it read; once the store takes commits again, the table holds every
/// row once (the file put before the refusal an orphan).
#[test]
fn a_commit_the_store_refuses_is_made_again_once_it_takes_it() {
    let mut n = Rig::with("delta", serde_json::json!({}));
    let l = w_log("s", "w");
    let put = |n: &mut Rig<Cell>, seq: u64, at: u64, body: &[u8]| {
        n.put_on(&l, &Batch::encode(&l, seq, &[(at, body)]).unwrap(), seq, 1);
    };
    put(&mut n, 0, 0, b"a");
    n.pass();
    // (the log's directory a file: a commit's PUT fails, as a store that refuses it)
    let (dir, aside) = (n.table.join("_delta_log"), n.table.join("aside"));
    std::fs::rename(&dir, &aside).unwrap();
    std::fs::write(&dir, b"not a directory").unwrap();
    put(&mut n, 1, 1, b"b");
    let e = n.try_pass_at(leader0_wire::cursor::now_ms()).unwrap_err();
    assert!(!format!("{e:#}").contains("taken"), "{e:#}");
    let files = |n: &Rig<Cell>| -> BTreeMap<std::path::PathBuf, Vec<u8>> {
        let all = walk(&n.table).into_iter();
        let all = all.filter(|f| f.to_string_lossy().ends_with(".parquet"));
        all.map(|f| (f.clone(), std::fs::read(f).unwrap()))
            .collect()
    };
    let orphaned = files(&n);
    std::fs::remove_file(&dir).unwrap();
    std::fs::rename(&aside, &dir).unwrap();
    // (an event of the same time: the file's times are the orphan's)
    put(&mut n, 2, 1, b"c");
    n.pass();
    assert_eq!(seqs(&n), [0, 1, 2]);
    // (the commit made again, at the same version, a superset, puts a file of its own: the
    // orphan, which a late commit of the first attempt may still name, is as it was put)
    let now = files(&n);
    assert!(
        orphaned.iter().all(|(f, b)| now.get(f) == Some(b)),
        "an orphan rewritten"
    );
    assert_eq!(now.len(), orphaned.len() + 1);
}

/// Why: a commit with nothing to say (no file, no remove, no watermark moved) writes no
/// version: an empty commit is no Delta commit, and the replay would refuse it.
#[test]
fn a_commit_with_nothing_to_say_writes_no_version() {
    let mut n = Rig::with("delta", serde_json::json!({}));
    n.pass();
    let next = n.serve(|rt, x, host| {
        rt.block_on(async {
            let mut st = x.root().await;
            let next = st.table.as_ref().unwrap().next;
            let now = leader0_wire::cursor::now_ms();
            x.commit(host, &mut st, vec![], now).await.unwrap();
            assert_eq!(st.table.as_ref().unwrap().next, next);
            next
        })
    });
    let commits = std::fs::read_dir(n.table.join("_delta_log"))
        .unwrap()
        .count() as u64;
    assert_eq!(commits, next);
    // (a log waiting 5 s is 5 s of lag)
    n.x.dirty
        .note_at(&w_log("s", "w"), leader0_wire::cursor::now_ms() - 5000);
    let mut m = String::new();
    n.x.metrics(&mut m);
    let lag: f64 = (m.lines())
        .find_map(|l| l.strip_prefix("leader0_export_lag_seconds "))
        .unwrap()
        .parse()
        .unwrap();
    assert!((5.0..60.0).contains(&lag), "{lag}");
}

/// Why: what waits is committed once it reaches `target_file_bytes` or waited
/// `max_delay_ms`, and not before.
#[test]
fn a_commit_waits_for_its_size_or_its_delay() {
    let more = serde_json::json!({ "max_delay_ms": 60_000, "target_file_bytes": 200 });
    let mut n = Rig::with("delta", more);
    let l = w_log("s", "w");
    let now = leader0_wire::cursor::now_ms();
    let mut rows = vec![];
    for seq in 0..3u64 {
        let b = Batch::encode(&l, seq, &[(seq + 1, &[b'x'; 100][..])]).unwrap();
        n.put_on(&l, &b, seq, 1);
        n.pass_at(now);
        rows.push(seqs(&n).len());
    }
    n.pass_at(now + 60_000);
    rows.push(seqs(&n).len());
    assert_eq!(
        rows,
        [0, 2, 2, 3],
        "164 bytes wait, 328 go, then the third by its delay"
    );
}

/// Why: a batch with no accept time on record (a `PCAP` chunk from before the node kept
/// them) is taken as accepted at its newest event, not at the epoch: it is neither under
/// `dt=1970-01-01` nor past remote retention for that alone, and it is counted.
#[test]
fn a_batch_with_no_accept_time_is_taken_at_its_newest_event_and_counted() {
    let n = Rig::with("delta", serde_json::json!({}));
    let x = &n.x;
    let day = 86_400_000_000;
    let l = w_log("s", "w");
    let b = Batch::parse(Batch::encode(&l, 0, &[(day, b"a"), (2 * day, b"b")]).unwrap()).unwrap();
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
#[test]
fn a_copy_in_a_log_read_later_is_skipped_whatever_an_earlier_log_read() {
    let more = serde_json::json!({ "dedup_window_ms": 1000 });
    let mut n = Rig::open("delta", more, &["s", "t"], None);
    let mut seq = std::collections::HashMap::new();
    let mut append = |n: &mut Rig<Cell>, stream: &str, writer: &str, key: &[u8]| {
        let l = w_log(stream, writer);
        let s = seq.entry(l.clone()).or_insert(0u64);
        let b = Batch::encode_keyed(&l, *s, &[(1, key, b"{}")]).unwrap();
        n.put_on(&l, &b, *s, 1);
        *s += 1;
    };
    // (s: writer a's x, b's copy of it, a's y a window on; t: a's z, b's copy, a's z a
    // window on: z twice, b's copy within the first's window)
    append(&mut n, "s", "a", b"x");
    append(&mut n, "s", "b", b"x");
    append(&mut n, "t", "a", b"z");
    append(&mut n, "t", "b", b"z");
    std::thread::sleep(Duration::from_millis(1100));
    append(&mut n, "s", "a", b"y");
    append(&mut n, "t", "a", b"z");
    n.pass();
    let url = format!("file://{}", n.table.display());
    let rows = n.rt.block_on(scan(&url)).unwrap();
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
#[test]
fn a_backlog_is_committed_as_it_is_read_never_held_whole() {
    let more = serde_json::json!({ "target_file_bytes": 1000, "max_delay_ms": 60_000 });
    let mut n = Rig::with("delta", more);
    let l = w_log("s", "w");
    for seq in 0..50u64 {
        let b = Batch::encode(&l, seq, &[(seq + 1, &[b'x'; 100][..])]).unwrap();
        n.put_on(&l, &b, seq, 1);
    }
    let now = leader0_wire::cursor::now_ms();
    n.pass_at(now);
    // (164 bytes a row as counted: the seventh reaches 1000, and its file is put; the
    // fiftieth, alone, waits for its delay)
    assert_eq!(seqs(&n).len(), 49, "seven files in one pass");
    n.pass_at(now + 60_000);
    assert_eq!(seqs(&n).len(), 50);
    let files: Vec<usize> = (walk(&n.table).into_iter())
        .filter(|f| f.to_string_lossy().ends_with(".parquet"))
        .map(|f| rows_of(std::fs::read(f).unwrap().into()).unwrap().len())
        .collect();
    assert!(
        files.len() == 8 && files.iter().all(|&n| n <= 7),
        "{files:?}"
    );
    let empty = n.rt.block_on(async {
        let st = n.x.root().await;
        st.rows.is_empty() && st.bytes == 0
    });
    assert!(empty);
}

/// Why (E3, the ExportTakeover model's `lease` off): two nodes hold one log, as a stream's
/// replicas do, and both export it to one table whoever owns it, an old owner still in
/// its pass after the lease moved: PutMode::Create of the version after the one read,
/// and a pass that is refused reads the table again, keep each event in the table once.
#[test]
fn two_nodes_exporting_one_log_keep_each_event_once() {
    let steps = prop::collection::vec((0u8..3, 1u32..3), 1..16);
    proptest!(ProptestConfig { cases: 12, ..ProptestConfig::default() }, |(steps in steps)| {
        let a = Rig::with("delta", serde_json::json!({}));
        let b = Rig::open("delta", serde_json::json!({}), &["s"], Some(&a.table.clone()));
        let mut nodes = [a, b];
        let l = w_log("s", "w");
        let mut seq = 0u64;
        for (what, n) in steps {
            match what {
                // (the same batch on both, as replicas hold it)
                0 => {
                    for _ in 0..n {
                        let b = Batch::encode(&l, seq, &[(seq + 1, b"e")]).unwrap();
                        for node in &mut nodes {
                            node.put_on(&l, &b, seq, 1);
                        }
                        seq += 1;
                    }
                }
                i => _ = nodes[i as usize - 1].try_pass_at(leader0_wire::cursor::now_ms()),
            }
            let got = seqs(&nodes[0]);
            assert!(got.windows(2).all(|w| w[0] != w[1]), "an event twice: {got:?}");
            assert!(got.iter().all(|&s| s < seq));
        }
        // (each passes until the table holds what it read, a refused pass again)
        for _ in 0..4 {
            for node in &mut nodes {
                let _ = node.try_pass_at(leader0_wire::cursor::now_ms());
            }
        }
        assert_eq!(seqs(&nodes[0]), (0..seq).collect::<Vec<_>>());
    });
}

/// Why (E3): a node exports a stream only while its cluster says it does (`route`: the
/// archive's first fresh node), to its tenant's table; until then the stream's logs wait
/// noted, its lag not this node's, and once it does (a takeover) they are read from the
/// table's watermark.
#[test]
fn a_stream_another_node_exports_waits_and_is_read_once_this_node_does() {
    let mut n = Rig::open("delta", serde_json::json!({}), &["t1/*"], None);
    let mine = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let m = mine.clone();
    let route = move |s: &str| {
        m.load(Relaxed)
            .then(|| (s.split('/').next().unwrap().to_string(), false))
    };
    assert!(n.x.route.set(Box::new(route)).is_ok());
    let l = w_log("t1/s", "w");
    for seq in 0..3u64 {
        let b = Batch::encode(&l, seq, &[(seq + 1, b"x")]).unwrap();
        n.put_on(&l, &b, seq, 1);
    }
    let tenant = format!("file://{}/t1", n.table.display());
    n.pass();
    assert!(!n.table.join("t1").exists(), "another node's");
    let lag = |x: &Exporter| {
        let mut m = String::new();
        x.metrics(&mut m);
        m.contains("leader0_export_lag_seconds 0\n")
    };
    assert!(lag(&n.x), "no lag of a stream another node exports");
    mine.store(true, Relaxed);
    assert!(!lag(&n.x), "this node's now, waiting");
    n.pass();
    let rows = n.rt.block_on(scan(&tenant)).unwrap();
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
        let a = Rig::open("delta", serde_json::json!({}), &["t1/*"], None);
        let b = Rig::open("delta", serde_json::json!({}), &["t1/*"], Some(&a.table.clone()));
        let mut nodes = [a, b];
        let names = ["t1/a", "t1/b"];
        for (node, name) in nodes.iter().zip(names) {
            assert!(node.x.route.set(route_of(name)).is_ok());
        }
        let url = format!("file://{}/t1", nodes[0].table.display());
        let mut seqs = [0u64; 2];
        let mut steps = steps;
        // (each passes at the end, twice: the table holds every event)
        steps.extend([2, 3, 2, 3]);
        for what in steps {
            match what {
                // (the same batch on both, as replicas hold it)
                0 | 1 => {
                    let l = what as usize;
                    let log = w_log(names[l], "w");
                    let b = Batch::encode(&log, seqs[l], &[(seqs[l] + 1, b"e")]).unwrap();
                    for node in &mut nodes {
                        node.put_on(&log, &b, seqs[l], 1);
                    }
                    seqs[l] += 1;
                }
                i => nodes[i as usize - 2].pass(),
            }
            let rows = if nodes[0].table.join("t1").exists() {
                nodes[0].rt.block_on(scan(&url)).unwrap()
            } else {
                vec![]
            };
            let mut got: Vec<(String, u64)> = rows.iter().map(|r| (r.1.stream.clone(), r.1.seq)).collect();
            got.sort();
            assert!(got.windows(2).all(|w| w[0] != w[1]), "an event twice: {got:?}");
        }
        let rows = nodes[0].rt.block_on(scan(&url)).unwrap();
        let mut got: Vec<(String, u64)> = rows.iter().map(|r| (r.1.stream.clone(), r.1.seq)).collect();
        got.sort();
        let want: Vec<(String, u64)> = (0..2).flat_map(|l| (0..seqs[l]).map(move |s| (names[l].to_string(), s))).collect();
        assert_eq!(got, want);
    });
}

/// Why (E3, review of an earlier change; the ExportShared model's `note_held`): a node restarted while
/// another node exports a stream it holds knows nothing noted; once it takes the stream
/// over, the stream's tail is read from the table's watermark, though nothing is appended
/// to it again.
#[test]
fn a_node_restarted_takes_over_a_stream_s_tail_with_no_append_after() {
    let mut n = Rig::open("delta", serde_json::json!({}), &["t1/*"], None);
    let l = w_log("t1/s", "w");
    for seq in 0..3u64 {
        let b = Batch::encode(&l, seq, &[(seq + 1, b"x")]).unwrap();
        n.put_on(&l, &b, seq, 1);
    }
    let mut n = n.reopen();
    let mine = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let m = mine.clone();
    let route = move |s: &str| m.load(Relaxed).then(|| (s[..2].to_string(), false));
    assert!(n.x.route.set(Box::new(route)).is_ok());
    n.pass();
    mine.store(true, Relaxed);
    n.pass();
    let tenant = format!("file://{}/t1", n.table.display());
    assert_eq!(
        n.rt.block_on(scan(&tenant)).unwrap().len(),
        3,
        "the tail taken over"
    );
}

/// Why: every append is noted for the export, the logs of streams no export class names among
/// them; a pass settles those at once, so none waits for ever.
#[test]
fn a_log_of_no_export_class_waits_no_pass() {
    let mut n = Rig::with("delta", serde_json::json!({}));
    let l = w_log("other", "w");
    let b = Batch::encode(&l, 0, &[(1, b"x")]).unwrap();
    n.put_on(&l, &b, 0, 1);
    n.x.dirty.note_at(&l, leader0_wire::cursor::now_ms());
    assert!(!n.x.dirty.all().is_empty(), "noted");
    n.pass();
    assert!(n.x.dirty.all().is_empty(), "settled");
}

/// Why (E3, review of an earlier change): a pass that fails settles none of the logs of its table, so
/// the export's lag goes on growing while the store is down; and it is counted.
#[test]
fn a_failed_pass_leaves_its_logs_waiting_and_its_lag_growing() {
    let mut n = Rig::with("delta", serde_json::json!({}));
    let l = w_log("s", "w");
    let b = Batch::encode(&l, 0, &[(1, b"x")]).unwrap();
    n.put_on(&l, &b, 0, 1);
    n.x.dirty.note_at(&l, leader0_wire::cursor::now_ms() - 5000);
    n.x.faults.lock().fail_commit = true;
    assert!(n.try_pass_at(leader0_wire::cursor::now_ms()).is_err());
    assert_eq!(n.x.stats.failures.load(Relaxed), 1);
    let mut m = String::new();
    n.x.metrics(&mut m);
    let lag = m
        .lines()
        .find_map(|l| l.strip_prefix("leader0_export_lag_seconds "));
    let lag: f64 = lag.unwrap().parse().unwrap();
    assert!(lag >= 5.0, "the log still waits: {m}");
}

/// Why (E3, review of an earlier change): on a cluster every table is under the export's url, each in
/// a directory of its own (`_`: the streams of no tenant), so none nests inside another (a
/// VACUUM of one would take the others' files), and a table no stream goes to is not made.
#[test]
fn a_cluster_s_tables_sit_side_by_side_and_one_no_stream_goes_to_is_not_made() {
    let mut n = Rig::open("delta", serde_json::json!({}), &["*"], None);
    let mine = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let m = mine.clone();
    let route = move |s: &str| {
        m.load(Relaxed)
            .then(|| (s.split_once('/').map_or("_", |t| t.0).to_string(), false))
    };
    assert!(n.x.route.set(Box::new(route)).is_ok());
    for stream in ["s", "t1/s"] {
        let l = w_log(stream, "w");
        let b = Batch::encode(&l, 0, &[(1, b"x")]).unwrap();
        n.put_on(&l, &b, 0, 1);
    }
    n.pass();
    assert!(walk(&n.table).is_empty(), "no table");
    mine.store(true, Relaxed);
    n.pass();
    assert!(!n.table.join("_delta_log").exists(), "no table at the url");
    for t in ["_", "t1"] {
        let url = format!("file://{}/{t}", n.table.display());
        assert_eq!(n.rt.block_on(scan(&url)).unwrap().len(), 1, "{t}");
    }
}

/// Why (E3, review of an earlier change): a deleted tenant's table is emptied by its streams' exporter
/// (each file removed, then deleted from the store), what its streams held since is not
/// written, and their logs wait no more.
#[test]
fn a_deleted_tenant_s_table_is_emptied_and_its_logs_settled() {
    let more = serde_json::json!({ "compact_grace_ms": 0 });
    let mut n = Rig::open("delta", more, &["t1/*"], None);
    let gone = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let g = gone.clone();
    let route = move |_: &str| Some(("t1".to_string(), g.load(Relaxed)));
    assert!(n.x.route.set(Box::new(route)).is_ok());
    let l = w_log("t1/s", "w");
    let append = |n: &mut Rig<Cell>, seq: u64| {
        let b = Batch::encode(&l, seq, &[(seq + 1, b"x")]).unwrap();
        n.put_on(&l, &b, seq, 1);
    };
    append(&mut n, 0);
    n.pass();
    let tenant = format!("file://{}/t1", n.table.display());
    assert_eq!(n.rt.block_on(scan(&tenant)).unwrap().len(), 1);
    gone.store(true, Relaxed);
    append(&mut n, 1);
    n.pass();
    n.pass();
    assert_eq!(n.rt.block_on(scan(&tenant)).unwrap().len(), 0, "emptied");
    let parquet = walk(&n.table)
        .into_iter()
        .filter(|f| f.to_string_lossy().ends_with(".parquet"));
    assert_eq!(parquet.count(), 0, "its files deleted from the store");
    assert!(n.x.dirty.all().is_empty(), "its logs wait no more");
}

/// Why: a pass that loaded its table notes no log again. `State::loaded` was set by the
/// Iceberg pass alone, so a Delta export noted every held log on every pass.
#[test]
fn a_delta_pass_that_loaded_its_table_is_loaded() {
    let mut n = Rig::with("delta", serde_json::json!({}));
    n.pass();
    let loaded = n.rt.block_on(async {
        let states = n.x.state.lock().await;
        !states.is_empty() && states.values().all(|s| s.loaded)
    });
    assert!(loaded);
}

/// Why (the ExportShared model, `note_held`): a pass that fails forgets what it had read and
/// not committed, and those logs are noted no more. The next looks at everything the node
/// holds, or their events are in no table until a restart. One whose table is loaded does
/// not: a look walks every stream.
#[test]
fn what_a_failed_pass_had_read_is_read_again_and_no_other_pass_looks_at_everything() {
    let mut n = Rig::with("delta", serde_json::json!({ "max_delay_ms": 10_000 }));
    let l = w_log("s", "w");
    n.put_on(&l, &Batch::encode(&l, 0, &[(1, b"x")]).unwrap(), 0, 1);
    // read, and too little waits for a commit
    let at = leader0_wire::cursor::now_ms();
    n.pass_at(at);
    assert!(n.x.dirty.noted().1.is_empty());
    let looks = |n: &mut Rig<Cell>| n.serve(|_, _, host| host.looks.load(Relaxed));
    let first = looks(&mut n);
    assert!(first > 0, "the first pass looked at every stream");
    // (a look would find that every stream reads: its next is not due, and a pass of a
    // loaded table makes none)
    let hour = Duration::from_secs(3600);
    n.rt.block_on(async {
        *n.x.looked.lock().await = leader0_export::pass::Unread::until(now() + hour)
    });
    n.pass_at(at);
    assert_eq!(looks(&mut n), first, "no look, of a loaded table");
    n.rt.block_on(async { *n.x.looked.lock().await = Default::default() });
    n.x.faults.lock().fail_commit = true;
    assert!(n.try_pass_at(at + 20_000).is_err());
    let failed = looks(&mut n);
    n.pass_at(at + 40_000);
    assert!(
        looks(&mut n) > failed,
        "a pass after a failed one looks again"
    );
    n.pass_at(at + 60_000);
    assert_eq!(seqs(&n).len(), 1);
}

/// Why (E5, the ExportCompact model's `live_check`, on every build): a compaction refused
/// because another node committed meanwhile reads the versions it missed, and finding a
/// file it merges no longer live (the other node merged it) drops its own merge.
#[test]
fn a_merge_of_files_another_node_merged_is_dropped() {
    let more =
        |files: u64| serde_json::json!({ "compact_files": files, "compact_grace_ms": 60_000 });
    let mut na = Rig::with("delta", more(0));
    let mut nb = Rig::open("delta", more(3), &["s"], Some(&na.table.clone()));
    let l = w_log("s", "w");
    for seq in 0..3u64 {
        let b = Batch::encode(&l, seq, &[(seq + 1, b"e")]).unwrap();
        na.put_on(&l, &b, seq, 1);
        nb.put_on(&l, &b, seq, 1);
        // (A commits the first two; B the third, then merges all three)
        match seq < 2 {
            true => na.pass(),
            false => nb.pass(),
        }
    }
    let url = format!("file://{}", na.table.display());
    assert_eq!(
        na.rt.block_on(live_files(&url)).unwrap().len(),
        1,
        "B merged"
    );
    na.serve(|rt, x, host| {
        rt.block_on(async {
            let mut states = x.state.lock().await;
            let st = states.get_mut("_").unwrap();
            let picked: Vec<(String, File)> = (st.table.as_ref().unwrap().files.iter())
                .map(|(p, f)| (p.clone(), f.clone()))
                .collect();
            assert_eq!(picked.len(), 2, "A's view, before B's merge");
            let dir = picked[0].0.rsplit_once('/').unwrap().0.to_string();
            // (first overtaken by a delete: dropped before its commit, the table as it was)
            x.faults.lock().overtaken = 1;
            let now = leader0_wire::cursor::now_ms();
            x.merge(host, st, &dir, picked.clone(), now).await.unwrap();
            assert_eq!(st.table.as_ref().unwrap().files.len(), 2, "no commit");
            let now = leader0_wire::cursor::now_ms();
            x.merge(host, st, &dir, picked, now).await.unwrap();
        })
    });
    assert_eq!(na.rt.block_on(live_files(&url)).unwrap().len(), 1);
    assert_eq!(seqs(&na), [0, 1, 2], "each event once");
}

/// Why (mutants of an earlier change's review): a checkpoint keeps the tombstones of files removed
/// within `compact_grace_ms`, as a reader of the version before still reads them.
#[test]
fn a_checkpoint_keeps_the_tombstones_within_their_grace() {
    let more = serde_json::json!({ "compact_files": 2, "checkpoint_interval": 1, "compact_grace_ms": 60_000 });
    let mut n = Rig::with("delta", more);
    let l = w_log("s", "w");
    for seq in 0..2u64 {
        let b = Batch::encode(&l, seq, &[(seq + 1, b"e")]).unwrap();
        n.put_on(&l, &b, seq, 1);
        n.pass();
    }
    let dir = n.table.join("_delta_log");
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

/// The table's live files, a partition's directory each (E5: what compaction leaves).
fn files_by_partition(n: &Rig<Cell>) -> BTreeMap<String, usize> {
    let x = Exporter::open(
        &serde_json::from_value(serde_json::json!({ "url": n.url.clone() })).unwrap(),
    )
    .unwrap();
    let mut out = BTreeMap::new();
    for p in
        n.rt.block_on(x.read_log_table(&x.prefix))
            .unwrap()
            .files
            .keys()
    {
        *out.entry(p.rsplit_once('/').unwrap().0.to_string())
            .or_default() += 1;
    }
    out
}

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

/// A pass, the first of which may be refused for a log another node committed since it read
/// the table (the old proptest had none: a cell's delete made one of them certain); the next
/// is not, and any other error fails the test.
fn settle(n: &mut Rig<Cell>) {
    if let Err(e) = n.try_pass_at(leader0_wire::cursor::now_ms()) {
        assert!(
            format!("{e:#}").contains("committed by another node"),
            "{e:#}"
        );
        n.pass();
    }
}

fn run(steps: Vec<Step>) {
    // (`b` is a node told of nothing: the writer of what a delete is learnt of late)
    let mut node = node(None, serde_json::json!({}));
    let mut late = Rig::open(
        "delta",
        config(serde_json::json!({})),
        &["s"],
        Some(&node.table.clone()),
    );
    let (mut sent, mut epoch, mut seq, mut floor, mut n) = (vec![], 1u64, 0u64, 0u64, 0u32);
    let now = || leader0_wire::cursor::now_ms();
    for s in steps {
        match s {
            Step::Append(k, count) => {
                let id = LogId {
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
                let b = Batch::encode_keyed(&id, seq, &refs).unwrap();
                node.put_on(&id, &b, seq, count as u64);
                for (i, e) in events.into_iter().enumerate() {
                    sent.push((epoch, seq + i as u64, e.1, e.2));
                }
                seq += count as u64;
            }
            Step::Pass => {
                settle(&mut node);
                let got = table(&node);
                let want = want(&sent, floor);
                let mut ids = std::collections::HashSet::new();
                for e in &got {
                    assert!(want.contains(e), "{e:?} not of {want:?}");
                    assert!(e.2.is_empty() || ids.insert(e.2.clone()), "{e:?} twice");
                }
                assert!(got.windows(2).all(|w| w[0] != w[1]), "a row twice");
                // (E5: a partition's small files merged, the pass's own among them)
                let files = files_by_partition(&node);
                assert!(files.values().all(|&n| n <= 1), "{files:?}");
            }
            Step::FailCompact => {
                node.x.faults.lock().fail_compact = true;
                let _ = node.try_pass_at(now());
                node.x.faults.lock().fail_compact = false;
            }
            Step::Clean => clean_log(&node.table),
            Step::Overtaken => {
                node.x.faults.lock().overtaken = 1;
                settle(&mut node);
                node.x.faults.lock().overtaken = 0;
            }
            Step::Delete => {
                let f = node.delete("s");
                if f > 0 {
                    (floor, epoch, seq) = (f, f, 0);
                }
            }
            Step::LateDelete => {
                // (a cell's delete floors the epochs it holds: the node holds one, if it held none)
                if seq == 0 {
                    n += 1;
                    let id = LogId {
                        stream: "s".into(),
                        writer: "w".into(),
                        epoch,
                    };
                    let e = format!("{{\"n\":{n}}}").into_bytes();
                    let at = 1_796_428_800_000_000 + n as u64;
                    let b = Batch::encode_keyed(&id, 0, &[(at, b"", &e)]).unwrap();
                    node.put_on(&id, &b, 0, 1);
                    sent.push((epoch, 0, vec![], e));
                }
                // (the writer of the next epoch, told of nothing, exports its event: in the
                // table with the older ones, perhaps in a file of theirs)
                let (old, n0) = (epoch, n + 1);
                (epoch, seq, n) = (epoch + 1, 1, n0);
                let id = LogId {
                    stream: "s".into(),
                    writer: "w".into(),
                    epoch,
                };
                let e = format!("{{\"n\":{n}}}").into_bytes();
                let at = 1_796_428_800_000_000 + n as u64;
                let b = Batch::encode_keyed(&id, 0, &[(at, b"", &e)]).unwrap();
                late.put_on(&id, &b, 0, 1);
                sent.push((epoch, 0, vec![], e));
                late.pass_at(now());
                // (then the delete, of the node that holds the older epochs: its record came
                // after that writer's event, and the node has the writer's log too)
                let f = node.delete("s");
                assert_eq!(f, old + 1);
                node.put_on(&id, &b, 0, 1);
                // (its pass is refused once, the log having been committed by another node)
                _ = node.try_pass_at(now());
                assert_eq!(f, epoch);
                floor = f;
            }
            Step::FailCommit => {
                node.x.faults.lock().fail_commit = true;
                let _ = node.try_pass_at(now());
                node.x.faults.lock().fail_commit = false;
            }
            Step::Restart => node = node.reopen(),
        }
    }
    settle(&mut node);
    assert_eq!(table(&node), want(&sent, floor));
    // a deleted stream's files leave the store too (their grace is 0 here)
    settle(&mut node);
    let files = walk(&node.table);
    let files: Vec<String> = files
        .iter()
        .map(|f| f.to_string_lossy().into_owned())
        .collect();
    let mut live = 0;
    let t = Exporter::open(
        &serde_json::from_value(config(serde_json::json!({ "url": node.url.clone() }))).unwrap(),
    )
    .unwrap();
    let state = node.rt.block_on(t.read_log_table(&t.prefix)).unwrap();
    for p in state.files.keys() {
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
    let last = std::fs::read(node.table.join("_delta_log/_last_checkpoint"));
    assert_eq!(last.is_ok(), state.next > 2, "version {}", state.next - 1);
    // (each checkpoint at a multiple of 2, and the last named with its actions' count)
    let log = node.table.join("_delta_log");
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
    let empty = node.rt.block_on(async {
        node.x
            .root()
            .await
            .table
            .as_ref()
            .unwrap()
            .removed
            .is_empty()
    });
    assert!(empty);
    // (review of an earlier change: a _last_checkpoint that names a checkpoint not there, as a writer of
    // an older version leaves it, is passed over for the newest there)
    std::fs::write(log.join("_last_checkpoint"), br#"{"version":1,"size":2}"#).unwrap();
    let again = Exporter::open(
        &serde_json::from_value(config(serde_json::json!({ "url": node.url.clone() }))).unwrap(),
    )
    .unwrap();
    assert_eq!(
        node.rt
            .block_on(again.read_log_table(&again.prefix))
            .unwrap(),
        state
    );
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 24, ..ProptestConfig::default() })]
    #[test]
    fn the_export_takes_the_reference_s_steps(steps in prop::collection::vec(step(), 1..14)) {
        run(steps);
    }
}

/// Why (E5, mutants): compaction merges a partition's small files only up to
/// `target_file_bytes` of them (eight files of a kilobyte's event each are not one file at a
/// target of 6000 bytes, and none grows past it), and a merge of files of a deleted stream
/// drops their rows. It keeps the rows of a class with remote retention that are within it,
/// and drops those past it.
#[test]
fn a_merge_stops_at_the_target_size() {
    let more =
        serde_json::json!({ "compact_files": 2, "compact_grace_ms": 0, "target_file_bytes": 6000 });
    let class = StreamConfig {
        export: true,
        retention_ms: Some(3_600_000),
        remote_retention_ms: Some(3_600_000),
        ..Default::default()
    };
    let mut n = Rig::open_as("delta", config(more), class, &["s"], None);
    let l = w_log("s", "w");
    let url = format!("file://{}", n.table.display());
    for seq in 0..8u64 {
        let e: Vec<u8> = (0..1000).map(|_| rand::random::<u8>()).collect();
        let b = Batch::encode(&l, seq, &[(seq + 1, &e[..])]).unwrap();
        n.put_on(&l, &b, seq, 1);
        n.pass();
    }
    let x = Exporter::open(&serde_json::from_value(serde_json::json!({ "url": url })).unwrap())
        .unwrap();
    let t = n.rt.block_on(x.read_log_table(&x.prefix)).unwrap();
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
    assert_eq!(
        seqs(&n),
        (0..8).collect::<Vec<_>>(),
        "each row once, none expired"
    );
    // (two files merged two hours on, past the class's remote retention: the merge keeps
    // no row of them)
    let before = seqs(&n).len();
    n.serve(|rt, x, host| {
        rt.block_on(async {
            let mut states = x.state.lock().await;
            let st = states.get_mut("_").unwrap();
            let picked: Vec<(String, File)> = (st.table.as_ref().unwrap().files.iter())
                .take(2)
                .map(|(p, f)| (p.clone(), f.clone()))
                .collect();
            let dir = picked[0].0.rsplit_once('/').unwrap().0.to_string();
            let now = leader0_wire::cursor::now_ms() + 2 * 3_600_000;
            x.merge(host, st, &dir, picked, now).await.unwrap();
        })
    });
    assert!(seqs(&n).len() < before, "a merge kept rows past retention");
    // (deleted, then compacted before a commit removes the files: the merge drops every
    // row, its removes a change of the data)
    assert_eq!(n.delete("s"), 2);
    let before = seqs(&n).len();
    n.serve(|rt, x, host| {
        rt.block_on(async {
            let mut states = x.state.lock().await;
            let st = states.get_mut("_").unwrap();
            let picked: Vec<(String, File)> = (st.table.as_ref().unwrap().files.iter())
                .take(2)
                .map(|(p, f)| (p.clone(), f.clone()))
                .collect();
            let dir = picked[0].0.rsplit_once('/').unwrap().0.to_string();
            let now = leader0_wire::cursor::now_ms();
            x.merge(host, st, &dir, picked, now).await.unwrap();
        })
    });
    assert!(seqs(&n).len() < before, "a merge dropped deleted rows");
}

/// Why (mutant): what waits is committed at exactly `target_file_bytes`, not one byte past
/// it: a row of a 100-byte payload counts 164 bytes, so a target of 164 commits it, one of
/// 165 does not.
#[test]
fn what_waits_is_committed_at_exactly_the_target() {
    let held = |target: u64| {
        let more = serde_json::json!({ "max_delay_ms": 60_000, "target_file_bytes": target });
        let mut n = Rig::with("delta", more);
        let l = w_log("s", "w");
        n.put_on(
            &l,
            &Batch::encode(&l, 0, &[(1, &[b'x'; 100][..])]).unwrap(),
            0,
            1,
        );
        n.pass_at(leader0_wire::cursor::now_ms());
        seqs(&n).len()
    };
    assert_eq!(held(164), 1);
    assert_eq!(held(165), 0);
}

/// Why: with `remote_retention_ms`, a file goes from the table once its newest row is past
/// it (the model's `expire`, `file_level`), and no row already past it is written.
#[test]
fn a_file_past_remote_retention_leaves_the_table_whole() {
    // (half the minute the next pass is on by: the appends are neither past it at the first
    // pass nor within it at the next, on a machine that takes seconds over them)
    const KEPT: u64 = 30_000;
    let class = StreamConfig {
        retention_ms: Some(60_000),
        remote_retention_ms: Some(KEPT),
        export: true,
        ..Default::default()
    };
    let more = config(serde_json::json!({ "compact_grace_ms": 60_000 }));
    let mut n = Rig::open_as("delta", more, class, &["s"], None);
    let l = w_log("s", "w");
    for seq in 0..2u64 {
        n.put_on(
            &l,
            &Batch::encode(&l, seq, &[(seq + 1, b"x")]).unwrap(),
            seq,
            1,
        );
    }
    let now = leader0_wire::cursor::now_ms();
    n.pass_at(now);
    assert_eq!(seqs(&n).len(), 2);
    n.serve(|rt, x, host| {
        rt.block_on(async {
            let st = x.root().await;
            let t = st.table.as_ref().unwrap();
            let edge = t.files.values().map(|f| f.max_accept_ms).max().unwrap() + KEPT;
            assert!(x.follow(host, t, edge).is_empty(), "at its retention, kept");
            assert_eq!(x.follow(host, t, edge + 1).len(), 1);
        })
    });
    n.put_on(&l, &Batch::encode(&l, 2, &[(3, b"x")]).unwrap(), 2, 1);
    // (a minute on: the file's newest row is past retention, and so is the new row)
    n.pass_at(now + 60_000);
    assert!(seqs(&n).is_empty());
    let files = |n: &Rig<Cell>| {
        (walk(&n.table).into_iter())
            .filter(|f| f.to_string_lossy().ends_with(".parquet"))
            .filter(|f| !f.to_string_lossy().contains("_delta_log"))
            .count()
    };
    assert_eq!(files(&n), 1, "removed, kept for compact_grace_ms");
    n.pass_at(now + 120_000);
    assert_eq!(files(&n), 0, "then deleted");
    assert_eq!(n.x.stats.removed.load(Relaxed), 1);
    let wm = n.rt.block_on(async {
        let st = n.x.root().await;
        st.table.as_ref().unwrap().txns.get(&app_id(&l)).copied()
    });
    assert_eq!(wm, Some(3), "the watermark past it");
}

/// The node's files that hold `bytes`, and where in each.
fn holding(d: &std::path::Path, bytes: &[u8]) -> Vec<(std::path::PathBuf, usize)> {
    (walk(d).into_iter())
        .filter_map(|p| {
            let held = std::fs::read(&p).ok()?;
            let at = held.windows(bytes.len()).position(|w| w == bytes)?;
            Some((p, at))
        })
        .collect()
}

/// Why: one table holds every exported stream of its scope. A stream whose stored batch does not
/// read (a damaged entry, before a scrub or a client's read puts a peer's copy in its place)
/// must not stop the others' rows: they are exported, the pass says which log did not read,
/// and the damaged one waits, read once it reads again.
#[test]
fn a_stream_that_does_not_read_stops_no_other_stream_of_its_table() {
    for format in ["delta", "iceberg"] {
        unread_stops_no_other(format);
    }
}

/// The rows of the table: each one's stream and sequence.
fn stream_seqs(n: &Rig<Cell>) -> Vec<(String, u64)> {
    let rows = match n.format.as_str() {
        "delta" => n.rt.block_on(scan(&n.url)).unwrap(),
        _ => n.rt.block_on(scan_iceberg(&n.url)).unwrap(),
    };
    let mut got: Vec<_> = rows.into_iter().map(|r| (r.1.stream, r.1.seq)).collect();
    got.sort();
    got
}

fn unread_stops_no_other(format: &str) {
    let x = serde_json::json!({});
    // (what it reads is read from the disk: the damage is not in memory)
    let mut n = Rig::open_with(format, x, &["s", "t"], None, |c| c.tail_cache_bytes = 0);
    let (s, t) = (w_log("s", "w"), w_log("t", "w"));
    let bad: &[u8] = b"{\"damaged\":\"the entry of s\"}";
    n.put_on(&s, &Batch::encode(&s, 0, &[(1, bad)]).unwrap(), 0, 1);
    n.put_on(&t, &Batch::encode(&t, 0, &[(1, b"t0")]).unwrap(), 0, 1);
    let at = holding(&n.data(), bad);
    assert!(!at.is_empty(), "the batch of s is on disk");
    let flip = |at: &[(std::path::PathBuf, usize)]| {
        for (p, i) in at {
            let mut held = std::fs::read(p).unwrap();
            held[i + 3] ^= 0x20;
            std::fs::write(p, held).unwrap();
        }
    };
    flip(&at);
    let e = n.try_pass_at(leader0_wire::cursor::now_ms()).unwrap_err();
    assert_eq!(
        stream_seqs(&n),
        [("t".into(), 0)],
        "{format}: the other stream is exported"
    );
    assert!(
        format!("{e:#}").contains("\"s\""),
        "the pass names the log: {e:#}"
    );
    // (a stream that does not read is said again at each pass, and stays unread)
    let t1 = Batch::encode(&t, 1, &[(2, b"t1")]).unwrap();
    n.put_on(&t, &t1, 1, 1);
    assert!(n.try_pass_at(leader0_wire::cursor::now_ms()).is_err());
    assert_eq!(stream_seqs(&n).len(), 2, "{format}");
    // (once it reads again, its rows follow, each once)
    flip(&at);
    n.pass();
    let want = [("s".to_string(), 0), ("t".into(), 0), ("t".into(), 1)];
    assert_eq!(stream_seqs(&n), want, "{format}");
}
