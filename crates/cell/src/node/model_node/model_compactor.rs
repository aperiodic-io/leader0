//! The compactor beside a cell's node: what the table holds after every step of a model of
//! writers, deletes and compactors, against a reference. Ported from
//! `crates/node/src/export_tests/model_compactor.rs`.
//!
//! A cell's delete floors the stream above every epoch it holds (`Control::Delete`), so a
//! test of events written after a delete is of a node that learns of it late: a second
//! node (its own cell, told of nothing) exports them, and the node that knows says the
//! floor at its next pass.

use super::rig::Rig;
use super::*;
use crate::export::Cell;
use leader0_export::export::By;
use leader0_export::export::File;
use leader0_export::export::compactor::*;
use leader0_export::export::*;
use std::collections::BTreeMap;
use std::sync::atomic::Ordering::Relaxed;

fn table_cfg(table: &std::path::Path, compact_files: usize) -> ExportConfig {
    let x = serde_json::json!({
        "url": format!("file://{}", table.display()),
        "max_delay_ms": 0,
        "interval_ms": 60_000,
        "compact_files": compact_files,
        "compact_grace_ms": 0,
        "checkpoint_interval": 3,
    });
    serde_json::from_value(x).unwrap()
}

/// A node of the streams `r` and `s`, exporting to `table`.
fn node(table: &std::path::Path) -> Rig<Cell> {
    let extra = serde_json::json!({
        "compact_files": 0, "compact_grace_ms": 0, "checkpoint_interval": 3,
    });
    Rig::open("delta", extra, &["r", "s"], Some(table))
}

fn ms() -> u64 {
    leader0_wire::cursor::now_ms()
}

/// The events a reader of the table finds: (epoch, seq), sorted, a copy twice.
fn rows(rt: &tokio::runtime::Runtime, table: &std::path::Path) -> Vec<(u64, u64)> {
    let got = rt
        .block_on(scan(&format!("file://{}", table.display())))
        .unwrap();
    let mut got: Vec<_> = got.iter().map(|r| (r.1.epoch, r.1.seq)).collect();
    got.sort_unstable();
    got
}

fn live(rt: &tokio::runtime::Runtime, table: &std::path::Path) -> BTreeMap<String, File> {
    let x = Exporter::open(&table_cfg(table, 0)).unwrap();
    (rt.block_on(x.read_log_table(&x.prefix)).unwrap().files)
        .into_iter()
        .collect()
}

fn files(rt: &tokio::runtime::Runtime, table: &std::path::Path) -> Vec<File> {
    live(rt, table).into_values().collect()
}

fn files_at(rt: &tokio::runtime::Runtime, table: &std::path::Path) -> Vec<String> {
    live(rt, table).into_keys().collect()
}

/// Event `seq` of the log of `stream`'s `epoch`, exported in a file of its own.
fn export(n: &mut Rig<Cell>, epoch: u64, seq: u64) {
    n.export_of("s", epoch, seq);
}

/// A pass that says the floor and writes no file again (`Exporter::mixed`), as of a node that
/// stops between the two.
fn says_the_floor_alone(n: &mut Rig<Cell>) {
    n.x.faults.lock().overtaken = 1;
    n.pass();
    assert_eq!(std::mem::take(&mut n.x.faults.lock().overtaken), 0);
}

/// Why: the compactor merges the files a node exports and leaves each event once, the node
/// exporting on with nothing told: its next commit reads what the compactor's took.
#[test]
fn merges_beside_a_node_that_exports_on() {
    let table = tempfile::tempdir().unwrap();
    let t = table.path();
    let mut c = Compactor::open(&table_cfg(t, 3)).unwrap();
    assert_eq!(c.interval(), Duration::from_secs(60));
    let mut n = node(t);
    // (no table yet: nothing made of one)
    n.rt.block_on(c.pass(ms())).unwrap();
    assert!(std::fs::read_dir(t).unwrap().next().is_none());
    for seq in 0..2 {
        export(&mut n, 1, seq);
    }
    n.rt.block_on(c.pass(ms())).unwrap();
    assert_eq!((c.merged(), files(&n.rt, t).len()), (0, 2));
    export(&mut n, 1, 2);
    n.rt.block_on(c.pass(ms())).unwrap();
    assert_eq!((c.merged(), files(&n.rt, t).len()), (1, 1));
    export(&mut n, 1, 3);
    assert_eq!(rows(&n.rt, t), [(1, 0), (1, 1), (1, 2), (1, 3)]);
    assert_eq!(files(&n.rt, t).len(), 2);
    assert_eq!(n.x.stats.failures.load(Relaxed), 0);
}

/// Why (the ExportCompactor model's `publish`, `min_tag`, `repair`): events written after a
/// delete may be exported before the node learns of it, and merged with the deleted ones. The
/// table then says the floor, and the file is written again.
#[test]
fn a_merge_across_a_delete_learnt_late_is_repaired() {
    let table = tempfile::tempdir().unwrap();
    let t = table.path();
    let (mut a, mut b) = (node(t), node(t));
    let mut c = Compactor::open(&table_cfg(t, 2)).unwrap();
    export(&mut a, 1, 0);
    // (a's cell deletes, a told of it; b's, told of nothing, writes what is of the next epoch)
    assert_eq!(a.delete("s"), 2);
    export(&mut b, 2, 0);
    a.rt.block_on(c.pass(ms())).unwrap();
    let got = files(&a.rt, t);
    assert_eq!(got.len(), 1);
    assert_eq!((got[0].min_epoch, got[0].max_epoch), (1, 2));
    says_the_floor_alone(&mut a);
    assert_eq!(rows(&a.rt, t), [(1, 0), (2, 0)]);
    a.rt.block_on(c.pass(ms())).unwrap();
    assert_eq!(rows(&a.rt, t), [(2, 0)]);
    let v = c.st.table.as_ref().unwrap().next;
    a.pass();
    a.rt.block_on(c.pass(ms())).unwrap();
    assert_eq!(
        c.st.table.as_ref().unwrap().next,
        v,
        "said once, repaired once"
    );
}

/// Why: a delete is of its own stream. Another's events of older epochs stay, merged too.
#[test]
fn a_delete_takes_no_other_stream_s_events() {
    let table = tempfile::tempdir().unwrap();
    let t = table.path();
    let mut n = node(t);
    let mut c = Compactor::open(&table_cfg(t, 2)).unwrap();
    export(&mut n, 1, 0);
    for seq in 0..2 {
        n.export_of("r", 1, seq);
    }
    assert_eq!(n.delete("s"), 2);
    export(&mut n, 2, 0);
    n.rt.block_on(c.pass(ms())).unwrap();
    assert_eq!(c.merged(), 1);
    // (r's two of epoch 1 and s's of epoch 2; s's of epoch 1 is gone)
    assert_eq!(rows(&n.rt, t), [(1, 0), (1, 1), (2, 0)]);
}

/// Why: a node that learns of a delete after another said its floor has the file it exported
/// late to remove, and that alone: no row, and no floor, goes with it.
#[test]
fn a_file_deleted_after_its_floor_was_said_is_removed() {
    let table = tempfile::tempdir().unwrap();
    let t = table.path();
    let (mut a, mut b) = (node(t), node(t));
    export(&mut a, 1, 0);
    assert_eq!(a.delete("s"), 2);
    export(&mut a, 2, 0);
    a.pass();
    // (b, its writer another, exports what is deleted: its cell knows of nothing)
    b.export_as(&log("s", "late", 1), 0);
    assert_eq!(rows(&a.rt, t), [(1, 0), (2, 0)]);
    assert_eq!(b.delete("s"), 2);
    b.pass();
    assert_eq!(rows(&a.rt, t), [(2, 0)]);
}

/// Why (`floor_check`, `live_check`): a merge whose files were read before the table said a
/// delete is dropped, whether or not its files are live still.
#[test]
fn a_merge_a_delete_overtook_is_dropped() {
    let table = tempfile::tempdir().unwrap();
    let t = table.path();
    let (mut a, mut b) = (node(t), node(t));
    let mut c = Compactor::open(&table_cfg(t, 2)).unwrap();
    // (two files of both sides, which the node leaves; then one more to merge with them)
    export(&mut a, 1, 0);
    assert_eq!(a.delete("s"), 2);
    export(&mut b, 2, 0);
    a.rt.block_on(c.pass(ms())).unwrap();
    export(&mut b, 2, 1);
    let prefix = c.st.prefix.clone();
    let tb = c.st.table.as_mut().unwrap();
    a.rt.block_on(c.x.missed(&prefix, tb, true)).unwrap();
    let (dir, picked) = c.x.picks(tb).remove(0);
    says_the_floor_alone(&mut a);
    let by = By {
        id: "compactor".into(),
        keep: None,
        floor: &|t| floor_said(t, "s"),
    };
    let merged = c.merged();
    a.rt.block_on(c.x.merge_by(&by, &mut c.st, &dir, picked, ms()))
        .unwrap();
    assert_eq!(c.merged(), merged);
    a.rt.block_on(c.pass(ms())).unwrap();
    a.rt.block_on(c.pass(ms())).unwrap();
    assert_eq!(rows(&a.rt, t), [(2, 0), (2, 1)]);
}

/// Why: Delta's log cleanup deletes the commits a checkpoint covers. A compactor that slept
/// through it finds no next version, which is not that there is none: it would stand still,
/// or put a merge there that nobody reads and delete files live to everyone else.
#[test]
fn a_log_cleaned_up_past_it_is_read_again() {
    let table = tempfile::tempdir().unwrap();
    let t = table.path();
    let mut n = node(t);
    let mut c = Compactor::open(&table_cfg(t, 3)).unwrap();
    for seq in 0..2 {
        export(&mut n, 1, seq);
    }
    n.rt.block_on(c.pass(ms())).unwrap(); // (two files of the three)
    let slept = c.st.table.as_ref().unwrap().next;
    let mut seq = 2;
    let log = t.join("_delta_log");
    let checkpoint = |v: u64| log.join(format!("{v:020}.checkpoint.parquet"));
    let v = loop {
        export(&mut n, 1, seq);
        seq += 1;
        let next =
            n.rt.block_on(n.x.read_log_table(&c.st.prefix))
                .unwrap()
                .next;
        if next > slept + 1 && checkpoint(next - 1).exists() {
            break next - 1;
        }
    };
    for v in 0..=v {
        let _ = std::fs::remove_file(log.join(format!("{v:020}.json")));
    }
    n.rt.block_on(c.pass(ms())).unwrap();
    n.rt.block_on(c.pass(ms())).unwrap(); // (what it removed is deleted)
    let want: Vec<_> = (0..seq).map(|s| (1, s)).collect();
    assert_eq!(rows(&n.rt, t), want);
    assert_eq!((c.merged(), files(&n.rt, t).len()), (1, 1));
}

/// Why: a table made again where the last was (its directory emptied) is not the one read:
/// the pass that finds so fails, and the next reads the new one.
#[test]
fn a_table_made_again_is_read_at_the_next_pass() {
    let table = tempfile::tempdir().unwrap();
    let t = table.path();
    let mut c = Compactor::open(&table_cfg(t, 2)).unwrap();
    let rt = tokio::runtime::Runtime::new().unwrap();
    for n in [5, 2] {
        let mut node = node(t);
        for seq in 0..n {
            export(&mut node, 1, seq);
        }
        if n == 2 {
            let e = rt.block_on(c.pass(ms())).unwrap_err();
            assert!(format!("{e:#}").contains("made again"), "{e:#}");
        }
        rt.block_on(c.pass(ms())).unwrap();
        let want: Vec<_> = (0..n).map(|s| (1, s)).collect();
        assert_eq!(rows(&rt, t), want);
        assert_eq!(files(&rt, t).len(), 1);
        drop(node);
        for e in std::fs::read_dir(t).unwrap().flatten() {
            std::fs::remove_dir_all(e.path()).unwrap();
        }
    }
}

/// Why: a table's log grows till its cleanup. A pass reads the commits since the last alone,
/// not the log from its start.
#[test]
fn a_pass_reads_no_commit_twice() {
    let table = tempfile::tempdir().unwrap();
    let t = table.path();
    let mut n = node(t);
    let mut c = Compactor::open(&table_cfg(t, 3)).unwrap();
    export(&mut n, 1, 0);
    n.rt.block_on(c.pass(ms())).unwrap();
    export(&mut n, 1, 1);
    let first = t.join("_delta_log/00000000000000000000.json");
    std::fs::write(first, "no JSON\n").unwrap();
    n.rt.block_on(c.pass(ms())).unwrap();
    assert_eq!(c.st.table.as_ref().unwrap().files.len(), 2);
}

/// Why (`compact_grace_ms`): a pass over a backlog may take longer than the grace. A reader
/// of the version before a merge finds its files for the grace from that merge on, not from
/// the pass's start.
#[test]
fn a_long_pass_s_merges_leave_their_files_the_whole_grace() {
    let table = tempfile::tempdir().unwrap();
    let t = table.path();
    let mut n = node(t);
    for seq in 0..2 {
        export(&mut n, 1, seq);
    }
    let mut cfg = table_cfg(t, 2);
    cfg.compact_grace_ms = 60_000;
    let open = || Compactor::open(&cfg).unwrap();
    let mut c = open();
    let before = files_at(&n.rt, t);
    n.rt.block_on(c.pass(ms() - 90_000)).unwrap(); // (one that began 90 s ago)
    assert_eq!(c.merged(), 1);
    n.rt.block_on(open().pass(ms())).unwrap();
    assert!(before.iter().all(|p| t.join(p).exists()));
    n.rt.block_on(open().pass(ms() + 61_000)).unwrap();
    assert!(before.iter().all(|p| !t.join(p).exists()));
}

/// Why: a file expires by its newest event (`remote_retention_ms`), and a partition is of
/// event time, which may stand still: merged with each day's new events, the first would
/// never leave. Files are merged with those accepted on their own day.
#[test]
fn events_accepted_on_other_days_are_not_merged() {
    let table = tempfile::tempdir().unwrap();
    let t = table.path();
    let mut n = node(t);
    let mut c = Compactor::open(&table_cfg(t, 2)).unwrap();
    n.rt.block_on(c.pass(ms())).unwrap();
    for seq in 0..2 {
        export(&mut n, 1, seq);
    }
    let mut tb = n.rt.block_on(c.x.read_log_table(&c.st.prefix)).unwrap();
    for (f, at) in tb.files.values_mut().zip([DAY_MS - 1, DAY_MS]) {
        f.max_accept_ms = at;
    }
    assert!(c.picks(&tb).is_empty());
    tb.files.values_mut().for_each(|f| f.max_accept_ms = DAY_MS);
    assert_eq!(c.picks(&tb)[0].1.len(), 2);
}

/// Why: a file that does not read stops the work on it alone, and the pass says so.
#[test]
fn a_file_that_does_not_read_leaves_the_rest_merged() {
    let table = tempfile::tempdir().unwrap();
    let t = table.path();
    let (mut a, mut b) = (node(t), node(t));
    let mut c = Compactor::open(&table_cfg(t, 2)).unwrap();
    export(&mut a, 1, 0);
    assert_eq!(a.delete("s"), 2);
    export(&mut b, 2, 0);
    a.rt.block_on(c.pass(ms())).unwrap();
    for seq in 1..3 {
        export(&mut b, 2, seq);
    }
    says_the_floor_alone(&mut a);
    let x = Exporter::open(&table_cfg(t, 0)).unwrap();
    let tb = a.rt.block_on(x.read_log_table(&x.prefix)).unwrap();
    let mixed = tb.files.iter().find(|(_, f)| f.min_epoch == 1).unwrap().0;
    std::fs::write(t.join(mixed), b"no Parquet").unwrap();
    let e = a.rt.block_on(c.pass(ms())).unwrap_err();
    assert!(format!("{e:#}").contains(mixed), "{e:#}");
    assert_eq!(c.merged(), 2, "the two others merged");
    let tb = a.rt.block_on(x.read_log_table(&x.prefix)).unwrap();
    assert!(tb.files.contains_key(mixed) && tb.files.len() == 2);
}

/// Why (`live_check`): two compactors (one started twice, or a node that compacts too) that
/// took the same files merge them once.
#[test]
fn two_that_take_the_same_files_merge_them_once() {
    let table = tempfile::tempdir().unwrap();
    let t = table.path();
    let mut n = node(t);
    for seq in 0..2 {
        export(&mut n, 1, seq);
    }
    let mut c = Compactor::open(&table_cfg(t, 3)).unwrap();
    n.rt.block_on(c.pass(ms())).unwrap(); // (the table read, too few files to merge)
    let picked: Vec<_> =
        c.st.table
            .as_ref()
            .unwrap()
            .files
            .clone()
            .into_iter()
            .collect();
    let dir = picked[0].0.rsplit_once('/').unwrap().0.to_string();
    let mut other = table_cfg(t, 2);
    other.compact_grace_ms = 60_000; // (the files are there still to read)
    let mut other = Compactor::open(&other).unwrap();
    n.rt.block_on(other.pass(ms())).unwrap();
    assert_eq!(other.merged(), 1);
    let by = By {
        id: "compactor".into(),
        keep: None,
        floor: &|t| floor_said(t, "s"),
    };
    n.rt.block_on(c.x.merge_by(&by, &mut c.st, &dir, picked, ms()))
        .unwrap();
    assert_eq!(c.merged(), 0);
    assert_eq!(rows(&n.rt, t), [(1, 0), (1, 1)]);
}

/// Why: what a compactor cannot serve is refused at its start, and by name.
#[test]
fn a_table_it_cannot_compact_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let refused = |f: fn(&mut ExportConfig)| {
        let mut c = table_cfg(dir.path(), 2);
        f(&mut c);
        Compactor::open(&c).err().map(|e| e.to_string())
    };
    assert_eq!(refused(|_| {}), None);
    assert!(
        refused(|c| c.compact_files = 1)
            .unwrap()
            .contains("compact_files")
    );
    let iceberg = refused(|c| c.format = ExportFormat::Iceberg);
    assert!(iceberg.unwrap().contains("Delta"));
    let named = refused(|c| c.kind = ExportKind::Named("spans".into()));
    assert!(named.unwrap().contains("Delta"));
}

/// The model's steps, on the real code.
#[derive(Clone, Copy, Debug)]
enum Op {
    /// An event of the epoch written now, or of the next.
    Export(bool),
    /// An event of the next epoch, exported by a second node, told of no delete.
    Late,
    /// The first node's stream is deleted: every epoch below its floor, the second's too.
    Delete,
    Pass,
    /// Compactor `0` or `1` passes (each its own view), or starts again.
    Compact(usize),
    Restart(usize),
}

fn op() -> impl Strategy<Value = Op> {
    prop_oneof![
        3 => any::<bool>().prop_map(Op::Export),
        2 => Just(Op::Late),
        1 => Just(Op::Delete),
        1 => Just(Op::Pass),
        3 => (0..2usize).prop_map(Op::Compact),
        1 => (0..2usize).prop_map(Op::Restart),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 48, ..Default::default() })]

    /// Why: the reference is the set of events exported and not deleted. After every step
    /// the table holds each of them once, and once all are done nothing deleted. What the
    /// second node exports is of epochs on both sides of the first's floors, so files of both
    /// are merged before the table says one, and are written again.
    #[test]
    fn the_table_is_a_reference_s(ops in prop::collection::vec(op(), 1..16)) {
        let table = tempfile::tempdir().unwrap();
        let t = table.path();
        let (mut n, mut late) = (node(t), node(t));
        let open = || Compactor::open(&table_cfg(t, 2)).unwrap();
        let mut cs = [open(), open()];
        // (an epoch is one node's: `seq` is the next of `n`'s, if the newest is its)
        let (mut epoch, mut floor, mut seq) = (0, 0, None);
        let mut holds = false;
        let (mut want, mut held) = (vec![], vec![]);
        for op in ops {
            match op {
                Op::Export(next) => {
                    let at = seq.filter(|_| !next).unwrap_or_else(|| {
                        epoch += 1;
                        0
                    });
                    export(&mut n, epoch, at);
                    want.push((epoch, at));
                    (seq, holds) = (Some(at + 1), true);
                }
                Op::Late => {
                    (epoch, seq) = (epoch + 1, None);
                    export(&mut late, epoch, 0);
                    want.push((epoch, 0));
                }
                Op::Delete if holds => {
                    floor = n.delete("s");
                    // (its writers go on at the floor or above)
                    if epoch < floor {
                        (epoch, seq) = (floor - 1, None);
                    }
                    want.retain(|w| w.0 >= floor);
                    holds = false;
                }
                Op::Delete => {}
                Op::Pass => n.pass(),
                Op::Compact(i) => n.rt.block_on(cs[i].pass(ms())).unwrap(),
                Op::Restart(i) => cs[i] = open(),
            }
            let mut got = if want.is_empty() && floor == 0 {
                vec![]
            } else {
                rows(&n.rt, t)
            };
            let old: Vec<_> = got.iter().copied().filter(|r| r.0 < floor).collect();
            assert!(old.iter().all(|r| held.contains(r)), "back after {op:?}");
            held = got.clone();
            got.retain(|r| r.0 >= floor);
            assert_eq!(got, want, "after {op:?}");
        }
        if want.is_empty() && floor == 0 {
            return Ok(());
        }
        for _ in 0..2 {
            n.pass();
            n.rt.block_on(cs[0].pass(ms())).unwrap();
        }
        assert_eq!(rows(&n.rt, t), want, "nothing deleted is left");
        assert_eq!(n.x.stats.failures.load(Relaxed), 0);
        assert_eq!(late.x.stats.failures.load(Relaxed), 0);
    }
}
