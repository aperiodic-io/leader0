//! The export's ids (`export::ids`): the list of what a node exported, and what waits for a log
//! its node lacks. Ported from `crates/node/src/export_tests/model_ids.rs` to the cell: the
//! tests that need no node (the rest follow, #383).

use super::*;
use leader0_export::export::ids::*;
use leader0_export::export::{File, NoExt, State, Table, app_id};
use leader0_export::summary::Db;
use std::collections::HashMap;
use std::time::Duration;

fn log(writer: &str) -> LogId {
    LogId {
        stream: "s".into(),
        writer: writer.into(),
        epoch: 1,
    }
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
    let mut st = State::<NoExt>::default();
    let mut t = Table::default();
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
/// Why (second review): a gap is read from a window before the newest row of its stream: a
/// row of another stream, exported while this one waited, says nothing of it.
#[test]
fn the_newest_row_is_the_stream_s_own() {
    let file = |topic: &str, at| File {
        topic: topic.into(),
        size: 1,
        max_accept_ms: at,
        max_epoch: 1,
        min_epoch: 1,
    };
    let mut st = State::<NoExt>::default();
    let mut t = Table::default();
    for (i, (s, at)) in [("s", 7), ("s", 5), ("r", 900)].into_iter().enumerate() {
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

// ---- a cell's node ----

use super::rig::Rig;
use crate::export::Cell;
use leader0_export::export::Host;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use tracing_subscriber::util::SubscriberInitExt;

/// Where a test's log lines go.
#[derive(Clone, Default)]
struct Buf(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

impl Buf {
    fn text(&self) -> String {
        String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
    }
}

impl std::io::Write for Buf {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(b);
        Ok(b.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl tracing_subscriber::fmt::MakeWriter<'_> for Buf {
    type Writer = Buf;
    fn make_writer(&self) -> Buf {
        self.clone()
    }
}

/// What this thread's node logs from here on.
fn logs() -> (Buf, impl Drop) {
    let buf = Buf::default();
    let sub = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(buf.clone());
    (buf, SubscriberInitExt::set_default(sub.finish()))
}
const GONE: &str = "logs in the table that no node holds";
const BEGINS: &str = "within the dedup window";

/// A node of the stream `s`, exporting to a table of its own, its reads all of the disk.
fn node(format: &str) -> Rig<Cell> {
    node_of(format, &["s"], None)
}

fn node_of(format: &str, streams: &[&str], at: Option<&std::path::Path>) -> Rig<Cell> {
    let extra = serde_json::json!({ "dedup_window_ms": 60_000 });
    Rig::open_with(format, extra, streams, at, |c| c.tail_cache_bytes = 0)
}

fn append(n: &mut Rig<Cell>, writer: &str, key: &[u8]) {
    append_at(n, writer, 0, key);
}

fn append_at(n: &mut Rig<Cell>, writer: &str, seq: u64, key: &[u8]) {
    let id = log(writer);
    let b = Batch::encode_keyed(&id, seq, &[(1, key, b"{}")]).unwrap();
    n.put_on(&id, &b, seq, 1);
}

/// A copy of the log of `writer` of `stream` on the node, as a peer's repair brings it.
fn put(n: &mut Rig<Cell>, stream: &str, writer: &str, key: &[u8]) {
    let id = LogId {
        stream: stream.into(),
        ..log(writer)
    };
    let b = Batch::encode_keyed(&id, 0, &[(1, key, b"{}")]).unwrap();
    n.put_on(&id, &b, 0, 1);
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

fn copies(n: &mut Rig<Cell>, want: u64) {
    n.pass();
    assert_eq!(n.x.stats.late_copies.load(Relaxed), want);
}

fn rows(n: &Rig<Cell>) -> u64 {
    n.x.stats.rows.load(Relaxed)
}

fn export_ids(n: &Rig<Cell>) -> (Vec<Id>, HashMap<LogId, u64>) {
    n.host.db().export_ids("_").unwrap()
}

fn state_known(n: &Rig<Cell>, id: &LogId) -> Option<u64> {
    let id = app_id(id);
    n.rt.block_on(async { n.x.state.lock().await["_"].known.get(&id).copied() })
}

/// A flag that the node's wait for its peers to fill its logs asks.
fn filled(n: &Rig<Cell>, start: bool) -> std::sync::Arc<AtomicBool> {
    let full = std::sync::Arc::new(AtomicBool::new(start));
    let f = full.clone();
    _ = n.x.filled.set(Box::new(move || f.load(Relaxed)));
    full
}

fn forget(db: &Db) {
    let tx = db.write().unwrap();
    tx.open_table(IDS).unwrap().retain(|_, _| false).unwrap();
    tx.open_table(MARKS).unwrap().retain(|_, _| false).unwrap();
    tx.commit().unwrap();
}

/// Why: a restarted node holds the ids it exported from its own disk: with the table's data
/// files gone from the store, the restart exports on and still skips the copy of an id
/// (rebuilt from the files, each pass failed on the first it could not read).
fn no_file_is_read(format: &str) {
    let mut n = node(format);
    append(&mut n, "a", b"k");
    n.pass();
    assert_eq!(no_data(&n.table), 1);
    let mut n = n.reopen();
    append(&mut n, "b", b"k");
    append(&mut n, "c", b"new");
    n.pass();
    assert_eq!(n.x.stats.late_copies.load(Relaxed), 1);
    assert_eq!(rows(&n), 1);
}

#[test]
fn a_restart_reads_no_file_of_a_delta_table() {
    no_file_is_read("delta");
}

#[test]
fn a_restart_reads_no_file_of_an_iceberg_table() {
    no_file_is_read("iceberg");
}

/// Why: the list lost with the disk, or never written (a table of a release before it), the
/// ids are the node's log's, which its peers fill again; and what the log gave is on the
/// list then (the model's `ids_whole`: the next start no longer reads it there).
#[test]
fn the_list_lost_the_ids_are_the_logs_and_listed_again() {
    let mut n = node("delta");
    append(&mut n, "a", b"k");
    append(&mut n, "n", b"");
    copies(&mut n, 0);
    let was = export_ids(&n);
    assert_eq!(
        (was.0.len(), was.1.len()),
        (1, 2),
        "a keyless event has no id"
    );
    forget(&n.host.db());
    let mut n = n.reopen();
    append(&mut n, "b", b"k");
    let (said, _on) = logs();
    copies(&mut n, 1);
    let said = said.text();
    assert!(!said.contains(GONE) && !said.contains(BEGINS), "{said}");
    let (ids, marks) = export_ids(&n);
    assert_eq!(ids, was.0);
    assert_eq!(marks.get(&log("a")), Some(&1));
}

/// Why (the model's `wait_fill`): a cluster's node whose disk was wiped exports nothing
/// until its peers filled its logs, or it would take a copy of what the table holds for new.
#[test]
fn a_wiped_node_waits_for_its_logs() {
    let mut first = node("delta");
    append(&mut first, "a", b"k");
    copies(&mut first, 0);
    let mut n = first.wiped();
    let full = filled(&n, false);
    append(&mut n, "b", b"k");
    copies(&mut n, 0);
    assert_eq!(rows(&n), 0, "it waits");
    // (its peers have not filled log a: the list says so, not that it is whole)
    assert_eq!(export_ids(&n).1.get(&log("a")), None);
    // (a peer's repair: the log it holds)
    append(&mut n, "a", b"k");
    full.store(true, Relaxed);
    copies(&mut n, 1);
    assert_eq!(rows(&n), 0);
}

/// Why (review of this change): a node with the table loaded reads a stream on from another
/// node's watermark (a takeover): the ids below it are its logs' to give, before it reads,
/// and its list is whole then, so a later start holds them too.
#[test]
fn a_loaded_table_takes_over_a_stream_with_its_ids() {
    let mut a = node("delta");
    let mut b = a.wiped();
    // (b loads the table; then a exports its log, which b holds as a replica would)
    copies(&mut b, 0);
    append(&mut a, "a", b"k");
    copies(&mut a, 0);
    b.rt.block_on(async {
        let mut states = b.x.state.lock().await;
        b.x.catch_up(states.get_mut("_").unwrap(), true)
            .await
            .unwrap();
    });
    append(&mut b, "a", b"k");
    append(&mut b, "b", b"k");
    copies(&mut b, 1);
    assert_eq!(state_known(&b, &log("a")), Some(1));
    let mut b = b.reopen();
    append(&mut b, "c", b"k");
    // (the pass before wrote no row, so no commit: log b's copy is read again)
    copies(&mut b, 2);
}

/// Why (review of this change): a log this node does not hold, and no peer will bring, does
/// not stop its stream, now or at a later start with a peer down: there is nothing more of
/// it to hold, and the list says so.
#[test]
fn a_log_no_node_holds_is_given_up_once() {
    let mut first = node("delta");
    append(&mut first, "a", b"k");
    copies(&mut first, 0);
    let mut n = first.wiped();
    append(&mut n, "b", b"new");
    let (said, _on) = logs();
    copies(&mut n, 0);
    assert!(said.text().contains(&format!("has 1 {GONE}")));
    assert_eq!(rows(&n), 1);
    let (_, marks) = export_ids(&n);
    assert_eq!(
        (marks.get(&log("a")), marks.get(&log("b"))),
        (Some(&1), Some(&1))
    );
}

/// Why: a log lost whose events are all a window old costs no id: the operator is not told
/// of copies that cannot come.
#[test]
fn a_lost_log_older_than_the_window_is_not_said() {
    let mut first = node("delta");
    append(&mut first, "a", b"k");
    copies(&mut first, 0);
    let accept = export_ids(&first).0[0].accept;
    for (later, told) in [(59_999, true), (60_000, false), (90_000, false)] {
        let mut n = first.wiped();
        append(&mut n, "a2", b"");
        let (said, _on) = logs();
        // (its rows wait: the table's newest stays log a's)
        n.x.faults.lock().fail_commit = true;
        _ = n.try_pass_at(accept + later);
        assert_eq!(said.text().contains(GONE), told, "{later}");
    }
}

/// A node on an empty disk, over the table that `log` a's events `from` and on are in, its
/// peers having filled it with what they hold: the log from there. (The first node, whose
/// table it is, too.)
fn replaced(from: u64) -> (Rig<Cell>, Rig<Cell>) {
    let mut first = node("delta");
    let held = Batch::encode_keyed(&log("a"), from, &[(1, b"k", b"{}")]).unwrap();
    for seq in 0..from {
        let b = Batch::encode_keyed(&log("a"), seq, &[(1, b"", b"{}")]).unwrap();
        first.put_on(&log("a"), &b, seq, 1);
    }
    first.put_on(&log("a"), &held, from, 1);
    copies(&mut first, 0);
    let mut n = first.wiped();
    n.put_on(&log("a"), &held, from, 1);
    (first, n)
}

/// Why (third review): a stream given up after `FILL_WAIT` stays so when a pass fails and
/// the table is read again: a store that fails now and then does not stop it for good. It
/// is waited for however long the passes are apart.
#[test]
fn a_stream_given_up_is_not_waited_for_after_a_failed_pass() {
    let (_first, mut n) = replaced(1);
    _ = n.x.filled.set(Box::new(|| false));
    append(&mut n, "b", b"one");
    copies(&mut n, 0);
    assert_eq!(rows(&n), 0, "it waits");
    // (a pass 11 minutes later is the next)
    let ago = now() - FILL_WAIT - Duration::from_secs(60);
    *n.x.waiting.lock().get_mut("s").unwrap() = ago;
    n.x.faults.lock().fail_commit = true;
    assert!(n.try_pass_at(leader0_wire::cursor::now_ms()).is_err());
    copies(&mut n, 0);
    append(&mut n, "c", b"two");
    copies(&mut n, 0);
    assert!(n.x.waiting.lock().is_empty() && !n.x.lost.lock().is_empty());
    let txns = n.rt.block_on(async {
        n.x.state.lock().await["_"]
            .table
            .as_ref()
            .unwrap()
            .txns
            .len()
    });
    assert_eq!(txns, 3);
}

/// Exports log a's events of `keys`; then a node on an empty disk, which its peers filled
/// with those of `held`, in that order.
fn refilled(keys: &[&[u8]], held: &[u64]) -> (Rig<Cell>, Rig<Cell>) {
    let mut first = node("delta");
    for (seq, key) in keys.iter().enumerate() {
        append_at(&mut first, "a", seq as u64, key);
    }
    copies(&mut first, 0);
    let mut n = first.wiped();
    for &seq in held {
        append_at(&mut n, "a", seq, keys[seq as usize]);
        // (a millisecond each: of two of the same one, retention takes the lower first)
        std::thread::sleep(Duration::from_millis(2));
    }
    (first, n)
}

/// Why: a log longer than one read is read to its end, and past a hole only once its stream
/// is given up: then to its end too.
#[test]
fn a_log_longer_than_one_read_is_read_to_its_end() {
    let keys: [&[u8]; 5] = [b"k0", b"k1", b"k2", b"k3", b"k4"];
    let (_first, mut n) = refilled(&keys, &[0, 1, 2, 3, 4]);
    _ = n.x.filled.set(Box::new(|| true));
    append(&mut n, "b", b"k4");
    copies(&mut n, 1);
    assert_eq!(state_known(&n, &log("a")), Some(5));

    let (_first, mut n) = refilled(&keys, &[0, 1, 3, 4]);
    _ = n.x.filled.set(Box::new(|| true));
    append(&mut n, "b", b"k4");
    copies(&mut n, 0);
    assert_eq!(rows(&n), 0, "it waits");
    let ago = now() - FILL_WAIT;
    n.x.waiting.lock().insert("s".into(), ago);
    // (a cell reads no batch past a hole: the copy of k4 held there is not known for one)
    n.pass();
    assert_eq!(n.x.stats.late_copies.load(Relaxed), 0);
    assert_eq!(rows(&n), 1, "the copy of k4 past the hole is exported");
    assert_eq!(state_known(&n, &log("a")), Some(2), "to the hole");
}

/// Why: a stream's wait is counted from when it began to wait: over passes that do not read
/// it too, and anew once its logs were whole.
#[test]
fn a_wait_ends_when_its_logs_are_whole() {
    let mut n = node("delta");
    for s in ["s", "r"] {
        n.x.waiting.lock().insert(s.into(), now());
    }
    append(&mut n, "a", b"k");
    copies(&mut n, 0);
    assert_eq!(n.x.waiting.lock().keys().collect::<Vec<_>>(), ["r"]);
}

/// Why: a stream deleted and written again is listed as any: its new log is at the floor.
#[test]
fn a_stream_written_again_after_its_delete_is_listed() {
    let mut n = node("delta");
    append(&mut n, "a", b"k");
    copies(&mut n, 0);
    let floor = n.delete("s");
    let again = LogId {
        epoch: floor,
        ..log("a")
    };
    assert!(again.epoch > 1);
    let b = Batch::encode_keyed(&again, 0, &[(1, b"k", b"{}")]).unwrap();
    n.put_on(&again, &b, 0, 1);
    copies(&mut n, 0);
    let (ids, marks) = export_ids(&n);
    assert_eq!(ids.iter().map(|i| &i.log).collect::<Vec<_>>(), [&again]);
    assert_eq!(marks, [(again.clone(), 1)].into());
    // (the next look for deleted logs, after a delete or a start, leaves it there)
    n.x.purge.store(true, Relaxed);
    copies(&mut n, 0);
    assert!(!n.x.purge.load(Relaxed));
    let (ids, marks) = export_ids(&n);
    assert_eq!(ids.len(), 1);
    assert_eq!(marks, [(again, 1)].into());
}

/// Why: the list holds a window, no more: an id a window before a sweep goes with the next
/// commit, one a millisecond newer stays.
#[test]
fn an_id_leaves_the_list_a_window_after_it() {
    for (later, held) in [(59_999, true), (60_000, false)] {
        let mut n = node("delta");
        append(&mut n, "a", b"k");
        copies(&mut n, 0);
        let list = |n: &Rig<Cell>| export_ids(n).0;
        let at = list(&n)[0].accept + later;
        for w in ["b", "c"] {
            append(&mut n, w, w.as_bytes());
            n.pass_at(at);
        }
        assert_eq!(list(&n).iter().any(|i| i.key == b"k"), held, "{later}");
    }
}

/// Why: a node alone has no peer to bring what it lost: it reads on at once, and says once
/// that the ids are gone. The ids of many streams are listed in more than one commit.
#[test]
fn a_node_alone_reads_on_without_what_it_lost() {
    let mut first = node_of("delta", &["s", "r"], None);
    let keys: Vec<Vec<u8>> = (0..CHUNK as u8).map(|k| vec![k]).collect();
    let many: Vec<_> = keys.iter().map(|k| (1, &k[..], &b"{}"[..])).collect();
    let from = |stream: &str| LogId {
        stream: stream.into(),
        ..log("a")
    };
    let batches = ["r", "s"].map(|s| (from(s), Batch::encode_keyed(&from(s), 0, &many).unwrap()));
    let tail = Batch::encode_keyed(&log("a"), CHUNK as u64, &[(1, b"tail", b"{}")]).unwrap();
    for (id, b) in &batches {
        first.put_on(id, b, 0, CHUNK as u64);
    }
    first.put_on(&log("a"), &tail, CHUNK as u64, 1);
    copies(&mut first, 0);
    let mut n = first.wiped();
    for (id, b) in &batches {
        n.put_on(id, b, 0, CHUNK as u64);
    }
    append(&mut n, "b", &keys[0]);
    put(&mut n, "r", "b", &keys[1]);
    let (said, _on) = logs();
    copies(&mut n, 2);
    assert!(said.text().contains(&format!("has 1 {GONE}")));
    let (ids, marks) = export_ids(&n);
    assert_eq!(ids.len(), 2 * CHUNK);
    assert_eq!(marks.get(&log("a")), Some(&(CHUNK as u64 + 1)), "for good");
}

/// Why (fourth review): a log given up is looked at again: once its peers brought it, the
/// ids of it are held, and the list says it is whole.
#[test]
fn a_log_given_up_is_looked_at_again() {
    let (first, n) = replaced(1);
    drop(n);
    let mut n = first.wiped();
    _ = n.x.filled.set(Box::new(|| false));
    append(&mut n, "b", b"new");
    copies(&mut n, 0);
    let ago = now() - FILL_WAIT;
    *n.x.waiting.lock().get_mut("s").unwrap() = ago;
    copies(&mut n, 0);
    assert_eq!(rows(&n), 1, "it is given up");
    append(&mut n, "e", b"early");
    copies(&mut n, 0);
    let a = app_id(&log("a"));
    assert_eq!(n.x.lost.lock()[&a].1, FILL_WAIT, "not looked at before");
    // (looked at again, and not there yet: twice as long till the next)
    let again = |n: &Rig<Cell>| {
        for at in n.x.lost.lock().values_mut() {
            at.0 -= at.1;
        }
    };
    again(&n);
    append(&mut n, "d", b"more");
    copies(&mut n, 0);
    assert_eq!(n.x.lost.lock()[&app_id(&log("a"))].1, FILL_WAIT * 2);
    // (its peer is back)
    append(&mut n, "a", b"");
    let id = log("a");
    let held = Batch::encode_keyed(&id, 1, &[(1, b"k", b"{}")]).unwrap();
    n.put_on(&id, &held, 1, 1);
    again(&n);
    append(&mut n, "c", b"k");
    copies(&mut n, 1);
    assert!(n.x.lost.lock().is_empty());
    let (_, marks) = export_ids(&n);
    assert_eq!(marks.get(&log("a")), Some(&2));
}

/// Why (second review): a takeover may be ahead of this replica's repair: a log short of the
/// table's watermark waits for the rest though every peer was followed once.
#[test]
fn a_replica_short_of_the_watermark_waits_for_the_rest() {
    let mut first = node("delta");
    let next = Batch::encode_keyed(&log("a"), 1, &[(1, b"k", b"{}")]).unwrap();
    append(&mut first, "a", b"first");
    first.put_on(&log("a"), &next, 1, 1);
    copies(&mut first, 0);
    let mut n = first.wiped();
    _ = n.x.filled.set(Box::new(|| true));
    append(&mut n, "a", b"first");
    append(&mut n, "b", b"k");
    copies(&mut n, 0);
    assert_eq!(rows(&n), 0, "it waits");
    n.put_on(&log("a"), &next, 1, 1);
    copies(&mut n, 1);
    assert_eq!(rows(&n), 0);
}

/// Why (review of this change): a deleted stream's keys and names leave the node's database
/// with the next pass, though nothing more is exported.
fn a_deleted_stream_leaves_the_list(format: &str) {
    let mut n = node(format);
    append(&mut n, "a", b"k");
    copies(&mut n, 0);
    assert_eq!(export_ids(&n).0.len(), 1);
    let route = |_: &str| Some(("_".to_string(), false));
    assert!(n.x.route.set(Box::new(route)).is_ok());
    n.delete("s");
    copies(&mut n, 0);
    let (ids, marks) = export_ids(&n);
    assert!(ids.is_empty() && marks.is_empty(), "{ids:?} {marks:?}");
    // (its files went: a scope deleted with no delete here is looked for at the next pass)
    assert!(n.x.purge.load(Relaxed));
}

#[test]
fn a_deleted_stream_leaves_the_list_of_a_delta_table() {
    a_deleted_stream_leaves_the_list("delta");
}

#[test]
fn a_deleted_stream_leaves_the_list_of_an_iceberg_table() {
    a_deleted_stream_leaves_the_list("iceberg");
}

/// Why (second review): while a stream waits for one of its logs, the ids of the others are
/// held, however long it waits: nothing of it is read, so an unread copy may be as old.
#[test]
fn a_waiting_stream_s_ids_are_not_swept() {
    let mut first = node("delta");
    append(&mut first, "a", b"k");
    append(&mut first, "b", b"other");
    copies(&mut first, 0);
    let mut n = first.wiped();
    let full = filled(&n, false);
    append(&mut n, "a", b"k");
    append(&mut n, "c", b"k");
    let later = leader0_wire::cursor::now_ms() + 120_000;
    n.pass_at(later);
    append(&mut n, "b", b"other");
    full.store(true, Relaxed);
    copies(&mut n, 1);
    assert_eq!(rows(&n), 0);
}

/// Why (second review): a commit in the middle of a pass may learn of another node's (the
/// one that died): the streams read after it are filled again first.
fn a_commit_in_a_pass_learns_of_a_gap(format: &str) {
    let extra = serde_json::json!({ "dedup_window_ms": 60_000, "target_file_bytes": 1 });
    let mut a = Rig::open_with(format, extra, &["s", "r"], None, |c| c.tail_cache_bytes = 0);
    let mut b = a.wiped();
    copies(&mut b, 0);
    append(&mut a, "a", b"k");
    copies(&mut a, 0);
    put(&mut b, "r", "w", b"backlog");
    append(&mut b, "a", b"k");
    append(&mut b, "b", b"k");
    copies(&mut b, 1);
    assert_eq!(rows(&b), 1);
}

#[test]
fn a_commit_in_a_pass_learns_of_a_gap_in_delta() {
    a_commit_in_a_pass_learns_of_a_gap("delta");
}

#[test]
fn a_commit_in_a_pass_learns_of_a_gap_in_iceberg() {
    a_commit_in_a_pass_learns_of_a_gap("iceberg");
}

/// Why (second review, N2's other shape): a stream another node exported for a while, and
/// read nothing of, comes back with an unread copy of an id this node swept meanwhile.
#[test]
fn a_stream_back_from_another_node_has_its_ids() {
    let mut n = node("delta");
    let ours = std::sync::Arc::new(AtomicBool::new(true));
    let o = ours.clone();
    let route = move |_: &str| o.load(Relaxed).then(|| ("_".to_string(), false));
    assert!(n.x.route.set(Box::new(route)).is_ok());
    append(&mut n, "a", b"k");
    copies(&mut n, 0);
    ours.store(false, Relaxed);
    append(&mut n, "b", b"k");
    let later = leader0_wire::cursor::now_ms() + 120_000;
    n.pass_at(later);
    ours.store(true, Relaxed);
    copies(&mut n, 1);
    assert_eq!(rows(&n), 1);
}

/// Why (second review): the rows of a stream deleted while they waited go with a commit,
/// which writes nothing of the stream's names back to the list.
#[test]
fn a_stream_deleted_with_rows_waiting_leaves_the_list() {
    let extra = serde_json::json!({ "dedup_window_ms": 60_000, "max_delay_ms": 60_000 });
    let mut n = Rig::open_with("delta", extra, &["s", "r"], None, |c| {
        c.tail_cache_bytes = 0
    });
    append(&mut n, "a", b"k");
    put(&mut n, "r", "w", b"k");
    copies(&mut n, 0);
    n.delete("s");
    let later = leader0_wire::cursor::now_ms() + 61_000;
    n.pass_at(later);
    let (ids, marks) = export_ids(&n);
    assert_eq!((ids.len(), marks.len()), (1, 1), "{ids:?} {marks:?}");
    assert!(ids[0].log.stream == "r" && marks.keys().all(|l| l.stream == "r"));
}

/// Why: only a log kept for less than the window can lose an id's first copy, and the
/// operator is told of its stream, whichever limit is the shorter; the node still starts.
#[test]
fn a_log_shorter_than_the_window_is_said() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = NodeConfig::single(0, "a", dir.path().into(), "tok".into());
    c.export = Some(
        serde_json::from_value(serde_json::json!({
            "url": "file:///t", "max_delay_ms": 0, "dedup_window_ms": 60_000,
        }))
        .unwrap(),
    );
    let class = StreamConfig {
        export: true,
        ..Default::default()
    };
    c.streams.insert("s".into(), class);
    assert_eq!(crate::export::short_logs(&c), None);
    c.streams.get_mut("s").unwrap().retention_ms = Some(60_000);
    assert_eq!(crate::export::short_logs(&c), None);
    c.streams.get_mut("s").unwrap().retention_ms = Some(59_999);
    assert!(crate::export::short_logs(&c).unwrap().contains("[\"s\"]"));
    c.streams.get_mut("s").unwrap().retention_ms = None;
    c.retention_ms = Some(1);
    assert!(crate::export::short_logs(&c).is_some());
    c.streams.get_mut("s").unwrap().export = false;
    assert_eq!(crate::export::short_logs(&c), None);
    c.streams.get_mut("s").unwrap().export = true;
    c.export.as_mut().unwrap().dedup_window_ms = None;
    assert_eq!(crate::export::short_logs(&c), None);
    c.dedup_window_ms = Some(2);
    assert!(crate::export::short_logs(&c).is_some());
    // (the node still starts)
    let (export, streams) = (c.export.clone(), c.streams.clone());
    let (_dir, ..) = lone(|n| {
        (n.export, n.streams) = (export.clone(), streams.clone());
        (n.dedup_window_ms, n.retention_ms) = (Some(2), Some(1));
    });
}

/// Why: a record damaged on the disk below the watermark does not stop a node alone, which
/// has no peer to repair it from; the log is not said to be whole, and is looked at again.
#[test]
fn a_batch_that_does_not_read_is_not_said_whole() {
    use std::os::unix::fs::FileExt;
    let (first, mut n) = {
        let mut first = node("delta");
        append(&mut first, "a", b"k");
        copies(&mut first, 0);
        let mut n = first.wiped();
        append(&mut n, "a", b"k");
        (first, n)
    };
    let held = Batch::encode_keyed(&log("a"), 0, &[(1, b"k", b"{}")]).unwrap();
    let mut files = vec![];
    fn walk(d: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
        for e in std::fs::read_dir(d).unwrap().flatten() {
            let p = e.path();
            if p.is_dir() {
                walk(&p, out)
            } else {
                out.push(p)
            }
        }
    }
    walk(n.data().as_path(), &mut files);
    let hit = files.into_iter().find_map(|p| {
        let b = std::fs::read(&p).ok()?;
        let at = b.windows(held.len()).position(|w| w == &held[..])?;
        Some((p, (at + held.len() - 1) as u64, b[at + held.len() - 1]))
    });
    let (p, at, was) = hit.expect("the batch on the disk");
    let f = std::fs::File::options().write(true).open(p).unwrap();
    f.write_all_at(&[was ^ 0x20], at).unwrap();
    append(&mut n, "b", b"new");
    copies(&mut n, 0);
    assert_eq!(rows(&n), 1);
    assert!(n.x.lost.lock().contains_key(&app_id(&log("a"))));
    let (_, marks) = export_ids(&n);
    assert_eq!(marks.get(&log("a")).copied().unwrap_or(0), 0);
    drop(first);
}

/// Why: a node whose log begins past what the table holds of it, retention having taken the
/// start, says so, and does not take the log for one that holds nothing.
#[test]
fn a_node_reads_a_log_whose_start_retention_took() {
    let mut first = node("delta");
    for seq in 0..600 {
        append_at(&mut first, "a", seq, b"");
    }
    copies(&mut first, 0);
    let table = first.table.clone();
    let mut n = Rig::open_with(
        "delta",
        serde_json::json!({ "dedup_window_ms": 60_000 }),
        &["s"],
        Some(&table),
        |c| {
            c.tail_cache_bytes = 0;
            c.retention_interval_ms = 20;
            c.segment_size = 16 << 10;
            c.streams.get_mut("s").unwrap().retention_bytes = Some(1000);
        },
    );
    for seq in 0..600 {
        append_at(&mut n, "a", seq, b"k");
    }
    let t = std::time::Instant::now();
    loop {
        n.n.turn().unwrap();
        let first = crate::read::View::of(&n.n.core.table, "s", |l| (0, l.next))
            .and_then(|v| v.records(&n.n.core.segs).ok())
            .and_then(|(r, _)| r.first().map(|r| r.first));
        if first.is_some_and(|f| f > 0) {
            break;
        }
        assert!(t.elapsed().as_secs() < 30, "retention took nothing");
    }
    let _full = filled(&n, true);
    let (said, _on) = logs();
    append_at(&mut n, "b", 0, b"k");
    n.pass();
    assert!(said.text().contains(BEGINS), "{}", said.text());
    assert_eq!(export_ids(&n).1.get(&log("a")), Some(&600));
}

/// Why: a restarted node holds the ids of what it exported from its own list, not from its log:
/// a log whose start retention took still says a copy is one.
#[test]
fn a_restart_holds_the_ids_of_a_log_retention_took_the_start_of() {
    // (retention is on from the restart: the first pass reads the log whole)
    let on = std::sync::Arc::new(AtomicBool::new(false));
    let keep = on.clone();
    let mut n = Rig::open_with(
        "delta",
        serde_json::json!({ "dedup_window_ms": 60_000 }),
        &["s"],
        None,
        move |c| {
            c.tail_cache_bytes = 0;
            c.retention_interval_ms = 20;
            c.segment_size = 16 << 10;
            if keep.load(Relaxed) {
                c.streams.get_mut("s").unwrap().retention_bytes = Some(1000);
            }
        },
    );
    append_at(&mut n, "a", 0, b"k");
    for seq in 1..600 {
        append_at(&mut n, "a", seq, b"");
    }
    copies(&mut n, 0);
    assert_eq!(rows(&n), 600);
    on.store(true, Relaxed);
    let mut n = n.reopen();
    let start = |n: &Rig<Cell>| {
        crate::read::View::of(&n.n.core.table, "s", |l| (0, l.next))
            .and_then(|v| v.records(&n.n.core.segs).ok())
            .and_then(|(r, _)| r.first().map(|r| r.first))
    };
    let t = std::time::Instant::now();
    while !start(&n).is_some_and(|f| f > 0) {
        n.n.turn().unwrap();
        assert!(t.elapsed().as_secs() < 30, "retention took nothing");
    }
    append(&mut n, "b", b"k");
    copies(&mut n, 1);
}
