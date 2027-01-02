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
