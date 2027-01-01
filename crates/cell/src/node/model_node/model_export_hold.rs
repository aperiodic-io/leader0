//! What the export holds before it commits (`Exporter::hold`): partitions, their cap and the
//! bytes a row and its messages count. Ported from
//! `crates/node/src/export_tests/model_export.rs` to the cell (#383); these need a configured
//! exporter, not a node, so they run on the `Rig`'s.

use super::rig::Rig;
use leader0_export::export::{Message, OTHER, Row, State, Val};

const DAY: u64 = 86_400_000_000;

fn row(s: &str, seq: u64, event_time_us: u64, accept_ms: u64) -> Row {
    Row {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
        seq,
        event_time_us,
        accept_ms,
        key: b"k".to_vec(),
        payload: format!(r#"{{"s":"{s}","p":1.5}}"#).into_bytes(),
        cols: vec![],
        messages: vec![],
    }
}

/// Why: a partitioned table keeps a bounded number of files open: the rows of a partition past
/// the cap go to one `other` partition of the day they were accepted, never lost.
#[test]
fn a_row_waits_in_its_partition_and_past_the_cap_in_other() {
    let more = serde_json::json!({
        "key": { "name": "sym", "from": { "json": "/s" } },
        "columns": [{ "name": "p", "from": { "json": "/p" }, "type": "double" }],
        "max_open_partitions": 1,
    });
    let r = Rig::with("delta", more);
    let rows = vec![
        row("A", 0, 2 * DAY, 9),
        row("A", 0, 2 * DAY + 1, 9),
        row("B", 0, 2 * DAY, 9),
        row("A", 0, 0, 3 * DAY / 1000),
    ];
    let mut st = State::default();
    r.x.hold(rows, 7, &mut st);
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

/// Why: event times of many days (a replay of history) must not open a file a day.
#[test]
fn event_times_of_many_days_open_no_more_partitions_than_the_cap() {
    let r = Rig::with("delta", serde_json::json!({ "max_open_partitions": 2 }));
    let rows = (1..=6).map(|d| Row {
        key: vec![],
        payload: vec![],
        ..row("", d, d * DAY, 9 * DAY / 1000)
    });
    let mut st = State::default();
    r.x.hold(rows.collect(), 7, &mut st);
    let got: Vec<(&str, usize)> = (st.rows.iter())
        .map(|(p, r)| (&p.dt[..], r.len()))
        .collect();
    assert_eq!(
        got,
        [("1970-01-02", 1), ("1970-01-03", 1), ("1970-01-10", 4)]
    );
}

/// Why: what waits is bounded by its bytes, so a row's messages count with it.
#[test]
fn what_waits_is_counted_with_its_messages() {
    let r = Rig::with("delta", serde_json::json!({}));
    let mut w = row("", 0, 1, 1);
    w.key = b"key".to_vec();
    w.payload = b"payload".to_vec();
    w.messages = vec![
        Message {
            hash: 1,
            role: None,
            content: "abcd".into(),
            first_seen_ns: 0,
            conversation_id: None,
        };
        2
    ];
    let mut st = State::default();
    r.x.hold(vec![w], 7, &mut st);
    assert_eq!(st.bytes, (7 + 3 + 64) + 2 * (4 + 64));
}

/// Why: a row with an event time is in the day of it, however small; one with none is in the day
/// it was accepted. And a commit's wait is from the first row held, not the last.
#[test]
fn a_row_is_in_the_day_of_its_event_time_or_else_of_its_accept_time() {
    let r = Rig::with("delta", serde_json::json!({}));
    let mut st = State::default();
    r.x.hold(vec![row("", 0, 1, 5 * DAY / 1000)], 7, &mut st);
    r.x.hold(vec![row("", 1, 0, 5 * DAY / 1000)], 9, &mut st);
    let days: Vec<&str> = st.rows.keys().map(|p| &p.dt[..]).collect();
    assert_eq!(days, ["1970-01-01", "1970-01-06"]);
    assert_eq!(st.since, Some(7));
}
