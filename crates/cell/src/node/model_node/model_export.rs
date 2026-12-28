//! The table a cell exports (`export`) against a plain reference, while its leader is killed and
//! started again (as it was, or on an empty disk) and streams are deleted.

use super::*;
use leader0_node::export::{ExportConfig, Exporter};
use leader0_node::node::StreamConfig;

/// Each row of the table: stream, dedup key, payload.
type Rows = Vec<(String, Vec<u8>, Vec<u8>)>;

fn table(rt: &tokio::runtime::Runtime, cfg: &ExportConfig) -> Rows {
    let x: Exporter = Exporter::open(cfg).unwrap();
    let got = rt.block_on(async {
        let at = x.prefix();
        let table = x.replay(at, cfg.schema_string(), cfg.layout()).await?;
        let mut rows = vec![];
        for (path, f) in &table.files {
            rows.extend(x.read_file(at, path, f.size).await?);
        }
        anyhow::Ok(rows)
    });
    // (a file that compaction took meanwhile: looked at again)
    let Ok(rows) = got else {
        return vec![];
    };
    let mut rows: Rows = (rows.into_iter())
        .map(|r| (r.stream, r.key, r.payload))
        .collect();
    rows.sort();
    rows
}

#[derive(Clone, Copy, Debug)]
enum Step {
    /// A batch of the stream, its first event of a dedup key (which may be one sent before).
    Append(usize, u8),
    Delete(usize),
    Kill {
        wiped: bool,
    },
}

fn step() -> impl Strategy<Value = Step> {
    prop_oneof![
        6 => (0..2usize, 0..4u8).prop_map(|(s, k)| Step::Append(s, k)),
        1 => (0..2usize).prop_map(Step::Delete),
        1 => any::<bool>().prop_map(|wiped| Step::Kill { wiped }),
    ]
}

fn run_steps(steps: &[Step]) {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let out = tempfile::tempdir().unwrap();
    let export: ExportConfig = serde_json::from_value(serde_json::json!({
        "url": format!("file://{}", out.path().display()),
        "interval_ms": 20, "max_delay_ms": 0, "compact_grace_ms": 0, "compact_files": 3,
        "dedup_window_ms": 300_000,
    }))
    .unwrap();
    let mut cell = Cell::new(3, |c| {
        c.export = Some(export.clone());
        let of = StreamConfig {
            export: true,
            ..Default::default()
        };
        c.streams = [("x".into(), of.clone()), ("y".into(), of)].into();
    });
    // by stream: its epoch, the next sequence number of its writer, and what the table is to hold
    let mut streams = [("x", 1, 0, Rows::new()), ("y", 1, 0, Rows::new())];
    let holds = |want: &[(&str, u64, u64, Rows); 2]| {
        let mut want: Rows = want.iter().flat_map(|s| s.3.clone()).collect();
        want.sort();
        let mut got = vec![];
        let end = now() + Duration::from_secs(30);
        while got != want {
            assert!(
                now() < end,
                "{steps:?}: the table has {got:?}, not {want:?}"
            );
            std::thread::sleep(Duration::from_millis(50));
            got = table(&rt, &export);
        }
    };
    for &step in steps {
        match step {
            Step::Append(i, k) => {
                let (name, epoch, next, want) = &mut streams[i];
                let key = format!("k{k}").into_bytes();
                let payload = format!("{name} {epoch} {next}").into_bytes();
                let events = [(0, &key[..], &payload[..]), (0, &[][..], &payload[..])];
                let b = Batch::encode_keyed(&log(name, "w", *epoch), *next, &events).unwrap();
                assert_eq!(
                    cell.to(leader(&cell, &[0, 1, 2])).store(2, &b),
                    AckStatus::Ok
                );
                *next += 2;
                if !want.iter().any(|r| r.1 == key) {
                    want.push((name.to_string(), key, payload.clone()));
                }
                want.push((name.to_string(), vec![], payload));
            }
            Step::Delete(i) => {
                let (name, epoch, next, want) = &mut streams[i];
                let at = leader(&cell, &[0, 1, 2]);
                let c = Control::Delete {
                    stream: name.to_string(),
                };
                cell.to(at).tell(&c).unwrap();
                (*epoch, *next) = (*epoch + 1, 0);
                want.clear();
            }
            Step::Kill { wiped } => {
                // (what the table is to hold is there: the dedup ids are then in every log)
                holds(&streams);
                let at = leader(&cell, &[0, 1, 2]);
                cell.up[at].take().unwrap().end().unwrap();
                if wiped {
                    std::fs::remove_dir_all(&cell.cfgs[at].data_dir).unwrap();
                }
                cell.start(at);
                // (two disks of three lost at once are a lost cell: till the new one is taken in)
                if wiped {
                    until("the new disk is taken in", || {
                        cell.metric(at, "leader0_control_rejoining") == 0
                            && (0..3).all(|n| cell.metric(n, "leader0_voters_changing") == 0)
                    });
                }
            }
        }
    }
    holds(&streams);
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 6, max_shrink_iters: 40, ..Default::default() })]
    /// Why: whichever node exports, each event is in the table once, each dedup id once, and
    /// nothing of a deleted stream.
    #[test]
    fn the_table_is_the_reference_s(steps in prop::collection::vec(step(), 1..14)) {
        run_steps(&steps);
    }
}

/// Why: a node that comes to lead has no list of the ids the last one wrote: it reads them from
/// its log, or a copy of an id would be exported again.
#[test]
fn a_new_leader_skips_a_copy_of_an_id_the_last_one_exported() {
    use Step::{Append, Delete, Kill};
    let steps = [
        Append(0, 1),
        Append(1, 1),
        Kill { wiped: false },
        Append(0, 1),
        Kill { wiped: true },
        Append(0, 1),
        Kill { wiped: true },
        Append(0, 1),
        Delete(0),
        Append(0, 1),
        Append(1, 1),
    ];
    run_steps(&steps);
}

/// Why: an export that could not write for a while goes on from what retention left, and says how
/// much it passed over; it neither stops at the gap nor reads what was dropped.
#[test]
fn an_export_that_retention_overtook_goes_on_from_what_is_left() {
    let out = tempfile::tempdir().unwrap();
    let at = out.path().join("table");
    // (a file where the table's directory is to be: every pass fails)
    std::fs::write(&at, b"").unwrap();
    let export: ExportConfig = serde_json::from_value(serde_json::json!({
        "url": format!("file://{}", at.display()), "interval_ms": 20, "max_delay_ms": 0,
    }))
    .unwrap();
    let cell = Cell::new(1, |c| {
        c.export = Some(export.clone());
        let of = StreamConfig {
            export: true,
            retention_bytes: Some(1000),
            ..Default::default()
        };
        c.streams = [("x".into(), of)].into();
    });
    let l = log("x", "w", 1);
    let mut to = cell.to(leader(&cell, &[0]));
    (0..40).for_each(|i| assert_eq!(to.store(1, &batch(&l, i, 1, 0)), AckStatus::Ok));
    until("a pass failed", || {
        cell.metric(0, "leader0_export_failures_total") > 0
    });
    until("retention took some", || {
        let ends = to.tell(&Control::Ends { stream: "x".into() });
        matches!(ends, Ok(ControlResp::Ends { ends, .. }) if ends.iter().any(|e| e.2 > 0))
    });
    std::fs::remove_file(&at).unwrap();
    until("it skipped what went", || {
        cell.metric(0, "leader0_export_skipped_total") > 0
            && cell.metric(0, "leader0_export_rows_total") > 0
    });
    let skipped = cell.metric(0, "leader0_export_skipped_total");
    assert_eq!(
        skipped + cell.metric(0, "leader0_export_rows_total"),
        40,
        "each event is in the table or counted"
    );
}
