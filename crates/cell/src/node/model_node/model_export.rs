//! The table a cell exports (`export`) against a plain reference, while its leader is killed and
//! started again (as it was, or on an empty disk) and streams are deleted.

use super::*;
use leader0_export::config::StreamConfig;
use leader0_export::export::{ExportConfig, Exporter};

/// Each row of the table: stream, dedup key, payload.
type Rows = Vec<(String, Vec<u8>, Vec<u8>)>;

fn table(rt: &tokio::runtime::Runtime, cfg: &ExportConfig) -> Rows {
    let x: Exporter = Exporter::open(cfg).unwrap();
    // (a table this makes, if the node has not yet, is stamped as a scope's, as the node's are)
    _ = x.route.set(Box::new(|_: &str| None));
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

/// How many files the table holds, once it reads: an emptied table is one that reads with none.
fn files(rt: &tokio::runtime::Runtime, cfg: &ExportConfig) -> Option<usize> {
    let x: Exporter = Exporter::open(cfg).unwrap();
    // (a table this makes, if the node has not yet, is stamped as a scope's, as the node's are)
    _ = x.route.set(Box::new(|_: &str| None));
    let table = rt.block_on(x.replay(x.prefix(), cfg.schema_string(), cfg.layout()));
    table.ok().map(|t| t.files.len())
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

/// Why: the exporter asks a cell's node as it asks a lone one. A log of a stream with two writers
/// is read alone, a stream that is not there gives nothing, and a node that stops says nothing
/// that a pass would take for the logs' end.
#[test]
fn a_cell_s_host_reads_one_log_at_a_time_and_nothing_of_a_node_that_stops() {
    use leader0_export::export::Host;
    let x = StreamConfig {
        export: true,
        ..Default::default()
    };
    let (dir, mut n, mut to, _) = lone(|c| c.streams = [("x".into(), x.clone())].into());
    for w in ["w1", "w2"] {
        let b = encode_append(1, &batch(&log("x", w, 1), 0, 2, 0));
        to.put(Kind::Append, &b).unwrap();
    }
    until("both are applied", || {
        n.turn().unwrap();
        let t = &n.core.table;
        t.get("x")
            .is_some_and(|s| s.logs.iter().all(|l| l.next == 2) && s.logs.len() == 2)
    });
    let cfg = n.cfg.clone();
    let db =
        |name: &str| leader0_export::summary::Db::open(&dir.path().join(name), 1 << 20).unwrap();
    // (a node is its loop's: the host's asks are run by this thread, the host's calls by another)
    let (tx, asks) = std::sync::mpsc::channel::<crate::export::Ask>();
    let tx = parking_lot::Mutex::new(tx);
    let send = Box::new(move |f| tx.lock().send(f).is_ok());
    let host = crate::export::host(cfg.clone(), db("a.redb"), send);
    let calls = std::thread::spawn(move || {
        let w1 = log("x", "w1", 1);
        let got = host.batches(&w1, 0, 1 << 20).unwrap();
        assert_eq!(
            got.iter().map(|b| &b.0).collect::<Vec<_>>(),
            [&batch(&w1, 0, 2, 0)]
        );
        assert_eq!(host.past_gone(&w1, 0), u64::MAX);
        assert!(host.cursor_at("none", 0).unwrap().is_empty());
        assert_eq!(host.appended().len(), 2);
    });
    while !calls.is_finished() {
        if let Ok(f) = asks.recv_timeout(Duration::from_millis(10)) {
            f(&n);
        }
    }
    calls.join().unwrap();
    let gone = crate::export::host(cfg, db("b.redb"), Box::new(|_| false));
    assert!(gone.appended().is_empty() && gone.deleted_below("x") == 0);
    let (held, e) = gone.held(&mut Default::default());
    assert!(held.is_empty() && e.is_some());
}

/// Why: the exporter reads a log's dedup ids from where the log begins on this node. Of one whose
/// start retention took, that is the first batch it kept: a read from before it that gave nothing
/// would have the exporter take the log for one that holds nothing.
#[test]
fn a_cell_s_host_reads_a_log_whose_start_went_from_the_first_it_kept() {
    use leader0_export::export::Host;
    let x = StreamConfig {
        export: true,
        retention_bytes: Some(1000),
        ..Default::default()
    };
    let (dir, mut n, mut to, _) = lone(|c| {
        c.retention_interval_ms = 20;
        c.streams = [("x".into(), x.clone())].into();
    });
    let l = log("x", "w", 1);
    for i in 0..40 {
        to.put(Kind::Append, &encode_append(1, &batch(&l, i, 1, 0)))
            .unwrap();
    }
    let kept = |n: &Node| {
        let v = crate::read::View::of(&n.core.table, "x", |l| (0, l.next))?;
        let (recs, _) = v.records(&n.core.segs).ok()?;
        recs.first().map(|r| r.first)
    };
    until("retention took its start", || {
        n.turn().unwrap();
        let next = n.core.table.get("x").map(|s| s.logs[0].next);
        next == Some(40) && kept(&n).is_some_and(|f| f > 0)
    });
    let first = kept(&n).unwrap();
    let db = leader0_export::summary::Db::open(&dir.path().join("a.redb"), 1 << 20).unwrap();
    let (tx, asks) = std::sync::mpsc::channel::<crate::export::Ask>();
    let tx = parking_lot::Mutex::new(tx);
    let send = Box::new(move |f| tx.lock().send(f).is_ok());
    let host = crate::export::host(n.cfg.clone(), db, send);
    let calls = std::thread::spawn(move || {
        let got = host.batches(&l, 0, 1).unwrap();
        assert_eq!(
            got.iter().map(|b| &b.0).collect::<Vec<_>>(),
            [&batch(&l, first, 1, 0)]
        );
    });
    while !calls.is_finished() {
        if let Ok(f) = asks.recv_timeout(Duration::from_millis(10)) {
            f(&n);
        }
    }
    calls.join().unwrap();
}

/// Why: the export's ids are a database of the node's. A write of it that failed fences it
/// (`Db::fence_with`, the export's `fatal`): it may have lost what it wrote, and the node stops, as
/// at an fsync of its log that fails (Ack means durable), to recover at its next start.
#[test]
fn a_node_whose_export_database_is_fenced_stops() {
    let out = tempfile::tempdir().unwrap();
    let export: ExportConfig = serde_json::from_value(serde_json::json!({
        "url": format!("file://{}", out.path().join("table").display()), "interval_ms": 20,
    }))
    .unwrap();
    let x = StreamConfig {
        export: true,
        ..Default::default()
    };
    let (_dir, mut n, _to, _) = lone(|c| {
        c.export = Some(export.clone());
        c.streams = [("x".into(), x.clone())].into();
    });
    n.turn().unwrap();
    let fatal = n.export.as_ref().expect("it exports").fatal.clone();
    fatal.store(true, std::sync::atomic::Ordering::Release);
    let end = now() + Duration::from_secs(20);
    let e = loop {
        if let Err(e) = n.turn() {
            break e;
        }
        assert!(now() < end, "it goes on");
    };
    let fatal = matches!(e.downcast_ref(), Some(leader0_storage::Error::Fatal(_)));
    assert!(fatal, "{e:#}");
}

/// Why: a stream to export and nothing to export it to is refused before anything is written, and
/// one that keeps its log for less than the dedup window is said to start with.
#[test]
fn an_export_s_config_is_refused_or_said_before_it_starts() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = NodeConfig::single(0, "d", dir.path().join("n"), "own".into());
    let x = StreamConfig {
        export: true,
        retention_ms: Some(1),
        ..Default::default()
    };
    c.streams = [("x".into(), x)].into();
    let e = crate::export::check(&c).unwrap_err().to_string();
    assert!(e.contains("\"x\" export"), "{e}");
    let export = serde_json::json!({
        "url": format!("file://{}", dir.path().join("t").display()), "dedup_window_ms": 1000,
    });
    c.export = Some(serde_json::from_value(export).unwrap());
    std::fs::create_dir_all(&c.data_dir).unwrap();
    crate::export::check(&c).unwrap();
    assert!(crate::export::short_logs(&c).is_some());
    assert!(crate::export::open(&c).unwrap().is_some());
}

/// Why: a scope's rows are its own: an edition that keeps a table a scope (`Local::tables`) has each
/// scope's streams in its table (`<url>/<scope>`) and the rest at `<url>/_`, and once the scope is
/// deleted (`State::deleted`) its table is emptied, though its streams are still in the log.
#[test]
fn each_scope_has_a_table_of_its_own_and_a_deleted_one_s_is_emptied() {
    crate::edition::model::of_the_tests();
    let rt = tokio::runtime::Runtime::new().unwrap();
    let out = tempfile::tempdir().unwrap();
    let at = |scope: &str| -> ExportConfig {
        let url = format!("file://{}/{scope}", out.path().display());
        let x = serde_json::json!({ "url": url, "interval_ms": 20, "max_delay_ms": 0 });
        serde_json::from_value(x).unwrap()
    };
    let cell = Cell::new(3, |c| {
        // (the edition of the tests keeps a table a scope where the config says `control`)
        c.control = true;
        c.export = Some(at(""));
        let of = StreamConfig {
            export: true,
            ..Default::default()
        };
        c.streams = [("acme/*".into(), of.clone()), ("x".into(), of)].into();
    });
    let mut to = cell.to(leader(&cell, &[0, 1, 2]));
    assert_eq!(name_it(&mut to, "scope:acme"), None);
    for s in ["acme/s", "x"] {
        let b = Batch::encode(&log(s, "w", 1), 0, &[(0, s.as_bytes())]).unwrap();
        assert_eq!(to.store(2, &b), AckStatus::Ok);
    }
    let rows =
        |scope: &str| -> Vec<String> { table(&rt, &at(scope)).into_iter().map(|r| r.0).collect() };
    until("each in its table", || {
        rows("acme") == ["acme/s"] && rows("_") == ["x"]
    });
    assert_eq!(name_it(&mut to, "gone:acme"), None);
    until("the deleted scope's table emptied", || {
        files(&rt, &at("acme")) == Some(0)
    });
    assert_eq!(rows("_"), ["x"]);
}

/// Why: where the edition keeps a table a scope, the table of a stream with no tenant (`_`) is
/// merged and checkpointed as a node alone's one table is: a partition's files into one, and a
/// checkpoint in its Delta log. (They were looked for at the export's root, where no table is.)
#[test]
fn a_scope_s_table_is_merged_and_checkpointed_as_a_node_alone_s_is() {
    crate::edition::model::of_the_tests();
    let rt = tokio::runtime::Runtime::new().unwrap();
    let out = tempfile::tempdir().unwrap();
    let at = |scope: &str| -> ExportConfig {
        let url = format!("file://{}/{scope}", out.path().display());
        let x = serde_json::json!({
            "url": url, "interval_ms": 20, "max_delay_ms": 0, "compact_grace_ms": 0,
            "compact_files": 2, "checkpoint_interval": 1,
        });
        serde_json::from_value(x).unwrap()
    };
    let cell = Cell::new(3, |c| {
        c.control = true;
        c.export = Some(at(""));
        let of = StreamConfig {
            export: true,
            ..Default::default()
        };
        c.streams = [("raw.*".into(), of)].into();
    });
    let mut to = cell.to(leader(&cell, &[0, 1, 2]));
    for seq in 0..6u64 {
        let b = Batch::encode(&log("raw.t", "w", 1), seq, &[(0, &b"a"[..])]).unwrap();
        assert_eq!(to.store(2, &b), AckStatus::Ok);
        until("its row in the table", || {
            table(&rt, &at("_")).len() as u64 > seq
        });
    }
    until("a partition's files merged into one", || {
        files(&rt, &at("_")) == Some(1)
    });
    let log = out.path().join("_/_delta_log");
    until("a checkpoint", || {
        std::fs::read_dir(&log).is_ok_and(|d| {
            d.flatten()
                .any(|e| e.file_name().to_string_lossy().contains("checkpoint"))
        })
    });
}

/// A directory and all that is in it, copied.
fn copy_all(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for e in std::fs::read_dir(from).unwrap().flatten() {
        let to = to.join(e.file_name());
        match e.path().is_dir() {
            true => copy_all(&e.path(), &to),
            false => _ = std::fs::copy(e.path(), to).unwrap(),
        }
    }
}

/// What a directory holds, file by file.
fn held(d: &Path) -> std::collections::BTreeMap<std::path::PathBuf, Vec<u8>> {
    let mut all = std::collections::BTreeMap::new();
    let mut todo = vec![d.to_path_buf()];
    while let Some(at) = todo.pop() {
        for e in std::fs::read_dir(&at).unwrap().flatten() {
            match e.path().is_dir() {
                true => todo.push(e.path()),
                false => _ = all.insert(e.path(), std::fs::read(e.path()).unwrap()),
            }
        }
    }
    all
}

/// Why: a compactor beside the nodes is given the export's url, as the nodes are: where the edition
/// keeps a table a scope, the tables are under it, and it merges each. (It looked for one at the url
/// and said there was none, the nodes' files left as many as they were written.)
#[test]
fn a_compactor_given_the_url_merges_each_scope_s_table() {
    use leader0_export::export::compactor::Compactors;
    crate::edition::model::of_the_tests();
    let rt = tokio::runtime::Runtime::new().unwrap();
    let out = tempfile::tempdir().unwrap();
    let at = |scope: &str, files: usize| -> ExportConfig {
        let url = format!("file://{}/{scope}", out.path().display());
        let x = serde_json::json!({
            "url": url, "interval_ms": 20, "max_delay_ms": 0, "compact_grace_ms": 0,
            "compact_files": files,
        });
        serde_json::from_value(x).unwrap()
    };
    let cell = Cell::new(3, |c| {
        c.control = true;
        c.export = Some(at("", 0));
        let of = StreamConfig {
            export: true,
            ..Default::default()
        };
        c.streams = [("raw.*".into(), of.clone()), ("acme/*".into(), of)].into();
    });
    let mut to = cell.to(leader(&cell, &[0, 1, 2]));
    assert_eq!(name_it(&mut to, "scope:acme"), None);
    for seq in 0..6u64 {
        for s in ["raw.t", "acme/s"] {
            let b = Batch::encode(&log(s, "w", 1), seq, &[(0, &b"a"[..])]).unwrap();
            assert_eq!(to.store(2, &b), AckStatus::Ok);
        }
        until("its rows in the tables", || {
            [("_", 1), ("acme", 1)]
                .iter()
                .all(|(scope, _)| table(&rt, &at(scope, 0)).len() as u64 > seq)
        });
    }
    assert!(files(&rt, &at("_", 0)) > Some(1));
    let mut c = Compactors::open(&at("", 2)).unwrap();
    rt.block_on(c.pass(leader0_wire::cursor::now_ms())).unwrap();
    // (the nodes' own tables are read again by the next pass: a merge's files are its own)
    assert_eq!(files(&rt, &at("_", 0)), Some(1));
    assert_eq!(files(&rt, &at("acme", 0)), Some(1));
}

/// Why: a compactor given the url of one table, a node alone's or a cell's with no scopes, merges
/// it as it did: the directories in it (its log, its partitions) are no scope's.
#[test]
fn a_compactor_given_the_url_of_one_table_merges_it() {
    use leader0_export::export::compactor::Compactors;
    crate::edition::model::of_the_tests();
    let rt = tokio::runtime::Runtime::new().unwrap();
    let out = tempfile::tempdir().unwrap();
    let at = |files: usize| -> ExportConfig {
        let url = format!("file://{}", out.path().display());
        let x = serde_json::json!({
            "url": url, "interval_ms": 20, "max_delay_ms": 0, "compact_grace_ms": 0,
            "compact_files": files,
        });
        serde_json::from_value(x).unwrap()
    };
    let cell = Cell::new(3, |c| {
        c.export = Some(at(0));
        let of = StreamConfig {
            export: true,
            ..Default::default()
        };
        c.streams = [("raw.*".into(), of)].into();
    });
    let mut to = cell.to(leader(&cell, &[0, 1, 2]));
    for seq in 0..4u64 {
        let b = Batch::encode(&log("raw.t", "w", 1), seq, &[(0, &b"a"[..])]).unwrap();
        assert_eq!(to.store(2, &b), AckStatus::Ok);
        until("its row in the table", || {
            table(&rt, &at(0)).len() as u64 > seq
        });
    }
    let mut c = Compactors::open(&at(2)).unwrap();
    // (the daemon waits the config's interval between passes)
    assert_eq!(c.interval(), Duration::from_millis(20));
    rt.block_on(c.pass(leader0_wire::cursor::now_ms())).unwrap();
    assert_eq!(files(&rt, &at(0)), Some(1));
    // (and the url of no table at all is a pass that finds none, and says so)
    let none = tempfile::tempdir().unwrap();
    let url = format!("file://{}", none.path().display());
    let cfg = ExportConfig { url, ..at(2) };
    let mut c = Compactors::open(&cfg).unwrap();
    rt.block_on(c.pass(leader0_wire::cursor::now_ms())).unwrap();
}

/// Why: one scope's table that does not read is that table's, not every scope's: the others are
/// merged, and the pass says which failed.
#[test]
fn a_compactor_goes_on_past_a_scope_whose_table_does_not_read() {
    use leader0_export::export::compactor::Compactors;
    crate::edition::model::of_the_tests();
    let rt = tokio::runtime::Runtime::new().unwrap();
    let out = tempfile::tempdir().unwrap();
    let at = |scope: &str, files: usize| -> ExportConfig {
        let url = format!("file://{}/{scope}", out.path().display());
        let x = serde_json::json!({
            "url": url, "interval_ms": 20, "max_delay_ms": 0, "compact_grace_ms": 0,
            "compact_files": files,
        });
        serde_json::from_value(x).unwrap()
    };
    let cell = Cell::new(3, |c| {
        c.control = true;
        c.export = Some(at("", 0));
        let of = StreamConfig {
            export: true,
            ..Default::default()
        };
        c.streams = [("raw.*".into(), of.clone()), ("acme/*".into(), of)].into();
    });
    let mut to = cell.to(leader(&cell, &[0, 1, 2]));
    assert_eq!(name_it(&mut to, "scope:acme"), None);
    for seq in 0..4u64 {
        for s in ["raw.t", "acme/s"] {
            let b = Batch::encode(&log(s, "w", 1), seq, &[(0, &b"a"[..])]).unwrap();
            assert_eq!(to.store(2, &b), AckStatus::Ok);
        }
        until("its rows in the tables", || {
            ["_", "acme"]
                .iter()
                .all(|scope| table(&rt, &at(scope, 0)).len() as u64 > seq)
        });
    }
    // (acme's log is damaged where the compactor reads it)
    let log = out.path().join("acme/_delta_log");
    let newest = std::fs::read_dir(&log)
        .unwrap()
        .flatten()
        .map(|e| e.path())
        .max()
        .unwrap();
    std::fs::write(&newest, b"{not json").unwrap();
    let mut c = Compactors::open(&at("", 2)).unwrap();
    let said = rt
        .block_on(c.pass(leader0_wire::cursor::now_ms()))
        .unwrap_err();
    assert!(format!("{said:#}").contains("acme"), "{said:#}");
    assert_eq!(files(&rt, &at("_", 0)), Some(1));
}

/// Why: a directory under the url that holds a Delta log and is no scope's (a copy, a backup) does
/// not take the place of the url's own table, which is merged all the same.
#[test]
fn a_compactor_merges_the_url_s_own_table_beside_a_directory_that_is_no_scope() {
    use leader0_export::export::compactor::Compactors;
    crate::edition::model::of_the_tests();
    let rt = tokio::runtime::Runtime::new().unwrap();
    let out = tempfile::tempdir().unwrap();
    let at = |files: usize| -> ExportConfig {
        let url = format!("file://{}", out.path().display());
        let x = serde_json::json!({
            "url": url, "interval_ms": 20, "max_delay_ms": 0, "compact_grace_ms": 0,
            "compact_files": files,
        });
        serde_json::from_value(x).unwrap()
    };
    let cell = Cell::new(3, |c| {
        c.export = Some(at(0));
        let of = StreamConfig {
            export: true,
            ..Default::default()
        };
        c.streams = [("raw.*".into(), of)].into();
    });
    let mut to = cell.to(leader(&cell, &[0, 1, 2]));
    for seq in 0..4u64 {
        let b = Batch::encode(&log("raw.t", "w", 1), seq, &[(0, &b"a"[..])]).unwrap();
        assert_eq!(to.store(2, &b), AckStatus::Ok);
        until("its row in the table", || {
            table(&rt, &at(0)).len() as u64 > seq
        });
    }
    // (a whole copy of the table, its data files too, in a directory of its own whose name is one a
    // tenant's id may have)
    let copy = out.path().join("backup");
    let scratch = tempfile::tempdir().unwrap();
    copy_all(out.path(), scratch.path());
    copy_all(scratch.path(), &copy.join("t"));
    let was = held(&copy);
    assert!(
        was.keys()
            .any(|k| k.extension().is_some_and(|x| x == "parquet"))
    );
    let mut c = Compactors::open(&at(2)).unwrap();
    rt.block_on(c.pass(leader0_wire::cursor::now_ms())).unwrap();
    assert_eq!(files(&rt, &at(0)), Some(1));
    // (the copy is no scope of the export: none of its files is merged or goes)
    assert_eq!(held(&copy), was);
}

/// Why: a table a scope says which scope it is (its metaData), so that a copy of one under another
/// directory, whose name a tenant's id may have, is not taken for a scope's and merged or purged.
#[test]
fn a_compactor_leaves_a_copy_of_a_scope_s_table_under_another_name() {
    use leader0_export::export::compactor::Compactors;
    crate::edition::model::of_the_tests();
    let rt = tokio::runtime::Runtime::new().unwrap();
    let out = tempfile::tempdir().unwrap();
    let at = |scope: &str, files: usize| -> ExportConfig {
        let url = format!("file://{}/{scope}", out.path().display());
        let x = serde_json::json!({
            "url": url, "interval_ms": 20, "max_delay_ms": 0, "compact_grace_ms": 0,
            "compact_files": files,
        });
        serde_json::from_value(x).unwrap()
    };
    let cell = Cell::new(3, |c| {
        c.control = true;
        c.export = Some(at("", 0));
        let of = StreamConfig {
            export: true,
            ..Default::default()
        };
        c.streams = [("acme/*".into(), of)].into();
    });
    let mut to = cell.to(leader(&cell, &[0, 1, 2]));
    assert_eq!(name_it(&mut to, "scope:acme"), None);
    for seq in 0..4u64 {
        let b = Batch::encode(&log("acme/s", "w", 1), seq, &[(0, &b"a"[..])]).unwrap();
        assert_eq!(to.store(2, &b), AckStatus::Ok);
        until("its row in the table", || {
            table(&rt, &at("acme", 0)).len() as u64 > seq
        });
    }
    copy_all(&out.path().join("acme"), &out.path().join("backup"));
    let mut c = Compactors::open(&at("", 2)).unwrap();
    rt.block_on(c.pass(leader0_wire::cursor::now_ms())).unwrap();
    assert_eq!(files(&rt, &at("acme", 0)), Some(1));
    assert_eq!(files(&rt, &at("backup", 0)), Some(4));
}

/// Why: the url's own table that does not read is said by `--once`'s exit, though scopes are merged.
#[test]
fn a_compactor_says_of_the_url_s_own_table_that_does_not_read() {
    use leader0_export::export::compactor::Compactors;
    crate::edition::model::of_the_tests();
    let rt = tokio::runtime::Runtime::new().unwrap();
    let out = tempfile::tempdir().unwrap();
    let at = |scope: &str, files: usize| -> ExportConfig {
        let url = format!("file://{}/{scope}", out.path().display());
        let x = serde_json::json!({
            "url": url, "interval_ms": 20, "max_delay_ms": 0, "compact_grace_ms": 0,
            "compact_files": files,
        });
        serde_json::from_value(x).unwrap()
    };
    let cell = Cell::new(3, |c| {
        c.control = true;
        c.export = Some(at("", 0));
        let of = StreamConfig {
            export: true,
            ..Default::default()
        };
        c.streams = [("acme/*".into(), of)].into();
    });
    let mut to = cell.to(leader(&cell, &[0, 1, 2]));
    assert_eq!(name_it(&mut to, "scope:acme"), None);
    let b = Batch::encode(&log("acme/s", "w", 1), 0, &[(0, &b"a"[..])]).unwrap();
    assert_eq!(to.store(2, &b), AckStatus::Ok);
    until("its row in the table", || {
        table(&rt, &at("acme", 0)).len() == 1
    });
    let root = out.path().join("_delta_log");
    std::fs::create_dir_all(&root).unwrap();
    std::fs::write(root.join(format!("{:020}.json", 0)), b"{not json").unwrap();
    let mut c = Compactors::open(&at("", 2)).unwrap();
    assert!(rt.block_on(c.pass(leader0_wire::cursor::now_ms())).is_err());
}

/// Why: a scope's table is the leader's to keep though no log goes to it now: a node that comes to
/// lead, which knows no table yet, still takes a deleted stream's rows out of its scope's.
#[test]
fn a_new_leader_takes_a_deleted_stream_out_of_its_scope_s_table() {
    crate::edition::model::of_the_tests();
    let rt = tokio::runtime::Runtime::new().unwrap();
    let out = tempfile::tempdir().unwrap();
    let at = |scope: &str| -> ExportConfig {
        let url = format!("file://{}/{scope}", out.path().display());
        // (passes far apart: the stream is deleted and its leader killed between two)
        let x = serde_json::json!({ "url": url, "interval_ms": 3000, "max_delay_ms": 0 });
        serde_json::from_value(x).unwrap()
    };
    let mut cell = Cell::new(3, |c| {
        c.control = true;
        c.export = Some(at(""));
        let of = StreamConfig {
            export: true,
            ..Default::default()
        };
        c.streams = [("acme/*".into(), of.clone()), ("x".into(), of)].into();
    });
    let mut to = cell.to(leader(&cell, &[0, 1, 2]));
    assert_eq!(name_it(&mut to, "scope:acme"), None);
    let b = Batch::encode(&log("acme/s", "w", 1), 0, &[(0, &b"a"[..])]).unwrap();
    assert_eq!(to.store(2, &b), AckStatus::Ok);
    until("the scope's table", || files(&rt, &at("acme")) == Some(1));
    let was = leader(&cell, &[0, 1, 2]);
    let c = Control::Delete {
        stream: "acme/s".into(),
    };
    cell.to(was).tell(&c).unwrap();
    cell.up[was].take().unwrap().end().unwrap();
    cell.start(was);
    until("the deleted stream's rows gone", || {
        files(&rt, &at("acme")) == Some(0)
    });
}

/// Why: the spans a gateway stores, each event encoded as what it adds to those before it, are
/// exported as a table of spans of an `otel_traces` export, on a cell as on the old engine: a cell
/// that exports the kind (it refused it: "not in this build") holds each span once, by its service,
/// with its fields as columns; and a class of spans that is not of `extents` is refused at start,
/// as the old engine refused it, where its table would have been every column null.
#[test]
fn a_cell_exports_spans_as_an_otel_traces_table() {
    use leader0_export::export::{Val, scan};
    use leader0_wire::extents::{Encoder, Extents};
    let rt = tokio::runtime::Runtime::new().unwrap();
    let out = tempfile::tempdir().unwrap();
    let url = format!("file://{}", out.path().display());
    let export: ExportConfig = serde_json::from_value(serde_json::json!({
        "url": url, "kind": "otel_traces", "interval_ms": 20, "max_delay_ms": 0,
    }))
    .unwrap();
    let class = |extents| StreamConfig {
        export: true,
        extents,
        ..Default::default()
    };
    // (the class says how the spans are stored, or the table would hold their bytes)
    let mut c = leader0_export::config::NodeConfig::single(0, "d", "/nowhere".into(), "own".into());
    (c.target_copies, c.retention_ms) = (1, Some(1 << 40));
    c.export = Some(export.clone());
    c.streams = [("acme/*".to_string(), class(false))].into();
    let e = crate::export::check(&c).unwrap_err().to_string();
    assert!(e.contains("extents: true"), "{e}");
    c.streams = [("acme/*".to_string(), class(true))].into();
    crate::export::check(&c).unwrap();
    let cell = Cell::new(1, |c| {
        c.export = Some(export.clone());
        c.streams = [("acme/*".to_string(), class(true))].into();
    });
    let span = |id: u8, start: u64| {
        serde_json::json!({
            "version": 2, "traceId": format!("{id:032x}"), "spanId": format!("{id:016x}"),
            "parentSpanId": "", "name": format!("op{id}"), "kind": 2,
            "startTimeUnixNano": start.to_string(), "endTimeUnixNano": (start + 5).to_string(),
            "status": { "code": 1, "message": "" }, "attributes": { "gen_ai.system": "x" },
            "resource": { "service.name": "api" },
        })
    };
    let mut enc = Encoder::new(Extents::default());
    let stored: Vec<(u64, Vec<u8>)> = (1..=3u8)
        .map(|i| {
            let s = span(i, 1_000_000_000 * i as u64);
            let e = enc.encode(i as u64 - 1, s.to_string().as_bytes()).unwrap();
            let first = leader0_wire::chunks::chunks(&e, leader0_wire::chunks::CHUNK_BYTES)
                .next()
                .unwrap();
            (i as u64 * 1_000_000, first.to_vec())
        })
        .collect();
    let events: Vec<(u64, &[u8])> = stored.iter().map(|e| (e.0, &e.1[..])).collect();
    let b = Batch::encode(&log("acme/traces/t", "w", 1), 0, &events).unwrap();
    assert_eq!(cell.to(leader(&cell, &[0])).store(1, &b), AckStatus::Ok);
    let x = leader0_export::export::Exporter::<leader0_export_agents::Traces>::open_as(&export)
        .unwrap();
    let col = |name: &str| x.cfg().columns.iter().position(|c| c.name == name).unwrap();
    let mut ids = vec![];
    let end = now() + Duration::from_secs(30);
    while ids.len() < 3 {
        assert!(now() < end, "the table has {ids:?}");
        std::thread::sleep(Duration::from_millis(50));
        let rows = rt
            .block_on(scan(&format!("{url}/spans")))
            .unwrap_or_default();
        ids = (rows.iter())
            .filter_map(|(_, r)| match &r.cols[col("span_id")] {
                Some(Val::Str(id)) => Some(id.clone()),
                _ => None,
            })
            .collect();
        ids.sort();
    }
    assert_eq!(
        ids,
        (1..=3u8).map(|i| format!("{i:016x}")).collect::<Vec<_>>()
    );
}
