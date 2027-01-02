//! More of the Iceberg table a cell exports, each from a review of it: the commit's operation,
//! the metadata's clock, the watermarks, the merge's edges. Ported from
//! `crates/node/src/export_tests/model_iceberg_review.rs`: a test that drove a `LocalNode`
//! drives a cell's node (`rig`), a restart is the node stopped and started on its disk.

use super::rig::Rig;
use super::*;
use anyhow::Result;
use apache_avro::Schema as AvroSchema;
use leader0_export::config::StreamConfig;
use leader0_export::export::iceberg::*;
use leader0_export::export::*;
use std::time::Duration;

/// The export's config of these tests: `extra`'s fields over theirs.
fn base(extra: serde_json::Value) -> serde_json::Value {
    let mut v = serde_json::json!({ "compact_grace_ms": 0, "compact_files": 0 });
    v.as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    v
}

/// A node of the streams `streams`, its table Iceberg's.
fn open(streams: &[&str]) -> Rig<crate::export::Cell> {
    open_with(streams, serde_json::json!({}))
}

fn open_with(streams: &[&str], extra: serde_json::Value) -> Rig<crate::export::Cell> {
    Rig::open("iceberg", base(extra), streams, None)
}

/// `open_with`, the streams' rows kept `keep` ms past their export.
fn open_kept(streams: &[&str], extra: serde_json::Value, keep: u64) -> Rig<crate::export::Cell> {
    let class = StreamConfig {
        export: true,
        retention_ms: Some(3_600_000),
        remote_retention_ms: Some(keep),
        ..Default::default()
    };
    Rig::open_as("iceberg", base(extra), class, streams, None)
}

/// Every row of the table, with its partition.
fn rows_of<H: Host>(r: &Rig<H>) -> Vec<(Part, Row)> {
    r.rt.block_on(scan_iceberg(&r.url)).unwrap()
}

fn file(rel: &str, size: u64) -> IceFile {
    IceFile {
        rel: rel.into(),
        uri: format!("file:///t/{rel}"),
        part: Part {
            topic: "t".into(),
            key: None,
            dt: "d".into(),
            hr: None,
        },
        size,
        rows: 1,
        max_accept_ms: 0,
        max_epoch: 1,
        min_epoch: 1,
    }
}

/// Why: a compaction takes the smallest files first, as Delta's does. By name (random hex)
/// a big merged file that sorted first ended the pick at one file, and the partition was
/// never compacted.
#[test]
fn a_compaction_picks_the_smallest_files_first() {
    let cfg: ExportConfig = serde_json::from_value(serde_json::json!({
        "url": "file:///x", "format": "iceberg", "compact_files": 3, "target_file_bytes": 100,
    }))
    .unwrap();
    let x = Exporter::<NoExt>::open(&cfg).unwrap();
    let mut t = IceTable {
        location: "file:///t".into(),
        version: 0,
        last_seq: 0,
        metadata: new_metadata(&cfg, "file:///t", 0).unwrap(),
        manifests: vec![],
        files: BTreeMap::new(),
        watermarks: BTreeMap::new(),
        removed: BTreeMap::new(),
    };
    for (rel, size) in [("a-big", 95), ("b", 1), ("c", 2), ("d", 3)] {
        t.files.insert(rel.into(), file(rel, size));
    }
    assert_eq!(x.picks_iceberg(&t), vec![vec!["b", "c", "d"]]);
}

fn newest(table: &std::path::Path) -> (std::path::PathBuf, serde_json::Value) {
    let mut v: Vec<(u64, std::path::PathBuf)> = std::fs::read_dir(table.join("metadata"))
        .unwrap()
        .flatten()
        .filter_map(|e| {
            let n = e.file_name().to_string_lossy().to_string();
            let v = n
                .strip_prefix('v')?
                .strip_suffix(".metadata.json")?
                .parse()
                .ok()?;
            Some((v, e.path()))
        })
        .collect();
    v.sort();
    let p = v.pop().unwrap().1;
    let m = serde_json::from_slice(&std::fs::read(&p).unwrap()).unwrap();
    (p, m)
}

/// The current snapshot's operation.
fn operation(table: &std::path::Path) -> String {
    let (_, m) = newest(table);
    let cur = m["current-snapshot-id"].clone();
    let snaps = m["snapshots"].as_array().unwrap();
    let snap = snaps.iter().find(|s| s["snapshot-id"] == cur).unwrap();
    snap["summary"]["operation"].as_str().unwrap().to_string()
}

/// Why: Iceberg's `replace` means no logical data change, and incremental readers skip such
/// a snapshot. A commit that adds new rows and removes a deleted stream's files changed data.
#[test]
fn a_commit_that_adds_rows_and_removes_files_is_an_overwrite() -> Result<()> {
    let mut r = open(&["a", "b"]);
    for s in ["a", "b"] {
        r.export_of(s, 1, 0);
    }
    r.delete("a");
    r.export_of("b", 1, 1);
    let (_, m) = newest(&r.table);
    let cur = m["current-snapshot-id"].clone();
    let snap = m["snapshots"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["snapshot-id"] == cur)
        .unwrap();
    assert_eq!(snap["summary"]["operation"], "overwrite");
    Ok(())
}

/// Why: Iceberg engines refuse metadata whose snapshot log goes back in time; a takeover by
/// a node whose clock is behind must not write an earlier timestamp.
#[test]
fn the_metadata_timestamps_never_go_back() -> Result<()> {
    let mut r = open(&["a"]);
    let now = leader0_wire::cursor::now_ms();
    for (seq, at) in [(0u64, now), (1, now - 120_000)] {
        let b = Batch::encode(&log("a", "w", 1), seq, &[(1, b"x")])?;
        r.put_on(&log("a", "w", 1), &b, seq, 1);
        r.pass_at(at);
    }
    let (_, m) = newest(&r.table);
    let ts: Vec<i64> = m["snapshot-log"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["timestamp-ms"].as_i64().unwrap())
        .collect();
    assert!(
        ts.len() >= 2 && ts.windows(2).all(|w| w[0] <= w[1]),
        "{ts:?}"
    );
    let last = m["last-updated-ms"].as_i64().unwrap();
    assert!(ts.iter().all(|t| *t <= last), "{ts:?} {last}");
    Ok(())
}

/// Why: the watermarks are read from the current snapshot alone. One without them (an
/// engine's own commit) used to read as every log at 0, and every event was exported again.
#[test]
fn a_current_snapshot_without_watermarks_is_refused() -> Result<()> {
    let mut r = open(&["a"]);
    r.export_of("a", 1, 0);
    let (p, mut m) = newest(&r.table);
    let cur = m["current-snapshot-id"].clone();
    for s in m["snapshots"].as_array_mut().unwrap() {
        if s["snapshot-id"] == cur {
            s["summary"]
                .as_object_mut()
                .unwrap()
                .remove("leader0.watermarks");
        }
    }
    std::fs::write(&p, serde_json::to_vec(&m)?)?;
    let mut r = r.restart(serde_json::json!({}));
    let e = r.try_pass_at(leader0_wire::cursor::now_ms()).unwrap_err();
    assert!(format!("{e:#}").contains("leader0.watermarks"), "{e:#}");
    Ok(())
}

fn part(dt: &str, key: Option<&str>) -> Part {
    Part {
        topic: "t".into(),
        key: Some(("k".into(), key.map(String::from))),
        dt: dt.into(),
        hr: None,
    }
}

/// Why (mutants): an engine prunes a manifest by its partition bounds, so a bound that is
/// not the least and the greatest value hides files from a query.
#[test]
fn the_partition_summary_bounds_every_value() {
    let layout = Layout {
        key: Some("k".into()),
        hour: false,
    };
    let mut fs = vec![];
    for (dt, k) in [
        ("2026-01-02", Some("b")),
        ("2026-01-01", None),
        ("2026-01-03", Some("a")),
    ] {
        let mut f = file("x", 1);
        f.part = part(dt, k);
        fs.push(f);
    }
    let refs: Vec<&IceFile> = fs.iter().collect();
    let sum = partition_summary(&refs, &layout);
    let cols = layout.columns();
    let at = |n: &str| &sum[cols.iter().position(|c| c == n).unwrap()];
    let b = |s: &str| Some(s.as_bytes().to_vec());
    assert_eq!(
        (&at("dt").lower_bound, &at("dt").upper_bound),
        (&b("2026-01-01"), &b("2026-01-03"))
    );
    assert!(!at("dt").contains_null);
    assert_eq!(
        (&at("k").lower_bound, &at("k").upper_bound),
        (&b("a"), &b("b"))
    );
    assert!(at("k").contains_null);
    // (the first file the greatest and the least of another column at once)
    let refs: Vec<&IceFile> = fs.iter().rev().collect();
    let back = partition_summary(&refs, &layout);
    assert_eq!(
        serde_json::to_value(&back[0].lower_bound).unwrap(),
        serde_json::to_value(&sum[0].lower_bound).unwrap()
    );
}

/// Why (mutants): the table's field ids are the data files' (a reader maps columns by id):
/// the envelope's, then the promoted columns', then the partition columns', from 1.
#[test]
fn the_schema_s_field_ids_are_the_data_files() {
    let cfg: ExportConfig = serde_json::from_value(serde_json::json!({
        "url": "file:///x", "format": "iceberg", "hour": true,
        "key": {"name": "k", "from": "dedup_key"},
        "columns": [
            {"name": "a", "from": {"json": "/a"}, "type": "long"},
            {"name": "b", "from": {"json": "/b"}, "type": "string"}
        ],
    }))
    .unwrap();
    let fields = ice_fields(&cfg).unwrap();
    let ids: Vec<i32> = fields.iter().map(|f| f.id).collect();
    assert_eq!(ids, (1..=fields.len() as i32).collect::<Vec<_>>());
    let t = iceberg_parquet_schema(&cfg.columns, &part("d", Some("v")), &cfg.layout()).unwrap();
    let pq: Vec<(i32, String)> = t
        .get_fields()
        .iter()
        .map(|f| (f.get_basic_info().id(), f.name().to_string()))
        .collect();
    let ice: Vec<(i32, String)> = fields.iter().map(|f| (f.id, f.name.clone())).collect();
    assert_eq!(pq, ice);
}

/// Why (mutants): a file at the target is not small; a partition is compacted at
/// `compact_files` files, not past it; files are picked up to the target, inclusive.
#[test]
fn a_compaction_s_edges_are_its_config_s() {
    let cfg: ExportConfig = serde_json::from_value(serde_json::json!({
        "url": "file:///x", "format": "iceberg", "compact_files": 3, "target_file_bytes": 100,
    }))
    .unwrap();
    let x = Exporter::<NoExt>::open(&cfg).unwrap();
    let mut t = IceTable {
        location: "file:///t".into(),
        version: 0,
        last_seq: 0,
        metadata: new_metadata(&cfg, "file:///t", 0).unwrap(),
        manifests: vec![],
        files: BTreeMap::new(),
        watermarks: BTreeMap::new(),
        removed: BTreeMap::new(),
    };
    // (one partition: a file at the target and two small ones, too few; another: three
    // files whose sizes add up to the target exactly)
    for (rel, size, dt) in [
        ("p1-a", 100, "2026-01-01"),
        ("p1-b", 1, "2026-01-01"),
        ("p1-c", 2, "2026-01-01"),
        ("p2-a", 50, "2026-01-02"),
        ("p2-b", 30, "2026-01-02"),
        ("p2-c", 20, "2026-01-02"),
    ] {
        let mut f = file(rel, size);
        f.part.dt = dt.into();
        t.files.insert(rel.into(), f);
    }
    assert_eq!(x.picks_iceberg(&t), vec![vec!["p2-c", "p2-b", "p2-a"]]);
    // (four small files: past `compact_files` is picked too)
    let mut f = file("p1-d", 3);
    f.part.dt = "2026-01-01".into();
    t.files.insert("p1-d".into(), f);
    assert_eq!(x.picks_iceberg(&t).len(), 2);
}

/// Why (mutants): a file goes with a delete only when all its rows are below the floor; a
/// log of the floor's epoch, appended after the delete, stays.
#[test]
fn a_log_appended_after_its_stream_s_delete_stays() -> Result<()> {
    let mut r = open(&["a"]);
    r.export_of("a", 1, 0);
    let floor = r.delete("a");
    let after = log("a", "w", floor);
    r.put_on(&after, &Batch::encode(&after, 0, &[(1, b"y")])?, 0, 1);
    for _ in 0..3 {
        r.pass();
    }
    let rows = rows_of(&r);
    assert_eq!(
        rows.iter().map(|(_, r)| r.epoch).collect::<Vec<_>>(),
        [floor]
    );
    Ok(())
}

/// Why (mutants): a merge keeps a row only while it is within remote retention (one at its
/// edge exactly stays), as a commit does; the rows past it go with the merge.
#[test]
fn a_merge_drops_the_rows_past_retention_and_keeps_one_at_its_edge() -> Result<()> {
    let keep = 10_000u64;
    let mut r = open_kept(&["a"], serde_json::json!({}), keep);
    // (two events told apart by the node's clock, of one file)
    let l = log("a", "w", 1);
    r.put_on(&l, &Batch::encode(&l, 0, &[(1, b"x")])?, 0, 1);
    std::thread::sleep(Duration::from_millis(30));
    r.put_on(&l, &Batch::encode(&l, 1, &[(1, b"x")])?, 1, 1);
    r.pass();
    r.export_of("a", 1, 2);
    let rows = rows_of(&r);
    let at = |seq: u64| rows.iter().find(|(_, r)| r.seq == seq).unwrap().1.accept_ms;
    assert!(at(0) < at(1));
    // (at the moment seq 1 is at retention's edge exactly and seq 0 past it)
    let now = at(1) + keep;
    let mut r = r.restart(serde_json::json!({"compact_files": 2}));
    r.pass_at(now);
    let mut seqs: Vec<u64> = rows_of(&r).iter().map(|(_, r)| r.seq).collect();
    seqs.sort();
    assert_eq!(seqs, [1, 2]);
    assert_eq!(r.live().len(), 1);
    // (a merge that dropped a row changed the table's data)
    assert_eq!(operation(&r.table), "overwrite");
    Ok(())
}

/// Why (mutants): a merge another node's unrelated commit refused (its files all still live)
/// goes on at the next version; only one whose files went is dropped.
#[test]
fn a_merge_refused_by_an_unrelated_commit_lands_next() -> Result<()> {
    let mut x = open_with(&["a"], serde_json::json!({"compact_files": 2}));
    let mut y = Rig::open(
        "iceberg",
        base(serde_json::json!({})),
        &["b"],
        Some(&x.table),
    );
    x.export_of("a", 1, 0);
    // (x holds the table it committed; y commits before x's merge)
    y.export_of("b", 1, 0);
    let committed = x.rt.block_on(async {
        let ex = &x.x;
        let mut states = ex.state.lock().await;
        let st = states.get_mut("_").unwrap();
        let picked: Vec<String> = st.ice.as_ref().unwrap().files.keys().cloned().collect();
        assert_eq!(picked.len(), 1);
        let mut f = st
            .ice
            .as_ref()
            .unwrap()
            .files
            .values()
            .next()
            .unwrap()
            .clone();
        f.rel = "data/merged.parquet".into();
        ex.iceberg_commit_files(
            st,
            vec![f],
            picked.clone(),
            &picked,
            leader0_wire::cursor::now_ms(),
            false,
        )
        .await
    })?;
    assert!(committed, "the merge goes on at the next version");
    Ok(())
}

/// Why (mutants): a merge a delete overtook while it read its files is dropped, whatever the
/// floor it reads after.
#[test]
fn an_overtaken_merge_is_dropped() -> Result<()> {
    let mut r = open_with(&["a"], serde_json::json!({"compact_files": 2}));
    r.x.faults.lock().overtaken = 1;
    for seq in 0..2u64 {
        r.export_of("a", 1, seq);
    }
    assert_eq!(r.live().len(), 2, "the first merge dropped");
    r.pass();
    assert_eq!(r.live().len(), 1, "the next one lands");
    // (a merge that dropped nothing changed no data: Iceberg's `replace`)
    assert_eq!(operation(&r.table), "replace");
    Ok(())
}

/// Why (mutants): a table's uuid is a version 4 UUID, its version nibble 4 and its variant
/// bits `10`, as Iceberg readers parse it.
#[test]
fn a_table_uuid_is_a_version_4_uuid() {
    for _ in 0..64 {
        let u = uuid_v4();
        let b = u.as_bytes();
        assert_eq!(u.len(), 36);
        assert!([8, 13, 18, 23].iter().all(|&i| b[i] == b'-'), "{u}");
        assert_eq!(b[14], b'4', "{u}");
        assert!(matches!(b[19], b'8' | b'9' | b'a' | b'b'), "{u}");
        assert!(
            u.bytes()
                .filter(|&c| c != b'-')
                .all(|c| c.is_ascii_hexdigit()),
            "{u}"
        );
    }
}

/// Why (mutants): the key's partition column alone is optional (a row without the key
/// is null there); each partition field's source is the schema's column of its name, and
/// its id runs from 1000.
#[test]
fn the_partition_spec_names_its_schema_s_columns() {
    let cfg: ExportConfig = serde_json::from_value(serde_json::json!({
        "url": "file:///x", "format": "iceberg", "hour": true,
        "key": {"name": "k", "from": "dedup_key"},
        "columns": [{"name": "a", "from": {"json": "/a"}, "type": "long"}],
    }))
    .unwrap();
    let fields = ice_fields(&cfg).unwrap();
    let parts = partition_fields(&cfg, &fields).unwrap();
    let names = cfg.layout().columns();
    assert_eq!(
        parts.iter().map(|p| p.name.clone()).collect::<Vec<_>>(),
        names
    );
    for (i, p) in parts.iter().enumerate() {
        let src = fields.iter().find(|f| f.id == p.source_id).unwrap();
        assert_eq!(src.name, p.name);
        assert_eq!(src.required, p.name != "k", "{}", p.name);
        assert_eq!(p.field_id, 1000 + i as i32);
    }
}

/// Why (mutants): DuckDB types a manifest's metrics columns as maps by their
/// `logicalType: map`, which apache-avro's parser drops (`mark_logical_maps` puts it back).
#[test]
fn a_manifest_s_metrics_columns_are_logical_maps() {
    let cfg: ExportConfig =
        serde_json::from_value(serde_json::json!({"url": "file:///x", "format": "iceberg"}))
            .unwrap();
    let (_, parts, _) = schema_json(&cfg).unwrap();
    let schema = manifest_schema(&parts).unwrap();
    let mut found = vec![];
    fn walk(s: &AvroSchema, found: &mut Vec<String>) {
        if let AvroSchema::Record(r) = s {
            for f in &r.fields {
                if let AvroSchema::Union(u) = &f.schema
                    && let Some(AvroSchema::Array(a)) = u.variants().get(1)
                    && a.attributes.get("logicalType")
                        == Some(&serde_json::Value::String("map".into()))
                {
                    found.push(f.name.clone());
                }
                walk(&f.schema, found);
            }
        }
    }
    walk(&schema, &mut found);
    found.sort();
    assert_eq!(
        found,
        [
            "column_sizes",
            "lower_bounds",
            "nan_value_counts",
            "null_value_counts",
            "upper_bounds",
            "value_counts"
        ]
    );
}
