//! A build's kind (`Ext`) as the exporter calls it: a test's kind `fake` (a named source and
//! a list column, its rows split, sorted, its events decoded where they say so, and each of
//! its steps counted), against what Core alone does (`NoExt`).
//!
//! Ported from `crates/node/src/export_tests/props_ext.rs` to the cell's `Host`. The old
//! file's third test (`a_build_s_kind_takes_part_in_each_step_of_a_pass`) drove export passes
//! on demand through `LocalNode::export_pass_at`; a cell runs its passes on the export thread
//! (`crate::export::Export::start`), so that test has no counterpart here yet. Its invariants
//! (a kind's hooks take part in each step, its table is read back in its order) are covered
//! by the first two tests and by `model_export.rs`'s table checks.

use super::*;
use anyhow::{Result, ensure};
use leader0_export::config::NOT_IN_BUILD;
use leader0_export::export::{
    Column, ExportConfig, ExportKind, Exporter, Ext, Host, NoExt, Part, Row, Source, State, row,
    text,
};
use leader0_export::export::{Kind as ExportColumnKind, Table as ExportTable};
use object_store::path::Path;
use std::collections::BTreeMap;

#[derive(Default)]
struct Fake;

/// The steps the exporter took of the kind, by name.
#[derive(Default)]
struct Steps(BTreeMap<&'static str, usize>);

impl Steps {
    fn add(&mut self, s: &'static str) {
        *self.0.entry(s).or_default() += 1;
    }
}

impl Ext for Fake {
    type Scope = Steps;
    fn preset(cfg: &mut ExportConfig, kind: &str) -> Result<()> {
        ensure!(kind == "fake", "no {kind}");
        cfg.columns = vec![
            Column {
                name: "n".into(),
                from: Source::Named("n".into()),
                kind: ExportColumnKind::Long,
            },
            Column {
                name: "l".into(),
                from: Source::Named("l".into()),
                kind: ExportColumnKind::List,
            },
        ];
        Ok(())
    }
    fn fits(_: &ExportConfig, table: &ExportTable) -> Result<()> {
        ensure!(table.schema.as_deref().is_some_and(|s| s.contains("array")));
        Ok(())
    }
    fn take(name: &str, doc: &serde_json::Value) -> Option<serde_json::Value> {
        doc.get(name).cloned()
    }
    fn list(v: &serde_json::Value) -> Vec<String> {
        (v.as_array().into_iter().flatten()).map(text).collect()
    }
    fn split(_: &ExportConfig, r: &mut Row, _: Option<&serde_json::Value>) {
        r.payload = b"split".to_vec();
    }
    fn sort(_: &ExportConfig, rows: &mut [Row]) {
        rows.sort_by_key(|r| std::cmp::Reverse(r.seq));
    }
    fn table(_: &ExportConfig, base: Path) -> Path {
        base.join("t")
    }
    fn decode(
        side: &mut Steps,
        b: &Batch,
        at: u64,
        _: &StreamConfig,
        _: usize,
    ) -> Option<(Vec<Event>, Option<u64>)> {
        let mut events: Vec<_> = b.events().filter(|e| e.seq >= at).collect();
        // (a reader that starts inside a run goes back to its start, two before)
        if events.iter().any(|e| e.payload.starts_with(b"back:")) {
            return Some((vec![], Some(at.saturating_sub(2))));
        }
        if !events.iter().any(|e| e.payload.starts_with(b"enc:")) {
            return None;
        }
        side.add("decode");
        for e in &mut events {
            e.payload = e.payload.slice(4..);
        }
        Some((events, None))
    }
    fn resume(_: &Steps, _: &LogId) -> Option<u64> {
        None
    }
    async fn open(_: &Exporter<Self>, st: &mut State<Self>) -> Result<()> {
        st.side.add("open");
        Ok(())
    }
    async fn commit<H: Host>(
        _: &Exporter<Self>,
        _: &H,
        st: &mut State<Self>,
        parts: &[(Part, Vec<Row>)],
        _: &[String],
        _: u64,
    ) -> Result<()> {
        st.side.add("commit");
        ensure!(!parts.is_empty());
        Ok(())
    }
    async fn put(_: &Exporter<Self>, st: &mut State<Self>) -> Result<()> {
        st.side.add("put");
        Ok(())
    }
    fn due<H: Host>(_: &Exporter<Self>, _: &H, _: &State<Self>, _: u64) -> bool {
        false
    }
    async fn tidy<H: Host>(_: &Exporter<Self>, _: &H, st: &mut State<Self>, _: u64) -> Result<()> {
        st.side.add("tidy");
        Ok(())
    }
}

fn url(d: &std::path::Path) -> String {
    format!("file://{}", d.display())
}

/// A host that asks nothing of a node: for the `NoExt` hooks, which ignore it, and for
/// `rows_of`'s `class` and `window_ms`, which the cell's host reads from the config alone.
fn dead_host(cfg: Arc<NodeConfig>, dir: &std::path::Path) -> impl Host {
    let db = leader0_export::summary::Db::open(&dir.join("dead.redb"), 1 << 20).unwrap();
    crate::export::host(cfg, db, Box::new(|_| false))
}

/// Why: a kind is a build's, by its name: Core refuses one by name ("not in this build"),
/// as it refuses a class a build adds, and decodes none of its sources or columns from a
/// config; what it does alone of a build's hooks is nothing.
#[tokio::test]
async fn a_named_kind_is_refused_by_core_and_its_hooks_are_nothing() {
    let x = serde_json::json!({ "url": "memory:///", "kind": "fake" });
    let cfg: ExportConfig = serde_json::from_value(x).unwrap();
    assert_eq!(cfg.kind, ExportKind::Named("fake".into()));
    let e = Exporter::open(&cfg).err().unwrap().to_string();
    assert!(e.contains("\"fake\"") && e.contains(NOT_IN_BUILD), "{e}");
    let env: ExportConfig =
        serde_json::from_value(serde_json::json!({ "url": "memory:///" })).unwrap();
    assert_eq!(env.kind, ExportKind::Envelope);
    let doc = serde_json::json!({ "a": [1] });
    assert_eq!(Source::Named("a".into()).take(b"", Some(&doc)), None);
    assert_eq!(ExportColumnKind::List.of(&doc["a"]), None);
    assert!(NoExt::fits(&env, &ExportTable::default()).is_ok());
    assert_eq!((NoExt::take("a", &doc), NoExt::list(&doc)), (None, vec![]));
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    let mut r = row(&log, 0, 0, 0, vec![], b"p".to_vec());
    NoExt::split(&env, &mut r, Some(&doc));
    NoExt::sort(&env, std::slice::from_mut(&mut r));
    assert_eq!(r.payload, b"p");
    assert_eq!(NoExt::table(&env, Path::from("b")), Path::from("b"));
    let d = tempfile::tempdir().unwrap();
    let mut c = NodeConfig::single(0, "a", d.path().into(), "tok".into());
    c.export = Some(env.clone());
    let host = dead_host(Arc::new(c), d.path());
    let x = Exporter::open(&env).unwrap();
    let mut st = State::default();
    NoExt::open(&x, &mut st).await.unwrap();
    NoExt::commit(&x, &host, &mut st, &[], &[], 0)
        .await
        .unwrap();
    NoExt::put(&x, &mut st).await.unwrap();
    assert!(!NoExt::due(&x, &host, &st, 0));
    NoExt::tidy(&x, &host, &mut st, 0).await.unwrap();
    assert_eq!(x.cfg(), &env);
    assert_eq!(x.prefix(), &Path::from(""));
}

/// Why: a build's decoder that starts inside what it encoded sends the reader back to
/// where it can start (`Ext::decode`'s `Err`), holding nothing of the batch; and an event
/// with none of a column's fields holds that column null, not a row short of it.
#[tokio::test]
async fn a_kind_s_decoder_sends_its_reader_back_and_a_missing_field_is_null() {
    let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let c = NodeConfig::single(0, "a", data.path().into(), "tok".into());
    let host = dead_host(Arc::new(c), data.path());
    let x = serde_json::json!({ "url": url(table.path()), "kind": "fake" });
    let x = Exporter::<Fake>::open_as(&serde_json::from_value(x).unwrap()).unwrap();
    let mut st = State::default();
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    let b = |p: &[u8]| Batch::parse(Batch::encode(&log, 4, &[(1, p)]).unwrap()).unwrap();
    let back = x.rows_of(&host, &b(b"back:"), 4, 0, 0, 0, &mut st);
    assert_eq!(back.unwrap(), Some(2));
    assert!(st.rows.is_empty());
    let none = x.rows_of(&host, &b(b"enc:{}"), 4, 0, 0, 0, &mut st);
    assert_eq!(none.unwrap(), None);
    let rows: Vec<_> = st.rows.values().flatten().collect();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].cols, [None, None]);
}
