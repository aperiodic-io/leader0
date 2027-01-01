use crate::node::{LocalNode, NodeConfig, StreamConfig};
use crate::obj::Bucket;
use crate::proto::{Batch, LogId};
use anyhow::Result;
use apache_avro::types::Value as Avro;
use apache_avro::{Schema as AvroSchema, Writer as AvroWriter};
use bytes::Bytes;
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use futures::{FutureExt, StreamExt, stream};
use leader0_export::export::iceberg::*;
use leader0_export::export::*;
use object_store::PutMode;
use object_store::path::Path;
use object_store::{GetResult, ListResult, ObjectMeta, PutOptions, PutResult};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;

#[derive(Debug, Clone, Copy)]
pub(crate) enum Fault {
    Precondition,
    Fail,
    /// Another writer's PUT lands just before this one, which the store then answers.
    Taken,
}

impl Fault {
    fn err(self, path: &str) -> object_store::Error {
        match self {
            Fault::Precondition => object_store::Error::Precondition {
                path: path.into(),
                source: std::io::Error::other("fault").into(),
            },
            Fault::Fail | Fault::Taken => object_store::Error::Generic {
                store: "script",
                source: std::io::Error::other("fault").into(),
            },
        }
    }
}

#[derive(Debug, Default)]
struct Script {
    empty_lists: usize,
    no_validator_gets: usize,
    put_faults: std::collections::VecDeque<(Option<String>, Fault)>,
    always_put_fault: Option<Fault>,
}

/// An InMemory store with scripted list/get/put answers, to reach conflict and retry paths
/// deterministically.
#[derive(Debug, Clone)]
pub(crate) struct ScriptStore {
    inner: object_store::memory::InMemory,
    script: Arc<parking_lot::Mutex<Script>>,
}

impl ScriptStore {
    pub(crate) fn new() -> Self {
        Self {
            inner: object_store::memory::InMemory::new(),
            script: Arc::new(parking_lot::Mutex::new(Script::default())),
        }
    }

    fn with_inner(inner: object_store::memory::InMemory) -> Self {
        Self {
            inner,
            script: Arc::new(parking_lot::Mutex::new(Script::default())),
        }
    }

    pub(crate) fn put_fault(&self, path: &str, fault: Fault) {
        self.script
            .lock()
            .put_faults
            .push_back((Some(path.into()), fault));
    }
}

impl std::fmt::Display for ScriptStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "script-store")
    }
}

impl object_store::ObjectStore for ScriptStore {
    fn put_opts<'a>(
        &'a self,
        location: &'a Path,
        payload: Bytes,
        opts: PutOptions,
    ) -> BoxFuture<'a, object_store::Result<PutResult>> {
        async move {
            let fault = {
                let mut s = self.script.lock();
                if let Some(f) = s.always_put_fault {
                    Some(f)
                } else if s.put_faults.front().is_some_and(|(sub, _)| {
                    sub.as_ref()
                        .is_none_or(|sub| location.as_ref().contains(sub))
                }) {
                    s.put_faults.pop_front().map(|(_, f)| f)
                } else {
                    None
                }
            };
            if let Some(Fault::Taken) = fault {
                (self.inner.put_opts(location, payload.clone(), opts.clone())).await?;
            } else if let Some(f) = fault {
                return Err(f.err(location.as_ref()));
            }
            self.inner.put_opts(location, payload, opts).await
        }
        .boxed()
    }

    fn get<'a>(&'a self, location: &'a Path) -> BoxFuture<'a, object_store::Result<GetResult>> {
        async move {
            let strip = {
                let mut s = self.script.lock();
                if s.no_validator_gets > 0 {
                    s.no_validator_gets -= 1;
                    true
                } else {
                    false
                }
            };
            let mut got = self.inner.get(location).await?;
            if strip {
                got.meta.e_tag = None;
                got.meta.version = None;
            }
            Ok(got)
        }
        .boxed()
    }

    fn get_range<'a>(
        &'a self,
        location: &'a Path,
        range: std::ops::Range<u64>,
    ) -> BoxFuture<'a, object_store::Result<Bytes>> {
        self.inner.get_range(location, range)
    }

    fn delete<'a>(&'a self, location: &'a Path) -> BoxFuture<'a, object_store::Result<()>> {
        self.inner.delete(location)
    }

    fn list_with_delimiter<'a>(
        &'a self,
        prefix: Option<&'a Path>,
    ) -> BoxFuture<'a, object_store::Result<ListResult>> {
        self.inner.list_with_delimiter(prefix)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let empty = {
            let mut s = self.script.lock();
            if s.empty_lists > 0 {
                s.empty_lists -= 1;
                true
            } else {
                false
            }
        };
        if empty {
            stream::empty().boxed()
        } else {
            self.inner.list(prefix)
        }
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list_with_offset(prefix, offset)
    }
}

fn script_exporter(
    url: &str,
    extra: serde_json::Value,
) -> Result<(Exporter, ScriptStore, ExportConfig)> {
    let cfg = config(url, extra);
    let mut x = Exporter::open(&cfg)?;
    let store = ScriptStore::new();
    x.store = Arc::new(store.clone());
    Ok((x, store, cfg))
}

fn config(url: &str, extra: serde_json::Value) -> ExportConfig {
    let mut v = serde_json::json!({
        "url": url,
        "format": "iceberg",
        "max_delay_ms": 0,
        "compact_grace_ms": 0,
        "compact_files": 0,
        "checkpoint_interval": 0,
    });
    if let (Some(a), Some(b)) = (v.as_object_mut(), extra.as_object()) {
        for (k, x) in b {
            a.insert(k.clone(), x.clone());
        }
    }
    serde_json::from_value(v).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn exports_and_reopens_an_iceberg_table() -> Result<()> {
    let data = tempfile::tempdir()?;
    let table = tempfile::tempdir()?;
    let url = format!("file://{}", table.path().display());
    let mut cfg = NodeConfig::single(0, "a", data.path().into(), "tok".into());
    cfg.export = Some(config(&url, serde_json::json!({})));
    cfg.streams.insert(
        "trades".into(),
        StreamConfig {
            export: true,
            ..Default::default()
        },
    );
    let node = LocalNode::open(cfg.clone()).await?;
    let log = LogId {
        stream: "trades".into(),
        writer: "w".into(),
        epoch: 1,
    };
    for seq in 0..3u64 {
        let b = Batch::encode_keyed(&log, seq, &[(seq + 1, b"k", br#"{"n":42}"#)])?;
        assert!(node.append(1, b).await.is_success());
    }
    node.export_pass_at(crate::store::now_ms()).await?;
    let rows = scan_iceberg(&url).await?;
    assert_eq!(rows.len(), 3);
    assert_eq!(
        rows.iter().map(|(_, r)| r.seq).collect::<Vec<_>>(),
        [0, 1, 2]
    );
    assert_eq!(rows[0].0.topic, "trades");
    let files = live_files_iceberg(&url).await?;
    assert_eq!(files.len(), 1);
    // (the table's location is the url the node was given)
    let v0: serde_json::Value = serde_json::from_slice(&std::fs::read(
        table.path().join("metadata/v0.metadata.json"),
    )?)?;
    assert_eq!(v0["location"], url.as_str());
    // A restarted exporter reads the tables and does not duplicate rows.
    node.shutdown().await;
    let restarted = LocalNode::open(cfg).await?;
    restarted.export_pass_at(crate::store::now_ms()).await?;
    assert_eq!(scan_iceberg(&url).await?.len(), 3);
    // A fresh append commits snapshot 2.
    assert!(
        restarted
            .append(1, Batch::encode(&log, 3, &[(4, b"x")])?)
            .await
            .is_success()
    );
    restarted.export_pass_at(crate::store::now_ms()).await?;
    let rows = scan_iceberg(&url).await?;
    assert_eq!(rows.len(), 4);
    Ok(())
}

/// Why (review of this change): the next snapshot's sequence number is the metadata's last
/// one plus one, and the metadata is read from the store: at `i64::MAX` the addition
/// overflowed (a panic, or a wrapped negative number in a release build). The commit is
/// refused, and the table is as it was: no metadata, manifest or data file is added.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_commit_past_the_last_sequence_number_is_refused_without_changing_the_table() -> Result<()>
{
    let data = tempfile::tempdir()?;
    let table = tempfile::tempdir()?;
    let url = format!("file://{}", table.path().display());
    let mut cfg = NodeConfig::single(0, "a", data.path().into(), "tok".into());
    cfg.export = Some(config(&url, serde_json::json!({})));
    cfg.streams.insert(
        "trades".into(),
        StreamConfig {
            export: true,
            ..Default::default()
        },
    );
    let log = LogId {
        stream: "trades".into(),
        writer: "w".into(),
        epoch: 1,
    };
    let node = LocalNode::open(cfg.clone()).await?;
    assert!(
        node.append(1, Batch::encode(&log, 0, &[(1, b"x")])?)
            .await
            .is_success()
    );
    node.export_pass_at(crate::store::now_ms()).await?;
    node.shutdown().await;
    let newest = table.path().join("metadata/v1.metadata.json");
    let mut m: serde_json::Value = serde_json::from_slice(&std::fs::read(&newest)?)?;
    m["last-sequence-number"] = i64::MAX.into();
    std::fs::write(&newest, serde_json::to_vec(&m)?)?;
    let files = |dir: &std::path::Path| {
        let mut out = vec![];
        let mut todo = vec![dir.to_path_buf()];
        while let Some(d) = todo.pop() {
            for e in std::fs::read_dir(d).unwrap().flatten() {
                match e.path().is_dir() {
                    true => todo.push(e.path()),
                    false => out.push(e.path()),
                }
            }
        }
        out.sort();
        out
    };
    let before = files(table.path());
    let node = LocalNode::open(cfg).await?;
    assert!(
        node.append(1, Batch::encode(&log, 1, &[(2, b"y")])?)
            .await
            .is_success()
    );
    let refused = node.export_pass_at(crate::store::now_ms()).await;
    assert!(refused.is_err(), "{refused:?}");
    // (the pass's data file is written before its commit: an orphan, never in the table)
    let after: Vec<_> = files(table.path())
        .into_iter()
        .filter(|p| !p.starts_with(table.path().join("data")))
        .collect();
    let kept: Vec<_> = before
        .into_iter()
        .filter(|p| !p.starts_with(table.path().join("data")))
        .collect();
    assert_eq!(after, kept);
    assert_eq!(std::fs::read(&newest)?, serde_json::to_vec(&m)?);
    Ok(())
}

/// Why: a compaction commits files only, as Delta's `merge` does. It used to record the
/// watermark of rows a pass had read and not yet written, so a crash after it lost them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_compaction_commits_no_watermark_of_rows_still_waiting() -> Result<()> {
    let data = tempfile::tempdir()?;
    let table = tempfile::tempdir()?;
    let url = format!("file://{}", table.path().display());
    let open = |extra: serde_json::Value| {
        let mut cfg = NodeConfig::single(0, "a", data.path().into(), "tok".into());
        cfg.export = Some(config(&url, extra));
        cfg.streams.insert(
            "trades".into(),
            StreamConfig {
                export: true,
                ..Default::default()
            },
        );
        LocalNode::open(cfg)
    };
    let log = LogId {
        stream: "trades".into(),
        writer: "w".into(),
        epoch: 1,
    };
    // two small files in one partition, committed a pass each
    let node = open(serde_json::json!({})).await?;
    for seq in 0..2u64 {
        let b = Batch::encode(&log, seq, &[(seq + 1, b"x")])?;
        assert!(node.append(1, b).await.is_success());
        node.export_pass_at(crate::store::now_ms()).await?;
    }
    assert_eq!(live_files_iceberg(&url).await?.len(), 2);
    node.shutdown().await;
    // a pass that reads a third event and does not write it (its delay is not up), and
    // merges the two files meanwhile; the node then dies
    let node = open(serde_json::json!({"compact_files": 2, "max_delay_ms": 3_600_000})).await?;
    assert!(
        node.append(1, Batch::encode(&log, 2, &[(3, b"x")])?)
            .await
            .is_success()
    );
    node.export_pass_at(crate::store::now_ms()).await?;
    assert_eq!(live_files_iceberg(&url).await?.len(), 1, "merged");
    node.shutdown().await;
    let node = open(serde_json::json!({})).await?;
    node.export_pass_at(crate::store::now_ms()).await?;
    let mut seqs: Vec<u64> = scan_iceberg(&url)
        .await?
        .iter()
        .map(|(_, r)| r.seq)
        .collect();
    seqs.sort();
    assert_eq!(seqs, [0, 1, 2]);
    Ok(())
}

/// Why: a log's watermark was in the snapshot that last moved it alone, read as the union of
/// every snapshot's. An engine's `expire_snapshots` dropped that snapshot, and the restarted
/// node read the log from 0 again: its rows twice. Each snapshot now holds every watermark,
/// and the current one is read.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_watermarks_survive_the_expiry_of_the_snapshots_that_moved_them() -> Result<()> {
    let data = tempfile::tempdir()?;
    let table = tempfile::tempdir()?;
    let url = format!("file://{}", table.path().display());
    let open = || {
        let mut cfg = NodeConfig::single(0, "a", data.path().into(), "tok".into());
        cfg.export = Some(config(&url, serde_json::json!({})));
        cfg.streams.insert(
            "trades".into(),
            StreamConfig {
                export: true,
                ..Default::default()
            },
        );
        LocalNode::open(cfg)
    };
    let node = open().await?;
    for w in ["w1", "w2"] {
        let log = LogId {
            stream: "trades".into(),
            writer: w.into(),
            epoch: 1,
        };
        assert!(
            node.append(1, Batch::encode(&log, 0, &[(1, b"x")])?)
                .await
                .is_success()
        );
        node.export_pass_at(crate::store::now_ms()).await?;
    }
    node.shutdown().await;
    // an engine expires every snapshot but the current one
    let dir = table.path().join("metadata");
    let newest = std::fs::read_dir(&dir)?
        .flatten()
        .map(|e| e.path())
        .filter(|p| p.to_string_lossy().ends_with(".metadata.json"))
        .max()
        .unwrap();
    let mut m: serde_json::Value = serde_json::from_slice(&std::fs::read(&newest)?)?;
    let cur = m["current-snapshot-id"].clone();
    m["snapshots"]
        .as_array_mut()
        .unwrap()
        .retain(|s| s["snapshot-id"] == cur);
    m["snapshot-log"]
        .as_array_mut()
        .unwrap()
        .retain(|s| s["snapshot-id"] == cur);
    std::fs::write(&newest, serde_json::to_vec(&m)?)?;
    let node = open().await?;
    node.export_pass_at(crate::store::now_ms()).await?;
    assert_eq!(scan_iceberg(&url).await?.len(), 2, "no row twice");
    Ok(())
}

/// Why: `export.format` is fixed for a table. Switched, a node started a second table beside
/// the first, at watermark 0, and exported every event again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_table_of_the_other_format_is_refused() -> Result<()> {
    for (first, second) in [("delta", "iceberg"), ("iceberg", "delta")] {
        let data = tempfile::tempdir()?;
        let table = tempfile::tempdir()?;
        let url = format!("file://{}", table.path().display());
        let open = |format: &str| {
            let mut cfg = NodeConfig::single(0, "a", data.path().into(), "tok".into());
            cfg.export = Some(config(&url, serde_json::json!({ "format": format })));
            cfg.streams.insert(
                "trades".into(),
                StreamConfig {
                    export: true,
                    ..Default::default()
                },
            );
            LocalNode::open(cfg)
        };
        if first == "delta" {
            // (files under `metadata/` that are no Iceberg version are no table)
            std::fs::create_dir_all(table.path().join("metadata"))?;
            std::fs::write(table.path().join("metadata/version-hint.text"), "0")?;
        }
        let node = open(first).await?;
        let log = LogId {
            stream: "trades".into(),
            writer: "w".into(),
            epoch: 1,
        };
        assert!(
            node.append(1, Batch::encode(&log, 0, &[(1, b"x")])?)
                .await
                .is_success()
        );
        node.export_pass_at(crate::store::now_ms()).await?;
        node.shutdown().await;
        let node = open(second).await?;
        let e = node
            .export_pass_at(crate::store::now_ms())
            .await
            .unwrap_err();
        assert!(
            format!("{e:#}").contains("a table's format is fixed"),
            "{first}->{second}: {e:#}"
        );
    }
    Ok(())
}

/// Why: the hint is written after a version lands, and a crash between them left readers on
/// the older snapshot until the next commit (the ExportIceberg model's `heal`): a node that
/// loads a table puts the hint at its newest version.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restart_puts_the_version_hint_at_the_newest_version() -> Result<()> {
    let data = tempfile::tempdir()?;
    let table = tempfile::tempdir()?;
    let url = format!("file://{}", table.path().display());
    let open = || {
        let mut cfg = NodeConfig::single(0, "a", data.path().into(), "tok".into());
        cfg.export = Some(config(&url, serde_json::json!({})));
        cfg.streams.insert(
            "trades".into(),
            StreamConfig {
                export: true,
                ..Default::default()
            },
        );
        LocalNode::open(cfg)
    };
    let node = open().await?;
    let log = LogId {
        stream: "trades".into(),
        writer: "w".into(),
        epoch: 1,
    };
    assert!(
        node.append(1, Batch::encode(&log, 0, &[(1, b"x")])?)
            .await
            .is_success()
    );
    node.export_pass_at(crate::store::now_ms()).await?;
    node.shutdown().await;
    let hint = table.path().join("metadata/version-hint.text");
    assert_eq!(std::fs::read_to_string(&hint)?, "1");
    // (a crash after the version and before its hint: the hint at the version before)
    std::fs::write(&hint, "0")?;
    let node = open().await?;
    node.export_pass_at(crate::store::now_ms()).await?;
    assert_eq!(std::fs::read_to_string(&hint)?, "1");
    Ok(())
}

/// Why: `leader0.removed` names what a purge deletes; a damaged or foreign entry must not
/// reach the table's metadata or anything outside `data/`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_purge_deletes_data_files_alone() -> Result<()> {
    let u = "memory:///table";
    let (x, _, _) = script_exporter(u, serde_json::json!({}))?;
    let mut st = x.state_of("");
    let t = x.iceberg_ensure_table(&x.prefix, u, 1).await?;
    st.ice = Some(t);
    let v0 = x.prefix.clone().join("metadata").join("v0.metadata.json");
    for p in [
        "metadata/v0.metadata.json",
        "data/../metadata/v0.metadata.json",
    ] {
        st.ice.as_mut().unwrap().removed.insert(p.into(), 0);
        let e = x.purge_iceberg(&mut st, u64::MAX).await.unwrap_err();
        assert!(format!("{e:#}").contains("outside data/"), "{e:#}");
        assert!(x.get_object(&v0, 1 << 20).await?.is_some());
        st.ice.as_mut().unwrap().removed.clear();
    }
    Ok(())
}

/// Why: every commit rewrote a metadata file that held every snapshot ever taken, so a
/// table's commits cost more each time, without bound. The metadata keeps the newest
/// `KEEP_SNAPSHOTS` (every one holds the watermarks), and a restart loses and repeats nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_metadata_keeps_a_bounded_history() -> Result<()> {
    let data = tempfile::tempdir()?;
    let table = tempfile::tempdir()?;
    let url = format!("file://{}", table.path().display());
    let open = || {
        let mut cfg = NodeConfig::single(0, "a", data.path().into(), "tok".into());
        cfg.export = Some(config(&url, serde_json::json!({})));
        cfg.streams.insert(
            "trades".into(),
            StreamConfig {
                export: true,
                ..Default::default()
            },
        );
        LocalNode::open(cfg)
    };
    let node = open().await?;
    let log = LogId {
        stream: "trades".into(),
        writer: "w".into(),
        epoch: 1,
    };
    let n = KEEP_SNAPSHOTS as u64 + 20;
    for seq in 0..n {
        assert!(
            node.append(1, Batch::encode(&log, seq, &[(1, b"x")])?)
                .await
                .is_success()
        );
        node.export_pass_at(crate::store::now_ms()).await?;
    }
    node.shutdown().await;
    let mut versions: Vec<(u64, std::path::PathBuf)> =
        std::fs::read_dir(table.path().join("metadata"))?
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
    versions.sort();
    let m: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&versions.last().unwrap().1)?)?;
    for k in ["snapshots", "snapshot-log", "metadata-log"] {
        assert!(m[k].as_array().unwrap().len() <= KEEP_SNAPSHOTS, "{k}");
    }
    let node = open().await?;
    node.export_pass_at(crate::store::now_ms()).await?;
    assert_eq!(scan_iceberg(&url).await?.len() as u64, n);
    Ok(())
}

/// Why: an Avro file cut at a block boundary, or a manifest list cut down to its header,
/// reads as fewer entries without an error, and a table that lost files to a cut would
/// export their rows again or drop them at the next commit. A manifest is read at the length
/// its list records, with the file count it records, and the snapshot's total must be the
/// files read.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cut_manifest_or_list_is_refused_not_read_as_fewer_files() -> Result<()> {
    for what in ["manifest", "list", "count"] {
        let data = tempfile::tempdir()?;
        let table = tempfile::tempdir()?;
        let url = format!("file://{}", table.path().display());
        let open = || {
            let mut cfg = NodeConfig::single(0, "a", data.path().into(), "tok".into());
            cfg.export = Some(config(&url, serde_json::json!({})));
            cfg.streams.insert(
                "trades".into(),
                StreamConfig {
                    export: true,
                    ..Default::default()
                },
            );
            LocalNode::open(cfg)
        };
        let node = open().await?;
        let log = LogId {
            stream: "trades".into(),
            writer: "w".into(),
            epoch: 1,
        };
        for seq in 0..2u64 {
            assert!(
                node.append(1, Batch::encode(&log, seq, &[(1, b"x")])?)
                    .await
                    .is_success()
            );
            node.export_pass_at(crate::store::now_ms()).await?;
        }
        node.shutdown().await;
        // (the current snapshot's list, and the last manifest it names: names are random)
        let dir = table.path().join("metadata");
        let mut versions: Vec<(u64, std::path::PathBuf)> = std::fs::read_dir(&dir)?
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
        versions.sort();
        let m: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&versions.last().unwrap().1)?)?;
        let cur = m["current-snapshot-id"].clone();
        let snap = m["snapshots"]
            .as_array()
            .unwrap()
            .iter()
            .find(|s| s["snapshot-id"] == cur)
            .unwrap();
        let name = |uri: &str| dir.join(uri.rsplit('/').next().unwrap());
        let list = name(snap["manifest-list"].as_str().unwrap());
        let last = read_manifest_list_bytes(&std::fs::read(&list)?)?
            .pop()
            .unwrap();
        let cut = match what {
            "manifest" => name(&last.manifest_path),
            _ => list,
        };
        let bytes = std::fs::read(&cut)?;
        let cutdown = match what {
            // (a list that says a manifest holds one more file than it does)
            "count" => {
                let mut all = read_manifest_list_bytes(&bytes)?;
                all.last_mut().unwrap().added_files_count += 1;
                write_manifest_list_bytes(7, None, 3, &all)?
            }
            // (a few bytes short of its length)
            "manifest" => bytes[..bytes.len() - 3].to_vec(),
            // (a valid list of no manifests: the header alone)
            _ => AvroWriter::new(&AvroSchema::parse_str(MANIFEST_LIST_SCHEMA)?, Vec::new())?
                .into_inner()?,
        };
        std::fs::write(&cut, cutdown)?;
        let node = open().await?;
        let e = node
            .export_pass_at(crate::store::now_ms())
            .await
            .unwrap_err();
        assert!(!format!("{e:#}").is_empty(), "{what}");
        if what == "count" {
            assert!(format!("{e:#}").contains("its manifest list says"), "{e:#}");
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn compacts_deletes_expires_and_reads_keys_and_hours() -> Result<()> {
    let data = tempfile::tempdir()?;
    let table = tempfile::tempdir()?;
    let url = format!("file://{}", table.path().display());
    let mut cfg = NodeConfig::single(0, "a", data.path().into(), "tok".into());
    cfg.export = Some(config(
        &url,
        serde_json::json!({
            "hour": true,
            "compact_files": 2,
            "key": {"name": "sym", "from": {"json": "/sym"}},
            "columns": [
                {"name": "n", "from": {"json": "/n"}, "type": "long"},
                {"name": "price", "from": {"json": "/price"}, "type": "double"},
                {"name": "tag", "from": {"json": "/tag"}, "type": "string"}
            ],
            "dedup_window_ms": 60000,
        }),
    ));
    cfg.streams.insert(
        "trades".into(),
        StreamConfig {
            export: true,
            ..Default::default()
        },
    );
    let node = LocalNode::open(cfg).await?;
    let now = crate::store::now_ms();
    let log = LogId {
        stream: "trades".into(),
        writer: "w".into(),
        epoch: 1,
    };
    for seq in 0..2u64 {
        let p = format!(
            r#"{{"n":{seq},"price":{},"tag":"t{seq}","sym":"BTC"}}"#,
            seq as f64
        );
        let key = if seq == 0 {
            b"a".as_slice()
        } else {
            b"b".as_slice()
        };
        let b = Batch::encode_keyed(&log, seq, &[(seq + 1, key, p.as_bytes())])?;
        assert!(node.append(1, b).await.is_success());
        node.export_pass_at(now + seq * 1000).await?;
    }
    // A second event for the same key in the window is skipped by dedup.
    let dup = Batch::encode_keyed(
        &log,
        2,
        &[(1, b"a", br#"{"n":9,"price":9.0,"tag":"t9","sym":"BTC"}"#)],
    )?;
    assert!(node.append(1, dup).await.is_success());
    let p = br#"{"n":3,"price":3.0,"tag":"t3","sym":"ETH"}"#;
    assert!(
        node.append(1, Batch::encode_keyed(&log, 3, &[(4, b"k2", p)])?)
            .await
            .is_success()
    );
    let p = br#"{"n":4,"price":4.0,"tag":"t4"}"#;
    assert!(
        node.append(1, Batch::encode_keyed(&log, 4, &[(5, b"k3", p)])?)
            .await
            .is_success()
    );
    // (a keyed event without a dedup copy/or another key: unlike duplicate key, new key admitted)
    node.export_pass_at(now + 4_000).await?;
    let rows = scan_iceberg(&url).await?;
    let mut seqs: Vec<u64> = rows.iter().map(|(_, r)| r.seq).collect();
    seqs.sort();
    assert_eq!(seqs, [0, 1, 3, 4], "dedup skipped sequence 2");
    assert_eq!(rows[0].1.cols.len(), 3);
    assert!(
        rows.iter()
            .any(|(p, _)| p.key == Some(("sym".into(), None)))
    );
    // Compaction ran while the partition had two small files; the table is still complete.
    let files = live_files_iceberg(&url).await?;
    assert!(!files.is_empty());
    assert!(files.len() <= 3, "compacted files: {files:?}");
    assert!(
        node.exporter
            .as_ref()
            .unwrap()
            .stats
            .compactions
            .load(Relaxed)
            > 0
    );
    // Delete the stream; its rows and files leave the snapshot and the store.
    let floor = node.delete_stream("trades").await?;
    assert!(floor > 0);
    node.export_pass_at(now + 5_000).await?;
    assert!(scan_iceberg(&url).await?.is_empty());
    assert!(live_files_iceberg(&url).await?.is_empty());
    let left = std::fs::read_dir(table.path().join("data"))
        .map(|d| d.count())
        .unwrap_or(0);
    assert_eq!(left, 0, "deleted data files remain");
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn expires_files_past_remote_retention_and_refuses_incompatible_tables() -> Result<()> {
    let data = tempfile::tempdir()?;
    let table = tempfile::tempdir()?;
    let url = format!("file://{}", table.path().display());
    let store = tempfile::tempdir()?;
    let mut cfg = NodeConfig::single(0, "a", data.path().into(), "tok".into());
    cfg.object_store = Some(serde_json::from_value(serde_json::json!({
        "url": format!("file://{}", store.path().display())
    }))?);
    cfg.export = Some(config(&url, serde_json::json!({})));
    cfg.streams.insert(
        "s".into(),
        StreamConfig {
            export: true,
            tier: true,
            retention_ms: Some(60_000),
            // (the appends are within it, on a machine that takes seconds over them too)
            remote_retention_ms: Some(30_000),
            ..Default::default()
        },
    );
    let node = LocalNode::open(cfg.clone()).await?;
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    for seq in 0..2u64 {
        assert!(
            node.append(1, Batch::encode(&log, seq, &[(seq + 1, b"e")])?)
                .await
                .is_success()
        );
    }
    let now = crate::store::now_ms();
    node.export_pass_at(now).await?;
    assert_eq!(scan_iceberg(&url).await?.len(), 2);
    node.export_pass_at(now + 60_000).await?;
    assert!(scan_iceberg(&url).await?.is_empty());
    // A table made with another projection is refused on its next pass.
    node.shutdown().await;
    let mut other = cfg;
    let more =
        serde_json::json!({"columns": [{"name": "n", "from": {"json": "/n"}, "type": "long"}]});
    if let Some(x) = other.export.as_mut() {
        x.columns = serde_json::from_value(more["columns"].clone())?;
    }
    let other = LocalNode::open(other).await?;
    let e = other.export_pass_at(now + 60_000).await.unwrap_err();
    assert!(
        format!("{e:#}").contains("partitioned or typed otherwise"),
        "{e:#}"
    );
    Ok(())
}

#[test]
fn config_and_codec_props() -> Result<()> {
    // Format defaults and refusals.
    let c: ExportConfig = serde_json::from_value(serde_json::json!({"url": "file:///x"}))?;
    assert_eq!(c.format, ExportFormat::Delta);
    let map = serde_json::json!({
        "url": "file:///x", "format": "iceberg",
        "columns": [{"name": "m", "from": {"json": "/m"}, "type": "map"}]
    });
    let e = serde_json::from_value::<ExportConfig>(map)
        .unwrap()
        .check()
        .unwrap_err();
    assert!(e.to_string().contains("map and list"), "{e}");
    // (the immutable Parquet format was dropped: refused loudly at config load, not read as
    // another format)
    for f in ["parquet", "Iceberg", ""] {
        let e = serde_json::from_value::<ExportConfig>(
            serde_json::json!({"url": "file:///x", "format": f}),
        )
        .unwrap_err();
        let (e, want) = (
            e.to_string(),
            if f == "parquet" { "dropped" } else { "unknown" },
        );
        assert!(e.contains(want) && e.contains("export.format"), "{e}");
    }
    let named = serde_json::json!({"url": "file:///x", "format": "iceberg", "kind": "fake"});
    let e = serde_json::from_value::<ExportConfig>(named)
        .unwrap()
        .check()
        .unwrap_err();
    assert!(e.to_string().contains("export.kind"), "{e}");
    assert_eq!(ExportFormat::Delta.name(), "delta");
    assert_eq!(ExportFormat::Iceberg.name(), "iceberg");
    assert_eq!(String::from(ExportFormat::Iceberg), "iceberg");
    let mapcfg: ExportConfig = serde_json::from_value(serde_json::json!({
        "url": "file:///x", "format": "iceberg",
        "columns": [{"name": "m", "from": {"json": "/m"}, "type": "map"}]
    }))?;
    let layout = mapcfg.layout();
    let p0 = Part {
        topic: "t".into(),
        key: None,
        dt: "2020-01-01".into(),
        hr: None,
    };
    assert!(iceberg_parquet_schema(&mapcfg.columns, &p0, &layout).is_err());

    // Schema, metadata and Avro manifest round trips; damaged bytes are refused.
    let cfg: ExportConfig = serde_json::from_value(serde_json::json!({
        "url": "file:///x", "format": "iceberg", "hour": true,
        "key": {"name": "sym", "from": {"json": "/sym"}},
        "columns": [{"name": "n", "from": {"json": "/n"}, "type": "long"}],
    }))?;
    let meta = new_metadata(&cfg, "file:///x", 123)?;
    checkpoint_metadata(&cfg, &meta)?;
    let mut bad = meta.clone();
    bad.schemas[0].fields[0].required = false;
    assert!(checkpoint_metadata(&cfg, &bad).is_err());
    let uuid = uuid_v4();
    assert_eq!((uuid.len(), &uuid[14..15]), (36, "4"));
    let (schema, parts, id) = schema_json(&cfg)?;
    assert_eq!(id, 13);
    assert_eq!(parts.len(), 4);
    let avro_schema = manifest_schema(&parts)?;
    let layout = cfg.layout();
    let part = Part {
        topic: "t".into(),
        key: Some(("sym".into(), None)),
        dt: "2020-01-01".into(),
        hr: Some(3),
    };
    let file = IceFile {
        rel: "data/0123456789abcdef0123456789abcdef-1-1-2-3.parquet".into(),
        uri: "file:///x/data/0123456789abcdef0123456789abcdef-1-1-2-3.parquet".into(),
        part: part.clone(),
        size: 10,
        rows: 3,
        max_accept_ms: 2,
        max_epoch: 1,
        min_epoch: 1,
    };
    let entry = entry_value(1, None, None, None, &file, &layout);
    let bytes = write_manifest_bytes(&avro_schema, &schema, &parts, &[entry])?;
    let raw = read_manifest_entries(&bytes, &parts)?;
    assert_eq!(raw.len(), 1);
    assert_eq!(raw[0].partition[1], None);
    assert_eq!(raw[0].rows, 3);
    assert!(read_manifest_entries(&bytes[..bytes.len() / 2], &parts).is_err());
    // A valid hour partition value parses, and a manifest partition value of another type is refused.
    let hourly = part_from_values(
        &cfg,
        &[
            Some("t".into()),
            Some("k".into()),
            Some("2020-01-01".into()),
            Some("07".into()),
        ],
    )?;
    assert_eq!(hourly.hr, Some(7));
    fn field_mut<'a>(v: &'a mut Avro, name: &str) -> Option<&'a mut Avro> {
        match v {
            Avro::Record(fields) => fields.iter_mut().find(|(k, _)| k == name).map(|(_, v)| v),
            _ => None,
        }
    }
    fn topic_int(schema: &mut AvroSchema) -> Result<(), apache_avro::Error> {
        if let AvroSchema::Record(r) = schema {
            for f in &mut r.fields {
                if let AvroSchema::Record(record) = &mut f.schema {
                    for sub in &mut record.fields {
                        if sub.name == "partition"
                            && let AvroSchema::Record(p) = &mut sub.schema
                        {
                            for pf in &mut p.fields {
                                if pf.name == "topic" {
                                    pf.schema = AvroSchema::parse_str(r#"["null","int"]"#)?;
                                }
                            }
                        }
                    }
                }
            }
        }
        Ok::<(), apache_avro::Error>(())
    }
    let mut bad_entry = entry_value(1, None, None, None, &file, &layout);
    let df = field_mut(&mut bad_entry, "data_file").unwrap();
    let p = field_mut(df, "partition").unwrap();
    *field_mut(p, "topic").unwrap() = opt(Some(Avro::Int(7)));
    let mut bad_schema = avro_schema.clone();
    topic_int(&mut bad_schema).unwrap();
    let bad_bytes = write_manifest_bytes(&bad_schema, &schema, &parts, &[bad_entry])?;
    assert!(read_manifest_entries(&bad_bytes, &parts).is_err());
    let list = write_manifest_list_bytes(
        9,
        Some(8),
        2,
        &[ManifestFileAvro {
            manifest_path: "file:///x/metadata/m.avro".into(),
            manifest_length: 7,
            partition_spec_id: 0,
            content: 0,
            sequence_number: 2,
            min_sequence_number: 2,
            added_snapshot_id: 9,
            added_files_count: 1,
            existing_files_count: 0,
            deleted_files_count: 0,
            added_rows_count: 3,
            existing_rows_count: 0,
            deleted_rows_count: 0,
            partitions: Some(partition_summary(&[&file], &layout)),
            key_metadata: None,
        }],
    )?;
    let got = read_manifest_list_bytes(&list)?;
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].manifest_length, 7);
    assert!(read_manifest_list_bytes(&list[..10]).is_err());
    assert!(read_manifest_entries(&list, &parts).is_err());

    // File name and path helpers and their refusals.
    assert_eq!(parse_file_name(&file.rel)?, ((1, 1), 2, 3));
    assert!(parse_file_name("data/x.parquet").is_err());
    assert!(strip_location("s3://other/x", "file:///x").is_err());
    assert!(part_from_values(&cfg, &[None, None, None, None]).is_err());
    assert!(part_from_values(&cfg, &[Some("t".into())]).is_err());
    assert!(
        part_from_values(
            &cfg,
            &[
                Some("t".into()),
                None,
                Some("2020-01-01".into()),
                Some("99".into())
            ]
        )
        .is_err()
    );
    assert!(part_from_values(&cfg, &[Some("t".into()), None, Some("2020-01-01".into())]).is_err());
    assert_eq!(avro_opt_i64(&Avro::Long(3))?, Some(3));
    assert!(!schema.fields.is_empty());
    assert!(avro_field(&Avro::Null, "x").is_err());
    assert!(avro_str(&Avro::Null).is_err());
    assert!(avro_i64(&Avro::Null).is_err());
    assert!(avro_opt_i64(&Avro::Null).unwrap().is_none());
    let _ = un_union(&Avro::Null);
    let _ = opt(None);
    let _ = record(vec![]);
    let _ = kind_type(Kind::String)?;
    let _ = kind_type(Kind::Long)?;
    let _ = kind_type(Kind::Double)?;
    assert!(kind_type(Kind::List).is_err());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_commit_catches_up_and_an_older_writer_stops_on_a_moved_watermark() -> Result<()>
{
    let (da, db, table) = (
        tempfile::tempdir()?,
        tempfile::tempdir()?,
        tempfile::tempdir()?,
    );
    let url = format!("file://{}", table.path().display());
    let mk = |dir: &std::path::Path, stream: &str| {
        let mut c = NodeConfig::single(0, "a", dir.into(), "tok".into());
        c.export = Some(config(&url, serde_json::json!({})));
        c.streams.insert(
            stream.into(),
            StreamConfig {
                export: true,
                ..Default::default()
            },
        );
        c
    };
    let x = LocalNode::open(mk(da.path(), "a")).await?;
    let y = LocalNode::open(mk(db.path(), "b")).await?;
    let now = crate::store::now_ms();
    // x loads/creates version 0 with no data.
    x.export_pass_at(now).await?;
    // y commits version 1 for its stream.
    let lb = LogId {
        stream: "b".into(),
        writer: "w".into(),
        epoch: 1,
    };
    assert!(
        y.append(1, Batch::encode(&lb, 0, &[(1, b"y")])?)
            .await
            .is_success()
    );
    y.export_pass_at(now).await?;
    assert_eq!(scan_iceberg(&url).await?.len(), 1);
    // x's cached state is version 0; its commit v1 is refused, it catches up and retries v2.
    let la = LogId {
        stream: "a".into(),
        writer: "w".into(),
        epoch: 1,
    };
    assert!(
        x.append(1, Batch::encode(&la, 0, &[(1, b"x")])?)
            .await
            .is_success()
    );
    x.export_pass_at(now + 1).await?;
    let rows = scan_iceberg(&url).await?;
    assert_eq!(rows.len(), 2);
    // An older exporter whose log another node moved fails loudly instead of duplicating.
    let (da2, db2, table2) = (
        tempfile::tempdir()?,
        tempfile::tempdir()?,
        tempfile::tempdir()?,
    );
    let url2 = format!("file://{}", table2.path().display());
    let mk2 = |dir: &std::path::Path| {
        let mut c = NodeConfig::single(0, "a", dir.into(), "tok".into());
        c.export = Some(config(&url2, serde_json::json!({})));
        c.streams.insert(
            "a".into(),
            StreamConfig {
                export: true,
                ..Default::default()
            },
        );
        c
    };
    let x2 = LocalNode::open(mk2(da2.path())).await?;
    let y2 = LocalNode::open(mk2(db2.path())).await?;
    x2.export_pass_at(now).await?;
    let la2 = LogId {
        stream: "a".into(),
        writer: "w".into(),
        epoch: 1,
    };
    let b = Batch::encode(&la2, 0, &[(1, b"x")])?;
    assert!(y2.append(1, b).await.is_success());
    y2.export_pass_at(now + 1).await?;
    // (a compaction's commit, which moves no watermark, is refused by the same check: it
    // would adopt the other node's table, and the rows this node read would go in twice)
    {
        let ex = x2.exporter.as_ref().unwrap();
        let mut states = ex.state.lock().await;
        let st = states.get_mut("_").unwrap();
        st.read.insert(la2.clone(), (1, 1));
        let theirs = ex
            .iceberg_load(&st.prefix, &st.url, &ex.cfg)
            .await?
            .unwrap();
        let mut file = theirs.files.values().next().unwrap().clone();
        file.rel = "data/compacted.parquet".into();
        let e = ex
            .iceberg_commit_files(st, vec![file], vec![], &[], now + 3, false)
            .await
            .unwrap_err();
        assert!(format!("{e:#}").contains("another node"), "{e:#}");
    }
    {
        let ex = x2.exporter.as_ref().unwrap();
        let mut states = ex.state.lock().await;
        let st = states.get_mut("_").unwrap();
        st.read.insert(la2.clone(), (1, 1));
        let e = ex
            .iceberg_commit_files(st, vec![], vec![], &[], now + 2, true)
            .await
            .unwrap_err();
        assert!(format!("{e:#}").contains("another node"), "{e:#}");
    }
    let ex = x2.exporter.as_ref().unwrap();
    let prefix = ex.state.lock().await.get("_").unwrap().prefix.clone();
    ex.iceberg_version_hint(&prefix, 0).await?;
    ex.put_object(
        &prefix.clone().join("metadata").join("version-hint.text"),
        Bytes::from_static(b"bad"),
        PutMode::Overwrite,
    )
    .await?;
    ex.iceberg_version_hint(&prefix, 1).await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_compaction_overtaken_by_another_writer_is_dropped() -> Result<()> {
    let (da, db, table) = (
        tempfile::tempdir()?,
        tempfile::tempdir()?,
        tempfile::tempdir()?,
    );
    let url = format!("file://{}", table.path().display());
    let mk = |dir: &std::path::Path| {
        let mut c = NodeConfig::single(0, "a", dir.into(), "tok".into());
        c.export = Some(config(&url, serde_json::json!({})));
        c.streams.insert(
            "s".into(),
            StreamConfig {
                export: true,
                ..Default::default()
            },
        );
        c
    };
    let x = LocalNode::open(mk(da.path())).await?;
    let y = LocalNode::open(mk(db.path())).await?;
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    let b = Batch::encode(&log, 0, &[(1, b"x")])?;
    let now = crate::store::now_ms();
    assert!(x.append(1, b.clone()).await.is_success());
    assert!(y.append(1, b).await.is_success());
    x.export_pass_at(now).await?;
    let old_path = live_files_iceberg(&url).await?.remove(0);
    // y, holding an older in-memory view? Commit a delete of the stream from a fresh state.
    y.export_pass_at(now).await?;
    y.delete_stream("s").await?;
    y.export_pass_at(now + 1).await?;
    // Simulate x's stale table view: its state still has the old live file, and its merge
    // refuses because the picked file is no longer live in the winner.
    let ex = x.exporter.as_ref().unwrap();
    let mut states = ex.state.lock().await;
    let st = states.get_mut("_").unwrap();
    // Restore a synthetic live view of the old file? The actual x state still has it because
    // x's pass has not seen y's delete. Its commit must detect the conflict and drop.
    let stale_has = st
        .ice
        .as_ref()
        .is_some_and(|t| t.files.contains_key(&old_path));
    if !stale_has {
        // Another pass may have reloaded x only on restart; x has not passed, so it is stale.
        unreachable!("x state should not have reloaded");
    }
    let committed = ex
        .iceberg_commit_files(
            st,
            vec![],
            vec![old_path.clone()],
            &[old_path],
            now + 2,
            false,
        )
        .await?;
    assert!(
        !committed,
        "the merge is dropped once its picked file is gone"
    );
    assert!(scan_iceberg(&url).await?.is_empty());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn restart_rebuilds_the_dedup_window_and_rewrites_a_partly_removed_manifest() -> Result<()> {
    let data = tempfile::tempdir()?;
    let table = tempfile::tempdir()?;
    let url = format!("file://{}", table.path().display());
    let mut cfg = NodeConfig::single(0, "a", data.path().into(), "tok".into());
    cfg.export = Some(config(&url, serde_json::json!({"dedup_window_ms": 60000})));
    for s in ["a", "b"] {
        cfg.streams.insert(
            s.into(),
            StreamConfig {
                export: true,
                ..Default::default()
            },
        );
    }
    let node = LocalNode::open(cfg.clone()).await?;
    let la = LogId {
        stream: "a".into(),
        writer: "w".into(),
        epoch: 1,
    };
    let lb = LogId {
        stream: "b".into(),
        writer: "w".into(),
        epoch: 1,
    };
    assert!(
        node.append(1, Batch::encode_keyed(&la, 0, &[(1, b"ka", b"a0")])?)
            .await
            .is_success()
    );
    assert!(
        node.append(1, Batch::encode_keyed(&lb, 0, &[(1, b"kb", b"b0")])?)
            .await
            .is_success()
    );
    let now = crate::store::now_ms();
    node.export_pass_at(now).await?;
    assert_eq!(scan_iceberg(&url).await?.len(), 2);
    assert_eq!(live_files_iceberg(&url).await?.len(), 2);
    // Restart: the rebuilt window holds "kb", so a new log's copy is skipped.
    node.shutdown().await;
    let node = LocalNode::open(cfg).await?;
    let lb2 = LogId {
        stream: "b".into(),
        writer: "w2".into(),
        epoch: 1,
    };
    assert!(
        node.append(1, Batch::encode_keyed(&lb2, 0, &[(2, b"kb", b"b-copy")])?)
            .await
            .is_success()
    );
    node.export_pass_at(now + 1).await?;
    let rows = scan_iceberg(&url).await?;
    assert_eq!(
        rows.len(),
        2,
        "the restarted exporter skipped the copy in the window"
    );
    // Deleting stream "a" leaves stream "b" in the same manifest: the manifest is rewritten.
    let floor = node.delete_stream("a").await?;
    assert!(floor > 0);
    node.export_pass_at(now + 2).await?;
    let rows = scan_iceberg(&url).await?;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].1.stream, "b");
    assert_eq!(live_files_iceberg(&url).await?.len(), 1);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn flushes_a_log_in_several_commits_at_a_small_target() -> Result<()> {
    let data = tempfile::tempdir()?;
    let table = tempfile::tempdir()?;
    let url = format!("file://{}", table.path().display());
    let mut cfg = NodeConfig::single(0, "a", data.path().into(), "tok".into());
    cfg.export = Some(config(&url, serde_json::json!({"target_file_bytes": 1})));
    cfg.streams.insert(
        "s".into(),
        StreamConfig {
            export: true,
            ..Default::default()
        },
    );
    let node = LocalNode::open(cfg).await?;
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    for seq in 0..3u64 {
        assert!(
            node.append(1, Batch::encode(&log, seq, &[(seq + 1, b"event")])?)
                .await
                .is_success()
        );
    }
    node.export_pass_at(crate::store::now_ms()).await?;
    let rows = scan_iceberg(&url).await?;
    assert_eq!(rows.len(), 3);
    assert_eq!(live_files_iceberg(&url).await?.len(), 3);
    assert!(node.exporter.as_ref().unwrap().stats.commits.load(Relaxed) >= 3);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_empty_table_scans_and_lists_no_files() -> Result<()> {
    let data = tempfile::tempdir()?;
    let table = tempfile::tempdir()?;
    let url = format!("file://{}", table.path().display());
    let mut cfg = NodeConfig::single(0, "a", data.path().into(), "tok".into());
    cfg.export = Some(config(&url, serde_json::json!({})));
    cfg.streams.insert(
        "s".into(),
        StreamConfig {
            export: true,
            ..Default::default()
        },
    );
    let node = LocalNode::open(cfg).await?;
    node.export_pass_at(crate::store::now_ms()).await?;
    assert!(scan_iceberg(&url).await?.is_empty());
    assert!(live_files_iceberg(&url).await?.is_empty());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn version_hints_and_create_conflicts_retry_or_fail_closed() -> Result<()> {
    let u = "memory:///table";
    let (x, store, _) = script_exporter(u, serde_json::json!({}))?;
    let hint = x.prefix.clone().join("metadata").join("version-hint.text");
    assert!(x.get_object(&hint, 64).await?.is_none());
    x.iceberg_version_hint(&x.prefix, 0).await?;
    x.iceberg_version_hint(&x.prefix, 1).await?;
    assert_eq!(x.get_object(&hint, 64).await?.unwrap().1.as_ref(), b"1");
    // A store returning metadata without validators falls back to Overwrite.
    store.script.lock().no_validator_gets = 1;
    x.iceberg_version_hint(&x.prefix, 2).await?;
    assert_eq!(x.get_object(&hint, 64).await?.unwrap().1.as_ref(), b"2");
    // A stale conditional update retries and eventually fails closed; another error returns.
    store.script.lock().always_put_fault = Some(Fault::Precondition);
    let e = x.iceberg_version_hint(&x.prefix, 3).await.unwrap_err();
    assert!(format!("{e:#}").contains("did not settle"), "{e:#}");
    store.script.lock().always_put_fault = Some(Fault::Fail);
    let e = x.iceberg_version_hint(&x.prefix, 3).await.unwrap_err();
    assert!(format!("{e:#}").contains("fault"), "{e:#}");
    store.script.lock().always_put_fault = None;

    // The create branch retries create conflicts and returns other errors.
    let (y, ystore, _) = script_exporter(u, serde_json::json!({}))?;
    ystore.script.lock().always_put_fault = Some(Fault::Precondition);
    let e = y.iceberg_version_hint(&y.prefix, 0).await.unwrap_err();
    assert!(format!("{e:#}").contains("did not settle"), "{e:#}");
    ystore.script.lock().always_put_fault = Some(Fault::Fail);
    let e = y.iceberg_version_hint(&y.prefix, 0).await.unwrap_err();
    assert!(format!("{e:#}").contains("fault"), "{e:#}");

    // A table create that loses the race reloads the winner; another error is returned.
    let (base, base_store, cfg) = script_exporter(u, serde_json::json!({}))?;
    let t0 = base.iceberg_ensure_table(&base.prefix, u, 1).await?;
    assert_eq!(t0.version, 0);
    let shared = ScriptStore::with_inner(base_store.inner.clone());
    let mut z = Exporter::open(&cfg)?;
    z.store = Arc::new(shared.clone());
    shared.script.lock().empty_lists = 1;
    let t = z.iceberg_ensure_table(&z.prefix, u, 2).await?;
    assert_eq!(t.version, 0);
    let (w, wstore, _) = script_exporter(u, serde_json::json!({}))?;
    wstore.script.lock().always_put_fault = Some(Fault::Fail);
    let e = w.iceberg_ensure_table(&w.prefix, u, 1).await.unwrap_err();
    assert!(format!("{e:#}").contains("fault"), "{e:#}");
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deleted_manifest_entries_are_ignored_and_scan_skips_them() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let url = format!("file://{}", dir.path().display());
    let cfg = config(&url, serde_json::json!({}));
    let x = Exporter::open(&cfg)?;
    let (schema, parts, _) = schema_json(&cfg)?;
    let avro_schema = manifest_schema(&parts)?;
    let layout = cfg.layout();
    let part = Part {
        topic: "s".into(),
        key: None,
        dt: "2020-01-01".into(),
        hr: None,
    };
    let rel = "data/00000000000000000000000000000001-1-1-2-1.parquet";
    let row = Row {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
        seq: 0,
        event_time_us: 1,
        accept_ms: 2,
        key: vec![],
        payload: vec![],
        cols: vec![],
        messages: vec![],
    };
    let data = write_rows(&[row], &cfg.columns, 1)?;
    x.put_object(
        &Exporter::<NoExt>::at(&x.prefix, rel)?,
        data.clone().into(),
        PutMode::Create,
    )
    .await?;
    let file = IceFile {
        rel: rel.into(),
        uri: format!("{url}/{rel}"),
        part: part.clone(),
        size: data.len() as u64,
        rows: 1,
        max_accept_ms: 2,
        max_epoch: 1,
        min_epoch: 1,
    };
    let live = entry_value(1, Some(1), Some(1), Some(1), &file, &layout);
    let dead = entry_value(2, Some(1), Some(1), Some(1), &file, &layout);
    let mbytes = write_manifest_bytes(&avro_schema, &schema, &parts, &[live, dead])?;
    let mrel = "metadata/manifest.avro";
    x.put_object(
        &Exporter::<NoExt>::at(&x.prefix, mrel)?,
        Bytes::from(mbytes.clone()),
        PutMode::Create,
    )
    .await?;
    let record = ManifestFileAvro {
        manifest_path: format!("{url}/{mrel}"),
        manifest_length: mbytes.len() as i64,
        partition_spec_id: 0,
        content: 0,
        sequence_number: 1,
        min_sequence_number: 1,
        added_snapshot_id: 1,
        added_files_count: 1,
        existing_files_count: 0,
        deleted_files_count: 1,
        added_rows_count: 1,
        existing_rows_count: 0,
        deleted_rows_count: 0,
        partitions: Some(partition_summary(&[&file], &layout)),
        key_metadata: None,
    };
    let list = write_manifest_list_bytes(1, None, 1, &[record])?;
    let lrel = "metadata/list.avro";
    x.put_object(
        &Exporter::<NoExt>::at(&x.prefix, lrel)?,
        Bytes::from(list),
        PutMode::Create,
    )
    .await?;
    let mut meta = new_metadata(&cfg, &url, 1)?;
    meta.last_sequence_number = 1;
    meta.current_snapshot_id = Some(1);
    meta.snapshots.push(SnapshotJson {
        snapshot_id: 1,
        parent_snapshot_id: None,
        sequence_number: 1,
        timestamp_ms: 1,
        manifest_list: format!("{url}/{lrel}"),
        summary: SummaryJson {
            operation: "append".into(),
            extra: BTreeMap::from([("leader0.watermarks".to_string(), "{}".to_string())]),
        },
        schema_id: Some(0),
    });
    for (v, m) in [(0u64, new_metadata(&cfg, &url, 1)?), (1, meta)] {
        let rel = format!("metadata/v{v}.metadata.json");
        x.put_object(
            &Exporter::<NoExt>::at(&x.prefix, &rel)?,
            serde_json::to_vec(&m)?.into(),
            PutMode::Create,
        )
        .await?;
    }
    let loaded = x
        .iceberg_load(&x.prefix, &url, &cfg)
        .await?
        .expect("table loads");
    assert_eq!(
        loaded.files.keys().map(String::as_str).collect::<Vec<_>>(),
        [rel]
    );
    let rows = scan_iceberg(&url).await?;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0.topic, "s");
    assert_eq!(live_files_iceberg(&url).await?, [rel.to_string()]);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn commit_merge_and_rebuild_cover_noop_faults_and_skips() -> Result<()> {
    let data = tempfile::tempdir()?;
    let url = "memory:///table";
    let (ex, store, cfg) = script_exporter(
        url,
        serde_json::json!({"dedup_window_ms": 10, "compact_files": 2}),
    )?;
    let mut nc = NodeConfig::single(0, "a", data.path().into(), "tok".into());
    nc.export = Some(cfg.clone());
    nc.streams.insert(
        "s".into(),
        StreamConfig {
            export: true,
            ..Default::default()
        },
    );
    let node = LocalNode::open(nc).await?;
    let t0 = ex.iceberg_ensure_table(&ex.prefix, url, 1).await?;
    let mut st = State::<NoExt> {
        prefix: ex.prefix.clone(),
        url: url.to_string(),
        ice: Some(t0.clone()),
        ..Default::default()
    };
    // A no-op commit returns false (no new metadata version).
    assert!(
        !ex.iceberg_commit_files(&mut st, vec![], vec![], &[], 1, true)
            .await?
    );
    // Rows past remote retention are all dropped in commit, which then no-ops.
    let part = Part {
        topic: "s".into(),
        key: None,
        dt: "2020-01-01".into(),
        hr: None,
    };
    let row = Row {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
        seq: 0,
        event_time_us: 1,
        accept_ms: 100,
        key: vec![],
        payload: vec![],
        cols: vec![],
        messages: vec![],
    };
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    assert!(
        node.append(1, Batch::encode(&log, 0, &[(1, b"e")])?)
            .await
            .is_success()
    );
    let floor = node.delete_stream("s").await?;
    assert!(floor > 0);
    let mut dead = row.clone();
    dead.epoch = 0;
    st.rows.insert(part.clone(), vec![dead]);
    ex.commit_iceberg(&node, &mut st, vec![], 1000).await?;
    // A picked file that is not in the table is skipped.
    ex.merge_iceberg(&node, &mut st, vec!["data/gone.parquet".into()], 1000)
        .await?;
    // Build a real live data file in the scripted store.
    let rel = "data/00000000000000000000000000000001-1-1-100-1.parquet";
    let data = write_rows(&[row], &cfg.columns, 1)?;
    ex.put_object(
        &Exporter::<NoExt>::at(&ex.prefix, rel)?,
        Bytes::from(data.clone()),
        PutMode::Create,
    )
    .await?;
    let file = IceFile {
        rel: rel.into(),
        uri: format!("{url}/{rel}"),
        part: part.clone(),
        size: data.len() as u64,
        rows: 1,
        max_accept_ms: 100,
        max_epoch: 1,
        min_epoch: 1,
    };
    let mut files = BTreeMap::new();
    files.insert(rel.to_string(), file.clone());
    let tbl = IceTable {
        location: url.to_string(),
        version: 1,
        last_seq: 1,
        metadata: new_metadata(&cfg, url, 1)?,
        manifests: vec![],
        files,
        watermarks: BTreeMap::new(),
        removed: BTreeMap::new(),
    };
    // An overtaken merge reads its rows and then drops the merge.
    st.ice = Some(tbl.clone());
    ex.faults.lock().overtaken = 1;
    ex.merge_iceberg(&node, &mut st, vec![rel.to_string()], 50)
        .await?;
    // A purge with no loaded table returns at once.
    let mut empty = State::<NoExt>::default();
    ex.purge_iceberg(&mut empty, 0).await?;
    // A metadata commit error other than a race is returned.
    let mut cst = State::<NoExt> {
        prefix: ex.prefix.clone(),
        url: url.to_string(),
        ice: Some(t0),
        ..Default::default()
    };
    store.put_fault(".metadata.json", Fault::Fail);
    let e = ex
        .iceberg_commit_files(&mut cst, vec![file], vec![], &[], 200, true)
        .await
        .unwrap_err();
    assert!(format!("{e:#}").contains("fault"), "{e:#}");
    Ok(())
}
