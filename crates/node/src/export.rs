//! The derived Parquet + Delta Log export (E1; the Export model,
//! crates/models/src/export.rs): a node alone writes the events of each export class
//! (`StreamConfig::export`) to an object store as Parquet files, Hive-partitioned by topic and
//! event time, and commits them in a Delta log of its own that DuckDB (`delta_scan`), DataFusion,
//! Spark or Trino read with no Leader0 decoder. It reads the node's log behind what is durable,
//! and `PCAP` (`Uploader::read_cold`) where a tier class's log left the disk first; it never
//! gates local trim, never serves a cursor read, and changes nothing of `tier.rs`.
//!
//! The table, at the store's `<prefix>`: `_delta_log/<version>.json` (protocol, metaData, add,
//! remove, txn: nothing else is written) and the files
//! `topic=<stream>/dt=<YYYY-MM-DD>/[hr=<HH>/]<min_ts>-<max_ts>-<node>-<version>_<n>.parquet`,
//! each written once. Each writer log's watermark is a `txn` (`appId`
//! `leader0:<stream>:<writer>:<epoch>`, `version` the sequence it is exported to), in the same
//! version as the files that take it there.
//!
//! The model's rules, and the code each is:
//!
//!   durable       `Exporter::read_log`: only below `Wal::sync`'s LSN
//!   window        `Seen::admit`: an id exported within the window, by accept time, is skipped
//!   rebuild       `Exporter::rebuild`, `fill` (`ids`): a restarted exporter holds the ids it exported
//!                 first, from the node's own disk: no file of the table is read for them
//!   deletes       `Exporter::follow`: a file of a deleted stream's logs is removed
//!   drop_deleted  `Exporter::flush`: no row of a log its stream is deleted below is written
//!   expire        `Exporter::follow` (`max_accept_ms` past `remote_retention_ms`), `flush`
//!   file_level    `Exporter::follow`: a file goes once its newest row expires, whole
//!   atomic        `Exporter::commit`: a version holds the files and the watermarks they reach
//!   create        `Exporter::commit`: `PutMode::Create`; refused, the table is read again
//!   read_cold     `Exporter::read_log`: a tier class's trimmed sequences from `PCAP`
//!   count_skipped `Exporter::read_log`: a `tier: false` class's, counted (`skipped`)
//!
//! E2 (the `ExportParts` model): a key (`export.key`) partitions a topic's files by a value of
//! each event, and promoted columns (`export.columns`) follow the envelope:
//!
//!   cap, overflow `Exporter::hold`: `max_open_partitions` a commit, the rest to `_other`
//!   reserve       `key_value`: a value that starts with `_` gets one more, so none is `_other`

mod bounds;
pub mod compactor;
pub use bounds::split_by;
mod delta;
mod iceberg;
pub mod ids;
#[cfg(feature = "fuzz")]
#[doc(hidden)]
pub mod fuzz {
    pub use super::iceberg::fuzz::{
        manifest as iceberg_manifest, manifest_list as iceberg_manifest_list,
        metadata as iceberg_metadata,
    };
}
pub use iceberg::{live_files_iceberg, scan_iceberg};

use crate::addon::Addon;
use crate::node::LocalNode;
use crate::obj::Bucket;
use crate::proto::{Batch, LogId};
use anyhow::{Context, Result, bail, ensure};
use bytes::Bytes;
use object_store::path::Path;
use object_store::{ObjectStore, PutMode};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Duration;

/// Where and how a node exports its export classes (`NodeConfig::export`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExportConfig {
    /// `s3://bucket/prefix`, or `file:///dir` (a directory of one writer process): the table's
    /// root.
    pub url: String,
    /// What kind of table the export writes: a Delta log (the default) or an Apache Iceberg
    /// table. Fixed for a table: a node refuses a table of another format or a
    /// format-specific setting it cannot honor.
    #[serde(default)]
    pub format: ExportFormat,
    /// The store's options by `object_store`'s names, over the `AWS_*` variables.
    #[serde(default)]
    pub options: BTreeMap<String, String>,
    /// What one call to the store may take, its retries included.
    #[serde(default = "timeout_ms")]
    pub timeout_ms: u64,
    /// How often a pass runs.
    #[serde(default = "interval_ms")]
    pub interval_ms: u64,
    /// What is read is written once it holds this many bytes of events...
    #[serde(default = "target_file_bytes")]
    pub target_file_bytes: u64,
    /// ... or once its oldest has waited this long (ms).
    #[serde(default = "max_delay_ms")]
    pub max_delay_ms: u64,
    /// Partition by hour too (`hr=<HH>` under `dt=`). Fixed for a table: a node refuses a table
    /// made the other way.
    #[serde(default)]
    pub hour: bool,
    /// The dedup window the export skips a copy of an id within, by accept time, as the
    /// consumers' is. None: the node's `dedup_window_ms`; both none, nothing is skipped, and of
    /// a compacted stream nothing ever.
    #[serde(default)]
    pub dedup_window_ms: Option<u64>,
    /// A file removed (a deleted stream's, or expired) is deleted from the store this long after:
    /// a reader of the version before still finds it.
    #[serde(default = "compact_grace_ms")]
    pub compact_grace_ms: u64,
    /// A partition key under the topic (`topic=<stream>/<name>=<value>/dt=...`): a value taken
    /// from each event, as it is or as one of `hash` buckets. Fixed for a table.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<KeyConfig>,
    /// Typed columns after the envelope, each a value taken from each event (null where it has
    /// none). Fixed for a table.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub columns: Vec<Column>,
    /// At most this many key partitions a commit opens (every topic's and day's together, null's
    /// too); an event whose value would open another goes to its topic's and day's `_other`.
    #[serde(default = "max_open_partitions")]
    pub max_open_partitions: usize,
    /// What the table holds: each event as it is (the envelope), or a kind a build adds
    /// (`Ext`), whose partitions and columns are then fixed (`preset`).
    #[serde(default)]
    pub kind: ExportKind,
    /// A partition's files under `target_file_bytes` are merged into one (up to
    /// `target_file_bytes`) once it holds this many (0: never).
    #[serde(default = "compact_files")]
    pub compact_files: usize,
    /// A Parquet checkpoint of the Delta log every this many commits, and `_last_checkpoint`
    /// naming it, so a reader's start reads one file and the commits since (0: none).
    #[serde(default = "checkpoint_interval")]
    pub checkpoint_interval: u64,
}

/// The table format an export writes (`ExportConfig::format`): `delta` (the default) or
/// `iceberg`. A table's format is fixed: a node refuses a table of another one.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub enum ExportFormat {
    /// Parquet files committed in a Delta log: snapshots, deletes, retention, compaction and
    /// checkpoints. The default, and the format existing tables use.
    #[default]
    Delta,
    /// An Apache Iceberg v2 table: metadata JSON, Avro manifests and a manifest list, read by
    /// DuckDB `iceberg_scan`, Spark, Trino and the Iceberg Rust reader.
    Iceberg,
}

impl ExportFormat {
    pub fn name(self) -> &'static str {
        match self {
            ExportFormat::Delta => "delta",
            ExportFormat::Iceberg => "iceberg",
        }
    }
}

impl TryFrom<String> for ExportFormat {
    type Error = String;

    fn try_from(s: String) -> Result<Self, String> {
        match s.as_str() {
            "delta" => Ok(ExportFormat::Delta),
            "iceberg" => Ok(ExportFormat::Iceberg),
            "parquet" => Err(
                "export.format \"parquet\" is not supported: it was measured and \
                dropped (docs/EXPORT-FORMATS.md); use \"delta\" or \"iceberg\""
                    .into(),
            ),
            other => Err(format!(
                "export.format {other:?} is unknown: use \"delta\" or \"iceberg\""
            )),
        }
    }
}

impl From<ExportFormat> for String {
    fn from(f: ExportFormat) -> String {
        f.name().into()
    }
}

/// What an export's table holds.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExportKind {
    #[default]
    Envelope,
    /// A kind a build adds (`Ext`), by its name; a node without it refuses it by name.
    #[serde(untagged)]
    Named(String),
}

/// What a build adds to the export, the type an `Exporter` is of (Core's: `NoExt`): a kind of
/// table (`ExportKind::Named`), which may keep tables of its own beside the export's (its
/// `Scope`, a scope's `State::side`), its sources (`Source::Named`) and list columns
/// (`Kind::List`), and the events it stores encoded, read back as they were sent (`decode`).
/// Associated functions, no `dyn`: a build's are called as Core's own. Each is called only
/// where its kind, source or column is configured, but `decode` (a batch) and `resume` (a read
/// of a log), of any export.
pub trait Ext: Default + Send + Sync + 'static {
    /// A scope's state of the build's.
    type Scope: Default + Send + Sync;
    /// Fixes `cfg`, of kind `kind`, to the table it makes (its partitions and columns), or
    /// refuses it.
    fn preset(cfg: &mut ExportConfig, kind: &str) -> Result<()>;
    /// Refuses a table of the kind an older build made, by what it is (before `fits`).
    fn fits(cfg: &ExportConfig, table: &Table) -> Result<()>;
    /// `Source::Named`'s value in a payload read as JSON.
    fn take(name: &str, doc: &serde_json::Value) -> Option<serde_json::Value>;
    /// `Kind::List`'s elements of a value.
    fn list(v: &serde_json::Value) -> Vec<String>;
    /// A row of the kind, its columns taken, before its partition: what else it holds.
    fn split(cfg: &ExportConfig, r: &mut Row, doc: Option<&serde_json::Value>);
    /// A file's rows of the kind, in the order it writes them.
    fn sort(cfg: &ExportConfig, rows: &mut [Row]);
    /// A scope's export table under `base` (a named kind's).
    fn table(cfg: &ExportConfig, base: Path) -> Path;
    /// Batch `b`'s events at or past `at`, decoded, where they are stored encoded (as they
    /// say, or its stream's `class` does); None: they are not. It stops at the event that
    /// takes it to `room` bytes decoded (a batch may decode to any size). `Some(seq)` beside
    /// them: the log is read again from `seq`, and the rest of the batch is not read.
    fn decode(
        side: &mut Self::Scope,
        b: &Batch,
        at: u64,
        class: &crate::node::StreamConfig,
        room: usize,
    ) -> Option<(Vec<crate::proto::Event>, Option<u64>)>;
    /// Where a log read decoded commits: never inside an event.
    fn resume(side: &Self::Scope, log: &LogId) -> Option<u64>;
    /// The kind's step before a scope's table is read (a pass's first, or after a failed one).
    fn open(x: &Exporter<Self>, st: &mut State<Self>) -> impl Future<Output = Result<()>> + Send;
    /// The kind's step before the files of `parts` are put, the export's removes `removes`.
    fn commit<A: Addon>(
        x: &Exporter<Self>,
        node: &LocalNode<A>,
        st: &mut State<Self>,
        parts: &[(Part, Vec<Row>)],
        removes: &[String],
        now: u64,
    ) -> impl Future<Output = Result<()>> + Send;
    /// The kind's step once those files are put, before their commit.
    fn put(x: &Exporter<Self>, st: &mut State<Self>) -> impl Future<Output = Result<()>> + Send;
    /// Whether the kind's own tables have files to remove: a commit then is due.
    fn due<A: Addon>(x: &Exporter<Self>, node: &LocalNode<A>, st: &State<Self>, now: u64) -> bool;
    /// The kind's step at a pass's end (its own tables compacted and purged).
    fn tidy<A: Addon>(
        x: &Exporter<Self>,
        node: &LocalNode<A>,
        st: &mut State<Self>,
        now: u64,
    ) -> impl Future<Output = Result<()>> + Send;
}

/// Core's export: no kind but the envelope (a named one is refused by name), nothing decoded.
#[derive(Default)]
pub struct NoExt;

impl Ext for NoExt {
    type Scope = ();
    fn preset(_: &mut ExportConfig, kind: &str) -> Result<()> {
        bail!("export.kind {kind:?} is {}", crate::addon::NOT_IN_BUILD)
    }
    fn fits(_: &ExportConfig, _: &Table) -> Result<()> {
        Ok(())
    }
    fn take(_: &str, _: &serde_json::Value) -> Option<serde_json::Value> {
        None
    }
    fn list(_: &serde_json::Value) -> Vec<String> {
        vec![]
    }
    fn split(_: &ExportConfig, _: &mut Row, _: Option<&serde_json::Value>) {}
    fn sort(_: &ExportConfig, _: &mut [Row]) {}
    fn table(_: &ExportConfig, base: Path) -> Path {
        base
    }
    #[inline]
    fn decode(
        _: &mut (),
        _: &Batch,
        _: u64,
        _: &crate::node::StreamConfig,
        _: usize,
    ) -> Option<(Vec<crate::proto::Event>, Option<u64>)> {
        None
    }
    #[inline]
    fn resume(_: &(), _: &LogId) -> Option<u64> {
        None
    }
    async fn open(_: &Exporter<Self>, _: &mut State<Self>) -> Result<()> {
        Ok(())
    }
    async fn commit<A: Addon>(
        _: &Exporter<Self>,
        _: &LocalNode<A>,
        _: &mut State<Self>,
        _: &[(Part, Vec<Row>)],
        _: &[String],
        _: u64,
    ) -> Result<()> {
        Ok(())
    }
    async fn put(_: &Exporter<Self>, _: &mut State<Self>) -> Result<()> {
        Ok(())
    }
    fn due<A: Addon>(_: &Exporter<Self>, _: &LocalNode<A>, _: &State<Self>, _: u64) -> bool {
        false
    }
    async fn tidy<A: Addon>(
        _: &Exporter<Self>,
        _: &LocalNode<A>,
        _: &mut State<Self>,
        _: u64,
    ) -> Result<()> {
        Ok(())
    }
}

/// Where a value comes from in an event.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Source {
    /// Its dedup key, as UTF-8 (none: no key).
    DedupKey,
    /// A JSON pointer (RFC 6901, `/a/b`) into its payload, a JSON document.
    Json(String),
    /// A value a build's kind takes (`Ext::take`), by its name: none without it.
    #[serde(skip)]
    Named(String),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KeyConfig {
    /// The partition column's name.
    pub name: String,
    pub from: Source,
    /// The value's bucket of this many (`Hash(N)`: `xxh3(value) % N`), not the value itself
    /// (`Identity`).
    #[serde(default)]
    pub hash: Option<u32>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Column {
    pub name: String,
    pub from: Source,
    #[serde(rename = "type")]
    pub kind: Kind,
}

/// A promoted column's type.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    String,
    Long,
    Double,
    /// A JSON object's members, each value as text (a string as it is, any other as its JSON,
    /// null as null): Parquet's `MAP<string, string>`.
    Map,
    /// A build's kind's list of strings (`Ext::list`): Parquet's `LIST<string>`.
    #[serde(skip)]
    List,
}

/// A promoted column's value.
#[derive(Clone, Debug, PartialEq)]
pub enum Val {
    Str(String),
    Long(i64),
    Double(f64),
    Map(Vec<(String, Option<String>)>),
    List(Vec<String>),
}

impl Val {
    /// Its value as a column of its kind holds it (`Kind::of` makes it of that kind).
    fn text(self) -> Option<parquet::data_type::ByteArray> {
        let Val::Str(s) = self else { return None };
        Some(s.into_bytes().into())
    }
    pub fn long(self) -> Option<i64> {
        let Val::Long(l) = self else { return None };
        Some(l)
    }
    fn double(self) -> Option<f64> {
        let Val::Double(d) = self else { return None };
        Some(d)
    }
}

impl Source {
    /// The value an event carries here (`doc`: its payload as JSON, if it is).
    pub fn take(&self, key: &[u8], doc: Option<&serde_json::Value>) -> Option<serde_json::Value> {
        let v = match self {
            Source::DedupKey if key.is_empty() => return None,
            Source::DedupKey => String::from_utf8_lossy(key).into_owned().into(),
            Source::Json(p) => doc?.pointer(p)?.clone(),
            Source::Named(_) => return None,
        };
        (!v.is_null()).then_some(v)
    }
}

/// A value as text: a string as it is, any other as its JSON.
fn text(v: &serde_json::Value) -> String {
    match v {
        serde_json::Value::String(s) => s.clone(),
        v => v.to_string(),
    }
}

impl Kind {
    fn of(self, v: &serde_json::Value) -> Option<Val> {
        let parsed = || text(v);
        match self {
            Kind::String => Some(Val::Str(text(v))),
            Kind::Long => v.as_i64().or_else(|| parsed().parse().ok()).map(Val::Long),
            Kind::Double => v
                .as_f64()
                .or_else(|| parsed().parse().ok())
                .map(Val::Double),
            Kind::Map => Some(Val::Map(
                (v.as_object()?.iter())
                    .map(|(k, v)| (k.clone(), (!v.is_null()).then(|| text(v))))
                    .collect(),
            )),
            Kind::List => None,
        }
    }

    /// Its type as Delta's schema says it.
    fn delta(self) -> serde_json::Value {
        match self {
            Kind::String => "string".into(),
            Kind::Long => "long".into(),
            Kind::Double => "double".into(),
            Kind::Map => serde_json::json!({
                "type": "map", "keyType": "string", "valueType": "string", "valueContainsNull": true,
            }),
            Kind::List => serde_json::json!({
                "type": "array", "elementType": "string", "containsNull": false,
            }),
        }
    }
}

/// A message of a conversation, as the messages table holds it: its hash (BLAKE3-128 of its
/// role and content), role, content, when it was first seen (ns) and its conversation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Message {
    pub hash: u128,
    /// Its `role` when a string (None: none, or one of another type, kept in `content`).
    pub role: Option<String>,
    pub content: String,
    pub first_seen_ns: i64,
    pub conversation_id: Option<String>,
}

/// The overflow's key value (`max_open_partitions`), and the directory of a null one (Hive's).
pub const OTHER: &str = "_other";
pub const NULL_DIR: &str = "__HIVE_DEFAULT_PARTITION__";

/// A key's value as its partition says it: one that starts with `_` gets one more, so none is
/// `_other` (the overflow's) and none is named as Hive's null (the Export model's `reserve`).
pub fn key_value(v: &str) -> String {
    match v.starts_with('_') {
        true => format!("_{v}"),
        false => v.to_string(),
    }
}

impl KeyConfig {
    /// The partition value of an event's key (None: it has none, Hive's null).
    fn value(&self, key: &[u8], doc: Option<&serde_json::Value>) -> Option<String> {
        // (an empty value is null: every engine reads an empty partition value so)
        let v = Some(text(&self.from.take(key, doc)?)).filter(|v| !v.is_empty())?;
        Some(match self.hash {
            Some(n) => (xxhash_rust::xxh3::xxh3_64(v.as_bytes()) % n.max(1) as u64).to_string(),
            None => key_value(&v),
        })
    }
}

/// The names a column of the table already has: the envelope's and the partitions'.
const NAMES: [&str; 11] = [
    "stream",
    "writer",
    "epoch",
    "seq",
    "event_time_us",
    "accept_ms",
    "key",
    "payload",
    "topic",
    "dt",
    "hr",
];

impl ExportConfig {
    /// The table this config makes: its partitions and its schema.
    pub fn layout(&self) -> Layout {
        Layout {
            key: self.key.as_ref().map(|k| k.name.clone()),
            hour: self.hour,
        }
    }

    /// The table a kind fixes (`Ext::preset`): a named kind's partitions and columns, or its
    /// refusal by name where this build has none.
    pub fn preset<X: Ext>(&mut self) -> Result<()> {
        if let ExportKind::Named(k) = &self.kind {
            X::preset(self, &k.clone())?;
        }
        Ok(())
    }

    /// Refuses names a column cannot take (a-z, 0-9 and `_`, not starting with a digit, not the
    /// envelope's or a partition's, each once), and a key of 0 buckets.
    pub fn check(&self) -> Result<()> {
        let names = (self.key.iter().map(|k| &k.name)).chain(self.columns.iter().map(|c| &c.name));
        let mut seen = std::collections::BTreeSet::new();
        for n in names {
            let ok = !n.is_empty()
                && n.bytes()
                    .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'_')
                && !n.as_bytes()[0].is_ascii_digit()
                && !NAMES.contains(&n.as_str());
            ensure!(
                ok && seen.insert(n),
                "export: a column named {n:?}: a-z, 0-9 and _, once, not one of {NAMES:?}"
            );
        }
        ensure!(
            self.key.as_ref().is_none_or(|k| k.hash != Some(0)),
            "export.key.hash: at least 1 bucket"
        );
        let from = (self.key.iter().map(|k| &k.from)).chain(self.columns.iter().map(|c| &c.from));
        for f in from {
            if let Source::Json(p) = f {
                ensure!(
                    p.is_empty() || p.starts_with('/'),
                    "export: {p:?} is no JSON pointer (/a/b)"
                );
            }
        }
        match self.format {
            ExportFormat::Delta => {}
            ExportFormat::Iceberg => {
                ensure!(
                    !matches!(self.kind, ExportKind::Named(_)),
                    "export.format iceberg does not take export.kind {:?}",
                    self.kind
                );
                ensure!(
                    self.columns
                        .iter()
                        .all(|c| !matches!(c.kind, Kind::Map | Kind::List)),
                    "export.format iceberg: map and list columns are not supported"
                );
            }
        }
        Ok(())
    }
}

fn timeout_ms() -> u64 {
    10_000
}
fn interval_ms() -> u64 {
    5_000
}
fn target_file_bytes() -> u64 {
    128 << 20
}
fn max_delay_ms() -> u64 {
    300_000
}
fn compact_grace_ms() -> u64 {
    60_000
}
fn max_open_partitions() -> usize {
    1024
}
fn compact_files() -> usize {
    10
}
fn checkpoint_interval() -> u64 {
    10
}

/// The characters a partition value keeps as they are; any other byte is `%XX` (Hive's).
fn plain(c: u8) -> bool {
    c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_' | b'.')
}

/// A byte as a directory names it: itself if plain, else `%XX` (upper case), and its length.
fn escaped(c: u8) -> ([u8; 3], usize) {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    match plain(c) {
        true => ([c, 0, 0], 1),
        false => ([b'%', HEX[(c >> 4) as usize], HEX[(c & 15) as usize]], 3),
    }
}

/// The byte `b` starts with as `escaped` writes it, and its length, or why no byte's escape
/// starts it (a byte escaped needlessly, a lower-case or cut `%XX`, a byte no escape writes).
fn unescaped(b: &[u8]) -> Result<(u8, usize), &'static str> {
    let hex = |x: u8| match x {
        b'0'..=b'9' => Some(x - b'0'),
        b'A'..=b'F' => Some(x - b'A' + 10),
        _ => None,
    };
    match b {
        [b'%', h, l, ..] => {
            let v = hex(*h).zip(hex(*l)).ok_or("a bad escape")?;
            let v = v.0 << 4 | v.1;
            match plain(v) {
                true => Err("an escape of a plain byte"),
                false => Ok((v, 3)),
            }
        }
        [c, ..] if plain(*c) => Ok((*c, 1)),
        _ => Err("a byte no escape writes"),
    }
}

/// A partition value as its directory names it.
pub fn escape(v: &str) -> String {
    let mut out = String::with_capacity(v.len());
    for &c in v.as_bytes() {
        let (e, n) = escaped(c);
        out.extend(e[..n].iter().map(|&x| x as char));
    }
    out
}

/// A key partition's directory value (the sanitiser): its value escaped, or Hive's null.
/// Never with a `/` (its segment, `<name>=<this>`, is never `.` or `..` either), never
/// `_other` or Hive's null for a value (`key_value`), and one value one directory (`props`,
/// `proofs`).
pub fn key_dir(v: Option<&str>) -> String {
    v.map_or_else(|| NULL_DIR.to_string(), escape)
}

/// The partition value a directory names, or why it names none: what `escape` writes and
/// nothing else (a byte escaped needlessly, a lower-case or cut `%XX`, a byte no escape
/// writes, or not UTF-8).
pub fn unescape(s: &str) -> Result<String, &'static str> {
    let (b, mut out, mut i) = (s.as_bytes(), Vec::with_capacity(s.len()), 0);
    while i < b.len() {
        let (v, n) = unescaped(&b[i..])?;
        out.push(v);
        i += n;
    }
    String::from_utf8(out).map_err(|_| "not UTF-8")
}

/// The day (`YYYY-MM-DD`) and hour of `us` microseconds since the epoch, UTC.
pub fn day_hour(us: u64) -> (String, u8) {
    let secs = us / 1_000_000;
    let (days, hour) = ((secs / 86_400) as i64, (secs % 86_400 / 3600) as u8);
    // (civil from days: Howard Hinnant's algorithm)
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    (format!("{y:04}-{m:02}-{d:02}"), hour)
}

/// A table's partitions: `topic`, its key's column (if any), `dt`, `hr` (with `hour`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Layout {
    pub key: Option<String>,
    pub hour: bool,
}

impl Layout {
    /// Its partition columns, in order.
    pub fn columns(&self) -> Vec<String> {
        let mut c = vec!["topic".to_string()];
        c.extend(self.key.clone());
        c.push("dt".into());
        if self.hour {
            c.push("hr".into());
        }
        c
    }

    /// The layout of a table partitioned by `cols`, or why it is none this node writes.
    fn of_columns(cols: &[String]) -> Result<Layout> {
        let hour = cols.last().is_some_and(|c| c == "hr");
        let mid = &cols[..cols.len() - usize::from(hour)];
        let key = match mid {
            [t, d] if t == "topic" && d == "dt" => None,
            [t, k, d] if t == "topic" && d == "dt" && !NAMES.contains(&k.as_str()) => {
                Some(k.clone())
            }
            _ => bail!("a Delta table partitioned by {cols:?}, not as this node writes"),
        };
        Ok(Layout { key, hour })
    }
}

/// A file's partition: its topic, its key's value (with a key: Hive's null for none), its
/// day and hour (with `hour`).
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Part {
    pub topic: String,
    pub key: Option<(String, Option<String>)>,
    pub dt: String,
    pub hr: Option<u8>,
}

impl Part {
    /// Its directory under the table, as Hive names it.
    pub fn dir(&self) -> String {
        let mut d = format!("topic={}", escape(&self.topic));
        if let Some((name, v)) = &self.key {
            d.push_str(&format!("/{name}={}", key_dir(v.as_deref())));
        }
        d.push_str(&format!("/dt={}", escape(&self.dt)));
        if let Some(h) = self.hr {
            d.push_str(&format!("/hr={h:02}"));
        }
        d
    }

    /// A partition column's value for this part, by its column name.
    pub fn value(&self, name: &str) -> Option<String> {
        match name {
            "topic" => Some(self.topic.clone()),
            "dt" => Some(self.dt.clone()),
            "hr" => self.hr.map(|h| format!("{h:02}")),
            other => self
                .key
                .as_ref()
                .filter(|(n, _)| n == other)
                .and_then(|(_, v)| v.clone()),
        }
    }

    /// Its values, as a Delta `add` says them (null: Hive's null).
    pub fn values(&self) -> BTreeMap<String, Option<String>> {
        let mut v = BTreeMap::from([
            ("topic".to_string(), Some(self.topic.clone())),
            ("dt".to_string(), Some(self.dt.clone())),
        ]);
        if let Some((name, k)) = &self.key {
            v.insert(name.clone(), k.clone());
        }
        if let Some(h) = self.hr {
            v.insert("hr".into(), Some(format!("{h:02}")));
        }
        v
    }

    /// The partition of a file's path within the table (its URI, as an `add` says it), or why
    /// it names none.
    pub fn of_path(path: &str, layout: &Layout) -> Result<Part, &'static str> {
        // (an add's path is a URI: the directory's own `%` is `%25` in it, and no other
        // escape is written)
        let path = un_uri(path)?;
        let mut parts = path.split('/');
        let mut field = |name: &str| {
            let p = parts.next().ok_or("a path cut short")?;
            let v = p.strip_prefix(name).ok_or("a partition out of place")?;
            unescape(v.strip_prefix('=').ok_or("a partition out of place")?)
        };
        let topic = field("topic")?;
        let key = match &layout.key {
            Some(name) => {
                let v = field(name)?;
                let v = match v == NULL_DIR {
                    true => None,
                    false => Some(v),
                };
                let reserved = v
                    .as_deref()
                    .is_some_and(|v| v.starts_with('_') && v != OTHER && !v.starts_with("__"));
                if reserved {
                    return Err("a key value no partition writes");
                }
                Some((name.clone(), v))
            }
            None => None,
        };
        let dt = field("dt")?;
        let hr = match layout.hour {
            true => {
                let h = field("hr")?;
                let ok = h.len() == 2 && h.bytes().all(|c| c.is_ascii_digit());
                Some(
                    h.parse()
                        .ok()
                        .filter(|&h: &u8| ok && h < 24)
                        .ok_or("a bad hour")?,
                )
            }
            false => None,
        };
        let name = parts.next().ok_or("a path without a file")?;
        if parts.next().is_some() || !name.ends_with(".parquet") || !name.bytes().all(plain) {
            return Err("a path that names no file of a partition");
        }
        Ok(Part { topic, key, dt, hr })
    }
}

/// A path within the table as an `add` names it: Hadoop URI path encoding (delta-kernel's
/// `path_encoding`, RFC 2396 path characters; our Hive-escaped directories' `%` becomes `%25`).
pub fn uri(path: &str) -> String {
    delta::uri_encode_path(path).into_owned()
}

/// The path within the table an `add`'s URI names (`uri`'s), or why it names none.
pub fn un_uri(uri: &str) -> Result<String, &'static str> {
    let path = delta::uri_decode_path(uri).ok_or("an escape no add writes")?;
    if delta::uri_encode_path(&path) != uri {
        return Err("an escape no add writes");
    }
    Ok(path.into_owned())
}

/// The `appId` of a writer log's watermark (its `txn`): the stream's length first, so a `:`
/// in a name cuts no other log's.
pub fn app_id(log: &LogId) -> String {
    let (s, w, e) = (&log.stream, &log.writer, log.epoch);
    format!("leader0:{}:{s}:{w}:{e}", s.len())
}

/// Whether a JSON value carries data (not null, nor an object/array of absent fields).
fn json_present(v: &serde_json::Value) -> bool {
    match v {
        serde_json::Value::Null => false,
        serde_json::Value::Array(a) => a.iter().any(json_present),
        serde_json::Value::Object(o) => o.values().any(json_present),
        _ => true,
    }
}

fn json_object<'a>(
    v: &'a serde_json::Value,
    what: &str,
) -> Result<&'a serde_json::Map<String, serde_json::Value>> {
    v.as_object()
        .with_context(|| format!("{what} is not a JSON object"))
}

fn reject_fields(
    obj: &serde_json::Map<String, serde_json::Value>,
    what: &str,
    unsupported: &[&str],
) -> Result<()> {
    for (k, v) in obj {
        if json_present(v) && unsupported.contains(&k.as_str()) {
            bail!(
                "unsupported Delta {what} field {k:?}: this node writes and reads protocol (1, 2) tables"
            )
        }
    }
    Ok(())
}

fn validate_protocol(v: &serde_json::Value) -> Result<()> {
    let obj = json_object(v, "protocol")?;
    for k in obj.keys() {
        ensure!(
            matches!(
                k.as_str(),
                "minReaderVersion" | "minWriterVersion" | "readerFeatures" | "writerFeatures"
            ),
            "unsupported Delta protocol field {k:?}"
        );
    }
    for k in ["minReaderVersion", "minWriterVersion"] {
        ensure!(
            obj.get(k).is_some_and(serde_json::Value::is_u64),
            "a Delta protocol without numeric {k}"
        );
    }
    for k in ["readerFeatures", "writerFeatures"] {
        if let Some(v) = obj.get(k)
            && !v.is_null()
        {
            let f = v
                .as_array()
                .with_context(|| format!("protocol.{k} is not a list"))?;
            ensure!(
                f.is_empty(),
                "Delta protocol {k} are not supported by this node (protocol (1, 2) only)"
            );
        }
    }
    Ok(())
}

fn validate_metadata(v: &serde_json::Value) -> Result<()> {
    let obj = json_object(v, "metaData")?;
    for k in obj.keys() {
        ensure!(
            matches!(
                k.as_str(),
                "id" | "name"
                    | "description"
                    | "format"
                    | "schemaString"
                    | "partitionColumns"
                    | "configuration"
                    | "createdTime"
            ),
            "unsupported Delta metaData field {k:?}"
        );
    }
    let fmt = json_object(
        obj.get("format")
            .context("a Delta metaData without format")?,
        "metaData.format",
    )?;
    for k in fmt.keys() {
        ensure!(
            matches!(k.as_str(), "provider" | "options"),
            "unsupported Delta metaData.format field {k:?}"
        );
    }
    ensure!(
        fmt.get("provider").and_then(serde_json::Value::as_str) == Some("parquet"),
        "a Delta table whose format is not parquet"
    );
    if let Some(o) = fmt.get("options") {
        ensure!(
            !o.is_null(),
            "Delta metaData.format.options is not an object"
        );
        ensure!(
            json_object(o, "metaData.format.options")?.is_empty(),
            "Delta metaData.format options are not supported by this node"
        );
    }
    if let Some(c) = obj.get("configuration").filter(|v| !v.is_null()) {
        let c = json_object(c, "metaData.configuration")?;
        for (k, v) in c {
            let enabled =
                |x: Option<&str>| x.is_some_and(|s| s.eq_ignore_ascii_case("true") || s == "1");
            let bad = match k.as_str() {
                "delta.columnMapping.mode" => {
                    v.as_str().is_none_or(|s| !s.eq_ignore_ascii_case("none"))
                }
                // (`appendOnly` forbids the removes this node writes: deletes, retention,
                // compaction; legal under protocol (1, 2), so refused here by name)
                "delta.enableDeletionVectors" | "delta.enableRowTracking" | "delta.appendOnly" => {
                    enabled(v.as_str())
                }
                _ => k.starts_with("delta.feature."),
            };
            ensure!(
                !bad,
                "unsupported Delta table feature configuration {k}={v}: this node reads protocol (1, 2) tables without table features"
            );
        }
    }
    Ok(())
}

fn validate_add(v: &serde_json::Value) -> Result<()> {
    let obj = json_object(v, "add")?;
    const KNOWN: [&str; 13] = [
        "path",
        "partitionValues",
        "size",
        "modificationTime",
        "dataChange",
        "stats",
        "tags",
        "stats_parsed",
        "partitionValues_parsed",
        "deletionVector",
        "baseRowId",
        "defaultRowCommitVersion",
        "clusteringProvider",
    ];
    for k in obj.keys() {
        ensure!(
            KNOWN.contains(&k.as_str()),
            "unsupported Delta add field {k:?}: this node writes and reads protocol (1, 2) tables"
        );
    }
    reject_fields(
        obj,
        "add",
        &[
            "deletionVector",
            "baseRowId",
            "defaultRowCommitVersion",
            "clusteringProvider",
        ],
    )
}

fn validate_remove(v: &serde_json::Value) -> Result<()> {
    let obj = json_object(v, "remove")?;
    const KNOWN: [&str; 11] = [
        "path",
        "deletionTimestamp",
        "dataChange",
        "extendedFileMetadata",
        "partitionValues",
        "size",
        "stats",
        "tags",
        "deletionVector",
        "baseRowId",
        "defaultRowCommitVersion",
    ];
    for k in obj.keys() {
        ensure!(
            KNOWN.contains(&k.as_str()),
            "unsupported Delta remove field {k:?}: this node writes and reads protocol (1, 2) tables"
        );
    }
    reject_fields(
        obj,
        "remove",
        &["deletionVector", "baseRowId", "defaultRowCommitVersion"],
    )
}

fn validate_txn(v: &serde_json::Value) -> Result<()> {
    let obj = json_object(v, "txn")?;
    for k in obj.keys() {
        ensure!(
            matches!(k.as_str(), "appId" | "version" | "lastUpdated"),
            "unsupported Delta txn field {k:?}"
        );
    }
    Ok(())
}

fn validate_action_body(kind: &str, body: &serde_json::Value) -> Result<()> {
    ensure!(!body.is_null(), "an unsupported null Delta {kind} action");
    match kind {
        "protocol" => validate_protocol(body),
        "metaData" => validate_metadata(body),
        "add" => validate_add(body),
        "remove" => validate_remove(body),
        "txn" => validate_txn(body),
        "commitInfo" => Ok(()),
        other => bail!("an unsupported Delta action {other:?}"),
    }
}

/// Validates one commit line before serde decodes it: exactly one supported action, or an ignored
/// `commitInfo`; unsupported fields/features fail closed.
fn validate_commit_line(v: &serde_json::Value) -> Result<()> {
    let obj = json_object(v, "a commit's line")?;
    ensure!(!obj.is_empty(), "an empty commit line");
    for (k, body) in obj {
        ensure!(
            obj.len() == 1,
            "a commit line with more than one Delta action"
        );
        validate_action_body(k, body)?;
    }
    Ok(())
}

/// Validates one checkpoint Parquet row (columns for other actions are null) and returns its
/// action, or None for `commitInfo`.
fn checkpoint_action(row: &serde_json::Value) -> Result<Option<Action>> {
    let obj = json_object(row, "a checkpoint's row")?;
    let mut present = 0;
    let mut found = false;
    for (k, body) in obj {
        if !json_present(body) {
            continue;
        }
        present += 1;
        ensure!(
            present == 1,
            "a checkpoint row with more than one Delta action"
        );
        if k == "commitInfo" {
            continue;
        }
        validate_action_body(k, body)?;
        found = true;
    }
    if !found {
        return Ok(None);
    }
    let a: Action = serde_json::from_value(row.clone()).context("a checkpoint's action")?;
    Ok(Some(a))
}

/// One line of a Delta commit: one action (or, read, one this node does not write, ignored).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Action {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub protocol: Option<Protocol>,
    #[serde(default, rename = "metaData", skip_serializing_if = "Option::is_none")]
    pub meta: Option<Meta>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub add: Option<Add>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remove: Option<Remove>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub txn: Option<Txn>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Protocol {
    pub min_reader_version: u32,
    pub min_writer_version: u32,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Meta {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    pub format: Format,
    pub schema_string: String,
    pub partition_columns: Vec<String>,
    #[serde(default, deserialize_with = "null_as_default")]
    pub configuration: BTreeMap<String, String>,
    #[serde(
        default,
        deserialize_with = "delta_long_opt",
        skip_serializing_if = "Option::is_none"
    )]
    pub created_time: Option<u64>,
}

/// A field another Delta writer sets to `null` for "none" (serde's `default` covers an absent
/// field only).
fn null_as_default<'de, D, T>(d: D) -> Result<T, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Default + Deserialize<'de>,
{
    Ok(Option::<T>::deserialize(d)?.unwrap_or_default())
}

/// A number Delta types as long (a file's size and times, a txn's version, a table's
/// `createdTime`): one past
/// `i64::MAX` is refused, as a checkpoint could not hold it (code review of this change: it was
/// accepted, and the next checkpoint wrote it negative and was refused at every later start).
fn delta_long<'de, D: serde::Deserializer<'de>>(d: D) -> Result<u64, D::Error> {
    let v = u64::deserialize(d)?;
    match i64::try_from(v) {
        Ok(_) => Ok(v),
        Err(_) => Err(serde::de::Error::custom(format!(
            "{v} is past a Delta long"
        ))),
    }
}

/// `delta_long`, of a number that may be absent.
fn delta_long_opt<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<u64>, D::Error> {
    #[derive(Deserialize)]
    struct Long(#[serde(deserialize_with = "delta_long")] u64);
    Ok(Option::<Long>::deserialize(d)?.map(|Long(v)| v))
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Format {
    pub provider: String,
    #[serde(default)]
    pub options: BTreeMap<String, String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Add {
    pub path: String,
    pub partition_values: BTreeMap<String, Option<String>>,
    #[serde(deserialize_with = "delta_long")]
    pub size: u64,
    #[serde(deserialize_with = "delta_long")]
    pub modification_time: u64,
    pub data_change: bool,
    /// `maxAcceptMs` and `maxEpoch` of its rows: what retention and deletes go by.
    #[serde(default, deserialize_with = "null_as_default")]
    pub tags: BTreeMap<String, String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Remove {
    pub path: String,
    #[serde(deserialize_with = "delta_long")]
    pub deletion_timestamp: u64,
    pub data_change: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Txn {
    pub app_id: String,
    #[serde(deserialize_with = "delta_long")]
    pub version: u64,
    #[serde(
        default,
        deserialize_with = "delta_long_opt",
        skip_serializing_if = "Option::is_none"
    )]
    pub last_updated: Option<u64>,
}

/// A commit's bytes: an action a line.
pub fn encode(actions: &[Action]) -> Vec<u8> {
    let mut out = vec![];
    for a in actions {
        serde_json::to_writer(&mut out, a).expect("an action encodes");
        out.push(b'\n');
    }
    out
}

/// The envelope (an earlier change's v1 schema), by name and Delta type.
const ENVELOPE: [(&str, &str); 8] = [
    ("stream", "string"),
    ("writer", "string"),
    ("epoch", "long"),
    ("seq", "long"),
    ("event_time_us", "long"),
    ("accept_ms", "long"),
    ("key", "binary"),
    ("payload", "binary"),
];

impl ExportConfig {
    /// The table's schema, as Delta says it: the envelope, the promoted columns, then the
    /// partitions (strings).
    /// Refuses a table partitioned or typed otherwise than this export's: they are fixed.
    pub fn fits(&self, table: &Table) -> Result<()> {
        ensure!(
            table.layout == Some(self.layout())
                && table.schema.as_deref() == Some(&self.schema_string()),
            "the Delta table at {} is partitioned or typed otherwise than export's hour, key and \
             columns say: they are fixed for a table",
            self.url
        );
        Ok(())
    }

    pub fn schema_string(&self) -> String {
        let field = |name: &str, t: serde_json::Value| serde_json::json!({"name": name, "type": t, "nullable": true, "metadata": {}});
        let mut fields: Vec<serde_json::Value> = ENVELOPE
            .iter()
            .map(|(n, t)| field(n, (*t).into()))
            .collect();
        fields.extend(self.columns.iter().map(|c| field(&c.name, c.kind.delta())));
        fields.extend(
            self.layout()
                .columns()
                .iter()
                .map(|c| field(c, "string".into())),
        );
        serde_json::json!({"type": "struct", "fields": fields}).to_string()
    }
}

/// A live file of the table: what follows its partition, and its tags.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct File {
    pub topic: String,
    pub size: u64,
    pub max_accept_ms: u64,
    pub max_epoch: u64,
    /// Its rows' oldest epoch (0 where its `add` does not say).
    pub min_epoch: u64,
}

/// The table as its log says, replayed (`apply`, a commit at a time).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Table {
    /// The next version to commit.
    pub next: u64,
    /// Its partitions and schema, as its metaData says (None: none read yet).
    pub layout: Option<Layout>,
    pub schema: Option<String>,
    pub files: BTreeMap<String, File>,
    /// Files removed, and when: deleted from the store `compact_grace_ms` after.
    pub removed: BTreeMap<String, u64>,
    pub txns: HashMap<String, u64>,
    /// Its protocol and metaData as last committed: what a checkpoint says of it.
    pub protocol: Option<Protocol>,
    pub meta: Option<Meta>,
}

impl Table {
    /// Applies commit `bytes`, version `self.next`, or says why it is no commit this node
    /// reads: a line that is not a whole action, a first commit with no protocol, a protocol
    /// past (1, 2), a schema partitioned otherwise than its first, or an `add` whose path is not
    /// its partition's.
    pub fn apply(&mut self, bytes: &[u8]) -> Result<()> {
        let text = std::str::from_utf8(bytes).context("a commit not UTF-8")?;
        // (Delta Kernel and delta-rs may omit the final newline, and their commits carry
        // `commitInfo`; this node's never omit it, so one of its own without it was cut at a
        // line's end: refused below, not applied in part)
        let (body, whole) = match text.strip_suffix('\n') {
            Some(b) => (b, true),
            None => (text, false),
        };
        ensure!(!body.is_empty(), "a commit cut short");
        let mut info = false;
        let mut next = self.clone();
        let mut protocol = self.next > 0;
        for line in body.split('\n') {
            ensure!(!line.is_empty(), "a commit cut short");
            let raw: serde_json::Value = serde_json::from_str(line).context("a commit's line")?;
            validate_commit_line(&raw)?;
            info |= raw.get("commitInfo").is_some();
            // (from the line itself: a `Value` keeps the last of a key given twice, and the
            // action would go silently; the derive refuses the duplicate)
            let a: Action = serde_json::from_str(line).context("a commit's line")?;
            if a == Action::default() {
                // (commitInfo and other metadata-only actions this reader does not use)
                continue;
            }
            if let Some(p) = a.protocol {
                protocol = true;
                next.protocol = Some(p.clone());
                ensure!(
                    p.min_reader_version <= 1 && p.min_writer_version <= 2,
                    "a Delta table of protocol ({}, {}): this node writes (1, 2)",
                    p.min_reader_version,
                    p.min_writer_version
                );
            }
            if let Some(m) = a.meta {
                let layout = Layout::of_columns(&m.partition_columns)?;
                ensure!(
                    next.layout.as_ref().is_none_or(|l| *l == layout)
                        && next.schema.as_ref().is_none_or(|s| *s == m.schema_string),
                    "a Delta table whose partitions or schema changed"
                );
                (next.layout, next.schema) = (Some(layout), Some(m.schema_string.clone()));
                next.meta = Some(m);
            }
            if let Some(add) = a.add {
                let layout = next
                    .layout
                    .as_ref()
                    .context("an add before the table's metaData")?;
                let part = Part::of_path(&add.path, layout).map_err(anyhow::Error::msg)?;
                ensure!(
                    part.values() == add.partition_values,
                    "{}: not the partition its path says",
                    add.path
                );
                let tag = |k: &str| -> Result<u64> {
                    let v = add
                        .tags
                        .get(k)
                        .with_context(|| format!("{}: no {k}", add.path))?;
                    Ok(v.parse()?)
                };
                let file = File {
                    topic: part.topic,
                    size: add.size,
                    max_accept_ms: tag("maxAcceptMs")?,
                    max_epoch: tag("maxEpoch")?,
                    min_epoch: match add.tags.contains_key("minEpoch") {
                        true => tag("minEpoch")?,
                        false => 0,
                    },
                };
                next.removed.remove(&add.path);
                next.files.insert(add.path, file);
            }
            if let Some(r) = a.remove {
                next.files.remove(&r.path);
                next.removed.insert(r.path, r.deletion_timestamp);
            }
            if let Some(t) = a.txn {
                next.txns.insert(t.app_id, t.version);
            }
        }
        ensure!(
            next.layout.is_some(),
            "a Delta log whose first commit has no metaData"
        );
        ensure!(protocol, "a Delta table whose first commit has no protocol");
        ensure!(
            whole || info,
            "a commit cut short (no final newline and no commitInfo: not a Delta Kernel or \
             delta-rs commit)"
        );
        next.next = next
            .next
            .checked_add(1)
            .context("a Delta commit at the last version")?;
        *self = next;
        Ok(())
    }
}

/// The Delta checkpoint's Parquet schema: an action a row, the fields this node writes.
const CHECKPOINT: &str = "message spark_schema {
  OPTIONAL group txn { OPTIONAL BYTE_ARRAY appId (UTF8); OPTIONAL INT64 version; OPTIONAL INT64 lastUpdated; }
  OPTIONAL group add { OPTIONAL BYTE_ARRAY path (UTF8); OPTIONAL group partitionValues (MAP) { REPEATED group key_value { REQUIRED BYTE_ARRAY key (UTF8); OPTIONAL BYTE_ARRAY value (UTF8); } } OPTIONAL INT64 size; OPTIONAL INT64 modificationTime; OPTIONAL BOOLEAN dataChange; OPTIONAL group tags (MAP) { REPEATED group key_value { REQUIRED BYTE_ARRAY key (UTF8); OPTIONAL BYTE_ARRAY value (UTF8); } } }
  OPTIONAL group remove { OPTIONAL BYTE_ARRAY path (UTF8); OPTIONAL INT64 deletionTimestamp; OPTIONAL BOOLEAN dataChange; }
  OPTIONAL group metaData { OPTIONAL BYTE_ARRAY id (UTF8); OPTIONAL group format { OPTIONAL BYTE_ARRAY provider (UTF8); OPTIONAL group options (MAP) { REPEATED group key_value { REQUIRED BYTE_ARRAY key (UTF8); OPTIONAL BYTE_ARRAY value (UTF8); } } } OPTIONAL BYTE_ARRAY schemaString (UTF8); OPTIONAL group partitionColumns (LIST) { REPEATED group list { OPTIONAL BYTE_ARRAY element (UTF8); } } OPTIONAL group configuration (MAP) { REPEATED group key_value { REQUIRED BYTE_ARRAY key (UTF8); OPTIONAL BYTE_ARRAY value (UTF8); } } OPTIONAL INT64 createdTime; OPTIONAL BYTE_ARRAY name (UTF8); OPTIONAL BYTE_ARRAY description (UTF8); }
  OPTIONAL group protocol { OPTIONAL INT32 minReaderVersion; OPTIONAL INT32 minWriterVersion; }
}";

/// One leaf of a checkpoint's column: each row's value (or none) at its definition and
/// repetition levels.
#[derive(Default)]
struct Leaf {
    vals: Vec<Cell>,
    defs: Vec<i16>,
    reps: Vec<i16>,
}

enum Cell {
    Str(String),
    Long(i64),
    Int(i32),
    Bool(bool),
}

impl Leaf {
    /// A scalar `d` deep (its groups and itself optional), of an action present or not.
    fn scalar(&mut self, present: bool, v: Option<Cell>, d: i16) {
        let def = match (present, &v) {
            (false, _) => 0,
            (true, Some(_)) => d,
            (true, None) => d - 1,
        };
        self.vals.extend(v.filter(|_| present));
        self.defs.push(def);
        self.reps.push(0);
    }

    /// A collection's leaf `d` deep (the collection's own group): of an absent action, an
    /// empty collection, or each item repeated after the first; a map's key is required
    /// (`opt` false), a value or a list's element optional.
    fn items(&mut self, present: bool, items: Vec<Option<String>>, d: i16, opt: bool) {
        if !present || items.is_empty() {
            self.defs.push(if present { d } else { 0 });
            self.reps.push(0);
            return;
        }
        for (j, v) in items.into_iter().enumerate() {
            self.defs.push(d + 1 + i16::from(opt && v.is_some()));
            self.reps.push(i16::from(j > 0));
            self.vals.extend(v.map(Cell::Str));
        }
    }
}

/// A table as a Delta checkpoint (a Parquet file, an action a row: its protocol, metaData,
/// watermarks, live files and removed ones), each kind in its own order: one table, one file.
pub fn checkpoint(t: &Table) -> Result<Vec<u8>> {
    let actions = checkpoint_table_actions(t)?;
    checkpoint_actions(&actions)
}

fn checkpoint_table_actions(t: &Table) -> Result<Vec<Action>> {
    let mut actions = vec![
        Action {
            protocol: Some(t.protocol.clone().context("a table of no protocol")?),
            ..Default::default()
        },
        Action {
            meta: Some(t.meta.clone().context("a table of no metaData")?),
            ..Default::default()
        },
    ];
    let mut txns: Vec<_> = t.txns.iter().collect();
    txns.sort();
    actions.extend(txns.into_iter().map(|(a, &v)| Action {
        txn: Some(Txn {
            app_id: a.clone(),
            version: v,
            last_updated: None,
        }),
        ..Default::default()
    }));
    let layout = t.layout.as_ref().context("a table of no metaData")?;
    for (path, f) in &t.files {
        let part = Part::of_path(path, layout).map_err(anyhow::Error::msg)?;
        actions.push(Action {
            add: Some(Add {
                path: path.clone(),
                partition_values: part.values(),
                size: f.size,
                modification_time: 0,
                data_change: true,
                tags: BTreeMap::from([
                    ("maxAcceptMs".into(), f.max_accept_ms.to_string()),
                    ("maxEpoch".into(), f.max_epoch.to_string()),
                    ("minEpoch".into(), f.min_epoch.to_string()),
                ]),
            }),
            ..Default::default()
        });
    }
    actions.extend(t.removed.iter().map(|(path, &at)| Action {
        remove: Some(Remove {
            path: path.clone(),
            deletion_timestamp: at,
            data_change: false,
        }),
        ..Default::default()
    }));
    Ok(actions)
}

fn checkpoint_actions(actions: &[Action]) -> Result<Vec<u8>> {
    use parquet::data_type::{BoolType, ByteArray, ByteArrayType, Int32Type, Int64Type};
    use parquet::file::properties::WriterProperties;
    use parquet::file::writer::SerializedFileWriter;
    let schema = Arc::new(parquet::schema::parser::parse_message_type(CHECKPOINT)?);
    let mut leaf: Vec<Leaf> = (0..27).map(|_| Leaf::default()).collect();
    let s = |v: &str| Some(Cell::Str(v.to_string()));
    let l = |v: u64| Some(Cell::Long(v as i64));
    let keys = |m: &BTreeMap<String, Option<String>>| m.keys().cloned().map(Some).collect();
    let vals = |m: &BTreeMap<String, Option<String>>| m.values().cloned().collect();
    let some = |m: &BTreeMap<String, String>| -> BTreeMap<String, Option<String>> {
        m.iter()
            .map(|(k, v)| (k.clone(), Some(v.clone())))
            .collect()
    };
    for a in actions {
        let (tx, ad, r, m, p) = (&a.txn, &a.add, &a.remove, &a.meta, &a.protocol);
        let (t, ad_, r_, m_) = (tx.is_some(), ad.is_some(), r.is_some(), m.is_some());
        leaf[0].scalar(t, tx.as_ref().and_then(|x| s(&x.app_id)), 2);
        leaf[1].scalar(t, tx.as_ref().and_then(|x| l(x.version)), 2);
        leaf[2].scalar(t, tx.as_ref().and_then(|x| x.last_updated.and_then(l)), 2);
        leaf[3].scalar(ad_, ad.as_ref().and_then(|x| s(&x.path)), 2);
        let pv = ad
            .as_ref()
            .map(|x| x.partition_values.clone())
            .unwrap_or_default();
        leaf[4].items(ad_, keys(&pv), 2, false);
        leaf[5].items(ad_, vals(&pv), 2, true);
        leaf[6].scalar(ad_, ad.as_ref().and_then(|x| l(x.size)), 2);
        leaf[7].scalar(ad_, ad.as_ref().and_then(|x| l(x.modification_time)), 2);
        leaf[8].scalar(ad_, ad.as_ref().map(|x| Cell::Bool(x.data_change)), 2);
        let tags = ad.as_ref().map(|x| some(&x.tags)).unwrap_or_default();
        leaf[9].items(ad_, keys(&tags), 2, false);
        leaf[10].items(ad_, vals(&tags), 2, true);
        leaf[11].scalar(r_, r.as_ref().and_then(|x| s(&x.path)), 2);
        leaf[12].scalar(r_, r.as_ref().and_then(|x| l(x.deletion_timestamp)), 2);
        leaf[13].scalar(r_, r.as_ref().map(|x| Cell::Bool(x.data_change)), 2);
        leaf[14].scalar(m_, m.as_ref().and_then(|x| s(&x.id)), 2);
        leaf[15].scalar(m_, m.as_ref().and_then(|x| s(&x.format.provider)), 3);
        let opts = m
            .as_ref()
            .map(|x| some(&x.format.options))
            .unwrap_or_default();
        leaf[16].items(m_, keys(&opts), 3, false);
        leaf[17].items(m_, vals(&opts), 3, true);
        leaf[18].scalar(m_, m.as_ref().and_then(|x| s(&x.schema_string)), 2);
        let cols = m
            .as_ref()
            .map(|x| x.partition_columns.clone())
            .unwrap_or_default();
        leaf[19].items(m_, cols.into_iter().map(Some).collect(), 2, true);
        let conf = m
            .as_ref()
            .map(|x| some(&x.configuration))
            .unwrap_or_default();
        leaf[20].items(m_, keys(&conf), 2, false);
        leaf[21].items(m_, vals(&conf), 2, true);
        leaf[22].scalar(m_, m.as_ref().and_then(|x| x.created_time.and_then(l)), 2);
        leaf[23].scalar(
            m_,
            m.as_ref().and_then(|x| x.name.as_ref().and_then(|v| s(v))),
            2,
        );
        leaf[24].scalar(
            m_,
            m.as_ref()
                .and_then(|x| x.description.as_ref().and_then(|v| s(v))),
            2,
        );
        let pr = |f: fn(&Protocol) -> u32| p.as_ref().map(|x| Cell::Int(f(x) as i32));
        leaf[25].scalar(p.is_some(), pr(|x| x.min_reader_version), 2);
        leaf[26].scalar(p.is_some(), pr(|x| x.min_writer_version), 2);
    }
    let props = WriterProperties::builder().build();
    let mut w = SerializedFileWriter::new(vec![], schema, Arc::new(props))?;
    let mut g = w.next_row_group()?;
    let mut leaves = leaf.into_iter();
    while let Some(mut col) = g.next_column()? {
        let x = leaves
            .next()
            .context("a checkpoint leaf more than written")?;
        let (d, r) = (Some(&x.defs[..]), Some(&x.reps[..]));
        macro_rules! put {
            ($t:ty, $p:pat => $v:expr) => {{
                let of = |c| if let $p = c { Some($v) } else { None };
                let v: Vec<_> = x.vals.into_iter().filter_map(of).collect();
                col.typed::<$t>().write_batch(&v, d, r)?;
            }};
        }
        use parquet::column::writer::ColumnWriter as W;
        match col.untyped() {
            W::ByteArrayColumnWriter(_) => {
                put!(ByteArrayType, Cell::Str(v) => ByteArray::from(v.into_bytes()))
            }
            W::Int64ColumnWriter(_) => put!(Int64Type, Cell::Long(v) => v),
            W::Int32ColumnWriter(_) => put!(Int32Type, Cell::Int(v) => v),
            _ => put!(BoolType, Cell::Bool(v) => v),
        }
        col.close()?;
    }
    g.close()?;
    Ok(w.into_inner()?)
}

impl Table {
    /// The table a checkpoint of version `v` says (`checkpoint`), its actions applied as one
    /// commit (`apply`'s checks), next to commit `v + 1`; or why it is none.
    pub fn of_checkpoint(bytes: Bytes, v: u64) -> Result<Table> {
        let next = v
            .checked_add(1)
            .context("a Delta checkpoint at the last version")?;
        let mut actions = vec![];
        // (a row's rendering is the `parquet` crate's, and panics on a value out of chrono's
        // range: inside the reader's boundary)
        let json = |row: parquet::record::Row| parquet_step(|| row.to_json_value());
        for a in parquet_rows(bytes, |row| checkpoint_action(&json(row)?))? {
            actions.extend(a);
        }
        // Checkpoints are snapshots: rows may put adds before metaData/protocol (Kernel/delta-rs
        // write them that way). Put the table's layout and protocol first, preserving the data
        // actions' relative order.
        actions.sort_by_key(|a| u8::from(a.protocol.is_none() && a.meta.is_none()));
        let mut t = Table::default();
        t.apply(&encode(&actions))?;
        t.next = next;
        Ok(t)
    }
}

/// The `txn` that says the epoch `stream` is deleted below (`Exporter::unsaid`).
fn floor_id(stream: &str) -> String {
    format!("leader0-floor:{stream}")
}

/// The epoch `stream` is deleted below, as the table says (0: it says none).
fn floor_said(table: &Table, stream: &str) -> u64 {
    table.txns.get(&floor_id(stream)).copied().unwrap_or(0)
}

/// Whether `e`, of a read of a table's file, is the file's own (gone, longer than its table
/// says, damaged), which trying again does not mend, and not the store's.
pub fn unreadable(e: &anyhow::Error) -> bool {
    !e.chain().any(|c| c.is::<object_store::Error>())
}

/// A read of a table's file, or what the file itself is refused for; a store's failure fails.
pub fn of_the_file<T>(read: Result<T>) -> Result<Result<T>> {
    match read {
        Err(e) if !unreadable(&e) => Err(e),
        read => Ok(read),
    }
}

/// Whether a file holds rows of both sides of `floor`, by its oldest and newest epochs, and may
/// be written again (`Exporter::mixed`).
fn two_sided(
    min_epoch: u64,
    max_epoch: u64,
    floor: u64,
    path: &str,
    unread: &std::collections::HashSet<String>,
) -> bool {
    min_epoch < floor && floor <= max_epoch && !unread.contains(path)
}

/// The name of commit `v` under the table.
pub fn commit_path(prefix: &Path, v: u64) -> Path {
    prefix
        .clone()
        .join("_delta_log")
        .join(format!("{v:020}.json"))
}

/// The version a name in `_delta_log/` is the commit of (None: not a commit's).
pub fn version_of(name: &str) -> Option<u64> {
    match delta::parse_log_path(name)? {
        delta::LogFile::Commit(v) => Some(v),
        _ => None,
    }
}

/// One row: the envelope, then the promoted columns (`export.columns`, in order).
#[derive(Clone, Debug, PartialEq)]
pub struct Row {
    pub stream: String,
    pub writer: String,
    pub epoch: u64,
    pub seq: u64,
    pub event_time_us: u64,
    pub accept_ms: u64,
    pub key: Vec<u8>,
    pub payload: Vec<u8>,
    pub cols: Vec<Option<Val>>,
    /// The messages a build's kind takes out of it (`Ext::split`), for a table of its own:
    /// what waits counts them.
    pub messages: Vec<Message>,
}

/// The ids exported within the window, a stream's each by its accept times and the epochs of
/// the copies kept (the model's `window`; the consumers' `Seen`).
/// Limitation: one entry an accept time an id held, a scan of them all a pass (`sweep`); the
/// consumers' cap (`dedup_max_entries`) if a node exports more ids a window than memory holds
#[derive(Default)]
struct Seen {
    ids: HashMap<(String, u64), Vec<(u64, u64)>>,
}

impl Seen {
    /// Whether an event of `stream` (its log's `epoch`, the stream deleted below `floor`) with
    /// `key`, accepted at `at`, is new within `window`: then it is held. An id held from a log
    /// deleted since is no copy's (a delete forgets the stream's ids). Every accept time of an
    /// id is held, since a pass reads logs out of accept order (the ExportWindow model's
    /// `all_times`), and none is let go here (`at_end`).
    fn admit(
        &mut self,
        stream: &str,
        key: &[u8],
        (epoch, floor): (u64, u64),
        at: u64,
        w: u64,
    ) -> bool {
        let k = (stream.to_string(), crate::proto::id_digest(key));
        let held = self.ids.entry(k).or_default();
        if held.iter().any(|&(t, e)| e >= floor && t.abs_diff(at) < w) {
            return false;
        }
        held.push((at, epoch));
        true
    }

    /// Holds an id kept before, as it was (`Exporter::rebuild`).
    fn hold(&mut self, stream: &str, key: &[u8], epoch: u64, at: u64) {
        let k = (stream.to_string(), crate::proto::id_digest(key));
        self.ids.entry(k).or_default().push((at, epoch));
    }

    /// Lets go of the ids held from a window before `bound`, the start of a pass that read
    /// every log to what was durable then: whatever is read after it was accepted at or after
    /// it (the ExportWindow model's `at_end` and `from_start`).
    /// Limitation: an append stamped before the start whose WAL write is after `Wal::sync`'s is
    /// read with its accept time a little before it: a copy at the window's very edge
    fn sweep(&mut self, bound: u64, w: u64) {
        self.ids.retain(|_, held| {
            held.retain(|&(t, _)| t.saturating_add(w) > bound);
            !held.is_empty()
        });
    }
}

/// Counted since the node started.
#[derive(Default)]
pub struct Stats {
    pub rows: AtomicU64,
    pub files: AtomicU64,
    pub commits: AtomicU64,
    /// Sequences of a `tier: false` class that retention trimmed before the export read them.
    /// Limitation: a Delta log is held at `i64::MAX`, and what is trimmed at or past it is in
    /// the warning alone (`read_log`).
    pub skipped: AtomicU64,
    /// Keyed events skipped as a copy of an id exported within the window.
    pub late_copies: AtomicU64,
    pub removed: AtomicU64,
    pub failures: AtomicU64,
    /// Batches with no accept time on record, taken at their newest event's.
    pub untimed: AtomicU64,
    /// Compactions committed (a partition's small files merged into one).
    pub compactions: AtomicU64,
    pub checkpoints: AtomicU64,
}

/// A test's faults.
#[derive(Default)]
pub struct Faults {
    /// The next commit fails after its files are put: they are orphans.
    pub fail_commit: bool,
    /// The next compaction fails after its merged file is put: an orphan, its files live.
    pub fail_compact: bool,
    /// The next this many compactions find a delete came since they read their files
    /// (`Exporter::merge`).
    pub overtaken: u32,
}

/// What is read and not yet committed, and where each log stands.
#[derive(Default)]
pub struct State<X: Ext = NoExt> {
    /// The table's root (`Exporter::prefix_of` its scope).
    pub prefix: Path,
    /// The table's root as a URI (`ExportConfig::url` with the scope, for Iceberg).
    pub(crate) url: String,
    pub table: Option<Table>,
    /// The Iceberg table state (`ExportFormat::Iceberg`; None while not loaded).
    pub(crate) ice: Option<iceberg::IceTable>,
    /// Whether the format's table state has been loaded.
    pub(crate) loaded: bool,
    seen: Seen,
    /// The table's scope (`Exporter::route`), which the node keeps its ids under (`ids`).
    scope: String,
    /// How far the ids of each log (`app_id`) are held (`ids::Exporter::fill`).
    known: HashMap<String, u64>,
    /// The streams this pass does not read: they wait for the ids of their logs.
    waits: std::collections::BTreeSet<String>,
    /// Why the last pass left a stream's logs out (`Exporter::readable`).
    unread: Option<anyhow::Error>,
    /// The bound of the last sweep (`Seen::sweep`), and of the last whose pass is in the table.
    swept: u64,
    landed: u64,
    rows: BTreeMap<Part, Vec<Row>>,
    bytes: u64,
    /// When the oldest row waiting was read (ms).
    since: Option<u64>,
    /// The key partitions opened for the next commit (`max_open_partitions`).
    open: usize,
    /// Where each log read reads next, and its watermark once what is read commits.
    read: HashMap<LogId, (u64, u64)>,
    /// What the build keeps of the scope (`Ext::Scope`).
    pub side: X::Scope,
}

/// A cluster's answer of where a stream goes from this node (`Exporter::route`): its table's
/// scope, and whether its tenant is deleted (the table then emptied: `Exporter::floor`).
pub type Route = Box<dyn Fn(&str) -> Option<(String, bool)> + Send + Sync>;

pub struct Exporter<X: Ext = NoExt> {
    store: Arc<dyn ObjectStore>,
    prefix: Path,
    cfg: ExportConfig,
    deadline: Duration,
    pub interval: Duration,
    /// Each table's: a scope's (a tenant's, under `<url>/<tenant>`; the others', `_`, at
    /// `<url>` itself).
    pub state: tokio::sync::Mutex<BTreeMap<String, State<X>>>,
    /// Streams whose summaries did not read when it looked for what the node holds.
    looked: tokio::sync::Mutex<crate::store::Unread>,
    /// The node's upload limit (`obj::Uploads`, the object store's), which its PUTs wait for.
    pub uploads: Option<Arc<crate::obj::Uploads>>,
    /// The table a stream goes to from this node now, by scope (`_`: the root's), or None: a
    /// cluster's (`crates/cluster`) says a tenant's scope, and None where this node is not the
    /// stream's archiver, the first of its list with a fresh heartbeat (the ExportTakeover
    /// model's `lease`); unset (a node alone), every stream to the root table.
    pub route: std::sync::OnceLock<Route>,
    /// Whether the node's peers have filled its logs (a cluster's; unset, a node alone): until
    /// then a log shorter than the table's watermark may be one still to come (`fill`).
    pub filled: std::sync::OnceLock<Box<dyn Fn() -> bool + Send + Sync>>,
    /// Since when each stream waits for the ids of its logs (`fill`).
    waiting: parking_lot::Mutex<HashMap<String, std::time::Instant>>,
    /// The logs (`app_id`) whose ids are waited for no more, whatever pass fails after: when
    /// each was last looked at, and how long after it is again.
    lost: parking_lot::Mutex<HashMap<String, (std::time::Instant, std::time::Duration)>>,
    /// The streams with something to export that another node exports (`fill`).
    away: parking_lot::Mutex<std::collections::BTreeSet<String>>,
    /// A stream was deleted since the last pass, or none ran yet (`forget`).
    pub(crate) purge: std::sync::atomic::AtomicBool,
    /// Logs appended to since a pass read them.
    pub dirty: crate::tier::Dirty,
    pub stats: Stats,
    pub faults: parking_lot::Mutex<Faults>,
    /// What one compaction takes of its files' events in bytes (`bounds::MERGE_BYTES`; a
    /// test sets less).
    pub merge_bytes: AtomicU64,
    /// What one row may be charged (`bounds::MERGE_BYTES`; a test sets less): past it, no
    /// reader takes its file.
    row_bytes: AtomicU64,
    /// Files a compaction leaves as they are: it could not read them, or they are too big to
    /// merge (until the node restarts).
    set_aside: parking_lot::Mutex<std::collections::HashSet<String>>,
    /// The files with deleted rows left as they are: one does not read (`Exporter::mixed`).
    unread: parking_lot::Mutex<std::collections::HashSet<String>>,
}

impl<X: Ext> Bucket for Exporter<X> {
    fn store(&self) -> &Arc<dyn ObjectStore> {
        &self.store
    }

    async fn call<T: Send>(
        &self,
        _what: &str,
        f: impl Future<Output = object_store::Result<T>> + Send,
    ) -> object_store::Result<T> {
        crate::obj::bounded(&crate::obj::BACKGROUND, self.deadline, f).await
    }

    fn uploads(&self) -> Option<&crate::obj::Uploads> {
        self.uploads.as_deref()
    }
}

/// Who merges files, and what it knows of their stream (`Exporter::merge_by`).
struct By<'a> {
    /// Its name in the merged file's.
    id: String,
    /// The class's `remote_retention_ms`.
    keep: Option<u64>,
    /// The epoch the stream is deleted below, the table read as far as it is.
    floor: &'a (dyn Fn(&Table) -> u64 + Sync),
}

/// About what one read of a log asks for.
const READ_BYTES: usize = 8 << 20;

impl Exporter {
    /// Core's exporter (`NoExt`).
    pub fn open(cfg: &ExportConfig) -> Result<Exporter> {
        Self::open_as(cfg)
    }
}

impl<X: Ext> Exporter<X> {
    /// An exporter of build `X`'s.
    pub fn open_as(cfg: &ExportConfig) -> Result<Exporter<X>> {
        let mut cfg = cfg.clone();
        cfg.preset::<X>()?;
        cfg.check()?;
        let (store, prefix) = crate::obj::open_store(&cfg.url, &cfg.options)?;
        Ok(Exporter {
            store,
            prefix,
            deadline: Duration::from_millis(cfg.timeout_ms),
            interval: Duration::from_millis(cfg.interval_ms.max(1)),
            cfg: cfg.clone(),
            state: Default::default(),
            looked: Default::default(),
            uploads: None,
            route: Default::default(),
            filled: Default::default(),
            waiting: Default::default(),
            away: Default::default(),
            lost: Default::default(),
            purge: std::sync::atomic::AtomicBool::new(true),
            dirty: Default::default(),
            stats: Default::default(),
            faults: Default::default(),
            merge_bytes: bounds::MERGE_BYTES.into(),
            row_bytes: bounds::MERGE_BYTES.into(),
            set_aside: Default::default(),
            unread: Default::default(),
        })
    }

    /// One pass (the Export model's Read, Put, Send): the table read first if it is not yet
    /// (`open`, `rebuild`), what the export classes' logs hold durable past where each stands,
    /// and, once enough waits or a file is to be removed, a commit (`commit`). `now`: ms.
    /// A pass that fails forgets what it read (the model's Crash, of the exporter alone): the
    /// next reads the table and the logs again from its watermarks. It is counted.
    pub async fn pass<A: Addon>(&self, node: &LocalNode<A>, now: u64) -> Result<()> {
        let r = self.pass_all(node, now).await;
        if r.is_err() {
            self.stats.failures.fetch_add(1, Relaxed);
        }
        r
    }

    /// Its config, as `preset` fixed it.
    pub fn cfg(&self) -> &ExportConfig {
        &self.cfg
    }

    /// The table's root (`url`'s path).
    pub fn prefix(&self) -> &Path {
        &self.prefix
    }

    async fn pass_all<A: Addon>(&self, node: &LocalNode<A>, now: u64) -> Result<()> {
        let mut states = self.state.lock().await;
        self.forget(node).await?;
        // (a table not loaded (the node's start, a failed pass): every export log the node
        // holds is noted, so what was read and lost, and the tail of a stream it takes over
        // later, is read from the table's watermark: the ExportShared model's `note_held`)
        // (a stream that does not read is the pass's error once the others' tables are done)
        let (mut unread, mut failed) = (self.looked.lock().await, None);
        if states.is_empty() || states.values().any(|s| !s.loaded) || unread.due() {
            let (held, e) = unread.look(&node.store);
            failed = e.map(anyhow::Error::from);
            for f in held {
                if node.class(&f.log.stream).is_some_and(|c| c.1.export) {
                    self.dirty.note(&f.log);
                }
            }
        }
        let noted = self.dirty.noted();
        let synced = node.wal.sync().await?;
        let mut logs: std::collections::BTreeSet<LogId> = noted.1.keys().cloned().collect();
        logs.extend(states.values().flat_map(|s| s.read.keys().cloned()));
        let mut scopes: BTreeMap<String, std::collections::BTreeSet<LogId>> = (states.keys())
            .map(|k| (k.clone(), Default::default()))
            .collect();
        // (a node alone's one table, made at its first pass; a cluster's, once a stream goes
        // to each)
        if states.is_empty() && self.route.get().is_none() {
            scopes.insert("_".into(), Default::default());
        }
        let mut done = std::collections::BTreeSet::new();
        for log in logs {
            match self.scope(node, &log) {
                Some(scope) => _ = scopes.entry(scope).or_default().insert(log),
                // (an export class's log of a stream another node exports waits noted, read
                // once this node does: a takeover, the ExportShared model's `keep_noted`)
                None if node.class(&log.stream).is_some_and(|c| c.1.export) => {
                    _ = self.away.lock().insert(log.stream);
                }
                None => _ = done.insert(log),
            }
        }
        for (scope, mut logs) in scopes {
            let st = (states.entry(scope.clone())).or_insert_with(|| self.state_of(&scope));
            match (self.pass_inner(node, now, st, &mut logs, synced)).await {
                Ok(()) => {
                    done.extend(logs);
                    failed = failed.or(st.unread.take());
                }
                // (its logs wait, the lag of their table growing)
                Err(e) => {
                    *st = self.state_of(&scope);
                    failed.get_or_insert(e);
                }
            }
        }
        self.dirty.settle(&done, &noted);
        failed.map_or(Ok(()), Err)
    }

    /// The table this node reads `log` for now: an export class's, of a stream it exports.
    fn scope<A: Addon>(&self, node: &LocalNode<A>, log: &LogId) -> Option<String> {
        node.class(&log.stream).filter(|c| c.1.export)?;
        match self.route.get() {
            Some(route) => route(&log.stream).map(|r| r.0),
            None => Some("_".into()),
        }
    }

    /// The epoch `stream` is deleted below: the node's delete floor, or every epoch where its
    /// tenant is deleted (`Route`'s answer), so its table is emptied and nothing more of it is
    /// written (the model's `deletes`: a tenant delete is its every stream's floor).
    pub fn floor<A: Addon>(&self, node: &LocalNode<A>, stream: &str) -> u64 {
        let gone = (self.route.get()).is_some_and(|r| r(stream).is_some_and(|r| r.1));
        if gone {
            u64::MAX
        } else {
            node.store.floor(stream)
        }
    }

    /// A scope's table: a node alone's at `<url>`; a cluster's each under it, a tenant's at
    /// `<url>/<tenant>` and the others' at `<url>/_`, none inside another.
    fn prefix_of(&self, scope: &str) -> Path {
        match self.route.get() {
            None => self.prefix.clone(),
            Some(_) => self.prefix.clone().join(scope),
        }
    }

    /// Whether the table is of a build's kind (`Ext`), which its hooks then take part in.
    fn named(&self) -> bool {
        matches!(self.cfg.kind, ExportKind::Named(_))
    }

    fn url_of(&self, scope: &str) -> String {
        let base = self.cfg.url.trim_end_matches('/');
        match self.route.get() {
            None => base.to_string(),
            Some(_) => format!("{base}/{scope}"),
        }
    }

    /// A scope's state before its tables are read: where they are.
    fn state_of(&self, scope: &str) -> State<X> {
        let base = self.prefix_of(scope);
        State {
            prefix: match self.named() {
                true => X::table(&self.cfg, base),
                false => base,
            },
            url: self.url_of(scope),
            scope: scope.to_string(),
            ..Default::default()
        }
    }

    async fn pass_inner<A: Addon>(
        &self,
        node: &LocalNode<A>,
        now: u64,
        st: &mut State<X>,
        logs: &mut std::collections::BTreeSet<LogId>,
        synced: leader0_storage::Lsn,
    ) -> Result<()> {
        match self.cfg.format {
            ExportFormat::Delta => self.pass_inner_delta(node, now, st, logs, synced).await,
            ExportFormat::Iceberg => self.pass_inner_iceberg(node, now, st, logs, synced).await,
        }
    }

    /// Leaves out of `logs` those of a stream whose summary does not read: they wait, noted, and
    /// the rest of the table goes on. The pass's error once it has (`pass_all`).
    fn readable<A: Addon>(
        &self,
        node: &LocalNode<A>,
        logs: &mut std::collections::BTreeSet<LogId>,
        st: &mut State<X>,
    ) {
        logs.retain(|l| {
            let read = node.store.reads(&l.stream);
            if let Err(e) = read {
                let e = anyhow::Error::from(e).context(format!("{l:?}"));
                st.unread.get_or_insert(e);
                return false;
            }
            true
        });
    }

    async fn pass_inner_delta<A: Addon>(
        &self,
        node: &LocalNode<A>,
        now: u64,
        st: &mut State<X>,
        logs: &mut std::collections::BTreeSet<LogId>,
        synced: leader0_storage::Lsn,
    ) -> Result<()> {
        if st.table.is_none() {
            if self.named() {
                X::open(self, st).await?;
            }
            let (schema, layout) = (self.cfg.schema_string(), self.cfg.layout());
            let table = self.replay(&st.prefix, schema, layout).await?;
            X::fits(&self.cfg, &table)?;
            self.cfg.fits(&table)?;
            st.table = Some(table);
            self.rebuild(node, st).await?;
            st.loaded = true;
        }
        logs.extend(st.read.keys().cloned());
        self.readable(node, logs, st);
        st.waits.clear();
        self.fill(node, now, logs, st).await?;
        for log in logs.clone() {
            tokio::task::yield_now().await;
            // (what is read reached `target_file_bytes`: committed before the log is read
            // on, so a backlog is never in memory whole)
            while logs.contains(&log) && !self.read_log(node, &log, synced, now, st).await? {
                self.commit(node, st, vec![], now).await?;
                self.fill(node, now, logs, st).await?;
            }
        }
        // (a stream that waits was not read: a copy of an id it holds may be there still)
        if let Some(w) = self.window(node).filter(|_| st.waits.is_empty()) {
            st.seen.sweep(now, w);
            st.swept = now;
        }
        let table = st.table.as_ref().context("no table")?;
        let removes = self.follow(node, table, now);
        // (a build's own tables' removes commit too, though no row came)
        let mremoves = self.named() && X::due(self, node, st, now);
        let floors = !self.unsaid(node, table).is_empty();
        // (rows wait: a watermark past skipped or copied sequences alone waits for the next file)
        let due = st.since.is_some_and(|t| {
            st.bytes >= self.cfg.target_file_bytes || now.saturating_sub(t) >= self.cfg.max_delay_ms
        });
        // (a deleted scope's files going: its ids too, `ids::Exporter::forget`)
        if !removes.is_empty() && self.route.get().is_some() {
            self.purge.store(true, Relaxed);
        }
        if !removes.is_empty() || mremoves || floors || due {
            self.commit(node, st, removes, now).await?;
        }
        self.compact(node, st, now).await?;
        self.purge(&st.prefix, st.table.as_mut(), now).await?;
        if self.named() {
            X::tidy(self, node, st, now).await?;
        }
        Ok(())
    }

    /// The table at `prefix` as its log says (`Table::apply`, every commit in order); one with
    /// none is made (protocol and metaData, `PutMode::Create`) of `schema` and `layout`.
    /// Refuses a table root that holds the other format's table: a table's format is fixed, and
    /// a second table beside the first would export every event again.
    pub(crate) async fn refuse_other_format(&self, prefix: &Path) -> Result<()> {
        let (dir, other) = match self.cfg.format {
            ExportFormat::Delta => ("metadata", ExportFormat::Iceberg),
            ExportFormat::Iceberg => ("_delta_log", ExportFormat::Delta),
        };
        let listed = self.list_objects(&prefix.clone().join(dir)).await?;
        let found = listed.iter().any(|m| {
            m.location.filename().is_some_and(|n| match other {
                ExportFormat::Iceberg => n.starts_with('v') && n.ends_with(".metadata.json"),
                ExportFormat::Delta => n.ends_with(".json"),
            })
        });
        ensure!(
            !found,
            "export.format {:?} but {prefix} holds a {} table: a table's format is fixed",
            self.cfg.format.name(),
            other.name()
        );
        Ok(())
    }

    pub async fn replay(&self, prefix: &Path, schema: String, layout: Layout) -> Result<Table> {
        let mut table = self.read_log_table(prefix).await?;
        if table.next == 0 {
            self.refuse_other_format(prefix).await?;
            let first = [
                Action {
                    protocol: Some(Protocol {
                        min_reader_version: 1,
                        min_writer_version: 2,
                    }),
                    ..Default::default()
                },
                Action {
                    meta: Some(Meta {
                        id: format!("{:032x}", rand::random::<u128>()),
                        name: None,
                        description: None,
                        format: Format {
                            provider: "parquet".into(),
                            options: BTreeMap::new(),
                        },
                        schema_string: schema,
                        partition_columns: layout.columns(),
                        configuration: BTreeMap::new(),
                        created_time: Some(crate::store::now_ms()),
                    }),
                    ..Default::default()
                },
            ];
            let bytes = encode(&first);
            self.put_object(
                &commit_path(prefix, 0),
                bytes.clone().into(),
                PutMode::Create,
            )
            .await?;
            table.apply(&bytes)?;
        }
        Ok(table)
    }

    /// The object at `rel` under the table, its Hive escapes as they are (a `join` would escape
    /// their `%` again).
    /// Limitation: a file store (`file://`) takes an escape in a name as the byte it stands for,
    /// so a stream named with `/` or another escaped byte nests its directory there; an object
    /// store names it as it is
    pub fn at(prefix: &Path, rel: &str) -> Result<Path> {
        Ok(Path::parse(format!("{prefix}/{rel}"))?)
    }

    fn window<A: Addon>(&self, node: &LocalNode<A>) -> Option<u64> {
        self.cfg.dedup_window_ms.or(node.cfg.dedup_window_ms)
    }

    /// The rows of the file an `add` names (its path, a URI).
    pub async fn read_file(&self, prefix: &Path, path: &str, size: u64) -> Result<Vec<Row>> {
        let at = Self::at(prefix, &un_uri(path).map_err(anyhow::Error::msg)?)?;
        let (_, bytes) = (self.get_object(&at, size).await?)
            .with_context(|| format!("{path}: a file of the table not in the store"))?;
        rows_of(bytes).with_context(|| path.to_string())
    }

    async fn source_batches<A: Addon>(
        &self,
        node: &LocalNode<A>,
        log: &LogId,
        at: u64,
        synced: leader0_storage::Lsn,
        local: u64,
        tier: bool,
    ) -> Result<Option<Vec<(u64, Batch)>>> {
        let mut got: Vec<(u64, Batch)> = vec![];
        // (behind local retention: a tier class's from `PCAP`, else skipped; a tier log
        // that left the disk whole says so by `trimmed` alone, its start then unknown here)
        if at < local || (tier && node.store.trimmed(log, at)) {
            let cold = match (tier, node.uploader.as_ref()) {
                (true, Some(u)) => u.read_cold(node, log, at, &crate::obj::BACKGROUND).await?,
                _ => None,
            };
            // (nothing anywhere at or past where the log begins here: none read; behind it, skipped)
            let Some(chunk) = cold else {
                return Ok((local <= at).then_some(vec![]));
            };
            for b in chunk.parsed()? {
                got.push((self.accept_of(&b, None), b));
            }
        } else {
            let read = node.log_batches_shared(log, at, READ_BYTES, synced);
            for (bytes, lsn) in read.map_err(anyhow::Error::msg)? {
                let b = Batch::parse(bytes)?;
                got.push((self.accept_of(&b, node.store.time_at(lsn)), b));
            }
        }
        got.retain(|(_, b)| b.end_seq() > at);
        Ok(Some(got))
    }

    /// The batches of `log` past where it stands, below `synced`, read into what waits: from
    /// the node's disk, from `PCAP` where a tier class's left it, or (`tier: false`) counted as
    /// skipped. Each event of a log not deleted, and not a copy within the window, is a row.
    /// False: it stopped once what waits reached `target_file_bytes`, its end not read.
    async fn read_log<A: Addon>(
        &self,
        node: &LocalNode<A>,
        log: &LogId,
        synced: leader0_storage::Lsn,
        now: u64,
        st: &mut State<X>,
    ) -> Result<bool> {
        let mark_at = match self.cfg.format {
            ExportFormat::Delta => st
                .table
                .as_ref()
                .and_then(|t| t.txns.get(&app_id(log)))
                .copied()
                .unwrap_or(0),
            ExportFormat::Iceberg => st
                .ice
                .as_ref()
                .and_then(|t| t.watermarks.get(&app_id(log)))
                .copied()
                .unwrap_or(0),
        };
        let (mut at, mut mark) = st.read.get(log).copied().unwrap_or((mark_at, mark_at));
        let class = node.class(&log.stream).map(|c| c.1).unwrap_or_default();
        // (a Delta txn's version is a long: a log's watermark goes no further, whether a batch or
        // retention's skip would take it past, and the log is held, the rest of the table going on)
        let last = match self.cfg.format {
            ExportFormat::Delta => i64::MAX as u64,
            ExportFormat::Iceberg => u64::MAX,
        };
        let (mut full, mut held) = (false, false);
        while !full && !held {
            let (local, floor) = node.store.begins(log)?;
            let floor = floor.max(self.floor(node, &log.stream));
            let Some(got) = self
                .source_batches(node, log, at, synced, local, class.tier)
                .await?
            else {
                let to = local.min(last);
                self.stats.skipped.fetch_add(to - at, Relaxed);
                (at, mark) = (to, to);
                held = to < local;
                continue;
            };
            if got.is_empty() {
                break;
            }
            for (accept, b) in got {
                if b.end_seq() > last {
                    held = true;
                    break;
                }
                // (a log its stream is deleted below: no rows)
                let rows = (log.epoch >= floor)
                    .then(|| self.rows_of(node, &b, at, accept, floor, now, st));
                let back = rows.transpose()?.flatten();
                // (read again from `back` (a trace-codec chain's root, or the event what waits
                // is full before), or what waits is full)
                at = back.unwrap_or(b.end_seq());
                full = st.bytes >= self.cfg.target_file_bytes;
                if back.is_some() || full {
                    break;
                }
            }
            mark = at;
            // (a log read decoded commits where its reader resumes: never inside an event)
            if let Some(r) = X::resume(&st.side, log) {
                mark = r.min(at);
            }
        }
        if held {
            tracing::warn!(
                "export: {log:?} held at {at}: what follows ends past a Delta txn's version, a long"
            );
        }
        st.read.insert(log.clone(), (at, mark));
        Ok(!full)
    }

    /// The root table's state (scope `_`), as a test reads it after a pass.
    #[cfg(test)]
    async fn root(&self) -> tokio::sync::MappedMutexGuard<'_, State<X>> {
        tokio::sync::MutexGuard::map(self.state.lock().await, |m| {
            m.entry("_".into()).or_default()
        })
    }

    /// When batch `b` was accepted: as the store (`t`) or the batch says, else (none on
    /// record: a `PCAP` chunk from before the node kept them) its newest event's time, counted.
    fn accept_of(&self, b: &Batch, t: Option<u64>) -> u64 {
        t.or(b.accept_ms).unwrap_or_else(|| {
            self.stats.untimed.fetch_add(1, Relaxed);
            b.events()
                .map(|e| e.event_time_us / 1000)
                .max()
                .unwrap_or(0)
        })
    }

    /// Batch `b`'s events at or past `at` as rows of what waits. `Some(seq)`: the log is read
    /// again from `seq`, and the rest of the batch is not read.
    #[allow(clippy::too_many_arguments)]
    fn rows_of<A: Addon>(
        &self,
        node: &LocalNode<A>,
        b: &Batch,
        at: u64,
        accept: u64,
        floor: u64,
        now: u64,
        st: &mut State<X>,
    ) -> Result<Option<u64>> {
        let log = &b.id.log;
        let mut rows: Vec<Row> = vec![];
        // (a log of events the build stores encoded, decoded: its reader may go back to read
        // one it starts inside, and resumes there, `Ext::resume`)
        let class = node.class(&log.stream).map(|c| c.1).unwrap_or_default();
        // (decoded as far as what waits is a file's bytes: at least an event)
        let room = (self.cfg.target_file_bytes.saturating_sub(st.bytes)).max(1) as usize;
        if let Some((events, back)) = X::decode(&mut st.side, b, at, &class, room) {
            for e in events {
                let (t, p) = (e.event_time_us, e.payload.to_vec());
                rows.push(row(log, e.seq, t, accept, vec![], p));
            }
            self.hold(rows, now, st);
            return Ok(back);
        }
        // (a compacted stream's keys are no dedup ids: each put of one is a row)
        let w = self.window(node).filter(|_| !node.compacts(&log.stream));
        // (a batch that starts before `at`: its events from `at` on)
        for (seq, t, key, payload) in b.keyed()?.into_iter().filter(|e| e.0 >= at) {
            if let Some(w) = w.filter(|_| !key.is_empty())
                && !(st.seen).admit(&log.stream, &key, (log.epoch, floor), accept, w)
            {
                self.stats.late_copies.fetch_add(1, Relaxed);
                continue;
            }
            rows.push(row(log, seq, t, accept, key, payload.to_vec()));
        }
        self.hold(rows, now, st);
        Ok(None)
    }

    fn promote(&self, r: &mut Row, doc: Option<&serde_json::Value>) {
        r.cols = (self.cfg.columns.iter())
            .map(|c| {
                let v = match &c.from {
                    Source::Named(n) => X::take(n, doc?).filter(|v| !v.is_null()),
                    from => from.take(&r.key, doc),
                }?;
                match c.kind {
                    Kind::List => Some(Val::List(X::list(&v))),
                    k => k.of(&v),
                }
            })
            .collect();
    }

    /// `rows` waiting for their files, each with its promoted columns, in its partition: its
    /// key's value, its event time's day and hour (its accept time where it has none); the
    /// model's `cap` and `overflow`: one that would open a partition past `max_open_partitions`
    /// this commit goes to `_other` (keyed) of the day and hour it was accepted.
    fn hold(&self, rows: Vec<Row>, now: u64, st: &mut State<X>) {
        // (every source but the dedup key reads the payload as JSON)
        let json = |s: &Source| !matches!(s, Source::DedupKey);
        let parse = self.cfg.columns.iter().any(|c| json(&c.from))
            || self.cfg.key.as_ref().is_some_and(|k| json(&k.from));
        for mut r in rows {
            let doc: Option<serde_json::Value> = parse
                .then(|| serde_json::from_slice(&r.payload).ok())
                .flatten();
            self.promote(&mut r, doc.as_ref());
            if self.named() {
                X::split(&self.cfg, &mut r, doc.as_ref());
            }
            // (a row of very many small values can be charged past what a file may decode to:
            // one charged past what a file's events are held to is left out, as a sequence
            // skipped, on the safe side. Before its partition, which it then takes no place
            // of)
            let charged = bounds::events_bytes(std::slice::from_ref(&r), &self.cfg.columns);
            if charged > self.row_bytes.load(Relaxed) {
                tracing::warn!(
                    "export: {}: event {} of writer {} epoch {} left out: {charged} bytes of \
                     row, more than a file of the table may hold",
                    r.stream,
                    r.seq,
                    r.writer,
                    r.epoch
                );
                self.stats.skipped.fetch_add(1, Relaxed);
                continue;
            }
            let us = if r.event_time_us > 0 {
                r.event_time_us
            } else {
                r.accept_ms * 1000
            };
            let (dt, hr) = day_hour(us);
            let mut part = Part {
                topic: r.stream.clone(),
                key: (self.cfg.key.as_ref())
                    .map(|k| (k.name.clone(), k.value(&r.key, doc.as_ref()))),
                dt,
                hr: self.cfg.hour.then_some(hr),
            };
            // (a day and hour are a client's event time's: they count as a key's values do, and
            // past the cap go to the day and hour the event was accepted)
            if !st.rows.contains_key(&part) {
                match st.open < self.cfg.max_open_partitions {
                    true => st.open += 1,
                    false => {
                        if let Some((_, v)) = part.key.as_mut() {
                            *v = Some(OTHER.into());
                        }
                        let (dt, hr) = day_hour(r.accept_ms * 1000);
                        (part.dt, part.hr) = (dt, self.cfg.hour.then_some(hr));
                    }
                }
            }
            let held: usize = r.messages.iter().map(|m| m.content.len() + 64).sum();
            st.bytes += (r.payload.len() + r.key.len() + 64 + held) as u64;
            st.since.get_or_insert(now);
            st.rows.entry(part).or_default().push(r);
        }
    }

    /// The model's `deletes`, `expire` and `file_level`: the live files whose rows are all of
    /// logs their stream is deleted below, or whose newest row is past its class's
    /// `remote_retention_ms`.
    pub fn follow<A: Addon>(&self, node: &LocalNode<A>, table: &Table, now: u64) -> Vec<String> {
        let mut out = vec![];
        for (path, f) in &table.files {
            let deleted = self.floor(node, &f.topic) > f.max_epoch;
            let keep = node.class(&f.topic).and_then(|c| c.1.remote_retention_ms);
            let expired = keep.is_some_and(|k| f.max_accept_ms.saturating_add(k) < now);
            if deleted || expired {
                out.push(path.clone());
            }
        }
        out
    }

    /// The floors the node knows and the table does not say yet, of the streams it holds files
    /// of: a compactor beside the nodes learns of a delete from the table alone (the
    /// ExportCompactor model's `publish`). A Delta long at most: of a floor past it, which no
    /// clock's epoch reaches, the compactor drops what is below that alone.
    fn unsaid<A: Addon>(&self, node: &LocalNode<A>, table: &Table) -> Vec<(String, u64)> {
        let topics: BTreeSet<&String> = table.files.values().map(|f| &f.topic).collect();
        (topics.into_iter())
            .map(|t| (t.clone(), self.floor(node, t).min(i64::MAX as u64)))
            .filter(|(t, floor)| floor_said(table, t) < *floor)
            .collect()
    }

    /// What waits written, a file a partition, and committed with `removes` and the logs'
    /// watermarks in one version (`atomic`), `PutMode::Create` (`create`): refused, another
    /// writer took the version, and this one reads the versions it missed and commits at the
    /// next (`catch_up`, the ExportShared model's `rebase`). Rows of a log deleted since they
    /// were read, or past retention, are not written (`drop_deleted`, `expire`).
    async fn commit<A: Addon>(
        &self,
        node: &LocalNode<A>,
        st: &mut State<X>,
        removes: Vec<String>,
        now: u64,
    ) -> Result<()> {
        let v = st.table.as_ref().context("no table")?.next;
        let mut parts = vec![];
        for (part, rows) in std::mem::take(&mut st.rows) {
            let keep = node
                .class(&part.topic)
                .and_then(|c| c.1.remote_retention_ms);
            let floor = self.floor(node, &part.topic);
            let rows: Vec<Row> = (rows.into_iter())
                .filter(|r| r.epoch >= floor)
                .filter(|r| keep.is_none_or(|k| r.accept_ms.saturating_add(k) >= now))
                .collect();
            parts.push((part, rows));
        }
        self.record(node, st, parts.iter().flat_map(|p| &p.1))
            .await?;
        // (what a build's tables take of these rows is committed before them: the
        // ExportCompact model's `msg_first`)
        if self.named() {
            X::commit(self, node, st, &parts, &removes, now).await?;
        }
        let mut adds = vec![];
        let limit = self.merge_bytes.load(Relaxed);
        // (each partition's rows in files the node reads back, `bounds`)
        let files = (parts.into_iter()).flat_map(|(part, mut rows)| {
            if self.named() {
                X::sort(&self.cfg, &mut rows);
            }
            (bounds::split(rows, &self.cfg.columns, limit).into_iter())
                .map(move |rows| (part.clone(), rows))
        });
        for (n, (part, rows)) in files.enumerate() {
            let (Some(min), Some(max)) = (
                rows.iter().map(|r| r.event_time_us).min(),
                rows.iter().map(|r| r.event_time_us).max(),
            ) else {
                continue;
            };
            let bytes = write_rows(&rows, &self.cfg.columns, self.level())?;
            // (the model's `unique_names`: a name of its own, so a commit of an earlier attempt
            // at this version that lands late names the file it put, not this one)
            let r = rand::random::<u64>();
            let name = format!(
                "{}/{min}-{max}-{}-{v}_{n}-{r:016x}.parquet",
                part.dir(),
                node.cfg.id
            );
            let size = bytes.len() as u64;
            self.put_object(&Self::at(&st.prefix, &name)?, bytes.into(), PutMode::Create)
                .await?;
            let tags = BTreeMap::from([
                (
                    "maxAcceptMs".into(),
                    rows.iter()
                        .map(|r| r.accept_ms)
                        .max()
                        .unwrap_or(0)
                        .to_string(),
                ),
                (
                    "maxEpoch".into(),
                    rows.iter().map(|r| r.epoch).max().unwrap_or(0).to_string(),
                ),
                (
                    "minEpoch".into(),
                    rows.iter().map(|r| r.epoch).min().unwrap_or(0).to_string(),
                ),
            ]);
            self.stats.rows.fetch_add(rows.len() as u64, Relaxed);
            self.stats.files.fetch_add(1, Relaxed);
            adds.push(Action {
                add: Some(Add {
                    path: uri(&name),
                    partition_values: part.values(),
                    size,
                    modification_time: now,
                    data_change: true,
                    tags,
                }),
                ..Default::default()
            });
        }
        (st.bytes, st.since, st.open) = (0, None, 0);
        // (what a build's tables took was chosen against them: none another writer removed
        // since, the ExportCompact model's `recheck`; review of an earlier change)
        if self.named() && !adds.is_empty() {
            X::put(self, st).await?;
        }
        let (bytes, removed) = loop {
            let table = st.table.as_ref().context("no table")?;
            let mut actions = adds.clone();
            // (a file another writer removed meanwhile is removed once)
            let live = removes.iter().filter(|p| table.files.contains_key(*p));
            let removed = live.clone().count();
            for path in live {
                actions.push(Action {
                    remove: Some(Remove {
                        path: path.clone(),
                        deletion_timestamp: now,
                        data_change: true,
                    }),
                    ..Default::default()
                });
            }
            for (log, &(_, mark)) in &st.read {
                // (a txn's version is a Delta long: one past it is not put where no replay
                // would read it, `delta_long`)
                ensure!(
                    i64::try_from(mark).is_ok(),
                    "export: {log:?}'s watermark {mark} is past a Delta long: its table cannot hold it"
                );
                if table.txns.get(&app_id(log)).copied().unwrap_or(0) != mark {
                    actions.push(Action {
                        txn: Some(Txn {
                            app_id: app_id(log),
                            version: mark,
                            last_updated: Some(now),
                        }),
                        ..Default::default()
                    });
                }
            }
            for (stream, floor) in self.unsaid(node, table) {
                actions.push(Action {
                    txn: Some(Txn {
                        app_id: floor_id(&stream),
                        version: floor,
                        last_updated: Some(now),
                    }),
                    ..Default::default()
                });
            }
            if actions.is_empty() {
                return Ok(());
            }
            let bytes = encode(&actions);
            ensure!(
                !std::mem::take(&mut self.faults.lock().fail_commit),
                "a test's fault: no commit"
            );
            if self.land(&st.prefix, table, &bytes).await? {
                break (bytes, removed);
            }
            // (another writer took the version: what it committed is read, and this commit goes
            // at the next)
            self.catch_up(st, true).await?;
        };
        st.table.as_mut().context("no table")?.apply(&bytes)?;
        self.stats.commits.fetch_add(1, Relaxed);
        self.stats.removed.fetch_add(removed as u64, Relaxed);
        self.checkpointed(&st.prefix, st.table.as_ref(), now)
            .await?;
        // (a log read to its watermark is read next from the table's)
        st.read.retain(|_, r| r.0 != r.1);
        st.landed = st.swept;
        Ok(())
    }

    /// The versions other writers committed past this node's table, applied (the ExportShared
    /// model's `rebase`). Refused if one moved the watermark of a log this node read
    /// (`txn_check`: another node exported it meanwhile, a takeover): what was read goes
    /// (`pass`), and the table is read again with the logs from their watermarks there.
    /// `need`: a version was refused, so at least one is there to read.
    pub async fn catch_up(&self, st: &mut State<X>, need: bool) -> Result<()> {
        let table = st.table.as_mut().context("no table")?;
        let before = table.txns.clone();
        self.missed(&st.prefix, table, need).await?;
        for log in st.read.keys() {
            let id = app_id(log);
            ensure!(
                table.txns.get(&id) == before.get(&id),
                "export: {log:?} was committed by another node since this one read it; the \
                 table is read again"
            );
        }
        Ok(())
    }

    /// Commits `bytes` as the version after `table`'s, `PutMode::Create`: false if another
    /// writer took it, which `missed` then reads. An error may be of a commit that landed: the
    /// table read again says.
    pub async fn land(&self, prefix: &Path, table: &Table, bytes: &[u8]) -> Result<bool> {
        if self.past(prefix, table).await?.is_some() {
            return Ok(false);
        }
        let at = commit_path(prefix, table.next);
        match (self.put_object(&at, bytes.to_vec().into(), PutMode::Create)).await {
            Ok(()) => Ok(true),
            Err(object_store::Error::AlreadyExists { .. }) => Ok(false),
            Err(e) => Err(e.into()),
        }
    }

    /// The table as it is, if the log says a version past `table`'s (the ExportShared model's
    /// `look`). Delta's cleanup deletes the commits a checkpoint covers, in any order, so the
    /// version after `table`'s may be free though taken: any later file of the log says so,
    /// and `table`'s last commit still there says nothing. None: `table` is the newest.
    async fn past(&self, prefix: &Path, table: &Table) -> Result<Option<Table>> {
        let (dir, last) = (prefix.clone().join("_delta_log"), table.next - 1);
        let from = dir.clone().join(format!("{last:020}"));
        let listed = self.list_after(&dir, &from).await?;
        let newest = (listed.iter())
            .filter_map(|m| m.location.filename()?.get(..20)?.parse().ok())
            .max();
        if newest == Some(last) {
            return Ok(None);
        }
        let now = self.read_log_table(prefix).await?;
        ensure!(
            now.next > table.next && now.layout == table.layout && now.schema == table.schema,
            "export: the table at {prefix} was made again since it was read"
        );
        Ok(Some(now))
    }

    /// The versions other writers committed past `table`, applied; `need`: one is there.
    pub async fn missed(&self, prefix: &Path, table: &mut Table, need: bool) -> Result<()> {
        let was = table.next;
        while let Some((_, bytes)) =
            (self.get_object(&commit_path(prefix, table.next), 1 << 30)).await?
        {
            table.apply(&bytes)?;
        }
        if table.next == was
            && let Some(now) = self.past(prefix, table).await?
        {
            *table = now;
        }
        ensure!(
            !need || table.next > was,
            "export: version {was} is taken, and not there to read"
        );
        Ok(())
    }

    /// The files of `table` that hold rows of both sides of their stream's floor, by their tags
    /// (the ExportCompactor model's `mixed`): a delete that came after they were written, or
    /// merged, with a later writer's rows. `follow` removes none, the newest epoch being live:
    /// each is written again without what is deleted, those left (`leave`) aside.
    pub fn mixed(&self, table: &Table, floor: impl Fn(&str) -> u64) -> Vec<(String, File)> {
        let unread = self.unread.lock();
        (table.files.iter())
            .filter(|(path, f)| two_sided(f.min_epoch, f.max_epoch, floor(&f.topic), path, &unread))
            .map(|(path, f)| (path.clone(), f.clone()))
            .collect()
    }

    /// The floor of `stream` where this node exports it, else 0 (nothing below it): the node that
    /// writes a stream's rows is the one that writes its files again (`mixed`). Another would
    /// not see what that one is about to commit.
    pub fn own_floor<A: Addon>(&self, node: &LocalNode<A>, stream: &str) -> u64 {
        match self.route.get().is_none_or(|r| r(stream).is_some()) {
            true => self.floor(node, stream),
            false => 0,
        }
    }

    /// Leaves the file at `path` as it is from now on, deleted rows and all (`mixed`).
    pub fn leave(&self, path: &str) {
        self.unread.lock().insert(path.to_string());
    }

    /// Compaction (E5, the ExportCompact model): the files that hold deleted rows beside live
    /// ones written again (`mixed`, whatever `compact_files` is), and each partition of the table holding
    /// `compact_files` files under `target_file_bytes` has them merged into one (`picks`), and
    /// committed as one version that removes them and adds it, `PutMode::Create` (`create`).
    /// The merged file holds their rows less those of a log deleted below or past retention,
    /// and is dropped if a delete came while it was written (`drop_deleted`); refused, it
    /// commits on the versions missed only while every file it merges is live in them
    /// (`live_check`).
    pub async fn compact<A: Addon>(
        &self,
        node: &LocalNode<A>,
        st: &mut State<X>,
        now: u64,
    ) -> Result<()> {
        let floor = |topic: &str| self.own_floor(node, topic);
        let table = st.table.as_ref().context("no table")?;
        if !self.mixed(table, floor).is_empty() {
            // (a file another writer replaced since is none that does not read)
            self.catch_up(st, false).await?;
        }
        let table = st.table.as_ref().context("no table")?;
        for one in self.mixed(table, floor) {
            let path = one.0.clone();
            let dir = path.rsplit_once('/').map_or("", |d| d.0);
            let r = self.merge(node, st, dir, vec![one], now).await;
            self.or_left(&path, r)?;
        }
        let table = st.table.as_ref().context("no table")?;
        for (dir, picked) in self.picks(table) {
            self.merge(node, st, &dir, picked, now).await?;
        }
        Ok(())
    }

    /// What compaction merges of `table` (a build's own tables' too): each partition's files
    /// under `target_file_bytes` where it holds `compact_files` of them, the smallest first up
    /// to `target_file_bytes`, two at least.
    /// Limitation: a merged file under `target_file_bytes` is merged again with the next ones, a
    /// row rewritten about every `compact_files` commits of its partition; size tiers if that
    /// rewriting costs
    pub fn picks(&self, table: &Table) -> Vec<(String, Vec<(String, File)>)> {
        self.picks_by(table, |_| 0)
    }

    /// `picks`, of a partition's files the ones of one `key` together.
    fn picks_by(
        &self,
        table: &Table,
        key: impl Fn(&File) -> u64,
    ) -> Vec<(String, Vec<(String, File)>)> {
        if self.cfg.compact_files < 2 {
            return vec![];
        }
        let mut by: BTreeMap<(String, u64), Vec<(String, File)>> = BTreeMap::new();
        for (path, f) in table
            .files
            .iter()
            .filter(|(_, f)| f.size < self.cfg.target_file_bytes)
            .filter(|(path, _)| !self.set_aside.lock().contains(*path))
        {
            let dir = path.rsplit_once('/').map_or("", |d| d.0);
            by.entry((dir.to_string(), key(f)))
                .or_default()
                .push((path.clone(), f.clone()));
        }
        let mut out = vec![];
        for ((dir, _), mut files) in by
            .into_iter()
            .filter(|(_, f)| f.len() >= self.cfg.compact_files)
        {
            files.sort_by_key(|(p, f)| (f.size, p.clone()));
            let mut total = 0;
            let picked: Vec<(String, File)> = (files.into_iter())
                .take_while(|(_, f)| {
                    total += f.size;
                    total <= self.cfg.target_file_bytes
                })
                .collect();
            if picked.len() >= 2 {
                out.push((dir, picked));
            }
        }
        out
    }

    /// The zstd level of the table's files: a build's kind's, read far more than written, 9.
    fn level(&self) -> i32 {
        if self.named() { 9 } else { 1 }
    }

    /// Whether the next compaction is to be dropped as a delete overtook it (a test's fault,
    /// `Faults::overtaken`), and whether the one now is to fail (`Faults::fail_compact`).
    pub fn overtaken(&self) -> Result<bool> {
        ensure!(
            !std::mem::take(&mut self.faults.lock().fail_compact),
            "a test's fault: no compaction"
        );
        let mut f = self.faults.lock();
        let o = f.overtaken > 0;
        f.overtaken = f.overtaken.saturating_sub(1);
        Ok(o)
    }

    /// A compaction's next file, of `bytes` taken so far: its events to merge, `Some(None)`
    /// where they wait for the next compaction, or None where the file is set aside. A file the
    /// node cannot read, or one of more than half what a merge takes (no two such fit), stays
    /// as it is, said in the log, and fails no pass and holds up no other file.
    pub fn mergeable<T>(
        &self,
        path: &str,
        file: Result<Vec<T>>,
        bytes: &mut u64,
        charge: impl FnOnce(&[T]) -> u64,
    ) -> Option<Option<Vec<T>>> {
        let limit = self.merge_bytes.load(Relaxed);
        let why = match file {
            Ok(file) => {
                let n = charge(&file);
                if n <= limit / 2 {
                    if bytes.saturating_add(n) > limit {
                        return Some(None);
                    }
                    *bytes += n;
                    return Some(Some(file));
                }
                format!("{n} bytes of events, past half the {limit} a compaction takes")
            }
            Err(e) => format!("{e:#}"),
        };
        tracing::warn!("export: {path} left out of compaction: {why}");
        self.set_aside.lock().insert(path.to_string());
        None
    }

    /// The rows of the one file at `path` that is written again (`mixed`), as `read`: left from
    /// now on if it does not read.
    fn read_alone(&self, path: &str, read: Result<Vec<Row>>) -> Result<Vec<Row>> {
        if read.as_ref().is_err_and(unreadable) {
            self.leave(path);
        }
        read.with_context(|| format!("{path} holds deleted rows, and does not read"))
    }

    /// What writing the file at `path` again came to: said in the log, and no failure of the
    /// pass, where the file is left (`read_alone`): it would hold up every other row.
    fn or_left(&self, path: &str, r: Result<()>) -> Result<()> {
        match r {
            Err(e) if self.unread.lock().contains(path) => {
                tracing::warn!("export: left as it is: {e:#}");
                Ok(())
            }
            r => r,
        }
    }

    /// One compaction of `compact`: `picked`, files of the partition at `dir`, merged.
    pub async fn merge<A: Addon>(
        &self,
        node: &LocalNode<A>,
        st: &mut State<X>,
        dir: &str,
        picked: Vec<(String, File)>,
        now: u64,
    ) -> Result<()> {
        let topic = picked[0].1.topic.clone();
        let by = By {
            id: node.cfg.id.to_string(),
            keep: node.class(&topic).and_then(|c| c.1.remote_retention_ms),
            floor: &|_| self.floor(node, &topic),
        };
        self.merge_by(&by, st, dir, picked, now).await
    }

    /// `merge`, by the node or by a compactor beside the nodes (`compactor`): one file alone is
    /// written again without what is under the floor (the model's `repair`).
    async fn merge_by(
        &self,
        by: &By<'_>,
        st: &mut State<X>,
        dir: &str,
        picked: Vec<(String, File)>,
        now: u64,
    ) -> Result<()> {
        let (keep, least) = (by.keep, picked.len().min(2));
        let floor = (by.floor)(st.table.as_ref().context("no table")?);
        let live = |accept: u64| keep.is_none_or(|k| accept.saturating_add(k) >= now);
        let prefix = st.prefix.clone();
        let (mut accept, mut epoch, mut rows, mut dropped) = (0, 0, vec![], false);
        let mut oldest = u64::MAX;
        let (mut bytes, mut taken) = (0, vec![]);
        for (path, f) in picked {
            let charge = |rows: &[Row]| bounds::events_bytes(rows, &self.cfg.columns);
            let file = if least == 1 {
                // (one file alone was put whole, within what a merge takes)
                let read = self.read_file(&prefix, &path, f.size).await;
                Some(Some(self.read_alone(&path, read)?))
            } else {
                let read = of_the_file(self.read_file(&prefix, &path, f.size).await)?;
                self.mergeable(&path, read, &mut bytes, charge)
            };
            let Some(file) = file else { continue };
            let Some(file) = file else { break };
            for r in file {
                match r.epoch >= floor && live(r.accept_ms) {
                    true => {
                        (accept, epoch) = (accept.max(r.accept_ms), epoch.max(r.epoch));
                        oldest = oldest.min(r.epoch);
                        rows.push(r);
                    }
                    false => dropped = true,
                }
            }
            taken.push((path, f));
        }
        let picked = taken;
        if picked.len() < least {
            return Ok(());
        }
        let v = st.table.as_ref().context("no table")?.next;
        let r = rand::random::<u64>();
        if self.named() {
            X::sort(&self.cfg, &mut rows);
        }
        let (min, max) = (
            rows.iter().map(|r| r.event_time_us).min(),
            rows.iter().map(|r| r.event_time_us).max(),
        );
        let bytes = write_rows(&rows, &self.cfg.columns, self.level())?;
        let mut actions = vec![];
        // (every row of the files dropped: their removes alone)
        if let (Some(min), Some(max)) = (min, max) {
            let dir = un_uri(dir).map_err(anyhow::Error::msg)?;
            let name = format!("{dir}/{min}-{max}-{}-{v}_c-{r:016x}.parquet", by.id);
            let size = bytes.len() as u64;
            self.put_object(&Self::at(&prefix, &name)?, bytes.into(), PutMode::Create)
                .await?;
            let layout = self.cfg.layout();
            let part = Part::of_path(&uri(&name), &layout).map_err(anyhow::Error::msg)?;
            actions.push(Action {
                add: Some(Add {
                    path: uri(&name),
                    partition_values: part.values(),
                    size,
                    modification_time: now,
                    data_change: dropped,
                    tags: BTreeMap::from([
                        ("maxAcceptMs".into(), accept.to_string()),
                        ("maxEpoch".into(), epoch.to_string()),
                        ("minEpoch".into(), oldest.to_string()),
                    ]),
                }),
                ..Default::default()
            });
        }
        // (their grace runs from the merge, however long the pass took till here)
        let now = now.max(crate::store::now_ms());
        actions.extend(picked.iter().map(|(path, _)| Action {
            remove: Some(Remove {
                path: path.clone(),
                deletion_timestamp: now,
                // (a merge that dropped rows changed the table's data; review of an earlier change)
                data_change: dropped,
            }),
            ..Default::default()
        }));
        if self.overtaken()? {
            return Ok(());
        }
        let bytes = encode(&actions);
        loop {
            let table = st.table.as_mut().context("no table")?;
            // (a delete since the files were read: the merged file may hold its rows; dropped. Of
            // each version missed too, the ExportCompactor model's `floor_check`)
            if (by.floor)(table) != floor {
                return Ok(());
            }
            if picked.iter().any(|(p, _)| !table.files.contains_key(p)) {
                return Ok(());
            }
            if self.land(&prefix, table, &bytes).await? {
                table.apply(&bytes)?;
                self.stats.compactions.fetch_add(1, Relaxed);
                tracing::debug!("export: {} files of {dir} merged", picked.len());
                return self.checkpointed(&prefix, Some(table), now).await;
            }
            // (refused: the versions missed read; the watermarks checked as a commit's)
            self.catch_up(st, true).await?;
        }
    }

    /// After a commit of version `v`: a checkpoint of the table at `v` every
    /// `checkpoint_interval` commits, then `_last_checkpoint` naming it (a reader that finds the
    /// checkpoint not named reads the newest one there instead; one named is whole). Its
    /// tombstones are those within `compact_grace_ms` (Delta lets a checkpoint leave out
    /// expired ones; review of an earlier change).
    pub async fn checkpointed(&self, prefix: &Path, table: Option<&Table>, now: u64) -> Result<()> {
        let (n, t) = (self.cfg.checkpoint_interval, table.context("no table")?);
        let v = t.next - 1;
        if n == 0 || v == 0 || v % n != 0 {
            return Ok(());
        }
        let mut t = t.clone();
        (t.removed).retain(|_, at| at.saturating_add(self.cfg.compact_grace_ms) > now);
        let t = &t;
        let bytes = checkpoint(t)?;
        let log = prefix.clone().join("_delta_log");
        let at = log.clone().join(format!("{v:020}.checkpoint.parquet"));
        self.put_object(&at, bytes.into(), PutMode::Overwrite)
            .await?;
        let size = 2 + t.txns.len() + t.files.len() + t.removed.len();
        let last = serde_json::json!({ "version": v, "size": size }).to_string();
        let at = log.join("_last_checkpoint");
        self.put_object(&at, last.into_bytes().into(), PutMode::Overwrite)
            .await?;
        self.stats.checkpoints.fetch_add(1, Relaxed);
        Ok(())
    }

    /// The removed files `compact_grace_ms` past their remove, deleted from the store, and their
    /// tombstones let go: the table holds those of the grace alone, and so does a checkpoint
    /// (review of an earlier change: they grew without bound, and every checkpoint wrote them all).
    /// Limitation: a tombstone of a commit after the newest checkpoint is read again at a start
    /// and its file deleted again (a 404, taken); a lifecycle rule on the bucket covers orphans
    pub async fn purge(&self, prefix: &Path, table: Option<&mut Table>, now: u64) -> Result<()> {
        let table = table.context("no table")?;
        let due: Vec<String> = (table.removed.iter())
            .filter(|(_, t)| t.saturating_add(self.cfg.compact_grace_ms) <= now)
            .map(|(p, _)| p.clone())
            .collect();
        for p in due {
            let at = Self::at(prefix, &un_uri(&p).map_err(anyhow::Error::msg)?)?;
            self.delete_object(&at).await?;
            table.removed.remove(&p);
        }
        Ok(())
    }

    /// The export's series (the design notes).
    pub fn metrics(&self, out: &mut String) {
        type Of = fn(&Stats) -> &AtomicU64;
        let series: [(&str, Of); 10] = [
            ("rows", |s| &s.rows),
            ("files", |s| &s.files),
            ("commits", |s| &s.commits),
            ("skipped", |s| &s.skipped),
            ("late_copies", |s| &s.late_copies),
            ("removed_files", |s| &s.removed),
            ("failures", |s| &s.failures),
            ("untimed", |s| &s.untimed),
            ("compactions", |s| &s.compactions),
            ("checkpoints", |s| &s.checkpoints),
        ];
        for (name, of) in series {
            let v = of(&self.stats).load(Relaxed);
            out.push_str(&format!(
                "# TYPE leader0_export_{name}_total counter\nleader0_export_{name}_total {v}\n"
            ));
        }
        let now = crate::store::now_ms();
        let mine = |d: &&(LogId, u64)| self.route.get().is_none_or(|r| r(&d.0.stream).is_some());
        let lag = match self.dirty.all().iter().filter(mine).map(|d| d.1).min() {
            None => 0.0,
            Some(since) => now.saturating_sub(since).max(1) as f64 / 1000.0,
        };
        out.push_str(&format!(
            "# TYPE leader0_export_lag_seconds gauge\nleader0_export_lag_seconds {lag}\n"
        ));
    }
}

fn row(log: &LogId, seq: u64, t: u64, accept: u64, key: Vec<u8>, payload: Vec<u8>) -> Row {
    Row {
        stream: log.stream.clone(),
        writer: log.writer.clone(),
        epoch: log.epoch,
        seq,
        event_time_us: t,
        accept_ms: accept,
        key,
        payload,
        cols: vec![],
        messages: vec![],
    }
}

/// The Parquet schema of a file: the envelope (Delta's `long` is a signed 64-bit integer),
/// then the promoted columns, optional.
fn schema(cols: &[Column]) -> String {
    let mut s = String::from(
        "message leader0 {
    REQUIRED BYTE_ARRAY stream (UTF8);
    REQUIRED BYTE_ARRAY writer (UTF8);
    REQUIRED INT64 epoch;
    REQUIRED INT64 seq;
    REQUIRED INT64 event_time_us;
    REQUIRED INT64 accept_ms;
    REQUIRED BYTE_ARRAY key;
    REQUIRED BYTE_ARRAY payload;
",
    );
    for c in cols {
        let t = match c.kind {
            Kind::String => "BYTE_ARRAY",
            Kind::Long => "INT64",
            Kind::Double => "DOUBLE",
            Kind::Map => {
                s.push_str(&format!(
                    "    OPTIONAL group {} (MAP) {{\n      REPEATED group key_value {{\n        \
                     REQUIRED BYTE_ARRAY key (UTF8);\n        OPTIONAL BYTE_ARRAY value (UTF8);\n      \
                     }}\n    }}\n",
                    c.name
                ));
                continue;
            }
            Kind::List => {
                s.push_str(&format!(
                    "    OPTIONAL group {} (LIST) {{\n      REPEATED group list {{\n        \
                     REQUIRED BYTE_ARRAY element (UTF8);\n      }}\n    }}\n",
                    c.name
                ));
                continue;
            }
        };
        let utf8 = if c.kind == Kind::String {
            " (UTF8)"
        } else {
            ""
        };
        s.push_str(&format!("    OPTIONAL {t} {}{utf8};\n", c.name));
    }
    s.push('}');
    s
}

/// The columns a table's files hold a Bloom filter of, where it has them: a query by one value
/// skips the files without it.
const BLOOMS: [&str; 3] = ["trace_id", "conversation_id", "hash"];

/// A file's writer properties: zstd at `level`, a Bloom filter on each of `BLOOMS` the file
/// has, sized to its `rows` (the default, a million values, is most of a megabyte a filter), no
/// dictionary for the columns of a value a row (`unique`: a dictionary of them only costs).
pub fn props(
    names: &[&str],
    rows: usize,
    level: i32,
    unique: &[&str],
) -> Result<parquet::file::properties::WriterPropertiesBuilder> {
    use parquet::basic::{Compression, ZstdLevel};
    use parquet::schema::types::ColumnPath;
    // (min and max a column chunk, no page index: a file of a few rows pays for every column's
    // index in its footer, and the ids a query looks up have their Bloom filters)
    let mut p = parquet::file::properties::WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::try_new(level)?))
        .set_statistics_enabled(parquet::file::properties::EnabledStatistics::Chunk);
    for &b in BLOOMS.iter().filter(|b| names.contains(b)) {
        p = p
            .set_column_bloom_filter_enabled(ColumnPath::from(b), true)
            .set_column_bloom_filter_max_ndv(ColumnPath::from(b), rows.max(1) as u64);
    }
    for &u in unique.iter().filter(|u| names.contains(u)) {
        p = p.set_column_dictionary_enabled(ColumnPath::from(u), false);
    }
    Ok(p)
}

/// `rows` as one Parquet file (one row group, zstd at `level`), their promoted columns
/// `cols`' each.
pub fn write_rows(rows: &[Row], cols: &[Column], level: i32) -> Result<Vec<u8>> {
    write_with_metadata(rows, cols, level, None)
}

fn write_with_metadata(
    rows: &[Row],
    cols: &[Column],
    level: i32,
    metadata: Option<Vec<parquet::file::metadata::KeyValue>>,
) -> Result<Vec<u8>> {
    write_parquet(rows, cols, level, metadata, None)
}

fn write_parquet(
    rows: &[Row],
    cols: &[Column],
    level: i32,
    metadata: Option<Vec<parquet::file::metadata::KeyValue>>,
    iceberg: Option<(&Part, &Layout)>,
) -> Result<Vec<u8>> {
    use parquet::data_type::{ByteArray, ByteArrayType, DoubleType, Int64Type};
    use parquet::file::writer::{SerializedColumnWriter, SerializedFileWriter};
    let schema = Arc::new(match iceberg {
        Some((part, layout)) => iceberg_parquet_schema(cols, part, layout)?,
        None => parquet::schema::parser::parse_message_type(&schema(cols))?,
    });
    let names: Vec<&str> = cols.iter().map(|c| c.name.as_str()).collect();
    let props = props(&names, rows.len(), level, &["seq", "span_id"])?
        .set_key_value_metadata(metadata)
        .build();
    let mut w = SerializedFileWriter::new(vec![], schema, Arc::new(props))?;
    let mut g = w.next_row_group()?;
    let bytes = |f: fn(&Row) -> &[u8]| -> Vec<ByteArray> {
        rows.iter()
            .map(|r| ByteArray::from(f(r).to_vec()))
            .collect()
    };
    let longs = |f: fn(&Row) -> u64| -> Vec<i64> { rows.iter().map(|r| f(r) as i64).collect() };
    let text = |c: &mut SerializedColumnWriter<'_>, v: Vec<ByteArray>, d: Option<&[i16]>| {
        c.typed::<ByteArrayType>()
            .write_batch(&v, d, None)
            .map(drop)
    };
    let long = |c: &mut SerializedColumnWriter<'_>, v: Vec<i64>, d: Option<&[i16]>| {
        c.typed::<Int64Type>().write_batch(&v, d, None).map(drop)
    };
    // (each leaf after the envelope's: its promoted column, and which of a map's two it is)
    let leaves: Vec<(usize, bool)> = (cols.iter().enumerate())
        .flat_map(|(i, c)| {
            [(i, false)]
                .into_iter()
                .chain((c.kind == Kind::Map).then_some((i, true)))
        })
        .collect();
    let mut n = 0;
    while let Some(mut col) = g.next_column()? {
        let c = &mut col;
        match n {
            0 => text(c, bytes(|r| r.stream.as_bytes()), None)?,
            1 => text(c, bytes(|r| r.writer.as_bytes()), None)?,
            2 => long(c, longs(|r| r.epoch), None)?,
            3 => long(c, longs(|r| r.seq), None)?,
            4 => long(c, longs(|r| r.event_time_us), None)?,
            5 => long(c, longs(|r| r.accept_ms), None)?,
            6 => text(c, bytes(|r| &r.key), None)?,
            7 => text(c, bytes(|r| &r.payload), None)?,
            leaf if leaf < 8 + leaves.len() => {
                // (a promoted column: its values where a row has one, and each row's level)
                let (i, values) = leaves[leaf - 8];
                let vals = rows.iter().map(|r| r.cols.get(i).cloned().flatten());
                let defs: Vec<i16> = vals.clone().map(|v| i16::from(v.is_some())).collect();
                let d = Some(&defs[..]);
                match cols[i].kind {
                    Kind::String => text(c, vals.flatten().filter_map(Val::text).collect(), d)?,
                    Kind::Long => long(c, vals.flatten().filter_map(Val::long).collect(), d)?,
                    Kind::Double => {
                        let v: Vec<f64> = vals.flatten().filter_map(Val::double).collect();
                        c.typed::<DoubleType>().write_batch(&v, d, None)?;
                    }
                    Kind::Map => map_leaf(c, vals, values)?,
                    Kind::List => list_leaf(c, vals)?,
                }
            }
            leaf => {
                // (an Iceberg file's partition column: constant for the file)
                let (part, layout) = iceberg.expect("partition column in an iceberg file");
                let cols = layout.columns();
                let v = part.value(&cols[leaf - 8 - leaves.len()]);
                let optional =
                    layout.key.as_deref() == Some(cols[leaf - 8 - leaves.len()].as_str());
                if v.is_some() {
                    let bytes: Vec<ByteArray> = rows
                        .iter()
                        .map(|_| ByteArray::from(v.clone().unwrap_or_default().into_bytes()))
                        .collect();
                    if optional {
                        let defs = vec![1i16; rows.len()];
                        text(c, bytes, Some(&defs))?;
                    } else {
                        text(c, bytes, None)?;
                    }
                } else {
                    let defs = vec![0i16; rows.len()];
                    text(c, vec![], Some(&defs))?;
                }
            }
        };
        col.close()?;
        n += 1;
    }
    ensure!(
        iceberg.is_none() || n == 8 + leaves.len() + cols_count(iceberg),
        "the Parquet file wrote {n} columns, not its schema's"
    );
    g.close()?;
    Ok(w.into_inner()?)
}

fn cols_count(iceberg: Option<(&Part, &Layout)>) -> usize {
    iceberg.map_or(0, |(_, l)| l.columns().len())
}

/// The Parquet schema of an Iceberg data file: the Iceberg field ids, the envelope required, the
/// promoted columns optional, and each partition column (constant for the file).
fn iceberg_parquet_schema(
    cols: &[Column],
    _part: &Part,
    layout: &Layout,
) -> Result<parquet::schema::types::Type> {
    use parquet::basic::{ConvertedType, Repetition, Type as Physical};
    use parquet::schema::types::{GroupTypeBuilder, Type};
    let mut fields: Vec<Result<Arc<Type>, parquet::errors::ParquetError>> = vec![];
    let add = |fields: &mut Vec<Result<Arc<Type>, parquet::errors::ParquetError>>,
               name: &str,
               physical: Physical,
               rep: Repetition,
               converted: ConvertedType,
               id: i32| {
        let mut b = Type::primitive_type_builder(name, physical)
            .with_repetition(rep)
            .with_id(Some(id));
        if converted != ConvertedType::NONE {
            b = b
                .with_converted_type(converted)
                .with_logical_type(Some(parquet::basic::LogicalType::String));
        }
        fields.push(b.build().map(Arc::new));
    };
    add(
        &mut fields,
        "stream",
        Physical::BYTE_ARRAY,
        Repetition::REQUIRED,
        ConvertedType::UTF8,
        1,
    );
    add(
        &mut fields,
        "writer",
        Physical::BYTE_ARRAY,
        Repetition::REQUIRED,
        ConvertedType::UTF8,
        2,
    );
    add(
        &mut fields,
        "epoch",
        Physical::INT64,
        Repetition::REQUIRED,
        ConvertedType::NONE,
        3,
    );
    add(
        &mut fields,
        "seq",
        Physical::INT64,
        Repetition::REQUIRED,
        ConvertedType::NONE,
        4,
    );
    add(
        &mut fields,
        "event_time_us",
        Physical::INT64,
        Repetition::REQUIRED,
        ConvertedType::NONE,
        5,
    );
    add(
        &mut fields,
        "accept_ms",
        Physical::INT64,
        Repetition::REQUIRED,
        ConvertedType::NONE,
        6,
    );
    add(
        &mut fields,
        "key",
        Physical::BYTE_ARRAY,
        Repetition::REQUIRED,
        ConvertedType::NONE,
        7,
    );
    add(
        &mut fields,
        "payload",
        Physical::BYTE_ARRAY,
        Repetition::REQUIRED,
        ConvertedType::NONE,
        8,
    );
    let mut id = 9;
    for c in cols {
        let (physical, converted) = match c.kind {
            Kind::String => (Physical::BYTE_ARRAY, ConvertedType::UTF8),
            Kind::Long => (Physical::INT64, ConvertedType::NONE),
            Kind::Double => (Physical::DOUBLE, ConvertedType::NONE),
            Kind::Map | Kind::List => {
                bail!("export.format iceberg: map and list columns are not supported")
            }
        };
        add(
            &mut fields,
            &c.name,
            physical,
            Repetition::OPTIONAL,
            converted,
            id,
        );
        id += 1;
    }
    for name in layout.columns() {
        let optional = layout.key.as_deref() == Some(name.as_str());
        add(
            &mut fields,
            &name,
            Physical::BYTE_ARRAY,
            if optional {
                Repetition::OPTIONAL
            } else {
                Repetition::REQUIRED
            },
            ConvertedType::UTF8,
            id,
        );
        id += 1;
    }
    let fields = fields.into_iter().collect::<Result<Vec<_>, _>>()?;
    Ok(GroupTypeBuilder::new("leader0")
        .with_fields(fields)
        .build()?)
}

/// A map column's leaf, its keys' or its `values`': a row's members repeat (level 1 after its
/// first), defined to 0 for a null map, 1 an empty one, 2 a key (or a null value), 3 a value.
fn map_leaf(
    c: &mut parquet::file::writer::SerializedColumnWriter<'_>,
    vals: impl Iterator<Item = Option<Val>>,
    values: bool,
) -> Result<()> {
    use parquet::data_type::{ByteArray, ByteArrayType};
    let (mut out, mut defs, mut reps) = (Vec::<ByteArray>::new(), vec![], vec![]);
    for v in vals {
        let m = match v {
            Some(Val::Map(m)) => Some(m),
            _ => None,
        };
        match m.as_deref() {
            None | Some([]) => {
                defs.push(i16::from(m.is_some()));
                reps.push(0);
            }
            Some(m) => {
                for (j, (k, v)) in m.iter().enumerate() {
                    reps.push(i16::from(j > 0));
                    match (values, v) {
                        (false, _) => (out.push(k.as_bytes().into()), defs.push(2)),
                        (true, Some(v)) => (out.push(v.as_bytes().into()), defs.push(3)),
                        (true, None) => ((), defs.push(2)),
                    };
                }
            }
        }
    }
    c.typed::<ByteArrayType>()
        .write_batch(&out, Some(&defs), Some(&reps))?;
    Ok(())
}

/// A list column's leaf: a row's elements repeat (level 1 after its first), defined to 0 for
/// a null list, 1 an empty one, 2 an element.
fn list_leaf(
    c: &mut parquet::file::writer::SerializedColumnWriter<'_>,
    vals: impl Iterator<Item = Option<Val>>,
) -> Result<()> {
    use parquet::data_type::{ByteArray, ByteArrayType};
    let (mut out, mut defs, mut reps) = (Vec::<ByteArray>::new(), vec![], vec![]);
    for v in vals {
        let l = match v {
            Some(Val::List(l)) => Some(l),
            _ => None,
        };
        match l.as_deref() {
            None | Some([]) => {
                defs.push(i16::from(l.is_some()));
                reps.push(0);
            }
            Some(l) => {
                for (j, e) in l.iter().enumerate() {
                    out.push(e.as_bytes().into());
                    defs.push(2);
                    reps.push(i16::from(j > 0));
                }
            }
        }
    }
    c.typed::<ByteArrayType>()
        .write_batch(&out, Some(&defs), Some(&reps))?;
    Ok(())
}

/// Each row of a Parquet file read from the store, as `each` takes it, or why it is none.
///
/// The `parquet` crate's reader panics on some damaged files (an assertion on a length one
/// flipped byte changed: `props::every_bit_flip_of_a_data_file_is_refused_or_read`, and
/// `a_damaged_checkpoint_panic_is_an_error`, the `delta_log` fuzz target's find). Its panic is
/// this read's error, so the export's pass fails and the next one goes on, where its task
/// ended for good. Sound: a release build unwinds (`crate::panics`), the reader holds nothing
/// but `bytes` and no lock, and once it panicked it is dropped, never asked again. Only the
/// reader's own steps are inside: `each` is this module's code, and its panic stays a panic
/// (the fuzz targets find it). The panic hook still reports the reader's panic in the log.
/// Every reader of a table's Parquet files reads them here (a build's own tables too), under
/// `bounds`.
pub fn parquet_rows<T>(
    bytes: Bytes,
    each: impl FnMut(parquet::record::Row) -> Result<T>,
) -> Result<Vec<T>> {
    let limits = Limits {
        page: bounds::PAGE_BOUND,
        decoded: bounds::decoded_bound(bytes.len()),
    };
    parquet_rows_within(bytes, limits, each)
}

/// What `parquet_rows` holds a file to (`bounds`).
struct Limits {
    page: usize,
    decoded: u64,
}

fn parquet_rows_within<T>(
    bytes: Bytes,
    limits: Limits,
    mut each: impl FnMut(parquet::record::Row) -> Result<T>,
) -> Result<Vec<T>> {
    use parquet::file::reader::{FileReader, SerializedFileReader};
    use parquet::record::reader::RowIter;
    // (the schema's elements bound how deep it nests: the `parquet` crate builds it by a
    // recursion a level, on a thread whose stack holds `PARQUET_ELEMENTS` levels)
    let (n, footer) = parquet_elements(&bytes)?;
    ensure!(
        n <= PARQUET_ELEMENTS,
        "a Parquet schema of {n} elements, past the {PARQUET_ELEMENTS} it can have"
    );
    // (and each leaf's path is copied into it: at most its elements' names, the footer's bytes)
    ensure!(
        n.saturating_mul(footer) <= PARQUET_SCHEMA_BYTES,
        "a Parquet schema of {n} elements in a footer of {footer} bytes, past the \
         {PARQUET_SCHEMA_BYTES} its paths can take"
    );
    let file = bytes.clone();
    let open = std::thread::scope(|s| {
        let open = std::thread::Builder::new()
            .stack_size(PARQUET_STACK)
            .spawn_scoped(s, || parquet_step(|| SerializedFileReader::new(bytes)))?;
        open.join()
            .map_err(|_| anyhow::anyhow!("a Parquet file's reader ended"))
    })??;
    let r = open?;
    // (no page is read before every page's header is held to its bounds)
    bounds::check_pages(
        &file,
        r.metadata(),
        limits.page,
        &mut bounds::Budget::new(limits.decoded),
    )?;
    // (its readers of rows are built and read by a recursion a level too, on this thread)
    let depth = parquet_depth(r.metadata().file_metadata().schema());
    ensure!(
        depth <= PARQUET_DEPTH,
        "a Parquet schema nested {depth} levels, past the {PARQUET_DEPTH} it can be"
    );
    let mut rows = parquet_step(move || RowIter::from_file_into(Box::new(r)))?;
    let mut out = vec![];
    let mut budget = bounds::Budget::new(limits.decoded);
    // (on a panic the reader is dropped at once: nothing reads its half-made state)
    while let Some(row) = parquet_step(|| rows.next())? {
        let row = row?;
        budget.row(&row)?;
        out.push(each(row)?);
    }
    Ok(out)
}

/// The most elements a Parquet file's schema may have (this module's files have tens), and the
/// stack its reader is opened on: the `parquet` crate builds a schema by a recursion a level of
/// it, about 5 KB a level in a debug build, and a footer nesting 100000 groups (700 KB, within
/// any bound on a file's size) overflowed the stack, which aborts the process: no panic for
/// `parquet_step` to contain (code review of this change:
/// `a_parquet_schema_nested_past_its_bound_is_refused_before_it_is_read`). A schema nests no
/// deeper than its elements, so 4096 of them need about 20 MB; the stack is reserved, and only
/// what a file's schema uses of it is touched.
const PARQUET_ELEMENTS: usize = 4096;
const PARQUET_STACK: usize = 64 << 20;
/// What a schema's paths may take as the `parquet` crate builds it: it copies a leaf's whole
/// path into the leaf, so a schema's elements times its footer's bytes (every name is in the
/// footer) bound it (a second code review of this change:
/// `a_parquet_schema_whose_paths_would_outgrow_its_bound_is_refused_before_it_is_built`; this
/// module's files are tens of elements in footers of kilobytes).
const PARQUET_SCHEMA_BYTES: usize = 256 << 20;
/// How deep a schema may nest (this module's nest 4 deep): its readers of rows are built and
/// read by a recursion a level too, on the caller's stack.
const PARQUET_DEPTH: usize = 64;

/// How many elements the schema in a Parquet file's footer has, read as the `parquet` crate
/// reads it: the footer's `FileMetaData` (thrift's compact encoding) begins with its version
/// (field 1, an i32) and then the schema (field 2, a list of structs), as every writer puts
/// them; a footer that does not is refused. The crate reads the same bytes the same way, so its
/// schema has these many elements.
fn parquet_elements(file: &[u8]) -> Result<(usize, usize)> {
    footer_elements(file).context(
        "not a Parquet file, or one whose footer does not begin with its version and schema",
    )
}

/// `parquet_elements`, by the bytes alone (no allocation: Kani's, `proofs`), with the
/// footer's length.
fn footer_elements(file: &[u8]) -> Option<(usize, usize)> {
    let n = file.len();
    if n < 12 || file[n - 4..] != *b"PAR1" || file[..4] != *b"PAR1" {
        return None;
    }
    let len = u32::from_le_bytes([file[n - 8], file[n - 7], file[n - 6], file[n - 5]]) as usize;
    let mut b = file.get((n - 8).checked_sub(len)?..n - 8)?.iter().copied();
    let varint = |b: &mut dyn Iterator<Item = u8>| -> Option<u64> {
        let mut v = 0u64;
        for shift in (0..64).step_by(7) {
            let byte = b.next()?;
            v |= u64::from(byte & 0x7f) << shift;
            if byte & 0x80 == 0 {
                return Some(v);
            }
        }
        None
    };
    // (field 1, delta 1, an i32; field 2, delta 1, a list)
    (b.next()? == 0x15).then_some(())?;
    varint(&mut b)?;
    (b.next()? == 0x19).then_some(())?;
    let head = b.next()?;
    // (a list of no elements, as some writers put it)
    if head == 0 {
        return Some((0, len));
    }
    // (of structs)
    (head & 0x0f == 12).then_some(())?;
    let n = match head >> 4 {
        15 => usize::try_from(i32::try_from(varint(&mut b)?).ok()?).ok()?,
        n => usize::from(n),
    };
    Some((n, len))
}

/// How deep a schema nests (its root 0, a leaf under it 1), walked without a recursion.
fn parquet_depth(root: &parquet::schema::types::Type) -> usize {
    let mut todo = vec![(root, 0)];
    let mut deepest = 0;
    while let Some((t, depth)) = todo.pop() {
        deepest = deepest.max(depth);
        if t.is_group() {
            todo.extend(t.get_fields().iter().map(|f| (f.as_ref(), depth + 1)));
        }
    }
    deepest
}

/// One step of the `parquet` crate's reader (`parquet_rows`), its panic an error.
fn parquet_step<T>(step: impl FnOnce() -> T) -> Result<T> {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(step)).map_err(|p| {
        let why = (p.downcast_ref::<&str>().map(|s| s.to_string()))
            .or_else(|| p.downcast_ref::<String>().cloned())
            .unwrap_or_default();
        anyhow::anyhow!("a damaged Parquet file: its reader failed ({why})")
    })
}

/// The rows of a Parquet file this module wrote (`write_rows`), or why it is none.
pub fn rows_of(bytes: Bytes) -> Result<Vec<Row>> {
    rows_of_n(bytes, None)
}

/// The rows of a Parquet file, with at most `cols` promoted columns (Iceberg data files append
/// partition columns after the promoted ones; a reader of the envelope keeps only the promoted
/// columns).
pub(crate) fn rows_of_n(bytes: Bytes, cols: Option<usize>) -> Result<Vec<Row>> {
    use parquet::record::{Field, RowAccessor};
    parquet_rows(bytes, |row| {
        let s = |i| -> Result<String> { Ok(row.get_string(i)?.clone()) };
        let b = |i| -> Result<Vec<u8>> { Ok(row.get_bytes(i)?.data().to_vec()) };
        let l = |i| -> Result<u64> { Ok(row.get_long(i)? as u64) };
        Ok(Row {
            stream: s(0)?,
            writer: s(1)?,
            epoch: l(2)?,
            seq: l(3)?,
            event_time_us: l(4)?,
            accept_ms: l(5)?,
            key: b(6)?,
            payload: b(7)?,
            cols: (row.get_column_iter().skip(8))
                .take(cols.unwrap_or(usize::MAX))
                .map(|(_, f)| -> Result<Option<Val>> {
                    Ok(match f {
                        Field::Str(s) => Some(Val::Str(s.clone())),
                        Field::Long(l) => Some(Val::Long(*l)),
                        Field::Double(d) => Some(Val::Double(*d)),
                        // (elements are strings in a file of this module's, `schema`: any
                        // other is not one, and was rendered by the `parquet` crate, which panics
                        // on a timestamp out of chrono's range)
                        Field::ListInternal(l) => Some(Val::List(
                            (l.elements().iter())
                                .map(|e| match e {
                                    Field::Str(s) => Ok(s.clone()),
                                    other => bail!("a list element {other:?}, not a string"),
                                })
                                .collect::<Result<_>>()?,
                        )),
                        Field::MapInternal(m) => Some(Val::Map(
                            (m.entries().iter())
                                .map(|(k, v)| {
                                    let text = |f: &Field| match f {
                                        Field::Str(s) => Some(s.clone()),
                                        _ => None,
                                    };
                                    (text(k).unwrap_or_default(), text(v))
                                })
                                .collect(),
                        )),
                        _ => None,
                    })
                })
                .collect::<Result<_>>()?,
            messages: vec![],
        })
    })
}

/// What a reader of the table at `url` reads: every live file's rows, each with the file's
/// partition (a check, and the acceptance scenarios' reader where they do not run DuckDB).
pub async fn scan(url: &str) -> Result<Vec<(Part, Row)>> {
    let x = Exporter::open(&serde_json::from_value(serde_json::json!({ "url": url }))?)?;
    let table = x.read_log_table(&x.prefix).await?;
    let mut out = vec![];
    for (path, f) in &table.files {
        let layout = table.layout.as_ref().context("a table with no metaData")?;
        let part = Part::of_path(path, layout).map_err(anyhow::Error::msg)?;
        for r in x.read_file(&x.prefix, path, f.size).await? {
            out.push((part.clone(), r));
        }
    }
    Ok(out)
}

/// The live files of the table at `url`, by their paths in it (as its adds name them).
pub async fn live_files(url: &str) -> Result<Vec<String>> {
    let x = Exporter::open(&serde_json::from_value(serde_json::json!({ "url": url }))?)?;
    Ok(x.read_log_table(&x.prefix)
        .await?
        .files
        .into_keys()
        .collect())
}

impl<X: Ext> Exporter<X> {
    /// The table as its log says: from the newest checkpoint in `_delta_log/` (if any), then
    /// each commit after it in order (`Table::apply`). `_last_checkpoint`, for other readers,
    /// is not read: a writer of an older version may have put it last, or its checkpoint may be
    /// gone (review of an earlier change).
    pub async fn read_log_table(&self, prefix: &Path) -> Result<Table> {
        let dir = prefix.clone().join("_delta_log");
        let listed = self.list_objects(&dir).await?;
        let mut versions: Vec<(u64, Path)> = vec![];
        let mut checkpoints: Vec<(u64, Path)> = vec![];
        let mut other: Vec<u64> = vec![];
        for m in &listed {
            let rel = (m.location.prefix_match(&dir))
                .with_context(|| format!("{}: listed outside {dir}", m.location))?;
            let rel: String = rel
                .map(|p| p.as_ref().to_string())
                .collect::<Vec<_>>()
                .join("/");
            match delta::parse_log_path(&rel) {
                Some(delta::LogFile::Commit(v)) => versions.push((v, m.location.clone())),
                Some(delta::LogFile::ClassicCheckpoint(v)) => {
                    checkpoints.push((v, m.location.clone()))
                }
                Some(delta::LogFile::UuidCheckpoint(v))
                | Some(delta::LogFile::MultipartCheckpoint(v)) => other.push(v),
                Some(
                    delta::LogFile::Crc(_)
                    | delta::LogFile::StagedCommit(_)
                    | delta::LogFile::CompactedCommit(_, _),
                )
                | None => {}
            }
        }
        versions.sort();
        checkpoints.sort();
        let mut table = Table::default();
        if let Some((v, at)) = checkpoints.pop() {
            let (_, bytes) = (self.get_object(&at, 1 << 30).await?)
                .with_context(|| format!("{at}: gone while read"))?;
            table = Table::of_checkpoint(bytes, v).with_context(|| format!("{at}"))?;
        }
        let from = table.next;
        // (a UUID or multi-part checkpoint is passed over where the commits it covers since the
        // replay's start are all listed; else the replay would need it, and it is refused)
        for &v in other.iter().filter(|&&v| v >= from) {
            ensure!(
                (from..=v).all(|n| versions.binary_search_by_key(&n, |(x, _)| *x).is_ok()),
                "the Delta log at {prefix} has a UUID or multi-part checkpoint at version {v}, \
                 and not every commit up to it: this node reads classic single-file checkpoints"
            );
        }
        for (v, path) in versions.into_iter().filter(|(v, _)| *v >= from) {
            ensure!(
                v == table.next,
                "the Delta log has no version {}",
                table.next
            );
            let (_, bytes) = (self.get_object(&path, 1 << 30).await?)
                .with_context(|| format!("{path}: gone while read"))?;
            table.apply(&bytes).with_context(|| format!("{path}"))?;
        }
        Ok(table)
    }
}

/// The codecs: a partition's directory, a Delta commit and a Parquet file read back as written,
/// and damage refused.
#[cfg(test)]
mod props {
    use super::*;
    use proptest::prelude::*;

    /// Why (E3, mutants of an earlier change): the Bloom filter is the trace_id column's, a table promoting
    /// it alone gets one, and a column of another name none.
    #[test]
    fn only_a_column_named_trace_id_gets_a_bloom_filter() {
        use parquet::file::reader::{FileReader, SerializedFileReader};
        for (name, bloom) in [("trace_id", true), ("span_id", false)] {
            let col = Column {
                name: name.into(),
                from: Source::Json("/t".into()),
                kind: Kind::String,
            };
            let row = Row {
                stream: "s".into(),
                writer: "w".into(),
                epoch: 1,
                seq: 0,
                event_time_us: 0,
                accept_ms: 0,
                key: vec![],
                payload: vec![],
                cols: vec![Some(Val::Str("ab".into()))],
                messages: vec![],
            };
            let bytes = Bytes::from(write_rows(&[row], &[col], 1).unwrap());
            let r = SerializedFileReader::new(bytes).unwrap();
            let schema = r.metadata().file_metadata().schema_descr();
            let i = (0..schema.num_columns()).find(|&i| schema.column(i).name() == name);
            let chunk = r.metadata().row_group(0).column(i.unwrap());
            assert_eq!(chunk.bloom_filter_offset().is_some(), bloom, "{name}");
        }
    }

    /// A key's partition value: any value as `key_value` says it, the overflow's, or null.
    fn value() -> impl Strategy<Value = Option<String>> {
        prop_oneof![
            ".{0,8}".prop_map(|v| Some(key_value(&v))),
            Just(Some(OTHER.to_string())),
            Just(None),
        ]
    }

    fn part() -> impl Strategy<Value = Part> {
        (
            ".{0,12}",
            prop::option::of(value()),
            "[0-9]{4}-[0-9]{2}-[0-9]{2}",
            prop::option::of(0u8..24),
        )
            .prop_map(|(topic, key, dt, hr)| Part {
                topic,
                key: key.map(|v| ("sym".to_string(), v)),
                dt,
                hr,
            })
    }

    fn layout(p: &Part) -> Layout {
        Layout {
            key: p.key.as_ref().map(|k| k.0.clone()),
            hour: p.hr.is_some(),
        }
    }

    fn config(l: &Layout) -> ExportConfig {
        let mut c: ExportConfig =
            serde_json::from_value(serde_json::json!({"url": "memory:///"})).unwrap();
        c.hour = l.hour;
        c.key = (l.key.clone()).map(|name| KeyConfig {
            name,
            from: Source::DedupKey,
            hash: None,
        });
        c
    }

    /// Why (E4): an operator's `kind: map` column (on every build) is typed in the
    /// table's schema as Delta's `map<string, string>` of nullable values, so a reader of the
    /// table takes it as one; the table it makes is one this export fits.
    #[test]
    fn a_map_column_is_typed_as_delta_s_map() {
        let mut o = config(&Layout {
            key: None,
            hour: false,
        });
        o.columns = vec![Column {
            name: "m".into(),
            from: Source::DedupKey,
            kind: Kind::Map,
        }];
        let schema: serde_json::Value = serde_json::from_str(&o.schema_string()).unwrap();
        let m = (schema["fields"].as_array().unwrap().iter())
            .find(|f| f["name"] == "m")
            .unwrap();
        let want = serde_json::json!({
            "type": "map", "keyType": "string", "valueType": "string", "valueContainsNull": true,
        });
        assert_eq!(m["type"], want);
        let table = Table {
            layout: Some(o.layout()),
            schema: Some(o.schema_string()),
            ..Table::default()
        };
        assert!(o.fits(&table).is_ok());
    }

    fn add() -> impl Strategy<Value = (Part, u64, u64, u64)> {
        // (a size is a Delta long, `delta_long`)
        (part(), 0..=i64::MAX as u64, any::<u64>(), any::<u64>())
    }

    fn add_of(p: &Part, n: usize, size: u64, accept: u64, epoch: u64) -> Action {
        Action {
            add: Some(Add {
                path: uri(&format!("{}/0-1-0-{n}_0.parquet", p.dir())),
                partition_values: p.values(),
                size,
                modification_time: 1,
                data_change: true,
                tags: BTreeMap::from([
                    ("maxAcceptMs".into(), accept.to_string()),
                    ("maxEpoch".into(), epoch.to_string()),
                ]),
            }),
            ..Default::default()
        }
    }

    fn first(l: &Layout) -> Vec<Action> {
        vec![
            Action {
                protocol: Some(Protocol {
                    min_reader_version: 1,
                    min_writer_version: 2,
                }),
                ..Default::default()
            },
            Action {
                meta: Some(Meta {
                    id: "t".into(),
                    name: None,
                    description: None,
                    format: Format {
                        provider: "parquet".into(),
                        options: BTreeMap::new(),
                    },
                    schema_string: config(l).schema_string(),
                    partition_columns: l.columns(),
                    configuration: BTreeMap::new(),
                    created_time: None,
                }),
                ..Default::default()
            },
        ]
    }

    proptest! {
        /// Why: a stream's name is a partition's directory, read back by every engine (and by
        /// the node's replay, which refuses an add whose path is not its partition). Any name
        /// round-trips, and a directory is read only in the form `escape` writes: anything
        /// else (a needless or lower-case escape, one cut short, a byte no escape writes) is
        /// refused, so one value has one directory.
        #[test]
        fn a_partition_value_round_trips_and_only_its_escape_reads(v in ".{0,16}", junk in "[%a-zA-Z0-9=/ .]{0,8}") {
            prop_assert_eq!(unescape(&escape(&v)).unwrap(), v.clone());
            if let Ok(back) = unescape(&junk) {
                prop_assert_eq!(escape(&back), junk);
            }
        }

        /// Why: an add's path says its partition, and the replay refuses one that does not:
        /// any partition's path reads back as it, and a path damaged anywhere (a byte flipped
        /// or cut) reads as no partition or as one whose own path it is.
        #[test]
        fn a_file_s_path_reads_back_as_its_partition_and_damage_is_refused(p in part(), at in any::<prop::sample::Index>(), x in 1u8..255) {
            let l = layout(&p);
            let path = uri(&format!("{}/1-2-0-3_0.parquet", p.dir()));
            prop_assert_eq!(Part::of_path(&path, &l).unwrap(), p.clone());
            let other_hour = Layout { hour: !l.hour, ..l.clone() };
            prop_assert!(Part::of_path(&path, &other_hour).is_err());
            let other_key = Layout { key: if l.key.is_some() { None } else { Some("sym".into()) }, ..l.clone() };
            prop_assert!(Part::of_path(&path, &other_key).is_err());
            let i = at.index(path.len());
            let mut d = path.clone().into_bytes();
            d[i] ^= x;
            for bad in [String::from_utf8_lossy(&d).to_string(), path[..i].to_string()] {
                if let Ok(q) = Part::of_path(&bad, &l) {
                    prop_assert!(bad.starts_with(&format!("{}/", uri(&q.dir()))), "{} read as {:?}", bad, q);
                }
            }
        }

        /// Why: the table is its log, replayed at every start: the files, removes and
        /// watermarks committed are what the replay holds, version by version.
        #[test]
        fn a_delta_log_replays_to_what_was_committed(adds in prop::collection::vec(add(), 0..6), gone in prop::collection::vec(any::<prop::sample::Index>(), 0..3), wms in prop::collection::vec(("[a-z]{1,3}", 0..=i64::MAX as u64), 0..4), hour: bool, keyed: bool) {
            let l = Layout { key: keyed.then(|| "sym".to_string()), hour };
            let mut t = Table::default();
            t.apply(&encode(&first(&l))).unwrap();
            let adds: Vec<_> = adds.into_iter().map(|(mut p, s, a, e)| {
                p.hr = p.hr.filter(|_| hour).or(hour.then_some(7));
                p.key = if keyed { Some(p.key.unwrap_or(("sym".into(), None))) } else { None };
                (p, s, a, e)
            }).collect();
            let mut actions: Vec<Action> = adds.iter().enumerate().map(|(n, (p, s, a, e))| add_of(p, n, *s, *a, *e)).collect();
            let mut want = BTreeMap::new();
            for (n, (p, s, a, e)) in adds.iter().enumerate() {
                let path = uri(&format!("{}/0-1-0-{n}_0.parquet", p.dir()));
                want.insert(path, File { topic: p.topic.clone(), size: *s, max_accept_ms: *a, max_epoch: *e, min_epoch: 0 });
            }
            let mut next = 1;
            if !actions.is_empty() {
                t.apply(&encode(&actions)).unwrap();
                next += 1;
            }
            actions.clear();
            let mut removed = BTreeMap::new();
            for g in &gone {
                if want.is_empty() {
                    break;
                }
                let path = want.keys().nth(g.index(want.len())).unwrap().clone();
                want.remove(&path);
                removed.insert(path.clone(), 9);
                actions.push(Action { remove: Some(Remove { path, deletion_timestamp: 9, data_change: true }), ..Default::default() });
            }
            let mut txns = HashMap::new();
            for (app, v) in &wms {
                txns.insert(app.clone(), *v);
                actions.push(Action { txn: Some(Txn { app_id: app.clone(), version: *v, last_updated: None }), ..Default::default() });
            }
            if !actions.is_empty() {
                t.apply(&encode(&actions)).unwrap();
                next += 1;
            }
            prop_assert_eq!(t.next, next);
            prop_assert_eq!(t.layout, Some(l));
            prop_assert_eq!(&t.files, &want);
            prop_assert_eq!(&t.removed, &removed);
            prop_assert_eq!(&t.txns, &txns);
            for line in encode(&actions).split(|&c| c == b'\n').filter(|l| !l.is_empty()) {
                let back: Action = serde_json::from_slice(line).unwrap();
                prop_assert!(actions.contains(&back));
            }
        }

        /// Why: a commit damaged is refused whole, never applied in part: one cut anywhere but
        /// at its end, an add whose path is not its partition or without its tags, a protocol
        /// this node does not write, and a schema partitioned otherwise.
        #[test]
        fn a_damaged_commit_is_refused_whole(p in part(), cut in any::<prop::sample::Index>()) {
            let mut t = Table::default();
            let l = Layout { key: None, hour: false };
            t.apply(&encode(&first(&l))).unwrap();
            let p = Part { hr: None, key: None, ..p };
            let good = encode(&[add_of(&p, 0, 1, 2, 3)]);
            let i = cut.index(good.len() - 1);
            prop_assert!(t.clone().apply(&good[..i]).is_err(), "cut at {}", i);
            let mut wrong = add_of(&p, 0, 1, 2, 3);
            wrong.add.as_mut().unwrap().partition_values.insert("dt".into(), Some("1999-01-01x".into()));
            prop_assert!(t.clone().apply(&encode(&[wrong])).is_err());
            let mut untagged = add_of(&p, 0, 1, 2, 3);
            untagged.add.as_mut().unwrap().tags.clear();
            prop_assert!(t.clone().apply(&encode(&[untagged])).is_err());
            let mut newer = first(&l);
            newer[0].protocol.as_mut().unwrap().min_reader_version = 3;
            prop_assert!(Table::default().apply(&encode(&newer)).is_err());
            prop_assert!(Table::default().apply(&encode(&first(&l)[1..])).is_err(), "no protocol first");
            let (hourly, keyed) = (Layout { hour: true, ..l.clone() }, Layout { key: Some("sym".into()), ..l.clone() });
            prop_assert!(t.clone().apply(&encode(&first(&hourly)[1..])).is_err());
            prop_assert!(t.clone().apply(&encode(&first(&keyed)[1..])).is_err());
            prop_assert!(Table::default().apply(&encode(&[add_of(&p, 0, 1, 2, 3)])).is_err(), "an add before metaData");
            let before = t.clone();
            let bad = [good.clone(), br#"{"add":1}"#.to_vec(), vec![b'\n']].concat();
            prop_assert!(t.apply(&bad).is_err());
            prop_assert_eq!(t, before);
        }

        /// Why: a file holds the envelope as read; any rows come back as written, and a file
        /// cut short is refused.
        #[test]
        fn a_parquet_file_round_trips_and_a_cut_one_is_refused(rows in prop::collection::vec((".{0,6}", "[a-z]{0,4}", any::<u64>(), any::<u64>(), any::<u64>(), any::<u64>(), prop::collection::vec(any::<u8>(), 0..8), prop::collection::vec(any::<u8>(), 0..40), (prop::option::of(".{0,4}"), prop::option::of(any::<i64>()), prop::option::of(-1e9f64..1e9), prop::option::of(prop::collection::vec((".{0,4}", prop::option::of(".{0,4}")), 0..4)))), 1..20), cut in any::<prop::sample::Index>()) {
            // (and a map column, E4's attributes: null, empty, or members whose values may be null)
            let cols: Vec<Column> = [("s", Kind::String), ("l", Kind::Long), ("d", Kind::Double), ("m", Kind::Map)]
                .map(|(n, kind)| Column { name: n.into(), from: Source::DedupKey, kind }).to_vec();
            let rows: Vec<Row> = rows.into_iter().map(|(stream, writer, epoch, seq, event_time_us, accept_ms, key, payload, (s, l, d, m))| Row {
                stream, writer, epoch, seq, event_time_us, accept_ms, key, payload,
                cols: vec![s.map(Val::Str), l.map(Val::Long), d.map(Val::Double), m.map(Val::Map)],
                messages: vec![],
            }).collect();
            let file = write_rows(&rows, &cols, 1).unwrap();
            prop_assert_eq!(rows_of(Bytes::from(file.clone())).unwrap(), rows);
            let i = cut.index(file.len());
            prop_assert!(rows_of(Bytes::from(file[..i].to_vec())).is_err());
        }
    }

    #[test]
    fn a_damaged_checkpoint_panic_is_an_error() {
        let l = Layout {
            key: None,
            hour: false,
        };
        let mut t = Table::default();
        t.apply(&encode(&first(&l))).unwrap();
        let part = Part {
            topic: "t".into(),
            key: None,
            dt: "2020-01-01".into(),
            hr: None,
        };
        t.apply(&encode(&[add_of(&part, 0, 10, 2, 1)])).unwrap();
        let mut bytes = checkpoint(&t).unwrap();
        assert_eq!(bytes[12], 0);
        bytes[12] = 8;
        assert!(Table::of_checkpoint(Bytes::from(bytes), 0).is_err());
    }

    /// Why (review of this change): a data file is read by the same Parquet reader as a
    /// checkpoint (a compaction's merge), and a panic there
    /// ended the export's task for good, the node exporting nothing until it restarted. Every
    /// one-bit flip of a file is refused or read; none panics.
    #[test]
    fn every_bit_flip_of_a_data_file_is_refused_or_read() {
        let rows = [Row {
            stream: "t".into(),
            writer: "w".into(),
            epoch: 1,
            seq: 0,
            event_time_us: 0,
            accept_ms: 2,
            key: b"k".to_vec(),
            payload: b"{}".to_vec(),
            cols: vec![],
            messages: vec![],
        }];
        let file = write_rows(&rows, &[], 1).unwrap();
        assert_eq!(rows_of(Bytes::from(file.clone())).unwrap(), rows);
        for i in 0..file.len() {
            for bit in 0..8 {
                let mut damaged = file.clone();
                damaged[i] ^= 1 << bit;
                let _ = rows_of(Bytes::from(damaged));
            }
        }
    }

    /// A file is Parquet by both its ends (`footer_elements`): the `parquet` crate reads only
    /// its tail, so a file whose head is damaged is refused here, and one too short for both
    /// ends and a footer's length.
    #[test]
    fn a_parquet_file_is_refused_unless_both_its_ends_say_par1() {
        let file = nested_parquet(1);
        assert!(parquet_elements(&file).is_ok());
        for at in [0, 3, file.len() - 4, file.len() - 1] {
            let mut damaged = file.clone();
            damaged[at] ^= 1;
            assert!(parquet_elements(&damaged).is_err(), "byte {at}");
        }
        assert!(parquet_elements(b"PAR1\0\0\0\0PAR1").is_err());
        assert!(parquet_elements(b"PAR1PAR1").is_err());
    }

    /// A Parquet file of `schema`, one row group, each leaf column written by `leaf`.
    fn parquet_of(
        schema: &str,
        mut leaf: impl FnMut(usize, &mut parquet::column::writer::ColumnWriter),
    ) -> Vec<u8> {
        let schema = Arc::new(parquet::schema::parser::parse_message_type(schema).unwrap());
        let mut w =
            parquet::file::writer::SerializedFileWriter::new(vec![], schema, Default::default())
                .unwrap();
        let mut g = w.next_row_group().unwrap();
        let mut i = 0;
        while let Some(mut col) = g.next_column().unwrap() {
            leaf(i, col.untyped());
            col.close().unwrap();
            i += 1;
        }
        g.close().unwrap();
        w.into_inner().unwrap()
    }

    /// Why (code review of this change): a row is rendered by the `parquet` crate
    /// (`to_json_value`), which unwraps a timestamp out of chrono's range: a checkpoint of
    /// another writer, or one whose footer's type was damaged, panicked past the reader's
    /// boundary. It is refused.
    #[test]
    fn a_checkpoint_its_reader_cannot_render_is_refused() {
        use parquet::column::writer::ColumnWriter;
        let file = parquet_of(
            "message m { REQUIRED INT64 t (TIMESTAMP_MILLIS); }",
            |_, c| match c {
                ColumnWriter::Int64ColumnWriter(c) => {
                    c.write_batch(&[i64::MAX], None, None).unwrap();
                }
                _ => unreachable!(),
            },
        );
        assert!(Table::of_checkpoint(Bytes::from(file), 0).is_err());
    }

    /// Why (code review of this change): a list column's elements were rendered by the
    /// `parquet` crate (`to_json_value`, which panics on a timestamp out of chrono's range) and
    /// kept where they rendered as text. This module writes a list's elements as strings
    /// (`schema`); a file with any other is not one of its, and is refused.
    #[test]
    fn a_data_file_whose_list_holds_no_strings_is_refused() {
        use parquet::column::writer::ColumnWriter;
        use parquet::data_type::ByteArray;
        let schema = "message m {
            REQUIRED BYTE_ARRAY stream (UTF8); REQUIRED BYTE_ARRAY writer (UTF8);
            REQUIRED INT64 epoch; REQUIRED INT64 seq; REQUIRED INT64 event_time_us;
            REQUIRED INT64 accept_ms; REQUIRED BYTE_ARRAY key; REQUIRED BYTE_ARRAY payload;
            OPTIONAL group l (LIST) { REPEATED group list {
                REQUIRED INT64 element (TIMESTAMP_MILLIS); } }
        }";
        let file = parquet_of(schema, |i, c| match c {
            ColumnWriter::ByteArrayColumnWriter(c) => {
                c.write_batch(&[ByteArray::from("x")], None, None).unwrap();
            }
            ColumnWriter::Int64ColumnWriter(c) if i == 8 => {
                c.write_batch(&[i64::MAX], Some(&[2]), Some(&[0])).unwrap();
            }
            ColumnWriter::Int64ColumnWriter(c) => {
                c.write_batch(&[1], None, None).unwrap();
            }
            _ => unreachable!(),
        });
        assert!(rows_of(Bytes::from(file)).is_err());
    }

    /// Why (code review of this change): Delta types a file's size and times and a txn's
    /// version as long. A commit with one past `i64::MAX` was accepted, written to the next
    /// checkpoint as a negative long, and that checkpoint refused at every later start. It is
    /// refused, the table as it was; at `i64::MAX` it reads, and its table checkpoints and reads
    /// back (a checkpoint keeps no add's `modificationTime` or txn's `lastUpdated`: those two
    /// are refused past a long on read alone). `metaData.createdTime` too (a second review).
    #[test]
    fn a_commit_number_past_a_long_is_refused_without_changing_the_table() {
        let l = Layout {
            key: None,
            hour: false,
        };
        let part = Part {
            topic: "t".into(),
            key: None,
            dt: "2020-01-01".into(),
            hr: None,
        };
        let mut t = Table::default();
        t.apply(&encode(&first(&l))).unwrap();
        let mut add = add_of(&part, 0, 7771, 2, 1);
        add.add.as_mut().unwrap().modification_time = 7772;
        let txn = Action {
            txn: Some(Txn {
                app_id: "leader0:1:s:w:1".into(),
                version: 7773,
                last_updated: Some(7774),
            }),
            ..Default::default()
        };
        let mut live = t.clone();
        live.apply(&encode(&[add_of(&part, 1, 10, 2, 1)])).unwrap();
        let remove = Action {
            remove: Some(Remove {
                path: add_of(&part, 1, 10, 2, 1).add.unwrap().path,
                deletion_timestamp: 7775,
                data_change: true,
            }),
            ..Default::default()
        };
        let mut meta = first(&l).remove(1);
        meta.meta.as_mut().unwrap().created_time = Some(7776);
        let cases = [
            (&t, &meta, "7776"),
            (&t, &add, "7771"),
            (&t, &add, "7772"),
            (&t, &txn, "7773"),
            (&t, &txn, "7774"),
            (&live, &remove, "7775"),
        ];
        for (table, action, n) in cases {
            let line = String::from_utf8(encode(std::slice::from_ref(action))).unwrap();
            assert!(line.contains(n), "{line}");
            for past in [u64::MAX, i64::MAX as u64 + 1] {
                let mut got = table.clone();
                let bad = line.replace(n, &past.to_string());
                assert!(got.apply(bad.as_bytes()).is_err(), "{bad}");
                assert_eq!(&got, table);
            }
            let mut got = table.clone();
            got.apply(line.replace(n, &i64::MAX.to_string()).as_bytes())
                .unwrap();
            let back = Table::of_checkpoint(Bytes::from(checkpoint(&got).unwrap()), got.next - 1);
            assert_eq!(back.unwrap(), got, "{n}");
        }
    }

    /// A Parquet file whose footer's schema is a root and `depth` groups, one in the other,
    /// around one INT32 leaf: thrift's compact encoding, written by hand (the `parquet`
    /// crate's writer builds the schema by recursion too).
    fn nested_parquet(depth: usize) -> Vec<u8> {
        fn varint(out: &mut Vec<u8>, mut v: u64) {
            while v >= 0x80 {
                out.push(v as u8 | 0x80);
                v >>= 7;
            }
            out.push(v as u8);
        }
        let mut f = vec![0x15, 0x02]; // 1: version 1
        f.push(0x19); // 2: list<SchemaElement>
        f.push(0xfc);
        varint(&mut f, depth as u64 + 2);
        f.extend([0x48, 0x01, b'm', 0x15, 0x02, 0x00]); // the root: 4 name, 5 one child
        for _ in 0..depth {
            // 3 REQUIRED, 4 name, 5 one child
            f.extend([0x35, 0x00, 0x18, 0x01, b'g', 0x15, 0x02, 0x00]);
        }
        f.extend([0x15, 0x02, 0x25, 0x00, 0x18, 0x01, b'x', 0x00]); // 1 INT32, 3, 4
        f.extend([0x16, 0x00, 0x19, 0x0c, 0x00]); // 3: no rows, 4: no row groups, stop
        let mut file = b"PAR1".to_vec();
        file.extend(&f);
        file.extend((f.len() as u32).to_le_bytes());
        file.extend(b"PAR1");
        file
    }

    /// A Parquet file whose footer's schema is a root, one group named `name` bytes long, and
    /// `leaves` INT32 leaves under it (`nested_parquet`'s encoding).
    fn wide_parquet(name: usize, leaves: usize) -> Vec<u8> {
        fn varint(out: &mut Vec<u8>, mut v: u64) {
            while v >= 0x80 {
                out.push(v as u8 | 0x80);
                v >>= 7;
            }
            out.push(v as u8);
        }
        let mut f = vec![0x15, 0x02, 0x19, 0xfc];
        varint(&mut f, leaves as u64 + 2);
        f.extend([0x48, 0x01, b'm', 0x15, 0x02, 0x00]);
        f.extend([0x35, 0x00, 0x18]);
        varint(&mut f, name as u64);
        f.extend(std::iter::repeat_n(b'g', name));
        f.push(0x15);
        varint(&mut f, (leaves as u64) << 1);
        f.push(0x00);
        for _ in 0..leaves {
            f.extend([0x15, 0x02, 0x25, 0x00, 0x18, 0x01, b'x', 0x00]);
        }
        f.extend([0x16, 0x00, 0x19, 0x0c, 0x00]);
        let mut file = b"PAR1".to_vec();
        file.extend(&f);
        file.extend((f.len() as u32).to_le_bytes());
        file.extend(b"PAR1");
        file
    }

    /// Why (a second code review of this change): the `parquet` crate copies a leaf's whole
    /// path into it as it builds a schema, so a footer of 4000 leaves under one group of a
    /// 100 KB name took 400 MB, and a 3 MB footer about 10 GB. A schema's elements times its
    /// footer's bytes bound what that takes, and past `PARQUET_SCHEMA_BYTES` the file is refused
    /// before the reader builds it; the same schema with a short name reads.
    #[test]
    fn a_parquet_schema_whose_paths_would_outgrow_its_bound_is_refused_before_it_is_built() {
        let wide = rows_of(Bytes::from(wide_parquet(100_000, 3000)));
        assert!(format!("{:#}", wide.unwrap_err()).contains("past the"));
        assert!(
            rows_of(Bytes::from(wide_parquet(10, 3000)))
                .unwrap()
                .is_empty()
        );
    }

    /// Why (code review of this change): the `parquet` crate builds a file's schema by a
    /// recursion a level a group, unbounded: a footer of groups nested 100000 deep (700 KB,
    /// within any bound on a file's size) overflowed the stack, which aborts the process (no
    /// panic for the reader's boundary to contain). A schema nested past `PARQUET_DEPTH` is
    /// refused before the reader sees it; the same file nested a few levels reads.
    #[test]
    fn a_parquet_schema_nested_past_its_bound_is_refused_before_it_is_read() {
        let deep = Bytes::from(nested_parquet(100_000));
        assert!(rows_of(deep.clone()).is_err());
        assert!(Table::of_checkpoint(deep, 0).is_err());
        // (within the elements' bound, past the depth's: refused once the schema is built)
        let past = format!(
            "{:#}",
            rows_of(Bytes::from(nested_parquet(1000))).unwrap_err()
        );
        assert!(past.contains("nested 1001 levels"), "{past}");
        let file = nested_parquet(3);
        assert_eq!(parquet_elements(&file).unwrap().0, 5);
        let r = parquet::file::reader::SerializedFileReader::new(Bytes::from(file)).unwrap();
        use parquet::file::reader::FileReader;
        assert_eq!(parquet_depth(r.metadata().file_metadata().schema()), 4);
    }

    proptest! {
        /// Why: the count of a footer's schema elements is what bounds the `parquet` crate's
        /// recursion, so it must be the count the crate reads: a footer of any nesting counts
        /// as its elements, one with a version past 64 bits or no list of structs after its
        /// version counts as none, and an empty list as no elements.
        #[test]
        fn a_footer_s_schema_counts_as_the_parquet_crate_reads_it(depth in 0usize..300, cut in any::<prop::sample::Index>()) {
            let file = nested_parquet(depth);
            prop_assert_eq!(footer_elements(&file).map(|(n, _)| n), Some(depth + 2));
            let r = parquet::file::reader::SerializedFileReader::new(Bytes::from(file.clone())).unwrap();
            use parquet::file::reader::FileReader;
            prop_assert_eq!(r.metadata().file_metadata().schema_descr().root_schema().get_fields().len(), 1);
            prop_assert_eq!(parquet_depth(r.metadata().file_metadata().schema()), depth + 1);
            let i = cut.index(file.len());
            prop_assert!(footer_elements(&file[..i]).is_none_or(|_| i == file.len()));
            let wrap = |footer: &[u8]| {
                let mut f = b"PAR1".to_vec();
                f.extend(footer);
                f.extend((footer.len() as u32).to_le_bytes());
                f.extend(b"PAR1");
                f
            };
            let long = [vec![0x15], vec![0x80; 10], vec![0x01, 0x19, 0x1c]].concat();
            prop_assert_eq!(footer_elements(&wrap(&long)), None);
            prop_assert_eq!(footer_elements(&wrap(&[0x15, 0x02, 0x19, 0x00])), Some((0, 4)));
            prop_assert!(parquet_rows(Bytes::from(wrap(&[0x15, 0x02, 0x19, 0x00])), Ok).is_err());
            prop_assert_eq!(footer_elements(&wrap(&[0x15, 0x02, 0x19, 0x15])), None);
            prop_assert_eq!(footer_elements(&wrap(&[0x15, 0x02, 0x16, 0x1c])), None);
        }
    }

    #[test]
    fn a_checkpoint_at_the_last_version_is_refused() {
        let l = Layout {
            key: None,
            hour: false,
        };
        let mut t = Table::default();
        t.apply(&encode(&first(&l))).unwrap();
        let bytes = checkpoint(&t).unwrap();
        assert!(Table::of_checkpoint(Bytes::from(bytes), u64::MAX).is_err());
    }

    #[test]
    fn a_commit_at_the_last_version_is_refused_without_changing_the_table() {
        let l = Layout {
            key: None,
            hour: false,
        };
        let mut t = Table::default();
        t.apply(&encode(&first(&l))).unwrap();
        t.next = u64::MAX;
        let before = t.clone();
        let action = Action {
            txn: Some(Txn {
                app_id: "leader0:1:s:w:1".into(),
                version: 1,
                last_updated: None,
            }),
            ..Default::default()
        };
        assert!(t.apply(&encode(&[action])).is_err());
        assert_eq!(t, before);
    }

    proptest! {
        /// Why (E5): a checkpoint holds the table it was made of: a reader that starts from it
        /// finds the files, the removed ones, the watermarks, the partitions and the schema one
        /// that read every commit finds; one cut short is refused.
        #[test]
        fn a_checkpoint_reads_back_as_the_table_it_was_made_of(p in part(), adds in prop::collection::vec((0..i64::MAX as u64, any::<u64>(), any::<u64>()), 0..6), gone in prop::collection::vec(any::<bool>(), 6), txns in prop::collection::vec(("[a-z:]{1,6}", 0..i64::MAX as u64), 0..4), cut in any::<prop::sample::Index>(), flip in any::<prop::sample::Index>(), bit in 0u8..8) {
            let l = layout(&p);
            let mut t = Table::default();
            t.apply(&encode(&first(&l))).unwrap();
            let mut actions: Vec<Action> = (adds.iter().enumerate()).map(|(n, &(size, accept, epoch))| add_of(&p, n, size, accept, epoch)).collect();
            actions.extend(txns.iter().map(|(app, v)| Action { txn: Some(Txn { app_id: app.clone(), version: *v, last_updated: None }), ..Default::default() }));
            if !actions.is_empty() {
                t.apply(&encode(&actions)).unwrap();
            }
            let removes: Vec<Action> = (0..adds.len()).filter(|&n| gone[n]).map(|n| Action {
                remove: Some(Remove { path: uri(&format!("{}/0-1-0-{n}_0.parquet", p.dir())), deletion_timestamp: n as u64, data_change: true }),
                ..Default::default()
            }).collect();
            if !removes.is_empty() {
                t.apply(&encode(&removes)).unwrap();
            }
            let bytes = checkpoint(&t).unwrap();
            let back = Table::of_checkpoint(Bytes::from(bytes.clone()), t.next - 1).unwrap();
            prop_assert_eq!(&back, &t);
            let i = cut.index(bytes.len());
            prop_assert!(Table::of_checkpoint(Bytes::from(bytes[..i].to_vec()), t.next - 1).is_err());
            let mut damaged = bytes.clone();
            let i = flip.index(damaged.len());
            damaged[i] ^= 1 << bit;
            if let Ok(back) = Table::of_checkpoint(Bytes::from(damaged), t.next - 1) {
                let encoded = checkpoint(&back).unwrap();
                let again = Table::of_checkpoint(Bytes::from(encoded), t.next - 1).unwrap();
                prop_assert_eq!(again, back);
            }
        }
    }

    proptest! {
        /// Why: a writer log's watermark is a `txn` of its own: no two logs share an `appId`,
        /// whatever `:` their names hold, or one's restart skips or repeats the other's rows.
        #[test]
        fn a_log_s_watermark_is_its_own(p in prop::collection::vec("[a:]{0,2}", 3), e in 0u64..2) {
            // (the same text, cut into a stream and a writer at another `:`)
            let log = |stream: String, writer: String| LogId { stream, writer, epoch: e };
            let a = log(p[0].clone(), format!("{}:{}", p[1], p[2]));
            let b = log(format!("{}:{}", p[0], p[1]), p[2].clone());
            prop_assert_eq!(app_id(&a) == app_id(&b), a == b);
        }

        /// Why (E2): a key's value from an event is its partition's directory. No value
        /// traverses (its directory is never `.` or `..` and holds no `/`), none collides with
        /// another (one value one directory, read back as it), with the overflow's or with
        /// Hive's null, and a hashed key is one of its buckets.
        #[test]
        fn a_key_value_s_directory_neither_traverses_nor_collides(a in ".{0,10}", b in ".{0,10}", n in 1u32..64) {
            let (da, db) = (key_dir(Some(&key_value(&a))), key_dir(Some(&key_value(&b))));
            for d in [&da, &db] {
                let seg = format!("k={d}");
                prop_assert!(!seg.contains('/') && seg != "." && seg != "..");
                prop_assert!(d != OTHER && d != NULL_DIR);
            }
            prop_assert_eq!(da == db, a == b);
            prop_assert_eq!(unescape(&da).unwrap(), key_value(&a));
            let k = KeyConfig { name: "k".into(), from: Source::DedupKey, hash: Some(n) };
            let v: u32 = k.value(a.as_bytes(), None).map_or(0, |v| v.parse().unwrap());
            prop_assert!(a.is_empty() || v < n);
        }

        /// Why (E2): a value is taken from where the config says: the dedup key, a JSON pointer
        /// into the payload, a stored span's attribute; a payload that is not JSON, or does not
        /// hold it, gives none (null), and a column takes it as its type or is null.
        #[test]
        fn a_value_is_taken_where_its_source_says_or_is_null(sym in "[A-Z]{1,5}", price in -1e6f64..1e6, n: i64, key in "[a-z]{0,4}") {
            let doc = serde_json::json!({"s": sym, "p": price, "n": n.to_string(), "attributes": {"service.name": sym}});
            let take = |s: Source| s.take(key.as_bytes(), Some(&doc));
            prop_assert_eq!(take(Source::Json("/s".into())), Some(sym.clone().into()));
            prop_assert_eq!(take(Source::Json("/none".into())), None);
            prop_assert_eq!(take(Source::DedupKey), (!key.is_empty()).then(|| key.clone().into()));
            prop_assert_eq!(Source::Json("/s".into()).take(b"", None), None);
            prop_assert_eq!(Kind::Double.of(&doc["p"]), Some(Val::Double(price)));
            prop_assert_eq!(Kind::Long.of(&doc["n"]), Some(Val::Long(n)), "a number in a string");
            prop_assert_eq!(Kind::Long.of(&doc["s"]), None);
            prop_assert_eq!(Kind::String.of(&doc["p"]), Some(Val::Str(doc["p"].to_string())));
            // (a map column: an object's members, each value as text, null as null; E4)
            let m = serde_json::json!({"a": sym, "b": n, "c": null, "d": {"e": 1}});
            let want = vec![("a".into(), Some(sym.clone())), ("b".into(), Some(n.to_string())), ("c".into(), None), ("d".into(), Some(r#"{"e":1}"#.into()))];
            prop_assert_eq!(Kind::Map.of(&m), Some(Val::Map(want)));
            prop_assert_eq!(Kind::Map.of(&doc["s"]), None);
            let k = KeyConfig { name: "k".into(), from: Source::Json("/s".into()), hash: None };
            prop_assert_eq!(k.value(b"", Some(&doc)), Some(sym));
        }
    }

    /// Why (E2): names a column cannot take are refused at the start, and a table made with
    /// another key, hour or columns is refused by its metaData, never written otherwise.
    #[test]
    fn a_config_s_columns_are_checked_and_fixed_for_a_table() {
        // (E5's defaults, as the docs say them: a merge at 10 small files, a checkpoint every 10
        // commits)
        let d: ExportConfig =
            serde_json::from_value(serde_json::json!({"url": "memory:///"})).unwrap();
        assert_eq!((d.compact_files, d.checkpoint_interval), (10, 10));
        // (review of an earlier change: a list of hashes names rows of a messages table, otel_traces' own)
        let mut c = config(&Layout {
            key: Some("sym".into()),
            hour: false,
        });
        assert!(c.check().is_ok());
        for bad in ["dt", "payload", "9x", "Sym", "a-b", ""] {
            let mut d = c.clone();
            d.key.as_mut().unwrap().name = bad.into();
            assert!(d.check().is_err(), "{bad}");
        }
        c.columns.push(Column {
            name: "sym".into(),
            from: Source::DedupKey,
            kind: Kind::Long,
        });
        assert!(c.check().is_err(), "a name twice");
        c.columns[0].name = "price".into();
        c.key.as_mut().unwrap().hash = Some(0);
        assert!(c.check().is_err(), "no bucket");
        c.key.as_mut().unwrap().hash = Some(8);
        assert!(c.check().is_ok());
        assert!(
            c.schema_string()
                .contains(r#""name":"price","nullable":true,"type":"long""#)
        );
        for (kind, t) in [(Kind::String, "string"), (Kind::Double, "double")] {
            c.columns[0].kind = kind;
            let field = format!(r#""name":"price","nullable":true,"type":"{t}""#);
            assert!(c.schema_string().contains(&field), "{t}");
        }
        assert_eq!(c.layout().columns(), ["topic", "sym", "dt"]);
        assert!(Layout::of_columns(&["topic".into(), "payload".into(), "dt".into()]).is_err());
        let json = r#"{"url":"memory:///","key":{"name":"s","from":{"json":"/s"},"hash":4},"columns":[{"name":"p","from":"dedup_key","type":"double"}]}"#;
        let parsed: ExportConfig = serde_json::from_str(json).unwrap();
        assert_eq!(parsed.key.unwrap().from, Source::Json("/s".into()));
        assert_eq!(parsed.columns[0].kind, Kind::Double);
        assert_eq!(parsed.max_open_partitions, 1024);
        let d = (
            parsed.timeout_ms,
            parsed.interval_ms,
            parsed.target_file_bytes,
        );
        assert_eq!(d, (10_000, 5_000, 128 << 20), "the documented defaults");
        assert_eq!(
            (parsed.max_delay_ms, parsed.compact_grace_ms),
            (300_000, 60_000)
        );
        c.columns[0].name = "p_1".into();
        assert!(c.check().is_ok(), "digits and _ after the first");
        c.columns[0].from = Source::Json("price".into());
        assert!(c.check().is_err(), "a JSON pointer that is not one");
        c.columns[0].from = Source::Json("/price".into());
        c.key.as_mut().unwrap().from = Source::Json("sym".into());
        assert!(c.check().is_err(), "the key's too");
    }

    /// Why: a row's day and hour are its partition; the calendar is computed here, not taken
    /// from a library: the epoch, leap days, a century not a leap year and one that is.
    #[test]
    fn a_day_and_hour_are_the_calendar_s() {
        let us = |s: u64| s * 1_000_000;
        assert_eq!(day_hour(0), ("1970-01-01".into(), 0));
        assert_eq!(day_hour(us(951_782_400)), ("2000-02-29".into(), 0));
        assert_eq!(day_hour(us(951_868_799)), ("2000-02-29".into(), 23));
        assert_eq!(day_hour(us(4_107_542_400)), ("2100-03-01".into(), 0));
        assert_eq!(
            day_hour(us(1_796_428_800 + 3600 * 13)),
            ("2026-12-05".into(), 13)
        );
        assert_eq!(version_of("00000000000000000012.json"), Some(12));
        assert!(unescape("%41").is_err(), "a plain byte escaped");
        assert_eq!(key_value("_other"), "__other", "no value is the overflow's");
        assert_eq!(key_value("BTC"), "BTC");
        // (an empty value is null, as every engine reads an empty partition value)
        let k = KeyConfig {
            name: "k".into(),
            from: Source::Json("/s".into()),
            hash: None,
        };
        assert_eq!(k.value(b"", Some(&serde_json::json!({ "s": "" }))), None);
        let log = |s: &str, w: &str| LogId {
            stream: s.into(),
            writer: w.into(),
            epoch: 1,
        };
        assert_ne!(
            app_id(&log("x:y", "z")),
            app_id(&log("x", "y:z")),
            "one watermark a log"
        );
        let keyed = Layout {
            key: Some("k".into()),
            hour: false,
        };
        let path = |v: &str| format!("topic=s/k={v}/dt=2026-12-06/0.parquet");
        assert!(
            Part::of_path(&path("_x"), &keyed).is_err(),
            "a value no partition writes"
        );
        assert!(
            Part::of_path(&path("__x"), &keyed).is_ok()
                && Part::of_path(&path(OTHER), &keyed).is_ok()
        );
        assert!(unescape("%2F").is_ok());
        let p = Part {
            topic: "s".into(),
            key: Some(("k".into(), None)),
            dt: "2026-12-06".into(),
            hr: Some(7),
        };
        let v = |s: &str| Some(s.to_string());
        let want = [
            ("topic", v("s")),
            ("k", None),
            ("dt", v("2026-12-06")),
            ("hr", v("07")),
        ];
        assert_eq!(p.values(), want.map(|(k, v)| (k.to_string(), v)).into());
        let hourly = Layout {
            key: None,
            hour: true,
        };
        assert!(Part::of_path("topic=s/dt=2026-12-06/hr=07/0.parquet", &hourly).is_ok());
        for bad in [
            "hr=7/0.parquet",
            "hr=+1/0.parquet",
            "hr=24/0.parquet",
            "hr=07/0.parquet/1.parquet",
            "hr=07/0.txt",
            "hr=07/a%20.parquet",
        ] {
            let path = format!("topic=s/dt=2026-12-06/{bad}");
            assert!(Part::of_path(&path, &hourly).is_err(), "{bad}");
        }
        assert!(Layout::of_columns(&["x".into(), "dt".into()]).is_err());
        for bad in [
            "12.json",
            "0000000000000000001x.json",
            "00000000000000000012.crc",
        ] {
            assert_eq!(version_of(bad), None);
        }
    }

    /// Why: Delta logs written by delta-rs omit the trailing newline, and checkpoint rows may
    /// put adds before metaData (Kernel/delta-rs). Both are accepted; truncated or malformed
    /// lines and protocol features this node cannot apply are refused whole.
    #[test]
    fn a_commit_without_a_final_newline_and_reordered_checkpoint_rows_read_back() {
        let l = Layout {
            key: None,
            hour: false,
        };
        let p = Part {
            topic: "s".into(),
            key: None,
            dt: "2026-12-06".into(),
            hr: None,
        };
        let mut t = Table::default();
        t.apply(&encode(&first(&l))).unwrap();
        let add = add_of(&p, 0, 10, 20, 1);
        let good = encode(std::slice::from_ref(&add));
        assert_eq!(good.last(), Some(&b'\n'));
        // (as delta-rs writes it: commitInfo first, no final newline)
        let mut no_nl = b"{\"commitInfo\":{\"timestamp\":1}}\n".to_vec();
        no_nl.extend_from_slice(&good[..good.len() - 1]);
        let mut a = t.clone();
        a.apply(&no_nl).unwrap();
        let mut b = t.clone();
        b.apply(&good).unwrap();
        assert_eq!(a, b);
        for i in 0..good.len() - 1 {
            assert!(t.clone().apply(&good[..i]).is_err(), "cut at {i}");
        }
        // A commit with only commitInfo is a no-op version, not a parse error.
        let mut c = a.clone();
        c.apply(b"{\"commitInfo\":{\"timestamp\":1,\"operation\":\"WRITE\"}}\n")
            .unwrap();
        assert_eq!(c.next, a.next + 1);
        assert_eq!(c.files, a.files);
        // Checkpoint rows with adds/removes/txns before metaData and protocol.
        let mut actions = checkpoint_table_actions(&a).unwrap();
        let mut txn = Action {
            txn: Some(Txn {
                app_id: "app".into(),
                version: 7,
                last_updated: None,
            }),
            ..Default::default()
        };
        txn.txn.as_mut().unwrap().version = 7;
        actions.push(txn.clone());
        // Put protocol and metaData at the end (adds, txn, removes first).
        actions.sort_by_key(|x| u8::from(x.protocol.is_some() || x.meta.is_some()));
        let bytes = checkpoint_actions(&actions).unwrap();
        let back = Table::of_checkpoint(Bytes::from(bytes), a.next - 1).unwrap();
        assert_eq!(back.txns.get("app"), Some(&7));
        assert_eq!(back.files, a.files);
    }

    /// Why: Delta Kernel and delta-rs write `"tags": null` and `"configuration": null` for
    /// an absent map; serde's `default` does not cover an explicit null, so
    /// the export failed on every pass over such a table.
    #[test]
    fn a_null_map_reads_as_an_empty_one() {
        let l = Layout {
            key: None,
            hour: false,
        };
        let p = Part {
            topic: "s".into(),
            key: None,
            dt: "2026-12-06".into(),
            hr: None,
        };
        let mut meta = serde_json::to_value(&first(&l)[1]).unwrap();
        meta["metaData"]["configuration"] = serde_json::Value::Null;
        let mut t = Table::default();
        let proto = serde_json::to_value(&first(&l)[0]).unwrap();
        t.apply(format!("{proto}\n{meta}\n").as_bytes()).unwrap();
        let mut add = serde_json::to_value(add_of(&p, 0, 10, 20, 1)).unwrap();
        add["add"]["tags"] = serde_json::Value::Null;
        // (read as no tags, not as a damaged line: this node's own files carry `maxAcceptMs`)
        let e = t.apply(format!("{add}\n").as_bytes()).unwrap_err();
        assert!(format!("{e:#}").contains("no maxAcceptMs"), "{e:#}");
    }

    /// Why: protocol features, deletion vectors and unknown actions/fields cannot be applied by
    /// this reader; refusing them whole keeps a table from being read as if it lacked them.
    #[test]
    fn unsupported_delta_features_and_actions_are_refused() {
        let l = Layout {
            key: None,
            hour: false,
        };
        let p = Part {
            topic: "s".into(),
            key: None,
            dt: "2026-12-06".into(),
            hr: None,
        };
        let mut t = Table::default();
        t.apply(&encode(&first(&l))).unwrap();
        let add = add_of(&p, 0, 10, 20, 1);
        let line = |v: serde_json::Value| format!("{v}\n");
        let add_json = |k: &str, v: serde_json::Value| {
            let mut a = serde_json::to_value(&add).unwrap();
            a["add"][k] = v;
            line(a)
        };
        for bad in [
            add_json(
                "deletionVector",
                serde_json::json!({"storageType":"u","pathOrInlineDv":"x","offset":1,"sizeInBytes":1}),
            ),
            add_json("baseRowId", serde_json::json!(1)),
            add_json("defaultRowCommitVersion", serde_json::json!(1)),
            add_json("clusteringProvider", serde_json::json!("liquid")),
            add_json("unknownField", serde_json::json!(1)),
            line(
                serde_json::json!({"protocol":{"minReaderVersion":1,"minWriterVersion":2,"readerFeatures":["deletionVectors"]}}),
            ),
            line(
                serde_json::json!({"protocol":{"minReaderVersion":1,"minWriterVersion":2,"writerFeatures":["rowTracking"]}}),
            ),
            line(
                serde_json::json!({"protocol":{"minReaderVersion":1,"minWriterVersion":2,"bogus":1}}),
            ),
            line(serde_json::json!({"cdc":{}})),
            line(serde_json::json!({"add":add.add,"remove":{}})),
            line(serde_json::json!({})),
            line(serde_json::json!({"txn":{"appId":"a","version":1,"bogus":2}})),
            line(
                serde_json::json!({"remove":{"path":"x","deletionTimestamp":1,"dataChange":true,"bogus":1}}),
            ),
        ] {
            let e = t.clone().apply(bad.as_bytes()).unwrap_err();
            assert!(!format!("{e:#}").is_empty(), "{bad}");
        }
        let e = t
            .clone()
            .apply(
                add_json(
                    "deletionVector",
                    serde_json::json!({"storageType":"u","pathOrInlineDv":"x"}),
                )
                .as_bytes(),
            )
            .unwrap_err();
        assert!(format!("{e:#}").contains("deletionVector"), "{e:#}");
        // Configurations that enable unsupported features on metaData are refused.
        let mut m = first(&l);
        {
            let meta = m[1].meta.as_mut().unwrap();
            meta.configuration
                .insert("delta.columnMapping.mode".into(), "name".into());
        }
        assert!(Table::default().apply(&encode(&m)).is_err());
        let mut m = first(&l);
        m[1].meta
            .as_mut()
            .unwrap()
            .configuration
            .insert("delta.feature.rowTracking".into(), "supported".into());
        assert!(Table::default().apply(&encode(&m)).is_err());
        // Allowed optional fields (stats, tags, parsed stats) and our fields still apply.
        for ok in [
            add_json("stats", serde_json::json!("{\"numRecords\":1}")),
            add_json("stats_parsed", serde_json::json!({"numRecords":1})),
            add_json("partitionValues_parsed", serde_json::json!({"topic":"s"})),
            add_json("deletionVector", serde_json::Value::Null),
        ] {
            t.clone().apply(ok.as_bytes()).unwrap();
        }
        // Malformed action bodies, non-action JSON, and unsupported metadata formats are refused.
        let meta_line = |f: &dyn Fn(&mut serde_json::Value)| {
            let mut m = first(&l);
            let mut v = serde_json::to_value(&m[1]).unwrap();
            f(&mut v);
            m[1] = serde_json::from_value(v).unwrap();
            line(serde_json::to_value(&m[1]).unwrap())
        };
        let meta_json = |f: &dyn Fn(&mut serde_json::Value)| {
            let m = first(&l);
            let mut v = serde_json::to_value(&m[1]).unwrap();
            f(&mut v);
            v
        };
        for bad in [
            line(serde_json::json!({"add": null})),
            line(serde_json::json!({"add": 3})),
            line(serde_json::json!([])),
            line(serde_json::json!({"protocol":{"minReaderVersion":"1","minWriterVersion":2}})),
            line(
                serde_json::json!({"protocol":{"minReaderVersion":1,"minWriterVersion":2,"readerFeatures":"x"}}),
            ),
            line(meta_json(&|m| {
                m["metaData"]["unknown"] = serde_json::json!(1);
            })),
            line(meta_json(&|m| {
                m["metaData"].as_object_mut().unwrap().remove("format");
            })),
            line(meta_json(&|m| {
                m["metaData"]["format"]["provider"] = serde_json::json!("json");
            })),
            line(meta_json(&|m| {
                m["metaData"]["format"]["unknown"] = serde_json::json!(1);
            })),
            line(meta_json(&|m| {
                m["metaData"]["format"] = serde_json::json!(1);
            })),
            line(meta_json(&|m| {
                m["metaData"]["format"]["provider"] = serde_json::json!(1);
            })),
            line(meta_json(&|m| {
                m["metaData"]["format"]["options"] = serde_json::json!({"a":"b"});
            })),
            line(meta_json(&|m| {
                m["metaData"]["format"]["options"] = serde_json::json!(1);
            })),
            line(meta_json(&|m| {
                m["metaData"]["format"]["options"] = serde_json::json!(null);
            })),
            line(meta_json(&|m| {
                m["metaData"]["configuration"] = serde_json::json!(1);
            })),
            line(meta_json(&|m| {
                m["metaData"]["configuration"] =
                    serde_json::json!({"delta.enableDeletionVectors":"TRUE"});
            })),
            line(meta_json(&|m| {
                m["metaData"]["configuration"] = serde_json::json!({"delta.enableRowTracking":"1"});
            })),
            line(
                serde_json::json!({"remove":{"path":"x","deletionTimestamp":1,"dataChange":true,"deletionVector":{"storageType":"u"}}}),
            ),
            line(
                serde_json::json!({"remove":{"path":"x","deletionTimestamp":1,"dataChange":true,"baseRowId":1}}),
            ),
        ] {
            assert!(t.clone().apply(bad.as_bytes()).is_err(), "accepted {bad}");
        }
        // Standard metadata fields Kernel writes (name/description, null or set), empty feature
        // lists, disabled feature flags, columnMapping none and attribute-only metadata apply.
        for ok in [
            meta_line(&|m| {
                m["metaData"]["name"] = serde_json::json!(null);
                m["metaData"]["description"] = serde_json::json!(null);
            }),
            meta_line(&|m| {
                m["metaData"]["name"] = serde_json::json!("table");
                m["metaData"]["description"] = serde_json::json!("desc");
            }),
            meta_line(&|m| {
                m["metaData"]["configuration"] = serde_json::json!({"delta.columnMapping.mode":"none","delta.enableDeletionVectors":"false","custom.key":"x"});
            }),
            line(
                serde_json::json!({"protocol":{"minReaderVersion":1,"minWriterVersion":2,"readerFeatures":[],"writerFeatures":[]}}),
            ),
        ] {
            t.clone().apply(ok.as_bytes()).unwrap();
        }
        // Checkpoint action validation/refusal.
        assert!(!json_present(&serde_json::json!(null)));
        assert!(!json_present(&serde_json::json!([])));
        assert!(json_present(&serde_json::json!([null, 1])));
        assert!(!json_present(&serde_json::json!({"a":null})));
        assert!(json_present(&serde_json::json!({"a":{"b":true}})));
        assert!(json_present(&serde_json::json!(1)));
        let row = serde_json::to_value(&add).unwrap();
        assert!(checkpoint_action(&row).unwrap().is_some());
        assert!(
            checkpoint_action(&serde_json::json!({"commitInfo":{"timestamp":1}}))
                .unwrap()
                .is_none()
        );
        assert!(
            checkpoint_action(&serde_json::json!({"add":null,"remove":null}))
                .unwrap()
                .is_none()
        );
        assert!(checkpoint_action(&serde_json::json!(1)).is_err());
        let mut bad = serde_json::to_value(&add).unwrap();
        bad["add"]["deletionVector"] = serde_json::json!({"storageType":"u"});
        assert!(checkpoint_action(&bad).is_err());
        assert!(checkpoint_action(&serde_json::json!({"add":add.add,"cdc":{"path":"x"}})).is_err());
        assert!(
            checkpoint_action(&serde_json::json!({"add":add.add,"commitInfo":{"timestamp":1}}))
                .is_err()
        );
        // Metadata name/description survive a checkpoint round trip.
        let mut named = first(&l);
        {
            let m = named[1].meta.as_mut().unwrap();
            m.name = Some("table".into());
            m.description = Some("desc".into());
        }
        let mut nt = Table::default();
        nt.apply(&encode(&named)).unwrap();
        let bytes = checkpoint(&nt).unwrap();
        let back = Table::of_checkpoint(Bytes::from(bytes), nt.next - 1).unwrap();
        let m = back.meta.unwrap();
        assert_eq!(m.name.as_deref(), Some("table"));
        assert_eq!(m.description.as_deref(), Some("desc"));
    }

    /// Why (review): a line is parsed whole into its action, so a key twice in it is refused.
    /// Read through a `serde_json::Value` first, the last copy won, and an `add` went silently.
    /// Delta Kernel and delta-rs commits carry `commitInfo`; this node's own never omit their
    /// final newline. A commit cut at a line's end (its newline gone) with no `commitInfo` is
    /// one of this node's cut short, and refused, not applied in part.
    #[test]
    fn a_doubled_key_and_an_own_commit_cut_at_a_line_s_end_are_refused() {
        let l = Layout {
            key: None,
            hour: false,
        };
        let p = Part {
            topic: "s".into(),
            key: None,
            dt: "2026-12-06".into(),
            hr: None,
        };
        let mut t = Table::default();
        t.apply(&encode(&first(&l))).unwrap();
        let (a, b) = (add_of(&p, 0, 10, 20, 1), add_of(&p, 1, 10, 20, 1));
        let body = |x: &Action| serde_json::to_string(x.add.as_ref().unwrap()).unwrap();
        let twice = format!("{{\"add\":{},\"add\":{}}}\n", body(&a), body(&b));
        assert!(t.clone().apply(twice.as_bytes()).is_err(), "{twice}");
        let inner = body(&a).replacen("{", "{\"path\":\"x.parquet\",", 1);
        let path_twice = format!("{{\"add\":{inner}}}\n");
        assert!(
            t.clone().apply(path_twice.as_bytes()).is_err(),
            "{path_twice}"
        );
        // (two adds and a watermark, cut after the first add's line, before its newline)
        let txn = Action {
            txn: Some(Txn {
                app_id: "app".into(),
                version: 2,
                last_updated: None,
            }),
            ..Default::default()
        };
        let whole = encode(&[a.clone(), b.clone(), txn]);
        let cut = whole.iter().position(|&c| c == b'\n').unwrap();
        assert!(t.clone().apply(&whole[..cut]).is_err(), "applied in part");
        let mut whole_t = t.clone();
        whole_t.apply(&whole).unwrap();
        assert_eq!(whole_t.files.len(), 2);
        // (a commit as delta-rs writes it: commitInfo, its actions, no final newline)
        let info = b"{\"commitInfo\":{\"timestamp\":1,\"operation\":\"WRITE\"}}\n";
        let mut theirs = info.to_vec();
        theirs.extend_from_slice(&whole[..whole.len() - 1]);
        let mut t2 = t.clone();
        t2.apply(&theirs).unwrap();
        assert_eq!(t2.files.len(), 2);
    }

    /// Why (review): `delta.appendOnly` forbids the removes this node writes (deletes,
    /// retention, compaction) and is legal under protocol (1, 2): refused by name.
    #[test]
    fn an_append_only_table_is_refused() {
        let l = Layout {
            key: None,
            hour: false,
        };
        for (v, ok) in [("true", false), ("TRUE", false), ("false", true)] {
            let mut m = first(&l);
            m[1].meta
                .as_mut()
                .unwrap()
                .configuration
                .insert("delta.appendOnly".into(), v.into());
            let r = Table::default().apply(&encode(&m));
            assert_eq!(r.is_ok(), ok, "{v}: {r:?}");
            if !ok {
                assert!(format!("{:#}", r.unwrap_err()).contains("delta.appendOnly"));
            }
        }
    }

    /// Why (review): a UUID or multi-part checkpoint the replay does not need (the commits after
    /// the newest classic checkpoint are all there) is passed over, as an older reader does.
    /// Refusing it whatever its version stopped a table for good once another writer put one.
    #[tokio::test]
    async fn a_checkpoint_of_another_kind_the_replay_does_not_need_is_passed_over() {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("_delta_log");
        std::fs::create_dir_all(&log).unwrap();
        let x = Exporter::open(
            &serde_json::from_value(serde_json::json!({
                "url": format!("file://{}", dir.path().display())
            }))
            .unwrap(),
        )
        .unwrap();
        let l = Layout {
            key: None,
            hour: false,
        };
        let p = Part {
            topic: "s".into(),
            key: None,
            dt: "2026-12-06".into(),
            hr: None,
        };
        std::fs::write(log.join(format!("{:020}.json", 0)), encode(&first(&l))).unwrap();
        std::fs::write(
            log.join(format!("{:020}.json", 1)),
            encode(&[add_of(&p, 0, 10, 20, 1)]),
        )
        .unwrap();
        std::fs::write(
            log.join("00000000000000000001.checkpoint.0000000001.0000000002.parquet"),
            b"x",
        )
        .unwrap();
        let t = x.read_log_table(&x.prefix).await.unwrap();
        assert_eq!((t.next, t.files.len()), (2, 1));
    }

    #[tokio::test]
    async fn uuid_and_multipart_checkpoints_are_refused_by_name() {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("_delta_log");
        std::fs::create_dir_all(&log).unwrap();
        let x = Exporter::open(
            &serde_json::from_value(serde_json::json!({
                "url": format!("file://{}", dir.path().display())
            }))
            .unwrap(),
        )
        .unwrap();
        let uuid = "3a0d65cd-4056-49b8-937b-95f9e3ee90e5";
        for name in [
            format!("00000000000000000001.checkpoint.{uuid}.parquet"),
            format!("00000000000000000001.checkpoint.{uuid}.json"),
            "00000000000000000001.checkpoint.0000000001.0000000002.parquet".into(),
        ] {
            std::fs::write(log.join(&name), b"x").unwrap();
            let e = x.read_log_table(&x.prefix).await.unwrap_err();
            assert!(
                format!("{e:#}").contains("UUID or multi-part checkpoint"),
                "{e:#}"
            );
            std::fs::remove_file(log.join(&name)).unwrap();
        }
        // Staged commits and nested non-log files are ignored, never read as a published commit.
        let staged = log.join("_staged_commits");
        let nested = log.join("nested");
        std::fs::create_dir_all(&staged).unwrap();
        std::fs::create_dir_all(&nested).unwrap();
        std::fs::write(
            staged.join(format!("00000000000000000001.{uuid}.json")),
            b"not json",
        )
        .unwrap();
        std::fs::write(nested.join("00000000000000000001.json"), b"not json").unwrap();
        assert_eq!(x.read_log_table(&x.prefix).await.unwrap(), Table::default());
    }

    /// Why: the window skips a copy of an id within it, by accept time, whichever came first;
    /// one a window apart is another event, and an id held from a log deleted since (its
    /// epoch below the floor) is no copy's.
    #[test]
    fn the_window_skips_a_copy_within_it_and_no_other() {
        let mut s = Seen::default();
        assert!(s.admit("s", b"k", (1, 0), 100, 10));
        assert!(!s.admit("s", b"k", (1, 0), 105, 10));
        assert!(
            !s.admit("s", b"k", (1, 0), 95, 10),
            "an earlier copy within it"
        );
        assert!(s.admit("t", b"k", (1, 0), 105, 10), "another stream's");
        assert!(
            s.admit("s", b"k", (2, 2), 106, 10),
            "the first's log deleted"
        );
        assert!(s.admit("s", b"k", (2, 2), 200, 10), "a window apart");
        // (a window apart exactly is apart, either way)
        let mut s = Seen::default();
        assert!(s.admit("s", b"k", (1, 0), 10, 10));
        assert!(s.admit("s", b"k", (1, 0), 0, 10), "a window before");
        // (every time of an id held: a copy of the older, read after the newer)
        let mut s = Seen::default();
        assert!(s.admit("s", b"k", (1, 0), 0, 10));
        assert!(s.admit("s", b"k", (1, 0), 20, 10));
        assert!(!s.admit("s", b"k", (1, 0), 9, 10), "a copy of the older");
        // (a sweep lets go of what is a window before its bound, and of nothing else)
        assert!(s.admit("s", b"j", (1, 0), 1, 10));
        s.sweep(10, 10);
        assert!(!s.admit("s", b"j", (1, 0), 5, 10), "kept");
        assert!(s.admit("s", b"k", (1, 0), 1, 10), "let go");
        s.sweep(100, 10);
        assert!(s.ids.is_empty());
    }
}

/// Model-based test of the export (the Export model in crates/models/src/export.rs) against a
/// reference that takes the same steps: a real node alone, appending to an export class keyed
/// events whose ids repeat within the window (the write path's dedup off, so the log holds
/// both), deleting the stream, an exporter whose commit fails after its files were put (the
/// model's Crash of the exporter: the files are orphans), the node restarted (its unsynced
/// tail and the exporter's memory gone) and passes. After every pass the table holds no row
/// twice, no id twice, no row of a deleted log, and only rows the reference holds; after a
/// last pass, exactly what the reference holds: every event not deleted, each id's first copy
/// once (the model's `Once`, `DedupOnce`, `DeletesPropagate`, `NoLoss`).
#[cfg(test)]
mod model_export {
    use super::*;
    use crate::node::{LocalNode, NodeConfig, StreamConfig};
    use proptest::prelude::*;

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

    /// Why: a table's rows stay (Delta's log is the export's record): a batch a peer holds
    /// other bytes under, contested here (`LocalNode::contest`), is exported by no pass, nor
    /// what follows it in its log, until it is settled (the review of an earlier change, M2).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_contested_batch_is_exported_once_settled_and_not_before() {
        let (data, dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let node = LocalNode::open(config(data.path(), dir.path()))
            .await
            .unwrap();
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let mut batches = vec![];
        for seq in 0..3u64 {
            let n = format!("{{\"n\":{seq}}}");
            let b = Batch::encode_keyed(&log, seq, &[(1_796_428_800_000_000, b"", n.as_bytes())])
                .unwrap();
            assert!(node.append(1, b.clone()).await.is_success());
            batches.push(Batch::parse(b).unwrap());
        }
        node.contest(&batches[1]);
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
        let seqs = |t: Vec<Event>| t.into_iter().map(|e| e.1).collect::<Vec<_>>();
        assert_eq!(seqs(table(dir.path()).await), [0]);
        node.settle(&batches[1].id);
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
        assert_eq!(seqs(table(dir.path()).await), [0, 1, 2]);
    }

    /// Two nodes that export to one table, each its own writer's log: `a` read it, then `b`
    /// committed on, and the log was cleaned up to `b`'s checkpoint, the last commit `a` read
    /// left there if `kept` (its delete failed, or is yet to come). With what was appended.
    async fn cleaned_up(kept: bool) -> (Vec<tempfile::TempDir>, Arc<LocalNode>, Vec<Event>) {
        let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
        let open = |i: usize| {
            let mut c = config(dirs[i].path(), dirs[2].path());
            c.export.as_mut().unwrap().compact_files = 0;
            LocalNode::open(c)
        };
        let (a, b) = (open(0).await.unwrap(), open(1).await.unwrap());
        let mut sent = vec![];
        for seq in 0..2 {
            sent.push(export_of(&a, 1, seq).await);
        }
        for seq in 0..5 {
            sent.push(export_of(&b, 2, seq).await);
        }
        let last = dirs[2]
            .path()
            .join("_delta_log")
            .join(format!("{:020}.json", 2));
        let bytes = std::fs::read(&last).unwrap();
        clean_log(dirs[2].path());
        assert!(!last.exists());
        if kept {
            std::fs::write(&last, bytes).unwrap();
        }
        (dirs, a, sent)
    }

    /// Appends the event `seq` of the writer's log of `epoch`, and passes.
    async fn export_of(node: &Arc<LocalNode>, epoch: u64, seq: u64) -> Event {
        let log = LogId {
            stream: "s".into(),
            writer: format!("w{epoch}"),
            epoch,
        };
        let n = format!("{{\"n\":{seq}}}").into_bytes();
        let at = 1_796_428_800_000_000 + seq;
        let b = Batch::encode_keyed(&log, seq, &[(at, b"", &n)]).unwrap();
        assert!(node.append(1, b).await.is_success());
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
        (epoch, seq, vec![], n)
    }

    /// Why (the ExportShared model's `look`): Delta's log cleanup deletes the commits that a
    /// checkpoint covers. A node that slept through it finds the version after its last free,
    /// and what it commits there no reader finds.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_commit_after_the_log_was_cleaned_up_is_in_the_table() {
        for kept in [false, true] {
            let (dirs, a, mut sent) = cleaned_up(kept).await;
            for seq in 2..4 {
                sent.push(export_of(&a, 1, seq).await);
            }
            sent.sort();
            assert_eq!(table(dirs[2].path()).await, sent, "{kept}");
            let x = a.exporter.as_ref().unwrap();
            assert_eq!(x.stats.failures.load(Relaxed), 0);
        }
    }

    /// A node that exports in `format`, merging a partition's files once it holds `compact`.
    async fn open_merging(
        dirs: &[tempfile::TempDir; 2],
        format: &str,
        compact: u64,
    ) -> Arc<LocalNode> {
        let mut c = config(dirs[0].path(), dirs[1].path());
        let mut x = serde_json::to_value(c.export.as_ref().unwrap()).unwrap();
        x["format"] = format.into();
        x["compact_files"] = compact.into();
        c.export = Some(serde_json::from_value(x).unwrap());
        LocalNode::open(c).await.unwrap()
    }

    /// The table's rows' epochs.
    async fn epochs(dir: &std::path::Path, format: &str) -> Vec<u64> {
        let url = format!("file://{}", dir.display());
        let rows = match format {
            "delta" => scan(&url).await.unwrap(),
            _ => iceberg::scan_iceberg(&url).await.unwrap(),
        };
        let mut out: Vec<u64> = rows.iter().map(|r| r.1.epoch).collect();
        out.sort();
        out
    }

    /// Why (the ExportCompactor model's `repair`): a node may learn of a delete after it wrote
    /// the stream's rows in a file with a later writer's, a commit's own or a merge's. `follow`
    /// removes no file whose newest row is live: the deleted ones go too, whether the node merges
    /// files or not, once, and what is live stays.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn deleted_rows_in_a_file_with_newer_ones_leave_the_table() {
        for (format, compact) in [("delta", 2), ("iceberg", 2), ("delta", 0), ("iceberg", 0)] {
            let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
            let node = open_merging(&dirs, format, compact).await;
            for epoch in [1, 4, 5] {
                let log = LogId {
                    stream: "s".into(),
                    writer: format!("w{epoch}"),
                    epoch,
                };
                let b = Batch::encode_keyed(&log, 0, &[(1_796_428_800_000_000, b"", b"{}")]);
                assert!(node.append(1, b.unwrap()).await.is_success());
                if compact > 0 {
                    node.export_pass_at(crate::store::now_ms()).await.unwrap();
                }
            }
            node.export_pass_at(crate::store::now_ms()).await.unwrap();
            let dir = dirs[1].path();
            assert_eq!(epochs(dir, format).await, [1, 4, 5], "{format} {compact}");
            let x = node.exporter.as_ref().unwrap();
            // (a floor at the oldest row's epoch deletes nothing)
            let before = x.stats.compactions.load(Relaxed);
            node.deleted("s", 1, crate::store::now_ms());
            node.export_pass_at(crate::store::now_ms()).await.unwrap();
            assert_eq!(x.stats.compactions.load(Relaxed), before);
            // (at the newest's, all but it)
            for (floor, want) in [(4, vec![4, 5]), (5, vec![5])] {
                node.deleted("s", floor, crate::store::now_ms());
                node.export_pass_at(crate::store::now_ms()).await.unwrap();
                assert_eq!(epochs(dir, format).await, want, "{format} {compact}");
            }
            node.export_pass_at(crate::store::now_ms()).await.unwrap();
            assert_eq!(x.stats.compactions.load(Relaxed), before + 2, "each once");
        }
    }

    /// Why: a file that holds deleted rows and does not read (damaged, longer than its table
    /// says, gone) is left, and holds up nothing else: no pass fails, which would read every
    /// waiting row again, the other files' deleted rows go, and other rows are exported.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_file_with_deleted_rows_that_does_not_read_is_left() {
        // (and where the node merges files too, once the partition holds enough)
        for (format, how, compact) in ["delta", "iceberg"]
            .into_iter()
            .flat_map(|f| (0..3).flat_map(move |how| [(f, how, 0), (f, how, 3)]))
        {
            let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
            let node = open_merging(&dirs, format, compact).await;
            // (two days: a file each, of both epochs)
            let append = async |epoch: u64, seq: u64| {
                let log = LogId {
                    stream: "s".into(),
                    writer: format!("w{epoch}"),
                    epoch,
                };
                let at = 1_796_428_800_000_000;
                let days: [(u64, &[u8], &[u8]); 2] =
                    [(at, b"", b"{}"), (at + 86_400_000_000, b"", b"{}")];
                let b = Batch::encode_keyed(&log, seq, &days).unwrap();
                assert!(node.append(1, b).await.is_success());
            };
            append(1, 0).await;
            append(5, 0).await;
            node.export_pass_at(crate::store::now_ms()).await.unwrap();
            let dir = dirs[1].path();
            let of_table = |p: &String| p.ends_with(".parquet") && !p.contains("_delta_log");
            let files: Vec<String> = walk(dir).into_iter().filter(of_table).collect();
            assert_eq!(files.len(), 2, "{format}");
            let bad = files[0].clone();
            let whole = std::fs::read(&bad).unwrap();
            match how {
                0 => std::fs::write(&bad, b"no Parquet").unwrap(),
                1 => std::fs::write(&bad, [&whole[..], b"longer"].concat()).unwrap(),
                _ => std::fs::remove_file(&bad).unwrap(),
            }
            node.deleted("s", 5, crate::store::now_ms());
            for seq in [2, 4, 6, 8] {
                append(5, seq).await;
                node.export_pass_at(crate::store::now_ms()).await.unwrap();
            }
            let x = node.exporter.as_ref().unwrap();
            assert_eq!(x.unread.lock().len(), 1, "{format} {how} {compact}");
            std::fs::write(&bad, whole).unwrap();
            let want = [vec![1], vec![5; 10]].concat();
            assert_eq!(epochs(dir, format).await, want, "{format} {how} {compact}");
        }
    }

    /// Why: a file another node wrote again, and deleted since, is none that does not read: a node
    /// whose table is older reads what it missed, and leaves nothing.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_file_another_node_wrote_again_is_not_left() {
        let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
        let open = |i: usize| LocalNode::open(config(dirs[i].path(), dirs[2].path()));
        let nodes = [open(0).await.unwrap(), open(1).await.unwrap()];
        for node in &nodes {
            for epoch in [1, 5] {
                let log = LogId {
                    stream: "s".into(),
                    writer: format!("w{epoch}"),
                    epoch,
                };
                let b = Batch::encode_keyed(&log, 0, &[(1_796_428_800_000_000, b"", b"{}")]);
                assert!(node.append(1, b.unwrap()).await.is_success());
            }
            node.export_pass_at(crate::store::now_ms()).await.unwrap();
        }
        assert_eq!(epochs(dirs[2].path(), "delta").await, [1, 5]);
        // (each says the floor or reads it, and its rewrite is dropped)
        for node in &nodes {
            node.deleted("s", 5, crate::store::now_ms());
            node.exporter.as_ref().unwrap().faults.lock().overtaken = 1;
            node.export_pass_at(crate::store::now_ms()).await.unwrap();
        }
        assert_eq!(epochs(dirs[2].path(), "delta").await, [1, 5]);
        // (the first writes it again, then deletes it)
        for node in [&nodes[0], &nodes[0], &nodes[1]] {
            tokio::time::sleep(Duration::from_millis(2)).await;
            node.export_pass_at(crate::store::now_ms()).await.unwrap();
            let x = node.exporter.as_ref().unwrap();
            assert!(x.unread.lock().is_empty());
        }
        assert_eq!(epochs(dirs[2].path(), "delta").await, [5]);
    }

    /// Why: what a store fails to answer may be there at the next pass, and a file is left only
    /// for what is wrong with the file itself.
    #[test]
    fn a_store_s_failure_leaves_no_file() {
        let x = Exporter::open(&config("/d".as_ref(), "/t".as_ref()).export.unwrap()).unwrap();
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
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_node_writes_no_other_node_s_stream_again() {
        let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
        let node = open_merging(&dirs, "delta", 0).await;
        let mine = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let m = mine.clone();
        let route = move |_: &str| m.load(Relaxed).then(|| ("_".to_string(), false));
        let x = node.exporter.as_ref().unwrap();
        assert!(x.route.set(Box::new(route)).is_ok());
        node.deleted("s", 5, crate::store::now_ms());
        assert_eq!(x.own_floor(&node, "s"), 5);
        mine.store(false, Relaxed);
        assert_eq!((x.own_floor(&node, "s"), x.floor(&node, "s")), (0, 5));
    }

    /// Why (the ExportShared model's `rebase`): the look before a commit does not hold the
    /// version. Another writer that takes it in between refuses the commit, which goes at the
    /// next; a store's failure is an error, never a commit said to be there or refused.
    #[tokio::test]
    async fn a_version_taken_after_the_look_refuses_the_commit() {
        use iceberg::model_iceberg::{Fault, ScriptStore};
        let cfg = config("/d".as_ref(), "/t".as_ref()).export.unwrap();
        let (mut x, store) = (Exporter::open(&cfg).unwrap(), ScriptStore::new());
        x.store = Arc::new(store.clone());
        let at = Path::from("t");
        let mut t = (x.replay(&at, cfg.schema_string(), cfg.layout()))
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
    }

    /// Why: a merge is a commit too, and the files it removes are deleted after.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_merge_after_the_log_was_cleaned_up_is_in_the_table() {
        let (dirs, a, mut sent) = cleaned_up(false).await;
        let x = a.exporter.as_ref().unwrap();
        {
            let mut states = x.state.lock().await;
            let st = states.get_mut("_").unwrap();
            let picked: Vec<_> = st.table.clone().unwrap().files.into_iter().collect();
            assert_eq!(picked.len(), 2);
            let dir = picked[0].0.rsplit_once('/').unwrap().0.to_string();
            let now = crate::store::now_ms();
            x.merge(&a, st, &dir, picked, now).await.unwrap();
            let now = crate::store::now_ms();
            x.purge(&x.prefix, st.table.as_mut(), now).await.unwrap();
        }
        sent.sort();
        assert_eq!(table(dirs[2].path()).await, sent);
        assert_eq!(x.read_log_table(&x.prefix).await.unwrap().files.len(), 6);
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

    fn config(data: &std::path::Path, table: &std::path::Path) -> NodeConfig {
        let mut c = NodeConfig::single(0, "a", data.into(), "tok".into());
        c.segment_size = 16 << 10;
        let x = serde_json::json!({
            "url": format!("file://{}", table.display()),
            // (what the model checks is what a pass writes, not its deadline: under `cargo
            // test` the binary's tests share `obj::BACKGROUND`, whose wait counts toward it, and
            // a loaded runner held a pass past 10 s, an earlier change/#854; only a hang lasts two minutes)
            "timeout_ms": 120_000,
            "max_delay_ms": 0,
            "dedup_window_ms": 3_600_000,
            "compact_grace_ms": 0,
            "key": { "name": "k", "from": "dedup_key" },
            "columns": [{ "name": "n", "from": { "json": "/n" }, "type": "long" }],
            "max_open_partitions": 1,
            "compact_files": 2,
            "checkpoint_interval": 2,
        });
        c.export = Some(serde_json::from_value(x).unwrap());
        let class = StreamConfig {
            export: true,
            ..Default::default()
        };
        c.streams.insert("s".into(), class);
        c
    }

    /// The table's live files, a partition's directory each (E5: what compaction leaves).
    async fn files_by_partition(dir: &std::path::Path) -> BTreeMap<String, usize> {
        let x = Exporter::open(
            &serde_json::from_value(
                serde_json::json!({ "url": format!("file://{}", dir.display()) }),
            )
            .unwrap(),
        )
        .unwrap();
        let mut out = BTreeMap::new();
        for p in x.read_log_table(&x.prefix).await.unwrap().files.keys() {
            *out.entry(p.rsplit_once('/').unwrap().0.to_string())
                .or_default() += 1;
        }
        out
    }

    /// The Delta log's commits at or below its last checkpoint deleted, as Delta's log
    /// cleanup does: a reader must start from the checkpoint (E5).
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

    /// The reference: each event appended, by epoch, sequence, key and payload.
    type Event = (u64, u64, Vec<u8>, Vec<u8>);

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

    async fn table(dir: &std::path::Path) -> Vec<Event> {
        let rows = scan(&format!("file://{}", dir.display())).await.unwrap();
        // (E2: each row's column is its payload's `n`, and its partition its key's value (null
        // for none), or the overflow's past one key partition a commit)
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

    /// Why: a compacted stream's keys are no dedup ids: a table that took a key's newer value for
    /// a copy of the one before would never hold it.
    #[tokio::test]
    async fn every_put_of_a_compacted_stream_s_key_is_a_row() {
        let (data, dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let mut c = config(data.path(), dir.path());
        let class = c.streams["s"].clone();
        c.streams.get_mut("s").unwrap().compacted = true;
        // (the readers' positions are one the node keeps itself)
        c.streams.insert(crate::node::POSITIONS.into(), class);
        let node = LocalNode::open(c).await.unwrap();
        for stream in ["s", crate::node::POSITIONS] {
            let log = LogId {
                stream: stream.into(),
                writer: "w".into(),
                epoch: 1,
            };
            for (seq, v) in [(0, b"{\"n\":1}"), (1, b"{\"n\":2}")] {
                let b = Batch::encode_keyed(&log, seq, &[(1, b"k1", v)]).unwrap();
                assert!(node.append(1, b).await.is_success());
            }
        }
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
        assert_eq!(table(dir.path()).await.len(), 4);
    }

    async fn run(steps: Vec<Step>) {
        let (data, dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let mut node = LocalNode::open(config(data.path(), dir.path()))
            .await
            .unwrap();
        let (mut sent, mut epoch, mut seq, mut floor, mut n) = (vec![], 1u64, 0u64, 0u64, 0u32);
        let now = || crate::store::now_ms();
        for s in steps {
            match s {
                Step::Append(k, count) => {
                    let log = LogId {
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
                    let b = Batch::encode_keyed(&log, seq, &refs).unwrap();
                    assert!(node.append(1, b).await.is_success());
                    for (i, e) in events.into_iter().enumerate() {
                        sent.push((epoch, seq + i as u64, e.1, e.2));
                    }
                    seq += count as u64;
                }
                Step::Pass => {
                    node.export_pass_at(now()).await.unwrap();
                    let got = table(dir.path()).await;
                    let want = want(&sent, floor);
                    let mut ids = std::collections::HashSet::new();
                    for e in &got {
                        assert!(want.contains(e), "{e:?} not of {want:?}");
                        assert!(e.2.is_empty() || ids.insert(e.2.clone()), "{e:?} twice");
                    }
                    assert!(got.windows(2).all(|w| w[0] != w[1]), "a row twice");
                    // (E5: a partition's small files merged, the pass's own among them)
                    let files = files_by_partition(dir.path()).await;
                    assert!(files.values().all(|&n| n <= 1), "{files:?}");
                }
                Step::FailCompact => {
                    let x = node.exporter.as_ref().unwrap();
                    x.faults.lock().fail_compact = true;
                    let _ = node.export_pass_at(now()).await;
                    x.faults.lock().fail_compact = false;
                }
                Step::Clean => clean_log(dir.path()),
                Step::Overtaken => {
                    let x = node.exporter.as_ref().unwrap();
                    x.faults.lock().overtaken = 1;
                    node.export_pass_at(now()).await.unwrap();
                    x.faults.lock().overtaken = 0;
                }
                Step::Delete => {
                    let f = node.delete_stream("s").await.unwrap();
                    if f > 0 {
                        (floor, epoch, seq) = (f, f, 0);
                    }
                }
                Step::LateDelete => {
                    let (old, n0) = (epoch, n + 1);
                    (epoch, seq, n) = (epoch + 1, 1, n0);
                    let log = LogId {
                        stream: "s".into(),
                        writer: "w".into(),
                        epoch,
                    };
                    let e = format!("{{\"n\":{n}}}").into_bytes();
                    let at = 1_796_428_800_000_000 + n as u64;
                    let b = Batch::encode_keyed(&log, 0, &[(at, b"", &e)]).unwrap();
                    assert!(node.append(1, b).await.is_success());
                    sent.push((epoch, 0, vec![], e));
                    node.export_pass_at(now()).await.unwrap();
                    let (f, at, b) = node.delete_record("s", &[old]).unwrap().unwrap();
                    assert!(node.append(1, b).await.is_success());
                    node.deleted("s", f, at);
                    assert_eq!(f, epoch);
                    floor = f;
                }
                Step::FailCommit => {
                    let x = node.exporter.as_ref().unwrap();
                    x.faults.lock().fail_commit = true;
                    let _ = node.export_pass_at(now()).await;
                    x.faults.lock().fail_commit = false;
                }
                Step::Restart => {
                    drop(node);
                    node = LocalNode::open(config(data.path(), dir.path()))
                        .await
                        .unwrap();
                }
            }
        }
        node.export_pass_at(now()).await.unwrap();
        assert_eq!(table(dir.path()).await, want(&sent, floor));
        // a deleted stream's files leave the store too (their grace is 0 here)
        node.export_pass_at(now()).await.unwrap();
        let files = walk(dir.path());
        let mut live = 0;
        let t = Exporter::open(&config(data.path(), dir.path()).export.unwrap()).unwrap();
        for p in t.read_log_table(&t.prefix).await.unwrap().files.keys() {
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
        let t = t.read_log_table(&t.prefix).await.unwrap();
        let last = std::fs::read(dir.path().join("_delta_log/_last_checkpoint"));
        assert_eq!(last.is_ok(), t.next > 2, "version {}", t.next - 1);
        // (each checkpoint at a multiple of 2, and the last named with its actions' count)
        let log = dir.path().join("_delta_log");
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
        let x = node.exporter.as_ref().unwrap();
        assert!(x.root().await.table.as_ref().unwrap().removed.is_empty());
        // (review of an earlier change: a _last_checkpoint that names a checkpoint not there, as a writer of
        // an older version leaves it, is passed over for the newest there)
        std::fs::write(log.join("_last_checkpoint"), br#"{"version":1,"size":2}"#).unwrap();
        let again = Exporter::open(&config(data.path(), dir.path()).export.unwrap()).unwrap();
        assert_eq!(again.read_log_table(&again.prefix).await.unwrap(), t);
    }

    /// Why (audit §7.2; the diff's mutants): the export's PUTs are the node's background
    /// uploads too, and wait their turn under the object store's upload limit with the packs'
    /// (`obj::Uploads`, one a node): a large export cannot take ingest's network either.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_export_s_puts_go_through_the_node_s_upload_limit() {
        let (data, table, store) = (
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
        );
        let mut c = NodeConfig::single(0, "a", data.path().into(), "tok".into());
        c.segment_size = 64 << 10;
        let o = serde_json::json!({
            "url": format!("file://{}", store.path().display()),
            "upload_bytes_per_sec": 1_000_000_000u64,
        });
        c.object_store = Some(serde_json::from_value(o).unwrap());
        let x = serde_json::json!({
            "url": format!("file://{}", table.path().display()),
            "max_delay_ms": 0, "interval_ms": 60_000,
        });
        c.export = Some(serde_json::from_value(x).unwrap());
        let class = StreamConfig {
            export: true,
            ..Default::default()
        };
        c.streams.insert("s".into(), class);
        let node = LocalNode::open(c).await.unwrap();
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let b = Batch::encode(&log, 0, &[(1, &b"e"[..])]).unwrap();
        assert!(node.append(1, b).await.is_success());
        let u = node
            .uploader
            .as_ref()
            .unwrap()
            .packer
            .uploads
            .clone()
            .unwrap();
        assert_eq!(u.bytes.load(Relaxed), 0);
        // (an export pass alone: no pack is put)
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
        assert!(u.bytes.load(Relaxed) > 0, "the export's PUTs counted");
    }

    /// Why (E5, mutants): compaction merges a partition's small files only up to
    /// `target_file_bytes` of them (eight files of a kilobyte's event each are not one file at a
    /// target of 6000 bytes, and none grows past it), and keeps the rows of a class with remote
    /// retention that are within it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_merge_stops_at_the_target_size_and_keeps_rows_within_retention() {
        let (data, table, store) = (
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
        );
        let class = StreamConfig {
            export: true,
            tier: true,
            retention_ms: Some(3_600_000),
            remote_retention_ms: Some(3_600_000),
            ..Default::default()
        };
        let more = serde_json::json!({ "compact_files": 2, "compact_grace_ms": 0, "target_file_bytes": 6000 });
        let node = open_with(
            data.path(),
            table.path(),
            Some(store.path()),
            &[("s", class)],
            more,
        )
        .await;
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let url = format!("file://{}", table.path().display());
        for seq in 0..8u64 {
            let e: Vec<u8> = (0..1000).map(|_| rand::random::<u8>()).collect();
            let b = Batch::encode(&log, seq, &[(seq + 1, &e[..])]).unwrap();
            assert!(node.append(1, b).await.is_success());
            node.export_pass_at(crate::store::now_ms()).await.unwrap();
        }
        let x = Exporter::open(&serde_json::from_value(serde_json::json!({ "url": url })).unwrap())
            .unwrap();
        let t = x.read_log_table(&x.prefix).await.unwrap();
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
        let mut seqs: Vec<u64> = scan(&url).await.unwrap().iter().map(|r| r.1.seq).collect();
        seqs.sort();
        assert_eq!(
            seqs,
            (0..8).collect::<Vec<_>>(),
            "each row once, none expired"
        );
        // (deleted, then compacted before a commit removes the files: the merge drops every
        // row, its removes a change of the data)
        node.deleted("s", 2, crate::store::now_ms());
        {
            let x = node.exporter.as_ref().unwrap();
            let mut states = x.state.lock().await;
            let st = states.get_mut("_").unwrap();
            let picked: Vec<(String, File)> = (st.table.as_ref().unwrap().files.iter())
                .take(2)
                .map(|(p, f)| (p.clone(), f.clone()))
                .collect();
            let dir = picked[0].0.rsplit_once('/').unwrap().0.to_string();
            x.merge(&node, st, &dir, picked, crate::store::now_ms())
                .await
                .unwrap();
        }
        assert!(
            scan(&url).await.unwrap().len() < 8,
            "a merge dropped deleted rows"
        );
    }

    /// A node of `classes` exporting to `table` (and with an object store at `store`).
    async fn open_with(
        data: &std::path::Path,
        table: &std::path::Path,
        store: Option<&std::path::Path>,
        classes: &[(&str, StreamConfig)],
        more: serde_json::Value,
    ) -> Arc<LocalNode> {
        let mut c = NodeConfig::single(0, "a", data.into(), "tok".into());
        c.segment_size = 64 << 10;
        if let Some(store) = store {
            let o = serde_json::json!({ "url": format!("file://{}", store.display()) });
            c.object_store = Some(serde_json::from_value(o).unwrap());
        }
        let mut x = serde_json::json!({
            "url": format!("file://{}", table.display()),
            "max_delay_ms": 0,
            "interval_ms": 60_000,
        });
        for (k, v) in more.as_object().into_iter().flatten() {
            x[k] = v.clone();
        }
        c.export = Some(serde_json::from_value(x).unwrap());
        for (k, class) in classes {
            c.streams.insert(k.to_string(), class.clone());
        }
        LocalNode::open(c).await.unwrap()
    }

    /// Why: one stream whose summary never reads again must not keep the others' events out of
    /// the table; the pass says what it lacks.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_stream_that_never_reads_again_keeps_no_other_out_of_the_table() {
        use crate::test_util::{put, unreadable};
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let class = StreamConfig {
            export: true,
            ..Default::default()
        };
        let classes = [("bad", class.clone()), ("good", class)];
        let more = serde_json::json!({});
        let node = open_with(data.path(), table.path(), None, &classes, more).await;
        for stream in ["bad", "good"] {
            put(&node, stream, 0).await;
        }
        unreadable(&node, "bad").await;
        let e = (node.export_pass_at(crate::store::now_ms()).await).unwrap_err();
        assert!(format!("{e:#}").contains("\"bad\""), "{e:#}");
        let url = format!("file://{}", table.path().display());
        assert_eq!(scan(&url).await.unwrap().len(), 1, "good's event");
    }

    /// Why (the ExportShared model, `note_held`): a pass that fails forgets what it had read and
    /// not committed, and those logs are noted no more. The next looks at everything the node
    /// holds, or their events are in no table until a restart. One whose table is loaded does
    /// not: a look walks every stream.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn what_a_failed_pass_had_read_is_read_again_and_no_other_pass_looks_at_everything() {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let class = StreamConfig {
            export: true,
            ..Default::default()
        };
        let more = serde_json::json!({ "max_delay_ms": 10_000 });
        let node = open_with(data.path(), table.path(), None, &[("s", class)], more).await;
        crate::test_util::put(&node, "s", 0).await;
        let x = node.exporter.as_ref().unwrap();
        let url = format!("file://{}", table.path().display());
        // read, and too little waits for a commit
        let now = crate::store::now_ms();
        node.export_pass_at(now).await.unwrap();
        assert!(x.dirty.noted().1.is_empty());
        // (a look would find that every stream reads)
        let hour = std::time::Duration::from_secs(3600);
        *x.looked.lock().await = crate::store::Unread::until(crate::clock::now() + hour);
        node.export_pass_at(now).await.unwrap();
        assert!(x.looked.lock().await.waits(), "a look, of a loaded table");
        *x.looked.lock().await = Default::default();
        x.faults.lock().fail_commit = true;
        assert!(node.export_pass_at(now + 20_000).await.is_err());
        for i in 0..2 {
            node.export_pass_at(now + 20_000 * (i + 2)).await.unwrap();
        }
        assert_eq!(scan(&url).await.unwrap().len(), 1);
    }

    const AGE: u64 = 60_000;

    /// Why: a `tier: false` class's sequences that local retention took before the export read
    /// them are not in the table, and are counted (the model's `count_skipped`), and what
    /// follows them is exported.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_class_trimmed_before_it_exports_counts_what_it_skipped() {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let class = StreamConfig {
            retention_ms: Some(AGE),
            export: true,
            ..Default::default()
        };
        let node = open_with(
            data.path(),
            table.path(),
            None,
            &[("s", class)],
            serde_json::json!({}),
        )
        .await;
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        // (the first exported, its watermark 1: what retention takes past it is skipped)
        for seq in 0..4u64 {
            let b = Batch::encode(&log, seq, &[(seq, b"x")]).unwrap();
            assert!(node.append(1, b).await.is_success());
            if seq == 0 {
                node.export_pass_at(crate::store::now_ms()).await.unwrap();
            }
        }
        node.apply_retention_at(crate::store::now_ms() + 2 * AGE)
            .await
            .unwrap();
        let trimmed = (1..4).filter(|&s| node.store.trimmed(&log, s)).count() as u64;
        assert!(trimmed > 0, "retention took some of it");
        let b = Batch::encode(&log, 4, &[(4, b"y")]).unwrap();
        assert!(node.append(1, b).await.is_success());
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
        let x = node.exporter.as_ref().unwrap();
        assert_eq!(x.stats.skipped.load(Relaxed), trimmed);
        let rows = scan(&format!("file://{}", table.path().display()))
            .await
            .unwrap();
        let seqs: Vec<u64> = rows.iter().map(|r| r.1.seq).collect();
        assert!(
            seqs.contains(&0) && seqs.contains(&4) && seqs.len() as u64 == 5 - trimmed,
            "{seqs:?}"
        );
    }

    /// Why: a node exports by passes of its own (`until_fault`), says so in `/metrics`, and a
    /// commit whose version another writer took (the model's `create`) reads the other's commit
    /// and commits at the next version (ExportShared's `rebase`); one that moved a log this
    /// node read is refused (`txn_check`), and the next pass reads the table again. A
    /// class to export on a node with no export is refused at the start; a node with none
    /// exports nothing.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_node_exports_by_itself_and_a_version_taken_is_read_again() {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let class = StreamConfig {
            export: true,
            ..Default::default()
        };
        let node = open_with(
            data.path(),
            table.path(),
            None,
            &[("s", class.clone())],
            serde_json::json!({ "interval_ms": 10 }),
        )
        .await;
        let runs = node.clone();
        let task = tokio::spawn(async move { runs.until_fault().await });
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let b = Batch::encode(&log, 0, &[(0, b"a")]).unwrap();
        assert!(node.append(1, b).await.is_success());
        let url = format!("file://{}", table.path().display());
        let deadline = crate::clock::now() + Duration::from_secs(20);
        while scan(&url).await.map_or(0, |r| r.len()) < 1 {
            assert!(crate::clock::now() < deadline, "no pass exported it");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let m = node.metrics();
        for series in [
            "leader0_export_rows_total 1",
            "leader0_export_commits_total",
            "leader0_export_lag_seconds",
            "leader0_export_skipped_total 0",
        ] {
            assert!(m.contains(series), "{series} in {m}");
        }
        // a pass of its own that fails is said, and the next goes on (`until_fault`)
        let x = node.exporter.as_ref().unwrap();
        x.faults.lock().fail_commit = true;
        let b = Batch::encode(&log, 1, &[(1, b"b")]).unwrap();
        assert!(node.append(1, b).await.is_success());
        while x.stats.failures.load(Relaxed) == 0 {
            assert!(crate::clock::now() < deadline, "no pass failed");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        while scan(&url).await.map_or(0, |r| r.len()) < 2 {
            assert!(
                crate::clock::now() < deadline,
                "no pass after it exported it"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        task.abort();
        let _ = task.await;
        // (another node, whose passes are the test's alone: `until_fault`'s run on)
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let url = format!("file://{}", table.path().display());
        let node = open_with(
            data.path(),
            table.path(),
            None,
            &[("s", class.clone())],
            serde_json::json!({}),
        )
        .await;
        let b = Batch::encode(&log, 0, &[(0, b"a")]).unwrap();
        assert!(node.append(1, b).await.is_success());
        // another writer takes the next version
        let x = node.exporter.as_ref().unwrap();
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
        let next = x.root().await.table.as_ref().unwrap().next;
        let theirs = encode(&[Action {
            txn: Some(Txn {
                app_id: "theirs".into(),
                version: 7,
                last_updated: None,
            }),
            ..Default::default()
        }]);
        std::fs::write(
            table.path().join(format!("_delta_log/{next:020}.json")),
            &theirs,
        )
        .unwrap();
        let b = Batch::encode(&log, 1, &[(1, b"b")]).unwrap();
        assert!(node.append(1, b).await.is_success());
        // (a batch waits for a pass: the lag says how long)
        tokio::time::sleep(Duration::from_millis(5)).await;
        let m = node.metrics();
        let lag = m
            .lines()
            .find(|l| l.starts_with("leader0_export_lag_seconds "));
        let lag: f64 = lag.unwrap().split(' ').nth(1).unwrap().parse().unwrap();
        assert!(lag > 0.0, "{m}");
        // (caught up: the version after theirs, and no pass failed)
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
        let rows = scan(&url).await.unwrap();
        let mut seqs: Vec<u64> = rows.iter().map(|r| r.1.seq).collect();
        seqs.sort();
        assert_eq!(seqs, [0, 1]);
        assert_eq!(
            x.root().await.table.as_ref().unwrap().txns.get("theirs"),
            Some(&7)
        );
        assert_eq!(x.stats.failures.load(Relaxed), 0);
        // a version that moved the watermark of a log this node read (another node exported
        // it meanwhile): what it read goes, and the table is read again
        let b = Batch::encode(&log, 2, &[(2, b"c")]).unwrap();
        assert!(node.append(1, b).await.is_success());
        let next = x.root().await.table.as_ref().unwrap().next;
        let moved = encode(&[Action {
            txn: Some(Txn {
                app_id: app_id(&log),
                version: 3,
                last_updated: None,
            }),
            ..Default::default()
        }]);
        let at = table.path().join(format!("_delta_log/{next:020}.json"));
        std::fs::write(at, &moved).unwrap();
        let e = node
            .export_pass_at(crate::store::now_ms())
            .await
            .unwrap_err();
        assert!(format!("{e:#}").contains("another node"), "{e:#}");
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
        assert_eq!(scan(&url).await.unwrap().len(), 2, "seq 2 is the other's");
        assert_eq!(x.stats.failures.load(Relaxed), 1);
        drop(node);
        // refusals, and a node with none
        let other = tempfile::tempdir().unwrap();
        let mut c = NodeConfig::single(0, "a", other.path().into(), "tok".into());
        c.streams.insert("s".into(), class);
        let e = LocalNode::open(c.clone()).await.err().unwrap();
        assert!(format!("{e:#}").contains("export"), "{e:#}");
        c.streams.clear();
        let plain = LocalNode::open(c).await.unwrap();
        plain.export_pass_at(crate::store::now_ms()).await.unwrap();
        assert!(!plain.metrics().contains("leader0_export_"));
    }

    /// Why: with `remote_retention_ms`, a file goes from the table once its newest row is past
    /// it (the model's `expire`, `file_level`), and no row already past it is written.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_file_past_remote_retention_leaves_the_table_whole() {
        let (data, table, store) = (
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
        );
        // (half the minute the next pass is on by: the appends are neither past it at the first
        // pass nor within it at the next, on a machine that takes seconds over them)
        const KEPT: u64 = 30_000;
        let class = StreamConfig {
            retention_ms: Some(AGE),
            tier: true,
            remote_retention_ms: Some(KEPT),
            export: true,
            ..Default::default()
        };
        let node = open_with(
            data.path(),
            table.path(),
            Some(store.path()),
            &[("s", class)],
            serde_json::json!({}),
        )
        .await;
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let url = format!("file://{}", table.path().display());
        for seq in 0..2u64 {
            let b = Batch::encode(&log, seq, &[(seq + 1, b"x")]).unwrap();
            assert!(node.append(1, b).await.is_success());
        }
        let now = crate::store::now_ms();
        node.export_pass_at(now).await.unwrap();
        assert_eq!(scan(&url).await.unwrap().len(), 2);
        let x = node.exporter.as_ref().unwrap();
        {
            let st = x.root().await;
            let t = st.table.as_ref().unwrap();
            let edge = t.files.values().map(|f| f.max_accept_ms).max().unwrap() + KEPT;
            assert!(
                x.follow(&node, t, edge).is_empty(),
                "at its retention, kept"
            );
            assert_eq!(x.follow(&node, t, edge + 1).len(), 1);
        }
        let b = Batch::encode(&log, 2, &[(3, b"x")]).unwrap();
        assert!(node.append(1, b).await.is_success());
        // (a minute on: the file's newest row is past retention, and so is the new row)
        node.export_pass_at(now + 60_000).await.unwrap();
        assert!(scan(&url).await.unwrap().is_empty());
        let files = || {
            let all = walk(table.path());
            all.into_iter().filter(|f| f.ends_with(".parquet")).count()
        };
        assert_eq!(files(), 1, "removed, kept for compact_grace_ms");
        node.export_pass_at(now + 120_000).await.unwrap();
        assert_eq!(files(), 0, "then deleted");
        assert_eq!(x.stats.removed.load(Relaxed), 1);
        let st = x.root().await;
        let wm = st.table.as_ref().unwrap().txns.get(&app_id(&log)).copied();
        assert_eq!(wm, Some(3), "the watermark past it");
    }

    /// Why: a commit the store refuses (not a version taken: its own error) fails the pass,
    /// which forgets what it read; once the store takes commits again, the table holds every
    /// row once (the file put before the refusal an orphan).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_commit_the_store_refuses_is_made_again_once_it_takes_it() {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let class = StreamConfig {
            export: true,
            ..Default::default()
        };
        let node = open_with(
            data.path(),
            table.path(),
            None,
            &[("s", class)],
            serde_json::json!({}),
        )
        .await;
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let b = Batch::encode(&log, 0, &[(0, b"a")]).unwrap();
        assert!(node.append(1, b).await.is_success());
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
        // (the log's directory a file: a commit's PUT fails, as a store that refuses it)
        let (dir, aside) = (table.path().join("_delta_log"), table.path().join("aside"));
        std::fs::rename(&dir, &aside).unwrap();
        std::fs::write(&dir, b"not a directory").unwrap();
        let b = Batch::encode(&log, 1, &[(1, b"b")]).unwrap();
        assert!(node.append(1, b).await.is_success());
        let e = node
            .export_pass_at(crate::store::now_ms())
            .await
            .unwrap_err();
        assert!(!format!("{e:#}").contains("taken"), "{e:#}");
        let files = || -> std::collections::BTreeMap<String, Vec<u8>> {
            let all = walk(table.path())
                .into_iter()
                .filter(|f| f.ends_with(".parquet"));
            all.map(|f| (f.clone(), std::fs::read(f).unwrap()))
                .collect()
        };
        let orphaned = files();
        std::fs::remove_file(&dir).unwrap();
        std::fs::rename(&aside, &dir).unwrap();
        // (an event of the same time: the file's times are the orphan's)
        let b = Batch::encode(&log, 2, &[(1, b"c")]).unwrap();
        assert!(node.append(1, b).await.is_success());
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
        let rows = scan(&format!("file://{}", table.path().display()))
            .await
            .unwrap();
        let mut seqs: Vec<u64> = rows.iter().map(|r| r.1.seq).collect();
        seqs.sort();
        assert_eq!(seqs, [0, 1, 2]);
        // (the commit made again, at the same version, a superset, puts a file of its own: the
        // orphan, which a late commit of the first attempt may still name, is as it was put)
        let now = files();
        assert!(
            orphaned.iter().all(|(f, b)| now.get(f) == Some(b)),
            "an orphan rewritten"
        );
        assert_eq!(now.len(), orphaned.len() + 1);
    }

    /// Why: a tier log that left the disk, and whose chunks remote retention took from the
    /// store before it was exported, has nothing to read anywhere: the pass ends there,
    /// exports nothing of it and fails nothing.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_tier_log_gone_from_disk_and_store_exports_nothing_and_fails_nothing() {
        let (data, table, store) = (
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
        );
        let class = StreamConfig {
            retention_ms: Some(AGE),
            tier: true,
            remote_retention_ms: Some(1000),
            export: true,
            ..Default::default()
        };
        let classes = [("s", class)];
        let open = || {
            open_with(
                data.path(),
                table.path(),
                Some(store.path()),
                &classes,
                serde_json::json!({}),
            )
        };
        let node = open().await;
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        for seq in 0..2u64 {
            let b = Batch::encode(&log, seq, &[(seq + 1, b"x")]).unwrap();
            assert!(node.append(1, b).await.is_success());
        }
        let now = crate::store::now_ms();
        node.upload_pass_at(now).await.unwrap();
        node.apply_retention_at(now + 2 * AGE).await.unwrap();
        node.upload_pass_at(now + 2 * AGE).await.unwrap();
        assert!(node.store.trimmed(&log, 1), "off the disk");
        drop(node);
        let node = open().await;
        node.export_pass_at(now + 2 * AGE).await.unwrap();
        let rows = scan(&format!("file://{}", table.path().display()))
            .await
            .unwrap();
        assert!(rows.is_empty());
        // (its start unknown after the restart: nothing counted as skipped either)
        assert_eq!(
            node.exporter.as_ref().unwrap().stats.skipped.load(Relaxed),
            0
        );
    }

    /// Why (code review of this change): a txn's version is a Delta long. A writer's
    /// watermark past `i64::MAX` was committed, a version every later replay refused
    /// (`delta_long`); refused at the commit instead, it failed every pass after its files were
    /// put, every other stream's export stopped and orphans piled up. The log is held where its
    /// watermark still is a long, and the rest of the table goes on: no file is put that no
    /// commit names, and the table reads.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_log_past_a_delta_long_is_held_and_the_rest_of_the_table_goes_on() {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let class = StreamConfig {
            export: true,
            ..Default::default()
        };
        let node = open_with(
            data.path(),
            table.path(),
            None,
            &[("s", class.clone()), ("t", class)],
            serde_json::json!({}),
        )
        .await;
        let log = |stream: &str| LogId {
            stream: stream.into(),
            writer: "w".into(),
            epoch: 1,
        };
        let edge = i64::MAX as u64 - 1;
        let b = Batch::encode(&log("s"), edge, &[(1, b"x")]).unwrap();
        assert!(node.append(1, b).await.is_success());
        let b = Batch::encode(&log("s"), edge + 1, &[(2, b"y")]).unwrap();
        assert!(node.append(1, b).await.is_success());
        for pass in 0..3u64 {
            let b = Batch::encode(&log("t"), pass, &[(3, b"z")]).unwrap();
            assert!(node.append(1, b).await.is_success());
            node.export_pass_at(crate::store::now_ms()).await.unwrap();
        }
        let x = node.exporter.as_ref().unwrap();
        let t = x.read_log_table(&x.prefix).await.unwrap();
        assert_eq!(t.txns.get(&app_id(&log("s"))), Some(&(i64::MAX as u64)));
        assert_eq!(t.txns.get(&app_id(&log("t"))), Some(&3));
        let rows: Vec<_> = scan(&format!("file://{}", table.path().display()))
            .await
            .unwrap()
            .into_iter()
            .map(|(_, r)| (r.stream, r.seq))
            .collect();
        assert_eq!(rows.iter().filter(|(s, _)| s == "t").count(), 3);
        assert_eq!(rows.iter().filter(|(s, _)| s == "s").count(), 1);
        let put = parquet_files(table.path());
        assert_eq!(put, t.files.len(), "no file put that no commit names");
    }

    /// The Parquet files under `dir`, those no commit names too.
    fn parquet_files(dir: &std::path::Path) -> usize {
        let mut put = 0;
        let mut todo = vec![dir.to_path_buf()];
        while let Some(d) = todo.pop() {
            for e in std::fs::read_dir(d).unwrap().flatten() {
                match e.path().is_dir() {
                    true => todo.push(e.path()),
                    false => put += e.path().extension().is_some_and(|x| x == "parquet") as usize,
                }
            }
        }
        put
    }

    /// Why (post-merge review of #79): retention that trims a log past `i64::MAX` moved its
    /// watermark to where the log then begins, past a Delta long, by the skip that has no batch
    /// to hold at: every pass failed at the commit after its files were put, the other streams'
    /// watermarks frozen and orphans piling up. The skip holds at the long too, whether the log
    /// was exported up to it (`exported`) or nothing of it was, and counts as skipped what it
    /// moved over, once.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_log_retention_trims_past_a_delta_long_is_held_and_the_rest_goes_on() {
        for exported in [true, false] {
            let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
            let class = StreamConfig {
                retention_ms: Some(AGE),
                export: true,
                ..Default::default()
            };
            let node = open_with(
                data.path(),
                table.path(),
                None,
                &[("s", class.clone()), ("t", class)],
                serde_json::json!({}),
            )
            .await;
            let log = |stream: &str| LogId {
                stream: stream.into(),
                writer: "w".into(),
                epoch: 1,
            };
            let long = i64::MAX as u64;
            for (stream, seq) in [("s", long - 1), ("s", long), ("t", 0)] {
                let b = Batch::encode(&log(stream), seq, &[(1, b"x")]).unwrap();
                assert!(node.append(1, b).await.is_success());
            }
            if exported {
                node.export_pass_at(crate::store::now_ms()).await.unwrap();
            }
            node.apply_retention_at(crate::store::now_ms() + 2 * AGE)
                .await
                .unwrap();
            let b = Batch::encode(&log("s"), long + 1, &[(2, b"y")]).unwrap();
            assert!(node.append(1, b).await.is_success());
            assert_eq!(
                node.store.begins(&log("s")).unwrap().0,
                long + 1,
                "trimmed past it"
            );
            let x = node.exporter.as_ref().unwrap();
            for pass in 1..4u64 {
                let b = Batch::encode(&log("t"), pass, &[(3, b"z")]).unwrap();
                assert!(node.append(1, b).await.is_success());
                node.export_pass_at(crate::store::now_ms()).await.unwrap();
                let t = x.read_log_table(&x.prefix).await.unwrap();
                assert_eq!(t.txns.get(&app_id(&log("t"))), Some(&(pass + 1)));
                assert_eq!(t.txns.get(&app_id(&log("s"))), Some(&long));
                let put = parquet_files(table.path());
                assert_eq!(put, t.files.len(), "no file put that no commit names");
            }
            // (of `t`, its first event where no pass read it before retention did)
            let skipped = if exported { 0 } else { long + 1 };
            assert_eq!(x.stats.skipped.load(Relaxed), skipped);
        }
    }

    /// Why: a commit with nothing to say (no file, no remove, no watermark moved) writes no
    /// version: an empty commit is no Delta commit, and the replay would refuse it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_commit_with_nothing_to_say_writes_no_version() {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let class = StreamConfig {
            export: true,
            ..Default::default()
        };
        let node = open_with(
            data.path(),
            table.path(),
            None,
            &[("s", class)],
            serde_json::json!({}),
        )
        .await;
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
        let x = node.exporter.as_ref().unwrap();
        let mut st = x.root().await;
        let next = st.table.as_ref().unwrap().next;
        x.commit(&node, &mut st, vec![], crate::store::now_ms())
            .await
            .unwrap();
        assert_eq!(st.table.as_ref().unwrap().next, next);
        let commits = std::fs::read_dir(table.path().join("_delta_log"))
            .unwrap()
            .count() as u64;
        assert_eq!(commits, next);
        drop(st);
        // (a log waiting 5 s is 5 s of lag)
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        x.dirty.note_at(&log, crate::store::now_ms() - 5000);
        let mut m = String::new();
        x.metrics(&mut m);
        let lag: f64 = (m.lines())
            .find_map(|l| l.strip_prefix("leader0_export_lag_seconds "))
            .unwrap()
            .parse()
            .unwrap();
        assert!((5.0..60.0).contains(&lag), "{lag}");
    }

    /// Why: a row waits in its partition (its key's value, its event time's day, its accept
    /// time's where it has none) with its promoted columns, and past `max_open_partitions` a
    /// commit's new key partitions are `_other` (the model's `cap` and `overflow`); what waits
    /// is counted to `target_file_bytes`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_row_waits_in_its_partition_and_past_the_cap_in_other() {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let more = serde_json::json!({
            "key": { "name": "sym", "from": { "json": "/s" } },
            "columns": [{ "name": "p", "from": { "json": "/p" }, "type": "double" }],
            "max_open_partitions": 1,
        });
        let node = open_with(data.path(), table.path(), None, &[], more).await;
        let x = node.exporter.as_ref().unwrap();
        let day = 86_400_000_000;
        let row = |s: &str, event_time_us: u64, accept_ms: u64| Row {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
            seq: 0,
            event_time_us,
            accept_ms,
            key: b"k".to_vec(),
            payload: format!(r#"{{"s":"{s}","p":1.5}}"#).into_bytes(),
            cols: vec![],
            messages: vec![],
        };
        let rows = vec![
            row("A", 2 * day, 9),
            row("A", 2 * day + 1, 9),
            row("B", 2 * day, 9),
            row("A", 0, 3 * day / 1000),
        ];
        let mut st = State::default();
        x.hold(rows, 7, &mut st);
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

    /// Why (review of an earlier change): a day partition comes from a client's event time, so days count
    /// against `max_open_partitions` as key values do: events of 10,000 days are not 10,000
    /// PUTs a commit; past the cap they go to the day they were accepted.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn event_times_of_many_days_open_no_more_partitions_than_the_cap() {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let more = serde_json::json!({ "max_open_partitions": 2 });
        let node = open_with(data.path(), table.path(), None, &[], more).await;
        let x = node.exporter.as_ref().unwrap();
        let day = 86_400_000_000;
        let rows = (1..=6).map(|d| Row {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
            seq: d,
            event_time_us: d * day,
            accept_ms: 9 * day / 1000,
            key: vec![],
            payload: vec![],
            cols: vec![],
            messages: vec![],
        });
        let mut st = State::default();
        x.hold(rows.collect(), 7, &mut st);
        let got: Vec<(&str, usize)> = (st.rows.iter())
            .map(|(p, r)| (&p.dt[..], r.len()))
            .collect();
        assert_eq!(
            got,
            [("1970-01-02", 1), ("1970-01-03", 1), ("1970-01-10", 4)]
        );
    }

    /// Why: what waits is committed once it reaches `target_file_bytes` or waited
    /// `max_delay_ms`, and not before.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_commit_waits_for_its_size_or_its_delay() {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let class = StreamConfig {
            export: true,
            ..Default::default()
        };
        let more = serde_json::json!({ "max_delay_ms": 60_000, "target_file_bytes": 200 });
        let node = open_with(data.path(), table.path(), None, &[("s", class)], more).await;
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let url = format!("file://{}", table.path().display());
        let now = crate::store::now_ms();
        let mut rows = vec![];
        for seq in 0..3u64 {
            let b = Batch::encode(&log, seq, &[(seq + 1, &[b'x'; 100][..])]).unwrap();
            assert!(node.append(1, b).await.is_success());
            node.export_pass_at(now).await.unwrap();
            rows.push(scan(&url).await.unwrap().len());
        }
        node.export_pass_at(now + 60_000).await.unwrap();
        rows.push(scan(&url).await.unwrap().len());
        assert_eq!(
            rows,
            [0, 2, 2, 3],
            "164 bytes wait, 328 go, then the third by its delay"
        );
    }

    /// Why: a batch with no accept time on record (a `PCAP` chunk from before the node kept
    /// them) is taken as accepted at its newest event, not at the epoch: it is neither under
    /// `dt=1970-01-01` nor past remote retention for that alone, and it is counted.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_batch_with_no_accept_time_is_taken_at_its_newest_event_and_counted() {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let node = open_with(data.path(), table.path(), None, &[], serde_json::json!({})).await;
        let x = node.exporter.as_ref().unwrap();
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let day = 86_400_000_000;
        let b =
            Batch::parse(Batch::encode(&log, 0, &[(day, b"a"), (2 * day, b"b")]).unwrap()).unwrap();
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
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_copy_in_a_log_read_later_is_skipped_whatever_an_earlier_log_read() {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let class = StreamConfig {
            export: true,
            ..Default::default()
        };
        let more = serde_json::json!({ "dedup_window_ms": 1000 });
        let classes = [("s", class.clone()), ("t", class)];
        let node = open_with(data.path(), table.path(), None, &classes, more).await;
        let mut seqs = std::collections::HashMap::new();
        let mut append = async |stream: &str, writer: &str, key: &[u8]| {
            let log = LogId {
                stream: stream.into(),
                writer: writer.into(),
                epoch: 1,
            };
            let seq = seqs.entry(log.clone()).or_insert(0u64);
            let b = Batch::encode_keyed(&log, *seq, &[(1, key, b"{}")]).unwrap();
            assert!(node.append(1, b).await.is_success());
            *seq += 1;
        };
        // (s: writer a's x, b's copy of it, a's y a window on; t: a's z, b's copy, a's z a
        // window on: z twice, b's copy within the first's window)
        append("s", "a", b"x").await;
        append("s", "b", b"x").await;
        append("t", "a", b"z").await;
        append("t", "b", b"z").await;
        tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
        append("s", "a", b"y").await;
        append("t", "a", b"z").await;
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
        let rows = scan(&format!("file://{}", table.path().display()))
            .await
            .unwrap();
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
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_backlog_is_committed_as_it_is_read_never_held_whole() {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let class = StreamConfig {
            export: true,
            ..Default::default()
        };
        let more = serde_json::json!({ "target_file_bytes": 1000, "max_delay_ms": 60_000 });
        let node = open_with(data.path(), table.path(), None, &[("s", class)], more).await;
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        for seq in 0..50u64 {
            let b = Batch::encode(&log, seq, &[(seq + 1, &[b'x'; 100][..])]).unwrap();
            assert!(node.append(1, b).await.is_success());
        }
        let now = crate::store::now_ms();
        node.export_pass_at(now).await.unwrap();
        let url = format!("file://{}", table.path().display());
        // (164 bytes a row as counted: the seventh reaches 1000, and its file is put; the
        // fiftieth, alone, waits for its delay)
        assert_eq!(
            scan(&url).await.unwrap().len(),
            49,
            "seven files in one pass"
        );
        node.export_pass_at(now + 60_000).await.unwrap();
        assert_eq!(scan(&url).await.unwrap().len(), 50);
        let files: Vec<usize> = (walk(table.path()).into_iter())
            .filter(|f| f.ends_with(".parquet"))
            .map(|f| rows_of(std::fs::read(f).unwrap().into()).unwrap().len())
            .collect();
        assert!(
            files.len() == 8 && files.iter().all(|&n| n <= 7),
            "{files:?}"
        );
        let st = node.exporter.as_ref().unwrap().root().await;
        assert!(st.rows.is_empty() && st.bytes == 0);
    }

    /// Why (E3, the ExportTakeover model's `lease` off): two nodes hold one log, as a stream's
    /// replicas do, and both export it to one table whoever owns it, an old owner still in
    /// its pass after the lease moved: PutMode::Create of the version after the one read,
    /// and a pass that is refused reads the table again, keep each event in the table once.
    #[test]
    fn two_nodes_exporting_one_log_keep_each_event_once() {
        let steps = prop::collection::vec((0u8..3, 1u32..3), 1..16);
        proptest!(ProptestConfig { cases: 12, ..ProptestConfig::default() }, |(steps in steps)| {
            let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
            rt.block_on(async {
                let (a, b, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
                let classes = [("s", StreamConfig { export: true, ..Default::default() })];
                let more = || serde_json::json!({});
                let nodes = [
                    open_with(a.path(), table.path(), None, &classes, more()).await,
                    open_with(b.path(), table.path(), None, &classes, more()).await,
                ];
                let log = LogId { stream: "s".into(), writer: "w".into(), epoch: 1 };
                let url = format!("file://{}", table.path().display());
                let mut seq = 0u64;
                for (what, n) in steps {
                    match what {
                        // (the same batch on both, as replicas hold it)
                        0 => {
                            for _ in 0..n {
                                let b = Batch::encode(&log, seq, &[(seq + 1, b"e")]).unwrap();
                                for node in &nodes {
                                    assert!(node.append(1, b.clone()).await.is_success());
                                }
                                seq += 1;
                            }
                        }
                        i => _ = nodes[i as usize - 1].export_pass_at(crate::store::now_ms()).await,
                    }
                    let mut got: Vec<u64> = scan(&url).await.unwrap().iter().map(|r| r.1.seq).collect();
                    got.sort();
                    assert!(got.windows(2).all(|w| w[0] != w[1]), "an event twice: {got:?}");
                    assert!(got.iter().all(|&s| s < seq));
                }
                // (each passes until the table holds what it read, a refused pass again)
                for _ in 0..4 {
                    for node in &nodes {
                        let _ = node.export_pass_at(crate::store::now_ms()).await;
                    }
                }
                let mut got: Vec<u64> = scan(&url).await.unwrap().iter().map(|r| r.1.seq).collect();
                got.sort();
                assert_eq!(got, (0..seq).collect::<Vec<_>>());
            });
        });
    }

    /// Why (E3): a node exports a stream only while its cluster says it does (`route`: the
    /// archive's first fresh node), to its tenant's table; until then the stream's logs wait
    /// noted, its lag not this node's, and once it does (a takeover) they are read from the
    /// table's watermark.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_stream_another_node_exports_waits_and_is_read_once_this_node_does() {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let class = StreamConfig {
            export: true,
            ..Default::default()
        };
        let node = open_with(
            data.path(),
            table.path(),
            None,
            &[("t1/*", class)],
            serde_json::json!({}),
        )
        .await;
        let x = node.exporter.as_ref().unwrap();
        let mine = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let m = mine.clone();
        let route = move |s: &str| {
            m.load(Relaxed)
                .then(|| (s.split('/').next().unwrap().to_string(), false))
        };
        assert!(x.route.set(Box::new(route)).is_ok());
        let log = LogId {
            stream: "t1/s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        for seq in 0..3u64 {
            let b = Batch::encode(&log, seq, &[(seq + 1, b"x")]).unwrap();
            assert!(node.append(1, b).await.is_success());
        }
        let tenant = format!("file://{}/t1", table.path().display());
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
        assert!(!table.path().join("t1").exists(), "another node's");
        let lag = |x: &Exporter| {
            let mut m = String::new();
            x.metrics(&mut m);
            m.contains("leader0_export_lag_seconds 0\n")
        };
        assert!(lag(x), "no lag of a stream another node exports");
        mine.store(true, Relaxed);
        assert!(!lag(x), "this node's now, waiting");
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
        let rows = scan(&tenant).await.unwrap();
        assert_eq!(
            rows.len(),
            3,
            "read once this node exports it, to its tenant's table"
        );
    }

    /// A route of a test: stream `mine` to its tenant's table (the part before its `/`), the
    /// others to none, as a cluster says where this node is the archiver of `mine` alone.
    fn route_of(mine: &'static str) -> Route {
        Box::new(move |s: &str| {
            (s == mine).then(|| (s.split('/').next().unwrap().to_string(), false))
        })
    }

    /// Why (E3, review of an earlier change; the ExportShared model's `rebase`): a tenant's table has a
    /// writer a stream, its archiver, so two nodes commit to it by design. A commit whose version
    /// the other writer took reads what it missed and commits at the next: no pass fails, and
    /// each event is in the table once (the reference), however the passes interleave.
    #[test]
    fn two_writers_of_one_table_commit_their_own_logs_and_no_pass_fails() {
        let steps = prop::collection::vec(0u8..4, 1..16);
        proptest!(ProptestConfig { cases: 12, ..ProptestConfig::default() }, |(steps in steps)| {
            let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
            rt.block_on(async {
                let (a, b, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
                let classes = [("t1/*", StreamConfig { export: true, ..Default::default() })];
                let more = || serde_json::json!({});
                let nodes = [
                    open_with(a.path(), table.path(), None, &classes, more()).await,
                    open_with(b.path(), table.path(), None, &classes, more()).await,
                ];
                let names = ["t1/a", "t1/b"];
                for (node, name) in nodes.iter().zip(names) {
                    assert!(node.exporter.as_ref().unwrap().route.set(route_of(name)).is_ok());
                }
                let url = format!("file://{}/t1", table.path().display());
                let mut seqs = [0u64; 2];
                let mut steps = steps;
                // (each passes at the end, twice: the table holds every event)
                steps.extend([2, 3, 2, 3]);
                for what in steps {
                    match what {
                        // (the same batch on both, as replicas hold it)
                        0 | 1 => {
                            let l = what as usize;
                            let log = LogId { stream: names[l].into(), writer: "w".into(), epoch: 1 };
                            let b = Batch::encode(&log, seqs[l], &[(seqs[l] + 1, b"e")]).unwrap();
                            for node in &nodes {
                                assert!(node.append(1, b.clone()).await.is_success());
                            }
                            seqs[l] += 1;
                        }
                        i => nodes[i as usize - 2].export_pass_at(crate::store::now_ms()).await.unwrap(),
                    }
                    let rows = if table.path().join("t1").exists() { scan(&url).await.unwrap() } else { vec![] };
                    let mut got: Vec<(String, u64)> = rows.iter().map(|r| (r.1.stream.clone(), r.1.seq)).collect();
                    got.sort();
                    assert!(got.windows(2).all(|w| w[0] != w[1]), "an event twice: {got:?}");
                }
                let mut got: Vec<(String, u64)> = scan(&url).await.unwrap().iter().map(|r| (r.1.stream.clone(), r.1.seq)).collect();
                got.sort();
                let want: Vec<(String, u64)> = (0..2).flat_map(|l| (0..seqs[l]).map(move |s| (names[l].to_string(), s))).collect();
                assert_eq!(got, want);
            });
        });
    }

    /// Why (E3, review of an earlier change; the ExportShared model's `note_held`): a node restarted while
    /// another node exports a stream it holds knows nothing noted; once it takes the stream
    /// over, the stream's tail is read from the table's watermark, though nothing is appended
    /// to it again.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_node_restarted_takes_over_a_stream_s_tail_with_no_append_after() {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let classes = [(
            "t1/*",
            StreamConfig {
                export: true,
                ..Default::default()
            },
        )];
        let node = open_with(
            data.path(),
            table.path(),
            None,
            &classes,
            serde_json::json!({}),
        )
        .await;
        let log = LogId {
            stream: "t1/s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        for seq in 0..3u64 {
            let b = Batch::encode(&log, seq, &[(seq + 1, b"x")]).unwrap();
            assert!(node.append(1, b).await.is_success());
        }
        drop(node);
        let node = open_with(
            data.path(),
            table.path(),
            None,
            &classes,
            serde_json::json!({}),
        )
        .await;
        let x = node.exporter.as_ref().unwrap();
        let mine = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let m = mine.clone();
        let route = move |s: &str| m.load(Relaxed).then(|| (s[..2].to_string(), false));
        assert!(x.route.set(Box::new(route)).is_ok());
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
        mine.store(true, Relaxed);
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
        let tenant = format!("file://{}/t1", table.path().display());
        assert_eq!(scan(&tenant).await.unwrap().len(), 3, "the tail taken over");
    }

    /// Why: every append is noted for the export (`LocalNode::durable`), the logs of streams no
    /// export class names among them; a pass settles those at once, so none waits for ever.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_log_of_no_export_class_waits_no_pass() {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let class = StreamConfig {
            export: true,
            ..Default::default()
        };
        let node = open_with(
            data.path(),
            table.path(),
            None,
            &[("s", class)],
            serde_json::json!({}),
        )
        .await;
        let log = LogId {
            stream: "other".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let b = Batch::encode(&log, 0, &[(1, b"x")]).unwrap();
        assert!(node.append(1, b).await.is_success());
        let x = node.exporter.as_ref().unwrap();
        assert!(!x.dirty.all().is_empty(), "noted");
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
        assert!(x.dirty.all().is_empty(), "settled");
    }

    /// Why (E3, review of an earlier change): a pass that fails settles none of the logs of its table, so
    /// the export's lag goes on growing while the store is down; and it is counted.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_failed_pass_leaves_its_logs_waiting_and_its_lag_growing() {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let class = StreamConfig {
            export: true,
            ..Default::default()
        };
        let node = open_with(
            data.path(),
            table.path(),
            None,
            &[("s", class)],
            serde_json::json!({}),
        )
        .await;
        let x = node.exporter.as_ref().unwrap();
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let b = Batch::encode(&log, 0, &[(1, b"x")]).unwrap();
        assert!(node.append(1, b).await.is_success());
        x.dirty.note_at(&log, crate::store::now_ms() - 5000);
        x.faults.lock().fail_commit = true;
        assert!(node.export_pass_at(crate::store::now_ms()).await.is_err());
        assert_eq!(x.stats.failures.load(Relaxed), 1);
        let mut m = String::new();
        x.metrics(&mut m);
        let lag = m
            .lines()
            .find_map(|l| l.strip_prefix("leader0_export_lag_seconds "));
        let lag: f64 = lag.unwrap().parse().unwrap();
        assert!(lag >= 5.0, "the log still waits: {m}");
    }

    /// Why (E3, review of an earlier change): on a cluster every table is under the export's url, each in
    /// a directory of its own (`_`: the streams of no tenant), so none nests inside another (a
    /// VACUUM of one would take the others' files), and a table no stream goes to is not made.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_cluster_s_tables_sit_side_by_side_and_one_no_stream_goes_to_is_not_made() {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let class = StreamConfig {
            export: true,
            ..Default::default()
        };
        let node = open_with(
            data.path(),
            table.path(),
            None,
            &[("*", class)],
            serde_json::json!({}),
        )
        .await;
        let x = node.exporter.as_ref().unwrap();
        let mine = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let m = mine.clone();
        let route = move |s: &str| {
            m.load(Relaxed)
                .then(|| (s.split_once('/').map_or("_", |t| t.0).to_string(), false))
        };
        assert!(x.route.set(Box::new(route)).is_ok());
        for stream in ["s", "t1/s"] {
            let log = LogId {
                stream: stream.into(),
                writer: "w".into(),
                epoch: 1,
            };
            let b = Batch::encode(&log, 0, &[(1, b"x")]).unwrap();
            assert!(node.append(1, b).await.is_success());
        }
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
        assert_eq!(walk(table.path()), Vec::<String>::new(), "no table");
        mine.store(true, Relaxed);
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
        assert!(
            !table.path().join("_delta_log").exists(),
            "no table at the url"
        );
        for t in ["_", "t1"] {
            let url = format!("file://{}/{t}", table.path().display());
            assert_eq!(scan(&url).await.unwrap().len(), 1, "{t}");
        }
    }

    /// Why (E3, review of an earlier change): a deleted tenant's table is emptied by its streams' exporter
    /// (each file removed, then deleted from the store), what its streams held since is not
    /// written, and their logs wait no more.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_deleted_tenant_s_table_is_emptied_and_its_logs_settled() {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let class = StreamConfig {
            export: true,
            ..Default::default()
        };
        let more = serde_json::json!({ "compact_grace_ms": 0 });
        let node = open_with(data.path(), table.path(), None, &[("t1/*", class)], more).await;
        let x = node.exporter.as_ref().unwrap();
        let gone = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let g = gone.clone();
        let route = move |_: &str| Some(("t1".to_string(), g.load(Relaxed)));
        assert!(x.route.set(Box::new(route)).is_ok());
        let log = LogId {
            stream: "t1/s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let append = |seq: u64| {
            let node = node.clone();
            let log = log.clone();
            async move {
                let b = Batch::encode(&log, seq, &[(seq + 1, b"x")]).unwrap();
                assert!(node.append(1, b).await.is_success());
            }
        };
        append(0).await;
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
        let tenant = format!("file://{}/t1", table.path().display());
        assert_eq!(scan(&tenant).await.unwrap().len(), 1);
        gone.store(true, Relaxed);
        append(1).await;
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
        assert_eq!(scan(&tenant).await.unwrap().len(), 0, "emptied");
        let parquet = walk(table.path())
            .into_iter()
            .filter(|f| f.ends_with(".parquet"));
        assert_eq!(parquet.count(), 0, "its files deleted from the store");
        assert!(x.dirty.all().is_empty(), "its logs wait no more");
    }

    fn walk(d: &std::path::Path) -> Vec<String> {
        let mut out = vec![];
        for e in std::fs::read_dir(d).unwrap().flatten() {
            let p = e.path();
            if p.is_dir() {
                out.extend(walk(&p));
            } else {
                out.push(p.display().to_string());
            }
        }
        out
    }

    /// Why: a pass that loaded its table notes no log again. `State::loaded` was set by the
    /// Iceberg pass alone, so a Delta export noted every held log on every pass.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_delta_pass_that_loaded_its_table_is_loaded() {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let node = open_with(
            data.path(),
            table.path(),
            None,
            &[(
                "s",
                StreamConfig {
                    export: true,
                    ..Default::default()
                },
            )],
            serde_json::json!({}),
        )
        .await;
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
        let x = node.exporter.as_ref().unwrap();
        let states = x.state.lock().await;
        assert!(!states.is_empty() && states.values().all(|s| s.loaded));
    }

    /// Why (mutants of an earlier change): what waits is counted with its messages, each its content and
    /// 64 bytes, as its payload and key are: what triggers a commit at `target_file_bytes`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn what_waits_is_counted_with_its_messages() {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let node = open_with(
            data.path(),
            table.path(),
            None,
            &[(
                "s",
                StreamConfig {
                    export: true,
                    ..Default::default()
                },
            )],
            serde_json::json!({}),
        )
        .await;
        let x = node.exporter.as_ref().unwrap();
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let mut r = row(&log, 0, 1, 1, b"key".to_vec(), b"payload".to_vec());
        r.messages = vec![
            Message {
                hash: 1,
                role: None,
                content: "abcd".into(),
                first_seen_ns: 0,
                conversation_id: None
            };
            2
        ];
        let mut st = State::default();
        x.hold(vec![r], 7, &mut st);
        assert_eq!(st.bytes, (7 + 3 + 64) + 2 * (4 + 64));
    }

    /// Why (E5, the ExportCompact model's `live_check`, on every build): a compaction refused
    /// because another node committed meanwhile reads the versions it missed, and finding a
    /// file it merges no longer live (the other node merged it) drops its own merge.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_merge_of_files_another_node_merged_is_dropped() {
        let (a, b, table) = (
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
        );
        let classes = [(
            "s",
            StreamConfig {
                export: true,
                ..Default::default()
            },
        )];
        let more =
            |files: u64| serde_json::json!({ "compact_files": files, "compact_grace_ms": 60_000 });
        let na = open_with(a.path(), table.path(), None, &classes, more(0)).await;
        let nb = open_with(b.path(), table.path(), None, &classes, more(3)).await;
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        for seq in 0..3u64 {
            let b = Batch::encode(&log, seq, &[(seq + 1, b"e")]).unwrap();
            for node in [&na, &nb] {
                assert!(node.append(1, b.clone()).await.is_success());
            }
            // (A commits the first two; B the third, then merges all three)
            let node = if seq < 2 { &na } else { &nb };
            node.export_pass_at(crate::store::now_ms()).await.unwrap();
        }
        let url = format!("file://{}", table.path().display());
        assert_eq!(live_files(&url).await.unwrap().len(), 1, "B merged");
        let x = na.exporter.as_ref().unwrap();
        let mut states = x.state.lock().await;
        let st = states.get_mut("_").unwrap();
        let picked: Vec<(String, File)> = (st.table.as_ref().unwrap().files.iter())
            .map(|(p, f)| (p.clone(), f.clone()))
            .collect();
        assert_eq!(picked.len(), 2, "A's view, before B's merge");
        let dir = picked[0].0.rsplit_once('/').unwrap().0.to_string();
        // (first overtaken by a delete: dropped before its commit, the table as it was)
        x.faults.lock().overtaken = 1;
        let now = crate::store::now_ms();
        x.merge(&na, st, &dir, picked.clone(), now).await.unwrap();
        assert_eq!(st.table.as_ref().unwrap().files.len(), 2, "no commit");
        x.merge(&na, st, &dir, picked, crate::store::now_ms())
            .await
            .unwrap();
        drop(states);
        assert_eq!(live_files(&url).await.unwrap().len(), 1);
        let mut seqs: Vec<u64> = scan(&url).await.unwrap().iter().map(|r| r.1.seq).collect();
        seqs.sort();
        assert_eq!(seqs, [0, 1, 2], "each event once");
    }

    /// Why (mutants of an earlier change's review): a checkpoint keeps the tombstones of files removed
    /// within `compact_grace_ms`, as a reader of the version before still reads them.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_checkpoint_keeps_the_tombstones_within_their_grace() {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let classes = [(
            "s",
            StreamConfig {
                export: true,
                ..Default::default()
            },
        )];
        let more = serde_json::json!({ "compact_files": 2, "checkpoint_interval": 1, "compact_grace_ms": 60_000 });
        let node = open_with(data.path(), table.path(), None, &classes, more).await;
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        for seq in 0..2u64 {
            let b = Batch::encode(&log, seq, &[(seq + 1, b"e")]).unwrap();
            assert!(node.append(1, b).await.is_success());
            node.export_pass_at(crate::store::now_ms()).await.unwrap();
        }
        let dir = table.path().join("_delta_log");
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

    proptest! {
        #![proptest_config(ProptestConfig { cases: 24, ..ProptestConfig::default() })]
        #[test]
        fn the_export_takes_the_reference_s_steps(steps in prop::collection::vec(step(), 1..14)) {
            tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap().block_on(run(steps));
        }
    }
}

/// A build's kind (`Ext`) as the exporter calls it: a test's kind `fake` (a named source and
/// a list column, its rows split, sorted, its events decoded where they say so, and each of
/// its steps counted), against what Core alone does (`NoExt`).
#[cfg(test)]
mod props_ext {
    use super::*;
    use crate::node::{NodeConfig, StreamConfig};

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
                    kind: Kind::Long,
                },
                Column {
                    name: "l".into(),
                    from: Source::Named("l".into()),
                    kind: Kind::List,
                },
            ];
            Ok(())
        }
        fn fits(_: &ExportConfig, table: &Table) -> Result<()> {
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
        ) -> Option<(Vec<crate::proto::Event>, Option<u64>)> {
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
        async fn commit<A: crate::addon::Addon>(
            _: &Exporter<Self>,
            _: &LocalNode<A>,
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
        fn due<A: crate::addon::Addon>(
            _: &Exporter<Self>,
            _: &LocalNode<A>,
            _: &State<Self>,
            _: u64,
        ) -> bool {
            false
        }
        async fn tidy<A: crate::addon::Addon>(
            _: &Exporter<Self>,
            _: &LocalNode<A>,
            st: &mut State<Self>,
            _: u64,
        ) -> Result<()> {
            st.side.add("tidy");
            Ok(())
        }
    }

    fn url(d: &std::path::Path) -> String {
        format!("file://{}", d.display())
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
        assert!(
            e.contains("\"fake\"") && e.contains(crate::addon::NOT_IN_BUILD),
            "{e}"
        );
        let env: ExportConfig =
            serde_json::from_value(serde_json::json!({ "url": "memory:///" })).unwrap();
        assert_eq!(env.kind, ExportKind::Envelope);
        let doc = serde_json::json!({ "a": [1] });
        assert_eq!(Source::Named("a".into()).take(b"", Some(&doc)), None);
        assert_eq!(Kind::List.of(&doc["a"]), None);
        assert!(NoExt::fits(&env, &Table::default()).is_ok());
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
        let node = LocalNode::open(c).await.unwrap();
        let x = Exporter::open(&env).unwrap();
        let mut st = State::default();
        NoExt::open(&x, &mut st).await.unwrap();
        NoExt::commit(&x, &node, &mut st, &[], &[], 0)
            .await
            .unwrap();
        NoExt::put(&x, &mut st).await.unwrap();
        assert!(!NoExt::due(&x, &node, &st, 0));
        NoExt::tidy(&x, &node, &mut st, 0).await.unwrap();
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
        let node = LocalNode::open(c).await.unwrap();
        let x = serde_json::json!({ "url": url(table.path()), "kind": "fake" });
        let x = Exporter::<Fake>::open_as(&serde_json::from_value(x).unwrap()).unwrap();
        let mut st = State::default();
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let b = |p: &[u8]| Batch::parse(Batch::encode(&log, 4, &[(1, p)]).unwrap()).unwrap();
        let back = x.rows_of(&node, &b(b"back:"), 4, 0, 0, 0, &mut st);
        assert_eq!(back.unwrap(), Some(2));
        assert!(st.rows.is_empty());
        let none = x.rows_of(&node, &b(b"enc:{}"), 4, 0, 0, 0, &mut st);
        assert_eq!(none.unwrap(), None);
        let rows: Vec<_> = st.rows.values().flatten().collect();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].cols, [None, None]);
    }

    /// Why: a build's kind takes part in each step of a pass where its hooks say (its table
    /// where it puts it, its sources and list columns, its rows split and sorted, its steps
    /// before the table is read, around a commit and at the end), and its encoded events are
    /// decoded on any export: the table holds what it says, in Core's format.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_build_s_kind_takes_part_in_each_step_of_a_pass() {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let mut c = NodeConfig::single(0, "a", data.path().into(), "tok".into());
        let core = serde_json::json!({ "url": url(&data.path().join("core")) });
        c.export = Some(serde_json::from_value(core).unwrap());
        let class = StreamConfig {
            export: true,
            ..Default::default()
        };
        c.streams.insert("s".into(), class);
        let node = LocalNode::open(c).await.unwrap();
        let x = serde_json::json!({ "url": url(table.path()), "kind": "fake", "max_delay_ms": 0, "compact_files": 2, "compact_grace_ms": 0 });
        let x = Exporter::<Fake>::open_as(&serde_json::from_value(x).unwrap()).unwrap();
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        for seq in 0..2u64 {
            let p = format!("enc:{{\"n\":{seq},\"l\":[\"a\",{seq}]}}");
            let b = Batch::encode(&log, seq, &[(1_796_428_800_000_000, p.as_bytes())]).unwrap();
            assert!(node.append(1, b).await.is_success());
            x.dirty.note(&log);
            x.pass(&node, crate::store::now_ms()).await.unwrap();
        }
        let steps = x.state.lock().await["_"].side.0.clone();
        let want = [
            ("commit", 2),
            ("decode", 2),
            ("open", 1),
            ("put", 2),
            ("tidy", 2),
        ];
        assert_eq!(steps, BTreeMap::from(want));
        // (a pass with no rows and none of the kind's removes due commits nothing)
        let commits = x.stats.commits.load(Relaxed);
        x.pass(&node, crate::store::now_ms()).await.unwrap();
        assert_eq!(x.stats.commits.load(Relaxed), commits);
        // (merged into one file at the second pass, its rows sorted by the kind's order)
        let got = scan(&url(&table.path().join("t"))).await.unwrap();
        let rows: Vec<_> = got.into_iter().map(|r| r.1).collect();
        assert_eq!(rows.iter().map(|r| r.seq).collect::<Vec<_>>(), [1, 0]);
        assert_eq!(rows[1].payload, b"split");
        let l = |seq: &str| Some(Val::List(vec!["a".into(), seq.into()]));
        assert_eq!(rows[1].cols, [Some(Val::Long(0)), l("0")]);
        assert_eq!(rows[0].cols, [Some(Val::Long(1)), l("1")]);
        // (a table the kind did not make, refused by it before Core's own check)
        let other = serde_json::json!({ "url": url(&data.path().join("core")) });
        let o: ExportConfig = serde_json::from_value(other).unwrap();
        let t = Exporter::open(&o).unwrap();
        let made = t
            .replay(t.prefix(), o.schema_string(), o.layout())
            .await
            .unwrap();
        assert!(Fake::fits(x.cfg(), &made).is_err());
        // (a kind's table is read far more than written: its files at zstd's 9, Core's at 1)
        assert_eq!((x.level(), t.level()), (9, 1));
    }
}

/// The partition value decoder of a path read from the store never panics, and reads only
/// what `escape` writes.
#[cfg(kani)]
mod proofs {
    use super::*;

    /// The key partition's sanitiser, a byte at a time (`escape`, `key_dir`): a byte's escape
    /// holds no `/`, reads back as the byte, and starts with `%` exactly when it is one, so no
    /// byte's is a prefix of another's: a value's directory is the value's alone. (The `_`
    /// a reserved value gets, `key_value`, and the whole strings: `props`.)
    #[kani::proof]
    #[kani::unwind(5)]
    fn a_byte_s_escape_reads_back_and_holds_no_slash() {
        let c: u8 = kani::any();
        let (e, n) = escaped(c);
        assert!(!e[..n].contains(&b'/'));
        assert!((n == 3) == (e[0] == b'%'));
        assert!(unescaped(&e[..n]) == Ok((c, n)));
    }

    /// The count of a Parquet footer's schema elements (`footer_elements`, what bounds how
    /// deep the `parquet` crate's recursion goes): it never panics on any file of up to 24
    /// bytes, and counts only a file whose ends are `PAR1`, whose footer (the length it says,
    /// within the file) begins with field 1, and whose count fits an i32. (That the count is
    /// the crate's: `props::a_footer_s_schema_counts_as_the_parquet_crate_reads_it`.)
    #[kani::proof]
    #[kani::unwind(25)]
    fn footer_elements_never_panics_and_counts_only_a_version_then_a_schema() {
        let b: [u8; 24] = kani::any();
        let len: usize = kani::any();
        kani::assume(len <= b.len());
        let f = &b[..len];
        if let Some((n, footer)) = footer_elements(f) {
            assert!(len >= 12 && f[..4] == *b"PAR1" && f[len - 4..] == *b"PAR1");
            let at = len
                - 8
                - u32::from_le_bytes([f[len - 8], f[len - 7], f[len - 6], f[len - 5]]) as usize;
            assert!(f[at] == 0x15);
            assert!(n <= i32::MAX as usize && at + footer == len - 8);
        }
    }

    /// The directory decoder (`unescape`, a byte at a time): it never panics, on any bytes,
    /// and reads only what `escaped` writes, so one directory is one value.
    #[kani::proof]
    #[kani::unwind(5)]
    fn unescaped_never_panics_and_reads_only_what_escape_writes() {
        let b: [u8; 4] = kani::any();
        let len: usize = kani::any();
        kani::assume(len <= b.len());
        if let Ok((v, n)) = unescaped(&b[..len]) {
            let (e, m) = escaped(v);
            assert!(n == m && n <= len && e[..m] == b[..n]);
        }
    }
}
