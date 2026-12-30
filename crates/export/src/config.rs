//! What a node's config says of a class of streams (`NodeConfig::streams`, leader0-node's), which
//! the export reads too.

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct StreamConfig {
    /// Keep at most this many bytes of the stream (its oldest batches go first).
    #[serde(default)]
    pub retention_bytes: Option<u64>,
    /// Drop the stream's batches older than this.
    #[serde(default)]
    pub retention_ms: Option<u64>,
    /// Keep the newest event of every key (`cleanup.policy=compact`), through retention and
    /// restarts; the event key is the compaction key, and the stream is never deduplicated.
    #[serde(default)]
    pub compacted: bool,
    /// The nodes that hold the stream. None: the node's `target_copies`.
    /// Every node of a cluster needs the same value, or they disagree on where the stream is.
    #[serde(default)]
    pub copies: Option<u8>,
    /// A setting every build reads and not every build has (arenas, kept by age only, where
    /// it is): a build without it refuses a class that sets
    /// it, by its key, before the node writes anything (`open_with`).
    #[serde(default)]
    pub extents: bool,
    /// The stream stays in the object store past `retention_ms`, and is read from there: its
    /// local retention drops only what the store holds (`tier::trim_tiered`; with the store
    /// away, the stream stays on disk), a read below what the node holds is served from the
    /// store (`Uploader::read_cold`), and a delete asks the store for its writers first
    /// (the Tiered model in crates/models/src/tiered.rs). Needs `retention_ms` and
    /// `NodeConfig::object_store`; refused with `retention_bytes` and `compacted`.
    #[serde(default)]
    pub tier: bool,
    /// How long the object store keeps a `tier` stream's batches, by when each was accepted:
    /// past it the store's chunks go, and a read from the start begins after them. None: for
    /// good.
    #[serde(default)]
    pub remote_retention_ms: Option<u64>,
    /// The stream's events are written to the node's export table as Parquet
    /// (`NodeConfig::export`, `crate::export`), its rows removed there when it is deleted, and
    /// (with `remote_retention_ms`) a file once its newest row is past it. Needs `export`.
    #[serde(default)]
    pub export: bool,
    /// The stream, or class, is owned: its nodes refuse a plain writer's batch of it, and a
    /// claim of it needs a majority (`Rules::owned`), where a stream of no owned class needs
    /// every node for its first claim (docs/ARCHITECTURE.md, the fence-set rule). In a cluster
    /// it goes in the list (`leader0-node place`), which every node then goes by.
    #[serde(default)]
    pub owned: bool,
}

impl StreamConfig {
    /// Whether no owner may write a stream of the class: one whose retention cuts by its own path
    /// keeps neither an owner's numbering nor its checkpoint (`Store::keep` is `trim_stream`'s and
    /// `cut`'s alone).
    pub fn no_owner(&self) -> bool {
        self.tier || self.extents || self.compacted
    }
}

/// The refusal of a flagged class or a request without an addon (the design notes §4.3).
pub const NOT_IN_BUILD: &str = "not in this build";

/// About what a chunk holds of batches.
pub const CHUNK_BYTES: usize = 8 << 20;
/// About what a pack holds before it is put (a test's packs are small: a pass puts several).
pub const PACK_BYTES: usize = if cfg!(any(test, feature = "test-util")) {
    32 << 10
} else {
    CHUNK_BYTES
};

/// The object store a node keeps its logs' chunks in (`NodeConfig::object_store`): the
/// default destination, and (Enterprise) those a tenant can name.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObjectStoreConfig {
    /// `s3://bucket/prefix`, or `file:///dir` (a directory of one writer process: a cluster's
    /// nodes share one in tests and development only): the default destination, the streams of no tenant and of a tenant that names none.
    pub url: String,
    /// The store's options by `object_store`'s names, over the `AWS_*` variables. A
    /// credential belongs in the environment, or in a file the options name.
    #[serde(default)]
    pub options: BTreeMap<String, String>,
    /// What one call to the store may take, its retries included.
    #[serde(default = "timeout_ms")]
    pub timeout_ms: u64,
    /// How often a pass runs: with the time a pack takes to upload, the recovery point while
    /// the store answers (`leader0_archive_lag_seconds`).
    #[serde(default = "interval_ms")]
    pub interval_ms: u64,
    /// A pack whose live chunks are fewer bytes than this percent of it is put again with
    /// them alone (one with a deleted log's chunk at once).
    #[serde(default = "pack_live_percent")]
    pub pack_live_percent: u8,
    /// A pack compaction put again is removed this long after its rewrite read back: a read
    /// of it under way meanwhile still finds it.
    #[serde(default = "compact_grace_ms")]
    pub compact_grace_ms: u64,
    /// A stream that puts at least this many bytes in a pass's pack of its scope is put in a
    /// pack of its own (audit §7.2): its retention then removes that pack whole, never puts
    /// the quiet streams' again. 0: never.
    #[serde(default = "split_stream_bytes")]
    pub split_stream_bytes: u64,
    /// The bytes a second the node's background PUTs (packs, compaction, the export) may
    /// take, past a burst (`obj::Uploads`): ingest keeps the disk and the network while a
    /// backlog uploads. None: no limit. Lifted while the disk write gate is closed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub upload_bytes_per_sec: Option<u64>,
    /// What the upload limit saves up while idle, and puts at once.
    #[serde(default = "upload_burst_bytes")]
    pub upload_burst_bytes: u64,
    /// Enterprise: a node whose heartbeat in a destination is older than this is taken for
    /// gone, and the next node of each of its streams' lists puts them. Longer than a pass
    /// takes. None: 30 s.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub takeover_ms: Option<u64>,
    /// Enterprise: the destinations a tenant's record can name (`leader0-node tenant
    /// --archive`), by name: 1 to 32 of a-z, 0-9 and `-`, and not `default`.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub destinations: BTreeMap<String, Destination>,
}

/// A store a tenant's streams go to (`ObjectStoreConfig::destinations`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Destination {
    /// `s3://bucket/prefix`, or `file:///dir`, as `ObjectStoreConfig::url`.
    pub url: String,
    /// The store's options by `object_store`'s names, over the `AWS_*` variables.
    #[serde(default)]
    pub options: BTreeMap<String, String>,
}

fn timeout_ms() -> u64 {
    10_000
}
fn interval_ms() -> u64 {
    5_000
}
fn pack_live_percent() -> u8 {
    50
}
fn compact_grace_ms() -> u64 {
    60_000
}
fn split_stream_bytes() -> u64 {
    PACK_BYTES as u64 / 4
}
fn upload_burst_bytes() -> u64 {
    2 * CHUNK_BYTES as u64
}
