//! What a node's config says of a class of streams (`NodeConfig::streams`, leader0-node's), which
//! the export reads too.

use serde::{Deserialize, Serialize};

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
