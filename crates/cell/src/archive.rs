//! What the engine gives a cell's archive, and what the archive is to answer. The leader has all from
//! the first entry that is not stored to its newest snapshot put in a bucket, off the loop; then the
//! log says so (`op::Kind::Stored`), and only from then on may retention take those entries from the
//! disks (rule `stored_first` of `cell_bucket` in crates/models). Two nodes may be at it at
//! once, a leader and one of before, each by segments of its own: the furthest counts.
use crate::seg::{self, Segs, SnapHead};
use crate::table::Table;
use crate::wal::Store;
use anyhow::Result;
use std::fs::File;
use std::sync::Arc;

/// Entries that are in no archive yet, from `first` on, as a thread of its own reads them.
pub struct Sealed {
    pub first: u64,
    /// Whose segments these are, and of which cell: one made again from an old disk has other entries
    /// under the same numbers, and another line.
    pub node: u32,
    pub line: Vec<u64>,
    pub segs: Segs,
    pub store: Store,
    /// (open: the next snapshot takes its name away)
    pub(crate) snap: File,
}

impl Sealed {
    /// The table as the last of them left it, `SnapHead::upto`. All its rows are in memory.
    pub fn table(&self) -> Result<(SnapHead, Table)> {
        seg::load_of(&self.snap)
    }
}

/// What an archive's pass put: up to which entry, how many chunks of batches, and where the tiered
/// streams' are (`op::Kind::Indexed`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Put {
    pub last: u64,
    pub chunks: u64,
    pub index: Vec<(Box<str>, crate::table::Chunk)>,
}

/// Puts all of it in the bucket and reads it back: what it put.
pub type Archive = Arc<dyn Fn(&Sealed) -> Result<Put> + Send + Sync>;
