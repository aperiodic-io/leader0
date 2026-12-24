//! Copying a prefix's streams from one cluster into another (`Kind::Import`; the Import model,
//! crates/models/src/import.rs): what the copier asks of the source's nodes, and hands to the
//! target's. Each request is about the node it is sent to, and is passed on to no other.

use crate::proto::{Control, LogId};
use serde::{Deserialize, Serialize};

/// The head of a `Kind::Import` frame (`encode_owner`'s body). `token`: of the suspension the
/// target's prefix is under, which a request of the copier goes through; None: under none.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum Import {
    /// The streams with `prefix` the node knows, after `after`: those it holds nothing of any
    /// more too, whose writers go on where they were, and deleted ones.
    Streams { prefix: String, after: String },
    /// What the node holds of a stream, its writer logs after `after`'s (writer, epoch).
    Held {
        stream: String,
        after: Option<(String, u64)>,
    },
    /// A log's batches from `from` on, those only the object store holds too: answered as
    /// `Kind::TimedBatches`, each with when it was accepted (0: not known). None: no more.
    Fetch { log: LogId, from: u64 },
    /// The readers' positions in the streams with `prefix`, after `after`'s (group, stream).
    Positions {
        prefix: String,
        after: Option<(String, String)>,
    },
    /// Batches to store, `encode_timed_batches`' body after the head. `keep`: an owned stream's
    /// checkpoint, from which the node's retention keeps it as the source's does.
    Take {
        token: Option<u64>,
        keep: Option<u64>,
    },
    /// What a stream's batches do not say, once the node has them. Answered once it is on disk.
    Settle {
        token: Option<u64>,
        stream: String,
        #[serde(flatten)]
        with: Settle,
    },
    /// An owned stream's copy (`Imported::Held`'s), once the node has its batches.
    Own {
        token: Option<u64>,
        own: Box<Control>,
    },
    /// A reader's position.
    Commit { token: Option<u64>, at: Position },
}

/// What a copy says of a stream beside its batches.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Settle {
    /// It is deleted below this epoch.
    pub floor: u64,
    /// (writer, epoch, from, to): what a log lacks of the range is gone for good.
    pub gone: Vec<(String, u64, u64, u64)>,
}

/// A reader group's position in a stream.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Position {
    pub group: String,
    pub stream: String,
    pub generation: u64,
    pub cursor: Vec<(String, u64, u64)>,
    /// What its readers missed (`crate::cursor::Missed`).
    pub missed: crate::cursor::WireMissed,
}

/// A writer log on a node.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HeldLog {
    pub writer: String,
    pub epoch: u64,
    /// The ranges retention took. What lies between two and is not held may still be written.
    pub gone: Vec<(u64, u64)>,
    /// It is whole to here, but for those.
    pub whole: u64,
    /// One past the highest sequence on its disk.
    pub end: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum Imported {
    /// `node`: who answers.
    Streams {
        node: u32,
        names: Vec<String>,
        more: bool,
    },
    Held {
        floor: u64,
        logs: Vec<HeldLog>,
        more: bool,
        /// An owned stream's copy as the node hands it over (`Control::Own`), which goes to the
        /// target's nodes in an `Import::Own`.
        own: Option<Box<Control>>,
    },
    Positions {
        of: Vec<Position>,
        more: bool,
    },
    /// Which of the batches, by their place, the node's retention had dropped.
    Took {
        expired: Vec<u32>,
    },
    Done,
}
