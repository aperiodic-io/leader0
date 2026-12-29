//! A cell of one or three nodes with one replicated log (docs/proposals/cell.md): every append, delete, claim, commit and drop
//! is an op in one Raft order, and the log is itself where batches are kept, written once.
//!
//! - `op`: what an entry holds; `peer`: what nodes say to each other.
//! - `wal`: Raft's log and vote, on leader0's storage: one `fdatasync` a group.
//! - `table`: the streams, owners and retention's frontier, from the entries alone.
//! - `archive`: what a cell's archive is given, and answers.
//! - `edition`: what an edition keeps beside them, by ops of the same log.
//! - `mv`: a tenant's move between two cells, as ops of each's log; `moves`: what a node answers
//!   the mover; `mover`: the mover.
//! - `seg`: the indexes and snapshots each node makes of the log on its own; `read`: reads by them;
//!   `copy`: them and the log, sent to a node that lost its disk or fell behind.
//! - `twice`: what the leader has in its log and has not applied, so that it logs no batch twice.
//! - `core`: the node without its sockets, which `core/model_cell` runs three of.
//! - `node`, `serve`, `net`, `tls`: one thread that polls the sockets and does all of the above.
//!
//! The rules named in the comments are those of `crates/models/src/cell_log.rs`.
pub mod archive;
pub mod bucket;
pub mod cli;
pub mod clock;
pub mod copy;
pub mod core;
pub mod dedup;
#[cfg(test)]
mod disk;
pub mod edition;
pub mod export;
pub mod mover;
mod moves;
pub mod mv;
pub mod net;
pub mod node;
pub mod old;
pub mod op;
pub mod peer;
pub mod read;
pub mod reads;
pub mod restore;
pub mod scrub;
pub mod seg;
mod serve;
pub mod share;
mod suspensions;
pub mod table;
pub mod tls;
pub mod twice;
pub mod wal;
#[cfg(test)]
mod world;
