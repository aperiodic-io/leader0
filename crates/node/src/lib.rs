//! Leader0's local node: the WAL over the segment log, the stream store and its summaries, the
//! object-store uploader, dedup. `leader0-cluster` builds the cluster on it (the design notes, step F).

// (README.md, Build, test, run: fallocate, /proc and /sys, and durability tested on Linux alone)
#[cfg(not(target_os = "linux"))]
compile_error!("the leader0 node runs on Linux only (README.md); the client SDKs build anywhere");

pub mod addon;
pub use leader0_export::archive;
pub mod backup;
pub mod community;
pub use leader0_storage::clock;
pub use leader0_wire::chunks;
pub use leader0_wire::client;
pub mod dedup;
#[cfg(feature = "export")]
pub use leader0_export::export;
#[cfg(feature = "export")]
pub mod export_host;
#[cfg(all(test, feature = "export"))]
mod export_tests;
pub mod gate;
pub mod manifest;
pub use leader0_export::metrics;
pub mod node;
pub use leader0_export::obj;
pub mod owned;
pub mod owner;
pub mod panics;
mod smallmap;
pub use leader0_export::sigterm;
pub use leader0_wire::proto;
pub use leader0_wire::rpc;
pub mod store;
pub use leader0_export::summary;
#[cfg(any(test, feature = "test-util"))]
pub mod test_util;
pub mod tier;
pub mod timed;
mod to_end;
pub use leader0_wire::transport;
pub mod wal;
