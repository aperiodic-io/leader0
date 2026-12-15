//! Leader0 mesh POC: leaderless, per-writer-log replication over TCP.
//!
//! See `docs/ARCHITECTURE.md` at the repository root.

// (the acceptance suite's steps name this crate as their dependents do)
#[cfg(feature = "acceptance")]
extern crate self as leader0_cluster;

#[cfg(feature = "acceptance")]
#[path = "../tests/acceptance/lib.rs"]
pub mod acceptance;
pub mod archive;
/// The `leader0-node` binary's commands, for each edition's binary.
#[doc(hidden)]
pub mod cli;
#[doc(hidden)] // (public for the `leader0-node` binaries only)
pub use leader0_storage::clock;
pub use leader0_wire::chunks;
pub use leader0_wire::client;
pub mod consensus;
pub mod control;
pub use leader0_node::dedup;
// (the clients' history checker: test drivers only, the acceptance suite, the simulation and the
// harness; `history` opts an external one in)
#[cfg(any(test, feature = "history"))]
pub mod history;
pub use leader0_node::metrics;
pub mod node;
use leader0_node::obj;
pub use leader0_node::owned;
pub use leader0_node::store;
pub use leader0_node::summary;
pub use leader0_node::wal;
pub use leader0_wire::placement;
pub use leader0_wire::proto;
pub use leader0_wire::rpc;
pub use leader0_wire::transport;
