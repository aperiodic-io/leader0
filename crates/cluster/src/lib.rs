//! Leader0 mesh POC: leaderless, per-writer-log replication over TCP.
//!
//! See `docs/ARCHITECTURE.md` at the repository root.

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
pub mod import;
pub use leader0_node::dedup;
pub use leader0_node::metrics;
pub use leader0_node::node_key;
pub mod node;
mod owner;
use leader0_node::obj;
pub use leader0_node::owned;
pub use leader0_node::store;
pub use leader0_node::summary;
pub use leader0_node::wal;
pub use leader0_wire::placement;
pub use leader0_wire::proto;
pub use leader0_wire::rpc;
pub use leader0_wire::transport;

/// Allocations on this thread: what a test counts work by where time would be noise.
#[cfg(test)]
#[allow(unsafe_code)]
pub(crate) mod allocs {
    use std::alloc::{GlobalAlloc, Layout, System};
    use std::cell::Cell;

    thread_local!(static N: Cell<u64> = const { Cell::new(0) });

    struct Counting;
    // SAFETY: each call is the system allocator's, with the caller's own arguments; only a
    // counter is added
    unsafe impl GlobalAlloc for Counting {
        unsafe fn alloc(&self, l: Layout) -> *mut u8 {
            let _ = N.try_with(|n| n.set(n.get() + 1));
            unsafe { System.alloc(l) }
        }
        unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
            unsafe { System.dealloc(p, l) }
        }
    }

    #[global_allocator]
    static A: Counting = Counting;

    /// This thread's allocations so far (two reads' difference: what ran between them).
    pub fn count() -> u64 {
        N.with(Cell::get)
    }
}
