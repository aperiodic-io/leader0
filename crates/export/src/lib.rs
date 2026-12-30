//! What the cell and the old engine share of `leader0-node`, moved out of it so that the cell no
//! longer needs it (docs/SIMPLIFICATION.md, step E1).
#[cfg(not(target_os = "linux"))]
compile_error!("the leader0 node runs on Linux only (README.md); the client SDKs build anywhere");

pub mod archive;
pub use leader0_storage::clock;
pub mod metrics;
pub mod obj;
pub use leader0_wire::proto;
pub mod sigterm;
pub mod summary;
