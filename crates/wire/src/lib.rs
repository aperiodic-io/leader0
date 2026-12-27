//! Shared wire protocol, RPC framing, TLS transport, placement, chunking, cursor, control-plane
//! wire commands, and low-level mesh client.
// (`codec` alone has unsafe code, one block it gives its reason for)
#![deny(unsafe_code)]

pub mod chunks;
pub mod client;
pub mod codec;
#[cfg(any(test, feature = "serve"))]
pub mod clock;
#[cfg(not(any(test, feature = "serve")))]
mod clock;
pub mod control;
pub mod cursor;
pub mod import;
// (under test always: `cargo test -p leader0-wire` and a mutant's run have its tests)
#[cfg(any(test, feature = "serve"))]
pub mod keys;
pub mod owned;
pub mod placement;
pub mod proto;
pub mod rpc;
#[cfg(any(test, feature = "serve"))]
pub mod serve;
pub mod transport;
