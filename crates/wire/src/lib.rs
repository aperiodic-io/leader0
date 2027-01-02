//! Shared wire protocol, RPC framing, TLS transport, chunking, cursor, control-plane
//! wire commands, and low-level mesh client.
// (`codec` alone has unsafe code, one block it gives its reason for)
#![deny(unsafe_code)]

pub mod chunks;
pub mod client;
#[cfg(any(test, feature = "serve"))]
pub mod clock;
#[cfg(not(any(test, feature = "serve")))]
mod clock;
/// The trace codec: an event stored as one zstd frame (level 3) that has its writer log's
/// previous event as its prefix. Opt-in per stream
/// (`Producer::set_extents`, `Consumer::set_extents`); the broker stores the result as any
/// events. An agent's request that repeats the conversation so far costs what is new in it
/// (about 1.6 times fewer bytes than format version 1's, the codec it replaces).
///
/// The events of a writer log form *chains*: each event's frame names the bytes of the one
/// before it, and a *root* names nothing. A chain does not grow for ever: a root starts a new
/// one after `Extents::reset_events` events or `Extents::arena_bytes` bytes. Every event says
/// how far back its chain's root is, so a reader that begins anywhere goes back to the root,
/// and one whose root is gone (retention) passes over to the next root.
///
/// One event's bytes (before the chunk tag of `Producer::set_chunked`, which this mode uses):
///
/// ```text
/// VERSION (1 byte) | back | one zstd frame
/// ```
///
/// `back` is a LEB128 varint: the distance in sequence numbers from this event's first chunk to
/// the first chunk of its chain's root (0: this event is the root). The frame is one standard
/// frame and nothing after it: it says the event's length (at most `MAX_EVENT_BYTES`), carries
/// its checksum, and names no dictionary (`frame`). Version 1 was the extents codec's
/// (arena recipes); its events are refused, with their version named.
///
/// The SDKs of other languages have this same file behind a C ABI: `leader0-codec`
/// (clients/codec) compiles it alone, without this crate's networking, for wasm and Python.
pub mod codec;
pub mod control;
pub mod cursor;
pub mod extents;
/// Forks of owned streams: the fork event, a refusal, how a fork asked again goes on (a cell's
/// `serve::fork`, and the agents' node's).
pub mod fork;
pub mod import;
// (under test always: `cargo test -p leader0-wire` and a mutant's run have its tests)
#[cfg(any(test, feature = "serve"))]
pub mod keys;
pub mod owned;
pub mod proto;
pub mod rpc;
#[cfg(any(test, feature = "serve"))]
pub mod serve;
pub mod transport;
