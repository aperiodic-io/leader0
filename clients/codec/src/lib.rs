//! The trace codec (`leader0_wire::codec`, crates/wire/src/codec.rs) compiled alone, with its
//! encoder behind a C ABI (`abi`, feature `abi`), for the SDKs of other languages: the wire
//! crate's networking does not build for wasm. Never published.
#![deny(unsafe_code)]

#[path = "../../../crates/wire/src/codec.rs"]
mod codec;
pub use codec::*;

#[cfg(any(test, feature = "abi"))]
pub mod abi;
