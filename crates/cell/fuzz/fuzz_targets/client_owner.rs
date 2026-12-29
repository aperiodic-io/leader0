//! A client's `Kind::Owner` frames, to a whole node (`client_reqs.rs`).
#![no_main]
#[path = "client_reqs.rs"]
mod client;
use leader0_wire::proto::Kind;

libfuzzer_sys::fuzz_target!(|a: client::Asks<{ Kind::Owner as u8 }>| client::sends(a));
