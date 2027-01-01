//! A client's `Kind::Subscribe` frames, to a whole node (`client_reqs.rs`).
#![no_main]
#[path = "client_reqs.rs"]
mod client;
use leader0_wire::proto::Kind;

libfuzzer_sys::fuzz_target!(|a: client::Asks<{ Kind::Subscribe as u8 }>| client::sends(a));
