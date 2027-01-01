//! A client's `Kind::SubscribeMany` frames, to a whole node (`client_reqs.rs`).
#![no_main]
#[path = "client_reqs.rs"]
mod client;
use leader0_wire::proto::Kind;

libfuzzer_sys::fuzz_target!(|a: client::Asks<{ Kind::SubscribeMany as u8 }>| client::sends(a));
