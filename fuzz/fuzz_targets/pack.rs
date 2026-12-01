//! Any bytes a store hands back as a session pack (`precog_node::packs::decode`) are decoded
//! or refused: no panic, and no more memory than the reader's cap whatever the bytes claim
//! (libFuzzer's memory limit is the check). Three ways in, since a checksum and a zstd frame
//! stand before the parser: the bytes as they are; behind a valid header and checksum (the
//! length and the frame are the fuzzer's); and as what a well-formed frame holds (the log's
//! names, its range and its batches are the fuzzer's).
#![no_main]
use libfuzzer_sys::fuzz_target;
use precog_node::packs::{MAGIC, VERSION, decode};
use precog_node::proto::LogId;

const MAX: u64 = 1 << 20;

fn sealed(parts: &[&[u8]]) -> Vec<u8> {
    let mut v = parts.concat();
    let crc = crc32c::crc32c(&v);
    v.extend_from_slice(&crc.to_le_bytes());
    v
}

fuzz_target!(|data: &[u8]| {
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    let _ = decode(data, &log, 1, MAX);
    let _ = decode(&sealed(&[MAGIC, &[VERSION], data]), &log, 1, MAX);
    let frame = zstd::bulk::compress(data, 1).unwrap();
    let len = (data.len() as u64).to_le_bytes();
    if let Ok(pack) = decode(&sealed(&[MAGIC, &[VERSION], &len, &frame]), &log, 1, MAX) {
        // a pack to 1 holds the log's first event, and nothing else
        assert!(pack.from == 0 && pack.batches.last().unwrap().0.end == 1);
    }
});
