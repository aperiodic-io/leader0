//! The log's records as a disk may give them back: recovery reads them or refuses, and what it
//! reads can be asked for.
#![no_main]
use leader0_cell::wal::Wal;
use leader0_storage::record::Meta;
use leader0_storage::{Config, Log};
use libfuzzer_sys::fuzz_target;
use raft::eraftpb::ConfState;

const KEYS: [&[u8]; 5] = [b"e", b"c", b"h", b"r", b"?"];

fuzz_target!(|records: Vec<(u8, u64, u64, u32, u64, Vec<u8>)>| {
    let dir = tempfile::tempdir().unwrap();
    let cfg = || Config {
        segment_size: 1 << 20,
        spares: 0,
        ..Config::new(dir.path())
    };
    let mut log = Log::open(cfg()).unwrap();
    for (key, first_seq, tag, count, accept_ms, payload) in records.into_iter().take(16) {
        let m = Meta {
            key: KEYS[key as usize % 5].into(),
            first_seq,
            count: count.max(1),
            tag,
            time_ms: 0,
            accept_ms,
        };
        if log.append_bytes(&[(m, payload.into())]).is_err() {
            return;
        }
    }
    drop(log);
    let Ok(wal) = Wal::open(cfg(), ConfState::default(), (0, 0)) else {
        return;
    };
    let s = &wal.store;
    let (first, last) = (s.first(), s.last());
    for i in (first..=last).take(32) {
        let _ = (s.whole(i), s.term_of(i), s.entry(i));
    }
});
