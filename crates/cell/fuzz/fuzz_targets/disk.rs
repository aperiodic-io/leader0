//! `cell.json`: a node opens on any bytes of it, or refuses; and on any line under the right hash.
#![no_main]
use leader0_cell::core::{Config, Core};
use libfuzzer_sys::fuzz_target;

fn open(b: &[u8]) {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("cell.json"), b).unwrap();
    let log = leader0_storage::Config {
        segment_size: 1 << 20,
        spares: 0,
        ..leader0_storage::Config::new(dir.path().join("log"))
    };
    let cfg = Config {
        node: 1,
        nodes: vec![1, 2, 3],
        dir: dir.path().into(),
        log,
        segment: (1000, 1 << 20),
        retention_bytes: None,
        retention_interval_ms: 1000,
        waits_ms: 1000,
        dedup: None,
        retention_ms: None,
        keeps: Default::default(),
        archive: None,
        shares: Default::default(),
        max_writer_logs_per_stream: leader0_cell::table::LOGS_MAX as u64,
    };
    let _ = Core::<()>::open(cfg, 7);
}

fuzz_target!(|b: &[u8]| {
    open(b);
    let line = b.split(|&b| b == b'\n').next().unwrap_or_default();
    let sum = xxhash_rust::xxh3::xxh3_64(line);
    open(&[line, format!("\n{sum:016x}\n").as_bytes()].concat());
});
