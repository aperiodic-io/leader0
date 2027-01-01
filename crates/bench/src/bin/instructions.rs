//! The instruction-count gate's benches (bench/perf-gate/instructions.py): small CPU paths of one
//! process, each a fixed operation done n times, to be counted under valgrind's cachegrind.
//!
//!   instructions               # the benches, a `<name> <n> <generation>` line each
//!   instructions <name> <n>    # n operations of that bench
//!
//! The gate runs each at n and at 2n and takes the difference over n, so that what a run does
//! besides its operations (the process's start, the bench's setup, which takes no n) cancels.
//! The inputs are made in the setup, a fixed set the operations go round (n a multiple of its
//! size), so that the second n operations repeat the first; but for `table_insert` and
//! `log_append`, whose operations add to what they work on: theirs is what an operation costs
//! between n and 2n rows or groups.
#![forbid(unsafe_code)]

use leader0_cell::table::Table;
use leader0_storage::record::{self, Meta};
use leader0_storage::{Config, Log};
use leader0_wire::codec::{Decoder, Encoder, Extents};
use leader0_wire::proto::{Batch, LogId};
use std::hint::black_box;

// (the node's allocator: an allocation costs here what it costs there)
#[global_allocator]
static ALLOC: mimalloc::MiMalloc = mimalloc::MiMalloc;

/// The benches, with the n the gate runs each at, and their generation: a bench whose work is
/// meant to change much (an optimisation, a smaller workload) takes the next one, and the gate
/// compares that run with nothing (bench/perf-gate/README.md).
const BENCHES: &[(&str, usize, u32)] = &[
    ("batch_encode", 200, 1),
    ("batch_parse", 200, 1),
    ("trace_encode", 256, 1),
    ("trace_decode", 256, 1),
    ("record_encode", 100, 1),
    ("record_decode", 100, 1),
    ("log_append", 200, 1),
    ("table_insert", 2_000, 1),
    ("table_find", 2_000, 1),
    ("snapshot_row", 2_000, 1),
];

/// A batch's events: 100 of 256 bytes, the wall-clock gate's batches.
fn events() -> Vec<(u64, Vec<u8>)> {
    let payload = |i: u64| (0..256).map(|j| (i * 31 + j) as u8).collect();
    (0..100)
        .map(|i| (1_700_000_000_000_000 + i, payload(i)))
        .collect()
}

fn log_id() -> LogId {
    LogId {
        stream: "market/eu/orders".into(),
        writer: "writer-7".into(),
        epoch: 3,
    }
}

fn batch_encode(n: usize) {
    let (log, evs) = (log_id(), events());
    let evs: Vec<(u64, &[u8])> = evs.iter().map(|(t, p)| (*t, &p[..])).collect();
    for i in 0..n {
        black_box(Batch::encode(&log, i as u64 * 100, &evs).unwrap());
    }
}

fn batch_parse(n: usize) {
    let evs = events();
    let evs: Vec<(u64, &[u8])> = evs.iter().map(|(t, p)| (*t, &p[..])).collect();
    let b = Batch::encode(&log_id(), 0, &evs).unwrap();
    for _ in 0..n {
        black_box(Batch::parse(b.clone()).unwrap());
    }
}

/// An agent's turns: each event the conversation so far and one message more, a chain of 64
/// (the codec's default root after 64 events).
fn turns() -> Vec<Vec<u8>> {
    let mut ev = b"{\"system\":\"You answer questions about orders.\",\"messages\":[".to_vec();
    (0..64u64)
        .map(|i| {
            let said = format!(
                "{{\"role\":\"user\",\"content\":\"what of order {i}? ({})\"}},",
                i * 7919 % 1000
            );
            ev.extend(said.as_bytes());
            ev.clone()
        })
        .collect()
}

fn trace_encode(n: usize) {
    let turns = turns();
    let mut enc = Encoder::new(Extents::default());
    for i in 0..n {
        black_box(enc.encode(i as u64, &turns[i % turns.len()]).unwrap());
    }
}

fn trace_decode(n: usize) {
    let turns = turns();
    let mut enc = Encoder::new(Extents::default());
    let frames: Vec<Vec<u8>> = (0..turns.len())
        .map(|i| enc.encode(i as u64, &turns[i]).unwrap())
        .collect();
    let mut dec = Decoder::default();
    for i in 0..n {
        let (_, body) = leader0_wire::codec::header(&frames[i % frames.len()]).unwrap();
        black_box(dec.decode(body).unwrap());
    }
}

fn meta(i: u64) -> Meta {
    Meta {
        key: b"market/writer-7/1".to_vec(),
        first_seq: i,
        count: 100,
        tag: i,
        time_ms: 1_700_000_000_000,
        accept_ms: 1_700_000_000_000,
    }
}

/// A group of 100 records of 2,700 bytes, a batch of 100 events each.
fn payloads() -> Vec<Vec<u8>> {
    (0..100u64)
        .map(|i| (0..2_700).map(|j| (i * 31 + j) as u8).collect())
        .collect()
}

fn record_encode(n: usize) {
    let p = payloads();
    let mut buf = Vec::with_capacity(300_000);
    for _ in 0..n {
        buf.clear();
        for (i, x) in p.iter().enumerate() {
            record::encode(&mut buf, 7, 4096, i as u64, &meta(i as u64), x);
        }
        black_box(&buf);
    }
}

fn record_decode(n: usize) {
    let mut buf = vec![];
    for (i, x) in payloads().iter().enumerate() {
        record::encode(&mut buf, 7, 4096, i as u64, &meta(i as u64), x);
    }
    for _ in 0..n {
        let (mut off, mut count) = (0, 0u64);
        while let record::Decoded::Record { header, next, .. } = record::decode(&buf, off, 7) {
            count += header.count as u64;
            off = next;
        }
        assert_eq!(count, 100 * 100);
    }
}

/// A group commit of 10 records of 256 bytes. The fsync is the kernel's, which cachegrind does
/// not count: what is counted is the log's own work.
fn log_append(n: usize) {
    let dir = std::env::temp_dir().join(format!("leader0-instructions-{}", std::process::id()));
    let mut cfg = Config::new(&dir);
    cfg.segment_size = 64 << 20; // (no roll: 2n groups are a few MB)
    cfg.spares = 0; // (no thread making spare segments)
    let mut log = Log::open(cfg).unwrap();
    let p: Vec<Vec<u8>> = payloads()
        .into_iter()
        .map(|mut p| {
            p.truncate(256);
            p
        })
        .collect();
    for g in 0..n as u64 {
        let items: Vec<(Meta, &[u8])> = (0..10)
            .map(|i| (meta(g * 10 + i), &p[i as usize][..]))
            .collect();
        black_box(log.append(&items).unwrap());
    }
    drop(log);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// The names of 4,000 streams, the most a run of 2n inserts.
fn names() -> Vec<String> {
    (0..4_000)
        .map(|i| format!("tenant-{}/orders/{i}", i % 37))
        .collect()
}

fn table_insert(n: usize) {
    let names = names();
    let mut t = Table::new(1);
    for name in &names[..n] {
        black_box(t.row(name));
    }
}

fn table_find(n: usize) {
    let names = names();
    let mut t = Table::new(1);
    names.iter().for_each(|name| _ = t.row(name));
    // (1,000 lookups of names spread over the table, in turn: 7 and 4,000 share no factor)
    for i in 0..n {
        black_box(t.find(&names[i % 1_000 * 7 % names.len()]));
    }
}

/// A row of a stream of three writers' logs, as a snapshot writes it (`seg::put_row`).
fn snapshot_row(n: usize) {
    let (mut t, name) = (Table::new(1), "tenant-3/orders/17");
    t.row(name);
    let mut s = t.get(name).unwrap().clone();
    for w in 0..3 {
        let l = s.fresh(&format!("writer-{w}"), 1, 0);
        s.logs.push(l);
    }
    let mut buf = Vec::with_capacity(4096);
    for _ in 0..n {
        buf.clear();
        leader0_cell::seg::put_row(&mut buf, &s);
        black_box(&buf);
    }
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [name, n] = &args[..] else {
        BENCHES
            .iter()
            .for_each(|(name, n, generation)| println!("{name} {n} {generation}"));
        return;
    };
    let n: usize = n.parse().expect("n: a number of operations");
    match name.as_str() {
        "batch_encode" => batch_encode(n),
        "batch_parse" => batch_parse(n),
        "trace_encode" => trace_encode(n),
        "trace_decode" => trace_decode(n),
        "record_encode" => record_encode(n),
        "record_decode" => record_decode(n),
        "log_append" => log_append(n),
        "table_insert" => table_insert(n),
        "table_find" => table_find(n),
        "snapshot_row" => snapshot_row(n),
        _ => panic!("no bench {name}"),
    }
}
