//! What an export file costs to write (`export::write_rows`) and to read back
//! (`export::rows_of`): its time, its size and the most memory each holds past its rows (read:
//! with them). `cargo run --release -p leader0-node --features export
//! --example export_write -- [rows] [level] [runs] [file]`; built at two commits, it compares them.
#![allow(clippy::disallowed_methods)] // (a real clock: it times)
use leader0_node::export::{Column, Row, Val, rows_of, write_rows};
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

struct Counted;
static HELD: AtomicUsize = AtomicUsize::new(0);
static MOST: AtomicUsize = AtomicUsize::new(0);

#[allow(unsafe_code)] // (the system's allocator, counted)
unsafe impl GlobalAlloc for Counted {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        MOST.fetch_max(HELD.fetch_add(l.size(), Relaxed) + l.size(), Relaxed);
        unsafe { System.alloc(l) }
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        HELD.fetch_sub(l.size(), Relaxed);
        unsafe { System.dealloc(p, l) }
    }
}
#[global_allocator]
static A: Counted = Counted;

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let arg = |i: usize, d: usize| args.get(i).map_or(d, |a| a.parse().unwrap());
    let (n, level, runs) = (arg(0, 50_000), arg(1, 1) as i32, arg(2, 20));
    let cols: Vec<Column> = serde_json::from_value(serde_json::json!([
        {"name": "user", "from": {"json": "/user"}, "type": "string"},
        {"name": "amount", "from": {"json": "/amount"}, "type": "long"},
    ]))
    .unwrap();
    let mut x = 0x9e37_79b9_7f4a_7c15u64;
    let mut rand = || {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        x
    };
    let rows: Vec<Row> = (0..n as u64)
        .map(|i| {
            let user = format!("user-{}", rand() % 5000);
            let amount = rand() % 100_000;
            let payload = format!(
                r#"{{"user":"{user}","amount":{amount},"trace":"{:016x}{:016x}","action":"{}","path":"/v1/projects/{}/items/{}","agent":"Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36","status":{},"took_us":{},"region":"eu-west-{}","note":"order {} moved to shelf {}"}}"#,
                rand(), rand(),
                ["view", "click", "buy", "leave"][(rand() % 4) as usize],
                rand() % 1000, rand() % 1_000_000,
                [200, 201, 404, 500][(rand() % 4) as usize],
                rand() % 1_000_000, rand() % 3, rand() % 1_000_000, rand() % 500,
            );
            Row {
                stream: format!("orders-{}", i * 8 / n as u64),
                writer: "writer-1".into(),
                epoch: 1,
                seq: i,
                event_time_us: 1_760_000_000_000_000 + i * 997 + rand() % 500,
                accept_ms: 1_760_000_000_000 + i,
                key: format!("k-{:08x}", rand() as u32).into_bytes(),
                payload: payload.into_bytes(),
                cols: vec![Some(Val::Str(user)), (i % 10 > 0).then_some(Val::Long(amount as i64))],
                messages: vec![],
            }
        })
        .collect();
    let bytes: usize = rows
        .iter()
        .map(|r| r.payload.len() + r.key.len() + 60)
        .sum();
    let mut ms = vec![];
    let mut file = vec![];
    let mut most = 0;
    for _ in 0..runs {
        drop(std::mem::take(&mut file));
        let before = HELD.load(Relaxed);
        MOST.store(before, Relaxed);
        let t = std::time::Instant::now();
        file = write_rows(&rows, &cols, level).unwrap();
        ms.push(t.elapsed().as_secs_f64() * 1e3);
        most = MOST.load(Relaxed) - before;
    }
    ms.sort_by(f64::total_cmp);
    println!(
        "{n} rows of {} KB, zstd {level}: {:.1} ms (least {:.1}, most {:.1}, {runs} runs), {} bytes, {} KB held at most",
        bytes / 1000,
        ms[ms.len() / 2],
        ms[0],
        ms[ms.len() - 1],
        file.len(),
        most / 1000,
    );
    let file = bytes::Bytes::from(file);
    let mut ms = vec![];
    for _ in 0..runs {
        let before = HELD.load(Relaxed);
        MOST.store(before, Relaxed);
        let t = std::time::Instant::now();
        let back = rows_of(file.clone()).unwrap();
        ms.push(t.elapsed().as_secs_f64() * 1e3);
        most = MOST.load(Relaxed) - before;
        assert!(back == rows);
    }
    ms.sort_by(f64::total_cmp);
    println!(
        "  read back: {:.1} ms (least {:.1}, most {:.1}), {} KB held at most",
        ms[ms.len() / 2],
        ms[0],
        ms[ms.len() - 1],
        most / 1000,
    );
    if let Some(path) = args.get(3) {
        std::fs::write(path, file).unwrap();
    }
}
