//! The store beside redb as the node opens it (cache 64 MiB, quick repair):
//! `store <db|redb> <small|big|open|get> <dir> [seconds]`. `big` leaves the 500,000 rows that
//! `open` and `get` read. Each prints one line.
#![allow(clippy::disallowed_methods)] // (a measurement: the machine's own clock)
use leader0_db::{Db, Options};
use std::sync::atomic::Ordering::Relaxed;
use std::time::{Duration, Instant};

const N: u64 = 500_000;
const T: redb::TableDefinition<&[u8], &[u8]> = redb::TableDefinition::new("t");

enum Store {
    Ours(Db, Options),
    Redb(redb::Database),
}

impl Store {
    fn open(kind: &str, dir: &std::path::Path) -> Store {
        std::fs::create_dir_all(dir).unwrap();
        match kind {
            "db" => {
                let o = Options::default();
                Store::Ours(Db::open(&dir.join("db"), o.clone()).unwrap(), o)
            }
            _ => {
                let mut b = redb::Database::builder();
                let db = b.set_cache_size(64 << 20).create(dir.join("redb")).unwrap();
                let tx = db.begin_write().unwrap();
                tx.open_table(T).unwrap();
                tx.commit().unwrap();
                Store::Redb(db)
            }
        }
    }
    fn commit(&self, rows: &[(Vec<u8>, Vec<u8>)]) {
        match self {
            Store::Ours(db, _) => {
                let mut tx = db.write().unwrap();
                rows.iter().for_each(|(k, v)| tx.put(0, k, v));
                tx.commit().unwrap();
            }
            Store::Redb(db) => {
                let mut tx = db.begin_write().unwrap();
                tx.set_quick_repair(true);
                {
                    let mut t = tx.open_table(T).unwrap();
                    for (k, v) in rows {
                        t.insert(&k[..], &v[..]).unwrap();
                    }
                }
                tx.commit().unwrap();
            }
        }
    }
    fn get(&self, k: &[u8]) -> Option<Vec<u8>> {
        use redb::ReadableDatabase;
        match self {
            Store::Ours(db, _) => db.get(0, k).unwrap(),
            Store::Redb(db) => {
                let t = db.begin_read().unwrap().open_table(T).unwrap();
                t.get(k).unwrap().map(|v| v.value().to_vec())
            }
        }
    }
}

fn cpu() -> f64 {
    let t = rustix::time::clock_gettime(rustix::time::ClockId::ProcessCPUTime);
    t.tv_sec as f64 + t.tv_nsec as f64 / 1e9
}

/// (bytes this process wrote, its resident memory of its own), from /proc.
fn proc() -> (u64, u64) {
    let n = |f: &str, k: &str| {
        let s = std::fs::read_to_string(f).unwrap();
        let l = s.lines().find(|l| l.starts_with(k)).unwrap().to_string();
        l.split_whitespace().nth(1).unwrap().parse::<u64>().unwrap()
    };
    (
        n("/proc/self/io", "wchar"),
        n("/proc/self/status", "RssAnon") << 10,
    )
}

fn key(i: u64) -> Vec<u8> {
    format!("tenant-{:02}/stream-{i:08}", i % 16).into_bytes()
}

fn main() {
    let a: Vec<String> = std::env::args().collect();
    let secs: u64 = a.get(4).map_or(6, |s| s.parse().unwrap());
    let (kind, what, dir) = (&a[1][..], &a[2][..], std::path::Path::new(&a[3]));
    let mut x = 88172645463325252u64;
    let mut rand = move || {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        x
    };
    let mut value = vec![0u8; 100];
    let started = Instant::now();
    let c0 = cpu();
    let s = Store::open(kind, dir);
    let (opened, copen) = (started.elapsed(), cpu() - c0);
    let row = |i: u64, r: u64, v: &mut Vec<u8>| {
        v.chunks_mut(8).enumerate().for_each(|(j, c)| {
            c.copy_from_slice(
                &(r ^ i ^ j as u64)
                    .wrapping_mul(0x9E3779B97F4A7C15)
                    .to_le_bytes()[..c.len()],
            )
        });
        (key(i), v.clone())
    };
    let pct = |v: &mut Vec<Duration>, p: usize| {
        v.sort();
        v[(v.len() * p / 100).min(v.len() - 1)].as_secs_f64() * 1e6
    };
    match what {
        "small" => {
            for n in [1, 12, 32] {
                let until = Instant::now() + Duration::from_secs(secs);
                let (mut lat, c, w) = (vec![], cpu(), proc().0);
                while Instant::now() < until {
                    let rows: Vec<_> = (0..n)
                        .map(|_| row(rand() % 22_000, rand(), &mut value))
                        .collect();
                    let t = Instant::now();
                    s.commit(&rows);
                    lat.push(t.elapsed());
                }
                let k = lat.len() as f64;
                println!(
                    "{kind} {n} rows: p50 {:.0} us p99 {:.0} us, cpu {:.0} us, written {:.1} KB, {k} commits",
                    pct(&mut lat, 50),
                    pct(&mut lat, 99),
                    (cpu() - c) / k * 1e6,
                    (proc().0 - w) as f64 / k / 1e3
                );
            }
        }
        "big" => {
            for lot in 0..N / 25_000 {
                let rows: Vec<_> = (0..25_000)
                    .map(|i| row(lot * 25_000 + i, rand(), &mut value))
                    .collect();
                s.commit(&rows);
            }
            let commits = secs;
            // the rows made beforehand cost no commit's CPU
            let (mut lat, w, mut used, mut most) = (vec![], proc().0, 0.0, 0);
            for i in 0..commits {
                let due = Instant::now() + Duration::from_secs(1);
                let rows: Vec<_> = (0..25_000)
                    .map(|_| row(rand() % N, rand(), &mut value))
                    .collect();
                let c1 = cpu();
                let t = Instant::now();
                s.commit(&rows);
                lat.push(t.elapsed());
                drop(rows);
                std::thread::sleep(due.saturating_duration_since(Instant::now()));
                used += cpu() - c1;
                most = most.max(proc().1);
                if let (Store::Ours(db, _), 0) = (&s, i % 15) {
                    eprintln!("{:?}", db.shape());
                }
            }
            let k = commits as f64;
            println!(
                "{kind} 25000 rows of 500000: p50 {:.1} ms p99 {:.1} ms, cpu {:.1} ms, written {:.1} MB a commit, most RAM {} MiB",
                pct(&mut lat, 50) / 1e3,
                pct(&mut lat, 99) / 1e3,
                used / k * 1e3,
                (proc().0 - w) as f64 / k / 1e6,
                most >> 20
            );
            if let Store::Ours(_, o) = &s {
                println!("syncs {}", o.disk.syncs.load(Relaxed));
            }
            rustix::process::kill_process(rustix::process::getpid(), rustix::process::Signal::KILL)
                .unwrap();
        }
        "open" => println!(
            "{kind} opened in {:.0} ms, cpu {:.0} ms, RAM {} MiB",
            opened.as_secs_f64() * 1e3,
            copen * 1e3,
            proc().1 >> 20
        ),
        "get" => {
            for i in 0..N {
                assert!(s.get(&key(i)).is_some());
            }
            for (name, base) in [("held", 0), ("absent", N)] {
                let keys: Vec<_> = (0..300_000).map(|_| key(base + rand() % N)).collect();
                let mut lat = vec![];
                for k in &keys {
                    let t = Instant::now();
                    std::hint::black_box(s.get(k));
                    lat.push(t.elapsed());
                }
                println!(
                    "{kind} get {name}: p50 {:.1} us p99 {:.1} us, RAM {} MiB",
                    pct(&mut lat, 50),
                    pct(&mut lat, 99),
                    proc().1 >> 20
                );
            }
        }
        _ => panic!("{what}?"),
    }
}
