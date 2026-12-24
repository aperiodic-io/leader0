//! The store against a `BTreeMap`: every commit, read, scan, reopening and crash of it.
#![forbid(unsafe_code)]

use leader0_db::{Db, Options};
use proptest::prelude::*;
use std::collections::BTreeMap;
use std::ops::Bound::*;
use std::path::Path;

type Rows = BTreeMap<(u8, Vec<u8>), Vec<u8>>;

/// Small enough that logs turn over and files merge within a case.
fn opts() -> Options {
    Options {
        mem: 6 << 10,
        log: 8 << 10,
        ..Options::default()
    }
}

#[derive(Clone, Debug)]
enum Op {
    /// (table, key, value: None removes) in one commit.
    Commit(Vec<(u8, u16, Option<u16>)>),
    Scan(u8, u16, u16, bool),
    Reopen,
    /// The last commit's frame lost from this part of it on (of 8), as a crash before its sync.
    Crash(u8),
}

fn op() -> impl Strategy<Value = Op> {
    let row = (
        0u8..3,
        0u16..300,
        proptest::option::weighted(0.8, any::<u16>()),
    );
    prop_oneof![
        12 => prop::collection::vec(row.clone(), 1..12).prop_map(Op::Commit),
        2 => prop::collection::vec(row, 400..700).prop_map(Op::Commit),
        3 => (0u8..3, 0u16..300, 0u16..300, any::<bool>()).prop_map(|(t, a, b, r)| Op::Scan(t, a, b, r)),
        1 => Just(Op::Reopen),
        2 => (0u8..8).prop_map(Op::Crash),
    ]
}

fn key(k: u16) -> Vec<u8> {
    format!("stream-{k:05}").into_bytes()
}

fn value(v: u16) -> Vec<u8> {
    v.to_le_bytes().repeat(1 + v as usize % 40)
}

fn all(db: &Db) -> Rows {
    let s = db.snapshot();
    let mut out = Rows::new();
    for t in 0..3 {
        s.scan(t, (Unbounded, Unbounded), false, |k, v| {
            out.insert((t, k.to_vec()), v.to_vec());
            Ok(true)
        })
        .unwrap();
    }
    out
}

/// The log files' bytes, by name.
fn logs(dir: &Path) -> BTreeMap<std::path::PathBuf, Vec<u8>> {
    let files = std::fs::read_dir(dir).unwrap().map(|e| e.unwrap().path());
    let logs = files.filter(|p| p.file_name().unwrap().to_str().unwrap().starts_with("log-"));
    logs.map(|p| (p.clone(), std::fs::read(p).unwrap()))
        .collect()
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 96, ..Default::default() })]

    /// Why: what was committed is what every read finds, after any mix of commits, files
    /// written and merged beside them, reopenings and crashes that lose the last commit's
    /// bytes; and a reader of before sees none of what came after.
    #[test]
    fn the_store_agrees_with_a_map(ops in prop::collection::vec(op(), 1..80)) {
        let d = tempfile::tempdir().unwrap();
        let mut db = Some(Db::open(d.path(), opts()).unwrap());
        let mut want = Rows::new();
        for op in ops {
            let now = db.as_ref().unwrap();
            match op {
                Op::Commit(rows) => {
                    let (before, old) = (now.snapshot(), want.clone());
                    let mut tx = now.write().unwrap();
                    for (t, k, v) in rows {
                        match v {
                            Some(v) => {
                                tx.put(t, &key(k), &value(v));
                                want.insert((t, key(k)), value(v));
                            }
                            None => {
                                tx.remove(t, &key(k));
                                want.remove(&(t, key(k)));
                            }
                        }
                        prop_assert_eq!(tx.get(t, &key(k)).unwrap(), want.get(&(t, key(k))).cloned());
                    }
                    tx.commit().unwrap();
                    let mut seen = 0;
                    before.scan(1, (Unbounded, Unbounded), false, |k, v| {
                        assert_eq!(old.get(&(1, k.to_vec())).map(|v| &v[..]), Some(v));
                        seen += 1;
                        Ok(true)
                    }).unwrap();
                    prop_assert_eq!(seen, old.keys().filter(|k| k.0 == 1).count());
                }
                Op::Scan(t, a, b, rev) => {
                    let (lo, hi) = (key(a.min(b)), key(a.max(b)));
                    let mut got = vec![];
                    now.snapshot().scan(t, (Included(&lo), Excluded(&hi)), rev, |k, v| {
                        got.push((k.to_vec(), v.to_vec()));
                        Ok(got.len() < 20)
                    }).unwrap();
                    let range = want.range((t, lo)..(t, hi)).map(|(k, v)| (k.1.clone(), v.clone()));
                    let mut all: Vec<_> = range.collect();
                    if rev {
                        all.reverse();
                    }
                    all.truncate(20);
                    prop_assert_eq!(got, all);
                }
                Op::Reopen => {
                    drop(db.take());
                    db = Some(Db::open(d.path(), opts()).unwrap());
                }
                Op::Crash(part) => {
                    // (a commit's bytes on disk up to a part, then a crash before its answer)
                    let mut tx = now.write().unwrap();
                    drop(db.take());
                    let before = logs(d.path());
                    tx.put(0, b"lost", &[7; 900]);
                    tx.commit().unwrap();
                    for (p, new) in logs(d.path()) {
                        let mut old = before[&p].clone();
                        old.resize(new.len(), 0);
                        let diff: Vec<_> = (0..new.len()).filter(|&i| old[i] != new[i]).collect();
                        let cut = diff.len() * part as usize / 8;
                        diff[..cut].iter().for_each(|&i| old[i] = new[i]);
                        std::fs::write(&p, old).unwrap();
                    }
                    db = Some(Db::open(d.path(), opts()).unwrap());
                }
            }
            prop_assert_eq!(all(db.as_ref().unwrap()), want.clone());
        }
    }
}

fn copy(from: &Path, to: &Path) {
    for e in std::fs::read_dir(from).unwrap() {
        let p = e.unwrap().path();
        std::fs::copy(&p, to.join(p.file_name().unwrap())).unwrap();
    }
}

/// Why: a row lost is a fence forgotten. A bit flipped anywhere in the store's files is refused,
/// at the open or as the row is read, or changes nothing; but in the last commit, which then
/// looks as one a crash cut: that one alone may be gone.
#[test]
fn a_bit_flipped_is_refused_or_changes_nothing() {
    let d = tempfile::tempdir().unwrap();
    let mut want = Rows::new();
    let mut last = Rows::new();
    {
        let db = Db::open(
            d.path(),
            Options {
                mem: 1500,
                ..opts()
            },
        )
        .unwrap();
        for i in 0..40u16 {
            last = want.clone();
            let mut tx = db.write().unwrap();
            tx.put(0, &key(i), &value(i));
            tx.commit().unwrap();
            want.insert((0, key(i)), value(i));
        }
    }
    let (mut refused, mut same) = (0, 0);
    let files: Vec<_> = std::fs::read_dir(d.path())
        .unwrap()
        .map(|e| e.unwrap().path())
        .collect();
    assert!(files.iter().any(|p| p.to_str().unwrap().contains("run-")));
    for p in files {
        let len = std::fs::metadata(&p).unwrap().len() as usize;
        // (a log's zeros past its commits: a look at some)
        let step = if len > 8192 { 97 } else { 7 };
        for bit in (0..len * 8).step_by(step * 8 + 1) {
            let c = tempfile::tempdir().unwrap();
            copy(d.path(), c.path());
            let f = c.path().join(p.file_name().unwrap());
            let mut b = std::fs::read(&f).unwrap();
            b[bit / 8] ^= 1 << (bit % 8);
            std::fs::write(&f, b).unwrap();
            let read = || -> std::io::Result<Rows> {
                let db = Db::open(c.path(), opts())?;
                let mut got = Rows::new();
                db.snapshot()
                    .scan(0, (Unbounded, Unbounded), false, |k, v| {
                        got.insert((0, k.to_vec()), v.to_vec());
                        Ok(true)
                    })?;
                Ok(got)
            };
            match read() {
                Err(_) => refused += 1,
                Ok(got) => {
                    assert!(got == want || got == last, "{p:?} bit {bit}");
                    same += 1;
                }
            }
        }
    }
    assert!(refused > 100 && same > 0, "{refused} refused, {same} read");
}

/// Why: ack means durable. A commit whose sync failed is an error, seen by no reader, and
/// nothing after it is taken.
#[test]
fn a_failed_sync_ends_the_store() {
    let d = tempfile::tempdir().unwrap();
    let o = opts();
    let db = Db::open(d.path(), o.clone()).unwrap();
    let put = |v: &[u8]| {
        let mut tx = db.write()?;
        tx.put(0, b"k", v);
        tx.commit()
    };
    put(b"1").unwrap();
    let before = o.disk.syncs.load(std::sync::atomic::Ordering::SeqCst);
    put(b"2").unwrap();
    let syncs = o.disk.syncs.load(std::sync::atomic::Ordering::SeqCst) - before;
    assert_eq!(syncs, 1, "one sync a commit");
    o.disk.fail.store(true, std::sync::atomic::Ordering::SeqCst);
    assert!(put(b"3").is_err());
    o.disk
        .fail
        .store(false, std::sync::atomic::Ordering::SeqCst);
    assert!(put(b"4").is_err(), "and nothing after it");
    assert_eq!(db.get(0, b"k").unwrap().unwrap(), b"2");
}
