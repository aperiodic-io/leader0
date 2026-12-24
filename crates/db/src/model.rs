//! The store against a `BTreeMap`: every commit, read, scan, reopening and crash of it, and the
//! rules of `DbLog` (crates/models/src/db_log.rs) a test can see kept.

use super::*;
use leader0_storage::clock::now;
use proptest::prelude::*;
use std::ops::Bound::*;
use std::sync::atomic::Ordering::SeqCst;

type Rows = BTreeMap<(u8, Vec<u8>), Vec<u8>>;

const TABLES: [u8; 3] = [0, 1, 255];

/// Small enough that logs turn over within a case.
fn opts() -> Options {
    Options {
        mem: 6 << 10,
        log: 8 << 10,
        // (so that a merge has many, and logs are written out beside it)
        chunk: 256,
        ..Options::default()
    }
}

#[derive(Clone, Debug)]
enum Op {
    /// (table, key, value: None removes) in one commit.
    Commit(Vec<(usize, u16, Option<u16>)>),
    Scan(usize, Bound<u16>, Bound<u16>, bool),
    Reopen,
    /// A sync fails, this many from here; the process dies of it, and of the frame a commit was
    /// writing then this part (of 8) is on disk.
    Crash(u64, u8),
}

fn bound() -> impl Strategy<Value = Bound<u16>> {
    prop_oneof![
        1 => Just(Unbounded),
        3 => (0u16..300).prop_map(Included),
        3 => (0u16..300).prop_map(Excluded),
    ]
}

fn op() -> impl Strategy<Value = Op> {
    let row = (
        0..3usize,
        0u16..300,
        proptest::option::weighted(0.8, any::<u16>()),
    );
    prop_oneof![
        12 => prop::collection::vec(row.clone(), 0..12).prop_map(Op::Commit),
        2 => prop::collection::vec(row, 400..900).prop_map(Op::Commit),
        6 => (0..3usize, bound(), bound(), any::<bool>())
            .prop_map(|(t, a, b, r)| Op::Scan(t, a, b, r)),
        1 => Just(Op::Reopen),
        2 => (0u64..6, 0u8..=8).prop_map(|(n, part)| Op::Crash(n, part)),
    ]
}

fn key(k: u16) -> Vec<u8> {
    format!("stream-{k:05}").into_bytes()
}

fn value(v: u16) -> Vec<u8> {
    v.to_le_bytes().repeat(v as usize % 40)
}

fn all(db: &Db) -> Result<Rows> {
    let s = db.snapshot();
    let mut out = Rows::new();
    for t in TABLES {
        s.scan(t, (Unbounded, Unbounded), false, |k, v| {
            assert_eq!(out.insert((t, k.to_vec()), v.to_vec()), None);
            Ok(true)
        })?;
    }
    Ok(out)
}

/// The log files' bytes, by name.
fn logs(dir: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let logs = files(dir).unwrap().into_iter();
    let logs = logs.filter(|p| p.file_name().unwrap().to_str().unwrap().starts_with("log-"));
    logs.map(|p| (p.clone(), std::fs::read(p).unwrap()))
        .collect()
}

fn put(db: &Db, k: u16, v: &[u8]) -> Result<()> {
    let mut tx = db.write()?;
    tx.put(0, &key(k), v);
    tx.commit()
}

/// Within `range`, by the definition of one.
fn within(k: &[u8], (lo, hi): scan::Range<'_>) -> bool {
    let above = match lo {
        Included(lo) => k >= lo,
        Excluded(lo) => k > lo,
        Unbounded => true,
    };
    let below = match hi {
        Included(hi) => k <= hi,
        Excluded(hi) => k < hi,
        Unbounded => true,
    };
    above && below
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 96, ..Default::default() })]

    /// Why: what was committed is what every read finds, after any mix of commits, files
    /// written beside them, reopenings, and crashes that lose a part of the commit that was not
    /// answered for; and a reader of before sees none of what came after.
    #[test]
    fn the_store_agrees_with_a_map(ops in prop::collection::vec(op(), 1..80)) {
        let d = tempfile::tempdir().unwrap();
        let mut o = opts();
        let mut db = Some(Db::open(d.path(), o.clone()).unwrap());
        let mut want = Rows::new();
        for op in ops {
            let now = db.as_ref().unwrap();
            match op {
                Op::Commit(rows) => {
                    let (before, old) = (now.snapshot(), want.clone());
                    let mut tx = now.write().unwrap();
                    for (t, k, v) in rows {
                        let (t, k) = (TABLES[t], key(k));
                        match v {
                            Some(v) => {
                                tx.put(t, &k, &value(v));
                                want.insert((t, k.clone()), value(v));
                            }
                            None => {
                                tx.remove(t, &k);
                                want.remove(&(t, k.clone()));
                            }
                        }
                        prop_assert_eq!(tx.get(t, &k).unwrap(), want.get(&(t, k)).cloned());
                    }
                    let untouched = tx.get(0, &key(7)).unwrap();
                    prop_assert_eq!(untouched, want.get(&(0, key(7))).cloned());
                    tx.commit().unwrap();
                    let mut seen = 0;
                    before.scan(1, (Unbounded, Unbounded), false, |k, v| {
                        assert_eq!(old.get(&(1, k.to_vec())).map(|v| &v[..]), Some(v));
                        seen += 1;
                        Ok(true)
                    }).unwrap();
                    prop_assert_eq!(seen, old.keys().filter(|k| k.0 == 1).count());
                }
                Op::Scan(t, lo, hi, rev) => {
                    let (t, lo, hi) = (TABLES[t], lo.map(key), hi.map(key));
                    let range = (
                        lo.as_ref().map(|k| &k[..]),
                        hi.as_ref().map(|k| &k[..]),
                    );
                    let mut got = vec![];
                    now.snapshot().scan(t, range, rev, |k, v| {
                        got.push((k.to_vec(), v.to_vec()));
                        Ok(got.len() < 20)
                    }).unwrap();
                    let rows = want.iter().filter(|(k, _)| k.0 == t && within(&k.1, range));
                    let mut all: Vec<_> = rows.map(|(k, v)| (k.1.clone(), v.clone())).collect();
                    if rev {
                        all.reverse();
                    }
                    all.truncate(20);
                    prop_assert_eq!(got, all);
                }
                Op::Reopen => {
                    drop(db.take());
                    db = Some(Db::open(d.path(), o.clone()).unwrap());
                }
                Op::Crash(n, part) => {
                    o.syncs.0.store(n, SeqCst);
                    let (mut k, mut before) = (0, logs(d.path()));
                    while put(now, k, &[7; 90]).is_ok() {
                        want.insert((0, key(k)), vec![7; 90]);
                        (k, before) = (k + 1, logs(d.path()));
                    }
                    // (nothing after it, though the disk is whole again)
                    prop_assert!(put(now, 0, b"after").is_err());
                    prop_assert_eq!(now.get(0, &key(k)).unwrap(), want.get(&(0, key(k))).cloned());
                    drop(db.take());
                    // (the thread may have failed, and written no frame)
                    for (p, new) in logs(d.path()) {
                        let mut old = before[&p].clone();
                        old.resize(new.len(), 0);
                        let diff: Vec<_> = (0..new.len()).filter(|&i| old[i] != new[i]).collect();
                        let cut = diff.len() * part as usize / 8;
                        diff[..cut].iter().for_each(|&i| old[i] = new[i]);
                        if part == 8 && !diff.is_empty() {
                            want.insert((0, key(k)), vec![7; 90]);
                        }
                        std::fs::write(&p, old).unwrap();
                    }
                    o = opts();
                    db = Some(Db::open(d.path(), o.clone()).unwrap());
                }
            }
            let now = db.as_ref().unwrap();
            prop_assert_eq!(&all(now).unwrap(), &want);
            for k in [0, 7, 299] {
                prop_assert_eq!(now.get(0, &key(k)).unwrap(), want.get(&(0, key(k))).cloned());
            }
        }
    }
}

/// Why: a row lost is a fence forgotten. A bit flipped in any byte of the store's files is refused,
/// at the open or as the row is read, or changes nothing; but in the last commit's frame, which
/// then looks as one a crash cut: that one alone may be gone.
#[test]
fn a_bit_flipped_is_refused_or_changes_nothing() {
    let d = tempfile::tempdir().unwrap();
    let o = Options { mem: 600, ..opts() };
    let (mut want, mut last) = (Rows::new(), Rows::new());
    let db = Db::open(d.path(), o.clone()).unwrap();
    for i in 1..12 {
        last = want.clone();
        put(&db, i, &value(i)).unwrap();
        want.insert((0, key(i)), value(i));
        // (the ninth finds the log full: a file there is, and commits after it in a log)
        if i == 9 {
            flushed(&db);
            assert_eq!(db.s.state.read().unwrap().runs.len(), 1);
        }
    }
    drop(db);
    let mut refused = [0; 3];
    let mut names = files(d.path()).unwrap();
    names.push(d.path().join(manifest::NAME));
    for p in names {
        let kinds = ["log-", "run-", "MANIFEST"];
        let is = |k: &&str| p.file_name().unwrap().to_str().unwrap().starts_with(*k);
        let kind = kinds.iter().position(is).unwrap();
        let whole = std::fs::read(&p).unwrap();
        // (of the zeros a log has ahead, a few)
        let end = whole.iter().rposition(|&b| b != 0).map_or(0, |n| n + 16);
        for i in 0..end.min(whole.len()) {
            let c = tempfile::tempdir().unwrap();
            for e in std::fs::read_dir(d.path()).unwrap() {
                let p = e.unwrap().path();
                std::fs::copy(&p, c.path().join(p.file_name().unwrap())).unwrap();
            }
            let mut b = whole.clone();
            b[i] ^= 1 << (i % 8);
            std::fs::write(c.path().join(p.file_name().unwrap()), b).unwrap();
            match Db::open(c.path(), o.clone()).and_then(|db| all(&db)) {
                Err(e) => {
                    assert_eq!(e.kind(), ErrorKind::InvalidData, "{e}");
                    refused[kind] += 1;
                }
                Ok(got) => {
                    assert!(got == want || kind == 0 && got == last, "{p:?} byte {i}");
                }
            }
        }
    }
    assert!(refused.iter().all(|&n| n > 0), "{refused:?} refused");
}

/// Why: a commit that waits for the thread is told that it is gone, a panic's end included.
#[test]
fn a_thread_that_is_gone_ends_the_store() {
    let d = tempfile::tempdir().unwrap();
    let db = Db::open(d.path(), opts()).unwrap();
    let b = std::fs::read(d.path().join(manifest::NAME)).unwrap();
    let (s, m) = (db.s.clone(), Manifest::decode(&b).unwrap());
    let panicked = std::thread::spawn(|| {
        let due = now();
        let _back = Back { s, m, due };
        panic!("as a bug in it would");
    });
    assert!(panicked.join().is_err());
    let e = put(&db, 0, b"1").unwrap_err().to_string();
    assert!(e.contains("its thread is gone"), "{e}");
}

/// Why: a checkpoint's rows put one by one in the layer every reader looks in hold them all up.
#[test]
fn a_commit_of_many_rows_is_a_layer_of_its_own() {
    let mut s = State::default();
    let rows = |n: usize| (0..n as u16).map(|i| (key(i).into(), None)).collect();
    s.apply(rows(OWN_LAYER - 1));
    assert_eq!((s.active.len(), s.frozen.len()), (OWN_LAYER - 1, 0));
    s.apply(rows(OWN_LAYER));
    assert_eq!((s.active.len(), s.frozen.len()), (0, 2));
    assert_eq!(s.bytes, (2 * OWN_LAYER - 1) * cost(&key(0), None));
}

/// Why: a row written over and over takes its last value's room: counted each time, it would turn
/// the log over for nothing, and not counted at all, never for memory's sake.
#[test]
fn a_row_written_again_takes_the_room_of_its_last_value() {
    let mut s = State::default();
    let one = |v: Option<&[u8]>| Layer::from([(key(1).into(), v.map(Into::into))]);
    for v in [Some(&[1; 9][..]), None, Some(&[2; 5]), Some(&[3; 7])] {
        s.apply(one(v));
        assert_eq!(s.bytes, cost(&key(1), v));
    }
}

/// Why: a read takes a block, so blocks of other sizes cost reads or index; a file synced only at
/// its end floods the disk the segment log is on, and one synced by the block takes for ever; and
/// a huge row's room, kept, is held by every thread that ever read one.
#[test]
fn a_file_is_of_small_blocks_synced_by_the_megabyte() {
    let d = tempfile::tempdir().unwrap();
    let o = Options::default();
    let mut w = run::Writer::new(&o, d.path(), 1).unwrap();
    // (a block's rows: 40 of 100 bytes and their keys, 4,680 bytes at most)
    for i in 0..25_000 {
        w.push(&key(i), Some(&[1; 100])).unwrap();
    }
    w.push(b"t", Some(&[2; 300 << 10])).unwrap();
    let run = w.finish().unwrap().unwrap();
    assert!((560..700).contains(&run.blocks()), "{}", run.blocks());
    // (2.6 MB of small rows and the large one: three, the end's and the directory's)
    let n = u64::MAX - o.syncs.0.load(SeqCst);
    assert_eq!(n, 4, "syncs of {} bytes", run.len);
    assert_eq!(run.get(b"t").unwrap().unwrap().unwrap().len(), 300 << 10);
    assert_eq!(run::kept(), 0);
    assert_eq!(run.get(&key(7)).unwrap().unwrap().unwrap(), [1; 100]);
    assert!((4096..64 << 10).contains(&run::kept()), "{}", run::kept());
}

/// Why: a range of one key is how a caller asks for one row with others beside it.
#[test]
fn a_range_of_one_key_has_that_key_alone() {
    let d = tempfile::tempdir().unwrap();
    let db = Db::open(d.path(), opts()).unwrap();
    (0..4).for_each(|i| put(&db, i, b"1").unwrap());
    let (a, b) = (key(1), key(2));
    let n = |lo, hi| {
        let mut n = 0;
        let count = |_: &[u8], _: &[u8]| {
            n += 1;
            Ok(true)
        };
        db.snapshot().scan(0, (lo, hi), false, count).unwrap();
        n
    };
    assert_eq!(n(Included(&a[..]), Included(&a[..])), 1);
    assert_eq!(n(Included(&a[..]), Excluded(&a[..])), 0);
    assert_eq!(n(Excluded(&a[..]), Included(&a[..])), 0);
    assert_eq!(n(Excluded(&a[..]), Excluded(&b[..])), 0);
    assert_eq!(n(Included(&b[..]), Included(&a[..])), 0);
}

/// Why: an empty log sealed is a file of no rows, which ends the store at every start.
#[test]
fn options_of_nothing_still_make_a_store() {
    let d = tempfile::tempdir().unwrap();
    let o = Options {
        mem: 0,
        log: 0,
        ..opts()
    };
    let db = Db::open(d.path(), o.clone()).unwrap();
    for i in 0..9 {
        put(&db, i, b"1").unwrap();
    }
    flushed(&db);
    drop(db);
    assert_eq!(all(&Db::open(d.path(), o).unwrap()).unwrap().len(), 9);
}

/// Why: a commit reads what it changes: another between its reads and its writes loses one.
#[test]
fn a_commit_begins_once_the_one_before_it_is_done() {
    let d = tempfile::tempdir().unwrap();
    let db = Db::open(d.path(), opts()).unwrap();
    let mut first = db.write().unwrap();
    std::thread::scope(|s| {
        let second = s.spawn(|| db.write().unwrap().get(0, &key(1)).unwrap());
        std::thread::sleep(std::time::Duration::from_millis(50));
        assert!(!second.is_finished(), "it waits");
        first.put(0, &key(1), b"1");
        first.commit().unwrap();
        assert_eq!(second.join().unwrap().unwrap(), b"1");
    });
}

/// Why: the point of the store: a commit costs one sync.
#[test]
fn a_commit_is_one_sync() {
    let d = tempfile::tempdir().unwrap();
    let o = opts();
    let db = Db::open(d.path(), o.clone()).unwrap();
    let before = o.syncs.0.load(SeqCst);
    put(&db, 1, b"1").unwrap();
    assert_eq!(before - o.syncs.0.load(SeqCst), 1);
}

/// Why: ack means durable. After a failed write no commit is answered as done, not even one
/// begun before it failed.
#[test]
fn a_commit_begun_before_a_failed_write_is_refused() {
    let d = tempfile::tempdir().unwrap();
    let db = Db::open(d.path(), opts()).unwrap();
    let mut tx = db.write().unwrap();
    tx.put(0, &key(1), b"1");
    db.s.end("a write failed".into());
    assert!(tx.commit().is_err());
    assert!(db.write().is_err());
    assert_eq!(db.get(0, &key(1)).unwrap(), None);
}

/// Why: the thread's failed write is as final as a commit's. A sealed log it cannot write out
/// holds up the commits once the next one is twice full, and they are refused, not left to wait,
/// once it failed. What was answered for is in the two logs; and of the first of them, full when
/// the second began, not even the last commit may be lost in silence (`check_seq`).
#[test]
fn a_commit_that_waits_for_the_thread_is_refused_as_it_fails() {
    let d = tempfile::tempdir().unwrap();
    let db = Db::open(d.path(), opts()).unwrap();
    // (where the first sorted file goes: opened by the thread once this has a reader, and no
    // file to write at an offset of)
    let fifo = run::path(d.path(), 2);
    let (cwd, mode) = (rustix::fs::CWD, rustix::fs::Mode::from(0o600));
    rustix::fs::mknodat(cwd, &fifo, rustix::fs::FileType::Fifo, mode, 0).unwrap();
    let rows = std::thread::scope(|s| {
        let writer = s.spawn(|| {
            let mut rows = 0;
            while put(&db, rows, &[1; 100]).is_ok() {
                rows += 1;
            }
            rows
        });
        while db.s.state.read().unwrap().bytes < 2 * opts().mem {
            std::thread::yield_now();
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
        assert!(!writer.is_finished(), "it waits");
        let _reader = std::fs::File::open(&fifo).unwrap();
        writer.join().unwrap()
    });
    let kept = 3 * opts().mem / cost(&row_key(0, &key(0)), Some(&[1; 100]));
    assert!(
        (kept..kept + 4).contains(&(rows as usize)),
        "{rows} rows, not {kept}"
    );
    drop(db);
    let first = log_path(d.path(), 0);
    let whole = std::fs::read(&first).unwrap();
    let mut b = whole.clone();
    *b.iter_mut().rfind(|b| **b != 0).unwrap() = 0;
    std::fs::write(&first, b).unwrap();
    let e = Db::open(d.path(), opts()).err().unwrap().to_string();
    assert!(e.contains("belongs"), "{e}");
    std::fs::write(&first, whole).unwrap();
    let db = Db::open(d.path(), opts()).unwrap();
    assert_eq!(all(&db).unwrap().len(), rows as usize);
}

/// Waits for the thread to write the sealed log out.
fn flushed(db: &Db) {
    while db.s.state.read().unwrap().sealed.is_some() {
        db.s.turn().whole().unwrap();
        std::thread::yield_now();
    }
}

/// Why: a checkpoint is megabytes in one commit, of rows of any size: it reads back from the log
/// and from a file, and one over the largest is refused, not cut.
#[test]
fn large_rows_read_back_and_one_too_large_ends_the_store() {
    let d = tempfile::tempdir().unwrap();
    let o = Options { mem: 1, ..opts() };
    let db = Db::open(d.path(), o.clone()).unwrap();
    let mut want = Rows::new();
    for i in 0..4u16 {
        want.insert((0, key(i)), vec![i as u8; 700 << 10]);
        want.insert((1, key(i)), value(i));
    }
    let mut tx = db.write().unwrap();
    want.iter().for_each(|((t, k), v)| tx.put(*t, k, v));
    tx.commit().unwrap();
    assert_eq!(all(&db).unwrap(), want);
    // (it seals the one before it)
    put(&db, 9, b"9").unwrap();
    want.insert((0, key(9)), b"9".to_vec());
    flushed(&db);
    assert_eq!(db.get(0, &key(3)).unwrap(), want.get(&(0, key(3))).cloned());
    assert_eq!(all(&db).unwrap(), want);
    let e = put(&db, 5, &vec![5; frame::MAX]).unwrap_err().to_string();
    assert!(e.contains("over"), "{e}");
    assert!(put(&db, 5, b"5").is_err());
    drop(db);
    let run = run::path(d.path(), 2);
    let whole = std::fs::read(&run).unwrap();
    for n in [0, 5, whole.len() - 1] {
        std::fs::write(&run, &whole[..n]).unwrap();
        let e = Db::open(d.path(), o.clone()).err().unwrap().to_string();
        assert!(e.contains("its length is damaged"), "{n} bytes: {e}");
    }
    std::fs::write(&run, whole).unwrap();
    assert_eq!(all(&Db::open(d.path(), o).unwrap()).unwrap(), want);
}

/// Why: a rename whose sync failed may be in the page cache alone. An open that went by it and
/// removed the files it does not name would lose them to a power loss, which brings back the
/// manifest that names them (`name_again_on_open`).
#[test]
fn an_open_removes_nothing_before_its_manifest_is_synced() {
    let d = tempfile::tempdir().unwrap();
    drop(Db::open(d.path(), opts()).unwrap());
    let stray = run::path(d.path(), 9);
    std::fs::write(&stray, b"what another manifest names").unwrap();
    // (the syncs before it: the parent's, the directory's, the manifest's bytes and its name)
    for n in 0..4 {
        let o = opts();
        o.syncs.0.store(n, SeqCst);
        assert!(Db::open(d.path(), o).is_err(), "sync {n} failed");
        assert!(stray.exists(), "sync {n} failed");
    }
    drop(Db::open(d.path(), opts()).unwrap());
    assert!(!stray.exists());
}

/// Why: a manifest on disk before the names of its logs is, after a power loss, a store that
/// never opens again.
#[test]
fn a_new_store_syncs_its_logs_names_before_its_manifest() {
    let d = tempfile::tempdir().unwrap();
    let dir = d.path().join("db");
    // (the parent's, the directory's, the logs' names)
    for n in 0..3 {
        let o = opts();
        o.syncs.0.store(n, SeqCst);
        assert!(Db::open(&dir, o).is_err(), "sync {n} failed");
        assert!(!dir.join("MANIFEST.tmp").exists(), "sync {n} failed");
    }
    drop(Db::open(&dir, opts()).unwrap());
    let deep = d.path().join("a").join("db");
    let e = Db::open(&deep, opts()).err().unwrap();
    assert_eq!(e.kind(), ErrorKind::NotFound, "a parent no one syncs");
}

/// Why: a store that lost its manifest is not a new one; and two that write one directory lose
/// each other's rows.
#[test]
fn what_is_no_store_of_ours_is_refused_by_name() {
    let d = tempfile::tempdir().unwrap();
    let refused = || Db::open(d.path(), opts()).err().unwrap().to_string();
    let db = Db::open(d.path(), opts()).unwrap();
    assert!(refused().contains("in use"));
    put(&db, 1, b"1").unwrap();
    drop(db);
    let name = d.path().join("MANIFEST");
    let mut m = std::fs::read(&name).unwrap();
    std::fs::remove_file(&name).unwrap();
    assert!(refused().contains("no manifest names it"));
    std::fs::create_dir(&name).unwrap();
    assert!(
        refused().contains("directory"),
        "a manifest that does not read is no new store"
    );
    std::fs::remove_dir(&name).unwrap();
    // (another release's format)
    m.truncate(m.len() - 4);
    m[3] = b'2';
    m.extend_from_slice(&crc32c::crc32c(&m).to_le_bytes());
    std::fs::write(&name, &m).unwrap();
    assert!(refused().contains("format 2, which this release does not read"));
    assert_eq!(std::fs::read(&name).unwrap(), m, "and left as it was");
}

/// Why: a node's directory may be given relative to where it starts.
#[test]
fn a_directory_of_one_name_opens() {
    let d = tempfile::tempdir().unwrap();
    std::env::set_current_dir(d.path()).unwrap();
    let db = Db::open(Path::new("db"), opts()).unwrap();
    put(&db, 1, b"1").unwrap();
    assert!(d.path().join("db").join("MANIFEST").exists());
}

/// Waits until the thread has nothing to write out or merge.
fn idle(db: &Db) {
    let s = &db.s;
    let busy = || {
        let st = s.state.read().unwrap();
        let len: Vec<_> = st.runs.iter().map(|r| r.len).collect();
        st.sealed.is_some() || pick(&len, s.opts.small()).is_some()
    };
    while busy() {
        s.turn().whole().unwrap();
        std::thread::yield_now();
    }
}

/// Waits for a file to go with its last reader, the thread itself being one until its merge ends.
fn gone(it_is: impl Fn() -> bool) {
    let t = now();
    while !it_is() {
        assert!(now() - t < Duration::from_secs(20), "a file stays");
        std::thread::yield_now();
    }
}

/// The sorted files in the store's directory.
fn runs(d: &Path) -> Vec<PathBuf> {
    let mut f = files(d).unwrap();
    f.retain(|p| p.to_str().unwrap().contains("run-"));
    f
}

proptest! {
    /// Why: a read looks in every file, and each one open is a descriptor: whatever the sizes and
    /// their order, the files are few once none is due to be merged.
    #[test]
    fn the_files_are_few_whatever_their_sizes(
        len in prop::collection::vec((0u32..40).prop_map(|n| 1u64 << n), 0..200),
        small in 1u64..1 << 20,
    ) {
        let mut files: Vec<u64> = vec![];
        for n in len {
            files.push(n);
            while let Some(from) = pick(&files, small) {
                prop_assert!(from + 1 < files.len(), "a merge of one file");
                let one = files.drain(from..).sum();
                files.push(one);
            }
            // (each file but the oldest and the two newest is over a third of what is newer)
            let all: u64 = files.iter().map(|&n| n.max(small)).sum();
            let most = 3.0 + (all as f64 / small as f64).ln() / (4f64 / 3.0).ln();
            prop_assert!(files.len() as f64 <= most, "{} files, {most}", files.len());
        }
    }
}

/// Why: the oldest file is merged once half the store may be rows replaced; another, only once
/// that makes a file four times its size, or each row is written again for every doubling.
#[test]
fn a_merge_begins_at_the_oldest_file_the_newer_outweigh() {
    let small = Options::default().small();
    assert_eq!(small, 64 << 10);
    let at = |len: &[u64]| pick(len, 10);
    assert_eq!((at(&[]), at(&[50])), (None, None));
    assert_eq!((at(&[100, 99]), at(&[100, 100])), (None, Some(0)));
    assert_eq!(at(&[1000, 100, 100, 100, 99]), None);
    assert_eq!(at(&[1000, 100, 100, 100, 100]), Some(1));
    assert_eq!(at(&[1000, 100, 299]), None);
    assert_eq!(at(&[1000, 500, 100, 20, 280]), Some(2));
    // (of 10 each, however little they hold)
    assert_eq!(
        (at(&[1000, 9, 1, 1]), at(&[1000, 9, 1, 1, 1])),
        (None, Some(1))
    );
}

/// Why: what is written again and again costs the disk the segment log is on. The same rows
/// written over and over take twice their room at most, and each is written again a few times.
#[test]
fn a_row_is_written_again_a_few_times() {
    // (files of one size, over a store of 32 of them)
    let (mut files, mut merged, live) = (vec![], 0u64, 32u64);
    for n in 0..3200 {
        files.push(1);
        while let Some(from) = pick(&files, 1) {
            let one = files.drain(from..).sum::<u64>().min(live);
            merged += one;
            files.push(one);
        }
        assert!(files.iter().sum::<u64>() <= 2 * live, "{n}: {files:?}");
    }
    assert!(merged < 5 * 3200, "{} times", merged as f64 / 3200.0);
}

/// Why: a file removed under a reader is a read refused, and one kept is a disk that fills. A
/// removal merged away while an older file has the row brings it back: a fence forgotten.
#[test]
fn files_are_merged_and_their_readers_keep_theirs() {
    let d = tempfile::tempdir().unwrap();
    let o = Options {
        mem: 4 << 10,
        ..opts()
    };
    let db = Db::open(d.path(), o.clone()).unwrap();
    let mut tx = db.write().unwrap();
    (0..900).for_each(|i| tx.put(1, &key(i), &[1; 99]));
    tx.commit().unwrap();
    let mut tx = db.write().unwrap();
    tx.remove(1, &key(5));
    tx.commit().unwrap();
    idle(&db);
    let (first, before) = (runs(d.path()), db.snapshot());
    assert_eq!(first.len(), 1);
    // (many small files: merged among themselves, and not yet with the first)
    let mut i = 0;
    while db.s.state.read().unwrap().runs.len() < 2 || i < 600 {
        put(&db, i % 50, &[2; 99]).unwrap();
        idle(&db);
        i += 1;
    }
    assert!(first[0].exists());
    let st = db.snapshot().0.runs;
    assert!(st.len() < 9 && st[0].id == 2, "{}", st.len());
    assert!(
        st[1..]
            .iter()
            .any(|r| r.get(&row_key(1, &key(5))).unwrap() == Some(None))
    );
    drop(st);
    assert_eq!(db.get(1, &key(5)).unwrap(), None);
    // (then with it: the removal has nothing left to hide, and goes)
    while db.s.state.read().unwrap().runs[0].id == 2 {
        put(&db, i, &[2; 999]).unwrap();
        idle(&db);
        i += 1;
    }
    assert!(first[0].exists(), "a reader has it");
    let mut n = 0;
    before
        .scan(1, (Unbounded, Unbounded), false, |_, v| {
            assert_eq!(v, [1; 99]);
            n += 1;
            Ok(true)
        })
        .unwrap();
    assert_eq!(n, 899);
    drop(before);
    gone(|| !first[0].exists());
    let st = db.snapshot().0.runs;
    assert_eq!(st[0].get(&row_key(1, &key(5))).unwrap(), None);
    gone(|| runs(d.path()).len() == st.len());
    drop(st);
    let want = all(&db).unwrap();
    drop(db);
    assert_eq!(all(&Db::open(d.path(), o).unwrap()).unwrap(), want);
}

/// Why: a store emptied is no file, not one of no rows, which no open reads.
#[test]
fn a_merge_of_rows_all_removed_is_no_file() {
    let d = tempfile::tempdir().unwrap();
    let o = Options { mem: 1, ..opts() };
    let db = Db::open(d.path(), o.clone()).unwrap();
    put(&db, 0, b"1").unwrap();
    // (the removal of two, no smaller than the row: due to be merged with it)
    let mut tx = db.write().unwrap();
    (0..2).for_each(|i| tx.remove(0, &key(i)));
    tx.commit().unwrap();
    idle(&db);
    // (it seals the removal: two files, then none; and is in the log)
    put(&db, 1, b"1").unwrap();
    idle(&db);
    gone(|| runs(d.path()).is_empty());
    drop(db);
    assert_eq!(all(&Db::open(d.path(), o).unwrap()).unwrap().len(), 1);
}

/// So many rows, each of a chunk, for the thread to write out.
fn chunks(db: &Db, n: u16) {
    let mut tx = db.write().unwrap();
    (0..n).for_each(|i| tx.put(0, &key(i), &vec![1; db.s.opts.chunk]));
    tx.commit().unwrap();
}

/// Why: the segment log is on the same disk: the thread's files take their share of it, and no
/// more, even after a time it wrote nothing or by large rows. A commit that waits for the thread
/// is not held up for that, nor is a store that closes.
#[test]
fn files_are_written_at_their_rate_unless_a_commit_waits() {
    let d = tempfile::tempdir().unwrap();
    // (a chunk in so many milliseconds)
    let o = |ms: u64| Options {
        chunk: 10_000,
        rate: 10_000 * 1000 / ms,
        mem: 1,
        ..Options::default()
    };
    let db = Db::open(d.path(), o(100)).unwrap();
    std::thread::sleep(Duration::from_millis(400));
    chunks(&db, 3);
    let t = now();
    // (it seals the one before it)
    put(&db, 9, &[1; 30_000]).unwrap();
    flushed(&db);
    assert!(now() - t >= Duration::from_millis(300), "{:?}", now() - t);
    let t = now();
    put(&db, 9, b"").unwrap();
    flushed(&db);
    assert!(now() - t >= Duration::from_millis(300), "a chunk of three");
    drop(db);

    let t = now();
    let db = Db::open(d.path(), o(60_000)).unwrap();
    chunks(&db, 3);
    (0..9).for_each(|i| put(&db, i, b"").unwrap());
    chunks(&db, 3);
    put(&db, 9, b"").unwrap();
    drop(db);
    assert!(now() - t < Duration::from_secs(50), "{:?}", now() - t);
}

/// Two sorted files of forty chunks each, to be merged by a store that writes a chunk an hour
/// but for the commits that wait, each of its commits a log of its own.
fn two_files(d: &Path) -> Options {
    let o = Options {
        mem: 1,
        chunk: 1000,
        rate: 1,
        ..Options::default()
    };
    for t in 1..3 {
        // (in one log: the first commit of the next open seals it)
        let large = Options {
            mem: 1 << 20,
            ..o.clone()
        };
        let db = Db::open(d, large).unwrap();
        let mut tx = db.write().unwrap();
        (0..40).for_each(|i| tx.put(t, &key(i), &[t; 1000]));
        tx.commit().unwrap();
        drop(db);
        put(&Db::open(d, o.clone()).unwrap(), 0, b"0").unwrap();
    }
    o
}

/// Why: a merge of gigabytes takes a minute at its rate, and the commits of that minute wait for
/// no more than a flush, and are kept; but a store that commits faster than it merges must not
/// pile up files, each a descriptor: past so many, it waits.
#[test]
fn logs_are_written_out_beside_a_merge_and_only_so_many() {
    let d = tempfile::tempdir().unwrap();
    let o = two_files(d.path());
    let db = Db::open(d.path(), o.clone()).unwrap();
    let mut most = 0;
    let first = |db: &Db| db.snapshot().0.runs.first().map(|r| r.len > 60_000);
    for i in 0.. {
        put(&db, i, &i.to_le_bytes()).unwrap();
        most = most.max(db.snapshot().0.runs.len());
        for i in 0..=i {
            assert_eq!(db.get(0, &key(i)).unwrap().unwrap(), i.to_le_bytes());
        }
        if first(&db) == Some(true) {
            break;
        }
        assert!(i < 200, "no merge ends");
    }
    assert_eq!(most, FILES);
    let want = all(&db).unwrap();
    drop(db);
    assert_eq!(all(&Db::open(d.path(), o).unwrap()).unwrap(), want);
}

/// Why: a merge the node's restart cut short begins again from nothing: the files written beside
/// it each time are not to add up.
#[test]
fn restarts_in_a_merge_do_not_pile_up_files() {
    let d = tempfile::tempdir().unwrap();
    let o = two_files(d.path());
    for i in 0..12 {
        let db = Db::open(d.path(), o.clone()).unwrap();
        (0..12).for_each(|j| put(&db, i * 12 + j, b"1").unwrap());
        let n = db.snapshot().0.runs.len();
        assert!(n <= FILES + 1, "{n} files after {i} restarts");
    }
}

/// Why: every read looks in each layer, and every reader copies their list. A reader at each
/// commit makes a layer of each, and the thread, at its rate, is not to leave them to pile up.
#[test]
fn layers_do_not_pile_up_while_the_thread_is_at_its_rate() {
    let d = tempfile::tempdir().unwrap();
    let o = Options {
        chunk: 100,
        rate: 1,
        ..Options::default()
    };
    let db = Db::open(d.path(), o).unwrap();
    let mut most = 0;
    for i in 0..200 {
        let _reader = db.snapshot();
        put(&db, i, &[1; 100]).unwrap();
        most = most.max(db.s.state.read().unwrap().frozen.len());
    }
    assert_eq!(most, 2 * LAYERS);
}
