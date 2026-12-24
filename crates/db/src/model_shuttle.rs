//! The store's real threads under shuttle (`--cfg shuttle`, ci.yml's `shuttle` job): random and
//! PCT schedules of two writers, a reader, and the thread that writes sealed logs out and
//! merges files, on real files in a temporary directory. The model `DbLog` has one step at a time; these are the steps
//! beside each other: a reader sees whole commits, each commit answered for before it looked, and
//! never an older state after a newer one, whatever is moved from RAM to a file under it; a
//! commit that waits for a log is woken; and the close ends the thread.

use super::*;

const COMMITS: u64 = 5;

fn number(b: Vec<u8>) -> u64 {
    u64::from_le_bytes(b[..8].try_into().unwrap())
}

/// Adds one to both rows, and a row of its own, in one commit, and says what they are then.
fn add(db: &Db) -> u64 {
    let mut tx = db.write().unwrap();
    let n = tx.get(0, b"a").unwrap().map_or(0, number) + 1;
    for k in [b"a", b"b"] {
        // (two commits a log: they turn over)
        tx.put(0, k, &n.to_le_bytes().repeat(10));
    }
    tx.put(1, &n.to_le_bytes(), b"");
    tx.commit().unwrap();
    n
}

fn run() {
    let d = tempfile::tempdir().unwrap();
    let opts = Options {
        log: 400,
        // (a merge has several, and a log is written out beside it)
        chunk: 64,
        rate: u64::MAX,
        ..Options::default()
    };
    let db = Arc::new(Db::open(d.path(), opts.clone()).unwrap());
    let writers: Vec<_> = (0..2)
        .map(|_| {
            let db = db.clone();
            thread::spawn(move || {
                for _ in 0..COMMITS {
                    let n = add(&db);
                    assert!(db.get(0, b"a").unwrap().map_or(0, number) >= n);
                }
            })
        })
        .collect();
    let mut last = 0;
    for _ in 0..4 {
        let mut seen = vec![];
        let all = (Bound::Unbounded, Bound::Unbounded);
        let s = db.snapshot();
        s.scan(0, all, false, |_, v| {
            seen.push(number(v.to_vec()));
            Ok(true)
        })
        .unwrap();
        assert!(seen.is_empty() || seen.len() == 2 && seen[0] == seen[1]);
        let n = seen.first().copied().unwrap_or(0);
        assert!(n >= last, "{n} after {last}");
        // (rows no later commit hides, whichever of a log and a file they are in)
        let mut rows = 0;
        s.scan(1, all, false, |_, _| {
            rows += 1;
            Ok(true)
        })
        .unwrap();
        assert_eq!(rows, n);
        last = db.get(0, b"b").unwrap().map_or(0, number);
        assert!(last >= n, "{last} after {n}");
    }
    writers.into_iter().for_each(|w| w.join().unwrap());
    drop(db);
    let db = Db::open(d.path(), opts).unwrap();
    assert_eq!(number(db.get(0, b"b").unwrap().unwrap()), 2 * COMMITS);
    let rows = (1..=2 * COMMITS).all(|n| db.get(1, &n.to_le_bytes()).unwrap().is_some());
    assert!(rows, "a commit's row is gone");
}

#[test]
fn a_reader_beside_a_flush_sees_whole_commits_in_their_order() {
    let n = std::env::var("SHUTTLE_ITERATIONS").map_or(1000, |v| v.parse().unwrap());
    shuttle::check_random(run, n);
    shuttle::check_pct(run, n, 3);
}
