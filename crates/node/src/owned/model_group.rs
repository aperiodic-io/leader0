//! The copies' group commit across streams (`Copies::drive`; the model is
//! `crates/models/src/owned_group.rs`, `OwnedGroup`): requests of several streams that wait
//! on the copies' write lock share one durable commit, and none is answered before it.

use super::*;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64};

fn copies(fail: Arc<AtomicBool>) -> (tempfile::TempDir, Arc<Copies>, Arc<AtomicU64>, Db) {
    copies_waiting(fail, GROUP_WAIT)
}

/// `copies` whose written requests wait up to `wait` for others on their way into a group.
fn copies_waiting(
    fail: Arc<AtomicBool>,
    wait: std::time::Duration,
) -> (tempfile::TempDir, Arc<Copies>, Arc<AtomicU64>, Db) {
    let d = tempfile::tempdir().unwrap();
    let syncs = Arc::new(AtomicU64::new(0));
    let db = Db::open_counting(&d.path().join("streams.redb"), fail, syncs.clone());
    let mut c = Copies::open(&db, d.path()).unwrap();
    c.group_wait = wait;
    (d, Arc::new(c), syncs, db)
}

/// `n` promises of `n` streams, each on a thread of its own, all waiting on the copies' write
/// lock (held here until they are all waiting): their results.
fn promises_behind_the_lock(c: &Arc<Copies>, n: usize) -> Vec<Result<Result<Copy, Refused>>> {
    let held = c.writes.lock();
    let threads: Vec<_> = (0..n)
        .map(|i| {
            let c = c.clone();
            std::thread::spawn(move || c.promise(&format!("s{i}"), 1, 0))
        })
        .collect();
    std::thread::sleep(std::time::Duration::from_millis(300));
    drop(held);
    threads.into_iter().map(|t| t.join().unwrap()).collect()
}

/// Why: the copies' durable write was one transaction and one fsync a request, under one lock,
/// so a node's owned streams queued behind each other's fsyncs and an append's latency grew
/// with the streams appended to at once (a Kafka listener's partitions). Requests that wait
/// together share one commit. (A group's wait is long here, so a slow runner's thread is
/// still taken into it; and a request that is told late, a lost wakeup, holds the commit the
/// whole wait: the review of this change.)
#[test]
fn promises_of_streams_waiting_together_share_one_commit() {
    let wait = std::time::Duration::from_secs(30);
    let (_d, c, syncs, _db) = copies_waiting(Default::default(), wait);
    c.promise("first", 1, 0).unwrap().unwrap();
    let before = syncs.load(Ordering::Relaxed);
    c.promise("second", 1, 0).unwrap().unwrap();
    let one = syncs.load(Ordering::Relaxed) - before;
    assert!(one > 0, "a promise's write is durable");
    let n = 8;
    let before = syncs.load(Ordering::Relaxed);
    let done = c.writes.lock().done;
    let started = crate::clock::now();
    for r in promises_behind_the_lock(&c, n) {
        assert_eq!(r.unwrap().unwrap().fence, 1);
    }
    let group = syncs.load(Ordering::Relaxed) - before;
    assert_eq!(c.writes.lock().done - done, 1, "one commit for them all");
    let took = crate::clock::now() - started;
    assert!(
        took < wait / 3,
        "the group waited {took:?} for requests already in it"
    );
    assert!(
        group <= 2 * one,
        "{n} streams' promises took {group} fsyncs, one alone {one}"
    );
    // (each on disk: read back through a reopen of the database's handle)
    for i in 0..n {
        assert_eq!(c.get(&format!("s{i}")).unwrap().fence, 1);
    }
}

/// Why: one fsync covers several streams' writes, so its failure is every one's: none of them
/// is answered as stored, and the node is fenced (Ack means durable).
#[test]
fn a_failed_group_commit_answers_none_of_its_requests_and_fences_the_node() {
    let fail = Arc::new(AtomicBool::new(false));
    let (_d, c, _syncs, db) = copies(fail.clone());
    let fatal = Arc::new(AtomicBool::new(false));
    db.fence_with(fatal.clone());
    c.promise("first", 1, 0).unwrap().unwrap();
    fail.store(true, Ordering::Release);
    for r in promises_behind_the_lock(&c, 6) {
        assert!(r.is_err(), "a request of a failed commit answered {r:?}");
    }
    assert!(fatal.load(Ordering::Acquire), "the node is fenced");
}

/// Why: a group takes one write of a stream (`OwnedGroup` rule `one_per_stream`). A second
/// request of it decides on the copy as the first left it, durable, never on the copy before
/// the first's write: else its record replaces the first's in the transaction, and a log an
/// owner was told is taken is lost.
#[test]
fn a_second_request_of_a_stream_waits_for_the_first_s_write() {
    for round in 0..20 {
        let (_d, c, _syncs, _db) = copies(Default::default());
        let held = c.writes.lock();
        let own = {
            let c = c.clone();
            std::thread::spawn(move || step(&c, "s", Op::Own(1, 0)))
        };
        let promise = {
            let c = c.clone();
            std::thread::spawn(move || step(&c, "s", Op::Promise(2)))
        };
        std::thread::sleep(std::time::Duration::from_millis(20));
        drop(held);
        let (own, promise) = (own.join().unwrap(), promise.join().unwrap());
        let copy = c.get("s").unwrap();
        assert_eq!(copy.fence, 2, "round {round}: {promise}");
        if own.starts_with("Ok(Copy") {
            assert_eq!(
                copy.log,
                vec![(1, 0)],
                "round {round}: the taken log is kept"
            );
        }
    }
}

/// Why: two `Copies` can share one database (a node opened again in this process while the
/// one closing still holds it, `summary::Registry`), and their write locks and groups are their
/// own. A request reads its copy in the same redb write as its record (redb takes one writer at
/// a time), never before it: else it decides on a copy another's open group is replacing, and
/// its record replaces a newer fence on disk (the review of this change).
#[test]
fn a_copy_is_read_in_the_same_write_that_replaces_it() {
    let (d, a, _syncs, db) = copies(Default::default());
    let b = Arc::new(Copies::open(&db, d.path()).unwrap());
    let mut g = a.writes.lock();
    let promised = Copy {
        fence: 5,
        ..Default::default()
    };
    // (as `drive`'s read does: the group's transaction, opened before its first record)
    g.tx = Some(db.owned().write().unwrap());
    a.insert(&mut g, "s", &promised).unwrap();
    let late = {
        let b = b.clone();
        std::thread::spawn(move || step(&b, "s", Op::Own(4, 0)))
    };
    std::thread::sleep(std::time::Duration::from_millis(200));
    a.commit(&mut g);
    drop(g);
    let late = late.join().unwrap();
    assert_eq!(
        b.get("s").unwrap().fence,
        5,
        "an older owner's log replaced the fence: {late}"
    );
    assert!(
        !late.starts_with("Ok(Copy"),
        "an owner below the fence was answered: {late}"
    );
}

/// Why: once a group's commit failed the node is fenced, and a request after it stores
/// nothing and is refused (rule `fail_all`: every later group fails too), never answered
/// from a database whose last write may be lost.
#[test]
fn a_request_after_a_failed_commit_is_refused_and_writes_nothing() {
    let fail = Arc::new(AtomicBool::new(false));
    let (_d, c, syncs, _db) = copies(fail.clone());
    c.promise("first", 1, 0).unwrap().unwrap();
    fail.store(true, Ordering::Release);
    assert!(c.promise("second", 1, 0).is_err());
    fail.store(false, Ordering::Release);
    let before = syncs.load(Ordering::Relaxed);
    let later = c.promise("third", 1, 0);
    assert!(later.is_err(), "answered after a failed commit: {later:?}");
    assert_eq!(syncs.load(Ordering::Relaxed), before, "it wrote");
}

/// Why: a record that does not go into the group's transaction fails the group as its commit
/// would (the transaction is dropped, the node fenced): the requests already in it are
/// answered as not stored, never committed without the one that failed.
#[test]
fn a_failed_insert_fails_its_group_and_fences_the_node() {
    let (_d, c, _syncs, db) = copies(Default::default());
    let fatal = Arc::new(AtomicBool::new(false));
    db.fence_with(fatal.clone());
    c.promise("first", 1, 0).unwrap().unwrap();
    db.set_failpoint(Some("owned:insert"));
    for r in promises_behind_the_lock(&c, 4) {
        assert!(r.is_err(), "a request of a failed group answered {r:?}");
    }
    assert!(fatal.load(Ordering::Acquire), "the node is fenced");
    db.set_failpoint(None);
    assert_eq!(
        c.get("s0").unwrap().fence,
        0,
        "nothing of the group is on disk"
    );
}

/// A request that never arrives (`Copies::arriving`), held until `left`: a group waits for it.
struct Late<'a>(&'a Copies);

impl<'a> Late<'a> {
    fn new(c: &'a Copies) -> Late<'a> {
        c.arriving.fetch_add(1, Ordering::SeqCst);
        Late(c)
    }
}

impl Drop for Late<'_> {
    fn drop(&mut self) {
        let _g = self.0.writes.lock();
        self.0.arriving.fetch_sub(1, Ordering::SeqCst);
        self.0.committed.notify_all();
    }
}

/// Why: a stream's second request waits for its first's write to be durable (rule
/// `one_per_stream`). Its write is in the open group: the request commits the group then
/// and there, not after the group's wait for the requests still on their way into it.
#[test]
fn a_second_request_of_a_stream_commits_its_first_s_group_at_once() {
    let wait = std::time::Duration::from_secs(30);
    let (_d, c, _syncs, _db) = copies_waiting(Default::default(), wait);
    let late = Late::new(&c);
    let started = crate::clock::now();
    let first = {
        let c = c.clone();
        std::thread::spawn(move || step(&c, "s", Op::Promise(1)))
    };
    std::thread::sleep(std::time::Duration::from_millis(200));
    let second = {
        let c = c.clone();
        std::thread::spawn(move || step(&c, "s", Op::Promise(2)))
    };
    let first = first.join().unwrap();
    let took = crate::clock::now() - started;
    assert!(took < wait / 3, "the first waited {took:?} for its group");
    assert!(first.starts_with("Ok(Copy"), "{first}");
    drop(late);
    let second = second.join().unwrap();
    assert!(second.starts_with("Ok(Copy"), "{second}");
    assert_eq!(c.get("s").unwrap().fence, 2);
}

/// Why: a probe (`drive` without `wait`, the inline look of a request that may store nothing)
/// of a stream with a write not yet carried on answers nothing: its look would be of the copy
/// before that write, and its `Keep` ahead of the write's.
#[test]
fn a_probe_of_a_stream_with_a_write_in_flight_answers_nothing() {
    let (_d, c, _syncs, _db) = copies(Default::default());
    {
        let mut g = c.writes.lock();
        let open = g.open;
        g.busy.insert("s".into(), open);
    }
    assert_eq!(c.forget("s", false).unwrap(), None);
    c.writes.lock().busy.remove("s");
    assert_eq!(c.forget("s", false).unwrap(), Some(()));
}

/// Why: a group commits at `GROUP_MAX` streams, whatever is still on its way: a group's
/// transaction and its requests' wait are bounded.
#[test]
fn a_full_group_commits_without_waiting_for_more() {
    let wait = std::time::Duration::from_secs(30);
    let d = tempfile::tempdir().unwrap();
    let db = Db::open_counting(
        &d.path().join("streams.redb"),
        Default::default(),
        Default::default(),
    );
    let mut c = Copies::open(&db, d.path()).unwrap();
    (c.group_wait, c.group_max) = (wait, 2);
    let c = Arc::new(c);
    let late = Late::new(&c);
    let started = crate::clock::now();
    for r in promises_behind_the_lock(&c, 2) {
        assert_eq!(r.unwrap().unwrap().fence, 1);
    }
    let took = crate::clock::now() - started;
    assert!(took < wait / 3, "a full group waited {took:?}");
    drop(late);
}

#[derive(Clone, Copy, Debug)]
enum Op {
    Promise(u64),
    /// An owner of this epoch hands over a log of its epoch alone, with this mark.
    Own(u64, u64),
}

/// One step of a stream's requests, as its answer reads (an error's text aside).
fn step(c: &Copies, stream: &str, op: Op) -> String {
    let r = match op {
        Op::Promise(epoch) => c.promise(stream, epoch, 0),
        Op::Own(epoch, acked) => c.accept_now(
            stream,
            epoch,
            (&[(epoch, 0)], acked, None, 0),
            0,
            true,
            (|_| true, |_| true),
            |_| (),
        ),
    };
    match r {
        Ok(r) => format!("{r:?}"),
        Err(_) => "error".into(),
    }
}

mod model_group_reference {
    use super::*;
    use proptest::prelude::*;

    fn op() -> impl Strategy<Value = Op> {
        prop_oneof![
            (1u64..4).prop_map(Op::Promise),
            (1u64..4, 0u64..3).prop_map(|(e, a)| Op::Own(e, a)),
        ]
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(48))]
        /// Why: a group commits several streams' writes in one transaction; each stream must
        /// still be answered, and keep on disk, what its requests alone would give, one at a
        /// time (the reference: the same requests on a database of their own, in order).
        #[test]
        fn streams_written_together_answer_as_each_alone(
            streams in prop::collection::vec(prop::collection::vec(op(), 1..6), 1..5)
        ) {
            let (_d, c, _syncs, _db) = copies(Default::default());
            let threads: Vec<_> = streams.iter().cloned().enumerate().map(|(i, ops)| {
                let c = c.clone();
                std::thread::spawn(move || {
                    let s = format!("s{i}");
                    ops.into_iter().map(|op| step(&c, &s, op)).collect::<Vec<_>>()
                })
            }).collect();
            let got: Vec<Vec<String>> = threads.into_iter().map(|t| t.join().unwrap()).collect();
            for (i, ops) in streams.iter().enumerate() {
                let (_rd, reference, _, _rdb) = copies(Default::default());
                let s = format!("s{i}");
                let want: Vec<String> = ops.iter().map(|&op| step(&reference, &s, op)).collect();
                prop_assert_eq!(&got[i], &want);
                prop_assert_eq!(c.get(&s).unwrap(), reference.get(&s).unwrap());
            }
        }
    }
}
