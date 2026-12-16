//! The marks a node keeps of what was acknowledged (`marks`): the runs against a set of
//! sequences, and the store's marks through a replace, a checkpoint and a reopen.

use super::marks::{MARK_RUNS, add_run, covered, remove_run};
use super::model_release::{batch, log_it, open};
use super::*;
use proptest::prelude::*;
use std::collections::BTreeSet;

proptest! {
    #![proptest_config(ProptestConfig::with_cases(512))]

    /// Why: a mark is evidence a peer yields to (`Control::Held`, a Conflict's
    /// `CONFLICT_ACKED`): a sequence marked that was not acknowledged would make a peer give
    /// acknowledged bytes up for it. The runs hold no sequence that was not marked, sorted and
    /// apart; past `MARK_RUNS` the lowest goes (the oldest marks, as a crash before the
    /// checkpoint loses them), and within it they hold exactly what was marked and not taken
    /// out since.
    #[test]
    fn the_runs_keep_every_mark_not_taken_out(
        ops in prop::collection::vec((any::<bool>(), 0u64..2000, 1u64..6), 1..200),
    ) {
        let (mut runs, mut set) = (vec![], BTreeSet::new());
        let mut marked: BTreeSet<u64> = BTreeSet::new();
        for (add, lo, len) in ops {
            let hi = lo + len;
            match add {
                true => {
                    add_run(&mut runs, lo, hi);
                    set.extend(lo..hi);
                    marked.extend(lo..hi);
                }
                false => {
                    remove_run(&mut runs, lo, hi);
                    (lo..hi).for_each(|q| { set.remove(&q); marked.remove(&q); });
                    // (what is taken out is out, merged or not)
                    for q in lo..hi {
                        prop_assert!(!covered(&runs, q, q + 1), "{q} still marked");
                    }

                }
            }
            prop_assert!(runs.len() <= MARK_RUNS);
            // (no room kept past the runs: every log in RAM has them, tests/restart_memory.rs)
            prop_assert_eq!(runs.capacity(), runs.len());
            // (never more than was marked: a node shows its marks to peers as evidence, and a
            // sequence marked that was not would make a peer give acknowledged bytes up)
            let held: BTreeSet<u64> = runs.iter().flat_map(|&(a, b)| a..b).collect();
            prop_assert!(held.is_subset(&marked), "marked what was not: {runs:?}");
            prop_assert!(runs.windows(2).all(|w| w[0].1 < w[1].0), "sorted, apart: {runs:?}");
            prop_assert!(runs.iter().all(|r| r.0 < r.1));
            // (within the cap, every mark kept)
            let runs_of_set = set.iter().zip(set.iter().skip(1)).filter(|(a, b)| **b != **a + 1).count() + 1;
            if !set.is_empty() && runs_of_set <= MARK_RUNS {
                for &q in &set {
                    prop_assert!(covered(&runs, q, q + 1), "{q} marked and lost");
                }
            }
            set = held;
        }
    }

    /// Why: `covered` answers for a whole batch: every sequence of it, not one.
    #[test]
    fn a_batch_is_covered_only_whole(lo in 0u64..50, len in 1u64..10, cut in 0u64..10) {
        let mut runs = vec![];
        add_run(&mut runs, lo, lo + len);
        prop_assert!(covered(&runs, lo, lo + len));
        let cut = lo + cut % len;
        remove_run(&mut runs, cut, cut + 1);
        prop_assert!(!covered(&runs, lo, lo + len));
    }
}

/// Why (the Replication model's `ack_shown`: a mark kept with the batch): a node marks only a
/// batch it holds with the identity marked, a replace takes the mark away (other bytes), and
/// a checkpoint keeps it through a restart.
#[test]
fn a_mark_is_of_the_bytes_held_and_kept_by_a_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    let (mut log, s) = open(&dir, false);
    let (b0, b1) = (batch("s", 1, 0), batch("s", 1, 1));
    for b in [&b0, &b1] {
        assert!(matches!(s.reserve(b), Reserve::New));
        log_it(&mut log, &s, b);
    }
    let other = batch("t", 1, 0);
    assert!(!s.mark_acked(&other.id, other.ident()), "not held");
    let past = batch("s", 1, 5);
    assert!(
        !s.mark_acked(&past.id, past.ident()),
        "a sequence its log does not hold"
    );
    // a batch of three events marks its three sequences, not the next batch's
    let three = Batch::parse(
        Batch::encode(&b0.id.log, 2, &[(2, &b"a"[..]), (3, b"b"), (4, b"c")]).unwrap(),
    )
    .unwrap();
    let next = batch("s", 1, 5);
    for b in [&three, &next] {
        assert!(matches!(s.reserve(b), Reserve::New));
        log_it(&mut log, &s, b);
    }
    assert!(s.mark_acked(&three.id, three.ident()));
    assert!(
        !s.marked_acked(&next.id, next.ident()),
        "the next batch is not marked"
    );
    assert!(!s.mark_acked(&b0.id, b0.ident() ^ 1), "other bytes");
    assert!(!s.marked_acked(&b0.id, b0.ident()));
    assert!(s.mark_acked(&b0.id, b0.ident()));
    assert!(s.mark_acked(&b0.id, b0.ident()), "again");
    assert!(s.marked_acked(&b0.id, b0.ident()));
    assert!(!s.marked_acked(&b0.id, b0.ident() ^ 1));
    assert!(!s.marked_acked(&b1.id, b1.ident()), "only the batch marked");
    s.checkpoint().unwrap();
    drop(s);
    drop(log);
    let (mut log, s) = open(&dir, false);
    assert!(s.marked_acked(&b0.id, b0.ident()), "kept by the checkpoint");
    assert!(!s.marked_acked(&b1.id, b1.ident()));
    // other bytes in its place: the mark says nothing of them
    let ours = Batch::parse(Batch::encode(&b0.id.log, 0, &[(0, &[9u8; 30][..])]).unwrap()).unwrap();
    assert!(s.replaceable(&ours));
    let m = Meta {
        key: encode_replacing_key(&b0.id.log),
        first_seq: 0,
        count: ours.count,
        tag: ours.ident(),
        time_ms: 1,
        accept_ms: 1,
    };
    let lsn = log.append(&[(m, &ours.bytes[..])]).unwrap();
    s.replace(&ours, lsn);
    assert!(
        !s.marked_acked(&b0.id, ours.ident()),
        "a replace takes the mark"
    );
    assert!(s.mark_acked(&b0.id, ours.ident()));
    // the same bytes again in its place (a scrub's restore of a copy that does not read): the
    // node acknowledged them, and keeps saying so
    let m = Meta {
        key: encode_replacing_key(&b0.id.log),
        first_seq: 0,
        count: ours.count,
        tag: ours.ident(),
        time_ms: 2,
        accept_ms: 2,
    };
    let lsn = log.append(&[(m, &ours.bytes[..])]).unwrap();
    s.replace(&ours, lsn);
    assert!(
        s.marked_acked(&b0.id, ours.ident()),
        "a restore keeps the mark"
    );
}

/// Why (the Replication model's `marks_durable`, `MC_contested_one_copy_crash_undurable`): an
/// ack below a majority of its stream's nodes is all that keeps its batch against other bytes
/// the others hold, and a mark in RAM till the checkpoint goes with a crash before it. The
/// mark written (`persist_marks`) is back after one, whether its log comes back from its
/// summary or from the replay; one not written is not; the row goes once a checkpoint's summary
/// holds it, but not one written again since that checkpoint took its summaries; and a write
/// that failed fails every later one (the node is fenced).
#[test]
fn a_mark_written_before_the_ack_outlives_a_crash_before_the_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    let (mut log, s) = open(&dir, false);
    let (b0, b1) = (batch("s", 1, 0), batch("s", 1, 1));
    for b in [&b0, &b1] {
        assert!(matches!(s.reserve(b), Reserve::New));
        log_it(&mut log, &s, b);
    }
    s.checkpoint().unwrap(); // (its summary, without the marks)
    // (a log the replay brings back: none of it in the checkpoint)
    let t0 = batch("t", 1, 0);
    assert!(matches!(s.reserve(&t0), Reserve::New));
    log_it(&mut log, &s, &t0);
    for b in [&b0, &b1, &t0] {
        assert!(s.mark_acked(&b.id, b.ident()));
    }
    s.persist_marks(&b0.id.log).unwrap();
    s.persist_marks(&t0.id.log).unwrap();
    // (again, nothing new: no write, which a disk that fails would refuse)
    s.db.set_failpoint(Some("marks"));
    assert!(
        s.persist_marks(&t0.id.log).is_ok(),
        "its row is as in RAM: nothing written"
    );
    s.db.set_failpoint(None);
    // (b1's mark after the write: in RAM only)
    let rows = |s: &Store| s.db.marks().unwrap().len();
    assert_eq!(rows(&s), 2);
    drop(s); // a crash: no checkpoint
    drop(log);
    let (mut log, s) = open(&dir, false);
    assert!(
        s.marked_acked(&b0.id, b0.ident()),
        "written: from its summary's log"
    );
    assert!(
        s.marked_acked(&t0.id, t0.ident()),
        "written: from the replay's log"
    );
    // (b1 was marked before the write of its log's row: in it)
    assert!(s.marked_acked(&b1.id, b1.ident()));
    let b2 = batch("s", 1, 2);
    assert!(matches!(s.reserve(&b2), Reserve::New));
    log_it(&mut log, &s, &b2);
    assert!(s.mark_acked(&b2.id, b2.ident()));
    drop(s); // a crash, b2's mark not written
    drop(log);
    let (log, s) = open(&dir, false);
    assert!(
        !s.marked_acked(&b2.id, b2.ident()),
        "not written: gone with the crash"
    );
    // a checkpoint's summaries hold the rows: gone, the marks kept by the summaries
    let p = s.begin_checkpoint();
    // ...but not a row written again after it took them
    assert!(s.mark_acked(&b2.id, b2.ident()));
    s.persist_marks(&b2.id.log).unwrap();
    s.end_checkpoint(p, Ok(())).unwrap();
    assert_eq!(rows(&s), 1, "t's row gone, s's written again kept");
    s.checkpoint().unwrap();
    assert_eq!(rows(&s), 0);
    drop(s);
    drop(log);
    let (_log, s) = open(&dir, false);
    for b in [&b0, &b1, &b2, &t0] {
        assert!(s.marked_acked(&b.id, b.ident()), "{:?}", b.id);
    }
    // a write that fails: this one and every one after it (no row on disk: all written)
    s.db.set_failpoint(Some("marks"));
    assert!(s.persist_marks(&b0.id.log).is_err());
    s.db.set_failpoint(None);
    assert!(s.persist_marks(&b0.id.log).is_err(), "fenced");
}

/// Why: a mark is of a sequence of the log as this node held it. A stream given up
/// (`release`) forgets every batch of it, and one that comes back takes its batches again whole,
/// other bytes maybe (a writer reused the identity meanwhile): a mark kept through the release,
/// in RAM or in the `acked` table's row, would show those acknowledged, and a peer give its
/// acknowledged bytes up for them. None is kept: in RAM, through a checkpoint, nor through a
/// crash after the checkpoint (the row says the release it was written after: `since`).
#[test]
fn a_stream_given_up_keeps_no_mark_for_the_bytes_it_takes_again() {
    let dir = tempfile::tempdir().unwrap();
    let (mut log, s) = open(&dir, false);
    let x = batch("s", 1, 0);
    assert!(matches!(s.reserve(&x), Reserve::New));
    log_it(&mut log, &s, &x);
    assert!(s.mark_acked(&x.id, x.ident()));
    s.persist_marks(&x.id.log).unwrap();
    let held = s.held("s").unwrap();
    assert!(s.release("s", held));
    // other bytes under its identity, taken again
    let y = Batch::parse(Batch::encode(&x.id.log, 0, &[(0, &b"other"[..])]).unwrap()).unwrap();
    assert!(matches!(s.reserve(&y), Reserve::New));
    log_it(&mut log, &s, &y);
    assert!(!s.marked_acked(&y.id, y.ident()), "in RAM");
    s.checkpoint().unwrap();
    drop(s); // (a crash after the checkpoint)
    drop(log);
    let (_log, s) = open(&dir, false);
    assert!(s.get(&y.id).is_some_and(|b| b.ident() == y.ident()));
    assert!(!s.marked_acked(&y.id, y.ident()), "after a restart");
}
