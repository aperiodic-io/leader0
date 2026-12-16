//! The marks a node keeps of what was acknowledged (`marks`): the runs against a set of
//! sequences, and the store's marks through a replace, a checkpoint and a reopen.

use super::marks::{MARK_RUNS, add_run, covered, remove_run};
use super::model_release::{batch, log_it, open};
use super::*;
use proptest::prelude::*;
use std::collections::BTreeSet;

proptest! {
    #![proptest_config(ProptestConfig::with_cases(512))]

    /// Why: a mark lost is a batch a node may give up to other bytes, though it was
    /// acknowledged. The runs hold every sequence marked and not taken out since, sorted and
    /// apart; past `MARK_RUNS` the closest merge (more marked, never less), and within it
    /// they hold exactly what was marked.
    #[test]
    fn the_runs_keep_every_mark_not_taken_out(
        ops in prop::collection::vec((any::<bool>(), 0u64..200, 1u64..6), 1..120),
    ) {
        let (mut runs, mut set) = (vec![], BTreeSet::new());
        for (add, lo, len) in ops {
            let hi = lo + len;
            match add {
                true => {
                    add_run(&mut runs, lo, hi);
                    set.extend(lo..hi);
                }
                false => {
                    remove_run(&mut runs, lo, hi);
                    (lo..hi).for_each(|q| { set.remove(&q); });
                    // (what is taken out is out, merged or not)
                    for q in lo..hi {
                        prop_assert!(!covered(&runs, q, q + 1), "{q} still marked");
                    }
                    // (a merge marked more: from here the oracle is what the runs hold, which
                    // the line below checks keeps every mark before)
                    let held: BTreeSet<u64> = runs.iter().flat_map(|&(a, b)| a..b).collect();
                    prop_assert!(set.is_subset(&held));
                    set = held;
                }
            }
            prop_assert!(runs.len() <= MARK_RUNS);
            prop_assert!(runs.windows(2).all(|w| w[0].1 < w[1].0), "sorted, apart: {runs:?}");
            prop_assert!(runs.iter().all(|r| r.0 < r.1));
            for &q in &set {
                prop_assert!(covered(&runs, q, q + 1), "{q} marked and lost");
            }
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
}
