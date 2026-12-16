//! The digests repair compares a log's contents by (`digest`), and the ranges an inventory
//! page names (`inventory_ranges`).

use super::model_release::{log_it, open};
use super::*;
use crate::proto::{DIGEST_RANGE, digest_part};
use proptest::prelude::*;

fn batch_of(seq: u64, fill: u8) -> Batch {
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    Batch::parse(Batch::encode(&log, seq, &[(seq, &[fill; 8][..])]).unwrap()).unwrap()
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]

    /// Why: two nodes holding the same batches must digest them the same, whatever order they
    /// took them in (a repair lands late), and a batch held with another identity must change
    /// its range's digest and no other's: repair would otherwise flag honest copies, or miss
    /// other bytes. A range's identities are its batches', in order.
    #[test]
    fn a_range_digests_its_batches_identities_in_any_order(
        seqs in prop::collection::btree_set(0u64..3000, 1..12),
        order in any::<prop::sample::Index>(),
        other in any::<prop::sample::Index>(),
    ) {
        let seqs: Vec<u64> = seqs.into_iter().collect();
        let mut rotated = seqs.clone();
        rotated.rotate_left(order.index(seqs.len()));
        let odd = seqs[other.index(seqs.len())];
        let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let ((mut la, a), (mut lb, b)) = (open(&da, false), open(&db, false));
        for &q in &seqs {
            let x = batch_of(q, 1);
            prop_assert!(matches!(a.reserve(&x), Reserve::New));
            log_it(&mut la, &a, &x);
        }
        for &q in &rotated {
            let x = batch_of(q, if q == odd { 2 } else { 1 });
            prop_assert!(matches!(b.reserve(&x), Reserve::New));
            log_it(&mut lb, &b, &x);
        }
        // (a batch reserved and not yet durable is no batch held: in no digest, no identities)
        let pending = batch_of(3000, 1);
        prop_assert!(matches!(a.reserve(&pending), Reserve::New));
        let log = batch_of(0, 1).id.log;
        let ranges: Vec<u64> = (0..=3000 / DIGEST_RANGE).collect();
        let (ga, gb) = (a.digests(&log, &ranges), b.digests(&log, &ranges));
        prop_assert_eq!(ga.floor, 0);
        for (&(r, x), &(_, y)) in std::iter::zip(&ga.ranges, &gb.ranges) {
            prop_assert_eq!(x == y, r != odd / DIGEST_RANGE, "range {}", r);
            let want = seqs.iter().filter(|&&q| q / DIGEST_RANGE == r)
                .fold(0, |d, &q| d ^ digest_part(q, q + 1, batch_of(q, 1).ident()));
            prop_assert_eq!(x, want);
            // (and asked alone: the batch before the range is none of it)
            prop_assert_eq!(a.digests(&log, &[r]).ranges, vec![(r, want)]);
            let ids = a.idents(&log, r * DIGEST_RANGE, (r + 1) * DIGEST_RANGE).unwrap();
            let held: Vec<u64> = seqs.iter().copied().filter(|q| q / DIGEST_RANGE == r).collect();
            prop_assert_eq!(ids.iter().map(|x| x.0).collect::<Vec<_>>(), held);
        }
        // a log never seen: nothing in any range
        let none = LogId { epoch: 9, ..log };
        prop_assert!(a.digests(&none, &[0]).ranges == [(0, 0)]);
        prop_assert!(a.idents(&none, 0, DIGEST_RANGE).unwrap().is_empty());
    }

    /// Why: an inventory page gives the digests of the ranges its own records start in: those
    /// are what changed since the asker's last page, and a full sweep's pages name every range
    /// a log holds.
    #[test]
    fn a_page_names_the_ranges_its_records_start_in(
        seqs in prop::collection::btree_set(0u64..5000, 1..10),
    ) {
        let d = tempfile::tempdir().unwrap();
        let (mut l, s) = open(&d, false);
        for &q in &seqs {
            let x = batch_of(q, 1);
            prop_assert!(matches!(s.reserve(&x), Reserve::New));
            log_it(&mut l, &s, &x);
        }
        let (_, _, logs) = s.inventory_ranges(0, 1000, 100, |_, _| false).unwrap();
        prop_assert_eq!(logs.len(), 1);
        let want: Vec<u64> = seqs.iter().map(|q| q / DIGEST_RANGE)
            .collect::<std::collections::BTreeSet<_>>().into_iter().collect();
        prop_assert_eq!(&logs[0].1, &want);
        let (_, _, skipped) = s.inventory_ranges(0, 1000, 100, |_, _| true).unwrap();
        prop_assert!(skipped.is_empty());
    }
}

/// Why: a log whose index does not read has no digest to compare: it answers none (said in
/// the node's log), so no range of it is compared, and the page answers for the logs beside
/// it (an error failed the whole page, at the asker and the peer, and repair stalled there).
#[test]
fn a_log_whose_index_does_not_read_digests_nothing() {
    let d = tempfile::tempdir().unwrap();
    let (mut l, s) = open(&d, true);
    for q in 0..40 {
        let x = batch_of(q, 1);
        assert!(matches!(s.reserve(&x), Reserve::New));
        log_it(&mut l, &s, &x);
    }
    l.wait_index().unwrap();
    s.absorb();
    let log = batch_of(0, 1).id.log;
    assert_eq!(s.digests(&log, &[0]).ranges.len(), 1, "it reads");
    for f in std::fs::read_dir(d.path().join("log")).unwrap() {
        let p = f.unwrap().path();
        if p.extension().is_some_and(|e| e == "idx") {
            std::fs::File::options()
                .write(true)
                .open(&p)
                .unwrap()
                .set_len(0)
                .unwrap();
        }
    }
    s.reader.clear_cache();
    assert_eq!(s.digests(&log, &[0]).ranges, vec![], "it does not");
}
