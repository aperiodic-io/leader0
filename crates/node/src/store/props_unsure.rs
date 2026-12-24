use super::*;
use proptest::prelude::*;

/// `n` segments' ranges of one log, each after the one before.
fn ranges(n: u64) -> Vec<Cold> {
    (0..n)
        .map(|i| Cold {
            base: i * 8192,
            lo: i * 2,
            hi: i * 2 + 2,
        })
        .collect()
}

/// Why: `vacate_ram` asks this of every log in RAM at one hold of the store's lock, which each
/// append, read and scrape waits for. Asked range by range, a log of 1,300 segments took
/// seconds of it in the pass that dropped most of them, and `/metrics` gave up
/// (`METRICS_WAIT`).
#[test]
fn a_log_of_thousands_of_segments_is_looked_at_once() {
    let cold = ranges(3_000);
    let bases: Vec<Lsn> = cold[..2_000].iter().map(|c| c.base).collect();
    let t = crate::clock::now();
    assert!(!unsure_ranges(&cold, &bases, |_| false));
    let took = crate::clock::elapsed(t);
    assert!(took < std::time::Duration::from_secs(5), "{took:?}");
}

proptest! {
    /// Why: a log called sure has its range dropped with the segment unread, and the
    /// sequences the cleaner copied out of it are then refused for good (`vacate`).
    #[test]
    fn unsure_is_a_batch_outside_the_dropped_below_a_range_in_one(
        spans in prop::collection::btree_map(0..12u64, (0..20u64, 1..6u64), 0..10),
        bases in prop::collection::vec(0..12u64, 0..8),
        in_ram in prop::option::of(0..26u64),
    ) {
        let cold: Vec<Cold> = (spans.iter())
            .map(|(&base, &(lo, n))| Cold { base, lo, hi: lo + n })
            .collect();
        let mut want = false;
        for c in cold.iter().filter(|c| bases.contains(&c.base)) {
            for d in cold.iter().filter(|d| !bases.contains(&d.base)) {
                want |= d.lo < c.hi;
            }
            want |= in_ram.is_some_and(|at| at < c.hi);
        }
        let got = unsure_ranges(&cold, &bases, |hi| in_ram.is_some_and(|at| at < hi));
        prop_assert_eq!(got, want);
    }
}
