//! The time a cell goes by for what it keeps by age: the middle of its nodes' clocks, for a leader's
//! own may be wrong, and what it drops every node drops (`Clock` in
//! crates/models/src/cell_log.rs).
use std::collections::BTreeMap;

/// How long the machine has been up, in ms, the time it slept counted (rule `counts_sleep`): else
/// the peers' clocks would seem to have stood still meanwhile.
pub fn mono() -> u64 {
    #[cfg(target_os = "linux")]
    let id = rustix::time::ClockId::Boottime;
    #[cfg(not(target_os = "linux"))]
    let id = rustix::time::ClockId::Monotonic;
    let t = rustix::time::clock_gettime(id);
    t.tv_sec as u64 * 1000 + t.tv_nsec as u64 / 1_000_000
}

/// For how many ms a node's word counts: it says it twice a second. Then it is as one not heard,
/// for it may have been wrong and be right since (rule `forgets`).
const WORD: u64 = 3000;

/// Each other node's clock less this one's monotonic one, both in ms, when it last said it, and
/// when that was. (It runs on from there: rule `runs_on`.)
#[derive(Default)]
pub struct Clocks(BTreeMap<u32, (i64, u64)>);

impl Clocks {
    pub fn heard(&mut self, node: u32, clock: u64, mono: u64) {
        let clock = clock.min(i64::MAX as u64) as i64;
        (self.0).insert(node, (clock.saturating_sub(mono as i64), mono));
    }

    fn fresh(&self, mono: u64) -> impl Iterator<Item = i64> {
        let all = self.0.values();
        all.filter(move |(_, at)| mono.saturating_sub(*at) <= WORD)
            .map(|o| o.0)
    }

    /// Whether most clocks of `n` nodes, this one's among them, are heard.
    pub fn most(&self, n: usize, mono: u64) -> bool {
        1 + self.fresh(mono).count() > n / 2
    }

    /// No later than the true time, to drop by, and no earlier, to stamp by, in a cell of `n`
    /// nodes with most of their clocks right. One not heard of late may say anything (rule
    /// `unheard_worst`): with a node away, it is the earlier of two that things are dropped by.
    pub fn now(&self, n: usize, own: u64, mono: u64) -> (u64, u64) {
        let heard = self.fresh(mono);
        let heard = heard.map(|o| o.saturating_add(mono as i64).max(0) as u64);
        let mut v: Vec<u64> = heard.chain([own]).collect();
        v.sort_unstable();
        let mut low = vec![0; n.saturating_sub(v.len())];
        low.extend(&v);
        // (a leader has heard of most; if not, the latest it knows)
        let high = v.get(n / 2).or(v.last());
        (low[(n - 1) / 2], high.copied().unwrap_or(own))
    }
}

#[cfg(test)]
mod props {
    use super::*;
    use proptest::prelude::*;

    /// Why: what a peer said is taken to run on by this: one that stands still, or goes at another
    /// pace, has each age counted wrong.
    #[test]
    #[cfg(target_os = "linux")]
    fn it_is_how_long_the_machine_has_been_up() {
        let up = || {
            let s = std::fs::read_to_string("/proc/uptime").unwrap();
            let s: f64 = s.split(' ').next().unwrap().parse().unwrap();
            (s * 1000.0) as u64
        };
        let (a, is, b) = (up(), mono(), up());
        assert!(a <= is && is <= b + 10, "{a} {is} {b}");
    }

    /// Why: the times before are taken back by most clocks alone. A word from long ago is none, and of a
    /// cell of one node its own is all there are.
    #[test]
    fn most_are_heard_or_not() {
        let mut c = Clocks::default();
        assert_eq!([1, 2, 3].map(|n| c.most(n, 0)), [true, false, false]);
        c.heard(1, 5, 0);
        assert_eq!(
            [2, 3, 4, 5].map(|n| c.most(n, WORD)),
            [true, true, false, false]
        );
        assert!(!c.most(3, WORD + 1));
    }

    /// Why: a cell need not be of three: of two, either may be wrong; of five, two.
    #[test]
    fn it_is_the_middle_of_two_and_of_five() {
        let now = |n, others: &[u64]| {
            let mut c = Clocks::default();
            (1..).zip(others).for_each(|(i, &t)| c.heard(i, t, 0));
            c.now(n, 100, 0)
        };
        assert_eq!(now(2, &[90]), (90, 100));
        assert_eq!(now(2, &[]), (0, 100));
        assert_eq!(now(5, &[1, 900, 99, 101]), (100, 100));
        assert_eq!(now(5, &[1, 900, 99]), (99, 100));
    }

    /// Why: a node is away with a clock that was wrong when it last spoke, and another's goes wrong:
    /// what was heard of the first would outvote the one clock that is right, and what is not a
    /// minute old goes as if it were. (The fault harness found it.)
    #[test]
    fn a_clock_not_heard_for_long_has_no_vote() {
        let mut c = Clocks::default();
        c.heard(1, 1_000_000 + 144_000, 0);
        c.heard(2, 1_000_000, 0);
        // (it runs on at first)
        assert_eq!(c.now(3, 1_001_000, 1000).0, 1_001_000);
        c.heard(2, 1_010_000 + 538_000, 10_000);
        let (low, high) = c.now(3, 1_010_000, 10_000);
        assert_eq!((low, high), (1_010_000, 1_548_000));
        // (and with one other alone heard, the earlier of the two)
        c.heard(2, 5, 10_000);
        assert_eq!(c.now(3, 1_010_000, 10_000).0, 5);
    }

    /// Why: a peer's word is a number off the network: any is taken, and none stops the node.
    #[test]
    fn a_clock_may_say_any_number() {
        for (clock, mono) in [
            (u64::MAX, 0),
            (i64::MAX as u64, 1),
            (0, 1),
            (1 << 63, 1 << 62),
        ] {
            let mut c = Clocks::default();
            c.heard(1, clock, mono);
            c.heard(2, 7, 7);
            assert_eq!(c.now(3, 7, 7).0, 7);
        }
    }

    proptest! {
        /// Why: what one wrong clock can do is what three nodes lose or keep for ever. With most
        /// clocks right, the time to drop by has come for sure, and the time to stamp by is no
        /// earlier than it is; while all are heard, both are right.
        #[test]
        fn one_wrong_clock_is_outvoted(
            n in 1usize..4, wrong in prop::option::of((0usize..3, any::<u32>())),
            heard in prop::collection::vec(any::<bool>(), 3), at in 0u64..1 << 30, later in 0..WORD * 2,
        ) {
            let start = 1u64 << 40;
            // (of two, neither is most: both must be right)
            let clock = |i: usize, mono: u64| match wrong {
                Some((w, c)) if w == i && n == 3 => c as u64 * 1000 + mono,
                _ => start + mono,
            };
            let mut c = Clocks::default();
            for i in (1..n).filter(|&i| heard[i]) {
                c.heard(i as u32, clock(i, at), at);
            }
            let (now, late) = (at + later, later > WORD);
            let most = 1 + (1..n).filter(|&i| heard[i] && !late).count();
            let (low, high) = c.now(n, clock(0, now), now);
            if most > n / 2 {
                prop_assert!(low <= start + now && high >= start + now, "{low} {high}");
            }
            if most == n {
                prop_assert_eq!((low, high), (start + now, start + now));
            }
        }
    }
}
