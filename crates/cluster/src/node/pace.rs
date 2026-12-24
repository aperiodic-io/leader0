//! What moves and repair may copy a second (`NodeConfig::repair_bytes_per_sec`).

use crate::clock::tokio_now;
use std::time::Duration;
use tokio::time::Instant;

/// A budget of bytes a second that the streams a node hands off and the pages it fetches share.
/// Each copy begins once the ones before it have had their time, so that no stretch of time
/// begins more than its budget and one copy (a fetch says its size after it: one a follow).
pub(super) struct Pace {
    /// Bytes a second; 0: no budget.
    rate: u64,
    /// When the next copy may begin.
    next: parking_lot::Mutex<Option<Instant>>,
    /// Held by the one that waits for it: the others wait behind.
    turn: tokio::sync::Mutex<()>,
}

impl Pace {
    pub(super) fn new(rate: u64) -> Self {
        let (next, turn) = Default::default();
        Pace { rate, next, turn }
    }

    /// Waits till a copy of `bytes` may begin, and then takes its time from those after it: one no
    /// longer waited for takes none. False, with nothing taken, if that is later than `by`.
    pub(super) async fn take(&self, bytes: usize, by: Option<Instant>) -> bool {
        let _turn = self.turn.lock().await;
        loop {
            let at = {
                let mut next = self.next.lock();
                let now = tokio_now();
                let at = due(*next, now);
                if by.is_some_and(|by| at.max(now) > by) {
                    return false;
                }
                if at <= now {
                    *next = Some(at + self.time(bytes));
                    return true;
                }
                at
            };
            // (and looks again: a fetch may have been charged meanwhile)
            tokio::time::sleep_until(at).await;
        }
    }

    /// Takes the time of `bytes` already copied from the copies after them.
    pub(super) fn charge(&self, bytes: usize) {
        let mut next = self.next.lock();
        *next = Some(due(*next, tokio_now()) + self.time(bytes));
    }

    /// The most bytes a fetch asks for, of `most` it might: a second's budget. Its size is charged
    /// once it came, so that several at once begin together and the rest wait for them all.
    pub(super) fn page(&self, most: u32) -> u32 {
        match self.rate {
            0 => most,
            r => most.min(u32::try_from(r).unwrap_or(u32::MAX)),
        }
    }

    fn time(&self, bytes: usize) -> Duration {
        match self.rate {
            0 => Duration::ZERO,
            r => Duration::from_secs_f64(bytes as f64 / r as f64),
        }
    }
}

/// When the next copy may begin, `next` or now if that is past. A timer's delay is not lost to
/// the budget: small copies would each take a tick.
fn due(next: Option<Instant>, now: Instant) -> Instant {
    const LATE: Duration = Duration::from_millis(10);
    next.filter(|&n| n + LATE >= now).unwrap_or(now)
}

#[cfg(test)]
mod props {
    use super::*;
    use proptest::prelude::*;

    fn paused<F: Future>(f: F) -> F::Output {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build();
        rt.unwrap().block_on(f)
    }

    proptest! {
        /// Why: the budget is what an operator gives a move so that clients keep the rest.
        /// Whatever copies are asked for at once, known before or after, the ones begun in any
        /// stretch are its budget's and one more at most; and the budget is used: the last
        /// begins no later than the time the ones before it take.
        #[test]
        fn no_stretch_begins_more_than_its_budget_and_none_waits_for_nothing(
            copies in proptest::collection::vec((1usize..5000, any::<bool>()), 1..20),
            rate in 1u64..5000,
        ) {
            paused(async {
                let (pace, start) = (Pace::new(rate), tokio_now());
                let began = futures::future::join_all(copies.iter().map(|&(n, known)| {
                    let pace = &pace;
                    async move {
                        if known {
                            assert!(pace.take(n, None).await);
                        } else {
                            pace.charge(n);
                        }
                        (tokio_now(), n, known)
                    }
                })).await;
                let secs = |n: usize| n as f64 / rate as f64;
                // (in the order they began: one charged at once is before those that waited)
                let mut began: Vec<_> = began.into_iter().enumerate().collect();
                began.sort_by_key(|&(i, (at, ..))| (at, i));
                let mut before = 0;
                for (_, (at, n, known)) in began {
                    let at = (at - start).as_secs_f64();
                    // (a timer's tick is a millisecond)
                    prop_assert!(!known || (at - secs(before)).abs() < 0.002, "{at} {before}");
                    before += n;
                }
                Ok(())
            })?;
        }

        /// Why: a pass that is over begins no copy, and one refused must not take the time of
        /// those after it.
        #[test]
        fn a_copy_that_would_begin_too_late_is_refused_and_takes_nothing(
            first in 1usize..5000, by in 0u64..5000,
        ) {
            paused(async {
                let (pace, start) = (Pace::new(1000), tokio_now());
                pace.charge(first);
                let took = pace.take(1000, Some(start + Duration::from_millis(by))).await;
                prop_assert_eq!(took, first as u64 <= by);
                prop_assert_eq!(took, (tokio_now() - start) > Duration::ZERO);
                let then = first + 1000 * took as usize;
                assert!(pace.take(1, None).await);
                let at = (tokio_now() - start).as_millis() as usize;
                prop_assert!((then..=then + 1).contains(&at), "{at} {then}");
                Ok(())
            })?;
        }

        /// Why: a hand-off that fails drops the copies it had waiting. Had they taken their time
        /// as they began to wait, one stream that fails would use up every other's budget.
        #[test]
        fn a_copy_no_longer_waited_for_takes_nothing(
            first in 1usize..5000, dropped in proptest::collection::vec(1usize..5000, 1..9),
        ) {
            paused(async {
                let (pace, start) = (Pace::new(1000), tokio_now());
                assert!(pace.take(first, None).await);
                let waits = dropped.iter().map(|&n| pace.take(n, None));
                let waits = futures::future::join_all(waits);
                prop_assert!(tokio::time::timeout(Duration::ZERO, waits).await.is_err());
                assert!(pace.take(1, None).await);
                let at = (tokio_now() - start).as_millis() as usize;
                prop_assert!((first..=first + 1).contains(&at), "{at} {first}");
                Ok(())
            })?;
        }

        /// Why: a fetch is charged after it came. One of 4 MiB at 128 KiB a second would be half a
        /// minute's budget at once, and as much from each peer a node follows.
        #[test]
        fn a_page_is_a_second_s_budget_at_most(rate: u64, most in 1u32..1 << 24) {
            let page = Pace::new(rate).page(most);
            let least = if rate == 0 { u64::from(most) } else { rate.min(most.into()) };
            prop_assert_eq!(u64::from(page), least);
        }

        /// Why: with no budget, the default, nothing waits and none is ever late.
        #[test]
        fn without_a_budget_nothing_waits(copies in proptest::collection::vec(any::<u32>(), 1..9)) {
            paused(async {
                let (pace, start) = (Pace::new(0), tokio_now());
                for n in copies {
                    pace.charge(n as usize);
                    prop_assert!(pace.take(n as usize, Some(start)).await);
                }
                prop_assert_eq!(tokio_now() - start, Duration::ZERO);
                Ok(())
            })?;
        }
    }
}
