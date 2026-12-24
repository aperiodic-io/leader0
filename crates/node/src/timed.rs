//! A lock that says what is waited for: how long each `lock` waited (`leader0_lock_wait_seconds`),
//! and the longest any caller held it since the last scrape (`leader0_lock_hold_max_seconds`), which
//! is what stops every append while it lasts (docs/proposals/500k-streams.md).

use crate::metrics::{Histogram, SECONDS};
use std::collections::BTreeMap;
use std::ops::{Deref, DerefMut};
use std::panic::Location;
use std::sync::Arc;
use std::time::{Duration, Instant};

#[cfg(all(test, shuttle))]
use crate::store::model_shuttle::sync::{Mutex, MutexGuard};
#[cfg(not(all(test, shuttle)))]
use parking_lot::{Mutex, MutexGuard};

/// A hold shorter than this is not kept: most take microseconds, and each kept one takes a lock.
const LONG: Duration = Duration::from_millis(1);

/// What one lock, or several of one name, counted.
#[derive(Debug)]
pub struct Waits {
    waited: Histogram,
    /// The longest hold since the last scrape of each place in the code that had a long one.
    longest: parking_lot::Mutex<BTreeMap<String, Duration>>,
}

impl Default for Waits {
    fn default() -> Waits {
        Waits {
            waited: Histogram::new(SECONDS),
            longest: Default::default(),
        }
    }
}

impl Waits {
    fn held(&self, by: &Location<'_>, d: Duration) {
        if d < LONG {
            return;
        }
        // (`node/src/store/write.rs`, whatever directory it was built in)
        let file = by.file().rsplit_once("crates/").map_or(by.file(), |f| f.1);
        let by = format!("{file}:{}", by.line());
        let mut g = self.longest.lock();
        let longest = g.entry(by).or_default();
        *longest = d.max(*longest);
    }

    /// The waits' histogram, and the holds, which start again from none.
    pub fn render(&self, waits: &mut String, holds: &mut String, name: &str) {
        let lock = format!("lock=\"{name}\"");
        (self.waited).render(waits, "leader0_lock_wait_seconds", &lock, 1e9);
        for (by, d) in std::mem::take(&mut *self.longest.lock()) {
            holds.push_str(&format!(
                "leader0_lock_hold_max_seconds{{{lock},caller=\"{by}\"}} {}\n",
                d.as_secs_f64()
            ));
        }
    }
}

#[derive(Debug, Default)]
pub struct Timed<T> {
    inner: Mutex<T>,
    pub waits: Arc<Waits>,
}

impl<T> Timed<T> {
    pub fn new(t: T, waits: Arc<Waits>) -> Timed<T> {
        Timed {
            inner: Mutex::new(t),
            waits,
        }
    }

    #[track_caller]
    pub fn lock(&self) -> Held<'_, T> {
        let by = Location::caller();
        if let Some(g) = self.try_lock() {
            self.waits.waited.observe(0);
            return g;
        }
        let asked = crate::clock::now();
        let g = self.inner.lock();
        let since = crate::clock::now();
        (self.waits.waited).observe((since - asked).as_nanos() as u64);
        Held {
            g,
            since,
            by,
            waits: &self.waits,
        }
    }

    /// The lock if no one holds it: a wait not begun is not counted.
    #[track_caller]
    pub fn try_lock(&self) -> Option<Held<'_, T>> {
        let g = self.inner.try_lock()?;
        Some(Held {
            g,
            since: crate::clock::now(),
            by: Location::caller(),
            waits: &self.waits,
        })
    }
}

/// `Timed`, locked: its hold is counted as it is let go.
pub struct Held<'a, T> {
    g: MutexGuard<'a, T>,
    since: Instant,
    by: &'static Location<'static>,
    waits: &'a Waits,
}

impl<T> Deref for Held<'_, T> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.g
    }
}

impl<T> DerefMut for Held<'_, T> {
    fn deref_mut(&mut self) -> &mut T {
        &mut self.g
    }
}

impl<T> Drop for Held<'_, T> {
    fn drop(&mut self) {
        self.waits.held(self.by, crate::clock::elapsed(self.since));
    }
}

#[cfg(all(test, not(shuttle)))]
mod props {
    use super::*;
    use proptest::prelude::*;

    fn rendered(w: &Waits) -> (String, String) {
        let (mut waits, mut holds) = Default::default();
        w.render(&mut waits, &mut holds, "x");
        (waits, holds)
    }

    /// `crates/node/src/timed.rs`'s place, as a scrape names it.
    fn at(l: &Location<'_>) -> String {
        format!("node/src/timed.rs:{}", l.line())
    }

    proptest! {
        /// Why: the gauge is what says which walk stalls the appends. Each caller has the longest
        /// of its own holds since the last scrape, none below 1 ms, and a scrape starts again.
        #[test]
        fn a_scrape_has_each_callers_longest_hold_since_the_one_before(
            scrapes in prop::collection::vec(prop::collection::vec((0usize..2, prop_oneof![Just(1_000u64), Just(999), 0u64..3_000]), 0..12), 1..4),
        ) {
            let w = Waits::default();
            let callers = [Location::caller(), here()];
            for holds in scrapes {
                let mut want = BTreeMap::new();
                for (by, us) in holds {
                    w.held(callers[by], Duration::from_micros(us));
                    if us >= 1_000 {
                        let longest = want.entry(at(callers[by])).or_insert(0);
                        *longest = us.max(*longest);
                    }
                }
                let want: String = (want.iter())
                    .map(|(by, us)| format!(
                        "leader0_lock_hold_max_seconds{{lock=\"x\",caller=\"{by}\"}} {}\n",
                        *us as f64 / 1e6
                    ))
                    .collect();
                prop_assert_eq!(rendered(&w).1, want);
            }
        }
    }

    #[track_caller]
    fn here() -> &'static Location<'static> {
        Location::caller()
    }

    /// Why: a wait counted to the wrong caller, or not at all, sends the next change to the wrong
    /// lock. A lock that is free counts as no wait, one that is held as long as it was held, and
    /// the hold is of the one who had it, by its line.
    #[test]
    fn a_wait_is_counted_and_the_hold_is_its_holders() {
        let l = Timed::new(7, Arc::default());
        let line = line!() + 1;
        let mut g = l.lock();
        *g += 1;
        assert!(l.try_lock().is_none());
        std::thread::scope(|s| {
            let (asks, asked) = std::sync::mpsc::channel();
            let waiter = s.spawn({
                let l = &l;
                move || {
                    asks.send(()).unwrap();
                    *l.lock()
                }
            });
            asked.recv().unwrap();
            std::thread::sleep(Duration::from_millis(60));
            drop(g);
            assert_eq!(waiter.join().unwrap(), 8);
        });
        let (waits, holds) = rendered(&l.waits);
        assert!(waits.contains("_count{lock=\"x\"} 2\n"), "{waits}");
        assert!(
            waits.contains("_bucket{lock=\"x\",le=\"0.0005\"} 1\n"),
            "{waits}"
        );
        assert!(
            waits.contains("_bucket{lock=\"x\",le=\"0.01\"} 1\n"),
            "{waits}"
        );
        let of = format!(
            "leader0_lock_hold_max_seconds{{lock=\"x\",caller=\"node/src/timed.rs:{line}\"}} "
        );
        let held: f64 = holds
            .strip_prefix(&of)
            .expect(&holds)
            .trim()
            .parse()
            .unwrap();
        assert!((0.06..5.0).contains(&held), "{holds}");
    }
}
