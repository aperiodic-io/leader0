//! What the readers' threads take their work from: a lane for each token or tenant, so that who asks for much waits for
//! itself.
use crate::node::Payer;
use parking_lot::{Condvar, Mutex};
use std::collections::VecDeque;
use std::sync::Arc;

/// So many threads, and of one lane's so many at once: a long read of one token's holds up no other's.
/// ponytail: two tokens with long reads have them all; threads by the machine's cores, if that is met
pub const READERS: usize = 4;
const EACH: usize = READERS / 2;

struct Lane<T> {
    of: Payer,
    running: usize,
    waits: VecDeque<T>,
}

struct Lanes<T> {
    /// Those that have something, who had its turn last at the end.
    all: VecDeque<Lane<T>>,
    over: bool,
}

pub struct Taker<T>(Arc<(Mutex<Lanes<T>>, Condvar)>);

/// The end that gives. Without it, a taker gets none.
pub struct Jobs<T>(Taker<T>);

impl<T> Clone for Taker<T> {
    fn clone(&self) -> Self {
        Taker(self.0.clone())
    }
}

impl<T> Lanes<T> {
    fn next(&mut self) -> Option<(Payer, T)> {
        let ready = |l: &Lane<T>| l.running < EACH && !l.waits.is_empty();
        let i = self.all.iter().position(ready)?;
        let mut l = self.all.remove(i)?;
        let (of, job) = (l.of, l.waits.pop_front()?);
        l.running += 1;
        self.all.push_back(l);
        Some((of, job))
    }

    fn done(&mut self, of: Payer) {
        self.all
            .iter_mut()
            .filter(|l| l.of == of)
            .for_each(|l| l.running -= 1);
        self.all.retain(|l| l.running > 0 || !l.waits.is_empty());
    }
}

impl<T> Taker<T> {
    /// Does what is next with `f`, once there is any: false if there never is.
    pub fn take(&self, f: impl FnOnce(T)) -> bool {
        let (lanes, more) = &*self.0;
        let mut l = lanes.lock();
        let (of, job) = loop {
            if l.over {
                return false;
            }
            match l.next() {
                Some(j) => break j,
                None => more.wait(&mut l),
            }
        };
        drop(l);
        // (however it ends: one that panics is its answer's error, and its lane goes on)
        struct Done<'a, T>(&'a Mutex<Lanes<T>>, &'a Condvar, Payer);
        impl<T> Drop for Done<'_, T> {
            fn drop(&mut self) {
                self.0.lock().done(self.2);
                // (its lane may have more that waited for it)
                self.1.notify_one();
            }
        }
        let _done = Done(lanes, more, of);
        f(job);
        true
    }
}

impl<T> Jobs<T> {
    pub fn new() -> Jobs<T> {
        let all = VecDeque::new();
        let l = Lanes { all, over: false };
        Jobs(Taker(Arc::new((Mutex::new(l), Condvar::new()))))
    }

    pub fn taker(&self) -> Taker<T> {
        self.0.clone()
    }

    /// Whose there are.
    #[cfg(test)]
    pub fn lanes(&self) -> Vec<Payer> {
        self.0.0.0.lock().all.iter().map(|l| l.of).collect()
    }

    /// All that waits, by whose it is: what a test looks at in place of the threads.
    #[cfg(test)]
    pub fn drain(&self) -> Vec<(Payer, T)> {
        let mut l = self.0.0.0.lock();
        let all = l
            .all
            .iter_mut()
            .flat_map(|l| l.waits.drain(..).map(|j| (l.of, j)));
        all.collect()
    }

    pub fn send(&self, of: Payer, job: T) {
        let (lanes, more) = &*self.0.0;
        let mut l = lanes.lock();
        match l.all.iter_mut().find(|l| l.of == of) {
            Some(l) => l.waits.push_back(job),
            None => l.all.push_back(Lane {
                of,
                running: 0,
                waits: [job].into(),
            }),
        }
        drop(l);
        more.notify_one();
    }
}

impl<T> Drop for Jobs<T> {
    fn drop(&mut self) {
        let (lanes, more) = &*self.0.0;
        lanes.lock().over = true;
        more.notify_all();
    }
}

#[cfg(test)]
mod props {
    use super::*;
    use Payer::Token;
    use proptest::prelude::*;
    use std::sync::mpsc::channel;

    /// Why: a job that panics ends its own answer, not its lane: one whose lane kept it as running for good had
    /// no more than one at a time, or none.
    #[test]
    fn a_job_that_panics_leaves_its_lane_as_it_was() {
        let jobs = Jobs::<u8>::new();
        let take = jobs.taker();
        for _ in 0..EACH {
            jobs.send(Token(1), 1);
            let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                take.take(|_| panic!("a job that panics"))
            }));
            assert!(r.is_err());
        }
        assert!(jobs.lanes().is_empty(), "{:?}", jobs.lanes());
        jobs.send(Token(1), 2);
        let (tx, rx) = channel();
        assert!(take.take(|j| tx.send(j).unwrap()));
        assert_eq!(rx.try_recv(), Ok(2));
    }

    proptest! {
        /// Why: with one line for all, a client's thousand long reads were before every other's one. (Each
        /// lane's in its order, all of them once, and no more than its part at a time.)
        #[test]
        fn who_asks_for_much_waits_for_itself(ops in prop::collection::vec((0..3usize, any::<bool>()), 1..200)) {
            let mut l = Lanes { all: VecDeque::new(), over: false };
            let jobs = Jobs::new();
            let mut waits = vec![VecDeque::new(); 3];
            let mut running = vec![];
            for (n, (of, give)) in ops.into_iter().enumerate() {
                if give {
                    jobs.send(Token(of), n);
                    waits[of].push_back(n);
                } else if n % 3 == 0 && !running.is_empty() {
                    let of = running.remove(n % running.len());
                    jobs.0.0.0.lock().done(Token(of));
                }
                std::mem::swap(&mut l, &mut jobs.0.0.0.lock());
                let next = if give { None } else { l.next() };
                let its = |of: usize| running.iter().filter(|&&r| r == of).count();
                let may: Vec<usize> = (0..3).filter(|&i| !waits[i].is_empty() && its(i) < EACH).collect();
                match next {
                    Some((Token(of), job)) => {
                        prop_assert!(may.contains(&of));
                        prop_assert_eq!(waits[of].pop_front(), Some(job));
                        // (the next is of another, if one waits)
                        let then = l.all.iter().find(|l| l.running < EACH && !l.waits.is_empty());
                        prop_assert!(may.len() < 2 || then.is_some_and(|l| l.of != Token(of)));
                        running.push(of);
                    }
                    _ => prop_assert!(give || may.is_empty()),
                }
                std::mem::swap(&mut l, &mut jobs.0.0.0.lock());
            }
        }
    }

    #[test]
    fn a_long_read_leaves_threads_for_others_and_all_end() {
        let jobs = Jobs::<Box<dyn FnOnce() + Send>>::new();
        let threads: Vec<_> = (0..READERS)
            .map(|_| {
                let t = jobs.taker();
                std::thread::spawn(move || while t.take(|f| f()) {})
            })
            .collect();
        let (go, wait) = channel::<()>();
        let wait = Arc::new(Mutex::new(wait));
        let (tx, rx) = channel();
        for i in 0..5 {
            let (wait, tx) = (wait.clone(), tx.clone());
            jobs.send(
                Token(1),
                Box::new(move || {
                    let _ = wait.lock().recv();
                    tx.send(i).unwrap();
                }),
            );
        }
        for i in 10..15 {
            let tx = tx.clone();
            jobs.send(Token(2), Box::new(move || tx.send(i).unwrap()));
        }
        let soon = std::time::Duration::from_secs(20);
        let mut got: Vec<i32> = (0..5).map(|_| rx.recv_timeout(soon).unwrap()).collect();
        got.sort_unstable();
        assert_eq!(got, [10, 11, 12, 13, 14]);
        drop(go);
        let mut got: Vec<i32> = (0..5).map(|_| rx.recv_timeout(soon).unwrap()).collect();
        got.sort_unstable();
        assert_eq!(got, [0, 1, 2, 3, 4]);
        drop(jobs);
        threads.into_iter().for_each(|t| t.join().unwrap());
    }
}
