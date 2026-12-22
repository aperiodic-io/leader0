//! Work that runs to its end once begun, whether or not its caller waits for it.
//!
//! A write to the log is several steps with waits between: the batch is reserved in the store
//! and queued, its group is synced, then the store counts it. A future dropped at one of those
//! waits (a timeout, a `select!`, a panic in an append beside it in its frame) would stop there,
//! and the store's durable end, which every reader stops at, would wait at that record for good.

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::runtime::Handle;

/// `work`, polled by whoever waits for it. Dropped while it waits, the rest of it runs on `rt`,
/// holding what it holds (its stream's gate, its place) until its end. Dropped before its first
/// poll it never begins, and one that panicked is not polled again.
pub(crate) fn to_end<F>(rt: &Handle, work: F) -> ToEnd<F>
where
    F: Future<Output: Send> + Send + 'static,
{
    ToEnd {
        rt: rt.clone(),
        work: Some(Box::pin(work)),
        begun: false,
    }
}

pub(crate) struct ToEnd<F: Future<Output: Send> + Send + 'static> {
    rt: Handle,
    /// None: ended, or being polled (so a panic there drops it).
    work: Option<Pin<Box<F>>>,
    begun: bool,
}

impl<F: Future<Output: Send> + Send + 'static> Future for ToEnd<F> {
    type Output = F::Output;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        let mut work = self.work.take().expect("polled after its end");
        let polled = work.as_mut().poll(cx);
        if polled.is_pending() {
            (self.work, self.begun) = (Some(work), true);
        }
        polled
    }
}

impl<F: Future<Output: Send> + Send + 'static> Drop for ToEnd<F> {
    fn drop(&mut self) {
        if let Some(work) = self.work.take().filter(|_| self.begun) {
            self.rt.spawn(work);
        }
    }
}

#[cfg(test)]
mod props {
    use super::*;
    use proptest::prelude::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

    /// Counts the steps of the work it is in, and that the work is gone.
    struct Steps(Arc<AtomicUsize>, Arc<AtomicUsize>);

    impl Drop for Steps {
        fn drop(&mut self) {
            self.1.fetch_add(1, SeqCst);
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(64))]

        /// Why: what is dropped once begun must take every step left, once, and let go of what
        /// it holds only then; what never began must take none; and a panic ends the work
        /// there (a future is not polled past its panic), its holds let go.
        #[test]
        fn work_dropped_once_begun_takes_every_step_once(
            steps in 1usize..6,
            polls in 0usize..8,
            panics in prop::option::of(0usize..6),
        ) {
            let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
            let (took, gone) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
            let s = Steps(took.clone(), gone.clone());
            // (step i is taken by poll i, the end by poll `steps`)
            let mut f = Box::pin(to_end(rt.handle(), async move {
                for i in 0..steps {
                    assert_ne!(Some(i), panics, "a test's panic");
                    s.0.fetch_add(1, SeqCst);
                    tokio::task::yield_now().await;
                }
            }));
            let at = panics.filter(|&i| i < steps);
            let (mut ended, mut polled) = (false, 0);
            rt.block_on(std::future::poll_fn(|cx| {
                while polled < polls && !ended {
                    let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        f.as_mut().poll(cx).is_ready()
                    }));
                    ended = r.unwrap_or(true);
                    polled += 1;
                }
                Poll::Ready(())
            }));
            prop_assert_eq!(took.load(SeqCst), polled.min(at.unwrap_or(steps)));
            prop_assert_eq!(gone.load(SeqCst), ended as usize, "holds what it holds until its end");
            drop(f);
            rt.block_on(async {
                for _ in 0..20 {
                    tokio::task::yield_now().await;
                }
            });
            let want = if polls == 0 { 0 } else { at.unwrap_or(steps) };
            prop_assert_eq!(took.load(SeqCst), want);
            prop_assert_eq!(gone.load(SeqCst), 1);
        }
    }
}
