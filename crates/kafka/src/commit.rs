//! A partition's appends, grouped. A partition's owner takes one append at a time, and an append
//! costs a round to a majority of the stream's nodes however small it is: at 25,000 records a
//! second a record waited behind twenty queued appends. So the batches that arrive while an
//! append is in flight wait in the partition's queue, and the next append is all of them in
//! one (a group commit: `Tenant::commit_round`). The owner, its protocol and the nodes see an ordinary append; no
//! second one of a stream is in flight, so nothing of the owned protocol changes.
//!
//! The rules (`model_commit` checks them against a reference that takes each batch alone):
//! - **Queue order is request order.** Batches are queued by `Tenant::submit`, synchronously,
//!   in the order its callers call it (a connection's Produce requests call it in the order
//!   they came: `Gate`), and one round takes a prefix of the queue, so the log holds them in
//!   that order and a producer's sequence numbers meet the index in the order they were sent.
//! - **An answer is its own append's.** A batch is answered stored once the append that carries
//!   it is acknowledged by a majority (the owner's `append` returns), never before; a batch of
//!   a round whose append failed is answered the failure. The outcome of a failed append is not
//!   known, so each batch of the round is answered as one append's would be (a timeout).
//! - **Identity as for one.** Each idempotent batch is decided (`ProducerIndex::decide`) in
//!   queue order against what the log holds and the batches before it in the round: a retry
//!   of one stored is answered where it was stored and stores nothing, a gap or a conflict is
//!   refused and stores nothing, the next one is stored after the round's earlier ones
//!   (`plan`). A round whose append fails drops the index, which the log rebuilds.
use crate::codec::*;
use crate::producer::{Decision, Identity, ProducerIndex};
use crate::tenant::{Tenant, fenced};
use bytes::Bytes;
use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use tokio::sync::oneshot;

/// The most one round carries, in payload bytes (an append is one wire batch, of at most
/// `leader0_wire::proto::MAX_BATCH_BYTES` with its events' headers) and events (an append's
/// limit is `MAX_EVENTS_PER_BATCH`). A round always takes the first batch, whatever it holds:
/// one is held to what an append takes (`MAX_RECORDS_BYTES`, `MAX_EVENTS_PER_BATCH`).
pub(crate) const ROUND_BYTES: usize = 5 << 20;
pub(crate) const ROUND_EVENTS: usize = 49_152;

/// What a stored batch is answered: the offset of its first record, and whether this call stored
/// it (not a retry of one stored), or the error code.
pub(crate) type Stored = std::result::Result<(u64, bool), i16>;

/// A batch on its way to its partition's log.
pub(crate) struct Submit {
    /// (time in µs, envelope), one a record.
    pub events: Vec<(u64, Bytes)>,
    pub identity: Option<Identity>,
    pub tx: oneshot::Sender<Stored>,
}

#[derive(Default)]
struct Inner {
    queue: Vec<Submit>,
    /// A task is draining the queue: a batch queued now is taken by it.
    draining: bool,
}

/// One partition's queue, and its drain's wake-up (a batch queued while it waits for a round
/// in flight).
#[derive(Default)]
pub(crate) struct Queue(parking_lot::Mutex<Inner>, tokio::sync::Notify);

/// A partition's rounds in flight at once (`Owner::pipe`; the node keeps at most
/// `leader0_node::owned::coordinator::DEPTH` of an owner's appends in flight): a round taken
/// while others are unanswered goes out at once, and the rounds are answered in their order.
pub(crate) const ROUNDS: usize = 3;

type Pending = std::pin::Pin<Box<dyn Future<Output = leader0_client::Result<u64>> + Send>>;

/// A round sent: its batches, what each comes to (`plan`), the log's length it was planned
/// at, and its append's outcome to come (none when it stores nothing).
struct Sent {
    round: Vec<Submit>,
    outcomes: Vec<Outcome>,
    base: u64,
    idem: bool,
    pending: Option<Pending>,
}

/// Each batch's answer of a round planned at `base` whose append landed at `at`.
fn answers(outcomes: Vec<Outcome>, base: u64, at: u64) -> Vec<Stored> {
    (outcomes.into_iter())
        .map(|o| match o {
            Outcome::Refused(code) => Err(code),
            Outcome::Retry(at) => Ok((at, false)),
            // (the owner appended where its length was: `at` is `base`)
            Outcome::Store(planned) => Ok((at + (planned - base), true)),
        })
        .collect()
}

/// A round's batches answered a failure: a timeout, but a batch with an identity whose
/// stream cannot be read is a storage error.
fn timed_out(_: &Submit) -> i16 {
    REQUEST_TIMED_OUT
}

fn storage(s: &Submit) -> i16 {
    match s.identity {
        Some(_) => KAFKA_STORAGE_ERROR,
        None => REQUEST_TIMED_OUT,
    }
}

fn fail(round: Vec<Submit>, code: fn(&Submit) -> i16) {
    for s in round {
        let a = code(&s);
        let _ = s.tx.send(Err(a));
    }
}

/// The queues of a prefix's partitions.
#[derive(Default)]
pub(crate) struct Queues(parking_lot::Mutex<HashMap<String, Arc<Queue>>>);

/// What the index and the log make of one batch of a round.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Outcome {
    /// Refused with this code, stores nothing.
    Refused(i16),
    /// A retry of the batch stored at this offset, stores nothing.
    Retry(u64),
    /// Stored at this offset.
    Store(u64),
}

/// Decides a round's batches in order (model rules `contiguous`, `compare`), each as if it were
/// alone after the ones before it: `base` is the log's length, each batch stored takes the
/// offsets after the stored ones before it, and the index remembers it as stored there. An item
/// is its identity and its number of records.
pub(crate) fn plan(
    index: &mut ProducerIndex,
    base: u64,
    items: &[(Option<Identity>, u64)],
) -> Vec<Outcome> {
    let mut next = base;
    let mut out = Vec::with_capacity(items.len());
    for &(identity, n) in items {
        let at = match identity {
            None => next,
            Some(id) => match index.decide(id) {
                Err(code) => {
                    out.push(Outcome::Refused(code));
                    continue;
                }
                Ok(Decision::Retry(at)) => {
                    out.push(Outcome::Retry(at));
                    continue;
                }
                Ok(Decision::Append) => {
                    index.remember(id, next);
                    next
                }
            },
        };
        next += n;
        out.push(Outcome::Store(at));
    }
    out
}

/// How many of the queue's batches (payload bytes, events) one round takes: a prefix within
/// `ROUND_BYTES` and `ROUND_EVENTS` that are all with an identity or all without, and at
/// least the first.
fn round_len(batches: impl Iterator<Item = (usize, usize, bool)>) -> usize {
    let (mut bytes, mut events, mut k, mut idem) = (0, 0, 0, false);
    for (b, n, i) in batches {
        // (a round is all with an identity or all without: a failure of the producers' history,
        // or of an owner that was replaced, is the first's alone, and a plain batch is tried
        // again once as before)
        if k > 0 && (bytes + b > ROUND_BYTES || events + n > ROUND_EVENTS || i != idem) {
            break;
        }
        (bytes, events, k, idem) = (bytes + b, events + n, k + 1, i);
    }
    k
}

/// A drain task's guard. A round that panics leaves no task draining: the batches left are
/// dropped (answered as a failure) and the next batch starts a task again. A task that ends
/// normally leaves the queue alone: it said `draining = false` under the lock when it saw the
/// queue empty, and a batch queued since then belongs to the task that batch started.
struct Done<'a>(&'a Queue);
impl Drop for Done<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            let mut inner = self.0.0.lock();
            inner.queue.clear();
            inner.draining = false;
        }
    }
}

impl Tenant {
    fn queue(&self, stream: &str) -> Arc<Queue> {
        let mut queues = self.queues.0.lock();
        Arc::clone(queues.entry(stream.to_owned()).or_default())
    }

    /// Queues a batch for `stream`, and returns where its answer will come. It queues before it
    /// returns: callers that call it one after another are queued in that order.
    pub(crate) fn submit(
        self: &Arc<Self>,
        stream: &str,
        events: Vec<(u64, Bytes)>,
        identity: Option<Identity>,
    ) -> oneshot::Receiver<Stored> {
        let (tx, rx) = oneshot::channel();
        let q = self.queue(stream);
        let start = {
            let mut inner = q.0.lock();
            inner.queue.push(Submit {
                events,
                identity,
                tx,
            });
            !std::mem::replace(&mut inner.draining, true)
        };
        // (a drain waiting for a round in flight takes it now)
        q.1.notify_waiters();
        if start {
            let (me, stream) = (Arc::clone(self), stream.to_owned());
            tokio::spawn(async move { me.drain(&stream, &q).await });
        }
        rx
    }

    /// The queue's next round, if a batch is queued; with none and `last`, the drain ends
    /// (`draining` cleared under the lock that a batch queued after it sees).
    fn take_round(q: &Queue, last: bool) -> Option<Vec<Submit>> {
        let mut inner = q.0.lock();
        if inner.queue.is_empty() {
            if last {
                inner.draining = false;
            }
            return None;
        }
        let k = round_len(inner.queue.iter().map(|s| {
            (
                s.events.iter().map(|e| e.1.len()).sum(),
                s.events.len(),
                s.identity.is_some(),
            )
        }));
        Some(inner.queue.drain(..k).collect())
    }

    /// Takes the queue's rounds until it is empty, up to `ROUNDS` of them in flight: each
    /// sent as it is taken, the batches queued while they are in flight the next, and each
    /// answered in its order. A round that fails fails every one after it (their outcomes not
    /// known: the node's pipeline fails them too), its owner dropped and its producers'
    /// history read again, as one round that fails did before.
    async fn drain(self: &Arc<Self>, stream: &str, q: &Queue) {
        let _done = Done(q);
        let mut flying: std::collections::VecDeque<Sent> = Default::default();
        loop {
            let wake = q.1.notified();
            tokio::pin!(wake);
            wake.as_mut().enable();
            if flying.len() < ROUNDS
                && let Some(round) = Self::take_round(q, flying.is_empty())
            {
                match self.send_round(stream, round, !flying.is_empty()).await {
                    Ok(sent) => flying.push_back(sent),
                    Err((round, code)) => fail(round, code),
                }
                continue;
            }
            let room = flying.len() < ROUNDS;
            let Some(front) = flying.front_mut() else {
                return;
            };
            let r = match front.pending.as_mut() {
                None => Ok(front.base),
                Some(p) => tokio::select! {
                    r = p => r,
                    () = &mut wake, if room => continue,
                },
            };
            let s = flying.pop_front().expect("the front");
            match r {
                Ok(at) => {
                    if s.pending.is_some() {
                        self.appended.notify_waiters();
                    }
                    for (b, a) in s.round.into_iter().zip(answers(s.outcomes, s.base, at)) {
                        let _ = b.tx.send(a);
                    }
                }
                Err(e) => {
                    let n = s.round.len();
                    tracing::warn!("kafka: {stream}: {n} batches not acknowledged: {e:#}");
                    if let Some(ix) = self.producers.lock().get(stream) {
                        // (it holds batches that were not stored: the log rebuilds it)
                        if let Ok(mut ix) = ix.try_lock() {
                            *ix = ProducerIndex::default();
                        }
                    }
                    self.evict(stream).await;
                    // (a plain round fenced, alone in flight: once more on a newer epoch, as
                    // before; the rounds after one that fails are not known)
                    let newer = fenced(&e).filter(|_| !s.idem && flying.is_empty());
                    match newer {
                        Some(newer) => {
                            self.epochs.fetch_max(newer + 1, Ordering::Relaxed);
                            self.commit_round(stream, s.round).await;
                        }
                        None => fail(s.round, timed_out),
                    }
                    for later in flying.drain(..) {
                        fail(later.round, timed_out);
                    }
                }
            }
        }
    }

    /// Sends one round (`Owner::pipe`), planned at the owner's next number: past the rounds in
    /// flight, whose batches the producers' index holds already (`behind`); with none in
    /// flight, the index is first read up to the log. The round back, with the code its
    /// batches are answered, if it could not be sent.
    async fn send_round(
        self: &Arc<Self>,
        stream: &str,
        round: Vec<Submit>,
        behind: bool,
    ) -> std::result::Result<Sent, (Vec<Submit>, fn(&Submit) -> i16)> {
        let idem = round.iter().any(|s| s.identity.is_some());
        let claim = match self.owner_for(stream).await {
            Ok(c) => c,
            Err(e) => {
                tracing::warn!("kafka: {stream} not appended: {e:#}");
                return Err((round, storage));
            }
        };
        let index = idem.then(|| {
            (self.producers.lock().entry(stream.to_owned()))
                .or_default()
                .clone()
        });
        let mut index = match &index {
            Some(i) => Some(i.lock().await),
            None => None,
        };
        let mut owner = claim.lock().await;
        if let Some(ix) = index.as_mut()
            && !behind
            && let Err(e) = ix.catch_up(&owner).await
        {
            tracing::warn!("kafka: {stream} producer history: {e:#}");
            drop(owner);
            self.evict(stream).await;
            return Err((round, storage));
        }
        let items: Vec<(Option<Identity>, u64)> = (round.iter())
            .map(|s| (s.identity, s.events.len() as u64))
            .collect();
        let base = owner.len();
        let outcomes = match index.as_mut() {
            Some(ix) => plan(ix, base, &items),
            None => plan(&mut ProducerIndex::default(), base, &items),
        };
        let events: Vec<(u64, &[u8])> = (round.iter().zip(&outcomes))
            .filter(|(_, o)| matches!(o, Outcome::Store(_)))
            .flat_map(|(s, _)| s.events.iter().map(|(t, b)| (*t, &b[..])))
            .collect();
        let pending = match events.is_empty() {
            true => None,
            false => match owner.pipe(&events) {
                Ok(p) => Some(Box::pin(p) as Pending),
                Err(e) => {
                    tracing::warn!("kafka: {stream}: not sent: {e:#}");
                    drop(owner);
                    if let Some(ix) = index.as_mut() {
                        **ix = ProducerIndex::default();
                    }
                    self.evict(stream).await;
                    return Err((round, timed_out));
                }
            },
        };
        if let Some(ix) = index.as_mut() {
            ix.scanned = owner.len();
        }
        Ok(Sent {
            round,
            outcomes,
            base,
            idem,
            pending,
        })
    }

    /// One round: the batches appended as one, each answered. An append that fails is tried
    /// again once on a newer epoch when it was refused as fenced and no batch carries an
    /// identity (a decision on a log another owner wrote to must be taken again, which the
    /// producers' retry does).
    async fn commit_round(self: &Arc<Self>, stream: &str, round: Vec<Submit>) {
        let idem = round.iter().any(|s| s.identity.is_some());
        let mut retried = false;
        loop {
            let answers = self.append_round(stream, &round, idem).await;
            match answers {
                Ok(answers) => {
                    for (s, a) in round.into_iter().zip(answers) {
                        let _ = s.tx.send(a);
                    }
                    return;
                }
                Err((code, newer)) => {
                    if let Some(newer) = newer.filter(|_| !idem && !retried) {
                        self.epochs.fetch_max(newer + 1, Ordering::Relaxed);
                        retried = true;
                        continue;
                    }
                    for s in round {
                        let answer = code(&s);
                        let _ = s.tx.send(Err(answer));
                    }
                    return;
                }
            }
        }
    }

    /// One try of a round's append: each batch's answer, or the code each is answered with (by
    /// whether it carries an identity) and the epoch of the newer owner that fenced it.
    async fn append_round(
        self: &Arc<Self>,
        stream: &str,
        round: &[Submit],
        idem: bool,
    ) -> std::result::Result<Vec<Stored>, (fn(&Submit) -> i16, Option<u64>)> {
        // (as a write that fails is answered when it was one append of its own: a timeout, but
        // a batch with an identity whose stream cannot be read is a storage error)
        let timed_out: fn(&Submit) -> i16 = |_| REQUEST_TIMED_OUT;
        let storage: fn(&Submit) -> i16 = |s| match s.identity {
            Some(_) => KAFKA_STORAGE_ERROR,
            None => REQUEST_TIMED_OUT,
        };
        let claim = match self.owner_for(stream).await {
            Ok(c) => c,
            Err(e) => {
                tracing::warn!("kafka: {stream} not appended: {e:#}");
                return Err((storage, None));
            }
        };
        let index = idem.then(|| {
            (self.producers.lock().entry(stream.to_owned()))
                .or_default()
                .clone()
        });
        let mut index = match &index {
            Some(i) => Some(i.lock().await),
            None => None,
        };
        let mut owner = claim.lock().await;
        if let Some(ix) = index.as_mut()
            && let Err(e) = ix.catch_up(&owner).await
        {
            tracing::warn!("kafka: {stream} producer history: {e:#}");
            drop(owner);
            self.evict(stream).await;
            return Err((storage, None));
        }
        let items: Vec<(Option<Identity>, u64)> = (round.iter())
            .map(|s| (s.identity, s.events.len() as u64))
            .collect();
        let base = owner.len();
        let outcomes = match index.as_mut() {
            Some(ix) => plan(ix, base, &items),
            None => plan(&mut ProducerIndex::default(), base, &items),
        };
        let events: Vec<(u64, &[u8])> = (round.iter().zip(&outcomes))
            .filter(|(_, o)| matches!(o, Outcome::Store(_)))
            .flat_map(|(s, _)| s.events.iter().map(|(t, b)| (*t, &b[..])))
            .collect();
        let at = match events.is_empty() {
            true => base,
            false => match owner.append(&events).await {
                Ok(at) => at,
                Err(e) => {
                    let n: usize = round.len();
                    tracing::warn!("kafka: {stream}: {n} batches not acknowledged: {e:#}");
                    drop(owner);
                    if let Some(ix) = index.as_mut() {
                        // (it holds batches that were not stored: the log rebuilds it)
                        **ix = ProducerIndex::default();
                    }
                    self.evict(stream).await;
                    return Err((timed_out, fenced(&e)));
                }
            },
        };
        if let Some(ix) = index.as_mut() {
            ix.scanned = owner.len();
        }
        drop(owner);
        if !events.is_empty() {
            self.appended.notify_waiters();
        }
        Ok(outcomes
            .into_iter()
            .map(|o| match o {
                Outcome::Refused(code) => Err(code),
                Outcome::Retry(at) => Ok((at, false)),
                // (the owner appended where its length was: `at` is `base`)
                Outcome::Store(planned) => Ok((at + (planned - base), true)),
            })
            .collect())
    }
}

#[cfg(test)]
mod model_commit {
    //! `plan` against a reference that takes each batch alone, as `ProducerIndex::decide` and an
    //! append of it would: a round's outcomes are the ones the batches get one after another
    //! (the log the reference writes is the log the round writes).
    use super::*;
    use proptest::prelude::*;

    /// Review: a drain task that ended normally dropped what a newer task was to take, and
    /// cleared the `draining` of a task that ran.
    #[test]
    fn a_drain_task_that_ends_leaves_the_queue_and_the_flag_to_the_next() {
        let q = Queue::default();
        let (tx, mut rx) = oneshot::channel();
        {
            let mut inner = q.0.lock();
            inner.queue.push(Submit {
                events: vec![],
                identity: None,
                tx,
            });
            inner.draining = true; // (the next task's)
        }
        drop(Done(&q));
        let inner = q.0.lock();
        assert_eq!(inner.queue.len(), 1);
        assert!(inner.draining);
        assert!(rx.try_recv().is_err(), "not answered a failure");
    }

    #[test]
    fn a_drain_task_that_panics_drops_the_queue_and_the_flag() {
        let q = Queue::default();
        let (tx, _rx) = oneshot::channel();
        {
            let mut inner = q.0.lock();
            inner.queue.push(Submit {
                events: vec![],
                identity: None,
                tx,
            });
            inner.draining = true;
        }
        let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _d = Done(&q);
            panic!("a round");
        }));
        assert!(r.is_err());
        let inner = q.0.lock();
        assert!(inner.queue.is_empty());
        assert!(!inner.draining);
    }

    fn rl(v: &[(usize, usize)]) -> usize {
        round_len(v.iter().map(|&(b, n)| (b, n, false)))
    }

    /// Review: a round with one batch with an identity failed the plain batches in it too.
    #[test]
    fn a_round_is_all_with_an_identity_or_all_without() {
        let v = |x: &[bool]| round_len(x.iter().map(|&i| (1, 1, i)));
        assert_eq!(v(&[true, true, false]), 2);
        assert_eq!(v(&[false, false, true, false]), 2);
        assert_eq!(v(&[false, true]), 1);
        assert_eq!(v(&[true, false]), 1);
        assert_eq!(v(&[true]), 1);
    }

    #[test]
    fn a_round_is_cut_exactly_at_its_limits() {
        assert_eq!(ROUND_BYTES, 5 * 1024 * 1024);
        assert_eq!(rl(&[]), 0);
        // the first batch is taken whole, however large
        assert_eq!(rl(&[(ROUND_BYTES * 2, ROUND_EVENTS * 2)]), 1);
        assert_eq!(rl(&[(ROUND_BYTES * 2, 1), (1, 1)]), 1);
        // bytes: the last that fits, one past it
        let half = ROUND_BYTES / 2;
        assert_eq!(rl(&[(half, 1), (half, 1), (1, 1)]), 2);
        assert_eq!(rl(&[(half, 1), (half + 1, 1)]), 1);
        assert_eq!(rl(&[(half + 1, 1), (half + 1, 1)]), 1);
        assert_eq!(rl(&[(half, 1), (half, 1), (0, 1)]), 3);
        // events: the last that fits, one past it
        let h = ROUND_EVENTS / 2;
        assert_eq!(rl(&[(1, h), (1, h), (1, 1)]), 2);
        assert_eq!(rl(&[(1, h), (1, h + 1)]), 1);
        assert_eq!(rl(&[(1, h + 1), (1, h + 1)]), 1);
        // sums, not differences or products
        assert_eq!(rl(&[(3, 3), (ROUND_BYTES - 2, 3)]), 1);
        assert_eq!(rl(&[(3, 3), (ROUND_BYTES - 3, 3)]), 2);
        assert_eq!(rl(&[(3, 3), (3, ROUND_EVENTS - 2)]), 1);
        assert_eq!(rl(&[(3, 3), (3, ROUND_EVENTS - 3)]), 2);
    }

    fn id(producer: i64, seq: i32, count: i32, value: u8) -> Identity {
        Identity {
            id: producer,
            epoch: 0,
            seq,
            count,
            digest: [value; 32],
        }
    }

    /// A batch sent: (producer, sequence, records, bytes) or a producer-less one (records).
    #[derive(Clone, Debug)]
    enum Send {
        Idempotent(i64, i32, u8, u8),
        Plain(u8),
    }

    fn send() -> impl Strategy<Value = Send> {
        prop_oneof![
            4 => (0i64..2, 0i32..10, 1u8..3, 0u8..2).prop_map(|(p, s, n, v)| Send::Idempotent(p, s, n, v)),
            1 => (1u8..3).prop_map(Send::Plain),
        ]
    }

    fn item(s: &Send) -> (Option<Identity>, u64) {
        match *s {
            Send::Idempotent(p, seq, n, v) => (Some(id(p, seq, i32::from(n), v)), u64::from(n)),
            Send::Plain(n) => (None, u64::from(n)),
        }
    }

    proptest! {
        /// Why: a round that took several batches must answer each as if it had been the only
        /// one in flight after the ones before it: the same offsets, the same retries and
        /// refusals, the same log (OnceInOrder per producer, the offsets dense), however the
        /// batches fall into rounds, and after the index is dropped (a failed append) and
        /// rebuilt from the log.
        #[test]
        fn a_round_answers_as_each_batch_alone(
            sends in proptest::collection::vec(send(), 1..24),
            cuts in proptest::collection::vec(1usize..5, 1..24),
            forget in proptest::collection::vec(any::<bool>(), 1..24),
        ) {
            // the reference: one batch at a time
            let mut solo = ProducerIndex::default();
            let mut solo_log: Vec<(Option<Identity>, u64)> = vec![];
            let mut want = vec![];
            for s in &sends {
                let (identity, n) = item(s);
                let at = solo_log.iter().map(|l| l.1).sum::<u64>();
                let o = plan(&mut solo, at, &[(identity, n)])[0];
                if matches!(o, Outcome::Store(_)) {
                    solo_log.push((identity, n));
                }
                want.push(o);
            }
            // the rounds: the same batches, in groups, the index dropped between some of them
            let mut index = ProducerIndex::default();
            let mut log: Vec<(Option<Identity>, u64)> = vec![];
            let mut got = vec![];
            let mut rest = &sends[..];
            let mut k = 0;
            while !rest.is_empty() {
                let take = cuts[k % cuts.len()].min(rest.len());
                let (round, tail) = rest.split_at(take);
                rest = tail;
                if forget[k % forget.len()] {
                    // (rebuilt from the log, as `catch_up` does)
                    index = ProducerIndex::default();
                    let mut at = 0;
                    for (identity, n) in &log {
                        if let Some(id) = identity {
                            index.remember(*id, at);
                        }
                        at += n;
                    }
                }
                k += 1;
                let items: Vec<_> = round.iter().map(item).collect();
                let base = log.iter().map(|l| l.1).sum::<u64>();
                let outcomes = plan(&mut index, base, &items);
                for (it, o) in items.iter().zip(&outcomes) {
                    if matches!(o, Outcome::Store(_)) {
                        log.push(*it);
                    }
                }
                got.extend(outcomes);
            }
            prop_assert_eq!(&got, &want);
            prop_assert_eq!(&log, &solo_log);
            // the offsets stored are dense: each at the end of the one before
            let mut next = 0;
            for o in &got {
                if let Outcome::Store(at) = o {
                    prop_assert_eq!(*at, next);
                    let n = log.iter().map(|l| l.1).scan(0, |s, n| { let a = *s; *s += n; Some((a, n)) })
                        .find(|(a, _)| a == at).map(|x| x.1).unwrap();
                    next += n;
                }
            }
        }
    }
}
