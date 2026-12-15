//! Idempotent producers (from darkfiber#954, almostintuitive). A nontransactional producer id
//! is a position in a tenant's append-only allocation log (`{prefix}kafka/__producer_ids`), at
//! epoch zero alone. The first event of an idempotent batch carries its identity in the same
//! owned append (`batch::mark`), so a retry is told apart from a new batch after a restart by
//! reading the partition's log back (`ProducerIndex::catch_up`).
//!
//! The rules are the `KafkaProducer` model's (crates/models/src/kafka.rs): `replay` (a claim
//! reads every identity its log holds before it decides), `contiguous` (a batch is stored only
//! at the sequence number after the last one stored) and `compare` (a retry is the same batch
//! byte for byte, or refused). `model_producer` checks this index against that reference.
use crate::admit::{Admission, Refused};
use crate::batch;
use crate::codec::*;
use crate::tenant::Tenant;
use crate::tenant::now_us;
use anyhow::{Result, ensure};
use leader0_client::owned::Owner;
use std::collections::{HashMap, VecDeque};

/// A batch's producer identity: id, epoch, base sequence, record count and its SHA-256.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Identity {
    pub id: i64,
    pub epoch: i16,
    pub seq: i32,
    pub count: i32,
    pub digest: [u8; 32],
}

/// How many batches of a producer a partition remembers: as many as a Kafka client has in
/// flight on a connection (`max.in.flight.requests.per.connection`, at most 5 with idempotence).
pub const WINDOW: usize = 5;

/// What one partition's claim knows of its producers: the last `WINDOW` batches of each, and
/// where each was stored. Kept for one claim (`epoch`): another claim may have adopted a tail
/// this one never saw, so it is read again from the log (`catch_up`).
#[derive(Default)]
pub struct ProducerIndex {
    pub(crate) epoch: u64,
    pub(crate) scanned: u64,
    recent: HashMap<i64, VecDeque<(Identity, u64)>>,
}

/// What a batch comes to: stored at the next offset, or a retry of the one stored at `at`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Decision {
    Append,
    Retry(u64),
}

impl ProducerIndex {
    /// Remembers `batch`, stored at offset `at`.
    pub fn remember(&mut self, batch: Identity, at: u64) {
        let q = self.recent.entry(batch.id).or_default();
        if q.len() == WINDOW {
            q.pop_front();
        }
        q.push_back((batch, at));
    }

    /// Takes the events of the log read from `scanned` on (model rule `replay`), refusing a
    /// gap or an event that does not read.
    pub fn scan<'a>(&mut self, rows: impl IntoIterator<Item = (u64, &'a [u8])>) -> Result<()> {
        for (at, payload) in rows {
            ensure!(
                at == self.scanned,
                "producer history gap at {}",
                self.scanned
            );
            if let Some(batch) = batch::identity(payload)?.0 {
                self.remember(batch, at);
            }
            self.scanned += 1;
        }
        Ok(())
    }

    /// Reads what `owner`'s log holds past what this index scanned, in bounded chunks: once a
    /// claim, then only what this claim appended. A claim of another epoch starts over.
    async fn catch_up(&mut self, owner: &Owner) -> Result<()> {
        if self.epoch != owner.epoch() {
            *self = Self {
                epoch: owner.epoch(),
                ..Default::default()
            };
        }
        while self.scanned < owner.len() {
            let rows = owner.read(self.scanned, 1 << 20).await?;
            ensure!(!rows.is_empty(), "producer history unavailable");
            self.scan(rows.iter().map(|(at, b)| (*at, &b[..])))?;
        }
        Ok(())
    }

    /// What `batch` comes to (model rules `contiguous` and `compare`): a retry of a batch this
    /// index holds at its sequence number if it is the same bytes, refused if not; stored if its
    /// sequence number follows the producer's last (from 0, wrapping at 2^31); refused if not.
    pub fn decide(&self, batch: Identity) -> Result<Decision, i16> {
        let q = self.recent.get(&batch.id);
        if let Some((old, at)) = q.and_then(|q| q.iter().find(|(b, _)| b.seq == batch.seq)) {
            return match *old == batch {
                true => Ok(Decision::Retry(*at)),
                false => Err(OUT_OF_ORDER_SEQUENCE_NUMBER),
            };
        }
        let next = q
            .and_then(|q| q.back())
            .map_or(0, |(b, _)| b.seq.wrapping_add(b.count) & i32::MAX);
        match batch.seq == next {
            true => Ok(Decision::Append),
            false => Err(OUT_OF_ORDER_SEQUENCE_NUMBER),
        }
    }
}

impl Tenant {
    pub(crate) fn producer_ids(&self) -> String {
        format!("{}kafka/__producer_ids", self.prefix)
    }

    /// `InitProducerId` (v0 to v2): a new id for a producer that is not transactional.
    pub(crate) async fn init_producer<A: Admission>(
        &self,
        r: &mut Rd<'_>,
        w: &mut Wr,
        admit: &A,
        grant: &crate::Granted<A>,
    ) -> Result<()> {
        let txn = r.nstring()?;
        r.i32()?;
        r.tags()?;
        ensure!(r.buf.is_empty(), "trailing producer fields");
        let (code, id) = if txn.is_some() {
            (UNSUPPORTED_VERSION, -1)
        } else if !grant.write {
            (TOPIC_AUTHORIZATION_FAILED, -1)
        } else {
            let stream = self.producer_ids();
            match admit.admit(&grant.tenant, &stream, 3).await {
                Err(Refused::Quota(_)) => (POLICY_VIOLATION, -1),
                Err(Refused::Rate) => (REQUEST_TIMED_OUT, -1),
                Ok(()) => match self.append(&stream, &[(now_us(), b"pid")]).await {
                    Ok(id) => (0, id as i64),
                    Err(_) => (KAFKA_STORAGE_ERROR, -1),
                },
            }
        };
        w.i32(0);
        w.err(code);
        w.i64(id);
        w.i16(if code == 0 { 0 } else { -1 });
        w.tags();
        Ok(())
    }

    /// Stores an idempotent batch's `events` in `stream`, or answers where a retry of it was
    /// stored: (its first offset, whether this call stored it). The claim is held across the
    /// replay, the decision and the append: a write never goes to a new owner without the
    /// decision taken again on its log.
    pub(crate) async fn idempotent_append(
        &self,
        stream: &str,
        batch: Identity,
        events: &[(u64, &[u8])],
    ) -> Result<(u64, bool), i16> {
        if batch.epoch != 0 {
            return Err(INVALID_PRODUCER_EPOCH);
        }
        let ids = self.owner_for(&self.producer_ids()).await;
        let ids = ids.map_err(|_| KAFKA_STORAGE_ERROR)?;
        if batch.id as u64 >= ids.lock().await.len() {
            return Err(UNKNOWN_PRODUCER_ID);
        }
        let claim = self.owner_for(stream).await;
        let claim = claim.map_err(|_| KAFKA_STORAGE_ERROR)?;
        let index = (self.producers.lock().entry(stream.to_owned()))
            .or_default()
            .clone();
        let mut index = index.lock().await;
        let mut owner = claim.lock().await;
        if let Err(e) = index.catch_up(&owner).await {
            tracing::warn!("kafka: {stream} producer history: {e:#}");
            drop(owner);
            self.evict(stream).await;
            return Err(KAFKA_STORAGE_ERROR);
        }
        if let Decision::Retry(at) = index.decide(batch)? {
            return Ok((at, false));
        }
        match owner.append(events).await {
            Ok(at) => {
                index.remember(batch, at);
                index.scanned = owner.len();
                self.appended.notify_waiters();
                Ok((at, true))
            }
            Err(e) => {
                tracing::warn!("kafka: {stream} idempotent append: {e:#}");
                drop(owner);
                self.evict(stream).await;
                Err(REQUEST_TIMED_OUT)
            }
        }
    }
}

#[cfg(test)]
mod model_producer {
    //! The index against the `KafkaProducer` model's reference (crates/models/src/kafka.rs,
    //! `Producer` with every rule on): one partition's log of (sequence, payload), a cache that
    //! a crash or a new claim forgets and the log rebuilds, and retries of any batch at any time.
    use super::*;
    use bytes::Bytes;
    use proptest::prelude::*;

    fn id(seq: i32, value: u8) -> Identity {
        Identity {
            id: 7,
            epoch: 0,
            seq,
            count: 1,
            digest: [value; 32],
        }
    }

    #[derive(Clone, Debug)]
    enum Step {
        /// A batch at sequence `seq` of payload `value` (a retry, a conflict, a gap or the next).
        Send(i32, u8),
        /// The claim is lost (a crash, an eviction, a takeover): the index is rebuilt from the log.
        Forget,
    }

    fn step() -> impl Strategy<Value = Step> {
        prop_oneof![
            4 => (0i32..8, 0u8..2).prop_map(|(s, v)| Step::Send(s, v)),
            1 => Just(Step::Forget),
        ]
    }

    proptest! {
        /// Why: Kafka's idempotent producer retries a batch whose answer it lost, across this
        /// listener's restart too, and must get the offset it was stored at, never a second copy
        /// (OnceInOrder); a batch under a stored sequence with other bytes is a conflict, never
        /// answered as the stored one (SameBytes); a batch past the next sequence is a gap.
        /// The reference stores (seq, value) at offset seq; the index must decide the same,
        /// including after it is rebuilt from the log (`scan`).
        #[test]
        fn the_index_decides_as_the_reference(steps in proptest::collection::vec(step(), 1..40)) {
            let mut log: Vec<Bytes> = vec![];
            let mut reference: Vec<(i32, u8)> = vec![];
            let mut index = ProducerIndex::default();
            for s in steps {
                match s {
                    Step::Forget => {
                        index = ProducerIndex::default();
                        index.scan(log.iter().enumerate().map(|(i, b)| (i as u64, &b[..]))).unwrap();
                        prop_assert_eq!(index.scanned, log.len() as u64);
                    }
                    Step::Send(seq, value) => {
                        let at = seq as usize;
                        let want = match reference.get(at) {
                            // (outside the window of 5 the index no longer knows a batch: the
                            // reference's window is the index's)
                            Some(_) if reference.len() - at > WINDOW => None,
                            Some(&(_, v)) if v == value => Some(Ok(Decision::Retry(at as u64))),
                            Some(_) => Some(Err(OUT_OF_ORDER_SEQUENCE_NUMBER)),
                            None if at == reference.len() => Some(Ok(Decision::Append)),
                            None => Some(Err(OUT_OF_ORDER_SEQUENCE_NUMBER)),
                        };
                        let got = index.decide(id(seq, value));
                        if let Some(want) = want {
                            prop_assert_eq!(got, want);
                        } else {
                            // past the window: refused, never stored again
                            prop_assert_eq!(got, Err(OUT_OF_ORDER_SEQUENCE_NUMBER));
                        }
                        if got == Ok(Decision::Append) {
                            let rec = crate::batch::KafkaRecord {
                                offset: 0, timestamp_ms: 0, key: None,
                                value: Some(Bytes::from(vec![value])), headers: vec![],
                            };
                            log.push(batch::mark(&batch::encode_envelope(&rec), id(seq, value)));
                            index.remember(id(seq, value), (log.len() - 1) as u64);
                            index.scanned = log.len() as u64;
                            reference.push((seq, value));
                        }
                        // OnceInOrder: the log's batches are 0, 1, 2, ... once each
                        prop_assert!(reference.iter().enumerate().all(|(i, (s, _))| i == *s as usize));
                    }
                }
            }
        }
    }

    /// Why: a sequence number wraps at 2^31 (Kafka's), so a producer past i32::MAX goes on at 0
    /// and is not refused as a gap; a gap or a damaged log is refused, never read past.
    #[test]
    fn sequences_wrap_and_a_broken_history_is_refused() {
        let mut index = ProducerIndex::default();
        let last = Identity {
            seq: i32::MAX - 1,
            count: 2,
            ..id(0, 0)
        };
        index.remember(last, 9);
        assert_eq!(index.decide(id(0, 1)), Ok(Decision::Append));
        assert_eq!(index.decide(id(1, 1)), Err(OUT_OF_ORDER_SEQUENCE_NUMBER));
        let mut index = ProducerIndex::default();
        assert!(index.scan([(1, &b"\x01"[..])]).is_err(), "a gap");
        assert!(index.scan([(0, &b"\x09"[..])]).is_err(), "no envelope");
        assert_eq!(index.scanned, 0);
    }
}
