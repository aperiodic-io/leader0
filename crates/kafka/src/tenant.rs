//! A prefix's state: its topics, its committed offsets,
//! its groups and producers, and the owners of its partitions' streams.
//!
//! The topic catalog (`{prefix}kafka/__metadata`), the committed offsets
//! (`{prefix}kafka/__consumer_offsets`) and the producer ids (`{prefix}kafka/__producer_ids`)
//! are owned streams beside the partitions, read back in bounded chunks by the prefix's first
//! request after a start (`hydrate`). This listener is the streams' one writer: two listeners on
//! one prefix fence each other's owners at every append, and neither sees the other's catalog
//! or groups (docs/KAFKA-COMPATIBILITY.md, "Operating limits").
use crate::batch::decode_envelope;
use crate::codec::TOPIC_ALREADY_EXISTS;
use crate::group::Group;
use crate::producer::ProducerIndex;
use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use leader0_client::owned::Owner;
use leader0_wire::client::MeshClient;
use leader0_wire::proto::Refused as OwnerRefused;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::UNIX_EPOCH;
use tokio::sync::{Mutex, Notify};

/// The most one replay read asks for.
pub const REPLAY_CHUNK: u32 = 8 << 20;

/// A catalog entry: a topic and its partitions (`0`: a delete's tombstone, which this listener
/// never writes and reads as one).
#[derive(Serialize, Deserialize)]
pub(crate) struct TopicMetaEntry {
    pub topic: String,
    pub partitions: i32,
}

/// A committed offset, as stored.
#[derive(Serialize, Deserialize)]
pub(crate) struct OffsetCommitEntry {
    pub group: String,
    pub topic: String,
    pub partition: i32,
    #[serde(flatten)]
    pub position: Position,
}

/// A committed position. Version 2 keeps the commit's metadata and leader epoch beside the
/// offset; an entry of no version is the offset alone.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Position {
    pub offset: i64,
    #[serde(default)]
    pub version: Option<u8>,
    #[serde(default)]
    pub leader_epoch: Option<i32>,
    #[serde(default)]
    pub metadata: Option<String>,
}

/// The owners this listener holds of a prefix's streams, at most `limit`: past it the one used
/// longest ago that no request holds is put out (its claim is taken over again on its next use).
pub(crate) struct Owners {
    pub(crate) map: HashMap<String, (Arc<Mutex<Owner>>, u64)>,
    uses: u64,
    limit: usize,
}

impl Owners {
    fn get(&mut self, stream: &str) -> Option<Arc<Mutex<Owner>>> {
        self.uses += 1;
        let (o, used) = self.map.get_mut(stream)?;
        *used = self.uses;
        Some(Arc::clone(o))
    }

    /// Puts out idle owners (no request holds their `Arc`) until there is room for one more,
    /// the one used longest ago first: the streams put out. Busy ones stay, past the limit.
    fn make_room(&mut self) -> Vec<String> {
        let mut out = vec![];
        while self.map.len() >= self.limit {
            let idle = (self.map.iter()).filter(|(_, (o, _))| Arc::strong_count(o) == 1);
            let Some(oldest) = idle
                .min_by_key(|(_, (_, used))| *used)
                .map(|(k, _)| k.clone())
            else {
                break;
            };
            self.map.remove(&oldest);
            out.push(oldest);
        }
        out
    }
}

pub struct Tenant {
    mc: Arc<MeshClient>,
    pub(crate) prefix: String,
    pub(crate) epochs: Arc<AtomicU64>,
    pub(crate) groups: parking_lot::Mutex<HashMap<String, Arc<Mutex<Group>>>>,
    pub(crate) producers: parking_lot::Mutex<HashMap<String, Arc<Mutex<ProducerIndex>>>>,
    pub(crate) owners: Mutex<Owners>,
    /// The batches queued for each partition's next append (`commit`).
    pub(crate) queues: crate::commit::Queues,
    /// Told on each append to any of the prefix's partitions: a Fetch waiting for records.
    pub(crate) appended: Notify,
    pub(crate) topics: parking_lot::RwLock<BTreeMap<String, i32>>,
    pub(crate) offsets: parking_lot::RwLock<BTreeMap<(String, String, i32), Position>>,
    hydrated: Mutex<bool>,
}

/// The epoch an owner refused as `Fenced` names, if that is the refusal.
pub(crate) fn fenced(e: &leader0_client::Error) -> Option<u64> {
    match e.downcast_ref::<OwnerRefused>() {
        Some(OwnerRefused::Fenced(newer)) => Some(*newer),
        _ => None,
    }
}

/// Whether the node refused the append as `Malformed`: a batch the cell will not take, which
/// for a batch the listener itself decoded is one over the cell's size limit (the door answers
/// it `MESSAGE_TOO_LARGE`, not a timeout a client retries).
pub(crate) fn malformed(e: &leader0_client::Error) -> bool {
    matches!(
        e.downcast_ref::<OwnerRefused>(),
        Some(OwnerRefused::Malformed)
    )
}

pub(crate) fn now_us() -> u64 {
    crate::clock::system_now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_micros() as u64)
}

impl Tenant {
    /// The state of `prefix`, its owners taken at the epochs `epochs` gives (the wall clock in
    /// ns at the listener's start, and up), at most `open_streams` of them idle.
    pub fn new(mc: Arc<MeshClient>, prefix: String, epochs: Arc<AtomicU64>, open: usize) -> Self {
        let owners = Owners {
            map: HashMap::new(),
            uses: 0,
            limit: open.max(1),
        };
        Self {
            mc,
            prefix,
            epochs,
            groups: Default::default(),
            producers: Default::default(),
            owners: Mutex::new(owners),
            queues: Default::default(),
            appended: Notify::new(),
            topics: Default::default(),
            offsets: Default::default(),
            hydrated: Mutex::new(false),
        }
    }

    pub(crate) fn meta_stream(&self) -> String {
        format!("{}kafka/__metadata", self.prefix)
    }

    pub(crate) fn offsets_stream(&self) -> String {
        format!("{}kafka/__consumer_offsets", self.prefix)
    }

    pub fn part_stream(&self, topic: &str, partition: i32) -> String {
        format!("{}kafka/{topic}/{partition}", self.prefix)
    }

    pub fn partition_exists(&self, topic: &str, partition: i32) -> bool {
        let topics = self.topics.read();
        topics
            .get(topic)
            .is_some_and(|&n| (0..n).contains(&partition))
    }

    /// Takes `stream` over at the next epoch, and once more past the epoch a refusal names (a
    /// wall clock that stepped back across a restart).
    async fn takeover(&self, stream: &str) -> Result<Owner> {
        let ep = self.epochs.fetch_add(1, Ordering::Relaxed);
        match Owner::takeover(Arc::clone(&self.mc), stream, ep).await {
            Ok(o) => Ok(o),
            Err(e) => match fenced(&e) {
                Some(newer) => {
                    self.epochs.fetch_max(newer + 2, Ordering::Relaxed);
                    Ok(Owner::takeover(Arc::clone(&self.mc), stream, newer + 1).await?)
                }
                None => Err(e.into()),
            },
        }
    }

    /// Claims each partition of a topic just created. A stream no owner has held needs every one
    /// of its nodes' promises (crates/models/src/owned_writer.rs, rule `fence_set`: nothing says
    /// no plain writer's batch is on one node alone); claimed now, while the topic's creator
    /// reaches every node, a produce later needs a majority. A partition not claimed now (a
    /// node down) is claimed at its first produce, which then needs every node.
    /// The first that fails ends the claims: a new topic's streams hold nothing, so a failure
    /// is almost always one the next would share (a node down), each waiting out its peers'
    /// timeouts under the owners' lock. One of a partition alone (a plain writer's batch put
    /// under the listener's prefix) leaves the partitions after it to their first request too.
    async fn claim_partitions(&self, topic: &str, partitions: i32) {
        for p in 0..partitions {
            // (one not claimed now is claimed at its first request, which says why it fails)
            if self.owner_for(&self.part_stream(topic, p)).await.is_err() {
                return;
            }
        }
    }

    /// A live (not poisoned) owner of `stream`, taken over if this listener holds none.
    pub(crate) async fn owner_for(&self, stream: &str) -> Result<Arc<Mutex<Owner>>> {
        // Limitation: one lock over the prefix's owners while one is taken over (a partition's
        // first request after a start); a slot a stream if many partitions start slowly
        let mut owners = self.owners.lock().await;
        if let Some(o) = owners.get(stream) {
            // (one in use is not poisoned yet; if its append fails, `append` drops it)
            let poisoned = o.try_lock().is_ok_and(|g| g.is_poisoned());
            if !poisoned {
                return Ok(o);
            }
        }
        for old in owners.make_room() {
            self.producers.lock().remove(&old);
        }
        let o = Arc::new(Mutex::new(self.takeover(stream).await?));
        let used = owners.uses;
        owners
            .map
            .insert(stream.to_string(), (Arc::clone(&o), used));
        Ok(o)
    }

    pub(crate) async fn evict(&self, stream: &str) {
        self.owners.lock().await.map.remove(stream);
    }

    /// Appends `events` to `stream`: on any failure the owner is dropped, so that the next
    /// request takes the stream over again, and a `Fenced` refusal is retried once at a newer
    /// epoch (another owner took it: what it appended stays, and this appends after it).
    pub(crate) async fn append(&self, stream: &str, events: &[(u64, &[u8])]) -> Result<u64> {
        let mut retried = false;
        loop {
            let o = self.owner_for(stream).await?;
            let res = o.lock().await.append(events).await;
            match res {
                Ok(seq) => {
                    self.appended.notify_waiters();
                    return Ok(seq);
                }
                Err(e) => {
                    self.evict(stream).await;
                    match fenced(&e) {
                        Some(newer) if !retried => {
                            self.epochs.fetch_max(newer + 1, Ordering::Relaxed);
                            retried = true;
                        }
                        _ => return Err(e.into()),
                    }
                }
            }
        }
    }

    /// Reads `stream` from `from`: a node restarted under this listener can lose the owner's
    /// claim, so a read told to claim again takes the stream over under the same lock and reads
    /// again (a read can be repeated).
    pub(crate) async fn read(
        &self,
        stream: &str,
        owner: &mut Owner,
        from: u64,
        limit: u32,
    ) -> Result<Vec<(u64, Bytes)>> {
        // (a pooled socket may see the node's restart before the node can say to claim again:
        // the read is tried once more on the same claim)
        let result = match owner.read(from, limit).await {
            Err(e) if !e.reclaim() => owner.read(from, limit).await,
            result => result,
        };
        match result {
            Err(e) if e.reclaim() => {
                *owner = self.takeover(stream).await?;
                Ok(owner.read(from, limit).await?)
            }
            result => Ok(result?),
        }
    }

    /// Reads `stream` from its start to its end, in chunks, into `apply`.
    pub(crate) async fn replay(
        &self,
        stream: &str,
        mut apply: impl FnMut(u64, Bytes) -> Result<()>,
    ) -> Result<()> {
        let o = self.owner_for(stream).await?;
        let mut o = o.lock().await;
        let mut next = 0;
        while next < o.len() {
            let chunk = self.read(stream, &mut o, next, REPLAY_CHUNK).await?;
            ensure!(!chunk.is_empty(), "{stream} ended at {next}");
            for (seq, data) in chunk {
                ensure!(seq == next, "{stream} history gap at {next}");
                apply(seq, data)?;
                next += 1;
            }
        }
        Ok(())
    }

    /// Reads the prefix's topics and committed offsets back, once, failing loudly on an entry
    /// that does not parse.
    pub(crate) async fn hydrate(&self) -> Result<()> {
        let mut done = self.hydrated.lock().await;
        if *done {
            return Ok(());
        }
        let (meta, offs) = (self.meta_stream(), self.offsets_stream());
        let mut topics = BTreeMap::new();
        self.replay(&meta, |seq, payload| {
            let e: TopicMetaEntry = serde_json::from_slice(&payload)
                .with_context(|| format!("{meta}: entry {seq} does not parse"))?;
            match e.partitions {
                0 => topics.remove(&e.topic),
                n => topics.insert(e.topic, n),
            };
            Ok(())
        })
        .await?;
        let mut offsets = BTreeMap::new();
        self.replay(&offs, |seq, payload| {
            let e: OffsetCommitEntry = serde_json::from_slice(&payload)
                .with_context(|| format!("{offs}: entry {seq} does not parse"))?;
            ensure!(
                matches!(e.position.version, None | Some(2)),
                "{offs}: entry {seq} is of version {:?}, which this listener does not read",
                e.position.version
            );
            offsets.insert((e.group, e.topic, e.partition), e.position);
            Ok(())
        })
        .await?;
        *self.topics.write() = topics;
        *self.offsets.write() = offsets;
        *done = true;
        Ok(())
    }

    /// Creates `topic` in the catalog, holding the catalog's owner across the check, the append
    /// and the change in memory, so that two requests cannot both create one name. `Ok(code)`:
    /// the topic's answer.
    pub(crate) async fn set_topic(&self, topic: &str, partitions: i32) -> Result<i16> {
        let stream = self.meta_stream();
        let entry = TopicMetaEntry {
            topic: topic.to_string(),
            partitions,
        };
        let entry = serde_json::to_vec(&entry)?;
        let mut retried = false;
        loop {
            let o = self.owner_for(&stream).await?;
            let mut o = o.lock().await;
            if self.topics.read().contains_key(topic) {
                return Ok(TOPIC_ALREADY_EXISTS);
            }
            match o.append(&[(now_us(), &entry)]).await {
                Ok(_) => {
                    self.topics.write().insert(topic.to_string(), partitions);
                    drop(o);
                    self.claim_partitions(topic, partitions).await;
                    return Ok(0);
                }
                Err(e) => {
                    drop(o);
                    self.evict(&stream).await;
                    match fenced(&e) {
                        Some(newer) if !retried => {
                            self.epochs.fetch_max(newer + 1, Ordering::Relaxed);
                            retried = true;
                        }
                        _ => return Err(e.into()),
                    }
                }
            }
        }
    }

    /// Commits `entries` in one append, then into memory.
    pub(crate) async fn commit(&self, entries: &[OffsetCommitEntry]) -> Result<()> {
        let rows: Vec<Vec<u8>> = entries
            .iter()
            .map(serde_json::to_vec)
            .collect::<Result<_, _>>()?;
        let events: Vec<(u64, &[u8])> = rows.iter().map(|r| (now_us(), &r[..])).collect();
        self.append(&self.offsets_stream(), &events).await?;
        let mut map = self.offsets.write();
        for e in entries {
            let key = (e.group.clone(), e.topic.clone(), e.partition);
            map.insert(key, e.position.clone());
        }
        Ok(())
    }

    /// The first record of `stream` at or after `target_ms`: its offset and timestamp, and the
    /// bytes the scan read. A scan from offset 0 under the partition's lock
    /// (docs/KAFKA-COMPATIBILITY.md).
    pub(crate) async fn offset_for_timestamp(
        &self,
        stream: &str,
        target_ms: i64,
    ) -> Result<(Option<(i64, i64)>, u64)> {
        let o = self.owner_for(stream).await?;
        let mut o = o.lock().await;
        let (mut seq, end, mut read) = (0u64, o.len(), 0u64);
        while seq < end {
            let rows = self.read(stream, &mut o, seq, 1 << 20).await?;
            ensure!(!rows.is_empty(), "{stream} ended at {seq} of {end}");
            read += rows.iter().map(|(_, p)| p.len() as u64).sum::<u64>();
            for (s, payload) in &rows {
                let r = decode_envelope(payload)?;
                if r.timestamp_ms >= target_ms {
                    return Ok((Some((*s as i64, r.timestamp_ms)), read));
                }
            }
            seq = rows.last().map_or(end, |r| r.0 + 1);
        }
        Ok((None, read))
    }
}
