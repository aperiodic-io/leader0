//! Session packs (docs/ARCHITECTURE.md, "Session packs"; spec/packs/Packs.tla).
//!
//! A writer log of a `pack` class leaves the nodes' disks for an object store once all of it
//! is past the class's age limit: one object for the whole log, named by what it holds
//! (`<prefix>/<stream>/<writer>/<epoch>/<k>`: the log to sequence `k`). The batches of a log
//! are the same bytes on every node, so any node may write the object and the first PUT of a
//! name wins. The model's rules, and the function that keeps each:
//!
//!   Confirm  `Packs::put`, `Packs::seen`: a node records a log as packed only after it has
//!            seen the object in the store, never on a PUT it only sent
//!   Reads    `Packs::seen`: to see an object is to fetch and decode it, the node's own PUT
//!            too: a name in the store may hold nothing that reads
//!   Whole    `Packs::put_log`: an object holds the log without a gap, to `k`
//!   Floor    `Packs::read`: nothing of an object is served to a reader of a deleted log;
//!            `Packs::remove`: a node that learns of a delete removes the log's objects
//!   Recheck  `Packs::finish_log`: a packer that finds the log deleted after its PUT removes
//!            what it put
//!   Sure     `Packs::finish_log`, `Store::set_packed`: and only then: a pointer that did
//!            not take is an error, never a delete
//!   Ask      `Packs::epochs`, for `Node::delete_stream`: a delete's floor goes above the
//!            writers the store lists, and there is no delete while it does not list
//!   Listed   `Packs::adopt`: a node takes another's pack as its own only by an object it
//!            saw listed (and read: Reads), to that object's `k`
//!
//! A writer log of a plain class (not extents) is packed in ranges (#28;
//! crates/models/src/pack_ranges.rs): its writer goes on, so its log is never all past the
//! age limit at once. Each pass packs what of it is past the limit, from where the node's
//! last range ended, in an object of its own named by the range's end, as above:
//!
//!   From     `Packs::put_range`: a range starts at the node's pointer, never past it
//!   Lookup   `Packs::covering`: a read takes the object that holds its sequence, not the
//!            pointer's
//!   Floor, Recheck, Restart: as for a whole log (`Packs::remove`, `Packs::put_seen`,
//!            `Node::open`): a delete removes every range of the log
//!
//! Every call to the store has a deadline (`PacksConfig::timeout_ms`) and none is made on the
//! append path: the retention pass packs, a cold read fetches.
// ponytail: no cache: a cold read fetches and decompresses its pack every time (a reader
// that takes a pack in several reads fetches it for each). A small cache of decoded packs
// by name if cold reads are common.

use crate::obj::{self, Bucket};
use crate::proto::{Batch, LogId};
use crate::store::Store;
use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use object_store::path::Path;
use object_store::{ObjectStore, PutMode};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Duration;

/// Where packs go (`NodeConfig::packs`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PacksConfig {
    /// `s3://bucket/prefix`, or `file:///dir` for a mounted filesystem
    /// (`object_store::parse_url_opts`).
    pub url: String,
    /// The store's options by `object_store`'s names (`aws_endpoint`, `aws_region`,
    /// `aws_access_key_id`, `allow_http`...), over the `AWS_*` variables of the environment.
    #[serde(default)]
    pub options: BTreeMap<String, String>,
    /// What one call to the store may take, its retries included.
    #[serde(default = "timeout_ms")]
    pub timeout_ms: u64,
    /// The largest pack, in bytes before compression (the log's batches as stored and a few
    /// bytes each); a larger log stays on disk
    /// (`precog_packs_too_large_total`). Also what a reader allocates for a pack at most.
    #[serde(default = "max_pack_bytes")]
    pub max_pack_bytes: u64,
}

fn timeout_ms() -> u64 {
    10_000
}
/// zstd's largest window without `--long` beyond 27 (results/packs.md): a pack is one frame
/// whose window spans it.
fn max_pack_bytes() -> u64 {
    1 << WINDOW_LOG_MAX
}

pub const MAGIC: &[u8; 4] = b"PCPK";
/// The format of a pack; bumped on any change. A pack of another version is refused.
pub const VERSION: u8 = 1;
const WINDOW_LOG_MAX: u32 = 27;
/// magic, version, the decompressed length; after the frame, the CRC.
const HEADER: usize = 4 + 1 + 8;

/// A decoded pack: the log's batches as the nodes stored them, from sequence `from` to its
/// name's `k`.
#[derive(Debug, PartialEq, Eq)]
pub struct Pack {
    pub from: u64,
    /// Each with its sequences.
    pub batches: Vec<(std::ops::Range<u64>, Bytes)>,
}

fn zerr(e: std::io::Error) -> anyhow::Error {
    anyhow::anyhow!("zstd: {e}")
}

/// A pack of `log` from `from` to `k`: magic, version, the length of what the frame holds,
/// one zstd frame (level 3, its window spanning the pack) of the log's identity, `from`, `k`
/// and the batches as stored (each with its own CRC), then a CRC-32C of all before it.
// ponytail: the batches go in as stored, their lz4 not undone, so that a cold read gives
// back the stored bytes with nothing compressed again: about 37% more bytes in the store
// than zstd over the plain events (results/packs.md, "as stored"). Undo it here and redo it
// on a read if the store's bytes cost more than the reads' CPU.
pub fn encode(log: &LogId, from: u64, k: u64, batches: &[Bytes]) -> Result<Vec<u8>> {
    let mut raw = Vec::with_capacity(64 + batches.iter().map(|b| 4 + b.len()).sum::<usize>());
    for name in [&log.stream, &log.writer] {
        raw.extend_from_slice(&(u16::try_from(name.len())?).to_le_bytes());
        raw.extend_from_slice(name.as_bytes());
    }
    for x in [log.epoch, from, k] {
        raw.extend_from_slice(&x.to_le_bytes());
    }
    obj::put_batches(&mut raw, batches);
    let mut z = zstd::bulk::Compressor::new(3).map_err(zerr)?;
    let window = (usize::BITS - raw.len().leading_zeros()).clamp(10, WINDOW_LOG_MAX);
    use zstd::zstd_safe::CParameter::{EnableLongDistanceMatching, WindowLog};
    z.set_parameter(EnableLongDistanceMatching(true))
        .map_err(zerr)?;
    z.set_parameter(WindowLog(window)).map_err(zerr)?;
    let mut body = Vec::with_capacity(8 + raw.len() / 4);
    body.extend_from_slice(&(raw.len() as u64).to_le_bytes());
    body.extend_from_slice(&z.compress(&raw).map_err(zerr)?);
    Ok(obj::seal(MAGIC, VERSION, &body))
}

/// The pack of `log` to `k` that `b` is, or why it is not: damaged, of another version, of
/// another log or range than its name says, or larger than `max` bytes decompressed (no more
/// than `max` is allocated for it, whatever its header says). Every batch is parsed (its own
/// CRC) and they follow one another without a gap from `from` to `k`.
pub fn decode(b: &[u8], log: &LogId, k: u64, max: u64) -> Result<Pack> {
    ensure!(b.len() > HEADER + 4, "a pack of {} bytes", b.len());
    let body = obj::unseal(MAGIC, VERSION, b)?;
    let (len, frame) = body.split_at(8);
    let len = u64::from_le_bytes(len.try_into()?);
    ensure!(len <= max, "a pack of {len} bytes: over {max}");
    let mut z = zstd::bulk::Decompressor::new().map_err(zerr)?;
    z.set_parameter(zstd::zstd_safe::DParameter::WindowLogMax(WINDOW_LOG_MAX))
        .map_err(zerr)?;
    // (at most `len` bytes come out: a frame that holds more fails)
    let raw = Bytes::from(z.decompress(frame, len as usize).map_err(zerr)?);
    ensure!(
        raw.len() as u64 == len,
        "a pack shorter than its header says"
    );
    let c = &mut &raw[..];
    let named = obj::take_log(c)?;
    let (from, to) = (obj::take_u64(c)?, obj::take_u64(c)?);
    ensure!(
        named == *log && to == k,
        "a pack of {named:?} to {to} under the name of {log:?} to {k}"
    );
    let (batches, at) = obj::take_batches(c, &raw, log, from)?;
    ensure!(at == k && from < k, "a pack to {k} ends at {at}");
    Ok(Pack { from, batches })
}

/// A name as one part of an object's path: letters, digits and `-` as they are, every other
/// byte as `_` and two hex digits (a `/` in a stream's name must not split the path, and
/// `.`, `..` are no file names).
pub fn escape(name: &str) -> String {
    let mut out = String::with_capacity(name.len());
    for b in name.bytes() {
        match b {
            b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'-' => out.push(b as char),
            _ => out.push_str(&format!("_{b:02X}")),
        }
    }
    out
}

/// The name `escape` made `part` of; None: it made no such part.
pub fn unescape(part: &str) -> Option<String> {
    let (mut out, mut c) = (vec![], part.as_bytes());
    while let Some((&b, rest)) = c.split_first() {
        c = rest;
        if b == b'_' {
            let (hex, rest) = c.split_at_checked(2)?;
            c = rest;
            out.push(u8::from_str_radix(std::str::from_utf8(hex).ok()?, 16).ok()?);
        } else {
            out.push(b);
        }
    }
    let name = String::from_utf8(out).ok()?;
    (escape(&name) == part).then_some(name)
}

/// The number `path` wrote as `part`; None: it wrote no such part ("05" and "+5" are no
/// name of 5: an object under them is not the pack that `path` would look for).
fn number(part: &str) -> Option<u64> {
    let n: u64 = part.parse().ok()?;
    (n.to_string() == part).then_some(n)
}

/// Runs `f`, which takes its thread for long (a pack compressed or decoded: about half a
/// second for the largest), once the runtime has given the thread's other tasks to
/// another: a request or an append queued behind this task does not wait for it.
fn heavy<T>(f: impl FnOnce() -> T) -> T {
    use tokio::runtime::{Handle, RuntimeFlavor::MultiThread};
    match Handle::current().runtime_flavor() {
        MultiThread => tokio::task::block_in_place(f),
        // (one thread, as a test's: there is no other to give them to)
        _ => f(),
    }
}

/// What the node counts of its packs (`/metrics`, docs/METRICS.md).
#[derive(Default)]
pub struct Stats {
    /// Logs this node recorded as packed, and the bytes of the objects it put for them.
    pub logs: AtomicU64,
    pub bytes: AtomicU64,
    /// Logs taken as packed from a listing of the store (`Packs::adopt`).
    pub adopted: AtomicU64,
    /// Passes over a log that did not pack it: the store failed, the object did not read,
    /// or the log has a hole past its pack.
    pub failures: AtomicU64,
    /// Logs passed over as larger than `max_pack_bytes`, each time a pass met one.
    pub too_large: AtomicU64,
    pub cold_reads: AtomicU64,
    pub cold_read_failures: AtomicU64,
    /// Objects of deleted logs removed, and removals that failed (they are tried again).
    pub removed: AtomicU64,
    pub remove_failures: AtomicU64,
}

/// The object store at `url` (`object_store::parse_url_opts`) and the prefix within it, with
/// `options` over the `AWS_*` variables of the environment: the packs', and the archive's.
pub fn open_store(
    url: &str,
    options: &BTreeMap<String, String>,
) -> Result<(Arc<dyn ObjectStore>, Path)> {
    // (an https store's TLS is rustls on ring, as the node's own: results/packs.md)
    let _ = tokio_rustls::rustls::crypto::ring::default_provider().install_default();
    let parsed: reqwest::Url = url
        .parse()
        .with_context(|| format!("object store: {url}"))?;
    // the environment's credentials and region, as the SDKs read them
    let env = std::env::vars().filter(|(k, _)| k.starts_with("AWS_"));
    let env = env.map(|(k, v)| (k.to_ascii_lowercase(), v));
    let (store, prefix) = object_store::parse_url_opts(&parsed, env.chain(options.clone()))
        .with_context(|| format!("object store: {url}"))?;
    // a file store answers a PUT once the object and its directories are on disk, as a
    // remote one does (a node drops its batches on that answer: "Ack means durable");
    // `parse_url_opts` makes one that syncs nothing
    let store: Arc<dyn ObjectStore> = match parsed.scheme() {
        "file" => Arc::new(object_store::local::LocalFileSystem::new().with_fsync(true)),
        _ => store.into(),
    };
    Ok((store, prefix))
}

/// The object store of the node's packs.
pub struct Packs {
    store: Arc<dyn ObjectStore>,
    prefix: Path,
    deadline: Duration,
    max: u64,
    pub stats: Stats,
    #[cfg(any(test, feature = "test-util"))]
    pub faults: parking_lot::Mutex<Faults>,
}

/// Test fault injection: what this node's calls to the store do.
#[cfg(any(test, feature = "test-util"))]
#[derive(Default)]
pub struct Faults {
    /// Every call fails without reaching the store.
    pub down: bool,
    /// Every GET fails (the listing still answers).
    pub get_down: bool,
    /// The next PUT waits for its verdict. `Some(answered)`: it reaches the store, and its
    /// answer reaches the node or is lost; None (or dropped): the request is lost.
    pub hold: Option<tokio::sync::oneshot::Receiver<Option<bool>>>,
    /// The next PUT leaves an object that holds nothing under its name, and is answered as
    /// written (Packs.tla, Tear: a file store that lost power after it answered).
    pub tear: bool,
    /// Every call takes this long before it reaches the store (a slow store).
    pub slow: Duration,
}

impl Bucket for Packs {
    fn store(&self) -> &Arc<dyn ObjectStore> {
        &self.store
    }

    /// A store that is down or slow fails a pass or a read in bounded time.
    async fn call<T: Send>(
        &self,
        what: &str,
        f: impl Future<Output = object_store::Result<T>> + Send,
    ) -> object_store::Result<T> {
        #[cfg(any(test, feature = "test-util"))]
        let f = self.faulty(what, f);
        match tokio::time::timeout(self.deadline, f).await {
            Ok(r) => r,
            Err(_) => Err(object_store::Error::Generic {
                store: "packs",
                source: format!("{what}: no answer in {:?}", self.deadline).into(),
            }),
        }
    }
}

impl Packs {
    pub fn open(cfg: &PacksConfig) -> Result<Packs> {
        let (store, prefix) = open_store(&cfg.url, &cfg.options)?;
        Ok(Packs::new(
            store,
            prefix,
            cfg.timeout_ms,
            cfg.max_pack_bytes,
        ))
    }

    pub fn new(store: Arc<dyn ObjectStore>, prefix: Path, timeout_ms: u64, max: u64) -> Packs {
        Packs {
            store,
            prefix,
            deadline: Duration::from_millis(timeout_ms),
            max,
            stats: Stats::default(),
            #[cfg(any(test, feature = "test-util"))]
            faults: Default::default(),
        }
    }

    fn of_stream(&self, stream: &str) -> Path {
        self.prefix.clone().join(escape(stream).as_str())
    }

    fn path(&self, log: &LogId, k: u64) -> Path {
        (self.of_stream(&log.stream))
            .join(escape(&log.writer).as_str())
            .join(log.epoch.to_string().as_str())
            .join(k.to_string().as_str())
    }

    #[cfg(any(test, feature = "test-util"))]
    async fn faulty<T>(
        &self,
        what: &str,
        f: impl Future<Output = object_store::Result<T>>,
    ) -> object_store::Result<T> {
        let lost = || {
            Err(object_store::Error::Generic {
                store: "packs",
                source: format!("{what}: lost (a test's fault)").into(),
            })
        };
        let slow = self.faults.lock().slow;
        if !slow.is_zero() {
            tokio::time::sleep(slow).await;
        }
        if self.faults.lock().down || (what == "GET" && self.faults.lock().get_down) {
            return lost();
        }
        let hold = (what == "PUT").then(|| self.faults.lock().hold.take());
        match hold.flatten() {
            None => f.await,
            Some(verdict) => match verdict.await {
                Ok(Some(answered)) => {
                    let r = f.await;
                    if answered { r } else { lost() }
                }
                _ => lost(),
            },
        }
    }

    /// Writes the object of `log` to `k`, once: one of that name already there is this one
    /// (another node's, the same range). Ok only when the store answered that the object is
    /// there (Packs.tla, Confirm): a PUT that was only sent says nothing.
    async fn put(&self, log: &LogId, k: u64, pack: Vec<u8>) -> Result<()> {
        let path = self.path(log, k);
        #[cfg(any(test, feature = "test-util"))]
        let pack = match std::mem::take(&mut self.faults.lock().tear) {
            true => vec![],
            false => pack,
        };
        match self.put_object(&path, pack.into(), PutMode::Create).await {
            Ok(()) | Err(object_store::Error::AlreadyExists { .. }) => Ok(()),
            Err(e) => Err(e.into()),
        }
    }

    /// Whether the store holds the pack of `log` to `k` (Packs.tla, See). Reads: the object
    /// is fetched and decoded, and one that does not read is an error, not a pack: its name
    /// says nothing of what the store holds under it.
    // ponytail: a GET of every pack after its PUT, and of another node's before its batches
    // are dropped here; the store's checksum of the object against the one sent (an ETag)
    // if packing is bound by the store's bytes.
    async fn seen(&self, log: &LogId, k: u64) -> Result<bool> {
        Ok(self.fetch(log, k).await?.is_some())
    }

    /// The pack of `log` to `k`, fetched and verified (`decode`).
    async fn get(&self, log: &LogId, k: u64) -> Result<Pack> {
        let pack = self.fetch(log, k).await?;
        pack.with_context(|| format!("{}: no such object", self.path(log, k)))
    }

    /// `get`; None: the store holds no object of that name.
    async fn fetch(&self, log: &LogId, k: u64) -> Result<Option<Pack>> {
        let path = self.path(log, k);
        // (no pack is larger than what it holds: nothing larger is read into memory)
        let most = zstd::zstd_safe::compress_bound(self.max as usize) as u64 + HEADER as u64 + 4;
        let Some((_, bytes)) = self.get_object(&path, most).await? else {
            return Ok(None);
        };
        let pack = heavy(|| decode(&bytes, log, k, self.max)).with_context(|| format!("{path}"))?;
        Ok(Some(pack))
    }

    /// What one call to the store may take (`PacksConfig::timeout_ms`).
    pub fn deadline(&self) -> Duration {
        self.deadline
    }

    /// The stream's packs in the store: the log and `k` of each. An object under the
    /// stream's prefix that is not named as a pack is passed over (and logged).
    async fn list(&self, stream: &str) -> Result<Vec<(LogId, u64, Path)>> {
        let under = self.of_stream(stream);
        let all = self.list_objects(&under).await?;
        let named = |p: &Path| {
            let parts: Vec<_> = p.prefix_match(&under)?.collect();
            let [writer, epoch, k] = &parts[..] else {
                return None;
            };
            let log = LogId {
                stream: stream.into(),
                writer: unescape(writer.as_ref())?,
                epoch: number(epoch.as_ref())?,
            };
            Some((log, number(k.as_ref())?))
        };
        let mut out = vec![];
        for m in all {
            match named(&m.location) {
                Some((log, k)) => out.push((log, k, m.location)),
                None => tracing::warn!("packs: {} is not a pack's name", m.location),
            }
        }
        Ok(out)
    }

    /// The first half of packing `log`, to the store's answer: `Some(k)` once this node has
    /// seen an object of the log to `k`, its end here (Packs.tla: Put, Arrive and the answer
    /// of Done, or See). None: there is nothing to pack, or the log is not packed as it is.
    ///
    /// Whole: the object holds every batch from the log's first to `k` without a gap, so a
    /// node that holds the log with a hole (a batch still on its way, or lost) packs nothing. A log packed before to
    /// less than its end is packed again whole: the older object's batches, then the node's
    /// (an error if the node dropped batches past that object: nothing joins the two).
    // ponytail: the older object stays (another node may still read from it until it adopts
    // the new one): a log's bytes twice in the store until the stream's delete or the
    // bucket's lifecycle rule removes them. Only a log that grew after a node packed it
    // (that node held less than its peers) pays this.
    pub async fn put_log(&self, store: &Store, log: &LogId) -> Result<Option<u64>> {
        let f = store.frontier(log);
        let (packed, trimmed) = store.packed(log);
        let k = f.high;
        // packed to its end already; or deleted, and a deleted log is not packed
        if k <= packed || store.floor(&log.stream) > log.epoch {
            return Ok(None);
        }
        // another node's object, or this node's from a pass that did not get to record it
        if self.seen(log, k).await? {
            return Ok(Some(k));
        }
        // Whole: what retention took past the older object (the class did not pack for a
        // while) is a hole between that object and what the node holds
        // ponytail: such a log stays on the node's disk; an object of what is left of it
        // (`trimmed..k`, the older one given up) if a class is ever switched back and forth
        ensure!(
            packed == 0 || trimmed <= packed,
            "packed to {packed} and trimmed to {trimmed}: a hole"
        );
        let (from, mut batches) = match packed {
            0 => (trimmed, vec![]),
            _ => {
                let old = self.get(log, packed).await?;
                (old.from, old.batches.into_iter().map(|b| b.1).collect())
            }
        };
        // what the frame will hold (`encode`): a reader allocates that, and refuses more
        let mut size = 28 + (log.stream.len() + log.writer.len()) as u64;
        size += batches.iter().map(|b| 4 + b.len() as u64).sum::<u64>();
        let mut at = packed.max(trimmed);
        loop {
            let page = store
                .log_batches(log, at, 4 << 20)
                .map_err(anyhow::Error::msg)?;
            if page.is_empty() {
                break;
            }
            for b in page {
                let batch = Batch::parse(b)?;
                // Whole: the next batch, or nothing
                if batch.id.first_seq != at {
                    return Ok(None);
                }
                at = batch.end_seq();
                size += 4 + batch.bytes.len() as u64;
                if size > self.max {
                    // ponytail: a log over the cap stays on the nodes' disks for good (and
                    // holds back the trim of its stream's other logs, as in
                    // `node::trim_arenas`); ranges of a log per object if sessions grow so
                    self.stats.too_large.fetch_add(1, Relaxed);
                    return Ok(None);
                }
                batches.push(batch.bytes);
            }
        }
        // Whole: all of it to `k` (a batch appended meanwhile is the next pass's)
        if at != k || from >= k {
            return Ok(None);
        }
        self.put_seen(store, log, from, k, &batches).await
    }

    /// The first half of packing a range of `log`, of a plain class: its batches from the
    /// node's pointer to `to` (or to its first gap, or as many as `max_pack_bytes` takes),
    /// in an object of their own. `Some(k)` once this node has seen an object of the log to
    /// `k`, as `put_log`; None: nothing to pack. From (PackRanges): the range begins where
    /// the pointer is, so all below it is in the store already; an object of that name put
    /// by another node may hold more of the log below, and is as good.
    pub async fn put_range(&self, store: &Store, log: &LogId, to: u64) -> Result<Option<u64>> {
        let (packed, trimmed) = store.packed(log);
        let from = packed.max(trimmed);
        // (a deleted log holds no batch to read, and one deleted after the read is Recheck's)
        if to <= from {
            return Ok(None);
        }
        let mut size = 28 + (log.stream.len() + log.writer.len()) as u64;
        let (mut at, mut batches) = (from, vec![]);
        'pages: loop {
            let page = store
                .log_batches(log, at, 4 << 20)
                .map_err(anyhow::Error::msg)?;
            if page.is_empty() {
                break;
            }
            for b in page {
                let batch = Batch::parse(b)?;
                // Whole: no gap within a range (a batch on its way is the next range's)
                if batch.id.first_seq != at || at >= to {
                    break 'pages;
                }
                size += 4 + batch.bytes.len() as u64;
                if size > self.max {
                    // (a batch is far smaller than the cap: the rest is the next range's)
                    if batches.is_empty() {
                        self.stats.too_large.fetch_add(1, Relaxed);
                        return Ok(None);
                    }
                    break 'pages;
                }
                at = batch.end_seq();
                batches.push(batch.bytes);
            }
        }
        if at == from {
            return Ok(None);
        }
        if self.seen(log, at).await? {
            return Ok(Some(at));
        }
        self.put_seen(store, log, from, at, &batches).await
    }

    /// Puts the object of `log` from `from` to `k` and reads it back (Confirm, Reads), with
    /// Recheck after the answer, whatever it was: `put_log`'s and `put_range`'s PUT.
    async fn put_seen(
        &self,
        store: &Store,
        log: &LogId,
        from: u64,
        k: u64,
        batches: &[Bytes],
    ) -> Result<Option<u64>> {
        let pack = heavy(|| encode(log, from, k, batches))?;
        let len = pack.len() as u64;
        // Reads: the store's answer says the name is there; the object is read back
        let put = match self.put(log, k, pack).await {
            Ok(()) => self.get(log, k).await.map(|_| ()),
            Err(e) => Err(e),
        };
        // Recheck, whatever the answer: a PUT whose answer was lost may have arrived. (One
        // that times out and lands after this DELETE is left; the node removes the stream's
        // objects again when it next starts: `Node::open`.)
        if put.is_err() && store.floor(&log.stream) > log.epoch {
            self.delete_object(&self.path(log, k)).await?;
        }
        put?;
        self.stats.bytes.fetch_add(len, Relaxed);
        Ok(Some(k))
    }

    /// The second half, after the store's answer (Packs.tla, Done): the log is recorded as
    /// packed to `k` in its stream's summary, from where retention may drop its batches
    /// (`node::trim`) and a read finds the object (`read`). Recheck: a log deleted since
    /// the PUT began is not recorded, and the object is removed here (the delete's own
    /// removal may have listed the store before the object was in it). False: deleted.
    ///
    /// A crash before the record leaves the object and the batches: the next pass sees the
    /// object (`seen`) and records it. A crash after it loses nothing either: the pointer
    /// and what a trim forgot are one value in the stream's summary. A crash between the PUT
    /// and a removal here leaves an object of a deleted log, which the node removes when it
    /// starts (`Node::open` asks for the deletes its log holds again).
    ///
    /// Sure: an error at the pointer is no delete, and removes nothing: the next pass sees
    /// the object and records it.
    pub async fn finish_log(&self, store: &Store, log: &LogId, k: u64) -> Result<bool> {
        if store.set_packed(log, k)? {
            self.stats.logs.fetch_add(1, Relaxed);
            return Ok(true);
        }
        self.delete_object(&self.path(log, k)).await?;
        Ok(false)
    }

    /// Packs every writer log of the stream that has nothing left to keep: all of it is
    /// past the age limit (a log partly past it stays on disk until all of it is). A log
    /// that does not pack (its object does not read, a hole) is counted and passed over;
    /// an error is the store's (a call failed or met its deadline), and ends the pass.
    /// `ranges`: a plain class (#28), whose log is packed in ranges to the age limit
    /// (`put_range`), each pass from where the last ended, not whole.
    // ponytail: a session live for longer than the age limit stays on the nodes' disks
    // whole (an extents class's arena is read from its log's start: D2b's to range).
    pub async fn pack_stream(
        &self,
        store: &Store,
        stream: &str,
        age: u64,
        now: u64,
        ranges: bool,
    ) -> Result<()> {
        if !store.due(stream, age, now) {
            return Ok(());
        }
        let keeps = store.cursor_at(stream, now.saturating_sub(age));
        for f in store.frontiers(Some(stream)) {
            // (a log with nothing at or after the limit stands at its end in that cursor)
            let kept = keeps.get(&f.log).map_or(f.high, |first| f.high.min(*first));
            if !ranges && kept < f.high {
                continue;
            }
            let packed = async {
                if ranges {
                    // range after range to the limit, each up to `max_pack_bytes`, until
                    // `put_range` has none (the limit reached, or the log deleted)
                    while let Some(k) = self.put_range(store, &f.log, kept).await? {
                        self.finish_log(store, &f.log, k).await?;
                    }
                    return Ok(true);
                }
                match self.put_log(store, &f.log).await? {
                    Some(k) => self.finish_log(store, &f.log, k).await,
                    None => Ok(false),
                }
            };
            if let Err(e) = packed.await {
                self.stats.failures.fetch_add(1, Relaxed);
                let e = e.context(format!("packing {:?}", f.log));
                // the store's own failure ends the pass (every log after it would wait a
                // deadline); a log that does not pack is passed over, or the logs after
                // it would never be packed
                if e.downcast_ref::<object_store::Error>().is_some() {
                    return Err(e);
                }
                tracing::error!("packs: {e:#}; the log stays on this node's disk");
            }
        }
        Ok(())
    }

    /// Retention on a stream of a pack class: of each writer log, what is past the age limit
    /// and in an object this node has seen (Confirm: below the log's pointer, which
    /// `finish_log` and `adopt` set). Nothing else: with the store away, nothing is dropped.
    // ponytail: the batches go oldest first across the stream's logs (`trim_stream_below`),
    // so a log that cannot be packed (over the cap, or with a hole no peer fills) holds back
    // the trim of the stream's younger logs; a cut per log if that is met.
    pub fn trim(store: &Store, stream: &str, age: u64, now: u64) -> usize {
        if !store.due(stream, age, now) {
            return 0;
        }
        let below: BTreeMap<LogId, u64> = (store.packs(stream).into_iter())
            .map(|(log, k, _)| (log, k))
            .collect();
        match below.is_empty() {
            true => 0,
            false => store.trim_stream_below(stream, age, now, &below),
        }
    }

    /// The pack the node recorded for `log` (to `k`), for a reader. Floor: None for a log
    /// its stream's delete covers, asked before the fetch and again before anything of the
    /// object is handed on (a delete may arrive while it is fetched).
    pub async fn read(&self, store: &Store, log: &LogId, k: u64) -> Result<Option<Pack>> {
        let deleted = || store.floor(&log.stream) > log.epoch;
        if deleted() {
            return Ok(None);
        }
        self.stats.cold_reads.fetch_add(1, Relaxed);
        let pack = self.get(log, k).await.inspect_err(|_| {
            self.stats.cold_read_failures.fetch_add(1, Relaxed);
        })?;
        Ok((!deleted()).then_some(pack))
    }

    /// The object of a plain class's `log` that holds sequence `at`, for a reader (Lookup,
    /// PackRanges): such a log is in the store in ranges, and the pointer names only the
    /// last. The smallest name past `at` whose range begins at or below it; one that does
    /// not read is passed over (another node's torn PUT: a larger name holds `at` too).
    /// None: the log is deleted (Floor, as `read`). An error: the store's, or no object
    /// holds `at`.
    // ponytail: a LIST of the stream's objects for each cold read of a range; the log's
    // ranges kept with its pointer in the summary (a format version) if such reads are hot.
    pub async fn covering(&self, store: &Store, log: &LogId, at: u64) -> Result<Option<Pack>> {
        if store.floor(&log.stream) > log.epoch {
            return Ok(None);
        }
        let listed = self.list(&log.stream).await?.into_iter();
        let mut names: Vec<u64> = (listed.filter(|(l, k, _)| l == log && *k > at))
            .map(|(_, k, _)| k)
            .collect();
        names.sort_unstable();
        for k in names {
            match self.read(store, log, k).await {
                Ok(Some(pack)) if pack.from > at => {}
                Ok(pack) => return Ok(pack),
                Err(e) if e.downcast_ref::<object_store::Error>().is_some() => return Err(e),
                Err(e) => tracing::warn!("packs: {e:#}; another object may hold {at}"),
            }
        }
        anyhow::bail!("no object of {log:?} holds {at}")
    }

    /// The epochs of the stream's writer logs in the store: a delete's floor goes above
    /// them (Packs.tla, Ask), whatever the nodes know.
    pub async fn epochs(&self, stream: &str) -> Result<Vec<u64>> {
        let listed = self.list(stream).await?;
        Ok(listed.into_iter().map(|(log, ..)| log.epoch).collect())
    }

    /// Removes the objects of the stream's writer logs below `epoch` (a delete: Packs.tla,
    /// Apply with Floor). Every node that learns of the delete does this, whenever it
    /// learns of it; an object already gone is gone. How many it removed.
    pub async fn remove(&self, stream: &str, epoch: u64) -> Result<u64> {
        let mut n = 0;
        let removed = async {
            for (log, _, path) in self.list(stream).await? {
                if log.epoch < epoch {
                    self.delete_object(&path).await?;
                    n += 1;
                }
            }
            anyhow::Ok(())
        };
        let r = removed.await;
        self.stats.removed.fetch_add(n, Relaxed);
        if r.is_err() {
            self.stats.remove_failures.fetch_add(1, Relaxed);
        }
        r.map(|()| n)
    }

    /// Takes the stream's packs in the store as this node's own, where they hold more of a
    /// log than the node does (a node replaced empty, one that was behind when its peers
    /// packed, one the stream moved to). Listed: only an object seen in the store's listing,
    /// and only to that object's `k`: never a peer's word of where its log ends. Reads: and
    /// only an object that reads (`Store::adopt` drops what the node holds of the log below
    /// `k`); one that does not is an error, after the others are taken. How many logs it took.
    // ponytail: a GET of each log's object when the node takes it (once a log), which the
    // read that asked fetches again; `read`'s cache, if there is one, would hold it
    pub async fn adopt(&self, store: &Store, stream: &str) -> Result<usize> {
        let mut ends = BTreeMap::new();
        for (log, k, _) in self.list(stream).await? {
            let end = ends.entry(log).or_insert(k);
            *end = k.max(*end);
        }
        let (mut n, mut failed) = (0, Ok(()));
        for (log, k) in ends {
            // (not asked for what `Store::adopt` would not take)
            if store.frontier(&log).contiguous >= k || store.floor(stream) > log.epoch {
                continue;
            }
            match self.get(&log, k).await {
                Ok(_) => n += store.adopt(&log, k) as usize,
                Err(e) => failed = Err(e),
            }
        }
        self.stats.adopted.fetch_add(n as u64, Relaxed);
        failed.map(|()| n)
    }
}

/// The pack's format: what `encode` wrote is what `decode` reads, and nothing else is.
#[cfg(test)]
mod props {
    use super::*;
    use proptest::prelude::*;

    const MAX: u64 = 1 << 20;

    fn log_id() -> impl Strategy<Value = LogId> {
        (".{1,12}", ".{1,12}", any::<u64>()).prop_map(|(stream, writer, epoch)| LogId {
            stream,
            writer,
            epoch,
        })
    }

    /// A log's batches from `from` on: (events in each, a payload byte).
    fn batches(log: &LogId, from: u64, sizes: &[(u8, u8)]) -> (Vec<Bytes>, u64) {
        let mut at = from;
        let made = sizes.iter().map(|&(n, v)| {
            let payload = [v; 40];
            let events: Vec<(u64, &[u8])> =
                (0..n.max(1)).map(|i| (i as u64, &payload[..])).collect();
            let b = Batch::encode(log, at, &events).unwrap();
            at += events.len() as u64;
            b
        });
        (made.collect(), at)
    }

    fn sizes() -> impl Strategy<Value = Vec<(u8, u8)>> {
        prop::collection::vec((1u8..4, any::<u8>()), 1..6)
    }

    /// `pack` with `f` applied to what lies before its checksum, and the checksum made right
    /// again: what a decoder sees past its first check.
    fn resealed(pack: &[u8], f: impl FnOnce(&mut Vec<u8>)) -> Vec<u8> {
        let mut v = pack[..pack.len() - 4].to_vec();
        f(&mut v);
        let c = crc32c::crc32c(&v);
        v.extend_from_slice(&c.to_le_bytes());
        v
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(64))]

        /// Why: a pack is the only copy of a session once the nodes drop it, written by one
        /// version of one node and read by any other, from a store that may hand back
        /// anything. What was packed must come back byte for byte, and a damaged object (any
        /// byte flipped, cut anywhere, a byte more) must be refused, not read as less.
        #[test]
        fn a_pack_round_trips_and_damage_is_refused(log in log_id(), from in 0u64..1000, sizes in sizes()) {
            let (batches, k) = batches(&log, from, &sizes);
            let pack = encode(&log, from, k, &batches).unwrap();
            let got = decode(&pack, &log, k, MAX).unwrap();
            prop_assert_eq!((got.from, got.batches.last().unwrap().0.end), (from, k));
            let seqs = |b: &Bytes| Batch::parse(b.clone()).map(|b| b.id.first_seq..b.end_seq()).unwrap();
            let batches: Vec<_> = batches.into_iter().map(|b| (seqs(&b), b)).collect();
            prop_assert_eq!(got.batches, batches);
            for i in 0..pack.len() {
                let mut d = pack.clone();
                d[i] ^= 0x41;
                prop_assert!(decode(&d, &log, k, MAX).is_err(), "byte {} flipped", i);
                prop_assert!(decode(&pack[..i], &log, k, MAX).is_err(), "cut at {}", i);
            }
            prop_assert!(decode(&[&pack[..], &[0]].concat(), &log, k, MAX).is_err(), "a byte more");
        }

        /// Why: an object is found by its name, and a store (or an operator's copy) can put
        /// one log's object under another's name. A pack says whose it is and to where, and
        /// is refused under any other name: served, it would be another session's bytes.
        #[test]
        fn a_pack_under_another_name_is_refused(log in log_id(), other in log_id(), sizes in sizes(), dk in 1u64..9) {
            let (batches, k) = batches(&log, 0, &sizes);
            let pack = encode(&log, 0, k, &batches).unwrap();
            prop_assert!(decode(&pack, &log, k + dk, MAX).is_err());
            prop_assert!(decode(&pack, &log, k.saturating_sub(dk), MAX).is_err() || k < dk);
            for wrong in [
                LogId { stream: other.stream.clone(), ..log.clone() },
                LogId { writer: other.writer.clone(), ..log.clone() },
                LogId { epoch: other.epoch, ..log.clone() },
            ] {
                prop_assert!(wrong == log || decode(&pack, &wrong, k, MAX).is_err(), "{:?}", wrong);
            }
        }

        /// Why: the checksum only says the object is what was written. One written wrong
        /// (another version's layout, a hole in the log, a length that asks for more memory
        /// than a pack may take, a frame that holds more than its header says) must be
        /// refused by what it says, behind a valid checksum too.
        #[test]
        fn a_pack_that_is_not_what_it_says_is_refused(log in log_id(), sizes in sizes(), version: u8, skip in 0usize..6) {
            let (batches, k) = batches(&log, 0, &sizes);
            let pack = encode(&log, 0, k, &batches).unwrap();
            let v = resealed(&pack, |p| p[4] = version);
            prop_assert_eq!(decode(&v, &log, k, MAX).is_ok(), version == VERSION);
            // a hole, at the start, inside or at the end
            let mut holed = batches.clone();
            holed.remove(skip % holed.len());
            let holed = encode(&log, 0, k, &holed).unwrap();
            prop_assert!(decode(&holed, &log, k, MAX).is_err(), "a hole at {}", skip % batches.len());
            // more than the reader's cap: refused before anything is allocated for it
            let raw = u64::from_le_bytes(pack[5..13].try_into().unwrap());
            prop_assert!(decode(&pack, &log, k, raw - 1).is_err());
            prop_assert!(decode(&pack, &log, k, raw).is_ok());
            let huge = resealed(&pack, |p| p[5..13].copy_from_slice(&u64::MAX.to_le_bytes()));
            prop_assert!(decode(&huge, &log, k, u64::MAX / 2).is_err());
            // a frame that holds more, or less, than the header says
            for len in [raw - 1, raw + 1] {
                let lies = resealed(&pack, |p| p[5..13].copy_from_slice(&len.to_le_bytes()));
                prop_assert!(decode(&lies, &log, k, MAX).is_err(), "{} for {}", len, raw);
            }
        }

        /// Why: a stream's and a writer's names are a tenant's bytes, and an object's path is
        /// split at `/`: a name must be one part of the path whatever it holds, and two
        /// names must never share a part (one session's pack under another's name).
        #[test]
        fn a_name_is_one_part_of_a_path_and_comes_back(a in ".{0,20}", b in ".{0,20}") {
            let part = escape(&a);
            prop_assert!(part.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'-' || c == b'_'));
            prop_assert_eq!(unescape(&part), Some(a.clone()));
            prop_assert_eq!(a == b, part == escape(&b));
            // only what `escape` writes is a name: one name, one part
            prop_assert!(unescape(&b).is_none_or(|n| escape(&n) == b));
        }

        /// Why: an object's bytes are whatever the store returns. Whatever they are, the
        /// decoder answers or refuses: it does not panic, and allocates no more than its cap.
        #[test]
        fn any_bytes_decode_or_are_refused(b in prop::collection::vec(any::<u8>(), 0..300), log in log_id()) {
            let _ = decode(&b, &log, 1, MAX);
            let sealed = resealed(&[&MAGIC[..], &[VERSION], &b, &[0; 4]].concat(), |_| ());
            let _ = decode(&sealed, &log, 1, MAX);
            // (and as what a well-formed frame holds: the fuzz target `pack` goes the same ways)
            let (len, frame) = ((b.len() as u64).to_le_bytes(), zstd::bulk::compress(&b, 1).unwrap());
            let framed = [&MAGIC[..], &[VERSION], &len, &frame, &[0; 4]].concat();
            prop_assert!(decode(&resealed(&framed, |_| ()), &log, 1, MAX).is_err());
        }
    }
}

/// Model-based test of the packer and the cold read against spec/packs/Packs.tla: one writer
/// log on three real stores and one object store, with the model's steps in any order
/// (batches taken in and out of order, a PUT sent, arrived, lost or answered late, a pass,
/// a trim, an adoption, a delete applied node by node, crashes between any two of them, the
/// store away from a node), and the model's invariants after every step.
#[cfg(test)]
mod model {
    use super::*;
    use crate::proto::{BatchId, batch_crc, encode_log_key};
    use crate::store::{Dormancy, Reserve};
    use crate::summary::Db;
    use futures::FutureExt;
    use futures::future::BoxFuture;
    use object_store::ObjectStoreExt;
    use precog_storage::record::Meta;
    use proptest::prelude::*;
    use std::collections::BTreeSet;
    use tokio::sync::oneshot;

    const NODES: usize = 3;
    /// The log's batches (one event each): 0..N.
    const N: u64 = 4;
    const STREAM: &str = "acme/session";
    const EPOCH: u64 = 7;

    #[derive(Clone, Debug)]
    enum Op {
        /// The node is handed the next batch it was not handed yet; `true`: the one after it
        /// (a hole until the next).
        Take(usize, bool),
        /// The first half of a pack, up to its PUT on the wire; `true`: the store will hold
        /// nothing that reads under the name (Tear).
        Put(usize, bool),
        /// The PUT reaches the store; `true`: its answer reaches the node.
        Arrive(usize, bool),
        Lose(usize),
        /// The second half: Recheck, and the pointer; `true`: with the stream's summary
        /// unreadable, where the stream is out of RAM (Fail).
        Done(usize, bool),
        /// Both halves at once, as a retention pass runs them.
        Pass(usize),
        Trim(usize),
        Adopt(usize),
        Read(usize),
        Delete,
        Apply(usize),
        /// The node's retention pass removes the objects of the deletes it applied (again,
        /// after one that failed).
        Retry(usize),
        /// The store is away from the node, or back.
        Down(usize, bool),
        Checkpoint(usize),
        Crash(usize),
    }

    fn ops() -> impl Strategy<Value = Vec<Op>> {
        let n = || 0..NODES;
        prop::collection::vec(
            prop_oneof![
                8 => (n(), prop::bool::weighted(0.15)).prop_map(|(n, b)| Op::Take(n, b)),
                4 => (n(), prop::bool::weighted(0.2)).prop_map(|(n, b)| Op::Put(n, b)),
                3 => (n(), prop::bool::weighted(0.7)).prop_map(|(n, b)| Op::Arrive(n, b)),
                1 => n().prop_map(Op::Lose),
                4 => (n(), prop::bool::weighted(0.2)).prop_map(|(n, b)| Op::Done(n, b)),
                3 => n().prop_map(Op::Pass),
                4 => n().prop_map(Op::Trim),
                2 => n().prop_map(Op::Adopt),
                4 => n().prop_map(Op::Read),
                1 => Just(Op::Delete),
                3 => n().prop_map(Op::Apply),
                1 => n().prop_map(Op::Retry),
                1 => (n(), any::<bool>()).prop_map(|(n, b)| Op::Down(n, b)),
                1 => n().prop_map(Op::Checkpoint),
                1 => n().prop_map(Op::Crash),
            ],
            1..70,
        )
    }

    fn log_id() -> LogId {
        LogId {
            stream: STREAM.into(),
            writer: "agent/1".into(),
            epoch: EPOCH,
        }
    }

    /// Batch `i` of the log: the same bytes on every node.
    fn batch(i: u64) -> Batch {
        let payload = [i as u8; 64];
        Batch::parse(Batch::encode(&log_id(), i, &[(i, &payload[..])]).unwrap()).unwrap()
    }

    type Sent = (
        oneshot::Sender<Option<bool>>,
        BoxFuture<'static, Result<Option<u64>>>,
    );

    struct Node {
        _dir: tempfile::TempDir,
        log: precog_storage::Log,
        store: Arc<Store>,
        packs: Arc<Packs>,
        /// A PUT on the wire, and the pack that waits for it.
        sent: Option<Sent>,
        /// The object the node has seen, until `Done`.
        seen: Option<u64>,
        offered: BTreeSet<u64>,
        knows: bool,
        /// The delete's removal has not succeeded here yet.
        removing: bool,
    }

    impl Node {
        fn new(objects: &Arc<dyn ObjectStore>) -> Node {
            let dir = tempfile::tempdir().unwrap();
            let mut c = precog_storage::Config::new(dir.path().join("log"));
            (c.spares, c.segment_size) = (0, 64 << 10);
            let log = precog_storage::Log::open(c).unwrap();
            let db = Db::open(&dir.path().join("streams.redb"), 1 << 20).unwrap();
            Node {
                store: Arc::new(Store::open(log.reader(), db).unwrap()),
                packs: Arc::new(Packs::new(
                    objects.clone(),
                    Path::from("packs"),
                    3_600_000,
                    1 << 20,
                )),
                log,
                _dir: dir,
                sent: None,
                seen: None,
                offered: BTreeSet::new(),
                knows: false,
                removing: false,
            }
        }

        /// Hands the node batch `i` at append time `time`. False: it took nothing (the batch
        /// is below what it packed or adopted, or of a deleted log).
        fn take(&mut self, i: u64, time: u64) -> bool {
            self.take_batch(batch(i), time)
        }

        /// `take`, of any log's batch of one event.
        fn take_batch(&mut self, b: Batch, time: u64) -> bool {
            if !matches!(self.store.reserve(&b), Reserve::New) {
                return false;
            }
            let m = Meta {
                key: encode_log_key(&b.id.log),
                first_seq: b.id.first_seq,
                count: 1,
                tag: batch_crc(&b.bytes),
                time_ms: time,
            };
            let lsn = self.log.append(&[(m, &b.bytes[..])]).unwrap();
            self.store.mark_durable(&b, lsn);
            true
        }

        /// The delete's removal, as the node's retention pass tries it until it succeeds.
        fn remove(&mut self) {
            let removed = self.packs.remove(STREAM, EPOCH + 1).now_or_never().unwrap();
            self.removing = removed.is_err();
        }

        /// What a reader of the whole log gets here: the pack's batches below what the node
        /// trimmed, then the node's own. Err: the pack did not read. `ranges`: from the
        /// object that holds each next sequence (`covering`), range by range.
        fn read(&self, ranges: bool) -> Result<Vec<Bytes>> {
            let (packed, trimmed) = self.store.packed(&log_id());
            let mut out = vec![];
            let mut at = 0;
            while ranges && at < trimmed {
                let log = log_id();
                let covering = self.packs.covering(&self.store, &log, at);
                let Some(pack) = covering.now_or_never().unwrap()? else {
                    break;
                };
                for (seqs, b) in pack.batches {
                    if seqs.end > at && seqs.start < trimmed {
                        at = seqs.end;
                        out.push(b);
                    }
                }
            }
            if !ranges && packed > 0 && trimmed > 0 {
                let pack = (self
                    .packs
                    .read(&self.store, &log_id(), packed)
                    .now_or_never())
                .unwrap()?;
                let cold = pack.into_iter().flat_map(|p| p.batches);
                out.extend(cold.filter(|b| b.0.start < trimmed).map(|b| b.1));
            }
            out.extend(
                self.store
                    .log_batches(&log_id(), trimmed, usize::MAX)
                    .unwrap(),
            );
            Ok(out)
        }

        fn crash(&mut self) {
            (self.sent, self.seen) = (None, None);
            let db = self.store.db_for_test();
            // (the pack's future held the store: dropped with `sent`)
            let old = std::mem::replace(
                &mut self.store,
                Arc::new(Store::open(self.log.reader(), db).unwrap()),
            );
            drop(old);
            // the node's log holds the delete's record: applied again, and its removal asked
            // for again (`Store::reapply_floors`, `Node::open`)
            if self.knows {
                self.store.set_floor(STREAM, EPOCH + 1);
                self.removing = true;
            }
        }
    }

    /// The store's objects of the stream, decoded: (k, the sequences each holds: none, if
    /// it does not read).
    fn stored(view: &Packs) -> Vec<(u64, std::ops::Range<u64>)> {
        let listed = view.list(STREAM).now_or_never().unwrap().unwrap();
        (listed.into_iter())
            .map(
                |(log, k, _)| match view.get(&log, k).now_or_never().unwrap() {
                    Ok(pack) => (k, pack.from..k),
                    Err(_) => (k, 0..0),
                },
            )
            .collect()
    }

    /// `ranges`: the log is a plain class's (#28), packed in ranges: a Put packs half of
    /// what the node holds past its pointer, and a pass what is older than two steps.
    fn run(
        ops: Vec<Op>,
        answers: [bool; NODES],
        ranges: bool,
    ) -> std::result::Result<(), TestCaseError> {
        let objects: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let view = Packs::new(objects.clone(), Path::from("packs"), 3_600_000, 1 << 20);
        let mut nodes: Vec<Node> = (0..NODES).map(|_| Node::new(&objects)).collect();
        // the reference: who took what, what was acknowledged (taken by two), the delete
        let mut taken = vec![BTreeSet::<u64>::new(); NODES];
        let mut acked = BTreeSet::<u64>::new();
        let mut deleted = false;
        // a PUT was torn: its name is taken, and no node packs the log to there again
        let mut tore = false;
        let mut clock = 100u64;
        // then everything that can happen does: the store back, the delete everywhere, the
        // PUTs still out answered or not (one may arrive after its node applied the delete
        // and removed: Recheck), and a pass on every node
        let every = |f: fn(usize) -> Op| (0..NODES).map(f).collect::<Vec<_>>();
        let quiesce = [
            every(|n| Op::Down(n, false)),
            every(Op::Apply),
            every(Op::Retry),
            (0..NODES).map(|n| Op::Arrive(n, answers[n])).collect(),
            every(|n| Op::Done(n, false)),
            every(Op::Retry),
        ]
        .concat();
        let ops: Vec<Op> = ops.into_iter().chain(quiesce).collect();
        for op in ops {
            clock += 1;
            match op.clone() {
                Op::Take(n, ahead) => {
                    let next = (0..N)
                        .filter(|i| !nodes[n].offered.contains(i))
                        .nth(ahead as usize);
                    if let Some(i) = next.filter(|_| !deleted) {
                        nodes[n].offered.insert(i);
                        if nodes[n].take(i, clock) {
                            taken[n].insert(i);
                            if taken.iter().filter(|t| t.contains(&i)).count() >= 2 {
                                acked.insert(i);
                            }
                        }
                    }
                }
                Op::Put(n, torn) => {
                    let node = &mut nodes[n];
                    if node.sent.is_none() && node.seen.is_none() {
                        let (tx, rx) = oneshot::channel();
                        node.packs.faults.lock().hold = Some(rx);
                        node.packs.faults.lock().tear = torn;
                        let (packs, store) = (node.packs.clone(), node.store.clone());
                        let (packed, trimmed) = store.packed(&log_id());
                        let from = packed.max(trimmed);
                        let to = from
                            + store
                                .frontier(&log_id())
                                .high
                                .saturating_sub(from)
                                .div_ceil(2);
                        let mut put = match ranges {
                            true => {
                                async move { packs.put_range(&store, &log_id(), to).await }.boxed()
                            }
                            false => async move { packs.put_log(&store, &log_id()).await }.boxed(),
                        };
                        match (&mut put).now_or_never() {
                            // it ended before its PUT: nothing to pack, an object seen, the store away
                            Some(r) => {
                                let mut f = node.packs.faults.lock();
                                (f.hold, f.tear) = (None, false);
                                drop(f);
                                node.seen = r.ok().flatten();
                            }
                            None => {
                                tore |= torn;
                                node.sent = Some((tx, put))
                            }
                        }
                    }
                }
                Op::Arrive(n, _) | Op::Lose(n) => {
                    if let Some((tx, put)) = nodes[n].sent.take() {
                        let verdict = match op {
                            Op::Arrive(_, answered) => Some(answered),
                            _ => None,
                        };
                        tx.send(verdict).unwrap();
                        let r = put.now_or_never().expect("a pack ends with its PUT");
                        // (a PUT on the wire when the store went away still arrives; its
                        // object is read back after it, which a store away fails)
                        let read = !tore && !nodes[n].packs.faults.lock().down;
                        prop_assert!(verdict == Some(true) || r.is_err(), "{:?}", r);
                        prop_assert!(!read || verdict != Some(true) || r.is_ok(), "{:?}", r);
                        nodes[n].seen = r.ok().flatten();
                    }
                }
                Op::Done(n, unreadable) => {
                    let node = &mut nodes[n];
                    if let Some(k) = node.seen.take() {
                        if unreadable {
                            node.store.absorb();
                            node.store.checkpoint().unwrap();
                            let none = Dormancy {
                                idle_ms: 0,
                                budget: 0,
                            };
                            node.store.evict(none, 0);
                            node.store.db_for_test().set_failpoint(Some("summary:read"));
                        }
                        let done = node
                            .packs
                            .finish_log(&node.store, &log_id(), k)
                            .now_or_never()
                            .unwrap();
                        node.store.db_for_test().set_failpoint(None);
                        // (its removal failed: the store is away. The node's delete tries again)
                        node.removing |= done.is_err() && node.knows;
                        prop_assert!(done.is_ok() || node.knows || unreadable);
                        // Sure: only a node that knows of the delete takes the log for deleted
                        prop_assert!(node.knows || !matches!(done, Ok(false)), "{:?}", done);
                    }
                }
                Op::Pass(n) => {
                    let node = &nodes[n];
                    if node.sent.is_none() && node.seen.is_none() {
                        let age = if ranges { 2 } else { 0 };
                        let pass =
                            node.packs
                                .pack_stream(&node.store, STREAM, age, clock + 1, ranges);
                        let r = pass.now_or_never().unwrap();
                        // (a log packed before to less than its end is packed again from its
                        // object, which a delete applied elsewhere may have removed)
                        // (and a torn name fails every pass that would pack to it)
                        prop_assert!(
                            r.is_ok() || node.packs.faults.lock().down || deleted || tore,
                            "{:?}",
                            r
                        );
                    }
                }
                Op::Trim(n) => {
                    Packs::trim(&nodes[n].store, STREAM, 0, clock + 1);
                }
                Op::Adopt(n) => {
                    let node = &nodes[n];
                    let r = node
                        .packs
                        .adopt(&node.store, STREAM)
                        .now_or_never()
                        .unwrap();
                    prop_assert!(r.is_ok() || node.packs.faults.lock().down || tore);
                }
                Op::Read(n) => {
                    let node = &nodes[n];
                    let (packed, trimmed) = node.store.packed(&log_id());
                    match node.read(ranges) {
                        // Confirm, Whole: a pack the node recorded is in the store and reads
                        // (a delete applied elsewhere removed it: the node asks again, and is
                        // served nothing once it has the delete too)
                        Err(e) => prop_assert!(
                            node.packs.faults.lock().down || deleted,
                            "node {n}: {e:#}"
                        ),
                        Ok(got) => {
                            // NoResurrect
                            prop_assert!(
                                !node.knows || got.is_empty(),
                                "node {n} serves a deleted log"
                            );
                            let seqs: Vec<u64> = (got.iter())
                                .map(|b| Batch::parse(b.clone()).unwrap().id.first_seq)
                                .collect();
                            for (b, i) in got.iter().zip(&seqs) {
                                prop_assert_eq!(b, &batch(*i).bytes, "batch {}", i);
                            }
                            // what the node dropped it serves from the pack, all of it, and
                            // goes on with its own where the pack ends
                            if packed > 0 && trimmed > 0 && !node.knows {
                                let want: Vec<u64> = (0..trimmed).collect();
                                prop_assert_eq!(
                                    &seqs[..want.len().min(seqs.len())],
                                    &want[..],
                                    "node {}",
                                    n
                                );
                            }
                            prop_assert!(seqs.windows(2).all(|w| w[0] < w[1]), "{:?}", seqs);
                        }
                    }
                }
                Op::Delete => deleted = true,
                Op::Apply(n) => {
                    if deleted && !nodes[n].knows {
                        nodes[n].store.set_floor(STREAM, EPOCH + 1);
                        // (its objects go in its next retention pass: `Node::remove_packs`)
                        (nodes[n].knows, nodes[n].removing) = (true, true);
                    }
                }
                Op::Retry(n) => {
                    if nodes[n].removing {
                        nodes[n].remove();
                    }
                }
                Op::Down(n, down) => nodes[n].packs.faults.lock().down = down,
                Op::Checkpoint(n) => {
                    let s = &nodes[n].store;
                    s.absorb();
                    s.checkpoint().unwrap();
                    s.evict(
                        Dormancy {
                            idle_ms: 0,
                            budget: 0,
                        },
                        0,
                    );
                }
                Op::Crash(n) => nodes[n].crash(),
            }
            // NoLoss: every acknowledged batch is on a node or in an object
            let objects = stored(&view);
            if !deleted {
                for &b in &acked {
                    let id = BatchId {
                        log: log_id(),
                        first_seq: b,
                    };
                    let held = nodes.iter().any(|n| n.store.get(&id).is_some());
                    prop_assert!(
                        held || objects.iter().any(|(_, r)| r.contains(&b)),
                        "batch {} is nowhere after {:?}: objects {:?}",
                        b,
                        op,
                        objects
                    );
                }
            }
            // Reclaimed: every node has applied the delete, removed, and has no PUT out
            let settled = nodes
                .iter()
                .all(|n| n.knows && !n.removing && n.sent.is_none() && n.seen.is_none());
            prop_assert!(
                !(deleted && settled) || objects.is_empty(),
                "left after {:?}: {:?}",
                op,
                objects
            );
        }
        prop_assert!(
            !deleted || stored(&view).is_empty(),
            "the store keeps a deleted log"
        );
        Ok(())
    }

    fn packs(objects: &Arc<dyn ObjectStore>, max: u64) -> Packs {
        Packs::new(objects.clone(), Path::from("packs"), 3_600_000, max)
    }

    /// Why: a plain class's log is in the store in ranges (#28), and a reader must get each
    /// sequence from the object that holds it (Lookup): not the pointer's, and never a later
    /// range's in its place, which would skip what lies between unseen. A sequence no object
    /// holds fails the read.
    #[tokio::test]
    async fn a_read_of_a_range_takes_the_object_that_holds_it() {
        let objects: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let mut node = Node::new(&objects);
        for i in 0..4 {
            assert!(node.take(i, 100));
        }
        let put = |from: u64, k: u64| {
            let b: Vec<Bytes> = (from..k).map(|i| batch(i).bytes).collect();
            let path = node.packs.path(&log_id(), k);
            let o = encode(&log_id(), from, k, &b).unwrap();
            let objects = objects.clone();
            async move { objects.put(&path, o.into()).await.unwrap() }
        };
        put(2, 4).await;
        let log = log_id();
        let at = |s: u64| node.packs.covering(&node.store, &log, s);
        assert!(at(0).await.is_err(), "the range from 2 served for 0");
        put(0, 2).await;
        for (s, from) in [(0, 0), (1, 0), (2, 2), (3, 2)] {
            assert_eq!(at(s).await.unwrap().unwrap().from, from, "{s}");
        }
        assert!(at(4).await.is_err());
        node.store.set_floor(STREAM, EPOCH + 1);
        assert!(at(0).await.unwrap().is_none(), "a deleted log is served");
    }

    /// Why: a plain class's pass packs a log range after range to the age limit, each range
    /// of at most `max_pack_bytes`, so that a log longer than one object is in the store
    /// whole after one pass and not a range a pass (the retention pass is the only thing that
    /// packs, and a log that grows as fast as a pass packs it would never be caught up).
    #[tokio::test]
    async fn a_pass_packs_a_plain_log_range_after_range_to_the_limit() {
        // room for exactly two batches an object, and one byte short of it: the cap is
        // exact, as a whole log's is (`the_bounds_of_a_pack_are_exact`)
        let base = 28 + (STREAM.len() + log_id().writer.len()) as u64;
        let two = base + 2 * (4 + batch(0).bytes.len() as u64);
        for (max, ends) in [(two, [2, 4, 6].to_vec()), (two - 1, (1..=6).collect())] {
            let objects: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
            let mut node = Node::new(&objects);
            for i in 0..6 {
                assert!(node.take(i, 100));
            }
            let small = packs(&objects, max);
            (small.pack_stream(&node.store, STREAM, 0, 1000, true).await).unwrap();
            assert_eq!(
                node.store.packed(&log_id()).0,
                6,
                "to the limit in one pass"
            );
            let mut ks: Vec<u64> = stored(&small).iter().map(|r| r.0).collect();
            ks.sort_unstable();
            assert_eq!(ks, ends, "max {max}");
        }
    }

    /// Why: a delete below an epoch leaves that epoch's log alone, so a read of a range of a
    /// log whose epoch the floor stands at is served, and one below the floor is not; and a
    /// store that fails a read says so (a reader tries again), where one more object to try
    /// would cost the store's deadline each.
    #[tokio::test]
    async fn a_range_is_read_while_its_epoch_is_not_deleted_and_a_store_error_is_the_store_s() {
        let objects: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let node = Node::new(&objects);
        let log = log_id();
        for (from, k) in [(0, 2), (2, 4)] {
            let b: Vec<Bytes> = (from..k).map(|i| batch(i).bytes).collect();
            let (path, o) = (node.packs.path(&log, k), encode(&log, from, k, &b).unwrap());
            objects.put(&path, o.into()).await.unwrap();
        }
        node.store.set_floor(STREAM, EPOCH);
        let got = node.packs.covering(&node.store, &log, 1).await.unwrap();
        assert_eq!(
            got.map(|p| p.from),
            Some(0),
            "the floor at its epoch deletes nothing of it"
        );
        // (a store that fails a read: its error, as the reader's to try again)
        node.packs.faults.lock().get_down = true;
        let e = node.packs.covering(&node.store, &log, 1).await.unwrap_err();
        assert!(e.downcast_ref::<object_store::Error>().is_some(), "{e:#}");
        node.packs.faults.lock().get_down = false;
        node.store.set_floor(STREAM, EPOCH + 1);
        assert!(
            node.packs
                .covering(&node.store, &log, 1)
                .await
                .unwrap()
                .is_none()
        );
    }

    /// Why: a delete below an epoch leaves that epoch's log alone, so a range of a log whose
    /// epoch the floor stands at is packed, and one below the floor is not (a deleted log is
    /// not packed: Recheck would only have to take its object away again).
    #[tokio::test]
    async fn a_range_is_packed_while_its_epoch_is_not_deleted() {
        for (floor, packed) in [(EPOCH, Some(2)), (EPOCH + 1, None)] {
            let objects: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
            let mut node = Node::new(&objects);
            assert!(node.take(0, 100) && node.take(1, 100));
            node.store.set_floor(STREAM, floor);
            let put = node.packs.put_range(&node.store, &log_id(), 2).await;
            assert_eq!(put.unwrap(), packed, "floor {floor}");
        }
    }

    /// Why: another node's torn PUT leaves a name that holds nothing that reads (Reads), and
    /// a later range of the log, a larger name, may hold the sequence: a read passes the torn
    /// name over and takes that one, where stopping at it would fail a read the store can
    /// answer.
    #[tokio::test]
    async fn a_torn_range_is_passed_over_for_the_object_that_holds_the_sequence() {
        let objects: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let node = Node::new(&objects);
        let log = log_id();
        objects
            .put(&node.packs.path(&log, 2), vec![].into())
            .await
            .unwrap();
        let b: Vec<Bytes> = (0..4).map(|i| batch(i).bytes).collect();
        let whole = encode(&log, 0, 4, &b).unwrap();
        objects
            .put(&node.packs.path(&log, 4), whole.into())
            .await
            .unwrap();
        let got = node.packs.covering(&node.store, &log, 1).await.unwrap();
        assert_eq!(got.map(|p| p.from), Some(0), "the torn name is passed over");
    }

    /// Why: the bounds of a pack are exact promises. A log of exactly `max_pack_bytes` is
    /// packed and one byte more is not (and is counted); an object of the largest size a
    /// pack can have is read and one byte more is refused before it is fetched; a log is
    /// packed only once nothing of it is within the age limit; and a delete below an epoch
    /// leaves that epoch's log alone: packed, read and kept in the store.
    #[tokio::test]
    async fn the_bounds_of_a_pack_are_exact() {
        let objects: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let mut node = Node::new(&objects);
        assert!(node.take(0, 100) && node.take(1, 200));
        let size = 28
            + (STREAM.len() + log_id().writer.len()) as u64
            + 2 * (4 + batch(0).bytes.len() as u64);
        // within the age limit: the batch at 200 is 50 old at 250, and the limit is 100
        let fits = packs(&objects, size);
        fits.pack_stream(&node.store, STREAM, 100, 250, false)
            .await
            .unwrap();
        assert_eq!(
            node.store.packed(&log_id()).0,
            0,
            "a log with a batch to keep"
        );
        let small = packs(&objects, size - 1);
        small
            .pack_stream(&node.store, STREAM, 100, 400, false)
            .await
            .unwrap();
        assert_eq!(small.stats.too_large.load(Relaxed), 1);
        assert_eq!(node.store.packed(&log_id()).0, 0);
        // deleted below its own epoch: not deleted
        node.store.set_floor(STREAM, EPOCH);
        fits.pack_stream(&node.store, STREAM, 100, 400, false)
            .await
            .unwrap();
        assert_eq!(node.store.packed(&log_id()).0, 2);
        assert_eq!(
            (
                fits.stats.too_large.load(Relaxed),
                fits.stats.logs.load(Relaxed)
            ),
            (0, 1)
        );
        assert!(
            fits.read(&node.store, &log_id(), 2)
                .await
                .unwrap()
                .is_some()
        );
        assert_eq!(fits.remove(STREAM, EPOCH).await.unwrap(), 0);
        assert_eq!(stored(&fits), [(2, 0..2)]);
        // an object at the size bound is read (and is no pack); one byte more is not fetched
        let most = zstd::zstd_safe::compress_bound(size as usize) + HEADER + 4;
        for (len, why) in [(most, "checksum"), (most + 1, "bytes, over")] {
            let other = LogId {
                writer: format!("w{len}"),
                ..log_id()
            };
            let junk = bytes::Bytes::from(vec![7u8; len]);
            objects
                .put(&fits.path(&other, 1), junk.into())
                .await
                .unwrap();
            let e = fits.get(&other, 1).await.unwrap_err();
            assert!(format!("{e:#}").contains(why), "{len}: {e:#}");
        }
        assert_eq!(fits.remove(STREAM, EPOCH + 1).await.unwrap(), 3);
        assert!(stored(&fits).is_empty());
    }

    /// Why: a node takes the store's object for a log only where the object holds more
    /// than the node does and the log is not deleted (a delete below the log's own epoch
    /// is not one of it); and only a packed log is named as packed, so a stream is listed
    /// as holding something in the store exactly when one of its live logs is there.
    #[tokio::test]
    async fn a_node_adopts_only_what_holds_more_than_it_does_of_a_log_not_deleted() {
        let objects: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let mut node = Node::new(&objects);
        let names = |s: &Store| s.streams("acme/", "", 10, |_| None, 0).unwrap().0;
        assert!(node.take(0, 100));
        assert!(node.store.packs(STREAM).is_empty() && !node.store.is_packed(STREAM));
        // (a stream with a batch still on its way to the log holds nothing yet)
        let coming = LogId {
            stream: "acme/coming".into(),
            ..log_id()
        };
        let coming = Batch::parse(Batch::encode(&coming, 0, &[(0, &b"x"[..])]).unwrap()).unwrap();
        assert!(matches!(node.store.reserve(&coming), Reserve::New));
        assert_eq!(names(&node.store), [STREAM]);
        assert!(!node.store.adopt(&log_id(), 1), "the node holds it to 1");
        assert_eq!(node.store.packed(&log_id()), (0, 0));
        node.store.set_floor(STREAM, EPOCH);
        assert!(
            node.store.adopt(&log_id(), 3),
            "deleted below its own epoch: not deleted"
        );
        assert_eq!(node.store.packed(&log_id()), (3, 3));
        assert_eq!(node.store.packs(STREAM), [(log_id(), 3, 3)]);
        // listed while a live log of it is packed, in RAM and from its summary
        Packs::trim(&node.store, STREAM, 0, 1000);
        assert!(node.store.is_packed(STREAM) && node.store.stream_bytes(STREAM) == 0);
        assert_eq!(names(&node.store), [STREAM]);
        node.store.checkpoint().unwrap();
        node.store.evict(
            Dormancy {
                idle_ms: 0,
                budget: 0,
            },
            0,
        );
        assert!(!node.store.in_ram(STREAM));
        assert_eq!(names(&node.store), [STREAM]);
        node.store.set_floor(STREAM, EPOCH + 1);
        assert!(!node.store.adopt(&log_id(), 4), "deleted");
        assert!(!node.store.is_packed(STREAM) && names(&node.store).is_empty());
        node.store.checkpoint().unwrap();
        node.store.evict(
            Dormancy {
                idle_ms: 0,
                budget: 0,
            },
            0,
        );
        assert!(names(&node.store).is_empty(), "nor from its summary");
    }

    /// Why: a log all of which retention took before its class packed holds nothing to
    /// put in an object: packing it must write none (an object of nothing is refused by
    /// every reader). And a stream the node gives up (it moved to other nodes) takes its
    /// pointers with it: the node holds nothing of it, in the store or on disk.
    #[tokio::test]
    async fn a_log_with_nothing_left_is_not_packed_and_a_stream_given_up_keeps_no_pointer() {
        let objects: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let mut node = Node::new(&objects);
        assert!(node.take(0, 100));
        assert_eq!(node.store.trim_stream(STREAM, None, Some(0), 1000), 1);
        assert_eq!(
            node.packs.put_log(&node.store, &log_id()).await.unwrap(),
            None
        );
        assert!(node.packs.list(STREAM).await.unwrap().is_empty());
        // given up: a packed log's pointer goes with its frontier
        let mut node = Node::new(&objects);
        assert!(node.take(0, 100));
        node.packs
            .pack_stream(&node.store, STREAM, 0, 1000, false)
            .await
            .unwrap();
        Packs::trim(&node.store, STREAM, 0, 1000);
        assert_eq!(node.store.packed(&log_id()), (1, 1));
        assert!(node.store.release(STREAM, (0, 0)));
        assert_eq!(node.store.packed(&log_id()), (0, 0));
        assert_eq!(node.store.frontier(&log_id()).high, 0);
        assert!(
            !node.store.release(STREAM, (1, 1)),
            "not what it holds: nothing given up"
        );
    }

    /// Why: a PUT whose answer is lost has left an object of a live log (one deleted below
    /// its own epoch is live), and the node must not remove it: another node may have seen
    /// it and dropped its batches. A pass that finds a log packed to its end asks the store
    /// nothing and counts nothing, since every pass looks at every expired log again. And
    /// a log that grew after it was packed is packed again whole under the same cap, the
    /// older object's batches counted as the frame holds them.
    #[tokio::test]
    async fn a_lost_answer_leaves_its_pack_and_a_packed_log_is_counted_once_and_grows_to_the_cap() {
        let objects: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let mut node = Node::new(&objects);
        assert!(node.take(0, 100));
        node.store.set_floor(STREAM, EPOCH);
        let (tx, rx) = oneshot::channel();
        node.packs.faults.lock().hold = Some(rx);
        tx.send(Some(false)).unwrap();
        assert!(node.packs.put_log(&node.store, &log_id()).await.is_err());
        assert_eq!(
            stored(&node.packs),
            [(1, 0..1)],
            "it arrived, of a live log"
        );
        for _ in 0..2 {
            (node
                .packs
                .pack_stream(&node.store, STREAM, 0, 1000, false)
                .await)
                .unwrap();
        }
        assert_eq!(node.store.packed(&log_id()).0, 1);
        let stats = &node.packs.stats;
        assert_eq!(
            (stats.logs.load(Relaxed), stats.bytes.load(Relaxed)),
            (1, 0),
            "seen and recorded by the first pass, and not looked at by the second"
        );
        // grown: one byte under what the two batches take in a frame, then exactly that
        assert!(node.take(1, 200));
        let size = 28
            + (STREAM.len() + log_id().writer.len()) as u64
            + 2 * (4 + batch(0).bytes.len() as u64);
        let small = packs(&objects, size - 1);
        (small.pack_stream(&node.store, STREAM, 0, 1000, false).await).unwrap();
        assert_eq!(small.stats.too_large.load(Relaxed), 1);
        assert_eq!(node.store.packed(&log_id()).0, 1);
        let fits = packs(&objects, size);
        (fits.pack_stream(&node.store, STREAM, 0, 1000, false).await).unwrap();
        assert_eq!(fits.stats.too_large.load(Relaxed), 0);
        assert_eq!(node.store.packed(&log_id()).0, 2);
        assert_eq!(stored(&fits), [(1, 0..1), (2, 0..2)]);
    }

    /// Why: an object is written once by name. A second node that packs the same log must
    /// find the first one's object (a HEAD) and write nothing, and a PUT of the same name
    /// that races it must leave the first object as it is: a node may already have dropped
    /// its batches on it.
    #[tokio::test]
    async fn a_pack_is_written_once_by_name() {
        let objects: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let (mut a, mut b) = (Node::new(&objects), Node::new(&objects));
        assert!(a.take(0, 100) && b.take(0, 100));
        assert_eq!(a.packs.put_log(&a.store, &log_id()).await.unwrap(), Some(1));
        let first = objects.get(&a.packs.path(&log_id(), 1)).await.unwrap();
        let first = first.bytes().await.unwrap();
        assert_eq!(a.packs.stats.bytes.load(Relaxed), first.len() as u64);
        assert_eq!(b.packs.put_log(&b.store, &log_id()).await.unwrap(), Some(1));
        assert_eq!(
            b.packs.stats.bytes.load(Relaxed),
            0,
            "seen, not written again"
        );
        b.packs
            .put(&log_id(), 1, b"another node's".to_vec())
            .await
            .unwrap();
        let now = objects.get(&a.packs.path(&log_id(), 1)).await.unwrap();
        assert!(now.bytes().await.unwrap() == first);
    }

    /// Why: a name in the store is not the session. A store can answer a PUT and hold
    /// nothing under the name (a file store that lost power; an object cut short), and a
    /// node that dropped its batches for the name alone has lost them: its own PUT's, an
    /// object it finds there, or one it sees listed (review finding 1; Packs.tla, Reads).
    #[tokio::test]
    async fn an_object_that_does_not_read_is_no_pack() {
        let objects: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let mut node = Node::new(&objects);
        assert!(node.take(0, 100));
        // its own PUT, answered, with nothing under the name
        node.packs.faults.lock().tear = true;
        assert!(node.packs.put_log(&node.store, &log_id()).await.is_err());
        // found there by the next pass, and by another node's
        assert!(node.packs.put_log(&node.store, &log_id()).await.is_err());
        Packs::trim(&node.store, STREAM, 0, 1000);
        assert_eq!(node.store.packed(&log_id()), (0, 0));
        assert_eq!(
            node.read(false).unwrap().len(),
            1,
            "the node keeps its batch"
        );
        // (what `Store::adopt` would not take is not asked for: the torn name to 1, which
        // the node holds the log to)
        assert_eq!(node.packs.adopt(&node.store, STREAM).await.unwrap(), 0);
        // listed to past what a node holds: not taken, and the node's batches stay
        let empty = bytes::Bytes::new();
        (objects
            .put(&node.packs.path(&log_id(), 3), empty.into())
            .await)
            .unwrap();
        assert!(node.packs.adopt(&node.store, STREAM).await.is_err());
        assert_eq!(node.store.packed(&log_id()), (0, 0));
        assert_eq!(node.read(false).unwrap().len(), 1);
        assert_eq!(node.packs.stats.adopted.load(Relaxed), 0);
        // nor is a deleted log's object asked for; one deleted below its own epoch is live
        node.store.set_floor(STREAM, EPOCH + 1);
        assert_eq!(node.packs.adopt(&node.store, STREAM).await.unwrap(), 0);
        let objects: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let (mut a, b) = (Node::new(&objects), Node::new(&objects));
        assert!(a.take(0, 100));
        (a.packs.pack_stream(&a.store, STREAM, 0, 1000, false).await).unwrap();
        b.store.set_floor(STREAM, EPOCH);
        assert_eq!(b.packs.adopt(&b.store, STREAM).await.unwrap(), 1);
        assert_eq!(b.packs.stats.adopted.load(Relaxed), 1);
        assert_eq!(b.read(false).unwrap().len(), 1);
    }

    /// Why: a class that packed, stopped and packs again leaves a log with a pack to 1 and
    /// its batches dropped by age to 2: what follows cannot be joined to the old object
    /// without a hole, and an object with a hole reads on no node. The log is not packed,
    /// and the node keeps what it holds of it (review finding 1b; Packs.tla, Whole).
    #[tokio::test]
    async fn a_log_trimmed_past_its_pack_is_not_packed_with_a_hole() {
        let objects: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let mut node = Node::new(&objects);
        assert!(node.take(0, 100));
        (node
            .packs
            .pack_stream(&node.store, STREAM, 0, 1000, false)
            .await)
            .unwrap();
        Packs::trim(&node.store, STREAM, 0, 1000);
        assert!(node.take(1, 2000) && node.take(2, 5000));
        // the class does not pack for a while: its age limit takes batch 1
        assert_eq!(node.store.trim_stream(STREAM, None, Some(1000), 5500), 1);
        assert_eq!(node.store.packed(&log_id()), (1, 2));
        let e = node.packs.put_log(&node.store, &log_id()).await;
        assert!(format!("{e:?}").contains("a hole"), "{e:?}");
        Packs::trim(&node.store, STREAM, 0, 9000);
        assert_eq!(node.store.packed(&log_id()), (1, 2), "not packed");
        let id = BatchId {
            log: log_id(),
            first_seq: 2,
        };
        assert!(node.store.get(&id).is_some(), "the node keeps batch 2");
        assert_eq!(
            stored(&node.packs),
            [(1, 0..1)],
            "and no object with a hole"
        );
    }

    /// Why: a retention pass packs a stream's logs in the same order every time. One that
    /// cannot be packed (its name in the store holds nothing that reads) must not stop
    /// those after it, pass after pass, while the disk fills: it is counted and passed
    /// over. Only the store's own failure ends a pass, which would otherwise wait a
    /// deadline for every log (review finding 4).
    #[tokio::test]
    async fn a_log_that_does_not_pack_is_passed_over_and_a_store_away_ends_the_pass() {
        let objects: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let mut node = Node::new(&objects);
        // a log on each side of the good one, whatever the order
        let bad = ["a", "z"].map(|w| LogId {
            writer: w.into(),
            ..log_id()
        });
        for log in &bad {
            let b = Batch::encode(log, 0, &[(0, &b"x"[..])]).unwrap();
            assert!(node.take_batch(Batch::parse(b).unwrap(), 100));
            let empty = bytes::Bytes::new();
            (objects.put(&node.packs.path(log, 1), empty.into()).await).unwrap();
        }
        assert!(node.take(0, 100));
        let pass = node
            .packs
            .pack_stream(&node.store, STREAM, 0, 1000, false)
            .await;
        assert!(pass.is_ok(), "{pass:?}");
        assert_eq!(node.packs.stats.failures.load(Relaxed), 2);
        assert_eq!(node.store.packed(&log_id()).0, 1, "the good one is packed");
        assert_eq!(node.store.packed(&bad[0]).0, 0);
        // the store away: the first log's failure is the pass's
        assert!(node.take(1, 100));
        node.packs.faults.lock().down = true;
        let pass = node
            .packs
            .pack_stream(&node.store, STREAM, 0, 1000, false)
            .await;
        assert!(pass.is_err());
        assert_eq!(node.packs.stats.failures.load(Relaxed), 3);
    }

    /// Why: a pack is found again by the name `path` writes, and by no other. An object
    /// someone left under "05" or "+5" is no pack to 5: taken for one, a node would look
    /// for the log at a name that holds nothing (review finding 5).
    #[tokio::test]
    async fn only_a_name_as_it_is_written_is_a_pack_s() {
        let objects: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let mut node = Node::new(&objects);
        assert!(node.take(0, 100));
        (node
            .packs
            .pack_stream(&node.store, STREAM, 0, 1000, false)
            .await)
            .unwrap();
        let named = node.packs.path(&log_id(), 1);
        let of_writer = Path::from("packs/acme_2Fsession/agent_2F1");
        for (epoch, k) in [
            ("7", "01"),
            ("7", "+1"),
            ("07", "1"),
            ("+7", "1"),
            ("7", "1x"),
        ] {
            let other = of_writer.clone().join(epoch).join(k);
            (objects.put(&other, b"x"[..].into()).await).unwrap();
        }
        let listed = node.packs.list(STREAM).await.unwrap();
        assert_eq!(listed, [(log_id(), 1, named)]);
    }

    /// Why: a stream's listing takes as long as the stream holds packs, and a delete waits
    /// on it (`epochs`, Ask). The deadline is a page's, as the archive's (`Dest::list`): a
    /// store that answers every page in time is listed whole, however many pages.
    #[tokio::test(start_paused = true)]
    async fn a_listing_of_many_pages_each_in_time_is_not_given_up() {
        use object_store::throttle::{ThrottleConfig, ThrottledStore};
        let memory = object_store::memory::InMemory::new();
        let wait = ThrottleConfig {
            wait_list_per_entry: Duration::from_millis(40),
            ..Default::default()
        };
        let objects: Arc<dyn ObjectStore> = Arc::new(ThrottledStore::new(memory, wait));
        let packs = Packs::new(objects.clone(), Path::from("packs"), 100, 1 << 20);
        for k in 1..=5 {
            (objects
                .put(&packs.path(&log_id(), k), b"x"[..].into())
                .await)
                .unwrap();
        }
        assert_eq!(packs.epochs(STREAM).await.unwrap(), [EPOCH; 5]);
    }

    /// Why: a pack of tens of megabytes takes its thread for as long as it is compressed
    /// or decoded, and that thread is one of the runtime's, where appends are served. The
    /// thread's other tasks must be handed on first: here one worker, a task that ticks,
    /// and work that takes the thread for a while (review finding 7).
    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn coding_a_pack_does_not_hold_the_runtime_s_thread() {
        let ticks = Arc::new(AtomicU64::new(0));
        let t = ticks.clone();
        let ticker = tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_millis(1)).await;
                t.fetch_add(1, Relaxed);
            }
        });
        // on the worker, as the node's passes and reads are
        let t = ticks.clone();
        let work = tokio::spawn(async move {
            let at = t.load(Relaxed);
            heavy(|| std::thread::sleep(Duration::from_millis(300)));
            t.load(Relaxed) - at
        });
        let ticked = work.await.unwrap();
        ticker.abort();
        assert!(ticked > 0, "nothing else ran meanwhile");
    }

    /// Why: a file store answers a PUT from the page cache unless told to sync, and the
    /// node drops its batches on that answer: after a power loss the name holds nothing.
    /// The node's file store syncs the object and its directories before it answers, as a
    /// remote store does ("Ack means durable"; review finding 1a).
    #[test]
    fn a_file_store_syncs_what_it_answers_for() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = format!(r#"{{"url": "file://{}"}}"#, dir.path().display());
        let packs = Packs::open(&serde_json::from_str(&cfg).unwrap()).unwrap();
        assert!(format!("{:?}", packs.store).contains("fsync: true"));
    }

    /// Why: the packs and the archive open their stores by one function, from a URL an
    /// operator wrote: the prefix after the bucket is where the objects go (two clusters,
    /// or the packs and the archive, share a bucket by it), and a URL that names no store
    /// stops the node at its start.
    #[tokio::test]
    async fn a_store_is_opened_by_its_url_with_its_prefix() {
        let none = BTreeMap::new();
        let (store, prefix) = open_store("memory:///cluster-a/packs", &none).unwrap();
        assert_eq!(prefix.as_ref(), "cluster-a/packs");
        let name = prefix.clone().join("x");
        store
            .put(&name, Bytes::from_static(b"object").into())
            .await
            .unwrap();
        assert_eq!(
            store.get(&name).await.unwrap().bytes().await.unwrap(),
            "object"
        );
        let options = BTreeMap::from([("aws_region".to_string(), "eu-central-1".to_string())]);
        let (_, prefix) = open_store("s3://bucket/precog/archive", &options).unwrap();
        assert_eq!(prefix.as_ref(), "precog/archive");
        for bad in ["not a url", "gopher://x/y"] {
            let e = open_store(bad, &none).err().unwrap();
            assert!(format!("{e:#}").contains(bad), "{e:#}");
        }
    }

    /// The model's counterexample to a pointer set for a name (MC_packs_no_reads.cfg), on
    /// the code: a PUT answered for an object that holds nothing, recorded, the batches
    /// dropped, and a read.
    #[tokio::test]
    async fn a_torn_put_is_not_recorded() {
        use Op::*;
        let ops = [
            Take(0, false),
            Take(1, false),
            Put(0, true),
            Arrive(0, true),
            Done(0, false),
            Trim(0),
            Read(0),
            Pass(1),
            Trim(1),
        ];
        run(ops.into(), [true; NODES], false).unwrap();
    }

    /// Why: a pointer that does not take is not a delete. A packer that cannot record its
    /// pack (the stream's summary does not read; the log is none this node holds) must
    /// leave the object where it is: another node, or this one before, may have dropped
    /// its batches for it (review finding 2; Packs.tla, Sure).
    #[tokio::test]
    async fn a_pointer_that_does_not_take_removes_no_object() {
        let objects: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let mut node = Node::new(&objects);
        assert!(node.take(0, 100));
        (node
            .packs
            .pack_stream(&node.store, STREAM, 0, 1000, false)
            .await)
            .unwrap();
        Packs::trim(&node.store, STREAM, 0, 1000);
        // the stream out of RAM, and its summary unreadable
        node.store.checkpoint().unwrap();
        let none = Dormancy {
            idle_ms: 0,
            budget: 0,
        };
        node.store.evict(none, 0);
        assert!(!node.store.in_ram(STREAM));
        node.store.db_for_test().set_failpoint(Some("summary:read"));
        let done = node.packs.finish_log(&node.store, &log_id(), 1).await;
        node.store.db_for_test().set_failpoint(None);
        assert!(done.is_err(), "{done:?}");
        assert_eq!(stored(&node.packs), [(1, 0..1)]);
        assert_eq!(node.read(false).unwrap().len(), 1, "and the session reads");
        // a log the node holds nothing of: no delete either
        let other = Node::new(&objects);
        assert!(
            other
                .packs
                .finish_log(&other.store, &log_id(), 1)
                .await
                .is_err()
        );
        assert_eq!(stored(&node.packs), [(1, 0..1)]);
        // deleted: that is what removes it
        node.store.set_floor(STREAM, EPOCH + 1);
        let done = node.packs.finish_log(&node.store, &log_id(), 1).await;
        assert!(matches!(done, Ok(false)), "{done:?}");
        assert!(stored(&node.packs).is_empty());
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(512))]

        /// Why: a pack takes a session off every node's disk, so the object must be there
        /// and whole before any node drops a batch, whatever fails in between; and a delete
        /// must leave nothing behind in a store no retention reaches. Packs.tla says which
        /// rules that takes (Confirm, Whole, Floor, Recheck, Listed); this holds the code to
        /// them in every order the steps can take.
        #[test]
        fn packing_loses_nothing_serves_nothing_deleted_and_leaves_nothing(ops in ops(), answers: [bool; NODES]) {
            let rt = tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap();
            rt.block_on(async { run(ops, answers, false) })?;
        }

        /// Why: a plain class's log is packed in ranges (#28), each from the node's pointer,
        /// so every range's object must be there and read before a node drops its batches,
        /// a reader must find each sequence in the object that holds it, and a delete must
        /// leave no range behind. PackRanges says which rules that takes (From, Lookup,
        /// Floor, Recheck, Restart); this holds the code to them in every order.
        #[test]
        fn packing_in_ranges_loses_nothing_serves_nothing_deleted_and_leaves_nothing(ops in ops(), answers: [bool; NODES]) {
            let rt = tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap();
            rt.block_on(async { run(ops, answers, true) })?;
        }
    }
}
