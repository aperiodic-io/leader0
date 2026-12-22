//! Broker-side dedup: drops an event whose dedup key was seen within the window on this node.
//!
//! One map per stream from a key's 64-bit digest (`xxh3(key)` seeded by the stream) to the second
//! it was last seen: one lookup per event (a new id, the common case, misses once instead of once
//! per generation). It is std's SwissTable with the digest as its own hash. Expired entries count
//! as absent and are dropped in one pass every quarter window. Chosen by measurement
//! (`results/dedup.md` and the broker profile in bench/compare: open addressing at 7/8 load, then
//! three generations of sets, cost 22% and 11% of a node's CPU). A node that only replicates a
//! stream appends the origin's kept ids and indexes them in slices between appends
//! (`Dedup::index`), the rest at the stream's next check. At
//! `max_entries` the oldest quarter goes: the window shortens instead of memory growing
//! (`effective_window_s` reports it). Seconds are `Clock`'s, which a wall clock set back or
//! forward does not move, and an index never lets its second run back.
//!
//! An id is its 64-bit digest and nothing else: two ids whose digests are equal within the
//! window are one (a new id collides with probability about n / 2^64 against n kept). The seed
//! is the stream's name hashed by the node's secret (`secret`), so no producer can craft
//! two ids of one digest. Two nodes' digests of one id differ: a chance collision may drop an
//! event on one node and not on another (n / 2^64), and a digest means nothing off its node.

use std::collections::{HashMap, VecDeque};
use std::hash::{BuildHasherDefault, Hasher};

/// The digest is already xxh3: hash it no further.
#[derive(Default)]
struct Pass(u64);

impl Hasher for Pass {
    fn finish(&self) -> u64 {
        self.0
    }
    fn write(&mut self, _: &[u8]) {
        unreachable!("only u64 keys")
    }
    fn write_u64(&mut self, x: u64) {
        self.0 = x;
    }
}

/// An entry's claim was acknowledged where it was taken (`Dedup::confirm`): only such a claim
/// drops an event (rule `drop_acked_only`).
const CONFIRMED: u32 = 1 << 31;
/// An entry claimed by the batch being checked (`Dedup::check`, cleared before it returns).
const MINE: u32 = 1 << 30;
/// An entry recorded (a replica's copy, repair, a restart's rebuild), not claimed by a batch
/// this node accepted: no ack confirms it (`Dedup::confirm`), even one whose claim it took the
/// place of (released, expired or capped first).
const RECORDED: u32 = 1 << 29;
/// An entry's second (`rel`), plus one.
const SECOND: u32 = RECORDED - 1;

pub struct Dedup {
    window_s: u64,
    max_entries: usize,
    /// digest -> the second it was last seen (`rel`), plus one, and `CONFIRMED`; an entry past
    /// the window counts as absent
    seen: HashMap<u64, u32, BuildHasherDefault<Pass>>,
    /// recorded (replicated) digests not yet indexed, with their second (`rel`) (a deque:
    /// dropping its oldest quarter at the cap moves nothing)
    pending: VecDeque<(u64, u32)>,
    /// recorded ids a step met as another batch's claim (not yet recorded over): left for the next
    /// `check`, as a `confirm` between them must still reach the claim (`Dedup::index`)
    deferred: Vec<(u64, u32)>,
    /// whether `Streams::dirty` holds this stream's name (once, however many records)
    queued: bool,
    swept_s: u64,
    /// the oldest second any kept entry may carry (the window, or less after the cap bit)
    oldest_s: u64,
    /// when this index first saw an id
    started_s: Option<u64>,
    /// the newest second it saw an id
    last_s: u64,
    /// Ids its own cap dropped within the window (`Streams::counted` adds them up)
    capped: u64,
}

/// One index per stream (a node accepts some streams and replicates others; a replica only
/// records, so the cost of indexing lands where the stream is accepted). `max_entries` is per
/// stream, as the fork's cap is per partition.
pub struct Streams {
    window_s: u64,
    k: usize,
    max_entries: usize,
    by_stream: std::collections::HashMap<String, Dedup>,
    /// Streams that held no recorded id and now do, oldest first (`index` walks these, not
    /// every stream; one whose ids a check took is skipped when its turn comes).
    dirty: VecDeque<String>,
    /// `dedup_max_total_entries`: the ids every stream keeps, at most (`capped`).
    max_total: usize,
    /// What they keep (`len`), kept as they change: a sum over the streams per check would
    /// be a walk of every stream per batch.
    total: usize,
    /// The passes the cap made.
    squeezes: u64,
    /// Ids the cap dropped: (shortening the windows, of the current second): `/metrics`'
    /// `leader0_dedup_capped_ids_total`. The second's are the loud ones: past them a resend of
    /// a dropped stream's event within the second is no duplicate.
    pub capped: (u64, u64),
    /// When the cap last warned that it dropped a second's ids (once a minute at most).
    warned_s: Option<u64>,
    /// When a stream's own cap last warned that it shortened the stream's window.
    warned_window_s: Option<u64>,
    /// the newest second any call named (`now`)
    high_s: u64,
}

impl Streams {
    pub fn new(window_s: u64, k: usize, max_entries: usize) -> Streams {
        Streams {
            window_s,
            k,
            max_entries,
            by_stream: Default::default(),
            dirty: VecDeque::new(),
            max_total: usize::MAX,
            total: 0,
            squeezes: 0,
            capped: (0, 0),
            warned_s: None,
            warned_window_s: None,
            high_s: 0,
        }
    }

    /// At most `max_total` ids across the streams: past it every stream's oldest quarter goes.
    pub fn capped(mut self, max_total: usize) -> Streams {
        self.max_total = max_total;
        self
    }

    /// The second to work at: never before one already seen, whatever clock the caller read (the
    /// node passes `Clock`'s, which cannot step; an index handed a stepped one holds its window
    /// at the newest second it saw rather than store ids under seconds the window has passed).
    fn now(&mut self, now_s: u64) -> u64 {
        self.high_s = self.high_s.max(now_s);
        self.high_s
    }

    fn of(&mut self, stream: &str) -> &mut Dedup {
        if !self.by_stream.contains_key(stream) {
            self.by_stream.insert(
                stream.to_string(),
                Dedup::new(self.window_s, self.k, self.max_entries),
            );
        }
        self.by_stream.get_mut(stream).unwrap()
    }

    pub fn check(&mut self, stream: &str, digests: &[u64], now_s: u64, dup: &mut Vec<bool>) {
        let now_s = self.now(now_s);
        self.counted(stream, now_s, |d| d.check(digests, now_s, dup))
    }

    pub fn record(&mut self, stream: &str, digests: &[u64], now_s: u64) {
        let now_s = self.now(now_s);
        if !digests.is_empty() && !self.of(stream).queued {
            self.of(stream).queued = true;
            self.dirty.push_back(stream.to_string());
        }
        self.counted(stream, now_s, |d| d.record(digests, now_s))
    }

    /// `Dedup::record_acked` of the stream's index.
    pub fn record_acked(&mut self, stream: &str, digests: &[u64], now_s: u64) {
        let now_s = self.now(now_s);
        self.counted(stream, now_s, |d| d.record_acked(digests, now_s))
    }

    /// `Dedup::confirm` of the stream's index: the batch that claimed these ids was
    /// acknowledged.
    pub fn confirm(&mut self, stream: &str, digests: &[u64]) {
        if let Some(d) = self.by_stream.get_mut(stream) {
            d.confirm(digests);
        }
    }

    /// `f` on the stream's index, its change counted in `total`, then the cross-stream cap: past
    /// it every stream's oldest quarter goes, again until the ids are within it. What is left
    /// past it is the current second's: the largest streams' indexes go whole, down to three
    /// quarters of the cap (a release node takes millions of ids a second, so a second's were
    /// no bound). A stream whose index went holds no id of that second: a resend of one of its
    /// events then is not a duplicate (dedup ids are best effort past the cap; a batch's
    /// identity still makes its byte-identical retry one, `Store::reserve`).
    fn counted(&mut self, stream: &str, now_s: u64, f: impl FnOnce(&mut Dedup)) {
        let max_entries = self.max_entries;
        let d = self.of(stream);
        let (before, cut) = (d.len(), d.capped);
        f(d);
        let (after, cut) = (d.len(), d.capped - cut);
        let window = d.effective_window_s(now_s);
        self.total = self.total + after - before;
        // the stream's own cap: counted as the cross-stream cap's are, and said once a minute
        self.capped.0 += cut;
        if cut > 0 && self.warned_window_s.is_none_or(|t| t + 60 <= now_s) {
            self.warned_window_s = Some(now_s);
            tracing::warn!(
                "dedup: {stream} past dedup_max_entries ({max_entries}): its window is {window} s \
                 of {} s, a resend from before then is stored again \
                 (leader0_dedup_capped_ids_total{{dropped=\"window\"}})",
                self.window_s
            );
        }
        while self.total > self.max_total {
            self.squeezes += 1;
            let mut old = false;
            for d in self.by_stream.values_mut() {
                old |= d.squeeze(now_s);
            }
            let left = self.len();
            self.capped.0 += (self.total - left) as u64;
            self.total = left;
            if !old && self.total > self.max_total {
                let mut by_size: Vec<(usize, String)> = (self.by_stream.iter())
                    .map(|(k, d)| (d.len(), k.clone()))
                    .collect();
                by_size.sort_unstable_by(|a, b| b.cmp(a));
                let to = self.max_total - self.max_total / 4;
                for (n, k) in by_size {
                    if self.total <= to {
                        break;
                    }
                    self.by_stream.remove(&k);
                    self.total -= n;
                    self.capped.1 += n as u64;
                }
                if self.warned_s.is_none_or(|t| t + 60 <= now_s) {
                    self.warned_s = Some(now_s);
                    tracing::warn!(
                        "dedup: past dedup_max_total_entries ({}) within one second; streams' ids \
                         dropped, {} so far: dedup ids are best effort within the second \
                         (leader0_dedup_capped_ids_total)",
                        self.max_total,
                        self.capped.1
                    );
                }
            }
        }
    }

    /// Indexes up to `budget` recorded ids across the streams that hold some (`Dedup::index`),
    /// each stream's change counted as `record`'s is. Returns how many it indexed; the node calls
    /// it between appends, in slices, so no append waits on a stream's recorded ids.
    pub fn index(&mut self, budget: usize, now_s: u64) -> usize {
        let now_s = self.now(now_s);
        // (a stream visited counts against the budget as an id does: stale names, of streams
        // a check emptied or a sweep dropped, are no unbounded walk under the lock)
        let (mut done, mut visits) = (0, 0);
        while done < budget && visits < budget {
            let Some(name) = self.dirty.pop_front() else {
                break;
            };
            visits += 1;
            let mut n = 0;
            let mut left = false;
            if self.by_stream.contains_key(&name) {
                self.counted(&name, now_s, |d| {
                    n = d.index(budget - done, now_s);
                    left = !d.pending.is_empty();
                    d.queued = left;
                });
            }
            done += n;
            if left {
                self.dirty.push_front(name);
            }
        }
        done
    }

    /// Forgets these ids of the stream: the batch that claimed them lies past a gap of an
    /// older epoch of its writer and is never read (the DedupGap model's `release`).
    pub fn release(&mut self, stream: &str, digests: &[u64]) {
        if let Some(d) = self.by_stream.get_mut(stream) {
            let before = d.len();
            d.release(digests);
            self.total -= before - d.len();
        }
    }

    /// Forgets the stream's ids (it was deleted: an event of the new stream of its name is no
    /// duplicate of one of the old).
    pub fn forget(&mut self, stream: &str) {
        if let Some(d) = self.by_stream.remove(stream) {
            self.total -= d.len();
        }
    }

    pub fn len(&self) -> usize {
        self.by_stream.values().map(Dedup::len).sum()
    }

    /// Streams with an index.
    pub fn streams(&self) -> usize {
        self.by_stream.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Whether a step has recorded ids to visit (a stream's, maybe already taken by a check).
    pub fn has_recorded(&self) -> bool {
        !self.dirty.is_empty()
    }

    /// Ids indexed (by a check or a step), and recorded and not indexed yet (a replica's).
    pub fn entries(&self) -> (u64, u64) {
        (self.by_stream.values()).fold((0, 0), |(i, p), d| {
            (
                i + d.seen.len() as u64,
                p + (d.pending.len() + d.deferred.len()) as u64,
            )
        })
    }

    /// What the indexes have allocated, about: their maps' and deques' capacity (what they hold
    /// on to), not their length.
    pub fn memory_bytes(&self) -> u64 {
        let entry = std::mem::size_of::<(u64, u32)>();
        (self.by_stream.iter())
            .map(|(name, d)| {
                // a map slot is an entry and a control byte
                name.capacity()
                    + std::mem::size_of::<Dedup>()
                    + d.seen.capacity() * (entry + 1)
                    + d.pending.capacity() * entry
                    + d.deferred.capacity() * entry
            })
            .sum::<usize>() as u64
    }

    /// Drops the index of every stream that saw no id within the window: none of its ids can
    /// be a duplicate any more, so an idle (dormant) stream holds no RAM for them.
    pub fn sweep(&mut self, now_s: u64) {
        let now_s = self.now(now_s);
        let w = self.window_s;
        self.by_stream.retain(|_, d| d.last_s + w >= now_s);
        self.by_stream.shrink_to_fit(); // the map keeps its capacity otherwise
        self.total = self.len();
    }

    /// The shortest window any stream remembers now.
    pub fn effective_window_s(&self, now_s: u64) -> u64 {
        self.by_stream
            .values()
            .map(|d| d.effective_window_s(now_s))
            .min()
            .unwrap_or(0)
    }
}

/// A key's digest within its stream.
pub fn digest(stream_seed: u64, key: &[u8]) -> u64 {
    xxhash_rust::xxh3::xxh3_64_with_seed(key, stream_seed)
}

/// A stream's seed on this node: its name hashed by the node's secret.
pub fn stream_seed(stream: &str) -> u64 {
    stream_seed_by(secret(), stream)
}

/// A stream's seed under `secret`.
pub fn stream_seed_by(secret: u64, stream: &str) -> u64 {
    xxhash_rust::xxh3::xxh3_64_with_seed(stream.as_bytes(), secret)
}

static SECRET: std::sync::OnceLock<u64> = std::sync::OnceLock::new();

/// This node's dedup secret: drawn at random at its start, held in memory and nowhere else (the
/// Seed model's `secret`). Every digest of a dedup id stays in this node's memory (a replica
/// and a repair record a batch's ids by their own digests of its keys, the window is rebuilt from
/// the log at each start), so no other node needs it, and no producer can compute it. A feature
/// that sends or stores a digest needs a seed shared instead (spec/README.md, Not verified).
pub fn secret() -> u64 {
    use std::hash::BuildHasher;
    *SECRET.get_or_init(|| std::hash::RandomState::new().hash_one(0u8))
}

/// Tests: `secret` is `s` from here, if none was drawn yet (one process holds one, whatever
/// nodes it opens). Whether it was set.
#[cfg(any(test, feature = "test-util"))]
pub fn fix_secret(s: u64) -> bool {
    SECRET.set(s).is_ok()
}

impl Dedup {
    /// Remembers ids for `window_s`, at most `max_entries` of them. (`_k` is kept for callers
    /// that tuned the old generations; one map with a timestamp per id needs no generations.)
    pub fn new(window_s: u64, _k: usize, max_entries: usize) -> Dedup {
        assert!(window_s > 0);
        Dedup {
            window_s,
            max_entries,
            seen: HashMap::default(),
            pending: VecDeque::new(),
            deferred: Vec::new(),
            queued: false,
            swept_s: 0,
            oldest_s: 0,
            started_s: None,
            last_s: 0,
            capped: 0,
        }
    }

    /// Every quarter window, drops expired entries in one pass; at the cap, the oldest quarter
    /// of what is kept too (the window shortens instead of memory growing).
    fn sweep(&mut self, now_s: u64) {
        // the cap raises the floor at most to the current second: past it nothing would be a
        // duplicate. Limitation: within one second the cap is soft (that second's ids are all
        // kept); evict within a second (per-entry order) if a single second can outgrow memory
        let full = self.seen.len() > self.max_entries && self.oldest_s < now_s;
        if !full && now_s < self.swept_s + (self.window_s / 4).max(1) {
            return;
        }
        let window_start = now_s.saturating_sub(self.window_s);
        self.oldest_s = self.oldest_s.max(window_start);
        if full {
            // from the oldest second it holds, as `squeeze`: a burst holds seconds of a window
            // of minutes, and a step through seconds that hold no id takes nothing
            if let Some(r) = self.seen.values().map(|&t| (t & SECOND) - 1).min() {
                self.oldest_s = self.oldest_s.max(self.abs(r));
            }
            if self.oldest_s < now_s {
                self.oldest_s += ((now_s - self.oldest_s) / 4).max(1);
            }
        }
        let (oldest, floor) = (self.rel(self.oldest_s), self.rel(window_start));
        let mut capped = 0;
        self.seen.retain(|_, t| {
            // (kept as second + 1; one past the window's start goes by the cap)
            let t = *t & SECOND;
            capped += (t <= oldest && t > floor) as u64;
            t > oldest
        });
        self.capped += capped;
        self.swept_s = now_s;
    }

    /// The cross-stream cap (`Streams::capped`): the oldest quarter of what it keeps goes, as
    /// at its own cap (the current second's never). Whether it kept anything older than now.
    fn squeeze(&mut self, now_s: u64) -> bool {
        self.oldest_s = self.oldest_s.max(now_s.saturating_sub(self.window_s));
        // from the oldest second it holds: a step through seconds that hold no id takes
        // nothing, and the cap's loop took one a pass (a new index starts at 0: ~23 empty
        // passes for each, every time the cap bit)
        let held = (self.seen.values().map(|&t| (t & SECOND) - 1))
            .chain(self.pending.iter().map(|e| e.1))
            .chain(self.deferred.iter().map(|e| e.1))
            .min();
        if let Some(r) = held {
            self.oldest_s = self.oldest_s.max(self.abs(r));
        }
        if self.oldest_s < now_s {
            self.oldest_s += ((now_s - self.oldest_s) / 4).max(1);
        }
        let oldest = self.rel(self.oldest_s);
        self.seen.retain(|_, t| *t & SECOND > oldest); // (kept as second + 1)
        self.pending.retain(|e| e.1 >= oldest);
        self.deferred.retain(|e| e.1 >= oldest);
        // what the cap takes is given back: a map keeps its capacity otherwise, and the
        // streams' emptied maps held what the cap was to bound (4,000 streams of 2,000 ids:
        // 240 MB of slots for no id)
        if self.seen.len() < self.seen.capacity() / 4 {
            self.seen.shrink_to_fit();
        }
        if self.pending.len() < self.pending.capacity() / 4 {
            self.pending.shrink_to_fit();
        }
        self.oldest_s < now_s
    }

    /// For each digest in order: is it a duplicate, of a claim confirmed acknowledged within
    /// the window or of an earlier event of this batch? The others are claimed by this batch,
    /// unconfirmed until its ack (`confirm`): an event dropped against a batch that is then
    /// lost is lost with it, and a second copy is a duplicate, never a loss (rule
    /// `drop_acked_only`, the Replication model in crates/models/src/mesh_a.rs, `Claim::Acked`).
    pub fn check(&mut self, digests: &[u64], now_s: u64, dup: &mut Vec<bool>) {
        let now_s = now_s.max(self.last_s); // (a clock stepped back: time does not run back)
        self.started_s.get_or_insert(now_s);
        self.last_s = self.last_s.max(now_s);
        // what this node recorded as a replica: claims that never drop, a confirmed one kept
        // while it is live (one past the window is no claim: taken as a sweep would have
        // taken it first, or the answer to a later confirm hung on whether one had)
        let live = self.rel(self.oldest_s.max(now_s.saturating_sub(self.window_s)));
        for (h, t) in std::mem::take(&mut self.deferred) {
            self.absorb(h, t, live);
        }
        for i in 0..self.pending.len() {
            let (h, t) = self.pending[i];
            self.absorb(h, t, live);
        }
        self.pending.clear();
        self.sweep(now_s);
        dup.clear();
        let oldest = self.rel(self.oldest_s.max(now_s.saturating_sub(self.window_s)));
        let now = self.rel(now_s) + 1;
        let mut mine = false;
        for &h in digests {
            // one probe: a new id (the common case) is inserted where the lookup ended
            let t = self.seen.entry(h).or_insert(0); // stored as second + 1: 0 is never seen
            // (second + 1: 0, never seen, is past any window)
            let seen = *t & SECOND > oldest && *t & (CONFIRMED | MINE) != 0;
            if !seen {
                *t = now | MINE;
                mine = true;
            }
            dup.push(seen);
        }
        if mine {
            for (h, _) in digests.iter().zip(dup.iter()).filter(|(_, d)| !**d) {
                if let Some(t) = self.seen.get_mut(h) {
                    *t &= !MINE;
                }
            }
        }
    }

    /// The batch that claimed these ids here was acknowledged (its fan-out reached its copies):
    /// from now on a later copy of one within the window is a duplicate. An id the window no
    /// longer holds (released, expired, capped) stays out.
    pub fn confirm(&mut self, digests: &[u64]) {
        for h in digests {
            if let Some(t) = self.seen.get_mut(h).filter(|t| **t & RECORDED == 0) {
                *t |= CONFIRMED;
            }
        }
    }

    /// Records digests without asking (replicated copies, a restart's rebuild): appended, and
    /// indexed by `index`'s steps, or by the next `check` if they have not reached them.
    pub fn record(&mut self, digests: &[u64], now_s: u64) {
        let now_s = now_s.max(self.last_s);
        self.started_s.get_or_insert(now_s);
        self.last_s = self.last_s.max(now_s);
        // a node that only replicates the stream never checks it: what the window no longer
        // holds goes here, oldest first (pending is in recording order)
        let (floor, now) = (
            self.rel(now_s.saturating_sub(self.window_s)),
            self.rel(now_s),
        );
        while self.pending.front().is_some_and(|e| e.1 < floor) {
            self.pending.pop_front();
        }
        if self.len() >= self.max_entries {
            // (the indexed count too: a step moves ids to the map, and the cap holds both)
            // the oldest quarter goes and the window shortens past it (as `sweep` does at the
            // cap), but never this second's ids: within a second the cap is soft there too
            let n = (self.pending.len() / 4).min(self.pending.partition_point(|e| e.1 < now));
            if n > 0 {
                let t = self.abs(self.pending[n - 1].1);
                self.pending.drain(..n);
                self.oldest_s = self.oldest_s.max(t + 1);
                self.capped += n as u64;
            }
        }
        self.pending.extend(digests.iter().map(|&h| (h, now)));
    }

    /// Indexes up to `budget` of the oldest recorded ids, as the next `check` would, so that
    /// check (and `release`'s scan) finds little left: what a replica recorded is indexed in
    /// slices between appends, none of them a stall under the dedup lock. Past the window an id
    /// is dropped, not indexed, and the index sweeps as a check does (a replica-only stream
    /// is never checked). Returns how many it indexed. Oldest first, so an id recorded twice
    /// keeps its newest second, as in `check`.
    pub fn index(&mut self, budget: usize, now_s: u64) -> usize {
        let now_s = now_s.max(self.last_s);
        let floor = self.rel(now_s.saturating_sub(self.window_s));
        while self.pending.front().is_some_and(|e| e.1 < floor) {
            self.pending.pop_front();
        }
        let n = budget.min(self.pending.len());
        let live = self.rel(self.oldest_s.max(now_s.saturating_sub(self.window_s)));
        let slice: Vec<(u64, u32)> = self.pending.drain(..n).collect();
        for (h, t) in slice {
            // (an id another batch claimed here waits for the check: a `confirm` before it
            // reaches that claim, and a recorded entry would turn it away)
            match self.seen.get(&h) {
                Some(&e) if e != 0 && e & RECORDED == 0 => self.deferred.push((h, t)),
                _ => self.absorb(h, t, live),
            }
        }
        self.deferred.retain(|e| e.1 >= floor);
        if self.pending.len() < self.pending.capacity() / 4 {
            self.pending.shrink_to_fit(); // (what a drain leaves held goes back)
        }
        self.sweep(now_s);
        n
    }

    /// Records digests as claims confirmed acknowledged: a node alone's restart, whose log
    /// holds only batches acknowledged at their one copy (or retried under their identity).
    /// Indexed at once (a rebuild runs before any check).
    pub fn record_acked(&mut self, digests: &[u64], now_s: u64) {
        let now_s = now_s.max(self.last_s);
        self.started_s.get_or_insert(now_s);
        self.last_s = self.last_s.max(now_s);
        let now = self.rel(now_s) + 1;
        for &h in digests {
            self.seen.insert(h, now | CONFIRMED);
        }
    }

    /// One recorded id into the map as a claim that never drops (`RECORDED`): a confirmed live
    /// one stays (`check` and `index` alike, so a step changes no answer).
    fn absorb(&mut self, h: u64, t: u32, live: u32) {
        let e = self.seen.entry(h).or_insert(0);
        if *e & CONFIRMED == 0 || *e & SECOND <= live {
            *e = (t + 1) | RECORDED;
        }
    }

    fn release(&mut self, digests: &[u64]) {
        for h in digests {
            self.seen.remove(h);
        }
        // (a scan of what a replica recorded, against a set: a release is of a stranded batch's
        // ids or a replaced one's, thousands at most, and `pending` may hold millions)
        let gone: std::collections::HashSet<u64, BuildHasherDefault<Pass>> =
            digests.iter().copied().collect();
        self.pending.retain(|(h, _)| !gone.contains(h));
        self.deferred.retain(|(h, _)| !gone.contains(h));
    }

    /// A second as `seen` and `pending` keep it: past the index's first (`started_s`), so a
    /// u32 holds 17 years of them in its low 29 bits whatever the clock reads (its own second passes u32::MAX in
    /// 2106). One before the first (a clock set back) counts as the first.
    fn rel(&self, s: u64) -> u32 {
        let since = s.saturating_sub(self.started_s.unwrap_or(s));
        since.min(SECOND as u64 - 1) as u32
    }

    /// The second `rel` names.
    fn abs(&self, r: u32) -> u64 {
        self.started_s.unwrap_or(0) + r as u64
    }

    pub fn len(&self) -> usize {
        self.seen.len() + self.pending.len() + self.deferred.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// How far back ids are remembered now: the window, or less once the cap bites.
    pub fn effective_window_s(&self, now_s: u64) -> u64 {
        let since = self.oldest_s.max(self.started_s.unwrap_or(now_s));
        now_s.saturating_sub(since).min(self.window_s)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dups(d: &mut Dedup, keys: &[u64], now: u64) -> Vec<bool> {
        let mut out = vec![];
        d.check(keys, now, &mut out);
        out
    }

    /// `dups`, the batch acknowledged at once (`confirm`): what a node's index holds of the
    /// batches it accepted, the window and the caps alone in question.
    fn acked(d: &mut Dedup, keys: &[u64], now: u64) -> Vec<bool> {
        let out = dups(d, keys, now);
        d.confirm(keys);
        out
    }

    /// `acked` on a stream of `Streams`.
    fn acked_in(s: &mut Streams, stream: &str, keys: &[u64], now: u64) -> Vec<bool> {
        let mut out = vec![];
        s.check(stream, keys, now, &mut out);
        s.confirm(stream, keys);
        out
    }

    /// Whether the index holds `h`, indexed or recorded (whatever a check would answer).
    fn holds(d: &Dedup, h: u64) -> bool {
        d.seen.contains_key(&h) || d.pending.iter().any(|e| e.0 == h)
    }

    /// Why: an event is dropped only against a claim this node saw acknowledged (rule
    /// `drop_acked_only`, the Replication model in crates/models/src/mesh_a.rs: `Claim::Acked`).
    /// Dropped against a batch not yet acknowledged, the event was lost when that batch was
    /// (a power loss under write caching, a lost disk) although the dropping batch was
    /// acknowledged (`mesh/MC_dedup_caching_claimed`). Until the claim is confirmed a second
    /// copy is kept: a duplicate, never a loss. A batch's own repeats are dropped at once.
    #[test]
    fn an_id_is_dropped_only_against_a_claim_confirmed_acknowledged() {
        let mut d = Dedup::new(300, 3, 1 << 30);
        assert_eq!(
            dups(&mut d, &[1, 2, 1], 10),
            [false, false, true],
            "a batch sees itself"
        );
        assert_eq!(
            dups(&mut d, &[1, 3], 11),
            [false, false],
            "1 is claimed, not acknowledged"
        );
        d.confirm(&[1, 3]);
        assert_eq!(dups(&mut d, &[1, 2, 3], 12), [true, false, true]);
        // (recorded: a replica's, a repair's, a restart's: never confirmed here; a check claims
        // it, and its batch's ack confirms it)
        d.record(&[4], 12);
        assert_eq!(dups(&mut d, &[5], 13), [false]); // (indexes 4)
        d.confirm(&[4]);
        assert_eq!(
            dups(&mut d, &[4], 13),
            [false],
            "a record is confirmed by no ack"
        );
        d.confirm(&[4]);
        assert_eq!(dups(&mut d, &[4], 14), [true]);
        // (a confirmed claim past the window is no claim, and confirming one released is nothing)
        assert_eq!(dups(&mut d, &[1], 400), [false]);
        d.release(&[2]);
        d.confirm(&[2]);
        assert_eq!(dups(&mut d, &[2], 401), [false]);
    }

    /// Why (the counterexample of the model's `without_the_cap_dedup_is_exact`): an
    /// acknowledged claim past the window is no claim, swept or not. A record indexed over one
    /// not swept yet kept it (confirmed, expired); over one swept, it took its place: what the
    /// index held of the id hung on whether a sweep had run first.
    #[test]
    fn a_record_indexed_over_an_expired_acknowledged_claim_takes_its_place() {
        let mut d = Dedup::new(60, 3, 1 << 30);
        assert_eq!(acked(&mut d, &[1], 100), [false]);
        d.record(&[1], 103);
        dups(&mut d, &[2], 161); // indexes the record: 1's claim of 100 has expired
        let at = d.seen[&1];
        assert_eq!(
            (at & SECOND, at & (CONFIRMED | RECORDED)),
            (d.rel(103) + 1, RECORDED)
        );
        d.confirm(&[1]); // (a late ack confirms no record: `a_late_ack_confirms_no_record_…`)
        assert_eq!(
            dups(&mut d, &[1], 162),
            [false],
            "the record took the claim's place"
        );
    }

    /// Why: a node alone acknowledges a batch at its one copy, once it is durable: every batch
    /// its restart finds in its log was acknowledged, or is retried under its identity. Its
    /// rebuilt window counts as confirmed (`record_acked`), so a duplicate across a restart is
    /// still dropped there; a node with peers rebuilds unconfirmed (`record`).
    #[test]
    fn a_node_alone_rebuilds_its_window_confirmed() {
        let mut d = Dedup::new(300, 3, 1 << 30);
        d.record_acked(&[1, 2], 10);
        d.record(&[3], 10);
        assert_eq!(dups(&mut d, &[1, 2, 3], 11), [true, true, false]);
        assert_eq!(dups(&mut d, &[1], 311), [false], "for the window alone");
    }

    /// Why: an ack confirms the claims its batch took. One that comes after its claim went
    /// (released: the batch was stranded past a gap; capped) and a replica's record of the id
    /// took its place confirmed that record: a later copy was dropped against a batch this
    /// node never saw acknowledged, which may be lost (the review of `drop_acked_only`).
    #[test]
    fn a_late_ack_confirms_no_record_that_took_its_claim_s_place() {
        let mut d = Dedup::new(300, 3, 1 << 30);
        assert_eq!(dups(&mut d, &[7], 10), [false]); // (batch A claims 7)
        d.release(&[7]);
        d.record(&[7], 11); // (a replica's copy of another batch)
        assert_eq!(dups(&mut d, &[8], 12), [false]); // (indexes the record)
        d.confirm(&[7]); // (A's ack)
        assert_eq!(dups(&mut d, &[7], 13), [false]);
    }

    /// Why: the cross-stream cap's squeeze takes a stream's oldest quarter of seconds, by the
    /// seconds the entries carry and not their flags (a confirmed claim's top bit, `CONFIRMED`):
    /// from the oldest second held, one step of a quarter of the way to now, at least one.
    /// Confirmed claims of seconds 10 to 13, squeezed at 14: the step is 1, so 10 goes and the
    /// boundary second 11 stays (an entry is kept past `oldest`, not at it).
    #[test]
    fn a_squeeze_takes_the_oldest_second_of_confirmed_claims_and_no_other() {
        let mut d = Dedup::new(100, 3, 1 << 30);
        for (id, at) in [(1, 10), (2, 11), (3, 12), (4, 13)] {
            assert_eq!(acked(&mut d, &[id], at), [false]);
        }
        assert!(d.squeeze(14), "it kept ids older than now");
        let held: Vec<u64> = (1..=4).filter(|id| d.seen.contains_key(id)).collect();
        assert_eq!(held, [2, 3, 4]);
        assert_eq!(d.oldest_s, 11);
        // (and a node that squeezes nothing old says so)
        let mut e = Dedup::new(100, 3, 1 << 30);
        assert_eq!(acked(&mut e, &[1], 14), [false]);
        assert!(!e.squeeze(14), "only the current second's: nothing older");
        assert!(
            e.seen.contains_key(&1),
            "the current second's is never taken"
        );
    }

    /// Why: at the cap a replica's recorded ids lose their oldest quarter, and the window
    /// shortens to just past the newest second dropped, not further: an id of the next second
    /// is still held. (Held, not a duplicate: a recorded id never drops an event, rule
    /// `drop_acked_only`, so what the cap keeps of a replica's is memory and the window.)
    #[test]
    fn a_replica_at_the_cap_forgets_only_the_seconds_it_dropped() {
        let mut d = Dedup::new(100, 3, 4);
        for (id, at) in [(1, 10), (2, 11), (3, 12), (4, 13)] {
            d.record(&[id], at);
        }
        d.record(&[5], 14); // (at the cap: id 1 of second 10 goes)
        assert_eq!(d.oldest_s, 11);
        assert_eq!(d.effective_window_s(14), 3, "seconds 11..=14");
        assert!(!holds(&d, 1) && holds(&d, 2) && holds(&d, 5));
        assert_eq!(d.len(), 4);
        assert_eq!(dups(&mut d, &[1, 2, 5], 14), [false, false, false]);
    }

    /// Why: the index keeps seconds past its first in a u32. 17 years on (or a clock that
    /// jumps that far), a second stays at the last a u32 holds: no overflow, and an id seen in
    /// it is still a duplicate within it.
    #[test]
    fn seconds_past_what_a_u32_holds_stay_at_its_last() {
        let mut d = Dedup::new(300, 3, 1 << 30);
        assert_eq!(acked(&mut d, &[1], 0), [false]);
        assert_eq!(d.rel(1 << 40), SECOND - 1);
        assert_eq!(acked(&mut d, &[2, 2], 1 << 40), [false, true]);
    }

    #[test]
    fn a_resend_within_the_window_is_dropped_and_one_far_past_it_is_not() {
        let mut d = Dedup::new(300, 3, 1 << 30);
        assert_eq!(
            acked(&mut d, &[1, 2, 1], 10),
            [false, false, true],
            "a batch sees itself"
        );
        assert_eq!(
            acked(&mut d, &[2, 3], 300),
            [true, false],
            "still inside the window"
        );
        // remembered at least the window, at most window * k / (k - 1): long after, forgotten
        assert_eq!(acked(&mut d, &[1, 2], 10 + 451), [false, false]);
    }

    #[test]
    fn it_is_exact_through_growth_and_expiry() {
        let mut d = Dedup::new(10, 3, 1 << 30);
        for i in 0..300_000u64 {
            let h = digest(7, &i.to_le_bytes());
            let now = i / 5_000;
            assert_eq!(acked(&mut d, &[h, h], now), [false, true], "{i}");
        }
        // 5k ids a second for at least 10 s are held, at most 15 s
        assert!((50_000..=80_000).contains(&d.len()), "{}", d.len());
    }

    #[test]
    fn the_entry_cap_shortens_the_window_instead_of_growing() {
        let id = |i: u64| digest(1, &i.to_le_bytes());
        let now = 100;
        // recorded (a replica's): held, the newest kept, though none drops an event
        // (`drop_acked_only`: a replica never saw their acks)
        let mut d = Dedup::new(300, 3, 10_000);
        for i in 0..100_000u64 {
            d.record(&[id(i)], i / 1_000);
        }
        assert!(d.len() <= 11_000, "{}", d.len());
        assert!(
            d.effective_window_s(now) < 300,
            "{}",
            d.effective_window_s(now)
        );
        assert!(holds(&d, id(99_999)), "the newest ids are still held");
        assert_eq!(dups(&mut d, &[id(99_999)], now), [false]);
        // claimed and acknowledged here: the same bound, and the newest ids are still caught
        let mut d = Dedup::new(300, 3, 10_000);
        for i in 0..100_000u64 {
            acked(&mut d, &[id(i)], i / 1_000);
        }
        assert!(d.len() <= 11_000, "{}", d.len());
        assert!(
            d.effective_window_s(now) < 300,
            "{}",
            d.effective_window_s(now)
        );
        assert_eq!(acked(&mut d, &[id(99_999)], now), [true]);
    }

    #[test]
    fn at_the_cap_the_newest_ids_are_caught_even_when_they_arrived_within_one_second() {
        // Why: a burst past the cap within one second raised the floor past the clock, one second
        // per batch, and from then on nothing was a duplicate, not even within a batch
        let mut d = Dedup::new(300, 3, 10_000);
        let ids =
            |r: std::ops::Range<u64>| r.map(|i| digest(1, &i.to_le_bytes())).collect::<Vec<_>>();
        let now = 1_000;
        for b in 0..60u64 {
            acked(&mut d, &ids(b * 500..(b + 1) * 500), now);
        }
        assert!(
            d.oldest_s <= now,
            "the floor ran ahead of the clock: {}",
            d.oldest_s
        );
        assert_eq!(
            acked(&mut d, &ids(29_500..30_000), now),
            vec![true; 500],
            "the newest batch"
        );
        assert_eq!(
            acked(&mut d, &[7, 7], now),
            [false, true],
            "a batch still sees itself"
        );
    }

    /// Why: a recorded id (a replica's copy, a repair's, a restart's rebuild) is no claim this
    /// node saw acknowledged, so it drops nothing (rule `drop_acked_only`: dropped against an
    /// unacknowledged copy, the event is lost with it); and one id in two streams is two ids.
    #[test]
    fn recorded_ids_are_not_duplicates_and_streams_do_not_share_ids() {
        let (a, b) = (
            digest(stream_seed("a"), b"id-1"),
            digest(stream_seed("b"), b"id-1"),
        );
        assert_ne!(a, b);
        let mut d = Dedup::new(300, 3, 1 << 30);
        d.record(&[a], 5);
        assert_eq!(acked(&mut d, &[a], 6), [false], "recorded: claimed again");
        assert_eq!(dups(&mut d, &[a], 6), [true], "claimed and acknowledged");
        assert_eq!(acked(&mut d, &[b], 6), [false], "b's id-1 is not a's");
    }

    #[test]
    fn recording_only_appends_and_the_first_check_indexes_what_was_recorded() {
        // replicas record every event the origin kept: that must cost a push, not a hash insert
        let mut d = Dedup::new(300, 3, 1 << 30);
        let ids: Vec<u64> = (0..1000u64).map(|i| digest(3, &i.to_le_bytes())).collect();
        d.record(&ids, 5);
        assert!(d.seen.is_empty() && d.pending.len() == 1000);
        assert_eq!(d.len(), 1000);
        // a node taking over never saw their acks: it keeps them (`drop_acked_only`), and its
        // check indexes them, claimed by its batch
        assert!(dups(&mut d, &ids, 6).iter().all(|&x| !x));
        assert!(d.pending.is_empty() && d.seen.len() == 1000);
        d.confirm(&ids);
        assert!(
            dups(&mut d, &ids, 7).iter().all(|&x| x),
            "acknowledged here"
        );
    }

    #[test]
    fn an_index_step_takes_a_slice_of_what_was_recorded_and_the_check_that_follows_costs_no_more() {
        // Why: a node that takes a stream over (or checks a stream it replicated) drained every
        // recorded id into the map under the dedup lock, in one append: the cost of that append
        // grew with what replicas had recorded. The step indexes a bounded slice, off the append
        // path; what is left it leaves to the check, so no answer changes.
        let mut d = Dedup::new(300, 3, 1 << 30);
        let ids: Vec<u64> = (0..1000u64).map(|i| digest(3, &i.to_le_bytes())).collect();
        d.record(&ids, 5);
        assert_eq!(d.index(300, 5), 300, "no more than its budget");
        assert_eq!((d.seen.len(), d.pending.len()), (300, 700));
        while d.index(300, 5) > 0 {}
        assert_eq!((d.seen.len(), d.pending.len()), (1000, 0));
        let mut plain = Dedup::new(300, 3, 1 << 30);
        plain.record(&ids, 5);
        assert_eq!(
            dups(&mut d, &ids, 6),
            dups(&mut plain, &ids, 6),
            "the answers of a check that took no steps"
        );
    }

    #[test]
    fn a_step_that_drains_the_recorded_ids_gives_their_room_back() {
        // Why: the dedup memory the node reports counts a queue's room, and a drained queue
        // kept the room of its largest day (the cap's own passes give theirs back).
        let mut d = Dedup::new(300, 3, 1 << 30);
        d.record(&(0..1000u64).collect::<Vec<_>>(), 5);
        assert!(d.pending.capacity() >= 1000);
        d.index(500, 5);
        assert!(d.pending.capacity() >= 500, "room kept while ids wait");
        d.index(500, 5);
        assert_eq!(d.pending.capacity(), 0);
    }

    #[test]
    fn a_replica_only_stream_with_steps_stays_within_its_cap() {
        // Why (review): the cap on recorded ids counted `pending` alone, and the step moves
        // them to the map, so a stream no one checks held about twice `dedup_max_entries`.
        let mut d = Dedup::new(300, 3, 1000);
        for sec in 0..40u64 {
            let ids: Vec<u64> = (0..100).map(|i| sec * 100 + i).collect();
            d.record(&ids, 5 + sec);
            d.index(4096, 5 + sec);
            assert!(d.len() <= 1100, "{} ids held at second {}", d.len(), sec);
        }
    }

    #[test]
    fn the_step_across_streams_visits_only_streams_that_hold_recorded_ids() {
        // Why (review): a slice scanned and cloned the name of every stream. A stream whose
        // ids were all indexed is not on the list the step walks.
        let mut s = Streams::new(300, 3, 1 << 20);
        for i in 0..50 {
            s.record(&format!("s{i}"), &[1, 2], 5);
        }
        assert_eq!(s.index(60, 5), 60);
        assert_eq!(s.dirty.len(), 20, "streams still to visit");
        assert_eq!(s.index(60, 5), 40);
        assert!(s.dirty.is_empty());
        assert_eq!(s.index(60, 5), 0);
    }

    #[test]
    fn a_replica_only_stream_still_expires_what_the_step_indexed() {
        // Why: pending ids of a stream nobody checks left at the window's end (`record`); once
        // the step moves them to the map, only a sweep takes them out again.
        let mut d = Dedup::new(40, 3, 1 << 30);
        d.record(&[1, 2, 3], 5);
        while d.index(2, 5) > 0 {}
        assert_eq!(d.len(), 3);
        d.index(2, 100);
        assert_eq!(d.len(), 0, "past the window, indexed ids are gone");
    }

    #[test]
    fn each_stream_has_its_own_index_and_cap() {
        let mut s = Streams::new(300, 3, 100);
        let ids: Vec<u64> = (0..50u64).map(|i| digest(1, &i.to_le_bytes())).collect();
        s.record("a", &ids, 1);
        // (recorded: no duplicates, `drop_acked_only`; claimed and acknowledged here instead)
        assert!(acked_in(&mut s, "a", &ids, 2).iter().all(|&x| !x));
        let mut out = vec![];
        s.check("a", &ids, 2, &mut out);
        assert!(out.iter().all(|&x| x));
        s.check("b", &ids, 2, &mut out);
        assert!(
            out.iter().all(|&x| !x),
            "another stream's ids are not duplicates"
        );
        assert_eq!(s.len(), 100);
        assert_eq!(s.effective_window_s(2), 0, "the shortest: b started at 2");
        assert_eq!(s.effective_window_s(10), 8, "b's 8 s, not a's 9 s");
    }

    #[test]
    fn an_id_is_remembered_for_exactly_the_window() {
        let mut d = Dedup::new(300, 3, 1 << 30);
        assert_eq!(acked(&mut d, &[7], 10), [false]);
        assert_eq!(acked(&mut d, &[7], 310), [true], "300 s later: still in");
        assert_eq!(acked(&mut d, &[7], 311), [false], "301 s later: out");
        // a recorded (replicated) id is held from the second it was recorded, the same way
        // (held only: it drops nothing, `drop_acked_only`)
        let mut d = Dedup::new(300, 3, 1 << 30);
        d.record(&[8, 9], 0);
        d.record(&[], 300);
        assert_eq!(d.len(), 2, "300 s later: still in");
        d.record(&[], 301);
        assert_eq!(d.len(), 0, "301 s later: out");
    }

    #[test]
    fn expired_ids_are_swept_from_memory_every_quarter_window() {
        let mut d = Dedup::new(300, 3, 1 << 30);
        acked(&mut d, &[1], 9);
        acked(&mut d, &[2], 10);
        acked(&mut d, &[3], 310); // a sweep: 9 is past the window, 10 is not yet
        assert_eq!(d.len(), 2);
        acked(&mut d, &[4], 384); // 2 has expired, but the next sweep is due at 385
        assert_eq!(d.len(), 3);
        acked(&mut d, &[5], 385);
        assert_eq!(d.len(), 3, "2 swept");
    }

    #[test]
    fn past_the_cap_the_oldest_quarter_of_the_window_goes() {
        let mut d = Dedup::new(300, 3, 4);
        for (id, t) in [(1, 0), (2, 40), (3, 80), (4, 120), (5, 160)] {
            acked(&mut d, &[id], t);
        }
        assert_eq!(d.len(), 5, "at the cap nothing goes");
        acked(&mut d, &[6], 170); // over it: the oldest quarter of 170 s (ids before 42) goes
        assert_eq!(d.len(), 4);
        assert_eq!(acked(&mut d, &[1, 3], 170), [false, true]);
        assert_eq!(d.effective_window_s(170), 128);
    }

    /// Why: at its cap a stream's window lost a quarter of the time from its start, not from
    /// its oldest id. A burst (a market's open) holds seconds of ids in a window of minutes:
    /// on a real clock the cap stepped through the empty seconds before them, a walk of every
    /// id under the node's dedup lock at each batch, and dropped nothing for about 20 batches
    /// while the stream grew past its cap (features/dedup.feature: 4,000 ids at a cap of
    /// 1,000, a batch a second, kept them all). The first batch past it drops the oldest
    /// quarter of what the stream holds, as the cross-stream cap's `squeeze` does.
    #[test]
    fn past_its_cap_a_stream_drops_its_oldest_ids_at_the_next_batch_whatever_its_window() {
        let mut d = Dedup::new(300, 3, 10);
        let now = 1_765_000_000; // (a clock's seconds: the window starts far after 0)
        for t in 0..3 {
            acked(
                &mut d,
                &(t * 10..t * 10 + 10).collect::<Vec<u64>>(),
                now + t,
            );
        }
        assert_eq!(
            d.len(),
            20,
            "the oldest second's ids went at the third batch"
        );
        assert_eq!(d.capped, 10);
        assert_eq!(d.effective_window_s(now + 2), 1);
        // (still past it: this batch takes the next second's, and catches the newest)
        assert_eq!(acked(&mut d, &[0, 10, 20], now + 2), [false, false, true]);
    }

    #[test]
    fn recorded_ids_past_the_cap_lose_their_oldest_quarter() {
        let mut d = Dedup::new(300, 3, 100);
        assert!(d.is_empty());
        for i in 0..3 {
            d.record(&(i * 10..i * 10 + 10).collect::<Vec<u64>>(), 1 + i);
        }
        assert_eq!(d.len(), 30, "under the cap all are kept");
        assert!(!d.is_empty());
        d.record(&(30..100).collect::<Vec<u64>>(), 4);
        d.record(&[100], 5); // 100 pending: a quarter goes first
        assert_eq!(d.len(), 76);
        // and the window says so: part of second 3 went, so ids from second 4 on are kept
        assert_eq!(d.effective_window_s(5), 1);
        assert!(!holds(&d, 24) && holds(&d, 25) && holds(&d, 30) && holds(&d, 100));
        // (none drops an event: recorded, `drop_acked_only`)
        assert_eq!(dups(&mut d, &[24, 25, 30, 100], 5), [false; 4]);
        // this second's ids are never dropped: within a second the cap is soft
        let mut d = Dedup::new(300, 3, 4);
        d.record(&[1, 2, 3, 4], 7);
        d.record(&[5], 7);
        assert_eq!(d.len(), 5);
        assert!(holds(&d, 1) && holds(&d, 5));
    }

    #[test]
    fn a_node_that_only_replicates_a_stream_remembers_its_ids_for_the_window_only() {
        // A client sends a stream to its preferred node, so the other nodes only ever record
        // it and never check it. Their pending ids must expire with the window as checked ones
        // do: staging (2026-11-21) held up to the cap (8M ids, ~128 MiB) per replicated stream,
        // ids hours past any window, a replica's RAM growing until the pod's limit.
        let mut d = Dedup::new(300, 3, 1 << 30);
        for t in 0..1000u64 {
            d.record(&[t * 2, t * 2 + 1], t);
        }
        assert_eq!(
            d.len(),
            2 * 301,
            "the window's ids (seconds 699..=999), not all 2000"
        );
        assert!(
            holds(&d, 2 * 699) && !holds(&d, 2 * 698),
            "what the window holds"
        );
        // (a takeover never saw their acks: it keeps them, `drop_acked_only`)
        assert_eq!(dups(&mut d, &[2 * 699, 2 * 698], 999), [false, false]);
    }

    #[test]
    fn streams_are_empty_until_an_id_is_recorded() {
        let mut s = Streams::new(300, 3, 100);
        assert!(s.is_empty());
        s.record("a", &[1], 1);
        assert!(!s.is_empty());
    }

    #[test]
    #[should_panic(expected = "only u64 keys")]
    fn the_pass_through_hasher_takes_only_u64_digests() {
        // another key type would be hashed by `write`, which would put every key in one bucket
        Pass::default().write(b"x");
    }
}

/// Model-based test: random checks, records and acks over a nondecreasing clock against a
/// reference of rule `drop_acked_only` (`Ref`). A duplicate is never claimed for an id with no
/// claim confirmed within the window (nor earlier in its batch), and every such claim within
/// `effective_window_s` is caught.
#[cfg(test)]
mod model {
    use super::*;
    use proptest::prelude::*;
    use std::collections::HashMap;

    #[derive(Clone, Debug)]
    enum Op {
        Check(Vec<u64>),
        Record(Vec<u64>),
        /// The batch of the `n`th last check not yet acknowledged is: what it claimed is
        /// confirmed (`confirm`, as the node calls it).
        Ack(usize),
        /// The `n`th last such batch lies past a gap (DedupGap's `release`): its claims leave the
        /// window. Its ack may still come (`Ack`): `MC_gap_late_ack`.
        Strand(usize),
        /// These ids confirmed, whatever holds them: ids absent (expired, released, capped,
        /// never seen) or only recorded stay as they are.
        Confirm(Vec<u64>),
        Tick(u64),
    }

    fn ops() -> impl Strategy<Value = Vec<Op>> {
        let ids = prop::collection::vec(0u64..24, 1..4);
        prop::collection::vec(
            prop_oneof![
                4 => ids.clone().prop_map(Op::Check),
                2 => ids.clone().prop_map(Op::Record),
                3 => (0usize..4).prop_map(Op::Ack),
                1 => (0usize..4).prop_map(Op::Strand),
                1 => ids.prop_map(Op::Confirm),
                2 => (0u64..6).prop_map(Op::Tick),
            ],
            1..80,
        )
    }

    /// The reference: rule `drop_acked_only` (the Replication model in
    /// crates/models/src/mesh_a.rs, `Claim::Acked`) over one stream, without caps. An id is a
    /// duplicate of a claim confirmed within the window or of an earlier event of its batch;
    /// a check claims every other id, unconfirmed; an ack confirms the claims present; a
    /// recorded id is an unconfirmed claim from the next check on (it replaces any claim but a
    /// confirmed one within the window), and never a duplicate of itself.
    #[derive(Default)]
    struct Ref {
        /// id -> the second of its last claim, whether it was confirmed, and whether it was
        /// recorded (never confirmed: `RECORDED`)
        claims: HashMap<u64, (u64, bool, bool)>,
        /// recorded ids and their second, claims once the next check indexes them
        recorded: Vec<(u64, u64)>,
        /// what each check claimed, until its ack (`Op::Ack`)
        batches: Vec<Vec<u64>>,
        /// The bound past the caps (`may_drop`): id -> the last second it was claimed or
        /// recorded, and whether it was confirmed since this node last claimed it.
        bound: HashMap<u64, (u64, bool)>,
    }

    impl Ref {
        fn record(&mut self, ids: &[u64], now: u64) {
            self.recorded.extend(ids.iter().map(|&h| (h, now)));
            for &h in ids {
                self.bound.entry(h).or_insert((now, false)).0 = now;
            }
        }

        /// What a check of `ids` at `now` may drop whatever the caps took (they take entries
        /// the reference keeps, and a record may then be indexed in a claim's place): an
        /// earlier event of its batch, or an id claimed or recorded within the window and
        /// confirmed acknowledged since this node last claimed it. Never one this node did not
        /// see acknowledged (`drop_acked_only`), nor one seen past the window.
        fn may_drop(&self, window: u64, ids: &[u64], now: u64) -> Vec<bool> {
            (ids.iter().enumerate())
                .map(|(i, h)| {
                    ids[..i].contains(h)
                        || self
                            .bound
                            .get(h)
                            .is_some_and(|&(s, c)| c && s + window >= now)
                })
                .collect()
        }

        /// What a check of `ids` at `now` should answer: for each id, the second of the claim
        /// it is a duplicate of (now, for an earlier event of its batch), if any.
        fn expect(&mut self, window: u64, ids: &[u64], now: u64) -> Vec<Option<u64>> {
            for (h, t) in std::mem::take(&mut self.recorded) {
                match self.claims.get(&h) {
                    Some(&(s, true, _)) if s + window >= now => {}
                    _ => {
                        self.claims.insert(h, (t, false, true));
                    }
                }
            }
            (ids.iter().enumerate())
                .map(|(i, h)| match self.claims.get(h) {
                    _ if ids[..i].contains(h) => Some(now),
                    Some(&(s, true, _)) if s + window >= now => Some(s),
                    _ => None,
                })
                .collect()
        }

        /// The check's outcome (what the index answered, which the caps may make less than
        /// `expect`): every id it did not drop is claimed by its batch, unconfirmed.
        fn checked(&mut self, ids: &[u64], dup: &[bool], now: u64) {
            let mut mine = vec![];
            for (&h, _) in ids.iter().zip(dup).filter(|(_, d)| !**d) {
                self.claims.insert(h, (now, false, false));
                self.bound.insert(h, (now, false));
                mine.push(h);
            }
            self.batches.push(mine);
        }

        fn confirm(&mut self, ids: &[u64]) {
            for h in ids {
                if let Some(c) = self.claims.get_mut(h).filter(|c| !c.2) {
                    c.1 = true;
                }
                if let Some(c) = self.bound.get_mut(h) {
                    c.1 = true;
                }
            }
        }

        /// Where the `n`th last batch not yet acknowledged is.
        fn waiting(&self, n: usize) -> Option<usize> {
            let len = self.batches.len();
            (len > 0).then(|| len - 1 - n % len)
        }

        /// It lies past a gap: its ids are no claims, whoever claimed them last, and none is
        /// recorded (`Op::Strand`). It is still to be acknowledged, which claims nothing.
        fn strand(&mut self, n: usize) -> Vec<u64> {
            let ids = self.waiting(n).map(|i| self.batches[i].clone());
            let ids = ids.unwrap_or_default();
            for h in &ids {
                self.claims.remove(h);
                self.bound.remove(h);
            }
            self.recorded.retain(|(h, _)| !ids.contains(h));
            ids
        }

        /// It is acknowledged: its claims (`Op::Ack`).
        fn ack(&mut self, n: usize) -> Vec<u64> {
            let Some(i) = self.waiting(n) else {
                return vec![];
            };
            let ids = self.batches.remove(i);
            self.confirm(&ids);
            ids
        }
    }

    /// Why (mutants): what the step defers, the memory it holds, the stream list and the
    /// squeeze and release of deferred ids, each as the check would meet them.
    #[test]
    fn deferred_ids_are_counted_squeezed_and_released_and_the_stream_list_empties() {
        let seed = |s: &mut Streams| {
            s.check("a", &[1], 5, &mut vec![]); // a claim of `a`, unconfirmed
            s.record("a", &[1, 2], 5); // 1 meets it, 2 does not
        };
        let mut s = Streams::new(300, 3, 1 << 20);
        seed(&mut s);
        assert!(s.has_recorded());
        assert_eq!(s.index(10, 5), 2);
        assert!(
            !s.has_recorded(),
            "every stream's ids taken: nothing to visit"
        );
        let d = &s.by_stream["a"];
        assert_eq!(
            (d.deferred.len(), d.pending.len()),
            (1, 0),
            "1 waits, 2 is indexed"
        );
        assert_eq!(
            s.entries(),
            (2, 1),
            "indexed (the claim and 2), and the one waiting"
        );
        let d = &s.by_stream["a"];
        let room: usize = "a".len()
            + std::mem::size_of::<Dedup>()
            + 17 * d.seen.capacity()
            + 16 * d.pending.capacity()
            + 16 * d.deferred.capacity();
        assert!(d.deferred.capacity() > 0);
        assert_eq!(
            s.memory_bytes() as usize,
            s.by_stream.keys().next().unwrap().capacity() + room - 1
        );
        // released: the id leaves the claim, the pending and the deferred
        s.release("a", &[1]);
        assert!(s.by_stream["a"].deferred.is_empty());
        // squeezed: the oldest quarter of the deferred goes with the rest
        let mut s = Streams::new(300, 3, 1 << 20);
        seed(&mut s);
        s.index(10, 5);
        s.by_stream.get_mut("a").unwrap().squeeze(100);
        assert!(
            s.by_stream["a"].deferred.is_empty(),
            "older than the oldest kept"
        );
    }

    /// Why (review): the list of streams a step visits held a name for every record that met an
    /// empty queue, so batches with no dedup ids, or a stream checked and recorded in turn,
    /// grew it for ever; and a call popped every stale name under the lock.
    #[test]
    fn the_stream_list_holds_a_stream_once_and_a_call_visits_no_more_than_its_budget() {
        let mut s = Streams::new(300, 3, 1 << 20);
        for _ in 0..50 {
            s.record("a", &[], 5);
            s.record("b", &[7], 5);
            s.check("b", &[7], 5, &mut vec![]);
        }
        assert_eq!(s.dirty.len(), 1, "no ids queue nothing; b queues once");
        let mut s = Streams::new(300, 3, 1 << 20);
        for i in 0..100 {
            let name = format!("s{i}");
            s.record(&name, &[1], 5);
            s.check(&name, &[2], 5, &mut vec![]); // its recorded id is taken: a stale name
        }
        s.record("live", &[9], 5);
        assert_eq!(s.index(10, 5), 0, "ten visits of stale names, none of live");
        assert!(s.dirty.len() >= 91, "{} names left", s.dirty.len());
    }

    /// Why (review): a restart's backlog indexed in one drain held the whole queue and the
    /// growing map together; the queue gives its room back as it drains.
    #[test]
    fn a_step_gives_back_the_room_of_the_ids_it_took() {
        let mut d = Dedup::new(300, 3, 1 << 30);
        d.record(&(0..10_000u64).collect::<Vec<_>>(), 5);
        let before = d.pending.capacity();
        while d.pending.len() > 1000 {
            d.index(1000, 5);
        }
        assert!(
            d.pending.capacity() < before / 2,
            "{} of {before}",
            d.pending.capacity()
        );
    }

    proptest! {
        /// Why: indexing what replicas recorded moved off the append path, in slices a step
        /// takes between appends. The step must change no answer: an index that takes any steps
        /// agrees, after every operation, with one that takes none (duplicates claimed, ids
        /// kept, ids released), at a cap and past a window too.
        #[test]
        fn index_steps_between_operations_change_no_answer(
                        ops in prop::collection::vec(
                prop_oneof![
                    4 => prop::collection::vec(0u64..24, 1..4).prop_map(|v| (0u8, v, 0usize)),
                    3 => prop::collection::vec(0u64..24, 1..4).prop_map(|v| (1u8, v, 0usize)),
                    1 => prop::collection::vec(0u64..24, 1..4).prop_map(|v| (2u8, v, 0usize)),
                    2 => prop::collection::vec(0u64..24, 1..4).prop_map(|v| (5u8, v, 0usize)),
                    2 => (0u64..16).prop_map(|t| (3u8, vec![t], 0usize)),
                    3 => (0usize..5).prop_map(|b| (4u8, vec![], b)),
                ],
                1..120,
            ),
        ) {
            let cap = 1usize << 20;
            let mut slow = Dedup::new(30, 3, cap); // the reference: indexes at a check only
            let mut fast = Dedup::new(30, 3, cap);
            let (mut now, mut a, mut b) = (100, vec![], vec![]);
            for (kind, ids, budget) in ops {
                match kind {
                    0 => {
                        slow.check(&ids, now, &mut a);
                        fast.check(&ids, now, &mut b);
                        prop_assert_eq!(&a, &b, "answers at {}", now);
                    }
                    1 => {
                        slow.record(&ids, now);
                        fast.record(&ids, now);
                    }
                    2 => {
                        slow.release(&ids);
                        fast.release(&ids);
                    }
                    3 => now += ids[0],
                    5 => {
                        slow.confirm(&ids);
                        fast.confirm(&ids);
                    }
                    _ => {
                        let claims: HashMap<u64, u32> = (fast.seen.iter())
                            .filter(|(_, e)| **e != 0 && **e & RECORDED == 0)
                            .map(|(&h, &e)| (h, e))
                            .collect();
                        let held = fast.deferred.len();
                        let n = fast.index(budget, now);
                        prop_assert!(n <= budget, "{} past a budget of {}", n, budget);
                        // (what a step defers met another batch's claim: nothing else waits)
                        for (h, _) in &fast.deferred[held.min(fast.deferred.len())..] {
                            prop_assert!(claims.contains_key(h), "{} deferred, no claim", h);
                        }
                    }
                }
                // (ids kept may differ: an expired one waits in the map for the next sweep, as
                // it does in a checked stream's; past a cap the answers may too: `capped`'s tests)
            }
        }
    }

    proptest! {
        /// Why: the node's step indexes across streams under one budget. It never indexes more
        /// than the budget, keeps the count `total` holds, and never changes what a check says
        /// of any stream.
        #[test]
        fn a_step_across_streams_keeps_its_budget_and_the_count_and_changes_no_answer(
            ops in prop::collection::vec(
                (0usize..3, 0u8..3, prop::collection::vec(0u64..16, 1..4), 0usize..6),
                1..80,
            ),
        ) {
            let names = ["a", "b", "c"];
            let (mut slow, mut fast) = (Streams::new(30, 3, 1 << 20), Streams::new(30, 3, 1 << 20));
            let (mut now, mut x, mut y) = (100, vec![], vec![]);
            for (st, kind, ids, budget) in ops {
                match kind {
                    0 => {
                        slow.check(names[st], &ids, now, &mut x);
                        fast.check(names[st], &ids, now, &mut y);
                        prop_assert_eq!(&x, &y);
                    }
                    1 => {
                        slow.record(names[st], &ids, now);
                        fast.record(names[st], &ids, now);
                    }
                    _ => {
                        now += 1;
                        let before = fast.entries().1;
                        let n = fast.index(budget, now);
                        prop_assert!(n <= budget && n as u64 <= before);
                    }
                }
                prop_assert_eq!(fast.total, fast.len(), "the count it keeps");
            }
        }
    }

    proptest! {
        /// Why: the index's map takes an id's digest (xxh3, spread already) as its hash. A
        /// hasher that gave every digest the same hash would put every id in one bucket: each
        /// lookup a walk of all of them, at a million ids a stream.
        #[test]
        fn the_index_hashes_a_digest_to_itself(d in any::<u64>()) {
            use std::hash::BuildHasher;
            prop_assert_eq!(BuildHasherDefault::<Pass>::default().hash_one(d), d);
        }

        /// Why: memory grew from 240 MiB to 1.6 GiB a node and `leader0_dedup_entries` could not
        /// say why: it summed the checked streams' index with the ids replicas only recorded
        /// (which never expired). The split says which, and the memory is what the
        /// indexes hold on to, at least an entry's bytes each, and nothing once a sweep drops
        /// every idle stream.
        #[test]
        fn the_entries_split_into_indexed_and_recorded_and_memory_covers_them(
            ops in prop::collection::vec((0usize..2, ops()), 1..4),
        ) {
            let mut s = Streams::new(30, 3, 1000);
            let (mut now, mut dup, mut checked) = (100, vec![], vec![]);
            let streams = ["a", "b"];
            for (st, ops) in ops {
                for op in ops {
                    let (indexed, _) = s.entries();
                    match op {
                        Op::Check(ids) => {
                            s.check(streams[st], &ids, now, &mut dup);
                            checked = ids;
                            let d = &s.by_stream[streams[st]];
                            prop_assert_eq!(d.pending.len(), 0, "a check indexes what was recorded");
                            prop_assert!(s.entries().0 > 0);
                        }
                        Op::Record(ids) => {
                            s.record(streams[st], &ids, now);
                            let d = &s.by_stream[streams[st]];
                            prop_assert!(d.pending.len() >= ids.len(), "recorded ids wait for a check");
                            prop_assert_eq!(s.entries().0, indexed);
                        }
                        Op::Ack(_) | Op::Confirm(_) => {
                            let ids = match op {
                                Op::Confirm(ids) => ids,
                                _ => checked.clone(), // (the last check's batch)
                            };
                            let before = (s.entries(), s.memory_bytes());
                            s.confirm(streams[st], &ids);
                            prop_assert_eq!((s.entries(), s.memory_bytes()), before, "a confirm adds and drops nothing");
                        }
                        Op::Strand(_) => {
                            s.release(streams[st], &checked);
                            prop_assert_eq!(s.total, s.len());
                        }
                        Op::Tick(t) => now += t,
                    }
                    let (i, p) = s.entries();
                    prop_assert_eq!((i + p) as usize, s.len());
                    let held = 16 * s.len() + s.by_stream.len() * std::mem::size_of::<Dedup>();
                    prop_assert!(s.memory_bytes() >= held as u64);
                    // what it counts: each stream's name, its index, a slot and a control byte
                    // for each entry the map has room for, and the deque's room
                    let room: usize = (s.by_stream.iter())
                        .map(|(n, d)| n.capacity() + std::mem::size_of::<Dedup>()
                            + 17 * d.seen.capacity() + 16 * d.pending.capacity()
                            + 16 * d.deferred.capacity())
                        .sum();
                    prop_assert_eq!(s.memory_bytes(), room as u64);
                }
            }
            s.sweep(now + 31);
            prop_assert_eq!(s.entries(), (0, 0));
            prop_assert_eq!(s.memory_bytes(), 0);
        }
    }

    proptest! {
        /// Why: `dedup_max_entries` bounds one stream, and a node with dedup on held ids for
        /// every stream it took within the window: unbounded across streams (docs/MEMORY.md).
        /// Past `dedup_max_total_entries` every stream's oldest quarter goes, as one stream's
        /// at its own cap (the windows shorten, memory does not grow): the count it keeps is
        /// exact, the ids it keeps stay within the cap after every check and record, the
        /// current second's too (a release node takes millions of ids a second: a soft edge
        /// there was no bound, 4.9 million ids against a cap of 1.2 million), and no id is
        /// ever claimed a duplicate it was not.
        #[test]
        fn past_the_cross_stream_cap_every_stream_s_window_shortens_and_none_lies(
            total in 1usize..24,
            ops in prop::collection::vec((0usize..4, ops()), 1..6),
        ) {
            let mut s = Streams::new(30, 3, 1 << 20).capped(total);
            let mut refs: HashMap<usize, Ref> = HashMap::new();
            let (mut now, mut dup) = (100, vec![]);
            let names = ["a", "b", "c", "d"];
            for (st, ops) in ops {
                for op in ops {
                    let r = refs.entry(st).or_default();
                    match op.clone() {
                        Op::Check(ids) => {
                            let may = r.may_drop(30, &ids, now);
                            s.check(names[st], &ids, now, &mut dup);
                            for ((&h, &got), &may) in ids.iter().zip(&dup).zip(&may) {
                                prop_assert!(!got || may, "id {} of {} claimed at {}", h, st, now);
                            }
                            r.checked(&ids, &dup, now);
                        }
                        Op::Record(ids) => {
                            s.record(names[st], &ids, now);
                            r.record(&ids, now);
                        }
                        Op::Ack(n) => s.confirm(names[st], &r.ack(n)),
                        Op::Strand(n) => s.release(names[st], &r.strand(n)),
                        Op::Confirm(ids) => {
                            s.confirm(names[st], &ids);
                            r.confirm(&ids);
                        }
                        Op::Tick(t) => now += t,
                    }
                    prop_assert_eq!(s.total, s.len(), "the count it keeps");
                    // (as of the last check or record: the cap is kept as ids come)
                    prop_assert!(s.len() <= total, "{} ids kept past a cap of {}", s.len(), total);
                }
            }
            s.forget("a");
            prop_assert_eq!(s.total, s.len());
            s.sweep(now + 31);
            prop_assert_eq!(s.total, 0);
        }

        /// Why: a burst (a market's open) past `dedup_max_entries` on one stream drops the
        /// oldest quarter of its ids, and a resend of one of them is new to the write path.
        /// The cross-stream cap's drops were counted (`leader0_dedup_capped_ids_total`) and a
        /// stream's own were not: its window shortened with nothing to say so but the
        /// shortest window of any stream (features/dedup.feature). Every id a stream's cap
        /// drops within the window is counted, once: what it keeps and what the caps dropped
        /// are every id it took (a window nothing expires in), checked or recorded, the
        /// current second's soft edge included.
        #[test]
        fn past_a_stream_s_own_cap_every_id_it_drops_is_counted(
            cap in 1usize..16,
            ops in prop::collection::vec((0usize..2, any::<bool>(), 1usize..6, 0u64..3), 1..60),
        ) {
            let mut s = Streams::new(1 << 30, 3, cap);
            let (mut now, mut next, mut dup) = (100, 0u64, vec![]);
            for (st, check, n, tick) in ops {
                let ids: Vec<u64> = (next..next + n as u64).collect();
                next += n as u64;
                match check {
                    true => s.check(["a", "b"][st], &ids, now, &mut dup),
                    false => s.record(["a", "b"][st], &ids, now),
                }
                let (window, second) = s.capped;
                prop_assert_eq!(second, 0, "no cross-stream cap");
                prop_assert_eq!(s.len() as u64 + window, next, "kept and dropped");
                now += tick;
            }
        }

        /// Why (DedupGap's `release`): the ids of a batch stranded past a gap leave the
        /// window, no duplicates from then; the stream's others stay duplicates and expire with
        /// the window as before, and the count the cap keeps stays exact. (Claimed and
        /// acknowledged on "a", where they can drop an event; recorded on "b", a replica's,
        /// which drop none, `drop_acked_only`, and leave memory the same way.)
        #[test]
        fn released_ids_leave_the_window_and_the_rest_expire_as_before(
            ids in prop::collection::hash_set(0u64..64, 1..12),
            cut in 0usize..12,
        ) {
            let ids: Vec<u64> = ids.into_iter().collect();
            let (gone, kept) = ids.split_at(cut.min(ids.len()));
            let mut s = Streams::new(30, 3, 1 << 20);
            let mut dup = vec![];
            s.check("a", &ids, 100, &mut dup);
            s.confirm("a", &ids);
            s.record("b", &ids, 100);
            s.release("a", gone);
            s.release("b", gone);
            prop_assert_eq!(s.total, s.len(), "the count it keeps");
            prop_assert_eq!(s.by_stream["a"].len(), kept.len());
            prop_assert_eq!(s.by_stream["b"].len(), kept.len(), "a replica's leave too");
            s.check("a", &ids, 101, &mut dup);
            for (h, &got) in ids.iter().zip(&dup) {
                prop_assert_eq!(got, kept.contains(h), "id {}", h);
            }
            s.sweep(101 + 31);
            prop_assert_eq!((s.total, s.len()), (0, 0));
        }
    }

    /// Why: a stream past its own cap says so in the log at most once a minute (`counted`),
    /// and only when its cap took ids: a batch that takes none says nothing, and a warning a
    /// batch would flood the log through a market's open (mutants of `counted`'s condition).
    #[test]
    fn a_stream_s_own_cap_is_said_once_a_minute_and_only_when_it_took_ids() {
        let mut s = Streams::new(300, 3, 2);
        let mut dup = vec![];
        let now = 1_765_000_000;
        s.check("a", &[1, 2], now, &mut dup);
        s.check("a", &[3], now + 1, &mut dup);
        assert_eq!(
            (s.capped.0, s.warned_window_s),
            (0, None),
            "nothing taken, nothing said"
        );
        s.check("a", &[4], now + 2, &mut dup); // past the cap: ids go
        let first = s.capped.0;
        assert!(first > 0);
        assert_eq!(s.warned_window_s, Some(now + 2));
        s.check("a", &[5], now + 30, &mut dup);
        s.check("a", &[6], now + 31, &mut dup); // taken again within the minute: not said
        assert!(s.capped.0 > first);
        assert_eq!(s.warned_window_s, Some(now + 2));
        let second = s.capped.0;
        s.check("a", &[7], now + 62, &mut dup);
        s.check("a", &[8], now + 62, &mut dup); // a minute on: said again
        assert!(s.capped.0 > second);
        assert_eq!(s.warned_window_s, Some(now + 62));
        let mut b = Streams::new(300, 3, 100);
        b.check("b", &[1], now, &mut dup);
        b.check("b", &[2], now + 400, &mut dup); // (expired by the window, not the cap)
        assert_eq!((b.capped.0, b.warned_window_s), (0, None));
    }

    /// Why: an id the window expired is not one the cap dropped (`sweep`'s `floor`): an id of
    /// the second just before the window's start, swept as the cap bites, is not counted.
    #[test]
    fn an_id_the_window_expired_is_not_counted_as_the_cap_s() {
        let (mut d, mut dup) = (Dedup::new(10, 0, 1), vec![]);
        d.check(&[1], 100, &mut dup);
        d.check(&[2], 105, &mut dup);
        d.check(&[3], 111, &mut dup); // past the cap: 1 (of 100, the window from 101) expired
        assert_eq!((d.capped, d.len()), (0, 2));
    }

    /// Why: the cap bounds memory, not only a count. A stream's map keeps its capacity when
    /// entries go, so a cap that emptied 4,000 streams' maps of 2,000 ids each left 240 MB of
    /// slots for no id (the `@memory` scenario of dedup ids on many streams): a map the cap
    /// squeezes gives its room back.
    #[test]
    fn what_the_cross_stream_cap_takes_it_gives_back() {
        let mut s = Streams::new(600, 3, 1 << 20).capped(1000);
        let mut dup = vec![];
        for j in 0..100u64 {
            let ids: Vec<u64> = (0..200).map(|i| j << 32 | i).collect();
            match j % 2 {
                // (a replica's recorded ids wait in a deque: its room is given back too)
                0 => s.check(&format!("s{j}"), &ids, 100 + j, &mut dup),
                _ => s.record(&format!("s{j}"), &ids, 100 + j),
            }
        }
        assert!(s.len() <= 1000 + 200, "{}", s.len());
        // (a map's `capacity` drops as its removed slots stay allocated, as tombstones: a map
        // the cap emptied holds none only once it is shrunk)
        let emptied = (s.by_stream.values()).filter(|d| d.is_empty()).count();
        assert!(emptied >= 90, "{emptied} of 100 streams emptied");
        for d in s.by_stream.values().filter(|d| d.is_empty()) {
            assert_eq!(d.seen.capacity(), 0, "room held for no id");
            assert_eq!(d.pending.capacity(), 0, "room held for no recorded id");
        }
    }

    /// Why: a squeeze walks every id. Once the current second's alone passed the cap, each
    /// later batch of that second walked them all again (a restart's rebuild, all in one
    /// second: quadratic, minutes at a 1.2M cap); and a squeeze from an index's oldest
    /// possible second, not its oldest id's, took a pass per empty step. Now a pass that
    /// finds nothing older takes whole indexes down to three quarters of the cap: the next
    /// pass is a quarter of the cap's ids away, linear in the ids.
    #[test]
    fn past_the_cap_within_one_second_a_squeeze_is_not_walked_again() {
        let mut s = Streams::new(600, 3, 1 << 20).capped(100);
        for j in 0..1000u64 {
            s.record(&format!("s{}", j % 10), &[j], 500);
        }
        // (one pass per quarter of the cap's ids, ~27 here; before: 621 with the cap made hard
        // alone, one a call)
        assert!(s.squeezes < 64, "{} squeezes in one second", s.squeezes);
        // every id the cap took is counted, once (`leader0_dedup_capped_ids_total`): all of
        // one second, so the indexes' (`capped.1`)
        let (window, second) = s.capped;
        assert_eq!(
            s.len() as u64 + window + second,
            1000,
            "{:?} of 1000",
            s.capped
        );
        assert!(second > 0, "{:?}", s.capped);
        s.record("s0", &[5000], 501);
        assert!(
            s.len() <= 101,
            "the next second takes the last one's: {}",
            s.len()
        );
    }

    fn run(window: u64, cap: usize, ops: Vec<Op>) -> Result<(), TestCaseError> {
        run_from(100, window, cap, ops)
    }

    fn run_from(start: u64, window: u64, cap: usize, ops: Vec<Op>) -> Result<(), TestCaseError> {
        let mut d = Dedup::new(window, 0, cap);
        let mut r = Ref::default();
        let mut now = start;
        let mut dup = vec![];
        for op in ops {
            match op {
                Op::Tick(dt) => now += dt,
                Op::Record(ids) => {
                    d.record(&ids, now);
                    r.record(&ids, now);
                }
                Op::Ack(n) => d.confirm(&r.ack(n)),
                Op::Strand(n) => d.release(&r.strand(n)),
                Op::Confirm(ids) => {
                    d.confirm(&ids);
                    r.confirm(&ids);
                }
                Op::Check(ids) => {
                    let may = r.may_drop(window, &ids, now);
                    let want = r.expect(window, &ids, now);
                    d.check(&ids, now, &mut dup);
                    let eff = d.effective_window_s(now);
                    for (((&h, &got), &claim), &may) in ids.iter().zip(&dup).zip(&want).zip(&may) {
                        prop_assert!(!got || may, "id {} claimed a duplicate at {}", h, now);
                        prop_assert!(claim.is_none() || may, "(the reference within its bound)");
                        if cap >= 1 << 20 {
                            prop_assert_eq!(got, claim.is_some(), "id {} at {}", h, now);
                        } else if claim.is_some_and(|t| t + eff >= now) {
                            prop_assert!(
                                got,
                                "id {} claimed at {:?} within {}s missed at {}",
                                h,
                                claim,
                                eff,
                                now
                            );
                        }
                    }
                    r.checked(&ids, &dup, now);
                }
            }
        }
        Ok(())
    }

    /// Why: a stream idle past the window leaves its index to keep RAM per stream bounded; no
    /// answer may change for it: per stream, exact against the reference, sweeps or not.
    fn streams(window: u64, ops: Vec<(usize, Op, bool)>) -> Result<(), TestCaseError> {
        let mut d = Streams::new(window, 3, 1 << 20);
        let mut refs: HashMap<usize, Ref> = HashMap::new();
        // the last second each stream was asked or told of an id
        let mut used: HashMap<usize, u64> = HashMap::new();
        let (mut now, mut dup) = (100, vec![]);
        let name = |s: usize| ["a", "b", "c"][s];
        for (s, op, sweep) in ops {
            let r = refs.entry(s).or_default();
            match op {
                Op::Tick(dt) => now += 3 * dt,
                Op::Record(ids) => {
                    used.insert(s, now);
                    d.record(name(s), &ids, now);
                    r.record(&ids, now);
                }
                // (an ack names no second: the stream was used at its check)
                Op::Ack(n) => d.confirm(name(s), &r.ack(n)),
                Op::Strand(n) => d.release(name(s), &r.strand(n)),
                Op::Confirm(ids) => {
                    d.confirm(name(s), &ids);
                    r.confirm(&ids);
                }
                Op::Check(ids) => {
                    used.insert(s, now);
                    let want = r.expect(window, &ids, now);
                    d.check(name(s), &ids, now, &mut dup);
                    for ((&h, &got), w) in ids.iter().zip(&dup).zip(&want) {
                        prop_assert_eq!(got, w.is_some(), "{} id {} at {}", name(s), h, now);
                    }
                    r.checked(&ids, &dup, now);
                }
            }
            if sweep {
                d.sweep(now);
                // swept: only streams used within the window are left
                let live = used.values().filter(|&&t| t + window >= now).count();
                prop_assert_eq!(d.by_stream.len(), live);
            }
        }
        Ok(())
    }

    proptest! {
        #[test]
        fn streams_idle_past_the_window_leave_ram_and_answer_as_before(
            window in 1u64..12,
            ops in prop::collection::vec((0usize..3, ops().prop_map(|v| v[0].clone()), any::<bool>()), 1..80),
        ) {
            streams(window, ops)?;
        }

        #[test]
        fn without_the_cap_dedup_is_exact(window in 1u64..12, ops in ops()) {
            run(window, 1 << 20, ops)?;
        }

        /// Why: the index keeps a second in a u32. The clock's own second passes u32::MAX in
        /// 2106 (or now, on a clock set far ahead): kept as is, `+ 1` overflowed there (a panic)
        /// and past it every id read as old, so a resend was stored twice. Whatever second the
        /// node starts at, dedup is exact.
        #[test]
        fn dedup_is_exact_whatever_second_the_clock_reads(
            start in prop_oneof![
                Just(u32::MAX as u64 - 40), Just(u32::MAX as u64), Just(1u64 << 33),
                0u64..1 << 40,
            ],
            window in 1u64..12, ops in ops(),
        ) {
            run_from(start, window, 1 << 20, ops)?;
        }

        #[test]
        fn at_the_cap_dedup_is_sound_and_keeps_its_effective_window(
            window in 1u64..12, cap in 1usize..8, ops in ops(),
        ) {
            run(window, cap, ops)?;
        }
    }
}

/// The node's dedup secret (the Seed model in crates/models/src/seed.rs).
#[cfg(test)]
mod props_seed {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        /// Why: an id's digest under a public seed (the stream's name) is anyone's to compute,
        /// so a producer can craft two ids of one digest and drop another's event. A node
        /// seeds every stream by a secret of its own, drawn at its start and never sent or
        /// stored: two nodes (or two starts of one) hash the same id in the same stream
        /// differently, one node hashes it the same every time (a retry is met), and none
        /// hashes it as the stream's name alone would.
        #[test]
        fn two_nodes_hash_the_same_id_differently(
            a in any::<u64>(),
            b in any::<u64>(),
            key in prop::collection::vec(any::<u8>(), 1..64),
        ) {
            prop_assume!(a != b);
            let of = |secret| digest(stream_seed_by(secret, "acme/s"), &key);
            prop_assert_eq!(of(a), of(a));
            prop_assert_ne!(of(a), of(b));
            prop_assert_eq!(stream_seed("acme/s"), stream_seed_by(secret(), "acme/s"));
            prop_assert_ne!(stream_seed("acme/s"), xxhash_rust::xxh3::xxh3_64(b"acme/s"));
            prop_assert_ne!(stream_seed("acme/s"), stream_seed("bolt/s"));
        }
    }

    /// The test hook: a secret fixed before the node first draws one, and only then.
    #[test]
    fn a_secret_is_fixed_only_before_it_is_drawn() {
        let fixed = fix_secret(7);
        assert_eq!(secret() == 7, fixed);
        assert!(!fix_secret(8));
        assert_ne!(secret(), 8);
    }
}

/// The window runs on a clock that cannot step: the wall clock read once at the start, then
/// seconds advanced by a monotonic clock. A wall clock set back left every id stored at a second
/// the window had passed (never a duplicate until it caught up) and one set forward past a
/// window dropped every kept id.
pub struct Clock {
    start_s: u64,
    base: std::time::Instant,
}

impl Clock {
    pub fn new(start_s: u64, base: std::time::Instant) -> Clock {
        Clock { start_s, base }
    }

    /// The second of `at`: the start's, and the whole seconds `at` is past `base`.
    pub fn at(&self, at: std::time::Instant) -> u64 {
        self.start_s + at.saturating_duration_since(self.base).as_secs()
    }

    /// The second now.
    pub fn now_s(&self) -> u64 {
        self.at(crate::clock::now())
    }
}

#[cfg(test)]
mod props_clock {
    use super::*;
    use proptest::prelude::*;
    use std::time::Duration;

    #[derive(Clone, Debug)]
    enum Step {
        /// Time passes (ms of the monotonic clock). The wall clock has no step: `Clock` reads none
        /// after its start, so whatever it does changes nothing here.
        Pass(u64),
        Check(u64),
    }

    fn steps() -> impl Strategy<Value = Vec<Step>> {
        prop::collection::vec(
            prop_oneof![
                3 => (0u64..40_000).prop_map(Step::Pass),
                5 => (0u64..6).prop_map(Step::Check),
            ],
            1..80,
        )
    }

    /// A check of the ids, the batch acknowledged at once (`confirm`): a claim that can drop a
    /// resend (rule `drop_acked_only`), the clock alone in question.
    fn acked(d: &mut Dedup, ids: &[u64], now: u64, dup: &mut Vec<bool>) {
        d.check(ids, now, dup);
        d.confirm(ids);
    }

    /// Repro: a 60 s window, ids checked at 1000..1100 s, the wall clock set back to 900 s,
    /// a resend at 901 s and again at 1000 s. Both came back new, as the window's floor stayed at
    /// the second before the step.
    #[test]
    fn a_wall_clock_set_back_does_not_hide_a_resend() {
        let mut d = Dedup::new(60, 3, 1 << 20);
        let mut dup = vec![];
        for t in 1000..=1100 {
            acked(&mut d, &[t], t, &mut dup);
        }
        acked(&mut d, &[7_000], 900, &mut dup);
        assert_eq!(dup, [false]);
        d.check(&[7_000], 901, &mut dup);
        assert_eq!(dup, [true], "a resend a second later, the clock set back");
        d.check(&[7_000], 1000, &mut dup);
        assert_eq!(dup, [true], "and when the clock came back to where it was");
    }

    #[test]
    fn the_clock_counts_seconds_from_its_start_whatever_the_wall_clock_does() {
        // a wall clock set forward past a window dropped every id kept: the clock has no wall
        // input after its start
        let base = crate::clock::now();
        let c = Clock::new(1_000, base);
        assert_eq!(c.at(base), 1_000);
        assert_eq!(c.at(base + Duration::from_millis(61_999)), 1_061);
    }

    /// Why (a mutant of `now_s`, a constant, missed): the clock reads now, from its start: a
    /// window counted at one second for good would keep every id for ever, or none.
    #[test]
    fn the_clock_reads_now_from_its_start() {
        let c = Clock::new(1_000, crate::clock::now());
        assert!((1_000..1_005).contains(&c.now_s()), "{}", c.now_s());
    }

    /// Why (a mutant of `node::dedup_now_s`, a constant, missed): the node's window counts from
    /// the wall clock as it started, its seconds on from there.
    #[test]
    fn the_node_s_window_clock_starts_at_the_wall_clock() {
        let (wall, at) = (crate::node::now_s(), crate::node::dedup_now_s());
        assert!(
            at + 5 >= wall && at <= wall + 5,
            "wall {wall}, window clock {at}"
        );
    }

    proptest! {
        /// Why: the window counted wall seconds. Fed through the clock (start plus monotonic
        /// seconds), an id kept at some second is a duplicate for as long as the window of that
        /// second lasts, whatever the wall clock did meanwhile.
        #[test]
        fn a_resend_within_the_window_is_a_duplicate_whatever_the_wall_clock_does(
            steps in steps(),
            start in 0u64..1_000_000,
        ) {
            let base = crate::clock::now();
            let c = Clock::new(start, base);
            let mut d = Dedup::new(60, 3, 1 << 20);
            let (mut elapsed, mut dup) = (0u64, vec![]);
            let mut kept: HashMap<u64, u64> = HashMap::new();
            for s in steps {
                match s {
                    Step::Pass(ms) => elapsed += ms,
                    Step::Check(id) => {
                        let at = base + Duration::from_millis(elapsed);
                        let now = c.at(at);
                        prop_assert_eq!(now, start + elapsed / 1000);
                        acked(&mut d, &[id], now, &mut dup);
                        if let Some(&t) = kept.get(&id)
                            && now <= t + 60
                        {
                            prop_assert!(dup[0], "id {} kept at {}, resent at {}", id, t, now);
                        }
                        if !dup[0] {
                            kept.insert(id, now);
                        }
                    }
                }
            }
        }

        /// Why: whatever second an index is handed (a clock stepped back), it never lets time
        /// run back: a resend within a window of the newest second it saw is a duplicate.
        #[test]
        fn an_index_handed_a_clock_that_steps_back_keeps_its_window(
            nows in prop::collection::vec(0u64..400, 2..60),
            id in 0u64..4,
        ) {
            let mut d = Dedup::new(60, 3, 1 << 20);
            let (mut dup, mut high, mut kept) = (vec![], 0u64, None::<u64>);
            for now in nows {
                acked(&mut d, &[id], now, &mut dup);
                high = high.max(now);
                if let Some(t) = kept
                    && high <= t + 60
                {
                    prop_assert!(dup[0], "kept at {}, resent at {} (newest seen {})", t, now, high);
                }
                if !dup[0] {
                    kept = Some(high);
                }
            }
        }
    }
}
