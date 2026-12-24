//! Owned streams, a node's side (the design notes B1/B2): the copy a node keeps of one
//! owned stream, and the checks it answers an owner's promise and append by. The model is
//! `crates/models/src/owned.rs` (`OwnedStreams`): its `Replica` is `Copy` here, its
//! `Promise(o, n)` is `Copy::promise`, its `Adopt(o, n)` is `Copy::accept`, and its
//! `Delete(n)` is the stream's delete floor (`Store::floor`), which both take as `floor`.
//!
//! A copy's entries are the batches of the stream's owner logs, one log per owner epoch, whose
//! sequence numbers are the stream's. Which log holds a sequence number is the copy's `log`:
//! runs of (the epoch of the owner that wrote them, the first sequence number of the run). An
//! owner that takes over at `len` with epoch `e` hands every node it writes to the runs of the
//! copy it took, cut at `len`, and `(e, len)` after them; a node that takes them has dropped
//! what it held past and against them (a batch of another epoch where the runs name `e` is no
//! longer on its log), without touching the store: like a delete, a truncation is logical, and
//! the bytes go when their segments do.

use crate::proto::Fence;
use crate::summary::Db;
use anyhow::{Context, Result, bail};
use redb::{ReadableDatabase, ReadableTable, TableDefinition};
use std::collections::VecDeque;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};

#[doc(hidden)] // (a cluster's owner decides by the same rules: `ext::Ext::owner`)
pub mod decide;
pub(crate) mod replica;
use replica::{Action, Answer, Event, Observe, Replica};

/// The version of a copy's record (`Copy::encode`). 2: what the owner said was acknowledged of
/// the log (`Copy::acked`); a record of version 1 reads with none. 3: the stream's checkpoint
/// (`Copy::ckpt`); a record of version 2 or 1 reads with none. 4: where the log is gone below
/// (`Copy::gone`); a record of an older version reads with none (0).
const VERSION: u8 = 4;
/// The oldest version read: 3 (no gone point), the N-1 release's. 1 (no mark) and 2 (no
/// checkpoint) are refused by name (`decode_named`).
const OLDEST: u8 = 3;
/// The copies, a table of `streams.redb` (`summary::VERSION` 11; before, of `owned.redb`, under
/// the same name).
pub(crate) const TABLE: TableDefinition<&str, &[u8]> = TableDefinition::new("owned");

/// A node's copy of one owned stream (the model's `Replica`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Copy {
    /// The highest owner epoch this node promised or took a log of: it takes no log of an
    /// older owner (model rule `fence`).
    pub fence: u64,
    /// The log this node took: (owner epoch, first sequence number) per run, the epochs and
    /// the first sequence numbers rising, the first run at 0. The last run's epoch is the
    /// epoch of the owner whose log it took (the model's `log_epoch`).
    pub log: Vec<(u64, u64)>,
    /// How much of `log` its owner said was acknowledged (`Control::Own`'s `acked`), as far as
    /// the record was last written: readers read that far (F1-1, model rule
    /// `reads_committed`). The node keeps a newer one in RAM between writes (`LocalNode::
    /// committed`); a lower one is safe, as it is read less.
    pub acked: u64,
    /// The sequence number of the stream's latest checkpoint as its owner told it, below
    /// `acked` (F1-4, model rule `ckpt_acked`): retention keeps the log from it (`Store::keep`,
    /// rule `keep_checkpoint`), and a takeover is handed it (`ControlResp::Copy`'s `ckpt`).
    /// One the node's retention took is not this node's (rule `ckpt_held`).
    pub ckpt: Option<u64>,
    /// Below this the node holds the log as gone, by a source's retention (`Control::Own`'s
    /// `gone`, F1-2): how far it holds the log counts from here (`LocalNode::held_copy`). In
    /// the record, written with the log it took before any answer says it (model rule
    /// `gone_durable`: kept only in the stream's summary, a restart before its checkpoint forgot
    /// it, and this copy of the newest owner's log, holding less than older ones, outranked
    /// them at a takeover).
    pub gone: u64,
}

/// A node's mark when it takes log `new` in place of `old`, whose mark was `old_mark`, from an
/// owner that says `acked` of `new` is acknowledged (model rule `reads_committed`): the old
/// mark carries over where `new` holds what it covered (the same runs below it), as every
/// later owner holds an acknowledged entry at its number. So a takeover that is not yet held
/// by a majority, or never is, hides nothing acknowledged; a new stream of the name after a
/// delete (other runs) carries nothing.
pub fn carry(old: &[(u64, u64)], old_mark: u64, new: &[(u64, u64)], acked: u64) -> u64 {
    decide::carry(old, old_mark, new, acked)
}

pub use leader0_wire::proto::Refused;

impl Copy {
    /// The epoch the copy ranks by when it is handed over: the epoch of the owner whose log
    /// it took, not that of its last entry's writer (model rule `stamp_epoch`, Raft's figure
    /// 8: an older owner's entries a newer one took and acknowledged must outrank a middle
    /// owner's left on a minority).
    pub fn rank(&self) -> u64 {
        decide::rank(&self.log)
    }

    /// The runs a promise or a read of the copy hands over (`LocalNode::owned_control`;
    /// an owner's request is answered them whole): those that start at or
    /// below `held`, what the node holds of the log (model rule `rank_held`). An owner ranks
    /// a copy by the last of them, then by `held` (the SDK's `best`): one that took a newer
    /// owner's runs before it held their inherited prefix (a catch-up whose source went)
    /// ranks by the run it holds to, never above an older copy holding more of what that
    /// owner inherited.
    pub fn runs_held(&self, held: u64) -> Vec<(u64, u64)> {
        decide::runs_held(&self.log, held)
    }

    /// The epoch of the owner log that holds sequence number `seq` on this copy's log.
    pub fn epoch_at(&self, seq: u64) -> Option<u64> {
        decide::epoch_at(&self.log, seq)
    }

    /// How far this copy holds its log without a gap, known to hold it to `from` (0, or
    /// what an earlier call gave for the same log): `next(epoch, seq)` is the end of the
    /// batch of that owner log that starts at `seq`, if the node holds one. A batch that would
    /// run past its run's end is not the log's (a loser's, cut by a later run).
    pub fn held(&self, from: u64, next: impl FnMut(u64, u64) -> Option<u64>) -> u64 {
        decide::held(&self.log, from, next)
    }

    /// How far from 0 this copy's log is held or went with retention (F1-2): `trimmed(epoch)`
    /// is where that owner log here stops being so (`Frontier::contiguous`). What retention
    /// took is held: an owner numbers on from it, never from 0 again.
    pub fn trimmed_to(&self, trimmed: impl Fn(u64) -> u64) -> u64 {
        decide::trimmed_to(&self.log, trimmed)
    }

    /// How far a reader may read owner log `epoch` of this copy (F1-1): to the end of its
    /// run, and no further than `committed`, what the owner of the log told this node was
    /// acknowledged of it (model rule `reads_committed`). 0: a log not on the runs.
    pub fn visible_end(&self, epoch: u64, committed: u64) -> u64 {
        decide::visible_end(&self.log, epoch, committed)
    }

    /// An owner of `epoch` taking over asks for this copy (the model's `Promise(o, n)`, of
    /// `Owner::takeover`): the node raises its fence to the epoch, and hands its copy over.
    /// Refused if the stream is deleted below the epoch (model rule `delete_refuses`), or if
    /// the node promised this epoch or a newer one (model rule `fence`).
    pub fn promise(&mut self, epoch: u64, floor: u64) -> Result<Copy, Refused> {
        let handed = decide::promise(self, epoch, floor)?;
        self.fence = epoch;
        Ok(handed)
    }

    /// The owner of `epoch` writes to this node with its log's runs (the model's `Adopt(o,
    /// n)`, of `Owner::append`). Refused if the epoch, or an entry of the log, is deleted
    /// (model rule `delete_refuses`: a deleted copy takes no log), or if the node is fenced
    /// at a newer epoch (model rule `fence`: a zombie owner stops at its next batch). Else the
    /// node takes the log in place of its own (model rule `truncate_losers`: what it held
    /// past and against it is no longer on it). True: the copy changed and is to be stored
    /// before the owner is answered.
    pub fn accept(&mut self, epoch: u64, log: &[(u64, u64)], floor: u64) -> Result<bool, Refused> {
        let Some(next) = decide::accept(self, epoch, log, floor, false)? else {
            return Ok(false);
        };
        self.acked = next.acked;
        self.ckpt = next.ckpt;
        self.gone = next.gone;
        self.fence = next.fence;
        self.log = next.log;
        Ok(true)
    }

    /// The owner of the copy's log says its source's retention left the log at `gone`: what
    /// the node lacks below it is gone (model `skip_trimmed`). True if the gone point grew.
    /// Malformed (and the copy as it was) past what the owner inherited at its takeover (below
    /// its own run) or knows acknowledged: past that its word is no source's; and no log ends
    /// at u64::MAX. (One `handed` off or pulled says how far its source held the log.)
    pub fn go(&mut self, gone: u64, handed: bool) -> Result<bool, Refused> {
        let (grew, next) = decide::go(self, gone, handed)?;
        self.gone = next;
        Ok(grew)
    }

    /// The owner of the copy's log says `acked` of it is acknowledged, and that its latest
    /// checkpoint is `ckpt`: true if the mark or the checkpoint grew. A checkpoint is taken
    /// only below the mark (model rule `ckpt_acked`), and only where the node `keeps` it, as
    /// its retention left it (rule `ckpt_held`): asked of a told checkpoint that is not the
    /// copy's already (it pins retention: once, not at every request of the owner's). The
    /// copy's own is dropped where it is `still` not held (a catch-up's gone point past it).
    pub fn mark(
        &mut self,
        acked: u64,
        ckpt: Option<u64>,
        still: impl Fn(u64) -> bool,
        keeps: impl Fn(u64) -> bool,
    ) -> bool {
        let old_still = self.ckpt.is_some_and(still);
        let keep = decide::keep_candidate(self.acked, self.ckpt, acked, ckpt, old_still);
        let told_kept = keep.is_some_and(keeps);
        let (grew, new_acked, new_ckpt) =
            decide::mark(self.acked, self.ckpt, acked, ckpt, old_still, told_kept);
        self.acked = new_acked;
        self.ckpt = new_ckpt;
        grew
    }

    /// The copy's record: its version, the fence, the mark, one past the checkpoint (0: none),
    /// the gone point, the runs, and a CRC-32C of them.
    pub fn encode(&self) -> Vec<u8> {
        let mut v = vec![VERSION];
        v.extend_from_slice(&self.fence.to_le_bytes());
        v.extend_from_slice(&self.acked.to_le_bytes());
        v.extend_from_slice(&self.ckpt.map_or(0, |k| k + 1).to_le_bytes());
        v.extend_from_slice(&self.gone.to_le_bytes());
        v.extend_from_slice(&(self.log.len() as u32).to_le_bytes());
        for (e, s) in &self.log {
            v.extend_from_slice(&e.to_le_bytes());
            v.extend_from_slice(&s.to_le_bytes());
        }
        let c = crc(&v);
        v.extend_from_slice(&c.to_le_bytes());
        v
    }

    /// A record `encode` wrote (or version 3 did, with no gone point), or None: another version,
    /// damaged, not a log (`log`'s order, an epoch above the fence), a checkpoint at or past
    /// the mark, or a gone point `go` would refuse (past the last run's start and the mark,
    /// or u64::MAX: the node would say it held numbers no node had).
    pub fn decode(b: &[u8]) -> Option<Copy> {
        let (body, sum) = b.split_last_chunk::<4>()?;
        let (&version, rest) = body.split_first()?;
        if !(OLDEST..=VERSION).contains(&version) || crc(body) != u32::from_le_bytes(*sum) {
            return None;
        }
        let (fence, mut rest) = rest.split_first_chunk::<8>()?;
        let mut next = || {
            let (a, r) = rest.split_first_chunk::<8>()?;
            rest = r;
            Some(u64::from_le_bytes(*a))
        };
        let acked = next()?;
        let ckpt = next()?.checked_sub(1);
        // (version 3: no gone point)
        let gone = if version == VERSION { next()? } else { 0 };
        let (n, mut rest) = rest.split_first_chunk::<4>()?;
        let n = u32::from_le_bytes(*n) as usize;
        if rest.len() != n.checked_mul(16)? {
            return None;
        }
        let mut log = vec![];
        while let Some((e, r)) = rest.split_first_chunk::<8>() {
            let (s, r) = r.split_first_chunk::<8>()?;
            log.push((u64::from_le_bytes(*e), u64::from_le_bytes(*s)));
            rest = r;
        }
        let c = Copy {
            fence: u64::from_le_bytes(*fence),
            log,
            acked,
            ckpt,
            gone,
        };
        let below = c.ckpt.is_none_or(|k| k < c.acked);
        // (a gone point `go` would take, of a copy handed off: `held_copy` counts from it)
        let gone_ok = c.gone < u64::MAX;
        let log_ok = c.log.is_empty() || is_log(&c.log);
        (log_ok && c.rank() <= c.fence && below && gone_ok).then_some(c)
    }
}

/// Whether runs are a log: the first at sequence 0, of an owner (epoch 1 or more), and the
/// epochs and the first sequence numbers rising from run to run.
fn is_log(log: &[(u64, u64)]) -> bool {
    decide::is_log(log)
}

/// The CRC-32C of a copy's record (under Kani any value: the crate's runs CPU instructions
/// Kani does not take, and what a CRC is does not matter to what `decode` accepts).
#[cfg(not(kani))]
fn crc(b: &[u8]) -> u32 {
    crc32c::crc32c(b)
}
#[cfg(kani)]
use proofs::crc;

/// The node's copies of its owned streams, in `streams.redb` (`TABLE`): a change is on stable
/// storage before the owner is answered (an owner counts a promise or a log taken, and a
/// promise forgotten in a restart would let a zombie write again).
pub struct Copies {
    db: Db,
    /// The copies' open group (`Group`), held while a request reads its stream's copy, runs
    /// its engine to its write and inserts it, while a group commits, and from a write's
    /// commit through its `Keep`: what follows a stream's write follows them in the order
    /// they were stored.
    pub(crate) writes: parking_lot::Mutex<Group>,
    /// A group's commit, or a stream's request carried on past it (`Group::busy`).
    committed: parking_lot::Condvar,
    /// The requests on their way into a group (`drive` with `wait`, before their write is in
    /// it or they found none to make): a group commits once none is, or at `GROUP_WAIT`.
    arriving: std::sync::atomic::AtomicUsize,
    /// The longest a written request waits for others on their way into its group
    /// (`GROUP_WAIT`; a test's own).
    pub(crate) group_wait: std::time::Duration,
    /// The most streams' writes one group commits (`GROUP_MAX`; a test's own).
    pub(crate) group_max: usize,
    /// This node boot's incarnation, carried in each request's correlation id (`replica::Id`):
    /// a completion from an earlier boot is stale and releases no reply.
    incarnation: u64,
    /// The next request's correlation sequence number for this boot.
    next_seq: AtomicU64,
}

/// The longest a written request waits for others on their way into its group before it
/// commits the group itself (`drive`).
const GROUP_WAIT: std::time::Duration = std::time::Duration::from_millis(2);
/// The most streams' writes one group commits.
const GROUP_MAX: usize = 256;

/// The copies' group commit (`Copies::drive`; crates/models/src/owned_group.rs, `OwnedGroup`):
/// the requests of several streams that wait together insert their records into one redb
/// write transaction, and one durable commit (`Db::durable`, one fsync) covers them all. A
/// request is answered only after its group's commit (rule `reply_after_commit`), a group
/// takes one write of a stream (rule `one_per_stream`: a second request of it waits for the
/// first's commit and `Keep`, and then reads what is durable), and a failed commit fails every
/// request of it, and every one after (rule `fail_all`: the node is fenced).
#[derive(Default)]
pub(crate) struct Group {
    /// The open group's transaction, from its first write to its commit.
    tx: Option<redb::WriteTransaction>,
    /// The records inserted into it.
    staged: usize,
    /// The open group's generation (the next commit's), from 1.
    open: u64,
    /// The last generation committed (or failed).
    done: u64,
    /// The first generation whose commit failed: it and every later one fail.
    failed: Option<(u64, String)>,
    /// Each stream with a write in the open group, or committed and its request not yet
    /// carried on past its `Keep`: the generation of its write.
    busy: std::collections::HashMap<String, u64>,
}

impl Group {
    fn failed(&self, generation: u64) -> Option<&str> {
        let (from, why) = self.failed.as_ref()?;
        (generation >= *from).then_some(why.as_str())
    }
}

/// A request on its way into a group (`Copies::arriving`), until dropped.
struct Arriving<'a>(&'a Copies);

impl Drop for Arriving<'_> {
    fn drop(&mut self) {
        self.0.arriving.fetch_sub(1, Ordering::SeqCst);
        self.0.committed.notify_all();
    }
}

impl Copies {
    /// The copies in `db`, the node's streams database. An `owned.redb` in `dir` (the copies
    /// of a node before `summary::VERSION` 11, which the release before this one carried into
    /// it) is refused, and kept: a node without it would hold no fence.
    pub fn open(db: &Db, dir: &Path) -> Result<Copies> {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        Self::open_incarnation(db, dir, NEXT.fetch_add(1, Ordering::Relaxed))
    }

    /// `open` for a node boot `incarnation` (the incarnation its store booted with).
    pub fn open_incarnation(db: &Db, dir: &Path, incarnation: u64) -> Result<Copies> {
        let file = dir.join("owned.redb");
        if file.try_exists()? {
            bail!(
                "{}: the owned streams of a node before streams.redb 11, which this release does \
                 not carry: start the node once with the release before this one, which carries \
                 it into streams.redb, then with this one",
                file.display()
            );
        }
        Ok(Copies {
            db: db.share(),
            writes: parking_lot::Mutex::new(Group {
                open: 1,
                ..Default::default()
            }),
            committed: Default::default(),
            arriving: Default::default(),
            group_wait: GROUP_WAIT,
            group_max: GROUP_MAX,
            incarnation,
            next_seq: AtomicU64::new(0),
        })
    }

    /// `open` of the streams database in `dir` (the tests').
    #[cfg(test)]
    pub(crate) fn open_dir(dir: &Path) -> Result<Copies> {
        let db = Db::open(&dir.join("streams.redb"), 1 << 20).map_err(anyhow::Error::msg)?;
        Copies::open(&db, dir)
    }

    pub(crate) fn incarnation(&self) -> u64 {
        self.incarnation
    }

    pub(crate) fn next_id(&self) -> crate::owned::replica::Id {
        crate::owned::replica::Id::new(
            self.incarnation,
            self.next_seq.fetch_add(1, Ordering::Relaxed),
        )
    }

    pub(crate) fn fence_node(&self) {
        self.db.fence_now();
    }

    fn db(&self) -> &redb::Database {
        self.db.redb()
    }

    /// Every stream's copy that has taken a log (`LocalNode::committed` starts from their
    /// marks). One that does not decode is an error, as it is to `get`: left out, its stream's
    /// readers would read past its mark. Limitation: a read of every record at a node's start;
    /// by stream on first use if owned streams grow to millions a node.
    pub fn all(&self) -> Result<Vec<(String, Copy)>> {
        let tx = self.db().begin_read()?;
        let t = tx.open_table(TABLE)?;
        let mut out = vec![];
        for r in t.iter()? {
            let (k, v) = r?;
            let c = decode_named(k.value(), v.value())?;
            if !c.log.is_empty() {
                out.push((k.value().to_string(), c));
            }
        }
        Ok(out)
    }

    /// The fence of every stream whose record holds one (`Copy::fence` > 0), including a
    /// promise that has not yet taken a log: the node's in-memory gate against plain writer
    /// batches on a stream an owner has promised. A record that does not decode is an error:
    /// left out, it forgot the fence, and the node took a plain writer's batch on the stream
    /// (features/damage.feature).
    pub fn fences(&self) -> Result<Vec<(String, u64)>> {
        let tx = self.db().begin_read()?;
        let t = tx.open_table(TABLE)?;
        let mut out = vec![];
        for r in t.iter()? {
            let (k, v) = r?;
            let c = decode_named(k.value(), v.value())?;
            if c.fence != 0 {
                out.push((k.value().to_string(), c.fence));
            }
        }
        Ok(out)
    }

    /// The fences of the `max` records past the name `after` (`fences`, a page of it), each with
    /// the epoch of the owner whose log the copy took (0: none), and the last name looked at, None
    /// once there is no record past it.
    pub fn fences_page(&self, after: &str, max: usize) -> Result<(Vec<Fence>, Option<String>)> {
        use std::ops::Bound::{Excluded, Unbounded};
        let tx = self.db().begin_read()?;
        let t = tx.open_table(TABLE)?;
        let (mut out, mut looked) = (vec![], None);
        let mut past = t.range::<&str>((Excluded(after), Unbounded))?;
        for r in past.by_ref().take(max.max(1)) {
            let (k, v) = r?;
            let c = decode_named(k.value(), v.value())?;
            if c.fence != 0 {
                out.push(Fence {
                    stream: k.value().to_string(),
                    fence: c.fence,
                    owner: c.rank(),
                });
            }
            looked = Some(k.value().to_string());
        }
        let more = past.next().transpose()?.is_some();
        Ok((out, looked.filter(|_| more)))
    }

    /// The node's copy of the stream (an empty one if it has none). A record that does not
    /// decode is an error, never an empty copy: that would forget a fence.
    pub fn get(&self, stream: &str) -> Result<Copy> {
        let tx = self.db().begin_read()?;
        read(stream, tx.open_table(TABLE)?.get(stream)?)
    }

    /// Runs a replica request's engine while holding the copies write lock (`wait`: block for
    /// another write; else return Ok(None) when the lock is busy, or the stream has a write
    /// not yet carried on), reading the stream's copy, answering the engine's
    /// `Observe(Floor)`/`Observe(Pin)` inside this lock (the pin look is the same look as any
    /// write), writing a `Persist` into the open group and waiting for the group's durable
    /// commit (`Group`), and running the `Keep` actions in write order before letting the lock
    /// go. Once the engine asks for an action outside the lock (`Observe(Held)`, `Acked`,
    /// `GoneBelow`, `StoreBatch`, `Reply`) it is returned with the engine, so the caller
    /// performs it in the request's order.
    ///
    /// `start`: creates the engine over the recovered copy and its first request event (used
    /// when no probe ran, or after a probe found the lock busy). `resume` continues a probe's
    /// engine when its write is needed: `Replica::restart` rebuilds its request over the copy
    /// just read under this lock, so the decision and checkpoint pin run in the same look as
    /// the write (never reusing the probe's earlier look).
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn drive<F, P, K>(
        &self,
        stream: &str,
        wait: bool,
        floor: u64,
        resume: Option<Replica>,
        start: &mut Option<F>,
        mut pin: P,
        mut keep: K,
    ) -> Result<Option<Drive>>
    where
        F: FnOnce(Copy) -> (Replica, Event),
        P: FnMut(u64, &[(u64, u64)]) -> bool,
        K: FnMut(Option<u64>),
    {
        if wait {
            self.arriving.fetch_add(1, Ordering::SeqCst);
        }
        let mut g = match wait {
            true => self.writes.lock(),
            false => match self.writes.try_lock() {
                Some(g) if !g.busy.contains_key(stream) => g,
                _ => return Ok(None),
            },
        };
        // (declared after the lock, so dropped before it: a commit waiting for this request is
        // told under the lock, never between its look at `arriving` and its wait, the review
        // of this change)
        let mut arriving = wait.then(|| Arriving(self));
        let r = self.drive_locked(
            &mut g,
            &mut arriving,
            (stream, wait, floor),
            resume,
            start,
            &mut pin,
            &mut keep,
        );
        drop(arriving);
        // (a write opened for a look alone lets the database's other writers in)
        if g.staged == 0 {
            g.tx = None;
        }
        r
    }

    /// `drive` once its lock is taken (`g`), `arriving` its request's mark until its write is
    /// in the group.
    #[allow(clippy::too_many_arguments)]
    fn drive_locked<F, P, K>(
        &self,
        g: &mut parking_lot::MutexGuard<'_, Group>,
        arriving: &mut Option<Arriving<'_>>,
        (stream, wait, floor): (&str, bool, u64),
        resume: Option<Replica>,
        start: &mut Option<F>,
        pin: &mut P,
        keep: &mut K,
    ) -> Result<Option<Drive>>
    where
        F: FnOnce(Copy) -> (Replica, Event),
        P: FnMut(u64, &[(u64, u64)]) -> bool,
        K: FnMut(Option<u64>),
    {
        // (a stream's write waits for the one before it to be durable and carried on past its
        // `Keep`, rule `one_per_stream`; then the copy read here is the durable one, as no
        // other write of it is in the open group)
        loop {
            if let Some(why) = g.failed(g.open) {
                bail!("owned stream {stream:?}: the copies' database failed: {why}");
            }
            match g.busy.get(stream) {
                None => break,
                Some(&generation) if generation == g.open => self.commit(g),
                Some(_) => self.committed.wait(g),
            }
        }
        // (read in the write that stores its record, under redb's one writer: another `Copies`
        // of the same database, a node opened again while the one closing still holds it, may
        // be committing a newer record of the stream, the review of this change; the look of a
        // probe, which stores nothing, reads what is committed)
        let old = match wait {
            true => {
                if g.tx.is_none() {
                    g.tx = Some(self.db.write()?);
                }
                let tx = g.tx.as_ref().context("the open group's transaction")?;
                read(stream, tx.open_table(TABLE)?.get(stream)?)?
            }
            false => self.get(stream)?,
        };
        let (mut engine, actions) = match (resume, start.take()) {
            (Some(mut engine), _) => {
                // (a probe's decision ran outside the write lock; rebuild the request over the
                // copy read under this lock, so its checkpoint pin and decision are in the
                // same look as the write, as the old blocking retry did)
                let event = engine
                    .restart(old)
                    .context("a pending request to rebuild")?;
                let actions = engine.step(event);
                (engine, actions)
            }
            (None, Some(make)) => {
                let (mut engine, event) = make(old);
                let actions = engine.step(event);
                (engine, actions)
            }
            (None, None) => bail!("owned stream {stream:?}: no request to drive"),
        };
        let mut queue: VecDeque<Action> = actions.into();
        let mut wrote = false;
        loop {
            let action = queue.pop_front().context("the replica emitted no reply")?;
            match action {
                Action::Observe(Observe::Floor { id }) => {
                    let next = engine.step(Event::Floor { id, floor });
                    push_front(&mut queue, next);
                }
                Action::Observe(Observe::Pin { id, k, log }) => {
                    let kept = pin(k, &log);
                    let next = engine.step(Event::Pin { id, kept });
                    push_front(&mut queue, next);
                }
                Action::Keep(ckpt) => keep(ckpt),
                Action::Persist { id, record } => {
                    if !wait {
                        let _ = record;
                        return Ok(Some(Drive::Wait { engine }));
                    }
                    anyhow::ensure!(
                        !wrote,
                        "owned stream {stream:?}: a second write of a request"
                    );
                    wrote = true;
                    let generation = g.open;
                    let written = self.insert(g, stream, &record);
                    if let Err(e) = &written {
                        self.fail(g, e);
                    } else {
                        g.busy.insert(stream.to_string(), generation);
                        // (in the group: a commit waits no more for this request)
                        drop(arriving.take());
                        self.wait_commit(g, generation);
                        g.busy.remove(stream);
                        self.committed.notify_all();
                    }
                    match g.failed(generation) {
                        None => {
                            let next = engine.step(Event::Persisted { id });
                            push_front(&mut queue, next);
                        }
                        Some(why) => {
                            // (a redb failure is fatal for the node, never retried and then
                            // acknowledged; `db.write`/`db.durable` already fence on their
                            // errors, and any table error fences here too, `fail`)
                            let why = why.to_string();
                            let next = engine.step(Event::PersistFailed { id });
                            for action in next {
                                if matches!(action, Action::FenceNode) {
                                    self.fence_node();
                                }
                            }
                            return Err(written.err().unwrap_or_else(|| anyhow::anyhow!(why)));
                        }
                    }
                }
                outer @ (Action::Observe(Observe::Held { .. })
                | Action::Acked { .. }
                | Action::GoneBelow { .. }
                | Action::StoreBatch { .. }
                | Action::Reply { .. }
                | Action::FenceNode) => {
                    queue.push_front(outer);
                    return Ok(Some(Drive::Ready {
                        engine,
                        // (the queue's own buffer: no second allocation per request)
                        actions: Vec::from(queue),
                    }));
                }
            }
        }
    }

    /// `record` into the open group's transaction (opened by the read of its copy).
    fn insert(&self, g: &mut Group, stream: &str, record: &Copy) -> Result<()> {
        self.db.fault("owned:insert").map_err(anyhow::Error::msg)?;
        let tx = g.tx.as_ref().context("the open group's transaction")?;
        tx.open_table(TABLE)?
            .insert(stream, record.encode().as_slice())?;
        g.staged += 1;
        Ok(())
    }

    /// Waits until the group of `generation` committed: committing it once no request is on
    /// its way into it, at `group_wait`, or at `group_max` streams. (Each commit follows a
    /// look at `done` under the lock: never a group another request committed meanwhile.)
    fn wait_commit(&self, g: &mut parking_lot::MutexGuard<'_, Group>, generation: u64) {
        let until = crate::clock::now() + self.group_wait;
        let mut waited = false;
        while g.done < generation {
            let more = self.arriving.load(Ordering::SeqCst) > 0 && g.busy.len() < self.group_max;
            if more && !waited {
                waited = self.committed.wait_until(g, until).timed_out();
            } else {
                self.commit(g);
            }
        }
    }

    /// The open group made durable (one `Db::durable`), or failed: either way done, and its
    /// requests told.
    fn commit(&self, g: &mut Group) {
        // (a group commits only with a write in it: its transaction is open)
        let r = (g.tx.take())
            .context("the open group's transaction")
            .and_then(|tx| Ok(self.db.durable(tx)?));
        match r {
            Ok(()) => {
                g.staged = 0;
                g.done = g.open;
                g.open += 1;
                self.committed.notify_all();
            }
            Err(e) => self.fail(g, &e),
        }
    }

    /// The open group failed (its transaction dropped uncommitted): it and every later one
    /// fail, and the node is fenced (Ack means durable).
    fn fail(&self, g: &mut Group, e: &anyhow::Error) {
        self.db.fence_now();
        g.tx = None;
        g.staged = 0;
        g.failed.get_or_insert((g.open, format!("{e:#}")));
        // (the failed generation stays the open one: every request of it, and after it, fails)
        g.done = g.open;
        self.committed.notify_all();
    }

    /// The stream given up: its copy keeps its fence alone, stored before this returns
    /// (`LocalNode::released`). Unless `wait`, none if that would wait on the disk
    /// (`drive`): most streams given up are no owned stream's, and store nothing.
    pub fn forget(&self, stream: &str, wait: bool) -> Result<Option<()>> {
        let id = self.next_id();
        let inc = self.incarnation;
        let mut start = Some(move |old: Copy| (Replica::new(inc, old), Event::Release { id }));
        let Some(drive) = self.drive(stream, wait, 0, None, &mut start, |_, _| false, |_| ())?
        else {
            return Ok(None);
        };
        match drive {
            Drive::Wait { .. } => Ok(None),
            Drive::Ready { engine, actions } => {
                Ok(finish_actions(engine, actions, |_| Ok(()))?.map(|_| ()))
            }
        }
    }

    /// `Copy::promise` of the stream's copy, stored before it returns: the copy handed over.
    pub fn promise(&self, stream: &str, epoch: u64, floor: u64) -> Result<Result<Copy, Refused>> {
        let id = self.next_id();
        let inc = self.incarnation;
        let mut start = Some(move |old: Copy| {
            (
                Replica::new(inc, old),
                Event::Promise {
                    id,
                    epoch,
                    written: false,
                },
            )
        });
        let (engine, actions) =
            wait_for(self.drive(stream, true, floor, None, &mut start, |_, _| false, |_| ())?)?;
        let answer = finish_actions(engine, actions, |_| Ok(()))?.expect("a promise answers");
        let (fence, log, _held, acked, refused, ckpt, gone) =
            answer.copy_fields().expect("a promise is not a release");
        match refused {
            Some(r) => Ok(Err(r)),
            None => Ok(Ok(Copy {
                fence,
                log,
                acked,
                ckpt,
                gone,
            })),
        }
    }

    /// `Copy::accept` of the stream's copy, `Copy::mark` of `acked` and `ckpt` (the engine
    /// computes whether the copy's own checkpoint is still held from `gone`; `still` only
    /// gates the pin of the checkpoint the request names, through `keeps`), and `Copy::go` of
    /// `gone` (the request's told gone point, which the engine takes only when `write_mark` is
    /// true, as `owned_control`'s `told_gone` did), stored before it returns if the log, the
    /// checkpoint or the gone point changed, or if
    /// the mark grew and `write_mark` (a request with no batch: an owner's tell, off the path
    /// an append waits on): the copy. Then `kept` of the checkpoint stored, if it changed or
    /// `keeps` was asked (it pins: `Store::keep` lets go of what the copy did not take), in
    /// the order of the writes: a write before never sets retention back over a later one's
    /// (an earlier change's review). A checkpoint is on disk before retention goes by it: a restart never
    /// hands a claim one retention took. Unless `wait`, none if it would wait on the disk
    /// (`drive`).
    #[allow(clippy::too_many_arguments)]
    pub fn accept(
        &self,
        stream: &str,
        epoch: u64,
        (log, acked, ckpt, gone): (&[(u64, u64)], u64, Option<u64>, u64),
        floor: u64,
        write_mark: bool,
        (still, keeps): (impl Fn(u64) -> bool, impl Fn(u64) -> bool),
        kept: impl FnOnce(Option<u64>),
        wait: bool,
    ) -> Result<Option<Result<Copy, Refused>>> {
        let id = self.next_id();
        let inc = self.incarnation;
        let log = log.to_vec();
        let batch = (!write_mark).then(Vec::new);
        let mut start = Some(move |old: Copy| {
            (
                Replica::new(inc, old),
                Event::Own {
                    id,
                    epoch,
                    log,
                    batch,
                    gone,
                    acked,
                    ckpt,
                    handed: false,
                },
            )
        });
        let mut kept = Some(kept);
        let mut keep = move |ckpt| {
            if let Some(f) = kept.take() {
                f(ckpt);
            }
        };
        let pin = |k: u64, _log: &[(u64, u64)]| still(k) && keeps(k);
        let Some(drive) = self.drive(stream, wait, floor, None, &mut start, pin, &mut keep)? else {
            return Ok(None);
        };
        match drive {
            Drive::Wait { .. } => Ok(None),
            Drive::Ready { engine, actions } => {
                // The old helper returned the record without storing a batch; complete the
                // engine's post-accept actions synthetically (the production adapter performs
                // them: `LocalNode::owned_control`).
                Ok(finish_actions(engine, actions, |_| Ok(()))?.map(|answer| {
                    let (fence, log, _held, acked, refused, ckpt, gone) = answer
                        .copy_fields()
                        .expect("an own request is not a release");
                    match refused {
                        Some(r) => Err(r),
                        None => Ok(Copy {
                            fence,
                            log,
                            acked,
                            ckpt,
                            gone,
                        }),
                    }
                }))
            }
        }
    }
}

/// The result of a `Copies::drive` attempt.
pub(crate) enum Drive {
    /// The engine reached actions for the caller (after its persistence, if any).
    Ready {
        engine: Replica,
        actions: Vec<Action>,
    },
    /// `wait` was false and a write was needed: the probe engine carries the request to
    /// rebuild under the write lock. (A busy lock returns `Ok(None)`, `drive`.)
    Wait { engine: Replica },
}

impl Drive {
    /// A `wait = true` drive is always ready.
    pub(crate) fn ready(self) -> (Replica, Vec<Action>) {
        match self {
            Drive::Ready { engine, actions } => (engine, actions),
            Drive::Wait { .. } => unreachable!("a waiting drive is ready"),
        }
    }
}

/// Unwraps a `wait = true` drive's ready actions.
pub(crate) fn wait_for(d: Option<Drive>) -> Result<(Replica, Vec<Action>)> {
    Ok(d.expect("a waiting drive is ready").ready())
}

/// `actions` in front of what the `queue` holds. A queue just emptied (the request's usual
/// step) takes the step's own `Vec` whole: pushing each action grew a queue sized for one.
pub(crate) fn push_front(queue: &mut VecDeque<Action>, actions: Vec<Action>) {
    if queue.is_empty() {
        *queue = actions.into();
        return;
    }
    for action in actions.into_iter().rev() {
        queue.push_front(action);
    }
}

/// Completes an engine's outside-lock actions for the `Copies` test helpers and old wrappers:
/// `Observe(Held)` is answered with the whole log held (`u64::MAX`), `StoreBatch` as stored,
/// and the reply returned. (The production adapter in `node::ownership` does the real store
/// observations and batch store.)
fn finish_actions(
    mut engine: Replica,
    actions: Vec<Action>,
    mut on_other: impl FnMut(&Action) -> Result<()>,
) -> Result<Option<Answer>> {
    let mut queue: VecDeque<Action> = actions.into();
    loop {
        let Some(action) = queue.pop_front() else {
            return Ok(None);
        };
        match action {
            Action::Observe(Observe::Held { id }) => {
                let acked = engine.awaiting_copy(id).map_or(0, |c| c.acked);
                let next = engine.step(Event::Held {
                    id,
                    held: u64::MAX,
                    acked,
                });
                push_front(&mut queue, next);
            }
            Action::StoreBatch { id, copy, .. } => {
                let next = engine.step(Event::Stored {
                    id,
                    refused: None,
                    copy,
                });
                push_front(&mut queue, next);
            }
            Action::Reply { answer, .. } => return Ok(Some(answer)),
            Action::Acked { .. } | Action::GoneBelow { .. } | Action::Keep(_) => {}
            Action::Observe(Observe::Floor { id }) => {
                let next = engine.step(Event::Floor { id, floor: 0 });
                push_front(&mut queue, next);
            }
            Action::Observe(Observe::Pin { id, .. }) => {
                let next = engine.step(Event::Pin { id, kept: false });
                push_front(&mut queue, next);
            }
            Action::Persist { .. } => {
                let _ = on_other(&action);
                bail!("unpersisted write in finish_actions");
            }
            Action::FenceNode => bail!("fenced"),
        }
    }
}

fn read(stream: &str, v: Option<redb::AccessGuard<'_, &[u8]>>) -> Result<Copy> {
    let Some(v) = v else {
        return Ok(Copy::default());
    };
    decode_named(stream, v.value())
}

/// `Copy::decode` of `stream`'s record, or an error that says why it does not read.
fn decode_named(stream: &str, b: &[u8]) -> Result<Copy> {
    if let Some(&v) = b.first().filter(|&&v| (1..OLDEST).contains(&v)) {
        bail!(
            "owned stream {stream:?}: its copy's record is of version {v}, which this node does \
             not read (it reads versions {OLDEST} and {VERSION}): a release before the owned \
             copy's version 3 wrote it; start the node with a release that reads it, or restore it"
        );
    }
    Copy::decode(b).with_context(|| {
        format!(
            "owned stream {stream:?}: its copy's record is damaged or of an unknown version: \
             replace the node empty (the design notes), or restore its data directory"
        )
    })
}

#[cfg(test)]
impl Copies {
    /// `accept`, waiting on the disk (the tests').
    #[allow(clippy::too_many_arguments)]
    fn accept_now(
        &self,
        stream: &str,
        epoch: u64,
        told: (&[(u64, u64)], u64, Option<u64>, u64),
        floor: u64,
        write_mark: bool,
        keeps: (impl Fn(u64) -> bool, impl Fn(u64) -> bool),
        kept: impl FnOnce(Option<u64>),
    ) -> Result<Result<Copy, Refused>> {
        let r = self.accept(stream, epoch, told, floor, write_mark, keeps, kept, true)?;
        Ok(r.expect("waited"))
    }
}

#[cfg(test)]
mod model_group;

#[cfg(test)]
mod props_owned {
    use super::*;
    use proptest::prelude::*;

    pub(super) fn copy() -> impl Strategy<Value = Copy> {
        let steps = prop::collection::vec((1u64..4, 1u64..4), 0..5);
        let acked = prop_oneof![Just(0), Just(u64::MAX), any::<u64>()];
        let ckpt = any::<prop::sample::Index>();
        let gone = any::<prop::sample::Index>();
        (steps, 0u64..3, acked, ckpt, gone).prop_map(|(steps, slack, acked, ckpt, gone)| {
            let (mut e, mut s, mut log) = (0, 0, vec![]);
            for (i, (de, ds)) in steps.into_iter().enumerate() {
                e += de;
                log.push((e, if i == 0 { 0 } else { s }));
                s += ds;
            }
            // (a checkpoint is below the mark, or none: half of them; a gone point is at most
            // the last run's start or the mark, below u64::MAX, or 0: half of them)
            let ckpt = (acked > 0 && ckpt.index(2) == 0).then(|| ckpt.index(acked as usize) as u64);
            let last = log.last().map_or(0, |r: &(u64, u64)| r.1);
            let bound = last.max(acked).min(u64::MAX - 1);
            let gone = match gone.index(2) {
                0 => 0,
                _ => gone.index((bound as usize).saturating_add(1)) as u64,
            };
            Copy {
                fence: e + slack,
                log,
                acked,
                ckpt,
                gone,
            }
        })
    }

    proptest! {
        /// Why (OwnedWriter rule `empty_asks`): a node that lost its disk learns from these pages
        /// which streams an owner fenced. A record a page's end passed over is a stream whose
        /// owner it takes a plain writer beside; a page that never says it is the last holds the
        /// node up. The pages in turn, of any size, are every fence once, each with its owner.
        #[test]
        fn the_pages_of_the_fences_are_every_fence_once(
            held in prop::collection::btree_map("[a-c]{1,3}", copy(), 0..12),
            max in 0usize..5,
        ) {
            let dir = tempfile::tempdir().unwrap();
            let db = Db::open(&dir.path().join("streams.redb"), 1 << 20).unwrap();
            let copies = Copies::open(&db, dir.path()).unwrap();
            let tx = copies.db().begin_write().unwrap();
            for (s, c) in &held {
                tx.open_table(TABLE).unwrap().insert(s.as_str(), c.encode().as_slice()).unwrap();
            }
            tx.commit().unwrap();
            let (mut got, mut after) = (vec![], String::new());
            for page in 0.. {
                let (fences, next) = copies.fences_page(&after, max).unwrap();
                prop_assert!(fences.len() <= max.max(1) && page <= held.len());
                got.extend(fences);
                match next {
                    Some(n) => after = n,
                    None => break,
                }
            }
            let all: Vec<Fence> = (held.iter())
                .filter(|(_, c)| c.fence > 0)
                .map(|(s, c)| Fence { stream: s.clone(), fence: c.fence, owner: c.rank() })
                .collect();
            prop_assert_eq!(got, all);
        }

        /// Why: a fence read back wrong after a restart lets a superseded owner write again,
        /// and runs read back wrong put a loser's entry on the log. A record reads back as
        /// it was written, and one damaged anywhere, cut short or longer, reads as nothing.
        #[test]
        fn a_copy_reads_back_and_damage_is_refused(c in copy(), at in any::<prop::sample::Index>(), bit in 0u8..8, cut in any::<prop::sample::Index>()) {
            let b = c.encode();
            prop_assert_eq!(Copy::decode(&b), Some(c));
            let mut d = b.clone();
            d[at.index(b.len())] ^= 1 << bit;
            prop_assert_eq!(Copy::decode(&d), None);
            prop_assert_eq!(Copy::decode(&b[..cut.index(b.len())]), None);
            prop_assert_eq!(Copy::decode(&[&b[..], &[0]].concat()), None);
        }

        /// Why: a node's start reads its copies' fences (the gate against a plain writer's
        /// batch on an owned stream) and marks (how far its readers read) from every record,
        /// and left out one that did not decode: a record damaged on disk forgot the stream's
        /// fence, and the node took a plain writer's batch on a stream an owner had promised
        /// (features/damage.feature). A damaged record fails both reads, as it fails `get`,
        /// naming the stream; the copies beside it do not hide it.
        #[test]
        fn a_damaged_record_fails_the_start_s_reads(c in copy(), at in any::<prop::sample::Index>(), bit in 0u8..8, others in 0usize..3) {
            let dir = tempfile::tempdir().unwrap();
            let copies = Copies::open_dir(dir.path()).unwrap();
            let mut d = c.encode();
            let i = at.index(d.len());
            d[i] ^= 1 << bit;
            let tx = copies.db().begin_write().unwrap();
            {
                let mut t = tx.open_table(TABLE).unwrap();
                for i in 0..others {
                    t.insert(format!("ok-{i}").as_str(), &c.encode()[..]).unwrap();
                }
                t.insert("damaged", &d[..]).unwrap();
            }
            tx.commit().unwrap();
            for e in [copies.fences().map(|_| ()), copies.all().map(|_| ()), copies.get("damaged").map(|_| ())] {
                let e = format!("{:#}", e.expect_err("a damaged record read"));
                prop_assert!(e.contains("\"damaged\""), "{}", e);
            }
            // (an undamaged one reads as before)
            prop_assert_eq!(copies.get("ok-0").ok().filter(|_| others > 0), (others > 0).then(|| c.clone()));
        }
    }

    proptest! {
        /// Why: a record of version 1 (no mark) or 2 (no checkpoint) is of a release before
        /// the N-1 one (version 3's): this node reads 3 and 4 only, and refuses one of 1 or 2
        /// naming its version and what to do (Formats are versioned: old data is refused
        /// loudly, never read as empty). A version 3 record that names a checkpoint at or past
        /// its mark is not one `encode` wrote (model rule `ckpt_acked`), and is refused.
        #[test]
        fn a_record_of_version_1_or_2_is_refused_naming_its_version(c in copy()) {
            for version in [1u8, 2] {
                let mut v = vec![version];
                v.extend_from_slice(&c.fence.to_le_bytes());
                if version == 2 {
                    v.extend_from_slice(&c.acked.to_le_bytes());
                }
                v.extend_from_slice(&(c.log.len() as u32).to_le_bytes());
                for (e, s) in &c.log {
                    v.extend_from_slice(&e.to_le_bytes());
                    v.extend_from_slice(&s.to_le_bytes());
                }
                let sum = crc(&v);
                v.extend_from_slice(&sum.to_le_bytes());
                prop_assert_eq!(Copy::decode(&v), None);
                let why = format!("{:#}", decode_named("s", &v).unwrap_err());
                prop_assert!(why.contains(&format!("version {version}")), "{}", why);
                prop_assert!(why.contains("reads versions 3 and 4"), "{}", why);
                prop_assert!(why.contains("a release before"), "{}", why);
            }
            // (`encode` writes one past it: at u64::MAX there is no such record)
            let past = Copy { ckpt: Some(c.acked), ..c.clone() };
            if c.acked < u64::MAX {
                prop_assert_eq!(Copy::decode(&past.encode()), None);
            }
        }

        /// Why: a node upgraded over copies version 3 wrote keeps their fences, runs, marks and
        /// checkpoints (Formats are versioned: old data reads); they name no gone point, so
        /// how far a node holds the log counts from what its store holds, as before. A version
        /// 3 record reads as its copy with gone 0, and damage to it is refused.
        #[test]
        fn a_version_3_record_reads_with_no_gone_point(c in copy(), at in any::<prop::sample::Index>(), bit in 0u8..8) {
            let c = Copy { gone: 0, ..c };
            let mut v = vec![3];
            v.extend_from_slice(&c.fence.to_le_bytes());
            v.extend_from_slice(&c.acked.to_le_bytes());
            v.extend_from_slice(&c.ckpt.map_or(0, |k| k + 1).to_le_bytes());
            v.extend_from_slice(&(c.log.len() as u32).to_le_bytes());
            for (e, s) in &c.log {
                v.extend_from_slice(&e.to_le_bytes());
                v.extend_from_slice(&s.to_le_bytes());
            }
            let sum = crc(&v);
            v.extend_from_slice(&sum.to_le_bytes());
            prop_assert_eq!(Copy::decode(&v), Some(c.clone()));
            let i = at.index(v.len());
            v[i] ^= 1 << bit;
            prop_assert_eq!(Copy::decode(&v), None);
        }

        /// Why: a node counts how far it holds the log from its copy's gone point. A copy handed
        /// off leaves it past the last run's start and the mark, and must read back so after a
        /// restart; at u64::MAX, where no log ends, the record reads as nothing.
        #[test]
        fn a_record_s_gone_point_reads_back_past_the_mark_and_never_at_the_end(c in copy(), past in 1u64..4) {
            let bound = c.log.last().map_or(0, |r| r.1).max(c.acked).min(u64::MAX - 5);
            let held = Copy { gone: bound + past, ..c.clone() };
            prop_assert_eq!(Copy::decode(&held.encode()), Some(held));
            prop_assert_eq!(Copy::decode(&Copy { gone: u64::MAX, ..c }.encode()), None);
        }

        /// Why: what an owner says is gone below makes the node say it holds the log that far
        /// (F1-2), so it is taken only up to what the owner inherited or knows acknowledged
        /// (past that its word is no source's, and a node would say it held numbers no node
        /// had), never at u64::MAX, and never moves back; refused, the copy is as it was. What a
        /// copy handed off says is how far its source held the log: taken past that too.
        #[test]
        fn a_gone_point_is_taken_only_where_the_owner_may_say_it(c in copy(), handed in any::<bool>(), gone in prop_oneof![0u64..12, Just(u64::MAX), any::<u64>()]) {
            let mut m = c.clone();
            let bound = c.log.last().map_or(0, |r| r.1).max(c.acked);
            match m.go(gone, handed) {
                Ok(grew) => {
                    prop_assert!(gone < u64::MAX && (handed || gone <= bound));
                    prop_assert_eq!(grew, gone > c.gone);
                    prop_assert_eq!(m.gone, c.gone.max(gone));
                }
                Err(r) => {
                    prop_assert_eq!(r, Refused::Malformed);
                    prop_assert!(gone == u64::MAX || !handed && gone > bound);
                    prop_assert_eq!(&m, &c);
                }
            }
        }

        /// Why: a node's checkpoint bounds its retention, and a claim reads the checkpoint's
        /// body there (F1-4). A told checkpoint is taken only below the mark (rule
        /// `ckpt_acked`: a minority's checkpoint a later owner supersedes is never the
        /// stream's), only where the node still holds it (rule `ckpt_held`: retention may
        /// have taken it before the tell came), and never moves back; one the node holds is
        /// dropped where it is no longer held (an owner's catch-up past a source's retention).
        #[test]
        fn a_checkpoint_is_taken_below_the_mark_where_it_is_held(c in copy(), told in prop::option::of(0u64..8), acked in 0u64..8, from in 0u64..8) {
            let mut m = c.clone();
            // (asked of a told checkpoint that is new, once: it pins the node's retention)
            let asked = std::cell::Cell::new(vec![]);
            let keeps = |k| {
                let mut v = asked.take();
                v.push(k);
                asked.set(v);
                k >= from
            };
            let grew = m.mark(acked, told, |k| k >= from, keeps);
            let mine_before = c.ckpt.filter(|&k| k >= from);
            let new = told.filter(|&k| k < c.acked.max(acked) && Some(k) != mine_before);
            prop_assert_eq!(asked.take(), new.into_iter().collect::<Vec<_>>());
            let acked = c.acked.max(acked);
            let mine = c.ckpt.filter(|&k| k >= from);
            let theirs = told.filter(|&k| k < acked && k >= from);
            prop_assert_eq!(m.ckpt, mine.max(theirs));
            prop_assert_eq!(m.acked, acked);
            prop_assert_eq!(grew, (m.acked, m.ckpt) != (c.acked, c.ckpt));
            prop_assert_eq!(Copy::decode(&m.encode()), Some(m));
        }
    }

    proptest! {
        /// Why: a copy a node takes a takeover's log into is stored, and read back at the
        /// owner's next request: one `decode` refuses (a checkpoint the log carried over at
        /// or past a mark it did not) fails every request of the stream on the node, and a
        /// takeover that needs the node never finds its majority (the walk's case in
        /// `tests/owned.rs`). A copy that takes a newer owner's log,
        /// cut anywhere, reads back as it was stored.
        #[test]
        fn a_copy_that_takes_a_newer_log_reads_back(c in copy(), at in 0u64..12, up in 1u64..3, acked in 1u64..12, k in any::<prop::sample::Index>()) {
            let c = Copy { acked, ckpt: Some(k.index(acked as usize) as u64), gone: 0, ..c };
            let epoch = c.fence + up;
            let mut log: Vec<_> = c.log.iter().copied().filter(|r| r.1 < at).collect();
            log.push((epoch, if log.is_empty() { 0 } else { at }));
            let mut m = c.clone();
            prop_assert_eq!(m.accept(epoch, &log, 0), Ok(true));
            prop_assert_eq!(Copy::decode(&m.encode()), Some(m));
        }
    }

    /// Why: a checkpoint is an acknowledged entry, which every later owner's log holds at its
    /// number (`carry`, model rule `reads_committed`'s): a takeover keeps the node's
    /// checkpoint, and a new stream of the name after a delete (other runs) carries none.
    #[test]
    fn a_takeover_keeps_the_checkpoint_and_a_new_stream_carries_none() {
        let mut c = Copy {
            fence: 2,
            log: vec![(1, 0), (2, 3)],
            acked: 5,
            ckpt: Some(4),
            gone: 0,
        };
        assert_eq!(c.accept(4, &[(1, 0), (2, 3), (4, 6)], 0), Ok(true));
        assert_eq!((c.acked, c.ckpt), (5, Some(4)));
        assert_eq!(c.accept(6, &[(6, 0)], 5), Ok(true));
        assert_eq!((c.acked, c.ckpt), (0, None));
    }

    /// Why: a record whose count of runs is not its length's, whatever its CRC, is not one
    /// `encode` wrote: read as it parses, it would put runs on the copy that were never there,
    /// or drop some. Its count off by one either way, with a CRC that checks, reads as nothing.
    #[test]
    fn a_record_whose_count_is_not_its_length_is_refused() {
        let b = Copy {
            fence: 3,
            log: vec![(1, 0), (3, 2)],
            ..Default::default()
        }
        .encode();
        for n in [1u32, 3, u32::MAX] {
            let mut d = b.clone();
            d[33..37].copy_from_slice(&n.to_le_bytes());
            let at = d.len() - 4;
            let sum = crc(&d[..at]);
            d[at..].copy_from_slice(&sum.to_le_bytes());
            assert_eq!(Copy::decode(&d), None, "count {n}");
        }
    }

    /// Why: a node that gave the stream up says it holds none of it, and a superseded
    /// owner stays fenced (crates/models/src/owned.rs, OwnedLists rule `release_forgets`).
    #[test]
    fn a_copy_given_up_keeps_its_fence_alone_through_a_reopen() {
        let dir = tempfile::tempdir().unwrap();
        {
            let c = Copies::open_dir(dir.path()).unwrap();
            let told = (&[(1, 0), (3, 2)][..], 4, Some(1), 3);
            let keeps = (|_| true, |_| true);
            assert!(
                c.accept_now("s", 3, told, 0, true, keeps, |_| ())
                    .unwrap()
                    .is_ok()
            );
            assert_eq!(c.forget("s", false).unwrap(), None, "it waits on the disk");
            assert_eq!(c.forget("s", true).unwrap(), Some(()));
            assert_eq!(
                c.forget("s", false).unwrap(),
                Some(()),
                "nothing more to store"
            );
        }
        let c = Copies::open_dir(dir.path()).unwrap();
        let fence = Copy {
            fence: 3,
            ..Default::default()
        };
        assert_eq!(c.get("s").unwrap(), fence);
    }

    /// Why: an owner counts the promise and the log a node took; a restart must not hand
    /// a zombie a fence it already passed, nor a node forget the log it took.
    #[test]
    fn a_promise_and_a_log_taken_survive_a_reopen() {
        let dir = tempfile::tempdir().unwrap();
        {
            let c = Copies::open_dir(dir.path()).unwrap();
            assert_eq!(
                c.promise("s", 3, 0).unwrap(),
                Ok(Copy {
                    fence: 3,
                    log: vec![],
                    ..Default::default()
                })
            );
            assert_eq!(
                c.accept_now(
                    "s",
                    3,
                    (&[(1, 0), (3, 2)], 2, None, 0),
                    0,
                    true,
                    (|_| true, |_| true),
                    |_| ()
                )
                .unwrap()
                .map(|c| c.log),
                Ok(vec![(1, 0), (3, 2)])
            );
            // a mark that grew with a batch (`write_mark` false) is not written; a tell's is
            let same = (&[(1, 0), (3, 2)][..], 5, None, 0);
            assert_eq!(
                c.accept_now("s", 3, same, 0, false, (|_| true, |_| true), |_| ())
                    .unwrap()
                    .map(|c| c.acked),
                Ok(5)
            );
            assert_eq!(c.get("s").unwrap().acked, 2);
            assert_eq!(
                c.accept_now(
                    "s",
                    3,
                    (same.0, 4, Some(3), 0),
                    0,
                    true,
                    (|_| true, |_| true),
                    |_| ()
                )
                .unwrap()
                .map(|c| (c.acked, c.ckpt)),
                Ok((4, Some(3)))
            );
        }
        let c = Copies::open_dir(dir.path()).unwrap();
        // (a node opened again while the last one still closes shares its database)
        let again = Copies::open_dir(dir.path()).unwrap();
        assert!(std::ptr::eq(c.db(), again.db()));
        assert_eq!(
            c.get("s").unwrap(),
            Copy {
                fence: 3,
                log: vec![(1, 0), (3, 2)],
                acked: 4,
                ckpt: Some(3),
                gone: 0,
            }
        );
        assert_eq!(c.promise("s", 3, 0).unwrap(), Err(Refused::Fenced(3)));
        assert_eq!(
            c.accept_now(
                "s",
                2,
                (&[(2, 0)], 0, None, 0),
                0,
                false,
                (|_| true, |_| true),
                |_| ()
            )
            .unwrap(),
            Err(Refused::Fenced(3))
        );
        assert_eq!(c.promise("s", 4, 5).unwrap(), Err(Refused::Deleted(5)));
        assert_eq!(c.get("t").unwrap(), Copy::default());
    }

    /// Why: an owner newer than a delete that took its copy before the delete reached a
    /// majority would write the deleted entries back (model rule `delete_refuses`, beyond the
    /// model's owners, which are all older than the floor). A copy deleted below 5 hands an
    /// owner of 6 nothing, and takes no log of 6 that holds an entry of 1; a log that starts
    /// at 6 is a new stream of the name.
    /// Why: a request's pin lowers retention's bound before its copy is stored, and `kept`
    /// sets it to what the copy took after. Asked once per new checkpoint, not at every
    /// request (an earlier change's review, LOW3), and in the order of the writes: a write before never
    /// sets the bound back over a later one's (a dropped checkpoint's `None` after a later
    /// pin let retention take what that pin held: LOW2; `Copies::writes` keeps that order,
    /// which a test of threads did not catch broken: commits stagger them).
    #[test]
    fn retention_is_told_the_checkpoint_stored_once_and_in_the_order_of_the_writes() {
        let dir = tempfile::tempdir().unwrap();
        let c = Copies::open_dir(dir.path()).unwrap();
        let told = std::sync::Mutex::new(vec![]);
        let tell = |acked, ckpt, held: u64| {
            let log = &[(1, 0)][..];
            let kept = |k| told.lock().unwrap().push(k);
            let r = c.accept_now(
                "s",
                1,
                (log, acked, ckpt, 0),
                0,
                true,
                (|_| true, |k| k >= held),
                kept,
            );
            r.unwrap().unwrap().ckpt
        };
        c.promise("s", 1, 0).unwrap().unwrap();
        assert_eq!(tell(4, Some(2), 0), Some(2));
        assert_eq!(tell(5, Some(2), 0), Some(2)); // (the same: neither asked nor told)
        assert_eq!(tell(5, Some(1), 2), Some(2)); // (not held: the pin is let go of)
        assert_eq!(tell(6, Some(3), 0), Some(3));
        assert_eq!(*told.lock().unwrap(), [Some(2), Some(2), Some(3)]);
        // a takeover whose log parts from this one's below the checkpoint drops it (`carry`):
        // retention is told, never left kept from it for good (an earlier change's review)
        c.promise("s", 2, 0).unwrap().unwrap();
        let kept = |k| told.lock().unwrap().push(k);
        let keeps = (|_| true, |_| true);
        let log = &[(1, 0), (2, 2)][..];
        let r = c.accept_now("s", 2, (log, 0, None, 0), 0, true, keeps, kept);
        assert_eq!(r.unwrap().unwrap().ckpt, None);
        assert_eq!(told.lock().unwrap().last(), Some(&None));
        // a refused request tells nothing
        assert!(
            c.accept_now(
                "s",
                0,
                (&[(0, 0)], 6, Some(4), 0),
                0,
                true,
                (|_| true, |_| true),
                |_| panic!()
            )
            .unwrap()
            .is_err()
        );
    }

    /// Why: most of an owner's requests store nothing (a batch's, with a log the copy holds),
    /// and are answered on the async worker; one that would store, or wait on another's
    /// write, is not answered there (`wait`: the node does it off the workers), and
    /// leaves nothing done.
    #[test]
    fn a_request_that_stores_nothing_is_answered_without_waiting_on_the_disk() {
        let dir = tempfile::tempdir().unwrap();
        let c = Copies::open_dir(dir.path()).unwrap();
        let log = &[(1, 0)][..];
        let ask = |acked, write_mark, epoch| {
            let keeps = (|_| true, |_| true);
            let told = (log, acked, Some(1), 0);
            let r = c.accept("s", epoch, told, 0, write_mark, keeps, |_| panic!(), false);
            r.unwrap().map(|r| r.map(|c| c.acked))
        };
        c.promise("s", 1, 0).unwrap().unwrap();
        assert_eq!(ask(0, false, 1), None); // (the log is new)
        let keeps = (|_| true, |_| true);
        c.accept_now("s", 1, (log, 0, None, 0), 0, true, keeps, |_| ())
            .unwrap()
            .unwrap();
        assert_eq!(ask(3, false, 1), None); // (a checkpoint: stored)
        let keeps = (|_| true, |_| true);
        c.accept_now("s", 1, (log, 3, Some(1), 0), 0, true, keeps, |_| ())
            .unwrap()
            .unwrap();
        assert_eq!(ask(5, false, 1), Some(Ok(5)));
        assert_eq!(ask(5, true, 1), None); // (a tell's mark is stored)
        assert!(matches!(ask(5, false, 0), Some(Err(_)))); // (refused: answered here)
        assert_eq!(c.get("s").unwrap().acked, 3);
        // another write under way: not waited on
        let _w = c.writes.lock();
        assert_eq!(ask(5, false, 1), None);
    }

    #[test]
    fn a_newer_owner_carries_nothing_of_a_deleted_stream() {
        let mut c = Copy {
            fence: 2,
            log: vec![(1, 0), (2, 3)],
            ..Default::default()
        };
        assert_eq!(
            c.promise(6, 5),
            Ok(Copy {
                fence: 6,
                log: vec![],
                ..Default::default()
            })
        );
        assert_eq!(c.accept(6, &[(1, 0), (6, 2)], 5), Err(Refused::Deleted(5)));
        assert_eq!(c.accept(6, &[(1, 0), (6, 1)], 5), Err(Refused::Deleted(5)));
        assert_eq!(c.accept(6, &[(6, 0)], 5), Ok(true));
        assert_eq!(c.accept(6, &[(6, 0)], 5), Ok(false));
        assert_eq!(c.log, vec![(6, 0)]);
        // a log at the floor's own epoch is the new stream's: handed over whole (a mutant of
        // `live`'s bound the diff's mutants found missed)
        let mut d = Copy {
            fence: 5,
            log: vec![(5, 0)],
            acked: 2,
            ckpt: Some(1),
            gone: 0,
        };
        assert_eq!(
            d.promise(7, 5).map(|c| (c.log, c.ckpt)),
            Ok((vec![(5, 0)], Some(1)))
        );
    }

    /// Why: runs that are not a log (not from 0, not rising, an epoch above the owner's, or
    /// none) would put entries of the wrong owner on the copy and rank it above copies that
    /// hold more, and a copy stored with them would not read back: its stream would answer
    /// nothing again. `accept` refuses what `decode` refuses.
    #[test]
    fn runs_that_are_not_a_log_are_refused_and_never_stored() {
        let bad: [&[(u64, u64)]; 6] = [
            &[],
            &[(3, 4)],
            &[(0, 0), (3, 1)],
            &[(5, 0)],
            &[(1, 0), (2, 5), (3, 3)],
            &[(2, 0), (1, 3), (3, 4)],
        ];
        for log in bad {
            let mut c = Copy::default();
            assert_eq!(c.accept(3, log, 0), Err(Refused::Malformed), "{log:?}");
            assert_eq!(c, Copy::default());
            // (its CRC checks; no runs: a node that promised and took no log yet; one run of
            // 5: a log, of an owner other than 3)
            let b = Copy {
                fence: u64::MAX,
                log: log.to_vec(),
                ..Default::default()
            }
            .encode();
            let fine = log.is_empty() || log == [(5, 0)];
            assert_eq!(Copy::decode(&b).is_none(), !fine, "{log:?}");
        }
        let b = Copy {
            fence: 1,
            log: vec![(2, 0)],
            ..Default::default()
        }
        .encode();
        assert_eq!(Copy::decode(&b), None, "a rank above the fence");
        let dir = tempfile::tempdir().unwrap();
        let c = Copies::open_dir(dir.path()).unwrap();
        c.promise("s", 6, 5).unwrap().unwrap();
        assert_eq!(
            c.accept_now(
                "s",
                6,
                (&[(1, 0), (6, 1)], 0, None, 0),
                5,
                false,
                (|_| true, |_| true),
                |_| ()
            )
            .unwrap(),
            Err(Refused::Deleted(5))
        );
        assert_eq!(c.get("s").unwrap().fence, 6);
    }

    /// Why: a loser's batch that runs past where a later owner's run starts is not the log's,
    /// and counting it would hand a takeover entries of the wrong owner.
    #[test]
    fn a_batch_across_a_run_s_end_is_not_held() {
        let c = Copy {
            fence: 4,
            log: vec![(1, 0), (2, 3), (4, 5)],
            ..Default::default()
        };
        let held = c.held(0, |e, s| match (e, s) {
            (1, 0) => Some(2),
            (1, 2) => Some(6),
            _ => None,
        });
        assert_eq!(held, 2);
        assert_eq!(
            c.held(0, |e, s| (e == 1 || s >= 3)
                .then_some(s + 1)
                .filter(|_| s < 7)),
            7
        );
    }

    proptest! {
        /// Why: what retention took of an owned stream is held (F1-2): counted from 0, a
        /// takeover would number from 0 again. How far it took the log is the first number
        /// whose run's owner log it left, as a walk of the numbers one at a time finds it.
        #[test]
        fn what_retention_took_is_held_up_to_the_first_number_it_left(c in copy(), trims in prop::collection::vec(0u64..12, 16)) {
            let trimmed = |e: u64| trims[e as usize % trims.len()];
            let mut want = 0;
            while c.epoch_at(want).is_some_and(|e| trimmed(e) > want) {
                want += 1;
            }
            prop_assert_eq!(c.trimmed_to(trimmed), want);
        }
    }

    /// Why: a node shut down and opened again in the process (a test's restart, CI on an earlier change)
    /// opens `streams.redb` while the last handle of the old node may be closing on another
    /// thread: the open must share it or find it closed, never find the file still locked.
    #[test]
    fn an_open_while_the_last_handle_closes_finds_the_database() {
        let dir = tempfile::tempdir().unwrap();
        for i in 0..300 {
            let old = Copies::open_dir(dir.path()).unwrap();
            old.promise(&format!("s{i}"), 1, 0).unwrap().unwrap();
            let closing = std::thread::spawn(move || drop(old));
            let again = Copies::open_dir(dir.path());
            closing.join().unwrap();
            again.unwrap();
        }
    }

    /// Why: a damaged record read as an empty copy would forget the node's fence.
    #[test]
    fn a_damaged_record_is_an_error_not_an_empty_copy() {
        let dir = tempfile::tempdir().unwrap();
        let c = Copies::open_dir(dir.path()).unwrap();
        let tx = c.db().begin_write().unwrap();
        tx.open_table(TABLE)
            .unwrap()
            .insert("s", &[VERSION + 1, 0][..])
            .unwrap();
        tx.commit().unwrap();
        assert!(c.get("s").is_err());
        assert!(c.promise("s", 1, 0).is_err());
    }
}

/// The code against the model (`crates/models/src/owned.rs`): the model's owners and copies,
/// as it has them, step by step beside the nodes' `Copy`s and the batches they hold, the
/// owners writing to both. After every step each node's copy holds what the model's does,
/// and the model's invariants hold. With retention (F1-2: the model's `Trim(n)` and
/// `skip_trimmed`): a node's oldest batch goes, what went is held (`Copy::trimmed_to`), and an
/// owner brings a node behind past what the source's retention took (`Copy::go`, the store's
/// `gone_below`).
#[cfg(test)]
mod model_owned {
    use super::*;
    use proptest::prelude::*;
    use std::collections::BTreeSet;

    const NODES: usize = 3;
    const MAJORITY: usize = 2;
    const LEN: usize = 2;
    const OWNERS: usize = 4;

    /// The model's `Replica`.
    #[derive(Clone, Copy, Default, Debug)]
    struct Replica {
        log: [u64; LEN],
        len: usize,
        log_epoch: u64,
        /// Where `log_epoch`'s own run starts (rule `rank_held`).
        run_start: usize,
        fence: u64,
        deleted: bool,
        /// How much of its log an owner told it was acknowledged (rule `reads_committed`).
        commit: usize,
        /// The entries below this went with its retention (held, not read).
        trimmed: usize,
    }

    /// The model's `Owner`.
    #[derive(Clone, Copy, Default, Debug, PartialEq)]
    struct Owner {
        phase: u8,
        promised: [bool; NODES],
        log: [u64; LEN],
        len: usize,
        rank: u64,
        adopted: [usize; NODES],
        late: [bool; LEN],
    }

    /// A node of the code: its copy, its floor (the delete), and the batches it holds, by
    /// (owner epoch, sequence number), one sequence number each; and every one each owner
    /// log took, held or gone (with retention's or a catch-up's), whose contiguous end is the
    /// store's frontier of that log.
    #[derive(Clone, Default, Debug)]
    struct Node {
        copy: Copy,
        floor: u64,
        batches: BTreeSet<(u64, u64)>,
        took: BTreeSet<(u64, u64)>,
    }

    impl Node {
        /// The store's `frontier(log).contiguous` of owner log `e`.
        fn contiguous(&self, e: u64) -> u64 {
            (0..).find(|&s| !self.took.contains(&(e, s))).unwrap()
        }
        /// Where it holds the log from, as `held_copy` asks (what retention took, and the gone
        /// point).
        fn from(&self) -> u64 {
            (self.copy.gone).max(self.copy.trimmed_to(|e| self.contiguous(e)))
        }
        fn take(&mut self, b: (u64, u64)) {
            self.batches.insert(b);
            self.took.insert(b);
        }
        /// The store's `gone_below` of each owner log of the copy's log that starts below
        /// `gone` (`LocalNode::gone_below`).
        fn gone_below(&mut self, gone: u64) {
            for (i, &(e, start)) in self.copy.log.iter().enumerate() {
                let end = self.copy.log.get(i + 1).map_or(u64::MAX, |r| r.1);
                if start < gone {
                    for s in self.contiguous(e)..end.min(gone) {
                        self.took.insert((e, s));
                    }
                }
            }
        }
        fn held(&self) -> u64 {
            let b = &self.batches;
            let from = self.from();
            let h = self
                .copy
                .held(from, |e, s| b.contains(&(e, s)).then_some(s + 1));
            // (from anywhere it holds, the same: `Node::held_copy` starts from where it last was)
            for k in from..h {
                assert_eq!(
                    self.copy
                        .held(k, |e, s| b.contains(&(e, s)).then_some(s + 1)),
                    h
                );
            }
            h
        }
        /// The copy's entries: the epoch of the writer of each sequence number it holds.
        fn entries(&self) -> Vec<u64> {
            (0..self.held())
                .map(|s| self.copy.epoch_at(s).unwrap())
                .collect()
        }
        /// What a reader reads of it (F1-1): the batches it holds that `Copy::visible_end`
        /// lets through, as (sequence number, the epoch of its writer), whatever their order.
        fn read(&self) -> Vec<(u64, u64)> {
            (self.batches.iter())
                .filter(|&&(e, s)| s < self.copy.visible_end(e, self.copy.acked))
                .map(|&(e, s)| (s, e))
                .collect()
        }
    }

    #[derive(Clone, Default)]
    struct State {
        copies: [Replica; NODES],
        nodes: [Node; NODES],
        owners: [Owner; OWNERS],
        /// The same owners, writing to the code's nodes.
        code: [Owner; OWNERS],
        acked: [u64; LEN],
        acked_by: [u64; LEN],
        deleted: [bool; NODES],
        delete_acked: bool,
        /// A walk with no delete (retention's catch-ups are rare among them).
        no_delete: bool,
    }

    #[derive(Clone, Copy, Debug)]
    enum Step {
        Promise(usize, usize),
        Own(usize),
        Append(usize),
        Adopt(usize, usize),
        /// `Owner::sync`'s first request alone (`Own` with no batch): the node takes the
        /// owner's runs, and its source is gone before any batch (the models' `AdoptRuns`
        /// with no `Fill`).
        Sync(usize, usize),
        Delete(usize),
        Trim(usize),
    }

    /// What an owner knows acknowledged of its log: how far a majority took it.
    fn known(w: &Owner) -> usize {
        (0..w.len)
            .take_while(|&k| w.adopted.iter().filter(|&&a| a > k).count() >= MAJORITY)
            .count()
    }

    /// The deleted stream's floor: above every owner's epoch.
    const FLOOR: u64 = OWNERS as u64 + 1;

    /// The runs of an owner's log (`Owner::append` hands them over): its entries', and its
    /// own epoch's from where they end.
    fn runs(log: &[u64], e: u64) -> Vec<(u64, u64)> {
        let mut r: Vec<(u64, u64)> = vec![];
        for (s, &w) in log.iter().enumerate() {
            if r.last().is_none_or(|l| l.0 != w) {
                r.push((w, s as u64));
            }
        }
        if r.last().is_none_or(|l| l.0 != e) {
            r.push((e, log.len() as u64));
        }
        r
    }

    impl State {
        /// The model's `reach` (with `skip_trimmed`): how far owner `o` can bring node `n`
        /// from where it agrees with `o`'s log, by its own entries, one a node that agrees
        /// still holds, or past what such a node's retention took; and where its trim is then.
        /// Narrower than the model's `reach` as the code is: never from a deleted copy (a
        /// deleted node holds nothing of the logs below the floor, its frontier of them
        /// forgotten), and past a source's trim only to its run's end (`Owner::sync` fetches a
        /// run at a time, `fetch_bound`: the owner then hands its own entries as batches).
        fn reach(&self, o: usize, n: usize) -> (usize, usize) {
            let w = &self.owners[o];
            let c = &self.copies[n];
            let agrees =
                |m: &Replica, k: usize| !m.deleted && m.len >= k && m.log[..k] == w.log[..k];
            let mut h = (0..=c.len.min(w.len))
                .rev()
                .find(|&k| agrees(c, k))
                .unwrap_or(0);
            let mut trimmed = c.trimmed.min(h);
            while h < w.len {
                if w.log[h] == o as u64 + 1
                    || self
                        .copies
                        .iter()
                        .any(|m| m.trimmed <= h && agrees(m, h + 1))
                {
                    h += 1;
                } else if let Some(t) = (self.copies.iter())
                    .filter(|m| m.trimmed > h && agrees(m, m.trimmed))
                    .map(|m| {
                        m.trimmed
                            .min((h..w.len).find(|&j| w.log[j] != w.log[h]).unwrap_or(w.len))
                    })
                    .max()
                {
                    (h, trimmed) = (t, t);
                } else {
                    break;
                }
            }
            (h, trimmed)
        }

        fn steps(&self) -> Vec<Step> {
            let mut v = vec![];
            for o in 0..OWNERS {
                let (e, w) = (o as u64 + 1, self.owners[o]);
                if w.phase <= 1 {
                    for n in 0..NODES {
                        let c = self.copies[n];
                        if !w.promised[n] && !c.deleted && c.fence < e {
                            v.push(Step::Promise(o, n));
                        }
                    }
                }
                if w.phase == 1 && w.promised.iter().filter(|&&p| p).count() >= MAJORITY {
                    v.push(Step::Own(o));
                }
                if w.phase == 2 {
                    if w.len < LEN {
                        v.push(Step::Append(o));
                    }
                    for n in 0..NODES {
                        let c = self.copies[n];
                        // (none that takes no more: the model's Adopt leaves the same state)
                        let h = self.reach(o, n).0;
                        let stuck = h <= w.adopted[n] && w.adopted[n] < w.len;
                        if !c.deleted
                            && c.fence <= e
                            && !(w.adopted[n] == w.len && c.log_epoch == e && c.commit >= known(&w))
                            && !stuck
                        {
                            v.push(Step::Adopt(o, n));
                        }
                        if !c.deleted && c.fence <= e && c.log_epoch != e {
                            v.push(Step::Sync(o, n));
                        }
                    }
                }
            }
            for n in 0..NODES {
                if !self.deleted[n] && !self.no_delete {
                    v.push(Step::Delete(n));
                }
                if self.copies[n].trimmed < self.copies[n].len {
                    v.push(Step::Trim(n));
                }
            }
            v
        }

        /// A step of the model, and the same step of the code: the code's refusals are the
        /// model's (it took no such step) and what the code's owner gets is what the model's
        /// does.
        fn step(&mut self, s: Step) -> Result<(), String> {
            match s {
                Step::Promise(o, n) => {
                    let e = o as u64 + 1;
                    let c = self.copies[n];
                    self.copies[n].fence = e;
                    let w = &mut self.owners[o];
                    (w.phase, w.promised[n]) = (1, true);
                    // (rule `rank_held`: short of its own run, by the run it holds to)
                    let rank = match c.len < c.run_start {
                        true => c.log[c.len],
                        false => c.log_epoch,
                    };
                    if (rank, c.len) > (w.rank, w.len) {
                        (w.log, w.len, w.rank) = (c.log, c.len, rank);
                    }
                    let node = &mut self.nodes[n];
                    let handed = node
                        .copy
                        .promise(e, node.floor)
                        .map_err(|r| format!("{s:?} refused: {r:?}"))?;
                    let held = Node {
                        copy: handed,
                        ..node.clone()
                    };
                    let w = &mut self.code[o];
                    (w.phase, w.promised[n]) = (1, true);
                    // (as `best` ranks it: by the last of the runs the promise hands)
                    let h = held.held();
                    let rank = held.copy.runs_held(h).last().map_or(0, |r| r.0);
                    if (rank, h as usize) > (w.rank, w.len) {
                        let ent = held.entries();
                        w.log[..ent.len()].copy_from_slice(&ent);
                        (w.len, w.rank) = (ent.len(), rank);
                    }
                }
                Step::Own(o) => {
                    self.owners[o].phase = 2;
                    self.code[o].phase = 2;
                }
                Step::Append(o) => {
                    let e = o as u64 + 1;
                    for w in [&mut self.owners[o], &mut self.code[o]] {
                        w.log[w.len] = e;
                        w.late[w.len] = self.delete_acked;
                        w.len += 1;
                    }
                }
                Step::Adopt(o, n) | Step::Sync(o, n) => {
                    let (e, w) = (o as u64 + 1, self.owners[o]);
                    let first = matches!(s, Step::Sync(..));
                    // (`Sync`: only as far as the node agrees with the owner's log)
                    let (h, t) = match first {
                        false => self.reach(o, n),
                        true => {
                            let c = &self.copies[n];
                            let k = c.len.min(w.len);
                            let h = (0..=k).rev().find(|&j| c.log[..j] == w.log[..j]).unwrap();
                            (h, c.trimmed.min(h))
                        }
                    };
                    let d = &mut self.copies[n];
                    // (the model's rule: the mark carries over to a log that holds what it
                    // covered)
                    let m = d.commit;
                    let kept = m <= w.len && d.log[..m] == w.log[..m];
                    (d.log, d.len, d.log_epoch, d.trimmed) = (w.log, h, e, t);
                    d.run_start = (0..w.len).find(|&j| w.log[j] == e).unwrap_or(w.len);
                    d.fence = d.fence.max(e);
                    d.commit = if kept { known(&w).max(m) } else { known(&w) };
                    self.owners[o].adopted[n] = h;
                    // the code: the owner hands its runs over, then each batch the node lacks
                    // (`Owner::sync`)
                    let cw = self.code[o];
                    let others = self.nodes.clone();
                    let node = &mut self.nodes[n];
                    node.copy
                        .accept(e, &runs(&cw.log[..cw.len], e), node.floor)
                        .map_err(|r| format!("{s:?} refused: {r:?}"))?;
                    // (what the owner knows acknowledged comes with its log: `acked`)
                    node.copy.mark(known(&cw) as u64, None, |_| true, |_| true);
                    let runs = runs(&cw.log[..cw.len], e);
                    loop {
                        let k = node.held() as usize;
                        if first || k >= cw.len {
                            break;
                        }
                        let b = (cw.log[k], k as u64);
                        let agrees =
                            |m: &Node, k: usize| m.entries().get(..k) == Some(&cw.log[..k]);
                        // its own, or one a node that agrees holds (`fetch`)
                        if b.0 == e
                            || others
                                .iter()
                                .any(|m| m.batches.contains(&b) && agrees(m, k + 1))
                        {
                            node.take(b);
                            continue;
                        }
                        // else where a node that agrees holds the log on past what its
                        // retention took: its first batch from there, or where it holds it to,
                        // within the run (`fetch_bound`) and the owner's length
                        let end = runs
                            .iter()
                            .find(|r| r.1 > k as u64)
                            .map_or(u64::MAX, |r| r.1);
                        let gone = (others.iter())
                            .filter_map(|m| {
                                let held = m.held() as usize;
                                let first =
                                    (k..held).find(|&j| m.batches.contains(&(cw.log[j], j as u64)));
                                let g = first.unwrap_or(held).min(end as usize).min(cw.len);
                                (g > k && agrees(m, g)).then_some(g as u64)
                            })
                            .max();
                        let Some(gone) = gone else { break };
                        node.copy
                            .go(gone, false)
                            .map_err(|r| format!("{s:?}: gone {gone} refused: {r:?}"))?;
                        node.gone_below(gone);
                    }
                    self.code[o].adopted[n] = node.held() as usize;
                    for k in 0..w.len {
                        if self.owners[o].adopted.iter().filter(|&&a| a > k).count() < MAJORITY {
                            continue;
                        }
                        if w.late[k] {
                            return Err(format!("{s:?}: DeletedStaysDeleted"));
                        }
                        if self.acked[k] == 0 {
                            (self.acked[k], self.acked_by[k]) = (w.log[k], e);
                        } else if self.acked[k] != w.log[k] {
                            return Err(format!("{s:?}: NoLostAck (seq {k} reused)"));
                        }
                    }
                }
                Step::Delete(n) => {
                    self.copies[n].deleted = true;
                    self.deleted[n] = true;
                    self.delete_acked = self.deleted.iter().filter(|&&d| d).count() >= MAJORITY;
                    // the code: the delete's floor, and the store forgets the logs below it
                    let node = &mut self.nodes[n];
                    node.floor = FLOOR;
                    node.batches.retain(|b| b.0 >= FLOOR);
                    node.took.retain(|b| b.0 >= FLOOR);
                }
                Step::Trim(n) => {
                    self.copies[n].trimmed += 1;
                    // the code: retention takes the node's oldest batch of its log, and its
                    // owner log is gone from 0 to past it (`Store::trim_stream`, the frontier's
                    // `forget`)
                    let node = &mut self.nodes[n];
                    let oldest = (0..node.held())
                        .map(|k| (node.copy.epoch_at(k).unwrap(), k))
                        .find(|b| node.batches.contains(b));
                    if let Some((e, k)) = oldest {
                        node.batches.remove(&(e, k));
                        node.took.extend((0..=k).map(|j| (e, j)));
                    }
                }
            }
            self.check()
        }

        /// What the model refuses, the code refuses: a promise to an owner a copy is fenced
        /// at or deleted for, and a log of an owner older than its fence or a deleted copy.
        fn refusals(&self) -> Result<(), String> {
            for (o, w) in self.code.iter().enumerate() {
                let e = o as u64 + 1;
                for n in 0..NODES {
                    let (m, mut node) = (self.copies[n], self.nodes[n].clone());
                    if w.phase <= 1
                        && !w.promised[n]
                        && (m.deleted || m.fence >= e)
                        && let Ok(c) = node.copy.promise(e, node.floor)
                    {
                        return Err(format!("owner {e} promised by node {n}: {c:?}"));
                    }
                    if w.phase == 2
                        && (m.deleted || m.fence > e)
                        && node
                            .copy
                            .accept(e, &runs(&w.log[..w.len], e), node.floor)
                            .is_ok()
                    {
                        return Err(format!("owner {e}'s log taken by node {n}"));
                    }
                }
            }
            Ok(())
        }

        fn check(&self) -> Result<(), String> {
            self.refusals()?;
            for n in 0..NODES {
                let (m, c) = (&self.copies[n], &self.nodes[n]);
                if !m.deleted {
                    let want = (m.log[..m.len].to_vec(), m.log_epoch, m.fence);
                    let got = (c.entries(), c.copy.rank(), c.copy.fence);
                    if want != got {
                        return Err(format!("node {n}: model {want:?}, code {got:?}"));
                    }
                    // rule `rank_held`: the run it holds to, as its promise hands it
                    let rank = if m.len < m.run_start {
                        m.log[m.len]
                    } else {
                        m.log_epoch
                    };
                    let code = c.copy.runs_held(c.held()).last().map_or(0, |r| r.0);
                    if m.log_epoch != 0 && rank != code {
                        return Err(format!("node {n} ranks {code}, the model's {rank}"));
                    }
                }
            }
            // (past its length an owner's log holds what nothing reads: the model's Promise
            // copies a copy's whole array, the code's owner what the copy holds)
            let held = |o: &Owner| {
                let mut o = *o;
                o.log[o.len..].fill(0);
                o
            };
            if self.owners.map(|o| held(&o)) != self.code.map(|o| held(&o)) {
                return Err(format!(
                    "owners: model {:?}, code {:?}",
                    self.owners, self.code
                ));
            }
            // ReadsOnlyLog: a reader of any node reads acknowledged entries only, each at its
            // number, and as much of them as the model's node serves
            for n in 0..NODES {
                let (m, c) = (&self.copies[n], &self.nodes[n]);
                if m.deleted {
                    continue;
                }
                let read = c.read();
                for &(k, e) in &read {
                    if (k as usize) >= LEN || self.acked[k as usize] != e {
                        return Err(format!("ReadsOnlyLog: node {n} reads {e}'s seq {k}"));
                    }
                }
                // (less, at most, what its retention took, held and not read: a catch-up's
                // trim is where it took the log up to as gone, below which the owner may
                // have handed it entries a source held)
                let served = m.len.min(m.commit);
                let past = read.iter().any(|&(k, _)| k as usize >= served);
                if past || read.len() < served.saturating_sub(m.trimmed) {
                    return Err(format!("node {n} reads {read:?}, the model's {served}"));
                }
            }
            // NoLostAck: an owner newer than an acknowledgement holds it at its number
            for (o, w) in self.owners.iter().enumerate() {
                for k in 0..LEN {
                    if w.phase == 2
                        && self.acked[k] != 0
                        && self.acked_by[k] < o as u64 + 1
                        && (w.len <= k || w.log[k] != self.acked[k])
                    {
                        return Err(format!("NoLostAck: owner {} lost seq {k}", o + 1));
                    }
                }
            }
            Ok(())
        }
    }

    /// A walk of the model: each choice picks one of the steps it can take.
    fn walk(choices: &[usize]) -> Result<(), String> {
        walk_from(State::default(), choices)
    }

    fn walk_from(mut s: State, choices: &[usize]) -> Result<(), String> {
        for (i, &c) in choices.iter().enumerate() {
            let steps = s.steps();
            if steps.is_empty() {
                break;
            }
            let st = steps[c % steps.len()];
            s.step(st).map_err(|e| format!("step {i}: {e}"))?;
        }
        Ok(())
    }

    #[test]
    /// Why: CI's case (run 46252979401): owner 4 took a copy of length 1 whose array held
    /// another entry past it; the walk compared what lies past an owner's length.
    fn an_owner_s_log_past_its_length_is_not_compared() {
        walk(
            &[
                2255558549485644560,
                18169363001800357776,
                7794775595800826283,
                3888641190460752910,
                1460707359624137440,
                1383008602171256963,
                3165394325759374010,
                2412595719896775765,
                17180328351398513680,
                13984808201147723242,
                8793743140073718048,
                4301260811772321090,
                6578285643643258013,
                1713433380770070,
                9134632443488647156,
                8201712497617647397,
                0,
            ]
            .map(|x: u64| x as usize),
        )
        .unwrap();
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(4000))]
        /// Why: the rules the model needs (fence, a majority's copies, a copy ranked by the
        /// epoch of the log it took, losers truncated, a deleted copy refusing) are what keep
        /// a sequence number from being lost or reused and a deleted stream deleted; the code
        /// keeps them only if it takes the model's steps. Along any walk of up to four owners,
        /// two sequence numbers and a delete, every node's copy holds what the model's does
        /// and refuses only what the model's would.
        #[test]
        fn copies_take_the_models_steps(choices in prop::collection::vec(any::<usize>(), 1..40)) {
            walk(&choices).map_err(TestCaseError::fail)?;
        }

        /// Why: what retention took is held (F1-2), and a node behind is brought up past what
        /// the source's retention took (`skip_trimmed`): walks with no delete, where a node
        /// left behind while the others' retention runs is common.
        #[test]
        fn copies_take_the_models_steps_under_retention(choices in prop::collection::vec(any::<usize>(), 1..60)) {
            let s = State { no_delete: true, ..Default::default() };
            walk_from(s, &choices).map_err(TestCaseError::fail)?;
        }
    }

    /// Why: the models' `MC_owned_retention_delete_unheld_rank` (rule `rank_held`): owner 1's
    /// seq 0 at A and B, seq 1 at B; owner 2 takes A and B (B's copy, 2 long); owner 3 is
    /// promised by B; B's copy is deleted; owner 2 brings A up to 1 only (no node holds seq
    /// 1 to fetch); owner 1, unfenced at C, has seq 1 acknowledged (B, C); owner 3 is
    /// promised by A. A's copy, short of owner 2's run, ranks by owner 1's run it holds to:
    /// owner 3 takes B's and keeps seq 1.
    #[test]
    fn a_copy_short_of_its_newer_run_never_outranks_an_acknowledged_entry() {
        use Step::*;
        let mut s = State::default();
        for st in [
            Promise(0, 0),
            Promise(0, 1),
            Own(0),
            Append(0),
            Adopt(0, 0),
            Append(0),
            Adopt(0, 1),
            Promise(1, 0),
            Promise(1, 1),
            Own(1),
            Promise(2, 1),
            Delete(1),
            Adopt(1, 0),
            Adopt(0, 2),
            Promise(2, 0),
            Own(2),
        ] {
            s.step(st).unwrap();
        }
        assert_eq!(
            (s.nodes[0].copy.log.clone(), s.nodes[0].held()),
            (vec![(1, 0), (2, 2)], 1)
        );
        assert_eq!(s.acked, [1, 1]);
        assert_eq!(&s.code[2].log[..s.code[2].len], &[1, 1]);
    }

    /// Why: figure 8 (the model's `MC_owned_last_entry_rank`): owner 1 writes seq 0 at A;
    /// owner 2 takes B and C, writes its own seq 0 at B; owner 3 takes A and C, acknowledges
    /// owner 1's entry at A and C; owner 4 takes B and C, and must keep owner 1's entry.
    #[test]
    fn figure_8_keeps_the_entry_a_newer_owner_acknowledged() {
        use Step::*;
        let mut s = State::default();
        for st in [
            Promise(0, 0),
            Promise(0, 1),
            Own(0),
            Append(0),
            Adopt(0, 0),
            Promise(1, 1),
            Promise(1, 2),
            Own(1),
            Append(1),
            Adopt(1, 1),
            Promise(2, 0),
            Promise(2, 2),
            Own(2),
            Adopt(2, 0),
            Adopt(2, 2),
            Promise(3, 1),
            Promise(3, 2),
            Own(3),
        ] {
            s.step(st).unwrap();
        }
        assert_eq!(s.acked[0], 1);
        assert_eq!(&s.code[3].log[..s.code[3].len], &[1]);
        // and B, taking owner 4's log, drops owner 2's loser
        s.step(Adopt(3, 1)).unwrap();
        assert_eq!(s.nodes[1].entries(), vec![1]);
    }
}

#[cfg(kani)]
mod proofs {
    use super::*;

    /// `crc` under Kani (above): any value.
    pub(super) fn crc(_b: &[u8]) -> u32 {
        kani::any()
    }

    /// `Copy::decode` never panics, and accepts only a record of version 3 (no gone point) or
    /// 4 at its version's length whose runs are a log (from 0, of an owner,
    /// rising) ranked no higher than its fence, and whose checkpoint is below its mark: two
    /// runs at most, so that the order between runs is reached.
    #[kani::proof]
    #[kani::unwind(4)]
    fn decode_accepts_only_its_format() {
        let b: [u8; 41 + 2 * 16] = kani::any();
        let n: usize = kani::any();
        kani::assume(n <= b.len());
        if let Some(c) = Copy::decode(&b[..n]) {
            let runs = 16 * c.log.len();
            match b[0] {
                3 => assert!(n == 33 + runs && c.gone == 0),
                _ => assert!(b[0] == VERSION && n == 41 + runs),
            }
            assert!(c.rank() <= c.fence);
            assert!(c.ckpt.is_none_or(|k| k < c.acked));
            assert!(c.gone < u64::MAX);
            if let Some(&(e, s)) = c.log.first() {
                assert!(e > 0 && s == 0);
            }
            if c.log.len() == 2 {
                assert!(c.log[0].0 < c.log[1].0 && c.log[0].1 < c.log[1].1);
            }
        }
    }
}

/// `streams.redb` 11 (`summary::VERSION`): a node of a release before it kept its owned
/// streams' copies in `owned.redb`, which the release before this one carried into
/// `streams.redb` at its first start. This one carries nothing (`Copies::open`).
#[cfg(test)]
mod props_carry {
    use super::*;
    use crate::summary::Db;

    /// Why: a node that still finds `owned.redb` was never started by the release that
    /// carries it. Starting without it would forget every fence it held, so it is refused,
    /// loudly, naming the file and what to do, and the file stays where it is: one this
    /// release could read and one it could not alike.
    #[test]
    fn an_owned_file_of_a_release_before_streams_redb_11_is_refused_naming_it_and_kept() {
        for readable in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let file = dir.path().join("owned.redb");
            match readable {
                true => {
                    let db = redb::Database::create(&file).unwrap();
                    let tx = db.begin_write().unwrap();
                    let c = Copy {
                        fence: 1,
                        ..Copy::default()
                    };
                    tx.open_table(TABLE)
                        .unwrap()
                        .insert("s", &c.encode()[..])
                        .unwrap();
                    tx.commit().unwrap();
                }
                false => std::fs::write(&file, b"not a database").unwrap(),
            }
            let db = Db::open(&dir.path().join("streams.redb"), 1 << 20).unwrap();
            let e = format!("{:#}", Copies::open(&db, dir.path()).err().unwrap());
            assert!(e.contains("owned.redb"), "{e}");
            assert!(e.contains("release before this one"), "{e}");
            assert!(file.exists());
        }
    }
}
